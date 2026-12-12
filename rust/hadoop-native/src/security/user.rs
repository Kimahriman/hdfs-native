use bytes::{Buf, Bytes};
use log::debug;
use prost::Message;
use std::collections::HashMap;
use std::env;
use std::fs;
use std::io::{self, Write};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use whoami::username;

use crate::HadoopError as HdfsError;
use crate::proto::common::TokenProto;
use crate::proto::common::{CredentialsKvProto, CredentialsProto};
use crate::security::gssapi::GssapiSession;

const HADOOP_USER_NAME: &str = "HADOOP_USER_NAME";
const HADOOP_PROXY_USER: &str = "HADOOP_PROXY_USER";
const HADOOP_TOKEN_FILE_LOCATION: &str = "HADOOP_TOKEN_FILE_LOCATION";
const TOKEN_STORAGE_MAGIC: &[u8] = "HDTS".as_bytes();

#[derive(Debug)]
#[allow(dead_code)]
struct TokenIdentifier {
    owner: String,
    renewer: String,
    real_user: String,
    issue_date: i64,
    max_date: i64,
    sequence_number: i32,
    master_key_id: i32,
}

impl TryFrom<Vec<u8>> for TokenIdentifier {
    type Error = HdfsError;

    /// Parses a Writable-encoded `AbstractDelegationTokenIdentifier`. Other token kinds, such as
    /// YARN's protobuf-encoded identifiers, return an error rather than panicking.
    fn try_from(value: Vec<u8>) -> std::result::Result<Self, Self::Error> {
        let mut buf = Bytes::from(value);
        ensure_remaining(&buf, 1)?;
        let version = buf.get_u8();
        if version != 0 {
            return Err(HdfsError::InvalidArgument(format!(
                "unsupported delegation token identifier version {version}"
            )));
        }

        let owner = parse_vint_string(&mut buf)?;
        let renewer = parse_vint_string(&mut buf)?;
        let real_user = parse_vint_string(&mut buf)?;
        let issue_date = parse_vlong(&mut buf)?;
        let max_date = parse_vlong(&mut buf)?;
        let sequence_number = parse_vint(&mut buf)?;
        let master_key_id = parse_vint(&mut buf)?;

        Ok(TokenIdentifier {
            owner,
            renewer,
            real_user,
            issue_date,
            max_date,
            sequence_number,
            master_key_id,
        })
    }
}

/// A Hadoop security token: an opaque identifier and password issued by a service, plus the
/// token kind and the service it authenticates to.
#[derive(Clone, PartialEq, Eq)]
pub struct Token {
    pub(crate) alias: String,
    pub(crate) identifier: Vec<u8>,
    pub(crate) password: Vec<u8>,
    pub(crate) kind: String,
    pub(crate) service: String,
}

impl Token {
    /// Creates a token from its parts.
    pub fn new(
        identifier: Vec<u8>,
        password: Vec<u8>,
        kind: impl Into<String>,
        service: impl Into<String>,
    ) -> Self {
        Self {
            alias: String::new(),
            identifier,
            password,
            kind: kind.into(),
            service: service.into(),
        }
    }

    /// The alias the token was stored under in a credentials file, if any.
    pub fn alias(&self) -> &str {
        &self.alias
    }

    /// The serialized token identifier.
    pub fn identifier(&self) -> &[u8] {
        &self.identifier
    }

    /// The token password.
    pub fn password(&self) -> &[u8] {
        &self.password
    }

    /// The token kind, such as `HDFS_DELEGATION_TOKEN` or `YARN_AM_RM_TOKEN`.
    pub fn kind(&self) -> &str {
        &self.kind
    }

    /// The service the token authenticates to, usually `host:port`.
    pub fn service(&self) -> &str {
        &self.service
    }

    /// Whether the token covers `service`, which is an address or a comma-separated list of them.
    /// A token issued for several servers, such as the ResourceManagers of an HA cluster, covers
    /// a service when it names every address in that service. Addresses match whole, so
    /// `10.0.0.1:803` does not match `10.0.0.1:8032`.
    pub fn covers_service(&self, service: &str) -> bool {
        service_covers(&self.service, service)
    }

    /// Replaces the service the token authenticates to.
    pub fn set_service(&mut self, service: impl Into<String>) {
        self.service = service.into();
    }

    /// Converts the token to its protobuf representation.
    fn to_proto(&self) -> TokenProto {
        TokenProto {
            identifier: self.identifier.clone(),
            password: self.password.clone(),
            kind: self.kind.clone(),
            service: self.service.clone(),
        }
    }

    /// Loads the tokens in the file named by `HADOOP_TOKEN_FILE_LOCATION`.
    ///
    /// Returns an empty list when the variable is unset or the file does not exist or cannot be
    /// parsed.
    pub fn from_token_file_env() -> Vec<Self> {
        env::var_os(HADOOP_TOKEN_FILE_LOCATION)
            .and_then(|path| Self::read_token_file(Path::new(&path)).ok())
            .unwrap_or_default()
    }

    /// Reads the tokens in a Hadoop credentials file in either the Writable or the protobuf
    /// format.
    pub fn read_token_file(path: &Path) -> std::io::Result<Vec<Self>> {
        Ok(Credentials::read_token_file(path)?.tokens)
    }
}

/// How a [`Credentials`] file is encoded. Hadoop reads both; Java's `Credentials` writes
/// [`SerializedFormat::Writable`] unless asked otherwise.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SerializedFormat {
    #[default]
    Writable,
    Protobuf,
}

impl SerializedFormat {
    fn tag(&self) -> u8 {
        match self {
            Self::Writable => 0,
            Self::Protobuf => 1,
        }
    }
}

/// Tokens and secret keys keyed by alias, as stored in a Hadoop token file such as the one in
/// `HADOOP_TOKEN_FILE_LOCATION`. Matches Hadoop's `Credentials`: adding an entry under an
/// existing alias replaces it.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Credentials {
    tokens: Vec<Token>,
    secret_keys: Vec<(String, Vec<u8>)>,
}

impl Credentials {
    /// Creates an empty collection.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a token under `alias`, replacing any token with the same alias. Hadoop usually
    /// uses the token's service as its alias.
    pub fn add_token(&mut self, alias: impl Into<String>, mut token: Token) {
        token.alias = alias.into();
        match self.tokens.iter_mut().find(|t| t.alias == token.alias) {
            Some(existing) => *existing = token,
            None => self.tokens.push(token),
        }
    }

    /// Removes and returns the token stored under `alias`.
    pub fn remove_token(&mut self, alias: &str) -> Option<Token> {
        let index = self.tokens.iter().position(|token| token.alias == alias)?;
        Some(self.tokens.remove(index))
    }

    /// The token stored under `alias`.
    pub fn token(&self, alias: &str) -> Option<&Token> {
        self.tokens.iter().find(|token| token.alias == alias)
    }

    /// Whether there are no tokens and no secret keys.
    pub fn is_empty(&self) -> bool {
        self.tokens.is_empty() && self.secret_keys.is_empty()
    }

    /// All tokens, in the order they were added or read.
    pub fn tokens(&self) -> &[Token] {
        &self.tokens
    }

    /// Adds a secret key under `alias`, replacing any key with the same alias.
    pub fn add_secret_key(&mut self, alias: impl Into<String>, key: Vec<u8>) {
        let alias = alias.into();
        match self.secret_keys.iter_mut().find(|(a, _)| *a == alias) {
            Some((_, existing)) => *existing = key,
            None => self.secret_keys.push((alias, key)),
        }
    }

    /// The secret key stored under `alias`.
    pub fn secret_key(&self, alias: &str) -> Option<&[u8]> {
        self.secret_keys
            .iter()
            .find(|(a, _)| a == alias)
            .map(|(_, key)| key.as_slice())
    }

    /// Adds every token and secret key in `other`, replacing entries with the same alias.
    pub fn merge(&mut self, other: Credentials) {
        for token in other.tokens {
            self.add_token(token.alias.clone(), token);
        }
        for (alias, key) in other.secret_keys {
            self.add_secret_key(alias, key);
        }
    }

    /// Reads a Hadoop credentials file in either the Writable or the protobuf format.
    pub fn read_token_file(path: &Path) -> io::Result<Self> {
        Self::from_bytes(&fs::read(path)?)
    }

    /// Writes a Hadoop credentials file that Java's `Credentials.readTokenStorageFile` reads.
    ///
    /// Writes to a temporary file in the destination directory, then atomically replaces
    /// `path`. On Unix, the temporary file is created with owner-only permissions.
    pub fn write_token_file(&self, path: &Path, format: SerializedFormat) -> io::Result<()> {
        let directory = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let mut file = tempfile::NamedTempFile::new_in(directory)?;
        file.write_all(&self.to_bytes(format))?;
        file.as_file().sync_all()?;
        file.persist(path).map_err(|error| error.error)?;
        Ok(())
    }

    /// Parses the contents of a Hadoop credentials file in either format.
    pub fn from_bytes(bytes: &[u8]) -> io::Result<Self> {
        ensure_remaining(&bytes, 5)?;
        let (magic, mut content) = bytes.split_at(TOKEN_STORAGE_MAGIC.len());
        if magic != TOKEN_STORAGE_MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Invalid Hadoop credentials file header",
            ));
        }

        let format = content.get_u8();
        if format == SerializedFormat::Writable.tag() {
            Self::parse_writable(&mut content)
        } else if format == SerializedFormat::Protobuf.tag() {
            Self::parse_protobuf(content)
        } else {
            Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Unknown token format",
            ))
        }
    }

    /// Serializes the credentials like Java's `Credentials.writeTokenStorageToStream`. This is
    /// also the format YARN expects in a container launch context's tokens.
    pub fn to_bytes(&self, format: SerializedFormat) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(TOKEN_STORAGE_MAGIC);
        buf.push(format.tag());
        match format {
            SerializedFormat::Writable => self.write_writable(&mut buf),
            SerializedFormat::Protobuf => self.write_protobuf(&mut buf),
        }
        buf
    }

    fn parse_writable(reader: &mut impl Buf) -> io::Result<Self> {
        let token_count = parse_length(reader)?;
        let mut credentials = Self::new();
        let mut token_positions = HashMap::new();

        for _ in 0..token_count {
            let alias = parse_vint_string(reader)?;

            let identifier = parse_bytes(reader)?;

            let password = parse_bytes(reader)?;

            let kind = parse_vint_string(reader)?;
            let service = parse_vint_string(reader)?;

            insert_parsed_entry(
                &mut credentials.tokens,
                &mut token_positions,
                Token {
                    alias,
                    identifier,
                    password,
                    kind,
                    service,
                },
                Token::alias,
            );
        }

        // Files written by older Hadoop versions may end after the tokens
        if reader.has_remaining() {
            let key_count = parse_length(reader)?;
            let mut key_positions = HashMap::new();
            for _ in 0..key_count {
                let alias = parse_vint_string(reader)?;
                let key = parse_bytes(reader)?;
                insert_parsed_entry(
                    &mut credentials.secret_keys,
                    &mut key_positions,
                    (alias, key),
                    |(alias, _)| alias,
                );
            }
        }

        Ok(credentials)
    }

    fn parse_protobuf(reader: impl Buf) -> io::Result<Self> {
        let storage = CredentialsProto::decode_length_delimited(reader)?;

        let mut credentials = Self::new();
        let mut token_positions = HashMap::new();
        for credential in storage.tokens {
            if let Some(proto) = credential.token {
                let mut token = Token::from(proto);
                token.alias = credential.alias;
                insert_parsed_entry(
                    &mut credentials.tokens,
                    &mut token_positions,
                    token,
                    Token::alias,
                );
            }
        }

        let mut key_positions = HashMap::new();
        for secret in storage.secrets {
            if let Some(key) = secret.secret {
                insert_parsed_entry(
                    &mut credentials.secret_keys,
                    &mut key_positions,
                    (secret.alias, key),
                    |(alias, _)| alias,
                );
            }
        }
        Ok(credentials)
    }

    fn write_writable(&self, buf: &mut Vec<u8>) {
        write_vlong(buf, self.tokens.len() as i64);
        for token in &self.tokens {
            write_bytes(buf, token.alias.as_bytes());
            write_bytes(buf, &token.identifier);
            write_bytes(buf, &token.password);
            write_bytes(buf, token.kind.as_bytes());
            write_bytes(buf, token.service.as_bytes());
        }

        write_vlong(buf, self.secret_keys.len() as i64);
        for (alias, key) in &self.secret_keys {
            write_bytes(buf, alias.as_bytes());
            write_bytes(buf, key);
        }
    }

    fn write_protobuf(&self, buf: &mut Vec<u8>) {
        let storage = CredentialsProto {
            tokens: self
                .tokens
                .iter()
                .map(|token| CredentialsKvProto {
                    alias: token.alias.clone(),
                    token: Some(token.to_proto()),
                    secret: None,
                })
                .collect(),
            secrets: self
                .secret_keys
                .iter()
                .map(|(alias, key)| CredentialsKvProto {
                    alias: alias.clone(),
                    token: None,
                    secret: Some(key.clone()),
                })
                .collect(),
        };
        storage
            .encode_length_delimited(buf)
            .expect("a Vec has unlimited capacity");
    }
}

/// Keep the first position and last value for each alias without scanning previously read entries.
fn insert_parsed_entry<T>(
    entries: &mut Vec<T>,
    positions: &mut HashMap<String, usize>,
    entry: T,
    alias: impl FnOnce(&T) -> &str,
) {
    let end = entries.len();
    let position = *positions.entry(alias(&entry).to_owned()).or_insert(end);
    if position == end {
        entries.push(entry);
    } else {
        entries[position] = entry;
    }
}

impl From<Vec<Token>> for Credentials {
    /// Collects tokens, using each token's service as its alias.
    fn from(tokens: Vec<Token>) -> Self {
        let mut credentials = Self::new();
        for token in tokens {
            credentials.add_token(token.service.clone(), token);
        }
        credentials
    }
}

impl std::fmt::Debug for Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Credentials")
            .field("tokens", &self.tokens)
            .field(
                "secret_keys",
                &self
                    .secret_keys
                    .iter()
                    .map(|(alias, _)| alias.as_str())
                    .collect::<Vec<_>>(),
            )
            .finish()
    }
}

impl From<TokenProto> for Token {
    fn from(value: TokenProto) -> Self {
        Self {
            alias: String::new(),
            identifier: value.identifier,
            password: value.password,
            kind: value.kind,
            service: value.service,
        }
    }
}

impl std::fmt::Debug for Token {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Token")
            .field("alias", &self.alias)
            .field("kind", &self.kind)
            .field("service", &self.service)
            .field("identifier_len", &self.identifier.len())
            .field("password", &"[REDACTED]")
            .finish()
    }
}

fn ensure_remaining(reader: &impl Buf, length: usize) -> io::Result<()> {
    if reader.remaining() < length {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "truncated Hadoop Writable data",
        ));
    }
    Ok(())
}

/// Parse a non-negative vlong length.
fn parse_length(reader: &mut impl Buf) -> io::Result<usize> {
    let length = parse_vlong(reader)?;
    usize::try_from(length).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid length {length} in Hadoop Writable data"),
        )
    })
}

/// Parse a byte array prefixed with its length as a vlong.
fn parse_bytes(reader: &mut impl Buf) -> io::Result<Vec<u8>> {
    let length = parse_length(reader)?;
    ensure_remaining(reader, length)?;
    Ok(reader.copy_to_bytes(length).to_vec())
}

/// Adapted from WritableUtils.writeVLong in Hadoop
fn write_vlong(buf: &mut Vec<u8>, value: i64) {
    if (-112..=127).contains(&value) {
        buf.push(value as u8);
        return;
    }

    let mut value = value;
    let mut length: i64 = -112;
    if value < 0 {
        value ^= -1;
        length = -120;
    }
    let mut tmp = value;
    while tmp != 0 {
        tmp >>= 8;
        length -= 1;
    }
    buf.push(length as u8);

    let byte_count = if length < -120 {
        -(length + 120)
    } else {
        -(length + 112)
    };
    for index in (0..byte_count).rev() {
        buf.push((value >> (index * 8)) as u8);
    }
}

/// Write a byte array prefixed with its length as a vint, like Hadoop's `Text` and `Token`.
fn write_bytes(buf: &mut Vec<u8>, bytes: &[u8]) {
    write_vlong(buf, bytes.len() as i64);
    buf.extend_from_slice(bytes);
}

/// Adapted from WritableUtils class in Hadoop
fn parse_vlong(reader: &mut impl Buf) -> io::Result<i64> {
    ensure_remaining(reader, 1)?;
    let first_byte = reader.get_i8();

    let length = if first_byte >= -112 {
        1
    } else if first_byte < -120 {
        -119 - first_byte
    } else {
        -111 - first_byte
    };

    if length == 1 {
        return Ok(first_byte as i64);
    }

    ensure_remaining(reader, (length - 1) as usize)?;
    let mut i = 0i64;
    for _ in 0..length - 1 {
        let b = reader.get_u8();
        i <<= 8;
        i |= b as i64;
    }

    let is_negative = first_byte < -120 || (-112..0).contains(&first_byte);

    Ok(if is_negative { i ^ -1 } else { i })
}

fn parse_vint(reader: &mut impl Buf) -> io::Result<i32> {
    // Same method as a long, but it should just be in the int range
    let n = parse_vlong(reader)?;
    i32::try_from(n).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("vint {n} out of range in Hadoop Writable data"),
        )
    })
}

fn parse_string(reader: &mut impl Buf, length: i32) -> io::Result<String> {
    let length = usize::try_from(length).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid string length {length} in Hadoop Writable data"),
        )
    })?;
    ensure_remaining(reader, length)?;
    String::from_utf8(reader.copy_to_bytes(length).to_vec())
        .map_err(|_| io::Error::other("Failed to parse string from writable".to_string()))
}

/// Parse a string prefixed with the length as an int
#[allow(dead_code)]
fn parse_int_string(reader: &mut impl Buf) -> io::Result<Option<String>> {
    ensure_remaining(reader, 4)?;
    let length = reader.get_i32();
    let value = if length == -1 {
        None
    } else {
        Some(parse_string(reader, length)?)
    };
    Ok(value)
}

/// Parse a string prefixed with the length as a vint
fn parse_vint_string(reader: &mut impl Buf) -> io::Result<String> {
    let length = parse_vint(reader)?;
    parse_string(reader, length)
}

#[derive(Debug)]
pub struct UserInfo {
    pub real_user: Option<String>,
    pub effective_user: Option<String>,
}

#[derive(Debug)]
pub struct User {
    #[allow(dead_code)]
    tokens: Vec<Token>,
}

impl User {
    pub(crate) fn get() -> Self {
        let tokens = Token::from_token_file_env();
        User { tokens }
    }

    /// The first usable token of `kind` for any of `services`, tried in order.
    pub(crate) fn find_token(&self, kind: &str, services: &[String]) -> Option<&Token> {
        services
            .iter()
            .find_map(|service| self.get_token(kind, service))
    }

    pub(crate) fn get_token(&self, kind: &str, service: &str) -> Option<&Token> {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_millis() as i64);

        self.tokens
            .iter()
            .filter(|t| t.kind == kind && t.covers_service(service))
            .find(|t| {
                // Ignore any delegation tokens that are set to expire in the next 60 seconds.
                // Other token kinds don't use the delegation identifier format, so there is no
                // expiry to check.
                match TokenIdentifier::try_from(t.identifier.clone()) {
                    Ok(token_identifier) => {
                        debug!("Token Identifier: {:?}", token_identifier);
                        token_identifier.max_date > now_ms + 60000
                    }
                    Err(error) => {
                        debug!("Not checking expiry of {} token: {error}", t.kind);
                        true
                    }
                }
            })
    }

    pub fn get_user_info_from_principal(
        principal: &str,
        effective_user: Option<String>,
    ) -> UserInfo {
        UserInfo {
            real_user: Some(User::get_user_from_principal(principal)),
            effective_user: effective_user.or_else(|| env::var(HADOOP_PROXY_USER).ok()),
        }
    }

    pub(crate) fn get_simple_user(effective_user: Option<String>) -> UserInfo {
        UserInfo {
            real_user: None,
            effective_user: Some(
                effective_user
                    .or_else(|| env::var(HADOOP_USER_NAME).ok())
                    .unwrap_or_else(|| username().unwrap_or_else(|_| "unknown".to_string())),
            ),
        }
    }

    pub fn get_user_info(effective_user: Option<String>, security_enabled: bool) -> UserInfo {
        if security_enabled && let Ok(principal) = GssapiSession::get_default_principal() {
            let user_info = User::get_user_info_from_principal(&principal, effective_user);
            return user_info;
        }

        User::get_simple_user(effective_user)
    }

    fn get_user_from_principal(principal: &str) -> String {
        // If there's a /, take the part before it.
        if let Some(index) = principal.find('/') {
            principal[0..index].to_string()
        } else if let Some(index) = principal.find('@') {
            principal[0..index].to_string()
        } else {
            principal.to_string()
        }
    }
}

/// Whether the addresses in `service` are all named by `token_service`. See `get_token`.
fn service_covers(token_service: &str, service: &str) -> bool {
    let named: Vec<&str> = token_service.split(',').map(str::trim).collect();
    let wanted: Vec<&str> = service
        .split(',')
        .map(str::trim)
        .filter(|address| !address.is_empty())
        .collect();
    !wanted.is_empty() && wanted.iter().all(|address| named.contains(address))
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use tempfile::NamedTempFile;

    use super::*;

    #[test]
    fn test_get_user_info_uses_provided_effective_user_for_simple_auth() {
        let user_info = User::get_user_info(Some("alice".to_string()), false);

        assert_eq!(user_info.real_user, None);
        assert_eq!(user_info.effective_user.as_deref(), Some("alice"));
    }

    #[test]
    fn test_load_writable_token() {
        use base64::{Engine as _, engine::general_purpose};
        let b64_token = "SERUUwABDjEyNy4wLjAuMTo5MDAwLgAaaGRmcy9sb2NhbGhvc3RARVhBTVBMRS5DT00AAIoBiX/hghSKAYmj7gYUAQIUadF4ni3ObKqU8niv40WBFsGhFm4VSERGU19ERUxFR0FUSU9OX1RPS0VODjEyNy4wLjAuMTo5MDAwAA==";
        let mut token_file = NamedTempFile::new().unwrap();
        token_file
            .write_all(
                general_purpose::STANDARD
                    .decode(b64_token)
                    .unwrap()
                    .as_slice(),
            )
            .unwrap();
        token_file.flush().unwrap();

        let tokens = Token::read_token_file(token_file.path()).unwrap();

        assert_eq!(tokens.len(), 1);
        assert_eq!(tokens[0].kind, "HDFS_DELEGATION_TOKEN");
        assert_eq!(tokens[0].service, "127.0.0.1:9000");

        let token_identifier: TokenIdentifier = tokens[0].identifier.clone().try_into().unwrap();
        assert_eq!(token_identifier.max_date, 1690672432660)
    }

    #[test]
    fn test_load_protobuf_token() {
        use base64::{Engine as _, engine::general_purpose};
        let b64_token = "SERUUwGBAQp/Cg5sb2NhbGhvc3Q6OTAwMBJtCi4AGmhkZnMvbG9jYWxob3N0QEVYQU1QTEUuQ09NAACKAYiiTtt9igGIxltffQECEhQoROcYNFMxMuoK9UHlAna6ZmhQSBoVSERGU19ERUxFR0FUSU9OX1RPS0VOIg4xMjcuMC4wLjE6OTAwMA==";
        let mut token_file = NamedTempFile::new().unwrap();
        token_file
            .write_all(
                general_purpose::STANDARD
                    .decode(b64_token)
                    .unwrap()
                    .as_slice(),
            )
            .unwrap();
        token_file.flush().unwrap();

        let tokens = Token::read_token_file(token_file.path()).unwrap();

        assert_eq!(tokens.len(), 1);
        assert_eq!(tokens[0].kind, "HDFS_DELEGATION_TOKEN");
        assert_eq!(tokens[0].service, "127.0.0.1:9000");

        let token_identifier: TokenIdentifier = tokens[0].identifier.clone().try_into().unwrap();
        assert_eq!(token_identifier.max_date, 1686955057021)
    }

    #[test]
    fn test_truncated_token_files_return_errors() {
        let mut token_file = NamedTempFile::new().unwrap();
        // Writable format claiming one token, then ending.
        token_file.write_all(b"HDTS\x00\x01").unwrap();
        token_file.flush().unwrap();
        assert!(Token::read_token_file(token_file.path()).is_err());

        let mut token_file = NamedTempFile::new().unwrap();
        token_file.write_all(b"HD").unwrap();
        token_file.flush().unwrap();
        assert!(Token::read_token_file(token_file.path()).is_err());
    }

    #[test]
    fn test_non_delegation_identifiers_are_rejected_without_panicking() {
        // A protobuf-encoded identifier, as YARN uses for AMRM and NM tokens.
        let identifier = vec![0x0a, 0x04, 0x08, 0x01, 0x10, 0x02];
        assert!(TokenIdentifier::try_from(identifier).is_err());
        assert!(TokenIdentifier::try_from(Vec::new()).is_err());
    }

    #[test]
    fn test_find_token_tries_services_in_order() {
        let token = |service: &str| Token::new(b"id".to_vec(), b"pw".to_vec(), "KIND", service);
        let user = User {
            tokens: vec![token("namenode:9000"), token("10.0.0.1:9000")],
        };
        let services = |names: &[&str]| {
            names
                .iter()
                .map(|name| name.to_string())
                .collect::<Vec<_>>()
        };

        let found = user
            .find_token("KIND", &services(&["10.0.0.1:9000", "namenode:9000"]))
            .unwrap();
        assert_eq!(found.service(), "10.0.0.1:9000");
        let found = user
            .find_token("KIND", &services(&["10.0.0.2:9000", "namenode:9000"]))
            .unwrap();
        assert_eq!(found.service(), "namenode:9000");
        assert!(
            user.find_token("KIND", &services(&["other:9000"]))
                .is_none()
        );
    }

    #[test]
    fn test_get_token_accepts_tokens_without_delegation_identifiers() {
        let user = User {
            tokens: vec![Token::new(
                vec![0x0a, 0x04, 0x08, 0x01, 0x10, 0x02],
                b"password".to_vec(),
                "YARN_AM_RM_TOKEN",
                "127.0.0.1:8030",
            )],
        };

        let token = user
            .get_token("YARN_AM_RM_TOKEN", "127.0.0.1:8030")
            .unwrap();
        assert_eq!(token.kind(), "YARN_AM_RM_TOKEN");
        assert!(user.get_token("YARN_AM_RM_TOKEN", "other:8030").is_none());
    }

    #[test]
    fn test_token_debug_redacts_password() {
        let token = Token::new(b"id".to_vec(), b"secret-password".to_vec(), "KIND", "svc");
        let debug = format!("{token:?}");
        assert!(!debug.contains("secret"), "{debug}");
        assert!(debug.contains("KIND"));
    }

    #[test]
    fn test_token_proto_round_trip() {
        let token = Token::new(b"id".to_vec(), b"pw".to_vec(), "KIND", "svc");
        assert_eq!(Token::from(token.to_proto()), token);
    }

    /// Token files written by Java, in the Writable and protobuf formats.
    const JAVA_WRITABLE_TOKEN_FILE: &str = "SERUUwABDjEyNy4wLjAuMTo5MDAwLgAaaGRmcy9sb2NhbGhvc3RARVhBTVBMRS5DT00AAIoBiX/hghSKAYmj7gYUAQIUadF4ni3ObKqU8niv40WBFsGhFm4VSERGU19ERUxFR0FUSU9OX1RPS0VODjEyNy4wLjAuMTo5MDAwAA==";
    const JAVA_PROTOBUF_TOKEN_FILE: &str = "SERUUwGBAQp/Cg5sb2NhbGhvc3Q6OTAwMBJtCi4AGmhkZnMvbG9jYWxob3N0QEVYQU1QTEUuQ09NAACKAYiiTtt9igGIxltffQECEhQoROcYNFMxMuoK9UHlAna6ZmhQSBoVSERGU19ERUxFR0FUSU9OX1RPS0VOIg4xMjcuMC4wLjE6OTAwMA==";

    fn decode(b64: &str) -> Vec<u8> {
        use base64::{Engine as _, engine::general_purpose};
        general_purpose::STANDARD.decode(b64).unwrap()
    }

    #[test]
    fn test_credentials_rewrite_java_token_files_byte_for_byte() {
        for (b64, format) in [
            (JAVA_WRITABLE_TOKEN_FILE, SerializedFormat::Writable),
            (JAVA_PROTOBUF_TOKEN_FILE, SerializedFormat::Protobuf),
        ] {
            let java_bytes = decode(b64);
            let credentials = Credentials::from_bytes(&java_bytes).unwrap();
            assert_eq!(credentials.tokens().len(), 1);
            assert_eq!(credentials.to_bytes(format), java_bytes, "{format:?}");
        }
    }

    #[test]
    fn test_credentials_round_trip_tokens_and_secret_keys() {
        let mut credentials = Credentials::new();
        credentials.add_token(
            "127.0.0.1:9000",
            Token::new(
                vec![1; 300],
                vec![2; 20],
                "HDFS_DELEGATION_TOKEN",
                "127.0.0.1:9000",
            ),
        );
        credentials.add_token(
            "rm",
            Token::new(
                b"id".to_vec(),
                b"pw".to_vec(),
                "RM_DELEGATION_TOKEN",
                "rm:8032",
            ),
        );
        credentials.add_secret_key("secret", vec![7; 129]);

        for format in [SerializedFormat::Writable, SerializedFormat::Protobuf] {
            let bytes = credentials.to_bytes(format);
            let read = Credentials::from_bytes(&bytes).unwrap();
            assert_eq!(read, credentials, "{format:?}");
            assert_eq!(read.token("rm").unwrap().service(), "rm:8032");
            assert_eq!(read.secret_key("secret"), Some(&[7u8; 129][..]));
        }

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("tokens");
        credentials
            .write_token_file(&path, SerializedFormat::default())
            .unwrap();
        assert_eq!(Token::read_token_file(&path).unwrap().len(), 2);
    }

    #[test]
    fn test_credentials_files_are_private_and_replaced_atomically() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("tokens");
        // An existing world-readable file must not keep its permissions.
        fs::write(&path, b"old").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        }

        let credentials = Credentials::from(vec![Token::new(
            b"id".to_vec(),
            b"pw".to_vec(),
            "KIND",
            "svc",
        )]);
        credentials
            .write_token_file(&path, SerializedFormat::default())
            .unwrap();

        assert_eq!(Credentials::read_token_file(&path).unwrap(), credentials);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        // No temporary files are left behind.
        assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 1);
    }

    #[test]
    fn credentials_parsing_keeps_last_entry_for_each_alias() {
        let mut old_token = Token::new(vec![1], vec![2], "KIND", "service:8020");
        old_token.alias = "token".to_owned();
        let mut new_token = old_token.clone();
        new_token.identifier = vec![3];
        let mut other_token = old_token.clone();
        other_token.alias = "other".to_owned();

        // Build input with duplicate aliases without using the deduplicating public API.
        let input = Credentials {
            tokens: vec![old_token, other_token.clone(), new_token.clone()],
            secret_keys: vec![("key".to_owned(), vec![1]), ("key".to_owned(), vec![2])],
        };
        for format in [SerializedFormat::Writable, SerializedFormat::Protobuf] {
            let mut parsed = Credentials::from_bytes(&input.to_bytes(format)).unwrap();
            assert_eq!(parsed.secret_key("key"), Some(&[2][..]), "{format:?}");
            assert_eq!(
                parsed.tokens(),
                &[new_token.clone(), other_token.clone()],
                "{format:?}"
            );
            assert_eq!(
                parsed.remove_token("token"),
                Some(new_token.clone()),
                "{format:?}"
            );
            assert!(parsed.remove_token("token").is_none(), "{format:?}");
        }
    }

    #[test]
    fn test_credentials_replace_entries_with_the_same_alias() {
        let token = |id: &[u8]| Token::new(id.to_vec(), b"pw".to_vec(), "KIND", "svc");
        let mut credentials = Credentials::from(vec![token(b"old")]);
        assert_eq!(credentials.token("svc").unwrap().identifier(), b"old");

        let mut other = Credentials::new();
        other.add_token("svc", token(b"new"));
        other.add_secret_key("key", b"value".to_vec());
        credentials.merge(other);

        assert_eq!(credentials.tokens().len(), 1);
        assert_eq!(credentials.token("svc").unwrap().identifier(), b"new");
        assert_eq!(
            credentials.remove_token("svc").unwrap().identifier(),
            b"new"
        );
        assert!(credentials.remove_token("svc").is_none());
        assert!(credentials.tokens().is_empty());
        assert_eq!(credentials.secret_key("key"), Some(&b"value"[..]));
        assert!(!format!("{credentials:?}").contains("value"));
    }

    #[test]
    fn test_vlong_round_trip() {
        for value in [
            0,
            1,
            -1,
            127,
            128,
            -112,
            -113,
            255,
            256,
            65_535,
            i32::MAX as i64,
            i32::MIN as i64,
            1_690_672_432_660,
            i64::MAX,
            i64::MIN,
        ] {
            let mut buf = Vec::new();
            write_vlong(&mut buf, value);
            let mut reader = Bytes::from(buf);
            assert_eq!(parse_vlong(&mut reader).unwrap(), value);
            assert!(!reader.has_remaining(), "{value}");
        }
    }

    #[test]
    fn token_covers_whole_addresses_of_its_service() {
        let token = Token::new(
            Vec::new(),
            Vec::new(),
            "RM_DELEGATION_TOKEN",
            "10.0.0.1:8032,10.0.0.2:8032",
        );

        assert!(token.covers_service("10.0.0.1:8032"));
        assert!(token.covers_service("10.0.0.2:8032,10.0.0.1:8032"));
        // Substrings of an address are not the address
        assert!(!token.covers_service("10.0.0.1:803"));
        assert!(!token.covers_service("10.0.0.3:8032"));
        assert!(!token.covers_service("10.0.0.1:8032,10.0.0.3:8032"));
        assert!(!token.covers_service(""));
    }
}
