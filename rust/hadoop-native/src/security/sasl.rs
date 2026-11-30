use bytes::{Buf, Bytes, BytesMut};
use log::debug;
use prost::Message;
use std::io;
use std::sync::{Arc, Mutex};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    net::tcp::{OwnedReadHalf, OwnedWriteHalf},
    runtime::Handle,
};

use crate::config::Configuration;
use crate::proto::common::{
    RpcKindProto, RpcRequestHeaderProto, RpcResponseHeaderProto, RpcSaslProto,
    rpc_response_header_proto::RpcStatusProto,
    rpc_sasl_proto::{SaslAuth, SaslState},
};
use crate::security::DigestSaslSession;
use crate::{HadoopError as HdfsError, Result};

use super::RpcProtection;
use super::gssapi::GssapiSession;
use super::user::{Token, User, UserInfo};

const SASL_CALL_ID: i32 = -33;
/// Largest SASL response accepted, matching Hadoop's default `ipc.maximum.response.length`.
/// The length prefix comes from the peer before it has authenticated, so it must be bounded.
pub(crate) const MAX_SASL_RESPONSE_LENGTH: usize = 128 * 1024 * 1024;
/// Largest handshake message accepted before authentication completes
const MAX_HANDSHAKE_LENGTH: usize = 1024 * 1024;
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AuthMethod {
    Simple,
    Kerberos,
    Token,
}
impl AuthMethod {
    fn parse(method: &str) -> Option<Self> {
        match method {
            "SIMPLE" => Some(Self::Simple),
            "KERBEROS" => Some(Self::Kerberos),
            "TOKEN" => Some(Self::Token),
            _ => None,
        }
    }
}

pub trait SaslSession: Send + Sync {
    fn step(&mut self, token: Option<&[u8]>) -> Result<(Vec<u8>, bool)>;

    /// The protection the negotiated mechanism gives the connection's RPCs.
    fn protection(&self) -> RpcProtection;

    fn has_security_layer(&self) -> bool;

    /// Whether the mechanism finished, including authenticating the server where it does so.
    fn is_complete(&self) -> bool;

    fn encode(&mut self, buf: &[u8]) -> Result<Vec<u8>>;

    fn decode(&mut self, buf: &[u8]) -> Result<Vec<u8>>;

    fn get_user_info(&self) -> Result<UserInfo>;
}

#[allow(clippy::too_many_arguments)]
/// Describes a SASL message without its payload, which can carry credentials or wrapped data.
fn sasl_summary(message: &RpcSaslProto) -> String {
    format!(
        "state={:?}, auths={}, token_length={:?}",
        SaslState::try_from(message.state).ok(),
        message.auths.len(),
        message.token.as_ref().map(Vec::len),
    )
}

/// Negotiates SASL on a connection whose header announced SASL. `token` is the token resolved
/// for this connection, so the same credential decides both the header and the mechanism.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn negotiate_sasl_session(
    stream: TcpStream,
    config: &Configuration,
    effective_user: Option<String>,
    auth: Option<std::sync::Arc<crate::security::ClientAuth>>,
    token: Option<Token>,
    explicit_token: bool,
    sasl: bool,
    handle: Handle,
    server_principal: Option<String>,
) -> Result<(UserInfo, SaslReader, SaslWriter)> {
    let (reader, writer) = stream.into_split();
    let mut reader = SaslReader::new(reader);
    let mut writer = SaslWriter::new(writer);

    let security_enabled = config.security_enabled();
    let token_present = token.is_some();
    // The caller decided with `needs_sasl` and told the server in the connection header
    if !sasl {
        return Ok((User::get_simple_user(effective_user), reader, writer));
    }

    // Checked before any mechanism is chosen, so a bad setting fails the connection
    let protections = required_protections(config)?;

    let rpc_sasl = RpcSaslProto {
        state: SaslState::Negotiate as i32,
        ..Default::default()
    };

    writer.send_sasl_message(&rpc_sasl).await?;

    let mut done = false;
    let mut negotiated = false;
    let mut session: Option<Box<dyn SaslSession>> = None;
    while !done {
        let mut response: Option<RpcSaslProto> = None;
        let mut message = reader.read_response().await?;
        debug!("Handling SASL message: {}", sasl_summary(&message));
        let state = SaslState::try_from(message.state).map_err(|_| {
            HdfsError::SASLError(format!("unknown SASL state {} from server", message.state))
        })?;
        match state {
            SaslState::Negotiate => {
                // A second offer would replace the mechanism in progress, and with it the check
                // that the server proved its identity
                if negotiated {
                    return Err(HdfsError::SASLError(
                        "The server sent SASL negotiation twice".to_string(),
                    ));
                }
                negotiated = true;
                let auths = std::mem::take(&mut message.auths);
                let effective_user = effective_user.clone();
                let auth = auth.clone();
                let token = token.clone();
                let server_principal = server_principal.clone();
                let protections = protections.clone();
                let (mut selected_auth, selected_session) = run_blocking(&handle, move || {
                    select_method(
                        &auths,
                        effective_user,
                        auth,
                        token,
                        security_enabled,
                        server_principal.as_deref(),
                        &protections,
                    )
                })
                .await?;
                session = selected_session;

                let token = if session.is_some() {
                    let (token, finished) =
                        step_session(&mut session, selected_auth.challenge.as_deref(), &handle)
                            .await?;
                    if finished {
                        return Err(HdfsError::SASLError(
                            "SASL negotiation finished too soon".to_string(),
                        ));
                    }
                    Some(token)
                } else {
                    done = true;
                    None
                };

                // Response shouldn't contain the challenge
                selected_auth.challenge = None;

                let r = RpcSaslProto {
                    state: SaslState::Initiate as i32,
                    auths: Vec::from([selected_auth]),
                    token: token.or(Some(Vec::new())),
                    ..Default::default()
                };
                response = Some(r);
            }
            SaslState::Challenge => {
                let (token, _) =
                    step_session(&mut session, message.token.as_deref(), &handle).await?;

                let r = RpcSaslProto {
                    state: SaslState::Response as i32,
                    token: Some(token),
                    ..Default::default()
                };
                response = Some(r);
            }
            SaslState::Success => {
                if let Some(token) = message.token.as_ref() {
                    let (_, finished) =
                        step_session(&mut session, Some(token.as_slice()), &handle).await?;
                    if !finished {
                        return Err(HdfsError::SASLError(
                            "Client not finished after server success".to_string(),
                        ));
                    }
                }
                done = true;
            }
            other => {
                return Err(HdfsError::SASLError(format!(
                    "unexpected SASL state {other:?} during negotiation"
                )));
            }
        }

        if let Some(r) = response {
            debug!("Sending SASL response: {}", sasl_summary(&r));
            writer.send_sasl_message(&r).await?;
        }
    }

    // A mechanism that hasn't finished, such as DIGEST-MD5 without the server's rspauth, has not
    // authenticated the server, so its session must not be used.
    if let Some(session) = session.as_ref()
        && !session.is_complete()
    {
        return Err(HdfsError::SASLError(
            "The server reported SASL success before authentication completed".to_string(),
        ));
    }

    // No session means the server asked for simple authentication. That is a downgrade when the
    // client is configured for secure authentication, like in Hadoop's Java client, or when the
    // caller supplied a token: the services that take one, such as YARN's ApplicationMaster and
    // NodeManager endpoints, never accept simple authentication.
    // A connection given its own token is to a service that issues tokens, which never accept
    // SIMPLE, so the fallback setting does not apply to it
    if session.is_none()
        && (security_enabled || token_present)
        && (explicit_token || !config.ipc_client_fallback_to_simple_auth_allowed())
    {
        return Err(HdfsError::SASLError(
            "The server only accepts SIMPLE authentication from this client, but the client is \
             configured for secure authentication or was given a token. Set \
             ipc.client.fallback-to-simple-auth-allowed to allow it"
                .to_string(),
        ));
    }

    // The mechanism must give at least the protection the client is configured to accept
    if let Some(session) = session.as_ref() {
        let negotiated = session.protection();
        if !protections.contains(&negotiated) {
            return Err(HdfsError::SASLError(format!(
                "The server protects RPCs with {negotiated:?}, which hadoop.rpc.protection does not allow"
            )));
        }
    }

    let user_info = if let Some(session) = session.as_ref() {
        session.get_user_info()?
    } else {
        User::get_simple_user(effective_user)
    };
    let session = session
        .filter(|x| {
            debug!("Has security layer: {:?}", x.has_security_layer());
            x.has_security_layer()
        })
        .map(|s| Arc::new(Mutex::new(s)));

    if let Some(session) = session {
        reader.set_session(Arc::clone(&session));
        writer.set_session(session);
    }
    Ok((user_info, reader, writer))
}

/// The protections a client accepts, from `hadoop.rpc.protection`. Like Hadoop, the default is
/// authentication only.
pub(crate) fn required_protections(config: &Configuration) -> Result<Vec<RpcProtection>> {
    let value = config
        .get("hadoop.rpc.protection")
        .unwrap_or("authentication");
    let mut protections = Vec::new();
    for item in value
        .split(',')
        .map(str::trim)
        .filter(|item| !item.is_empty())
    {
        protections.push(match item.to_ascii_lowercase().as_str() {
            "authentication" => RpcProtection::Authentication,
            "integrity" => RpcProtection::Integrity,
            "privacy" => RpcProtection::Privacy,
            other => {
                return Err(HdfsError::InvalidArgument(format!(
                    "unknown hadoop.rpc.protection value {other:?}"
                )));
            }
        });
    }
    if protections.is_empty() {
        protections.push(RpcProtection::Authentication);
    }
    Ok(protections)
}

/// Whether a connection negotiates SASL rather than use simple authentication. Like Hadoop's Java
/// client, it does when security is enabled or the connection has a token to authenticate with.
pub(crate) fn needs_sasl(security_enabled: bool, token: Option<&Token>) -> bool {
    security_enabled || token.is_some()
}

/// The token a connection authenticates with: the one supplied for it, or else the token of
/// `token_kind` for `services` in `HADOOP_TOKEN_FILE_LOCATION`. Reads the token file, so call it
/// off the async worker threads.
pub(crate) fn resolve_token(
    supplied: Option<Token>,
    use_token_file: bool,
    token_kind: &str,
    services: &[String],
) -> Option<Token> {
    supplied.or_else(|| {
        use_token_file
            .then(|| User::get().find_token(token_kind, services).cloned())
            .flatten()
    })
}

async fn step_session(
    session_slot: &mut Option<Box<dyn SaslSession>>,
    token: Option<&[u8]>,
    handle: &Handle,
) -> Result<(Vec<u8>, bool)> {
    let session = session_slot.take().ok_or_else(|| {
        HdfsError::SASLError("SASL session missing during negotiation".to_string())
    })?;
    let token = token.map(<[u8]>::to_vec);
    let (returned_session, result) = run_blocking(handle, move || {
        let mut session = session;
        let result = session.step(token.as_deref());
        Ok((session, result))
    })
    .await?;
    *session_slot = Some(returned_session);
    result
}

/// Runs blocking work, such as Kerberos or digest computation, on the connection's runtime.
async fn run_blocking<T, F>(handle: &Handle, operation: F) -> Result<T>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T> + Send + 'static,
{
    handle.spawn_blocking(operation).await.map_err(|error| {
        HdfsError::OperationFailed(format!("Blocking operation failed: {error}"))
    })?
}

/// Whether the mechanism the server names for `auth` is the one Hadoop uses for its method.
fn valid_mechanism(auth: &SaslAuth, method: AuthMethod) -> bool {
    matches!(
        (method, auth.mechanism.as_str()),
        (AuthMethod::Simple, "")
            | (AuthMethod::Token, "DIGEST-MD5")
            | (AuthMethod::Kerberos, "GSSAPI")
    )
}

/// Selects the mechanism to authenticate with from the server's offer. Authenticated methods are
/// preferred whatever order the server lists them in, and SIMPLE is only returned when nothing
/// else is usable. The caller decides whether accepting SIMPLE is allowed.
fn select_method(
    auths: &[SaslAuth],
    effective_user: Option<String>,
    client_auth: Option<std::sync::Arc<crate::security::ClientAuth>>,
    token: Option<Token>,
    security_enabled: bool,
    server_principal: Option<&str>,
    protections: &[RpcProtection],
) -> Result<(SaslAuth, Option<Box<dyn SaslSession>>)> {
    let offered = |method: AuthMethod| {
        auths.iter().filter(move |auth| {
            AuthMethod::parse(&auth.method) == Some(method) && valid_mechanism(auth, method)
        })
    };

    // A token is what a client in a container holds, so it wins over Kerberos whatever order the
    // server lists them in, as in Hadoop's UserGroupInformation
    if let (Some(token), Some(auth)) = (token.as_ref(), offered(AuthMethod::Token).next()) {
        let session = DigestSaslSession::from_token(
            auth.protocol().to_string(),
            auth.server_id().to_string(),
            token,
        )
        .with_protections(protections.to_vec());
        return Ok((auth.clone(), Some(Box::new(session))));
    }

    // Without Hadoop security the client has no Kerberos credentials to offer
    if let (true, Some(target)) = (security_enabled, server_principal) {
        for auth in offered(AuthMethod::Kerberos) {
            // Without a usable Kerberos credential, another offer may still work
            match GssapiSession::new(
                target,
                effective_user.clone(),
                client_auth.clone(),
                protections.to_vec(),
            ) {
                Ok(session) => return Ok((auth.clone(), Some(Box::new(session)))),
                Err(error) => log::debug!("Kerberos is not usable here: {error:?}"),
            }
        }
    }

    // SIMPLE is only used when nothing else is offered and usable
    match offered(AuthMethod::Simple).next() {
        Some(auth) => Ok((auth.clone(), None)),
        None => Err(HdfsError::NoSASLMechanism),
    }
}

pub(crate) struct SaslReader {
    stream: OwnedReadHalf,
    session: Option<Arc<Mutex<Box<dyn SaslSession>>>>,
    buffer: Bytes,
}

impl SaslReader {
    fn new(stream: OwnedReadHalf) -> Self {
        SaslReader {
            stream,
            session: None,
            buffer: Bytes::new(),
        }
    }

    fn set_session(&mut self, session: Arc<Mutex<Box<dyn SaslSession>>>) {
        self.session = Some(session);
    }

    async fn read_response(&mut self) -> Result<RpcSaslProto> {
        let mut buf = [0u8; 4];
        self.stream.read_exact(&mut buf).await?;

        let msg_length = u32::from_be_bytes(buf) as usize;
        // Before authentication only small handshake messages are expected. Wrapped responses
        // only follow authentication, so only they may be large.
        let limit = if self.session.is_some() {
            MAX_SASL_RESPONSE_LENGTH
        } else {
            MAX_HANDSHAKE_LENGTH
        };
        if msg_length > limit {
            return Err(HdfsError::SASLError(format!(
                "server sent a {msg_length} byte SASL message, over the {limit} byte limit"
            )));
        }

        let mut buf = BytesMut::zeroed(msg_length);
        self.stream.read_exact(&mut buf).await?;

        let mut bytes = buf.freeze();
        let rpc_response = RpcResponseHeaderProto::decode_length_delimited(&mut bytes)?;
        debug!("RPC response: {:?}", rpc_response);

        let status = RpcStatusProto::try_from(rpc_response.status).map_err(|_| {
            HdfsError::SASLError(format!("unknown RPC status {}", rpc_response.status))
        })?;
        match status {
            RpcStatusProto::Error => {
                return Err(HdfsError::RPCError(
                    rpc_response.exception_class_name().to_string(),
                    rpc_response.error_msg().to_string(),
                ));
            }
            RpcStatusProto::Fatal => {
                return Err(HdfsError::FatalRPCError(
                    rpc_response.exception_class_name().to_string(),
                    rpc_response.error_msg().to_string(),
                ));
            }
            _ => (),
        }

        let sasl_response = RpcSaslProto::decode_length_delimited(&mut bytes)?;
        Ok(sasl_response)
    }

    pub(crate) async fn read_exact(&mut self, buf: &mut [u8]) -> Result<usize> {
        if let Some(session) = self.session.clone() {
            let read_len = buf.len();
            let mut bytes_remaining = read_len;
            while bytes_remaining > 0 {
                if !self.buffer.has_remaining() {
                    let response = self.read_response().await?;
                    if response.state() != SaslState::Wrap {
                        return Err(HdfsError::SASLError(format!(
                            "expected a wrapped message, got {:?}",
                            response.state()
                        )));
                    }

                    let decoded = session.lock().unwrap().decode(response.token())?;
                    // An empty message makes no progress, so it would never satisfy the read
                    if decoded.is_empty() {
                        return Err(HdfsError::SASLError(
                            "server sent an empty wrapped message".to_string(),
                        ));
                    }
                    self.buffer = Bytes::from(decoded)
                }
                let copy_len = usize::min(bytes_remaining, self.buffer.remaining());
                let copy_start = read_len - bytes_remaining;
                self.buffer
                    .copy_to_slice(&mut buf[copy_start..(copy_start + copy_len)]);
                bytes_remaining -= copy_len;
            }

            Ok(read_len)
        } else {
            Ok(self.stream.read_exact(buf).await?)
        }
    }
}

pub(crate) struct SaslWriter {
    stream: OwnedWriteHalf,
    session: Option<Arc<Mutex<Box<dyn SaslSession>>>>,
}

impl SaslWriter {
    fn new(stream: OwnedWriteHalf) -> Self {
        SaslWriter {
            stream,
            session: None,
        }
    }

    fn set_session(&mut self, session: Arc<Mutex<Box<dyn SaslSession>>>) {
        self.session = Some(session);
    }

    fn create_request_header() -> RpcRequestHeaderProto {
        RpcRequestHeaderProto {
            rpc_kind: Some(RpcKindProto::RpcProtocolBuffer as i32),
            // RPC_FINAL_PACKET
            rpc_op: Some(0),
            call_id: SASL_CALL_ID,
            client_id: Vec::new(),
            retry_count: Some(-1),
            ..Default::default()
        }
    }

    async fn send_sasl_message(&mut self, message: &RpcSaslProto) -> io::Result<()> {
        // The message can carry credentials or wrapped RPC data, so only log its shape
        debug!("Sending SASL message: {}", sasl_summary(message));

        let header_buf = Self::create_request_header().encode_length_delimited_to_vec();
        let message_buf = message.encode_length_delimited_to_vec();
        let size = u32::try_from(header_buf.len() + message_buf.len()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "SASL message is too large")
        })?;

        self.stream.write_all(&size.to_be_bytes()).await?;
        self.stream.write_all(&header_buf).await?;
        self.stream.write_all(&message_buf).await?;
        self.stream.flush().await?;

        Ok(())
    }

    pub(crate) async fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        if let Some(session) = &self.session {
            let mut rpc_sasl = RpcSaslProto {
                state: SaslState::Wrap as i32,
                ..Default::default()
            };

            let encoded = session
                .lock()
                .unwrap()
                .encode(buf)
                .map_err(|error| io::Error::other(error.to_string()))?;

            rpc_sasl.token = Some(encoded);

            self.send_sasl_message(&rpc_sasl).await?;
        } else {
            self.stream.write_all(buf).await?
        }
        Ok(())
    }
}

impl std::fmt::Debug for SaslWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SaslWriter")
            .field("stream", &self.stream)
            .finish()
    }
}
#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::{MAX_SASL_RESPONSE_LENGTH, needs_sasl, select_method};
    use crate::config::Configuration;
    use crate::proto::common::rpc_sasl_proto::SaslAuth;
    use crate::security::user::Token;

    /// Selects with the default protections and no configured server principal
    fn select(
        auths: &[SaslAuth],
        effective_user: Option<String>,
        client_auth: Option<std::sync::Arc<crate::security::ClientAuth>>,
        token: Option<Token>,
        security_enabled: bool,
    ) -> crate::Result<(
        SaslAuth,
        Option<Box<dyn crate::security::sasl::SaslSession>>,
    )> {
        select_method(
            auths,
            effective_user,
            client_auth,
            token,
            security_enabled,
            None,
            &[
                crate::security::RpcProtection::Authentication,
                crate::security::RpcProtection::Integrity,
                crate::security::RpcProtection::Privacy,
            ],
        )
    }

    fn auth(method: &str, mechanism: &str) -> SaslAuth {
        SaslAuth {
            method: method.to_owned(),
            mechanism: mechanism.to_owned(),
            protocol: Some(String::new()),
            server_id: Some("default".to_owned()),
            challenge: None,
        }
    }

    fn token() -> Token {
        Token::new(
            b"identifier".to_vec(),
            b"password".to_vec(),
            "YARN_AM_RM_TOKEN",
            "",
        )
    }

    #[test]
    fn sasl_is_needed_when_security_is_enabled_or_a_token_is_present() {
        let simple = Configuration::new(None, None).unwrap();
        let kerberos = Configuration::new(
            None,
            Some(HashMap::from([(
                "hadoop.security.authentication".to_owned(),
                "kerberos".to_owned(),
            )])),
        )
        .unwrap();
        let token = token();

        assert!(!needs_sasl(simple.security_enabled(), None));
        assert!(needs_sasl(simple.security_enabled(), Some(&token)));
        assert!(needs_sasl(kerberos.security_enabled(), None));
    }

    #[test]
    fn explicit_token_selects_token_auth() {
        let (selected, session) = select(
            &[auth("TOKEN", "DIGEST-MD5")],
            None,
            None,
            Some(token()),
            false,
        )
        .unwrap();

        assert_eq!(selected.method, "TOKEN");
        assert!(session.is_some());
    }

    #[test]
    fn token_is_preferred_over_simple_in_any_server_order() {
        for offer in [
            [auth("SIMPLE", ""), auth("TOKEN", "DIGEST-MD5")],
            [auth("TOKEN", "DIGEST-MD5"), auth("SIMPLE", "")],
        ] {
            let (selected, session) = select(&offer, None, None, Some(token()), false).unwrap();
            assert_eq!(selected.method, "TOKEN");
            assert!(session.is_some());
        }
    }

    #[test]
    fn simple_is_only_selected_when_nothing_else_is_usable() {
        let (selected, session) = select(&[auth("SIMPLE", "")], None, None, None, false).unwrap();
        assert_eq!(selected.method, "SIMPLE");
        assert!(session.is_none());
    }

    #[test]
    fn kerberos_is_skipped_when_security_is_disabled() {
        let (selected, _) = select(
            &[auth("KERBEROS", "GSSAPI"), auth("TOKEN", "DIGEST-MD5")],
            None,
            None,
            Some(token()),
            false,
        )
        .unwrap();

        assert_eq!(selected.method, "TOKEN");
    }

    #[test]
    fn mechanisms_must_match_their_method() {
        // A TOKEN offer with a Kerberos mechanism is not one Hadoop would accept
        let error = select(&[auth("TOKEN", "GSSAPI")], None, None, Some(token()), false)
            .err()
            .unwrap();
        assert!(matches!(error, crate::HadoopError::NoSASLMechanism));
    }

    #[test]
    fn token_auth_without_a_token_has_no_mechanism() {
        let error = select(&[auth("TOKEN", "DIGEST-MD5")], None, None, None, false)
            .err()
            .unwrap();

        assert!(matches!(error, crate::HadoopError::NoSASLMechanism));
    }

    #[test]
    fn response_length_is_bounded() {
        assert_eq!(MAX_SASL_RESPONSE_LENGTH, 128 * 1024 * 1024);
    }

    #[test]
    fn protections_come_from_hadoop_rpc_protection() {
        let default = Configuration::new(None, None).unwrap();
        assert_eq!(
            super::required_protections(&default).unwrap(),
            vec![crate::security::RpcProtection::Authentication]
        );

        let privacy = Configuration::new(
            None,
            Some(HashMap::from([(
                "hadoop.rpc.protection".to_owned(),
                "integrity, privacy".to_owned(),
            )])),
        )
        .unwrap();
        assert_eq!(
            super::required_protections(&privacy).unwrap(),
            vec![
                crate::security::RpcProtection::Integrity,
                crate::security::RpcProtection::Privacy
            ]
        );

        let invalid = Configuration::new(
            None,
            Some(HashMap::from([(
                "hadoop.rpc.protection".to_owned(),
                "secret".to_owned(),
            )])),
        )
        .unwrap();
        assert!(super::required_protections(&invalid).is_err());
    }

    #[test]
    fn kerberos_targets_the_configured_principal() {
        assert_eq!(
            crate::security::server_principal("yarn/_HOST@EXAMPLE.COM", "RM1.example.com"),
            "yarn/rm1.example.com@EXAMPLE.COM"
        );
        assert_eq!(
            crate::security::server_principal("nn/nn1@EXAMPLE.COM", "nn1"),
            "nn/nn1@EXAMPLE.COM"
        );
    }

    #[test]
    fn kerberos_needs_a_configured_principal() {
        let kerberos = vec![auth("KERBEROS", "GSSAPI")];
        let error = select_method(
            &kerberos,
            None,
            None,
            None,
            true,
            None,
            &[crate::security::RpcProtection::Authentication],
        )
        .err()
        .unwrap();
        // Kerberos without a configured principal is not usable, so nothing else is offered
        assert!(
            matches!(error, crate::HadoopError::NoSASLMechanism),
            "{error:?}"
        );
    }
}
