use std::io::ErrorKind;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

use bytes::Bytes;
use hadoop_native::rpc::{RpcConnection, RpcConnectionOptions};
use hadoop_native::security::ClientAuth;
use log::{debug, warn};
use prost::Message;
use rand::RngExt;
use tokio::runtime::Handle;

use crate::config::Configuration;
use crate::{Result, YarnError};

const STANDBY_EXCEPTION: &str = "org.apache.hadoop.ipc.StandbyException";
const RETRIABLE_EXCEPTION: &str = "org.apache.hadoop.ipc.RetriableException";
const SASL_EXCEPTION: &str = "javax.security.sasl.SaslException";
const GSS_EXCEPTION: &str = "org.ietf.jgss.GSSException";
const ACCESS_CONTROL_EXCEPTION: &str = "org.apache.hadoop.security.AccessControlException";
const AUTHORIZATION_EXCEPTION: &str = "org.apache.hadoop.security.authorize.AuthorizationException";
const INVALID_TOKEN_EXCEPTION: &str = "org.apache.hadoop.security.token.SecretManager$InvalidToken";

/// Hadoop RPC protocol name for ResourceManager client calls.
pub const APPLICATION_CLIENT_PROTOCOL: &str =
    "org.apache.hadoop.yarn.api.ApplicationClientProtocolPB";
/// Delegation token kind used by ResourceManager client calls.
pub const RM_DELEGATION_TOKEN_KIND: &str = "RM_DELEGATION_TOKEN";

/// RPC identity and token lookup values for a YARN protocol.
#[derive(Debug, Clone)]
pub struct RpcProtocol {
    /// Fully qualified Hadoop RPC protocol class name.
    pub protocol: String,
    /// Hadoop token kind used for authentication.
    pub token_kind: String,
    /// Token service used to select credentials for this protocol.
    pub token_service: String,
}

impl RpcProtocol {
    /// Create protocol settings from the Hadoop RPC name and token metadata.
    pub fn new(
        protocol: impl Into<String>,
        token_kind: impl Into<String>,
        token_service: impl Into<String>,
    ) -> Self {
        Self {
            protocol: protocol.into(),
            token_kind: token_kind.into(),
            token_service: token_service.into(),
        }
    }

    /// ResourceManager client protocol settings for the given token service.
    pub fn application_client(token_service: impl Into<String>) -> Self {
        Self::new(
            APPLICATION_CLIENT_PROTOCOL,
            RM_DELEGATION_TOKEN_KIND,
            token_service,
        )
    }

    /// ResourceManager client protocol settings with the token service derived from the RM
    /// endpoints and `hadoop.security.token.service.use_ip` in the configuration.
    ///
    /// Use with [`YarnProxy::new`] or [`YarnProxy::with_addresses`].
    pub fn application_client_auto() -> Self {
        Self::application_client("")
    }
}

#[derive(Debug)]
struct ProxyConnection {
    address: String,
    inner: tokio::sync::Mutex<Option<RpcConnection<()>>>,
    rpc_protocol: RpcProtocol,
    /// This endpoint's own token service, also looked up when a token isn't found under the
    /// protocol's token service, like Hadoop's token selectors do.
    token_service_aliases: Vec<String>,
    effective_user: Option<String>,
    auth: Option<Arc<ClientAuth>>,
    config: Arc<Configuration>,
    handle: Handle,
}

#[derive(Debug)]
enum ProxyCallError {
    BeforeRequest(YarnError),
    AfterRequest(YarnError),
}

impl ProxyCallError {
    fn before_request(error: YarnError) -> Self {
        Self::BeforeRequest(error)
    }

    fn after_request(error: YarnError) -> Self {
        Self::AfterRequest(error)
    }

    fn error(&self) -> &YarnError {
        match self {
            Self::BeforeRequest(error) | Self::AfterRequest(error) => error,
        }
    }

    /// Converts this into the error that [`YarnProxy::call`] returns.
    ///
    /// Only an exception the server raised for the request is mapped to a dedicated variant,
    /// such as [`YarnError::ApplicationNotFound`]. Connection and authentication errors are
    /// returned unchanged.
    fn into_error(self) -> YarnError {
        match self {
            Self::AfterRequest(YarnError::RPCError(exception, message)) => {
                YarnError::from_rpc_exception(exception, message)
            }
            Self::BeforeRequest(error) | Self::AfterRequest(error) => error,
        }
    }

    fn is_pre_request_connection_error(&self) -> bool {
        matches!(self, Self::BeforeRequest(YarnError::IOError(_)))
    }
}

impl ProxyConnection {
    fn new(
        address: String,
        rpc_protocol: RpcProtocol,
        effective_user: Option<String>,
        auth: Option<Arc<ClientAuth>>,
        config: Arc<Configuration>,
        handle: Handle,
    ) -> Self {
        let endpoint_service = config.token_service(&address);
        let token_service_aliases = if endpoint_service == rpc_protocol.token_service {
            Vec::new()
        } else {
            vec![endpoint_service]
        };
        Self {
            address,
            inner: tokio::sync::Mutex::new(None),
            rpc_protocol,
            token_service_aliases,
            effective_user,
            auth,
            config,
            handle,
        }
    }

    async fn call(
        &self,
        method_name: &str,
        message: &[u8],
        write: bool,
    ) -> std::result::Result<Bytes, ProxyCallError> {
        for attempt in 0..2 {
            let rpc_response = {
                let mut connection = self.inner.lock().await;
                match &mut *connection {
                    Some(connection) if connection.is_alive() => (),
                    cached => {
                        *cached = Some(
                            RpcConnection::connect_with_token_service_aliases(
                                &self.address,
                                RpcConnectionOptions {
                                    protocol: &self.rpc_protocol.protocol,
                                    token_kind: &self.rpc_protocol.token_kind,
                                    token_service: &self.rpc_protocol.token_service,
                                    effective_user: self.effective_user.clone(),
                                    auth: self.auth.clone(),
                                    token: None,
                                },
                                &self.token_service_aliases,
                                None,
                                &self.config,
                                &self.handle,
                            )
                            .await
                            .map_err(|error| ProxyCallError::before_request(error.into()))?,
                        );
                    }
                }

                connection.as_ref().unwrap().call(method_name, message)
            };

            match rpc_response.await.map_err(YarnError::from) {
                Ok(bytes) => return Ok(bytes),
                Err(YarnError::IOError(error)) if !write && attempt == 0 => {
                    warn!("IO error on YARN RPC call, retrying: {error:?}");
                    *self.inner.lock().await = None;
                }
                Err(error) => return Err(ProxyCallError::after_request(error)),
            }
        }

        unreachable!()
    }
}

/// YARN RPC proxy with lazy connections and endpoint failover.
///
/// Calls use the raw protobuf request and response bytes. The `write` flag
/// controls whether a lost response may be retried, since a write may already
/// have been applied by the ResourceManager.
#[derive(Debug)]
pub struct YarnProxy {
    connections: Vec<ProxyConnection>,
    current_active: AtomicUsize,
    failover_max_attempts: u32,
    failover_sleep_base_ms: u64,
    failover_sleep_max_ms: u64,
}

impl YarnProxy {
    /// Create a proxy for the ResourceManager addresses in `config`.
    pub fn new(
        config: Arc<Configuration>,
        rpc_protocol: RpcProtocol,
        effective_user: Option<String>,
        auth: Option<Arc<ClientAuth>>,
        handle: Handle,
    ) -> Result<Self> {
        let addresses = config.resource_manager_addresses()?;
        Self::with_addresses(
            addresses,
            config,
            rpc_protocol,
            effective_user,
            auth,
            handle,
        )
    }

    /// Create a proxy for explicit `host:port` endpoints.
    ///
    /// Use this for YARN services whose endpoint is supplied by another
    /// protocol response, such as a NodeManager returned by the ResourceManager.
    pub fn with_addresses(
        addresses: Vec<String>,
        config: Arc<Configuration>,
        rpc_protocol: RpcProtocol,
        effective_user: Option<String>,
        auth: Option<Arc<ClientAuth>>,
        handle: Handle,
    ) -> Result<Self> {
        if addresses.is_empty() || addresses.iter().any(|address| address.trim().is_empty()) {
            return Err(YarnError::InvalidArgument(
                "YARN RPC proxy requires non-empty endpoints".to_owned(),
            ));
        }

        let rpc_protocol = if rpc_protocol.token_service.is_empty() {
            RpcProtocol {
                token_service: config.rm_token_service(&addresses),
                ..rpc_protocol
            }
        } else {
            rpc_protocol
        };

        let connections: Vec<ProxyConnection> = addresses
            .into_iter()
            .map(|address| {
                ProxyConnection::new(
                    address,
                    rpc_protocol.clone(),
                    effective_user.clone(),
                    auth.clone(),
                    Arc::clone(&config),
                    handle.clone(),
                )
            })
            .collect();

        let failover_max_attempts = config
            .failover_max_attempts()
            .max(connections.len().saturating_sub(1).min(u32::MAX as usize) as u32);

        Ok(Self {
            connections,
            current_active: AtomicUsize::new(0),
            failover_max_attempts,
            failover_sleep_base_ms: config.failover_sleep_base_ms(),
            failover_sleep_max_ms: config.failover_sleep_max_ms(),
        })
    }

    /// The service name for tokens to these servers, which covers all of them.
    pub fn token_service(&self) -> &str {
        &self.connections[0].rpc_protocol.token_service
    }

    /// Call a protocol method with a protobuf request and decode its protobuf response.
    ///
    /// Only the method name is logged. YARN messages carry reusable credentials, such as
    /// delegation token passwords and AMRM tokens.
    pub(crate) async fn call_message<Req, Res>(
        &self,
        method_name: &'static str,
        message: Req,
        write: bool,
    ) -> Result<Res>
    where
        Req: Message,
        Res: Message + Default,
    {
        debug!("{method_name} request");
        let response = self
            .call(
                method_name,
                &message.encode_length_delimited_to_vec(),
                write,
            )
            .await?;
        let decoded = Res::decode_length_delimited(response)?;
        debug!("{method_name} response");
        Ok(decoded)
    }

    /// Send an RPC using the configured protocol identity.
    pub async fn call(&self, method_name: &str, message: &[u8], write: bool) -> Result<Bytes> {
        let mut connection_index = self.current_active.load(Ordering::SeqCst);
        let mut failovers = 0u32;

        loop {
            let result = self.connections[connection_index]
                .call(method_name, message, write)
                .await;

            match result {
                Ok(bytes) => {
                    self.current_active
                        .store(connection_index, Ordering::SeqCst);
                    return Ok(bytes);
                }
                Err(error) if is_authentication_error(error.error()) => {
                    return Err(error.into_error());
                }
                Err(error) if is_non_retriable_rpc_error(error.error()) => {
                    return Err(error.into_error());
                }
                Err(error) if write && !is_safe_write_failover_error(&error) => {
                    return Err(error.into_error());
                }
                Err(error) if failovers >= self.failover_max_attempts => {
                    return Err(error.into_error());
                }
                Err(error) => {
                    if !is_retriable_error(error.error()) {
                        warn!("YARN ResourceManager RPC failed: {:?}", error.error());
                    }
                    failovers += 1;
                    if failovers.is_multiple_of(self.connections.len() as u32) {
                        tokio::time::sleep(exponential_failover_sleep(
                            self.failover_sleep_base_ms,
                            self.failover_sleep_max_ms,
                            failovers / self.connections.len() as u32,
                        ))
                        .await;
                    }
                    connection_index = (connection_index + 1) % self.connections.len();
                }
            }
        }
    }
}

fn is_retriable(exception: &str) -> bool {
    matches!(exception, STANDBY_EXCEPTION | RETRIABLE_EXCEPTION)
}

fn is_retriable_error(error: &YarnError) -> bool {
    matches!(
        error,
        YarnError::RPCError(exception, _) | YarnError::FatalRPCError(exception, _)
            if is_retriable(exception)
    )
}

fn is_authentication_error(error: &YarnError) -> bool {
    match error {
        YarnError::SASLError(_) | YarnError::GSSAPIError(..) | YarnError::NoSASLMechanism => true,
        YarnError::RPCError(exception, _) | YarnError::FatalRPCError(exception, _) => {
            matches!(
                exception.as_str(),
                SASL_EXCEPTION
                    | GSS_EXCEPTION
                    | ACCESS_CONTROL_EXCEPTION
                    | AUTHORIZATION_EXCEPTION
                    | INVALID_TOKEN_EXCEPTION
            )
        }
        _ => false,
    }
}

fn is_non_retriable_rpc_error(error: &YarnError) -> bool {
    matches!(
        error,
        YarnError::RPCError(exception, _) if !is_retriable(exception)
    )
}

fn is_safe_write_failover_error(error: &ProxyCallError) -> bool {
    if matches!(
        error.error(),
        YarnError::RPCError(exception, _) | YarnError::FatalRPCError(exception, _)
            if is_retriable(exception)
    ) || error.is_pre_request_connection_error()
    {
        return true;
    }

    matches!(
        error.error(),
        YarnError::IOError(error)
            if matches!(
                error.kind(),
                ErrorKind::AddrNotAvailable
                    | ErrorKind::ConnectionRefused
                    | ErrorKind::HostUnreachable
                    | ErrorKind::NetworkUnreachable
                    | ErrorKind::NotConnected
            )
    )
}

fn exponential_failover_sleep(base_ms: u64, max_ms: u64, round: u32) -> Duration {
    let factor = 1u64 << round.min(32);
    let uncapped = base_ms.saturating_mul(factor);
    let jittered = (uncapped as f64 * rand::rng().random_range(0.5..1.5)) as u64;
    Duration::from_millis(jittered.min(max_ms))
}

#[cfg(test)]
mod tests {
    use super::{
        ProxyCallError, RETRIABLE_EXCEPTION, RpcProtocol, STANDBY_EXCEPTION, YarnProxy,
        exponential_failover_sleep, is_authentication_error, is_retriable_error,
        is_safe_write_failover_error,
    };
    use crate::YarnError;
    use crate::config::Configuration;
    use std::{collections::HashMap, sync::Arc, time::Duration};
    use tokio::runtime::Handle;

    #[test]
    fn standby_errors_are_retriable() {
        assert!(is_retriable_error(&YarnError::RPCError(
            STANDBY_EXCEPTION.to_owned(),
            "ResourceManager is standby".to_owned()
        )));
        assert!(is_retriable_error(&YarnError::FatalRPCError(
            STANDBY_EXCEPTION.to_owned(),
            "ResourceManager is standby".to_owned()
        )));
        assert!(is_retriable_error(&YarnError::RPCError(
            RETRIABLE_EXCEPTION.to_owned(),
            "try again".to_owned()
        )));
        assert!(!is_retriable_error(&YarnError::RPCError(
            "java.io.IOException".to_owned(),
            "request failed".to_owned()
        )));
    }

    #[test]
    fn authentication_errors_are_not_failed_over() {
        assert!(is_authentication_error(&YarnError::NoSASLMechanism));
        assert!(is_authentication_error(&YarnError::FatalRPCError(
            "javax.security.sasl.SaslException".to_owned(),
            "authentication failed".to_owned()
        )));
        assert!(!is_authentication_error(&YarnError::RPCError(
            STANDBY_EXCEPTION.to_owned(),
            "ResourceManager is standby".to_owned()
        )));
    }

    #[test]
    fn write_failover_requires_a_known_safe_error() {
        let standby = ProxyCallError::after_request(YarnError::RPCError(
            STANDBY_EXCEPTION.to_owned(),
            "ResourceManager is standby".to_owned(),
        ));
        assert!(is_safe_write_failover_error(&standby));

        let retriable = ProxyCallError::after_request(YarnError::RPCError(
            RETRIABLE_EXCEPTION.to_owned(),
            "try again".to_owned(),
        ));
        assert!(is_safe_write_failover_error(&retriable));

        let connect_error = ProxyCallError::before_request(YarnError::IOError(
            std::io::Error::from(std::io::ErrorKind::ConnectionRefused),
        ));
        assert!(is_safe_write_failover_error(&connect_error));

        let ambiguous_error = ProxyCallError::after_request(YarnError::IOError(
            std::io::Error::from(std::io::ErrorKind::ConnectionReset),
        ));
        assert!(!is_safe_write_failover_error(&ambiguous_error));
    }

    #[test]
    fn failover_backoff_scales_and_caps() {
        let initial = exponential_failover_sleep(500, 15_000, 0);
        assert!((Duration::from_millis(250)..Duration::from_millis(750)).contains(&initial));

        let next = exponential_failover_sleep(500, 15_000, 1);
        assert!((Duration::from_millis(500)..Duration::from_millis(1_500)).contains(&next));

        let capped = exponential_failover_sleep(500, 15_000, 10);
        assert!(capped <= Duration::from_millis(15_000));
    }

    #[test]
    fn failover_limit_includes_each_configured_endpoint() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        runtime.block_on(async {
            let config = Arc::new(
                Configuration::new(
                    None,
                    Some(HashMap::from([
                        (
                            "yarn.client.failover-max-attempts".to_owned(),
                            "0".to_owned(),
                        ),
                        ("ipc.client.connect.timeout".to_owned(), "100".to_owned()),
                    ])),
                )
                .unwrap(),
            );
            let proxy = YarnProxy::with_addresses(
                vec!["rm0:8032".to_owned(), "rm1:8032".to_owned()],
                config,
                RpcProtocol::application_client("unused"),
                None,
                None,
                Handle::current(),
            )
            .unwrap();

            assert_eq!(proxy.failover_max_attempts, 1);
        });
    }

    fn proxy(addresses: &[&str], rpc_protocol: RpcProtocol) -> YarnProxy {
        let config = Arc::new(Configuration::new(None, None).unwrap());
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        YarnProxy::with_addresses(
            addresses
                .iter()
                .map(|address| (*address).to_owned())
                .collect(),
            config,
            rpc_protocol,
            None,
            None,
            runtime.handle().clone(),
        )
        .unwrap()
    }

    #[test]
    fn server_exceptions_map_to_typed_errors() {
        let not_registered = ProxyCallError::after_request(YarnError::RPCError(
            "org.apache.hadoop.yarn.exceptions.ApplicationMasterNotRegisteredException".to_owned(),
            "register first".to_owned(),
        ));
        assert!(matches!(
            not_registered.into_error(),
            YarnError::ApplicationMasterNotRegistered(_)
        ));

        // Only exceptions the server raised for the request are typed
        let before = ProxyCallError::before_request(YarnError::RPCError(
            "org.apache.hadoop.yarn.exceptions.ApplicationNotFoundException".to_owned(),
            "missing".to_owned(),
        ));
        assert!(matches!(before.into_error(), YarnError::RPCError(..)));
    }

    #[test]
    fn endpoints_also_look_tokens_up_by_their_own_service() {
        let proxy = proxy(
            &["rm0:8032", "rm1:8032"],
            RpcProtocol::application_client_auto(),
        );

        let combined = &proxy.connections[0].rpc_protocol.token_service;
        assert!(combined.contains(','), "{combined}");
        for connection in &proxy.connections {
            assert_eq!(connection.token_service_aliases.len(), 1);
            assert!(combined.contains(&connection.token_service_aliases[0]));
        }

        // A single endpoint's service is the protocol's service, so it needs no alias
        let proxy = super::tests::proxy(&["rm0:8032"], RpcProtocol::application_client_auto());
        assert!(proxy.connections[0].token_service_aliases.is_empty());
    }
}
