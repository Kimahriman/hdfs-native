use std::io::ErrorKind;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

use bytes::Bytes;
use hadoop_native::rpc::{RpcCallError, RpcConnection, RpcConnectionSettings};
use hadoop_native::security::ClientAuth;
use hadoop_native::security::KerberosServerPrincipal;
use log::{debug, warn};
use prost::Message;
use rand::RngExt;
use tokio::runtime::Handle;

use hadoop_native::security::user::Token;

use crate::client::sleep_on;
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
    /// The principal this ResourceManager must prove it holds, from `yarn.resourcemanager.principal`
    server_principal: Option<KerberosServerPrincipal>,
    /// This endpoint's own token service, as tokens issued by it name it
    endpoint_service: String,
    inner: tokio::sync::Mutex<Option<Arc<RpcConnection<()>>>>,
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
    UnrelatedFatal(YarnError),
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
            Self::BeforeRequest(error)
            | Self::AfterRequest(error)
            | Self::UnrelatedFatal(error) => error,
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
            Self::BeforeRequest(error)
            | Self::AfterRequest(error)
            | Self::UnrelatedFatal(error) => error,
        }
    }

    fn is_pre_request_connection_error(&self) -> bool {
        matches!(self, Self::BeforeRequest(YarnError::IOError(_)))
    }

    fn is_unrelated_fatal(&self) -> bool {
        matches!(self, Self::UnrelatedFatal(_))
    }
}

impl ProxyConnection {
    fn new(
        address: String,
        endpoint_service: String,
        rpc_protocol: RpcProtocol,
        effective_user: Option<String>,
        auth: Option<Arc<ClientAuth>>,
        config: Arc<Configuration>,
        handle: Handle,
    ) -> Self {
        // Tokens can name this endpoint by its resolved service, or by its configured address when
        // the two differ, such as when `hadoop.security.token.service.use_ip` changed
        let mut token_service_aliases = Vec::new();
        for candidate in [endpoint_service.clone(), address.clone()] {
            if candidate != rpc_protocol.token_service
                && !token_service_aliases.contains(&candidate)
            {
                token_service_aliases.push(candidate);
            }
        }
        let server_principal = config
            .server_principal()
            .map(|principal| KerberosServerPrincipal::Configured(principal.to_owned()));
        Self {
            address,
            server_principal,
            endpoint_service,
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
            let connection = {
                let mut cached = self.inner.lock().await;
                match cached.as_ref() {
                    Some(connection) if connection.is_alive() => Arc::clone(connection),
                    _ => {
                        let connection = Arc::new(
                            RpcConnection::connect(
                                &self.address,
                                RpcConnectionSettings {
                                    protocol: &self.rpc_protocol.protocol,
                                    token_kind: &self.rpc_protocol.token_kind,
                                    token_service: &self.rpc_protocol.token_service,
                                    effective_user: self.effective_user.clone(),
                                    auth: self.auth.clone(),
                                    token_service_aliases: &self.token_service_aliases,
                                    token: None,
                                    server_principal: self.server_principal.clone(),
                                },
                                None,
                                &self.config,
                                &self.handle,
                            )
                            .await
                            .map_err(|error| ProxyCallError::before_request(error.into()))?,
                        );
                        *cached = Some(Arc::clone(&connection));
                        connection
                    }
                }
            };

            match connection
                .call_with_error_context(method_name, message)
                .await
            {
                Ok(bytes) => return Ok(bytes),
                Err(error) if attempt == 0 && error.can_retry_after_disconnect(!write) => {
                    warn!("Connection error on YARN RPC call, retrying: {error:?}");
                    // Drop only the connection that failed. Other calls that failed on it may
                    // already have reconnected, and that new connection is still good.
                    let mut cached = self.inner.lock().await;
                    if cached
                        .as_ref()
                        .is_some_and(|current| Arc::ptr_eq(current, &connection))
                    {
                        *cached = None;
                    }
                }
                Err(RpcCallError::UnrelatedFatal(error)) => {
                    return Err(ProxyCallError::UnrelatedFatal(error.into()));
                }
                Err(error) => {
                    return Err(ProxyCallError::after_request(error.into_error().into()));
                }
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
    /// Endpoint transitions allowed after a failed call, as Hadoop's RMProxy counts failovers
    max_failovers: u32,
    failover_sleep_base_ms: u64,
    failover_sleep_max_ms: u64,
    handle: Handle,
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

        // Each endpoint's token service is looked up once. Resolving host names can block, so
        // callers on async threads build the client on the blocking pool.
        let endpoint_services: Vec<String> = addresses
            .iter()
            .map(|address| config.token_service(address))
            .collect();
        let rpc_protocol = if rpc_protocol.token_service.is_empty() {
            RpcProtocol {
                token_service: endpoint_services.join(","),
                ..rpc_protocol
            }
        } else {
            rpc_protocol
        };

        let connections: Vec<ProxyConnection> = addresses
            .into_iter()
            .zip(endpoint_services)
            .map(|(address, endpoint_service)| {
                ProxyConnection::new(
                    address,
                    endpoint_service,
                    rpc_protocol.clone(),
                    effective_user.clone(),
                    auth.clone(),
                    Arc::clone(&config),
                    handle.clone(),
                )
            })
            .collect();

        // Every other endpoint is tried at least once, even when the configured attempts are fewer
        let max_failovers = config
            .failover_max_attempts()?
            .max(connections.len().saturating_sub(1) as u32);

        Ok(Self {
            connections,
            current_active: AtomicUsize::new(0),
            max_failovers,
            failover_sleep_base_ms: config.failover_sleep_base_ms(),
            failover_sleep_max_ms: config.failover_sleep_max_ms(),
            handle,
        })
    }

    /// The service name for tokens to these servers, which covers all of them.
    pub fn token_service(&self) -> &str {
        &self.connections[0].rpc_protocol.token_service
    }

    /// Whether a token was issued by one of these servers, which names it by its service.
    pub(crate) fn token_is_for_servers(&self, token: &Token) -> bool {
        self.connections.iter().any(|connection| {
            token.covers_service(&connection.endpoint_service)
                || token.covers_service(&connection.address)
        })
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
                Err(error)
                    if !error.is_unrelated_fatal() && is_authentication_error(error.error()) =>
                {
                    return Err(error.into_error());
                }
                Err(error)
                    if !error.is_unrelated_fatal() && is_non_retriable_rpc_error(error.error()) =>
                {
                    return Err(error.into_error());
                }
                Err(error) if write && !is_safe_write_failover_error(&error) => {
                    return Err(error.into_error());
                }
                Err(error) if failovers >= self.max_failovers => {
                    return Err(error.into_error());
                }
                Err(error) => {
                    if !is_retriable_error(error.error()) {
                        warn!("YARN ResourceManager RPC failed: {:?}", error.error());
                    }
                    failovers += 1;
                    let endpoints = self.connections.len() as u32;
                    if failovers.is_multiple_of(endpoints) {
                        // Back off once per pass over the endpoints, starting at the base delay
                        let pass = failovers / endpoints;
                        sleep_on(
                            &self.handle,
                            exponential_failover_sleep(
                                self.failover_sleep_base_ms,
                                self.failover_sleep_max_ms,
                                pass - 1,
                            ),
                        )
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
        YarnError::RPCError(exception, _) | YarnError::FatalRPCError(exception, _)
            if !is_retriable(exception)
    )
}

fn is_safe_write_failover_error(error: &ProxyCallError) -> bool {
    if error.is_unrelated_fatal() {
        return false;
    }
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

/// The delay after `round` full passes over the endpoints. Like Hadoop's exponential retry
/// policy, the delay is capped first and then jittered by [0.5, 1.5), so retrying clients spread
/// out instead of all waking at the cap.
fn exponential_failover_sleep(base_ms: u64, max_ms: u64, round: u32) -> Duration {
    let factor = 1u64 << round.min(32);
    let capped = base_ms.saturating_mul(factor).min(max_ms);
    let jittered = (capped as f64 * rand::rng().random_range(0.5..1.5)) as u64;
    Duration::from_millis(jittered)
}

#[cfg(test)]
mod tests {
    use super::{
        ProxyCallError, RETRIABLE_EXCEPTION, RpcProtocol, STANDBY_EXCEPTION, YarnProxy,
        exponential_failover_sleep, is_authentication_error, is_retriable_error,
        is_safe_write_failover_error,
    };
    use crate::YarnError;
    use crate::config::test_configuration;
    use std::{sync::Arc, time::Duration};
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

        let fatal = ProxyCallError::after_request(YarnError::FatalRPCError(
            RETRIABLE_EXCEPTION.to_owned(),
            "connection closed".to_owned(),
        ));
        assert!(is_safe_write_failover_error(&fatal));

        let unrelated_fatal = ProxyCallError::UnrelatedFatal(YarnError::FatalRPCError(
            RETRIABLE_EXCEPTION.to_owned(),
            "connection closed".to_owned(),
        ));
        assert!(!is_safe_write_failover_error(&unrelated_fatal));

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

        // Capped at 15s, then jittered up to 1.5x
        let capped = exponential_failover_sleep(500, 15_000, 10);
        assert!((Duration::from_millis(7_500)..Duration::from_millis(22_500)).contains(&capped));
    }

    #[test]
    fn failover_limit_includes_each_configured_endpoint() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        runtime.block_on(async {
            let config = Arc::new(test_configuration(&[
                ("yarn.client.failover-max-attempts", "0"),
                ("ipc.client.connect.timeout", "100"),
            ]));
            let proxy = YarnProxy::with_addresses(
                vec!["rm0:8032".to_owned(), "rm1:8032".to_owned()],
                config,
                RpcProtocol::application_client("unused"),
                None,
                None,
                Handle::current(),
            )
            .unwrap();

            // Each of the two endpoints is tried at least once
            assert_eq!(proxy.max_failovers, 1);
        });
    }

    fn proxy(addresses: &[&str], settings: &[(&str, &str)]) -> YarnProxy {
        let config = Arc::new(test_configuration(settings));
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        YarnProxy::with_addresses(
            addresses
                .iter()
                .map(|address| (*address).to_owned())
                .collect(),
            config,
            RpcProtocol::application_client_auto(),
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
    fn resource_manager_token_services_follow_hadoop_ip_setting() {
        let ip_addresses = &["127.0.0.1:8032", "127.0.0.2:8032"];
        let use_hostname = &[("hadoop.security.token.service.use_ip", "false")];
        assert_eq!(
            proxy(ip_addresses, &[]).token_service(),
            "127.0.0.1:8032,127.0.0.2:8032"
        );
        assert_eq!(
            proxy(ip_addresses, use_hostname).token_service(),
            "127.0.0.1:8032,127.0.0.2:8032"
        );
        assert_eq!(
            proxy(&["rm1.example:8032", "rm2.example:8032"], use_hostname).token_service(),
            "rm1.example:8032,rm2.example:8032"
        );
        assert_eq!(
            proxy(&["localhost:8032"], &[]).token_service(),
            "127.0.0.1:8032"
        );
        assert_eq!(
            proxy(&["localhost:8032"], use_hostname).token_service(),
            "localhost:8032"
        );
    }

    #[test]
    fn endpoints_also_look_tokens_up_by_their_own_service() {
        let use_hostname = &[("hadoop.security.token.service.use_ip", "false")];
        let proxy = proxy(&["rm0:8032", "rm1:8032"], use_hostname);

        let combined = &proxy.connections[0].rpc_protocol.token_service;
        assert!(combined.contains(','), "{combined}");
        for connection in &proxy.connections {
            assert_eq!(connection.token_service_aliases.len(), 1);
            assert!(combined.contains(&connection.token_service_aliases[0]));
        }

        // A single endpoint's service is the protocol's service, so it needs no alias
        let proxy = super::tests::proxy(&["rm0:8032"], use_hostname);
        assert!(proxy.connections[0].token_service_aliases.is_empty());
    }
}
