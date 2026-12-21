use std::io::ErrorKind;
use std::sync::{
    Arc, Mutex,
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
use url::Url;

use crate::{
    HdfsError, Result,
    config::Configuration,
    namenode::alignment::AlignmentContext,
    proto::{common::HaServiceStateProto, hdfs},
};

// RPC exceptions that should be tried
const STANDBY_EXCEPTION: &str = "org.apache.hadoop.ipc.StandbyException";
const OBSERVER_RETRY_EXCEPTION: &str = "org.apache.hadoop.ipc.ObserverRetryOnActiveException";
const PROTOCOL: &str = "org.apache.hadoop.hdfs.protocol.ClientProtocol";
const TOKEN_KIND: &str = "HDFS_DELEGATION_TOKEN";

// Authentication and authorization failures are local to the client
// credentials and cannot be fixed by connecting to another HA endpoint.
const SASL_EXCEPTION: &str = "javax.security.sasl.SaslException";
const GSS_EXCEPTION: &str = "org.ietf.jgss.GSSException";
const ACCESS_CONTROL_EXCEPTION: &str = "org.apache.hadoop.security.AccessControlException";
const AUTHORIZATION_EXCEPTION: &str = "org.apache.hadoop.security.authorize.AuthorizationException";
const INVALID_TOKEN_EXCEPTION: &str = "org.apache.hadoop.security.token.SecretManager$InvalidToken";

/// Lazily creates a connection to a host, and recreates the connection
/// on fatal errors.
#[derive(Debug)]
struct ProxyConnection {
    url: String,
    /// The principal this NameNode must prove it holds, from `dfs.namenode.kerberos.principal`
    server_principal: Option<KerberosServerPrincipal>,
    inner: Arc<tokio::sync::Mutex<Option<Arc<RpcConnection<AlignmentContext>>>>>,
    alignment_context: Option<Arc<Mutex<AlignmentContext>>>,
    /// `ha-hdfs:<nameservice>` when this NameNode belongs to a logical name service
    logical_token_service: Option<String>,
    /// Delegation token services for this NameNode, resolved on first use so building a client
    /// never waits on DNS
    token_services: tokio::sync::OnceCell<TokenServices>,
    effective_user: Option<String>,
    auth: Option<Arc<ClientAuth>>,
    config: Arc<Configuration>,
    handle: Handle,
}

#[derive(Debug)]
enum ProxyCallError {
    BeforeRequest(HdfsError),
    AfterRequest(HdfsError),
    UnrelatedFatal(HdfsError),
}

impl ProxyCallError {
    fn before_request(error: HdfsError) -> Self {
        Self::BeforeRequest(error)
    }

    fn after_request(error: HdfsError) -> Self {
        Self::AfterRequest(error)
    }

    fn error(&self) -> &HdfsError {
        match self {
            Self::BeforeRequest(error)
            | Self::AfterRequest(error)
            | Self::UnrelatedFatal(error) => error,
        }
    }

    /// Converts this into the error that [`NameServiceProxy::call`] returns.
    ///
    /// Only an exception the NameNode raised for the request is mapped to a dedicated variant,
    /// such as [`HdfsError::PermissionDenied`]. Connection and authentication errors are
    /// returned unchanged.
    fn into_error(self) -> HdfsError {
        match self {
            Self::AfterRequest(HdfsError::RPCError(exception, msg)) => {
                NameServiceProxy::convert_rpc_error(exception, msg)
            }
            Self::BeforeRequest(error)
            | Self::AfterRequest(error)
            | Self::UnrelatedFatal(error) => error,
        }
    }

    fn is_pre_request_connection_error(&self) -> bool {
        matches!(self, Self::BeforeRequest(HdfsError::IOError(_)))
    }

    fn is_unrelated_fatal(&self) -> bool {
        matches!(self, Self::UnrelatedFatal(_))
    }

    fn is_authentication_error(&self) -> bool {
        !self.is_unrelated_fatal() && NameServiceProxy::is_authentication_error(self.error())
    }
}

impl ProxyConnection {
    fn new(
        url: String,
        alignment_context: Option<Arc<Mutex<AlignmentContext>>>,
        logical_token_service: Option<String>,
        effective_user: Option<String>,
        auth: Option<Arc<ClientAuth>>,
        config: Arc<Configuration>,
        handle: Handle,
    ) -> Self {
        let server_principal = config
            .get("dfs.namenode.kerberos.principal")
            .map(str::trim)
            .filter(|principal| !principal.is_empty())
            .map(|principal| KerberosServerPrincipal::Configured(principal.to_owned()))
            .or_else(|| {
                let pattern = config
                    .get("dfs.namenode.kerberos.principal.pattern")
                    .unwrap_or("*");
                (!pattern.is_empty()).then(|| KerberosServerPrincipal::Pattern(pattern.to_owned()))
            });
        ProxyConnection {
            url,
            server_principal,
            inner: Arc::new(tokio::sync::Mutex::new(None)),
            alignment_context,
            logical_token_service,
            token_services: tokio::sync::OnceCell::new(),
            effective_user,
            auth,
            config,
            handle,
        }
    }

    /// The delegation token services for this NameNode. Resolving the address can block on DNS,
    /// so it runs on the blocking thread pool, once, when a connection or token operation first
    /// needs it.
    async fn token_services(&self) -> Result<&TokenServices> {
        self.token_services
            .get_or_try_init(|| async {
                let config = Arc::clone(&self.config);
                let url = self.url.clone();
                let logical = self.logical_token_service.clone();
                self.handle
                    .spawn_blocking(move || TokenServices::resolve(&config, url, logical))
                    .await
                    .map_err(|error| {
                        HdfsError::OperationFailed(format!(
                            "Failed to resolve token service: {error}"
                        ))
                    })
            })
            .await
    }

    async fn call(
        &self,
        method_name: &str,
        message: &[u8],
        write: bool,
    ) -> std::result::Result<Bytes, ProxyCallError> {
        let token_services = self
            .token_services()
            .await
            .map_err(ProxyCallError::before_request)?;
        for attempt in 0..2 {
            let connection = {
                let mut cached = self.inner.lock().await;
                match cached.as_ref() {
                    Some(connection) if connection.is_alive() => Arc::clone(connection),
                    _ => {
                        let connection = Arc::new(
                            RpcConnection::connect(
                                &self.url,
                                RpcConnectionSettings {
                                    protocol: PROTOCOL,
                                    token_kind: TOKEN_KIND,
                                    token_service: &token_services.primary,
                                    effective_user: self.effective_user.clone(),
                                    auth: self.auth.clone(),
                                    token_service_aliases: &token_services.aliases,
                                    token: None,
                                    server_principal: self.server_principal.clone(),
                                },
                                self.alignment_context.clone(),
                                &self.config,
                                &self.handle,
                            )
                            .await
                            .map_err(|error| ProxyCallError::before_request(error.into()))?,
                        );
                        if let Some((anchor, pool)) = self
                            .config
                            .namespace_guard()
                            .map_err(ProxyCallError::before_request)?
                        {
                            verify_namespace(&connection, anchor, pool, &self.handle)
                                .await
                                .map_err(ProxyCallError::before_request)?;
                        }
                        *cached = Some(Arc::clone(&connection));
                        connection
                    }
                }
            };
            let result = connection.call(method_name, message).await;

            #[cfg(feature = "integration-test")]
            let result = if result.is_ok()
                && crate::test::NAMENODE_RESPONSE_FAULT_INJECTOR.swap(false, Ordering::SeqCst)
            {
                Err(hadoop_native::HadoopError::IOError(std::io::Error::new(
                    std::io::ErrorKind::ConnectionAborted,
                    "Injected NameNode response failure",
                ))
                .into())
            } else {
                result
            };

            match result {
                Ok(bytes) => return Ok(bytes),
                // An ambiguous response can be retried for reads, but retrying a write could
                // replay a mutation that the NameNode already committed.
                Err(error) if attempt == 0 && error.can_retry_after_disconnect(!write) => {
                    warn!("Connection error on RPC call, retrying: {error:?}");
                    // Drop only the connection that failed. Other calls that failed on it may
                    // already have reconnected, and that new connection is still good.
                    let mut cached = self.inner.lock().await;
                    if cached
                        .as_ref()
                        .is_some_and(|current| Arc::ptr_eq(current, &connection))
                    {
                        *cached = None;
                    }
                    continue;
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

async fn verify_namespace(
    connection: &RpcConnection<AlignmentContext>,
    anchor: &str,
    pool: &str,
    handle: &Handle,
) -> Result<()> {
    if !connection.is_kerberos_authenticated() {
        return Err(HdfsError::NamespaceIdentity(
            "Kerberos authentication is required",
        ));
    }
    let request = hdfs::GetBlockLocationsRequestProto {
        src: anchor.to_owned(),
        offset: 0,
        length: 1,
    };
    let encoded = request.encode_length_delimited_to_vec();
    let timeout = {
        let _runtime = handle.enter();
        tokio::time::timeout(
            Duration::from_secs(5),
            connection.call("getBlockLocations", &encoded),
        )
    };
    let response = timeout
        .await
        .map_err(|_| HdfsError::IOError(ErrorKind::TimedOut.into()))?
        .map_err(|error| match error.into_error() {
            hadoop_native::HadoopError::RPCError(ref class, _)
            | hadoop_native::HadoopError::FatalRPCError(ref class, _)
                if matches!(
                    class.as_str(),
                    "java.io.FileNotFoundException" | "org.apache.hadoop.fs.PathNotFoundException"
                ) =>
            {
                HdfsError::NamespaceIdentity("identity file does not exist")
            }
            error => error.into(),
        })?;
    verify_namespace_blocks(
        hdfs::GetBlockLocationsResponseProto::decode_length_delimited(response)?,
        pool,
    )
}

fn verify_namespace_blocks(
    response: hdfs::GetBlockLocationsResponseProto,
    pool: &str,
) -> Result<()> {
    let locations = response
        .locations
        .filter(|locations| {
            locations.file_length > 0
                && !locations.under_construction
                && locations.is_last_block_complete
                && !locations.blocks.is_empty()
        })
        .ok_or(HdfsError::NamespaceIdentity(
            "identity file has no finalized blocks",
        ))?;
    if locations.blocks.iter().any(|block| block.b.pool_id != pool) {
        return Err(HdfsError::NamespaceIdentity("block pool ID differs"));
    }
    Ok(())
}

/// The services that name delegation tokens for one NameNode.
#[derive(Debug)]
struct TokenServices {
    /// The service tried first: `ha-hdfs:<nameservice>`, or the NameNode's address resolved
    /// like Hadoop's `SecurityUtil.buildTokenService`
    primary: String,
    /// Other services tried after `primary`: the address in the URL, as hdfs-native named
    /// tokens before resolving addresses like Java, and, in an HA name service, this
    /// NameNode's own resolved address, like the tokens Hadoop clones from the logical token
    aliases: Vec<String>,
}

impl TokenServices {
    fn resolve(config: &Configuration, url: String, logical: Option<String>) -> Self {
        let endpoint = config.token_service(&url);
        let (primary, mut aliases) = match logical {
            Some(logical) => {
                let aliases = if endpoint != url {
                    vec![endpoint]
                } else {
                    Vec::new()
                };
                (logical, aliases)
            }
            None => (endpoint, Vec::new()),
        };
        if url != primary {
            aliases.push(url);
        }
        Self { primary, aliases }
    }

    fn matches(&self, service: &str) -> bool {
        self.primary == service || self.aliases.iter().any(|alias| alias == service)
    }
}

#[derive(Debug)]
pub(crate) struct NameServiceProxy {
    proxy_connections: Vec<ProxyConnection>,
    current_active: AtomicUsize,
    find_observer: bool,
    current_observer: tokio::sync::Mutex<Option<usize>>,
    msynced: Option<tokio::sync::Mutex<bool>>,
    failover_max_attempts: u32,
    failover_sleep_base_millis: u64,
    failover_sleep_max_millis: u64,
    /// Identifies this name service without resolving it: `ha-hdfs:<nameservice>` or the
    /// NameNode's `host:port`
    service_key: String,
}

impl NameServiceProxy {
    /// Creates a new proxy for a name service. If the URL contains a port,
    /// it is assumed to be for a single NameNode.
    pub(crate) fn new(
        nameservice: &Url,
        config: Arc<Configuration>,
        handle: Handle,
        effective_user: Option<String>,
        auth: Option<Arc<ClientAuth>>,
    ) -> Result<Self> {
        let host = nameservice.host_str().ok_or(HdfsError::InvalidArgument(
            "No host for name service".to_string(),
        ))?;

        if config.namespace_guard()?.is_some()
            && config.get_proxy_for_nameservice(host).is_some_and(|provider| {
                provider != "org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider"
            }) {
            return Err(HdfsError::NamespaceIdentity("unsupported failover proxy provider"));
        }

        let (context_enabled, find_observer) = match config.get_proxy_for_nameservice(host) {
            Some("org.apache.hadoop.hdfs.server.namenode.ha.ObserverReadProxyProvider") => {
                (true, true)
            }
            Some(
                "org.apache.hadoop.hdfs.server.namenode.ha.RouterObserverReadConfiguredFailoverProxyProvider",
            ) => (true, false),
            Some("org.apache.hadoop.hdfs.server.namenode.ha.ConfiguredFailoverProxyProvider")
            | None => (false, false),
            Some(provider) => {
                warn!(
                    "Unsupported proxy provider {provider}, falling back to ConfiguredFailoverProxyProvider behavior"
                );
                (false, false)
            }
        };

        let alignment_context = if context_enabled {
            Some(Arc::new(Mutex::new(AlignmentContext::default())))
        } else {
            None
        };

        // Delegation tokens for a name service are named by its logical name, and tokens for a
        // single NameNode by its address. Addresses are resolved lazily, see `TokenServices`.
        let service_key = match nameservice.port() {
            Some(port) => format!("{host}:{port}"),
            None => format!("ha-hdfs:{host}"),
        };

        let proxy_connections = if let Some(port) = nameservice.port() {
            let url = format!("{}:{}", nameservice.host_str().unwrap(), port);
            vec![ProxyConnection::new(
                url,
                alignment_context,
                None,
                effective_user,
                auth,
                Arc::clone(&config),
                handle,
            )]
        } else {
            // TODO: Add check for no configured namenodes
            config
                .get_urls_for_nameservice(host)?
                .into_iter()
                .map(|url| {
                    ProxyConnection::new(
                        url,
                        alignment_context.clone(),
                        Some(service_key.clone()),
                        effective_user.clone(),
                        auth.clone(),
                        Arc::clone(&config),
                        handle.clone(),
                    )
                })
                .collect()
        };

        if proxy_connections.is_empty() {
            Err(HdfsError::InvalidArgument(
                "No NameNode hosts found".to_string(),
            ))
        } else {
            Ok(Self {
                proxy_connections,
                current_active: AtomicUsize::new(0),
                find_observer,
                current_observer: tokio::sync::Mutex::new(None),
                msynced: if context_enabled {
                    Some(tokio::sync::Mutex::new(false))
                } else {
                    None
                },
                failover_max_attempts: config.failover_max_attempts(),
                failover_sleep_base_millis: config.failover_sleep_base_millis(),
                failover_sleep_max_millis: config.failover_sleep_max_millis(),
                service_key,
            })
        }
    }

    async fn msync_if_needed(&self) -> Result<()> {
        if let Some(msynced) = self.msynced.as_ref() {
            let mut msynced = msynced.lock().await;
            if !(*msynced) {
                let msync_msg = hdfs::MsyncRequestProto::default();
                self.call_inner("msync", &msync_msg.encode_length_delimited_to_vec(), true)
                    .await
                    .map(|_| ())
                    .inspect(|_| *msynced = true)?;
            }
        }
        Ok(())
    }

    /// Identifies this name service without resolving any address.
    pub(crate) fn service_key(&self) -> &str {
        &self.service_key
    }

    /// The service name of delegation tokens for this name service.
    pub(crate) async fn token_service(&self) -> Result<String> {
        match self.proxy_connections.as_slice() {
            [connection] if connection.logical_token_service.is_none() => {
                Ok(connection.token_services().await?.primary.clone())
            }
            _ => Ok(self.service_key.clone()),
        }
    }

    /// Whether `service` names delegation tokens for this name service, including the aliases
    /// accepted when authenticating.
    pub(crate) async fn matches_token_service(&self, service: &str) -> Result<bool> {
        if self.service_key == service {
            return Ok(true);
        }
        for connection in &self.proxy_connections {
            if connection.token_services().await?.matches(service) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn is_retriable(exception: &str) -> bool {
        exception == STANDBY_EXCEPTION || exception == OBSERVER_RETRY_EXCEPTION
    }

    fn is_authentication_error(error: &HdfsError) -> bool {
        match error {
            HdfsError::NamespaceIdentity(_)
            | HdfsError::SASLError(_)
            | HdfsError::GSSAPIError(..)
            | HdfsError::NoSASLMechanism => true,
            HdfsError::RPCError(exception, _) | HdfsError::FatalRPCError(exception, _) => {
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

    fn is_safe_failover_error(error: &HdfsError) -> bool {
        match error {
            HdfsError::RPCError(exception, _) | HdfsError::FatalRPCError(exception, _) => {
                Self::is_retriable(exception)
            }
            _ => false,
        }
    }

    fn is_safe_io_error(error: &HdfsError) -> bool {
        matches!(
            error,
            HdfsError::IOError(error)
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

    fn is_safe_write_failover_error(error: &ProxyCallError) -> bool {
        !error.is_unrelated_fatal()
            && (Self::is_safe_failover_error(error.error())
                || error.is_pre_request_connection_error()
                || Self::is_safe_io_error(error.error()))
    }

    pub(crate) async fn call(
        &self,
        method_name: &'static str,
        message: &[u8],
        write: bool,
    ) -> Result<Bytes> {
        if write {
            self.msync_if_needed().await?;
        }
        self.call_inner(method_name, message, write).await
    }

    async fn find_observer(&self) -> std::result::Result<Option<usize>, ProxyCallError> {
        for (i, connection) in self.proxy_connections.iter().enumerate() {
            let ha_state_msg = hdfs::HaServiceStateRequestProto::default();
            let response = connection
                .call(
                    "getHAServiceState",
                    &ha_state_msg.encode_length_delimited_to_vec(),
                    false,
                )
                .await;

            match response {
                Ok(response) => {
                    if let Ok(ha_state) =
                        hdfs::HaServiceStateResponseProto::decode_length_delimited(response)
                        && matches!(ha_state.state(), HaServiceStateProto::Observer)
                    {
                        return Ok(Some(i));
                    }
                }
                Err(e) => {
                    if e.is_authentication_error() {
                        return Err(e);
                    }
                    debug!("Couldn't get HA service status: {:?}", e.error());
                    continue;
                }
            }
        }
        Ok(None)
    }

    async fn call_observer(
        &self,
        method_name: &'static str,
        message: &[u8],
    ) -> std::result::Result<Bytes, ProxyCallError> {
        let observer_index = {
            let mut observer = self.current_observer.lock().await;
            if let Some(index) = *observer {
                index
            } else if let Some(index) = self.find_observer().await? {
                *observer = Some(index);
                index
            } else {
                return Err(ProxyCallError::before_request(HdfsError::InternalError(
                    "Unable to find observer node".to_string(),
                )));
            }
        };
        let result = self.proxy_connections[observer_index]
            .call(method_name, message, false)
            .await;

        #[cfg(feature = "integration-test")]
        if result.is_ok()
            && let Some(v) = crate::test::PROXY_CALLS.lock().unwrap().as_mut()
        {
            v.push((method_name, true));
        }

        if result.is_err() {
            *self.current_observer.lock().await = None;
        }

        result
    }

    async fn call_inner(
        &self,
        method_name: &'static str,
        message: &[u8],
        write: bool,
    ) -> Result<Bytes> {
        if !write && self.find_observer {
            let result = self.call_observer(method_name, message).await;
            // If it succeeds, return that result, otherwise just fallback to the active
            match result {
                Ok(res) => return Ok(res),
                Err(e) if e.is_authentication_error() => {
                    return Err(e.into_error());
                }
                Err(e) => warn!(
                    "Failed to call observer node, falling back to the active: {:?}",
                    e.error()
                ),
            }
        }
        let mut proxy_index = self.current_active.load(Ordering::SeqCst);
        let mut failovers: u32 = 0;

        loop {
            #[cfg(feature = "integration-test")]
            let standby_injected =
                crate::test::NAMENODE_STANDBY_FAULT_INJECTOR.load(Ordering::SeqCst);
            #[cfg(not(feature = "integration-test"))]
            let standby_injected = false;

            let result = if standby_injected {
                Err(ProxyCallError::after_request(HdfsError::RPCError(
                    STANDBY_EXCEPTION.to_string(),
                    "NameNode standby fault injection".to_string(),
                )))
            } else {
                self.proxy_connections[proxy_index]
                    .call(method_name, message, write)
                    .await
            };

            match result {
                Ok(bytes) => {
                    if write || !self.find_observer {
                        self.current_active.store(proxy_index, Ordering::SeqCst);
                    }

                    #[cfg(feature = "integration-test")]
                    if let Some(v) = crate::test::PROXY_CALLS.lock().unwrap().as_mut() {
                        v.push((method_name, false));
                    }

                    return Ok(bytes);
                }
                // Authentication failures are caused by the client's credentials, not by
                // the endpoint, so matching Hadoop's FailoverOnNetworkExceptionRetry means
                // returning them without trying another NameNode.
                Err(e) if e.is_authentication_error() => {
                    return Err(e.into_error());
                }
                // An error the server raised for the call, or one that closed the connection, is
                // returned immediately unless it says the server can't serve the call
                Err(e)
                    if !e.is_unrelated_fatal()
                        && matches!(
                            e.error(),
                            HdfsError::RPCError(exception, _) | HdfsError::FatalRPCError(exception, _)
                                if !Self::is_retriable(exception)
                        ) =>
                {
                    return Err(e.into_error());
                }
                // A write may already have been committed when the response is lost. Only a
                // standby-style response proves that the request was not handled by this node.
                // A connection failure before the RPC was sent is also safe to fail over.
                Err(e) if write && !Self::is_safe_write_failover_error(&e) => {
                    return Err(e.into_error());
                }
                Err(e) if failovers >= self.failover_max_attempts => {
                    return Err(e.into_error());
                }
                Err(e) => {
                    match e.error() {
                        // Retriable error, just try the next connection
                        HdfsError::RPCError(exception, _)
                        | HdfsError::FatalRPCError(exception, _)
                            if Self::is_retriable(exception) => {}
                        // Some other error, we will retry but log the error
                        _ => warn!("{:?}", e.error()),
                    }

                    failovers += 1;
                    let num_proxies = self.proxy_connections.len() as u32;
                    if failovers.is_multiple_of(num_proxies) {
                        // Back off once per pass over the servers, preserving the HDFS retry index
                        let delay = exponential_failover_sleep(
                            self.failover_sleep_base_millis,
                            self.failover_sleep_max_millis,
                            failovers / num_proxies,
                            rand::rng().random_range(0.5..1.5),
                        );
                        // Spawned on the client's runtime, so the timer works from any caller
                        let sleep = {
                            let _runtime = self.proxy_connections[0].handle.enter();
                            tokio::time::sleep(delay)
                        };
                        sleep.await;
                    }

                    proxy_index = (proxy_index + 1) % self.proxy_connections.len();
                }
            }
        }
    }

    fn convert_rpc_error(exception: String, msg: String) -> HdfsError {
        match exception.as_ref() {
            "org.apache.hadoop.fs.FileAlreadyExistsException" => HdfsError::AlreadyExists(msg),
            "org.apache.hadoop.hdfs.protocol.AlreadyBeingCreatedException" => {
                HdfsError::AlreadyExists(msg)
            }
            "java.io.FileNotFoundException" => HdfsError::FileNotFound(msg),
            ACCESS_CONTROL_EXCEPTION => HdfsError::PermissionDenied(msg),
            _ => HdfsError::RPCError(exception, msg),
        }
    }
}

fn exponential_failover_sleep(
    base_millis: u64,
    max_millis: u64,
    failovers: u32,
    jitter: f64,
) -> Duration {
    let uncapped = base_millis.saturating_mul(1u64 << failovers.min(32));
    let jittered = (uncapped as f64 * jitter) as u64;
    Duration::from_millis(jittered.min(max_millis))
}

#[cfg(test)]
mod tests {
    use super::*;
    use hadoop_native::security::gssapi::GssMajorCodes;

    #[test]
    fn namespace_guard_requires_finalized_blocks_from_expected_pool() {
        fn response(pool: &str) -> hdfs::GetBlockLocationsResponseProto {
            hdfs::GetBlockLocationsResponseProto {
                locations: Some(hdfs::LocatedBlocksProto {
                    file_length: 1,
                    blocks: vec![hdfs::LocatedBlockProto {
                        b: hdfs::ExtendedBlockProto {
                            pool_id: pool.to_owned(),
                            ..Default::default()
                        },
                        ..Default::default()
                    }],
                    is_last_block_complete: true,
                    ..Default::default()
                }),
            }
        }
        assert!(verify_namespace_blocks(response("BP-test"), "BP-test").is_ok());
        assert!(matches!(
            verify_namespace_blocks(response("BP-other"), "BP-test"),
            Err(HdfsError::NamespaceIdentity(_))
        ));
        assert!(verify_namespace_blocks(Default::default(), "BP-test").is_err());
        let mut unfinished = response("BP-test");
        unfinished.locations.as_mut().unwrap().under_construction = true;
        assert!(verify_namespace_blocks(unfinished, "BP-test").is_err());
        let mut empty = response("BP-test");
        empty.locations.as_mut().unwrap().blocks.clear();
        assert!(verify_namespace_blocks(empty, "BP-test").is_err());
    }

    #[test]
    fn test_authentication_errors_are_not_failed_over() {
        let authentication_errors = [
            HdfsError::NamespaceIdentity("block pool ID differs"),
            HdfsError::SASLError("Kerberos authentication failed".to_string()),
            HdfsError::GSSAPIError(
                GssMajorCodes::GSS_S_FAILURE,
                0,
                "No credentials".to_string(),
            ),
            HdfsError::NoSASLMechanism,
            HdfsError::FatalRPCError(
                SASL_EXCEPTION.to_string(),
                "SASL authentication failed".to_string(),
            ),
            HdfsError::FatalRPCError(
                ACCESS_CONTROL_EXCEPTION.to_string(),
                "Access denied".to_string(),
            ),
            HdfsError::RPCError(
                ACCESS_CONTROL_EXCEPTION.to_string(),
                "Permission denied".to_string(),
            ),
            HdfsError::FatalRPCError(
                INVALID_TOKEN_EXCEPTION.to_string(),
                "Invalid token".to_string(),
            ),
        ];

        assert!(
            authentication_errors
                .iter()
                .all(NameServiceProxy::is_authentication_error)
        );
    }

    #[test]
    fn test_only_a_denied_request_is_permission_denied() {
        let access_control_error = || {
            HdfsError::RPCError(
                ACCESS_CONTROL_EXCEPTION.to_string(),
                "Permission denied".to_string(),
            )
        };

        let denied = ProxyCallError::after_request(access_control_error());
        assert!(matches!(
            denied.into_error(),
            HdfsError::PermissionDenied(_)
        ));

        let rejected = ProxyCallError::before_request(access_control_error());
        assert!(matches!(rejected.into_error(), HdfsError::RPCError(..)));
    }

    #[test]
    fn test_transport_errors_can_still_fail_over() {
        let transport_errors = [
            HdfsError::IOError(std::io::Error::other("connection refused")),
            HdfsError::RPCError(
                STANDBY_EXCEPTION.to_string(),
                "NameNode is standby".to_string(),
            ),
            HdfsError::FatalRPCError(
                OBSERVER_RETRY_EXCEPTION.to_string(),
                "Retry on active NameNode".to_string(),
            ),
        ];

        assert!(
            transport_errors
                .iter()
                .all(|error| !NameServiceProxy::is_authentication_error(error))
        );
    }

    #[test]
    fn test_writes_only_fail_over_on_explicit_standby_errors() {
        let safe_failover_errors = [
            HdfsError::RPCError(
                STANDBY_EXCEPTION.to_string(),
                "NameNode is standby".to_string(),
            ),
            HdfsError::FatalRPCError(
                OBSERVER_RETRY_EXCEPTION.to_string(),
                "Retry on active NameNode".to_string(),
            ),
        ];
        assert!(
            safe_failover_errors
                .iter()
                .all(NameServiceProxy::is_safe_failover_error)
        );

        let ambiguous_errors = [
            HdfsError::IOError(std::io::Error::other("connection aborted")),
            HdfsError::FatalRPCError(
                "org.apache.hadoop.ipc.FatalConnectionException".to_string(),
                "request may have been processed".to_string(),
            ),
            HdfsError::SASLError("authentication failed".to_string()),
        ];
        assert!(
            ambiguous_errors
                .iter()
                .all(|error| !NameServiceProxy::is_safe_failover_error(error))
        );
    }

    #[test]
    fn test_pre_request_connection_errors_can_fail_over_writes() {
        let connection_error = ProxyCallError::before_request(HdfsError::IOError(
            std::io::Error::other("connection refused"),
        ));
        assert!(NameServiceProxy::is_safe_write_failover_error(
            &connection_error
        ));

        let ambiguous_error = ProxyCallError::after_request(HdfsError::IOError(
            std::io::Error::other("connection aborted"),
        ));
        assert!(!NameServiceProxy::is_safe_write_failover_error(
            &ambiguous_error
        ));
    }

    #[test]
    fn test_fatal_standby_only_retries_the_rejected_write() {
        let fatal = || HdfsError::FatalRPCError(STANDBY_EXCEPTION.to_owned(), "standby".into());
        let rejected = ProxyCallError::after_request(fatal());
        let ambiguous = ProxyCallError::UnrelatedFatal(fatal());
        assert!(NameServiceProxy::is_safe_write_failover_error(&rejected));
        assert!(!NameServiceProxy::is_safe_write_failover_error(&ambiguous));
    }

    #[test]
    fn test_known_unreachable_io_errors_can_fail_over_writes() {
        let safe_errors = [
            ErrorKind::AddrNotAvailable,
            ErrorKind::ConnectionRefused,
            ErrorKind::HostUnreachable,
            ErrorKind::NetworkUnreachable,
            ErrorKind::NotConnected,
        ];
        for kind in safe_errors {
            let error = ProxyCallError::after_request(HdfsError::IOError(kind.into()));
            assert!(NameServiceProxy::is_safe_write_failover_error(&error));
        }

        let ambiguous_errors = [
            ErrorKind::BrokenPipe,
            ErrorKind::ConnectionAborted,
            ErrorKind::ConnectionReset,
            ErrorKind::TimedOut,
            ErrorKind::UnexpectedEof,
        ];
        for kind in ambiguous_errors {
            let error = ProxyCallError::after_request(HdfsError::IOError(kind.into()));
            assert!(!NameServiceProxy::is_safe_write_failover_error(&error));
        }
    }

    #[test]
    fn test_exponential_failover_sleep() {
        assert_eq!(
            exponential_failover_sleep(500, 15_000, 1, 0.5),
            Duration::from_millis(500)
        );
        assert_eq!(
            exponential_failover_sleep(500, 15_000, 1, 1.0),
            Duration::from_millis(1_000)
        );
        assert_eq!(
            exponential_failover_sleep(500, 15_000, 5, 0.5),
            Duration::from_millis(8_000)
        );
        assert_eq!(
            exponential_failover_sleep(500, 15_000, 5, 1.49),
            Duration::from_millis(15_000)
        );
    }
}
