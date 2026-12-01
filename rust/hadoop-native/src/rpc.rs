use std::collections::HashMap;
use std::fmt::Debug;
use std::future::Future;
use std::io::ErrorKind;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use log::{debug, warn};
use prost::Message;
use socket2::SockRef;
use tokio::runtime::Handle;
use tokio::sync::{mpsc, oneshot};
use tokio::{io::AsyncWriteExt, net::TcpStream, task::JoinHandle};
use uuid::Uuid;

use crate::config::Configuration;
use crate::proto::common;
use crate::proto::common::rpc_response_header_proto::RpcStatusProto;
use crate::security::sasl::{
    MAX_SASL_RESPONSE_LENGTH, SaslReader, SaslWriter, needs_sasl, negotiate_sasl_session,
    resolve_token,
};
use crate::security::user::{Token, UserInfo};
use crate::{HadoopError, Result};

// Connect to a remote host and return a TcpStream with standard options we want
async fn connect_with_timeout<T, F>(
    addr: &str,
    timeout: Option<Duration>,
    connect: F,
) -> std::io::Result<T>
where
    F: Future<Output = std::io::Result<T>>,
{
    let Some(timeout) = timeout else {
        return connect.await;
    };

    tokio::time::timeout(timeout, connect).await.map_err(|_| {
        std::io::Error::new(
            ErrorKind::TimedOut,
            format!(
                "Timed out connecting to {addr} after {}ms",
                timeout.as_millis()
            ),
        )
    })?
}

async fn connect(addr: &str, config: &Configuration, handle: &Handle) -> Result<TcpStream> {
    let addr = addr.to_string();
    let timeout = config.ipc_client_connect_timeout();
    // Spawn a task to create the TcpStream so it captures the tokio runtime in case we
    // are not called from one
    let stream = handle
        .spawn(async move {
            let connect = TcpStream::connect(addr.as_str());
            connect_with_timeout(&addr, timeout, connect).await
        })
        .await
        .map_err(|error| {
            HadoopError::IOError(std::io::Error::other(format!(
                "connect task failed: {error}"
            )))
        })??;
    stream.set_nodelay(true)?;

    let sf = SockRef::from(&stream);
    sf.set_keepalive(true)?;

    Ok(stream)
}

type CallResult = oneshot::Sender<Result<Bytes>>;

/// Service-specific state carried in Hadoop RPC request and response headers.
pub trait RpcAlignmentContext: Debug + Send + 'static {
    fn request_state(&self) -> (Option<i64>, Option<Vec<u8>>);
    fn update_response(
        &mut self,
        state_id: Option<i64>,
        federated_state: Option<Vec<u8>>,
    ) -> Result<()>;
}

impl RpcAlignmentContext for () {
    fn request_state(&self) -> (Option<i64>, Option<Vec<u8>>) {
        (None, None)
    }

    fn update_response(&mut self, _: Option<i64>, _: Option<Vec<u8>>) -> Result<()> {
        Ok(())
    }
}

/// Service-specific settings used to establish a Hadoop RPC connection.
pub struct RpcConnectionOptions<'a> {
    pub protocol: &'a str,
    pub token_kind: &'a str,
    pub token_service: &'a str,
    pub effective_user: Option<String>,
    pub auth: Option<Arc<crate::security::ClientAuth>>,
    /// A token to authenticate with, taking precedence over tokens of `token_kind` in
    /// `HADOOP_TOKEN_FILE_LOCATION`. Supplying one makes the connection negotiate SASL even when
    /// Hadoop security is disabled, matching Hadoop's Java client.
    pub token: Option<Token>,
    /// The Kerberos principal the server must prove it holds, such as `yarn/rm.example.com@REALM`.
    /// Required for Kerberos authentication.
    pub server_principal: Option<String>,
}

/// The calls waiting for responses on a connection, until the connection closes.
#[derive(Debug)]
enum CallMap {
    Open(HashMap<i32, CallResult>),
    /// The connection closed. A fatal server response is kept, so calls that race with the close
    /// get the same error, as in Hadoop's `Client$Connection.markClosed`.
    Closed(Option<(String, String)>),
}

#[derive(Debug)]
pub struct RpcConnection<C: RpcAlignmentContext> {
    protocol: String,
    client_id: Vec<u8>,
    user_info: UserInfo,
    next_call_id: AtomicI32,
    alignment_context: Option<Arc<Mutex<C>>>,
    call_map: Arc<Mutex<CallMap>>,
    rpc_timeout: Option<Duration>,
    handle: Handle,
    sender: mpsc::Sender<Vec<u8>>,
    listener: Option<JoinHandle<()>>,
}

/// A pending RPC response that uses the configured Hadoop RPC timeout.
struct PendingRpcCall {
    call_id: i32,
    method_name: String,
    receiver: Option<oneshot::Receiver<Result<Bytes>>>,
    call_map: Arc<Mutex<CallMap>>,
    timeout: Option<Duration>,
    handle: Handle,
}

impl PendingRpcCall {
    async fn wait(mut self) -> Result<Bytes> {
        let receiver = self
            .receiver
            .take()
            .expect("RPC response receiver should only be consumed once");

        let response = match self.timeout {
            Some(timeout) => {
                let timed_response = {
                    let _runtime = self.handle.enter();
                    tokio::time::timeout(timeout, receiver)
                };
                timed_response.await.map_err(|_| {
                    HadoopError::IOError(std::io::Error::new(
                        ErrorKind::TimedOut,
                        format!(
                            "Timed out waiting for RPC response to {} after {}ms",
                            self.method_name,
                            timeout.as_millis()
                        ),
                    ))
                })?
            }
            None => receiver.await,
        };

        response.map_err(|_| {
            HadoopError::IOError(std::io::Error::new(
                ErrorKind::ConnectionAborted,
                "RPC listener disconnected",
            ))
        })?
    }
}

impl Drop for PendingRpcCall {
    fn drop(&mut self) {
        if let CallMap::Open(call_map) = &mut *self.call_map.lock().unwrap() {
            call_map.remove(&self.call_id);
        }
    }
}

impl<C: RpcAlignmentContext> RpcConnection<C> {
    pub async fn connect(
        url: &str,
        options: RpcConnectionOptions<'_>,
        alignment_context: Option<Arc<Mutex<C>>>,
        config: &Configuration,
        handle: &Handle,
    ) -> Result<Self> {
        Self::connect_with_token_service_aliases(
            url,
            options,
            &[],
            alignment_context,
            config,
            handle,
        )
        .await
    }

    /// Connects with additional service names for token lookup. The primary service in
    /// `options` is tried first, followed by the aliases in the order provided.
    pub async fn connect_with_token_service_aliases(
        url: &str,
        options: RpcConnectionOptions<'_>,
        token_service_aliases: &[String],
        alignment_context: Option<Arc<Mutex<C>>>,
        config: &Configuration,
        handle: &Handle,
    ) -> Result<Self> {
        let client_id = Uuid::new_v4().to_bytes_le().to_vec();
        let next_call_id = AtomicI32::new(0);
        let call_map = Arc::new(Mutex::new(CallMap::Open(HashMap::new())));
        let rpc_timeout = config.ipc_client_rpc_timeout();

        // The token is resolved once, before the header announces the auth protocol, so the
        // header and the mechanism use the same credential. Reading the token file is blocking
        // I/O, so it runs on the blocking pool, within the RPC timeout.
        let token_services: Vec<String> = std::iter::once(options.token_service.to_owned())
            .chain(token_service_aliases.iter().cloned())
            .collect();
        let supplied_token = options.token.is_some();
        let resolve = {
            let supplied = options.token.clone();
            let use_token_file = options.auth.is_none();
            let token_kind = options.token_kind.to_owned();
            let services = token_services.clone();
            handle.spawn_blocking(move || {
                resolve_token(supplied, use_token_file, &token_kind, &services)
            })
        };
        let resolved = match rpc_timeout {
            Some(timeout) => {
                let timed_resolve = {
                    let _runtime = handle.enter();
                    tokio::time::timeout(timeout, resolve)
                };
                timed_resolve.await.map_err(|_| {
                    HadoopError::IOError(std::io::Error::new(
                        ErrorKind::TimedOut,
                        format!(
                            "Timed out resolving the credentials for {url} after {}ms",
                            timeout.as_millis()
                        ),
                    ))
                })?
            }
            None => resolve.await,
        };
        let token = resolved.map_err(|error| {
            HadoopError::OperationFailed(format!("Failed to resolve the connection token: {error}"))
        })?;

        let mut stream = connect(url, config, handle).await?;
        stream.write_all("hrpc".as_bytes()).await?;
        // Current version
        stream.write_all(&[9u8]).await?;
        // Service class
        stream.write_all(&[0u8]).await?;
        // Auth protocol
        let sasl = needs_sasl(config.security_enabled(), token.as_ref());
        let explicit_token = supplied_token;
        if sasl {
            stream.write_all(&(-33i8).to_be_bytes()).await?;
        } else {
            stream.write_all(&(0i8).to_be_bytes()).await?;
        }

        let negotiation = negotiate_sasl_session(
            stream,
            config,
            options.effective_user,
            options.auth,
            token,
            explicit_token,
            sasl,
            handle.clone(),
            options.server_principal,
        );

        // Apply the RPC timeout to the SASL negotiation, so connecting fails if the server stops
        // responding
        let (user_info, reader, writer) = match rpc_timeout {
            Some(timeout) => {
                let timed_negotiation = {
                    let _runtime = handle.enter();
                    tokio::time::timeout(timeout, negotiation)
                };
                timed_negotiation.await.map_err(|_| {
                    HadoopError::IOError(std::io::Error::new(
                        ErrorKind::TimedOut,
                        format!(
                            "Timed out negotiating the connection to {url} after {}ms",
                            timeout.as_millis()
                        ),
                    ))
                })??
            }
            None => negotiation.await?,
        };
        let (sender, receiver) = mpsc::channel::<Vec<u8>>(1000);

        let mut conn = RpcConnection {
            protocol: options.protocol.to_owned(),
            client_id,
            user_info,
            next_call_id,
            alignment_context,
            call_map,
            rpc_timeout,
            handle: handle.clone(),
            listener: None,
            sender,
        };

        conn.start_sender(receiver, writer, handle);

        let context_header = conn
            .get_connection_header(-3, -1)
            .encode_length_delimited_to_vec();
        let context_msg = conn
            .get_connection_context()
            .encode_length_delimited_to_vec();
        conn.write_messages(&[&context_header, &context_msg])
            .await?;
        let listener = conn.start_listener(reader, handle)?;
        conn.listener = Some(listener);

        Ok(conn)
    }

    fn start_sender(
        &mut self,
        mut rx: mpsc::Receiver<Vec<u8>>,
        mut writer: SaslWriter,
        handle: &Handle,
    ) {
        handle.spawn(async move {
            while let Some(msg) = rx.recv().await {
                match writer.write_all(&msg).await {
                    Ok(_) => (),
                    Err(_) => break,
                }
            }
        });
    }

    fn start_listener(&mut self, reader: SaslReader, handle: &Handle) -> Result<JoinHandle<()>> {
        let call_map = Arc::clone(&self.call_map);
        let alignment_context = self.alignment_context.clone();
        let listener = handle.spawn(async move {
            RpcListener::new(call_map, reader, alignment_context)
                .start()
                .await;
        });
        Ok(listener)
    }

    /// Call IDs stay non-negative. Negative IDs are reserved for connection-level messages, such
    /// as SASL (-33) and the connection context (-3).
    fn get_next_call_id(&self) -> i32 {
        self.next_call_id.fetch_add(1, Ordering::SeqCst) & i32::MAX
    }

    fn get_connection_header(
        &self,
        call_id: i32,
        retry_count: i32,
    ) -> common::RpcRequestHeaderProto {
        let (state_id, router_federated_state) =
            if let Some(context) = self.alignment_context.as_ref() {
                let context = context.lock().unwrap();
                context.request_state()
            } else {
                (None, None)
            };

        common::RpcRequestHeaderProto {
            rpc_kind: Some(common::RpcKindProto::RpcProtocolBuffer as i32),
            // RPC_FINAL_PACKET
            rpc_op: Some(0),
            call_id,
            client_id: self.client_id.clone(),
            retry_count: Some(retry_count),
            state_id,
            router_federated_state,
            ..Default::default()
        }
    }

    fn get_connection_context(&self) -> common::IpcConnectionContextProto {
        let user_info = common::UserInformationProto {
            effective_user: self.user_info.effective_user.clone(),
            real_user: self.user_info.real_user.clone(),
        };

        let context = common::IpcConnectionContextProto {
            protocol: Some(self.protocol.clone()),
            user_info: Some(user_info),
        };

        debug!("Connection context: {:?}", context);
        context
    }

    pub fn is_alive(&self) -> bool {
        // A sender that stopped can't send requests, even if the socket still reads
        !self.sender.is_closed()
            && self
                .listener
                .as_ref()
                .is_some_and(|handle| !handle.is_finished())
    }

    async fn write_messages(&self, messages: &[&[u8]]) -> Result<()> {
        let _ = self.sender.send(encode_messages(messages)?).await;

        Ok(())
    }

    /// Send an RPC and await its response, applying `ipc.client.rpc-timeout.ms`.
    pub fn call(
        &self,
        method_name: &str,
        message: &[u8],
    ) -> impl Future<Output = Result<Bytes>> + Send + 'static {
        let call_id = self.get_next_call_id();
        let conn_header = self.get_connection_header(call_id, 0);

        debug!("RPC connection header: {:?}", conn_header);

        let conn_header_buf = conn_header.encode_length_delimited_to_vec();

        let msg_header = common::RequestHeaderProto {
            method_name: method_name.to_string(),
            declaring_class_protocol_name: self.protocol.clone(),
            client_protocol_version: 1,
        };
        debug!("RPC request header: {:?}", msg_header);

        let header_buf = msg_header.encode_length_delimited_to_vec();
        let request = encode_messages(&[&conn_header_buf, &header_buf, message]);
        let method_name = method_name.to_owned();
        let call_map = Arc::clone(&self.call_map);
        let sender = self.sender.clone();
        let timeout = self.rpc_timeout;
        let handle = self.handle.clone();

        async move {
            // A request that can't be framed fails the call, and nothing is sent
            let request = request?;
            let (response_sender, receiver) = oneshot::channel::<Result<Bytes>>();
            {
                let mut map = call_map.lock().unwrap();
                match &mut *map {
                    CallMap::Open(m) => {
                        m.insert(call_id, response_sender);
                    }
                    CallMap::Closed(Some((exception, message))) => {
                        return Err(HadoopError::FatalRPCError(
                            exception.clone(),
                            message.clone(),
                        ));
                    }
                    // The request was never sent, so callers may retry it anywhere
                    CallMap::Closed(None) => {
                        return Err(HadoopError::IOError(std::io::Error::new(
                            ErrorKind::NotConnected,
                            "RPC listener disconnected before the request was sent",
                        )));
                    }
                }
            }

            let response = PendingRpcCall {
                call_id,
                method_name,
                receiver: Some(receiver),
                call_map,
                timeout,
                handle,
            };

            if sender.send(request).await.is_err() {
                return Err(HadoopError::IOError(std::io::Error::new(
                    ErrorKind::NotConnected,
                    "RPC sender disconnected before the request was sent",
                )));
            }

            response.wait().await
        }
    }
}

/// Largest request accepted, matching Hadoop's default `ipc.maximum.data.length`
const MAX_REQUEST_LENGTH: usize = 64 * 1024 * 1024;

/// Frames messages with their total length. The total is checked, so a request too large for the
/// 4-byte length prefix is an error, not a truncated or misframed request.
fn encode_messages(messages: &[&[u8]]) -> Result<Vec<u8>> {
    let size = messages
        .iter()
        .try_fold(0usize, |total, message| total.checked_add(message.len()))
        .filter(|total| *total <= MAX_REQUEST_LENGTH)
        .ok_or_else(|| {
            HadoopError::InvalidArgument(format!(
                "RPC request is larger than the {MAX_REQUEST_LENGTH} byte limit"
            ))
        })?;
    let mut buf = Vec::with_capacity(size + 4);
    buf.extend((size as u32).to_be_bytes());
    for message in messages {
        buf.extend(*message);
    }
    Ok(buf)
}

impl<C: RpcAlignmentContext> Drop for RpcConnection<C> {
    fn drop(&mut self) {
        // Stop reading from the socket once nothing can use the connection
        if let Some(listener) = self.listener.take() {
            listener.abort();
        }
        // Nothing reads responses any more, so fail the calls still waiting for one now rather
        // than at their timeout. They may have been sent, so the failure is ambiguous.
        let pending = match self.call_map.lock() {
            Ok(mut map) => match &mut *map {
                CallMap::Open(calls) => {
                    let calls = std::mem::take(calls);
                    *map = CallMap::Closed(None);
                    calls
                }
                CallMap::Closed(_) => HashMap::new(),
            },
            Err(_) => HashMap::new(),
        };
        for (_, call) in pending {
            let _ = call.send(Err(HadoopError::IOError(std::io::Error::new(
                ErrorKind::ConnectionAborted,
                "RPC connection closed",
            ))));
        }
    }
}

struct RpcListener<C: RpcAlignmentContext> {
    call_map: Arc<Mutex<CallMap>>,
    reader: SaslReader,
    alive: bool,
    alignment_context: Option<Arc<Mutex<C>>>,
}

impl<C: RpcAlignmentContext> RpcListener<C> {
    fn new(
        call_map: Arc<Mutex<CallMap>>,
        reader: SaslReader,
        alignment_context: Option<Arc<Mutex<C>>>,
    ) -> Self {
        RpcListener {
            call_map,
            reader,
            alive: true,
            alignment_context,
        }
    }

    async fn start(&mut self) {
        let closing = loop {
            if let Err(error) = self.read_response().await {
                match &error {
                    HadoopError::IOError(e) if e.kind() == ErrorKind::UnexpectedEof => {}
                    e => {
                        warn!("RPC listener error: {:?}", e);
                    }
                }
                break error;
            }
        };
        self.alive = false;

        let fatal = match &closing {
            HadoopError::FatalRPCError(exception, message) => {
                Some((exception.clone(), message.clone()))
            }
            _ => None,
        };
        let previous = std::mem::replace(
            &mut *self.call_map.lock().unwrap(),
            CallMap::Closed(fatal.clone()),
        );
        if let CallMap::Open(map) = previous {
            for (_, call) in map {
                let error = match &fatal {
                    Some((exception, message)) => {
                        HadoopError::FatalRPCError(exception.clone(), message.clone())
                    }
                    None => HadoopError::IOError(std::io::Error::new(
                        std::io::ErrorKind::ConnectionAborted,
                        "RPC listener disconnected",
                    )),
                };
                let _ = call.send(Err(error));
            }
        }
    }

    async fn read_response(&mut self) -> Result<()> {
        // Read the size of the message
        let mut buf = [0u8; 4];
        self.reader.read_exact(&mut buf).await?;
        let msg_length = u32::from_be_bytes(buf) as usize;
        if msg_length > MAX_SASL_RESPONSE_LENGTH {
            return Err(HadoopError::IOError(std::io::Error::new(
                ErrorKind::InvalidData,
                format!("server sent a {msg_length} byte response, over the limit"),
            )));
        }

        // Read the whole message
        let mut buf = BytesMut::zeroed(msg_length);
        self.reader.read_exact(&mut buf).await?;

        let mut bytes = buf.freeze();
        let rpc_response = common::RpcResponseHeaderProto::decode_length_delimited(&mut bytes)?;

        debug!("RPC header response: {:?}", rpc_response);

        // Unknown statuses are invalid, not successes
        let status = RpcStatusProto::try_from(rpc_response.status).map_err(|_| {
            HadoopError::IOError(std::io::Error::new(
                ErrorKind::InvalidData,
                format!("unknown RPC status {}", rpc_response.status),
            ))
        })?;
        let call_id = rpc_response.call_id as i32;

        if status == RpcStatusProto::Fatal {
            warn!(
                "RPC fatal error: {}: {}",
                rpc_response.exception_class_name(),
                rpc_response.error_msg()
            );
            let error = HadoopError::FatalRPCError(
                rpc_response.exception_class_name().to_string(),
                rpc_response.error_msg().to_string(),
            );
            // A fatal response for a request belongs to that request, which the server has
            // answered. Other calls on the connection are unaffected, so only this call fails.
            if call_id >= 0 {
                let request = match &mut *self.call_map.lock().unwrap() {
                    CallMap::Open(calls) => calls.remove(&call_id),
                    CallMap::Closed(_) => None,
                };
                if let Some(request) = request {
                    let _ = request.send(Err(error));
                    return Ok(());
                }
            }
            // Connection-level responses, such as an authorization failure of the connection
            // context on call ID -3, close the connection and fail every pending call
            return Err(error);
        }

        let call = match &mut *self.call_map.lock().unwrap() {
            CallMap::Open(calls) => calls.remove(&call_id),
            CallMap::Closed(_) => None,
        };

        if let Some(call) = call {
            match status {
                RpcStatusProto::Success => {
                    self.alignment_context
                        .as_ref()
                        .map(|alignment_context| {
                            alignment_context.lock().unwrap().update_response(
                                rpc_response.state_id,
                                rpc_response.router_federated_state,
                            )
                        })
                        .transpose()?;

                    let _ = call.send(Ok(bytes));
                }
                RpcStatusProto::Error => {
                    let _ = call.send(Err(HadoopError::RPCError(
                        rpc_response.exception_class_name().to_string(),
                        rpc_response.error_msg().to_string(),
                    )));
                }
                RpcStatusProto::Fatal => unreachable!("fatal responses are handled above"),
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::CallMap;
    use std::collections::HashMap;
    use std::io::ErrorKind;
    use std::sync::atomic::AtomicI32;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::mpsc;

    use tokio::sync::oneshot;

    use super::{PendingRpcCall, RpcConnection, RpcConnectionOptions, connect_with_timeout};
    use crate::config::Configuration;
    use crate::security::user::UserInfo;

    /// Starts a server that accepts connections and reads from them, but never responds.
    async fn silent_server() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 1024];
                    while socket.read(&mut buf).await.is_ok_and(|read| read > 0) {}
                });
            }
        });
        addr
    }

    #[test]
    fn connection_context_contains_protocol_and_user() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let (sender, _receiver) = mpsc::channel(1);
        let connection = RpcConnection::<()> {
            protocol: "org.apache.hadoop.example.Protocol".to_owned(),
            client_id: Vec::new(),
            user_info: UserInfo {
                real_user: Some("real-user".to_owned()),
                effective_user: Some("alice".to_owned()),
            },
            next_call_id: AtomicI32::new(0),
            alignment_context: None,
            call_map: Arc::new(Mutex::new(CallMap::Open(HashMap::new()))),
            rpc_timeout: None,
            handle: runtime.handle().clone(),
            sender,
            listener: None,
        };

        let context = connection.get_connection_context();
        assert_eq!(
            context.protocol.as_deref(),
            Some("org.apache.hadoop.example.Protocol")
        );
        let user = context.user_info.unwrap();
        assert_eq!(user.real_user.as_deref(), Some("real-user"));
        assert_eq!(user.effective_user.as_deref(), Some("alice"));
    }

    #[test]
    fn connect_timeout_returns_timed_out_io_error() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let error = runtime
            .block_on(connect_with_timeout(
                "namenode.example.com:8020",
                Some(Duration::from_millis(1)),
                std::future::pending::<std::io::Result<()>>(),
            ))
            .unwrap_err();

        assert_eq!(error.kind(), ErrorKind::TimedOut);
        assert_eq!(
            error.to_string(),
            "Timed out connecting to namenode.example.com:8020 after 1ms"
        );
    }

    #[test]
    fn rpc_timeout_returns_timed_out_error_and_removes_pending_call() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let call_map = Arc::new(Mutex::new(CallMap::Open(HashMap::new())));
        let (sender, receiver) = oneshot::channel();
        if let CallMap::Open(calls) = &mut *call_map.lock().unwrap() {
            calls.insert(1, sender);
        }

        let response = PendingRpcCall {
            call_id: 1,
            method_name: "getFileInfo".to_owned(),
            receiver: Some(receiver),
            call_map: Arc::clone(&call_map),
            timeout: Some(Duration::from_millis(1)),
            handle: runtime.handle().clone(),
        };
        let error = runtime.block_on(response.wait()).unwrap_err();

        assert!(
            matches!(error, crate::HadoopError::IOError(ref e) if e.kind() == ErrorKind::TimedOut)
        );
        assert!(matches!(&*call_map.lock().unwrap(), CallMap::Open(calls) if calls.is_empty()));
    }

    #[test]
    fn negotiation_times_out_when_server_does_not_respond() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        let config = Configuration::new(
            None,
            Some(HashMap::from([
                (
                    "hadoop.security.authentication".to_owned(),
                    "kerberos".to_owned(),
                ),
                ("ipc.client.rpc-timeout.ms".to_owned(), "50".to_owned()),
            ])),
        )
        .unwrap();

        let options = RpcConnectionOptions {
            protocol: "org.apache.hadoop.example.Protocol",
            token_kind: "EXAMPLE_TOKEN",
            token_service: "example",
            effective_user: None,
            auth: None,
            token: None,
            server_principal: None,
        };

        let error = runtime
            .block_on(async {
                let url = silent_server().await;
                let connect =
                    RpcConnection::<()>::connect(&url, options, None, &config, runtime.handle());
                tokio::time::timeout(Duration::from_secs(10), connect)
                    .await
                    .expect("the negotiation should time out on its own")
            })
            .err()
            .unwrap();

        assert!(
            matches!(error, crate::HadoopError::IOError(ref e) if e.kind() == ErrorKind::TimedOut),
            "{error:?}"
        );
        assert!(
            error
                .to_string()
                .contains("Timed out negotiating the connection to 127.0.0.1:"),
            "{error}"
        );
    }

    #[test]
    fn supplied_token_negotiates_sasl_without_security() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let config = Configuration::new(
            None,
            Some(HashMap::from([(
                "ipc.client.rpc-timeout.ms".to_owned(),
                "200".to_owned(),
            )])),
        )
        .unwrap();

        let header = runtime.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = listener.local_addr().unwrap().to_string();
            let server = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut header = [0u8; 7];
                socket.read_exact(&mut header).await.unwrap();
                header
            });

            let options = RpcConnectionOptions {
                protocol: "org.apache.hadoop.example.Protocol",
                token_kind: "EXAMPLE_TOKEN",
                token_service: "example",
                effective_user: None,
                auth: None,
                server_principal: None,
                token: Some(crate::security::user::Token::new(
                    b"id".to_vec(),
                    b"pw".to_vec(),
                    "EXAMPLE_TOKEN",
                    "example",
                )),
            };
            // The server never answers the SASL negotiation, so this times out.
            let _ =
                RpcConnection::<()>::connect(&url, options, None, &config, runtime.handle()).await;
            server.await.unwrap()
        });

        assert_eq!(&header[..4], b"hrpc");
        assert_eq!(header[6] as i8, -33, "expected the SASL auth protocol");
    }

    #[test]
    fn fatal_responses_reach_the_call() {
        use prost::Message;

        use crate::proto::common::{
            RpcRequestHeaderProto, RpcResponseHeaderProto,
            rpc_response_header_proto::RpcStatusProto,
        };

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let config = Configuration::new(None, None).unwrap();
        let error = runtime.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = listener.local_addr().unwrap().to_string();
            tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut header = [0u8; 7];
                socket.read_exact(&mut header).await.unwrap();
                // The connection context, then the call
                let mut call = Vec::new();
                for _ in 0..2 {
                    let mut length = [0u8; 4];
                    socket.read_exact(&mut length).await.unwrap();
                    call = vec![0u8; u32::from_be_bytes(length) as usize];
                    socket.read_exact(&mut call).await.unwrap();
                }
                let request = RpcRequestHeaderProto::decode_length_delimited(&call[..]).unwrap();
                let response = RpcResponseHeaderProto {
                    call_id: request.call_id as u32,
                    status: RpcStatusProto::Fatal as i32,
                    exception_class_name: Some("org.example.FatalException".to_string()),
                    error_msg: Some("fatal".to_string()),
                    ..Default::default()
                }
                .encode_length_delimited_to_vec();
                socket
                    .write_all(&(response.len() as u32).to_be_bytes())
                    .await
                    .unwrap();
                socket.write_all(&response).await.unwrap();
                let mut rest = Vec::new();
                let _ = socket.read_to_end(&mut rest).await;
            });

            let options = RpcConnectionOptions {
                protocol: "org.apache.hadoop.example.Protocol",
                token_kind: "EXAMPLE_TOKEN",
                token_service: "example",
                effective_user: None,
                auth: None,
                token: None,
                server_principal: None,
            };
            let connection =
                RpcConnection::<()>::connect(&url, options, None, &config, runtime.handle())
                    .await
                    .unwrap();
            connection.call("method", &[]).await.err().unwrap()
        });
        assert!(
            matches!(&error, crate::HadoopError::FatalRPCError(class, _) if class == "org.example.FatalException"),
            "{error:?}"
        );
    }

    /// A server that answers the SASL negotiation by offering only SIMPLE authentication.
    async fn simple_only_server() -> String {
        use prost::Message;

        use crate::proto::common::{
            RpcResponseHeaderProto, RpcSaslProto,
            rpc_response_header_proto::RpcStatusProto,
            rpc_sasl_proto::{SaslAuth, SaslState},
        };

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            // The connection header, then the client's negotiate message
            let mut header = [0u8; 7];
            socket.read_exact(&mut header).await.unwrap();
            let mut length = [0u8; 4];
            socket.read_exact(&mut length).await.unwrap();
            let mut message = vec![0u8; u32::from_be_bytes(length) as usize];
            socket.read_exact(&mut message).await.unwrap();

            let response_header = RpcResponseHeaderProto {
                call_id: -33i32 as u32,
                status: RpcStatusProto::Success as i32,
                ..Default::default()
            }
            .encode_length_delimited_to_vec();
            let negotiate = RpcSaslProto {
                state: SaslState::Negotiate as i32,
                auths: vec![SaslAuth {
                    method: "SIMPLE".to_string(),
                    mechanism: String::new(),
                    ..Default::default()
                }],
                ..Default::default()
            }
            .encode_length_delimited_to_vec();
            let length = (response_header.len() + negotiate.len()) as u32;
            socket.write_all(&length.to_be_bytes()).await.unwrap();
            socket.write_all(&response_header).await.unwrap();
            socket.write_all(&negotiate).await.unwrap();
            // Keep the connection open while the client decides
            let mut rest = Vec::new();
            let _ = socket.read_to_end(&mut rest).await;
        });
        addr
    }

    #[test]
    fn supplied_token_refuses_simple_authentication() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let options = || RpcConnectionOptions {
            protocol: "org.apache.hadoop.example.Protocol",
            token_kind: "EXAMPLE_TOKEN",
            token_service: "example",
            effective_user: None,
            auth: None,
            server_principal: None,
            token: Some(crate::security::user::Token::new(
                b"id".to_vec(),
                b"pw".to_vec(),
                "EXAMPLE_TOKEN",
                "example",
            )),
        };

        // A server that asks a client with a token for SIMPLE authentication is not one that
        // issued the token, so the client must not talk to it unauthenticated
        let config = Configuration::new(None, None).unwrap();
        let error = runtime
            .block_on(async {
                let url = simple_only_server().await;
                RpcConnection::<()>::connect(&url, options(), None, &config, runtime.handle()).await
            })
            .err()
            .unwrap();
        assert!(
            matches!(error, crate::HadoopError::SASLError(_)),
            "{error:?}"
        );

        // Fallback allowed in the configuration does not apply to a connection given a token
        let fallback = Configuration::new(
            None,
            Some(HashMap::from([(
                "ipc.client.fallback-to-simple-auth-allowed".to_owned(),
                "true".to_owned(),
            )])),
        )
        .unwrap();
        // Not even when fallback is allowed: a token is only ever held by a service that issues
        // tokens, and those never accept SIMPLE
        let error = runtime
            .block_on(async {
                let url = simple_only_server().await;
                RpcConnection::<()>::connect(&url, options(), None, &fallback, runtime.handle())
                    .await
            })
            .err()
            .unwrap();
        assert!(
            matches!(error, crate::HadoopError::SASLError(_)),
            "{error:?}"
        );
    }

    /// A server that offers TOKEN/DIGEST-MD5, then reports success without sending `rspauth`,
    /// so it never proves that it knows the token's password.
    async fn unauthenticated_digest_server() -> String {
        use prost::Message;

        use crate::proto::common::{
            RpcResponseHeaderProto, RpcSaslProto,
            rpc_response_header_proto::RpcStatusProto,
            rpc_sasl_proto::{SaslAuth, SaslState},
        };

        async fn send(socket: &mut tokio::net::TcpStream, message: RpcSaslProto) {
            let header = RpcResponseHeaderProto {
                call_id: -33i32 as u32,
                status: RpcStatusProto::Success as i32,
                ..Default::default()
            }
            .encode_length_delimited_to_vec();
            let message = message.encode_length_delimited_to_vec();
            let length = (header.len() + message.len()) as u32;
            socket.write_all(&length.to_be_bytes()).await.unwrap();
            socket.write_all(&header).await.unwrap();
            socket.write_all(&message).await.unwrap();
        }

        async fn read_message(socket: &mut tokio::net::TcpStream) {
            let mut length = [0u8; 4];
            socket.read_exact(&mut length).await.unwrap();
            let mut message = vec![0u8; u32::from_be_bytes(length) as usize];
            socket.read_exact(&mut message).await.unwrap();
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut header = [0u8; 7];
            socket.read_exact(&mut header).await.unwrap();
            read_message(&mut socket).await;

            let challenge = b"realm=\"default\",nonce=\"bm9uY2U=\",qop=\"auth\",\
                charset=utf-8,algorithm=md5-sess";
            send(
                &mut socket,
                RpcSaslProto {
                    state: SaslState::Negotiate as i32,
                    auths: vec![SaslAuth {
                        method: "TOKEN".to_string(),
                        mechanism: "DIGEST-MD5".to_string(),
                        protocol: Some(String::new()),
                        server_id: Some("default".to_string()),
                        challenge: Some(challenge.to_vec()),
                    }],
                    ..Default::default()
                },
            )
            .await;
            // The client's DIGEST-MD5 response, answered with a bare SUCCESS
            read_message(&mut socket).await;
            send(
                &mut socket,
                RpcSaslProto {
                    state: SaslState::Success as i32,
                    ..Default::default()
                },
            )
            .await;
            let mut rest = Vec::new();
            let _ = socket.read_to_end(&mut rest).await;
        });
        addr
    }

    #[test]
    fn success_before_the_server_authenticates_is_refused() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let options = RpcConnectionOptions {
            protocol: "org.apache.hadoop.example.Protocol",
            token_kind: "EXAMPLE_TOKEN",
            token_service: "example",
            effective_user: None,
            auth: None,
            server_principal: None,
            token: Some(crate::security::user::Token::new(
                b"id".to_vec(),
                b"pw".to_vec(),
                "EXAMPLE_TOKEN",
                "example",
            )),
        };
        let config = Configuration::new(None, None).unwrap();
        let error = runtime
            .block_on(async {
                let url = unauthenticated_digest_server().await;
                RpcConnection::<()>::connect(&url, options, None, &config, runtime.handle()).await
            })
            .err()
            .unwrap();
        assert!(
            matches!(&error, crate::HadoopError::SASLError(message) if message.contains("before authentication completed")),
            "{error:?}"
        );
    }

    /// A fatal response on the connection context's call ID, -3, has no pending call. It closes
    /// the connection, so the pending call and any call made afterwards get the fatal error.
    #[test]
    fn connection_level_fatal_response_fails_every_call() {
        use prost::Message;

        use crate::proto::common::{
            RpcRequestHeaderProto, RpcResponseHeaderProto,
            rpc_response_header_proto::RpcStatusProto,
        };

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let config = Configuration::new(None, None).unwrap();
        let (first, second) = runtime.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = listener.local_addr().unwrap().to_string();
            tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut header = [0u8; 7];
                socket.read_exact(&mut header).await.unwrap();
                // The connection context, then the call
                for _ in 0..2 {
                    let mut length = [0u8; 4];
                    socket.read_exact(&mut length).await.unwrap();
                    let mut call = vec![0u8; u32::from_be_bytes(length) as usize];
                    socket.read_exact(&mut call).await.unwrap();
                    let _ = RpcRequestHeaderProto::decode_length_delimited(&call[..]).unwrap();
                }
                let response = RpcResponseHeaderProto {
                    call_id: (-3i32) as u32,
                    status: RpcStatusProto::Fatal as i32,
                    exception_class_name: Some(
                        "org.apache.hadoop.security.AccessControlException".to_string(),
                    ),
                    error_msg: Some("denied".to_string()),
                    ..Default::default()
                }
                .encode_length_delimited_to_vec();
                socket
                    .write_all(&(response.len() as u32).to_be_bytes())
                    .await
                    .unwrap();
                socket.write_all(&response).await.unwrap();
                let mut rest = Vec::new();
                let _ = socket.read_to_end(&mut rest).await;
            });

            let options = RpcConnectionOptions {
                protocol: "org.apache.hadoop.example.Protocol",
                token_kind: "EXAMPLE_TOKEN",
                token_service: "example",
                effective_user: None,
                auth: None,
                token: None,
                server_principal: None,
            };
            let connection =
                RpcConnection::<()>::connect(&url, options, None, &config, runtime.handle())
                    .await
                    .unwrap();
            let first = connection.call("method", &[]).await.err().unwrap();
            // Made after the connection closed, so it must not look like a plain disconnect
            let second = connection.call("method", &[]).await.err().unwrap();
            (first, second)
        });

        for error in [first, second] {
            assert!(
                matches!(&error, crate::HadoopError::FatalRPCError(class, _)
                    if class == "org.apache.hadoop.security.AccessControlException"),
                "{error:?}"
            );
        }
    }

    /// A fatal response for one request fails only that request. The server answered it, so the
    /// connection stays usable, and later calls on it succeed.
    #[test]
    fn request_fatal_response_leaves_the_connection_usable() {
        use prost::Message;

        use crate::proto::common::{
            RpcRequestHeaderProto, RpcResponseHeaderProto,
            rpc_response_header_proto::RpcStatusProto,
        };

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let config = Configuration::new(None, None).unwrap();
        let (first, second) = runtime.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = listener.local_addr().unwrap().to_string();
            tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut header = [0u8; 7];
                socket.read_exact(&mut header).await.unwrap();
                // The connection context, then each call, answered as it arrives
                async fn read_message(socket: &mut tokio::net::TcpStream) -> Vec<u8> {
                    let mut length = [0u8; 4];
                    socket.read_exact(&mut length).await.unwrap();
                    let mut message = vec![0u8; u32::from_be_bytes(length) as usize];
                    socket.read_exact(&mut message).await.unwrap();
                    message
                }
                let _ = read_message(&mut socket).await;
                let respond = |call: Vec<u8>, status: RpcStatusProto| {
                    let request =
                        RpcRequestHeaderProto::decode_length_delimited(&call[..]).unwrap();
                    let response = RpcResponseHeaderProto {
                        call_id: request.call_id as u32,
                        status: status as i32,
                        exception_class_name: Some(
                            "org.apache.hadoop.ipc.RetriableException".to_string(),
                        ),
                        error_msg: Some("try again".to_string()),
                        ..Default::default()
                    }
                    .encode_length_delimited_to_vec();
                    (response, status)
                };
                for status in [RpcStatusProto::Fatal, RpcStatusProto::Success] {
                    let call = read_message(&mut socket).await;
                    let (response, _) = respond(call, status);
                    socket
                        .write_all(&(response.len() as u32).to_be_bytes())
                        .await
                        .unwrap();
                    socket.write_all(&response).await.unwrap();
                }
                let mut rest = Vec::new();
                let _ = socket.read_to_end(&mut rest).await;
            });

            let options = RpcConnectionOptions {
                protocol: "org.apache.hadoop.example.Protocol",
                token_kind: "EXAMPLE_TOKEN",
                token_service: "example",
                effective_user: None,
                auth: None,
                token: None,
                server_principal: None,
            };
            let connection =
                RpcConnection::<()>::connect(&url, options, None, &config, runtime.handle())
                    .await
                    .unwrap();
            let first = connection.call("method", &[]).await.err().unwrap();
            let second = connection.call("method", &[]).await;
            (first, second)
        });

        assert!(
            matches!(&first, crate::HadoopError::FatalRPCError(class, _)
                if class == "org.apache.hadoop.ipc.RetriableException"),
            "{first:?}"
        );
        second.expect("the connection is still usable after a request's fatal response");
    }

    /// Dropping a connection fails the calls still waiting on it at once, instead of leaving them
    /// to wait for their timeout.
    #[test]
    fn dropping_a_connection_fails_pending_calls() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let config = Configuration::new(None, None).unwrap();
        let error = runtime.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = listener.local_addr().unwrap().to_string();
            // Reads everything and never answers
            tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut rest = Vec::new();
                let _ = socket.read_to_end(&mut rest).await;
            });

            let options = RpcConnectionOptions {
                protocol: "org.apache.hadoop.example.Protocol",
                token_kind: "EXAMPLE_TOKEN",
                token_service: "example",
                effective_user: None,
                auth: None,
                token: None,
                server_principal: None,
            };
            let connection =
                RpcConnection::<()>::connect(&url, options, None, &config, runtime.handle())
                    .await
                    .unwrap();
            // Let the call register and send before the connection goes away
            let call = tokio::spawn(connection.call("method", &[]));
            tokio::time::sleep(Duration::from_millis(200)).await;
            drop(connection);
            // Far shorter than the 120s default RPC timeout
            tokio::time::timeout(Duration::from_secs(5), call)
                .await
                .expect("the pending call should fail when its connection is dropped")
                .unwrap()
                .err()
                .unwrap()
        });

        assert!(
            matches!(&error, crate::HadoopError::IOError(e) if e.kind() == ErrorKind::ConnectionAborted),
            "{error:?}"
        );
    }
}
