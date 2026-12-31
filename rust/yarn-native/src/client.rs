use std::collections::HashMap;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use hadoop_native::security::user::Token;
use hadoop_native::security::{ClientAuth, KerberosCredentials};
use tokio::runtime::{Handle, Runtime, RuntimeFlavor};

use crate::config::Configuration;
use crate::ids::{ApplicationAttemptId, ApplicationId, ContainerId};
use crate::proto::yarn::{
    ApplicationSubmissionContextProto, GetApplicationsRequestProto, NodeStateProto,
    SignalContainerCommandProto, YarnApplicationStateProto,
};
use crate::proxy::{RpcProtocol, YarnProxy};
use crate::records::{
    ApplicationAttemptReport, ApplicationReport, ApplicationState, ApplicationSubmissionContext,
    ClusterMetrics, ContainerReport, NodeReport, NodeState, QueueInfo, Resource,
    SignalContainerCommand,
};
use crate::resourcemanager::client_protocol::ApplicationClientProtocol;
use crate::{Result, YarnError};

/// Holds either a [Runtime] or a [Handle] to an existing runtime for IO tasks
#[derive(Debug)]
#[non_exhaustive]
pub enum IORuntime {
    Runtime(Runtime),
    Handle(Handle),
}

impl From<Runtime> for IORuntime {
    fn from(value: Runtime) -> Self {
        Self::Runtime(value)
    }
}

impl From<Handle> for IORuntime {
    fn from(value: Handle) -> Self {
        Self::Handle(value)
    }
}

#[derive(Clone, Debug)]
pub(crate) enum RuntimeHolder {
    Owned(Arc<OwnedRuntime>),
    Borrowed(Handle),
    Default(Arc<OwnedRuntime>),
}

/// A runtime owned by the client, possibly initialized on first use. Shut down in the background
/// so the last client can be dropped from async code.
#[derive(Debug, Default)]
pub(crate) struct OwnedRuntime(OnceLock<Runtime>);

impl Drop for OwnedRuntime {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

/// Waits for `duration` on the runtime of `handle`, so the timer works when the caller isn't
/// in a Tokio runtime, as when the client created its own.
pub(crate) async fn sleep_on(handle: &Handle, duration: Duration) {
    // The timer is created on the runtime that drives it, not on the caller's. Creating the sleep
    // inside the runtime's context means no task is spawned, so dropping this future cancels it.
    let sleep = {
        let _runtime = handle.enter();
        tokio::time::sleep(duration)
    };
    sleep.await;
}

impl RuntimeHolder {
    pub(crate) async fn sleep(&self, duration: Duration) {
        sleep_on(&self.get_handle(), duration).await;
    }

    pub(crate) fn get_handle(&self) -> Handle {
        match self {
            Self::Owned(rt) => {
                rt.0.get()
                    .expect("owned runtime is initialized")
                    .handle()
                    .clone()
            }
            Self::Borrowed(handle) => handle.clone(),
            Self::Default(rt) => match Handle::try_current() {
                Ok(handle) => handle,
                Err(_) => {
                    rt.0.get_or_init(|| Runtime::new().expect("Failed to create tokio runtime"))
                        .handle()
                        .clone()
                }
            },
        }
    }
}

impl Default for RuntimeHolder {
    fn default() -> Self {
        Self::Default(Arc::default())
    }
}

impl From<IORuntime> for RuntimeHolder {
    fn from(runtime: IORuntime) -> Self {
        match runtime {
            IORuntime::Runtime(runtime) => {
                Self::Owned(Arc::new(OwnedRuntime(OnceLock::from(runtime))))
            }
            IORuntime::Handle(handle) => Self::Borrowed(handle),
        }
    }
}

/// Settings shared by the client builders.
#[derive(Default)]
pub(crate) struct ClientOptions {
    pub(crate) config: Option<HashMap<String, String>>,
    pub(crate) config_dir: Option<String>,
    pub(crate) runtime: RuntimeHolder,
    pub(crate) user: Option<String>,
    pub(crate) kerberos_principal: Option<String>,
    pub(crate) kerberos_keytab: Option<String>,
    pub(crate) kerberos_cache: Option<String>,
}

/// What every client needs to open connections, built from [`ClientOptions`].
#[derive(Clone, Debug)]
pub(crate) struct ClientContext {
    pub(crate) config: Arc<Configuration>,
    pub(crate) rt_holder: RuntimeHolder,
    pub(crate) user: Option<String>,
    pub(crate) auth: Option<Arc<ClientAuth>>,
}

impl ClientOptions {
    pub(crate) fn build_context_sync(mut self) -> Result<ClientContext> {
        let config = Configuration::new(self.config_dir.take(), self.config.take())?;
        self.build_context_with_config(config)
    }

    pub(crate) async fn build_context(mut self) -> Result<ClientContext> {
        let config = Configuration::new_async(self.config_dir.take(), self.config.take()).await?;
        self.build_context_with_config(config)
    }

    fn build_context_with_config(self, config: Configuration) -> Result<ClientContext> {
        let auth = KerberosCredentials::new(
            self.kerberos_principal,
            self.kerberos_keytab,
            self.kerberos_cache,
        )?
        .map(ClientAuth::new);

        Ok(ClientContext {
            config: Arc::new(config),
            rt_holder: self.runtime,
            user: self.user,
            auth,
        })
    }
}

/// Adds the settings in [`ClientOptions`] to a builder with an `options` field.
macro_rules! client_options_methods {
    () => {
        /// Set configs to use for the client. The provided configs will override any found in the config files loaded
        pub fn with_config(
            mut self,
            config: impl IntoIterator<Item = (impl Into<String>, impl Into<String>)>,
        ) -> Self {
            self.options.config = Some(
                config
                    .into_iter()
                    .map(|(k, v)| (k.into(), v.into()))
                    .collect(),
            );
            self
        }

        /// Set the configuration directory path to read from, overriding the environment.
        pub fn with_config_dir(mut self, config_dir: impl Into<String>) -> Self {
            self.options.config_dir = Some(config_dir.into());
            self
        }

        /// Set the effective user for the client. If not set, the client will detect user from environment variables `HADOOP_USER_NAME` or `HADOOP_PROXY_USER`.
        pub fn with_user(mut self, user: impl Into<String>) -> Self {
            self.options.user = Some(user.into());
            self
        }

        /// Set the Kerberos principal used by this client.
        pub fn with_kerberos_principal(mut self, principal: impl Into<String>) -> Self {
            self.options.kerberos_principal = Some(principal.into());
            self
        }

        /// Set the Kerberos keytab used by this client.
        pub fn with_kerberos_keytab(mut self, keytab: impl Into<String>) -> Self {
            self.options.kerberos_keytab = Some(keytab.into());
            self
        }

        /// Set the Kerberos credential cache used by this client.
        pub fn with_kerberos_cache(mut self, cache: impl Into<String>) -> Self {
            self.options.kerberos_cache = Some(cache.into());
            self
        }
    };
}

pub(crate) use client_options_methods;

/// Builds a new [YarnClient] instance. By default, configs will be loaded from the default config directories with the following precedence:
/// - If `HADOOP_CONF_DIR` environment variable is defined, configs will be loaded from `${HADOOP_CONF_DIR}/{core,yarn}-site.xml`
/// - If `HADOOP_HOME` environment variable is defined, configs will be loaded from `${HADOOP_HOME}/etc/hadoop/{core,yarn}-site.xml`
/// - Otherwise no default configs are defined
///
/// The ResourceManager to connect to comes from `yarn.resourcemanager.address`, or from
/// `yarn.resourcemanager.ha.rm-ids` when `yarn.resourcemanager.ha.enabled` is true.
///
/// # Examples
///
/// Create a client to the ResourceManager in the default configs
/// ```rust,no_run
/// # use yarn_native::YarnClientBuilder;
/// # async fn example() {
/// let client = YarnClientBuilder::new().build().await.unwrap();
/// # }
/// ```
///
/// Create a client to a specific ResourceManager
/// ```rust,no_run
/// # use yarn_native::YarnClientBuilder;
/// # async fn example() {
/// let client = YarnClientBuilder::new()
///     .with_config(vec![("yarn.resourcemanager.address", "rm.example.com:8032")])
///     .build()
///     .await
///     .unwrap();
/// # }
/// ```
#[derive(Default)]
#[non_exhaustive]
pub struct YarnClientBuilder {
    options: ClientOptions,
}

impl YarnClientBuilder {
    /// Create a new [YarnClientBuilder]
    pub fn new() -> Self {
        Self::default()
    }

    client_options_methods!();

    /// Use a dedicated Tokio runtime for spawned tasks and I/O. Enable its I/O and time drivers.
    ///
    /// Pass an owned multi-thread [Runtime] or a [Handle] to a runtime you own. The builder
    /// rejects owned current-thread runtimes. For a current-thread handle, keep driving its
    /// runtime with [`Runtime::block_on`] while an RPC is pending, even if you await the RPC
    /// on another runtime.
    pub fn with_io_runtime(mut self, runtime: impl Into<IORuntime>) -> Self {
        self.options.runtime = runtime.into().into();
        self
    }

    /// Create a [YarnClient] from within a Tokio runtime. Configuration loading and hostname
    /// resolution run on the blocking pool.
    pub async fn build(self) -> Result<YarnClient> {
        if matches!(self.options.runtime, RuntimeHolder::Owned(_))
            && self.options.runtime.get_handle().runtime_flavor() == RuntimeFlavor::CurrentThread
        {
            return Err(YarnError::InvalidArgument(
                "Cannot drive an owned current-thread Tokio runtime. \
                 Pass a Handle or a multi-thread runtime instead."
                    .to_string(),
            ));
        }

        let context = self.options.build_context().await?;
        // Building resolves the ResourceManagers' host names, which can block
        tokio::task::spawn_blocking(move || YarnClient::build(context))
            .await
            .map_err(|error| {
                YarnError::OperationFailed(format!("building the client failed: {error}"))
            })?
    }
}

/// A newly reserved application ID, from [`YarnClient::create_application`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct NewApplication {
    pub application_id: ApplicationId,
    /// The most resources the cluster grants a single container.
    pub maximum_resource_capability: Resource,
}

/// Filters for [`YarnClient::get_applications`]. Empty fields match everything.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct ApplicationFilter {
    pub states: Vec<ApplicationState>,
    pub application_types: Vec<String>,
    pub queues: Vec<String>,
    pub users: Vec<String>,
    pub tags: Vec<String>,
    pub limit: Option<i64>,
}

impl From<&ApplicationFilter> for GetApplicationsRequestProto {
    fn from(value: &ApplicationFilter) -> Self {
        Self {
            application_states: value
                .states
                .iter()
                .map(|state| YarnApplicationStateProto::from(*state) as i32)
                .collect(),
            application_types: value.application_types.clone(),
            queues: value.queues.clone(),
            users: value.users.clone(),
            application_tags: value.tags.clone(),
            limit: value.limit,
            ..Default::default()
        }
    }
}

/// A client to the ResourceManager of a YARN cluster, for submitting, monitoring and managing
/// applications.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct YarnClient {
    protocol: Arc<ApplicationClientProtocol>,
    config: Arc<Configuration>,
    // Keep the runtime used by the client alive when the client owns it.
    rt_holder: RuntimeHolder,
}

impl YarnClient {
    pub(crate) fn build(context: ClientContext) -> Result<Self> {
        let proxy = YarnProxy::new(
            Arc::clone(&context.config),
            RpcProtocol::application_client_auto(),
            context.user,
            context.auth,
            context.rt_holder.get_handle(),
        )?;

        Ok(Self {
            protocol: Arc::new(ApplicationClientProtocol::new(proxy)),
            config: context.config,
            rt_holder: context.rt_holder,
        })
    }

    /// Reserves a new application ID to submit an application with.
    pub async fn create_application(&self) -> Result<NewApplication> {
        let response = self.protocol.get_new_application().await?;
        let application_id = response.application_id.ok_or_else(|| {
            YarnError::InternalError("getNewApplication returned no application ID".to_string())
        })?;
        Ok(NewApplication {
            application_id: application_id.into(),
            maximum_resource_capability: response.maximum_capability.unwrap_or_default().into(),
        })
    }

    /// Submits an application, then waits until the ResourceManager has accepted it, like
    /// Hadoop's `YarnClient.submitApplication`.
    ///
    /// Waiting polls every `yarn.client.application-client-protocol.poll-interval-ms` and gives
    /// up after `yarn.client.application-client-protocol.poll-timeout-ms`, which defaults to
    /// waiting forever.
    pub async fn submit_application(
        &self,
        context: ApplicationSubmissionContext,
    ) -> Result<ApplicationId> {
        let application_id = context.application_id;
        let context = ApplicationSubmissionContextProto::from(context);
        self.protocol.submit_application(context.clone()).await?;

        let start = Instant::now();
        let mut resubmit = false;
        loop {
            let report = self
                .protocol
                .get_application_report(application_id.into())
                .await
                .and_then(|response| {
                    response.application_report.ok_or_else(|| {
                        YarnError::InternalError(format!(
                            "getApplicationReport returned no report for {application_id}"
                        ))
                    })
                });
            match report {
                Ok(report) => match submission_progress(
                    report.yarn_application_state,
                    report.diagnostics.as_deref(),
                ) {
                    SubmissionProgress::Waiting => (),
                    SubmissionProgress::Submitted => return Ok(application_id),
                    SubmissionProgress::Failed(reason) => {
                        return Err(YarnError::OperationFailed(format!(
                            "Failed to submit {application_id} to YARN: {reason}"
                        )));
                    }
                    SubmissionProgress::NoState => {
                        return Err(YarnError::OperationFailed(format!(
                            "The ResourceManager reported no state for {application_id}"
                        )));
                    }
                },
                // A ResourceManager failover can lose an application that was not saved yet
                Err(YarnError::ApplicationNotFound(_)) => resubmit = true,
                Err(error) => return Err(error),
            }

            // Wait a poll interval before resubmitting, so a slow state store isn't flooded
            self.wait_for_poll(start, || {
                format!("Timed out waiting for {application_id} to be submitted")
            })
            .await?;
            if resubmit {
                log::info!("Re-submitting {application_id} after the ResourceManager lost it");
                self.protocol.submit_application(context.clone()).await?;
                resubmit = false;
            }
        }
    }

    async fn wait_for_poll(&self, start: Instant, message: impl FnOnce() -> String) -> Result<()> {
        if let Some(timeout) = self.config.poll_timeout()
            && start.elapsed() >= timeout
        {
            return Err(YarnError::OperationFailed(message()));
        }
        self.rt_holder.sleep(self.config.poll_interval()).await;
        Ok(())
    }

    pub async fn get_application_report(
        &self,
        application_id: ApplicationId,
    ) -> Result<ApplicationReport> {
        self.protocol
            .get_application_report(application_id.into())
            .await?
            .application_report
            .map(Into::into)
            .ok_or_else(|| {
                YarnError::InternalError(format!(
                    "getApplicationReport returned no report for {application_id}"
                ))
            })
    }

    pub async fn get_applications(
        &self,
        filter: &ApplicationFilter,
    ) -> Result<Vec<ApplicationReport>> {
        Ok(self
            .protocol
            .get_applications(filter.into())
            .await?
            .applications
            .into_iter()
            .map(Into::into)
            .collect())
    }

    /// Kills an application and waits until the ResourceManager reports the kill complete,
    /// like Hadoop's `YarnClient.killApplication`.
    pub async fn kill_application(
        &self,
        application_id: ApplicationId,
        diagnostics: Option<&str>,
    ) -> Result<()> {
        let start = Instant::now();
        loop {
            let response = self
                .protocol
                .force_kill_application(application_id.into(), diagnostics.map(str::to_string))
                .await?;
            if response.is_kill_completed() {
                return Ok(());
            }
            self.wait_for_poll(start, || {
                format!("Timed out waiting for {application_id} to be killed")
            })
            .await?;
        }
    }

    pub async fn get_application_attempts(
        &self,
        application_id: ApplicationId,
    ) -> Result<Vec<ApplicationAttemptReport>> {
        Ok(self
            .protocol
            .get_application_attempts(application_id.into())
            .await?
            .application_attempts
            .into_iter()
            .map(Into::into)
            .collect())
    }

    pub async fn get_application_attempt_report(
        &self,
        attempt_id: ApplicationAttemptId,
    ) -> Result<ApplicationAttemptReport> {
        self.protocol
            .get_application_attempt_report(attempt_id.into())
            .await?
            .application_attempt_report
            .map(Into::into)
            .ok_or_else(|| {
                YarnError::InternalError(format!(
                    "getApplicationAttemptReport returned no report for {attempt_id}"
                ))
            })
    }

    /// Fails an application attempt, so the ResourceManager starts another one if the
    /// application has attempts left.
    pub async fn fail_application_attempt(&self, attempt_id: ApplicationAttemptId) -> Result<()> {
        self.protocol
            .fail_application_attempt(attempt_id.into())
            .await?;
        Ok(())
    }

    pub async fn get_containers(
        &self,
        attempt_id: ApplicationAttemptId,
    ) -> Result<Vec<ContainerReport>> {
        Ok(self
            .protocol
            .get_containers(attempt_id.into())
            .await?
            .containers
            .into_iter()
            .map(Into::into)
            .collect())
    }

    pub async fn get_container_report(&self, container_id: ContainerId) -> Result<ContainerReport> {
        self.protocol
            .get_container_report(container_id.into())
            .await?
            .container_report
            .map(Into::into)
            .ok_or_else(|| {
                YarnError::InternalError(format!(
                    "getContainerReport returned no report for {container_id}"
                ))
            })
    }

    pub async fn signal_container(
        &self,
        container_id: ContainerId,
        command: SignalContainerCommand,
    ) -> Result<()> {
        self.protocol
            .signal_to_container(
                container_id.into(),
                SignalContainerCommandProto::from(command),
            )
            .await?;
        Ok(())
    }

    pub async fn move_application_across_queues(
        &self,
        application_id: ApplicationId,
        queue: &str,
    ) -> Result<()> {
        self.protocol
            .move_application_across_queues(application_id.into(), queue.to_string())
            .await?;
        Ok(())
    }

    /// Changes an application's priority, returning the priority the ResourceManager applied,
    /// which may be capped by the queue's maximum.
    pub async fn update_application_priority(
        &self,
        application_id: ApplicationId,
        priority: i32,
    ) -> Result<i32> {
        Ok(self
            .protocol
            .update_application_priority(application_id.into(), priority)
            .await?
            .application_priority
            .map(|priority| priority.priority())
            .unwrap_or(priority))
    }

    pub async fn get_cluster_metrics(&self) -> Result<ClusterMetrics> {
        Ok(self
            .protocol
            .get_cluster_metrics()
            .await?
            .cluster_metrics
            .unwrap_or_default()
            .into())
    }

    /// Reports on the cluster's NodeManagers in the given states, or in every state when
    /// `states` is empty.
    pub async fn get_nodes(&self, states: &[NodeState]) -> Result<Vec<NodeReport>> {
        Ok(self
            .protocol
            .get_cluster_nodes(
                states
                    .iter()
                    .map(|state| NodeStateProto::from(*state))
                    .collect(),
            )
            .await?
            .node_reports
            .into_iter()
            .map(Into::into)
            .collect())
    }

    /// Information about a queue and, recursively, its child queues.
    pub async fn get_queue_info(&self, queue: &str) -> Result<QueueInfo> {
        self.protocol
            .get_queue_info(queue.to_string(), false, true, true)
            .await?
            .queue_info
            .map(Into::into)
            .ok_or_else(|| YarnError::InvalidArgument(format!("Unknown queue {queue}")))
    }

    /// Gets a ResourceManager delegation token that `renewer` may renew. The token's service
    /// is set to this client's ResourceManager addresses, so other clients find it in a
    /// token file.
    pub async fn get_delegation_token(&self, renewer: &str) -> Result<Token> {
        let token = self
            .protocol
            .get_delegation_token(renewer.to_string())
            .await?
            .token
            .ok_or_else(|| {
                YarnError::InternalError("getDelegationToken returned no token".to_string())
            })?;
        let mut token = Token::from(token);
        token.set_service(self.protocol.token_service());
        Ok(token)
    }

    /// Extend the lifetime of a ResourceManager delegation token, returning its new expiry
    /// time in milliseconds since the epoch. Only the token's renewer may renew it, and never
    /// beyond its maximum lifetime.
    pub async fn renew_delegation_token(&self, token: &Token) -> Result<u64> {
        self.check_rm_token(token)?;
        Ok(self
            .protocol
            .renew_delegation_token(token_proto(token))
            .await?
            .new_expiry_time)
    }

    /// Cancel a ResourceManager delegation token so it can no longer be used.
    pub async fn cancel_delegation_token(&self, token: &Token) -> Result<()> {
        self.check_rm_token(token)?;
        self.protocol
            .cancel_delegation_token(token_proto(token))
            .await?;
        Ok(())
    }

    /// Only a ResourceManager delegation token issued by this cluster's ResourceManagers is sent
    /// to them. Any other token's password would be disclosed to the wrong server.
    fn check_rm_token(&self, token: &Token) -> Result<()> {
        if token.kind() != crate::proxy::RM_DELEGATION_TOKEN_KIND {
            return Err(YarnError::InvalidArgument(format!(
                "expected a {} token, got a {} token",
                crate::proxy::RM_DELEGATION_TOKEN_KIND,
                token.kind()
            )));
        }
        if !self.protocol.token_is_for_servers(token) {
            return Err(YarnError::InvalidArgument(format!(
                "the token is for {}, which is not a ResourceManager of this cluster",
                token.service()
            )));
        }
        Ok(())
    }
}

/// Where a submitted application is, judged from the raw state the ResourceManager reports.
#[derive(Debug, PartialEq, Eq)]
enum SubmissionProgress {
    Waiting,
    Submitted,
    Failed(String),
    NoState,
}

/// Like Hadoop's `YarnClientImpl`, submission waits only while the application is new or being
/// saved. A state this client doesn't know is not one of those, so it ends the wait instead of
/// being read as `NEW` and waiting forever.
fn submission_progress(state: Option<i32>, diagnostics: Option<&str>) -> SubmissionProgress {
    let Some(state) = state else {
        return SubmissionProgress::NoState;
    };
    match YarnApplicationStateProto::try_from(state) {
        Ok(
            YarnApplicationStateProto::New
            | YarnApplicationStateProto::NewSaving
            | YarnApplicationStateProto::Submitted,
        ) => SubmissionProgress::Waiting,
        Ok(YarnApplicationStateProto::Failed | YarnApplicationStateProto::Killed) => {
            SubmissionProgress::Failed(diagnostics.unwrap_or_default().to_owned())
        }
        Ok(_) => SubmissionProgress::Submitted,
        Err(_) => {
            log::warn!("Treating unrecognized application state {state} as submitted");
            SubmissionProgress::Submitted
        }
    }
}

fn token_proto(token: &Token) -> crate::proto::common::TokenProto {
    crate::proto::common::TokenProto {
        identifier: token.identifier().to_vec(),
        password: token.password().to_vec(),
        kind: token.kind().to_owned(),
        service: token.service().to_owned(),
    }
}

#[cfg(test)]
mod test {
    use super::*;

    fn client_builder(conf_dir: &tempfile::TempDir) -> YarnClientBuilder {
        YarnClientBuilder::new().with_config_dir(conf_dir.path().to_string_lossy())
    }

    fn current_thread_runtime() -> Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    #[test]
    fn reject_owned_current_thread_runtime() {
        let conf_dir = tempfile::tempdir().unwrap();
        let runtime = current_thread_runtime();
        let task = runtime.spawn(std::future::pending::<()>());
        let builder = client_builder(&conf_dir).with_io_runtime(runtime);
        let error = Runtime::new()
            .unwrap()
            .block_on(builder.build())
            .unwrap_err();
        assert!(matches!(
            error,
            YarnError::InvalidArgument(message) if message.contains("current-thread")
        ));
        assert!(task.is_finished());
    }

    #[test]
    fn borrowed_current_thread_runtime() {
        let conf_dir = tempfile::tempdir().unwrap();
        let runtime = current_thread_runtime();
        let builder = client_builder(&conf_dir).with_io_runtime(runtime.handle().clone());
        let client = Runtime::new().unwrap().block_on(builder.build()).unwrap();
        assert_eq!(client.rt_holder.get_handle().id(), runtime.handle().id());
        drop(client);
        assert_eq!(runtime.block_on(runtime.spawn(async { 42 })).unwrap(), 42);
    }

    #[test]
    fn dropping_client_with_owned_runtime_inside_tokio() {
        let owned_runtime = Runtime::new().unwrap();
        let conf_dir = tempfile::tempdir().unwrap();
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let default = client_builder(&conf_dir).build().await.unwrap();
                let owned = client_builder(&conf_dir)
                    .with_io_runtime(owned_runtime)
                    .build()
                    .await
                    .unwrap();
                drop((default, owned));
            });
    }

    #[test]
    fn dropping_client_leaves_borrowed_runtime_running() {
        let conf_dir = tempfile::tempdir().unwrap();
        let runtime = Runtime::new().unwrap();
        runtime.block_on(async {
            let client = client_builder(&conf_dir)
                .with_io_runtime(runtime.handle().clone())
                .build()
                .await
                .unwrap();
            drop(client);
            assert_eq!(runtime.spawn(async { 42 }).await.unwrap(), 42);
        });
    }

    #[test]
    fn failed_build_shuts_down_owned_runtime_inside_tokio() {
        let conf_dir = tempfile::tempdir().unwrap();
        let builder = client_builder(&conf_dir)
            .with_io_runtime(Runtime::new().unwrap())
            .with_kerberos_keytab("unused.keytab");
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                assert!(matches!(
                    builder.build().await,
                    Err(YarnError::InvalidArgument(_))
                ));
            });
    }

    #[test]
    fn test_builder_reads_rm_addresses() {
        let conf_dir = tempfile::tempdir().unwrap();
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let client = client_builder(&conf_dir)
                    .with_config([
                        ("yarn.resourcemanager.address", "127.0.0.1:18032"),
                        ("hadoop.security.token.service.use_ip", "false"),
                    ])
                    .build()
                    .await
                    .unwrap();
                assert_eq!(client.protocol.token_service(), "127.0.0.1:18032");

                let invalid = client_builder(&conf_dir)
                    .with_config([("yarn.resourcemanager.ha.enabled", "true")])
                    .build()
                    .await;
                assert!(matches!(invalid, Err(YarnError::InvalidArgument(_))));
            });
    }

    #[test]
    fn test_application_filter_to_proto() {
        let filter = ApplicationFilter {
            states: vec![ApplicationState::Running, ApplicationState::Accepted],
            queues: vec!["default".to_string()],
            limit: Some(10),
            ..Default::default()
        };
        let proto = GetApplicationsRequestProto::from(&filter);
        assert_eq!(
            proto.application_states,
            vec![
                YarnApplicationStateProto::Running as i32,
                YarnApplicationStateProto::Accepted as i32
            ]
        );
        assert_eq!(proto.queues, vec!["default"]);
        assert_eq!(proto.limit, Some(10));
    }

    #[test]
    fn delegation_token_operations_reject_foreign_tokens() {
        let conf_dir = tempfile::tempdir().unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let client = runtime
            .block_on(
                client_builder(&conf_dir)
                    .with_config([("yarn.resourcemanager.address", "127.0.0.1:18032")])
                    .build(),
            )
            .unwrap();

        // An HDFS token is never sent to the ResourceManager
        let hdfs_token = Token::new(
            Vec::new(),
            b"secret".to_vec(),
            "HDFS_DELEGATION_TOKEN",
            "127.0.0.1:18032",
        );
        let error = runtime
            .block_on(client.renew_delegation_token(&hdfs_token))
            .unwrap_err();
        assert!(matches!(error, YarnError::InvalidArgument(_)), "{error:?}");

        // Nor is a ResourceManager token of another cluster
        let other_cluster = Token::new(
            Vec::new(),
            b"secret".to_vec(),
            crate::proxy::RM_DELEGATION_TOKEN_KIND,
            "10.9.9.9:8032",
        );
        let error = runtime
            .block_on(client.cancel_delegation_token(&other_cluster))
            .unwrap_err();
        assert!(matches!(error, YarnError::InvalidArgument(_)), "{error:?}");
    }

    #[test]
    fn submission_waits_only_in_known_waiting_states() {
        let state = |state: YarnApplicationStateProto| Some(state as i32);

        assert_eq!(
            submission_progress(state(YarnApplicationStateProto::NewSaving), None),
            SubmissionProgress::Waiting
        );
        assert_eq!(
            submission_progress(state(YarnApplicationStateProto::Accepted), None),
            SubmissionProgress::Submitted
        );
        assert_eq!(
            submission_progress(state(YarnApplicationStateProto::Killed), Some("killed")),
            SubmissionProgress::Failed("killed".to_owned())
        );
        // A state from a newer ResourceManager ends the wait instead of reading as NEW
        assert_eq!(
            submission_progress(Some(1_000), None),
            SubmissionProgress::Submitted
        );
        assert_eq!(submission_progress(None, None), SubmissionProgress::NoState);
    }
}
