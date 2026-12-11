use std::collections::HashMap;

use pyo3::prelude::*;
use yarn_native::ApplicationFilter;
use yarn_native::sync::{YarnClient as SyncClient, YarnClientBuilder};

mod error;
mod options;
mod records;

use crate::options::SubmissionContext;
use crate::records::{
    ApplicationAttemptReport, ApplicationAttemptState, ApplicationReport, ApplicationState,
    ClusterMetrics, ContainerReport, ContainerState, FinalApplicationStatus, NewApplication,
    NodeReport, NodeState, QueueInfo, QueueState, Resource, SignalContainerCommand, Token,
    convert_reports,
};

/// Synchronous client for an Apache Hadoop YARN ResourceManager.
///
/// Args:
///     config: Hadoop settings that override values loaded from XML configuration.
///     config_dir: Directory containing Hadoop XML config files. Defaults to the
///         directory selected by Hadoop's environment variables.
///     user: Effective Hadoop user.
///     kerberos_principal: Principal used to authenticate the client.
///     kerberos_keytab: Keytab file used for Kerberos authentication.
///     kerberos_cache: Kerberos credential cache used for authentication.
///
/// Raises:
///     ValueError: The configuration or credential options are invalid.
///     OSError: An I/O error occurred while building the client.
///     YarnError: The client could not be initialized.
#[pyclass(frozen, module = "yarn_native._internal")]
struct YarnClient {
    inner: SyncClient,
}

impl YarnClient {
    fn run<T: Send>(
        &self,
        py: Python<'_>,
        request: impl FnOnce(&SyncClient) -> yarn_native::Result<T> + Send,
    ) -> PyResult<T> {
        py.detach(|| request(&self.inner)).map_err(error::to_python)
    }
}

#[pymethods]
impl YarnClient {
    #[new]
    #[pyo3(signature = (config=None, config_dir=None, *, user=None, kerberos_principal=None, kerberos_keytab=None, kerberos_cache=None))]
    fn new(
        py: Python<'_>,
        config: Option<HashMap<String, String>>,
        config_dir: Option<&str>,
        user: Option<&str>,
        kerberos_principal: Option<&str>,
        kerberos_keytab: Option<&str>,
        kerberos_cache: Option<&str>,
    ) -> PyResult<Self> {
        let _ = env_logger::try_init();
        let mut builder = YarnClientBuilder::new();
        if let Some(config) = config {
            builder = builder.with_config(config);
        }
        if let Some(dir) = config_dir {
            builder = builder.with_config_dir(dir);
        }
        if let Some(user) = user {
            builder = builder.with_user(user);
        }
        if let Some(principal) = kerberos_principal {
            builder = builder.with_kerberos_principal(principal);
        }
        if let Some(keytab) = kerberos_keytab {
            builder = builder.with_kerberos_keytab(keytab);
        }
        if let Some(cache) = kerberos_cache {
            builder = builder.with_kerberos_cache(cache);
        }

        let inner = py.detach(|| builder.build()).map_err(error::to_python)?;
        Ok(Self { inner })
    }

    /// Reserve an application ID.
    ///
    /// Returns:
    ///     The reserved ID and maximum container resource capability.
    fn create_application(&self, py: Python<'_>) -> PyResult<NewApplication> {
        self.run(py, |client| client.create_application())
            .map(Into::into)
    }

    /// Submit an application and wait for the ResourceManager to accept it.
    ///
    /// Args:
    ///     context: Application and ApplicationMaster settings.
    ///
    /// Returns:
    ///     The submitted application's ID.
    ///
    /// Raises:
    ///     ValueError: The application ID is malformed.
    ///     OperationFailed: Submission failed or the configured poll timeout expired.
    fn submit_application(&self, py: Python<'_>, context: SubmissionContext) -> PyResult<String> {
        self.run(py, |client| client.submit_application(context.try_into()?))
            .map(|id| id.to_string())
    }

    /// Get an application's report.
    ///
    /// Args:
    ///     application_id: Hadoop application ID.
    ///
    /// Returns:
    ///     The application's current report.
    ///
    /// Raises:
    ///     ValueError: The application ID is malformed.
    ///     ApplicationNotFound: The ResourceManager has no report for this ID.
    fn get_application_report(
        &self,
        py: Python<'_>,
        application_id: &str,
    ) -> PyResult<ApplicationReport> {
        self.run(py, |client| {
            client.get_application_report(application_id.parse()?)
        })
        .map(Into::into)
    }

    /// List applications visible to the client. Omitted or empty filters match all values.
    ///
    /// Args:
    ///     states: Application states to match.
    ///     application_types: Application types to match.
    ///     queues: Scheduler queues to match.
    ///     users: Application owners to match.
    ///     tags: Application tags to match.
    ///     limit: Maximum number of applications to return.
    ///
    /// Returns:
    ///     Reports for the matching applications.
    #[pyo3(signature = (*, states=None, application_types=None, queues=None, users=None, tags=None, limit=None))]
    fn get_applications(
        slf: &Bound<'_, Self>,
        states: Option<Vec<ApplicationState>>,
        application_types: Option<Vec<String>>,
        queues: Option<Vec<String>>,
        users: Option<Vec<String>>,
        tags: Option<Vec<String>>,
        limit: Option<i64>,
    ) -> PyResult<Vec<ApplicationReport>> {
        let mut filter = ApplicationFilter::default();
        filter.states = states
            .unwrap_or_default()
            .into_iter()
            .map(|state| state.0)
            .collect();
        filter.application_types = application_types.unwrap_or_default();
        filter.queues = queues.unwrap_or_default();
        filter.users = users.unwrap_or_default();
        filter.tags = tags.unwrap_or_default();
        filter.limit = limit;
        slf.get()
            .run(slf.py(), |client| client.get_applications(&filter))
            .map(convert_reports)
    }

    /// Kill an application and wait for the ResourceManager to confirm the kill.
    ///
    /// Args:
    ///     application_id: Hadoop application ID.
    ///     diagnostics: Optional reason to include in the application's diagnostics.
    ///
    /// Raises:
    ///     ValueError: The application ID is malformed.
    ///     OperationFailed: The configured poll timeout expired.
    #[pyo3(signature = (application_id, diagnostics=None))]
    fn kill_application(
        &self,
        py: Python<'_>,
        application_id: &str,
        diagnostics: Option<&str>,
    ) -> PyResult<()> {
        self.run(py, |client| {
            client.kill_application(application_id.parse()?, diagnostics)
        })
    }

    /// List an application's attempts.
    ///
    /// Args:
    ///     application_id: Hadoop application ID.
    ///
    /// Returns:
    ///     Reports for the application's attempts.
    fn get_application_attempts(
        &self,
        py: Python<'_>,
        application_id: &str,
    ) -> PyResult<Vec<ApplicationAttemptReport>> {
        self.run(py, |client| {
            client.get_application_attempts(application_id.parse()?)
        })
        .map(convert_reports)
    }

    /// Get a specific application attempt's report.
    ///
    /// Args:
    ///     attempt_id: Hadoop application attempt ID.
    ///
    /// Returns:
    ///     The attempt's current report.
    fn get_application_attempt_report(
        &self,
        py: Python<'_>,
        attempt_id: &str,
    ) -> PyResult<ApplicationAttemptReport> {
        self.run(py, |client| {
            client.get_application_attempt_report(attempt_id.parse()?)
        })
        .map(Into::into)
    }

    /// Fail an attempt so YARN can retry the application if attempts remain.
    ///
    /// Args:
    ///     attempt_id: Hadoop application attempt ID.
    fn fail_application_attempt(&self, py: Python<'_>, attempt_id: &str) -> PyResult<()> {
        self.run(py, |client| {
            client.fail_application_attempt(attempt_id.parse()?)
        })
    }

    /// List containers associated with an application attempt.
    ///
    /// Args:
    ///     attempt_id: Hadoop application attempt ID.
    ///
    /// Returns:
    ///     Reports for the attempt's containers.
    fn get_containers(&self, py: Python<'_>, attempt_id: &str) -> PyResult<Vec<ContainerReport>> {
        self.run(py, |client| client.get_containers(attempt_id.parse()?))
            .map(convert_reports)
    }

    /// Get a specific container's report.
    ///
    /// Args:
    ///     container_id: Hadoop container ID.
    ///
    /// Returns:
    ///     The container's current report.
    fn get_container_report(
        &self,
        py: Python<'_>,
        container_id: &str,
    ) -> PyResult<ContainerReport> {
        self.run(py, |client| {
            client.get_container_report(container_id.parse()?)
        })
        .map(Into::into)
    }

    /// Ask YARN to send a signal to a container.
    ///
    /// Args:
    ///     container_id: Hadoop container ID.
    ///     command: Signal to send to the container.
    fn signal_container(
        &self,
        py: Python<'_>,
        container_id: &str,
        command: SignalContainerCommand,
    ) -> PyResult<()> {
        self.run(py, |client| {
            client.signal_container(container_id.parse()?, command.0)
        })
    }

    /// Move an application to another scheduler queue.
    ///
    /// Args:
    ///     application_id: Hadoop application ID.
    ///     queue: Destination queue.
    fn move_application_across_queues(
        &self,
        py: Python<'_>,
        application_id: &str,
        queue: &str,
    ) -> PyResult<()> {
        self.run(py, |client| {
            client.move_application_across_queues(application_id.parse()?, queue)
        })
    }

    /// Change an application's priority.
    ///
    /// Args:
    ///     application_id: Hadoop application ID.
    ///     priority: Requested priority.
    ///
    /// Returns:
    ///     The priority applied by the ResourceManager.
    fn update_application_priority(
        &self,
        py: Python<'_>,
        application_id: &str,
        priority: i32,
    ) -> PyResult<i32> {
        self.run(py, |client| {
            client.update_application_priority(application_id.parse()?, priority)
        })
    }

    /// Get NodeManager counts from the ResourceManager.
    ///
    /// Returns:
    ///     Current cluster metrics.
    fn get_cluster_metrics(&self, py: Python<'_>) -> PyResult<ClusterMetrics> {
        self.run(py, |client| client.get_cluster_metrics())
            .map(Into::into)
    }

    /// List NodeManagers.
    ///
    /// Args:
    ///     states: Node states to match. An empty list or None matches all states.
    ///
    /// Returns:
    ///     Reports for the matching NodeManagers.
    #[pyo3(signature = (states=None))]
    fn get_nodes(
        &self,
        py: Python<'_>,
        states: Option<Vec<NodeState>>,
    ) -> PyResult<Vec<NodeReport>> {
        let states: Vec<_> = states
            .unwrap_or_default()
            .into_iter()
            .map(|state| state.0)
            .collect();
        self.run(py, |client| client.get_nodes(&states))
            .map(convert_reports)
    }

    /// Get scheduler queue information recursively.
    ///
    /// Args:
    ///     queue: Queue name or path.
    ///
    /// Returns:
    ///     The queue's details, including any child queues.
    ///
    /// Raises:
    ///     ValueError: The queue is unknown.
    fn get_queue_info(&self, py: Python<'_>, queue: &str) -> PyResult<QueueInfo> {
        self.run(py, |client| client.get_queue_info(queue))
            .map(Into::into)
    }

    /// Obtain a ResourceManager delegation token.
    ///
    /// Args:
    ///     renewer: Hadoop user allowed to renew the token.
    ///
    /// Returns:
    ///     A delegation token for this ResourceManager service.
    fn get_delegation_token(&self, py: Python<'_>, renewer: &str) -> PyResult<Token> {
        self.run(py, |client| client.get_delegation_token(renewer))
            .map(Into::into)
    }

    /// Extend a ResourceManager delegation token's lifetime.
    ///
    /// Args:
    ///     token: A token issued by this ResourceManager service.
    ///
    /// Returns:
    ///     The new expiry time in milliseconds since the Unix epoch.
    ///
    /// Raises:
    ///     ValueError: The token is for a different service or is the wrong kind.
    fn renew_delegation_token(&self, py: Python<'_>, token: &Token) -> PyResult<u64> {
        self.run(py, |client| client.renew_delegation_token(&token.0))
    }

    /// Cancel a ResourceManager delegation token.
    ///
    /// Args:
    ///     token: A token issued by this ResourceManager service.
    ///
    /// Raises:
    ///     ValueError: The token is for a different service or is the wrong kind.
    fn cancel_delegation_token(&self, py: Python<'_>, token: &Token) -> PyResult<()> {
        self.run(py, |client| client.cancel_delegation_token(&token.0))
    }
}

#[pymodule]
fn _internal(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<YarnClient>()?;
    module.add_class::<ApplicationAttemptReport>()?;
    module.add_class::<ApplicationAttemptState>()?;
    module.add_class::<ApplicationReport>()?;
    module.add_class::<ApplicationState>()?;
    module.add_class::<ClusterMetrics>()?;
    module.add_class::<ContainerReport>()?;
    module.add_class::<ContainerState>()?;
    module.add_class::<FinalApplicationStatus>()?;
    module.add_class::<NewApplication>()?;
    module.add_class::<NodeReport>()?;
    module.add_class::<NodeState>()?;
    module.add_class::<QueueInfo>()?;
    module.add_class::<QueueState>()?;
    module.add_class::<Resource>()?;
    module.add_class::<SignalContainerCommand>()?;
    module.add_class::<Token>()?;

    module.add("YarnError", module.py().get_type::<error::YarnError>())?;
    module.add(
        "ApplicationNotFound",
        module.py().get_type::<error::ApplicationNotFound>(),
    )?;
    module.add(
        "ApplicationMasterNotRegistered",
        module
            .py()
            .get_type::<error::ApplicationMasterNotRegistered>(),
    )?;
    module.add(
        "OperationFailed",
        module.py().get_type::<error::OperationFailed>(),
    )?;
    module.add("RPCError", module.py().get_type::<error::RPCError>())?;
    module.add(
        "FatalRPCError",
        module.py().get_type::<error::FatalRPCError>(),
    )?;
    Ok(())
}
