use pyo3::prelude::*;
use pyo3::types::PyBytes;
use yarn_native::{NewApplication as RustNewApplication, Token as RustToken, records as yarn};

macro_rules! yarn_enum {
    ($(#[$doc:meta])* $name:ident { $($constant:ident => $variant:ident),+ $(,)? }) => {
        $(#[$doc])*
        #[pyclass(eq, hash, frozen, from_py_object, module = "yarn_native._internal")]
        #[derive(Clone, Copy, PartialEq, Eq, Hash)]
        pub(crate) struct $name(pub(crate) yarn::$name);

        impl From<yarn::$name> for $name {
            fn from(value: yarn::$name) -> Self {
                Self(value)
            }
        }

        #[pymethods]
        impl $name {
            $(
                #[classattr]
                const $constant: Self = Self(yarn::$name::$variant);
            )+

            fn __repr__(&self) -> &'static str {
                match self.0 {
                    $(yarn::$name::$variant => concat!(stringify!($name), ".", stringify!($constant)),)+
                    _ => concat!(stringify!($name), ".UNKNOWN"),
                }
            }
        }
    };
}

yarn_enum! {
    /// Lifecycle state of a YARN application.
    ApplicationState {
        NEW => New,
        NEW_SAVING => NewSaving,
        SUBMITTED => Submitted,
        ACCEPTED => Accepted,
        RUNNING => Running,
        FINISHED => Finished,
        FAILED => Failed,
        KILLED => Killed,
    }
}

yarn_enum! {
    /// Outcome reported when the ApplicationMaster unregisters.
    FinalApplicationStatus {
        UNDEFINED => Undefined,
        SUCCEEDED => Succeeded,
        FAILED => Failed,
        KILLED => Killed,
        ENDED => Ended,
    }
}

yarn_enum! {
    /// Lifecycle state of an application attempt.
    ApplicationAttemptState {
        NEW => New,
        SUBMITTED => Submitted,
        SCHEDULED => Scheduled,
        ALLOCATED_SAVING => AllocatedSaving,
        ALLOCATED => Allocated,
        LAUNCHED => Launched,
        FAILED => Failed,
        RUNNING => Running,
        FINISHING => Finishing,
        FINISHED => Finished,
        KILLED => Killed,
    }
}

yarn_enum! {
    /// Lifecycle state of a YARN container.
    ContainerState { NEW => New, RUNNING => Running, COMPLETE => Complete }
}

yarn_enum! {
    /// State of a NodeManager.
    NodeState {
        NEW => New,
        RUNNING => Running,
        UNHEALTHY => Unhealthy,
        DECOMMISSIONED => Decommissioned,
        LOST => Lost,
        REBOOTED => Rebooted,
        DECOMMISSIONING => Decommissioning,
        SHUTDOWN => Shutdown,
    }
}

yarn_enum! {
    /// State of a scheduler queue.
    QueueState { STOPPED => Stopped, RUNNING => Running, DRAINING => Draining }
}

yarn_enum! {
    /// Commands a ResourceManager can relay to a container.
    SignalContainerCommand {
        OUTPUT_THREAD_DUMP => OutputThreadDump,
        GRACEFUL_SHUTDOWN => GracefulShutdown,
        FORCEFUL_SHUTDOWN => ForcefulShutdown,
    }
}

/// Memory and CPU capacity for a YARN container or node.
#[pyclass(
    get_all,
    eq,
    hash,
    frozen,
    from_py_object,
    module = "yarn_native._internal"
)]
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct Resource {
    pub(crate) memory_mb: i64,
    pub(crate) vcores: i32,
}

#[pymethods]
impl Resource {
    /// Create a resource requirement.
    ///
    /// Args:
    ///     memory_mb: Memory in megabytes.
    ///     vcores: Number of virtual CPU cores.
    #[new]
    fn new(memory_mb: i64, vcores: i32) -> Self {
        Self { memory_mb, vcores }
    }
}

impl From<yarn::Resource> for Resource {
    fn from(resource: yarn::Resource) -> Self {
        Self::new(resource.memory_mb, resource.vcores)
    }
}

/// YARN security token.
#[pyclass(frozen, module = "yarn_native._internal")]
#[derive(Clone)]
pub(crate) struct Token(pub(crate) RustToken);

impl From<RustToken> for Token {
    fn from(token: RustToken) -> Self {
        Self(token)
    }
}

#[pymethods]
impl Token {
    /// Reconstruct a token from its Hadoop fields.
    ///
    /// Args:
    ///     identifier: Serialized token identifier.
    ///     password: Token password.
    ///     kind: Hadoop token kind.
    ///     service: Service the token authenticates to.
    #[new]
    fn new(identifier: &[u8], password: &[u8], kind: &str, service: &str) -> Self {
        Self(RustToken::new(
            identifier.to_vec(),
            password.to_vec(),
            kind,
            service,
        ))
    }

    /// Token identifier as bytes.
    #[getter]
    fn identifier<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, self.0.identifier())
    }

    /// Token password as bytes.
    #[getter]
    fn password<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, self.0.password())
    }

    /// Hadoop token kind.
    #[getter]
    fn kind(&self) -> &str {
        self.0.kind()
    }

    /// Service this token authenticates to.
    #[getter]
    fn service(&self) -> &str {
        self.0.service()
    }
}

macro_rules! report {
    ($(#[$doc:meta])* $name:ident from $rust:ty { $($field:ident: $type:ty $(=> $convert:expr)?),+ $(,)? }) => {
        $(#[$doc])*
        #[pyclass(get_all, frozen, module = "yarn_native._internal")]
        #[derive(Clone)]
        pub(crate) struct $name {
            $($field: $type,)+
        }

        impl From<$rust> for $name {
            fn from(value: $rust) -> Self {
                Self {
                    $($field: report!(@convert value.$field $(, $convert)?),)+
                }
            }
        }
    };
    (@convert $value:expr, $convert:expr) => { $convert($value) };
    (@convert $value:expr) => { $value };
}

fn optional_id<T: ToString>(id: Option<T>) -> Option<String> {
    id.map(|id| id.to_string())
}

pub(crate) fn convert_reports<T, U: From<T>>(reports: Vec<T>) -> Vec<U> {
    reports.into_iter().map(U::from).collect()
}

report! {
    /// Application ID reserved by the ResourceManager and its container resource limit.
    NewApplication from RustNewApplication {
        application_id: String => |id| ToString::to_string(&id),
        maximum_resource_capability: Resource => Into::into,
    }
}

report! {
    /// Status and metadata for a YARN application.
    ApplicationReport from yarn::ApplicationReport {
        application_id: String => |id| ToString::to_string(&id),
        current_attempt_id: Option<String> => optional_id,
        user: String,
        queue: String,
        name: String,
        host: String,
        rpc_port: i32,
        state: ApplicationState => Into::into,
        final_status: FinalApplicationStatus => Into::into,
        diagnostics: String,
        tracking_url: String,
        original_tracking_url: String,
        progress: f32,
        application_type: String,
        tags: Vec<String>,
        priority: i32,
        unmanaged: bool,
        submit_time: i64,
        launch_time: i64,
        start_time: i64,
        finish_time: i64,
        am_rm_token: Option<Token> => |token: Option<_>| token.map(Token::from),
    }
}

report! {
    /// Status and metadata for one application attempt.
    ApplicationAttemptReport from yarn::ApplicationAttemptReport {
        attempt_id: String => |id| ToString::to_string(&id),
        state: ApplicationAttemptState => Into::into,
        am_container_id: Option<String> => optional_id,
        host: String,
        rpc_port: i32,
        tracking_url: String,
        diagnostics: String,
        start_time: i64,
        finish_time: i64,
    }
}

report! {
    /// Status, allocated resources, and log URL for a container.
    ContainerReport from yarn::ContainerReport {
        container_id: String => |id| ToString::to_string(&id),
        node_id: String => |id| ToString::to_string(&id),
        resource: Resource => Into::into,
        priority: i32,
        state: ContainerState => Into::into,
        exit_status: i32,
        diagnostics: String,
        log_url: String,
        creation_time: i64,
        finish_time: i64,
    }
}

report! {
    /// Status, capacity, and health of a NodeManager.
    NodeReport from yarn::NodeReport {
        node_id: String => |id| ToString::to_string(&id),
        state: NodeState => Into::into,
        http_address: String,
        rack_name: String,
        used: Resource => Into::into,
        capability: Resource => Into::into,
        num_containers: i32,
        health_report: String,
        last_health_report_time: i64,
        node_labels: Vec<String>,
    }
}

report! {
    /// Counts of NodeManagers by state.
    ClusterMetrics from yarn::ClusterMetrics {
        num_node_managers: i32,
        num_active_node_managers: i32,
        num_decommissioning_node_managers: i32,
        num_decommissioned_node_managers: i32,
        num_lost_node_managers: i32,
        num_unhealthy_node_managers: i32,
        num_rebooted_node_managers: i32,
        num_shutdown_node_managers: i32,
    }
}

report! {
    /// State and capacity of a scheduler queue and its child queues.
    QueueInfo from yarn::QueueInfo {
        queue_name: String,
        queue_path: String,
        state: QueueState => Into::into,
        capacity: f32,
        maximum_capacity: f32,
        current_capacity: f32,
        child_queues: Vec<QueueInfo> => convert_reports,
        applications: Vec<ApplicationReport> => convert_reports,
    }
}
