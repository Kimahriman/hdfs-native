//! Records exchanged with the ResourceManager and NodeManagers.

use std::collections::HashMap;

use hadoop_native::security::user::Token;

use crate::ids::{ApplicationAttemptId, ApplicationId, ContainerId, NodeId};
use crate::proto::yarn::{
    ApplicationAttemptReportProto, ApplicationReportProto, ApplicationSubmissionContextProto,
    ContainerLaunchContextProto, ContainerReportProto, ContainerStateProto,
    FinalApplicationStatusProto, NodeReportProto, NodeStateProto, PriorityProto, QueueInfoProto,
    QueueStateProto, ResourceProto, SignalContainerCommandProto, StringStringMapProto,
    YarnApplicationAttemptStateProto, YarnApplicationStateProto, YarnClusterMetricsProto,
};

/// Defines a public enum with lossless conversions to and from its protobuf enum.
macro_rules! proto_enum {
    (
        $(#[$meta:meta])*
        $name:ident <=> $proto:ident { $($variant:ident <=> $proto_variant:ident),+ $(,)? }
    ) => {
        $(#[$meta])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
        #[non_exhaustive]
        pub enum $name {
            $($variant),+
        }

        impl From<$proto> for $name {
            fn from(value: $proto) -> Self {
                match value {
                    $($proto::$proto_variant => Self::$variant),+
                }
            }
        }

        impl From<$name> for $proto {
            fn from(value: $name) -> Self {
                match value {
                    $($name::$variant => Self::$proto_variant),+
                }
            }
        }
    };
}

proto_enum! {
    /// The lifecycle state of an application.
    ApplicationState <=> YarnApplicationStateProto {
        New <=> New,
        NewSaving <=> NewSaving,
        Submitted <=> Submitted,
        Accepted <=> Accepted,
        Running <=> Running,
        Finished <=> Finished,
        Failed <=> Failed,
        Killed <=> Killed,
    }
}

impl ApplicationState {
    /// Whether the application has stopped and will not change state again.
    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Finished | Self::Failed | Self::Killed)
    }
}

proto_enum! {
    /// The outcome an ApplicationMaster reports when it unregisters.
    FinalApplicationStatus <=> FinalApplicationStatusProto {
        Undefined <=> AppUndefined,
        Succeeded <=> AppSucceeded,
        Failed <=> AppFailed,
        Killed <=> AppKilled,
        Ended <=> AppEnded,
    }
}

proto_enum! {
    /// The lifecycle state of an application attempt.
    ApplicationAttemptState <=> YarnApplicationAttemptStateProto {
        New <=> AppAttemptNew,
        Submitted <=> AppAttemptSubmitted,
        Scheduled <=> AppAttemptScheduled,
        AllocatedSaving <=> AppAttemptAllocatedSaving,
        Allocated <=> AppAttemptAllocated,
        Launched <=> AppAttemptLaunched,
        Failed <=> AppAttemptFailed,
        Running <=> AppAttemptRunning,
        Finishing <=> AppAttemptFinishing,
        Finished <=> AppAttemptFinished,
        Killed <=> AppAttemptKilled,
    }
}

proto_enum! {
    ContainerState <=> ContainerStateProto {
        New <=> CNew,
        Running <=> CRunning,
        Complete <=> CComplete,
    }
}

proto_enum! {
    NodeState <=> NodeStateProto {
        New <=> NsNew,
        Running <=> NsRunning,
        Unhealthy <=> NsUnhealthy,
        Decommissioned <=> NsDecommissioned,
        Lost <=> NsLost,
        Rebooted <=> NsRebooted,
        Decommissioning <=> NsDecommissioning,
        Shutdown <=> NsShutdown,
    }
}

proto_enum! {
    QueueState <=> QueueStateProto {
        Stopped <=> QStopped,
        Running <=> QRunning,
        Draining <=> QDraining,
    }
}

proto_enum! {
    SignalContainerCommand <=> SignalContainerCommandProto {
        OutputThreadDump <=> OutputThreadDump,
        GracefulShutdown <=> GracefulShutdown,
        ForcefulShutdown <=> ForcefulShutdown,
    }
}

/// An amount of memory and CPU.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct Resource {
    pub memory_mb: i64,
    pub vcores: i32,
}

impl Resource {
    pub fn new(memory_mb: i64, vcores: i32) -> Self {
        Self { memory_mb, vcores }
    }
}

impl From<ResourceProto> for Resource {
    fn from(value: ResourceProto) -> Self {
        Self::new(value.memory(), value.virtual_cores())
    }
}

impl From<Resource> for ResourceProto {
    fn from(value: Resource) -> Self {
        Self {
            memory: Some(value.memory_mb),
            virtual_cores: Some(value.vcores),
            ..Default::default()
        }
    }
}

fn priority(value: Option<PriorityProto>) -> i32 {
    value
        .map(|priority| priority.priority())
        .unwrap_or_default()
}

fn priority_proto(value: i32) -> Option<PriorityProto> {
    Some(PriorityProto {
        priority: Some(value),
    })
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ApplicationReport {
    pub application_id: ApplicationId,
    pub current_attempt_id: Option<ApplicationAttemptId>,
    pub user: String,
    pub queue: String,
    pub name: String,
    /// Host of the ApplicationMaster's RPC server, or `N/A`.
    pub host: String,
    pub rpc_port: i32,
    pub state: ApplicationState,
    pub final_status: FinalApplicationStatus,
    pub diagnostics: String,
    pub tracking_url: String,
    pub original_tracking_url: String,
    pub progress: f32,
    pub application_type: String,
    pub tags: Vec<String>,
    pub priority: i32,
    pub unmanaged: bool,
    pub submit_time: i64,
    pub launch_time: i64,
    pub start_time: i64,
    pub finish_time: i64,
    /// The AMRMToken for an unmanaged application's current attempt, which the submitter needs to
    /// run its ApplicationMaster. The ResourceManager only returns it to the submitting user.
    pub am_rm_token: Option<Token>,
}

impl From<ApplicationReportProto> for ApplicationReport {
    fn from(value: ApplicationReportProto) -> Self {
        Self {
            state: value.yarn_application_state().into(),
            final_status: value.final_application_status().into(),
            rpc_port: value.rpc_port(),
            progress: value.progress(),
            unmanaged: value.unmanaged_application(),
            submit_time: value.submit_time(),
            launch_time: value.launch_time(),
            start_time: value.start_time(),
            finish_time: value.finish_time(),
            priority: priority(value.priority),
            application_id: value.application_id.unwrap_or_default().into(),
            current_attempt_id: value.current_application_attempt_id.map(Into::into),
            user: value.user.unwrap_or_default(),
            queue: value.queue.unwrap_or_default(),
            name: value.name.unwrap_or_default(),
            host: value.host.unwrap_or_default(),
            diagnostics: value.diagnostics.unwrap_or_default(),
            tracking_url: value.tracking_url.unwrap_or_default(),
            original_tracking_url: value.original_tracking_url.unwrap_or_default(),
            application_type: value.application_type.unwrap_or_default(),
            tags: value.application_tags,
            am_rm_token: value.am_rm_token.map(Token::from),
        }
    }
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ApplicationAttemptReport {
    pub attempt_id: ApplicationAttemptId,
    pub state: ApplicationAttemptState,
    pub am_container_id: Option<ContainerId>,
    pub host: String,
    pub rpc_port: i32,
    pub tracking_url: String,
    pub diagnostics: String,
    pub start_time: i64,
    pub finish_time: i64,
}

impl From<ApplicationAttemptReportProto> for ApplicationAttemptReport {
    fn from(value: ApplicationAttemptReportProto) -> Self {
        Self {
            state: value.yarn_application_attempt_state().into(),
            rpc_port: value.rpc_port(),
            start_time: value.start_time(),
            finish_time: value.finish_time(),
            attempt_id: value.application_attempt_id.unwrap_or_default().into(),
            am_container_id: value.am_container_id.map(Into::into),
            host: value.host.unwrap_or_default(),
            tracking_url: value.tracking_url.unwrap_or_default(),
            diagnostics: value.diagnostics.unwrap_or_default(),
        }
    }
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ContainerReport {
    pub container_id: ContainerId,
    pub node_id: NodeId,
    pub resource: Resource,
    pub priority: i32,
    pub state: ContainerState,
    pub exit_status: i32,
    pub diagnostics: String,
    pub log_url: String,
    pub creation_time: i64,
    pub finish_time: i64,
}

impl From<ContainerReportProto> for ContainerReport {
    fn from(value: ContainerReportProto) -> Self {
        Self {
            state: value.container_state().into(),
            exit_status: value.container_exit_status(),
            creation_time: value.creation_time(),
            finish_time: value.finish_time(),
            priority: priority(value.priority),
            container_id: value.container_id.unwrap_or_default().into(),
            node_id: value.node_id.unwrap_or_default().into(),
            resource: value.resource.unwrap_or_default().into(),
            diagnostics: value.diagnostics_info.unwrap_or_default(),
            log_url: value.log_url.unwrap_or_default(),
        }
    }
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct NodeReport {
    pub node_id: NodeId,
    pub state: NodeState,
    pub http_address: String,
    pub rack_name: String,
    pub used: Resource,
    pub capability: Resource,
    pub num_containers: i32,
    pub health_report: String,
    pub last_health_report_time: i64,
    pub node_labels: Vec<String>,
}

impl From<NodeReportProto> for NodeReport {
    fn from(value: NodeReportProto) -> Self {
        Self {
            state: value.node_state().into(),
            num_containers: value.num_containers(),
            last_health_report_time: value.last_health_report_time(),
            node_id: value.node_id.unwrap_or_default().into(),
            http_address: value.http_address.unwrap_or_default(),
            rack_name: value.rack_name.unwrap_or_default(),
            used: value.used.unwrap_or_default().into(),
            capability: value.capability.unwrap_or_default().into(),
            health_report: value.health_report.unwrap_or_default(),
            node_labels: value.node_labels,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ClusterMetrics {
    pub num_node_managers: i32,
    pub num_active_node_managers: i32,
    pub num_decommissioning_node_managers: i32,
    pub num_decommissioned_node_managers: i32,
    pub num_lost_node_managers: i32,
    pub num_unhealthy_node_managers: i32,
    pub num_rebooted_node_managers: i32,
    pub num_shutdown_node_managers: i32,
}

impl From<YarnClusterMetricsProto> for ClusterMetrics {
    fn from(value: YarnClusterMetricsProto) -> Self {
        Self {
            num_node_managers: value.num_node_managers(),
            num_active_node_managers: value.num_active_nms(),
            num_decommissioning_node_managers: value.num_decommissioning_nms(),
            num_decommissioned_node_managers: value.num_decommissioned_nms(),
            num_lost_node_managers: value.num_lost_nms(),
            num_unhealthy_node_managers: value.num_unhealthy_nms(),
            num_rebooted_node_managers: value.num_rebooted_nms(),
            num_shutdown_node_managers: value.num_shutdown_nms(),
        }
    }
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct QueueInfo {
    pub queue_name: String,
    pub queue_path: String,
    pub state: QueueState,
    /// Configured capacity as a fraction of the parent queue.
    pub capacity: f32,
    /// Maximum capacity as a fraction of the parent queue.
    pub maximum_capacity: f32,
    /// Used capacity as a fraction of the queue's capacity.
    pub current_capacity: f32,
    pub child_queues: Vec<QueueInfo>,
    pub applications: Vec<ApplicationReport>,
}

impl From<QueueInfoProto> for QueueInfo {
    fn from(value: QueueInfoProto) -> Self {
        Self {
            state: value.state().into(),
            capacity: value.capacity(),
            maximum_capacity: value.maximum_capacity(),
            current_capacity: value.current_capacity(),
            queue_name: value.queue_name.unwrap_or_default(),
            queue_path: value.queue_path.unwrap_or_default(),
            child_queues: value.child_queues.into_iter().map(Into::into).collect(),
            applications: value.applications.into_iter().map(Into::into).collect(),
        }
    }
}

/// How to start a container, such as an application's ApplicationMaster.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct ContainerLaunchContext {
    /// Shell commands to run, joined with spaces. `<LOG_DIR>` is replaced with the
    /// container's log directory.
    pub commands: Vec<String>,
    pub environment: HashMap<String, String>,
}

impl ContainerLaunchContext {
    /// Set the commands to run
    pub fn commands(mut self, commands: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.commands = commands.into_iter().map(Into::into).collect();
        self
    }

    /// Add an environment variable
    pub fn env(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.environment.insert(name.into(), value.into());
        self
    }
}

impl From<ContainerLaunchContext> for ContainerLaunchContextProto {
    fn from(value: ContainerLaunchContext) -> Self {
        Self {
            command: value.commands,
            environment: value
                .environment
                .into_iter()
                .map(|(key, value)| StringStringMapProto {
                    key: Some(key),
                    value: Some(value),
                })
                .collect(),
            ..Default::default()
        }
    }
}

/// Describes an application to submit to the ResourceManager.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ApplicationSubmissionContext {
    pub application_id: ApplicationId,
    pub name: String,
    /// Defaults to `default`.
    pub queue: String,
    pub application_type: String,
    pub priority: Option<i32>,
    pub tags: Vec<String>,
    /// How to start the ApplicationMaster. Unused for unmanaged applications.
    pub am_container: ContainerLaunchContext,
    /// Resources for the ApplicationMaster container.
    pub am_resource: Resource,
    /// When true, YARN does not start an ApplicationMaster; the submitter runs it.
    pub unmanaged_am: bool,
    /// Defaults to the cluster's `yarn.resourcemanager.am.max-attempts`.
    pub max_app_attempts: Option<i32>,
    pub keep_containers_across_application_attempts: bool,
    pub node_label_expression: Option<String>,
}

impl ApplicationSubmissionContext {
    pub fn new(application_id: ApplicationId, name: impl Into<String>) -> Self {
        Self {
            application_id,
            name: name.into(),
            queue: "default".to_string(),
            application_type: "YARN".to_string(),
            priority: None,
            tags: Vec::new(),
            am_container: ContainerLaunchContext::default(),
            am_resource: Resource::new(1024, 1),
            unmanaged_am: false,
            max_app_attempts: None,
            keep_containers_across_application_attempts: false,
            node_label_expression: None,
        }
    }
}

impl From<ApplicationSubmissionContext> for ApplicationSubmissionContextProto {
    fn from(value: ApplicationSubmissionContext) -> Self {
        Self {
            application_id: Some(value.application_id.into()),
            application_name: Some(value.name),
            queue: Some(value.queue),
            application_type: Some(value.application_type),
            priority: value.priority.and_then(priority_proto),
            application_tags: value.tags,
            am_container_spec: Some(value.am_container.into()),
            resource: Some(value.am_resource.into()),
            unmanaged_am: Some(value.unmanaged_am),
            max_app_attempts: value.max_app_attempts,
            keep_containers_across_application_attempts: Some(
                value.keep_containers_across_application_attempts,
            ),
            node_label_expression: value.node_label_expression,
            ..Default::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_enums_round_trip() {
        for state in [
            ApplicationState::New,
            ApplicationState::Running,
            ApplicationState::Killed,
        ] {
            assert_eq!(
                ApplicationState::from(YarnApplicationStateProto::from(state)),
                state
            );
        }
        assert!(ApplicationState::Finished.is_terminal());
        assert!(!ApplicationState::Accepted.is_terminal());
        assert_eq!(
            FinalApplicationStatusProto::from(FinalApplicationStatus::Succeeded),
            FinalApplicationStatusProto::AppSucceeded
        );
    }

    #[test]
    fn test_launch_context_to_proto() {
        let context = ContainerLaunchContext::default()
            .commands(["java", "-jar", "app.jar"])
            .env("KEY", "value");

        let proto = ContainerLaunchContextProto::from(context);
        assert_eq!(proto.command, vec!["java", "-jar", "app.jar"]);
        assert_eq!(proto.environment.len(), 1);
        assert_eq!(proto.environment[0].value.as_deref(), Some("value"));
        assert!(proto.local_resources.is_empty());
        assert_eq!(proto.tokens, None);
    }

    #[test]
    fn test_submission_context_defaults() {
        let proto = ApplicationSubmissionContextProto::from(ApplicationSubmissionContext::new(
            ApplicationId::new(1, 2),
            "app",
        ));
        assert_eq!(proto.queue.as_deref(), Some("default"));
        assert_eq!(proto.application_type.as_deref(), Some("YARN"));
        assert_eq!(proto.unmanaged_am, Some(false));
        assert_eq!(proto.priority, None);
        assert_eq!(proto.resource.unwrap().memory, Some(1024));
    }
}
