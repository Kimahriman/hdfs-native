//! Blocking wrappers around the asynchronous YARN client.
//!
//! The client owns a Tokio runtime and shares it across clones. Call its
//! blocking operations outside a Tokio async context.

use std::future::Future;

use tokio::runtime::{Handle, Runtime};

use crate::client::{self, ClientOptions, IORuntime, client_options_methods};
use crate::ids::{ApplicationAttemptId, ApplicationId, ContainerId};
use crate::records::{
    ApplicationAttemptReport, ApplicationReport, ApplicationSubmissionContext, ClusterMetrics,
    ContainerReport, NodeReport, NodeState, QueueInfo, SignalContainerCommand,
};
use crate::{ApplicationFilter, NewApplication, Result, Token};

/// Builds a blocking [`YarnClient`] with the same configuration as the
/// [asynchronous builder](crate::YarnClientBuilder).
#[derive(Default)]
pub struct YarnClientBuilder {
    options: ClientOptions,
}

impl YarnClientBuilder {
    /// Create a new builder.
    pub fn new() -> Self {
        Self::default()
    }

    client_options_methods!();

    /// Load configuration and create the blocking client.
    pub fn build(mut self) -> Result<YarnClient> {
        self.options.runtime = IORuntime::Runtime(Runtime::new()?).into();
        let rt = self.options.runtime.get_handle();
        let inner = client::YarnClient::build(self.options.build_context_sync()?)?;
        Ok(YarnClient { inner, rt })
    }
}

/// A blocking client to the YARN ResourceManager.
#[derive(Clone, Debug)]
pub struct YarnClient {
    inner: client::YarnClient,
    rt: Handle,
}

impl YarnClient {
    fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.rt.block_on(future)
    }

    /// Reserves a new application ID to submit an application with.
    pub fn create_application(&self) -> Result<NewApplication> {
        self.block_on(self.inner.create_application())
    }

    /// Submits an application, then waits until the ResourceManager has accepted it, like
    /// Hadoop's `YarnClient.submitApplication`.
    ///
    /// Waiting polls every `yarn.client.application-client-protocol.poll-interval-ms` and gives
    /// up after `yarn.client.application-client-protocol.poll-timeout-ms`, which defaults to
    /// waiting forever.
    pub fn submit_application(
        &self,
        context: ApplicationSubmissionContext,
    ) -> Result<ApplicationId> {
        self.block_on(self.inner.submit_application(context))
    }

    /// Get the report for an application.
    pub fn get_application_report(
        &self,
        application_id: ApplicationId,
    ) -> Result<ApplicationReport> {
        self.block_on(self.inner.get_application_report(application_id))
    }

    /// List applications matching the filter.
    pub fn get_applications(&self, filter: &ApplicationFilter) -> Result<Vec<ApplicationReport>> {
        self.block_on(self.inner.get_applications(filter))
    }

    /// Kills an application and waits until the ResourceManager reports the kill complete,
    /// like Hadoop's `YarnClient.killApplication`.
    pub fn kill_application(
        &self,
        application_id: ApplicationId,
        diagnostics: Option<&str>,
    ) -> Result<()> {
        self.block_on(self.inner.kill_application(application_id, diagnostics))
    }

    /// List attempts for an application.
    pub fn get_application_attempts(
        &self,
        application_id: ApplicationId,
    ) -> Result<Vec<ApplicationAttemptReport>> {
        self.block_on(self.inner.get_application_attempts(application_id))
    }

    /// Get the report for an application attempt.
    pub fn get_application_attempt_report(
        &self,
        attempt_id: ApplicationAttemptId,
    ) -> Result<ApplicationAttemptReport> {
        self.block_on(self.inner.get_application_attempt_report(attempt_id))
    }

    /// Fails an application attempt, so the ResourceManager starts another one if the
    /// application has attempts left.
    pub fn fail_application_attempt(&self, attempt_id: ApplicationAttemptId) -> Result<()> {
        self.block_on(self.inner.fail_application_attempt(attempt_id))
    }

    /// List containers for an application attempt.
    pub fn get_containers(&self, attempt_id: ApplicationAttemptId) -> Result<Vec<ContainerReport>> {
        self.block_on(self.inner.get_containers(attempt_id))
    }

    /// Get the report for a container.
    pub fn get_container_report(&self, container_id: ContainerId) -> Result<ContainerReport> {
        self.block_on(self.inner.get_container_report(container_id))
    }

    /// Send a signal to a container.
    pub fn signal_container(
        &self,
        container_id: ContainerId,
        command: SignalContainerCommand,
    ) -> Result<()> {
        self.block_on(self.inner.signal_container(container_id, command))
    }

    /// Move an application to the specified queue.
    pub fn move_application_across_queues(
        &self,
        application_id: ApplicationId,
        queue: &str,
    ) -> Result<()> {
        self.block_on(
            self.inner
                .move_application_across_queues(application_id, queue),
        )
    }

    /// Changes an application's priority, returning the priority the ResourceManager applied,
    /// which may be capped by the queue's maximum.
    pub fn update_application_priority(
        &self,
        application_id: ApplicationId,
        priority: i32,
    ) -> Result<i32> {
        self.block_on(
            self.inner
                .update_application_priority(application_id, priority),
        )
    }

    /// Get cluster metrics from the ResourceManager.
    pub fn get_cluster_metrics(&self) -> Result<ClusterMetrics> {
        self.block_on(self.inner.get_cluster_metrics())
    }

    /// Reports on the cluster's NodeManagers in the given states, or in every state when
    /// `states` is empty.
    pub fn get_nodes(&self, states: &[NodeState]) -> Result<Vec<NodeReport>> {
        self.block_on(self.inner.get_nodes(states))
    }

    /// Information about a queue and, recursively, its child queues.
    pub fn get_queue_info(&self, queue: &str) -> Result<QueueInfo> {
        self.block_on(self.inner.get_queue_info(queue))
    }

    /// Gets a ResourceManager delegation token that `renewer` may renew. The token's service
    /// is set to this client's ResourceManager addresses, so other clients find it in a
    /// token file.
    pub fn get_delegation_token(&self, renewer: &str) -> Result<Token> {
        self.block_on(self.inner.get_delegation_token(renewer))
    }

    /// Extend the lifetime of a ResourceManager delegation token, returning its new expiry
    /// time in milliseconds since the epoch. Only the token's renewer may renew it, and never
    /// beyond its maximum lifetime.
    pub fn renew_delegation_token(&self, token: &Token) -> Result<u64> {
        self.block_on(self.inner.renew_delegation_token(token))
    }

    /// Cancel a ResourceManager delegation token so it can no longer be used.
    pub fn cancel_delegation_token(&self, token: &Token) -> Result<()> {
        self.block_on(self.inner.cancel_delegation_token(token))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn drop_last_clone_inside_tokio() {
        let config_dir = tempfile::tempdir().unwrap();
        let client = YarnClientBuilder::new()
            .with_config_dir(config_dir.path().to_string_lossy())
            .with_config([("yarn.resourcemanager.address", "127.0.0.1:8032")])
            .build()
            .unwrap();
        let last = client.clone();
        drop(client);

        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(async move { drop(last) });
    }
}
