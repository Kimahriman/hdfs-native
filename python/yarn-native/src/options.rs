use std::collections::HashMap;

use pyo3::prelude::*;
use yarn_native::{Result, records::ApplicationSubmissionContext};

use crate::records::Resource;

#[derive(FromPyObject)]
struct LaunchContext {
    commands: Vec<String>,
    environment: HashMap<String, String>,
}

#[derive(FromPyObject)]
pub(crate) struct SubmissionContext {
    application_id: String,
    name: String,
    queue: String,
    application_type: String,
    priority: Option<i32>,
    tags: Vec<String>,
    am_container: LaunchContext,
    am_resource: Resource,
    unmanaged_am: bool,
    max_app_attempts: Option<i32>,
    keep_containers_across_application_attempts: bool,
    node_label_expression: Option<String>,
}

impl TryFrom<SubmissionContext> for ApplicationSubmissionContext {
    type Error = yarn_native::YarnError;

    fn try_from(context: SubmissionContext) -> Result<Self> {
        let mut result = Self::new(context.application_id.parse()?, context.name);
        result.queue = context.queue;
        result.application_type = context.application_type;
        result.priority = context.priority;
        result.tags = context.tags;
        result.am_container.commands = context.am_container.commands;
        result.am_container.environment = context.am_container.environment;
        result.am_resource = yarn_native::records::Resource::new(
            context.am_resource.memory_mb,
            context.am_resource.vcores,
        );
        result.unmanaged_am = context.unmanaged_am;
        result.max_app_attempts = context.max_app_attempts;
        result.keep_containers_across_application_attempts =
            context.keep_containers_across_application_attempts;
        result.node_label_expression = context.node_label_expression;
        Ok(result)
    }
}
