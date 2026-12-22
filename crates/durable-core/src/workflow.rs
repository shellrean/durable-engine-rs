use async_trait::async_trait;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::context::WorkflowContext;
use crate::error::DurableResult;
use crate::types::DEFAULT_QUEUE;

/// Strongly-typed durable workflow definition.
///
/// Implementing `Workflow` on a struct lets you inject dependencies (HTTP clients,
/// database pools, services) and get compile-time type safety when starting workflows
/// and awaiting results via [`crate::DurableEngine::start`].
#[async_trait]
pub trait Workflow: Send + Sync + 'static {
    /// Stable unique workflow type name stored in the database.
    const NAME: &'static str;

    /// Task queue that workers must subscribe to in order to execute this workflow.
    /// Defaults to [`DEFAULT_QUEUE`] (`"default"`).
    const QUEUE: &'static str = DEFAULT_QUEUE;

    /// Input payload accepted when starting the workflow.
    type Input: Serialize + DeserializeOwned + Send + 'static;

    /// Output payload returned when the workflow completes.
    type Output: Serialize + DeserializeOwned + Send + 'static;

    /// Execute the durable workflow logic.
    async fn run(&self, ctx: WorkflowContext, input: Self::Input) -> DurableResult<Self::Output>;
}
