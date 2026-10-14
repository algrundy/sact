use crate::device::{WorkerRequest, WorkerResult};
use async_trait::async_trait;
#[async_trait]
pub trait Receiver: Send + Sync {
    async fn capture(
        &self,
        job: WorkerRequest,
        timeout: std::time::Duration,
    ) -> Result<WorkerResult, sact_runtime::ServiceError>;
    async fn check(
        &self,
        binding: &crate::config::RfBinding,
    ) -> Result<(), sact_runtime::ServiceError>;
}
