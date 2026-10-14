pub mod memory;
pub mod minio;
use async_trait::async_trait;
use sact_runtime::ServiceError;
use serde::{Deserialize, Serialize};
use valle_core::{objects::ObjectRef, services::NativeServiceResult};
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Reservation {
    pub fingerprint: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    pub fingerprint: String,
    pub result: NativeServiceResult,
}
#[async_trait]
pub trait CaptureStore: Send + Sync {
    async fn check(&self) -> Result<(), ServiceError>;
    async fn read_request(&self, source: &ObjectRef) -> Result<Vec<u8>, ServiceError>;
    async fn receipt(&self, key: &str) -> Result<Option<Receipt>, ServiceError>;
    /// Conditional durable create. False means an earlier attempt may already
    /// have measured the physical world. Never delete the reservation on error.
    async fn reserve(&self, key: &str, fingerprint: &str) -> Result<bool, ServiceError>;
    async fn reservation(&self, key: &str) -> Result<Option<Reservation>, ServiceError>;
    async fn put(&self, bytes: &[u8], media_type: &str) -> Result<ObjectRef, ServiceError>;
    async fn commit(&self, key: &str, receipt: &Receipt) -> Result<(), ServiceError>;
}
