mod common;
use async_trait::async_trait;
use sact_runtime::ServiceError;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use valle_core::objects::ObjectRef;
use vrf::{
    device::{WorkerRequest, WorkerResult, traits::Receiver},
    storage::{CaptureStore, Receipt, Reservation},
};
struct Counter(AtomicUsize);
#[async_trait]
impl Receiver for Counter {
    async fn capture(&self, job: WorkerRequest, _: Duration) -> Result<WorkerResult, ServiceError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        vrf::device::run_worker(&job).map_err(|_| ServiceError::internal())
    }
    async fn check(&self, _: &vrf::config::RfBinding) -> Result<(), ServiceError> {
        Ok(())
    }
}
#[tokio::test]
async fn completed_idempotent_request_returns_same_evidence_without_recapturing() {
    let store = common::store();
    let receiver = Arc::new(Counter(AtomicUsize::new(0)));
    let app = common::application(receiver.clone(), store.clone());
    let inv = common::invocation(store.as_ref(), "one", common::request()).await;
    let first = app.invoke(&common::headers(), inv.clone()).await.unwrap();
    let second = app.invoke(&common::headers(), inv).await.unwrap();
    assert_eq!(first, second);
    assert_eq!(receiver.0.load(Ordering::SeqCst), 1);
    let mut request = common::request();
    request.centers_hz[0] = 101_000_000.0;
    let conflict = common::invocation(store.as_ref(), "one", request).await;
    assert_eq!(
        app.invoke(&common::headers(), conflict)
            .await
            .unwrap_err()
            .code,
        "idempotency_conflict"
    );
}
struct FailCommit(Arc<vrf::storage::memory::MemoryStore>);
#[async_trait]
impl CaptureStore for FailCommit {
    async fn check(&self) -> Result<(), ServiceError> {
        self.0.check().await
    }
    async fn read_request(&self, s: &ObjectRef) -> Result<Vec<u8>, ServiceError> {
        self.0.read_request(s).await
    }
    async fn receipt(&self, k: &str) -> Result<Option<Receipt>, ServiceError> {
        self.0.receipt(k).await
    }
    async fn reserve(&self, k: &str, f: &str) -> Result<bool, ServiceError> {
        self.0.reserve(k, f).await
    }
    async fn reservation(&self, k: &str) -> Result<Option<Reservation>, ServiceError> {
        self.0.reservation(k).await
    }
    async fn put(&self, b: &[u8], m: &str) -> Result<ObjectRef, ServiceError> {
        self.0.put(b, m).await
    }
    async fn commit(&self, _: &str, _: &Receipt) -> Result<(), ServiceError> {
        Err(ServiceError::backend_unavailable())
    }
}
#[tokio::test]
async fn failed_commit_never_reports_success_or_repeats_a_physical_measurement() {
    let store = common::store();
    let inv = common::invocation(store.as_ref(), "fail", common::request()).await;
    let receiver = Arc::new(Counter(AtomicUsize::new(0)));
    let app = common::application(receiver.clone(), Arc::new(FailCommit(store)));
    assert_eq!(
        app.invoke(&common::headers(), inv.clone())
            .await
            .unwrap_err()
            .code,
        "backend_unavailable"
    );
    assert_eq!(
        app.invoke(&common::headers(), inv).await.unwrap_err().code,
        "capture_uncertain"
    );
    assert_eq!(receiver.0.load(Ordering::SeqCst), 1);
}
#[tokio::test]
async fn missing_auth_wrong_scope_and_expired_deadline_never_acquire() {
    let store = common::store();
    let receiver = Arc::new(Counter(AtomicUsize::new(0)));
    let app = common::application(receiver.clone(), store.clone());
    let inv = common::invocation(store.as_ref(), "auth", common::request()).await;
    assert_eq!(
        app.invoke(&axum::http::HeaderMap::new(), inv.clone())
            .await
            .unwrap_err()
            .code,
        "unauthenticated"
    );
    let mut headers = common::headers();
    headers.insert(
        "x-valle-space-id",
        axum::http::HeaderValue::from_static("someone-else"),
    );
    assert_eq!(
        app.invoke(&headers, inv.clone()).await.unwrap_err().code,
        "forbidden"
    );
    let mut expired = inv;
    expired.execution.deadline_unix_ms = Some(1);
    assert_eq!(
        app.invoke(&common::headers(), expired)
            .await
            .unwrap_err()
            .code,
        "operation_timeout"
    );
    assert_eq!(receiver.0.load(Ordering::SeqCst), 0);
}
