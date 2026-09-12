use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use valle_core::objects::ObjectRef;

use crate::{
    BackendTarget, BatchReceipt, BatchWrite, BeginUpload, CompletedPart, FailureDisposition,
    PresignedPart, ProgressEvent, StoredObject, UploadSession, WorkLease, WriteContext,
    WriterBinding, WriterError,
};

/// Operation presented to the mandatory authorization boundary.
#[derive(Debug)]
pub enum WriterAction<'a> {
    BeginUpload(&'a BeginUpload),
    AuthorizeUploadPart { upload_id: Uuid, part_number: u32 },
    FinalizeUpload { upload_id: Uuid },
    AbortUpload { upload_id: Uuid },
    SubmitBatch(&'a BatchWrite),
    ReadStatus { work_id: Uuid },
}

/// Fails closed when the principal, space, deployment, contract, or binding is
/// not authorized. Transport authentication happens before this port is called.
#[async_trait]
pub trait WriterAuthorizer: Send + Sync {
    async fn authorize(
        &self,
        context: &WriteContext,
        action: WriterAction<'_>,
    ) -> Result<(), WriterError>;
}

/// Records authorization failures and other events that do not accompany a
/// repository mutation. Successful state transitions are audited atomically by
/// WriterRepository; they must not be assembled from two independent calls.
#[async_trait]
pub trait AuditRecorder: Send + Sync {
    async fn record(&self, event: AuditEvent) -> Result<(), WriterError>;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditEvent {
    pub event_id: Uuid,
    pub principal_id: String,
    pub space_id: String,
    pub deployment_id: Option<Uuid>,
    pub work_id: Uuid,
    pub action: String,
    pub outcome: String,
    pub occurred_at: DateTime<Utc>,
}

/// Optional, non-authoritative progress. Delivery failures may be logged or
/// spooled, but cannot roll back a committed backend write.
#[async_trait]
pub trait ProgressReporter: Send + Sync {
    async fn report(&self, event: ProgressEvent) -> Result<(), WriterError>;
}

/// A default reporter for deployments that opt out of progress.
#[derive(Debug, Default)]
pub struct NoopProgressReporter;

#[async_trait]
impl ProgressReporter for NoopProgressReporter {
    async fn report(&self, _event: ProgressEvent) -> Result<(), WriterError> {
        Ok(())
    }
}

/// Opaque MinIO/S3 multipart state. It is persisted before a session is exposed
/// to the caller so any replica can issue later part URLs or finalize it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreparedUpload {
    pub backend_upload_id: String,
    pub object_key: String,
}

/// MinIO-facing lifecycle. Implementations own presigning, multipart completion,
/// incremental digest verification, format inspection, immutable publication,
/// and cleanup. No method accepts a complete object body.
#[async_trait]
pub trait ObjectUploadBackend: Send + Sync {
    async fn prepare(
        &self,
        upload_id: Uuid,
        context: &WriteContext,
        request: &BeginUpload,
    ) -> Result<PreparedUpload, BackendFailure>;

    async fn presign_part(
        &self,
        upload_id: Uuid,
        prepared: &PreparedUpload,
        part_number: u32,
    ) -> Result<PresignedPart, BackendFailure>;

    async fn complete(
        &self,
        upload_id: Uuid,
        prepared: &PreparedUpload,
        parts: &[CompletedPart],
    ) -> Result<StoredObject, BackendFailure>;

    /// Resolve an uncertain multipart completion without blindly repeating it.
    async fn reconcile_completion(
        &self,
        upload_id: Uuid,
        prepared: &PreparedUpload,
    ) -> Result<Option<StoredObject>, BackendFailure>;

    async fn abort(&self, upload_id: Uuid, prepared: &PreparedUpload)
    -> Result<(), BackendFailure>;
}

/// Result returned by a MinIO, ClickHouse, or PostgreSQL batch adapter.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackendCommit {
    pub affected_rows: Option<u64>,
    pub output_objects: Vec<ObjectRef>,
    pub commit_token: Option<String>,
}

/// A safe backend failure recorded in PostgreSQL. The protected adapter log may
/// contain richer diagnostics, but this structure must never contain secrets,
/// raw SQL, full object URLs, or user data.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackendFailure {
    pub disposition: FailureDisposition,
    pub code: String,
    pub message: String,
}

impl BackendFailure {
    pub fn retryable(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            disposition: FailureDisposition::Retryable,
            code: code.into(),
            message: message.into(),
        }
    }

    pub fn terminal(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            disposition: FailureDisposition::Terminal,
            code: code.into(),
            message: message.into(),
        }
    }

    pub fn commit_unknown(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            disposition: FailureDisposition::CommitUnknown,
            code: code.into(),
            message: message.into(),
        }
    }
}

/// Shared interface implemented by MinIO object-batch, ClickHouse, and
/// PostgreSQL adapters. The request carries an immutable ObjectRef; the
/// deployment-pinned binding carries the destination and connection identity.
#[async_trait]
pub trait BatchBackend: Send + Sync {
    fn kind(&self) -> &'static str;

    async fn write(
        &self,
        context: &WriteContext,
        write_id: Uuid,
        request: &BatchWrite,
        binding: &WriterBinding,
    ) -> Result<BackendCommit, BackendFailure>;

    /// Look up an idempotent backend commit after a lost connection or replica
    /// death. None means no durable commit can be found and a retry is safe.
    async fn reconcile(
        &self,
        context: &WriteContext,
        write_id: Uuid,
        request: &BatchWrite,
        binding: &WriterBinding,
    ) -> Result<Option<BackendCommit>, BackendFailure>;
}

/// Resolves only adapters and connection IDs supplied by the active writer plan.
/// It must never construct a connection from caller-provided parameters.
pub trait BackendRegistry: Send + Sync {
    fn resolve(&self, target: &BackendTarget) -> Result<Arc<dyn BatchBackend>, WriterError>;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UploadReservation {
    pub session: UploadSession,
    pub newly_created: bool,
    /// Present only for the replica authorized to create and attach the
    /// multipart backend state.
    pub preparation_lease: Option<WorkLease>,
    pub prepared: Option<PreparedUpload>,
    pub context: WriteContext,
    pub request: BeginUpload,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UploadClaim {
    pub lease: WorkLease,
    pub context: WriteContext,
    pub request: BeginUpload,
    pub prepared: PreparedUpload,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchReservation {
    pub write_id: Uuid,
    pub newly_created: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimedBatch {
    pub lease: WorkLease,
    pub context: WriteContext,
    pub request: BatchWrite,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExpiredUpload {
    pub lease: WorkLease,
    pub context: WriteContext,
    pub request: BeginUpload,
    pub prepared: Option<PreparedUpload>,
}

/// Durable coordination boundary required for safe replication.
///
/// Implementations must make reserve, claim, renew, and completion transitions
/// atomic. All mutation methods verify the lease owner and expiry. Idempotency
/// conflicts occur when the same principal/space/key is reused with a different
/// canonical request fingerprint.
#[async_trait]
pub trait WriterStateStore: Send + Sync {
    async fn reserve_upload(
        &self,
        writer_id: &str,
        context: &WriteContext,
        request: &BeginUpload,
        replica_id: &str,
        now: DateTime<Utc>,
        lease_until: DateTime<Utc>,
    ) -> Result<UploadReservation, WriterError>;

    async fn attach_prepared_upload(
        &self,
        preparation_lease: &WorkLease,
        prepared: &PreparedUpload,
        expires_at: DateTime<Utc>,
    ) -> Result<UploadSession, WriterError>;

    async fn upload(
        &self,
        context: &WriteContext,
        upload_id: Uuid,
    ) -> Result<UploadReservation, WriterError>;

    async fn claim_upload(
        &self,
        upload_id: Uuid,
        context: &WriteContext,
        replica_id: &str,
        now: DateTime<Utc>,
        lease_until: DateTime<Utc>,
    ) -> Result<UploadClaim, WriterError>;

    async fn complete_upload(
        &self,
        lease: &WorkLease,
        object: &StoredObject,
    ) -> Result<StoredObject, WriterError>;

    async fn fail_upload(
        &self,
        lease: &WorkLease,
        failure: &BackendFailure,
        retry_at: Option<DateTime<Utc>>,
    ) -> Result<(), WriterError>;

    async fn claim_upload_abort(
        &self,
        upload_id: Uuid,
        context: &WriteContext,
        replica_id: &str,
        now: DateTime<Utc>,
        lease_until: DateTime<Utc>,
    ) -> Result<ExpiredUpload, WriterError>;

    async fn mark_upload_aborted(&self, lease: &WorkLease) -> Result<(), WriterError>;

    /// Returns expired or abandoned sessions in bounded pages for a reaper.
    async fn claim_expired_uploads(
        &self,
        writer_id: &str,
        deployment_id: Uuid,
        replica_id: &str,
        now: DateTime<Utc>,
        lease_until: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<ExpiredUpload>, WriterError>;

    async fn reserve_batch(
        &self,
        writer_id: &str,
        context: &WriteContext,
        request: &BatchWrite,
        now: DateTime<Utc>,
    ) -> Result<BatchReservation, WriterError>;

    /// Atomically claims the next due write using PostgreSQL
    ///  or an
    /// equivalent implementation. Replicas must never depend on local queues.
    async fn claim_batch(
        &self,
        writer_id: &str,
        deployment_id: Uuid,
        replica_id: &str,
        now: DateTime<Utc>,
        lease_until: DateTime<Utc>,
    ) -> Result<Option<ClaimedBatch>, WriterError>;

    async fn renew_lease(
        &self,
        lease: &WorkLease,
        lease_until: DateTime<Utc>,
    ) -> Result<WorkLease, WriterError>;

    async fn complete_batch(
        &self,
        lease: &WorkLease,
        commit: &BackendCommit,
        completed_at: DateTime<Utc>,
    ) -> Result<BatchReceipt, WriterError>;

    async fn fail_batch(
        &self,
        lease: &WorkLease,
        failure: &BackendFailure,
        retry_at: Option<DateTime<Utc>>,
    ) -> Result<(), WriterError>;

    async fn batch_receipt(&self, write_id: Uuid) -> Result<BatchReceipt, WriterError>;
}
