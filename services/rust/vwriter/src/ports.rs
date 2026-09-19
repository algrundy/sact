use std::{fmt, sync::Arc};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sact_runtime::{AuthError, MountedToken, Secret, ServiceError};
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use valle_core::objects::ObjectRef;

use crate::{
    BackendTarget, BatchReceipt, BatchWrite, BeginUpload, CompletedPart, FailureDisposition,
    PresignedPart, StoredObject, UploadSession, WorkLease, WriteContext, WriterBinding,
    WriterError,
};

/// Authentication material collected by the transport.
///
/// Two independent things travel here, and keeping them apart is the point:
///
/// - the **mounted bearer token**, which proves the request came from the
///   Vworker colocated in this pod, and
/// - the **`x-valle-*` identity headers**, which say on whose behalf that
///   Vworker is calling.
///
/// The token is opaque and redacted; the identity values are ordinary
/// identifiers, still untrusted until an authenticator has checked them
/// against the deployment this service was pinned to.
#[derive(Clone, Default)]
pub struct PresentedCredential {
    authorization: Option<Secret<String>>,
    principal_id: Option<String>,
    space_id: Option<String>,
    deployment_id: Option<String>,
}

impl PresentedCredential {
    pub fn bearer(value: impl Into<String>) -> Self {
        Self {
            authorization: Some(Secret::new(value.into())),
            ..Self::default()
        }
    }

    pub fn none() -> Self {
        Self::default()
    }

    /// Attaches the internal identity headers the colocated Vworker sent.
    #[must_use]
    pub fn with_identity(
        mut self,
        principal_id: Option<String>,
        space_id: Option<String>,
        deployment_id: Option<String>,
    ) -> Self {
        self.principal_id = principal_id;
        self.space_id = space_id;
        self.deployment_id = deployment_id;
        self
    }

    pub fn authorization(&self) -> Option<&str> {
        self.authorization
            .as_ref()
            .map(|value| value.expose().as_str())
    }

    pub fn principal_id(&self) -> Option<&str> {
        self.principal_id.as_deref()
    }

    pub fn space_id(&self) -> Option<&str> {
        self.space_id.as_deref()
    }

    pub fn deployment_id(&self) -> Option<&str> {
        self.deployment_id.as_deref()
    }

    pub fn is_present(&self) -> bool {
        self.authorization.is_some()
    }
}

impl fmt::Debug for PresentedCredential {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PresentedCredential")
            .field("present", &self.is_present())
            .field("principal_id", &self.principal_id)
            .field("space_id", &self.space_id)
            .field("deployment_id", &self.deployment_id)
            .finish()
    }
}

/// Turns transport credentials into an authoritative [`WriteContext`].
///
/// This is the only way a `WriteContext` may come into existence. Request JSON
/// is never deserialized into one, because a caller that could name its own
/// principal or space would be authorizing itself.
#[async_trait]
pub trait RequestAuthenticator: Send + Sync {
    async fn authenticate(
        &self,
        presented: &PresentedCredential,
    ) -> Result<WriteContext, WriterError>;
}

/// Refuses everything.
///
/// `serve` uses [`MountedTokenAuthenticator`] instead. This remains for tests
/// and for constructing a deliberately inert application — a service wired up
/// with no way to authenticate anyone should say so by refusing, not by being
/// indistinguishable from a working deployment right up until it was
/// exploited.
#[derive(Debug, Default)]
pub struct DenyAllAuthenticator;

#[async_trait]
impl RequestAuthenticator for DenyAllAuthenticator {
    async fn authenticate(
        &self,
        _presented: &PresentedCredential,
    ) -> Result<WriteContext, WriterError> {
        Err(WriterError::Unauthenticated)
    }
}

/// Authenticates the colocated Vworker and adopts the tenant identity it
/// asserts.
///
/// The two halves are deliberately separate checks. The mounted token answers
/// *is this the Vworker in my pod?*; the `x-valle-*` headers answer *on whose
/// behalf?*. Neither alone is enough: a token that leaked to another pod would
/// still fail the deployment check, and an identity header without the token
/// is just a string a stranger typed.
///
/// The token is read once at startup, never per request, and the deployment id
/// comes from the immutable configuration Valled mounted — not from the
/// request, which is what stops a valid token from being replayed into another
/// revision of the same service.
pub struct MountedTokenAuthenticator {
    token: MountedToken,
    deployment_id: Uuid,
}

impl fmt::Debug for MountedTokenAuthenticator {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MountedTokenAuthenticator")
            .field("deployment_id", &self.deployment_id)
            .field("token", &self.token)
            .finish()
    }
}

impl MountedTokenAuthenticator {
    pub fn new(token: MountedToken, deployment_id: Uuid) -> Self {
        Self {
            token,
            deployment_id,
        }
    }

    /// Reads the mounted token. A service whose token is missing, empty, or
    /// malformed fails here, before its listener exists.
    pub async fn load(
        path: impl AsRef<std::path::Path>,
        deployment_id: Uuid,
    ) -> Result<Self, AuthError> {
        Ok(Self::new(MountedToken::load(path).await?, deployment_id))
    }

    /// Reads the token from the path `SACT_AUTH_TOKEN_FILE` names, falling
    /// back to the standard container location.
    pub async fn load_from_environment(deployment_id: Uuid) -> Result<Self, AuthError> {
        Ok(Self::new(
            MountedToken::load_from_environment().await?,
            deployment_id,
        ))
    }

    /// The deployment this service will answer for. Exposed for diagnostics;
    /// it is already public in the mounted configuration.
    pub fn deployment_id(&self) -> Uuid {
        self.deployment_id
    }
}

#[async_trait]
impl RequestAuthenticator for MountedTokenAuthenticator {
    async fn authenticate(
        &self,
        presented: &PresentedCredential,
    ) -> Result<WriteContext, WriterError> {
        // 1. Prove the caller is the Vworker beside us. Everything below is
        //    only meaningful once this has passed.
        self.token
            .verify_bearer(presented.authorization())
            .map_err(|_| WriterError::Unauthenticated)?;

        // 2. Read the identity that Vworker authenticated upstream. A request
        //    with a valid token but no identity is a caller that has not said
        //    who it is acting for, which is not something to guess at.
        let (Some(principal_id), Some(space_id), Some(deployment_id)) = (
            presented.principal_id(),
            presented.space_id(),
            presented.deployment_id(),
        ) else {
            return Err(WriterError::Unauthenticated);
        };

        // 3. Require the presented deployment to be this immutable revision.
        //    A malformed value is a malformed credential (401); a well-formed
        //    one naming another deployment is a real authorization decision
        //    (403), and the two must not be conflated.
        let presented_deployment =
            Uuid::parse_str(deployment_id).map_err(|_| WriterError::Unauthenticated)?;
        if presented_deployment != self.deployment_id {
            return Err(WriterError::Forbidden);
        }

        // 4. Only now is it safe to build the authoritative context.
        let context = WriteContext {
            principal_id: principal_id.to_owned(),
            space_id: space_id.to_owned(),
            deployment_id: Some(self.deployment_id),
        };
        context
            .validate()
            .map_err(|_| WriterError::Unauthenticated)?;
        Ok(context)
    }
}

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

/// Opaque MinIO/S3 multipart state. It is persisted before a session is exposed
/// to the caller so any replica can issue later part URLs or finalize it.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreparedUpload {
    pub backend_upload_id: String,
    pub object_key: String,
    pub state: crate::UploadState,
    pub expires_at: DateTime<Utc>,
}

impl fmt::Debug for PreparedUpload {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PreparedUpload")
            .field("backend_upload_id", &"<redacted>")
            .field("object_key", &"<redacted>")
            .field("state", &self.state)
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

/// MinIO-facing lifecycle. Implementations own presigning, multipart completion,
/// incremental digest verification, format inspection, immutable publication,
/// and cleanup. No method accepts a complete object body.
#[async_trait]
pub trait ObjectUploadBackend: Send + Sync {
    /// Cheap reachability check used by the readiness probe. It must not
    /// mutate anything and must not be expensive enough to matter at the
    /// configured probe interval.
    async fn probe(&self) -> Result<(), BackendFailure>;

    async fn prepare(
        &self,
        upload_id: Uuid,
        context: &WriteContext,
        request: &BeginUpload,
    ) -> Result<PreparedUpload, BackendFailure>;

    /// Loads and authorizes durable multipart state. State lives outside the
    /// replica so a later part, completion, or abort may land on any replica.
    async fn prepared(
        &self,
        upload_id: Uuid,
        context: &WriteContext,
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

/// Projects an adapter failure onto the public error shape.
///
/// The adapter's own `code` and `message` are operator-facing: they may name a
/// bucket, an object key, or an S3 error code. Only the disposition crosses the
/// boundary.
impl From<BackendFailure> for ServiceError {
    fn from(failure: BackendFailure) -> Self {
        let detail = format!("{}: {}", failure.code, failure.message);
        if failure.code == "upload_not_found" {
            return ServiceError::not_found().with_private_detail(detail);
        }
        if failure.code == "idempotency_conflict" {
            return ServiceError::idempotency_conflict().with_private_detail(detail);
        }
        match failure.disposition {
            FailureDisposition::Retryable => {
                ServiceError::backend_unavailable().with_private_detail(detail)
            }
            FailureDisposition::Terminal => {
                ServiceError::invalid_request("the backend rejected the operation")
                    .with_private_detail(detail)
            }
            FailureDisposition::CommitUnknown => {
                ServiceError::commit_unknown().with_private_detail(detail)
            }
        }
    }
}
