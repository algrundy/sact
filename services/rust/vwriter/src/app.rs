//! Vwriter's application layer.
//!
//! This is where an authenticated request becomes work:
//!
//! ```text
//! HTTP handler
//!     ↓ presented credential
//! authenticate ─▶ WriteContext
//!     ↓
//! validate request against the configured limits
//!     ↓
//! authorize (principal, space, binding)
//!     ↓
//! binding lookup in the pinned plan
//!     ↓
//! backend adapter
//! ```
//!
//! No step here knows it is being driven over HTTP, and no HTTP handler knows
//! there is a MinIO SDK underneath. That separation is what makes a second
//! transport — NATS, for Vworker — a matter of adding a caller.

use std::sync::Arc;

use async_trait::async_trait;
use sact_runtime::{
    ProgressDetail, ProgressStage, ReadinessProbe, RequestId, ServiceError, ServiceRuntime,
};
use serde::Serialize;
use uuid::Uuid;

use crate::{
    AuditEvent, AuditRecorder, BeginUpload, FinalizeUpload, ObjectUploadBackend,
    PresentedCredential, PresignedPart, RequestAuthenticator, StoredObject, UploadSession,
    WriteContext, WriterAction, WriterAuthorizer, WriterError, WriterPlan,
};

/// The runtime-facing description of this service. Everything in it is already
/// known to anyone who can reach the port; it names no binding, bucket, or
/// prefix.
#[derive(Debug, Clone, Serialize)]
pub struct ServiceDescription {
    pub service_id: String,
    pub deployment_id: Uuid,
    pub state: sact_runtime::LifecycleState,
    pub accepts_uploads: bool,
    pub binding_count: usize,
    pub progress_ceiling: ProgressDetail,
    pub in_flight: usize,
    pub maximum_in_flight: u32,
}

/// Vwriter's operations, independent of transport.
pub struct WriterApplication {
    runtime: Arc<ServiceRuntime>,
    plan: Arc<WriterPlan>,
    authenticator: Arc<dyn RequestAuthenticator>,
    authorizer: Arc<dyn WriterAuthorizer>,
    audit: Arc<dyn AuditRecorder>,
    /// The MinIO multipart adapter plugs in here. Until it does, upload
    /// operations are refused with `not_implemented` rather than pretending to
    /// have started.
    uploads: Option<Arc<dyn ObjectUploadBackend>>,
}

impl std::fmt::Debug for WriterApplication {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("WriterApplication")
            .field("writer_id", &self.plan.writer_id)
            .field("upload_adapter", &self.uploads.is_some())
            .finish_non_exhaustive()
    }
}

impl WriterApplication {
    pub fn new(
        runtime: Arc<ServiceRuntime>,
        plan: Arc<WriterPlan>,
        authenticator: Arc<dyn RequestAuthenticator>,
        authorizer: Arc<dyn WriterAuthorizer>,
        audit: Arc<dyn AuditRecorder>,
    ) -> Self {
        Self {
            runtime,
            plan,
            authenticator,
            authorizer,
            audit,
            uploads: None,
        }
    }

    #[must_use]
    pub fn with_upload_backend(mut self, backend: Arc<dyn ObjectUploadBackend>) -> Self {
        self.uploads = Some(backend);
        self
    }

    pub fn plan(&self) -> &WriterPlan {
        &self.plan
    }

    pub fn describe(&self) -> ServiceDescription {
        ServiceDescription {
            service_id: self.runtime.identity.service_id.clone(),
            deployment_id: self.runtime.identity.deployment_id,
            state: self.runtime.lifecycle.state(),
            accepts_uploads: self.plan.upload.is_some(),
            binding_count: self.plan.bindings.len(),
            progress_ceiling: self.runtime.progress.ceiling(),
            in_flight: self.runtime.in_flight(),
            maximum_in_flight: self.runtime.settings.maximum_in_flight,
        }
    }

    /// Verifies that the backends this deployment needs are usable.
    pub async fn check_backends(&self) -> Result<(), ServiceError> {
        match &self.uploads {
            Some(backend) => backend.probe().await.map_err(ServiceError::from),
            // Nothing to reach yet. A deployment with no adapter is still a
            // valid revision: it serves health and refuses work honestly.
            None => Ok(()),
        }
    }

    pub fn readiness_probe(self: &Arc<Self>) -> Arc<dyn ReadinessProbe> {
        Arc::new(WriterReadiness {
            application: self.clone(),
        })
    }

    /// Begins a multipart upload.
    ///
    /// The caller supplies a filename, a size, and an idempotency key. It does
    /// not — and cannot — supply a bucket, a prefix, a connection, or an
    /// endpoint: those come from the plan.
    pub async fn begin_upload(
        &self,
        presented: &PresentedCredential,
        request_id: RequestId,
        request: BeginUpload,
    ) -> Result<UploadSession, ServiceError> {
        let context = self.authenticator.authenticate(presented).await?;
        context.validate()?;

        let upload = self
            .plan
            .upload
            .as_ref()
            .ok_or(WriterError::Forbidden)
            .map_err(|error| {
                ServiceError::from(error)
                    .with_private_detail("this deployment configures no upload destination")
            })?;
        request.validate(upload.maximum_bytes)?;

        // Stable per authenticated principal, deployment, and idempotency key.
        // This lets the MinIO-backed session record coordinate begin requests
        // across replicas without putting a second database in the data path.
        let operation_id = upload_id(
            self.plan.deployment_id,
            &self.plan.writer_id,
            &context,
            &request.idempotency_key,
        );
        if let Err(error) = self
            .authorizer
            .authorize(&context, WriterAction::BeginUpload(&request))
            .await
        {
            // An authorization decision is audited whether or not it succeeds,
            // and whether or not any durable state changed.
            self.record(&context, operation_id, "begin_upload", "denied")
                .await;
            return Err(error.into());
        }

        let detail = self.runtime.progress.effective_detail(request.progress);
        self.runtime
            .progress
            .lifecycle(detail, request_id, operation_id, ProgressStage::Accepted);

        let Some(backend) = &self.uploads else {
            self.runtime.progress.lifecycle(
                detail,
                request_id,
                operation_id,
                ProgressStage::Failed,
            );
            self.record(&context, operation_id, "begin_upload", "unavailable")
                .await;
            return Err(ServiceError::not_implemented()
                .with_private_detail("no object upload adapter is wired into this build"));
        };

        // The prepared multipart state stays inside the service. Its object key
        // and backend upload id are never returned to the caller.
        let prepared = backend.prepare(operation_id, &context, &request).await?;
        self.runtime
            .progress
            .lifecycle(detail, request_id, operation_id, ProgressStage::Preparing);
        self.record(&context, operation_id, "begin_upload", "accepted")
            .await;

        Ok(UploadSession {
            upload_id: operation_id,
            state: prepared.state,
            part_size_bytes: upload.part_bytes,
            expires_at: prepared.expires_at,
        })
    }

    /// Issues a short-lived URL for exactly one part of an existing upload.
    pub async fn authorize_part(
        &self,
        presented: &PresentedCredential,
        request_id: RequestId,
        upload_id: Uuid,
        part_number: u32,
    ) -> Result<PresignedPart, ServiceError> {
        if part_number == 0 {
            return Err(ServiceError::invalid_request(
                "upload part numbers start at one",
            ));
        }
        let context = self.authenticator.authenticate(presented).await?;
        context.validate()?;
        self.authorizer
            .authorize(
                &context,
                WriterAction::AuthorizeUploadPart {
                    upload_id,
                    part_number,
                },
            )
            .await?;
        let backend = self.upload_backend()?;
        let prepared = backend.prepared(upload_id, &context).await?;
        let part = backend
            .presign_part(upload_id, &prepared, part_number)
            .await?;
        self.runtime.progress.lifecycle(
            self.runtime.progress.ceiling(),
            request_id,
            upload_id,
            ProgressStage::Uploading,
        );
        self.record(&context, upload_id, "authorize_upload_part", "complete")
            .await;
        Ok(part)
    }

    /// Completes the multipart object, verifies it without buffering it, and
    /// publishes the content-addressed immutable object.
    pub async fn finalize_upload(
        &self,
        presented: &PresentedCredential,
        request_id: RequestId,
        request: FinalizeUpload,
    ) -> Result<StoredObject, ServiceError> {
        request.validate()?;
        let context = self.authenticator.authenticate(presented).await?;
        context.validate()?;
        self.authorizer
            .authorize(
                &context,
                WriterAction::FinalizeUpload {
                    upload_id: request.upload_id,
                },
            )
            .await?;
        let backend = self.upload_backend()?;
        let prepared = backend.prepared(request.upload_id, &context).await?;
        self.runtime.progress.lifecycle(
            self.runtime.progress.ceiling(),
            request_id,
            request.upload_id,
            ProgressStage::Committing,
        );
        let object = backend
            .complete(request.upload_id, &prepared, &request.parts)
            .await?;
        self.runtime.progress.lifecycle(
            self.runtime.progress.ceiling(),
            request_id,
            request.upload_id,
            ProgressStage::Complete,
        );
        self.record(&context, request.upload_id, "finalize_upload", "complete")
            .await;
        Ok(object)
    }

    /// Idempotently aborts an unfinished upload. Already-published immutable
    /// objects are never deleted by this operation.
    pub async fn abort_upload(
        &self,
        presented: &PresentedCredential,
        upload_id: Uuid,
    ) -> Result<(), ServiceError> {
        let context = self.authenticator.authenticate(presented).await?;
        context.validate()?;
        self.authorizer
            .authorize(&context, WriterAction::AbortUpload { upload_id })
            .await?;
        let backend = self.upload_backend()?;
        let prepared = backend.prepared(upload_id, &context).await?;
        backend.abort(upload_id, &prepared).await?;
        self.record(&context, upload_id, "abort_upload", "complete")
            .await;
        Ok(())
    }

    fn upload_backend(&self) -> Result<&Arc<dyn ObjectUploadBackend>, ServiceError> {
        self.uploads.as_ref().ok_or_else(|| {
            ServiceError::not_implemented()
                .with_private_detail("no object upload adapter is wired into this build")
        })
    }

    /// Records an audit event. Audit is mandatory, so a failure here is logged
    /// loudly — but it is logged against the request, not returned as though
    /// the caller had done something wrong.
    async fn record(&self, context: &WriteContext, work_id: Uuid, action: &str, outcome: &str) {
        let event = AuditEvent {
            event_id: Uuid::now_v7(),
            principal_id: context.principal_id.clone(),
            space_id: context.space_id.clone(),
            deployment_id: context.deployment_id,
            work_id,
            action: action.to_owned(),
            outcome: outcome.to_owned(),
            occurred_at: chrono::Utc::now(),
        };
        if let Err(error) = self.audit.record(event).await {
            tracing::error!(%work_id, action, outcome, %error, "audit record failed");
        }
    }
}

fn upload_id(
    deployment_id: Uuid,
    writer_id: &str,
    context: &WriteContext,
    idempotency_key: &str,
) -> Uuid {
    let mut hasher = blake3::Hasher::new();
    for value in [
        deployment_id.as_bytes().as_slice(),
        writer_id.as_bytes(),
        context.principal_id.as_bytes(),
        context.space_id.as_bytes(),
        idempotency_key.as_bytes(),
    ] {
        hasher.update(&(value.len() as u64).to_be_bytes());
        hasher.update(value);
    }
    let digest = hasher.finalize();
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&digest.as_bytes()[..16]);
    // Mark it as an RFC 9562 UUIDv8 so it cannot be confused with a random or
    // time-ordered identifier.
    bytes[6] = (bytes[6] & 0x0f) | 0x80;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upload_identity_is_stable_but_scoped_to_the_authenticated_context() {
        let deployment = Uuid::nil();
        let first = WriteContext {
            principal_id: "principal-a".into(),
            space_id: "space-a".into(),
            deployment_id: Some(deployment),
        };
        let second = WriteContext {
            principal_id: "principal-b".into(),
            ..first.clone()
        };
        assert_eq!(
            upload_id(deployment, "writer", &first, "request-1"),
            upload_id(deployment, "writer", &first, "request-1")
        );
        assert_ne!(
            upload_id(deployment, "writer", &first, "request-1"),
            upload_id(deployment, "writer", &second, "request-1")
        );
    }
}

struct WriterReadiness {
    application: Arc<WriterApplication>,
}

#[async_trait]
impl ReadinessProbe for WriterReadiness {
    async fn check(&self) -> Result<(), ServiceError> {
        self.application.check_backends().await
    }
}

/// An audit recorder that writes to the process log.
///
/// It exists so a service is never started without auditing at all. The durable
/// PostgreSQL recorder replaces it.
#[derive(Debug, Default)]
pub struct TracingAuditRecorder;

#[async_trait]
impl AuditRecorder for TracingAuditRecorder {
    async fn record(&self, event: AuditEvent) -> Result<(), WriterError> {
        tracing::info!(
            event_id = %event.event_id,
            principal_id = %event.principal_id,
            space_id = %event.space_id,
            work_id = %event.work_id,
            action = %event.action,
            outcome = %event.outcome,
            "audit"
        );
        Ok(())
    }
}

/// Authorizes strictly against the pinned plan.
///
/// It answers the one question the plan can answer on its own: does this
/// binding exist in this deployment? Principal and space checks belong to the
/// VGate-backed authorizer that replaces it.
#[derive(Debug)]
pub struct PlanAuthorizer {
    plan: Arc<WriterPlan>,
}

impl PlanAuthorizer {
    pub fn new(plan: Arc<WriterPlan>) -> Self {
        Self { plan }
    }
}

#[async_trait]
impl WriterAuthorizer for PlanAuthorizer {
    async fn authorize(
        &self,
        _context: &WriteContext,
        action: WriterAction<'_>,
    ) -> Result<(), WriterError> {
        match action {
            WriterAction::BeginUpload(_) => self
                .plan
                .upload
                .as_ref()
                .map(|_| ())
                .ok_or(WriterError::Forbidden),
            WriterAction::SubmitBatch(request) => {
                self.plan.binding(&request.binding_id).map(|_| ())
            }
            WriterAction::AuthorizeUploadPart { .. }
            | WriterAction::FinalizeUpload { .. }
            | WriterAction::AbortUpload { .. }
            | WriterAction::ReadStatus { .. } => Ok(()),
        }
    }
}
