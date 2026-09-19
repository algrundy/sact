//! Vreader's application layer.
//!
//! ```text
//! HTTP handler
//!     ↓ presented credential
//! authenticate ─▶ ReadContext
//!     ↓
//! validate request against the binding's configured bounds
//!     ↓
//! authorize (principal, space, binding)
//!     ↓
//! binding lookup in the pinned plan
//!     ↓
//! backend registry ─▶ adapter
//! ```
//!
//! A caller names a binding and a contract. It never names a bucket, a prefix,
//! a database, a query, or a connection.

use std::sync::Arc;

use async_trait::async_trait;
use sact_runtime::{
    NATIVE_SERVICE_PROTOCOL_VERSION, NativeServiceInvocation, NativeServiceResult, ProgressDetail,
    ProgressStage, ReadinessProbe, RequestId, ServiceError, ServiceRuntime,
};
use serde::Serialize;
use uuid::Uuid;

use valle_core::transport::PublishedOutput;

use crate::{
    AuditEvent, AuditRecorder, BackendRegistry, DownloadRequest, PresentedCredential,
    PresignedDownload, ReadContext, ReadInput, ReadOutput, ReadReceipt, ReadRequest, ReadState,
    ReaderAction, ReaderAuthorizer, ReaderError, ReaderPlan, RequestAuthenticator,
};

/// The runtime-facing description of this service. It names no binding, bucket,
/// or prefix.
#[derive(Debug, Clone, Serialize)]
pub struct ServiceDescription {
    pub service_id: String,
    pub deployment_id: Uuid,
    pub state: sact_runtime::LifecycleState,
    pub binding_count: usize,
    pub progress_ceiling: ProgressDetail,
    pub in_flight: usize,
    pub maximum_in_flight: u32,
}

/// Vreader's operations, independent of transport.
pub struct ReaderApplication {
    runtime: Arc<ServiceRuntime>,
    plan: Arc<ReaderPlan>,
    authenticator: Arc<dyn RequestAuthenticator>,
    authorizer: Arc<dyn ReaderAuthorizer>,
    audit: Arc<dyn AuditRecorder>,
    /// The MinIO range adapter and the ClickHouse query adapter plug in here.
    /// Until they do, reads are refused with `not_implemented` rather than
    /// pretending to have started.
    backends: Option<Arc<dyn BackendRegistry>>,
}

impl std::fmt::Debug for ReaderApplication {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ReaderApplication")
            .field("reader_id", &self.plan.reader_id)
            .field("backend_registry", &self.backends.is_some())
            .finish_non_exhaustive()
    }
}

impl ReaderApplication {
    pub fn new(
        runtime: Arc<ServiceRuntime>,
        plan: Arc<ReaderPlan>,
        authenticator: Arc<dyn RequestAuthenticator>,
        authorizer: Arc<dyn ReaderAuthorizer>,
        audit: Arc<dyn AuditRecorder>,
    ) -> Self {
        Self {
            runtime,
            plan,
            authenticator,
            authorizer,
            audit,
            backends: None,
        }
    }

    #[must_use]
    pub fn with_backends(mut self, backends: Arc<dyn BackendRegistry>) -> Self {
        self.backends = Some(backends);
        self
    }

    pub fn plan(&self) -> &ReaderPlan {
        &self.plan
    }

    pub fn describe(&self) -> ServiceDescription {
        ServiceDescription {
            service_id: self.runtime.identity.service_id.clone(),
            deployment_id: self.runtime.identity.deployment_id,
            state: self.runtime.lifecycle.state(),
            binding_count: self.plan.bindings.len(),
            progress_ceiling: self.runtime.progress.ceiling(),
            in_flight: self.runtime.in_flight(),
            maximum_in_flight: self.runtime.settings.maximum_in_flight,
        }
    }

    /// Verifies that every backend this deployment reads through is reachable.
    pub async fn check_backends(&self) -> Result<(), ServiceError> {
        let Some(registry) = &self.backends else {
            // Nothing to reach yet. A deployment with no adapter is still a
            // valid revision: it serves health and refuses work honestly.
            return Ok(());
        };
        for binding in self.plan.bindings.values() {
            registry
                .resolve(&binding.backend)?
                .probe()
                .await
                .map_err(ServiceError::from)?;
        }
        Ok(())
    }

    pub fn readiness_probe(self: &Arc<Self>) -> Arc<dyn ReadinessProbe> {
        Arc::new(ReaderReadiness {
            application: self.clone(),
        })
    }

    /// Executes a read against a pinned binding.
    pub async fn read(
        &self,
        presented: &PresentedCredential,
        request_id: RequestId,
        request: ReadRequest,
    ) -> Result<ReadReceipt, ServiceError> {
        let context = self.authenticator.authenticate(presented).await?;
        context.validate()?;
        request.validate()?;

        let binding = self.plan.binding(&request.binding_id)?;
        // The contract a caller names must be the one the binding was pinned
        // to. Otherwise a caller could read one dataset through another's
        // authorization.
        if binding.contract != request.contract {
            return Err(
                ServiceError::from(ReaderError::Forbidden).with_private_detail(format!(
                    "binding {} is pinned to a different contract",
                    request.binding_id
                )),
            );
        }
        if let Some(maximum) = binding.maximum_rows
            && request.maximum_rows.is_some_and(|rows| rows > maximum)
        {
            return Err(ServiceError::from(ReaderError::Invalid(
                "maximum_rows exceeds the limit configured for this binding".into(),
            )));
        }

        let operation_id = Uuid::now_v7();
        if let Err(error) = self
            .authorizer
            .authorize(&context, ReaderAction::Read(&request))
            .await
        {
            self.record(&context, operation_id, "read", "denied").await;
            return Err(error.into());
        }

        let detail = self.runtime.progress.effective_detail(request.progress);
        self.runtime
            .progress
            .lifecycle(detail, request_id, operation_id, ProgressStage::Accepted);

        let Some(registry) = &self.backends else {
            self.runtime.progress.lifecycle(
                detail,
                request_id,
                operation_id,
                ProgressStage::Failed,
            );
            self.record(&context, operation_id, "read", "unavailable")
                .await;
            return Err(ServiceError::not_implemented()
                .with_private_detail("no read adapter is wired into this build"));
        };

        let backend = registry.resolve(&binding.backend)?;
        self.runtime
            .progress
            .lifecycle(detail, request_id, operation_id, ProgressStage::Reading);

        let read = backend
            .read(&context, operation_id, &request, binding)
            .await?;
        self.runtime
            .progress
            .lifecycle(detail, request_id, operation_id, ProgressStage::Complete);
        self.record(&context, operation_id, "read", "complete")
            .await;

        Ok(ReadReceipt {
            read_id: operation_id,
            state: ReadState::Complete,
            output: Some(read.output),
            completed_at: Some(chrono::Utc::now()),
        })
    }

    /// Executes one generic native-service invocation.
    ///
    /// This is the fixed `/v1/invoke` contract every Sact service answers, and
    /// it exists so a Vworker never has to know that *this* service reads. The
    /// translation is deliberately thin: it turns the generic shape into an
    /// ordinary [`ReadRequest`] and calls [`ReaderApplication::read`], so the
    /// pinned-plan authorization, the contract check, and the binding's row
    /// ceiling all still run exactly as they do for a direct caller. Nothing
    /// here is a second, weaker way in.
    pub async fn invoke(
        &self,
        presented: &PresentedCredential,
        request_id: RequestId,
        invocation: NativeServiceInvocation,
    ) -> Result<NativeServiceResult, ServiceError> {
        invocation.validate().map_err(|error| {
            ServiceError::invalid_request("the invocation document is not valid")
                .with_private_detail(error)
        })?;
        // A read turns one immutable reference into another. More than one
        // input has no defined meaning here, and guessing at one would be a
        // worse answer than saying so.
        let [input] = invocation.inputs.as_slice() else {
            return Err(ServiceError::invalid_request(
                "a read invocation takes exactly one input",
            ));
        };

        let receipt = self
            .read(
                presented,
                request_id,
                ReadRequest {
                    binding_id: invocation.binding_id.clone(),
                    contract: input.contract.clone(),
                    input: ReadInput::Object {
                        object: input.object.clone(),
                        range: None,
                    },
                    // The binding's own ceiling applies; the invocation
                    // carries no dial a caller could turn.
                    maximum_rows: None,
                    cursor: None,
                    progress: ProgressDetail::Disabled,
                },
            )
            .await?;

        let output = receipt.output.ok_or_else(|| {
            ServiceError::internal()
                .with_private_detail("a completed read produced no output reference")
        })?;
        // A page's `next_cursor` has nowhere to go in the generic contract.
        // Cursor-driven paging stays on `/v1/reads`, where a caller can carry
        // the cursor between calls; an orchestrated job reads one bounded page.
        let (object, emitted_records) = match output {
            ReadOutput::Object { object } => (object, 0),
            ReadOutput::Page { object, rows, .. } => (object, rows),
        };
        Ok(NativeServiceResult {
            schema_version: NATIVE_SERVICE_PROTOCOL_VERSION,
            outputs: vec![PublishedOutput {
                contract: input.contract.clone(),
                object,
                emitted_records,
            }],
        })
    }

    /// Authorizes an immutable object against a pinned MinIO route and returns
    /// a short-lived URL. The service never proxies the object body.
    pub async fn download(
        &self,
        presented: &PresentedCredential,
        request_id: RequestId,
        request: DownloadRequest,
    ) -> Result<PresignedDownload, ServiceError> {
        let context = self.authenticator.authenticate(presented).await?;
        context.validate()?;
        request.validate()?;
        let binding = self.plan.binding(&request.binding_id)?;
        if binding.contract != request.contract {
            return Err(
                ServiceError::from(ReaderError::Forbidden).with_private_detail(format!(
                    "binding {} is pinned to a different contract",
                    request.binding_id
                )),
            );
        }
        if request.object.size_bytes() > binding.maximum_result_bytes {
            return Err(ReaderError::ResultTooLarge.into());
        }
        if let Err(error) = self
            .authorizer
            .authorize(&context, ReaderAction::AuthorizeDownload(&request))
            .await
        {
            let operation_id = Uuid::now_v7();
            self.record(&context, operation_id, "authorize_download", "denied")
                .await;
            return Err(error.into());
        }

        let operation_id = Uuid::now_v7();
        let detail = self.runtime.progress.effective_detail(request.progress);
        self.runtime
            .progress
            .lifecycle(detail, request_id, operation_id, ProgressStage::Accepted);
        let registry = self.backends.as_ref().ok_or_else(|| {
            ServiceError::not_implemented()
                .with_private_detail("no read adapter is wired into this build")
        })?;
        let backend = registry.resolve(&binding.backend)?;
        let download = backend
            .presign_download(&context, operation_id, &request, binding)
            .await?;
        self.runtime
            .progress
            .lifecycle(detail, request_id, operation_id, ProgressStage::Complete);
        self.record(&context, operation_id, "authorize_download", "complete")
            .await;
        Ok(download)
    }

    async fn record(&self, context: &ReadContext, read_id: Uuid, action: &str, outcome: &str) {
        let event = AuditEvent {
            event_id: Uuid::now_v7(),
            principal_id: context.principal_id.clone(),
            space_id: context.space_id.clone(),
            deployment_id: context.deployment_id,
            read_id,
            action: action.to_owned(),
            outcome: outcome.to_owned(),
            occurred_at: chrono::Utc::now(),
        };
        if let Err(error) = self.audit.record(event).await {
            tracing::error!(%read_id, action, outcome, %error, "audit record failed");
        }
    }
}

struct ReaderReadiness {
    application: Arc<ReaderApplication>,
}

#[async_trait]
impl ReadinessProbe for ReaderReadiness {
    async fn check(&self) -> Result<(), ServiceError> {
        self.application.check_backends().await
    }
}

/// An audit recorder that writes to the process log, so a service is never
/// started without auditing at all.
#[derive(Debug, Default)]
pub struct TracingAuditRecorder;

#[async_trait]
impl AuditRecorder for TracingAuditRecorder {
    async fn record(&self, event: AuditEvent) -> Result<(), ReaderError> {
        tracing::info!(
            event_id = %event.event_id,
            principal_id = %event.principal_id,
            space_id = %event.space_id,
            read_id = %event.read_id,
            action = %event.action,
            outcome = %event.outcome,
            "audit"
        );
        Ok(())
    }
}

/// Authorizes strictly against the pinned plan: does this binding exist in this
/// deployment? Principal and space checks belong to the VGate-backed authorizer
/// that replaces it.
#[derive(Debug)]
pub struct PlanAuthorizer {
    plan: Arc<ReaderPlan>,
}

impl PlanAuthorizer {
    pub fn new(plan: Arc<ReaderPlan>) -> Self {
        Self { plan }
    }
}

#[async_trait]
impl ReaderAuthorizer for PlanAuthorizer {
    async fn authorize(
        &self,
        _context: &ReadContext,
        action: ReaderAction<'_>,
    ) -> Result<(), ReaderError> {
        match action {
            ReaderAction::Read(request) => self.plan.binding(&request.binding_id).map(|_| ()),
            ReaderAction::AuthorizeDownload(request) => {
                self.plan.binding(&request.binding_id).map(|_| ())
            }
            ReaderAction::ReadStatus { .. } => Ok(()),
        }
    }
}
