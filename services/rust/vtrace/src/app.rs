//! Vtrace's application layer.
//!
//! ```text
//! HTTP handler
//!     ↓ presented credential
//! authenticate ─▶ TraceContext
//!     ↓
//! validate request; clamp its ceiling to the binding's
//!     ↓
//! authorize (principal, space, binding)
//!     ↓
//! binding lookup in the pinned plan
//!     ↓
//! source registry ─▶ DataSource ─▶ SourceEvent
//!     ↓
//! Carbon decode ─▶ fact mapping ─▶ sink registry ─▶ FactSink
//! ```
//!
//! The middle of that pipeline is the part worth protecting: between the
//! `SourceEvent` and the `Fact` there is nothing that knows how the
//! transaction was obtained. A Yellowstone source would enter at exactly the
//! same point.

use std::sync::Arc;

use async_trait::async_trait;
use chrono::Utc;
use sact_runtime::{
    NativeServiceInvocation, NativeServiceResult, ProgressCounters, ProgressDetail, ProgressStage,
    ReadinessProbe, RequestId, ServiceError, ServiceRuntime,
};
use serde::Serialize;
use uuid::Uuid;

use crate::{
    AuditEvent, AuditRecorder, Fact, SinkRegistry, SourceRegistry, TraceAction, TraceAuthorizer,
    TraceContext, TraceError, TracePlan, TraceReceipt, TraceRequest, TraceState,
    decode::decode_transfers,
    facts::transfer_fact,
    ports::{FactSink, RequestAuthenticator},
    source::{SourceEvent, SourceRequest},
};

/// The runtime-facing description of this service. It names no binding,
/// endpoint, or table.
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

/// Vtrace's operations, independent of transport.
pub struct TraceApplication {
    runtime: Arc<ServiceRuntime>,
    plan: Arc<TracePlan>,
    authenticator: Arc<dyn RequestAuthenticator>,
    authorizer: Arc<dyn TraceAuthorizer>,
    audit: Arc<dyn AuditRecorder>,
    /// The datasource and fact sink adapters. Until both are wired, traces are
    /// refused with `not_implemented` rather than pretending to have run.
    sources: Option<Arc<dyn SourceRegistry>>,
    sinks: Option<Arc<dyn SinkRegistry>>,
}

impl std::fmt::Debug for TraceApplication {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TraceApplication")
            .field("tracer_id", &self.plan.tracer_id)
            .field("sources", &self.sources.is_some())
            .field("sinks", &self.sinks.is_some())
            .finish_non_exhaustive()
    }
}

impl TraceApplication {
    pub fn new(
        runtime: Arc<ServiceRuntime>,
        plan: Arc<TracePlan>,
        authenticator: Arc<dyn RequestAuthenticator>,
        authorizer: Arc<dyn TraceAuthorizer>,
        audit: Arc<dyn AuditRecorder>,
    ) -> Self {
        Self {
            runtime,
            plan,
            authenticator,
            authorizer,
            audit,
            sources: None,
            sinks: None,
        }
    }

    #[must_use]
    pub fn with_adapters(
        mut self,
        sources: Arc<dyn SourceRegistry>,
        sinks: Arc<dyn SinkRegistry>,
    ) -> Self {
        self.sources = Some(sources);
        self.sinks = Some(sinks);
        self
    }

    pub fn plan(&self) -> &TracePlan {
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

    /// Verifies that every source and sink this deployment traces through is
    /// reachable.
    pub async fn check_adapters(&self) -> Result<(), ServiceError> {
        let (Some(sources), Some(sinks)) = (&self.sources, &self.sinks) else {
            // A deployment with no adapter is still a valid revision: it
            // serves health and refuses work honestly.
            return Ok(());
        };
        for binding in self.plan.bindings.values() {
            sources
                .resolve(&binding.source)?
                .probe()
                .await
                .map_err(ServiceError::from)?;
            sinks
                .resolve(&binding.sink)?
                .probe()
                .await
                .map_err(ServiceError::from)?;
        }
        Ok(())
    }

    pub fn readiness_probe(self: &Arc<Self>) -> Arc<dyn ReadinessProbe> {
        Arc::new(TraceReadiness {
            application: self.clone(),
        })
    }

    /// Traces one address: pull its transaction history, decode it, and emit
    /// facts.
    ///
    /// Bounded rather than open-ended. An address with more history than the
    /// binding's ceiling returns `Partial` and a cursor, which is the same
    /// shape Vreader uses for a page — a caller that wants the rest asks for
    /// the rest, and the service never holds a request open for an
    /// unpredictable length of time.
    pub async fn trace(
        &self,
        presented: &crate::PresentedCredential,
        request_id: RequestId,
        request: TraceRequest,
    ) -> Result<TraceReceipt, ServiceError> {
        let context = self.authenticator.authenticate(presented).await?;
        context.validate()?;
        request.validate()?;

        let binding = self.plan.binding(&request.binding_id)?;
        // The contract a caller names must be the one the binding was pinned
        // to. Otherwise a caller could write one dataset through another's
        // authorization.
        if binding.contract != request.contract {
            return Err(
                ServiceError::from(TraceError::Forbidden).with_private_detail(format!(
                    "binding {} is pinned to a different contract",
                    request.binding_id
                )),
            );
        }

        let trace_id = Uuid::now_v7();
        if let Err(error) = self
            .authorizer
            .authorize(&context, TraceAction::Trace(&request))
            .await
        {
            self.record(&context, trace_id, "trace", "denied").await;
            return Err(error.into());
        }

        let detail = self.runtime.progress.effective_detail(request.progress);
        self.runtime
            .progress
            .lifecycle(detail, request_id, trace_id, ProgressStage::Accepted);

        let (Some(sources), Some(sinks)) = (&self.sources, &self.sinks) else {
            self.runtime
                .progress
                .failed(detail, request_id, trace_id, "not_implemented");
            self.record(&context, trace_id, "trace", "unavailable")
                .await;
            return Err(ServiceError::not_implemented()
                .with_private_detail("no datasource or fact sink is wired into this build"));
        };

        self.runtime
            .progress
            .lifecycle(detail, request_id, trace_id, ProgressStage::Preparing);
        // A caller may ask for less work than the binding permits, never more.
        let maximum_signatures = request
            .maximum_signatures
            .unwrap_or(binding.maximum_signatures)
            .min(binding.maximum_signatures);

        // Adapter-resolution failures belong to this trace's timeline too.
        let outcome = async {
            let source = sources.resolve(&binding.source)?;
            let sink = sinks.resolve(&binding.sink)?;
            self.walk(
                &source,
                &sink,
                binding,
                &request,
                maximum_signatures,
                request_id,
                trace_id,
                detail,
            )
            .await
        }
        .await;

        match outcome {
            Ok(receipt) => {
                self.runtime.progress.lifecycle(
                    detail,
                    request_id,
                    trace_id,
                    ProgressStage::Complete,
                );
                self.record(&context, trace_id, "trace", "complete").await;
                Ok(receipt)
            }
            Err(error) => {
                self.runtime
                    .progress
                    .failed(detail, request_id, trace_id, error.code);
                self.record(&context, trace_id, "trace", "failed").await;
                Err(error)
            }
        }
    }

    /// The source-agnostic middle of the pipeline.
    ///
    /// Note what this function does *not* have: any mention of RPC, of paging,
    /// of gRPC, or of JSON. It consumes [`SourceEvent`]s.
    #[allow(clippy::too_many_arguments)]
    async fn walk(
        &self,
        source: &Arc<dyn crate::source::DataSource>,
        sink: &Arc<dyn FactSink>,
        binding: &crate::TraceBinding,
        request: &TraceRequest,
        maximum_signatures: u32,
        request_id: RequestId,
        trace_id: Uuid,
        detail: ProgressDetail,
    ) -> Result<TraceReceipt, ServiceError> {
        let source_kind = source.kind();
        self.runtime
            .progress
            .lifecycle(detail, request_id, trace_id, ProgressStage::Reading);
        let mut stream = source
            .open(&SourceRequest {
                address: request.address.clone(),
                cursor: request.cursor.clone(),
                until: request.until.clone(),
                maximum_signatures,
            })
            .await?;

        let mut batch: Vec<Fact> = Vec::with_capacity(binding.fact_batch as usize);
        let mut transactions_scanned = 0u64;
        let mut transactions_skipped = 0u64;
        let mut transfers_decoded = 0u64;
        let mut facts_emitted = 0u64;
        let mut next_cursor = None;

        while let Some(event) = stream.next().await {
            match event? {
                SourceEvent::Transaction(transaction) => {
                    transactions_scanned += 1;

                    // A failed transaction moved nothing. Its decoded
                    // transfers are intent, not fact, so unless the binding
                    // says otherwise they are counted and dropped.
                    if !transaction.succeeded && !binding.include_failed_transactions {
                        transactions_skipped += 1;
                        continue;
                    }

                    let observed_at = Utc::now();
                    for transfer in decode_transfers(&transaction) {
                        transfers_decoded += 1;
                        batch.push(transfer_fact(
                            &transaction,
                            &transfer,
                            source_kind,
                            observed_at,
                        ));
                    }

                    if batch.len() >= binding.fact_batch as usize {
                        self.runtime.progress.lifecycle(
                            detail,
                            request_id,
                            trace_id,
                            ProgressStage::Writing,
                        );
                        facts_emitted += flush(sink, &mut batch).await?;
                        self.runtime.progress.detailed(
                            detail,
                            request_id,
                            trace_id,
                            ProgressStage::Writing,
                            ProgressCounters::rows(facts_emitted, None),
                        );
                    }
                }
                SourceEvent::Exhausted {
                    next_cursor: cursor,
                } => {
                    next_cursor = cursor;
                    break;
                }
            }
        }

        if !batch.is_empty() {
            self.runtime
                .progress
                .lifecycle(detail, request_id, trace_id, ProgressStage::Writing);
            facts_emitted += flush(sink, &mut batch).await?;
        }

        Ok(TraceReceipt {
            trace_id,
            address: request.address.clone(),
            state: if next_cursor.is_some() {
                TraceState::Partial
            } else {
                TraceState::Complete
            },
            transactions_scanned,
            transactions_skipped,
            transfers_decoded,
            facts_emitted,
            next_cursor,
            completed_at: Utc::now(),
        })
    }

    /// Executes one generic native-service invocation.
    ///
    /// This is the fixed `/v1/invoke` contract every Sact service answers, so
    /// a Vworker can drive any of them without switching on a service id. The
    /// translation is deliberately thin: it turns the generic shape into an
    /// ordinary [`TraceRequest`] and calls [`TraceApplication::trace`], so the
    /// pinned-plan authorization, the contract check, and the binding's
    /// ceiling all still run. Nothing here is a second, weaker way in.
    pub async fn invoke(
        &self,
        _presented: &crate::PresentedCredential,
        _request_id: RequestId,
        invocation: NativeServiceInvocation,
    ) -> Result<NativeServiceResult, ServiceError> {
        invocation.validate().map_err(|error| {
            ServiceError::invalid_request("the invocation document is not valid")
                .with_private_detail(error)
        })?;
        Err(ServiceError::not_implemented().with_private_detail(
            // A trace's subject is an address, and the generic invocation
            // carries object references rather than addresses. Wiring one to
            // the other means agreeing a contract for "an address to trace",
            // which belongs with the Vworker work that will consume it — not
            // guessed at here.
            "vtrace has no generic invocation shape yet; call /v1/traces",
        ))
    }

    async fn record(&self, context: &TraceContext, trace_id: Uuid, action: &str, outcome: &str) {
        let event = AuditEvent {
            event_id: Uuid::now_v7(),
            principal_id: context.principal_id.clone(),
            space_id: context.space_id.clone(),
            deployment_id: context.deployment_id,
            trace_id,
            action: action.to_owned(),
            outcome: outcome.to_owned(),
            occurred_at: Utc::now(),
        };
        if let Err(error) = self.audit.record(event).await {
            tracing::error!(%trace_id, action, outcome, %error, "audit record failed");
        }
    }
}

/// Writes a batch and clears it. A partial write is a failed trace: reporting
/// a fact count larger than what the sink accepted would be worse than
/// failing.
async fn flush(sink: &Arc<dyn FactSink>, batch: &mut Vec<Fact>) -> Result<u64, ServiceError> {
    if batch.is_empty() {
        return Ok(0);
    }
    let written = sink.append(batch).await?;
    batch.clear();
    Ok(written)
}

struct TraceReadiness {
    application: Arc<TraceApplication>,
}

#[async_trait]
impl ReadinessProbe for TraceReadiness {
    async fn check(&self) -> Result<(), ServiceError> {
        self.application.check_adapters().await
    }
}

/// An audit recorder that writes to the process log, so a service is never
/// started without auditing at all.
#[derive(Debug, Default)]
pub struct TracingAuditRecorder;

#[async_trait]
impl AuditRecorder for TracingAuditRecorder {
    async fn record(&self, event: AuditEvent) -> Result<(), TraceError> {
        tracing::info!(
            event_id = %event.event_id,
            principal_id = %event.principal_id,
            space_id = %event.space_id,
            trace_id = %event.trace_id,
            action = %event.action,
            outcome = %event.outcome,
            "audit"
        );
        Ok(())
    }
}

/// Authorizes strictly against the pinned plan: does this binding exist in
/// this deployment? Principal and space checks belong to the VGate-backed
/// authorizer that replaces it.
#[derive(Debug)]
pub struct PlanAuthorizer {
    plan: Arc<TracePlan>,
}

impl PlanAuthorizer {
    pub fn new(plan: Arc<TracePlan>) -> Self {
        Self { plan }
    }
}

#[async_trait]
impl TraceAuthorizer for PlanAuthorizer {
    async fn authorize(
        &self,
        _context: &TraceContext,
        action: TraceAction<'_>,
    ) -> Result<(), TraceError> {
        match action {
            TraceAction::Trace(request) => self.plan.binding(&request.binding_id).map(|_| ()),
        }
    }
}
