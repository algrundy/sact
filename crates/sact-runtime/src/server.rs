//! The HTTP surface and the shutdown behavior shared by every Sact service.
//!
//! A service supplies its own routes and a readiness probe. The runtime adds,
//! in order from the outside in:
//!
//! 1. **request id** — one per request, echoed in `x-request-id`, stamped into
//!    every error body, and used as the correlation key for the private log
//!    line that explains a public failure;
//! 2. **deadline** — `request_timeout_seconds`, covering the wait for capacity
//!    as well as the handler itself;
//! 3. **admission** — the `maximum_in_flight` semaphore, which also refuses new
//!    work once a drain has begun.
//!
//! Health routes sit outside the deadline and admission layers: a saturated or
//! draining replica must still be able to say so.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use axum::{
    Json, Router,
    extract::{Request, State},
    middleware::{self, Next},
    response::{IntoResponse, Response},
};

use crate::{
    error::ServiceError,
    health,
    progress::ProgressDetail,
    request::{REQUEST_ID_HEADER, RequestId},
    service::{ServiceRuntime, StartupError},
};

/// Bounded window for draining the progress queue after the HTTP server stops.
const PROGRESS_FLUSH_DEADLINE: Duration = Duration::from_secs(5);

/// Verifies that the backends this service requires are usable.
///
/// It runs once during startup — the service stays `starting` and reports
/// unready until it succeeds — and then periodically, so a replica that loses a
/// backend drops out of rotation and rejoins without a restart.
#[async_trait]
pub trait ReadinessProbe: Send + Sync {
    async fn check(&self) -> Result<(), ServiceError>;
}

/// A probe for services with no backend to verify yet.
#[derive(Debug, Default)]
pub struct AlwaysReady;

#[async_trait]
impl ReadinessProbe for AlwaysReady {
    async fn check(&self) -> Result<(), ServiceError> {
        Ok(())
    }
}

/// Assembles the complete router: service routes wrapped in the runtime's
/// middleware, plus the health endpoints.
///
/// Exposed separately from [`serve`] so the middleware can be exercised without
/// binding a port.
pub fn build_router(runtime: Arc<ServiceRuntime>, service_routes: Router) -> Router {
    service_routes
        .layer(middleware::from_fn_with_state(runtime.clone(), admission))
        .layer(middleware::from_fn_with_state(runtime.clone(), deadline))
        .merge(health::router(runtime.clone()))
        .layer(middleware::from_fn_with_state(
            runtime.clone(),
            request_identity,
        ))
}

/// Mints the request id, echoes it, and renders any `ServiceError` the inner
/// stack produced with that id attached.
///
/// An inbound `x-request-id` is deliberately ignored. A caller-chosen id would
/// let a caller collide two unrelated operations in the audit trail.
async fn request_identity(
    State(runtime): State<Arc<ServiceRuntime>>,
    mut request: Request,
    next: Next,
) -> Response {
    let request_id = RequestId::new();
    request.extensions_mut().insert(request_id);

    let mut response = next.run(request).await;
    response
        .headers_mut()
        .insert(REQUEST_ID_HEADER, request_id.header_value());

    let Some(error) = response.extensions().get::<ServiceError>().cloned() else {
        return response;
    };

    // Covers authentication, malformed input, admission and request deadlines,
    // including failures before a service can mint its own operation ID.
    runtime.progress.failed(
        ProgressDetail::Lifecycle,
        request_id,
        request_id.as_uuid(),
        error.code,
    );

    match &error.private_detail {
        Some(detail) => tracing::warn!(
            %request_id,
            code = error.code,
            status = error.http_status,
            retryable = error.retryable,
            detail = %detail,
            "request failed"
        ),
        None => tracing::debug!(
            %request_id,
            code = error.code,
            status = error.http_status,
            retryable = error.retryable,
            "request failed"
        ),
    }

    let mut rendered = (error.status(), Json(error.body(Some(request_id)))).into_response();
    rendered
        .headers_mut()
        .insert(REQUEST_ID_HEADER, request_id.header_value());
    rendered.extensions_mut().insert(error);
    rendered
}

/// Bounds the whole request, including the time it spends queued for capacity.
async fn deadline(
    State(runtime): State<Arc<ServiceRuntime>>,
    request: Request,
    next: Next,
) -> Response {
    let timeout = runtime.settings.request_timeout();
    match tokio::time::timeout(timeout, next.run(request)).await {
        Ok(response) => response,
        Err(_) => ServiceError::operation_timeout()
            .with_private_detail(format!(
                "request exceeded request_timeout_seconds={}",
                runtime.settings.request_timeout_seconds
            ))
            .into_response(),
    }
}

/// Holds an in-flight permit for the life of the request and refuses new work
/// once the service is draining.
async fn admission(
    State(runtime): State<Arc<ServiceRuntime>>,
    request: Request,
    next: Next,
) -> Response {
    let permit = match runtime.acquire().await {
        Ok(permit) => permit,
        Err(error) => return error.into_response(),
    };
    let response = next.run(request).await;
    drop(permit);
    response
}

/// Runs the service until it is asked to stop, then drains.
///
/// Startup order matters. The listener opens while the service is still
/// `starting`, so `/health/ready` can answer `503` rather than refusing the
/// connection, and the backend probe runs against a live process. A probe
/// failure at startup is fatal: the state becomes `failed` and this returns an
/// error so the process exits nonzero.
///
/// Shutdown follows `SIGTERM` or Ctrl-C:
///
/// 1. `ready` → `draining`, so `/health/ready` reports `503`;
/// 2. no new work is admitted, and requests queued for capacity are rejected;
/// 3. requests already running are allowed to finish;
/// 4. after `shutdown_grace_seconds` anything still running is cancelled;
/// 5. the progress queue is flushed against a short bounded deadline;
/// 6. the process exits successfully.
///
/// In-flight *backend sessions* are deliberately not torn down. A MinIO
/// multipart upload must survive the replacement of the replica that started
/// it; abandoned sessions are reconciled later, not aborted here.
pub async fn serve(
    runtime: Arc<ServiceRuntime>,
    service_routes: Router,
    probe: Arc<dyn ReadinessProbe>,
) -> Result<(), StartupError> {
    let address = runtime.settings.listen_address;
    let listener = tokio::net::TcpListener::bind(address)
        .await
        .map_err(|source| {
            let _ = runtime.lifecycle.mark_failed();
            StartupError::Bind { address, source }
        })?;
    let bound = listener.local_addr().unwrap_or(address);
    tracing::info!(
        service_id = %runtime.identity.service_id,
        deployment_id = %runtime.identity.deployment_id,
        %bound,
        maximum_in_flight = runtime.settings.maximum_in_flight,
        "listening; readiness is false until the backend probe succeeds"
    );

    let (failure_sender, mut failure_receiver) = tokio::sync::oneshot::channel();
    let readiness = tokio::spawn(readiness_loop(runtime.clone(), probe, failure_sender));

    let app = build_router(runtime.clone(), service_routes);
    let shutdown = shutdown_watch(runtime.clone());
    let server = axum::serve(listener, app).with_graceful_shutdown(shutdown);

    let grace = {
        let runtime = runtime.clone();
        async move {
            runtime.lifecycle.draining().await;
            tokio::time::sleep(runtime.settings.shutdown_grace()).await;
        }
    };

    let outcome = tokio::select! {
        result = server => result.map_err(StartupError::Server),
        () = grace => {
            tracing::warn!(
                in_flight = runtime.in_flight(),
                grace_seconds = runtime.settings.shutdown_grace_seconds,
                "drain deadline reached; cancelling requests still running"
            );
            Ok(())
        }
    };

    runtime.close_admissions();
    readiness.abort();

    if !runtime.progress.flush(PROGRESS_FLUSH_DEADLINE).await {
        tracing::warn!("progress queue was abandoned at its flush deadline");
    }

    // A startup probe failure is reported ahead of a clean server exit: the
    // server stops cleanly *because* startup failed, and the exit code has to
    // say so.
    if let Ok(error) = failure_receiver.try_recv() {
        let _ = runtime.lifecycle.mark_failed();
        return Err(StartupError::Readiness(error));
    }

    outcome?;
    let _ = runtime.lifecycle.mark_stopped();
    tracing::info!(service_id = %runtime.identity.service_id, "stopped");
    Ok(())
}

/// Probes the backends once for startup, then keeps probing to keep readiness
/// honest.
async fn readiness_loop(
    runtime: Arc<ServiceRuntime>,
    probe: Arc<dyn ReadinessProbe>,
    failure_sender: tokio::sync::oneshot::Sender<ServiceError>,
) {
    match probe.check().await {
        Ok(()) => {
            if let Err(error) = runtime.lifecycle.mark_ready() {
                // A drain arrived before the probe finished. Nothing to do.
                tracing::info!(%error, "startup completed into a shutting-down service");
                return;
            }
            tracing::info!(service_id = %runtime.identity.service_id, "ready");
        }
        Err(error) => {
            tracing::error!(
                code = error.code,
                detail = error.private_detail.as_deref().unwrap_or("none"),
                "startup readiness probe failed"
            );
            // Send before the state change: `mark_failed` is what wakes the
            // shutdown watcher, and the exit path reads this channel.
            let _ = failure_sender.send(error);
            let _ = runtime.lifecycle.mark_failed();
            return;
        }
    }

    let mut consecutive_failures = 0_u32;
    let mut ticker = tokio::time::interval(runtime.settings.readiness_interval());
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticker.tick().await;

    loop {
        ticker.tick().await;
        if runtime.lifecycle.is_draining() {
            return;
        }
        match probe.check().await {
            Ok(()) => {
                if consecutive_failures > 0 {
                    tracing::info!("required backends are reachable again");
                }
                consecutive_failures = 0;
                runtime.lifecycle.set_backends_healthy(true);
            }
            Err(error) => {
                consecutive_failures = consecutive_failures.saturating_add(1);
                tracing::warn!(
                    code = error.code,
                    consecutive_failures,
                    detail = error.private_detail.as_deref().unwrap_or("none"),
                    "readiness probe failed"
                );
                if consecutive_failures >= runtime.settings.readiness_failure_threshold {
                    runtime.lifecycle.set_backends_healthy(false);
                }
            }
        }
    }
}

/// Resolves on `SIGTERM`, Ctrl-C, or a startup failure, and starts the drain.
async fn shutdown_watch(runtime: Arc<ServiceRuntime>) {
    let interrupt = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install the Ctrl-C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install the SIGTERM handler")
            .recv()
            .await;
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    // Also resolves when the lifecycle leaves `ready` for any other reason: a
    // failed startup probe, or a supervisor that asked for a drain directly.
    let lifecycle_drain = {
        let runtime = runtime.clone();
        async move { runtime.lifecycle.draining().await }
    };

    let reason = tokio::select! {
        () = interrupt => "interrupt",
        () = terminate => "sigterm",
        () = lifecycle_drain => "lifecycle",
    };

    tracing::info!(reason, "draining");
    let _ = runtime.lifecycle.begin_drain();
}
