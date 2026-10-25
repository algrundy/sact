//! Health endpoints.
//!
//! `/health/live` answers whether the process and its event loop are running.
//! It never touches a backend, so a storage outage cannot get every replica
//! killed and restarted into the same outage.
//!
//! `/health/ready` answers whether this replica should receive new work:
//! `503` while starting, `200` once configuration, resources, and the first
//! backend probe have succeeded, `503` again the moment a drain begins or a
//! required backend has been unreachable long enough to matter. Valled uses it
//! to decide whether a new revision may become active.

use std::sync::Arc;

use axum::{Json, Router, extract::State, http::StatusCode, response::IntoResponse, routing::get};
use serde::Serialize;

use crate::{lifecycle::LifecycleState, service::ServiceRuntime};

pub const LIVE_PATH: &str = "/health/live";
pub const READY_PATH: &str = "/health/ready";

#[derive(Debug, Clone, Serialize)]
pub struct HealthBody {
    pub deployment_id: uuid::Uuid,
    pub service_id: String,
    pub state: LifecycleState,
    pub live: bool,
    pub ready: bool,
    pub in_flight: usize,
}

pub fn router(runtime: Arc<ServiceRuntime>) -> Router {
    Router::new()
        .route(LIVE_PATH, get(live))
        .route(READY_PATH, get(ready))
        .with_state(runtime)
}

fn body(runtime: &ServiceRuntime) -> HealthBody {
    let snapshot = runtime.lifecycle.snapshot();
    HealthBody {
        deployment_id: runtime.identity.deployment_id,
        service_id: runtime.identity.service_id.clone(),
        state: snapshot.state,
        live: snapshot.is_live(),
        ready: snapshot.is_ready(),
        in_flight: runtime.in_flight(),
    }
}

async fn live(State(runtime): State<Arc<ServiceRuntime>>) -> impl IntoResponse {
    let body = body(&runtime);
    let status = if body.live {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (status, Json(body))
}

async fn ready(State(runtime): State<Arc<ServiceRuntime>>) -> impl IntoResponse {
    let body = body(&runtime);
    let status = if body.ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (status, Json(body))
}
