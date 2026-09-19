//! Vtrace's HTTP transport.
//!
//! Handlers collect the presented credential, deserialize the request, and
//! call an application method. They never touch a datasource or a sink, never
//! construct a `TraceContext`, and never build an error body.

use std::sync::Arc;

use axum::{
    Json, Router,
    extract::{State, rejection::JsonRejection},
    http::HeaderMap,
    routing::{get, post},
};
use sact_runtime::{
    NATIVE_SERVICE_INVOCATION_PATH, NativeServiceInvocation, NativeServiceResult, RequestId,
    ServiceError, VALLE_DEPLOYMENT_HEADER, VALLE_PRINCIPAL_HEADER, VALLE_SPACE_HEADER,
};

use crate::{
    PresentedCredential, ServiceDescription, TraceApplication, TraceReceipt, TraceRequest,
};

pub fn router(application: Arc<TraceApplication>) -> Router {
    Router::new()
        .route("/v1/info", get(info))
        .route(NATIVE_SERVICE_INVOCATION_PATH, post(invoke))
        .route("/v1/traces", post(trace))
        .with_state(application)
}

async fn info(State(application): State<Arc<TraceApplication>>) -> Json<ServiceDescription> {
    Json(application.describe())
}

/// The investigator-driven entry point: trace one address.
async fn trace(
    State(application): State<Arc<TraceApplication>>,
    request_id: RequestId,
    headers: HeaderMap,
    body: Result<Json<TraceRequest>, JsonRejection>,
) -> Result<Json<TraceReceipt>, ServiceError> {
    let Json(request) = body.map_err(|rejection| {
        ServiceError::invalid_request("the request body is not a valid trace document")
            .with_private_detail(rejection.body_text())
    })?;

    let receipt = application
        .trace(&presented(&headers), request_id, request)
        .await?;
    Ok(Json(receipt))
}

/// The fixed native-service entry point every Sact service answers.
async fn invoke(
    State(application): State<Arc<TraceApplication>>,
    request_id: RequestId,
    headers: HeaderMap,
    body: Result<Json<NativeServiceInvocation>, JsonRejection>,
) -> Result<Json<NativeServiceResult>, ServiceError> {
    let Json(invocation) = body.map_err(|rejection| {
        ServiceError::invalid_request("the request body is not a valid invocation document")
            .with_private_detail(rejection.body_text())
    })?;
    let result = application
        .invoke(&presented(&headers), request_id, invocation)
        .await?;
    Ok(Json(result))
}

/// Reads the authentication material the transport was given.
///
/// Nothing in the request *body* may contribute to identity: a body field
/// naming a principal would be a caller authorizing itself. The `x-valle-*`
/// headers are not an exception — they are only believed once the
/// authenticator has verified the mounted token accompanying them and checked
/// the deployment they name against this service's own configuration.
fn presented(headers: &HeaderMap) -> PresentedCredential {
    let header = |name: &str| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned)
    };
    headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .map(PresentedCredential::bearer)
        .unwrap_or_else(PresentedCredential::none)
        .with_identity(
            header(VALLE_PRINCIPAL_HEADER),
            header(VALLE_SPACE_HEADER),
            header(VALLE_DEPLOYMENT_HEADER),
        )
}
