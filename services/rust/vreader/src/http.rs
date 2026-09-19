//! Vreader's HTTP transport.
//!
//! Handlers collect the presented credential, deserialize the request, and call
//! an application method. They never touch a backend, never construct a
//! `ReadContext`, and never build an error body.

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
    DownloadRequest, PresentedCredential, PresignedDownload, ReadReceipt, ReadRequest,
    ReaderApplication, ServiceDescription,
};

pub fn router(application: Arc<ReaderApplication>) -> Router {
    Router::new()
        .route("/v1/info", get(info))
        .route(NATIVE_SERVICE_INVOCATION_PATH, post(invoke))
        .route("/v1/reads", post(read))
        .route("/v1/downloads", post(download))
        .with_state(application)
}

/// The fixed native-service entry point.
///
/// Every Sact service answers the same path with the same document, so a
/// Vworker can drive any of them without switching on a service id — and so
/// orchestration logic has no place to accumulate inside a service.
async fn invoke(
    State(application): State<Arc<ReaderApplication>>,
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

async fn download(
    State(application): State<Arc<ReaderApplication>>,
    request_id: RequestId,
    headers: HeaderMap,
    body: Result<Json<DownloadRequest>, JsonRejection>,
) -> Result<Json<PresignedDownload>, ServiceError> {
    let Json(request) = body.map_err(|rejection| {
        ServiceError::invalid_request("the request body is not a valid download document")
            .with_private_detail(rejection.body_text())
    })?;
    let download = application
        .download(&presented(&headers), request_id, request)
        .await?;
    Ok(Json(download))
}

/// Reads the authentication material the transport was given.
///
/// Nothing in the request *body* may contribute to identity: a body field
/// naming a principal would be a caller authorizing itself. The `x-valle-*`
/// headers are not an exception to that rule — they are only believed once the
/// authenticator has verified the mounted token that accompanies them and
/// checked the deployment they name against this service's own configuration.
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

async fn info(State(application): State<Arc<ReaderApplication>>) -> Json<ServiceDescription> {
    Json(application.describe())
}

async fn read(
    State(application): State<Arc<ReaderApplication>>,
    request_id: RequestId,
    headers: HeaderMap,
    body: Result<Json<ReadRequest>, JsonRejection>,
) -> Result<Json<ReadReceipt>, ServiceError> {
    let Json(request) = body.map_err(|rejection| {
        ServiceError::invalid_request("the request body is not a valid read document")
            .with_private_detail(rejection.body_text())
    })?;

    let receipt = application
        .read(&presented(&headers), request_id, request)
        .await?;
    Ok(Json(receipt))
}
