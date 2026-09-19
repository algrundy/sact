//! Vwriter's HTTP transport.
//!
//! Handlers do three things: collect the presented credential, deserialize the
//! request, and call an application method. They never touch a backend, never
//! construct a `WriteContext`, and never build an error body — the shared
//! runtime renders every failure with its request id attached.

use std::sync::Arc;

use axum::{
    Json, Router,
    extract::{Path, State, rejection::JsonRejection},
    http::{HeaderMap, StatusCode},
    routing::{delete, get, post},
};
use sact_runtime::{
    NATIVE_SERVICE_INVOCATION_PATH, NativeServiceInvocation, NativeServiceResult, RequestId,
    ServiceError, VALLE_DEPLOYMENT_HEADER, VALLE_PRINCIPAL_HEADER, VALLE_SPACE_HEADER,
};
use serde::Deserialize;
use uuid::Uuid;

use crate::{
    BeginUpload, CompletedPart, FinalizeUpload, PresentedCredential, PresignedPart,
    ServiceDescription, StoredObject, UploadSession, WriterApplication,
};

pub fn router(application: Arc<WriterApplication>) -> Router {
    Router::new()
        .route("/v1/info", get(info))
        .route(NATIVE_SERVICE_INVOCATION_PATH, post(invoke))
        .route("/v1/uploads", post(begin_upload))
        .route(
            "/v1/uploads/{upload_id}/parts/{part_number}",
            post(authorize_part),
        )
        .route("/v1/uploads/{upload_id}/complete", post(finalize_upload))
        .route("/v1/uploads/{upload_id}", delete(abort_upload))
        .with_state(application)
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

async fn info(State(application): State<Arc<WriterApplication>>) -> Json<ServiceDescription> {
    Json(application.describe())
}

/// The fixed native-service entry point.
///
/// Every Sact service answers the same path with the same document, so a
/// Vworker can drive any of them without switching on a service id — and so
/// orchestration logic has no place to accumulate inside a service.
async fn invoke(
    State(application): State<Arc<WriterApplication>>,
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

async fn begin_upload(
    State(application): State<Arc<WriterApplication>>,
    request_id: RequestId,
    headers: HeaderMap,
    body: Result<Json<BeginUpload>, JsonRejection>,
) -> Result<Json<UploadSession>, ServiceError> {
    // A malformed body is the caller's mistake, and it gets the same error shape
    // as every other one rather than axum's default text.
    let Json(request) = body.map_err(|rejection| {
        ServiceError::invalid_request("the request body is not a valid begin-upload document")
            .with_private_detail(rejection.body_text())
    })?;

    let session = application
        .begin_upload(&presented(&headers), request_id, request)
        .await?;
    Ok(Json(session))
}

async fn authorize_part(
    State(application): State<Arc<WriterApplication>>,
    request_id: RequestId,
    headers: HeaderMap,
    Path((upload_id, part_number)): Path<(Uuid, u32)>,
) -> Result<Json<PresignedPart>, ServiceError> {
    let part = application
        .authorize_part(&presented(&headers), request_id, upload_id, part_number)
        .await?;
    Ok(Json(part))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CompleteUploadBody {
    parts: Vec<CompletedPart>,
}

async fn finalize_upload(
    State(application): State<Arc<WriterApplication>>,
    request_id: RequestId,
    headers: HeaderMap,
    Path(upload_id): Path<Uuid>,
    body: Result<Json<CompleteUploadBody>, JsonRejection>,
) -> Result<Json<StoredObject>, ServiceError> {
    let Json(body) = body.map_err(|rejection| {
        ServiceError::invalid_request("the request body is not a valid upload completion")
            .with_private_detail(rejection.body_text())
    })?;
    let object = application
        .finalize_upload(
            &presented(&headers),
            request_id,
            FinalizeUpload {
                upload_id,
                parts: body.parts,
            },
        )
        .await?;
    Ok(Json(object))
}

async fn abort_upload(
    State(application): State<Arc<WriterApplication>>,
    headers: HeaderMap,
    Path(upload_id): Path<Uuid>,
) -> Result<StatusCode, ServiceError> {
    application
        .abort_upload(&presented(&headers), upload_id)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}
