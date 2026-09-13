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
use sact_runtime::{RequestId, ServiceError};

use crate::{
    DownloadRequest, PresentedCredential, PresignedDownload, ReadReceipt, ReadRequest,
    ReaderApplication, ServiceDescription,
};

pub fn router(application: Arc<ReaderApplication>) -> Router {
    Router::new()
        .route("/v1/info", get(info))
        .route("/v1/reads", post(read))
        .route("/v1/downloads", post(download))
        .with_state(application)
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

fn presented(headers: &HeaderMap) -> PresentedCredential {
    headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .map(PresentedCredential::bearer)
        .unwrap_or_else(PresentedCredential::none)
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
