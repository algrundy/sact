use crate::app::RfApplication;
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, State, rejection::JsonRejection},
    http::HeaderMap,
    routing::{get, post},
};
use sact_runtime::{
    NATIVE_SERVICE_INVOCATION_PATH, NativeServiceInvocation, NativeServiceResult, ServiceError,
};
use std::sync::Arc;
pub fn router(app: Arc<RfApplication>) -> Router {
    Router::new()
        .route("/v1/info", get(info))
        .route(NATIVE_SERVICE_INVOCATION_PATH, post(invoke))
        .layer(DefaultBodyLimit::max(65536))
        .with_state(app)
}
async fn info(State(app): State<Arc<RfApplication>>) -> Json<serde_json::Value> {
    Json(app.info())
}
async fn invoke(
    State(app): State<Arc<RfApplication>>,
    headers: HeaderMap,
    body: Result<Json<NativeServiceInvocation>, JsonRejection>,
) -> Result<Json<NativeServiceResult>, ServiceError> {
    let Json(inv) = body.map_err(|_| ServiceError::invalid_request("invalid invocation"))?;
    Ok(Json(app.invoke(&headers, inv).await?))
}
