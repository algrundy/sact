use crate::{app::TransformApplication, auth::PresentedCredential};
use axum::{
    Json, Router,
    extract::{State, rejection::JsonRejection},
    http::HeaderMap,
    routing::{get, post},
};
use sact_runtime::{
    NATIVE_SERVICE_INVOCATION_PATH, NativeServiceInvocation, NativeServiceResult, Secret,
    ServiceError, VALLE_DEPLOYMENT_HEADER, VALLE_PRINCIPAL_HEADER, VALLE_SPACE_HEADER,
};
use std::sync::Arc;

pub fn router(app: Arc<TransformApplication>) -> Router {
    Router::new()
        .route("/v1/info", get(info))
        .route(NATIVE_SERVICE_INVOCATION_PATH, post(invoke))
        .route("/v1/facts/query", post(query_facts))
        .with_state(app)
}
async fn info(State(app): State<Arc<TransformApplication>>) -> Json<serde_json::Value> {
    Json(app.info())
}
async fn invoke(
    State(app): State<Arc<TransformApplication>>,
    headers: HeaderMap,
    body: Result<Json<NativeServiceInvocation>, JsonRejection>,
) -> Result<Json<NativeServiceResult>, ServiceError> {
    let Json(invocation) =
        body.map_err(|_| ServiceError::invalid_request("invalid invocation document"))?;
    let header = |name: &str| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
    };
    let presented = PresentedCredential {
        authorization: header("authorization").map(Secret::new),
        principal_id: header(VALLE_PRINCIPAL_HEADER),
        space_id: header(VALLE_SPACE_HEADER),
        deployment_id: header(VALLE_DEPLOYMENT_HEADER),
    };
    Ok(Json(app.invoke(&presented, invocation).await?))
}

async fn query_facts(
    State(app): State<Arc<TransformApplication>>,
    headers: HeaderMap,
    body: Result<Json<crate::fact_store::FactQuery>, JsonRejection>,
) -> Result<Json<crate::fact_store::FactPage>, ServiceError> {
    let Json(query) =
        body.map_err(|_| ServiceError::invalid_request("invalid fact query document"))?;
    let header = |name: &str| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
    };
    let presented = PresentedCredential {
        authorization: header("authorization").map(Secret::new),
        principal_id: header(VALLE_PRINCIPAL_HEADER),
        space_id: header(VALLE_SPACE_HEADER),
        deployment_id: header(VALLE_DEPLOYMENT_HEADER),
    };
    Ok(Json(app.query_facts(&presented, query).await?))
}
