mod common;
use axum::{
    Router,
    body::Body,
    extract::{Path, State},
    http::{Request, StatusCode},
    response::Response,
    routing::any,
};
use http_body_util::BodyExt;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use vrf::storage::{CaptureStore, Receipt, Reservation, minio::MinioStore};
#[derive(Default)]
struct S3 {
    objects: Mutex<BTreeMap<String, Vec<u8>>>,
}
fn xml(status: StatusCode, code: &str) -> Response {
    Response::builder()
        .status(status)
        .header("content-type", "application/xml")
        .body(Body::from(format!(
            "<Error><Code>{code}</Code><Message>test</Message></Error>"
        )))
        .unwrap()
}
async fn endpoint(
    State(state): State<Arc<S3>>,
    Path(key): Path<String>,
    request: Request<Body>,
) -> Response {
    if request.method() == "HEAD" {
        return Response::builder().status(200).body(Body::empty()).unwrap();
    }
    if request.method() == "PUT" {
        let conditional = request
            .headers()
            .get("if-none-match")
            .and_then(|v| v.to_str().ok())
            == Some("*");
        let bytes = request
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec();
        let mut objects = state.objects.lock().unwrap();
        if conditional && objects.contains_key(&key) {
            return xml(StatusCode::PRECONDITION_FAILED, "PreconditionFailed");
        }
        objects.insert(key, bytes);
        return Response::builder()
            .status(200)
            .header("etag", "\"test\"")
            .body(Body::empty())
            .unwrap();
    }
    let objects = state.objects.lock().unwrap();
    match objects.get(&key) {
        Some(bytes) => Response::builder()
            .status(200)
            .header("content-length", bytes.len())
            .body(Body::from(bytes.clone()))
            .unwrap(),
        None => xml(StatusCode::NOT_FOUND, "NoSuchKey"),
    }
}
#[tokio::test]
async fn production_s3_adapter_uses_durable_conditional_reservations_and_receipts() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let state = Arc::new(S3::default());
    let router = Router::new()
        .route("/{*key}", any(endpoint))
        .with_state(state.clone());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let connection:sact_runtime::MinioConnection=serde_json::from_value(serde_json::json!({"endpoint":format!("http://{address}"),"region":"us-east-1","access_key_id":"test-access","secret_access_key":"test-secret","allow_http":true})).unwrap();
    let binding = common::binding();
    let store = MinioStore::new(binding.input, binding.output, &connection, &connection).unwrap();
    store.check().await.unwrap();
    let key = "1".repeat(64);
    let fingerprint = "2".repeat(64);
    assert!(store.receipt(&key).await.unwrap().is_none());
    assert!(store.reserve(&key, &fingerprint).await.unwrap());
    assert!(!store.reserve(&key, &fingerprint).await.unwrap());
    let Reservation {
        fingerprint: stored,
    } = store.reservation(&key).await.unwrap().unwrap();
    assert_eq!(stored, fingerprint);
    let object = store
        .put(b"{\"test\":true}", "application/json")
        .await
        .unwrap();
    assert_eq!(
        store
            .put(b"{\"test\":true}", "application/json")
            .await
            .unwrap(),
        object
    );
    assert_eq!(
        store.read_request(&object).await.unwrap(),
        b"{\"test\":true}"
    );
    let receipt = Receipt {
        fingerprint,
        result: valle_core::services::NativeServiceResult {
            schema_version: 1,
            outputs: vec![valle_core::transport::PublishedOutput {
                contract: valle_core::components::ContractId::declared(vact_rf::CAPTURE_CONTRACT)
                    .unwrap(),
                object,
                emitted_records: 1,
            }],
        },
    };
    store.commit(&key, &receipt).await.unwrap();
    assert_eq!(
        store.receipt(&key).await.unwrap().unwrap().result,
        receipt.result
    );
    assert_eq!(
        store.commit(&key, &receipt).await.unwrap_err().code,
        "idempotency_conflict"
    );
    server.abort();
}
