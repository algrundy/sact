//! Protocol tests use a local S3 HTTP fixture; they do not claim MinIO compatibility.
use aws_sdk_s3::primitives::ByteStream;
use axum::{
    Router,
    body::Bytes,
    extract::{Request, State},
    http::{Method, StatusCode},
    response::{IntoResponse, Response},
};
use sact_runtime::{MinioConnection, ReadinessProbe};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use valle_core::objects::{ContentDigest, ObjectRef};
use vextract::{
    config::{ExtractConfig, ExtractionBinding},
    minio::{MinioArtifactStore, client},
    ports::{ArtifactStore, CommitIdentity},
};

fn binding() -> ExtractionBinding {
    let config: ExtractConfig =
        serde_json::from_str(include_str!("../../../../runners/vextract/config.json")).unwrap();
    config.service.bindings["transaction-seeds"].clone()
}
fn connection(endpoint: String) -> MinioConnection {
    serde_json::from_value(serde_json::json!({"endpoint":endpoint,"region":"us-east-1","access_key_id":"vextract-test","secret_access_key":"vextract-test-only-password","allow_http":true})).unwrap()
}
fn identity(fingerprint: &[u8]) -> CommitIdentity {
    CommitIdentity {
        key: blake3::hash(b"one-job").to_hex().to_string(),
        fingerprint: blake3::hash(fingerprint).to_hex().to_string(),
    }
}
#[derive(Default)]
struct StateData {
    objects: BTreeMap<String, Bytes>,
    conditional_puts: usize,
    // Persist the write, then return an HTTP error to exercise ambiguous acknowledgments.
    lose_put_ack: bool,
}
type Objects = Arc<Mutex<StateData>>;
fn xml_error(status: StatusCode, code: &str) -> Response {
    (
        status,
        [("content-type", "application/xml")],
        format!("<Error><Code>{code}</Code><Message>test error</Message></Error>"),
    )
        .into_response()
}
async fn s3(State(objects): State<Objects>, request: Request) -> Response {
    let path = request.uri().path().to_owned();
    let method = request.method().clone();
    if method == Method::HEAD {
        return StatusCode::OK.into_response();
    }
    if method == Method::GET {
        return match objects.lock().unwrap().objects.get(&path).cloned() {
            Some(bytes) => bytes.into_response(),
            None => xml_error(StatusCode::NOT_FOUND, "NoSuchKey"),
        };
    }
    if method == Method::PUT {
        let conditional = request
            .headers()
            .get("if-none-match")
            .is_some_and(|v| v == "*");
        let bytes = axum::body::to_bytes(request.into_body(), 2_000_000)
            .await
            .unwrap();
        let mut state = objects.lock().unwrap();
        if conditional {
            state.conditional_puts += 1;
            if state.objects.contains_key(&path) {
                return xml_error(StatusCode::PRECONDITION_FAILED, "PreconditionFailed");
            }
        }
        state.objects.insert(path, bytes);
        if state.lose_put_ack {
            return xml_error(StatusCode::BAD_REQUEST, "InvalidRequest");
        }
        return (StatusCode::OK, [("etag", "\"fixture-etag\"")]).into_response();
    }
    StatusCode::METHOD_NOT_ALLOWED.into_response()
}
struct Fixture {
    objects: Objects,
    connection: MinioConnection,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}
async fn fixture() -> Fixture {
    let objects = Objects::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let router = Router::new().fallback(s3).with_state(objects.clone());
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    Fixture {
        objects,
        connection: connection(endpoint),
        task,
    }
}
async fn exercise_store(connection: &MinioConnection, binding: &ExtractionBinding) {
    let store = MinioArtifactStore::new(binding, connection, connection).unwrap();
    store.check(&binding.input, &binding.output).await.unwrap();
    let id = identity(b"input-v1");
    assert!(store.lookup(&binding.output, &id).await.unwrap().is_none());
    let bytes = br#"{"schema_version":1,"records":["example"]}"#;
    let (left, right) = tokio::join!(
        store.commit(&binding.output, &id, bytes, 1),
        store.commit(&binding.output, &id, bytes, 1)
    );
    let object = left.unwrap();
    assert_eq!(object, right.unwrap());
    let saved = store.lookup(&binding.output, &id).await.unwrap().unwrap();
    assert_eq!(saved.object, object);
    assert_eq!(saved.records, 1);
    assert_eq!(
        store
            .lookup(&binding.output, &identity(b"different-input"))
            .await
            .unwrap_err()
            .code,
        "idempotency_conflict"
    );
    assert_eq!(
        store
            .commit(&binding.output, &id, b"different-output", 1)
            .await
            .unwrap_err()
            .code,
        "idempotency_conflict"
    );
    let digest = ContentDigest::blake3(blake3::hash(bytes).to_hex().to_string()).unwrap();
    let source = ObjectRef::immutable(
        &binding.input.store_id,
        &binding.input.bucket,
        format!("{}/test.json", binding.input.prefix),
        digest,
        bytes.len() as u64,
        "application/json",
    )
    .unwrap();
    client(connection, "test")
        .unwrap()
        .put_object()
        .bucket(&binding.input.bucket)
        .key(source.object_key())
        .body(ByteStream::from_static(bytes))
        .send()
        .await
        .unwrap();
    assert_eq!(
        store.read(&binding.input, &source, 1000).await.unwrap(),
        bytes
    );
    let mut wrong_scope = binding.input.clone();
    wrong_scope.prefix = "other-space".into();
    assert_eq!(
        store
            .read(&wrong_scope, &source, 1000)
            .await
            .unwrap_err()
            .http_status,
        403
    );
}
#[tokio::test]
async fn conditional_commits_converge_and_input_reads_verify_integrity() {
    let f = fixture().await;
    exercise_store(&f.connection, &binding()).await;
    assert!(f.objects.lock().unwrap().conditional_puts >= 2);
}
#[tokio::test]
async fn lost_write_acknowledgments_reconcile_and_corrupt_blobs_never_replay() {
    let f = fixture().await;
    f.objects.lock().unwrap().lose_put_ack = true;
    let b = binding();
    let store = MinioArtifactStore::new(&b, &f.connection, &f.connection).unwrap();
    let id = identity(b"input");
    let object = store.commit(&b.output, &id, b"manifest", 1).await.unwrap();
    let key = format!("/{}/{}", b.output.bucket, object.object_key());
    f.objects
        .lock()
        .unwrap()
        .objects
        .insert(key.clone(), Bytes::from_static(b"corrupt!"));
    assert_eq!(
        store.lookup(&b.output, &id).await.unwrap_err().code,
        "input_digest_mismatch"
    );
    f.objects.lock().unwrap().objects.remove(&key);
    assert_eq!(
        store.lookup(&b.output, &id).await.unwrap_err().code,
        "commit_unknown"
    );
}
#[tokio::test]
#[ignore = "requires a disposable MinIO server; see README"]
async fn live_minio_round_trip() {
    let endpoint =
        std::env::var("VEXTRACT_TEST_MINIO_ENDPOINT").expect("set VEXTRACT_TEST_MINIO_ENDPOINT");
    let connection = connection(endpoint);
    let client = client(&connection, "test").unwrap();
    let bucket = format!("vextract-test-{}", uuid::Uuid::new_v4());
    client.create_bucket().bucket(&bucket).send().await.unwrap();
    let mut b = binding();
    b.input.bucket = bucket.clone();
    b.output.bucket = bucket.clone();
    exercise_store(&connection, &b).await;
    let objects = client
        .list_objects_v2()
        .bucket(&bucket)
        .send()
        .await
        .unwrap();
    for object in objects.contents() {
        client
            .delete_object()
            .bucket(&bucket)
            .key(object.key().unwrap())
            .send()
            .await
            .unwrap();
    }
    client.delete_bucket().bucket(bucket).send().await.unwrap();
}

#[tokio::test]
async fn native_http_invocation_runs_xberg_and_replays_the_committed_manifest() {
    use http_body_util::BodyExt;
    use sact_runtime::{
        MountedToken, NativeServiceInvocation, NativeServiceResult, NoopProgressSink,
        ProgressDetail, ProgressReporter, ServiceRuntime,
    };
    use tower::ServiceExt;
    use valle_core::{context::ExecutionContext, jobs::TypedObjectRef};
    use vextract::{
        app::{Adapters, ExtractionApplication},
        auth::MountedAuthenticator,
        model::ExtractionManifest,
        rules::RulesExecutor,
        xberg::XbergReader,
    };
    let f = fixture().await;
    let config: ExtractConfig =
        serde_json::from_str(include_str!("../../../../runners/vextract/config.json")).unwrap();
    let b = binding();
    let bytes = include_bytes!("../../../../runners/vextract/examples/transactions.csv");
    let digest = ContentDigest::blake3(blake3::hash(bytes).to_hex().to_string()).unwrap();
    let source = ObjectRef::immutable(
        &b.input.store_id,
        &b.input.bucket,
        "sources/transactions.csv",
        digest,
        bytes.len() as u64,
        "text/csv",
    )
    .unwrap();
    let client = client(&f.connection, "test").unwrap();
    client
        .put_object()
        .bucket(&b.input.bucket)
        .key(source.object_key())
        .body(ByteStream::from_static(bytes))
        .send()
        .await
        .unwrap();
    let runtime = Arc::new(ServiceRuntime::new(
        config.identity(),
        config.runtime.clone(),
        ProgressReporter::new(
            config.identity(),
            ProgressDetail::Disabled,
            Arc::new(NoopProgressSink),
        ),
    ));
    let deployment = config.deployment_id.to_string();
    let app = ExtractionApplication::new(
        runtime,
        config.service,
        Arc::new(MountedAuthenticator::new(
            MountedToken::from_bytes("test", b"test-extraction-token").unwrap(),
            config.deployment_id,
        )),
    )
    .unwrap()
    .with_adapters(
        "transaction-seeds",
        Adapters {
            reader: Arc::new(XbergReader),
            executor: Arc::new(RulesExecutor),
            store: Arc::new(MinioArtifactStore::new(&b, &f.connection, &f.connection).unwrap()),
        },
    )
    .unwrap();
    app.check().await.unwrap();
    let router = vextract::http::router(Arc::new(app));
    let invocation = NativeServiceInvocation {
        schema_version: 1,
        job_id: "test-extraction".into(),
        idempotency_key: "test-extraction".into(),
        execution: ExecutionContext::public("exec-test", "trace-test"),
        binding_id: "transaction-seeds".into(),
        inputs: vec![TypedObjectRef {
            contract: b.input_contract.clone(),
            object: source,
        }],
        transform: None,
    };
    let mut first = None;
    for _ in 0..2 {
        let request = Request::builder()
            .method("POST")
            .uri("/v1/invoke")
            .header("content-type", "application/json")
            .header("authorization", "Bearer test-extraction-token")
            .header(sact_runtime::VALLE_DEPLOYMENT_HEADER, &deployment)
            .header(sact_runtime::VALLE_PRINCIPAL_HEADER, "operator")
            .header(sact_runtime::VALLE_SPACE_HEADER, "research")
            .body(axum::body::Body::from(
                serde_json::to_vec(&invocation).unwrap(),
            ))
            .unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(
            status,
            StatusCode::OK,
            "{}",
            String::from_utf8_lossy(&bytes)
        );
        let result: NativeServiceResult = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(result.outputs[0].emitted_records, 2);
        let reference = result.outputs[0].object.clone();
        if let Some(ref saved) = first {
            assert_eq!(saved, &reference);
        } else {
            first = Some(reference.clone());
        }
        let saved = client
            .get_object()
            .bucket(reference.bucket())
            .key(reference.object_key())
            .send()
            .await
            .unwrap()
            .body
            .collect()
            .await
            .unwrap()
            .into_bytes();
        let manifest: ExtractionManifest = serde_json::from_slice(&saved).unwrap();
        assert_eq!(manifest.output.rejected_records, 1);
        assert_eq!(
            manifest.output.records[0].fields["amount_raw"].value,
            "18446744073709551615"
        );
    }
    // Replay reads the committed receipt; it does not publish another manifest.
    assert_eq!(f.objects.lock().unwrap().conditional_puts, 2);
}
