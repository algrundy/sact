use axum::{
    Router,
    body::Bytes,
    extract::{Request, State},
    http::{Method, StatusCode},
    response::{IntoResponse, Response},
};
use sact_runtime::{ClickhouseConnection, MinioConnection, PostgresConnection, ProgressDetail};
use serde_json::json;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use valle_core::components::ContractId;
use vreader::{
    BackendSource, DownloadRequest, ReadBackend, ReadContext, ReadInput, ReadOutput, ReadRequest,
    ReaderBinding, ScalarValue, SqlReadBackend,
};

#[derive(Default)]
struct S3State {
    objects: BTreeMap<String, Bytes>,
}
type S3 = Arc<Mutex<S3State>>;
async fn s3(State(state): State<S3>, request: Request) -> Response {
    let path = request.uri().path().to_owned();
    match *request.method() {
        Method::HEAD if path.trim_end_matches('/') == "/pages" => StatusCode::OK.into_response(),
        Method::HEAD => match state.lock().unwrap().objects.get(&path).cloned() {
            Some(bytes) => {
                let digest = blake3::hash(&bytes).to_hex().to_string();
                (
                    StatusCode::OK,
                    [
                        ("x-amz-meta-blake3", digest),
                        ("content-length", bytes.len().to_string()),
                    ],
                )
                    .into_response()
            }
            None => StatusCode::NOT_FOUND.into_response(),
        },
        Method::GET => match state.lock().unwrap().objects.get(&path).cloned() {
            Some(bytes) => bytes.into_response(),
            None => (
                StatusCode::NOT_FOUND,
                [("content-type", "application/xml")],
                "<Error><Code>NoSuchKey</Code></Error>",
            )
                .into_response(),
        },
        Method::PUT => {
            let bytes = axum::body::to_bytes(request.into_body(), 2_000_000)
                .await
                .unwrap();
            let mut state = state.lock().unwrap();
            if state.objects.contains_key(&path) {
                return StatusCode::PRECONDITION_FAILED.into_response();
            }
            state.objects.insert(path, bytes);
            (StatusCode::OK, [("etag", "\"test\"")]).into_response()
        }
        _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
    }
}
async fn launch_s3() -> (String, S3, tokio::task::JoinHandle<()>) {
    let state = S3::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let task_state = state.clone();
    let task = tokio::spawn(async move {
        axum::serve(listener, Router::new().fallback(s3).with_state(task_state))
            .await
            .unwrap()
    });
    (endpoint, state, task)
}
fn minio(endpoint: String) -> MinioConnection {
    serde_json::from_value(json!({"endpoint":endpoint,"region":"us-east-1","access_key_id":"test","secret_access_key":"test-only","allow_http":true})).unwrap()
}
fn page_store() -> serde_json::Value {
    json!({"connection_id":"pages","store_id":"primary","bucket":"pages","prefix":"results"})
}
fn binding(source: BackendSource) -> ReaderBinding {
    ReaderBinding {
        contract: ContractId::declared("facts").unwrap(),
        maximum_result_bytes: 1_048_576,
        maximum_rows: Some(100),
        backend: source,
    }
}
fn request(rows: u64, cursor: Option<String>, address: &str) -> ReadRequest {
    ReadRequest {
        binding_id: "facts".into(),
        contract: ContractId::declared("facts").unwrap(),
        input: ReadInput::Query {
            parameters: BTreeMap::from([("address".into(), ScalarValue::Text(address.into()))]),
        },
        maximum_rows: Some(rows),
        cursor,
        progress: ProgressDetail::Disabled,
    }
}
fn context() -> ReadContext {
    ReadContext {
        principal_id: "operator".into(),
        space_id: "research".into(),
        deployment_id: None,
    }
}
async fn saved_page(output: &ReadOutput, state: &S3) -> serde_json::Value {
    let ReadOutput::Page { object, .. } = output else {
        panic!("expected page")
    };
    let bytes = state
        .lock()
        .unwrap()
        .objects
        .get(&format!("/pages/{}", object.object_key()))
        .cloned()
        .unwrap();
    assert_eq!(bytes.len() as u64, object.size_bytes());
    assert_eq!(
        blake3::hash(&bytes).to_hex().as_str(),
        object.digest().hex()
    );
    serde_json::from_slice(&bytes).unwrap()
}
#[derive(Default)]
struct ChState {
    queries: Vec<(String, String)>,
}
type Ch = Arc<Mutex<ChState>>;
async fn clickhouse(State(state): State<Ch>, request: Request) -> Response {
    let uri = request.uri().to_string();
    let body = axum::body::to_bytes(request.into_body(), 100_000)
        .await
        .unwrap();
    let sql = String::from_utf8(body.to_vec()).unwrap();
    state.lock().unwrap().queries.push((uri, sql.clone()));
    if sql.starts_with("SELECT 1 FROM") {
        return "1\n".into_response();
    }
    let rows = if sql.contains("OFFSET 0") {
        "{\"fact_id\":\"a\",\"subject_id\":\"walletA\"}\n{\"fact_id\":\"b\",\"object_id\":\"walletA\"}\n"
    } else {
        "{\"fact_id\":\"b\",\"object_id\":\"walletA\"}\n"
    };
    rows.into_response()
}
#[tokio::test]
async fn clickhouse_uses_a_typed_address_and_saves_a_bounded_page() {
    let (s3_url, state, s3_task) = launch_s3().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ch_url = format!("http://{}", listener.local_addr().unwrap());
    let ch = Ch::default();
    let ch_state = ch.clone();
    let ch_task = tokio::spawn(async move {
        axum::serve(
            listener,
            Router::new().fallback(clickhouse).with_state(ch_state),
        )
        .await
        .unwrap()
    });
    let source:BackendSource=serde_json::from_value(json!({"kind":"clickhouse","connection_id":"db","database":"gumpla","query_id":"facts-for-address-v1","page_store":page_store()})).unwrap();
    let connection: ClickhouseConnection =
        serde_json::from_value(json!({"endpoint":ch_url,"username":"default","allow_http":true}))
            .unwrap();
    let backend = SqlReadBackend::clickhouse(&source, &connection, &minio(s3_url)).unwrap();
    backend.probe().await.unwrap();
    let first = backend
        .read(
            &context(),
            uuid::Uuid::new_v4(),
            &request(1, None, "walletA"),
            &binding(source.clone()),
        )
        .await
        .unwrap();
    let ReadOutput::Page {
        rows,
        next_cursor,
        object,
    } = &first.output
    else {
        panic!("expected page")
    };
    assert_eq!((*rows, next_cursor.as_deref()), (1, Some("1")));
    assert_eq!(
        saved_page(&first.output, &state).await["rows"][0]["fact_id"],
        "a"
    );
    let signed = backend
        .presign_download(
            &context(),
            uuid::Uuid::new_v4(),
            &DownloadRequest {
                binding_id: "facts".into(),
                contract: ContractId::declared("facts").unwrap(),
                object: object.clone(),
                range: None,
                progress: ProgressDetail::Disabled,
            },
            &binding(source.clone()),
        )
        .await
        .unwrap();
    assert!(signed.url.contains("results/"));
    let second = backend
        .read(
            &context(),
            uuid::Uuid::new_v4(),
            &request(1, Some("1".into()), "walletA"),
            &binding(source.clone()),
        )
        .await
        .unwrap();
    assert_eq!(
        saved_page(&second.output, &state).await["rows"][0]["fact_id"],
        "b"
    );
    let queries = ch.lock().unwrap().queries.clone();
    assert!(
        queries
            .iter()
            .any(|(uri, sql)| uri.contains("param_address=walletA")
                && sql.contains("{address:String}")
                && !sql.contains("walletA"))
    );
    let mut invalid = request(1, None, "walletA");
    if let ReadInput::Query { parameters } = &mut invalid.input {
        parameters.insert("extra".into(), ScalarValue::Text("x".into()));
    }
    assert!(
        backend
            .read(&context(), uuid::Uuid::new_v4(), &invalid, &binding(source))
            .await
            .is_err()
    );
    ch_task.abort();
    s3_task.abort();
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL and VREADER_TEST_POSTGRES_URL"]
async fn postgres_reads_actual_rows_and_paginates() {
    let url = std::env::var("VREADER_TEST_POSTGRES_URL").expect("set VREADER_TEST_POSTGRES_URL");
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let schema = format!("vreader_test_{}", uuid::Uuid::new_v4().simple());
    sqlx::query(&format!("CREATE SCHEMA {schema}"))
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(&format!("CREATE TABLE {schema}.facts (fact_id text, subject_id text, object_id text, observed_at timestamptz, predicate text)"))
        .execute(&pool).await.unwrap();
    sqlx::query(&format!("INSERT INTO {schema}.facts VALUES ('a','walletA','walletB','2026-01-03','sent'),('a','walletA','walletB','2026-01-02','sent'),('b','walletC','walletA','2026-01-01','received'),('c','other','elsewhere','2026-01-04','other')"))
        .execute(&pool).await.unwrap();
    let (s3_url, state, s3_task) = launch_s3().await;
    let source:BackendSource=serde_json::from_value(json!({"kind":"postgres","connection_id":"db","schema":schema,"query_id":"facts-for-address-v1","page_store":page_store()})).unwrap();
    let connection: PostgresConnection = serde_json::from_value(json!({"url":url})).unwrap();
    let backend = SqlReadBackend::postgres(&source, &connection, &minio(s3_url)).unwrap();
    backend.probe().await.unwrap();
    let first = backend
        .read(
            &context(),
            uuid::Uuid::new_v4(),
            &request(1, None, "walletA"),
            &binding(source.clone()),
        )
        .await
        .unwrap();
    let ReadOutput::Page {
        rows, next_cursor, ..
    } = &first.output
    else {
        panic!("expected page")
    };
    assert_eq!((*rows, next_cursor.as_deref()), (1, Some("1")));
    assert_eq!(
        saved_page(&first.output, &state).await["rows"][0]["fact_id"],
        "a"
    );
    let second = backend
        .read(
            &context(),
            uuid::Uuid::new_v4(),
            &request(1, Some("1".into()), "walletA"),
            &binding(source),
        )
        .await
        .unwrap();
    assert_eq!(
        saved_page(&second.output, &state).await["rows"][0]["fact_id"],
        "b"
    );
    sqlx::query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&pool)
        .await
        .unwrap();
    s3_task.abort();
}

#[test]
fn sql_example_pins_both_databases_and_page_storage() {
    use sact_runtime::{ConnectionRequirement, ResourceKind, ServiceSettings};
    let config: vreader::ReaderConfig = serde_json::from_str(include_str!(
        "../../../../runners/vreader/examples/sql-config.json"
    ))
    .unwrap();
    config.validate().unwrap();
    let resources = config.service.required_connections();
    for (id, kind) in [
        ("clickhouse-facts", ResourceKind::Clickhouse),
        ("postgres-facts", ResourceKind::Postgres),
        ("minio-primary", ResourceKind::Minio),
    ] {
        assert!(resources.contains(&ConnectionRequirement::new(id, kind)));
    }
    let mut invalid = config.service.bindings["facts-clickhouse"].clone();
    if let BackendSource::Clickhouse { query_id, .. } = &mut invalid.backend {
        *query_id = "caller-sql".into();
    }
    assert!(invalid.validate().is_err());
}
