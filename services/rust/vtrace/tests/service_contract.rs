//! Vtrace over its real transport, using the configuration and resource
//! templates that ship in `runners/vtrace`.

use std::{path::PathBuf, sync::Arc};

use async_trait::async_trait;
use axum::{Router, body::Body, http::Request};
use http_body_util::BodyExt;
use sact_runtime::{
    ProgressDetail, ProgressReporter, ProgressSettings, RecordingProgressSink, RuntimePaths,
    ServiceRuntime, build_router,
};
use tower::ServiceExt;
use vtrace::{
    FixedRegistry, FixtureDataSource, PlanAuthorizer, PresentedCredential, RawTransaction,
    RecordingFactSink, RequestAuthenticator, TraceApplication, TraceContext, TraceError,
    TracerSettings, TracingAuditRecorder, normalize_response,
};

const TOKEN_PROGRAM: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
const SENDER_WALLET: &str = "4vJ9JU1bJJE96FWSJKvHsmmFADCg4gpZQff4P3bkLKi";
const RECEIVER_WALLET: &str = "8qbHbw2BbbTHBW1sbeqakYXVKRQM8Ne7pLK7m6CVfeR";
const SOURCE_TOKEN_ACCOUNT: &str = "CktRuQ2mttgRGkXJtyksdKHjUdc2C4TgDzyB98oEzy8";
const DESTINATION_TOKEN_ACCOUNT: &str = "GgBaCs3NCBuZN12kCJgAW63ydqohFkHEdfdEXBPzLHq";
const MINT: &str = "LbUiWL3xVV8hTFYBVdbTNrpDo41NKS6o3LHHuDzjfcY";
const TRANSFER_DATA: &str = "3VfVJ4RDQDb5";
const SIGNATURE: &str =
    "BUguQsv2ZuHus54HAFzjdJHzZBkygAjKhEeYwSG19tUfUyvvz3worsdQCdAXDNjakJHioSiyxhFiDJrm8XpSXRA";

/// Stands in for the VGate-issued assertion that will replace
/// `DenyAllAuthenticator`.
#[derive(Debug)]
struct StubAuthenticator;

#[async_trait]
impl RequestAuthenticator for StubAuthenticator {
    async fn authenticate(
        &self,
        presented: &PresentedCredential,
    ) -> Result<TraceContext, TraceError> {
        if !presented.is_present() {
            return Err(TraceError::Unauthenticated);
        }
        Ok(TraceContext {
            principal_id: "principal-1".into(),
            space_id: "space-1".into(),
            deployment_id: None,
        })
    }
}

fn runner_directory() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../runners/vtrace")
}

/// Materializes a runnable resource directory from the checked-in templates.
/// Real resource files are gitignored, so a clean checkout has only
/// `*.example.json`.
async fn resources_from_templates() -> (tempdir::TempDir, PathBuf) {
    let scratch = tempdir::TempDir::new();
    let source = runner_directory().join("resources");
    let mut entries = tokio::fs::read_dir(&source).await.unwrap();
    while let Some(entry) = entries.next_entry().await.unwrap() {
        let name = entry.file_name().to_string_lossy().into_owned();
        let Some(stem) = name.strip_suffix(".example.json") else {
            continue;
        };
        tokio::fs::copy(entry.path(), scratch.path().join(format!("{stem}.json")))
            .await
            .unwrap();
    }
    let path = scratch.path().to_owned();
    (scratch, path)
}

/// One transaction containing a single SPL transfer between two wallets.
fn transaction() -> RawTransaction {
    normalize_response(
        SIGNATURE,
        serde_json::json!({
            "slot": 250_000_000u64,
            "blockTime": 1_700_000_000i64,
            "transaction": {
                "message": {
                    "accountKeys": [
                        SENDER_WALLET,
                        SOURCE_TOKEN_ACCOUNT,
                        DESTINATION_TOKEN_ACCOUNT,
                        MINT,
                        TOKEN_PROGRAM
                    ],
                    "header": {
                        "numRequiredSignatures": 1,
                        "numReadonlySignedAccounts": 0,
                        "numReadonlyUnsignedAccounts": 2
                    },
                    "instructions": [{
                        "programIdIndex": 4,
                        "accounts": [1, 2, 0],
                        "data": TRANSFER_DATA
                    }]
                }
            },
            "meta": {
                "err": null,
                "postTokenBalances": [
                    {
                        "accountIndex": 1,
                        "mint": MINT,
                        "owner": SENDER_WALLET,
                        "uiTokenAmount": { "decimals": 6 }
                    },
                    {
                        "accountIndex": 2,
                        "mint": MINT,
                        "owner": RECEIVER_WALLET,
                        "uiTokenAmount": { "decimals": 6 }
                    }
                ]
            }
        }),
    )
    .expect("the fixture must normalize")
}

struct Harness {
    router: Router,
    runtime: Arc<ServiceRuntime>,
    progress: Arc<RecordingProgressSink>,
    sink: Arc<RecordingFactSink>,
    _scratch: tempdir::TempDir,
}

/// Builds the service with a fixture datasource in place of the RPC adapter.
///
/// Everything between the datasource and the sink is the production code path:
/// the same application, the same Carbon decoding, the same fact mapping. That
/// is what the datasource abstraction buys, and this harness is the thing that
/// proves it rather than asserting it.
async fn harness(
    authenticator: Arc<dyn RequestAuthenticator>,
    progress_ceiling: ProgressDetail,
    source: FixtureDataSource,
) -> Harness {
    let (scratch, resources_path) = resources_from_templates().await;
    let paths = RuntimePaths::new(runner_directory().join("config.json"), resources_path);

    let (mut config, _resources) = sact_runtime::load::<TracerSettings>(&paths, true)
        .await
        .expect("the shipped runner configuration must load");
    config.progress = ProgressSettings {
        maximum_detail: progress_ceiling,
    };

    let progress = Arc::new(RecordingProgressSink::default());
    let identity = config.identity();
    let runtime = Arc::new(ServiceRuntime::new(
        identity.clone(),
        config.runtime.clone(),
        ProgressReporter::new(identity, progress_ceiling, progress.clone()),
    ));
    runtime.lifecycle.mark_ready().unwrap();

    let plan = Arc::new(vtrace::plan(&config));
    plan.validate().unwrap();

    let sink = Arc::new(RecordingFactSink::default());
    let application = Arc::new(
        TraceApplication::new(
            runtime.clone(),
            plan.clone(),
            authenticator,
            Arc::new(PlanAuthorizer::new(plan)),
            Arc::new(TracingAuditRecorder),
        )
        .with_adapters(
            Arc::new(FixedRegistry::new(Arc::new(source))),
            Arc::new(FixedRegistry::new(sink.clone())),
        ),
    );

    Harness {
        router: build_router(runtime.clone(), vtrace::http::router(application)),
        runtime,
        progress,
        sink,
        _scratch: scratch,
    }
}

async fn post(
    router: &Router,
    path: &str,
    authorization: Option<&str>,
    body: &str,
) -> (u16, String) {
    let mut builder = Request::builder()
        .method("POST")
        .uri(path)
        .header("content-type", "application/json");
    if let Some(authorization) = authorization {
        builder = builder.header("authorization", authorization);
    }
    let response = router
        .clone()
        .oneshot(builder.body(Body::from(body.to_owned())).unwrap())
        .await
        .unwrap();
    let status = response.status().as_u16();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8(bytes.to_vec()).unwrap())
}

async fn get(router: &Router, path: &str) -> (u16, String) {
    let response = router
        .clone()
        .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status().as_u16();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8(bytes.to_vec()).unwrap())
}

fn trace_request() -> String {
    serde_json::json!({
        "binding_id": "solana-transfers",
        "contract": "solana-transfer-facts-v1",
        "address": SENDER_WALLET,
        "progress": "detailed"
    })
    .to_string()
}

#[tokio::test]
async fn tracing_an_address_emits_facts_for_every_transfer_it_made() {
    let harness = harness(
        Arc::new(StubAuthenticator),
        ProgressDetail::Detailed,
        FixtureDataSource::new(vec![transaction()]),
    )
    .await;

    let (status, body) = post(
        &harness.router,
        "/v1/traces",
        Some("Bearer t"),
        &trace_request(),
    )
    .await;
    assert_eq!(status, 200, "{body}");

    let receipt: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(receipt["address"], SENDER_WALLET);
    assert_eq!(receipt["state"], "complete");
    assert_eq!(receipt["transactions_scanned"], 1);
    assert_eq!(receipt["transfers_decoded"], 1);
    assert_eq!(receipt["facts_emitted"], 1);
    assert!(receipt["next_cursor"].is_null());

    // The facts actually reached the sink, in the pinned schema's shape.
    let facts = harness.sink.facts();
    assert_eq!(facts.len(), 1);
    assert_eq!(facts[0].subject_id, SENDER_WALLET);
    assert_eq!(facts[0].predicate, "transferred_to");
    assert_eq!(facts[0].object_id.as_deref(), Some(RECEIVER_WALLET));
    assert_eq!(facts[0].confidence, 1.0);

    harness
        .runtime
        .progress
        .flush(std::time::Duration::from_secs(5))
        .await;
    let stages: Vec<_> = harness
        .progress
        .events()
        .await
        .into_iter()
        .map(|event| event.stage)
        .collect();
    for stage in [
        sact_runtime::ProgressStage::Accepted,
        sact_runtime::ProgressStage::Preparing,
        sact_runtime::ProgressStage::Reading,
        sact_runtime::ProgressStage::Writing,
        sact_runtime::ProgressStage::Complete,
    ] {
        assert!(stages.contains(&stage), "missing {stage:?} in {stages:?}");
    }
}

#[tokio::test]
async fn a_trace_that_hits_its_ceiling_returns_a_cursor_rather_than_running_on() {
    let harness = harness(
        Arc::new(StubAuthenticator),
        ProgressDetail::Lifecycle,
        FixtureDataSource::new(vec![transaction()]).with_next_cursor(SIGNATURE),
    )
    .await;

    let (status, body) = post(
        &harness.router,
        "/v1/traces",
        Some("Bearer t"),
        &trace_request(),
    )
    .await;
    assert_eq!(status, 200, "{body}");

    let receipt: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(receipt["state"], "partial");
    assert_eq!(receipt["next_cursor"], SIGNATURE);
}

#[tokio::test]
async fn a_caller_cannot_ask_for_more_work_than_the_binding_permits() {
    // The runner binding pins maximum_signatures at 10000. The fixture holds
    // one transaction; asking for a million must not widen anything, and the
    // request must still be answered.
    let harness = harness(
        Arc::new(StubAuthenticator),
        ProgressDetail::Lifecycle,
        FixtureDataSource::new(vec![transaction()]),
    )
    .await;

    let greedy = serde_json::json!({
        "binding_id": "solana-transfers",
        "contract": "solana-transfer-facts-v1",
        "address": SENDER_WALLET,
        "maximum_signatures": 1_000_000
    })
    .to_string();

    let (status, body) = post(&harness.router, "/v1/traces", Some("Bearer t"), &greedy).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(harness.sink.facts().len(), 1);
}

#[tokio::test]
async fn a_failed_transaction_emits_no_facts_under_the_default_binding() {
    let mut failed = transaction();
    failed.succeeded = false;

    let harness = harness(
        Arc::new(StubAuthenticator),
        ProgressDetail::Lifecycle,
        FixtureDataSource::new(vec![failed]),
    )
    .await;

    let (status, body) = post(
        &harness.router,
        "/v1/traces",
        Some("Bearer t"),
        &trace_request(),
    )
    .await;
    assert_eq!(status, 200, "{body}");

    let receipt: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(receipt["transactions_scanned"], 1);
    assert_eq!(receipt["transactions_skipped"], 1);
    assert_eq!(receipt["facts_emitted"], 0);
    assert!(
        harness.sink.facts().is_empty(),
        "a transaction that moved nothing is not a fact at confidence 1.0"
    );
}

#[tokio::test]
async fn the_default_deployment_refuses_every_unauthenticated_request() {
    let harness = harness(
        Arc::new(vtrace::DenyAllAuthenticator),
        ProgressDetail::Lifecycle,
        FixtureDataSource::default(),
    )
    .await;

    let (status, body) = post(&harness.router, "/v1/traces", None, &trace_request()).await;
    assert_eq!(status, 401);

    let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(parsed["code"], "unauthenticated");
    assert!(parsed["request_id"].is_string());
    harness
        .runtime
        .progress
        .flush(std::time::Duration::from_secs(5))
        .await;
    let events = harness.progress.events().await;
    assert!(
        events.iter().any(|event| {
            event.request_id.to_string() == parsed["request_id"].as_str().unwrap()
                && event.stage == sact_runtime::ProgressStage::Failed
                && event.code.as_deref() == Some("unauthenticated")
        }),
        "authentication failure must be visible by request id"
    );
}

#[tokio::test]
async fn a_binding_the_deployment_does_not_pin_is_forbidden() {
    let harness = harness(
        Arc::new(StubAuthenticator),
        ProgressDetail::Lifecycle,
        FixtureDataSource::default(),
    )
    .await;
    let invented = trace_request().replace("solana-transfers", "caller-invented");

    let (status, body) = post(&harness.router, "/v1/traces", Some("Bearer t"), &invented).await;
    assert_eq!(status, 403);
    assert!(body.contains(r#""code":"forbidden""#), "{body}");
}

#[tokio::test]
async fn a_caller_cannot_trace_a_binding_through_another_contract() {
    let harness = harness(
        Arc::new(StubAuthenticator),
        ProgressDetail::Lifecycle,
        FixtureDataSource::default(),
    )
    .await;
    let swapped = trace_request().replace("solana-transfer-facts-v1", "some-other-contract");

    let (status, body) = post(&harness.router, "/v1/traces", Some("Bearer t"), &swapped).await;
    assert_eq!(status, 403);
    assert!(
        !body.contains("pinned"),
        "the private detail must not reach the caller: {body}"
    );
}

#[tokio::test]
async fn an_address_that_is_not_an_address_is_refused_before_any_source_is_opened() {
    let harness = harness(
        Arc::new(StubAuthenticator),
        ProgressDetail::Lifecycle,
        FixtureDataSource::new(vec![transaction()]),
    )
    .await;
    let malformed = trace_request().replace(SENDER_WALLET, "definitely-not-an-address");

    let (status, body) = post(&harness.router, "/v1/traces", Some("Bearer t"), &malformed).await;
    assert_eq!(status, 400, "{body}");
    assert!(
        harness.sink.facts().is_empty(),
        "nothing should have been traced"
    );
}

#[tokio::test]
async fn a_malformed_body_gets_the_shared_error_shape_not_a_framework_default() {
    let harness = harness(
        Arc::new(StubAuthenticator),
        ProgressDetail::Disabled,
        FixtureDataSource::default(),
    )
    .await;

    let (status, body) = post(
        &harness.router,
        "/v1/traces",
        Some("Bearer t"),
        "{ not json",
    )
    .await;
    assert_eq!(status, 400);
    assert!(body.contains(r#""code":"invalid_request""#), "{body}");
}

#[tokio::test]
async fn progress_is_capped_by_the_deployment_not_by_the_request() {
    let harness = harness(
        Arc::new(StubAuthenticator),
        ProgressDetail::Lifecycle,
        FixtureDataSource::new(vec![transaction()]),
    )
    .await;

    let (status, _) = post(
        &harness.router,
        "/v1/traces",
        Some("Bearer t"),
        &trace_request(),
    )
    .await;
    assert_eq!(status, 200);

    harness
        .runtime
        .progress
        .flush(std::time::Duration::from_secs(5))
        .await;
    let events = harness.progress.events().await;
    assert!(!events.is_empty());
    // The caller asked for `detailed`; the deployment permits only `lifecycle`.
    assert!(events.iter().all(|event| event.completed_units.is_none()));
}

#[tokio::test]
async fn the_public_description_names_no_endpoint_table_or_credential() {
    let harness = harness(
        Arc::new(StubAuthenticator),
        ProgressDetail::Lifecycle,
        FixtureDataSource::default(),
    )
    .await;

    let (status, body) = get(&harness.router, "/v1/info").await;
    assert_eq!(status, 200);
    for forbidden in [
        "gumpla",
        "facts",
        "clickhouse",
        "mainnet",
        "solana.com",
        "8123",
    ] {
        assert!(!body.contains(forbidden), "{forbidden} leaked: {body}");
    }
}

#[tokio::test]
async fn a_configuration_that_names_an_unmounted_resource_cannot_start() {
    let (scratch, resources_path) = resources_from_templates().await;
    tokio::fs::remove_file(resources_path.join("solana-rpc-primary.json"))
        .await
        .unwrap();

    let paths = RuntimePaths::new(runner_directory().join("config.json"), resources_path);
    let result = sact_runtime::load::<TracerSettings>(&paths, true).await;

    assert!(matches!(
        result,
        Err(sact_runtime::StartupError::Resource(_))
    ));
    drop(scratch);
}

/// Minimal scratch directory helper so the service keeps no test-only
/// dependency on an external crate.
mod tempdir {
    use std::path::{Path, PathBuf};

    pub struct TempDir(PathBuf);

    impl TempDir {
        #[allow(clippy::new_without_default)]
        pub fn new() -> Self {
            static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            let unique = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let path =
                std::env::temp_dir().join(format!("vtrace-test-{}-{unique}", std::process::id()));
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }

        pub fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
}
