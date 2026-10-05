use async_trait::async_trait;
use axum::{body::Body, http::Request};
use http_body_util::BodyExt;
use sact_runtime::{
    MountedToken, NativeServiceInvocation, NoopProgressSink, ProgressDetail, ProgressReporter,
    ReadinessProbe, Secret, ServiceError, ServiceRuntime, ServiceSettings,
};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};
use tower::ServiceExt;
use valle_core::{
    context::ExecutionContext,
    jobs::TypedObjectRef,
    objects::{ContentDigest, ObjectRef},
};
use vextract::{
    app::{Adapters, ExtractionApplication},
    auth::{Authenticator, MountedAuthenticator, PresentedCredential},
    config::{ExtractConfig, ExtractionBinding, ExtractionLimits, ObjectScope},
    model::*,
    ports::*,
    recipe::*,
};

const TOKEN: &str = "vextract-test-bearer-token-only";
const SOURCE: &[u8] = br#"{"signature":"seed-signature","amount":"18446744073709551615"}"#;
fn config() -> ExtractConfig {
    serde_json::from_str(include_str!("../../../../runners/vextract/config.json")).unwrap()
}
fn credential() -> PresentedCredential {
    PresentedCredential {
        authorization: Some(Secret::new(format!("Bearer {TOKEN}"))),
        principal_id: Some("operator".into()),
        space_id: Some("research".into()),
        deployment_id: Some(config().deployment_id.to_string()),
    }
}
fn auth() -> Arc<MountedAuthenticator> {
    Arc::new(MountedAuthenticator::new(
        MountedToken::from_bytes("test", TOKEN.as_bytes()).unwrap(),
        config().deployment_id,
    ))
}
fn object(prefix: &str, bytes: &[u8]) -> ObjectRef {
    let digest = ContentDigest::blake3(blake3::hash(bytes).to_hex().to_string()).unwrap();
    ObjectRef::immutable(
        "primary",
        "valle-documents",
        format!("{prefix}/{}.json", digest.hex()),
        digest,
        bytes.len() as u64,
        "application/json",
    )
    .unwrap()
}
fn invocation() -> NativeServiceInvocation {
    NativeServiceInvocation {
        schema_version: 1,
        job_id: "job-1".into(),
        idempotency_key: "job-1".into(),
        execution: ExecutionContext::public("exec-1", "trace-1"),
        binding_id: "transaction-seeds".into(),
        inputs: vec![TypedObjectRef {
            contract: config().service.bindings["transaction-seeds"]
                .input_contract
                .clone(),
            object: object("sources", SOURCE),
        }],
        transform: None,
    }
}
fn app() -> (ExtractionApplication, Arc<ServiceRuntime>) {
    let config = config();
    config.validate().unwrap();
    let runtime = Arc::new(ServiceRuntime::new(
        config.identity(),
        config.runtime.clone(),
        ProgressReporter::new(
            config.identity(),
            ProgressDetail::Disabled,
            Arc::new(NoopProgressSink),
        ),
    ));
    (
        ExtractionApplication::new(runtime.clone(), config.service, auth()).unwrap(),
        runtime,
    )
}
struct FixtureReader;
#[async_trait]
impl DocumentReader for FixtureReader {
    fn version(&self) -> &str {
        "fixture-reader-v1"
    }
    fn supports(&self, recipe: &Recipe) -> bool {
        recipe.reader == "xberg-v1"
    }
    async fn check(&self) -> Result<(), ServiceError> {
        Ok(())
    }
    async fn read(
        &self,
        _: &[u8],
        _: &str,
        _: &ExtractionLimits,
    ) -> Result<ParsedDocument, ServiceError> {
        Ok(ParsedDocument {
            elements: vec![Element {
                id: "signature".into(),
                text: "seed-signature".into(),
                location: SourceLocation::JsonPointer {
                    pointer: "/signature".into(),
                },
            }],
            structure: serde_json::json!({}),
        })
    }
}
struct FixtureExecutor {
    invalid_evidence: bool,
}
#[async_trait]
impl RecipeExecutor for FixtureExecutor {
    fn version(&self) -> &str {
        "fixture-executor-v1"
    }
    fn supports(&self, recipe: &Recipe) -> bool {
        matches!(recipe.strategy, Strategy::Rules { .. })
    }
    async fn check(&self) -> Result<(), ServiceError> {
        Ok(())
    }
    async fn extract(
        &self,
        _: &ParsedDocument,
        _: &Recipe,
        _: &ExtractionLimits,
    ) -> Result<ExtractionOutput, ServiceError> {
        Ok(ExtractionOutput {
            records: vec![ExtractedRecord {
                fields: BTreeMap::from([(
                    "signature".into(),
                    ExtractedField {
                        value: "seed-signature".into(),
                        evidence: vec![
                            if self.invalid_evidence {
                                "invented"
                            } else {
                                "signature"
                            }
                            .into(),
                        ],
                    },
                )]),
            }],
            rejected_records: 0,
            diagnostic_codes: vec![],
        })
    }
}
#[derive(Default)]
struct FixtureStore {
    reads: AtomicUsize,
    committed: Mutex<BTreeMap<String, (String, StoredExtraction)>>,
    manifests: Mutex<Vec<ExtractionManifest>>,
    corrupt_input: bool,
    fail_commit: bool,
}
#[async_trait]
impl ArtifactStore for FixtureStore {
    async fn check(&self, _: &ExtractionBinding) -> Result<(), ServiceError> {
        Ok(())
    }
    async fn read(&self, _: &ObjectScope, _: &ObjectRef, _: u64) -> Result<Vec<u8>, ServiceError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        Ok(if self.corrupt_input {
            b"corrupt".to_vec()
        } else {
            SOURCE.to_vec()
        })
    }
    async fn lookup(
        &self,
        _: &ObjectScope,
        id: &CommitIdentity,
    ) -> Result<Option<StoredExtraction>, ServiceError> {
        match self.committed.lock().unwrap().get(&id.key) {
            Some((fingerprint, _)) if fingerprint != &id.fingerprint => {
                Err(ServiceError::idempotency_conflict())
            }
            Some((_, stored)) => Ok(Some(stored.clone())),
            None => Ok(None),
        }
    }
    async fn commit(
        &self,
        scope: &ObjectScope,
        id: &CommitIdentity,
        bytes: &[u8],
        records: u64,
    ) -> Result<ObjectRef, ServiceError> {
        if self.fail_commit {
            return Err(ServiceError::commit_unknown());
        }
        let object = object(&scope.prefix, bytes);
        self.manifests
            .lock()
            .unwrap()
            .push(serde_json::from_slice(bytes).unwrap());
        self.committed.lock().unwrap().insert(
            id.key.clone(),
            (
                id.fingerprint.clone(),
                StoredExtraction {
                    object: object.clone(),
                    records,
                },
            ),
        );
        Ok(object)
    }
}
fn wired(store: Arc<FixtureStore>, invalid_evidence: bool) -> ExtractionApplication {
    app()
        .0
        .with_adapters(
            "transaction-seeds",
            Adapters {
                reader: Arc::new(FixtureReader),
                executor: Arc::new(FixtureExecutor { invalid_evidence }),
                store,
            },
        )
        .unwrap()
}

#[test]
fn runner_and_recipe_are_valid_and_digest_covers_configuration() {
    let config = config();
    config.validate().unwrap();
    assert_eq!(config.service.required_connections().len(), 1);
    let recipe = &config.service.bindings["transaction-seeds"].recipe;
    let document: Recipe =
        serde_json::from_str(include_str!("../../../../runners/vextract/recipe.json")).unwrap();
    assert_eq!(recipe.digest().unwrap(), document.digest().unwrap());
    let mut changed = recipe.clone();
    changed.revision += 1;
    assert_ne!(recipe.digest().unwrap(), changed.digest().unwrap());
    if let Strategy::Rules { selectors } = &mut changed.strategy {
        selectors.remove("signature");
    }
    assert!(changed.validate().is_err());
    let mut value = serde_json::to_value(recipe).unwrap();
    value["arbitrary_code"] = "run()".into();
    assert!(serde_json::from_value::<Recipe>(value).is_err());
}
#[test]
fn exact_numbers_and_location_checks() {
    assert!(ValueType::IntegerString.accepts(&"18446744073709551615".into()));
    assert!(!ValueType::IntegerString.accepts(&serde_json::json!(42)));
    assert!(!ValueType::DecimalString.accepts(&"1e20".into()));
    assert!(ValueType::DecimalString.accepts(&"-42.125".into()));
    let binding = &config().service.bindings["transaction-seeds"];
    assert!(!binding.input.contains(&object("sources-other", SOURCE)));
    let mut bad = binding.clone();
    bad.input.prefix = "sources/../secret".into();
    assert!(bad.validate().is_err());
    let mut recipe = binding.recipe.clone();
    if let Strategy::Rules { selectors } = &mut recipe.strategy {
        selectors.insert(
            "signature".into(),
            Selector::JsonPointer {
                pointer: "/bad~2escape".into(),
            },
        );
    }
    assert!(recipe.validate().is_err());
}
#[tokio::test]
async fn incomplete_scaffold_is_not_ready_or_successful() {
    let (app, _) = app();
    assert_eq!(app.check().await.unwrap_err().http_status, 501);
    assert_eq!(
        app.invoke(&credential(), invocation())
            .await
            .unwrap_err()
            .http_status,
        501
    );
}
#[tokio::test]
async fn mounted_authentication_requires_identity_and_deployment() {
    assert!(
        auth()
            .authenticate(&PresentedCredential::default())
            .await
            .is_err()
    );
    let mut wrong = credential();
    wrong.authorization = Some(Secret::new("Bearer not-the-test-token".into()));
    assert_eq!(
        auth().authenticate(&wrong).await.unwrap_err().http_status,
        401
    );
    wrong = credential();
    wrong.deployment_id = Some(uuid::Uuid::now_v7().to_string());
    assert_eq!(
        auth().authenticate(&wrong).await.unwrap_err().http_status,
        403
    );
    wrong = credential();
    wrong.space_id = None;
    assert_eq!(
        auth().authenticate(&wrong).await.unwrap_err().http_status,
        401
    );
}
#[tokio::test]
async fn authority_is_checked_before_loading_objects() {
    let store = Arc::new(FixtureStore::default());
    let app = wired(store.clone(), false);
    let mut wrong = credential();
    wrong.space_id = Some("other-customer".into());
    assert_eq!(
        app.invoke(&wrong, invocation())
            .await
            .unwrap_err()
            .http_status,
        403
    );
    let mut job = invocation();
    job.inputs[0].object = object("sources-other", SOURCE);
    assert_eq!(
        app.invoke(&credential(), job)
            .await
            .unwrap_err()
            .http_status,
        403
    );
    let mut job = invocation();
    job.binding_id = "missing".into();
    assert_eq!(
        app.invoke(&credential(), job)
            .await
            .unwrap_err()
            .http_status,
        403
    );
    let mut job = invocation();
    job.execution.deadline_unix_ms = Some(1);
    assert_eq!(
        app.invoke(&credential(), job)
            .await
            .unwrap_err()
            .http_status,
        504
    );
    assert_eq!(store.reads.load(Ordering::SeqCst), 0);
}
#[tokio::test]
async fn happy_path_keeps_evidence_and_reuses_committed_result() {
    let store = Arc::new(FixtureStore::default());
    let app = wired(store.clone(), false);
    app.check().await.unwrap();
    let first = app.invoke(&credential(), invocation()).await.unwrap();
    let second = app.invoke(&credential(), invocation()).await.unwrap();
    assert_eq!(first, second);
    assert_eq!(first.outputs[0].emitted_records, 1);
    assert_eq!(store.reads.load(Ordering::SeqCst), 1);
    let manifests = store.manifests.lock().unwrap();
    assert_eq!(manifests.len(), 1);
    assert_eq!(manifests[0].source, invocation().inputs[0].object);
    assert_eq!(
        manifests[0].output.records[0].fields["signature"].evidence,
        ["signature"]
    );
    assert_eq!(manifests[0].reader_version, "fixture-reader-v1");
}
#[tokio::test]
async fn changed_input_cannot_reuse_an_idempotency_key() {
    let store = Arc::new(FixtureStore::default());
    let app = wired(store.clone(), false);
    app.invoke(&credential(), invocation()).await.unwrap();
    let mut changed = invocation();
    changed.inputs[0].object = object("sources", b"new input");
    assert_eq!(
        app.invoke(&credential(), changed)
            .await
            .unwrap_err()
            .http_status,
        409
    );
    assert_eq!(store.reads.load(Ordering::SeqCst), 1);
}
#[tokio::test]
async fn corruption_invalid_evidence_and_ambiguous_commit_cannot_report_success() {
    let store = Arc::new(FixtureStore {
        corrupt_input: true,
        ..Default::default()
    });
    assert_eq!(
        wired(store.clone(), false)
            .invoke(&credential(), invocation())
            .await
            .unwrap_err()
            .code,
        "input_digest_mismatch"
    );
    assert!(store.manifests.lock().unwrap().is_empty());
    let store = Arc::new(FixtureStore::default());
    assert_eq!(
        wired(store.clone(), true)
            .invoke(&credential(), invocation())
            .await
            .unwrap_err()
            .code,
        "invalid_extraction_output"
    );
    assert!(store.manifests.lock().unwrap().is_empty());
    let store = Arc::new(FixtureStore {
        fail_commit: true,
        ..Default::default()
    });
    assert_eq!(
        wired(store, false)
            .invoke(&credential(), invocation())
            .await
            .unwrap_err()
            .code,
        "commit_unknown"
    );
}
#[tokio::test]
async fn real_http_contract_returns_correlated_errors() {
    let (app, runtime) = app();
    runtime.lifecycle.mark_ready().unwrap(); // Test the handler independently of the missing-adapter probe.
    let router = sact_runtime::build_router(runtime, vextract::http::router(Arc::new(app)));
    let body = serde_json::to_vec(&invocation()).unwrap();
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/invoke")
                .header("content-type", "application/json")
                .body(Body::from(body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), 401);
    assert!(response.headers().contains_key("x-request-id"));
    let response = router
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/invoke")
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {TOKEN}"))
                .header(sact_runtime::VALLE_PRINCIPAL_HEADER, "operator")
                .header(sact_runtime::VALLE_SPACE_HEADER, "research")
                .header(
                    sact_runtime::VALLE_DEPLOYMENT_HEADER,
                    config().deployment_id.to_string(),
                )
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), 501);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["retryable"], false);
    assert!(value["request_id"].is_string());
    assert!(!String::from_utf8(bytes.to_vec()).unwrap().contains(TOKEN));
}
