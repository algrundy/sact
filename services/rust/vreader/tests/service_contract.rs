//! Vreader over its real transport, using the configuration and resource
//! templates that ship in `runners/vreader`.

use std::{path::PathBuf, sync::Arc};

use async_trait::async_trait;
use axum::{Router, body::Body, http::Request};
use http_body_util::BodyExt;
use sact_runtime::{
    ProgressDetail, ProgressReporter, ProgressSettings, RecordingProgressSink, RuntimePaths,
    ServiceRuntime, build_router,
};
use tower::ServiceExt;
use vreader::{
    PlanAuthorizer, PresentedCredential, ReadContext, ReaderApplication, ReaderError,
    ReaderSettings, RequestAuthenticator, TracingAuditRecorder,
};

/// Stands in for the VGate-issued assertion that will replace
/// `DenyAllAuthenticator`.
#[derive(Debug)]
struct StubAuthenticator;

#[async_trait]
impl RequestAuthenticator for StubAuthenticator {
    async fn authenticate(
        &self,
        presented: &PresentedCredential,
    ) -> Result<ReadContext, ReaderError> {
        if !presented.is_present() {
            return Err(ReaderError::Unauthenticated);
        }
        Ok(ReadContext {
            principal_id: "principal-1".into(),
            space_id: "space-1".into(),
            deployment_id: None,
        })
    }
}

fn runner_directory() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../runners/vreader")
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

struct Harness {
    router: Router,
    runtime: Arc<ServiceRuntime>,
    progress: Arc<RecordingProgressSink>,
    _scratch: tempdir::TempDir,
}

async fn harness(
    authenticator: Arc<dyn RequestAuthenticator>,
    progress_ceiling: ProgressDetail,
) -> Harness {
    let (scratch, resources_path) = resources_from_templates().await;
    let paths = RuntimePaths::new(runner_directory().join("config.json"), resources_path);

    let (mut config, _resources) = sact_runtime::load::<ReaderSettings>(&paths, true)
        .await
        .expect("the shipped runner configuration must load");
    config.progress = ProgressSettings {
        maximum_detail: progress_ceiling,
    };

    let sink = Arc::new(RecordingProgressSink::default());
    let identity = config.identity();
    let runtime = Arc::new(ServiceRuntime::new(
        identity.clone(),
        config.runtime.clone(),
        ProgressReporter::new(identity, progress_ceiling, sink.clone()),
    ));
    runtime.lifecycle.mark_ready().unwrap();

    let plan = Arc::new(vreader::plan(&config));
    plan.validate().unwrap();
    let application = Arc::new(ReaderApplication::new(
        runtime.clone(),
        plan.clone(),
        authenticator,
        Arc::new(PlanAuthorizer::new(plan)),
        Arc::new(TracingAuditRecorder),
    ));

    Harness {
        router: build_router(runtime.clone(), vreader::http::router(application)),
        runtime,
        progress: sink,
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

const READ: &str = r#"{
  "binding_id": "documents",
  "contract": "document",
  "input": { "kind": "query", "parameters": {} },
  "maximum_rows": 100,
  "cursor": null,
  "progress": "detailed"
}"#;

#[tokio::test]
async fn the_default_deployment_refuses_every_unauthenticated_request() {
    let harness = harness(
        Arc::new(vreader::DenyAllAuthenticator),
        ProgressDetail::Lifecycle,
    )
    .await;

    let (status, body) = post(&harness.router, "/v1/reads", None, READ).await;
    assert_eq!(status, 401);

    let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(parsed["code"], "unauthenticated");
    assert!(parsed["request_id"].is_string());
}

#[tokio::test]
async fn a_binding_the_deployment_does_not_pin_is_forbidden() {
    let harness = harness(Arc::new(StubAuthenticator), ProgressDetail::Lifecycle).await;
    let invented = READ.replace(r#""documents""#, r#""caller-invented""#);

    let (status, body) = post(&harness.router, "/v1/reads", Some("Bearer t"), &invented).await;
    assert_eq!(status, 403);
    assert!(body.contains(r#""code":"forbidden""#), "{body}");
    assert!(harness.progress.events().await.is_empty());
}

#[tokio::test]
async fn a_caller_cannot_read_a_binding_through_another_contract() {
    let harness = harness(Arc::new(StubAuthenticator), ProgressDetail::Lifecycle).await;
    let swapped = READ.replace(
        r#""contract": "document""#,
        r#""contract": "fact-candidate""#,
    );

    let (status, body) = post(&harness.router, "/v1/reads", Some("Bearer t"), &swapped).await;
    assert_eq!(status, 403);
    assert!(
        !body.contains("pinned"),
        "the private detail must not reach the caller: {body}"
    );
}

#[tokio::test]
async fn an_authorized_request_reaches_the_adapter_boundary_and_says_so_honestly() {
    let harness = harness(Arc::new(StubAuthenticator), ProgressDetail::Lifecycle).await;

    let (status, body) = post(&harness.router, "/v1/reads", Some("Bearer t"), READ).await;
    assert_eq!(
        status, 501,
        "no read adapter is wired yet, and the service must not pretend otherwise: {body}"
    );
    assert!(body.contains(r#""code":"not_implemented""#), "{body}");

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
async fn a_malformed_body_gets_the_shared_error_shape_not_a_framework_default() {
    let harness = harness(Arc::new(StubAuthenticator), ProgressDetail::Disabled).await;

    let (status, body) = post(&harness.router, "/v1/reads", Some("Bearer t"), "{ not json").await;
    assert_eq!(status, 400);
    assert!(body.contains(r#""code":"invalid_request""#), "{body}");
}

#[tokio::test]
async fn the_public_description_names_no_bucket_prefix_or_credential() {
    let harness = harness(Arc::new(StubAuthenticator), ProgressDetail::Lifecycle).await;

    let (status, body) = get(&harness.router, "/v1/info").await;
    assert_eq!(status, 200);
    for forbidden in ["valle-documents", "objects", "minio", "minioadmin", "9000"] {
        assert!(!body.contains(forbidden), "{forbidden} leaked: {body}");
    }
}

#[tokio::test]
async fn a_configuration_that_names_an_unmounted_resource_cannot_start() {
    let (scratch, resources_path) = resources_from_templates().await;
    tokio::fs::remove_file(resources_path.join("minio-primary.json"))
        .await
        .unwrap();

    let paths = RuntimePaths::new(runner_directory().join("config.json"), resources_path);
    let result = sact_runtime::load::<ReaderSettings>(&paths, true).await;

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
                std::env::temp_dir().join(format!("vreader-test-{}-{unique}", std::process::id()));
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
