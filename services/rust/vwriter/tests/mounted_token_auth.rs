//! The mounted-token boundary as vwriter actually enforces it, over the
//! real router and the configuration that ships in `runners/vwriter`.
//!
//! Two separate facts are established here, and the tests keep them apart:
//! the bearer token proves the caller is the Vworker colocated in this pod,
//! and the `x-valle-*` headers say on whose behalf that Vworker is calling.
//! Neither one alone admits a request.

use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use axum::{Router, body::Body, http::Request};
use http_body_util::BodyExt;
use sact_runtime::{
    AuthError, MountedToken, ProgressDetail, ProgressReporter, RuntimePaths, ServiceRuntime,
    VALLE_DEPLOYMENT_HEADER, VALLE_PRINCIPAL_HEADER, VALLE_SPACE_HEADER, build_router,
};
use tower::ServiceExt;
use uuid::Uuid;
use vwriter::{
    MountedTokenAuthenticator, RequestAuthenticator, TracingAuditRecorder, WriteContext,
    WriterAction, WriterApplication, WriterAuthorizer, WriterError, WriterSettings,
};

/// The deployment id the shipped runner configuration is pinned to.
const DEPLOYMENT: &str = "00000000-0000-0000-0000-000000000001";
const OTHER_DEPLOYMENT: &str = "00000000-0000-0000-0000-0000000000ff";
/// Long enough to satisfy the runtime's minimum, and distinctive enough that
/// a leak into a body, a log, or a `Debug` rendering is unmistakable.
const TOKEN: &str = "mounted-token-fixture-0123456789abcdef";

const REQUEST_BODY: &str = r#"{
  "idempotency_key": "mounted-token-test-1",
  "filename": "facts.csv",
  "declared_media_type": "text/csv",
  "expected_size_bytes": 1024,
  "progress": "disabled"
}"#;

fn runner_directory() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../runners/vwriter")
}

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

/// Writes a token file the way a projected Kubernetes secret would, including
/// the trailing newline that `echo` and most editors leave behind.
async fn token_file(scratch: &tempdir::TempDir, contents: &str) -> PathBuf {
    let path = scratch.path().join("auth-token");
    tokio::fs::write(&path, contents).await.unwrap();
    path
}

/// Captures the context the authenticator built, so a test can assert on the
/// authority the application layer was actually handed rather than inferring
/// it from a status code.
#[derive(Default)]
struct RecordingAuthorizer {
    seen: Mutex<Vec<WriteContext>>,
}

impl RecordingAuthorizer {
    fn contexts(&self) -> Vec<WriteContext> {
        self.seen.lock().unwrap().clone()
    }
}

#[async_trait]
impl WriterAuthorizer for RecordingAuthorizer {
    async fn authorize(
        &self,
        context: &WriteContext,
        _action: WriterAction<'_>,
    ) -> Result<(), WriterError> {
        self.seen.lock().unwrap().push(context.clone());
        Ok(())
    }
}

struct Harness {
    router: Router,
    authorizer: Arc<RecordingAuthorizer>,
    _scratch: tempdir::TempDir,
}

/// Builds the service exactly as `serve` does, except that the token comes
/// from a scratch file rather than a projected secret volume.
async fn harness(authenticator: Arc<dyn RequestAuthenticator>) -> Harness {
    let (scratch, resources_path) = resources_from_templates().await;
    let paths = RuntimePaths::new(runner_directory().join("config.json"), resources_path);
    let (config, _resources) = sact_runtime::load::<WriterSettings>(&paths, true)
        .await
        .expect("the shipped runner configuration must load");

    let identity = config.identity();
    let runtime = Arc::new(ServiceRuntime::new(
        identity.clone(),
        config.runtime.clone(),
        ProgressReporter::new(
            identity,
            ProgressDetail::Disabled,
            Arc::new(sact_runtime::NoopProgressSink),
        ),
    ));
    runtime.lifecycle.mark_ready().unwrap();

    let plan = Arc::new(vwriter::plan(&config));
    plan.validate().unwrap();
    let authorizer = Arc::new(RecordingAuthorizer::default());
    let application = Arc::new(WriterApplication::new(
        runtime.clone(),
        plan,
        authenticator,
        authorizer.clone(),
        Arc::new(TracingAuditRecorder),
    ));

    Harness {
        router: build_router(runtime.clone(), vwriter::http::router(application)),
        authorizer,
        _scratch: scratch,
    }
}

/// A harness whose authenticator is loaded from a freshly written token file.
async fn authenticated_harness(token: &str, deployment: &str) -> Harness {
    let scratch = tempdir::TempDir::new();
    let path = token_file(&scratch, token).await;
    let authenticator =
        MountedTokenAuthenticator::load(&path, Uuid::parse_str(deployment).unwrap())
            .await
            .expect("a well-formed token must load");
    // Removing the file afterwards is the point: the token is read once, at
    // startup, and never reread on the request path.
    drop(scratch);
    harness(Arc::new(authenticator)).await
}

/// One authenticated call, with whichever of the four headers a test chooses
/// to send.
async fn call(
    router: &Router,
    authorization: Option<&str>,
    principal: Option<&str>,
    space: Option<&str>,
    deployment: Option<&str>,
) -> (u16, String) {
    let mut builder = Request::builder()
        .method("POST")
        .uri("/v1/uploads")
        .header("content-type", "application/json");
    for (name, value) in [
        ("authorization", authorization),
        (VALLE_PRINCIPAL_HEADER, principal),
        (VALLE_SPACE_HEADER, space),
        (VALLE_DEPLOYMENT_HEADER, deployment),
    ] {
        if let Some(value) = value {
            builder = builder.header(name, value);
        }
    }
    let response = router
        .clone()
        .oneshot(builder.body(Body::from(REQUEST_BODY.to_owned())).unwrap())
        .await
        .unwrap();
    let status = response.status().as_u16();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8(bytes.to_vec()).unwrap())
}

/// The complete, correct call: valid token plus a full internal identity.
async fn authorized_call(router: &Router) -> (u16, String) {
    call(
        router,
        Some(&format!("Bearer {TOKEN}")),
        Some("principal-1"),
        Some("space-1"),
        Some(DEPLOYMENT),
    )
    .await
}

#[tokio::test]
async fn a_missing_token_file_stops_the_service_before_it_can_serve() {
    let missing = std::env::temp_dir().join("vwriter-absent-auth-token");
    let _ = std::fs::remove_file(&missing);

    let result =
        MountedTokenAuthenticator::load(&missing, Uuid::parse_str(DEPLOYMENT).unwrap()).await;

    assert!(matches!(result, Err(AuthError::Unreadable { .. })));
}

#[tokio::test]
async fn an_empty_token_file_stops_the_service_before_it_can_serve() {
    let scratch = tempdir::TempDir::new();
    let deployment = Uuid::parse_str(DEPLOYMENT).unwrap();

    for contents in ["", "\n"] {
        let path = token_file(&scratch, contents).await;
        assert!(matches!(
            MountedTokenAuthenticator::load(&path, deployment).await,
            Err(AuthError::Empty { .. })
        ));
    }
}

#[tokio::test]
async fn a_request_with_no_authorization_header_is_unauthenticated() {
    let harness = authenticated_harness(TOKEN, DEPLOYMENT).await;

    let (status, body) = call(
        &harness.router,
        None,
        Some("principal-1"),
        Some("space-1"),
        Some(DEPLOYMENT),
    )
    .await;

    assert_eq!(status, 401, "{body}");
    assert!(body.contains(r#""code":"unauthenticated""#), "{body}");
    assert!(harness.authorizer.contexts().is_empty());
}

#[tokio::test]
async fn a_wrong_token_is_unauthenticated_however_close_it_is() {
    let harness = authenticated_harness(TOKEN, DEPLOYMENT).await;

    for wrong in [
        format!("Bearer {}", &TOKEN[..TOKEN.len() - 1]),
        format!("Bearer {TOKEN}x"),
        format!("Bearer {}", "z".repeat(TOKEN.len())),
        // A bare token, with no scheme, is not a bearer credential.
        TOKEN.to_owned(),
    ] {
        let (status, body) = call(
            &harness.router,
            Some(&wrong),
            Some("principal-1"),
            Some("space-1"),
            Some(DEPLOYMENT),
        )
        .await;
        assert_eq!(status, 401, "{wrong} was accepted: {body}");
    }
    assert!(harness.authorizer.contexts().is_empty());
}

#[tokio::test]
async fn a_valid_token_without_an_internal_identity_is_unauthenticated() {
    let harness = authenticated_harness(TOKEN, DEPLOYMENT).await;
    let bearer = format!("Bearer {TOKEN}");

    // Every proper subset of the three identity headers must be refused: a
    // caller that has not said who it acts for is not a caller to guess at.
    for (principal, space, deployment) in [
        (None, None, None),
        (Some("principal-1"), None, None),
        (None, Some("space-1"), None),
        (None, None, Some(DEPLOYMENT)),
        (Some("principal-1"), Some("space-1"), None),
        (Some("principal-1"), None, Some(DEPLOYMENT)),
        (None, Some("space-1"), Some(DEPLOYMENT)),
    ] {
        let (status, body) =
            call(&harness.router, Some(&bearer), principal, space, deployment).await;
        assert_eq!(
            status, 401,
            "{principal:?}/{space:?}/{deployment:?}: {body}"
        );
    }
    assert!(harness.authorizer.contexts().is_empty());
}

#[tokio::test]
async fn a_valid_token_aimed_at_another_deployment_is_forbidden() {
    let harness = authenticated_harness(TOKEN, DEPLOYMENT).await;

    let (status, body) = call(
        &harness.router,
        Some(&format!("Bearer {TOKEN}")),
        Some("principal-1"),
        Some("space-1"),
        Some(OTHER_DEPLOYMENT),
    )
    .await;

    // 403, not 401: the credential is genuine, and this is an authorization
    // decision about which revision it may address.
    assert_eq!(status, 403, "{body}");
    assert!(body.contains(r#""code":"forbidden""#), "{body}");
    assert!(harness.authorizer.contexts().is_empty());
}

#[tokio::test]
async fn a_malformed_deployment_header_is_unauthenticated_rather_than_forbidden() {
    let harness = authenticated_harness(TOKEN, DEPLOYMENT).await;

    let (status, body) = call(
        &harness.router,
        Some(&format!("Bearer {TOKEN}")),
        Some("principal-1"),
        Some("space-1"),
        Some("not-a-uuid"),
    )
    .await;

    assert_eq!(status, 401, "{body}");
}

#[tokio::test]
async fn a_correct_token_and_identity_produce_the_exact_authoritative_context() {
    let harness = authenticated_harness(TOKEN, DEPLOYMENT).await;

    let (_status, _body) = authorized_call(&harness.router).await;

    assert_eq!(
        harness.authorizer.contexts(),
        vec![WriteContext {
            principal_id: "principal-1".into(),
            space_id: "space-1".into(),
            // The deployment comes from this service's own immutable
            // configuration, never from the header the caller sent.
            deployment_id: Some(Uuid::parse_str(DEPLOYMENT).unwrap()),
        }]
    );
}

#[tokio::test]
async fn the_token_never_appears_in_a_response_body_a_debug_rendering_or_an_error() {
    let harness = authenticated_harness(TOKEN, DEPLOYMENT).await;

    let (_, accepted) = authorized_call(&harness.router).await;
    let (_, refused) = call(
        &harness.router,
        Some(&format!("Bearer {TOKEN}")),
        Some("principal-1"),
        Some("space-1"),
        Some(OTHER_DEPLOYMENT),
    )
    .await;
    let (_, unauthenticated) = call(&harness.router, None, None, None, None).await;

    let token = MountedToken::from_bytes("scratch", TOKEN.as_bytes()).unwrap();
    let debug = format!("{token:?}");
    let error = format!(
        "{:?}",
        token.verify_bearer(Some("Bearer wrong-token-value"))
    );

    for rendering in [accepted, refused, unauthenticated, debug, error] {
        assert!(!rendering.contains(TOKEN), "the token leaked: {rendering}");
    }
}

#[tokio::test]
async fn health_endpoints_stay_reachable_without_any_credential() {
    let harness = authenticated_harness(TOKEN, DEPLOYMENT).await;

    for path in ["/health/live", "/health/ready"] {
        let response = harness
            .router
            .clone()
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status().as_u16(), 200, "{path}");
    }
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
            let path = std::env::temp_dir()
                .join(format!("vwriter-auth-test-{}-{unique}", std::process::id()));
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
