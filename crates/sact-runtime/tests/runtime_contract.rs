//! End-to-end checks of the behavior Valled depends on: readiness, admission
//! control, deadlines, the drain, and a failed startup.

use std::{
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use async_trait::async_trait;
use axum::{Router, extract::State, routing::get};
use http_body_util::BodyExt;
use sact_runtime::{
    ProgressReporter, ReadinessProbe, RuntimeSettings, ServiceError, ServiceIdentity,
    ServiceRuntime, build_router, serve,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::Notify,
};
use tower::ServiceExt;
use uuid::Uuid;

fn settings(port: u16, maximum_in_flight: u32, request_timeout_seconds: u64) -> RuntimeSettings {
    RuntimeSettings {
        listen_address: SocketAddr::from(([127, 0, 0, 1], port)),
        maximum_in_flight,
        shutdown_grace_seconds: 30,
        request_timeout_seconds,
        readiness_interval_seconds: 10,
        readiness_failure_threshold: 3,
    }
}

fn runtime(settings: RuntimeSettings) -> Arc<ServiceRuntime> {
    let identity = ServiceIdentity {
        deployment_id: Uuid::nil(),
        service_id: "vwriter".into(),
    };
    let progress = ProgressReporter::disabled(identity.clone());
    Arc::new(ServiceRuntime::new(identity, settings, progress))
}

/// Routes used by the router-level tests: one that blocks until released, one
/// that sleeps past any deadline, and one that always fails.
fn service_routes(gate: Arc<Notify>) -> Router {
    async fn blocking(State(gate): State<Arc<Notify>>) -> &'static str {
        gate.notified().await;
        "done"
    }
    async fn slow() -> &'static str {
        tokio::time::sleep(Duration::from_secs(120)).await;
        "never"
    }
    async fn refused() -> Result<&'static str, ServiceError> {
        Err(ServiceError::forbidden().with_private_detail("binding candidate-writer not in plan"))
    }

    Router::new()
        .route("/blocking", get(blocking))
        .route("/slow", get(slow))
        .route("/refused", get(refused))
        .with_state(gate)
}

async fn call(router: &Router, path: &str) -> (u16, String) {
    let request = axum::http::Request::builder()
        .uri(path)
        .body(axum::body::Body::empty())
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status().as_u16();
    let header = response
        .headers()
        .get("x-request-id")
        .map(|value| value.to_str().unwrap().to_owned())
        .unwrap_or_default();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let body = String::from_utf8(bytes.to_vec()).unwrap();
    (status, format!("{header}\n{body}"))
}

#[tokio::test]
async fn readiness_is_false_until_started_and_false_again_while_draining() {
    let runtime = runtime(settings(8080, 4, 60));
    let router = build_router(runtime.clone(), service_routes(Arc::new(Notify::new())));

    let (status, body) = call(&router, "/health/ready").await;
    assert_eq!(status, 503, "a starting replica must not receive work");
    assert!(body.contains(r#""state":"starting""#), "{body}");

    let (status, _) = call(&router, "/health/live").await;
    assert_eq!(status, 200, "a starting replica is still alive");

    runtime.lifecycle.mark_ready().unwrap();
    let (status, body) = call(&router, "/health/ready").await;
    assert_eq!(status, 200);
    assert!(body.contains(r#""ready":true"#), "{body}");

    runtime.lifecycle.begin_drain().unwrap();
    let (status, body) = call(&router, "/health/ready").await;
    assert_eq!(status, 503, "a draining replica must stop receiving work");
    assert!(body.contains(r#""state":"draining""#), "{body}");

    let (status, _) = call(&router, "/health/live").await;
    assert_eq!(status, 200, "a draining replica is still alive");
}

#[tokio::test]
async fn every_error_carries_one_request_id_in_both_the_header_and_the_body() {
    let runtime = runtime(settings(8080, 4, 60));
    runtime.lifecycle.mark_ready().unwrap();
    let router = build_router(runtime, service_routes(Arc::new(Notify::new())));

    let (status, response) = call(&router, "/refused").await;
    assert_eq!(status, 403);

    let (header, body) = response.split_once('\n').unwrap();
    let parsed: serde_json::Value = serde_json::from_str(body).unwrap();
    assert_eq!(parsed["code"], "forbidden");
    assert_eq!(parsed["retryable"], false);
    assert_eq!(parsed["request_id"], header);
    assert!(
        !body.contains("candidate-writer"),
        "the private detail must not reach the caller: {body}"
    );
}

#[tokio::test]
async fn work_beyond_the_in_flight_ceiling_waits_for_a_permit() {
    let gate = Arc::new(Notify::new());
    let runtime = runtime(settings(8080, 1, 60));
    runtime.lifecycle.mark_ready().unwrap();
    let router = build_router(runtime.clone(), service_routes(gate.clone()));

    let first = {
        let router = router.clone();
        tokio::spawn(async move { call(&router, "/blocking").await })
    };
    wait_until(|| runtime.in_flight() == 1).await;

    let second = {
        let router = router.clone();
        tokio::spawn(async move { call(&router, "/blocking").await })
    };
    // The ceiling is one, so the second request must still be queued.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!second.is_finished());
    assert_eq!(runtime.available_capacity(), 0);

    gate.notify_waiters();
    let (status, _) = first.await.unwrap();
    assert_eq!(status, 200);

    wait_until(|| runtime.in_flight() == 1).await;
    gate.notify_waiters();
    let (status, _) = second.await.unwrap();
    assert_eq!(
        status, 200,
        "the queued request runs once a permit frees up"
    );
}

#[tokio::test]
async fn a_request_queued_for_capacity_is_rejected_cleanly_when_draining_starts() {
    let gate = Arc::new(Notify::new());
    let runtime = runtime(settings(8080, 1, 60));
    runtime.lifecycle.mark_ready().unwrap();
    let router = build_router(runtime.clone(), service_routes(gate.clone()));

    let running = {
        let router = router.clone();
        tokio::spawn(async move { call(&router, "/blocking").await })
    };
    wait_until(|| runtime.in_flight() == 1).await;

    let queued = {
        let router = router.clone();
        tokio::spawn(async move { call(&router, "/blocking").await })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!queued.is_finished());

    runtime.lifecycle.begin_drain().unwrap();

    let (status, body) = tokio::time::timeout(Duration::from_secs(5), queued)
        .await
        .expect("the queued request must be released when the drain starts")
        .unwrap();
    assert_eq!(status, 503);
    assert!(body.contains(r#""code":"service_unavailable""#), "{body}");
    assert!(body.contains(r#""retryable":true"#), "{body}");

    // Work already running is allowed to finish.
    gate.notify_waiters();
    let (status, _) = running.await.unwrap();
    assert_eq!(status, 200);
}

#[tokio::test]
async fn a_request_that_overruns_its_deadline_becomes_operation_timeout() {
    let runtime = runtime(settings(8080, 4, 1));
    runtime.lifecycle.mark_ready().unwrap();
    let router = build_router(runtime.clone(), service_routes(Arc::new(Notify::new())));

    let started = Instant::now();
    let (status, body) = call(&router, "/slow").await;

    assert_eq!(status, 504);
    assert!(body.contains(r#""code":"operation_timeout""#), "{body}");
    assert!(body.contains(r#""retryable":true"#), "{body}");
    assert!(started.elapsed() < Duration::from_secs(10));
    // The permit is released even though the handler was cancelled.
    wait_until(|| runtime.in_flight() == 0).await;
}

#[tokio::test]
async fn a_failed_startup_probe_stops_the_service_with_a_nonzero_outcome() {
    struct BrokenBackend;

    #[async_trait]
    impl ReadinessProbe for BrokenBackend {
        async fn check(&self) -> Result<(), ServiceError> {
            Err(ServiceError::backend_unavailable()
                .with_private_detail("connect to minio-primary refused"))
        }
    }

    let runtime = runtime(settings(free_port().await, 4, 60));
    let result = tokio::time::timeout(
        Duration::from_secs(60),
        serve(runtime.clone(), Router::new(), Arc::new(BrokenBackend)),
    )
    .await
    .expect("a failed startup must not hang");

    assert!(matches!(
        result,
        Err(sact_runtime::StartupError::Readiness(_))
    ));
    assert_eq!(
        runtime.lifecycle.state(),
        sact_runtime::LifecycleState::Failed
    );
}

#[cfg(unix)]
#[tokio::test]
async fn sigterm_flips_readiness_to_false_and_drains_active_requests() {
    let gate = Arc::new(Notify::new());
    let port = free_port().await;
    let address = SocketAddr::from(([127, 0, 0, 1], port));
    let runtime = runtime(settings(port, 4, 60));

    let server = {
        let runtime = runtime.clone();
        let routes = service_routes(gate.clone());
        tokio::spawn(
            async move { serve(runtime, routes, Arc::new(sact_runtime::AlwaysReady)).await },
        )
    };
    wait_for_status(address, "/health/ready", 200).await;

    // One request in flight, parked inside the handler.
    let active = tokio::spawn(async move { http_get(address, "/blocking").await });
    wait_until(|| runtime.in_flight() == 1).await;

    let pid = std::process::id();
    std::process::Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .status()
        .expect("failed to send SIGTERM");

    // Readiness must go false before the process goes away, so Valled can move
    // traffic off this replica.
    wait_until(|| runtime.lifecycle.is_draining()).await;
    assert!(!runtime.lifecycle.is_ready());

    gate.notify_waiters();
    let (status, _) = tokio::time::timeout(Duration::from_secs(10), active)
        .await
        .expect("the in-flight request must be allowed to finish")
        .unwrap();
    assert_eq!(status, 200);

    tokio::time::timeout(Duration::from_secs(30), server)
        .await
        .expect("the server must exit after draining")
        .unwrap()
        .unwrap();
    assert_eq!(
        runtime.lifecycle.state(),
        sact_runtime::LifecycleState::Stopped
    );
}

#[tokio::test]
async fn work_still_running_at_the_grace_deadline_is_cancelled() {
    let port = free_port().await;
    let address = SocketAddr::from(([127, 0, 0, 1], port));
    let mut settings = settings(port, 4, 600);
    settings.shutdown_grace_seconds = 1;
    let runtime = runtime(settings);

    let server = {
        let runtime = runtime.clone();
        let routes = service_routes(Arc::new(Notify::new()));
        tokio::spawn(
            async move { serve(runtime, routes, Arc::new(sact_runtime::AlwaysReady)).await },
        )
    };
    wait_for_status(address, "/health/ready", 200).await;

    // `/slow` sleeps for two minutes; the one-second grace window must win.
    tokio::spawn(async move { http_get(address, "/slow").await });
    wait_until(|| runtime.in_flight() == 1).await;

    runtime.lifecycle.begin_drain().unwrap();
    tokio::time::timeout(Duration::from_secs(20), server)
        .await
        .expect("the grace deadline must cancel work that overruns it")
        .unwrap()
        .unwrap();
}

async fn free_port() -> u16 {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    port
}

/// Minimal HTTP/1.1 GET so the tests need no client dependency.
async fn http_get(address: SocketAddr, path: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let request = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();

    let mut buffer = Vec::new();
    stream.read_to_end(&mut buffer).await.unwrap();
    let text = String::from_utf8_lossy(&buffer).into_owned();
    let status = text
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .unwrap_or(0);
    (status, text)
}

async fn wait_for_status(address: SocketAddr, path: &str, expected: u16) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Ok(stream) = TcpStream::connect(address).await {
            drop(stream);
            let (status, _) = http_get(address, path).await;
            if status == expected {
                return;
            }
        }
        assert!(Instant::now() < deadline, "timed out waiting for {path}");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn wait_until(mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !condition() {
        assert!(Instant::now() < deadline, "condition never became true");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
