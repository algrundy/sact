//! Closing the HTTP request is how Vworker cancels a capture.
//!
//! Vworker abandons an invocation by dropping its request, so the service
//! must treat a closed connection as cancellation: kill and reap the capture
//! worker, release the receiver, and commit nothing. This drives the real
//! router over a real socket rather than calling the receiver directly.
mod common;
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio::io::AsyncWriteExt;
use vrf::device::{lock::DeviceLock, process::ProcessReceiver};

#[cfg(unix)]
fn blocking_worker(dir: &std::path::Path) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let script = dir.join("blocking-worker");
    std::fs::write(
        &script,
        format!(
            "#!/bin/sh\necho $$ > {}\nexec sleep 30\n",
            dir.join("worker.pid").display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700)).unwrap();
    script
}

async fn eventually(what: &str, mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_closed_request_kills_the_capture_releases_the_receiver_and_commits_nothing() {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    let dir = std::env::temp_dir().join(format!("vrf-http-cancel-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let store = common::store();
    let receiver = Arc::new(ProcessReceiver {
        executable: blocking_worker(&dir),
        state_dir: dir.clone(),
    });
    let app = Arc::new(common::application(receiver, store.clone()));
    let routes = sact_runtime::build_router(app.runtime.clone(), vrf::http::router(app));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(axum::serve(listener, routes.clone()).into_future());

    let invocation = common::invocation(store.as_ref(), "closed", common::request()).await;
    let body = serde_json::to_vec(&invocation).unwrap();
    let mut head = format!(
        "POST /v1/invoke HTTP/1.1\r\nhost: {address}\r\ncontent-type: application/json\r\ncontent-length: {}\r\n",
        body.len()
    );
    for (name, value) in common::headers().iter() {
        head.push_str(&format!("{name}: {}\r\n", value.to_str().unwrap()));
    }
    head.push_str("\r\n");
    let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
    client.write_all(head.as_bytes()).await.unwrap();
    client.write_all(&body).await.unwrap();

    // The capture is running: the worker exists and owns the receiver.
    let pid_file = dir.join("worker.pid");
    eventually("the capture worker", || pid_file.exists()).await;
    let pid: u32 = std::fs::read_to_string(&pid_file).unwrap().trim().parse().unwrap();
    let locks = dir.join("locks");
    assert!(DeviceLock::acquire(&locks, "fixture:fixture-1").is_err());

    drop(client);

    eventually("the worker to be reaped", || {
        !PathBuf::from(format!("/proc/{pid}")).exists()
    })
    .await;
    eventually("the receiver to be released", || {
        DeviceLock::acquire(&locks, "fixture:fixture-1").is_ok()
    })
    .await;

    // Nothing was committed, and the measurement is never silently repeated.
    let mut retry = Request::builder()
        .method("POST")
        .uri("/v1/invoke")
        .header("content-type", "application/json")
        .body(Body::from(body))
        .unwrap();
    retry.headers_mut().extend(common::headers());
    let response = routes.oneshot(retry).await.unwrap();
    assert_eq!(response.status(), 409);
    let bytes = http_body_util::BodyExt::collect(response.into_body())
        .await
        .unwrap()
        .to_bytes();
    assert!(String::from_utf8_lossy(&bytes).contains("capture_uncertain"));
    std::fs::remove_dir_all(dir).unwrap();
}
