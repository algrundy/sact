mod common;
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use vrf::device::{WorkerRequest, lock::DeviceLock, process::ProcessReceiver, traits::Receiver};
fn dir() -> PathBuf {
    let p = std::env::temp_dir().join(format!("vrf-test-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&p).unwrap();
    p
}
fn job() -> WorkerRequest {
    WorkerRequest {
        binding: common::binding(),
        request: common::request(),
    }
}
#[test]
fn advisory_lock_survives_other_processes_and_releases_on_drop() {
    let dir = dir();
    let lock = DeviceLock::acquire(&dir, "fixture:fixture-1").unwrap();
    assert!(DeviceLock::acquire(&dir, "fixture:fixture-1").is_err());
    let key = blake3::hash(b"fixture:fixture-1").to_hex();
    let status = std::process::Command::new("flock")
        .arg("-n")
        .arg(dir.join(format!("{key}.lock")))
        .arg("true")
        .status()
        .unwrap();
    assert!(!status.success());
    drop(lock);
    assert!(DeviceLock::acquire(&dir, "fixture:fixture-1").is_ok());
    std::fs::remove_dir_all(dir).unwrap();
}
#[tokio::test]
async fn supervised_fixture_child_returns_bounded_binary_evidence() {
    let dir = dir();
    let receiver = ProcessReceiver {
        executable: env!("CARGO_BIN_EXE_vrf").into(),
        state_dir: dir.clone(),
    };
    let out = receiver
        .capture(job(), Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(out.segments[0].bytes.len(), 65536);
    assert!(DeviceLock::acquire(&dir.join("locks"), "fixture:fixture-1").is_ok());
    std::fs::remove_dir_all(dir).unwrap();
}
#[cfg(unix)]
fn sleeper(dir: &Path) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let script = dir.join("sleep-worker");
    std::fs::write(&script, "#!/bin/sh\nexec sleep 30\n").unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700)).unwrap();
    script
}
#[tokio::test]
async fn timeout_kills_and_reaps_acquisition_before_device_unlock() {
    let dir = dir();
    let receiver = ProcessReceiver {
        executable: sleeper(&dir),
        state_dir: dir.clone(),
    };
    let err = receiver
        .capture(job(), Duration::from_millis(30))
        .await
        .unwrap_err();
    assert_eq!(err.code, "operation_timeout");
    assert!(DeviceLock::acquire(&dir.join("locks"), "fixture:fixture-1").is_ok());
    std::fs::remove_dir_all(dir).unwrap();
}
#[tokio::test]
async fn dropping_request_cancels_child_and_eventually_releases_lock() {
    let dir = dir();
    let receiver = ProcessReceiver {
        executable: sleeper(&dir),
        state_dir: dir.clone(),
    };
    let task = tokio::spawn(async move { receiver.capture(job(), Duration::from_secs(20)).await });
    for _ in 0..100 {
        if DeviceLock::acquire(&dir.join("locks"), "fixture:fixture-1").is_err() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    task.abort();
    let _ = task.await;
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if DeviceLock::acquire(&dir.join("locks"), "fixture:fixture-1").is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}
