//! Real MinIO acceptance test for both native services.
//!
//! Start MinIO on `127.0.0.1:9000`, then run:
//! `cargo test -p vwriter --test minio_integration -- --ignored --nocapture`

use std::time::Duration;

use aws_credential_types::Credentials;
use aws_sdk_s3::{Client, config::BehaviorVersion};
use aws_types::region::Region;
use sact_runtime::{MinioConnection, ProgressDetail, Secret};
use uuid::Uuid;
use valle_core::components::ContractId;
use vreader::{
    BackendSource, DownloadRequest, MinioReadBackend, ReadBackend, ReadContext, ReaderBinding,
};
use vwriter::{
    BeginUpload, CompletedPart, ObjectUploadBackend, ObjectUploadBinding, UploadState, WriteContext,
};

fn connection() -> MinioConnection {
    MinioConnection {
        endpoint: Secret::new(
            std::env::var("SACT_TEST_MINIO_ENDPOINT")
                .unwrap_or_else(|_| "http://127.0.0.1:9000".into()),
        ),
        region: "us-east-1".into(),
        access_key_id: Secret::new(
            std::env::var("SACT_TEST_MINIO_ACCESS_KEY").unwrap_or_else(|_| "minioadmin".into()),
        ),
        secret_access_key: Secret::new(
            std::env::var("SACT_TEST_MINIO_SECRET_KEY").unwrap_or_else(|_| "minioadmin".into()),
        ),
        session_token: None,
        allow_http: true,
    }
}

fn client(connection: &MinioConnection) -> Client {
    let credentials = Credentials::new(
        connection.access_key_id.expose().clone(),
        connection.secret_access_key.expose().clone(),
        None,
        None,
        "sact-integration-test",
    );
    let config = aws_sdk_s3::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .credentials_provider(credentials)
        .region(Region::new(connection.region.clone()))
        .endpoint_url(connection.endpoint.expose().clone())
        .force_path_style(true)
        .build();
    Client::from_conf(config)
}

#[tokio::test]
#[ignore = "requires a local MinIO instance"]
async fn multipart_upload_becomes_a_verified_scoped_download() {
    const PART_BYTES: usize = 5 * 1024 * 1024;
    let connection = connection();
    let administrative = client(&connection);
    let bucket = format!("sact-integration-{}", std::process::id());
    let _ = administrative.create_bucket().bucket(&bucket).send().await;

    let upload_binding = ObjectUploadBinding {
        connection_id: "minio-primary".into(),
        store_id: "primary".into(),
        bucket: bucket.clone(),
        quarantine_prefix: "quarantine".into(),
        immutable_prefix: "objects".into(),
        maximum_bytes: 32 * 1024 * 1024,
        part_bytes: PART_BYTES as u64,
        presigned_url_seconds: 300,
        session_seconds: 3_600,
    };
    let deployment_id = Uuid::now_v7();
    let writer =
        vwriter::MinioUploadBackend::new(&connection, upload_binding.clone(), deployment_id)
            .unwrap();
    writer.probe().await.unwrap();

    let first = vec![b'a'; PART_BYTES];
    let second = b"tail-of-the-sec-fixture".to_vec();
    let expected_size = (first.len() + second.len()) as u64;
    let upload_id = Uuid::now_v7();
    let write_context = WriteContext {
        principal_id: "integration-principal".into(),
        space_id: "integration-space".into(),
        deployment_id: Some(deployment_id),
    };
    let begin = BeginUpload {
        idempotency_key: "integration-upload".into(),
        filename: "submissions.json".into(),
        declared_media_type: Some("application/json".into()),
        expected_size_bytes: expected_size,
        progress: ProgressDetail::Disabled,
    };
    let prepared = writer
        .prepare(upload_id, &write_context, &begin)
        .await
        .unwrap();
    assert_eq!(prepared.state, UploadState::Uploading);

    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap();
    let mut completed = Vec::new();
    for (number, bytes) in [(1_u32, first), (2_u32, second)] {
        let part = writer
            .presign_part(upload_id, &prepared, number)
            .await
            .unwrap();
        let mut request = http.put(&part.url).body(bytes);
        for (name, value) in &part.required_headers {
            request = request.header(name, value);
        }
        let response = request.send().await.unwrap().error_for_status().unwrap();
        let etag = response
            .headers()
            .get(reqwest::header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_owned();
        completed.push(CompletedPart {
            part_number: number,
            etag,
        });
    }

    let stored = writer
        .complete(upload_id, &prepared, &completed)
        .await
        .unwrap();
    assert_eq!(stored.object.size_bytes(), expected_size);
    assert_eq!(
        stored.object.object_key().split('/').next_back(),
        Some(stored.object.digest().hex())
    );

    let source = BackendSource::Minio {
        connection_id: "minio-primary".into(),
        store_id: "primary".into(),
        bucket: bucket.clone(),
        prefix: "objects".into(),
        allow_presigned_download: true,
        presigned_url_seconds: 300,
    };
    let reader = MinioReadBackend::new(&connection, &source).unwrap();
    let contract = ContractId::declared("document").unwrap();
    let reader_binding = ReaderBinding {
        contract: contract.clone(),
        maximum_result_bytes: 32 * 1024 * 1024,
        maximum_rows: None,
        backend: source,
    };
    let download = reader
        .presign_download(
            &ReadContext {
                principal_id: "integration-principal".into(),
                space_id: "integration-space".into(),
                deployment_id: Some(deployment_id),
            },
            Uuid::now_v7(),
            &DownloadRequest {
                binding_id: "documents".into(),
                contract,
                object: stored.object.clone(),
                range: None,
                progress: ProgressDetail::Disabled,
            },
            &reader_binding,
        )
        .await
        .unwrap();
    let mut request = http.get(&download.url);
    for (name, value) in &download.required_headers {
        request = request.header(name, value);
    }
    let bytes = request
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(bytes.len() as u64, expected_size);
    assert_eq!(
        blake3::hash(&bytes).to_hex().as_str(),
        stored.object.digest().hex()
    );

    administrative
        .delete_object()
        .bucket(&bucket)
        .key(stored.object.object_key())
        .send()
        .await
        .unwrap();
    administrative
        .delete_object()
        .bucket(&bucket)
        .key(format!(
            "quarantine/sessions/{deployment_id}/{upload_id}.json"
        ))
        .send()
        .await
        .unwrap();
    administrative
        .delete_object()
        .bucket(&bucket)
        .key(format!(
            "quarantine/sessions/{deployment_id}/{upload_id}.transition.json"
        ))
        .send()
        .await
        .unwrap();
    administrative
        .delete_bucket()
        .bucket(&bucket)
        .send()
        .await
        .unwrap();
}
