//! MinIO/S3-compatible immutable object reads.
//!
//! Vreader validates an `ObjectRef` against the exact deployment-pinned route,
//! verifies the stored size and digest identity, and returns a short-lived
//! signed GET. Object bytes do not transit this process.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use aws_credential_types::Credentials;
use aws_sdk_s3::{Client, config::BehaviorVersion, error::SdkError, presigning::PresigningConfig};
use aws_types::region::Region;
use chrono::Utc;
use sact_runtime::MinioConnection;
use uuid::Uuid;

use crate::{
    BackendFailure, BackendRead, BackendRegistry, BackendSource, DownloadRequest,
    PresignedDownload, ReadBackend, ReadContext, ReadInput, ReadOutput, ReadRequest, ReaderBinding,
    ReaderError,
};

/// Registry keyed by the complete pinned source. There is no connection-only
/// fallback: a request cannot move from one bucket or prefix to another.
#[derive(Default)]
pub struct ReaderBackendRegistry {
    entries: Vec<(BackendSource, Arc<dyn ReadBackend>)>,
}

impl std::fmt::Debug for ReaderBackendRegistry {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ReaderBackendRegistry")
            .field("entry_count", &self.entries.len())
            .finish()
    }
}

impl ReaderBackendRegistry {
    pub fn register(
        &mut self,
        source: BackendSource,
        backend: Arc<dyn ReadBackend>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.entries.iter().any(|(existing, _)| existing == &source),
            "duplicate reader backend route"
        );
        self.entries.push((source, backend));
        Ok(())
    }

    pub fn contains(&self, source: &BackendSource) -> bool {
        self.entries.iter().any(|(existing, _)| existing == source)
    }
}

/// Historical name retained for existing callers.
pub type MinioBackendRegistry = ReaderBackendRegistry;

impl BackendRegistry for ReaderBackendRegistry {
    fn resolve(&self, source: &BackendSource) -> Result<Arc<dyn ReadBackend>, ReaderError> {
        self.entries
            .iter()
            .find(|(candidate, _)| candidate == source)
            .map(|(_, backend)| backend.clone())
            .ok_or(ReaderError::Forbidden)
    }
}

pub struct MinioReadBackend {
    client: Client,
    store_id: String,
    bucket: String,
    prefix: String,
    allow_presigned_download: bool,
    presigned_url_seconds: u64,
}

impl std::fmt::Debug for MinioReadBackend {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MinioReadBackend")
            .field("store_id", &self.store_id)
            .field("bucket", &self.bucket)
            .field("prefix", &self.prefix)
            .finish_non_exhaustive()
    }
}

impl MinioReadBackend {
    pub fn new(connection: &MinioConnection, source: &BackendSource) -> anyhow::Result<Self> {
        let BackendSource::Minio {
            connection_id,
            store_id,
            bucket,
            prefix,
            allow_presigned_download,
            presigned_url_seconds,
        } = source
        else {
            anyhow::bail!("MinioReadBackend requires a MinIO source");
        };
        connection.validate(connection_id)?;
        let credentials = Credentials::new(
            connection.access_key_id.expose().clone(),
            connection.secret_access_key.expose().clone(),
            connection
                .session_token
                .as_ref()
                .map(|token| token.expose().clone()),
            None,
            "valle-mounted-resource",
        );
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .credentials_provider(credentials)
            .region(Region::new(connection.region.clone()))
            .endpoint_url(connection.endpoint.expose().clone())
            .force_path_style(true)
            .build();
        Ok(Self {
            client: Client::from_conf(config),
            store_id: store_id.clone(),
            bucket: bucket.clone(),
            prefix: prefix.clone(),
            allow_presigned_download: *allow_presigned_download,
            presigned_url_seconds: *presigned_url_seconds,
        })
    }

    fn validate_route(&self, request: &DownloadRequest) -> Result<(), BackendFailure> {
        let object = &request.object;
        let prefix = format!("{}/", self.prefix);
        if object.store_id() != self.store_id
            || object.bucket() != self.bucket
            || !object.object_key().starts_with(&prefix)
            || object.object_key().split('/').next_back() != Some(object.digest().hex())
        {
            return Err(BackendFailure::terminal(
                "forbidden_object_route",
                "object reference is outside the pinned reader route",
            ));
        }
        Ok(())
    }

    async fn verify_object(
        &self,
        object: &valle_core::objects::ObjectRef,
        maximum_bytes: u64,
    ) -> Result<(), BackendFailure> {
        if object.size_bytes() > maximum_bytes {
            return Err(BackendFailure::terminal(
                "result_too_large",
                "object exceeds the binding limit",
            ));
        }
        let result = self
            .client
            .head_object()
            .bucket(&self.bucket)
            .key(object.object_key())
            .send()
            .await;
        let head = match result {
            Ok(head) => head,
            Err(SdkError::ServiceError(error)) if error.err().is_not_found() => {
                return Err(BackendFailure::terminal(
                    "object_not_found",
                    "object does not exist",
                ));
            }
            Err(error) => return Err(self.retryable("head_object", error)),
        };
        if head.content_length() != Some(object.size_bytes() as i64) {
            return Err(BackendFailure::terminal(
                "object_size_mismatch",
                "stored object size does not match its immutable reference",
            ));
        }
        if let Some(stored_digest) = head.metadata().and_then(|metadata| metadata.get("blake3"))
            && stored_digest != object.digest().hex()
        {
            return Err(BackendFailure::terminal(
                "object_digest_mismatch",
                "stored object digest metadata does not match its immutable reference",
            ));
        }
        Ok(())
    }

    fn retryable(&self, operation: &'static str, error: impl std::fmt::Display) -> BackendFailure {
        tracing::warn!(operation, %error, "MinIO read operation failed");
        BackendFailure::retryable(operation, "MinIO read operation failed")
    }
}

#[async_trait]
impl ReadBackend for MinioReadBackend {
    fn kind(&self) -> &'static str {
        "minio"
    }

    async fn probe(&self) -> Result<(), BackendFailure> {
        self.client
            .head_bucket()
            .bucket(&self.bucket)
            .send()
            .await
            .map_err(|error| self.retryable("probe_bucket", error))?;
        Ok(())
    }

    async fn read(
        &self,
        _context: &ReadContext,
        _read_id: Uuid,
        request: &ReadRequest,
        binding: &ReaderBinding,
    ) -> Result<BackendRead, BackendFailure> {
        let ReadInput::Object { object, range } = &request.input else {
            return Err(BackendFailure::terminal(
                "unsupported_read_kind",
                "this MinIO binding only reads immutable objects",
            ));
        };
        let route = DownloadRequest {
            binding_id: request.binding_id.clone(),
            contract: request.contract.clone(),
            object: object.clone(),
            range: *range,
            progress: request.progress,
        };
        self.validate_route(&route)?;
        self.verify_object(object, binding.maximum_result_bytes)
            .await?;
        Ok(BackendRead {
            output: ReadOutput::Object {
                object: object.clone(),
            },
        })
    }

    async fn presign_download(
        &self,
        _context: &ReadContext,
        _read_id: Uuid,
        request: &DownloadRequest,
        binding: &ReaderBinding,
    ) -> Result<PresignedDownload, BackendFailure> {
        if !self.allow_presigned_download {
            return Err(BackendFailure::terminal(
                "forbidden_object_route",
                "presigned downloads are disabled for this binding",
            ));
        }
        self.validate_route(request)?;
        self.verify_object(&request.object, binding.maximum_result_bytes)
            .await?;

        let mut operation = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(request.object.object_key());
        if let Some(range) = request.range {
            let end = range.offset + range.length - 1;
            operation = operation.range(format!("bytes={}-{}", range.offset, end));
        }
        let lifetime = Duration::from_secs(self.presigned_url_seconds);
        let config = PresigningConfig::expires_in(lifetime).map_err(|error| {
            BackendFailure::terminal("invalid_presign_lifetime", error.to_string())
        })?;
        let signed = operation
            .presigned(config)
            .await
            .map_err(|error| self.retryable("presign_download", error))?;
        Ok(PresignedDownload {
            object: request.object.clone(),
            url: signed.uri().to_owned(),
            required_headers: signed
                .headers()
                .map(|(name, value)| (name.to_owned(), value.to_owned()))
                .collect(),
            expires_at: Utc::now() + chrono::Duration::seconds(self.presigned_url_seconds as i64),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sact_runtime::{ProgressDetail, Secret};
    use valle_core::{
        components::ContractId,
        objects::{ContentDigest, ObjectRef},
    };

    fn source() -> BackendSource {
        BackendSource::Minio {
            connection_id: "primary".into(),
            store_id: "primary".into(),
            bucket: "documents".into(),
            prefix: "objects".into(),
            allow_presigned_download: true,
            presigned_url_seconds: 300,
        }
    }

    fn backend() -> MinioReadBackend {
        MinioReadBackend::new(
            &MinioConnection {
                endpoint: Secret::new("http://127.0.0.1:9000".into()),
                region: "us-east-1".into(),
                access_key_id: Secret::new("access".into()),
                secret_access_key: Secret::new("secret".into()),
                session_token: None,
                allow_http: true,
            },
            &source(),
        )
        .unwrap()
    }

    fn request(key: &str) -> DownloadRequest {
        let digest = "a".repeat(64);
        DownloadRequest {
            binding_id: "documents".into(),
            contract: ContractId::declared("document").unwrap(),
            object: ObjectRef::immutable(
                "primary",
                "documents",
                key,
                ContentDigest::blake3(digest).unwrap(),
                10,
                "application/octet-stream",
            )
            .unwrap(),
            range: None,
            progress: ProgressDetail::Disabled,
        }
    }

    #[test]
    fn content_addressed_objects_inside_the_exact_prefix_are_admitted() {
        let digest = "a".repeat(64);
        assert!(
            backend()
                .validate_route(&request(&format!("objects/blake3/{digest}")))
                .is_ok()
        );
    }

    #[test]
    fn a_prefix_lookalike_or_wrong_digest_suffix_is_refused() {
        let digest = "a".repeat(64);
        assert!(
            backend()
                .validate_route(&request(&format!("objects-private/blake3/{digest}")))
                .is_err()
        );
        assert!(
            backend()
                .validate_route(&request(&format!("objects/blake3/{}", "b".repeat(64))))
                .is_err()
        );
    }
}
