//! MinIO/S3-compatible multipart uploads.
//!
//! Large payload bytes travel directly between the caller and MinIO. This
//! adapter only creates durable sessions, signs individual part requests, and
//! streams the completed quarantine object once for verification and hashing.

use std::{collections::HashMap, time::Duration};

use async_trait::async_trait;
use aws_credential_types::Credentials;
use aws_sdk_s3::{
    Client,
    config::BehaviorVersion,
    error::SdkError,
    presigning::PresigningConfig,
    primitives::ByteStream,
    types::{CompletedMultipartUpload, CompletedPart as S3CompletedPart, MetadataDirective},
};
use aws_types::region::Region;
use chrono::Utc;
use sact_runtime::MinioConnection;
use serde::{Deserialize, Serialize};
use tokio::io::AsyncReadExt;
use uuid::Uuid;
use valle_core::objects::{ContentDigest, ObjectRef};

use crate::{
    BackendFailure, BeginUpload, CompletedPart, DataFormat, DetectionConfidence, FormatObservation,
    ObjectUploadBackend, ObjectUploadBinding, PreparedUpload, StoredObject, UploadState,
    WriteContext,
};

const STATE_SCHEMA_VERSION: u32 = 1;
const SAMPLE_BYTES: usize = 64 * 1024;


#[derive(Debug, Clone, Copy)]
enum StateWriteMode {
    CreateOnly,
    Replace,
}

/// A multipart adapter for one deployment-pinned upload binding.
pub struct MinioUploadBackend {
    client: Client,
    binding: ObjectUploadBinding,
    deployment_id: Uuid,
}

impl std::fmt::Debug for MinioUploadBackend {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MinioUploadBackend")
            .field("connection_id", &self.binding.connection_id)
            .field("store_id", &self.binding.store_id)
            .field("bucket", &self.binding.bucket)
            .field("deployment_id", &self.deployment_id)
            .finish_non_exhaustive()
    }
}

impl MinioUploadBackend {
    pub fn new(
        connection: &MinioConnection,
        binding: ObjectUploadBinding,
        deployment_id: Uuid,
    ) -> anyhow::Result<Self> {
        connection.validate(&binding.connection_id)?;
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
            binding,
            deployment_id,
        })
    }

    fn state_key(&self, upload_id: Uuid) -> String {
        format!(
            "{}/sessions/{}/{}.json",
            self.binding.quarantine_prefix, self.deployment_id, upload_id
        )
    }

    fn payload_key(&self, upload_id: Uuid) -> String {
        format!(
            "{}/uploads/{}/{}/payload",
            self.binding.quarantine_prefix, self.deployment_id, upload_id
        )
    }

    fn transition_key(&self, upload_id: Uuid) -> String {
        format!(
            "{}/sessions/{}/{}.transition.json",
            self.binding.quarantine_prefix, self.deployment_id, upload_id
        )
    }

    async fn load_state(&self, upload_id: Uuid) -> Result<Option<DurableUpload>, BackendFailure> {
        let result = self
            .client
            .get_object()
            .bucket(&self.binding.bucket)
            .key(self.state_key(upload_id))
            .send()
            .await;
        let output = match result {
            Ok(output) => output,
            Err(SdkError::ServiceError(error)) if error.err().is_no_such_key() => return Ok(None),
            Err(error) => return Err(self.retryable("load_upload_state", error)),
        };
        let bytes = output
            .body
            .collect()
            .await
            .map_err(|error| self.retryable("read_upload_state", error))?
            .into_bytes();
        let state: DurableUpload = serde_json::from_slice(&bytes).map_err(|error| {
            tracing::error!(%upload_id, %error, "stored upload state is malformed");
            BackendFailure::terminal("invalid_upload_state", "stored upload state is malformed")
        })?;
        if state.schema_version != STATE_SCHEMA_VERSION || state.upload_id != upload_id {
            return Err(BackendFailure::terminal(
                "invalid_upload_state",
                "stored upload state has an invalid identity or schema",
            ));
        }
        Ok(Some(state))
    }

    async fn save_state(
        &self,
        state: &DurableUpload,
        mode: StateWriteMode,
    ) -> Result<(), BackendFailure> {
        let body = serde_json::to_vec(state).map_err(|error| {
            tracing::error!(
                upload_id = %state.upload_id,
                %error,
                "could not encode upload state"
            );
            BackendFailure::terminal(
                "invalid_upload_state",
                "upload state could not be encoded",
            )
        })?;

        let request = self
            .client
            .put_object()
            .bucket(&self.binding.bucket)
            .key(self.state_key(state.upload_id))
            .content_type("application/json")
            .body(ByteStream::from(body));

        let (request, operation) = match mode {
            StateWriteMode::CreateOnly => (
                request.if_none_match("*"),
                "create_upload_state",
            ),
            StateWriteMode::Replace => (
                request,
                "save_upload_state",
            ),
        };

        request
            .send()
            .await
            .map_err(|error| self.retryable(operation, error))?;

        Ok(())
    }

    /// Claims the one terminal direction for a multipart session. The claim is
    /// an immutable create-if-absent object, which gives complete-vs-abort a
    /// cross-replica winner without requiring another database. Repeating the
    /// winning direction is allowed for reconciliation; the opposite direction
    /// is rejected.
    async fn claim_transition(
        &self,
        upload_id: Uuid,
        transition: TerminalTransition,
    ) -> Result<(), BackendFailure> {
        let claim = TransitionClaim {
            schema_version: STATE_SCHEMA_VERSION,
            upload_id,
            transition,
        };
        let body = serde_json::to_vec(&claim).map_err(|error| {
            tracing::error!(%upload_id, %error, "could not encode upload transition");
            BackendFailure::terminal(
                "invalid_upload_state",
                "upload transition could not be encoded",
            )
        })?;
        let created = self
            .client
            .put_object()
            .bucket(&self.binding.bucket)
            .key(self.transition_key(upload_id))
            .content_type("application/json")
            .if_none_match("*")
            .body(ByteStream::from(body))
            .send()
            .await;
        if created.is_ok() {
            return Ok(());
        }

        let existing = self
            .client
            .get_object()
            .bucket(&self.binding.bucket)
            .key(self.transition_key(upload_id))
            .send()
            .await
            .map_err(|error| self.retryable("load_upload_transition", error))?;
        let bytes = existing
            .body
            .collect()
            .await
            .map_err(|error| self.retryable("read_upload_transition", error))?
            .into_bytes();
        let existing: TransitionClaim = serde_json::from_slice(&bytes).map_err(|error| {
            tracing::error!(%upload_id, %error, "stored upload transition is malformed");
            BackendFailure::terminal(
                "invalid_upload_state",
                "stored upload transition is malformed",
            )
        })?;
        if existing.schema_version != STATE_SCHEMA_VERSION || existing.upload_id != upload_id {
            return Err(BackendFailure::terminal(
                "invalid_upload_state",
                "stored upload transition has an invalid identity or schema",
            ));
        }
        if existing.transition != transition {
            return Err(BackendFailure::terminal(
                "upload_transition_conflict",
                "upload is already committed to the opposite terminal transition",
            ));
        }
        Ok(())
    }

    fn authorize_state(
        &self,
        state: &DurableUpload,
        context: &WriteContext,
    ) -> Result<(), BackendFailure> {
        if state.context != *context {
            return Err(BackendFailure::terminal(
                "upload_not_found",
                "upload does not belong to the authenticated context",
            ));
        }
        if state.prepared.expires_at <= Utc::now()
            && !matches!(
                state.prepared.state,
                UploadState::Complete | UploadState::Aborted
            )
        {
            return Err(BackendFailure::terminal(
                "upload_expired",
                "upload session has expired",
            ));
        }
        Ok(())
    }

    async fn state_for(
        &self,
        upload_id: Uuid,
        context: &WriteContext,
    ) -> Result<DurableUpload, BackendFailure> {
        let state = self.load_state(upload_id).await?.ok_or_else(|| {
            BackendFailure::terminal("upload_not_found", "upload state does not exist")
        })?;
        self.authorize_state(&state, context)?;
        Ok(state)
    }

    async fn head(
        &self,
        key: &str,
    ) -> Result<Option<aws_sdk_s3::operation::head_object::HeadObjectOutput>, BackendFailure> {
        match self
            .client
            .head_object()
            .bucket(&self.binding.bucket)
            .key(key)
            .send()
            .await
        {
            Ok(output) => Ok(Some(output)),
            Err(SdkError::ServiceError(error)) if error.err().is_not_found() => Ok(None),
            Err(error) => Err(self.retryable("head_object", error)),
        }
    }

    async fn publish_completed(
        &self,
        state: &mut DurableUpload,
    ) -> Result<StoredObject, BackendFailure> {
        if let Some(object) = &state.stored_object {
            return Ok(object.clone());
        }
        let head = self
            .head(&state.prepared.object_key)
            .await?
            .ok_or_else(|| {
                BackendFailure::commit_unknown(
                    "completion_not_visible",
                    "completed multipart object is not visible",
                )
            })?;
        let size = u64::try_from(head.content_length().unwrap_or(-1)).map_err(|_| {
            BackendFailure::terminal("invalid_object_size", "object size is invalid")
        })?;
        if size != state.request.expected_size_bytes {
            return Err(BackendFailure::terminal(
                "object_size_mismatch",
                "completed object size does not match the declared size",
            ));
        }

        let output = self
            .client
            .get_object()
            .bucket(&self.binding.bucket)
            .key(&state.prepared.object_key)
            .send()
            .await
            .map_err(|error| self.retryable("verify_object", error))?;
        let mut reader = output.body.into_async_read();
        let mut hasher = blake3::Hasher::new();
        let mut sample = Vec::with_capacity(SAMPLE_BYTES);
        let mut observed = 0_u64;
        let mut buffer = vec![0_u8; 1024 * 1024];
        loop {
            let count = reader
                .read(&mut buffer)
                .await
                .map_err(|error| self.retryable("stream_object", error))?;
            if count == 0 {
                break;
            }
            observed = observed.checked_add(count as u64).ok_or_else(|| {
                BackendFailure::terminal("object_too_large", "object size overflowed")
            })?;
            hasher.update(&buffer[..count]);
            if sample.len() < SAMPLE_BYTES {
                let wanted = (SAMPLE_BYTES - sample.len()).min(count);
                sample.extend_from_slice(&buffer[..wanted]);
            }
        }
        if observed != size {
            return Err(BackendFailure::terminal(
                "object_size_mismatch",
                "streamed object size changed during verification",
            ));
        }

        let digest_hex = hasher.finalize().to_hex().to_string();
        let format = observe_format(
            &state.request.filename,
            state.request.declared_media_type.as_deref(),
            &sample,
        );
        let immutable_key = format!("{}/blake3/{}", self.binding.immutable_prefix, digest_hex);
        let metadata = HashMap::from([
            ("blake3".to_owned(), digest_hex.clone()),
            ("valle-media-type".to_owned(), format.media_type.clone()),
        ]);

        match self.head(&immutable_key).await? {
            Some(existing) => {
                let existing_size = existing.content_length().unwrap_or(-1);
                let existing_digest = existing.metadata().and_then(|values| values.get("blake3"));
                if existing_size != size as i64
                    || existing_digest.is_some_and(|value| value != &digest_hex)
                {
                    return Err(BackendFailure::terminal(
                        "immutable_object_conflict",
                        "immutable destination conflicts with the verified object",
                    ));
                }
            }
            None => {
                self.client
                    .copy_object()
                    .bucket(&self.binding.bucket)
                    .key(&immutable_key)
                    .copy_source(format!(
                        "{}/{}",
                        self.binding.bucket, state.prepared.object_key
                    ))
                    .metadata_directive(MetadataDirective::Replace)
                    .set_metadata(Some(metadata))
                    .content_type(&format.media_type)
                    .send()
                    .await
                    .map_err(|error| self.retryable("publish_immutable_object", error))?;
            }
        }

        let object = ObjectRef::immutable(
            self.binding.store_id.clone(),
            self.binding.bucket.clone(),
            immutable_key,
            ContentDigest::blake3(digest_hex)
                .map_err(|error| BackendFailure::terminal("invalid_digest", error.to_string()))?,
            size,
            format.media_type.clone(),
        )
        .map_err(|error| BackendFailure::terminal("invalid_object_reference", error.to_string()))?;
        let stored = StoredObject {
            document_id: state.upload_id,
            object,
            format,
            original_filename: state.request.filename.clone(),
            completed_at: Utc::now(),
        };
        state.prepared.state = UploadState::Complete;
        state.stored_object = Some(stored.clone());
        self.save_state(state, StateWriteMode::CreateOnly).await?;

        if let Err(error) = self
            .client
            .delete_object()
            .bucket(&self.binding.bucket)
            .key(&state.prepared.object_key)
            .send()
            .await
        {
            tracing::warn!(upload_id = %state.upload_id, %error, "could not remove quarantine object after publication");
        }
        Ok(stored)
    }

    fn retryable(&self, operation: &'static str, error: impl std::fmt::Display) -> BackendFailure {
        tracing::warn!(operation, %error, "MinIO operation failed");
        BackendFailure::retryable(operation, "MinIO operation failed")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct DurableUpload {
    schema_version: u32,
    upload_id: Uuid,
    context: WriteContext,
    request: BeginUpload,
    prepared: PreparedUpload,
    stored_object: Option<StoredObject>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum TerminalTransition {
    Complete,
    Abort,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TransitionClaim {
    schema_version: u32,
    upload_id: Uuid,
    transition: TerminalTransition,
}

#[async_trait]
impl ObjectUploadBackend for MinioUploadBackend {
    async fn probe(&self) -> Result<(), BackendFailure> {
        self.client
            .head_bucket()
            .bucket(&self.binding.bucket)
            .send()
            .await
            .map_err(|error| self.retryable("probe_bucket", error))?;
        Ok(())
    }

    async fn prepare(
        &self,
        upload_id: Uuid,
        context: &WriteContext,
        request: &BeginUpload,
    ) -> Result<PreparedUpload, BackendFailure> {
        if let Some(existing) = self.load_state(upload_id).await? {
            self.authorize_state(&existing, context)?;
            if existing.request != *request {
                return Err(BackendFailure::terminal(
                    "idempotency_conflict",
                    "idempotency key was reused with a different request",
                ));
            }
            return Ok(existing.prepared);
        }

        let object_key = self.payload_key(upload_id);
        let created = self
            .client
            .create_multipart_upload()
            .bucket(&self.binding.bucket)
            .key(&object_key)
            .set_content_type(request.declared_media_type.clone())
            .send()
            .await
            .map_err(|error| self.retryable("create_multipart_upload", error))?;
        let backend_upload_id = created.upload_id().ok_or_else(|| {
            BackendFailure::retryable(
                "missing_backend_upload_id",
                "MinIO did not return a multipart upload id",
            )
        })?;
        let prepared = PreparedUpload {
            backend_upload_id: backend_upload_id.to_owned(),
            object_key,
            state: UploadState::Uploading,
            expires_at: Utc::now() + chrono::Duration::seconds(self.binding.session_seconds as i64),
        };
        let state = DurableUpload {
            schema_version: STATE_SCHEMA_VERSION,
            upload_id,
            context: context.clone(),
            request: request.clone(),
            prepared: prepared.clone(),
            stored_object: None,
        };
        if let Err(create_error) = self.save_state(&state, StateWriteMode::Replace).await {
            let _ = self
                .client
                .abort_multipart_upload()
                .bucket(&self.binding.bucket)
                .key(&prepared.object_key)
                .upload_id(&prepared.backend_upload_id)
                .send()
                .await;
            if let Some(existing) = self.load_state(upload_id).await? {
                self.authorize_state(&existing, context)?;
                if existing.request == *request {
                    return Ok(existing.prepared);
                }
                return Err(BackendFailure::terminal(
                    "idempotency_conflict",
                    "idempotency key was reused with a different request",
                ));
            }
            return Err(create_error);
        }
        Ok(prepared)
    }

    async fn prepared(
        &self,
        upload_id: Uuid,
        context: &WriteContext,
    ) -> Result<PreparedUpload, BackendFailure> {
        Ok(self.state_for(upload_id, context).await?.prepared)
    }

    async fn presign_part(
        &self,
        upload_id: Uuid,
        prepared: &PreparedUpload,
        part_number: u32,
    ) -> Result<crate::PresignedPart, BackendFailure> {
        if prepared.state != UploadState::Uploading {
            return Err(BackendFailure::terminal(
                "upload_not_active",
                "upload is not accepting parts",
            ));
        }
        let state = self.load_state(upload_id).await?.ok_or_else(|| {
            BackendFailure::terminal("upload_not_found", "upload state does not exist")
        })?;
        let part_count = state
            .request
            .expected_size_bytes
            .div_ceil(self.binding.part_bytes);
        if part_number == 0 || u64::from(part_number) > part_count {
            return Err(BackendFailure::terminal(
                "invalid_part_number",
                "part number is outside the expected upload",
            ));
        }
        let lifetime = Duration::from_secs(self.binding.presigned_url_seconds);
        let config = PresigningConfig::expires_in(lifetime).map_err(|error| {
            BackendFailure::terminal("invalid_presign_lifetime", error.to_string())
        })?;
        let request = self
            .client
            .upload_part()
            .bucket(&self.binding.bucket)
            .key(&prepared.object_key)
            .upload_id(&prepared.backend_upload_id)
            .part_number(part_number as i32)
            .presigned(config)
            .await
            .map_err(|error| self.retryable("presign_upload_part", error))?;
        Ok(crate::PresignedPart {
            upload_id,
            part_number,
            url: request.uri().to_owned(),
            required_headers: request
                .headers()
                .map(|(name, value)| (name.to_owned(), value.to_owned()))
                .collect(),
            expires_at: Utc::now()
                + chrono::Duration::seconds(self.binding.presigned_url_seconds as i64),
        })
    }

    async fn complete(
        &self,
        upload_id: Uuid,
        prepared: &PreparedUpload,
        parts: &[CompletedPart],
    ) -> Result<StoredObject, BackendFailure> {
        let mut state = self.load_state(upload_id).await?.ok_or_else(|| {
            BackendFailure::terminal("upload_not_found", "upload state does not exist")
        })?;
        if let Some(stored) = &state.stored_object {
            return Ok(stored.clone());
        }
        if state.prepared.state == UploadState::Aborted {
            return Err(BackendFailure::terminal(
                "upload_already_aborted",
                "upload has already been aborted",
            ));
        }
        let expected_parts = state
            .request
            .expected_size_bytes
            .div_ceil(self.binding.part_bytes);
        if parts.len() as u64 != expected_parts {
            return Err(BackendFailure::terminal(
                "invalid_part_count",
                "completed part count does not match the declared object size",
            ));
        }
        self.claim_transition(upload_id, TerminalTransition::Complete)
            .await?;
        let completed_parts = parts
            .iter()
            .map(|part| {
                S3CompletedPart::builder()
                    .part_number(part.part_number as i32)
                    .e_tag(part.etag.clone())
                    .build()
            })
            .collect();
        let multipart = CompletedMultipartUpload::builder()
            .set_parts(Some(completed_parts))
            .build();
        if let Err(error) = self
            .client
            .complete_multipart_upload()
            .bucket(&self.binding.bucket)
            .key(&prepared.object_key)
            .upload_id(&prepared.backend_upload_id)
            .multipart_upload(multipart)
            .send()
            .await
        {
            tracing::warn!(%upload_id, %error, "multipart completion returned an uncertain result");
            if self.head(&prepared.object_key).await?.is_none() {
                return Err(BackendFailure::commit_unknown(
                    "complete_multipart_upload",
                    "multipart completion result is unknown",
                ));
            }
        }
        state.prepared.state = UploadState::Finalizing;
        self.publish_completed(&mut state).await
    }

    async fn reconcile_completion(
        &self,
        upload_id: Uuid,
        _prepared: &PreparedUpload,
    ) -> Result<Option<StoredObject>, BackendFailure> {
        let Some(mut state) = self.load_state(upload_id).await? else {
            return Ok(None);
        };
        if let Some(stored) = &state.stored_object {
            return Ok(Some(stored.clone()));
        }
        if self.head(&state.prepared.object_key).await?.is_none() {
            return Ok(None);
        }
        self.publish_completed(&mut state).await.map(Some)
    }

    async fn abort(
        &self,
        upload_id: Uuid,
        prepared: &PreparedUpload,
    ) -> Result<(), BackendFailure> {
        let mut state = self.load_state(upload_id).await?.ok_or_else(|| {
            BackendFailure::terminal("upload_not_found", "upload state does not exist")
        })?;
        match state.prepared.state {
            UploadState::Complete => {
                return Err(BackendFailure::terminal(
                    "upload_already_complete",
                    "an immutable object has already been published",
                ));
            }
            UploadState::Aborted => return Ok(()),
            _ => {}
        }
        self.claim_transition(upload_id, TerminalTransition::Abort)
            .await?;
        if let Err(error) = self
            .client
            .abort_multipart_upload()
            .bucket(&self.binding.bucket)
            .key(&prepared.object_key)
            .upload_id(&prepared.backend_upload_id)
            .send()
            .await
            && !matches!(
                &error,
                SdkError::ServiceError(service) if service.err().is_no_such_upload()
            )
        {
            return Err(self.retryable("abort_multipart_upload", error));
        }
        let _ = self
            .client
            .delete_object()
            .bucket(&self.binding.bucket)
            .key(&prepared.object_key)
            .send()
            .await;
        state.prepared.state = UploadState::Aborted;
        self.save_state(&state, StateWriteMode::CreateOnly).await
    }
}

fn observe_format(filename: &str, declared: Option<&str>, sample: &[u8]) -> FormatObservation {
    let lower = filename.to_ascii_lowercase();
    let trimmed = sample
        .iter()
        .copied()
        .skip_while(u8::is_ascii_whitespace)
        .collect::<Vec<_>>();
    let (format, detected_media, confidence) = if sample.starts_with(b"%PDF-") {
        (
            DataFormat::Pdf,
            "application/pdf",
            DetectionConfidence::High,
        )
    } else if sample.starts_with(b"PAR1") {
        (
            DataFormat::Parquet,
            "application/vnd.apache.parquet",
            DetectionConfidence::High,
        )
    } else if sample.starts_with(b"PK\x03\x04") {
        (
            DataFormat::Zip,
            "application/zip",
            DetectionConfidence::High,
        )
    } else if trimmed.starts_with(b"{") || trimmed.starts_with(b"[") {
        (
            DataFormat::Json,
            "application/json",
            DetectionConfidence::Medium,
        )
    } else if trimmed.starts_with(b"<!doctype html") || trimmed.starts_with(b"<html") {
        (DataFormat::Html, "text/html", DetectionConfidence::High)
    } else if trimmed.starts_with(b"<?xml") {
        (
            DataFormat::Xml,
            "application/xml",
            DetectionConfidence::High,
        )
    } else if lower.ends_with(".jsonl") || lower.ends_with(".ndjson") {
        (
            DataFormat::JsonLines,
            "application/x-ndjson",
            DetectionConfidence::Low,
        )
    } else if lower.ends_with(".tsv") {
        (
            DataFormat::Tsv,
            "text/tab-separated-values",
            DetectionConfidence::Low,
        )
    } else if lower.ends_with(".csv") {
        (DataFormat::Csv, "text/csv", DetectionConfidence::Low)
    } else if lower.ends_with(".warc") {
        (
            DataFormat::Warc,
            "application/warc",
            DetectionConfidence::Low,
        )
    } else {
        (
            DataFormat::Unknown,
            declared.unwrap_or("application/octet-stream"),
            DetectionConfidence::Low,
        )
    };
    FormatObservation {
        format,
        media_type: detected_media.to_owned(),
        compression: None,
        encoding: None,
        confidence,
        detector_version: "sact-vwriter-1".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strong_content_signatures_override_filename_hints() {
        let observed = observe_format("misleading.csv", Some("text/csv"), b"%PDF-1.7\n");
        assert_eq!(observed.format, DataFormat::Pdf);
        assert_eq!(observed.media_type, "application/pdf");
        assert_eq!(observed.confidence, DetectionConfidence::High);
    }

    #[test]
    fn unknown_content_preserves_a_valid_declared_media_type() {
        let observed = observe_format(
            "payload.bin",
            Some("application/vnd.sec-submission"),
            b"opaque",
        );
        assert_eq!(observed.format, DataFormat::Unknown);
        assert_eq!(observed.media_type, "application/vnd.sec-submission");
    }
}
