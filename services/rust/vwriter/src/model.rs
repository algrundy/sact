use std::fmt;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use valle_core::{components::ContractId, objects::ObjectRef};

use crate::WriterError;

const MAX_TOKEN_LENGTH: usize = 256;
const MAX_IDEMPOTENCY_KEY_LENGTH: usize = 512;

/// Authenticated identity and tenant boundary supplied by the transport.
///
/// A transport must construct this only after validating its bearer token,
/// mTLS identity, or signed internal assertion. Caller-supplied JSON must never
/// be deserialized directly into an authoritative context.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteContext {
    pub principal_id: String,
    pub space_id: String,
    pub deployment_id: Option<Uuid>,
}

impl WriteContext {
    pub fn validate(&self) -> Result<(), WriterError> {
        validate_token("principal_id", &self.principal_id)?;
        validate_token("space_id", &self.space_id)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeginUpload {
    pub idempotency_key: String,
    pub filename: String,
    pub declared_media_type: Option<String>,
    pub expected_size_bytes: u64,
    pub progress: ProgressPreference,
}

impl BeginUpload {
    pub fn validate(&self, maximum_bytes: u64) -> Result<(), WriterError> {
        validate_idempotency_key(&self.idempotency_key)?;
        if self.filename.trim().is_empty() || self.filename.len() > 1024 {
            return Err(WriterError::Invalid(
                "filename must contain between 1 and 1024 characters".into(),
            ));
        }
        if self.filename.contains(['\0', '\r', '\n']) {
            return Err(WriterError::Invalid(
                "filename contains a control character".into(),
            ));
        }
        if self.expected_size_bytes == 0 || self.expected_size_bytes > maximum_bytes {
            return Err(WriterError::Invalid(
                "object size is outside the configured limit".into(),
            ));
        }
        if let Some(media_type) = &self.declared_media_type
            && (media_type.trim().is_empty()
                || media_type.len() > 255
                || media_type.chars().any(char::is_whitespace))
        {
            return Err(WriterError::Invalid(
                "declared media type is invalid".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ProgressPreference {
    /// Only durable state and required audit records are produced.
    #[default]
    Disabled,
    /// Emit coarse lifecycle transitions without byte counters.
    Lifecycle,
    /// Emit bounded byte/row progress when the backend supports it.
    Detailed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UploadState {
    Preparing,
    Uploading,
    Finalizing,
    RetryPending,
    Reconciling,
    Complete,
    Aborting,
    Aborted,
    Failed,
}

impl UploadState {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Complete | Self::Aborted | Self::Failed)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UploadSession {
    pub upload_id: Uuid,
    pub state: UploadState,
    pub part_size_bytes: u64,
    pub expires_at: DateTime<Utc>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PresignedPart {
    pub upload_id: Uuid,
    pub part_number: u32,
    pub url: String,
    /// Headers that the browser must send exactly as signed. Secrets must not be
    /// placed here; authorization belongs in the URL signature.
    pub required_headers: Vec<(String, String)>,
    pub expires_at: DateTime<Utc>,
}

impl fmt::Debug for PresignedPart {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PresignedPart")
            .field("upload_id", &self.upload_id)
            .field("part_number", &self.part_number)
            .field("url", &"<redacted>")
            .field(
                "required_headers",
                &self
                    .required_headers
                    .iter()
                    .map(|(name, _)| (name, "<redacted>"))
                    .collect::<Vec<_>>(),
            )
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletedPart {
    pub part_number: u32,
    pub etag: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FinalizeUpload {
    pub upload_id: Uuid,
    pub parts: Vec<CompletedPart>,
}

impl FinalizeUpload {
    pub fn validate(&self) -> Result<(), WriterError> {
        if self.parts.is_empty() {
            return Err(WriterError::Invalid(
                "at least one completed upload part is required".into(),
            ));
        }
        let mut expected = 1_u32;
        for part in &self.parts {
            if part.part_number != expected {
                return Err(WriterError::Invalid(
                    "completed parts must be unique, contiguous, and ordered from one".into(),
                ));
            }
            if part.etag.trim().is_empty() || part.etag.len() > 512 {
                return Err(WriterError::Invalid("upload part ETag is invalid".into()));
            }
            expected = expected
                .checked_add(1)
                .ok_or_else(|| WriterError::Invalid("too many upload parts".into()))?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DataFormat {
    Csv,
    Tsv,
    Parquet,
    Json,
    JsonLines,
    Xml,
    Html,
    Pdf,
    Warc,
    Zip,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DetectionConfidence {
    Low,
    Medium,
    High,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FormatObservation {
    pub format: DataFormat,
    pub media_type: String,
    pub compression: Option<String>,
    pub encoding: Option<String>,
    pub confidence: DetectionConfidence,
    pub detector_version: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredObject {
    pub document_id: Uuid,
    pub object: ObjectRef,
    pub format: FormatObservation,
    pub original_filename: String,
    pub completed_at: DateTime<Utc>,
}

/// A bounded write whose payload already lives in immutable object storage.
/// Database credentials and destinations are selected by binding_id from a
/// Valled-pinned WriterPlan, never supplied by the job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchWrite {
    pub idempotency_key: String,
    pub binding_id: String,
    pub contract: ContractId,
    pub source: ObjectRef,
    pub progress: ProgressPreference,
}

impl BatchWrite {
    pub fn validate(&self) -> Result<(), WriterError> {
        validate_idempotency_key(&self.idempotency_key)?;
        validate_token("binding_id", &self.binding_id)?;
        if self.source.size_bytes() == 0 {
            return Err(WriterError::Invalid("batch source is empty".into()));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WriteState {
    Pending,
    Running,
    RetryPending,
    Reconciling,
    Complete,
    Failed,
    Aborted,
}

impl WriteState {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Complete | Self::Failed | Self::Aborted)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchReceipt {
    pub write_id: Uuid,
    pub state: WriteState,
    pub affected_rows: Option<u64>,
    pub output_objects: Vec<ObjectRef>,
    /// Opaque backend identity used to reconcile an ambiguous commit.
    pub commit_token: Option<String>,
    pub completed_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkLease {
    pub work_id: Uuid,
    pub replica_id: String,
    pub attempt: u32,
    pub expires_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProgressStage {
    Accepted,
    Uploading,
    Verifying,
    Writing,
    Committing,
    Complete,
    Retrying,
    Aborted,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProgressEvent {
    pub event_id: Uuid,
    pub work_id: Uuid,
    pub stage: ProgressStage,
    pub completed_units: Option<u64>,
    pub total_units: Option<u64>,
    pub attempt: u32,
    pub occurred_at: DateTime<Utc>,
}

fn validate_idempotency_key(value: &str) -> Result<(), WriterError> {
    if value.trim().is_empty() || value.len() > MAX_IDEMPOTENCY_KEY_LENGTH {
        return Err(WriterError::Invalid(
            "idempotency key must contain between 1 and 512 characters".into(),
        ));
    }
    if value.chars().any(char::is_control) {
        return Err(WriterError::Invalid(
            "idempotency key contains a control character".into(),
        ));
    }
    Ok(())
}

pub(crate) fn validate_token(label: &str, value: &str) -> Result<(), WriterError> {
    if value.trim().is_empty() || value.len() > MAX_TOKEN_LENGTH {
        return Err(WriterError::Invalid(format!(
            "{label} must contain between 1 and {MAX_TOKEN_LENGTH} characters"
        )));
    }
    if !value.bytes().all(|byte| {
        byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-' | b':' | b'/')
    }) {
        return Err(WriterError::Invalid(format!(
            "{label} contains an unsupported character"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finalize_requires_ordered_contiguous_parts() {
        let request = FinalizeUpload {
            upload_id: Uuid::nil(),
            parts: vec![CompletedPart {
                part_number: 2,
                etag: "etag".into(),
            }],
        };
        assert!(request.validate().is_err());
    }

    #[test]
    fn filenames_cannot_inject_log_lines() {
        let request = BeginUpload {
            idempotency_key: "request-1".into(),
            filename: "safe.csv\nforged=true".into(),
            declared_media_type: Some("text/csv".into()),
            expected_size_bytes: 10,
            progress: ProgressPreference::Disabled,
        };
        assert!(request.validate(100).is_err());
    }
}
