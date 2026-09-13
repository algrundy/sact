use std::{collections::BTreeMap, fmt};

use chrono::{DateTime, Utc};
use sact_runtime::ProgressDetail;
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use valle_core::{components::ContractId, objects::ObjectRef};

use crate::ReaderError;

const MAX_TOKEN_LENGTH: usize = 256;
const MAX_CURSOR_LENGTH: usize = 4096;

/// Identity established by the authenticated transport. Request JSON must
/// never be trusted to construct this context directly.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadContext {
    pub principal_id: String,
    pub space_id: String,
    pub deployment_id: Option<Uuid>,
}

impl ReadContext {
    pub fn validate(&self) -> Result<(), ReaderError> {
        validate_token("principal_id", &self.principal_id)?;
        validate_token("space_id", &self.space_id)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadRequest {
    pub binding_id: String,
    pub contract: ContractId,
    pub input: ReadInput,
    pub maximum_rows: Option<u64>,
    pub cursor: Option<String>,
    /// What the caller would like to see. The deployment's configured ceiling
    /// is applied on top of it; a caller cannot raise it.
    #[serde(default)]
    pub progress: ProgressDetail,
}

/// Request for a scoped, short-lived object download. The object route must
/// still be admitted by the deployment-pinned binding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DownloadRequest {
    pub binding_id: String,
    pub contract: ContractId,
    pub object: ObjectRef,
    pub range: Option<ByteRange>,
    #[serde(default)]
    pub progress: ProgressDetail,
}

impl DownloadRequest {
    pub fn validate(&self) -> Result<(), ReaderError> {
        validate_token("binding_id", &self.binding_id)?;
        if self.object.size_bytes() == 0 {
            return Err(ReaderError::Invalid("source object is empty".into()));
        }
        if let Some(range) = self.range {
            range.validate(self.object.size_bytes())?;
        }
        Ok(())
    }
}

impl ReadRequest {
    pub fn validate(&self) -> Result<(), ReaderError> {
        validate_token("binding_id", &self.binding_id)?;
        if self.maximum_rows == Some(0) {
            return Err(ReaderError::Invalid(
                "maximum_rows must be positive when supplied".into(),
            ));
        }
        if self
            .cursor
            .as_ref()
            .is_some_and(|cursor| cursor.is_empty() || cursor.len() > MAX_CURSOR_LENGTH)
        {
            return Err(ReaderError::Invalid("cursor is invalid".into()));
        }
        if let ReadInput::Object { object, range } = &self.input {
            if object.size_bytes() == 0 {
                return Err(ReaderError::Invalid("source object is empty".into()));
            }
            if let Some(range) = range {
                range.validate(object.size_bytes())?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ReadInput {
    /// Read a previously authorized immutable object. The authorizer must also
    /// verify that its route is permitted by the selected binding.
    Object {
        object: ObjectRef,
        range: Option<ByteRange>,
    },
    /// Execute the binding's registered query with bounded scalar parameters.
    Query {
        parameters: BTreeMap<String, ScalarValue>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ScalarValue {
    Text(String),
    Integer(i64),
    Boolean(bool),
    Null,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ByteRange {
    pub offset: u64,
    pub length: u64,
}

impl ByteRange {
    pub fn validate(&self, object_size: u64) -> Result<(), ReaderError> {
        if self.length == 0
            || self
                .offset
                .checked_add(self.length)
                .is_none_or(|end| end > object_size)
        {
            return Err(ReaderError::Invalid(
                "byte range is outside the source object".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadState {
    Accepted,
    Reading,
    Complete,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadReceipt {
    pub read_id: Uuid,
    pub state: ReadState,
    pub output: Option<ReadOutput>,
    pub completed_at: Option<DateTime<Utc>>,
}

/// Reference-oriented output. Query pages are materialized as bounded,
/// immutable objects rather than returned as unbounded inline rows.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ReadOutput {
    Object {
        object: ObjectRef,
    },
    Page {
        object: ObjectRef,
        rows: u64,
        next_cursor: Option<String>,
    },
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PresignedDownload {
    pub object: ObjectRef,
    pub url: String,
    pub required_headers: Vec<(String, String)>,
    pub expires_at: DateTime<Utc>,
}

impl fmt::Debug for PresignedDownload {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PresignedDownload")
            .field("object", &self.object)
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

pub(crate) fn validate_token(label: &str, value: &str) -> Result<(), ReaderError> {
    if value.trim().is_empty() || value.len() > MAX_TOKEN_LENGTH {
        return Err(ReaderError::Invalid(format!(
            "{label} must contain between 1 and {MAX_TOKEN_LENGTH} characters"
        )));
    }
    if !value.bytes().all(|byte| {
        byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-' | b':' | b'/')
    }) {
        return Err(ReaderError::Invalid(format!(
            "{label} contains an unsupported character"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_cursor_is_rejected() {
        let request = ReadRequest {
            binding_id: "facts".into(),
            contract: ContractId::declared("fact").unwrap(),
            input: ReadInput::Query {
                parameters: BTreeMap::new(),
            },
            maximum_rows: Some(10),
            cursor: Some(String::new()),
            progress: ProgressDetail::Disabled,
        };
        assert!(request.validate().is_err());
    }
}
