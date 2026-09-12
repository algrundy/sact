use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    BackendSource, FailureDisposition, PresignedDownload, ProgressEvent, ReadContext, ReadOutput,
    ReadRequest, ReaderBinding, ReaderError,
};

#[derive(Debug)]
pub enum ReaderAction<'a> {
    Read(&'a ReadRequest),
    AuthorizeDownload { read_id: Uuid },
    ReadStatus { read_id: Uuid },
}

#[async_trait]
pub trait ReaderAuthorizer: Send + Sync {
    async fn authorize(
        &self,
        context: &ReadContext,
        action: ReaderAction<'_>,
    ) -> Result<(), ReaderError>;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditEvent {
    pub event_id: Uuid,
    pub principal_id: String,
    pub space_id: String,
    pub deployment_id: Option<Uuid>,
    pub read_id: Uuid,
    pub action: String,
    pub outcome: String,
    pub occurred_at: DateTime<Utc>,
}

#[async_trait]
pub trait AuditRecorder: Send + Sync {
    async fn record(&self, event: AuditEvent) -> Result<(), ReaderError>;
}

#[async_trait]
pub trait ProgressReporter: Send + Sync {
    async fn report(&self, event: ProgressEvent) -> Result<(), ReaderError>;
}

#[derive(Debug, Default)]
pub struct NoopProgressReporter;

#[async_trait]
impl ProgressReporter for NoopProgressReporter {
    async fn report(&self, _event: ProgressEvent) -> Result<(), ReaderError> {
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackendRead {
    pub output: ReadOutput,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackendFailure {
    pub disposition: FailureDisposition,
    pub code: String,
    pub message: String,
}

impl BackendFailure {
    pub fn retryable(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            disposition: FailureDisposition::Retryable,
            code: code.into(),
            message: message.into(),
        }
    }

    pub fn terminal(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            disposition: FailureDisposition::Terminal,
            code: code.into(),
            message: message.into(),
        }
    }
}

#[async_trait]
pub trait ReadBackend: Send + Sync {
    fn kind(&self) -> &'static str;

    async fn read(
        &self,
        context: &ReadContext,
        read_id: Uuid,
        request: &ReadRequest,
        binding: &ReaderBinding,
    ) -> Result<BackendRead, BackendFailure>;
}

pub trait BackendRegistry: Send + Sync {
    fn resolve(&self, source: &BackendSource) -> Result<Arc<dyn ReadBackend>, ReaderError>;
}

/// Issues a short-lived URL only after the binding, object route, and caller
/// have passed authorization. Implementations must never log the returned URL.
#[async_trait]
pub trait DownloadAuthorizer: Send + Sync {
    async fn presign(
        &self,
        context: &ReadContext,
        read_id: Uuid,
        output: &ReadOutput,
    ) -> Result<PresignedDownload, BackendFailure>;
}
