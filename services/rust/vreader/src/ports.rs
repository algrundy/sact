use std::{fmt, sync::Arc};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sact_runtime::{Secret, ServiceError};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    BackendSource, DownloadRequest, FailureDisposition, PresignedDownload, ReadContext, ReadOutput,
    ReadRequest, ReaderBinding, ReaderError,
};

/// Authentication material collected by the transport.
///
/// It is deliberately opaque and redacted: the HTTP layer copies the presented
/// header in and hands it to an authenticator, and nothing between those two
/// points can print it.
#[derive(Clone, Default)]
pub struct PresentedCredential {
    authorization: Option<Secret<String>>,
}

impl PresentedCredential {
    pub fn bearer(value: impl Into<String>) -> Self {
        Self {
            authorization: Some(Secret::new(value.into())),
        }
    }

    pub fn none() -> Self {
        Self::default()
    }

    pub fn authorization(&self) -> Option<&str> {
        self.authorization
            .as_ref()
            .map(|value| value.expose().as_str())
    }

    pub fn is_present(&self) -> bool {
        self.authorization.is_some()
    }
}

impl fmt::Debug for PresentedCredential {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PresentedCredential")
            .field("present", &self.is_present())
            .finish()
    }
}

/// Turns transport credentials into an authoritative [`ReadContext`].
///
/// This is the only way a `ReadContext` may come into existence. Request JSON
/// is never deserialized into one, because a caller that could name its own
/// principal or space would be authorizing itself.
#[async_trait]
pub trait RequestAuthenticator: Send + Sync {
    async fn authenticate(
        &self,
        presented: &PresentedCredential,
    ) -> Result<ReadContext, ReaderError>;
}

/// The default authenticator: refuse everything.
///
/// VGate-issued assertions replace this. Until they do, failing closed is the
/// only safe default.
#[derive(Debug, Default)]
pub struct DenyAllAuthenticator;

#[async_trait]
impl RequestAuthenticator for DenyAllAuthenticator {
    async fn authenticate(
        &self,
        _presented: &PresentedCredential,
    ) -> Result<ReadContext, ReaderError> {
        Err(ReaderError::Unauthenticated)
    }
}

#[derive(Debug)]
pub enum ReaderAction<'a> {
    Read(&'a ReadRequest),
    AuthorizeDownload(&'a DownloadRequest),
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

    /// Cheap reachability check used by the readiness probe. It must not
    /// mutate anything and must not be expensive enough to matter at the
    /// configured probe interval.
    async fn probe(&self) -> Result<(), BackendFailure>;

    async fn read(
        &self,
        context: &ReadContext,
        read_id: Uuid,
        request: &ReadRequest,
        binding: &ReaderBinding,
    ) -> Result<BackendRead, BackendFailure>;

    async fn presign_download(
        &self,
        context: &ReadContext,
        read_id: Uuid,
        request: &DownloadRequest,
        binding: &ReaderBinding,
    ) -> Result<PresignedDownload, BackendFailure>;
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

/// Projects an adapter failure onto the public error shape.
///
/// The adapter's own `code` and `message` are operator-facing: they may name a
/// bucket, an object key, or SQL. Only the disposition crosses the boundary.
impl From<BackendFailure> for ServiceError {
    fn from(failure: BackendFailure) -> Self {
        let detail = format!("{}: {}", failure.code, failure.message);
        if failure.code == "object_not_found" {
            return ServiceError::not_found().with_private_detail(detail);
        }
        if failure.code == "forbidden_object_route" {
            return ServiceError::forbidden().with_private_detail(detail);
        }
        match failure.disposition {
            FailureDisposition::Retryable => {
                ServiceError::backend_unavailable().with_private_detail(detail)
            }
            FailureDisposition::Terminal => {
                ServiceError::invalid_request("the backend rejected the read")
                    .with_private_detail(detail)
            }
        }
    }
}
