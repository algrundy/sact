use std::{fmt, sync::Arc};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sact_runtime::{AuthError, MountedToken, Secret, ServiceError};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    BackendSource, DownloadRequest, FailureDisposition, PresignedDownload, ReadContext, ReadOutput,
    ReadRequest, ReaderBinding, ReaderError,
};

/// Authentication material collected by the transport.
///
/// Two independent things travel here, and keeping them apart is the point:
///
/// - the **mounted bearer token**, which proves the request came from the
///   Vworker colocated in this pod, and
/// - the **`x-valle-*` identity headers**, which say on whose behalf that
///   Vworker is calling.
///
/// The token is opaque and redacted; the identity values are ordinary
/// identifiers, still untrusted until an authenticator has checked them
/// against the deployment this service was pinned to.
#[derive(Clone, Default)]
pub struct PresentedCredential {
    authorization: Option<Secret<String>>,
    principal_id: Option<String>,
    space_id: Option<String>,
    deployment_id: Option<String>,
}

impl PresentedCredential {
    pub fn bearer(value: impl Into<String>) -> Self {
        Self {
            authorization: Some(Secret::new(value.into())),
            ..Self::default()
        }
    }

    pub fn none() -> Self {
        Self::default()
    }

    /// Attaches the internal identity headers the colocated Vworker sent.
    #[must_use]
    pub fn with_identity(
        mut self,
        principal_id: Option<String>,
        space_id: Option<String>,
        deployment_id: Option<String>,
    ) -> Self {
        self.principal_id = principal_id;
        self.space_id = space_id;
        self.deployment_id = deployment_id;
        self
    }

    pub fn authorization(&self) -> Option<&str> {
        self.authorization
            .as_ref()
            .map(|value| value.expose().as_str())
    }

    pub fn principal_id(&self) -> Option<&str> {
        self.principal_id.as_deref()
    }

    pub fn space_id(&self) -> Option<&str> {
        self.space_id.as_deref()
    }

    pub fn deployment_id(&self) -> Option<&str> {
        self.deployment_id.as_deref()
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
            .field("principal_id", &self.principal_id)
            .field("space_id", &self.space_id)
            .field("deployment_id", &self.deployment_id)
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

/// Refuses everything.
///
/// `serve` uses [`MountedTokenAuthenticator`] instead. This remains for tests
/// and for constructing a deliberately inert application — a service wired up
/// with no way to authenticate anyone should say so by refusing, not by being
/// indistinguishable from a working deployment right up until it was
/// exploited.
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

/// Authenticates the colocated Vworker and adopts the tenant identity it
/// asserts.
///
/// The two halves are deliberately separate checks. The mounted token answers
/// *is this the Vworker in my pod?*; the `x-valle-*` headers answer *on whose
/// behalf?*. Neither alone is enough: a token that leaked to another pod would
/// still fail the deployment check, and an identity header without the token
/// is just a string a stranger typed.
///
/// The token is read once at startup, never per request, and the deployment id
/// comes from the immutable configuration Valled mounted — not from the
/// request, which is what stops a valid token from being replayed into another
/// revision of the same service.
pub struct MountedTokenAuthenticator {
    token: MountedToken,
    deployment_id: Uuid,
}

impl fmt::Debug for MountedTokenAuthenticator {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MountedTokenAuthenticator")
            .field("deployment_id", &self.deployment_id)
            .field("token", &self.token)
            .finish()
    }
}

impl MountedTokenAuthenticator {
    pub fn new(token: MountedToken, deployment_id: Uuid) -> Self {
        Self {
            token,
            deployment_id,
        }
    }

    /// Reads the mounted token. A service whose token is missing, empty, or
    /// malformed fails here, before its listener exists.
    pub async fn load(
        path: impl AsRef<std::path::Path>,
        deployment_id: Uuid,
    ) -> Result<Self, AuthError> {
        Ok(Self::new(MountedToken::load(path).await?, deployment_id))
    }

    /// Reads the token from the path `SACT_AUTH_TOKEN_FILE` names, falling
    /// back to the standard container location.
    pub async fn load_from_environment(deployment_id: Uuid) -> Result<Self, AuthError> {
        Ok(Self::new(
            MountedToken::load_from_environment().await?,
            deployment_id,
        ))
    }

    /// The deployment this service will answer for. Exposed for diagnostics;
    /// it is already public in the mounted configuration.
    pub fn deployment_id(&self) -> Uuid {
        self.deployment_id
    }
}

#[async_trait]
impl RequestAuthenticator for MountedTokenAuthenticator {
    async fn authenticate(
        &self,
        presented: &PresentedCredential,
    ) -> Result<ReadContext, ReaderError> {
        // 1. Prove the caller is the Vworker beside us. Everything below is
        //    only meaningful once this has passed.
        self.token
            .verify_bearer(presented.authorization())
            .map_err(|_| ReaderError::Unauthenticated)?;

        // 2. Read the identity that Vworker authenticated upstream. A request
        //    with a valid token but no identity is a caller that has not said
        //    who it is acting for, which is not something to guess at.
        let (Some(principal_id), Some(space_id), Some(deployment_id)) = (
            presented.principal_id(),
            presented.space_id(),
            presented.deployment_id(),
        ) else {
            return Err(ReaderError::Unauthenticated);
        };

        // 3. Require the presented deployment to be this immutable revision.
        //    A malformed value is a malformed credential (401); a well-formed
        //    one naming another deployment is a real authorization decision
        //    (403), and the two must not be conflated.
        let presented_deployment =
            Uuid::parse_str(deployment_id).map_err(|_| ReaderError::Unauthenticated)?;
        if presented_deployment != self.deployment_id {
            return Err(ReaderError::Forbidden);
        }

        // 4. Only now is it safe to build the authoritative context.
        let context = ReadContext {
            principal_id: principal_id.to_owned(),
            space_id: space_id.to_owned(),
            deployment_id: Some(self.deployment_id),
        };
        context
            .validate()
            .map_err(|_| ReaderError::Unauthenticated)?;
        Ok(context)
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
