//! The boundaries Vtrace is wired across.
//!
//! Two of them are the interesting ones:
//!
//! - [`DataSource`](crate::source::DataSource), in `source.rs`, is where raw
//!   transactions come from.
//! - [`FactSink`] is where the facts they become go.
//!
//! The rest — authentication, authorization, audit — are the same shapes
//! Vwriter and Vreader use, because a service that authenticated differently
//! from its neighbors would be the thing an operator gets wrong.

use std::{fmt, sync::Arc};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sact_runtime::{AuthError, MountedToken, Secret};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    BackendFailure, Fact, SinkTarget, SourceSelector, TraceContext, TraceError, TraceRequest,
    source::DataSource,
};

/// Authentication material collected by the transport.
///
/// Two independent things travel here, and keeping them apart is the point:
///
/// - the **mounted bearer token**, which proves the request came from the
///   Vworker colocated in this pod, and
/// - the **`x-valle-*` identity headers**, which say on whose behalf that
///   Vworker is calling.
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

/// Turns transport credentials into an authoritative [`TraceContext`].
#[async_trait]
pub trait RequestAuthenticator: Send + Sync {
    async fn authenticate(
        &self,
        presented: &PresentedCredential,
    ) -> Result<TraceContext, TraceError>;
}

/// Refuses everything.
///
/// `serve` uses [`MountedTokenAuthenticator`] instead. A service wired up with
/// no way to authenticate anyone should say so by refusing, not by being
/// indistinguishable from a working deployment right up until it was
/// exploited.
#[derive(Debug, Default)]
pub struct DenyAllAuthenticator;

#[async_trait]
impl RequestAuthenticator for DenyAllAuthenticator {
    async fn authenticate(
        &self,
        _presented: &PresentedCredential,
    ) -> Result<TraceContext, TraceError> {
        Err(TraceError::Unauthenticated)
    }
}

/// Authenticates the colocated Vworker and adopts the tenant identity it
/// asserts.
///
/// The two halves are deliberately separate checks. The mounted token answers
/// *is this the Vworker in my pod?*; the `x-valle-*` headers answer *on whose
/// behalf?*. Neither alone is enough.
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

    pub fn deployment_id(&self) -> Uuid {
        self.deployment_id
    }
}

#[async_trait]
impl RequestAuthenticator for MountedTokenAuthenticator {
    async fn authenticate(
        &self,
        presented: &PresentedCredential,
    ) -> Result<TraceContext, TraceError> {
        // 1. Prove the caller is the Vworker beside us.
        self.token
            .verify_bearer(presented.authorization())
            .map_err(|_| TraceError::Unauthenticated)?;

        // 2. Read the identity Vworker authenticated upstream. A valid token
        //    with no identity is a caller that has not said who it is acting
        //    for, which is not something to guess at.
        let (Some(principal_id), Some(space_id), Some(deployment_id)) = (
            presented.principal_id(),
            presented.space_id(),
            presented.deployment_id(),
        ) else {
            return Err(TraceError::Unauthenticated);
        };

        // 3. Require the presented deployment to be this immutable revision.
        //    A malformed value is a malformed credential (401); a well-formed
        //    one naming another deployment is a real authorization decision
        //    (403), and the two must not be conflated.
        let presented_deployment =
            Uuid::parse_str(deployment_id).map_err(|_| TraceError::Unauthenticated)?;
        if presented_deployment != self.deployment_id {
            return Err(TraceError::Forbidden);
        }

        let context = TraceContext {
            principal_id: principal_id.to_owned(),
            space_id: space_id.to_owned(),
            deployment_id: Some(self.deployment_id),
        };
        context
            .validate()
            .map_err(|_| TraceError::Unauthenticated)?;
        Ok(context)
    }
}

#[derive(Debug)]
pub enum TraceAction<'a> {
    Trace(&'a TraceRequest),
}

#[async_trait]
pub trait TraceAuthorizer: Send + Sync {
    async fn authorize(
        &self,
        context: &TraceContext,
        action: TraceAction<'_>,
    ) -> Result<(), TraceError>;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditEvent {
    pub event_id: Uuid,
    pub principal_id: String,
    pub space_id: String,
    pub deployment_id: Option<Uuid>,
    pub trace_id: Uuid,
    pub action: String,
    pub outcome: String,
    pub occurred_at: DateTime<Utc>,
}

#[async_trait]
pub trait AuditRecorder: Send + Sync {
    async fn record(&self, event: AuditEvent) -> Result<(), TraceError>;
}

/// Where facts land.
///
/// Deliberately append-only and batch-shaped. Deduplication is not this
/// service's job — fact ids are deterministic so that a later vdupe pass, or a
/// `ReplacingMergeTree`, can do it — and a sink that tried to be clever about
/// duplicates would be making that decision on vdupe's behalf.
#[async_trait]
pub trait FactSink: Send + Sync {
    /// Stable name for logs and plan summaries.
    fn kind(&self) -> &'static str;

    /// Cheap reachability check used by the readiness probe.
    async fn probe(&self) -> Result<(), BackendFailure>;

    /// Appends a batch and returns how many rows were accepted.
    async fn append(&self, facts: &[Fact]) -> Result<u64, BackendFailure>;
}

/// Resolves the pinned source of a binding to a live adapter.
pub trait SourceRegistry: Send + Sync {
    fn resolve(&self, selector: &SourceSelector) -> Result<Arc<dyn DataSource>, TraceError>;
}

/// Resolves the pinned sink of a binding to a live adapter.
pub trait SinkRegistry: Send + Sync {
    fn resolve(&self, target: &SinkTarget) -> Result<Arc<dyn FactSink>, TraceError>;
}

/// A sink that keeps facts in memory.
///
/// This is how the pipeline is tested end to end without a ClickHouse: a
/// fixture datasource in, real Carbon decoding and real fact mapping through
/// the middle, and the rows readable at the end.
#[derive(Debug, Default)]
pub struct RecordingFactSink {
    facts: std::sync::Mutex<Vec<Fact>>,
}

impl RecordingFactSink {
    pub fn facts(&self) -> Vec<Fact> {
        self.facts
            .lock()
            .expect("recording sink is not poisoned")
            .clone()
    }
}

#[async_trait]
impl FactSink for RecordingFactSink {
    fn kind(&self) -> &'static str {
        "recording"
    }

    async fn probe(&self) -> Result<(), BackendFailure> {
        Ok(())
    }

    async fn append(&self, facts: &[Fact]) -> Result<u64, BackendFailure> {
        let mut held = self.facts.lock().expect("recording sink is not poisoned");
        held.extend_from_slice(facts);
        Ok(facts.len() as u64)
    }
}

/// A registry that answers with one adapter whatever the binding selects.
///
/// Useful for a single-binding deployment and for tests; a deployment with
/// several distinct sources should register them by selector instead.
pub struct FixedRegistry<T> {
    adapter: Arc<T>,
}

impl<T> FixedRegistry<T> {
    pub fn new(adapter: Arc<T>) -> Self {
        Self { adapter }
    }
}

impl<T: DataSource + 'static> SourceRegistry for FixedRegistry<T> {
    fn resolve(&self, _selector: &SourceSelector) -> Result<Arc<dyn DataSource>, TraceError> {
        Ok(self.adapter.clone())
    }
}

impl<T: FactSink + 'static> SinkRegistry for FixedRegistry<T> {
    fn resolve(&self, _target: &SinkTarget) -> Result<Arc<dyn FactSink>, TraceError> {
        Ok(self.adapter.clone())
    }
}
