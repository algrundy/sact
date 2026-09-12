use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Determines whether an operation can be retried without changing its input.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureDisposition {
    /// Back off and retry the same idempotent operation.
    Retryable,
    /// The request or authorization must change before another attempt.
    Terminal,
    /// A commit may have succeeded. Reconcile by idempotency key before retrying.
    CommitUnknown,
}

/// Transport-neutral error returned by the Vwriter application boundary.
///
/// Messages must be safe to return to an authenticated caller. Backend URLs,
/// credentials, SQL, and object-store internals belong in protected tracing,
/// never in this value.
#[derive(Debug, Error)]
pub enum WriterError {
    #[error("authentication is required")]
    Unauthenticated,
    #[error("the caller is not authorized for this write")]
    Forbidden,
    #[error("invalid write request: {0}")]
    Invalid(String),
    #[error("write session was not found")]
    NotFound,
    #[error("the request conflicts with an existing idempotent write")]
    Conflict,
    #[error("the write is currently leased by another replica")]
    LeaseUnavailable,
    #[error("the write lease was lost")]
    LeaseLost,
    #[error("the configured backend is temporarily unavailable")]
    BackendUnavailable,
    #[error("the backend rejected the write: {0}")]
    BackendRejected(String),
    #[error("the backend commit result is unknown; reconciliation is required")]
    CommitUnknown,
    #[error("writer state could not be persisted")]
    RepositoryUnavailable,
    #[error("writer progress could not be reported")]
    ProgressUnavailable,
}

impl WriterError {
    pub fn disposition(&self) -> FailureDisposition {
        match self {
            Self::LeaseUnavailable
            | Self::BackendUnavailable
            | Self::RepositoryUnavailable
            | Self::ProgressUnavailable => FailureDisposition::Retryable,
            Self::CommitUnknown => FailureDisposition::CommitUnknown,
            Self::Unauthenticated
            | Self::Forbidden
            | Self::Invalid(_)
            | Self::NotFound
            | Self::Conflict
            | Self::LeaseLost
            | Self::BackendRejected(_) => FailureDisposition::Terminal,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ambiguous_commits_are_never_blindly_retried() {
        assert_eq!(
            WriterError::CommitUnknown.disposition(),
            FailureDisposition::CommitUnknown
        );
    }

    #[test]
    fn availability_failures_are_retryable() {
        assert_eq!(
            WriterError::BackendUnavailable.disposition(),
            FailureDisposition::Retryable
        );
    }
}
