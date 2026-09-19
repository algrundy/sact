use sact_runtime::ServiceError;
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
    #[error("the batch exceeds the limit configured for this binding")]
    BatchTooLarge,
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
            | Self::BatchTooLarge
            | Self::NotFound
            | Self::Conflict
            | Self::LeaseLost
            | Self::BackendRejected(_) => FailureDisposition::Terminal,
        }
    }
}

/// Projects an internal writer failure onto the one error shape Sact services
/// put on the wire.
///
/// The public half is deliberately lossy. Anything a caller must not learn —
/// which backend refused the write, what it said, which lease was lost — is
/// moved into the private detail that the runtime logs against the request id.
///
/// Note that retry disposition is answered twice, for two different audiences.
/// [`FailureDisposition`] tells *this replica's* work loop whether to try
/// again; `ServiceError::retryable` tells the *caller* whether resubmitting is
/// worthwhile. `LeaseLost` is the case where they differ: this replica must
/// stop, but the caller should poll again because another replica is taking
/// over.
impl From<WriterError> for ServiceError {
    fn from(error: WriterError) -> Self {
        let detail = error.to_string();
        match error {
            WriterError::Unauthenticated => ServiceError::unauthenticated(),
            WriterError::Forbidden => ServiceError::forbidden(),
            WriterError::Invalid(message) => ServiceError::invalid_request(message),
            // 413 rather than 400: the request is well formed, and the caller
            // needs to know the size is what the deployment refused.
            WriterError::BatchTooLarge => ServiceError::new(
                413,
                "batch_too_large",
                false,
                "the batch exceeds the limit configured for this binding",
            ),
            WriterError::NotFound => ServiceError::not_found(),
            WriterError::Conflict => ServiceError::idempotency_conflict(),
            WriterError::LeaseUnavailable | WriterError::LeaseLost => {
                ServiceError::service_unavailable().with_private_detail(detail)
            }
            WriterError::BackendUnavailable | WriterError::RepositoryUnavailable => {
                ServiceError::backend_unavailable().with_private_detail(detail)
            }
            // The backend's own words may contain SQL, an object key, or a
            // constraint name. The caller learns only that its write was bad.
            WriterError::BackendRejected(_) => {
                ServiceError::invalid_request("the backend rejected the write")
                    .with_private_detail(detail)
            }
            WriterError::CommitUnknown => {
                ServiceError::commit_unknown().with_private_detail(detail)
            }
            // Progress is best effort, so this reaching a caller is a bug in the
            // service rather than a condition the caller can act on.
            WriterError::ProgressUnavailable => {
                ServiceError::internal().with_private_detail(detail)
            }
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

    #[test]
    fn writer_failures_map_onto_the_shared_error_table() {
        let cases = [
            (WriterError::Unauthenticated, 401, "unauthenticated", false),
            (WriterError::Forbidden, 403, "forbidden", false),
            (
                WriterError::Invalid("bad".into()),
                400,
                "invalid_request",
                false,
            ),
            (WriterError::NotFound, 404, "not_found", false),
            (WriterError::Conflict, 409, "idempotency_conflict", false),
            (
                WriterError::LeaseUnavailable,
                503,
                "service_unavailable",
                true,
            ),
            (
                WriterError::BackendUnavailable,
                503,
                "backend_unavailable",
                true,
            ),
            (WriterError::CommitUnknown, 503, "commit_unknown", true),
        ];

        for (error, status, code, retryable) in cases {
            let public = ServiceError::from(error);
            assert_eq!(public.http_status, status, "{code}");
            assert_eq!(public.code, code);
            assert_eq!(public.retryable, retryable, "{code}");
        }
    }

    #[test]
    fn a_backend_rejection_never_repeats_what_the_backend_said() {
        let public = ServiceError::from(WriterError::BackendRejected(
            "ERROR: duplicate key value violates unique constraint \"documents_pkey\"".into(),
        ));

        assert_eq!(public.code, "invalid_request");
        assert!(
            !public.message.contains("documents_pkey"),
            "{}",
            public.message
        );
        assert!(
            public
                .private_detail
                .as_deref()
                .is_some_and(|detail| detail.contains("documents_pkey")),
            "the cause must still reach the operator log"
        );
    }
}
