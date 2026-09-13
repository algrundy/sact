use sact_runtime::ServiceError;
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureDisposition {
    Retryable,
    Terminal,
}

#[derive(Debug, Error)]
pub enum ReaderError {
    #[error("authentication is required")]
    Unauthenticated,
    #[error("the caller is not authorized for this read")]
    Forbidden,
    #[error("invalid read request: {0}")]
    Invalid(String),
    #[error("the requested object or result was not found")]
    NotFound,
    #[error("the configured backend is temporarily unavailable")]
    BackendUnavailable,
    #[error("the backend rejected the read: {0}")]
    BackendRejected(String),
    #[error("the response exceeded its configured bound")]
    ResultTooLarge,
    #[error("reader progress could not be reported")]
    ProgressUnavailable,
}

impl ReaderError {
    pub fn disposition(&self) -> FailureDisposition {
        match self {
            Self::BackendUnavailable | Self::ProgressUnavailable => FailureDisposition::Retryable,
            Self::Unauthenticated
            | Self::Forbidden
            | Self::Invalid(_)
            | Self::NotFound
            | Self::BackendRejected(_)
            | Self::ResultTooLarge => FailureDisposition::Terminal,
        }
    }
}

/// Projects an internal reader failure onto the one error shape Sact services
/// put on the wire. See the matching impl in Vwriter for why the public half is
/// deliberately lossy.
impl From<ReaderError> for ServiceError {
    fn from(error: ReaderError) -> Self {
        let detail = error.to_string();
        match error {
            ReaderError::Unauthenticated => ServiceError::unauthenticated(),
            ReaderError::Forbidden => ServiceError::forbidden(),
            ReaderError::Invalid(message) => ServiceError::invalid_request(message),
            ReaderError::NotFound => ServiceError::not_found(),
            ReaderError::BackendUnavailable => {
                ServiceError::backend_unavailable().with_private_detail(detail)
            }
            // The backend's own words may contain SQL or an object key.
            ReaderError::BackendRejected(_) => {
                ServiceError::invalid_request("the backend rejected the read")
                    .with_private_detail(detail)
            }
            ReaderError::ResultTooLarge => ServiceError::new(
                413,
                "result_too_large",
                false,
                "the result exceeds the limit configured for this binding",
            ),
            // Progress is best effort, so this reaching a caller is a bug in the
            // service rather than a condition the caller can act on.
            ReaderError::ProgressUnavailable => {
                ServiceError::internal().with_private_detail(detail)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reader_failures_map_onto_the_shared_error_table() {
        let cases = [
            (ReaderError::Unauthenticated, 401, "unauthenticated", false),
            (ReaderError::Forbidden, 403, "forbidden", false),
            (
                ReaderError::Invalid("bad".into()),
                400,
                "invalid_request",
                false,
            ),
            (ReaderError::NotFound, 404, "not_found", false),
            (
                ReaderError::BackendUnavailable,
                503,
                "backend_unavailable",
                true,
            ),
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
        let public = ServiceError::from(ReaderError::BackendRejected(
            "SELECT * FROM valle.fact_candidate WHERE world_id = 'secret'".into(),
        ));

        assert_eq!(public.code, "invalid_request");
        assert!(!public.message.contains("SELECT"), "{}", public.message);
        assert!(public.private_detail.is_some());
    }
}
