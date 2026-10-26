use sact_runtime::ServiceError;
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureDisposition {
    Retryable,
    Terminal,
}

/// A failure from an adapter — a datasource or a fact sink.
///
/// The `code` and `message` are operator-facing and may name an endpoint's
/// behavior, a table, or a signature. Only the disposition crosses the
/// boundary to a caller; see the projection at the bottom of this file.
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

    pub fn is_retryable(&self) -> bool {
        matches!(self.disposition, FailureDisposition::Retryable)
    }
}

impl std::fmt::Display for BackendFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for BackendFailure {}

#[derive(Debug, Error)]
pub enum TraceError {
    #[error("authentication is required")]
    Unauthenticated,
    #[error("the caller is not authorized for this trace")]
    Forbidden,
    #[error("invalid trace request: {0}")]
    Invalid(String),
    #[error("the configured datasource is temporarily unavailable")]
    SourceUnavailable,
    #[error("the datasource rejected the trace: {0}")]
    SourceRejected(String),
    #[error("the configured fact sink is temporarily unavailable")]
    SinkUnavailable,
    #[error("the fact sink rejected the write: {0}")]
    SinkRejected(String),
    #[error("trace progress could not be reported")]
    ProgressUnavailable,
}

impl TraceError {
    pub fn disposition(&self) -> FailureDisposition {
        match self {
            Self::SourceUnavailable | Self::SinkUnavailable | Self::ProgressUnavailable => {
                FailureDisposition::Retryable
            }
            Self::Unauthenticated
            | Self::Forbidden
            | Self::Invalid(_)
            | Self::SourceRejected(_)
            | Self::SinkRejected(_) => FailureDisposition::Terminal,
        }
    }
}

/// Projects an internal failure onto the one error shape Sact services put on
/// the wire. The public half is deliberately lossy: an adapter's own words can
/// name an RPC provider, a table, or SQL, and none of that is a caller's.
impl From<TraceError> for ServiceError {
    fn from(error: TraceError) -> Self {
        let detail = error.to_string();
        match error {
            TraceError::Unauthenticated => ServiceError::unauthenticated(),
            TraceError::Forbidden => ServiceError::forbidden(),
            TraceError::Invalid(message) => ServiceError::invalid_request(message),
            TraceError::SourceUnavailable | TraceError::SinkUnavailable => {
                ServiceError::backend_unavailable().with_private_detail(detail)
            }
            TraceError::SourceRejected(_) => {
                ServiceError::invalid_request("the datasource rejected the trace")
                    .with_private_detail(detail)
            }
            TraceError::SinkRejected(_) => {
                ServiceError::invalid_request("the fact sink rejected the write")
                    .with_private_detail(detail)
            }
            // Progress is best effort, so this reaching a caller is a bug in
            // the service rather than a condition the caller can act on.
            TraceError::ProgressUnavailable => ServiceError::internal().with_private_detail(detail),
        }
    }
}

impl From<BackendFailure> for ServiceError {
    fn from(failure: BackendFailure) -> Self {
        let detail = failure.to_string();
        match failure.disposition {
            FailureDisposition::Retryable => {
                ServiceError::backend_unavailable().with_private_detail(detail)
            }
            FailureDisposition::Terminal => {
                ServiceError::invalid_request("the backend rejected the trace")
                    .with_private_detail(detail)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trace_failures_map_onto_the_shared_error_table() {
        let cases = [
            (TraceError::Unauthenticated, 401, "unauthenticated", false),
            (TraceError::Forbidden, 403, "forbidden", false),
            (
                TraceError::Invalid("bad".into()),
                400,
                "invalid_request",
                false,
            ),
            (
                TraceError::SourceUnavailable,
                503,
                "backend_unavailable",
                true,
            ),
            (
                TraceError::SinkUnavailable,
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
    fn an_adapter_rejection_never_repeats_what_the_adapter_said() {
        let public = ServiceError::from(BackendFailure::terminal(
            "rpc_rejected",
            "https://rpc.example/?api-key=SECRET returned 401",
        ));

        assert!(!public.message.contains("SECRET"), "{}", public.message);
        assert!(public.private_detail.is_some());
    }
}
