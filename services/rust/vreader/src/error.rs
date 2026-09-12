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
