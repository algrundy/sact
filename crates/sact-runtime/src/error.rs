//! The one error shape every Sact service returns on the wire.
//!
//! A `ServiceError` is the *public* half of a failure: a stable machine code, a
//! caller-safe sentence, a retry disposition, and an HTTP status. The private
//! half — the backend message, the signed URL, the SQL, the path that failed —
//! travels in [`ServiceError::private_detail`], which is logged against the
//! request id and never serialized.

use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::Serialize;
use std::fmt;

use crate::request::RequestId;

/// Longest public message we will emit. Long messages are usually a backend
/// string that escaped into the public half by accident.
const MAX_MESSAGE_LENGTH: usize = 512;

/// Transport-safe failure returned by every Sact service.
///
/// The four wire fields are public so services can express a case the
/// constructors below do not cover. `private_detail` is also public but is
/// excluded from `Debug` and from serialization; treat it as write-only.
#[derive(Clone)]
pub struct ServiceError {
    pub code: &'static str,
    pub message: String,
    pub retryable: bool,
    pub http_status: u16,
    /// Operator-facing cause. Logged with the request id, never returned.
    pub private_detail: Option<String>,
}

/// The JSON document returned to callers.
#[derive(Debug, Clone, Serialize)]
pub struct ErrorBody {
    pub request_id: Option<RequestId>,
    pub code: &'static str,
    pub message: String,
    pub retryable: bool,
}

impl ServiceError {
    /// Builds an error, scrubbing the public message first.
    pub fn new(
        http_status: u16,
        code: &'static str,
        retryable: bool,
        message: impl AsRef<str>,
    ) -> Self {
        Self {
            code,
            message: sanitize_public_message(message.as_ref()),
            retryable,
            http_status,
            private_detail: None,
        }
    }

    /// Attaches the operator-facing cause. It is logged, never returned.
    #[must_use]
    pub fn with_private_detail(mut self, detail: impl fmt::Display) -> Self {
        self.private_detail = Some(detail.to_string());
        self
    }

    pub fn unauthenticated() -> Self {
        Self::new(401, "unauthenticated", false, "authentication is required")
    }

    pub fn forbidden() -> Self {
        Self::new(
            403,
            "forbidden",
            false,
            "the caller is not authorized for this binding",
        )
    }

    pub fn invalid_request(message: impl AsRef<str>) -> Self {
        Self::new(400, "invalid_request", false, message)
    }

    pub fn not_found() -> Self {
        Self::new(404, "not_found", false, "the operation was not found")
    }

    pub fn idempotency_conflict() -> Self {
        Self::new(
            409,
            "idempotency_conflict",
            false,
            "the request conflicts with an existing idempotent operation",
        )
    }

    /// The service itself cannot take the work right now: draining, or at its
    /// configured in-flight ceiling.
    pub fn service_unavailable() -> Self {
        Self::new(
            503,
            "service_unavailable",
            true,
            "the service is not accepting new work",
        )
    }

    /// A required backend is temporarily unreachable.
    pub fn backend_unavailable() -> Self {
        Self::new(
            503,
            "backend_unavailable",
            true,
            "the configured storage backend is temporarily unavailable",
        )
    }

    pub fn operation_timeout() -> Self {
        Self::new(
            504,
            "operation_timeout",
            true,
            "the operation exceeded its configured time limit",
        )
    }

    /// A backend commit may or may not have landed. The caller must reconcile
    /// by idempotency key rather than blindly retrying.
    pub fn commit_unknown() -> Self {
        Self::new(
            503,
            "commit_unknown",
            true,
            "the commit result is unknown and requires reconciliation",
        )
    }

    /// An unexpected internal fault. The public message stays deliberately
    /// uninformative; the cause belongs in `private_detail`.
    pub fn internal() -> Self {
        Self::new(
            500,
            "internal_error",
            false,
            "the request could not be completed",
        )
    }

    /// A contract-defined operation whose adapter is not wired up in this
    /// build. Distinct from a fault so callers do not retry it.
    pub fn not_implemented() -> Self {
        Self::new(
            501,
            "not_implemented",
            false,
            "the operation is not available in this deployment",
        )
    }

    pub fn status(&self) -> StatusCode {
        StatusCode::from_u16(self.http_status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
    }

    pub fn body(&self, request_id: Option<RequestId>) -> ErrorBody {
        ErrorBody {
            request_id,
            code: self.code,
            message: self.message.clone(),
            retryable: self.retryable,
        }
    }

    /// Renders the complete response once the request id is known.
    pub fn into_response_with(self, request_id: RequestId) -> Response {
        let mut response = (self.status(), Json(self.body(Some(request_id)))).into_response();
        response.extensions_mut().insert(self);
        response
    }
}

/// Omits `private_detail` so that `tracing::warn!(?error)` cannot leak the
/// backend string it holds. Log it explicitly when you want it.
impl fmt::Debug for ServiceError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ServiceError")
            .field("code", &self.code)
            .field("message", &self.message)
            .field("retryable", &self.retryable)
            .field("http_status", &self.http_status)
            .field(
                "private_detail",
                &self.private_detail.as_ref().map(|_| "<present>"),
            )
            .finish()
    }
}

impl fmt::Display for ServiceError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for ServiceError {}

/// Renders the error without a request id and stashes it in the response
/// extensions. The request-id middleware installed by
/// [`crate::serve`](crate::server::serve) rewrites the body with the correlated
/// id and logs `private_detail`.
impl IntoResponse for ServiceError {
    fn into_response(self) -> Response {
        let mut response = (self.status(), Json(self.body(None))).into_response();
        response.extensions_mut().insert(self);
        response
    }
}

/// Removes from a public message the categories of content that must never
/// cross the service boundary: control characters, URLs, filesystem paths, and
/// anything shaped like `key=value` with a credential-ish key.
///
/// This is a backstop, not a licence to pass backend strings through. Put the
/// real cause in `private_detail`.
pub fn sanitize_public_message(message: &str) -> String {
    let mut sanitized = String::with_capacity(message.len().min(MAX_MESSAGE_LENGTH));

    for word in message.split_whitespace() {
        let word: String = word
            .chars()
            .filter(|character| !character.is_control())
            .collect();
        if word.is_empty() {
            continue;
        }
        if !sanitized.is_empty() {
            sanitized.push(' ');
        }
        if is_unsafe_token(&word) {
            sanitized.push_str(crate::secret::REDACTED);
        } else {
            sanitized.push_str(&word);
        }
        if sanitized.len() >= MAX_MESSAGE_LENGTH {
            break;
        }
    }

    if sanitized.len() > MAX_MESSAGE_LENGTH {
        sanitized.truncate(
            (0..=MAX_MESSAGE_LENGTH)
                .rev()
                .find(|index| sanitized.is_char_boundary(*index))
                .unwrap_or(0),
        );
    }
    if sanitized.is_empty() {
        return "the request could not be completed".to_owned();
    }
    sanitized
}

fn is_unsafe_token(word: &str) -> bool {
    const SENSITIVE_KEYS: [&str; 8] = [
        "password",
        "secret",
        "token",
        "credential",
        "access_key",
        "authorization",
        "signature",
        "x-amz-",
    ];

    let lowered = word.to_ascii_lowercase();
    if lowered.contains("://") || lowered.contains('\\') {
        return true;
    }
    // Absolute filesystem paths, and relative ones with at least one separator.
    let path_like = word.starts_with('/') || word.starts_with("./") || word.starts_with("../");
    if path_like {
        return true;
    }
    if lowered.contains('=') && SENSITIVE_KEYS.iter().any(|key| lowered.contains(key)) {
        return true;
    }
    SENSITIVE_KEYS
        .iter()
        .any(|key| lowered.starts_with(key) || lowered.contains("x-amz-"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_error_table_maps_to_the_documented_status_and_disposition() {
        let cases = [
            (
                ServiceError::unauthenticated(),
                401,
                "unauthenticated",
                false,
            ),
            (ServiceError::forbidden(), 403, "forbidden", false),
            (
                ServiceError::invalid_request("bad"),
                400,
                "invalid_request",
                false,
            ),
            (ServiceError::not_found(), 404, "not_found", false),
            (
                ServiceError::idempotency_conflict(),
                409,
                "idempotency_conflict",
                false,
            ),
            (
                ServiceError::service_unavailable(),
                503,
                "service_unavailable",
                true,
            ),
            (
                ServiceError::backend_unavailable(),
                503,
                "backend_unavailable",
                true,
            ),
            (
                ServiceError::operation_timeout(),
                504,
                "operation_timeout",
                true,
            ),
            (ServiceError::commit_unknown(), 503, "commit_unknown", true),
        ];

        for (error, status, code, retryable) in cases {
            assert_eq!(error.http_status, status, "{code}");
            assert_eq!(error.code, code);
            assert_eq!(error.retryable, retryable, "{code}");
        }
    }

    #[test]
    fn public_messages_drop_urls_paths_and_credentials() {
        let error = ServiceError::invalid_request(
            "upload to https://minio:9000/valle-documents?X-Amz-Signature=abc from /run/valle/resources/minio-primary.json failed",
        );

        assert!(!error.message.contains("minio:9000"));
        assert!(!error.message.contains("X-Amz-Signature"));
        assert!(!error.message.contains("/run/valle"));
        assert!(error.message.contains("upload to"));
    }

    #[test]
    fn control_characters_cannot_forge_log_lines() {
        let error = ServiceError::invalid_request("legitimate\n2026-01-01 ERROR forged");
        assert!(!error.message.contains('\n'));
    }

    #[test]
    fn debug_hides_the_private_detail() {
        let error = ServiceError::backend_unavailable()
            .with_private_detail("connect s3://minio:9000 refused for key AKIAEXAMPLE");
        let debug = format!("{error:?}");
        assert!(!debug.contains("AKIAEXAMPLE"), "{debug}");
        assert!(debug.contains("<present>"));
    }

    #[test]
    fn an_empty_message_still_produces_something_safe() {
        let error = ServiceError::invalid_request("   \n\t ");
        assert!(!error.message.is_empty());
    }
}
