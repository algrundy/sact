//! Request identity.
//!
//! Every request gets exactly one id. It is returned in the `x-request-id`
//! header, embedded in the public error body, attached to progress events, and
//! used as the correlation key for the private log line that explains a public
//! failure.

use std::fmt;

use axum::{
    extract::FromRequestParts,
    http::{HeaderName, HeaderValue, request::Parts},
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::ServiceError;

pub const REQUEST_ID_HEADER: HeaderName = HeaderName::from_static("x-request-id");

/// A time-ordered request identifier.
///
/// UUIDv7 keeps ids sortable by arrival, which makes a log or audit scan over a
/// window cheap without a second timestamp index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct RequestId(Uuid);

impl RequestId {
    pub fn new() -> Self {
        Self(Uuid::now_v7())
    }

    pub fn as_uuid(self) -> Uuid {
        self.0
    }

    pub fn header_value(self) -> HeaderValue {
        HeaderValue::from_str(&self.0.to_string())
            .unwrap_or_else(|_| HeaderValue::from_static("invalid"))
    }
}

impl Default for RequestId {
    fn default() -> Self {
        Self::new()
    }
}

impl From<Uuid> for RequestId {
    fn from(value: Uuid) -> Self {
        Self(value)
    }
}

impl fmt::Display for RequestId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// Reads the id installed by the runtime's request-id middleware.
///
/// A missing id means a handler was mounted outside the runtime's router, which
/// is a wiring bug rather than a caller error.
impl<S: Send + Sync> FromRequestParts<S> for RequestId {
    type Rejection = ServiceError;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        parts.extensions.get::<RequestId>().copied().ok_or_else(|| {
            ServiceError::internal()
                .with_private_detail("request id extension missing; router is misconfigured")
        })
    }
}
