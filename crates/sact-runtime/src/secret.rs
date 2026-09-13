//! Values that must never reach a log line, a Debug dump, or a serialized
//! artifact.
//!
//! Resource files carry credentials and internal endpoints. They are parsed
//! into [`Secret`] so that the ordinary reflexes of Rust development — deriving
//! `Debug`, `tracing::info!(?value)`, `serde_json::to_string` — cannot leak
//! them. Reading the protected value requires the deliberate, greppable call
//! [`Secret::expose`].

use std::fmt;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// The single placeholder emitted wherever a protected value would appear.
pub const REDACTED: &str = "<redacted>";

/// A protected value. Deserialization is faithful; Debug, Display, and
/// Serialize are not.
#[derive(Clone, PartialEq, Eq)]
pub struct Secret<T>(T);

impl<T> Secret<T> {
    pub fn new(value: T) -> Self {
        Self(value)
    }

    /// Deliberately read the protected value. Every call site is a place where
    /// a credential could escape, so keep them few and close to the client that
    /// needs them.
    pub fn expose(&self) -> &T {
        &self.0
    }

    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T> fmt::Debug for Secret<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(REDACTED)
    }
}

impl<T> fmt::Display for Secret<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(REDACTED)
    }
}

/// Serializes as the redaction placeholder so that a configuration summary,
/// an audit record, or an error body can never round-trip a credential.
impl<T> Serialize for Secret<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(REDACTED)
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Secret<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        T::deserialize(deserializer).map(Self)
    }
}

impl<T> From<T> for Secret<T> {
    fn from(value: T) -> Self {
        Self(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, Serialize, Deserialize)]
    struct Credentials {
        access_key_id: Secret<String>,
        secret_access_key: Secret<String>,
    }

    #[test]
    fn debug_and_serialization_never_reveal_the_value() {
        let credentials: Credentials =
            serde_json::from_str(r#"{"access_key_id":"minioadmin","secret_access_key":"hunter2"}"#)
                .unwrap();

        assert_eq!(credentials.secret_access_key.expose(), "hunter2");

        let debug = format!("{credentials:?}");
        let json = serde_json::to_string(&credentials).unwrap();
        for rendering in [debug, json] {
            assert!(!rendering.contains("hunter2"), "leaked: {rendering}");
            assert!(!rendering.contains("minioadmin"), "leaked: {rendering}");
            assert!(rendering.contains(REDACTED));
        }
    }
}
