//! Configuration loading.
//!
//! A Sact service reads exactly one configuration file. In production Valled
//! writes it to [`CONTAINER_CONFIG_PATH`]; in development it is
//! `./runners/<service>/config.json`. The file describes permissions, limits,
//! and *resource identifiers*. It never contains an endpoint, a credential, or
//! a path to a credential — those live in the separately mounted resource
//! directory, under the authority boundary described in [`crate::resource`].
//!
//! Configuration is never hot-reloaded. A changed configuration is a new
//! deployment revision, which is what makes a rollback deterministic.

use std::{
    collections::BTreeSet,
    net::SocketAddr,
    path::{Path, PathBuf},
    time::Duration,
};

use serde::{Deserialize, Deserializer, Serialize, de::DeserializeOwned};
use uuid::Uuid;

use crate::{
    progress::ProgressSettings,
    resource::{ConnectionRequirement, ResourceError},
    service::ServiceIdentity,
};

/// Where Valled mounts the generated configuration inside a container.
pub const CONTAINER_CONFIG_PATH: &str = "/run/valle/config/service.json";
/// Where Valled mounts decrypted resources inside a container, on an in-memory
/// volume.
pub const CONTAINER_RESOURCE_DIR: &str = "/run/valle/resources";

/// The only configuration schema this runtime understands.
pub const CONFIG_SCHEMA_VERSION: u32 = 1;

const MAX_SERVICE_ID_LENGTH: usize = 128;

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("configuration file {path} could not be read")]
    Unreadable {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("configuration path {path} is not a regular file")]
    NotAFile { path: PathBuf },
    #[error("configuration file {path} is not valid JSON for this schema: {source}")]
    Malformed {
        path: PathBuf,
        #[source]
        source: serde_json::Error,
    },
    #[error("configuration schema version {found} is unsupported; this build requires {expected}")]
    UnsupportedSchemaVersion { found: u32, expected: u32 },
    #[error("invalid configuration: {0}")]
    Invalid(String),
    #[error(transparent)]
    Resource(#[from] ResourceError),
}

impl ConfigError {
    pub fn invalid(message: impl Into<String>) -> Self {
        Self::Invalid(message.into())
    }
}

/// Limits and listener settings owned by the shared runtime.
///
/// Every one of these is validated before the listener opens, because a service
/// that binds a port and then discovers its own limits are nonsense has already
/// told Valled it is a viable revision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeSettings {
    pub listen_address: SocketAddr,
    /// Ceiling on concurrently executing requests.
    #[serde(default = "default_maximum_in_flight")]
    pub maximum_in_flight: u32,
    /// How long a drain may take before remaining requests are cancelled.
    #[serde(default = "default_shutdown_grace_seconds")]
    pub shutdown_grace_seconds: u64,
    /// Per-request deadline, including time spent waiting for capacity.
    #[serde(default = "default_request_timeout_seconds")]
    pub request_timeout_seconds: u64,
    /// How often the backend readiness probe re-runs once the service is ready.
    #[serde(default = "default_readiness_interval_seconds")]
    pub readiness_interval_seconds: u64,
    /// Consecutive probe failures before the replica reports unready.
    #[serde(default = "default_readiness_failure_threshold")]
    pub readiness_failure_threshold: u32,
}

const fn default_maximum_in_flight() -> u32 {
    64
}
const fn default_shutdown_grace_seconds() -> u64 {
    30
}
const fn default_request_timeout_seconds() -> u64 {
    60
}
const fn default_readiness_interval_seconds() -> u64 {
    10
}
const fn default_readiness_failure_threshold() -> u32 {
    3
}

impl RuntimeSettings {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if !(1..=65_536).contains(&self.maximum_in_flight) {
            return Err(ConfigError::invalid(
                "runtime.maximum_in_flight must be between 1 and 65536",
            ));
        }
        if !(1..=3_600).contains(&self.shutdown_grace_seconds) {
            return Err(ConfigError::invalid(
                "runtime.shutdown_grace_seconds must be between 1 and 3600",
            ));
        }
        if !(1..=3_600).contains(&self.request_timeout_seconds) {
            return Err(ConfigError::invalid(
                "runtime.request_timeout_seconds must be between 1 and 3600",
            ));
        }
        if !(1..=3_600).contains(&self.readiness_interval_seconds) {
            return Err(ConfigError::invalid(
                "runtime.readiness_interval_seconds must be between 1 and 3600",
            ));
        }
        if !(1..=100).contains(&self.readiness_failure_threshold) {
            return Err(ConfigError::invalid(
                "runtime.readiness_failure_threshold must be between 1 and 100",
            ));
        }
        if self.listen_address.port() == 0 {
            return Err(ConfigError::invalid(
                "runtime.listen_address must name a fixed port",
            ));
        }
        Ok(())
    }

    pub fn request_timeout(&self) -> Duration {
        Duration::from_secs(self.request_timeout_seconds)
    }

    pub fn shutdown_grace(&self) -> Duration {
        Duration::from_secs(self.shutdown_grace_seconds)
    }

    pub fn readiness_interval(&self) -> Duration {
        Duration::from_secs(self.readiness_interval_seconds)
    }
}

/// The service-specific half of a configuration file.
///
/// Implementors must derive `#[serde(deny_unknown_fields)]`: an unrecognized
/// key is far more likely to be a typo that silently disables a limit than a
/// forward-compatible addition.
pub trait ServiceSettings: Serialize + DeserializeOwned + Send + Sync + 'static {
    /// Checks every limit and identifier the service owns.
    fn validate(&self) -> Result<(), ConfigError>;

    /// Every resource this configuration refers to, so the runtime can resolve
    /// all of them at startup rather than on first use.
    fn required_connections(&self) -> BTreeSet<ConnectionRequirement>;

    /// Human-readable summary printed by `check-config`. It must not contain
    /// anything that is not already in the configuration file.
    fn summary(&self) -> serde_json::Value {
        serde_json::to_value(self).unwrap_or(serde_json::Value::Null)
    }
}

/// A parsed configuration file: shared runtime half plus service-specific half.
#[derive(Debug, Clone, Serialize)]
pub struct ServiceConfig<S> {
    pub schema_version: u32,
    pub deployment_id: Uuid,
    pub service_id: String,
    pub runtime: RuntimeSettings,
    pub progress: ProgressSettings,
    #[serde(flatten)]
    pub service: S,
}

/// Wire form. The service-specific keys are collected first and then
/// deserialized separately, which is what lets `S` keep
/// `deny_unknown_fields` — serde cannot combine that attribute with `flatten`.
#[derive(Deserialize)]
struct ConfigEnvelope {
    schema_version: u32,
    deployment_id: Uuid,
    service_id: String,
    runtime: RuntimeSettings,
    #[serde(default)]
    progress: ProgressSettings,
    #[serde(flatten)]
    service: serde_json::Map<String, serde_json::Value>,
}

impl<'de, S: DeserializeOwned> Deserialize<'de> for ServiceConfig<S> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let envelope = ConfigEnvelope::deserialize(deserializer)?;
        let service = S::deserialize(serde_json::Value::Object(envelope.service))
            .map_err(serde::de::Error::custom)?;
        Ok(Self {
            schema_version: envelope.schema_version,
            deployment_id: envelope.deployment_id,
            service_id: envelope.service_id,
            runtime: envelope.runtime,
            progress: envelope.progress,
            service,
        })
    }
}

impl<S: ServiceSettings> ServiceConfig<S> {
    pub fn identity(&self) -> ServiceIdentity {
        ServiceIdentity {
            deployment_id: self.deployment_id,
            service_id: self.service_id.clone(),
        }
    }

    /// Validates everything that can be checked without touching a backend.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.schema_version != CONFIG_SCHEMA_VERSION {
            return Err(ConfigError::UnsupportedSchemaVersion {
                found: self.schema_version,
                expected: CONFIG_SCHEMA_VERSION,
            });
        }
        validate_identifier("service_id", &self.service_id, MAX_SERVICE_ID_LENGTH)?;
        self.runtime.validate()?;
        self.service.validate()
    }

    /// Parses and validates a configuration file.
    pub async fn load(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        let path = path.as_ref();
        let metadata =
            tokio::fs::metadata(path)
                .await
                .map_err(|source| ConfigError::Unreadable {
                    path: path.to_owned(),
                    source,
                })?;
        if !metadata.is_file() {
            return Err(ConfigError::NotAFile {
                path: path.to_owned(),
            });
        }

        let bytes = tokio::fs::read(path)
            .await
            .map_err(|source| ConfigError::Unreadable {
                path: path.to_owned(),
                source,
            })?;
        let config: Self =
            serde_json::from_slice(&bytes).map_err(|source| ConfigError::Malformed {
                path: path.to_owned(),
                source,
            })?;
        config.validate()?;
        Ok(config)
    }
}

/// The restrictive identifier grammar shared by service ids, resource ids, and
/// binding ids. It keeps these values safe to embed in a log line, a metric
/// label, or a path segment without escaping.
pub fn validate_identifier(label: &str, value: &str, maximum: usize) -> Result<(), ConfigError> {
    if value.is_empty() || value.len() > maximum {
        return Err(ConfigError::invalid(format!(
            "{label} must contain between 1 and {maximum} characters"
        )));
    }
    if !value
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
    {
        return Err(ConfigError::invalid(format!(
            "{label} may contain only ASCII letters, digits, '.', '_', and '-'"
        )));
    }
    Ok(())
}

/// The pair of paths a service is started with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimePaths {
    pub config: PathBuf,
    pub resources: PathBuf,
}

impl RuntimePaths {
    pub fn new(config: impl Into<PathBuf>, resources: impl Into<PathBuf>) -> Self {
        Self {
            config: config.into(),
            resources: resources.into(),
        }
    }

    /// The production convention: one configuration file and one resource
    /// directory, both mounted by Valled.
    pub fn container_defaults() -> Self {
        Self::new(CONTAINER_CONFIG_PATH, CONTAINER_RESOURCE_DIR)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resource::ResourceKind;

    #[derive(Debug, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct TestSettings {
        connection_id: String,
    }

    impl ServiceSettings for TestSettings {
        fn validate(&self) -> Result<(), ConfigError> {
            validate_identifier("connection_id", &self.connection_id, 128)
        }

        fn required_connections(&self) -> BTreeSet<ConnectionRequirement> {
            BTreeSet::from([ConnectionRequirement::new(
                &self.connection_id,
                ResourceKind::Minio,
            )])
        }
    }

    fn document(extra: &str) -> String {
        format!(
            r#"{{
              "schema_version": 1,
              "deployment_id": "00000000-0000-0000-0000-000000000001",
              "service_id": "vwriter",
              "runtime": {{ "listen_address": "0.0.0.0:8080" }},
              "connection_id": "minio-primary"{extra}
            }}"#
        )
    }

    #[test]
    fn defaults_fill_in_the_optional_runtime_limits() {
        let config: ServiceConfig<TestSettings> = serde_json::from_str(&document("")).unwrap();
        config.validate().unwrap();
        assert_eq!(config.runtime.maximum_in_flight, 64);
        assert_eq!(config.runtime.shutdown_grace_seconds, 30);
        assert_eq!(config.runtime.request_timeout_seconds, 60);
    }

    #[test]
    fn an_unknown_service_key_is_rejected_rather_than_ignored() {
        let error =
            serde_json::from_str::<ServiceConfig<TestSettings>>(&document(r#", "typo": 1"#))
                .unwrap_err();
        assert!(error.to_string().contains("typo"), "{error}");
    }

    #[test]
    fn an_unknown_runtime_key_is_rejected_rather_than_ignored() {
        let document = document("").replace(
            r#"{ "listen_address": "0.0.0.0:8080" }"#,
            r#"{ "listen_address": "0.0.0.0:8080", "maximum_inflight": 4 }"#,
        );
        let error = serde_json::from_str::<ServiceConfig<TestSettings>>(&document).unwrap_err();
        assert!(error.to_string().contains("maximum_inflight"), "{error}");
    }

    #[test]
    fn an_unsupported_schema_version_is_refused() {
        let document = document("").replace(r#""schema_version": 1"#, r#""schema_version": 2"#);
        let config: ServiceConfig<TestSettings> = serde_json::from_str(&document).unwrap();
        assert!(matches!(
            config.validate(),
            Err(ConfigError::UnsupportedSchemaVersion { found: 2, .. })
        ));
    }

    #[test]
    fn nonsense_limits_are_refused_before_anything_binds() {
        let document = document("").replace(
            r#"{ "listen_address": "0.0.0.0:8080" }"#,
            r#"{ "listen_address": "0.0.0.0:8080", "maximum_in_flight": 0 }"#,
        );
        let config: ServiceConfig<TestSettings> = serde_json::from_str(&document).unwrap();
        assert!(config.validate().is_err());
    }

    #[test]
    fn a_malformed_listen_address_fails_at_parse_time() {
        let document = document("").replace(r#""0.0.0.0:8080""#, r#""not-an-address""#);
        assert!(serde_json::from_str::<ServiceConfig<TestSettings>>(&document).is_err());
    }

    #[test]
    fn progress_is_disabled_unless_the_configuration_says_otherwise() {
        let config: ServiceConfig<TestSettings> = serde_json::from_str(&document("")).unwrap();
        assert_eq!(
            config.progress.maximum_detail,
            crate::progress::ProgressDetail::Disabled
        );
    }

    #[test]
    fn identifiers_cannot_smuggle_separators_or_control_characters() {
        for hostile in ["../escape", "a b", "tab\there", "slash/inside", ""] {
            assert!(
                validate_identifier("service_id", hostile, 128).is_err(),
                "accepted {hostile:?}"
            );
        }
        validate_identifier("service_id", "minio-primary.v1_2", 128).unwrap();
    }
}
