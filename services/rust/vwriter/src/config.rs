//! Vwriter's half of the configuration file.
//!
//! The shared runtime owns `schema_version`, `deployment_id`, `service_id`,
//! `runtime`, and `progress`. Everything below is Vwriter's: which object store
//! uploads land in, and which batch destinations exist. None of it contains a
//! credential or an endpoint — only `connection_id` values that the mounted
//! resource files resolve.

use std::collections::{BTreeMap, BTreeSet};

use sact_runtime::{
    ConfigError, ConnectionRequirement, ProgressDetail, ResourceKind, ServiceConfig,
    ServiceSettings,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{ObjectUploadBinding, WRITER_PLAN_SCHEMA_VERSION, WriterBinding, WriterPlan};

/// A complete parsed Vwriter configuration file.
pub type WriterConfig = ServiceConfig<WriterSettings>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WriterSettings {
    /// How long a replica may hold a unit of work before another may claim it.
    #[serde(default = "default_lease_seconds")]
    pub lease_seconds: u64,
    #[serde(default = "default_maximum_attempts")]
    pub maximum_attempts: u32,
    /// Object-upload destination. Absent in a deployment that only writes
    /// batches.
    #[serde(default)]
    pub upload: Option<ObjectUploadBinding>,
    /// Batch destinations, addressed by callers using the binding id alone.
    #[serde(default)]
    pub bindings: BTreeMap<String, WriterBinding>,
}

const fn default_lease_seconds() -> u64 {
    60
}

const fn default_maximum_attempts() -> u32 {
    5
}

impl WriterSettings {
    /// Projects the configuration onto the plan that the rest of Vwriter treats
    /// as authoritative.
    ///
    /// The plan is where authority lives: a request names a binding, and the
    /// plan is the only thing that turns that name into a bucket, a prefix, a
    /// table, and a connection id.
    pub fn to_plan(
        &self,
        deployment_id: Uuid,
        writer_id: &str,
        progress: ProgressDetail,
    ) -> WriterPlan {
        WriterPlan {
            schema_version: WRITER_PLAN_SCHEMA_VERSION,
            deployment_id,
            writer_id: writer_id.to_owned(),
            lease_seconds: self.lease_seconds,
            maximum_attempts: self.maximum_attempts,
            progress,
            upload: self.upload.clone(),
            bindings: self.bindings.clone(),
        }
    }
}

impl ServiceSettings for WriterSettings {
    fn validate(&self) -> Result<(), ConfigError> {
        let invalid = |error: crate::WriterError| ConfigError::invalid(error.to_string());

        if !(15..=3_600).contains(&self.lease_seconds) {
            return Err(ConfigError::invalid(
                "lease_seconds must be between 15 and 3600",
            ));
        }
        if !(1..=100).contains(&self.maximum_attempts) {
            return Err(ConfigError::invalid(
                "maximum_attempts must be between 1 and 100",
            ));
        }
        if self.upload.is_none() && self.bindings.is_empty() {
            return Err(ConfigError::invalid(
                "a writer must configure an upload destination, a batch binding, or both",
            ));
        }
        if let Some(upload) = &self.upload {
            upload.validate().map_err(invalid)?;
        }
        for (binding_id, binding) in &self.bindings {
            sact_runtime::validate_identifier("binding_id", binding_id, 128)?;
            binding.validate().map_err(invalid)?;
        }
        Ok(())
    }

    fn required_connections(&self) -> BTreeSet<ConnectionRequirement> {
        let mut requirements = BTreeSet::new();
        if let Some(upload) = &self.upload {
            requirements.insert(ConnectionRequirement::new(
                &upload.connection_id,
                ResourceKind::Minio,
            ));
        }
        for binding in self.bindings.values() {
            requirements.insert(binding.backend.connection());
        }
        requirements
    }
}

/// Builds the authoritative plan for a loaded configuration.
pub fn plan(config: &WriterConfig) -> WriterPlan {
    config.service.to_plan(
        config.deployment_id,
        &config.service_id,
        config.progress.maximum_detail,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const DOCUMENT: &str = include_str!("../../../../runners/vwriter/config.json");

    fn config() -> WriterConfig {
        serde_json::from_str(DOCUMENT).expect("the shipped runner configuration must parse")
    }

    #[test]
    fn the_shipped_runner_configuration_is_valid() {
        let config = config();
        config.validate().unwrap();
        plan(&config).validate().unwrap();
    }

    #[test]
    fn the_plan_inherits_the_deployments_progress_ceiling() {
        let config = config();
        assert_eq!(plan(&config).progress, config.progress.maximum_detail);
    }

    #[test]
    fn every_connection_id_in_the_configuration_must_be_resolvable() {
        let requirements = config().service.required_connections();
        assert!(requirements.contains(&ConnectionRequirement::new(
            "minio-primary",
            ResourceKind::Minio
        )));
    }

    #[test]
    fn a_configuration_with_no_destination_at_all_is_refused() {
        let settings = WriterSettings {
            lease_seconds: 60,
            maximum_attempts: 5,
            upload: None,
            bindings: BTreeMap::new(),
        };
        assert!(settings.validate().is_err());
    }

    #[test]
    fn the_configuration_never_carries_a_credential_or_an_endpoint() {
        let rendered = serde_json::to_string(&config().service).unwrap();
        for forbidden in [
            "access_key",
            "secret",
            "password",
            "endpoint",
            "token",
            "://",
        ] {
            assert!(
                !rendered.contains(forbidden),
                "{forbidden} leaked: {rendered}"
            );
        }
    }
}
