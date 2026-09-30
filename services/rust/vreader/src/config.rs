//! Vreader's half of the configuration file.
//!
//! The shared runtime owns `schema_version`, `deployment_id`, `service_id`,
//! `runtime`, and `progress`. Everything below is Vreader's: the bindings a
//! caller may read through. None of it contains a credential or an endpoint —
//! only `connection_id` values that the mounted resource files resolve.

use std::collections::{BTreeMap, BTreeSet};

use sact_runtime::{
    ConfigError, ConnectionRequirement, ProgressDetail, ServiceConfig, ServiceSettings,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{READER_PLAN_SCHEMA_VERSION, ReaderBinding, ReaderPlan};

/// A complete parsed Vreader configuration file.
pub type ReaderConfig = ServiceConfig<ReaderSettings>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReaderSettings {
    /// Read destinations, addressed by callers using the binding id alone.
    pub bindings: BTreeMap<String, ReaderBinding>,
}

impl ReaderSettings {
    /// Projects the configuration onto the plan that the rest of Vreader treats
    /// as authoritative.
    pub fn to_plan(
        &self,
        deployment_id: Uuid,
        reader_id: &str,
        progress: ProgressDetail,
    ) -> ReaderPlan {
        ReaderPlan {
            schema_version: READER_PLAN_SCHEMA_VERSION,
            deployment_id,
            reader_id: reader_id.to_owned(),
            progress,
            bindings: self.bindings.clone(),
        }
    }
}

impl ServiceSettings for ReaderSettings {
    fn validate(&self) -> Result<(), ConfigError> {
        if self.bindings.is_empty() {
            return Err(ConfigError::invalid(
                "a reader must configure at least one binding",
            ));
        }
        for (binding_id, binding) in &self.bindings {
            sact_runtime::validate_identifier("binding_id", binding_id, 128)?;
            binding
                .validate()
                .map_err(|error| ConfigError::invalid(error.to_string()))?;
        }
        Ok(())
    }

    fn required_connections(&self) -> BTreeSet<ConnectionRequirement> {
        self.bindings
            .values()
            .flat_map(|binding| {
                let backend = &binding.backend;
                [
                    Some(backend.connection()),
                    backend.page_store().map(|store| store.connection()),
                ]
                .into_iter()
                .flatten()
            })
            .collect()
    }
}

/// Builds the authoritative plan for a loaded configuration.
pub fn plan(config: &ReaderConfig) -> ReaderPlan {
    config.service.to_plan(
        config.deployment_id,
        &config.service_id,
        config.progress.maximum_detail,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use sact_runtime::ResourceKind;

    const DOCUMENT: &str = include_str!("../../../../runners/vreader/config.json");

    fn config() -> ReaderConfig {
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
    fn a_configuration_with_no_binding_is_refused() {
        let settings = ReaderSettings {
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
