use crate::recipe::Recipe;
use anyhow::{Result, ensure};
use sact_runtime::{
    ConfigError, ConnectionRequirement, ResourceKind, ServiceConfig, ServiceSettings,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use valle_core::{components::ContractId, objects::ObjectRef};

pub type ExtractConfig = ServiceConfig<ExtractSettings>;
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExtractSettings {
    pub bindings: BTreeMap<String, ExtractionBinding>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExtractionBinding {
    pub space_id: String,
    pub execution_scope: valle_core::context::DataScope,
    pub input_contract: ContractId,
    pub output_contract: ContractId,
    pub input: ObjectScope,
    pub output: ObjectScope,
    pub limits: ExtractionLimits,
    pub recipe: Recipe,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectScope {
    pub connection_id: String,
    pub store_id: String,
    pub bucket: String,
    pub prefix: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExtractionLimits {
    pub maximum_input_bytes: u64,
    pub maximum_output_bytes: u64,
    pub maximum_elements: usize,
    pub maximum_records: usize,
}
impl ObjectScope {
    fn validate(&self) -> Result<()> {
        for (key, value) in [
            ("connection", &self.connection_id),
            ("store", &self.store_id),
            ("bucket", &self.bucket),
        ] {
            sact_runtime::validate_identifier(key, value, 128)?;
        }
        ensure!(
            !self.prefix.is_empty()
                && !self.prefix.contains(['\\', ':'])
                && self
                    .prefix
                    .split('/')
                    .all(|s| !matches!(s, "" | "." | "..") && !s.chars().any(char::is_control)),
            "unsafe object prefix"
        );
        Ok(())
    }
    pub fn contains(&self, object: &ObjectRef) -> bool {
        object.store_id() == self.store_id
            && object.bucket() == self.bucket
            && object
                .object_key()
                .starts_with(&format!("{}/", self.prefix))
    }
}
impl ExtractionBinding {
    pub fn validate(&self) -> Result<()> {
        sact_runtime::validate_identifier("space", &self.space_id, 128)?;
        self.input.validate()?;
        self.output.validate()?;
        ensure!(
            self.limits.maximum_input_bytes > 0
                && self.limits.maximum_output_bytes > 0
                && self.limits.maximum_elements > 0
                && self.limits.maximum_records > 0,
            "extraction limits must be positive"
        );
        self.recipe.validate()
    }
}
impl ServiceSettings for ExtractSettings {
    fn validate(&self) -> Result<(), ConfigError> {
        if self.bindings.is_empty() {
            return Err(ConfigError::invalid(
                "at least one extraction binding is required",
            ));
        }
        for (id, binding) in &self.bindings {
            sact_runtime::validate_identifier("binding", id, 128)?;
            binding
                .validate()
                .map_err(|e| ConfigError::invalid(e.to_string()))?;
        }
        Ok(())
    }
    fn required_connections(&self) -> BTreeSet<ConnectionRequirement> {
        self.bindings
            .values()
            .flat_map(|b| [&b.input, &b.output])
            .map(|scope| ConnectionRequirement::new(&scope.connection_id, ResourceKind::Minio))
            .collect()
    }
}
