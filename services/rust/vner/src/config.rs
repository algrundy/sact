use anyhow::{Result, ensure};
use sact_runtime::{
    ConfigError, ConnectionRequirement, ResourceKind, ServiceConfig, ServiceSettings,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use valle_core::{components::ContractId, context::DataScope, objects::ObjectRef};

pub type NerConfig = ServiceConfig<NerSettings>;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NerSettings {
    pub bindings: BTreeMap<String, NerBinding>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NerBinding {
    pub space_id: String,
    pub execution_scope: DataScope,
    pub input_contract: ContractId,
    pub output_contract: ContractId,
    pub input: ObjectScope,
    pub output: ObjectScope,
    pub limits: NerLimits,
    pub model: ModelProfile,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectScope {
    pub connection_id: String,
    pub store_id: String,
    pub bucket: String,
    pub prefix: String,
}

impl ObjectScope {
    pub fn validate(&self) -> Result<()> {
        for (kind, value) in [
            ("connection", &self.connection_id),
            ("store", &self.store_id),
            ("bucket", &self.bucket),
        ] {
            sact_runtime::validate_identifier(kind, value, 128)?;
        }
        ensure!(
            !self.prefix.is_empty()
                && !self.prefix.contains(['\\', ':'])
                && self
                    .prefix
                    .split('/')
                    .all(|part| !matches!(part, "" | "." | "..")
                        && !part.chars().any(char::is_control)),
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

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NerLimits {
    pub maximum_input_bytes: u64,
    pub maximum_output_bytes: u64,
    pub maximum_segments: usize,
    pub maximum_segment_bytes: usize,
    pub maximum_mentions: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelProfile {
    pub id: String,
    pub revision: String,
    pub digest_blake3: String,
    pub max_tokens: usize,
    pub score_threshold: f32,
}

impl NerBinding {
    pub fn validate(&self) -> Result<()> {
        sact_runtime::validate_identifier("space", &self.space_id, 128)?;
        self.input.validate()?;
        self.output.validate()?;
        for (name, value) in [
            ("model id", &self.model.id),
            ("model revision", &self.model.revision),
        ] {
            sact_runtime::validate_identifier(name, value, 128)?;
        }
        ensure!(
            self.model.digest_blake3.len() == 64
                && self
                    .model
                    .digest_blake3
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit()),
            "model digest must be a BLAKE3 hex digest"
        );
        ensure!(
            (2..=4096).contains(&self.model.max_tokens),
            "model max_tokens out of range"
        );
        ensure!(
            self.model.score_threshold.is_finite()
                && (0.0..=1.0).contains(&self.model.score_threshold),
            "invalid model score_threshold"
        );
        ensure!(
            self.limits.maximum_input_bytes > 0
                && self.limits.maximum_input_bytes <= 32 * 1024 * 1024
                && self.limits.maximum_output_bytes > 0
                && self.limits.maximum_output_bytes <= 32 * 1024 * 1024
                && self.limits.maximum_segments > 0
                && self.limits.maximum_segments <= 10_000
                && self.limits.maximum_segment_bytes > 0
                && self.limits.maximum_segment_bytes <= 1024 * 1024
                && self.limits.maximum_mentions > 0
                && self.limits.maximum_mentions <= 100_000,
            "NER limits out of range"
        );
        Ok(())
    }
}

impl ServiceSettings for NerSettings {
    fn validate(&self) -> Result<(), ConfigError> {
        if self.bindings.is_empty() {
            return Err(ConfigError::invalid("at least one NER binding is required"));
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
