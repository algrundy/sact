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
    /// Recipe-driven field extraction (CSV/TSV, text, Markdown, HTML).
    #[serde(default)]
    pub bindings: BTreeMap<String, ExtractionBinding>,
    /// Page-addressed canonical text (`document-text-v1`) from PDF text layers.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub document_text: BTreeMap<String, DocumentTextBinding>,
}
/// One deployment-pinned PDF-to-canonical-text binding. There is no recipe:
/// the output shape is fixed, and the reader is named so a future reader
/// cannot silently replace this one under the same binding.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DocumentTextBinding {
    pub space_id: String,
    pub execution_scope: valle_core::context::DataScope,
    pub input_contract: ContractId,
    pub output_contract: ContractId,
    pub reader: String,
    pub input: ObjectScope,
    pub output: ObjectScope,
    pub limits: DocumentTextLimits,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DocumentTextLimits {
    pub maximum_input_bytes: u64,
    pub maximum_pages: u32,
    pub maximum_text_chars: u64,
    pub maximum_output_bytes: u64,
    pub timeout_seconds: u64,
}
impl DocumentTextBinding {
    pub fn validate(&self) -> Result<()> {
        crate::auth::validate_caller_token("space", &self.space_id)?;
        ensure!(
            self.reader == crate::pdf::PDF_READER_ID,
            "unsupported document-text reader"
        );
        self.input.validate()?;
        self.output.validate()?;
        let l = &self.limits;
        ensure!(
            l.maximum_input_bytes > 0
                && l.maximum_input_bytes <= 256 * 1024 * 1024
                && (1..=5_000).contains(&l.maximum_pages)
                && (1..=20_000_000).contains(&l.maximum_text_chars)
                && l.maximum_output_bytes > 0
                && l.maximum_output_bytes <= 256 * 1024 * 1024
                && (1..=600).contains(&l.timeout_seconds),
            "document-text limits are outside their supported ranges"
        );
        Ok(())
    }
    /// BLAKE3 of the binding's canonical encoding, stamped on every output.
    pub fn digest(&self) -> Result<String> {
        Ok(blake3::hash(&serde_json::to_vec(self)?)
            .to_hex()
            .to_string())
    }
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
        crate::auth::validate_caller_token("space", &self.space_id)?;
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
        if self.bindings.is_empty() && self.document_text.is_empty() {
            return Err(ConfigError::invalid(
                "at least one extraction binding is required",
            ));
        }
        for (id, binding) in &self.document_text {
            sact_runtime::validate_identifier("binding", id, 128)?;
            if self.bindings.contains_key(id) {
                return Err(ConfigError::invalid("binding ids must be unique"));
            }
            binding
                .validate()
                .map_err(|e| ConfigError::invalid(e.to_string()))?;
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
            .chain(
                self.document_text
                    .values()
                    .flat_map(|b| [&b.input, &b.output]),
            )
            .map(|scope| ConnectionRequirement::new(&scope.connection_id, ResourceKind::Minio))
            .collect()
    }
}
