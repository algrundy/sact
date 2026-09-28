use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use valle_core::objects::ContentDigest;

/// Deployment-pinned data, never executable source supplied with a request.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Recipe {
    pub schema_version: u32,
    pub id: String,
    pub revision: u32,
    pub reader: String,
    pub strategy: Strategy,
    pub fields: BTreeMap<String, FieldSpec>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Strategy {
    Rules {
        selectors: BTreeMap<String, Selector>,
    },
    Model {
        profile_id: String,
    },
    Extension {
        extension_id: String,
        revision: u32,
    },
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Selector {
    JsonPointer { pointer: String },
    Column { name: String },
    TextPattern { pattern: String },
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FieldSpec {
    pub value_type: ValueType,
    pub required: bool,
}
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ValueType {
    String,
    Boolean,
    IntegerString,
    DecimalString,
}

impl Recipe {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.schema_version == 1 && self.revision > 0,
            "unsupported recipe version"
        );
        for (name, value) in [("recipe", &self.id), ("reader", &self.reader)] {
            sact_runtime::validate_identifier(name, value, 128)?;
        }
        ensure!(
            !self.fields.is_empty() && self.fields.len() <= 256,
            "recipe requires 1..=256 fields"
        );
        for field in self.fields.keys() {
            sact_runtime::validate_identifier("field", field, 128)?;
        }
        match &self.strategy {
            Strategy::Rules { selectors } => {
                ensure!(
                    selectors.keys().eq(self.fields.keys()),
                    "selectors must match declared fields exactly"
                );
                for selector in selectors.values() {
                    match selector {
                        Selector::JsonPointer { pointer } => {
                            ensure!(
                                pointer.is_empty() || pointer.starts_with('/'),
                                "JSON pointer must be empty or start with /"
                            );
                            ensure!(pointer.len() <= 4096, "JSON pointer too long");
                            let mut chars = pointer.chars();
                            while let Some(c) = chars.next() {
                                if c == '~' {
                                    ensure!(
                                        matches!(chars.next(), Some('0' | '1')),
                                        "invalid JSON pointer escape"
                                    );
                                }
                            }
                        }
                        Selector::Column { name } => ensure!(
                            !name.trim().is_empty() && name.len() <= 512,
                            "invalid column name"
                        ),
                        Selector::TextPattern { pattern } => ensure!(
                            !pattern.is_empty() && pattern.len() <= 4096,
                            "invalid text pattern"
                        ),
                    }
                }
            }
            Strategy::Model { profile_id } => {
                sact_runtime::validate_identifier("model profile", profile_id, 128)?
            }
            Strategy::Extension {
                extension_id,
                revision,
            } => {
                sact_runtime::validate_identifier("extension", extension_id, 128)?;
                ensure!(*revision > 0, "extension revision must be positive");
            }
        }
        Ok(())
    }
    pub fn digest(&self) -> Result<ContentDigest> {
        self.validate()?;
        // Ordered maps + typed fields form a canonical v1 recipe encoding.
        ContentDigest::blake3(
            blake3::hash(&serde_json::to_vec(self)?)
                .to_hex()
                .to_string(),
        )
    }
}
impl ValueType {
    pub fn accepts(self, value: &serde_json::Value) -> bool {
        match self {
            Self::String => value.is_string(),
            Self::Boolean => value.is_boolean(),
            Self::IntegerString => value.as_str().is_some_and(|s| numeric_string(s, false)),
            Self::DecimalString => value.as_str().is_some_and(|s| numeric_string(s, true)),
        }
    }
}
fn numeric_string(value: &str, decimal: bool) -> bool {
    let value = value.strip_prefix('-').unwrap_or(value);
    let parts: Vec<_> = value.split('.').collect();
    (parts.len() == 1 || (decimal && parts.len() == 2))
        && parts
            .iter()
            .all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
}
