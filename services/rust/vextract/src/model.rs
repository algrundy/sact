//! Evidence locations survive normalization; missing locations are not invented.
use crate::config::ExtractionBinding;
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use valle_core::objects::{ContentDigest, ObjectRef};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Element {
    pub id: String,
    pub text: String,
    pub location: SourceLocation,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SourceLocation {
    /// UTF-8 offsets in manifest.document_structure.content, not original file bytes.
    ExtractedTextSpan {
        start_byte: u64,
        end_byte: u64,
    },
    /// Zero-based indexes in manifest.document_structure.tables[*].cells.
    ExtractedTableCell {
        table_index: usize,
        row_index: usize,
        column_index: usize,
    },
    JsonPointer {
        pointer: String,
    },
    TableCell {
        sheet: Option<String>,
        row: u64,
        column: String,
    },
    PageRegion {
        page: u32,
        x: f64,
        y: f64,
        width: f64,
        height: f64,
    },
    TextSpan {
        start_byte: u64,
        end_byte: u64,
    },
}
#[derive(Debug, Clone)]
pub struct ParsedDocument {
    pub elements: Vec<Element>,
    /// Adapter-produced structure (table topology, reading order, etc.).
    pub structure: Value,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExtractedField {
    pub value: Value,
    pub evidence: Vec<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExtractedRecord {
    pub fields: BTreeMap<String, ExtractedField>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExtractionOutput {
    pub records: Vec<ExtractedRecord>,
    pub rejected_records: u64,
    /// Short stable codes; adapters must not place source text/secrets here.
    pub diagnostic_codes: Vec<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExtractionManifest {
    pub schema_version: u32,
    pub source: ObjectRef,
    pub recipe_id: String,
    pub recipe_revision: u32,
    pub recipe_digest: ContentDigest,
    pub reader_version: String,
    pub extractor_version: String,
    pub evidence: Vec<Element>,
    #[serde(default)]
    pub document_structure: Value,
    pub output: ExtractionOutput,
}
impl ParsedDocument {
    pub fn validate(&self, binding: &ExtractionBinding) -> Result<()> {
        ensure!(
            self.elements.len() <= binding.limits.maximum_elements,
            "too many source elements"
        );
        let mut ids = BTreeSet::new();
        for element in &self.elements {
            ensure!(
                !element.id.is_empty() && ids.insert(&element.id),
                "source element IDs must be nonempty and unique"
            );
            match &element.location {
                SourceLocation::ExtractedTextSpan {
                    start_byte,
                    end_byte,
                } => {
                    let text = self.structure["content"]
                        .as_str()
                        .ok_or_else(|| anyhow::anyhow!("missing normalized content"))?;
                    let start = usize::try_from(*start_byte)?;
                    let end = usize::try_from(*end_byte)?;
                    ensure!(
                        text.get(start..end) == Some(element.text.as_str()),
                        "invalid normalized text location"
                    );
                }
                SourceLocation::ExtractedTableCell {
                    table_index,
                    row_index,
                    column_index,
                } => {
                    ensure!(
                        self.structure["tables"]
                            .get(*table_index)
                            .and_then(|t| t["cells"].get(*row_index))
                            .and_then(|r| r.get(*column_index))
                            .and_then(Value::as_str)
                            == Some(element.text.as_str()),
                        "invalid normalized table location"
                    );
                }
                SourceLocation::JsonPointer { pointer } => ensure!(
                    pointer.is_empty() || pointer.starts_with('/'),
                    "invalid source pointer"
                ),
                SourceLocation::TableCell { row, column, .. } => {
                    ensure!(*row > 0 && !column.is_empty(), "invalid cell location")
                }
                SourceLocation::PageRegion {
                    page,
                    x,
                    y,
                    width,
                    height,
                } => ensure!(
                    *page > 0
                        && [x, y, width, height]
                            .iter()
                            .all(|v| v.is_finite() && **v >= 0.0),
                    "invalid page region"
                ),
                SourceLocation::TextSpan {
                    start_byte,
                    end_byte,
                } => ensure!(end_byte >= start_byte, "invalid text span"),
            }
        }
        Ok(())
    }
}
impl ExtractionOutput {
    pub fn validate(&self, document: &ParsedDocument, binding: &ExtractionBinding) -> Result<()> {
        ensure!(
            self.records.len() <= binding.limits.maximum_records,
            "too many extracted records"
        );
        let ids: BTreeSet<_> = document.elements.iter().map(|e| e.id.as_str()).collect();
        for record in &self.records {
            ensure!(
                record
                    .fields
                    .keys()
                    .all(|f| binding.recipe.fields.contains_key(f)),
                "undeclared output field"
            );
            for (name, spec) in &binding.recipe.fields {
                match record.fields.get(name) {
                    None => ensure!(!spec.required, "missing required field"),
                    Some(field) => {
                        ensure!(
                            spec.value_type.accepts(&field.value),
                            "field has wrong type"
                        );
                        ensure!(
                            !field.evidence.is_empty()
                                && field.evidence.iter().all(|id| ids.contains(id.as_str())),
                            "field evidence must refer to existing source elements"
                        );
                    }
                }
            }
        }
        ensure!(
            self.diagnostic_codes.len() <= 1000
                && self.diagnostic_codes.iter().all(|s| !s.is_empty()
                    && s.len() <= 128
                    && s.bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))),
            "invalid diagnostic code"
        );
        Ok(())
    }
}
