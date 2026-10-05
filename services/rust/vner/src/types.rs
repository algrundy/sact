use crate::config::NerLimits;
use anyhow::{Result, ensure};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// Input from a text extraction/segmentation step. Offsets in mentions are UTF-8 byte
/// offsets into each segment's `text`, never original PDF or HTML byte positions.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExtractionInput {
    pub artifact_id: String,
    pub document_id: String,
    pub source_id: Option<String>,
    pub observed_at: DateTime<Utc>,
    pub segments: Vec<TextSegment>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TextSegment {
    pub segment_id: String,
    pub text: String,
    pub evidence_ref: String,
    #[serde(default)]
    pub properties_json: serde_json::Value,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExtractedRows {
    pub mentions: Vec<Mention>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Mention {
    pub mention_id: String,
    pub artifact_id: String,
    pub document_id: String,
    pub segment_id: String,
    pub surface_text: String,
    pub normalized_text: String,
    pub entity_type: String,
    pub candidate_entity_id: Option<String>,
    pub extractor: String,
    pub source: MentionSource,
    /// Token classification score, not confidence in identity or claim truth.
    pub confidence: f32,
    pub start_byte: u64,
    pub end_byte: u64,
    pub evidence_ref: String,
    pub observed_at: DateTime<Utc>,
    pub properties_json: serde_json::Value,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MentionSource {
    OnnxNer,
}
#[derive(Debug, Clone)]
pub struct NerMention {
    pub surface_text: String,
    pub normalized_text: String,
    pub entity_type: String,
    pub confidence: f32,
    pub start_byte: u64,
    pub end_byte: u64,
}
impl NerMention {
    pub fn into_mention(
        self,
        input: &ExtractionInput,
        segment: &TextSegment,
        model_revision: &str,
    ) -> Mention {
        let mention_id = deterministic_id(&[
            "mention",
            &input.artifact_id,
            &input.document_id,
            &segment.segment_id,
            model_revision,
            &self.entity_type,
            &self.normalized_text,
            &self.start_byte.to_string(),
            &self.end_byte.to_string(),
        ]);
        Mention {
            mention_id,
            artifact_id: input.artifact_id.clone(),
            document_id: input.document_id.clone(),
            segment_id: segment.segment_id.clone(),
            surface_text: self.surface_text,
            normalized_text: self.normalized_text,
            entity_type: self.entity_type,
            candidate_entity_id: None,
            extractor: format!("onnx_ner:{model_revision}"),
            source: MentionSource::OnnxNer,
            confidence: self.confidence,
            start_byte: self.start_byte,
            end_byte: self.end_byte,
            evidence_ref: segment.evidence_ref.clone(),
            observed_at: input.observed_at,
            properties_json: segment.properties_json.clone(),
        }
    }
}
#[async_trait::async_trait]
pub trait NerBackend: Send + Sync {
    async fn extract_mentions(&self, segment: &TextSegment) -> Result<Vec<NerMention>>;
}
impl ExtractionInput {
    pub fn validate(&self, limits: &NerLimits) -> Result<()> {
        for (name, value) in [
            ("artifact_id", &self.artifact_id),
            ("document_id", &self.document_id),
        ] {
            ensure!(!value.is_empty() && value.len() <= 256, "invalid {name}");
        }
        ensure!(
            !self.segments.is_empty() && self.segments.len() <= limits.maximum_segments,
            "segment count out of range"
        );
        let mut ids = BTreeSet::new();
        for segment in &self.segments {
            ensure!(
                !segment.segment_id.is_empty()
                    && segment.segment_id.len() <= 256
                    && ids.insert(&segment.segment_id),
                "invalid or duplicate segment_id"
            );
            ensure!(
                !segment.evidence_ref.is_empty() && segment.evidence_ref.len() <= 1024,
                "invalid evidence_ref"
            );
            ensure!(
                segment.text.len() <= limits.maximum_segment_bytes,
                "segment byte limit exceeded"
            );
            ensure!(
                segment.properties_json.is_object() || segment.properties_json.is_null(),
                "segment properties must be an object"
            );
        }
        Ok(())
    }
}
pub fn normalize_surface(s: &str) -> String {
    s.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}
pub fn deterministic_id(parts: &[&str]) -> String {
    let mut hasher = blake3::Hasher::new();
    for part in parts {
        hasher.update(&(part.len() as u64).to_le_bytes());
        hasher.update(part.as_bytes());
    }
    format!("ner:{}", hasher.finalize().to_hex())
}
