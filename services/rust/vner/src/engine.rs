use crate::{
    config::NerLimits,
    types::{ExtractedRows, ExtractionInput, NerBackend},
};
use anyhow::{Result, ensure};
use std::sync::Arc;

pub struct ExtractionEngine {
    backend: Arc<dyn NerBackend>,
    model_revision: String,
    limits: NerLimits,
}
impl ExtractionEngine {
    pub fn new(backend: Arc<dyn NerBackend>, model_revision: String, limits: NerLimits) -> Self {
        Self {
            backend,
            model_revision,
            limits,
        }
    }
    pub async fn extract(&self, input: ExtractionInput) -> Result<ExtractedRows> {
        input.validate(&self.limits)?;
        let mut mentions = Vec::new();
        for segment in &input.segments {
            let found = self.backend.extract_mentions(segment).await?;
            ensure!(
                found.len() <= self.limits.maximum_mentions.saturating_sub(mentions.len()),
                "mention limit exceeded"
            );
            for mention in found {
                let start = usize::try_from(mention.start_byte)?;
                let end = usize::try_from(mention.end_byte)?;
                ensure!(
                    start < end
                        && segment.text.get(start..end) == Some(mention.surface_text.as_str()),
                    "model returned invalid mention span"
                );
                ensure!(
                    mention.confidence.is_finite() && (0.0..=1.0).contains(&mention.confidence),
                    "model returned invalid confidence"
                );
                mentions.push(mention.into_mention(&input, segment, &self.model_revision));
            }
        }
        Ok(ExtractedRows { mentions })
    }
}
