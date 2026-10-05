use anyhow::Result;
use chrono::Utc;
use std::sync::Arc;
use vner::{
    config::NerLimits,
    engine::ExtractionEngine,
    types::{ExtractionInput, NerBackend, NerMention, TextSegment},
};

struct FakeNer;
#[async_trait::async_trait]
impl NerBackend for FakeNer {
    async fn extract_mentions(&self, _segment: &TextSegment) -> Result<Vec<NerMention>> {
        Ok(vec![NerMention {
            surface_text: "Alice".into(),
            normalized_text: "alice".into(),
            entity_type: "person".into(),
            confidence: 0.91,
            start_byte: 0,
            end_byte: 5,
        }])
    }
}
fn limits() -> NerLimits {
    NerLimits {
        maximum_input_bytes: 1024,
        maximum_output_bytes: 4096,
        maximum_segments: 2,
        maximum_segment_bytes: 128,
        maximum_mentions: 2,
    }
}
fn input() -> ExtractionInput {
    ExtractionInput {
        artifact_id: "artifact:a".into(),
        document_id: "document:a".into(),
        source_id: None,
        observed_at: Utc::now(),
        segments: vec![TextSegment {
            segment_id: "paragraph:1".into(),
            text: "Alice works here".into(),
            evidence_ref: "page:1".into(),
            properties_json: serde_json::json!({"page":1}),
        }],
    }
}
#[tokio::test]
async fn mentions_are_source_backed_and_model_revision_changes_identity() {
    let a = ExtractionEngine::new(Arc::new(FakeNer), "model:v1".into(), limits())
        .extract(input())
        .await
        .unwrap();
    let b = ExtractionEngine::new(Arc::new(FakeNer), "model:v2".into(), limits())
        .extract(input())
        .await
        .unwrap();
    assert_eq!(a.mentions.len(), 1);
    assert_eq!(a.mentions[0].evidence_ref, "page:1");
    assert_eq!(a.mentions[0].surface_text, "Alice");
    assert_eq!(a.mentions[0].start_byte, 0);
    assert_ne!(a.mentions[0].mention_id, b.mentions[0].mention_id);
}
#[tokio::test]
async fn repeated_segment_ids_are_rejected() {
    let mut source = input();
    source.segments.push(source.segments[0].clone());
    assert!(
        ExtractionEngine::new(Arc::new(FakeNer), "model:v1".into(), limits())
            .extract(source)
            .await
            .is_err()
    );
}
#[tokio::test]
async fn output_limit_is_enforced() {
    let mut small = limits();
    small.maximum_mentions = 0;
    assert!(
        ExtractionEngine::new(Arc::new(FakeNer), "model:v1".into(), small)
            .extract(input())
            .await
            .is_err()
    );
}
