//! ONNX token-classification NER backend.
//!
//! Runtime ownership stays here:
//! - `tokenizers` loads `tokenizer.json`
//! - `serde_json` loads `config.json` / `id2label`
//! - `ort` loads and runs `model.onnx`
//!
//! The service engine only sees `NerBackend -> Vec<NerMention>`.

use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, Mutex},
};

use anyhow::{Context, Result, bail};
use serde::Deserialize;
use tokenizers::{EncodeInput, Tokenizer};

use crate::types::{NerBackend, NerMention, TextSegment, normalize_surface};

#[derive(Debug, Clone)]
pub struct OnnxNerConfig {
    pub model_dir: PathBuf,
    pub max_length: usize,
    pub score_threshold: f32,
}

pub struct OnnxNerBackend {
    config: OnnxNerConfig,
    tokenizer: Tokenizer,
    labels: LabelSet,
    has_token_type_ids: bool,
    // One bounded CPU session. A pool may be added when measured throughput warrants it.
    session: Arc<Mutex<ort::session::Session>>,
}

#[derive(Debug, Clone)]
struct LabelSet {
    id_to_label: HashMap<usize, String>,
}

#[derive(Debug, Deserialize)]
struct ModelConfig {
    #[serde(default)]
    id2label: HashMap<String, String>,
}

#[derive(Debug, Clone)]
struct TokenizedInput {
    input_ids: Vec<i64>,
    attention_mask: Vec<i64>,
    token_type_ids: Vec<i64>,
    tokens: Vec<String>,
    offsets: Vec<(usize, usize)>,
}

#[derive(Debug, Clone)]
struct TokenPrediction {
    token_index: usize,
    label: String,
    score: f32,
}

#[derive(Debug, Clone)]
struct MentionSpan {
    entity_type: String,
    start_char: usize,
    end_char: usize,
    score: f32,
}

fn prepare_tokenizer(mut tokenizer: Tokenizer) -> Result<Tokenizer> {
    // Model bundles often set truncation in tokenizer.json. Disable it so
    // the explicit limit rejects overlong segments instead of dropping text.
    tokenizer
        .with_truncation(None)
        .map_err(|err| anyhow::anyhow!("disable tokenizer truncation: {err}"))?;
    tokenizer.with_padding(None);
    Ok(tokenizer)
}

impl OnnxNerBackend {
    pub fn new(config: OnnxNerConfig) -> Result<Self> {
        if config.max_length == 0 {
            bail!("max_length must be greater than zero");
        }

        let tokenizer_path = config.model_dir.join("tokenizer.json");
        let config_path = config.model_dir.join("config.json");
        let model_path = config.model_dir.join("model.onnx");

        let tokenizer = Tokenizer::from_file(&tokenizer_path)
            .map_err(|err| anyhow::anyhow!("load tokenizer {}: {err}", tokenizer_path.display()))?;
        let tokenizer = prepare_tokenizer(tokenizer)?;

        let labels = LabelSet::from_config_file(&config_path)?;

        let session = ort::session::Session::builder()
            .context("create ORT session builder")?
            .commit_from_file(&model_path)
            .with_context(|| format!("load ONNX model: {}", model_path.display()))?;

        let names: Vec<_> = session.inputs().iter().map(|input| input.name()).collect();
        if !names.contains(&"input_ids")
            || !names.contains(&"attention_mask")
            || names
                .iter()
                .any(|name| !matches!(*name, "input_ids" | "attention_mask" | "token_type_ids"))
        {
            bail!("model inputs must be input_ids, attention_mask, and optionally token_type_ids");
        }
        let has_token_type_ids = names.contains(&"token_type_ids");
        tracing::info!(
            labels = labels.id_to_label.len(),
            has_token_type_ids,
            "ONNX NER model loaded"
        );

        Ok(Self {
            config,
            tokenizer,
            labels,
            has_token_type_ids,
            session: Arc::new(Mutex::new(session)),
        })
    }

    fn tokenize(&self, text: &str) -> Result<TokenizedInput> {
        let encoding = self
            .tokenizer
            .encode(EncodeInput::Single(text.into()), true)
            .map_err(|err| anyhow::anyhow!("tokenize text: {err}"))?;

        let input_ids: Vec<i64> = encoding.get_ids().iter().map(|v| *v as i64).collect();
        let attention_mask: Vec<i64> = encoding
            .get_attention_mask()
            .iter()
            .map(|v| *v as i64)
            .collect();
        let token_type_ids: Vec<i64> = encoding.get_type_ids().iter().map(|v| *v as i64).collect();
        let tokens: Vec<String> = encoding
            .get_tokens()
            .iter()
            .map(|s| s.to_string())
            .collect();
        let offsets: Vec<(usize, usize)> = encoding.get_offsets().to_vec();

        if input_ids.len() > self.config.max_length {
            bail!("segment exceeds model token limit; split it before NER");
        }

        Ok(TokenizedInput {
            input_ids,
            attention_mask,
            token_type_ids,
            tokens,
            offsets,
        })
    }

    async fn predict(&self, tokenized: &TokenizedInput) -> Result<Vec<TokenPrediction>> {
        let seq_len = tokenized.input_ids.len();
        if seq_len == 0 {
            return Ok(Vec::new());
        }

        let session = self.session.clone();
        let labels = self.labels.clone();
        let has_token_type_ids = self.has_token_type_ids;
        let input_ids = tokenized.input_ids.clone();
        let attention_mask = tokenized.attention_mask.clone();
        let token_type_ids = tokenized.token_type_ids.clone();
        tokio::task::spawn_blocking(move || {
            let shape = [1usize, input_ids.len()];
            let input_ids = ort::value::TensorRef::from_array_view((shape, input_ids.as_slice()))?;
            let attention_mask =
                ort::value::TensorRef::from_array_view((shape, attention_mask.as_slice()))?;
            let token_type_ids =
                ort::value::TensorRef::from_array_view((shape, token_type_ids.as_slice()))?;
            let mut session = session
                .lock()
                .map_err(|_| anyhow::anyhow!("ONNX session lock poisoned"))?;
            let outputs = if has_token_type_ids {
                session.run(ort::inputs![
                    "input_ids" => input_ids,
                    "attention_mask" => attention_mask,
                    "token_type_ids" => token_type_ids,
                ])
            } else {
                session.run(ort::inputs![
                    "input_ids" => input_ids,
                    "attention_mask" => attention_mask,
                ])
            }
            .context("run ONNX NER inference")?;

            let logits = outputs[0]
                .try_extract_array::<f32>()
                .context("extract logits output tensor")?;

            let shape = logits.shape();
            if shape.len() != 3 {
                bail!("expected logits shape [batch, seq, labels], got {shape:?}");
            }

            let seq = shape[1];
            let label_count = shape[2];
            let usable_seq = seq.min(seq_len);

            let mut predictions = Vec::with_capacity(usable_seq);

            for token_index in 0..usable_seq {
                let mut best_label_id = 0usize;
                let mut best_logit = f32::NEG_INFINITY;
                let mut logits_for_token = Vec::with_capacity(label_count);

                for label_id in 0..label_count {
                    let value = logits[[0, token_index, label_id]];
                    logits_for_token.push(value);

                    if value > best_logit {
                        best_logit = value;
                        best_label_id = label_id;
                    }
                }

                let score = softmax_score(best_label_id, &logits_for_token);
                let label = labels.label(best_label_id).to_string();

                predictions.push(TokenPrediction {
                    token_index,
                    label,
                    score,
                });
            }

            Ok(predictions)
        })
        .await
        .context("join ONNX inference task")?
    }
}

#[async_trait::async_trait]
impl NerBackend for OnnxNerBackend {
    async fn extract_mentions(&self, segment: &TextSegment) -> Result<Vec<NerMention>> {
        let tokenized = self.tokenize(&segment.text)?;
        let predictions = self.predict(&tokenized).await?;
        let spans = build_bio_spans(
            &segment.text,
            &tokenized.tokens,
            &tokenized.offsets,
            &predictions,
            self.config.score_threshold,
        );

        Ok(spans
            .into_iter()
            .filter_map(|span| span.into_mention(&segment.text))
            .collect())
    }
}

impl LabelSet {
    fn from_config_file(path: &PathBuf) -> Result<Self> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("read model config: {}", path.display()))?;
        let parsed: ModelConfig = serde_json::from_str(&raw)
            .with_context(|| format!("parse model config: {}", path.display()))?;

        if parsed.id2label.is_empty() {
            bail!("model config has no id2label map: {}", path.display());
        }

        let mut id_to_label = HashMap::new();
        for (raw_id, label) in parsed.id2label {
            let id: usize = raw_id
                .parse()
                .with_context(|| format!("parse id2label key `{raw_id}`"))?;
            id_to_label.insert(id, label);
        }

        Ok(Self { id_to_label })
    }

    fn label(&self, id: usize) -> &str {
        self.id_to_label.get(&id).map(|s| s.as_str()).unwrap_or("O")
    }
}

impl MentionSpan {
    fn into_mention(self, text: &str) -> Option<NerMention> {
        let surface = text.get(self.start_char..self.end_char)?.trim();
        if surface.is_empty() {
            return None;
        }

        Some(NerMention {
            surface_text: surface.to_string(),
            normalized_text: normalize_surface(surface),
            entity_type: self.entity_type,
            confidence: self.score,
            start_byte: self.start_char as u64,
            end_byte: self.end_char as u64,
        })
    }
}

fn build_bio_spans(
    text: &str,
    tokens: &[String],
    offsets: &[(usize, usize)],
    predictions: &[TokenPrediction],
    threshold: f32,
) -> Vec<MentionSpan> {
    let mut spans = Vec::new();
    let mut current: Option<OpenSpan> = None;

    for pred in predictions {
        let idx = pred.token_index;
        if idx >= offsets.len() || idx >= tokens.len() {
            continue;
        }

        let (start, end) = offsets[idx];

        // Special tokens usually have zero-width offsets. They cannot form mentions.
        if start == end || start >= text.len() || end > text.len() {
            close_span(&mut spans, current.take(), threshold);
            continue;
        }

        let Some((prefix, entity_type)) = parse_bio_label(&pred.label) else {
            close_span(&mut spans, current.take(), threshold);
            continue;
        };

        match prefix {
            "B" => {
                close_span(&mut spans, current.take(), threshold);
                current = Some(OpenSpan {
                    entity_type: entity_type.to_string(),
                    start_char: start,
                    end_char: end,
                    score_sum: pred.score,
                    token_count: 1,
                });
            }
            "I" => {
                match &mut current {
                    Some(open) if open.entity_type == entity_type => {
                        open.end_char = end;
                        open.score_sum += pred.score;
                        open.token_count += 1;
                    }
                    _ => {
                        // Malformed BIO sequence. Treat I-X without a matching open span as B-X.
                        close_span(&mut spans, current.take(), threshold);
                        current = Some(OpenSpan {
                            entity_type: entity_type.to_string(),
                            start_char: start,
                            end_char: end,
                            score_sum: pred.score,
                            token_count: 1,
                        });
                    }
                }
            }
            _ => {
                close_span(&mut spans, current.take(), threshold);
            }
        }
    }

    close_span(&mut spans, current.take(), threshold);
    spans
}

#[derive(Debug)]
struct OpenSpan {
    entity_type: String,
    start_char: usize,
    end_char: usize,
    score_sum: f32,
    token_count: usize,
}

fn close_span(spans: &mut Vec<MentionSpan>, open: Option<OpenSpan>, threshold: f32) {
    let Some(open) = open else {
        return;
    };

    let score = open.score_sum / open.token_count.max(1) as f32;
    if score < threshold {
        return;
    }

    spans.push(MentionSpan {
        entity_type: normalize_entity_type(&open.entity_type),
        start_char: open.start_char,
        end_char: open.end_char,
        score,
    });
}

fn parse_bio_label(label: &str) -> Option<(&str, &str)> {
    if label == "O" || label.is_empty() {
        return None;
    }

    let (prefix, entity_type) = label.split_once('-')?;
    if entity_type.is_empty() {
        return None;
    }

    Some((prefix, entity_type))
}

fn normalize_entity_type(raw: &str) -> String {
    match raw.to_ascii_uppercase().as_str() {
        "PER" | "PERSON" => "person".to_string(),
        "ORG" | "ORGANIZATION" => "organization".to_string(),
        "LOC" | "LOCATION" | "GPE" => "location".to_string(),
        "MISC" => "misc".to_string(),
        other => other.to_ascii_lowercase(),
    }
}

fn softmax_score(label_id: usize, logits: &[f32]) -> f32 {
    if logits.is_empty() || label_id >= logits.len() {
        return 0.0;
    }

    let max = logits
        .iter()
        .copied()
        .fold(f32::NEG_INFINITY, |a, b| a.max(b));
    let denom: f32 = logits.iter().map(|v| (*v - max).exp()).sum();
    if denom == 0.0 {
        return 0.0;
    }

    (logits[label_id] - max).exp() / denom
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bundled_truncation_cannot_hide_overlong_text() {
        use tokenizers::{
            models::wordlevel::WordLevel, pre_tokenizers::whitespace::WhitespaceSplit,
        };
        let model = WordLevel::builder()
            .vocab([("Alice".to_string(), 0)].into_iter().collect())
            .unk_token("[UNK]".to_string())
            .build()
            .unwrap();
        let mut tokenizer = Tokenizer::new(model);
        tokenizer.with_pre_tokenizer(Some(WhitespaceSplit));
        tokenizer
            .with_truncation(Some(tokenizers::utils::truncation::TruncationParams {
                max_length: 2,
                ..Default::default()
            }))
            .unwrap();
        assert_eq!(
            tokenizer.encode("Alice Alice Alice", false).unwrap().len(),
            2
        );
        let tokenizer = prepare_tokenizer(tokenizer).unwrap();
        assert_eq!(
            tokenizer.encode("Alice Alice Alice", false).unwrap().len(),
            3
        );
    }

    #[test]
    fn bio_spans_preserve_utf8_byte_offsets() {
        let text = "José works at C.H. Robinson";
        let tokens = vec![
            "José".into(),
            "works".into(),
            "at".into(),
            "C.H.".into(),
            "Robinson".into(),
        ];
        let offsets = vec![(0, 5), (6, 11), (12, 14), (15, 19), (20, 28)];
        let labels = ["B-PER", "O", "O", "B-ORG", "I-ORG"];
        let predictions: Vec<_> = labels
            .iter()
            .enumerate()
            .map(|(i, label)| TokenPrediction {
                token_index: i,
                label: (*label).into(),
                score: 0.9,
            })
            .collect();
        let mentions: Vec<_> = build_bio_spans(text, &tokens, &offsets, &predictions, 0.7)
            .into_iter()
            .filter_map(|span| span.into_mention(text))
            .collect();
        assert_eq!(mentions.len(), 2);
        assert_eq!(mentions[0].surface_text, "José");
        assert_eq!((mentions[0].start_byte, mentions[0].end_byte), (0, 5));
        assert_eq!(mentions[1].surface_text, "C.H. Robinson");
    }
}
