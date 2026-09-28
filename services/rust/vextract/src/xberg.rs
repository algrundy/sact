//! Bounded, offline Xberg reader. No URLs, models, OCR or implicit disk cache.
use crate::{
    config::ExtractionLimits,
    model::{Element, ParsedDocument, SourceLocation},
    ports::DocumentReader,
    recipe::Recipe,
};
use async_trait::async_trait;
use sact_runtime::ServiceError;

pub const READER_ID: &str = "xberg-v1";
pub const READER_VERSION: &str = "xberg-1.2.7-vextract-1";
pub struct XbergReader;
pub fn supported_mime(mime: &str) -> bool {
    matches!(
        mime,
        "text/plain"
            | "text/markdown"
            | "text/csv"
            | "text/tab-separated-values"
            | "text/html"
            | "application/xhtml+xml"
    )
}
pub fn input_error(code: &'static str, message: &'static str) -> ServiceError {
    ServiceError::new(422, code, false, message)
}

#[async_trait]
impl DocumentReader for XbergReader {
    fn version(&self) -> &str {
        READER_VERSION
    }
    fn supports(&self, recipe: &Recipe) -> bool {
        recipe.reader == READER_ID
    }
    async fn check(&self) -> Result<(), ServiceError> {
        Ok(())
    }
    async fn read(
        &self,
        bytes: &[u8],
        mime: &str,
        limits: &ExtractionLimits,
    ) -> Result<ParsedDocument, ServiceError> {
        if !supported_mime(mime) {
            return Err(ServiceError::new(
                415,
                "unsupported_media_type",
                false,
                "this build supports UTF-8 text, Markdown, CSV/TSV and HTML",
            ));
        }
        if bytes.is_empty() || bytes.len() as u64 > limits.maximum_input_bytes {
            return Err(input_error(
                "input_limit_exceeded",
                "input exceeds the configured byte limit",
            ));
        }
        std::str::from_utf8(bytes)
            .map_err(|_| input_error("invalid_encoding", "this reader requires UTF-8 input"))?;
        let max_content = usize::try_from(limits.maximum_output_bytes).unwrap_or(usize::MAX);
        let config = xberg::ExtractionConfig {
            use_cache: false,
            enable_quality_processing: false,
            disable_ocr: true,
            extraction_timeout_secs: Some(30),
            max_concurrent_extractions: Some(1),
            security_limits: Some(xberg::SecurityLimits {
                max_content_size: max_content,
                max_entity_length: max_content.min(1_048_576),
                max_table_cells: limits.maximum_elements.saturating_sub(1),
                max_nesting_depth: 64,
                max_xml_depth: 64,
                max_pages: Some(100),
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut result = xberg::extract(
            xberg::ExtractInput::from_bytes(bytes.to_vec(), mime, None),
            &config,
        )
        .await
        .map_err(|_| {
            input_error(
                "document_parse_failed",
                "Xberg could not parse the document within the configured limits",
            )
        })?;
        if !result.errors.is_empty() || result.results.len() != 1 {
            return Err(input_error(
                "document_parse_failed",
                "Xberg did not return one complete document",
            ));
        }
        let result = result.results.remove(0);
        if result.content.len() > max_content {
            return Err(input_error(
                "content_limit_exceeded",
                "normalized text exceeds the configured limit",
            ));
        }
        let mut elements = vec![Element {
            id: "text".into(),
            text: result.content.clone(),
            location: SourceLocation::ExtractedTextSpan {
                start_byte: 0,
                end_byte: result.content.len() as u64,
            },
        }];
        for (table_index, table) in result.tables.iter().enumerate() {
            for (row_index, row) in table.cells.iter().enumerate() {
                for (column_index, text) in row.iter().enumerate() {
                    if elements.len() >= limits.maximum_elements {
                        return Err(input_error(
                            "element_limit_exceeded",
                            "document has too many source elements",
                        ));
                    }
                    elements.push(Element {
                        id: format!("t{table_index}r{row_index}c{column_index}"),
                        text: text.clone(),
                        location: SourceLocation::ExtractedTableCell {
                            table_index,
                            row_index,
                            column_index,
                        },
                    });
                }
            }
        }
        // Persist these exact normalized views in the manifest. Their offsets
        // are not offsets into the original HTML/Markdown or invented PDF boxes.
        let structure = serde_json::json!({"content": result.content, "tables": result.tables,
            "processing_warnings": result.processing_warnings, "source_mime_type": mime});
        if serde_json::to_vec(&structure)
            .map_err(|_| ServiceError::internal())?
            .len()
            > max_content
        {
            return Err(input_error(
                "content_limit_exceeded",
                "normalized document exceeds the configured byte limit",
            ));
        }
        Ok(ParsedDocument {
            elements,
            structure,
        })
    }
}
