//! Bounded PDF text-layer extraction into `document-text-v1`.
//!
//! Poppler's `pdftotext` runs as a child process with a cleared environment,
//! stdin-only input, a capped stdout, a wall-clock limit and kill-on-drop. A
//! parser crash or hang therefore ends one request, never the service. This
//! reader does no OCR: a page without a text layer fails the whole document
//! with `ocr_required` and the page numbers, rather than producing a map with
//! silent holes.
use crate::config::{DocumentTextBinding, DocumentTextLimits};
use sact_runtime::ServiceError;
use serde::{Deserialize, Serialize};
use std::{path::PathBuf, process::Stdio, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use unicode_normalization::UnicodeNormalization;
use valle_core::objects::ObjectRef;

pub const PDF_READER_ID: &str = "poppler-pdftotext-layout-v1";
pub const DOCUMENT_TEXT_SCHEMA_VERSION: u32 = 1;
const READER_REVISION: &str = "vextract-pdf-1";
/// Poppler separates pages with a form feed and also ends the last page with one.
const PAGE_BREAK: char = '\u{000C}';
const MAX_DIAGNOSTIC_PAGES: usize = 50;

/// Poppler tools located once at startup. Absolute paths: the children run
/// with an empty environment, so nothing is resolved through `PATH` later.
#[derive(Debug, Clone)]
pub struct PdfTextReader {
    pdftotext: PathBuf,
    pdfinfo: PathBuf,
    version: String,
}

/// The `document-text-v1` contract Vprose reads. Offsets count Unicode code
/// points in `canonical_text`; the page map partitions that text exactly.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DocumentText {
    pub schema_version: u32,
    pub artifact_id: String,
    pub document_id: String,
    pub canonical_text: String,
    pub pages: Vec<DocumentPage>,
    pub source: DocumentSource,
    pub extraction: DocumentTextExtraction,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DocumentPage {
    pub page: u32,
    pub start: u64,
    pub end: u64,
    pub evidence_ref: String,
}

/// The immutable original this text was derived from. `object` is the exact
/// reference Vextract read and verified; `sha256` is the same bytes' SHA-256,
/// which is how source viewers outside Valle (Vux) address an original.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DocumentSource {
    pub object: ObjectRef,
    pub sha256: String,
    pub media_type: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DocumentTextExtraction {
    pub reader: String,
    pub reader_version: String,
    pub binding_digest: String,
    pub normalization: String,
    pub offset_unit: String,
    pub page_count: u32,
    pub ocr: bool,
}

#[async_trait::async_trait]
impl crate::ports::PageTextReader for PdfTextReader {
    fn version(&self) -> &str {
        PdfTextReader::version(self)
    }
    async fn check(&self) -> Result<(), ServiceError> {
        PdfTextReader::check(self).await
    }
    async fn pages(
        &self,
        bytes: &[u8],
        limits: &DocumentTextLimits,
    ) -> Result<Vec<String>, ServiceError> {
        PdfTextReader::pages(self, bytes, limits).await
    }
}

impl PdfTextReader {
    /// Finds Poppler and records its exact version, which becomes part of
    /// every output's identity: a different Poppler may lay text out
    /// differently, and that must not reuse an earlier commit.
    pub async fn discover() -> anyhow::Result<Self> {
        let pdftotext = locate("pdftotext")?;
        let pdfinfo = locate("pdfinfo")?;
        let output = tokio::process::Command::new(&pdftotext)
            .arg("-v")
            .env_clear()
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .output()
            .await?;
        let banner = String::from_utf8_lossy(&output.stderr).to_string()
            + &String::from_utf8_lossy(&output.stdout);
        let poppler = banner
            .lines()
            .find_map(|line| line.trim().strip_prefix("pdftotext version "))
            .map(str::trim)
            .filter(|v| {
                !v.is_empty()
                    && v.len() <= 32
                    && v.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'.')
            })
            .ok_or_else(|| {
                anyhow::anyhow!("could not determine the installed pdftotext version")
            })?;
        Ok(Self {
            pdftotext,
            pdfinfo,
            version: format!("poppler-{poppler}-{READER_REVISION}"),
        })
    }

    pub fn version(&self) -> &str {
        &self.version
    }

    pub async fn check(&self) -> Result<(), ServiceError> {
        for tool in [&self.pdftotext, &self.pdfinfo] {
            if !tokio::fs::metadata(tool).await.is_ok_and(|m| m.is_file()) {
                return Err(ServiceError::new(
                    503,
                    "parser_unavailable",
                    true,
                    "PDF parser is not installed",
                ));
            }
        }
        Ok(())
    }

    /// Returns the NFC-normalized text of each page, in page order.
    pub async fn pages(
        &self,
        bytes: &[u8],
        limits: &DocumentTextLimits,
    ) -> Result<Vec<String>, ServiceError> {
        if bytes.is_empty() || bytes.len() as u64 > limits.maximum_input_bytes {
            return Err(unprocessable(
                "input_limit_exceeded",
                "PDF exceeds the configured byte limit",
            ));
        }
        if !bytes.starts_with(b"%PDF-") {
            return Err(unprocessable(
                "document_parse_failed",
                "input is not a PDF document",
            ));
        }
        let timeout = Duration::from_secs(limits.timeout_seconds);
        let info = run(&self.pdfinfo, &["-"], bytes, 64 * 1024, timeout).await?;
        let declared = String::from_utf8_lossy(&info)
            .lines()
            .find_map(|line| line.strip_prefix("Pages:"))
            .and_then(|value| value.trim().parse::<u32>().ok())
            .ok_or_else(|| {
                unprocessable("document_parse_failed", "PDF page count could not be read")
            })?;
        if declared == 0 || declared > limits.maximum_pages {
            return Err(unprocessable(
                "page_limit_exceeded",
                "PDF page count is outside the configured limit",
            ));
        }
        // UTF-8 is at most four bytes per code point, plus one break per page.
        let ceiling = limits
            .maximum_text_chars
            .saturating_mul(4)
            .saturating_add(u64::from(declared));
        let raw = run(
            &self.pdftotext,
            &["-layout", "-enc", "UTF-8", "-eol", "unix", "-", "-"],
            bytes,
            ceiling,
            timeout,
        )
        .await?;
        let text = String::from_utf8(raw)
            .map_err(|_| unprocessable("invalid_encoding", "parser emitted invalid UTF-8"))?;
        let mut pages: Vec<&str> = text.split(PAGE_BREAK).collect();
        if pages.last().is_some_and(|last| last.is_empty()) {
            pages.pop();
        }
        if pages.len() != declared as usize {
            return Err(unprocessable(
                "page_map_incomplete",
                "parser page breaks do not match the PDF page count",
            ));
        }
        let blank: Vec<String> = pages
            .iter()
            .enumerate()
            .filter(|(_, page)| page.trim().is_empty())
            .map(|(index, _)| (index + 1).to_string())
            .collect();
        if !blank.is_empty() {
            let shown = blank
                .iter()
                .take(MAX_DIAGNOSTIC_PAGES)
                .cloned()
                .collect::<Vec<_>>()
                .join(",");
            return Err(ServiceError::new(
                422,
                "ocr_required",
                false,
                format!(
                    "{} of {declared} pages have no text layer (pages {shown}{}); OCR is required and is not performed by this reader",
                    blank.len(),
                    if blank.len() > MAX_DIAGNOSTIC_PAGES {
                        ",…"
                    } else {
                        ""
                    }
                ),
            ));
        }
        Ok(pages.into_iter().map(|page| page.nfc().collect()).collect())
    }
}

/// Builds the canonical artifact from normalized page texts. Pure, so the
/// offset arithmetic is testable without Poppler.
pub fn document_text(
    binding: &DocumentTextBinding,
    source: &ObjectRef,
    source_sha256: &str,
    pages: Vec<String>,
    reader_version: &str,
) -> Result<DocumentText, ServiceError> {
    if source_sha256.len() != 64 || !source_sha256.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(ServiceError::internal());
    }
    let mut canonical_text = String::new();
    let mut map = Vec::with_capacity(pages.len());
    let mut cursor = 0_u64;
    for (index, page) in pages.iter().enumerate() {
        let length = page.chars().count() as u64;
        if length == 0 {
            return Err(ServiceError::internal());
        }
        let number = u32::try_from(index + 1).map_err(|_| ServiceError::internal())?;
        map.push(DocumentPage {
            page: number,
            start: cursor,
            end: cursor + length,
            evidence_ref: format!("pdf:sha256:{source_sha256}#page={number}"),
        });
        cursor += length;
        if cursor > binding.limits.maximum_text_chars {
            return Err(unprocessable(
                "content_limit_exceeded",
                "document text exceeds the configured character limit",
            ));
        }
        canonical_text.push_str(page);
    }
    // NFC of each page is not always NFC of the concatenation; refuse rather
    // than shift offsets after the map is built.
    if !unicode_normalization::is_nfc(&canonical_text) {
        return Err(unprocessable(
            "normalization_failed",
            "page texts do not concatenate to NFC text",
        ));
    }
    let page_count = u32::try_from(map.len()).map_err(|_| ServiceError::internal())?;
    Ok(DocumentText {
        schema_version: DOCUMENT_TEXT_SCHEMA_VERSION,
        artifact_id: format!("document-text:{PDF_READER_ID}:sha256:{source_sha256}"),
        document_id: format!("document:sha256:{source_sha256}"),
        canonical_text,
        pages: map,
        source: DocumentSource {
            object: source.clone(),
            sha256: source_sha256.to_owned(),
            media_type: source.media_type().to_owned(),
        },
        extraction: DocumentTextExtraction {
            reader: PDF_READER_ID.into(),
            reader_version: reader_version.into(),
            binding_digest: binding.digest().map_err(|_| ServiceError::internal())?,
            normalization: "NFC".into(),
            offset_unit: "unicode_codepoint".into(),
            page_count,
            ocr: false,
        },
    })
}

fn unprocessable(code: &'static str, message: &'static str) -> ServiceError {
    ServiceError::new(422, code, false, message)
}

fn locate(name: &str) -> anyhow::Result<PathBuf> {
    ["/usr/bin", "/usr/local/bin", "/bin"]
        .iter()
        .map(|dir| PathBuf::from(dir).join(name))
        .find(|path| path.is_file())
        .ok_or_else(|| anyhow::anyhow!("{name} (Poppler) is not installed"))
}

/// Runs one Poppler tool on `input` via stdin with bounded output and time.
async fn run(
    program: &PathBuf,
    arguments: &[&str],
    input: &[u8],
    maximum_output: u64,
    timeout: Duration,
) -> Result<Vec<u8>, ServiceError> {
    let mut child = tokio::process::Command::new(program)
        .args(arguments)
        .env_clear()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .map_err(|_| {
            ServiceError::new(
                503,
                "parser_unavailable",
                true,
                "PDF parser could not start",
            )
        })?;
    let mut stdin = child.stdin.take().ok_or_else(ServiceError::internal)?;
    let mut stdout = child.stdout.take().ok_or_else(ServiceError::internal)?;
    let input = input.to_vec();
    let work = async move {
        let writer = tokio::spawn(async move {
            // A parser that exits early closes the pipe; that is its verdict,
            // reported through its exit status, not a write error here.
            let _ = stdin.write_all(&input).await;
            let _ = stdin.shutdown().await;
        });
        let mut output = Vec::new();
        (&mut stdout)
            .take(maximum_output.saturating_add(1))
            .read_to_end(&mut output)
            .await
            .map_err(|_| ServiceError::internal())?;
        if output.len() as u64 > maximum_output {
            return Err(unprocessable(
                "content_limit_exceeded",
                "parser output exceeds the configured limit",
            ));
        }
        let status = child.wait().await.map_err(|_| ServiceError::internal())?;
        let _ = writer.await;
        if !status.success() {
            return Err(unprocessable(
                "document_parse_failed",
                "PDF parser rejected the document",
            ));
        }
        Ok(output)
    };
    tokio::time::timeout(timeout, work).await.map_err(|_| {
        unprocessable(
            "parser_timeout",
            "PDF parsing exceeded the configured time limit",
        )
    })?
}
