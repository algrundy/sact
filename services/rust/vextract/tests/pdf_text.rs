//! PDF text-layer path: offsets, OCR-needed failures, and the native
//! invocation that commits `document-text-v1`. Poppler-backed tests skip
//! (with a message) when `pdftotext` is not installed on the test host.
use async_trait::async_trait;
use sact_runtime::{
    MountedToken, NativeServiceInvocation, NoopProgressSink, ProgressDetail, ProgressReporter,
    ReadinessProbe, Secret, ServiceError, ServiceRuntime,
};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};
use valle_core::{
    context::ExecutionContext,
    jobs::TypedObjectRef,
    objects::{ContentDigest, ObjectRef},
};
use vextract::{
    app::{ExtractionApplication, TextAdapters},
    auth::{MountedAuthenticator, PresentedCredential},
    config::{DocumentTextBinding, ExtractConfig, ObjectScope},
    pdf::{DocumentText, PdfTextReader, document_text},
    ports::*,
};

const TOKEN: &str = "vextract-pdf-test-bearer-token";

fn config() -> ExtractConfig {
    serde_json::from_str(include_str!(
        "../../../../runners/vextract/examples/pdf-text-config.json"
    ))
    .unwrap()
}
fn binding() -> DocumentTextBinding {
    config().service.document_text["pdf-text"].clone()
}

/// A minimal, valid PDF with one page per entry; `None` is a page with no
/// text layer (what a scan looks like to a text extractor).
fn pdf(pages: &[Option<&str>]) -> Vec<u8> {
    let mut objects: Vec<String> = vec![
        "<< /Type /Catalog /Pages 2 0 R >>".into(),
        String::new(), // pages tree, filled below
        "<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>".into(),
    ];
    let mut kids = Vec::new();
    for page in pages {
        let stream = match page {
            Some(text) => format!("BT /F1 12 Tf 72 720 Td ({text}) Tj ET"),
            None => "0 0 1 rg 72 72 100 100 re f".into(),
        };
        objects.push(format!(
            "<< /Length {} >>\nstream\n{stream}\nendstream",
            stream.len()
        ));
        let content = objects.len();
        objects.push(format!(
            "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources << /Font << /F1 3 0 R >> >> /Contents {content} 0 R >>"
        ));
        kids.push(format!("{} 0 R", objects.len()));
    }
    objects[1] = format!(
        "<< /Type /Pages /Kids [{}] /Count {} >>",
        kids.join(" "),
        pages.len()
    );
    let mut out = b"%PDF-1.4\n".to_vec();
    let mut offsets = Vec::new();
    for (index, body) in objects.iter().enumerate() {
        offsets.push(out.len());
        out.extend_from_slice(format!("{} 0 obj\n{body}\nendobj\n", index + 1).as_bytes());
    }
    let xref = out.len();
    out.extend_from_slice(
        format!("xref\n0 {}\n0000000000 65535 f \n", objects.len() + 1).as_bytes(),
    );
    for offset in offsets {
        out.extend_from_slice(format!("{offset:010} 00000 n \n").as_bytes());
    }
    out.extend_from_slice(
        format!(
            "trailer\n<< /Size {} /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n",
            objects.len() + 1
        )
        .as_bytes(),
    );
    out
}

fn source(bytes: &[u8]) -> ObjectRef {
    let digest = ContentDigest::blake3(blake3::hash(bytes).to_hex().to_string()).unwrap();
    ObjectRef::immutable(
        "primary",
        "valle-evidence",
        format!("sources/{}.pdf", digest.hex()),
        digest,
        bytes.len() as u64,
        "application/pdf",
    )
    .unwrap()
}

async fn poppler() -> Option<PdfTextReader> {
    match PdfTextReader::discover().await {
        Ok(reader) => Some(reader),
        Err(error) => {
            eprintln!("skipping Poppler-backed test: {error}");
            None
        }
    }
}

#[test]
fn offsets_count_code_points_and_cover_every_page() {
    let binding = binding();
    let sha = "a".repeat(64);
    let pages = vec![
        "Café ¶258\n".to_owned(),
        "naïve — USDOT 4005857\n".to_owned(),
    ];
    let document = document_text(&binding, &source(b"%PDF-x"), &sha, pages, "test-1").unwrap();
    assert_eq!(document.pages.len(), 2);
    assert_eq!(document.pages[0].start, 0);
    assert_eq!(document.pages[0].end, 10); // 10 code points, 12 UTF-8 bytes
    assert_eq!(document.pages[1].start, 10);
    assert_eq!(
        document.pages[1].end as usize,
        document.canonical_text.chars().count()
    );
    assert_eq!(
        document.pages[1].evidence_ref,
        format!("pdf:sha256:{sha}#page=2")
    );
    assert_eq!(document.source.sha256, sha);
    assert_eq!(document.extraction.offset_unit, "unicode_codepoint");
    assert_eq!(
        document.extraction.binding_digest,
        binding.digest().unwrap()
    );
    // Text that is not NFC once concatenated is refused, not silently shifted.
    let split = vec!["e".to_owned(), "\u{0301}x".to_owned()];
    assert_eq!(
        document_text(&binding, &source(b"%PDF-x"), &sha, split, "test-1")
            .unwrap_err()
            .code,
        "normalization_failed"
    );
    // Round-trips with unknown fields refused.
    let mut value = serde_json::to_value(&document).unwrap();
    serde_json::from_value::<DocumentText>(value.clone()).unwrap();
    value["claims"] = serde_json::json!([]);
    assert!(serde_json::from_value::<DocumentText>(value).is_err());
}

#[tokio::test]
async fn poppler_reads_every_page_in_order() {
    let Some(reader) = poppler().await else {
        return;
    };
    let bytes = pdf(&[Some("First page USDOT 4005857"), Some("Second page")]);
    let pages = reader.pages(&bytes, &binding().limits).await.unwrap();
    assert_eq!(pages.len(), 2);
    assert!(pages[0].contains("USDOT 4005857"));
    assert!(pages[1].contains("Second page"));
}

#[tokio::test]
async fn a_page_without_a_text_layer_fails_as_ocr_required() {
    let Some(reader) = poppler().await else {
        return;
    };
    let bytes = pdf(&[Some("Text page"), None, Some("Another")]);
    let error = reader.pages(&bytes, &binding().limits).await.unwrap_err();
    assert_eq!(error.code, "ocr_required");
    assert_eq!(error.http_status, 422);
    assert!(error.message.contains("pages 2"), "{}", error.message);
}

#[tokio::test]
async fn non_pdf_and_page_limits_are_explicit_failures() {
    let Some(reader) = poppler().await else {
        return;
    };
    let mut limits = binding().limits;
    assert_eq!(
        reader.pages(b"not a pdf", &limits).await.unwrap_err().code,
        "document_parse_failed"
    );
    limits.maximum_pages = 1;
    let bytes = pdf(&[Some("one"), Some("two")]);
    assert_eq!(
        reader.pages(&bytes, &limits).await.unwrap_err().code,
        "page_limit_exceeded"
    );
}

struct FixedPages(Vec<String>);
#[async_trait]
impl PageTextReader for FixedPages {
    fn version(&self) -> &str {
        "fixed-pages-1"
    }
    async fn check(&self) -> Result<(), ServiceError> {
        Ok(())
    }
    async fn pages(
        &self,
        _: &[u8],
        _: &vextract::config::DocumentTextLimits,
    ) -> Result<Vec<String>, ServiceError> {
        Ok(self.0.clone())
    }
}

/// Commit key -> (fingerprint, stored reference, committed bytes).
type Commits = BTreeMap<String, (String, StoredExtraction, Vec<u8>)>;
struct MemoryStore {
    input: Vec<u8>,
    reads: AtomicUsize,
    committed: Mutex<Commits>,
}
#[async_trait]
impl ArtifactStore for MemoryStore {
    async fn check(&self, _: &ObjectScope, _: &ObjectScope) -> Result<(), ServiceError> {
        Ok(())
    }
    async fn read(&self, _: &ObjectScope, _: &ObjectRef, _: u64) -> Result<Vec<u8>, ServiceError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        Ok(self.input.clone())
    }
    async fn lookup(
        &self,
        _: &ObjectScope,
        id: &CommitIdentity,
    ) -> Result<Option<StoredExtraction>, ServiceError> {
        match self.committed.lock().unwrap().get(&id.key) {
            Some((fingerprint, _, _)) if fingerprint != &id.fingerprint => {
                Err(ServiceError::idempotency_conflict())
            }
            Some((_, stored, _)) => Ok(Some(stored.clone())),
            None => Ok(None),
        }
    }
    async fn commit(
        &self,
        scope: &ObjectScope,
        id: &CommitIdentity,
        bytes: &[u8],
        records: u64,
    ) -> Result<ObjectRef, ServiceError> {
        let digest = ContentDigest::blake3(blake3::hash(bytes).to_hex().to_string()).unwrap();
        let object = ObjectRef::immutable(
            &scope.store_id,
            &scope.bucket,
            format!("{}/blobs/{}.json", scope.prefix, digest.hex()),
            digest,
            bytes.len() as u64,
            "application/json",
        )
        .unwrap();
        self.committed.lock().unwrap().insert(
            id.key.clone(),
            (
                id.fingerprint.clone(),
                StoredExtraction {
                    object: object.clone(),
                    records,
                },
                bytes.to_vec(),
            ),
        );
        Ok(object)
    }
}

fn application(store: Arc<MemoryStore>) -> ExtractionApplication {
    let config = config();
    let runtime = Arc::new(ServiceRuntime::new(
        config.identity(),
        config.runtime.clone(),
        ProgressReporter::new(
            config.identity(),
            ProgressDetail::Disabled,
            Arc::new(NoopProgressSink),
        ),
    ));
    let auth = Arc::new(MountedAuthenticator::new(
        MountedToken::from_bytes("test", TOKEN.as_bytes()).unwrap(),
        config.deployment_id,
    ));
    ExtractionApplication::new(runtime, config.service, auth)
        .unwrap()
        .with_text_adapters(
            "pdf-text",
            TextAdapters {
                reader: Arc::new(FixedPages(vec![
                    "Page one\n".into(),
                    "258. Tutash Express 1 LLC (USDOT 4005857)\n".into(),
                ])),
                store,
            },
        )
        .unwrap()
}
fn credential() -> PresentedCredential {
    PresentedCredential {
        authorization: Some(Secret::new(format!("Bearer {TOKEN}"))),
        principal_id: Some("operator".into()),
        space_id: Some("research".into()),
        deployment_id: Some(config().deployment_id.to_string()),
    }
}
fn invocation(object: ObjectRef) -> NativeServiceInvocation {
    NativeServiceInvocation {
        schema_version: 1,
        job_id: "job-pdf-1".into(),
        idempotency_key: "job-pdf-1".into(),
        execution: ExecutionContext::public("exec-1", "trace-1"),
        binding_id: "pdf-text".into(),
        inputs: vec![TypedObjectRef {
            contract: binding().input_contract,
            object,
        }],
        transform: None,
    }
}

#[tokio::test]
async fn native_invocation_commits_document_text_once() {
    let bytes = pdf(&[Some("x"), Some("y")]);
    let store = Arc::new(MemoryStore {
        input: bytes.clone(),
        reads: AtomicUsize::new(0),
        committed: Mutex::new(BTreeMap::new()),
    });
    let app = application(store.clone());
    app.check().await.unwrap();
    // Vworker's startup handshake reads these two fields from /v1/info.
    let info = app.info();
    assert_eq!(info["service_id"], config().service_id);
    assert_eq!(info["deployment_id"], config().deployment_id.to_string());
    let first = app
        .invoke(&credential(), invocation(source(&bytes)))
        .await
        .unwrap();
    assert_eq!(first.outputs.len(), 1);
    assert_eq!(first.outputs[0].contract.as_str(), "document-text-v1");
    assert_eq!(first.outputs[0].emitted_records, 2);
    assert!(
        first.outputs[0]
            .object
            .object_key()
            .starts_with("document-text/blobs/")
    );
    let raw = store
        .committed
        .lock()
        .unwrap()
        .values()
        .next()
        .unwrap()
        .2
        .clone();
    let document: DocumentText = serde_json::from_slice(&raw).unwrap();
    assert_eq!(document.source.object, source(&bytes));
    assert_eq!(
        document.pages[1].evidence_ref,
        format!("pdf:sha256:{}#page=2", document.source.sha256)
    );
    // Replay with the same idempotency key reuses the receipt; no second read.
    let second = app
        .invoke(&credential(), invocation(source(&bytes)))
        .await
        .unwrap();
    assert_eq!(second, first);
    assert_eq!(store.reads.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn vworker_public_identity_authenticates_against_a_public_space_binding() {
    use vextract::auth::Authenticator as _;
    let auth = MountedAuthenticator::new(
        MountedToken::from_bytes("test", TOKEN.as_bytes()).unwrap(),
        config().deployment_id,
    );
    let mut presented = credential();
    presented.principal_id = Some("valle:vworker".into());
    presented.space_id = Some("valle:public".into());
    let context = auth.authenticate(&presented).await.unwrap();
    assert_eq!(context.space_id, "valle:public");
    let mut binding = binding();
    binding.space_id = "valle:public".into();
    binding.validate().unwrap();
    binding.space_id = "valle/public".into();
    assert!(binding.validate().is_err());
}

#[tokio::test]
async fn wrong_media_type_scope_or_digest_is_refused() {
    let bytes = pdf(&[Some("x")]);
    let store = Arc::new(MemoryStore {
        input: bytes.clone(),
        reads: AtomicUsize::new(0),
        committed: Mutex::new(BTreeMap::new()),
    });
    let app = application(store.clone());
    let digest = ContentDigest::blake3(blake3::hash(&bytes).to_hex().to_string()).unwrap();
    let html = ObjectRef::immutable(
        "primary",
        "valle-evidence",
        "sources/doc.html",
        digest.clone(),
        bytes.len() as u64,
        "text/html",
    )
    .unwrap();
    assert_eq!(
        app.invoke(&credential(), invocation(html))
            .await
            .unwrap_err()
            .code,
        "unsupported_media_type"
    );
    let outside = ObjectRef::immutable(
        "primary",
        "valle-evidence",
        "elsewhere/doc.pdf",
        digest,
        bytes.len() as u64,
        "application/pdf",
    )
    .unwrap();
    assert_eq!(
        app.invoke(&credential(), invocation(outside))
            .await
            .unwrap_err()
            .http_status,
        403
    );
    let mut tampered = source(b"different bytes");
    tampered = ObjectRef::immutable(
        tampered.store_id(),
        tampered.bucket(),
        tampered.object_key(),
        tampered.digest().clone(),
        bytes.len() as u64,
        "application/pdf",
    )
    .unwrap();
    assert_eq!(
        app.invoke(&credential(), invocation(tampered))
            .await
            .unwrap_err()
            .code,
        "input_digest_mismatch"
    );
    assert!(store.committed.lock().unwrap().is_empty());
}
