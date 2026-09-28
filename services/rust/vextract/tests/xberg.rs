use serde_json::json;
use valle_core::objects::{ContentDigest, ObjectRef};
use vextract::{
    config::{ExtractConfig, ExtractionBinding},
    model::ExtractionManifest,
    pipeline::extract_manifest,
    recipe::Recipe,
    rules::RulesExecutor,
    xberg::XbergReader,
};

fn binding() -> ExtractionBinding {
    let config: ExtractConfig =
        serde_json::from_str(include_str!("../../../../runners/vextract/config.json")).unwrap();
    config.service.bindings["transaction-seeds"].clone()
}
fn text_recipe() -> Recipe {
    serde_json::from_value(json!({"schema_version":1,"id":"invoice","revision":1,"reader":"xberg-v1",
        "strategy":{"kind":"rules","selectors":{"amount":{"kind":"text_pattern","pattern":"Amount: (?P<value>[0-9]+)"}}},
        "fields":{"amount":{"value_type":"integer_string","required":true}}})).unwrap()
}
async fn extract(
    bytes: &[u8],
    mime: &str,
    binding: &ExtractionBinding,
) -> Result<ExtractionManifest, sact_runtime::ServiceError> {
    let digest = ContentDigest::blake3(blake3::hash(bytes).to_hex().to_string()).unwrap();
    let source = ObjectRef::immutable(
        "local",
        "input",
        digest.hex().to_owned(),
        digest,
        bytes.len() as u64,
        mime,
    )
    .unwrap();
    extract_manifest(binding, &source, bytes, &XbergReader, &RulesExecutor)
        .await
        .map(|(m, _)| m)
}
#[tokio::test]
async fn csv_preserves_exact_amounts_rejects_bad_rows_and_links_cells() {
    let bytes =
        b"signature,amount\nseed-001,18446744073709551615\nseed-002,not-a-number\nseed-003,42\n";
    let m = extract(bytes, "text/csv", &binding()).await.unwrap();
    assert_eq!(m.output.records.len(), 2);
    assert_eq!(m.output.rejected_records, 1);
    assert_eq!(
        m.output.records[0].fields["amount_raw"].value,
        "18446744073709551615"
    );
    let reference = &m.output.records[0].fields["amount_raw"].evidence[0];
    let evidence = m.evidence.iter().find(|e| &e.id == reference).unwrap();
    assert_eq!(evidence.text, "18446744073709551615");
    assert_eq!(
        serde_json::to_value(&evidence.location).unwrap(),
        json!({"kind":"extracted_table_cell","table_index":0,"row_index":1,"column_index":1})
    );
    assert_eq!(
        m.document_structure["tables"][0]["cells"][1][1],
        evidence.text
    );
}
#[tokio::test]
async fn quoted_csv_newlines_and_tsv_have_stable_record_boundaries() {
    let csv = extract(
        b"signature,amount\n\"seed,with\nnewline\",42\n",
        "text/csv",
        &binding(),
    )
    .await
    .unwrap();
    assert_eq!(csv.output.records.len(), 1);
    assert_eq!(
        csv.output.records[0].fields["signature"].value,
        "seed,with\nnewline"
    );
    let tsv = extract(
        b"signature\tamount\nseed-004\t18446744073709551615\n",
        "text/tab-separated-values",
        &binding(),
    )
    .await
    .unwrap();
    assert_eq!(
        tsv.output.records[0].fields["amount_raw"].value,
        "18446744073709551615"
    );
}
#[tokio::test]
async fn html_and_markdown_extract_text_with_honest_normalized_provenance() {
    let mut b = binding();
    b.recipe = text_recipe();
    for (bytes, mime) in [
        (
            &b"<html><body><h1>Invoice</h1><p>Amount: 12345</p></body></html>"[..],
            "text/html",
        ),
        (&b"# Invoice\n\nAmount: 12345\n"[..], "text/markdown"),
        (&b"Amount: 12345"[..], "text/plain"),
    ] {
        let m = extract(bytes, mime, &b).await.unwrap();
        assert_eq!(m.output.records[0].fields["amount"].value, "12345");
        assert_eq!(m.evidence[0].text, m.document_structure["content"]);
        assert_eq!(
            serde_json::to_value(&m.evidence[0].location).unwrap()["kind"],
            "extracted_text_span"
        );
    }
}
#[tokio::test]
async fn missing_and_ambiguous_text_are_rejections_not_guesses() {
    let mut b = binding();
    b.recipe = text_recipe();
    for (bytes, code) in [
        (&b"No amount here"[..], "required_field_missing"),
        (&b"Amount: 100\nAmount: 200"[..], "ambiguous_text_match"),
    ] {
        let m = extract(bytes, "text/plain", &b).await.unwrap();
        assert!(m.output.records.is_empty());
        assert_eq!(m.output.rejected_records, 1);
        assert!(m.output.diagnostic_codes.contains(&code.to_owned()));
    }
}
#[tokio::test]
async fn duplicate_or_missing_headers_fail_explicitly() {
    assert_eq!(
        extract(
            b"signature,signature,amount\na,b,42\n",
            "text/csv",
            &binding()
        )
        .await
        .unwrap_err()
        .code,
        "ambiguous_column"
    );
    assert_eq!(
        extract(b"other,amount\na,42\n", "text/csv", &binding())
            .await
            .unwrap_err()
            .code,
        "table_not_found"
    );
}
#[tokio::test]
async fn limits_reject_instead_of_truncating() {
    let mut b = binding();
    b.limits.maximum_records = 1;
    let bytes = b"signature,amount\na,1\nb,2\n";
    assert_eq!(
        extract(bytes, "text/csv", &b).await.unwrap_err().code,
        "record_limit_exceeded"
    );
    b.limits.maximum_input_bytes = 1;
    assert!(extract(bytes, "text/csv", &b).await.is_err());
    b = binding();
    b.limits.maximum_elements = 2;
    assert!(extract(bytes, "text/csv", &b).await.is_err());
    b = binding();
    b.limits.maximum_output_bytes = 64;
    assert!(extract(bytes, "text/csv", &b).await.is_err());
}
#[tokio::test]
async fn unsupported_formats_and_non_utf8_fail() {
    assert_eq!(
        extract(b"%PDF-1.4", "application/pdf", &binding())
            .await
            .unwrap_err()
            .code,
        "unsupported_media_type"
    );
    assert_eq!(
        extract(b"\xff\xfe", "text/plain", &binding())
            .await
            .unwrap_err()
            .code,
        "invalid_encoding"
    );
}
#[test]
fn unsupported_or_unbounded_recipes_fail_before_execution() {
    let mut recipe = text_recipe();
    for pattern in ["(", "Amount: ([0-9]+)"] {
        if let vextract::recipe::Strategy::Rules { selectors } = &mut recipe.strategy {
            selectors.insert(
                "amount".into(),
                vextract::recipe::Selector::TextPattern {
                    pattern: pattern.into(),
                },
            );
        }
        assert!(RulesExecutor::validate_recipe(&recipe).is_err());
    }
    let mut recipe = binding().recipe;
    recipe.reader = "missing-reader".into();
    assert!(RulesExecutor::validate_recipe(&recipe).is_err());
}
