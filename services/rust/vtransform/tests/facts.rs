use serde_json::{Value, json};
use valle_core::{
    objects::{ContentDigest, ObjectRef},
    services::{TransformNamespace, VerifiedTransformDefinition},
};
use vtransform::{
    fact_engine::{FactBatch, compile},
    fact_store::{CommitContext, FactQuery, FactStore},
};
fn namespace() -> TransformNamespace {
    TransformNamespace {
        tenant_id: "facts-test".into(),
        space_id: "research".into(),
    }
}
fn definition(revision: u32) -> Value {
    json!({"schema_version":2,"id":"document-mentions-usdot","revision":revision,
        "input_contract":"prose-observations-v1","output_contract":"fact-assertions-v1",
        "fact_blueprint":{"rows":"/mentions","subject":{"pointer":"/document_id"},
            "predicate":"mentions_identifier","object":{"pointer":"/value","prefix":"usdot:"},
            "evidence":{"pointer":"/span_key"},"evidence_join":{"rows":"/spans","key":"/span_key"},
            "when":[{"field":{"pointer":"/type"},"equals":"USDOT"}]}})
}
fn document() -> Value {
    json!({"mentions":[{"document_id":"document:example","type":"USDOT","value":"4005857","span_key":"span:a"},
        {"document_id":"document:example","type":"ORG","value":"Some company","span_key":"span:b"}],
        "spans":[{"span_key":"span:a","evidence_ref":"pdf:sha256:example#page=4","page":4,"text":"USDOT 4005857"}]})
}
fn batch_from(document: Value, revision: u32) -> anyhow::Result<FactBatch> {
    let bytes = serde_json::to_vec(&document)?;
    let source = ObjectRef::immutable(
        "primary",
        "evidence",
        "prose/input.json",
        ContentDigest::blake3(blake3::hash(&bytes).to_hex().to_string())?,
        bytes.len() as u64,
        "application/json",
    )?;
    let definition =
        VerifiedTransformDefinition::parse(&serde_json::to_vec(&definition(revision))?)?;
    compile(&definition, &namespace(), "public", &source, &bytes, None, 100)
}
#[test]
fn a_mapping_keeps_exact_evidence_and_does_not_promote_mentions_to_reviewed_truth()
-> anyhow::Result<()> {
    let batch = batch_from(document(), 1)?;
    assert_eq!(batch.assertions.len(), 1);
    let fact = &batch.assertions[0];
    assert_eq!(fact.subject, "document:example");
    assert_eq!(fact.object, "usdot:4005857");
    assert_eq!(fact.evidence["page"], 4);
    assert_eq!(fact.source_record, "/mentions/0");
    assert_eq!(fact.review_status, "unreviewed");
    assert_eq!(batch, batch_from(document(), 1)?);
    assert_ne!(
        fact.fact_id,
        batch_from(document(), 2)?.assertions[0].fact_id
    );
    Ok(())
}
#[test]
fn missing_or_ambiguous_evidence_never_produces_a_batch() {
    let mut missing = document();
    missing["spans"] = json!([]);
    assert!(batch_from(missing, 1).is_err());
    let mut ambiguous = document();
    let first = ambiguous["spans"][0].clone();
    ambiguous["spans"].as_array_mut().unwrap().push(first);
    assert!(batch_from(ambiguous, 1).is_err());
    let mut no_subject = document();
    no_subject["mentions"][0]
        .as_object_mut()
        .unwrap()
        .remove("document_id");
    assert!(batch_from(no_subject, 1).is_err());
}
#[test]
fn mixed_modes_bad_pointers_and_invalid_contract_shapes_are_rejected() {
    let mut mixed = definition(1);
    mixed["sql"] = json!("SELECT 1");
    assert!(VerifiedTransformDefinition::parse(&serde_json::to_vec(&mixed).unwrap()).is_err());
    let mut pointer = definition(1);
    pointer["fact_blueprint"]["rows"] = json!("mentions~9");
    assert!(VerifiedTransformDefinition::parse(&serde_json::to_vec(&pointer).unwrap()).is_err());
    let mut wrong = definition(1);
    wrong["fact_blueprint"]["when"][0]["equals"] = json!({"sql":"DROP TABLE"});
    assert!(VerifiedTransformDefinition::parse(&serde_json::to_vec(&wrong).unwrap()).is_err());
}
#[test]
fn source_digest_and_row_bounds_are_checked() -> anyhow::Result<()> {
    let bytes = serde_json::to_vec(&document())?;
    let source = ObjectRef::immutable(
        "primary",
        "evidence",
        "input.json",
        ContentDigest::blake3("0".repeat(64))?,
        bytes.len() as u64,
        "application/json",
    )?;
    let def = VerifiedTransformDefinition::parse(&serde_json::to_vec(&definition(1))?)?;
    assert!(compile(&def, &namespace(), "public", &source, &bytes, None, 100).is_err());
    let source = ObjectRef::immutable(
        "primary",
        "evidence",
        "input.json",
        ContentDigest::blake3(blake3::hash(&bytes).to_hex().to_string())?,
        bytes.len() as u64,
        "application/json",
    )?;
    assert!(compile(&def, &namespace(), "public", &source, &bytes, None, 1).is_err());
    Ok(())
}
#[test]
fn namespace_and_scope_are_part_of_fact_identity() -> anyhow::Result<()> {
    let first = batch_from(document(), 1)?;
    let bytes = serde_json::to_vec(&document())?;
    let def = VerifiedTransformDefinition::parse(&serde_json::to_vec(&definition(1))?)?;
    let mut other = namespace();
    other.space_id = "another".into();
    assert_ne!(
        first.assertions[0].fact_id,
        compile(&def, &other, "public", &first.source, &bytes, None, 100)?.assertions[0].fact_id
    );
    assert_ne!(
        first.assertions[0].fact_id,
        compile(
            &def,
            &namespace(),
            "different-scope",
            &first.source,
            &bytes,
            None,
            100
        )?
        .assertions[0]
            .fact_id
    );
    Ok(())
}
#[tokio::test]
#[ignore = "requires an explicitly provisioned disposable PostgreSQL database"]
async fn postgres_atomic_commit_replay_concurrency_and_scoped_queries() -> anyhow::Result<()> {
    let pool = sqlx::PgPool::connect(&std::env::var("VFACT_TEST_POSTGRES_URL")?).await?;
    let store = FactStore { pool };
    store.migrate().await?;
    store.check().await?;
    let batch = batch_from(document(), 1)?;
    let result = valle_core::services::NativeServiceResult {
        schema_version: 1,
        outputs: vec![valle_core::transport::PublishedOutput {
            contract: valle_core::components::ContractId::declared("fact-assertions-v1")?,
            object: batch.source.clone(),
            emitted_records: 1,
        }],
    };
    let (a, b) = tokio::join!(
        store.commit(
            CommitContext {
                deployment: "deployment",
                binding: "binding",
                idempotency_key: "same",
                fingerprint: "fingerprint",
                scope_key: "public"
            },
            &batch,
            &result
        ),
        store.commit(
            CommitContext {
                deployment: "deployment",
                binding: "binding",
                idempotency_key: "same",
                fingerprint: "fingerprint",
                scope_key: "public"
            },
            &batch,
            &result
        )
    );
    assert_eq!(a?, b?);
    assert_eq!(
        store
            .lookup("deployment", "binding", "same", "fingerprint")
            .await?,
        Some(result.clone())
    );
    assert!(
        store
            .lookup("deployment", "binding", "same", "changed")
            .await
            .is_err()
    );
    assert!(
        store
            .commit(
                CommitContext {
                    deployment: "deployment",
                    binding: "binding",
                    idempotency_key: "same",
                    fingerprint: "changed",
                    scope_key: "public"
                },
                &batch,
                &result
            )
            .await
            .is_err()
    );
    let query = FactQuery {
        binding_id: "binding".into(),
        subject: None,
        predicate: None,
        object: None,
        after: None,
        limit: 1,
    };
    assert_eq!(
        store
            .query(&namespace(), "public", &query)
            .await?
            .facts
            .len(),
        1
    );
    assert!(
        store
            .query(&namespace(), "other", &query)
            .await?
            .facts
            .is_empty()
    );
    let mut other = namespace();
    other.space_id = "other".into();
    assert!(
        store
            .query(&other, "public", &query)
            .await?
            .facts
            .is_empty()
    );
    // A different definition appends a separately attributable assertion.
    let second = batch_from(document(), 2)?;
    store
        .commit(
            CommitContext {
                deployment: "deployment",
                binding: "binding",
                idempotency_key: "revision-2",
                fingerprint: "fp-2",
                scope_key: "public",
            },
            &second,
            &result,
        )
        .await?;
    let mut decoy_document = document();
    decoy_document["mentions"][0]["value"] = json!("40058570");
    let decoy = batch_from(decoy_document, 1)?;
    store
        .commit(
            CommitContext {
                deployment: "deployment",
                binding: "binding",
                idempotency_key: "decoy",
                fingerprint: "fp-decoy",
                scope_key: "public",
            },
            &decoy,
            &result,
        )
        .await?;
    let mut exact = FactQuery {
        predicate: Some("mentions_identifier".into()),
        object: Some("usdot:4005857".into()),
        ..query
    };
    let first_page = store.query(&namespace(), "public", &exact).await?;
    assert_eq!(first_page.facts[0].object, "usdot:4005857");
    assert!(first_page.next_after.is_some());
    exact.after = first_page.next_after;
    let page = store.query(&namespace(), "public", &exact).await?;
    assert_eq!(page.facts.len(), 1);
    assert_eq!(page.facts[0].object, "usdot:4005857");
    assert_ne!(first_page.facts[0].fact_id, page.facts[0].fact_id);
    assert!(page.next_after.is_none());
    exact.after = None;
    exact.object = Some("usdot:400585".into());
    assert!(store.query(&namespace(), "public", &exact).await?.facts.is_empty());
    // A conflicting fact body must roll back the new receipt as well.
    let mut corrupt = batch.clone();
    corrupt.assertions[0].subject = "changed".into();
    assert!(
        store
            .commit(
                CommitContext {
                    deployment: "deployment",
                    binding: "binding",
                    idempotency_key: "corrupt",
                    fingerprint: "corrupt-fp",
                    scope_key: "public"
                },
                &corrupt,
                &result
            )
            .await
            .is_err()
    );
    assert!(
        store
            .lookup("deployment", "binding", "corrupt", "corrupt-fp")
            .await?
            .is_none()
    );
    assert!(
        sqlx::query("DELETE FROM fact_assertions")
            .execute(&store.pool)
            .await
            .is_err()
    );
    Ok(())
}

#[test]
fn python_prose_sha256_references_are_verified_without_rewriting_the_input() -> anyhow::Result<()> {
    use sha2::{Digest as _, Sha256};
    let bytes = serde_json::to_vec(&document())?;
    let source = ObjectRef::immutable(
        "primary",
        "evidence",
        "prose/input.json",
        ContentDigest::sha256(format!("{:x}", Sha256::digest(&bytes)))?,
        bytes.len() as u64,
        "application/json",
    )?;
    let def = VerifiedTransformDefinition::parse(&serde_json::to_vec(&definition(1))?)?;
    let batch = compile(&def, &namespace(), "public", &source, &bytes, None, 100)?;
    assert_eq!(batch.assertions.len(), 1);
    assert_eq!(batch.assertions[0].source, source);
    let mut changed = bytes.clone();
    changed[0] = b' ';
    assert!(compile(&def, &namespace(), "public", &source, &changed, None, 100).is_err());
    Ok(())
}

#[test]
fn label_mapping_verifies_and_records_capture_provenance() -> anyhow::Result<()> {
    let definition = VerifiedTransformDefinition::parse(include_bytes!(
        "../../../../runners/vtransform/facts/tec-coh-contribution-balance.json"
    ))?;
    let page1 = "PERIOD COVERED 01/23/2026 THROUGH 02/21/2026\n";
    let page2 = "Filer ID 00019652\nTOTAL POLITICAL CONTRIBUTIONS MAINTAINED AS OF THE LAST DAY OF THE\nREPORTING PERIOD $ 569,675.55";
    let text = format!("{page1}{page2}");
    let sha = "a".repeat(64);
    let document = serde_json::to_vec(&json!({
        "canonical_text": text,
        "source": {"sha256": sha},
        "pages": [
            {"page":1, "start":0, "end":page1.len(), "evidence_ref":format!("pdf:sha256:{sha}#page=1")},
            {"page":2, "start":page1.len(), "end":text.len(), "evidence_ref":format!("pdf:sha256:{sha}#page=2")}
        ]
    }))?;
    let capture = serde_json::to_vec(&json!({
        "body_sha256": sha,
        "final_url":"https://example.test/pdfs/ScrubbedReport_101040189.PDF"
    }))?;
    let artifact = |key, bytes: &[u8]| ObjectRef::immutable(
        "primary", "evidence", key,
        ContentDigest::blake3(blake3::hash(bytes).to_hex().to_string())?,
        bytes.len() as u64, "application/json",
    );
    let source = artifact("document-text/source.json", &document)?;
    let capture_ref = artifact("targets/captures/source.json", &capture)?;
    let run = |provenance| compile(&definition, &namespace(), "public", &source, &document, provenance, 1);
    let batch = run(Some((&capture_ref, &capture)))?;
    assert_eq!(batch.assertions.len(), 1);
    let fact = &batch.assertions[0];
    assert_eq!(fact.subject, "tec-filing:101040189");
    assert_eq!(fact.object, "USD:56967555");
    assert_eq!(fact.review_status, "unreviewed");
    assert_eq!(fact.evidence["page"], 2);
    assert_eq!(fact.evidence["acquisition_capture"], serde_json::to_value(&capture_ref)?);
    assert_eq!(batch, run(Some((&capture_ref, &capture)))?);
    assert!(run(None).is_err());

    let mut mismatched: Value = serde_json::from_slice(&capture)?;
    mismatched["body_sha256"] = json!("b".repeat(64));
    let mismatched = serde_json::to_vec(&mismatched)?;
    assert!(run(Some((&capture_ref, &mismatched))).is_err());
    let mismatched_ref = artifact("targets/captures/other.json", &mismatched)?;
    assert!(run(Some((&mismatched_ref, &mismatched))).is_err());
    Ok(())
}
