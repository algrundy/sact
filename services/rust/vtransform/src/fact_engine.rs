//! Bounded declarative mappings over an immutable JSON input. No SQL or I/O.
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use std::collections::BTreeMap;
use valle_core::{
    fact_blueprints::{FactField, FactFieldScope},
    objects::{DigestAlgorithm, ObjectRef},
    services::{TransformNamespace, TransformRef, VerifiedTransformDefinition},
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FactAssertion {
    pub fact_id: String,
    pub subject: String,
    pub predicate: String,
    pub object: String,
    pub evidence: Value,
    pub source: ObjectRef,
    pub source_record: String,
    pub definition: TransformRef,
    pub review_status: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FactBatch {
    pub schema_version: u32,
    pub namespace: TransformNamespace,
    pub definition: TransformRef,
    pub source: ObjectRef,
    pub assertions: Vec<FactAssertion>,
}
fn selected<'a>(field: &FactField, document: &'a Value, row: &'a Value) -> Option<&'a Value> {
    match field.scope {
        FactFieldScope::Document => document,
        FactFieldScope::Row => row,
    }
    .pointer(&field.pointer)
}
fn text(field: &FactField, document: &Value, row: &Value) -> Result<String> {
    let value = selected(field, document, row)
        .and_then(Value::as_str)
        .context("required fact field is missing or not text")?;
    ensure!(
        !value.trim().is_empty() && value.len() <= 2048 && !value.chars().any(char::is_control),
        "invalid fact field value"
    );
    Ok(format!("{}{value}", field.prefix))
}
pub fn compile(
    definition: &VerifiedTransformDefinition,
    namespace: &TransformNamespace,
    scope_key: &str,
    source: &ObjectRef,
    bytes: &[u8],
    maximum_rows: u32,
) -> Result<FactBatch> {
    namespace.validate()?;
    definition.definition.validate()?;
    let actual = match source.digest().algorithm() {
        DigestAlgorithm::Blake3 => blake3::hash(bytes).to_hex().to_string(),
        DigestAlgorithm::Sha256 => format!("{:x}", Sha256::digest(bytes)),
    };
    ensure!(
        source.size_bytes() == bytes.len() as u64 && source.digest().hex() == actual,
        "fact input digest mismatch"
    );
    let blueprint = definition
        .definition
        .fact_blueprint
        .as_ref()
        .context("definition is not a fact blueprint")?;
    let document: Value = serde_json::from_slice(bytes)?;
    let rows = document
        .pointer(&blueprint.rows)
        .and_then(Value::as_array)
        .context("fact row selection is not an array")?;
    ensure!(
        rows.len() <= maximum_rows as usize,
        "fact row limit exceeded"
    );
    let mut evidence = BTreeMap::new();
    if let Some(join) = &blueprint.evidence_join {
        let joined = document
            .pointer(&join.rows)
            .and_then(Value::as_array)
            .context("evidence join is not an array")?;
        ensure!(joined.len() <= 100000, "evidence join exceeds row bound");
        for record in joined {
            let key = record
                .pointer(&join.key)
                .and_then(Value::as_str)
                .context("evidence join key is missing")?;
            ensure!(
                evidence.insert(key, record).is_none(),
                "ambiguous evidence join key"
            );
        }
    }
    let reference = definition.reference();
    let mut assertions = Vec::new();
    let mut output_bytes = 0usize;
    for (index, row) in rows.iter().enumerate() {
        if !blueprint
            .when
            .iter()
            .all(|condition| selected(&condition.field, &document, row) == Some(&condition.equals))
        {
            continue;
        }
        let subject = text(&blueprint.subject, &document, row)?;
        let object = text(&blueprint.object, &document, row)?;
        let locator = text(&blueprint.evidence, &document, row)?;
        let evidence = if blueprint.evidence_join.is_some() {
            (*evidence
                .get(locator.as_str())
                .context("fact evidence join has no matching record")?)
            .clone()
        } else {
            Value::String(locator)
        };
        ensure!(
            serde_json::to_vec(&evidence)?.len() <= 32768,
            "fact evidence exceeds bound"
        );
        let source_record = format!("{}/{index}", blueprint.rows);
        let identity = serde_json::to_vec(&(
            namespace,
            scope_key,
            &reference,
            source,
            &source_record,
            &subject,
            &blueprint.predicate,
            &object,
            &evidence,
        ))?;
        let assertion = FactAssertion {
            fact_id: format!("fact:{}", blake3::hash(&identity).to_hex()),
            subject,
            predicate: blueprint.predicate.clone(),
            object,
            evidence,
            source: source.clone(),
            source_record,
            definition: reference.clone(),
            review_status: "unreviewed".into(),
        };
        output_bytes = output_bytes.saturating_add(serde_json::to_vec(&assertion)?.len());
        ensure!(
            output_bytes <= 8 * 1024 * 1024,
            "fact assertion output exceeds byte bound"
        );
        assertions.push(assertion);
    }
    Ok(FactBatch {
        schema_version: 1,
        namespace: namespace.clone(),
        definition: reference,
        source: source.clone(),
        assertions,
    })
}
