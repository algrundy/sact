//! Bounded declarative mappings over an immutable JSON input. No SQL or I/O.
use anyhow::{Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use valle_core::{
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
fn read_verified_json(source: &ObjectRef, bytes: &[u8]) -> Result<Value> {
    let actual = match source.digest().algorithm() {
        DigestAlgorithm::Blake3 => blake3::hash(bytes).to_hex().to_string(),
        DigestAlgorithm::Sha256 => format!("{:x}", Sha256::digest(bytes)),
    };
    ensure!(
        source.size_bytes() == bytes.len() as u64 && source.digest().hex() == actual,
        "fact input digest mismatch"
    );
    Ok(serde_json::from_slice(bytes)?)
}

pub fn compile(
    definition: &VerifiedTransformDefinition,
    namespace: &TransformNamespace,
    scope_key: &str,
    source: &ObjectRef,
    bytes: &[u8],
    provenance: Option<(&ObjectRef, &[u8])>,
    maximum_rows: u32,
) -> Result<FactBatch> {
    namespace.validate()?;
    let definition_body = &definition.definition;
    definition_body.validate()?;
    ensure!(
        definition_body.uses_fact_provenance() == provenance.is_some(),
        "fact definition and invocation disagree on capture provenance"
    );
    let document = read_verified_json(source, bytes)?;
    let capture = provenance
        .map(|(object, bytes)| read_verified_json(object, bytes))
        .transpose()?;
    let evaluation = match (&definition_body.fact_blueprint, &definition_body.label_mapping) {
        (Some(blueprint), None) => blueprint.evaluate(&document, maximum_rows, 1),
        (None, Some(mapping)) => {
            ensure!(maximum_rows >= 1, "fact row limit exceeded");
            mapping.evaluate(&document, capture.as_ref(), 1)
        }
        _ => bail!("definition is not a declarative fact mapping"),
    };
    if let Some(error) = evaluation.errors.first() {
        bail!("fact mapping failed: {error}");
    }
    let reference = definition.reference();
    let mut assertions = Vec::new();
    let mut output_bytes = 0usize;
    for mut mapped in evaluation.facts {
        if let Some((object, _)) = provenance {
            mapped.evidence["acquisition_capture"] = serde_json::to_value(object)?;
            ensure!(
                serde_json::to_vec(&mapped.evidence)?.len()
                    <= valle_core::fact_blueprints::MAXIMUM_EVIDENCE_BYTES,
                "fact evidence exceeds byte bound"
            );
        }
        let identity = serde_json::to_vec(&(
            namespace,
            scope_key,
            &reference,
            source,
            &mapped.source_record,
            &mapped.subject,
            &mapped.predicate,
            &mapped.object,
            &mapped.evidence,
        ))?;
        let assertion = FactAssertion {
            fact_id: format!("fact:{}", blake3::hash(&identity).to_hex()),
            subject: mapped.subject,
            predicate: mapped.predicate,
            object: mapped.object,
            evidence: mapped.evidence,
            source: source.clone(),
            source_record: mapped.source_record,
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
