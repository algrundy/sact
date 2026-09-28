//! Shared extraction path for native invocations and local smoke tests.
use crate::{
    config::ExtractionBinding,
    model::ExtractionManifest,
    ports::{DocumentReader, RecipeExecutor},
};
use sact_runtime::ServiceError;
use valle_core::objects::{DigestAlgorithm, ObjectRef};

pub async fn extract_manifest(
    binding: &ExtractionBinding,
    source: &ObjectRef,
    bytes: &[u8],
    reader: &dyn DocumentReader,
    executor: &dyn RecipeExecutor,
) -> Result<(ExtractionManifest, Vec<u8>), ServiceError> {
    if !reader.supports(&binding.recipe) || !executor.supports(&binding.recipe) {
        return Err(ServiceError::invalid_request("unsupported recipe"));
    }
    if source.digest().algorithm() != DigestAlgorithm::Blake3
        || bytes.len() as u64 != source.size_bytes()
        || blake3::hash(bytes).to_hex().as_str() != source.digest().hex()
    {
        return Err(ServiceError::invalid_request(
            "input does not match its immutable reference",
        ));
    }
    let recipe_digest = binding
        .recipe
        .digest()
        .map_err(|_| ServiceError::internal())?;
    let document = reader
        .read(bytes, source.media_type(), &binding.limits)
        .await?;
    document.validate(binding).map_err(|_| {
        ServiceError::new(
            500,
            "invalid_parser_output",
            false,
            "parser output failed validation",
        )
    })?;
    let extracted = executor
        .extract(&document, &binding.recipe, &binding.limits)
        .await?;
    extracted.validate(&document, binding).map_err(|_| {
        ServiceError::new(
            500,
            "invalid_extraction_output",
            false,
            "extracted fields or evidence failed validation",
        )
    })?;
    let manifest = ExtractionManifest {
        schema_version: 1,
        source: source.clone(),
        recipe_id: binding.recipe.id.clone(),
        recipe_revision: binding.recipe.revision,
        recipe_digest,
        reader_version: reader.version().into(),
        extractor_version: executor.version().into(),
        evidence: document.elements,
        document_structure: document.structure,
        output: extracted,
    };
    let bytes = serde_json::to_vec(&manifest).map_err(|_| ServiceError::internal())?;
    if bytes.len() as u64 > binding.limits.maximum_output_bytes {
        return Err(ServiceError::new(
            422,
            "output_limit_exceeded",
            false,
            "extraction manifest exceeds the binding limit",
        ));
    }
    Ok((manifest, bytes))
}
