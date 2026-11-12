//! Semantic fact execution; no broker or deployment ownership is added here.
use crate::{
    config::TransformBinding,
    definition::PinnedDefinition,
    fact_artifacts::FactArtifacts,
    fact_engine,
    fact_store::{CommitContext, FactPage, FactQuery, FactStore},
};
use sact_runtime::ServiceError;
use std::sync::Arc;
use valle_core::{
    services::{
        NATIVE_SERVICE_PROTOCOL_VERSION, NativeServiceInvocation, NativeServiceResult,
        VerifiedTransformDefinition,
    },
    transport::PublishedOutput,
};

pub struct FactBackend {
    pub store: FactStore,
    pub artifacts: FactArtifacts,
}
fn safe_backend(error: anyhow::Error) -> ServiceError {
    // Never propagate backend URLs, statements or credentials to callers.
    tracing::warn!(error = %error, "fact backend operation failed");
    ServiceError::backend_unavailable()
}
pub fn scope_key(binding: &TransformBinding) -> String {
    blake3::hash(&serde_json::to_vec(&binding.execution_scope).expect("serializable scope"))
        .to_hex()
        .to_string()
}
impl FactBackend {
    pub async fn check(&self) -> Result<(), ServiceError> {
        self.store.check().await.map_err(safe_backend)?;
        self.artifacts.check().await.map_err(safe_backend)
    }
    pub async fn invoke(
        &self,
        deployment: &str,
        binding: &TransformBinding,
        invocation: &NativeServiceInvocation,
        definition: Arc<PinnedDefinition>,
    ) -> Result<NativeServiceResult, ServiceError> {
        if (definition.definition.fact_blueprint.is_none()
            && definition.definition.label_mapping.is_none())
            || binding.facts.is_none()
        {
            return Err(ServiceError::invalid_request(
                "binding requires a declarative fact definition",
            ));
        }
        // Execution and trace are correlation, not the semantic retry identity.
        // The source, exact definition, scope and binding are all fingerprinted.
        let fingerprint = blake3::hash(
            &serde_json::to_vec(&(
                deployment,
                &invocation.binding_id,
                &invocation.inputs,
                &invocation.transform,
                &invocation.execution.scope,
            ))
            .map_err(|_| ServiceError::internal())?,
        )
        .to_hex()
        .to_string();
        let previous = self
            .store
            .lookup(
                deployment,
                &invocation.binding_id,
                &invocation.idempotency_key,
                &fingerprint,
            )
            .await;
        match previous {
            Ok(Some(result)) => return Ok(result),
            Ok(None) => {}
            Err(e) if e.to_string().contains("idempotency conflict") => {
                return Err(ServiceError::idempotency_conflict());
            }
            Err(e) => return Err(safe_backend(e)),
        }
        let bytes = self
            .artifacts
            .read(&invocation.inputs[0].object)
            .await
            .map_err(safe_backend)?;
        let provenance = if let Some(capture) = invocation.inputs.get(1) {
            let bytes = self.artifacts.read_provenance(&capture.object)
                .await
                .map_err(safe_backend)?;
            Some((&capture.object, bytes))
        } else {
            None
        };
        let verified = VerifiedTransformDefinition {
            digest: definition.digest.clone(),
            definition: definition.definition.clone(),
        };
        let scope = scope_key(binding);
        let batch = fact_engine::compile(
            &verified,
            &binding.transform_namespace,
            &scope,
            &invocation.inputs[0].object,
            &bytes,
            provenance.as_ref().map(|(object, bytes)| (*object, bytes.as_slice())),
            binding
                .facts
                .as_ref()
                .expect("validated fact binding")
                .maximum_rows,
        )
        .map_err(|_| {
            ServiceError::invalid_request(
                "fact input does not satisfy the pinned definition or its bounds",
            )
        })?;
        let output = self
            .artifacts
            .publish(&serde_json::to_vec(&batch).map_err(|_| ServiceError::internal())?)
            .await
            .map_err(safe_backend)?;
        let result = NativeServiceResult {
            schema_version: NATIVE_SERVICE_PROTOCOL_VERSION,
            outputs: vec![PublishedOutput {
                contract: binding.output_contract.clone(),
                object: output,
                emitted_records: batch.assertions.len() as u64,
            }],
        };
        match self
            .store
            .commit(
                CommitContext {
                    deployment,
                    binding: &invocation.binding_id,
                    idempotency_key: &invocation.idempotency_key,
                    fingerprint: &fingerprint,
                    scope_key: &scope,
                },
                &batch,
                &result,
            )
            .await
        {
            Ok(result) => Ok(result),
            Err(e) if e.to_string().contains("conflict") => {
                Err(ServiceError::idempotency_conflict())
            }
            Err(e) => Err(safe_backend(e)),
        }
    }
    pub async fn query(
        &self,
        binding: &TransformBinding,
        query: &FactQuery,
    ) -> Result<FactPage, ServiceError> {
        query
            .validate()
            .map_err(|_| ServiceError::invalid_request("invalid fact query filters or bounds"))?;
        self.store
            .query(&binding.transform_namespace, &scope_key(binding), query)
            .await
            .map_err(safe_backend)
    }
}
