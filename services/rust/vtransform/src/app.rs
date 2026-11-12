use crate::{
    auth::{Authenticator, PresentedCredential},
    config::TransformSettings,
    registry::{ResolveError, TransformRegistry},
};
use crate::{
    fact_backend::FactBackend,
    fact_store::{FactPage, FactQuery},
};
use async_trait::async_trait;
use sact_runtime::{
    NativeServiceInvocation, NativeServiceResult, ReadinessProbe, ServiceError, ServiceRuntime,
};
use std::{collections::BTreeMap, sync::Arc};
use valle_core::services::FACT_PROVENANCE_CONTRACT;

pub struct TransformApplication {
    runtime: Arc<ServiceRuntime>,
    settings: TransformSettings,
    auth: Arc<dyn Authenticator>,
    registry: Arc<TransformRegistry>,
    facts: BTreeMap<String, Arc<FactBackend>>,
}

impl TransformApplication {
    pub fn new(
        runtime: Arc<ServiceRuntime>,
        settings: TransformSettings,
        auth: Arc<dyn Authenticator>,
        registry: Arc<TransformRegistry>,
    ) -> Self {
        Self {
            runtime,
            settings,
            auth,
            registry,
            facts: BTreeMap::new(),
        }
    }
    pub fn with_facts(mut self, facts: BTreeMap<String, Arc<FactBackend>>) -> Self {
        self.facts = facts;
        self
    }
    pub async fn query_facts(
        &self,
        credential: &PresentedCredential,
        query: FactQuery,
    ) -> Result<FactPage, ServiceError> {
        let context = self.auth.authenticate(credential).await?;
        let binding = self
            .settings
            .bindings
            .get(&query.binding_id)
            .ok_or_else(ServiceError::forbidden)?;
        if context.deployment_id != self.runtime.identity.deployment_id
            || context.space_id != binding.space_id
        {
            return Err(ServiceError::forbidden());
        }
        let backend = self
            .facts
            .get(&query.binding_id)
            .ok_or_else(ServiceError::forbidden)?;
        backend.query(binding, &query).await
    }
    pub fn info(&self) -> serde_json::Value {
        serde_json::json!({
            "service_id": self.runtime.identity.service_id,
            "deployment_id": self.runtime.identity.deployment_id,
            "bindings": self.settings.bindings.len(),
            "catalog_loaded": self.registry.is_loaded(),
            "active_definitions": self.registry.count(),
            "execution": if self.facts.is_empty() { "sql_not_implemented" } else { "fact_blueprints_v1" },
            "job_owner": "vworker"
        })
    }
    pub async fn invoke(
        &self,
        credential: &PresentedCredential,
        invocation: NativeServiceInvocation,
    ) -> Result<NativeServiceResult, ServiceError> {
        let context = self.auth.authenticate(credential).await?;
        invocation
            .validate()
            .map_err(|_| ServiceError::invalid_request("invalid native invocation"))?;
        let binding = self
            .settings
            .bindings
            .get(&invocation.binding_id)
            .ok_or_else(ServiceError::forbidden)?;
        if context.deployment_id != self.runtime.identity.deployment_id
            || context.space_id != binding.space_id
            || invocation.execution.scope != binding.execution_scope
        {
            return Err(ServiceError::forbidden());
        }
        let provenance = binding.facts.as_ref().and_then(|facts| facts.provenance.as_ref());
        let input = match (invocation.inputs.as_slice(), provenance) {
            ([input], None) => input,
            ([input, capture], Some(scope)) => {
                if capture.contract.as_str() != FACT_PROVENANCE_CONTRACT
                    || !scope.contains(&capture.object)
                {
                    return Err(ServiceError::forbidden());
                }
                input
            }
            _ => {
                return Err(ServiceError::invalid_request(
                    "transform inputs do not match the configured binding",
                ));
            }
        };
        if input.contract != binding.input_contract || !binding.source.contains(&input.object) {
            return Err(ServiceError::forbidden());
        }
        let reference = invocation.transform.as_ref().ok_or_else(|| {
            ServiceError::invalid_request("transform job carries no pinned transform")
        })?;
        // Held for the whole invocation: a catalog swap after this point
        // cannot change the definition this job runs.
        let definition = self
            .registry
            .resolve(binding, reference)
            .await
            .map_err(resolve_failure)?;
        if definition.definition.uses_fact_provenance() != provenance.is_some() {
            return Err(ServiceError::invalid_request(
                "pinned definition and binding disagree on capture provenance",
            ));
        }
        if let Some(backend) = self.facts.get(&invocation.binding_id) {
            return backend
                .invoke(
                    &self.runtime.identity.deployment_id.to_string(),
                    binding,
                    &invocation,
                    definition,
                )
                .await;
        }
        Err(ServiceError::not_implemented())
    }
}

fn resolve_failure(error: ResolveError) -> ServiceError {
    match error {
        ResolveError::NotFound => ServiceError::new(
            404,
            "transform_not_found",
            false,
            "pinned transform revision does not exist",
        ),
        ResolveError::Mismatch => ServiceError::forbidden(),
        ResolveError::Corrupt => ServiceError::new(
            500,
            "transform_invalid",
            false,
            "pinned transform revision failed verification",
        ),
        ResolveError::Unavailable => ServiceError::new(
            503,
            "transform_catalog_unavailable",
            true,
            "transform catalog is unavailable",
        ),
    }
}

#[async_trait]
impl ReadinessProbe for TransformApplication {
    async fn check(&self) -> Result<(), ServiceError> {
        if !self.registry.is_loaded() {
            return Err(ServiceError::new(
                503,
                "transform_catalog_unavailable",
                true,
                "transform catalog has not loaded",
            ));
        }
        for backend in self.facts.values() {
            backend.check().await?;
        }
        Ok(())
    }
}
