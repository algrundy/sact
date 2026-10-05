use crate::{
    config::{NerBinding, NerSettings},
    engine::ExtractionEngine,
    store::{ArtifactStore, CommitIdentity, StoredResult},
    types::ExtractionInput,
};
use async_trait::async_trait;
use sact_runtime::{
    MountedToken, NativeServiceInvocation, NativeServiceResult, ReadinessProbe, ServiceError,
    ServiceRuntime,
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};
use valle_core::{objects::DigestAlgorithm, transport::PublishedOutput};

pub struct PresentedCredential {
    pub authorization: Option<String>,
    pub principal_id: Option<String>,
    pub space_id: Option<String>,
    pub deployment_id: Option<String>,
}

pub struct NerApplication {
    runtime: Arc<ServiceRuntime>,
    settings: NerSettings,
    token: MountedToken,
    engines: BTreeMap<String, Arc<ExtractionEngine>>,
    stores: BTreeMap<String, Arc<dyn ArtifactStore>>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct NerManifest {
    pub schema_version: u32,
    pub source: valle_core::objects::ObjectRef,
    pub model_id: String,
    pub model_revision: String,
    pub model_digest_blake3: String,
    pub document_id: String,
    pub mentions: Vec<crate::types::Mention>,
}

impl NerApplication {
    pub fn new(runtime: Arc<ServiceRuntime>, settings: NerSettings, token: MountedToken) -> Self {
        Self {
            runtime,
            settings,
            token,
            engines: BTreeMap::new(),
            stores: BTreeMap::new(),
        }
    }
    pub fn with_binding(
        mut self,
        id: &str,
        engine: Arc<ExtractionEngine>,
        store: Arc<dyn ArtifactStore>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            self.settings.bindings.contains_key(id),
            "unknown NER binding"
        );
        anyhow::ensure!(
            self.engines.insert(id.to_owned(), engine).is_none(),
            "duplicate NER engine"
        );
        self.stores.insert(id.to_owned(), store);
        Ok(self)
    }
    pub fn info(&self) -> serde_json::Value {
        serde_json::json!({"service_id": self.runtime.identity.service_id,
            "bindings": self.settings.bindings.len(), "configured_engines": self.engines.len(),
            "job_owner": "vworker", "output_contract": "source-backed-mentions"})
    }
    pub async fn invoke(
        &self,
        presented: &PresentedCredential,
        invocation: NativeServiceInvocation,
    ) -> Result<NativeServiceResult, ServiceError> {
        self.token
            .verify_bearer(presented.authorization.as_deref())
            .map_err(|_| ServiceError::unauthenticated())?;
        let principal = presented
            .principal_id
            .as_deref()
            .ok_or_else(ServiceError::unauthenticated)?;
        let space = presented
            .space_id
            .as_deref()
            .ok_or_else(ServiceError::unauthenticated)?;
        let deployment = presented
            .deployment_id
            .as_deref()
            .ok_or_else(ServiceError::unauthenticated)?;
        for value in [principal, space] {
            sact_runtime::validate_identifier("identity", value, 128)
                .map_err(|_| ServiceError::unauthenticated())?;
        }
        if deployment != self.runtime.identity.deployment_id.to_string() {
            return Err(ServiceError::forbidden());
        }
        invocation
            .validate()
            .map_err(|_| ServiceError::invalid_request("invalid native invocation"))?;
        let binding = self
            .settings
            .bindings
            .get(&invocation.binding_id)
            .ok_or_else(ServiceError::forbidden)?;
        if space != binding.space_id || invocation.execution.scope != binding.execution_scope {
            return Err(ServiceError::forbidden());
        }
        if invocation.inputs.len() != 1 {
            return Err(ServiceError::invalid_request(
                "NER requires exactly one input",
            ));
        }
        let input = &invocation.inputs[0];
        if input.contract != binding.input_contract || !binding.input.contains(&input.object) {
            return Err(ServiceError::forbidden());
        }
        if input.object.size_bytes() == 0
            || input.object.size_bytes() > binding.limits.maximum_input_bytes
            || input.object.media_type() != "application/json"
            || input.object.digest().algorithm() != DigestAlgorithm::Blake3
        {
            return Err(ServiceError::invalid_request(
                "NER requires a bounded JSON text-segment object with BLAKE3 identity",
            ));
        }
        self.execute(binding, &invocation).await
    }
    async fn execute(
        &self,
        binding: &NerBinding,
        invocation: &NativeServiceInvocation,
    ) -> Result<NativeServiceResult, ServiceError> {
        let store = self
            .stores
            .get(&invocation.binding_id)
            .ok_or_else(ServiceError::not_implemented)?;
        let engine = self
            .engines
            .get(&invocation.binding_id)
            .ok_or_else(ServiceError::not_implemented)?;
        let source = &invocation.inputs[0].object;
        let key = hash_json(&(
            self.runtime.identity.deployment_id,
            &binding.space_id,
            &invocation.binding_id,
            &invocation.idempotency_key,
        ))?;
        let fingerprint = hash_json(&(
            source,
            &binding.model,
            &binding.execution_scope,
            &binding.input_contract,
            &binding.output_contract,
        ))?;
        let identity = CommitIdentity { key, fingerprint };
        if let Some(stored) = store.lookup(&binding.output, &identity).await? {
            return result_for(binding, stored);
        }
        let bytes = store
            .read(&binding.input, source, binding.limits.maximum_input_bytes)
            .await?;
        let input: ExtractionInput = serde_json::from_slice(&bytes)
            .map_err(|_| ServiceError::invalid_request("invalid text-segment document"))?;
        input.validate(&binding.limits).map_err(|_| {
            ServiceError::invalid_request(
                "text-segment document exceeds binding limits or has invalid IDs",
            )
        })?;
        let document_id = input.document_id.clone();
        let rows = engine.extract(input).await.map_err(|e| {
            ServiceError::new(
                422,
                "ner_failed",
                false,
                "NER could not process the text segments",
            )
            .with_private_detail(e)
        })?;
        let records = rows.mentions.len() as u64;
        let manifest = NerManifest {
            schema_version: 1,
            source: source.clone(),
            model_id: binding.model.id.clone(),
            model_revision: binding.model.revision.clone(),
            model_digest_blake3: binding.model.digest_blake3.clone(),
            document_id,
            mentions: rows.mentions,
        };
        let output = serde_json::to_vec(&manifest).map_err(|_| ServiceError::internal())?;
        if output.is_empty() || output.len() as u64 > binding.limits.maximum_output_bytes {
            return Err(ServiceError::new(
                422,
                "output_limit_exceeded",
                false,
                "NER output exceeds the binding limit",
            ));
        }
        let object = store
            .commit(&binding.output, &identity, &output, records)
            .await?;
        result_for(binding, StoredResult { object, records })
    }
}
fn result_for(
    binding: &NerBinding,
    stored: StoredResult,
) -> Result<NativeServiceResult, ServiceError> {
    if !binding.output.contains(&stored.object)
        || stored.object.media_type() != "application/json"
        || stored.object.size_bytes() > binding.limits.maximum_output_bytes
        || stored.records > binding.limits.maximum_mentions as u64
    {
        return Err(ServiceError::internal());
    }
    Ok(NativeServiceResult {
        schema_version: 1,
        outputs: vec![PublishedOutput {
            contract: binding.output_contract.clone(),
            object: stored.object,
            emitted_records: stored.records,
        }],
    })
}
fn hash_json(value: &impl Serialize) -> Result<String, ServiceError> {
    Ok(
        blake3::hash(&serde_json::to_vec(value).map_err(|_| ServiceError::internal())?)
            .to_hex()
            .to_string(),
    )
}
#[async_trait]
impl ReadinessProbe for NerApplication {
    async fn check(&self) -> Result<(), ServiceError> {
        for (id, binding) in &self.settings.bindings {
            if !self.engines.contains_key(id) {
                return Err(ServiceError::not_implemented());
            }
            self.stores
                .get(id)
                .ok_or_else(ServiceError::not_implemented)?
                .check(binding)
                .await?;
        }
        Ok(())
    }
}
