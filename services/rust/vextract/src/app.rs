use crate::{
    auth::{Authenticator, PresentedCredential},
    config::{ExtractSettings, ExtractionBinding},
    ports::{ArtifactStore, CommitIdentity, DocumentReader, RecipeExecutor, StoredExtraction},
};
use async_trait::async_trait;
use sact_runtime::{
    NativeServiceInvocation, NativeServiceResult, ReadinessProbe, ServiceError, ServiceRuntime,
    ServiceSettings,
};
use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use valle_core::{objects::DigestAlgorithm, transport::PublishedOutput};

pub struct Adapters {
    pub reader: Arc<dyn DocumentReader>,
    pub executor: Arc<dyn RecipeExecutor>,
    pub store: Arc<dyn ArtifactStore>,
}
pub struct ExtractionApplication {
    runtime: Arc<ServiceRuntime>,
    settings: ExtractSettings,
    auth: Arc<dyn Authenticator>,
    adapters: BTreeMap<String, Adapters>,
}
impl ExtractionApplication {
    pub fn new(
        runtime: Arc<ServiceRuntime>,
        settings: ExtractSettings,
        auth: Arc<dyn Authenticator>,
    ) -> anyhow::Result<Self> {
        settings.validate()?;
        Ok(Self {
            runtime,
            settings,
            auth,
            adapters: BTreeMap::new(),
        })
    }
    pub fn with_adapters(mut self, binding: &str, adapters: Adapters) -> anyhow::Result<Self> {
        let config = self
            .settings
            .bindings
            .get(binding)
            .ok_or_else(|| anyhow::anyhow!("unknown extraction binding"))?;
        anyhow::ensure!(
            adapters.reader.supports(&config.recipe) && adapters.executor.supports(&config.recipe),
            "adapters cannot execute the pinned recipe"
        );
        for version in [adapters.reader.version(), adapters.executor.version()] {
            sact_runtime::validate_identifier("adapter version", version, 128)?;
        }
        anyhow::ensure!(
            !self.adapters.contains_key(binding),
            "binding adapters already registered"
        );
        self.adapters.insert(binding.to_owned(), adapters);
        Ok(self)
    }
    pub fn info(&self) -> serde_json::Value {
        serde_json::json!({"service_id": self.runtime.identity.service_id,
            "bindings": self.settings.bindings.len(), "configured_adapter_sets": self.adapters.len(),
            "job_owner": "vworker", "recipe_schema_version": 1})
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
        if invocation.inputs.len() != 1 {
            return Err(ServiceError::invalid_request(
                "extraction requires exactly one input",
            ));
        }
        let input = &invocation.inputs[0];
        if input.contract != binding.input_contract || !binding.input.contains(&input.object) {
            return Err(ServiceError::forbidden());
        }
        if input.object.size_bytes() == 0
            || input.object.size_bytes() > binding.limits.maximum_input_bytes
        {
            return Err(ServiceError::invalid_request(
                "input exceeds binding size limits",
            ));
        }
        if input.object.digest().algorithm() != DigestAlgorithm::Blake3 {
            return Err(ServiceError::invalid_request(
                "this build accepts BLAKE3 input references",
            ));
        }
        let mut timeout = Duration::from_secs(self.runtime.settings.request_timeout_seconds);
        if let Some(deadline) = invocation.execution.deadline_unix_ms {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|_| ServiceError::internal())?
                .as_millis();
            let remaining = u128::from(deadline)
                .checked_sub(now)
                .filter(|r| *r > 0)
                .ok_or_else(ServiceError::operation_timeout)?;
            timeout = timeout.min(Duration::from_millis(remaining as u64));
        }
        tracing::info!(job_id = %invocation.job_id, binding = %invocation.binding_id, "extraction accepted");
        let result = tokio::time::timeout(timeout, self.execute(binding, &invocation))
            .await
            .map_err(|_| ServiceError::operation_timeout())?;
        tracing::info!(job_id = %invocation.job_id, success = result.is_ok(), "extraction finished");
        result
    }
    async fn execute(
        &self,
        binding: &ExtractionBinding,
        invocation: &NativeServiceInvocation,
    ) -> Result<NativeServiceResult, ServiceError> {
        let adapters = self
            .adapters
            .get(&invocation.binding_id)
            .ok_or_else(ServiceError::not_implemented)?;
        let source = &invocation.inputs[0].object;
        let recipe_digest = binding
            .recipe
            .digest()
            .map_err(|_| ServiceError::internal())?;
        let key = hash_json(&(
            &self.runtime.identity.deployment_id,
            &binding.space_id,
            &invocation.binding_id,
            &invocation.idempotency_key,
        ))?;
        let fingerprint = hash_json(&(
            source,
            &recipe_digest,
            &binding.execution_scope,
            &binding.input_contract,
            &binding.output_contract,
            adapters.reader.version(),
            adapters.executor.version(),
        ))?;
        let identity = CommitIdentity { key, fingerprint };
        if let Some(stored) = adapters.store.lookup(&binding.output, &identity).await? {
            return result_for(binding, stored);
        }
        let bytes = adapters
            .store
            .read(&binding.input, source, binding.limits.maximum_input_bytes)
            .await?;
        if bytes.len() as u64 != source.size_bytes()
            || blake3::hash(&bytes).to_hex().as_str() != source.digest().hex()
        {
            return Err(ServiceError::new(
                422,
                "input_digest_mismatch",
                false,
                "input bytes do not match their immutable reference",
            ));
        }
        let (manifest, bytes) = crate::pipeline::extract_manifest(
            binding,
            source,
            &bytes,
            adapters.reader.as_ref(),
            adapters.executor.as_ref(),
        )
        .await?;
        let records = manifest.output.records.len() as u64;
        let object = adapters
            .store
            .commit(&binding.output, &identity, &bytes, records)
            .await?;
        if object.size_bytes() != bytes.len() as u64
            || object.digest().algorithm() != DigestAlgorithm::Blake3
            || object.digest().hex() != blake3::hash(&bytes).to_hex().as_str()
        {
            return Err(ServiceError::internal());
        }
        result_for(binding, StoredExtraction { object, records })
    }
}
fn result_for(
    binding: &ExtractionBinding,
    stored: StoredExtraction,
) -> Result<NativeServiceResult, ServiceError> {
    if !binding.output.contains(&stored.object)
        || stored.object.size_bytes() == 0
        || stored.object.size_bytes() > binding.limits.maximum_output_bytes
        || stored.object.media_type() != "application/json"
        || stored.records > binding.limits.maximum_records as u64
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
fn hash_json(value: &impl serde::Serialize) -> Result<String, ServiceError> {
    Ok(
        blake3::hash(&serde_json::to_vec(value).map_err(|_| ServiceError::internal())?)
            .to_hex()
            .to_string(),
    )
}
#[async_trait]
impl ReadinessProbe for ExtractionApplication {
    async fn check(&self) -> Result<(), ServiceError> {
        for (id, binding) in &self.settings.bindings {
            let adapters = self
                .adapters
                .get(id)
                .ok_or_else(ServiceError::not_implemented)?;
            adapters.reader.check().await?;
            adapters.executor.check().await?;
            adapters.store.check(binding).await?;
        }
        Ok(())
    }
}
