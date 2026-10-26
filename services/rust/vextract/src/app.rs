use crate::{
    auth::{Authenticator, PresentedCredential},
    config::{DocumentTextBinding, ExtractSettings, ExtractionBinding, ObjectScope},
    ports::{
        ArtifactStore, CommitIdentity, DocumentReader, PageTextReader, RecipeExecutor,
        StoredExtraction,
    },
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
use valle_core::{
    components::ContractId,
    context::DataScope,
    objects::{DigestAlgorithm, ObjectRef},
    transport::PublishedOutput,
};

pub struct Adapters {
    pub reader: Arc<dyn DocumentReader>,
    pub executor: Arc<dyn RecipeExecutor>,
    pub store: Arc<dyn ArtifactStore>,
}
pub struct TextAdapters {
    pub reader: Arc<dyn PageTextReader>,
    pub store: Arc<dyn ArtifactStore>,
}
pub struct ExtractionApplication {
    runtime: Arc<ServiceRuntime>,
    settings: ExtractSettings,
    auth: Arc<dyn Authenticator>,
    adapters: BTreeMap<String, Adapters>,
    text_adapters: BTreeMap<String, TextAdapters>,
}
/// What both binding kinds share for input authorization.
struct InputPolicy<'a> {
    space_id: &'a str,
    execution_scope: &'a DataScope,
    input_contract: &'a ContractId,
    input: &'a ObjectScope,
    maximum_input_bytes: u64,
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
            text_adapters: BTreeMap::new(),
        })
    }
    pub fn with_text_adapters(
        mut self,
        binding: &str,
        adapters: TextAdapters,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            self.settings.document_text.contains_key(binding),
            "unknown document-text binding"
        );
        sact_runtime::validate_identifier("adapter version", adapters.reader.version(), 128)?;
        anyhow::ensure!(
            !self.text_adapters.contains_key(binding),
            "binding adapters already registered"
        );
        self.text_adapters.insert(binding.to_owned(), adapters);
        Ok(self)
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
        // Vworker's startup handshake requires service_id and deployment_id.
        serde_json::json!({"service_id": self.runtime.identity.service_id,
            "deployment_id": self.runtime.identity.deployment_id.to_string(),
            "bindings": self.settings.bindings.len() + self.settings.document_text.len(),
            "configured_adapter_sets": self.adapters.len() + self.text_adapters.len(),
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
        let (policy, binding, text_binding) =
            if let Some(binding) = self.settings.bindings.get(&invocation.binding_id) {
                (
                    InputPolicy {
                        space_id: &binding.space_id,
                        execution_scope: &binding.execution_scope,
                        input_contract: &binding.input_contract,
                        input: &binding.input,
                        maximum_input_bytes: binding.limits.maximum_input_bytes,
                    },
                    Some(binding),
                    None,
                )
            } else if let Some(binding) = self.settings.document_text.get(&invocation.binding_id) {
                (
                    InputPolicy {
                        space_id: &binding.space_id,
                        execution_scope: &binding.execution_scope,
                        input_contract: &binding.input_contract,
                        input: &binding.input,
                        maximum_input_bytes: binding.limits.maximum_input_bytes,
                    },
                    None,
                    Some(binding),
                )
            } else {
                return Err(ServiceError::forbidden());
            };
        if context.deployment_id != self.runtime.identity.deployment_id
            || context.space_id != policy.space_id
            || invocation.execution.scope != *policy.execution_scope
        {
            return Err(ServiceError::forbidden());
        }
        if invocation.inputs.len() != 1 {
            return Err(ServiceError::invalid_request(
                "extraction requires exactly one input",
            ));
        }
        let input = &invocation.inputs[0];
        if input.contract != *policy.input_contract || !policy.input.contains(&input.object) {
            return Err(ServiceError::forbidden());
        }
        if input.object.size_bytes() == 0 || input.object.size_bytes() > policy.maximum_input_bytes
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
        if let Some(binding) = text_binding {
            tracing::info!(job_id = %invocation.job_id, binding = %invocation.binding_id, "document-text extraction accepted");
            let result = tokio::time::timeout(timeout, self.execute_text(binding, &invocation))
                .await
                .map_err(|_| ServiceError::operation_timeout())?;
            match &result {
                Ok(_) => {
                    tracing::info!(job_id = %invocation.job_id, "document-text extraction finished")
                }
                // Codes and messages are fixed strings; no document text.
                Err(error) => {
                    tracing::warn!(job_id = %invocation.job_id, code = error.code, message = %error.message, "document-text extraction failed")
                }
            }
            return result;
        }
        let binding = binding.ok_or_else(ServiceError::internal)?;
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
    async fn execute_text(
        &self,
        binding: &DocumentTextBinding,
        invocation: &NativeServiceInvocation,
    ) -> Result<NativeServiceResult, ServiceError> {
        let adapters = self
            .text_adapters
            .get(&invocation.binding_id)
            .ok_or_else(ServiceError::not_implemented)?;
        let source = &invocation.inputs[0].object;
        if source.media_type() != "application/pdf" {
            return Err(ServiceError::new(
                415,
                "unsupported_media_type",
                false,
                "this binding reads PDF text layers only",
            ));
        }
        let binding_digest = binding.digest().map_err(|_| ServiceError::internal())?;
        let key = hash_json(&(
            &self.runtime.identity.deployment_id,
            &binding.space_id,
            &invocation.binding_id,
            &invocation.idempotency_key,
        ))?;
        let fingerprint = hash_json(&(
            source,
            &binding_digest,
            &binding.output_contract,
            adapters.reader.version(),
        ))?;
        let identity = CommitIdentity { key, fingerprint };
        if let Some(stored) = adapters.store.lookup(&binding.output, &identity).await? {
            return text_result(binding, stored);
        }
        let bytes = adapters
            .store
            .read(&binding.input, source, binding.limits.maximum_input_bytes)
            .await?;
        verify_source(source, &bytes)?;
        let sha256 = sha256_hex(&bytes);
        let pages = adapters.reader.pages(&bytes, &binding.limits).await?;
        let document =
            crate::pdf::document_text(binding, source, &sha256, pages, adapters.reader.version())?;
        let encoded = serde_json::to_vec(&document).map_err(|_| ServiceError::internal())?;
        if encoded.len() as u64 > binding.limits.maximum_output_bytes {
            return Err(ServiceError::new(
                422,
                "output_limit_exceeded",
                false,
                "document text exceeds the binding output limit",
            ));
        }
        let records = document.pages.len() as u64;
        let object = adapters
            .store
            .commit(&binding.output, &identity, &encoded, records)
            .await?;
        if object.size_bytes() != encoded.len() as u64
            || object.digest().algorithm() != DigestAlgorithm::Blake3
            || object.digest().hex() != blake3::hash(&encoded).to_hex().as_str()
        {
            return Err(ServiceError::internal());
        }
        text_result(binding, StoredExtraction { object, records })
    }
}
fn verify_source(source: &ObjectRef, bytes: &[u8]) -> Result<(), ServiceError> {
    if bytes.len() as u64 != source.size_bytes()
        || blake3::hash(bytes).to_hex().as_str() != source.digest().hex()
    {
        return Err(ServiceError::new(
            422,
            "input_digest_mismatch",
            false,
            "input bytes do not match their immutable reference",
        ));
    }
    Ok(())
}
fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::Digest as _;
    sha2::Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}
fn text_result(
    binding: &DocumentTextBinding,
    stored: StoredExtraction,
) -> Result<NativeServiceResult, ServiceError> {
    if !binding.output.contains(&stored.object)
        || stored.object.size_bytes() == 0
        || stored.object.size_bytes() > binding.limits.maximum_output_bytes
        || stored.object.media_type() != "application/json"
        || stored.records == 0
        || stored.records > u64::from(binding.limits.maximum_pages)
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
            adapters
                .store
                .check(&binding.input, &binding.output)
                .await?;
        }
        for (id, binding) in &self.settings.document_text {
            let adapters = self
                .text_adapters
                .get(id)
                .ok_or_else(ServiceError::not_implemented)?;
            adapters.reader.check().await?;
            adapters
                .store
                .check(&binding.input, &binding.output)
                .await?;
        }
        Ok(())
    }
}
