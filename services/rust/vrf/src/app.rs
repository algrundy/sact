use crate::{
    config::RfSettings,
    device::{WorkerRequest, traits::Receiver},
    manifest::CaptureManifest,
    modes::CaptureRequest,
    storage::{CaptureStore, Receipt},
};
use async_trait::async_trait;
use axum::http::HeaderMap;
use sact_runtime::{
    MountedToken, NativeServiceInvocation, NativeServiceResult, ReadinessProbe, ServiceError,
    ServiceRuntime,
};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use vact_rf::{CAPTURE_CONTRACT, IQ_CONTRACT, REQUEST_CONTRACT};
use valle_core::{components::ContractId, objects::DigestAlgorithm, transport::PublishedOutput};
pub struct RfApplication {
    pub runtime: Arc<ServiceRuntime>,
    pub settings: RfSettings,
    token: MountedToken,
    receiver: Arc<dyn Receiver>,
    stores: BTreeMap<String, Arc<dyn CaptureStore>>,
}
impl RfApplication {
    pub fn new(
        runtime: Arc<ServiceRuntime>,
        settings: RfSettings,
        token: MountedToken,
        receiver: Arc<dyn Receiver>,
        stores: BTreeMap<String, Arc<dyn CaptureStore>>,
    ) -> Self {
        Self {
            runtime,
            settings,
            token,
            receiver,
            stores,
        }
    }
    pub fn info(&self) -> serde_json::Value {
        serde_json::json!({"service_id":self.runtime.identity.service_id,"deployment_id":self.runtime.identity.deployment_id,"input_contract":REQUEST_CONTRACT,"output_contracts":[CAPTURE_CONTRACT,IQ_CONTRACT],"receive_only":true,"job_owner":"vworker"})
    }
    pub async fn invoke(
        &self,
        headers: &HeaderMap,
        inv: NativeServiceInvocation,
    ) -> Result<NativeServiceResult, ServiceError> {
        let (principal, space) = crate::auth::authenticate(headers, &self.token, &self.runtime)?;
        inv.validate()
            .map_err(|_| ServiceError::invalid_request("invalid invocation"))?;
        let binding = self
            .settings
            .bindings
            .get(&inv.binding_id)
            .ok_or_else(ServiceError::forbidden)?;
        if binding.space_id != space
            || binding.execution_scope != inv.execution.scope
            || inv.inputs.len() != 1
            || inv.transform.is_some()
        {
            return Err(ServiceError::forbidden());
        }
        let input = &inv.inputs[0];
        if input.contract.as_str() != REQUEST_CONTRACT
            || !binding.input.contains(&input.object)
            || input.object.digest().algorithm() != DigestAlgorithm::Blake3
            || input.object.size_bytes() == 0
            || input.object.size_bytes() > 65536
            || input.object.media_type() != "application/json"
        {
            return Err(ServiceError::forbidden());
        }
        let store = self
            .stores
            .get(&inv.binding_id)
            .ok_or_else(ServiceError::internal)?;
        let bytes = store.read_request(&input.object).await?;
        if bytes.len() as u64 != input.object.size_bytes()
            || blake3::hash(&bytes).to_hex().as_str() != input.object.digest().hex()
        {
            return Err(ServiceError::invalid_request(
                "capture request digest mismatch",
            ));
        }
        let request: CaptureRequest = serde_json::from_slice(&bytes)
            .map_err(|_| ServiceError::invalid_request("invalid RF request"))?;
        request
            .validate(binding)
            .map_err(|e| ServiceError::invalid_request(e.to_string()))?;
        let key = hash(&(
            &self.runtime.identity.deployment_id,
            &principal,
            &space,
            &inv.binding_id,
            &inv.idempotency_key,
        ))?;
        let fingerprint = hash(&(binding, &input.object))?;
        if let Some(receipt) = store.receipt(&key).await? {
            if receipt.fingerprint != fingerprint {
                return Err(ServiceError::idempotency_conflict());
            }
            receipt
                .result
                .validate()
                .map_err(|_| ServiceError::internal())?;
            if receipt.result.outputs.len() != request.centers_hz.len() * 2
                || receipt.result.outputs.iter().any(|o| {
                    !binding.output.contains(&o.object)
                        || o.object.size_bytes()
                            > if o.contract.as_str() == IQ_CONTRACT {
                                binding.maximum_iq_bytes
                            } else {
                                65536
                            }
                        || ![CAPTURE_CONTRACT, IQ_CONTRACT].contains(&o.contract.as_str())
                })
            {
                return Err(ServiceError::internal());
            }
            return Ok(receipt.result);
        }
        let mut timeout = Duration::from_millis(binding.maximum_duration_ms)
            .min(self.runtime.settings.request_timeout());
        if let Some(deadline) = inv.execution.deadline_unix_ms {
            let remaining = deadline
                .checked_sub(crate::now_ms())
                .filter(|v| *v > 0)
                .ok_or_else(ServiceError::operation_timeout)?;
            timeout = timeout.min(Duration::from_millis(remaining));
        }
        if !store.reserve(&key, &fingerprint).await? {
            let reservation = store
                .reservation(&key)
                .await?
                .ok_or_else(ServiceError::backend_unavailable)?;
            if reservation.fingerprint != fingerprint {
                return Err(ServiceError::idempotency_conflict());
            }
            return Err(ServiceError::new(
                409,
                "capture_uncertain",
                false,
                "this measurement was already reserved; reconcile it or use a new idempotency key for a new observation",
            ));
        }
        let captured = self
            .receiver
            .capture(
                WorkerRequest {
                    binding: binding.clone(),
                    request: request.clone(),
                },
                timeout,
            )
            .await?;
        if captured.segments.len() != request.centers_hz.len() {
            return Err(ServiceError::internal());
        }
        let mut outputs = Vec::new();
        for (index, segment) in captured.segments.into_iter().enumerate() {
            let metadata = &segment.metadata;
            metadata.validate().map_err(|_| ServiceError::internal())?;
            if metadata.sample_count != request.samples_per_center
                || !metadata.complete
                || !metadata.diagnostic_codes.is_empty()
                || metadata.requested_center_hz != request.centers_hz[index]
                || metadata.requested_sample_rate_hz != request.sample_rate_hz
                || segment.bytes.len() as u64 != metadata.sample_count * 8
                || segment.bytes.len() as u64 > binding.maximum_iq_bytes
                || metadata.encoding != vact_rf::IqEncoding::ComplexF32Le
            {
                return Err(ServiceError::internal());
            }
            let iq = store
                .put(&segment.bytes, "application/octet-stream")
                .await?;
            let manifest = CaptureManifest {
                schema_version: 1,
                job_id: inv.job_id.clone(),
                execution_id: inv.execution.execution_id.clone(),
                trace_id: inv.execution.trace_id.clone(),
                metadata: segment.metadata,
                iq: iq.clone(),
            };
            let encoded = serde_json::to_vec(&manifest).map_err(|_| ServiceError::internal())?;
            let object = store.put(&encoded, "application/json").await?;
            outputs.push(PublishedOutput {
                contract: ContractId::declared(CAPTURE_CONTRACT)
                    .map_err(|_| ServiceError::internal())?,
                object,
                emitted_records: 1,
            });
            outputs.push(PublishedOutput {
                contract: ContractId::declared(IQ_CONTRACT)
                    .map_err(|_| ServiceError::internal())?,
                object: iq,
                emitted_records: 0,
            });
        }
        let result = NativeServiceResult {
            schema_version: 1,
            outputs,
        };
        store
            .commit(
                &key,
                &Receipt {
                    fingerprint,
                    result: result.clone(),
                },
            )
            .await?;
        Ok(result)
    }
}
fn hash(value: &impl serde::Serialize) -> Result<String, ServiceError> {
    Ok(
        blake3::hash(&serde_json::to_vec(value).map_err(|_| ServiceError::internal())?)
            .to_hex()
            .to_string(),
    )
}
#[async_trait]
impl ReadinessProbe for RfApplication {
    async fn check(&self) -> Result<(), ServiceError> {
        for (id, b) in &self.settings.bindings {
            self.stores
                .get(id)
                .ok_or_else(ServiceError::internal)?
                .check()
                .await?;
            self.receiver.check(b).await?;
        }
        Ok(())
    }
}
