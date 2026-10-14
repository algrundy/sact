#![allow(dead_code)]
use axum::http::{HeaderMap, HeaderValue};
use sact_runtime::{
    MountedToken, NoopProgressSink, ProgressReporter, ServiceIdentity, ServiceRuntime,
};
use std::{collections::BTreeMap, sync::Arc};
use valle_core::{
    components::ContractId, context::ExecutionContext, jobs::TypedObjectRef,
    services::NativeServiceInvocation,
};
use vrf::{
    app::RfApplication,
    config::{RfBinding, RfConfig},
    device::traits::Receiver,
    storage::{CaptureStore, memory::MemoryStore},
};
pub const TOKEN: &str = "0123456789abcdef0123456789abcdef";
pub fn config() -> RfConfig {
    serde_json::from_str(include_str!("../../../../../runners/vrf/config.json")).unwrap()
}
pub fn binding() -> RfBinding {
    config().service.bindings["fixture"].clone()
}
pub fn request() -> vrf::modes::CaptureRequest {
    vrf::modes::CaptureRequest {
        schema_version: 1,
        centers_hz: vec![100_000_000.0],
        sample_rate_hz: 2_048_000.0,
        samples_per_center: 8192,
    }
}
pub fn headers() -> HeaderMap {
    let mut h = HeaderMap::new();
    for (key, value) in [
        ("authorization", format!("Bearer {TOKEN}")),
        ("x-valle-principal-id", "valle:vworker".into()),
        ("x-valle-space-id", "valle:public".into()),
        ("x-valle-deployment-id", config().deployment_id.to_string()),
    ] {
        h.insert(key, HeaderValue::from_str(&value).unwrap());
    }
    h
}
pub async fn invocation(
    store: &dyn CaptureStore,
    key: &str,
    request: vrf::modes::CaptureRequest,
) -> NativeServiceInvocation {
    let object = store
        .put(&serde_json::to_vec(&request).unwrap(), "application/json")
        .await
        .unwrap();
    NativeServiceInvocation {
        schema_version: 1,
        job_id: format!("job-{key}"),
        idempotency_key: key.into(),
        execution: ExecutionContext::public("exec", "trace"),
        binding_id: "fixture".into(),
        inputs: vec![TypedObjectRef {
            contract: ContractId::declared(vact_rf::REQUEST_CONTRACT).unwrap(),
            object,
        }],
        transform: None,
    }
}
pub fn application(receiver: Arc<dyn Receiver>, store: Arc<dyn CaptureStore>) -> RfApplication {
    let c = config();
    let identity = ServiceIdentity {
        deployment_id: c.deployment_id,
        service_id: c.service_id.clone(),
    };
    let progress = ProgressReporter::new(
        identity.clone(),
        c.progress.maximum_detail,
        Arc::new(NoopProgressSink),
    );
    let runtime = Arc::new(ServiceRuntime::new(identity, c.runtime, progress));
    RfApplication::new(
        runtime,
        c.service,
        MountedToken::from_bytes("test", TOKEN.as_bytes()).unwrap(),
        receiver,
        BTreeMap::from([("fixture".into(), store)]),
    )
}
pub fn store() -> Arc<MemoryStore> {
    Arc::new(MemoryStore::new(binding().output))
}
