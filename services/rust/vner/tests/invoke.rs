use anyhow::Result;
use async_trait::async_trait;
use sact_runtime::{
    MountedToken, NativeServiceInvocation, NoopProgressSink, ProgressReporter, ServiceError,
    ServiceRuntime,
};
use std::sync::{Arc, Mutex};
use valle_core::{
    context::ExecutionContext,
    jobs::TypedObjectRef,
    objects::{ContentDigest, ObjectRef},
};
use vner::{
    app::{NerApplication, NerManifest, PresentedCredential},
    config::{NerBinding, NerConfig, ObjectScope},
    engine::ExtractionEngine,
    store::{ArtifactStore, CommitIdentity, StoredResult},
    types::{NerBackend, NerMention, TextSegment},
};

struct FakeNer;
#[async_trait]
impl NerBackend for FakeNer {
    async fn extract_mentions(&self, _: &TextSegment) -> Result<Vec<NerMention>> {
        Ok(vec![NerMention {
            surface_text: "Alice".into(),
            normalized_text: "alice".into(),
            entity_type: "person".into(),
            confidence: 0.9,
            start_byte: 0,
            end_byte: 5,
        }])
    }
}
struct MemoryStore {
    source: ObjectRef,
    input: Vec<u8>,
    committed: Mutex<Option<(CommitIdentity, StoredResult, Vec<u8>)>>,
}
#[async_trait]
impl ArtifactStore for MemoryStore {
    async fn check(&self, _: &NerBinding) -> Result<(), ServiceError> {
        Ok(())
    }
    async fn read(
        &self,
        _: &ObjectScope,
        source: &ObjectRef,
        _: u64,
    ) -> Result<Vec<u8>, ServiceError> {
        if source != &self.source {
            return Err(ServiceError::forbidden());
        }
        Ok(self.input.clone())
    }
    async fn lookup(
        &self,
        _: &ObjectScope,
        identity: &CommitIdentity,
    ) -> Result<Option<StoredResult>, ServiceError> {
        let guard = self.committed.lock().unwrap();
        match guard.as_ref() {
            Some((saved, result, _))
                if saved.key == identity.key && saved.fingerprint == identity.fingerprint =>
            {
                Ok(Some(result.clone()))
            }
            Some((saved, _, _)) if saved.key == identity.key => {
                Err(ServiceError::idempotency_conflict())
            }
            _ => Ok(None),
        }
    }
    async fn commit(
        &self,
        scope: &ObjectScope,
        identity: &CommitIdentity,
        bytes: &[u8],
        records: u64,
    ) -> Result<ObjectRef, ServiceError> {
        let digest = ContentDigest::blake3(blake3::hash(bytes).to_hex().to_string()).unwrap();
        let object = ObjectRef::immutable(
            &scope.store_id,
            &scope.bucket,
            format!("{}/blobs/{}.json", scope.prefix, digest.hex()),
            digest,
            bytes.len() as u64,
            "application/json",
        )
        .unwrap();
        *self.committed.lock().unwrap() = Some((
            identity.clone(),
            StoredResult {
                object: object.clone(),
                records,
            },
            bytes.to_vec(),
        ));
        Ok(object)
    }
}
#[tokio::test]
async fn invocation_authenticates_scopes_commits_and_replays() {
    let mut config: NerConfig =
        serde_json::from_str(include_str!("../../../../runners/vner/config.json")).unwrap();
    config
        .service
        .bindings
        .get_mut("document-mentions")
        .unwrap()
        .space_id = "valle:public".into();
    let binding = config
        .service
        .bindings
        .get("document-mentions")
        .unwrap()
        .clone();
    binding.validate().unwrap();
    let bytes = serde_json::to_vec(&serde_json::json!({
        "artifact_id":"artifact:a", "document_id":"document:a", "source_id":null,
        "observed_at":"2026-10-04T00:00:00Z",
        "segments":[{"segment_id":"paragraph:1", "text":"Alice works here", "evidence_ref":"page:1", "properties_json":{}}]
    })).unwrap();
    let digest = ContentDigest::blake3(blake3::hash(&bytes).to_hex().to_string()).unwrap();
    let source = ObjectRef::immutable(
        &binding.input.store_id,
        &binding.input.bucket,
        format!("{}/source.json", binding.input.prefix),
        digest,
        bytes.len() as u64,
        "application/json",
    )
    .unwrap();
    let store = Arc::new(MemoryStore {
        source: source.clone(),
        input: bytes,
        committed: Mutex::new(None),
    });
    let identity = config.identity();
    let progress = ProgressReporter::new(
        identity.clone(),
        config.progress.maximum_detail,
        Arc::new(NoopProgressSink),
    );
    let runtime = Arc::new(ServiceRuntime::new(identity, config.runtime, progress));
    let token = MountedToken::from_bytes("test-token", b"long-enough-test-token").unwrap();
    let engine = Arc::new(ExtractionEngine::new(
        Arc::new(FakeNer),
        "model:v1".into(),
        binding.limits.clone(),
    ));
    let app = NerApplication::new(runtime, config.service, token)
        .with_binding("document-mentions", engine, store.clone())
        .unwrap();
    let invocation = NativeServiceInvocation {
        schema_version: 1,
        job_id: "job:1".into(),
        idempotency_key: "same-job".into(),
        execution: ExecutionContext::public("exec:1", "trace:1"),
        binding_id: "document-mentions".into(),
        inputs: vec![TypedObjectRef {
            contract: binding.input_contract.clone(),
            object: source,
        }],
        transform: None,
    };
    let presented = PresentedCredential {
        authorization: Some("Bearer long-enough-test-token".into()),
        principal_id: Some("valle:vworker".into()),
        space_id: Some("valle:public".into()),
        deployment_id: Some("00000000-0000-0000-0000-000000000006".into()),
    };
    let first = app.invoke(&presented, invocation.clone()).await.unwrap();
    let second = app.invoke(&presented, invocation.clone()).await.unwrap();
    assert_eq!(first, second);
    assert_eq!(first.outputs[0].emitted_records, 1);
    {
        let guard = store.committed.lock().unwrap();
        let manifest: NerManifest = serde_json::from_slice(&guard.as_ref().unwrap().2).unwrap();
        assert_eq!(manifest.mentions[0].evidence_ref, "page:1");
    }
    let denied = PresentedCredential {
        authorization: None,
        ..presented
    };
    assert_eq!(
        app.invoke(&denied, invocation).await.unwrap_err().code,
        "unauthenticated"
    );
}
