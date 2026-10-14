//! Test/demo adapter. Production uses conditional durable MinIO writes.
use super::*;
use crate::config::ObjectScope;
use std::{collections::BTreeMap, sync::Mutex};
use valle_core::objects::ContentDigest;
#[derive(Default)]
struct State {
    objects: BTreeMap<String, Vec<u8>>,
    reservations: BTreeMap<String, Reservation>,
    receipts: BTreeMap<String, Receipt>,
}
pub struct MemoryStore {
    pub scope: ObjectScope,
    state: Mutex<State>,
}
impl MemoryStore {
    pub fn new(scope: ObjectScope) -> Self {
        Self {
            scope,
            state: Mutex::new(State::default()),
        }
    }
    pub fn bytes(&self, object: &ObjectRef) -> Option<Vec<u8>> {
        self.state
            .lock()
            .unwrap()
            .objects
            .get(object.object_key())
            .cloned()
    }
}
#[async_trait]
impl CaptureStore for MemoryStore {
    async fn check(&self) -> Result<(), ServiceError> {
        Ok(())
    }
    async fn read_request(&self, source: &ObjectRef) -> Result<Vec<u8>, ServiceError> {
        self.bytes(source).ok_or_else(ServiceError::not_found)
    }
    async fn receipt(&self, key: &str) -> Result<Option<Receipt>, ServiceError> {
        Ok(self.state.lock().unwrap().receipts.get(key).cloned())
    }
    async fn reserve(&self, key: &str, fingerprint: &str) -> Result<bool, ServiceError> {
        let mut s = self.state.lock().unwrap();
        if s.reservations.contains_key(key) {
            return Ok(false);
        }
        s.reservations.insert(
            key.into(),
            Reservation {
                fingerprint: fingerprint.into(),
            },
        );
        Ok(true)
    }
    async fn reservation(&self, key: &str) -> Result<Option<Reservation>, ServiceError> {
        Ok(self.state.lock().unwrap().reservations.get(key).cloned())
    }
    async fn put(&self, bytes: &[u8], media_type: &str) -> Result<ObjectRef, ServiceError> {
        let digest = blake3::hash(bytes).to_hex().to_string();
        let key = format!("{}/objects/{digest}", self.scope.prefix);
        let object = ObjectRef::immutable(
            &self.scope.store_id,
            &self.scope.bucket,
            &key,
            ContentDigest::blake3(digest).map_err(|_| ServiceError::internal())?,
            bytes.len() as u64,
            media_type,
        )
        .map_err(|_| ServiceError::internal())?;
        self.state
            .lock()
            .unwrap()
            .objects
            .insert(key, bytes.to_vec());
        Ok(object)
    }
    async fn commit(&self, key: &str, receipt: &Receipt) -> Result<(), ServiceError> {
        let mut s = self.state.lock().unwrap();
        if s.receipts.contains_key(key) {
            return Err(ServiceError::idempotency_conflict());
        }
        s.receipts.insert(key.into(), receipt.clone());
        Ok(())
    }
}
