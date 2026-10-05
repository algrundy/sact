//! Immutable S3 blobs plus conditional commit receipts, scoped to one binding.
use crate::config::{NerBinding, ObjectScope};
use async_trait::async_trait;
use aws_credential_types::Credentials;
use aws_sdk_s3::{Client, config::BehaviorVersion, primitives::ByteStream};
use aws_types::region::Region;
use sact_runtime::{MinioConnection, ServiceError};
use serde::{Deserialize, Serialize};
use valle_core::objects::{ContentDigest, ObjectRef};

#[derive(Debug, Clone)]
pub struct CommitIdentity {
    pub key: String,
    pub fingerprint: String,
}
#[derive(Debug, Clone)]
pub struct StoredResult {
    pub object: ObjectRef,
    pub records: u64,
}
#[async_trait]
pub trait ArtifactStore: Send + Sync {
    async fn check(&self, binding: &NerBinding) -> Result<(), ServiceError>;
    async fn read(
        &self,
        scope: &ObjectScope,
        source: &ObjectRef,
        maximum_bytes: u64,
    ) -> Result<Vec<u8>, ServiceError>;
    async fn lookup(
        &self,
        scope: &ObjectScope,
        identity: &CommitIdentity,
    ) -> Result<Option<StoredResult>, ServiceError>;
    async fn commit(
        &self,
        scope: &ObjectScope,
        identity: &CommitIdentity,
        bytes: &[u8],
        records: u64,
    ) -> Result<ObjectRef, ServiceError>;
}
pub struct MinioArtifactStore {
    input: ObjectScope,
    output: ObjectScope,
    input_client: Client,
    output_client: Client,
    maximum_output_bytes: u64,
    maximum_records: u64,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    schema_version: u32,
    fingerprint: String,
    object: ObjectRef,
    records: u64,
}
pub fn client(connection: &MinioConnection, alias: &str) -> anyhow::Result<Client> {
    connection.validate(alias)?;
    let credentials = Credentials::new(
        connection.access_key_id.expose().clone(),
        connection.secret_access_key.expose().clone(),
        connection
            .session_token
            .as_ref()
            .map(|s| s.expose().clone()),
        None,
        "valle-mounted-resource",
    );
    let config = aws_sdk_s3::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .credentials_provider(credentials)
        .region(Region::new(connection.region.clone()))
        .endpoint_url(connection.endpoint.expose().clone())
        .force_path_style(true)
        .build();
    Ok(Client::from_conf(config))
}
impl MinioArtifactStore {
    pub fn new(
        binding: &NerBinding,
        input: &MinioConnection,
        output: &MinioConnection,
    ) -> anyhow::Result<Self> {
        binding.validate()?;
        Ok(Self {
            input: binding.input.clone(),
            output: binding.output.clone(),
            input_client: client(input, &binding.input.connection_id)?,
            output_client: client(output, &binding.output.connection_id)?,
            maximum_output_bytes: binding.limits.maximum_output_bytes,
            maximum_records: binding.limits.maximum_mentions as u64,
        })
    }
    fn output_scope(&self, scope: &ObjectScope) -> Result<(), ServiceError> {
        if scope != &self.output {
            return Err(ServiceError::forbidden());
        }
        Ok(())
    }
    fn receipt_key(&self, identity: &CommitIdentity) -> Result<String, ServiceError> {
        for hash in [&identity.key, &identity.fingerprint] {
            if hash.len() != 64 || !hash.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(ServiceError::internal());
            }
        }
        Ok(format!(
            "{}/commits/{}.json",
            self.output.prefix, identity.key
        ))
    }
}
async fn get(
    client: &Client,
    bucket: &str,
    key: &str,
    limit: u64,
) -> Result<Option<Vec<u8>>, ServiceError> {
    let result = client.get_object().bucket(bucket).key(key).send().await;
    let mut response = match result {
        Ok(response) => response,
        Err(error) if error.as_service_error().is_some_and(|e| e.is_no_such_key()) => {
            return Ok(None);
        }
        Err(_) => return Err(ServiceError::backend_unavailable()),
    };
    if response
        .content_length()
        .is_some_and(|len| len < 0 || len as u64 > limit)
    {
        return Err(ServiceError::new(
            422,
            "object_limit_exceeded",
            false,
            "stored object exceeds its byte limit",
        ));
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .body
        .try_next()
        .await
        .map_err(|_| ServiceError::backend_unavailable())?
    {
        if (bytes.len() as u64).saturating_add(chunk.len() as u64) > limit {
            return Err(ServiceError::new(
                422,
                "object_limit_exceeded",
                false,
                "stored object exceeds its byte limit",
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(Some(bytes))
}
fn verify(object: &ObjectRef, bytes: &[u8]) -> Result<(), ServiceError> {
    let expected = ContentDigest::blake3(blake3::hash(bytes).to_hex().to_string())
        .map_err(|_| ServiceError::internal())?;
    if object.size_bytes() != bytes.len() as u64 || object.digest() != &expected {
        return Err(ServiceError::new(
            422,
            "input_digest_mismatch",
            false,
            "stored bytes do not match their immutable reference",
        ));
    }
    Ok(())
}
#[async_trait]
impl ArtifactStore for MinioArtifactStore {
    async fn check(&self, binding: &NerBinding) -> Result<(), ServiceError> {
        if binding.input != self.input || binding.output != self.output {
            return Err(ServiceError::forbidden());
        }
        for (client, scope) in [
            (&self.input_client, &self.input),
            (&self.output_client, &self.output),
        ] {
            client
                .head_bucket()
                .bucket(&scope.bucket)
                .send()
                .await
                .map_err(|_| ServiceError::backend_unavailable())?;
        }
        Ok(())
    }
    async fn read(
        &self,
        scope: &ObjectScope,
        source: &ObjectRef,
        maximum_bytes: u64,
    ) -> Result<Vec<u8>, ServiceError> {
        if scope != &self.input || !scope.contains(source) {
            return Err(ServiceError::forbidden());
        }
        if source.size_bytes() > maximum_bytes {
            return Err(ServiceError::invalid_request(
                "input exceeds its byte limit",
            ));
        }
        let bytes = get(
            &self.input_client,
            &scope.bucket,
            source.object_key(),
            source.size_bytes(),
        )
        .await?
        .ok_or_else(ServiceError::not_found)?;
        verify(source, &bytes)?;
        Ok(bytes)
    }
    async fn lookup(
        &self,
        scope: &ObjectScope,
        identity: &CommitIdentity,
    ) -> Result<Option<StoredResult>, ServiceError> {
        self.output_scope(scope)?;
        let Some(bytes) = get(
            &self.output_client,
            &scope.bucket,
            &self.receipt_key(identity)?,
            65_536,
        )
        .await?
        else {
            return Ok(None);
        };
        let receipt: Receipt =
            serde_json::from_slice(&bytes).map_err(|_| ServiceError::internal())?;
        if receipt.fingerprint != identity.fingerprint {
            return Err(ServiceError::idempotency_conflict());
        }
        if receipt.schema_version != 1
            || !scope.contains(&receipt.object)
            || receipt.object.size_bytes() == 0
            || receipt.object.size_bytes() > self.maximum_output_bytes
            || receipt.records > self.maximum_records
            || receipt.object.media_type() != "application/json"
        {
            return Err(ServiceError::internal());
        }
        let manifest = get(
            &self.output_client,
            &scope.bucket,
            receipt.object.object_key(),
            receipt.object.size_bytes(),
        )
        .await?
        .ok_or_else(ServiceError::commit_unknown)?;
        verify(&receipt.object, &manifest)?;
        Ok(Some(StoredResult {
            object: receipt.object,
            records: receipt.records,
        }))
    }
    async fn commit(
        &self,
        scope: &ObjectScope,
        identity: &CommitIdentity,
        bytes: &[u8],
        records: u64,
    ) -> Result<ObjectRef, ServiceError> {
        self.output_scope(scope)?;
        let receipt_key = self.receipt_key(identity)?;
        if bytes.is_empty()
            || bytes.len() as u64 > self.maximum_output_bytes
            || records > self.maximum_records
        {
            return Err(ServiceError::internal());
        }
        let digest = ContentDigest::blake3(blake3::hash(bytes).to_hex().to_string())
            .map_err(|_| ServiceError::internal())?;
        let object = ObjectRef::immutable(
            &scope.store_id,
            &scope.bucket,
            format!("{}/blobs/{}.json", scope.prefix, digest.hex()),
            digest,
            bytes.len() as u64,
            "application/json",
        )
        .map_err(|_| ServiceError::internal())?;
        if let Some(stored) = self.lookup(scope, identity).await? {
            if stored.object != object || stored.records != records {
                return Err(ServiceError::idempotency_conflict());
            }
            return Ok(stored.object);
        }
        let put = self
            .output_client
            .put_object()
            .bucket(&scope.bucket)
            .key(object.object_key())
            .content_type("application/json")
            .if_none_match("*")
            .body(ByteStream::from(bytes.to_vec()))
            .send()
            .await;
        if put.is_err() {
            // Existing identical content or lost PUT ACK are both safe to reconcile.
            let saved = get(
                &self.output_client,
                &scope.bucket,
                object.object_key(),
                object.size_bytes(),
            )
            .await
            .map_err(|_| ServiceError::commit_unknown())?
            .ok_or_else(ServiceError::commit_unknown)?;
            verify(&object, &saved)?;
        }
        let receipt = Receipt {
            schema_version: 1,
            fingerprint: identity.fingerprint.clone(),
            object: object.clone(),
            records,
        };
        let put = self
            .output_client
            .put_object()
            .bucket(&scope.bucket)
            .key(receipt_key)
            .content_type("application/json")
            .if_none_match("*")
            .body(ByteStream::from(
                serde_json::to_vec(&receipt).map_err(|_| ServiceError::internal())?,
            ))
            .send()
            .await;
        if put.is_err() {
            // A concurrent winner must agree on BOTH the input fingerprint and
            // exact output. Never overwrite a committed result after a retry.
            let saved = self
                .lookup(scope, identity)
                .await?
                .ok_or_else(ServiceError::commit_unknown)?;
            if saved.object != object || saved.records != records {
                return Err(ServiceError::idempotency_conflict());
            }
        }
        Ok(object)
    }
}
