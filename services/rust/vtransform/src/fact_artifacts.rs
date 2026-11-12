//! Verified, bounded immutable object I/O using the binding's mounted resource.
use crate::config::SourceScope;
use anyhow::{Result, ensure};
use aws_credential_types::Credentials;
use aws_sdk_s3::{Client, config::BehaviorVersion, primitives::ByteStream};
use aws_types::region::Region;
use sact_runtime::MinioConnection;
use sha2::{Digest as _, Sha256};
use valle_core::objects::{ContentDigest, DigestAlgorithm, ObjectRef};

pub struct FactArtifacts {
    client: Client,
    input: SourceScope,
    provenance: Option<SourceScope>,
    output: SourceScope,
    maximum_input_bytes: u64,
}
impl FactArtifacts {
    pub fn new(
        connection: &MinioConnection,
        resource: &str,
        input: SourceScope,
        provenance: Option<SourceScope>,
        output: SourceScope,
        maximum_input_bytes: u64,
    ) -> Result<Self> {
        connection.validate(resource)?;
        let credentials = Credentials::new(
            connection.access_key_id.expose(),
            connection.secret_access_key.expose(),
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
            .endpoint_url(connection.endpoint.expose())
            .force_path_style(true)
            .build();
        Ok(Self {
            client: Client::from_conf(config),
            input,
            provenance,
            output,
            maximum_input_bytes,
        })
    }
    pub async fn check(&self) -> Result<()> {
        for scope in [&self.input, &self.output].into_iter().chain(&self.provenance) {
            self.client
                .head_bucket()
                .bucket(&scope.bucket)
                .send()
                .await?;
        }
        Ok(())
    }
    async fn get(&self, object: &ObjectRef, limit: u64) -> Result<Vec<u8>> {
        ensure!(
            object.size_bytes() <= limit,
            "fact artifact exceeds byte limit"
        );
        let mut response = self
            .client
            .get_object()
            .bucket(object.bucket())
            .key(object.object_key())
            .send()
            .await?;
        ensure!(
            response
                .content_length()
                .is_none_or(|v| v >= 0 && v as u64 <= limit),
            "fact artifact exceeds byte limit"
        );
        let mut bytes = Vec::new();
        while let Some(chunk) = response.body.try_next().await? {
            ensure!(
                (bytes.len() as u64).saturating_add(chunk.len() as u64) <= limit,
                "fact artifact exceeds byte limit"
            );
            bytes.extend_from_slice(&chunk);
        }
        let actual = match object.digest().algorithm() {
            DigestAlgorithm::Blake3 => blake3::hash(&bytes).to_hex().to_string(),
            DigestAlgorithm::Sha256 => format!("{:x}", Sha256::digest(&bytes)),
        };
        ensure!(
            bytes.len() as u64 == object.size_bytes() && actual == object.digest().hex(),
            "fact artifact digest mismatch"
        );
        Ok(bytes)
    }
    pub async fn read(&self, object: &ObjectRef) -> Result<Vec<u8>> {
        ensure!(self.input.contains(object), "fact input outside binding");
        self.get(object, self.maximum_input_bytes).await
    }
    pub async fn read_provenance(&self, object: &ObjectRef) -> Result<Vec<u8>> {
        ensure!(
            self.provenance.as_ref().is_some_and(|scope| scope.contains(object)),
            "fact provenance outside binding"
        );
        self.get(object, self.maximum_input_bytes).await
    }

    pub async fn publish(&self, bytes: &[u8]) -> Result<ObjectRef> {
        ensure!(
            !bytes.is_empty() && bytes.len() <= 16 * 1024 * 1024,
            "fact output exceeds byte limit"
        );
        let hex = blake3::hash(bytes).to_hex().to_string();
        let object = ObjectRef::immutable(
            &self.output.store_id,
            &self.output.bucket,
            format!("{}/blake3/{hex}.json", self.output.prefix),
            ContentDigest::blake3(hex)?,
            bytes.len() as u64,
            "application/json",
        )?;
        // Create-only, then read back even after an ambiguous write outcome.
        // The digest-verified existing object can reconcile a lost PUT reply.
        let put = self
            .client
            .put_object()
            .bucket(object.bucket())
            .key(object.object_key())
            .if_none_match("*")
            .content_type("application/json")
            .body(ByteStream::from(bytes.to_vec()))
            .send()
            .await;
        let stored = self.get(&object, 16 * 1024 * 1024).await;
        match (put, stored) {
            (_, Ok(actual)) if actual == bytes => Ok(object),
            _ => anyhow::bail!("fact artifact publication could not be verified"),
        }
    }
}
