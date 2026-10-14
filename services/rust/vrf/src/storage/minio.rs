use super::*;
use crate::config::ObjectScope;
use aws_credential_types::Credentials;
use aws_sdk_s3::{Client, config::BehaviorVersion, primitives::ByteStream};
use aws_types::region::Region;
use sact_runtime::MinioConnection;
use valle_core::objects::ContentDigest;
pub struct MinioStore {
    input: ObjectScope,
    output: ObjectScope,
    input_client: Client,
    output_client: Client,
}
fn client(c: &MinioConnection) -> anyhow::Result<Client> {
    c.validate("vrf")?;
    let credentials = Credentials::new(
        c.access_key_id.expose().clone(),
        c.secret_access_key.expose().clone(),
        c.session_token.as_ref().map(|t| t.expose().clone()),
        None,
        "valle-mounted-resource",
    );
    let config = aws_sdk_s3::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .credentials_provider(credentials)
        .region(Region::new(c.region.clone()))
        .endpoint_url(c.endpoint.expose().clone())
        .force_path_style(true)
        .build();
    Ok(Client::from_conf(config))
}
impl MinioStore {
    pub fn new(
        input: ObjectScope,
        output: ObjectScope,
        a: &MinioConnection,
        b: &MinioConnection,
    ) -> anyhow::Result<Self> {
        Ok(Self {
            input,
            output,
            input_client: client(a)?,
            output_client: client(b)?,
        })
    }
    fn key(&self, key: &str, kind: &str) -> Result<String, ServiceError> {
        if key.len() != 64 || !key.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(ServiceError::internal());
        }
        Ok(format!("{}/{kind}/{key}.json", self.output.prefix))
    }
    async fn get(
        c: &Client,
        scope: &ObjectScope,
        key: &str,
        limit: u64,
    ) -> Result<Option<Vec<u8>>, ServiceError> {
        let mut response = match c.get_object().bucket(&scope.bucket).key(key).send().await {
            Ok(r) => r,
            Err(e) if e.as_service_error().is_some_and(|e| e.is_no_such_key()) => return Ok(None),
            Err(_) => return Err(ServiceError::backend_unavailable()),
        };
        if response
            .content_length()
            .is_some_and(|v| v < 0 || v as u64 > limit)
        {
            return Err(ServiceError::invalid_request(
                "stored object exceeds byte limit",
            ));
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .body
            .try_next()
            .await
            .map_err(|_| ServiceError::backend_unavailable())?
        {
            if bytes.len() as u64 + chunk.len() as u64 > limit {
                return Err(ServiceError::invalid_request(
                    "stored object exceeds byte limit",
                ));
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(Some(bytes))
    }
    async fn create(&self, key: &str, bytes: &[u8], media: &str) -> Result<bool, ServiceError> {
        match self
            .output_client
            .put_object()
            .bucket(&self.output.bucket)
            .key(key)
            .if_none_match("*")
            .content_type(media)
            .body(ByteStream::from(bytes.to_vec()))
            .send()
            .await
        {
            Ok(_) => Ok(true),
            Err(e) if e.raw_response().is_some_and(|r| r.status().as_u16() == 412) => Ok(false),
            Err(_) => Err(ServiceError::backend_unavailable()),
        }
    }
}
#[async_trait]
impl CaptureStore for MinioStore {
    async fn check(&self) -> Result<(), ServiceError> {
        self.input_client
            .head_bucket()
            .bucket(&self.input.bucket)
            .send()
            .await
            .map_err(|_| ServiceError::backend_unavailable())?;
        self.output_client
            .head_bucket()
            .bucket(&self.output.bucket)
            .send()
            .await
            .map_err(|_| ServiceError::backend_unavailable())?;
        Ok(())
    }
    async fn read_request(&self, source: &ObjectRef) -> Result<Vec<u8>, ServiceError> {
        if !self.input.contains(source) || source.size_bytes() > 65536 {
            return Err(ServiceError::forbidden());
        }
        Self::get(&self.input_client, &self.input, source.object_key(), 65536)
            .await?
            .ok_or_else(ServiceError::not_found)
    }
    async fn receipt(&self, key: &str) -> Result<Option<Receipt>, ServiceError> {
        Self::get(
            &self.output_client,
            &self.output,
            &self.key(key, "receipts")?,
            262144,
        )
        .await?
        .map(|b| serde_json::from_slice(&b).map_err(|_| ServiceError::internal()))
        .transpose()
    }
    async fn reserve(&self, key: &str, fingerprint: &str) -> Result<bool, ServiceError> {
        let bytes = serde_json::to_vec(&Reservation {
            fingerprint: fingerprint.into(),
        })
        .map_err(|_| ServiceError::internal())?;
        self.create(&self.key(key, "reservations")?, &bytes, "application/json")
            .await
    }
    async fn reservation(&self, key: &str) -> Result<Option<Reservation>, ServiceError> {
        Self::get(
            &self.output_client,
            &self.output,
            &self.key(key, "reservations")?,
            4096,
        )
        .await?
        .map(|b| serde_json::from_slice(&b).map_err(|_| ServiceError::internal()))
        .transpose()
    }
    async fn put(&self, bytes: &[u8], media_type: &str) -> Result<ObjectRef, ServiceError> {
        if bytes.is_empty() || bytes.len() > vact_rf::MAX_IQ_BYTES {
            return Err(ServiceError::invalid_request("output byte limit"));
        }
        let digest = blake3::hash(bytes).to_hex().to_string();
        let key = format!("{}/objects/{digest}", self.output.prefix);
        if !self.create(&key, bytes, media_type).await? {
            let old = Self::get(&self.output_client, &self.output, &key, bytes.len() as u64)
                .await?
                .ok_or_else(ServiceError::backend_unavailable)?;
            if old != bytes {
                return Err(ServiceError::internal());
            }
        }
        ObjectRef::immutable(
            &self.output.store_id,
            &self.output.bucket,
            key,
            ContentDigest::blake3(digest).map_err(|_| ServiceError::internal())?,
            bytes.len() as u64,
            media_type,
        )
        .map_err(|_| ServiceError::internal())
    }
    async fn commit(&self, key: &str, receipt: &Receipt) -> Result<(), ServiceError> {
        let bytes = serde_json::to_vec(receipt).map_err(|_| ServiceError::internal())?;
        if !self
            .create(&self.key(key, "receipts")?, &bytes, "application/json")
            .await?
        {
            return Err(ServiceError::idempotency_conflict());
        }
        Ok(())
    }
}
