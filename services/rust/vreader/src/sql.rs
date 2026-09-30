//! One pinned query and one page format, with separate ClickHouse/PostgreSQL transports.
use std::{str::FromStr, time::Duration};

use async_trait::async_trait;
use aws_credential_types::Credentials;
use aws_sdk_s3::{
    Client as S3Client, config::BehaviorVersion, presigning::PresigningConfig,
    primitives::ByteStream,
};
use aws_types::region::Region;
use chrono::Utc;
use sact_runtime::{ClickhouseConnection, MinioConnection, PostgresConnection};
use serde_json::Value;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use uuid::Uuid;
use valle_core::objects::{ContentDigest, ObjectRef};

use crate::{
    BackendFailure, BackendRead, BackendSource, DownloadRequest, PageStore, PresignedDownload,
    ReadBackend, ReadContext, ReadInput, ReadOutput, ReadRequest, ReaderBinding,
};

const MAX_ROWS: u64 = 100;
const MAX_OFFSET: u64 = 100_000;
const MAX_PAGE_BYTES: u64 = 1_048_576;

enum Engine {
    Clickhouse {
        http: reqwest::Client,
        endpoint: sact_runtime::Secret<String>,
        username: sact_runtime::Secret<String>,
        password: Option<sact_runtime::Secret<String>>,
        database: String,
    },
    Postgres {
        pool: sqlx::PgPool,
        schema: String,
    },
}

pub struct SqlReadBackend {
    source: BackendSource,
    engine: Engine,
    pages: PageSink,
}
impl SqlReadBackend {
    pub fn clickhouse(
        source: &BackendSource,
        connection: &ClickhouseConnection,
        page_connection: &MinioConnection,
    ) -> anyhow::Result<Self> {
        let BackendSource::Clickhouse {
            connection_id,
            database,
            page_store,
            ..
        } = source
        else {
            anyhow::bail!("ClickHouse binding required")
        };
        source.validate()?;
        connection.validate(connection_id)?;
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()?;
        Ok(Self {
            source: source.clone(),
            engine: Engine::Clickhouse {
                http,
                endpoint: connection.endpoint.clone(),
                username: connection.username.clone(),
                password: connection.password.clone(),
                database: database.clone(),
            },
            pages: PageSink::new(page_store, page_connection)?,
        })
    }
    pub fn postgres(
        source: &BackendSource,
        connection: &PostgresConnection,
        page_connection: &MinioConnection,
    ) -> anyhow::Result<Self> {
        let BackendSource::Postgres {
            connection_id,
            schema,
            page_store,
            ..
        } = source
        else {
            anyhow::bail!("PostgreSQL binding required")
        };
        source.validate()?;
        connection.validate(connection_id)?;
        let options = PgConnectOptions::from_str(connection.url.expose())
            .map_err(|_| anyhow::anyhow!("invalid PostgreSQL connection URL"))?;
        let pool = PgPoolOptions::new()
            .max_connections(4)
            .acquire_timeout(Duration::from_secs(10))
            .connect_lazy_with(options);
        Ok(Self {
            source: source.clone(),
            engine: Engine::Postgres {
                pool,
                schema: schema.clone(),
            },
            pages: PageSink::new(page_store, page_connection)?,
        })
    }
    async fn query(
        &self,
        address: &str,
        limit: u64,
        offset: u64,
        max_bytes: u64,
    ) -> Result<Vec<Value>, BackendFailure> {
        match &self.engine {
            Engine::Clickhouse {
                http,
                endpoint,
                username,
                password,
                database,
            } => {
                // Identifiers come only from a validated binding. Values are ClickHouse
                // typed parameters, never interpolated into the SQL statement.
                let statement = format!(
                    "SELECT * FROM (SELECT * FROM {database}.facts WHERE subject_id = {{address:String}} OR object_id = {{address:String}} ORDER BY observed_at DESC, fact_id DESC LIMIT 1 BY fact_id) ORDER BY observed_at DESC, fact_id DESC LIMIT {limit} OFFSET {offset} FORMAT JSONEachRow"
                );
                let mut request = http
                    .post(endpoint.expose())
                    .query(&[("param_address", address)])
                    .header("X-ClickHouse-User", username.expose())
                    .body(statement);
                if let Some(password) = password {
                    request = request.header("X-ClickHouse-Key", password.expose());
                }
                let mut response = request
                    .send()
                    .await
                    .map_err(|_| unavailable("clickhouse query failed"))?;
                if !response.status().is_success() {
                    return Err(unavailable("clickhouse query failed"));
                }
                let mut bytes = Vec::new();
                while let Some(chunk) = response
                    .chunk()
                    .await
                    .map_err(|_| unavailable("clickhouse response failed"))?
                {
                    if (bytes.len() as u64).saturating_add(chunk.len() as u64) > max_bytes {
                        return Err(too_large());
                    }
                    bytes.extend_from_slice(&chunk);
                }
                let mut rows = Vec::new();
                for line in bytes

                    .split(|byte| *byte == b'\n')
                    .filter(|line| !line.is_empty())
                {
                    let row: Value = serde_json::from_slice(line).map_err(|_| invalid_result())?;
                    if !row.is_object() {
                        return Err(invalid_result());
                    }
                    rows.push(row);
                    if rows.len() as u64 > limit {
                        return Err(invalid_result());
                    }
                }
                Ok(rows)
            }
            Engine::Postgres { pool, schema } => {
                let statement = format!(
                    "SELECT CASE WHEN octet_length(document) > $4 THEN NULL ELSE document END FROM (SELECT row_to_json(f)::text AS document FROM (SELECT DISTINCT ON (fact_id) * FROM {schema}.facts WHERE subject_id = $1 OR object_id = $1 ORDER BY fact_id, observed_at DESC) f ORDER BY observed_at DESC, fact_id DESC LIMIT $2 OFFSET $3) bounded"
                );
                let records: Vec<Option<String>> = sqlx::query_scalar(&statement)
                    .bind(address)
                    .bind(limit as i64)
                    .bind(offset as i64)
                    .bind(max_bytes as i64)
                    .fetch_all(pool)
                    .await
                    .map_err(|_| unavailable("postgres query failed"))?;
                let mut size = 0u64;
                let mut rows = Vec::with_capacity(records.len());
                for record in records {
                    let record = record.ok_or_else(too_large)?;
                    size = size.saturating_add(record.len() as u64);
                    if size > max_bytes {
                        return Err(too_large());
                    }
                    let row: Value = serde_json::from_str(&record).map_err(|_| invalid_result())?;
                    if !row.is_object() {
                        return Err(invalid_result());
                    }
                    rows.push(row);
                }
                Ok(rows)
            }
        }
    }
}
fn unavailable(message: &'static str) -> BackendFailure {
    BackendFailure::retryable("sql_unavailable", message)
}
fn invalid_result() -> BackendFailure {
    BackendFailure::terminal("invalid_sql_result", "database returned an invalid page")
}
fn too_large() -> BackendFailure {
    BackendFailure::terminal(
        "result_too_large",
        "SQL page exceeds its configured byte limit",
    )
}

#[async_trait]
impl ReadBackend for SqlReadBackend {
    fn kind(&self) -> &'static str {
        match self.engine {
            Engine::Clickhouse { .. } => "clickhouse",
            Engine::Postgres { .. } => "postgres",
        }
    }
    async fn probe(&self) -> Result<(), BackendFailure> {
        match &self.engine {
            Engine::Clickhouse {
                http,
                endpoint,
                username,
                password,
                database,
            } => {
                let statement = format!("SELECT 1 FROM {database}.facts LIMIT 0");
                let mut request = http
                    .post(endpoint.expose())
                    .header("X-ClickHouse-User", username.expose())
                    .body(statement);
                if let Some(password) = password {
                    request = request.header("X-ClickHouse-Key", password.expose());
                }
                let response = request
                    .send()
                    .await
                    .map_err(|_| unavailable("clickhouse probe failed"))?;
                if !response.status().is_success() {
                    return Err(unavailable("clickhouse probe failed"));
                }
            }
            Engine::Postgres { pool, schema } => {
                sqlx::query(&format!("SELECT 1 FROM {schema}.facts LIMIT 0"))
                    .execute(pool)
                    .await
                    .map_err(|_| unavailable("postgres probe failed"))?;
            }
        }
        self.pages.probe().await
    }
    async fn read(
        &self,
        _context: &ReadContext,
        _read_id: Uuid,
        request: &ReadRequest,
        binding: &ReaderBinding,
    ) -> Result<BackendRead, BackendFailure> {
        if binding.backend != self.source {
            return Err(BackendFailure::terminal(
                "forbidden_sql_binding",
                "SQL backend does not match the pinned binding",
            ));
        }
        let ReadInput::Query { parameters } = &request.input else {
            return Err(BackendFailure::terminal(
                "unsupported_read_kind",
                "SQL bindings accept queries only",
            ));
        };
        let Some(address) = parameters.get("address") else {
            return Err(BackendFailure::terminal(
                "invalid_sql_parameters",
                "address is required",
            ));
        };
        let crate::ScalarValue::Text(address) = address else {
            return Err(BackendFailure::terminal(
                "invalid_sql_parameters",
                "address must be text",
            ));
        };
        if parameters.len() != 1
            || address.is_empty()
            || address.len() > 128
            || address.chars().any(char::is_control)
        {
            return Err(BackendFailure::terminal(
                "invalid_sql_parameters",
                "expected one bounded address parameter",
            ));
        }
        let limit = request
            .maximum_rows
            .unwrap_or(MAX_ROWS)
            .min(binding.maximum_rows.unwrap_or(MAX_ROWS));
        if limit == 0 || limit > MAX_ROWS {
            return Err(BackendFailure::terminal(
                "invalid_sql_limit",
                "SQL pages allow at most 100 rows",
            ));
        }
        let offset = request
            .cursor
            .as_deref()
            .unwrap_or("0")
            .parse::<u64>()
            .map_err(|_| {
                BackendFailure::terminal("invalid_sql_cursor", "cursor must be a page offset")
            })?;
        if offset > MAX_OFFSET {
            return Err(BackendFailure::terminal(
                "invalid_sql_cursor",
                "page offset exceeds the configured limit",
            ));
        }
        let max_bytes = binding.maximum_result_bytes.min(MAX_PAGE_BYTES);
        let mut rows = self.query(address, limit + 1, offset, max_bytes).await?;
        let next_cursor = if rows.len() as u64 > limit {
            rows.truncate(limit as usize);
            Some((offset + limit).to_string())
        } else {
            None
        };
        let page = serde_json::to_vec(&serde_json::json!({"schema_version":1,"query_id":"facts-for-address-v1","rows":rows,"next_cursor":next_cursor}))
            .map_err(|_| invalid_result())?;
        if page.len() as u64 > max_bytes {
            return Err(too_large());
        }
        let object = self.pages.put(&page).await?;
        Ok(BackendRead {
            output: ReadOutput::Page {
                object,
                rows: rows.len() as u64,
                next_cursor,
            },
        })
    }
    async fn presign_download(
        &self,
        _context: &ReadContext,
        _read_id: Uuid,
        request: &DownloadRequest,
        binding: &ReaderBinding,
    ) -> Result<PresignedDownload, BackendFailure> {
        if binding.backend != self.source {
            return Err(BackendFailure::terminal(
                "forbidden_sql_binding",
                "SQL backend does not match the pinned binding",
            ));
        }
        self.pages
            .presign(
                &request.object,
                binding.maximum_result_bytes.min(MAX_PAGE_BYTES),
            )
            .await
    }
}

struct PageSink {
    client: S3Client,
    route: PageStore,
}
impl PageSink {
    fn new(route: &PageStore, connection: &MinioConnection) -> anyhow::Result<Self> {
        route.validate()?;
        connection.validate(&route.connection_id)?;
        let credentials = Credentials::new(
            connection.access_key_id.expose().clone(),
            connection.secret_access_key.expose().clone(),
            connection
                .session_token
                .as_ref()
                .map(|token| token.expose().clone()),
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
        Ok(Self {
            client: S3Client::from_conf(config),
            route: route.clone(),
        })
    }
    async fn probe(&self) -> Result<(), BackendFailure> {
        self.client
            .head_bucket()
            .bucket(&self.route.bucket)
            .send()
            .await
            .map_err(|_| unavailable("page store probe failed"))?;
        Ok(())
    }
    async fn put(&self, bytes: &[u8]) -> Result<ObjectRef, BackendFailure> {
        let digest = ContentDigest::blake3(blake3::hash(bytes).to_hex().to_string())
            .map_err(|_| invalid_result())?;
        let key = format!("{}/{}", self.route.prefix, digest.hex());
        let object = ObjectRef::immutable(
            &self.route.store_id,
            &self.route.bucket,
            key.clone(),
            digest,
            bytes.len() as u64,
            "application/json",
        )
        .map_err(|_| invalid_result())?;
        let put = self
            .client
            .put_object()
            .bucket(&self.route.bucket)
            .key(&key)
            .content_type("application/json")
            .metadata("blake3", object.digest().hex())
            .if_none_match("*")
            .body(ByteStream::from(bytes.to_vec()))
            .send()
            .await;
        if put.is_err() {
            let existing = self
                .client
                .get_object()
                .bucket(&self.route.bucket)
                .key(&key)
                .send()
                .await
                .map_err(|_| unavailable("page commit status unknown"))?;
            if existing
                .content_length()
                .is_some_and(|len| len < 0 || len as u64 != bytes.len() as u64)
            {
                return Err(invalid_result());
            }
            let mut body = existing.body;
            let mut saved = Vec::new();
            while let Some(chunk) = body
                .try_next()
                .await
                .map_err(|_| unavailable("page reconciliation failed"))?
            {
                if saved.len().saturating_add(chunk.len()) > bytes.len() {
                    return Err(invalid_result());
                }
                saved.extend_from_slice(&chunk);
            }
            if saved != bytes {
                return Err(invalid_result());
            }
        }
        Ok(object)
    }
    async fn presign(
        &self,
        object: &ObjectRef,
        maximum_bytes: u64,
    ) -> Result<PresignedDownload, BackendFailure> {
        if object.store_id() != self.route.store_id
            || object.bucket() != self.route.bucket
            || object.object_key() != format!("{}/{}", self.route.prefix, object.digest().hex())
            || object.media_type() != "application/json"
            || object.size_bytes() == 0
            || object.size_bytes() > maximum_bytes
        {
            return Err(BackendFailure::terminal(
                "forbidden_object_route",
                "page is outside the pinned result route",
            ));
        }
        let head = self
            .client
            .head_object()
            .bucket(&self.route.bucket)
            .key(object.object_key())
            .send()
            .await
            .map_err(|_| unavailable("page verification failed"))?;
        if head.content_length() != Some(object.size_bytes() as i64)
            || head
                .metadata()
                .and_then(|m| m.get("blake3"))
                .map(String::as_str)
                != Some(object.digest().hex())
        {
            return Err(invalid_result());
        }
        let config =
            PresigningConfig::expires_in(Duration::from_secs(900)).map_err(|_| invalid_result())?;
        let signed = self
            .client
            .get_object()
            .bucket(&self.route.bucket)
            .key(object.object_key())
            .presigned(config)
            .await
            .map_err(|_| unavailable("page signing failed"))?;
        Ok(PresignedDownload {
            object: object.clone(),
            url: signed.uri().to_owned(),
            required_headers: signed
                .headers()
                .map(|(name, value)| (name.to_owned(), value.to_owned()))
                .collect(),
            expires_at: Utc::now() + chrono::Duration::seconds(900),
        })
    }
}
