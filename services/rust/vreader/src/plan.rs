use std::collections::BTreeMap;

use sact_runtime::{ConnectionRequirement, ProgressDetail, ResourceKind};
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use valle_core::components::ContractId;

use crate::{ReaderError, model::validate_token};

pub const READER_PLAN_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReaderPlan {
    pub schema_version: u32,
    pub deployment_id: Uuid,
    pub reader_id: String,
    /// Ceiling on progress detail, taken from the runtime `progress` block of
    /// the configuration file rather than from the plan itself.
    #[serde(default)]
    pub progress: ProgressDetail,
    pub bindings: BTreeMap<String, ReaderBinding>,
}

impl ReaderPlan {
    pub fn validate(&self) -> Result<(), ReaderError> {
        if self.schema_version != READER_PLAN_SCHEMA_VERSION {
            return Err(ReaderError::Invalid(format!(
                "reader plan schema version {} is unsupported",
                self.schema_version
            )));
        }
        validate_token("reader_id", &self.reader_id)?;
        if self.bindings.is_empty() {
            return Err(ReaderError::Invalid(
                "reader plan must contain at least one binding".into(),
            ));
        }
        for (binding_id, binding) in &self.bindings {
            validate_token("binding_id", binding_id)?;
            binding.validate()?;
        }
        Ok(())
    }

    pub fn binding(&self, binding_id: &str) -> Result<&ReaderBinding, ReaderError> {
        self.bindings.get(binding_id).ok_or(ReaderError::Forbidden)
    }

    pub fn summary(&self) -> ReaderPlanSummary {
        let mut backend_counts = BTreeMap::new();
        for binding in self.bindings.values() {
            *backend_counts
                .entry(binding.backend.kind().to_owned())
                .or_insert(0) += 1;
        }
        ReaderPlanSummary {
            schema_version: self.schema_version,
            deployment_id: self.deployment_id,
            reader_id: self.reader_id.clone(),
            binding_count: self.bindings.len(),
            backend_counts,
            progress: self.progress,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReaderBinding {
    pub contract: ContractId,
    pub maximum_result_bytes: u64,
    pub maximum_rows: Option<u64>,
    pub backend: BackendSource,
}

impl ReaderBinding {
    pub fn validate(&self) -> Result<(), ReaderError> {
        if self.maximum_result_bytes == 0 {
            return Err(ReaderError::Invalid(
                "maximum_result_bytes must be positive".into(),
            ));
        }
        if self.maximum_rows == Some(0) {
            return Err(ReaderError::Invalid(
                "maximum_rows must be positive when supplied".into(),
            ));
        }
        self.backend.validate()
    }
}

/// Immutable location for a bounded SQL result page. Credentials remain in
/// the separately mounted MinIO resource.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PageStore {
    pub connection_id: String,
    pub store_id: String,
    pub bucket: String,
    pub prefix: String,
}
impl PageStore {
    pub fn validate(&self) -> Result<(), ReaderError> {
        validate_token("page store connection_id", &self.connection_id)?;
        validate_token("page store store_id", &self.store_id)?;
        validate_token("page store bucket", &self.bucket)?;
        validate_prefix("page store prefix", &self.prefix)
    }
    pub fn connection(&self) -> ConnectionRequirement {
        ConnectionRequirement::new(&self.connection_id, ResourceKind::Minio)
    }
}

fn validate_query_id(query_id: &str) -> Result<(), ReaderError> {
    if query_id != "facts-for-address-v1" {
        return Err(ReaderError::Invalid("unsupported SQL query_id".into()));
    }
    Ok(())
}

/// Trusted source selected by the deployment plan, never by a request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum BackendSource {
    Minio {
        connection_id: String,
        store_id: String,
        bucket: String,
        prefix: String,
        allow_presigned_download: bool,
        #[serde(default = "default_presigned_url_seconds")]
        presigned_url_seconds: u64,
    },
    Clickhouse {
        connection_id: String,
        database: String,
        query_id: String,
        page_store: PageStore,
    },
    Postgres {
        connection_id: String,
        schema: String,
        query_id: String,
        page_store: PageStore,
    },
}

impl BackendSource {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Minio { .. } => "minio",
            Self::Clickhouse { .. } => "clickhouse",
            Self::Postgres { .. } => "postgres",
        }
    }

    /// The resource this source resolves through, and the kind of backend the
    /// configuration expects to find there.
    pub fn page_store(&self) -> Option<&PageStore> {
        match self {
            Self::Clickhouse { page_store, .. } | Self::Postgres { page_store, .. } => {
                Some(page_store)
            }
            Self::Minio { .. } => None,
        }
    }

    pub fn connection(&self) -> ConnectionRequirement {
        let (connection_id, kind) = match self {
            Self::Minio { connection_id, .. } => (connection_id, ResourceKind::Minio),
            Self::Clickhouse { connection_id, .. } => (connection_id, ResourceKind::Clickhouse),
            Self::Postgres { connection_id, .. } => (connection_id, ResourceKind::Postgres),
        };
        ConnectionRequirement::new(connection_id, kind)
    }

    pub fn validate(&self) -> Result<(), ReaderError> {
        match self {
            Self::Minio {
                connection_id,
                store_id,
                bucket,
                prefix,
                presigned_url_seconds,
                ..
            } => {
                validate_token("MinIO connection_id", connection_id)?;
                validate_token("MinIO store_id", store_id)?;
                validate_token("MinIO bucket", bucket)?;
                validate_prefix("MinIO prefix", prefix)?;
                if !(60..=3_600).contains(presigned_url_seconds) {
                    return Err(ReaderError::Invalid(
                        "MinIO presigned_url_seconds must be between 60 and 3600".into(),
                    ));
                }
                Ok(())
            }
            Self::Clickhouse {
                connection_id,
                database,
                query_id,
                page_store,
            } => {
                validate_token("ClickHouse connection_id", connection_id)?;
                validate_sql_identifier("ClickHouse database", database)?;
                validate_query_id(query_id)?;
                page_store.validate()
            }
            Self::Postgres {
                connection_id,
                schema,
                query_id,
                page_store,
            } => {
                validate_token("PostgreSQL connection_id", connection_id)?;
                validate_sql_identifier("PostgreSQL schema", schema)?;
                validate_query_id(query_id)?;
                page_store.validate()
            }
        }
    }
}

const fn default_presigned_url_seconds() -> u64 {
    900
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReaderPlanSummary {
    pub schema_version: u32,
    pub deployment_id: Uuid,
    pub reader_id: String,
    pub binding_count: usize,
    pub backend_counts: BTreeMap<String, usize>,
    pub progress: ProgressDetail,
}

fn validate_prefix(label: &str, value: &str) -> Result<(), ReaderError> {
    if value.is_empty()
        || value.starts_with('/')
        || value.ends_with('/')
        || value.contains('\\')
        || value.contains("://")
        || value
            .split('/')
            .any(|segment| matches!(segment, "" | "." | ".."))
    {
        return Err(ReaderError::Invalid(format!("{label} is unsafe")));
    }
    for segment in value.split('/') {
        validate_token(label, segment)?;
    }
    Ok(())
}

fn validate_sql_identifier(label: &str, value: &str) -> Result<(), ReaderError> {
    if value.is_empty()
        || value.len() > 63
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        || value.as_bytes().first().is_some_and(u8::is_ascii_digit)
    {
        return Err(ReaderError::Invalid(format!(
            "{label} must be an unquoted SQL identifier"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reader_plan_requires_a_pinned_binding() {
        let plan = ReaderPlan {
            schema_version: READER_PLAN_SCHEMA_VERSION,
            deployment_id: Uuid::nil(),
            reader_id: "reader".into(),
            progress: ProgressDetail::Disabled,
            bindings: BTreeMap::new(),
        };
        assert!(plan.validate().is_err());
    }

    #[test]
    fn unsafe_minio_prefix_is_rejected() {
        let source = BackendSource::Minio {
            connection_id: "primary".into(),
            store_id: "primary".into(),
            bucket: "documents".into(),
            prefix: "../private".into(),
            allow_presigned_download: true,
            presigned_url_seconds: 900,
        };
        assert!(source.validate().is_err());
    }
}
