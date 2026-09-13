use std::collections::BTreeMap;

use sact_runtime::{ConnectionRequirement, ProgressDetail, ResourceKind};
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use valle_core::components::ContractId;

use crate::{WriterError, model::validate_token};

pub const WRITER_PLAN_SCHEMA_VERSION: u32 = 1;

/// Immutable, Valled-pinned authority for one Vwriter deployment.
///
/// Connection IDs are resolved from the runtime environment. Passwords,
/// endpoints, and bearer tokens must never be embedded in this plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WriterPlan {
    pub schema_version: u32,
    pub deployment_id: Uuid,
    pub writer_id: String,
    pub lease_seconds: u64,
    pub maximum_attempts: u32,
    /// Ceiling on progress detail, taken from the runtime `progress` block of
    /// the configuration file rather than from the plan itself.
    #[serde(default)]
    pub progress: ProgressDetail,
    pub upload: Option<ObjectUploadBinding>,
    pub bindings: BTreeMap<String, WriterBinding>,
}

impl WriterPlan {
    pub fn validate(&self) -> Result<(), WriterError> {
        if self.schema_version != WRITER_PLAN_SCHEMA_VERSION {
            return Err(WriterError::Invalid(format!(
                "writer plan schema version {} is unsupported",
                self.schema_version
            )));
        }
        validate_token("writer_id", &self.writer_id)?;
        if !(15..=3600).contains(&self.lease_seconds) {
            return Err(WriterError::Invalid(
                "lease_seconds must be between 15 and 3600".into(),
            ));
        }
        if !(1..=100).contains(&self.maximum_attempts) {
            return Err(WriterError::Invalid(
                "maximum_attempts must be between 1 and 100".into(),
            ));
        }
        if self.upload.is_none() && self.bindings.is_empty() {
            return Err(WriterError::Invalid(
                "writer plan must configure an upload or batch binding".into(),
            ));
        }
        if let Some(upload) = &self.upload {
            upload.validate()?;
        }
        for (binding_id, binding) in &self.bindings {
            validate_token("binding_id", binding_id)?;
            binding.validate()?;
        }
        Ok(())
    }

    pub fn binding(&self, binding_id: &str) -> Result<&WriterBinding, WriterError> {
        self.bindings.get(binding_id).ok_or(WriterError::Forbidden)
    }

    pub fn summary(&self) -> WriterPlanSummary {
        let mut backend_counts = BTreeMap::new();
        for binding in self.bindings.values() {
            *backend_counts
                .entry(binding.backend.kind().to_owned())
                .or_insert(0) += 1;
        }
        WriterPlanSummary {
            schema_version: self.schema_version,
            deployment_id: self.deployment_id,
            writer_id: self.writer_id.clone(),
            accepts_uploads: self.upload.is_some(),
            binding_count: self.bindings.len(),
            backend_counts,
            progress: self.progress,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectUploadBinding {
    pub connection_id: String,
    pub store_id: String,
    pub bucket: String,
    pub quarantine_prefix: String,
    pub immutable_prefix: String,
    pub maximum_bytes: u64,
    pub part_bytes: u64,
    /// Lifetime of a presigned part URL. Short enough that a leaked URL expires
    /// before it is useful, long enough for a slow client to finish one part.
    #[serde(default = "default_presigned_url_seconds")]
    pub presigned_url_seconds: u64,
    /// Lifetime of the durable multipart session. This is deliberately longer
    /// than a single part URL: a client can ask for a fresh URL without
    /// restarting a large upload.
    #[serde(default = "default_session_seconds")]
    pub session_seconds: u64,
}

const fn default_presigned_url_seconds() -> u64 {
    900
}

const fn default_session_seconds() -> u64 {
    86_400
}

impl ObjectUploadBinding {
    pub fn connection(&self) -> ConnectionRequirement {
        ConnectionRequirement::new(&self.connection_id, ResourceKind::Minio)
    }

    pub fn validate(&self) -> Result<(), WriterError> {
        validate_token("upload connection_id", &self.connection_id)?;
        validate_token("upload store_id", &self.store_id)?;
        validate_token("upload bucket", &self.bucket)?;
        validate_prefix("quarantine_prefix", &self.quarantine_prefix)?;
        validate_prefix("immutable_prefix", &self.immutable_prefix)?;
        if self.quarantine_prefix == self.immutable_prefix {
            return Err(WriterError::Invalid(
                "quarantine and immutable prefixes must be different".into(),
            ));
        }
        if self.maximum_bytes == 0 {
            return Err(WriterError::Invalid(
                "upload maximum_bytes must be positive".into(),
            ));
        }
        const MIN_PART_BYTES: u64 = 5 * 1024 * 1024;
        const MAX_PART_BYTES: u64 = 5 * 1024 * 1024 * 1024;
        if !(MIN_PART_BYTES..=MAX_PART_BYTES).contains(&self.part_bytes) {
            return Err(WriterError::Invalid(
                "upload part_bytes must be between 5 MiB and 5 GiB".into(),
            ));
        }
        if self.part_bytes > self.maximum_bytes {
            return Err(WriterError::Invalid(
                "upload part_bytes cannot exceed maximum_bytes".into(),
            ));
        }
        if !(60..=3_600).contains(&self.presigned_url_seconds) {
            return Err(WriterError::Invalid(
                "upload presigned_url_seconds must be between 60 and 3600".into(),
            ));
        }
        if !(900..=604_800).contains(&self.session_seconds) {
            return Err(WriterError::Invalid(
                "upload session_seconds must be between 15 minutes and 7 days".into(),
            ));
        }
        if self.session_seconds < self.presigned_url_seconds {
            return Err(WriterError::Invalid(
                "upload session_seconds cannot be shorter than presigned_url_seconds".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WriterBinding {
    pub contract: ContractId,
    pub maximum_batch_bytes: u64,
    pub backend: BackendTarget,
}

impl WriterBinding {
    pub fn validate(&self) -> Result<(), WriterError> {
        if self.maximum_batch_bytes == 0 {
            return Err(WriterError::Invalid(
                "maximum_batch_bytes must be positive".into(),
            ));
        }
        self.backend.validate()
    }
}

/// Trusted destination resolved from a deployment-pinned binding.
///
/// A BatchWrite names only the binding. It cannot provide a table, bucket,
/// connection, or transform and therefore cannot widen its own authority.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum BackendTarget {
    Minio {
        connection_id: String,
        store_id: String,
        bucket: String,
        prefix: String,
    },
    Clickhouse {
        connection_id: String,
        database: String,
        table: String,
        transform_id: Option<String>,
    },
    Postgres {
        connection_id: String,
        schema: String,
        table: String,
    },
}

impl BackendTarget {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Minio { .. } => "minio",
            Self::Clickhouse { .. } => "clickhouse",
            Self::Postgres { .. } => "postgres",
        }
    }

    /// The resource this target resolves through, and the kind of backend the
    /// configuration expects to find there.
    pub fn connection(&self) -> ConnectionRequirement {
        let (connection_id, kind) = match self {
            Self::Minio { connection_id, .. } => (connection_id, ResourceKind::Minio),
            Self::Clickhouse { connection_id, .. } => (connection_id, ResourceKind::Clickhouse),
            Self::Postgres { connection_id, .. } => (connection_id, ResourceKind::Postgres),
        };
        ConnectionRequirement::new(connection_id, kind)
    }

    pub fn validate(&self) -> Result<(), WriterError> {
        match self {
            Self::Minio {
                connection_id,
                store_id,
                bucket,
                prefix,
            } => {
                validate_token("MinIO connection_id", connection_id)?;
                validate_token("MinIO store_id", store_id)?;
                validate_token("MinIO bucket", bucket)?;
                validate_prefix("MinIO prefix", prefix)
            }
            Self::Clickhouse {
                connection_id,
                database,
                table,
                transform_id,
            } => {
                validate_token("ClickHouse connection_id", connection_id)?;
                validate_sql_identifier("ClickHouse database", database)?;
                validate_sql_identifier("ClickHouse table", table)?;
                if let Some(transform_id) = transform_id {
                    validate_token("ClickHouse transform_id", transform_id)?;
                }
                Ok(())
            }
            Self::Postgres {
                connection_id,
                schema,
                table,
            } => {
                validate_token("PostgreSQL connection_id", connection_id)?;
                validate_sql_identifier("PostgreSQL schema", schema)?;
                validate_sql_identifier("PostgreSQL table", table)
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct WriterPlanSummary {
    pub schema_version: u32,
    pub deployment_id: Uuid,
    pub writer_id: String,
    pub accepts_uploads: bool,
    pub binding_count: usize,
    pub backend_counts: BTreeMap<String, usize>,
    pub progress: ProgressDetail,
}

fn validate_prefix(label: &str, value: &str) -> Result<(), WriterError> {
    if value.is_empty()
        || value.starts_with('/')
        || value.ends_with('/')
        || value.contains('\\')
        || value.contains("://")
        || value
            .split('/')
            .any(|segment| matches!(segment, "" | "." | ".."))
    {
        return Err(WriterError::Invalid(format!("{label} is unsafe")));
    }
    for segment in value.split('/') {
        validate_token(label, segment)?;
    }
    Ok(())
}

fn validate_sql_identifier(label: &str, value: &str) -> Result<(), WriterError> {
    if value.is_empty()
        || value.len() > 63
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        || value.as_bytes().first().is_some_and(u8::is_ascii_digit)
    {
        return Err(WriterError::Invalid(format!(
            "{label} must be an unquoted SQL identifier"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plan() -> WriterPlan {
        WriterPlan {
            schema_version: WRITER_PLAN_SCHEMA_VERSION,
            deployment_id: Uuid::nil(),
            writer_id: "candidate-writer".into(),
            lease_seconds: 60,
            maximum_attempts: 5,
            progress: ProgressDetail::Lifecycle,
            upload: None,
            bindings: BTreeMap::from([(
                "fact-candidates".into(),
                WriterBinding {
                    contract: ContractId::declared("financial-candidate").unwrap(),
                    maximum_batch_bytes: 256 * 1024 * 1024,
                    backend: BackendTarget::Clickhouse {
                        connection_id: "primary".into(),
                        database: "valle".into(),
                        table: "fact_candidate".into(),
                        transform_id: Some("sec-company-facts-v1".into()),
                    },
                },
            )]),
        }
    }

    #[test]
    fn valid_plan_resolves_only_pinned_bindings() {
        let plan = plan();
        plan.validate().unwrap();
        assert!(plan.binding("fact-candidates").is_ok());
        assert!(matches!(
            plan.binding("caller-invented"),
            Err(WriterError::Forbidden)
        ));
    }

    #[test]
    fn unsafe_table_names_are_rejected() {
        let mut plan = plan();
        let binding = plan.bindings.get_mut("fact-candidates").unwrap();
        if let BackendTarget::Clickhouse { table, .. } = &mut binding.backend {
            *table = "facts; DROP TABLE facts".into();
        }
        assert!(plan.validate().is_err());
    }

    #[test]
    fn secrets_are_not_part_of_backend_targets() {
        let json = serde_json::to_string(&plan()).unwrap();
        assert!(!json.contains("password"));
        assert!(!json.contains("endpoint"));
        assert!(!json.contains("token"));
    }
}
