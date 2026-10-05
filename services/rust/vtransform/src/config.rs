use anyhow::{Result, ensure};
use sact_runtime::{
    ConfigError, ConnectionRequirement, ResourceKind, ServiceConfig, ServiceSettings,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};
use valle_core::{
    components::ContractId, context::DataScope, objects::ObjectRef, services::TransformNamespace,
};

pub type TransformConfig = ServiceConfig<TransformSettings>;

const MINIMUM_POLL_INTERVAL_MS: u64 = 250;
const MAXIMUM_POLL_INTERVAL_MS: u64 = 300_000;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TransformSettings {
    pub catalog: CatalogSettings,
    pub bindings: BTreeMap<String, TransformBinding>,
}

/// The read-only transform catalog this service polls. Only a mounted
/// resource id: the connection URL and credentials live in the resource file.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogSettings {
    pub postgres_connection_id: String,
    #[serde(default = "default_poll_interval_ms")]
    pub poll_interval_ms: u64,
}

fn default_poll_interval_ms() -> u64 {
    5_000
}

impl CatalogSettings {
    pub fn poll_interval(&self) -> Duration {
        Duration::from_millis(self.poll_interval_ms)
    }
}

/// One deployment-pinned binding. It authorizes a catalog namespace and the
/// contracts a transform must have — never a particular revision, which is
/// pinned per job by Valled.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TransformBinding {
    pub space_id: String,
    pub execution_scope: DataScope,
    pub input_contract: ContractId,
    pub output_contract: ContractId,
    pub source: SourceScope,
    pub clickhouse_connection_id: String,
    pub transform_namespace: TransformNamespace,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceScope {
    pub store_id: String,
    pub bucket: String,
    pub prefix: String,
}

impl SourceScope {
    pub fn contains(&self, source: &ObjectRef) -> bool {
        source.store_id() == self.store_id
            && source.bucket() == self.bucket
            && source
                .object_key()
                .starts_with(&format!("{}/", self.prefix))
    }
    fn validate(&self) -> Result<()> {
        for (name, value) in [("store", &self.store_id), ("bucket", &self.bucket)] {
            sact_runtime::validate_identifier(name, value, 128)?;
        }
        ensure!(
            !self.prefix.is_empty()
                && self
                    .prefix
                    .split('/')
                    .all(|part| !matches!(part, "" | "." | "..")
                        && !part.chars().any(char::is_control)),
            "invalid source prefix"
        );
        Ok(())
    }
}

impl TransformSettings {
    /// The distinct namespaces this service's bindings may resolve in, in a
    /// stable order. A snapshot loads exactly these and nothing else.
    pub fn namespaces(&self) -> Vec<TransformNamespace> {
        self.bindings
            .values()
            .map(|binding| binding.transform_namespace.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }
}

impl ServiceSettings for TransformSettings {
    fn validate(&self) -> Result<(), ConfigError> {
        if self.bindings.is_empty() {
            return Err(ConfigError::invalid("at least one binding is required"));
        }
        sact_runtime::validate_identifier(
            "PostgreSQL catalog connection id",
            &self.catalog.postgres_connection_id,
            128,
        )?;
        if !(MINIMUM_POLL_INTERVAL_MS..=MAXIMUM_POLL_INTERVAL_MS)
            .contains(&self.catalog.poll_interval_ms)
        {
            return Err(ConfigError::invalid(format!(
                "catalog poll_interval_ms must be between {MINIMUM_POLL_INTERVAL_MS} and \
                 {MAXIMUM_POLL_INTERVAL_MS}"
            )));
        }
        for (id, binding) in &self.bindings {
            sact_runtime::validate_identifier("binding id", id, 128)?;
            sact_runtime::validate_identifier("space id", &binding.space_id, 128)?;
            sact_runtime::validate_identifier(
                "ClickHouse connection id",
                &binding.clickhouse_connection_id,
                128,
            )?;
            binding
                .source
                .validate()
                .map_err(|e| ConfigError::invalid(e.to_string()))?;
            binding
                .transform_namespace
                .validate()
                .map_err(|e| ConfigError::invalid(e.to_string()))?;
        }
        Ok(())
    }
    fn required_connections(&self) -> BTreeSet<ConnectionRequirement> {
        self.bindings
            .values()
            .map(|binding| {
                ConnectionRequirement::new(
                    &binding.clickhouse_connection_id,
                    ResourceKind::Clickhouse,
                )
            })
            .chain(std::iter::once(ConnectionRequirement::new(
                &self.catalog.postgres_connection_id,
                ResourceKind::Postgres,
            )))
            .collect()
    }
}
