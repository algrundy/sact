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
    #[serde(default)]
    pub clickhouse_connection_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub facts: Option<FactBinding>,
    pub transform_namespace: TransformNamespace,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceScope {
    pub store_id: String,
    pub bucket: String,
    pub prefix: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FactBinding {
    pub postgres_connection_id: String,
    pub minio_connection_id: String,
    pub output: SourceScope,
    /// Scoped capture input used by label mappings that read acquisition fields.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provenance: Option<SourceScope>,
    pub maximum_input_bytes: u64,
    pub maximum_rows: u32,
}
impl SourceScope {
    pub fn contains(&self, source: &ObjectRef) -> bool {
        source.store_id() == self.store_id
            && source.bucket() == self.bucket
            && source
                .object_key()
                .starts_with(&format!("{}/", self.prefix))
    }
    pub fn validate(&self) -> Result<()> {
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
            sact_runtime::validate_caller_token("space id", &binding.space_id)?;
            if let Some(facts) = &binding.facts {
                if !binding.clickhouse_connection_id.is_empty()
                    || binding.output_contract.as_str() != "fact-assertions-v1"
                {
                    return Err(ConfigError::invalid(
                        "fact mode requires fact-assertions-v1 and no ClickHouse binding",
                    ));
                }
                for id in [&facts.postgres_connection_id, &facts.minio_connection_id] {
                    sact_runtime::validate_identifier("fact resource", id, 128)?;
                }
                facts
                    .output
                    .validate()
                    .map_err(|e| ConfigError::invalid(e.to_string()))?;
                if let Some(provenance) = &facts.provenance {
                    if binding.input_contract.as_str() != "document-text-v1" {
                        return Err(ConfigError::invalid(
                            "fact provenance requires document-text-v1 input",
                        ));
                    }
                    provenance
                        .validate()
                        .map_err(|e| ConfigError::invalid(e.to_string()))?;
                }
                if !(1..=16 * 1024 * 1024).contains(&facts.maximum_input_bytes)
                    || !(1..=10000).contains(&facts.maximum_rows)
                {
                    return Err(ConfigError::invalid(
                        "fact input/row limits exceed supported bounds",
                    ));
                }
            } else {
                sact_runtime::validate_identifier(
                    "ClickHouse connection id",
                    &binding.clickhouse_connection_id,
                    128,
                )?;
            }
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
        let mut connections = BTreeSet::from([ConnectionRequirement::new(
            &self.catalog.postgres_connection_id,
            ResourceKind::Postgres,
        )]);
        for binding in self.bindings.values() {
            if let Some(facts) = &binding.facts {
                connections.insert(ConnectionRequirement::new(
                    &facts.postgres_connection_id,
                    ResourceKind::Postgres,
                ));
                connections.insert(ConnectionRequirement::new(
                    &facts.minio_connection_id,
                    ResourceKind::Minio,
                ));
            } else {
                connections.insert(ConnectionRequirement::new(
                    &binding.clickhouse_connection_id,
                    ResourceKind::Clickhouse,
                ));
            }
        }
        connections
    }
}
