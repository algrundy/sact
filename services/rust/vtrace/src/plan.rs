//! The immutable plan a trace runs inside.
//!
//! A caller names a binding, a contract, and an address. Everything that
//! determines *authority* — which RPC endpoint is read, which ClickHouse table
//! is written, how much work one trace may do — is pinned here by the
//! deployment and cannot be influenced by a request.

use std::collections::BTreeMap;

use sact_runtime::{ConnectionRequirement, ProgressDetail, ResourceKind};
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use valle_core::components::ContractId;

use crate::{TraceError, model::validate_token};

pub const TRACE_PLAN_SCHEMA_VERSION: u32 = 1;

/// Ceiling on a single trace, whatever a binding asks for. A trace is an
/// investigator waiting on an answer; past this the right answer is a cursor.
pub const MAXIMUM_SIGNATURES_CEILING: u32 = 100_000;

/// The highest transaction version a deployment may ask a node for.
///
/// This is a claim about [`normalize`](crate::rpc::normalize_response), not
/// about the cluster: it is the newest version whose message shape this build
/// has been checked against. Raising it belongs with the check, not with a
/// configuration change.
pub const MAXIMUM_TRANSACTION_VERSION: u8 = 1;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TracePlan {
    pub schema_version: u32,
    pub deployment_id: Uuid,
    pub tracer_id: String,
    /// Ceiling on progress detail, taken from the runtime `progress` block of
    /// the configuration file rather than from the plan itself.
    #[serde(default)]
    pub progress: ProgressDetail,
    pub bindings: BTreeMap<String, TraceBinding>,
}

impl TracePlan {
    pub fn validate(&self) -> Result<(), TraceError> {
        if self.schema_version != TRACE_PLAN_SCHEMA_VERSION {
            return Err(TraceError::Invalid(format!(
                "trace plan schema version {} is unsupported",
                self.schema_version
            )));
        }
        validate_token("tracer_id", &self.tracer_id)?;
        if self.bindings.is_empty() {
            return Err(TraceError::Invalid(
                "trace plan must contain at least one binding".into(),
            ));
        }
        for (binding_id, binding) in &self.bindings {
            validate_token("binding_id", binding_id)?;
            binding.validate()?;
        }
        Ok(())
    }

    /// A binding a caller named. An unknown binding is `Forbidden`, not
    /// `NotFound`: whether a binding exists in this deployment is not
    /// something an unauthorized caller gets to probe.
    pub fn binding(&self, binding_id: &str) -> Result<&TraceBinding, TraceError> {
        self.bindings.get(binding_id).ok_or(TraceError::Forbidden)
    }

    pub fn summary(&self) -> TracePlanSummary {
        let mut source_counts = BTreeMap::new();
        for binding in self.bindings.values() {
            *source_counts
                .entry(binding.source.kind().to_owned())
                .or_insert(0) += 1;
        }
        TracePlanSummary {
            schema_version: self.schema_version,
            deployment_id: self.deployment_id,
            tracer_id: self.tracer_id.clone(),
            binding_count: self.bindings.len(),
            source_counts,
            progress: self.progress,
        }
    }
}

/// One traceable route: where transactions are read from, and where the facts
/// they yield are written to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TraceBinding {
    pub contract: ContractId,
    /// The most signatures one trace may walk. A caller may ask for fewer,
    /// never more.
    pub maximum_signatures: u32,
    /// Facts per `INSERT` into the sink.
    #[serde(default = "default_fact_batch")]
    pub fact_batch: u32,
    /// Whether a transaction that failed on chain still produces facts.
    ///
    /// Off by default: a failed transaction moved no tokens, so its decoded
    /// transfers are intent rather than fact, and emitting them at confidence
    /// 1.0 would be wrong. A deployment tracing attempted movement can turn it
    /// on, and the `transaction_succeeded` flag keeps the two separable.
    #[serde(default)]
    pub include_failed_transactions: bool,
    pub source: SourceSelector,
    pub sink: SinkTarget,
}

impl TraceBinding {
    pub fn validate(&self) -> Result<(), TraceError> {
        if self.maximum_signatures == 0 {
            return Err(TraceError::Invalid(
                "maximum_signatures must be positive".into(),
            ));
        }
        if self.maximum_signatures > MAXIMUM_SIGNATURES_CEILING {
            return Err(TraceError::Invalid(format!(
                "maximum_signatures must not exceed {MAXIMUM_SIGNATURES_CEILING}"
            )));
        }
        if self.fact_batch == 0 {
            return Err(TraceError::Invalid("fact_batch must be positive".into()));
        }
        self.source.validate()?;
        self.sink.validate()
    }

    /// Every resource this binding resolves through.
    pub fn connections(&self) -> [ConnectionRequirement; 2] {
        [self.source.connection(), self.sink.connection()]
    }
}

const fn default_fact_batch() -> u32 {
    1_000
}

/// Where raw transactions come from.
///
/// The variant list is the datasource abstraction made configurable. Adding
/// `Yellowstone { connection_id, .. }` here, and an adapter implementing
/// [`DataSource`](crate::source::DataSource), is the whole of what a streaming
/// source would change: nothing downstream of the trait reads this enum.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SourceSelector {
    /// Paginated `getSignaturesForAddress` + `getTransaction` backfill.
    Rpc {
        connection_id: String,
        #[serde(default = "default_commitment")]
        commitment: String,
        #[serde(default = "default_page_size")]
        page_size: u32,
        #[serde(default = "default_concurrency")]
        concurrency: u8,
        /// Highest transaction version to ask the node for. A node refuses
        /// the whole call when it holds a version above this, so this is
        /// raised as the cluster ships new versions.
        #[serde(default = "default_max_transaction_version")]
        max_supported_transaction_version: u8,
    },
}

impl SourceSelector {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Rpc { .. } => "rpc",
        }
    }

    pub fn connection(&self) -> ConnectionRequirement {
        match self {
            Self::Rpc { connection_id, .. } => {
                ConnectionRequirement::new(connection_id, ResourceKind::SolanaRpc)
            }
        }
    }

    pub fn validate(&self) -> Result<(), TraceError> {
        match self {
            Self::Rpc {
                connection_id,
                commitment,
                page_size,
                concurrency,
                max_supported_transaction_version,
            } => {
                validate_token("RPC connection_id", connection_id)?;
                if !matches!(
                    commitment.as_str(),
                    "processed" | "confirmed" | "finalized"
                ) {
                    return Err(TraceError::Invalid(
                        "RPC commitment must be processed, confirmed, or finalized".into(),
                    ));
                }
                if !(1..=1_000).contains(page_size) {
                    return Err(TraceError::Invalid(
                        "RPC page_size must be between 1 and 1000".into(),
                    ));
                }
                if !(1..=64).contains(concurrency) {
                    return Err(TraceError::Invalid(
                        "RPC concurrency must be between 1 and 64".into(),
                    ));
                }
                // Bounded rather than open: asking for a version the
                // normalizer has never seen would decode a message shape this
                // build does not understand.
                if *max_supported_transaction_version > MAXIMUM_TRANSACTION_VERSION {
                    return Err(TraceError::Invalid(format!(
                        "RPC max_supported_transaction_version must not exceed \
                         {MAXIMUM_TRANSACTION_VERSION}"
                    )));
                }
                Ok(())
            }
        }
    }
}

fn default_commitment() -> String {
    // The only commitment at which a fact is safe to assert as ledger truth.
    "finalized".to_owned()
}

const fn default_page_size() -> u32 {
    1_000
}

const fn default_concurrency() -> u8 {
    8
}

/// v1 is live on mainnet and its message shape is one this build normalizes.
const fn default_max_transaction_version() -> u8 {
    1
}

/// Where facts go. Pinned by the deployment, so a caller can never redirect
/// rows into a table it chose.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SinkTarget {
    Clickhouse {
        connection_id: String,
        database: String,
        table: String,
    },
}

impl SinkTarget {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Clickhouse { .. } => "clickhouse",
        }
    }

    pub fn connection(&self) -> ConnectionRequirement {
        match self {
            Self::Clickhouse { connection_id, .. } => {
                ConnectionRequirement::new(connection_id, ResourceKind::Clickhouse)
            }
        }
    }

    pub fn validate(&self) -> Result<(), TraceError> {
        match self {
            Self::Clickhouse {
                connection_id,
                database,
                table,
            } => {
                validate_token("ClickHouse connection_id", connection_id)?;
                validate_sql_identifier("ClickHouse database", database)?;
                validate_sql_identifier("ClickHouse table", table)
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TracePlanSummary {
    pub schema_version: u32,
    pub deployment_id: Uuid,
    pub tracer_id: String,
    pub binding_count: usize,
    pub source_counts: BTreeMap<String, usize>,
    pub progress: ProgressDetail,
}

/// Database and table names are interpolated into a statement, so they must be
/// unquoted SQL identifiers and nothing else.
fn validate_sql_identifier(label: &str, value: &str) -> Result<(), TraceError> {
    if value.is_empty()
        || value.len() > 63
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        || value.as_bytes().first().is_some_and(u8::is_ascii_digit)
    {
        return Err(TraceError::Invalid(format!(
            "{label} must be an unquoted SQL identifier"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn binding() -> TraceBinding {
        TraceBinding {
            contract: ContractId::declared("solana-transfer-facts-v1").unwrap(),
            maximum_signatures: 5_000,
            fact_batch: 1_000,
            include_failed_transactions: false,
            source: SourceSelector::Rpc {
                connection_id: "solana-rpc-primary".into(),
                commitment: "finalized".into(),
                page_size: 1_000,
                concurrency: 8,
                max_supported_transaction_version: 1,
            },
            sink: SinkTarget::Clickhouse {
                connection_id: "clickhouse-primary".into(),
                database: "gumpla".into(),
                table: "facts".into(),
            },
        }
    }

    #[test]
    fn a_trace_plan_requires_a_pinned_binding() {
        let plan = TracePlan {
            schema_version: TRACE_PLAN_SCHEMA_VERSION,
            deployment_id: Uuid::nil(),
            tracer_id: "vtrace".into(),
            progress: ProgressDetail::Disabled,
            bindings: BTreeMap::new(),
        };
        assert!(plan.validate().is_err());
    }

    #[test]
    fn a_binding_resolves_both_a_source_and_a_sink_resource() {
        let connections = binding().connections();
        assert_eq!(connections[0].kind, ResourceKind::SolanaRpc);
        assert_eq!(connections[1].kind, ResourceKind::Clickhouse);
    }

    #[test]
    fn an_unbounded_trace_is_refused() {
        let mut binding = binding();
        binding.maximum_signatures = MAXIMUM_SIGNATURES_CEILING + 1;
        assert!(binding.validate().is_err());
    }

    #[test]
    fn a_sink_table_cannot_carry_sql() {
        let mut binding = binding();
        binding.sink = SinkTarget::Clickhouse {
            connection_id: "clickhouse-primary".into(),
            database: "gumpla".into(),
            table: "facts; DROP TABLE facts".into(),
        };
        assert!(binding.validate().is_err());
    }

    #[test]
    fn an_unknown_commitment_is_refused() {
        let mut binding = binding();
        binding.source = SourceSelector::Rpc {
            connection_id: "solana-rpc-primary".into(),
            commitment: "whenever".into(),
            page_size: 1_000,
            concurrency: 8,
            max_supported_transaction_version: 1,
        };
        assert!(binding.validate().is_err());
    }
}
