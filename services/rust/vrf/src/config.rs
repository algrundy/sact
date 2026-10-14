use crate::device::Backend;
use anyhow::{Result, ensure};
use sact_runtime::{
    ConfigError, ConnectionRequirement, ResourceKind, ServiceConfig, ServiceSettings,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use valle_core::{context::DataScope, objects::ObjectRef};
pub type RfConfig = ServiceConfig<RfSettings>;
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RfSettings {
    pub bindings: BTreeMap<String, RfBinding>,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ObjectScope {
    pub connection_id: String,
    pub store_id: String,
    pub bucket: String,
    pub prefix: String,
}
impl ObjectScope {
    pub fn validate(&self) -> Result<()> {
        for value in [&self.connection_id, &self.store_id, &self.bucket] {
            sact_runtime::validate_identifier("object scope", value, 128)?;
        }
        ensure!(
            !self.prefix.is_empty()
                && !self.prefix.contains(['\\', ':'])
                && self
                    .prefix
                    .split('/')
                    .all(|p| !matches!(p, "" | "." | "..") && !p.chars().any(char::is_control)),
            "unsafe prefix"
        );
        Ok(())
    }
    pub fn contains(&self, o: &ObjectRef) -> bool {
        o.store_id() == self.store_id
            && o.bucket() == self.bucket
            && o.object_key().starts_with(&format!("{}/", self.prefix))
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RfBinding {
    pub space_id: String,
    pub execution_scope: DataScope,
    pub backend: Backend,
    pub serial: String,
    pub input: ObjectScope,
    pub output: ObjectScope,
    pub minimum_hz: f64,
    pub maximum_hz: f64,
    pub sample_rates_hz: Vec<f64>,
    pub gains_db: BTreeMap<String, f64>,
    pub bandwidth_hz: f64,
    pub settle_ms: u64,
    pub maximum_duration_ms: u64,
    pub maximum_samples: u64,
    pub maximum_iq_bytes: u64,
    pub maximum_scan_points: usize,
}
impl RfBinding {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            crate::auth::valid_identity(&self.space_id),
            "invalid space identity"
        );
        ensure!(
            !self.serial.is_empty()
                && self.serial.len() <= 128
                && self
                    .serial
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'),
            "invalid serial"
        );
        self.input.validate()?;
        self.output.validate()?;
        ensure!(
            [self.minimum_hz, self.maximum_hz, self.bandwidth_hz]
                .iter()
                .all(|v| v.is_finite() && *v > 0.0)
                && self.maximum_hz > self.minimum_hz,
            "invalid frequency limits"
        );
        ensure!(
            !self.sample_rates_hz.is_empty()
                && self.sample_rates_hz.len() <= 32
                && self.sample_rates_hz.iter().all(|v| v.is_finite()
                    && *v >= 1000.0
                    && *v <= 40_000_000.0
                    && v.fract() == 0.0
                    && *v >= self.bandwidth_hz),
            "invalid sample rates"
        );
        ensure!(
            self.gains_db.len() <= 16
                && self.gains_db.iter().all(|(k, v)| !k.is_empty()
                    && k.len() <= 32
                    && k.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
                    && v.is_finite()
                    && (0.0..=80.0).contains(v)),
            "invalid gains"
        );
        ensure!(
            self.settle_ms <= 1000
                && (1..=60_000).contains(&self.maximum_duration_ms)
                && self.maximum_samples > 0
                && (8..=vact_rf::MAX_IQ_BYTES as u64).contains(&self.maximum_iq_bytes)
                && (1..=64).contains(&self.maximum_scan_points),
            "invalid acquisition limits"
        );
        Ok(())
    }
}
impl ServiceSettings for RfSettings {
    fn validate(&self) -> std::result::Result<(), ConfigError> {
        if self.bindings.is_empty() {
            return Err(ConfigError::invalid("at least one RF binding required"));
        }
        for (id, b) in &self.bindings {
            sact_runtime::validate_identifier("binding", id, 128)?;
            b.validate()
                .map_err(|e| ConfigError::invalid(e.to_string()))?;
        }
        Ok(())
    }
    fn required_connections(&self) -> BTreeSet<ConnectionRequirement> {
        self.bindings
            .values()
            .flat_map(|b| [&b.input, &b.output])
            .map(|s| ConnectionRequirement::new(&s.connection_id, ResourceKind::Minio))
            .collect()
    }
}
