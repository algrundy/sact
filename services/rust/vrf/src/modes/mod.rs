pub mod fixed;
pub mod scan;
use crate::config::RfBinding;
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct CaptureRequest {
    pub schema_version: u32,
    pub centers_hz: Vec<f64>,
    pub sample_rate_hz: f64,
    pub samples_per_center: u64,
}
impl CaptureRequest {
    pub fn validate(&self, b: &RfBinding) -> Result<()> {
        ensure!(
            self.schema_version == 1
                && !self.centers_hz.is_empty()
                && self.centers_hz.len() <= b.maximum_scan_points,
            "invalid scan point count or schema"
        );
        ensure!(
            b.sample_rates_hz.contains(&self.sample_rate_hz),
            "sample rate not permitted"
        );
        ensure!(
            self.centers_hz.iter().all(|c| c.is_finite()
                && *c - self.sample_rate_hz / 2.0 >= b.minimum_hz
                && *c + self.sample_rate_hz / 2.0 <= b.maximum_hz),
            "capture span outside permitted band"
        );
        let count = self
            .samples_per_center
            .checked_mul(self.centers_hz.len() as u64)
            .ok_or_else(|| anyhow::anyhow!("sample overflow"))?;
        ensure!(
            self.samples_per_center > 0
                && count <= b.maximum_samples
                && count
                    .checked_mul(8)
                    .is_some_and(|v| v <= b.maximum_iq_bytes),
            "sample or byte ceiling exceeded"
        );
        let duration_ms = count as f64 / self.sample_rate_hz * 1000.0
            + self.centers_hz.len() as f64 * b.settle_ms as f64;
        ensure!(
            duration_ms <= b.maximum_duration_ms as f64,
            "capture duration ceiling exceeded"
        );
        Ok(())
    }
}
