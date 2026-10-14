pub mod fixture;
pub mod hackrf;
pub mod lock;
pub mod process;
pub mod rtlsdr;
pub mod traits;
use serde::{Deserialize, Serialize};
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Backend {
    Hackrf,
    Rtlsdr,
    Fixture,
}
impl Backend {
    pub fn driver(self) -> &'static str {
        match self {
            Self::Hackrf => "hackrf",
            Self::Rtlsdr => "rtlsdr",
            Self::Fixture => "fixture",
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerRequest {
    pub binding: crate::config::RfBinding,
    pub request: crate::modes::CaptureRequest,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Segment {
    pub metadata: vact_rf::CaptureMetadata,
    #[serde(skip)]
    pub bytes: Vec<u8>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerResult {
    pub segments: Vec<Segment>,
}

/// Acquires within a disposable child process. It does not expose a continuous
/// stream and cannot outlive the supervisor's deadline.
pub fn run_worker(job: &WorkerRequest) -> anyhow::Result<WorkerResult> {
    job.binding.validate()?;
    job.request.validate(&job.binding)?;
    if job.binding.backend == Backend::Fixture {
        return fixture::capture(job);
    }
    #[cfg(feature = "sdr")]
    {
        hackrf::capture_soapy(job)
    }
    #[cfg(not(feature = "sdr"))]
    {
        anyhow::bail!("build with the sdr feature for hardware acquisition")
    }
}
