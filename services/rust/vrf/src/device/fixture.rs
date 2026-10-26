use super::*;
use vact_rf::{CaptureMetadata, IqEncoding};
pub fn capture(job: &WorkerRequest) -> anyhow::Result<WorkerResult> {
    let mut segments = Vec::new();
    for center in &job.request.centers_hz {
        // Paced like a receiver: settle, then samples arrive at the sample
        // rate. Simulated missions therefore take real time, so timeout and
        // cancellation exercise the same kill/reap path they do on hardware.
        std::thread::sleep(std::time::Duration::from_secs_f64(
            job.binding.settle_ms as f64 / 1000.0
                + job.request.samples_per_center as f64 / job.request.sample_rate_hz,
        ));
        let started = crate::now_ms();
        let count = job.request.samples_per_center;
        let mut bytes = Vec::with_capacity(count as usize * 8);
        for i in 0..count {
            let angle = std::f64::consts::TAU * 0.125 * i as f64;
            bytes.extend_from_slice(&(0.25 * angle.cos() as f32).to_le_bytes());
            bytes.extend_from_slice(&(0.25 * angle.sin() as f32).to_le_bytes());
        }
        segments.push(Segment {
            metadata: CaptureMetadata {
                capture_id: uuid::Uuid::now_v7().to_string(),
                receiver_id: format!("fixture:{}", job.binding.serial),
                device_model: "synthetic-complex-tone".into(),
                backend: "fixture".into(),
                software_version: format!("vrf/{}", env!("CARGO_PKG_VERSION")),
                requested_center_hz: *center,
                center_hz: *center,
                requested_sample_rate_hz: job.request.sample_rate_hz,
                sample_rate_hz: job.request.sample_rate_hz,
                bandwidth_hz: job.binding.bandwidth_hz,
                gains_db: job.binding.gains_db.clone(),
                started_unix_ms: started,
                ended_unix_ms: crate::now_ms(),
                sample_count: count,
                encoding: IqEncoding::ComplexF32Le,
                complete: true,
                diagnostic_codes: vec![],
                settle_ms: job.binding.settle_ms,
                discarded_samples: 0,
            },
            bytes,
        });
    }
    Ok(WorkerResult { segments })
}
