#[cfg(feature = "sdr")]
pub fn capture_soapy(job: &super::WorkerRequest) -> anyhow::Result<super::WorkerResult> {
    use anyhow::{Context, ensure};
    use num_complex::Complex32;
    use soapysdr::{Device, Direction::Rx};
    use vact_rf::{CaptureMetadata, IqEncoding};
    let filter = format!(
        "driver={},serial={}",
        job.binding.backend.driver(),
        job.binding.serial
    );
    let devices = soapysdr::enumerate(filter.as_str())?;
    ensure!(
        devices.len() == 1,
        "exactly one configured receiver must match"
    );
    let dev = Device::new(devices.into_iter().next().unwrap())?;
    ensure!(dev.num_channels(Rx)? > 0, "receiver has no RX channel");
    if dev.has_gain_mode(Rx, 0)? {
        dev.set_gain_mode(Rx, 0, false)?;
    }
    dev.set_sample_rate(Rx, 0, job.request.sample_rate_hz)?;
    dev.set_bandwidth(Rx, 0, job.binding.bandwidth_hz)?;
    let supported = dev.list_gains(Rx, 0)?;
    // Pin every gain stage so ambient driver defaults cannot change a baseline.
    ensure!(
        supported.len() == job.binding.gains_db.len()
            && supported
                .iter()
                .all(|g| job.binding.gains_db.contains_key(g)),
        "configuration must pin every gain stage reported by discovery"
    );
    for (name, value) in &job.binding.gains_db {
        dev.set_gain_element(Rx, 0, name.as_str(), *value)?;
    }
    let gains: std::collections::BTreeMap<String, f64> = supported
        .iter()
        .map(|name| Ok((name.clone(), dev.gain_element(Rx, 0, name.as_str())?)))
        .collect::<Result<_, soapysdr::Error>>()?;
    let model = dev.hardware_key()?;
    let mut segments = Vec::new();
    let mut stream = dev.rx_stream::<Complex32>(&[0])?;
    for center in &job.request.centers_hz {
        dev.set_frequency(Rx, 0, *center, ())?;
        let actual_center = dev.frequency(Rx, 0)?;
        let rate = dev.sample_rate(Rx, 0)?;
        let bandwidth = dev.bandwidth(Rx, 0)?;
        ensure!(
            rate.is_finite()
                && (rate - job.request.sample_rate_hz).abs() <= 1.0
                && actual_center.is_finite()
                && actual_center - rate / 2.0 >= job.binding.minimum_hz
                && actual_center + rate / 2.0 <= job.binding.maximum_hz,
            "hardware settings outside binding"
        );
        stream.activate(None)?;
        let mut buffer = vec![Complex32::new(0.0, 0.0); 8192];
        let discard_target = (rate * job.binding.settle_ms as f64 / 1000.0).ceil() as u64;
        let mut discarded = 0u64;
        while discarded < discard_target {
            let n = stream.read(&mut [&mut buffer], 100_000)?;
            ensure!(n > 0, "empty settling read");
            discarded += n as u64;
        }
        let started = crate::now_ms();
        let mut bytes = Vec::with_capacity(job.request.samples_per_center as usize * 8);
        let mut count = 0u64;
        while count < job.request.samples_per_center {
            let want = (job.request.samples_per_center - count).min(buffer.len() as u64) as usize;
            let n = stream
                .read(&mut [&mut buffer[..want]], 100_000)
                .context("IQ read failed; capture is not complete")?;
            ensure!(n > 0, "empty capture read");
            for s in &buffer[..n] {
                ensure!(
                    s.re.is_finite() && s.im.is_finite() && s.re.abs() <= 1.0 && s.im.abs() <= 1.0,
                    "invalid normalized IQ"
                );
                bytes.extend_from_slice(&s.re.to_le_bytes());
                bytes.extend_from_slice(&s.im.to_le_bytes());
            }
            count += n as u64;
        }
        let ended = crate::now_ms();
        stream.deactivate(None)?;
        segments.push(super::Segment {
            metadata: CaptureMetadata {
                capture_id: uuid::Uuid::now_v7().to_string(),
                receiver_id: format!("{}:{}", job.binding.backend.driver(), job.binding.serial),
                device_model: model.clone(),
                backend: job.binding.backend.driver().into(),
                software_version: format!(
                    "vrf/{};soapysdr-rs/{}",
                    env!("CARGO_PKG_VERSION"),
                    "0.5.1"
                ),
                requested_center_hz: *center,
                center_hz: actual_center,
                requested_sample_rate_hz: job.request.sample_rate_hz,
                sample_rate_hz: rate,
                bandwidth_hz: bandwidth,
                gains_db: gains.clone(),
                started_unix_ms: started,
                ended_unix_ms: ended,
                sample_count: count,
                encoding: IqEncoding::ComplexF32Le,
                complete: true,
                diagnostic_codes: vec![],
                settle_ms: job.binding.settle_ms,
                discarded_samples: discarded,
            },
            bytes,
        });
    }
    Ok(super::WorkerResult { segments })
}
