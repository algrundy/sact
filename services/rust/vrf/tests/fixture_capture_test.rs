mod common;
use vrf::device::{WorkerRequest, run_worker};
#[test]
fn fixture_capture_and_scan_complete_with_separate_evidence() {
    let b = common::binding();
    let mut request = common::request();
    request.centers_hz.push(102_000_000.0);
    let output = run_worker(&WorkerRequest {
        binding: b,
        request,
    })
    .unwrap();
    assert_eq!(output.segments.len(), 2);
    for segment in &output.segments {
        assert_eq!(segment.bytes.len(), 8192 * 8);
        assert!(segment.metadata.complete);
        assert!(segment.metadata.diagnostic_codes.is_empty());
    }
    assert_ne!(
        output.segments[0].metadata.capture_id,
        output.segments[1].metadata.capture_id
    );
}
#[test]
fn out_of_band_over_budget_nonfinite_and_unknown_requests_are_rejected() {
    let b = common::binding();
    let mut r = common::request();
    r.centers_hz[0] = b.minimum_hz;
    assert!(r.validate(&b).is_err());
    let mut r = common::request();
    r.samples_per_center = u64::MAX;
    assert!(r.validate(&b).is_err());
    let mut r = common::request();
    r.sample_rate_hz = f64::NAN;
    assert!(r.validate(&b).is_err());
    let mut r = common::request();
    r.centers_hz = vec![100_000_000.0; 65];
    assert!(r.validate(&b).is_err());
    assert!(serde_json::from_str::<vrf::modes::CaptureRequest>(r#"{"schema_version":1,"centers_hz":[100000000],"sample_rate_hz":2048000,"samples_per_center":8192,"endpoint":"oops"}"#).is_err());
}
