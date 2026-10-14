mod common;
use std::sync::Arc;
use vrf::device::process::FixtureReceiver;
#[tokio::test]
async fn capture_to_analysis_comparison_and_followup_uses_evidence_contracts() {
    let store = common::store();
    let app = common::application(Arc::new(FixtureReceiver), store.clone());
    let mut analyses = Vec::new();
    for key in ["baseline", "current", "followup"] {
        let inv = common::invocation(store.as_ref(), key, common::request()).await;
        let result = app.invoke(&common::headers(), inv).await.unwrap();
        assert_eq!(result.outputs.len(), 2);
        assert_eq!(
            result.outputs[0].contract.as_str(),
            vact_rf::CAPTURE_CONTRACT
        );
        assert_eq!(result.outputs[1].contract.as_str(), vact_rf::IQ_CONTRACT);
        let manifest: vact_rf::CaptureManifest =
            serde_json::from_slice(&store.bytes(&result.outputs[0].object).unwrap()).unwrap();
        let iq = store.bytes(&result.outputs[1].object).unwrap();
        let a = vact_rf::analyze(manifest, &iq, vact_rf::AnalysisConfig::default()).unwrap();
        assert!((a.peak_frequency_hz - 100_256_000.0).abs() < 0.01);
        assert_eq!(a.windows, 4);
        analyses.push(a);
    }
    let result = vact_rf::compare(&analyses[1], &analyses[0]).unwrap();
    assert_eq!(result.peak_shift_hz, 0.0);
    assert_ne!(
        analyses[2].capture.metadata.capture_id,
        result.current_capture_id
    );
}
#[tokio::test]
async fn real_http_surface_enforces_auth_and_reports_service_identity() {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;
    let store = common::store();
    let app = Arc::new(common::application(
        Arc::new(FixtureReceiver),
        store.clone(),
    ));
    let routes = sact_runtime::build_router(app.runtime.clone(), vrf::http::router(app));
    let info = routes
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/info")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(info.status(), 200);
    let inv = common::invocation(store.as_ref(), "http", common::request()).await;
    let mut req = Request::builder()
        .method("POST")
        .uri("/v1/invoke")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&inv).unwrap()))
        .unwrap();
    let refused = routes.clone().oneshot(req).await.unwrap();
    assert_eq!(refused.status(), 401);
    req = Request::builder()
        .method("POST")
        .uri("/v1/invoke")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&inv).unwrap()))
        .unwrap();
    req.headers_mut().extend(common::headers());
    let accepted = routes.oneshot(req).await.unwrap();
    assert_eq!(accepted.status(), 200);
}
