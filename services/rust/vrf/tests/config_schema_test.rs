//! The published configuration schema and `RfConfig` must agree.
//!
//! Valle validates `service.json` against `schemas/vrf-0.1.0.config.schema.json`
//! before it stages the service, and the service deserializes the same bytes
//! with `deny_unknown_fields` at startup. A document one accepts and the other
//! rejects would either block a valid deployment or let an invalid one reach a
//! receiver host, so these cases are checked against both.
use serde_json::{Value, json};
use valle_core::config_schema::ConfigurationSchema;
use vrf::config::RfConfig;

fn schema() -> ConfigurationSchema {
    let bytes = include_bytes!("../../../../schemas/vrf-0.1.0.config.schema.json");
    ConfigurationSchema::compile(&serde_json::from_slice(bytes).unwrap()).unwrap()
}

fn runner_config() -> Value {
    serde_json::from_slice(include_bytes!("../../../../runners/vrf/config.json")).unwrap()
}

fn service_accepts(document: &Value) -> bool {
    serde_json::from_value::<RfConfig>(document.clone())
        .map_err(|error| error.to_string())
        .and_then(|config| config.validate().map_err(|error| error.to_string()))
        .is_ok()
}

fn with_binding(change: impl FnOnce(&mut serde_json::Map<String, Value>)) -> Value {
    let mut document = runner_config();
    change(
        document["bindings"]["fixture"]
            .as_object_mut()
            .expect("fixture binding"),
    );
    document
}

#[test]
fn the_runner_configuration_and_hardware_bindings_are_accepted_by_both() {
    let schema = schema();
    let mut hardware = runner_config();
    let mut lab = hardware["bindings"]["fixture"].clone();
    lab["backend"] = json!("hackrf");
    lab["serial"] = json!("0000000000000000a06063c8234e925f");
    lab["minimum_hz"] = json!(1_000_000.5);
    lab["maximum_hz"] = json!(6_000_000_000u64);
    lab["sample_rates_hz"] = json!([2_000_000, 10_000_000.0]);
    lab["gains_db"] = json!({"AMP": 0, "LNA": 16.5, "VGA": 20});
    hardware["bindings"]["hackrf_lab"] = lab;
    for document in [runner_config(), hardware] {
        schema.validate(&document).unwrap();
        assert!(service_accepts(&document), "{document:#}");
    }
}

#[test]
fn invalid_bindings_are_rejected_by_the_schema_before_deployment() {
    let schema = schema();
    let cases = [
        ("unknown field", with_binding(|b| { b.insert("antenna".into(), json!("a")); })),
        ("unknown backend", with_binding(|b| { b.insert("backend".into(), json!("radio")); })),
        ("gain above range", with_binding(|b| { b.insert("gains_db".into(), json!({"LNA": 99})); })),
        ("fractional sample rate", with_binding(|b| { b.insert("sample_rates_hz".into(), json!([2048000.5])); })),
        ("empty sample rates", with_binding(|b| { b.insert("sample_rates_hz".into(), json!([])); })),
        ("unsafe prefix", with_binding(|b| { b["output"]["prefix"] = json!("vrf/../other"); })),
        ("duration ceiling", with_binding(|b| { b.insert("maximum_duration_ms".into(), json!(60001)); })),
        ("bad serial", with_binding(|b| { b.insert("serial".into(), json!("serial with spaces")); })),
        ("missing bindings", {
            let mut document = runner_config();
            document.as_object_mut().unwrap().remove("bindings");
            document
        }),
    ];
    for (case, document) in cases {
        assert!(!schema.violations(&document).is_empty(), "schema accepted {case}");
        assert!(!service_accepts(&document), "service accepted {case}");
    }
}

#[test]
fn every_schema_binding_property_is_a_real_configuration_field() {
    // Guards against a schema field the service would reject as unknown.
    let bytes = include_bytes!("../../../../schemas/vrf-0.1.0.config.schema.json");
    let schema: Value = serde_json::from_slice(bytes).unwrap();
    let declared: Vec<&String> = schema["$defs"]["binding"]["properties"]
        .as_object()
        .unwrap()
        .keys()
        .collect();
    let required: Vec<&str> = schema["$defs"]["binding"]["required"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value.as_str().unwrap())
        .collect();
    let runner = runner_config();
    let binding = runner["bindings"]["fixture"].as_object().unwrap();
    let mut actual: Vec<&String> = binding.keys().collect();
    let mut declared_sorted = declared.clone();
    actual.sort();
    declared_sorted.sort();
    assert_eq!(declared_sorted, actual);
    assert_eq!(required.len(), declared.len(), "every RfBinding field is required");
}

#[test]
fn the_builder_catalog_is_a_valid_descriptor_catalog_for_vrf_contracts() {
    use std::collections::BTreeSet;
    use valle_core::{
        components::{ComponentCatalog, ComponentId, ComponentVersion, ContractId},
        objects::{ContentDigest, ObjectRef},
        services::{NativeServiceDescriptor, OciImageReference, ServiceHttpEndpoint, ServiceStartup},
    };
    let catalog: ComponentCatalog =
        serde_json::from_slice(include_bytes!("../catalog.json")).unwrap();
    let schema = include_bytes!("../../../../schemas/vrf-0.1.0.config.schema.json");
    let contract = |value: &str| ContractId::declared(value).unwrap();
    let descriptor = NativeServiceDescriptor {
        service_id: ComponentId::declared("sact.vrf").unwrap(),
        version: ComponentVersion::declared("0.1.0").unwrap(),
        image: OciImageReference::pinned("localhost:5000/sact/vrf", ContentDigest::sha256("0".repeat(64)).unwrap()).unwrap(),
        startup: ServiceStartup { executable: "/usr/local/bin/vrf".into(), arguments: vec!["serve".into()] },
        http: ServiceHttpEndpoint { port: 8087, liveness_path: "/health/live".into(), readiness_path: "/health/ready".into() },
        configuration_schema: ObjectRef::immutable(
            "primary",
            "valle-components",
            "schemas/vrf/0.1.0.json",
            ContentDigest::blake3(blake3::hash(schema).to_hex().to_string()).unwrap(),
            schema.len() as u64,
            valle_core::services::SERVICE_CONFIGURATION_SCHEMA_MEDIA_TYPE,
        )
        .unwrap(),
        required_resources: BTreeSet::new(),
        accepts: BTreeSet::from([contract(vrf::vact_rf::REQUEST_CONTRACT)]),
        emits: BTreeSet::from([contract(vrf::vact_rf::CAPTURE_CONTRACT), contract(vrf::vact_rf::IQ_CONTRACT)]),
        catalog,
    };
    descriptor.validate().unwrap();
    // The one builder setting is exactly the schema's one service section.
    let fields: Vec<_> = descriptor.catalog.configuration.iter().map(|f| f.name.as_str()).collect();
    assert_eq!(fields, ["bindings"]);
}
