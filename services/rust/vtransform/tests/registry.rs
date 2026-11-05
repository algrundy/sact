use async_trait::async_trait;
use sact_runtime::{ResourceKind, ServiceSettings};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};
use valle_core::{
    components::ContractId,
    objects::ContentDigest,
    services::{TransformNamespace, TransformRef},
};
use vtransform::{
    config::{CatalogSettings, SourceScope, TransformBinding, TransformSettings},
    definition::{CatalogRow, PinnedDefinition},
    registry::{CatalogLoad, CatalogSource, PollOutcome, ResolveError, TransformRegistry},
};

fn namespace() -> TransformNamespace {
    TransformNamespace {
        tenant_id: "acme".into(),
        space_id: "research".into(),
    }
}

fn definition(revision: u32, output: &str) -> Vec<u8> {
    format!(r#"{{"schema_version":1,"id":"sample","revision":{revision},"input_contract":"document","output_contract":"{output}","sql":"INSERT INTO staging SELECT {revision}"}}"#).into_bytes()
}

fn binding() -> TransformBinding {
    TransformBinding {
        space_id: "research".into(),
        execution_scope: valle_core::context::DataScope::Public,
        input_contract: ContractId::declared("document").unwrap(),
        output_contract: ContractId::declared("fact-candidate-v1").unwrap(),
        source: SourceScope {
            store_id: "primary".into(),
            bucket: "documents".into(),
            prefix: "sources".into(),
        },
        clickhouse_connection_id: "clickhouse-primary".into(),
        facts: None,
        transform_namespace: namespace(),
    }
}

fn settings() -> TransformSettings {
    TransformSettings {
        catalog: CatalogSettings {
            postgres_connection_id: "transform-catalog".into(),
            poll_interval_ms: 1_000,
        },
        bindings: BTreeMap::from([("sample-binding".into(), binding())]),
    }
}

/// An in-memory stand-in for Valled's catalog tables with the same rules:
/// revisions are append-only, activation moves a pointer, and either bumps
/// the namespace generation.
#[derive(Default)]
struct FakeCatalog {
    state: Mutex<FakeState>,
    loads: AtomicUsize,
    exact_fetches: AtomicUsize,
}

#[derive(Default)]
struct FakeState {
    generation: Option<i64>,
    revisions: Vec<CatalogRow>,
    active: BTreeMap<String, i32>,
}

impl FakeCatalog {
    fn register(&self, bytes: Vec<u8>) -> TransformRef {
        let verified = PinnedDefinition::parse(&bytes).unwrap();
        self.insert(CatalogRow {
            namespace: namespace(),
            transform_id: verified.definition.id.clone(),
            revision: verified.definition.revision as i32,
            digest: verified.digest.hex().to_owned(),
            input_contract: verified.definition.input_contract.as_str().to_owned(),
            output_contract: verified.definition.output_contract.as_str().to_owned(),
            definition: bytes,
        });
        verified.reference()
    }

    /// Writes a row exactly as given — including one a buggy or tampered
    /// writer produced.
    fn insert(&self, row: CatalogRow) {
        let mut state = self.state.lock().unwrap();
        state.revisions.push(row);
        state.generation = Some(state.generation.unwrap_or(0) + 1);
    }

    fn activate(&self, id: &str, revision: i32) {
        let mut state = self.state.lock().unwrap();
        state.active.insert(id.into(), revision);
        state.generation = Some(state.generation.unwrap_or(0) + 1);
    }
}

#[async_trait]
impl CatalogSource for FakeCatalog {
    async fn generations(
        &self,
        namespaces: &[TransformNamespace],
    ) -> anyhow::Result<Vec<Option<i64>>> {
        let state = self.state.lock().unwrap();
        Ok(namespaces.iter().map(|_| state.generation).collect())
    }

    async fn load(&self, namespaces: &[TransformNamespace]) -> anyhow::Result<CatalogLoad> {
        self.loads.fetch_add(1, Ordering::SeqCst);
        let state = self.state.lock().unwrap();
        Ok(CatalogLoad {
            generations: namespaces.iter().map(|_| state.generation).collect(),
            rows: state
                .active
                .iter()
                .filter_map(|(id, revision)| {
                    state
                        .revisions
                        .iter()
                        .rev()
                        .find(|row| &row.transform_id == id && row.revision == *revision)
                        .cloned()
                })
                .collect(),
        })
    }

    async fn revision_by_digest(
        &self,
        namespace: &TransformNamespace,
        digest: &ContentDigest,
    ) -> anyhow::Result<Option<CatalogRow>> {
        self.exact_fetches.fetch_add(1, Ordering::SeqCst);
        let state = self.state.lock().unwrap();
        Ok(state
            .revisions
            .iter()
            .find(|row| row.namespace == *namespace && row.digest == digest.hex())
            .cloned())
    }
}

fn registry(catalog: &Arc<FakeCatalog>) -> TransformRegistry {
    TransformRegistry::new(&settings(), Arc::clone(catalog) as Arc<dyn CatalogSource>)
}

#[tokio::test]
async fn a_swap_is_atomic_and_a_held_definition_never_changes() {
    let catalog = Arc::new(FakeCatalog::default());
    let first = catalog.register(definition(1, "fact-candidate-v1"));
    catalog.activate("sample", 1);
    let registry = registry(&catalog);
    assert!(!registry.is_loaded());
    assert_eq!(
        registry.poll().await.unwrap(),
        PollOutcome::Loaded { definitions: 1 }
    );

    let held = registry.resolve(&binding(), &first).await.unwrap();
    let second = catalog.register(definition(2, "fact-candidate-v1"));
    catalog.activate("sample", 2);
    assert_eq!(
        registry.poll().await.unwrap(),
        PollOutcome::Loaded { definitions: 1 }
    );

    // The invocation that held revision 1 still holds revision 1.
    assert_eq!(held.definition.revision, 1);
    assert_eq!(
        registry
            .active(&namespace(), "sample")
            .unwrap()
            .definition
            .revision,
        2
    );
    // A queued job pinned to revision 1 still resolves it exactly, even
    // though it is no longer active; the newer job gets revision 2.
    assert_eq!(
        registry
            .resolve(&binding(), &first)
            .await
            .unwrap()
            .definition
            .revision,
        1
    );
    assert_eq!(
        registry
            .resolve(&binding(), &second)
            .await
            .unwrap()
            .definition
            .revision,
        2
    );
}

#[tokio::test]
async fn an_unchanged_generation_does_not_reload() {
    let catalog = Arc::new(FakeCatalog::default());
    catalog.register(definition(1, "fact-candidate-v1"));
    catalog.activate("sample", 1);
    let registry = registry(&catalog);
    registry.poll().await.unwrap();
    assert_eq!(registry.poll().await.unwrap(), PollOutcome::Unchanged);
    assert_eq!(catalog.loads.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_malformed_catalog_update_retains_the_previous_snapshot() {
    let catalog = Arc::new(FakeCatalog::default());
    let first = catalog.register(definition(1, "fact-candidate-v1"));
    catalog.activate("sample", 1);
    let registry = registry(&catalog);
    registry.poll().await.unwrap();

    // Revision 2's row claims a digest its bytes do not hash to.
    let bytes = definition(2, "fact-candidate-v1");
    catalog.insert(CatalogRow {
        namespace: namespace(),
        transform_id: "sample".into(),
        revision: 2,
        digest: "f".repeat(64),
        input_contract: "document".into(),
        output_contract: "fact-candidate-v1".into(),
        definition: bytes,
    });
    catalog.activate("sample", 2);
    assert!(registry.poll().await.is_err());
    assert_eq!(
        registry
            .active(&namespace(), "sample")
            .unwrap()
            .definition
            .revision,
        1
    );
    assert!(registry.resolve(&binding(), &first).await.is_ok());

    // A row whose declared contracts disagree with its bytes is refused too.
    let bytes = definition(3, "fact-candidate-v1");
    let digest = blake3::hash(&bytes).to_hex().to_string();
    catalog.insert(CatalogRow {
        namespace: namespace(),
        transform_id: "sample".into(),
        revision: 3,
        digest,
        input_contract: "document".into(),
        output_contract: "something-else".into(),
        definition: bytes,
    });
    catalog.activate("sample", 3);
    assert!(registry.poll().await.is_err());
    assert_eq!(
        registry
            .active(&namespace(), "sample")
            .unwrap()
            .definition
            .revision,
        1
    );
}

#[tokio::test]
async fn a_replica_fetches_an_exact_revision_before_its_next_poll() {
    let catalog = Arc::new(FakeCatalog::default());
    catalog.register(definition(1, "fact-candidate-v1"));
    catalog.activate("sample", 1);
    let replica = registry(&catalog);
    replica.poll().await.unwrap();

    // Valled activates revision 2 and schedules a job pinned to it; this
    // replica receives the job before it polls again.
    let second = catalog.register(definition(2, "fact-candidate-v1"));
    catalog.activate("sample", 2);
    let fetches = catalog.exact_fetches.load(Ordering::SeqCst);
    let resolved = replica.resolve(&binding(), &second).await.unwrap();
    assert_eq!(resolved.definition.revision, 2);
    assert_eq!(resolved.digest, second.digest);
    assert_eq!(catalog.exact_fetches.load(Ordering::SeqCst), fetches + 1);
    // The snapshot itself is untouched until the poll.
    assert_eq!(
        replica
            .active(&namespace(), "sample")
            .unwrap()
            .definition
            .revision,
        1
    );
}

#[tokio::test]
async fn a_reference_outside_the_binding_is_refused() {
    let catalog = Arc::new(FakeCatalog::default());
    let first = catalog.register(definition(1, "fact-candidate-v1"));
    catalog.activate("sample", 1);
    let registry = registry(&catalog);
    registry.poll().await.unwrap();

    // Right digest, wrong claimed revision.
    let mut wrong = first.clone();
    wrong.revision = 7;
    assert!(matches!(
        registry.resolve(&binding(), &wrong).await,
        Err(ResolveError::Mismatch)
    ));

    // A digest that exists nowhere in this binding's namespace.
    let mut unknown = first.clone();
    unknown.digest = ContentDigest::blake3("e".repeat(64)).unwrap();
    assert!(matches!(
        registry.resolve(&binding(), &unknown).await,
        Err(ResolveError::NotFound)
    ));

    // A revision whose contracts the binding does not grant.
    let other = catalog.register(definition(2, "unrelated-output"));
    assert!(matches!(
        registry.resolve(&binding(), &other).await,
        Err(ResolveError::Mismatch)
    ));
}

#[test]
fn definitions_reject_unknown_fields_and_digest_exact_bytes() {
    let a = definition(1, "fact-candidate-v1");
    let mut b = a.clone();
    b.push(b' ');
    assert_ne!(
        PinnedDefinition::parse(&a).unwrap().digest,
        PinnedDefinition::parse(&b).unwrap().digest
    );
    assert!(PinnedDefinition::parse(br#"{"schema_version":1,"id":"x","revision":1,"input_contract":"document","output_contract":"fact-candidate-v1","sql":"select 1","oops":true}"#).is_err());
}

#[test]
fn the_catalog_is_a_postgres_resource_beside_clickhouse() {
    let required = settings().required_connections();
    assert!(
        required
            .iter()
            .any(|r| r.connection_id == "transform-catalog" && r.kind == ResourceKind::Postgres)
    );
    assert!(
        required
            .iter()
            .any(|r| r.connection_id == "clickhouse-primary" && r.kind == ResourceKind::Clickhouse)
    );
    settings().validate().unwrap();
}

#[test]
fn a_writable_definitions_directory_and_pinned_digest_are_not_configuration() {
    let mut value = serde_json::to_value(settings()).unwrap();
    value["definitions_dir"] = "/opt/vtransform/definitions".into();
    assert!(serde_json::from_value::<TransformSettings>(value).is_err());

    let mut value = serde_json::to_value(settings()).unwrap();
    value["bindings"]["sample-binding"]["transform"] =
        serde_json::json!({"id": "sample", "revision": 1, "digest": "a".repeat(64)});
    assert!(serde_json::from_value::<TransformSettings>(value).is_err());
}

/// Runs the PostgreSQL source against a database migrated by Valled.
#[tokio::test]
#[ignore = "requires VTRANSFORM_TEST_DATABASE_URL migrated by valled"]
async fn the_postgres_catalog_reads_valled_tables_read_only() {
    use vtransform::registry::PgCatalog;
    let url = std::env::var("VTRANSFORM_TEST_DATABASE_URL").unwrap();
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let namespace = TransformNamespace {
        tenant_id: format!("vtransform-{}", uuid::Uuid::now_v7()),
        space_id: "research".into(),
    };
    let bytes = definition(1, "fact-candidate-v1");
    let verified = PinnedDefinition::parse(&bytes).unwrap();
    sqlx::query(
        "INSERT INTO transform_revisions (tenant_id, space_id, transform_id, revision, digest, \
         definition, input_contract, output_contract, registered_by) \
         VALUES ($1, $2, 'sample', 1, $3, $4, 'document', 'fact-candidate-v1', 'test')",
    )
    .bind(&namespace.tenant_id)
    .bind(&namespace.space_id)
    .bind(verified.digest.hex())
    .bind(&bytes)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO transform_active_revisions (tenant_id, space_id, transform_id, revision, \
         activated_by) VALUES ($1, $2, 'sample', 1, 'test')",
    )
    .bind(&namespace.tenant_id)
    .bind(&namespace.space_id)
    .execute(&pool)
    .await
    .unwrap();

    let connection: sact_runtime::PostgresConnection =
        serde_json::from_value(serde_json::json!({ "url": url })).unwrap();
    let catalog = PgCatalog::connect_lazy(&connection, "transform-catalog").unwrap();
    let load = catalog
        .load(std::slice::from_ref(&namespace))
        .await
        .unwrap();
    assert_eq!(load.generations, vec![Some(2)]);
    assert_eq!(load.rows.len(), 1);
    PinnedDefinition::verify(&load.rows[0]).unwrap();
    let exact = catalog
        .revision_by_digest(&namespace, &verified.digest)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(exact.definition, bytes);
    // The session refuses writes regardless of the role's grants.
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_with(
            <sqlx::postgres::PgConnectOptions as std::str::FromStr>::from_str(&url)
                .unwrap()
                .options([("default_transaction_read_only", "on")]),
        )
        .await
        .unwrap();
    assert!(
        sqlx::query("DELETE FROM transform_active_revisions WHERE tenant_id = $1")
            .bind(&namespace.tenant_id)
            .execute(&pool)
            .await
            .is_err()
    );
}

#[test]
fn public_job_namespace_is_a_valid_service_binding() {
    let mut config = settings();
    config.bindings.get_mut("sample-binding").unwrap().space_id = "valle:public".into();
    config.validate().unwrap();
}

#[tokio::test]
async fn mounted_authenticator_accepts_public_worker_identity() {
    use vtransform::auth::{Authenticator, MountedAuthenticator, PresentedCredential};
    let deployment = uuid::Uuid::nil();
    let auth = MountedAuthenticator::new(
        sact_runtime::MountedToken::from_bytes("test", b"0123456789abcdef0123456789abcdef")
            .unwrap(),
        deployment,
    );
    let credential = PresentedCredential {
        authorization: Some(sact_runtime::Secret::new(
            "Bearer 0123456789abcdef0123456789abcdef".into(),
        )),
        principal_id: Some("valle:vworker".into()),
        space_id: Some("valle:public".into()),
        deployment_id: Some(deployment.to_string()),
    };
    let context = auth.authenticate(&credential).await.unwrap();
    assert_eq!(context.principal_id, "valle:vworker");
    assert_eq!(context.space_id, "valle:public");
    for invalid in ["", "caller/escape", "caller with spaces", "caller\nforged"] {
        let mut bad = PresentedCredential {
            authorization: Some(sact_runtime::Secret::new(
                "Bearer 0123456789abcdef0123456789abcdef".into(),
            )),
            principal_id: Some(invalid.into()),
            space_id: Some("valle:public".into()),
            deployment_id: Some(deployment.to_string()),
        };
        assert!(auth.authenticate(&bad).await.is_err());
        bad.principal_id = Some("valle:vworker".into());
        bad.space_id = Some(invalid.into());
        assert!(auth.authenticate(&bad).await.is_err());
    }
}
