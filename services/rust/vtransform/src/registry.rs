use crate::{
    config::{TransformBinding, TransformSettings},
    definition::{CatalogRow, PinnedDefinition},
};
use anyhow::{Context, Result, ensure};
use arc_swap::ArcSwapOption;
use async_trait::async_trait;
use sact_runtime::PostgresConnection;
use sqlx::{
    PgPool, Row,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use std::{collections::BTreeMap, str::FromStr, sync::Arc, time::Duration};
use valle_core::{
    objects::ContentDigest,
    services::{TransformNamespace, TransformRef},
};

/// Upper bound on active definitions in one snapshot. Definitions are small,
/// but a snapshot is held in memory by every replica.
pub const MAXIMUM_SNAPSHOT_DEFINITIONS: usize = 4_096;

/// A consistent read of the catalog for a set of namespaces.
#[derive(Debug, Clone, Default)]
pub struct CatalogLoad {
    /// One per namespace, in the order requested. `None` means nothing was
    /// ever registered there.
    pub generations: Vec<Option<i64>>,
    /// Every active revision in the requested namespaces.
    pub rows: Vec<CatalogRow>,
}

/// Where definitions come from. Read-only by construction: nothing here can
/// register, activate, or alter a revision.
#[async_trait]
pub trait CatalogSource: Send + Sync {
    async fn generations(&self, namespaces: &[TransformNamespace]) -> Result<Vec<Option<i64>>>;
    async fn load(&self, namespaces: &[TransformNamespace]) -> Result<CatalogLoad>;
    async fn revision_by_digest(
        &self,
        namespace: &TransformNamespace,
        digest: &ContentDigest,
    ) -> Result<Option<CatalogRow>>;
}

type Key = (TransformNamespace, String);

/// One validated, complete view of the active catalog. Never mutated after
/// construction; replaced whole.
#[derive(Debug, Default)]
struct Snapshot {
    generations: Vec<Option<i64>>,
    by_digest: BTreeMap<Key, Arc<PinnedDefinition>>,
    active: BTreeMap<Key, Arc<PinnedDefinition>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PollOutcome {
    Unchanged,
    Loaded { definitions: usize },
}

#[derive(Debug, thiserror::Error)]
pub enum ResolveError {
    #[error("the pinned transform revision does not exist in the binding's namespace")]
    NotFound,
    #[error("the pinned transform revision does not match the job or its binding")]
    Mismatch,
    #[error("the catalog returned a transform revision that failed verification")]
    Corrupt,
    #[error("the transform catalog is unavailable")]
    Unavailable,
}

/// Polls the catalog generation and atomically swaps in a complete, fully
/// validated snapshot when it moves. A snapshot that fails validation is
/// discarded and the previous one keeps serving. Invocations resolve the
/// job's exact digest and hold their own `Arc`, so a swap never changes a
/// definition mid-invocation.
pub struct TransformRegistry {
    namespaces: Vec<TransformNamespace>,
    source: Arc<dyn CatalogSource>,
    current: ArcSwapOption<Snapshot>,
}

impl TransformRegistry {
    pub fn new(settings: &TransformSettings, source: Arc<dyn CatalogSource>) -> Self {
        Self {
            namespaces: settings.namespaces(),
            source,
            current: ArcSwapOption::empty(),
        }
    }

    /// Whether a validated snapshot has ever been loaded.
    pub fn is_loaded(&self) -> bool {
        self.current.load().is_some()
    }

    pub fn count(&self) -> usize {
        self.current
            .load_full()
            .map_or(0, |snapshot| snapshot.active.len())
    }

    /// The active revision of `transform_id` in the current snapshot.
    pub fn active(
        &self,
        namespace: &TransformNamespace,
        transform_id: &str,
    ) -> Option<Arc<PinnedDefinition>> {
        self.current.load_full().and_then(|snapshot| {
            snapshot
                .active
                .get(&(namespace.clone(), transform_id.to_owned()))
                .cloned()
        })
    }

    /// One poll: reload only when a namespace generation moved. Any error —
    /// unreachable catalog or a malformed row — leaves the current snapshot
    /// in place.
    pub async fn poll(&self) -> Result<PollOutcome> {
        let generations = self.source.generations(&self.namespaces).await?;
        if let Some(snapshot) = self.current.load_full()
            && snapshot.generations == generations
        {
            return Ok(PollOutcome::Unchanged);
        }
        let load = self.source.load(&self.namespaces).await?;
        let snapshot = self.build(load)?;
        let definitions = snapshot.active.len();
        self.current.store(Some(Arc::new(snapshot)));
        Ok(PollOutcome::Loaded { definitions })
    }

    /// Polls forever at `interval`, logging rejected reloads.
    pub fn spawn_polling(self: &Arc<Self>, interval: Duration) -> tokio::task::JoinHandle<()> {
        let registry = Arc::clone(self);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                match registry.poll().await {
                    Ok(PollOutcome::Unchanged) => {}
                    Ok(PollOutcome::Loaded { definitions }) => {
                        tracing::info!(definitions, "transform catalog snapshot loaded")
                    }
                    Err(error) => tracing::warn!(
                        %error,
                        "transform catalog reload rejected; previous snapshot retained"
                    ),
                }
            }
        })
    }

    /// Resolves the exact revision a job was pinned to.
    ///
    /// The snapshot answers first. A digest it does not hold — activated after
    /// the last poll, or no longer active but still owed to a queued job — is
    /// fetched directly and verified the same way before it is used.
    pub async fn resolve(
        &self,
        binding: &TransformBinding,
        reference: &TransformRef,
    ) -> Result<Arc<PinnedDefinition>, ResolveError> {
        reference.validate().map_err(|_| ResolveError::Mismatch)?;
        let namespace = &binding.transform_namespace;
        let key = (namespace.clone(), reference.digest.hex().to_owned());
        let cached = self
            .current
            .load_full()
            .and_then(|snapshot| snapshot.by_digest.get(&key).cloned());
        let pinned = match cached {
            Some(pinned) => pinned,
            None => {
                let row = self
                    .source
                    .revision_by_digest(namespace, &reference.digest)
                    .await
                    .map_err(|error| {
                        tracing::warn!(%error, "exact transform revision fetch failed");
                        ResolveError::Unavailable
                    })?
                    .ok_or(ResolveError::NotFound)?;
                if row.namespace != *namespace {
                    return Err(ResolveError::NotFound);
                }
                Arc::new(PinnedDefinition::verify(&row).map_err(|error| {
                    tracing::error!(%error, "catalog revision failed verification");
                    ResolveError::Corrupt
                })?)
            }
        };
        if !pinned.matches(reference)
            || pinned.definition.input_contract != binding.input_contract
            || pinned.definition.output_contract != binding.output_contract
        {
            return Err(ResolveError::Mismatch);
        }
        Ok(pinned)
    }

    fn build(&self, load: CatalogLoad) -> Result<Snapshot> {
        ensure!(
            load.generations.len() == self.namespaces.len(),
            "catalog returned generations for the wrong namespaces"
        );
        ensure!(
            load.rows.len() <= MAXIMUM_SNAPSHOT_DEFINITIONS,
            "catalog snapshot exceeds {MAXIMUM_SNAPSHOT_DEFINITIONS} active definitions"
        );
        let mut snapshot = Snapshot {
            generations: load.generations,
            ..Snapshot::default()
        };
        for row in &load.rows {
            ensure!(
                self.namespaces.contains(&row.namespace),
                "catalog returned a revision outside this service's namespaces"
            );
            let pinned = Arc::new(PinnedDefinition::verify(row).with_context(|| {
                format!(
                    "transform `{}` revision {} is invalid",
                    row.transform_id, row.revision
                )
            })?);
            let id_key = (row.namespace.clone(), pinned.definition.id.clone());
            ensure!(
                snapshot
                    .active
                    .insert(id_key, Arc::clone(&pinned))
                    .is_none(),
                "transform `{}` has more than one active revision",
                row.transform_id
            );
            let digest_key = (row.namespace.clone(), pinned.digest.hex().to_owned());
            ensure!(
                snapshot.by_digest.insert(digest_key, pinned).is_none(),
                "catalog returned one digest twice"
            );
        }
        Ok(snapshot)
    }
}

/// The PostgreSQL catalog Valled owns, read through a session that refuses
/// writes even if the mounted role could perform them.
pub struct PgCatalog {
    pool: PgPool,
}

const SELECT_GENERATION: &str = "SELECT generation FROM transform_catalog_generations \
     WHERE tenant_id = $1 AND space_id = $2";
const SELECT_ACTIVE: &str = r#"
SELECT revision.transform_id, revision.revision, revision.digest,
       revision.input_contract, revision.output_contract, revision.definition
FROM transform_active_revisions AS active
JOIN transform_revisions AS revision
  USING (tenant_id, space_id, transform_id, revision)
WHERE active.tenant_id = $1 AND active.space_id = $2
ORDER BY revision.transform_id
"#;
const SELECT_BY_DIGEST: &str = r#"
SELECT transform_id, revision, digest, input_contract, output_contract, definition
FROM transform_revisions
WHERE tenant_id = $1 AND space_id = $2 AND digest = $3
"#;

impl PgCatalog {
    pub fn connect_lazy(connection: &PostgresConnection, resource_id: &str) -> Result<Self> {
        connection.validate(resource_id)?;
        let options = PgConnectOptions::from_str(connection.url.expose())
            .map_err(|_| anyhow::anyhow!("invalid PostgreSQL catalog connection URL"))?
            .options([
                ("default_transaction_read_only", "on"),
                ("statement_timeout", "5000"),
            ]);
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .acquire_timeout(Duration::from_secs(5))
            .connect_lazy_with(options);
        Ok(Self { pool })
    }

    pub fn from_pool(pool: PgPool) -> Self {
        Self { pool }
    }
}

#[async_trait]
impl CatalogSource for PgCatalog {
    async fn generations(&self, namespaces: &[TransformNamespace]) -> Result<Vec<Option<i64>>> {
        let mut connection = self.pool.acquire().await?;
        let mut generations = Vec::with_capacity(namespaces.len());
        for namespace in namespaces {
            generations.push(
                sqlx::query_scalar::<_, i64>(SELECT_GENERATION)
                    .bind(&namespace.tenant_id)
                    .bind(&namespace.space_id)
                    .fetch_optional(&mut *connection)
                    .await?,
            );
        }
        Ok(generations)
    }

    async fn load(&self, namespaces: &[TransformNamespace]) -> Result<CatalogLoad> {
        // One repeatable-read snapshot, so each generation describes exactly
        // the rows read beside it.
        let mut transaction = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *transaction)
            .await?;
        let mut load = CatalogLoad::default();
        for namespace in namespaces {
            load.generations.push(
                sqlx::query_scalar::<_, i64>(SELECT_GENERATION)
                    .bind(&namespace.tenant_id)
                    .bind(&namespace.space_id)
                    .fetch_optional(&mut *transaction)
                    .await?,
            );
            let rows = sqlx::query(SELECT_ACTIVE)
                .bind(&namespace.tenant_id)
                .bind(&namespace.space_id)
                .fetch_all(&mut *transaction)
                .await?;
            for row in rows {
                load.rows.push(catalog_row(namespace, &row)?);
            }
        }
        transaction.rollback().await?;
        Ok(load)
    }

    async fn revision_by_digest(
        &self,
        namespace: &TransformNamespace,
        digest: &ContentDigest,
    ) -> Result<Option<CatalogRow>> {
        sqlx::query(SELECT_BY_DIGEST)
            .bind(&namespace.tenant_id)
            .bind(&namespace.space_id)
            .bind(digest.hex())
            .fetch_optional(&self.pool)
            .await?
            .map(|row| catalog_row(namespace, &row))
            .transpose()
    }
}

fn catalog_row(namespace: &TransformNamespace, row: &sqlx::postgres::PgRow) -> Result<CatalogRow> {
    Ok(CatalogRow {
        namespace: namespace.clone(),
        transform_id: row.try_get("transform_id")?,
        revision: row.try_get("revision")?,
        digest: row.try_get("digest")?,
        input_contract: row.try_get("input_contract")?,
        output_contract: row.try_get("output_contract")?,
        definition: row.try_get("definition")?,
    })
}
