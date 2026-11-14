//! Atomic fact + receipt commit. Replaying an uncertain commit reads its receipt.
use crate::fact_engine::{FactAssertion, FactBatch};
use anyhow::{Result, ensure};
use sact_runtime::PostgresConnection;
use serde::{Deserialize, Serialize};
use sqlx::{
    PgPool, Postgres, QueryBuilder, Row,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use std::{str::FromStr, time::Duration};
use valle_core::services::{NativeServiceResult, TransformNamespace};

#[derive(Clone)]
pub struct FactStore {
    pub pool: PgPool,
}
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FactQuery {
    pub binding_id: String,
    pub subject: Option<String>,
    pub predicate: Option<String>,
    pub object: Option<String>,
    pub after: Option<String>,
    pub limit: u32,
}
impl FactQuery {
    pub fn validate(&self) -> Result<()> {
        ensure!((1..=100).contains(&self.limit), "query limit must be 1-100");
        for v in [&self.subject, &self.predicate, &self.object, &self.after]
            .into_iter()
            .flatten()
        {
            ensure!(
                !v.is_empty() && v.len() <= 4096 && !v.chars().any(char::is_control),
                "invalid fact query filter"
            );
        }
        Ok(())
    }
}
#[derive(Debug, Serialize, Deserialize)]
pub struct FactPage {
    pub facts: Vec<FactAssertion>,
    pub next_after: Option<String>,
}
pub struct CommitContext<'a> {
    pub deployment: &'a str,
    pub binding: &'a str,
    pub idempotency_key: &'a str,
    pub fingerprint: &'a str,
    pub scope_key: &'a str,
}
impl FactStore {
    pub fn connect_lazy(connection: &PostgresConnection, resource: &str) -> Result<Self> {
        connection.validate(resource)?;
        let options = PgConnectOptions::from_str(connection.url.expose())
            .map_err(|_| anyhow::anyhow!("invalid fact store PostgreSQL connection"))?
            .options([("statement_timeout", "10000"), ("lock_timeout", "5000")]);
        Ok(Self {
            pool: PgPoolOptions::new()
                .max_connections(4)
                .acquire_timeout(Duration::from_secs(10))
                .connect_lazy_with(options),
        })
    }
    pub async fn migrate(&self) -> Result<()> {
        sqlx::migrate!("./migrations").run(&self.pool).await?;
        Ok(())
    }
    pub async fn check(&self) -> Result<()> {
        sqlx::query("SELECT fact_id FROM fact_assertions LIMIT 0")
            .execute(&self.pool)
            .await?;
        sqlx::query("SELECT fingerprint FROM fact_execution_receipts LIMIT 0")
            .execute(&self.pool)
            .await?;
        Ok(())
    }
    pub async fn lookup(
        &self,
        deployment: &str,
        binding: &str,
        key: &str,
        fingerprint: &str,
    ) -> Result<Option<NativeServiceResult>> {
        let row = sqlx::query("SELECT fingerprint,result FROM fact_execution_receipts WHERE deployment_id=$1 AND binding_id=$2 AND idempotency_key=$3")
            .bind(deployment).bind(binding).bind(key).fetch_optional(&self.pool).await?;
        row.map(|r| {
            ensure!(
                r.try_get::<String, _>("fingerprint")? == fingerprint,
                "fact idempotency conflict"
            );
            Ok(serde_json::from_value(r.try_get("result")?)?)
        })
        .transpose()
    }
    pub async fn commit(
        &self,
        context: CommitContext<'_>,
        batch: &FactBatch,
        result: &NativeServiceResult,
    ) -> Result<NativeServiceResult> {
        let CommitContext {
            deployment,
            binding,
            idempotency_key: key,
            fingerprint,
            scope_key,
        } = context;
        let mut tx = self.pool.begin().await?;
        // The receipt insert serializes replicas for one idempotency identity.
        // A losing replica must compare the winner before it writes any facts.
        let inserted = sqlx::query("INSERT INTO fact_execution_receipts (deployment_id,binding_id,idempotency_key,fingerprint,result) VALUES ($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING")
            .bind(deployment).bind(binding).bind(key).bind(fingerprint).bind(serde_json::to_value(result)?)
            .execute(&mut *tx).await?.rows_affected();
        if inserted == 0 {
            let stored = sqlx::query("SELECT fingerprint,result FROM fact_execution_receipts WHERE deployment_id=$1 AND binding_id=$2 AND idempotency_key=$3")
                .bind(deployment).bind(binding).bind(key).fetch_one(&mut *tx).await?;
            ensure!(
                stored.try_get::<String, _>("fingerprint")? == fingerprint,
                "fact idempotency conflict"
            );
            let previous: NativeServiceResult = serde_json::from_value(stored.try_get("result")?)?;
            ensure!(previous == *result, "fact replay result conflict");
            tx.commit().await?;
            return Ok(previous);
        }
        for fact in &batch.assertions {
            let record = serde_json::to_value(fact)?;
            sqlx::query("INSERT INTO fact_assertions (tenant_id,space_id,scope_key,fact_id,subject,predicate,definition_id,definition_revision,record) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT DO NOTHING")
                .bind(&batch.namespace.tenant_id).bind(&batch.namespace.space_id).bind(scope_key)
                .bind(&fact.fact_id).bind(&fact.subject).bind(&fact.predicate).bind(&batch.definition.id)
                .bind(i32::try_from(batch.definition.revision)?).bind(&record).execute(&mut *tx).await?;
            let stored: serde_json::Value = sqlx::query_scalar("SELECT record FROM fact_assertions WHERE tenant_id=$1 AND space_id=$2 AND scope_key=$3 AND fact_id=$4")
                .bind(&batch.namespace.tenant_id).bind(&batch.namespace.space_id).bind(scope_key).bind(&fact.fact_id).fetch_one(&mut *tx).await?;
            ensure!(stored == record, "fact identity conflict");
        }
        tx.commit().await?;
        Ok(result.clone())
    }
    pub async fn query(
        &self,
        namespace: &TransformNamespace,
        scope_key: &str,
        query: &FactQuery,
    ) -> Result<FactPage> {
        query.validate()?;
        let mut statement = QueryBuilder::<Postgres>::new(
            "SELECT record FROM fact_assertions WHERE tenant_id = ",
        );
        statement.push_bind(&namespace.tenant_id)
            .push(" AND space_id = ").push_bind(&namespace.space_id)
            .push(" AND scope_key = ").push_bind(scope_key);
        for (clause, value) in [
            (" AND subject = ", &query.subject),
            (" AND predicate = ", &query.predicate),
            (" AND fact_id > ", &query.after),
        ] {
            if let Some(value) = value {
                statement.push(clause).push_bind(value);
            }
        }
        if let Some(object) = &query.object {
            statement.push(" AND md5(record->>'object') = md5(").push_bind(object)
                .push(") AND (record->>'object') = ").push_bind(object);
        }
        let records: Vec<serde_json::Value> = statement
            .push(" ORDER BY fact_id LIMIT ")
            .push_bind(i64::from(query.limit) + 1)
            .build_query_scalar()
            .fetch_all(&self.pool)
            .await?;
        let has_more = records.len() > query.limit as usize;
        let facts = records
            .into_iter()
            .take(query.limit as usize)
            .map(serde_json::from_value)
            .collect::<Result<Vec<FactAssertion>, _>>()?;
        let page = FactPage {
            next_after: if has_more {
                facts.last().map(|f| f.fact_id.clone())
            } else {
                None
            },
            facts,
        };
        ensure!(
            serde_json::to_vec(&page)?.len() <= 1024 * 1024,
            "fact query page exceeds byte limit; reduce limit"
        );
        Ok(page)
    }
}
