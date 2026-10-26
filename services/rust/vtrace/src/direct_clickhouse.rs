//! A direct ClickHouse row sink.
//!
//! # Why "direct"
//!
//! Vwriter owns durable writes in Valle: a caller hands it an immutable
//! object reference and a pinned binding, and it is the component that decides
//! what reaches a table. This sink does not do that — it opens its own
//! connection and appends rows itself, bypassing that path entirely.
//!
//! That is a deliberate stopgap, not a second opinion about who owns writes.
//! Vwriter's batch endpoint and its ClickHouse backend do not exist yet, and
//! an extraction service that emitted nothing until they did would be
//! unprovable. The name says which path this is so that nobody has to read the
//! constructor to find out, and [`FactSink`] is the seam a Vwriter-routed sink
//! drops into when there is one — the application above it changes not at all.
//!
//! # Parameterization
//!
//! The sink is generic over the row, not tied to [`Fact`]. Rendering
//! `JSONEachRow` and posting it is the same work whatever the row is, and
//! other services emitting other shapes should not each rewrite it. Only the
//! [`FactSink`] impl is fact-specific, and it is three lines.
//!
//! The statement is built from the *plan*, never from a request: the database
//! and table are pinned by the deployment and validated as unquoted SQL
//! identifiers before they get here, and the rows themselves travel in the
//! body as JSON rather than being interpolated into SQL.

use std::marker::PhantomData;

use async_trait::async_trait;
use sact_runtime::{ClickhouseConnection, Secret};
use serde::Serialize;

use crate::{BackendFailure, Fact, ports::FactSink};

/// The stable name this sink reports into logs and plan summaries.
///
/// Distinct from Vwriter's `clickhouse` backend on purpose: a log line saying
/// which one wrote a row is worth more than a tidy shared string.
pub const SINK_KIND: &str = "clickhouse_direct";

/// Appends rows of `R` straight into one pinned ClickHouse table.
pub struct DirectClickhouseSink<R> {
    http: reqwest::Client,
    endpoint: Secret<String>,
    username: Secret<String>,
    password: Option<Secret<String>>,
    insert_statement: String,
    row: PhantomData<fn(R)>,
}

impl<R> std::fmt::Debug for DirectClickhouseSink<R> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The statement is safe to show — it names a pinned table and no
        // credential — but the endpoint is not.
        formatter
            .debug_struct("DirectClickhouseSink")
            .field("insert_statement", &self.insert_statement)
            .finish_non_exhaustive()
    }
}

impl<R> DirectClickhouseSink<R> {
    /// `database` and `table` must already have passed
    /// [`SinkTarget::validate`](crate::SinkTarget::validate); they are
    /// interpolated into the statement.
    pub fn new(
        connection: &ClickhouseConnection,
        database: &str,
        table: &str,
    ) -> Result<Self, BackendFailure> {
        let http = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(60))
            .build()
            .map_err(|error| {
                BackendFailure::terminal("clickhouse_client_unbuildable", error.to_string())
            })?;

        Ok(Self {
            http,
            endpoint: connection.endpoint.clone(),
            username: connection.username.clone(),
            password: connection.password.clone(),
            insert_statement: format!("INSERT INTO {database}.{table} FORMAT JSONEachRow"),
            row: PhantomData,
        })
    }

    /// Cheap reachability check for a readiness probe.
    pub async fn check(&self) -> Result<(), BackendFailure> {
        self.execute("SELECT 1", String::new()).await
    }

    /// Sends one statement.
    ///
    /// The statement leads the body and the rows follow it, which is
    /// ClickHouse's own `INSERT … FORMAT JSONEachRow` convention over HTTP. It
    /// also keeps the endpoint out of any query-string building, so the
    /// provider URL is only ever handled as the opaque secret it is.
    async fn execute(&self, statement: &str, rows: String) -> Result<(), BackendFailure> {
        let body = if rows.is_empty() {
            statement.to_owned()
        } else {
            format!("{statement}\n{rows}")
        };

        let mut request = self
            .http
            .post(self.endpoint.expose())
            .header(reqwest::header::CONTENT_TYPE, "text/plain; charset=utf-8")
            .header("X-ClickHouse-User", self.username.expose())
            .body(body);
        if let Some(password) = &self.password {
            request = request.header("X-ClickHouse-Key", password.expose());
        }

        let response = request.send().await.map_err(|error| {
            BackendFailure::retryable(
                "clickhouse_unreachable",
                redact_endpoint(&error.to_string()),
            )
        })?;

        let status = response.status();
        if status.is_success() {
            return Ok(());
        }

        // ClickHouse puts the reason in the body, which is worth keeping for
        // an operator — a missing column or a type mismatch shows up here.
        let detail = response
            .text()
            .await
            .unwrap_or_else(|_| "no response body".to_owned());
        let message = format!("{status}: {}", detail.trim());
        Err(if status.is_server_error() || status.as_u16() == 429 {
            BackendFailure::retryable("clickhouse_unavailable", message)
        } else {
            BackendFailure::terminal("clickhouse_rejected", message)
        })
    }
}

impl<R: Serialize + Send + Sync> DirectClickhouseSink<R> {
    /// Appends a batch and returns how many rows were accepted.
    pub async fn append_rows(&self, rows: &[R]) -> Result<u64, BackendFailure> {
        if rows.is_empty() {
            return Ok(0);
        }

        let body = encode_rows(rows)?;
        self.execute(&self.insert_statement, body).await?;
        Ok(rows.len() as u64)
    }
}

#[async_trait]
impl FactSink for DirectClickhouseSink<Fact> {
    fn kind(&self) -> &'static str {
        SINK_KIND
    }

    async fn probe(&self) -> Result<(), BackendFailure> {
        self.check().await
    }

    async fn append(&self, facts: &[Fact]) -> Result<u64, BackendFailure> {
        self.append_rows(facts).await
    }
}

/// Renders a batch as newline-delimited JSON objects.
pub(crate) fn encode_rows<R: Serialize>(rows: &[R]) -> Result<String, BackendFailure> {
    let mut body = String::new();
    for row in rows {
        let rendered = serde_json::to_string(row)
            .map_err(|error| BackendFailure::terminal("row_unserializable", error.to_string()))?;
        body.push_str(&rendered);
        body.push('\n');
    }
    Ok(body)
}

/// Strips anything URL-shaped out of a transport error, for the same reason
/// the RPC client does: an internal endpoint is not a caller's, and may not be
/// an operator log's either.
fn redact_endpoint(message: &str) -> String {
    message
        .split_whitespace()
        .map(|word| {
            if word.contains("://") {
                "[endpoint]"
            } else {
                word
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        decode::DecodedTransfer,
        facts::transfer_fact,
        source::{InstructionPath, RawTransaction},
    };
    use chrono::Utc;
    use valle_core::facts::FACT_COLUMNS;

    fn fact() -> Fact {
        let transaction = RawTransaction {
            signature: "5Xy".into(),
            slot: 1,
            block_time: None,
            succeeded: true,
            account_keys: Vec::new(),
            instructions: Vec::new(),
            token_accounts: Vec::new(),
        };
        let transfer = DecodedTransfer {
            path: InstructionPath::top_level(0),
            checked: false,
            source_token_account: "S".into(),
            destination_token_account: "D".into(),
            authority: "A".into(),
            source_owner: Some("Sender".into()),
            destination_owner: Some("Receiver".into()),
            mint: Some("Mint".into()),
            amount_raw: 1,
            decimals: Some(0),
        };
        transfer_fact(&transaction, &transfer, "rpc_backfill", Utc::now())
    }

    #[test]
    fn a_batch_is_one_json_object_per_line() {
        let body = encode_rows(&[fact(), fact()]).unwrap();
        let lines: Vec<_> = body.lines().collect();

        assert_eq!(lines.len(), 2);
        for line in lines {
            let row: serde_json::Value = serde_json::from_str(line).unwrap();
            assert_eq!(row["subject_type"], "wallet");
            assert_eq!(row["predicate"], "transferred_to");
        }
    }

    #[test]
    fn every_column_of_the_table_is_present_in_a_row() {
        let body = encode_rows(&[fact()]).unwrap();
        let row: serde_json::Value = serde_json::from_str(body.trim()).unwrap();
        let object = row.as_object().unwrap();

        // The column list comes from Valle Core, so the table and this sink
        // cannot drift apart without that assertion failing.
        for column in FACT_COLUMNS {
            assert!(object.contains_key(column), "missing column {column}");
        }
        assert_eq!(
            object.len(),
            FACT_COLUMNS.len(),
            "a column the table does not have: {object:?}"
        );
    }

    #[test]
    fn the_sink_encodes_any_row_not_only_a_fact() {
        // The parameterization is the point: a service emitting some other
        // shape reuses this without a fact in sight.
        #[derive(Serialize)]
        struct Row {
            id: u32,
            label: &'static str,
        }

        let body = encode_rows(&[Row {
            id: 1,
            label: "one",
        }])
        .unwrap();
        assert_eq!(body.trim(), r#"{"id":1,"label":"one"}"#);
    }

    #[test]
    fn an_empty_batch_is_not_an_insert() {
        assert_eq!(encode_rows::<Fact>(&[]).unwrap(), "");
    }
}
