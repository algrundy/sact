//! The plain-RPC backfill datasource.
//!
//! ```text
//! getSignaturesForAddress (paged, newest first)
//!     ↓  a page of signatures
//! getTransaction (bounded concurrency, emitted in page order)
//!     ↓
//! normalize ─▶ RawTransaction ─▶ SourceEvent::Transaction
//!     ↓  when the ceiling or the end of history is reached
//! SourceEvent::Exhausted { next_cursor }
//! ```
//!
//! The producer runs in its own task and writes into the stream's channel, so
//! paging continues while the pipeline decodes what has already arrived, and
//! so a slow decoder applies backpressure instead of letting an address's
//! whole history accumulate in memory.
//!
//! This is the only module in the service that knows what JSON-RPC is.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sact_runtime::{Secret, SolanaRpcConnection};
use serde::Deserialize;

use crate::source::{
    AccountKey, BackendFailure, DataSource, InstructionPath, RawInstruction, RawTransaction,
    SourceEvent, SourceRequest, TokenAccountSnapshot, TransactionStream,
};

/// The stable name this source reports into logs and fact provenance.
pub const SOURCE_KIND: &str = "rpc_backfill";

/// The largest page `getSignaturesForAddress` accepts.
const MAXIMUM_PAGE: u32 = 1_000;
/// Frames buffered between the producer and the decoder.
const STREAM_CAPACITY: usize = 64;

/// Tuning a deployment pins, never a caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RpcSettings {
    /// Signatures requested per `getSignaturesForAddress` page.
    pub page_size: u32,
    /// In-flight `getTransaction` calls. Providers rate limit, and an
    /// investigator waiting on a trace is not served by being throttled.
    pub concurrency: u8,
    /// Attempts per call, including the first.
    pub maximum_attempts: u8,
    pub request_timeout: Duration,
    /// The highest transaction version this build will ask a node to return.
    ///
    /// A node refuses the whole `getTransaction` call — it does not skip the
    /// transaction — when it holds a version above this, so a value that has
    /// fallen behind the cluster fails a trace outright rather than degrading.
    /// Raising it is an assertion that [`normalize_response`] handles that
    /// version's message shape, which is why it is a pinned setting and not a
    /// constant.
    pub max_supported_transaction_version: u8,
}

impl Default for RpcSettings {
    fn default() -> Self {
        Self {
            page_size: MAXIMUM_PAGE,
            concurrency: 8,
            maximum_attempts: 4,
            request_timeout: Duration::from_secs(30),
            // v1 is live on mainnet. Its message carries the same
            // `accountKeys`, `header`, and `instructions` that v0 does, plus
            // fields this service does not read.
            max_supported_transaction_version: 1,
        }
    }
}

/// A Solana JSON-RPC endpoint, used as a backfill source.
pub struct RpcDataSource {
    client: Arc<RpcClient>,
    settings: RpcSettings,
}

impl std::fmt::Debug for RpcDataSource {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never the endpoint: it commonly carries the provider's API key.
        formatter
            .debug_struct("RpcDataSource")
            .field("settings", &self.settings)
            .finish()
    }
}

impl RpcDataSource {
    pub fn new(
        connection: &SolanaRpcConnection,
        commitment: &str,
        settings: RpcSettings,
    ) -> Result<Self, BackendFailure> {
        let http = reqwest::Client::builder()
            .timeout(settings.request_timeout)
            .build()
            .map_err(|error| {
                BackendFailure::terminal("rpc_client_unbuildable", error.to_string())
            })?;

        Ok(Self {
            client: Arc::new(RpcClient {
                http,
                endpoint: connection.endpoint.clone(),
                bearer_token: connection.bearer_token.clone(),
                commitment: commitment.to_owned(),
                maximum_attempts: settings.maximum_attempts.max(1),
                max_supported_transaction_version: settings.max_supported_transaction_version,
            }),
            settings,
        })
    }
}

#[async_trait]
impl DataSource for RpcDataSource {
    fn kind(&self) -> &'static str {
        SOURCE_KIND
    }

    async fn probe(&self) -> Result<(), BackendFailure> {
        // Cheap, unauthenticated, and answered by every provider.
        let _: String = self.client.call("getHealth", serde_json::json!([])).await?;
        Ok(())
    }

    async fn open(&self, request: &SourceRequest) -> Result<TransactionStream, BackendFailure> {
        let (sender, stream) = TransactionStream::channel(STREAM_CAPACITY);
        let client = self.client.clone();
        let settings = self.settings;
        let request = request.clone();

        tokio::spawn(async move {
            let outcome = backfill(&client, &settings, &request, &sender).await;
            // A send failure means the consumer went away, which is not an
            // error worth reporting to a consumer that is not there.
            let _ = match outcome {
                Ok(next_cursor) => {
                    sender
                        .send(Ok(SourceEvent::Exhausted { next_cursor }))
                        .await
                }
                Err(failure) => sender.send(Err(failure)).await,
            };
        });

        Ok(stream)
    }
}

/// Walks an address's history backwards, emitting transactions as they arrive.
///
/// Returns the cursor a follow-up trace should resume from: `Some` when the
/// ceiling stopped the walk before history ran out, `None` when the address is
/// fully walked.
async fn backfill(
    client: &RpcClient,
    settings: &RpcSettings,
    request: &SourceRequest,
    sender: &tokio::sync::mpsc::Sender<Result<SourceEvent, BackendFailure>>,
) -> Result<Option<String>, BackendFailure> {
    let page_size = settings.page_size.clamp(1, MAXIMUM_PAGE);
    let mut before = request.cursor.clone();
    let mut remaining = request.maximum_signatures;

    while remaining > 0 {
        let limit = page_size.min(remaining);
        let page = client
            .signatures_for_address(
                &request.address,
                limit,
                before.as_deref(),
                request.until.as_deref(),
            )
            .await?;
        if page.is_empty() {
            // History ran out rather than the ceiling being reached, so there
            // is nothing to resume from.
            return Ok(None);
        }

        let exhausted_history = (page.len() as u32) < limit;
        let last = page[page.len() - 1].signature.clone();

        // Fetch in bounded groups and emit in page order, so a trace reads
        // newest-to-oldest however many calls are in flight.
        for group in page.chunks(usize::from(settings.concurrency.max(1))) {
            let mut fetches = Vec::with_capacity(group.len());
            for entry in group {
                let client = client.clone();
                let signature = entry.signature.clone();
                fetches.push(tokio::spawn(
                    async move { client.transaction(&signature).await },
                ));
            }

            for (entry, fetch) in group.iter().zip(fetches) {
                let fetched = fetch.await.map_err(|error| {
                    BackendFailure::retryable("rpc_fetch_panicked", error.to_string())
                })??;
                let Some(transaction) = fetched else {
                    // A ledger-pruned or otherwise unavailable signature. Not
                    // a failure of the trace, but not something to pass off as
                    // an address having no activity either.
                    tracing::warn!(
                        signature = %entry.signature,
                        "transaction unavailable from this RPC endpoint; skipped"
                    );
                    continue;
                };
                if sender
                    .send(Ok(SourceEvent::Transaction(Box::new(transaction))))
                    .await
                    .is_err()
                {
                    return Ok(None);
                }
            }
        }

        remaining -= page.len() as u32;
        before = Some(last);

        if exhausted_history {
            return Ok(None);
        }
    }

    Ok(before)
}

/// A minimal Solana JSON-RPC client.
///
/// Hand-rolled rather than taken from `solana-client`, which would pull the
/// whole Agave client stack in for two methods. The two are the entire RPC
/// surface this service needs.
struct RpcClient {
    http: reqwest::Client,
    endpoint: Secret<String>,
    bearer_token: Option<Secret<String>>,
    commitment: String,
    maximum_attempts: u8,
    max_supported_transaction_version: u8,
}

impl Clone for RpcClient {
    fn clone(&self) -> Self {
        Self {
            http: self.http.clone(),
            endpoint: self.endpoint.clone(),
            bearer_token: self.bearer_token.clone(),
            commitment: self.commitment.clone(),
            maximum_attempts: self.maximum_attempts,
            max_supported_transaction_version: self.max_supported_transaction_version,
        }
    }
}

impl RpcClient {
    async fn call<T: serde::de::DeserializeOwned>(
        &self,
        method: &str,
        params: serde_json::Value,
    ) -> Result<T, BackendFailure> {
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": method,
            "params": params,
        });

        let mut attempt = 1;
        loop {
            match self.attempt(&body).await {
                Ok(value) => {
                    return serde_json::from_value(value).map_err(|error| {
                        BackendFailure::terminal(
                            "rpc_response_unexpected",
                            format!("{method}: {error}"),
                        )
                    });
                }
                Err(failure) if failure.is_retryable() && attempt < self.maximum_attempts => {
                    // Exponential, and deliberately not jittered: a single
                    // trace is not a thundering herd, and predictable backoff
                    // is easier to reason about from a log.
                    let wait = Duration::from_millis(250 * u64::from(1u32 << (attempt - 1) as u16));
                    tracing::warn!(method, attempt, %failure, "retrying RPC call");
                    tokio::time::sleep(wait).await;
                    attempt += 1;
                }
                Err(failure) => return Err(failure),
            }
        }
    }

    async fn attempt(&self, body: &serde_json::Value) -> Result<serde_json::Value, BackendFailure> {
        let mut request = self.http.post(self.endpoint.expose()).json(body);
        if let Some(token) = &self.bearer_token {
            request = request.bearer_auth(token.expose());
        }

        let response = request.send().await.map_err(|error| {
            // Transport failures are retryable; the endpoint itself never
            // appears in the message, because this string reaches an operator
            // log and may reach a private error detail.
            BackendFailure::retryable("rpc_unreachable", redact_endpoint(&error.to_string()))
        })?;

        let status = response.status();
        if status.as_u16() == 429 || status.is_server_error() {
            return Err(BackendFailure::retryable(
                "rpc_unavailable",
                format!("endpoint returned {status}"),
            ));
        }
        if !status.is_success() {
            return Err(BackendFailure::terminal(
                "rpc_rejected",
                format!("endpoint returned {status}"),
            ));
        }

        let envelope: RpcEnvelope = response.json().await.map_err(|error| {
            BackendFailure::terminal("rpc_response_malformed", error.to_string())
        })?;
        if let Some(error) = envelope.error {
            // A node that has not caught up, or is rate limiting through the
            // JSON-RPC error channel rather than HTTP status.
            let retryable = matches!(error.code, -32005 | -32004 | -32603);
            let message = format!("{} ({})", error.message, error.code);
            return Err(if retryable {
                BackendFailure::retryable("rpc_error", message)
            } else {
                BackendFailure::terminal("rpc_error", message)
            });
        }
        envelope
            .result
            .ok_or_else(|| BackendFailure::terminal("rpc_response_empty", "no result field"))
    }

    async fn signatures_for_address(
        &self,
        address: &str,
        limit: u32,
        before: Option<&str>,
        until: Option<&str>,
    ) -> Result<Vec<SignatureEntry>, BackendFailure> {
        let mut options = serde_json::Map::new();
        options.insert("limit".into(), limit.into());
        options.insert("commitment".into(), self.commitment.clone().into());
        if let Some(before) = before {
            options.insert("before".into(), before.into());
        }
        if let Some(until) = until {
            options.insert("until".into(), until.into());
        }

        self.call(
            "getSignaturesForAddress",
            serde_json::json!([address, serde_json::Value::Object(options)]),
        )
        .await
    }

    async fn transaction(&self, signature: &str) -> Result<Option<RawTransaction>, BackendFailure> {
        let response: Option<TransactionResponse> = self
            .call(
                "getTransaction",
                serde_json::json!([
                    signature,
                    {
                        "encoding": "json",
                        "commitment": self.commitment,
                        // Without this, the node refuses every versioned
                        // transaction rather than returning it.
                        "maxSupportedTransactionVersion": self.max_supported_transaction_version,
                    }
                ]),
            )
            .await?;

        response
            .map(|response| normalize(signature, response))
            .transpose()
    }
}

/// Strips anything URL-shaped out of a transport error.
///
/// `reqwest` puts the request URL in its `Display`, and for Helius or
/// QuickNode that URL *is* the API key.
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

// ---------------------------------------------------------------------------
// Wire types. Only the fields this service reads are declared; the RPC
// response carries a great deal more that it has no business depending on.
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct RpcEnvelope {
    #[serde(default)]
    result: Option<serde_json::Value>,
    #[serde(default)]
    error: Option<RpcError>,
}

#[derive(Deserialize)]
struct RpcError {
    code: i64,
    message: String,
}

#[derive(Debug, Clone, Deserialize)]
struct SignatureEntry {
    signature: String,
}

#[derive(Deserialize)]
struct TransactionResponse {
    slot: u64,
    #[serde(rename = "blockTime")]
    block_time: Option<i64>,
    transaction: WireTransaction,
    meta: Option<WireMeta>,
}

#[derive(Deserialize)]
struct WireTransaction {
    message: WireMessage,
}

#[derive(Deserialize)]
struct WireMessage {
    #[serde(rename = "accountKeys")]
    account_keys: Vec<String>,
    header: WireHeader,
    instructions: Vec<WireInstruction>,
}

#[derive(Deserialize)]
struct WireHeader {
    #[serde(rename = "numRequiredSignatures")]
    num_required_signatures: u8,
    #[serde(rename = "numReadonlySignedAccounts")]
    num_readonly_signed: u8,
    #[serde(rename = "numReadonlyUnsignedAccounts")]
    num_readonly_unsigned: u8,
}

#[derive(Deserialize)]
struct WireInstruction {
    #[serde(rename = "programIdIndex")]
    program_id_index: u8,
    #[serde(default)]
    accounts: Vec<u8>,
    #[serde(default)]
    data: String,
    #[serde(rename = "stackHeight", default)]
    stack_height: Option<u32>,
}

#[derive(Deserialize)]
struct WireMeta {
    #[serde(default)]
    err: Option<serde_json::Value>,
    #[serde(rename = "innerInstructions", default)]
    inner_instructions: Option<Vec<WireInnerInstructions>>,
    #[serde(rename = "loadedAddresses", default)]
    loaded_addresses: Option<WireLoadedAddresses>,
    #[serde(rename = "preTokenBalances", default)]
    pre_token_balances: Option<Vec<WireTokenBalance>>,
    #[serde(rename = "postTokenBalances", default)]
    post_token_balances: Option<Vec<WireTokenBalance>>,
}

#[derive(Deserialize)]
struct WireInnerInstructions {
    index: u32,
    instructions: Vec<WireInstruction>,
}

#[derive(Deserialize, Default)]
struct WireLoadedAddresses {
    #[serde(default)]
    writable: Vec<String>,
    #[serde(default)]
    readonly: Vec<String>,
}

#[derive(Deserialize)]
struct WireTokenBalance {
    #[serde(rename = "accountIndex")]
    account_index: u8,
    mint: String,
    #[serde(default)]
    owner: Option<String>,
    #[serde(rename = "uiTokenAmount")]
    ui_token_amount: WireUiTokenAmount,
}

#[derive(Deserialize)]
struct WireUiTokenAmount {
    decimals: u8,
}

/// Normalizes one `getTransaction` response document.
///
/// Public because this is the entire RPC wire-format dependency, and having it
/// callable means a fixture, a replay tool, or a test can drive the rest of
/// the pipeline through the real normalizer without a network.
pub fn normalize_response(
    signature: &str,
    document: serde_json::Value,
) -> Result<RawTransaction, BackendFailure> {
    let response: TransactionResponse = serde_json::from_value(document).map_err(|error| {
        BackendFailure::terminal(
            "rpc_response_unexpected",
            format!("getTransaction: {error}"),
        )
    })?;
    normalize(signature, response)
}

/// Turns an RPC transaction into the source-agnostic [`RawTransaction`].
///
/// This is the whole of the wire-format dependency: a Yellowstone adapter
/// would write its own function with this signature and nothing downstream
/// would change.
fn normalize(
    signature: &str,
    response: TransactionResponse,
) -> Result<RawTransaction, BackendFailure> {
    let meta = response.meta;
    let loaded = meta
        .as_ref()
        .and_then(|meta| meta.loaded_addresses.as_ref());

    let account_keys = account_keys(&response.transaction.message, loaded);

    // Top-level instructions first, then each inner list under the outer
    // instruction that produced it — the order a reader expects, and the order
    // the instruction paths describe.
    let mut instructions = Vec::new();
    for (index, wire) in response.transaction.message.instructions.iter().enumerate() {
        instructions.push(raw_instruction(
            wire,
            InstructionPath::top_level(index as u32),
        )?);
    }
    if let Some(inner) = meta
        .as_ref()
        .and_then(|meta| meta.inner_instructions.as_ref())
    {
        for group in inner {
            for (index, wire) in group.instructions.iter().enumerate() {
                instructions.push(raw_instruction(
                    wire,
                    InstructionPath::inner(group.index, index as u32),
                )?);
            }
        }
    }

    Ok(RawTransaction {
        signature: signature.to_owned(),
        slot: response.slot,
        block_time: response
            .block_time
            .and_then(|seconds| DateTime::<Utc>::from_timestamp(seconds, 0)),
        succeeded: meta.as_ref().is_none_or(|meta| meta.err.is_none()),
        token_accounts: token_accounts(meta.as_ref(), &account_keys),
        account_keys,
        instructions,
    })
}

/// Flattens account keys into canonical index order.
///
/// Static keys come first, then address-lookup-table writables, then
/// readonlys. Instruction account indexes address this flattened list, so
/// getting the order wrong would silently decode the wrong accounts.
fn account_keys(message: &WireMessage, loaded: Option<&WireLoadedAddresses>) -> Vec<AccountKey> {
    let static_len = message.account_keys.len();
    let required = usize::from(message.header.num_required_signatures);
    let readonly_signed = usize::from(message.header.num_readonly_signed);
    let readonly_unsigned = usize::from(message.header.num_readonly_unsigned);

    let mut keys: Vec<AccountKey> = message
        .account_keys
        .iter()
        .enumerate()
        .map(|(index, pubkey)| {
            let signer = index < required;
            let writable = if signer {
                index < required.saturating_sub(readonly_signed)
            } else {
                index < static_len.saturating_sub(readonly_unsigned)
            };
            AccountKey {
                pubkey: pubkey.clone(),
                signer,
                writable,
            }
        })
        .collect();

    if let Some(loaded) = loaded {
        // A looked-up address is never a signer: only static keys can sign.
        keys.extend(loaded.writable.iter().map(|pubkey| AccountKey {
            pubkey: pubkey.clone(),
            signer: false,
            writable: true,
        }));
        keys.extend(loaded.readonly.iter().map(|pubkey| AccountKey {
            pubkey: pubkey.clone(),
            signer: false,
            writable: false,
        }));
    }

    keys
}

fn raw_instruction(
    wire: &WireInstruction,
    path: InstructionPath,
) -> Result<RawInstruction, BackendFailure> {
    let data = bs58::decode(&wire.data).into_vec().map_err(|error| {
        BackendFailure::terminal(
            "instruction_data_malformed",
            format!("instruction {path}: {error}"),
        )
    })?;

    Ok(RawInstruction {
        program_id_index: wire.program_id_index,
        account_indexes: wire.accounts.clone(),
        data,
        path,
        stack_height: wire.stack_height,
    })
}

/// Builds the token-account-to-wallet mapping for this transaction.
///
/// Post balances are preferred because they describe the state the transfers
/// produced. Pre balances fill the gaps: an account closed during the
/// transaction has no post balance, and without the pre balance its owner
/// would be unresolvable.
fn token_accounts(
    meta: Option<&WireMeta>,
    account_keys: &[AccountKey],
) -> Vec<TokenAccountSnapshot> {
    let Some(meta) = meta else {
        return Vec::new();
    };

    let mut snapshots: Vec<TokenAccountSnapshot> = Vec::new();
    let mut push = |balances: Option<&Vec<WireTokenBalance>>| {
        for balance in balances.into_iter().flatten() {
            let Some(key) = account_keys.get(usize::from(balance.account_index)) else {
                continue;
            };
            if snapshots
                .iter()
                .any(|snapshot| snapshot.address == key.pubkey)
            {
                continue;
            }
            snapshots.push(TokenAccountSnapshot {
                address: key.pubkey.clone(),
                mint: balance.mint.clone(),
                // The RPC sends `""` rather than omitting the owner for some
                // historical transactions; an empty address is not an owner.
                owner: balance
                    .owner
                    .as_ref()
                    .filter(|owner| !owner.is_empty())
                    .cloned(),
                decimals: balance.ui_token_amount.decimals,
            });
        }
    };

    push(meta.post_token_balances.as_ref());
    push(meta.pre_token_balances.as_ref());
    snapshots
}

#[cfg(test)]
mod tests {
    use super::*;

    fn response(json: serde_json::Value) -> TransactionResponse {
        serde_json::from_value(json).unwrap()
    }

    #[test]
    fn looked_up_addresses_extend_the_index_space_in_canonical_order() {
        let transaction = normalize(
            "sig",
            response(serde_json::json!({
                "slot": 1,
                "blockTime": 1_700_000_000i64,
                "transaction": {
                    "message": {
                        "accountKeys": ["Signer", "Writable", "Program"],
                        "header": {
                            "numRequiredSignatures": 1,
                            "numReadonlySignedAccounts": 0,
                            "numReadonlyUnsignedAccounts": 1
                        },
                        "instructions": []
                    }
                },
                "meta": {
                    "err": null,
                    "loadedAddresses": { "writable": ["LoadedW"], "readonly": ["LoadedR"] }
                }
            })),
        )
        .unwrap();

        let keys: Vec<_> = transaction
            .account_keys
            .iter()
            .map(|key| (key.pubkey.as_str(), key.signer, key.writable))
            .collect();
        assert_eq!(
            keys,
            [
                ("Signer", true, true),
                ("Writable", false, true),
                ("Program", false, false),
                ("LoadedW", false, true),
                ("LoadedR", false, false),
            ]
        );
    }

    #[test]
    fn inner_instructions_keep_the_path_of_the_instruction_that_produced_them() {
        let transaction = normalize(
            "sig",
            response(serde_json::json!({
                "slot": 1,
                "blockTime": null,
                "transaction": {
                    "message": {
                        "accountKeys": ["A", "B"],
                        "header": {
                            "numRequiredSignatures": 1,
                            "numReadonlySignedAccounts": 0,
                            "numReadonlyUnsignedAccounts": 1
                        },
                        "instructions": [
                            { "programIdIndex": 1, "accounts": [0], "data": "3Bxs" }
                        ]
                    }
                },
                "meta": {
                    "err": null,
                    "innerInstructions": [{
                        "index": 0,
                        "instructions": [
                            { "programIdIndex": 1, "accounts": [0], "data": "3Bxs" },
                            { "programIdIndex": 1, "accounts": [0], "data": "3Bxs" }
                        ]
                    }]
                }
            })),
        )
        .unwrap();

        let paths: Vec<_> = transaction
            .instructions
            .iter()
            .map(|instruction| instruction.path.to_string())
            .collect();
        assert_eq!(paths, ["0", "0.0", "0.1"]);
    }

    #[test]
    fn a_failed_transaction_is_normalized_and_marked_rather_than_dropped() {
        let transaction = normalize(
            "sig",
            response(serde_json::json!({
                "slot": 7,
                "blockTime": null,
                "transaction": {
                    "message": {
                        "accountKeys": ["A"],
                        "header": {
                            "numRequiredSignatures": 1,
                            "numReadonlySignedAccounts": 0,
                            "numReadonlyUnsignedAccounts": 0
                        },
                        "instructions": []
                    }
                },
                "meta": { "err": { "InstructionError": [0, "Custom"] } }
            })),
        )
        .unwrap();

        assert!(!transaction.succeeded);
    }

    #[test]
    fn a_closed_token_account_keeps_its_owner_from_the_pre_balances() {
        let transaction = normalize(
            "sig",
            response(serde_json::json!({
                "slot": 1,
                "blockTime": null,
                "transaction": {
                    "message": {
                        "accountKeys": ["Wallet", "TokenAccount"],
                        "header": {
                            "numRequiredSignatures": 1,
                            "numReadonlySignedAccounts": 0,
                            "numReadonlyUnsignedAccounts": 0
                        },
                        "instructions": []
                    }
                },
                "meta": {
                    "err": null,
                    "postTokenBalances": [],
                    "preTokenBalances": [{
                        "accountIndex": 1,
                        "mint": "Mint",
                        "owner": "Wallet",
                        "uiTokenAmount": { "decimals": 6 }
                    }]
                }
            })),
        )
        .unwrap();

        let snapshot = transaction.token_account("TokenAccount").unwrap();
        assert_eq!(snapshot.owner.as_deref(), Some("Wallet"));
        assert_eq!(snapshot.decimals, 6);
    }

    #[test]
    fn an_empty_owner_string_is_not_treated_as_an_owner() {
        let transaction = normalize(
            "sig",
            response(serde_json::json!({
                "slot": 1,
                "blockTime": null,
                "transaction": {
                    "message": {
                        "accountKeys": ["A", "TokenAccount"],
                        "header": {
                            "numRequiredSignatures": 1,
                            "numReadonlySignedAccounts": 0,
                            "numReadonlyUnsignedAccounts": 0
                        },
                        "instructions": []
                    }
                },
                "meta": {
                    "err": null,
                    "postTokenBalances": [{
                        "accountIndex": 1,
                        "mint": "Mint",
                        "owner": "",
                        "uiTokenAmount": { "decimals": 0 }
                    }]
                }
            })),
        )
        .unwrap();

        assert!(
            transaction
                .token_account("TokenAccount")
                .unwrap()
                .owner
                .is_none()
        );
    }

    /// A version 1 transaction, in the shape mainnet actually returns.
    ///
    /// The regression this guards is not the decoding but the *asking*: a node
    /// holding a transaction above `maxSupportedTransactionVersion` refuses
    /// the entire `getTransaction` call, so a version ceiling left behind the
    /// cluster fails a whole trace. The message itself carries the same
    /// `accountKeys`, `header`, and `instructions` v0 does, plus
    /// `transactionConfig`, which this service does not read and must ignore
    /// rather than reject.
    #[test]
    fn a_version_1_message_normalizes_and_its_unread_fields_are_ignored() {
        let transaction = normalize(
            "sig",
            response(serde_json::json!({
                "slot": 448_528_191u64,
                "blockTime": 1_700_000_000i64,
                "version": 1,
                "transaction": {
                    "message": {
                        "accountKeys": ["Signer", "TokenAccount", "Program"],
                        "header": {
                            "numRequiredSignatures": 1,
                            "numReadonlySignedAccounts": 0,
                            "numReadonlyUnsignedAccounts": 1
                        },
                        "recentBlockhash": "BlockhashGoesHere",
                        "transactionConfig": {
                            "computeUnitLimit": 84_115,
                            "heapSize": null,
                            "loadedAccountsDataSizeLimit": 13_318_535,
                            "priorityFee": 169
                        },
                        "instructions": [
                            { "programIdIndex": 2, "accounts": [0, 1], "data": "3Bxs", "stackHeight": null }
                        ]
                    }
                },
                "meta": {
                    "err": null,
                    "computeUnitsConsumed": 40_000,
                    "costUnits": 41_000,
                    "loadedAddresses": { "writable": [], "readonly": [] }
                }
            })),
        )
        .unwrap();

        assert_eq!(transaction.slot, 448_528_191);
        assert!(transaction.succeeded);
        assert_eq!(transaction.instructions.len(), 1);
        assert_eq!(transaction.account_keys.len(), 3);
    }

    #[test]
    fn the_default_version_ceiling_covers_what_mainnet_currently_carries() {
        // Kept next to the constant it mirrors: raising one without the other
        // is how a trace starts failing on a version the normalizer handles.
        assert_eq!(
            RpcSettings::default().max_supported_transaction_version,
            crate::plan::MAXIMUM_TRANSACTION_VERSION
        );
    }

    #[test]
    fn a_transport_error_never_repeats_the_endpoint() {
        let message = "error sending request for url (https://rpc.example/?api-key=SECRET)";
        let redacted = redact_endpoint(message);

        assert!(!redacted.contains("SECRET"), "{redacted}");
        assert!(redacted.contains("[endpoint]"), "{redacted}");
    }
}
