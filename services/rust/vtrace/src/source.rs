//! The datasource boundary.
//!
//! Everything downstream of this module — Carbon decoding, fact mapping, the
//! ClickHouse sink — is written against [`RawTransaction`] and never learns
//! where a transaction came from. That is the whole point of the boundary:
//!
//! ```text
//! RPC backfill     ─┐
//! Yellowstone gRPC ─┼─▶ DataSource ─▶ SourceEvent ─▶ decode ─▶ facts ─▶ sink
//! (a fixture)      ─┘
//! ```
//!
//! A paginated backfill and a streamed subscription differ in exactly one
//! observable way, and it is expressed in the event enum rather than in the
//! trait: a backfill eventually sends [`SourceEvent::Exhausted`], and a
//! subscription never does. Nothing else downstream has to change to add one.
//!
//! The normalization into [`RawTransaction`] is the adapter's job, because it
//! is the only part that is genuinely wire-format specific: the RPC adapter
//! reads JSON, a Yellowstone adapter would read protobuf, and both produce the
//! same struct.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tokio::sync::mpsc;

pub use crate::error::BackendFailure;

/// What a caller wants raw transactions *about*.
///
/// This is deliberately not an RPC request. It names an address and bounds the
/// work; how those bounds are honored — a `before`/`until` signature window, a
/// gRPC account filter — belongs to the adapter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceRequest {
    /// The address being traced. For the RPC backfill this is the account
    /// `getSignaturesForAddress` is called with.
    pub address: String,
    /// Resume point: keep walking backwards from this signature. A streaming
    /// source ignores it.
    pub cursor: Option<String>,
    /// Stop when this signature is reached, so a repeat trace of an address
    /// already walked need not re-walk all of it.
    pub until: Option<String>,
    /// Ceiling on signatures this open() may yield. A trace is an
    /// investigator waiting on an answer, not a bulk index.
    pub maximum_signatures: u32,
}

/// One frame from a source.
///
/// Boxed because a `RawTransaction` is large relative to the terminal frame,
/// and an enum is as big as its widest variant in every channel slot.
#[derive(Debug, Clone)]
pub enum SourceEvent {
    Transaction(Box<RawTransaction>),
    /// The source has delivered everything it will for this request.
    ///
    /// `next_cursor` is `Some` when history remains beyond the requested
    /// ceiling, so a caller can resume exactly where this trace stopped. A
    /// streaming source never emits this frame — it is not exhausted, it is
    /// waiting.
    Exhausted { next_cursor: Option<String> },
}

/// A source of raw transaction data.
///
/// Implementations produce frames into a channel from their own task, which is
/// what lets a backfill page ahead while the pipeline decodes, and what lets a
/// future subscription push frames that were never requested.
#[async_trait]
pub trait DataSource: Send + Sync {
    /// Stable name for logs, plan summaries, and fact provenance.
    fn kind(&self) -> &'static str;

    /// Cheap reachability check for the readiness probe. It must not be
    /// expensive enough to matter at the configured probe interval.
    async fn probe(&self) -> Result<(), BackendFailure>;

    /// Begins producing frames for `request`.
    ///
    /// Returning the stream must not require having fetched anything: an
    /// adapter that did all its work here would stall the caller and defeat
    /// the point of the channel.
    async fn open(&self, request: &SourceRequest) -> Result<TransactionStream, BackendFailure>;
}

/// The receiving half of a source's frames.
pub struct TransactionStream {
    receiver: mpsc::Receiver<Result<SourceEvent, BackendFailure>>,
}

impl std::fmt::Debug for TransactionStream {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("TransactionStream").finish()
    }
}

impl TransactionStream {
    /// Creates the channel pair an adapter fills from its producer task.
    ///
    /// The bound is backpressure: a producer that outruns the decoder waits,
    /// rather than buffering an address's entire history in memory.
    pub fn channel(
        capacity: usize,
    ) -> (mpsc::Sender<Result<SourceEvent, BackendFailure>>, Self) {
        let (sender, receiver) = mpsc::channel(capacity.max(1));
        (sender, Self { receiver })
    }

    /// The next frame, or `None` once the producer has finished or dropped.
    pub async fn next(&mut self) -> Option<Result<SourceEvent, BackendFailure>> {
        self.receiver.recv().await
    }

    /// Builds a stream that replays `events` and then ends. Tests and fixtures
    /// use this to drive the whole pipeline without a network.
    pub fn from_events(events: Vec<SourceEvent>) -> Self {
        let (sender, stream) = Self::channel(events.len().max(1));
        for event in events {
            // The channel was sized for exactly this many frames.
            let _ = sender.try_send(Ok(event));
        }
        stream
    }
}

/// One transaction, normalized away from whatever wire format produced it.
///
/// The fields are the ones decoding and fact mapping actually need. In
/// particular `account_keys` is already flattened in canonical index order
/// (static keys, then address-table writables, then address-table readonlys),
/// so an instruction's account indexes resolve the same way regardless of
/// source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawTransaction {
    pub signature: String,
    pub slot: u64,
    /// Absent for very old blocks, and for a streamed transaction whose block
    /// time is not yet known.
    pub block_time: Option<DateTime<Utc>>,
    /// Whether the transaction committed. A failed transaction still decodes,
    /// and whether its instructions are facts is a policy decision the binding
    /// makes — not one this struct should pre-empt.
    pub succeeded: bool,
    pub account_keys: Vec<AccountKey>,
    /// Top-level and inner instructions in a single flat list, each carrying
    /// its own [`InstructionPath`].
    pub instructions: Vec<RawInstruction>,
    /// Post-execution token account state, which is how a token account
    /// address is resolved to the wallet that owns it.
    pub token_accounts: Vec<TokenAccountSnapshot>,
}

impl RawTransaction {
    /// The pubkey at an instruction's account index, if it is in range.
    pub fn key(&self, index: u8) -> Option<&AccountKey> {
        self.account_keys.get(index as usize)
    }

    /// Resolves a token account address to its owning wallet and mint.
    pub fn token_account(&self, address: &str) -> Option<&TokenAccountSnapshot> {
        self.token_accounts
            .iter()
            .find(|snapshot| snapshot.address == address)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountKey {
    pub pubkey: String,
    pub signer: bool,
    pub writable: bool,
}

/// Where an instruction sits in the transaction.
///
/// `inner` is `None` for a top-level instruction and `Some(i)` for the i-th
/// CPI recorded under it. Carrying the path is what makes a fact id stable:
/// two transfers of the same amount between the same accounts in one
/// transaction are distinct facts, and only the path tells them apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct InstructionPath {
    pub outer: u32,
    pub inner: Option<u32>,
}

impl InstructionPath {
    pub fn top_level(outer: u32) -> Self {
        Self { outer, inner: None }
    }

    pub fn inner(outer: u32, inner: u32) -> Self {
        Self {
            outer,
            inner: Some(inner),
        }
    }
}

impl std::fmt::Display for InstructionPath {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.inner {
            Some(inner) => write!(formatter, "{}.{inner}", self.outer),
            None => write!(formatter, "{}", self.outer),
        }
    }
}

/// One instruction, with its data already base58-decoded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawInstruction {
    pub program_id_index: u8,
    pub account_indexes: Vec<u8>,
    pub data: Vec<u8>,
    pub path: InstructionPath,
    pub stack_height: Option<u32>,
}

/// A token account as it stood after the transaction ran.
///
/// `owner` is the reason this is carried at all: an SPL transfer names token
/// accounts, but an investigator is tracing wallets, and the mapping between
/// them is only available here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenAccountSnapshot {
    pub address: String,
    pub mint: String,
    pub owner: Option<String>,
    pub decimals: u8,
}

/// A datasource that replays transactions it was given.
///
/// This exists to make the boundary's central claim testable: the decode and
/// fact-mapping stages cannot tell a fixture from a live RPC endpoint, because
/// they only ever see [`SourceEvent`]s. A trace driven by this source runs the
/// same application code path a trace driven by [`RpcDataSource`] does.
///
/// [`RpcDataSource`]: crate::rpc::RpcDataSource
#[derive(Debug, Clone, Default)]
pub struct FixtureDataSource {
    transactions: Vec<RawTransaction>,
    /// The cursor to report when exhausted. `Some` makes the trace `Partial`.
    next_cursor: Option<String>,
}

impl FixtureDataSource {
    pub fn new(transactions: Vec<RawTransaction>) -> Self {
        Self {
            transactions,
            next_cursor: None,
        }
    }

    /// Makes the fixture behave like a backfill that stopped at its ceiling.
    #[must_use]
    pub fn with_next_cursor(mut self, cursor: impl Into<String>) -> Self {
        self.next_cursor = Some(cursor.into());
        self
    }
}

#[async_trait]
impl DataSource for FixtureDataSource {
    fn kind(&self) -> &'static str {
        "fixture"
    }

    async fn probe(&self) -> Result<(), BackendFailure> {
        Ok(())
    }

    async fn open(&self, request: &SourceRequest) -> Result<TransactionStream, BackendFailure> {
        // Honoring the ceiling matters: a fixture that ignored it would let a
        // clamping bug in the application pass unnoticed.
        let mut events: Vec<SourceEvent> = self
            .transactions
            .iter()
            .take(request.maximum_signatures as usize)
            .cloned()
            .map(|transaction| SourceEvent::Transaction(Box::new(transaction)))
            .collect();
        events.push(SourceEvent::Exhausted {
            next_cursor: self.next_cursor.clone(),
        });
        Ok(TransactionStream::from_events(events))
    }
}
