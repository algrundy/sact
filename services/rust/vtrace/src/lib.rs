//! Solana transaction extraction for Valle.
//!
//! Vtrace answers one question on demand: *what did this address do?* Given an
//! address, it pulls that address's transaction history, decodes the SPL Token
//! instructions in it with [Carbon], and writes the transfers out as rows of
//! `gumpla.facts`.
//!
//! ```text
//! POST /v1/traces { binding_id, contract, address }
//!     ↓
//! DataSource  ─── RPC backfill today; a Yellowstone gRPC subscription later
//!     ↓  SourceEvent::Transaction(RawTransaction)
//! Carbon TokenProgramDecoder
//!     ↓  DecodedTransfer
//! fact mapping ─▶ valle_core::facts::Fact
//!     ↓
//! FactSink ─── DirectClickhouseSink, until Vwriter can take the write
//! ```
//!
//! # The datasource boundary
//!
//! [`source`] is the module that matters architecturally. Everything below it
//! is written against [`RawTransaction`], a normalized transaction that knows
//! nothing about how it was obtained. The RPC adapter pages
//! `getSignaturesForAddress`; a streaming adapter would subscribe over gRPC;
//! both produce the same struct into the same channel, and the decode and
//! fact-mapping stages cannot tell which.
//!
//! # What this service does not do
//!
//! It does not deduplicate. Two traces that overlap re-emit the same transfer,
//! deliberately, so that the extraction shape can be proven before vdupe is
//! wired in. Fact ids are derived from the transfer's on-chain identity rather
//! than generated, so those duplicates are byte-identical and collapse cleanly
//! once something is there to collapse them.
//!
//! It does not own the fact row. [`Fact`] is [`valle_core::facts::Fact`],
//! shared by every service that records knowledge; only the Solana half of
//! the mapping — the family, the predicate, the provenance — lives in
//! [`facts`].
//!
//! It does not write through Vwriter yet. [`DirectClickhouseSink`] bypasses
//! it, visibly and on purpose, because Vwriter's batch path does not exist
//! yet. See [`direct_clickhouse`] for why that is a stopgap rather than a
//! position.
//!
//! The runtime contract — configuration, resources, lifecycle, health, drain,
//! errors, and progress — comes from [`sact_runtime`] and is identical to
//! Vwriter's and Vreader's.
//!
//! [Carbon]: https://github.com/sevenlabs-hq/carbon

pub mod app;
pub mod config;
pub mod decode;
pub mod direct_clickhouse;
mod error;
pub mod facts;
pub mod http;
mod model;
mod plan;
mod ports;
pub mod rpc;
pub mod source;

pub use app::{PlanAuthorizer, ServiceDescription, TraceApplication, TracingAuditRecorder};
pub use direct_clickhouse::DirectClickhouseSink;
pub use config::{TracerConfig, TracerSettings, plan};
pub use decode::{DecodedTransfer, decode_transfers};
pub use error::{BackendFailure, FailureDisposition, TraceError};
pub use facts::{Fact, transfer_fact};
pub use valle_core::facts::{OBSERVED_CONFIDENCE, derive_fact_id};
pub use model::*;
pub use plan::*;
pub use ports::*;
pub use rpc::{RpcDataSource, RpcSettings, normalize_response};
pub use source::{
    AccountKey, DataSource, FixtureDataSource, InstructionPath, RawInstruction, RawTransaction,
    SourceEvent, SourceRequest, TokenAccountSnapshot, TransactionStream,
};
