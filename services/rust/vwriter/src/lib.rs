//! Replicated, policy-gated writes for Valle.
//!
//! Vwriter is a control-plane interface around durable writes. Large bytes do
//! not need to transit the process: object uploads use scoped presigned URLs,
//! and database batches are normally referenced by immutable ObjectRefs.
//!
//! A Vwriter replica is intentionally stateless apart from caches. PostgreSQL
//! implementations of WriterRepository provide idempotency, leases, retry
//! scheduling, and final receipts shared by every replica.

mod error;
mod model;
mod plan;
mod ports;

pub use error::{FailureDisposition, WriterError};
pub use model::*;
pub use plan::*;
pub use ports::*;
