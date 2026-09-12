//! Policy-gated, reference-oriented reads for Valle.
//!
//! Vreader resolves caller requests through an immutable, Valled-pinned plan.
//! Bulk data remains in object storage: readers return immutable object
//! references, bounded pages, or scoped download URLs instead of buffering an
//! entire dataset in the service process.

mod error;
mod model;
mod plan;
mod ports;

pub use error::{FailureDisposition, ReaderError};
pub use model::*;
pub use plan::*;
pub use ports::*;
