//! Policy-gated, reference-oriented reads for Valle.
//!
//! Vreader resolves caller requests through an immutable, Valled-pinned plan.
//! Bulk data remains in object storage: readers return immutable object
//! references, bounded pages, or scoped download URLs instead of buffering an
//! entire dataset in the service process.
//!
//! The runtime contract — configuration, resources, lifecycle, health, drain,
//! errors, and progress — comes from [`sact_runtime`] and is identical to
//! Vwriter's.

pub mod app;
pub mod config;
mod error;
pub mod http;
pub mod minio;
mod model;
mod plan;
mod ports;
pub mod sql;

pub use app::{PlanAuthorizer, ReaderApplication, ServiceDescription, TracingAuditRecorder};
pub use config::{ReaderConfig, ReaderSettings, plan};
pub use error::{FailureDisposition, ReaderError};
pub use minio::{MinioBackendRegistry, MinioReadBackend, ReaderBackendRegistry};
pub use model::*;
pub use plan::*;
pub use ports::*;
pub use sql::SqlReadBackend;
