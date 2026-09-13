//! Replicated, policy-gated writes for Valle.
//!
//! Vwriter is a control-plane interface around durable writes. Large bytes do
//! not need to transit the process: object uploads use scoped presigned URLs,
//! and database batches are normally referenced by immutable ObjectRefs.
//!
//! A Vwriter replica is intentionally stateless apart from caches. MinIO holds
//! multipart session state; JetStream and destination-backed idempotency will
//! coordinate batch writes.
//!
//! The runtime contract — configuration, resources, lifecycle, health, drain,
//! errors, and progress — comes from [`sact_runtime`] and is identical to
//! Vreader's.

pub mod app;
pub mod config;
mod error;
pub mod http;
pub mod minio;
mod model;
mod plan;
mod ports;

pub use app::{PlanAuthorizer, ServiceDescription, TracingAuditRecorder, WriterApplication};
pub use config::{WriterConfig, WriterSettings, plan};
pub use error::{FailureDisposition, WriterError};
pub use minio::MinioUploadBackend;
pub use model::*;
pub use plan::*;
pub use ports::*;
