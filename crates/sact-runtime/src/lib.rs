//! The native Sact service contract.
//!
//! Every Sact service — whatever it does and, eventually, whatever language it
//! is authored in — presents the same runtime surface to Valled:
//!
//! - **One configuration file** at a standard location, describing permissions,
//!   limits, and resource *identifiers*. Never a credential, never an endpoint.
//! - **A separate resource directory**, mounted on an in-memory volume in
//!   production, holding the credentials those identifiers resolve to.
//! - **`/health/live` and `/health/ready`**, with readiness meaning "send this
//!   replica new work" rather than "this process is running".
//! - **A drain on `SIGTERM`**: readiness goes false, new work is refused,
//!   running work finishes inside a bounded grace window.
//! - **One error shape** on the wire, with a stable code, a retry disposition,
//!   and a request id that ties the caller's failure to the operator's log line.
//! - **Optional progress**, capped by the deployment, that can never fail the
//!   work it describes.
//!
//! This crate owns exactly that. It knows nothing about MinIO, PostgreSQL, or
//! ClickHouse beyond how to hold a connection identity; backend behavior
//! belongs to the service that needs it.
//!
//! # Shape of a service
//!
//! ```text
//! main
//!   ├─ check-config ─▶ load + validate + resolve every connection_id, print, exit
//!   └─ serve ────────▶ bootstrap ─▶ build application ─▶ serve(routes, probe)
//!
//! HTTP handler
//!     ↓  authenticated request context
//! application method
//!     ↓  authorization ─▶ binding lookup ─▶ backend registry
//! backend adapter
//! ```
//!
//! A handler never calls a backend SDK directly. That is what keeps a second
//! transport — NATS, say — a matter of adding a caller, not rewriting the work.

pub mod auth;
pub mod config;
pub mod error;
pub mod health;
pub mod lifecycle;
pub mod progress;
pub mod request;
pub mod resource;
pub mod secret;
pub mod server;
pub mod service;

pub use auth::{
    AUTH_TOKEN_FILE_VARIABLE, AuthError, CONTAINER_AUTH_TOKEN_PATH, MountedToken,
    validate_caller_token,
};
pub use config::{
    CONFIG_SCHEMA_VERSION, CONTAINER_CONFIG_PATH, CONTAINER_RESOURCE_DIR, ConfigError,
    RuntimePaths, RuntimeSettings, ServiceConfig, ServiceSettings, validate_identifier,
};
pub use error::{ErrorBody, ServiceError};
pub use lifecycle::{Lifecycle, LifecycleSnapshot, LifecycleState};
pub use progress::{
    NoopProgressSink, ProgressCounters, ProgressDetail, ProgressEvent, ProgressReporter,
    ProgressSettings, ProgressSink, ProgressStage, ProgressUnit, RecordingProgressSink,
};
pub use request::{REQUEST_ID_HEADER, RequestId};
pub use resource::{
    ClickhouseConnection, ConnectionRequirement, MinioConnection, MountedResource,
    PostgresConnection, ResourceError, ResourceKind, ResourceSet, SolanaRpcConnection,
};
pub use secret::Secret;
pub use server::{AlwaysReady, ReadinessProbe, build_router, serve};
pub use service::{
    Bootstrap, BootstrapOptions, ConfigReport, ServiceIdentity, ServiceRuntime, StartupError,
    bootstrap, load, report,
};
pub use valle_core::services::{
    NATIVE_SERVICE_INVOCATION_PATH, NATIVE_SERVICE_PROTOCOL_VERSION, NativeServiceDescriptor,
    NativeServiceFailure, NativeServiceInvocation, NativeServiceResult, OciImageReference,
    ServiceHttpEndpoint, ServiceResourceKind, ServiceStartup, VALLE_DEPLOYMENT_HEADER,
    VALLE_PRINCIPAL_HEADER, VALLE_SPACE_HEADER,
};
