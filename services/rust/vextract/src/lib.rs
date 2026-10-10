//! Recipe-driven extraction hosted as a resident Sact service.
//!
//! Vworker owns durable jobs/retries. This service executes a pinned recipe
//! against one immutable input and returns a durable manifest reference.
//! Xberg, deterministic rules and MinIO implement the replaceable adapter ports.
//! Types/recipe validation are transport-independent for a future standalone SDK.
pub mod app;
pub mod auth;
pub mod config;
pub mod http;
pub mod model;
pub mod ports;
pub mod recipe;

pub mod rules;
pub mod xberg;

pub mod minio;

pub mod pdf;
pub mod pipeline;
