//! Resident fact execution over immutable, catalog-pinned JSON definitions.
//! PostgreSQL assertions and replay receipts commit together; input/output
//! objects retain exact provenance. The separate SQL mode remains a scaffold.
pub mod app;
pub mod auth;
pub mod config;
pub mod definition;
pub mod http;
pub mod registry;

pub mod fact_artifacts;
pub mod fact_backend;
pub mod fact_engine;
pub mod fact_store;
