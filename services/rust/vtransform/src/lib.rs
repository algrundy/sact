//! Resident transform service scaffold: immutable catalog revisions polled
//! from PostgreSQL, per-job exact-digest resolution, and atomic snapshot swaps.
//! ClickHouse execution is not wired yet.
pub mod app;
pub mod auth;
pub mod config;
pub mod definition;
pub mod http;
pub mod registry;
