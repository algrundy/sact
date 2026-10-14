pub mod app;
pub mod auth;
pub mod config;
pub mod device;
pub mod http;
pub mod manifest;
pub mod modes;
pub mod storage;
pub use vact_rf;
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
