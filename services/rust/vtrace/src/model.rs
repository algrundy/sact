//! The request and result types a caller sees.
//!
//! The entry point is "trace this address". A trace names a binding, a
//! contract, and an address; it never names an endpoint, a credential, a
//! database, a table, or a connection.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use valle_core::components::ContractId;

use crate::TraceError;

const MAX_TOKEN_LENGTH: usize = 128;
/// Base58-encoded Ed25519 public keys are 32 bytes, so 32–44 characters.
const MINIMUM_ADDRESS_LENGTH: usize = 32;
const MAXIMUM_ADDRESS_LENGTH: usize = 44;

/// Who a trace runs as.
///
/// Only an authenticator may construct one. Request JSON is never
/// deserialized into a `TraceContext`, because a caller that could name its
/// own principal or space would be authorizing itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceContext {
    pub principal_id: String,
    pub space_id: String,
    pub deployment_id: Option<Uuid>,
}

impl TraceContext {
    pub fn validate(&self) -> Result<(), TraceError> {
        validate_token("principal_id", &self.principal_id)?;
        validate_token("space_id", &self.space_id)
    }
}

/// "Trace this address."
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TraceRequest {
    pub binding_id: String,
    pub contract: ContractId,
    /// The address to follow. An investigator's subject: a wallet, a token
    /// account, a mint, or a program.
    pub address: String,
    /// Resume a trace that stopped at its ceiling. The `next_cursor` of an
    /// earlier receipt goes here.
    #[serde(default)]
    pub cursor: Option<String>,
    /// Stop when this signature is reached, so re-tracing an address already
    /// walked covers only what is new.
    #[serde(default)]
    pub until: Option<String>,
    /// How much history to walk. Clamped down to the binding's ceiling; a
    /// caller can ask for less work but never for more.
    #[serde(default)]
    pub maximum_signatures: Option<u32>,
    #[serde(default = "default_progress")]
    pub progress: sact_runtime::ProgressDetail,
}

fn default_progress() -> sact_runtime::ProgressDetail {
    sact_runtime::ProgressDetail::Lifecycle
}

impl TraceRequest {
    pub fn validate(&self) -> Result<(), TraceError> {
        validate_token("binding_id", &self.binding_id)?;
        validate_address("address", &self.address)?;
        if let Some(cursor) = &self.cursor {
            validate_signature("cursor", cursor)?;
        }
        if let Some(until) = &self.until {
            validate_signature("until", until)?;
        }
        if self.maximum_signatures == Some(0) {
            return Err(TraceError::Invalid(
                "maximum_signatures must be positive when supplied".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TraceState {
    /// The address was walked to the end of its history.
    Complete,
    /// The trace stopped at its ceiling. `next_cursor` says where to resume.
    Partial,
}

/// What one trace did.
///
/// Counts rather than rows: the facts went to the sink, and returning them
/// here too would make a trace's response grow with the address's history.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TraceReceipt {
    pub trace_id: Uuid,
    pub address: String,
    pub state: TraceState,
    /// Transactions received from the datasource.
    pub transactions_scanned: u64,
    /// Transactions skipped because they failed on chain and the binding does
    /// not include failed transactions.
    pub transactions_skipped: u64,
    pub transfers_decoded: u64,
    pub facts_emitted: u64,
    /// Present exactly when `state` is `Partial`.
    pub next_cursor: Option<String>,
    pub completed_at: DateTime<Utc>,
}

/// Rejects anything that is not a plausible Solana address before it reaches
/// an RPC endpoint.
///
/// Decoding the base58 is the point: it is what stops a crafted `address` from
/// being anything other than 32 bytes, and it costs nothing next to the
/// network call it precedes.
pub(crate) fn validate_address(label: &str, value: &str) -> Result<(), TraceError> {
    if !(MINIMUM_ADDRESS_LENGTH..=MAXIMUM_ADDRESS_LENGTH).contains(&value.len()) {
        return Err(TraceError::Invalid(format!(
            "{label} is not a Solana address"
        )));
    }
    let decoded = bs58::decode(value)
        .into_vec()
        .map_err(|_| TraceError::Invalid(format!("{label} is not valid base58")))?;
    if decoded.len() != 32 {
        return Err(TraceError::Invalid(format!(
            "{label} does not decode to a 32-byte address"
        )));
    }
    Ok(())
}

/// Signatures are 64 bytes, base58-encoded.
pub(crate) fn validate_signature(label: &str, value: &str) -> Result<(), TraceError> {
    let decoded = bs58::decode(value)
        .into_vec()
        .map_err(|_| TraceError::Invalid(format!("{label} is not valid base58")))?;
    if decoded.len() != 64 {
        return Err(TraceError::Invalid(format!(
            "{label} is not a transaction signature"
        )));
    }
    Ok(())
}

pub(crate) fn validate_token(label: &str, value: &str) -> Result<(), TraceError> {
    if value.trim().is_empty() || value.len() > MAX_TOKEN_LENGTH {
        return Err(TraceError::Invalid(format!(
            "{label} must contain between 1 and {MAX_TOKEN_LENGTH} characters"
        )));
    }
    if !value.bytes().all(|byte| {
        byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-' | b':' | b'/')
    }) {
        return Err(TraceError::Invalid(format!(
            "{label} contains an unsupported character"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The SPL Token program, which is a real 32-byte address.
    const ADDRESS: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";

    fn request() -> TraceRequest {
        TraceRequest {
            binding_id: "solana-transfers".into(),
            contract: ContractId::declared("solana-transfer-facts-v1").unwrap(),
            address: ADDRESS.into(),
            cursor: None,
            until: None,
            maximum_signatures: None,
            progress: sact_runtime::ProgressDetail::default(),
        }
    }

    #[test]
    fn progress_defaults_to_lifecycle_for_trace_requests() {
        let document = serde_json::json!({
            "binding_id": "solana-transfers",
            "contract": "solana-transfer-facts-v1",
            "address": ADDRESS,
        });
        let request: TraceRequest = serde_json::from_value(document).unwrap();
        assert_eq!(request.progress, sact_runtime::ProgressDetail::Lifecycle);
    }

    #[test]
    fn a_real_address_is_accepted() {
        request().validate().unwrap();
    }

    #[test]
    fn an_address_that_is_not_32_bytes_is_refused_before_any_rpc_call() {
        for address in [
            "not-base58-0OIl",
            "TooShort",
            // Valid base58, but decodes to 33 bytes.
            "11111111111111111111111111111111111",
        ] {
            let mut request = request();
            request.address = address.into();
            assert!(request.validate().is_err(), "accepted {address}");
        }
    }

    #[test]
    fn a_cursor_must_be_a_signature_not_an_address() {
        let mut request = request();
        request.cursor = Some(ADDRESS.into());
        assert!(request.validate().is_err());
    }

    #[test]
    fn a_request_cannot_carry_a_field_the_service_does_not_know() {
        let document = serde_json::json!({
            "binding_id": "solana-transfers",
            "contract": "solana-transfer-facts-v1",
            "address": ADDRESS,
            "connection_id": "somewhere-else",
        });
        assert!(serde_json::from_value::<TraceRequest>(document).is_err());
    }
}
