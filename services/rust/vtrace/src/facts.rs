//! Mapping decoded transfers onto [`Fact`] rows.
//!
//! The row shape itself is [`valle_core::facts`], shared by every service that
//! records knowledge. What lives here is the Solana-specific half: which
//! family and predicate a transfer belongs to, what goes in its provenance,
//! and what a reader must be warned about.
//!
//! ```text
//! DecodedTransfer ─▶ Fact { subject wallet, transferred_to, object wallet }
//! ```
//!
//! Two decisions are worth stating outright.
//!
//! **Confidence is [`OBSERVED_CONFIDENCE`].** These facts are read off the
//! ledger, not inferred from it. A decoded `Transfer` instruction in a
//! committed transaction is what happened. Anything genuinely uncertain —
//! whether a token account's owner could be resolved, whether the amount could
//! be scaled — is recorded in `flags_json`, not by discounting confidence,
//! because a reader filtering on full confidence should not silently lose
//! ledger truth.
//!
//! **Fact ids are deterministic.** Deduplication is not wired in yet and
//! overlapping traces will re-emit rows, but hashing the transfer's identity
//! rather than generating a fresh id means those duplicates are byte-identical
//! and collapse to a single row the moment vdupe, a `ReplacingMergeTree`, or a
//! plain `GROUP BY` is applied.

use chrono::{DateTime, Utc};
pub use valle_core::facts::{Fact, OBSERVED_CONFIDENCE};
use valle_core::facts::derive_fact_id;

use crate::{decode::DecodedTransfer, source::RawTransaction};

/// The fact family every row this service emits belongs to.
pub const FACT_FAMILY: &str = "solana";
/// The fact name for an SPL Token transfer.
pub const TRANSFER_FACT_NAME: &str = "spl_token_transfer";
/// The predicate the schema pins for a transfer.
pub const TRANSFER_PREDICATE: &str = "transferred_to";

const WALLET: &str = "wallet";

/// Builds the fact row for one decoded transfer.
///
/// `source_kind` is the datasource's own name; it lands in provenance so an
/// operator can tell a backfilled fact from a streamed one later, without the
/// fact carrying an endpoint.
pub fn transfer_fact(
    transaction: &RawTransaction,
    transfer: &DecodedTransfer,
    source_kind: &str,
    observed_at: DateTime<Utc>,
) -> Fact {
    let sender = transfer.sender();
    let receiver = transfer.receiver();

    // Display units when the mint's decimals are known, raw base units
    // otherwise — and `amount_is_raw` in the flags either way, so a reader is
    // never left guessing which scale a number is on.
    let ui_amount = transfer.ui_amount();
    let value_number = ui_amount.unwrap_or(transfer.amount_raw as f64);

    let provenance = serde_json::json!({
        "signature": transaction.signature,
        "slot": transaction.slot,
        "instruction_path": transfer.path.to_string(),
        "block_time": transaction.block_time.map(|at| at.to_rfc3339()),
        "source": source_kind,
        "decoder": "carbon:token-program",
        "extractor": "vtrace",
    });

    let props = serde_json::json!({
        // The exact ledger amount, as a string: a u64 can exceed what an f64
        // represents without loss, and `value_number` is a Float64 column.
        "amount_raw": transfer.amount_raw.to_string(),
        "decimals": transfer.decimals,
        "mint": transfer.mint,
        "source_token_account": transfer.source_token_account,
        "destination_token_account": transfer.destination_token_account,
        // Distinct from the sender for a delegated transfer, which is often
        // the interesting part of one.
        "authority": transfer.authority,
        "instruction": if transfer.checked { "transfer_checked" } else { "transfer" },
    });

    let flags = serde_json::json!({
        "transaction_succeeded": transaction.succeeded,
        "amount_is_raw": ui_amount.is_none(),
        // True when the address in `subject_id`/`object_id` is a token
        // account because its owning wallet could not be resolved from the
        // transaction's token balances.
        "sender_is_token_account": transfer.sender_is_token_account(),
        "receiver_is_token_account": transfer.receiver_is_token_account(),
        "delegated": transfer.authority != sender,
    });

    let mut fact = Fact::new(
        transfer_fact_id(transaction, transfer),
        FACT_FAMILY,
        TRANSFER_FACT_NAME,
        WALLET,
        sender,
        TRANSFER_PREDICATE,
        OBSERVED_CONFIDENCE,
        observed_at,
    )
    .about(WALLET, receiver)
    // The mint is the unit the amount is denominated in.
    .with_number(value_number, transfer.mint.clone())
    .with_provenance(&provenance)
    .with_props(&props)
    .with_flags(&flags);

    // When the transfer happened, as against `observed_at`, which is when this
    // service saw it.
    if let Some(block_time) = transaction.block_time {
        fact = fact.with_date(block_time);
    }
    fact
}

/// A stable id for one transfer.
///
/// Derived from what makes the transfer unique on chain — the transaction it
/// is in and its position within that transaction — plus the fact shape, so
/// that a second fact kind over the same instruction would not collide with
/// this one. The same transfer reached through two different address traces
/// hashes to the same id.
pub fn transfer_fact_id(transaction: &RawTransaction, transfer: &DecodedTransfer) -> String {
    derive_fact_id([
        FACT_FAMILY,
        TRANSFER_FACT_NAME,
        TRANSFER_PREDICATE,
        transaction.signature.as_str(),
        transfer.path.to_string().as_str(),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::InstructionPath;

    fn transaction() -> RawTransaction {
        RawTransaction {
            signature: "5Xy".into(),
            slot: 250_000_000,
            block_time: DateTime::from_timestamp(1_700_000_000, 0),
            succeeded: true,
            account_keys: Vec::new(),
            instructions: Vec::new(),
            token_accounts: Vec::new(),
        }
    }

    fn transfer() -> DecodedTransfer {
        DecodedTransfer {
            path: InstructionPath::top_level(0),
            checked: true,
            source_token_account: "SourceTokenAccount".into(),
            destination_token_account: "DestinationTokenAccount".into(),
            authority: "SenderWallet".into(),
            source_owner: Some("SenderWallet".into()),
            destination_owner: Some("ReceiverWallet".into()),
            mint: Some("MintAddress".into()),
            amount_raw: 1_500_000,
            decimals: Some(6),
        }
    }

    #[test]
    fn a_transfer_maps_onto_the_pinned_schema_shape() {
        let fact = transfer_fact(&transaction(), &transfer(), "rpc_backfill", Utc::now());

        assert_eq!(fact.subject_type, "wallet");
        assert_eq!(fact.subject_id, "SenderWallet");
        assert_eq!(fact.predicate, "transferred_to");
        assert_eq!(fact.object_id.as_deref(), Some("ReceiverWallet"));
        assert_eq!(fact.value_number, Some(1.5));
        assert_eq!(fact.value_unit.as_deref(), Some("MintAddress"));
        assert_eq!(fact.confidence, 1.0);
    }

    #[test]
    fn the_block_time_is_the_facts_date_and_the_trace_time_is_its_observation() {
        let observed_at = Utc::now();
        let fact = transfer_fact(&transaction(), &transfer(), "rpc_backfill", observed_at);

        assert_eq!(fact.value_date, transaction().block_time);
        assert_eq!(fact.observed_at, observed_at);
    }

    #[test]
    fn provenance_carries_the_signature_and_slot() {
        let fact = transfer_fact(&transaction(), &transfer(), "rpc_backfill", Utc::now());
        let provenance: serde_json::Value = serde_json::from_str(&fact.provenance_json).unwrap();

        assert_eq!(provenance["signature"], "5Xy");
        assert_eq!(provenance["slot"], 250_000_000u64);
        assert_eq!(provenance["source"], "rpc_backfill");
    }

    #[test]
    fn the_exact_ledger_amount_survives_in_props() {
        // 2^53 + 1: representable as a u64, not as an f64.
        let mut transfer = transfer();
        transfer.amount_raw = 9_007_199_254_740_993;
        transfer.decimals = None;

        let fact = transfer_fact(&transaction(), &transfer, "rpc_backfill", Utc::now());
        let props: serde_json::Value = serde_json::from_str(&fact.props_json).unwrap();

        assert_eq!(props["amount_raw"], "9007199254740993");
        let flags: serde_json::Value = serde_json::from_str(&fact.flags_json).unwrap();
        assert_eq!(flags["amount_is_raw"], true);
    }

    #[test]
    fn the_same_transfer_reached_twice_is_the_same_fact() {
        let (transaction, transfer) = (transaction(), transfer());
        let first = transfer_fact(&transaction, &transfer, "rpc_backfill", Utc::now());
        let second = transfer_fact(&transaction, &transfer, "rpc_backfill", Utc::now());

        assert_eq!(first.fact_id, second.fact_id);
    }

    #[test]
    fn two_transfers_in_one_transaction_are_two_facts() {
        let transaction = transaction();
        let mut second = transfer();
        second.path = InstructionPath::inner(0, 1);

        assert_ne!(
            transfer_fact_id(&transaction, &transfer()),
            transfer_fact_id(&transaction, &second)
        );
    }

    #[test]
    fn an_unresolvable_owner_is_flagged_rather_than_claimed_to_be_a_wallet() {
        let mut transfer = transfer();
        transfer.destination_owner = None;

        let fact = transfer_fact(&transaction(), &transfer, "rpc_backfill", Utc::now());
        let flags: serde_json::Value = serde_json::from_str(&fact.flags_json).unwrap();

        assert_eq!(fact.object_id.as_deref(), Some("DestinationTokenAccount"));
        assert_eq!(flags["receiver_is_token_account"], true);
        assert_eq!(fact.confidence, 1.0, "ledger truth is not discounted");
    }

    #[test]
    fn a_delegated_transfer_names_the_owner_as_sender_and_flags_the_delegate() {
        let mut transfer = transfer();
        transfer.authority = "DelegateWallet".into();

        let fact = transfer_fact(&transaction(), &transfer, "rpc_backfill", Utc::now());
        let props: serde_json::Value = serde_json::from_str(&fact.props_json).unwrap();
        let flags: serde_json::Value = serde_json::from_str(&fact.flags_json).unwrap();

        assert_eq!(fact.subject_id, "SenderWallet");
        assert_eq!(props["authority"], "DelegateWallet");
        assert_eq!(flags["delegated"], true);
    }
}
