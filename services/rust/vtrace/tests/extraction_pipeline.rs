//! The extraction pipeline, end to end, without a network.
//!
//! A real `getTransaction` response document goes in at the RPC adapter's
//! normalizer; real Carbon decoding and real fact mapping run in the middle;
//! `gumpla.facts` rows come out. The only thing standing in for production is
//! where the bytes came from — which is the boundary this service was built
//! around.

use vtrace::{Fact, RawTransaction, decode_transfers, normalize_response, transfer_fact};

/// The SPL Token program. Carbon's decoder checks this exactly, so it is the
/// one address in these fixtures that cannot be invented.
const TOKEN_PROGRAM: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";

const SENDER_WALLET: &str = "4vJ9JU1bJJE96FWSJKvHsmmFADCg4gpZQff4P3bkLKi";
const RECEIVER_WALLET: &str = "8qbHbw2BbbTHBW1sbeqakYXVKRQM8Ne7pLK7m6CVfeR";
const SOURCE_TOKEN_ACCOUNT: &str = "CktRuQ2mttgRGkXJtyksdKHjUdc2C4TgDzyB98oEzy8";
const DESTINATION_TOKEN_ACCOUNT: &str = "GgBaCs3NCBuZN12kCJgAW63ydqohFkHEdfdEXBPzLHq";
const MINT: &str = "LbUiWL3xVV8hTFYBVdbTNrpDo41NKS6o3LHHuDzjfcY";
const DELEGATE: &str = "US517G5965aydkZ46HS38QLi7UQiSojurfbQfKCELFx";

/// `Transfer { amount: 1_500_000 }`: discriminator 3, then a little-endian
/// u64, base58 encoded the way the RPC returns instruction data.
const TRANSFER_DATA: &str = "3VfVJ4RDQDb5";
/// `TransferChecked { amount: 2_000_000, decimals: 6 }`: discriminator 12.
const TRANSFER_CHECKED_DATA: &str = "hjpvsgZYb6LaR";

const SIGNATURE: &str =
    "BUguQsv2ZuHus54HAFzjdJHzZBkygAjKhEeYwSG19tUfUyvvz3worsdQCdAXDNjakJHioSiyxhFiDJrm8XpSXRA";

/// A `getTransaction` response carrying one top-level SPL transfer.
///
/// Account order matters: `Transfer` arranges its accounts positionally as
/// source, destination, authority.
fn transfer_response(data: &str, authority: &str) -> serde_json::Value {
    serde_json::json!({
        "slot": 250_000_000u64,
        "blockTime": 1_700_000_000i64,
        "transaction": {
            "message": {
                "accountKeys": [
                    SENDER_WALLET,
                    SOURCE_TOKEN_ACCOUNT,
                    DESTINATION_TOKEN_ACCOUNT,
                    authority,
                    MINT,
                    TOKEN_PROGRAM
                ],
                "header": {
                    "numRequiredSignatures": 1,
                    "numReadonlySignedAccounts": 0,
                    "numReadonlyUnsignedAccounts": 2
                },
                "instructions": [{
                    "programIdIndex": 5,
                    "accounts": if data == TRANSFER_CHECKED_DATA {
                        // source, mint, destination, authority
                        vec![1u8, 4, 2, 3]
                    } else {
                        // source, destination, authority
                        vec![1u8, 2, 3]
                    },
                    "data": data,
                    "stackHeight": null
                }]
            }
        },
        "meta": {
            "err": null,
            "innerInstructions": [],
            "postTokenBalances": [
                {
                    "accountIndex": 1,
                    "mint": MINT,
                    "owner": SENDER_WALLET,
                    "uiTokenAmount": { "decimals": 6 }
                },
                {
                    "accountIndex": 2,
                    "mint": MINT,
                    "owner": RECEIVER_WALLET,
                    "uiTokenAmount": { "decimals": 6 }
                }
            ]
        }
    })
}

fn facts_for(document: serde_json::Value) -> (RawTransaction, Vec<Fact>) {
    let transaction = normalize_response(SIGNATURE, document).expect("the fixture must normalize");
    let facts = decode_transfers(&transaction)
        .iter()
        .map(|transfer| transfer_fact(&transaction, transfer, "fixture", chrono::Utc::now()))
        .collect();
    (transaction, facts)
}

#[test]
fn a_plain_transfer_becomes_one_wallet_to_wallet_fact() {
    let (_, facts) = facts_for(transfer_response(TRANSFER_DATA, SENDER_WALLET));

    assert_eq!(facts.len(), 1, "expected exactly one transfer fact");
    let fact = &facts[0];

    assert_eq!(fact.family, "solana");
    assert_eq!(fact.name, "spl_token_transfer");
    assert_eq!(fact.subject_type, "wallet");
    assert_eq!(fact.subject_id, SENDER_WALLET);
    assert_eq!(fact.predicate, "transferred_to");
    assert_eq!(fact.object_type.as_deref(), Some("wallet"));
    assert_eq!(fact.object_id.as_deref(), Some(RECEIVER_WALLET));
    // 1_500_000 base units at 6 decimals.
    assert_eq!(fact.value_number, Some(1.5));
    assert_eq!(fact.value_unit.as_deref(), Some(MINT));
    assert_eq!(fact.confidence, 1.0);
}

#[test]
fn transfer_checked_decodes_through_the_same_path() {
    let (_, facts) = facts_for(transfer_response(TRANSFER_CHECKED_DATA, SENDER_WALLET));

    assert_eq!(facts.len(), 1);
    assert_eq!(facts[0].value_number, Some(2.0));
    assert_eq!(facts[0].value_unit.as_deref(), Some(MINT));

    let props: serde_json::Value = serde_json::from_str(&facts[0].props_json).unwrap();
    assert_eq!(props["instruction"], "transfer_checked");
}

#[test]
fn provenance_carries_the_signature_and_slot_the_schema_requires() {
    let (_, facts) = facts_for(transfer_response(TRANSFER_DATA, SENDER_WALLET));
    let provenance: serde_json::Value = serde_json::from_str(&facts[0].provenance_json).unwrap();

    assert_eq!(provenance["signature"], SIGNATURE);
    assert_eq!(provenance["slot"], 250_000_000u64);
    assert_eq!(provenance["instruction_path"], "0");
}

#[test]
fn the_token_accounts_are_resolved_to_the_wallets_that_own_them() {
    let (_, facts) = facts_for(transfer_response(TRANSFER_DATA, SENDER_WALLET));
    let props: serde_json::Value = serde_json::from_str(&facts[0].props_json).unwrap();
    let flags: serde_json::Value = serde_json::from_str(&facts[0].flags_json).unwrap();

    // The fact names wallets; the token accounts it came from are kept.
    assert_eq!(props["source_token_account"], SOURCE_TOKEN_ACCOUNT);
    assert_eq!(
        props["destination_token_account"],
        DESTINATION_TOKEN_ACCOUNT
    );
    assert_eq!(flags["sender_is_token_account"], false);
    assert_eq!(flags["receiver_is_token_account"], false);
}

#[test]
fn a_delegated_transfer_credits_the_owner_and_records_the_delegate() {
    let (_, facts) = facts_for(transfer_response(TRANSFER_DATA, DELEGATE));
    let props: serde_json::Value = serde_json::from_str(&facts[0].props_json).unwrap();
    let flags: serde_json::Value = serde_json::from_str(&facts[0].flags_json).unwrap();

    // The tokens left the owner's account, not the delegate's.
    assert_eq!(facts[0].subject_id, SENDER_WALLET);
    assert_eq!(props["authority"], DELEGATE);
    assert_eq!(flags["delegated"], true);
}

#[test]
fn a_non_token_instruction_produces_no_facts() {
    let mut document = transfer_response(TRANSFER_DATA, SENDER_WALLET);
    // Point the instruction at the system program instead.
    document["transaction"]["message"]["accountKeys"][5] =
        serde_json::json!("11111111111111111111111111111111");

    let (_, facts) = facts_for(document);
    assert!(facts.is_empty(), "a non-token program must not decode");
}

#[test]
fn a_token_instruction_that_is_not_a_transfer_produces_no_facts() {
    let mut document = transfer_response(TRANSFER_DATA, SENDER_WALLET);
    // `SyncNative`, discriminator 17, base58 of [17].
    document["transaction"]["message"]["instructions"][0]["data"] = serde_json::json!("J");

    let (_, facts) = facts_for(document);
    assert!(facts.is_empty(), "only transfers become transfer facts");
}

#[test]
fn a_transfer_nested_in_a_cpi_is_found_and_distinguished_by_its_path() {
    let mut document = transfer_response(TRANSFER_DATA, SENDER_WALLET);
    // The same transfer again, this time as an inner instruction of the first.
    document["meta"]["innerInstructions"] = serde_json::json!([{
        "index": 0,
        "instructions": [{
            "programIdIndex": 5,
            "accounts": [1, 2, 3],
            "data": TRANSFER_DATA,
            "stackHeight": 2
        }]
    }]);

    let (_, facts) = facts_for(document);

    assert_eq!(facts.len(), 2, "the CPI transfer must be decoded too");
    let paths: Vec<_> = facts
        .iter()
        .map(|fact| {
            let provenance: serde_json::Value =
                serde_json::from_str(&fact.provenance_json).unwrap();
            provenance["instruction_path"].as_str().unwrap().to_owned()
        })
        .collect();
    assert_eq!(paths, ["0", "0.0"]);
    assert_ne!(
        facts[0].fact_id, facts[1].fact_id,
        "identical transfers at different paths are different facts"
    );
}

#[test]
fn the_same_transaction_reached_from_two_traces_yields_identical_rows() {
    let (_, first) = facts_for(transfer_response(TRANSFER_DATA, SENDER_WALLET));
    let (_, second) = facts_for(transfer_response(TRANSFER_DATA, SENDER_WALLET));

    // Deduplication is not wired in yet, so overlapping traces re-emit. What
    // this service owes vdupe is that the duplicates be identical apart from
    // when they were observed.
    assert_eq!(first[0].fact_id, second[0].fact_id);
    let strip = |fact: &Fact| Fact {
        observed_at: chrono::DateTime::UNIX_EPOCH,
        ..fact.clone()
    };
    assert_eq!(strip(&first[0]), strip(&second[0]));
}
