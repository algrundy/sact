//! The RPC datasource against a live endpoint.
//!
//! Ignored by default: it needs the network, and a public endpoint's rate
//! limits are not something a unit test suite should depend on. Run it when
//! the RPC adapter changes:
//!
//! ```sh
//! cargo test -p vtrace --test rpc_live -- --ignored --test-threads=1 --nocapture
//! ```
//!
//! `--test-threads=1` matters on the public endpoint, which allows only a
//! handful of requests per window; parallel tests exhaust it. Point
//! `VTRACE_RPC_ENDPOINT` at the provider a deployment actually uses and the
//! limit stops mattering.
//!
//! These tests are deliberately small — a few signatures each — because their
//! job is to prove the adapter speaks the protocol correctly, not to measure
//! throughput. When the endpoint's quota is what stopped a run, they say so
//! and stop rather than reporting a failure the adapter did not cause.

use sact_runtime::{Secret, SolanaRpcConnection};
use vtrace::{BackendFailure, DataSource, RpcDataSource, RpcSettings, SourceEvent, SourceRequest};

/// The SPL Token program itself: guaranteed recent activity, and guaranteed to
/// be a real 32-byte address.
const BUSY_ADDRESS: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";

fn connection() -> SolanaRpcConnection {
    let endpoint = std::env::var("VTRACE_RPC_ENDPOINT")
        .unwrap_or_else(|_| "https://api.mainnet-beta.solana.com".to_owned());
    SolanaRpcConnection {
        endpoint: Secret::new(endpoint),
        bearer_token: std::env::var("VTRACE_RPC_BEARER_TOKEN")
            .ok()
            .map(Secret::new),
        allow_http: false,
    }
}

fn source() -> RpcDataSource {
    RpcDataSource::new(
        &connection(),
        "confirmed",
        RpcSettings {
            page_size: 5,
            // One at a time: the public endpoint's quota is small enough that
            // concurrency is what exhausts it, not volume.
            concurrency: 1,
            ..RpcSettings::default()
        },
    )
    .expect("the RPC client must build")
}

/// Distinguishes "the endpoint would not serve us" from "the adapter is
/// wrong". Only the second is a test failure.
fn quota_exhausted(failure: &BackendFailure) -> bool {
    failure.code == "rpc_unavailable" && failure.message.contains("429")
}

fn skip_on_quota(failure: &BackendFailure) {
    assert!(
        quota_exhausted(failure),
        "the RPC adapter failed: {failure}"
    );
    eprintln!(
        "SKIPPED: the endpoint's request quota was exhausted ({failure}). \
         Set VTRACE_RPC_ENDPOINT to a provider endpoint to run this properly."
    );
}

#[tokio::test]
#[ignore = "requires network access to a Solana RPC endpoint"]
async fn the_endpoint_answers_a_readiness_probe() {
    if let Err(failure) = source().probe().await {
        skip_on_quota(&failure);
    }
}

#[tokio::test]
#[ignore = "requires network access to a Solana RPC endpoint"]
async fn a_bounded_backfill_yields_real_transactions_and_then_a_cursor() {
    let mut stream = match source()
        .open(&SourceRequest {
            address: BUSY_ADDRESS.to_owned(),
            cursor: None,
            until: None,
            maximum_signatures: 3,
        })
        .await
    {
        Ok(stream) => stream,
        Err(failure) => return skip_on_quota(&failure),
    };

    let mut transactions = 0;
    while let Some(event) = stream.next().await {
        match event {
            Ok(SourceEvent::Transaction(transaction)) => {
                transactions += 1;
                assert!(!transaction.signature.is_empty());
                assert!(transaction.slot > 0);
                assert!(
                    !transaction.account_keys.is_empty(),
                    "a real transaction has account keys"
                );
                println!(
                    "slot {} signature {} instructions {} token accounts {}",
                    transaction.slot,
                    transaction.signature,
                    transaction.instructions.len(),
                    transaction.token_accounts.len(),
                );
            }
            Ok(SourceEvent::Exhausted { next_cursor }) => {
                // The SPL Token program has far more than three signatures, so
                // the ceiling — not history — is what stopped this walk.
                assert!(
                    next_cursor.is_some(),
                    "a ceiling-bounded walk must return a resume cursor"
                );
                assert!(transactions > 0, "the address must have had activity");
                return;
            }
            Err(failure) => return skip_on_quota(&failure),
        }
    }
    panic!("the backfill ended without an Exhausted frame");
}

/// The whole pipeline against the live chain: fetch, decode with Carbon, map
/// to facts.
///
/// This is the test that proves the service works on data nobody wrote for it.
#[tokio::test]
#[ignore = "requires network access to a Solana RPC endpoint"]
async fn real_transactions_decode_into_facts() {
    let mut stream = match source()
        .open(&SourceRequest {
            address: BUSY_ADDRESS.to_owned(),
            cursor: None,
            until: None,
            maximum_signatures: 3,
        })
        .await
    {
        Ok(stream) => stream,
        Err(failure) => return skip_on_quota(&failure),
    };

    let mut facts = 0;
    while let Some(event) = stream.next().await {
        match event {
            Ok(SourceEvent::Transaction(transaction)) => {
                for transfer in vtrace::decode_transfers(&transaction) {
                    let fact = vtrace::transfer_fact(
                        &transaction,
                        &transfer,
                        "rpc_backfill",
                        chrono::Utc::now(),
                    );

                    assert_eq!(fact.family, "solana");
                    assert_eq!(fact.predicate, "transferred_to");
                    assert_eq!(fact.subject_type, "wallet");
                    assert_eq!(fact.confidence, 1.0);
                    assert!(!fact.subject_id.is_empty());
                    assert!(fact.object_id.is_some());

                    // Provenance must carry what the schema was promised.
                    let provenance: serde_json::Value =
                        serde_json::from_str(&fact.provenance_json).unwrap();
                    assert_eq!(provenance["signature"], transaction.signature);
                    assert_eq!(provenance["slot"], transaction.slot);

                    println!(
                        "{} -> {} : {:?} {:?}",
                        fact.subject_id,
                        fact.object_id.as_deref().unwrap_or("?"),
                        fact.value_number,
                        fact.value_unit,
                    );
                    facts += 1;
                }
            }
            Ok(SourceEvent::Exhausted { .. }) => break,
            Err(failure) => return skip_on_quota(&failure),
        }
    }

    assert!(
        facts > 0,
        "three transactions against the Token Program should contain at least one transfer"
    );
}
