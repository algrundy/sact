//! Carbon decoding, applied to whatever the datasource produced.
//!
//! This module takes a [`RawTransaction`] and returns the SPL Token transfers
//! in it. It does not know, and must not learn, whether that transaction was
//! paged out of `getTransaction` or pushed down a gRPC subscription.
//!
//! Carbon's [`TokenProgramDecoder`] is used directly through its
//! [`InstructionDecoder`] impl rather than through Carbon's pipeline. The
//! pipeline owns its own datasources and processors, which is exactly the
//! structure this service needs to own instead; the decoder is the part worth
//! reusing, and it is a pure function from an instruction to a typed value.
//!
//! # Wallets, not token accounts
//!
//! An SPL transfer names *token accounts*. An investigator traces *wallets*.
//! Bridging the two is the substantive work here, and the transaction already
//! carries what it takes: post-execution token balances record each token
//! account's owner. When the owner is known the fact is wallet-to-wallet; when
//! it is not — a token account closed in the same transaction, say — the fact
//! falls back to the token account address and says so in its flags, rather
//! than silently claiming a token account is a wallet.

use carbon_core::instruction::InstructionDecoder;
use carbon_token_program_decoder::{
    TokenProgramDecoder,
    instructions::{TokenProgramInstruction, transfer::Transfer, transfer_checked::TransferChecked},
};
use solana_instruction::{AccountMeta, Instruction};
use solana_pubkey::Pubkey;

use crate::source::{InstructionPath, RawInstruction, RawTransaction};

/// One SPL Token transfer, resolved as far toward wallets as the transaction
/// allows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedTransfer {
    pub path: InstructionPath,
    /// `true` for `TransferChecked`, where the mint and decimals were asserted
    /// by the caller and verified on chain.
    pub checked: bool,
    pub source_token_account: String,
    pub destination_token_account: String,
    /// The signer that authorized the move. Usually the source wallet, but a
    /// delegate or a program PDA for a delegated transfer — which is why it is
    /// recorded separately from the sender rather than assumed to be it.
    pub authority: String,
    pub source_owner: Option<String>,
    pub destination_owner: Option<String>,
    pub mint: Option<String>,
    /// The on-chain amount, in the mint's base units. Kept exact: a `u64` of
    /// lamports does not survive a round trip through `f64`.
    pub amount_raw: u64,
    pub decimals: Option<u8>,
}

impl DecodedTransfer {
    /// The wallet the tokens left.
    ///
    /// The owner of the source token account when it is known, because that is
    /// who actually held the tokens. The authority only stands in when it is
    /// not — and for a non-delegated transfer those are the same address
    /// anyway.
    pub fn sender(&self) -> &str {
        self.source_owner
            .as_deref()
            .unwrap_or(&self.source_token_account)
    }

    /// The wallet the tokens reached, or the destination token account when
    /// its owner could not be resolved.
    pub fn receiver(&self) -> &str {
        self.destination_owner
            .as_deref()
            .unwrap_or(&self.destination_token_account)
    }

    pub fn sender_is_token_account(&self) -> bool {
        self.source_owner.is_none()
    }

    pub fn receiver_is_token_account(&self) -> bool {
        self.destination_owner.is_none()
    }

    /// The amount scaled into display units, when the mint's decimals are
    /// known. `None` means the caller must treat `amount_raw` as the value.
    pub fn ui_amount(&self) -> Option<f64> {
        let decimals = self.decimals?;
        Some(self.amount_raw as f64 / 10f64.powi(i32::from(decimals)))
    }
}

/// Every SPL Token transfer in one transaction, in instruction order.
pub fn decode_transfers(transaction: &RawTransaction) -> Vec<DecodedTransfer> {
    let decoder = TokenProgramDecoder;
    transaction
        .instructions
        .iter()
        .filter_map(|raw| {
            let instruction = build_instruction(transaction, raw)?;
            let decoded = decoder.decode_instruction(&instruction)?;
            transfer_from(transaction, raw.path, decoded)
        })
        .collect()
}

/// Rebuilds the `solana_instruction::Instruction` Carbon decodes from.
///
/// Returns `None` when an account index is out of range or a key is not a
/// valid pubkey. Both mean this instruction cannot be reasoned about, and a
/// trace that skips it is more honest than one that guesses.
fn build_instruction(
    transaction: &RawTransaction,
    raw: &RawInstruction,
) -> Option<Instruction> {
    let program_id: Pubkey = transaction.key(raw.program_id_index)?.pubkey.parse().ok()?;
    let accounts = raw
        .account_indexes
        .iter()
        .map(|index| {
            let key = transaction.key(*index)?;
            Some(AccountMeta {
                pubkey: key.pubkey.parse().ok()?,
                is_signer: key.signer,
                is_writable: key.writable,
            })
        })
        .collect::<Option<Vec<_>>>()?;

    Some(Instruction {
        program_id,
        accounts,
        data: raw.data.clone(),
    })
}

/// Narrows a decoded Token Program instruction to the two that move tokens
/// between accounts.
///
/// Mints and burns also change balances, but they are not a transfer between
/// two parties and would be a different predicate; they are deliberately not
/// folded in here.
fn transfer_from(
    transaction: &RawTransaction,
    path: InstructionPath,
    decoded: TokenProgramInstruction,
) -> Option<DecodedTransfer> {
    match decoded {
        TokenProgramInstruction::Transfer { data, accounts, .. } => {
            let Transfer { amount } = data;
            Some(resolve(
                transaction,
                path,
                false,
                accounts.source.to_string(),
                accounts.destination.to_string(),
                accounts.authority.to_string(),
                None,
                amount,
                None,
            ))
        }
        TokenProgramInstruction::TransferChecked { data, accounts, .. } => {
            let TransferChecked { amount, decimals } = data;
            Some(resolve(
                transaction,
                path,
                true,
                accounts.source.to_string(),
                accounts.destination.to_string(),
                accounts.authority.to_string(),
                Some(accounts.mint.to_string()),
                amount,
                Some(decimals),
            ))
        }
        _ => None,
    }
}

/// Joins the decoded instruction against the transaction's token balances.
#[allow(clippy::too_many_arguments)]
fn resolve(
    transaction: &RawTransaction,
    path: InstructionPath,
    checked: bool,
    source_token_account: String,
    destination_token_account: String,
    authority: String,
    mint: Option<String>,
    amount_raw: u64,
    decimals: Option<u8>,
) -> DecodedTransfer {
    let source = transaction.token_account(&source_token_account);
    let destination = transaction.token_account(&destination_token_account);

    DecodedTransfer {
        path,
        checked,
        // `TransferChecked` carries the mint and decimals the chain verified,
        // so they win. A plain `Transfer` has neither and must fall back to
        // whichever side of the transfer the balances describe.
        mint: mint.or_else(|| {
            source
                .or(destination)
                .map(|snapshot| snapshot.mint.clone())
        }),
        decimals: decimals.or_else(|| {
            source
                .or(destination)
                .map(|snapshot| snapshot.decimals)
        }),
        source_owner: source.and_then(|snapshot| snapshot.owner.clone()),
        destination_owner: destination.and_then(|snapshot| snapshot.owner.clone()),
        source_token_account,
        destination_token_account,
        authority,
        amount_raw,
    }
}
