//! A persisted signature authorizes only the matching lane, intent, nonce and fee.
use crate::{model, rpc};
use alloy::consensus::{Transaction, transaction::SignerRecoverable};
use alloy::eips::eip2718::Decodable2718;
use alloy::{consensus, primitives};
use serde_json::json;
use sqlx::Row;

pub(super) struct Verified {
    intent: model::Intent,
    envelope: consensus::TxEnvelope,
}

impl Verified {
    pub(super) fn envelope(&self) -> &consensus::TxEnvelope {
        &self.envelope
    }

    pub(super) fn matches_intent(&self, receipt: &rpc::Receipt) -> bool {
        receipt.matches_intent(&self.intent, *self.envelope.tx_hash())
    }
}

/// Decode exactly one signed call. A valid signature from another account or network
/// cannot authorize the caller's intent.
pub(super) fn decode(
    mut bytes: &[u8],
    intent: &model::Intent,
    chain: u64,
    nonce: u64,
    hash: primitives::B256,
) -> eyre::Result<consensus::TxEnvelope> {
    let tx = consensus::TxEnvelope::decode_2718(&mut bytes)?;
    eyre::ensure!(
        bytes.is_empty() && tx.is_eip1559(),
        "invalid stored type-2 envelope"
    );
    eyre::ensure!(
        tx.chain_id() == Some(chain)
            && tx.nonce() == nonce
            && tx.tx_hash() == &hash
            && tx.to() == Some(intent.to)
            && tx.value() == intent.value
            && tx.input() == &intent.data
            && tx.recover_signer()? == intent.sender,
        "signature does not match stored request"
    );
    Ok(tx)
}

/// A missing or malformed scalar cannot prove the binding. Propagate SQL errors separately.
fn field<T: std::str::FromStr>(
    row: &sqlx::postgres::PgRow,
    name: &str,
) -> Result<Option<T>, sqlx::Error> {
    match row.try_get::<Option<&str>, _>(name)?.map(str::parse) {
        Some(Ok(value)) => Ok(Some(value)),
        Some(Err(_)) | None => Ok(None),
    }
}

/// A missing column is a storage error. Contradictory or malformed values are evidence
/// against this attempt and must quarantine the lane without logging the signed bytes.
pub(super) fn verify(row: &sqlx::postgres::PgRow) -> Result<Option<Verified>, sqlx::Error> {
    let Ok(intent) = serde_json::from_value::<model::Intent>(row.try_get("body")?) else {
        return Ok(None);
    };
    let (Some(chain), Some(nonce), Some(hash)) = (
        field(row, "chain")?,
        field(row, "nonce")?,
        field(row, "hash")?,
    ) else {
        return Ok(None);
    };
    let Ok(envelope) = decode(row.try_get("signed_bytes")?, &intent, chain, nonce, hash) else {
        return Ok(None);
    };
    let fee = model::execution_fee(envelope.gas_limit(), envelope.max_fee_per_gas());
    let valid = field(row, "sender")? == Some(intent.sender)
        && field(row, "execution_fee")? == Some(fee)
        && field::<primitives::U256>(row, "fee_ceiling")?.is_some_and(|cap| fee <= cap)
        && intent
            .execution_fee_ceiling_wei
            .is_none_or(|cap| fee <= cap);
    Ok(valid.then_some(Verified { intent, envelope }))
}

/// Do not expose the signed payload or private provider metadata in the public history.
pub(super) async fn dispute(pool: &sqlx::PgPool, id: uuid::Uuid) -> eyre::Result<()> {
    super::dispute(
        pool,
        id,
        json!({"dispute": "signed_attempt_mismatch"}),
        "signed_attempt_mismatch",
    )
    .await
}
