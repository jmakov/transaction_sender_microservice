//! Keep permit fields private from signing and recovery. Only a committed claim issues one.
use crate::{config, rpc};
use alloy::primitives;
use eyre::OptionExt;
use serde_json::json;
use sqlx::Row;

/// The only value that can dispatch an envelope. Consuming it prevents a second call on the same claim.
///
/// ```compile_fail,E0382
/// use transaction_sender::worker;
/// async fn send_twice(permit: worker::DispatchPermit<'_>) -> eyre::Result<()> {
///     permit.send().await?;
///     permit.send().await
/// }
/// ```
///
/// Private fields prevent a caller from inventing a permit without debiting the call budget.
///
/// ```compile_fail,E0451
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/compile_checks/crate_modules.rs"));
/// fn skip_claim(lane: &config::RestoredLane, deadline: std::time::Instant) {
///     let forged = store::DispatchPermit {
///         id: uuid::Uuid::nil(),
///         call_number: 1,
///         bytes: alloy::primitives::Bytes::new(),
///         hash: alloy::primitives::B256::ZERO,
///         deadline,
///         lane,
///     };
/// }
/// # fn main() {}
/// ```
pub struct DispatchPermit<'lane> {
    id: uuid::Uuid,
    call_number: i32,
    bytes: primitives::Bytes,
    hash: primitives::B256,
    deadline: std::time::Instant,
    lane: &'lane config::RestoredLane,
}

impl<'pass> super::CommittedAttempt<'pass> {
    /// Consume the attempt and spend one slot under the original lane and head.
    pub async fn claim(self) -> eyre::Result<Option<DispatchPermit<'pass>>> {
        let (pool, l) = self.pass.restored().parts();
        let head = &self.pass.funds().retry_head;
        let mut tx = pool.begin().await?;
        let lane = super::lock_lane(&mut tx, l).await?;
        let checkpoint = lane.try_get::<serde_json::Value, _>("checkpoint")?;
        let finalized_nonce: u64 = serde_json::from_value(checkpoint["nonce"].clone())?;
        if lane.try_get::<bool, _>("frozen")?
            || lane.try_get::<Option<String>, _>("retry_tip")? != Some(head.hash.to_string())
        {
            return Ok(None);
        }
        let started = std::time::Instant::now();
        // Previously stored signed rows may already sit above an unclaimed or missing nonce.
        // A first claim requires a claimed owner for every lower slot above the checkpoint.
        let row=sqlx::query("UPDATE intents AS owner SET calls=calls+1,stage='tracking',revision=revision+1,
            reason=CASE WHEN calls=call_limit-1 THEN 'attempt_budget_exhausted' ELSE 'dispatch_outcome_unknown' END,last_send_head=$4::text::numeric,retry_from_head=NULL
            WHERE id=$1 AND chain=$2 AND sender=$3 AND owned AND stage IN ('signed','tracking') AND calls<call_limit
            AND cutoff_ms>floor(extract(epoch from clock_timestamp())*1000)::bigint
            AND (last_send_head IS NULL OR coalesce(retry_from_head,last_send_head)+$5::text::numeric <= $4::text::numeric)
            AND execution_fee <= least(fee_ceiling::numeric,$6::text::numeric)
            AND native_hold-(body->>'value')::numeric-execution_fee >= $7::text::numeric
            AND nonce >= $8::text::numeric AND (calls>0 OR nonce-$8::text::numeric = (SELECT count(*) FROM intents p
                WHERE p.chain=owner.chain AND p.sender=owner.sender AND p.owned AND p.calls>0
                  AND p.nonce >= $8::text::numeric AND p.nonce < owner.nonce))
            RETURNING calls,chain,sender,body,nonce::text,hash,signed_bytes,execution_fee::text,fee_ceiling,
                greatest(0, cutoff_ms-floor(extract(epoch from clock_timestamp())*1000)::bigint) AS remaining_ms")
            .bind(self.id).bind(l.chain.to_string()).bind(l.address.to_string()).bind(head.height.to_string()).bind(l.retry_heads.to_string())
            .bind(l.ceiling.to_string()).bind(l.surcharge.to_string()).bind(finalized_nonce.to_string()).fetch_optional(&mut *tx).await?;
        let Some(row) = row else { return Ok(None) };
        // Verify the exact row returned by the debit before it can commit or mint a permit.
        let hash = self.hash;
        if super::attempt::verify(&row)?.is_none_or(|a| a.envelope().tx_hash() != &hash) {
            tx.rollback().await?;
            super::attempt::dispute(pool, self.id).await?;
            return Ok(None);
        }
        let bytes: Vec<u8> = row.try_get("signed_bytes")?;
        let remaining = u64::try_from(row.try_get::<i64, _>("remaining_ms")?)?;
        let deadline = started
            .checked_add(std::time::Duration::from_millis(remaining))
            .ok_or_eyre("deadline overflow")?;
        tx.commit().await?;
        tracing::info!(id=%self.id,chain=l.chain,%hash,event="dispatch.claimed");
        Ok(Some(DispatchPermit {
            id: self.id,
            call_number: row.try_get("calls")?,
            bytes: bytes.into(),
            hash,
            deadline,
            lane: self.pass.restored(),
        }))
    }
}

impl<'lane> DispatchPermit<'lane> {
    /// Consume the authorization at the transport boundary, including the last deadline check.
    pub(crate) fn into_request(self) -> Option<(&'lane rpc::Client, primitives::Bytes)> {
        (std::time::Instant::now() < self.deadline).then_some((&self.lane.config().rpc, self.bytes))
    }

    /// Begin the single authorized RPC call while this request can still be dispatched.
    pub async fn send(self) -> eyre::Result<()> {
        let (pool, _) = self.lane.parts();
        let (id, call_number, hash) = (self.id, self.call_number, self.hash);
        match rpc::broadcast(self).await {
            Err(rpc::Error::DispatchExpired) => return Ok(()),
            Ok(h) if h == hash => {
                // A late reply still identifies its own call even after a retry, receipt or dispute.
                sqlx::query(
                    "WITH acknowledged AS (
                        UPDATE intents SET revision=revision+1, reason=CASE
                            WHEN calls=$2 AND stage='tracking' AND reason='dispatch_outcome_unknown'
                            THEN 'rpc_acknowledged' ELSE reason END
                        WHERE id=$1 RETURNING id)
                     INSERT INTO observations(request_id,evidence) SELECT id,$3 FROM acknowledged",
                )
                .bind(id)
                .bind(call_number)
                .bind(json!({"submission":"rpc_acknowledged","broadcast_call":call_number,"transaction_hash":h}))
                .execute(pool).await?;
            }
            Ok(h) => {
                super::dispute(
                    pool,
                    id,
                    json!({"unexpected_ack":h}),
                    "wrong_broadcast_hash",
                )
                .await?;
            }
            Err(_) => tracing::warn!(%id,event="rpc.broadcast_unacknowledged"),
        }
        Ok(())
    }
}
