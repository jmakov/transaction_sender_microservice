//! Estimate new intents and reconcile eligible attempts before claiming a dispatch.
use super::{checkpoint, receipts};
use crate::{config, model, rpc, store};
use alloy::primitives;
use futures_util::{StreamExt, stream};
use sqlx::Row;

/// Run one bounded pass. Transport failures preserve ownership, budget and stored bytes.
pub(super) async fn send_once(restored: &config::RestoredLane) -> eyre::Result<()> {
    let (pool, l) = restored.parts();
    store::expire(pool, l).await?;
    let rows=sqlx::query("SELECT id,stage,body,hash,calls,coalesce(retry_from_head,last_send_head)::text AS retry_from,retry_tip
        FROM intents JOIN sender_lanes USING (chain,sender) WHERE chain=$1 AND sender=$2 AND stage IN ('accepted','signed','tracking')
        AND (nonce < (checkpoint->>'nonce')::numeric) IS NOT TRUE
        AND calls<call_limit AND cutoff_ms>floor(extract(epoch from clock_timestamp())*1000)::bigint ORDER BY cutoff_ms,id")
        .bind(l.chain.to_string()).bind(l.address.to_string()).fetch_all(pool).await?;
    let Some(first) = rows.first() else {
        return Ok(());
    };
    let previous_tip: Option<&str> = first.try_get("retry_tip")?;
    eyre::ensure!(l.rpc.chain().await? == l.chain, "configured chain mismatch");
    let latest = l.rpc.latest().await?;
    let Some(funds) = checkpoint::funds(pool, l, &latest, previous_tip).await? else {
        return Ok(());
    };
    // Queue ready preflights through the two local commits so a burst can progress in one
    // worker pass. The database enforces the same gate across recovery and competing passes.
    let pass = SendPass {
        restored,
        latest,
        funds,
        allocation: tokio::sync::Mutex::new(()),
    };
    let results = stream::iter(rows)
        .map(|row| pass.process(row))
        .buffer_unordered(16)
        .collect::<Vec<_>>()
        .await;
    for result in results {
        result?
    }
    Ok(())
}

/// A reconciled account snapshot. Only the successful checkpoint path creates one.
pub(crate) struct SendPass<'lane> {
    restored: &'lane config::RestoredLane,
    latest: rpc::Block,
    funds: store::Funds,
    allocation: tokio::sync::Mutex<()>,
}

/// A stored signature for which the fresh receipt check permits recovery.
pub(crate) struct ReconciledAttempt<'pass> {
    pass: &'pass SendPass<'pass>,
    id: uuid::Uuid,
    hash: primitives::B256,
}

impl<'pass> ReconciledAttempt<'pass> {
    /// Recover this row against the same head and fee policy that authorized the retry.
    pub(crate) fn into_parts(self) -> (&'pass SendPass<'pass>, uuid::Uuid, primitives::B256) {
        (self.pass, self.id, self.hash)
    }
}

impl SendPass<'_> {
    /// Database and account for all transitions in this pass.
    pub(crate) fn restored(&self) -> &config::RestoredLane {
        self.restored
    }

    /// The checkpoint and branch tip rechecked at reservation and dispatch.
    pub(crate) fn funds(&self) -> &store::Funds {
        &self.funds
    }

    /// Enforce both the account policy and the observed block capacity.
    pub(crate) fn gas_limit(&self) -> u64 {
        self.restored
            .config()
            .transaction_gas_limit
            .min(self.latest.gas_limit.to())
    }

    /// Base fee in wei per gas for this pass.
    pub(crate) fn base_fee(&self) -> u128 {
        self.latest.base_fee_per_gas.to()
    }

    /// Keep the first claim adjacent to its allocation, releasing the lock before HTTP.
    async fn process(&self, row: sqlx::postgres::PgRow) -> eyre::Result<()> {
        // Only an eligible retry needs its own lookup. Claim rechecks the head under lock.
        if let Some(sent_at) = row.try_get::<Option<String>, _>("retry_from")?
            && self
                .latest
                .height()
                .checked_sub(sent_at.parse()?)
                .is_none_or(|heads| heads < self.restored.config().retry_heads)
        {
            return Ok(());
        }
        let permit = match row.try_get::<&str, _>("stage")? {
            "accepted" => {
                let accepted = store::signing::AcceptedIntent::from_row(self, &row)?;
                let Some(ready) = accepted.preflight().await? else {
                    return Ok(());
                };
                let _turn = self.allocation.lock().await;
                let Some(attempt) = ready.commit().await? else {
                    return Ok(());
                };
                attempt.claim().await?
            }
            "signed" | "tracking" => {
                let Some(reconciled) = self.reconcile(&row).await? else {
                    return Ok(());
                };
                let Some(attempt) = store::recover(reconciled).await? else {
                    return Ok(());
                };
                attempt.claim().await?
            }
            _ => eyre::bail!("unexpected stored submission stage"),
        };
        if let Some(permit) = permit {
            permit.send().await?;
        }
        Ok(())
    }

    /// A possibly sent transaction needs fresh evidence before its exact bytes can be retried.
    async fn reconcile(
        &self,
        row: &sqlx::postgres::PgRow,
    ) -> eyre::Result<Option<ReconciledAttempt<'_>>> {
        let (pool, lane) = self.restored.parts();
        let id = row.try_get("id")?;
        let intent: model::Intent = serde_json::from_value(row.try_get("body")?)?;
        let hash = row.try_get::<String, _>("hash")?.parse()?;
        if row.try_get::<i32, _>("calls")? > 0
            && let Some(raw) = lane.rpc.receipt(hash).await?
        {
            let Some(observation) = receipts::validate(pool, id, &intent, hash, raw).await? else {
                return Ok(None);
            };
            // Without a durable exclusion, a cached receipt requires a fresh branch check.
            if !observation.excluded {
                let receipt = observation.receipt;
                let block = lane
                    .rpc
                    .ancestor(self.latest.clone(), receipt.block_number.to())
                    .await?;
                if block.is_none_or(|b| b.hash == receipt.block_hash) {
                    return Ok(None);
                }
            }
        }
        Ok(Some(ReconciledAttempt {
            pass: self,
            id,
            hash,
        }))
    }
}
