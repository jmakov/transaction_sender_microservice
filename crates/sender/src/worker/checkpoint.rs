//! Verify finalized ancestry, account ownership and balance before advancing either worker.
use crate::{config, rpc, store};
use alloy::primitives;
use serde_json::json;
use sqlx::Row;
use std::collections;

pub(super) async fn saved_checkpoint(
    pool: &sqlx::PgPool,
    l: &config::Lane,
) -> eyre::Result<Option<serde_json::Value>> {
    Ok(
        sqlx::query_scalar("SELECT checkpoint FROM sender_lanes WHERE chain=$1 AND sender=$2")
            .bind(l.chain.to_string())
            .bind(l.address.to_string())
            .fetch_one(pool)
            .await?,
    )
}

/// Pin finalized history before using it to publish final receipts or to reuse native funds.
async fn checkpoint(
    pool: &sqlx::PgPool,
    l: &config::Lane,
    f: &rpc::Block,
    nonce: Option<u64>,
    balance: Option<primitives::U256>,
) -> eyre::Result<Option<serde_json::Value>> {
    let chain = l.chain.to_string();
    let mut reported = f.evidence();
    reported["nonce"] = json!(nonce);
    reported["balance_wei"] = json!(balance.map(|wei| wei.to_string()));
    let (mut tx, row, previous) = loop {
        let previous = saved_checkpoint(pool, l).await?;
        let highest = store::highest_pin(pool, &chain).await?;
        let mut heights = collections::BTreeMap::new();
        for anchor in highest.iter().chain(&previous) {
            let height: u64 = serde_json::from_value(anchor["height"].clone())?;
            if height <= f.height() {
                heights.insert(height, None);
            }
        }
        let walk = l.rpc.fill_ancestors(f.clone(), &mut heights).await;
        // The lane and the chain often pin the same block. Summarize it once outside the lock.
        let mut fork = None;
        for (height, block) in heights {
            let Some(block) = block else { continue };
            let observed = if height == f.height() {
                &reported
            } else {
                &block.evidence()
            };
            if let Some(pin) = highest
                .iter()
                .chain(&previous)
                .find(|p| p["height"].as_u64() == Some(height) && store::conflicts(p, observed))
            {
                fork = Some((pin.clone(), observed.clone()));
                break;
            }
        }
        let mut tx = pool.begin().await?;
        if !store::lock_finality(&mut tx, &chain).await? {
            return Ok(None);
        }
        let pin = store::pinned_block(&mut tx, &chain, f.height()).await?;
        if let Some(previous) = pin.as_ref().filter(|p| store::conflicts(p, &reported)) {
            fork = Some((previous.clone(), reported.clone()));
        }
        if let Some((anchor, conflict)) = fork {
            store::dispute_finalized_history(&mut tx, &chain, None, &anchor, &conflict).await?;
            tx.commit().await?;
            return Ok(None);
        }
        let row = store::lock_lane(&mut tx, l).await?;
        if store::highest_pin(&mut *tx, &chain).await? != highest
            || row.try_get::<Option<serde_json::Value>, _>("checkpoint")? != previous
        {
            // A competing pin committed during the ancestry walk. Recheck this same report.
            tx.rollback().await?;
            continue;
        }
        walk?;
        if highest
            .as_ref()
            .and_then(|v| v["height"].as_u64())
            .is_some_and(|h| h > f.height())
            && pin.is_none()
        {
            return Ok(None);
        }
        break (tx, row, previous);
    };
    let mut conflict = None;
    if let Some(old) = &previous {
        let height: u64 = serde_json::from_value(old["height"].clone())?;
        if f.height() < height {
            return Ok(None);
        }
        let previous_nonce = serde_json::from_value::<u64>(old["nonce"].clone())?;
        if nonce.is_some_and(|n| n < previous_nonce)
            || (f.height() == height
                && (nonce.is_some_and(|n| n != previous_nonce)
                    || (balance.is_some()
                        && old
                            .get("balance_wei")
                            .is_some_and(|v| v != &reported["balance_wei"]))))
        {
            conflict = Some(old);
        }
    }
    if let Some(conflict) = conflict {
        store::dispute_finalized_history(
            &mut tx,
            &chain,
            Some(l.address.to_string()),
            conflict,
            &reported,
        )
        .await?;
        tx.commit().await?;
        return Ok(None);
    }
    if row.try_get::<bool, _>("frozen")? {
        return Ok(None);
    }
    let Some(nonce) = nonce else { return Ok(None) };
    let start = row.try_get::<Option<String>, _>("start_nonce")?;
    let verified = row.try_get::<Option<String>, _>("verified_owner_nonce")?;
    if let Some(lower) = verified.as_ref().or(start.as_ref()) {
        let lower = lower.parse::<u64>()?;
        if !owned_interval(&mut tx, l, lower, nonce).await? {
            freeze_unexplained(&mut tx, l, lower, nonce, &reported).await?;
            tx.commit().await?;
            return Ok(None);
        }
    }
    // Even when balance RPC fails, ancestry and nonce evidence can still prove a dispute.
    if balance.is_none() {
        return Ok(None);
    }
    if previous.as_ref() != Some(&reported) || (start.is_some() && verified.is_none()) {
        store::pin_block(&mut tx, l, &reported).await?;
        sqlx::query("UPDATE sender_lanes SET checkpoint=$3,verified_owner_nonce=$4::text::numeric WHERE chain=$1 AND sender=$2")
            .bind(l.chain.to_string())
            .bind(l.address.to_string())
            .bind(&reported)
            .bind(start.map(|_| nonce.to_string()))
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "UPDATE intents SET reason='finalized_nonce_consumed',revision=revision+1
            WHERE chain=$1 AND sender=$2 AND stage='tracking' AND nonce<$3::text::numeric
            AND reason IS DISTINCT FROM 'finalized_nonce_consumed'",
        )
        .bind(l.chain.to_string())
        .bind(l.address.to_string())
        .bind(nonce.to_string())
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(Some(reported))
}

/// The unique owned nonce index makes a count sufficient for a contiguous interval.
async fn owned_interval(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    lane: &config::Lane,
    lower: u64,
    upper: u64,
) -> eyre::Result<bool> {
    if lower == upper {
        return Ok(true);
    }
    let known: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM intents WHERE chain=$1 AND sender=$2 AND owned AND calls>0
         AND nonce >= $3::text::numeric AND nonce < $4::text::numeric",
    )
    .bind(lane.chain.to_string())
    .bind(lane.address.to_string())
    .bind(lower.to_string())
    .bind(upper.to_string())
    .fetch_one(&mut **tx)
    .await?;
    Ok(upper.checked_sub(lower) == Some(u64::try_from(known)?))
}

async fn freeze_unexplained(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    lane: &config::Lane,
    lower: u64,
    upper: u64,
    checkpoint: &serde_json::Value,
) -> eyre::Result<()> {
    sqlx::query("UPDATE sender_lanes SET frozen=true WHERE chain=$1 AND sender=$2")
        .bind(lane.chain.to_string())
        .bind(lane.address.to_string())
        .execute(&mut **tx)
        .await?;
    sqlx::query(
        "WITH affected AS (UPDATE intents SET revision=revision+1,
        reason=CASE WHEN stage='accepted' THEN 'unexplained_nonce' ELSE reason END
        WHERE chain=$1 AND sender=$2 AND (stage='accepted' OR owned) RETURNING id)
        INSERT INTO observations(request_id,evidence) SELECT id,$3 FROM affected",
    )
    .bind(lane.chain.to_string())
    .bind(lane.address.to_string())
    .bind(
        json!({"dispute":"unexplained_nonce","lower":lower,"upper":upper,"checkpoint":checkpoint}),
    )
    .execute(&mut **tx)
    .await?;
    tracing::error!(chain=lane.chain,sender=%lane.address,event="lane.unexplained_nonce");
    Ok(())
}

/// Only a pinned block whose account checks committed can authorize final receipts.
#[derive(Clone, Copy)]
pub(super) struct AuditedCheckpoint {
    height: u64,
    hash: primitives::B256,
}

impl AuditedCheckpoint {
    pub(super) fn height(self) -> u64 {
        self.height
    }

    pub(super) fn hash(self) -> primitives::B256 {
        self.hash
    }
}

pub(super) async fn audit_checkpoint(
    pool: &sqlx::PgPool,
    lane: &config::Lane,
    block: &rpc::Block,
) -> eyre::Result<Option<AuditedCheckpoint>> {
    let (nonce, balance) = tokio::join!(
        lane.rpc.pinned_nonce(lane.address, block.at()),
        lane.rpc.balance(lane.address, block)
    );
    let balance_value = match &balance {
        Ok(value) => Some(*value),
        Err(_) => None,
    };
    let nonce_value = match &nonce {
        Ok(value) => Some(*value),
        Err(_) => None,
    };
    let verified = checkpoint(pool, lane, block, nonce_value, balance_value).await?;
    nonce?;
    balance?;
    Ok(verified.map(|_| AuditedCheckpoint {
        height: block.height(),
        hash: block.hash,
    }))
}

/// Audit checkpoints used by outstanding owners and published finals independently of receipts.
pub(super) async fn audit_finalized_once(restored: &config::RestoredLane) -> eyre::Result<()> {
    let (pool, l) = restored.parts();
    let audit_required: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT FROM sender_lanes l JOIN intents i USING(chain,sender)
        WHERE chain=$1 AND sender=$2 AND l.checkpoint IS NOT NULL
          AND (i.stage='final' OR (i.stage='included' AND i.reason IN ('rechecking_block_fee','rechecking_block_gas'))
              OR (i.owned AND NOT l.frozen)))",
    )
    .bind(l.chain.to_string())
    .bind(l.address.to_string())
    .fetch_one(pool)
    .await?;
    if audit_required {
        eyre::ensure!(l.rpc.chain().await? == l.chain, "configured chain mismatch");
        let f = l.rpc.block("finalized").await?;
        audit_checkpoint(pool, l, &f).await?;
    }
    Ok(())
}

/// A provider giving incompatible contents for one finalized hash taints all its accounts.
pub(super) async fn consistent_anchor(
    pool: &sqlx::PgPool,
    lane: &config::Lane,
    ancestor: &rpc::Block,
    finalized: &rpc::Block,
) -> eyre::Result<bool> {
    if ancestor == finalized {
        return Ok(true);
    }
    eyre::ensure!(
        ancestor.hash == finalized.hash,
        "latest and finalized branches disagree"
    );
    dispute_contents(pool, lane, &ancestor.evidence(), &finalized.evidence()).await?;
    Ok(false)
}

/// Quarantine contradictory contents even if the current finalized tag is unavailable.
pub(super) async fn dispute_contents(
    pool: &sqlx::PgPool,
    lane: &config::Lane,
    previous: &serde_json::Value,
    reported: &serde_json::Value,
) -> eyre::Result<()> {
    let chain = lane.chain.to_string();
    let mut tx = pool.begin().await?;
    if store::lock_finality(&mut tx, &chain).await? {
        store::dispute_finalized_history(&mut tx, &chain, None, previous, reported).await?;
    }
    tx.commit().await?;
    Ok(())
}

/// Reconcile the dedicated EOA with a hash-pinned finalized balance and nonce checkpoint.
pub(super) async fn funds(
    pool: &sqlx::PgPool,
    l: &config::Lane,
    latest: &rpc::Block,
    previous_tip: Option<&str>,
) -> eyre::Result<Option<store::Funds>> {
    let f = l.rpc.block("finalized").await?;
    let Some(proof) = l.rpc.send_path(l.chain, latest, &f).await? else {
        return Ok(None);
    };
    if !consistent_anchor(pool, l, &proof.ancestor, &f).await? {
        return Ok(None);
    }
    let (nonce, balance, pending, mined) = tokio::try_join!(
        l.rpc.pinned_nonce(l.address, f.at()),
        l.rpc.balance(l.address, &f),
        l.rpc.pinned_nonce(l.address, json!("pending")),
        l.rpc.pinned_nonce(l.address, latest.at())
    )?;
    let Some(checkpoint) = checkpoint(pool, l, &f, Some(nonce), Some(balance)).await? else {
        return Ok(None);
    };
    let mut tx = pool.begin().await?;
    let row = store::lock_lane(&mut tx, l).await?;
    if row.try_get::<bool, _>("frozen")?
        || pending < mined
        || mined < nonce
        || row
            .try_get::<Option<serde_json::Value>, _>("checkpoint")?
            .as_ref()
            != Some(&checkpoint)
    {
        return Ok(None);
    }
    // The checkpoint already proved ownership below the finalized nonce.
    if !owned_interval(&mut tx, l, nonce, pending).await? {
        freeze_unexplained(&mut tx, l, nonce, pending, &checkpoint).await?;
        tx.commit().await?;
        return Ok(None);
    }
    let mut retry_head = store::RetryHead {
        height: latest.height(),
        hash: latest.hash,
    };
    let stored_tip = row.try_get::<Option<String>, _>("retry_tip")?;
    if stored_tip != Some(latest.hash.to_string()) {
        // A competing pass can finish its RPC reads after a newer view has committed.
        if stored_tip.as_deref() != previous_tip {
            return Ok(None);
        }
        retry_head = save_retry_path(&mut tx, l, retry_head, &proof.path).await?;
    }
    if row.try_get::<Option<String>, _>("start_nonce")?.is_none() {
        sqlx::query("UPDATE sender_lanes SET start_nonce=$3::text::numeric,verified_owner_nonce=$3::text::numeric WHERE chain=$1 AND sender=$2")
            .bind(l.chain.to_string()).bind(l.address.to_string()).bind(nonce.to_string()).execute(&mut *tx).await?;
    }
    let surcharges_covered = store::cover_surcharges(&mut tx, l, balance).await?;
    tx.commit().await?;
    Ok(Some(store::Funds {
        finalized_nonce: nonce,
        balance,
        surcharges_covered,
        checkpoint,
        retry_head,
    }))
}

/// Under the lane lock, rebase affected retries only when hashes prove a fork.
async fn save_retry_path(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    lane: &config::Lane,
    latest: store::RetryHead,
    path: &rpc::SendPath,
) -> eyre::Result<store::RetryHead> {
    let chain = lane.chain.to_string();
    let sender = lane.address.to_string();
    let older: Option<sqlx::types::Json<rpc::SendPath>> =
        sqlx::query_scalar("SELECT retry_path FROM sender_lanes WHERE chain=$1 AND sender=$2")
            .bind(&chain)
            .bind(&sender)
            .fetch_one(&mut **tx)
            .await?;
    if let Some(older) = older {
        if older.get(&latest.height) == Some(&latest.hash) {
            // A lagging RPC can still accept new work. Catch-up must not spend its retries.
            let (&height, &hash) = older
                .last_key_value()
                .expect("path contains the observed head");
            return Ok(store::RetryHead { height, hash });
        }
        if let Some((&fork_height, _)) = path
            .iter()
            .find(|(h, hash)| older.get(h).is_some_and(|old| old != *hash))
        {
            sqlx::query("UPDATE intents SET retry_from_head=$4::text::numeric
                WHERE chain=$1 AND sender=$2 AND stage IN ('tracking','included') AND calls<call_limit
                AND cutoff_ms>floor(extract(epoch from clock_timestamp())*1000)::bigint
                AND coalesce(retry_from_head,last_send_head)>=$3::text::numeric")
                .bind(&chain).bind(&sender).bind(fork_height.to_string()).bind(latest.height.to_string())
                .execute(&mut **tx).await?;
        }
    }
    sqlx::query("UPDATE sender_lanes SET retry_tip=$3,retry_path=$4 WHERE chain=$1 AND sender=$2")
        .bind(chain)
        .bind(sender)
        .bind(latest.hash.to_string())
        .bind(sqlx::types::Json(path))
        .execute(&mut **tx)
        .await?;
    Ok(latest)
}
