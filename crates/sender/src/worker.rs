//! Each lane admits later nonces while the independent observation loop follows older attempts.
use crate::{config, model, rpc, store};
use alloy::primitives;
use futures_util::{StreamExt, TryStreamExt, stream};
use serde::Deserialize;
use serde_json::json;
use sqlx::Row;
use std::{collections, time};

pub use crate::store::DispatchPermit;

async fn saved_checkpoint(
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
        // Check the older block outside the chain lock. The current head was summarized once.
        let mut fork = None;
        for anchor in highest.iter().chain(&previous) {
            let height = serde_json::from_value::<u64>(anchor["height"].clone())?;
            let Some(Some(block)) = heights.get(&height) else {
                continue;
            };
            if json!(block.hash) != anchor["hash"] {
                fork = Some((anchor.clone(), reported.clone()));
            } else if let Some(saved) = anchor.get("block") {
                let observed = if height == f.height() {
                    &reported
                } else {
                    &block.evidence()
                };
                if saved != &observed["block"] {
                    fork = Some((anchor.clone(), observed.clone()));
                }
            }
        }
        let mut tx = pool.begin().await?;
        if !store::lock_finality(&mut tx, &chain).await? {
            return Ok(None);
        }
        let pin = store::pinned_hash(&mut tx, &chain, f.height()).await?;
        if let Some(hash) = pin.as_ref().filter(|hash| **hash != f.hash.to_string()) {
            fork = Some((json!({"height":f.height(),"hash":hash}), reported.clone()));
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

async fn finalized_balance(
    lane: &config::Lane,
    block: &rpc::Block,
) -> eyre::Result<primitives::U256> {
    Ok(lane
        .rpc
        .call("eth_getBalance", json!([lane.address, block.at()]))
        .await?)
}

async fn audit_checkpoint(
    pool: &sqlx::PgPool,
    lane: &config::Lane,
    block: &rpc::Block,
) -> eyre::Result<bool> {
    let (nonce, balance) = tokio::join!(
        lane.rpc.pinned_nonce(lane.address, block.at()),
        finalized_balance(lane, block)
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
    Ok(verified.is_some())
}

/// A provider giving incompatible contents for one finalized hash taints all its accounts.
async fn consistent_anchor(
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
    let chain = lane.chain.to_string();
    let mut tx = pool.begin().await?;
    if store::lock_finality(&mut tx, &chain).await? {
        store::dispute_finalized_history(
            &mut tx,
            &chain,
            None,
            &ancestor.evidence(),
            &finalized.evidence(),
        )
        .await?;
    }
    tx.commit().await?;
    Ok(false)
}

/// Reconcile the dedicated EOA with a hash-pinned finalized balance and nonce checkpoint.
async fn funds(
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
        finalized_balance(l, &f),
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

/// Run one bounded pass. Transport failures preserve ownership, budget and stored bytes.
pub async fn send_once(pool: &sqlx::PgPool, l: &config::Lane) -> eyre::Result<()> {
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
    let latest = l.rpc.block("latest").await?;
    let Some(funds) = funds(pool, l, &latest, previous_tip).await? else {
        return Ok(());
    };
    // Queue ready preflights through the two local commits so a burst can progress in one
    // worker pass. The database enforces the same gate across recovery and competing passes.
    let allocation = tokio::sync::Mutex::new(());
    let results = stream::iter(rows)
        .map(|row| process_intent(pool, l, &latest, &funds, &allocation, row))
        .buffer_unordered(16)
        .collect::<Vec<_>>()
        .await;
    for result in results {
        result?
    }
    Ok(())
}

/// Estimate and sign a new intent, or reconcile the hash before retrying an existing attempt.
async fn process_intent(
    pool: &sqlx::PgPool,
    lane: &config::Lane,
    latest: &rpc::Block,
    funds: &store::Funds,
    allocation: &tokio::sync::Mutex<()>,
    row: sqlx::postgres::PgRow,
) -> eyre::Result<()> {
    // The observer covers every pending hash. Only an eligible retry needs its own fresh lookup.
    // The dispatch claim rechecks the head under lock if another worker advanced it meanwhile.
    if let Some(sent_at) = row.try_get::<Option<String>, _>("retry_from")?
        && latest
            .height()
            .checked_sub(sent_at.parse()?)
            .is_none_or(|heads| heads < lane.retry_heads)
    {
        return Ok(());
    }
    let id: uuid::Uuid = row.try_get("id")?;
    let intent: model::Intent = serde_json::from_value(row.try_get("body")?)?;
    let claim = async |attempt: Option<store::CommittedAttempt>| match attempt {
        Some(attempt) => attempt.claim(pool, lane, &funds.retry_head).await,
        None => Ok(None),
    };
    let gas_limit = lane.transaction_gas_limit.min(latest.gas_limit.to());
    let permit = if row.try_get::<String, _>("stage")? == "accepted" {
        let params =
            json!([{"from":intent.sender,"to":intent.to,"value":intent.value,"data":intent.data}]);
        let gas = match lane
            .rpc
            .call::<primitives::U64>("eth_estimateGas", params)
            .await
        {
            Ok(gas) => gas.to(),
            Err(rpc::Error::Refused(3)) => {
                return refuse_preflight(pool, id, "preflight_revert").await;
            }
            Err(error) => return Err(error.into()),
        };
        if model::Quote::padded_gas(gas) > u128::from(gas_limit) {
            return refuse_preflight(pool, id, "gas_limit_exceeded").await;
        }
        let tip = lane
            .rpc
            .call::<primitives::U128>("eth_maxPriorityFeePerGas", json!([]))
            .await?;
        let quote = model::Quote::new(gas, latest.base_fee_per_gas.to(), tip.to())?;
        let _turn = allocation.lock().await;
        claim(store::sign(pool, lane, id, &intent, &quote, funds).await?).await?
    } else {
        let hash = row.try_get::<String, _>("hash")?.parse()?;
        if row.try_get::<i32, _>("calls")? > 0
            && let Some(raw) = lane.rpc.receipt(hash).await?
        {
            let Some(observation) = validate(pool, id, &intent, hash, raw).await? else {
                return Ok(());
            };
            // Without a durable exclusion, a cached receipt requires a fresh branch check.
            if !observation.excluded {
                let receipt = observation.receipt;
                let block = lane
                    .rpc
                    .ancestor(latest.clone(), receipt.block_number.to())
                    .await?;
                if block.is_none_or(|b| b.hash == receipt.block_hash) {
                    return Ok(());
                }
            }
        }
        claim(store::recover(pool, lane, id, gas_limit, latest.base_fee_per_gas.to()).await?)
            .await?
    };
    if let Some(permit) = permit {
        permit.send(pool).await?;
    }
    Ok(())
}
async fn refuse_preflight(pool: &sqlx::PgPool, id: uuid::Uuid, reason: &str) -> eyre::Result<()> {
    sqlx::query(
        "UPDATE intents SET stage='refused', reason=$2, revision=revision+1
        WHERE id=$1 AND stage='accepted'",
    )
    .bind(id)
    .bind(reason)
    .execute(pool)
    .await?;
    Ok(())
}

/// A partial receipt can contradict a previous success even when a required field is missing.
async fn validate(
    pool: &sqlx::PgPool,
    id: uuid::Uuid,
    i: &model::Intent,
    hash: primitives::B256,
    raw: serde_json::Value,
) -> eyre::Result<Option<store::Observation>> {
    let Ok(r) = rpc::Receipt::deserialize(&raw) else {
        store::dispute(
            pool,
            id,
            json!({"dispute":"malformed_receipt","transaction_hash":hash,"source":raw}),
            "malformed_receipt",
        )
        .await?;
        return Ok(None);
    };
    if !r.matches_intent(i, hash) {
        store::dispute(
            pool,
            id,
            json!({"invalid_receipt":r,"source":r.source()?}),
            "receipt_mismatch",
        )
        .await?;
        return Ok(None);
    }
    store::observe(pool, id, r).await
}
/// Audit checkpoints used by outstanding owners and published finals independently of receipts.
async fn audit_finalized_once(pool: &sqlx::PgPool, l: &config::Lane) -> eyre::Result<()> {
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

const RECEIPT_PAGE_SIZE: u16 = 64;
const CONCURRENT_RECEIPTS: usize = 16;

/// Publish provisional receipts before querying finality. A null result alone never retracts inclusion.
async fn observe_receipts_once(pool: &sqlx::PgPool, l: &config::Lane) -> eyre::Result<()> {
    let cursor = (
        pool.clone(),
        l.chain.to_string(),
        l.address.to_string(),
        None::<uuid::Uuid>,
    );
    let pages = stream::try_unfold(cursor, |(pool, chain, address, after)| async move {
        let rows = sqlx::query("SELECT id,body,hash,ARRAY(
         SELECT o.evidence->'receipt' FROM observations o WHERE o.request_id=i.id AND o.evidence ? 'receipt'
         AND NOT EXISTS (SELECT FROM observations x WHERE x.request_id=i.id
                         AND x.evidence->>'excluded_block_hash'=o.evidence->'receipt'->>'blockHash')
         UNION SELECT i.receipt WHERE i.receipt IS NOT NULL) AS candidates
         FROM intents i WHERE chain=$1 AND sender=$2 AND calls>0 AND stage IN ('tracking','included')
         AND id >= coalesce($3::uuid,'00000000-0000-0000-0000-000000000000'::uuid)
         AND id IS DISTINCT FROM $3 ORDER BY id LIMIT $4")
            .bind(&chain).bind(&address).bind(after).bind(i64::from(RECEIPT_PAGE_SIZE)).fetch_all(&pool).await?;
        let Some(last) = rows.last() else {
            return Ok::<_, sqlx::Error>(None);
        };
        let next = last.try_get("id")?;
        Ok(Some((
            stream::iter(rows.into_iter().map(Ok::<_, sqlx::Error>)),
            (pool, chain, address, Some(next)),
        )))
    });
    let rows = pages.try_flatten().peekable();
    tokio::pin!(rows);
    if rows.as_mut().peek().await.is_none() {
        return Ok(());
    }
    eyre::ensure!(l.rpc.chain().await? == l.chain, "configured chain mismatch");
    let (ready, receiver) = tokio::sync::mpsc::channel(CONCURRENT_RECEIPTS);
    // Keep polling each database transaction even if assessment needs its request lock.
    // Backpressure applies only after the provisional evidence has committed.
    let publish = async move {
        rows.map_err(eyre::Report::from)
            .try_for_each_concurrent(CONCURRENT_RECEIPTS, |row| {
                let ready = &ready;
                async move {
                    let observation = observe_hash(pool, l, row).await;
                    ready
                        .send(observation)
                        .await
                        .map_err(|_| eyre::eyre!("receipt assessor closed"))
                }
            })
            .await
    };
    let (published, assessed) = tokio::join!(publish, assess_observations(pool, l, receiver));
    published.and(assessed)
}

struct ObservedReceipts {
    id: uuid::Uuid,
    candidates: Vec<rpc::Receipt>,
    lookup_error: Option<eyre::Report>,
}

async fn assess_observations(
    pool: &sqlx::PgPool,
    l: &config::Lane,
    mut receiver: tokio::sync::mpsc::Receiver<eyre::Result<ObservedReceipts>>,
) -> eyre::Result<()> {
    let mut observations = Vec::with_capacity(CONCURRENT_RECEIPTS);
    let mut error = None;
    let mut branch = None;
    let mut inspected = 0;
    while receiver
        .recv_many(&mut observations, CONCURRENT_RECEIPTS)
        .await
        > 0
    {
        // Refresh the pinned heads periodically even if the lane stays continuously busy.
        if inspected >= usize::from(RECEIPT_PAGE_SIZE) {
            branch = None;
            inspected = 0;
        }
        inspected += observations.len();
        let mut receipts = Vec::new();
        for entry in observations.drain(..) {
            match entry {
                Ok(request) => {
                    if let Some(e) = request.lookup_error {
                        error = Some(e);
                    }
                    if !request.candidates.is_empty() {
                        receipts.push((request.id, request.candidates));
                    }
                }
                Err(e) => error = Some(e),
            }
        }
        if receipts.is_empty() {
            continue;
        }
        if branch.is_none() {
            let latest = match l.rpc.block("latest").await {
                Ok(block) => block,
                Err(e) => {
                    error = Some(e);
                    continue;
                }
            };
            let finalized = match l.rpc.block("finalized").await {
                Ok(block) => Some(block),
                Err(e) => {
                    error = Some(e);
                    None
                }
            };
            branch = Some(ReceiptBranch {
                latest,
                finalized,
                verified_finalized: false,
                blocks: Default::default(),
            });
        }
        if let Some(pinned) = &mut branch
            && let Err(e) = assess_ready(pool, l, receipts, pinned).await
        {
            error = Some(e);
        }
    }
    error.map_or(Ok(()), Err)
}

async fn observe_hash(
    pool: &sqlx::PgPool,
    l: &config::Lane,
    row: sqlx::postgres::PgRow,
) -> eyre::Result<ObservedReceipts> {
    let id = row.try_get("id")?;
    let intent = serde_json::from_value(row.try_get("body")?)?;
    let hash = row.try_get::<String, _>("hash")?.parse()?;
    let mut candidates: Vec<serde_json::Value> = row.try_get("candidates")?;
    let error = match l.rpc.receipt(hash).await {
        Ok(Some(raw)) => {
            let Some(observation) = validate(pool, id, &intent, hash, raw).await? else {
                return Ok(ObservedReceipts {
                    id,
                    candidates: Vec::new(),
                    lookup_error: None,
                });
            };
            if !observation.excluded {
                candidates.push(serde_json::to_value(observation.receipt)?);
            }
            None
        }
        Ok(None) => None,
        Err(rpc::Error::InvalidResponse) => return Err(rpc::Error::InvalidResponse.into()),
        Err(error) => Some(error.into()),
    };
    Ok(ObservedReceipts {
        id,
        candidates: store::candidates(pool, id, candidates).await?,
        lookup_error: error,
    })
}

struct ReceiptBranch {
    latest: rpc::Block,
    finalized: Option<rpc::Block>,
    verified_finalized: bool,
    blocks: collections::BTreeMap<u64, rpc::Block>,
}

async fn assess_ready(
    pool: &sqlx::PgPool,
    l: &config::Lane,
    receipts: Vec<(uuid::Uuid, Vec<rpc::Receipt>)>,
    branch: &mut ReceiptBranch,
) -> eyre::Result<()> {
    let latest_hash = branch.latest.hash;
    let finalized = &branch.finalized;
    let mut error = None;
    #[derive(serde::Deserialize)]
    struct SavedBlock {
        height: u64,
        hash: primitives::B256,
    }
    let saved: Option<SavedBlock> = saved_checkpoint(pool, l)
        .await?
        .map(serde_json::from_value)
        .transpose()?;
    let mut blocks: collections::BTreeMap<_, _> = receipts
        .iter()
        .flat_map(|(_, candidates)| {
            candidates
                .iter()
                .map(|r| (r.block_number.to::<u64>(), None))
        })
        .collect();
    if let Some(f) = finalized {
        blocks.insert(f.height(), None);
    }
    if let Some(saved) = &saved {
        blocks.insert(saved.height, None);
        if let Some(child) = saved.height.checked_add(1) {
            blocks.insert(child, None);
        }
    }
    blocks.retain(|height, _| {
        *height <= branch.latest.height() && !branch.blocks.contains_key(height)
    });
    let walk = if let Some(highest) = blocks.keys().next_back() {
        let head = branch
            .blocks
            .range(*highest..)
            .next()
            .map(|(_, block)| block)
            .unwrap_or(&branch.latest);
        l.rpc.fill_ancestors(head.clone(), &mut blocks).await
    } else {
        Ok(())
    };
    branch.blocks.extend(
        blocks
            .into_iter()
            .filter_map(|(height, block)| block.map(|b| (height, b))),
    );
    let blocks = &branch.blocks;
    let mut verified = None;
    if let Some(f) = finalized
        && let Some(parent) = blocks.get(&f.height())
    {
        if !consistent_anchor(pool, l, parent, f).await? {
            return Ok(());
        }
        if !branch.verified_finalized {
            match audit_checkpoint(pool, l, f).await {
                Ok(verified) => branch.verified_finalized = verified,
                Err(e) => error = Some(e),
            }
        }
        if branch.verified_finalized {
            verified = Some(f);
        }
    }
    // The child's parent hash also proves the link when the checkpoint body is unavailable.
    let checkpoint_hash = verified.map(|f| f.hash).or_else(|| {
        let saved = saved.as_ref()?;
        let hash = blocks.get(&saved.height).map(|b| b.hash).or_else(|| {
            blocks
                .get(&saved.height.checked_add(1)?)
                .map(|b| b.parent_hash)
        });
        (hash == Some(saved.hash)).then_some(saved.hash)
    });
    let Some(checkpoint) = checkpoint_hash else {
        tracing::warn!(chain=l.chain,sender=%l.address,head=%latest_hash,event="receipt.unverified_branch");
        walk?;
        return error.map_or(Ok(()), Err);
    };
    let proof_at = |height| match verified.filter(|f| f.height() >= height) {
        Some(f) => store::BranchEvidence::Finalized(f.hash),
        None => store::BranchEvidence::Latest {
            checkpoint,
            head: latest_hash,
        },
    };
    'requests: for (id, candidates) in receipts {
        // Withdraw orphans first. At most one candidate may be on this branch.
        let mut inclusion: Option<(&rpc::Receipt, &rpc::Block)> = None;
        for receipt in &candidates {
            let Some(block) = blocks.get(&receipt.block_number.to::<u64>()) else {
                continue;
            };
            if block.hash != receipt.block_hash {
                store::assess(pool, l, id, receipt, block, proof_at(block.height())).await?;
            } else if let Some((other, _)) = inclusion {
                store::dispute(pool, id,
                        json!({"canonical_blocks":[other.block_hash, receipt.block_hash],"anchor":latest_hash}),
                        "block_membership_conflict").await?;
                continue 'requests;
            } else {
                inclusion = Some((receipt, block));
            }
        }
        let Some((r, block)) = inclusion else {
            continue;
        };
        if usize::try_from(r.transaction_index.to::<u64>())
            .ok()
            .and_then(|i| block.transactions.get(i))
            != Some(&r.transaction_hash)
        {
            store::dispute(
                pool,
                id,
                json!({"block":block.hash,"receipt":r}),
                "block_membership_conflict",
            )
            .await?;
            continue;
        }
        store::assess(pool, l, id, r, block, proof_at(block.height())).await?;
    }
    walk?;
    error.map_or(Ok(()), Err)
}
/// Run both observation passes once, including the audit of previously published finals.
pub async fn observe_once(pool: &sqlx::PgPool, l: &config::Lane) -> eyre::Result<()> {
    let receipts = observe_receipts_once(pool, l).await;
    let audit = audit_finalized_once(pool, l).await;
    receipts.and(audit)
}

async fn poll<F: Future<Output = eyre::Result<()>>>(
    lane: &config::Lane,
    worker: &'static str,
    mut pass: impl FnMut() -> F,
) {
    let interval = time::Duration::from_millis(250);
    let mut delay = interval;
    loop {
        if pass().await.is_err() {
            tracing::warn!(chain=lane.chain,sender=%lane.address,worker,event="lane.pass_incomplete");
            delay = (delay * 2).min(time::Duration::from_secs(5));
        } else {
            delay = interval;
        }
        tokio::time::sleep(delay).await;
    }
}

/// Each pass has its own cadence and RPC error backoff.
pub async fn run(pool: sqlx::PgPool, lane: config::Lane) {
    tokio::join!(
        poll(&lane, "send", || send_once(&pool, &lane)),
        poll(&lane, "receipts", || observe_receipts_once(&pool, &lane)),
        poll(&lane, "finalized_history", || audit_finalized_once(
            &pool, &lane
        )),
    );
}
