//! Each lane admits later nonces while the independent observation loop follows older attempts.
use crate::{config, model, rpc, store};
use alloy::primitives;
use futures_util::{StreamExt, stream};
use serde_json::json;
use sqlx::Row;
use std::time;

pub use crate::store::DispatchPermit;

/// Pin finalized history before using it to publish final receipts or to reuse native funds.
async fn checkpoint(
    pool: &sqlx::PgPool,
    l: &config::Lane,
    f: &rpc::Block,
    nonce: u64,
) -> eyre::Result<Option<serde_json::Value>> {
    let previous: Option<serde_json::Value> =
        sqlx::query_scalar("SELECT checkpoint FROM sender_lanes WHERE chain=$1 AND sender=$2")
            .bind(l.chain.to_string())
            .bind(l.address.to_string())
            .fetch_one(pool)
            .await?;
    let mut contradiction = false;
    if let Some(old) = &previous {
        let height: u64 = serde_json::from_value(old["height"].clone())?;
        let Some(ancestor) = l.rpc.ancestor(f.clone(), height).await? else {
            return Ok(None);
        };
        contradiction = json!(ancestor.hash) != old["hash"]
            || nonce < serde_json::from_value::<u64>(old["nonce"].clone())?;
    }
    let mut tx = pool.begin().await?;
    let row = store::lock_lane(&mut tx, l).await?;
    if row.try_get::<Option<serde_json::Value>, _>("checkpoint")? != previous {
        return Ok(None);
    }
    if contradiction {
        sqlx::query(
            "INSERT INTO observations(request_id,evidence) SELECT id,jsonb_build_object(
            'dispute','finalized_history_conflict','previous',$3::jsonb,'reported_hash',$4::text)
            FROM intents WHERE chain=$1 AND sender=$2 AND stage='final'",
        )
        .bind(l.chain.to_string())
        .bind(l.address.to_string())
        .bind(&previous)
        .bind(f.hash.to_string())
        .execute(&mut *tx)
        .await?;
        sqlx::query("UPDATE sender_lanes SET frozen=true WHERE chain=$1 AND sender=$2")
            .bind(l.chain.to_string())
            .bind(l.address.to_string())
            .execute(&mut *tx)
            .await?;
        sqlx::query("UPDATE intents SET stage='disputed',reason='finalized_history_conflict',canonicality='unknown',
            finality='unconfirmed',revision=revision+1 WHERE chain=$1 AND sender=$2 AND stage='final'")
            .bind(l.chain.to_string()).bind(l.address.to_string()).execute(&mut *tx).await?;
        tx.commit().await?;
        tracing::error!(chain=l.chain,sender=%l.address,event="lane.finalized_history_conflict");
        return Ok(None);
    }
    if row.try_get::<bool, _>("frozen")? {
        return Ok(None);
    }
    let checkpoint = json!({"height":f.height(),"hash":f.hash,"nonce":nonce});
    if previous.as_ref() != Some(&checkpoint) {
        sqlx::query("UPDATE sender_lanes SET checkpoint=$3 WHERE chain=$1 AND sender=$2")
            .bind(l.chain.to_string())
            .bind(l.address.to_string())
            .bind(&checkpoint)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(Some(checkpoint))
}

/// Reconcile the dedicated EOA with a hash-pinned finalized balance and nonce checkpoint.
async fn funds(
    pool: &sqlx::PgPool,
    l: &config::Lane,
    latest: &rpc::Block,
) -> eyre::Result<Option<store::Funds>> {
    let f = l.rpc.block("finalized").await?;
    let Some(at_f) = l.rpc.ancestor(latest.clone(), f.height()).await? else {
        return Ok(None);
    };
    if at_f.hash != f.hash {
        return Ok(None);
    }
    let (nonce, pending, mined, balance) = tokio::try_join!(
        l.rpc.pinned_nonce(l.address, f.at()),
        l.rpc.pinned_nonce(l.address, json!("pending")),
        l.rpc.pinned_nonce(l.address, latest.at()),
        async {
            Ok::<_, eyre::Report>(
                l.rpc
                    .call::<primitives::U256>("eth_getBalance", json!([l.address, f.at()]))
                    .await?,
            )
        }
    )?;
    let Some(checkpoint) = checkpoint(pool, l, &f, nonce).await? else {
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
    let start = row
        .try_get::<Option<String>, _>("start_nonce")?
        .map(|s| s.parse::<u64>())
        .transpose()?
        .unwrap_or(nonce);
    let known: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM intents WHERE chain=$1 AND sender=$2 AND owned AND calls>0
        AND nonce >= $3::text::numeric AND nonce < $4::text::numeric",
    )
    .bind(l.chain.to_string())
    .bind(l.address.to_string())
    .bind(start.to_string())
    .bind(pending.to_string())
    .fetch_one(&mut *tx)
    .await?;
    if pending.checked_sub(start) != Some(u64::try_from(known)?) {
        sqlx::query("UPDATE sender_lanes SET frozen=true WHERE chain=$1 AND sender=$2")
            .bind(l.chain.to_string())
            .bind(l.address.to_string())
            .execute(&mut *tx)
            .await?;
        sqlx::query("UPDATE intents SET reason='unexplained_nonce',revision=revision+1 WHERE chain=$1 AND sender=$2
            AND stage='accepted' AND reason IS DISTINCT FROM 'unexplained_nonce'").bind(l.chain.to_string()).bind(l.address.to_string()).execute(&mut *tx).await?;
        tx.commit().await?;
        tracing::error!(chain=l.chain,sender=%l.address,event="lane.unexplained_nonce");
        return Ok(None);
    }
    sqlx::query("UPDATE sender_lanes SET start_nonce=$3::text::numeric WHERE chain=$1 AND sender=$2 AND start_nonce IS NULL")
        .bind(l.chain.to_string()).bind(l.address.to_string()).bind(start.to_string()).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(Some(store::Funds {
        finalized_nonce: nonce,
        balance,
        checkpoint,
    }))
}

/// Run one bounded pass. Transport failures preserve ownership, budget and stored bytes.
pub async fn send_once(pool: &sqlx::PgPool, l: &config::Lane) -> eyre::Result<()> {
    store::expire(pool, l).await?;
    let rows=sqlx::query("SELECT id,stage,body,hash,calls FROM intents WHERE chain=$1 AND sender=$2 AND stage IN ('accepted','signed','tracking')
        AND calls<call_limit AND cutoff_ms>floor(extract(epoch from clock_timestamp())*1000)::bigint ORDER BY cutoff_ms,id")
        .bind(l.chain.to_string()).bind(l.address.to_string()).fetch_all(pool).await?;
    if rows.is_empty() {
        return Ok(());
    }
    eyre::ensure!(l.rpc.chain().await? == l.chain, "configured chain mismatch");
    let latest = l.rpc.block("latest").await?;
    let Some(funds) = funds(pool, l, &latest).await? else {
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
    let id: uuid::Uuid = row.try_get("id")?;
    let intent: model::Intent = serde_json::from_value(row.try_get("body")?)?;
    let claim = async |attempt: Option<store::CommittedAttempt>| match attempt {
        Some(attempt) => {
            attempt
                .claim(pool, lane, latest.height(), funds.finalized_nonce)
                .await
        }
        None => Ok(None),
    };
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
                sqlx::query(
                    "UPDATE intents SET stage='refused', reason='preflight_revert',
                    revision=revision+1 WHERE id=$1 AND stage='accepted'",
                )
                .bind(id)
                .execute(pool)
                .await?;
                return Ok(());
            }
            Err(error) => return Err(error.into()),
        };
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
            && let Some(receipt) = fetch_receipt(lane, hash).await?
        {
            validate(pool, lane, id, &intent, hash, &receipt).await?;
            return Ok(());
        }
        claim(store::recover(pool, id).await?).await?
    };
    if let Some(permit) = permit {
        permit.send(pool).await?;
    }
    Ok(())
}
async fn fetch_receipt(
    l: &config::Lane,
    hash: primitives::B256,
) -> eyre::Result<Option<rpc::Receipt>> {
    Ok(l.rpc
        .call("eth_getTransactionReceipt", json!([hash]))
        .await?)
}
async fn validate(
    pool: &sqlx::PgPool,
    l: &config::Lane,
    id: uuid::Uuid,
    i: &model::Intent,
    hash: primitives::B256,
    r: &rpc::Receipt,
) -> eyre::Result<bool> {
    let invalid_log = r.logs.iter().any(|log| {
        log.removed == Some(true)
            || log.transaction_hash.is_some_and(|h| h != hash)
            || log.block_hash.is_some_and(|h| h != r.block_hash)
            || log.block_number.is_some_and(|n| n != r.block_number)
            || log
                .transaction_index
                .is_some_and(|n| n != r.transaction_index)
            || log.topics.len() > 4
    });
    if r.transaction_hash != hash
        || r.from != i.sender
        || r.to != i.to
        || r.status.to::<u64>() > 1
        || (r.status.is_zero() && !r.logs.is_empty())
        || invalid_log
    {
        store::dispute(
            pool,
            l,
            id,
            json!({"invalid_receipt":r,"source":r.source()?}),
            "receipt_mismatch",
        )
        .await?;
        return Ok(false);
    }
    store::observe(pool, l, id, r).await
}
/// Recheck published finals even when receipt RPCs stall or return no evidence.
async fn audit_finalized_once(pool: &sqlx::PgPool, l: &config::Lane) -> eyre::Result<()> {
    let published: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT FROM intents WHERE chain=$1 AND sender=$2 AND stage='final')",
    )
    .bind(l.chain.to_string())
    .bind(l.address.to_string())
    .fetch_one(pool)
    .await?;
    if published {
        eyre::ensure!(l.rpc.chain().await? == l.chain, "configured chain mismatch");
        let f = l.rpc.block("finalized").await?;
        let nonce = l.rpc.pinned_nonce(l.address, f.at()).await?;
        checkpoint(pool, l, &f, nonce).await?;
    }
    Ok(())
}

/// Publish provisional receipts before querying finality. A null result alone never retracts inclusion.
async fn observe_receipts_once(pool: &sqlx::PgPool, l: &config::Lane) -> eyre::Result<()> {
    let rows=sqlx::query("SELECT id,body,hash,receipt FROM intents WHERE chain=$1 AND sender=$2 AND calls>0 AND stage IN ('tracking','included')")
        .bind(l.chain.to_string()).bind(l.address.to_string()).fetch_all(pool).await?;
    if rows.is_empty() {
        return Ok(());
    }
    eyre::ensure!(l.rpc.chain().await? == l.chain, "configured chain mismatch");
    let observations = stream::iter(rows)
        .map(|row| async move {
            let id: uuid::Uuid = row.try_get("id")?;
            let intent: model::Intent = serde_json::from_value(row.try_get("body")?)?;
            let hash = row.try_get::<String, _>("hash")?.parse()?;
            let saved: Option<rpc::Receipt> = row
                .try_get::<Option<serde_json::Value>, _>("receipt")?
                .map(serde_json::from_value)
                .transpose()?;
            let current = fetch_receipt(l, hash).await?;
            if let Some(r) = &current
                && !validate(pool, l, id, &intent, hash, r).await?
            {
                return Ok((id, None, None));
            }
            let previous = saved.filter(|old| {
                current
                    .as_ref()
                    .is_none_or(|new| new.block_hash != old.block_hash)
            });
            Ok::<_, eyre::Report>((id, previous, current))
        })
        .buffer_unordered(16)
        .collect::<Vec<_>>()
        .await;
    let mut receipts = Vec::new();
    let mut error = None;
    for entry in observations {
        match entry {
            Ok((id, previous, current)) => {
                receipts.extend(previous.into_iter().chain(current).map(|r| (id, r)));
            }
            Err(e) => error = Some(e),
        }
    }
    if !receipts.is_empty() {
        let latest = l.rpc.block("latest").await?;
        let finalized = l.rpc.block("finalized").await;
        let mut verified = None;
        if let Ok(f) = &finalized
            && let Some(parent) = l.rpc.ancestor(latest.clone(), f.height()).await?
        {
            if parent.hash != f.hash {
                return Err(eyre::eyre!("latest and finalized branches disagree"));
            }
            if checkpoint(pool, l, f, l.rpc.pinned_nonce(l.address, f.at()).await?)
                .await?
                .is_some()
            {
                verified = Some(f)
            }
        }
        for (id, r) in receipts {
            let Some(block) = l.rpc.ancestor(latest.clone(), r.block_number.to()).await? else {
                continue;
            };
            let canonical = block.hash == r.block_hash;
            if canonical
                && usize::try_from(r.transaction_index.to::<u64>())
                    .ok()
                    .and_then(|i| block.transactions.get(i))
                    != Some(&r.transaction_hash)
            {
                store::dispute(
                    pool,
                    l,
                    id,
                    json!({"block":block.hash,"receipt":r}),
                    "block_membership_conflict",
                )
                .await?;
                continue;
            }
            let final_anchor = verified
                .filter(|f| canonical && f.height() >= r.block_number.to())
                .map(|f| f.hash);
            store::assess(
                pool,
                l,
                id,
                &r,
                canonical,
                final_anchor.is_some(),
                final_anchor.unwrap_or(latest.hash),
            )
            .await?;
        }
        finalized?;
    }
    if let Some(e) = error {
        return Err(e);
    }
    Ok(())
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
