//! Estimate new intents and reconcile eligible attempts before claiming a dispatch.
use super::{checkpoint, receipts};
use crate::{config, model, rpc, store};
use alloy::primitives;
use futures_util::{StreamExt, stream};
use serde_json::json;
use sqlx::Row;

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
    let Some(funds) = checkpoint::funds(pool, l, &latest, previous_tip).await? else {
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
            let Some(observation) = receipts::validate(pool, id, &intent, hash, raw).await? else {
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
