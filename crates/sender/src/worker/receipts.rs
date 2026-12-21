//! Persist provisional evidence as it arrives, then assess inclusions on a shared branch.
use crate::{config, model, rpc, store};
use alloy::primitives;
use futures_util::{StreamExt, TryStreamExt, stream};
use serde::Deserialize;
use serde_json::json;
use sqlx::Row;

pub(crate) mod branch;

/// Bind the observation to its request before it can enter the assessment queue.
pub(crate) struct ObservedReceipt {
    id: uuid::Uuid,
    receipt: rpc::Receipt,
}

impl ObservedReceipt {
    pub(crate) fn into_parts(self) -> (uuid::Uuid, rpc::Receipt) {
        (self.id, self.receipt)
    }
}

/// A partial receipt can contradict a previous success even when a required field is missing.
pub(super) async fn validate(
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
    store::observe(pool, ObservedReceipt { id, receipt: r }).await
}

const RECEIPT_PAGE_SIZE: u16 = 64;
const CONCURRENT_RECEIPTS: usize = 16;

/// Publish provisional receipts before querying finality. A null result alone never retracts inclusion.
pub(super) async fn observe_receipts_once(restored: &config::RestoredLane) -> eyre::Result<()> {
    let (pool, l) = restored.parts();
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
    let (published, assessed) = tokio::join!(publish, assess_observations(restored, receiver));
    published.and(assessed)
}

struct ObservedReceipts {
    candidates: Vec<ObservedReceipt>,
    lookup_error: Option<eyre::Report>,
}

async fn assess_observations(
    restored: &config::RestoredLane,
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
                        receipts.push(request.candidates);
                    }
                }
                Err(e) => error = Some(e),
            }
        }
        if receipts.is_empty() {
            continue;
        }
        if branch.is_none() {
            match branch::UnverifiedBranch::load(restored, &mut error).await {
                Ok(pinned) => branch = Some(pinned),
                Err(e) => {
                    error = Some(e);
                    continue;
                }
            }
        }
        if let Some(pinned) = &mut branch {
            match pinned.verify(receipts, &mut error).await {
                Ok(Some(verified)) => {
                    if let Err(e) = verified.assess().await {
                        error = Some(e);
                    }
                }
                Ok(None) => {}
                Err(e) => error = Some(e),
            }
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
    let candidates = store::candidates(pool, id, candidates).await?;
    let mut observed = Vec::with_capacity(candidates.len());
    for receipt in candidates {
        if !receipt.matches_intent(&intent, hash) {
            store::dispute(
                pool,
                id,
                json!({"invalid_receipt":receipt}),
                "receipt_mismatch",
            )
            .await?;
            observed.clear();
            break;
        }
        observed.push(ObservedReceipt { id, receipt });
    }
    Ok(ObservedReceipts {
        candidates: observed,
        lookup_error: error,
    })
}
