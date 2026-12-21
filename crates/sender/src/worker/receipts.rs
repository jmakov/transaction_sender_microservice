//! Persist provisional evidence as it arrives, then assess inclusions on a shared branch.
use super::checkpoint;
use crate::{config, model, rpc, store};
use alloy::primitives;
use futures_util::{StreamExt, TryStreamExt, stream};
use serde::Deserialize;
use serde_json::json;
use sqlx::Row;
use std::collections;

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
    store::observe(pool, id, r).await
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
                summaries: Default::default(),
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
    summaries: collections::BTreeMap<u64, serde_json::Value>,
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
    let saved: Option<SavedBlock> = checkpoint::saved_checkpoint(pool, l)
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
        if !checkpoint::consistent_anchor(pool, l, parent, f).await? {
            return Ok(());
        }
        if !branch.verified_finalized {
            match checkpoint::audit_checkpoint(pool, l, f).await {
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
    // Hash the transaction list once even when many receipts land in the same block.
    let mut proof_at = |block: &rpc::Block| match verified.filter(|f| f.height() >= block.height())
    {
        Some(f) => store::BranchEvidence::Finalized {
            checkpoint: f.hash,
            block: branch
                .summaries
                .entry(block.height())
                .or_insert_with(|| block.evidence())
                .clone(),
        },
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
                store::assess(pool, l, id, receipt, block, proof_at(block)).await?;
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
        store::assess(pool, l, id, r, block, proof_at(block)).await?;
    }
    walk?;
    error.map_or(Ok(()), Err)
}
