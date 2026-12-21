//! Only a branch linked to an audited checkpoint can project an observation into GET.
use super::ObservedReceipt;
use crate::{config, rpc, store, worker::checkpoint};
use alloy::primitives;
use serde_json::json;
use std::collections;

/// Isolate receipt placement from RPC availability and database state.
#[cfg(test)]
mod tests;

struct SavedCheckpoint {
    height: u64,
    hash: primitives::B256,
    evidence: serde_json::Value,
}

impl SavedCheckpoint {
    fn parse(evidence: serde_json::Value) -> serde_json::Result<Self> {
        Ok(Self {
            height: serde_json::from_value(evidence["height"].clone())?,
            hash: serde_json::from_value(evidence["hash"].clone())?,
            evidence,
        })
    }
}

enum FinalizedHead {
    Unavailable,
    Reported(rpc::Block),
    Audited(checkpoint::AuditedCheckpoint),
}

/// Pin the heads and cache shared ancestry across batches. Neither head alone proves inclusion.
///
/// An unverified branch must not assess a receipt.
///
/// ```compile_fail,E0599
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/compile_checks/crate_modules.rs"));
/// async fn skip_verification(branch: worker::branch::UnverifiedBranch<'_>) {
///     branch.assess().await;
/// }
/// # fn main() {}
/// ```
pub(crate) struct UnverifiedBranch<'lane> {
    lane: &'lane config::RestoredLane,
    latest: rpc::Block,
    finalized: FinalizedHead,
    blocks: collections::BTreeMap<u64, rpc::Block>,
    summaries: collections::BTreeMap<u64, serde_json::Value>,
}

impl<'lane> UnverifiedBranch<'lane> {
    pub(super) async fn load(
        lane: &'lane config::RestoredLane,
        error: &mut Option<eyre::Report>,
    ) -> eyre::Result<Self> {
        let rpc = &lane.config().rpc;
        let latest = rpc.latest().await?;
        let finalized = match rpc.finalized().await {
            Ok(block) => FinalizedHead::Reported(block),
            Err(e) => {
                *error = Some(e);
                FinalizedHead::Unavailable
            }
        };
        Ok(Self {
            lane,
            latest,
            finalized,
            blocks: Default::default(),
            summaries: Default::default(),
        })
    }

    /// Keep reachable descendants even if the provider has pruned an older parent.
    async fn extend(
        &mut self,
        requests: &[Vec<ObservedReceipt>],
        saved: Option<&SavedCheckpoint>,
    ) -> eyre::Result<()> {
        let mut missing: collections::BTreeMap<_, _> = requests
            .iter()
            .flatten()
            .map(|r| (r.receipt.block_number.to::<u64>(), None))
            .collect();
        if let FinalizedHead::Reported(f) = &self.finalized {
            missing.insert(f.height(), None);
        }
        if let Some(saved) = saved {
            missing.insert(saved.height, None);
            if let Some(child) = saved.height.checked_add(1) {
                missing.insert(child, None);
            }
        }
        missing.retain(|height, _| {
            *height <= self.latest.height() && !self.blocks.contains_key(height)
        });
        let Some(&highest) = missing.keys().next_back() else {
            return Ok(());
        };
        let head = self
            .blocks
            .range(highest..)
            .next()
            .map_or(&self.latest, |(_, block)| block);
        let walk = self
            .lane
            .config()
            .rpc
            .fill_ancestors(head.clone(), &mut missing)
            .await;
        self.blocks.extend(
            missing
                .into_iter()
                .filter_map(|(height, block)| block.map(|b| (height, b))),
        );
        walk
    }

    /// Borrow the pinned branch exclusively until this batch is assessed.
    pub(super) async fn verify(
        &mut self,
        requests: Vec<Vec<ObservedReceipt>>,
        error: &mut Option<eyre::Report>,
    ) -> eyre::Result<Option<VerifiedBranch<'_>>> {
        let (pool, lane) = self.lane.parts();
        let saved = checkpoint::saved_checkpoint(pool, lane)
            .await?
            .map(SavedCheckpoint::parse)
            .transpose()?;
        if let Err(e) = self.extend(&requests, saved.as_ref()).await {
            *error = Some(e);
        }
        if let FinalizedHead::Reported(f) = &self.finalized
            && let Some(parent) = self.blocks.get(&f.height())
        {
            if !checkpoint::consistent_anchor(pool, lane, parent, f).await? {
                return Ok(None);
            }
            match checkpoint::audit_checkpoint(pool, lane, f).await {
                Ok(Some(audited)) => self.finalized = FinalizedHead::Audited(audited),
                Ok(None) => {}
                Err(e) => *error = Some(e),
            }
        }
        let anchor = match self.finalized {
            FinalizedHead::Audited(checkpoint) => Anchor::Audited(checkpoint),
            FinalizedHead::Unavailable | FinalizedHead::Reported(_) => {
                let Some(hash) = self.saved_anchor(saved.as_ref()).await? else {
                    tracing::warn!(chain=lane.chain,sender=%lane.address,head=%self.latest.hash,event="receipt.unverified_branch");
                    return Ok(None);
                };
                Anchor::Saved(hash)
            }
        };
        Ok(Some(VerifiedBranch {
            lane: self.lane,
            latest: self.latest.hash,
            anchor,
            blocks: &self.blocks,
            summaries: &mut self.summaries,
            requests,
        }))
    }

    async fn saved_anchor(
        &mut self,
        saved: Option<&SavedCheckpoint>,
    ) -> eyre::Result<Option<primitives::B256>> {
        let Some(saved) = saved else { return Ok(None) };
        let Some(block) = self.blocks.get(&saved.height) else {
            // A child's parent hash still proves the link when the checkpoint body was pruned.
            let parent = saved
                .height
                .checked_add(1)
                .and_then(|child| self.blocks.get(&child))
                .map(|child| child.parent_hash);
            return Ok(parent.filter(|hash| *hash == saved.hash));
        };
        if block.hash != saved.hash {
            // A stale latest fork alone cannot contradict finalized history.
            return Ok(None);
        }
        let reported = self
            .summaries
            .entry(saved.height)
            .or_insert_with(|| block.evidence());
        if store::conflicts(&saved.evidence, reported) {
            let (pool, lane) = self.lane.parts();
            checkpoint::dispute_contents(pool, lane, &saved.evidence, reported).await?;
            return Ok(None);
        }
        Ok(Some(saved.hash))
    }
}

/// A saved link supports provisional assessment only. Finality requires a fresh audit.
enum Anchor {
    Saved(primitives::B256),
    Audited(checkpoint::AuditedCheckpoint),
}

pub(crate) struct VerifiedBranch<'a> {
    lane: &'a config::RestoredLane,
    latest: primitives::B256,
    anchor: Anchor,
    blocks: &'a collections::BTreeMap<u64, rpc::Block>,
    summaries: &'a mut collections::BTreeMap<u64, serde_json::Value>,
    requests: Vec<Vec<ObservedReceipt>>,
}

struct AtHeight<'a> {
    observed: &'a ObservedReceipt,
    block: &'a rpc::Block,
}

/// Only an exact block hash and indexed transaction match can reach this state.
struct Included<'a>(AtHeight<'a>);

enum Placement<'a> {
    Included(Included<'a>),
    Orphaned(AtHeight<'a>),
}

impl ObservedReceipt {
    /// Missing ancestry is inconclusive. A different hash proves an orphan, while
    /// a matching hash with the wrong transaction at that index is contradictory.
    fn locate<'a>(
        &'a self,
        blocks: &'a collections::BTreeMap<u64, rpc::Block>,
    ) -> Result<Option<Placement<'a>>, primitives::B256> {
        let r = &self.receipt;
        let height = r.block_number.to::<u64>();
        let Some(block) = blocks.get(&height) else {
            return Ok(None);
        };
        if block.height() != height {
            return Err(block.hash);
        }
        let at = AtHeight {
            observed: self,
            block,
        };
        if block.hash != r.block_hash {
            return Ok(Some(Placement::Orphaned(at)));
        }
        let member = usize::try_from(r.transaction_index.to::<u64>())
            .ok()
            .and_then(|i| block.transactions.get(i));
        if member != Some(&r.transaction_hash) {
            return Err(block.hash);
        }
        Ok(Some(Placement::Included(Included(at))))
    }
}

enum State<'a> {
    Included(Included<'a>),
    Finalized(Included<'a>, &'a serde_json::Value),
    Orphaned(AtHeight<'a>),
    Excluded(AtHeight<'a>, &'a serde_json::Value),
}

/// A single-use storage input. The verified branch chooses both the block and the anchor.
///
/// A caller cannot replace the verified head while keeping the rest of the assessment.
///
/// ```compile_fail,E0451
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/compile_checks/crate_modules.rs"));
/// fn swap_head(proof: worker::branch::Assessment<'_>) {
///     let forged = worker::branch::Assessment { latest: Default::default(), ..proof };
/// }
/// # fn main() {}
/// ```
///
/// Recording an assessment consumes it so stale evidence cannot be submitted twice.
///
/// ```compile_fail,E0382
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/compile_checks/crate_modules.rs"));
/// async fn repeat(proof: worker::branch::Assessment<'_>) {
///     store::assess(proof).await;
///     store::assess(proof).await;
/// }
/// # fn main() {}
/// ```
pub(crate) struct Assessment<'a> {
    lane: &'a config::RestoredLane,
    latest: primitives::B256,
    checkpoint: primitives::B256,
    state: State<'a>,
}

impl Assessment<'_> {
    pub(crate) fn subject(
        &self,
    ) -> (
        &config::RestoredLane,
        uuid::Uuid,
        &rpc::Receipt,
        &rpc::Block,
    ) {
        let at = match &self.state {
            State::Included(i) | State::Finalized(i, _) => &i.0,
            State::Orphaned(at) | State::Excluded(at, _) => at,
        };
        (self.lane, at.observed.id, &at.observed.receipt, at.block)
    }

    pub(crate) fn canonical(&self) -> bool {
        matches!(self.state, State::Included(_) | State::Finalized(..))
    }

    pub(crate) fn checkpoint(&self) -> primitives::B256 {
        self.checkpoint
    }

    pub(crate) fn anchor(&self) -> primitives::B256 {
        match self.state {
            State::Included(_) | State::Orphaned(_) => self.latest,
            State::Finalized(..) | State::Excluded(..) => self.checkpoint,
        }
    }

    pub(crate) fn finalized_block(&self) -> Option<&serde_json::Value> {
        match self.state {
            State::Included(_) | State::Orphaned(_) => None,
            State::Finalized(_, block) | State::Excluded(_, block) => Some(block),
        }
    }
}

impl VerifiedBranch<'_> {
    /// Withdraw orphans first. A second inclusion on the same branch disputes the request.
    pub(super) async fn assess(mut self) -> eyre::Result<()> {
        let (pool, _) = self.lane.parts();
        'requests: for candidates in std::mem::take(&mut self.requests) {
            let mut inclusion: Option<Included<'_>> = None;
            for observed in &candidates {
                let conflict = match observed.locate(self.blocks) {
                    Ok(None) => continue,
                    Ok(Some(orphan @ Placement::Orphaned(_))) => {
                        store::assess(self.assessment(orphan)).await?;
                        continue;
                    }
                    Ok(Some(Placement::Included(found))) => {
                        let Some(other) = inclusion.replace(found) else {
                            continue;
                        };
                        json!({"canonical_blocks":[other.0.block.hash, observed.receipt.block_hash],"anchor":self.latest})
                    }
                    Err(block) => json!({"block":block,"receipt":observed.receipt}),
                };
                store::dispute(pool, observed.id, conflict, "block_membership_conflict").await?;
                continue 'requests;
            }
            if let Some(included) = inclusion {
                store::assess(self.assessment(Placement::Included(included))).await?;
            }
        }
        Ok(())
    }

    fn assessment<'a>(&'a mut self, placement: Placement<'a>) -> Assessment<'a> {
        let block = match &placement {
            Placement::Included(included) => included.0.block,
            Placement::Orphaned(at) => at.block,
        };
        let (checkpoint, summary) = match self.anchor {
            Anchor::Audited(f) if f.height() >= block.height() => {
                // Hash the transaction list once even when many receipts share this block.
                let summary = self
                    .summaries
                    .entry(block.height())
                    .or_insert_with(|| block.evidence());
                (f.hash(), Some(summary))
            }
            Anchor::Audited(f) => (f.hash(), None),
            Anchor::Saved(hash) => (hash, None),
        };
        let state = match (placement, summary) {
            (Placement::Included(i), None) => State::Included(i),
            (Placement::Included(i), Some(block)) => State::Finalized(i, block),
            (Placement::Orphaned(at), None) => State::Orphaned(at),
            (Placement::Orphaned(at), Some(block)) => State::Excluded(at, block),
        };
        Assessment {
            lane: self.lane,
            latest: self.latest,
            checkpoint,
            state,
        }
    }
}
