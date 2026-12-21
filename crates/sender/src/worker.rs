//! Each lane admits later nonces while the independent observation loop follows older attempts.
use crate::config;
use std::time;

mod checkpoint;
mod receipts;
mod submission;

pub use crate::store::DispatchPermit;
pub(crate) use receipts::{ObservedReceipt, branch};
pub(crate) use submission::{ReconciledAttempt, SendPass};

impl config::RestoredLane {
    /// Estimate, sign or retry eligible work using the database restored for this lane.
    ///
    /// # Errors
    /// Reports an incomplete pass on RPC or storage failure.
    pub async fn send_once(&self) -> eyre::Result<()> {
        submission::send_once(self).await
    }

    /// Check provisional receipts and audit finalized history, even if a lookup fails.
    ///
    /// # Errors
    /// Reports an incomplete pass on RPC or storage failure.
    pub async fn observe_once(&self) -> eyre::Result<()> {
        let receipts = receipts::observe_receipts_once(self).await;
        let audit = checkpoint::audit_finalized_once(self).await;
        receipts.and(audit)
    }

    /// Run each pass on its own cadence with independent RPC error backoff.
    pub async fn run(self) {
        tokio::join!(
            poll(self.config(), "send", || self.send_once()),
            poll(self.config(), "receipts", || {
                receipts::observe_receipts_once(&self)
            }),
            poll(self.config(), "finalized_history", || {
                checkpoint::audit_finalized_once(&self)
            }),
        );
    }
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
