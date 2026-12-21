//! Each lane admits later nonces while the independent observation loop follows older attempts.
use crate::config;
use std::time;

mod checkpoint;
mod receipts;
mod submission;

pub use crate::store::DispatchPermit;
pub use submission::send_once;

/// Run both observation passes once, including the audit of previously published finals.
pub async fn observe_once(pool: &sqlx::PgPool, l: &config::Lane) -> eyre::Result<()> {
    let receipts = receipts::observe_receipts_once(pool, l).await;
    let audit = checkpoint::audit_finalized_once(pool, l).await;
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
        poll(&lane, "receipts", || receipts::observe_receipts_once(
            &pool, &lane
        )),
        poll(&lane, "finalized_history", || {
            checkpoint::audit_finalized_once(&pool, &lane)
        }),
    );
}
