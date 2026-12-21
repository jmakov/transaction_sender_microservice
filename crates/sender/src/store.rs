//! Transaction boundaries for signing, dispatch ownership, expiry and receipt publication.
use crate::{config, model, rpc};
use alloy::{consensus::Transaction, primitives};
use eyre::OptionExt;
use serde::Deserialize;
use serde_json::json;
use sqlx::Row;

type Tx<'a> = sqlx::Transaction<'a, sqlx::Postgres>;

pub struct Funds {
    pub finalized_nonce: u64,
    pub balance: primitives::U256,
    pub surcharges_covered: bool,
    pub checkpoint: serde_json::Value,
    pub retry_head: RetryHead,
}
/// Durable branch tip used to space dispatch claims, including across provider lag.
pub struct RetryHead {
    pub height: u64,
    pub hash: primitives::B256,
}
pub async fn lock_lane(tx: &mut Tx<'_>, l: &config::Lane) -> eyre::Result<sqlx::postgres::PgRow> {
    Ok(sqlx::query("SELECT start_nonce::text,verified_owner_nonce::text,checkpoint,frozen,retry_tip FROM sender_lanes WHERE chain=$1 AND sender=$2 FOR UPDATE")
        .bind(l.chain.to_string()).bind(l.address.to_string()).fetch_one(&mut **tx).await?)
}

/// Serialize advances and receipt pins with quarantine on the same chain.
pub async fn lock_finality(tx: &mut Tx<'_>, chain: &str) -> eyre::Result<bool> {
    Ok(
        sqlx::query_scalar("SELECT conflict IS NULL FROM chain_finality WHERE chain=$1 FOR UPDATE")
            .bind(chain)
            .fetch_one(&mut **tx)
            .await?,
    )
}

pub async fn highest_pin<'a>(
    db: impl sqlx::PgExecutor<'a>,
    chain: &str,
) -> eyre::Result<Option<serde_json::Value>> {
    Ok(sqlx::query_scalar(
        "SELECT jsonb_strip_nulls(jsonb_build_object('height',height,'hash',hash,'block',block))
        FROM finalized_blocks WHERE chain=$1 ORDER BY height DESC,hash,block IS NULL LIMIT 1",
    )
    .bind(chain)
    .fetch_optional(db)
    .await?)
}

pub async fn pinned_block(
    tx: &mut Tx<'_>,
    chain: &str,
    height: u64,
) -> eyre::Result<Option<serde_json::Value>> {
    Ok(sqlx::query_scalar(
        "SELECT jsonb_strip_nulls(jsonb_build_object('height',height,'hash',hash,'block',block))
        FROM finalized_blocks WHERE chain=$1 AND height=$2::text::numeric ORDER BY block IS NULL LIMIT 1",
    )
    .bind(chain)
    .bind(height.to_string())
    .fetch_optional(&mut **tx)
    .await?)
}

pub fn conflicts(pin: &serde_json::Value, reported: &serde_json::Value) -> bool {
    pin["hash"] != reported["hash"] || pin.get("block").is_some_and(|b| b != &reported["block"])
}

/// Called after comparing the chain's existing evidence under the finality lock.
pub async fn pin_block(
    tx: &mut Tx<'_>,
    lane: &config::Lane,
    reported: &serde_json::Value,
) -> eyre::Result<()> {
    sqlx::query(
        "INSERT INTO finalized_blocks(chain,sender,height,hash,block)
         VALUES ($1,$2,($3::jsonb->>'height')::numeric,$3->>'hash',$3->'block')
         ON CONFLICT (chain,sender,height,hash) DO UPDATE SET block=excluded.block
         WHERE finalized_blocks.block IS NULL",
    )
    .bind(lane.chain.to_string())
    .bind(lane.address.to_string())
    .bind(reported)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

pub async fn dispute_finalized_history(
    tx: &mut Tx<'_>,
    chain: &str,
    sender: Option<String>,
    previous: &serde_json::Value,
    reported: &serde_json::Value,
) -> eyre::Result<()> {
    let changed: bool = sqlx::query_scalar("SELECT dispute_finalized_history($1,$2,$3,$4)")
        .bind(chain)
        .bind(&sender)
        .bind(previous)
        .bind(reported)
        .fetch_one(&mut **tx)
        .await?;
    if changed {
        tracing::error!(chain, ?sender, event = "finalized_history_conflict");
    }
    Ok(())
}

/// A higher estimate also affects previously dispatched attempts that can still land.
/// Hold the lane lock across the balance check and every increase. Never shrink a hold.
pub async fn cover_surcharges(
    tx: &mut Tx<'_>,
    l: &config::Lane,
    balance: primitives::U256,
) -> eyre::Result<bool> {
    if l.surcharge.is_zero() {
        return Ok(true);
    }
    // PostgreSQL numeric keeps even an unaffordable aggregate exact beyond U256::MAX.
    Ok(sqlx::query_scalar(
        "WITH holds AS (
            SELECT id,greatest(native_hold,
                (body->>'value')::numeric + execution_fee + $3::text::numeric) AS required
            FROM intents WHERE chain=$1 AND sender=$2 AND owned AND stage<>'final'
        ), coverage AS (
            SELECT coalesce(sum(required),0) <= $4::text::numeric AS funded FROM holds
        ), increases AS (
            UPDATE intents i SET native_hold=h.required FROM holds h, coverage c
            WHERE i.id=h.id AND c.funded AND i.owned AND i.stage<>'final' AND h.required>i.native_hold
        )
        SELECT funded FROM coverage",
    )
    .bind(l.chain.to_string())
    .bind(l.address.to_string())
    .bind(l.surcharge.to_string())
    .bind(balance.to_string())
    .fetch_one(&mut **tx)
    .await?)
}

/// An opaque attempt reference recovered from a committed row. A dispatch rechecks ownership.
pub(crate) struct CommittedAttempt(uuid::Uuid);
pub async fn recover(
    pool: &sqlx::PgPool,
    lane: &config::Lane,
    id: uuid::Uuid,
    gas_limit: u64,
    base_fee: u128,
) -> eyre::Result<Option<CommittedAttempt>> {
    let row = sqlx::query(
        "SELECT signed_bytes,execution_fee>least(fee_ceiling::numeric,$2::text::numeric) AS over_ceiling,
            native_hold < (body->>'value')::numeric + execution_fee + $3::text::numeric AS underfunded
        FROM intents WHERE id=$1 AND owned AND stage IN ('signed','tracking')",
    )
    .bind(id)
    .bind(lane.ceiling.to_string())
    .bind(lane.surcharge.to_string())
    .fetch_optional(pool)
    .await?;
    let Some(row) = row else { return Ok(None) };
    let signed = rpc::signed_envelope(row.try_get("signed_bytes")?)?;
    let reason = if row.try_get("over_ceiling")? {
        "waiting_for_fee_ceiling"
    } else if row.try_get("underfunded")? {
        "waiting_for_native_funds"
    } else if signed.gas_limit() > gas_limit {
        "waiting_for_gas_limit"
    } else if signed.max_fee_per_gas() < base_fee {
        "waiting_for_base_fee"
    } else {
        return Ok(Some(CommittedAttempt(id)));
    };
    sqlx::query(
        "UPDATE intents SET reason=$2,revision=revision+1
            WHERE id=$1 AND owned AND stage IN ('signed','tracking') AND calls<call_limit
            AND cutoff_ms>floor(extract(epoch from clock_timestamp())*1000)::bigint
            AND reason IS DISTINCT FROM 'finalized_nonce_consumed' AND reason IS DISTINCT FROM $2",
    )
    .bind(id)
    .bind(reason)
    .execute(pool)
    .await?;
    Ok(None)
}
/// Acquires the lane before the request. RPC I/O occurs outside this critical section.
pub async fn sign(
    pool: &sqlx::PgPool,
    l: &config::Lane,
    id: uuid::Uuid,
    intent: &model::Intent,
    quote: &model::Quote,
    f: &Funds,
) -> eyre::Result<Option<CommittedAttempt>> {
    let mut tx = pool.begin().await?;
    let lane = lock_lane(&mut tx, l).await?;
    if lane.try_get::<bool, _>("frozen")?
        || lane
            .try_get::<Option<serde_json::Value>, _>("checkpoint")?
            .as_ref()
            != Some(&f.checkpoint)
    {
        return Ok(None);
    }
    let row=sqlx::query("SELECT fee_ceiling FROM intents WHERE id=$1 AND chain=$2 AND sender=$3 AND stage='accepted'
        AND cutoff_ms>floor(extract(epoch from clock_timestamp())*1000)::bigint FOR UPDATE")
        .bind(id).bind(l.chain.to_string()).bind(l.address.to_string()).fetch_optional(&mut *tx).await?;
    let Some(row) = row else { return Ok(None) };
    let ceiling = row
        .try_get::<String, _>("fee_ceiling")?
        .parse::<primitives::U256>()?
        .min(l.ceiling);
    let hold = intent
        .value
        .checked_add(quote.execution())
        .and_then(|n| n.checked_add(l.surcharge));
    if quote.execution() > ceiling || hold.is_none() {
        sqlx::query("UPDATE intents SET stage='refused',reason='fee_or_amount_exceeds_authorization', revision=revision+1 WHERE id=$1")
            .bind(id).execute(&mut *tx).await?;
        tx.commit().await?;
        return Ok(None);
    }
    let hold = hold.ok_or_eyre("checked hold unavailable")?;
    let row=sqlx::query("WITH open_slots AS (
        SELECT nonce,calls,native_hold FROM intents WHERE chain=$1 AND sender=$2 AND owned AND nonce >= $3::text::numeric
    ), holds AS (
        SELECT * FROM open_slots UNION ALL
        SELECT nonce,calls,native_hold FROM intents WHERE chain=$1 AND sender=$2 AND owned AND stage<>'final' AND nonce < $3::text::numeric
    )
        SELECT coalesce(sum(native_hold),0)::text AS spent,
        (min(nonce) FILTER (WHERE calls=0))::text AS first_unsent,
        coalesce((SELECT min(candidate)::text FROM
            (SELECT $3::text::numeric AS candidate UNION ALL SELECT nonce+1 FROM open_slots) candidates
            WHERE NOT EXISTS (SELECT FROM open_slots i WHERE i.nonce=candidate)), $3) AS next
        FROM holds")
        .bind(l.chain.to_string()).bind(l.address.to_string()).bind(f.finalized_nonce.to_string()).fetch_one(&mut *tx).await?;
    let used = row
        .try_get::<String, _>("spent")?
        .parse::<primitives::U256>()?;
    if !f.surcharges_covered
        || f.balance
            .checked_sub(used)
            .is_none_or(|available| available < hold)
    {
        sqlx::query("UPDATE intents SET reason='waiting_for_native_funds', revision=revision+1 WHERE id=$1 AND reason IS DISTINCT FROM 'waiting_for_native_funds'")
            .bind(id).execute(&mut *tx).await?;
        tx.commit().await?;
        return Ok(None);
    }
    let nonce = row.try_get::<String, _>("next")?.parse::<u64>()?;
    // Both allocation and dispatch take this lane lock. Only a committed claim makes a
    // lower reservation irrevocable. A free slot below an older reservation can still be filled.
    let first_unsent = row
        .try_get::<Option<String>, _>("first_unsent")?
        .map(|n| n.parse::<u64>())
        .transpose()?;
    if first_unsent.is_some_and(|lower| lower < nonce) {
        return Ok(None);
    }
    eyre::ensure!(nonce < u64::MAX, "nonce space exhausted");
    let (bytes, hash) = quote.sign(intent, l, nonce)?;
    sqlx::query("UPDATE intents SET stage='signed',reason=NULL,owned=true,nonce=$2::text::numeric,native_hold=$3::text::numeric,
        signed_bytes=$4,hash=$5,execution_fee=$6::text::numeric,revision=revision+1 WHERE id=$1")
        .bind(id).bind(nonce.to_string()).bind(hold.to_string()).bind(bytes).bind(hash.to_string()).bind(quote.execution().to_string()).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(Some(CommittedAttempt(id)))
}

/// The only value that can dispatch an envelope. Consuming it prevents a second call on the same claim.
///
/// ```compile_fail,E0382
/// use transaction_sender::worker;
/// async fn send_twice(permit:worker::DispatchPermit<'_>, pool:&sqlx::PgPool) -> eyre::Result<()> {
///     permit.send(pool).await?;
///     permit.send(pool).await
/// }
/// ```
pub struct DispatchPermit<'lane> {
    id: uuid::Uuid,
    call_number: i32,
    bytes: primitives::Bytes,
    hash: primitives::B256,
    deadline: std::time::Instant,
    lane: &'lane config::Lane,
}
impl CommittedAttempt {
    pub async fn claim<'lane>(
        self,
        pool: &sqlx::PgPool,
        l: &'lane config::Lane,
        head: &RetryHead,
    ) -> eyre::Result<Option<DispatchPermit<'lane>>> {
        let mut tx = pool.begin().await?;
        let lane = lock_lane(&mut tx, l).await?;
        let checkpoint = lane.try_get::<serde_json::Value, _>("checkpoint")?;
        let finalized_nonce: u64 = serde_json::from_value(checkpoint["nonce"].clone())?;
        if lane.try_get::<bool, _>("frozen")?
            || lane.try_get::<Option<String>, _>("retry_tip")? != Some(head.hash.to_string())
        {
            return Ok(None);
        }
        let started = std::time::Instant::now();
        // Previously stored signed rows may already sit above an unclaimed or missing nonce.
        // A first claim requires a claimed owner for every lower slot above the checkpoint.
        let row=sqlx::query("UPDATE intents AS owner SET calls=calls+1,stage='tracking',revision=revision+1,
            reason=CASE WHEN calls=call_limit-1 THEN 'attempt_budget_exhausted' ELSE 'dispatch_outcome_unknown' END,last_send_head=$4::text::numeric,retry_from_head=NULL
            WHERE id=$1 AND chain=$2 AND sender=$3 AND owned AND stage IN ('signed','tracking') AND calls<call_limit
            AND cutoff_ms>floor(extract(epoch from clock_timestamp())*1000)::bigint
            AND (last_send_head IS NULL OR coalesce(retry_from_head,last_send_head)+$5::text::numeric <= $4::text::numeric)
            AND execution_fee <= least(fee_ceiling::numeric,$6::text::numeric)
            AND native_hold-(body->>'value')::numeric-execution_fee >= $7::text::numeric
            AND nonce >= $8::text::numeric AND (calls>0 OR nonce-$8::text::numeric = (SELECT count(*) FROM intents p
                WHERE p.chain=owner.chain AND p.sender=owner.sender AND p.owned AND p.calls>0
                  AND p.nonce >= $8::text::numeric AND p.nonce < owner.nonce))
            RETURNING calls,signed_bytes,hash,greatest(0, cutoff_ms-floor(extract(epoch from clock_timestamp())*1000)::bigint) AS remaining_ms")
            .bind(self.0).bind(l.chain.to_string()).bind(l.address.to_string()).bind(head.height.to_string()).bind(l.retry_heads.to_string())
            .bind(l.ceiling.to_string()).bind(l.surcharge.to_string()).bind(finalized_nonce.to_string()).fetch_optional(&mut *tx).await?;
        let Some(row) = row else { return Ok(None) };
        let bytes: Vec<u8> = row.try_get("signed_bytes")?;
        let hash = row.try_get::<String, _>("hash")?.parse()?;
        let remaining = u64::try_from(row.try_get::<i64, _>("remaining_ms")?)?;
        let deadline = started
            .checked_add(std::time::Duration::from_millis(remaining))
            .ok_or_eyre("deadline overflow")?;
        tx.commit().await?;
        tracing::info!(id=%self.0,chain=l.chain,%hash,event="dispatch.claimed");
        Ok(Some(DispatchPermit {
            id: self.0,
            call_number: row.try_get("calls")?,
            bytes: bytes.into(),
            hash,
            deadline,
            lane: l,
        }))
    }
}
impl<'lane> DispatchPermit<'lane> {
    /// Consume the authorization at the transport boundary, including the last deadline check.
    pub(crate) fn into_request(self) -> Option<(&'lane rpc::Client, primitives::Bytes)> {
        (std::time::Instant::now() < self.deadline).then_some((&self.lane.rpc, self.bytes))
    }

    /// Begin the single authorized RPC call while this request can still be dispatched.
    pub async fn send(self, pool: &sqlx::PgPool) -> eyre::Result<()> {
        let (id, call_number, hash) = (self.id, self.call_number, self.hash);
        let Some(reply) = rpc::broadcast(self).await else {
            return Ok(());
        };
        match reply {
            Ok(h) if h == hash => {
                // A late reply still identifies its own call even after a retry, receipt or dispute.
                sqlx::query(
                    "WITH acknowledged AS (
                        UPDATE intents SET revision=revision+1, reason=CASE
                            WHEN calls=$2 AND stage='tracking' AND reason='dispatch_outcome_unknown'
                            THEN 'rpc_acknowledged' ELSE reason END
                        WHERE id=$1 RETURNING id)
                     INSERT INTO observations(request_id,evidence) SELECT id,$3 FROM acknowledged",
                )
                .bind(id)
                .bind(call_number)
                .bind(json!({"submission":"rpc_acknowledged","broadcast_call":call_number,"transaction_hash":h}))
                .execute(pool).await?;
            }
            Ok(h) => {
                dispute(
                    pool,
                    id,
                    json!({"unexpected_ack":h}),
                    "wrong_broadcast_hash",
                )
                .await?;
            }
            Err(_) => tracing::warn!(%id,event="rpc.broadcast_unacknowledged"),
        }
        Ok(())
    }
}
pub async fn expire(pool: &sqlx::PgPool, l: &config::Lane) -> eyre::Result<()> {
    sqlx::query("UPDATE intents SET stage=CASE WHEN calls=0 THEN 'expired_before_broadcast' ELSE stage END,
        owned=(calls>0),native_hold=CASE WHEN calls=0 THEN 0 ELSE native_hold END,
        reason='send_deadline_elapsed',revision=revision+1 WHERE chain=$1 AND sender=$2 AND stage IN ('accepted','signed','tracking')
        AND calls<call_limit AND cutoff_ms<=floor(extract(epoch from clock_timestamp())*1000)::bigint
        AND reason IS DISTINCT FROM 'finalized_nonce_consumed' AND reason IS DISTINCT FROM 'send_deadline_elapsed'")
        .bind(l.chain.to_string()).bind(l.address.to_string()).execute(pool).await?;
    Ok(())
}
async fn record(
    tx: &mut Tx<'_>,
    id: uuid::Uuid,
    evidence: &serde_json::Value,
) -> eyre::Result<bool> {
    let n = sqlx::query(
        "INSERT INTO observations(request_id,evidence) SELECT $1,$2 WHERE NOT EXISTS
        (SELECT FROM observations WHERE request_id=$1 AND evidence=$2)",
    )
    .bind(id)
    .bind(evidence)
    .execute(&mut **tx)
    .await?
    .rows_affected();
    Ok(n == 1)
}
pub async fn dispute(
    pool: &sqlx::PgPool,
    id: uuid::Uuid,
    evidence: serde_json::Value,
    reason: &str,
) -> eyre::Result<()> {
    let mut tx = pool.begin().await?;
    // Take the persisted owner's lane lock before its request lock.
    sqlx::query(
        "UPDATE sender_lanes l SET frozen=true FROM intents i
        WHERE i.id=$1 AND (l.chain,l.sender)=(i.chain,i.sender)",
    )
    .bind(id)
    .execute(&mut *tx)
    .await?;
    sqlx::query("UPDATE intents SET stage='disputed',canonicality='unknown',finality='unconfirmed',reason=$2,revision=revision+1 WHERE id=$1")
        .bind(id).bind(reason).execute(&mut *tx).await?;
    record(&mut tx, id, &evidence).await?;
    tx.commit().await?;
    tracing::error!(%id,reason,event="lane.evidence_disputed");
    Ok(())
}
/// Check projections written by older senders before GET or the workers can consume them.
pub async fn verify_saved_receipts(pool: &sqlx::PgPool) -> eyre::Result<()> {
    let mut after: Option<uuid::Uuid> = None;
    loop {
        let rows = sqlx::query(
            "SELECT i.id,i.body,i.receipt,i.signed_bytes,i.canonicality,p.evidence AS proof,
                ARRAY(SELECT DISTINCT o.evidence->'receipt' FROM observations o WHERE o.request_id=i.id
                 AND o.evidence->'receipt'->>'blockHash'=i.receipt->>'blockHash') AS observations,
                (i.stage='final' OR i.finality='finalized') AND (
                    i.stage='final' AND i.finality='finalized' AND i.canonicality='canonical'
                    AND p.evidence->>'canonicality'='canonical' AND p.evidence->>'finality'='finalized'
                    AND i.owned AND i.calls>0 AND i.nonce < (l.checkpoint->>'nonce')::numeric
                    AND EXISTS (SELECT FROM finalized_blocks b
                        WHERE (b.chain,b.sender)=(i.chain,i.sender) AND b.hash=p.evidence->>'anchor'
                        AND b.height BETWEEN (i.receipt->>'blockNumber')::numeric
                                         AND (l.checkpoint->>'height')::numeric)
                ) IS NOT TRUE AS missing_finality_proof
            FROM intents i JOIN sender_lanes l USING(chain,sender)
            LEFT JOIN LATERAL (
                SELECT evidence FROM observations o WHERE o.request_id=i.id
                AND evidence->>'block_hash'=i.receipt->>'blockHash' AND evidence ? 'canonicality'
                ORDER BY seq DESC LIMIT 1
            ) p ON true
            WHERE (i.stage='final' OR i.finality='finalized' OR (i.stage='included' AND i.receipt IS NOT NULL))
            AND ($1::uuid IS NULL OR i.id > $1) ORDER BY i.id LIMIT 64",
        )
        .bind(after)
        .fetch_all(pool)
        .await?;
        if rows.is_empty() {
            return Ok(());
        }
        for row in rows {
            let id = row.try_get("id")?;
            after = Some(id);
            // A projection update itself pins the receipt block. Only a separate finalized
            // assessment tied to a consumed nonce and a verified anchor justifies restoration.
            if row.try_get("missing_finality_proof")? {
                dispute(
                    pool,
                    id,
                    json!({"dispute":"missing_finality_proof"}),
                    "missing_finality_proof",
                )
                .await?;
                continue;
            }
            let saved = row.try_get::<serde_json::Value, _>("receipt")?;
            let observations = row.try_get::<Vec<serde_json::Value>, _>("observations")?;
            let mut merged = saved.clone();
            if observations.is_empty()
                || !observations
                    .iter()
                    .all(|raw| merge_fields(&mut merged, raw))
            {
                dispute(
                    pool,
                    id,
                    json!({"invalid_receipt":saved}),
                    "receipt_mismatch",
                )
                .await?;
                continue;
            }
            let receipt: rpc::Receipt = serde_json::from_value(merged.clone())?;
            let tx = rpc::signed_envelope(row.try_get("signed_bytes")?)?;
            let proof = row
                .try_get::<Option<serde_json::Value>, _>("proof")?
                .unwrap_or_default();
            let base: Option<primitives::U128> =
                serde_json::from_value(proof["base_fee_per_gas"].clone())?;
            let gas_used: Option<primitives::U64> =
                serde_json::from_value(proof["block_gas_used"].clone())?;
            let gas_limit: Option<primitives::U64> =
                serde_json::from_value(proof["block_gas_limit"].clone())?;
            let transaction_count: Option<u64> =
                serde_json::from_value(proof["block_transaction_count"].clone())?;
            let intent = serde_json::from_value(row.try_get("body")?)?;
            if !receipt.matches_intent(&intent, *tx.tx_hash()) || !receipt.matches_envelope(&tx) {
                dispute(
                    pool,
                    id,
                    json!({"invalid_receipt":receipt}),
                    "receipt_mismatch",
                )
                .await?;
            } else if base.is_some_and(|fee| !receipt.matches_block_fee(&tx, fee)) {
                dispute(
                    pool,
                    id,
                    json!({"invalid_receipt":receipt,"base_fee_per_gas":base}),
                    "receipt_fee_conflict",
                )
                .await?;
            } else if gas_used
                .zip(gas_limit)
                .zip(transaction_count)
                .is_some_and(|((used, limit), count)| !receipt.fits_block_gas(used, limit, count))
            {
                dispute(
                    pool,
                    id,
                    json!({"invalid_receipt":receipt,"proof":proof}),
                    "receipt_gas_conflict",
                )
                .await?;
            } else {
                if saved != merged {
                    sqlx::query("UPDATE intents SET receipt=$2,revision=revision+1 WHERE id=$1")
                        .bind(id)
                        .bind(merged)
                        .execute(pool)
                        .await?;
                }
                if row.try_get::<String, _>("canonicality")? == "canonical"
                    && (base.is_none()
                        || gas_used.is_none()
                        || gas_limit.is_none()
                        || transaction_count.is_none())
                {
                    let reason = if base.is_none() {
                        "rechecking_block_fee"
                    } else {
                        "rechecking_block_gas"
                    };
                    // Preserve published evidence while reacquiring fields older senders did not store.
                    sqlx::query("WITH revised AS (
                    UPDATE intents SET stage='included',canonicality='unknown',finality='included',
                    reason=$3,revision=revision+1 WHERE id=$1 AND canonicality='canonical'
                    AND stage IN ('included','final') RETURNING id)
                    INSERT INTO observations(request_id,evidence)
                    SELECT id,jsonb_build_object('recheck',CASE WHEN $3='rechecking_block_fee' THEN 'inclusion_block_fee' ELSE 'inclusion_block_gas' END,'block_hash',$2::text) FROM revised")
                    .bind(id).bind(receipt.block_hash.to_string()).bind(reason).execute(pool).await?;
                }
            }
        }
    }
}

/// Combine normalized, typed observations. Missing optional fields add no evidence.
fn merge_fields(known: &mut serde_json::Value, incoming: &serde_json::Value) -> bool {
    use serde_json::Value;
    match (known, incoming) {
        (_, Value::Null) => true,
        (slot @ Value::Null, value) => {
            *slot = value.clone();
            true
        }
        (Value::Object(a), Value::Object(b)) => b
            .iter()
            .all(|(k, v)| merge_fields(a.entry(k).or_insert(Value::Null), v)),
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter_mut().zip(b).all(|(v, w)| merge_fields(v, w))
        }
        (a, b) => a == b,
    }
}

/// Combine saved and newly observed receipts by inclusion block.
pub async fn candidates(
    pool: &sqlx::PgPool,
    id: uuid::Uuid,
    values: Vec<serde_json::Value>,
) -> eyre::Result<Vec<rpc::Receipt>> {
    let mut blocks = std::collections::BTreeMap::<primitives::B256, serde_json::Value>::new();
    for value in values {
        let hash = serde_json::from_value(value["blockHash"].clone())?;
        if !merge_fields(blocks.entry(hash).or_default(), &value) {
            dispute(
                pool,
                id,
                json!({"conflicting_block":hash}),
                "conflicting_receipt",
            )
            .await?;
            return Ok(Vec::new());
        }
    }
    let mut receipts = Vec::with_capacity(blocks.len());
    for value in blocks.into_values() {
        let receipt: rpc::Receipt = serde_json::from_value(value)?;
        if !receipt.logs_consistent() {
            dispute(
                pool,
                id,
                json!({"invalid_receipt":receipt}),
                "conflicting_receipt",
            )
            .await?;
            return Ok(Vec::new());
        }
        receipts.push(receipt);
    }
    Ok(receipts)
}

pub struct Observation {
    pub receipt: rpc::Receipt,
    pub excluded: bool,
}

/// Persist receipt contents first. Even a stale reply can contradict earlier observations.
pub async fn observe(
    pool: &sqlx::PgPool,
    id: uuid::Uuid,
    r: rpc::Receipt,
) -> eyre::Result<Option<Observation>> {
    let value = serde_json::to_value(&r)?;
    let evidence = json!({"receipt":value,"source":r.source()?});
    let mut tx = pool.begin().await?;
    let row = sqlx::query(
        "SELECT stage,receipt,signed_bytes,EXISTS(SELECT FROM observations
            WHERE request_id=$1 AND evidence->>'excluded_block_hash'=$2) AS excluded
         FROM intents WHERE id=$1 AND calls>0 AND owned FOR UPDATE",
    )
    .bind(id)
    .bind(r.block_hash.to_string())
    .fetch_one(&mut *tx)
    .await?;
    let stage: String = row.try_get("stage")?;
    if stage == "disputed" {
        return Ok(None);
    }
    if !r.matches_envelope(&rpc::signed_envelope(row.try_get("signed_bytes")?)?) {
        tx.rollback().await?;
        dispute(
            pool,
            id,
            json!({"invalid_receipt":value,"source":evidence["source"]}),
            "receipt_mismatch",
        )
        .await?;
        return Ok(None);
    }
    let prior = sqlx::query_scalar::<_, serde_json::Value>(
        "SELECT DISTINCT evidence->'receipt' FROM observations
         WHERE request_id=$1 AND evidence->'receipt'->>'blockHash'=$2",
    )
    .bind(id)
    .bind(r.block_hash.to_string())
    .fetch_all(&mut *tx)
    .await?;
    let mut merged = value.clone();
    let current: Option<serde_json::Value> = row.try_get("receipt")?;
    let same_block = current
        .as_ref()
        .filter(|p| p["blockHash"] == value["blockHash"]);
    if !prior
        .iter()
        .chain(same_block)
        .all(|previous| merge_fields(&mut merged, previous))
        || (merged["logs"] != value["logs"]
            && !rpc::Receipt::deserialize(&merged)?.logs_consistent())
    {
        tx.rollback().await?;
        dispute(pool, id, evidence, "conflicting_receipt").await?;
        return Ok(None);
    }
    let excluded: bool = row.try_get("excluded")?;
    let fresh = record(&mut tx, id, &evidence).await?;
    // A withdrawn or previously superseded receipt needs new ancestry evidence to be reinstated.
    if !excluded && prior.is_empty() && current.is_none() && stage != "final" {
        sqlx::query("UPDATE intents SET receipt=$2,stage='included',canonicality='unknown',finality='included',reason=NULL,revision=revision+1 WHERE id=$1")
            .bind(id).bind(value).execute(&mut *tx).await?;
    } else if let Some(current) = same_block {
        if fresh || *current != merged {
            sqlx::query("UPDATE intents SET receipt=$2,revision=revision+1 WHERE id=$1")
                .bind(id)
                .bind(merged)
                .execute(&mut *tx)
                .await?;
        }
    } else if fresh {
        sqlx::query("UPDATE intents SET revision=revision+1 WHERE id=$1")
            .bind(id)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    Ok(Some(Observation {
        receipt: r,
        excluded,
    }))
}
/// A provisional head extends the durable checkpoint. A final proof uses that checkpoint itself.
pub enum BranchEvidence {
    Latest {
        head: primitives::B256,
        checkpoint: primitives::B256,
    },
    Finalized {
        checkpoint: primitives::B256,
        block: serde_json::Value,
    },
}

pub async fn assess(
    pool: &sqlx::PgPool,
    l: &config::Lane,
    id: uuid::Uuid,
    r: &rpc::Receipt,
    block: &rpc::Block,
    proof: BranchEvidence,
) -> eyre::Result<()> {
    let mut tx = pool.begin().await?;
    let chain = l.chain.to_string();
    if matches!(proof, BranchEvidence::Finalized { .. }) && !lock_finality(&mut tx, &chain).await? {
        return Ok(());
    }
    let lane = lock_lane(&mut tx, l).await?;
    let Some(checkpoint) = lane.try_get::<Option<serde_json::Value>, _>("checkpoint")? else {
        return Ok(());
    };
    let (checkpoint_hash, anchor, finalized_block) = match proof {
        BranchEvidence::Latest { head, checkpoint } => (checkpoint, head, None),
        BranchEvidence::Finalized { checkpoint, block } => (checkpoint, checkpoint, Some(block)),
    };
    let finalized = finalized_block.is_some();
    if checkpoint["hash"] != json!(checkpoint_hash)
        || (finalized && lane.try_get::<bool, _>("frozen")?)
    {
        return Ok(());
    }
    let finalized_nonce = finalized
        .then(|| serde_json::from_value::<u64>(checkpoint["nonce"].clone()))
        .transpose()?;
    let row = sqlx::query(
        "SELECT stage,body,receipt,canonicality,finality,nonce::text,signed_bytes,
            CASE WHEN reason IN ('rechecking_block_fee','rechecking_block_gas') THEN
                (SELECT evidence->>'block_hash' FROM observations WHERE request_id=$1 AND evidence->>'finality'='finalized'
                 ORDER BY seq DESC LIMIT 1) END AS published_block FROM intents WHERE id=$1 FOR UPDATE",
    )
    .bind(id)
    .fetch_one(&mut *tx)
    .await?;
    let stage: String = row.try_get("stage")?;
    if stage == "final" || stage == "disputed" {
        return Ok(());
    }
    let canonical = r.block_hash == block.hash;
    if let Some(published) = row.try_get::<Option<String>, _>("published_block")?
        && !(finalized && canonical && published == r.block_hash.to_string())
    {
        return Ok(());
    }
    let signed = rpc::signed_envelope(row.try_get("signed_bytes")?)?;
    let intent = serde_json::from_value(row.try_get("body")?)?;
    if !r.matches_intent(&intent, *signed.tx_hash()) {
        tx.rollback().await?;
        dispute(pool, id, json!({"invalid_receipt":r}), "receipt_mismatch").await?;
        return Ok(());
    }
    let transaction_count = u64::try_from(block.transactions.len())?;
    if !r.matches_envelope(&signed)
        || (canonical && !r.fits_block_gas(block.gas_used, block.gas_limit, transaction_count))
    {
        tx.rollback().await?;
        dispute(pool, id, json!({"invalid_receipt":r, "block_gas_used":block.gas_used,"block_gas_limit":block.gas_limit}), "receipt_gas_conflict").await?;
        return Ok(());
    }
    if canonical && !r.matches_block_fee(&signed, block.base_fee_per_gas) {
        tx.rollback().await?;
        dispute(
            pool,
            id,
            json!({"invalid_receipt":r,"base_fee_per_gas":block.base_fee_per_gas}),
            "receipt_fee_conflict",
        )
        .await?;
        return Ok(());
    }
    let slot = row.try_get::<String, _>("nonce")?.parse::<u64>()?;
    if canonical && finalized_nonce.is_some_and(|n| n <= slot) {
        tx.rollback().await?;
        dispute(
            pool,
            id,
            json!({"finalized_head":anchor,"account_nonce":finalized_nonce,"slot":slot}),
            "finalized_nonce_conflict",
        )
        .await?;
        return Ok(());
    }
    if let Some(reported) = finalized_block {
        let pin = pinned_block(&mut tx, &chain, block.height()).await?;
        if let Some(previous) = pin.as_ref().filter(|p| conflicts(p, &reported)) {
            dispute_finalized_history(&mut tx, &chain, None, previous, &reported).await?;
            tx.commit().await?;
            return Ok(());
        }
        if pin.is_none_or(|p| p.get("block").is_none()) {
            pin_block(&mut tx, l, &reported).await?;
        }
    }
    let current: Option<serde_json::Value> = row.try_get("receipt")?;
    let mut value = serde_json::to_value(r)?;
    if let Some(prior) = current
        .as_ref()
        .filter(|p| p["blockHash"] == value["blockHash"])
        && prior != &value
        && (!merge_fields(&mut value, prior)
            || !rpc::Receipt::deserialize(&value)?.logs_consistent())
    {
        tx.rollback().await?;
        dispute(
            pool,
            id,
            json!({"conflicting_receipt":r}),
            "conflicting_receipt",
        )
        .await?;
        return Ok(());
    }
    let (next, canon, milestone, receipt) = if canonical {
        (
            if finalized { "final" } else { "included" },
            "canonical",
            if finalized { "finalized" } else { "included" },
            Some(&value),
        )
    } else {
        // A provisional orphan may return. Only retire this exact block after proving a
        // different block at its height on the verified finalized branch.
        let excluded = if finalized {
            record(
                &mut tx,
                id,
                &json!({"excluded_block_hash":r.block_hash,
                "canonical_block_hash":block.hash,"anchor":anchor}),
            )
            .await?
        } else {
            false
        };
        if current
            .as_ref()
            .is_none_or(|p| p["blockHash"] != value["blockHash"])
        {
            if excluded {
                sqlx::query("UPDATE intents SET revision=revision+1 WHERE id=$1")
                    .bind(id)
                    .execute(&mut *tx)
                    .await?;
                tx.commit().await?;
            }
            return Ok(());
        }
        ("tracking", "orphaned", "unconfirmed", None)
    };
    if current.as_ref() == receipt
        && row.try_get::<String, _>("canonicality")? == canon
        && row.try_get::<String, _>("finality")? == milestone
    {
        return Ok(());
    }
    // A branch can leave, return, then leave again. Each actual projection change gets a history entry.
    sqlx::query("INSERT INTO observations(request_id,evidence) VALUES($1,$2)")
        .bind(id).bind(json!({"block_hash":r.block_hash,"base_fee_per_gas":canonical.then_some(block.base_fee_per_gas),"block_gas_used":canonical.then_some(block.gas_used),"block_gas_limit":canonical.then_some(block.gas_limit),"block_transaction_count":canonical.then_some(transaction_count),"canonicality":canon,"finality":milestone,"anchor":anchor}))
        .execute(&mut *tx).await?;
    sqlx::query("UPDATE intents SET stage=$2,canonicality=$3,finality=$4,receipt=$5,reason=NULL,revision=revision+1 WHERE id=$1")
        .bind(id).bind(next).bind(canon).bind(milestone).bind(receipt).execute(&mut *tx).await?;
    tx.commit().await?;
    tracing::info!(%id,canonicality=canon,finality=milestone,event="receipt.assessed");
    Ok(())
}
