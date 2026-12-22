//! The solver admits immutable transactions and retrieves the sender's current evidence.
use crate::{config, model};
use axum::response::IntoResponse;
use axum::{extract, http, response, routing};
use serde_json::json;
use sqlx::Row;
use std::sync;

type State = sync::Arc<config::RestoredLanes>;

/// Build routes only for lanes reconciled with the database they will use.
///
/// ```compile_fail,E0308
/// # include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/compile_checks/crate_modules.rs"));
/// fn skip_restore(profiles: config::ConfiguredLanes) {
///     api::router(profiles);
/// }
/// # fn main() {}
/// ```
pub(crate) fn router(restored: config::RestoredLanes) -> axum::Router {
    axum::Router::new()
        .route("/transactions", routing::post(admit))
        .route("/transactions/{id}", routing::get(status))
        .layer(extract::DefaultBodyLimit::max(256 * 1024))
        .with_state(sync::Arc::new(restored))
}

#[derive(Debug, thiserror::Error)]
enum Error {
    #[error("{1}")]
    Client(http::StatusCode, &'static str),
    #[error("storage unavailable")]
    Db(#[from] sqlx::Error),
    #[error("invalid stored data")]
    Data(#[from] serde_json::Error),
}
impl IntoResponse for Error {
    fn into_response(self) -> response::Response {
        let status = match self {
            Self::Client(s, _) => s,
            _ => http::StatusCode::SERVICE_UNAVAILABLE,
        };
        if status.is_server_error() {
            tracing::error!(event = "storage.request_failed");
        }
        (status, axum::Json(json!({"error":self.to_string()}))).into_response()
    }
}
fn accepted(id: uuid::Uuid) -> response::Response {
    (
        http::StatusCode::ACCEPTED,
        [(http::header::LOCATION, format!("/transactions/{id}"))],
        axum::Json(json!({"id":id})),
    )
        .into_response()
}
fn replay(
    row: &sqlx::postgres::PgRow,
    body: &serde_json::Value,
) -> Result<response::Response, Error> {
    if row.try_get::<serde_json::Value, _>("body")? != *body {
        return Err(Error::Client(
            http::StatusCode::CONFLICT,
            "idempotency key already bound",
        ));
    }
    Ok(accepted(row.try_get("id")?))
}
/// Reject ambiguous replay identities before opening a database transaction.
fn idempotency_key(headers: &http::HeaderMap) -> Result<&str, Error> {
    let mut keys = headers.get_all("Idempotency-Key").iter();
    match (keys.next(), keys.next()) {
        (Some(key), None) if (1..=128).contains(&key.len()) => key
            .to_str()
            .map_err(|_| Error::Client(http::StatusCode::BAD_REQUEST, "invalid Idempotency-Key")),
        _ => Err(Error::Client(
            http::StatusCode::BAD_REQUEST,
            "expected one Idempotency-Key (1 to 128 characters)",
        )),
    }
}
async fn admit(
    extract::State(state): extract::State<State>,
    headers: http::HeaderMap,
    axum::Json(intent): axum::Json<model::Intent>,
) -> Result<response::Response, Error> {
    let key = idempotency_key(&headers)?;
    let body = serde_json::to_value(&intent)?;
    let mut tx = state.pool().begin().await?;
    const REPLAY: &str = "SELECT id,body FROM intents WHERE idem_key=$1";
    if let Some(row) = sqlx::query(REPLAY)
        .bind(key)
        .fetch_optional(&mut *tx)
        .await?
    {
        return replay(&row, &body);
    }
    let lane = state
        .lanes()
        .iter()
        .map(config::RestoredLane::config)
        .find(|l| l.name == intent.network && l.address == intent.sender)
        .ok_or(Error::Client(
            http::StatusCode::UNPROCESSABLE_ENTITY,
            "unsupported network/sender pair",
        ))?;
    let chain = lane.chain.to_string();
    let address = lane.address.to_string();
    sqlx::query("SELECT 1 FROM sender_lanes WHERE chain=$1 AND sender=$2 FOR UPDATE")
        .bind(&chain)
        .bind(&address)
        .fetch_one(&mut *tx)
        .await?;
    if let Some(row) = sqlx::query(REPLAY)
        .bind(key)
        .fetch_optional(&mut *tx)
        .await?
    {
        return replay(&row, &body);
    }
    let (awaiting, outstanding) = sqlx::query_as(
        "SELECT awaiting_inclusion,outstanding FROM lane_backlogs WHERE chain=$1 AND sender=$2 FOR UPDATE",
    )
    .bind(&chain).bind(&address).fetch_one(&mut *tx).await?;
    check_capacity(awaiting, outstanding, lane.max_outstanding_requests)?;
    let ceiling = intent
        .execution_fee_ceiling_wei
        .unwrap_or(lane.ceiling)
        .min(lane.ceiling);
    let id = uuid::Uuid::new_v4();
    sqlx::query("INSERT INTO intents(id,idem_key,chain,sender,body,fee_ceiling,cutoff_ms,call_limit)
        VALUES($1,$2,$3,$4,$5,$6,least($7, floor(extract(epoch from clock_timestamp())*1000)::bigint+$8::bigint),$9)
        ON CONFLICT (idem_key) DO NOTHING")
        .bind(id).bind(key).bind(chain).bind(address).bind(&body).bind(ceiling.to_string())
        .bind(intent.send_deadline_ms.unwrap_or(i64::MAX)).bind(i64::from(lane.send_window_ms)).bind(lane.max_broadcast_calls).execute(&mut *tx).await?;
    let row = sqlx::query(REPLAY).bind(key).fetch_one(&mut *tx).await?;
    let res = replay(&row, &body)?;
    tx.commit().await?;
    Ok(res)
}
/// An included receipt occupies observation capacity until the request reaches a terminal state.
fn check_capacity(awaiting: i64, outstanding: i64, limit: u32) -> Result<(), Error> {
    const MAX_AWAITING_INCLUSION: i64 = 4096;
    if awaiting >= MAX_AWAITING_INCLUSION {
        return Err(Error::Client(
            http::StatusCode::TOO_MANY_REQUESTS,
            "lane capacity reached",
        ));
    }
    if outstanding >= i64::from(limit) {
        return Err(Error::Client(
            http::StatusCode::TOO_MANY_REQUESTS,
            "lane outstanding request limit reached",
        ));
    }
    Ok(())
}

async fn status(
    extract::State(s): extract::State<State>,
    extract::Path(id): extract::Path<uuid::Uuid>,
) -> Result<axum::Json<serde_json::Value>, Error> {
    let status = sqlx::query_scalar(
        "WITH request AS (
            SELECT i.*, l.frozen, l.lane_revision,
                   coalesce((l.checkpoint->>'nonce')::numeric,0) AS first_unconsumed,
                   nonce IS NOT NULL AND nonce < (l.checkpoint->>'nonce')::numeric AS nonce_consumed,
                   calls = call_limit AS budget_exhausted,
                   cutoff_ms <= extract(epoch FROM statement_timestamp()) * 1000 AS deadline_elapsed
            FROM intents i JOIN sender_lanes l USING (chain, sender)
            WHERE i.id = $1
        )
        SELECT to_jsonb(status) FROM (
            SELECT id, body->'network' AS network, chain AS chain_id, sender, stage,
                   CASE WHEN stage <> 'tracking' THEN reason
                        WHEN nonce_consumed THEN 'finalized_nonce_consumed'
                        WHEN budget_exhausted THEN 'attempt_budget_exhausted'
                        WHEN deadline_elapsed THEN 'send_deadline_elapsed'
                        ELSE reason END AS reason,
                   revision + lane_revision AS revision, lane_revision, nonce::text AS nonce,
                   blocked_by_nonce, blocker_reason, blocker_age_ms, blocker_remaining_calls,
                   json_array(hash ABSENT ON NULL) AS attempt_hashes,
                   calls AS broadcast_calls, call_limit AS broadcast_call_limit, cutoff_ms AS send_deadline_ms,
                   stage IN ('accepted', 'signed', 'tracking')
                       AND NOT (frozen OR nonce_consumed OR budget_exhausted OR deadline_elapsed) AS active_sends,
                   frozen AS lane_frozen, canonicality, finality, receipt,
                   ARRAY(SELECT evidence - 'source' FROM observations
                         WHERE request_id = request.id ORDER BY seq) AS history
            FROM request
            LEFT JOIN LATERAL (
                SELECT p.nonce::text AS blocked_by_nonce,
                       CASE WHEN p.calls = p.call_limit THEN 'attempt_budget_exhausted'
                            WHEN p.cutoff_ms <= extract(epoch FROM statement_timestamp()) * 1000 THEN 'send_deadline_elapsed'
                            WHEN p.stage = 'signed' THEN coalesce(p.reason,'awaiting_first_claim')
                            ELSE p.reason END AS blocker_reason,
                       CASE WHEN p.admitted_at IS NOT NULL THEN
                           greatest(0, floor(extract(epoch FROM statement_timestamp()-p.admitted_at)*1000))::bigint
                       END AS blocker_age_ms,
                       CASE WHEN p.cutoff_ms <= extract(epoch FROM statement_timestamp()) * 1000 THEN 0
                            ELSE p.call_limit-p.calls END AS blocker_remaining_calls
                FROM intents p
                WHERE request.stage IN ('accepted','signed','tracking')
                  AND (p.chain,p.sender) = (request.chain,request.sender)
                  AND p.owned AND p.stage IN ('signed','tracking')
                  AND p.nonce >= request.first_unconsumed AND (request.nonce IS NULL OR p.nonce < request.nonce)
                ORDER BY p.nonce LIMIT 1
            ) blocker ON true
        ) AS status",
    )
    .bind(id)
    .fetch_optional(s.pool())
    .await?
    .ok_or(Error::Client(http::StatusCode::NOT_FOUND, "unknown request"))?;
    Ok(axum::Json(status))
}

/// Exercise admission limits without a database or a live sender.
#[cfg(test)]
mod tests {
    /// Boundary lengths and duplicate fields must be handled before a key can own an intent.
    #[test]
    fn exactly_one_valid_idempotency_key_is_required() -> eyre::Result<()> {
        use axum::http;

        let mut headers = http::HeaderMap::new();
        assert!(super::idempotency_key(&headers).is_err());
        for value in ["", &"a".repeat(129), "é"] {
            headers.insert(
                "Idempotency-Key",
                http::HeaderValue::from_bytes(value.as_bytes())?,
            );
            assert!(super::idempotency_key(&headers).is_err());
        }
        for value in ["a", &"b".repeat(128)] {
            headers.insert("Idempotency-Key", value.parse()?);
            assert_eq!(super::idempotency_key(&headers)?, value);
            headers.append("idempotency-key", value.parse()?);
            assert!(super::idempotency_key(&headers).is_err());
        }
        Ok(())
    }

    /// Inclusion frees a send slot while the outstanding limit still bounds observation work.
    #[test]
    fn send_and_observation_limits_are_independent() {
        assert!(super::check_capacity(0, 4096, 131_072).is_ok());
        assert!(super::check_capacity(4095, 131_071, 131_072).is_ok());
        for (awaiting, total, limit) in [(4096, 4096, 131_072), (0, 131_072, 131_072), (0, 2, 2)] {
            assert!(matches!(
                super::check_capacity(awaiting, total, limit),
                Err(super::Error::Client(
                    axum::http::StatusCode::TOO_MANY_REQUESTS,
                    _
                ))
            ));
        }
    }
}
