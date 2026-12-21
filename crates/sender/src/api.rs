//! The solver admits immutable transactions and retrieves the sender's current evidence.
use crate::{config, model};
use axum::response::IntoResponse;
use axum::{extract, http, response, routing};
use serde_json::json;
use sqlx::Row;
use std::{collections, sync};

#[derive(Clone)]
struct State {
    pool: sqlx::PgPool,
    lanes: sync::Arc<Vec<config::Lane>>,
}

/// Create the HTTP routes. Register the configured lanes before serving requests.
pub async fn router(pool: sqlx::PgPool, lanes: Vec<config::Lane>) -> eyre::Result<axum::Router> {
    let configured: collections::HashSet<_> = lanes
        .iter()
        .map(|lane| (lane.chain.to_string(), lane.address.to_string()))
        .collect();
    let required = sqlx::query_as::<_, (String, String)>(
        "SELECT chain,sender FROM sender_lanes l WHERE EXISTS (
            SELECT FROM intents i WHERE (i.chain,i.sender)=(l.chain,l.sender)
            AND i.stage NOT IN ('expired_before_broadcast','refused')) ORDER BY chain,sender",
    )
    .fetch_all(&pool)
    .await?;
    for lane in required {
        eyre::ensure!(
            configured.contains(&lane),
            "restore required sender lane for chain {} sender {}",
            lane.0,
            lane.1
        );
    }
    crate::store::verify_saved_receipts(&pool).await?;
    for lane in &lanes {
        sqlx::query("INSERT INTO sender_lanes(chain,sender) VALUES($1,$2) ON CONFLICT DO NOTHING")
            .bind(lane.chain.to_string())
            .bind(lane.address.to_string())
            .execute(&pool)
            .await?;
    }
    Ok(axum::Router::new()
        .route("/transactions", routing::post(admit))
        .route("/transactions/{id}", routing::get(status))
        .layer(extract::DefaultBodyLimit::max(256 * 1024))
        .with_state(State {
            pool,
            lanes: sync::Arc::new(lanes),
        }))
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
async fn admit(
    extract::State(state): extract::State<State>,
    headers: http::HeaderMap,
    axum::Json(intent): axum::Json<model::Intent>,
) -> Result<response::Response, Error> {
    let key = headers
        .get("Idempotency-Key")
        .and_then(|v| v.to_str().ok())
        .filter(|v| !v.is_empty() && v.len() <= 128)
        .ok_or(Error::Client(
            http::StatusCode::BAD_REQUEST,
            "expected Idempotency-Key (1 to 128 characters)",
        ))?;
    let body = serde_json::to_value(&intent)?;
    let mut tx = state.pool.begin().await?;
    const REPLAY: &str = "SELECT id,body FROM intents WHERE idem_key=$1";
    if let Some(row) = sqlx::query(REPLAY)
        .bind(key)
        .fetch_optional(&mut *tx)
        .await?
    {
        return replay(&row, &body);
    }
    let lane = state
        .lanes
        .iter()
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
    let row=sqlx::query_scalar::<_,serde_json::Value>("SELECT jsonb_build_object(
        'id', id, 'network',body->'network','chain_id',chain,'sender',sender,'stage',stage,
        'reason',CASE WHEN stage='tracking' AND nonce<(l.checkpoint->>'nonce')::numeric THEN 'finalized_nonce_consumed'
            WHEN stage='tracking' AND calls=call_limit THEN 'attempt_budget_exhausted'
            WHEN stage='tracking' AND cutoff_ms<=floor(extract(epoch from clock_timestamp())*1000)::bigint THEN 'send_deadline_elapsed' ELSE reason END,
        'revision',i.revision+l.lane_revision,'lane_revision',l.lane_revision,'nonce',nonce::text,'attempt_hashes',CASE WHEN hash IS NULL THEN '[]'::jsonb ELSE jsonb_build_array(hash) END,
        'broadcast_calls',calls,'broadcast_call_limit',call_limit,'send_deadline_ms',cutoff_ms,'active_sends',stage IN ('accepted','signed','tracking') AND calls<call_limit AND NOT l.frozen
             AND (nonce IS NULL OR nonce >= (l.checkpoint->>'nonce')::numeric)
             AND cutoff_ms>floor(extract(epoch from clock_timestamp())*1000)::bigint,
        'lane_frozen',l.frozen,'canonicality',canonicality,'finality',finality,'receipt',receipt,
        'history',coalesce((SELECT jsonb_agg(evidence - 'source' ORDER BY seq) FROM observations WHERE request_id=i.id),'[]'::jsonb))
        FROM intents i JOIN sender_lanes l USING(chain,sender) WHERE id=$1")
        .bind(id).fetch_optional(&s.pool).await?.ok_or(Error::Client(http::StatusCode::NOT_FOUND,"unknown request"))?;
    Ok(axum::Json(row))
}

#[cfg(test)]
mod tests {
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
