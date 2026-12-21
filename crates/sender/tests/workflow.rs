//! End-to-end acceptance using loopback scripted nodes and an isolated PostgreSQL schema.
use alloy::consensus::Transaction;
use alloy::consensus::transaction::SignerRecoverable;
use alloy::eips::eip2718::Decodable2718;
use alloy::{consensus, primitives};
use axum::{body, extract, http, routing};
use eyre::{OptionExt, WrapErr};
use serde_json::{Value, json};
use std::{collections, sync};
use tower::ServiceExt;
use transaction_sender::{api, config, worker};

const KEY_A: &str = "0000000000000000000000000000000000000000000000000000000000000001";
const KEY_B: &str = "0000000000000000000000000000000000000000000000000000000000000002";
fn address(key: &str) -> eyre::Result<primitives::Address> {
    Ok(primitives::Address::from_secp256k1_secret_key(
        &key.parse()?,
    ))
}
fn block_id(chain: u64, height: u64, branch: u64) -> primitives::B256 {
    primitives::keccak256(
        [
            chain.to_be_bytes(),
            height.to_be_bytes(),
            branch.to_be_bytes(),
        ]
        .concat(),
    )
}
#[derive(Clone)]
struct Node {
    balance_wei: u64,
    chain: u64,
    height: u64,
    finalized: u64,
    branch: u64,
    branched_at: u64,
    lost_reply: bool,
    hide_receipts: bool,
    revert: bool,
    sends: Vec<primitives::Bytes>,
    pool: collections::BTreeMap<(primitives::Address, u64), primitives::B256>,
    mined: Vec<(u64, primitives::Address, u64, primitives::B256)>,
    dispatched: sync::Arc<tokio::sync::Notify>,
}
impl Node {
    fn new(chain: u64) -> Self {
        Self {
            balance_wei: 1_000_000_000_000_000_000,
            chain,
            height: 1,
            finalized: 1,
            branch: 0,
            branched_at: u64::MAX,
            lost_reply: true,
            hide_receipts: false,
            revert: false,
            sends: vec![],
            pool: Default::default(),
            mined: vec![],
            dispatched: Default::default(),
        }
    }
    fn hash(&self, n: u64) -> primitives::B256 {
        block_id(
            self.chain,
            n,
            if n >= self.branched_at {
                self.branch
            } else {
                0
            },
        )
    }
    fn block(&self, n: u64) -> Value {
        json!({"number":format!("{n:#x}"),"hash":self.hash(n),
        "parentHash":self.hash(n.saturating_sub(1)),"baseFeePerGas":"0x5",
        "transactions":self.mined.iter().filter(|(h,..)|*h==n).map(|t|t.3).collect::<Vec<_>>()})
    }
    fn mine(&mut self) {
        self.height += 1;
        for ((addr, n), hash) in std::mem::take(&mut self.pool) {
            self.mined.push((self.height, addr, n, hash));
        }
    }
    fn lookup(&self, val: &Value) -> Option<u64> {
        (0..=self.height).find(|n| json!(self.hash(*n)) == *val)
    }
    fn execute(&mut self, req: &Value) -> eyre::Result<Value> {
        let p = &req["params"];
        Ok(match req["method"].as_str() {
            Some("eth_chainId") => json!(format!("{:#x}", self.chain)),
            Some("eth_getBlockByNumber") => self.block(if p[0] == "finalized" {
                self.finalized
            } else {
                self.height
            }),
            Some("eth_getBlockByHash") => self.lookup(&p[0]).map_or(Value::Null, |n| self.block(n)),
            Some("eth_getBalance") => json!(format!("{:#x}", self.balance_wei)),
            Some("eth_getTransactionCount") => {
                let addr: primitives::Address = serde_json::from_value(p[0].clone())?;
                let pending = p[1] == "pending";
                let height = if pending {
                    self.height
                } else {
                    self.lookup(&p[1]["blockHash"])
                        .ok_or_eyre("unknown balance checkpoint")?
                };
                let mut next = self
                    .mined
                    .iter()
                    .filter(|(h, a, ..)| *h <= height && *a == addr)
                    .map(|t| t.2 + 1)
                    .max()
                    .unwrap_or(0);
                if pending {
                    while self.pool.contains_key(&(addr, next)) {
                        next += 1;
                    }
                }
                json!(format!("{next:#x}"))
            }
            Some("eth_estimateGas") => json!("0x5208"),
            Some("eth_maxPriorityFeePerGas") => json!("0x2"),
            Some("eth_sendRawTransaction") => {
                let raw: primitives::Bytes = serde_json::from_value(p[0].clone())?;
                let tx = consensus::TxEnvelope::decode_2718(&mut raw.as_ref())?;
                eyre::ensure!(tx.chain_id() == Some(self.chain), "wrong signed chain");
                let hash = primitives::keccak256(&raw);
                let signer = tx.recover_signer()?;
                self.sends.push(raw);
                self.dispatched.notify_one();
                let old = self.pool.insert((signer, tx.nonce()), hash);
                eyre::ensure!(old.is_none_or(|h| h == hash), "unexpected fee replacement");
                json!(hash)
            }
            Some("eth_getTransactionReceipt") => {
                let hash: primitives::B256 = serde_json::from_value(p[0].clone())?;
                if self.hide_receipts {
                    return Ok(Value::Null);
                }
                let Some((height, addr, _, _)) = self.mined.iter().find(|t| t.3 == hash) else {
                    return Ok(Value::Null);
                };
                let index = self
                    .mined
                    .iter()
                    .filter(|t| t.0 == *height)
                    .position(|t| t.3 == hash)
                    .ok_or_eyre("missing index")?;
                json!({"transactionHash":hash,"blockHash":self.hash(*height),"blockNumber":format!("{height:#x}"),
                    "status":if self.revert{"0x0"}else{"0x1"},"from":addr,"to":primitives::Address::ZERO,
                    "transactionIndex":format!("{index:#x}"),"gasUsed":"0x5208","cumulativeGasUsed":format!("{:#x}",(index+1)*21000),
                    "effectiveGasPrice":"0x7","logs":[],"providerDiagnostic":"private-fixture-extension"})
            }
            _ => eyre::bail!("unexpected RPC method"),
        })
    }
}
type Shared = sync::Arc<sync::Mutex<Node>>;
async fn rpc(
    extract::State(node): extract::State<Shared>,
    axum::Json(req): axum::Json<Value>,
) -> (http::StatusCode, axum::Json<Value>) {
    let mut node = node.lock().expect("fixture lock should be healthy");
    let result = node.execute(&req).expect("fixture should accept valid RPC");
    if req["method"] == "eth_sendRawTransaction" && std::mem::take(&mut node.lost_reply) {
        return (http::StatusCode::BAD_GATEWAY, axum::Json(Value::Null));
    }
    (
        http::StatusCode::OK,
        axum::Json(json!({"jsonrpc":"2.0","id":1,"result":result})),
    )
}
async fn serve(
    chain: u64,
) -> eyre::Result<(Shared, String, tokio::task::JoinHandle<std::io::Result<()>>)> {
    let node = sync::Arc::new(sync::Mutex::new(Node::new(chain)));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let router = axum::Router::new()
        .route("/", routing::post(rpc))
        .with_state(node.clone());
    Ok((
        node,
        url,
        tokio::spawn(axum::serve(listener, router).into_future()),
    ))
}
async fn request(
    app: &axum::Router,
    method: http::Method,
    path: &str,
    key: &str,
    data: Value,
) -> eyre::Result<(u16, Value)> {
    let req = http::Request::builder()
        .method(method)
        .uri(path)
        .header("Idempotency-Key", key)
        .header("Content-Type", "application/json")
        .body(body::Body::from(data.to_string()))?;
    let res = app.clone().oneshot(req).await?;
    let status = res.status().as_u16();
    let bytes = body::to_bytes(res.into_body(), 1024 * 1024).await?;
    Ok((
        status,
        serde_json::from_slice(&bytes).unwrap_or_else(|_| json!(String::from_utf8_lossy(&bytes))),
    ))
}
fn intent(network: &str, sender: primitives::Address) -> Value {
    json!({"network":network,"sender":sender,"to":primitives::Address::ZERO,"data":"0x","value":"1"})
}
async fn post(app: &axum::Router, key: &str, data: Value) -> eyre::Result<String> {
    let (code, body) = request(app, http::Method::POST, "/transactions", key, data).await?;
    eyre::ensure!(code == 202, "POST returned {code} {body}");
    Ok(format!(
        "/transactions/{}",
        body["id"].as_str().ok_or_eyre("missing ID")?
    ))
}
async fn get(app: &axum::Router, path: &str) -> eyre::Result<Value> {
    let (code, body) = request(app, http::Method::GET, path, "", Value::Null).await?;
    eyre::ensure!(code == 200, "GET returned {code} {body}");
    Ok(body)
}
fn local_url() -> eyre::Result<String> {
    let url = std::env::var("TEST_DATABASE_URL").wrap_err(
        "set TEST_DATABASE_URL to a disposable loopback PostgreSQL database ending in _test",
    )?;
    let parsed = reqwest::Url::parse(&url)?;
    eyre::ensure!(
        matches!(parsed.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"))
            && parsed.path().ends_with("_test"),
        "expected loopback test DB"
    );
    Ok(url)
}
async fn open(url: &str, schema: &str) -> eyre::Result<sqlx::PgPool> {
    let search = format!("SET search_path TO {schema}");
    Ok(sqlx::postgres::PgPoolOptions::new()
        .after_connect(move |c, _| {
            let search = search.clone();
            Box::pin(async move {
                sqlx::query(&search).execute(c).await?;
                Ok(())
            })
        })
        .connect(url)
        .await?)
}

#[tokio::test]
async fn durable_two_network_workflow() -> eyre::Result<()> {
    let url = local_url()?;
    let schema = format!("fixture_{}", uuid::Uuid::new_v4().simple());
    let admin = sqlx::PgPool::connect(&url).await?;
    sqlx::query(&format!("CREATE SCHEMA {schema}"))
        .execute(&admin)
        .await?;
    let pool = open(&url, &schema).await?;
    let migration = include_str!("../../../db/migrations/20261221154952_create_sender.sql");
    let (up, _) = migration
        .split_once("-- migrate:down")
        .ok_or_eyre("invalid migration")?;
    sqlx::raw_sql(up).execute(&pool).await?;
    let (slow, slow_url, slow_task) = serve(31337).await?;
    let (fast, fast_url, fast_task) = serve(31338).await?;
    let a = address(KEY_A)?;
    let b = address(KEY_B)?;
    let profiles=json!(["slow","fast"].into_iter().enumerate().map(|(i,name)|json!({
        "name":name,"chain_id":31337+i,"rpc_env":name,"finality":"finalized_head","retry_heads":if i==0{2}else{12},
        "surcharge_estimate_wei":if i==0{"0"}else{"101"},
        "senders":[{"address":a,"key_env":"A","fee_ceiling_wei":if i==0{"3000000000000000"}else{"300000000000000"}},
                   {"address":b,"key_env":"B","fee_ceiling_wei":"300000000000000"}]
    })).collect::<Vec<_>>()).to_string();
    let load = || {
        config::lanes(&profiles, |k| match k {
            "slow" => Some(slow_url.clone()),
            "fast" => Some(fast_url.clone()),
            "A" => Some(KEY_A.into()),
            "B" => Some(KEY_B.into()),
            _ => None,
        })
    };
    let lanes = load()?;
    let app = api::router(pool.clone(), lanes.clone()).await?;

    let (lost, duplicate) = tokio::try_join!(
        post(&app, "fill", intent("slow", a)),
        post(&app, "fill", intent("slow", a))
    )?;
    assert_eq!(lost, duplicate);
    slow.lock().expect("healthy fixture").chain = 31338;
    assert!(worker::send_once(&pool, &lanes[0]).await.is_err());
    assert!(slow.lock().expect("healthy fixture").sends.is_empty());
    slow.lock().expect("healthy fixture").chain = 31337;
    let mut edited = intent("slow", a);
    edited["value"] = json!("2");
    assert_eq!(
        request(&app, http::Method::POST, "/transactions", "fill", edited)
            .await?
            .0,
        409
    );
    worker::send_once(&pool, &lanes[0]).await?;
    assert_eq!(
        get(&app, &lost).await?["reason"],
        "dispatch_outcome_unknown"
    );
    drop(app);
    drop(lanes);
    pool.close().await;

    // Reconstruct API, workers and connections with only durable state after both replies were lost.
    let pool = open(&url, &schema).await?;
    let lanes = load()?;
    let app = api::router(pool.clone(), lanes.clone()).await?;
    assert_eq!(post(&app, "fill", intent("slow", a)).await?, lost);
    slow.lock().expect("healthy fixture").height += 2;
    worker::send_once(&pool, &lanes[0]).await?;
    {
        let n = slow.lock().expect("healthy fixture");
        assert_eq!(n.sends.len(), 2);
        assert_eq!(n.sends[0], n.sends[1]);
        assert_eq!(n.pool.len(), 1);
    }
    let second = post(&app, "next", intent("slow", a)).await?;
    let other = post(&app, "other", intent("slow", b)).await?;
    let fast1 = post(&app, "fast1", intent("fast", a)).await?;
    let fast2 = post(&app, "fast2", intent("fast", a)).await?;
    tokio::try_join!(
        worker::send_once(&pool, &lanes[0]),
        worker::send_once(&pool, &lanes[1]),
        worker::send_once(&pool, &lanes[2])
    )?;
    for n in [&slow, &fast] {
        n.lock().expect("healthy fixture").mine();
    }
    assert_eq!(slow.lock().expect("healthy fixture").mined.len(), 3);
    assert_eq!(fast.lock().expect("healthy fixture").mined.len(), 2);
    for l in &lanes {
        worker::observe_once(&pool, l).await?;
    }
    for path in [&lost, &second, &other, &fast1, &fast2] {
        assert_eq!(get(&app, path).await?["stage"], "included");
    }
    assert_eq!(get(&app, &lost).await?["nonce"], "0");
    assert_eq!(get(&app, &second).await?["nonce"], "1");
    assert_eq!(get(&app, &other).await?["nonce"], "0");

    // An RPC null cannot undo the receipt. A different canonical block at its height can.
    slow.lock().expect("healthy fixture").hide_receipts = true;
    worker::observe_once(&pool, &lanes[0]).await?;
    assert_eq!(get(&app, &lost).await?["stage"], "included");
    {
        let mut n = slow.lock().expect("healthy fixture");
        n.branch = 1;
        n.branched_at = n.height;
        n.mined.clear();
    }
    worker::observe_once(&pool, &lanes[0]).await?;
    let orphan = get(&app, &lost).await?;
    assert_eq!(orphan["canonicality"], "orphaned");
    assert_eq!(orphan["receipt"], Value::Null);
    {
        let mut n = slow.lock().expect("healthy fixture");
        n.height += 2;
        n.hide_receipts = false;
        n.revert = true;
    }
    worker::send_once(&pool, &lanes[0]).await?;
    {
        let mut n = slow.lock().expect("healthy fixture");
        n.mine();
        n.finalized = n.height;
    }
    {
        let mut n = fast.lock().expect("healthy fixture");
        n.finalized = n.height;
    }
    worker::observe_once(&pool, &lanes[0]).await?;
    worker::observe_once(&pool, &lanes[2]).await?;
    let final_result = get(&app, &lost).await?;
    assert_eq!(final_result["finality"], "finalized");
    assert!(
        !final_result
            .to_string()
            .contains("private-fixture-extension")
    );
    assert_eq!(final_result["receipt"]["status"], "0x0");
    assert_eq!(get(&app, &fast1).await?["receipt"]["status"], "0x1");
    assert_eq!(get(&app, &fast2).await?["finality"], "finalized");
    assert!(
        final_result["history"]
            .as_array()
            .ok_or_eyre("expected evidence")?
            .iter()
            .filter(|v| v.get("receipt").is_some())
            .count()
            == 2
    );
    let mut expired = intent("fast", b);
    expired["send_deadline_ms"] = json!(0);
    let expired = post(&app, "expired", expired).await?;
    worker::send_once(&pool, &lanes[3]).await?;
    assert_eq!(
        get(&app, &expired).await?["stage"],
        "expired_before_broadcast"
    );
    let mut capped = intent("fast", b);
    capped["execution_fee_ceiling_wei"] = json!("1");
    let capped = post(&app, "capped", capped).await?;
    worker::send_once(&pool, &lanes[3]).await?;
    assert_eq!(get(&app, &capped).await?["stage"], "refused");
    let stuck = post(&app, "never", intent("fast", b)).await?;
    for _ in 0..6 {
        worker::send_once(&pool, &lanes[3]).await?;
        fast.lock().expect("healthy fixture").height += 12;
    }
    let status = get(&app, &stuck).await?;
    assert_eq!(status["stage"], "tracking");
    assert_eq!(status["active_sends"], false);
    assert_eq!(status["broadcast_calls"], 4);
    assert_eq!(status["receipt"], Value::Null);
    {
        let mut n = fast.lock().expect("healthy fixture");
        n.mine();
        n.finalized = n.height;
    }
    worker::observe_once(&pool, &lanes[3]).await?;
    assert_eq!(get(&app, &stuck).await?["stage"], "final");

    // At this finalized checkpoint a single wei prevents two concurrent native holds.
    // 25,200 gas * 12 wei/gas + 1 wei value + ceil(101 * 1.25) wei surcharge.
    let one_hold = 302_528;
    fast.lock().expect("healthy fixture").balance_wei = 2 * one_hold - 1;
    let first = post(&app, "hold_a", intent("fast", b)).await?;
    let second = post(&app, "hold_b", intent("fast", b)).await?;
    worker::send_once(&pool, &lanes[3]).await?;
    let (a_hold, b_hold) = tokio::try_join!(get(&app, &first), get(&app, &second))?;
    let waiting = if a_hold["stage"] == "accepted" {
        assert_eq!(b_hold["stage"], "tracking");
        first
    } else {
        assert_eq!(a_hold["stage"], "tracking");
        second
    };
    assert_eq!(
        get(&app, &waiting).await?["reason"],
        "waiting_for_native_funds"
    );
    fast.lock().expect("healthy fixture").mine();
    worker::observe_once(&pool, &lanes[3]).await?;
    worker::send_once(&pool, &lanes[3]).await?;
    assert_eq!(get(&app, &waiting).await?["broadcast_calls"], 0);
    {
        let mut n = fast.lock().expect("healthy fixture");
        n.finalized = n.height;
        n.balance_wei -= 147_001;
    }
    worker::observe_once(&pool, &lanes[3]).await?;
    worker::send_once(&pool, &lanes[3]).await?;
    assert_eq!(get(&app, &waiting).await?["broadcast_calls"], 1);

    {
        let mut n = slow.lock().expect("healthy fixture");
        n.branched_at = n.finalized;
        n.branch = 2;
    }
    worker::observe_once(&pool, &lanes[0]).await?;
    let disputed = get(&app, &lost).await?;
    assert_eq!(disputed["stage"], "disputed");
    assert_eq!(disputed["lane_frozen"], true);
    assert_eq!(get(&app, &waiting).await?["lane_frozen"], false);
    slow_task.abort();
    fast_task.abort();
    pool.close().await;
    sqlx::query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&admin)
        .await?;
    Ok(())
}

/// Wait for the process to confirm its listener has bound before making the first request.
async fn start(
    db: &str,
    profile: &str,
    rpc: &str,
) -> eyre::Result<(tokio::process::Child, String)> {
    use tokio::io::AsyncBufReadExt;
    let socket = std::net::TcpListener::bind("127.0.0.1:0")?;
    let addr = socket.local_addr()?;
    drop(socket);
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_transaction-sender"))
        .env_clear()
        .env("DATABASE_URL", db)
        .env("SENDER_LISTEN", addr.to_string())
        .env("SENDER_NETWORKS", profile)
        .env("FIXTURE_KEY", KEY_A)
        .env("FIXTURE_RPC", rpc)
        .stdout(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut reader = tokio::io::BufReader::new(child.stdout.take().ok_or_eyre("child stdout")?);
    let mut line = String::new();
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        reader.read_line(&mut line),
    )
    .await??;
    eyre::ensure!(
        line.contains("sender.listening"),
        "sender failed to listen: {line}"
    );
    child.stdout = Some(reader.into_inner());
    Ok((child, format!("http://{addr}/transactions")))
}

#[tokio::test]
async fn kill_and_restart_after_ambiguous_dispatch() -> eyre::Result<()> {
    let url = local_url()?;
    let schema = format!("fixture_{}", uuid::Uuid::new_v4().simple());
    let admin = sqlx::PgPool::connect(&url).await?;
    sqlx::query(&format!("CREATE SCHEMA {schema}"))
        .execute(&admin)
        .await?;
    let pool = open(&url, &schema).await?;
    let (up, _) = include_str!("../../../db/migrations/20261221154952_create_sender.sql")
        .split_once("-- migrate:down")
        .ok_or_eyre("migration")?;
    sqlx::raw_sql(up).execute(&pool).await?;
    let mut db = reqwest::Url::parse(&url)?;
    db.query_pairs_mut()
        .append_pair("options", &format!("-c search_path={schema}"));
    let (node, rpc_url, server) = serve(31337).await?;
    let notify = node.lock().expect("healthy fixture").dispatched.clone();
    let a = address(KEY_A)?;
    let profile=json!([{"name":"slow","chain_id":31337,"rpc_env":"FIXTURE_RPC","retry_heads":2,"finality":"finalized_head",
        "senders":[{"address":a,"key_env":"FIXTURE_KEY","fee_ceiling_wei":"3000000000000000"}]}]).to_string();
    let client = reqwest::Client::new();
    let (mut child, url) = start(db.as_str(), &profile, &rpc_url).await?;
    let send = |url: String, key: &str| {
        client
            .post(url)
            .header("Idempotency-Key", key)
            .json(&intent("slow", a))
            .send()
    };

    // Deliberately discard the HTTP result. The node records the bytes and drops its RPC acknowledgement.
    send(url, "lost").await?.error_for_status()?;
    tokio::time::timeout(std::time::Duration::from_secs(10), notify.notified()).await?;
    child.kill().await?;
    node.lock().expect("healthy fixture").height += 2;
    let (mut child, url) = start(db.as_str(), &profile, &rpc_url).await?;
    let replay: Value = send(url.clone(), "lost")
        .await?
        .error_for_status()?
        .json()
        .await?;
    tokio::time::timeout(std::time::Duration::from_secs(10), notify.notified()).await?;
    {
        let mut n = node.lock().expect("healthy fixture");
        assert_eq!(n.sends.len(), 2);
        assert_eq!(n.sends[0], n.sends[1]);
        n.mine();
        n.finalized = n.height;
    }
    let id = replay["id"].as_str().ok_or_eyre("missing replay ID")?;
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let view: Value = client
                .get(format!("{url}/{id}"))
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            if view["stage"] == "final" {
                assert_eq!(view["nonce"], "0");
                assert_eq!(view["broadcast_calls"], 2);
                break Ok::<(), eyre::Report>(());
            }
            tokio::task::yield_now().await;
        }
    })
    .await??;

    // Block the next claim inside PostgreSQL after the envelope commit. Crash before that claim can commit.
    let mut gate = pool.begin().await?;
    let gate_id = 171209314_i64;
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(gate_id)
        .execute(&mut *gate)
        .await?;
    sqlx::raw_sql("CREATE FUNCTION fixture_wait() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN PERFORM pg_advisory_xact_lock(171209314); RETURN NEW; END $$;
        CREATE TRIGGER fixture_wait BEFORE UPDATE OF calls ON intents FOR EACH ROW EXECUTE FUNCTION fixture_wait()").execute(&pool).await?;
    let never: Value = send(url, "never_sent")
        .await?
        .error_for_status()?
        .json()
        .await?;
    tokio::time::timeout(std::time::Duration::from_secs(10),async{
        loop{
            let blocked:bool=sqlx::query_scalar("SELECT EXISTS(SELECT FROM pg_locks WHERE locktype='advisory' AND objid=171209314 AND NOT granted)").fetch_one(&pool).await?;
            if blocked{break Ok::<(),sqlx::Error>(())}
        }
    }).await??;
    child.kill().await?;
    gate.rollback().await?;
    sqlx::query("DROP TRIGGER fixture_wait ON intents")
        .execute(&pool)
        .await?;
    sqlx::query("UPDATE intents SET cutoff_ms=0 WHERE idem_key='never_sent' AND calls=0")
        .execute(&pool)
        .await?;
    let (mut child, url) = start(db.as_str(), &profile, &rpc_url).await?;
    let next: Value = send(url.clone(), "reclaim")
        .await?
        .error_for_status()?
        .json()
        .await?;
    tokio::time::timeout(std::time::Duration::from_secs(10), notify.notified()).await?;
    for (record, expected) in [(&never, "expired_before_broadcast"), (&next, "tracking")] {
        let id = record["id"].as_str().ok_or_eyre("missing request ID")?;
        let view: Value = client
            .get(format!("{url}/{id}"))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(view["stage"], expected);
        assert_eq!(view["nonce"], "1");
        assert_eq!(view["broadcast_calls"], i64::from(expected == "tracking"));
    }
    assert_eq!(node.lock().expect("healthy fixture").sends.len(), 3);
    child.kill().await?;
    server.abort();
    pool.close().await;
    sqlx::query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&admin)
        .await?;
    Ok(())
}
