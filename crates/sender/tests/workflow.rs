//! End-to-end acceptance using loopback scripted nodes and an isolated PostgreSQL schema.
#[path = "openapi/validation.rs"]
mod openapi;

use alloy::consensus::Transaction;
use alloy::consensus::transaction::SignerRecoverable;
use alloy::eips::eip2718::Decodable2718;
use alloy::{consensus, primitives};
use axum::{body, extract, http, routing};
use eyre::{OptionExt, WrapErr};
use serde_json::{Value, json};
use std::{collections, sync};
use tower::ServiceExt;
use transaction_sender::config;

/// Public fixture key for the primary sender on both simulated networks. Never fund it.
const KEY_A: &str = "0000000000000000000000000000000000000000000000000000000000000001";

/// A second public fixture key separates account-specific effects from chain-wide failures.
const KEY_B: &str = "0000000000000000000000000000000000000000000000000000000000000002";

/// Derive the expected sender from the fixture key used to sign each envelope.
fn address(key: &str) -> eyre::Result<primitives::Address> {
    Ok(primitives::Address::from_secp256k1_secret_key(
        &key.parse()?,
    ))
}

/// Give each fork a stable identity even when two heads share a height.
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

/// Pause a matching RPC until the test completes a competing operation, without timing sleeps.
#[derive(Clone)]
struct RpcGate {
    method: &'static str,
    /// Optionally restrict the pause to a single hash or tag in the first RPC parameter.
    argument: Option<Value>,
    /// Signal that the handler reached the controlled interleaving point.
    entered: sync::Arc<tokio::sync::Notify>,
    /// Resume the paused handler after the competing operation completes.
    release: sync::Arc<tokio::sync::Notify>,
}

/// Script one chain's heads, mempool, receipts and failures so tests control the order of evidence.
#[derive(Clone)]
struct Node {
    /// Report a conflicting transaction list while keeping the finalized hash unchanged.
    omit_finalized_transactions: bool,
    /// Return both a result and an error to exercise malformed estimate handling.
    ambiguous_estimate: bool,
    rpc_gate: Option<RpcGate>,
    estimate: u64,
    /// Contradict a stored nonce at a fixed hash without disturbing pending reads.
    pinned_nonce_offset: u64,
    /// Override the mined receipt to inject stale, partial or contradictory evidence.
    returned_receipt: Option<Value>,
    /// Count parent lookups to detect repeated walks of shared history.
    ancestor_reads: usize,
    /// Simulate a pruned ancestor without hiding its descendants.
    missing_parent: Option<u64>,
    gas_limits: collections::BTreeMap<u64, u64>,
    /// Change the base fee at one height to test effective-price checks.
    block_fee_override: Option<(u64, u128)>,
    balance_wei: u64,
    chain: u64,
    height: u64,
    finalized: u64,
    branch: u64,
    /// First height that uses the alternate branch identifier.
    branched_at: u64,
    /// Accept one send into the pool before returning a gateway error.
    lost_reply: bool,
    /// Return a successful null lookup even if the transaction has been mined.
    hide_receipts: bool,
    /// Return an HTTP failure to distinguish an outage from an empty lookup.
    receipt_unavailable: bool,
    balance_unavailable: bool,
    nonce_unavailable: bool,
    /// Count receipt probes separately from broadcast calls.
    receipt_reads: usize,
    revert: bool,
    /// Record every submitted envelope, including retries, for byte-for-byte comparison.
    sends: Vec<primitives::Bytes>,
    /// Keep at most one hash per sender and nonce to catch unauthorized replacements.
    pool: collections::BTreeMap<(primitives::Address, u64), primitives::B256>,
    /// Preserve inclusion order as (height, sender, nonce, hash) for receipt indices.
    mined: Vec<(u64, primitives::Address, u64, primitives::B256)>,
    /// Wake crash tests only after the fixture has recorded the signed bytes.
    dispatched: sync::Arc<tokio::sync::Notify>,
}
impl Node {
    /// Start with a funded head and lose the first acknowledgement to exercise ambiguous dispatch.
    fn new(chain: u64) -> Self {
        Self {
            omit_finalized_transactions: false,
            ambiguous_estimate: false,
            estimate: 21_000,
            rpc_gate: None,
            pinned_nonce_offset: 0,
            returned_receipt: None,
            ancestor_reads: 0,
            missing_parent: None,
            gas_limits: Default::default(),
            block_fee_override: None,
            balance_wei: 1_000_000_000_000_000_000,
            chain,
            height: 1,
            finalized: 1,
            branch: 0,
            branched_at: u64::MAX,
            lost_reply: true,
            hide_receipts: false,
            receipt_unavailable: false,
            balance_unavailable: false,
            nonce_unavailable: false,
            receipt_reads: 0,
            revert: false,
            sends: vec![],
            pool: Default::default(),
            mined: vec![],
            dispatched: Default::default(),
        }
    }

    /// Keep the shared prefix intact when a test switches branches at a chosen height.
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

    /// Build matching header, gas and transaction evidence for the selected branch.
    fn block(&self, n: u64) -> Value {
        let gas_limit = self.gas_limits.get(&n).copied().unwrap_or(2_000_000);
        let base_fee = self
            .block_fee_override
            .filter(|(height, _)| *height == n)
            .map_or(5, |(_, fee)| fee);
        json!({"number":format!("{n:#x}"),"hash":self.hash(n),
        "parentHash":self.hash(n.saturating_sub(1)),"baseFeePerGas":format!("{base_fee:#x}"),"gasLimit":format!("{gas_limit:#x}"),
        "gasUsed":format!("{:#x}", self.mined.iter().filter(|(h,..)| *h == n).count() * 21_000),
        "transactions":self.mined.iter().filter(|(h,..)|*h==n).map(|t|t.3).collect::<Vec<_>>()})
    }

    /// Apply a gas-limit change on a new head so earlier finalized blocks stay immutable.
    fn advance_with_gas_limit(&mut self, gas: u64) {
        self.height += 1;
        assert!(self.gas_limits.insert(self.height, gas).is_none());
    }

    /// Mine each sender's contiguous nonce prefix and retain higher nonces behind gaps.
    fn mine(&mut self) {
        self.height += 1;
        for ((addr, n), hash) in std::mem::take(&mut self.pool) {
            let next = self.mined_nonce(addr, self.height);
            if n == next {
                self.mined.push((self.height, addr, n, hash));
            } else if n > next {
                self.pool.insert((addr, n), hash);
            }
        }
    }

    /// Compute the next usable nonce at a specific checkpoint, excluding later blocks.
    fn mined_nonce(&self, addr: primitives::Address, height: u64) -> u64 {
        self.mined
            .iter()
            .filter(|(h, a, ..)| *h <= height && *a == addr)
            .map(|t| t.2 + 1)
            .max()
            .unwrap_or(0)
    }

    /// Resolve only hashes on the active branch so a reorg can invalidate a pinned read.
    fn lookup(&self, val: &Value) -> Option<u64> {
        (0..=self.height).find(|n| json!(self.hash(*n)) == *val)
    }

    /// Serve only expected RPC methods, checking the signed chain and recovering the signer for
    /// each send.
    fn execute(&mut self, req: &Value) -> eyre::Result<Value> {
        let p = &req["params"];
        Ok(match req["method"].as_str() {
            Some("eth_chainId") => json!(format!("{:#x}", self.chain)),
            Some("eth_getBlockByNumber") if p[0] == "finalized" => {
                let mut block = self.block(self.finalized);
                if self.omit_finalized_transactions {
                    block["transactions"] = json!([]);
                    block["gasUsed"] = json!("0x0");
                }
                block
            }
            Some("eth_getBlockByNumber") => self.block(self.height),
            Some("eth_getBlockByHash") => {
                self.ancestor_reads += 1;
                self.lookup(&p[0])
                    .filter(|n| Some(*n) != self.missing_parent)
                    .map_or(Value::Null, |n| self.block(n))
            }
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
                let mut next = self.mined_nonce(addr, height);
                if pending {
                    while self.pool.contains_key(&(addr, next)) {
                        next += 1;
                    }
                }
                if !pending {
                    next += self.pinned_nonce_offset;
                }
                json!(format!("{next:#x}"))
            }
            Some("eth_estimateGas") => json!(format!("{:#x}", self.estimate)),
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
                self.receipt_reads += 1;
                if let Some(r) = &self.returned_receipt {
                    return Ok(r.clone());
                }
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

/// Let the test change the same chain state that the loopback RPC handler observes.
type Shared = sync::Arc<sync::Mutex<Node>>;

/// Inject failures on either side of execution so an outage and a lost acknowledgement differ.
async fn rpc(
    extract::State(node): extract::State<Shared>,
    axum::Json(req): axum::Json<Value>,
) -> (http::StatusCode, axum::Json<Value>) {
    let gate = node.lock().expect("fixture lock").rpc_gate.clone();
    if let Some(gate) = gate
        && req["method"] == gate.method
        && gate
            .argument
            .as_ref()
            .is_none_or(|arg| req["params"][0] == *arg)
    {
        gate.entered.notify_one();
        gate.release.notified().await;
    }
    let mut node = node.lock().expect("fixture lock should be healthy");
    if (req["method"] == "eth_getTransactionReceipt" && node.receipt_unavailable)
        || (req["method"] == "eth_getBalance" && node.balance_unavailable)
        || (req["method"] == "eth_getTransactionCount" && node.nonce_unavailable)
    {
        return (
            http::StatusCode::SERVICE_UNAVAILABLE,
            axum::Json(Value::Null),
        );
    }
    let result = node.execute(&req).expect("fixture should accept valid RPC");
    if node.ambiguous_estimate && req["method"] == "eth_estimateGas" {
        return (
            http::StatusCode::OK,
            axum::Json(json!({"jsonrpc":"2.0","id":1,"result":result,
                "error":{"code":3,"message":"execution reverted"}})),
        );
    }
    if req["method"] == "eth_sendRawTransaction" && std::mem::take(&mut node.lost_reply) {
        return (http::StatusCode::BAD_GATEWAY, axum::Json(Value::Null));
    }
    (
        http::StatusCode::OK,
        axum::Json(json!({"jsonrpc":"2.0","id":1,"result":result})),
    )
}

/// Bind one scripted chain to an ephemeral loopback port and return control of its lifetime.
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

/// Exercise the router in process, decode its declared media type and verify admission links.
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
    let (parts, body) = res.into_parts();
    let bytes = body::to_bytes(body, 1024 * 1024).await?;
    let media = parts
        .headers
        .get(http::header::CONTENT_TYPE)
        .ok_or_eyre("missing content type")?
        .to_str()?;
    let value: Value = match media.split(';').next() {
        Some("application/json") => serde_json::from_slice(&bytes)?,
        Some("text/plain") => Value::String(std::str::from_utf8(&bytes)?.to_owned()),
        _ => eyre::bail!("unexpected content type {media}"),
    };
    if parts.status == http::StatusCode::ACCEPTED {
        let id = value["id"].as_str().ok_or_eyre("missing admission ID")?;
        assert_eq!(
            parts.headers[http::header::LOCATION].to_str()?,
            format!("/transactions/{id}")
        );
    }
    Ok((parts.status.as_u16(), value))
}

/// Build a minimal transfer that tests can vary without changing unrelated fields.
fn intent(network: &str, sender: primitives::Address) -> Value {
    json!({"network":network,"sender":sender,"to":primitives::Address::ZERO,"data":"0x","value":"1"})
}

/// Require durable admission and return the status path for retries and later observations.
async fn post(app: &axum::Router, key: &str, data: Value) -> eyre::Result<String> {
    let (code, body) = request(app, http::Method::POST, "/transactions", key, data).await?;
    eyre::ensure!(code == 202, "POST returned {code} {body}");
    Ok(format!(
        "/transactions/{}",
        body["id"].as_str().ok_or_eyre("missing ID")?
    ))
}

/// Read status through the public API so assertions reflect what the solver can see.
async fn get(app: &axum::Router, path: &str) -> eyre::Result<Value> {
    let (code, body) = request(app, http::Method::GET, path, "", Value::Null).await?;
    eyre::ensure!(code == 200, "GET returned {code} {body}");
    Ok(body)
}

/// Reject non-loopback URLs and databases lacking the test suffix before creating any schemas.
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

/// Pin every pooled connection to its test schema so concurrent workflows cannot share state.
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

/// Apply the real dbmate up sections inside this schema so parallel tests start from the same tables.
async fn migrate(pool: &sqlx::PgPool) -> eyre::Result<()> {
    for migration in [
        include_str!("../../../db/migrations/20261221154952_create_sender.sql"),
        include_str!("../../../db/migrations/20261221210246_track_lane_revision.sql"),
        include_str!("../../../db/migrations/20261221212102_pin_finalized_blocks.sql"),
        include_str!("../../../db/migrations/20261221212341_track_lane_backlog.sql"),
        include_str!("../../../db/migrations/20261221213618_share_finalized_history.sql"),
        include_str!("../../../db/migrations/20261221213846_index_receipt_polling.sql"),
        include_str!("../../../db/migrations/20261221221658_bound_nonce_reconciliation.sql"),
        include_str!("../../../db/migrations/20261221221719_track_retry_branch.sql"),
        include_str!("../../../db/migrations/20261221230354_track_admission_time.sql"),
        include_str!("../../../db/migrations/20261221230947_pin_block_contents.sql"),
    ] {
        let (up, _) = migration
            .split_once("-- migrate:down")
            .ok_or_eyre("invalid migration")?;
        sqlx::raw_sql(up).execute(pool).await?;
    }
    Ok(())
}

/// One isolated account, database schema and loopback node for targeted interleavings.
struct LaneFixture {
    rpc_url: String,
    pool: sqlx::PgPool,
    schema: String,
    max_calls: i32,
    lane: config::RestoredLane,
    app: axum::Router,
    node: Shared,
    server: tokio::task::JoinHandle<std::io::Result<()>>,
}
impl LaneFixture {
    /// Use the standard fixture fee policy when only the broadcast budget matters.
    fn configured_lane(rpc: &str, max_calls: i32) -> eyre::Result<config::ConfiguredLanes> {
        Self::lane_with_fees(rpc, max_calls, "3000000000000000", "0")
    }

    /// Vary authorization and surcharge independently across restarts without changing the signer.
    fn lane_with_fees(
        rpc: &str,
        max_calls: i32,
        ceiling: &str,
        surcharge: &str,
    ) -> eyre::Result<config::ConfiguredLanes> {
        let profile = json!([{"name":"slow","chain_id":31337,"rpc_env":"RPC","finality":"finalized_head",
            "retry_heads":2,"max_broadcast_calls":max_calls,"surcharge_estimate_wei":surcharge,
            "senders":[{"address":address(KEY_A)?,"key_env":"KEY","fee_ceiling_wei":ceiling}]}]);
        config::lanes(&profile.to_string(), |key| match key {
            "RPC" => Some(rpc.to_owned()),
            "KEY" => Some(KEY_A.to_owned()),
            _ => None,
        })
    }

    /// Run normal startup checks and expose the one restored lane for deterministic worker passes.
    async fn restore(
        pool: &sqlx::PgPool,
        profiles: config::ConfiguredLanes,
    ) -> eyre::Result<(axum::Router, config::RestoredLane)> {
        let (app, mut lanes) = profiles.restore(pool.clone()).await?.into_parts();
        assert_eq!(lanes.len(), 1);
        Ok((app, lanes.pop().ok_or_eyre("fixture requires one lane")?))
    }

    /// Rebuild the router from existing rows to check what a client sees immediately after restart.
    async fn reopen(&self) -> eyre::Result<axum::Router> {
        let profiles = Self::configured_lane(&self.rpc_url, self.max_calls)?;
        Ok(Self::restore(&self.pool, profiles).await?.0)
    }

    /// Migrate a fresh schema and attach one scripted node so each test owns its failure modes.
    async fn new(max_calls: i32) -> eyre::Result<Self> {
        let url = local_url()?;
        let schema = format!("fixture_{}", uuid::Uuid::new_v4().simple());
        let admin = sqlx::PgPool::connect(&url).await?;
        sqlx::query(&format!("CREATE SCHEMA {schema}"))
            .execute(&admin)
            .await?;
        admin.close().await;
        let pool = open(&url, &schema).await?;
        migrate(&pool).await?;
        let (node, rpc, server) = serve(31337).await?;
        let profiles = Self::configured_lane(&rpc, max_calls)?;
        let (app, lane) = Self::restore(&pool, profiles).await?;
        Ok(Self {
            rpc_url: rpc,
            max_calls,
            pool,
            schema,
            lane,
            app,
            node,
            server,
        })
    }

    /// Stop the node and remove only this test's schema before closing its connections.
    async fn close(self) -> eyre::Result<()> {
        self.server.abort();
        sqlx::query(&format!("DROP SCHEMA {} CASCADE", self.schema))
            .execute(&self.pool)
            .await?;
        self.pool.close().await;
        Ok(())
    }
}

/// Guard the miner itself so it cannot hide a nonce gap or block an unrelated sender.
#[test]
fn miner_keeps_gapped_nonces_queued_per_sender() -> eyre::Result<()> {
    let mut node = Node::new(31337);
    let (a, b) = (address(KEY_A)?, address(KEY_B)?);
    let hash = primitives::B256::ZERO;
    node.pool.extend([((a, 1), hash), ((b, 0), hash)]);
    node.mine();
    assert_eq!(node.mined, [(2, b, 0, hash)]);
    assert!(node.pool.contains_key(&(a, 1)));

    node.pool.insert((a, 0), hash);
    node.mine();
    assert_eq!(node.mined[1..], [(3, a, 0, hash), (3, a, 1, hash)]);
    assert!(node.pool.is_empty());
    Ok(())
}

/// Hold the first request between signature commit and dispatch claim without blocking a second
/// POST.
async fn defer_first_claim(f: &LaneFixture) -> eyre::Result<String> {
    sqlx::raw_sql(
        "CREATE FUNCTION defer_first_claim() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RETURN NULL; END $$;
        CREATE TRIGGER defer_claim BEFORE UPDATE OF calls ON intents FOR EACH ROW
            WHEN (OLD.idem_key='first' AND OLD.calls=0) EXECUTE FUNCTION defer_first_claim()",
    )
    .execute(&f.pool)
    .await?;
    let first = submit_and_send(f, "first").await?;
    let reserved = get(&f.app, &first).await?;
    assert_eq!(reserved["stage"], "signed");
    assert_eq!(reserved["nonce"], "0");
    assert_eq!(reserved["broadcast_calls"], 0);
    Ok(first)
}

/// An unclaimed signature may expire. The next request must wait and reuse that nonce without a
/// gap.
#[tokio::test]
async fn allocation_waits_for_the_first_committed_claim() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let first = defer_first_claim(&f).await?;
    let second = post(&f.app, "second", intent("slow", address(KEY_A)?)).await?;
    f.lane.send_once().await?;
    let queued = get(&f.app, &second).await?;
    assert_eq!(queued["nonce"], Value::Null);
    assert_eq!(queued["stage"], "accepted");
    assert_eq!(queued["broadcast_calls"], 0);
    assert_eq!(queued["blocked_by_nonce"], "0");
    assert_eq!(queued["blocker_remaining_calls"], 4);
    assert!(f.node.lock().expect("healthy fixture").sends.is_empty());

    sqlx::query("UPDATE intents SET cutoff_ms=0 WHERE idem_key='first'")
        .execute(&f.pool)
        .await?;
    f.lane.send_once().await?;
    assert_eq!(
        get(&f.app, &first).await?["stage"],
        "expired_before_broadcast"
    );
    let reclaimed = get(&f.app, &second).await?;
    assert_eq!(reclaimed["nonce"], "0");
    assert_eq!(reclaimed["broadcast_calls"], 1);
    assert_eq!(reclaimed["blocked_by_nonce"], Value::Null);
    f.node.lock().expect("healthy fixture").mine();
    f.lane.observe_once().await?;
    assert_eq!(get(&f.app, &second).await?["stage"], "included");
    f.close().await
}

/// Show the exhausted lower nonce until finalized consumption clears the dependency, even with no
/// receipt.
#[tokio::test]
async fn get_exposes_the_exhausted_predecessor_until_its_nonce_is_consumed() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let low = submit_and_send(&f, "low").await?;
    for _ in 1..4 {
        {
            let mut n = f.node.lock().expect("fixture");
            n.pool.clear();
            n.height += 2;
        }
        f.lane.send_once().await?;
    }
    let a = get(&f.app, &low).await?;
    assert_eq!(a["reason"], "attempt_budget_exhausted");
    assert_eq!(a["blocked_by_nonce"], Value::Null);
    let first = f
        .node
        .lock()
        .expect("fixture")
        .pool
        .pop_first()
        .expect("first pending");
    let later = submit_and_send(&f, "later").await?;
    let initial = get(&f.app, &later).await?;
    assert_eq!(initial["nonce"], "1");
    assert_eq!(initial["blocked_by_nonce"], "0");
    assert_eq!(initial["blocker_reason"], "attempt_budget_exhausted");
    assert_eq!(initial["blocker_remaining_calls"], 0);
    assert!(initial["blocker_age_ms"].is_u64());
    assert_eq!(initial["active_sends"], true);
    let spec = openapi::load_spec()?;
    let lookup = &spec["paths"]["/transactions/{id}"]["get"]["responses"];
    openapi::validate_body(
        &spec,
        &lookup["200"]["content"]["application/json"],
        &initial,
    )?;
    for _ in 1..4 {
        {
            let mut n = f.node.lock().expect("fixture");
            n.mine();
            n.mine();
        }
        f.lane.send_once().await?;
    }
    f.lane.observe_once().await?;
    let blocked = get(&f.app, &later).await?;
    assert_eq!(blocked["broadcast_calls"], 4);
    assert_eq!(blocked["blocked_by_nonce"], "0");
    assert_eq!(blocked["lane_frozen"], false);
    {
        let mut n = f.node.lock().expect("fixture");
        assert!(n.mined.is_empty());
        assert!(n.pool.contains_key(&(address(KEY_A)?, 1)));
        n.pool.clear();
        n.pool.insert(first.0, first.1);
        n.mine();
        n.hide_receipts = true;
        n.finalized = n.height;
    }
    f.lane.observe_once().await?;
    let current = get(&f.app, &later).await?;
    assert_eq!(
        get(&f.app, &low).await?["reason"],
        "finalized_nonce_consumed"
    );
    for key in [
        "blocked_by_nonce",
        "blocker_reason",
        "blocker_age_ms",
        "blocker_remaining_calls",
    ] {
        assert_eq!(current[key], Value::Null);
    }
    f.close().await
}

/// GET must expose an elapsed deadline immediately and leave missing legacy admission times
/// unknown.
#[tokio::test]
async fn predecessor_deadline_and_legacy_age_are_visible_before_the_next_pass() -> eyre::Result<()>
{
    let f = LaneFixture::new(4).await?;
    submit_and_send(&f, "low").await?;
    let later = submit_and_send(&f, "later").await?;
    let view = get(&f.app, &later).await?;
    assert_eq!(view["blocked_by_nonce"], "0");
    assert_eq!(view["blocker_remaining_calls"], 3);
    sqlx::query("UPDATE intents SET cutoff_ms=0,admitted_at=NULL WHERE idem_key='low'")
        .execute(&f.pool)
        .await?;
    let expired = get(&f.app, &later).await?;
    assert_eq!(expired["blocker_age_ms"], Value::Null);
    assert_eq!(expired["blocker_reason"], "send_deadline_elapsed");
    assert_eq!(expired["blocker_remaining_calls"], 0);
    assert_eq!(expired["blocked_by_nonce"], "0");
    assert_eq!(expired["revision"], view["revision"]);
    f.node.lock().expect("fixture").mine();
    f.lane.observe_once().await?;
    assert_eq!(get(&f.app, &later).await?["blocked_by_nonce"], Value::Null);
    f.close().await
}

/// A valid saved signature must not authorize dispatch for a different recovered intent.
#[tokio::test]
async fn recovered_signature_must_match_the_stored_intent() -> eyre::Result<()> {
    let f = LaneFixture::new(1).await?;
    let path = defer_first_claim(&f).await?;
    sqlx::raw_sql(
        "DROP TRIGGER defer_claim ON intents;
         UPDATE intents SET body=jsonb_set(body,'{value}','\"0\"'::jsonb) WHERE idem_key='first'",
    )
    .execute(&f.pool)
    .await?;
    let profiles = LaneFixture::configured_lane(&f.rpc_url, 1)?;
    let (app, lane) = LaneFixture::restore(&f.pool, profiles).await?;
    lane.send_once().await?;
    assert!(f.node.lock().expect("fixture").sends.is_empty());
    let view = get(&app, &path).await?;
    assert_eq!(view["broadcast_calls"], 0);
    assert_eq!(view["stage"], "disputed");
    assert_eq!(view["reason"], "signed_attempt_mismatch");
    assert_eq!(view["lane_frozen"], true);
    f.close().await
}

/// Simulate a changed row at the claim itself. A rejected permit must roll back its call slot.
#[tokio::test]
async fn first_claim_checks_the_returned_signed_attempt_before_commit() -> eyre::Result<()> {
    let f = LaneFixture::new(1).await?;
    sqlx::raw_sql(
        "CREATE FUNCTION change_claim() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN NEW.execution_fee := OLD.execution_fee-1; RETURN NEW; END $$;
         CREATE TRIGGER change_claim BEFORE UPDATE OF calls ON intents FOR EACH ROW
            EXECUTE FUNCTION change_claim()",
    )
    .execute(&f.pool)
    .await?;
    let path = submit_and_send(&f, "changed-claim").await?;
    let view = get(&f.app, &path).await?;
    assert_eq!(view["broadcast_calls"], 0);
    assert_eq!(view["reason"], "signed_attempt_mismatch");
    assert_eq!(view["stage"], "disputed");
    assert_eq!(view["lane_frozen"], true);
    assert!(f.node.lock().expect("fixture").sends.is_empty());
    f.close().await
}

/// Exhausted attempts may never be retried. Detect corrupted bindings before serving their hashes.
#[tokio::test]
async fn restart_checks_signed_attempts_even_without_receipts_or_calls_left() -> eyre::Result<()> {
    let f = LaneFixture::new(1).await?;
    let hash = submit_and_send(&f, "wrong-hash").await?;
    let bytes = submit_and_send(&f, "truncated").await?;
    let cap = submit_and_send(&f, "cap").await?;
    sqlx::raw_sql(
        "UPDATE intents SET hash='0x'||repeat('0',64) WHERE idem_key='wrong-hash';
         UPDATE intents SET signed_bytes=decode('02','hex') WHERE idem_key='truncated';
         UPDATE intents SET body=jsonb_set(body,'{execution_fee_ceiling_wei}','\"1\"') WHERE idem_key='cap'",
    )
    .execute(&f.pool)
    .await?;
    let app = f.reopen().await?;
    for path in [hash, bytes, cap] {
        let view = get(&app, &path).await?;
        assert_eq!(view["stage"], "disputed");
        assert_eq!(view["reason"], "signed_attempt_mismatch");
        assert_eq!(view["lane_frozen"], true);
        assert_eq!(view["broadcast_calls"], 1);
    }
    assert_eq!(f.node.lock().expect("fixture").sends.len(), 3);
    f.close().await
}

/// A saved receipt cannot prove a different call, even if its hash and destination look valid.
#[tokio::test]
async fn restart_rejects_a_final_from_another_signed_attempt() -> eyre::Result<()> {
    let f = LaneFixture::new(1).await?;
    let path = submit_and_finalize(&f).await?;
    sqlx::query("UPDATE intents SET body=jsonb_set(body,'{data}','\"0xabcd\"')")
        .execute(&f.pool)
        .await?;
    let app = f.reopen().await?;
    let view = get(&app, &path).await?;
    assert_eq!(view["stage"], "disputed");
    assert_eq!(view["reason"], "signed_attempt_mismatch");
    assert_eq!(view["finality"], "unconfirmed");
    assert_eq!(view["lane_frozen"], true);
    assert_eq!(get(&f.reopen().await?, &path).await?, view);
    f.close().await
}

/// Do not expose provisional execution for an intent whose nonce changed after dispatch.
#[tokio::test]
async fn provisional_receipt_requires_the_original_signed_attempt() -> eyre::Result<()> {
    let f = LaneFixture::new(1).await?;
    let path = submit_and_send(&f, "corrupt-nonce").await?;
    sqlx::query("UPDATE intents SET nonce=nonce+1")
        .execute(&f.pool)
        .await?;
    f.node.lock().expect("fixture").mine();
    f.lane.observe_once().await?;
    let view = get(&f.app, &path).await?;
    assert_eq!(view["stage"], "disputed");
    assert_eq!(view["reason"], "signed_attempt_mismatch");
    assert_eq!(view["lane_frozen"], true);
    assert_eq!(view["receipt"], Value::Null);
    f.close().await
}

/// Recovery must fund a higher surcharge before dispatch and preserve that hold if the profile gets
/// cheaper.
#[tokio::test]
async fn restart_funds_the_new_surcharge_before_claiming_the_same_signature() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let first = defer_first_claim(&f).await?;
    let saved = get(&f.app, &first).await?;
    sqlx::query("DROP TRIGGER defer_claim ON intents")
        .execute(&f.pool)
        .await?;
    let profiles = LaneFixture::lane_with_fees(&f.rpc_url, 4, "302400", "1")?;
    let (app, lane) = LaneFixture::restore(&f.pool, profiles).await?;
    let later = post(&app, "later", intent("slow", address(KEY_A)?)).await?;
    for _ in 0..2 {
        lane.send_once().await?;
    }
    let view = get(&app, &first).await?;
    assert_eq!(view["broadcast_calls"], 1);
    for key in [
        "attempt_hashes",
        "nonce",
        "broadcast_call_limit",
        "send_deadline_ms",
    ] {
        assert_eq!(view[key], saved[key]);
    }
    let holds: Vec<String> =
        sqlx::query_scalar("SELECT native_hold::text FROM intents ORDER BY nonce")
            .fetch_all(&f.pool)
            .await?;
    assert_eq!(holds, ["302403", "302403"]);
    assert_eq!(get(&app, &later).await?["nonce"], "1");
    // Restoring the cheaper profile cannot release an outstanding hold.
    f.node.lock().expect("fixture").height += 2;
    f.lane.send_once().await?;
    let held: String = sqlx::query_scalar("SELECT sum(native_hold)::text FROM intents")
        .fetch_one(&f.pool)
        .await?;
    assert_eq!(held, "604806");
    f.close().await
}

/// A tighter cap or insufficient funds must leave signed bytes recoverable with the full call
/// budget.
#[tokio::test]
async fn restart_waits_for_authorized_funding_without_spending_a_claim() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    f.node.lock().expect("fixture").balance_wei = 302_402;
    let first = defer_first_claim(&f).await?;
    sqlx::query("DROP TRIGGER defer_claim ON intents")
        .execute(&f.pool)
        .await?;
    for (ceiling, reason) in [
        ("302399", "waiting_for_fee_ceiling"),
        ("302400", "waiting_for_native_funds"),
    ] {
        let profiles = LaneFixture::lane_with_fees(&f.rpc_url, 4, ceiling, "1")?;
        let (app, lane) = LaneFixture::restore(&f.pool, profiles).await?;
        lane.send_once().await?;
        let view = get(&app, &first).await?;
        assert_eq!(view["reason"], reason);
        assert_eq!(view["stage"], "signed");
        assert_eq!(view["broadcast_calls"], 0);
        lane.send_once().await?;
        assert_eq!(get(&app, &first).await?["revision"], view["revision"]);
    }
    assert!(f.node.lock().expect("fixture").sends.is_empty());
    {
        let mut n = f.node.lock().expect("fixture");
        n.balance_wei = 302_403;
        n.height += 1;
        n.finalized = n.height;
    }
    let profiles = LaneFixture::lane_with_fees(&f.rpc_url, 4, "302400", "1")?;
    let (_, lane) = LaneFixture::restore(&f.pool, profiles).await?;
    lane.send_once().await?;
    assert_eq!(get(&f.app, &first).await?["broadcast_calls"], 1);
    f.close().await
}

/// Racing workers must share a single hold, and expiry cannot free funds for a possible broadcast.
#[tokio::test]
async fn concurrent_recovery_reserves_once_and_expiry_keeps_a_possible_send() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    f.node.lock().expect("fixture").balance_wei = 302_403;
    let path = submit_and_send(&f, "first").await?;
    let profiles = LaneFixture::lane_with_fees(&f.rpc_url, 4, "302400", "1")?;
    let (_, lane) = LaneFixture::restore(&f.pool, profiles).await?;
    f.node.lock().expect("fixture").height += 2;
    tokio::try_join!(lane.send_once(), lane.send_once(),)?;
    assert_eq!(get(&f.app, &path).await?["broadcast_calls"], 2);
    {
        let n = f.node.lock().expect("fixture");
        assert_eq!(n.sends.len(), 2);
        assert_eq!(n.sends[0], n.sends[1]);
    }
    sqlx::query("UPDATE intents SET cutoff_ms=0")
        .execute(&f.pool)
        .await?;
    lane.send_once().await?;
    let held: (bool, String) = sqlx::query_as("SELECT owned,native_hold::text FROM intents")
        .fetch_one(&f.pool)
        .await?;
    assert_eq!(held, (true, "302403".to_owned()));
    assert_eq!(get(&f.app, &path).await?["reason"], "send_deadline_elapsed");
    f.close().await
}

/// Reserve increased surcharges on exhausted attempts before promising funds to the next request.
#[tokio::test]
async fn higher_surcharge_covers_exhausted_claims_before_new_allocations() -> eyre::Result<()> {
    let f = LaneFixture::new(1).await?;
    f.node.lock().expect("fixture").balance_wei = 604_805;
    let first = submit_and_send(&f, "first").await?;
    let profiles = LaneFixture::lane_with_fees(&f.rpc_url, 1, "302400", "1")?;
    let (app, lane) = LaneFixture::restore(&f.pool, profiles).await?;
    let later = post(&app, "later", intent("slow", address(KEY_A)?)).await?;
    lane.send_once().await?;
    assert_eq!(get(&app, &first).await?["broadcast_calls"], 1);
    assert_eq!(
        get(&app, &later).await?["reason"],
        "waiting_for_native_funds"
    );
    assert_eq!(f.node.lock().expect("fixture").sends.len(), 1);
    f.close().await
}

/// A null receipt on an exhausted request must not suppress audits of an earlier final on the same
/// lane.
#[tokio::test]
async fn finalized_history_is_checked_while_exhausted_receipt_is_null() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let intent = intent("slow", address(KEY_A)?);
    let finalized = post(&f.app, "finalized", intent.clone()).await?;
    f.lane.send_once().await?;
    {
        let mut node = f.node.lock().expect("healthy fixture");
        node.mine();
        node.finalized = node.height;
    }
    f.lane.observe_once().await?;
    assert_eq!(get(&f.app, &finalized).await?["stage"], "final");

    let pending = post(&f.app, "exhausted", intent).await?;
    for _ in 0..4 {
        f.node.lock().expect("healthy fixture").height += 2;
        f.lane.send_once().await?;
    }
    f.lane.observe_once().await?;
    let exhausted = get(&f.app, &pending).await?;
    assert_eq!(exhausted["stage"], "tracking");
    assert_eq!(exhausted["receipt"], Value::Null);
    assert_eq!(exhausted["broadcast_calls"], 4);
    assert_eq!(exhausted["active_sends"], false);

    // Wait for the real supervisor's committed transition. The client makes no further POSTs.
    let mut listener = sqlx::postgres::PgListener::connect_with(&f.pool).await?;
    listener.listen(&f.schema).await?;
    sqlx::raw_sql(
        "CREATE FUNCTION notify_disputed() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN PERFORM pg_notify(TG_TABLE_SCHEMA, NEW.id::text); RETURN NEW; END $$;
        CREATE TRIGGER notify_disputed AFTER UPDATE OF stage ON intents FOR EACH ROW
            WHEN (OLD.stage='final' AND NEW.stage='disputed') EXECUTE FUNCTION notify_disputed()",
    )
    .execute(&f.pool)
    .await?;
    {
        let mut node = f.node.lock().expect("healthy fixture");
        node.branched_at = node.finalized;
        node.branch += 1;
    }
    let supervisor = tokio::spawn(f.lane.clone().run());
    let notified = tokio::time::timeout(std::time::Duration::from_secs(5), listener.recv()).await;
    supervisor.abort();
    assert!(supervisor.await.is_err_and(|e| e.is_cancelled()));
    drop(listener);
    let view = get(&f.app, &finalized).await?;
    assert_eq!(view["stage"], "disputed");
    assert_eq!(
        notified??.payload(),
        view["id"].as_str().ok_or_eyre("missing ID")?
    );
    assert_eq!(view["reason"], "finalized_history_conflict");
    assert_eq!(view["finality"], "unconfirmed");
    assert_eq!(view["canonicality"], "unknown");
    assert_eq!(view["lane_frozen"], true);
    let still_pending = get(&f.app, &pending).await?;
    assert_eq!(still_pending["stage"], "tracking");
    assert_eq!(still_pending["receipt"], Value::Null);
    assert_eq!(still_pending["broadcast_calls"], 4);
    assert_eq!(f.node.lock().expect("healthy fixture").sends.len(), 5);
    f.close().await
}

/// Check the client contract across two chains, duplicate POSTs, lost replies, restart, reorg and
/// finality.
#[tokio::test]
async fn durable_two_network_workflow() -> eyre::Result<()> {
    let spec = openapi::load_spec()?;
    let submit = &spec["paths"]["/transactions"]["post"];
    let lookup = &spec["paths"]["/transactions/{id}"]["get"]["responses"];
    let status_media = &lookup["200"]["content"]["application/json"];
    let url = local_url()?;
    let schema = format!("fixture_{}", uuid::Uuid::new_v4().simple());
    let admin = sqlx::PgPool::connect(&url).await?;
    sqlx::query(&format!("CREATE SCHEMA {schema}"))
        .execute(&admin)
        .await?;
    let pool = open(&url, &schema).await?;
    migrate(&pool).await?;
    let (slow, slow_url, slow_task) = serve(31337).await?;
    let (fast, fast_url, fast_task) = serve(31338).await?;
    let a = address(KEY_A)?;
    let b = address(KEY_B)?;
    let profiles=json!(["slow","fast"].into_iter().enumerate().map(|(i,name)|json!({
        "name":name,"chain_id":31337+i,"rpc_env":name,"finality":"finalized_head","retry_heads":if i==0{2}else{12},
        "surcharge_estimate_wei":if i==0{"0"}else{"101"},
        "senders":[{"address":a,"key_env":"A","fee_ceiling_wei":if i==0{"3000000000000000"}else{"300000000000000"}},
                   {"address":b,"key_env":"B","fee_ceiling_wei":"300000000000000","max_outstanding_requests":4097}]
    })).collect::<Vec<_>>()).to_string();
    // Rebuild identical profiles after dropping the first router and its in-memory state.
    let load = || {
        config::lanes(&profiles, |k| match k {
            "slow" => Some(slow_url.clone()),
            "fast" => Some(fast_url.clone()),
            "A" => Some(KEY_A.into()),
            "B" => Some(KEY_B.into()),
            _ => None,
        })
    };
    let (app, lanes) = load()?.restore(pool.clone()).await?.into_parts();

    let (code, missing) = request(
        &app,
        http::Method::GET,
        &format!("/transactions/{}", uuid::Uuid::nil()),
        "",
        Value::Null,
    )
    .await?;
    assert_eq!(code, 404);
    openapi::validate_body(
        &spec,
        &lookup["404"]["content"]["application/json"],
        &missing,
    )?;

    check_backlog_admission(&pool, &app, b).await?;
    let (lost, duplicate) = tokio::try_join!(
        post(&app, "fill", intent("slow", a)),
        post(&app, "fill", intent("slow", a))
    )?;
    assert_eq!(lost, duplicate);
    let transfer = intent("slow", a);
    openapi::validate_body(
        &spec,
        &submit["requestBody"]["content"]["application/json"],
        &transfer,
    )?;
    let (code, admission) =
        request(&app, http::Method::POST, "/transactions", "fill", transfer).await?;
    assert_eq!(code, 202);
    openapi::validate_body(
        &spec,
        &submit["responses"]["202"]["content"]["application/json"],
        &admission,
    )?;
    openapi::validate_body(&spec, status_media, &get(&app, &lost).await?)?;
    slow.lock().expect("healthy fixture").chain = 31338;
    assert!(lanes[0].send_once().await.is_err());
    assert!(slow.lock().expect("healthy fixture").sends.is_empty());
    slow.lock().expect("healthy fixture").chain = 31337;
    let mut edited = intent("slow", a);
    edited["value"] = json!("2");
    let (code, conflict) =
        request(&app, http::Method::POST, "/transactions", "fill", edited).await?;
    assert_eq!(code, 409);
    openapi::validate_body(
        &spec,
        &submit["responses"]["409"]["content"]["application/json"],
        &conflict,
    )?;
    lanes[0].send_once().await?;
    assert_eq!(
        get(&app, &lost).await?["reason"],
        "dispatch_outcome_unknown"
    );
    drop(app);
    drop(lanes);
    pool.close().await;

    // Reconstruct API, workers and connections with only durable state after both replies were lost.
    let pool = open(&url, &schema).await?;
    let (app, lanes) = load()?.restore(pool.clone()).await?.into_parts();
    assert_eq!(post(&app, "fill", intent("slow", a)).await?, lost);
    slow.lock().expect("healthy fixture").height += 2;
    lanes[0].send_once().await?;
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
    assert_eq!(get(&app, &second).await?["blocked_by_nonce"], "0");
    for path in [&other, &fast1, &fast2] {
        assert_eq!(get(&app, path).await?["blocked_by_nonce"], Value::Null);
    }
    tokio::try_join!(
        lanes[0].send_once(),
        lanes[1].send_once(),
        lanes[2].send_once()
    )?;
    for n in [&slow, &fast] {
        n.lock().expect("healthy fixture").mine();
    }
    assert_eq!(slow.lock().expect("healthy fixture").mined.len(), 3);
    assert_eq!(fast.lock().expect("healthy fixture").mined.len(), 2);
    for l in &lanes {
        l.observe_once().await?;
    }
    for path in [&lost, &second, &other, &fast1, &fast2] {
        let included = get(&app, path).await?;
        assert_eq!(included["stage"], "included");
        openapi::validate_body(&spec, status_media, &included)?;
    }
    assert_eq!(get(&app, &lost).await?["nonce"], "0");
    assert_eq!(get(&app, &second).await?["nonce"], "1");
    assert_eq!(get(&app, &other).await?["nonce"], "0");

    // An RPC null cannot undo the receipt. A different canonical block at its height can.
    slow.lock().expect("healthy fixture").hide_receipts = true;
    lanes[0].observe_once().await?;
    assert_eq!(get(&app, &lost).await?["stage"], "included");
    {
        let mut n = slow.lock().expect("healthy fixture");
        n.branch = 1;
        n.branched_at = n.height;
        n.mined.clear();
    }
    lanes[0].observe_once().await?;
    let orphan = get(&app, &lost).await?;
    assert_eq!(orphan["canonicality"], "orphaned");
    assert_eq!(orphan["receipt"], Value::Null);
    {
        let mut n = slow.lock().expect("healthy fixture");
        n.height += 2;
        n.hide_receipts = false;
        n.revert = true;
    }
    lanes[0].send_once().await?;
    {
        let mut n = slow.lock().expect("healthy fixture");
        n.mine();
        n.finalized = n.height;
    }
    {
        let mut n = fast.lock().expect("healthy fixture");
        n.finalized = n.height;
    }
    lanes[0].observe_once().await?;
    lanes[2].observe_once().await?;
    let final_result = get(&app, &lost).await?;
    openapi::validate_body(&spec, status_media, &final_result)?;
    assert_eq!(final_result["finality"], "finalized");
    assert!(
        !final_result
            .to_string()
            .contains("private-fixture-extension")
    );
    assert_eq!(final_result["receipt"]["status"], "0x0");
    let success = get(&app, &fast1).await?;
    assert_eq!(success["receipt"]["status"], "0x1");
    openapi::validate_body(&spec, status_media, &success)?;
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
    lanes[3].send_once().await?;
    assert_eq!(
        get(&app, &expired).await?["stage"],
        "expired_before_broadcast"
    );
    let mut capped = intent("fast", b);
    capped["execution_fee_ceiling_wei"] = json!("1");
    let capped = post(&app, "capped", capped).await?;
    lanes[3].send_once().await?;
    assert_eq!(get(&app, &capped).await?["stage"], "refused");
    let stuck = post(&app, "never", intent("fast", b)).await?;
    for _ in 0..6 {
        lanes[3].send_once().await?;
        fast.lock().expect("healthy fixture").height += 12;
    }
    let status = get(&app, &stuck).await?;
    openapi::validate_body(&spec, status_media, &status)?;
    assert_eq!(status["stage"], "tracking");
    assert_eq!(status["active_sends"], false);
    assert_eq!(status["broadcast_calls"], 4);
    assert_eq!(status["receipt"], Value::Null);
    {
        let mut n = fast.lock().expect("healthy fixture");
        n.mine();
        n.finalized = n.height;
    }
    lanes[3].observe_once().await?;
    assert_eq!(get(&app, &stuck).await?["stage"], "final");

    // At this finalized checkpoint a single wei prevents two concurrent native holds.
    // 25,200 gas * 12 wei/gas + 1 wei value + ceil(101 * 1.25) wei surcharge.
    let one_hold = 302_528;
    {
        let mut node = fast.lock().expect("healthy fixture");
        node.height += 1;
        node.finalized = node.height;
        node.balance_wei = 2 * one_hold - 1;
    }
    let first = post(&app, "hold_a", intent("fast", b)).await?;
    let second = post(&app, "hold_b", intent("fast", b)).await?;
    lanes[3].send_once().await?;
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
    lanes[3].observe_once().await?;
    lanes[3].send_once().await?;
    assert_eq!(get(&app, &waiting).await?["broadcast_calls"], 0);
    {
        let mut n = fast.lock().expect("healthy fixture");
        n.finalized = n.height;
        n.balance_wei -= 147_001;
    }
    lanes[3].observe_once().await?;
    lanes[3].send_once().await?;
    assert_eq!(get(&app, &waiting).await?["broadcast_calls"], 1);

    {
        let mut n = slow.lock().expect("healthy fixture");
        n.branched_at = n.finalized;
        n.branch = 2;
    }
    lanes[0].observe_once().await?;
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

/// Race admissions for the last observation slot after inclusion frees space in the send queue.
async fn check_backlog_admission(
    pool: &sqlx::PgPool,
    app: &axum::Router,
    sender: primitives::Address,
) -> eyre::Result<()> {
    let body = intent("fast", sender);
    sqlx::query("INSERT INTO intents(id,idem_key,chain,sender,body,fee_ceiling,cutoff_ms,call_limit)
        SELECT gen_random_uuid(),'backlog-'||n,'31338',$1,$2,'1',0,1 FROM generate_series(1,4096) n")
        .bind(sender.to_string()).bind(&body).execute(pool).await?;
    // Vary only the key so the race tests capacity separately from duplicate admission.
    let submit = |key| request(app, http::Method::POST, "/transactions", key, body.clone());
    assert_eq!(submit("backlog-first").await?.0, 429);

    sqlx::query("UPDATE intents SET stage='included' WHERE idem_key LIKE 'backlog-%'")
        .execute(pool)
        .await?;
    let (a, b) = tokio::try_join!(submit("backlog-first"), submit("backlog-second"))?;
    let (key, winner, loser) = if a.0 == 202 {
        ("backlog-first", a, b)
    } else {
        ("backlog-second", b, a)
    };
    assert_eq!(winner.0, 202);
    assert_eq!(loser.0, 429);
    assert_eq!(submit(key).await?, winner);
    post(app, "backlog-other-lane", intent("slow", sender)).await?;

    sqlx::query("DELETE FROM intents WHERE idem_key LIKE 'backlog-%'")
        .execute(pool)
        .await?;
    Ok(())
}

/// Start the real binary and wait for its listener event so crash tests never race startup.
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
        .env("DATABASE_URL", "invalid-fallback")
        .args(["--database-url", db])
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

/// Kill the process around claim commit to distinguish an unsent signature from a lost
/// acknowledgement.
#[tokio::test]
async fn kill_and_restart_after_ambiguous_dispatch() -> eyre::Result<()> {
    let url = local_url()?;
    let schema = format!("fixture_{}", uuid::Uuid::new_v4().simple());
    let admin = sqlx::PgPool::connect(&url).await?;
    sqlx::query(&format!("CREATE SCHEMA {schema}"))
        .execute(&admin)
        .await?;
    let pool = open(&url, &schema).await?;
    migrate(&pool).await?;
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
    // Send the same transfer to either process so retries can reuse the original key.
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

/// A changed nonce at a fixed finalized hash invalidates the checkpoint and its published result.
#[tokio::test]
async fn same_final_hash_requires_the_same_nonce() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let id = post(&f.app, "review", intent("slow", address(KEY_A)?)).await?;
    f.lane.send_once().await?;
    {
        let mut n = f.node.lock().expect("fixture");
        n.mine();
        n.finalized = n.height;
    }
    f.lane.observe_once().await?;
    assert_eq!(get(&f.app, &id).await?["stage"], "final");
    f.node.lock().expect("fixture").pinned_nonce_offset = 1;
    f.lane.observe_once().await?;
    let s = get(&f.app, &id).await?;
    let nonce: String = sqlx::query_scalar("SELECT checkpoint->>'nonce' FROM sender_lanes")
        .fetch_one(&f.pool)
        .await?;
    assert_eq!(nonce, "1");
    assert_eq!(s["stage"], "disputed");
    assert_eq!(s["lane_frozen"], true);
    f.close().await
}

/// Retain provider extensions privately while distinguishing metadata changes from execution
/// conflicts.
#[tokio::test]
async fn provider_metadata_is_retained_without_disputing_execution() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let id = post(&f.app, "review", intent("slow", address(KEY_A)?)).await?;
    f.lane.send_once().await?;
    f.node.lock().expect("fixture").mine();
    f.lane.observe_once().await?;
    let before = get(&f.app, &id).await?;
    assert_eq!(before["stage"], "included");
    let mut r = before["receipt"].clone();
    r["providerDiagnostic"] = json!("different node label");
    f.node.lock().expect("fixture").returned_receipt = Some(r);
    f.lane.observe_once().await?;
    let s = get(&f.app, &id).await?;
    assert_eq!(s["stage"], "included");
    assert_eq!(s["lane_frozen"], false);
    assert_eq!(s["receipt"], before["receipt"]);
    let sources: i64 = sqlx::query_scalar(
        "SELECT count(DISTINCT evidence->'source'->>'providerDiagnostic') FROM observations",
    )
    .fetch_one(&f.pool)
    .await?;
    assert_eq!(sources, 2);
    // Material disagreement for this same block still freezes the lane.
    f.node
        .lock()
        .expect("fixture")
        .returned_receipt
        .as_mut()
        .expect("fixture receipt")["status"] = json!("0x0");
    f.lane.observe_once().await?;
    let conflict = get(&f.app, &id).await?;
    assert_eq!(conflict["reason"], "conflicting_receipt");
    assert_eq!(conflict["lane_frozen"], true);
    f.close().await
}

/// Cache a finalized exclusion so old forks cost no further ancestry reads and a new inclusion can
/// still win.
#[tokio::test]
async fn finalized_exclusion_stops_old_walks_without_losing_reinclusion() -> eyre::Result<()> {
    let f = LaneFixture::new(1).await?;
    let path = submit_and_send(&f, "orphan").await?;
    f.node.lock().expect("fixture").mine();
    f.lane.observe_once().await?;
    let original = get(&f.app, &path).await?;
    assert_eq!(original["stage"], "included");
    let (_, sender, nonce, hash) = {
        let mut n = f.node.lock().expect("fixture");
        n.branched_at = 2;
        n.branch = 1;
        n.height = 3;
        n.finalized = 3;
        n.mined.pop().expect("original inclusion")
    };
    f.lane.observe_once().await?;
    let mut reads = Vec::new();
    for height in [8, 20, 60] {
        {
            let mut n = f.node.lock().expect("fixture");
            n.height = height;
            n.finalized = height;
        }
        f.lane.observe_once().await?;
        // After the audit catches up, old receipts must not force another walk.
        f.node.lock().expect("fixture").ancestor_reads = 0;
        f.lane.observe_once().await?;
        reads.push(f.node.lock().expect("fixture").ancestor_reads);
    }
    assert_eq!(reads, [0, 0, 0]);
    let orphan = get(&f.app, &path).await?;
    assert_eq!(orphan["canonicality"], "orphaned");
    assert_eq!(orphan["active_sends"], false);
    {
        let mut n = f.node.lock().expect("fixture");
        n.missing_parent = Some(3);
        n.returned_receipt = Some(original["receipt"].clone());
    }
    let profiles = LaneFixture::configured_lane(&f.rpc_url, 1)?;
    let (app, lane) = LaneFixture::restore(&f.pool, profiles).await?;
    lane.observe_once().await?;
    assert_eq!(f.node.lock().expect("fixture").ancestor_reads, 0);
    assert_eq!(get(&app, &path).await?["canonicality"], "orphaned");
    {
        let mut n = f.node.lock().expect("fixture");
        n.returned_receipt = None;
        n.pool.insert((sender, nonce), hash);
        n.mine();
        n.finalized = n.height;
    }
    lane.observe_once().await?;
    let final_view = get(&app, &path).await?;
    assert_eq!(final_view["stage"], "final");
    assert_eq!(final_view["receipt"]["blockNumber"], "0x3d");
    assert!(
        final_view["history"]
            .as_array()
            .expect("history")
            .iter()
            .any(|e| e["receipt"] == original["receipt"])
    );
    f.close().await
}

/// Keep a provisional orphan eligible for restoration when its original branch becomes canonical
/// again.
#[tokio::test]
async fn orphan_can_return_until_a_finalized_block_excludes_it() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let path = submit_and_send(&f, "temporary").await?;
    f.node.lock().expect("fixture").mine();
    f.lane.observe_once().await?;
    let original = get(&f.app, &path).await?;
    let mined = {
        let mut n = f.node.lock().expect("fixture");
        n.branched_at = 2;
        n.branch = 1;
        n.height = 3;
        n.mined.pop().expect("original inclusion")
    };
    f.lane.observe_once().await?;
    assert_eq!(get(&f.app, &path).await?["canonicality"], "orphaned");
    {
        let mut n = f.node.lock().expect("fixture");
        n.branch = 0;
        n.hide_receipts = true;
        n.mined.push(mined);
        n.finalized = n.height;
    }
    f.lane.observe_once().await?;
    let view = get(&f.app, &path).await?;
    assert_eq!(view["stage"], "final");
    assert_eq!(view["receipt"], original["receipt"]);
    f.close().await
}

/// Use durable exclusion when parents are pruned, but still check stale receipts for conflicting
/// facts.
#[tokio::test]
async fn finalized_exclusion_survives_pruning_during_retry_and_checks_stale_evidence()
-> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let path = submit_and_send(&f, "cached").await?;
    f.node.lock().expect("fixture").mine();
    f.lane.observe_once().await?;
    let mut stale = get(&f.app, &path).await?["receipt"].clone();
    {
        let mut n = f.node.lock().expect("fixture");
        n.mined.clear();
        n.branched_at = 2;
        n.branch = 1;
        n.height = 4;
    }
    f.lane.observe_once().await?;
    let provisional = get(&f.app, &path).await?;
    assert_eq!(provisional["canonicality"], "orphaned");
    f.node.lock().expect("fixture").finalized = 4;
    f.lane.observe_once().await?;
    let excluded = get(&f.app, &path).await?;
    assert_ne!(excluded["revision"], provisional["revision"]);
    assert_eq!(
        excluded["history"]
            .as_array()
            .expect("history")
            .last()
            .expect("exclusion")["excluded_block_hash"],
        stale["blockHash"]
    );
    {
        let mut n = f.node.lock().expect("fixture");
        n.returned_receipt = Some(stale.clone());
        n.missing_parent = Some(3);
    }
    f.lane.send_once().await?;
    assert_eq!(get(&f.app, &path).await?["broadcast_calls"], 2);
    stale["status"] = json!("0x0");
    f.node.lock().expect("fixture").returned_receipt = Some(stale);
    f.lane.observe_once().await?;
    assert_eq!(get(&f.app, &path).await?["reason"], "conflicting_receipt");
    f.close().await
}

/// An orphan restores retry eligibility only for identical bytes within the original call budget.
#[tokio::test]
async fn orphan_receipt_allows_an_authorized_exact_byte_retry() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let id = post(&f.app, "review", intent("slow", address(KEY_A)?)).await?;
    f.lane.send_once().await?;
    f.node.lock().expect("fixture").mine();
    f.lane.observe_once().await?;
    let before = get(&f.app, &id).await?;
    assert_eq!(before["stage"], "included");
    {
        let mut n = f.node.lock().expect("fixture");
        let mut stale = before["receipt"].clone();
        stale["providerDiagnostic"] = json!("private-fixture-extension");
        n.returned_receipt = Some(stale);
        n.mined.clear();
        n.branched_at = n.height;
        n.branch += 1;
        n.height += 2;
    }
    f.lane.observe_once().await?;
    f.node
        .lock()
        .expect("fixture")
        .returned_receipt
        .as_mut()
        .expect("fixture receipt")["providerDiagnostic"] = json!("stale backend");
    for _ in 0..2 {
        f.lane.send_once().await?;
        f.node.lock().expect("fixture").height += 2;
    }
    let s = get(&f.app, &id).await?;

    assert_eq!(s["canonicality"], "orphaned");
    assert_eq!(s["active_sends"], true);
    assert_eq!(s["broadcast_calls"], 3);
    f.node.lock().expect("fixture").returned_receipt = None;
    f.lane.send_once().await?;
    assert_eq!(get(&f.app, &id).await?["broadcast_calls"], 4);
    assert!(
        f.node
            .lock()
            .expect("fixture")
            .sends
            .windows(2)
            .all(|pair| pair[0] == pair[1])
    );
    f.close().await
}

/// A single stalled provider call must not delay publication of another request's ready receipt.
#[tokio::test]
async fn ready_receipt_finalizes_while_second_lookup_is_stalled() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let first = submit_and_send(&f, "ready").await?;
    let second = submit_and_send(&f, "stalled").await?;
    let gate = RpcGate {
        method: "eth_getTransactionReceipt",
        argument: Some(get(&f.app, &second).await?["attempt_hashes"][0].clone()),
        entered: Default::default(),
        release: Default::default(),
    };
    {
        let mut node = f.node.lock().expect("fixture");
        node.mine();
        node.finalized = node.height;
        node.rpc_gate = Some(gate.clone());
    }
    let mut listener = sqlx::postgres::PgListener::connect_with(&f.pool).await?;
    listener.listen(&f.schema).await?;
    sqlx::raw_sql(
        "CREATE FUNCTION tell_final() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN PERFORM pg_notify(TG_TABLE_SCHEMA,NEW.id::text); RETURN NULL; END $$;
        CREATE TRIGGER tell_final AFTER UPDATE OF stage ON intents FOR EACH ROW
        WHEN (NEW.idem_key='ready' AND NEW.stage='final') EXECUTE FUNCTION tell_final()",
    )
    .execute(&f.pool)
    .await?;
    let lane = f.lane.clone();
    let mut pass = tokio::spawn(async move { lane.observe_once().await });
    gate.entered.notified().await;
    tokio::select! {
        result = &mut pass => { result??; eyre::bail!("observer finished before stalled receipt was released"); }
        result = listener.recv() => { result?; }
    }
    assert_eq!(get(&f.app, &first).await?["stage"], "final");
    assert_eq!(get(&f.app, &second).await?["stage"], "tracking");
    gate.release.notify_one();
    pass.await??;
    assert_eq!(get(&f.app, &second).await?["stage"], "final");
    drop(listener);
    f.close().await
}

/// Observe 65 attempts to catch a skipped item just beyond the first 64-entry page.
#[tokio::test]
async fn receipt_observation_finishes_across_page_boundaries() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let body = intent("slow", address(KEY_A)?);
    for i in 0..65 {
        post(&f.app, &format!("page-{i}"), body.clone()).await?;
    }
    f.lane.send_once().await?;
    {
        let mut node = f.node.lock().expect("fixture");
        assert_eq!(node.sends.len(), 65);
        node.mine();
        node.finalized = node.height;
    }
    f.lane.observe_once().await?;
    let finals: i64 = sqlx::query_scalar("SELECT count(*) FROM intents WHERE stage='final'")
        .fetch_one(&f.pool)
        .await?;
    assert_eq!(finals, 65);
    f.close().await
}

/// Two receipts on one branch should share parent lookups within an observation pass.
#[tokio::test]
async fn receipt_batch_walks_each_shared_parent_once() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let body = intent("slow", address(KEY_A)?);
    let first = post(&f.app, "first", body.clone()).await?;
    let second = post(&f.app, "second", body).await?;
    f.lane.send_once().await?;
    {
        let mut n = f.node.lock().expect("fixture");
        n.mine();
        n.height += 3;
        n.ancestor_reads = 0;
    }
    f.lane.observe_once().await?;
    let reads = f.node.lock().expect("fixture").ancestor_reads;

    assert_eq!(get(&f.app, &first).await?["stage"], "included");
    assert_eq!(get(&f.app, &second).await?["stage"], "included");
    assert_eq!(reads, 4);
    f.close().await
}

/// Dispute an effective price above the signed fee cap before exposing the receipt.
#[tokio::test]
async fn receipt_must_fit_the_signed_execution_envelope() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let id = post(&f.app, "review", intent("slow", address(KEY_A)?)).await?;
    f.lane.send_once().await?;
    let signed = get(&f.app, &id).await?;
    {
        let mut n = f.node.lock().expect("fixture");
        let tx = consensus::TxEnvelope::decode_2718(&mut n.sends[0].as_ref())?;
        assert_eq!(tx.max_fee_per_gas(), 12);
        n.mine();
        n.finalized = n.height;
        let mut r = n.execute(
            &json!({"method":"eth_getTransactionReceipt","params":[signed["attempt_hashes"][0]]}),
        )?;
        r["effectiveGasPrice"] = json!("0xd");
        n.returned_receipt = Some(r);
    }
    f.lane.observe_once().await?;
    let s = get(&f.app, &id).await?;
    assert_eq!(s["stage"], "disputed");
    assert_eq!(s["reason"], "receipt_mismatch");
    assert_eq!(s["receipt"], Value::Null);
    assert_eq!(s["lane_frozen"], true);
    f.close().await
}

/// Refuse an oversized gas estimate without leaving a nonce gap for the next valid request.
#[tokio::test]
async fn over_limit_gas_is_refused_before_nonce_allocation() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    f.node.lock().expect("fixture").estimate = 1_800_000;
    let id = post(&f.app, "review", intent("slow", address(KEY_A)?)).await?;
    f.lane.send_once().await?;
    let s = get(&f.app, &id).await?;
    {
        let n = f.node.lock().expect("fixture");
        assert_eq!(n.block(n.height)["gasLimit"], "0x1e8480");
        assert!(n.sends.is_empty());
    }
    assert_eq!(s["stage"], "refused");
    assert_eq!(s["reason"], "gas_limit_exceeded");
    assert_eq!(s["nonce"], Value::Null);
    assert_eq!(s["broadcast_calls"], 0);

    {
        let mut n = f.node.lock().expect("fixture");
        n.advance_with_gas_limit(20_000_000);
        n.estimate = 14_000_000;
    }
    let body = intent("slow", address(KEY_A)?);
    let above_profile = post(&f.app, "above-profile", body.clone()).await?;
    f.lane.send_once().await?;
    let refused = get(&f.app, &above_profile).await?;
    assert_eq!(refused["reason"], "gas_limit_exceeded");
    assert_eq!(refused["nonce"], Value::Null);
    {
        let mut n = f.node.lock().expect("fixture");
        n.advance_with_gas_limit(2_000_000);
        n.estimate = 1_666_666;
    }
    let at_limit = post(&f.app, "at-limit", body).await?;
    f.lane.send_once().await?;
    let accepted = get(&f.app, &at_limit).await?;
    assert_eq!(accepted["nonce"], "0");
    assert_eq!(accepted["broadcast_calls"], 1);
    f.close().await
}

/// An exhausted attempt still depends on its reservation checkpoint, even if its acknowledgement
/// was lost.
#[tokio::test]
async fn exhausted_owner_still_audits_its_reservation_checkpoint() -> eyre::Result<()> {
    let f = LaneFixture::new(1).await?;
    let id = post(&f.app, "review", intent("slow", address(KEY_A)?)).await?;
    f.lane.send_once().await?;
    let before = get(&f.app, &id).await?;
    assert_eq!(before["reason"], "attempt_budget_exhausted");
    assert_eq!(before["history"], json!([]));

    // Both requests have one dispatch slot. Only the second RPC reply reaches the sender.
    let acknowledged = submit_and_send(&f, "acknowledged").await?;
    let view = get(&f.app, &acknowledged).await?;
    assert_eq!(view["reason"], "attempt_budget_exhausted");
    assert_eq!(view["active_sends"], false);
    assert_eq!(view["receipt"], Value::Null);
    assert_eq!(
        view["history"],
        json!([{
            "submission":"rpc_acknowledged", "broadcast_call":1, "transaction_hash":view["attempt_hashes"][0]
        }])
    );
    let old: String = sqlx::query_scalar("SELECT checkpoint->>'hash' FROM sender_lanes")
        .fetch_one(&f.pool)
        .await?;
    {
        let mut n = f.node.lock().expect("fixture");
        n.branched_at = n.finalized;
        n.branch += 1;
        assert_ne!(old, n.hash(n.finalized).to_string());
    }
    f.lane.send_once().await?;
    f.lane.observe_once().await?;
    let s = get(&f.app, &id).await?;
    assert_eq!(s["active_sends"], false);
    assert_eq!(s["lane_frozen"], true);
    assert_eq!(s["stage"], "tracking");
    assert_eq!(
        s["revision"].as_i64(),
        before["revision"].as_i64().map(|n| n + 1)
    );
    f.lane.observe_once().await?;
    assert_eq!(get(&f.app, &id).await?["revision"], s["revision"]);
    f.close().await
}

/// Publish verified descendants provisionally while a missing older parent prevents finality.
#[tokio::test]
async fn unavailable_parent_preserves_verified_descendants() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let id = post(&f.app, "partial-proof", intent("slow", address(KEY_A)?)).await?;
    f.lane.send_once().await?;
    {
        let mut n = f.node.lock().expect("fixture");
        n.mine();
        n.height += 2;
        n.missing_parent = Some(1);
    }
    let error = f.lane.observe_once().await.unwrap_err();
    assert!(error.to_string().contains("missing ancestor"), "{error}");
    let provisional = get(&f.app, &id).await?;
    assert_eq!(provisional["stage"], "included");
    assert_eq!(provisional["canonicality"], "canonical");
    {
        let mut n = f.node.lock().expect("fixture");
        n.missing_parent = None;
        n.finalized = n.height;
    }
    f.lane.observe_once().await?;
    assert_eq!(get(&f.app, &id).await?["stage"], "final");
    f.close().await
}

/// Validate restored finals before GET can serve a corrupt receipt alongside a valid one.
#[tokio::test]
async fn restart_checks_saved_receipts_before_serving_get() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let body = intent("slow", address(KEY_A)?);
    let bad = post(&f.app, "legacy", body.clone()).await?;
    let good = post(&f.app, "valid", body).await?;
    f.lane.send_once().await?;
    {
        let mut n = f.node.lock().expect("fixture");
        n.mine();
        n.finalized = n.height;
    }
    f.lane.observe_once().await?;
    let old = get(&f.app, &bad).await?;
    assert_eq!(old["stage"], "final");
    let id: uuid::Uuid = serde_json::from_value(old["id"].clone())?;
    sqlx::query("UPDATE intents SET receipt=receipt || '{\"gasUsed\":\"0x6271\",\"cumulativeGasUsed\":\"0x6271\"}'::jsonb WHERE id=$1")
        .bind(id).execute(&f.pool).await?;
    let app = f.reopen().await?;
    let disputed = get(&app, &bad).await?;
    assert_eq!(disputed["stage"], "disputed");
    assert_eq!(disputed["reason"], "receipt_mismatch");
    assert_eq!(disputed["finality"], "unconfirmed");
    assert_eq!(disputed["lane_frozen"], true);
    assert_eq!(get(&app, &good).await?["stage"], "final");
    let reopened = f.reopen().await?;
    assert_eq!(
        get(&reopened, &bad).await?["revision"],
        disputed["revision"]
    );
    f.close().await
}

/// Compare saved publication data with earlier observations to detect conflicting execution
/// evidence.
#[tokio::test]
async fn restart_disputes_receipts_that_conflict_with_saved_observations() -> eyre::Result<()> {
    for change in [
        json!({"from":address(KEY_B)?}),
        json!({"to":address(KEY_B)?}),
        json!({"status":"0x2"}),
        json!({"status":"0x0"}),
        json!({"logs":[event_log(Some(0))]}),
        json!({"blockNumber":"0xff"}),
    ] {
        let f = LaneFixture::new(4).await?;
        let path = submit_and_finalize(&f).await?;
        sqlx::query("UPDATE intents SET receipt=receipt || $1 WHERE idem_key='first-final'")
            .bind(change)
            .execute(&f.pool)
            .await?;
        let app = f.reopen().await?;
        let view = get(&app, &path).await?;
        assert_eq!(view["stage"], "disputed");
        assert_eq!(view["lane_frozen"], true);
        f.close().await?;
    }
    Ok(())
}

/// Merge compatible optional fields at restart without changing the revision on each subsequent
/// restart.
#[tokio::test]
async fn restart_restores_compatible_optional_receipt_evidence_once() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let path = submit_and_finalize(&f).await?;
    sqlx::query(
        "UPDATE observations SET evidence=jsonb_set(evidence,'{receipt,type}','\"0x2\"')
        WHERE evidence ? 'receipt'",
    )
    .execute(&f.pool)
    .await?;
    let app = f.reopen().await?;
    let restored = get(&app, &path).await?;
    assert_eq!(restored["stage"], "final");
    assert_eq!(restored["receipt"]["type"], "0x2");
    let app = f.reopen().await?;
    assert_eq!(get(&app, &path).await?["revision"], restored["revision"]);
    f.close().await
}

/// Save the retry slot until the signed gas limit fits a block again.
#[tokio::test]
async fn lower_gas_limit_defers_replay_without_spending_another_call() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let id = post(&f.app, "recover", intent("slow", address(KEY_A)?)).await?;
    f.lane.send_once().await?;
    {
        let mut n = f.node.lock().expect("fixture");
        n.height += 1;
        n.advance_with_gas_limit(25_199);
    }
    f.lane.send_once().await?;
    let pending = get(&f.app, &id).await?;
    assert_eq!(pending["reason"], "waiting_for_gas_limit");
    assert_eq!(pending["stage"], "tracking");
    assert_eq!(pending["broadcast_calls"], 1);
    f.node
        .lock()
        .expect("fixture")
        .advance_with_gas_limit(25_200);
    f.lane.send_once().await?;
    assert_eq!(get(&f.app, &id).await?["broadcast_calls"], 2);
    {
        let n = f.node.lock().expect("fixture");
        assert_eq!(n.sends.len(), 2);
        assert_eq!(n.sends[0], n.sends[1]);
    }
    f.close().await
}

/// Wait out a base fee above the cap and allow identical bytes once the cap is sufficient.
#[tokio::test]
async fn base_fee_spike_preserves_retry_budget_until_recovery() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let path = submit_and_send(&f, "fee-spike").await?;
    for _ in 0..3 {
        {
            let mut node = f.node.lock().expect("fixture");
            node.height += 2;
            node.block_fee_override = Some((node.height, 30));
        }
        f.lane.send_once().await?;
        let view = get(&f.app, &path).await?;
        assert_eq!(view["broadcast_calls"], 1);
        assert_eq!(view["reason"], "waiting_for_base_fee");
    }
    {
        let mut node = f.node.lock().expect("fixture");
        node.pool.clear();
        // Equality at the cap is eligible for inclusion.
        node.block_fee_override = Some((node.height, 12));
    }
    f.lane.send_once().await?;
    let view = get(&f.app, &path).await?;
    assert_eq!(view["broadcast_calls"], 2);
    {
        let node = f.node.lock().expect("fixture");
        assert_eq!(node.sends.len(), 2);
        assert_eq!(node.sends[0], node.sends[1]);
    }
    f.close().await
}

/// Dispute an effective price that fits the fee cap but contradicts the inclusion block's base fee.
#[tokio::test]
async fn effective_price_must_match_the_inclusion_block() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let id = post(&f.app, "wrong-price", intent("slow", address(KEY_A)?)).await?;
    f.lane.send_once().await?;
    let sent = get(&f.app, &id).await?;
    {
        let mut n = f.node.lock().expect("fixture");
        n.mine();
        n.finalized = n.height;
        let mut r = n.execute(
            &json!({"method":"eth_getTransactionReceipt","params":[sent["attempt_hashes"][0]]}),
        )?;
        assert_eq!(r["effectiveGasPrice"], "0x7");
        r["effectiveGasPrice"] = json!("0x8");
        n.returned_receipt = Some(r);
    }
    f.lane.observe_once().await?;
    let observed = get(&f.app, &id).await?;
    assert_eq!(observed["stage"], "disputed");
    assert_eq!(observed["reason"], "receipt_fee_conflict");
    assert_eq!(observed["lane_frozen"], true);
    f.close().await
}

/// Withhold a legacy final until the block fee can be checked against its retained receipt.
#[tokio::test]
async fn legacy_final_without_a_block_fee_rechecks_before_republication() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let id = post(&f.app, "legacy-fee", intent("slow", address(KEY_A)?)).await?;
    f.lane.send_once().await?;
    {
        let mut n = f.node.lock().expect("fixture");
        n.mine();
        n.finalized = n.height;
    }
    f.lane.observe_once().await?;
    let old = get(&f.app, &id).await?;
    assert_eq!(old["stage"], "final");
    // Earlier senders kept the block hash and milestone without its base fee.
    sqlx::query("UPDATE observations SET evidence=evidence-'base_fee_per_gas' WHERE evidence ? 'base_fee_per_gas'")
        .execute(&f.pool).await?;
    let app = f.reopen().await?;
    let awaiting = get(&app, &id).await?;
    assert_eq!(awaiting["stage"], "included");
    assert_eq!(awaiting["reason"], "rechecking_block_fee");
    assert_eq!(awaiting["active_sends"], false);
    assert_eq!(awaiting["receipt"], old["receipt"]);
    assert_eq!(awaiting["lane_frozen"], false);
    // Receipt endpoint may no longer retain the transaction.
    f.node.lock().expect("fixture").hide_receipts = true;
    f.lane.observe_once().await?;
    assert_eq!(get(&app, &id).await?["stage"], "final");
    let still_final = f.reopen().await?;
    assert_eq!(get(&still_final, &id).await?["stage"], "final");
    f.close().await
}

/// Accept a reduced priority fee when the block's base fee leaves less room than the signed tip.
#[tokio::test]
async fn inclusion_base_fee_can_clip_the_signed_tip() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let id = post(&f.app, "clipped-tip", intent("slow", address(KEY_A)?)).await?;
    f.lane.send_once().await?;
    let sent = get(&f.app, &id).await?;
    {
        let mut n = f.node.lock().expect("fixture");
        let tx = consensus::TxEnvelope::decode_2718(&mut n.sends[0].as_ref())?;
        assert_eq!(tx.max_fee_per_gas(), 12);
        assert_eq!(tx.max_priority_fee_per_gas(), Some(2));
        n.mine();
        n.block_fee_override = Some((n.height, 11));
        n.height += 1;
        n.finalized = n.height;
        let mut r = n.execute(
            &json!({"method":"eth_getTransactionReceipt","params":[sent["attempt_hashes"][0]]}),
        )?;
        r["effectiveGasPrice"] = json!("0xc");
        n.returned_receipt = Some(r);
    }
    f.lane.observe_once().await?;
    let view = get(&f.app, &id).await?;
    assert_eq!(view["stage"], "final");
    assert_eq!(view["receipt"]["effectiveGasPrice"], "0xc");
    f.close().await
}

/// Admit a transfer and run one send pass so the test controls when mining and observation begin.
async fn submit_and_send(f: &LaneFixture, key: &str) -> eyre::Result<String> {
    let path = post(&f.app, key, intent("slow", address(KEY_A)?)).await?;
    f.lane.send_once().await?;
    Ok(path)
}

/// A send pass should probe receipts only for attempts eligible for another dispatch.
#[tokio::test]
async fn only_eligible_retries_poll_receipts_in_the_send_worker() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    for key in ["a", "b", "c", "d"] {
        post(&f.app, key, intent("slow", address(KEY_A)?)).await?;
    }
    f.lane.send_once().await?;
    f.lane.send_once().await?;
    assert_eq!(f.node.lock().expect("fixture").receipt_reads, 0);
    f.lane.observe_once().await?;
    {
        let mut n = f.node.lock().expect("fixture");
        assert_eq!((n.receipt_reads, n.sends.len()), (4, 4));
        n.height += 1;
    }
    f.lane.send_once().await?;
    {
        let mut n = f.node.lock().expect("fixture");
        assert_eq!((n.receipt_reads, n.sends.len()), (4, 4));
        n.height += 1;
    }
    f.lane.send_once().await?;
    {
        let n = f.node.lock().expect("fixture");
        assert_eq!((n.receipt_reads, n.sends.len()), (8, 8));
    }
    f.close().await
}

/// Build one otherwise identical event with or without a provider-supplied log index.
fn event_log(index: Option<u64>) -> Value {
    let mut log = json!({"address":primitives::Address::ZERO,"topics":[],"data":"0x"});
    if let Some(index) = index {
        log["logIndex"] = json!(format!("0x{index:x}"));
    }
    log
}

/// Prevent a receipt with a bloom inconsistent with its events from reaching the solver.
#[tokio::test]
async fn inconsistent_log_bloom_disputes_receipt_before_publication() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let path = submit_and_send(&f, "log-summary").await?;
    let sent = get(&f.app, &path).await?;
    {
        let mut n = f.node.lock().expect("fixture");
        n.mine();
        n.finalized = n.height;
        let mut receipt = n.execute(
            &json!({"method":"eth_getTransactionReceipt","params":[sent["attempt_hashes"][0]]}),
        )?;
        receipt["logs"] = json!([event_log(Some(0))]);
        receipt["logsBloom"] = json!(primitives::Bloom::ZERO);
        n.returned_receipt = Some(receipt);
    }
    f.lane.observe_once().await?;
    let view = get(&f.app, &path).await?;
    assert_eq!(view["stage"], "disputed");
    assert_eq!(view["lane_frozen"], true);
    assert!(view["receipt"].is_null());
    assert!(
        view["history"]
            .as_array()
            .expect("history")
            .iter()
            .any(|e| e["invalid_receipt"]["logsBloom"] == json!(primitives::Bloom::ZERO))
    );
    f.close().await
}

/// Reject ambiguous event order before the solver can act on duplicate or reversed positions.
#[tokio::test]
async fn duplicate_and_descending_log_indices_cannot_be_published() -> eyre::Result<()> {
    for last in [0x10, 0x0f] {
        let f = LaneFixture::new(4).await?;
        let path = submit_and_send(&f, "logs").await?;
        let sent = get(&f.app, &path).await?;
        {
            let mut n = f.node.lock().expect("fixture");
            n.mine();
            n.finalized = n.height;
            let mut receipt = n.execute(
                &json!({"method":"eth_getTransactionReceipt","params":[sent["attempt_hashes"][0]]}),
            )?;
            receipt["logs"] = json!([
                event_log(Some(0x10)),
                event_log(None),
                event_log(Some(last))
            ]);
            n.returned_receipt = Some(receipt);
        }
        f.lane.observe_once().await?;
        let view = get(&f.app, &path).await?;
        assert_eq!(view["stage"], "disputed");
        assert_eq!(view["reason"], "receipt_mismatch");
        assert!(view["receipt"].is_null());
        f.close().await?;
    }
    Ok(())
}

/// Merge previously missing log indices and preserve any resulting ordering conflict through
/// restart.
#[tokio::test]
async fn log_enrichment_checks_indices_across_observations_and_restart() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let path = submit_and_send(&f, "logs").await?;
    let sent = get(&f.app, &path).await?;
    let mut receipt = {
        let mut n = f.node.lock().expect("fixture");
        n.mine();
        n.execute(
            &json!({"method":"eth_getTransactionReceipt","params":[sent["attempt_hashes"][0]]}),
        )?
    };
    receipt["logs"] = json!([event_log(Some(0xf)), event_log(None)]);
    f.node.lock().expect("fixture").returned_receipt = Some(receipt.clone());
    f.lane.observe_once().await?;
    assert_eq!(get(&f.app, &path).await?["canonicality"], "canonical");
    receipt["logs"] = json!([event_log(None), event_log(Some(0xf))]);
    f.node.lock().expect("fixture").returned_receipt = Some(receipt);
    f.lane.observe_once().await?;
    assert_eq!(get(&f.app, &path).await?["reason"], "conflicting_receipt");
    f.close().await?;

    let f = LaneFixture::new(4).await?;
    let path = submit_and_finalize(&f).await?;
    let id: uuid::Uuid = serde_json::from_value(get(&f.app, &path).await?["id"].clone())?;
    sqlx::query("UPDATE intents SET receipt=jsonb_set(receipt,'{logs}',$2) WHERE id=$1")
        .bind(id)
        .bind(json!([event_log(Some(2)), event_log(Some(2))]))
        .execute(&f.pool)
        .await?;
    let app = f.reopen().await?;
    assert_eq!(get(&app, &path).await?["stage"], "disputed");
    f.close().await
}

/// Establish a published final as the baseline for restart and history-conflict tests.
async fn submit_and_finalize(f: &LaneFixture) -> eyre::Result<String> {
    let path = submit_and_send(f, "first-final").await?;
    {
        let mut n = f.node.lock().expect("fixture");
        n.mine();
        n.finalized = n.height;
    }
    f.lane.observe_once().await?;
    assert_eq!(get(&f.app, &path).await?["stage"], "final");
    Ok(path)
}

/// A consumed nonce stops retries, but a missing receipt still ties up the reserved native funds.
#[tokio::test]
async fn consumed_nonce_with_missing_receipt_keeps_native_hold() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    f.node.lock().expect("fixture").balance_wei = 500_000;
    let first = submit_and_send(&f, "first").await?;
    {
        let mut n = f.node.lock().expect("fixture");
        n.mine();
        n.finalized = n.height;
        n.hide_receipts = true;
    }
    f.lane.observe_once().await?;
    let second = submit_and_send(&f, "second").await?;
    assert_eq!(
        get(&f.app, &first).await?["reason"],
        "finalized_nonce_consumed"
    );
    let waiting = get(&f.app, &second).await?;
    assert_eq!(waiting["reason"], "waiting_for_native_funds");
    assert_eq!(waiting["broadcast_calls"], 0);
    f.node.lock().expect("fixture").hide_receipts = false;
    f.lane.observe_once().await?;
    f.lane.send_once().await?;
    assert_eq!(get(&f.app, &first).await?["stage"], "final");
    let sent = get(&f.app, &second).await?;
    assert_eq!(sent["nonce"], "1");
    assert_eq!(sent["broadcast_calls"], 1);
    f.close().await
}

/// Reconstruct legacy ownership before trusting a checkpoint that could conceal an unauthorized
/// nonce.
#[tokio::test]
async fn upgraded_lane_proves_older_nonce_ownership_before_using_checkpoint() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let path = submit_and_finalize(&f).await?;
    sqlx::query("UPDATE sender_lanes SET verified_owner_nonce=NULL")
        .execute(&f.pool)
        .await?;
    sqlx::query("UPDATE intents SET calls=0,owned=false WHERE idem_key='first-final'")
        .execute(&f.pool)
        .await?;
    f.lane.observe_once().await?;
    let disputed = get(&f.app, &path).await?;
    assert_eq!(disputed["lane_frozen"], true);
    assert_eq!(
        get(&f.app, &submit_and_send(&f, "after-gap").await?).await?["broadcast_calls"],
        0
    );
    f.close().await
}

/// A competing checkpoint commit must not erase the evidence that a worker saw a fork.
#[tokio::test]
async fn concurrent_checkpoint_keeps_the_report_that_proved_a_fork() -> eyre::Result<()> {
    for height in [1, 2] {
        let f = LaneFixture::new(4).await?;
        {
            let mut node = f.node.lock().expect("fixture");
            node.height = height;
            node.finalized = height;
        }
        let path = post(&f.app, "pending", intent("slow", address(KEY_A)?)).await?;
        let mut other = f.pool.begin().await?;
        let locker: i32 = sqlx::query_scalar(
            "SELECT pg_backend_pid() FROM chain_finality WHERE chain='31337' FOR UPDATE",
        )
        .fetch_one(&mut *other)
        .await?;
        sqlx::query("INSERT INTO sender_lanes(chain,sender,checkpoint) VALUES ($1,$2,$3)")
            .bind("31337")
            .bind(address(KEY_B)?.to_string())
            .bind(json!({"height":1,"hash":primitives::B256::ZERO,"nonce":0,"balance_wei":"0"}))
            .execute(&mut *other)
            .await?;

        let lane = f.lane.clone();
        let send = tokio::spawn(async move { lane.send_once().await });
        // Commit the competing pin only after the sender has read the old pins and requested the lock.
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let waiting: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT FROM pg_stat_activity
                     WHERE $1=ANY(pg_blocking_pids(pid)))",
                )
                .bind(locker)
                .fetch_one(&f.pool)
                .await?;
                if waiting {
                    return Ok::<(), sqlx::Error>(());
                }
                tokio::task::yield_now().await;
            }
        })
        .await??;
        other.commit().await?;
        send.await??;
        let view = get(&f.app, &path).await?;
        assert_eq!(view["lane_frozen"], true);
        assert_eq!(view["broadcast_calls"], 0);
        f.close().await?;
    }
    Ok(())
}

/// A finalized fork affects all accounts on that chain and must remain visible after restart.
#[tokio::test]
async fn finalized_hash_conflict_quarantines_all_senders_on_one_chain() -> eyre::Result<()> {
    for reported_height in [2, 3] {
        let f = LaneFixture::new(4).await?;
        let accounts = json!([{"name":"slow","chain_id":31337,"rpc_env":"RPC","finality":"finalized_head","retry_heads":2,
            "senders":[{"address":address(KEY_A)?,"key_env":"A","fee_ceiling_wei":"3000000000000000"},
                       {"address":address(KEY_B)?,"key_env":"B","fee_ceiling_wei":"3000000000000000"}]}]);
        // Restore both senders together to check that quarantine survives a restart.
        let load = || {
            config::lanes(&accounts.to_string(), |key| match key {
                "RPC" => Some(f.rpc_url.clone()),
                "A" => Some(KEY_A.to_owned()),
                "B" => Some(KEY_B.to_owned()),
                _ => None,
            })
        };
        let (app, lanes) = load()?.restore(f.pool.clone()).await?.into_parts();
        let first = submit_and_finalize(&f).await?;
        {
            let mut node = f.node.lock().expect("fixture");
            node.height = 1;
            node.finalized = 1;
            node.branched_at = 2;
            node.branch = 1;
            node.mined.clear();
        }
        let second = post(&app, "second-sender", intent("slow", address(KEY_B)?)).await?;
        lanes[1].send_once().await?;
        {
            let mut node = f.node.lock().expect("fixture");
            node.mine();
            node.height = reported_height;
            node.finalized = reported_height;
        }
        lanes[1].observe_once().await?;
        let a = get(&app, &first).await?;
        let b = get(&app, &second).await?;
        assert_eq!(a["stage"], "disputed");
        assert_eq!(a["reason"], "finalized_history_conflict");
        assert_eq!(b["stage"], "included");
        assert_eq!(b["lane_frozen"], true);
        let (reopened, _) = load()?.restore(f.pool.clone()).await?.into_parts();
        assert_eq!(get(&reopened, &first).await?, a);
        f.close().await?;
    }
    Ok(())
}

/// Notify sibling pollers of a lane freeze exactly once even if their own rows have not changed.
#[tokio::test]
async fn sibling_freeze_advances_the_polling_revision_once() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let first = submit_and_send(&f, "first").await?;
    let sibling = post(&f.app, "waiting", intent("slow", address(KEY_A)?)).await?;
    let before = get(&f.app, &sibling).await?;
    let sent = get(&f.app, &first).await?;
    {
        let mut n = f.node.lock().expect("fixture");
        n.mine();
        let mut receipt = n.execute(
            &json!({"method":"eth_getTransactionReceipt","params":[sent["attempt_hashes"][0]]}),
        )?;
        receipt["status"] = json!("0x2");
        n.returned_receipt = Some(receipt);
    }
    f.lane.observe_once().await?;
    let after = get(&f.app, &sibling).await?;
    assert_eq!(before["active_sends"], true);
    assert_eq!(after["active_sends"], false);
    assert_eq!(after["lane_frozen"], true);
    assert!(after["revision"].as_i64().unwrap() > before["revision"].as_i64().unwrap());
    assert_eq!(after["lane_revision"], 1);
    f.lane.observe_once().await?;
    assert_eq!(get(&f.app, &sibling).await?["revision"], after["revision"]);
    f.close().await
}

/// Continue collecting evidence for already sent work after another request freezes the lane.
#[tokio::test]
async fn frozen_lane_keeps_observing_other_sent_requests() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let first = submit_and_finalize(&f).await?;
    let sibling = submit_and_send(&f, "sibling").await?;
    let id: uuid::Uuid = serde_json::from_value(get(&f.app, &first).await?["id"].clone())?;
    sqlx::query("UPDATE intents SET receipt=jsonb_set(receipt,'{gasUsed}','\"0x0\"') WHERE id=$1")
        .bind(id)
        .execute(&f.pool)
        .await?;
    let app = f.reopen().await?;
    assert_eq!(get(&app, &first).await?["stage"], "disputed");
    {
        let mut n = f.node.lock().expect("fixture");
        n.mine();
        n.finalized = n.height;
    }
    f.lane.observe_once().await?;
    let view = get(&app, &sibling).await?;
    assert_eq!(view["canonicality"], "canonical");
    assert_eq!(view["stage"], "included");
    assert_eq!(view["lane_frozen"], true);
    assert_eq!(view["active_sends"], false);
    f.close().await
}

/// Prevent a configuration change from silently abandoning pending sends or audits of published
/// finals.
#[tokio::test]
async fn restart_requires_every_lane_with_send_or_audit_obligations() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let (_, rpc, server) = serve(31338).await?;
    let profile = json!([{"name":"fast","chain_id":31338,"rpc_env":"RPC","finality":"finalized_head","retry_heads":2,
        "senders":[{"address":address(KEY_B)?,"key_env":"KEY","fee_ceiling_wei":"3000000000000"}]}]);
    // Omit the original lane to test which outstanding obligations block startup.
    let other = || {
        config::lanes(&profile.to_string(), |k| match k {
            "KEY" => Some(KEY_B.to_owned()),
            "RPC" => Some(rpc.clone()),
            _ => None,
        })
    };
    // An idle lane can be omitted. Later its work needs the original chain and signer.
    drop(other()?.restore(f.pool.clone()).await?);
    let path = submit_and_send(&f, "in-flight").await?;
    for stage in ["tracking", "final"] {
        let error = other()?
            .restore(f.pool.clone())
            .await
            .map(|_| ())
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains(&format!("chain 31337 sender {}", address(KEY_A)?))
        );
        let app = f.reopen().await?;
        assert_eq!(get(&app, &path).await?["stage"], stage);
        if stage == "tracking" {
            {
                let mut n = f.node.lock().expect("fixture");
                n.mine();
                n.finalized = n.height;
            }
            f.lane.observe_once().await?;
        }
    }
    server.abort();
    f.close().await
}

/// A proven finalized fork must trigger a dispute even when the nonce endpoint is unavailable.
#[tokio::test]
async fn conflicting_finalized_header_disputes_during_nonce_outage() -> eyre::Result<()> {
    for advance_checkpoint in [false, true] {
        let f = LaneFixture::new(4).await?;
        let path = submit_and_finalize(&f).await?;
        let original = get(&f.app, &path).await?;
        if advance_checkpoint {
            {
                let mut n = f.node.lock().expect("fixture");
                n.mine();
                n.finalized = 3;
            }
            f.lane.observe_once().await?;
            for stale in [0, 2] {
                // Height 0 has no retained proof; height 2 matches the published final.
                f.node.lock().expect("fixture").finalized = stale;
                f.lane.observe_once().await?;
                assert_eq!(get(&f.app, &path).await?, original);
                let height: String =
                    sqlx::query_scalar("SELECT checkpoint->>'height' FROM sender_lanes")
                        .fetch_one(&f.pool)
                        .await?;
                assert_eq!(height, "3");
            }
        }
        {
            let mut n = f.node.lock().expect("fixture");
            n.branch = 1;
            n.branched_at = n.finalized;
            n.nonce_unavailable = true;
        }
        assert!(f.lane.observe_once().await.is_err());
        let view = get(&f.app, &path).await?;
        assert_eq!(view["stage"], "disputed");
        assert_eq!(view["reason"], "finalized_history_conflict");
        assert_eq!(view["lane_frozen"], true);
        let dispute = view["history"]
            .as_array()
            .expect("history")
            .last()
            .expect("conflict evidence");
        assert_eq!(dispute["previous"]["height"], 2);
        assert_eq!(
            dispute["previous"]["hash"],
            original["receipt"]["blockHash"]
        );
        f.close().await?;
    }
    Ok(())
}

/// Keep provisional evidence visible without letting a stale fork certify or retract canonical
/// inclusion.
#[tokio::test]
async fn canonical_receipt_must_extend_durable_finality() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let first = submit_and_finalize(&f).await?;
    let second = submit_and_send(&f, "second").await?;
    {
        let mut n = f.node.lock().expect("fixture");
        n.branched_at = 2;
        n.branch = 1;
        n.finalized = 1;
        n.mine();
    }
    f.lane.observe_once().await?;
    let original = get(&f.app, &first).await?;
    assert_eq!(original["stage"], "final");
    assert_eq!(original["lane_frozen"], false);
    let provisional = get(&f.app, &second).await?;
    assert_eq!(provisional["stage"], "included");
    assert_eq!(provisional["canonicality"], "unknown");
    assert!(provisional["receipt"].is_object());
    // First establish the compatible inclusion, then ask a stale fork to retract it.
    f.node.lock().expect("fixture").branch = 0;
    f.lane.observe_once().await?;
    let compatible = get(&f.app, &second).await?;
    assert_eq!(compatible["canonicality"], "canonical");
    {
        let mut n = f.node.lock().expect("fixture");
        n.branch = 1;
        n.hide_receipts = true;
    }
    f.lane.observe_once().await?;
    let unchanged = get(&f.app, &second).await?;
    assert_eq!(unchanged["canonicality"], "canonical");
    assert_eq!(unchanged["receipt"], compatible["receipt"]);
    {
        let mut n = f.node.lock().expect("fixture");
        n.branch = 0;
        n.finalized = n.height;
    }
    f.lane.observe_once().await?;
    assert_eq!(get(&f.app, &second).await?["stage"], "final");
    f.close().await
}

/// Compare the saved block contents even when the provider's finalized tag falls behind the anchor.
#[tokio::test]
async fn saved_anchor_checks_block_contents_when_finalized_tag_regresses() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let first = submit_and_finalize(&f).await?;
    let second = submit_and_send(&f, "second").await?;
    {
        let mut n = f.node.lock().expect("fixture");
        let saved_height = n.finalized;
        n.mine();
        n.finalized = 1;
        // The latest ancestry repeats the saved hash with a different header.
        n.gas_limits.insert(saved_height, 3_000_000);
    }
    f.lane.observe_once().await?;
    let original = get(&f.app, &first).await?;
    assert_eq!(original["stage"], "disputed");
    assert_eq!(original["reason"], "finalized_history_conflict");
    let provisional = get(&f.app, &second).await?;
    assert_eq!(provisional["lane_frozen"], true);
    assert_eq!(provisional["canonicality"], "unknown");
    assert!(provisional["receipt"].is_object());
    f.close().await
}

/// Retain a new inclusion across a failed branch check and reassess it once the provider recovers.
#[tokio::test]
async fn retained_reinclusion_is_reassessed_after_rpc_recovers() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let path = submit_and_send(&f, "move").await?;
    f.node.lock().expect("fixture").mine();
    f.lane.observe_once().await?;
    let a = get(&f.app, &path).await?;
    let b_hash = {
        let mut n = f.node.lock().expect("fixture");
        let (_, sender, nonce, hash) = n.mined.pop().expect("transaction in A");
        n.branched_at = 2;
        n.branch += 1;
        n.height = 4;
        n.mined.push((3, sender, nonce, hash));
        n.missing_parent = Some(3);
        n.hash(3)
    };
    assert!(f.lane.observe_once().await.is_err());
    let partial = get(&f.app, &path).await?;
    assert_eq!(partial["receipt"], a["receipt"]);
    assert!(
        partial["history"]
            .as_array()
            .expect("history")
            .iter()
            .any(|e| e["receipt"]["blockHash"] == json!(b_hash))
    );
    {
        let mut n = f.node.lock().expect("fixture");
        n.missing_parent = None;
        n.hide_receipts = true;
        n.finalized = n.height;
    }
    for _ in 0..3 {
        f.lane.observe_once().await?;
    }
    let view = get(&f.app, &path).await?;
    f.close().await?;
    assert_eq!(
        (view["stage"].clone(), view["receipt"]["blockHash"].clone()),
        (json!("final"), json!(b_hash))
    );
    Ok(())
}

/// A higher balance at an unchanged finalized hash cannot fund another reservation.
#[tokio::test]
async fn finalized_balance_cannot_increase_at_the_same_hash() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    f.node.lock().expect("fixture").balance_wei = 400_000;
    let first = submit_and_send(&f, "first").await?;
    assert_eq!(get(&f.app, &first).await?["broadcast_calls"], 1);
    let hash = f.node.lock().expect("fixture").hash(1);
    f.node.lock().expect("fixture").balance_wei = 1_000_000;
    let second = submit_and_send(&f, "second").await?;
    let view = get(&f.app, &second).await?;
    assert_eq!(f.node.lock().expect("fixture").hash(1), hash);
    let held: String = sqlx::query_scalar("SELECT sum(native_hold)::text FROM intents WHERE owned")
        .fetch_one(&f.pool)
        .await?;
    let history = get(&f.app, &first).await?["history"].clone();
    assert!(
        history
            .as_array()
            .expect("history")
            .iter()
            .any(|e| e["previous"]["balance_wei"] == "400000"
                && e["reported"]["balance_wei"] == "1000000")
    );
    assert_eq!(view["lane_frozen"], true);
    assert_eq!(view["nonce"], Value::Null);
    assert_eq!(held, "302401");
    assert_eq!(view["broadcast_calls"], 0);
    f.close().await?;
    Ok(())
}

/// A fork during a legacy fee recheck must dispute the previously published final.
#[tokio::test]
async fn legacy_final_conflict_remains_disputed() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let path = submit_and_send(&f, "old-final").await?;
    {
        let mut n = f.node.lock().expect("fixture");
        n.mine();
        n.finalized = n.height;
    }
    f.lane.observe_once().await?;
    assert_eq!(get(&f.app, &path).await?["stage"], "final");
    sqlx::query("UPDATE observations SET evidence=evidence-'base_fee_per_gas' WHERE evidence ? 'base_fee_per_gas'").execute(&f.pool).await?;
    let app = f.reopen().await?;
    assert_eq!(get(&app, &path).await?["reason"], "rechecking_block_fee");
    {
        let mut n = f.node.lock().expect("fixture");
        n.branched_at = 2;
        n.branch += 1;
        n.mined.clear();
        n.height += 1;
        n.finalized = n.height;
    }
    f.lane.observe_once().await?;
    let view = get(&app, &path).await?;
    f.close().await?;
    assert_eq!(view["lane_frozen"], true);
    assert_eq!(
        view["stage"], "disputed",
        "reason {}, canonicality {}",
        view["reason"], view["canonicality"]
    );
    Ok(())
}

/// A compatible optional transaction type can enrich a receipt without freezing the lane.
#[tokio::test]
async fn adding_matching_optional_type_keeps_the_lane_open() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let path = submit_and_send(&f, "type").await?;
    f.node.lock().expect("fixture").mine();
    f.lane.observe_once().await?;
    let view = get(&f.app, &path).await?;
    let mut r = view["receipt"].clone();
    assert!(r.get("type").is_none());
    r["type"] = json!("0x2");
    f.node.lock().expect("fixture").returned_receipt = Some(r);
    f.lane.observe_once().await?;
    let enriched = get(&f.app, &path).await?;
    f.node.lock().expect("fixture").returned_receipt = None;
    f.lane.observe_once().await?;
    let view = get(&f.app, &path).await?;
    assert_eq!(enriched["revision"], view["revision"]);
    f.close().await?;
    assert_eq!(view["lane_frozen"], false);
    assert_eq!(view["receipt"]["type"], "0x2");
    Ok(())
}

/// Stop rebroadcasting a finalized nonce even when the provider has yet to supply its receipt.
#[tokio::test]
async fn consumed_finalized_nonce_does_not_consume_retry_budget() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let path = submit_and_send(&f, "consumed").await?;
    {
        let mut n = f.node.lock().expect("fixture");
        n.mine();
        n.height += 1;
        n.finalized = n.height;
        n.hide_receipts = true;
    }
    f.lane.send_once().await?;
    let view = get(&f.app, &path).await?;
    let checkpoint: String = sqlx::query_scalar("SELECT checkpoint->>'nonce' FROM sender_lanes")
        .fetch_one(&f.pool)
        .await?;
    let sends = f.node.lock().expect("fixture").sends.len();
    f.close().await?;
    assert_eq!(checkpoint, "1");
    assert_eq!(sends, 1);
    assert_eq!(view["broadcast_calls"], 1);
    assert_eq!(view["active_sends"], false);
    assert_eq!(view["reason"], "finalized_nonce_consumed");
    assert_eq!(view["stage"], "tracking");
    assert_eq!(view["receipt"], Value::Null);
    Ok(())
}

/// Detect unowned nonce advances during an idle audit before accepting a new checkpoint.
#[tokio::test]
async fn finalized_audit_reconciles_advancing_nonce_without_new_sends() -> eyre::Result<()> {
    let f = LaneFixture::new(1).await?;
    let path = submit_and_send(&f, "owned-zero").await?;
    {
        let mut n = f.node.lock().expect("fixture");
        n.mine();
        let own = address(KEY_A)?;
        n.mined.push((2, own, 1, primitives::B256::repeat_byte(11)));
        n.finalized = n.height;
    }
    for _ in 0..2 {
        f.lane.observe_once().await?;
    }
    let view = get(&f.app, &path).await?;
    let checkpoint: String = sqlx::query_scalar("SELECT checkpoint->>'nonce' FROM sender_lanes")
        .fetch_one(&f.pool)
        .await?;
    f.close().await?;
    assert_eq!(view["lane_frozen"], true);
    assert_eq!(checkpoint, "0");
    assert_ne!(view["stage"], "final");
    assert!(
        view["history"]
            .as_array()
            .expect("history")
            .iter()
            .any(|e| e["dispute"] == "unexplained_nonce" && e["lower"] == 0 && e["upper"] == 2)
    );
    Ok(())
}

/// Advance a retained receipt using block evidence when only the receipt endpoint fails.
#[tokio::test]
async fn saved_receipt_progresses_during_receipt_only_outage() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let path = submit_and_send(&f, "partial-outage").await?;
    f.node.lock().expect("fixture").mine();
    f.lane.observe_once().await?;
    assert_eq!(get(&f.app, &path).await?["canonicality"], "canonical");
    {
        let mut n = f.node.lock().expect("fixture");
        n.finalized = n.height;
        n.receipt_unavailable = true;
    }
    assert!(f.lane.observe_once().await.is_err());
    let view = get(&f.app, &path).await?;
    // The final receipt no longer needs a receipt lookup. Checkpoint audits continue.
    f.lane.observe_once().await?;
    let nonce: String = sqlx::query_scalar("SELECT checkpoint->>'nonce' FROM sender_lanes")
        .fetch_one(&f.pool)
        .await?;
    f.close().await?;
    assert_eq!(view["stage"], "final", "finalized nonce {nonce}");
    Ok(())
}

/// Reject impossible cumulative gas even if the transaction's individual gas use looks valid.
#[tokio::test]
async fn cumulative_gas_must_fit_the_inclusion_block() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let path = submit_and_send(&f, "block-gas").await?;
    let sent = get(&f.app, &path).await?;
    {
        let mut n = f.node.lock().expect("fixture");
        n.mine();
        n.finalized = n.height;
        let mut r = n.execute(
            &json!({"method":"eth_getTransactionReceipt","params":[sent["attempt_hashes"][0]]}),
        )?;
        assert_eq!(r["transactionIndex"], "0x0");
        assert_eq!(r["gasUsed"], "0x5208");
        assert_eq!(n.block(n.height)["gasLimit"], format!("{:#x}", 2_000_000));
        r["cumulativeGasUsed"] = json!(format!("{:#x}", 2_000_001));
        n.returned_receipt = Some(r);
    }
    f.lane.observe_once().await?;
    let v = get(&f.app, &path).await?;
    f.close().await?;
    assert_eq!(
        v["stage"], "disputed",
        "published cumulative {}, lane frozen {}",
        v["receipt"]["cumulativeGasUsed"], v["lane_frozen"]
    );
    Ok(())
}

/// A receipt may report little gas used even when the signed limit could not fit in the block.
#[tokio::test]
async fn inclusion_block_must_fit_the_signed_gas_limit() -> eyre::Result<()> {
    let f = LaneFixture::new(1).await?;
    let path = submit_and_send(&f, "gas").await?;
    {
        let mut node = f.node.lock().expect("fixture");
        node.mine();
        node.finalized = node.height;
        let height = node.height;
        assert!(node.gas_limits.insert(height, 24_000).is_none());
    }
    f.lane.observe_once().await?;
    let view = get(&f.app, &path).await?;
    assert_eq!(view["stage"], "disputed");
    assert_eq!(view["reason"], "receipt_gas_conflict");
    assert_eq!(view["lane_frozen"], true);
    f.close().await
}

/// Reopening a final must enforce the same signed gas limit as live branch assessment.
#[tokio::test]
async fn restart_checks_the_signed_gas_limit_in_saved_proof() -> eyre::Result<()> {
    let f = LaneFixture::new(1).await?;
    let path = submit_and_finalize(&f).await?;
    // 24,000 covers the reported 21,000 gas used, but the envelope reserved 25,200.
    let revised = sqlx::query(
        "UPDATE observations SET evidence=jsonb_set(evidence,'{block_gas_limit}','\"0x5dc0\"')
         WHERE evidence->>'finality'='finalized'",
    )
    .execute(&f.pool)
    .await?;
    assert_eq!(revised.rows_affected(), 1);
    let view = get(&f.reopen().await?, &path).await?;
    assert_eq!(view["stage"], "disputed");
    assert_eq!(view["reason"], "receipt_gas_conflict");
    assert_eq!(view["finality"], "unconfirmed");
    assert_eq!(view["lane_frozen"], true);
    f.close().await
}

/// Check later receipts against actual block gas used as well as the block gas limit.
#[tokio::test]
async fn later_transaction_cumulative_gas_must_fit_the_block_gas_used() -> eyre::Result<()> {
    for cumulative in ["0xa411", "0xa40f"] {
        let f = LaneFixture::new(4).await?;
        let path = submit_and_send(&f, "second-in-block").await?;
        let sent = get(&f.app, &path).await?;
        {
            let mut n = f.node.lock().expect("fixture");
            n.mined
                .push((2, address(KEY_B)?, 0, primitives::B256::repeat_byte(21)));
            n.mine();
            n.finalized = n.height;
            let mut r = n.execute(
                &json!({"method":"eth_getTransactionReceipt","params":[sent["attempt_hashes"][0]]}),
            )?;
            assert_eq!(r["transactionIndex"], "0x1");
            assert_eq!(r["cumulativeGasUsed"], "0xa410");
            r["cumulativeGasUsed"] = json!(cumulative);
            n.returned_receipt = Some(r);
        }
        f.lane.observe_once().await?;
        let view = get(&f.app, &path).await?;
        assert_eq!(view["stage"], "disputed");
        assert_eq!(view["reason"], "receipt_gas_conflict");
        f.close().await?;
    }
    Ok(())
}

/// Recheck missing gas evidence against the published final block even if the finalized tag
/// regresses.
#[tokio::test]
async fn missing_legacy_gas_proof_waits_for_the_published_final_block() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let path = submit_and_send(&f, "old-gas").await?;
    {
        let mut n = f.node.lock().expect("fixture");
        n.mine();
        n.finalized = n.height;
    }
    f.lane.observe_once().await?;
    sqlx::query(
        "UPDATE observations SET evidence=evidence-'block_gas_used'-'block_gas_limit'
        WHERE evidence->>'finality'='finalized'",
    )
    .execute(&f.pool)
    .await?;
    let app = f.reopen().await?;
    assert_eq!(get(&app, &path).await?["reason"], "rechecking_block_gas");
    {
        let mut n = f.node.lock().expect("fixture");
        n.finalized = 1;
        n.hide_receipts = true;
    }
    f.lane.observe_once().await?;
    assert_eq!(get(&app, &path).await?["reason"], "rechecking_block_gas");
    f.node.lock().expect("fixture").finalized = 2;
    f.lane.observe_once().await?;
    assert_eq!(get(&app, &path).await?["stage"], "final");
    {
        let mut n = f.node.lock().expect("fixture");
        n.branched_at = 2;
        n.branch += 1;
        n.balance_unavailable = true;
    }
    assert!(f.lane.observe_once().await.is_err());
    assert_eq!(
        get(&app, &path).await?["reason"],
        "finalized_history_conflict"
    );
    f.close().await
}

/// Two placements of the same attempt on one branch contradict nonce uniqueness.
#[tokio::test]
async fn two_inclusions_on_one_branch_dispute_the_same_attempt() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let path = submit_and_send(&f, "duplicate-on-branch").await?;
    f.node.lock().expect("fixture").mine();
    f.lane.observe_once().await?;
    let mut second = get(&f.app, &path).await?["receipt"].clone();
    {
        let mut n = f.node.lock().expect("fixture");
        let (_, sender, nonce, hash) = n.mined[0];
        n.height = 3;
        n.mined.push((3, sender, nonce, hash));
        second["blockHash"] = json!(n.hash(3));
        second["blockNumber"] = json!("0x3");
        n.returned_receipt = Some(second);
    }
    f.lane.observe_once().await?;
    let view = get(&f.app, &path).await?;
    assert_eq!(view["stage"], "disputed");
    assert_eq!(view["reason"], "block_membership_conflict");
    f.close().await
}

/// Reuse ancestry only while the head hash remains unchanged, including at the same height.
#[tokio::test]
async fn parent_rpc_count_for_two_send_passes_at_same_head() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    f.node.lock().expect("fixture").height = 33;
    submit_and_send(&f, "one").await?;
    let first = f.node.lock().expect("fixture").ancestor_reads;
    submit_and_send(&f, "two").await?;
    let total = f.node.lock().expect("fixture").ancestor_reads;
    assert_eq!((first, total), (32, 32));
    {
        let mut node = f.node.lock().expect("fixture");
        node.branched_at = 2;
        node.branch = 1;
    }
    submit_and_send(&f, "changed-head").await?;
    assert_eq!(f.node.lock().expect("fixture").ancestor_reads, 64);
    f.close().await?;
    Ok(())
}

/// Reset retry spacing only on a proven fork and preserve the original deadline and budget.
#[tokio::test]
async fn shorter_fork_restarts_retry_interval_only_after_proven_divergence() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    f.node.lock().expect("fixture").height = 10;
    let path = submit_and_send(&f, "fork-retry").await?;
    let original = get(&f.app, &path).await?;
    f.node.lock().expect("fixture").pool.clear();
    for height in [6, 7, 8] {
        f.node.lock().expect("fixture").height = height;
        f.lane.send_once().await?;
        assert_eq!(get(&f.app, &path).await?["broadcast_calls"], 1);
    }
    let independent = submit_and_send(&f, "independent").await?;
    assert_eq!(get(&f.app, &independent).await?["broadcast_calls"], 1);
    let profiles = LaneFixture::configured_lane(&f.rpc_url, 4)?;
    let (app, lane) = LaneFixture::restore(&f.pool, profiles).await?;
    {
        let mut n = f.node.lock().expect("fixture");
        n.branch = 1;
        n.branched_at = 2;
    }
    for (height, calls) in [(6, 1), (6, 1), (7, 1), (8, 2), (8, 2)] {
        f.node.lock().expect("fixture").height = height;
        lane.send_once().await?;
        let view = get(&app, &path).await?;
        assert_eq!(view["broadcast_calls"], calls);
        assert_eq!(view["attempt_hashes"], original["attempt_hashes"]);
        assert_eq!(view["send_deadline_ms"], original["send_deadline_ms"]);
        assert_eq!(
            view["broadcast_call_limit"],
            original["broadcast_call_limit"]
        );
    }
    {
        let n = f.node.lock().expect("fixture");
        assert_eq!(
            n.sends.iter().filter(|bytes| **bytes == n.sends[0]).count(),
            2
        );
    }
    f.close().await
}

/// Change the durable request while the estimator holds its original inputs. Poll both
/// futures so an early worker exit fails the test instead of leaving it waiting on the gate.
async fn update_during_preflight(f: &LaneFixture, gas: u64, update: &str) -> eyre::Result<()> {
    let gate = RpcGate {
        method: "eth_estimateGas",
        argument: None,
        entered: Default::default(),
        release: Default::default(),
    };
    {
        let mut node = f.node.lock().expect("fixture");
        node.estimate = gas;
        node.rpc_gate = Some(gate.clone());
    }
    let pass = f.lane.send_once();
    tokio::pin!(pass);
    tokio::select! {
        () = gate.entered.notified() => {}
        result = &mut pass => eyre::bail!("preflight did not reach gas estimation: {result:?}"),
    }
    assert_eq!(
        sqlx::query(update).execute(&f.pool).await?.rows_affected(),
        1
    );
    gate.release.notify_one();
    pass.await
}

/// A late refusal cannot replace an elapsed deadline with a different terminal reason.
#[tokio::test]
async fn deadline_during_preflight_wins_over_late_refusal() -> eyre::Result<()> {
    let f = LaneFixture::new(1).await?;
    let path = post(&f.app, "late", intent("slow", address(KEY_A)?)).await?;
    update_during_preflight(&f, 2_000_000, "UPDATE intents SET cutoff_ms=0").await?;
    f.lane.send_once().await?;
    let view = get(&f.app, &path).await?;
    assert_eq!(view["stage"], "expired_before_broadcast");
    assert_eq!(view["reason"], "send_deadline_elapsed");
    assert_eq!(view["broadcast_calls"], 0);
    assert_eq!(view["nonce"], Value::Null);
    assert!(f.node.lock().expect("fixture").sends.is_empty());
    f.close().await
}

/// Discard a stale gas estimate or refusal if the stored request changed while RPC was pending.
#[tokio::test]
async fn preflight_cannot_sign_or_refuse_a_different_stored_intent() -> eyre::Result<()> {
    for gas in [21_000, 14_000_000] {
        let f = LaneFixture::new(4).await?;
        let path = post(&f.app, "preflight", intent("slow", address(KEY_A)?)).await?;
        update_during_preflight(
            &f,
            gas,
            "UPDATE intents SET body=jsonb_set(body,'{value}',to_jsonb('41'::text))",
        )
        .await?;

        let status = get(&f.app, &path).await?;
        assert_eq!(status["stage"], "accepted");
        assert_eq!(status["nonce"], Value::Null);
        assert_eq!(status["broadcast_calls"], 0);
        assert!(f.node.lock().expect("fixture").sends.is_empty());
        // An older request can omit optional fields instead of storing an explicit null.
        sqlx::query("UPDATE intents SET body=body-'execution_fee_ceiling_wei'-'send_deadline_ms'")
            .execute(&f.pool)
            .await?;
        {
            let mut node = f.node.lock().expect("fixture");
            node.rpc_gate = None;
            node.estimate = 21_000;
        }
        f.lane.send_once().await?;
        assert_eq!(get(&f.app, &path).await?["broadcast_calls"], 1);
        f.close().await?;
    }
    Ok(())
}

/// A malformed estimate with both result and error must leave the request retryable and unsigned.
#[tokio::test]
async fn ambiguous_estimate_cannot_authorize_or_permanently_refuse_a_send() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let path = post(&f.app, "mixed", intent("slow", address(KEY_A)?)).await?;
    f.node.lock().expect("fixture").ambiguous_estimate = true;

    assert!(f.lane.send_once().await.is_err());
    let first = get(&f.app, &path).await?;
    assert_eq!(first["stage"], "accepted");
    assert_eq!(first["nonce"], Value::Null);
    assert_eq!(first["broadcast_calls"], 0);

    f.node.lock().expect("fixture").ambiguous_estimate = false;
    f.lane.send_once().await?;
    assert_eq!(get(&f.app, &path).await?["broadcast_calls"], 1);
    f.close().await
}

/// Detect conflicting outcomes in incomplete replies while keeping private provider details out of
/// GET.
#[tokio::test]
async fn partial_receipt_cannot_hide_a_contradictory_outcome() -> eyre::Result<()> {
    for incomplete in [false, true] {
        let f = LaneFixture::new(4).await?;
        let path = submit_and_send(&f, "conflict").await?;
        f.node.lock().expect("fixture").mine();
        f.lane.observe_once().await?;
        let mut receipt = get(&f.app, &path).await?["receipt"].clone();
        assert_eq!(receipt["status"], "0x1");
        receipt["status"] = json!("0x0");
        receipt["providerDiagnostic"] = json!("private-server-detail");
        if incomplete {
            assert!(
                receipt
                    .as_object_mut()
                    .ok_or_eyre("receipt object")?
                    .remove("effectiveGasPrice")
                    .is_some()
            );
        }
        {
            let mut n = f.node.lock().expect("fixture");
            n.finalized = n.height;
            n.returned_receipt = Some(receipt);
        }

        f.lane.observe_once().await?;
        let view = get(&f.app, &path).await?;
        assert_eq!(view["stage"], "disputed");
        assert_eq!(view["lane_frozen"], true);
        assert_eq!(view["finality"], "unconfirmed");
        assert!(!view.to_string().contains("private-server-detail"));
        let saved: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT FROM observations
            WHERE evidence->'source'->>'providerDiagnostic'='private-server-detail'
            AND evidence->'source'->>'status'='0x0')",
        )
        .fetch_one(&f.pool)
        .await?;
        assert!(saved);
        f.close().await?;
    }
    Ok(())
}

/// Treat a different transaction list at a pinned hash as a conflict even after reopening the
/// database.
#[tokio::test]
async fn same_hash_different_transactions_prevents_finality_even_after_restart() -> eyre::Result<()>
{
    for restart in [false, true] {
        let f = LaneFixture::new(4).await?;
        let path = submit_and_send(&f, "conflict").await?;
        f.node.lock().expect("fixture").mine();
        if restart {
            f.lane.observe_once().await?;
            assert_eq!(get(&f.app, &path).await?["stage"], "included");
        }
        let profiles = LaneFixture::configured_lane(&f.rpc_url, 4)?;
        let (app, lane) = LaneFixture::restore(&f.pool, profiles).await?;
        {
            let mut n = f.node.lock().expect("fixture");
            assert_eq!(n.mined.len(), 1);
            n.finalized = n.height;
            if restart {
                n.height += 1;
                n.receipt_unavailable = true;
            }
            n.omit_finalized_transactions = true;
        }

        let result = lane.observe_once().await;
        assert_eq!(result.is_err(), restart);
        let v = get(&app, &path).await?;
        assert_ne!(v["stage"], "final");
        assert_eq!(v["lane_frozen"], true);
        assert!(
            v["history"]
                .as_array()
                .ok_or_eyre("history")?
                .iter()
                .any(|e| e["dispute"] == "finalized_history_conflict"
                    && e["previous"]["hash"] == e["reported"]["hash"]
                    && e["previous"]["block"]["transaction_count"] == 1
                    && e["reported"]["block"]["transaction_count"] == 0)
        );
        f.close().await?;
    }
    Ok(())
}

/// Keep finalized block contents available to cached send checks and audits after an idle restart.
#[tokio::test]
async fn finalized_block_contents_survive_cached_send_path_and_idle_restart() -> eyre::Result<()> {
    for restart in [false, true] {
        let f = LaneFixture::new(4).await?;
        let path = submit_and_finalize(&f).await?;
        let second = submit_and_send(&f, "cache-warm").await?;
        assert_eq!(get(&f.app, &second).await?["broadcast_calls"], 1);
        f.node.lock().expect("fixture").omit_finalized_transactions = true;

        if restart {
            let profiles = LaneFixture::configured_lane(&f.rpc_url, 4)?;
            let (app, lane) = LaneFixture::restore(&f.pool, profiles).await?;
            lane.observe_once().await?;
            assert_eq!(get(&app, &path).await?["stage"], "disputed");
        } else {
            let next = submit_and_send(&f, "new-request").await?;
            assert_eq!(get(&f.app, &next).await?["broadcast_calls"], 0);
        }
        let v = get(&f.app, &path).await?;
        assert_eq!(v["stage"], "disputed");
        assert_eq!(v["lane_frozen"], true);
        f.close().await?;
    }
    Ok(())
}

/// Use retained block evidence to distinguish a stale finalized head from a proven fork after
/// restart.
#[tokio::test]
async fn regressed_finalized_head_checks_the_original_block_after_restart() -> eyre::Result<()> {
    for finalized_at_inclusion in [true, false] {
        let f = LaneFixture::new(4).await?;
        let path = submit_and_send(&f, "historical").await?;
        {
            let mut n = f.node.lock().expect("fixture");
            n.mine();
            if !finalized_at_inclusion {
                n.height += 1;
            }
            n.finalized = n.height;
        }
        f.lane.observe_once().await?;
        assert_eq!(get(&f.app, &path).await?["stage"], "final");
        {
            let mut n = f.node.lock().expect("fixture");
            n.height = 5;
            n.finalized = n.height;
        }
        f.lane.observe_once().await?;
        let profiles = LaneFixture::configured_lane(&f.rpc_url, 4)?;
        let (app, lane) = LaneFixture::restore(&f.pool, profiles).await?;
        f.node.lock().expect("fixture").finalized = 2;
        lane.observe_once().await?;
        assert_eq!(get(&app, &path).await?["stage"], "final");
        f.node.lock().expect("fixture").omit_finalized_transactions = true;
        lane.observe_once().await?;
        let conflict = get(&app, &path).await?;
        assert_eq!(conflict["stage"], "disputed");
        assert_eq!(conflict["reason"], "finalized_history_conflict");
        assert_eq!(conflict["lane_frozen"], true);
        f.close().await?;
    }
    Ok(())
}

/// Detect changed transaction order or gas data despite unchanged counts and account nonces.
#[tokio::test]
async fn idle_audit_checks_order_and_gas_even_when_count_and_nonce_match() -> eyre::Result<()> {
    for change_gas in [false, true] {
        let f = LaneFixture::new(4).await?;
        let first = submit_and_send(&f, "a").await?;
        let second = submit_and_send(&f, "b").await?;
        {
            let mut n = f.node.lock().expect("fixture");
            n.mine();
            n.finalized = n.height;
        }
        f.lane.observe_once().await?;
        for path in [&first, &second] {
            assert_eq!(get(&f.app, path).await?["stage"], "final");
        }
        {
            let mut n = f.node.lock().expect("fixture");
            assert_eq!(n.mined.len(), 2);
            if change_gas {
                let height = n.height;
                assert!(n.gas_limits.insert(height, 2_000_001).is_none());
            } else {
                n.mined.reverse();
            }
        }
        f.lane.observe_once().await?;
        for path in [&first, &second] {
            assert_eq!(get(&f.app, path).await?["stage"], "disputed");
        }
        f.close().await?;
    }
    Ok(())
}

/// Require both a final assessment and its stored anchor before restoring a published final.
#[tokio::test]
async fn restart_requires_a_finalized_assessment_and_its_pinned_anchor() -> eyre::Result<()> {
    for case in [
        "promoted",
        "provisional",
        "anchor",
        "receipt",
        "nonce",
        "claim",
        "stage",
    ] {
        let f = LaneFixture::new(4).await?;
        let path = submit_and_send(&f, "saved").await?;
        {
            let mut n = f.node.lock().expect("fixture");
            n.mine();
            if case != "promoted" {
                n.height += 1;
                n.finalized = n.height;
            }
        }
        f.lane.observe_once().await?;
        let original = get(&f.app, &path).await?;
        let corrupt = match case {
            "promoted" => {
                assert_eq!(original["stage"], "included");
                "UPDATE intents SET stage='final',finality='finalized'"
            }
            "provisional" => {
                "UPDATE observations SET evidence=evidence || '{\"finality\":\"included\"}'
                WHERE evidence->>'finality'='finalized'"
            }
            "anchor" => {
                "UPDATE observations SET evidence=evidence || '{\"anchor\":\"missing\"}'
                WHERE evidence->>'finality'='finalized'"
            }
            "receipt" => "UPDATE intents SET receipt=NULL",
            "nonce" => "UPDATE sender_lanes SET checkpoint=checkpoint || '{\"nonce\":0}'",
            "claim" => "UPDATE intents SET calls=0",
            "stage" => "UPDATE intents SET stage='tracking',receipt=NULL",
            _ => unreachable!(),
        };
        assert_eq!(
            sqlx::query(corrupt).execute(&f.pool).await?.rows_affected(),
            1
        );
        let app = f.reopen().await?;
        let view = get(&app, &path).await?;
        assert_eq!(view["stage"], "disputed", "{case}");
        assert_eq!(view["lane_frozen"], true);
        assert_eq!(view["reason"], "missing_finality_proof");
        let reopened = f.reopen().await?;
        assert_eq!(get(&reopened, &path).await?["revision"], view["revision"]);
        f.close().await?;
    }
    Ok(())
}

/// A newer checkpoint must not invalidate an older final whose own anchor is still pinned.
#[tokio::test]
async fn restart_keeps_final_when_the_pinned_anchor_precedes_the_checkpoint() -> eyre::Result<()> {
    let f = LaneFixture::new(4).await?;
    let path = submit_and_send(&f, "saved").await?;
    {
        let mut n = f.node.lock().expect("fixture");
        n.mine();
        n.height += 1;
        n.finalized = n.height;
    }
    f.lane.observe_once().await?;
    let original = get(&f.app, &path).await?;
    assert_eq!(original["stage"], "final");
    {
        let mut n = f.node.lock().expect("fixture");
        n.height += 2;
        n.finalized = n.height;
    }
    f.lane.observe_once().await?;
    let app = f.reopen().await?;
    assert_eq!(get(&app, &path).await?, original);
    f.close().await
}

/// Ambiguous retry keys must not bind the request under whichever header arrived first.
#[tokio::test]
async fn repeated_idempotency_headers_never_admit_work() -> eyre::Result<()> {
    let f = LaneFixture::new(1).await?;
    let request = http::Request::post("/transactions")
        .header("Content-Type", "application/json")
        .header("Idempotency-Key", "one")
        .header("Idempotency-Key", "two")
        .body(body::Body::from(
            intent("slow", address(KEY_A)?).to_string(),
        ))?;
    let response = f.app.clone().oneshot(request).await?;
    assert_eq!(response.status(), http::StatusCode::BAD_REQUEST);
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM intents")
        .fetch_one(&f.pool)
        .await?;
    assert_eq!(count, 0);
    f.close().await
}
