# Transaction sender

Rust HTTP service for a trusted solver. Submit an EVM transfer or contract call, get a durable request ID, then poll for the signed transaction hash, provisional receipt and finalized outcome. One process supports multiple networks and dedicated sender accounts.

[HTTP contract](docs/openapi.yaml) · [Local setup and troubleshooting](docs/running.md) · [Design answers](#design) · [Interactive scenarios](docs/design-considerations.md#interactive-scenarios)

## Usage

Run commands from the repo root with stable Rust.

### Run tests

Stable Rust runs the default suite, including doctests, without PostgreSQL or RPC.

```sh
cargo test --workspace
```

#### Optional checks

- **Fast feedback.** Use `cargo nextest run` to skip doctests. Requires cargo-nextest.
- **Nightly diagnostics.** Stable checks that `compile_fail` examples fail to compile. Run `cargo +nightly test --doc --workspace` to also verify the expected error codes, such as `E0382` when a caller reuses a consumed dispatch permit.
- **End-to-end workflows.** With Podman and cargo-nextest installed, `./scripts/check-postgres.sh` exercises migrations, concurrent sends, crashes, retries, reorgs and finality using disposable PostgreSQL 17 and scripted loopback RPCs. It needs no external keys or nodes and cleans up its database on exit.

### Migrate PostgreSQL

Use an existing local database and dbmate 2.28.0. [Start a disposable database](docs/running.md#local-postgresql) if needed. Run migrations before starting the sender.

```sh
export DATABASE_URL='postgres://sender:local-test@127.0.0.1:5432/sender_test?sslmode=disable'
dbmate --wait --wait-timeout 30s --no-dump-schema migrate
dbmate --no-dump-schema status --exit-code
```

### Start the sender

Use two [local EVM simulators](docs/running.md#network-profiles). Set `ACCOUNT` to a funded test address on both chains. Export its matching hex private key as `LOCAL_TEST_KEY` in the server shell only. The limits below are fixture values.

```sh
export SLOW_RPC=http://127.0.0.1:8545
export FAST_RPC=http://127.0.0.1:8546
export SENDER_NETWORKS="$(cat <<EOF
[
  {"name":"slow","chain_id":31337,"rpc_env":"SLOW_RPC","finality":"finalized_head","retry_heads":2,
   "senders":[{"address":"${ACCOUNT}","key_env":"LOCAL_TEST_KEY","fee_ceiling_wei":"3000000000000000"}]},
  {"name":"fast","chain_id":31338,"rpc_env":"FAST_RPC","finality":"finalized_head","retry_heads":12,
   "surcharge_estimate_wei":"101",
   "senders":[{"address":"${ACCOUNT}","key_env":"LOCAL_TEST_KEY","fee_ceiling_wei":"300000000000000"}]}
]
EOF
)"
cargo run -p transaction-sender -- --listen 127.0.0.1:8080
```

Wait for `sender.listening`. The flags `--database-url` and `--listen` override `DATABASE_URL` and `SENDER_LISTEN`. Keep credentials out of process arguments. Run `cargo run -- --help` for CLI details.

### Submit and follow a transfer

In another shell, set `ACCOUNT` to the same **public address**. This example uses curl and jq to send zero wei to that account on the slow simulator. The transaction still costs gas.

```sh
api=http://127.0.0.1:8080
id=$(curl -fsS "$api/transactions" \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: demo-1' \
  -d "{\"network\":\"slow\",\"sender\":\"${ACCOUNT}\",\"to\":\"${ACCOUNT}\",\"value\":\"0\",\"data\":\"0x\"}" |
  jq -er .id)
curl -fsS "$api/transactions/$id" | jq '{stage, reason, active_sends, attempt_hashes, canonicality, finality, receipt}'
```

`202 Accepted` means PostgreSQL committed the request. Repeat the GET to follow it. Send exactly one `Idempotency-Key` header. If the POST response is lost, resend the same body and key to recover the ID. Changing the body under that key returns `409`. Use a new key for a new intent.

`included` is provisional. At `final`, receipt status `0x1` means EVM success and `0x0` means revert. A transaction that never lands can remain `tracking` with `active_sends: false`. [Interpret a stalled request](docs/running.md#diagnose-a-request) before resubmitting.

## Design

### Why Rust and PostgreSQL?

[Rust types](docs/design-considerations.md#where-rust-enforces-ordering) enforce the order of operations. Only a preflighted intent can reach signing, and each broadcast consumes a [single-use permit](crates/sender/src/store/dispatch.rs). Writing to PostgreSQL before dispatch adds latency but preserves nonce ownership, spending limits and potentially live payments across restarts. Keeping every distinct receipt observation also means storage grows over time.

- Rust: transitions are predefined, we can enforce that in Rust with typestate pattern at compile time
| Where | Transition |
|---|---|
| Receipt assessment | ObservedReceipt → Included → Finalized / Orphaned |
| Branch verification | UnverifiedBranch → VerifiedBranch |
| Preflight and signing | AcceptedIntent → PreflightedIntent → CommittedAttempt |
| Startup | ConfiguredLanes → RestoredLanes → Running |

- Multiple EVMs: each one has specifics that affects the final state of our TX, so went with a policy patter per EVM

### Why return an ID and poll for a receipt?

A blocking POST could time out after the node accepted a payment. Returning `202` with a stable ID and `Location` as soon as the intent is durable keeps RPC latency out of the submission path. Workers then estimate gas, sign and broadcast. Polling `GET /transactions/{id}` reads the saved hash, receipt and history without calling the node. Clients can reconnect easily at the cost of extra reads and some detection delay.

### What assumptions does the sender make?

- Service controls sender on each chain
- Each TX has same priority
- One instance owns each database. The service exclusively controls its funded externally owned accounts (EOAs).
- Each [network profile](docs/running.md#network-profiles) names environment variables for its RPC URL and each account's private key. Nodes must support EIP-1559, hash-pinned account reads and a verifiable `finalized` head.
- The solver owns ERC-20 inventory and verifies business effects, such as checking an allowance before submitting a fill. A separate settlement system authorizes release.

### How can one account send multiple transactions per block safely?

Workers estimate independent calls concurrently. PostgreSQL serializes nonce allocation per chain and sender. Once the first broadcast claim for `n` commits, `n+1` can proceed without waiting for a receipt. This prevents a gap if `n` expires before its first claim.

A stalled low nonce can still block later transactions on that account. GET identifies the blocker. Unexplained nonce use freezes the affected account on that chain. Other funded accounts can continue.

### How do idempotency and crash recovery work?

PostgreSQL binds each service-wide `Idempotency-Key` to the normalized intent. Matching retries recover the ID. A changed intent returns `409`. A fresh key can cause a second payment.

The sender commits the nonce, native funds reservation, signed bytes and hash together. Before each RPC broadcast it durably spends one call slot. A crash can waste a slot. Recovery rechecks the signature and can resend only the same bytes within the remaining budget.

### How are gas and fees selected?

The gas limit is `ceil(eth_estimateGas × 1.20)`, subject to network and block limits. The EIP-1559 price cap is `2 × base fee + suggested priority fee`. Both margins allow for changes before inclusion. The maximum execution fee, `gas limit × price cap`, must fit the account ceiling and any tighter request ceiling.

The sender reserves native value plus the maximum execution fee against a finalized balance. A rollup surcharge estimate gets 25% headroom, rounded up, outside the hard execution ceiling. Holding funds until finalized debits are visible reduces available capital when finality stalls.

### When do retries stop, and what if no receipt arrives?

By default, sending stops after **four broadcast calls total** or **90 seconds from admission**, whichever comes first. Queueing and preflight count toward the window. A client can shorten it. After the configured number of advancing heads, the worker looks up the receipt before retrying identical bytes. Workers back off independently on RPC errors. V1 never cancels or reprices a transaction.

| Evidence | Client result |
|---|---|
| Permanent refusal or expiry before the first claim | `refused` or `expired_before_broadcast`. No transaction was sent. |
| Possible broadcast, no receipt, sending stopped | `tracking` with `active_sends: false`. Observation continues because a late inclusion is still possible. |
| Provisional receipt | `included`. A reorg can orphan the receipt. History retains the observation. |
| Verified inclusion in finalized history | `final` with status `0x1` for success or `0x0` for revert. Both consume the nonce. |
| Conflicting execution evidence | `disputed`. Pause downstream release and investigate the stored observations. |

A separate worker audits finalized history even when receipt lookups return null. A proven conflict disputes published finals and freezes the affected chain.

### How are failures diagnosed?

Trace the request ID through [local logs](docs/running.md#startup-and-local-logs) and inspect `reason`, `history` and any blocking nonce on GET. HTTP `429` indicates an admission limit and `503` a storage failure. OpenObserve export is planned. The first metrics would cover queue age, RPC latency, retries and time to inclusion and finality.

### What protects the keys and funds?

The API binds to loopback without authentication. Anyone with access can spend from configured accounts. Restrict access to the server environment, database and backups. Signed bytes can be rebroadcast without the key. The sender checks each key against its address and verifies chain identity before sending. A consistently dishonest node can still mislead it.

### Can it sustain hundreds of transactions per second?

Throughput is unmeasured. At 300 distinct first broadcasts per second across four equally busy accounts, each needs 75 per second. That allows about 13.3 ms of serialized work per transaction at saturation. One account handling all traffic has 3.33 ms. See the [capacity estimate](docs/design-considerations.md#capacity-and-latency).

### Tradeoffs considered
Performance. Current implementation is using a DB. Even with async queries the perf doesn't scale.


### What would I improve with more time?

- Performance: would explore how to move bottlenecks out of hot loops. One such example is asset reservations. Usually the accounts can be partitioned and a process handling N accounts can have local cache instead of asking 1 source of truth about the state every time. It's how reservation is done quickly on an exchange.
- explore what else we can move at compile time check
- invest in a simulator that replays real network traffic and benchmarks each architectural decision
	- try to reproduce latency spikes in Tokio that we'll see in production and address them before going to prod
- Measure sustained first broadcasts, queue growth and p95/p99 latency with receipt tracking active. Test balanced traffic and a single busy account.
- Add fee-only replacements within authorization. Track every candidate hash so a late original receipt still counts.
- Wake workers on admission and new heads, retaining periodic polling for missed events. Export sanitized telemetry to OpenObserve.

### How were coding agents used?

Codex helped map failure cases, compare designs, implement Rust and SQL, write tests and documentation, and review changes against the assessment. [Compile checks](crates/sender/tests/compile_checks/crate_modules.rs) exercise invalid state transitions. [Workflow tests](crates/sender/tests/workflow.rs) reproduce races, including a second submission while the first nonce claim is paused.
