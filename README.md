# Transaction sender

Rust HTTP service for a trusted solver. Submit an EVM transfer or contract call, get a durable request ID, then poll for the signed transaction hash, provisional receipt and finalized outcome. One process supports multiple networks and dedicated sender accounts.

[HTTP contract](docs/openapi.yaml) · [Local setup and troubleshooting](docs/running.md) · [Design and interactive scenarios](docs/design-considerations.md)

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

- **Concurrency.** Each chain and sender pair owns a nonce sequence. The first committed dispatch claim for nonce `n` opens `n+1`. Independent transactions can share a block while finality checks continue separately.
- **Recovery.** Persist signed bytes before dispatch. Charge one durable call slot before each send. A crash can waste a slot, but restart cannot exceed the budget. Replays use identical bytes.
- **Tradeoffs.** Asynchronous submission keeps slow RPCs and finality waits out of the POST. Polling survives disconnects at the cost of extra reads and detection delay. Reserving native funds against a finalized balance reduces available capital during finality stalls.
- **Assumptions.** Run one instance per database, give it exclusive control of its accounts and restrict loopback access to trusted clients. The solver verifies business effects and manages tokens. Settlement authorization stays downstream.

### What I would improve

Validate the [capacity estimate](docs/design-considerations.md#capacity-and-latency) against the assessment target of hundreds of transactions per second. Measure queueing and RPC costs before adding head notifications. Add fee-only replacements within authorization and export diagnostics to OpenObserve. Throughput and tail latency remain unmeasured.

### Agent use

Codex helped map failure cases, implement the Rust service, write tests and review the changes. Regression tests exercise the selected policies against scripted RPC failures and sender restarts with PostgreSQL state.
