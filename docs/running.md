# Running the sender locally

Start with the [README walkthrough](../README.md#usage). Use this guide for prerequisites, settings and recovery. The [OpenAPI contract](openapi.yaml) defines the HTTP fields, examples and error responses.

## Local PostgreSQL

The README uses an existing `sender_test` database. For a disposable alternative, start PostgreSQL 17 on a free loopback port with Podman. Keep this shell open.

```sh
pg=$(podman run -d --rm -p 127.0.0.1:5432:5432 \
  -e POSTGRES_DB=sender_test -e POSTGRES_USER=sender -e POSTGRES_PASSWORD=local-test \
  docker.io/library/postgres:17-alpine)
```

[Apply the migrations](../README.md#migrate-postgresql) from the repo root. dbmate reads [db/migrations](../db/migrations). Expect zero pending migrations. The sender does not migrate at startup. When finished, stop the sender with Ctrl+C. `podman stop "$pg"` deletes this disposable database.

For a persistent database, stop the instance before an upgrade and protect a complete backup. Some down migrations refuse to discard ownership, finality proofs, quarantine, active retry intervals or admission times. Preserve those records. A backup older than a possible dispatch can omit a live transaction. Reconcile all affected nonces before resuming.

## Network profiles

Use dedicated, funded test accounts with no unexplained pending transactions. Each node must support EIP-1559, `eth_estimateGas`, `eth_maxPriorityFeePerGas`, pending nonces, hash-pinned balance and nonce reads, receipts, block lookup by hash and the `latest` and `finalized` block tags. A node that never advances finality cannot complete the example.

`SENDER_NETWORKS` is a JSON array. Give every network a unique `name` and `chain_id`. Set `finality` to `finalized_head`. The `rpc_env` and `key_env` fields name environment variables containing an HTTP(S) URL and a 32-byte hex key respectively. The key must derive the configured address. Add entries to `senders` for more accounts. Each address may appear once per network.

| Setting | Scope | Meaning |
|---|---|---|
| `retry_heads` | Network, required | Advancing heads before an identical retry. The examples use 2 and 12. |
| `send_window_ms` | Network | 90,000 by default, including queueing and preflight. |
| `max_broadcast_calls` | Network | 4 by default, including the first claim. |
| `transaction_gas_limit` | Network | 16,777,216 gas by default. The current block limit also applies. |
| `surcharge_estimate_wei` | Network | Decimal string, default `"0"`. Reserve an additional 25% rounded up. |
| `fee_ceiling_wei` | Sender, required | Decimal string capping execution fees per request. |
| `max_outstanding_requests` | Sender | 131,072 by default. Provisional and disputed requests still count. |

A caller may tighten the ceiling with `execution_fee_ceiling_wei` or shorten the window with `send_deadline_ms` (Unix milliseconds). The first admission fixes the request limits. Restarting cannot extend them. At illustrative head intervals of 12 s and 2 s, both profiles wait about 24 s before considering a retry.

## Diagnose a request

Poll the `Location` from POST. Read `reason`, `active_sends` and blocker fields on every GET. Deadlines and predecessor status may change without advancing this request's `revision`.

| Signal | Interpretation and next check |
|---|---|
| `accepted` or `signed` | Waiting for preflight, funds or a first claim. Check the fee and gas limits and `blocked_by_nonce`. |
| `tracking`, no receipt | A broadcast is possible. Check `broadcast_calls`, the deadline and `history`. An RPC acknowledgement establishes only that the node returned the expected hash. |
| `attempt_budget_exhausted`, `send_deadline_elapsed` or `finalized_nonce_consumed` | Sending has stopped. Continue polling the same ID. A late receipt can still arrive. |
| `waiting_for_base_fee`, `waiting_for_gas_limit` or `waiting_for_fee_ceiling` | Check current block and profile limits against the signed attempt. Waiting consumes no call slot. |
| `waiting_for_native_funds` | Check finalized funds and all reservations, including increased surcharges on old attempts. |
| `signed_attempt_mismatch` | Stop using this lane. Compare the stored intent, signer, nonce, hash and fee with the original submission. Keep signed bytes private. An earlier broadcast may still execute. |
| `included` or `final` | Inspect `receipt.status`, `canonicality` and `finality`. A provisional receipt can be orphaned. Check `history` for retractions and later inclusions. |
| `refused` or `expired_before_broadcast` | No dispatch was claimed. Correct the cause before creating a new intent. |
| `disputed` or `lane_frozen: true` | Pause downstream release. Compare stored evidence with the configured chain and account. A finalized block conflict affects every sender on that chain. |

For a blocked nonce, inspect `blocker_reason`, `blocker_remaining_calls` and `blocker_age_ms`. Age is unknown for records predating admission timestamps. A fresh key can duplicate the business effect of a pending transaction.

For HTTP `429`, inspect `lane_backlogs.awaiting_inclusion` and `outstanding`. A lane admits up to 4,096 requests awaiting inclusion, subject to the separate outstanding limit. Existing work keeps running. Matching replays still return the original ID.

### Startup and local logs

- `restore required sender lane` means a missing chain and address still have work or published finals to audit. Restore that profile and restart.
- `rechecking_block_fee` or `rechecking_block_gas` means a legacy receipt needs block data before it can regain its milestone. For `missing_finality_proof`, check the dispatch claim, finalized nonce and pinned assessment anchor.
- Follow `dispatch.claimed`, `rpc.broadcast_unacknowledged` and `receipt.assessed` by ID. For `lane.pass_incomplete`, check the named worker, RPC availability and database. Investigate `lane.unexplained_nonce`, `lane.evidence_disputed` and `finalized_history_conflict` immediately. For equal hashes, compare `previous.block` and `reported.block` in history. OpenObserve export is [planned](design-considerations.md#observability).

## Verification options

The [PostgreSQL script](../scripts/check-postgres.sh) uses Podman and pins its own dbmate image. To use an existing disposable loopback database instead, set `TEST_DATABASE_URL` to a database ending in `_test` and run the Rust tests below. Each workflow uses a separate schema. The migration downgrade checks run only in the script.

```sh
cargo nextest run --workspace --lib --test cli --test openapi --test workflow
```

For repository checks, run `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings` and `cargo deny check`.
