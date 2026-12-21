# Run the first implementation slice

## Exercise both networks locally

`cargo nextest run` runs the self-contained tests. `cargo test` also runs the dispatch-permit doctest. Both commands work without PostgreSQL, Podman, RPC endpoints or signer settings.

Run `./scripts/check-postgres.sh` from the directory containing `Cargo.toml`. It exercises the migrations on empty PostgreSQL, upgrades a previously frozen lane, verifies that rolling back preserves its public revision, checks the guard against deleting request history, and runs the Rust acceptance suite. The suite supplies its own test-only software keys and loopback RPC servers. One scenario kills the service after node acceptance, replays the client request after restart, and checks the signed bytes. Another kills it before a dispatch claim commits, then verifies that a new request can reclaim the nonce.

With an existing disposable PostgreSQL database on loopback whose name ends with `_test`, set `TEST_DATABASE_URL` and run `cargo nextest run --workspace --lib --test cli --test openapi --test workflow`. Each database-backed test creates its own schema. The same command runs the self-contained tests alongside the workflows.

## Start the HTTP service

Deployment must keep at most one sender process active per database, including during restarts and rollouts.

The local stack uses PostgreSQL 17. Run the dbmate migrations before startup. Historical finalized block hashes are retained by lane and compared across senders by chain and height. Migration quarantines chains with contradictory historical pins. A populated chain quarantine prevents rollback. Once populated, the finalized-block migration rejects rollback to preserve that evidence.

Migration `20261221230354` records admission times for new requests. Earlier requests keep a null timestamp. Rollback refuses to remove recorded times. If reverting the binary, leave this additive migration installed.

Migration `20261221230947` copies available checkpoint summaries into `finalized_blocks`. Conflicting summaries for the same hash across accounts quarantine that chain during the migration. Earlier pins with only a hash support hash comparisons. The sender records summaries as it verifies checkpoints, finalized inclusions and exclusions. A populated summary prevents schema rollback. Keep the additive column if reverting the binary.

Use two local test EVM nodes supporting type-2 transactions, finalized headers, `eth_maxPriorityFeePerGas`, hash-pinned account queries (EIP-1898) and historical block retrieval. Fund the dedicated test accounts before starting. Configure the private keys in the named environment variables and set `ACCOUNT` below to the derived 0x-prefixed address. The same address can own an independent nonce lane on each chain. Additional entries in either `senders` array enable more accounts.

```sh
test_db_url='postgres://sender:local-test@127.0.0.1:5432/sender_test?sslmode=disable'
export SLOW_RPC=http://127.0.0.1:8545 FAST_RPC=http://127.0.0.1:8546
# Set ACCOUNT and LOCAL_TEST_KEY from your local simulator.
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
dbmate --url "$test_db_url" --no-dump-schema migrate
cargo +stable run -p transaction-sender -- --database-url "$test_db_url" --listen 127.0.0.1:8080
```

`--database-url` takes precedence over `DATABASE_URL`. Use the environment form to keep credentials out of process arguments. `--listen` overrides `SENDER_LISTEN` and defaults to `127.0.0.1:8080` when both are absent. Both listener settings accept loopback addresses only. RPC endpoints and private keys come from the environment variables named by `rpc_env` and `key_env` in each profile.

Only the trusted solver should have local write access. RPC URLs, signing keys, signed envelopes and database backups require the same access boundary as the sender. A restored or incomplete database requires manual reconciliation against every possibly published nonce before starting the process. The service assumes complete local ownership history. Before it opens the listener or starts workers, it checks stored included and final receipts against their signed envelopes and every retained receipt for that inclusion. Compatible optional fields are merged. A conflicting field or missing receipt history disputes the projection. This local check reads 64 projections per batch. A mismatch marks the request disputed and freezes its lane. Older canonical or final records that lack the inclusion block’s base fee return to provisional `included` with `reason: rechecking_block_fee`. The observer uses the saved receipt and block history to re-establish the milestone. This works even if the receipt endpoint now returns null. A deconfigured lane needs its RPC profile restored for this recheck.

Startup requires the chain ID and sender address of every lane with unresolved requests or published finals. If startup reports `restore required sender lane`, restore that pair in `SENDER_NETWORKS` with its RPC and signer, then restart. A lane containing only refusals or expirations before broadcast can be omitted.

On restart, `missing_finality_proof` disputes a stored final and freezes its sender. Check the dispatch claim, the finalized account nonce and the last assessment for that receipt block. Its anchor must be pinned for the same lane at or above the inclusion height and within the verified checkpoint. The receipt alone cannot establish finality.

## Submit and retrieve a receipt

See the [OpenAPI contract](openapi.yaml) for request headers, field formats, response codes and complete example responses.

```sh
curl -i http://127.0.0.1:8080/transactions \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: demo-fill-1' \
  -d "{\"network\":\"slow\",\"sender\":\"${ACCOUNT}\",\"to\":\"${ACCOUNT}\",\"value\":\"0\",\"data\":\"0x\"}"
```

A successful POST returns `202`, `{"id":"…"}` and a `Location` header. GET that path. Retry a lost POST using the same body and key. A conflicting key binding returns `409`. Unsupported network/account pairs return `422`. New work at the per-lane limit returns `429`. Matching replays still recover the original ID. Wei values are unsigned decimal strings. The optional fields `execution_fee_ceiling_wei` and `send_deadline_ms` can tighten the configured fee ceiling and 90-second send window. Deadlines are Unix milliseconds.

Each chain/sender has two admission limits. `accepted`, `signed` and `tracking` occupy one of 4,096 slots awaiting inclusion. These stages plus `included` and `disputed` count toward `max_outstanding_requests`, a positive integer in each profile’s `senders` entry (default 131,072). A reorg can return included work to the first group. At either limit, the service keeps tracking existing evidence and rejects new work for that lane. Operators can read `awaiting_inclusion` and `outstanding` from PostgreSQL’s `lane_backlogs` by chain and sender.

| GET result | Solver interpretation |
|---|---|
| `accepted` or `signed` | Durable request. Signing alone establishes no broadcast. |
| `tracking` with `receipt: null` | A dispatch may have reached the node. Inspect `active_sends`, `reason` and `broadcast_calls`. With `waiting_for_base_fee`, the latest base fee exceeds the signed cap. The sender preserves call slots and resumes an eligible exact-byte retry if fees fall before the deadline. With `finalized_nonce_consumed`, the account nonce has advanced. Dispatch stops and the native hold stays reserved while the sender seeks the receipt. |
| `included` | Provisional inclusion. Check receipt status and canonicality. Retractions and earlier block observations remain in `history`. |
| `final` | Verified finalized ancestry and block membership. Receipt status `0x1` means EVM success, `0x0` means revert. The solver verifies business effects. |
| `expired_before_broadcast` or `refused` | No dispatch claim committed. The request keeps its ID. A never-dispatched nonce can be reassigned. |
| `disputed` or `lane_frozen: true` | Contradictory evidence or unexplained nonce ownership requires reconciliation. Inspect retained evidence. A finalized header conflict freezes every sender on that chain, including newly configured accounts. Account-specific contradictions freeze only that sender. |

After a profile change, `waiting_for_fee_ceiling` means a signed attempt exceeds the current execution-fee ceiling. The original request ceiling still applies. `waiting_for_native_funds` can mean a higher surcharge now needs more finalized funds. The sender checks outstanding holds together, including exhausted attempts, before increasing reservations or signing new work. It retains larger prior holds if the estimate falls. A funded, authorized attempt can resume with the same bytes and deadline. Waiting consumes no broadcast calls.

A matching RPC reply adds a `submission: rpc_acknowledged` entry to `history` with its one-based `broadcast_call` and `transaction_hash`, even if the retry budget is exhausted. This acknowledges receipt by the RPC node. Block inclusion requires a receipt. A missing acknowledgment leaves delivery unknown, including for sends made before this evidence was recorded.

For work awaiting inclusion, `blocked_by_nonce` identifies the lowest earlier signed or tracking nonce on this lane without verified consumption. A queued request can see this before getting its own nonce. Read `blocker_reason`, `blocker_age_ms` since admission and `blocker_remaining_calls` together. Remaining calls drop to zero at the deadline. The age is null for older records. This is a potential ordering delay. The node may still hold the earlier transaction, and independent dispatch continues. Inclusion or finalized nonce consumption clears that predecessor.

`revision` increases on persisted request changes and lane freeze transitions. `lane_revision` identifies the shared lane change. GET uses one database statement time for ages and deadlines. Read predecessor fields, `reason` and `active_sends` on each poll even when `revision` stays the same.

While a lane is frozen, the observer continues checking other dispatched hashes against the stored finalized checkpoint. It can publish provisional canonical inclusion or retraction. New sends and new final receipts require an unfrozen lane.

An RPC reply containing both `result` and `error` defers the operation. Retryable preflight errors leave the same ID eligible within its original deadline. A null receipt or transport outage permits checking previously saved evidence against the chain. An invalid RPC envelope skips promotion on that lookup. A non-null receipt that fails decoding yields `disputed` with `reason: malformed_receipt` and freezes the account. Reconcile the privately stored response with the signed transaction and prior observations before trusting the result.

For `finalized_history_conflict` with equal hashes, compare `previous.block` and `reported.block` in history. An inconsistent parent, gas fields or transaction list can explain the freeze. The transaction digest covers the ordered, fixed-width transaction hashes. A report at an older pinned height is checked against the summary retained for that height, even after restart. The service still relies on the configured provider for consensus evidence.

A provisional orphan can return. Once a verified finalized branch proves a different block at that height, history records `excluded_block_hash`, `canonical_block_hash` and the finalized `anchor`. Subsequent polls skip ancestry walks for that excluded block. The sender still checks stale replies for contradictions and follows the transaction hash for inclusion in another block.

## Implemented boundaries

Supplied `logIndex` values must strictly increase in receipt order. The sender checks ordering across partial observations, including after restart. Missing indices can be supplied later.

The observer polls pending receipts each pass. The sender makes its own fresh lookup only when enough heads have elapsed for a retry, then rechecks eligibility when committing the dispatch claim.

- Preflight can overlap within a lane. A request stays accepted without a nonce while a lower reservation awaits its first dispatch claim. Once the claim commits, the next nonce is eligible even while the RPC reply is outstanding. Expiry before the claim releases the lower nonce for the waiting request.
- One supervisor per database, multiple chain/account lanes. Integer wei arithmetic, a 20% gas-limit margin and `2 × base fee + tip` bound execution fees. New reservations use a finalized, hash-pinned balance. The fast fixture also reserves its configured surcharge estimate plus 25%, rounded up. This is a scripted estimate. A real rollup profile needs a suitable live estimator.
- The padded gas limit must fit both the observed block and the profile’s `transaction_gas_limit` (positive, default 16,777,216 gas). Set the profile limit for the configured network. New work above either limit returns `refused` with `gas_limit_exceeded` before signing. If the limit drops below a previously signed envelope, `waiting_for_gas_limit` preserves its nonce, native hold and call budget until sending is possible or the window ends.
- Each profile may set positive `max_broadcast_calls` and `send_window_ms`. The defaults are four calls including the first, and 90,000 ms. Admission snapshots both limits. Replays wait for the configured number of advancing heads and reconcile the hash before sending. The sender persists one verified path per lane between the finalized and latest heads. A fork resets the interval for displaced attempts while preserving their deadlines, spent calls and signed bytes. A lagging report on the same branch leaves the previous tip in place and still permits independent first sends. Pre-upgrade attempts retain their recorded retry height until there is evidence of a fork. A schema rollback that would shorten an active retry interval must wait until the attempt finishes, spends its budget or reaches its deadline. A lost or ambiguous reply retains the nonce and native hold. A stale receipt permits exact-byte retry only after the current branch proves its block orphaned. An unavailable ancestor defers that retry. Fee-only repricing is the next retry extension.
- The sender checks a supplied receipt bloom against the log addresses and topics before exposing the receipt. The API checks receipt gas usage and effective gas price against the signed envelope before publishing the provisional receipt. Transaction index zero requires cumulative gas to equal transaction gas. Before reporting canonical inclusion, the sender verifies cumulative gas ≤ block gas used ≤ block gas limit. The last receipt's cumulative gas must equal the block total on both v1 profiles. Stored proofs missing the block transaction count return to provisional until rechecked. It also checks that the signed cap covers the inclusion block’s base fee and that the reported effective price equals the base fee plus the permitted tip. A mismatch freezes the lane. [EIP-1559](https://eips.ethereum.org/EIPS/eip-1559)
- PostgreSQL retains distinct raw observations privately. A provider can supply missing optional receipt or log fields later. Disagreement between supplied values for the same inclusion freezes the lane. Each retained block candidate can be reassessed against fresh ancestry after a reorg, a null receipt or a receipt RPC outage. An independent worker audits the finalized checkpoint while the lane owns an outstanding nonce or has published final receipts. The same finalized block hash must retain the same account nonce and balance. Every nonce consumed since the last verified checkpoint must have a durable dispatch claim. An upgraded lane verifies its ownership prefix once from the onboarding nonce. New reservations count unresolved holds even below that checkpoint until the corresponding receipt finalizes. It waits 250 ms between successful passes and backs off to 5 s on errors. If another sender advances the checkpoint during ancestry verification, the observer checks the same reported header against the newly committed evidence. A verified contradiction freezes the affected lanes and marks their published final receipts `disputed` in the same commit, even if other receipts return null and send budgets are exhausted. After upgrading, a receipt missing stored fee or gas evidence stays provisional until the observer verifies its inclusion block. Previously published finality remains in history and a finalized-history conflict marks it disputed. The solver and settlement authority consume this evidence under their own release policies.
- The observer reads 64 requests per database page and polls up to 16 receipts concurrently. It assesses ready results immediately, sharing a pinned head and previously verified blocks across batches. A slow receipt RPC can occupy one polling slot while other receipts reach finality. Before publishing canonicality or retracting a receipt, the worker verifies that this head extends the stored finalized hash. A stale RPC can still supply provisional receipts. A conflicting finalized header at the checkpoint height or on an advancing finalized branch disputes published finals even when account RPCs fail. Sending reuses the last verified path when the chain ID and both endpoint heights and hashes match. Balance and nonce reads stay fresh.
- RPC polling and database admission are bounded per lane. Retrieval reads PostgreSQL. Neither target throughput nor p99 latency has been measured. Head-driven wakeups, SSE replay, the intermediate safe milestone and OTLP export to OpenObserve remain follow-up work. [Measurement workload](problem-space.md) · [Observability plan](observability.md)
