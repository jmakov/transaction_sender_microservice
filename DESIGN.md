# EVM Transaction Sender at 10× load

**Parallelize checks across accounts. Serialize decisions that can spend the same money.** If a fill and a withdrawal race for the last unit in a pool, only one can get a funded acknowledgement.

## Scale-out and failover

**Why one active host?** Scale Part 1’s illustrative 300 requests/s to 3,000/s across all networks and hundreds of accounts. Solver, Rebalancing and Treasury call EVM Transaction Sender over bounded shared memory. Colocation saves network hops but all four services fail together. Keep a full-capacity warm host in each of two other zones.

**Source of truth.** One elected Writer inside EVM Transaction Sender orders commands in a Raft log. Each host runs one voter. Commit on two durable copies. Async replication could lose an acknowledged fill. Cache hot balances, holds and pending work in RAM. Check cold keys against an exact local index plus newer log entries. Update the reporting database asynchronously. It cannot authorize spending.

**What scales?** Run Preflight and signing in parallel across accounts. Pipeline independent log entries. At 3,000 funded steps/s, two commits plus settlement require at least 9,000 entries/s. That leaves at most 111 µs of exclusive Writer time per entry. Defer sharding until contention justifies coordinating shared pools and keys across shards.

**Who owns nonce 42?** The Writer rechecks balances and limits in log order. Atomically bind caller, key, terms, network, account, next nonce, maximum debits, fees and pending work. Reject unbounded exposure. All withdrawals honor these holds. Fund 43 only after recording a provider acknowledgement for 42’s hash or verifying inclusion. Freeze the sequence on gaps or unexplained advances. Keep holds until settlement or proof nothing can land.

**On failure**, the surviving majority elects a successor. Replay the committed log after a verified snapshot and reconcile pending hashes and nonces. Cut the old Gateway’s routes and open connections independently before activating its replacement. Election alone cannot stop a paused broadcaster. Without quorum, block new admissions and permits. Old permits may still be live.

## Contract with the three systems

Each caller chooses its account and saves one idempotency key and exact terms per step. Authorize every request. Once funding commits, EVM Transaction Sender owns recovery even if the caller misses `202` and the operation ID. Replay the key to recover that ID, even at capacity. Changed terms or account return `409`. Matching by payload could merge distinct payments.

| Caller | Caller owns | EVM Transaction Sender guarantees |
| --- | --- | --- |
| Solver | Choose a fill and verify fulfillment. | Preserve funds, account and nonce across retries. |
| Rebalancing | Choose the route and link steps to one transfer. | Track each step independently. Expose all attempts and fees. |
| Treasury | Obtain independent approval of terms and expiry. Request a stop at any time. | Check approval at admission and release. A committed stop blocks new permits. Confirm only after blocking future sends at all gateways. Earlier sends remain live. |

Poll `GET /transactions/{id}` for increasing revisions, hashes and receipts. Use the Writer for current status. Inclusion is provisional until network finality. Verify the intended effect separately. Reverts can cost fees. Block dependent steps on disputed evidence.

Bind retry authority and alert threshold at funding. Disable hidden retries. Log initial, retry and replacement permits before release. Preserve counts, outcomes and retry times across failover.

---

## Solver latency

**Target p99 < 1 ms at 10×**, including live simulation. Time first submission before IPC queueing to last byte leaving the Gateway for RPC, even after `202`. Exclude reply and inclusion.

| Stage | Budget | Work included |
| --- | ---: | --- |
| Ingress | 60 µs | Authenticate, normalize, authorize and route. |
| Preflight | 180 µs | Check the key and state freshness. Run required live simulation locally. |
| Funding commit | 100 µs | Reserve funds and nonce on a durable majority. |
| Signing | 160 µs | Signer client calls the protected signer. Writer verifies the result. |
| Dispatch commit | 100 µs | Persist exact bytes, hash and one-use permit on a majority. |
| Gateway | 70 µs | Recheck owner, permit, limits, approval, stop and deadline. Send. |

**670 µs estimated before queues.** Two zone round trips add ~2 ms elapsed. Fund before signing. Persist signatures to survive key rotation. Dedicated Rust workers and preallocated buffers trade idle cores for less jitter than a work-stealing runtime.

A 240 µs cold key read overlapping 180 µs of Preflight adds 60 µs. With 100 µs queueing and 25 µs uncertainty, that gives **855 µs** vs **1,035 µs** if serialized. Prefer idle accounts for new fills. Move slow checks closer. Reject infeasible work before funding and count misses.

## Failure scenarios

**Choose 2b · Retry while authorized.** Repeated RPCs require explicit permission and proof of at most one finalized execution. Reconcile first. Pause on conflicting evidence. Retry identical signed bytes with a fresh permit, exponential backoff and jitter. End ordinary retries on verified handoff, stop or expiry. Keep tracking unresolved payments with holds intact.

**Why reject a hard cap (2a)?** Four crashes can exhaust four permits without a single RPC. At the configurable threshold, alert and continue recovery. A fifth attempt could be the first send or a duplicate after a lost reply. Without an exception to “no transaction is sent twice”, allow one permit per step across providers. Delivery can stall indefinitely.

[Chainlink](https://github.com/smartcontractkit/chainlink-evm/blob/f341394a2a0de4997682f556f30de9c8b20ab34e/pkg/txmgr/broadcaster_test.go#L1006-L1052) recovers the original signed attempt after a crash. [Optimism](https://github.com/ethereum-optimism/optimism/blob/72fcf9479ea7ee1105b823d23da8bf58ba58136d/op-service/txmgr/txmgr_test.go#L442-L469) tests multiple sends before one blocking call times out. A crash before sending and a lost reply after node receipt can leave the same permit and caller timeout.

| Failure | EVM Transaction Sender | Caller sees |
| --- | --- | --- |
| Broadcast timeout | Check hash and nonce across providers. Silence proves nothing. Hold funds and nonce. | Delivery unknown under the same ID. |
| Crash after signing | Resolve the dispatch commit. Reuse stored bytes. Re-sign only if release was impossible. | Pending or delivery unknown. |
| Pool drains | Honor existing holds. Reject uncovered work. Freeze spending on unexplained deficits. | Funded fills keep priority. New callers see the shortfall. |
| Gas spikes | With rebroadcast permission, raise fees automatically within a funded, preapproved cap. Require mutually exclusive versions on the same chain, account and nonce. | Blocking nonce, all hashes and one settlement. |
| Old Gateway survives a partition | Fence every old route before takeover to prevent concurrent sends. | Dispatch paused until isolation is proven. |
| Reorg removes inclusion | Retract provisional evidence and retain holds to prevent false credit. | Higher revision. Block the dependent step. |

---

## Reliability and operating controls

**Measure latency.** Drive fixed arrivals at 10× with bursts, hot accounts and failures. Trace fills with monotonic clocks. Subtract only measured cross-zone transit on the critical path. Include queues, IPC, voter processing, flushes, all other RPCs and predecessor waits. Report elapsed and adjusted p99 overall and by path, refusals and unsent work.

**Measure 99.9% monthly separately for acceptance and sending.** Count timely durable acknowledgements over distinct valid offers and confirmed provider handoffs over accepted steps due. Measure elapsed time from first submission with no deductions. Proposed deadlines are 5 ms and 50 ms respectively for Solver, 1 s and 5 s for the others. Earlier deadlines win. Count outages before ingress, overload, lost replies and unknown handoffs as misses.

**Protect funds first.** Target zero lost steps and zero duplicate finalized payments. Finance matches immutable approvals, transfer and step IDs, attempted hashes, provider replies and receipts to final debits, fees and destination credits or refunds. Bridge and exchange retries require receiver deduplication. Rebalancing advances only on verified credit. Keep funds in transit unavailable. Reconcile at UTC close or assign each discrepancy an owner and freeze affected spending.

**Contain overload.** Bound queues by caller and account. Rotate eligible accounts, reserve capacity for stops, recovery and settlement, and lend unused slots. Strict solver priority could starve withdrawals. Switch fresh traffic to a healthy provider. An uncertain handoff retains its original attempt history.

**Operate and deploy.** Page on any safety breach, quorum loss, failed fencing, stale evidence, stuck nonces or rising deadline misses. Target safe takeover within 5 s and backlog recovery within 60 s. Pause affected accounts, networks or pools while observation continues. Reconcile and require independent approval to resume. Upgrade followers first, verify replay, then transfer leadership. Roll back software only against current committed state.

## Build order from Part 1

1. **Secure and measure.** Keep PostgreSQL. Authenticate callers and persist their steps. Preserve Part 1’s intent-only `202` for legacy IDs. Verify same-key recovery after lost replies. Establish the 10× baseline.
2. **Remove polling delay.** Wake workers on commit. Keep a recovery scan. Kill a worker after commit and require every pending ID to resurface. Compare queue delay and p99 with Part 1’s 250 ms polling.
3. **Add funded admission on PostgreSQL.** Pause affected accounts and reconcile existing holds under one authority. Isolate signing and make the Gateway the sole broadcaster. Race the last unit, nonce claims and stops. Require zero unauthorized releases. Crash at the alert threshold. Verify 2b resumes and strict mode never rebroadcasts.
4. **Prove the storage choice.** Test synchronous replicated PostgreSQL first. Keep it if it meets latency and recovery goals with less operational work. Otherwise replay into the proposed log with signing and egress disabled. Require matching keys, nonces, balances and holds through zone loss.
5. **If switching stores**, pause admissions and fence old routes. Transfer keys, nonces, holds, signed bytes, attempt counters and retry times exactly once. Apply queued durable stops before release. Abort on any mismatch. Two live writers could spend the same balance.
6. **Expand by workload.** Ramp Solver on measured p99 and availability. Enable Rebalancing after end-to-end reconciliation and Treasury after racing stops against release. Defer fee replacement until authorized and tested for one settlement across all versions.
