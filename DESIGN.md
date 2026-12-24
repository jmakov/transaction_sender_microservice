# EVM Transaction Sender at 10× load

**Who gets the last unit in a pool?** A fill and a withdrawal can both pass a balance check. EVM Transaction Sender lets only one reserve it, even across accounts. Every spend must honor that reservation.

## Scale-out and failover

**Why one active host?** Assume 10× means 3,000 requests/s across all networks and hundreds of accounts. Solver, Rebalancing and Treasury remain separate services. They call EVM Transaction Sender over bounded shared-memory queues. This saves network hops but a host failure interrupts all four services. Keep a full-capacity warm host in each of two other zones.

**What runs in parallel?** Workers submit commands asynchronously. While fill A waits for replication, a worker can check fill B. One elected Writer inside EVM Transaction Sender orders competing spends. At 3,000 steps/s, funding, dispatch and settlement need at least 9,000 decisions/s. Split state only if the Writer limits throughput. Account shards still need to coordinate shared pools.

**What if Solver floods the service?** Bound queues by caller and account. Share capacity across workloads and lend unused slots. Strict Solver priority could starve withdrawals. Reserve separate capacity for stops, recovery and settlement.

**Which data can we trust?** Run one Aeron Cluster member per zone for ordering, replication and failover. Require disk sync on two hosts to survive power loss. Each replica applies committed commands to hot state in RAM. Recover from a verified snapshot and replay later committed entries. ClickHouse receives history asynchronously for reporting. It cannot authorize spending or prove a key is unused.

**When can we use the next nonce?** A nonce is an account’s transaction number on one network. Reserve 43 only after recording a node’s acknowledgement of 42’s hash or verifying its inclusion. Keep 42’s funds reserved until settlement or proof it can never execute. Pause that account on unexplained gaps.

**Who takes over?** After host, zone or link loss, two replicas elect a Writer and recover committed state. Only the Gateway may broadcast. The former Gateway may still hold a permit, so independently block its routes and open connections and apply pending stops before resuming dispatch. Without a majority, pause admission, issue no new permits and leave stops unconfirmed.

**Provider failure.** Reroute new work. Check outstanding hashes and nonces independently before any retry. Restore the provider only when it catches up and agrees with independent chain evidence.

## Contract with the three systems

**What does `202` mean?** Part 1 IDs prove only that a request was recorded. The new API version confirms the amount, maximum fees and required nonce are reserved. The step may still be unsent. Once funding succeeds, EVM Transaction Sender owns recovery even if the caller disconnects.

**Lost the reply?** Before submitting, callers durably save the idempotency key, network, account and terms. The Writer binds each key to its caller and one operation ID across all accounts. Replaying a funded step returns that ID even at capacity and grants no new broadcast. Changed terms, network or account return `409`. If status is unavailable, retry the same key later.

| Caller | What stays with the caller | What EVM Transaction Sender does |
| --- | --- | --- |
| Solver | Set fill, account, minimum output and deadline. Verify fulfillment. | Enforce those limits. Keep the account, nonce and reservation through retries. |
| Rebalancing | Own the route and transfer ID. Match final debits and fees to credits or refunds before spending proceeds. | Record each step, attempt and external reference. A source receipt alone cannot fund the next step. A missing receipt cannot prove a refund. |
| Treasury | An independent approver signs exact terms, fee limits and expiry (up to 15 minutes) and can revoke. The requester or operator can stop at any time. | Check approval at admission, signing and release. A committed stop bars new permits. Confirm only when all Gateways have blocked outstanding permits or been isolated. Earlier releases remain live. |

**Was the recipient paid?** Poll `GET /transactions/{id}` for hashes, receipts and increasing revisions. Authorize reads and retries per caller. Keep earlier evidence. At network finality, check success or revert and verify the intended effect. Reverts can cost fees. On disagreement, retain holds and block dependent steps until independently resolved.

---

## Solver latency

**Target p99 below 1 ms at 10×.** Time every fill from first submission, before queueing, until its last signed byte leaves the Gateway. Subtract only that fill’s measured cross-zone transit. Its broadcast reply and inclusion come later. All other RPCs and the full wait behind earlier fills count.

| Stage | Estimate | Work on the critical path |
| --- | ---: | --- |
| Ingress | 60 µs | Authenticate, normalize terms, authorize the account and route the request. |
| Preflight | 180 µs | Check key and state freshness. Run required live simulation locally. Reject unbounded exposure even if simulation passes. |
| Funding | 100 µs | Recheck funds. Commit ID, terms, holds, nonce and pending work. |
| Signing | 160 µs | Verify the Protected signer’s signature against funded terms. |
| Dispatch | 100 µs | Commit the exact signed bytes, hash and one-use broadcast permit. |
| Gateway | 70 µs | Recheck owner, permit, approval, limits, stop and expiry at release. |

**Why wait for two commits?** Aeron can queue both a fill and a withdrawal for the last unit. Wait for successful funding before `202` or signing. The second commit saves the exact bytes and permit before release so recovery works after key rotation. Otherwise a crash could hide a live payment. At ~1 ms per zone round trip, two rounds turn **670 µs** into **~2.67 ms elapsed** before queues.

**Where is the risk?** Each 100 µs commit budget covers local messaging, disk sync, applying the command and returning the decision. At 190 µs each, the total rises to 850 µs before queues. Dedicated Rust workers and preallocated buffers trade idle cores for less jitter. Count Java Writer pauses too. Neither estimate proves p99.

**How would we verify it?** Keep arrivals at 10× during slowdowns. Include live checks, disk reads and failover. Compare bursts on one account with contention on a shared pool. Trace queue entry, dequeue, both commits and release with monotonic clocks. Report elapsed and adjusted p99 from individual traces, clock uncertainty, stale checks, refusals and unsent work.

**If we miss**, locate the wait. Move slow checks closer. If a busy account blocks fills, let Solver choose other funded accounts for new work. Reserving more nonces cannot remove the wait for the first provider reply. Limit new work before funding. Keep every accepted step and safety check.

## Failure scenarios

| Failure | How EVM Transaction Sender responds | What the caller sees |
| --- | --- | --- |
| Broadcast times out | Check all hashes and the nonce with independent providers. Keep funds reserved. Silence proves nothing. | Delivery unknown under the original ID. |
| Crash after signing | Recover committed bytes and reconcile. Sign again only if dispatch never committed, release was impossible and authority still holds. | Same ID. Pending if provably unsent, otherwise delivery unknown. |
| Pool drains | Reject spends against reserved funds. If commitments exceed the balance, freeze the pool and reconcile. | Existing holds stand. New requests see the shortfall. |
| Gas prices jump | Recheck within two blocks. Automatically raise only the fee within a funded, preapproved cap if resending is allowed and only one version can settle. Otherwise wait and alert. | Show the oldest blocked nonce and every hash. Any version could settle. |
| Old Gateway survives a partition | An election cannot close old connections. Block every old route and session independently. | Dispatch paused until isolation is proven. |
| Reorg removes inclusion | Keep the old receipt and reservation. Verify the canonical result and actual effect before releasing funds. | A higher revision retracts inclusion. Block dependent credit. |

**Can we guarantee delivery with one RPC?** A crash before sending looks like a lost reply after receipt. Blocking cannot resolve this. The literal rule allows one permit per step across providers. If a send was possible, alert and reconcile without retry or fee bump. An accepted step can remain unsent indefinitely.

**I recommend retrying while authorized (2b).** Repeating identical bytes even to another provider violates “No transaction is sent twice.” Until explicit permission is granted, the single-RPC rule applies. Require proof of at most one finalized execution per route. Keep the chain, account and nonce. External receivers must deduplicate by step.

---

**How retries work under 2b.** Reconcile first. Retry identical bytes with fresh permits, exponential backoff and jitter until confirmed handoff, stop or expiry. Track unresolved sends. Count every permit across providers and failovers, including separately approved fee replacements. At a configurable threshold, alert and continue eligible retries. Crashes can exhaust a hard cap (2a) before the first RPC.

[Chainlink](https://github.com/smartcontractkit/chainlink-evm/blob/f341394a2a0de4997682f556f30de9c8b20ab34e/pkg/txmgr/broadcaster_test.go#L1006-L1052) recovers saved attempts. One blocking [Optimism](https://github.com/ethereum-optimism/optimism/blob/72fcf9479ea7ee1105b823d23da8bf58ba58136d/op-service/txmgr/txmgr_test.go#L442-L469) call can send several times. Disable hidden retries like those in [OpenZeppelin’s provider](https://github.com/OpenZeppelin/openzeppelin-relayer/blob/e9b13408733f56f32440559d00febd3f9abd24ac/src/services/provider/evm/mod.rs#L496-L510). [Geth](https://github.com/ethereum/go-ethereum/blob/v1.16.5/core/txpool/locals/tx_tracker.go#L180-L203) can reinsert only transactions it received. [Fireblocks](https://developers.fireblocks.com/api-reference/transactions/create-a-new-transaction) deduplicates by business ID. [Ethereum’s raw RPC](https://ethereum.github.io/execution-apis/api/methods/eth_sendRawTransaction/) has no such field.

## Reliability and operating controls

**Measure 99.9% monthly for each promise.** Acceptance counts distinct valid steps with timely durable replies. Sending counts accepted steps due that month with timely proof of provider receipt. A lost caller reply can fail the first even when sending succeeds. From first submission, propose 5 ms and 50 ms respectively for Solver, 1 s and 5 s for others. Earlier deadlines apply. Include outages and overload without deductions.

**Protect funds.** Page on a single lost step, uncovered debit or duplicate settlement. Finance links approvals, transfer and step IDs to every permit, hash, reply, timestamp, debit, fee and credit or refund. Reconcile by UTC close or assign an owner and freeze disputed funds. Preserve this history even if monitoring fails.

**Can we accept or send?** Admission needs a majority, current balances and capacity. Dispatch needs exclusive authority, current approvals and stops, a signer and a healthy RPC route. Report both separately from process health by network, workload and account. Show pause reason and age. Keep tracking. Log actor, scope, reason and revision.

**Page immediately on low balances.** Check asset and gas minimums after holds. Show the account or pool, confirmed balance, holds and shortfall. Replenish or redirect new work. If holds lose coverage, freeze spending. Reconcile, verify coverage and obtain independent approval to resume.

**High volatility or low liquidity?** Alert Solver to reduce or pause new fills on affected routes. Require fresh executable quotes and sufficient depth to resume. Preserve approved debit, output and expiry limits on accepted fills.

**Recovery.** Page on quorum loss, failed isolation, stale data, stuck nonces or rising deadline misses. Target takeover in 5 s. Escalate backlog past 60 s and track p99 until recovery.

## Build order from Part 1

1. **Monitor Part 1 first.** Export telemetry asynchronously to [OpenObserve](https://openobserve.ai/docs/) or the [Victoria stack](https://docs.victoriametrics.com/) off-host. Alert independently if it stops. Trace waits by ID and continuously sample CPU stacks with [Parca Agent](https://www.parca.dev/docs/parca-agent/) or [Perforator](https://github.com/yandex/perforator). Track queue age, stage p99, refusals, missing handoffs, stuck nonces and balance gaps by network and workload. Test alerts. Compare p99 at 10× with collection on and off. Fix excessive overhead. Authenticate callers, deny cross-caller reads and recover the same ID after a lost reply.
2. **Colocate unchanged services.** Keep APIs and PostgreSQL. Replay identical traffic and Solver searches. Compare p99, throughput, queue age and refusals. Undo placement if contention offsets savings. After host loss, stay paused until only one host can send.
3. **Make EVM Transaction Sender nonblocking.** Wake workers on commit. Delay an RPC and verify other accounts progress. Drop a notification and kill the worker after commit. Recover every pending ID. Compare p99 with polling. If recovery fails, restore the previous worker under the same authority and rescan.
4. **Separate signing from release.** Only the Protected signer holds keys. Keep dispatch paused until old connections cannot send and each release requires a durable permit.
5. **Rehearse shared funding.** Replay all spends on Aeron Cluster without signing or RPC. Race for the last unit, lose either commit reply and recover after zone loss with ClickHouse offline. Test power loss during log rotation. Verify one ID per key, one owner per nonce, all holds and p99. Discard mismatched copies.
6. **Transfer control once.** Pause competing spends. Retire old writers and senders. Import outstanding IDs, keys, holds, nonces, signed attempts, retry schedules, approvals and stops. Stay paused until balances and pending IDs match and only EVM Transaction Sender controls funds. Recover accepted work first.
7. **Expand gradually.** Upgrade followers individually and verify replay. Start with limited Solver traffic. Add Rebalancing after proving reconciliation, Treasury after racing stops against release and fee replacement after proving one settlement across versions. On safety, p99, refusal or availability regressions, halt new use while preserving recovery and stops. Roll back only against current committed history. An old snapshot alone could make a payment look unsent.
