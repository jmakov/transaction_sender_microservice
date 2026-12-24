# EVM Transaction Sender at 10× load

If Solver reserves 80 of a pool’s 100 tokens, a withdrawal of 40 must fail even from another account. **Every spending path must honor the same holds.** Reserve the maximum enforceable debit and fees per asset before signing. Reject unbounded calls even if simulation succeeds.

## Scale-out and failover

Run Solver, Rebalancing, Treasury and EVM Transaction Sender as separate processes on one host. Budget 38 of 96 physical cores with SMT on. Shared-memory queues save network hops. Host loss affects all four, so keep a full-capacity standby in each of two other zones. Bound queues by caller and account. Reserve capacity for stops, recovery and settlement.

**Source of truth.** Use one [Aeron Cluster](https://aeron.io/docs/cluster-quickstart/replicated-state-machines/) log for replication and elections. Three voters, one per zone, elect a leader to order commands. Each replica of EVM Transaction Sender runs the same deterministic Writer. Wait for disk sync in two zones and a successful decision before acting. Restore a verified snapshot and replay committed entries without external effects.

Keep hot state in RAM and older key bindings on NVMe. Workers build private views from immutable events and rebuild on gaps. Only the Writer grants reservations. Copy history to ClickHouse asynchronously. Using it to authorize spending could miss a recent hold.

**Capacity.** At 10× assume 3,000 steps/s across all networks and hundreds of accounts. Funding, dispatch, handoff evidence and settlement imply 12,000 entries/s before retries. At 30 µs per entry that uses 36% of one Writer core. Scale checks and signing first. Account shards would still need coordination over shared pools.

**Nonce order.** Per network and account, reserve nonce 43 only after recording a node’s acknowledgement of 42’s hash or verifying its inclusion. Keep 42’s hold until settlement or proof it cannot execute. Pause that account on unexplained gaps.

**Recovery.** After host, zone or link loss, a majority elects a leader and catches up. Only the active Gateway broadcasts. Isolate its predecessor first. Without a majority, pause admission, new permits and stop confirmations. Reroute new work around failed providers.

## Contract with the three systems

Callers persist one `Idempotency-Key`, network, account and terms per step. Authorize every request. The Writer binds the key service-wide to one caller, intent and ID. The same commit reserves funds, fees, nonce and capacity and records pending work. The new API then returns `202` and the ID. EVM Transaction Sender owns recovery. Part 1 IDs prove only that intent was recorded.

**Lost reply?** Retry the same key to recover the ID even at capacity. Changed account, network or terms return `409`. A caller retry grants no new broadcast.

| Caller | Caller’s responsibility | EVM Transaction Sender’s responsibility |
| --- | --- | --- |
| Solver | Choose account and terms. Verify the fill. | Require on-chain debit caps, minimum output and expiry. |
| Rebalancing | Own route, transfer ID and step IDs. Match final debits and fees to credits or refunds. | Link attempts to bridge or exchange records. A source receipt alone cannot fund the next step. |
| Treasury | Independent approver signs exact terms, fee cap and expiry (≤15 min) and can revoke. Requester or operator can stop anytime. | Check at funding, signing and release. A committed stop bars new permits. Confirm only after all Gateways block unused permits or are isolated. Earlier sends stay live. |

Poll `GET /transactions/{id}` for versioned status, hashes and receipts. Credit proceeds once, after network finality and proof of the intended effect. Reverts can cost fees. Keep disputed funds reserved.

---

## Solver latency

**Target p99 < 1 ms.** Time every fill from first arrival before queueing until its last signed byte leaves the Gateway. Deduct only measured cross-zone travel on that path. Its broadcast reply and inclusion come later. All other RPCs and nonce waits count.

| Stage | Budget | Stretch | Work on the critical path |
| --- | ---: | ---: | --- |
| Ingress | 60 µs | 25 µs | Authenticate, authorize the account and normalize terms. |
| Preflight | 180 µs | 95 µs | In parallel, check the key and run required live simulation on fresh local state. |
| Funding | 100 µs | 45 µs | Recheck funds. Commit holds and the signing job. Reply and sign independently. |
| Signing | 160 µs | 95 µs | Only the Protected signer holds keys. Check the exact signed bytes against funded terms. |
| Dispatch | 100 µs | 45 µs | Recheck authority. Commit exact signed bytes, hash and a one-use permit. |
| Gateway | 70 µs | 35 µs | Check authority, permit, order, fees, approval and expiry. Serialize stops with handoff. |

**Why two zone rounds?** Fund before signing to cover the debit. Save bytes before release to recover every attempt. Include local messaging, disk sync, application and reply in both commits. Workers submit asynchronously. While A waits for signing, the Writer can fund B. A’s verified signature returns as a command.

**Estimate.** 670 µs + 100 µs for queues + 25 µs timing uncertainty = **795 µs**. Two 1 ms trips bring elapsed time to **2.795 ms**. At 190 µs per commit, adjusted time reaches 975 µs. Dedicated Rust workers with preallocated buffers trade idle cores for less jitter. Count JVM pauses in Aeron too.

The **465 µs** stretch case keeps the 125 µs allowance. Assume faster storage, separate verifiers and 15 µs per Writer decision by preparing inputs during replication. Neither estimate proves p99.

**Test at 10×.** Hold arrivals fixed through overload and failover. Trace queues, live checks, commits and release with monotonic clocks. Compute elapsed and adjusted p99 from traces including bursts and cold reads. Report refusals and unsent steps. Scale slow stages. A 1 ms nonce wait alone misses the target. Spread new fills across funded accounts and decline excess work before funding.

## Failure scenarios

| Failure | Response | Caller sees |
| --- | --- | --- |
| RPC timeout | Check all hashes and the nonce with independent providers. Silence proves nothing. | Delivery unknown, same ID and hold. |
| Crash after signing | Recover committed bytes. Sign again only if dispatch never committed, release was impossible and approval still holds. | Pending if provably unsent, otherwise unknown. |
| Pool drains | Reject withdrawals against holds. Freeze and reconcile any shortfall. | Holds stand. New requests see insufficient funds. |
| Gas spike | Recheck within two blocks. If retries are allowed, raise only the fee automatically within a funded, preapproved cap. Otherwise wait and alert. | Blocked nonce and all hashes. Any version could settle. |
| Old Gateway survives | Independently block all old routes and open sessions. Enforce pending stops. | Dispatch paused until isolation is proven. |
| Reorg | Retain receipts and holds. Recheck the canonical outcome and actual effect. | A newer status retracts inclusion. Credit waits. |

---

**Default to one broadcast RPC per step.** A crash before sending looks like a lost reply after delivery. Bind one permit to one Gateway instance. Consume it once before handoff. Disable hidden retries and never replay permits. If uncertain, alert and reconcile without resending or raising fees. An accepted step survives but may remain unsent indefinitely. Count the missed handoff.

**I recommend a contract change (2b).** Identical bytes still count as a second physical send. Require explicit permission and proof of at most one final execution across all attempts. External receivers must deduplicate by step. Reconcile first. Retry the same bytes with fresh permits until confirmed handoff, stop or expiry. Keep network, account and nonce. Fee changes need separate approval. Persist permit counts across providers and failovers. Back off exponentially with jitter. Alert at a configurable threshold and continue while authorized. Crashes can exhaust a hard cap (2a) before the first send.

[Chainlink](https://github.com/smartcontractkit/chainlink-evm/blob/f341394a2a0de4997682f556f30de9c8b20ab34e/pkg/txmgr/broadcaster_test.go#L1006-L1052) recovers saved attempts. One blocking [Optimism](https://github.com/ethereum-optimism/optimism/blob/72fcf9479ea7ee1105b823d23da8bf58ba58136d/op-service/txmgr/txmgr_test.go#L442-L469) call can send repeatedly. [OpenZeppelin](https://github.com/OpenZeppelin/openzeppelin-relayer/blob/e9b13408733f56f32440559d00febd3f9abd24ac/src/services/provider/evm/mod.rs#L496-L510) retries inside its provider. [Geth](https://github.com/ethereum/go-ethereum/blob/v1.16.5/core/txpool/locals/tx_tracker.go#L180-L203) can reinsert transactions it already knows. [Fireblocks](https://developers.fireblocks.com/api-reference/transactions/create-a-new-transaction) supports a business ID. [Ethereum’s raw RPC](https://ethereum.github.io/execution-apis/api/methods/eth_sendRawTransaction/) does not.

## Reliability and operating controls

**Two monthly 99.9% objectives.** Count timely `202` replies per distinct valid step and timely proof of provider receipt per accepted step due. From first submission allow 5 ms and 50 ms respectively for Solver, 1 s and 5 s otherwise. Earlier deadlines apply. Count outages and overload.

**Protect funds.** Page immediately on low asset or gas balances after holds. Replenish or redirect new work. Freeze uncovered pools. Page on any lost step or duplicate settlement. By UTC close, Finance matches transfer and step IDs to approvals, permits, hashes, replies, timestamps, debits, fees and credits or refunds. Assign an owner to each gap and retain holds.

**Health.** Report liveness, admission (quorum, balances and capacity) and dispatch (authority, signer and provider) by network and workload. Page on lost monitoring or quorum, failed isolation, stale evidence, stuck nonces or rising deadline misses. Target takeover in 5 s and backlog recovery in 60 s. Pause volatile or illiquid routes until quotes and depth recover. Audit pauses, track prior sends and require independent approval to resume.

## Build order from Part 1

1. **Observe first.** Export traces, metrics and logs off-host to [OpenObserve](https://openobserve.ai/docs/) or the [Victoria stack](https://docs.victoriametrics.com/). Continuously sample CPU with [Parca Agent](https://www.parca.dev/docs/parca-agent/) or [Perforator](https://github.com/yandex/perforator). Test alerts and compare 10× p99 with collection on and off. Verify caller isolation and lost-reply recovery.
2. **Colocate unchanged services.** Retain PostgreSQL. Undo placement if contention worsens p99 or throughput.
3. **Remove blocking waits.** Wake workers on commit and keep recovery scans. Drop a notification and restart mid-send. Verify every ID survives and other accounts progress despite slow RPCs.
4. **Separate signing and release.** Disable old send paths. Verify every release requires a durable permit.
5. **Shadow the Writer.** Replay all spends without signing or sending. Test races, power loss, zone loss and p99. Require identical replay and full recovery. Prefer synchronous PostgreSQL if it meets the same goals with less change.
6. **Transfer authority once.** Pause competing spends and isolate old senders. Import idempotency keys, terms, IDs, holds, nonces, signed attempts, retry schedules, approvals and stops. Treat unresolved send claims as possibly live. Reconcile balances and pending IDs. Resume accepted work first.
7. **Expand gradually.** Upgrade followers first. Limit initial Solver traffic. Add Rebalancing after proving reconciliation, Treasury after testing stops during release and fee replacement after proving single settlement. Halt on safety, availability or p99 regressions. Roll back only with current committed history.
