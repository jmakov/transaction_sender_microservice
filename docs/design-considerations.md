# Transaction sender design

A solver submits an intent once and follows one request ID through retries, inclusion and possible reorgs. The [HTTP contract](openapi.yaml) defines the client view. The [runbook](running.md) explains how to interpret it.

## Who decides what

| Owner | Decision | Evidence |
|---|---|---|
| Sender | Did this EVM call execute, and is its block final? | Signed hash, block membership, receipt, canonicality and finalized ancestry. |
| Solver | Was the order fulfilled? | Expected account, asset, amount and contract events or state at the required milestone. |
| Settlement system | Can funds be released or a claim credited? | Verified fulfillment, finality and the system's own authorization rules. |

For `approve → fill`, the solver checks the required allowance before submitting the fill. Even a successful EVM call can leave a business condition unmet. The solver reserves ERC-20 inventory and owns optimistic execution risk. Unknown or contradictory evidence must block irreversible release. Independent calls can proceed while earlier claims await settlement.

## One request through the service

1. **Admission.** [Axum](../crates/sender/src/api.rs) validates the five fields and requires a service-wide `Idempotency-Key`. PostgreSQL binds the key to the normalized intent, including optional fee and deadline constraints. Only a committed row earns `202`. A matching replay recovers its ID even at capacity. A changed intent conflicts. Two different keys can produce two executions.
2. **Preflight.** The [send worker](../crates/sender/src/worker/submission.rs) checks chain identity, reconciles nonces and funds, and estimates independent calls concurrently. Before the deadline, RPC outages are retryable and an estimate revert (RPC code 3), excessive gas or an unauthorized amount can end the request. If the deadline passes during estimation, the next sweep records expiry even when the estimate would have caused a refusal.
3. **Reservation.** Lock the chain and sender row, recheck the request and quote against current limits and reserve native funds. Commit the nonce, signed EIP-1559 envelope and hash together. A local pending count alone cannot identify who owns a nonce.
4. **Dispatch.** A separate transaction debits a call slot. Only the first committed claim for `n` opens allocation of `n+1`. The next send can proceed while the first RPC is in flight. A crash after the debit leaves the attempt potentially live. Preserve the owner, hold and remaining budget.
5. **Observation.** Store distinct receipt observations, publish valid provisional evidence, then verify the branch asynchronously. A separate checkpoint audit continues even if requests stop arriving and every outstanding receipt lookup returns null. GET reads PostgreSQL without triggering RPC calls.

### Where Rust enforces ordering

| Boundary | Compile-time guarantee | Runtime check |
|---|---|---|
| [Startup](../crates/sender/src/config/startup.rs) | `ConfiguredLanes → RestoredLanes → Running`. Only restored lanes can serve or run workers. | Verify saved signatures, including exhausted attempts, then check receipts and finality proofs. |
| [Signing](../crates/sender/src/store/signing.rs) | `AcceptedIntent → PreflightedIntent → CommittedAttempt`. The signing module owns the key. | Lock and recheck the stored body, authorization, checkpoint and nonce ownership after RPC. |
| [Broadcast](../crates/sender/src/store/dispatch.rs) | A committed claim yields one consumable `DispatchPermit`. The [RPC client](../crates/sender/src/rpc.rs) exposes specific reads. | The claimed bytes must match the hash signed or reconciled in this pass. Compare the RPC reply with that same hash. |
| [Receipt assessment](../crates/sender/src/worker/receipts/branch.rs) | Only a verified branch can bind a receipt and its block into a single-use assessment. | Check membership, execution facts, ancestry and the current checkpoint before publication. |

The [signature verifier](../crates/sender/src/store/attempt.rs) recovers the signer and checks the chain, nonce, recipient, value, calldata, transaction hash and maximum execution fee against the stored request. A mismatch freezes that lane and disputes the request. A failed claim rolls back its call debit before any broadcast.

The [compile checks](../crates/sender/tests/compile_checks/crate_modules.rs) exercise internal callers. [Workflow tests](../crates/sender/tests/workflow.rs) cover races, restart and contradictory data. [OpenAPI validation](../crates/sender/tests/openapi/validation.rs) checks published examples and actual response bodies.

## Gas and native funds

Use integer wei. The [quote](../crates/sender/src/model.rs) rounds the estimated gas up with 20% headroom. The padded limit must fit both the network policy and the block. At inclusion and on restart, check that the full signed limit fits after subtracting gas spent by earlier transactions in the block. The price cap is `2 × base fee + suggested priority fee` in wei per gas.

- Compare `gas limit × price cap` against the tighter of the request and configured execution ceilings.
- Reserve `value + maximum execution fee + ceil(surcharge estimate × 1.25)`. For example, 21,000 gas at a 12 wei/gas cap, 1 wei of value and a 101 wei estimate require `25,200 × 12 + 1 + 127 = 302,528 wei`.
- Check all holds against a finalized, hash-pinned balance. After restart, fund any higher surcharge on outstanding attempts before new allocations. Lowering the estimate cannot shrink a live hold.
- A consumed nonce without a receipt stops retries but keeps the hold. Reuse funds after a verified final and checkpoint account for the debit, or when non-dispatch is proven.

The surcharge is a fixture estimate. A network with uncapped additional fees cannot offer a hard all-in guarantee under this policy. See [EIP-1559](https://eips.ethereum.org/EIPS/eip-1559) and [OP Stack fees](https://docs.optimism.io/op-stack/transactions/fees).

## Failure and recovery

| Scenario | Sender behavior |
|---|---|
| Expiry between signing and first claim | Release the unsent reservation. The next eligible request can take that nonce. |
| Timeout, crash or missing acknowledgement after claim | Look up the hash before retrying identical bytes. A null receipt cannot prove eviction. No automatic cancellation or fee replacement. |
| Stalled low nonce | Later signed calls can queue behind it. GET identifies the blocker. Exhausted work remains observable indefinitely. Other funded lanes can continue. |
| Retry on a shorter branch | A stale head preserves the retry baseline. Proven divergence starts a fresh interval without extending the deadline or call budget. |
| Changed gas or fees | Defer retries until the existing signature fits. An RPC outage backs off independently of head progress. |
| Unexpected account activity | Freeze new dispatch on that lane and keep observing other sent work. Require reconciliation before reuse. |
| Conflicting finalized block history | Quarantine all senders on the affected chain and dispute published finals. Other chains continue. |

### Receipt evidence and reorgs

Bind each observation to a transaction hash and inclusion block hash. Check sender, recipient, outcome, signed gas and price bounds, log order and any supplied bloom. Supplement missing fields only if observations agree. A malformed non-null receipt or contradictory execution evidence can freeze the lane. Raw provider extensions stay private.

A missing ancestor leaves evidence provisional. To establish canonical inclusion, match the block height, hash and transaction at the reported index. Check cumulative gas against block use and effective price against the base fee. A different verified block at that height can orphan the receipt. An orphan may return until finalized ancestry excludes that block. The same transaction might execute differently in a later block.

Both local profiles require a verified `finalized` head. An older finalized head is checked against evidence pinned at its height. An unproven regression cannot move the checkpoint backwards. Even matching hashes must agree on parent, gas fields and ordered transaction hashes. These are consistency checks against a trusted node. A consistently dishonest node can still mislead the sender.

## Security and persistence

The loopback API has no caller authentication. Anyone with access can authorize spending from configured accounts. Restrict local access and protect environment variables, database rows and backups. Signed bytes can be rebroadcast without the key. The 256 KiB request limit and per-lane admission limits bound some resource costs. They do not authenticate callers.

Run one sender per database. Startup checks stored evidence before routing requests. Preserve all idempotency bindings and distinct observations. Storage grows with history. Define a public lookup and replay horizon before pruning.

## Capacity and latency

The assessment asks for hundreds of transactions per second across networks and multiple transactions per block. The following figures are arithmetic estimates.

- At 300 distinct intents/s split over four lanes, each lane has about 13.3 ms per intent for serialized work at full utilization. One busy lane has 3.33 ms. Sustained operation needs headroom.
- Starting empty at 75 intents/s per lane, stalled inclusion fills 4,096 slots in about 55 s. If inclusion keeps up but finality stops, 131,072 outstanding slots last about 29 min.
- The [supervisor](../crates/sender/src/worker.rs) waits 250 ms after each successful pass. Each worker backs off independently up to 5 s on errors. For ideal fixed 250 ms polling and uniform arrival, median extra wait is 125 ms and p99 is 247.5 ms per polling boundary. Actual delays also include pass duration, queueing, RPC and database work.

Submission and receipt polling each allow 16 concurrent operations per lane. Receipt queries page through 64 requests at a time and share ancestry checks. Polling is simple to recover but costs provider calls. To validate throughput, count distinct first broadcasts separately from POSTs and retries, track queue growth and p95/p99 latency, and test both balanced and single-sender load with receipt reads active.

## Observability

Today the sender emits local [tracing events](running.md#startup-and-local-logs). A future OpenTelemetry exporter would send sanitized logs, traces and metrics to the existing OpenObserve instance. Use bounded queues, timeouts and local drop counters. A telemetry outage must leave sending and observation independent.

- Count admissions, first broadcasts, total sends, inclusions, retractions and finals separately. Chart queue age, RPC duration, lock wait and commit latency.
- Limit metric labels to configured networks, sender aliases, operations and outcomes. Use request IDs in logs and traces. Exclude keys, credentials, calldata and signed envelopes.
- Alert immediately on proven nonce or finalized-history contradictions. Warn on stale heads, stalled finality or aging backlog with outstanding work. Set per-chain thresholds after a representative run.

## Interactive scenarios

Open the local Archify HTML files in a browser. The [editable sources](diagrams/sources) are alongside them. These are design walkthroughs. Fee bumps, chain-specific milestones, event streaming and telemetry export are future work.

| Follow | Walkthroughs |
|---|---|
| Request and recovery | [Lifecycle](diagrams/transaction-lifecycle.html) · [Lost RPC reply](diagrams/lost-rpc-reply.html) · [Two fills in one block](diagrams/nonce-ordering.html) · [Reclaim an unsent nonce](diagrams/reclaim-nonce.html) |
| Consumer decisions | [Fill after a reorg](diagrams/fill-after-reorg.html) · [Fulfillment and settlement](diagrams/fulfillment-and-settlement.html) |
| Chain-specific examples | [Base sequencer inclusion](diagrams/base-sequencer-inclusion.html) is provisional. [OP finality](diagrams/op-finality.html) shows why advancing heads alone are insufficient. |
| Proposed integrations | [Receipt delivery](diagrams/receipt-delivery.html) · [OpenObserve outage](diagrams/observability.html) |

### Proposed extensions

- **Delivery.** Wake workers after admission and subscribe to heads per network. Keep periodic reconciliation for gaps and disconnects. For resumable SSE, assign a cursor by updating a shared counter in the evidence transaction. Each consumer checkpoints independently. Serializing that counter adds a potential bottleneck.
- **Fee replacement.** Reconcile every known hash first. In the proposed fixture policy, replace only if a fresh quote justifies an increase. Raise both fee fields by at least 10% rounded up and at least 1 wei/gas. Keep the nonce, gas limit and intent fixed, recheck all budgets and continue observing every candidate.
