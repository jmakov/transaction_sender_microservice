# EVM transaction sender · problem map

A solver asks the sender to execute one instruction on one chain. The expensive mistake is executing that instruction twice after a lost reply. Give the solver a stable request ID, bind its intent to one sender nonce, and retain every signed attempt until the chain establishes the outcome.

Start with the [edge cases for all seven assessment considerations](design-considerations.md). In the lifecycle diagram, **Tracking** opens two submission scenarios and **Included** opens a receipt that changes after a reorg.

- [What can the solver conclude?](diagrams/transaction-lifecycle.html)
- [The node accepts a transaction and its reply is lost](diagrams/lost-rpc-reply.html)
- [Two fills can share a block](diagrams/nonce-ordering.html)
- [Can the next request use an expired nonce?](diagrams/reclaim-nonce.html)
- [A fill succeeds on an orphaned block, then fails after expiry](diagrams/fill-after-reorg.html)
- [The user received the fill. Has the solver been credited?](diagrams/fulfillment-and-settlement.html)
- [OP Mainnet keeps producing blocks. Is the fill final?](diagrams/op-finality.html)
- [What can fulfillment infer from Base sequencer inclusion?](diagrams/base-sequencer-inclusion.html)
- [How quickly can consumers see a receipt or a retraction?](receipt-latency.md)
- [How does an operator diagnose a stalled sender in OpenObserve?](observability.md)

## What the assessment asks

The HTTP client supplies `to`, `value`, `data`, `network` and `sender`, gets a hash or identifier, then retrieves the final success or failure receipt. The service selects gas price and gas limit, manages nonces and retries, and supports multiple EVM networks and externally owned accounts (EOAs). RPC endpoints and private keys come from environment variables. The scale target is hundreds of transactions per second **in aggregate**, with multiple transactions per block possible on any supported network. The exercise budgets about four hours. Assessment, pp. 1–3

**Agreed network scope.** One sender service supports at least two distinct EVM networks concurrently. Each configured network maps the request’s `network` value to an expected chain ID and an RPC URL supplied through an environment variable. Verify the endpoint’s `eth_chainId` against that binding before signing. Broadcasts, retries and receipt lookups follow the request’s original network. The choice of named networks stays open.

**Settled assumption.** The service exclusively controls each configured sender on each enabled chain. All competing attempts in the normal workflow originate here. The design assumes a single trusted submitting client and ordinary transfers and contract calls. Both v1 profiles require verifiable finalized-head evidence.

The sender provides execution and finality evidence directly to two downstream consumers. Fulfillment owns the verdict about the user’s order. Financial settlement owns the verdict about payment or credit against an obligation. [Evidence and responsibilities](design-considerations.md#transaction-finality-business-fulfillment-and-financial-settlement)

## Architecture invariants

| Owner | Invariant | Observable consequence |
|---|---|---|
| Sender | **Publish the first receipt without waiting for finality.** Once the receipt matches the chain, signed attempt and block reference and is durably recorded, expose it on the next status read. Label ancestry as unchecked until verified. | Pause the finality watcher after recording a receipt. Both consumers can still read the receipt, its block hash, execution status and current assessment. |
| Sender | **Track canonicality and finality asynchronously under an explicit per-network policy.** Networks can share a rule. Promote a receipt only on evidence that satisfies that rule for its exact block. | More blocks or a timeout cannot substitute for a required finalized head. A proven reorg retracts the provisional inclusion. A single missing RPC result cannot establish a reorg. |
| Sender | **Retain distinct evidence and assessment changes.** Keep receipts keyed by chain, transaction hash and block hash, including orphaned inclusions. Preserve material disagreements, including conflicting payloads for the same key and their sources. Deduplicate identical repeat polls. Keep this history without pruning in the first iteration. | Hash H succeeds in block X and fails in block Y after a reorg. Both receipts remain available. A duplicate poll adds no new execution or fee. |
| Solver | **Own fulfillment and the risk of acting on provisional evidence.** The solver checks order terms and decides which milestone suffices for each action. | A provisional fill that disappears reopens the fulfillment decision. Any irreversible action already taken remains a fact to reconcile. |
| Settlement authority | **Authorize release outside the sender.** An irreversible release requires sufficient, consistent evidence for that obligation under the authority’s policy. A missing or disputed prerequisite holds that release. | A fill receipt by itself cannot authorize payment. If asked to execute an authorized settlement transaction, the sender treats it as a separate instruction and reports its own outcome. |
| Sender | **Settlement finality never gates submission of independent work.** Independence means the new instruction is authorized, funded and free of a business or state dependency on the earlier result. | Leave A’s settlement pending and broadcast B. Even on the same EOA, B can be submitted at the next nonce. Execution still observes nonce order. If B needs A’s proceeds or allowance, B is dependent. [Two fills can share a block](diagrams/nonce-ordering.html) |

Two additional invariants protect those promises across retries and reorgs.

- **One current owner per nonce, at most one nonce per intent.** A terminal, provably unsent reservation can be reassigned. Once any dispatch claim commits, ownership is fixed. Before broadcast, durably bind the signed bytes, hash and claim to the current owner. Identical retries reuse the bytes. A lost reply or reorg cannot allocate a fresh nonce for the intent. [Expiry and stale-worker race](design-considerations.md#expiry-after-nonce-allocation) · [Lost RPC reply](diagrams/lost-rpc-reply.html)
- **At most one current canonical inclusion per intent.** Status reads expose a per-request revision. A reorg can advance the revision while withdrawing the current receipt. A late observation cannot reinstate it without fresh ancestry evidence. If evidence contradicts an already published final result, flag the dispute for reconciliation before publishing a competing result. [Receipt and reorg states](design-considerations.md#submission-and-receipt-states)

## Follow the solver’s work

| Workflow | What the client or operator does | Guarantee the sender needs |
|---|---|---|
| Independent fill | Submit a transfer or contract call. Poll while doing other work. | Return `202 Accepted` only after the intent commits. A later receipt identifies the winning hash and block. |
| Two identical-looking fills | Give each business instruction its own key. Repeat the original key after an HTTP timeout. | Same key and same normalized fields return the original ID. Same key with changed fields returns `409 Conflict`. Identical bodies with distinct keys remain distinct instructions. |
| Burst from one wallet | Submit A and B on one chain before either is included. | Assign consecutive nonces under a short lock. Both can be in flight and can enter one block. The lower nonce can hold up the higher one. A second sender or chain progresses independently. |
| Approval followed by fill | Submit an approval, then decide when the dependent call may run. | A reverted approval still consumes its nonce. If the fill requires the approval to succeed, wait for the required receipt and verify the allowance/effect. Concurrent requests have no business-order guarantee by HTTP arrival. |
| Cross-chain operation | A solver fills on one chain and later settles on another. | Each leg has its own intent, nonce space, fees and finality. The solver decides whether the first leg’s evidence authorizes the next. The sender reports each result independently. |
| Opportunity expires while pending | Stop increasing fees when the execution is no longer worthwhile. | A signed attempt already in circulation can still execute. A caller timeout or a stopped retry loop cannot revoke it. An enforceable execution deadline belongs in the contract call where available. |

Ethereum account nonces and receipt status define the ordering and execution semantics behind these examples. A successful top-level call can still produce a business result the solver must check. [Ethereum accounts](https://ethereum.org/developers/docs/accounts/) · [Receipt status, EIP-658](https://eips.ethereum.org/EIPS/eip-658)

## Keep three identities

| Identity | Lifetime and invariant |
|---|---|
| Request ID | One accepted intent. Bind the caller’s idempotency key to the normalized chain, sender, recipient, value in wei and calldata. Clients keep the key across transport retries. Retain the binding for the advertised retry horizon, including after completion. |
| Nonce slot | One `(chain_id, sender_address, nonce)` has at most one current owner. Retain prior, provably unsent assignments in the request history. An intent has at most one slot. Aliases for the same chain and address resolve to the same lane. |
| Attempt hash | One signed envelope. Replaying its bytes preserves its hash. A fee-only replacement gets a new hash while retaining the slot, destination, value, calldata and gas limit. Either version can win on the canonical chain. |

A receipt belongs to a particular inclusion of an attempt. The same hash can succeed in one block and fail in another after a reorg. [Proposed submission and receipt states](design-considerations.md#submission-and-receipt-states)

Under the proposed API, `POST /transactions` with `Idempotency-Key` returns the request ID and a `Location` to poll. A repeated matching POST returns the existing ID even while the sender is saturated. At capacity, reject new work with `429` before accepting it. `GET /transactions/{id}` returns the stage, reason for any hold, attempt hashes and the winning receipt when known. A caller can distinguish **accepted**, **tracking**, **included** and **final**. Tracking can expose an RPC acknowledgement or an unknown submission outcome. A signed hash alone establishes only the attempt’s identity. [Alloy transaction lifecycle](https://alloy.rs/transactions/transaction-lifecycle/) · [Ethereum JSON-RPC](https://ethereum.org/developers/docs/apis/json-rpc/)

## Cases that change the design

| Observation | Safe action | What the caller learns |
|---|---|---|
| HTTP reply lost just after the database commit | Replay the key. Uniqueness resolves simultaneous retries. A conflicting payload leaves the original intact. | Same request ID, even across a process restart. |
| Worker dies before commit, after commit but before send, or after send but before recording a reply | Commit the slot, signed bytes and local hash together. Publish only committed bytes. On restart scan outstanding records, check known hashes and rebroadcast the saved bytes when appropriate. | Rollback before commit leaves the accepted request eligible. Either later crash point yields the same recoverable attempt. |
| RPC timeout, rate limit, `already known`, or null receipt | Back off transient calls within a bounded retry budget. Treat recognition as evidence about that hash. Continue observation after active retries stop. | Uncertain or pending. A null receipt can mean pending, unknown, evicted or temporarily invisible to this node. |
| `nonce too low`, or pending count moves unexpectedly | Inspect known receipts, chain identity, canonical account nonce and missing local history. A pending count reflects one node’s view. An unexplained occupant on the verified chain contradicts the expected sender history. Hold new allocation on that lane until evidence explains the discrepancy. | Either a known winning attempt or an unresolved incident. The account count alone cannot identify the fill. |
| Oldest attempt stalls, higher nonces already queued | Repair the lowest missing nonce first. Reprice the same slot within policy. If the node declines a higher nonce, keep its recorded owner and retry when the gap closes. | Which request blocks this sender, and why. Other lanes continue. |
| Replacement is underpriced, hits its cap, or races the original | Use the node/network replacement policy. For a type 2 replacement, account for both tip and fee cap. Persist each version before sending, continue watching all candidate hashes, and hold when budget is exhausted. | Stable request ID. The original hash can supply the final receipt after the replacement was sent. |
| Gas estimation reverts, RPC is unavailable, or execution later fails | Distinguish deterministic preflight refusal under the selected policy from temporary estimation failure. A successful estimate is state-dependent. If execution fails in a block, return the actual status-0 receipt after finality. | Preflight refusal has a reason and no receipt. Mined failure incurred fees and consumed the nonce. |
| Receipt appears, disappears, or moves to another block | Record its block hash and height. On inconsistency, verify canonical ancestry. A lagging RPC warrants another observation. A proven reorg returns the request to tracking. Check all hashes again. | Provisional inclusion can be withdrawn. Final success and final execution failure both carry the canonical receipt. |

Geth exposes separate pending and queued transactions and a configurable replacement policy. First inclusion, confirmation depth and consensus finality have different meanings. On OP Stack, the sequencer’s latest block, safe head and finalized head give different assurances. [Geth transaction pool](https://geth.ethereum.org/docs/interacting-with-geth/rpc/ns-txpool) · [Geth pool configuration](https://geth.ethereum.org/docs/fundamentals/command-line-options) · [Receipt RPC](https://ethereum.github.io/execution-apis/api/methods/eth_getTransactionReceipt/) · [OP Stack finality](https://docs.optimism.io/op-stack/transactions/transaction-finality)

### What must hold before taking a nonce?

- **Valid intent.** Parse addresses and calldata to bytes. Accept the value as an exact unsigned integer string in wei. Reject malformed or overflowing values. Zero-value calls and empty transfer calldata are valid. Resolve the requested chain/sender pair from configuration, verify the RPC chain ID and match the signer’s derived address. A caller who can select a signer can spend from it under the assessment’s trusted-client assumption. Keep keys, RPC credentials and replayable raw signed bytes out of API responses and logs.
- **Affordable execution.** Estimate gas for the actual sender, recipient, value and data. Apply a bounded margin with explicit upward rounding and check chain and service limits. For type 2 transactions, derive tip and max fee from current fee observations and apply caps. For a supported legacy profile, use its gas price. Use checked integer arithmetic for value plus gas limit times the maximum unit price. Reserve outstanding exposure across the lane, updating the difference for replacements. Otherwise two individually affordable requests can overcommit one balance. Some L2s charge additional data or operator fees. Each supported chain needs an explicit total-cost policy. [Gas estimation](https://ethereum.github.io/execution-apis/api/methods/eth_estimateGas/) · [EIP-1559](https://eips.ethereum.org/EIPS/eip-1559) · [OP Stack fees](https://docs.optimism.io/op-stack/transactions/fees)
- **Known starting point.** On first use, reconcile the canonical account nonce, the node’s pending view and local ownership. For a new dedicated EOA with no pending work, initialize from the observed chain nonce. If pending work predates local history, require reconciliation before taking over. For an existing EOA, recover outstanding slots from storage. Blindly adopting either the lowest or highest reported count can reuse a live slot or strand a gap. [Alloy nonce managers](https://docs.rs/alloy/latest/alloy/providers/fillers/struct.NonceFiller.html)

## Rust and PostgreSQL for a first iteration

| Approach | What it provides | Fit for this assessment |
|---|---|---|
| Alloy provider with an in-memory nonce manager | A shared cached manager coordinates local reservations. Independent cached managers can conflict. The simple manager fetches a pending count per request and leaves concurrent reservation to the caller. [Alloy nonce filler](https://docs.rs/alloy/latest/alloy/providers/fillers/struct.NonceFiller.html) | Smallest ephemeral prototype. Restart loses the association between an acknowledged intent and its signed attempts. |
| Alloy plus PostgreSQL | Alloy builds and signs typed envelopes and exposes RPC methods. PostgreSQL transactions, uniqueness and row locks can own intent identity and nonce assignment. [Alloy](https://alloy.rs/transactions/transaction-lifecycle/) · [PostgreSQL locking](https://www.postgresql.org/docs/current/explicit-locking.html) | **Recommended.** Replay of an accepted request and recovery after an ambiguous send justify durable state even for one process. Pass the allocated nonce explicitly. |
| OpenZeppelin Relayer | Existing Rust service with submission/status APIs, fee handling, replacements and confirmation tracking. [Stable EVM integration](https://docs.openzeppelin.com/relayer/1.10.x/evm) | Closest off-the-shelf comparison. Use its client workflow as a reference. Adopting it would require verifying our replay, persistence and finality contracts. |
| OP Stack transaction manager | Existing Go implementation of concurrent sends, repricing, resubmission and confirmation. Its API explicitly accounts for inclusion after the caller stops waiting. [OP transaction manager](https://github.com/ethereum-optimism/optimism/blob/develop/op-service/txmgr/txmgr.go) | Reference for failure handling. Keep the assessment implementation in Rust. |

One Rust process can run an Axum HTTP handler, bounded Tokio workers and a receipt watcher. SQLx can execute the short PostgreSQL transactions. Logical records include the immutable intent, sender cursor, assigned slot, signed attempts and receipt observations. The slot is unique by both its owner request and its chain/sender/nonce tuple. Commit each material observation and any resulting change to the request’s current assessment together. Outstanding records supply the recovery queue. [Axum](https://docs.rs/axum/latest/axum/) · [SQLx transactions](https://docs.rs/sqlx/latest/sqlx/struct.Transaction.html)

Preflight network calls happen outside the lock. In a short transaction, lock the sender cursor, verify eligibility and reservations, assign the lowest available nonce, sign locally, and store the bytes/hash with the slot and updated cursor. Preserve the request’s assignment history separately from current ownership. Signing or commit failure rolls back the allocation. An indeterminate commit requires a read by request ID. Once the predecessor’s first dispatch claim commits, the next nonce can be allocated while the first RPC is in flight. If the predecessor expires provably unsent, assign its released nonce first. [Dispatch and expiry ordering](design-considerations.md#expiry-after-nonce-allocation)

### Where Rust enforces ordering

| Transition | What still needs runtime evidence |
|---|---|
| [`ConfiguredLanes → RestoredLanes → Running`](../crates/sender/src/config/startup.rs) | Restore every required sender and validate saved receipt projections against the selected database before exposing routes or workers. |
| [`AcceptedIntent → PreflightedIntent → CommittedAttempt`](../crates/sender/src/store/signing.rs) | Recheck the exact stored body, deadline, fee ceiling, native balance and nonce under lock. Recovery reconciles an existing signature separately. |
| [`CommittedAttempt → DispatchPermit → send`](../crates/sender/src/store/dispatch.rs) | One committed claim spends one slot. Even an identical-byte retry needs a new permit. A crash can consume the slot without dispatching. |
| [`UnverifiedBranch → VerifiedBranch`](../crates/sender/src/worker/receipts/branch.rs) | Follow parent links. A link to the saved checkpoint supports provisional assessment. An audited finalized head also authorizes finality through its height. |
| [`ObservedReceipt → Included → Finalized`](../crates/sender/src/worker/receipts/branch.rs) | Check height, hash and indexed transaction membership. Reject conflicting inclusions. Storage consumes one bound assessment and rechecks the signed envelope and current checkpoint under lock. |

Each poll can reassess a retained observation. A competing block at the same height can show that the receipt was already orphaned on its first check. It may return until a finalized competing block excludes it. Missing ancestry cannot establish a reorg. When the finalized tag regresses, a different latest fork alone proves no finalized conflict. Contradictory contents for the saved hash do prove a conflict.

Run `cargo +nightly test --doc --workspace` for the positive and compile-fail examples. The [internal test harness](../crates/sender/tests/compile_checks/crate_modules.rs) compiles against the same Rust modules as the workers, so it checks crate-internal access too. The [local workflow tests](../crates/sender/tests/workflow.rs) exercise database races and RPC contradictions separately.

## First acceptance scenarios

| Drive this scenario deterministically | Required observation |
|---|---|
| Barrier-release two identical POSTs, then replay after a lost HTTP response | One intent, one slot at most, same ID. Changing one field under that key returns a conflict. |
| Configure two scripted RPC endpoints via environment variables with distinct chain IDs. Submit two requests on the first network and one on the second using the same sender address. | The first network allocates consecutive nonces and can broadcast both attempts before a receipt arrives. The second allocates independently. Each endpoint sees only its network’s broadcasts and receipt lookups. |
| Configure two EOAs on the same simulated chain using separate disposable private keys supplied via environment variables. Submit one request per sender through the HTTP API. Have one execution succeed and the other fail. | Each signed attempt recovers to the requested address and uses that account’s nonce. Each POST returns its own stable ID. Looking up each ID after finality returns the full receipt for the correct attempt, with status 1 and 0 respectively. |
| Swap the two RPC URLs while keeping the expected chain IDs fixed. | The chain-ID check detects each mismatch before signing or broadcasting. |
| Inject a crash on either side of commit and RPC send | Every emitted byte sequence belongs to an already committed attempt. Recovery preserves its hash and owner. No second nonce for that intent. |
| Allow a replacement, then include the older hash. Reorg its block and include the replacement with status 0 | Provisional result is withdrawn. Only the canonical winner supplies the final failed receipt. No new intent or slot is created. |
| Keep the RPC head fixed through an outage, then advance enough heads to trigger repricing. Return a changed quote and later include the original hash after the send deadline. | No bump during the outage. Reconcile every candidate before an authorized bump. The deadline stops new sends across restarts. The late receipt still reaches both consumers under the original ID. |
| Include a transfer without advancing the finalized balance checkpoint. Offer two further requests, one fundable and one affordable only if the first hold is released. | The funded request can proceed. The other cannot draw on the held amount. Advancing the checkpoint reconciles the actual debit and releases the hold exactly once. |
| Race two affordable requests against one limited balance, then inject a cap breach and an RPC outage | Outstanding budget is bounded. An exhausted policy or outage is observable. A different healthy lane continues. |

Use a scripted RPC, an injected clock and disposable PostgreSQL for the concurrency checks. Track oldest unresolved nonce and age per lane, attempts per request, reason for a hold, reorgs and time from acceptance to inclusion/finality. Correlate individual investigations by request ID, nonce and hash. Measure admission rate, actual broadcast rate, inclusion rate, queue growth and RPC throttling separately before claiming the aggregate target. These are proposed tests and measurements.

## Decisions that change scope

| Decision | First-iteration status |
|---|---|
| **Spend authorization.** Who sets the execution-fee ceiling? | **Agreed.** Use the configured ceiling per chain and sender, optionally tightened by the solver. The five-field POST works with the configured default. Persist the effective ceiling with the accepted request. Any new attempt must fit both that authorization and the currently applicable service limit. [Fee boundary example](#fee-boundary-example) |
| **Retry, expiry and cancellation.** When does the sender stop, and how can it clear a stalled nonce? | **Agreed.** Use a finite configured send window and attempt budget. The solver can shorten the window with an optional send deadline. Stop active sends at the first limit reached. Retry identical bytes or make a fee-only replacement within authorization. Expose a blocked nonce and keep watching every possibly published hash. V1 offers no cancellation. [Client result without inclusion](design-considerations.md#what-does-the-client-get-if-the-transaction-never-lands) |
| **Repricing.** When is a fee bump warranted? | After a configured number of advancing heads without inclusion, reconcile all known hashes and require a fresh quote that justifies a bump within budget. A stalled or unreachable RPC triggers backoff. Both type-2 fixtures pad estimated gas by 20% and require a minimum 10% increase in both fee fields, rounded up with at least one wei/gas increase. [Quote calculation and cap boundary](design-considerations.md#fee-calculation-for-the-two-scripted-networks) |
| **Admission and replay.** What does `202` promise? | Commit the validated five-field intent and idempotency key. Run chain-dependent checks asynchronously. An unavailable RPC stays retryable within policy. Report a permanent preflight refusal under the accepted ID. Bind any caller-supplied ceiling and send deadline to the key. Replays recover the original policy snapshot after a config change. |
| **Dependent calls.** Who releases a fill after approval or funding? | The solver verifies the prerequisite effect and required milestone, then submits the dependent call. Independent submissions can overlap. |
| **Finality evidence.** Which networks qualify? | Both v1 profiles require a verifiable finalized head whose ancestry includes the receipt block. During a stall, publish the strongest verified milestone and keep tracking. Base sequencer inclusion is provisional evidence. [Network evidence](design-considerations.md#finality-policy-per-network) |
| **Nonce reconciliation.** Which EOAs can the sender manage? | Start with dedicated EOAs in a reconciled state. An unexplained nonce holds new allocation for that chain/sender. Continue observing all candidate hashes. Resume allocation once every relevant slot is accounted for. Other lanes continue independently. |
| **Expiry with a committed nonce.** How can the lane keep moving? | Atomically expire a provably unsent owner, release its native hold and reclaim the nonce. Assign the lowest available nonce to the next eligible request. Any possible dispatch keeps the original owner and hold. [Expiry and dispatch race](design-considerations.md#expiry-after-nonce-allocation) |
| **Native exposure.** When can funds be reused? | Compare native reservations with a finalized balance checkpoint. Hold each slot until the checkpoint reflects the winning debit or non-execution is proven. Reconcile the balance and release the hold together. Independently funded work continues. [Reservation ownership](design-considerations.md#who-reserves-native-currency-and-erc-20-inventory) |
| **OpenObserve alerts.** Which conditions should page or warn? | Alert immediately on evidenced nonce-ownership or finalized-history contradictions. Warn on stale heads, stalled finality or aging backlog when work is outstanding. Configure per-chain warning windows from the first representative run. [Operator checks](observability.md#dashboard-and-alerts) |

**Evidence delivery.** Each downstream consumer follows the shared SSE stream with its own checkpoint. Allocate positions by updating one PostgreSQL counter row in the same transaction as the evidence and event. A revisioned GET serves individual lookups. [Cursor ordering, rollback and replay](receipt-latency.md#replay-cursor-under-concurrent-commits)

**Configuration scope.** The two scripted networks use the fixture settings below. Each actual chain/sender needs its own authorized fee ceiling and network policy. Numeric OpenObserve slow-progress alerts await the first representative run. Keep distinct receipt evidence and idempotency bindings throughout v1. A public lookup/replay horizon becomes necessary before pruning. Fulfillment predicates and settlement release thresholds belong to the consumers.

### Simulated network settings

| Fixture setting | Slow network | Fast network |
|---|---:|---:|
| Scripted interval between heads | 12 s | 2 s |
| Execution-fee ceiling per request | 0.003 ETH | 0.0003 ETH |
| Additional network fee reservation | None in this fixture | Surcharge estimate plus 25%, rounded up to whole wei |
| Advancing heads before considering a bump | 2 | 12 |
| Active-send window from durable admission | 90 s | 90 s |
| Maximum broadcast calls per request, including the first | 4 | 4 |

Both fixtures give a 24 s repricing checkpoint when the first send aligns with a head and subsequent heads arrive on schedule. A missing head, a repeated notification or elapsed time alone cannot trigger a bump. At the checkpoint, reconcile known hashes and obtain a fresh quote. The effective fee ceiling and available native funds still apply. The fast fixture reserves the surcharge separately from the execution-fee ceiling. For example, a surcharge quote of 101 wei reserves 127 wei. Actual surcharge can exceed the reservation.

Queueing and preflight consume the send window. The effective cutoff is the earlier of the stored admission time plus 90 s and the solver’s optional deadline. Check the cutoff before dispatch. An RPC already in flight can complete later. Atomically claim and commit one remaining budget slot before each broadcast, including identical replays and fee replacements. Route every retry of the send RPC through that check. A crash between that commit and the RPC call can leave a slot unused on the wire. Recovery treats the dispatch as potentially sent and cannot restore its slot. Receipt lookups and finality checks consume zero broadcast slots. [Client result without inclusion](design-considerations.md#what-does-the-client-get-if-the-transaction-never-lands)

**Deterministic checks.** Set admission to fixture time zero. Advance the clock to 90 s during preflight and expect zero broadcasts. In a separate request, allow three dispatches, commit the fourth slot, and crash before its RPC reply is recorded. After restart the sender can reconcile any known hash and publish a late receipt, with zero further broadcasts. For the fee boundary, a candidate at the execution-fee ceiling is eligible if all other checks pass. A candidate one wei above it is ineligible on both profiles.

### Fee boundary example

Take the slow fixture’s 0.003 ETH execution-fee ceiling. The solver tightens it to 0.002 ETH for one fill. The first signed attempt could cost at most 0.0015 ETH in execution fees. A same-nonce fee bump to 0.0019 ETH fits if the additional native exposure is available. A bump to 0.0021 ETH exceeds authorization. Keep observing the previously signed attempts. Changing the idempotent POST’s budget is a conflicting request. [Reservation ownership](design-considerations.md#who-reserves-native-currency-and-erc-20-inventory)

For type-2 transactions the execution-fee bound is `gas_limit × max_fee_per_gas` in wei. Reserve transaction value separately. On a network with an uncapped surcharge, require an explicit chain policy to estimate and reserve it with headroom. The actual surcharge can exceed the estimate. A request requiring a hard all-in ceiling is ineligible on that profile. [EIP-1559](https://eips.ethereum.org/EIPS/eip-1559) · [OP Stack L1 data fee](https://docs.optimism.io/op-stack/transactions/fees)

### Throughput feasibility and acceptance

The brief asks for hundreds of transactions per second across all networks and multiple transactions per block on any supported network. Independent requests can enter preflight concurrently. A sender can allocate nonce `n+1` after the first dispatch claim for `n` commits. Its own committed claim allows it to broadcast while `n` awaits inclusion. Receipt tracking, business fulfillment and financial settlement stay outside that path. Assessment, p. 1 · [Two fills in one block](diagrams/nonce-ordering.html)

| Potential bottleneck | What to measure or bound |
|---|---|
| One busy EOA | The proposed one-at-a-time reservation, local signing and commit serialize on `(chain_id, sender)`. As an illustrative budget, 300 new attempts/s on one such lane leaves about 3.33 ms per attempt for this serial section at full utilization. Sustained service needs headroom. Evenly splitting the same load over 10 independent lanes gives each about 33.3 ms. Measure time holding the row lock and time waiting for it separately. Keep RPC calls outside the transaction. [PostgreSQL row locks](https://www.postgresql.org/docs/current/explicit-locking.html#LOCKING-ROWS) |
| RPC budget and receipt tracking | Count gas estimates, broadcasts, retries and receipt queries against each endpoint’s limit. Share head/finality observations across a chain. Serve status reads from stored evidence. Bound pending-attempt lookups and catch up from missed blocks. Client poll traffic should not generate one chain query per read. |
| Durable writes and growing history | Measure PostgreSQL commit latency and pool waits with receipt ingestion active. Advance the request’s current revision only on material changes. Include prior receipt history in the fixture so lookup and recovery costs are visible. |

**Capacity estimate.** At 300 distinct intents/s split evenly over four lanes, the default outstanding limit of 131,072 per lane allows about 29 minutes without final completions, starting from empty. This assumes timely inclusion, sufficient funds and no tighter limits. If inclusion itself stalls, the 4,096 send slots fill in about 55 seconds at the same rate. End-to-end throughput still requires a representative run.

**Proposed acceptance run.** Offer 300 distinct valid intents/s as an illustrative aggregate target across two simulated networks and multiple senders. Use real PostgreSQL and scripted RPCs with stated latency, quotas and sufficient simulated block capacity. Keep receipt ingestion and status reads active. Over a stated steady-state interval, require the RPCs to accept first broadcasts of distinct intents at the offered rate with bounded backlog. Count retries, replacements, rejections and HTTP admissions separately. Record p95/p99 admission-to-first-broadcast latency and verify several consecutive nonces from one EOA can land in the same simulated block on each network.

Repeat with traffic concentrated on one sender to locate the per-lane limit. Delay finality and inject a lost RPC reply to check that independent sends proceed and nonce ownership stays unique. These runs would establish sender capacity for the measured workloads. Live inclusion capacity depends on the network and transaction mix.

For the four-hour assessment, prioritize the HTTP-to-final-receipt path, per-lane nonce safety, durable idempotency and exact-byte retry. Demonstrate the lost-reply and same-sender burst scenarios first. If automatic fee escalation or chain-specific policies exceed the timebox, document their exact boundary and expose the corresponding pending reason. The assessment also asks for design tradeoffs, agent-use disclosure and the session link/export in the eventual submission.
