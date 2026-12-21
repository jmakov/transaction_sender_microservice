# EVM sender edge cases

**The service exclusively controls each configured sender on each chain.** Even with one process and one signer, two simultaneous requests can collide, two nodes can disagree, and a client can act on a receipt the chain later withdraws. The meaningful unit of work is the solver’s instruction. One instruction can have several signed attempts and several observations before its outcome is known.

The seven sections below follow the assessment. Each row gives a concrete interleaving and an observable criterion for judging a future implementation. The examples concern ordinary EOA transfers and contract calls. The decision table records the agreed fee authority, retry policy, nonce recovery and receipt contract. Consumers choose their fulfillment and settlement thresholds. Assessment, p. 3 · [V1 decisions](problem-space.md#decisions-that-change-scope)

## Transaction finality, business fulfillment and financial settlement

These are three independently evidenced facts. A dashboard can show all three for one order. Each fact answers a different reader’s question. [Interactive example · delivered, awaiting solver credit](diagrams/fulfillment-and-settlement.html)

| Fact | Whose question? | Evidence and identity |
|---|---|---|
| Transaction finality | Sender asks “Which attempt landed, was execution successful, and how firmly does its block belong to this chain?” | For the winning attempt, keep the chain, transaction hash, receipt and inclusion block hash. Track execution status and the chain’s finality milestone separately. Even a reverted execution can finalize. [Receipt status](https://eips.ethereum.org/EIPS/eip-658) · [Example chain finality milestones](https://docs.optimism.io/op-stack/transactions/transaction-finality) |
| Business fulfillment | Solver asks “Did the user receive the promised result?” | Match the order ID and terms to authoritative protocol events or state at a named block. For a transfer, verify the expected recipient, asset and amount. A provisional match can disappear in a reorg. Multiple attempts or legs may belong to one order. |
| Financial settlement | Solver accounting asks “Which obligation was discharged, for whom, in which asset, and for how much?” | Match the obligation to a protocol credit or payment and its required finality. A submitted claim or an unverified balance change leaves settlement unresolved. In Relay’s documented settlement protocol the Hub credits the solver after fill verification. Withdrawing the credited balance is a later action. [Relay protocol flows](https://docs.relay.link/references/protocol/how-it-works) |

For example, the destination transaction can be **finalized with status 1**, the recipient’s delivery **verified**, and the solver **awaiting credit**. If the settlement claim later reverts, that claim has its own final receipt. The user’s delivery still stands. Sending the fill again could pay the recipient twice. Conversely, if provisional fill evidence disappears after a credit was booked elsewhere, preserve the observed credit and reconcile the discrepancy.

**Agreed service boundary.** The sender owns transaction submission and tracking. The EVM executes the call. Our service makes the same chain evidence available directly to **both** the fulfillment system and the financial settlement system. Fulfillment evaluates the user’s order terms. Settlement uses execution evidence for fees and reconciliation, and closes the obligation when it can match the required credit or payment. If a single operation both delivers and pays, one receipt may support both conclusions after each system checks its own predicate.

The shared evidence identifies the sender request, chain, sender, nonce and signed attempt hash. For an inclusion it adds the block number and hash, receipt (including execution status, logs and gas used), and the observed finality milestone. If either consumer acts on provisional inclusion, it must be able to learn that its supporting block was orphaned. The request ID correlates attempts across fee replacements. The order and the financial obligation keep their own identifiers.

The sender publishes committed evidence changes, including retractions, on a resumable SSE stream to each consumer. The assessment’s HTTP receipt lookup returns the current revision for a single request. A delivery cursor records stream progress. Fulfillment and settlement decisions remain with their respective owners. [Selected delivery design](receipt-latency.md#selected-design)

### Finality policy per network

**Assessment scope.** The brief asks for a working sender on multiple configurable EVM networks. It names no particular chain and prescribes no definition of finality. For the design, specify the receipt milestone the sender promises and the evidence required to reach it. One shared rule can serve every configured network that meets its assumptions. The examples below illustrate where those assumptions matter. Assessment, pp. 2–3

Bind each observation to the chain ID, attempt hash, receipt block hash and named milestone. Record the head hash used to establish the milestone so both consumers can tell which chain history supported it. Each consumer chooses the milestone its next action requires. [Walk through stalled finality on OP Mainnet](diagrams/op-finality.html)

| Network example | What justifies the sender’s claim? |
|---|---|
| Ethereum mainnet | A trusted node exposes the consensus `finalized` head. The receipt block must equal that head or be its ancestor. A finalized head at a greater height on another branch cannot finalize the receipt. [Ethereum finality](https://ethereum.org/en/developers/docs/consensus-mechanisms/pos/#finality) · [RPC block tags](https://ethereum.org/en/developers/docs/apis/json-rpc/#the-block-parameter) |
| Base Mainnet | Use sequencer inclusion as early execution evidence. Verify the signed attempt’s receipt against a sealed block on the current Base chain. Report L1 batch inclusion and L1 batch finality separately as they become observable. Since Denim, Base produces native blocks every 200 ms and has retired Flashblocks. Block cadence gives no deadline for a particular transaction. [Base finality](https://docs.base.org/specifications/transactions/transaction-finality) · [Denim RPC changes](https://docs.base.org/upgrades/denim/migrate-from-flashblocks) |
| OP Mainnet | Sequencer inclusion is `unsafe`. The L2 block becomes `safe` once an OP node can derive it from data published on Ethereum. It becomes `finalized` when that L1 data is finalized. Check the receipt block against the corresponding L2 head. A withdrawal through the Standard Bridge has its own waiting period. [OP transaction finality](https://docs.optimism.io/op-stack/transactions/transaction-finality) |
| Arbitrum One | A sequencer receipt gives soft confirmation. Finalization on Ethereum of the batch containing the transaction fixes its ordering. Confirmation of a state assertion and the resulting ability to execute an Outbox withdrawal are later milestones. [Arbitrum One transaction flow](https://docs.arbitrum.io/how-arbitrum-works/deep-dives/transaction-submission-flow) |

**Cases that test the architecture**

| Observation | Expected sender behavior |
|---|---|
| L2 keeps producing blocks while L1 finality stalls. | Return the strongest observed milestone and keep tracking. Elapsed time and L2 depth cannot promote the receipt. Both consumers can read the same evidence throughout. |
| An RPC lacks the required tag, lags, or returns conflicting headers. | Expose the verification gap and retain the last supported observation. A missing receipt alone cannot establish orphaning. A conflict with evidence already reported as finalized calls for reconciliation before publishing another final outcome. |
| Two blocks share a height. The receipt names X, but the verified canonical branch contains Y there. | Withdraw X’s provisional inclusion, keep tracking all attempts for the same request and evaluate any new receipt from scratch. Its execution status may also change. |
| A Base fill emitted the expected delivery event in sealed block X. Fulfillment displayed a provisional fill, then X was orphaned. | Both consumers can see that the evidence for X was withdrawn. Fulfillment reopens its provisional verdict. Settlement reconciles any action it already took. Losing X alone cannot authorize a second payment. [Base evidence walkthrough](diagrams/base-sequencer-inclusion.html) |
| A network offers only confirmation depth. | If the product accepts a depth threshold, report the observed depth and its convention, e.g. zero successor blocks at inclusion. Keep that claim explicitly depth-based. A network without evidence for the promised receipt milestone stays outside that promise. |

Base illustrates why the sender’s evidence and each consumer’s acceptance threshold are independent. A broadcast acknowledgement leaves inclusion unresolved. A canonical receipt with status 0 establishes that the included transaction failed. A status-1 receipt with the expected event lets fulfillment report a provisional match while the sender continues tracking. Base, OP Mainnet, Ethereum and Arbitrum One are examples for reasoning about the contract. The assessment leaves network selection open.

A scripted rollup acceptance case advances the latest and safe heads while the finalized head stays behind the receipt, then advances the finalized head on the same branch. Only the last observation permits a final receipt. Repeat with a different block hash at the same height to exercise the reorg path.

### Submission and receipt states

| What the state describes | Proposed model |
|---|---|
| One **request** | `Accepted` means the intent committed. Derive `Tracking`, `Included` and `Final` from its attempts and current canonical receipt. If preflight permanently refuses an accepted intent before any send, return its refusal reason without a receipt. A retry budget exhausted after a possible send leaves the request in tracking. |
| One **signed attempt** | Persist the signed bytes and hash before broadcasting. Each send can record `Acknowledged`, `Rejected(reason)` or `Indeterminate` (e.g. timeout). On restart, a missing reply record also leaves delivery uncertain. One node’s rejection on retry cannot erase an earlier possible acceptance. Fee replacement adds a sibling attempt in the same nonce slot. |
| One **receipt in one block** | Key it by `(chain_id, transaction_hash, block_hash)`. Keep block number, top-level outcome and the full RPC receipt, including logs and gas, for the client. A valid status-bearing receipt yields `Succeeded` or `Failed`. A status of 0 includes out-of-gas and explicit reverts. A missing or malformed status on a network that requires it is an observation error. [EIP-658](https://eips.ethereum.org/EIPS/eip-658) |
| The sender’s **assessment of that block** | An unchecked receipt can be shown as reported by a node. Once checked, bind the assessment to the head used. A canonical block can carry the strongest verified milestone under the chain profile. An orphaned block retains its historical outcome. A null receipt lookup alone leaves the prior evidence intact. [Geth reorg notifications](https://geth.ethereum.org/docs/interacting-with-geth/rpc/pubsub) |

Proposed Rust shape for one assessment. `BlockRef` contains a block hash and number on the observation’s chain. `MinedReceipt` denotes a validated, block-bound EVM receipt with its original payload. A request can have zero receipt observations.

```rust
enum ExecutionOutcome {
    Succeeded,
    Failed,
}

enum Milestone {
    Included,
    Safe,
    Finalized,
}

enum BlockAssessment {
    Unchecked,
    Canonical { milestone: Milestone, head: BlockRef },
    Orphaned { head: BlockRef },
}

struct ReceiptObservation {
    chain_id: ChainId,
    receipt: MinedReceipt,
    assessment: BlockAssessment,
}
```

For `Safe` or `Finalized`, the head is the corresponding verified head under that network’s policy. A poll can go directly from first receipt to finalized. Both v1 profiles require finalized-head evidence for the receipt’s exact branch. Validate chain, attempt, block ancestry and receipt status at runtime. Typestate can constrain the local operation of broadcasting a durably signed attempt.

**Reorg test case.** Hash H succeeds in block X. Canonical ancestry later excludes X. H is included again in block Y and fails there. Preserve both receipts and their assessment history. Only Y can supply the request’s current canonical outcome, even if a stale observation about X arrives last. A fee replacement would introduce another hash for the same request. [Interactive reorg walkthrough](diagrams/fill-after-reorg.html)

## Start with three solver workflows

| What happens | Why the distinction matters |
|---|---|
| **Approval and fill.** A solver submits an approval and a fill using successive nonces. The approval reverts. The fill can still execute. A pre-existing allowance could even let it succeed. | Nonce order establishes which transaction runs first. The solver must specify whether the second leg depends on the first transaction succeeding, a particular allowance existing, or simply an ordering constraint. Those are different tests. [Ethereum accounts](https://ethereum.org/developers/docs/accounts/) · [ERC-20 allowance semantics](https://eips.ethereum.org/EIPS/eip-20) |
| **Fill before expiry, settlement on another chain.** Two fee variants circulate for one nonce. The original fills in block X. Before finality a reorg replaces X with Y. The replacement executes after the contract deadline and reverts. | The client can observe a successful receipt and later receive a final failure receipt for the same request. Only the canonical winner consumes the nonce and gas in final accounting. An irreversible settlement already made on chain B survives chain A’s reorg. [Interactive walkthrough](diagrams/fill-after-reorg.html) · [Receipt status](https://eips.ethereum.org/EIPS/eip-658) · [Geth reorg notifications](https://geth.ethereum.org/docs/interacting-with-geth/rpc/pubsub) |
| **A fee increase competes with the next fill.** Illustrative L1 wallet balance is 1.000 ETH. The maximum authorized outlays, including value, are 0.600 ETH for A and 0.390 ETH for B. Repricing A raises its possible outlay to 0.620 ETH. | Before repricing, both fit at 0.990 ETH. Afterward the exposure is 1.010 ETH. The fee bump adds 0.020 ETH of exposure. Counting both versions of A double-counts its value. Ignoring the increase makes B look affordable. [EIP-1559 affordability rules](https://eips.ethereum.org/EIPS/eip-1559) |

## 1. Concurrency and nonce safety

| Scenario | What a correct outcome must preserve |
|---|---|
| Two different requests read the same pending nonce before either submission reaches a node. | Each intent owns a different nonce on that chain and sender. Both can be in flight before either gets a receipt. Concurrent HTTP arrival alone promises no business order. |
| The same address is configured on two chains. An alias also names the same sender and chain a second time. | The two chains have independent counters. The alias shares the original counter. A stalled lane affects only work that depends on it. |
| Work for nonce `n` fails during estimation, signing or saving. Work for `n+1` is ready. | Establish whether any signed attempt for `n` could have escaped. A gap can strand `n+1`. Reassigning an exposed slot to a different intent can replace the original instruction. |
| A node accepts future nonce `n+1` but another refuses it. An urgent fill then arrives behind an underpriced `n`. | Queued work, missing work and executable work are distinguishable. Increasing the fee on the urgent higher nonce cannot by itself clear the predecessor. |
| A restart finds local history ahead of one RPC’s pending count, or the canonical account count ahead of local history. | Neither number alone establishes the winning transaction. Compare the chain identity, block reference and known attempts. An unexplained advance is a reconciliation incident under exclusive control. A fresh intent cannot safely inherit the disputed slot. |
| An estimate or timeout started earlier returns after a newer fee decision, receipt or reorg. | Late results stay attributable to their attempt and observed block. They cannot overwrite newer evidence just because they arrived last. |

The pending pool is node-local. Geth distinguishes executable and queued transactions. A count is meaningful only with its chain and block reference. At the numeric boundary, chains implementing EIP-2681 reject a transaction nonce of `2^64 − 1` or higher. Exhaustion must not wrap to zero. [Geth transaction pool](https://geth.ethereum.org/docs/interacting-with-geth/rpc/ns-txpool) · [Transaction count RPC](https://ethereum.github.io/execution-apis/api/methods/eth_getTransactionCount/) · [EIP-2681](https://eips.ethereum.org/EIPS/eip-2681)

### Expiry after nonce allocation

[Walk through expiry racing a dispatch claim](diagrams/reclaim-nonce.html)

**V1 default.** Return a provably unsent nonce to the lane. Hold the chain/sender row lock for expiry, assignment and dispatch authorization. Inspect committed send claims across **all** attempts of the expiring owner. This proof relies on exclusive control of the signer and signed bytes, complete durable history, and every send path committing a claim before bytes leave the service.

| What the locked records prove | Client result and lane behavior |
|---|---|
| Zero claims, complete history, exclusive custody and reconciled chain state consistent with `n` being unused. | In one commit, close A as `expired_before_broadcast`, revoke dispatch eligibility for every A attempt, release A’s native hold and mark `n` available. A keeps its ID, history and terminal `receipt: null`. The next eligible instruction can acquire `n` with its own reservation. |
| Any committed send claim, incomplete history, or contradictory chain evidence. | Preserve ownership and native hold, stop active sends at expiry and reconcile every possibly published hash. Show `tracking` and the hold reason. A missing receipt or mempool entry cannot establish non-execution. |

Allocate the lowest safely available slot before extending the lane. For new allocations, let B preflight concurrently and assign `n+1` once A’s first dispatch claim commits. The worker can commit that claim with A’s signed attempt when ready to send. This requires no RPC acknowledgement or inclusion. If A instead expires with zero claims, B takes `n` directly. If recovery already finds B signed at `n+1`, keep B there and fill the reclaimed `n` with the next eligible unassigned request. Until such work arrives, B can wait for its predecessor. Independent lanes continue.

**Acceptance cases.** Race expiry against A’s first send claim. Every claim checks the current **owner request ID**, attempt, deadline and remaining budget under the lock. If expiry wins, restart, let B take `n`, then wake A’s stale worker. It cannot dispatch. If the claim wins and the worker crashes, `n` still belongs to A. Also test identical signed bytes for two otherwise distinct requests after safe reuse: attribute a later receipt to the owner with a dispatch claim. A’s never-dispatched historical hash cannot reopen A.

## 2. Retry and failure strategies

| Same symptom, different histories | Evidence the solver needs |
|---|---|
| **HTTP timeout.** The server may have received nothing, accepted the intent, or already obtained a receipt. | Retrying the same instruction can recover its identity and current outcome at each boundary. A client disconnect cannot cancel published work. |
| **Broadcast timeout.** The RPC may have received nothing or accepted the signed bytes. Another node returns a null receipt. | Submission remains uncertain. Replaying identical bytes retains the hash. Creating a replacement creates another candidate hash. Neither operation authorizes a fresh nonce for the instruction. [Lost-reply walkthrough](diagrams/lost-rpc-reply.html) |
| **RPC rejection.** A rate limit, a temporary transport error, an unsupported transaction type, a preflight revert, `already known` and `nonce too low` reach the same error-handling path. | The caller can distinguish retryable observation failure, policy/configuration refusal, recognition of known bytes and a nonce requiring reconciliation. Raw error text alone cannot establish execution failure. |
| **Replacement race.** The fee bump is rejected as underpriced at one node. The original or replacement can still have reached another. | A rejection belongs to one attempt and observation. Keep both hashes eligible as evidence. Neither the highest fee nor the latest timestamp identifies the winner. |
| **Retry budget or deadline.** The client stops waiting while previously sent bytes remain valid. | Stop active sends at the first configured limit or earlier solver deadline. Preserve the effective deadline and remaining budget across client replays and process restarts. V1 supports exact-byte retries and fee-only replacements. A potentially live intent can remain unresolved indefinitely. |
| **Receipt changes.** A lagging endpoint returns null after another reports inclusion. Alternatively the original block is provably orphaned and the transaction is re-included elsewhere, possibly with different status or gas used. | One null lookup leaves the earlier observation disputed. Canonical ancestry can establish a reorg. Bind each provisional receipt to its block hash. Identify finality under the selected chain policy. |
| **Backlog during a provider outage.** New heads stop arriving, status reads increase, and many old attempts become eligible for retry together. | Silence from a chain and silence from its observer are distinguishable. Servicing new requests, retrying old work and retrieving existing results remain distinct demands. Recovery must account for fills that already landed during the outage. |

Standard receipt lookup permits a missing result. Subscription gaps and multiple headers at one height are expected observations. Rollups may expose separate sequencer, safe and finalized milestones. [Receipt RPC](https://ethereum.github.io/execution-apis/api/methods/eth_getTransactionReceipt/) · [Geth subscriptions](https://geth.ethereum.org/docs/interacting-with-geth/rpc/pubsub) · [OP Stack finality](https://docs.optimism.io/op-stack/transactions/transaction-finality)

### What does the client get if the transaction never lands?

For a known request, the proposed `GET /transactions/{id}` returns `200 OK` with its current revision. Until an inclusion is observed, `receipt` is `null`. Status 0 requires an actual failed execution in a block. [Ethereum receipt RPC](https://ethereum.org/developers/docs/apis/json-rpc/#eth_gettransactionreceipt) · [Receipt status](https://eips.ethereum.org/EIPS/eip-658)

| What the sender knows | Result the client sees |
|---|---|
| An accepted request was permanently refused in preflight before any attempt could escape. | Terminal local refusal with its reason and `receipt: null`. |
| The send deadline passed before any dispatch claim and the sender has complete local evidence. | Terminal `expired_before_broadcast`, with `receipt: null`. [Allocated nonce and later requests](#expiry-after-nonce-allocation) |
| An attempt may have reached a node. The deadline or retry budget expires with no receipt. | `stage: "tracking"`, `active_sends: false`, the stop reason, known attempt hashes and `receipt: null`. Keep watching those hashes. Repeated null lookups and mempool eviction establish no terminal outcome. |
| A known fee replacement lands later. | The same request ID returns the winning receipt. Publish its provisional revision on SSE and track finality. If a distinct action ever provably consumes that nonce in finalized history, link its evidence and close the original as unexecuted. That action's receipt belongs to it. |

Acceptance case: lose the broadcast reply, exhaust active retries under an injected clock, then include the original hash. The same idempotency key and request ID span both revisions. While unresolved, the client can stop waiting without releasing funds or issuing a duplicate instruction under a fresh key. [Lost-reply walkthrough](diagrams/lost-rpc-reply.html)

## 3. Gas pricing strategy and gas limit

| Scenario | Question that changes the outcome |
|---|---|
| An EIP-1559 base fee rises above the authorized fee cap. A tip increase would also exceed the total budget. A legacy network expects a single gas price. | Which fee model does this chain support, what can the signer authorize, and when must an otherwise valid intent wait? Replacement admission is also a node policy. A fixed bump percentage across providers is an assumption. |
| An estimate fails before an approval or funding transaction lands. Conversely, an estimate succeeds before the allowance, contract state or deadline changes. | Which state and sender produced the estimate? Execution can differ. The solver needs to distinguish dependence on earlier work, a refused preflight and an included execution failure. |
| A native transfer to a contract runs recipient code. A gas estimate plus headroom exceeds a transaction or block limit. | Empty calldata still permits execution of recipient code. Are intrinsic cost, estimated usage, gas limit and chain limits being treated as different quantities? Silently clipping the requested headroom changes the execution risk. |
| A price sample is stale, unavailable, zero on a supported fee-free network, or expressed in gwei while the request uses wei. | Which samples and units are valid for this chain? Fee products, margin rounding and aggregate outlay must remain exact at 0, at the cap and just beyond it. |
| A later intent relies on expected change from an earlier one. A top-up is still provisional. A replacement increases the maximum possible debit. | What funds are actually spendable at the chosen block? Distinct nonce slots can all incur costs. Variants of one slot are mutually exclusive in finalized history. A failed execution can still consume fees. |
| A contract call on an L2 has low execution gas but incurs an L1 data charge or operator fee. | Does the advertised cap cover execution only or the total native debit? A sender cannot promise a hard all-in ceiling from an execution gas cap alone on such a network. |

Gas estimates apply to the supplied transaction and execution state. EIP-1559 separates fee cap, tip, gas limit and actual charge. OP Stack documents additional fee components. [Gas estimation RPC](https://ethereum.github.io/execution-apis/api/methods/eth_estimateGas/) · [EIP-1559](https://eips.ethereum.org/EIPS/eip-1559) · [Geth replacement settings](https://geth.ethereum.org/docs/fundamentals/command-line-options) · [OP Stack fees](https://docs.optimism.io/op-stack/transactions/fees)

### Fee calculation for the two scripted networks

Both fixtures use ordinary EIP-1559 transactions. The constants below are fixture policy choices. A real network profile must specify its own replacement admission rule. Geth exposes its pool’s required percentage as a setting. [EIP-1559](https://eips.ethereum.org/EIPS/eip-1559) · [Geth transaction pool options](https://geth.ethereum.org/docs/fundamentals/command-line-options)

| Decision | Fixture default |
|---|---|
| Gas limit | Estimate the exact call with `eth_estimateGas` and use `ceil(estimate × 120 / 100)` gas. If the padded result exceeds a transaction, block or service limit, surface the reason before signing. Keep the gas limit fixed across fee-only replacements. |
| Initial price in wei/gas | Read the current head’s base fee `b` and the RPC’s suggested priority fee `t` from `eth_maxPriorityFeePerGas`. Set `tip = t` and `fee_cap = 2 × b + t`. Missing or stale input calls for a fresh quote within the send window. |
| Minimum replacement | At the agreed advancing-head checkpoint, reconcile known hashes. Proceed only if still unincluded and either fresh `t` or `2 × b + t` exceeds the corresponding field of the latest signed attempt. For either old field `x`, use `bump_min(x) = max(x + 1, ceil(110 × x / 100))`. Set `new_tip = max(t, bump_min(old_tip))` and `new_fee_cap = max(2 × b + new_tip, bump_min(old_fee_cap))`. Change only the fee fields of the same nonce and intent. |
| Authority | Use checked integer arithmetic throughout. Compare `gas_limit × fee_cap` with the effective execution-fee ceiling. Separately check the full native reservation, including transaction value and the chain’s surcharge policy. If the candidate exceeds a limit, expose the hold reason and keep observing existing hashes. An underpriced rejection from one node leaves earlier attempts eligible. |

**Boundary example.** An estimate of 21,001 gas rounds up to 25,202. With `b = 40` and `t = 21` wei/gas, the first tip and fee cap are 21 and 101. At the checkpoint, a fresh tip of 22 with the same base fee yields a replacement tip of 24 and fee cap of 112. Its maximum execution fee is 2,822,624 wei. That exact ceiling permits the candidate when all other checks pass. One wei less prevents signing it. [Gas estimation RPC](https://ethereum.github.io/execution-apis/api/methods/eth_estimateGas/) · [Priority fee RPC](https://ethereum.github.io/execution-apis/api/methods/eth_maxPriorityFeePerGas/)

### Who reserves native currency and ERC-20 inventory?

**Proposed v1 ownership.** The sender reserves the EOA’s native currency for transaction value and fees. The solver owns ERC-20 inventory reservations per chain, token contract and asset owner. The assessment accepts arbitrary `to`, `value` and `data`. An approval grants spending authority, and `transferFrom` can debit an owner other than the signer. Generic admission or simulation cannot guarantee token availability at execution. Assessment, p. 3 · [ERC-20 transfers and allowances](https://eips.ethereum.org/EIPS/eip-20)

Reserve native exposure atomically with nonce allocation. For a type-2 transaction, budget `value + gas_limit × max_fee_per_gas`, plus applicable chain fees. Sum across outstanding nonce slots. Within one slot reserve the largest budgeted debit across live attempts, increasing the hold before a fee bump leaves the sender. An explicitly enabled chain policy may estimate an uncapped surcharge with headroom. Actual surcharges can exceed that reservation. Recheck spendable funds before signing further attempts. A hard all-in fee requirement excludes that profile. [EIP-1559 affordability](https://eips.ethereum.org/EIPS/eip-1559) · [OP Stack fee components](https://docs.optimism.io/op-stack/transactions/fees)

Use the native balance at a finalized block hash. Release a slot’s hold atomically with a checkpoint that reflects its actual debit, or when non-execution is proven. A timeout, provisional receipt or orphaning leaves the hold in place. Independent work may use the remaining spendable balance.

Example: the same owner has 100 token units, and two independent fills each need 80. The solver must atomically reserve the first 80 before submission, leaving 20 available. The sender can have enough native gas for both calls. The solver ties its reservation to the original instruction across HTTP retries and fee replacements and reconciles it from verified token effects. An unresolved broadcast keeps the possible token debit outstanding.

## 4. Idempotency

| Replay or new work? | Criterion |
|---|---|
| Two copies with the same key arrive concurrently. A third copy arrives after completion. | One accepted instruction, the same request ID, and at most one owned nonce across all three. The late caller can recover the final receipt. |
| Two different destinations, values, calldata payloads, senders or chains race under one key. | At most one intent acquires that key. The other caller sees a conflict. The winner’s instruction and history remain intact. |
| The same semantic request arrives with a different JSON field order, an accepted equivalent address spelling or a network alias. Between retries, an alias is reassigned. | Define equality on validated business fields. Preserve the originally accepted chain/address binding. A replay must never silently redirect signed work. |
| Two legitimate fills have identical fields but different keys. Conversely, a caller loses the key and generates another for a retry. | Only the caller knows whether the second instruction is intentional. Body equality cannot settle it. Identify whether the solver also has a business-level fill ID or contract-level duplicate protection. |
| A duplicate arrives during saturation, after a preflight rejection or after key expiry. | The caller needs a defined replay result at each boundary. A previously accepted request remains identifiable through its advertised replay horizon. Removing a binding while any attempt can still land can turn an old retry into a second payment. |

## 5. Persistence or loss of state

Even a single process can exit between two side effects. These cut points determine what a client acknowledgement could honestly mean.

| Interruption point | Question recovery must answer |
|---|---|
| Admission started. The commit reply was lost, or the HTTP reply never reached the solver. | Was the intent accepted under this key? An ambiguous commit result and a definite rollback allow different next actions. |
| A nonce was selected, but no complete signed attempt can be recovered. Later slots are already outstanding. | Can the service establish that no bytes escaped? Which intent owns the slot? If the evidence is missing, neither silent reassignment nor skipping the gap restores that fact. |
| Signed bytes exist. The process exited just before send or just after node acceptance. | Those histories can look identical locally. Can the exact bytes, chain, sender, nonce and request still be recovered without creating a different attempt? |
| A replacement exists. The original wins while the sender is offline. A restart sees only the latest hash or finds a stale sender cursor. | Can the service attribute an older winner to the right instruction? The chain can reveal execution but cannot reconstruct the client’s idempotency key or its fee authorization. |
| A provisional receipt was saved, then a reorg occurred offline. Alternatively the node serving historical receipts no longer returns the final receipt that a client was promised. | Can the client distinguish historical observation from current canonical evidence? How long are completed results and the evidence behind them retrievable? |
| Config changes during a restart. A sender alias now resolves to another key, or a supported network is disabled with work outstanding. | Historical work remains bound to its original chain and address. Which existing attempts can still be observed or rebroadcast, and which actions would require the original signer to be available? |

## 6. Observability — logging, metrics and errors

**Selected design.** Export structured logs, metrics and traces from Rust to the existing OpenObserve instance over OTLP/HTTP. A telemetry outage can leave a gap in a dashboard while PostgreSQL, the receipt API and both consumers’ evidence streams continue to operate. [Signals, alerts and acceptance scenarios](observability.md) · [Walk through a lost RPC reply during an OpenObserve outage](diagrams/observability.html)

| Operator or solver asks | Minimum evidence for an honest answer |
|---|---|
| “Did my fill execute?” | Request ID, chain, sender, nonce, all attempt hashes, winning receipt, block hash and current finality. Receipt status records top-level execution. A successful call can still return `false` on an ERC-20 operation. Contract-specific evidence belongs with any claim that the fill occurred. |
| “Why is this sender stuck?” | Oldest unresolved nonce, downstream work waiting, last successful observation with its block reference, retry/fee/balance reason and its age. Distinguish a missing predecessor, unaffordable fee bump and stale observer. A generic timeout answers none of these. |
| “How many transactions executed successfully, and what did we spend?” | Count distinct sender requests, signed variants and broadcast calls separately. Attribute actual fees to canonical inclusion at a stated milestone, including reverted transactions. Two sends and two provisional receipts may contribute one final outcome. The solver establishes which executions fulfilled a business order. |
| “Is the system meeting hundreds of transactions per second?” | Measure accepted intents, first broadcasts and canonical inclusions separately, alongside backlog and RPC limits per chain. A burst of successful HTTP replies can coincide with zero chain progress. Separate client arrival, local observation time and block timestamp. |
| “Are we missing blocks, or is chain state changing?” | Capture endpoint identity without credentials, block height **and hash**, observation order and freshness. Reconnects can miss events. Batched RPC responses can arrive out of request order. Keep request IDs/hashes in traces rather than unbounded metric labels. |

An included status-0 receipt establishes execution failure. A specific cause such as expiry or out-of-gas needs additional evidence. [Receipt status](https://eips.ethereum.org/EIPS/eip-658) · [ERC-20 return semantics](https://eips.ethereum.org/EIPS/eip-20) · [JSON-RPC batch semantics](https://www.jsonrpc.org/specification#batch)

## 7. Security considerations

**Who can authorize a spend?** V1 assumes one trusted solver can reach the submission interface. The solver authorizes the exact chain, sender, recipient, value and calldata. Fulfillment and settlement consume evidence through GET and SSE. The assessment requires no application authentication, so restricting access to the write path is a trust assumption. A request ID or idempotency key grants no signing authority. The execution-fee ceiling bounds gas spending only. A zero-value contract call can still grant a large token allowance. Assessment, p. 3 · [ERC-20 approvals](https://eips.ethereum.org/EIPS/eip-20)

**Who can publish signed bytes?** The sender process loads signing keys from the environment. PostgreSQL retains the signed envelope needed for exact-byte retries. Restrict access to envelopes and database copies to the sender’s trust boundary. GET and SSE expose receipt evidence, and OpenObserve receives allowlisted telemetry. If an envelope may have escaped or a database restore may have lost a dispatch claim, the sender cannot prove that nonce was unused. Preserve its owner and native hold pending reconciliation. [Nonce-reuse proof](#expiry-after-nonce-allocation) · [Telemetry redaction checks](observability.md#acceptance-scenarios-for-implementation) · [OWASP logging guidance](https://cheatsheetseries.owasp.org/cheatsheets/Logging_Cheat_Sheet.html)

| Boundary case | What must remain protected |
|---|---|
| A trusted client selects a valid chain and a valid sender that are an invalid pair. An environment variable contains the wrong key or RPC URL. | The intended network and account are part of the authorization. Match the derived signer address and expected network identity before signing. An accepted historical intent keeps its binding even if later configuration changes. |
| Input contains malformed addresses or hex, a negative, fractional or overflowing wei value, excessive calldata, or an omitted recipient. | Reject invalid or unsupported intents before admission, including a missing `to` on the assessment’s transfer and call API. Preserve valid zero-value calls and empty transfer data. |
| A timeout or startup failure is logged with the environment, credential-bearing RPC URL or signed envelope. | Keys and RPC credentials remain secret. Anyone who obtains an unpublished signed envelope can submit those bytes. Pending calldata can expose solver intent. Diagnostic records need identifiers and sanitized causes. |
| A provider returns a hash different from the locally signed attempt, inconsistent chain data or a receipt attributed to another hash. | Keep the request unresolved until the evidence matches the intended chain, attempt and block. Publishing a success for the wrong request is worse than reporting uncertainty. |
| A legitimate caller accidentally floods one lane with large bodies, expensive estimates or frequent polling. | Bound what one caller or stalled chain can consume. Status retrieval and already accepted work still need capacity. A business deadline does not authorize unlimited retries, fees or unrelated cancellation transfers. |

**Fixture acceptance cases.** A wrong chain/sender binding produces zero signatures and zero broadcasts. A receipt with a mismatched hash produces zero success events. Restoring a fixture snapshot known to predate a dispatch claim must prevent automatic nonce reuse. Check GET, SSE, errors and exported telemetry for synthetic signing-key, RPC-credential and raw-envelope sentinels. Both positive and negative receipt evidence must remain readable after redaction. [Chain-bound signing](https://eips.ethereum.org/EIPS/eip-155) · [OWASP authorization guidance](https://cheatsheetseries.owasp.org/cheatsheets/Authorization_Cheat_Sheet.html)

## Decision ownership

- **Sender.** Enforce the effective execution-fee ceiling and send limits. Preserve observations through expiry. A provably unsent owner releases its nonce and funds. An ambiguous dispatch retains both. [Agreed v1 policies](problem-space.md#decisions-that-change-scope)
- **Solver and settlement.** The solver verifies prerequisites and business effects, manages token inventory and chooses its optimistic risk. Settlement decides when evidence discharges the obligation. Independent fills can overlap.
- **Retention.** Keep distinct receipt evidence and idempotency bindings throughout v1. Define the public replay and lookup windows before introducing expiry. An accepted instruction can remain unresolved indefinitely. [Architecture invariants](problem-space.md#architecture-invariants)

For the first acceptance exercise, follow the same logical fill through a lost client reply, a lost node reply, a fee bump and a reorg. At each step ask which instruction was accepted, which attempts may still execute, which fees count, and whether the solver may release settlement. These are hypothetical cases for deterministic tests.
