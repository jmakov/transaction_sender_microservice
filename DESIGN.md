# EVM Transaction Sender at 10× load

**Who gets the last unit in a pool?** A fill and a withdrawal can both pass a balance check. Only one can reserve that unit. Every withdrawal must honor these reservations.

## Scale-out and failover

**Why one active host?** Model 3,000 requests/s across all networks and hundreds of accounts, up from an illustrative 300/s. Solver, Rebalancing and Treasury remain separate services. They call EVM Transaction Sender over bounded shared-memory queues. This saves network hops but a host failure interrupts all four services. Keep a full-size warm host in each of two other zones.

**Will they fit?** On each 96-core EPYC with SMT, budget 24 physical cores for EVM Transaction Sender and one each for Treasury and Rebalancing. At 2,900 fills/s and 2 ms of search CPU per fill before submission, Solver needs 12 cores at 50% occupancy. Isolate or move search if it delays dispatch.

**What can run in parallel?** Workers check and sign independent requests concurrently. An elected Writer inside EVM Transaction Sender orders all spending decisions. Splitting by account still requires coordination for shared pools. Funding, dispatch and settlement at 3,000 steps/s need at least 9,000 log entries/s. That leaves at most 111 µs of exclusive Writer time per entry. Overlap replication for independent steps. Split state only if the Writer limits throughput.

**Where is the source of truth?** One Raft log has a replica per host. Commit on two hosts before acknowledging a step so a lost zone cannot erase it. Keep hot balances and pending work in RAM. On restart, replay committed entries after a verified snapshot. The reporting database can lag and never authorizes spending.

**What if reporting falls behind?** Snapshot every minute or 540,000 entries, whichever comes first. At 1 KiB per entry, an hour of lag adds ~33 GB per replica. Budget twice that plus recovery space. Pause admission before using the reserve for stops.

**When can we use the next nonce?** A nonce is an account’s transaction number on one network. Reserve 43 only after recording a node’s acknowledgement of 42’s hash or verifying its inclusion. Keep 42’s funds reserved until settlement or proof it can never execute. Pause that account on unexplained gaps.

**Who takes over?** After host, zone or link loss, two replicas can elect a Writer and catch up. Without a majority, pause admission and new permits. Only the Gateway may broadcast. An isolated Gateway could still hold a valid permit. Block its routes and existing connections independently before activating its successor.

## Contract with the three systems

Each caller durably saves its account, terms and an idempotency key before submitting a step. The Writer binds the authenticated caller and key to one operation ID across all accounts. Under the new contract, a `202` confirms the amount, maximum fees and required nonce are reserved. EVM Transaction Sender now owns recovery, even if the caller disconnects before receiving the ID.

**Lost the reply?** Replay the same key and terms to recover the ID, even at capacity. Changing the account or terms returns `409`. If status is unavailable, retry the same key later. Matching by payload alone could merge distinct payments.

| Caller | What stays with the caller | What EVM Transaction Sender does |
| --- | --- | --- |
| Solver | Choose a fill and account. Check fulfillment. | Reserve one fill. Keep its account, nonce and funds through retries. |
| Rebalancing | Choose the route and link each step to a transfer ID. Wait for credit before spending it. | Track each step, including bridge and exchange references. Keep funds in transit unavailable until credit or refund is verified. |
| Treasury | Obtain independent approval of exact terms and fees for up to 15 minutes. The approver can revoke. The requester or operator can stop at any time. | Check approval at admission, signing and release. A committed stop bars new permits. Confirm only when all Gateways block outstanding permits or are isolated. Earlier releases remain live. |

**Was the recipient paid?** Poll `GET /transactions/{id}` for status revisions, hashes and receipts. Wait for network finality, check success or revert, then verify the intended effect. Reverts can cost fees. Block dependent steps when providers disagree and check independent evidence.

---

## Solver latency

**Target p99 below 1 ms at 10×.** Start at submission, before the shared-memory queue. Stop when the last signed byte leaves the Gateway. The broadcast reply and block inclusion come later. Subtract only this fill’s measured zone transit. Count all other RPCs and the full wait behind earlier fills.

| Stage | Estimate | Work on the critical path |
| --- | ---: | --- |
| Ingress | 60 µs | Authenticate, normalize terms, authorize the account and route the request. |
| Preflight | 180 µs | Check key and state freshness. Run required live simulation locally. Reject unbounded exposure. |
| Funding | 100 µs | Recheck funds. Commit ID, terms, reservations, nonce and pending work together. |
| Signing | 160 µs | Only the Protected signer holds keys. Verify the signature against funded terms. |
| Dispatch | 100 µs | Commit the exact signed bytes, hash and one-use broadcast permit. |
| Gateway | 70 µs | Recheck owner, permit, approval, limits, stop and expiry immediately before sending. |

**Why two commits?** Reserve funds before signing. Persist signed bytes for recovery after key rotation. At ~1 ms per zone round trip, two rounds turn **670 µs** into ~2.67 ms elapsed before queues. Estimating 190 µs per commit for synchronous PostgreSQL gives **850 µs** excluding transit. Dedicated Rust workers and preallocated buffers trade idle cores for less scheduling and allocation jitter than a shared worker pool.

**Can a cold lookup fit?** Check an exact disk index plus all newer keys in RAM. A Solver step number above the verified index maximum can skip disk. Look up opaque or reordered keys exactly. Overlap a 240 µs read with 180 µs of read-only checks to add just 60 µs. Allow 100 µs queueing and 25 µs timing uncertainty. That gives **855 µs** with overlap or **1,035 µs** if sequential.

**Why prefer idle accounts for new fills?** Even reserving two nonces in advance could miss the deadline. The second fill needs 670 µs plus the 125 µs allowance. Add 70 µs for the first release, 100 µs for its provider reply and 100 µs to commit that evidence. That totals **1,065 µs**, or **1,335 µs** at 190 µs for each of three commits. Keep this experiment disabled.

**Test at 10×.** Use fixed arrivals, monotonic clocks, live checks, bursts and failures. Vary cold reads from 5% to 100% and fills waiting on a busy account from 0.5% to 2%. Report elapsed and adjusted p99 overall and by path, refusals and unsent work. Move slow checks closer or limit new work before funding. Keep every accepted step and safety check.

**High volatility or low liquidity?** If volatility or depth breaches a route’s limits, alert Solver to refresh quotes and reduce or pause new fills. EVM Transaction Sender still enforces the approved minimum output, maximum debit and deadline.

## Failure scenarios

| Failure | How EVM Transaction Sender responds | What the caller sees |
| --- | --- | --- |
| Broadcast times out | Check all hashes and the nonce across providers. Silence proves nothing. Keep funds reserved. | Delivery unknown under the same ID. |
| Crash after signing | Recover committed bytes and permit status. Sign again only if release was impossible. | Pending if unsent, otherwise delivery unknown. |
| Pool drains | Reject spending of reserved funds. Freeze the pool if its balance falls below commitments. | Existing holds stand. New requests see the shortfall. |
| Gas prices jump | Recheck within two blocks. Raise fees automatically only under a funded, preapproved cap if repeat calls are permitted and only one version can settle. Otherwise wait. | Show the blocked nonce and every hash. Any version could settle. |
| Old Gateway survives a partition | An election cannot close old connections. Block the old routes before resuming. | Dispatch paused until the old path is blocked. |
| Reorg removes inclusion | Retract inclusion. Keep the receipt and retain funds. | A newer revision retracts the result. Block downstream credit. |

---

**Can we always recover without sending twice?** A crash before sending looks like a lost reply after node receipt. Blocking cannot resolve this. The literal rule allows one permit per step across providers. A crash can strand accepted work forever.

**Preferred policy (2b) · Retry while authorized.** Repeated RPCs require explicit permission and proof of at most one finalized execution. Keep the chain, account and nonce. External receivers must deduplicate by step. Reconcile first. Retry identical bytes with fresh permits, exponential backoff and jitter. End ordinary retries on confirmed handoff, stop or expiry. Keep tracking unresolved sends. Count all permits across restarts. At the configured threshold, alert and continue eligible retries. Four crashes could exhaust a hard cap of four before any call.

[Chainlink](https://github.com/smartcontractkit/chainlink-evm/blob/f341394a2a0de4997682f556f30de9c8b20ab34e/pkg/txmgr/broadcaster_test.go#L1006-L1052) recovers saved attempts. [Optimism](https://github.com/ethereum-optimism/optimism/blob/72fcf9479ea7ee1105b823d23da8bf58ba58136d/op-service/txmgr/txmgr_test.go#L442-L469) tests multiple sends before one timeout. Disable hidden retries like those in [OpenZeppelin’s provider](https://github.com/OpenZeppelin/openzeppelin-relayer/blob/e9b13408733f56f32440559d00febd3f9abd24ac/src/services/provider/evm/mod.rs#L496-L510). [Geth](https://github.com/ethereum/go-ethereum/blob/v1.16.5/core/txpool/locals/tx_tracker.go#L180-L203) can reinsert transactions it received. [Fireblocks](https://developers.fireblocks.com/api-reference/transactions/create-a-new-transaction) deduplicates by business ID. [Ethereum’s raw RPC](https://ethereum.github.io/execution-apis/api/methods/eth_sendRawTransaction/) has no such field.

## Reliability and operating controls

**Measure 99.9% monthly for each promise.** What fraction of distinct valid requests get a timely durable reply? What fraction of accepted steps due reach a provider on time? From first submission, allow Solver 5 ms for acknowledgement and 50 ms for provider confirmation. Allow the others 1 s and 5 s. Earlier deadlines apply. Count outages, overload and missing replies without time deductions.

**Protect funds.** Target zero lost steps, uncovered debits and duplicate payments. Finance links approvals, transfer and step IDs to each permit, hash, reply, debit, fee and credit or refund. Preserve retry history and timing. Reconcile by UTC close or assign an owner and freeze disputed funds.

**Can we accept or send?** A heartbeat shows that a worker is alive. Admission needs a majority, current balances and spare capacity. Dispatch needs proof that the old Gateway is isolated, up-to-date approvals and stops, a signer and a healthy RPC route. Show the blocking reason and age per network. Keep tracking during pauses. Without a majority, issue no new permits and leave stops unconfirmed.

**Page immediately on low balances.** Compare spendable assets and gas after reservations with configured minimums. Show network, account or pool, asset and shortfall. Replenish or redirect new work. If reservations lose coverage, freeze affected spending. Reconcile and require independent approval to resume.

Reroute new work on provider failure. Page on safety breaches, quorum loss, failed isolation, stale data, stuck nonces or rising misses. Audit pauses. Target takeover in 5 s and backlog recovery in 60 s.

**During overload**, bound queues by account and caller. Share contested capacity 8:1:1 across Solver, Rebalancing and Treasury. Lend idle slots and protect stops and recovery so bursts cannot starve them.

## Build order from Part 1

1. **Monitor Part 1 first.** Set up dashboards and alerts in [OpenObserve](https://openobserve.ai/docs/) or the [Victoria stack](https://docs.victoriametrics.com/). Trace queue waits, stage latency and missing replies. Continuously sample CPU stacks with [Parca Agent](https://www.parca.dev/docs/parca-agent/) or [Perforator](https://github.com/yandex/perforator). Export asynchronously. Test alerts and compare p99 with collection on and off at 10×. Authenticate callers and verify a retry after a lost reply recovers the same ID. Legacy `202` means “request recorded”.
2. **Colocate the existing services on one host.** Keep APIs and PostgreSQL unchanged. Compare p99 and throughput at identical load. Test host loss. Revert placement if contention outweighs savings.
3. **Make EVM Transaction Sender nonblocking.** Wake workers on commit. Process independent accounts while one waits for storage, signing or RPC. Delay a provider to verify progress. Kill a worker after commit. The recovery scan must find every pending ID. Compare p99 with 250 ms polling.
4. **Separate signing and sending.** Block old routes. Verify no stale worker can send and each release has one durable permit.
5. **Rehearse shared funding.** Replay all spends with signing and RPC disabled. Race a fill and withdrawal for the last unit. Lose a zone after each commit. Require one ID per step, one owner per nonce and matching balances. Keep replicated PostgreSQL if it meets latency and recovery goals with less work.
6. **Transfer control once, even if PostgreSQL stays.** Pause admissions. Retire Solver’s reservation authority and old senders. Import keys, holds, nonces, signed attempts and retry schedules. Apply pending stops before release. Stay paused on any mismatch.
7. **Roll out gradually.** Upgrade one follower at a time and verify replay. Recover old work. Start with limited Solver traffic. Halt on safety, p99 or availability regressions. Revert only to compatible software using current committed history. Add Rebalancing after proving reconciliation, Treasury after racing stops against release, and fee replacement after verifying one settlement across all versions.
