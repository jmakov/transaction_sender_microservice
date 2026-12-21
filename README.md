# Transaction sender

Rust HTTP service for a trusted solver. It accepts a transfer or contract call, signs it with a configured EVM account, and publishes execution evidence under a durable request ID.

## Usage

The [OpenAPI contract](docs/openapi.yaml) documents both HTTP endpoints, idempotent retries, polling and receipt outcomes.

Run one sender instance per database. Supply the PostgreSQL URL with `--database-url` or `DATABASE_URL`. Use `--listen` to select the local HTTP address and `cargo run -- --help` for all startup options. Network profiles, RPC endpoints and signer keys come from the environment.

Run `cargo nextest run` from this directory for the self-contained tests. These cover request validation, fee calculations, transaction signing, receipt log validation and OpenAPI examples.

Run `cargo +nightly test --doc --workspace` separately to check the Rust compiler diagnostics for illegal transitions. The [RPC tests](crates/sender/src/rpc.rs) compile against the same private modules as the workers. A closed request enum selects every RPC method. Pending and block-pinned nonce reads have separate signatures. The broadcast variant consumes a single-use permit that binds the endpoint, signed bytes and deadline.

For the HTTP-to-final-receipt acceptance suite, use Rust stable, cargo-nextest and Podman.

```sh
./scripts/check-postgres.sh
```

The script starts disposable PostgreSQL. The tests start two scripted EVM RPC endpoints on loopback. For service configuration and POST/GET examples, see the [local usage guide](docs/running.md).

Run `cargo deny check` to check dependency advisories, licenses, sources and duplicate-version policy. The repo’s license allowlist is in `deny.toml`.

## Design

Rust callers follow [`ConfiguredLanes → RestoredLanes → Running`](crates/sender/src/config/startup.rs). Use `config::lanes(…)?.restore(pool).await?` and then `start()` to supervise the workers. For manual passes, `into_parts()` returns the router and restored workers together. Each worker uses the database that checked its history. The startup and [router](crates/sender/src/api.rs) doctests cover skipped restoration, pool substitution and repeated startup.

The [worker supervisor](crates/sender/src/worker.rs) runs [submission](crates/sender/src/worker/submission.rs), [receipt observation](crates/sender/src/worker/receipts.rs) and [checkpoint audits](crates/sender/src/worker/checkpoint.rs) on independent schedules. PostgreSQL transactions in [store.rs](crates/sender/src/store.rs) protect ownership and publication across these tasks.

New work follows [`AcceptedIntent → PreflightedIntent → CommittedAttempt`](crates/sender/src/store/signing.rs). The signing module owns the key. It checks the stored request again after preflight under the lane and request locks. [Recovery](crates/sender/src/store.rs) checks for intervening receipts and reuses the saved signature. Both paths consume a `CommittedAttempt` to claim one `DispatchPermit`. Only the [dispatch module](crates/sender/src/store/dispatch.rs) can construct that permit.

Each chain/sender admits up to 4,096 requests awaiting inclusion. Included receipts count only toward the separate outstanding-request limit (131,072 by default). A stalled finality source can consume that larger allowance. Nonce ownership, fee ceilings and native-balance reservations still govern dispatch.

GET reports `blocked_by_nonce` when an earlier nonce on the same lane still awaits inclusion. Its reason, age and remaining calls help explain a delay while independent dispatch continues. A missing receipt alone cannot establish eviction.

The receipt worker pages pending hashes and assesses completed lookups against shared pinned heads. A slow RPC lookup for one hash leaves the other polling slots available. The send worker repeats a receipt lookup once the configured retry interval in blocks has elapsed. A shorter fork proven by conflicting block hashes starts a fresh interval for displaced attempts. A lagging report on the same branch preserves the retry baseline.

Startup requires a configured worker lane for each chain and sender with outstanding work or published finals. Before serving stored receipts, the sender rechecks the transaction hash, sender, recipient, execution status, signed envelope and event log ordering. Restoring a final receipt also requires a finalized assessment tied to a pinned block and a consumed, claimed nonce. A lane freeze advances the GET revision of every request on that lane.

PostgreSQL commits the intent before HTTP acknowledgement and owns each chain/account/nonce assignment. Alloy signs an EIP-1559 envelope. Each broadcast consumes a durable call slot. The first committed dispatch claim opens the next nonce on that lane. If an unsent reservation expires, the next eligible request reuses its nonce. A lost reply can lead to sending the same bytes again. Each finalized nonce checkpoint carries the verified ownership prefix. Signing considers owned slots above that prefix and unresolved native holds below it. Independent submissions can proceed while an earlier receipt awaits finalized ancestry.

The [branch verifier](crates/sender/src/worker/receipts/branch.rs) links the latest head to a checkpoint. Only a `VerifiedBranch` can turn an `ObservedReceipt` into a single-use `Assessment`. It selects the block by height and checks the hash and transaction at the reported index. A missing block leaves the observation provisional. A different block can establish an orphan on the first check. Only an audited finalized head can confirm an inclusion or permanently exclude that particular block.

Receipt gas use and price must fit the signed transaction. Before publishing canonical inclusion, the sender verifies cumulative gas against the block’s gas usage and the effective price against its base fee. It rechecks ownership, the signed envelope and the checkpoint under lock. Retained receipts can reach finality during a receipt RPC outage. A supplied receipt bloom must match the event addresses and topics. On restart, the sender compares the complete saved receipt with retained observations for its inclusion block and restores compatible optional fields.

An ambiguous RPC envelope cannot authorize a dispatch or prove a preflight revert. A malformed non-null receipt freezes its lane for reconciliation. The original response stays private.

An orphaned receipt remains eligible for reassessment until finalized ancestry excludes that block. History retains the exclusion and the original evidence. Tracking continues for other inclusions of the same transaction.

On recovery, a higher surcharge estimate increases outstanding native holds only when the finalized balance covers the full increase. Existing holds survive a lower estimate. A tighter execution-fee ceiling can pause an existing signature without consuming a call.

The finalized block and the corresponding ancestor of the latest head must agree on parent, height, hash, gas fields and ordered transaction hashes. PostgreSQL retains block summaries with a digest of the ordered hashes for checkpoints, finalized receipts and finalized exclusions. A conflicting report for the same hash freezes the chain even after the checkpoint advances.

Each lane audits its finalized checkpoint while it owns a nonce or has published final receipts, including after the last send attempt. If the provider reports an older finalized height, the sender compares its hash with retained checkpoints and finalized receipts at that height. A proven finalized block hash conflict freezes all senders on that chain and disputes their published finals, even during an account RPC outage. Other networks continue. Inconsistent finalized balance or nonce evidence freezes only the affected account. An unexplained nonce advance freezes allocation. A consumed finalized nonce ends retries while receipt tracking continues.

The first slice includes polling, exact-byte retries, provisional receipts, reorg history, finalized success and revert receipts, and crash recovery. Fee-only replacements, SSE delivery, OpenObserve export and measured throughput remain planned. See the [design decisions](docs/problem-space.md), [security and failure cases](docs/design-considerations.md), and [implemented boundaries](docs/running.md#implemented-boundaries).

Codex assisted with the architecture, implementation and local fixture tests.
