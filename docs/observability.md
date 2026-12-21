# Transaction sender diagnostics and OpenObserve integration plan

## Diagnose a request today

Poll the `Location` returned by POST (`GET /transactions/{id}`). Check `stage`, `reason`, `active_sends` and `lane_frozen` to see whether sending can continue. For fulfillment and settlement, read the receipt together with its canonicality, finality and revision. Earlier observations remain in `history`. [Status fields and recovery actions](running.md#submit-and-retrieve-a-receipt)

The sender writes structured events locally. Look for `dispatch.claimed` by request ID and `lane.finalized_history_conflict` by chain and sender. OpenObserve export, dashboards, alerts and resumable SSE delivery are planned. The diagram and specifications below describe that proposed integration. [Proposed workflow · lost RPC reply during an OpenObserve outage](diagrams/observability.html)

## Planned Rust integration

Use `tracing` for structured events and spans, `tracing-opentelemetry` for the span layer, `opentelemetry-appender-tracing` for the log bridge, and OpenTelemetry counters, gauges and histograms for metrics. Use `opentelemetry-otlp` to send directly over HTTPS. Batch logs and sampled spans in bounded background queues. Export aggregated metrics periodically. Set `service.name=transaction-sender` on all three signals. [OpenObserve’s Rust integration](https://openobserve.ai/opentelemetry/rust/)

| Sender configuration | Planned value |
|---|---|
| `OTEL_EXPORTER_OTLP_PROTOCOL` | `http/protobuf` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `https://<openobserve-host>/api/<organization>` for the existing instance. The exporter appends `/v1/logs`, `/v1/metrics` and `/v1/traces`. |
| `OTEL_EXPORTER_OTLP_HEADERS` | Secret-injected authorization header for an ingestion identity scoped to the intended organization and streams. Keep it separate from RPC credentials and signing keys. |

Use the organization’s ingestion settings for authentication. Apply bounded export timeouts and retry budgets. When an export queue fills, drop telemetry, count drops locally and rate-limit diagnostics on a separate local sink. Surface permanent rejection, partial rejection and exhausted retries there too. Sender workers never await export or hold a database lock across export. Missing telemetry means **visibility unknown**. [OTLP exporter configuration](https://opentelemetry.io/docs/specs/otel/protocol/exporter/) · [OpenObserve ingestion authentication](https://openobserve.ai/docs/reference/api/ingestion/logs/otlp/)

## What to record

| Signal | Proposed contract |
|---|---|
| Structured logs | Emit committed state changes with `event`, `chain_id`, configured sender alias, opaque `request_id` and revision. Add nonce, attempt hash, receipt block hash, milestone and trace ID when relevant. Record RPC outcomes separately with endpoint alias, operation and a bounded error code. A timeout after send is `broadcast_ack_unknown`. A status-0 receipt is `execution_reverted` at that block. A proven reorg is `receipt_orphaned`. Each implies a different recovery action. |
| Traces | Trace admission and short units of worker activity separately. Link asynchronous attempts, receipt checks and delivery to the request. Time row-lock wait, commit, signing, RPC call, receipt validation and SSE write. Sample routine successes. Count failures and record sanitized diagnostic events independently of trace sampling. |
| Metrics | Count newly admitted requests, requests reaching first broadcast, individual RPC sends, fee replacements and receipt retractions separately. Gauge backlog and oldest blocked age per configured lane. Track time since last successful head check and last verified milestone advance per chain. Measure local durations with a monotonic clock. For durable backlog age across restarts use PostgreSQL time minus its recorded admission time. |

First broadcast means the first RPC send attempted for a request, even if its acknowledgement is lost. For on-chain throughput, chart distinct winning requests per second and per block from stored receipts on the verified branch, including reverts. Key the provisional view by block hash and revise it after a reorg. Report finalized counts separately. Telemetry counts can drift after a crash or exporter loss. Reconcile exact totals against PostgreSQL.

Metric labels come from fixed operation, result and milestone sets, configured chains and bounded sender/endpoint aliases. Request IDs, nonces, tx/block hashes and raw errors never become metric labels. Allowlist exported fields at instrumentation time, including fields attached automatically to HTTP/SQL spans. Exclude private keys, signed bytes, calldata, event payloads, headers, raw URLs, bind values and full RPC errors. Telemetry and evidence have independent retention. [OpenObserve Rust signal correlation](https://openobserve.ai/opentelemetry/rust/) · [OWASP logging guidance](https://cheatsheetseries.owasp.org/cheatsheets/Logging_Cheat_Sheet.html)

## Proposed dashboard and alerts

| Operator question | Panel or alert | First check |
|---|---|---|
| Are we admitting work faster than we send it? | Requests/s at admission and first broadcast, RPC sends/s, unsent depth and oldest unsent age. Warn on aging eligible work with no first-broadcast progress over its service window. | Split by chain and sender. Compare nonce-lock wait, DB commit and RPC latency p50/p99. A successful idempotent replay contributes zero new admissions. |
| Why is one sender stuck? | Oldest blocked age in seconds, number of requests behind it, replacement and fee-cap outcomes. Alert on unexplained nonce ownership immediately. | Look up the oldest affected request, its slot, every attempt and the last reliable chain view. A lost send reply calls for reconciliation of that slot. Independent lanes can proceed. |
| Did receipt tracking fall behind, or did finality stall? | Show head-check freshness, verified head and milestone heights, outstanding receipts by milestone, and retractions. Warn when outstanding work exceeds the chain’s observation or milestone window. Alert on contradictory finalized evidence immediately. | A stale head check prompts RPC reconciliation. A fresh advancing head with a stationary finalized head calls for checking that chain’s finality source. Keep the last supported milestone. |
| Is receipt delivery slow? | Time from local receipt detection to durable revision and from commit to SSE write. Count reconnects and replayed revisions separately. | Compare the GET revision with the last cursor the reader supplied. An SSE write establishes only a server-side write. Processed-by-consumer latency requires a measurement at that consumer. |
| Can we trust the graphs? | Show last received metric interval alongside traffic and gaps. Surface exporter failures and drops locally even during total backend outage. | Check local diagnostics and the evidence API. Reconcile exact transaction counts or spend against distinct canonical receipt records at a stated milestone. A status-0 inclusion also incurs fees. |

Configure slow-progress windows per chain from its first representative run. Gate these warnings on outstanding work. Alert on the first proven nonce-ownership or finalized-history contradiction regardless of traffic. Fulfillment and settlement poll GET for corrections today. The planned SSE stream would deliver the same revisions. Settlement retains authority over release. [OpenObserve alert conditions](https://openobserve.ai/docs/user-guide/analytics/alerts/alert-conditions/) · [Receipt latency measurement](receipt-latency.md)

## Acceptance scenarios for implementation

1. **Happy path.** A synthetic request on each of two configured networks yields one new admission and one first broadcast per request. Join logs and sampled spans by trace ID, look up each request by its opaque ID, and match the block hash and revision to the receipt API.
2. **Ambiguous send and reorg.** Lose the RPC reply, replay the same bytes, then orphan a provisional receipt. Expect one owner, one first broadcast, two RPC send calls, one retraction and both receipt revisions available for replay. A new execution outcome requires a new receipt.
3. **Telemetry failure.** Script a local OTLP receiver to stall, reject a batch or report partial success. Fill its bounded queues. Check local diagnostics, memory bounds, continued submission and timely GET/SSE evidence. Restore the receiver and verify new telemetry flows. Compare first-broadcast throughput and p99 latency under identical offered load with export healthy, stalled and disabled.
4. **Redaction.** Put distinct synthetic sentinel values in signer, RPC, telemetry-auth and calldata inputs. Decode exported signal bodies and local diagnostics and assert every sentinel is absent. Verify the OTLP authorization value appears only in the intended receiver’s transport header. Repeated unique request IDs must leave metric series cardinality bounded.
