# Telemetry & Statistics Guide

This document covers both of FireSync's observability surfaces: periodic structured log statistics (`BackfillStatsManager` for backfill and `IncrementalStatsManager` for CDC) and real-time queryable telemetry (opt-in HTTP `/status` and the atomic JSON status file) for humans, scripts, and automation.

| Surface | Transport / Output | Cadence | Best For | Reference |
| :--- | :--- | :--- | :--- | :--- |
| **Periodic Stats Logs** | Structured console/log output (`statsIntervalMinutes`) | Every `statsIntervalMinutes` | Human log review of queue fullness, stall durations, bulk-write percentiles, group flushes, and pool stats | [Section 1 (Change Stream)](#1-change-stream-cdc-stats), [Section 2 (Initial Backfill)](#2-initial-backfill-stats) |
| **HTTP JSON Status** | `GET /status` (`-telemetry-addr`) | Live on-demand (`1s` sampler) | Interactive `curl` + `jq` monitoring, cutover readiness gates, rolling `10s`/`60s` rates, ETA, and lag | [JSON Status Schema](#json-status-schema) |
| **Atomic JSON Status File** | Local file (`<stateDir>/metrics.json` on non-dry-run runs; overridable via `-metrics-file`) | Startup `STARTING` + `1s` + terminal flush | Zero-port local polling and post-exit inspection (`DONE` / `INTERRUPTED` / `FAILED`) | [Atomic JSON Status File](#atomic-json-status-file) |

---

## 1. Change Stream (CDC) Stats

### 1. Queue Fullness
*   **What it measures**: The current buffer load (fill percentage) of the pipeline stage queues:
    *   **Ingest Queue**: Buffer utilization for events fetched by `source readers` waiting for the `partition router`.
    *   **Batching Queue**: Buffer utilization for events dispatched to `transformer and batchers`.
    *   **Batch Write Queue**: Buffer utilization for finalized batches waiting for `target writers` to commit.
*   **When it is measured**: Instantly snapshotted at the end of every statistics reporting interval (e.g., every 10 seconds).
*   **What it implies**:
    *   *High Ingest Queue Fullness*: The `partition router` is a CPU bottleneck and cannot dispatch events fast enough.
    *   *High Batching Queue Fullness*: The `transformer and batcher` threads are CPU-bound and cannot process events fast enough.
    *   *High Batch Write Queue Fullness*: The target database writers are waiting on commits, causing backlog.
*   **How to solve**:
    *   If Ingest is full: Enhance CPU allocations or review keys for hash collisions.
    *   If Batching is full: Increase the number of partition workers (`IncrementalStreamPartitions`).
    *   If Batch Write is full: Scale up target database write capacity or check for database lock contention.

### 2. Queue Delays
*   **What it measures**: The average time (latency) an event spends waiting inside channel queue buffers between processing stages:
    *   **Ingest Queue Delay**: Time waiting from ingestion (`source readers`) to routing (`partition router`).
    *   **Batching Queue Delay**: Time waiting from routing (`partition router`) to transformation/batching (`transformer and batcher`).
*   **When it is measured**: Stopwatch-timed on every single event at dequeue time.
*   **What it implies**: High delay indicates queue starvation or that consumer threads are congested, creating transit latency spikes.
*   **How to solve**:
    *   Increase consumer thread counts (`IncrementalStreamPartitions`).
    *   Profile consumer CPU loops for garbage collection stalls or lock contention.

### 3. Queue Stalls (Backpressure)
*   **What it measures**: The cumulative duration that producer threads are completely blocked because a downstream queue buffer is 100% full:
    *   **Batching Queue Stall**: Time the `partition router` was blocked waiting for a worker's input queue to open up.
    *   **Batch Write Queue Stall**: Time a `transformer and batcher` was blocked waiting for the DB execution channel (`batchWriteQueue`) to open up.
*   **When it is measured**: Stopwatch-timed when pushes block for greater than 1 millisecond.
*   **What it implies**: Severe backpressure. Downstream consumers are fully saturated, causing upstream stages to freeze.
*   **How to solve**:
    *   If *Batching Queue Stall* is high: A specific worker partition is choked. Check for high data/hash key skew (e.g., one document ID receiving millions of updates).
    *   If *Batch Write Queue Stall* is high: The target database is severely throttled. Scale target write capacity, optimize batch write sizes, or reduce index write hotspots.

### 4. Pipeline Lags
*   **Event-to-Read Lag**: Time elapsed between MongoDB Oplog commit and reader ingestion.
    *   *What it implies*: Network delays between MongoDB and the replicator, or high MongoDB CPU load stalling oplog retrieval.
    *   *How to solve*: Deploy the replicator closer to MongoDB or check source host resources. Increase the number of change streams to parallelize oplog reads.
*   **Read-to-worker-receive Lag**: Time an event spent waiting in pipeline queue buffers.
    *   *What it implies*: High delay indicates queue starvation or that consumer threads are congested, creating transit latency spikes.
    *   *How to solve*: Increase consumer thread counts (`IncrementalStreamPartitions`).
*   **Receive-to-Apply Lag**: Time elapsed from worker ingestion to target DB commit.
    *   *What it implies*: Target database commit latency.
    *   *How to solve*: Scale up target database write capacity.
*   **End-to-end Lag**: Total time from source oplog change to target database persistence.
    *   *What it implies*: Overall pipeline transit time.

### 5. BulkWrite Latency
*   **What it measures**: Commits write speed percentiles (p50, p90, p99, p100) and average latencies split by operation type (inserts, updates, deletes).
*   **When it is measured**: Stopwatch-timed around every bulk write execution.
*   **What it implies**: Slow p99/p100 indicates write contention, row lock conflicts, hot-spotting, or database indexing overhead.
*   **How to solve**:
    *   Avoid hotspots.
    * Scale up target database write capacity.
    *   Optimize batch sizes (`IncrementalWriteBatchSize`) to find the sweet spot for the target.

### 6. ChangeStream Read Performance
*   **What it measures**: Next-call latency of the MongoDB change stream cursors, both globally and per sharded partition.
*   **When it is measured**: On every sharded change stream `Next()` fetch.
*   **What it implies**: High next latency indicates slow network transit, source cursor exhaustion, or source database read bottlenecks.
*   **How to solve**: Optimize source MongoDB oplog capacity or increase network bandwidth. Add more change stream partitions to parallelize oplog reads.

### 7. Connection Pool Stats
*   **What it measures**: Opened/closed socket counts, open/in-use socket loads, checkouts checkouts, and checkout wait delays for both source and target database connections.
*   **When it is measured**: Hooked into MongoDB Driver connection pool events.
*   **What it implies**: High Checkout Wait times indicate that the thread pool is starved for database connections (blocking waiting for an available socket).
*   **How to solve**: Increase the connection pool maximum size limit (`maxPoolSize`) in connection string configurations.

### 8. Worker Throughput (QPS) Distribution
*   **What it measures**: Throughput statistics across all active workers (active worker count, p50, p90, p99, and p100 QPS).
*   **When it is measured**: Aggregated lock-freely on worker event executions and calculated during stats reporting.
*   **What it implies**: Significant differences between p50 and p100 worker throughput indicate key distribution hotspots or unequal partition load skew.
*   **How to solve**: Review key hashing logic to ensure documents are distributed uniformly across workers.

### 9. Group Flushes
*   **What it measures**: Count of batch flushes categorized by their trigger reasons:
    *   `optype`: Flush triggered by an incoming event of a different DML operation type (e.g., delete after insert), when groupByDistinctId is disabled.
    *   `namespace`: Flush triggered by an event from a different collection.
    *   `batchfull`: Flush triggered because the batch size limit was reached.
    *   `collision`: Flush triggered due to document ID collision, when groupByDistinctId is enabled.
    *   `timeout`: Flush triggered because the flush interval duration elapsed.
*   **When it is measured**: On every batch write queue dispatch.
*   **What it implies**: A high count of `timeout` or `optype` flushes indicates that batches are being flushed before they are full, reducing bulk write optimization efficiency.
*   **How to solve**:
    *   If `timeout` flushes are high: The stream throughput is low. This is normal and expected during inactive periods.

### 10. Sequential Retries & Error Tracking
*   **What it measures**: Cumulative sequential retries, duplicate key errors, and structured breakdowns of database execution errors.
*   **When it is measured**: Recorded upon database commit failures.
*   **What it implies**: High sequential retries indicate persistent lock contention, deadlocks, or network drops.
*   **How to solve**: Tune retry backoff settings (`retryConfig.maxRetries`, `retryConfig.baseDelayMs`, `retryConfig.maxDelayMs`), enable batch splitting (`retryConfig.enableBatchSplitting`) or reduce write batch sizes (`incrementalWriteBatchSize`) to lower write contention, or review the Dead Letter Queue (DLQ) to examine persistently unprocessable payloads.

---

## 2. Initial Backfill Stats

### 1. Progress & Remaining Time
*   **What it measures**: Overall percentage progress, total processed vs target document count, and the estimated remaining duration (Remaining) until backfill completion.
*   **When it is measured**: Continuously updated during backfill writes and computed at statistics intervals using the overall throughput rate.
*   **What it implies**: Real-time visibility into the backfill phase progress.

### 2. Ingestion Stalls (Reader Backpressure)
*   **What it measures**: The cumulative duration that reader threads (or cursor partition loops) spent blocked waiting to push read document batches into worker channel buffers.
*   **When it is measured**: Stopwatch-timed when writing to the worker channel blocks.
*   **What it implies**: Severe write-path bottlenecks. Downstream workers are saturated writing to the target database, causing the document read cursor to stall.
*   **How to solve**: Check target Firestore write throughput and key hotspotting, adjust worker parallelism (`workersPerPartition`, `initialMigrationWorkers`) or write batch sizes (`initialWriteBatchSize`), or enable backfill write ramp-up (`backfillRampUp`).

### 3. Read Performance
*   **What it measures**: Performance of document retrieval from the source database:
    *   **Fetch Latency**: MongoDB cursor next-call fetch latency percentiles (p50, p99, p100).
    *   **Document Size**: The average document size in bytes, total bytes read, and overall read throughput rate (MB/sec).
*   **What it implies**: Slow fetch latency indicates reading bottlenecks on the source database or network. High document sizes imply larger payload serialization/deserialization overhead.

### 4. BulkWrite Latency & Worker QPS
*   **What it measures**: Target database bulk write commit times (p50, p90, p99, p100) and active worker write QPS distributions.
*   **What it implies**: Identifies write latency bottlenecks on Firestore and worker load distribution or write contention.

### 5. Error & DLQ Tracking
*   **What it measures**: Cumulative duplicate key errors and DLQ'ed document counts.
*   **What it implies**: Tracks skip counts of duplicate documents (Case 1) and writes to Dead Letter Queue for unprocessable payloads (Case 2).

### 6. Connection Pool Performance
*   **What it measures**: Real-time socket utilization, checkout succeed/fail rates, and average checkout wait latency for both source and target connections during backfill.
*   **What it implies**: Identifies connection pool starvation and socket leaks during heavy migration traffic.

---

## 3. Real-Time Queryable Telemetry

FireSync provides real-time telemetry through an opt-in local HTTP server (`/status` JSON, disabled by default with zero open sockets until configured) and an atomic JSON status file (`telemetry.metricsFile` / `-metrics-file`). On non-dry-run runs, the status file defaults to `<stateDir>/metrics.json` (`.firesync/metrics.json`); `-dry-run` skips the default status file unless `telemetry.metricsFile` or `-metrics-file` is explicitly configured.

See [Configuration Reference](CONFIGURATION.md#telemetry) for config file examples and [Cutover Readiness Verification](USER_GUIDE.md#cutover-readiness-verification) for end-to-end cutover commands.

### Enabling HTTP Telemetry and Status File

| Config JSON Key | CLI Flag | Type | Default | Semantics & Override Precedence |
| :--- | :--- | :--- | :--- | :--- |
| `telemetry.httpAddr` | `-telemetry-addr` | `string` | `""` (off) | TCP `host:port` for HTTP `/status` (for example `127.0.0.1:9090`, `127.0.0.1:0`, `localhost:9090`, `[::1]:9090`, `[::ffff:127.0.0.1]:9090`). Ephemeral port `0` requires an explicit loopback host (`127.0.0.1:0`, `localhost:0`, `[::1]:0`) unless `allowNonLoopback` is enabled; startup logs `Telemetry HTTP server listening on http://<boundAddr> (/status)`. CLI overrides config only when non-empty (omitting or passing `""` preserves the config value). |
| `telemetry.allowNonLoopback` | `-telemetry-allow-non-loopback` | `bool` | `false` | Explicit opt-in required to bind non-loopback hosts (`0.0.0.0`, `[::]`, empty host `:9090` / `:0`, LAN IPs, non-`localhost` hostnames). CLI overrides config **whenever explicitly passed** (including `-telemetry-allow-non-loopback=true` and `-telemetry-allow-non-loopback=false`); omitting the flag preserves the config file value. |
| `telemetry.metricsFile` | `-metrics-file` | `string` | `<stateDir>/metrics.json` on non-dry-run runs; `""` (off) on `-dry-run` | File path for atomic `1s` JSON snapshots (plus immediate `STARTING` snapshot on startup and terminal snapshot on exit/interrupt/error). CLI overrides config only when non-empty (omitting or passing `""` preserves the config value, or falls back to `<stateDir>/metrics.json` on non-dry-run runs). Explicit paths are resolved verbatim relative to the working directory. |

#### Validation and Precedence Rules

FireSync validates telemetry settings fail-fast before opening any MongoDB or Firestore connections in three ordered steps:

1. **Step 1 — CLI parsing (`parseCLI`):** Validates `-telemetry-addr` syntax and port unconditionally (deferring the loopback host check unless `-telemetry-allow-non-loopback=false` was explicitly passed on the CLI) and rejects whitespace-only `-metrics-file`.
2. **Step 2 — Strict per-file config validation (`config.LoadConfig`):** Enforces `DisallowUnknownFields()` (rejecting any unrecognized key under `"telemetry"`), rejects whitespace-only `telemetry.metricsFile`, and validates non-empty `telemetry.httpAddr` against `telemetry.allowNonLoopback` **strictly within the config file before CLI merge**. Passing `-telemetry-allow-non-loopback` on the CLI **cannot rescue** a config file that sets `"httpAddr": "0.0.0.0:9090"` without `"allowNonLoopback": true`.
3. **Step 3 — Post-merge validation (`mergeTelemetryConfig` + `TelemetryConfig.Validate`):** Merges CLI overrides over the config (`httpAddr` and `metricsFile` override only when non-empty; `allowNonLoopback` overrides whenever explicitly passed on CLI, including `-telemetry-allow-non-loopback=false` overriding config `true`), defaults unconfigured `metricsFile` to `<stateDir>/metrics.json` on non-dry-run runs (leaving it `""` on `-dry-run` unless explicitly configured), and validates the effective `(httpAddr, allowNonLoopback)` pair and `metricsFile`. Explicit `telemetry.metricsFile` or `-metrics-file` paths stay verbatim relative to the working directory rather than being prefixed with `stateDir`.

#### Listen Address Rules

- **Syntax and port:** Non-empty addresses require `host:port` with zero whitespace (` `, `\t`, `\r`, `\n`) and a numeric port in `[0, 65535]`. Unconditionally rejects `127.0.0.1`, `127.0.0.1:`, `127.0.0.1:abc`, `127.0.0.1:-1`, `127.0.0.1:+9090`, `127.0.0.1:65536`, and whitespace-padded strings even when `allowNonLoopback` is `true` (passing `""` leaves HTTP telemetry disabled or preserves the config value).
- **Loopback hosts allowed by default:** `localhost` (case-insensitive) and any IP where `net.ParseIP(host).IsLoopback()` is true (`127.0.0.0/8`, `::1`, and IPv4-mapped IPv6 loopback `[::ffff:127.0.0.1]`). For loopback ephemeral ports, specify an explicit loopback host (`127.0.0.1:0`, `localhost:0`, or `[::1]:0`).
- **Rejected as non-loopback unless `allowNonLoopback == true`:** Empty host (`:9090`, `:0`), wildcards (`0.0.0.0:9090`, `0.0.0.0:0`, `[::]:9090`), LAN or public IPs (`192.168.1.5:9090`, `[2001:db8::1]:9090`), and non-`localhost` hostnames (`example.com:9090`).

### HTTP Server Contract

When `-telemetry-addr` (or `telemetry.httpAddr`) is set, FireSync starts an HTTP server with the following contract:

- **Supported paths:** Exact path `/status` only (no `/debug/pprof`, no config endpoints, and no trailing-slash redirects).
- **Path-before-method precedence:** Unknown paths are checked **before** the HTTP method and always return `404 Not Found`. Non-`GET`/`HEAD` methods (`POST`, `PUT`, `DELETE`, etc.) on `/status` return `405 Method Not Allowed` with `Allow: GET, HEAD`.
- **`GET` vs. `HEAD`:** `GET` returns `200 OK` with the response payload. `HEAD` returns `200 OK` with identical headers (including `Content-Length`) and an empty body.
- **Response headers:**
  - `Cache-Control: no-store`
  - `X-Content-Type-Options: nosniff`
  - `Content-Type: application/json; charset=utf-8` on `/status` (compact JSON terminated with `\n`)
  - `Content-Length: <bytes>`
- **Hardened server limits:** `ReadHeaderTimeout: 5s`, `ReadTimeout: 5s`, `WriteTimeout: 10s`, `IdleTimeout: 30s`, `MaxHeaderBytes: 65536` (64 KiB), and a `5s` graceful HTTP shutdown timeout on exit.

### Atomic JSON Status File

On non-dry-run runs (defaulting to `<stateDir>/metrics.json`, or `.firesync/metrics.json`), and on `-dry-run` when `-metrics-file` or `telemetry.metricsFile` is explicitly configured, FireSync writes the exact same `schema_version: 1` compact JSON + `\n` payload as `GET /status` to disk:

- **Startup (`Start`):** For the default `<stateDir>/metrics.json` path, FireSync acquires the state directory lock first, creating the state directory with `0700` permissions before writing `metrics.json` (`0600`). For explicit custom paths, it creates missing parent directories (`0755`). In both cases it writes an initial `STARTING` snapshot synchronously before migration begins, eliminating `ENOENT` races for immediate polling. An initial write error aborts startup fail-fast.
- **Periodic cadence:** Writes every `1s` (`DefaultFileExportInterval`). Periodic background write errors log a warning (`Failed to export telemetry snapshot to ...`) without crashing the migration.
- **Atomic replacement:** Writes to a same-directory temp file (`.firesync-metrics-*.tmp` via `os.CreateTemp`, mode `0600` on Unix), closes it, and atomically replaces the target via `os.Rename`. Temp files are removed on error so readers never observe partial or truncated JSON.
- **Terminal flush (`StopAndFlush`):** On normal exit, interrupt, drain timeout (`15s` graceful shutdown window), or fatal error, FireSync locks the terminal phase (`FinalizePhase`), stops the `1s` sampler ticker (`Sampler.Stop()`), and synchronously flushes one final terminal snapshot (`DONE`, `INTERRUPTED`, or `FAILED`) so the final state remains inspectable on disk after exit.

### JSON Status Schema

`GET /status` and `-metrics-file` emit `schema_version: 1` (`Snapshot`), consisting of **54** JSON-tagged Go fields across **6** structs (`Snapshot`: 15, `ThroughputRates`: 2, `RateWindow`: 7, `BackfillSnapshot`: 12, `CDCSnapshot`: 11, `CDCLagSnapshot`: 7), serializing to **61** total JSON keys (**55** leaf paths + **6** container keys: `rates`, `rates.window_10s`, `rates.window_60s`, `backfill`, `cdc`, `cdc.lag`) and **48** unique field names (`in_flight_docs`, `window_seconds`, `duplicates_skipped`, `bytes_read`, `batches_flushed`, and `sequential_retries` appear in more than one struct).

#### Top-Level `Snapshot` (15 fields)

| Field | JSON Type | Meaning |
| :--- | :--- | :--- |
| `schema_version` | `int` | Schema version; always `1`. |
| `pid` | `int` | OS process ID of the running `firesync` process. |
| `mode` | `string` | Active `-mode` value (`"backfill-only"`, `"cdc-only"`, `"capture-resume-token"`, `"retry-dlq"`). |
| `dry_run` | `bool` | `true` when `-dry-run` is active. |
| `phase` | `string` | Lifecycle phase enum: `STARTING`, `BACKFILL`, `STREAMING_CDC`, `DRAINING`, `DONE`, `INTERRUPTED`, `FAILED`. |
| `started_at` | `string` | UTC RFC3339 timestamp when telemetry sampling started. |
| `updated_at` | `string` | UTC RFC3339 timestamp when this snapshot was computed. |
| `uptime_seconds` | `number` | Non-negative elapsed seconds (`updated_at - started_at`). |
| `database_pairs` | `int` | Number of configured/tracked database pairs. |
| `in_flight_docs` | `int` | Total in-flight work across backfill and CDC (`backfill.in_flight_docs + cdc.in_flight_events`). |
| `dlq_count` | `int` | Pending deduplicated dead-letter queue records across all pairs. |
| `errors_total` | `int` | Total failed write operations (`backfill.docs_failed + cdc.events_failed`). |
| `rates` | `object` | Rolling throughput windows: `window_10s` and `window_60s`. |
| `backfill` | `object` | Cumulative backfill counters, in-flight count, progress percentage, and stall-aware ETA. |
| `cdc` | `object` | Cumulative CDC counters, in-flight event count, and rolling average lag (`lag`). |

#### `rates.window_10s` and `rates.window_60s` (`RateWindow`, 7 fields each)

| Field | JSON Type | Meaning |
| :--- | :--- | :--- |
| `window_seconds` | `number` | Actual elapsed span in seconds between the selected baseline sample in the 65-sample `1s` ring buffer and `updated_at`. When `< 0.5`, all 6 rate fields emit as `0.0` to suppress startup division spikes. |
| `backfill_read_docs_per_sec` | `number` | Rolling backfill source read rate in docs/sec. |
| `backfill_applied_docs_per_sec` | `number` | Rolling backfill target apply rate in docs/sec. |
| `backfill_read_bytes_per_sec` | `number` | Rolling backfill source read rate in bytes/sec. |
| `cdc_read_events_per_sec` | `number` | Rolling CDC change stream read rate in events/sec. |
| `cdc_applied_events_per_sec` | `number` | Rolling CDC target apply rate in events/sec. |
| `cdc_read_bytes_per_sec` | `number` | Rolling CDC change stream read rate in bytes/sec. |

#### `backfill` (`BackfillSnapshot`, 12 fields)

| Field | JSON Type | Meaning |
| :--- | :--- | :--- |
| `target_docs` | `int` | Estimated total backfill documents (`0` when unknown). |
| `docs_read` | `int` | Cumulative source documents read during backfill. |
| `docs_applied` | `int` | Cumulative documents applied to target during backfill. |
| `docs_failed` | `int` | Cumulative backfill documents that failed to apply. |
| `duplicates_skipped` | `int` | Cumulative duplicate backfill documents skipped. |
| `docs_discarded` | `int` | Read documents dropped before apply on cancellation or reader error. |
| `bytes_read` | `int` | Cumulative document bytes read during backfill. |
| `batches_flushed` | `int` | Cumulative write batches flushed during backfill. |
| `sequential_retries` | `int` | Cumulative batch sequential retry fallbacks during backfill. |
| `in_flight_docs` | `int` | Backfill documents currently in flight. |
| `progress_pct` | `number \| null` | Completion percentage (`0..100`), or `null` when `target_docs <= 0`. |
| `eta_seconds` | `number \| null` | Stall-aware estimated remaining seconds, or `null` when unknown or stalled. |

#### `cdc` (`CDCSnapshot`, 11 fields) and `cdc.lag` (`CDCLagSnapshot`, 7 fields)

| Container | Field | JSON Type | Meaning |
| :--- | :--- | :--- | :--- |
| `cdc` | `events_read` | `int` | Cumulative change stream events read. |
| `cdc` | `events_received` | `int` | Cumulative change stream events dispatched to workers. |
| `cdc` | `events_applied` | `int` | Cumulative change stream events applied. |
| `cdc` | `events_failed` | `int` | Cumulative change stream events that failed. |
| `cdc` | `duplicates_skipped` | `int` | Cumulative duplicate key errors encountered during CDC writes (retried via upsert/replace fallback and still counted in `events_applied` or `events_failed`, not subtracted from `in_flight_events`). |
| `cdc` | `updated_then_deleted` | `int` | Cumulative update change stream events skipped because `fullDocument` was `nil` (for example, deleted before lookup). |
| `cdc` | `bytes_read` | `int` | Cumulative change stream event bytes read. |
| `cdc` | `batches_flushed` | `int` | Cumulative change stream write batches flushed. |
| `cdc` | `sequential_retries` | `int` | Cumulative change stream batch sequential retry fallbacks. |
| `cdc` | `in_flight_events` | `int` | Change stream events currently in flight across ingest, worker batching, and write stages. |
| `cdc` | `lag` | `object` | Rolling average CDC latency breakdown (`CDCLagSnapshot`). |
| `cdc.lag` | `window_seconds` | `number` | Active lag window span in seconds (`10s`, `60s`, or `10.0` when idle). |
| `cdc.lag` | `samples` | `int` | Maximum positive delta sample count across the 5 lag stages in the active window. |
| `cdc.lag` | `event_to_read_ms` | `number` | Mean oplog commit to reader ingestion latency in milliseconds. |
| `cdc.lag` | `read_to_worker_receive_ms` | `number` | Mean reader ingestion to worker receive latency in milliseconds. |
| `cdc.lag` | `receive_to_apply_ms` | `number` | Mean worker receive to target commit latency in milliseconds. |
| `cdc.lag` | `end_to_end_ms` | `number` | Mean end-to-end latency for non-retried events in milliseconds. |
| `cdc.lag` | `end_to_end_with_retry_ms` | `number` | Mean end-to-end latency including sequential retry fallback in milliseconds. |

#### Example `GET /status` Response

```json
{
  "schema_version": 1,
  "pid": 48210,
  "mode": "backfill-only",
  "dry_run": false,
  "phase": "BACKFILL",
  "started_at": "2026-11-27T20:00:00Z",
  "updated_at": "2026-11-27T20:05:12.401Z",
  "uptime_seconds": 312.401,
  "database_pairs": 1,
  "in_flight_docs": 512,
  "dlq_count": 0,
  "errors_total": 0,
  "rates": {
    "window_10s": {
      "window_seconds": 10.0,
      "backfill_read_docs_per_sec": 42150.4,
      "backfill_applied_docs_per_sec": 41980.2,
      "backfill_read_bytes_per_sec": 61248512.0,
      "cdc_read_events_per_sec": 0.0,
      "cdc_applied_events_per_sec": 0.0,
      "cdc_read_bytes_per_sec": 0.0
    },
    "window_60s": {
      "window_seconds": 60.0,
      "backfill_read_docs_per_sec": 39812.1,
      "backfill_applied_docs_per_sec": 39790.0,
      "backfill_read_bytes_per_sec": 57891020.8,
      "cdc_read_events_per_sec": 0.0,
      "cdc_applied_events_per_sec": 0.0,
      "cdc_read_bytes_per_sec": 0.0
    }
  },
  "backfill": {
    "target_docs": 25000000,
    "docs_read": 12450512,
    "docs_applied": 12449800,
    "docs_failed": 0,
    "duplicates_skipped": 200,
    "docs_discarded": 0,
    "bytes_read": 18102944768,
    "batches_flushed": 97265,
    "sequential_retries": 0,
    "in_flight_docs": 512,
    "progress_pct": 49.8,
    "eta_seconds": 315.4
  },
  "cdc": {
    "events_read": 0,
    "events_received": 0,
    "events_applied": 0,
    "events_failed": 0,
    "duplicates_skipped": 0,
    "updated_then_deleted": 0,
    "bytes_read": 0,
    "batches_flushed": 0,
    "sequential_retries": 0,
    "in_flight_events": 0,
    "lag": {
      "window_seconds": 10.0,
      "samples": 0,
      "event_to_read_ms": 0.0,
      "read_to_worker_receive_ms": 0.0,
      "receive_to_apply_ms": 0.0,
      "end_to_end_ms": 0.0,
      "end_to_end_with_retry_ms": 0.0
    }
  }
}
```

### Lifecycle Phases and Terminal Precedence

- **Continuous mode (`cdc-only`):** Streams continuously until `SIGINT`/`SIGTERM` (`Ctrl+C`), transitioning `STARTING -> STREAMING_CDC -> DRAINING` (up to `15s` grace window) `-> INTERRUPTED` (never `DONE`; or `FAILED` on non-cancel error).
- **Bounded backfill mode (`backfill-only`):** Transitions `STARTING -> BACKFILL -> DONE` on normal completion (or `DRAINING -> INTERRUPTED` on signal, or `FAILED` on error).
- **Auxiliary and index-only modes (`capture-resume-token`, `retry-dlq`, and `target.indexOnly: true`):** Transition `STARTING -> DONE` (or `INTERRUPTED` / `FAILED`) and leave backfill/CDC counters at `0`.
- **Multi-pair monotonicity:** Across multiple `databasePairs`, the run-level phase advances monotonically and never flaps back from `STREAMING_CDC` to `BACKFILL`.
- **Absorbing terminal precedence (`FAILED > INTERRUPTED > DONE`):** Once `FinalizePhase` locks the terminal phase on exit, interrupt, or drain timeout, subsequent goroutine callbacks cannot mutate it. Per-pair or per-collection failures that `backfill-only` logs while exiting with status `0` still record `phase: "FAILED"` in telemetry so automation catches partial failures.

### Units, Derived Formulas, Lag, and Privacy

#### Units

- **Progress:** JSON `backfill.progress_pct` is a percentage (`0..100`, or `null` when `target_docs <= 0`).
- **Latency / Lag:** JSON `cdc.lag.*_ms` fields are in **milliseconds**.
- **Time and Duration:** `started_at` and `updated_at` are UTC RFC3339 strings; `uptime_seconds`, `eta_seconds`, and `window_seconds` are floating-point **seconds**.
- **Size and Rate:** `bytes_read` is in **bytes**; `*_bytes_per_sec` fields are in **bytes/sec**; document and event rates are in **docs/sec** and **events/sec**.

#### Derived Formulas

- `completed_docs = backfill.docs_applied + backfill.docs_failed + backfill.duplicates_skipped` (excludes `docs_discarded` so canceled batches never inflate `progress_pct` or shrink remaining work).
- `accounted_docs = completed_docs + backfill.docs_discarded`.
- `backfill.in_flight_docs = max(0, backfill.docs_read - accounted_docs)` (terminal counters loaded before `docs_read`).
- `cdc.in_flight_events = ingestQueueLen + sum(worker.batchingQueueLen) + max(0, events_received - (events_applied + events_failed + updated_then_deleted))` (strict 4-step read order preventing false-idle `0` reads).
- `in_flight_docs = backfill.in_flight_docs + cdc.in_flight_events`.
- `errors_total = backfill.docs_failed + cdc.events_failed` (per-pair or per-collection fatal errors set `phase: "FAILED"` while preserving the CLI exit-code contract).
- **`dlq_count`:** Sum across database pairs of each pair's pending DLQ count:
  - During CDC when the pre-scanned active-failed ledger is registered (`SetActiveFailedIDs` via `PopulateActiveFailedIDs`), uses the live ledger size (`ActiveFailedCount()`, clamped to `>= 0`), which captures pre-existing unresolved DLQ entries on disk across CDC restarts plus in-run failures minus in-run resolutions (deduplicated per document ID).
  - Otherwise (for `backfill-only`, backfill's separate DLQ, or a `*DLQWriter` without a registered ledger), unwraps `*statsTrackingDLQ` and computes `max(0, failedCount - max(writerResolvedCount, statsResolvedCount))` using `DLQWriter`'s separate failed-write counter rather than total records written (`dlq.Count()`), falling back to `max(0, dlq.Count() - statsResolvedCount)` only for non-`*DLQWriter` implementations.
  - When backfill and CDC share the same underlying DLQ instance (after unwrapping `*statsTrackingDLQ`), avoids double-counting by preferring `ActiveFailedCount()` when registered, or otherwise computing the pending count once with `bfResolved + incResolved`.
- **`eta_seconds`:**
  - `null` if `target_docs <= 0`; `0.0` if `completed_docs >= target_docs`.
  - Else (`remaining = target_docs - completed_docs > 0`): uses `remaining / w60_completed_rate` whenever `window_60s.window_seconds >= 1.0` and `w60_completed_rate > 0`.
  - During warm-up (`uptime_seconds < 60.0` and `window_60s.window_seconds < 60.0`): if `w60_completed_rate == 0`, falls back to lifetime `remaining / (completed_docs / uptime_seconds)` once `uptime_seconds >= 1.0` and `completed_docs > 0`.
  - Once warmed up (`uptime_seconds >= 60.0` or `window_60s.window_seconds >= 60.0`): if `w60_completed_rate == 0` while `remaining > 0`, emits **`null`** to surface stalls rather than stale lifetime estimates.

#### Rolling CDC Lag and NTP Clock Skew

- **Window fallback:** Uses the `10s` window if its `samples > 0`; falls back to the `60s` window if `10s` has `0` samples and `60s` has `samples > 0`; emits an idle snapshot (`window_seconds: 10.0`, `samples: 0`, `0.0` ms across all 5 stages) when both windows have `0` samples.
- **`samples` definition:** Maximum positive delta sample count across the 5 lag stages in the active window (covering disjoint `end_to_end` / `end_to_end_with_retry` in live CDC and `event_to_read`-only in `-dry-run`).
- **Precision and NTP clock skew:** Backed by split-integer `(Seconds, Nanos)` cumulative accumulators (preventing `int64` nanosecond overflow and `float64` catastrophic cancellation). Finite negative values caused by negative NTP clock skew between source MongoDB and the FireSync host are preserved (not clamped to `0`) in JSON `*_ms` fields.

#### Privacy and Security Guarantees

- HTTP `/status` is strictly opt-in (zero open sockets when unconfigured). On non-dry-run runs, the default status file (`<stateDir>/metrics.json`) is written with `0600` permissions inside the `0700` state directory; `-dry-run` writes zero status files unless explicitly configured.
- Zero connection strings, passwords, OAuth tokens, collection names, or customer document payloads appear anywhere in `/status` or the status file (`metrics.json` / `-metrics-file`).
- No `/debug/pprof` or config inspection endpoints are exposed.
- Status files are written atomically via `os.CreateTemp` (`0600` owner-only permissions on Unix) + `os.Rename`.
- On target connections, FireSync sets the standard MongoDB handshake `appName` (`client.application.name`) to `goog-firesync/<version>/m=<mode>`, where `<version>` is the stamped release version (or `dev` on unreleased builds) and `<mode>` is a short code: `bf` (`backfill-only`), `cdc` (`cdc-only`), `dry` (`-dry-run`), `dlq` (`retry-dlq`), or `idx` (`indexOnly` runs and async index builds). Any user-supplied `?appName=` value is preserved comma-delimited within MongoDB's 128-byte limit (keeping `key=value` options intact ahead of plain labels). Source connections (including `capture-resume-token`) leave `appName` untouched, and FireSync makes no outbound telemetry calls to external endpoints.

### Operational Recipes

1. **One-line live summary (phase, rolling rates, progress, ETA, CDC lag, in-flight, errors, DLQ):**
   ```bash
   curl -fsS http://127.0.0.1:9090/status | jq '{
     phase,
     uptime_s: (.uptime_seconds | floor),
     progress_pct: .backfill.progress_pct,
     eta_s: .backfill.eta_seconds,
     bf_10s_dps: .rates.window_10s.backfill_applied_docs_per_sec,
     bf_60s_dps: .rates.window_60s.backfill_applied_docs_per_sec,
     cdc_10s_eps: .rates.window_10s.cdc_applied_events_per_sec,
     cdc_e2e_lag_ms: .cdc.lag.end_to_end_ms,
     cdc_lag_samples: .cdc.lag.samples,
     in_flight: .in_flight_docs,
     errors: .errors_total,
     dlq: .dlq_count
   }'
   ```

2. **Backfill completion gate via atomic status file (inspects `.firesync/metrics.json` by default, or an explicit `-metrics-file` path; safe both during run and post-exit):**
   ```bash
   jq -e '.phase == "DONE" and .in_flight_docs == 0 and .errors_total == 0 and .dlq_count == 0' .firesync/metrics.json
   ```

3. **CDC cutover readiness gate (after pausing source writes, before stopping `cdc-only` with `Ctrl+C`):**
   ```bash
   curl -fsS http://127.0.0.1:9090/status | jq -e '
     .phase == "STREAMING_CDC"
     and .cdc.in_flight_events == 0
     and .errors_total == 0
     and .dlq_count == 0
     and (.cdc.lag.samples == 0 or (.cdc.lag.end_to_end_ms < 2000 and .cdc.lag.end_to_end_with_retry_ms < 2000))
   '
   ```
   > **Note:** While source writes are still active before cutover, also require `.cdc.lag.samples > 0` so an idle window (`window_seconds: 10.0`, `samples: 0`, `0.0` ms) is not mistaken for active low latency. After pausing source writes for more than `60s`, `.cdc.lag.samples == 0` alongside `.cdc.in_flight_events == 0` confirms a drained stream, and stopping `-mode=cdc-only` transitions `STREAMING_CDC -> DRAINING -> INTERRUPTED`.
