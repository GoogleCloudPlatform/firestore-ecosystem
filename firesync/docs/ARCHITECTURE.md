# FireSync Architecture

How FireSync works internally. You don't need this page to run a migration. It's for contributors, and for operators tuning large migrations alongside the [Configuration Reference](CONFIGURATION.md).

A migration has two phases: a one-time **backfill** of existing data (`backfill-only` mode), then continuous replication of changes, called **CDC** (`cdc-only` mode). Before the backfill, `capture-resume-token` records where CDC will start.

## Backfill

Up to `concurrentCollections` (default `4`) collections are copied at the same time, each in its own goroutine. How a collection is copied depends on its size.

### Small collections

Used when a collection has fewer than `minDocsForParallelReads` documents, or when `parallelReadsEnabled` is `false`. Documents are read sequentially with one cursor and written in batches by `initialMigrationWorkers` (default `5`) workers in parallel.

### Large collections

Used when `parallelReadsEnabled` is `true` and the collection has at least `minDocsForParallelReads` documents.

1. **Range partitioning by BSON type:** the collection is divided into up to `maxBackfillSplits` (default `maxReadPartitions * 16`) fine-grained `_id` range splits. The `_id` types present are found with O(1) covered index endpoint seeks, and each type is split separately (no cross-type `$or` filters):
   - **`ObjectId`:** 24-bit monotonic counter-delta weighting, bounded covered-index gap probing (at most 64 seeks), and 96-bit `big.Int` interpolation.
   - **Numbers:** rounded quantile sampling, falling back to `[min, max]` range interpolation (keeping full precision for `int64` values above 53 bits).
   - **Strings, binary, dates, timestamps, and embedded documents:** rounded quantile sampling with contiguous `$gte`/`$lt` index ranges.
2. **Work-stealing readers:** splits are handed out in striped order to up to `maxReadPartitions` (default `8`) reader cursors. A reader takes the next unstarted split as soon as it finishes one, so fast readers don't sit idle on skewed key distributions.
3. **Shared writer pool:** all readers feed one pool of `maxReadPartitions * workersPerPartition` writers per collection (default `workersPerPartition = 3`). Because writers are shared across splits rather than pinned to one, full write concurrency stays active until the last batch of the collection (no tail slowdown).
4. **Per-split checkpoints:** all split checkpoints are created on disk up front and updated atomically as batches complete (even out of order), so an interrupted backfill resumes exactly where it stopped, even if `maxReadPartitions` or `maxBackfillSplits` changed in between.

## CDC

1. **Partitioned change streams:** `incrementalStreamPartitions` parallel change streams are opened on the source. Each one receives a disjoint subset of events through the server-side filter `hash(documentKey._id) % totalPartitions == partitionIndex`.
2. **Hash-based worker distribution:** a router spreads events across `incrementalWorkerCount` workers by hashing the document `_id`, so all operations for the same document go to the same worker and are applied in their original order.
3. **Grouping:** within each worker, operations are grouped by namespace and operation type. A new group starts when the operation type changes, the namespace changes, or the group reaches `incrementalWriteBatchSize`.
4. **Sequential group processing:** each worker processes its groups strictly in order.
5. **Bulk writes:** each group is written as one bulk write.
   - Inserts and deletes use unordered bulk writes for speed.
   - Updates and replaces use ordered bulk writes for consistency.
   - `forceOrderedOperations` makes every operation type ordered.
6. **Error handling:** if a bulk write fails, FireSync falls back to individual writes for the failed operations.

## Checkpoints and recovery

FireSync stores its progress in files inside a hidden `.firesync/` state directory (configurable via `stateDir` in the config file, relative to the working directory).

### State files

| File | Written by | Purpose |
|---|---|---|
| `.firesync/resumeToken-global.json`, plus one `.firesync/resumeToken-global-partition-<i>-of-<n>.json` per change stream partition (`.firesync/resumeToken-pair<N>` with several database pairs) | `capture-resume-token`, `cdc-only` | Change stream resume token: where CDC starts or continues. Backed up before each update to prevent corruption. |
| `.firesync/initialMigrationState-*.json` | `capture-resume-token`, `cdc-only` | Backfill state as CDC sees it. Both modes set it to `skipped`, because the backfill runs separately. |
| `.firesync/backfillCheckpoint-<db>-<collection>-partition-*.json` | `backfill-only` | Per-split backfill progress, used to resume an interrupted backfill. |
| `.firesync/dlq-global.jsonl` (`.firesync/dlq-pair<N>.jsonl` with several database pairs) | `backfill-only`, `cdc-only`, `retry-dlq` | Dead letter queue: writes that failed after all retries. Retry them with `-mode=retry-dlq`. |
| `.firesync/firesync.lock` | `capture-resume-token`, `backfill-only`, `cdc-only`, `retry-dlq` (skipped with `-dry-run`) | 0-byte advisory OS file lock preventing concurrent FireSync processes in the same state directory from corrupting checkpoints or DLQ files. The OS releases the lock automatically on exit or crash, and the file intentionally stays on disk. Never delete `firesync.lock` while FireSync is running. |
| `.firesync/metrics.json` | `capture-resume-token`, `backfill-only`, `cdc-only`, `retry-dlq` (skipped with `-dry-run` unless `telemetry.metricsFile` / `-metrics-file` is set) | Live atomic `1s` (plus startup `STARTING` and terminal) JSON telemetry status snapshot. Overridable via `telemetry.metricsFile` or `-metrics-file`. |

### When checkpoints are saved

Checkpoints are saved on whichever comes first:

- **Count-based:** after `saveThreshold` acknowledged writes (change events during CDC, batches during backfill).
- **Time-based:** every `checkpointIntervalMinutes` minutes.

### Startup and recovery

A migration runs three commands in the same working directory:

1. **`capture-resume-token`** opens a change stream, saves its current position as the resume token, and exits.
2. **`backfill-only`** copies every collection and exits. It does not save a resume token. If it is interrupted, run it again: it continues from the saved backfill checkpoints.
3. **`cdc-only`** starts from the saved resume token and applies every change made since then, including the changes made during the backfill. It keeps saving the token as it goes.

What to know:

- Without a saved resume token, `cdc-only` starts from the current time, or from `-cdc-start-timestamp`. Changes made before that point are not replicated.
- `cdc-only` does not start while documents that failed during the backfill are in the dead letter queue.
- After an interruption, `cdc-only` continues from the last saved token. Changes applied after that checkpoint are applied again, not skipped.

## Retry mechanism

1. **Error classification:**
   - Connection errors: network-related issues.
   - Contention errors: lock timeouts, write conflicts, and similar.
   - Other errors.
2. **Exponential backoff with jitter** (`retryConfig.baseDelayMs` up to `retryConfig.maxDelayMs`) to avoid retry storms.
3. **Batch splitting:** with `retryConfig.enableBatchSplitting`, batches that hit contention are split into smaller batches, down to `retryConfig.minBatchSize`.
4. **Per-error handling:**
   - Contention errors: fixed delay before retrying.
   - Duplicate key errors: automatic fallback to upserts.
   - Connection errors: exponential backoff, retrying the full batch.
   - Invalid `_id` type errors: `_id` values are converted to strings (see [`_id` conversion](CONFIGURATION.md#_id-conversion-retryconfigconvertinvalidids)) and the write is retried.
5. **Dead letter queue:** a write that still fails after its retries is recorded in the dead letter queue, and FireSync carries on. `retry-dlq` retries the recorded writes.

## Dry run

`-dry-run` works with `backfill-only` and `cdc-only`. In both, FireSync checks that it can connect to the target and writes nothing to it.

| Mode | What a dry run does |
|---|---|
| `backfill-only` | Counts and samples each source collection, logs a recommended `_id` partitioning strategy, and exits. No documents or indexes are copied, and no state files are written. |
| `cdc-only` | Reads change events from the source, logs read throughput and lag, and discards the events. It runs until you stop it. |

What to know:

- **The compatibility report is a checklist, not a test.** It lists the `_id` types and field names that a real test would try, and the settings that transform them. It does not try them against the target.
- **A `cdc-only` dry run does not write state files or create `.firesync/`.** If the state directory has no resume token, it does not create one or write any state files.
- **A `backfill-only` dry run also logs `Backfill completed successfully`.** Nothing was copied.
- With `capture-resume-token`, a dry run checks that a change stream can be opened and saves nothing.

## Project structure

```text
firesync/
├── cmd/firesync/        # CLI entry point (main.go lifecycle & subcommand dispatch, cli.go flags/validation, rlimit*.go)
├── internal/assess/     # Read-only MongoDB assessment, workload collector, compatibility engine, and lock-free ReportStore (anonymize, capturefile, cli, collector, compat, inspector, mongoclient, reportstore, scanner, simulate)
├── internal/firesyncrules/ # Stdlib-only shared MongoDB CDC version-floor and Firestore reserved-name/composite-_id rules
├── internal/state/      # Shared state directory constants, normalization, creation helpers, and legacy root-state checks
├── legacy/              # Optional legacy assess wrapper modules for MongoDB 3.6-8.0 (mongo36) and 2.6-6.0 (mongo26)
├── pkg/config/          # Config file loading, validation, defaults, and the list of modes
├── pkg/db/              # MongoDB client wrapper (connections, index builds)
├── pkg/assess/          # Public mongo-capture/1.0 schema and inspection/log-parsing API
├── pkg/logger/          # Logging
├── pkg/migration/       # Backfill and replication engine (see below)
├── pkg/telemetry/       # HTTP telemetry (/status) and atomic JSON status file
├── docs/                # User documentation (including ASSESS.md)
├── e2e/                 # End-to-end tests (separate Go module)
└── sample_config.json   # Example with every top-level option
```

Main files in `pkg/migration/`:

| Area | Files |
|---|---|
| Orchestration | `migrator.go` (modes, backfill orchestration, state handling), `migrationstate.go` (initial migration state file) |
| Backfill | `backfill_parallel.go` (work-stealing parallel backfill), `parallel_read.go` (split planning), `backfill_reader.go` (split cursors), `backfill_checkpoint.go`, `backfill_tracker.go`, `backfill_resumption.go` (checkpoints and resume), `bson_compare.go` (BSON ordering), `throttler.go` (write ramp-up) |
| CDC | `client_stream.go` (client-level change streams), `parallel.go` (event distribution, workers, partition tracking), `resumetoken.go` (resume tokens), `prereq_check.go` (source version/topology checks), `utils.go` (partition pipeline helpers) |
| Reliability | `retry.go` (retries, backoff, batch splitting), `dlq.go` (dead letter queue) |
| Data handling | `transform.go` (field and `_id` transformations), `compatibility.go` (dry-run compatibility checks) |
| Observability | `backfill_stats_manager.go`, `incremental_stats_manager.go`, `lag_tracker.go`, `telemetry.go` (see [README_STATS.md](README_STATS.md)) |
