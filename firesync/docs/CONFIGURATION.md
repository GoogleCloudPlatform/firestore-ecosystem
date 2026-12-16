# FireSync Configuration Reference

FireSync supports both the **v1 configuration schema (`schemaVersion: 1`, YAML or JSON)** and **legacy unversioned JSON** (`mongodb_replication_config.json`). By default `-config` looks for `mongodb_replication_config.json` in the current directory; pass `-config=<path>` (for example `-config=firesync_config.yaml`) to point to a v1 YAML/JSON or legacy JSON file.

- **Schema version dispatch:** FireSync inspects `schemaVersion` first. Files with `schemaVersion: 1` decode strictly via the structured v1 schema (separating the immutable `schema` contract from mutable runtime tuning blocks; see `sample_config.yaml` and `schemas/firesync-config.v1.schema.json`). Unversioned JSON files continue to decode through the legacy flat schema for backwards compatibility.
- **Credential files (`connectionStringFile`):** In `schemaVersion: 1`, `source` and `target` accept mutually exclusive `connectionStringFile` (recommended `0600` file path for secret rotation) or `connectionString` (local dev only).
- **Strict parsing:** unknown or misspelled keys stop FireSync at startup (`KnownFields` for v1 YAML/JSON; `DisallowUnknownFields` for legacy JSON).
- **Defaults:** omitted settings use the defaults listed below. For numeric settings, `0` or a negative value also falls back to the default.
- **Transport security:** FireSync requires TLS 1.2+ (`tls=true`, `ssl=true`, or `mongodb+srv://` without `tls=false`) and rejects plaintext or certificate/hostname-skipping URIs by default. For unencrypted local development or test instances, set `allowInsecureTransport: true` or pass `-allow-insecure-transport`.
- **Command-line overrides:** `-log-level` and `-log-file` override `logging.level` and `logging.file`; `-full-document-mode` overrides `cdc.fullDocumentMode` / `fullDocumentMode`; `-allow-insecure-transport` overrides `allowInsecureTransport`; `-telemetry-addr`, `-telemetry-allow-non-loopback`, and `-metrics-file` override the corresponding `telemetry.*` settings (see [Telemetry](#telemetry)). Run `./firesync -help` for all flags.

## Recommended v1 YAML Example (`schemaVersion: 1`)

See [`sample_config.yaml`](../sample_config.yaml) for a full commented v1 template, or generate a workload-sized starter YAML with `./firesync assess start --recommend-config --config-out ./firesync_config.yaml`.

```yaml
$schema: ./schemas/firesync-config.v1.schema.json
schemaVersion: 1
schema:
  stateDir: ./.firesync
  databasePairs:
    - source:
        connectionStringFile: /run/secrets/source_mongo_uri
        database: orders
      target:
        connectionStringFile: /run/secrets/target_firestore_uri
        database: orders-db
        onDuplicate: upsert
      collections:
        exclude:
          - tmp_exports
```

In `schemaVersion: 1`:
- `schema.stateDir` defaults to `./.firesync` and stores the process lock, checkpoints, initial migration state, and DLQ files for that run. GCS paths (`gs://...`) are rejected until GCS state persistence is implemented.
- `indexes.include[].buildTiming` supports `beforeBackfill` (built before document copy), `afterBackfill` (built after document copy completes), and `manual` (skipped during migration).
- Reserved v1 schema knobs that are not yet implemented at runtime (`target.onDuplicate` values `skip`/`dlq`, `backfill.runner: dataflow`, `verify.enabled: true`, `transforms.documentId.preserveOriginalField`/`oversized`/`reserved`, `unsupportedType.action: hash_sha256`, custom prefixes/max lengths, and `fail` transform actions) fail fast at startup rather than silently no-oping.

## Legacy JSON Examples

### Migrate a whole database

When `collections` is omitted, FireSync detects every collection in the source database and copies each one to a collection with the same name in the target.

```json
{
  "databasePairs": [
    {
      "source": {
        "connectionString": "mongodb://localhost:27017/?replicaSet=rs0",
        "database": "source_db"
      },
      "target": {
        "connectionString": "<FIRESTORE_CONNECTION_STRING>",
        "database": "<FIRESTORE_DATABASE_ID>"
      }
    }
  ],
  "saveThreshold": 1000,
  "checkpointIntervalMinutes": 5,
  "flushIntervalMs": 500
}
```

### More examples

Each example below is a complete config file. Click one to expand it.

<details>
<summary>Use upserts for every collection</summary>

Set `upsertMode` on the target to use upserts for all collections in that database, including auto-detected ones.

```json
{
  "databasePairs": [
    {
      "source": {
        "connectionString": "mongodb://localhost:27017/?replicaSet=rs0",
        "database": "source_db"
      },
      "target": {
        "connectionString": "<FIRESTORE_CONNECTION_STRING>",
        "database": "<FIRESTORE_DATABASE_ID>",
        "upsertMode": true
      }
    }
  ]
}
```

</details>

<details>
<summary>Migrate or rename specific collections</summary>

```json
{
  "databasePairs": [
    {
      "source": {
        "connectionString": "mongodb://localhost:27017/?replicaSet=rs0",
        "database": "source_db"
      },
      "target": {
        "connectionString": "<FIRESTORE_CONNECTION_STRING>",
        "database": "<FIRESTORE_DATABASE_ID>",
        "collections": [
          {
            "sourceCollection": "source_collection",
            "targetCollection": "target_collection",
            "upsertMode": true
          }
        ]
      }
    }
  ]
}
```

</details>

<details>
<summary>Sync selected indexes</summary>

```json
{
  "databasePairs": [
    {
      "source": {
        "connectionString": "mongodb://localhost:27017/?replicaSet=rs0",
        "database": "source_db"
      },
      "target": {
        "connectionString": "<FIRESTORE_CONNECTION_STRING>",
        "database": "<FIRESTORE_DATABASE_ID>",
        "collections": [
          { "sourceCollection": "users", "targetCollection": "app_users" }
        ],
        "indexes": [
          { "sourceCollection": "users", "indexNames": ["email_1", "created_at_-1"] },
          { "sourceCollection": "orders", "indexNames": ["user_id_1", "status_1_created_at_-1"] }
        ]
      }
    }
  ]
}
```

- `email_1` and `created_at_-1` from `users` are created on `app_users`, following the collection mapping.
- `user_id_1` and `status_1_created_at_-1` from `orders` are created on `orders`, because there is no mapping for it.

</details>

<details>
<summary>Sync indexes only (no data)</summary>

Use this to pre-create indexes before a migration, or to check which indexes the target accepts. FireSync syncs the indexes and exits; it copies no data and starts no change stream.

```json
{
  "databasePairs": [
    {
      "source": {
        "connectionString": "mongodb://localhost:27017/?replicaSet=rs0",
        "database": "source_db"
      },
      "target": {
        "connectionString": "<FIRESTORE_CONNECTION_STRING>",
        "database": "<FIRESTORE_DATABASE_ID>",
        "syncAllIndexes": true,
        "indexOnly": true
      }
    }
  ],
  "indexConcurrency": 1
}
```

Run it with `./firesync -mode=backfill-only`.

</details>

A complete file that sets every top-level option is in [`sample_config.json`](../sample_config.json). Note that it sets `"indexOnly": true`, so remove that line before using it for a data migration.

## Database pairs

`databasePairs` is a required array. Each entry copies one source database to one target database.

| Key | Required | Default | Description |
|---|---|---|---|
| `source.connectionString` | Yes | — | MongoDB connection string for the source. Must use TLS 1.2+ unless `allowInsecureTransport` / `-allow-insecure-transport` is set. The source must be a replica set or sharded cluster (`mongos`). |
| `source.database` | Yes | — | Source database name. |
| `source.replicationMethod` | No | `"changestream"` | Only `"changestream"` is supported. Any other value is rejected at startup. |
| `target.connectionString` | Yes | — | Connection string for the target Firestore with MongoDB compatibility database. Must use TLS 1.2+ unless `allowInsecureTransport` / `-allow-insecure-transport` is set. |
| `target.database` | Yes | — | Target database name: the Firestore database ID. |
| `target.upsertMode` | No | `false` | Use upserts instead of inserts for every collection in this target, including auto-detected ones. When `true`, it turns on upserts for all collections; a collection-level `false` does not turn it off. |
| `target.collections` | No | all collections | List of collections to migrate. If omitted, every source collection is migrated under the same name. |
| `target.collections[].sourceCollection` | Yes (per entry) | — | Source collection name. |
| `target.collections[].targetCollection` | Yes (per entry) | — | Target collection name. Can differ from the source name to rename the collection. |
| `target.collections[].upsertMode` | No | `false` | Use upserts instead of inserts for this collection. |
| `target.syncAllIndexes` | No | `false` | See [Index synchronization](#index-synchronization). |
| `target.indexOnly` | No | `false` | See [Index synchronization](#index-synchronization). |
| `target.indexes` | No | — | See [Index synchronization](#index-synchronization). |

## Checkpointing

FireSync saves its progress to files in the working directory so it can resume after an interruption. A checkpoint is saved when **either** condition is met, whichever comes first.

| Key | Default | Description |
|---|---|---|
| `saveThreshold` | `100` | Save a checkpoint after this many acknowledged writes. During CDC this counts change events (resume token). During backfill it counts written batches (`backfillCheckpoint-*.json`). |
| `checkpointIntervalMinutes` | `5` | Save a checkpoint at least this often, in minutes, regardless of `saveThreshold`. Lower values mean less work is repeated after a crash. |

## Initial backfill

These settings apply to the one-time copy of existing data in `backfill-only` mode.

| Key | Default | Description |
|---|---|---|
| `concurrentCollections` | `4` | Number of collections copied at the same time. Many small collections: try `8`–`16`. A few large collections: `2`–`4`. Higher values use more memory. |
| `initialReadBatchSize` | `8192` | Documents read from the source per cursor batch. |
| `initialWriteBatchSize` | `128` | Documents written to the target per bulk write. |
| `initialChannelBufferSize` | `10` | Number of batches buffered between the reader and the writers. |
| `initialMigrationWorkers` | `5` | Writer goroutines per collection for collections that are **not** read in parallel (see below). CPU-bound: about the number of cores. I/O-bound: can be higher. |

## Parallel backfill for large collections

Large collections can be split into `_id` ranges and read by several cursors at once. See [ARCHITECTURE.md](ARCHITECTURE.md#large-collections) for how splits are computed.

| Key | Default | Description |
|---|---|---|
| `parallelReadsEnabled` | `false` | Enable parallel reads. A collection is read in parallel only when this is `true` **and** it has at least `minDocsForParallelReads` documents. Most production configs set this to `true`. |
| `minDocsForParallelReads` | `50000` | Minimum collection size, in documents, for parallel reads. |
| `maxReadPartitions` | `8` | Maximum number of concurrent reader cursors per collection. Typically `8`–`64`, depending on how much read load the source can take. |
| `maxBackfillSplits` | `maxReadPartitions * 16` | Maximum number of `_id` range splits per collection. Readers pick up the next unstarted split as soon as they finish one, so more splits even out skewed data. Raise it if a few splits finish much later than the rest. |
| `minDocsPerPartition` | `10000` | Minimum number of documents per split. |
| `sampleSize` | `1000` | Number of documents sampled to choose split boundaries. |
| `workersPerPartition` | `3` | Shared writer goroutines per reader. Total writers per collection = `maxReadPartitions * workersPerPartition`. Raise it when target writes are the bottleneck. |
| `idTypeForPartition` | `"auto"` | Legacy/diagnostic hint: `"auto"`, `"mixed"`, `"objectid"`, or `"numeric"`. Parallel backfill detects `_id` types automatically; `-dry-run` uses this value when reporting sampling diagnostics. |

## Backfill write ramp-up

`backfillRampUp` limits write QPS at the start of the backfill so the target has time to scale up before taking full load.

| Key | Default | Description |
|---|---|---|
| `backfillRampUp.enabled` | `false` | Turn on write throttling during backfill. |
| `backfillRampUp.strategy` | `"static"` | `"static"`: the limit grows linearly with time (`startQps + rampRatePerMin × minutes elapsed`). `"adaptive"`: on each update the limit grows by `rampRatePerMin` (twice as fast while average write latency is under 1s), holds while latency is between 10s and 50s, and drops by 10% (never below `startQps`) when writes fail or latency exceeds 50s. |
| `backfillRampUp.startQps` | `0` | Starting write QPS limit. |
| `backfillRampUp.rampRatePerMin` | `10000` | How much the limit grows per minute. The default reaches 100K QPS after 10 minutes. |
| `backfillRampUp.updateIntervalMs` | `1000` | How often the limit is recalculated, in milliseconds. |
| `backfillRampUp.useStaggeredWorkers` | `false` | Alternative to QPS throttling: when `true`, the QPS limiter is **not** used. Instead, writer startup is delayed by `workerDelayMs` per worker. Applies only to collections that are not read in parallel. |
| `backfillRampUp.workerDelayMs` | `0` | Delay between starting each writer, in milliseconds, when `useStaggeredWorkers` is `true`. |

> [!NOTE]
> With either strategy, throttling switches off for the rest of the backfill once the limit reaches 100K QPS.

## CDC (change streams)

These settings apply to continuous replication in `cdc-only` mode.

| Key | Default | Description |
|---|---|---|
| `incrementalStreamPartitions` | `1` | Number of parallel change streams opened on the source. Each one receives a separate set of documents based on a hash of `_id`. Raise it when replication lag keeps growing and the source can serve more change streams; it can be changed between restarts without losing data. |
| `incrementalReadBatchSize` | `8192` | Change events read per batch. |
| `incrementalWorkerCount` | number of CPU cores | Worker goroutines that group and write change events. Events for the same `_id` always go to the same worker, in order. |
| `incrementalWriteBatchSize` | `128` | Maximum number of operations per write group. |
| `flushIntervalMs` | `500` | Write a partially filled group after this many milliseconds. |
| `incrementalIncomingQueueSize` | `8192` | Buffer size, in events, for each worker's incoming event queue. |
| `incrementalProcessingQueueSize` | `4096` | Buffer size, in groups, for each worker's write queue. Small values (e.g. `2` or `4`) apply backpressure and keep memory and queue latency low when target writes are slow. |
| `groupOpsByDistinctId` | `false` | Group operations by distinct document `_id` instead of by operation type. |
| `forceOrderedOperations` | `false` | Use ordered bulk writes for all operation types. By default, inserts and deletes use unordered writes for speed; updates and replaces are always ordered. |
| `fullDocumentMode` | `"updateLookup"` | Change stream full-document mode for update events: `"updateLookup"`, `"whenAvailable"`, `"required"`, or `"default"`. `"whenAvailable"` and `"required"` need MongoDB 6.0+ with `changeStreamPreAndPostImages` enabled on the collection. Overridden by `-full-document-mode`. |
| `statsIntervalMinutes` | `5` | How often backfill and replication statistics are logged, in minutes. See [README_STATS.md](README_STATS.md). |

## Target connection pool

| Key | Default | Description |
|---|---|---|
| `targetMinPoolSize` | `128` | Minimum number of connections to the target. |
| `targetMaxPoolSize` | `256` | Maximum number of connections to the target. If set below `targetMinPoolSize`, it is raised to match. Size it to at least `concurrentCollections × maxReadPartitions × workersPerPartition`. |
| `targetMaxConnIdleSeconds` | `0` (driver default) | Close target connections that are idle for longer than this many seconds. `0` leaves the MongoDB driver default in place. |

## Index synchronization

| Key | Default | Description |
|---|---|---|
| `target.syncAllIndexes` | `false` | Copy every index (except `_id_`) from each source collection to its target collection. |
| `target.indexes` | — | Copy only the listed indexes. Each entry has `sourceCollection` and `indexNames` (FireSync reads the full definitions from the source). |
| `target.indexOnly` | `false` | Only sync indexes, then exit. No data is copied and no change stream is started. Requires `syncAllIndexes: true` or an `indexes` list. |
| `indexConcurrency` | `1` | Maximum number of index builds running at once. Keep `1` for Firestore, to avoid contention between builds. |

How index sync behaves:

- Indexes are created by `backfill-only`, **before** it copies data. `cdc-only` does not sync indexes.
- Target collection names follow the `collections` mapping. Without a mapping, the source name is used.
- Indexes that already exist on the target are skipped. Extra indexes on the target are left untouched.
- Compound index field order is preserved (`{a:1, b:1}` stays different from `{b:1, a:1}`).
- TTL indexes (`expireAfterSeconds`) are supported whatever numeric type the source returns.
- Builds run asynchronously on a dedicated connection with no socket timeout, so long builds are not cut off.
- Failed index builds do not stop the migration. They are logged as warnings, and a summary (collection, index, error) is printed once all builds finish.

## Retry

| Key | Default | Description |
|---|---|---|
| `retryConfig.maxRetries` | `5` | Maximum number of retries per failed write. |
| `retryConfig.baseDelayMs` | `100` | Initial backoff delay, in milliseconds. Delays grow exponentially, with jitter. |
| `retryConfig.maxDelayMs` | `5000` | Maximum backoff delay, in milliseconds. |
| `retryConfig.enableBatchSplitting` | `false` | Split batches into smaller ones when writes fail due to contention. Most production configs set this to `true`. |
| `retryConfig.minBatchSize` | `10` | Smallest batch size reached by splitting. |
| `retryConfig.convertInvalidIds` | `true` | Convert `_id` values that the target does not support into strings. See below. Currently always on: setting it to `false` has no effect. |

## Field and `_id` transformations

| Key | Default | Description |
|---|---|---|
| `dropEmptyFieldNames` | `false` | Remove fields whose name is an empty string (`""`). |
| `convertLongFieldNamesInNestedDocs` | `false` | Turn nested documents that contain a field name longer than 1,000 characters into a JSON string. |

Examples:

| Setting | Source | Target |
|---|---|---|
| `dropEmptyFieldNames` | `{ "_id": "test", "": "empty-val", "name": "user" }` | `{ "_id": "test", "name": "user" }` |
| `convertLongFieldNamesInNestedDocs` | `{ "nested": { "<1001-char key>": "value" } }` | `{ "nested": "{\"<1001-char key>\":\"value\"}" }` |

### `_id` conversion (`retryConfig.convertInvalidIds`)

- **Kept as-is:** `ObjectId`, `string`, `int`, `int32`, `int64`, `float32`, `float64`, `bool`, and binary.
- **Converted to type-prefixed strings:** `datetime` (`_converted:datetime:`), `timestamp` (`_converted:timestamp:`), `decimal128` (`_converted:decimal128:`), `array` (`_converted:array:`), and embedded `document` (`_converted:document:`).
- Unsupported `_id` values are converted before writing, in every mode. Each conversion is logged with the database, collection, and document ID.

| Source `_id` | Target `_id` |
|---|---|
| `[1, 2]` (array) | `"_converted:array:[1,2]"` |
| `{ "region": "us", "id": 42 }` (document) | `"_converted:document:{\"region\":\"us\",\"id\":42}"` (field order preserved) |

## Telemetry

Telemetry is disabled by default (zero open sockets and zero status files written). See [Telemetry & Statistics Guide](README_STATS.md#3-real-time-queryable-telemetry) for the `GET /status` JSON schema, atomic `-metrics-file` semantics, and `curl`/`jq` operational recipes.

| Key | CLI Flag | Type | Default | Description |
|---|---|---|---|---|
| `telemetry.httpAddr` | `-telemetry-addr` | `string` | `""` (off) | TCP `host:port` for the HTTP server serving `/status` (for example `127.0.0.1:9090`, `127.0.0.1:0`, `localhost:9090`, `[::1]:9090`, `[::ffff:127.0.0.1]:9090`). |
| `telemetry.allowNonLoopback` | `-telemetry-allow-non-loopback` | `bool` | `false` | Explicit opt-in required to bind non-loopback hosts (`0.0.0.0`, `[::]`, empty host `:9090` / `:0`, LAN IPs, non-`localhost` hostnames). |
| `telemetry.metricsFile` | `-metrics-file` | `string` | `""` (off) | Local file path for atomic `1s` JSON status snapshots (plus an immediate `STARTING` snapshot on startup and a terminal snapshot on exit, interrupt, or error). |

### Loopback security model and listen address rules

- **Always required (`host:port`):** Non-empty addresses must contain zero whitespace (` `, `\t`, `\r`, `\n`) and a numeric port in `[0, 65535]`. Strings like `127.0.0.1`, `127.0.0.1:`, `127.0.0.1:abc`, `127.0.0.1:-1`, `127.0.0.1:+9090`, `127.0.0.1:65536`, or whitespace-padded addresses are rejected even when `allowNonLoopback` is `true`.
- **Loopback hosts allowed by default:** `localhost` (case-insensitive) and any IP where `net.ParseIP(host).IsLoopback()` is `true` (`127.0.0.0/8`, `::1`, and `[::ffff:127.0.0.1]`). Loopback ephemeral port `0` requires an explicit loopback host (`127.0.0.1:0`, `localhost:0`, or `[::1]:0`).
- **Rejected unless `allowNonLoopback` is `true`:** Bare `:0` or `:9090` (empty host), wildcards (`0.0.0.0:9090`, `0.0.0.0:0`, `[::]:9090`), LAN/public IPs (`192.168.1.5:9090`, `[2001:db8::1]:9090`), and non-`localhost` hostnames (`example.com:9090`).

### Validation and CLI override precedence

FireSync validates telemetry settings fail-fast before opening any MongoDB or Firestore connections in three ordered steps:

1. **Step 1 — CLI parsing (`parseCLI`):** Validates `-telemetry-addr` syntax and port unconditionally (deferring the loopback host check unless `-telemetry-allow-non-loopback=false` was explicitly passed on the CLI) and rejects whitespace-only `-metrics-file`.
2. **Step 2 — Strict per-file config validation (`config.LoadConfig`):** Enforces `DisallowUnknownFields()` (rejecting any unrecognized key under `"telemetry"`), rejects whitespace-only `telemetry.metricsFile`, and validates non-empty `telemetry.httpAddr` against `telemetry.allowNonLoopback` **before CLI merge**. Passing `-telemetry-allow-non-loopback` on the CLI **cannot rescue** a config file that sets `"httpAddr": "0.0.0.0:9090"` without `"allowNonLoopback": true`.
3. **Step 3 — Post-merge validation (`mergeTelemetryConfig` + `TelemetryConfig.Validate`):** Merges CLI flags over config values, then validates the effective `(httpAddr, allowNonLoopback)` pair and `metricsFile`:
   - `-telemetry-addr` and `-metrics-file` override the config file only when non-empty (omitting them or passing `""` preserves the config value).
   - `-telemetry-allow-non-loopback` overrides the config file whenever explicitly passed on the CLI, including `-telemetry-allow-non-loopback=false` overriding `"allowNonLoopback": true`.

```json
{
  "telemetry": {
    "httpAddr": "127.0.0.1:9090",
    "allowNonLoopback": false,
    "metricsFile": "/tmp/firesync-metrics.json"
  }
}
```

<details>
<summary>Complete config example with loopback HTTP telemetry and status file</summary>

```json
{
  "databasePairs": [
    {
      "source": {
        "connectionString": "mongodb://localhost:27017/?replicaSet=rs0",
        "database": "source_db"
      },
      "target": {
        "connectionString": "<FIRESTORE_CONNECTION_STRING>",
        "database": "<FIRESTORE_DATABASE_ID>"
      }
    }
  ],
  "telemetry": {
    "httpAddr": "127.0.0.1:9090",
    "allowNonLoopback": false,
    "metricsFile": "/tmp/firesync-metrics.json"
  }
}
```

</details>

## Transport security (`allowInsecureTransport`)

By default, FireSync enforces TLS 1.2+ on all database connections and refuses to start if any `source.connectionString` or `target.connectionString` uses plaintext (`mongodb://` without `tls=true` / `ssl=true`, or `mongodb+srv://` with `tls=false` / `ssl=false`) or disables certificate/hostname verification (`tlsInsecure=true`, `sslInsecure=true`, `tlsAllowInvalidCertificates=true`, `tlsAllowInvalidHostnames=true`).

| Key | CLI Flag | Type | Default | Description |
|---|---|---|---|---|
| `allowInsecureTransport` | `-allow-insecure-transport` | `bool` | `false` | Explicit opt-in for unencrypted or weakened-TLS local/debug database URIs. Logs a startup `WARNING` for every insecure endpoint; never use in production. |
