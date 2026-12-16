# Pre-Migration Assessment and Workload Telemetry (`firesync assess`)

`firesync assess` is a read-only, zero-PII subcommand built into FireSync that verifies source MongoDB readiness, collects workload telemetry (storage, indexes, document shapes, operation counters, query plans, oplog retention, and Change Stream metadata), optionally runs Firestore with MongoDB compatibility checks (`--compatibility`), and optionally recommends FireSync migration configuration defaults sized to your VM, source MongoDB capacity, and workload (`--recommend-config`).

Each `firesync assess start` run writes:

1. An auditable workload capture JSON file (`--out`, default `workload_capture.json`) using the `mongo-capture/1.0` schema.
2. An immutable assessment report snapshot (`assess-<YYYYMMDD-HHMMSSz>.json`) into the lock-free local `ReportStore` under `./.firesync/reports/` (configurable with `--state-dir`).

You can review saved reports or audit any capture file offline with `firesync assess status`. Reading or writing assessment reports never acquires or touches `firesync.lock` or active migration checkpoints.

## Privacy and Production Safety

- Zero PII / Zero Business Data: Document field values, query filter literals, and connection credentials are never persisted. Document sampling inspects raw BSON in memory and stores only numeric structural counts (field count, UTF-8 byte lengths, BSON type census, nesting depth, array fanout, and, when `--compatibility` is enabled, anonymous compatibility violation counters).
- Optional Name Anonymization: Pass `--anonymize-names` to deterministically SHA-256 hash database, collection, index, field, replica-set, and host names before anything is written to disk.
- Read-Only by Default: Connects with `readPreference=secondaryPreferred`. Never modifies database configuration unless you explicitly opt in to `--enable-profiler` (which records the prior profiler configuration and restores it automatically on exit or `SIGINT`/`SIGTERM`) or `--probe-writes` (which writes and deletes temporary test documents on the target Firestore database configured in `--config`).
- Strict Feature Gating (`--compatibility` and `--recommend-config`): Compatibility evaluation and extra compatibility inspection run only when `--compatibility` is passed. Source cluster capacity probing (`serverStatus` capacity headroom and best-effort `admin.hostInfo`), local migration host sizing inspection, and migration configuration recommendations run only when `--recommend-config` (or `--config-out` / `--apply-config`) is passed. With both flags omitted, `firesync assess` executes only baseline workload telemetry collection and source prerequisite verification.
- Credential-Safe Config Recommendations: Assessment reports, `--json` output, and `--config-out` starter files never contain real database passwords or host credentials (they emit TLS 1.2+ placeholders and write new starter files with `0600` permissions, refusing to overwrite existing files unless `--overwrite` is passed). In-place updates (`--apply-config --config <path>`) atomically update tunables and monotonic transform flags while preserving existing credentials, custom collection/index mappings, telemetry settings, and transport flags verbatim, and refuse anonymized captures.
- Transport Security (TLS 1.2+ by Default): Enforces `tls.VersionTLS12` minimum on TLS connections and rejects plaintext `mongodb://` URIs and URIs disabling certificate or hostname verification (`tlsInsecure=true`, `tlsAllowInvalidCertificates=true`, `tlsAllowInvalidHostnames=true`) unless `--allow-insecure-transport` (or `"allowInsecureTransport": true` in a `--config` file) is explicitly set for local or debug environments. See the [VPC Networking and Security Guide](NETWORKING_SECURITY.md) for private VPC and TLS setup.
- Strictly Optional Source Scanning: Application source-code scanning (`--source-dir` / `firesync assess scan-source`) is off by default and runs only when explicitly requested.
- Zero Outbound Network Calls: Connects only to the source MongoDB URI you specify (plus the target Firestore database only when `--probe-writes` is explicitly set) and writes only to local disk (`0600` file permissions).

## MongoDB Version Compatibility (Multi-Driver Builds)

MongoDB Go Driver releases drop older server wire protocols over time. To cover MongoDB 2.6 through 9.0+ while keeping modern deployments on the latest driver, FireSync ships three driver builds from the same source tree (all emitting the identical `mongo-capture/1.0` schema):

| Binary | Go Driver | Supported MongoDB Servers | Wire Versions | Build Command |
| :--- | :--- | :--- | :---: | :--- |
| `firesync assess` (default) | `mongo-driver/v2` `v2.10.1` | 4.4 - 9.0+ (recommended) | `9..29` | `cd firesync && go build -o firesync ./cmd/firesync` |
| `firesync-assess-mongo36` | `mongo-driver/v2` `v2.1.0` | 3.6 - 8.0 | `6..25` | `cd firesync/legacy/mongo36 && go build -o ../../firesync-assess-mongo36 .` |
| `firesync-assess-mongo26` | `mongo-driver` `v1.10.6` | 2.6 - 6.0 | `2..17` | `cd firesync/legacy/mongo26 && go build -tags legacy26 -o ../../firesync-assess-mongo26 .` |

Run `firesync assess version` (or `./firesync-assess-mongo36 version` / `./firesync-assess-mongo26 version`) to verify which driver variant is compiled into a binary. All three builds share automatic server-command fallbacks (`hello` to `isMaster`, `$collStats` to `collStats` to `EstimatedDocumentCount`, `$sample` to bounded `Find`, `$currentOp` to `currentOp`, MongoDB 3.6 collection-level Change Stream fallback, legacy `system.profile` fields, and pre-4.4 plain-text `--mongo-log-file` parsing). Sampled profiling (`--enable-profiler`) requires MongoDB 3.6+ and refuses to fall back to unsampled `slowms=0` profiling on older versions to protect production clusters.

Note: `--probe-writes` is supported only in the main `firesync` binary (legacy driver builds remain read-only source-only tools).

## Quick Start

### 1. Fast Compatibility and Prerequisite Check (No Wait)

When `--compatibility` is passed without `--duration`, `firesync assess start` defaults `--duration` to `0s` so it collects cluster metadata, collection/index options, and bounded `$sample` document shapes immediately, evaluates Firestore with MongoDB compatibility rules, and prints the report:

```bash
export MONGO_URI="mongodb+srv://readonly_user:password@cluster.example.mongodb.net/"

./firesync assess start --compatibility --out ./workload_capture.json
```

If you already have a FireSync configuration file (`mongodb_replication_config.json`), pass `--config` to reuse its source `connectionString`, database list, and `fullDocumentMode` automatically without connecting to the target database:

```bash
./firesync assess start \
  --compatibility \
  --config ./mongodb_replication_config.json \
  --out ./workload_capture.json
```

### 2. Collect Production Workload Telemetry (Recommended: 24 Hours to 7 Days)

Export `MONGO_URI` in your shell environment rather than passing `--uri "$MONGO_URI"` on the command line so credentials never appear in process listings (`ps` / `/proc`):

```bash
export MONGO_URI="mongodb+srv://readonly_user:password@cluster.example.mongodb.net/"

./firesync assess start \
  --duration 24h \
  --poll-interval 30s \
  --enable-profiler --profiler-sample-rate 0.02 \
  --anonymize-names --anonymize-salt "replace-with-shared-salt" \
  --checkpoint ./capture.jsonl \
  --out ./workload_capture.json
```

Add `--compatibility` and an explicit `--duration 24h` (and optionally `--source-dir ./path/to/app`) to run continuous telemetry collection and full Firestore compatibility checks in a single pass. Omit `--enable-profiler` for strictly read-only passive collection, or pass `--mongo-log-file ./mongodb.gz` for offline Atlas or `mongod` slow-query logs. For local unencrypted test clusters only, pass `--allow-insecure-transport`.

### 3. View Saved Reports or Audit Captures Offline

```bash
# View the latest saved report from ./.firesync/reports/
./firesync assess status

# List all saved assessment reports
./firesync assess status --list

# Inspect a specific saved report by ID in machine-readable v1 JSON
./firesync --json assess status --report-id assess-20261215-024500z

# Audit a workload capture file offline (add --compatibility to evaluate compatibility offline)
./firesync assess status --input ./workload_capture.json
./firesync assess status --input ./workload_capture.json --compatibility
```

### 4. Recommend Migration Configuration Defaults

Pass `--recommend-config` to size FireSync backfill, CDC, connection pool, ramp-up, retry, index, and data-transform settings for your migration VM, source MongoDB capacity, and observed workload. Like `--compatibility`, omitting `--duration` defaults to `0s` for an immediate metadata and `$sample` recommendation (pass `--duration 24h` or `--expected-write-qps <N>` for peak CDC write-rate sizing):

```bash
# Inspect recommendations and write a new 0600 starter config with placeholder credentials
./firesync assess start \
  --compatibility \
  --recommend-config \
  --config-out ./firesync_config.yaml

# Atomically merge recommended tunables and transform rules into an existing config in place
# (supports both schemaVersion 1 YAML/JSON and legacy JSON; preserves connectionStringFile,
# credentials, custom collection/index mappings, telemetry, and transport settings)
./firesync assess start \
  --compatibility \
  --config ./firesync_config.yaml \
  --apply-config

# Re-size offline against a saved capture for a different target VM or write rate
./firesync assess status \
  --input ./workload_capture.json \
  --recommend-config \
  --target-vcpus 32 \
  --target-memory-gb 256 \
  --expected-write-qps 5000 \
  --source-impact low \
  --config-out ./recommended_n2_highmem_32.yaml
```

### 5. Opt-In Target Firestore Write Probes

To run live write probes against the target Firestore database configured in `--config` (testing `_id` types and edge-case field names by writing and deleting temporary documents), explicitly pass `--probe-writes`:

```bash
./firesync assess start \
  --compatibility \
  --probe-writes \
  --config ./mongodb_replication_config.json
```

`--probe-writes` requires `--config` and never runs unless explicitly requested.

### 6. Dry-Run Simulation (No MongoDB Cluster Required)

```bash
./firesync assess simulate --duration-hours 24 --out ./sample_capture.json
./firesync assess status --input ./sample_capture.json --compatibility --recommend-config
```

### 7. Optional Source Code Operator and Command Inventory

```bash
# Baseline $-operator inventory
./firesync assess scan-source --source-dir ./path/to/app --anonymize-names --out ./source_scan.json

# Extended compatibility scan (includes GridFS and unsupported MongoDB commands/methods)
./firesync assess scan-source --compatibility --source-dir ./path/to/app --anonymize-names --out ./source_scan.json
```

## What `--compatibility` Checks

When `--compatibility` is enabled, `firesync assess` collects additional anonymous metadata and evaluates sampled data against Firestore with MongoDB compatibility (MongoDB 8.0) limits and behaviors:

- Collection options and features: capped collections, time-series collections, views, GridFS (`*.files` / `*.chunks`), schema validators, collection collations, and clustered collections.
- Index compatibility: unsupported/partial index types (`2d`, `hashed`, `wildcard`, Atlas Search, and Atlas Vector syntax adaptation), TTL indexes (behavior differences), partial filter expressions, hidden indexes, index collations, `storageEngine`, `dropDups`, and Firestore index count/field/size limits (`text` and `2dsphere` indexes are supported).
- Document structure and BSON types (from bounded `$sample` inspection):
  - Document size > 16 MiB and nested depth > 20.
  - Unsupported `_id` BSON types (and invalid composite Object `_id` inner fields, nesting, or types), proposing `retryConfig.convertInvalidIds: true` when applicable.
  - Empty field names, field names > 1,500 bytes (and nested field names > 1,000 bytes approaching the limit), field paths > 1,500 bytes, invalid UTF-8 field names, and reserved Firestore field patterns (`__fs_.*__`, `__.{1,3}:.*__`, `__esc.*__`), proposing `dropEmptyFieldNames` and `convertLongFieldNamesInNestedDocs` where applicable.
  - Unsupported BSON values (`JavaScript`, `JavaScriptWithScope`, `Symbol`, `Undefined`, `DBPointer`, and `DBRef`), out-of-range BSON Dates (outside `0001-01-01` to `9999-12-31`), and invalid BSON Regex option flags (outside unique sorted `i, m, s, u, x`).
- Observed commands, options, and operators (from profiler, slow-query logs, `$currentOp`, and optional `--source-dir` scans): unsupported/partial `$`-operators, unsupported MongoDB commands (such as `mapReduce`, `renameCollection`, `reIndex`, `dropDatabase`), and unsupported command options (such as `find.collation`, `find.tailable`, `find.allowDiskUse`, `aggregate.let`, `create.validator`).
- Source migration prerequisites (always checked on `start` and `status`): MongoDB version (`4.0.21+`, `4.2.10+`, `4.4.2+`, `5.0-8.0`, `6.0+` when `fullDocumentMode` is `whenAvailable`/`required`), replica set or sharded cluster topology, oplog retention window (< 24h warning), and `changeStreamPreAndPostImages`.

## Migration Configuration Recommendations (`--recommend-config`)

When `--recommend-config`, `--config-out`, or `--apply-config` is passed on `assess start` or `assess status`, FireSync evaluates:

- Migration host capacity: detects local vCPUs, RAM (respecting Linux cgroup v1/v2 CPU and memory limits inside containers), free disk space, and `RLIMIT_NOFILE` open-file descriptor limits using pure Go standard library probes (recording only numeric capacities and OS/architecture, never hostnames or IPs). Override local values with `--target-vcpus`, `--target-memory-gb`, and `--target-disk-gb` when planning for a different migration VM.
- Source MongoDB capacity and topology: during `assess start --recommend-config`, collects aggregate zero-PII capacity headroom (`serverStatus` connection headroom, WiredTiger cache ceiling, and best-effort `admin.hostInfo` core/RAM counts) strictly in memory and persists it inside `AssessReport` (`ReportStore`) without altering the `mongo-capture/1.0` file schema. Re-sizing a saved report via `assess status --report-id <id>` reuses that recorded source capacity; re-sizing directly from a standalone `workload_capture.json` via `assess status --input <capture.json>` falls back to topology- and node-count-based source caps. Adjust source read/stream aggressiveness with `--source-impact` (`low`, `balanced`, or `high`).
- Workload profile and compatibility signals: database and collection inventory (excluding views, time-series, capped collections, GridFS, and non-simple collations; flagging reserved collection names for rename), heavy-tail effective document size (`max(weightedAvg, 0.5 * P95)`), primary-only write QPS and peak burst rate (or `--expected-write-qps` override), `_id` and field-name transform requirements, and secondary index inventory.

Safety guarantees built into the recommendation engine:

- Memory-bounded concurrency: models FireSync's backfill reader/writer buffers and concurrent multi-database CDC worker channel allocations to prevent out-of-memory failures on smaller VMs.
- Source and file-descriptor caps: bounds backfill read cursors and CDC stream partitions within FireSync's per-pair source connection pool and available source connection headroom, and bounds `targetMaxPoolSize` within the host's `RLIMIT_NOFILE` limit.
- Safe index and transform defaults: serializes `indexConcurrency: 1`, disables `syncAllIndexes` when unique indexes, unsupported indexes, or large databases (>= 1M docs or >= 5 GiB) are present, enables adaptive `backfillRampUp`, and monotonically enables compatibility transforms (`dropEmptyFieldNames`, `convertLongFieldNamesInNestedDocs`, `retryConfig.convertInvalidIds`) when sampled violations exist.
- Strict schema validation: every generated or merged configuration passes FireSync's strict `schemaVersion: 1` YAML/JSON validation (or legacy JSON `DisallowUnknownFields`), telemetry, and TLS 1.2+ transport checks before being written. Generated starter configs emit `schemaVersion: 1` YAML by default (or JSON when `--config-out` ends with `.json`) with `connectionStringFile` placeholders so raw credentials are never written into starter files.

| Flag | Default | Purpose |
| :--- | :--- | :--- |
| `--recommend-config` | `false` | Compute and display recommended FireSync configuration defaults, resource budgets, VM sizing fit, and parameter rationales. |
| `--config-out <path>` | _(empty)_ | Write a new `0600` starter FireSync `schemaVersion: 1` config (YAML by default, or JSON if `<path>` ends with `.json`) with `connectionStringFile` placeholders (implies `--recommend-config`; refuses overwrite unless `--overwrite` is passed). |
| `--apply-config` | `false` | Atomically merge recommended tunables and monotonic transform rules into `--config` in place while preserving its format (v1 YAML/JSON or legacy JSON), `connectionStringFile`/credentials, mappings, telemetry, and transport settings (requires `--config`; refuses anonymized captures; implies `--recommend-config`). |
| `--overwrite` | `false` | Allow `--config-out` to replace an existing file. |
| `--target-vcpus <N>` | _(detected)_ | Override migration VM vCPUs when sizing (requires `--recommend-config`). |
| `--target-memory-gb <GiB>` | _(detected)_ | Override migration VM RAM in GiB when sizing (requires `--recommend-config`). |
| `--target-disk-gb <GiB>` | _(detected)_ | Override free disk headroom in GiB (requires `--recommend-config`). |
| `--expected-write-qps <N>` | _(observed)_ | Override or supply expected peak CDC write ops/sec (useful for instant `--duration 0s` captures; requires `--recommend-config`). |
| `--source-impact <level>` | `balanced` | Source MongoDB aggressiveness: `low` (protect busy production), `balanced`, or `high` (fastest backfill/CDC). |

## Structured JSON Output and Exit Codes

Pass the persistent `--json` flag (for example `./firesync --json assess start ...` or `./firesync --json assess status`) to emit a single machine-readable v1 JSON envelope on stdout while logs stay on stderr:

```json
{
  "schema_version": 1,
  "command": "assess status",
  "status": "ok",
  "data": { ... },
  "error": null,
  "next_actions": [
    "firesync assess status --report-id assess-20261215-024500z --json"
  ]
}
```

Semantic exit codes:

- `0`: Command succeeded.
- `1`: Runtime error (connection failure, permission failure, I/O error, or failed target write probe).
- `2`: CLI usage or configuration error (invalid flags, conflicting options, missing URI/config, or insecure transport rejected).

## Recommended Sampling Windows

| Workload Pattern | Recommended Approach | CLI Pattern |
| :--- | :--- | :--- |
| Fast compatibility or config recommendation audit | Instant metadata + `$sample` check | `--compatibility` or `--recommend-config` (defaults to `--duration 0s`; add `--expected-write-qps` if peak write rate is known) |
| Steady 24/7 OLTP traffic | 24 hours continuous | `--duration 24h --poll-interval 30s` |
| Strong weekday vs. weekend or day/night swings | 7 days continuous with crash-safe checkpointing | `--duration 168h --poll-interval 60s --checkpoint ./week.jsonl` |
| Known peak + off-peak + nightly batch windows | Stratified multi-window captures with `--window-weight-hours` | Run 3 captures (`peak`, `offpeak`, `batch`) whose weights sum to `168` hours/week using the same `--anonymize-salt` |

Avoid sampling only a few minutes of quiet traffic when collecting workload sizing telemetry, as short windows miss nightly ETL jobs, weekly reports, and peak windows. Use `--checkpoint` on long captures so interrupted runs preserve every snapshot collected so far.

## Required MongoDB Privileges

Create a dedicated read-only user with the minimum privileges needed for the options you enable:

- Baseline read-only roles (all deployments): Built-in `readAnyDatabase` and `clusterMonitor` roles on `admin`. Covers database, collection, and index inventory (`listDatabases`, `listCollections`, `listIndexes`, `$indexStats`, `$collStats`, `$listSearchIndexes`), document sampling (`$sample` / `find`), Change Stream bursts, pre-existing `system.profile` reads, `serverStatus`, best-effort `hostInfo` (when `--recommend-config` is enabled), `top`, `$currentOp`, `listShards`, and `getClusterParameter`. On deployments where `hostInfo` is restricted (such as Atlas Shared tiers), `firesync assess` gracefully omits host core/RAM counts and falls back to `serverStatus` headroom.
- Oplog retention inspection (optional, recommended for live migration planning): `read` on `local`, or a custom privilege with `find` on `local.oplog.rs`. Built-in `readAnyDatabase` and `clusterMonitor` exclude `local`; without it, `firesync assess` logs a warning and omits `oplog_window_seconds`.
- Live sampled profiling (`--enable-profiler`, optional on MongoDB 3.6+): A custom role granting `enableProfiler` on each target database (or `dbAdminAnyDatabase`). Without it, `firesync assess` logs a warning and continues in passive mode.

Example self-managed role setup in `mongosh` (omit `enableProfiler` if not using `--enable-profiler`):

```javascript
db.getSiblingDB("admin").createRole({
  role: "firesyncAssessCollector",
  privileges: [
    { resource: { db: "local", collection: "oplog.rs" }, actions: ["find"] },
    { resource: { db: "your_app_db", collection: "" }, actions: ["enableProfiler"] }
  ],
  roles: ["readAnyDatabase", "clusterMonitor"]
});
db.getSiblingDB("admin").createUser({
  user: "firesync_assess_ro",
  pwd: passwordPrompt(),
  roles: [{ role: "firesyncAssessCollector", db: "admin" }]
});
```

### On-Premises vs. MongoDB Atlas Capabilities

| Capability | Self-Managed (On-Prem / VM / K8s) | Atlas Dedicated (M10+) | Atlas Shared (M0/M2/M5) |
| :--- | :--- | :--- | :--- |
| `collStats`, `listIndexes`, `$indexStats`, `$sample` | Supported | Supported | Supported (partial `collStats`) |
| `listCollections` options (`has_pre_and_post_images`, validator, collation, clustered) | Supported | Supported | Supported |
| `local.oplog.rs` retention window (`oplog_window_seconds`) | Supported (with `local` read) | Supported (with `local` read) | Degrades gracefully to `0` |
| Multi-node `serverStatus` fan-out | Supported | Supported (if direct member TCP allowed) | Restricted |
| `top` per-collection activity | Supported | Supported | Restricted |
| Live sampled `system.profile` (`--enable-profiler`) | Supported (auto-restored on exit) | Supported (with `enableProfiler`) | Not supported |
| Offline slow-query logs (`--mongo-log-file`) | Supported (`.log` / `.gz`) | Supported (Atlas `mongodb.gz`) | Not supported |
| Duty-cycled Change Streams | Supported (Replica Set / Sharded) | Supported | Supported |

## Output Schema (`mongo-capture/1.0`)

The generated capture JSON preserves backwards compatibility with `mongo-capture/1.0` and contains:

- `cluster`: Topology type (`standalone`, `replicaset`, `sharded`), MongoDB version, Atlas flag, discovered nodes, scanned databases, `oplog_window_seconds`, and MongoDB 6.0+ `pre_and_post_images_expire_after_seconds`.
- `compatibility_collected` (optional): `true` when collected with `--compatibility` enabled.
- `collections`: `collStats` logical and compressed sizes, `has_pre_and_post_images`, index specifications, `$indexStats` usage counts, `top` per-collection read/write counts, and anonymous per-document `doc_samples` (`BSONShapeMetrics` + `IndexEntrySample`). When `--compatibility` is enabled, also populates additive collection/index option flags (`has_validator`, `has_collation`, `is_clustered`, index `has_collation`, `has_storage_engine`, `has_drop_dups`) and anonymous violation counters (`dbref_hits`, `nested_long_field_name_hits`, `reserved_field_name_hits`, `invalid_composite_id_hits`, `out_of_range_date_hits`, `invalid_regex_option_hits`).
- `snapshots`: Periodic per-node `serverStatus` counter time-series (`opcounters`, `metrics.document`, `metrics.queryExecutor`, `metrics.ttl`, `network.bytesOut`, `uptime`). Note: source capacity headroom collected by `--recommend-config` is stored only in `AssessReport` (`ReportStore`), keeping `mongo-capture/1.0` capture files strictly unchanged.
- `query_profile`: Execution plan breakdown (`IDHACK`, `IXSCAN`, `COLLSCAN`, `TEXT`, `GEO_NEAR`, `count`), bounded anonymous `query_samples`, DML `nMatched`/`nModified`/`nDeleted` counters, observed `$`-operators and commands, and (when `--compatibility` is enabled) allowlisted `command_options_seen`.
- `change_stream_bursts`: Duty-cycled Change Stream event mix (`insert`/`update`/`replace`/`delete`), diff sizes, removed-field shrink counts, transaction event counts, and index-field modification frequencies.
- `change_stream_usage`: Zero-PII summary of existing customer Change Stream consumers (`max_concurrent_consumers`, `uses_default_mode`, `uses_update_lookup`, `uses_historical_pre_post_images`, `namespaces_observed`, `detection_sources`).
- `source_scan` (optional): Raw `$`-operator counts from `--source-dir` when explicitly requested (plus `commands_found` and bounded redacted `sample_location_lists` when `--compatibility` is enabled).
