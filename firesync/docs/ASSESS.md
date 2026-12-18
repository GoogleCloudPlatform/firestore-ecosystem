# Pre-Migration Assessment and Workload Telemetry (`firesync assess`)

`firesync assess` is a read-only, zero-PII subcommand built into FireSync that verifies source MongoDB readiness, collects workload telemetry (storage, indexes, document shapes, operation counters, query plans, oplog retention, and Change Stream metadata), optionally runs Firestore with MongoDB compatibility checks (`--compatibility`), and optionally recommends FireSync migration configuration defaults sized to your VM, source MongoDB capacity, and workload (`--recommend-config`).

Each `firesync assess start` run writes:

1. An auditable workload capture JSON file (`--out`, default `workload_capture.json`) using the `mongo-capture/1.0` schema.
2. A live progress snapshot (`active_run.json`) updated atomically during execution under `./.firesync/reports/` so `firesync assess status` can show current progress %, time remaining, and data collected so far while a long capture is running.
3. An immutable assessment report snapshot (`assess-<YYYYMMDD-HHMMSSz>.json`) into the lock-free local `ReportStore` under `./.firesync/reports/` (configurable with `--state-dir`).

You can monitor an active run, review saved reports, or audit any capture file offline with `firesync assess status`. Reading or writing assessment reports never acquires or touches `firesync.lock` or active migration checkpoints.

## Privacy and Production Safety

- Zero PII / Zero Business Data: Document field values, query filter literals, and connection credentials are never persisted. Document sampling inspects raw BSON in memory and stores only numeric structural counts (field count, UTF-8 byte lengths, BSON type census, nesting depth, array fanout, and, when `--compatibility` is enabled, anonymous compatibility violation counters).
- Optional Name Anonymization: Pass `--anonymize-names` to deterministically SHA-256 hash database, collection, index, field, replica-set, and host names before anything is written to disk.
- Read-Only by Default: Connects with `readPreference=secondaryPreferred`. Never modifies database configuration unless you explicitly opt in to `--enable-profiler` (which records the prior profiler configuration and restores it automatically on exit, `SIGINT`/`SIGTERM`, or the next `firesync assess start` if a prior run crashed).
- Automatic Checkpointing & Additive Resume: Every `firesync assess start` run automatically maintains a crash-safe append-only `.checkpoint.jsonl` sidecar next to `--out` (cleaned up automatically once `--out` is written). Re-running `firesync assess start` with the same `--out` path automatically resumes from an interrupted checkpoint or an existing capture file, subtracts already-captured time from `--duration` (reflected in `firesync assess status` progress % and time remaining), and additively merges snapshots, Change Stream bursts, query profiles, and observed operation counters into the output.
- Strict Feature Gating (`--compatibility`, `--recommend-config`, and `--assess-migration-vm`): Compatibility evaluation and extra compatibility inspection run only when `--compatibility` is passed. Source cluster capacity probing (`serverStatus` capacity headroom and best-effort `admin.hostInfo`) and migration host + config recommendations run only when `--recommend-config` (or `--config-out` / `--assess-migration-vm`) is passed. Local running-VM hardware inspection is off by default and runs only when `--assess-migration-vm` is explicitly passed. With these flags omitted, `firesync assess` executes only baseline workload telemetry collection and source prerequisite verification.
- Credential-Safe Placeholder Config Output: Assessment reports, `--json` output, and `--config-out` placeholder JSON files never contain real database passwords or host credentials (they emit TLS 1.2+ `source_connection` placeholders and write new files with `0600` permissions, refusing to overwrite existing files unless `--overwrite` is passed).
- Transport Security (TLS 1.2+ by Default): Enforces `tls.VersionTLS12` minimum on TLS connections and rejects plaintext `mongodb://` URIs and URIs disabling certificate or hostname verification (`tlsInsecure=true`, `tlsAllowInvalidCertificates=true`, `tlsAllowInvalidHostnames=true`) unless `--allow-insecure-transport` (or `"allowInsecureTransport": true` in a `--config` file) is explicitly set for local or debug environments. See the [VPC Networking and Security Guide](NETWORKING_SECURITY.md) for private VPC and TLS setup.
- Strictly Optional Source Scanning: Application source-code scanning (`--source-dir` / `firesync assess scan-source`) is off by default and runs only when explicitly requested.
- Zero Outbound Network Calls: Connects only to the source MongoDB URI you specify and writes only to local disk (`0600` file permissions).

## MongoDB Version Compatibility (Multi-Driver Builds)

MongoDB Go Driver releases drop older server wire protocols over time. To cover MongoDB 2.6 through 9.0+ while keeping modern deployments on the latest driver, FireSync ships three driver builds from the same source tree (all emitting the identical `mongo-capture/1.0` schema):

| Binary | Go Driver | Supported MongoDB Servers | Wire Versions | Build Command |
| :--- | :--- | :--- | :---: | :--- |
| `firesync assess` (default) | `mongo-driver/v2` `v2.10.1` | 4.4 - 9.0+ (recommended) | `9..29` | `cd firesync && go build -o firesync ./cmd/firesync` |
| `firesync-assess-mongo36` | `mongo-driver/v2` `v2.1.0` | 3.6 - 8.0 | `6..25` | `cd firesync/legacy/mongo36 && go build -o ../../firesync-assess-mongo36 .` |
| `firesync-assess-mongo26` | `mongo-driver` `v1.10.6` | 2.6 - 6.0 | `2..17` | `cd firesync/legacy/mongo26 && go build -tags legacy26 -o ../../firesync-assess-mongo26 .` |

Run `firesync assess version` (or `./firesync-assess-mongo36 version` / `./firesync-assess-mongo26 version`) to verify which driver variant is compiled into a binary. All three builds share automatic server-command fallbacks (`hello` to `isMaster`, `$collStats` to `collStats` to `EstimatedDocumentCount`, `$sample` to bounded `Find`, `$currentOp` to `currentOp`, MongoDB 3.6 collection-level Change Stream fallback, legacy `system.profile` fields, and pre-4.4 plain-text `--mongo-log-file` parsing). Sampled profiling (`--enable-profiler`) requires MongoDB 3.6+ and refuses to fall back to unsampled `slowms=0` profiling on older versions to protect production clusters.

## Quick Start

### 1. Fast Compatibility and Prerequisite Check (No Wait)

When `--compatibility` is passed without `--duration`, `firesync assess start` defaults `--duration` to `0s` so it collects cluster metadata, collection/index options, and bounded `$sample` document shapes immediately, evaluates Firestore with MongoDB compatibility rules, and prints the report:

```bash
export MONGO_URI="mongodb+srv://readonly_user:password@cluster.example.mongodb.net/"

./firesync assess start --compatibility --out ./workload_capture.json
```

If you prefer a config file instead of CLI flags, pass `--config` with a dedicated JSON `assess_config.json` (which uses a shared `source_connection` block or `source_connection_file`), a standalone `source_connection.json`, or an existing FireSync migrate JSON config (`mongodb_replication_config.json`, reading only its source connection and database list without connecting to the target database):

```json
{
  "source_connection_file": "./source_connection.json",
  "databases": ["shop"],
  "duration": "24h",
  "poll_interval": "30s",
  "compatibility": true,
  "anonymize_names": true,
  "out": "./workload_capture.json",
  "recommend_config": {
    "enabled": true,
    "source_impact": "balanced",
    "config_out": "./recommended_config.json"
  }
}
```

```bash
./firesync assess start --config ./assess_config.json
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
# Inspect recommendations and write a 0600 placeholder JSON file with source_connection placeholders
./firesync assess start \
  --compatibility \
  --recommend-config \
  --config-out ./recommended_config.json

# Tune offline against a saved capture for the current migration VM (opt-in local VM assessment)
./firesync assess status \
  --input ./workload_capture.json \
  --assess-migration-vm \
  --expected-write-qps 5000 \
  --source-impact low \
  --config-out ./recommended_for_this_vm.json
```

### 5. Dry-Run Simulation (No MongoDB Cluster Required)

```bash
./firesync assess dry-run --duration-hours 24 --out ./sample_capture.json
./firesync assess status --input ./sample_capture.json --compatibility --recommend-config
```

### 6. Optional Source Code Operator and Command Inventory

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

When `--recommend-config`, `--assess-migration-vm`, or `--config-out` is passed on `assess start` or `assess status`, FireSync evaluates:

- Recommended migration host to provision (default): recommends a migration VM tier (vCPUs, RAM, disk headroom, and example GCE machine type) sized to the MongoDB workload, source MongoDB host capacity, and connection/impact headroom — without inspecting the machine where `firesync assess` happens to be running — and tunes migration parameters for that recommended host.
- Optional migration VM assessment (`--assess-migration-vm`): if you choose to run FireSync on an existing or differently sized VM instead of provisioning the recommended host, pass `--assess-migration-vm` on that migration VM to inspect its vCPUs, RAM (respecting Linux cgroup v1/v2 limits), free disk space, and `RLIMIT_NOFILE` limits (recording only numeric capacities and OS/architecture, never hostnames or IPs) and tune the migration config specifically to that VM.
- Source MongoDB capacity and topology: during `assess start --recommend-config`, collects aggregate zero-PII capacity headroom (`serverStatus` connection headroom, WiredTiger cache ceiling, and best-effort `admin.hostInfo` core/RAM counts) strictly in memory and persists it inside `AssessReport` (`ReportStore`) without altering the `mongo-capture/1.0` file schema. Re-sizing a saved report via `assess status --report-id <id>` reuses that recorded source capacity; re-sizing directly from a standalone `workload_capture.json` via `assess status --input <capture.json>` falls back to topology- and node-count-based source caps. Adjust source read/stream aggressiveness with `--source-impact` (`low`, `balanced`, or `high`).
- Workload profile and compatibility signals: database and collection inventory (excluding views, time-series, capped collections, GridFS, and non-simple collations; flagging reserved collection names for rename), heavy-tail effective document size (`max(weightedAvg, 0.5 * P95)`), primary-only write QPS and peak burst rate (or `--expected-write-qps` override), `_id` and field-name transform requirements, and secondary index inventory.

Safety guarantees built into the recommendation engine:

- Memory-bounded concurrency: models FireSync's backfill reader/writer buffers and concurrent multi-database CDC worker channel allocations to prevent out-of-memory failures on smaller VMs.
- Source and file-descriptor caps: bounds backfill read cursors and CDC stream partitions within FireSync's per-pair source connection pool and available source connection headroom, and bounds `targetMaxPoolSize` within the host's `RLIMIT_NOFILE` limit.
- Safe index and transform defaults: serializes `indexConcurrency: 1`, disables `syncAllIndexes` when unique indexes, unsupported indexes, or large databases (>= 1M docs or >= 5 GiB) are present, enables adaptive `backfillRampUp`, and monotonically enables compatibility transforms (`dropEmptyFieldNames`, `convertLongFieldNamesInNestedDocs`, `retryConfig.convertInvalidIds`) when sampled violations exist.
- Placeholder JSON output: `--config-out` writes a temporary `0600` placeholder JSON file (`"schema_status": "placeholder"`) containing a shared `source_connection` placeholder and computed sizing parameters until the finalized FireSync migration config schema is locked.

| Flag | Default | Purpose |
| :--- | :--- | :--- |
| `--recommend-config` | `false` | Recommend a migration host size to provision based on MongoDB workload, host size, and headroom, plus tuned FireSync configuration defaults and parameter rationales (does not inspect the local running VM). |
| `--assess-migration-vm` | `false` | Opt-in: inspect the current running VM (vCPUs, RAM, disk, `RLIMIT_NOFILE`) and tune recommended migration parameters to this VM instead of the recommended host to provision (implies `--recommend-config`). |
| `--config-out <path>` | _(empty)_ | Write a `0600` placeholder JSON file containing recommended sizing parameters and a shared `source_connection` placeholder (implies `--recommend-config`; refuses overwrite unless `--overwrite` is passed). |
| `--overwrite` | `false` | Allow `--config-out` to replace an existing file. |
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
- `1`: Runtime error (connection failure, permission failure, or I/O error).
- `2`: CLI usage or configuration error (invalid flags, conflicting options, missing URI/config, or insecure transport rejected).

## Recommended Sampling Windows

| Workload Pattern | Recommended Approach | CLI Pattern |
| :--- | :--- | :--- |
| Fast compatibility or config recommendation audit | Instant metadata + `$sample` check | `--compatibility` or `--recommend-config` (defaults to `--duration 0s`; add `--expected-write-qps` if peak write rate is known) |
| Steady 24/7 OLTP traffic | 24 hours continuous | `--duration 24h --poll-interval 30s` |
| Strong weekday vs. weekend or day/night swings | 7 days continuous with automatic crash-safe checkpointing | `--duration 168h --poll-interval 60s --out ./week.json` |
| Known peak + off-peak + nightly batch windows | Stratified multi-window captures with `--window-weight-hours` | Run 3 captures (`peak`, `offpeak`, `batch`) whose weights sum to `168` hours/week using the same `--anonymize-salt` |

Avoid sampling only a few minutes of quiet traffic when collecting workload sizing telemetry, as short windows miss nightly ETL jobs, weekly reports, and peak windows. Automatic checkpointing preserves every snapshot collected so far if a long run is interrupted; re-run `firesync assess start` with the same `--out` path to resume additively.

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
