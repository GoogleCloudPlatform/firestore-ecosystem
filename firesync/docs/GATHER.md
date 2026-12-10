# Workload Telemetry Gathering (`firesync gather`)

`firesync gather` is a read-only, zero-PII subcommand built into FireSync that collects MongoDB storage, index, document structural shape, operation counter, query-plan, oplog retention, and Change Stream telemetry from self-managed (On-Premises / VM / Kubernetes) or MongoDB Atlas clusters.

It writes a self-contained, auditable JSON file (`workload_capture.json`) that you can audit locally with `firesync gather inspect` before sharing for migration sizing and architecture planning.

## Privacy and Production Safety

- **Zero PII / Zero Business Data**: Document field values, query filter literals, and connection credentials are never persisted. Document sampling inspects raw BSON in memory and stores only numeric structural counts (field count, UTF-8 byte lengths, BSON type census, nesting depth, and array fanout).
- **Optional Name Anonymization**: Pass `--anonymize-names` to deterministically SHA-256 hash database, collection, index, field, replica-set, and host names before anything is written to disk.
- **Read-Only by Default**: Connects with `readPreference=secondaryPreferred`. Never modifies database configuration unless you explicitly opt in to `--enable-profiler` (which records the prior profiler configuration and restores it automatically on exit or `SIGINT`/`SIGTERM`).
- **Transport Security (TLS 1.2+ by Default)**: Enforces `tls.VersionTLS12` minimum on TLS connections and rejects plaintext `mongodb://` URIs and URIs disabling certificate or hostname verification (`tlsInsecure=true`, `tlsAllowInvalidCertificates=true`, `tlsAllowInvalidHostnames=true`) unless `--allow-insecure-transport` (or `"allowInsecureTransport": true` in a `--config` file) is explicitly set for local or debug environments. See the [VPC Networking and Security Guide](NETWORKING_SECURITY.md) for private VPC and TLS setup.
- **Strictly Optional Source Scanning**: Application source-code operator scanning (`--source-dir` / `firesync gather scan-source`) is off by default and runs only when explicitly requested.
- **Zero Outbound Network Calls**: Connects only to the MongoDB URI you specify and writes only to local disk (`0600` file permissions).

## MongoDB Version Compatibility (Multi-Driver Builds)

MongoDB Go Driver releases drop older server wire protocols over time. To cover MongoDB 2.6 through 9.0+ while keeping modern deployments on the latest driver, FireSync ships three driver builds from the same source tree (all emitting the identical `mongo-capture/1.0` schema):

| Binary | Go Driver | Supported MongoDB Servers | Wire Versions | Build Command |
| :--- | :--- | :--- | :---: | :--- |
| **`firesync gather`** *(default)* | `mongo-driver/v2` `v2.10.1` | **4.4 – 9.0+** *(recommended)* | `9..29` | `cd firesync && go build -o firesync ./cmd/firesync` |
| **`firesync-gather-mongo36`** | `mongo-driver/v2` `v2.1.0` | **3.6 – 8.0** | `6..25` | `cd firesync/legacy/mongo36 && go build -o ../../firesync-gather-mongo36 .` |
| **`firesync-gather-mongo26`** | `mongo-driver` `v1.10.6` | **2.6 – 6.0** | `2..17` | `cd firesync/legacy/mongo26 && go build -tags legacy26 -o ../../firesync-gather-mongo26 .` |

Run `firesync gather version` (or `./firesync-gather-mongo36 version` / `./firesync-gather-mongo26 version`) to verify which driver variant is compiled into a binary. All three builds share automatic server-command fallbacks (`hello` to `isMaster`, `$collStats` to `collStats` to `EstimatedDocumentCount`, `$sample` to bounded `Find`, `$currentOp` to `currentOp`, MongoDB 3.6 collection-level Change Stream fallback, legacy `system.profile` fields, and pre-4.4 plain-text `--mongo-log-file` parsing). Sampled profiling (`--enable-profiler`) requires MongoDB 3.6+ and refuses to fall back to unsampled `slowms=0` profiling on older versions to protect production clusters.

## Quick Start

### 1. Collect Production Telemetry (Recommended: 24 Hours to 7 Days)

Export `MONGO_URI` in your shell environment rather than passing `--uri "$MONGO_URI"` on the command line so credentials never appear in process listings (`ps` / `/proc`):

```bash
export MONGO_URI="mongodb+srv://readonly_user:password@cluster.example.mongodb.net/"

./firesync gather collect \
  --duration 24h \
  --poll-interval 30s \
  --enable-profiler --profiler-sample-rate 0.02 \
  --anonymize-names --anonymize-salt "replace-with-shared-salt" \
  --checkpoint ./capture.jsonl \
  --out ./workload_capture.json
```

If you already have a FireSync configuration file (`mongodb_replication_config.json`), pass `--config ./mongodb_replication_config.json` to reuse its source `connectionString` and database list automatically without connecting to the target database:

```bash
./firesync gather collect \
  --config ./mongodb_replication_config.json \
  --duration 24h \
  --anonymize-names \
  --out ./workload_capture.json
```

Omit `--enable-profiler` for strictly read-only passive collection, or pass `--mongo-log-file ./mongodb.gz` for offline Atlas or `mongod` slow-query logs. For local unencrypted test clusters only, pass `--allow-insecure-transport`.

### 2. Audit Locally Before Sharing

```bash
./firesync gather inspect --input ./workload_capture.json
```

### 3. Dry-Run Simulation (No MongoDB Cluster Required)

```bash
./firesync gather simulate --duration-hours 24 --out ./sample_capture.json
./firesync gather inspect --input ./sample_capture.json
```

### 4. Optional Source Code Operator Inventory

```bash
./firesync gather scan-source --source-dir ./path/to/app --anonymize-names --out ./source_scan.json
```

## Recommended Sampling Windows

| Workload Pattern | Recommended Approach | CLI Pattern |
| :--- | :--- | :--- |
| Steady 24/7 OLTP traffic | 24 hours continuous | `--duration 24h --poll-interval 30s` |
| Strong weekday vs. weekend or day/night swings | 7 days continuous with crash-safe checkpointing | `--duration 168h --poll-interval 60s --checkpoint ./week.jsonl` |
| Known peak + off-peak + nightly batch windows | Stratified multi-window captures with `--window-weight-hours` | Run 3 captures (`peak`, `offpeak`, `batch`) whose weights sum to `168` hours/week using the same `--anonymize-salt` |

Avoid sampling only a few minutes of quiet traffic, which misses nightly ETL jobs, weekly reports, and peak windows. Use `--checkpoint` on long captures so interrupted runs preserve every snapshot collected so far.

## Required MongoDB Privileges

Create a dedicated read-only user with the minimum privileges needed for the options you enable:

- **Baseline read-only roles (all deployments)**: Built-in `readAnyDatabase` and `clusterMonitor` roles on `admin`. Covers database, collection, and index inventory (`listDatabases`, `listCollections`, `listIndexes`, `$indexStats`, `$collStats`, `$listSearchIndexes`), document sampling (`$sample` / `find`), Change Stream bursts, pre-existing `system.profile` reads, `serverStatus`, `top`, `$currentOp`, `listShards`, and `getClusterParameter`.
- **Oplog retention inspection (optional, recommended for live migration planning)**: `read` on `local`, or a custom privilege with `find` on `local.oplog.rs`. Built-in `readAnyDatabase` and `clusterMonitor` exclude `local`; without it, `firesync gather` logs a warning and omits `oplog_window_seconds`.
- **Live sampled profiling (`--enable-profiler`, optional on MongoDB 3.6+)**: A custom role granting `enableProfiler` on each target database (or `dbAdminAnyDatabase`). Without it, `firesync gather` logs a warning and continues in passive mode.

Example self-managed role setup in `mongosh` (omit `enableProfiler` if not using `--enable-profiler`):

```javascript
db.getSiblingDB("admin").createRole({
  role: "firesyncGatherCollector",
  privileges: [
    { resource: { db: "local", collection: "oplog.rs" }, actions: ["find"] },
    { resource: { db: "your_app_db", collection: "" }, actions: ["enableProfiler"] }
  ],
  roles: ["readAnyDatabase", "clusterMonitor"]
});
db.getSiblingDB("admin").createUser({
  user: "firesync_gather_ro",
  pwd: passwordPrompt(),
  roles: [{ role: "firesyncGatherCollector", db: "admin" }]
});
```

### On-Premises vs. MongoDB Atlas Capabilities

| Capability | Self-Managed (On-Prem / VM / K8s) | Atlas Dedicated (M10+) | Atlas Shared (M0/M2/M5) |
| :--- | :--- | :--- | :--- |
| `collStats`, `listIndexes`, `$indexStats`, `$sample` | Supported | Supported | Supported (partial `collStats`) |
| `listCollections` options (`has_pre_and_post_images`) | Supported (MongoDB 6.0+) | Supported (MongoDB 6.0+) | Supported (MongoDB 6.0+) |
| `local.oplog.rs` retention window (`oplog_window_seconds`) | Supported (with `local` read) | Supported (with `local` read) | Degrades gracefully to `0` |
| Multi-node `serverStatus` fan-out | Supported | Supported (if direct member TCP allowed) | Restricted |
| `top` per-collection activity | Supported | Supported | Restricted |
| Live sampled `system.profile` (`--enable-profiler`) | Supported (auto-restored on exit) | Supported (with `enableProfiler`) | Not supported |
| Offline slow-query logs (`--mongo-log-file`) | Supported (`.log` / `.gz`) | Supported (Atlas `mongodb.gz`) | Not supported |
| Duty-cycled Change Streams | Supported (Replica Set / Sharded) | Supported | Supported |

## Output Schema (`mongo-capture/1.0`)

The generated JSON contains:
- `cluster`: Topology type (`standalone`, `replicaset`, `sharded`), MongoDB version, Atlas flag, discovered nodes, scanned databases, `oplog_window_seconds`, and MongoDB 6.0+ `pre_and_post_images_expire_after_seconds`.
- `collections`: `collStats` logical and compressed sizes, `has_pre_and_post_images`, index specifications, `$indexStats` usage counts, `top` per-collection read/write counts, and anonymous per-document `doc_samples` (`BSONShapeMetrics` + `IndexEntrySample`).
- `snapshots`: Periodic per-node `serverStatus` counter time-series (`opcounters`, `metrics.document`, `metrics.queryExecutor`, `metrics.ttl`, `network.bytesOut`, `uptime`).
- `query_profile`: Execution plan breakdown (`IDHACK`, `IXSCAN`, `COLLSCAN`, `TEXT`, `GEO_NEAR`, `count`), bounded anonymous `query_samples`, DML `nMatched`/`nModified`/`nDeleted` counters, and observed `$`-operators and commands.
- `change_stream_bursts`: Duty-cycled Change Stream event mix (`insert`/`update`/`replace`/`delete`), diff sizes, removed-field shrink counts, transaction event counts, and index-field modification frequencies.
- `change_stream_usage`: Zero-PII summary of existing customer Change Stream consumers (`max_concurrent_consumers`, `uses_default_mode`, `uses_update_lookup`, `uses_historical_pre_post_images`, `namespaces_observed`, `detection_sources`).
- `source_scan` (optional): Raw `$`-operator counts from `--source-dir` when explicitly requested.
