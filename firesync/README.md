# FireSync

FireSync migrates data from MongoDB to [Firestore with MongoDB compatibility](https://cloud.google.com/firestore/mongodb-compatibility/docs/overview). It copies the existing data (backfill), then replicates ongoing changes through MongoDB change streams (CDC) until you cut over.

For a production migration, follow the **[User Guide](docs/USER_GUIDE.md)**.

## Prerequisites

- **Go** 1.26 or later, to build the tool.
- **Source MongoDB**
  - Version `4.0.21+`, `4.2.10+`, `4.4.2+`, or `5.0`–`8.0`. `3.6` and unpatched `4.x` releases are rejected at startup.
  - MongoDB `6.0+` when `-full-document-mode` is `whenAvailable` or `required`.
  - A replica set or sharded cluster (`mongos`). Standalone `mongod` instances are not supported.
- **Target Firestore database**
  - A Firestore with MongoDB compatibility database.
  - Its connection string, with credentials that can read and write the database (the `roles/datastore.user` role). See [Connect to a database](https://cloud.google.com/firestore/mongodb-compatibility/docs/connect).

## Installation

1. Clone this repository:

   ```bash
   git clone https://github.com/GoogleCloudPlatform/firestore-ecosystem.git
   cd firestore-ecosystem/firesync
   ```

2. Build the application:

   ```bash
   go mod tidy
   go build -o firesync ./cmd/firesync
   ```

## Configuration

FireSync reads its settings from a JSON file:

- With `-config=<path>`, it reads the file you name.
- Without the flag, it reads `mongodb_replication_config.json` in the current directory. A file with this name is already in the `firesync/` directory. Replace its contents with your own settings, such as the source and target connection strings and databases, before you run FireSync.

A minimal configuration that migrates every collection in one database looks like this:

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
  ]
}
```

Everything else is optional. Unknown keys are rejected at startup, so check spelling against the reference.

- **[Configuration Reference](docs/CONFIGURATION.md)**: every option with its default, plus examples for collection mapping, upserts, and index sync.
- **[Production Configuration Template](docs/USER_GUIDE.md#production-configuration-template)**: a tuned starting point for large migrations.
- **Automatic Configuration Recommendations**: run `./firesync assess start --recommend-config --config-out ./recommended_config.json` (or `--apply-config` with `--config`) to generate migration defaults sized to your VM, source MongoDB capacity, and workload. See [Pre-Migration Assessment](docs/ASSESS.md#migration-configuration-recommendations---recommend-config).

## Usage

A migration is three commands, run in order from the same working directory. FireSync keeps its state files there.

```bash
./firesync -mode=capture-resume-token   # 1. Save the CDC starting point
./firesync -mode=backfill-only          # 2. Copy existing data, then exit
./firesync -mode=cdc-only               # 3. Replicate changes from the saved point
```

- **Run step 1 first.** Without a saved starting point, `cdc-only` starts from the current time and misses the changes made during the backfill.
- **Check the backfill before step 3.** Its log says `Backfill completed successfully` when every document was copied. Otherwise the log lists what failed, and documents that could not be written are in the dead letter queue: retry them with `./firesync -mode=retry-dlq`. `cdc-only` does not start while they are queued.
- **Step 3 runs until you stop it.** Press `Ctrl+C` after you have cut over to Firestore.

| Option | What it does |
|---|---|
| `-mode=backfill-only` | Copies existing data, and indexes if configured, then exits. The default mode. |
| `-mode=cdc-only` | Replicates changes continuously, from the saved starting point. |
| `-mode=capture-resume-token` | Saves the current change stream position as the CDC starting point, then exits. |
| `-mode=retry-dlq` | Retries the writes recorded in the dead letter queue, then exits. |
| `-cdc-start-timestamp=<time>` | With `cdc-only` and no saved starting point: starts from a point in time. Unix seconds or RFC 3339, for example `2026-05-20T21:00:00Z`. |
| `-dry-run` | With `backfill-only` or `cdc-only`: connects and reads from the source, but writes nothing to the target. See [Dry run](docs/ARCHITECTURE.md#dry-run). |
| `-config=<path>` | Reads another configuration file. |
| `-log-file=<path>` | Also writes the log to a file. |
| `-telemetry-addr=<host:port>` | Starts the opt-in telemetry HTTP server (`/status` JSON). Loopback-only by default (for example `127.0.0.1:9090` or `127.0.0.1:0`). See [Telemetry](docs/README_STATS.md#3-real-time-queryable-telemetry) and [Configuration](docs/CONFIGURATION.md#telemetry). |
| `-telemetry-allow-non-loopback` | Allows `-telemetry-addr` to bind non-loopback hosts (such as `0.0.0.0:9090` or `:9090`). See [Configuration](docs/CONFIGURATION.md#telemetry). |
| `-metrics-file=<path>` | Writes atomic `1s` JSON telemetry status snapshots (plus startup `STARTING` and terminal snapshots) to a file. See [Telemetry](docs/README_STATS.md#3-real-time-queryable-telemetry). |

Run `./firesync -help` for every option.

## Common tasks

**Check the setup before migrating.** A dry run connects to both sides and reads from the source, but writes nothing to the target:

```bash
./firesync -mode=backfill-only -dry-run
```

**Migrate only some collections, or rename them.** List them under `target` in the configuration file:

```json
"collections": [
  { "sourceCollection": "users", "targetCollection": "app_users" },
  { "sourceCollection": "orders", "targetCollection": "orders" }
]
```

**Copy the indexes too.** Add this under `target`. The backfill builds the indexes first and copies the data when they are ready:

```json
"syncAllIndexes": true
```

**Retry documents that could not be written.** They are recorded, with the error, in the dead letter queue (`dlq-*.jsonl`):

```bash
./firesync -mode=retry-dlq
```

**Continue after an interruption.** Run the same command again from the same directory. The backfill continues from its checkpoints, and CDC from its saved position.

**Start over.** Remove the state files, and empty the target collections: the backfill skips documents that already exist.

```bash
rm -f resumeToken* initialMigrationState* backfillCheckpoint* dlq*
```

**Assess source readiness, collect zero-PII workload telemetry, check compatibility, and recommend migration config defaults.** Connect read-only (`secondaryPreferred`) to verify source prerequisites, capture storage, index, document shape, operation counters, query profiles, oplog window, and Change Stream metadata without storing document values or credentials. Pass `--compatibility` for Firestore Enterprise MongoDB 8.0 compatibility checks and `--recommend-config` (with optional `--config-out` or `--apply-config`) for VM- and workload-sized migration defaults:

```bash
export MONGO_URI="mongodb+srv://readonly_user:password@cluster.example.mongodb.net/"
./firesync assess start --duration 24h --anonymize-names --checkpoint ./capture.jsonl --out ./workload_capture.json
./firesync assess start --compatibility --recommend-config --config-out ./recommended_config.json
./firesync assess start --compatibility --config ./mongodb_replication_config.json --apply-config
./firesync assess status
```

See [Pre-Migration Assessment and Workload Telemetry](docs/ASSESS.md) for `--compatibility`, `--recommend-config`, `--config-out`, `--apply-config`, `--probe-writes`, local `ReportStore` (`./.firesync/reports/`), structured `--json` output, legacy MongoDB 2.6-4.2 driver builds (`legacy/mongo36` and `legacy/mongo26`), and required read-only privileges.

## Documentation

- [User Guide](docs/USER_GUIDE.md): production runbook, from pre-flight tests to cutover.
- [Pre-Migration Assessment and Workload Telemetry](docs/ASSESS.md): zero-PII `firesync assess` subcommand (`start`, `status`, `--compatibility`, `--recommend-config`, `--probe-writes`), multi-version driver builds (MongoDB 2.6-9.0+), and sampling guidance.
- [Deploying on Compute Engine](docs/DEPLOYMENT_GCE.md): create a VM, give it access to Firestore, and build FireSync on it.
- [VPC Networking and Security Guide](docs/NETWORKING_SECURITY.md): private-IP GCE VMs, Private Google Access, VPC peering/PSC, firewall rules, and TLS 1.2+ hardening.
- [Configuration Reference](docs/CONFIGURATION.md): every option, with defaults and examples.
- [Architecture](docs/ARCHITECTURE.md): how the backfill, CDC, checkpoints, retries and dry runs work.
- [Telemetry & Statistics Guide](docs/README_STATS.md): how to read periodic statistics in the log and query real-time `/status` and `-metrics-file` telemetry.
- [Development](docs/DEVELOPMENT.md): local setup for working on FireSync.
