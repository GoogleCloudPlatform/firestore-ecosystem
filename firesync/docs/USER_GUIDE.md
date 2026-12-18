# FireSync End-to-End Migration Runbook

This runbook covers Firestore setup, Compute Engine provisioning, pre-flight checks, decoupled backfill, live change data capture (CDC), cutover, and cleanup. Rejected document writes go to a dead letter queue (DLQ) so you can resolve and replay them before CDC and cutover. Once on the migration VM, run every FireSync command from `~/firesync-${FIRESYNC_VERSION}/firesync` (set in Step 3) so state files stay in `.firesync/`.

## Order of Execution

| Step | Where | Action | Gate Before Next Step |
| :--- | :--- | :--- | :--- |
| [1. Prepare Firestore and SCRAM Credentials](#1-prepare-firestore-and-scram-credentials) | Workstation | Create Enterprise MongoDB-compatible DB, create SCRAM user, bind IAM role, copy URI | Ping succeeds in mongosh after IAM propagation |
| [2. Provision the Migration VM](#2-provision-the-migration-vm) | Workstation | Create Compute Engine VM, allowlist VM IP on source MongoDB, SSH in | SSH connected and source reachable on port 27017 |
| [3. Build FireSync and Create Configuration](#3-build-firesync-and-create-configuration) | Migration VM | Install Go 1.26+ and tools, build `./firesync`, save `mongodb_replication_config.json` with 0600 permissions | Binary built, config valid and owner-readable only |
| [4. Run Pre-Flight Checks](#4-run-pre-flight-checks) | Migration VM + Workstation | Dry-run backfill and CDC sizing, check source oplog window | Connectivity OK, read rate >= 4x change rate, oplog exceeds backfill time |
| [5.1 Capture the CDC Resume Token](#51-capture-the-cdc-resume-token) | Migration VM | Clear stale state files for a new migration, run `-mode=capture-resume-token` | Exit code 0 and resume token saved |
| [5.2 Run the Backfill](#52-run-the-backfill) | Migration VM | Run `-mode=backfill-only` inside tmux | Exit code 0 and zero DLQ failures (otherwise run Step 5.3) |
| [5.3 Clear the Backfill DLQ](#53-clear-the-backfill-dlq) *(if needed)* | Migration VM | Inspect `.firesync/dlq-*.jsonl`, fix target or config transforms, run `-mode=retry-dlq` | Exit code 0 and `failed 0` |
| [5.4 Stream Live CDC](#54-stream-live-cdc) | Migration VM | Run `-mode=cdc-only` until lag stabilizes near zero | Low steady lag and zero active DLQ failures |
| [6. Cut Over and Verify](#6-cut-over-and-verify) | Migration VM + Workstation | Pause writes, verify drain, stop CDC, run final `-mode=retry-dlq`, check counts, switch traffic | Stream drained, final replay shows `failed 0`, counts match |
| [7. Clean Up](#7-clean-up) | Workstation | Delete migration VM after validation, remove temporary IAM binding and SCRAM user if separate | Temporary VM and unused migration credentials removed |

## Prerequisites

- **Source MongoDB**: Replica set or sharded cluster running MongoDB 4.0.21+, 4.2.10+, 4.4.2+, or 5.0–8.0, not standalone instances. MongoDB 6.0+ is required if you configure `whenAvailable` or `required` change-stream post-images for full updated documents.
- **Google Cloud IAM**: Permissions to manage Firestore databases, create SCRAM users via `roles/datastore.userCredsAdmin`, bind project IAM roles, and create Compute Engine VMs.
- **Workstation tools**: Authenticated gcloud CLI and mongosh. You use them from your workstation for SCRAM verification, optional oplog inspection, and cutover count checks.
- **Empty target collections**: Backfill skips existing documents rather than overwriting them.

## 1. Prepare Firestore and SCRAM Credentials

Run these commands on your **Workstation**. Define one shared set of variables for the migration. Set `ZONE` in the same region as your Firestore database, or as close to it as possible, to maximize upload throughput:

```bash
export PROJECT_ID="your-gcp-project"
export LOCATION="us-central1"
export DATABASE_ID="your-firestore-db"
export FIRESTORE_USER="firesync-migrator"
export ZONE="us-central1-a"
export VM_NAME="firesync-vm"
```

Create an Enterprise MongoDB-compatible Firestore database if you do not already have one. Quote `'(default)'` for the default database, or use 4–63 lowercase letters, digits, or hyphens for a custom ID:

```bash
gcloud firestore databases create --database="$DATABASE_ID" --edition=enterprise \
  --location="$LOCATION" --enable-mongodb-compatible-data-access --project="$PROJECT_ID"
```

Create the SCRAM user credential:

```bash
gcloud firestore user-creds create "$FIRESTORE_USER" --database="$DATABASE_ID" --project="$PROJECT_ID"
```

> [!CAUTION]
> Save `securePassword` in a secure place immediately. It prints once and cannot be retrieved again. Run `gcloud firestore user-creds reset-password` if you lose it.

Bind database-scoped `roles/datastore.user` to the SCRAM user. If you enable index synchronization, repeat this binding with `roles/datastore.indexAdmin`:

```bash
export PROJECT_NUMBER=$(gcloud projects describe "$PROJECT_ID" --format="value(projectNumber)")

gcloud projects add-iam-policy-binding "$PROJECT_ID" \
  --member="principal://firestore.googleapis.com/projects/${PROJECT_NUMBER}/name/databases/${DATABASE_ID}/userCreds/${FIRESTORE_USER}" \
  --role="roles/datastore.user" \
  --condition="expression=resource.name == \"projects/${PROJECT_ID}/databases/${DATABASE_ID}\",title=\"FireSync access for ${FIRESTORE_USER}\""
```

Print the SCRAM connection string and copy the exact output. Replace only the username and password placeholders, URL-encoding reserved characters if needed. Export `FIRESTORE_URI` in single quotes so your shell does not expand special characters:

```bash
gcloud firestore databases connection-string --database="$DATABASE_ID" --auth=scram-sha-256 --project="$PROJECT_ID"
export FIRESTORE_URI='<paste-connection-string-with-username-and-password>'
```

Keep all four generated query parameters intact. Leave `loadBalanced=true` and `retryWrites=false` in place to prevent driver hangs and unsupported write sessions. Preserve `authMechanism=SCRAM-SHA-256` and `tls=true` for TLS connections over port 443.

Regional IAM propagation usually takes 30 seconds to 3 minutes, and occasionally up to 5 minutes. Do not delete and recreate credentials on early authentication failures. Verify connectivity with retries:

```bash
connected=false
for i in {1..12}; do
  if mongosh "$FIRESTORE_URI" --eval "db.runCommand({ping: 1})" --quiet; then
    echo "Firestore SCRAM connection verified."
    connected=true
    break
  fi
  if [ "$i" -lt 12 ]; then
    echo "Attempt $i/12 failed (IAM propagation can take up to 3 minutes). Retrying in 15s..."
    sleep 15
  fi
done
if [ "$connected" != true ]; then
  echo "ERROR: Firestore SCRAM connection failed after 12 attempts." >&2
  false
fi
```

## 2. Provision the Migration VM

Run these commands on your **Workstation** to create the migration VM. Because FireSync authenticates to Firestore with SCRAM, the VM needs no custom Firestore service account or IAM binding. See [Deploying FireSync on Compute Engine](DEPLOYMENT_GCE.md) for optional VM service-account authentication or Terraform, and the [VPC Networking and Transport Security Guide](NETWORKING_SECURITY.md) for private-IP-only VMs (`--no-address`), Private Google Access, VPC peering, and firewall rules.

```bash
gcloud compute instances create "$VM_NAME" \
  --project="$PROJECT_ID" --zone="$ZONE" \
  --machine-type=n2-highmem-64 --image-family=ubuntu-2404-lts-amd64 --image-project=ubuntu-os-cloud \
  --boot-disk-size=500GB --boot-disk-type=pd-ssd \
  --network-interface=nic-type=GVNIC --network-performance-configs=total-egress-bandwidth-tier=TIER_1
```

Print the VM external IP and allowlist it on your source MongoDB firewall. Source MongoDB uses port 27017 by default, and Firestore uses outbound port 443. Then SSH into the VM, adding `--tunnel-through-iap` if public SSH is restricted:

```bash
gcloud compute instances describe "$VM_NAME" --project="$PROJECT_ID" --zone="$ZONE" \
  --format='get(networkInterfaces[0].accessConfigs[0].natIP)'
gcloud compute ssh "$VM_NAME" --project="$PROJECT_ID" --zone="$ZONE"
```

## 3. Build FireSync and Create Configuration

Run these commands on the **Migration VM** to install curl, tmux, jq, and Go 1.27.4, then download, verify, and build the pinned FireSync source release. FireSync requires Go 1.26+, which is newer than Ubuntu's package. After building `./firesync` and starting tmux, detach with Ctrl+B then D or reattach with `tmux attach -t firesync`:

```bash
sudo apt-get update && sudo apt-get install -y curl tmux jq
GO_VERSION=1.27.4
curl -LO "https://go.dev/dl/go${GO_VERSION}.linux-amd64.tar.gz"
sudo rm -rf /usr/local/go && sudo tar -C /usr/local -xzf "go${GO_VERSION}.linux-amd64.tar.gz"
echo 'export PATH=$PATH:/usr/local/go/bin' >> ~/.profile && source ~/.profile
# Check https://github.com/GoogleCloudPlatform/firestore-ecosystem/releases for newer releases.
export FIRESYNC_VERSION="v0.1.0"
curl -fsSLO "https://github.com/GoogleCloudPlatform/firestore-ecosystem/releases/download/firesync%2F${FIRESYNC_VERSION}/firesync-${FIRESYNC_VERSION}-src.tar.gz"
curl -fsSLO "https://github.com/GoogleCloudPlatform/firestore-ecosystem/releases/download/firesync%2F${FIRESYNC_VERSION}/firesync-${FIRESYNC_VERSION}-SHA256SUMS.txt"
sha256sum --ignore-missing -c "firesync-${FIRESYNC_VERSION}-SHA256SUMS.txt" && \
  tar -xzf "firesync-${FIRESYNC_VERSION}-src.tar.gz"
cd "firesync-${FIRESYNC_VERSION}/firesync" && go build -o firesync ./cmd/firesync
tmux new -s firesync
```

### Production Configuration Template

Inside `~/firesync-${FIRESYNC_VERSION}/firesync`, restrict permissions on `mongodb_replication_config.json` before adding credentials so the extracted template is owner-readable only:

```bash
chmod 600 mongodb_replication_config.json
```

Then populate `mongodb_replication_config.json` using this template. Replace only the `<...>` placeholders and keep the default tuning values until Step 4 shows you need changes:

```json
{
  "databasePairs": [
    {
      "source": {
        "connectionString": "<SOURCE_MONGODB_URI>",
        "database": "<SOURCE_DATABASE>"
      },
      "target": {
        "connectionString": "<TARGET_FIRESTORE_SCRAM_URI>",
        "database": "<TARGET_DATABASE>",
        "syncAllIndexes": false,
        "indexOnly": false,
        "collections": [
          {
            "sourceCollection": "<SOURCE_COLLECTION>",
            "targetCollection": "<TARGET_COLLECTION>"
          }
        ]
      }
    }
  ],
  "concurrentCollections": 1,
  "saveThreshold": 1000000,
  "forceOrderedOperations": false,
  "checkpointIntervalMinutes": 5,
  "flushIntervalMs": 10,
  "incrementalReadBatchSize": 12000,
  "incrementalWriteBatchSize": 64,
  "incrementalWorkerCount": 4096,
  "incrementalIncomingQueueSize": 16384,
  "incrementalProcessingQueueSize": 8192,
  "incrementalStreamPartitions": 32,
  "targetMinPoolSize": 512,
  "targetMaxPoolSize": 1024,
  "groupOpsByDistinctId": true,
  "statsIntervalMinutes": 1,
  "parallelReadsEnabled": true,
  "initialReadBatchSize": 10000,
  "initialWriteBatchSize": 128,
  "initialChannelBufferSize": 64,
  "initialMigrationWorkers": 32,
  "maxReadPartitions": 64,
  "maxBackfillSplits": 8192,
  "workersPerPartition": 16,
  "sampleSize": 50000,
  "backfillRampUp": {
    "enabled": true,
    "strategy": "adaptive",
    "startQps": 5000.0,
    "rampRatePerMin": 15000.0,
    "updateIntervalMs": 1000,
    "workerDelayMs": 0
  },
  "retryConfig": {
    "maxRetries": 10,
    "baseDelayMs": 200,
    "maxDelayMs": 10000,
    "enableBatchSplitting": true,
    "minBatchSize": 10,
    "convertInvalidIds": true
  }
}
```

> [!NOTE]
> Reading from a secondary node is recommended so FireSync avoids affecting primary production traffic. Append `?readPreference=secondary` to your source connection string if it has no query parameters, or `&readPreference=secondary` if it already has them.

- Omit `collections` to migrate every collection in the database.
- For clusters with two or more NVMe secondaries, raise `maxReadPartitions` to 128 and lower `workersPerPartition` to 12. Pair that change with `targetMaxPoolSize` set to 1536.
- FireSync rejects unknown keys at startup. See [Configuration Reference](CONFIGURATION.md) for all options and [Index Synchronization](CONFIGURATION.md#index-synchronization).

## 4. Run Pre-Flight Checks

Dry runs connect to both source and target, read only from source, and write no documents or local state files. Dry-run mode is not supported for `-mode=retry-dlq`. On the **Migration VM** inside tmux, run both checks from `~/firesync-${FIRESYNC_VERSION}/firesync`:

```bash
# 1. Verify connectivity, compatibility checklist, and backfill partition plan
./firesync -mode=backfill-only -dry-run

# 2. Measure change stream read throughput (press Ctrl+C to stop)
# Target read rate >= 4x average source change rate to size incrementalStreamPartitions
./firesync -mode=cdc-only -dry-run
```

On replica sets, a CDC dry run logs `Source oplog retention window` automatically when the source user can read the oplog. Pass `-cdc-start-timestamp="2026-06-01T06:11:47Z"` to test historical replay throughput. To validate live target write lag beforehand, run live CDC without `-dry-run` from a separate throwaway directory against a test database.

On sharded clusters, or for explicit verification, check the earliest readable change-stream event from your **Workstation**. MongoDB 6.0+ populates `wallTime`, while older versions populate `clusterTime`. Confirm the retention window exceeds your expected backfill duration:

```bash
export SOURCE_URI='<your-source-mongodb-uri>'
mongosh "$SOURCE_URI" --quiet --eval 'const e = db.getSiblingDB("<SOURCE_DATABASE>").aggregate([{$changeStream: {startAtOperationTime: Timestamp(0, 0)}}]).tryNext(); printjson(e && {clusterTime: e.clusterTime, wallTime: e.wallTime});'
```

## 5. Run the Migration

Run every command in this section on the **Migration VM** from `~/firesync-${FIRESYNC_VERSION}/firesync`. See [State Files](ARCHITECTURE.md#state-files) for details. Before a brand-new migration only, remove leftover state directories, and never run this command once a migration starts (stop FireSync first):

```bash
rm -rf .firesync
```

> [!NOTE]
> Non-dry-run modes acquire an advisory OS lock on `firesync.lock` inside the configured state directory (`.firesync/firesync.lock` by default) so only one FireSync process can run per state directory (`-dry-run` does not acquire the lock or create `.firesync/`). The OS releases the lock automatically on exit or crash, while the 0-byte `firesync.lock` file remains in `.firesync/`. Never delete `firesync.lock` while FireSync is active.

### 5.1 Capture the CDC Resume Token

Do not skip this step. Save the current change stream position so Step 5.4 replays every write made during backfill:

```bash
./firesync -mode=capture-resume-token -log-file=capture.log
```

### 5.2 Run the Backfill

Copy existing documents with backfill mode. The `-telemetry-addr` and `-metrics-file` flags are optional (non-dry-run runs write `.firesync/metrics.json` automatically unless overridden by `telemetry.metricsFile` or `-metrics-file`). If indexes are configured, FireSync creates and waits on them before copying data:

```bash
./firesync -mode=backfill-only -log-file=backfill.log \
  -telemetry-addr=127.0.0.1:9090 -metrics-file=/tmp/firesync-metrics.json
```

Before continuing, check **both** the exit code and the summary line near the end of `backfill.log`. FireSync prints that summary right before the final completion or error line:

| Exit Code | Summary Log Line | Meaning & Action |
| :--- | :--- | :--- |
| Non-zero (1) | `Backfill finished with failures in ...` | Fatal database-pair, collection, connection, or DLQ I/O error. Fix the cause in the log and re-run backfill to resume. |
| 0 | `Backfill finished; N document(s) from this run were written to the dead letter queue (...)` | All collections finished, but rejected documents were queued in `.firesync/dlq-*.jsonl`. Proceed to Step 5.3. |
| 0 | `Backfill completed successfully` | Every collection finished with zero new DLQ writes. If resumed, confirm no earlier failures remain in `.firesync/dlq-*.jsonl`, then proceed to Step 5.4. |

### 5.3 Clear the Backfill DLQ

Run this whenever Step 5.2 or an earlier resumed run queued failed documents:

```bash
./firesync -mode=retry-dlq -log-file=retry-dlq.log
```

Individual document rejections still exit with code 0, so check the summary line for `failed 0` before continuing. Live CDC refuses to start while unresolved backfill failures remain. See [Working with the Dead Letter Queue](#working-with-the-dead-letter-queue) to resolve errors.

### 5.4 Stream Live CDC

Start continuous replication from Step 5.1's saved position until you press Ctrl+C:

```bash
./firesync -mode=cdc-only -log-file=cdc.log \
  -telemetry-addr=127.0.0.1:9090 -metrics-file=/tmp/firesync-metrics.json
```

See [Real-Time Queryable Telemetry](README_STATS.md#3-real-time-queryable-telemetry) for all fields (if you omit `-metrics-file` and `telemetry.metricsFile`, live runs still write `.firesync/metrics.json`). Monitor progress and lag from a second tmux pane or SSH shell on the **Migration VM**:

```bash
curl -fsS http://127.0.0.1:9090/status | jq '{phase, cdc_10s_eps: .rates.window_10s.cdc_applied_events_per_sec, cdc_e2e_lag_ms: .cdc.lag.end_to_end_ms, samples: .cdc.lag.samples, in_flight: .cdc.in_flight_events, errors: .errors_total, dlq: .dlq_count}'
```

If DLQ failures appear during CDC, press Ctrl+C to stop CDC first, run DLQ replay, and restart live CDC.

## 6. Cut Over and Verify

### Cutover Readiness Verification

Run this check on the **Migration VM** to confirm CDC health before stopping writes, and again after pausing writes to confirm drain:

```bash
curl -fsS http://127.0.0.1:9090/status | jq -e '
  .phase == "STREAMING_CDC"
  and .cdc.in_flight_events == 0
  and .errors_total == 0
  and .dlq_count == 0
  and (.cdc.lag.samples == 0 or (.cdc.lag.end_to_end_ms < 2000 and .cdc.lag.end_to_end_with_retry_ms < 2000))
'
```

- **While source writes are active**: Also verify `.cdc.lag.samples > 0` so an idle window is not mistaken for low latency.
- **After pausing writes for more than 60 seconds**: Zero in-flight events, zero errors, zero DLQ entries, and `.cdc.lag.samples == 0` confirm full drain.

Follow these cutover steps in order:

1. Confirm CDC lag is low and stable under live traffic on the **Migration VM**.
2. Pause application write traffic on source MongoDB.
3. Confirm CDC has drained using the readiness check on the **Migration VM**, then press Ctrl+C to stop live CDC cleanly. FireSync drains in-flight batches without dropping uncommitted events or adding false errors to the DLQ.
4. Run one final DLQ replay on the **Migration VM** and confirm `failed 0`:
   ```bash
   ./firesync -mode=retry-dlq -log-file=retry-dlq-final.log
   ```
5. Compare document counts on source and target from your **Workstation**. If you opened a new shell, re-export the Step 1 workstation variables first:
   ```bash
   # Uncomment if you skipped Step 4's manual oplog check:
   # export SOURCE_URI='<your-source-mongodb-uri>'

   mongosh "$SOURCE_URI" --quiet --eval 'db.getSiblingDB("<SOURCE_DATABASE>").getCollection("<SOURCE_COLLECTION>").countDocuments()'
   mongosh "$FIRESTORE_URI" --quiet --eval 'db.getCollection("<TARGET_COLLECTION>").countDocuments()'
   ```
6. Redirect application traffic to Firestore.

## 7. Clean Up

Run these commands on your **Workstation** only after cutover is validated. If you opened a new shell, re-export the Step 1 workstation variables first. Deleting the VM also removes its state files and logs:

```bash
gcloud compute instances delete "$VM_NAME" --project="$PROJECT_ID" --zone="$ZONE"
```

If your applications use separate Firestore credentials, remove the migration IAM binding with the exact Step 1 condition and delete the migration SCRAM user. Repeat the IAM removal with `roles/datastore.indexAdmin` if you bound it in Step 1:

```bash
export PROJECT_NUMBER=$(gcloud projects describe "$PROJECT_ID" --format="value(projectNumber)")

gcloud projects remove-iam-policy-binding "$PROJECT_ID" \
  --member="principal://firestore.googleapis.com/projects/${PROJECT_NUMBER}/name/databases/${DATABASE_ID}/userCreds/${FIRESTORE_USER}" \
  --role="roles/datastore.user" \
  --condition="expression=resource.name == \"projects/${PROJECT_ID}/databases/${DATABASE_ID}\",title=\"FireSync access for ${FIRESTORE_USER}\""

gcloud firestore user-creds delete "$FIRESTORE_USER" --database="$DATABASE_ID" --project="$PROJECT_ID"
```

## Working with the Dead Letter Queue

When a document still cannot be written to Firestore after retries, FireSync saves it with its failure reason in a DLQ file inside `.firesync/`. Single-pair configs write to `.firesync/dlq-global.jsonl`, while multi-pair configs write to `.firesync/dlq-pair0.jsonl` and up.

- **Safety guarantees**: FireSync stops immediately if it cannot write to the DLQ file. Resuming an interrupted backfill or replay preserves earlier queued failures. A later successful CDC update or delete automatically clears an earlier failure for that document.
- **Key rules**: Always stop CDC with Ctrl+C before running DLQ replay, and never start CDC or cut over until replay reports `failed 0`. Fatal replay errors exit with code 1, while individual document rejections exit with code 0.

Inspect the failure reason in the DLQ file on the **Migration VM**. Because `-mode=retry-dlq` replays saved DLQ payloads without re-reading source MongoDB, choose the matching resolution path:

| Scenario | How to Resolve |
| :--- | :--- |
| Transient or transformable errors | Fix the target issue or enable [Field and `_id` Transformations](CONFIGURATION.md#field-and-_id-transformations). Then run DLQ replay until the summary shows `failed 0`. |
| Non-transformable errors during CDC | Update or delete the document in source MongoDB. CDC replicates the fix and automatically clears the earlier failure. |
| Non-transformable errors after backfill | Run DLQ replay first to clear retryable items. Write the remaining fixed documents directly to Firestore and move `.firesync/dlq-*.jsonl` aside before starting CDC. Move the file aside without manual writes only if you intentionally skip those documents. |

> [!CAUTION]
> Never delete `.firesync/dlq-*.jsonl` during a live migration unless you accept permanent data loss for those queued documents.

## Recovery and Tuning

- **Interruptions**: After Ctrl+C, a crash, or a reboot, re-run the exact same command from `~/firesync-${FIRESYNC_VERSION}/firesync` without deleting state files (including `.firesync/firesync.lock`; the OS releases the lock automatically on exit or crash). If you opened a new shell, re-export `FIRESYNC_VERSION` or substitute the downloaded version first. Backfill resumes from saved progress and preserves existing DLQ records. CDC resumes from its last saved position. On non-dry-run startup, FireSync checks the working directory for legacy `firesync/v0.1.0` state files and fails fast before creating `.firesync/` if any remain while the configured `stateDir` is uninitialized. Operators upgrading mid-migration from `firesync/v0.1.0` must **stop FireSync first**, then move existing root state files into `.firesync/` (`mkdir -m 0700 -p .firesync && chmod 700 .firesync && for f in resumeToken-*.json* initialMigrationState-*.json* backfillCheckpoint-*.json* dlq-*.jsonl*; do if [ -e "$f" ]; then mv -- "$f" .firesync/; fi; done`; `chmod 700 .firesync` ensures owner-only permissions if `.firesync` already existed) or set `"stateDir": "."` in your config file to finish the in-progress migration.
- **Expired oplog**: On `ChangeStreamHistoryLost`, CDC stops immediately with exit code 1 rather than skipping changes. Because backfill skips existing documents and does not remove deleted ones, empty the target Firestore collections or switch to a fresh database. Then clear local state files with `rm -rf .firesync` and restart from Step 5.1 through Step 5.4.
- **Backfill tuning between restarts**: You can adjust backfill parallelism settings between backfill runs. See [Parallel Backfill](CONFIGURATION.md#parallel-backfill-for-large-collections) for options.
- **CDC partition tuning**: Settle `incrementalStreamPartitions` during Step 4. Changing it between CDC restarts forces replay from the oldest saved partition position, which must still be inside the source oplog window. See [Configuration Reference](CONFIGURATION.md) and [Telemetry & Statistics Guide](README_STATS.md).
