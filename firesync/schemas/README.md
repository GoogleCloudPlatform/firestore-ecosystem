# FireSync v1 Configuration Schema

This directory defines the Draft 2020-12 JSON Schema for FireSync's versioned configuration format (`schemaVersion: 1`). FireSync uses **YAML** as its canonical human-authored configuration format (`sync_config.yaml`), while also accepting explicit `.json` config files validated against the same schema.

The schema intentionally includes **only settings supported by the current implementation** (`additionalProperties: false`) so editors and CI fail closed instead of silently accepting unimplemented options. Planned v1 features below will be added backwards-compatibly under `schemaVersion: 1` as their implementations land.

## Files

| File | Purpose |
| :--- | :--- |
| [`firesync-config.v1.schema.json`](firesync-config.v1.schema.json) | Main FireSync configuration schema (`sync_config.yaml`) |
| [`example_config.yaml`](example_config.yaml) | Complete, validated v1 YAML configuration with inline comments explaining every field |

For editor autocomplete, hover descriptions, and strict validation (`additionalProperties: false`), add a `# yaml-language-server: $schema=./firesync-config.v1.schema.json` comment header (or raw GitHub URL) to YAML configs, or set `"$schema"` in explicit `.json` configs.

### YAML Subset Rules

To keep configs deterministic and avoid common YAML pitfalls:
- **Quote YAML-sensitive strings:** quote special strings such as `"(default)"`, empty strings `""`, prefixes ending in `:`, RFC-3339 timestamps, or collection names that look like YAML booleans/numbers/null (`"null"`, `"yes"`, `"no"`, `"0123"`).
- **No YAML anchors, aliases, merge keys, or custom tags:** `&anchor`, `*alias`, `<<:`, duplicate map keys, non-string map keys, explicit tags, and unquoted implicit timestamps are rejected by the loader.
- **Machine-owned files stay JSON/JSONL:** runtime snapshots (`schema_snapshot.json`), resume tokens, DLQ ledgers, telemetry snapshots, and CLI `--json` output remain strict JSON/JSONL.

## Design Overview

### 1. Immutable `schema` vs. Mutable Runtime Tuning

- **`schema`** defines *what* migrates for a single source-to-target database pair (`stateDir`, `source`, `target`, `collections`). FireSync hashes the resolved, sanitized `schema` (plus `cdc.streamPartitions`) into `schema_snapshot.json` inside `schema.stateDir` before writing so unsafe mid-run drift fails closed on restart.
  - **File-only credentials & TLS by default:** `source` and `target` require `connectionStringFile` (no plaintext `connectionString` in the config file); insecure transport opt-in is CLI-only (`--allow-insecure-transport`) so it cannot be committed to source control.
  - **Excluded from `schemaHash`:** credentials/userinfo, `connectionStringFile` paths, URI query parameters, and `schema.stateDir` (so credentials can rotate and local state can be relocated without false drift).
- **Top-level runtime blocks** (`backfill`, `cdc`, `retry`, `logging`, `telemetry`) are optional with sane defaults and safe to tune across restarts — with two operational boundaries:
  - `cdc.streamPartitions` is immutable mid-run in v1.0 (included in `schemaHash`).
  - `backfill.maxReadPartitions` should not be changed mid-backfill resume.
  - Operation mode (`backfill-only`, `cdc-only`, `retry-dlq`, `capture-resume-token`) and CDC-only start timestamps are currently selected via CLI flags.
  - Internal safety and performance mechanics (batch ordering, distinct-`_id` grouping, contention batch splitting, backoff schedule, work-stealing splits, and checkpoint cadence) are managed automatically and intentionally omitted from config.

### 2. Collection Selection (`schema.collections`)

- Omit `schema.collections` (or omit `include`) to migrate all collections in the source database.
- Set `include` to restrict migration to an explicit list of source collections.
- Set `rename` to map source collection names to different target collection names (supported in both backfill and CDC; duplicate target names are rejected).

## Coming Soon (Planned for v1)

The following fields are designed in the v1 specification and will be added additively under `schemaVersion: 1` as their engine implementations land:

| Planned Area | Fields | Notes |
| :--- | :--- | :--- |
| **Collection exclusion & external catalog** | `schema.collections.exclude`, `schema.collections.file` | Denylist filtering and standalone YAML/JSON collection catalogs (`firesync-collections.v1.schema.json`). |
| **Declarative index sync** | `schema.indexes` (`include[]`, `file`, `buildTiming`), `indexes.mode` | Explicit ordered compound index specs (`key[]`), `beforeBackfill`/`afterBackfill`/`manual` build timing, and standalone index catalogs (`firesync-indexes.v1.schema.json`). |
| **Migration ID & remote state** | `schema.migrationId`, `gs://` URIs in `schema.stateDir` | Stable migration IDs for scoping shared Cloud Storage state buckets. |
| **Fresh-start empty guard** | `schema.target.requireEmpty` | Preflight check failing closed on fresh backfill over non-empty target collections. |
| **Deterministic transforms** | `schema.transforms` (`documentId.{supportedTypes, unsupportedType, byType, oversized, reserved, preserveOriginalField}`, `fields.longFieldName`) | Per-BSON-type `_id` and long-field remediation policies shared across backfill, CDC, DLQ replay, and verify. |
| **Config-driven stage modes & Dataflow** | `backfill.mode`, `backfill.runner`, `backfill.local.maxConcurrentReads`, `backfill.rampUp.maxQps`, `cdc.mode`, `cdc.startAt` | Declarative stage orchestration (`automatic` / `manual` / `disabled`), CDC start positions, QPS upper cap, and Dataflow delegation. |
| **DLQ circuit breaker & verification** | `dlq.maxErrors`, `verify` (`enabled`, `samplePercent`, `onUnresolvedDlq`, `maxMismatches`) | Automatic abort threshold on DLQ volume and colocated post-migration parity verification. |
