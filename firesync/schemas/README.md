# FireSync v1 Configuration Schemas

This directory defines the Draft 2020-12 JSON Schemas for FireSync's versioned configuration format (`schemaVersion: 1`). FireSync uses **YAML** as its canonical human-authored configuration format (`sync_config.yaml`), while also accepting explicit `.json` config and catalog files validated against the same schemas.

## Schema Files

| File | Purpose |
| :--- | :--- |
| [`firesync-config.v1.schema.json`](firesync-config.v1.schema.json) | Main FireSync configuration (`sync_config.yaml`) |
| [`firesync-collections.v1.schema.json`](firesync-collections.v1.schema.json) | Standalone schema for external YAML (or JSON) files referenced via `collections.file` |
| [`firesync-indexes.v1.schema.json`](firesync-indexes.v1.schema.json) | Standalone schema for external YAML (or JSON) files referenced via `indexes.file` |
| [`example_config.yaml`](example_config.yaml) | Complete, validated v1 YAML configuration with inline comments explaining every field |

For editor autocomplete, hover descriptions, and strict validation (`additionalProperties: false`), add a `# yaml-language-server: $schema=./firesync-config.v1.schema.json` comment header (or raw GitHub URL) to YAML configs, or set `"$schema"` in explicit `.json` configs.

### YAML Subset Rules

To keep configs deterministic and avoid common YAML pitfalls:
- **Quote YAML-sensitive strings:** quote `"null"` when used as a map key in `schema.transforms.documentId.byType`, quote prefixes ending in `:` (`"_converted:"`, `"_sha256:"`, `"_esc:"`), quote RFC-3339 timestamps (`"2026-09-01T00:00:00Z"`), and quote special strings such as `"(default)"`.
- **No YAML anchors, aliases, merge keys, or custom tags:** `&anchor`, `*alias`, `<<:`, duplicate map keys, and non-string map keys are rejected by the loader.
- **Machine-owned files stay JSON/JSONL:** runtime snapshots (`schema_snapshot.json`), resume tokens, DLQ ledgers, reports, telemetry snapshots, and CLI `--json` output remain strict JSON/JSONL.

## Design Overview

### 1. Immutable `schema` vs. Mutable Runtime Tuning

- **`schema`** defines *what* migrates for a single source-to-target database pair and *how* documents are shaped (`migrationId`, `stateDir`, `source`, `target`, `collections`, `indexes`, `transforms`). FireSync hashes the resolved, sanitized `schema` (plus `cdc.streamPartitions`) into `schema_snapshot.json` inside `schema.stateDir` before writing the first document so unsafe mid-run drift fails closed on restart.
  - **`schema.migrationId`** (optional) provides a stable timestamped slug (for example, `"orders-prod-20260412-143000z"`) for logs, telemetry, and scoping `<stateDir>/<migrationId>/` when multiple migrations share a bucket; if omitted, FireSync auto-generates `<database>-<YYYYMMDD-HHMMSSz>-<short-uuid>` on first run and freezes it in `schema_snapshot.json`.
  - **File-only credentials & TLS by default:** `source` and `target` require `connectionStringFile` (no plaintext `connectionString` in the config file); insecure transport opt-in is CLI-only (`--allow-insecure-transport`) so it cannot be committed to source control.
  - **`schema.target.requireEmpty`** (default `true`) enforces a fresh-start preflight check when `schema_snapshot.json` does not yet exist in `stateDir`. Once started (including crash/resume and backfill-to-CDC overlap), FireSync always upserts on `_id` duplicates; setting `requireEmpty: false` allows starting fresh over an already-populated target database and upserting matching `_id` values. Automatically bypassed on resume and in CDC-only mode (`backfill.mode == "disabled"`).
  - **Excluded from `schemaHash`:** credentials/userinfo, `connectionStringFile` paths, URI query parameters, `target.requireEmpty` (preflight-only), `schema.stateDir`, and external catalog `file` paths (so credentials can rotate and state/catalog files can be relocated without false drift).
- **Top-level runtime blocks** (`indexes`, `backfill`, `cdc`, `retry`, `dlq`, `logging`, `telemetry`, `verify`) are optional with sane defaults and safe to tune across restarts — with two operational boundaries:
  - `cdc.streamPartitions` is immutable mid-run in v1.0 (included in `schemaHash`).
  - `backfill.local.maxReadPartitions` should not be changed mid-backfill resume.
  - Internal safety and performance mechanics (batch ordering, distinct-`_id` grouping, contention batch splitting, backoff schedule, work-stealing splits, checkpoint cadence, and Firestore index concurrency of `1`) are managed automatically and intentionally omitted from config.

### 2. Stage Orchestration Modes (`indexes`, `backfill`, `cdc`)

Each migration stage supports `mode`: `"automatic"`, `"manual"`, or `"disabled"`:

- **`backfill.mode`** (default `"automatic"`): `"automatic"` starts backfill after resume-token capture; `"manual"` waits for explicit `firesync backfill start`; `"disabled"` selects **CDC-only mode** (lifts the backfill-complete gate on CDC, bypasses `target.requireEmpty`, disallows `collections.rename`, and requires any `schema.indexes.include[]` entry to use `buildTiming: "manual"`).
- **`cdc.mode`** (default `"automatic"`): `"automatic"` starts CDC automatically once backfill reaches `COMPLETED` (or immediately when `backfill.mode == "disabled"`); `"manual"` waits for `firesync cdc start` (still blocked until backfill completes unless `backfill.mode == "disabled"`); `"disabled"` selects **backfill-only mode** (skips resume-token capture).
- **`cdc.startAt`** (CDC-only): optional starting position (`type: now`, `type: timestamp` with RFC-3339 offset `value`, or `type: resumeTokenFile` with path `value`). Rejected unless `backfill.mode == "disabled"` and `cdc.mode != "disabled"`; fail-closed on invalid timestamps or unreadable token files.
- **`cdc.fullDocumentMode`**: `"updateLookup"` (default; MongoDB 4.0+) or `"postImage"` (MongoDB 6.0+ post-images; maps to MongoDB driver `fullDocument: "required"` and fails fast if pre/post-images are disabled on any migrated collection). Modes that can emit null `fullDocument` payloads on updates are intentionally excluded.
- **`indexes.mode`** (default `"manual"`): `"manual"` expects explicit `firesync index apply --phase ...`; `"automatic"` runs `beforeBackfill`/`afterBackfill` phases around backfill (only valid when `backfill.mode == "automatic"`; indexes with `buildTiming: "manual"` are still skipped); `"disabled"` skips index sync.

### 3. Symmetric `collections` and `indexes` Catalogs

Both `collections` and `indexes` support concise inline rules or an optional external `file` (local relative path or `gs://...` URI, in YAML or JSON) using the identical schema:

- **`collections`:** either `file: ...` **or** inline `include` / `exclude` / `rename`. Omitting `include` migrates all non-excluded collections. `rename` is only supported when backfilling (`backfill.mode != "disabled"`). All other references (`indexes`, DLQ, `verify`) use source collection names.
- **`indexes`:** either `file: ...` **or** inline `include: [...]` with ordered `key` arrays (`- field: ...` / `order: 1`) so compound index field order survives Go decoding and canonical hashing. Use `indexes.file` for large index catalogs (50–1,000+ indexes).

### 4. Deterministic `_id` and Field Transforms, DLQ, and Verify

- **`transforms.documentId`** restricts `supportedTypes` to a subset of the 8 BSON `_id` types natively supported by Firestore with MongoDB compatibility (`objectId`, `string`, `int`, `long`, `double`, `binData`, `object`, `bool`), prevents `preserveOriginalField` from using `_id` or Firestore-reserved patterns, caps `oversized.maxBytes` at `1500`, and evaluates rules in deterministic order: `unsupportedType`/`byType` → `reserved` → `oversized`.
- **`transforms.fields.longFieldName`** caps `maxBytes` at `1500` UTF-8 bytes; empty field names (`""`) are natively preserved by Firestore with MongoDB compatibility.
- **`dlq`** splits records under `<stateDir>/dlq/` into `retryable/` (transient write failures replayed by `firesync retry-dlq`) and `permanent/` (deterministic failures such as transform DLQ rules, unique secondary-index `E11000` collisions, or oversized documents), with a `dlq.maxErrors` circuit breaker (default `10000`, `0` = unlimited).
- **`verify`** uses `samplePercent` (`0` = count-only, `100` = full comparison), `onUnresolvedDlq` (`"exclude_and_warn"` default, or `"fail"` as a strict cutover gate), and optional `maxMismatches`.

## Example & Alternate Mode Snippets

See [`example_config.yaml`](example_config.yaml) for the complete, inline-commented v1 configuration (validated directly in `schema_test.go`).

### External catalog files (`collections.file` / `indexes.file`)
```yaml
schema:
  collections:
    file: ./collections.yaml   # YAML or JSON matching firesync-collections.v1.schema.json
  indexes:
    file: ./indexes.yaml       # YAML or JSON matching firesync-indexes.v1.schema.json
```

### Backfill-only vs. CDC-only orchestration modes
```yaml
# Backfill-only (skips resume-token capture and CDC):
backfill:
  mode: automatic
cdc:
  mode: disabled

# CDC-only (skips backfill, lifts the backfill == COMPLETED gate on CDC,
# bypasses target.requireEmpty, disallows schema.collections.rename, and
# requires any schema.indexes.include[] entry to use buildTiming: manual):
backfill:
  mode: disabled
cdc:
  mode: automatic
  startAt:
    type: timestamp
    value: "2026-09-01T00:00:00Z"
```
