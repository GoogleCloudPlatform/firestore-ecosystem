#!/usr/bin/env bash
# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Live MongoDB version compatibility test for `firesync assess` across the
# standard (v2.10.1), legacy36 (v2.1.0), and legacy26 (v1.10.6) driver variants.
#
# Usage:
#   ./scripts/test_assess_mongo_compat.sh <mongo-version> <driver-variant>
# Example:
#   ./scripts/test_assess_mongo_compat.sh 8.0 standard
#   ./scripts/test_assess_mongo_compat.sh 3.6 legacy36
#   ./scripts/test_assess_mongo_compat.sh 3.4 legacy26

set -euo pipefail

if [[ $# -ne 2 ]]; then
  echo "Usage: $0 <mongo-version> <standard|legacy36|legacy26>" >&2
  exit 2
fi

MONGO_VERSION="$1"
DRIVER_VARIANT="$2"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
FIRESYNC_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

TMP_DIR="$(mktemp -d)"
CONTAINER_NAME="firesync-assess-compat-${MONGO_VERSION//./-}-$$"
HOST_PORT=""

cleanup() {
  docker rm -f "${CONTAINER_NAME}" >/dev/null 2>&1 || true
  rm -rf "${TMP_DIR}"
}
trap cleanup EXIT

BIN_PATH="${TMP_DIR}/assess-bin"
CMD_PREFIX=()

echo "==> Building driver variant '${DRIVER_VARIANT}' for MongoDB ${MONGO_VERSION}..."
case "${DRIVER_VARIANT}" in
  standard)
    (cd "${FIRESYNC_DIR}" && go build -o "${BIN_PATH}" ./cmd/firesync)
    CMD_PREFIX=("${BIN_PATH}" "assess")
    ;;
  legacy36)
    (cd "${FIRESYNC_DIR}/legacy/mongo36" && go build -o "${BIN_PATH}" .)
    CMD_PREFIX=("${BIN_PATH}")
    ;;
  legacy26)
    (cd "${FIRESYNC_DIR}/legacy/mongo26" && go build -tags legacy26 -o "${BIN_PATH}" .)
    CMD_PREFIX=("${BIN_PATH}")
    ;;
  *)
    echo "Unsupported driver variant: ${DRIVER_VARIANT}" >&2
    exit 2
    ;;
esac

echo "==> Binary version:"
"${CMD_PREFIX[@]}" version

HOST_PORT="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()')"

IMAGE="mongo:${MONGO_VERSION}"
echo "==> Starting ${IMAGE} single-node replica set (${CONTAINER_NAME}) on 127.0.0.1:${HOST_PORT}..."
docker run -d --rm \
  --name "${CONTAINER_NAME}" \
  -p "127.0.0.1:${HOST_PORT}:${HOST_PORT}" \
  "${IMAGE}" \
  mongod --replSet rs0 --bind_ip 0.0.0.0 --port "${HOST_PORT}" --wiredTigerCacheSizeGB 0.25 >/dev/null

run_mongo_eval() {
  local expr="$1"
  if docker exec "${CONTAINER_NAME}" sh -c "command -v mongosh >/dev/null 2>&1"; then
    docker exec "${CONTAINER_NAME}" mongosh --host "127.0.0.1:${HOST_PORT}" --quiet --eval "${expr}"
  else
    docker exec "${CONTAINER_NAME}" mongo --host "127.0.0.1:${HOST_PORT}" --quiet --eval "${expr}"
  fi
}

echo "==> Waiting for mongod to accept connections..."
for _ in $(seq 1 60); do
  if run_mongo_eval "db.adminCommand('ping').ok" 2>/dev/null | grep -q "1"; then
    break
  fi
  sleep 1
done

echo "==> Initializing replica set rs0..."
run_mongo_eval "rs.initiate({_id: 'rs0', members: [{_id: 0, host: '127.0.0.1:${HOST_PORT}'}]})" >/dev/null

for _ in $(seq 1 60); do
  if run_mongo_eval "var h = db.adminCommand({isMaster: 1}); print(h.ismaster || h.isWritablePrimary ? 'PRIMARY' : 'WAIT');" 2>/dev/null | grep -q "PRIMARY"; then
    break
  fi
  sleep 1
done

MAJOR_VER="${MONGO_VERSION%%.*}"
MINOR_VER="${MONGO_VERSION#*.}"
MINOR_VER="${MINOR_VER%%.*}"

echo "==> Seeding sample collection, indexes, and workload..."
run_mongo_eval "
  var app = db.getSiblingDB('compat_app');
  app.orders.insert({customer: 'alice', status: 'open', tags: ['a', 'b'], total: 42.5, meta: {region: 'us'}});
  app.orders.insert({customer: 'bob', status: 'closed', tags: ['c'], total: 19.0, meta: {region: 'eu'}});
  app.orders.createIndex({status: 1});
  app.orders.find({status: 'open'}).toArray();
  app.orders.update({customer: 'alice'}, {\$set: {status: 'shipped'}});
" >/dev/null

EXPECT_PRE_POST="false"
if [[ "${MAJOR_VER}" -ge 6 ]]; then
  EXPECT_PRE_POST="true"
  run_mongo_eval "
    var app = db.getSiblingDB('compat_app');
    app.runCommand({collMod: 'orders', changeStreamPreAndPostImages: {enabled: true}});
  " >/dev/null
fi

MONGO_URI="mongodb://127.0.0.1:${HOST_PORT}/compat_app?directConnection=true"

echo "==> Verifying plaintext URI is rejected by default..."
if "${CMD_PREFIX[@]}" start --uri "${MONGO_URI}" --duration 1s --out "${TMP_DIR}/should_fail.json" >/dev/null 2>&1; then
  echo "ERROR: plaintext URI should have been rejected without --allow-insecure-transport" >&2
  exit 1
fi

PROFILER_ARGS=()
EXPECT_PROFILED="false"
if [[ "${MAJOR_VER}" -gt 3 ]] || [[ "${MAJOR_VER}" -eq 3 && "${MINOR_VER}" -ge 6 ]]; then
  PROFILER_ARGS=(--enable-profiler --profiler-sample-rate 1.0)
  EXPECT_PROFILED="true"
fi

# Generate background read/write activity during the short capture window.
(
  sleep 1
  for i in 1 2 3; do
    run_mongo_eval "
      var app = db.getSiblingDB('compat_app');
      app.orders.insert({customer: 'user_${i}', status: 'open', total: ${i}0});
      app.orders.find({status: 'open'}).toArray();
      app.orders.update({customer: 'user_${i}'}, {\$set: {status: 'done'}});
    " >/dev/null 2>&1 || true
    sleep 1
  done
) &
TRAFFIC_PID=$!

CAPTURE_JSON="${TMP_DIR}/workload_capture.json"
CHECKPOINT_JSONL="${TMP_DIR}/capture.jsonl"
STATE_DIR="${TMP_DIR}/state"
COMPAT_JSON="${TMP_DIR}/compat_capture.json"
COMPAT_REPORT_JSON="${TMP_DIR}/compat_report.json"

echo "==> Running live assess start (compatibility=off) against MongoDB ${MONGO_VERSION}..."
"${CMD_PREFIX[@]}" start \
  --uri "${MONGO_URI}" \
  --allow-insecure-transport \
  --db compat_app \
  --duration 4s \
  --poll-interval 1s \
  --watch-burst-duration 2s \
  --anonymize-names \
  --anonymize-salt "compat-ci-salt" \
  "${PROFILER_ARGS[@]}" \
  --checkpoint "${CHECKPOINT_JSONL}" \
  --out "${CAPTURE_JSON}" \
  --state-dir "${STATE_DIR}"

wait "${TRAFFIC_PID}" || true

echo "==> Auditing capture with assess status..."
"${CMD_PREFIX[@]}" status --input "${CAPTURE_JSON}"

echo "==> Running live assess start --compatibility against MongoDB ${MONGO_VERSION}..."
"${CMD_PREFIX[@]}" start \
  --compatibility \
  --uri "${MONGO_URI}" \
  --allow-insecure-transport \
  --db compat_app \
  --anonymize-names \
  --anonymize-salt "compat-ci-salt" \
  --out "${COMPAT_JSON}" \
  --report-out "${COMPAT_REPORT_JSON}" \
  --state-dir "${STATE_DIR}" \
  --json >/dev/null

echo "==> Reading latest report via assess status (ReportStore)..."
"${CMD_PREFIX[@]}" status --state-dir "${STATE_DIR}" >/dev/null

echo "==> Verifying profiler level restored to 0..."
if [[ "${EXPECT_PROFILED}" == "true" ]]; then
  PROF_LEVEL="$(run_mongo_eval "print(db.getSiblingDB('compat_app').runCommand({profile: -1}).was)" | tr -d '[:space:]')"
  if [[ "${PROF_LEVEL}" != "0" ]]; then
    echo "ERROR: profiler level was not restored to 0 (got ${PROF_LEVEL})" >&2
    exit 1
  fi
fi

echo "==> Validating capture schema, metadata, compatibility gating, and anonymization..."
python3 - "${CAPTURE_JSON}" "${COMPAT_JSON}" "${COMPAT_REPORT_JSON}" "${MONGO_VERSION}" "${EXPECT_PRE_POST}" "${EXPECT_PROFILED}" <<'PY'
import json
import sys

path, compat_path, report_path, want_ver, want_pre_post, want_profiled = sys.argv[1:7]
with open(path, "r", encoding="utf-8") as f:
    raw = f.read()
data = json.loads(raw)

assert data["schema_version"] == "mongo-capture/1.0", f"schema_version={data.get('schema_version')}"
assert data["anonymized"] is True, "expected anonymized=true"
assert not data.get("compatibility_collected"), "flag-off capture must not set compatibility_collected"
for secret in ("compat_app", "orders", "alice", "shipped"):
    assert secret not in raw, f"anonymized capture leaked raw string {secret!r}"

with open(compat_path, "r", encoding="utf-8") as f:
    compat_raw = f.read()
compat_data = json.loads(compat_raw)
assert compat_data.get("compatibility_collected") is True, "flag-on capture missing compatibility_collected=true"
for secret in ("compat_app", "orders", "alice", "shipped"):
    assert secret not in compat_raw, f"anonymized compat capture leaked raw string {secret!r}"

with open(report_path, "r", encoding="utf-8") as f:
    rep = json.loads(f.read())
assert rep.get("compatibility_checked") is True and rep.get("compatibility") is not None, "compat report missing compatibility section"

cluster = data["cluster"]
assert cluster["mongodb_version"].startswith(want_ver), (
    f"mongodb_version={cluster['mongodb_version']!r} does not start with {want_ver!r}"
)
assert cluster["topology_type"] == "replicaset", f"topology_type={cluster['topology_type']!r}"
assert cluster.get("oplog_window_seconds", 0) >= 0, "negative oplog_window_seconds"

colls = data["collections"]
assert len(colls) >= 1, f"expected >= 1 collection, got {len(colls)}"
assert colls[0]["document_count"] >= 2, f"document_count={colls[0]['document_count']}"
assert len(colls[0].get("doc_samples", [])) >= 1, "missing doc_samples"
assert len(colls[0].get("indexes", [])) >= 2, f"expected _id_ + status_1 indexes, got {colls[0].get('indexes')}"

if want_pre_post == "true":
    assert any(c.get("has_pre_and_post_images") for c in colls), "expected has_pre_and_post_images=true on MongoDB 6.0+"

snaps = data["snapshots"]
assert len(snaps) >= 2, f"expected >= 2 snapshots, got {len(snaps)}"

if want_profiled == "true":
    qp = data["query_profile"]
    assert qp["total_sampled_ops"] > 0, f"expected profiled ops > 0, got {qp}"

print(f"PASS: MongoDB {cluster['mongodb_version']} ({len(colls)} coll, {len(snaps)} snaps, {data['query_profile']['total_sampled_ops']} profiled ops)")
PY
