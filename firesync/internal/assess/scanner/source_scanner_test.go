// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package scanner

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
)

func TestScanSourceDirCollectsNeutralOperators(t *testing.T) {
	dir := t.TempDir()
	sample := filepath.Join(dir, "queries.js")
	code := `
db.orders.aggregate([
  { "$match": { status: { "$in": ["open", "pending"] } } },
  { "$graphLookup": { from: "orders", startWith: "$parent" } },
  { "$text": { "$search": "widgets" } },
  { $merge: { into: "archive" } }
]);
const msg = ` + "`hello ${userName}`" + `;
`
	if err := os.WriteFile(sample, []byte(code), 0o600); err != nil {
		t.Fatalf("write sample: %v", err)
	}

	res, err := ScanSourceDirRedacted(dir, 0, nil)
	if err != nil {
		t.Fatalf("ScanSourceDir: %v", err)
	}
	if res.FilesScanned != 1 {
		t.Fatalf("expected 1 file scanned, got %d", res.FilesScanned)
	}
	for _, op := range []string{"$match", "$in", "$graphLookup", "$text", "$search", "$merge"} {
		if res.OperatorsFound[op] < 1 {
			t.Fatalf("expected operator %s in OperatorsFound, got %+v", op, res.OperatorsFound)
		}
	}
	if res.OperatorsFound["$userName"] != 0 {
		t.Errorf("JS template variable should not be matched: %+v", res.OperatorsFound)
	}
	if res.SampleLocations["$graphLookup"] == "" {
		t.Fatalf("expected sample location for $graphLookup")
	}
}

func TestScanSourceDirMultiLanguageSkipAndEdgeCases(t *testing.T) {
	dir := t.TempDir()

	files := map[string]string{
		"repo.go": `package repo
var pipe = bson.A{bson.D{{Key: "$lookup", Value: bson.D{{Key: "from", Value: "users"}}}}}
`,
		"analytics.py": `
pipeline = [
    {"$facet": {"by_cat": [{"$bucketAuto": {"groupBy": "$price", "buckets": 4}}]}},
    {"$unionWith": "archive"}
]
`,
		"Dao.java": `
Bson filter = new Document("$where", "this.a > this.b");
Bson stage = new Document("$geoNear", new Document());
`,
		"query.php": `<?php
$in = [1, 2, 3];
$where = "local_var";
$res = $cond ? $where : $in;
$mongoFilter = ["$where" => "this.x > 1", '$expr' => ['$gt' => ['$a', '$b']]];
`,
		"pipeline.yaml": `
stages:
  - $match:
      status: open
  - $unwind: "$items"
`,
		"schema.json": `{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "$id": "https://example.com/order.schema.json",
  "$ref": "#/definitions/item",
  "$jsonSchema": {"bsonType": "object"}
}`,
		"notes.txt": `"$where" should be ignored in .txt files`,
	}

	for rel, content := range files {
		p := filepath.Join(dir, rel)
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatalf("write %s: %v", rel, err)
		}
	}

	// Skipped directory: node_modules must not be scanned.
	nmDir := filepath.Join(dir, "node_modules", "pkg")
	if err := os.MkdirAll(nmDir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(nmDir, "ignored.js"), []byte(`const q = {"$function": {}};`), 0o600); err != nil {
		t.Fatal(err)
	}

	// Oversized file (> 2 MiB) must be skipped cleanly.
	bigContent := strings.Repeat("// padding line\n", 140000) + `const q = {"$accumulator": {}};`
	if len(bigContent) <= 2*1024*1024 {
		t.Fatalf("expected >2 MiB test file, got %d bytes", len(bigContent))
	}
	if err := os.WriteFile(filepath.Join(dir, "huge.js"), []byte(bigContent), 0o600); err != nil {
		t.Fatal(err)
	}

	res, err := ScanSourceDirRedacted(dir, 0, nil)
	if err != nil {
		t.Fatalf("ScanSourceDir: %v", err)
	}
	// 6 supported files (.go, .py, .java, .php, .yaml, .json); excludes .txt, node_modules, and >2 MiB huge.js.
	if res.FilesScanned != 6 {
		t.Fatalf("FilesScanned = %d, want 6", res.FilesScanned)
	}

	wantOps := []string{"$lookup", "$facet", "$bucketAuto", "$unionWith", "$where", "$geoNear", "$expr", "$gt", "$match", "$unwind", "$jsonSchema"}
	for _, op := range wantOps {
		if res.OperatorsFound[op] < 1 {
			t.Errorf("expected operator %s to be detected, OperatorsFound=%+v", op, res.OperatorsFound)
		}
	}

	// PHP variables ($in, unquoted $where) must NOT create false positives; JSON Schema tokens & skipped files must not appear.
	if res.OperatorsFound["$in"] != 0 {
		t.Errorf("PHP variable $in should not be flagged, got %d", res.OperatorsFound["$in"])
	}
	if res.OperatorsFound["$where"] != 2 {
		t.Errorf("$where count = %d, want 2 (1 Java + 1 quoted PHP, not unquoted PHP variable)", res.OperatorsFound["$where"])
	}
	for _, ignored := range []string{"$schema", "$id", "$ref", "$function", "$accumulator"} {
		if res.OperatorsFound[ignored] != 0 {
			t.Errorf("token %s should be ignored/skipped, got count %d", ignored, res.OperatorsFound[ignored])
		}
	}

	// Single-file input path support.
	singlePath := filepath.Join(dir, "repo.go")
	singleRes, err := ScanSourceDirRedacted(singlePath, 0, nil)
	if err != nil {
		t.Fatalf("ScanSourceDir(single file): %v", err)
	}
	if singleRes.FilesScanned != 1 || singleRes.OperatorsFound["$lookup"] != 1 {
		t.Fatalf("single-file scan mismatch: %+v", singleRes)
	}
	if !strings.HasPrefix(singleRes.SampleLocations["$lookup"], "repo.go:") {
		t.Errorf("unexpected single-file sample location: %q", singleRes.SampleLocations["$lookup"])
	}
}

func TestScanSourceDirTwoCharUnquotedOpsLongLinesAndRedaction(t *testing.T) {
	dir := t.TempDir()
	// 1. Unquoted 2-character JS/YAML operators ($in, $eq, $ne, $gt, $lt, $or)
	jsPath := filepath.Join(dir, "filters.ts")
	jsCode := `export const q = { $or: [{ status: { $in: ["a", "b"] } }, { age: { $gt: 18, $lt: 65, $ne: 30, $eq: 25 } }] };`
	if err := os.WriteFile(jsPath, []byte(jsCode), 0o600); err != nil {
		t.Fatalf("write filters.ts: %v", err)
	}

	// 2. Minified single-line JS exceeding 1 MiB (would fail bufio.Scanner's 1 MiB cap)
	minPath := filepath.Join(dir, "bundle.min.js")
	minLine := strings.Repeat("var x=1;", 140000) + `db.c.aggregate([{$graphLookup:{from:"c"}}]);`
	if len(minLine) <= 1024*1024 {
		t.Fatalf("expected >1 MiB line, got %d bytes", len(minLine))
	}
	if err := os.WriteFile(minPath, []byte(minLine), 0o600); err != nil {
		t.Fatalf("write bundle.min.js: %v", err)
	}

	got, err := ScanSourceDirRedacted(dir, 0, nil)
	if err != nil {
		t.Fatalf("ScanSourceDir: %v", err)
	}
	for _, op := range []string{"$or", "$in", "$gt", "$lt", "$ne", "$eq", "$graphLookup"} {
		if got.OperatorsFound[op] < 1 {
			t.Errorf("OperatorsFound[%s] = %d, want >= 1 (all=%+v)", op, got.OperatorsFound[op], got.OperatorsFound)
		}
	}

	// 3. Redacted scan must never leak root dir or filenames.
	red := anonymize.New(true, "scan-salt")
	gotRed, err := ScanSourceDirRedacted(dir, 0, red)
	if err != nil {
		t.Fatalf("ScanSourceDirRedacted: %v", err)
	}
	if strings.Contains(gotRed.RootDir, dir) || !strings.HasPrefix(gotRed.RootDir, "path_") {
		t.Errorf("RootDir = %q, want redacted path_* without %q", gotRed.RootDir, dir)
	}
	for op, loc := range gotRed.SampleLocations {
		if strings.Contains(loc, "filters.ts") || strings.Contains(loc, "bundle.min.js") {
			t.Errorf("SampleLocations[%s] = %q leaked raw filename", op, loc)
		}
		if !strings.HasPrefix(loc, "path_") || !strings.Contains(loc, ":") {
			t.Errorf("SampleLocations[%s] = %q, want path_<hash>:<line>", op, loc)
		}
	}

	// 4. Redacted scan must filter arbitrary non-MQL $tokens and redact missing-path errors.
	propFile := filepath.Join(dir, "proprietary.ts")
	propCode := `const x = { "$mySecretVendorToken": 1, "$match": { status: "ok" } };`
	if err := os.WriteFile(propFile, []byte(propCode), 0o600); err != nil {
		t.Fatalf("write proprietary.ts: %v", err)
	}
	gotRedProp, err := ScanSourceDirRedacted(propFile, 0, red)
	if err != nil {
		t.Fatalf("ScanSourceDirRedacted(%q) error = %v", propFile, err)
	}
	if gotRedProp.OperatorsFound["$mySecretVendorToken"] != 0 {
		t.Errorf("ScanSourceDirRedacted leaked non-MQL token: %+v", gotRedProp.OperatorsFound)
	}
	if gotRedProp.OperatorsFound["$match"] != 1 {
		t.Errorf("ScanSourceDirRedacted($match) = %d, want 1", gotRedProp.OperatorsFound["$match"])
	}
	missingPath := filepath.Join(dir, "secret_customer_missing_dir")
	_, missingErr := ScanSourceDirRedacted(missingPath, 0, red)
	if missingErr == nil || strings.Contains(missingErr.Error(), "secret_customer_missing_dir") {
		t.Errorf("ScanSourceDirRedacted(missing) err = %v, want non-nil error with redacted path", missingErr)
	}
}

func TestScanSourceDir_SkipsSymlinks(t *testing.T) {
	t.Parallel()

	outsideDir := t.TempDir()
	secretFile := filepath.Join(outsideDir, "outside.js")
	if err := os.WriteFile(secretFile, []byte(`const q = {"$function": {}};`), 0o600); err != nil {
		t.Fatalf("WriteFile outside.js: %v", err)
	}

	scanDir := t.TempDir()
	localFile := filepath.Join(scanDir, "local.js")
	if err := os.WriteFile(localFile, []byte(`const q = {"$match": {}};`), 0o600); err != nil {
		t.Fatalf("WriteFile local.js: %v", err)
	}
	linkPath := filepath.Join(scanDir, "escaped.js")
	if err := os.Symlink(secretFile, linkPath); err != nil {
		t.Skipf("symlinks unavailable in test environment: %v", err)
	}

	got, err := ScanSourceDirRedacted(scanDir, 0, nil)
	if err != nil {
		t.Fatalf("ScanSourceDir: %v", err)
	}
	if got.FilesScanned != 1 {
		t.Errorf("FilesScanned = %d, want 1 (symlink must be skipped)", got.FilesScanned)
	}
	if got.OperatorsFound["$function"] != 0 {
		t.Errorf("OperatorsFound[$function] = %d, want 0 (must not follow symlink outside root)", got.OperatorsFound["$function"])
	}
	if got.OperatorsFound["$match"] != 1 {
		t.Errorf("OperatorsFound[$match] = %d, want 1", got.OperatorsFound["$match"])
	}

	// Single-file symlink target must also be skipped cleanly.
	singleGot, err := ScanSourceDirRedacted(linkPath, 0, nil)
	if err != nil {
		t.Fatalf("ScanSourceDir(symlink): %v", err)
	}
	if singleGot.FilesScanned != 0 || singleGot.OperatorsFound["$function"] != 0 {
		t.Errorf("ScanSourceDir(symlink) = %+v, want 0 scanned files", singleGot)
	}
}
