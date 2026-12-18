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

func TestScanSourceDirWithOptions_FlagOffInvarianceAndFlagOnCommands(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	src := strings.Join([]string{
		`const bucket = new GridFSBucket(db, { bucketName: "uploads" });`,
		`await db.collection("orders").mapReduce(mapFn, reduceFn, { out: "totals" });`,
		`await db.command({ collMod: "orders", validator: {} });`,
		`await db.collection("a").renameCollection("b");`,
		`const q1 = { $where: "this.a > 1" };`,
		`const q2 = { $where: "this.b > 2" };`,
		`// Plain English comment mentioning group and eval and top must NOT trigger.`,
	}, "\n")
	if err := os.WriteFile(filepath.Join(dir, "service.js"), []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}

	off, err := ScanSourceDirRedacted(dir, 0, nil)
	if err != nil {
		t.Fatalf("flag-off scan error: %v", err)
	}
	if len(off.CommandsFound) != 0 || len(off.SampleLocationLists) != 0 {
		t.Errorf("flag-off populated compat scan fields: cmds=%v lists=%v", off.CommandsFound, off.SampleLocationLists)
	}
	if off.OperatorsFound["$where"] != 2 {
		t.Errorf("flag-off OperatorsFound[$where] = %d, want 2", off.OperatorsFound["$where"])
	}

	on, err := ScanSourceDirWithOptions(dir, ScanOptions{CheckCompatibility: true})
	if err != nil {
		t.Fatalf("flag-on scan error: %v", err)
	}
	for _, cmd := range []string{"GridFS", "mapReduce", "collMod", "renameCollection"} {
		if on.CommandsFound[cmd] != 1 {
			t.Errorf("CommandsFound[%q] = %d, want 1 (all=%v)", cmd, on.CommandsFound[cmd], on.CommandsFound)
		}
		if len(on.SampleLocationLists[cmd]) != 1 {
			t.Errorf("SampleLocationLists[%q] = %v, want 1 location", cmd, on.SampleLocationLists[cmd])
		}
	}
	if len(on.SampleLocationLists["$where"]) != 2 {
		t.Errorf("SampleLocationLists[$where] = %v, want 2 locations", on.SampleLocationLists["$where"])
	}

	// Under anonymization, all sample location lists must redact file paths.
	red := anonymize.New(true, "scan-salt")
	onRed, err := ScanSourceDirWithOptions(dir, ScanOptions{Redactor: red, CheckCompatibility: true})
	if err != nil {
		t.Fatalf("flag-on redacted scan error: %v", err)
	}
	for tok, locs := range onRed.SampleLocationLists {
		for _, loc := range locs {
			if strings.Contains(loc, "service.js") {
				t.Errorf("redacted SampleLocationLists[%q] leaked filename: %q", tok, loc)
			}
			if !strings.HasPrefix(loc, "path_") {
				t.Errorf("redacted SampleLocationLists[%q] missing path_ prefix: %q", tok, loc)
			}
		}
	}
}
