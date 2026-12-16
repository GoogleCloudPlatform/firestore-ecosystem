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

package reportstore

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/compat"
)

func TestReportStore_PutGetLatestListAndImmutability(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	st := New(dir)

	// Empty store returns ErrNotFound without creating directories.
	if _, _, err := st.Latest(); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Latest on empty store = %v, want ErrNotFound", err)
	}
	if _, err := os.Stat(st.Dir()); !os.IsNotExist(err) {
		t.Fatalf("read-only Latest() should not create %s", st.Dir())
	}

	t1 := time.Date(2026, 12, 15, 2, 30, 0, 0, time.UTC)
	rep1 := &compat.AssessReport{
		GeneratedAt:          t1,
		ToolVersion:          "firesync assess 1.0.0",
		CompatibilityChecked: false,
	}
	id1, path1, err := st.Put(rep1)
	if err != nil {
		t.Fatalf("Put rep1: %v", err)
	}
	if id1 != "assess-20261215-023000z" {
		t.Errorf("id1 = %q, want assess-20261215-023000z", id1)
	}

	// Second report in the exact same second gets a unique immutable suffix.
	rep2 := &compat.AssessReport{
		GeneratedAt:          t1,
		ToolVersion:          "firesync assess 1.0.0",
		CompatibilityChecked: true,
		Compatibility: &compat.CompatibilityResult{
			Summary: compat.CompatibilitySummary{Status: "blocked", Blockers: 2, Warnings: 1},
		},
	}
	id2, path2, err := st.Put(rep2)
	if err != nil {
		t.Fatalf("Put rep2: %v", err)
	}
	if id2 != "assess-20261215-023000z-2" || path2 == path1 {
		t.Errorf("id2=%q path2=%q, want unique suffix distinct from %q", id2, path2, path1)
	}

	// Verify file permissions are 0600.
	if fi, err := os.Stat(path2); err != nil {
		t.Fatalf("stat %s: %v", path2, err)
	} else if fi.Mode().Perm() != 0o600 {
		t.Errorf("report file perms = %o, want 0600", fi.Mode().Perm())
	}

	latest, latestPath, err := st.Latest()
	if err != nil {
		t.Fatalf("Latest: %v", err)
	}
	if latest.ReportID != id2 || latestPath != path2 {
		t.Errorf("Latest returned %q (%s), want %q (%s)", latest.ReportID, latestPath, id2, path2)
	}

	got1, _, err := st.Get(id1)
	if err != nil {
		t.Fatalf("Get(%s): %v", id1, err)
	}
	if got1.CompatibilityChecked {
		t.Errorf("rep1 CompatibilityChecked mutated to true")
	}

	list, err := st.List()
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(list) != 2 || list[0].ReportID != id2 || list[1].ReportID != id1 {
		t.Errorf("List = %+v, want [%s, %s]", list, id2, id1)
	}

	// Path traversal attempts must be rejected.
	if _, _, err := st.Get("../evil"); err == nil {
		t.Error("expected path traversal Get to fail")
	}
	if _, _, err := st.Get(filepath.Join("..", "etc", "passwd")); err == nil {
		t.Error("expected path traversal Get to fail")
	}
}

func TestReportStore_PreSuffixedCollisionConcurrencyPrepareAndStatError(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	st := New(dir)
	t1 := time.Date(2026, 12, 15, 3, 0, 0, 0, time.UTC)

	// Put with a pre-suffixed ID collides cleanly into -3 (never invalid -2-2) and invokes beforeMarshal.
	first := &compat.AssessReport{ReportID: "assess-20261215-030000z-2", GeneratedAt: t1}
	idA, _, err := st.Put(first)
	if err != nil || idA != "assess-20261215-030000z-2" {
		t.Fatalf("first Put = (%q, %v), want assess-20261215-030000z-2", idA, err)
	}
	second := &compat.AssessReport{ReportID: "assess-20261215-030000z-2", GeneratedAt: t1}
	idB, _, err := st.PutWithPrepare(second, func(r *compat.AssessReport) {
		r.NextActions = []compat.NextAction{{Command: "firesync assess status --report-id " + r.ReportID}}
	})
	if err != nil || idB != "assess-20261215-030000z-3" {
		t.Fatalf("second PutWithPrepare = (%q, %v), want assess-20261215-030000z-3", idB, err)
	}
	loadedB, _, err := st.Get(idB)
	if err != nil {
		t.Fatalf("Get(%s) failed: %v", idB, err)
	}
	if len(loadedB.NextActions) != 1 || loadedB.NextActions[0].Command != "firesync assess status --report-id "+idB {
		t.Errorf("persisted NextActions = %+v, want final report ID %s", loadedB.NextActions, idB)
	}

	// Concurrent Puts at the identical second produce distinct immutable files with zero overwrites.
	concDir := t.TempDir()
	concStore := New(concDir)
	const workers = 8
	var wg sync.WaitGroup
	ids := make([]string, workers)
	errs := make([]error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			rep := &compat.AssessReport{GeneratedAt: t1, ToolVersion: "concurrent"}
			id, _, perr := concStore.Put(rep)
			ids[idx] = id
			errs[idx] = perr
		}(i)
	}
	wg.Wait()
	seen := make(map[string]bool)
	for i := 0; i < workers; i++ {
		if errs[i] != nil {
			t.Fatalf("worker %d Put error: %v", i, errs[i])
		}
		if seen[ids[i]] {
			t.Fatalf("duplicate report ID allocated concurrently: %q", ids[i])
		}
		seen[ids[i]] = true
	}
	items, err := concStore.List()
	if err != nil || len(items) != workers {
		t.Fatalf("List() = (%d items, %v), want %d", len(items), err, workers)
	}

	// Non-ENOENT filesystem error (file blocking reportsDir) must fail fast without looping.
	blockedRoot := t.TempDir()
	blockingFile := filepath.Join(blockedRoot, "reports")
	if err := os.WriteFile(blockingFile, []byte("not-a-dir"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := New(blockedRoot).Put(&compat.AssessReport{GeneratedAt: t1}); err == nil {
		t.Fatal("expected error when reports path is a regular file")
	}

	// Verify Parse decodes bytes directly and fills ReportPath when omitted.
	parsed, err := Parse([]byte(`{"report_id":"assess-20261215-030000z","tool_version":"v1"}`), "/tmp/example.json")
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	if parsed.ReportID != "assess-20261215-030000z" || parsed.ReportPath != "/tmp/example.json" {
		t.Errorf("Parse = %+v, want ID assess-20261215-030000z and path /tmp/example.json", parsed)
	}
}

func TestReportStore_PutWithPrepareDoesNotMutateOnWriteError(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("read-only directory permissions do not block writes as root")
	}

	root := t.TempDir()
	st := New(root)
	if err := os.MkdirAll(st.Dir(), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(st.Dir(), 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(st.Dir(), 0o700) })

	origActions := []compat.NextAction{{Command: "orig"}}
	rep := &compat.AssessReport{
		GeneratedAt: time.Date(2026, 12, 15, 4, 0, 0, 0, time.UTC),
		NextActions: origActions,
	}
	prepareCalled := false
	if _, _, err := st.PutWithPrepare(rep, func(r *compat.AssessReport) {
		prepareCalled = true
		r.NextActions = []compat.NextAction{{Command: "mutated-" + r.ReportID}}
	}); err == nil {
		t.Fatal("expected PutWithPrepare to fail on read-only reports dir")
	}
	if !prepareCalled {
		t.Fatal("expected beforeMarshal callback to be exercised on candidate copy")
	}
	if rep.ReportID != "" || rep.ReportPath != "" {
		t.Errorf("caller report mutated on error: ReportID=%q ReportPath=%q, want empty", rep.ReportID, rep.ReportPath)
	}
	if len(rep.NextActions) != 1 || rep.NextActions[0].Command != "orig" {
		t.Errorf("caller NextActions mutated on error: %+v, want [orig]", rep.NextActions)
	}
}

func TestIsReportJSON_HandlesEmptyReportIDAndRejectsCapture(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		raw  string
		want bool
	}{
		{
			name: "saved_report_with_id",
			raw:  `{"report_id":"assess-20261215-030000z"}`,
			want: true,
		},
		{
			name: "report_out_with_empty_report_id",
			raw:  `{"report_id":"","capture_schema_version":"mongo-capture/1.0","privacy_audit":{"pass":true},"capture_summary":{"collections":1}}`,
			want: true,
		},
		{
			name: "report_with_only_privacy_audit",
			raw:  `{"privacy_audit":{"pass":true}}`,
			want: true,
		},
		{
			name: "workload_capture",
			raw:  `{"schema_version":"mongo-capture/1.0","tool_version":"firesync assess 1.0.0","collections":[]}`,
			want: false,
		},
		{
			name: "null_report_fields_not_report",
			raw:  `{"report_id":"","capture_schema_version":"","privacy_audit":null,"capture_summary":null}`,
			want: false,
		},
		{
			name: "invalid_json",
			raw:  `{not-json`,
			want: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsReportJSON([]byte(tc.raw)); got != tc.want {
				t.Errorf("IsReportJSON(%s) = %v, want %v", tc.raw, got, tc.want)
			}
		})
	}
}
