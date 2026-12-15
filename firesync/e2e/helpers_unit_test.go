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

package e2e_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
)

func TestDiffDocsParityEmptyAndNilSlices(t *testing.T) {
	tests := []struct {
		name string
		want []bson.M
		got  []bson.M
	}{
		{name: "both_empty", want: []bson.M{}, got: []bson.M{}},
		{name: "want_empty_got_nil", want: []bson.M{}, got: nil},
		{name: "want_nil_got_empty", want: nil, got: []bson.M{}},
		{name: "both_nil", want: nil, got: nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if diff := diffDocsParity("coll_empty", tc.want, tc.got); diff != "" {
				t.Fatalf("diffDocsParity returned unexpected diff:\n%s", diff)
			}
		})
	}
}

func TestComputeE2EDeadlineReservesCleanupMargin(t *testing.T) {
	now := time.Date(2026, time.November, 20, 12, 0, 0, 0, time.UTC)

	t.Run("no_test_deadline_uses_max_duration", func(t *testing.T) {
		got := computeE2EDeadline(now, 8*time.Minute, time.Time{}, false)
		want := now.Add(8 * time.Minute)
		if !got.Equal(want) {
			t.Fatalf("computeE2EDeadline() = %v, want %v", got, want)
		}
	})

	t.Run("clamps_to_test_deadline_minus_cleanup_margin", func(t *testing.T) {
		testDeadline := now.Add(10 * time.Minute)
		got := computeE2EDeadline(now, 11*time.Minute, testDeadline, true)
		want := testDeadline.Add(-e2eCleanupMargin)
		if !got.Equal(want) {
			t.Fatalf("computeE2EDeadline() = %v, want %v", got, want)
		}
	})

	t.Run("keeps_shorter_max_duration_when_test_deadline_is_far", func(t *testing.T) {
		testDeadline := now.Add(20 * time.Minute)
		got := computeE2EDeadline(now, 5*time.Minute, testDeadline, true)
		want := now.Add(5 * time.Minute)
		if !got.Equal(want) {
			t.Fatalf("computeE2EDeadline() = %v, want %v", got, want)
		}
	})
}

func TestExtractActiveBackfillSplits(t *testing.T) {
	logOut := `
2026/11/20 12:00:01 INFO [bf_src_ab12.coll_a] Starting work-stealing backfill: 8 splits, 4 concurrent readers, 12 shared writers
2026/11/20 12:00:02 INFO [bf_src_ab12.coll_resume_direct] Starting work-stealing backfill: 2 splits, 2 concurrent readers, 4 shared writers
`
	if got, ok := extractActiveBackfillSplits(logOut, "bf_src_ab12", "coll_a"); !ok || got != 8 {
		t.Fatalf("extractActiveBackfillSplits(coll_a) = (%d, %v), want (8, true)", got, ok)
	}
	if got, ok := extractActiveBackfillSplits(logOut, "bf_src_ab12", "coll_resume_direct"); !ok || got != 2 {
		t.Fatalf("extractActiveBackfillSplits(coll_resume_direct) = (%d, %v), want (2, true)", got, ok)
	}
	if got, ok := extractActiveBackfillSplits(logOut, "bf_src_ab12", "coll_missing"); ok {
		t.Fatalf("extractActiveBackfillSplits(coll_missing) = (%d, true), want (0, false)", got)
	}
}

func TestResetLivePhaseCheckpoints(t *testing.T) {
	t.Run("removes_live_phase_files_in_default_state_dir_only", func(t *testing.T) {
		dir := t.TempDir()
		stateDir := defaultStateDir(dir)
		if err := os.MkdirAll(stateDir, 0o700); err != nil {
			t.Fatalf("os.MkdirAll(%q): %v", stateDir, err)
		}
		toRemove := []string{
			filepath.Join(stateDir, "initialMigrationState-global.json"),
			filepath.Join(stateDir, "resumeToken-global.json"),
			filepath.Join(stateDir, "resumeToken-global-0.json"),
		}
		toKeep := []string{
			filepath.Join(stateDir, "backfill-checkpoint-db.coll-0-of-4.json"),
			filepath.Join(dir, "config.json"),
		}
		for _, path := range append(toRemove, toKeep...) {
			if err := os.WriteFile(path, []byte("{}"), 0o600); err != nil {
				t.Fatalf("os.WriteFile(%q): %v", path, err)
			}
		}

		resetLivePhaseCheckpoints(t, dir)

		for _, path := range toRemove {
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				t.Errorf("expected %q to be removed, stat err = %v", path, err)
			}
		}
		for _, path := range toKeep {
			if _, err := os.Stat(path); err != nil {
				t.Errorf("expected %q to be preserved, stat err = %v", path, err)
			}
		}
	})

	t.Run("missing_state_dir_is_noop", func(t *testing.T) {
		dir := t.TempDir()
		resetLivePhaseCheckpoints(t, dir)
		if _, err := os.Stat(defaultStateDir(dir)); !os.IsNotExist(err) {
			t.Fatalf("expected missing state dir to remain absent, stat err = %v", err)
		}
	})
}
