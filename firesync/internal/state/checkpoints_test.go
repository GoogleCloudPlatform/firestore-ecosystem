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

package state

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
)

func newTestCheckpointSet(partitions ...PartitionResumeToken) CDCCheckpointSet {
	return CDCCheckpointSet{
		HashVersion:     CurrentPartitioningHashVersion,
		TotalPartitions: len(partitions),
		Partitions:      partitions,
	}
}

func TestCommitAndLoadCDCCheckpoints_LifecycleAndIsolation(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	store, err := Open(stateDir)
	if err != nil {
		t.Fatalf("Open(%q) error = %v", stateDir, err)
	}
	defer func() { _ = store.Close() }()

	if err := store.RecordStep(0, "backfill", StepRecord{State: StepCompleted}); err != nil {
		t.Fatalf("RecordStep(0, backfill) error = %v", err)
	}

	pastTime := time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC)
	nonUTC := time.FixedZone("UTC+5", 5*60*60)
	tsNonUTC := time.Date(2026, 5, 1, 17, 34, 56, 0, nonUTC)
	paddedToken := "  token-with-padding\t "

	gen1Input := newTestCheckpointSet(
		PartitionResumeToken{PartitionIndex: 1, Data: "tok-1", Source: ResumeTokenSourceInitialCapture},
		PartitionResumeToken{PartitionIndex: 0, Data: paddedToken, Timestamp: tsNonUTC, Source: ResumeTokenSourceInitialCapture},
	)
	gen1Input.Generation = 42
	gen1Input.UpdatedAt = pastTime

	beforeGen1 := time.Now().UTC().Round(0)
	committed1, err := store.CommitCDCCheckpoints(0, gen1Input)
	afterGen1 := time.Now().UTC().Round(0)
	if err != nil {
		t.Fatalf("CommitCDCCheckpoints(0, gen1) error = %v", err)
	}

	if committed1.Generation != 1 {
		t.Errorf("committed1.Generation = %d, want 1", committed1.Generation)
	}
	if committed1.UpdatedAt.Before(beforeGen1) || committed1.UpdatedAt.After(afterGen1) || committed1.UpdatedAt.Location() != time.UTC {
		t.Errorf("committed1.UpdatedAt = %v, want UTC in [%v, %v]", committed1.UpdatedAt, beforeGen1, afterGen1)
	}
	if committed1.Partitions[0].Data != paddedToken {
		t.Errorf("committed1.Partitions[0].Data = %q, want verbatim %q", committed1.Partitions[0].Data, paddedToken)
	}
	if !committed1.Partitions[0].Timestamp.Equal(tsNonUTC) || committed1.Partitions[0].Timestamp.Location() != time.UTC {
		t.Errorf("committed1.Partitions[0].Timestamp = %v, want UTC %v", committed1.Partitions[0].Timestamp, tsNonUTC.UTC())
	}
	if !committed1.Partitions[1].Timestamp.IsZero() {
		t.Errorf("committed1.Partitions[1].Timestamp = %v, want zero", committed1.Partitions[1].Timestamp)
	}

	// Verify caller input slice was not mutated in place.
	if gen1Input.Partitions[0].PartitionIndex != 1 {
		t.Errorf("caller input slice mutated: partition[0].PartitionIndex = %d, want 1", gen1Input.Partitions[0].PartitionIndex)
	}

	// Verify sibling manifest fields preserved and ActiveCheckpointGen incremented.
	pm1, ok := store.PairManifest(0)
	if !ok {
		t.Fatalf("PairManifest(0) ok = false, want true")
	}
	if pm1.ActiveEpoch != 1 || pm1.ActiveCheckpointGen != 1 || pm1.Steps["backfill"].State != StepCompleted {
		t.Errorf("PairManifest(0) after gen1 = %+v, want ActiveEpoch=1 ActiveCheckpointGen=1 backfill=completed", pm1)
	}
	if !pm1.UpdatedAt.Equal(committed1.UpdatedAt) {
		t.Errorf("PairManifest(0).UpdatedAt = %v, want %v", pm1.UpdatedAt, committed1.UpdatedAt)
	}

	valid, err := store.HasValidResumeToken(0)
	if err != nil || !valid {
		t.Errorf("HasValidResumeToken(0) after gen1 = (%v, %v), want (true, nil)", valid, err)
	}
	advanced, reason, err := store.HasCDCAdvanced(0)
	if err != nil || advanced || reason != "" {
		t.Errorf("HasCDCAdvanced(0) after gen1 = (%v, %q, %v), want (false, \"\", nil)", advanced, reason, err)
	}

	// Commit gen 2 with unsorted [2, 0, 1] and stale caller metadata.
	gen2Input := newTestCheckpointSet(
		PartitionResumeToken{PartitionIndex: 2, Data: "tok-2", Timestamp: tsNonUTC, Source: ResumeTokenSourceCDCCheckpoint},
		PartitionResumeToken{PartitionIndex: 0, Data: paddedToken, Source: ResumeTokenSourceInitialCapture},
		PartitionResumeToken{PartitionIndex: 1, Data: "tok-1b", Timestamp: tsNonUTC, Source: ResumeTokenSourceCDCCheckpoint},
	)
	gen2Input.Generation = 99
	gen2Input.UpdatedAt = pastTime

	committed2, err := store.CommitCDCCheckpoints(0, gen2Input)
	if err != nil {
		t.Fatalf("CommitCDCCheckpoints(0, gen2) error = %v", err)
	}
	if committed2.Generation != 2 {
		t.Errorf("committed2.Generation = %d, want 2", committed2.Generation)
	}
	if !committed2.UpdatedAt.After(pastTime) || committed2.UpdatedAt.Location() != time.UTC {
		t.Errorf("committed2.UpdatedAt = %v, want authoritative UTC time after %v", committed2.UpdatedAt, pastTime)
	}
	for i, p := range committed2.Partitions {
		if p.PartitionIndex != i {
			t.Errorf("committed2.Partitions[%d].PartitionIndex = %d, want %d", i, p.PartitionIndex, i)
		}
	}

	// Mutate returned slice to confirm returned slice isolation.
	savedData := committed2.Partitions[0].Data
	committed2.Partitions[0].Data = "mutated-by-caller"

	loaded, found, err := store.LoadCDCCheckpoints(0)
	if err != nil || !found {
		t.Fatalf("LoadCDCCheckpoints(0) = (_, %v, %v), want (set, true, nil)", found, err)
	}
	committed2.Partitions[0].Data = savedData
	if diff := cmp.Diff(committed2, loaded); diff != "" {
		t.Errorf("LoadCDCCheckpoints(0) diff (-want +got):\n%s", diff)
	}

	// Verify read-only reopen round-trip.
	roStore, err := Open(stateDir, WithReadOnly(true))
	if err != nil {
		t.Fatalf("Open(readOnly=true) error = %v", err)
	}
	defer func() { _ = roStore.Close() }()

	roLoaded, roFound, err := roStore.LoadCDCCheckpoints(0)
	if err != nil || !roFound {
		t.Fatalf("roStore.LoadCDCCheckpoints(0) = (_, %v, %v), want (set, true, nil)", roFound, err)
	}
	if diff := cmp.Diff(committed2, roLoaded); diff != "" {
		t.Errorf("roStore.LoadCDCCheckpoints(0) diff (-want +got):\n%s", diff)
	}

	adv2, reason2, err := roStore.HasCDCAdvanced(0)
	wantReason := "checkpoint g0002 partition 1 has source=cdc_checkpoint (timestamp 2026-05-01T12:34:56Z)"
	if err != nil || !adv2 || reason2 != wantReason {
		t.Errorf("roStore.HasCDCAdvanced(0) = (%v, %q, %v), want (true, %q, nil)", adv2, reason2, err, wantReason)
	}

	epochDir, err := store.EpochDir(0, 1)
	if err != nil {
		t.Fatalf("EpochDir(0, 1) error = %v", err)
	}
	assertNoTempFiles(t, stateDir)
	assertNoTempFiles(t, epochDir)
}

func TestCDCCheckpoints_AbsentAndCheckpointPath(t *testing.T) {
	missingDir := filepath.Join(t.TempDir(), "missing-state")
	roStore, err := Open(missingDir, WithReadOnly(true))
	if err != nil {
		t.Fatalf("Open(missingDir, readOnly=true) error = %v", err)
	}
	defer func() { _ = roStore.Close() }()

	got, found, err := roStore.LoadCDCCheckpoints(0)
	if err != nil || found || !cmp.Equal(got, CDCCheckpointSet{}) {
		t.Errorf("LoadCDCCheckpoints(0) on missing store = (%+v, %v, %v), want (zero, false, nil)", got, found, err)
	}
	valid, err := roStore.HasValidResumeToken(0)
	if err != nil || valid {
		t.Errorf("HasValidResumeToken(0) on missing store = (%v, %v), want (false, nil)", valid, err)
	}
	adv, reason, err := roStore.HasCDCAdvanced(0)
	if err != nil || adv || reason != "" {
		t.Errorf("HasCDCAdvanced(0) on missing store = (%v, %q, %v), want (false, \"\", nil)", adv, reason, err)
	}

	p4, err := roStore.CheckpointPath(0, 1, 1)
	if err != nil {
		t.Fatalf("CheckpointPath(0, 1, 1) error = %v", err)
	}
	wantP4 := filepath.Join(missingDir, "pairs", "pair0", "epochs", "e0001", "cdc-checkpoints-g0001.json")
	if p4 != wantP4 {
		t.Errorf("CheckpointPath(0, 1, 1) = %q, want %q", p4, wantP4)
	}

	p5, err := roStore.CheckpointPath(2, 2, 10000)
	if err != nil {
		t.Fatalf("CheckpointPath(2, 2, 10000) error = %v", err)
	}
	wantP5 := filepath.Join(missingDir, "pairs", "pair2", "epochs", "e0002", "cdc-checkpoints-g10000.json")
	if p5 != wantP5 {
		t.Errorf("CheckpointPath(2, 2, 10000) = %q, want %q", p5, wantP5)
	}

	if _, statErr := os.Stat(missingDir); !os.IsNotExist(statErr) {
		t.Errorf("read-only queries created %q on disk (stat err = %v)", missingDir, statErr)
	}

	// Also verify ActiveCheckpointGen == 0 after EnsurePairEpoch.
	rwDir := filepath.Join(t.TempDir(), "rw-state")
	rwStore, err := Open(rwDir)
	if err != nil {
		t.Fatalf("Open(%q) error = %v", rwDir, err)
	}
	defer func() { _ = rwStore.Close() }()

	if _, err := rwStore.EnsurePairEpoch(0); err != nil {
		t.Fatalf("EnsurePairEpoch(0) error = %v", err)
	}
	got, found, err = rwStore.LoadCDCCheckpoints(0)
	if err != nil || found || !cmp.Equal(got, CDCCheckpointSet{}) {
		t.Errorf("LoadCDCCheckpoints(0) with gen=0 = (%+v, %v, %v), want (zero, false, nil)", got, found, err)
	}
}

func TestLoadCDCCheckpoints_SortsDiskPartitionsAndNormalizesTimestamps(t *testing.T) {
	stateDir := t.TempDir()
	manifestJSON := `{"schemaVersion":1,"pairs":{"pair0":{"activeEpoch":1,"activeCheckpointGen":1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1}}}`
	if err := os.WriteFile(filepath.Join(stateDir, ManifestFileName), []byte(manifestJSON), FilePerm); err != nil {
		t.Fatalf("write manifest.json error = %v", err)
	}

	store, err := Open(stateDir, WithReadOnly(true))
	if err != nil {
		t.Fatalf("Open(readOnly=true) error = %v", err)
	}
	defer func() { _ = store.Close() }()

	cpPath, err := store.CheckpointPath(0, 1, 1)
	if err != nil {
		t.Fatalf("CheckpointPath error = %v", err)
	}
	if err := os.MkdirAll(filepath.Dir(cpPath), DirPerm); err != nil {
		t.Fatalf("os.MkdirAll error = %v", err)
	}

	diskJSON := `{
  "generation": 1,
  "hashVersion": "v2-flat-2char-fnv",
  "totalPartitions": 2,
  "updatedAt": "2026-05-01T17:00:00+05:00",
  "partitions": [
    {"partitionIndex": 1, "_data": "tok-1", "timestamp": "2026-05-01T17:34:56+05:00", "source": "cdc_checkpoint"},
    {"partitionIndex": 0, "_data": "tok-0", "source": "initial_capture"}
  ]
}`
	if err := os.WriteFile(cpPath, []byte(diskJSON), FilePerm); err != nil {
		t.Fatalf("write checkpoint error = %v", err)
	}

	loaded, found, err := store.LoadCDCCheckpoints(0)
	if err != nil || !found {
		t.Fatalf("LoadCDCCheckpoints(0) = (_, %v, %v), want (set, true, nil)", found, err)
	}

	wantUpdated := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	if !loaded.UpdatedAt.Equal(wantUpdated) || loaded.UpdatedAt.Location() != time.UTC {
		t.Errorf("loaded.UpdatedAt = %v, want UTC %v", loaded.UpdatedAt, wantUpdated)
	}
	if len(loaded.Partitions) != 2 || loaded.Partitions[0].PartitionIndex != 0 || loaded.Partitions[1].PartitionIndex != 1 {
		t.Fatalf("loaded.Partitions indices = %+v, want [0, 1]", loaded.Partitions)
	}
	if !loaded.Partitions[0].Timestamp.IsZero() {
		t.Errorf("partition 0 timestamp = %v, want zero", loaded.Partitions[0].Timestamp)
	}
	wantTS1 := time.Date(2026, 5, 1, 12, 34, 56, 0, time.UTC)
	if !loaded.Partitions[1].Timestamp.Equal(wantTS1) || loaded.Partitions[1].Timestamp.Location() != time.UTC {
		t.Errorf("partition 1 timestamp = %v, want UTC %v", loaded.Partitions[1].Timestamp, wantTS1)
	}
}

func TestCDCCheckpoints_CrashAfterPhase1Recovery(t *testing.T) {
	cases := []struct {
		name        string
		orphanBytes []byte
	}{
		{
			name:        "valid_uncommitted_g0002_json",
			orphanBytes: []byte(`{"generation":2,"hashVersion":"v2-flat-2char-fnv","totalPartitions":1,"partitions":[{"partitionIndex":0,"_data":"orphan-tok","source":"cdc_checkpoint"}]}`),
		},
		{
			name:        "corrupt_truncated_g0002_json",
			orphanBytes: []byte(`{"generation":2,"partitions":[{`),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stateDir := t.TempDir()
			store, err := Open(stateDir)
			if err != nil {
				t.Fatalf("Open error = %v", err)
			}
			defer func() { _ = store.Close() }()

			gen1, err := store.CommitCDCCheckpoints(0, newTestCheckpointSet(
				PartitionResumeToken{PartitionIndex: 0, Data: "committed-gen1", Source: ResumeTokenSourceInitialCapture},
			))
			if err != nil {
				t.Fatalf("CommitCDCCheckpoints(gen1) error = %v", err)
			}

			orphanPath, err := store.CheckpointPath(0, 1, 2)
			if err != nil {
				t.Fatalf("CheckpointPath error = %v", err)
			}
			if err := os.WriteFile(orphanPath, tc.orphanBytes, FilePerm); err != nil {
				t.Fatalf("write orphan g0002 error = %v", err)
			}

			// Reads still observe gen 1.
			loaded1, found, err := store.LoadCDCCheckpoints(0)
			if err != nil || !found {
				t.Fatalf("LoadCDCCheckpoints(0) before recovery = (_, %v, %v), want true, nil", found, err)
			}
			if diff := cmp.Diff(gen1, loaded1); diff != "" {
				t.Errorf("LoadCDCCheckpoints(0) diff (-want +got):\n%s", diff)
			}
			if valid, err := store.HasValidResumeToken(0); err != nil || !valid {
				t.Errorf("HasValidResumeToken(0) = (%v, %v), want (true, nil)", valid, err)
			}
			if adv, _, err := store.HasCDCAdvanced(0); err != nil || adv {
				t.Errorf("HasCDCAdvanced(0) = (%v, _, %v), want (false, nil)", adv, err)
			}

			// Subsequent commit supersedes orphan g0002 and flips ActiveCheckpointGen to 2.
			gen2, err := store.CommitCDCCheckpoints(0, newTestCheckpointSet(
				PartitionResumeToken{PartitionIndex: 0, Data: "new-gen2", Source: ResumeTokenSourceCDCCheckpoint},
			))
			if err != nil {
				t.Fatalf("CommitCDCCheckpoints(gen2) error = %v", err)
			}
			if gen2.Generation != 2 {
				t.Errorf("gen2.Generation = %d, want 2", gen2.Generation)
			}
			loaded2, found, err := store.LoadCDCCheckpoints(0)
			if err != nil || !found {
				t.Fatalf("LoadCDCCheckpoints(0) after recovery = (_, %v, %v), want true, nil", found, err)
			}
			if diff := cmp.Diff(gen2, loaded2); diff != "" {
				t.Errorf("LoadCDCCheckpoints(0) after recovery diff (-want +got):\n%s", diff)
			}
			if adv, _, err := store.HasCDCAdvanced(0); err != nil || !adv {
				t.Errorf("HasCDCAdvanced(0) after recovery = (%v, _, %v), want (true, nil)", adv, err)
			}

			epochDir, err := store.EpochDir(0, 1)
			if err != nil {
				t.Fatalf("EpochDir error = %v", err)
			}
			assertNoTempFiles(t, stateDir)
			assertNoTempFiles(t, epochDir)
		})
	}
}

func TestCommitCDCCheckpoints_Phase2FailureLeavesStoreConsistent(t *testing.T) {
	const sentinelToken = "SECRET_PHASE2_SENTINEL_TOKEN"

	t.Run("new_pair", func(t *testing.T) {
		stateDir := t.TempDir()
		store, err := Open(stateDir)
		if err != nil {
			t.Fatalf("Open error = %v", err)
		}
		defer func() { _ = store.Close() }()

		// Block Phase 2 by placing a directory at manifest.json.
		if err := os.Mkdir(filepath.Join(stateDir, ManifestFileName), DirPerm); err != nil {
			t.Fatalf("os.Mkdir(manifest.json) error = %v", err)
		}

		before := store.Manifest()
		_, err = store.CommitCDCCheckpoints(0, newTestCheckpointSet(
			PartitionResumeToken{PartitionIndex: 0, Data: sentinelToken, Source: ResumeTokenSourceInitialCapture},
		))
		if err == nil {
			t.Fatalf("CommitCDCCheckpoints error = nil, want Phase 2 error")
		}
		if strings.Contains(err.Error(), sentinelToken) {
			t.Errorf("Phase 2 error leaked sentinel token: %v", err)
		}
		if diff := cmp.Diff(before, store.Manifest()); diff != "" {
			t.Errorf("Manifest() mutated after Phase 2 failure (-want +got):\n%s", diff)
		}

		epochDir, err := store.EpochDir(0, 1)
		if err != nil {
			t.Fatalf("EpochDir error = %v", err)
		}
		assertNoTempFiles(t, stateDir)
		assertNoTempFiles(t, epochDir)
	})

	t.Run("existing_pair_skips_pruning_on_phase2_failure", func(t *testing.T) {
		stateDir := t.TempDir()
		store, err := Open(stateDir)
		if err != nil {
			t.Fatalf("Open error = %v", err)
		}
		defer func() { _ = store.Close() }()

		for i := 1; i <= DefaultRetainedCheckpointGens; i++ {
			if _, err := store.CommitCDCCheckpoints(0, newTestCheckpointSet(
				PartitionResumeToken{PartitionIndex: 0, Data: fmt.Sprintf("tok-%d", i), Source: ResumeTokenSourceCDCCheckpoint},
			)); err != nil {
				t.Fatalf("CommitCDCCheckpoints(gen=%d) error = %v", i, err)
			}
		}

		// Replace manifest.json with a directory so gen 11 fails at Phase 2.
		manifestPath := filepath.Join(stateDir, ManifestFileName)
		if err := os.Remove(manifestPath); err != nil {
			t.Fatalf("os.Remove(manifest.json) error = %v", err)
		}
		if err := os.Mkdir(manifestPath, DirPerm); err != nil {
			t.Fatalf("os.Mkdir(manifest.json) error = %v", err)
		}

		before := store.Manifest()
		_, err = store.CommitCDCCheckpoints(0, newTestCheckpointSet(
			PartitionResumeToken{PartitionIndex: 0, Data: sentinelToken, Source: ResumeTokenSourceCDCCheckpoint},
		))
		if err == nil {
			t.Fatalf("CommitCDCCheckpoints(gen=11) error = nil, want Phase 2 error")
		}
		if strings.Contains(err.Error(), sentinelToken) {
			t.Errorf("Phase 2 error leaked sentinel token: %v", err)
		}
		if diff := cmp.Diff(before, store.Manifest()); diff != "" {
			t.Errorf("Manifest() mutated after Phase 2 failure (-want +got):\n%s", diff)
		}

		// g0001 must still exist because pruning is skipped when Phase 2 fails.
		gen1Path, err := store.CheckpointPath(0, 1, 1)
		if err != nil {
			t.Fatalf("CheckpointPath error = %v", err)
		}
		if _, err := os.Stat(gen1Path); err != nil {
			t.Errorf("expected g0001 to remain unpruned on Phase 2 failure, stat err = %v", err)
		}

		epochDir, err := store.EpochDir(0, 1)
		if err != nil {
			t.Fatalf("EpochDir error = %v", err)
		}
		assertNoTempFiles(t, stateDir)
		assertNoTempFiles(t, epochDir)
	})
}

func TestCommitCDCCheckpoints_RejectsInvalidInputWithoutDiskWrites(t *testing.T) {
	const sentinelToken = "SECRET_COMMIT_SIBLING_TOKEN"

	cases := []struct {
		name string
		set  CDCCheckpointSet
	}{
		{
			name: "empty_data",
			set: newTestCheckpointSet(
				PartitionResumeToken{PartitionIndex: 0, Data: sentinelToken, Source: ResumeTokenSourceInitialCapture},
				PartitionResumeToken{PartitionIndex: 1, Data: "", Source: ResumeTokenSourceInitialCapture},
			),
		},
		{
			name: "whitespace_only_data",
			set: newTestCheckpointSet(
				PartitionResumeToken{PartitionIndex: 0, Data: sentinelToken, Source: ResumeTokenSourceInitialCapture},
				PartitionResumeToken{PartitionIndex: 1, Data: " \t\n ", Source: ResumeTokenSourceInitialCapture},
			),
		},
		{
			name: "empty_hash_version",
			set: CDCCheckpointSet{
				HashVersion:     "",
				TotalPartitions: 1,
				Partitions:      []PartitionResumeToken{{PartitionIndex: 0, Data: sentinelToken, Source: ResumeTokenSourceInitialCapture}},
			},
		},
		{
			name: "mismatched_hash_version",
			set: CDCCheckpointSet{
				HashVersion:     sentinelToken,
				TotalPartitions: 1,
				Partitions:      []PartitionResumeToken{{PartitionIndex: 0, Data: sentinelToken, Source: ResumeTokenSourceInitialCapture}},
			},
		},
		{
			name: "zero_total_partitions",
			set: CDCCheckpointSet{
				HashVersion:     CurrentPartitioningHashVersion,
				TotalPartitions: 0,
				Partitions:      nil,
			},
		},
		{
			name: "negative_total_partitions",
			set: CDCCheckpointSet{
				HashVersion:     CurrentPartitioningHashVersion,
				TotalPartitions: -1,
				Partitions:      []PartitionResumeToken{{PartitionIndex: 0, Data: sentinelToken, Source: ResumeTokenSourceInitialCapture}},
			},
		},
		{
			name: "short_partition_list",
			set: CDCCheckpointSet{
				HashVersion:     CurrentPartitioningHashVersion,
				TotalPartitions: 2,
				Partitions:      []PartitionResumeToken{{PartitionIndex: 0, Data: sentinelToken, Source: ResumeTokenSourceInitialCapture}},
			},
		},
		{
			name: "extra_partition_list",
			set: CDCCheckpointSet{
				HashVersion:     CurrentPartitioningHashVersion,
				TotalPartitions: 1,
				Partitions: []PartitionResumeToken{
					{PartitionIndex: 0, Data: sentinelToken, Source: ResumeTokenSourceInitialCapture},
					{PartitionIndex: 1, Data: "tok-1", Source: ResumeTokenSourceInitialCapture},
				},
			},
		},
		{
			name: "gap_in_partition_indices",
			set: newTestCheckpointSet(
				PartitionResumeToken{PartitionIndex: 0, Data: sentinelToken, Source: ResumeTokenSourceInitialCapture},
				PartitionResumeToken{PartitionIndex: 2, Data: "tok-2", Source: ResumeTokenSourceInitialCapture},
			),
		},
		{
			name: "negative_partition_index",
			set: newTestCheckpointSet(
				PartitionResumeToken{PartitionIndex: -1, Data: sentinelToken, Source: ResumeTokenSourceInitialCapture},
			),
		},
		{
			name: "duplicate_partition_index",
			set: newTestCheckpointSet(
				PartitionResumeToken{PartitionIndex: 0, Data: sentinelToken, Source: ResumeTokenSourceInitialCapture},
				PartitionResumeToken{PartitionIndex: 0, Data: "tok-dup", Source: ResumeTokenSourceInitialCapture},
			),
		},
		{
			name: "empty_source",
			set: newTestCheckpointSet(
				PartitionResumeToken{PartitionIndex: 0, Data: sentinelToken, Source: ""},
			),
		},
		{
			name: "unrecognized_source",
			set: newTestCheckpointSet(
				PartitionResumeToken{PartitionIndex: 0, Data: sentinelToken, Source: sentinelToken},
			),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stateDir := filepath.Join(t.TempDir(), "state")
			store, err := Open(stateDir)
			if err != nil {
				t.Fatalf("Open error = %v", err)
			}
			defer func() { _ = store.Close() }()

			_, err = store.CommitCDCCheckpoints(0, tc.set)
			if err == nil {
				t.Fatalf("CommitCDCCheckpoints(%s) error = nil, want validation error", tc.name)
			}
			if strings.Contains(err.Error(), sentinelToken) {
				t.Errorf("CommitCDCCheckpoints(%s) error leaked sentinel token: %v", tc.name, err)
			}
			if _, statErr := os.Stat(stateDir); !os.IsNotExist(statErr) {
				t.Errorf("invalid commit %s created %q on disk (stat err = %v)", tc.name, stateDir, statErr)
			}
		})
	}
}

func TestLoadCDCCheckpoints_RejectsMissingOrCorruptFilesWithoutTokenLeakage(t *testing.T) {
	const sentinelToken = "SECRET_LOAD_SENTINEL_TOKEN"
	const numericSentinel = "987654321098765"

	cases := []struct {
		name        string
		missingFile bool
		content     string
	}{
		{
			name:        "missing_active_file",
			missingFile: true,
		},
		{
			name:    "empty_file",
			content: "",
		},
		{
			name:    "malformed_json_with_sentinel",
			content: `{"generation":1,"_data":"` + sentinelToken + `",`,
		},
		{
			name:    "literal_null",
			content: "null",
		},
		{
			name:    "numeric_data_type_mismatch",
			content: `{"generation":1,"hashVersion":"v2-flat-2char-fnv","totalPartitions":1,"partitions":[{"partitionIndex":0,"_data":` + numericSentinel + `,"source":"cdc_checkpoint"}]}`,
		},
		{
			name:    "invalid_timestamp_with_sentinel",
			content: `{"generation":1,"hashVersion":"v2-flat-2char-fnv","totalPartitions":1,"partitions":[{"partitionIndex":0,"_data":"ok","timestamp":"` + sentinelToken + `","source":"cdc_checkpoint"}]}`,
		},
		{
			name:    "mismatched_generation",
			content: `{"generation":2,"hashVersion":"v2-flat-2char-fnv","totalPartitions":1,"partitions":[{"partitionIndex":0,"_data":"` + sentinelToken + `","source":"cdc_checkpoint"}]}`,
		},
		{
			name:    "empty_hash_version",
			content: `{"generation":1,"hashVersion":"","totalPartitions":1,"partitions":[{"partitionIndex":0,"_data":"` + sentinelToken + `","source":"cdc_checkpoint"}]}`,
		},
		{
			name:    "mismatched_hash_version",
			content: `{"generation":1,"hashVersion":"` + sentinelToken + `","totalPartitions":1,"partitions":[{"partitionIndex":0,"_data":"` + sentinelToken + `","source":"cdc_checkpoint"}]}`,
		},
		{
			name:    "zero_total_partitions",
			content: `{"generation":1,"hashVersion":"v2-flat-2char-fnv","totalPartitions":0,"partitions":[]}`,
		},
		{
			name:    "spoofed_huge_total_partitions",
			content: `{"generation":1,"hashVersion":"v2-flat-2char-fnv","totalPartitions":1000000000,"partitions":[]}`,
		},
		{
			name:    "count_mismatch",
			content: `{"generation":1,"hashVersion":"v2-flat-2char-fnv","totalPartitions":2,"partitions":[{"partitionIndex":0,"_data":"` + sentinelToken + `","source":"cdc_checkpoint"}]}`,
		},
		{
			name:    "gap_in_partition_indices",
			content: `{"generation":1,"hashVersion":"v2-flat-2char-fnv","totalPartitions":2,"partitions":[{"partitionIndex":0,"_data":"` + sentinelToken + `","source":"cdc_checkpoint"},{"partitionIndex":2,"_data":"tok-2","source":"cdc_checkpoint"}]}`,
		},
		{
			name:    "negative_partition_index",
			content: `{"generation":1,"hashVersion":"v2-flat-2char-fnv","totalPartitions":1,"partitions":[{"partitionIndex":-1,"_data":"` + sentinelToken + `","source":"cdc_checkpoint"}]}`,
		},
		{
			name:    "duplicate_partition_index",
			content: `{"generation":1,"hashVersion":"v2-flat-2char-fnv","totalPartitions":2,"partitions":[{"partitionIndex":0,"_data":"` + sentinelToken + `","source":"cdc_checkpoint"},{"partitionIndex":0,"_data":"tok-dup","source":"cdc_checkpoint"}]}`,
		},
		{
			name:    "empty_source",
			content: `{"generation":1,"hashVersion":"v2-flat-2char-fnv","totalPartitions":1,"partitions":[{"partitionIndex":0,"_data":"` + sentinelToken + `","source":""}]}`,
		},
		{
			name:    "unrecognized_source",
			content: `{"generation":1,"hashVersion":"v2-flat-2char-fnv","totalPartitions":1,"partitions":[{"partitionIndex":0,"_data":"` + sentinelToken + `","source":"` + sentinelToken + `"}]}`,
		},
		{
			name:    "empty_data",
			content: `{"generation":1,"hashVersion":"v2-flat-2char-fnv","totalPartitions":1,"partitions":[{"partitionIndex":0,"_data":"","source":"cdc_checkpoint"}]}`,
		},
		{
			name:    "whitespace_only_data",
			content: `{"generation":1,"hashVersion":"v2-flat-2char-fnv","totalPartitions":1,"partitions":[{"partitionIndex":0,"_data":"   \t\n","source":"cdc_checkpoint"}]}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stateDir := t.TempDir()
			manifestJSON := `{"schemaVersion":1,"pairs":{"pair0":{"activeEpoch":1,"activeCheckpointGen":1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1}}}`
			if err := os.WriteFile(filepath.Join(stateDir, ManifestFileName), []byte(manifestJSON), FilePerm); err != nil {
				t.Fatalf("write manifest.json error = %v", err)
			}

			store, err := Open(stateDir)
			if err != nil {
				t.Fatalf("Open error = %v", err)
			}
			defer func() { _ = store.Close() }()

			cpPath, err := store.CheckpointPath(0, 1, 1)
			if err != nil {
				t.Fatalf("CheckpointPath error = %v", err)
			}
			if err := os.MkdirAll(filepath.Dir(cpPath), DirPerm); err != nil {
				t.Fatalf("os.MkdirAll error = %v", err)
			}
			if !tc.missingFile {
				if err := os.WriteFile(cpPath, []byte(tc.content), FilePerm); err != nil {
					t.Fatalf("write checkpoint error = %v", err)
				}
			}

			checkNoLeak := func(op string, err error) {
				t.Helper()
				if err == nil {
					t.Fatalf("%s(%s) error = nil, want error", op, tc.name)
				}
				msg := err.Error()
				if strings.Contains(msg, sentinelToken) || strings.Contains(msg, numericSentinel) {
					t.Errorf("%s(%s) leaked raw token/value in error: %v", op, tc.name, err)
				}
			}

			_, found, loadErr := store.LoadCDCCheckpoints(0)
			if found {
				t.Errorf("LoadCDCCheckpoints(%s) found = true, want false", tc.name)
			}
			checkNoLeak("LoadCDCCheckpoints", loadErr)

			valid, validErr := store.HasValidResumeToken(0)
			if valid {
				t.Errorf("HasValidResumeToken(%s) = true, want false", tc.name)
			}
			checkNoLeak("HasValidResumeToken", validErr)

			adv, reason, advErr := store.HasCDCAdvanced(0)
			if adv || reason != "" {
				t.Errorf("HasCDCAdvanced(%s) = (%v, %q), want (false, \"\")", tc.name, adv, reason)
			}
			checkNoLeak("HasCDCAdvanced", advErr)

			assertNoTempFiles(t, stateDir)
			assertNoTempFiles(t, filepath.Dir(cpPath))
		})
	}
}

func TestCDCCheckpoints_SymlinkAndNonRegularHandling(t *testing.T) {
	setupActiveGen1 := func(t *testing.T) (*StateStore, string) {
		t.Helper()
		stateDir := t.TempDir()
		manifestJSON := `{"schemaVersion":1,"pairs":{"pair0":{"activeEpoch":1,"activeCheckpointGen":1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1}}}`
		if err := os.WriteFile(filepath.Join(stateDir, ManifestFileName), []byte(manifestJSON), FilePerm); err != nil {
			t.Fatalf("write manifest.json error = %v", err)
		}
		store, err := Open(stateDir)
		if err != nil {
			t.Fatalf("Open error = %v", err)
		}
		cpPath, err := store.CheckpointPath(0, 1, 1)
		if err != nil {
			_ = store.Close()
			t.Fatalf("CheckpointPath error = %v", err)
		}
		if err := os.MkdirAll(filepath.Dir(cpPath), DirPerm); err != nil {
			_ = store.Close()
			t.Fatalf("os.MkdirAll error = %v", err)
		}
		return store, cpPath
	}

	assertAllReadersFail := func(t *testing.T, store *StateStore) {
		t.Helper()
		if _, found, err := store.LoadCDCCheckpoints(0); err == nil || found {
			t.Errorf("LoadCDCCheckpoints(0) = (_, %v, %v), want (zero, false, error)", found, err)
		}
		if valid, err := store.HasValidResumeToken(0); err == nil || valid {
			t.Errorf("HasValidResumeToken(0) = (%v, %v), want (false, error)", valid, err)
		}
		if adv, reason, err := store.HasCDCAdvanced(0); err == nil || adv || reason != "" {
			t.Errorf("HasCDCAdvanced(0) = (%v, %q, %v), want (false, \"\", error)", adv, reason, err)
		}
	}

	t.Run("active_checkpoint_valid_symlink_fails_closed", func(t *testing.T) {
		store, cpPath := setupActiveGen1(t)
		defer func() { _ = store.Close() }()

		target := filepath.Join(t.TempDir(), "real.json")
		validJSON := `{"generation":1,"hashVersion":"v2-flat-2char-fnv","totalPartitions":1,"partitions":[{"partitionIndex":0,"_data":"tok","source":"cdc_checkpoint"}]}`
		if err := os.WriteFile(target, []byte(validJSON), FilePerm); err != nil {
			t.Fatalf("os.WriteFile(target) error = %v", err)
		}
		createTestSymlink(t, target, cpPath)
		assertAllReadersFail(t, store)
	})

	t.Run("active_checkpoint_dangling_symlink_fails_closed", func(t *testing.T) {
		store, cpPath := setupActiveGen1(t)
		defer func() { _ = store.Close() }()

		createTestSymlink(t, filepath.Join(t.TempDir(), "missing.json"), cpPath)
		assertAllReadersFail(t, store)
	})

	t.Run("active_checkpoint_directory_fails_closed", func(t *testing.T) {
		store, cpPath := setupActiveGen1(t)
		defer func() { _ = store.Close() }()

		if err := os.Mkdir(cpPath, DirPerm); err != nil {
			t.Fatalf("os.Mkdir(%q) error = %v", cpPath, err)
		}
		assertAllReadersFail(t, store)
	})

	t.Run("valid_symlinked_state_dir_succeeds", func(t *testing.T) {
		root := t.TempDir()
		realDir := filepath.Join(root, "real-state")
		if err := os.MkdirAll(realDir, DirPerm); err != nil {
			t.Fatalf("os.MkdirAll error = %v", err)
		}
		linkDir := filepath.Join(root, "state-link")
		createTestSymlink(t, realDir, linkDir)

		store, err := Open(linkDir)
		if err != nil {
			t.Fatalf("Open(symlinkedStateDir) error = %v", err)
		}
		defer func() { _ = store.Close() }()

		committed, err := store.CommitCDCCheckpoints(0, newTestCheckpointSet(
			PartitionResumeToken{PartitionIndex: 0, Data: "tok-via-link", Source: ResumeTokenSourceCDCCheckpoint},
		))
		if err != nil {
			t.Fatalf("CommitCDCCheckpoints via symlinked stateDir error = %v", err)
		}
		loaded, found, err := store.LoadCDCCheckpoints(0)
		if err != nil || !found {
			t.Fatalf("LoadCDCCheckpoints via symlinked stateDir = (_, %v, %v)", found, err)
		}
		if diff := cmp.Diff(committed, loaded); diff != "" {
			t.Errorf("LoadCDCCheckpoints diff (-want +got):\n%s", diff)
		}
	})

	t.Run("uncommitted_symlink_replaced_without_mutating_target", func(t *testing.T) {
		stateDir := t.TempDir()
		store, err := Open(stateDir)
		if err != nil {
			t.Fatalf("Open error = %v", err)
		}
		defer func() { _ = store.Close() }()

		if _, err := store.CommitCDCCheckpoints(0, newTestCheckpointSet(
			PartitionResumeToken{PartitionIndex: 0, Data: "gen1", Source: ResumeTokenSourceInitialCapture},
		)); err != nil {
			t.Fatalf("CommitCDCCheckpoints(gen1) error = %v", err)
		}

		outsideTarget := filepath.Join(t.TempDir(), "outside.json")
		outsideOriginal := []byte("outside-sentinel-content")
		if err := os.WriteFile(outsideTarget, outsideOriginal, FilePerm); err != nil {
			t.Fatalf("os.WriteFile(outsideTarget) error = %v", err)
		}
		g2Path, err := store.CheckpointPath(0, 1, 2)
		if err != nil {
			t.Fatalf("CheckpointPath error = %v", err)
		}
		createTestSymlink(t, outsideTarget, g2Path)

		committed2, err := store.CommitCDCCheckpoints(0, newTestCheckpointSet(
			PartitionResumeToken{PartitionIndex: 0, Data: "gen2", Source: ResumeTokenSourceCDCCheckpoint},
		))
		if err != nil {
			t.Fatalf("CommitCDCCheckpoints(gen2) error = %v", err)
		}
		info, err := os.Lstat(g2Path)
		if err != nil {
			t.Fatalf("os.Lstat(g2Path) error = %v", err)
		}
		if !info.Mode().IsRegular() {
			t.Errorf("g2Path mode = %v, want regular file replacing symlink", info.Mode())
		}
		outsideAfter, err := os.ReadFile(outsideTarget)
		if err != nil {
			t.Fatalf("os.ReadFile(outsideTarget) error = %v", err)
		}
		if !bytes.Equal(outsideAfter, outsideOriginal) {
			t.Errorf("outsideTarget mutated: got %q, want %q", outsideAfter, outsideOriginal)
		}
		loaded, found, err := store.LoadCDCCheckpoints(0)
		if err != nil || !found || diffCmp(committed2, loaded) != "" {
			t.Errorf("LoadCDCCheckpoints(0) after replacing symlink = (%+v, %v, %v), want %+v", loaded, found, err, committed2)
		}
	})
}

func diffCmp(want, got any) string {
	return cmp.Diff(want, got)
}

func TestHasCDCAdvanced_Table(t *testing.T) {
	const sentinelToken = "SECRET_ADVANCE_TOKEN"
	nonUTC := time.FixedZone("UTC+5", 5*60*60)
	realUTC := time.Date(2026, 5, 1, 12, 34, 56, 0, time.UTC)
	realNonUTC := time.Date(2026, 5, 1, 17, 34, 56, 0, nonUTC)
	unixEpochNonUTC := time.Unix(0, 0).In(nonUTC)

	cases := []struct {
		name       string
		partitions []PartitionResumeToken
		wantAdv    bool
		wantReason string
	}{
		{
			name: "initial_capture_zero_timestamp",
			partitions: []PartitionResumeToken{
				{PartitionIndex: 0, Data: sentinelToken, Source: ResumeTokenSourceInitialCapture},
			},
			wantAdv:    false,
			wantReason: "",
		},
		{
			name: "initial_capture_real_timestamp",
			partitions: []PartitionResumeToken{
				{PartitionIndex: 0, Data: sentinelToken, Timestamp: realUTC, Source: ResumeTokenSourceInitialCapture},
			},
			wantAdv:    false,
			wantReason: "",
		},
		{
			name: "cdc_checkpoint_utc_real_timestamp",
			partitions: []PartitionResumeToken{
				{PartitionIndex: 0, Data: sentinelToken, Timestamp: realUTC, Source: ResumeTokenSourceCDCCheckpoint},
			},
			wantAdv:    true,
			wantReason: "checkpoint g0001 partition 0 has source=cdc_checkpoint (timestamp 2026-05-01T12:34:56Z)",
		},
		{
			name: "cdc_checkpoint_non_utc_real_timestamp_formats_utc",
			partitions: []PartitionResumeToken{
				{PartitionIndex: 0, Data: sentinelToken, Timestamp: realNonUTC, Source: ResumeTokenSourceCDCCheckpoint},
			},
			wantAdv:    true,
			wantReason: "checkpoint g0001 partition 0 has source=cdc_checkpoint (timestamp 2026-05-01T12:34:56Z)",
		},
		{
			name: "cdc_checkpoint_zero_timestamp",
			partitions: []PartitionResumeToken{
				{PartitionIndex: 0, Data: sentinelToken, Source: ResumeTokenSourceCDCCheckpoint},
			},
			wantAdv:    true,
			wantReason: "checkpoint g0001 partition 0 has source=cdc_checkpoint",
		},
		{
			name: "cdc_checkpoint_unix_epoch_utc",
			partitions: []PartitionResumeToken{
				{PartitionIndex: 0, Data: sentinelToken, Timestamp: time.Unix(0, 0).UTC(), Source: ResumeTokenSourceCDCCheckpoint},
			},
			wantAdv:    true,
			wantReason: "checkpoint g0001 partition 0 has source=cdc_checkpoint",
		},
		{
			name: "cdc_checkpoint_unix_epoch_non_utc",
			partitions: []PartitionResumeToken{
				{PartitionIndex: 0, Data: sentinelToken, Timestamp: unixEpochNonUTC, Source: ResumeTokenSourceCDCCheckpoint},
			},
			wantAdv:    true,
			wantReason: "checkpoint g0001 partition 0 has source=cdc_checkpoint",
		},
		{
			name: "mixed_unsorted_reports_lowest_advanced_partition",
			partitions: []PartitionResumeToken{
				{PartitionIndex: 2, Data: sentinelToken + "-2", Timestamp: realUTC, Source: ResumeTokenSourceCDCCheckpoint},
				{PartitionIndex: 0, Data: sentinelToken + "-0", Timestamp: realUTC, Source: ResumeTokenSourceInitialCapture},
				{PartitionIndex: 1, Data: sentinelToken + "-1", Timestamp: realNonUTC, Source: ResumeTokenSourceCDCCheckpoint},
			},
			wantAdv:    true,
			wantReason: "checkpoint g0001 partition 1 has source=cdc_checkpoint (timestamp 2026-05-01T12:34:56Z)",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store, err := Open(t.TempDir())
			if err != nil {
				t.Fatalf("Open error = %v", err)
			}
			defer func() { _ = store.Close() }()

			if _, err := store.CommitCDCCheckpoints(0, newTestCheckpointSet(tc.partitions...)); err != nil {
				t.Fatalf("CommitCDCCheckpoints error = %v", err)
			}

			adv, reason, err := store.HasCDCAdvanced(0)
			if err != nil {
				t.Fatalf("HasCDCAdvanced(0) error = %v", err)
			}
			if adv != tc.wantAdv || reason != tc.wantReason {
				t.Errorf("HasCDCAdvanced(0) = (%v, %q), want (%v, %q)", adv, reason, tc.wantAdv, tc.wantReason)
			}
			if strings.Contains(reason, sentinelToken) {
				t.Errorf("HasCDCAdvanced reason leaked sentinel token: %q", reason)
			}
		})
	}
}

func TestCommitCDCCheckpoints_PrunesExpiredGenerations(t *testing.T) {
	t.Run("retains_last_10_and_preserves_non_canonical_entries", func(t *testing.T) {
		stateDir := t.TempDir()
		store, err := Open(stateDir)
		if err != nil {
			t.Fatalf("Open error = %v", err)
		}
		defer func() { _ = store.Close() }()

		epochDir, err := store.EpochDir(0, 1)
		if err != nil {
			t.Fatalf("EpochDir error = %v", err)
		}
		if err := os.MkdirAll(epochDir, DirPerm); err != nil {
			t.Fatalf("os.MkdirAll error = %v", err)
		}

		preservedNames := []string{
			"plan-g0001.json",
			"cdc-checkpoints-g0000.json",
			"cdc-checkpoints-g1.json",
			"cdc-checkpoints-g00001.json",
			"cdc-checkpoints-g0001.json.bak",
		}
		for _, name := range preservedNames {
			if err := os.WriteFile(filepath.Join(epochDir, name), []byte("keep"), FilePerm); err != nil {
				t.Fatalf("write %q error = %v", name, err)
			}
		}

		for gen := 1; gen <= DefaultRetainedCheckpointGens; gen++ {
			if _, err := store.CommitCDCCheckpoints(0, newTestCheckpointSet(
				PartitionResumeToken{PartitionIndex: 0, Data: fmt.Sprintf("tok-%d", gen), Source: ResumeTokenSourceCDCCheckpoint},
			)); err != nil {
				t.Fatalf("CommitCDCCheckpoints(gen=%d) error = %v", gen, err)
			}
		}

		for gen := 1; gen <= DefaultRetainedCheckpointGens; gen++ {
			p, _ := store.CheckpointPath(0, 1, gen)
			if _, err := os.Stat(p); err != nil {
				t.Errorf("at gen 10, expected %q to exist, stat err = %v", p, err)
			}
		}

		for gen := 11; gen <= 12; gen++ {
			if _, err := store.CommitCDCCheckpoints(0, newTestCheckpointSet(
				PartitionResumeToken{PartitionIndex: 0, Data: fmt.Sprintf("tok-%d", gen), Source: ResumeTokenSourceCDCCheckpoint},
			)); err != nil {
				t.Fatalf("CommitCDCCheckpoints(gen=%d) error = %v", gen, err)
			}
		}

		for gen := 1; gen <= 2; gen++ {
			p, _ := store.CheckpointPath(0, 1, gen)
			if _, err := os.Stat(p); !os.IsNotExist(err) {
				t.Errorf("at gen 12, expected %q to be pruned, stat err = %v", p, err)
			}
		}
		for gen := 3; gen <= 12; gen++ {
			p, _ := store.CheckpointPath(0, 1, gen)
			if _, err := os.Stat(p); err != nil {
				t.Errorf("at gen 12, expected %q to be retained, stat err = %v", p, err)
			}
		}
		for _, name := range preservedNames {
			p := filepath.Join(epochDir, name)
			if _, err := os.Stat(p); err != nil {
				t.Errorf("expected non-checkpoint file %q to remain untouched, stat err = %v", name, err)
			}
		}
		assertNoTempFiles(t, epochDir)
	})

	t.Run("skips_expired_dir_and_symlink_entries_without_failing_commit", func(t *testing.T) {
		stateDir := t.TempDir()
		manifestJSON := `{"schemaVersion":1,"pairs":{"pair0":{"activeEpoch":1,"activeCheckpointGen":10,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1}}}`
		if err := os.WriteFile(filepath.Join(stateDir, ManifestFileName), []byte(manifestJSON), FilePerm); err != nil {
			t.Fatalf("write manifest.json error = %v", err)
		}

		store, err := Open(stateDir)
		if err != nil {
			t.Fatalf("Open error = %v", err)
		}
		defer func() { _ = store.Close() }()

		g1Dir, _ := store.CheckpointPath(0, 1, 1)
		if err := os.MkdirAll(g1Dir, DirPerm); err != nil {
			t.Fatalf("os.MkdirAll(g1Dir) error = %v", err)
		}
		g2Link, _ := store.CheckpointPath(0, 1, 2)
		createTestSymlink(t, filepath.Join(t.TempDir(), "outside.json"), g2Link)

		// Commit gen 11 and gen 12: pruning checks g0001 and g0002 but skips dir and symlink.
		for gen := 11; gen <= 12; gen++ {
			if _, err := store.CommitCDCCheckpoints(0, newTestCheckpointSet(
				PartitionResumeToken{PartitionIndex: 0, Data: fmt.Sprintf("tok-%d", gen), Source: ResumeTokenSourceCDCCheckpoint},
			)); err != nil {
				t.Fatalf("CommitCDCCheckpoints(gen=%d) error = %v", gen, err)
			}
		}

		if info, err := os.Lstat(g1Dir); err != nil || !info.IsDir() {
			t.Errorf("expired dir %q was not preserved: info=%v err=%v", g1Dir, info, err)
		}
		if info, err := os.Lstat(g2Link); err != nil || info.Mode()&os.ModeSymlink == 0 {
			t.Errorf("expired symlink %q was not preserved: info=%v err=%v", g2Link, info, err)
		}
	})

	t.Run("five_digit_generation_boundary_10009_to_10010", func(t *testing.T) {
		stateDir := t.TempDir()
		manifestJSON := `{"schemaVersion":1,"pairs":{"pair0":{"activeEpoch":1,"activeCheckpointGen":10008,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1}}}`
		if err := os.WriteFile(filepath.Join(stateDir, ManifestFileName), []byte(manifestJSON), FilePerm); err != nil {
			t.Fatalf("write manifest.json error = %v", err)
		}

		store, err := Open(stateDir)
		if err != nil {
			t.Fatalf("Open error = %v", err)
		}
		defer func() { _ = store.Close() }()

		epochDir, err := store.EpochDir(0, 1)
		if err != nil {
			t.Fatalf("EpochDir error = %v", err)
		}
		if err := os.MkdirAll(epochDir, DirPerm); err != nil {
			t.Fatalf("os.MkdirAll error = %v", err)
		}

		for gen := 9999; gen <= 10008; gen++ {
			p, _ := store.CheckpointPath(0, 1, gen)
			if err := os.WriteFile(p, []byte(`{"stub":true}`), FilePerm); err != nil {
				t.Fatalf("write gen %d error = %v", gen, err)
			}
		}

		for _, wantGen := range []int{10009, 10010} {
			committed, err := store.CommitCDCCheckpoints(0, newTestCheckpointSet(
				PartitionResumeToken{PartitionIndex: 0, Data: fmt.Sprintf("tok-%d", wantGen), Source: ResumeTokenSourceCDCCheckpoint},
			))
			if err != nil {
				t.Fatalf("CommitCDCCheckpoints(gen=%d) error = %v", wantGen, err)
			}
			if committed.Generation != wantGen {
				t.Fatalf("committed.Generation = %d, want %d", committed.Generation, wantGen)
			}
		}

		for _, prunedGen := range []int{9999, 10000} {
			p, _ := store.CheckpointPath(0, 1, prunedGen)
			if _, err := os.Stat(p); !os.IsNotExist(err) {
				t.Errorf("expected gen %d (%q) to be pruned, stat err = %v", prunedGen, p, err)
			}
		}
		for gen := 10001; gen <= 10010; gen++ {
			p, _ := store.CheckpointPath(0, 1, gen)
			if _, err := os.Stat(p); err != nil {
				t.Errorf("expected gen %d (%q) to be retained, stat err = %v", gen, p, err)
			}
		}
	})
}

func TestCDCCheckpoints_AdvanceEpochAndPairIsolation(t *testing.T) {
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatalf("Open error = %v", err)
	}
	defer func() { _ = store.Close() }()

	if _, err := store.CommitCDCCheckpoints(0, newTestCheckpointSet(
		PartitionResumeToken{PartitionIndex: 0, Data: "pair0-epoch1", Source: ResumeTokenSourceCDCCheckpoint},
	)); err != nil {
		t.Fatalf("CommitCDCCheckpoints(pair 0) error = %v", err)
	}
	pair1Gen1, err := store.CommitCDCCheckpoints(1, newTestCheckpointSet(
		PartitionResumeToken{PartitionIndex: 0, Data: "pair1-epoch1", Source: ResumeTokenSourceCDCCheckpoint},
	))
	if err != nil {
		t.Fatalf("CommitCDCCheckpoints(pair 1) error = %v", err)
	}

	e1Path, err := store.CheckpointPath(0, 1, 1)
	if err != nil {
		t.Fatalf("CheckpointPath error = %v", err)
	}
	e1Before, err := os.ReadFile(e1Path)
	if err != nil {
		t.Fatalf("os.ReadFile(%q) error = %v", e1Path, err)
	}

	advancedPair, err := store.AdvanceEpoch(0)
	if err != nil {
		t.Fatalf("AdvanceEpoch(0) error = %v", err)
	}
	if advancedPair.ActiveEpoch != 2 || advancedPair.ActiveCheckpointGen != 0 {
		t.Fatalf("AdvanceEpoch(0) = %+v, want ActiveEpoch=2 ActiveCheckpointGen=0", advancedPair)
	}

	// Pair 0 has no active checkpoint after epoch reset.
	if got, found, err := store.LoadCDCCheckpoints(0); err != nil || found || !cmp.Equal(got, CDCCheckpointSet{}) {
		t.Errorf("LoadCDCCheckpoints(0) after AdvanceEpoch = (%+v, %v, %v), want (zero, false, nil)", got, found, err)
	}
	if valid, err := store.HasValidResumeToken(0); err != nil || valid {
		t.Errorf("HasValidResumeToken(0) after AdvanceEpoch = (%v, %v), want (false, nil)", valid, err)
	}
	if adv, reason, err := store.HasCDCAdvanced(0); err != nil || adv || reason != "" {
		t.Errorf("HasCDCAdvanced(0) after AdvanceEpoch = (%v, %q, %v), want (false, \"\", nil)", adv, reason, err)
	}

	// Commit 12 generations in epoch 2 on pair 0.
	for gen := 1; gen <= 12; gen++ {
		committed, err := store.CommitCDCCheckpoints(0, newTestCheckpointSet(
			PartitionResumeToken{PartitionIndex: 0, Data: fmt.Sprintf("pair0-epoch2-gen%d", gen), Source: ResumeTokenSourceCDCCheckpoint},
		))
		if err != nil {
			t.Fatalf("CommitCDCCheckpoints(pair 0, epoch 2, gen=%d) error = %v", gen, err)
		}
		if committed.Generation != gen {
			t.Fatalf("committed.Generation = %d, want %d", committed.Generation, gen)
		}
	}

	// Prior epoch 1 file must remain byte-identical.
	e1After, err := os.ReadFile(e1Path)
	if err != nil {
		t.Fatalf("os.ReadFile(%q) after epoch 2 commits error = %v", e1Path, err)
	}
	if !bytes.Equal(e1Before, e1After) {
		t.Errorf("epoch 1 checkpoint file modified during epoch 2 commits")
	}

	// Pair 1 must remain completely unaffected.
	loadedPair1, found, err := store.LoadCDCCheckpoints(1)
	if err != nil || !found {
		t.Fatalf("LoadCDCCheckpoints(1) = (_, %v, %v), want (set, true, nil)", found, err)
	}
	if diff := cmp.Diff(pair1Gen1, loadedPair1); diff != "" {
		t.Errorf("pair 1 checkpoint mutated (-want +got):\n%s", diff)
	}
}

func TestCommitCDCCheckpoints_EnforcesPOSIXPermissions(t *testing.T) {
	requirePOSIXPerms(t)

	parentDir := filepath.Join(t.TempDir(), "parent")
	if err := os.MkdirAll(parentDir, 0o755); err != nil {
		t.Fatalf("os.MkdirAll(parent) error = %v", err)
	}
	if err := os.Chmod(parentDir, 0o755); err != nil {
		t.Fatalf("os.Chmod(parent) error = %v", err)
	}
	stateDir := filepath.Join(parentDir, "state")
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		t.Fatalf("os.MkdirAll(stateDir) error = %v", err)
	}
	if err := os.Chmod(stateDir, 0o755); err != nil {
		t.Fatalf("os.Chmod(stateDir) error = %v", err)
	}

	store, err := Open(stateDir)
	if err != nil {
		t.Fatalf("Open error = %v", err)
	}
	defer func() { _ = store.Close() }()

	if _, err := store.CommitCDCCheckpoints(0, newTestCheckpointSet(
		PartitionResumeToken{PartitionIndex: 0, Data: "tok-1", Source: ResumeTokenSourceInitialCapture},
	)); err != nil {
		t.Fatalf("CommitCDCCheckpoints(gen 1) error = %v", err)
	}

	epochDir, err := store.EpochDir(0, 1)
	if err != nil {
		t.Fatalf("EpochDir error = %v", err)
	}
	ownedDirs := []string{
		stateDir,
		filepath.Join(stateDir, "pairs"),
		filepath.Join(stateDir, "pairs", "pair0"),
		filepath.Join(stateDir, "pairs", "pair0", "epochs"),
		epochDir,
	}
	assertPerm := func(path string, want os.FileMode) {
		t.Helper()
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("os.Stat(%q) error = %v", path, err)
		}
		if got := info.Mode().Perm(); got != want {
			t.Errorf("%q perm = %#o, want %#o", path, got, want)
		}
	}

	assertPerm(parentDir, 0o755)
	for _, d := range ownedDirs {
		assertPerm(d, DirPerm)
	}
	g1Path, _ := store.CheckpointPath(0, 1, 1)
	assertPerm(g1Path, FilePerm)

	// Re-loosen permissions across owned dirs before gen 2 and verify they are re-tightened.
	for _, d := range ownedDirs {
		if err := os.Chmod(d, 0o755); err != nil {
			t.Fatalf("os.Chmod(%q, 0755) error = %v", d, err)
		}
	}

	if _, err := store.CommitCDCCheckpoints(0, newTestCheckpointSet(
		PartitionResumeToken{PartitionIndex: 0, Data: "tok-2", Source: ResumeTokenSourceCDCCheckpoint},
	)); err != nil {
		t.Fatalf("CommitCDCCheckpoints(gen 2) error = %v", err)
	}

	assertPerm(parentDir, 0o755)
	for _, d := range ownedDirs {
		assertPerm(d, DirPerm)
	}
	g2Path, _ := store.CheckpointPath(0, 1, 2)
	assertPerm(g2Path, FilePerm)
}

func TestCDCCheckpoints_StoreGuardsAndOverflow(t *testing.T) {
	validSet := newTestCheckpointSet(
		PartitionResumeToken{PartitionIndex: 0, Data: "tok-0", Source: ResumeTokenSourceCDCCheckpoint},
	)

	t.Run("nil_store", func(t *testing.T) {
		var nilStore *StateStore
		if _, err := nilStore.CheckpointPath(-1, 0, 0); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("nil.CheckpointPath error = %v, want ErrStoreClosed", err)
		}
		if _, err := nilStore.CommitCDCCheckpoints(-1, CDCCheckpointSet{}); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("nil.CommitCDCCheckpoints error = %v, want ErrStoreClosed", err)
		}
		if _, found, err := nilStore.LoadCDCCheckpoints(-1); found || !errors.Is(err, ErrStoreClosed) {
			t.Errorf("nil.LoadCDCCheckpoints = (_, %v, %v), want (false, ErrStoreClosed)", found, err)
		}
		if valid, err := nilStore.HasValidResumeToken(-1); valid || !errors.Is(err, ErrStoreClosed) {
			t.Errorf("nil.HasValidResumeToken = (%v, %v), want (false, ErrStoreClosed)", valid, err)
		}
		if adv, reason, err := nilStore.HasCDCAdvanced(-1); adv || reason != "" || !errors.Is(err, ErrStoreClosed) {
			t.Errorf("nil.HasCDCAdvanced = (%v, %q, %v), want (false, \"\", ErrStoreClosed)", adv, reason, err)
		}
	})

	t.Run("closed_rw_and_ro_stores", func(t *testing.T) {
		for _, ro := range []bool{false, true} {
			stateDir := filepath.Join(t.TempDir(), fmt.Sprintf("closed-ro-%v", ro))
			store, err := Open(stateDir, WithReadOnly(ro))
			if err != nil {
				t.Fatalf("Open(ro=%v) error = %v", ro, err)
			}
			if err := store.Close(); err != nil {
				t.Fatalf("Close error = %v", err)
			}

			if _, err := store.CheckpointPath(-1, 0, 0); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("closed(ro=%v).CheckpointPath error = %v, want ErrStoreClosed", ro, err)
			}
			if _, err := store.CommitCDCCheckpoints(-1, CDCCheckpointSet{}); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("closed(ro=%v).CommitCDCCheckpoints error = %v, want ErrStoreClosed", ro, err)
			}
			if _, _, err := store.LoadCDCCheckpoints(-1); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("closed(ro=%v).LoadCDCCheckpoints error = %v, want ErrStoreClosed", ro, err)
			}
			if _, err := store.HasValidResumeToken(-1); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("closed(ro=%v).HasValidResumeToken error = %v, want ErrStoreClosed", ro, err)
			}
			if _, _, err := store.HasCDCAdvanced(-1); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("closed(ro=%v).HasCDCAdvanced error = %v, want ErrStoreClosed", ro, err)
			}
			if _, statErr := os.Stat(stateDir); !os.IsNotExist(statErr) {
				t.Errorf("closed store wrote to %q", stateDir)
			}
		}
	})

	t.Run("read_only_store_rejects_commit_before_arg_validation", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "ro")
		store, err := Open(stateDir, WithReadOnly(true))
		if err != nil {
			t.Fatalf("Open(ro=true) error = %v", err)
		}
		defer func() { _ = store.Close() }()

		if _, err := store.CommitCDCCheckpoints(-1, CDCCheckpointSet{}); !errors.Is(err, ErrReadOnly) {
			t.Errorf("ro.CommitCDCCheckpoints error = %v, want ErrReadOnly", err)
		}
		if _, statErr := os.Stat(stateDir); !os.IsNotExist(statErr) {
			t.Errorf("read-only store wrote to %q", stateDir)
		}
	})

	t.Run("invalid_args", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "args")
		store, err := Open(stateDir)
		if err != nil {
			t.Fatalf("Open error = %v", err)
		}
		defer func() { _ = store.Close() }()

		if _, err := store.CheckpointPath(-1, 1, 1); err == nil {
			t.Errorf("CheckpointPath(-1, 1, 1) error = nil, want error")
		}
		if _, err := store.CheckpointPath(0, 0, 1); err == nil {
			t.Errorf("CheckpointPath(0, 0, 1) error = nil, want error")
		}
		if _, err := store.CheckpointPath(0, 1, 0); err == nil {
			t.Errorf("CheckpointPath(0, 1, 0) error = nil, want error")
		}
		if _, err := store.CommitCDCCheckpoints(-1, validSet); err == nil {
			t.Errorf("CommitCDCCheckpoints(-1) error = nil, want error")
		}
		if _, _, err := store.LoadCDCCheckpoints(-1); err == nil {
			t.Errorf("LoadCDCCheckpoints(-1) error = nil, want error")
		}
		if _, err := store.HasValidResumeToken(-1); err == nil {
			t.Errorf("HasValidResumeToken(-1) error = nil, want error")
		}
		if _, _, err := store.HasCDCAdvanced(-1); err == nil {
			t.Errorf("HasCDCAdvanced(-1) error = nil, want error")
		}
		if _, statErr := os.Stat(stateDir); !os.IsNotExist(statErr) {
			t.Errorf("invalid args created %q on disk", stateDir)
		}
	})

	t.Run("active_checkpoint_gen_max_int_overflow_fails_closed", func(t *testing.T) {
		const sentinelToken = "SECRET_OVERFLOW_TOKEN"
		stateDir := t.TempDir()
		manifestJSON := fmt.Sprintf(
			`{"schemaVersion":1,"pairs":{"pair0":{"activeEpoch":1,"activeCheckpointGen":%d,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1}}}`,
			math.MaxInt,
		)
		if err := os.WriteFile(filepath.Join(stateDir, ManifestFileName), []byte(manifestJSON), FilePerm); err != nil {
			t.Fatalf("write manifest.json error = %v", err)
		}

		store, err := Open(stateDir)
		if err != nil {
			t.Fatalf("Open error = %v", err)
		}
		defer func() { _ = store.Close() }()

		before := store.Manifest()
		_, err = store.CommitCDCCheckpoints(0, newTestCheckpointSet(
			PartitionResumeToken{PartitionIndex: 0, Data: sentinelToken, Source: ResumeTokenSourceCDCCheckpoint},
		))
		if err == nil {
			t.Fatalf("CommitCDCCheckpoints at math.MaxInt error = nil, want overflow error")
		}
		if strings.Contains(err.Error(), sentinelToken) {
			t.Errorf("overflow error leaked sentinel token: %v", err)
		}
		if diff := cmp.Diff(before, store.Manifest()); diff != "" {
			t.Errorf("Manifest() mutated on overflow (-want +got):\n%s", diff)
		}
		if _, statErr := os.Stat(filepath.Join(stateDir, "pairs")); !os.IsNotExist(statErr) {
			t.Errorf("overflow created pairs/ directory (stat err = %v)", statErr)
		}
	})
}

func TestCDCCheckpoints_ConcurrentCommitsAndReads(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "concurrent-state")
	store, err := Open(stateDir)
	if err != nil {
		t.Fatalf("Open error = %v", err)
	}
	defer func() { _ = store.Close() }()

	const (
		samePairWriters = 12
		readerWorkers   = 4
		readsPerWorker  = 15
	)

	start := make(chan struct{})
	var wg sync.WaitGroup
	errCh := make(chan error, samePairWriters+2+readerWorkers)

	// Writers committing to pair 0 (past retention threshold of 10 generations).
	for i := range samePairWriters {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			_, err := store.CommitCDCCheckpoints(0, newTestCheckpointSet(
				PartitionResumeToken{PartitionIndex: 1, Data: fmt.Sprintf("p1-%d", id), Source: ResumeTokenSourceCDCCheckpoint},
				PartitionResumeToken{PartitionIndex: 0, Data: fmt.Sprintf("p0-%d", id), Timestamp: time.Now(), Source: ResumeTokenSourceCDCCheckpoint},
			))
			if err != nil {
				errCh <- fmt.Errorf("pair 0 writer %d: %w", id, err)
			}
		}(i)
	}

	// Writers committing concurrently to distinct pairs 1 and 2.
	for _, pairIdx := range []int{1, 2} {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			<-start
			for g := 1; g <= 3; g++ {
				if _, err := store.CommitCDCCheckpoints(p, newTestCheckpointSet(
					PartitionResumeToken{PartitionIndex: 0, Data: fmt.Sprintf("pair%d-g%d", p, g), Source: ResumeTokenSourceCDCCheckpoint},
				)); err != nil {
					errCh <- fmt.Errorf("pair %d writer step %d: %w", p, g, err)
					return
				}
			}
		}(pairIdx)
	}

	// Concurrent readers inspecting pair 0 while writers mutate and prune.
	for r := range readerWorkers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			for iter := range readsPerWorker {
				set, found, err := store.LoadCDCCheckpoints(0)
				if err != nil {
					errCh <- fmt.Errorf("reader %d iter %d LoadCDCCheckpoints: %w", id, iter, err)
					return
				}
				if found && (set.Generation < 1 || len(set.Partitions) != 2) {
					errCh <- fmt.Errorf("reader %d iter %d got invalid set: %+v", id, iter, set)
					return
				}
				if _, err := store.HasValidResumeToken(0); err != nil {
					errCh <- fmt.Errorf("reader %d iter %d HasValidResumeToken: %w", id, iter, err)
					return
				}
				if _, _, err := store.HasCDCAdvanced(0); err != nil {
					errCh <- fmt.Errorf("reader %d iter %d HasCDCAdvanced: %w", id, iter, err)
					return
				}
				if _, err := store.CheckpointPath(0, 1, 1); err != nil {
					errCh <- fmt.Errorf("reader %d iter %d CheckpointPath: %w", id, iter, err)
					return
				}
			}
		}(r)
	}

	close(start)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Error(err)
	}

	pm0, ok := store.PairManifest(0)
	if !ok || pm0.ActiveCheckpointGen != samePairWriters {
		t.Fatalf("PairManifest(0) = (%+v, %v), want ActiveCheckpointGen=%d", pm0, ok, samePairWriters)
	}
	for _, p := range []int{1, 2} {
		pm, ok := store.PairManifest(p)
		if !ok || pm.ActiveCheckpointGen != 3 {
			t.Errorf("PairManifest(%d) = (%+v, %v), want ActiveCheckpointGen=3", p, pm, ok)
		}
	}

	epochDir0, err := store.EpochDir(0, 1)
	if err != nil {
		t.Fatalf("EpochDir error = %v", err)
	}
	entries, err := os.ReadDir(epochDir0)
	if err != nil {
		t.Fatalf("os.ReadDir(%q) error = %v", epochDir0, err)
	}
	if len(entries) != DefaultRetainedCheckpointGens {
		t.Errorf("pair 0 epochDir entry count = %d, want %d retained files", len(entries), DefaultRetainedCheckpointGens)
	}
	assertNoTempFiles(t, stateDir)
	assertNoTempFiles(t, epochDir0)

	roStore, err := Open(stateDir, WithReadOnly(true))
	if err != nil {
		t.Fatalf("reopen read-only error = %v", err)
	}
	defer func() { _ = roStore.Close() }()

	loaded0, found, err := roStore.LoadCDCCheckpoints(0)
	if err != nil || !found || loaded0.Generation != samePairWriters {
		t.Errorf("roStore.LoadCDCCheckpoints(0) = (gen=%d, found=%v, err=%v), want (gen=%d, true, nil)", loaded0.Generation, found, err, samePairWriters)
	}
}
