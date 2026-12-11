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

func mustCheckpointPath(t *testing.T, store *StateStore, jobID string, epoch, gen int) string {
	t.Helper()
	p, err := store.CheckpointPath(jobID, epoch, gen)
	if err != nil {
		t.Fatalf("CheckpointPath(%q, %d, %d) error = %v", jobID, epoch, gen, err)
	}
	return p
}

func mustCommitSingleToken(t *testing.T, store *StateStore, jobID string, data, source string) CDCCheckpointSet {
	t.Helper()
	committed, err := store.CommitCDCCheckpoints(jobID, newTestCheckpointSet(
		PartitionResumeToken{PartitionIndex: 0, Data: data, Source: source},
	))
	if err != nil {
		t.Fatalf("CommitCDCCheckpoints(jobID=%q, data=%q, source=%q) error = %v", jobID, data, source, err)
	}
	return committed
}

func TestCommitAndLoadCDCCheckpoints_LifecycleAndIsolation(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	store := openTestStore(t, stateDir)
	jobID, _ := mustEnsureJobEpoch(t, store, 0)

	if err := store.RecordStep(jobID, "backfill", StepRecord{State: StepCompleted}); err != nil {
		t.Fatalf("RecordStep(%q, backfill) error = %v", jobID, err)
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
	committed1, err := store.CommitCDCCheckpoints(jobID, gen1Input)
	afterGen1 := time.Now().UTC().Round(0)
	if err != nil {
		t.Fatalf("CommitCDCCheckpoints(%q, gen1) error = %v", jobID, err)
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
	jm1, ok := store.JobManifest(jobID)
	if !ok {
		t.Fatalf("JobManifest(%q) ok = false, want true", jobID)
	}
	if jm1.ActiveEpoch != 1 || jm1.ActiveCheckpointGen != 1 || jm1.Steps["backfill"].State != StepCompleted {
		t.Errorf("JobManifest(%q) after gen1 = %+v, want ActiveEpoch=1 ActiveCheckpointGen=1 backfill=completed", jobID, jm1)
	}
	if !jm1.UpdatedAt.Equal(committed1.UpdatedAt) {
		t.Errorf("JobManifest(%q).UpdatedAt = %v, want %v", jobID, jm1.UpdatedAt, committed1.UpdatedAt)
	}

	valid, err := store.HasValidResumeToken(jobID)
	if err != nil || !valid {
		t.Errorf("HasValidResumeToken(%q) after gen1 = (%v, %v), want (true, nil)", jobID, valid, err)
	}
	advanced, reason, err := store.HasCDCAdvanced(jobID)
	if err != nil || advanced || reason != "" {
		t.Errorf("HasCDCAdvanced(%q) after gen1 = (%v, %q, %v), want (false, \"\", nil)", jobID, advanced, reason, err)
	}

	// Commit gen 2 with unsorted [2, 0, 1] and stale caller metadata.
	gen2Input := newTestCheckpointSet(
		PartitionResumeToken{PartitionIndex: 2, Data: "tok-2", Timestamp: tsNonUTC, Source: ResumeTokenSourceCDCCheckpoint},
		PartitionResumeToken{PartitionIndex: 0, Data: paddedToken, Source: ResumeTokenSourceInitialCapture},
		PartitionResumeToken{PartitionIndex: 1, Data: "tok-1b", Timestamp: tsNonUTC, Source: ResumeTokenSourceCDCCheckpoint},
	)
	gen2Input.Generation = 99
	gen2Input.UpdatedAt = pastTime

	committed2, err := store.CommitCDCCheckpoints(jobID, gen2Input)
	if err != nil {
		t.Fatalf("CommitCDCCheckpoints(%q, gen2) error = %v", jobID, err)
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

	loaded, found, err := store.LoadCDCCheckpoints(jobID)
	if err != nil || !found {
		t.Fatalf("LoadCDCCheckpoints(%q) = (_, %v, %v), want (set, true, nil)", jobID, found, err)
	}
	committed2.Partitions[0].Data = savedData
	if diff := cmp.Diff(committed2, loaded); diff != "" {
		t.Errorf("LoadCDCCheckpoints(%q) diff (-want +got):\n%s", jobID, diff)
	}

	// Verify read-only reopen round-trip.
	roStore := openTestStore(t, stateDir, WithReadOnly(true))

	roLoaded, roFound, err := roStore.LoadCDCCheckpoints(jobID)
	if err != nil || !roFound {
		t.Fatalf("roStore.LoadCDCCheckpoints(%q) = (_, %v, %v), want (set, true, nil)", jobID, roFound, err)
	}
	if diff := cmp.Diff(committed2, roLoaded); diff != "" {
		t.Errorf("roStore.LoadCDCCheckpoints(%q) diff (-want +got):\n%s", jobID, diff)
	}

	adv2, reason2, err := roStore.HasCDCAdvanced(jobID)
	wantReason := "checkpoint g0002 partition 1 has source=cdc_checkpoint (timestamp 2026-05-01T12:34:56Z)"
	if err != nil || !adv2 || reason2 != wantReason {
		t.Errorf("roStore.HasCDCAdvanced(%q) = (%v, %q, %v), want (true, %q, nil)", jobID, adv2, reason2, err, wantReason)
	}

	epochDir := mustEpochDir(t, store, jobID, 1)
	assertNoTempFiles(t, stateDir)
	assertNoTempFiles(t, epochDir)
}

func TestCDCCheckpoints_AbsentAndCheckpointPath(t *testing.T) {
	missingDir := filepath.Join(t.TempDir(), "missing-state")
	roStore := openTestStore(t, missingDir, WithReadOnly(true))
	job0 := testJobUUID(0)
	job2 := testJobUUID(2)

	got, found, err := roStore.LoadCDCCheckpoints(job0)
	if err != nil || found || !cmp.Equal(got, CDCCheckpointSet{}) {
		t.Errorf("LoadCDCCheckpoints(%q) on missing store = (%+v, %v, %v), want (zero, false, nil)", job0, got, found, err)
	}
	valid, err := roStore.HasValidResumeToken(job0)
	if err != nil || valid {
		t.Errorf("HasValidResumeToken(%q) on missing store = (%v, %v), want (false, nil)", job0, valid, err)
	}
	adv, reason, err := roStore.HasCDCAdvanced(job0)
	if err != nil || adv || reason != "" {
		t.Errorf("HasCDCAdvanced(%q) on missing store = (%v, %q, %v), want (false, \"\", nil)", job0, adv, reason, err)
	}

	p4 := mustCheckpointPath(t, roStore, job0, 1, 1)
	wantP4 := filepath.Join(missingDir, "jobs", job0, "epochs", "e0001", "cdc-checkpoints-g0001.json")
	if p4 != wantP4 {
		t.Errorf("CheckpointPath(%q, 1, 1) = %q, want %q", job0, p4, wantP4)
	}

	p5 := mustCheckpointPath(t, roStore, job2, 2, 10000)
	wantP5 := filepath.Join(missingDir, "jobs", job2, "epochs", "e0002", "cdc-checkpoints-g10000.json")
	if p5 != wantP5 {
		t.Errorf("CheckpointPath(%q, 2, 10000) = %q, want %q", job2, p5, wantP5)
	}

	assertNotExist(t, missingDir)

	// Verify unregistered valid UUID on initialized writable store returns absent/false with nil error and zero disk writes.
	rwDir := filepath.Join(t.TempDir(), "rw-state")
	rwStore := openTestStore(t, rwDir)
	registeredID, _ := mustEnsureJobEpoch(t, rwStore, 0)
	unregisteredID := testJobUUID(99)

	if got, found, err := rwStore.LoadCDCCheckpoints(unregisteredID); err != nil || found || !cmp.Equal(got, CDCCheckpointSet{}) {
		t.Errorf("LoadCDCCheckpoints(unregistered) = (%+v, %v, %v), want (zero, false, nil)", got, found, err)
	}
	if valid, err := rwStore.HasValidResumeToken(unregisteredID); err != nil || valid {
		t.Errorf("HasValidResumeToken(unregistered) = (%v, %v), want (false, nil)", valid, err)
	}
	if adv, reason, err := rwStore.HasCDCAdvanced(unregisteredID); err != nil || adv || reason != "" {
		t.Errorf("HasCDCAdvanced(unregistered) = (%v, %q, %v), want (false, \"\", nil)", adv, reason, err)
	}
	assertNotExist(t, filepath.Join(rwDir, jobsDirName, unregisteredID))

	// Also verify ActiveCheckpointGen == 0 after EnsureJobEpoch.
	got, found, err = rwStore.LoadCDCCheckpoints(registeredID)
	if err != nil || found || !cmp.Equal(got, CDCCheckpointSet{}) {
		t.Errorf("LoadCDCCheckpoints(%q) with gen=0 = (%+v, %v, %v), want (zero, false, nil)", registeredID, got, found, err)
	}
}

func TestLoadCDCCheckpoints_SortsDiskPartitionsAndNormalizesTimestamps(t *testing.T) {
	stateDir := t.TempDir()
	jobID := testJobUUID(0)
	seedJobManifest(t, stateDir, jobID, testJobIdentity(0), testJobScope(), func(jm *JobManifest) {
		jm.ActiveCheckpointGen = 1
	})

	store := openTestStore(t, stateDir, WithReadOnly(true))

	cpPath := mustCheckpointPath(t, store, jobID, 1, 1)
	mustMkdirAll(t, filepath.Dir(cpPath), DirPerm)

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
	mustWriteFile(t, cpPath, []byte(diskJSON), FilePerm)

	loaded, found, err := store.LoadCDCCheckpoints(jobID)
	if err != nil || !found {
		t.Fatalf("LoadCDCCheckpoints(%q) = (_, %v, %v), want (set, true, nil)", jobID, found, err)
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
			store := openTestStore(t, stateDir)
			jobID, _ := mustEnsureJobEpoch(t, store, 0)

			gen1 := mustCommitSingleToken(t, store, jobID, "committed-gen1", ResumeTokenSourceInitialCapture)

			orphanPath := mustCheckpointPath(t, store, jobID, 1, 2)
			mustWriteFile(t, orphanPath, tc.orphanBytes, FilePerm)

			// Reads still observe gen 1.
			loaded1, found, err := store.LoadCDCCheckpoints(jobID)
			if err != nil || !found {
				t.Fatalf("LoadCDCCheckpoints(%q) before recovery = (_, %v, %v), want true, nil", jobID, found, err)
			}
			if diff := cmp.Diff(gen1, loaded1); diff != "" {
				t.Errorf("LoadCDCCheckpoints(%q) diff (-want +got):\n%s", jobID, diff)
			}
			if valid, err := store.HasValidResumeToken(jobID); err != nil || !valid {
				t.Errorf("HasValidResumeToken(%q) = (%v, %v), want (true, nil)", jobID, valid, err)
			}
			if adv, _, err := store.HasCDCAdvanced(jobID); err != nil || adv {
				t.Errorf("HasCDCAdvanced(%q) = (%v, _, %v), want (false, nil)", jobID, adv, err)
			}

			// Subsequent commit supersedes orphan g0002 and flips ActiveCheckpointGen to 2.
			gen2 := mustCommitSingleToken(t, store, jobID, "new-gen2", ResumeTokenSourceCDCCheckpoint)
			if gen2.Generation != 2 {
				t.Errorf("gen2.Generation = %d, want 2", gen2.Generation)
			}
			loaded2, found, err := store.LoadCDCCheckpoints(jobID)
			if err != nil || !found {
				t.Fatalf("LoadCDCCheckpoints(%q) after recovery = (_, %v, %v), want true, nil", jobID, found, err)
			}
			if diff := cmp.Diff(gen2, loaded2); diff != "" {
				t.Errorf("LoadCDCCheckpoints(%q) after recovery diff (-want +got):\n%s", jobID, diff)
			}
			if adv, _, err := store.HasCDCAdvanced(jobID); err != nil || !adv {
				t.Errorf("HasCDCAdvanced(%q) after recovery = (%v, _, %v), want (true, nil)", jobID, adv, err)
			}

			epochDir := mustEpochDir(t, store, jobID, 1)
			assertNoTempFiles(t, stateDir)
			assertNoTempFiles(t, epochDir)
		})
	}
}

func TestCommitCDCCheckpoints_Phase2FailureLeavesStoreConsistent(t *testing.T) {
	const sentinelToken = "SECRET_PHASE2_SENTINEL_TOKEN"

	t.Run("first_checkpoint_for_registered_job", func(t *testing.T) {
		stateDir := t.TempDir()
		store := openTestStore(t, stateDir)
		jobID, _ := mustEnsureJobEpoch(t, store, 0)

		// Block Phase 2 by replacing manifest.json with a directory.
		manifestPath := filepath.Join(stateDir, ManifestFileName)
		if err := os.Remove(manifestPath); err != nil {
			t.Fatalf("os.Remove(manifest.json) error = %v", err)
		}
		mustMkdirAll(t, manifestPath, DirPerm)

		before := store.Manifest()
		_, err := store.CommitCDCCheckpoints(jobID, newTestCheckpointSet(
			PartitionResumeToken{PartitionIndex: 0, Data: sentinelToken, Source: ResumeTokenSourceInitialCapture},
		))
		assertNoSentinels(t, err, sentinelToken)
		if diff := cmp.Diff(before, store.Manifest()); diff != "" {
			t.Errorf("Manifest() mutated after Phase 2 failure (-want +got):\n%s", diff)
		}

		epochDir := mustEpochDir(t, store, jobID, 1)
		assertNoTempFiles(t, stateDir)
		assertNoTempFiles(t, epochDir)
	})

	t.Run("existing_job_skips_pruning_on_phase2_failure", func(t *testing.T) {
		stateDir := t.TempDir()
		store := openTestStore(t, stateDir)
		jobID, _ := mustEnsureJobEpoch(t, store, 0)

		for i := 1; i <= DefaultRetainedCheckpointGens; i++ {
			mustCommitSingleToken(t, store, jobID, fmt.Sprintf("tok-%d", i), ResumeTokenSourceCDCCheckpoint)
		}

		// Replace manifest.json with a directory so gen 11 fails at Phase 2.
		manifestPath := filepath.Join(stateDir, ManifestFileName)
		if err := os.Remove(manifestPath); err != nil {
			t.Fatalf("os.Remove(manifest.json) error = %v", err)
		}
		mustMkdirAll(t, manifestPath, DirPerm)

		before := store.Manifest()
		_, err := store.CommitCDCCheckpoints(jobID, newTestCheckpointSet(
			PartitionResumeToken{PartitionIndex: 0, Data: sentinelToken, Source: ResumeTokenSourceCDCCheckpoint},
		))
		assertNoSentinels(t, err, sentinelToken)
		if diff := cmp.Diff(before, store.Manifest()); diff != "" {
			t.Errorf("Manifest() mutated after Phase 2 failure (-want +got):\n%s", diff)
		}

		// g0001 must still exist because pruning is skipped when Phase 2 fails.
		gen1Path := mustCheckpointPath(t, store, jobID, 1, 1)
		if _, err := os.Stat(gen1Path); err != nil {
			t.Errorf("expected g0001 to remain unpruned on Phase 2 failure, stat err = %v", err)
		}

		epochDir := mustEpochDir(t, store, jobID, 1)
		assertNoTempFiles(t, stateDir)
		assertNoTempFiles(t, epochDir)
	})
}

func TestCommitCDCCheckpoints_RejectsUnregisteredJobWithoutDiskWrites(t *testing.T) {
	const sentinelToken = "SECRET_UNREGISTERED_JOB_TOKEN"

	t.Run("uninitialized_store", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "uninit-state")
		store := openTestStore(t, stateDir)
		unregisteredID := testJobUUID(0)

		_, err := store.CommitCDCCheckpoints(unregisteredID, newTestCheckpointSet(
			PartitionResumeToken{PartitionIndex: 0, Data: sentinelToken, Source: ResumeTokenSourceInitialCapture},
		))
		if !errors.Is(err, ErrJobNotFound) {
			t.Fatalf("CommitCDCCheckpoints(unregistered) error = %v, want ErrJobNotFound", err)
		}
		assertNoSentinels(t, err, sentinelToken)
		if _, ok := store.JobManifest(unregisteredID); ok {
			t.Errorf("JobManifest(%q) ok = true, want false", unregisteredID)
		}
		assertNotExist(t, stateDir)
	})

	t.Run("initialized_store_with_sibling_job", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "init-state")
		store := openTestStore(t, stateDir)
		registeredID, _ := mustEnsureJobEpoch(t, store, 0)
		unregisteredID := testJobUUID(1)
		before := store.Manifest()

		_, err := store.CommitCDCCheckpoints(unregisteredID, newTestCheckpointSet(
			PartitionResumeToken{PartitionIndex: 0, Data: sentinelToken, Source: ResumeTokenSourceCDCCheckpoint},
		))
		if !errors.Is(err, ErrJobNotFound) {
			t.Fatalf("CommitCDCCheckpoints(unregistered) error = %v, want ErrJobNotFound", err)
		}
		assertNoSentinels(t, err, sentinelToken)
		if diff := cmp.Diff(before, store.Manifest()); diff != "" {
			t.Errorf("Manifest() mutated after unregistered CommitCDCCheckpoints (-want +got):\n%s", diff)
		}
		if _, ok := store.JobManifest(unregisteredID); ok {
			t.Errorf("JobManifest(%q) ok = true, want false", unregisteredID)
		}
		assertNotExist(t, filepath.Join(stateDir, jobsDirName, unregisteredID))
		assertNotExist(t, mustCheckpointPath(t, store, registeredID, 1, 1))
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
			store := openTestStore(t, stateDir)
			jobID, _ := mustEnsureJobEpoch(t, store, 0)
			before := store.Manifest()

			_, err := store.CommitCDCCheckpoints(jobID, tc.set)
			if errors.Is(err, ErrJobNotFound) {
				t.Fatalf("CommitCDCCheckpoints returned unexpected ErrJobNotFound: %v", err)
			}
			assertNoSentinels(t, err, sentinelToken)
			if diff := cmp.Diff(before, store.Manifest()); diff != "" {
				t.Errorf("Manifest() mutated after invalid input (-want +got):\n%s", diff)
			}
			assertNotExist(t, mustCheckpointPath(t, store, jobID, 1, 1))
			assertNoTempFiles(t, stateDir)
			assertNoTempFiles(t, mustEpochDir(t, store, jobID, 1))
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
			jobID := testJobUUID(0)
			seedJobManifest(t, stateDir, jobID, testJobIdentity(0), testJobScope(), func(jm *JobManifest) {
				jm.ActiveCheckpointGen = 1
			})

			store := openTestStore(t, stateDir)

			cpPath := mustCheckpointPath(t, store, jobID, 1, 1)
			mustMkdirAll(t, filepath.Dir(cpPath), DirPerm)
			if !tc.missingFile {
				mustWriteFile(t, cpPath, []byte(tc.content), FilePerm)
			}

			_, found, loadErr := store.LoadCDCCheckpoints(jobID)
			if found {
				t.Errorf("LoadCDCCheckpoints(%s) found = true, want false", tc.name)
			}
			assertNoSentinels(t, loadErr, sentinelToken, numericSentinel)

			valid, validErr := store.HasValidResumeToken(jobID)
			if valid {
				t.Errorf("HasValidResumeToken(%s) = true, want false", tc.name)
			}
			assertNoSentinels(t, validErr, sentinelToken, numericSentinel)

			adv, reason, advErr := store.HasCDCAdvanced(jobID)
			if adv || reason != "" {
				t.Errorf("HasCDCAdvanced(%s) = (%v, %q), want (false, \"\")", tc.name, adv, reason)
			}
			assertNoSentinels(t, advErr, sentinelToken, numericSentinel)

			assertNoTempFiles(t, stateDir)
			assertNoTempFiles(t, filepath.Dir(cpPath))
		})
	}
}

func TestCDCCheckpoints_SymlinkAndNonRegularHandling(t *testing.T) {
	setupActiveGen1 := func(t *testing.T) (*StateStore, string, string) {
		t.Helper()
		stateDir := t.TempDir()
		jobID := testJobUUID(0)
		seedJobManifest(t, stateDir, jobID, testJobIdentity(0), testJobScope(), func(jm *JobManifest) {
			jm.ActiveCheckpointGen = 1
		})
		store := openTestStore(t, stateDir)
		cpPath := mustCheckpointPath(t, store, jobID, 1, 1)
		mustMkdirAll(t, filepath.Dir(cpPath), DirPerm)
		return store, jobID, cpPath
	}

	assertAllReadersFail := func(t *testing.T, store *StateStore, jobID string) {
		t.Helper()
		if _, found, err := store.LoadCDCCheckpoints(jobID); err == nil || found {
			t.Errorf("LoadCDCCheckpoints(%q) = (_, %v, %v), want (zero, false, error)", jobID, found, err)
		}
		if valid, err := store.HasValidResumeToken(jobID); err == nil || valid {
			t.Errorf("HasValidResumeToken(%q) = (%v, %v), want (false, error)", jobID, valid, err)
		}
		if adv, reason, err := store.HasCDCAdvanced(jobID); err == nil || adv || reason != "" {
			t.Errorf("HasCDCAdvanced(%q) = (%v, %q, %v), want (false, \"\", error)", jobID, adv, reason, err)
		}
	}

	t.Run("active_checkpoint_valid_symlink_fails_closed", func(t *testing.T) {
		store, jobID, cpPath := setupActiveGen1(t)

		target := filepath.Join(t.TempDir(), "real.json")
		validJSON := `{"generation":1,"hashVersion":"v2-flat-2char-fnv","totalPartitions":1,"partitions":[{"partitionIndex":0,"_data":"tok","source":"cdc_checkpoint"}]}`
		mustWriteFile(t, target, []byte(validJSON), FilePerm)
		createTestSymlink(t, target, cpPath)
		assertAllReadersFail(t, store, jobID)
	})

	t.Run("active_checkpoint_dangling_symlink_fails_closed", func(t *testing.T) {
		store, jobID, cpPath := setupActiveGen1(t)

		createTestSymlink(t, filepath.Join(t.TempDir(), "missing.json"), cpPath)
		assertAllReadersFail(t, store, jobID)
	})

	t.Run("active_checkpoint_directory_fails_closed", func(t *testing.T) {
		store, jobID, cpPath := setupActiveGen1(t)

		mustMkdirAll(t, cpPath, DirPerm)
		assertAllReadersFail(t, store, jobID)
	})

	t.Run("valid_symlinked_state_dir_succeeds", func(t *testing.T) {
		root := t.TempDir()
		realDir := filepath.Join(root, "real-state")
		mustMkdirAll(t, realDir, DirPerm)
		linkDir := filepath.Join(root, "state-link")
		createTestSymlink(t, realDir, linkDir)

		store := openTestStore(t, linkDir)
		jobID, _ := mustEnsureJobEpoch(t, store, 0)

		committed := mustCommitSingleToken(t, store, jobID, "tok-via-link", ResumeTokenSourceCDCCheckpoint)
		loaded, found, err := store.LoadCDCCheckpoints(jobID)
		if err != nil || !found {
			t.Fatalf("LoadCDCCheckpoints via symlinked stateDir = (_, %v, %v)", found, err)
		}
		if diff := cmp.Diff(committed, loaded); diff != "" {
			t.Errorf("LoadCDCCheckpoints diff (-want +got):\n%s", diff)
		}
	})

	t.Run("uncommitted_symlink_replaced_without_mutating_target", func(t *testing.T) {
		stateDir := t.TempDir()
		store := openTestStore(t, stateDir)
		jobID, _ := mustEnsureJobEpoch(t, store, 0)

		mustCommitSingleToken(t, store, jobID, "gen1", ResumeTokenSourceInitialCapture)

		outsideTarget := filepath.Join(t.TempDir(), "outside.json")
		outsideOriginal := []byte("outside-sentinel-content")
		mustWriteFile(t, outsideTarget, outsideOriginal, FilePerm)
		g2Path := mustCheckpointPath(t, store, jobID, 1, 2)
		createTestSymlink(t, outsideTarget, g2Path)

		committed2 := mustCommitSingleToken(t, store, jobID, "gen2", ResumeTokenSourceCDCCheckpoint)
		info, err := os.Lstat(g2Path)
		if err != nil {
			t.Fatalf("os.Lstat(g2Path) error = %v", err)
		}
		if !info.Mode().IsRegular() {
			t.Errorf("g2Path mode = %v, want regular file replacing symlink", info.Mode())
		}
		outsideAfter := mustReadFile(t, outsideTarget)
		if !bytes.Equal(outsideAfter, outsideOriginal) {
			t.Errorf("outsideTarget mutated: got %q, want %q", outsideAfter, outsideOriginal)
		}
		loaded, found, err := store.LoadCDCCheckpoints(jobID)
		if err != nil || !found || diffCmp(committed2, loaded) != "" {
			t.Errorf("LoadCDCCheckpoints(%q) after replacing symlink = (%+v, %v, %v), want %+v", jobID, loaded, found, err, committed2)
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
			store := openTestStore(t, t.TempDir())
			jobID, _ := mustEnsureJobEpoch(t, store, 0)

			if _, err := store.CommitCDCCheckpoints(jobID, newTestCheckpointSet(tc.partitions...)); err != nil {
				t.Fatalf("CommitCDCCheckpoints error = %v", err)
			}

			adv, reason, err := store.HasCDCAdvanced(jobID)
			if err != nil {
				t.Fatalf("HasCDCAdvanced(%q) error = %v", jobID, err)
			}
			if adv != tc.wantAdv || reason != tc.wantReason {
				t.Errorf("HasCDCAdvanced(%q) = (%v, %q), want (%v, %q)", jobID, adv, reason, tc.wantAdv, tc.wantReason)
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
		store := openTestStore(t, stateDir)
		jobID, _ := mustEnsureJobEpoch(t, store, 0)

		epochDir := mustEpochDir(t, store, jobID, 1)

		preservedNames := []string{
			"plan-g0001.json",
			"cdc-checkpoints-g0000.json",
			"cdc-checkpoints-g1.json",
			"cdc-checkpoints-g00001.json",
			"cdc-checkpoints-g0001.json.bak",
		}
		for _, name := range preservedNames {
			mustWriteFile(t, filepath.Join(epochDir, name), []byte("keep"), FilePerm)
		}

		for gen := 1; gen <= DefaultRetainedCheckpointGens; gen++ {
			mustCommitSingleToken(t, store, jobID, fmt.Sprintf("tok-%d", gen), ResumeTokenSourceCDCCheckpoint)
		}

		for gen := 1; gen <= DefaultRetainedCheckpointGens; gen++ {
			p := mustCheckpointPath(t, store, jobID, 1, gen)
			if _, err := os.Stat(p); err != nil {
				t.Errorf("at gen 10, expected %q to exist, stat err = %v", p, err)
			}
		}

		for gen := 11; gen <= 12; gen++ {
			mustCommitSingleToken(t, store, jobID, fmt.Sprintf("tok-%d", gen), ResumeTokenSourceCDCCheckpoint)
		}

		for gen := 1; gen <= 2; gen++ {
			assertNotExist(t, mustCheckpointPath(t, store, jobID, 1, gen))
		}
		for gen := 3; gen <= 12; gen++ {
			p := mustCheckpointPath(t, store, jobID, 1, gen)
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
		jobID := testJobUUID(0)
		seedJobManifest(t, stateDir, jobID, testJobIdentity(0), testJobScope(), func(jm *JobManifest) {
			jm.ActiveCheckpointGen = 10
		})

		store := openTestStore(t, stateDir)

		g1Dir := mustCheckpointPath(t, store, jobID, 1, 1)
		mustMkdirAll(t, g1Dir, DirPerm)
		g2Link := mustCheckpointPath(t, store, jobID, 1, 2)
		createTestSymlink(t, filepath.Join(t.TempDir(), "outside.json"), g2Link)

		// Commit gen 11 and gen 12: pruning checks g0001 and g0002 but skips dir and symlink.
		for gen := 11; gen <= 12; gen++ {
			mustCommitSingleToken(t, store, jobID, fmt.Sprintf("tok-%d", gen), ResumeTokenSourceCDCCheckpoint)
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
		jobID := testJobUUID(0)
		seedJobManifest(t, stateDir, jobID, testJobIdentity(0), testJobScope(), func(jm *JobManifest) {
			jm.ActiveCheckpointGen = 10008
		})

		store := openTestStore(t, stateDir)

		epochDir := mustEpochDir(t, store, jobID, 1)
		mustMkdirAll(t, epochDir, DirPerm)

		for gen := 9999; gen <= 10008; gen++ {
			mustWriteFile(t, mustCheckpointPath(t, store, jobID, 1, gen), []byte(`{"stub":true}`), FilePerm)
		}

		for _, wantGen := range []int{10009, 10010} {
			committed := mustCommitSingleToken(t, store, jobID, fmt.Sprintf("tok-%d", wantGen), ResumeTokenSourceCDCCheckpoint)
			if committed.Generation != wantGen {
				t.Fatalf("committed.Generation = %d, want %d", committed.Generation, wantGen)
			}
		}

		for _, prunedGen := range []int{9999, 10000} {
			assertNotExist(t, mustCheckpointPath(t, store, jobID, 1, prunedGen))
		}
		for gen := 10001; gen <= 10010; gen++ {
			p := mustCheckpointPath(t, store, jobID, 1, gen)
			if _, err := os.Stat(p); err != nil {
				t.Errorf("expected gen %d (%q) to be retained, stat err = %v", gen, p, err)
			}
		}
	})
}

func TestCDCCheckpoints_AdvanceEpochAndJobIsolation(t *testing.T) {
	store := openTestStore(t, t.TempDir())
	job0, _ := mustEnsureJobEpoch(t, store, 0)
	job1, _ := mustEnsureJobEpoch(t, store, 1)

	mustCommitSingleToken(t, store, job0, "job0-epoch1", ResumeTokenSourceCDCCheckpoint)
	job1Gen1 := mustCommitSingleToken(t, store, job1, "job1-epoch1", ResumeTokenSourceCDCCheckpoint)

	e1Path := mustCheckpointPath(t, store, job0, 1, 1)
	e1Before := mustReadFile(t, e1Path)

	advancedJob, err := store.AdvanceEpoch(job0, testJobScope(), testJobTuning())
	if err != nil {
		t.Fatalf("AdvanceEpoch(%q) error = %v", job0, err)
	}
	if advancedJob.ActiveEpoch != 2 || advancedJob.ActiveCheckpointGen != 0 {
		t.Fatalf("AdvanceEpoch(%q) = %+v, want ActiveEpoch=2 ActiveCheckpointGen=0", job0, advancedJob)
	}

	// Job 0 has no active checkpoint after epoch reset.
	if got, found, err := store.LoadCDCCheckpoints(job0); err != nil || found || !cmp.Equal(got, CDCCheckpointSet{}) {
		t.Errorf("LoadCDCCheckpoints(%q) after AdvanceEpoch = (%+v, %v, %v), want (zero, false, nil)", job0, got, found, err)
	}
	if valid, err := store.HasValidResumeToken(job0); err != nil || valid {
		t.Errorf("HasValidResumeToken(%q) after AdvanceEpoch = (%v, %v), want (false, nil)", job0, valid, err)
	}
	if adv, reason, err := store.HasCDCAdvanced(job0); err != nil || adv || reason != "" {
		t.Errorf("HasCDCAdvanced(%q) after AdvanceEpoch = (%v, %q, %v), want (false, \"\", nil)", job0, adv, reason, err)
	}

	// Commit 12 generations in epoch 2 on job 0.
	for gen := 1; gen <= 12; gen++ {
		committed := mustCommitSingleToken(t, store, job0, fmt.Sprintf("job0-epoch2-gen%d", gen), ResumeTokenSourceCDCCheckpoint)
		if committed.Generation != gen {
			t.Fatalf("committed.Generation = %d, want %d", committed.Generation, gen)
		}
	}

	// Prior epoch 1 file must remain byte-identical.
	e1After := mustReadFile(t, e1Path)
	if !bytes.Equal(e1Before, e1After) {
		t.Errorf("epoch 1 checkpoint file modified during epoch 2 commits")
	}

	// Job 1 must remain completely unaffected.
	loadedJob1, found, err := store.LoadCDCCheckpoints(job1)
	if err != nil || !found {
		t.Fatalf("LoadCDCCheckpoints(%q) = (_, %v, %v), want (set, true, nil)", job1, found, err)
	}
	if diff := cmp.Diff(job1Gen1, loadedJob1); diff != "" {
		t.Errorf("job 1 checkpoint mutated (-want +got):\n%s", diff)
	}
}

func TestCommitCDCCheckpoints_EnforcesPOSIXPermissions(t *testing.T) {
	requirePOSIXPerms(t)

	parentDir := filepath.Join(t.TempDir(), "parent")
	mustMkdirAll(t, parentDir, 0o755)
	mustChmod(t, 0o755, parentDir)
	stateDir := filepath.Join(parentDir, "state")
	mustMkdirAll(t, stateDir, 0o755)
	mustChmod(t, 0o755, stateDir)

	store := openTestStore(t, stateDir)
	jobID, _ := mustEnsureJobEpoch(t, store, 0)

	mustCommitSingleToken(t, store, jobID, "tok-1", ResumeTokenSourceInitialCapture)

	ownedDirs := epochHierarchyDirs(stateDir, jobID, 1)
	assertPOSIXPerm(t, parentDir, 0o755)
	for _, d := range ownedDirs {
		assertPOSIXPerm(t, d, DirPerm)
	}
	assertPOSIXPerm(t, mustCheckpointPath(t, store, jobID, 1, 1), FilePerm)

	// Re-loosen permissions across owned dirs before gen 2 and verify they are re-tightened.
	mustChmod(t, 0o755, ownedDirs...)

	mustCommitSingleToken(t, store, jobID, "tok-2", ResumeTokenSourceCDCCheckpoint)

	assertPOSIXPerm(t, parentDir, 0o755)
	for _, d := range ownedDirs {
		assertPOSIXPerm(t, d, DirPerm)
	}
	assertPOSIXPerm(t, mustCheckpointPath(t, store, jobID, 1, 2), FilePerm)
}

func TestCDCCheckpoints_StoreGuardsAndOverflow(t *testing.T) {
	validSet := newTestCheckpointSet(
		PartitionResumeToken{PartitionIndex: 0, Data: "tok-0", Source: ResumeTokenSourceCDCCheckpoint},
	)
	validID := testJobUUID(0)

	t.Run("nil_store", func(t *testing.T) {
		var nilStore *StateStore
		if _, err := nilStore.CheckpointPath(validID, 0, 0); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("nil.CheckpointPath error = %v, want ErrStoreClosed", err)
		}
		if _, err := nilStore.CommitCDCCheckpoints(validID, CDCCheckpointSet{}); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("nil.CommitCDCCheckpoints error = %v, want ErrStoreClosed", err)
		}
		if _, found, err := nilStore.LoadCDCCheckpoints(validID); found || !errors.Is(err, ErrStoreClosed) {
			t.Errorf("nil.LoadCDCCheckpoints = (_, %v, %v), want (false, ErrStoreClosed)", found, err)
		}
		if valid, err := nilStore.HasValidResumeToken(validID); valid || !errors.Is(err, ErrStoreClosed) {
			t.Errorf("nil.HasValidResumeToken = (%v, %v), want (false, ErrStoreClosed)", valid, err)
		}
		if adv, reason, err := nilStore.HasCDCAdvanced(validID); adv || reason != "" || !errors.Is(err, ErrStoreClosed) {
			t.Errorf("nil.HasCDCAdvanced = (%v, %q, %v), want (false, \"\", ErrStoreClosed)", adv, reason, err)
		}
	})

	t.Run("closed_rw_and_ro_stores", func(t *testing.T) {
		for _, ro := range []bool{false, true} {
			stateDir := filepath.Join(t.TempDir(), fmt.Sprintf("closed-ro-%v", ro))
			store := openTestStore(t, stateDir, WithReadOnly(ro))
			if err := store.Close(); err != nil {
				t.Fatalf("Close error = %v", err)
			}

			if _, err := store.CheckpointPath(validID, 0, 0); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("closed(ro=%v).CheckpointPath error = %v, want ErrStoreClosed", ro, err)
			}
			if _, err := store.CommitCDCCheckpoints(validID, CDCCheckpointSet{}); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("closed(ro=%v).CommitCDCCheckpoints error = %v, want ErrStoreClosed", ro, err)
			}
			if _, _, err := store.LoadCDCCheckpoints(validID); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("closed(ro=%v).LoadCDCCheckpoints error = %v, want ErrStoreClosed", ro, err)
			}
			if _, err := store.HasValidResumeToken(validID); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("closed(ro=%v).HasValidResumeToken error = %v, want ErrStoreClosed", ro, err)
			}
			if _, _, err := store.HasCDCAdvanced(validID); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("closed(ro=%v).HasCDCAdvanced error = %v, want ErrStoreClosed", ro, err)
			}
			assertNotExist(t, stateDir)
		}
	})

	t.Run("read_only_store_rejects_commit_before_arg_validation", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "ro")
		store := openTestStore(t, stateDir, WithReadOnly(true))

		if _, err := store.CommitCDCCheckpoints("not-a-uuid", CDCCheckpointSet{}); !errors.Is(err, ErrReadOnly) {
			t.Errorf("ro.CommitCDCCheckpoints error = %v, want ErrReadOnly", err)
		}
		assertNotExist(t, stateDir)
	})

	t.Run("invalid_args", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "args")
		store := openTestStore(t, stateDir)

		invalidIDs := []struct {
			name string
			id   string
		}{
			{name: "empty", id: ""},
			{name: "path_traversal", id: "../pair0"},
			{name: "nil_uuid", id: "00000000-0000-0000-0000-000000000000"},
			{name: "uppercase", id: "00000000-0000-4000-8000-00000000000A"},
			{name: "non_uuid", id: "not-a-uuid"},
		}
		for _, tc := range invalidIDs {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := store.CheckpointPath(tc.id, 1, 1); err == nil {
					t.Errorf("CheckpointPath(%q, 1, 1) error = nil, want error", tc.id)
				}
				if _, err := store.CommitCDCCheckpoints(tc.id, validSet); err == nil {
					t.Errorf("CommitCDCCheckpoints(%q) error = nil, want error", tc.id)
				}
				if _, found, err := store.LoadCDCCheckpoints(tc.id); err == nil || found {
					t.Errorf("LoadCDCCheckpoints(%q) = (_, %v, %v), want (false, error)", tc.id, found, err)
				}
				if valid, err := store.HasValidResumeToken(tc.id); err == nil || valid {
					t.Errorf("HasValidResumeToken(%q) = (%v, %v), want (false, error)", tc.id, valid, err)
				}
				if adv, reason, err := store.HasCDCAdvanced(tc.id); err == nil || adv || reason != "" {
					t.Errorf("HasCDCAdvanced(%q) = (%v, %q, %v), want (false, \"\", error)", tc.id, adv, reason, err)
				}
			})
		}

		if _, err := store.CheckpointPath(validID, 0, 1); err == nil {
			t.Errorf("CheckpointPath(%q, 0, 1) error = nil, want error", validID)
		}
		if _, err := store.CheckpointPath(validID, 1, 0); err == nil {
			t.Errorf("CheckpointPath(%q, 1, 0) error = nil, want error", validID)
		}
		assertNotExist(t, stateDir)
	})

	t.Run("active_checkpoint_gen_max_int_overflow_fails_closed", func(t *testing.T) {
		const sentinelToken = "SECRET_OVERFLOW_TOKEN"
		stateDir := t.TempDir()
		jobID := testJobUUID(0)
		seedJobManifest(t, stateDir, jobID, testJobIdentity(0), testJobScope(), func(jm *JobManifest) {
			jm.ActiveCheckpointGen = math.MaxInt
		})

		store := openTestStore(t, stateDir)

		before := store.Manifest()
		_, err := store.CommitCDCCheckpoints(jobID, newTestCheckpointSet(
			PartitionResumeToken{PartitionIndex: 0, Data: sentinelToken, Source: ResumeTokenSourceCDCCheckpoint},
		))
		assertNoSentinels(t, err, sentinelToken)
		if diff := cmp.Diff(before, store.Manifest()); diff != "" {
			t.Errorf("Manifest() mutated on overflow (-want +got):\n%s", diff)
		}
		assertNotExist(t, filepath.Join(stateDir, jobsDirName))
	})
}

func TestCDCCheckpoints_ConcurrentCommitsAndReads(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "concurrent-state")
	store := openTestStore(t, stateDir)
	job0, _ := mustEnsureJobEpoch(t, store, 0)
	job1, _ := mustEnsureJobEpoch(t, store, 1)
	job2, _ := mustEnsureJobEpoch(t, store, 2)

	const (
		sameJobWriters = 12
		readerWorkers  = 4
		readsPerWorker = 15
	)

	start := make(chan struct{})
	var wg sync.WaitGroup
	errCh := make(chan error, sameJobWriters+2+readerWorkers)

	// Writers committing to job 0 (past retention threshold of 10 generations).
	for i := range sameJobWriters {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			_, err := store.CommitCDCCheckpoints(job0, newTestCheckpointSet(
				PartitionResumeToken{PartitionIndex: 1, Data: fmt.Sprintf("p1-%d", id), Source: ResumeTokenSourceCDCCheckpoint},
				PartitionResumeToken{PartitionIndex: 0, Data: fmt.Sprintf("p0-%d", id), Timestamp: time.Now(), Source: ResumeTokenSourceCDCCheckpoint},
			))
			if err != nil {
				errCh <- fmt.Errorf("job 0 writer %d: %w", id, err)
			}
		}(i)
	}

	// Writers committing concurrently to distinct jobs 1 and 2.
	for _, jobID := range []string{job1, job2} {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			<-start
			for g := 1; g <= 3; g++ {
				if _, err := store.CommitCDCCheckpoints(id, newTestCheckpointSet(
					PartitionResumeToken{PartitionIndex: 0, Data: fmt.Sprintf("job-%s-g%d", id, g), Source: ResumeTokenSourceCDCCheckpoint},
				)); err != nil {
					errCh <- fmt.Errorf("job %s writer step %d: %w", id, g, err)
					return
				}
			}
		}(jobID)
	}

	// Concurrent readers inspecting job 0 while writers mutate and prune.
	for r := range readerWorkers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			for iter := range readsPerWorker {
				set, found, err := store.LoadCDCCheckpoints(job0)
				if err != nil {
					errCh <- fmt.Errorf("reader %d iter %d LoadCDCCheckpoints: %w", id, iter, err)
					return
				}
				if found && (set.Generation < 1 || len(set.Partitions) != 2) {
					errCh <- fmt.Errorf("reader %d iter %d got invalid set: %+v", id, iter, set)
					return
				}
				if _, err := store.HasValidResumeToken(job0); err != nil {
					errCh <- fmt.Errorf("reader %d iter %d HasValidResumeToken: %w", id, iter, err)
					return
				}
				if _, _, err := store.HasCDCAdvanced(job0); err != nil {
					errCh <- fmt.Errorf("reader %d iter %d HasCDCAdvanced: %w", id, iter, err)
					return
				}
				if _, err := store.CheckpointPath(job0, 1, 1); err != nil {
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

	jm0, ok := store.JobManifest(job0)
	if !ok || jm0.ActiveCheckpointGen != sameJobWriters {
		t.Fatalf("JobManifest(%q) = (%+v, %v), want ActiveCheckpointGen=%d", job0, jm0, ok, sameJobWriters)
	}
	for _, id := range []string{job1, job2} {
		jm, ok := store.JobManifest(id)
		if !ok || jm.ActiveCheckpointGen != 3 {
			t.Errorf("JobManifest(%q) = (%+v, %v), want ActiveCheckpointGen=3", id, jm, ok)
		}
	}

	epochDir0 := mustEpochDir(t, store, job0, 1)
	entries, err := os.ReadDir(epochDir0)
	if err != nil {
		t.Fatalf("os.ReadDir(%q) error = %v", epochDir0, err)
	}
	checkpointFileCount := 0
	hasEpochConfig := false
	for _, entry := range entries {
		if entry.Name() == EpochConfigFileName {
			hasEpochConfig = true
		}
		if strings.HasPrefix(entry.Name(), checkpointFilePrefix) {
			checkpointFileCount++
		}
	}
	if !hasEpochConfig {
		t.Errorf("expected %q to remain in %q", EpochConfigFileName, epochDir0)
	}
	if checkpointFileCount != DefaultRetainedCheckpointGens {
		t.Errorf("job 0 epochDir checkpoint count = %d, want %d retained files", checkpointFileCount, DefaultRetainedCheckpointGens)
	}
	assertNoTempFiles(t, stateDir)
	assertNoTempFiles(t, epochDir0)

	roStore := openTestStore(t, stateDir, WithReadOnly(true))

	loaded0, found, err := roStore.LoadCDCCheckpoints(job0)
	if err != nil || !found || loaded0.Generation != sameJobWriters {
		t.Errorf("roStore.LoadCDCCheckpoints(%q) = (gen=%d, found=%v, err=%v), want (gen=%d, true, nil)", job0, loaded0.Generation, found, err, sameJobWriters)
	}
}
