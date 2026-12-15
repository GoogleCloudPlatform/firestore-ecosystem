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
	"encoding/json"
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

func TestFormattersAndStepState(t *testing.T) {
	epochCases := []struct {
		epoch int
		want  string
	}{
		{epoch: 1, want: "e0001"},
		{epoch: 42, want: "e0042"},
		{epoch: 9999, want: "e9999"},
		{epoch: 10000, want: "e10000"},
	}
	for _, tc := range epochCases {
		if got := FormatEpoch(tc.epoch); got != tc.want {
			t.Errorf("FormatEpoch(%d) = %q, want %q", tc.epoch, got, tc.want)
		}
	}

	genCases := []struct {
		gen  int
		want string
	}{
		{gen: 0, want: "g0000"},
		{gen: 1, want: "g0001"},
		{gen: 9999, want: "g9999"},
		{gen: 10000, want: "g10000"},
	}
	for _, tc := range genCases {
		if got := FormatGen(tc.gen); got != tc.want {
			t.Errorf("FormatGen(%d) = %q, want %q", tc.gen, got, tc.want)
		}
	}

	stateCases := []struct {
		state     StepState
		valid     bool
		completed bool
	}{
		{state: StepPending, valid: true, completed: false},
		{state: StepInProgress, valid: true, completed: false},
		{state: StepCompleted, valid: true, completed: true},
		{state: StepCompletedWithFailures, valid: true, completed: true},
		{state: StepSkipped, valid: true, completed: true},
		{state: StepState(""), valid: false, completed: false},
		{state: StepState("failed"), valid: false, completed: false},
	}
	for _, tc := range stateCases {
		if got := tc.state.IsValid(); got != tc.valid {
			t.Errorf("StepState(%q).IsValid() = %v, want %v", tc.state, got, tc.valid)
		}
		if got := tc.state.IsCompleted(); got != tc.completed {
			t.Errorf("StepState(%q).IsCompleted() = %v, want %v", tc.state, got, tc.completed)
		}
	}
}

func TestOpen_LazyAndReadOnly_CreatesNothingOnDisk(t *testing.T) {
	t.Run("read_only_nonexistent_dir", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "missing-state")
		store, err := Open(stateDir, nil, WithReadOnly(true))
		if err != nil {
			t.Fatalf("Open(%q, WithReadOnly(true)) error = %v, want nil", stateDir, err)
		}
		defer func() { _ = store.Close() }()

		if !store.IsReadOnly() {
			t.Errorf("IsReadOnly() = false, want true")
		}
		if store.StateDir() != stateDir {
			t.Errorf("StateDir() = %q, want %q", store.StateDir(), stateDir)
		}
		want := Manifest{
			SchemaVersion: ManifestSchemaVersion,
			Jobs:          map[string]JobManifest{},
		}
		if diff := cmp.Diff(want, store.Manifest()); diff != "" {
			t.Errorf("Manifest() mismatch (-want +got):\n%s", diff)
		}
		assertNotExist(t, stateDir)
	})

	t.Run("read_write_nonexistent_dir_is_lazy", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "lazy-state")
		store, err := Open(stateDir)
		if err != nil {
			t.Fatalf("Open(%q) error = %v, want nil", stateDir, err)
		}
		defer func() { _ = store.Close() }()

		if store.IsReadOnly() {
			t.Errorf("IsReadOnly() = true, want false")
		}
		assertNotExist(t, stateDir)
	})
}

func TestOpen_BlankStateDirDefaultsToDefaultStateDir(t *testing.T) {
	workDir := t.TempDir()
	t.Chdir(workDir)

	for _, rawDir := range []string{"", "   \t "} {
		store, err := Open(rawDir, WithReadOnly(true))
		if err != nil {
			t.Fatalf("Open(%q) error = %v, want nil", rawDir, err)
		}
		if got := store.StateDir(); got != DefaultStateDir {
			t.Errorf("Open(%q).StateDir() = %q, want %q", rawDir, got, DefaultStateDir)
		}
		_ = store.Close()
		assertNotExist(t, filepath.Join(workDir, DefaultStateDir))
	}

	rwStore, err := Open("")
	if err != nil {
		t.Fatalf("Open(\"\") error = %v, want nil", err)
	}
	defer func() { _ = rwStore.Close() }()

	mustEnsureJobEpoch(t, rwStore, 0)
	if _, err := os.Stat(filepath.Join(workDir, DefaultStateDir, ManifestFileName)); err != nil {
		t.Errorf("os.Stat default manifest.json error = %v, want nil", err)
	}
}

func TestOpen_InvalidPathsAndCorruptManifest_FailClosed(t *testing.T) {
	t.Run("state_dir_is_regular_file", func(t *testing.T) {
		filePath := filepath.Join(t.TempDir(), "state-file")
		mustWriteFile(t, filePath, []byte("not-a-dir"), FilePerm)
		for _, ro := range []bool{false, true} {
			if _, err := Open(filePath, WithReadOnly(ro)); err == nil {
				t.Errorf("Open(regularFile, readOnly=%v) error = nil, want error", ro)
			}
		}
	})

	t.Run("manifest_path_is_directory", func(t *testing.T) {
		stateDir := t.TempDir()
		manifestDir := filepath.Join(stateDir, ManifestFileName)
		mustMkdirAll(t, manifestDir, DirPerm)
		for _, ro := range []bool{false, true} {
			if _, err := Open(stateDir, WithReadOnly(ro)); err == nil {
				t.Errorf("Open(manifestIsDir, readOnly=%v) error = nil, want error", ro)
			}
		}
	})

	validUUID := testJobUUID(0)
	validUUID2 := testJobUUID(1)
	validHash, err := testJobScope().Hash()
	if err != nil {
		t.Fatalf("testJobScope().Hash() error = %v", err)
	}
	validIdentity := testJobIdentity(0)
	validIdentityJSON, err := json.Marshal(validIdentity)
	if err != nil {
		t.Fatalf("json.Marshal(testJobIdentity(0)) error = %v", err)
	}
	nonCanonicalIdentity := validIdentity
	nonCanonicalIdentity.SourceScheme = "MONGODB"
	nonCanonicalIdentity.SourceHosts = []string{strings.ToUpper(strings.TrimSuffix(validIdentity.SourceHosts[0], ":27017"))}
	nonCanonicalIdentityJSON, err := json.Marshal(nonCanonicalIdentity)
	if err != nil {
		t.Fatalf("json.Marshal(nonCanonicalIdentity) error = %v", err)
	}
	validJobFields := fmt.Sprintf(`"identity":%s,"scopeHash":%q`, validIdentityJSON, validHash)
	nonCanonicalJobFields := fmt.Sprintf(`"identity":%s,"scopeHash":%q`, nonCanonicalIdentityJSON, validHash)

	corruptCases := []struct {
		name    string
		content string
	}{
		{name: "empty_file", content: ""},
		{name: "malformed_json", content: "{bad-json"},
		{name: "null_json", content: "null"},
		{name: "schema_version_zero", content: `{"schemaVersion":0}`},
		{name: "schema_version_negative", content: `{"schemaVersion":-1}`},
		{name: "schema_version_future", content: `{"schemaVersion":2}`},
		{
			name:    "invalid_job_uuid_legacy_pair_key",
			content: fmt.Sprintf(`{"schemaVersion":1,"jobs":{"pair0":{%s,"activeEpoch":1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1}}}`, validJobFields),
		},
		{
			name:    "invalid_job_uuid_uppercase",
			content: fmt.Sprintf(`{"schemaVersion":1,"jobs":{"00000000-0000-4000-8000-00000000000A":{%s,"activeEpoch":1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1}}}`, validJobFields),
		},
		{
			name:    "invalid_job_uuid_nil",
			content: fmt.Sprintf(`{"schemaVersion":1,"jobs":{"00000000-0000-0000-0000-000000000000":{%s,"activeEpoch":1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1}}}`, validJobFields),
		},
		{
			name:    "invalid_job_uuid_path_traversal",
			content: fmt.Sprintf(`{"schemaVersion":1,"jobs":{"../escape":{%s,"activeEpoch":1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1}}}`, validJobFields),
		},
		{
			name:    "missing_identity",
			content: fmt.Sprintf(`{"schemaVersion":1,"jobs":{%q:{"scopeHash":%q,"activeEpoch":1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1}}}`, validUUID, validHash),
		},
		{
			name:    "invalid_scope_hash_empty",
			content: fmt.Sprintf(`{"schemaVersion":1,"jobs":{%q:{"identity":%s,"scopeHash":"","activeEpoch":1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1}}}`, validUUID, validIdentityJSON),
		},
		{
			name:    "invalid_scope_hash_uppercase",
			content: fmt.Sprintf(`{"schemaVersion":1,"jobs":{%q:{"identity":%s,"scopeHash":%q,"activeEpoch":1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1}}}`, validUUID, validIdentityJSON, "sha256:"+strings.ToUpper(strings.TrimPrefix(validHash, "sha256:"))),
		},
		{
			name: "duplicate_job_identity_across_distinct_uuids",
			content: fmt.Sprintf(
				`{"schemaVersion":1,"jobs":{%q:{%s,"activeEpoch":1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1},%q:{%s,"activeEpoch":1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1}}}`,
				validUUID, validJobFields, validUUID2, validJobFields,
			),
		},
		{
			name: "duplicate_job_identity_non_canonical_equivalent",
			content: fmt.Sprintf(
				`{"schemaVersion":1,"jobs":{%q:{%s,"activeEpoch":1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1},%q:{%s,"activeEpoch":1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1}}}`,
				validUUID, validJobFields, validUUID2, nonCanonicalJobFields,
			),
		},
		{
			name:    "active_epoch_zero",
			content: fmt.Sprintf(`{"schemaVersion":1,"jobs":{%q:{%s,"activeEpoch":0,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1}}}`, validUUID, validJobFields),
		},
		{
			name:    "negative_checkpoint_gen",
			content: fmt.Sprintf(`{"schemaVersion":1,"jobs":{%q:{%s,"activeEpoch":1,"activeCheckpointGen":-1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1}}}`, validUUID, validJobFields),
		},
		{
			name:    "negative_plan_gen",
			content: fmt.Sprintf(`{"schemaVersion":1,"jobs":{%q:{%s,"activeEpoch":1,"activeBackfillPlanGen":-1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1}}}`, validUUID, validJobFields),
		},
		{
			name:    "zero_backfill_progress_gen",
			content: fmt.Sprintf(`{"schemaVersion":1,"jobs":{%q:{%s,"activeEpoch":1,"activeBackfillProgressGen":0,"activeBackfillDLQGen":1,"activeCDCDLQGen":1}}}`, validUUID, validJobFields),
		},
		{
			name:    "zero_backfill_dlq_gen",
			content: fmt.Sprintf(`{"schemaVersion":1,"jobs":{%q:{%s,"activeEpoch":1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":0,"activeCDCDLQGen":1}}}`, validUUID, validJobFields),
		},
		{
			name:    "zero_cdc_dlq_gen",
			content: fmt.Sprintf(`{"schemaVersion":1,"jobs":{%q:{%s,"activeEpoch":1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":0}}}`, validUUID, validJobFields),
		},
		{
			name:    "negative_epoch_reset_count",
			content: fmt.Sprintf(`{"schemaVersion":1,"jobs":{%q:{%s,"activeEpoch":1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1,"epochResetCount":-1}}}`, validUUID, validJobFields),
		},
		{
			name:    "blank_step_name",
			content: fmt.Sprintf(`{"schemaVersion":1,"jobs":{%q:{%s,"activeEpoch":1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1,"steps":{"  ":{"state":"pending"}}}}}`, validUUID, validJobFields),
		},
		{
			name:    "invalid_step_state",
			content: fmt.Sprintf(`{"schemaVersion":1,"jobs":{%q:{%s,"activeEpoch":1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1,"steps":{"backfill":{"state":"bogus"}}}}}`, validUUID, validJobFields),
		},
		{
			name:    "negative_step_failed_count",
			content: fmt.Sprintf(`{"schemaVersion":1,"jobs":{%q:{%s,"activeEpoch":1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1,"steps":{"backfill":{"state":"completed_with_failures","failedCount":-1}}}}}`, validUUID, validJobFields),
		},
	}

	for _, tc := range corruptCases {
		t.Run(tc.name, func(t *testing.T) {
			stateDir := t.TempDir()
			manifestPath := filepath.Join(stateDir, ManifestFileName)
			mustWriteFile(t, manifestPath, []byte(tc.content), FilePerm)
			if _, err := Open(stateDir); err == nil {
				t.Errorf("Open(%q) error = nil, want error for %s", stateDir, tc.name)
			}
			assertNoTempFiles(t, stateDir)
		})
	}
}

func TestEnsureJobEpoch_InitializesRoundTripBucket3IgnoreAndIdempotency(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	store := openTestStore(t, stateDir)

	id, err := BuildJobIdentity(
		"mongodb://secretuser:s3cr3tPass@host-b.example.com,HOST-A.example.com:27017/admin?authSource=admin&tlsCertificateKeyFilePassword=keypass",
		"srcdb",
		"",
		"mongodb://dstuser:dstpass@dst.example.com:27017/admin?retryWrites=true",
		"dstdb",
	)
	if err != nil {
		t.Fatalf("BuildJobIdentity error = %v", err)
	}
	scope := testJobScope()
	tuning1 := testJobTuning()
	tuning1.InitialMigrationWorkers = 8

	jobID, job, err := store.EnsureJobEpoch(id, scope, tuning1)
	if err != nil {
		t.Fatalf("EnsureJobEpoch error = %v", err)
	}
	if err := ValidateUUID(jobID); err != nil {
		t.Fatalf("returned jobID %q is not a valid UUID: %v", jobID, err)
	}
	if job.ActiveEpoch != 1 {
		t.Errorf("ActiveEpoch = %d, want 1", job.ActiveEpoch)
	}
	if job.ActiveCheckpointGen != 0 || job.ActiveBackfillPlanGen != 0 {
		t.Errorf("checkpoint/plan gens = (%d, %d), want (0, 0)", job.ActiveCheckpointGen, job.ActiveBackfillPlanGen)
	}
	if job.ActiveBackfillProgressGen != 1 || job.ActiveBackfillDLQGen != 1 || job.ActiveCDCDLQGen != 1 {
		t.Errorf("progress/backfillDLQ/cdcDLQ gens = (%d, %d, %d), want (1, 1, 1)",
			job.ActiveBackfillProgressGen, job.ActiveBackfillDLQGen, job.ActiveCDCDLQGen)
	}
	if job.EpochResetCount != 0 {
		t.Errorf("EpochResetCount = %d, want 0", job.EpochResetCount)
	}
	if job.Steps == nil || len(job.Steps) != 0 {
		t.Errorf("Steps = %#v, want empty non-nil map", job.Steps)
	}
	if job.UpdatedAt.IsZero() || job.UpdatedAt.Location() != time.UTC {
		t.Errorf("JobManifest.UpdatedAt = %v, want non-zero UTC", job.UpdatedAt)
	}

	firstManifest := store.Manifest()
	if firstManifest.CreatedAt.IsZero() || firstManifest.UpdatedAt.IsZero() {
		t.Errorf("Manifest timestamps = (%v, %v), want non-zero", firstManifest.CreatedAt, firstManifest.UpdatedAt)
	}

	epochDir := filepath.Join(stateDir, "jobs", jobID, "epochs", "e0001")
	if info, err := os.Stat(epochDir); err != nil || !info.IsDir() {
		t.Fatalf("expected epoch dir %q to exist: err=%v", epochDir, err)
	}

	configPath, err := store.EpochConfigPath(jobID, 1)
	if err != nil {
		t.Fatalf("EpochConfigPath error = %v", err)
	}
	configBytesBefore := mustReadFile(t, configPath)
	manifestBytesBefore := mustReadFile(t, filepath.Join(stateDir, ManifestFileName))

	// Zero credentials in persisted manifest.json or e0001/config-snapshot.json.
	for _, sentinel := range []string{"secretuser", "s3cr3tPass", "keypass", "dstuser", "dstpass", "authSource", "retryWrites"} {
		if strings.Contains(string(configBytesBefore), sentinel) {
			t.Errorf("e0001/config-snapshot.json leaked forbidden sentinel %q", sentinel)
		}
		if strings.Contains(string(manifestBytesBefore), sentinel) {
			t.Errorf("manifest.json leaked forbidden sentinel %q", sentinel)
		}
	}

	loadedCfg, ok, err := store.LoadEpochConfig(jobID, 1)
	if err != nil || !ok {
		t.Fatalf("LoadEpochConfig(%q, 1) = (%+v, %v, %v), want ok=true, err=nil", jobID, loadedCfg, ok, err)
	}
	if loadedCfg.ScopeHash != job.ScopeHash {
		t.Errorf("loadedCfg.ScopeHash = %q, want %q", loadedCfg.ScopeHash, job.ScopeHash)
	}
	if loadedCfg.InitialTuning.InitialMigrationWorkers != 8 {
		t.Errorf("loadedCfg.InitialTuning.InitialMigrationWorkers = %d, want 8", loadedCfg.InitialTuning.InitialMigrationWorkers)
	}

	// Second call with changed Bucket 3 tuning (and non-canonical host order/casing) must return the
	// same UUID without rewriting e0001/config-snapshot.json or manifest.json.
	tuning2 := testJobTuning()
	tuning2.InitialMigrationWorkers = 32
	tuning2.SaveThreshold = 9999

	reorderedID := JobIdentity{
		SourceScheme:   "MONGODB",
		SourceHosts:    []string{"HOST-B.example.com", "host-a.example.com:27017"},
		SourceDatabase: "srcdb",
		TargetScheme:   "mongodb",
		TargetHosts:    []string{"DST.example.com"},
		TargetDatabase: "dstdb",
	}
	jobIDAgain, jobAgain, err := store.EnsureJobEpoch(reorderedID, scope, tuning2)
	if err != nil {
		t.Fatalf("second EnsureJobEpoch error = %v", err)
	}
	if jobIDAgain != jobID {
		t.Errorf("second EnsureJobEpoch jobID = %q, want %q", jobIDAgain, jobID)
	}
	if diff := cmp.Diff(firstManifest, store.Manifest()); diff != "" {
		t.Errorf("idempotent EnsureJobEpoch modified manifest (-before +after):\n%s", diff)
	}
	if diff := cmp.Diff(job, jobAgain); diff != "" {
		t.Errorf("second EnsureJobEpoch job mismatch (-first +second):\n%s", diff)
	}
	if got := mustReadFile(t, configPath); string(got) != string(configBytesBefore) {
		t.Errorf("e0001/config-snapshot.json bytes changed after Bucket 3 tuning change on second EnsureJobEpoch")
	}

	// Mutating returned Identity.SourceHosts must not mutate store state.
	jobAgain.Identity.SourceHosts[0] = "mutated.example.com:27017"
	storedJob, ok := store.JobManifest(jobID)
	if !ok {
		t.Fatalf("JobManifest(%q) ok = false, want true", jobID)
	}
	if storedJob.Identity.SourceHosts[0] == "mutated.example.com:27017" {
		t.Errorf("mutating returned Identity.SourceHosts leaked into StateStore")
	}

	assertNoTempFiles(t, stateDir)
	assertNoTempFiles(t, epochDir)
	if err := store.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	// Reopen read-only and verify exact persisted round-trip.
	reopened := openTestStore(t, stateDir, WithReadOnly(true))
	if diff := cmp.Diff(firstManifest, reopened.Manifest()); diff != "" {
		t.Errorf("reopened Manifest() mismatch (-want +got):\n%s", diff)
	}

	t.Run("posix_permissions", func(t *testing.T) {
		requirePOSIXPerms(t)
		for _, dir := range epochHierarchyDirs(stateDir, jobID, 1) {
			assertPOSIXPerm(t, dir, DirPerm)
		}
		assertPOSIXPerm(t, filepath.Join(stateDir, ManifestFileName), FilePerm)
		assertPOSIXPerm(t, configPath, FilePerm)
	})
}

func TestEnsureJobEpoch_ConcurrentIdenticalAndDistinctIdentities(t *testing.T) {
	t.Run("identical_identities_return_same_uuid", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "concurrent-same")
		store := openTestStore(t, stateDir)

		const workers = 8
		start := make(chan struct{})
		ids := make([]string, workers)
		errs := make([]error, workers)
		var wg sync.WaitGroup

		for i := range workers {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				tuning := testJobTuning()
				tuning.InitialMigrationWorkers = idx + 1
				id, _, err := store.EnsureJobEpoch(testJobIdentity(0), testJobScope(), tuning)
				ids[idx] = id
				errs[idx] = err
			}(i)
		}
		close(start)
		wg.Wait()

		var wantID string
		for i := range workers {
			if errs[i] != nil {
				t.Fatalf("worker %d EnsureJobEpoch error = %v", i, errs[i])
			}
			if wantID == "" {
				wantID = ids[i]
			} else if ids[i] != wantID {
				t.Errorf("worker %d jobID = %q, want %q", i, ids[i], wantID)
			}
		}
		if got := len(store.Manifest().Jobs); got != 1 {
			t.Errorf("len(Manifest().Jobs) = %d, want 1", got)
		}
		assertNoTempFiles(t, stateDir)
	})

	t.Run("distinct_identities_receive_unique_uuids", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "concurrent-distinct")
		store := openTestStore(t, stateDir)

		const workers = 8
		start := make(chan struct{})
		ids := make([]string, workers)
		errs := make([]error, workers)
		var wg sync.WaitGroup

		for i := range workers {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				id, _, err := store.EnsureJobEpoch(testJobIdentity(idx), testJobScope(), testJobTuning())
				ids[idx] = id
				errs[idx] = err
			}(i)
		}
		close(start)
		wg.Wait()

		seen := make(map[string]struct{}, workers)
		for i := range workers {
			if errs[i] != nil {
				t.Fatalf("worker %d EnsureJobEpoch error = %v", i, errs[i])
			}
			if err := ValidateUUID(ids[i]); err != nil {
				t.Errorf("worker %d invalid UUID %q: %v", i, ids[i], err)
			}
			if _, dup := seen[ids[i]]; dup {
				t.Errorf("duplicate UUID %q assigned to distinct identity %d", ids[i], i)
			}
			seen[ids[i]] = struct{}{}
		}
		if got := len(store.Manifest().Jobs); got != workers {
			t.Errorf("len(Manifest().Jobs) = %d, want %d", got, workers)
		}

		reopened := openTestStore(t, stateDir, WithReadOnly(true))
		if diff := cmp.Diff(store.Manifest(), reopened.Manifest()); diff != "" {
			t.Errorf("reopened manifest mismatch (-memory +disk):\n%s", diff)
		}
		assertNoTempFiles(t, stateDir)
	})
}

func TestScopeDrift_EnsureJobEpochAndVerifyJobScope(t *testing.T) {
	t.Run("bucket2_drift_returns_field_diffs_without_mutating_disk", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "drift-state")
		store := openTestStore(t, stateDir)

		id := testJobIdentity(0)
		scope1 := testJobScope()
		scope1.UpsertMode = false
		scope1.IncrementalStreamPartitions = 1

		jobID, job, err := store.EnsureJobEpoch(id, scope1, testJobTuning())
		if err != nil {
			t.Fatalf("EnsureJobEpoch error = %v", err)
		}
		manifestBefore := mustReadFile(t, filepath.Join(stateDir, ManifestFileName))
		configPath, err := store.EpochConfigPath(jobID, 1)
		if err != nil {
			t.Fatalf("EpochConfigPath error = %v", err)
		}
		configBefore := mustReadFile(t, configPath)

		scope2 := scope1
		scope2.UpsertMode = true
		scope2.IncrementalStreamPartitions = 4
		wantNewHash, err := scope2.Hash()
		if err != nil {
			t.Fatalf("scope2.Hash() error = %v", err)
		}

		// EnsureJobEpoch fails closed with *ScopeDriftError.
		_, _, err = store.EnsureJobEpoch(id, scope2, testJobTuning())
		if !errors.Is(err, ErrScopeDrift) {
			t.Fatalf("EnsureJobEpoch drift error = %v, want ErrScopeDrift", err)
		}
		var driftErr *ScopeDriftError
		if !errors.As(err, &driftErr) {
			t.Fatalf("EnsureJobEpoch drift error = %T, want *ScopeDriftError", err)
		}
		if driftErr.JobID != jobID || driftErr.Epoch != 1 || driftErr.OldHash != job.ScopeHash || driftErr.NewHash != wantNewHash {
			t.Errorf("ScopeDriftError metadata = %+v, want jobID=%q epoch=1 old=%q new=%q",
				driftErr, jobID, job.ScopeHash, wantNewHash)
		}
		if driftErr.ConfigErr != nil {
			t.Errorf("ScopeDriftError.ConfigErr = %v, want nil", driftErr.ConfigErr)
		}
		wantDiffs := []ScopeFieldDiff{
			{Field: "upsertMode", Old: "false", New: "true"},
			{Field: "incrementalStreamPartitions", Old: "1", New: "4"},
		}
		if diff := cmp.Diff(wantDiffs, driftErr.Diffs); diff != "" {
			t.Errorf("ScopeDriftError.Diffs mismatch (-want +got):\n%s", diff)
		}
		msg := driftErr.Error()
		for _, wantSubstr := range []string{
			"upsertMode: false -> true",
			"incrementalStreamPartitions: 1 -> 4",
			"'firesync reset'",
			"Mutable runtime tuning",
		} {
			if !strings.Contains(msg, wantSubstr) {
				t.Errorf("ScopeDriftError.Error() = %q, want substring %q", msg, wantSubstr)
			}
		}

		// VerifyJobScope returns matching *ScopeDriftError and succeeds on original scope.
		if err := store.VerifyJobScope(jobID, scope1); err != nil {
			t.Errorf("VerifyJobScope(matching scope) error = %v, want nil", err)
		}
		err = store.VerifyJobScope(jobID, scope2)
		if !errors.Is(err, ErrScopeDrift) {
			t.Fatalf("VerifyJobScope(drifted scope) error = %v, want ErrScopeDrift", err)
		}
		var verifyDrift *ScopeDriftError
		if !errors.As(err, &verifyDrift) {
			t.Fatalf("VerifyJobScope error = %T, want *ScopeDriftError", err)
		}
		if diff := cmp.Diff(wantDiffs, verifyDrift.Diffs); diff != "" {
			t.Errorf("VerifyJobScope.Diffs mismatch (-want +got):\n%s", diff)
		}
		verifyMsg := verifyDrift.Error()
		for _, wantSubstr := range []string{"'firesync reset'", "Mutable runtime tuning"} {
			if !strings.Contains(verifyMsg, wantSubstr) {
				t.Errorf("VerifyJobScope error = %q, want substring %q", verifyMsg, wantSubstr)
			}
		}

		// Neither manifest.json nor e0001/config-snapshot.json was modified.
		if got := mustReadFile(t, filepath.Join(stateDir, ManifestFileName)); string(got) != string(manifestBefore) {
			t.Errorf("manifest.json was modified during scope drift failure")
		}
		if got := mustReadFile(t, configPath); string(got) != string(configBefore) {
			t.Errorf("e0001/config-snapshot.json was modified during scope drift failure")
		}
	})

	t.Run("missing_corrupt_symlinked_or_tampered_config_still_fails_closed", func(t *testing.T) {
		secretSentinel := "top-secret-raw-config-payload"
		cases := []struct {
			name   string
			tamper func(t *testing.T, configPath string)
		}{
			{
				name: "missing_config_file",
				tamper: func(t *testing.T, configPath string) {
					if err := os.Remove(configPath); err != nil {
						t.Fatalf("os.Remove(%q) error = %v", configPath, err)
					}
				},
			},
			{
				name: "corrupt_json_never_echoes_raw_contents",
				tamper: func(t *testing.T, configPath string) {
					mustWriteFile(t, configPath, []byte("{corrupt-"+secretSentinel), FilePerm)
				},
			},
			{
				name: "symlinked_config_file",
				tamper: func(t *testing.T, configPath string) {
					outside := filepath.Join(t.TempDir(), "outside-config.json")
					mustWriteFile(t, outside, mustReadFile(t, configPath), FilePerm)
					if err := os.Remove(configPath); err != nil {
						t.Fatalf("os.Remove(%q) error = %v", configPath, err)
					}
					createTestSymlink(t, outside, configPath)
				},
			},
			{
				name: "tampered_scope_with_original_scope_hash",
				tamper: func(t *testing.T, configPath string) {
					var snap EpochConfigSnapshot
					if err := json.Unmarshal(mustReadFile(t, configPath), &snap); err != nil {
						t.Fatalf("json.Unmarshal error = %v", err)
					}
					// Modify Scope while leaving ScopeHash unchanged.
					snap.Scope.IndexOnly = true
					encoded, err := json.MarshalIndent(snap, "", "  ")
					if err != nil {
						t.Fatalf("json.MarshalIndent error = %v", err)
					}
					mustWriteFile(t, configPath, encoded, FilePerm)
				},
			},
			{
				name: "tampered_scope_and_rehashed_mismatching_manifest",
				tamper: func(t *testing.T, configPath string) {
					var snap EpochConfigSnapshot
					if err := json.Unmarshal(mustReadFile(t, configPath), &snap); err != nil {
						t.Fatalf("json.Unmarshal error = %v", err)
					}
					snap.Scope.SyncAllIndexes = true
					rehashed, err := snap.Scope.Hash()
					if err != nil {
						t.Fatalf("snap.Scope.Hash() error = %v", err)
					}
					snap.ScopeHash = rehashed
					encoded, err := json.MarshalIndent(snap, "", "  ")
					if err != nil {
						t.Fatalf("json.MarshalIndent error = %v", err)
					}
					mustWriteFile(t, configPath, encoded, FilePerm)
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				stateDir := filepath.Join(t.TempDir(), "state")
				store := openTestStore(t, stateDir)

				id := testJobIdentity(0)
				scope1 := testJobScope()
				jobID, _, err := store.EnsureJobEpoch(id, scope1, testJobTuning())
				if err != nil {
					t.Fatalf("EnsureJobEpoch error = %v", err)
				}
				configPath, err := store.EpochConfigPath(jobID, 1)
				if err != nil {
					t.Fatalf("EpochConfigPath error = %v", err)
				}
				tc.tamper(t, configPath)

				scope2 := scope1
				scope2.DropEmptyFieldNames = true

				for _, check := range []struct {
					label string
					fn    func() error
				}{
					{
						label: "EnsureJobEpoch",
						fn: func() error {
							_, _, err := store.EnsureJobEpoch(id, scope2, testJobTuning())
							return err
						},
					},
					{
						label: "VerifyJobScope",
						fn: func() error {
							return store.VerifyJobScope(jobID, scope2)
						},
					},
				} {
					err := check.fn()
					if !errors.Is(err, ErrScopeDrift) {
						t.Fatalf("%s error = %v, want ErrScopeDrift", check.label, err)
					}
					var driftErr *ScopeDriftError
					if !errors.As(err, &driftErr) {
						t.Fatalf("%s error = %T, want *ScopeDriftError", check.label, err)
					}
					if driftErr.ConfigErr == nil {
						t.Errorf("%s ConfigErr = nil, want sanitized config error", check.label)
					}
					if len(driftErr.Diffs) != 0 {
						t.Errorf("%s Diffs = %+v, want empty when config is untrusted/unreadable", check.label, driftErr.Diffs)
					}
					msg := driftErr.Error()
					for _, wantSubstr := range []string{"'firesync reset'", "Mutable runtime tuning"} {
						if !strings.Contains(msg, wantSubstr) {
							t.Errorf("%s error = %q, want substring %q", check.label, msg, wantSubstr)
						}
					}
					assertNoSentinels(t, err, secretSentinel)
				}
			})
		}
	})
}

func TestUnregisteredAndInvalidUUID_FailClosed(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	store := openTestStore(t, stateDir)
	unregisteredID := testJobUUID(42)

	if err := store.VerifyJobScope(unregisteredID, testJobScope()); !errors.Is(err, ErrJobNotFound) {
		t.Errorf("VerifyJobScope(unregistered) error = %v, want ErrJobNotFound", err)
	}
	if err := store.RecordStep(unregisteredID, "backfill", StepRecord{State: StepPending}); !errors.Is(err, ErrJobNotFound) {
		t.Errorf("RecordStep(unregistered) error = %v, want ErrJobNotFound", err)
	}
	if _, err := store.AdvanceEpoch(unregisteredID, testJobScope(), testJobTuning()); !errors.Is(err, ErrJobNotFound) {
		t.Errorf("AdvanceEpoch(unregistered) error = %v, want ErrJobNotFound", err)
	}
	assertNotExist(t, stateDir)

	invalidIDs := []struct {
		name string
		id   string
	}{
		{name: "empty", id: ""},
		{name: "legacy_pair_key", id: "pair0"},
		{name: "nil_uuid", id: "00000000-0000-0000-0000-000000000000"},
		{name: "uppercase_hex", id: "00000000-0000-4000-8000-00000000000A"},
		{name: "path_traversal", id: "../pair0"},
	}
	for _, tc := range invalidIDs {
		t.Run("invalid_uuid_"+tc.name, func(t *testing.T) {
			badID := tc.id
			if err := store.VerifyJobScope(badID, testJobScope()); err == nil || errors.Is(err, ErrJobNotFound) {
				t.Errorf("VerifyJobScope(%q) error = %v, want UUID validation error", badID, err)
			}
			if err := store.RecordStep(badID, "backfill", StepRecord{State: StepPending}); err == nil || errors.Is(err, ErrJobNotFound) {
				t.Errorf("RecordStep(%q) error = %v, want UUID validation error", badID, err)
			}
			if _, err := store.AdvanceEpoch(badID, testJobScope(), testJobTuning()); err == nil || errors.Is(err, ErrJobNotFound) {
				t.Errorf("AdvanceEpoch(%q) error = %v, want UUID validation error", badID, err)
			}
			if _, err := store.EpochDir(badID, 1); err == nil {
				t.Errorf("EpochDir(%q, 1) error = nil, want error", badID)
			}
			if _, err := store.EpochConfigPath(badID, 1); err == nil {
				t.Errorf("EpochConfigPath(%q, 1) error = nil, want error", badID)
			}
			if _, _, err := store.LoadEpochConfig(badID, 1); err == nil {
				t.Errorf("LoadEpochConfig(%q, 1) error = nil, want error", badID)
			}
			if _, err := store.DLQPath(badID, DLQPhaseBackfill); err == nil {
				t.Errorf("DLQPath(%q, backfill) error = nil, want error", badID)
			}
		})
	}
}

func TestResolveJob_ZeroDiskIOAndValidation(t *testing.T) {
	t.Run("zero_disk_io_on_writable_and_read_only_stores", func(t *testing.T) {
		for _, ro := range []bool{false, true} {
			stateDir := filepath.Join(t.TempDir(), fmt.Sprintf("ro-%v", ro))
			store := openTestStore(t, stateDir, WithReadOnly(ro))

			id, jm, found, err := store.ResolveJob(testJobIdentity(0))
			if err != nil || found || id != "" || jm.ActiveEpoch != 0 {
				t.Errorf("ResolveJob(readOnly=%v) = (%q, %+v, %v, %v), want empty not-found", ro, id, jm, found, err)
			}
			assertNotExist(t, stateDir)
		}
	})

	t.Run("matches_normalized_identity_and_isolates_slices", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "state")
		store := openTestStore(t, stateDir)

		wantID, wantJob := mustEnsureJobEpoch(t, store, 0)

		// Lookup with uppercase scheme and omitted default port still matches.
		lookupID := JobIdentity{
			SourceScheme:   "MONGODB",
			SourceHosts:    []string{"SRC-0.EXAMPLE.COM"},
			SourceDatabase: "srcdb_0",
			TargetScheme:   "MONGODB",
			TargetHosts:    []string{"DST-0.EXAMPLE.COM"},
			TargetDatabase: "dstdb_0",
		}
		gotID, gotJob, found, err := store.ResolveJob(lookupID)
		if err != nil || !found {
			t.Fatalf("ResolveJob error = %v, found = %v, want found=true, err=nil", err, found)
		}
		if gotID != wantID {
			t.Errorf("ResolveJob id = %q, want %q", gotID, wantID)
		}
		if diff := cmp.Diff(wantJob, gotJob); diff != "" {
			t.Errorf("ResolveJob manifest mismatch (-want +got):\n%s", diff)
		}

		// Mutating returned slices does not affect store.
		gotJob.Identity.SourceHosts[0] = "tampered.example.com:27017"
		gotJob.Identity.TargetHosts[0] = "tampered-dst.example.com:27017"
		after, _ := store.JobManifest(wantID)
		if diff := cmp.Diff(wantJob.Identity, after.Identity); diff != "" {
			t.Errorf("ResolveJob slice mutation leaked into store (-want +got):\n%s", diff)
		}
	})

	t.Run("invalid_identity_fails_closed", func(t *testing.T) {
		store := openTestStore(t, filepath.Join(t.TempDir(), "state"))
		if _, _, _, err := store.ResolveJob(JobIdentity{}); err == nil {
			t.Errorf("ResolveJob(empty identity) error = nil, want error")
		}
	})
}

func TestRecordStep_TimestampsAndValidation(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	store := openTestStore(t, stateDir)
	jobID, _ := mustEnsureJobEpoch(t, store, 1)

	if err := store.RecordStep(jobID, "backfill", StepRecord{State: StepInProgress}); err != nil {
		t.Fatalf("RecordStep(in_progress) error = %v", err)
	}
	jm, ok := store.JobManifest(jobID)
	if !ok {
		t.Fatalf("JobManifest(%q) ok = false, want true", jobID)
	}
	if !jm.Steps["backfill"].CompletedAt.IsZero() {
		t.Errorf("in_progress step CompletedAt = %v, want zero", jm.Steps["backfill"].CompletedAt)
	}

	// Non-UTC timestamp is normalized to UTC, and CompletedAt defaults to UpdatedAt on terminal states.
	est := time.FixedZone("EST", -5*3600)
	customTime := time.Date(2026, 6, 15, 10, 30, 0, 0, est)
	err := store.RecordStep(jobID, "backfill", StepRecord{
		State:       StepCompletedWithFailures,
		UpdatedAt:   customTime,
		FailedCount: 3,
		Reason:      "3 documents failed validation",
	})
	if err != nil {
		t.Fatalf("RecordStep(completed_with_failures) error = %v", err)
	}

	jm, _ = store.JobManifest(jobID)
	gotStep := jm.Steps["backfill"]
	wantTime := customTime.UTC().Round(0)
	if !gotStep.UpdatedAt.Equal(wantTime) || gotStep.UpdatedAt.Location() != time.UTC {
		t.Errorf("UpdatedAt = %v, want %v UTC", gotStep.UpdatedAt, wantTime)
	}
	if !gotStep.CompletedAt.Equal(wantTime) || gotStep.CompletedAt.Location() != time.UTC {
		t.Errorf("CompletedAt = %v, want %v UTC", gotStep.CompletedAt, wantTime)
	}
	if gotStep.FailedCount != 3 || gotStep.Reason != "3 documents failed validation" {
		t.Errorf("step metadata = (%d, %q), want (3, %q)", gotStep.FailedCount, gotStep.Reason, "3 documents failed validation")
	}

	// Invalid arguments fail closed without mutating manifest.
	beforeInvalid := store.Manifest()
	invalidCalls := []struct {
		name     string
		jobID    string
		stepName string
		rec      StepRecord
	}{
		{name: "invalid_uuid", jobID: "pair1", stepName: "backfill", rec: StepRecord{State: StepPending}},
		{name: "unregistered_uuid", jobID: testJobUUID(99), stepName: "backfill", rec: StepRecord{State: StepPending}},
		{name: "blank_step", jobID: jobID, stepName: "  \t ", rec: StepRecord{State: StepPending}},
		{name: "invalid_state", jobID: jobID, stepName: "cdc", rec: StepRecord{State: StepState("bogus")}},
		{name: "negative_failed_count", jobID: jobID, stepName: "cdc", rec: StepRecord{State: StepCompletedWithFailures, FailedCount: -2}},
	}
	for _, tc := range invalidCalls {
		t.Run(tc.name, func(t *testing.T) {
			if err := store.RecordStep(tc.jobID, tc.stepName, tc.rec); err == nil {
				t.Errorf("RecordStep(%q, %q, %+v) error = nil, want error", tc.jobID, tc.stepName, tc.rec)
			}
		})
	}
	if diff := cmp.Diff(beforeInvalid, store.Manifest()); diff != "" {
		t.Errorf("invalid RecordStep calls mutated manifest (-want +got):\n%s", diff)
	}
}

func TestAdvanceEpoch_ArchivesConfigPreservesHistoryAndSkipsCrashOrphans(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	store := openTestStore(t, stateDir)

	jobID, initial := mustEnsureJobEpoch(t, store, 0)
	if err := store.RecordStep(jobID, "backfill", StepRecord{State: StepCompleted}); err != nil {
		t.Fatalf("RecordStep error = %v", err)
	}

	e1ConfigPath, err := store.EpochConfigPath(jobID, 1)
	if err != nil {
		t.Fatalf("EpochConfigPath(1) error = %v", err)
	}
	e1ConfigBefore := mustReadFile(t, e1ConfigPath)

	e1Sentinel := filepath.Join(stateDir, "jobs", jobID, "epochs", "e0001", "dlq-backfill-g0001.jsonl")
	sentinelPayload := []byte(`{"id":"doc1"}` + "\n")
	mustWriteFile(t, e1Sentinel, sentinelPayload, FilePerm)

	// Simulate crash-orphan epoch dirs and ignored non-epoch entries in epochs/.
	epochsRoot := filepath.Join(stateDir, "jobs", jobID, "epochs")
	for _, orphanDir := range []string{"e0002", "e0004", "tmp", "e0000", "e2", "e0003.bak"} {
		mustMkdirAll(t, filepath.Join(epochsRoot, orphanDir), DirPerm)
	}
	// Regular file named e0009 must be ignored when computing maxOnDiskEpochDir.
	mustWriteFile(t, filepath.Join(epochsRoot, "e0009"), []byte("not-a-dir"), FilePerm)

	newScope := testJobScope()
	newScope.UpsertMode = true
	wantNewHash, err := newScope.Hash()
	if err != nil {
		t.Fatalf("newScope.Hash() error = %v", err)
	}
	newTuning := testJobTuning()
	newTuning.InitialMigrationWorkers = 16

	advanced, err := store.AdvanceEpoch(jobID, newScope, newTuning)
	if err != nil {
		t.Fatalf("AdvanceEpoch error = %v", err)
	}
	if advanced.ActiveEpoch != 5 {
		t.Errorf("ActiveEpoch = %d, want 5 (max(1, 4) + 1)", advanced.ActiveEpoch)
	}
	if advanced.EpochResetCount != 1 {
		t.Errorf("EpochResetCount = %d, want 1", advanced.EpochResetCount)
	}
	if advanced.ScopeHash != wantNewHash {
		t.Errorf("ScopeHash = %q, want %q", advanced.ScopeHash, wantNewHash)
	}
	if diff := cmp.Diff(initial.Identity, advanced.Identity); diff != "" {
		t.Errorf("Identity changed across AdvanceEpoch (-want +got):\n%s", diff)
	}
	if len(advanced.Steps) != 0 {
		t.Errorf("Steps after AdvanceEpoch = %#v, want empty", advanced.Steps)
	}
	if advanced.ActiveCheckpointGen != 0 || advanced.ActiveBackfillPlanGen != 0 ||
		advanced.ActiveBackfillProgressGen != 1 || advanced.ActiveBackfillDLQGen != 1 || advanced.ActiveCDCDLQGen != 1 {
		t.Errorf("unexpected generation counters after AdvanceEpoch: %+v", advanced)
	}

	e5Dir := filepath.Join(epochsRoot, "e0005")
	if info, err := os.Stat(e5Dir); err != nil || !info.IsDir() {
		t.Fatalf("expected epoch dir %q to exist: err=%v", e5Dir, err)
	}

	// Prior e0001/config-snapshot.json and sentinel are untouched.
	if got := mustReadFile(t, e1ConfigPath); string(got) != string(e1ConfigBefore) {
		t.Errorf("e0001/config-snapshot.json altered by AdvanceEpoch")
	}
	if got := mustReadFile(t, e1Sentinel); string(got) != string(sentinelPayload) {
		t.Errorf("prior epoch artifact altered: content=%q, want %q", got, sentinelPayload)
	}

	// New e0005/config-snapshot.json records preserved Identity, updated Scope/ScopeHash, and new InitialTuning.
	e5Cfg, ok, err := store.LoadEpochConfig(jobID, 5)
	if err != nil || !ok {
		t.Fatalf("LoadEpochConfig(%q, 5) = (%+v, %v, %v), want ok=true, err=nil", jobID, e5Cfg, ok, err)
	}
	if diff := cmp.Diff(initial.Identity, e5Cfg.Identity); diff != "" {
		t.Errorf("e0005/config-snapshot.json Identity mismatch (-want +got):\n%s", diff)
	}
	if e5Cfg.ScopeHash != wantNewHash || !e5Cfg.Scope.UpsertMode || e5Cfg.InitialTuning.InitialMigrationWorkers != 16 {
		t.Errorf("e0005/config-snapshot.json unexpected contents: %+v", e5Cfg)
	}
	assertPOSIXPerm(t, filepath.Join(e5Dir, EpochConfigFileName), FilePerm)

	for _, preserved := range []string{"e0002", "e0004", "e0009"} {
		if _, err := os.Stat(filepath.Join(epochsRoot, preserved)); err != nil {
			t.Errorf("expected %q to remain untouched: err=%v", preserved, err)
		}
	}
}

func TestEpochDirConfigPathAndDLQPath_ValidAndInvalidCases(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	store := openTestStore(t, stateDir)
	unregisteredID := testJobUUID(0)

	gotEpochDir, err := store.EpochDir(unregisteredID, 1)
	if err != nil {
		t.Fatalf("EpochDir error = %v", err)
	}
	wantEpochDir := filepath.Join(stateDir, "jobs", unregisteredID, "epochs", "e0001")
	if gotEpochDir != wantEpochDir {
		t.Errorf("EpochDir = %q, want %q", gotEpochDir, wantEpochDir)
	}

	gotCfgPath, err := store.EpochConfigPath(unregisteredID, 1)
	if err != nil {
		t.Fatalf("EpochConfigPath error = %v", err)
	}
	if wantCfgPath := filepath.Join(wantEpochDir, EpochConfigFileName); gotCfgPath != wantCfgPath {
		t.Errorf("EpochConfigPath = %q, want %q", gotCfgPath, wantCfgPath)
	}

	if _, ok, err := store.LoadEpochConfig(unregisteredID, 1); err != nil || ok {
		t.Errorf("LoadEpochConfig(missing) = (ok=%v, err=%v), want (false, nil)", ok, err)
	}

	// Uninitialized job defaults to epoch 1, gen 1 without writing to disk.
	gotBackfillDLQ, err := store.DLQPath(unregisteredID, DLQPhaseBackfill)
	if err != nil {
		t.Fatalf("DLQPath(backfill) error = %v", err)
	}
	wantBackfillDLQ := filepath.Join(wantEpochDir, "dlq-backfill-g0001.jsonl")
	if gotBackfillDLQ != wantBackfillDLQ {
		t.Errorf("DLQPath(backfill) = %q, want %q", gotBackfillDLQ, wantBackfillDLQ)
	}

	gotCDCDLQ, err := store.DLQPath(unregisteredID, DLQPhaseCDC)
	if err != nil {
		t.Fatalf("DLQPath(cdc) error = %v", err)
	}
	wantCDCDLQ := filepath.Join(wantEpochDir, "dlq-cdc-g0001.jsonl")
	if gotCDCDLQ != wantCDCDLQ {
		t.Errorf("DLQPath(cdc) = %q, want %q", gotCDCDLQ, wantCDCDLQ)
	}

	assertNotExist(t, stateDir)

	// Initializing epoch 1 then advancing epoch updates DLQPath to e0002.
	jobID, _ := mustEnsureJobEpoch(t, store, 0)
	if _, err := store.AdvanceEpoch(jobID, testJobScope(), testJobTuning()); err != nil {
		t.Fatalf("AdvanceEpoch error = %v", err)
	}
	gotEpoch2DLQ, err := store.DLQPath(jobID, DLQPhaseBackfill)
	if err != nil {
		t.Fatalf("DLQPath(backfill) after AdvanceEpoch error = %v", err)
	}
	wantEpoch2DLQ := filepath.Join(stateDir, "jobs", jobID, "epochs", "e0002", "dlq-backfill-g0001.jsonl")
	if gotEpoch2DLQ != wantEpoch2DLQ {
		t.Errorf("DLQPath(backfill) after AdvanceEpoch = %q, want %q", gotEpoch2DLQ, wantEpoch2DLQ)
	}

	// Invalid arguments fail closed.
	if _, err := store.EpochDir("bad-id", 1); err == nil {
		t.Errorf("EpochDir(bad-id, 1) error = nil, want error")
	}
	if _, err := store.EpochDir(jobID, 0); err == nil {
		t.Errorf("EpochDir(jobID, 0) error = nil, want error")
	}
	if _, err := store.EpochConfigPath(jobID, 0); err == nil {
		t.Errorf("EpochConfigPath(jobID, 0) error = nil, want error")
	}
	if _, _, err := store.LoadEpochConfig(jobID, 0); err == nil {
		t.Errorf("LoadEpochConfig(jobID, 0) error = nil, want error")
	}
	if _, err := store.DLQPath("bad-id", DLQPhaseBackfill); err == nil {
		t.Errorf("DLQPath(bad-id, backfill) error = nil, want error")
	}
	for _, badPhase := range []string{"", "BACKFILL", "initial", "../x"} {
		if _, err := store.DLQPath(jobID, badPhase); err == nil {
			t.Errorf("DLQPath(jobID, %q) error = nil, want error", badPhase)
		}
	}
}

func TestGuards_ReadOnlyClosedAndNilSafety(t *testing.T) {
	validID := testJobUUID(0)

	t.Run("read_only_store", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "ro-state")
		store := openTestStore(t, stateDir, WithReadOnly(true))

		if _, _, err := store.EnsureJobEpoch(testJobIdentity(0), testJobScope(), testJobTuning()); !errors.Is(err, ErrReadOnly) {
			t.Errorf("EnsureJobEpoch error = %v, want ErrReadOnly", err)
		}
		if err := store.RecordStep(validID, "backfill", StepRecord{State: StepPending}); !errors.Is(err, ErrReadOnly) {
			t.Errorf("RecordStep error = %v, want ErrReadOnly", err)
		}
		if _, err := store.AdvanceEpoch(validID, testJobScope(), testJobTuning()); !errors.Is(err, ErrReadOnly) {
			t.Errorf("AdvanceEpoch error = %v, want ErrReadOnly", err)
		}
		// Read-only guard takes precedence over invalid arguments.
		if _, _, err := store.EnsureJobEpoch(JobIdentity{}, JobScope{}, JobTuningSnapshot{}); !errors.Is(err, ErrReadOnly) {
			t.Errorf("EnsureJobEpoch(invalid) on read-only store error = %v, want ErrReadOnly", err)
		}
		if err := store.RecordStep("bad", "", StepRecord{}); !errors.Is(err, ErrReadOnly) {
			t.Errorf("RecordStep(bad, ...) on read-only store error = %v, want ErrReadOnly", err)
		}
		if _, err := store.AdvanceEpoch("bad", JobScope{}, JobTuningSnapshot{}); !errors.Is(err, ErrReadOnly) {
			t.Errorf("AdvanceEpoch(bad) on read-only store error = %v, want ErrReadOnly", err)
		}
		assertNotExist(t, stateDir)
	})

	t.Run("closed_store_and_precedence", func(t *testing.T) {
		for _, readOnly := range []bool{false, true} {
			stateDir := filepath.Join(t.TempDir(), "closed-state")
			store, err := Open(stateDir, WithReadOnly(readOnly))
			if err != nil {
				t.Fatalf("Open(readOnly=%v) error = %v", readOnly, err)
			}
			if err := store.Close(); err != nil {
				t.Fatalf("first Close() error = %v", err)
			}
			if err := store.Close(); err != nil {
				t.Fatalf("second Close() error = %v", err)
			}

			if _, _, _, err := store.ResolveJob(testJobIdentity(0)); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("ResolveJob (readOnly=%v) error = %v, want ErrStoreClosed", readOnly, err)
			}
			if err := store.VerifyJobScope(validID, testJobScope()); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("VerifyJobScope (readOnly=%v) error = %v, want ErrStoreClosed", readOnly, err)
			}
			if _, _, err := store.EnsureJobEpoch(testJobIdentity(0), testJobScope(), testJobTuning()); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("EnsureJobEpoch (readOnly=%v) error = %v, want ErrStoreClosed", readOnly, err)
			}
			if err := store.RecordStep(validID, "backfill", StepRecord{State: StepPending}); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("RecordStep (readOnly=%v) error = %v, want ErrStoreClosed", readOnly, err)
			}
			if _, err := store.AdvanceEpoch(validID, testJobScope(), testJobTuning()); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("AdvanceEpoch (readOnly=%v) error = %v, want ErrStoreClosed", readOnly, err)
			}
			if _, err := store.EpochDir(validID, 1); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("EpochDir (readOnly=%v) error = %v, want ErrStoreClosed", readOnly, err)
			}
			if _, err := store.EpochConfigPath(validID, 1); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("EpochConfigPath (readOnly=%v) error = %v, want ErrStoreClosed", readOnly, err)
			}
			if _, _, err := store.LoadEpochConfig(validID, 1); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("LoadEpochConfig (readOnly=%v) error = %v, want ErrStoreClosed", readOnly, err)
			}
			if _, err := store.DLQPath(validID, DLQPhaseBackfill); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("DLQPath (readOnly=%v) error = %v, want ErrStoreClosed", readOnly, err)
			}
			// Closed guard takes precedence over read-only and invalid arguments.
			if _, _, _, err := store.ResolveJob(JobIdentity{}); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("ResolveJob(invalid) (readOnly=%v) error = %v, want ErrStoreClosed", readOnly, err)
			}
			if err := store.VerifyJobScope("bad", JobScope{}); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("VerifyJobScope(bad) (readOnly=%v) error = %v, want ErrStoreClosed", readOnly, err)
			}
			if _, _, err := store.EnsureJobEpoch(JobIdentity{}, JobScope{}, JobTuningSnapshot{}); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("EnsureJobEpoch(invalid) (readOnly=%v) error = %v, want ErrStoreClosed", readOnly, err)
			}
			if err := store.RecordStep("bad", "", StepRecord{}); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("RecordStep(bad, ...) (readOnly=%v) error = %v, want ErrStoreClosed", readOnly, err)
			}
			if _, err := store.AdvanceEpoch("bad", JobScope{}, JobTuningSnapshot{}); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("AdvanceEpoch(bad) (readOnly=%v) error = %v, want ErrStoreClosed", readOnly, err)
			}
			if _, err := store.EpochDir("bad", 0); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("EpochDir(bad, 0) (readOnly=%v) error = %v, want ErrStoreClosed", readOnly, err)
			}
			if _, err := store.DLQPath("bad", "invalid"); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("DLQPath(bad, invalid) (readOnly=%v) error = %v, want ErrStoreClosed", readOnly, err)
			}
		}
	})

	t.Run("nil_store", func(t *testing.T) {
		var nilStore *StateStore
		if err := nilStore.Close(); err != nil {
			t.Errorf("nilStore.Close() error = %v, want nil", err)
		}
		if got := nilStore.StateDir(); got != "" {
			t.Errorf("nilStore.StateDir() = %q, want \"\"", got)
		}
		if nilStore.IsReadOnly() {
			t.Errorf("nilStore.IsReadOnly() = true, want false")
		}
		if m := nilStore.Manifest(); m.Jobs == nil || len(m.Jobs) != 0 {
			t.Errorf("nilStore.Manifest() = %+v, want empty non-nil Jobs", m)
		}
		if _, ok := nilStore.JobManifest(validID); ok {
			t.Errorf("nilStore.JobManifest ok = true, want false")
		}
		if _, _, _, err := nilStore.ResolveJob(testJobIdentity(0)); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("nilStore.ResolveJob error = %v, want ErrStoreClosed", err)
		}
		if err := nilStore.VerifyJobScope(validID, testJobScope()); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("nilStore.VerifyJobScope error = %v, want ErrStoreClosed", err)
		}
		if _, _, err := nilStore.EnsureJobEpoch(testJobIdentity(0), testJobScope(), testJobTuning()); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("nilStore.EnsureJobEpoch error = %v, want ErrStoreClosed", err)
		}
		if err := nilStore.RecordStep(validID, "backfill", StepRecord{State: StepPending}); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("nilStore.RecordStep error = %v, want ErrStoreClosed", err)
		}
		if _, err := nilStore.AdvanceEpoch(validID, testJobScope(), testJobTuning()); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("nilStore.AdvanceEpoch error = %v, want ErrStoreClosed", err)
		}
		if _, err := nilStore.EpochDir(validID, 1); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("nilStore.EpochDir error = %v, want ErrStoreClosed", err)
		}
		if _, err := nilStore.EpochConfigPath(validID, 1); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("nilStore.EpochConfigPath error = %v, want ErrStoreClosed", err)
		}
		if _, _, err := nilStore.LoadEpochConfig(validID, 1); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("nilStore.LoadEpochConfig error = %v, want ErrStoreClosed", err)
		}
		if _, err := nilStore.DLQPath(validID, DLQPhaseBackfill); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("nilStore.DLQPath error = %v, want ErrStoreClosed", err)
		}
	})
}

func TestPersistRollback_ManifestBlockedByDirectory(t *testing.T) {
	t.Run("ensure_job_epoch_rollback", func(t *testing.T) {
		stateDir := t.TempDir()
		store := openTestStore(t, stateDir)

		mustMkdirAll(t, filepath.Join(stateDir, ManifestFileName), DirPerm)

		if _, _, err := store.EnsureJobEpoch(testJobIdentity(0), testJobScope(), testJobTuning()); err == nil {
			t.Fatalf("EnsureJobEpoch error = nil, want error when manifest.json is blocked by directory")
		}
		if len(store.Manifest().Jobs) != 0 {
			t.Errorf("Manifest().Jobs = %+v, want empty after rollback", store.Manifest().Jobs)
		}
		assertNoTempFiles(t, stateDir)
	})

	t.Run("record_step_rollback", func(t *testing.T) {
		stateDir := t.TempDir()
		store := openTestStore(t, stateDir)

		jobID, _ := mustEnsureJobEpoch(t, store, 0)
		before := store.Manifest()

		manifestPath := filepath.Join(stateDir, ManifestFileName)
		if err := os.Remove(manifestPath); err != nil {
			t.Fatalf("os.Remove(manifest.json) error = %v", err)
		}
		mustMkdirAll(t, manifestPath, DirPerm)

		if err := store.RecordStep(jobID, "backfill", StepRecord{State: StepInProgress}); err == nil {
			t.Fatalf("RecordStep error = nil, want error when manifest.json is blocked by directory")
		}
		if diff := cmp.Diff(before, store.Manifest()); diff != "" {
			t.Errorf("Manifest() diverged after RecordStep failure (-want +got):\n%s", diff)
		}
		assertNoTempFiles(t, stateDir)
	})

	t.Run("advance_epoch_rollback", func(t *testing.T) {
		stateDir := t.TempDir()
		store := openTestStore(t, stateDir)

		jobID, _ := mustEnsureJobEpoch(t, store, 0)
		if err := store.RecordStep(jobID, "backfill", StepRecord{State: StepCompleted}); err != nil {
			t.Fatalf("RecordStep error = %v", err)
		}
		before := store.Manifest()

		manifestPath := filepath.Join(stateDir, ManifestFileName)
		if err := os.Remove(manifestPath); err != nil {
			t.Fatalf("os.Remove(manifest.json) error = %v", err)
		}
		mustMkdirAll(t, manifestPath, DirPerm)

		if _, err := store.AdvanceEpoch(jobID, testJobScope(), testJobTuning()); err == nil {
			t.Fatalf("AdvanceEpoch error = nil, want error when manifest.json is blocked by directory")
		}
		if diff := cmp.Diff(before, store.Manifest()); diff != "" {
			t.Errorf("Manifest() diverged after AdvanceEpoch failure (-want +got):\n%s", diff)
		}
		assertNoTempFiles(t, stateDir)
	})
}

func TestDeepCopyIsolation(t *testing.T) {
	stateDir := t.TempDir()
	store := openTestStore(t, stateDir)

	jobID, _ := mustEnsureJobEpoch(t, store, 0)
	if err := store.RecordStep(jobID, "backfill", StepRecord{State: StepCompleted}); err != nil {
		t.Fatalf("RecordStep error = %v", err)
	}

	m := store.Manifest()
	m.SchemaVersion = 99
	j0 := m.Jobs[jobID]
	j0.ActiveEpoch = 99
	j0.Identity.SourceHosts[0] = "tampered-manifest-src:27017"
	j0.Identity.TargetHosts[0] = "tampered-manifest-dst:27017"
	j0.Steps["injected"] = StepRecord{State: StepPending}
	m.Jobs[jobID] = j0
	m.Jobs[testJobUUID(99)] = JobManifest{ActiveEpoch: 5}

	jm, ok := store.JobManifest(jobID)
	if !ok {
		t.Fatalf("JobManifest(%q) ok = false, want true", jobID)
	}
	jm.ActiveEpoch = 77
	jm.Identity.SourceHosts[0] = "tampered-job-src:27017"
	jm.Identity.TargetHosts[0] = "tampered-job-dst:27017"
	jm.Steps["backfill"] = StepRecord{State: StepPending}
	jm.Steps["tampered"] = StepRecord{State: StepSkipped}

	gotManifest := store.Manifest()
	if gotManifest.SchemaVersion != ManifestSchemaVersion {
		t.Errorf("SchemaVersion = %d, want %d", gotManifest.SchemaVersion, ManifestSchemaVersion)
	}
	if _, exists := gotManifest.Jobs[testJobUUID(99)]; exists {
		t.Errorf("external map mutation leaked extra job into store")
	}
	gotJob := gotManifest.Jobs[jobID]
	if gotJob.ActiveEpoch != 1 {
		t.Errorf("ActiveEpoch = %d, want 1", gotJob.ActiveEpoch)
	}
	if diff := cmp.Diff(testJobIdentity(0), gotJob.Identity); diff != "" {
		t.Errorf("external host slice mutation leaked into store (-want +got):\n%s", diff)
	}
	if gotJob.Steps["backfill"].State != StepCompleted {
		t.Errorf("step backfill state = %q, want %q", gotJob.Steps["backfill"].State, StepCompleted)
	}
	if _, exists := gotJob.Steps["injected"]; exists {
		t.Errorf("external Steps mutation leaked injected step into store")
	}
	if _, exists := gotJob.Steps["tampered"]; exists {
		t.Errorf("external JobManifest mutation leaked tampered step into store")
	}
}

func TestStateStore_ConcurrentAccess(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "concurrent-state")
	store := openTestStore(t, stateDir)

	const jobCount = 4
	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, jobCount*6)
	jobIDs := make([]string, jobCount)

	for j := range jobCount {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			id, _, err := store.EnsureJobEpoch(testJobIdentity(idx), testJobScope(), testJobTuning())
			if err != nil {
				errs <- err
				return
			}
			jobIDs[idx] = id
			if err := store.RecordStep(id, "backfill", StepRecord{State: StepInProgress}); err != nil {
				errs <- err
				return
			}
			if _, err := store.AdvanceEpoch(id, testJobScope(), testJobTuning()); err != nil {
				errs <- err
				return
			}
			if err := store.RecordStep(id, "cdc", StepRecord{State: StepCompleted}); err != nil {
				errs <- err
				return
			}
		}(j)

		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			identity := testJobIdentity(idx)
			for range 10 {
				_ = store.Manifest()
				if id, _, found, err := store.ResolveJob(identity); err != nil {
					errs <- err
					return
				} else if found {
					_, _ = store.JobManifest(id)
					if _, err := store.EpochDir(id, 1); err != nil {
						errs <- err
						return
					}
					if _, err := store.DLQPath(id, DLQPhaseCDC); err != nil {
						errs <- err
						return
					}
				}
			}
		}(j)
	}

	close(start)
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Errorf("concurrent store operation error = %v", err)
		}
	}

	finalManifest := store.Manifest()
	if err := store.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	reopened := openTestStore(t, stateDir, WithReadOnly(true))
	if diff := cmp.Diff(finalManifest, reopened.Manifest()); diff != "" {
		t.Errorf("persisted manifest mismatch after concurrent writes (-memory +disk):\n%s", diff)
	}
	for j := range jobCount {
		jm, ok := reopened.JobManifest(jobIDs[j])
		if !ok {
			t.Errorf("job %d (%q) missing from reopened manifest", j, jobIDs[j])
			continue
		}
		if jm.ActiveEpoch < 2 {
			t.Errorf("job %d ActiveEpoch = %d, want >= 2", j, jm.ActiveEpoch)
		}
		if jm.Steps["cdc"].State != StepCompleted {
			t.Errorf("job %d cdc step = %+v, want completed", j, jm.Steps["cdc"])
		}
	}
	assertNoTempFiles(t, stateDir)
}

func TestDLQPath_UsesManifestActiveEpochAndDistinctGenerations(t *testing.T) {
	stateDir := t.TempDir()
	jobID := testJobUUID(0)
	seedJobManifest(t, stateDir, jobID, testJobIdentity(0), testJobScope(), func(jm *JobManifest) {
		jm.ActiveEpoch = 3
		jm.ActiveCheckpointGen = 4
		jm.ActiveBackfillPlanGen = 1
		jm.ActiveBackfillProgressGen = 1
		jm.ActiveBackfillDLQGen = 2
		jm.ActiveCDCDLQGen = 5
		jm.EpochResetCount = 2
	})

	store := openTestStore(t, stateDir, WithReadOnly(true))

	gotBackfill, err := store.DLQPath(jobID, DLQPhaseBackfill)
	if err != nil {
		t.Fatalf("DLQPath(backfill) error = %v", err)
	}
	wantBackfill := filepath.Join(stateDir, "jobs", jobID, "epochs", "e0003", "dlq-backfill-g0002.jsonl")
	if gotBackfill != wantBackfill {
		t.Errorf("DLQPath(backfill) = %q, want %q", gotBackfill, wantBackfill)
	}

	gotCDC, err := store.DLQPath(jobID, DLQPhaseCDC)
	if err != nil {
		t.Fatalf("DLQPath(cdc) error = %v", err)
	}
	wantCDC := filepath.Join(stateDir, "jobs", jobID, "epochs", "e0003", "dlq-cdc-g0005.jsonl")
	if gotCDC != wantCDC {
		t.Errorf("DLQPath(cdc) = %q, want %q", gotCDC, wantCDC)
	}

	assertNotExist(t, filepath.Join(stateDir, "jobs"))
}

func TestEnsureJobEpoch_RecreatesDeletedEpochDirWithoutRewritingManifest(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	store := openTestStore(t, stateDir)

	jobID, _ := mustEnsureJobEpoch(t, store, 0)

	manifestPath := filepath.Join(stateDir, ManifestFileName)
	beforeBytes := mustReadFile(t, manifestPath)
	pastTime := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := os.Chtimes(manifestPath, pastTime, pastTime); err != nil {
		t.Fatalf("os.Chtimes(manifest.json) error = %v", err)
	}

	epochDir := filepath.Join(stateDir, "jobs", jobID, "epochs", "e0001")
	if err := os.RemoveAll(epochDir); err != nil {
		t.Fatalf("os.RemoveAll(%q) error = %v", epochDir, err)
	}

	gotID, _, err := store.EnsureJobEpoch(testJobIdentity(0), testJobScope(), testJobTuning())
	if err != nil {
		t.Fatalf("second EnsureJobEpoch error = %v", err)
	}
	if gotID != jobID {
		t.Errorf("second EnsureJobEpoch jobID = %q, want %q", gotID, jobID)
	}

	info, err := os.Stat(epochDir)
	if err != nil || !info.IsDir() {
		t.Fatalf("expected recreated epoch dir %q: info=%v err=%v", epochDir, info, err)
	}
	assertPOSIXPerm(t, epochDir, DirPerm)

	afterInfo, err := os.Stat(manifestPath)
	if err != nil {
		t.Fatalf("os.Stat(manifest.json) error = %v", err)
	}
	if !afterInfo.ModTime().Equal(pastTime) {
		t.Errorf("manifest.json ModTime = %v, want %v (must not be rewritten)", afterInfo.ModTime(), pastTime)
	}
	afterBytes := mustReadFile(t, manifestPath)
	if string(afterBytes) != string(beforeBytes) {
		t.Errorf("manifest.json content changed after idempotent EnsureJobEpoch")
	}
}

func TestDirHierarchyTightening_POSIX(t *testing.T) {
	requirePOSIXPerms(t)

	cases := []struct {
		name      string
		wantEpoch int
		setup     func(t *testing.T, parent, stateDir string) (*StateStore, string)
		act       func(t *testing.T, store *StateStore, jobID string) string
	}{
		{
			name:      "ensure_job_epoch_new_job",
			wantEpoch: 1,
			setup: func(t *testing.T, parent, stateDir string) (*StateStore, string) {
				mustMkdirAll(t, filepath.Join(stateDir, jobsDirName), 0o755)
				mustChmod(t, 0o755, parent, stateDir, filepath.Join(stateDir, jobsDirName))
				return openTestStore(t, stateDir), ""
			},
			act: func(t *testing.T, store *StateStore, _ string) string {
				jobID, _ := mustEnsureJobEpoch(t, store, 0)
				return jobID
			},
		},
		{
			name:      "ensure_job_epoch_existing_job",
			wantEpoch: 1,
			setup: func(t *testing.T, parent, stateDir string) (*StateStore, string) {
				mustMkdirAll(t, parent, 0o755)
				store := openTestStore(t, stateDir)
				jobID, _ := mustEnsureJobEpoch(t, store, 0)
				mustChmod(t, 0o755, append([]string{parent}, epochHierarchyDirs(stateDir, jobID, 1)...)...)
				return store, jobID
			},
			act: func(t *testing.T, store *StateStore, jobID string) string {
				gotID, _ := mustEnsureJobEpoch(t, store, 0)
				if gotID != jobID {
					t.Fatalf("gotID = %q, want %q", gotID, jobID)
				}
				return jobID
			},
		},
		{
			name:      "advance_epoch",
			wantEpoch: 2,
			setup: func(t *testing.T, parent, stateDir string) (*StateStore, string) {
				mustMkdirAll(t, parent, 0o755)
				store := openTestStore(t, stateDir)
				jobID, _ := mustEnsureJobEpoch(t, store, 0)
				dirs := epochHierarchyDirs(stateDir, jobID, 1)
				mustChmod(t, 0o755, append([]string{parent}, dirs[:len(dirs)-1]...)...)
				return store, jobID
			},
			act: func(t *testing.T, store *StateStore, jobID string) string {
				if _, err := store.AdvanceEpoch(jobID, testJobScope(), testJobTuning()); err != nil {
					t.Fatalf("AdvanceEpoch error = %v", err)
				}
				return jobID
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			parent := filepath.Join(t.TempDir(), "parent")
			stateDir := filepath.Join(parent, "state")

			store, seedID := tc.setup(t, parent, stateDir)
			jobID := tc.act(t, store, seedID)

			assertPOSIXPerm(t, parent, 0o755)
			for _, dir := range epochHierarchyDirs(stateDir, jobID, tc.wantEpoch) {
				assertPOSIXPerm(t, dir, DirPerm)
			}
		})
	}
}

func TestOpen_SymlinkHandling(t *testing.T) {
	t.Run("manifest_valid_symlink_fails_closed", func(t *testing.T) {
		root := t.TempDir()
		realManifest := filepath.Join(root, "outside-manifest.json")
		mustWriteFile(t, realManifest, []byte(`{"schemaVersion":1}`), FilePerm)
		stateDir := filepath.Join(root, "state")
		mustMkdirAll(t, stateDir, DirPerm)
		createTestSymlink(t, realManifest, filepath.Join(stateDir, ManifestFileName))

		for _, ro := range []bool{false, true} {
			if _, err := Open(stateDir, WithReadOnly(ro)); err == nil {
				t.Errorf("Open(manifestValidSymlink, readOnly=%v) error = nil, want error", ro)
			}
		}
	})

	t.Run("manifest_dangling_symlink_fails_closed", func(t *testing.T) {
		stateDir := t.TempDir()
		createTestSymlink(t, filepath.Join(stateDir, "missing.json"), filepath.Join(stateDir, ManifestFileName))

		for _, ro := range []bool{false, true} {
			if _, err := Open(stateDir, WithReadOnly(ro)); err == nil {
				t.Errorf("Open(manifestDanglingSymlink, readOnly=%v) error = nil, want error", ro)
			}
		}
	})

	t.Run("state_dir_dangling_symlink_fails_closed", func(t *testing.T) {
		root := t.TempDir()
		stateLink := filepath.Join(root, "dangling-state")
		createTestSymlink(t, filepath.Join(root, "missing-target"), stateLink)

		for _, ro := range []bool{false, true} {
			if _, err := Open(stateLink, WithReadOnly(ro)); err == nil {
				t.Errorf("Open(danglingStateDir, readOnly=%v) error = nil, want error", ro)
			}
		}
	})

	t.Run("state_dir_symlink_loop_fails_closed", func(t *testing.T) {
		root := t.TempDir()
		linkA := filepath.Join(root, "loop-a")
		linkB := filepath.Join(root, "loop-b")
		createTestSymlink(t, linkB, linkA)
		createTestSymlink(t, linkA, linkB)

		for _, ro := range []bool{false, true} {
			if _, err := Open(linkA, WithReadOnly(ro)); err == nil {
				t.Errorf("Open(symlinkLoopStateDir, readOnly=%v) error = nil, want error", ro)
			}
		}
	})

	t.Run("state_dir_valid_symlink_to_dir_succeeds", func(t *testing.T) {
		root := t.TempDir()
		realStateDir := filepath.Join(root, "real-state")
		mustMkdirAll(t, realStateDir, DirPerm)
		stateLink := filepath.Join(root, "state-link")
		createTestSymlink(t, realStateDir, stateLink)

		store, err := Open(stateLink)
		if err != nil {
			t.Fatalf("Open(validStateDirSymlink) error = %v, want nil", err)
		}
		jobID, _, err := store.EnsureJobEpoch(testJobIdentity(0), testJobScope(), testJobTuning())
		if err != nil {
			_ = store.Close()
			t.Fatalf("EnsureJobEpoch via symlinked stateDir error = %v", err)
		}
		if err := store.Close(); err != nil {
			t.Fatalf("Close() error = %v", err)
		}

		reopened, err := Open(stateLink, WithReadOnly(true))
		if err != nil {
			t.Fatalf("reopen read-only via symlinked stateDir error = %v", err)
		}
		defer func() { _ = reopened.Close() }()

		jm, ok := reopened.JobManifest(jobID)
		if !ok || jm.ActiveEpoch != 1 {
			t.Errorf("reopened JobManifest(%q) = (%+v, %v), want ActiveEpoch=1, ok=true", jobID, jm, ok)
		}
	})
}

func TestAdvanceEpoch_EdgeCases(t *testing.T) {
	t.Run("consecutive_advances_increment_reset_count", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "state")
		store := openTestStore(t, stateDir)

		jobID, _ := mustEnsureJobEpoch(t, store, 0)

		first, err := store.AdvanceEpoch(jobID, testJobScope(), testJobTuning())
		if err != nil {
			t.Fatalf("first AdvanceEpoch error = %v", err)
		}
		if first.ActiveEpoch != 2 || first.EpochResetCount != 1 {
			t.Errorf("first AdvanceEpoch = (epoch=%d, resets=%d), want (2, 1)", first.ActiveEpoch, first.EpochResetCount)
		}

		second, err := store.AdvanceEpoch(jobID, testJobScope(), testJobTuning())
		if err != nil {
			t.Fatalf("second AdvanceEpoch error = %v", err)
		}
		if second.ActiveEpoch != 3 || second.EpochResetCount != 2 {
			t.Errorf("second AdvanceEpoch = (epoch=%d, resets=%d), want (3, 2)", second.ActiveEpoch, second.EpochResetCount)
		}
	})

	t.Run("invalid_scope_fails_closed_without_mutation", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "state")
		store := openTestStore(t, stateDir)

		jobID, _ := mustEnsureJobEpoch(t, store, 0)
		before := store.Manifest()

		badScope := testJobScope()
		badScope.FullDocumentMode = "bogus"
		if _, err := store.AdvanceEpoch(jobID, badScope, testJobTuning()); err == nil {
			t.Fatalf("AdvanceEpoch(badScope) error = nil, want error")
		}
		if diff := cmp.Diff(before, store.Manifest()); diff != "" {
			t.Errorf("Manifest() mutated after AdvanceEpoch(badScope) (-want +got):\n%s", diff)
		}
		assertNotExist(t, filepath.Join(stateDir, "jobs", jobID, "epochs", "e0002"))
	})

	t.Run("epochs_path_is_regular_file_fails_closed", func(t *testing.T) {
		stateDir := t.TempDir()
		jobID := testJobUUID(0)
		seedJobManifest(t, stateDir, jobID, testJobIdentity(0), testJobScope(), nil)
		store := openTestStore(t, stateDir)

		jobDir := filepath.Join(stateDir, "jobs", jobID)
		mustMkdirAll(t, jobDir, DirPerm)
		mustWriteFile(t, filepath.Join(jobDir, "epochs"), []byte("not-a-dir"), FilePerm)

		before := store.Manifest()
		if _, err := store.AdvanceEpoch(jobID, testJobScope(), testJobTuning()); err == nil {
			t.Fatalf("AdvanceEpoch error = nil, want error when epochs path is a regular file")
		}
		if diff := cmp.Diff(before, store.Manifest()); diff != "" {
			t.Errorf("Manifest() mutated after AdvanceEpoch error (-want +got):\n%s", diff)
		}
	})

	t.Run("max_int_epoch_overflow_fails_closed", func(t *testing.T) {
		stateDir := t.TempDir()
		jobID := testJobUUID(0)
		seedJobManifest(t, stateDir, jobID, testJobIdentity(0), testJobScope(), func(jm *JobManifest) {
			jm.ActiveEpoch = math.MaxInt
		})

		store := openTestStore(t, stateDir)

		before := store.Manifest()
		if _, err := store.AdvanceEpoch(jobID, testJobScope(), testJobTuning()); err == nil {
			t.Fatalf("AdvanceEpoch at math.MaxInt error = nil, want overflow error")
		}
		if diff := cmp.Diff(before, store.Manifest()); diff != "" {
			t.Errorf("Manifest() mutated on epoch overflow (-want +got):\n%s", diff)
		}
	})

	t.Run("max_int_reset_count_overflow_fails_closed", func(t *testing.T) {
		stateDir := t.TempDir()
		jobID := testJobUUID(0)
		seedJobManifest(t, stateDir, jobID, testJobIdentity(0), testJobScope(), func(jm *JobManifest) {
			jm.EpochResetCount = math.MaxInt
		})

		store := openTestStore(t, stateDir)

		before := store.Manifest()
		if _, err := store.AdvanceEpoch(jobID, testJobScope(), testJobTuning()); err == nil {
			t.Fatalf("AdvanceEpoch with math.MaxInt epochResetCount error = nil, want overflow error")
		}
		if diff := cmp.Diff(before, store.Manifest()); diff != "" {
			t.Errorf("Manifest() mutated on reset count overflow (-want +got):\n%s", diff)
		}
	})
}
