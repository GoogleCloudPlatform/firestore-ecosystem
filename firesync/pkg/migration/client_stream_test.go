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

package migration

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
)

func TestStartReplicationSafetyInvariantsRejectsNilStateWithResumeToken(t *testing.T) {
	tmpDir := t.TempDir()
	r := &ClientLevelReplicator{}
	ctx := context.TODO()
	err := r.StartReplication(ctx, "some-resume-token", filepath.Join(tmpDir, "path"), nil, filepath.Join(tmpDir, "state-path"), config.DatabasePair{}, false, nil, nil)
	if err == nil {
		t.Errorf("expected error when state is nil but resume token exists")
	} else if !strings.Contains(err.Error(), "safety violation: initial migration state file does not exist") {
		t.Errorf("unexpected error message: %v", err)
	}
}

func TestStartReplicationSafetyInvariantsRejectsCompletedStateWithoutResumeToken(t *testing.T) {
	tmpDir := t.TempDir()
	r := &ClientLevelReplicator{}
	ctx := context.TODO()
	completedState := &InitialMigrationState{Status: StatusCompleted}
	err := r.StartReplication(ctx, nil, filepath.Join(tmpDir, "path"), completedState, filepath.Join(tmpDir, "state-path"), config.DatabasePair{}, false, nil, nil)
	if err == nil {
		t.Errorf("expected error when state is completed but resume token is nil")
	} else if !strings.Contains(err.Error(), "safety violation: initial migration state is marked as completed") {
		t.Errorf("unexpected error message: %v", err)
	}
}

func TestStartReplicationSafetyInvariantsAbortsOnFailedState(t *testing.T) {
	tmpDir := t.TempDir()
	r := &ClientLevelReplicator{}
	ctx := context.TODO()
	failedState := &InitialMigrationState{Status: StatusCompletedWithFailures}
	err := r.StartReplication(ctx, "some-resume-token", filepath.Join(tmpDir, "path"), failedState, filepath.Join(tmpDir, "state-path"), config.DatabasePair{}, false, nil, nil)
	if err == nil {
		t.Errorf("expected error when state is CompletedWithFailures")
	} else if !strings.Contains(err.Error(), "cannot start replication: initial migration completed with failures in a previous run") {
		t.Errorf("unexpected error message: %v", err)
	}
}

func TestStartReplicationSafetyInvariantsRejectsSkippedStateWithoutResumeToken(t *testing.T) {
	tmpDir := t.TempDir()
	r := &ClientLevelReplicator{}
	ctx := context.TODO()
	skippedState := &InitialMigrationState{Status: StatusSkipped}
	err := r.StartReplication(ctx, nil, filepath.Join(tmpDir, "path"), skippedState, filepath.Join(tmpDir, "state-path"), config.DatabasePair{}, true, nil, nil)
	if err == nil {
		t.Errorf("expected error when state is skipped but resume token is nil")
	} else if !strings.Contains(err.Error(), "safety violation: initial migration state is marked as skipped") {
		t.Errorf("unexpected error message: %v", err)
	}
}

func TestStartReplicationSafetyInvariantsRejectsCustomStartTimeWithResumeToken(t *testing.T) {
	tmpDir := t.TempDir()
	r := &ClientLevelReplicator{}
	ctx := context.TODO()
	customStartTime := &primitive.Timestamp{T: 1716234000, I: 1}
	err := r.StartReplication(ctx, "some-resume-token", filepath.Join(tmpDir, "path"), nil, filepath.Join(tmpDir, "state-path"), config.DatabasePair{}, true, customStartTime, nil)
	if err == nil {
		t.Errorf("expected error when liveStartTime is specified and globalResumeToken is not nil")
	} else if !strings.Contains(err.Error(), "safety violation: a custom cdc-start-timestamp is specified, but a global resume token checkpoint already exists") {
		t.Errorf("unexpected error message: %v", err)
	}
}

func TestDeleteNonExistentInitialMigrationState(t *testing.T) {
	tmpDir := t.TempDir()
	stateFilePath := filepath.Join(tmpDir, "initialMigrationState-delete-test.json")

	err := DeleteInitialMigrationState(stateFilePath)
	if err != nil {
		t.Fatalf("unexpected error deleting non-existent file: %v", err)
	}
}

func TestSaveLoadAndDeleteInitialMigrationState(t *testing.T) {
	tmpDir := t.TempDir()
	stateFilePath := filepath.Join(tmpDir, "initialMigrationState-delete-test.json")

	err := SaveInitialMigrationState(stateFilePath, StatusCompletedWithFailures, 5)
	if err != nil {
		t.Fatalf("failed to save state: %v", err)
	}
	if _, err := os.Stat(stateFilePath); os.IsNotExist(err) {
		t.Fatalf("expected state file to exist on disk")
	}

	loaded, err := LoadInitialMigrationState(stateFilePath)
	if err != nil {
		t.Fatalf("failed to load state: %v", err)
	}
	if !loaded.IsCompleted() {
		t.Errorf("expected IsCompleted to be true")
	}
	if loaded.Status != StatusCompletedWithFailures {
		t.Errorf("expected Status to be StatusCompletedWithFailures, got %q", loaded.Status)
	}
	if loaded.FailedCount != 5 {
		t.Errorf("expected FailedCount to be 5, got %d", loaded.FailedCount)
	}

	err = DeleteInitialMigrationState(stateFilePath)
	if err != nil {
		t.Fatalf("unexpected error deleting existing file: %v", err)
	}

	if _, err := os.Stat(stateFilePath); !os.IsNotExist(err) {
		t.Errorf("expected state file to be deleted from disk, but it still exists")
	}
}

// TestStartReplicationFailsOnSaveInitialMigrationStateFailure verifies that when cdc-only state file checkpointing
// fails (e.g., due to write permissions or non-existent path directories), the error is correctly bubbled up to
// the caller immediately as a terminal replication exit failure instead of being swallowed.
func TestStartReplicationFailsOnSaveInitialMigrationStateFailure(t *testing.T) {
	log := logger.New()
	r := &ClientLevelReplicator{
		log: log,
	}
	ctx := context.Background()

	// Use a non-existent directory to guarantee filesystem write failure
	invalidStatePath := "/nonexistent-dir-12345/state.json"

	err := r.StartReplication(
		ctx,
		nil,                 // globalResumeToken
		"resume-token.json", // globalResumeTokenPath
		nil,                 // initialMigrationState
		invalidStatePath,
		config.DatabasePair{},
		true, // liveOnly = true (skip DB interactions)
		nil,  // liveStartTime
		nil,  // migrator
	)

	if err == nil {
		t.Fatal("expected error due to invalid state file path, but got nil")
	}
	if !strings.Contains(err.Error(), "failed to save initial migration state as skipped") {
		t.Errorf("expected error message to contain 'failed to save initial migration state as skipped', got %v", err)
	}
}

func TestStartReplicationScenarioBPartialFailure(t *testing.T) {
	log := logger.New()
	tmpDir := t.TempDir()
	globalResumeTokenPath := filepath.Join(tmpDir, "resumeToken-global.json")

	r := &ClientLevelReplicator{
		log: log,
		config: &config.Config{
			IncrementalStreamPartitions: 4,
		},
	}
	ctx := context.Background()

	// Scenario B: Create 4 partition files, but write empty/nil token to partition-3 to simulate corruption/empty file
	for i := 0; i < 4; i++ {
		partPath := GetPartitionResumeTokenPath(globalResumeTokenPath, i, 4)
		var token interface{} = map[string]interface{}{"_data": "valid-token"}
		if i == 2 { // Partition 3 is invalid/empty
			token = nil
		}
		if err := SaveResumeToken(partPath, token); err != nil {
			t.Fatalf("failed to setup test: %v", err)
		}
	}

	// Expected: Scenario B empty/unreadable partition checkpoint fatal error
	err := r.StartReplication(
		ctx,
		map[string]interface{}{"_data": "legacy-global-token"},
		globalResumeTokenPath,
		&InitialMigrationState{Status: StatusCompleted},
		filepath.Join(tmpDir, "state.json"),
		config.DatabasePair{},
		true, // liveOnly = true (to bypass mongo client operations in test)
		nil,
		nil,
	)

	if err == nil {
		t.Fatal("expected error due to Scenario B partial failure, but got nil")
	}
	if !strings.Contains(err.Error(), "exists but is empty or unreadable") {
		t.Errorf("unexpected error message: %v", err)
	}
}

func TestStartReplicationPartitionCountMismatch(t *testing.T) {
	log := logger.New()
	tmpDir := t.TempDir()
	globalResumeTokenPath := filepath.Join(tmpDir, "resumeToken-global.json")

	r := &ClientLevelReplicator{
		log: log,
		config: &config.Config{
			IncrementalStreamPartitions: 4, // Configured is 4 partitions
		},
	}
	ctx := context.Background()

	// Create 2 partition files on disk (simulating previous run with 2 partitions)
	part1Path := GetPartitionResumeTokenPath(globalResumeTokenPath, 0, 2)
	part2Path := GetPartitionResumeTokenPath(globalResumeTokenPath, 1, 2)
	now := time.Now()
	if err := SaveResumeToken(part1Path, map[string]interface{}{"_data": "token-1"}, now.Add(-2*time.Hour)); err != nil {
		t.Fatalf("failed to setup test: %v", err)
	}
	if err := SaveResumeToken(part2Path, map[string]interface{}{"_data": "token-2"}, now.Add(-1*time.Hour)); err != nil {
		t.Fatalf("failed to setup test: %v", err)
	}

	// Recover panic (since sourceDB is nil in test, starting change stream will panic)
	// and verify that the partition checkpoints were successfully converted to the oldest watermark!
	defer func() {
		recover()

		// Verify all 4 new partition files were created and initialized with the oldest token ("token-1")!
		for i := 0; i < 4; i++ {
			partPath := GetPartitionResumeTokenPath(globalResumeTokenPath, i, 4)
			token, err := LoadResumeToken(partPath)
			if err != nil || token == nil {
				t.Fatalf("[Partition %d] expected checkpoint file to exist and load, got: %v", i, err)
			}
			tokenDoc := token.(map[string]interface{})
			if tokenDoc["_data"] != "token-1" {
				t.Errorf("[Partition %d] expected token data 'token-1' (oldest watermark), got %q", i, tokenDoc["_data"])
			}
		}
	}()

	_ = r.StartReplication(
		ctx,
		map[string]interface{}{"_data": "legacy-global-token"},
		globalResumeTokenPath,
		&InitialMigrationState{Status: StatusCompleted},
		filepath.Join(tmpDir, "state.json"),
		config.DatabasePair{},
		true,
		nil,
		nil,
	)
}

func TestStartReplicationLegacyUpgradeSuccess(t *testing.T) {
	log := logger.New()
	tmpDir := t.TempDir()
	globalResumeTokenPath := filepath.Join(tmpDir, "resumeToken-global.json")

	r := &ClientLevelReplicator{
		log: log,
		config: &config.Config{
			IncrementalStreamPartitions: 4, // 4 partitions configured
		},
	}
	ctx := context.Background()

	// Legitimate Upgrade: 0 partition files exist on disk, but base global token exists
	legacyToken := map[string]interface{}{"_data": "legacy-global-token"}
	if err := SaveResumeToken(globalResumeTokenPath, legacyToken); err != nil {
		t.Fatalf("failed to setup test: %v", err)
	}

	// Recover panic (since sourceDB is nil in test, starting change stream will panic)
	// and verify that the partition upgrade checkpoints were written before the panic!
	defer func() {
		recover()

		// Verify all 4 partition files were created and initialized with the legacy token!
		for i := 0; i < 4; i++ {
			partPath := GetPartitionResumeTokenPath(globalResumeTokenPath, i, 4)
			token, err := LoadResumeToken(partPath)
			if err != nil || token == nil {
				t.Fatalf("[Partition %d] expected checkpoint file to exist and load, got: %v", i, err)
			}
			tokenDoc := token.(map[string]interface{})
			if tokenDoc["_data"] != "legacy-global-token" {
				t.Errorf("[Partition %d] expected token data 'legacy-global-token', got %q", i, tokenDoc["_data"])
			}
		}
	}()

	_ = r.StartReplication(
		ctx,
		legacyToken,
		globalResumeTokenPath,
		&InitialMigrationState{Status: StatusCompleted},
		filepath.Join(tmpDir, "state.json"),
		config.DatabasePair{},
		true, // liveOnly = true (skips database connection steps in test)
		nil,
		nil,
	)
}

func TestStartReplicationLiveOnlyWithMultiplePartitionsAndLiveStartTime(t *testing.T) {
	log := logger.New()
	tmpDir := t.TempDir()
	globalResumeTokenPath := filepath.Join(tmpDir, "resumeToken-global.json")

	r := &ClientLevelReplicator{
		log: log,
		config: &config.Config{
			IncrementalStreamPartitions: 4, // 4 partitions configured
		},
	}
	ctx := context.Background()
	liveStartTime := &primitive.Timestamp{T: 1716234000, I: 1}

	panicked := false
	func() {
		defer func() {
			if rec := recover(); rec != nil {
				panicked = true
			}
		}()

		err := r.StartReplication(
			ctx,
			nil, // No global resume token
			globalResumeTokenPath,
			nil, // No initial migration state
			filepath.Join(tmpDir, "state.json"),
			config.DatabasePair{},
			true, // liveOnly = true
			liveStartTime,
			nil,
		)

		if err != nil {
			t.Fatalf("expected StartReplication to proceed without fatal error, got: %v", err)
		}
	}()

	if !panicked {
		t.Errorf("expected StartReplication to proceed past partition token loading to stream creation (panicking on nil sourceDB)")
	}
}

func TestCaptureAndSaveInitialResumeTokenSetsInitialCaptureSource(t *testing.T) {
	openStreamHandler := func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
		if cmdName == "aggregate" {
			return changeStreamOpenResp("src")
		}
		return bson.D{{Key: "ok", Value: 1}}
	}

	t.Run("partitions=1 writes initial_capture source to partition and global files", func(t *testing.T) {
		tmpDir := t.TempDir()
		globalPath := filepath.Join(tmpDir, "resumeToken-pair0.json")
		srcDB, _ := newMockDBPair(t, openStreamHandler, nil)

		doc, err := CaptureAndSaveInitialResumeToken(t.Context(), srcDB, 1, globalPath, newDiscardLogger())
		if err != nil {
			t.Fatalf("CaptureAndSaveInitialResumeToken failed: %v", err)
		}
		if doc["_data"] != "826500000000000000000001" {
			t.Fatalf("returned _data = %v, want 826500000000000000000001", doc["_data"])
		}

		for _, path := range []string{GetPartitionResumeTokenPath(globalPath, 0, 1), globalPath} {
			rt := mustReadResumeTokenFile(t, path)
			if rt.Source != ResumeTokenSourceInitialCapture {
				t.Errorf("%s Source = %q, want %q", filepath.Base(path), rt.Source, ResumeTokenSourceInitialCapture)
			}
			if !rt.Timestamp.IsZero() {
				t.Errorf("%s Timestamp = %v, want zero", filepath.Base(path), rt.Timestamp)
			}
			loaded, err := LoadResumeTokenReadOnly(path)
			if err != nil {
				t.Fatalf("LoadResumeTokenReadOnly(%s) failed: %v", filepath.Base(path), err)
			}
			m, ok := loaded.(map[string]interface{})
			if !ok || m["_data"] != "826500000000000000000001" {
				t.Errorf("%s LoadResumeTokenReadOnly = %v, want _data=826500000000000000000001", filepath.Base(path), loaded)
			}
		}

		adv, reason, err := HasCDCAdvanced(globalPath)
		if err != nil {
			t.Fatalf("HasCDCAdvanced failed: %v", err)
		}
		if adv || reason != "" {
			t.Errorf("HasCDCAdvanced = (%v, %q), want (false, \"\")", adv, reason)
		}
	})

	t.Run("partitions=3 writes initial_capture source to all partition files", func(t *testing.T) {
		tmpDir := t.TempDir()
		globalPath := filepath.Join(tmpDir, "resumeToken-pair0.json")
		srcDB, _ := newMockDBPair(t, openStreamHandler, nil)

		if _, err := CaptureAndSaveInitialResumeToken(t.Context(), srcDB, 3, globalPath, newDiscardLogger()); err != nil {
			t.Fatalf("CaptureAndSaveInitialResumeToken failed: %v", err)
		}

		if _, statErr := os.Stat(globalPath); !os.IsNotExist(statErr) {
			t.Errorf("expected globalPath not to be written when partitions=3, stat err = %v", statErr)
		}
		for i := 0; i < 3; i++ {
			partPath := GetPartitionResumeTokenPath(globalPath, i, 3)
			rt := mustReadResumeTokenFile(t, partPath)
			if rt.Source != ResumeTokenSourceInitialCapture {
				t.Errorf("partition %d Source = %q, want %q", i, rt.Source, ResumeTokenSourceInitialCapture)
			}
			if !rt.Timestamp.IsZero() {
				t.Errorf("partition %d Timestamp = %v, want zero", i, rt.Timestamp)
			}
		}

		adv, reason, err := HasCDCAdvanced(globalPath)
		if err != nil {
			t.Fatalf("HasCDCAdvanced failed: %v", err)
		}
		if adv || reason != "" {
			t.Errorf("HasCDCAdvanced = (%v, %q), want (false, \"\")", adv, reason)
		}
	})
}

type partitionUpgradeExpectation struct {
	data      string
	source    string
	zeroTime  bool
	timestamp time.Time
	advanced  bool
}

func assertPartitionUpgradePreservesSource(t *testing.T, tmpDir, globalPath, globalTokenData, abortMsg string, want partitionUpgradeExpectation) {
	t.Helper()
	srcDB, dstDB := newMockDBPair(t, func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
		if cmdName == "aggregate" {
			return mockCommandError(50, "TestAbort", abortMsg)
		}
		return bson.D{{Key: "ok", Value: 1}}
	}, nil)

	cfg := newBaseTestConfig(0)
	cfg.IncrementalStreamPartitions = 4
	r := NewClientLevelReplicator(srcDB, dstDB, cfg, newDiscardLogger())

	err := r.StartReplication(
		t.Context(),
		map[string]interface{}{"_data": globalTokenData},
		globalPath,
		&InitialMigrationState{Status: StatusCompleted},
		filepath.Join(tmpDir, "state.json"),
		config.DatabasePair{},
		true,
		nil,
		nil,
	)
	if err == nil || !strings.Contains(err.Error(), abortMsg) {
		t.Fatalf("expected simulated aggregate abort (%q), got: %v", abortMsg, err)
	}

	for i := 0; i < 4; i++ {
		partPath := GetPartitionResumeTokenPath(globalPath, i, 4)
		rt := mustReadResumeTokenFile(t, partPath)
		if rt.Data != want.data {
			t.Errorf("partition %d Data = %q, want %q", i, rt.Data, want.data)
		}
		if rt.Source != want.source {
			t.Errorf("partition %d Source = %q, want %q", i, rt.Source, want.source)
		}
		if want.zeroTime {
			if !rt.Timestamp.IsZero() {
				t.Errorf("partition %d Timestamp = %v, want zero", i, rt.Timestamp)
			}
		} else if !rt.Timestamp.Equal(want.timestamp) {
			t.Errorf("partition %d Timestamp = %v, want %v", i, rt.Timestamp, want.timestamp)
		}
	}

	adv, _, err := HasCDCAdvanced(globalPath)
	if err != nil {
		t.Fatalf("HasCDCAdvanced failed: %v", err)
	}
	if adv != want.advanced {
		t.Errorf("HasCDCAdvanced = %v, want %v", adv, want.advanced)
	}
}

func TestStartReplicationPartitionTransitionPreservesSourceAndAdvancement(t *testing.T) {
	t1 := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	tests := []struct {
		name  string
		setup func(t *testing.T, globalPath string)
		want  partitionUpgradeExpectation
	}{
		{
			name: "all initial_capture preserves initial_capture and zero timestamp",
			setup: func(t *testing.T, globalPath string) {
				for i := 0; i < 2; i++ {
					mustWriteResumeTokenFile(t, GetPartitionResumeTokenPath(globalPath, i, 2), ResumeToken{
						Data:        "tok-init-1",
						HashVersion: CurrentPartitioningHashVersion,
						Source:      ResumeTokenSourceInitialCapture,
					})
				}
			},
			want: partitionUpgradeExpectation{
				data:     "tok-init-1",
				source:   ResumeTokenSourceInitialCapture,
				zeroTime: true,
				advanced: false,
			},
		},
		{
			name: "mixed initial_capture and cdc_checkpoint preserves older watermark and sets cdc_checkpoint",
			setup: func(t *testing.T, globalPath string) {
				mustWriteResumeTokenFile(t, GetPartitionResumeTokenPath(globalPath, 0, 2), ResumeToken{
					Data:        "tok-init-older",
					HashVersion: CurrentPartitioningHashVersion,
					Source:      ResumeTokenSourceInitialCapture,
				})
				mustWriteResumeTokenFile(t, GetPartitionResumeTokenPath(globalPath, 1, 2), ResumeToken{
					Data:        "tok-cdc-newer",
					HashVersion: CurrentPartitioningHashVersion,
					Timestamp:   t2,
					Source:      ResumeTokenSourceCDCCheckpoint,
				})
			},
			want: partitionUpgradeExpectation{
				data:      "tok-init-older",
				source:    ResumeTokenSourceCDCCheckpoint,
				timestamp: time.Unix(0, 0).UTC(),
				advanced:  true,
			},
		},
		{
			name: "all cdc_checkpoint preserves oldest watermark and cdc_checkpoint source",
			setup: func(t *testing.T, globalPath string) {
				mustWriteResumeTokenFile(t, GetPartitionResumeTokenPath(globalPath, 0, 2), ResumeToken{
					Data:        "tok-cdc-oldest",
					HashVersion: CurrentPartitioningHashVersion,
					Timestamp:   t1,
					Source:      ResumeTokenSourceCDCCheckpoint,
				})
				mustWriteResumeTokenFile(t, GetPartitionResumeTokenPath(globalPath, 1, 2), ResumeToken{
					Data:        "tok-cdc-newer",
					HashVersion: CurrentPartitioningHashVersion,
					Timestamp:   t2,
					Source:      ResumeTokenSourceCDCCheckpoint,
				})
			},
			want: partitionUpgradeExpectation{
				data:      "tok-cdc-oldest",
				source:    ResumeTokenSourceCDCCheckpoint,
				timestamp: t1,
				advanced:  true,
			},
		},
		{
			name: "legacy untagged with real timestamps promotes to cdc_checkpoint",
			setup: func(t *testing.T, globalPath string) {
				mustWriteResumeTokenFile(t, GetPartitionResumeTokenPath(globalPath, 0, 2), ResumeToken{
					Data:        "tok-legacy-t1",
					HashVersion: CurrentPartitioningHashVersion,
					Timestamp:   t1,
				})
				mustWriteResumeTokenFile(t, GetPartitionResumeTokenPath(globalPath, 1, 2), ResumeToken{
					Data:        "tok-legacy-t2",
					HashVersion: CurrentPartitioningHashVersion,
					Timestamp:   t2,
				})
			},
			want: partitionUpgradeExpectation{
				data:      "tok-legacy-t1",
				source:    ResumeTokenSourceCDCCheckpoint,
				timestamp: t1,
				advanced:  true,
			},
		},
		{
			name: "legacy untagged with zero and epoch sentinel does not promote to cdc_checkpoint",
			setup: func(t *testing.T, globalPath string) {
				mustWriteResumeTokenFile(t, GetPartitionResumeTokenPath(globalPath, 0, 2), ResumeToken{
					Data:        "tok-legacy-zero",
					HashVersion: CurrentPartitioningHashVersion,
				})
				mustWriteResumeTokenFile(t, GetPartitionResumeTokenPath(globalPath, 1, 2), ResumeToken{
					Data:        "tok-legacy-epoch",
					HashVersion: CurrentPartitioningHashVersion,
					Timestamp:   time.Unix(0, 0).UTC(),
				})
			},
			want: partitionUpgradeExpectation{
				data:      "tok-legacy-zero",
				source:    "",
				timestamp: time.Unix(0, 0).UTC(),
				advanced:  false,
			},
		},
		{
			name: "legacy contiguous partition-N upgrade preserves initial_capture",
			setup: func(t *testing.T, globalPath string) {
				dir := filepath.Dir(globalPath)
				for i := 1; i <= 2; i++ {
					p := filepath.Join(dir, fmt.Sprintf("resumeToken-global-partition-%d.json", i))
					mustWriteResumeTokenFile(t, p, ResumeToken{
						Data:        "tok-contig-init",
						HashVersion: CurrentPartitioningHashVersion,
						Source:      ResumeTokenSourceInitialCapture,
					})
				}
			},
			want: partitionUpgradeExpectation{
				data:     "tok-contig-init",
				source:   ResumeTokenSourceInitialCapture,
				zeroTime: true,
				advanced: false,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tmpDir := t.TempDir()
			globalPath := filepath.Join(tmpDir, "resumeToken-global.json")
			tt.setup(t, globalPath)

			assertPartitionUpgradePreservesSource(t, tmpDir, globalPath, "legacy-global-token", "stop after checkpoint conversion", tt.want)
		})
	}
}

func TestStartReplicationLegacySingleToPartitionUpgradePreservesSource(t *testing.T) {
	realTS := time.Date(2026, 6, 2, 15, 45, 0, 0, time.UTC)

	tests := []struct {
		name        string
		globalToken ResumeToken
		want        partitionUpgradeExpectation
	}{
		{
			name: "initial_capture global token preserves initial_capture and zero timestamp",
			globalToken: ResumeToken{
				Data:   "tok-global-init",
				Source: ResumeTokenSourceInitialCapture,
			},
			want: partitionUpgradeExpectation{
				source:   ResumeTokenSourceInitialCapture,
				zeroTime: true,
				advanced: false,
			},
		},
		{
			name: "cdc_checkpoint global token preserves cdc_checkpoint and timestamp",
			globalToken: ResumeToken{
				Data:      "tok-global-cdc",
				Timestamp: realTS,
				Source:    ResumeTokenSourceCDCCheckpoint,
			},
			want: partitionUpgradeExpectation{
				source:    ResumeTokenSourceCDCCheckpoint,
				timestamp: realTS,
				advanced:  true,
			},
		},
		{
			name: "legacy untagged global token with real timestamp promotes to cdc_checkpoint",
			globalToken: ResumeToken{
				Data:      "tok-global-legacy-ts",
				Timestamp: realTS,
			},
			want: partitionUpgradeExpectation{
				source:    ResumeTokenSourceCDCCheckpoint,
				timestamp: realTS,
				advanced:  true,
			},
		},
		{
			name: "legacy untagged global token with zero timestamp preserves untagged zero state",
			globalToken: ResumeToken{
				Data: "tok-global-legacy-zero",
			},
			want: partitionUpgradeExpectation{
				source:   "",
				zeroTime: true,
				advanced: false,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tmpDir := t.TempDir()
			globalPath := filepath.Join(tmpDir, "resumeToken-global.json")
			mustWriteResumeTokenFile(t, globalPath, tt.globalToken)

			want := tt.want
			want.data = tt.globalToken.Data
			assertPartitionUpgradePreservesSource(t, tmpDir, globalPath, tt.globalToken.Data, "stop after legacy upgrade", want)
		})
	}
}

func seedStaleReplicationState(t *testing.T, h *testReplicatorHarness, initStatus string, cp *PartitionCheckpoint) (partPath string, staleToken bson.M, cpPath string) {
	t.Helper()
	partPath = GetPartitionResumeTokenPath(h.resumePath, 0, 1)
	staleToken = bson.M{"_data": "stale-tok"}
	if err := SaveResumeTokenWithSource(partPath, staleToken, ResumeTokenSourceCDCCheckpoint); err != nil {
		t.Fatalf("SaveResumeTokenWithSource(part) failed: %v", err)
	}
	if err := SaveResumeTokenWithSource(h.resumePath, staleToken, ResumeTokenSourceCDCCheckpoint); err != nil {
		t.Fatalf("SaveResumeTokenWithSource(global) failed: %v", err)
	}
	if err := SaveInitialMigrationState(h.initPath, initStatus, 0); err != nil {
		t.Fatalf("SaveInitialMigrationState failed: %v", err)
	}
	cpPath = GetPartitionCheckpointPath(h.migrator.CheckpointDir, "src", "items", 0, 1)
	if cp != nil {
		mustSavePartitionCheckpoint(t, cpPath, cp)
	}
	return partPath, staleToken, cpPath
}

func TestStartReplicationChangeStreamHistoryLostCDCOnlyFailsFast(t *testing.T) {
	cases := []struct {
		name      string
		code      int32
		codeName  string
		errMsg    string
		wantInErr string
	}{
		{
			name:      "ChangeStreamHistoryLost code name",
			code:      286,
			codeName:  "ChangeStreamHistoryLost",
			errMsg:    "resume token is no longer in the oplog",
			wantInErr: "ChangeStreamHistoryLost",
		},
		{
			name:      "Resume of change stream was not possible message",
			code:      136,
			codeName:  "UnknownError",
			errMsg:    "Resume of change stream was not possible. It may have been invalidated.",
			wantInErr: "Resume of change stream was not possible",
		},
		{
			name:      "structured MongoDB error code 286 without standard message",
			code:      286,
			codeName:  "",
			errMsg:    "oplog history unavailable",
			wantInErr: "oplog history unavailable",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var aggregateCalls atomic.Int32
			h := newTestReplicatorHarness(t, replHarnessOpts{
				srcHandler: func(*testReplicatorHarness) opMsgHandler {
					return func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
						if cmdName == "aggregate" {
							aggregateCalls.Add(1)
							return mockCommandError(tc.code, tc.codeName, tc.errMsg)
						}
						return bson.D{{Key: "ok", Value: 1}}
					}
				},
			})

			partPath, staleToken, cpPath := seedStaleReplicationState(t, h, StatusSkipped, &PartitionCheckpoint{
				Database: "src", Collection: "items", PartitionIndex: 0, TotalSplits: 1, Completed: true,
			})

			err := h.repl.StartReplication(
				t.Context(),
				staleToken,
				h.resumePath,
				&InitialMigrationState{Status: StatusSkipped},
				h.initPath,
				h.pair,
				true, // liveOnly (cdc-only)
				nil,
				h.migrator,
			)
			if err == nil {
				t.Fatal("expected error in cdc-only mode on ChangeStreamHistoryLost, got nil")
			}
			for _, want := range []string{"-mode=capture-resume-token", "-mode=backfill-only", tc.wantInErr} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q missing expected substring %q", err.Error(), want)
				}
			}
			if got := aggregateCalls.Load(); got != 1 {
				t.Errorf("aggregateCalls = %d, want 1 (must not recurse)", got)
			}
			assertFilesExist(t, partPath, h.resumePath, h.initPath, cpPath)
		})
	}
}

func TestStartReplicationChangeStreamHistoryLostBackfillAndCDCRecovery(t *testing.T) {
	scan := newScanCursorHandler("src", "items", []any{"doc_1", "doc_2"}, false, nil)
	var changeStreamCalls atomic.Int32
	var insertedDocs atomic.Int32

	h := newTestReplicatorHarness(t, replHarnessOpts{
		srcHandler: func(h *testReplicatorHarness) opMsgHandler {
			return func(ctx context.Context, cmdName string, cmd bson.Raw, docSeqLen int) bson.D {
				switch cmdName {
				case "aggregate":
					if changeStreamCalls.Add(1) == 1 {
						return mockCommandError(286, "ChangeStreamHistoryLost", "resume token is no longer in the oplog")
					}
					return changeStreamOpenResp("src")
				case "getMore":
					h.signalCDCReady()
					<-ctx.Done()
					return nil
				default:
					return scan(ctx, cmdName, cmd, docSeqLen)
				}
			}
		},
		dstHandler: func(_ context.Context, cmdName string, _ bson.Raw, docSeqLen int) bson.D {
			if cmdName == "insert" || cmdName == "update" {
				insertedDocs.Add(int32(docSeqLen))
				return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(docSeqLen)}}
			}
			return bson.D{{Key: "ok", Value: 1}}
		},
	})

	// Completed backfill checkpoint for "src" must be deleted so recovery re-runs backfill.
	partPath, staleToken, _ := seedStaleReplicationState(t, h, StatusCompleted, &PartitionCheckpoint{
		Database: "src", Collection: "items", PartitionIndex: 0, TotalSplits: 1,
		ApproximateDocsMigrated: 999, Completed: true,
	})

	// Sibling prefix-colliding checkpoint for "src-staging" must remain intact.
	stagingCPPath := GetPartitionCheckpointPath(h.migrator.CheckpointDir, "src-staging", "items", 0, 1)
	mustSavePartitionCheckpoint(t, stagingCPPath, &PartitionCheckpoint{
		Database: "src-staging", Collection: "items", PartitionIndex: 0, TotalSplits: 1, Completed: true,
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- h.repl.StartReplication(
			ctx,
			staleToken,
			h.resumePath,
			&InitialMigrationState{Status: StatusCompleted},
			h.initPath,
			h.pair,
			false, // backfill-and-cdc
			nil,
			h.migrator,
		)
	}()

	h.waitCDCReady(t, errCh)
	cancel()
	if err := waitErr(t, errCh, "StartReplication recovery"); err != nil {
		t.Fatalf("StartReplication recovery returned error: %v", err)
	}

	// 1st aggregate: stale token -> ChangeStreamHistoryLost; 2nd: fresh initial capture; 3rd: fresh CDC stream.
	if got := changeStreamCalls.Load(); got != 3 {
		t.Errorf("changeStreamCalls = %d, want 3", got)
	}
	if got := insertedDocs.Load(); got != 2 {
		t.Errorf("insertedDocs during recovery backfill = %d, want 2", got)
	}
	assertFilesExist(t, stagingCPPath)

	// Fresh resume token from CaptureAndSaveInitialResumeToken must have replaced stale-tok.
	rt := mustReadResumeTokenFile(t, partPath)
	if rt.Data == "stale-tok" || rt.Data == "" {
		t.Errorf("expected fresh resume token after recovery, got %q", rt.Data)
	}
}

func TestStartReplicationChangeStreamHistoryLostBackfillCleanupErrorAborts(t *testing.T) {
	var aggregateCalls atomic.Int32
	h := newTestReplicatorHarness(t, replHarnessOpts{
		srcHandler: func(*testReplicatorHarness) opMsgHandler {
			return func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
				if cmdName == "aggregate" {
					aggregateCalls.Add(1)
					return mockCommandError(286, "ChangeStreamHistoryLost", "resume token is no longer in the oplog")
				}
				return bson.D{{Key: "ok", Value: 1}}
			}
		},
	})

	partPath, staleToken, corruptCPPath := seedStaleReplicationState(t, h, StatusCompleted, nil)
	mustWriteFile(t, corruptCPPath, []byte("{corrupt-checkpoint:"))

	err := h.repl.StartReplication(
		t.Context(),
		staleToken,
		h.resumePath,
		&InitialMigrationState{Status: StatusCompleted},
		h.initPath,
		h.pair,
		false, // backfill-and-cdc
		nil,
		h.migrator,
	)
	if err == nil {
		t.Fatal("expected error when backfill checkpoint cleanup fails, got nil")
	}
	if !strings.Contains(err.Error(), "failed to delete backfill checkpoints") {
		t.Errorf("unexpected error message: %v", err)
	}
	if got := aggregateCalls.Load(); got != 1 {
		t.Errorf("aggregateCalls = %d, want 1 (must not recurse)", got)
	}
	assertFilesExist(t, partPath, h.resumePath, h.initPath, corruptCPPath)
}

func aggregateHasResumeAfter(cmd bson.Raw) bool {
	_, ok := extractAggregateResumeAfterData(cmd)
	return ok
}

func TestStartReplicationChangeStreamHistoryLostBoundedRecovery(t *testing.T) {
	scan := newScanCursorHandler("src", "items", []any{"doc_1", "doc_2"}, false, nil)
	var cdcOpenCalls atomic.Int32
	var captureCalls atomic.Int32
	var insertedDocs atomic.Int32

	h := newTestReplicatorHarness(t, replHarnessOpts{
		srcHandler: func(*testReplicatorHarness) opMsgHandler {
			return func(ctx context.Context, cmdName string, cmd bson.Raw, docSeqLen int) bson.D {
				if cmdName == "aggregate" {
					if aggregateHasResumeAfter(cmd) {
						cdcOpenCalls.Add(1)
						return mockCommandError(286, "ChangeStreamHistoryLost", "resume token is no longer in the oplog")
					}
					captureCalls.Add(1)
					return changeStreamOpenResp("src")
				}
				return scan(ctx, cmdName, cmd, docSeqLen)
			}
		},
		dstHandler: func(_ context.Context, cmdName string, _ bson.Raw, docSeqLen int) bson.D {
			if cmdName == "insert" || cmdName == "update" {
				insertedDocs.Add(int32(docSeqLen))
				return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(docSeqLen)}}
			}
			return bson.D{{Key: "ok", Value: 1}}
		},
	})

	partPath, staleToken, _ := seedStaleReplicationState(t, h, StatusCompleted, &PartitionCheckpoint{
		Database: "src", Collection: "items", PartitionIndex: 0, TotalSplits: 1,
		ApproximateDocsMigrated: 999, Completed: true,
	})

	err := h.repl.StartReplication(
		t.Context(),
		staleToken,
		h.resumePath,
		&InitialMigrationState{Status: StatusCompleted},
		h.initPath,
		h.pair,
		false, // backfill-and-cdc
		nil,
		h.migrator,
	)
	if err == nil {
		t.Fatal("expected bounded recovery error when ChangeStreamHistoryLost persists after reset, got nil")
	}
	var cmdErr mongo.CommandError
	if !errors.As(err, &cmdErr) || cmdErr.Code != 286 {
		t.Errorf("error = %v, want wrapped mongo.CommandError{Code: 286}", err)
	}
	if !strings.Contains(err.Error(), "after full backfill reset") {
		t.Errorf("error %q missing expected context about repeated history loss after full backfill reset", err.Error())
	}
	if got := cdcOpenCalls.Load(); got != 2 {
		t.Errorf("cdcOpenCalls = %d, want 2 (initial open + 1 post-reset retry, no infinite recursion)", got)
	}
	if got := captureCalls.Load(); got != 1 {
		t.Errorf("captureCalls = %d, want 1 (exactly one reset)", got)
	}
	if got := insertedDocs.Load(); got != 2 {
		t.Errorf("insertedDocs = %d, want 2 (exactly one recovery backfill)", got)
	}

	// Files persisted by the single recovery pass must remain intact after the second failure.
	assertFilesExist(t, partPath, h.resumePath, h.initPath)
	rt := mustReadResumeTokenFile(t, partPath)
	if rt.Data == "stale-tok" || rt.Data == "" {
		t.Errorf("expected fresh resume token from the first reset to remain on disk, got %q", rt.Data)
	}
}

func extractAggregateResumeAfterData(cmd bson.Raw) (string, bool) {
	pipelineVal, err := cmd.LookupErr("pipeline")
	if err != nil {
		return "", false
	}
	stage0, err := pipelineVal.Array().IndexErr(0)
	if err != nil {
		return "", false
	}
	csVal, err := stage0.Value().Document().LookupErr("$changeStream")
	if err != nil {
		return "", false
	}
	raVal, err := csVal.Document().LookupErr("resumeAfter")
	if err != nil {
		return "", false
	}
	data, ok := raVal.Document().Lookup("_data").StringValueOK()
	return data, ok
}

type dryRunReplHarness struct {
	*testReplicatorHarness
	colls             []config.CollectionConfig
	targetWrites      atomic.Int32
	sampleCalls       atomic.Int32
	changeStreamOpens atomic.Int32
	getMoreCalls      atomic.Int32
	aggregateErr      bson.D
	mu                sync.Mutex
	seenTokens        []string
}

func newDryRunReplHarness(t *testing.T, opts replHarnessOpts) *dryRunReplHarness {
	t.Helper()
	opts.dryRun = true
	partitions := max(1, opts.partitions)
	d := &dryRunReplHarness{
		colls: []config.CollectionConfig{{SourceCollection: "items", TargetCollection: "items"}},
	}
	opts.srcHandler = func(h *testReplicatorHarness) opMsgHandler {
		return func(ctx context.Context, cmdName string, cmd bson.Raw, _ int) bson.D {
			switch cmdName {
			case "count":
				return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(2)}}
			case "aggregate":
				if cmd.Lookup("aggregate").Type == bson.TypeString {
					d.sampleCalls.Add(1)
					return mockFirstBatchCursor("src.items", []bson.D{{{Key: "_id", Value: "doc_1"}}, {{Key: "_id", Value: "doc_2"}}})
				}
				d.changeStreamOpens.Add(1)
				if data, ok := extractAggregateResumeAfterData(cmd); ok {
					d.mu.Lock()
					d.seenTokens = append(d.seenTokens, data)
					d.mu.Unlock()
				}
				if d.aggregateErr != nil {
					return d.aggregateErr
				}
				return changeStreamOpenResp("src")
			case "getMore":
				if d.getMoreCalls.Add(1) >= int32(partitions) {
					h.signalCDCReady()
				}
				<-ctx.Done()
				return nil
			default:
				return bson.D{{Key: "ok", Value: 1}}
			}
		}
	}
	opts.dstHandler = func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
		switch cmdName {
		case "insert", "update", "delete", "findAndModify", "createIndexes":
			d.targetWrites.Add(1)
		}
		return bson.D{{Key: "ok", Value: 1}}
	}
	d.testReplicatorHarness = newTestReplicatorHarness(t, opts)
	t.Chdir(d.workDir)
	return d
}

func (d *dryRunReplHarness) runUntilCDCReady(t *testing.T, cdcOnly bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	errCh := make(chan error, 1)
	go func() {
		defer close(done)
		errCh <- d.migrator.startChangeStreamReplication(ctx, d.srcDB, d.dstDB, "src", "dst", d.colls, d.pair, 0, cdcOnly, d.incStats, d.bfStats)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	d.waitCDCReady(t, errCh)
	cancel()
	if err := waitErr(t, errCh, "startChangeStreamReplication"); err != nil {
		t.Fatalf("startChangeStreamReplication(dry-run) error = %v", err)
	}
}

func (d *dryRunReplHarness) targetWriteCount() int32 { return d.targetWrites.Load() }

func (d *dryRunReplHarness) seenResumeTokens() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.seenTokens...)
}

func TestStartChangeStreamReplicationDryRunEmptyDir(t *testing.T) {
	cases := []struct {
		name        string
		partitions  int
		cdcOnly     bool
		wantOpens   int32
		wantSamples int32
	}{
		{name: "cdc_only_1_partition", partitions: 1, cdcOnly: true, wantOpens: 2},
		{name: "cdc_only_4_partitions", partitions: 4, cdcOnly: true, wantOpens: 5},
		{name: "backfill_and_cdc_4_partitions", partitions: 4, cdcOnly: false, wantOpens: 5, wantSamples: 1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := newDryRunReplHarness(t, replHarnessOpts{partitions: tc.partitions})
			d.runUntilCDCReady(t, tc.cdcOnly)
			if got := d.targetWriteCount(); got != 0 {
				t.Errorf("targetWrites = %d, want 0 in dry-run", got)
			}
			if got := d.changeStreamOpens.Load(); got != tc.wantOpens {
				t.Errorf("changeStreamOpens = %d, want %d", got, tc.wantOpens)
			}
			if got := d.sampleCalls.Load(); got != tc.wantSamples {
				t.Errorf("sampleCalls = %d, want %d", got, tc.wantSamples)
			}
			assertDirUnchanged(t, d.workDir, map[string][]byte{})
		})
	}

	t.Run("backfill_and_cdc_index_only_sync_all_indexes", func(t *testing.T) {
		d := newDryRunReplHarness(t, replHarnessOpts{indexOnly: true, syncAllIndexes: true})
		if err := d.migrator.startChangeStreamReplication(t.Context(), d.srcDB, d.dstDB, "src", "dst", d.colls, d.pair, 0, false, d.incStats, d.bfStats); err != nil {
			t.Fatalf("startChangeStreamReplication(IndexOnly+SyncAllIndexes, dry-run) error = %v", err)
		}
		if got := d.targetWriteCount(); got != 0 {
			t.Errorf("targetWrites = %d, want 0 in dry-run", got)
		}
		assertDirUnchanged(t, d.workDir, map[string][]byte{})
	})
}

func TestStartChangeStreamReplicationDryRunPreservesDLQ(t *testing.T) {
	d := newDryRunReplHarness(t, replHarnessOpts{partitions: 1})
	mustSeedDLQFailed(t, "dlq-global.jsonl", "src", "items", "initial", "insert", "doc-1")
	want := snapshotDirBytes(t, d.workDir)

	d.runUntilCDCReady(t, false)
	if got := d.targetWriteCount(); got != 0 {
		t.Errorf("targetWrites = %d, want 0 in dry-run", got)
	}
	assertDirUnchanged(t, d.workDir, want)
}

func TestStartReplicationDryRunPreservesDiskState(t *testing.T) {
	t1 := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	upgradeCases := []struct {
		name      string
		seed      func(t *testing.T, d *dryRunReplHarness)
		wantToken string
	}{
		{
			name:      "partition_transition_2_to_4",
			wantToken: "tok-p0-oldest",
			seed: func(t *testing.T, d *dryRunReplHarness) {
				mustWriteResumeTokenFile(t, GetPartitionResumeTokenPath(d.resumePath, 0, 2), ResumeToken{
					Data: "tok-p0-oldest", HashVersion: CurrentPartitioningHashVersion, Timestamp: t1, Source: ResumeTokenSourceCDCCheckpoint,
				})
				mustWriteResumeTokenFile(t, GetPartitionResumeTokenPath(d.resumePath, 1, 2), ResumeToken{
					Data: "tok-p1-newer", HashVersion: CurrentPartitioningHashVersion, Timestamp: t2, Source: ResumeTokenSourceCDCCheckpoint,
				})
			},
		},
		{
			name:      "legacy_single_to_4_partitions",
			wantToken: "tok-legacy-global",
			seed: func(t *testing.T, d *dryRunReplHarness) {
				mustWriteResumeTokenFile(t, d.resumePath, ResumeToken{
					Data: "tok-legacy-global", Timestamp: t1, Source: ResumeTokenSourceCDCCheckpoint,
				})
			},
		},
	}

	for _, tc := range upgradeCases {
		t.Run(tc.name, func(t *testing.T) {
			d := newDryRunReplHarness(t, replHarnessOpts{partitions: 4})
			tc.seed(t, d)
			if err := SaveInitialMigrationState(d.initPath, StatusCompleted, 0); err != nil {
				t.Fatalf("SaveInitialMigrationState failed: %v", err)
			}
			want := snapshotDirBytes(t, d.workDir)

			d.runUntilCDCReady(t, true)
			gotTokens := d.seenResumeTokens()
			wantTokens := []string{tc.wantToken, tc.wantToken, tc.wantToken, tc.wantToken}
			if !slices.Equal(gotTokens, wantTokens) {
				t.Errorf("resumeAfter._data tokens = %v, want %v", gotTokens, wantTokens)
			}
			assertDirUnchanged(t, d.workDir, want)
		})
	}

	t.Run("corrupt_main_token_with_valid_backup", func(t *testing.T) {
		d := newDryRunReplHarness(t, replHarnessOpts{partitions: 2})
		p0 := GetPartitionResumeTokenPath(d.resumePath, 0, 2)
		p1 := GetPartitionResumeTokenPath(d.resumePath, 1, 2)
		mustWriteFile(t, p0, []byte("{corrupt-main-0"))
		mustWriteFile(t, p1, []byte("{corrupt-main-1"))
		mustWriteResumeTokenFile(t, p0+".1", ResumeToken{
			Data: "backup-p0", HashVersion: CurrentPartitioningHashVersion, Timestamp: t1, Source: ResumeTokenSourceCDCCheckpoint,
		})
		mustWriteResumeTokenFile(t, p1+".1", ResumeToken{
			Data: "backup-p1", HashVersion: CurrentPartitioningHashVersion, Timestamp: t2, Source: ResumeTokenSourceCDCCheckpoint,
		})
		if err := SaveInitialMigrationState(d.initPath, StatusCompleted, 0); err != nil {
			t.Fatalf("SaveInitialMigrationState failed: %v", err)
		}
		want := snapshotDirBytes(t, d.workDir)

		d.runUntilCDCReady(t, false)
		gotTokens := d.seenResumeTokens()
		if !slices.Contains(gotTokens, "backup-p0") || !slices.Contains(gotTokens, "backup-p1") {
			t.Errorf("expected both backup tokens to be used without rewriting disk, got seen=%v", gotTokens)
		}
		assertDirUnchanged(t, d.workDir, want)
	})

	t.Run("change_stream_history_lost_fails_fast_without_deletes", func(t *testing.T) {
		d := newDryRunReplHarness(t, replHarnessOpts{partitions: 1})
		d.aggregateErr = mockCommandError(286, "ChangeStreamHistoryLost", "resume token is no longer in the oplog")

		partPath := GetPartitionResumeTokenPath(d.resumePath, 0, 1)
		mustWriteResumeTokenFile(t, partPath, ResumeToken{
			Data: "stale-tok", HashVersion: CurrentPartitioningHashVersion, Timestamp: t1, Source: ResumeTokenSourceCDCCheckpoint,
		})
		mustWriteResumeTokenFile(t, d.resumePath, ResumeToken{
			Data: "stale-tok", Timestamp: t1, Source: ResumeTokenSourceCDCCheckpoint,
		})
		if err := SaveInitialMigrationState(d.initPath, StatusCompleted, 0); err != nil {
			t.Fatalf("SaveInitialMigrationState failed: %v", err)
		}
		cpPath := GetPartitionCheckpointPath(d.migrator.CheckpointDir, "src", "items", 0, 1)
		mustSavePartitionCheckpoint(t, cpPath, &PartitionCheckpoint{
			Database: "src", Collection: "items", PartitionIndex: 0, TotalSplits: 1, Completed: true,
		})
		want := snapshotDirBytes(t, d.workDir)

		err := d.migrator.startChangeStreamReplication(t.Context(), d.srcDB, d.dstDB, "src", "dst", d.colls, d.pair, 0, false, d.incStats, d.bfStats)
		if err == nil {
			t.Fatal("expected dry-run error on ChangeStreamHistoryLost, got nil")
		}
		if !strings.Contains(err.Error(), "change stream history lost in dry-run mode") {
			t.Errorf("error = %v, want substring %q", err, "change stream history lost in dry-run mode")
		}
		var cmdErr mongo.CommandError
		if !errors.As(err, &cmdErr) || cmdErr.Code != 286 {
			t.Errorf("error = %v, want wrapped mongo.CommandError{Code: 286}", err)
		}
		if got := d.changeStreamOpens.Load(); got != 1 {
			t.Errorf("aggregateCalls = %d, want 1 (must fail fast without recovery)", got)
		}
		assertDirUnchanged(t, d.workDir, want)
	})
}

func TestStartReplicationDryRunMissingStateDirDoesNotCreateIt(t *testing.T) {
	d := newDryRunReplHarness(t, replHarnessOpts{partitions: 2})
	stateDir := filepath.Join(d.workDir, DefaultStateDir)
	globalResumeTokenPath := filepath.Join(stateDir, "resumeToken-global.json")
	initStatePath := filepath.Join(stateDir, "initialMigrationState-global.json")

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	errCh := make(chan error, 1)
	go func() {
		defer close(done)
		errCh <- d.repl.StartReplication(ctx, nil, globalResumeTokenPath, nil, initStatePath, d.pair, true, nil, d.migrator)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	d.waitCDCReady(t, errCh)
	cancel()
	if err := waitErr(t, errCh, "StartReplication"); err != nil {
		t.Fatalf("StartReplication(dry-run, missing state dir) error = %v, want nil", err)
	}
	if _, err := os.Stat(stateDir); !os.IsNotExist(err) {
		t.Errorf("expected state dir %q not to be created in dry-run, stat err = %v", stateDir, err)
	}
	assertDirUnchanged(t, d.workDir, map[string][]byte{})
}
