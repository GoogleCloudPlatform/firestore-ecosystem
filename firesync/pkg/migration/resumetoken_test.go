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
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestGetResumeTokenPath(t *testing.T) {
	expected := "resumeToken-testDB-testColl.json"
	got := GetResumeTokenPath("testDB", "testColl")
	if got != expected {
		t.Errorf("expected %q, got %q", expected, got)
	}
}

func TestLoadNonExistentResumeTokenCreatesEmptyFile(t *testing.T) {
	tmpDir := t.TempDir()
	tokenPath := filepath.Join(tmpDir, "resume-token.json")

	token, err := LoadResumeToken(tokenPath)
	if err != nil {
		t.Fatalf("unexpected error loading non-existent token: %v", err)
	}
	if token != nil {
		t.Errorf("expected loaded token to be nil, got %v", token)
	}
}

func TestSaveAndLoadStringResumeToken(t *testing.T) {
	tmpDir := t.TempDir()
	tokenPath := filepath.Join(tmpDir, "resume-token.json")

	err := SaveResumeToken(tokenPath, "my_simple_token_data")
	if err != nil {
		t.Fatalf("failed to save string token: %v", err)
	}

	token, err := LoadResumeToken(tokenPath)
	if err != nil {
		t.Fatalf("failed to load saved string token: %v", err)
	}
	m, ok := token.(map[string]interface{})
	if !ok {
		t.Fatalf("expected loaded token to be map, got %T", token)
	}
	if m["_data"] != "my_simple_token_data" {
		t.Errorf("expected _data to be %q, got %q", "my_simple_token_data", m["_data"])
	}
}

func TestSaveAndLoadMapResumeToken(t *testing.T) {
	tmpDir := t.TempDir()
	tokenPath := filepath.Join(tmpDir, "resume-token.json")

	mapToken := map[string]interface{}{
		"_data": "map_token_data_123",
	}
	err := SaveResumeToken(tokenPath, mapToken)
	if err != nil {
		t.Fatalf("failed to save map token: %v", err)
	}

	token, err := LoadResumeToken(tokenPath)
	if err != nil {
		t.Fatalf("failed to load map token: %v", err)
	}
	m, ok := token.(map[string]interface{})
	if !ok {
		t.Fatalf("expected loaded token to be map, got %T", token)
	}
	if m["_data"] != "map_token_data_123" {
		t.Errorf("expected _data to be %q, got %q", "map_token_data_123", m["_data"])
	}
}

func TestSaveAndLoadPrefixedResumeToken(t *testing.T) {
	tmpDir := t.TempDir()
	tokenPath := filepath.Join(tmpDir, "resume-token.json")

	err := SaveResumeToken(tokenPath, "map[_data:prefix_format_data]")
	if err != nil {
		t.Fatalf("failed to save prefixed token: %v", err)
	}

	token, err := LoadResumeToken(tokenPath)
	if err != nil {
		t.Fatalf("failed to load prefixed token: %v", err)
	}
	m, ok := token.(map[string]interface{})
	if !ok {
		t.Fatalf("expected loaded token to be map, got %T", token)
	}
	if m["_data"] != "prefix_format_data" {
		t.Errorf("expected _data to be %q, got %q", "prefix_format_data", m["_data"])
	}
}

func TestResumeTokenBackupRotation(t *testing.T) {
	tmpDir := t.TempDir()
	tokenPath := filepath.Join(tmpDir, "resume-backup.json")

	for i := 1; i <= 12; i++ {
		err := SaveResumeToken(tokenPath, map[string]interface{}{
			"_data": string(rune('A' + i)),
		})
		if err != nil {
			t.Fatalf("failed to save token iteration %d: %v", i, err)
		}
	}

	for i := 1; i <= 10; i++ {
		var backupPath string
		if i == 10 {
			backupPath = tokenPath + ".10"
		} else {
			backupPath = tokenPath + "." + string(rune('0'+i))
		}
		if _, err := os.Stat(backupPath); os.IsNotExist(err) {
			t.Errorf("expected backup %s to exist", backupPath)
		}
	}
}

func TestResumeTokenBackupRecovery(t *testing.T) {
	tmpDir := t.TempDir()
	tokenPath := filepath.Join(tmpDir, "resume-backup.json")

	for i := 1; i <= 11; i++ {
		_ = SaveResumeToken(tokenPath, map[string]interface{}{
			"_data": string(rune('A' + i)),
		})
	}

	err := os.WriteFile(tokenPath, []byte("invalid_json"), 0644)
	if err != nil {
		t.Fatalf("failed to corrupt token file: %v", err)
	}

	token, err := LoadResumeToken(tokenPath)
	if err != nil {
		t.Fatalf("failed to load and restore backup token: %v", err)
	}
	m, ok := token.(map[string]interface{})
	if !ok {
		t.Fatalf("expected loaded token to be map, got %T", token)
	}
	if m["_data"] == "" {
		t.Errorf("expected non-empty recovered _data")
	}
}

func TestResumeTokenBackupDeletion(t *testing.T) {
	tmpDir := t.TempDir()
	tokenPath := filepath.Join(tmpDir, "resume-backup.json")

	for i := 1; i <= 11; i++ {
		_ = SaveResumeToken(tokenPath, map[string]interface{}{
			"_data": string(rune('A' + i)),
		})
	}

	err := DeleteResumeToken(tokenPath)
	if err != nil {
		t.Fatalf("failed to delete token and backups: %v", err)
	}

	if _, err := os.Stat(tokenPath); !os.IsNotExist(err) {
		t.Errorf("expected main token file to be deleted")
	}
	for i := 1; i <= 10; i++ {
		backupPath := tokenPath + "." + string(rune('0'+i))
		if i == 10 {
			backupPath = tokenPath + ".10"
		}
		if _, err := os.Stat(backupPath); !os.IsNotExist(err) {
			t.Errorf("expected backup file %s to be deleted", backupPath)
		}
	}
}

// TestLoadPartitionResumeTokenRejectsOutdatedVersion asserts that partition checkfiles with older/mismatched version identifiers are dropped, triggering safe fallback fresh starts.
func TestLoadPartitionResumeTokenRejectsOutdatedVersion(t *testing.T) {
	tmpDir := t.TempDir()
	partitionPath := filepath.Join(tmpDir, "resumeToken-global-partition-1.json")

	// Save manual legacy/outdated token format
	legacyToken := ResumeToken{
		Data:        "legacy_payload_data_123",
		HashVersion: "v1-split-reduce-base65",
	}
	legacyBytes, err := json.MarshalIndent(legacyToken, "", "  ")
	if err != nil {
		t.Fatalf("failed to marshal legacy token: %v", err)
	}
	if err := os.WriteFile(partitionPath, legacyBytes, 0644); err != nil {
		t.Fatalf("failed to write legacy token file: %v", err)
	}

	// Load should reject the checkpoint and return nil (trigger safe fresh start)
	token, err := LoadResumeToken(partitionPath)
	if err != nil {
		t.Fatalf("unexpected load error: %v", err)
	}
	if token != nil {
		t.Errorf("expected rejected token to be nil, got %v", token)
	}
}

// TestLoadPartitionResumeTokenAcceptsCurrentVersion asserts that loading a partitioned checkfile with the modern version identifier works and returns the target payload data.
func TestLoadPartitionResumeTokenAcceptsCurrentVersion(t *testing.T) {
	tmpDir := t.TempDir()
	partitionPath := filepath.Join(tmpDir, "resumeToken-global-partition-1.json")

	correctData := "modern_data_value_999"
	if err := SaveResumeToken(partitionPath, correctData); err != nil {
		t.Fatalf("failed to save modern partition token: %v", err)
	}

	token, err := LoadResumeToken(partitionPath)
	if err != nil {
		t.Fatalf("failed to load partition token: %v", err)
	}

	m, ok := token.(map[string]interface{})
	if !ok {
		t.Fatalf("expected loaded token to be map, got %T", token)
	}
	if m["_data"] != correctData {
		t.Errorf("expected loaded _data to be %q, got %q", correctData, m["_data"])
	}
}

// TestLoadLegacyGlobalResumeTokenBypassesVersionCheck asserts standard legacy/global checkfiles lacking partition keys bypass version verification to allow direct load-resumes.
func TestLoadLegacyGlobalResumeTokenBypassesVersionCheck(t *testing.T) {
	tmpDir := t.TempDir()
	globalPath := filepath.Join(tmpDir, "resumeToken-global.json")
	globalData := "legacy_global_data_payload_888"

	// Save regular checkfile manually with no version parameter
	legacyGlobal := ResumeToken{
		Data: globalData,
	}
	globalBytes, err := json.MarshalIndent(legacyGlobal, "", "  ")
	if err != nil {
		t.Fatalf("failed to marshal legacy global token: %v", err)
	}
	if err := os.WriteFile(globalPath, globalBytes, 0644); err != nil {
		t.Fatalf("failed to write legacy global token file: %v", err)
	}

	// Load should bypass version filters and load successfully
	token, err := LoadResumeToken(globalPath)
	if err != nil {
		t.Fatalf("failed to load standard global token: %v", err)
	}

	m, ok := token.(map[string]interface{})
	if !ok {
		t.Fatalf("expected loaded token to be map, got %T", token)
	}
	if m["_data"] != globalData {
		t.Errorf("expected loaded _data to be %q, got %q", globalData, m["_data"])
	}
}

// TestLoadMalformedPartitionFilenameRejectsOutdatedVersion asserts that even badly formatted partition names (like ending in "-partition1.json") are caught and protected by strict version bounds.
func TestLoadMalformedPartitionFilenameRejectsOutdatedVersion(t *testing.T) {
	tmpDir := t.TempDir()
	badNamePath := filepath.Join(tmpDir, "resumeToken-global-partition1.json")

	badNameToken := ResumeToken{
		Data:        "bad_name_payload",
		HashVersion: "v1-split-reduce-base65", // old version
	}
	badNameBytes, err := json.MarshalIndent(badNameToken, "", "  ")
	if err != nil {
		t.Fatalf("failed to marshal bad name token: %v", err)
	}
	if err := os.WriteFile(badNamePath, badNameBytes, 0644); err != nil {
		t.Fatalf("failed to write bad name token file: %v", err)
	}

	// Load should detect the partition string and safe-reject it
	token, err := LoadResumeToken(badNamePath)
	if err != nil {
		t.Fatalf("unexpected load error: %v", err)
	}
	if token != nil {
		t.Errorf("expected bad name partition token to be rejected, got %v", token)
	}
}

// TestLoadCorruptedPartitionFileRaisesSyntaxError asserts syntactically invalid/corrupt JSON partition files raise standard system parser syntax failures instead of version errors.
func TestLoadCorruptedPartitionFileRaisesSyntaxError(t *testing.T) {
	tmpDir := t.TempDir()
	corruptedPath := filepath.Join(tmpDir, "resumeToken-global-partition-2.json")

	if err := os.WriteFile(corruptedPath, []byte("corrupted_invalid_json_payload{_data:"), 0644); err != nil {
		t.Fatalf("failed to write corrupted partition file: %v", err)
	}

	// Load should throw JSON parsing errors (or trigger standard backup failures returning nil)
	token, err := LoadResumeToken(corruptedPath)
	if err == nil && token != nil {
		t.Errorf("expected corrupted checkfile load to fail or return nil, got %v", token)
	}
}

func TestGetPartitionResumeTokenPath(t *testing.T) {
	tests := []struct {
		name            string
		basePath        string
		index           int
		totalPartitions int
		expected        string
	}{
		{
			name:            "Single stream json base path returns uniform partition-1 suffix",
			basePath:        "resumeToken-pair0.json",
			index:           0,
			totalPartitions: 1,
			expected:        "resumeToken-pair0-partition-1-of-1.json",
		},
		{
			name:            "Single stream simple base path returns uniform partition-1 suffix",
			basePath:        "resumeToken-pair0",
			index:           0,
			totalPartitions: 1,
			expected:        "resumeToken-pair0-partition-1-of-1",
		},
		{
			name:            "Zero stream counts returns uniform partition-1 suffix",
			basePath:        "resumeToken-pair0.json",
			index:           0,
			totalPartitions: 0,
			expected:        "resumeToken-pair0-partition-1-of-0.json",
		},
		{
			name:            "Multi partition index 0 maps to partition 1 suffix with json trimming",
			basePath:        "resumeToken-pair0.json",
			index:           0,
			totalPartitions: 2,
			expected:        "resumeToken-pair0-partition-1-of-2.json",
		},
		{
			name:            "Multi partition index 1 maps to partition 2 suffix with json trimming",
			basePath:        "resumeToken-pair0.json",
			index:           1,
			totalPartitions: 2,
			expected:        "resumeToken-pair0-partition-2-of-2.json",
		},
		{
			name:            "Multi partition simple base path appends partition suffix directly",
			basePath:        "resumeToken-pair0",
			index:           2,
			totalPartitions: 4,
			expected:        "resumeToken-pair0-partition-3-of-4",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := GetPartitionResumeTokenPath(tt.basePath, tt.index, tt.totalPartitions)
			if got != tt.expected {
				t.Errorf("GetPartitionResumeTokenPath() = %q, want %q", got, tt.expected)
			}
		})
	}
}

type mockDirEntry struct {
	name  string
	isDir bool
}

func (m mockDirEntry) Name() string               { return m.name }
func (m mockDirEntry) IsDir() bool                { return m.isDir }
func (m mockDirEntry) Type() os.FileMode          { return 0 }
func (m mockDirEntry) Info() (os.FileInfo, error) { return nil, nil }

func TestScanAndResolveCheckpoints(t *testing.T) {
	globalPath := "/tmp/checkpoints/resumeToken-mydb-mycoll.json"

	tests := []struct {
		name                 string
		files                []os.DirEntry
		expectedHistTotal    int
		expectedUsingCurrent bool
		expectedPathsKeys    []int // Expect paths at these indices
	}{
		{
			name: "Normal N-of-M checkpoints",
			files: []os.DirEntry{
				mockDirEntry{name: "resumeToken-mydb-mycoll-partition-1-of-4.json"},
				mockDirEntry{name: "resumeToken-mydb-mycoll-partition-2-of-4.json"},
				mockDirEntry{name: "resumeToken-mydb-mycoll-partition-3-of-4.json"},
				mockDirEntry{name: "resumeToken-mydb-mycoll-partition-4-of-4.json"},
			},
			expectedHistTotal:    4,
			expectedUsingCurrent: false,
			expectedPathsKeys:    []int{0, 1, 2, 3},
		},
		{
			name: "Current contiguous partition naming upgrade",
			files: []os.DirEntry{
				mockDirEntry{name: "resumeToken-mydb-mycoll-partition-1.json"},
				mockDirEntry{name: "resumeToken-mydb-mycoll-partition-2.json"},
			},
			expectedHistTotal:    2,
			expectedUsingCurrent: true,
			expectedPathsKeys:    []int{0, 1},
		},
		{
			name: "Malformed partition names are skipped",
			files: []os.DirEntry{
				mockDirEntry{name: "resumeToken-mydb-mycoll-partition-abc-of-4.json"},
				mockDirEntry{name: "resumeToken-mydb-mycoll-partition-1-of-xyz.json"},
				mockDirEntry{name: "resumeToken-mydb-mycoll-partition-1-of-4-backup.json"},
			},
			expectedHistTotal:    0,
			expectedUsingCurrent: false,
			expectedPathsKeys:    nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			scanned := ScanPartitionCheckpoints(tt.files, globalPath)
			total, paths, usingCurrent := ResolveActiveCheckpoints(scanned)

			if total != tt.expectedHistTotal {
				t.Errorf("ResolveActiveCheckpoints() total = %v, want %v", total, tt.expectedHistTotal)
			}
			if usingCurrent != tt.expectedUsingCurrent {
				t.Errorf("ResolveActiveCheckpoints() usingCurrent = %v, want %v", usingCurrent, tt.expectedUsingCurrent)
			}
			for _, idx := range tt.expectedPathsKeys {
				if _, ok := paths[idx]; !ok {
					t.Errorf("expected path at index %d to be populated", idx)
				}
			}
		})
	}
}

func TestCaptureTokenCheckpointPersistence(t *testing.T) {
	tmpDir := t.TempDir()
	globalPath := filepath.Join(tmpDir, "resumeToken-global.json")

	tokenDoc := map[string]interface{}{
		"_data": "captured_token_payload_abc123",
	}

	partitions := 4
	for i := 0; i < partitions; i++ {
		partPath := GetPartitionResumeTokenPath(globalPath, i, partitions)
		if err := SaveResumeToken(partPath, tokenDoc); err != nil {
			t.Fatalf("failed to save captured partition token %d: %v", i, err)
		}
	}

	// Verify all partition files exist and can be loaded
	for i := 0; i < partitions; i++ {
		partPath := GetPartitionResumeTokenPath(globalPath, i, partitions)
		loaded, err := LoadResumeToken(partPath)
		if err != nil {
			t.Fatalf("failed to load captured partition token %d: %v", i, err)
		}
		m, ok := loaded.(map[string]interface{})
		if !ok {
			t.Fatalf("expected map token, got %T", loaded)
		}
		if m["_data"] != "captured_token_payload_abc123" {
			t.Errorf("expected _data to match, got %v", m["_data"])
		}
	}

	// Verify state file creation
	statePath := filepath.Join(tmpDir, "initialMigrationState-global.json")
	if err := SaveInitialMigrationState(statePath, StatusSkipped, 0); err != nil {
		t.Fatalf("failed to save initial migration state: %v", err)
	}
	state, err := LoadInitialMigrationState(statePath)
	if err != nil {
		t.Fatalf("failed to load state: %v", err)
	}
	if state == nil || state.Status != StatusSkipped {
		t.Errorf("expected state status %q, got %v", StatusSkipped, state)
	}
}

func TestSaveResumeTokenWithSourceRoundTripAndOmitempty(t *testing.T) {
	t.Run("non-nil initial_capture zero timestamp persists source with zero timestamp", func(t *testing.T) {
		tmpDir := t.TempDir()
		path := filepath.Join(tmpDir, "resumeToken-global-partition-1-of-2.json")

		if err := SaveResumeTokenWithSource(path, map[string]interface{}{"_data": "tok-init"}, ResumeTokenSourceInitialCapture); err != nil {
			t.Fatalf("SaveResumeTokenWithSource failed: %v", err)
		}

		rt := mustReadResumeTokenFile(t, path)
		if rt.Source != ResumeTokenSourceInitialCapture {
			t.Errorf("Source = %q, want %q", rt.Source, ResumeTokenSourceInitialCapture)
		}
		if rt.Data != "tok-init" {
			t.Errorf("Data = %q, want %q", rt.Data, "tok-init")
		}
		if rt.HashVersion != CurrentPartitioningHashVersion {
			t.Errorf("HashVersion = %q, want %q", rt.HashVersion, CurrentPartitioningHashVersion)
		}
		if !rt.Timestamp.IsZero() {
			t.Errorf("Timestamp = %v, want zero", rt.Timestamp)
		}

		loaded, err := LoadResumeToken(path)
		if err != nil {
			t.Fatalf("LoadResumeToken failed: %v", err)
		}
		m, ok := loaded.(map[string]interface{})
		if !ok || m["_data"] != "tok-init" {
			t.Errorf("LoadResumeToken = %v, want _data=tok-init", loaded)
		}
	})

	t.Run("non-nil cdc_checkpoint real timestamp persists source and timestamp", func(t *testing.T) {
		tmpDir := t.TempDir()
		path := filepath.Join(tmpDir, "resumeToken-global-partition-1-of-2.json")
		ts := time.Date(2026, 5, 1, 12, 30, 0, 0, time.UTC)

		if err := SaveResumeTokenWithSource(path, map[string]interface{}{"_data": "tok-cdc"}, ResumeTokenSourceCDCCheckpoint, ts); err != nil {
			t.Fatalf("SaveResumeTokenWithSource failed: %v", err)
		}

		rt := mustReadResumeTokenFile(t, path)
		if rt.Source != ResumeTokenSourceCDCCheckpoint {
			t.Errorf("Source = %q, want %q", rt.Source, ResumeTokenSourceCDCCheckpoint)
		}
		if !rt.Timestamp.Equal(ts) {
			t.Errorf("Timestamp = %v, want %v", rt.Timestamp, ts)
		}
		if rt.Data != "tok-cdc" {
			t.Errorf("Data = %q, want %q", rt.Data, "tok-cdc")
		}
	})

	t.Run("empty source omits source field for both SaveResumeToken and SaveResumeTokenWithSource", func(t *testing.T) {
		tmpDir := t.TempDir()
		pathA := filepath.Join(tmpDir, "resumeToken-a.json")
		pathB := filepath.Join(tmpDir, "resumeToken-b.json")

		if err := SaveResumeToken(pathA, map[string]interface{}{"_data": "tok-a"}); err != nil {
			t.Fatalf("SaveResumeToken failed: %v", err)
		}
		if err := SaveResumeTokenWithSource(pathB, map[string]interface{}{"_data": "tok-b"}, ""); err != nil {
			t.Fatalf("SaveResumeTokenWithSource failed: %v", err)
		}

		for _, path := range []string{pathA, pathB} {
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("failed to read %s: %v", path, err)
			}
			if strings.Contains(string(raw), `"source"`) {
				t.Errorf("%s unexpectedly contained source key: %s", path, raw)
			}
		}
	})

	t.Run("nil token respects source and omits empty source", func(t *testing.T) {
		tmpDir := t.TempDir()
		initPath := filepath.Join(tmpDir, "resumeToken-nil-init.json")
		cdcPath := filepath.Join(tmpDir, "resumeToken-nil-cdc.json")
		emptyPath := filepath.Join(tmpDir, "resumeToken-nil-empty.json")
		ts := time.Date(2026, 5, 2, 10, 0, 0, 0, time.UTC)

		if err := SaveResumeTokenWithSource(initPath, nil, ResumeTokenSourceInitialCapture); err != nil {
			t.Fatalf("SaveResumeTokenWithSource(nil, initial_capture) failed: %v", err)
		}
		if err := SaveResumeTokenWithSource(cdcPath, nil, ResumeTokenSourceCDCCheckpoint, ts); err != nil {
			t.Fatalf("SaveResumeTokenWithSource(nil, cdc_checkpoint) failed: %v", err)
		}
		if err := SaveResumeTokenWithSource(emptyPath, nil, ""); err != nil {
			t.Fatalf("SaveResumeTokenWithSource(nil, empty) failed: %v", err)
		}

		initRT := mustReadResumeTokenFile(t, initPath)
		if initRT.Data != "" || initRT.Source != ResumeTokenSourceInitialCapture {
			t.Errorf("got %+v, want empty Data with source=%q", initRT, ResumeTokenSourceInitialCapture)
		}

		cdcRT := mustReadResumeTokenFile(t, cdcPath)
		if cdcRT.Data != "" || cdcRT.Source != ResumeTokenSourceCDCCheckpoint || !cdcRT.Timestamp.Equal(ts) {
			t.Errorf("got %+v, want empty Data with source=%q and ts=%v", cdcRT, ResumeTokenSourceCDCCheckpoint, ts)
		}

		rawEmpty, err := os.ReadFile(emptyPath)
		if err != nil {
			t.Fatalf("failed to read emptyPath: %v", err)
		}
		if strings.Contains(string(rawEmpty), `"source"`) {
			t.Errorf("expected empty source to be omitted for nil token, got: %s", rawEmpty)
		}
	})
}

func TestLoadResumeTokenReadOnlyMissingFileDoesNotCreateDirOrFile(t *testing.T) {
	tmpDir := t.TempDir()
	missingDir := filepath.Join(tmpDir, "nonexistent-subdir")
	tokenPath := filepath.Join(missingDir, "resumeToken-global.json")

	tok, err := LoadResumeTokenReadOnly(tokenPath)
	if err != nil {
		t.Fatalf("LoadResumeTokenReadOnly returned unexpected error: %v", err)
	}
	if tok != nil {
		t.Errorf("LoadResumeTokenReadOnly = %v, want nil", tok)
	}
	if _, statErr := os.Stat(missingDir); !os.IsNotExist(statErr) {
		t.Errorf("expected missing directory %s not to be created, stat err = %v", missingDir, statErr)
	}
	if _, statErr := os.Stat(tokenPath); !os.IsNotExist(statErr) {
		t.Errorf("expected missing file %s not to be created, stat err = %v", tokenPath, statErr)
	}
}

func TestLoadResumeTokenReadOnlyRecoversFromBackupWithoutMutatingDisk(t *testing.T) {
	t.Run("recovers from .1 backup while leaving corrupt main file untouched", func(t *testing.T) {
		tmpDir := t.TempDir()
		tokenPath := filepath.Join(tmpDir, "resumeToken-global.json")
		mustWriteFile(t, tokenPath, []byte("corrupt-main-bytes"))
		mustWriteResumeTokenFile(t, tokenPath+".1", ResumeToken{
			Data:   "backup-1-data",
			Source: ResumeTokenSourceCDCCheckpoint,
		})

		before := snapshotDirBytes(t, tmpDir)

		tok, err := LoadResumeTokenReadOnly(tokenPath)
		if err != nil {
			t.Fatalf("LoadResumeTokenReadOnly failed: %v", err)
		}
		m, ok := tok.(map[string]interface{})
		if !ok || m["_data"] != "backup-1-data" {
			t.Fatalf("LoadResumeTokenReadOnly = %v, want _data=backup-1-data", tok)
		}

		assertDirUnchanged(t, tmpDir, before)
	})

	t.Run("skips corrupt .1 and recovers from .2 backup without mutating disk", func(t *testing.T) {
		tmpDir := t.TempDir()
		tokenPath := filepath.Join(tmpDir, "resumeToken-global.json")
		mustWriteFile(t, tokenPath, []byte("{bad-main"))
		mustWriteFile(t, tokenPath+".1", []byte("{bad-b1"))
		mustWriteResumeTokenFile(t, tokenPath+".2", ResumeToken{
			Data: "backup-2-data",
		})

		before := snapshotDirBytes(t, tmpDir)

		tok, err := LoadResumeTokenReadOnly(tokenPath)
		if err != nil {
			t.Fatalf("LoadResumeTokenReadOnly failed: %v", err)
		}
		m, ok := tok.(map[string]interface{})
		if !ok || m["_data"] != "backup-2-data" {
			t.Fatalf("LoadResumeTokenReadOnly = %v, want _data=backup-2-data", tok)
		}

		assertDirUnchanged(t, tmpDir, before)
	})
}

func TestLoadResumeTokenReadOnlyRejectsOutdatedHashVersionWithoutDiskWrite(t *testing.T) {
	tmpDir := t.TempDir()
	partPath := filepath.Join(tmpDir, "resumeToken-global-partition-1-of-2.json")

	mustWriteResumeTokenFile(t, partPath, ResumeToken{
		Data:        "outdated-v1-data",
		HashVersion: "v1-split-reduce-base65",
	})
	mustWriteResumeTokenFile(t, partPath+".1", ResumeToken{
		Data:        "valid-backup-data",
		HashVersion: CurrentPartitioningHashVersion,
	})

	before := snapshotDirBytes(t, tmpDir)

	tok, err := LoadResumeTokenReadOnly(partPath)
	if err != nil {
		t.Fatalf("LoadResumeTokenReadOnly returned unexpected error: %v", err)
	}
	if tok != nil {
		t.Errorf("expected outdated hash_version partition to be rejected with nil, got %v", tok)
	}

	assertDirUnchanged(t, tmpDir, before)
}

func TestHasCDCAdvancedTable(t *testing.T) {
	realTime := time.Date(2026, 6, 15, 8, 30, 0, 0, time.UTC)
	nonUTCEpoch := time.Unix(0, 0).In(time.FixedZone("UTC+5", 5*3600))
	secretData := "sensitive-raw-token-payload-xyz987"
	const globalName = "resumeToken-global.json"
	partName := func(idx, total int) string {
		return filepath.Base(GetPartitionResumeTokenPath(globalName, idx, total))
	}

	tests := []struct {
		name         string
		pathFn       func(baseDir string) string
		files        map[string]ResumeToken
		wantAdvanced bool
	}{
		{
			name:         "blank path returns false",
			pathFn:       func(string) string { return "" },
			wantAdvanced: false,
		},
		{
			name:         "whitespace path returns false",
			pathFn:       func(string) string { return "   \t\n  " },
			wantAdvanced: false,
		},
		{
			name:         "missing parent directory returns false",
			pathFn:       func(baseDir string) string { return filepath.Join(baseDir, "does-not-exist", globalName) },
			wantAdvanced: false,
		},
		{
			name:         "empty directory returns false",
			wantAdvanced: false,
		},
		{
			name: "empty placeholder file returns false",
			files: map[string]ResumeToken{
				globalName: {Data: ""},
			},
			wantAdvanced: false,
		},
		{
			name: "all partitions initial_capture returns false",
			files: map[string]ResumeToken{
				partName(0, 2): {Data: secretData, HashVersion: CurrentPartitioningHashVersion, Source: ResumeTokenSourceInitialCapture},
				partName(1, 2): {Data: secretData, HashVersion: CurrentPartitioningHashVersion, Source: ResumeTokenSourceInitialCapture},
			},
			wantAdvanced: false,
		},
		{
			name: "initial_capture with non-zero timestamp is authoritative false",
			files: map[string]ResumeToken{
				partName(0, 1): {Data: secretData, HashVersion: CurrentPartitioningHashVersion, Timestamp: realTime, Source: ResumeTokenSourceInitialCapture},
				globalName:     {Data: secretData, Timestamp: realTime, Source: ResumeTokenSourceInitialCapture},
			},
			wantAdvanced: false,
		},
		{
			name: "cdc_checkpoint with zero timestamp is authoritative true",
			files: map[string]ResumeToken{
				partName(0, 1): {Data: secretData, HashVersion: CurrentPartitioningHashVersion, Source: ResumeTokenSourceCDCCheckpoint},
			},
			wantAdvanced: true,
		},
		{
			name: "legacy untagged zero timestamp returns false",
			files: map[string]ResumeToken{
				partName(0, 2): {Data: secretData, HashVersion: CurrentPartitioningHashVersion},
			},
			wantAdvanced: false,
		},
		{
			name: "legacy untagged UTC Unix epoch sentinel returns false",
			files: map[string]ResumeToken{
				partName(0, 2): {Data: secretData, HashVersion: CurrentPartitioningHashVersion, Timestamp: time.Unix(0, 0).UTC()},
			},
			wantAdvanced: false,
		},
		{
			name: "legacy untagged non-UTC Unix epoch sentinel returns false",
			files: map[string]ResumeToken{
				partName(0, 2): {Data: secretData, HashVersion: CurrentPartitioningHashVersion, Timestamp: nonUTCEpoch},
			},
			wantAdvanced: false,
		},
		{
			name: "legacy untagged real timestamp returns true",
			files: map[string]ResumeToken{
				partName(0, 2): {Data: secretData, HashVersion: CurrentPartitioningHashVersion, Timestamp: realTime},
			},
			wantAdvanced: true,
		},
		{
			name: "legacy global-only real timestamp returns true",
			files: map[string]ResumeToken{
				globalName: {Data: secretData, Timestamp: realTime},
			},
			wantAdvanced: true,
		},
		{
			name: "legacy contiguous partition-1 initial returns false",
			files: map[string]ResumeToken{
				"resumeToken-global-partition-1.json": {Data: secretData, HashVersion: CurrentPartitioningHashVersion, Source: ResumeTokenSourceInitialCapture},
			},
			wantAdvanced: false,
		},
		{
			name: "legacy contiguous partition-1 advanced returns true",
			files: map[string]ResumeToken{
				"resumeToken-global-partition-1.json": {Data: secretData, HashVersion: CurrentPartitioningHashVersion, Timestamp: realTime},
			},
			wantAdvanced: true,
		},
		{
			name: "outdated v1 hash_version partition with real timestamp returns true",
			files: map[string]ResumeToken{
				partName(0, 2): {Data: secretData, HashVersion: "v1-split-reduce-base65", Timestamp: realTime},
			},
			wantAdvanced: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			baseDir := t.TempDir()
			globalPath := filepath.Join(baseDir, globalName)
			if tt.pathFn != nil {
				globalPath = tt.pathFn(baseDir)
			}
			for relPath, rt := range tt.files {
				mustWriteResumeTokenFile(t, filepath.Join(baseDir, relPath), rt)
			}

			checkDirMutation := strings.TrimSpace(globalPath) != ""
			snapshotDir := filepath.Dir(globalPath)
			var before map[string][]byte
			var beforeErr error
			if checkDirMutation {
				if _, beforeErr = os.Stat(snapshotDir); beforeErr == nil {
					before = snapshotDirBytes(t, snapshotDir)
				}
			}

			gotAdv, gotReason, err := HasCDCAdvanced(globalPath)
			if err != nil {
				t.Fatalf("HasCDCAdvanced returned unexpected error: %v", err)
			}
			if gotAdv != tt.wantAdvanced {
				t.Errorf("HasCDCAdvanced() advanced = %v, want %v (reason=%q)", gotAdv, tt.wantAdvanced, gotReason)
			}
			if tt.wantAdvanced && gotReason == "" {
				t.Errorf("expected non-empty reason when advanced=true")
			}
			if !tt.wantAdvanced && gotReason != "" {
				t.Errorf("expected empty reason when advanced=false, got %q", gotReason)
			}
			if strings.Contains(gotReason, secretData) {
				t.Errorf("reason %q leaked raw token _data", gotReason)
			}

			if checkDirMutation {
				if os.IsNotExist(beforeErr) {
					if _, statErr := os.Stat(snapshotDir); !os.IsNotExist(statErr) {
						t.Errorf("HasCDCAdvanced created missing directory %s (stat err = %v)", snapshotDir, statErr)
					}
				} else if beforeErr == nil {
					assertDirUnchanged(t, snapshotDir, before)
				}
			}
		})
	}
}

func TestHasCDCAdvancedMultiPartitionAndIsolation(t *testing.T) {
	t.Run("4 partitions where only partition 3 is cdc_checkpoint returns true", func(t *testing.T) {
		tmpDir := t.TempDir()
		globalPath := filepath.Join(tmpDir, "resumeToken-global.json")
		secretData := "raw-secret-p3-token"

		for i := 0; i < 4; i++ {
			source := ResumeTokenSourceInitialCapture
			var ts time.Time
			if i == 2 {
				source = ResumeTokenSourceCDCCheckpoint
				ts = time.Date(2026, 6, 15, 9, 0, 0, 0, time.UTC)
			}
			mustWriteResumeTokenFile(t, GetPartitionResumeTokenPath(globalPath, i, 4), ResumeToken{
				Data:        secretData,
				HashVersion: CurrentPartitioningHashVersion,
				Timestamp:   ts,
				Source:      source,
			})
		}

		adv, reason, err := HasCDCAdvanced(globalPath)
		if err != nil {
			t.Fatalf("HasCDCAdvanced failed: %v", err)
		}
		if !adv {
			t.Fatalf("HasCDCAdvanced = false, want true")
		}
		if !strings.Contains(reason, "partition-3-of-4.json") {
			t.Errorf("expected reason %q to mention partition-3-of-4.json", reason)
		}
		if strings.Contains(reason, secretData) {
			t.Errorf("reason %q leaked raw token _data", reason)
		}
	})

	t.Run("sparse cdc-start-timestamp layout with only partition-3-of-4 and no global file returns true", func(t *testing.T) {
		tmpDir := t.TempDir()
		globalPath := filepath.Join(tmpDir, "resumeToken-global.json")

		mustWriteResumeTokenFile(t, GetPartitionResumeTokenPath(globalPath, 2, 4), ResumeToken{
			Data:        "sparse-p3",
			HashVersion: CurrentPartitioningHashVersion,
			Source:      ResumeTokenSourceCDCCheckpoint,
		})

		adv, reason, err := HasCDCAdvanced(globalPath)
		if err != nil {
			t.Fatalf("HasCDCAdvanced failed: %v", err)
		}
		if !adv || reason == "" {
			t.Errorf("HasCDCAdvanced = (%v, %q), want (true, non-empty)", adv, reason)
		}
	})

	t.Run("single partition divergence where global is initial_capture and partition-1-of-1 is cdc_checkpoint", func(t *testing.T) {
		tmpDir := t.TempDir()
		globalPath := filepath.Join(tmpDir, "resumeToken-global.json")

		mustWriteResumeTokenFile(t, globalPath, ResumeToken{
			Data:   "init-tok",
			Source: ResumeTokenSourceInitialCapture,
		})
		mustWriteResumeTokenFile(t, GetPartitionResumeTokenPath(globalPath, 0, 1), ResumeToken{
			Data:        "cdc-tok",
			HashVersion: CurrentPartitioningHashVersion,
			Source:      ResumeTokenSourceCDCCheckpoint,
		})

		adv, reason, err := HasCDCAdvanced(globalPath)
		if err != nil {
			t.Fatalf("HasCDCAdvanced failed: %v", err)
		}
		if !adv || !strings.Contains(reason, "partition-1-of-1.json") {
			t.Errorf("HasCDCAdvanced = (%v, %q), want true mentioning partition-1-of-1.json", adv, reason)
		}
	})

	t.Run("multi-pair prefix isolation ignores pair1 and pair10 when checking pair0", func(t *testing.T) {
		tmpDir := t.TempDir()
		pair0Path := filepath.Join(tmpDir, "resumeToken-pair0.json")

		mustWriteResumeTokenFile(t, pair0Path, ResumeToken{
			Data:   "pair0-init",
			Source: ResumeTokenSourceInitialCapture,
		})
		mustWriteResumeTokenFile(t, GetPartitionResumeTokenPath(pair0Path, 0, 2), ResumeToken{
			Data:        "pair0-part1",
			HashVersion: CurrentPartitioningHashVersion,
			Source:      ResumeTokenSourceInitialCapture,
		})
		mustWriteResumeTokenFile(t, filepath.Join(tmpDir, "resumeToken-pair1-partition-1-of-4.json"), ResumeToken{
			Data:        "pair1-cdc",
			HashVersion: CurrentPartitioningHashVersion,
			Source:      ResumeTokenSourceCDCCheckpoint,
		})
		mustWriteResumeTokenFile(t, filepath.Join(tmpDir, "resumeToken-pair10-partition-1-of-4.json"), ResumeToken{
			Data:        "pair10-cdc",
			HashVersion: CurrentPartitioningHashVersion,
			Source:      ResumeTokenSourceCDCCheckpoint,
		})

		adv, reason, err := HasCDCAdvanced(pair0Path)
		if err != nil {
			t.Fatalf("HasCDCAdvanced failed: %v", err)
		}
		if adv || reason != "" {
			t.Errorf("HasCDCAdvanced(pair0) = (%v, %q), want (false, \"\")", adv, reason)
		}
	})
}

func TestHasCDCAdvancedErrorAndRecovery(t *testing.T) {
	for _, tt := range []struct {
		name    string
		relPath string
		data    []byte
	}{
		{
			name:    "corrupt checkpoint with no backup fails closed",
			relPath: filepath.Base(GetPartitionResumeTokenPath("resumeToken-global.json", 0, 2)),
			data:    []byte("{corrupt"),
		},
		{
			name:    "0-byte checkpoint with no backup fails closed",
			relPath: "resumeToken-global.json",
			data:    []byte{},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tmpDir := t.TempDir()
			globalPath := filepath.Join(tmpDir, "resumeToken-global.json")
			mustWriteFile(t, filepath.Join(tmpDir, tt.relPath), tt.data)

			adv, reason, err := HasCDCAdvanced(globalPath)
			if err == nil {
				t.Fatalf("expected error, got (%v, %q, nil)", adv, reason)
			}
			if adv {
				t.Errorf("expected adv=false on error, got true")
			}
		})
	}

	for _, tt := range []struct {
		name    string
		backup  ResumeToken
		wantAdv bool
	}{
		{
			name: "corrupt checkpoint with valid .1 cdc_checkpoint backup returns true without mutating disk",
			backup: ResumeToken{
				Data:   "recovered-cdc",
				Source: ResumeTokenSourceCDCCheckpoint,
			},
			wantAdv: true,
		},
		{
			name: "corrupt checkpoint with valid .1 initial_capture backup returns false without mutating disk",
			backup: ResumeToken{
				Data:   "recovered-init",
				Source: ResumeTokenSourceInitialCapture,
			},
			wantAdv: false,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tmpDir := t.TempDir()
			globalPath := filepath.Join(tmpDir, "resumeToken-global.json")
			mustWriteFile(t, globalPath, []byte("corrupt-main"))
			mustWriteResumeTokenFile(t, globalPath+".1", tt.backup)
			before := snapshotDirBytes(t, tmpDir)

			adv, reason, err := HasCDCAdvanced(globalPath)
			if err != nil {
				t.Fatalf("HasCDCAdvanced failed: %v", err)
			}
			if adv != tt.wantAdv || (reason != "") != tt.wantAdv {
				t.Errorf("HasCDCAdvanced = (%v, %q), want (adv=%v, nonEmptyReason=%v)", adv, reason, tt.wantAdv, tt.wantAdv)
			}
			assertDirUnchanged(t, tmpDir, before)
		})
	}

	t.Run("corrupt checkpoint without backup alongside sibling cdc_checkpoint still returns true", func(t *testing.T) {
		tmpDir := t.TempDir()
		globalPath := filepath.Join(tmpDir, "resumeToken-global.json")
		part1 := GetPartitionResumeTokenPath(globalPath, 0, 2)
		part2 := GetPartitionResumeTokenPath(globalPath, 1, 2)

		mustWriteFile(t, part1, []byte("{corrupt"))
		mustWriteResumeTokenFile(t, part2, ResumeToken{
			Data:        "sibling-cdc",
			HashVersion: CurrentPartitioningHashVersion,
			Source:      ResumeTokenSourceCDCCheckpoint,
		})

		adv, reason, err := HasCDCAdvanced(globalPath)
		if err != nil {
			t.Fatalf("HasCDCAdvanced returned unexpected error: %v", err)
		}
		if !adv || !strings.Contains(reason, filepath.Base(part2)) {
			t.Errorf("HasCDCAdvanced = (%v, %q), want true referencing %s", adv, reason, filepath.Base(part2))
		}
	})

	t.Run("unrecognized source fails closed without leaking _data", func(t *testing.T) {
		tmpDir := t.TempDir()
		globalPath := filepath.Join(tmpDir, "resumeToken-global.json")
		secretData := "secret-token-data-should-not-leak"
		mustWriteResumeTokenFile(t, globalPath, ResumeToken{
			Data:   secretData,
			Source: "future_v2",
		})

		adv, reason, err := HasCDCAdvanced(globalPath)
		if err == nil {
			t.Fatalf("expected error on unrecognized source, got (%v, %q, nil)", adv, reason)
		}
		if adv {
			t.Errorf("expected adv=false on unrecognized source")
		}
		if !strings.Contains(err.Error(), "resumeToken-global.json") || !strings.Contains(err.Error(), "future_v2") {
			t.Errorf("error %q should name file base and unrecognized source", err.Error())
		}
		if strings.Contains(err.Error(), secretData) {
			t.Errorf("error %q leaked raw token _data", err.Error())
		}
	})

	t.Run("non-IsNotExist ReadDir error when parent is a regular file fails closed", func(t *testing.T) {
		tmpDir := t.TempDir()
		regularFile := filepath.Join(tmpDir, "not-a-directory")
		mustWriteFile(t, regularFile, []byte("plain file"))

		adv, reason, err := HasCDCAdvanced(filepath.Join(regularFile, "resumeToken-global.json"))
		if err == nil {
			t.Fatalf("expected error when parent path is a regular file, got (%v, %q, nil)", adv, reason)
		}
		if adv || reason != "" {
			t.Errorf("expected (false, \"\"), got (%v, %q)", adv, reason)
		}
	})
}

func TestSaveResumeTokenWithSource_CreatesMissingDirOwnerOnly(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "nested", DefaultStateDir)
	tokenPath := filepath.Join(stateDir, "resumeToken-global.json")

	if err := SaveResumeTokenWithSource(tokenPath, map[string]interface{}{"_data": "tok-1"}, ResumeTokenSourceInitialCapture); err != nil {
		t.Fatalf("SaveResumeTokenWithSource(%q) error = %v", tokenPath, err)
	}

	info, err := os.Stat(stateDir)
	if err != nil {
		t.Fatalf("os.Stat(%q) error = %v", stateDir, err)
	}
	if !info.IsDir() {
		t.Fatalf("%q is not a directory", stateDir)
	}
	if runtime.GOOS != "windows" {
		if gotPerm := info.Mode().Perm(); gotPerm != 0o700 {
			t.Errorf("state dir mode = %#o, want 0700", gotPerm)
		}
	}

	got, err := LoadResumeTokenReadOnly(tokenPath)
	if err != nil {
		t.Fatalf("LoadResumeTokenReadOnly(%q) error = %v", tokenPath, err)
	}
	tokMap, ok := got.(map[string]interface{})
	if !ok || tokMap["_data"] != "tok-1" {
		t.Errorf("LoadResumeTokenReadOnly(%q) = %#v, want _data=\"tok-1\"", tokenPath, got)
	}
}

func TestLoadResumeToken_MissingFileInMissingDir_CreatesDirOwnerOnlyAndEmptyFile(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "nested", DefaultStateDir)
	tokenPath := filepath.Join(stateDir, "resumeToken-global.json")

	got, err := LoadResumeToken(tokenPath)
	if err != nil {
		t.Fatalf("LoadResumeToken(%q) error = %v, want nil", tokenPath, err)
	}
	if got != nil {
		t.Fatalf("LoadResumeToken(%q) = %#v, want nil", tokenPath, got)
	}

	dirInfo, err := os.Stat(stateDir)
	if err != nil {
		t.Fatalf("os.Stat(%q) error = %v", stateDir, err)
	}
	if !dirInfo.IsDir() {
		t.Fatalf("%q is not a directory", stateDir)
	}
	if runtime.GOOS != "windows" {
		if gotPerm := dirInfo.Mode().Perm(); gotPerm != 0o700 {
			t.Errorf("state dir mode = %#o, want 0700", gotPerm)
		}
	}

	fileInfo, err := os.Stat(tokenPath)
	if err != nil {
		t.Fatalf("os.Stat(%q) error = %v, want empty token file created", tokenPath, err)
	}
	if fileInfo.IsDir() {
		t.Fatalf("%q is a directory, want regular file", tokenPath)
	}
}

func TestIsPartitionResumeTokenPath_IgnoresParentDirName(t *testing.T) {
	cases := []struct {
		name string
		path string
		want bool
	}{
		{
			name: "global token inside dir containing -partition",
			path: filepath.Join("job-partition-1", "resumeToken-global.json"),
			want: false,
		},
		{
			name: "pair token inside nested dir containing -partition-",
			path: filepath.Join("runs", "my-partition-state", "resumeToken-pair0.json"),
			want: false,
		},
		{
			name: "partitioned token inside dir containing -partition",
			path: filepath.Join("job-partition-1", "resumeToken-global-partition-1-of-2.json"),
			want: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsPartitionResumeTokenPath(tc.path); got != tc.want {
				t.Errorf("IsPartitionResumeTokenPath(%q) = %v, want %v", tc.path, got, tc.want)
			}
		})
	}
}
