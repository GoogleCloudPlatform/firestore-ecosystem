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
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

const CurrentPartitioningHashVersion = "v2-flat-2char-fnv"

const (
	// ResumeTokenSourceInitialCapture marks a token captured before CDC has
	// processed and checkpointed any change events.
	ResumeTokenSourceInitialCapture = "initial_capture"

	// ResumeTokenSourceCDCCheckpoint marks a token persisted after CDC has
	// processed and acknowledged change stream events.
	ResumeTokenSourceCDCCheckpoint = "cdc_checkpoint"
)

// ResumeToken represents a MongoDB change stream resume token
type ResumeToken struct {
	Data        string    `json:"_data"`
	HashVersion string    `json:"hash_version,omitempty"`
	Timestamp   time.Time `json:"timestamp,omitempty"`
	Source      string    `json:"source,omitempty"`
}

// GetResumeTokenPath returns the path for a resume token file
func GetResumeTokenPath(database, collection string) string {
	return fmt.Sprintf("resumeToken-%s-%s.json", database, collection)
}

// GetPartitionResumeTokenPath generates a path suffix for a specific stream partition.
// It adopts a self-documenting partition-N-of-M naming format (e.g., -partition-1-of-4.json)
// to ensure intentional scaling transitions are distinguishable from accidental checkpoint deletion.
func GetPartitionResumeTokenPath(basePath string, index int, totalPartitions int) string {
	suffix := fmt.Sprintf("-partition-%d-of-%d", index+1, totalPartitions)
	if strings.HasSuffix(basePath, ".json") {
		return fmt.Sprintf("%s%s.json", strings.TrimSuffix(basePath, ".json"), suffix)
	}
	return fmt.Sprintf("%s%s", basePath, suffix)
}

// IsPartitionResumeTokenPath checks if a file path belongs to a partitioned change stream checkpoint.
func IsPartitionResumeTokenPath(filePath string) bool {
	base := filepath.Base(filePath)
	return strings.Contains(base, "-partition-") || strings.Contains(base, "-partition")
}

// tryLoadToken attempts to load a resume token from a file
func tryLoadToken(filePath string) (interface{}, error) {
	// Check if file exists
	if _, err := os.Stat(filePath); os.IsNotExist(err) {
		return nil, fmt.Errorf("file does not exist: %s", filePath)
	}

	// Read file
	data, err := os.ReadFile(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to read resume token file: %w", err)
	}

	// Parse JSON
	var resumeToken ResumeToken
	if err := json.Unmarshal(data, &resumeToken); err != nil {
		return nil, fmt.Errorf("failed to parse resume token: %w", err)
	}

	// Enforce strict version boundaries for multi-partition change streams to prevent state skewing
	if IsPartitionResumeTokenPath(filePath) {
		if resumeToken.HashVersion != CurrentPartitioningHashVersion {
			return nil, fmt.Errorf("partitioning hash version mismatch for %s: got %q, want %q (rejecting checkpoint to prevent data inconsistencies)",
				filepath.Base(filePath), resumeToken.HashVersion, CurrentPartitioningHashVersion)
		}
	}

	// If the _data field is empty, return nil
	if resumeToken.Data == "" {
		return nil, nil
	}

	// Extract the actual value if it's a string representation of a map
	dataValue := resumeToken.Data
	if strings.HasPrefix(dataValue, "map[_data:") {
		// Extract the value after "map[_data:" and before the closing "]"
		start := len("map[_data:")
		end := strings.LastIndex(dataValue, "]")
		if end > start {
			dataValue = dataValue[start:end]
		}
	}

	// Return the token in the format expected by MongoDB
	tokenDoc := map[string]interface{}{
		"_data": dataValue,
	}
	return tokenDoc, nil
}

// LoadResumeToken loads a resume token from a file with fallback to versioned backups
func LoadResumeToken(filePath string) (interface{}, error) {
	return loadResumeToken(filePath, false)
}

// LoadResumeTokenReadOnly loads a resume token from a file with fallback to versioned backups
// without creating directories, creating empty files, or restoring backups on disk.
func LoadResumeTokenReadOnly(filePath string) (interface{}, error) {
	return loadResumeToken(filePath, true)
}

func loadResumeToken(filePath string, readOnly bool) (interface{}, error) {
	// Check if file exists
	if _, err := os.Stat(filePath); os.IsNotExist(err) {
		if readOnly {
			return nil, nil
		}
		// Create directory if it doesn't exist
		dir := filepath.Dir(filePath)
		if err := os.MkdirAll(dir, stateDirPerm); err != nil {
			return nil, fmt.Errorf("failed to create directory %s: %w", dir, err)
		}

		// Create empty resume token file
		if err := SaveResumeToken(filePath, nil); err != nil {
			return nil, err
		}

		return nil, nil
	}

	// Try to load the main token file
	token, err := tryLoadToken(filePath)
	if err == nil {
		return token, nil
	}

	// If the failure is due to a strict version mismatch, reject the token immediately without trying backups!
	if strings.Contains(err.Error(), "partitioning hash version mismatch") {
		fmt.Printf("Rejected checkpoint due to state mismatch: %v. Starting fresh.\n", err)
		return nil, nil
	}

	fmt.Printf("Failed to load resume token from main file: %v. Trying backups...\n", err)

	// Try versioned backups
	for i := 1; i <= 10; i++ {
		backupPath := fmt.Sprintf("%s.%d", filePath, i)
		token, err := tryLoadToken(backupPath)
		if err != nil {
			continue
		}

		fmt.Printf("Successfully loaded resume token from backup version %d\n", i)
		if readOnly {
			return token, nil
		}

		// Restore this backup as the main file
		if copyErr := copyFile(backupPath, filePath); copyErr != nil {
			fmt.Printf("Warning: Failed to restore backup as main token file: %v\n", copyErr)
		} else {
			fmt.Printf("Restored backup version %d as main resume token file\n", i)
		}

		return token, nil
	}

	// If all backups failed, return nil (start fresh)
	fmt.Printf("All resume token backups failed or don't exist. Starting fresh.\n")
	return nil, nil
}

// DeleteResumeToken deletes a resume token file and all its versioned backups
func DeleteResumeToken(filePath string) error {
	// Check if main file exists
	if _, err := os.Stat(filePath); os.IsNotExist(err) {
		// Main file doesn't exist, but we'll still try to delete backups
		fmt.Printf("Main resume token file %s doesn't exist, checking for backups\n", filePath)
	} else {
		// Delete the main file
		if err := os.Remove(filePath); err != nil {
			return fmt.Errorf("failed to delete resume token file: %w", err)
		}
		fmt.Printf("Deleted resume token file: %s\n", filePath)
	}

	// Delete all versioned backups
	for i := 1; i <= 10; i++ {
		backupPath := fmt.Sprintf("%s.%d", filePath, i)
		if _, err := os.Stat(backupPath); err == nil {
			if err := os.Remove(backupPath); err != nil {
				fmt.Printf("Warning: Failed to delete backup version %d: %v\n", i, err)
			} else {
				fmt.Printf("Deleted backup resume token file: %s\n", backupPath)
			}
		}
	}

	return nil
}

// SaveResumeToken saves a resume token to a file and maintains up to 10 backup versions
func SaveResumeToken(filePath string, token interface{}, timestamp ...time.Time) error {
	return SaveResumeTokenWithSource(filePath, token, "", timestamp...)
}

// SaveResumeTokenWithSource saves a resume token with optional source provenance metadata
// ("initial_capture", "cdc_checkpoint", or "") and maintains up to 10 backup versions.
func SaveResumeTokenWithSource(filePath string, token interface{}, source string, timestamp ...time.Time) error {
	dir := filepath.Dir(filePath)
	if err := os.MkdirAll(dir, stateDirPerm); err != nil {
		return fmt.Errorf("failed to create directory %s: %w", dir, err)
	}

	// Create backup of existing token file if it exists
	if _, err := os.Stat(filePath); err == nil {
		// Rotate existing backups (10 -> delete, 9 -> 10, 8 -> 9, etc.)
		// Delete the oldest backup (version 10) if it exists
		backupPath10 := filePath + ".10"
		os.Remove(backupPath10) // Ignore errors if file doesn't exist

		// Shift all other backups down
		for i := 9; i >= 1; i-- {
			oldPath := fmt.Sprintf("%s.%d", filePath, i)
			newPath := fmt.Sprintf("%s.%d", filePath, i+1)

			// If this backup exists, rename it
			if _, err := os.Stat(oldPath); err == nil {
				os.Rename(oldPath, newPath)
			}
		}

		// Create new backup (version 1) from current token
		backupPath1 := filePath + ".1"
		if err := copyFile(filePath, backupPath1); err != nil {
			return fmt.Errorf("failed to create backup of resume token: %w", err)
		}
	}

	// If token is nil, save an empty token
	if token == nil {
		var hashVersion string
		if IsPartitionResumeTokenPath(filePath) {
			hashVersion = CurrentPartitioningHashVersion
		}
		var ts time.Time
		if len(timestamp) > 0 {
			ts = timestamp[0]
		}
		resumeToken := ResumeToken{
			Data:        "",
			HashVersion: hashVersion,
			Timestamp:   ts,
			Source:      source,
		}
		data, err := json.MarshalIndent(resumeToken, "", "  ")
		if err != nil {
			return fmt.Errorf("failed to marshal resume token: %w", err)
		}
		return writeAtomic(filePath, data, 0644)
	}

	// Print the token type and value for debugging
	// fmt.Printf("SaveResumeToken token type: %T, value: %v\n", token, token)

	// Extract the _data field from the token
	var dataValue string

	// Handle different token types
	switch v := token.(type) {
	case map[string]interface{}: // This handles bson.M as well since it's a type alias for map[string]interface{}
		// If token is a map with _data field, extract it
		if data, ok := v["_data"]; ok {
			switch d := data.(type) {
			case string:
				// If _data is a string, use it directly
				dataValue = d
			case map[string]interface{}:
				// If _data is a nested map, check if it has an _data field
				if innerData, ok := d["_data"]; ok {
					dataValue = fmt.Sprintf("%v", innerData)
				} else {
					// Otherwise, convert the map to a string and parse it
					mapStr := fmt.Sprintf("%v", d)
					if strings.HasPrefix(mapStr, "map[_data:") {
						// Extract the value after "map[_data:" and before the closing "]"
						start := len("map[_data:")
						end := strings.LastIndex(mapStr, "]")
						if end > start {
							dataValue = mapStr[start:end]
						} else {
							dataValue = mapStr
						}
					} else {
						dataValue = mapStr
					}
				}
			default:
				// For any other type, convert to string and check if it's a map representation
				mapStr := fmt.Sprintf("%v", d)
				if strings.HasPrefix(mapStr, "map[_data:") {
					// Extract the value after "map[_data:" and before the closing "]"
					start := len("map[_data:")
					end := strings.LastIndex(mapStr, "]")
					if end > start {
						dataValue = mapStr[start:end]
					} else {
						dataValue = mapStr
					}
				} else {
					dataValue = mapStr
				}
			}
		} else {
			// If no _data field, convert the map to a string and check if it contains _data
			mapStr := fmt.Sprintf("%v", v)
			if strings.HasPrefix(mapStr, "map[_data:") {
				// Extract the value after "map[_data:" and before the closing "]"
				start := len("map[_data:")
				end := strings.LastIndex(mapStr, "]")
				if end > start {
					dataValue = mapStr[start:end]
				} else {
					dataValue = mapStr
				}
			} else {
				dataValue = mapStr
			}
		}
	case string:
		// If token is a string, try to parse it as JSON
		var tokenMap map[string]interface{}
		if err := json.Unmarshal([]byte(v), &tokenMap); err == nil {
			// If it has _data field, use that
			if data, ok := tokenMap["_data"]; ok {
				switch d := data.(type) {
				case string:
					dataValue = d
				default:
					dataValue = fmt.Sprintf("%v", d)
				}
			} else {
				// Otherwise use the original string
				dataValue = v
			}
		} else {
			// If it's not valid JSON, use the string directly
			dataValue = v
		}
	default:
		// For any other type, use the string representation
		dataValue = fmt.Sprintf("%v", v)
	}

	var hashVersion string
	if IsPartitionResumeTokenPath(filePath) {
		hashVersion = CurrentPartitioningHashVersion
	}

	var ts time.Time
	if len(timestamp) > 0 {
		ts = timestamp[0]
	}

	// Create resume token with the simplified structure and target hash version metadata
	resumeToken := ResumeToken{
		Data:        dataValue,
		HashVersion: hashVersion,
		Timestamp:   ts,
		Source:      source,
	}

	// Print the token structure for debugging
	// fmt.Printf("Final resumeToken structure: %+v\n", resumeToken)

	// Marshal to JSON
	data, err := json.MarshalIndent(resumeToken, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal resume token: %w", err)
	}

	// Write to file atomically
	if err := writeAtomic(filePath, data, 0644); err != nil {
		return fmt.Errorf("failed to write resume token file: %w", err)
	}

	return nil
}

// copyFile copies a file from src to dst
func copyFile(src, dst string) error {
	// Read source file
	data, err := os.ReadFile(src)
	if err != nil {
		return err
	}

	// Write to destination file
	return os.WriteFile(dst, data, 0644)
}

// PartitionCheckpointMap maps a total partition count (or -1 for current contiguous partitioned checkpoints)
// to a map of 0-based partition index to absolute file path.
type PartitionCheckpointMap map[int]map[int]string

// ScanPartitionCheckpoints scans a list of directory entries for partition checkpoints matching the base token path prefix.
func ScanPartitionCheckpoints(files []os.DirEntry, globalResumeTokenPath string) PartitionCheckpointMap {
	baseName := filepath.Base(globalResumeTokenPath)
	prefix := strings.TrimSuffix(baseName, ".json") + "-partition-"
	dir := filepath.Dir(globalResumeTokenPath)

	diskCheckpoints := make(PartitionCheckpointMap)

	for _, f := range files {
		if f.IsDir() || !strings.HasPrefix(f.Name(), prefix) || !strings.HasSuffix(f.Name(), ".json") {
			continue
		}

		rem := strings.TrimPrefix(f.Name(), prefix)
		rem = strings.TrimSuffix(rem, ".json") // Suffix string like "1-of-4" or current "1"

		parts := strings.Split(rem, "-of-")
		if len(parts) != 2 {
			// Support current contiguous partitioned checkpoint naming for backward-compatible one-time upgrade
			index, err := strconv.Atoi(rem)
			if err == nil {
				idx := index - 1
				if diskCheckpoints[-1] == nil {
					diskCheckpoints[-1] = make(map[int]string)
				}
				diskCheckpoints[-1][idx] = filepath.Join(dir, f.Name())
			}
			continue
		}

		index, err1 := strconv.Atoi(parts[0])
		total, err2 := strconv.Atoi(parts[1])
		if err1 != nil || err2 != nil {
			continue
		}

		idx := index - 1
		if diskCheckpoints[total] == nil {
			diskCheckpoints[total] = make(map[int]string)
		}
		diskCheckpoints[total][idx] = filepath.Join(dir, f.Name())
	}

	return diskCheckpoints
}

// ResolveActiveCheckpoints determines the active partition format, count, and paths from the scanned checkpoints.
func ResolveActiveCheckpoints(diskCheckpoints PartitionCheckpointMap) (historicalTotal int, existingPaths map[int]string, usingCurrentPartitionFormat bool) {
	// 1. Check if new N-of-M format checkpoints exist
	for total, paths := range diskCheckpoints {
		if total != -1 && len(paths) > 0 {
			if total > historicalTotal {
				historicalTotal = total
				existingPaths = paths
			}
		}
	}

	// 2. Fall back to current contiguous partitioned checkpoints (Total = -1) if no N-of-M files exist
	if historicalTotal == 0 && len(diskCheckpoints[-1]) > 0 {
		maxIdx := -1
		for idx := range diskCheckpoints[-1] {
			if idx > maxIdx {
				maxIdx = idx
			}
		}
		historicalTotal = maxIdx + 1
		existingPaths = diskCheckpoints[-1]
		usingCurrentPartitionFormat = true
	}

	return historicalTotal, existingPaths, usingCurrentPartitionFormat
}

func tryReadResumeTokenMetadata(filePath string) (ResumeToken, error) {
	data, err := os.ReadFile(filePath)
	if err != nil {
		return ResumeToken{}, fmt.Errorf("failed to read resume token file %s: %w", filepath.Base(filePath), err)
	}
	var rt ResumeToken
	if err := json.Unmarshal(data, &rt); err != nil {
		return ResumeToken{}, fmt.Errorf("failed to parse resume token file %s: %w", filepath.Base(filePath), err)
	}
	return rt, nil
}

// readResumeTokenMetadataReadOnly reads ResumeToken JSON read-only, falling back to .1..10
// backups without mutating disk. Returns (ResumeToken{}, false, nil) if filePath does not exist;
// returns (ResumeToken{}, true, err) if filePath exists but is unreadable/corrupt and no valid backup exists.
func readResumeTokenMetadataReadOnly(filePath string) (ResumeToken, bool, error) {
	if _, err := os.Stat(filePath); err != nil {
		if os.IsNotExist(err) {
			return ResumeToken{}, false, nil
		}
		return ResumeToken{}, true, fmt.Errorf("failed to stat resume token file %s: %w", filepath.Base(filePath), err)
	}

	rt, err := tryReadResumeTokenMetadata(filePath)
	if err == nil {
		return rt, true, nil
	}

	for i := 1; i <= 10; i++ {
		backupPath := fmt.Sprintf("%s.%d", filePath, i)
		if backupRT, backupErr := tryReadResumeTokenMetadata(backupPath); backupErr == nil {
			return backupRT, true, nil
		}
	}

	return ResumeToken{}, true, err
}

// checkResumeTokenAdvancement determines whether a single checkpoint proves CDC advancement.
// Non-empty Source is authoritative (cdc_checkpoint -> advanced, initial_capture -> not advanced,
// unrecognized -> fail-closed error); empty Source falls back to non-zero, non-Unix-epoch Timestamp.
func checkResumeTokenAdvancement(filePath string, rt ResumeToken) (bool, string, error) {
	base := filepath.Base(filePath)
	switch rt.Source {
	case ResumeTokenSourceCDCCheckpoint:
		if !rt.Timestamp.IsZero() && !rt.Timestamp.Equal(time.Unix(0, 0)) {
			return true, fmt.Sprintf("checkpoint %s has source=%s (timestamp %s)", base, rt.Source, rt.Timestamp.UTC().Format(time.RFC3339)), nil
		}
		return true, fmt.Sprintf("checkpoint %s has source=%s", base, rt.Source), nil
	case ResumeTokenSourceInitialCapture:
		return false, "", nil
	case "":
		if !rt.Timestamp.IsZero() && !rt.Timestamp.Equal(time.Unix(0, 0)) {
			return true, fmt.Sprintf("legacy checkpoint %s has non-zero timestamp %s", base, rt.Timestamp.UTC().Format(time.RFC3339)), nil
		}
		return false, "", nil
	default:
		return false, "", fmt.Errorf("unrecognized resume token source %q in %s", rt.Source, base)
	}
}

// isResumeTokenAdvanced reports whether rt reflects CDC advancement; unrecognized non-empty
// Source values fail closed as advanced so partition transitions do not downgrade unknown provenance.
func isResumeTokenAdvanced(rt ResumeToken) bool {
	adv, _, err := checkResumeTokenAdvancement("", rt)
	return adv || err != nil
}

// HasCDCAdvanced inspects active partition checkpoints and globalResumeTokenPath read-only and
// returns (advanced, reason, err). When advanced is true, reason names only the checkpoint
// basename and source/timestamp (never raw _data) and is empty when false. Blank paths or missing
// directories return (false, "", nil), Source is authoritative over Timestamp, and unrecoverable
// corruption or unrecognized Source fails closed unless another active checkpoint proves advancement.
func HasCDCAdvanced(globalResumeTokenPath string) (bool, string, error) {
	if strings.TrimSpace(globalResumeTokenPath) == "" {
		return false, "", nil
	}

	dir := filepath.Dir(globalResumeTokenPath)
	files, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return false, "", nil
		}
		return false, "", fmt.Errorf("failed to read checkpoint directory %s: %w", dir, err)
	}

	diskCheckpoints := ScanPartitionCheckpoints(files, globalResumeTokenPath)
	_, existingPaths, _ := ResolveActiveCheckpoints(diskCheckpoints)

	candidatePaths := make([]string, 0, len(existingPaths)+1)
	seen := make(map[string]struct{}, len(existingPaths)+1)
	if len(existingPaths) > 0 {
		indices := make([]int, 0, len(existingPaths))
		for idx := range existingPaths {
			indices = append(indices, idx)
		}
		sort.Ints(indices)
		for _, idx := range indices {
			path := existingPaths[idx]
			clean := filepath.Clean(path)
			if _, ok := seen[clean]; !ok {
				seen[clean] = struct{}{}
				candidatePaths = append(candidatePaths, path)
			}
		}
	}

	cleanGlobal := filepath.Clean(globalResumeTokenPath)
	if _, ok := seen[cleanGlobal]; !ok {
		candidatePaths = append(candidatePaths, globalResumeTokenPath)
	}

	var firstErr error
	for _, path := range candidatePaths {
		rt, exists, err := readResumeTokenMetadataReadOnly(path)
		if !exists {
			continue
		}
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		advanced, reason, err := checkResumeTokenAdvancement(path, rt)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if advanced {
			return true, reason, nil
		}
	}

	if firstErr != nil {
		return false, "", firstErr
	}
	return false, "", nil
}
