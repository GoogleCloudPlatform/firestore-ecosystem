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
	"strconv"
	"strings"
	"time"
)

const (
	// CurrentPartitioningHashVersion identifies the supported hash partitioning scheme
	// for consolidated change stream resume tokens.
	CurrentPartitioningHashVersion = "v2-flat-2char-fnv"

	// ResumeTokenSourceInitialCapture marks a token captured before CDC has processed
	// and checkpointed any change events.
	ResumeTokenSourceInitialCapture = "initial_capture"

	// ResumeTokenSourceCDCCheckpoint marks a token persisted after CDC has processed
	// and acknowledged change stream events.
	ResumeTokenSourceCDCCheckpoint = "cdc_checkpoint"

	// DefaultRetainedCheckpointGens bounds how many consolidated checkpoint generations
	// are kept inside a pair's active epoch directory after a successful commit.
	DefaultRetainedCheckpointGens = 10

	checkpointFilePrefix = "cdc-checkpoints-"
	checkpointFileSuffix = ".json"
)

// PartitionResumeToken stores the change stream resume token and origin metadata for
// a single partition within a database pair.
type PartitionResumeToken struct {
	PartitionIndex int       `json:"partitionIndex"`
	Data           string    `json:"_data"`
	Timestamp      time.Time `json:"timestamp,omitempty"`
	Source         string    `json:"source"`
}

// CDCCheckpointSet stores a generation-versioned consolidated CDC checkpoint across
// all partitions of a database pair.
type CDCCheckpointSet struct {
	Generation      int                    `json:"generation"`
	HashVersion     string                 `json:"hashVersion"`
	TotalPartitions int                    `json:"totalPartitions"`
	UpdatedAt       time.Time              `json:"updatedAt,omitempty"`
	Partitions      []PartitionResumeToken `json:"partitions"`
}

// CheckpointPath returns the consolidated CDC checkpoint file path for pairIndex,
// epoch, and gen without creating directories or modifying disk.
func (s *StateStore) CheckpointPath(pairIndex, epoch, gen int) (string, error) {
	if s == nil {
		return "", ErrStoreClosed
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.closed {
		return "", ErrStoreClosed
	}
	if pairIndex < 0 {
		return "", fmt.Errorf("invalid pair index %d: must be >= 0", pairIndex)
	}
	if epoch < 1 {
		return "", fmt.Errorf("invalid epoch %d: must be >= 1", epoch)
	}
	if gen < 1 {
		return "", fmt.Errorf("invalid checkpoint generation %d: must be >= 1", gen)
	}
	return s.checkpointFilePath(pairIndex, epoch, gen), nil
}

// CommitCDCCheckpoints atomically persists a consolidated CDC checkpoint set for
// pairIndex using a two-phase commit: first writing the next generation checkpoint file
// inside the active epoch directory, then updating PairManifest.ActiveCheckpointGen in
// manifest.json, and finally best-effort pruning expired generations in the active epoch.
// Caller-supplied Generation and UpdatedAt are overwritten with authoritative values.
func (s *StateStore) CommitCDCCheckpoints(pairIndex int, set CDCCheckpointSet) (CDCCheckpointSet, error) {
	if s == nil {
		return CDCCheckpointSet{}, ErrStoreClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return CDCCheckpointSet{}, ErrStoreClosed
	}
	if s.readOnly {
		return CDCCheckpointSet{}, ErrReadOnly
	}
	if pairIndex < 0 {
		return CDCCheckpointSet{}, fmt.Errorf("invalid pair index %d: must be >= 0", pairIndex)
	}

	ordered, err := validateAndSortCheckpointPartitions(set.HashVersion, set.TotalPartitions, set.Partitions)
	if err != nil {
		return CDCCheckpointSet{}, err
	}

	key := PairKey(pairIndex)
	activeEpoch := 1
	activeGen := 0
	if existing, ok := s.manifest.Pairs[key]; ok {
		activeEpoch = existing.ActiveEpoch
		activeGen = existing.ActiveCheckpointGen
	}
	if activeGen == math.MaxInt {
		return CDCCheckpointSet{}, fmt.Errorf("pair %q checkpoint generation overflow", key)
	}
	nextGen := activeGen + 1

	now := time.Now().UTC().Round(0)
	committed := CDCCheckpointSet{
		Generation:      nextGen,
		HashVersion:     set.HashVersion,
		TotalPartitions: set.TotalPartitions,
		UpdatedAt:       now,
		Partitions:      ordered,
	}

	encoded, err := json.MarshalIndent(committed, "", "  ")
	if err != nil {
		return CDCCheckpointSet{}, fmt.Errorf("marshal CDC checkpoint %s: failed to encode JSON", FormatGen(nextGen))
	}
	encoded = append(encoded, '\n')

	if err := s.ensureEpochDirHierarchy(pairIndex, activeEpoch); err != nil {
		return CDCCheckpointSet{}, err
	}

	// Phase 1: write the candidate generation file atomically before updating manifest.json.
	checkpointPath := s.checkpointFilePath(pairIndex, activeEpoch, nextGen)
	if err := writeFileAtomic(checkpointPath, encoded); err != nil {
		return CDCCheckpointSet{}, err
	}

	// Phase 2: flip the manifest pointer atomically; a crash before this completes leaves
	// the prior active generation authoritative and lets the next commit replace nextGen.
	nextManifest := cloneRunManifest(s.manifest)
	nextPair, ok := nextManifest.Pairs[key]
	if !ok {
		nextPair = newPairManifest(activeEpoch, 0, now)
	}
	nextPair.ActiveCheckpointGen = nextGen
	nextPair.UpdatedAt = now
	nextManifest.Pairs[key] = nextPair
	if err := s.persistManifestLocked(&nextManifest, now); err != nil {
		return CDCCheckpointSet{}, err
	}

	s.manifest = nextManifest

	epochDir := s.epochDirPath(pairIndex, activeEpoch)
	pruneExpiredCheckpointFiles(epochDir, nextGen, DefaultRetainedCheckpointGens)

	return committed, nil
}

// LoadCDCCheckpoints loads and strictly validates the active consolidated CDC checkpoint
// for pairIndex. It returns (zero, false, nil) when pairIndex has no committed checkpoint
// yet, and fails closed on non-regular files, malformed JSON, or invariant violations.
func (s *StateStore) LoadCDCCheckpoints(pairIndex int) (CDCCheckpointSet, bool, error) {
	if s == nil {
		return CDCCheckpointSet{}, false, ErrStoreClosed
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.closed {
		return CDCCheckpointSet{}, false, ErrStoreClosed
	}
	if pairIndex < 0 {
		return CDCCheckpointSet{}, false, fmt.Errorf("invalid pair index %d: must be >= 0", pairIndex)
	}

	pair, ok := s.manifest.Pairs[PairKey(pairIndex)]
	if !ok || pair.ActiveCheckpointGen == 0 {
		return CDCCheckpointSet{}, false, nil
	}

	path := s.checkpointFilePath(pairIndex, pair.ActiveEpoch, pair.ActiveCheckpointGen)
	info, err := os.Lstat(path)
	if err != nil {
		return CDCCheckpointSet{}, false, fmt.Errorf("lstat CDC checkpoint %s: %w", FormatGen(pair.ActiveCheckpointGen), err)
	}
	if !info.Mode().IsRegular() {
		return CDCCheckpointSet{}, false, fmt.Errorf("CDC checkpoint %s (%q) is not a regular file", FormatGen(pair.ActiveCheckpointGen), filepath.Base(path))
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return CDCCheckpointSet{}, false, fmt.Errorf("read CDC checkpoint %s (%q): %w", FormatGen(pair.ActiveCheckpointGen), filepath.Base(path), err)
	}

	var loaded CDCCheckpointSet
	if err := json.Unmarshal(data, &loaded); err != nil {
		return CDCCheckpointSet{}, false, formatCheckpointParseError(path, pair.ActiveCheckpointGen, err)
	}

	validated, err := validateLoadedCheckpointSet(loaded, pair.ActiveCheckpointGen)
	if err != nil {
		return CDCCheckpointSet{}, false, err
	}
	return validated, true, nil
}

// HasValidResumeToken reports whether pairIndex has a readable, valid consolidated
// checkpoint in its active epoch.
func (s *StateStore) HasValidResumeToken(pairIndex int) (bool, error) {
	_, ok, err := s.LoadCDCCheckpoints(pairIndex)
	if err != nil {
		return false, err
	}
	return ok, nil
}

// HasCDCAdvanced reports whether any partition in pairIndex's active consolidated
// checkpoint has recorded post-initial CDC progress (source == "cdc_checkpoint"),
// returning a sanitized reason string naming the first matching partition.
func (s *StateStore) HasCDCAdvanced(pairIndex int) (bool, string, error) {
	set, ok, err := s.LoadCDCCheckpoints(pairIndex)
	if err != nil || !ok {
		return false, "", err
	}
	for _, p := range set.Partitions {
		if p.Source == ResumeTokenSourceCDCCheckpoint {
			if !p.Timestamp.IsZero() && !p.Timestamp.Equal(time.Unix(0, 0)) {
				return true, fmt.Sprintf(
					"checkpoint %s partition %d has source=%s (timestamp %s)",
					FormatGen(set.Generation),
					p.PartitionIndex,
					p.Source,
					p.Timestamp.UTC().Format(time.RFC3339),
				), nil
			}
			return true, fmt.Sprintf(
				"checkpoint %s partition %d has source=%s",
				FormatGen(set.Generation),
				p.PartitionIndex,
				p.Source,
			), nil
		}
	}
	return false, "", nil
}

func (s *StateStore) checkpointFilePath(pairIndex, epoch, gen int) string {
	return filepath.Join(s.epochDirPath(pairIndex, epoch), formatCheckpointFileName(gen))
}

func formatCheckpointFileName(gen int) string {
	return checkpointFilePrefix + FormatGen(gen) + checkpointFileSuffix
}

// parseCheckpointFileName parses canonical "cdc-checkpoints-g<NNNN>.json" filenames
// with zero-padded generation numbers >= 1.
func parseCheckpointFileName(name string) (int, bool) {
	const fullPrefix = checkpointFilePrefix + "g"
	if !strings.HasPrefix(name, fullPrefix) || !strings.HasSuffix(name, checkpointFileSuffix) {
		return 0, false
	}
	digits := strings.TrimSuffix(strings.TrimPrefix(name, fullPrefix), checkpointFileSuffix)
	if len(digits) < 4 {
		return 0, false
	}
	n, err := strconv.Atoi(digits)
	if err != nil || n < 1 || name != formatCheckpointFileName(n) {
		return 0, false
	}
	return n, true
}

func isValidResumeTokenSource(source string) bool {
	return source == ResumeTokenSourceInitialCapture || source == ResumeTokenSourceCDCCheckpoint
}

// validateAndSortCheckpointPartitions validates checkpoint metadata and partition
// invariants and returns a newly allocated slice ordered by PartitionIndex 0..N-1.
func validateAndSortCheckpointPartitions(hashVersion string, totalPartitions int, partitions []PartitionResumeToken) ([]PartitionResumeToken, error) {
	if hashVersion == "" {
		return nil, fmt.Errorf("missing checkpoint hashVersion: want %q", CurrentPartitioningHashVersion)
	}
	if hashVersion != CurrentPartitioningHashVersion {
		return nil, fmt.Errorf("unsupported checkpoint hashVersion: want %q", CurrentPartitioningHashVersion)
	}
	if totalPartitions < 1 {
		return nil, fmt.Errorf("invalid checkpoint totalPartitions %d: must be >= 1", totalPartitions)
	}
	// Check count before allocating so malformed totalPartitions cannot trigger large allocations.
	if len(partitions) != totalPartitions {
		return nil, fmt.Errorf("checkpoint partition count mismatch: got %d, want %d", len(partitions), totalPartitions)
	}

	ordered := make([]PartitionResumeToken, totalPartitions)
	seen := make([]bool, totalPartitions)
	for _, p := range partitions {
		if p.PartitionIndex < 0 || p.PartitionIndex >= totalPartitions {
			return nil, fmt.Errorf("invalid checkpoint partitionIndex %d: must be in [0, %d)", p.PartitionIndex, totalPartitions)
		}
		if seen[p.PartitionIndex] {
			return nil, fmt.Errorf("duplicate checkpoint partitionIndex %d", p.PartitionIndex)
		}
		if p.Source == "" {
			return nil, fmt.Errorf("partition %d has missing resume token source: want %q or %q", p.PartitionIndex, ResumeTokenSourceInitialCapture, ResumeTokenSourceCDCCheckpoint)
		}
		if !isValidResumeTokenSource(p.Source) {
			return nil, fmt.Errorf("partition %d has invalid resume token source: want %q or %q", p.PartitionIndex, ResumeTokenSourceInitialCapture, ResumeTokenSourceCDCCheckpoint)
		}
		if strings.TrimSpace(p.Data) == "" {
			return nil, fmt.Errorf("partition %d has empty resume token data", p.PartitionIndex)
		}
		if !p.Timestamp.IsZero() {
			p.Timestamp = p.Timestamp.UTC().Round(0)
		}
		seen[p.PartitionIndex] = true
		ordered[p.PartitionIndex] = p
	}
	return ordered, nil
}

func validateLoadedCheckpointSet(set CDCCheckpointSet, expectedGen int) (CDCCheckpointSet, error) {
	if set.Generation != expectedGen {
		return CDCCheckpointSet{}, fmt.Errorf("checkpoint generation mismatch: got %d, want %d", set.Generation, expectedGen)
	}
	ordered, err := validateAndSortCheckpointPartitions(set.HashVersion, set.TotalPartitions, set.Partitions)
	if err != nil {
		return CDCCheckpointSet{}, err
	}
	set.Partitions = ordered
	if !set.UpdatedAt.IsZero() {
		set.UpdatedAt = set.UpdatedAt.UTC().Round(0)
	}
	return set, nil
}

// formatCheckpointParseError converts JSON unmarshal errors into sanitized error messages
// that never wrap raw errors or echo token/timestamp literals.
func formatCheckpointParseError(path string, gen int, err error) error {
	base := filepath.Base(path)
	genLabel := FormatGen(gen)

	var syntaxErr *json.SyntaxError
	if errors.As(err, &syntaxErr) {
		return fmt.Errorf("parse CDC checkpoint %s (%q): invalid JSON syntax at offset %d", genLabel, base, syntaxErr.Offset)
	}

	var typeErr *json.UnmarshalTypeError
	if errors.As(err, &typeErr) {
		if typeErr.Field != "" {
			return fmt.Errorf("parse CDC checkpoint %s (%q): invalid type for field %q (expected %s)", genLabel, base, typeErr.Field, typeErr.Type)
		}
		return fmt.Errorf("parse CDC checkpoint %s (%q): invalid JSON value type (expected %s)", genLabel, base, typeErr.Type)
	}

	return fmt.Errorf("parse CDC checkpoint %s (%q): malformed checkpoint JSON", genLabel, base)
}

// pruneExpiredCheckpointFiles best-effort removes consolidated checkpoint files older than
// retainCount generations inside epochDir, skipping non-regular and non-canonical entries.
func pruneExpiredCheckpointFiles(epochDir string, activeGen, retainCount int) {
	if retainCount <= 0 || activeGen <= retainCount {
		return
	}
	minRetainedGen := activeGen - retainCount + 1
	entries, err := os.ReadDir(epochDir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if !entry.Type().IsRegular() {
			continue
		}
		gen, ok := parseCheckpointFileName(entry.Name())
		if !ok || gen >= minRetainedGen {
			continue
		}
		_ = os.Remove(filepath.Join(epochDir, entry.Name()))
	}
}
