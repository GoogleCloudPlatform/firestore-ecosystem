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
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// ManifestSchemaVersion is the current supported schema version for manifest.json.
	ManifestSchemaVersion = 1

	// ManifestFileName is the filename of the epoch-scoped run manifest inside stateDir.
	ManifestFileName = "manifest.json"

	// DLQPhaseBackfill identifies the initial backfill dead-letter queue file phase.
	DLQPhaseBackfill = "backfill"

	// DLQPhaseCDC identifies the live CDC dead-letter queue file phase.
	DLQPhaseCDC = "cdc"

	pairsDirName  = "pairs"
	epochsDirName = "epochs"
)

var (
	// ErrReadOnly indicates a mutating operation was attempted on a read-only StateStore.
	ErrReadOnly = errors.New("state store is opened read-only")

	// ErrStoreClosed indicates an operation was attempted on a closed or nil StateStore.
	ErrStoreClosed = errors.New("state store is closed")
)

// StepState represents the execution status of an epoch-scoped migration step.
type StepState string

const (
	StepPending               StepState = "pending"
	StepInProgress            StepState = "in_progress"
	StepCompleted             StepState = "completed"
	StepCompletedWithFailures StepState = "completed_with_failures"
	StepSkipped               StepState = "skipped"
)

// IsValid reports whether s is a recognized StepState value.
func (s StepState) IsValid() bool {
	switch s {
	case StepPending, StepInProgress, StepCompleted, StepCompletedWithFailures, StepSkipped:
		return true
	default:
		return false
	}
}

// IsCompleted reports whether s represents a terminal completed or skipped step state.
func (s StepState) IsCompleted() bool {
	switch s {
	case StepCompleted, StepCompletedWithFailures, StepSkipped:
		return true
	default:
		return false
	}
}

// StepRecord tracks the state and metadata of a single step within a pair's active epoch.
type StepRecord struct {
	State       StepState `json:"state"`
	UpdatedAt   time.Time `json:"updatedAt,omitempty"`
	CompletedAt time.Time `json:"completedAt,omitempty"`
	FailedCount int64     `json:"failedCount,omitempty"`
	Reason      string    `json:"reason,omitempty"`
}

// PairManifest holds the active epoch, generation counters, and step records for one database pair.
type PairManifest struct {
	// ActiveEpoch is a 1-based (>= 1) monotonically increasing logical counter (not a
	// timestamp), formatted via FormatEpoch (e.g., "e0001"), scoping one consistent
	// resume-token, backfill, and CDC baseline for this pair. It stays unchanged across
	// normal restarts and resumes; only AdvanceEpoch advances it, leaving earlier epoch
	// directories intact on disk as an archive.
	ActiveEpoch int `json:"activeEpoch"`

	// ActiveCheckpointGen is a 0-based (>= 0) revision counter within ActiveEpoch.
	// Zero means no CDC checkpoint is committed yet; resets to 0 on AdvanceEpoch.
	ActiveCheckpointGen int `json:"activeCheckpointGen"`

	// ActiveBackfillPlanGen is a 0-based (>= 0) revision counter within ActiveEpoch.
	// Zero means no backfill split plan is saved yet; resets to 0 on AdvanceEpoch.
	ActiveBackfillPlanGen int `json:"activeBackfillPlanGen"`

	// ActiveBackfillProgressGen is a 1-based (>= 1) revision counter within ActiveEpoch
	// for the active backfill progress snapshot/journal pair; resets to 1 on AdvanceEpoch.
	ActiveBackfillProgressGen int `json:"activeBackfillProgressGen"`

	// ActiveBackfillDLQGen is a 1-based (>= 1) revision counter within ActiveEpoch for the
	// backfill DLQ ledger; resets to 1 on AdvanceEpoch.
	ActiveBackfillDLQGen int `json:"activeBackfillDLQGen"`

	// ActiveCDCDLQGen is a 1-based (>= 1) revision counter within ActiveEpoch for the
	// CDC DLQ ledger; resets to 1 on AdvanceEpoch.
	ActiveCDCDLQGen int `json:"activeCDCDLQGen"`

	// EpochResetCount is the 0-based (>= 0) cumulative lifetime count of AdvanceEpoch
	// rollovers for this pair across all process runs, unlike the runner's per-run retry budget.
	EpochResetCount int `json:"epochResetCount"`

	// Steps holds per-step execution records keyed by step name within ActiveEpoch;
	// cleared on AdvanceEpoch.
	Steps map[string]StepRecord `json:"steps,omitempty"`

	// UpdatedAt is the UTC wall-clock timestamp of the most recent update to this pair's
	// manifest entry.
	UpdatedAt time.Time `json:"updatedAt,omitempty"`
}

// RunManifest is the root schema persisted in manifest.json.
type RunManifest struct {
	// SchemaVersion is the JSON format version for manifest.json (ManifestSchemaVersion),
	// independent of pair epoch and artifact generation counters.
	SchemaVersion int                     `json:"schemaVersion"`
	CreatedAt     time.Time               `json:"createdAt,omitempty"`
	UpdatedAt     time.Time               `json:"updatedAt,omitempty"`
	Pairs         map[string]PairManifest `json:"pairs,omitempty"`
}

type openOptions struct {
	readOnly bool
}

// Option configures how Open initializes a StateStore.
type Option func(*openOptions)

// WithReadOnly opens the StateStore in read-only mode when readOnly is true.
func WithReadOnly(readOnly bool) Option {
	return func(o *openOptions) {
		o.readOnly = readOnly
	}
}

// StateStore manages epoch-scoped migration state under a FireSync state directory.
// All methods are safe for concurrent use across goroutines. When acquiring both a
// per-pair backfill progress writer mutex and StateStore.mu, callers must always
// lock pairProgressWriter.mu before StateStore.mu (never the reverse) to keep lock
// acquisition strictly acyclic. Close intentionally keeps progressWriters entries
// populated after setting closed so concurrent Close callers also acquire each
// pairProgressWriter.mu in ascending pairIndex order and wait until every journal
// handle is closed before returning.
// Cross-process exclusion is not handled by StateStore; callers must acquire a DirLock
// on the state directory when coordinating multiple FireSync processes.
type StateStore struct {
	mu              sync.RWMutex
	stateDir        string
	readOnly        bool
	closed          bool
	manifest        RunManifest
	progressWriters map[int]*pairProgressWriter
}

// PairKey returns the canonical manifest and directory key for a non-negative pair index.
func PairKey(pairIndex int) string {
	return fmt.Sprintf("pair%d", pairIndex)
}

// FormatEpoch formats a 1-based epoch number into its zero-padded directory name (e.g., "e0001").
func FormatEpoch(epoch int) string {
	return fmt.Sprintf("e%04d", epoch)
}

// FormatGen formats a generation number into its zero-padded filename component (e.g., "g0001").
func FormatGen(gen int) string {
	return fmt.Sprintf("g%04d", gen)
}

// Open opens a StateStore rooted at stateDir (defaulting to DefaultStateDir if blank).
// If manifest.json does not exist, Open initializes an empty RunManifest strictly in memory
// without creating stateDir or writing any files on disk.
// If manifest.json exists, Open parses and strictly validates it, failing closed on corruption.
func Open(stateDir string, opts ...Option) (*StateStore, error) {
	var cfg openOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	if strings.TrimSpace(stateDir) == "" {
		stateDir = DefaultStateDir
	}
	cleanDir := filepath.Clean(stateDir)

	manifest := RunManifest{
		SchemaVersion: ManifestSchemaVersion,
		Pairs:         make(map[string]PairManifest),
	}

	exists, err := stateDirExists(cleanDir)
	if err != nil {
		return nil, err
	}
	if exists {
		manifestPath := filepath.Join(cleanDir, ManifestFileName)
		data, ok, err := readRegularFileOrNotExist(manifestPath, fmt.Sprintf("manifest path %q", manifestPath))
		if err != nil {
			return nil, err
		}
		if ok {
			var loaded RunManifest
			if err := json.Unmarshal(data, &loaded); err != nil {
				return nil, fmt.Errorf("parse manifest file %q: %w", manifestPath, err)
			}
			if err := validateAndInitManifestMaps(&loaded); err != nil {
				return nil, fmt.Errorf("invalid manifest file %q: %w", manifestPath, err)
			}
			manifest = loaded
		}
	}

	return &StateStore{
		stateDir:        cleanDir,
		readOnly:        cfg.readOnly,
		manifest:        manifest,
		progressWriters: make(map[int]*pairProgressWriter),
	}, nil
}

// Close marks the StateStore as closed and closes any open backfill progress journal
// handles. It is nil-safe, thread-safe, and idempotent.
func (s *StateStore) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	s.closed = true
	pairIndices := make([]int, 0, len(s.progressWriters))
	for pairIndex := range s.progressWriters {
		pairIndices = append(pairIndices, pairIndex)
	}
	slices.Sort(pairIndices)
	writers := make([]*pairProgressWriter, 0, len(pairIndices))
	for _, pairIndex := range pairIndices {
		writers = append(writers, s.progressWriters[pairIndex])
	}
	s.mu.Unlock()

	var closeErr error
	for _, pw := range writers {
		pw.mu.Lock()
		pw.closed = true
		closeErr = errors.Join(closeErr, pw.closeLocked())
		pw.mu.Unlock()
	}
	return closeErr
}

func (s *StateStore) getOrCreateProgressWriter(pairIndex int) (*pairProgressWriter, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.checkPairLocked(pairIndex, true); err != nil {
		return nil, err
	}
	if s.progressWriters == nil {
		s.progressWriters = make(map[int]*pairProgressWriter)
	}
	pw, ok := s.progressWriters[pairIndex]
	if !ok {
		pw = &pairProgressWriter{}
		s.progressWriters[pairIndex] = pw
	}
	return pw, nil
}

// StateDir returns the cleaned root directory path of the store, or "" if s is nil.
func (s *StateStore) StateDir() string {
	if s == nil {
		return ""
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.stateDir
}

// IsReadOnly reports whether the store was opened read-only, or false if s is nil.
func (s *StateStore) IsReadOnly() bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.readOnly
}

// Manifest returns a deep copy of the current RunManifest.
func (s *StateStore) Manifest() RunManifest {
	if s == nil {
		return RunManifest{
			Pairs: make(map[string]PairManifest),
		}
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return cloneRunManifest(s.manifest)
}

// PairManifest returns a deep copy of the PairManifest for pairIndex and reports whether it exists.
func (s *StateStore) PairManifest(pairIndex int) (PairManifest, bool) {
	if s == nil || pairIndex < 0 {
		return PairManifest{}, false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	pair, ok := s.manifest.Pairs[PairKey(pairIndex)]
	if !ok {
		return PairManifest{}, false
	}
	return clonePairManifest(pair), true
}

// EnsurePairEpoch ensures pairIndex is initialized in the manifest and its active epoch
// directory exists with owner-only permissions. If the pair already exists, it ensures the
// epoch directory exists without rewriting manifest.json.
func (s *StateStore) EnsurePairEpoch(pairIndex int) (PairManifest, error) {
	if s == nil {
		return PairManifest{}, ErrStoreClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.checkPairLocked(pairIndex, true); err != nil {
		return PairManifest{}, err
	}

	key := PairKey(pairIndex)
	if existing, ok := s.manifest.Pairs[key]; ok {
		if err := s.ensureEpochDirHierarchy(pairIndex, existing.ActiveEpoch); err != nil {
			return PairManifest{}, err
		}
		return clonePairManifest(existing), nil
	}

	now := time.Now().UTC().Round(0)
	pair, _ := s.pairForUpdateLocked(key, now)
	if err := s.ensureEpochDirHierarchy(pairIndex, pair.ActiveEpoch); err != nil {
		return PairManifest{}, err
	}
	if err := s.commitPairManifestLocked(key, pair, now); err != nil {
		return PairManifest{}, err
	}
	return clonePairManifest(pair), nil
}

// RecordStep records or updates stepName within pairIndex's active epoch and persists
// manifest.json atomically. If pairIndex is not yet in the manifest, RecordStep initializes
// it at epoch 1 and creates its epoch directory first.
func (s *StateStore) RecordStep(pairIndex int, stepName string, rec StepRecord) error {
	if s == nil {
		return ErrStoreClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.checkPairLocked(pairIndex, true); err != nil {
		return err
	}
	if strings.TrimSpace(stepName) == "" {
		return errors.New("step name must not be empty")
	}
	if !rec.State.IsValid() {
		return fmt.Errorf("invalid step state %q", rec.State)
	}
	if rec.FailedCount < 0 {
		return fmt.Errorf("invalid failed count %d: must be >= 0", rec.FailedCount)
	}

	now := time.Now().UTC().Round(0)
	if rec.UpdatedAt.IsZero() {
		rec.UpdatedAt = now
	} else {
		rec.UpdatedAt = rec.UpdatedAt.UTC().Round(0)
	}
	if !rec.CompletedAt.IsZero() {
		rec.CompletedAt = rec.CompletedAt.UTC().Round(0)
	} else if rec.State.IsCompleted() {
		rec.CompletedAt = rec.UpdatedAt
	}

	key := PairKey(pairIndex)
	pair, ok := s.pairForUpdateLocked(key, now)
	if !ok {
		if err := s.ensureEpochDirHierarchy(pairIndex, pair.ActiveEpoch); err != nil {
			return err
		}
	}

	pair.Steps[stepName] = rec
	return s.commitPairManifestLocked(key, pair, now)
}

// AdvanceEpoch creates a new immutable epoch directory for pairIndex above both the current
// active epoch and any existing epoch directories on disk, resets generation counters and step
// records for the new epoch, increments EpochResetCount, and persists manifest.json atomically.
// Prior epoch directories and artifacts are left untouched.
func (s *StateStore) AdvanceEpoch(pairIndex int) (PairManifest, error) {
	if s == nil {
		return PairManifest{}, ErrStoreClosed
	}
	pw, err := s.getOrCreateProgressWriter(pairIndex)
	if err != nil {
		return PairManifest{}, err
	}
	pw.mu.Lock()
	defer pw.mu.Unlock()
	if pw.closed {
		return PairManifest{}, ErrStoreClosed
	}
	closeErr := pw.closeLocked()

	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.checkPairLocked(pairIndex, true); err != nil {
		return PairManifest{}, err
	}
	if closeErr != nil {
		return PairManifest{}, closeErr
	}

	key := PairKey(pairIndex)
	maxOnDisk, err := scanMaxEpochDir(filepath.Join(s.stateDir, pairsDirName, key, epochsDirName))
	if err != nil {
		return PairManifest{}, err
	}

	currentEpoch := 0
	resetCount := 1
	if existing, ok := s.manifest.Pairs[key]; ok {
		currentEpoch = existing.ActiveEpoch
		if existing.EpochResetCount == math.MaxInt {
			return PairManifest{}, fmt.Errorf("pair %q epochResetCount overflow", key)
		}
		resetCount = existing.EpochResetCount + 1
	}

	maxEpoch := max(currentEpoch, maxOnDisk)
	if maxEpoch == math.MaxInt {
		return PairManifest{}, fmt.Errorf("pair %q epoch number overflow", key)
	}
	nextEpoch := maxEpoch + 1
	if err := s.ensureEpochDirHierarchy(pairIndex, nextEpoch); err != nil {
		return PairManifest{}, err
	}

	now := time.Now().UTC().Round(0)
	nextPair := newPairManifest(nextEpoch, resetCount, now)
	if err := s.commitPairManifestLocked(key, nextPair, now); err != nil {
		return PairManifest{}, err
	}
	return clonePairManifest(nextPair), nil
}

// EpochDir returns the directory path for pairIndex and epoch without creating directories.
func (s *StateStore) EpochDir(pairIndex, epoch int) (string, error) {
	if s == nil {
		return "", ErrStoreClosed
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	if err := s.checkPairLocked(pairIndex, false); err != nil {
		return "", err
	}
	if epoch < 1 {
		return "", fmt.Errorf("invalid epoch %d: must be >= 1", epoch)
	}
	return s.epochDirPath(pairIndex, epoch), nil
}

// DLQPath returns the active epoch- and generation-scoped DLQ file path for pairIndex and
// dlqPhase ("backfill" or "cdc") without mutating disk. If pairIndex is not yet recorded in
// the manifest, it defaults to epoch 1 and generation 1.
func (s *StateStore) DLQPath(pairIndex int, dlqPhase string) (string, error) {
	if s == nil {
		return "", ErrStoreClosed
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	if err := s.checkPairLocked(pairIndex, false); err != nil {
		return "", err
	}
	if dlqPhase != DLQPhaseBackfill && dlqPhase != DLQPhaseCDC {
		return "", fmt.Errorf("invalid DLQ phase %q: must be %q or %q", dlqPhase, DLQPhaseBackfill, DLQPhaseCDC)
	}

	epoch := 1
	gen := 1
	if pair, ok := s.manifest.Pairs[PairKey(pairIndex)]; ok {
		epoch = pair.ActiveEpoch
		if dlqPhase == DLQPhaseBackfill {
			gen = pair.ActiveBackfillDLQGen
		} else {
			gen = pair.ActiveCDCDLQGen
		}
	}

	filename := fmt.Sprintf("dlq-%s-%s.jsonl", dlqPhase, FormatGen(gen))
	return filepath.Join(s.epochDirPath(pairIndex, epoch), filename), nil
}

func (s *StateStore) epochDirPath(pairIndex, epoch int) string {
	return filepath.Join(s.stateDir, pairsDirName, PairKey(pairIndex), epochsDirName, FormatEpoch(epoch))
}

// ensureEpochDirHierarchy creates and tightens each state-owned directory level from
// stateDir down to e<NNNN> without modifying permissions on ancestors above stateDir.
func (s *StateStore) ensureEpochDirHierarchy(pairIndex, epoch int) error {
	pairsDir := filepath.Join(s.stateDir, pairsDirName)
	pairDir := filepath.Join(pairsDir, PairKey(pairIndex))
	epochsDir := filepath.Join(pairDir, epochsDirName)
	epochDir := filepath.Join(epochsDir, FormatEpoch(epoch))
	for _, dir := range []string{s.stateDir, pairsDir, pairDir, epochsDir, epochDir} {
		if err := ensureOwnerOnlyDir(dir); err != nil {
			return err
		}
	}
	return nil
}

// stateDirExists reports whether dir exists as a directory (permitting a valid symlink
// pointing to a real directory) and fails closed on dangling symlinks, symlink loops,
// non-directories, or stat errors.
func stateDirExists(dir string) (bool, error) {
	dirInfo, err := os.Stat(dir)
	if err != nil {
		if os.IsNotExist(err) {
			lInfo, lerr := os.Lstat(dir)
			if lerr == nil {
				if lInfo.Mode()&os.ModeSymlink != 0 {
					return false, fmt.Errorf("state directory path %q is a dangling symlink", dir)
				}
				return false, fmt.Errorf("stat state directory %q: %w", dir, err)
			}
			if !os.IsNotExist(lerr) {
				return false, fmt.Errorf("lstat state directory %q: %w", dir, lerr)
			}
			return false, nil
		}
		if lInfo, lerr := os.Lstat(dir); lerr == nil && lInfo.Mode()&os.ModeSymlink != 0 {
			return false, fmt.Errorf("stat symlinked state directory %q: %w", dir, err)
		}
		return false, fmt.Errorf("stat state directory %q: %w", dir, err)
	}
	if !dirInfo.IsDir() {
		return false, fmt.Errorf("state directory path %q is not a directory", dir)
	}
	return true, nil
}

// checkPairLocked validates closed, optional read-only, and non-negative pairIndex invariants under s.mu.
func (s *StateStore) checkPairLocked(pairIndex int, requireWritable bool) error {
	if s.closed {
		return ErrStoreClosed
	}
	if requireWritable && s.readOnly {
		return ErrReadOnly
	}
	if pairIndex < 0 {
		return fmt.Errorf("invalid pair index %d: must be >= 0", pairIndex)
	}
	return nil
}

// pairForUpdateLocked clones the existing PairManifest (updating UpdatedAt) or returns a fresh epoch-1 PairManifest.
func (s *StateStore) pairForUpdateLocked(key string, now time.Time) (PairManifest, bool) {
	if existing, ok := s.manifest.Pairs[key]; ok {
		pair := clonePairManifest(existing)
		pair.UpdatedAt = now
		return pair, true
	}
	return newPairManifest(1, 0, now), false
}

// commitPairManifestLocked persists a cloned RunManifest with key set to pair and swaps s.manifest only on success.
func (s *StateStore) commitPairManifestLocked(key string, pair PairManifest, now time.Time) error {
	next := cloneRunManifest(s.manifest)
	next.Pairs[key] = pair
	if err := s.persistManifestLocked(&next, now); err != nil {
		return err
	}
	s.manifest = next
	return nil
}

func (s *StateStore) persistManifestLocked(nextManifest *RunManifest, now time.Time) error {
	if now.IsZero() {
		now = time.Now().UTC().Round(0)
	}
	nextManifest.SchemaVersion = ManifestSchemaVersion
	if nextManifest.CreatedAt.IsZero() {
		nextManifest.CreatedAt = now
	}
	nextManifest.UpdatedAt = now

	encoded, err := json.MarshalIndent(nextManifest, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal state manifest: %w", err)
	}
	encoded = append(encoded, '\n')
	return writeFileAtomic(filepath.Join(s.stateDir, ManifestFileName), encoded)
}

func newPairManifest(epoch, resetCount int, now time.Time) PairManifest {
	return PairManifest{
		ActiveEpoch:               epoch,
		ActiveCheckpointGen:       0,
		ActiveBackfillPlanGen:     0,
		ActiveBackfillProgressGen: 1,
		ActiveBackfillDLQGen:      1,
		ActiveCDCDLQGen:           1,
		EpochResetCount:           resetCount,
		Steps:                     make(map[string]StepRecord),
		UpdatedAt:                 now,
	}
}

func cloneRunManifest(src RunManifest) RunManifest {
	dst := RunManifest{
		SchemaVersion: src.SchemaVersion,
		CreatedAt:     src.CreatedAt,
		UpdatedAt:     src.UpdatedAt,
		Pairs:         make(map[string]PairManifest, len(src.Pairs)),
	}
	for k, pair := range src.Pairs {
		dst.Pairs[k] = clonePairManifest(pair)
	}
	return dst
}

func clonePairManifest(src PairManifest) PairManifest {
	dst := src
	dst.Steps = make(map[string]StepRecord, len(src.Steps))
	maps.Copy(dst.Steps, src.Steps)
	return dst
}

// validateAndInitManifestMaps rejects manifests with unsupported schema versions,
// non-canonical pair keys, out-of-range epoch/generation/reset counters, or invalid
// step records, and initializes any nil Pairs or Steps maps to empty non-nil maps.
func validateAndInitManifestMaps(m *RunManifest) error {
	if m.SchemaVersion != ManifestSchemaVersion {
		return fmt.Errorf("unsupported schemaVersion %d: want %d", m.SchemaVersion, ManifestSchemaVersion)
	}
	if m.Pairs == nil {
		m.Pairs = make(map[string]PairManifest)
		return nil
	}
	for key, pair := range m.Pairs {
		if _, ok := parseCanonicalID(key, "pair", "", 1, 0); !ok {
			return fmt.Errorf("invalid pair key %q: must match pair<N> with N >= 0", key)
		}
		if pair.ActiveEpoch < 1 {
			return fmt.Errorf("pair %q activeEpoch = %d, want >= 1", key, pair.ActiveEpoch)
		}
		if pair.ActiveCheckpointGen < 0 {
			return fmt.Errorf("pair %q activeCheckpointGen = %d, want >= 0", key, pair.ActiveCheckpointGen)
		}
		if pair.ActiveBackfillPlanGen < 0 {
			return fmt.Errorf("pair %q activeBackfillPlanGen = %d, want >= 0", key, pair.ActiveBackfillPlanGen)
		}
		if pair.ActiveBackfillProgressGen < 1 {
			return fmt.Errorf("pair %q activeBackfillProgressGen = %d, want >= 1", key, pair.ActiveBackfillProgressGen)
		}
		if pair.ActiveBackfillDLQGen < 1 {
			return fmt.Errorf("pair %q activeBackfillDLQGen = %d, want >= 1", key, pair.ActiveBackfillDLQGen)
		}
		if pair.ActiveCDCDLQGen < 1 {
			return fmt.Errorf("pair %q activeCDCDLQGen = %d, want >= 1", key, pair.ActiveCDCDLQGen)
		}
		if pair.EpochResetCount < 0 {
			return fmt.Errorf("pair %q epochResetCount = %d, want >= 0", key, pair.EpochResetCount)
		}
		if pair.Steps == nil {
			pair.Steps = make(map[string]StepRecord)
		}
		for stepName, rec := range pair.Steps {
			if strings.TrimSpace(stepName) == "" {
				return fmt.Errorf("pair %q contains blank step name", key)
			}
			if !rec.State.IsValid() {
				return fmt.Errorf("pair %q step %q has invalid state %q", key, stepName, rec.State)
			}
			if rec.FailedCount < 0 {
				return fmt.Errorf("pair %q step %q failedCount = %d, want >= 0", key, stepName, rec.FailedCount)
			}
		}
		m.Pairs[key] = pair
	}
	return nil
}

// parseCanonicalID parses a canonical <prefix><zero-padded-int><suffix> identifier of at least minDigits digits and value >= minVal.
func parseCanonicalID(name, prefix, suffix string, minDigits, minVal int) (int, bool) {
	rest, ok := strings.CutPrefix(name, prefix)
	if !ok {
		return 0, false
	}
	numStr, ok := strings.CutSuffix(rest, suffix)
	if !ok || len(numStr) < minDigits {
		return 0, false
	}
	n, err := strconv.Atoi(numStr)
	if err != nil || n < minVal || name != fmt.Sprintf("%s%0*d%s", prefix, minDigits, n, suffix) {
		return 0, false
	}
	return n, true
}

func scanMaxEpochDir(epochsDir string) (int, error) {
	entries, err := os.ReadDir(epochsDir)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, fmt.Errorf("read epochs directory %q: %w", epochsDir, err)
	}
	maxEpoch := 0
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		if n, ok := parseCanonicalID(entry.Name(), "e", "", 4, 1); ok && n > maxEpoch {
			maxEpoch = n
		}
	}
	return maxEpoch, nil
}
