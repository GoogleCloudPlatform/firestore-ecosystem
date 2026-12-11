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

	// ManifestFileName is the filename of the epoch-scoped manifest inside stateDir.
	ManifestFileName = "manifest.json"

	// DLQPhaseBackfill identifies the initial backfill dead-letter queue file phase.
	DLQPhaseBackfill = "backfill"

	// DLQPhaseCDC identifies the live CDC dead-letter queue file phase.
	DLQPhaseCDC = "cdc"

	jobsDirName   = "jobs"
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

// StepRecord tracks the state and metadata of a single step within a job's active epoch.
type StepRecord struct {
	State       StepState `json:"state"`
	UpdatedAt   time.Time `json:"updatedAt,omitempty"`
	CompletedAt time.Time `json:"completedAt,omitempty"`
	FailedCount int64     `json:"failedCount,omitempty"`
	Reason      string    `json:"reason,omitempty"`
}

// JobManifest holds the identity, active epoch scope hash, generation counters,
// and step records for one UUID-scoped migration job.
type JobManifest struct {
	// Identity is the Bucket 1 immutable, credential-free, database-scoped identity
	// used to match this job across restarts.
	Identity JobIdentity `json:"identity"`

	// ScopeHash is the canonical SHA-256 hash ("sha256:<64-lowercase-hex>") of the
	// Bucket 2 JobScope active for ActiveEpoch.
	ScopeHash string `json:"scopeHash"`

	// ActiveEpoch is a 1-based (>= 1) monotonically increasing logical counter (not a
	// timestamp), formatted via FormatEpoch (e.g., "e0001"), scoping one consistent
	// resume-token, backfill, and CDC baseline for this job. It stays unchanged across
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
	// rollovers for this job across all process runs, unlike the runner's per-run retry budget.
	EpochResetCount int `json:"epochResetCount"`

	// Steps holds per-step execution records keyed by step name within ActiveEpoch;
	// cleared on AdvanceEpoch.
	Steps map[string]StepRecord `json:"steps,omitempty"`

	// UpdatedAt is the UTC wall-clock timestamp of the most recent update to this job's
	// manifest entry.
	UpdatedAt time.Time `json:"updatedAt,omitempty"`
}

// Manifest is the root schema persisted in manifest.json.
type Manifest struct {
	// SchemaVersion is the JSON format version for manifest.json (ManifestSchemaVersion),
	// independent of job epoch and artifact generation counters.
	SchemaVersion int                    `json:"schemaVersion"`
	CreatedAt     time.Time              `json:"createdAt,omitempty"`
	UpdatedAt     time.Time              `json:"updatedAt,omitempty"`
	Jobs          map[string]JobManifest `json:"jobs,omitempty"`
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
// per-job backfill progress writer mutex and StateStore.mu, callers must always
// lock jobProgressWriter.mu before StateStore.mu (never the reverse) to keep lock
// acquisition strictly acyclic. Close intentionally keeps progressWriters entries
// populated after setting closed so concurrent Close callers also acquire each
// jobProgressWriter.mu in lexicographical jobID order and wait until every journal
// handle is closed before returning.
// Cross-process exclusion is not handled by StateStore; callers must acquire a DirLock
// on the state directory when coordinating multiple FireSync processes.
type StateStore struct {
	mu              sync.RWMutex
	stateDir        string
	readOnly        bool
	closed          bool
	manifest        Manifest
	progressWriters map[string]*jobProgressWriter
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
// If manifest.json does not exist, Open initializes an empty Manifest strictly in memory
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

	manifest := Manifest{
		SchemaVersion: ManifestSchemaVersion,
		Jobs:          make(map[string]JobManifest),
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
			var loaded Manifest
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
		progressWriters: make(map[string]*jobProgressWriter),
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
	jobIDs := slices.Sorted(maps.Keys(s.progressWriters))
	writers := make([]*jobProgressWriter, 0, len(jobIDs))
	for _, jobID := range jobIDs {
		writers = append(writers, s.progressWriters[jobID])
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

// lookupProgressWriter returns the existing backfill progress writer for jobID without
// allocating a map entry. It returns (nil, nil) if no writer exists yet.
func (s *StateStore) lookupProgressWriter(jobID string, requireWritable bool) (*jobProgressWriter, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if err := s.checkJobLocked(jobID, requireWritable); err != nil {
		return nil, err
	}
	return s.progressWriters[jobID], nil
}

// getOrCreateProgressWriter returns the per-job backfill progress writer for a registered
// jobID, creating one if absent. It fails closed with ErrJobNotFound if jobID is not
// registered in the manifest so invalid or unregistered calls never grow progressWriters.
func (s *StateStore) getOrCreateProgressWriter(jobID string) (*jobProgressWriter, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.checkJobLocked(jobID, true); err != nil {
		return nil, err
	}
	if _, ok := s.manifest.Jobs[jobID]; !ok {
		return nil, fmt.Errorf("%w: %s", ErrJobNotFound, jobID)
	}
	if s.progressWriters == nil {
		s.progressWriters = make(map[string]*jobProgressWriter)
	}
	pw, ok := s.progressWriters[jobID]
	if !ok {
		pw = &jobProgressWriter{}
		s.progressWriters[jobID] = pw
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

// Manifest returns a deep copy of the current Manifest.
func (s *StateStore) Manifest() Manifest {
	if s == nil {
		return Manifest{
			Jobs: make(map[string]JobManifest),
		}
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return cloneManifest(s.manifest)
}

// JobManifest returns a deep copy of the JobManifest for jobID and reports whether it exists.
func (s *StateStore) JobManifest(jobID string) (JobManifest, bool) {
	if s == nil || ValidateUUID(jobID) != nil {
		return JobManifest{}, false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	job, ok := s.manifest.Jobs[jobID]
	if !ok {
		return JobManifest{}, false
	}
	return cloneJobManifest(job), true
}

// ResolveJob looks up a persisted job matching identity strictly in memory without performing
// any disk I/O on either read-only or writable stores.
func (s *StateStore) ResolveJob(identity JobIdentity) (jobID string, manifest JobManifest, found bool, err error) {
	if s == nil {
		return "", JobManifest{}, false, ErrStoreClosed
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.closed {
		return "", JobManifest{}, false, ErrStoreClosed
	}
	normID, err := identity.Normalized()
	if err != nil {
		return "", JobManifest{}, false, err
	}
	id, job, ok := s.findJobByIdentityLocked(normID)
	if !ok {
		return "", JobManifest{}, false, nil
	}
	return id, cloneJobManifest(job), true, nil
}

// VerifyJobScope checks whether scope matches the persisted ScopeHash for jobID.
// It returns ErrJobNotFound if jobID is absent and *ScopeDriftError (wrapping ErrScopeDrift)
// on mismatch without mutating disk.
func (s *StateStore) VerifyJobScope(jobID string, scope JobScope) error {
	if s == nil {
		return ErrStoreClosed
	}
	s.mu.RLock()
	if err := s.checkJobLocked(jobID, false); err != nil {
		s.mu.RUnlock()
		return err
	}
	normScope, err := scope.Normalized()
	if err != nil {
		s.mu.RUnlock()
		return err
	}
	newHash, err := normScope.Hash()
	if err != nil {
		s.mu.RUnlock()
		return err
	}

	existing, ok := s.manifest.Jobs[jobID]
	if !ok {
		s.mu.RUnlock()
		return fmt.Errorf("%w: %s", ErrJobNotFound, jobID)
	}
	if existing.ScopeHash == newHash {
		s.mu.RUnlock()
		return nil
	}

	epoch := existing.ActiveEpoch
	oldHash := existing.ScopeHash
	configPath := filepath.Join(s.epochDirPath(jobID, epoch), EpochConfigFileName)
	s.mu.RUnlock()

	return buildScopeDriftError(configPath, jobID, epoch, oldHash, newHash, normScope)
}

type scopeDriftLookup struct {
	configPath string
	jobID      string
	epoch      int
	oldHash    string
	newHash    string
	newScope   JobScope
}

// EnsureJobEpoch ensures a job matching identity is initialized in the manifest with a persisted
// RFC 9562 UUID v4, its active epoch directory exists with owner-only permissions, and its
// immutable e<NNNN>/config-snapshot.json is written once. If the identity already exists and its Bucket 2
// scope matches, EnsureJobEpoch ensures the epoch directory exists without rewriting config-snapshot.json
// or manifest.json. If the Bucket 2 scope differs, it fails closed with *ScopeDriftError.
func (s *StateStore) EnsureJobEpoch(identity JobIdentity, scope JobScope, tuning JobTuningSnapshot) (jobID string, manifest JobManifest, err error) {
	if s == nil {
		return "", JobManifest{}, ErrStoreClosed
	}

	jobID, manifest, drift, err := s.ensureJobEpochWithLock(identity, scope, tuning)
	if drift != nil {
		return "", JobManifest{}, buildScopeDriftError(drift.configPath, drift.jobID, drift.epoch, drift.oldHash, drift.newHash, drift.newScope)
	}
	return jobID, manifest, err
}

func (s *StateStore) ensureJobEpochWithLock(identity JobIdentity, scope JobScope, tuning JobTuningSnapshot) (string, JobManifest, *scopeDriftLookup, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return "", JobManifest{}, nil, ErrStoreClosed
	}
	if s.readOnly {
		return "", JobManifest{}, nil, ErrReadOnly
	}

	normID, err := identity.Normalized()
	if err != nil {
		return "", JobManifest{}, nil, err
	}
	normScope, err := scope.Normalized()
	if err != nil {
		return "", JobManifest{}, nil, err
	}
	scopeHash, err := normScope.Hash()
	if err != nil {
		return "", JobManifest{}, nil, err
	}

	if existingID, existing, ok := s.findJobByIdentityLocked(normID); ok {
		if existing.ScopeHash != scopeHash {
			epoch := existing.ActiveEpoch
			return "", JobManifest{}, &scopeDriftLookup{
				configPath: filepath.Join(s.epochDirPath(existingID, epoch), EpochConfigFileName),
				jobID:      existingID,
				epoch:      epoch,
				oldHash:    existing.ScopeHash,
				newHash:    scopeHash,
				newScope:   normScope,
			}, nil
		}
		if err := s.ensureEpochDirHierarchy(existingID, existing.ActiveEpoch); err != nil {
			return "", JobManifest{}, nil, err
		}
		return existingID, cloneJobManifest(existing), nil, nil
	}

	var newID string
	for {
		newID, err = NewUUIDv4()
		if err != nil {
			return "", JobManifest{}, nil, err
		}
		if _, exists := s.manifest.Jobs[newID]; !exists {
			break
		}
	}

	if err := s.ensureEpochDirHierarchy(newID, 1); err != nil {
		return "", JobManifest{}, nil, err
	}

	now := time.Now().UTC().Round(0)
	configPath := filepath.Join(s.epochDirPath(newID, 1), EpochConfigFileName)
	snap := EpochConfigSnapshot{
		CapturedAt:    now,
		ScopeHash:     scopeHash,
		Identity:      normID,
		Scope:         normScope,
		InitialTuning: tuning,
	}
	if err := writeEpochConfigAtomic(configPath, snap); err != nil {
		return "", JobManifest{}, nil, err
	}

	job := newJobManifest(normID, scopeHash, 1, 0, now)
	if err := s.commitJobManifestLocked(newID, job, now); err != nil {
		return "", JobManifest{}, nil, err
	}

	return newID, cloneJobManifest(job), nil, nil
}

// RecordStep records or updates stepName within jobID's active epoch and persists
// manifest.json atomically. It fails closed with ErrJobNotFound if jobID is not
// registered in the manifest.
func (s *StateStore) RecordStep(jobID string, stepName string, rec StepRecord) error {
	if s == nil {
		return ErrStoreClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.checkJobLocked(jobID, true); err != nil {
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

	existing, ok := s.manifest.Jobs[jobID]
	if !ok {
		return fmt.Errorf("%w: %s", ErrJobNotFound, jobID)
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

	job := cloneJobManifest(existing)
	job.UpdatedAt = now
	job.Steps[stepName] = rec
	return s.commitJobManifestLocked(jobID, job, now)
}

// AdvanceEpoch creates a new immutable epoch directory for jobID above both the current
// active epoch and any existing epoch directories on disk, writes the new epoch's config-snapshot.json
// atomically first, resets generation counters and step records, updates ScopeHash, increments
// EpochResetCount, and persists manifest.json atomically second. Prior epoch directories and
// artifacts (including prior config-snapshot.json) are left untouched.
func (s *StateStore) AdvanceEpoch(jobID string, scope JobScope, tuning JobTuningSnapshot) (JobManifest, error) {
	if s == nil {
		return JobManifest{}, ErrStoreClosed
	}

	// Validate store state, jobID, and scope BEFORE acquiring or closing pw so
	// rejected AdvanceEpoch calls never close an active progress journal handle.
	s.mu.RLock()
	if err := s.checkJobLocked(jobID, true); err != nil {
		s.mu.RUnlock()
		return JobManifest{}, err
	}
	s.mu.RUnlock()

	normScope, err := scope.Normalized()
	if err != nil {
		return JobManifest{}, err
	}
	scopeHash, err := normScope.Hash()
	if err != nil {
		return JobManifest{}, err
	}

	pw, err := s.getOrCreateProgressWriter(jobID)
	if err != nil {
		return JobManifest{}, err
	}
	pw.mu.Lock()
	defer pw.mu.Unlock()
	if pw.closed {
		return JobManifest{}, ErrStoreClosed
	}
	closeErr := pw.closeLocked()

	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.checkJobLocked(jobID, true); err != nil {
		return JobManifest{}, err
	}
	if closeErr != nil {
		return JobManifest{}, closeErr
	}

	existing, ok := s.manifest.Jobs[jobID]
	if !ok {
		return JobManifest{}, fmt.Errorf("%w: %s", ErrJobNotFound, jobID)
	}
	if existing.EpochResetCount == math.MaxInt {
		return JobManifest{}, fmt.Errorf("job %q epochResetCount overflow", jobID)
	}

	maxOnDisk, err := scanMaxEpochDir(filepath.Join(s.stateDir, jobsDirName, jobID, epochsDirName))
	if err != nil {
		return JobManifest{}, err
	}

	maxEpoch := max(existing.ActiveEpoch, maxOnDisk)
	if maxEpoch == math.MaxInt {
		return JobManifest{}, fmt.Errorf("job %q epoch number overflow", jobID)
	}
	nextEpoch := maxEpoch + 1
	resetCount := existing.EpochResetCount + 1

	if err := s.ensureEpochDirHierarchy(jobID, nextEpoch); err != nil {
		return JobManifest{}, err
	}

	now := time.Now().UTC().Round(0)
	configPath := filepath.Join(s.epochDirPath(jobID, nextEpoch), EpochConfigFileName)
	snap := EpochConfigSnapshot{
		CapturedAt:    now,
		ScopeHash:     scopeHash,
		Identity:      cloneJobIdentity(existing.Identity),
		Scope:         normScope,
		InitialTuning: tuning,
	}
	if err := writeEpochConfigAtomic(configPath, snap); err != nil {
		return JobManifest{}, err
	}

	nextJob := newJobManifest(existing.Identity, scopeHash, nextEpoch, resetCount, now)
	if err := s.commitJobManifestLocked(jobID, nextJob, now); err != nil {
		return JobManifest{}, err
	}
	return cloneJobManifest(nextJob), nil
}

// EpochDir returns the directory path for jobID and epoch without creating directories.
func (s *StateStore) EpochDir(jobID string, epoch int) (string, error) {
	if s == nil {
		return "", ErrStoreClosed
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	if err := s.checkJobLocked(jobID, false); err != nil {
		return "", err
	}
	if epoch < 1 {
		return "", fmt.Errorf("invalid epoch %d: must be >= 1", epoch)
	}
	return s.epochDirPath(jobID, epoch), nil
}

// EpochConfigPath returns the path to e<NNNN>/config-snapshot.json for jobID and epoch without touching disk.
func (s *StateStore) EpochConfigPath(jobID string, epoch int) (string, error) {
	epochDir, err := s.EpochDir(jobID, epoch)
	if err != nil {
		return "", err
	}
	return filepath.Join(epochDir, EpochConfigFileName), nil
}

// LoadEpochConfig loads and validates the immutable EpochConfigSnapshot for jobID and epoch.
func (s *StateStore) LoadEpochConfig(jobID string, epoch int) (EpochConfigSnapshot, bool, error) {
	configPath, err := s.EpochConfigPath(jobID, epoch)
	if err != nil {
		return EpochConfigSnapshot{}, false, err
	}
	return loadEpochConfigSnapshot(configPath)
}

// DLQPath returns the active epoch- and generation-scoped DLQ file path for jobID and
// dlqPhase ("backfill" or "cdc") without mutating disk. If jobID is not yet recorded in
// the manifest, it defaults to epoch 1 and generation 1.
func (s *StateStore) DLQPath(jobID string, dlqPhase string) (string, error) {
	if s == nil {
		return "", ErrStoreClosed
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	if err := s.checkJobLocked(jobID, false); err != nil {
		return "", err
	}
	if dlqPhase != DLQPhaseBackfill && dlqPhase != DLQPhaseCDC {
		return "", fmt.Errorf("invalid DLQ phase %q: must be %q or %q", dlqPhase, DLQPhaseBackfill, DLQPhaseCDC)
	}

	epoch := 1
	gen := 1
	if job, ok := s.manifest.Jobs[jobID]; ok {
		epoch = job.ActiveEpoch
		if dlqPhase == DLQPhaseBackfill {
			gen = job.ActiveBackfillDLQGen
		} else {
			gen = job.ActiveCDCDLQGen
		}
	}

	filename := fmt.Sprintf("dlq-%s-%s.jsonl", dlqPhase, FormatGen(gen))
	return filepath.Join(s.epochDirPath(jobID, epoch), filename), nil
}

func (s *StateStore) epochDirPath(jobID string, epoch int) string {
	return filepath.Join(s.stateDir, jobsDirName, jobID, epochsDirName, FormatEpoch(epoch))
}

// ensureEpochDirHierarchy creates and tightens each state-owned directory level from
// stateDir down to e<NNNN> without modifying permissions on ancestors above stateDir.
func (s *StateStore) ensureEpochDirHierarchy(jobID string, epoch int) error {
	jobsDir := filepath.Join(s.stateDir, jobsDirName)
	jobDir := filepath.Join(jobsDir, jobID)
	epochsDir := filepath.Join(jobDir, epochsDirName)
	epochDir := filepath.Join(epochsDir, FormatEpoch(epoch))
	for _, dir := range []string{s.stateDir, jobsDir, jobDir, epochsDir, epochDir} {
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

// checkJobLocked validates closed, optional read-only, and canonical UUID jobID invariants under s.mu.
func (s *StateStore) checkJobLocked(jobID string, requireWritable bool) error {
	if s.closed {
		return ErrStoreClosed
	}
	if requireWritable && s.readOnly {
		return ErrReadOnly
	}
	return ValidateUUID(jobID)
}

func (s *StateStore) findJobByIdentityLocked(normID JobIdentity) (string, JobManifest, bool) {
	for id, job := range s.manifest.Jobs {
		if job.Identity.Equal(normID) {
			return id, job, true
		}
	}
	return "", JobManifest{}, false
}

// commitJobManifestLocked persists a cloned Manifest with jobID set to job and swaps s.manifest only on success.
func (s *StateStore) commitJobManifestLocked(jobID string, job JobManifest, now time.Time) error {
	next := cloneManifest(s.manifest)
	next.Jobs[jobID] = job
	if err := s.persistManifestLocked(&next, now); err != nil {
		return err
	}
	s.manifest = next
	return nil
}

func (s *StateStore) persistManifestLocked(nextManifest *Manifest, now time.Time) error {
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

func newJobManifest(identity JobIdentity, scopeHash string, epoch, resetCount int, now time.Time) JobManifest {
	return JobManifest{
		Identity:                  cloneJobIdentity(identity),
		ScopeHash:                 scopeHash,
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

func cloneManifest(src Manifest) Manifest {
	dst := Manifest{
		SchemaVersion: src.SchemaVersion,
		CreatedAt:     src.CreatedAt,
		UpdatedAt:     src.UpdatedAt,
		Jobs:          make(map[string]JobManifest, len(src.Jobs)),
	}
	for k, job := range src.Jobs {
		dst.Jobs[k] = cloneJobManifest(job)
	}
	return dst
}

func cloneJobManifest(src JobManifest) JobManifest {
	dst := src
	dst.Identity = cloneJobIdentity(src.Identity)
	dst.Steps = make(map[string]StepRecord, len(src.Steps))
	maps.Copy(dst.Steps, src.Steps)
	return dst
}

// validateAndInitManifestMaps rejects manifests with unsupported schema versions,
// invalid UUID keys, invalid or duplicate JobIdentity entries, invalid scopeHash values,
// out-of-range epoch/generation/reset counters, or invalid step records, and initializes
// any nil Jobs or Steps maps to empty non-nil maps.
func validateAndInitManifestMaps(m *Manifest) error {
	if m.SchemaVersion != ManifestSchemaVersion {
		return fmt.Errorf("unsupported schemaVersion %d: want %d", m.SchemaVersion, ManifestSchemaVersion)
	}
	if m.Jobs == nil {
		m.Jobs = make(map[string]JobManifest)
		return nil
	}
	seenIdentities := make(map[string]string, len(m.Jobs))
	for _, jobID := range slices.Sorted(maps.Keys(m.Jobs)) {
		job := m.Jobs[jobID]
		if err := ValidateUUID(jobID); err != nil {
			return fmt.Errorf("invalid job key %q: %w", jobID, err)
		}
		normID, err := job.Identity.Normalized()
		if err != nil {
			return fmt.Errorf("job %q invalid identity: %w", jobID, err)
		}
		canonicalKey := normID.CanonicalKey()
		if existingID, dup := seenIdentities[canonicalKey]; dup {
			return fmt.Errorf("duplicate job identity across %q and %q", existingID, jobID)
		}
		seenIdentities[canonicalKey] = jobID
		job.Identity = normID

		if err := ValidateScopeHash(job.ScopeHash); err != nil {
			return fmt.Errorf("job %q invalid scopeHash: %w", jobID, err)
		}
		if job.ActiveEpoch < 1 {
			return fmt.Errorf("job %q activeEpoch = %d, want >= 1", jobID, job.ActiveEpoch)
		}
		if job.ActiveCheckpointGen < 0 {
			return fmt.Errorf("job %q activeCheckpointGen = %d, want >= 0", jobID, job.ActiveCheckpointGen)
		}
		if job.ActiveBackfillPlanGen < 0 {
			return fmt.Errorf("job %q activeBackfillPlanGen = %d, want >= 0", jobID, job.ActiveBackfillPlanGen)
		}
		if job.ActiveBackfillProgressGen < 1 {
			return fmt.Errorf("job %q activeBackfillProgressGen = %d, want >= 1", jobID, job.ActiveBackfillProgressGen)
		}
		if job.ActiveBackfillDLQGen < 1 {
			return fmt.Errorf("job %q activeBackfillDLQGen = %d, want >= 1", jobID, job.ActiveBackfillDLQGen)
		}
		if job.ActiveCDCDLQGen < 1 {
			return fmt.Errorf("job %q activeCDCDLQGen = %d, want >= 1", jobID, job.ActiveCDCDLQGen)
		}
		if job.EpochResetCount < 0 {
			return fmt.Errorf("job %q epochResetCount = %d, want >= 0", jobID, job.EpochResetCount)
		}
		if job.Steps == nil {
			job.Steps = make(map[string]StepRecord)
		}
		for stepName, rec := range job.Steps {
			if strings.TrimSpace(stepName) == "" {
				return fmt.Errorf("job %q contains blank step name", jobID)
			}
			if !rec.State.IsValid() {
				return fmt.Errorf("job %q step %q has invalid state %q", jobID, stepName, rec.State)
			}
			if rec.FailedCount < 0 {
				return fmt.Errorf("job %q step %q failedCount = %d, want >= 0", jobID, stepName, rec.FailedCount)
			}
		}
		m.Jobs[jobID] = job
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
