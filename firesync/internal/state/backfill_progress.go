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
	"bufio"
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/bson"
)

const (
	backfillPlanFilePrefix     = "plan-"
	backfillPlanFileSuffix     = ".json"
	progressFilePrefix         = "progress-"
	progressSnapshotFileSuffix = ".snapshot.json"
	progressJournalFileSuffix  = ".jsonl"

	backfillPlanLabel     = "backfill plan"
	progressSnapshotLabel = "backfill progress snapshot"
	progressJournalLabel  = "backfill progress journal"
)

// BSONType matches the canonical MongoDB $type names mirrored from legacy backfill
// checkpoints without importing pkg/migration.
type BSONType string

const (
	BSONTypeNumber    BSONType = "number"
	BSONTypeObjectID  BSONType = "objectId"
	BSONTypeString    BSONType = "string"
	BSONTypeObject    BSONType = "object"
	BSONTypeBinary    BSONType = "binData"
	BSONTypeDate      BSONType = "date"
	BSONTypeTimestamp BSONType = "timestamp"
	BSONTypeBool      BSONType = "bool"
	BSONTypeRegex     BSONType = "regex"
	BSONTypeMaxKey    BSONType = "maxKey"
)

// IsValid reports whether t is a recognized canonical BSONType value.
func (t BSONType) IsValid() bool {
	switch t {
	case BSONTypeNumber,
		BSONTypeObjectID,
		BSONTypeString,
		BSONTypeObject,
		BSONTypeBinary,
		BSONTypeDate,
		BSONTypeTimestamp,
		BSONTypeBool,
		BSONTypeRegex,
		BSONTypeMaxKey:
		return true
	default:
		return false
	}
}

// TypeRangeBoundary stores inclusive/exclusive _id range bounds and the latest resume
// bookmark for a single BSON type within a split.
//
// Omit omitempty on all any fields (RangeStartID, RangeEndID, SavedLastID) because
// mongo-driver v1 unwraps interface values before checking emptiness; adding omitempty
// would drop typed zero values such as int64(0), int32(0), float64(0), "", and false.
type TypeRangeBoundary struct {
	BSONType     BSONType `bson:"bsonType" json:"bsonType"`
	RangeStartID any      `bson:"rangeStartId" json:"rangeStartId"` // inclusive ($gte); nil = unbounded
	RangeEndID   any      `bson:"rangeEndId" json:"rangeEndId"`     // exclusive ($lt); nil = unbounded
	SavedLastID  any      `bson:"savedLastId" json:"savedLastId"`   // inclusive resume ($gte); nil = unset
}

// SplitSpec describes the planned per-type _id boundaries for a single collection split.
type SplitSpec struct {
	PartitionIndex int                 `bson:"partitionIndex" json:"partitionIndex"`
	TypeBoundaries []TypeRangeBoundary `bson:"typeBoundaries" json:"typeBoundaries"`
}

// CollectionPlan describes the immutable split layout for one database collection.
type CollectionPlan struct {
	Database        string      `bson:"database" json:"database"`
	Collection      string      `bson:"collection" json:"collection"`
	TotalSplits     int         `bson:"totalSplits" json:"totalSplits"`
	ConfigMaxSplits int         `bson:"configMaxSplits,omitempty" json:"configMaxSplits,omitempty"`
	Splits          []SplitSpec `bson:"splits" json:"splits"`
}

// BackfillPlan stores a generation-versioned backfill split plan encoded in MongoDB
// Canonical Extended JSON v2.
type BackfillPlan struct {
	Generation  int              `bson:"generation" json:"generation"`
	CreatedAt   time.Time        `bson:"createdAt,omitempty" json:"createdAt,omitempty"`
	Collections []CollectionPlan `bson:"collections" json:"collections"`
}

// ProgressEntry represents a single append-only backfill progress journal update.
//
// Omit omitempty on LastID so typed zero values (int64(0), int32(0), float64(0), "",
// and false) retain their Canonical Extended JSON representation instead of decoding
// back as nil.
type ProgressEntry struct {
	Database                string    `bson:"database" json:"database"`
	Collection              string    `bson:"collection" json:"collection"`
	PartitionIndex          int       `bson:"partitionIndex" json:"partitionIndex"`
	BSONType                BSONType  `bson:"bsonType,omitempty" json:"bsonType,omitempty"`
	LastID                  any       `bson:"lastId" json:"lastId"`
	ApproximateDocsMigrated int64     `bson:"approximateDocsMigrated" json:"approximateDocsMigrated"`
	Completed               bool      `bson:"completed" json:"completed"`
	UpdatedAt               time.Time `bson:"updatedAt,omitempty" json:"updatedAt,omitempty"`
}

// SplitProgressState holds the merged backfill progress state for a single split.
type SplitProgressState struct {
	Database                string              `bson:"database" json:"database"`
	Collection              string              `bson:"collection" json:"collection"`
	PartitionIndex          int                 `bson:"partitionIndex" json:"partitionIndex"`
	TypeProgress            []TypeRangeBoundary `bson:"typeProgress" json:"typeProgress"`
	ApproximateDocsMigrated int64               `bson:"approximateDocsMigrated" json:"approximateDocsMigrated"`
	Completed               bool                `bson:"completed" json:"completed"`
	UpdatedAt               time.Time           `bson:"updatedAt,omitempty" json:"updatedAt,omitempty"`
}

// ProgressSnapshot stores the merged, generation-scoped backfill progress across all
// recorded splits in a pair's active epoch.
type ProgressSnapshot struct {
	Generation int                  `bson:"generation" json:"generation"`
	UpdatedAt  time.Time            `bson:"updatedAt,omitempty" json:"updatedAt,omitempty"`
	Splits     []SplitProgressState `bson:"splits" json:"splits"`
}

type collectionKey struct {
	database   string
	collection string
}

type splitKey struct {
	database       string
	collection     string
	partitionIndex int
}

type pairProgressWriter struct {
	mu     sync.Mutex
	closed bool
	epoch  int
	gen    int
	file   *os.File
}

// closeLocked clears handle metadata unconditionally before closing the descriptor so
// a failed close is never retried against a stale file descriptor.
func (w *pairProgressWriter) closeLocked() error {
	f := w.file
	gen := w.gen
	w.file = nil
	w.epoch = 0
	w.gen = 0
	if f == nil {
		return nil
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close %s %s (%q): %w", progressJournalLabel, FormatGen(gen), filepath.Base(f.Name()), err)
	}
	return nil
}

type splitMergeState struct {
	database                string
	collection              string
	partitionIndex          int
	typeProgress            map[BSONType]TypeRangeBoundary
	approximateDocsMigrated int64
	completed               bool
	updatedAt               time.Time
}

// SaveBackfillPlan atomically persists the next generation backfill split plan for
// pairIndex using a two-phase commit: writing plan-g<NNNN>.json inside the active epoch
// directory as indented Canonical Extended JSON v2, then advancing
// PairManifest.ActiveBackfillPlanGen in manifest.json. Caller-supplied Generation and
// CreatedAt are replaced with authoritative values.
func (s *StateStore) SaveBackfillPlan(pairIndex int, plan BackfillPlan) (BackfillPlan, error) {
	if s == nil {
		return BackfillPlan{}, ErrStoreClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return BackfillPlan{}, ErrStoreClosed
	}
	if s.readOnly {
		return BackfillPlan{}, ErrReadOnly
	}
	if pairIndex < 0 {
		return BackfillPlan{}, fmt.Errorf("invalid pair index %d: must be >= 0", pairIndex)
	}

	orderedCollections, err := validateAndSortCollections(plan.Collections)
	if err != nil {
		return BackfillPlan{}, fmt.Errorf("invalid %s: %w", backfillPlanLabel, err)
	}

	key := PairKey(pairIndex)
	activeEpoch := 1
	activeGen := 0
	if existing, ok := s.manifest.Pairs[key]; ok {
		activeEpoch = existing.ActiveEpoch
		activeGen = existing.ActiveBackfillPlanGen
	}
	if activeGen == math.MaxInt {
		return BackfillPlan{}, fmt.Errorf("pair %q backfill plan generation overflow", key)
	}
	nextGen := activeGen + 1

	now := normalizeBSONTime(time.Now())
	saved := BackfillPlan{
		Generation:  nextGen,
		CreatedAt:   now,
		Collections: orderedCollections,
	}
	encoded, err := marshalCanonicalExtJSONIndent(saved, backfillPlanLabel, nextGen)
	if err != nil {
		return BackfillPlan{}, err
	}

	if err := s.ensureEpochDirHierarchy(pairIndex, activeEpoch); err != nil {
		return BackfillPlan{}, err
	}

	// Phase 1: persist the candidate generation file atomically before flipping manifest.json.
	planPath := backfillPlanFilePath(s.epochDirPath(pairIndex, activeEpoch), nextGen)
	if err := writeFileAtomic(planPath, encoded); err != nil {
		return BackfillPlan{}, err
	}

	// Phase 2: commit ActiveBackfillPlanGen in manifest.json.
	nextManifest := cloneRunManifest(s.manifest)
	nextPair, ok := nextManifest.Pairs[key]
	if !ok {
		nextPair = newPairManifest(activeEpoch, 0, now)
	}
	nextPair.ActiveBackfillPlanGen = nextGen
	nextPair.UpdatedAt = now
	nextManifest.Pairs[key] = nextPair
	if err := s.persistManifestLocked(&nextManifest, now); err != nil {
		return BackfillPlan{}, err
	}
	s.manifest = nextManifest
	return saved, nil
}

// LoadBackfillPlan loads and strictly validates the active backfill split plan for
// pairIndex. It returns (zero, false, nil) when pairIndex is absent or has no saved
// plan yet, and fails closed on non-regular files, malformed Canonical Extended JSON,
// or schema invariant violations.
func (s *StateStore) LoadBackfillPlan(pairIndex int) (BackfillPlan, bool, error) {
	if s == nil {
		return BackfillPlan{}, false, ErrStoreClosed
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.closed {
		return BackfillPlan{}, false, ErrStoreClosed
	}
	if pairIndex < 0 {
		return BackfillPlan{}, false, fmt.Errorf("invalid pair index %d: must be >= 0", pairIndex)
	}

	pair, ok := s.manifest.Pairs[PairKey(pairIndex)]
	if !ok || pair.ActiveBackfillPlanGen == 0 {
		return BackfillPlan{}, false, nil
	}

	gen := pair.ActiveBackfillPlanGen
	path := backfillPlanFilePath(s.epochDirPath(pairIndex, pair.ActiveEpoch), gen)
	data, err := readRegularFile(path, backfillPlanLabel, gen)
	if err != nil {
		return BackfillPlan{}, false, err
	}

	base := filepath.Base(path)
	var loaded BackfillPlan
	if !unmarshalCanonicalExtJSON(data, &loaded) {
		return BackfillPlan{}, false, fmt.Errorf("parse %s %s (%q): invalid canonical Extended JSON", backfillPlanLabel, FormatGen(gen), base)
	}
	validated, err := validateLoadedBackfillPlan(loaded, gen, base)
	if err != nil {
		return BackfillPlan{}, false, err
	}
	return validated, true, nil
}

// AppendBackfillProgress validates entry and appends it as a single Canonical Extended
// JSON v2 line directly to pairIndex's active progress journal (progress-g<NNNN>.jsonl),
// lazily initializing the pair at epoch 1 and generation 1 if absent.
//
// Resume contract: LoadBackfillProgress tolerates at most one trailing truncated or
// corrupt line at EOF. Callers resuming a previously written generation after an
// unclean shutdown must call CompactBackfillProgress(pairIndex) before appending new
// entries so a prior truncated tail line cannot turn into fatal mid-file corruption on
// subsequent replay.
func (s *StateStore) AppendBackfillProgress(pairIndex int, entry ProgressEntry) error {
	if s == nil {
		return ErrStoreClosed
	}
	pw, err := s.getOrCreateProgressWriter(pairIndex)
	if err != nil {
		return err
	}

	normalized, err := validateProgressEntry(entry)
	if err != nil {
		return err
	}
	if normalized.UpdatedAt.IsZero() {
		normalized.UpdatedAt = normalizeBSONTime(time.Now())
	}
	line, err := marshalCanonicalExtJSONLine(normalized)
	if err != nil {
		return err
	}

	pw.mu.Lock()
	defer pw.mu.Unlock()
	if pw.closed {
		return ErrStoreClosed
	}

	activeEpoch, activeGen, epochDir, err := s.resolveOrInitProgressTarget(pairIndex)
	if err != nil {
		return err
	}
	if pw.file != nil && (pw.epoch != activeEpoch || pw.gen != activeGen) {
		if err := pw.closeLocked(); err != nil {
			return err
		}
	}
	if pw.file == nil {
		if err := s.ensureEpochDirHierarchy(pairIndex, activeEpoch); err != nil {
			return err
		}
		journalPath := progressJournalFilePath(epochDir, activeGen)
		f, err := openAppendRegularOwnerOnly(journalPath, activeGen)
		if err != nil {
			return err
		}
		pw.file = f
		pw.epoch = activeEpoch
		pw.gen = activeGen
	}

	n, err := pw.file.Write(line)
	if err != nil || n != len(line) {
		base := filepath.Base(pw.file.Name())
		_ = pw.closeLocked()
		if err != nil {
			return fmt.Errorf("write %s %s (%q): %w", progressJournalLabel, FormatGen(activeGen), base, err)
		}
		return fmt.Errorf("write %s %s (%q): %w", progressJournalLabel, FormatGen(activeGen), base, io.ErrShortWrite)
	}
	return nil
}

// SyncBackfillProgress flushes the currently open progress journal handle for pairIndex
// to disk. If no journal handle is currently open for pairIndex, SyncBackfillProgress
// returns nil without touching disk.
func (s *StateStore) SyncBackfillProgress(pairIndex int) error {
	if s == nil {
		return ErrStoreClosed
	}
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return ErrStoreClosed
	}
	if s.readOnly {
		s.mu.RUnlock()
		return ErrReadOnly
	}
	if pairIndex < 0 {
		s.mu.RUnlock()
		return fmt.Errorf("invalid pair index %d: must be >= 0", pairIndex)
	}
	pw := s.progressWriters[pairIndex]
	s.mu.RUnlock()

	if pw == nil {
		return nil
	}
	pw.mu.Lock()
	defer pw.mu.Unlock()
	if pw.closed || s.isClosed() {
		return ErrStoreClosed
	}
	if pw.file == nil {
		return nil
	}
	if err := pw.file.Sync(); err != nil {
		return fmt.Errorf("sync %s %s (%q): %w", progressJournalLabel, FormatGen(pw.gen), filepath.Base(pw.file.Name()), err)
	}
	return nil
}

// LoadBackfillProgress replays pairIndex's active progress snapshot and journal into a
// canonically sorted ProgressSnapshot. When pairIndex is not yet recorded in the
// manifest, it returns an empty generation-1 snapshot without modifying disk.
func (s *StateStore) LoadBackfillProgress(pairIndex int) (ProgressSnapshot, error) {
	if s == nil {
		return ProgressSnapshot{}, ErrStoreClosed
	}
	pw, err := s.getOrCreateProgressWriter(pairIndex)
	if err != nil {
		if !errors.Is(err, ErrReadOnly) {
			return ProgressSnapshot{}, err
		}
		existed, _, activeGen, epochDir, locErr := s.readProgressTarget(pairIndex, false)
		if locErr != nil {
			return ProgressSnapshot{}, locErr
		}
		if !existed {
			return emptyProgressSnapshot(1), nil
		}
		return replayProgressGeneration(epochDir, activeGen)
	}

	pw.mu.Lock()
	defer pw.mu.Unlock()
	if pw.closed {
		return ProgressSnapshot{}, ErrStoreClosed
	}
	existed, _, activeGen, epochDir, err := s.readProgressTarget(pairIndex, false)
	if err != nil {
		return ProgressSnapshot{}, err
	}
	if !existed {
		return emptyProgressSnapshot(1), nil
	}
	return replayProgressGeneration(epochDir, activeGen)
}

// CompactBackfillProgress replays pairIndex's active progress generation, closes any
// open journal handle, atomically writes the compacted state to
// progress-g<nextGen>.snapshot.json, and advances PairManifest.ActiveBackfillProgressGen
// in manifest.json. Prior generation files are left intact.
func (s *StateStore) CompactBackfillProgress(pairIndex int) (ProgressSnapshot, error) {
	if s == nil {
		return ProgressSnapshot{}, ErrStoreClosed
	}
	pw, err := s.getOrCreateProgressWriter(pairIndex)
	if err != nil {
		return ProgressSnapshot{}, err
	}

	pw.mu.Lock()
	defer pw.mu.Unlock()
	if pw.closed {
		return ProgressSnapshot{}, ErrStoreClosed
	}

	existed, activeEpoch, activeGen, epochDir, err := s.readProgressTarget(pairIndex, true)
	if err != nil {
		return ProgressSnapshot{}, err
	}
	key := PairKey(pairIndex)
	if activeGen == math.MaxInt {
		return ProgressSnapshot{}, fmt.Errorf("pair %q backfill progress generation overflow", key)
	}
	nextGen := activeGen + 1

	replayed := emptyProgressSnapshot(activeGen)
	if existed {
		replayed, err = replayProgressGeneration(epochDir, activeGen)
		if err != nil {
			return ProgressSnapshot{}, err
		}
	}

	if err := pw.closeLocked(); err != nil {
		return ProgressSnapshot{}, err
	}

	now := normalizeBSONTime(time.Now())
	snapshotUpdatedAt := now
	if !replayed.UpdatedAt.IsZero() && replayed.UpdatedAt.After(snapshotUpdatedAt) {
		snapshotUpdatedAt = replayed.UpdatedAt
	}
	compacted := ProgressSnapshot{
		Generation: nextGen,
		UpdatedAt:  snapshotUpdatedAt,
		Splits:     replayed.Splits,
	}
	encoded, err := marshalCanonicalExtJSONIndent(compacted, progressSnapshotLabel, nextGen)
	if err != nil {
		return ProgressSnapshot{}, err
	}

	if err := s.ensureEpochDirHierarchy(pairIndex, activeEpoch); err != nil {
		return ProgressSnapshot{}, err
	}

	// Phase 1: write the compacted snapshot atomically before updating manifest.json.
	snapshotPath := progressSnapshotFilePath(epochDir, nextGen)
	if err := writeFileAtomic(snapshotPath, encoded); err != nil {
		return ProgressSnapshot{}, err
	}

	// Phase 2: verify the active epoch/generation did not shift while unlocked and commit.
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ProgressSnapshot{}, ErrStoreClosed
	}
	if s.readOnly {
		return ProgressSnapshot{}, ErrReadOnly
	}
	nextManifest := cloneRunManifest(s.manifest)
	nextPair, ok := nextManifest.Pairs[key]
	gotEpoch, gotGen := 1, 1
	if ok {
		gotEpoch = nextPair.ActiveEpoch
		gotGen = nextPair.ActiveBackfillProgressGen
	}
	if gotEpoch != activeEpoch || gotGen != activeGen {
		return ProgressSnapshot{}, fmt.Errorf(
			"pair %q backfill progress modified concurrently during compaction: got %s/%s, want %s/%s",
			key,
			FormatEpoch(gotEpoch),
			FormatGen(gotGen),
			FormatEpoch(activeEpoch),
			FormatGen(activeGen),
		)
	}
	if !ok {
		nextPair = newPairManifest(activeEpoch, 0, now)
	}
	nextPair.ActiveBackfillProgressGen = nextGen
	nextPair.UpdatedAt = now
	nextManifest.Pairs[key] = nextPair
	if err := s.persistManifestLocked(&nextManifest, now); err != nil {
		return ProgressSnapshot{}, err
	}
	s.manifest = nextManifest
	return compacted, nil
}

func (s *StateStore) isClosed() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.closed
}

func (s *StateStore) readProgressTarget(pairIndex int, requireWritable bool) (existed bool, activeEpoch, activeGen int, epochDir string, err error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.closed {
		return false, 0, 0, "", ErrStoreClosed
	}
	if requireWritable && s.readOnly {
		return false, 0, 0, "", ErrReadOnly
	}
	if pairIndex < 0 {
		return false, 0, 0, "", fmt.Errorf("invalid pair index %d: must be >= 0", pairIndex)
	}
	if pair, ok := s.manifest.Pairs[PairKey(pairIndex)]; ok {
		return true, pair.ActiveEpoch, pair.ActiveBackfillProgressGen, s.epochDirPath(pairIndex, pair.ActiveEpoch), nil
	}
	return false, 1, 1, s.epochDirPath(pairIndex, 1), nil
}

func (s *StateStore) resolveOrInitProgressTarget(pairIndex int) (activeEpoch, activeGen int, epochDir string, err error) {
	key := PairKey(pairIndex)

	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return 0, 0, "", ErrStoreClosed
	}
	if s.readOnly {
		s.mu.RUnlock()
		return 0, 0, "", ErrReadOnly
	}
	if pair, ok := s.manifest.Pairs[key]; ok {
		epoch := pair.ActiveEpoch
		gen := pair.ActiveBackfillProgressGen
		dir := s.epochDirPath(pairIndex, epoch)
		s.mu.RUnlock()
		return epoch, gen, dir, nil
	}
	s.mu.RUnlock()

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, 0, "", ErrStoreClosed
	}
	if s.readOnly {
		return 0, 0, "", ErrReadOnly
	}
	if pair, ok := s.manifest.Pairs[key]; ok {
		return pair.ActiveEpoch, pair.ActiveBackfillProgressGen, s.epochDirPath(pairIndex, pair.ActiveEpoch), nil
	}

	now := normalizeBSONTime(time.Now())
	pair := newPairManifest(1, 0, now)
	if err := s.ensureEpochDirHierarchy(pairIndex, pair.ActiveEpoch); err != nil {
		return 0, 0, "", err
	}
	nextManifest := cloneRunManifest(s.manifest)
	nextManifest.Pairs[key] = pair
	if err := s.persistManifestLocked(&nextManifest, now); err != nil {
		return 0, 0, "", err
	}
	s.manifest = nextManifest
	return pair.ActiveEpoch, pair.ActiveBackfillProgressGen, s.epochDirPath(pairIndex, pair.ActiveEpoch), nil
}

func backfillPlanFilePath(epochDir string, gen int) string {
	return filepath.Join(epochDir, backfillPlanFilePrefix+FormatGen(gen)+backfillPlanFileSuffix)
}

func progressSnapshotFilePath(epochDir string, gen int) string {
	return filepath.Join(epochDir, progressFilePrefix+FormatGen(gen)+progressSnapshotFileSuffix)
}

func progressJournalFilePath(epochDir string, gen int) string {
	return filepath.Join(epochDir, progressFilePrefix+FormatGen(gen)+progressJournalFileSuffix)
}

func emptyProgressSnapshot(gen int) ProgressSnapshot {
	return ProgressSnapshot{
		Generation: gen,
		Splits:     []SplitProgressState{},
	}
}

// normalizeBSONTime preserves zero time.Time{} unchanged and truncates non-zero instants
// via time.UnixMilli(t.UnixMilli()).UTC() (also stripping any monotonic clock reading)
// to match BSON DateTime millisecond storage in mongo-driver v1.
func normalizeBSONTime(t time.Time) time.Time {
	if t.IsZero() {
		return time.Time{}
	}
	return time.UnixMilli(t.UnixMilli()).UTC()
}

func marshalCanonicalExtJSONIndent(val any, label string, gen int) ([]byte, error) {
	encoded, err := bson.MarshalExtJSONIndent(val, true, false, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("marshal %s %s: failed to encode canonical Extended JSON", label, FormatGen(gen))
	}
	return append(encoded, '\n'), nil
}

func marshalCanonicalExtJSONLine(val any) ([]byte, error) {
	encoded, err := bson.MarshalExtJSON(val, true, false)
	if err != nil {
		return nil, errors.New("marshal backfill progress entry: failed to encode canonical Extended JSON")
	}
	if bytes.ContainsAny(encoded, "\r\n") {
		return nil, errors.New("marshal backfill progress entry: encoded output contains line break")
	}
	return append(encoded, '\n'), nil
}

// unmarshalCanonicalExtJSON enforces a single top-level JSON object with no trailing
// bytes before decoding via MongoDB Canonical Extended JSON v2.
func unmarshalCanonicalExtJSON(data []byte, dst any) bool {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || trimmed[0] != '{' || !json.Valid(trimmed) {
		return false
	}
	return bson.UnmarshalExtJSON(trimmed, true, dst) == nil
}

func validateAndSortTypeBoundaries(boundaries []TypeRangeBoundary, scope, fieldName string) ([]TypeRangeBoundary, error) {
	out := make([]TypeRangeBoundary, 0, len(boundaries))
	seen := make(map[BSONType]struct{}, len(boundaries))
	for i, tb := range boundaries {
		if tb.BSONType == "" {
			return nil, fmt.Errorf("%s %s[%d] has missing bsonType", scope, fieldName, i)
		}
		if !tb.BSONType.IsValid() {
			return nil, fmt.Errorf("%s %s[%d] has invalid bsonType", scope, fieldName, i)
		}
		if _, dup := seen[tb.BSONType]; dup {
			return nil, fmt.Errorf("%s %s[%d] has duplicate bsonType %q", scope, fieldName, i, tb.BSONType)
		}
		seen[tb.BSONType] = struct{}{}
		out = append(out, tb)
	}
	slices.SortFunc(out, func(a, b TypeRangeBoundary) int {
		return cmp.Compare(a.BSONType, b.BSONType)
	})
	return out, nil
}

func validateAndSortCollections(collections []CollectionPlan) ([]CollectionPlan, error) {
	ordered := make([]CollectionPlan, 0, len(collections))
	seen := make(map[collectionKey]struct{}, len(collections))
	for i, col := range collections {
		validated, err := validateAndSortCollectionPlan(i, col)
		if err != nil {
			return nil, err
		}
		key := collectionKey{database: validated.Database, collection: validated.Collection}
		if _, dup := seen[key]; dup {
			return nil, fmt.Errorf("collection[%d] is a duplicate collection entry", i)
		}
		seen[key] = struct{}{}
		ordered = append(ordered, validated)
	}
	slices.SortFunc(ordered, func(a, b CollectionPlan) int {
		if c := cmp.Compare(a.Database, b.Database); c != 0 {
			return c
		}
		return cmp.Compare(a.Collection, b.Collection)
	})
	return ordered, nil
}

func validateAndSortCollectionPlan(colIndex int, col CollectionPlan) (CollectionPlan, error) {
	if strings.TrimSpace(col.Database) == "" {
		return CollectionPlan{}, fmt.Errorf("collection[%d] has empty database", colIndex)
	}
	if strings.TrimSpace(col.Collection) == "" {
		return CollectionPlan{}, fmt.Errorf("collection[%d] has empty collection", colIndex)
	}
	if col.TotalSplits < 0 {
		return CollectionPlan{}, fmt.Errorf("collection[%d] has invalid totalSplits %d: must be >= 0", colIndex, col.TotalSplits)
	}
	if col.ConfigMaxSplits < 0 {
		return CollectionPlan{}, fmt.Errorf("collection[%d] has invalid configMaxSplits %d: must be >= 0", colIndex, col.ConfigMaxSplits)
	}
	// Verify count before allocating so malformed totalSplits cannot trigger oversized allocations.
	if len(col.Splits) != col.TotalSplits {
		return CollectionPlan{}, fmt.Errorf("collection[%d] split count mismatch: got %d, want %d", colIndex, len(col.Splits), col.TotalSplits)
	}

	orderedSplits := make([]SplitSpec, col.TotalSplits)
	seenSplits := make([]bool, col.TotalSplits)
	for i, sp := range col.Splits {
		if sp.PartitionIndex < 0 || sp.PartitionIndex >= col.TotalSplits {
			return CollectionPlan{}, fmt.Errorf("collection[%d] splits[%d] has invalid partitionIndex %d: must be in [0, %d)", colIndex, i, sp.PartitionIndex, col.TotalSplits)
		}
		if seenSplits[sp.PartitionIndex] {
			return CollectionPlan{}, fmt.Errorf("collection[%d] has duplicate partitionIndex %d", colIndex, sp.PartitionIndex)
		}
		scope := fmt.Sprintf("collection[%d] split %d", colIndex, sp.PartitionIndex)
		boundaries, err := validateAndSortTypeBoundaries(sp.TypeBoundaries, scope, "typeBoundaries")
		if err != nil {
			return CollectionPlan{}, err
		}
		seenSplits[sp.PartitionIndex] = true
		orderedSplits[sp.PartitionIndex] = SplitSpec{
			PartitionIndex: sp.PartitionIndex,
			TypeBoundaries: boundaries,
		}
	}
	return CollectionPlan{
		Database:        col.Database,
		Collection:      col.Collection,
		TotalSplits:     col.TotalSplits,
		ConfigMaxSplits: col.ConfigMaxSplits,
		Splits:          orderedSplits,
	}, nil
}

func validateLoadedBackfillPlan(loaded BackfillPlan, expectedGen int, base string) (BackfillPlan, error) {
	genLabel := FormatGen(expectedGen)
	if loaded.Generation != expectedGen {
		return BackfillPlan{}, fmt.Errorf("invalid %s %s (%q): generation mismatch: got %d, want %d", backfillPlanLabel, genLabel, base, loaded.Generation, expectedGen)
	}
	if loaded.CreatedAt.IsZero() {
		return BackfillPlan{}, fmt.Errorf("invalid %s %s (%q): missing createdAt timestamp", backfillPlanLabel, genLabel, base)
	}
	orderedCollections, err := validateAndSortCollections(loaded.Collections)
	if err != nil {
		return BackfillPlan{}, fmt.Errorf("invalid %s %s (%q): %w", backfillPlanLabel, genLabel, base, err)
	}
	return BackfillPlan{
		Generation:  loaded.Generation,
		CreatedAt:   normalizeBSONTime(loaded.CreatedAt),
		Collections: orderedCollections,
	}, nil
}

func validateProgressEntry(entry ProgressEntry) (ProgressEntry, error) {
	if strings.TrimSpace(entry.Database) == "" {
		return ProgressEntry{}, errors.New("backfill progress entry has empty database")
	}
	if strings.TrimSpace(entry.Collection) == "" {
		return ProgressEntry{}, errors.New("backfill progress entry has empty collection")
	}
	if entry.PartitionIndex < 0 {
		return ProgressEntry{}, fmt.Errorf("backfill progress entry has invalid partitionIndex %d: must be >= 0", entry.PartitionIndex)
	}
	if entry.BSONType == "" {
		if entry.LastID != nil {
			return ProgressEntry{}, errors.New("backfill progress entry specifies lastId without bsonType")
		}
	} else if !entry.BSONType.IsValid() {
		return ProgressEntry{}, errors.New("backfill progress entry has invalid bsonType")
	}
	if entry.ApproximateDocsMigrated < 0 {
		return ProgressEntry{}, fmt.Errorf("backfill progress entry has invalid approximateDocsMigrated %d: must be >= 0", entry.ApproximateDocsMigrated)
	}
	entry.UpdatedAt = normalizeBSONTime(entry.UpdatedAt)
	return entry, nil
}

func replayProgressGeneration(epochDir string, gen int) (ProgressSnapshot, error) {
	splits := make(map[splitKey]*splitMergeState)
	var latestUpdatedAt time.Time

	snapshotPath := progressSnapshotFilePath(epochDir, gen)
	if err := seedProgressFromSnapshot(snapshotPath, gen, splits, &latestUpdatedAt); err != nil {
		return ProgressSnapshot{}, err
	}

	journalPath := progressJournalFilePath(epochDir, gen)
	if err := applyProgressJournal(journalPath, gen, splits, &latestUpdatedAt); err != nil {
		return ProgressSnapshot{}, err
	}

	return ProgressSnapshot{
		Generation: gen,
		UpdatedAt:  latestUpdatedAt,
		Splits:     buildSortedSplitStates(splits),
	}, nil
}

func seedProgressFromSnapshot(path string, expectedGen int, splits map[splitKey]*splitMergeState, latestUpdatedAt *time.Time) error {
	data, found, err := readRegularFileOrNotExist(path, progressSnapshotLabel, expectedGen)
	if err != nil {
		return err
	}
	base := filepath.Base(path)
	genLabel := FormatGen(expectedGen)
	if !found {
		if expectedGen > 1 {
			return fmt.Errorf("%s %s (%q) is missing: %w", progressSnapshotLabel, genLabel, base, os.ErrNotExist)
		}
		return nil
	}

	var loaded ProgressSnapshot
	if !unmarshalCanonicalExtJSON(data, &loaded) {
		return fmt.Errorf("parse %s %s (%q): invalid canonical Extended JSON", progressSnapshotLabel, genLabel, base)
	}
	if loaded.Generation != expectedGen {
		return fmt.Errorf("invalid %s %s (%q): generation mismatch: got %d, want %d", progressSnapshotLabel, genLabel, base, loaded.Generation, expectedGen)
	}

	*latestUpdatedAt = normalizeBSONTime(loaded.UpdatedAt)
	for i, st := range loaded.Splits {
		if strings.TrimSpace(st.Database) == "" {
			return fmt.Errorf("invalid %s %s (%q): splits[%d] has empty database", progressSnapshotLabel, genLabel, base, i)
		}
		if strings.TrimSpace(st.Collection) == "" {
			return fmt.Errorf("invalid %s %s (%q): splits[%d] has empty collection", progressSnapshotLabel, genLabel, base, i)
		}
		if st.PartitionIndex < 0 {
			return fmt.Errorf("invalid %s %s (%q): splits[%d] has invalid partitionIndex %d: must be >= 0", progressSnapshotLabel, genLabel, base, i, st.PartitionIndex)
		}
		if st.ApproximateDocsMigrated < 0 {
			return fmt.Errorf("invalid %s %s (%q): splits[%d] has invalid approximateDocsMigrated %d: must be >= 0", progressSnapshotLabel, genLabel, base, i, st.ApproximateDocsMigrated)
		}
		key := splitKey{
			database:       st.Database,
			collection:     st.Collection,
			partitionIndex: st.PartitionIndex,
		}
		if _, dup := splits[key]; dup {
			return fmt.Errorf("invalid %s %s (%q): splits[%d] duplicates partitionIndex %d", progressSnapshotLabel, genLabel, base, i, st.PartitionIndex)
		}
		boundaries, err := validateAndSortTypeBoundaries(st.TypeProgress, fmt.Sprintf("splits[%d]", i), "typeProgress")
		if err != nil {
			return fmt.Errorf("invalid %s %s (%q): %w", progressSnapshotLabel, genLabel, base, err)
		}
		typeMap := make(map[BSONType]TypeRangeBoundary, len(boundaries))
		for _, tb := range boundaries {
			typeMap[tb.BSONType] = tb
		}
		updatedAt := normalizeBSONTime(st.UpdatedAt)
		if !updatedAt.IsZero() && (latestUpdatedAt.IsZero() || updatedAt.After(*latestUpdatedAt)) {
			*latestUpdatedAt = updatedAt
		}
		splits[key] = &splitMergeState{
			database:                st.Database,
			collection:              st.Collection,
			partitionIndex:          st.PartitionIndex,
			typeProgress:            typeMap,
			approximateDocsMigrated: st.ApproximateDocsMigrated,
			completed:               st.Completed,
			updatedAt:               updatedAt,
		}
	}
	return nil
}

func applyProgressJournal(path string, gen int, splits map[splitKey]*splitMergeState, latestUpdatedAt *time.Time) error {
	f, found, err := openRegularFileOrNotExist(path, progressJournalLabel, gen)
	if err != nil {
		return err
	}
	if !found {
		return nil
	}
	defer func() {
		_ = f.Close()
	}()

	base := filepath.Base(path)
	genLabel := FormatGen(gen)
	reader := bufio.NewReader(f)
	lineNum := 0
	var pendingCorruptErr error

	for atEOF := false; !atEOF; {
		rawBytes, readErr := reader.ReadBytes('\n')
		atEOF = errors.Is(readErr, io.EOF)
		if readErr != nil && !atEOF {
			return fmt.Errorf("read %s %s (%q) at line %d: %w", progressJournalLabel, genLabel, base, lineNum+1, readErr)
		}
		if len(rawBytes) == 0 {
			continue
		}

		lineNum++
		line := bytes.TrimRight(rawBytes, "\r\n")
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		if pendingCorruptErr != nil {
			return pendingCorruptErr
		}

		var entry ProgressEntry
		if !unmarshalCanonicalExtJSON(line, &entry) {
			pendingCorruptErr = fmt.Errorf("parse %s %s (%q) at line %d: invalid canonical Extended JSON entry", progressJournalLabel, genLabel, base, lineNum)
			continue
		}
		validated, err := validateProgressEntry(entry)
		if err != nil {
			pendingCorruptErr = fmt.Errorf("invalid %s %s (%q) at line %d: %w", progressJournalLabel, genLabel, base, lineNum, err)
			continue
		}
		mergeProgressEntry(splits, validated, latestUpdatedAt)
	}
	return nil
}

func mergeProgressEntry(splits map[splitKey]*splitMergeState, entry ProgressEntry, latestUpdatedAt *time.Time) {
	key := splitKey{
		database:       entry.Database,
		collection:     entry.Collection,
		partitionIndex: entry.PartitionIndex,
	}
	st, ok := splits[key]
	if !ok {
		st = &splitMergeState{
			database:       entry.Database,
			collection:     entry.Collection,
			partitionIndex: entry.PartitionIndex,
			typeProgress:   make(map[BSONType]TypeRangeBoundary),
		}
		splits[key] = st
	}
	if entry.BSONType != "" {
		tb, exists := st.typeProgress[entry.BSONType]
		if !exists {
			tb = TypeRangeBoundary{BSONType: entry.BSONType}
		}
		if entry.LastID != nil {
			tb.SavedLastID = entry.LastID
		}
		st.typeProgress[entry.BSONType] = tb
	}
	if entry.ApproximateDocsMigrated > st.approximateDocsMigrated {
		st.approximateDocsMigrated = entry.ApproximateDocsMigrated
	}
	st.completed = st.completed || entry.Completed
	if !entry.UpdatedAt.IsZero() {
		st.updatedAt = entry.UpdatedAt
		if latestUpdatedAt.IsZero() || entry.UpdatedAt.After(*latestUpdatedAt) {
			*latestUpdatedAt = entry.UpdatedAt
		}
	}
}

func buildSortedSplitStates(splits map[splitKey]*splitMergeState) []SplitProgressState {
	out := make([]SplitProgressState, 0, len(splits))
	for _, st := range splits {
		typeProgress := make([]TypeRangeBoundary, 0, len(st.typeProgress))
		for _, tb := range st.typeProgress {
			typeProgress = append(typeProgress, tb)
		}
		slices.SortFunc(typeProgress, func(a, b TypeRangeBoundary) int {
			return cmp.Compare(a.BSONType, b.BSONType)
		})
		out = append(out, SplitProgressState{
			Database:                st.database,
			Collection:              st.collection,
			PartitionIndex:          st.partitionIndex,
			TypeProgress:            typeProgress,
			ApproximateDocsMigrated: st.approximateDocsMigrated,
			Completed:               st.completed,
			UpdatedAt:               st.updatedAt,
		})
	}
	slices.SortFunc(out, func(a, b SplitProgressState) int {
		if c := cmp.Compare(a.Database, b.Database); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Collection, b.Collection); c != 0 {
			return c
		}
		return cmp.Compare(a.PartitionIndex, b.PartitionIndex)
	})
	return out
}

func readRegularFile(path, label string, gen int) ([]byte, error) {
	data, found, err := readRegularFileOrNotExist(path, label, gen)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, fmt.Errorf("read %s %s (%q): %w", label, FormatGen(gen), filepath.Base(path), os.ErrNotExist)
	}
	return data, nil
}

func readRegularFileOrNotExist(path, label string, gen int) ([]byte, bool, error) {
	f, found, err := openRegularFileOrNotExist(path, label, gen)
	if err != nil || !found {
		return nil, found, err
	}
	defer func() {
		_ = f.Close()
	}()
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, false, fmt.Errorf("read %s %s (%q): %w", label, FormatGen(gen), filepath.Base(path), err)
	}
	return data, true, nil
}

func openRegularFileOrNotExist(path, label string, gen int) (*os.File, bool, error) {
	base := filepath.Base(path)
	genLabel := FormatGen(gen)
	lInfo, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("lstat %s %s (%q): %w", label, genLabel, base, err)
	}
	if !lInfo.Mode().IsRegular() {
		return nil, false, fmt.Errorf("%s %s (%q) is not a regular file", label, genLabel, base)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, false, fmt.Errorf("open %s %s (%q): %w", label, genLabel, base, err)
	}
	fInfo, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, false, fmt.Errorf("stat open %s %s (%q): %w", label, genLabel, base, err)
	}
	if !fInfo.Mode().IsRegular() || !os.SameFile(lInfo, fInfo) {
		_ = f.Close()
		return nil, false, fmt.Errorf("%s %s (%q) is not the same regular file after open", label, genLabel, base)
	}
	return f, true, nil
}

func openAppendRegularOwnerOnly(path string, gen int) (*os.File, error) {
	base := filepath.Base(path)
	genLabel := FormatGen(gen)

	lInfo, err := os.Lstat(path)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("lstat %s %s (%q): %w", progressJournalLabel, genLabel, base, err)
		}
	} else if !lInfo.Mode().IsRegular() {
		return nil, fmt.Errorf("%s %s (%q) is not a regular file", progressJournalLabel, genLabel, base)
	}

	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, FilePerm)
	if err != nil {
		return nil, fmt.Errorf("open %s %s (%q): %w", progressJournalLabel, genLabel, base, err)
	}

	lInfo2, err := os.Lstat(path)
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("re-lstat %s %s (%q): %w", progressJournalLabel, genLabel, base, err)
	}
	fInfo, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("stat open %s %s (%q): %w", progressJournalLabel, genLabel, base, err)
	}
	if !lInfo2.Mode().IsRegular() || !fInfo.Mode().IsRegular() || !os.SameFile(lInfo2, fInfo) {
		_ = f.Close()
		return nil, fmt.Errorf("%s %s (%q) is not the same regular file after open", progressJournalLabel, genLabel, base)
	}

	if err := ensureOwnerOnlyOpenFile(f); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}
