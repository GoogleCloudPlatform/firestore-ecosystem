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

package verify

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/state"
	pkgconfig "github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/db"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/migration"
)

// CollectionPair maps a source collection name to its target collection name.
type CollectionPair struct {
	Source string
	Target string
}

// defaultPartitionSampleSize is the number of documents sampled by
// CollectionPartitioner ($sample) to estimate _id distribution and choose
// balanced slice boundaries (matching FireSync's backfill default). It only
// affects slice planning, not how many documents are verified (SamplePercent).
const defaultPartitionSampleSize = 1000

// Options holds runtime parameters for a verification run.
type Options struct {
	RunID                      string
	OutputDir                  string // Optional base output directory (defaults to <stateDir>/verify)
	Workers                    int
	BatchSize                  int
	MaxPartitionsPerCollection int
	MinDocsPerPartition        int
	SamplePercent              int
	MaxMismatches              int
	Comparator                 SliceComparator // Optional custom slice comparison algorithm (defaults to BatchInIDComparator)
}

// OptionsFromConfig constructs verifier Options from FireSync's v1 SyncConfig.Verify settings.
func OptionsFromConfig(cfg *config.SyncConfig) Options {
	v := cfg.Verify
	return Options{
		Workers:                    v.Workers,
		BatchSize:                  v.BatchSize,
		MaxPartitionsPerCollection: v.MaxPartitionsPerCollection,
		MinDocsPerPartition:        v.MinDocsPerPartition,
		SamplePercent:              v.SamplePercent,
		MaxMismatches:              v.MaxMismatches,
	}
}

// Verifier orchestrates parallel per-slice ID verification directly inside FireSync:
//  1. Plan non-overlapping _id slices via migration.CollectionPartitioner.
//  2. Delegate each slice comparison to the configured SliceComparator (default: BatchInIDComparator).
//  3. Aggregate slice counts and write collection_stats.jsonl and validation_summary.json.
type Verifier struct {
	cfg        *config.SyncConfig
	opts       Options
	log        *logger.Logger
	comparator SliceComparator
}

// New creates a new Verifier instance.
func New(cfg *config.SyncConfig, opts Options, log *logger.Logger) *Verifier {
	if log == nil {
		log = logger.New()
	}
	if opts.Workers <= 0 {
		opts.Workers = 32
	}
	if opts.BatchSize <= 0 {
		opts.BatchSize = 1000
	}
	if opts.MaxPartitionsPerCollection <= 0 {
		opts.MaxPartitionsPerCollection = 512
	}
	if opts.MinDocsPerPartition <= 0 {
		opts.MinDocsPerPartition = 25000
	}
	if opts.SamplePercent < 0 || opts.SamplePercent > 100 {
		opts.SamplePercent = config.DefaultVerifySamplePercent
	}
	if opts.RunID == "" {
		opts.RunID = generateRunID(time.Now().UTC(), rand.Reader)
	}
	comp := opts.Comparator
	if comp == nil {
		comp = NewBatchInIDComparator(opts.BatchSize, opts.SamplePercent)
	}
	return &Verifier{cfg: cfg, opts: opts, log: log, comparator: comp}
}

type sliceWork struct {
	sliceID string
	filter  bson.D
}

type mismatchTracker struct {
	limit   int64
	count   atomic.Int64
	reached atomic.Bool
	cancel  context.CancelFunc
}

func newMismatchTracker(limit int, cancel context.CancelFunc) *mismatchTracker {
	if limit <= 0 {
		return nil
	}
	return &mismatchTracker{
		limit:  int64(limit),
		cancel: cancel,
	}
}

func (m *mismatchTracker) add(n int64) bool {
	if m == nil || n <= 0 {
		return false
	}
	if m.count.Add(n) >= m.limit {
		m.reached.Store(true)
		if m.cancel != nil {
			m.cancel()
		}
		return true
	}
	return false
}

func (m *mismatchTracker) exceeded() bool {
	return m != nil && m.reached.Load()
}

// Run executes ID-only verification across all configured DatabasePairs and writes
// validation_summary.json and collection_stats.jsonl.
func (v *Verifier) Run(ctx context.Context) (*ValidationSummary, error) {
	if v.cfg == nil {
		return nil, fmt.Errorf("verifier config must not be nil")
	}
	startTime := time.Now().UTC()
	outputDir := v.opts.OutputDir
	if strings.TrimSpace(outputDir) == "" {
		outputDir = filepath.Join(state.ResolveDir(v.cfg.Spec.StateDir), DefaultOutputSubdir)
	}
	writer, err := NewReportWriter(outputDir, v.opts.RunID)
	if err != nil {
		return nil, err
	}
	v.log.Infof("Starting FireSync ID verification (runId=%s, workers=%d, batchSize=%d, samplePercent=%d, output=%s)",
		v.opts.RunID, v.opts.Workers, v.opts.BatchSize, v.opts.SamplePercent, writer.RunDir())

	const defaultTargetMaxPoolSize = 256
	poolSize := uint64(max(v.opts.Workers*2, defaultTargetMaxPoolSize))
	var allStats []CollectionStat

	summary := &ValidationSummary{
		RunID:          v.opts.RunID,
		SourceDatabase: v.cfg.Spec.Source.Database,
		TargetDatabase: v.cfg.Spec.Target.Database,
		Status:         StatusMatch,
		StartTimestamp: startTime,
	}

	if ctx.Err() != nil {
		summary.Status = StatusIncomplete
	} else {
		srcURI, err := readConnectionStringFile(v.cfg.Spec.Source.ConnectionStringFile)
		if err != nil {
			return nil, fmt.Errorf("source connection string file failed: %w", err)
		}
		if err := validateEndpointTransport("source", srcURI); err != nil {
			return nil, err
		}
		tgtURI, err := readConnectionStringFile(v.cfg.Spec.Target.ConnectionStringFile)
		if err != nil {
			return nil, fmt.Errorf("target connection string file failed: %w", err)
		}
		if err := validateEndpointTransport("target", tgtURI); err != nil {
			return nil, err
		}

		srcConn, err := db.NewMongoDB(srcURI, v.cfg.Spec.Source.Database, 4, poolSize, 0, nil, v.log)
		if err != nil {
			return nil, fmt.Errorf("source connection failed: %w", err)
		}
		defer closeConnections(srcConn)

		tgtConn, err := db.NewMongoDB(tgtURI, v.cfg.Spec.Target.Database, 4, poolSize, 0, nil, v.log)
		if err != nil {
			return nil, fmt.Errorf("target connection failed: %w", err)
		}
		defer closeConnections(tgtConn)

		srcMongo := srcConn.GetClient().Database(v.cfg.Spec.Source.Database)
		tgtMongo := tgtConn.GetClient().Database(v.cfg.Spec.Target.Database)

		collections, err := resolveCollections(ctx, srcMongo, v.cfg.Spec.Collections)
		if err != nil {
			return nil, fmt.Errorf("collection discovery failed: %w", err)
		}

		runCtx, cancelRun := context.WithCancel(ctx)
		defer cancelRun()
		tracker := newMismatchTracker(v.opts.MaxMismatches, cancelRun)
		compTracksBatches := false
		if batchComp, ok := v.comparator.(*BatchInIDComparator); ok && tracker != nil {
			batchComp.onMismatch = tracker.add
			defer func() { batchComp.onMismatch = nil }()
			compTracksBatches = true
		}

		for _, cp := range collections {
			if ctx.Err() != nil {
				summary.Status = StatusIncomplete
				break
			}
			if tracker.exceeded() {
				v.log.Warnf("Stopping verification early: reached maxMismatches limit (%d)", v.opts.MaxMismatches)
				break
			}
			stat := v.verifyCollection(ctx, runCtx, srcMongo, tgtMongo, cp, tracker, compTracksBatches)
			allStats = append(allStats, stat)

			summary.TotalCollections++
			summary.TotalSourceDocs += stat.SourceDocCount
			summary.TotalTargetDocs += stat.TargetDocCount
			summary.TotalMatchedDocs += stat.MatchedDocCount
			summary.TotalMismatchedDocs += stat.MismatchedDocCount
			summary.TotalMissingInTarget += stat.MissingInTarget
			summary.TotalExtraInTarget += stat.ExtraInTarget
			switch stat.Status {
			case StatusMatch:
				summary.MatchedCollections++
			case StatusMismatch:
				summary.MismatchedCollections++
			default:
				summary.IncompleteCollections++
			}
		}
	}

	summary.EndTimestamp = time.Now().UTC()
	if summary.IncompleteCollections > 0 || ctx.Err() != nil {
		summary.Status = StatusIncomplete
	} else if summary.MismatchedCollections > 0 {
		summary.Status = StatusMismatch
	}

	if err := writer.WriteCollectionStats(allStats); err != nil {
		return summary, err
	}
	if err := writer.WriteSummary(summary); err != nil {
		return summary, err
	}

	v.log.Infof("Verification finished: status=%s collections=%d matched_docs=%d missing=%d extra=%d summary=%s/validation_summary.json",
		summary.Status, summary.TotalCollections, summary.TotalMatchedDocs,
		summary.TotalMissingInTarget, summary.TotalExtraInTarget, writer.RunDir())
	return summary, nil
}

func (v *Verifier) verifyCollection(
	parentCtx context.Context,
	runCtx context.Context,
	srcDB *mongo.Database,
	tgtDB *mongo.Database,
	cp CollectionPair,
	tracker *mismatchTracker,
	compTracksBatches bool,
) CollectionStat {
	if v.opts.SamplePercent == 0 {
		return v.verifyCollectionCountOnly(parentCtx, runCtx, srcDB, tgtDB, cp, tracker)
	}

	collStart := time.Now().UTC()
	srcColl := srcDB.Collection(cp.Source)
	tgtColl := tgtDB.Collection(cp.Target)

	partitioner := migration.NewCollectionPartitioner(
		srcColl,
		v.log,
		v.opts.MaxPartitionsPerCollection,
		v.opts.MinDocsPerPartition,
		defaultPartitionSampleSize,
		"auto",
	)
	filters, err := partitioner.Partition(runCtx)
	if err != nil {
		v.log.Warnf("Partitioning %s.%s failed (%v); falling back to single slice", srcDB.Name(), cp.Source, err)
		filters = []bson.D{{}}
	}
	filters = normalizeVerificationFilters(filters)

	workCh := make(chan sliceWork, len(filters))
	for i, f := range filters {
		workCh <- sliceWork{
			sliceID: fmt.Sprintf("%s#slice-%04d", cp.Source, i),
			filter:  f,
		}
	}
	close(workCh)

	var (
		mu     sync.Mutex
		wg     sync.WaitGroup
		failed int
		stat   = CollectionStat{
			RunID:            v.opts.RunID,
			SourceDatabase:   srcDB.Name(),
			TargetDatabase:   tgtDB.Name(),
			SourceCollection: cp.Source,
			TargetCollection: cp.Target,
			StartTimestamp:   collStart,
		}
	)

	numWorkers := min(v.opts.Workers, len(filters))
	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for work := range workCh {
				if tracker.exceeded() && parentCtx.Err() == nil {
					return
				}
				if runCtx.Err() != nil {
					mu.Lock()
					failed++
					mu.Unlock()
					return
				}
				out := v.comparator.CompareSlice(runCtx, srcColl, tgtColl, work.filter)
				if out.Err != nil {
					if tracker.exceeded() && parentCtx.Err() == nil {
						return
					}
					v.log.Errorf("Slice %s failed: %v", work.sliceID, out.Err)
					mu.Lock()
					failed++
					mu.Unlock()
					continue
				}
				sliceMismatches := out.Missing + out.Extra
				mu.Lock()
				stat.SourceDocCount += out.SourceCount
				stat.TargetDocCount += out.TargetCount
				stat.MatchedDocCount += out.Matched
				stat.MissingInTarget += out.Missing
				stat.ExtraInTarget += out.Extra
				stat.MismatchedDocCount += sliceMismatches
				mu.Unlock()
				if !compTracksBatches && sliceMismatches > 0 {
					tracker.add(sliceMismatches)
				}
			}
		}()
	}
	wg.Wait()
	collDuration := time.Since(collStart)
	v.log.Infof("Verification finished for %s.%s in %.2fs (source=%d matched=%d missing=%d)",
		srcDB.Name(), cp.Source, collDuration.Seconds(),
		stat.SourceDocCount, stat.MatchedDocCount, stat.MissingInTarget)

	stat.EndTimestamp = time.Now().UTC()
	if failed > 0 || parentCtx.Err() != nil {
		stat.Status = StatusIncomplete
	} else if stat.MismatchedDocCount > 0 {
		stat.Status = StatusMismatch
	} else {
		stat.Status = StatusMatch
	}
	return stat
}

func (v *Verifier) verifyCollectionCountOnly(
	parentCtx context.Context,
	runCtx context.Context,
	srcDB *mongo.Database,
	tgtDB *mongo.Database,
	cp CollectionPair,
	tracker *mismatchTracker,
) CollectionStat {
	collStart := time.Now().UTC()
	srcColl := srcDB.Collection(cp.Source)
	tgtColl := tgtDB.Collection(cp.Target)

	srcCount, err := srcColl.CountDocuments(runCtx, bson.D{})
	if err != nil {
		v.log.Errorf("CountDocuments failed for source %s.%s: %v", srcDB.Name(), cp.Source, err)
		return CollectionStat{
			RunID:            v.opts.RunID,
			SourceDatabase:   srcDB.Name(),
			TargetDatabase:   tgtDB.Name(),
			SourceCollection: cp.Source,
			TargetCollection: cp.Target,
			Status:           StatusIncomplete,
			StartTimestamp:   collStart,
			EndTimestamp:     time.Now().UTC(),
		}
	}

	tgtCount, err := tgtColl.CountDocuments(runCtx, bson.D{})
	if err != nil {
		v.log.Errorf("CountDocuments failed for target %s.%s: %v", tgtDB.Name(), cp.Target, err)
		return CollectionStat{
			RunID:            v.opts.RunID,
			SourceDatabase:   srcDB.Name(),
			TargetDatabase:   tgtDB.Name(),
			SourceCollection: cp.Source,
			TargetCollection: cp.Target,
			SourceDocCount:   srcCount,
			Status:           StatusIncomplete,
			StartTimestamp:   collStart,
			EndTimestamp:     time.Now().UTC(),
		}
	}

	stat := buildCountOnlyStat(v.opts.RunID, srcDB.Name(), tgtDB.Name(), cp, srcCount, tgtCount, collStart, time.Now().UTC())
	if parentCtx.Err() != nil {
		stat.Status = StatusIncomplete
	}
	if stat.MismatchedDocCount > 0 {
		tracker.add(stat.MismatchedDocCount)
	}
	v.log.Infof("Count-only verification finished for %s.%s in %.2fs (source=%d target=%d status=%s)",
		srcDB.Name(), cp.Source, time.Since(collStart).Seconds(),
		stat.SourceDocCount, stat.TargetDocCount, stat.Status)
	return stat
}

func buildCountOnlyStat(
	runID, srcDB, tgtDB string,
	cp CollectionPair,
	srcCount, tgtCount int64,
	start, end time.Time,
) CollectionStat {
	stat := CollectionStat{
		RunID:            runID,
		SourceDatabase:   srcDB,
		TargetDatabase:   tgtDB,
		SourceCollection: cp.Source,
		TargetCollection: cp.Target,
		SourceDocCount:   srcCount,
		TargetDocCount:   tgtCount,
		Status:           StatusMatch,
		StartTimestamp:   start,
		EndTimestamp:     end,
	}
	switch {
	case srcCount > tgtCount:
		diff := srcCount - tgtCount
		stat.MissingInTarget = diff
		stat.MismatchedDocCount = diff
		stat.Status = StatusMismatch
	case tgtCount > srcCount:
		diff := tgtCount - srcCount
		stat.ExtraInTarget = diff
		stat.MismatchedDocCount = diff
		stat.Status = StatusMismatch
	}
	return stat
}

// normalizeVerificationFilters adapts CollectionPartitioner slices for bidirectional
// verification against both Source and Target:
//   - If a BSON $type bucket has only 1 slice (emitted as {_id: {$type: T, $gte: sourceMin}}),
//     drops $gte so extra Target documents with _id < sourceMin are never excluded.
func normalizeVerificationFilters(filters []bson.D) []bson.D {
	if len(filters) == 0 {
		return []bson.D{{}}
	}

	typeCounts := make(map[string]int)
	for _, f := range filters {
		if t, ok := extractFilterType(f); ok {
			typeCounts[t]++
		}
	}

	out := make([]bson.D, 0, len(filters))
	for _, f := range filters {
		t, hasType := extractFilterType(f)
		if hasType && typeCounts[t] == 1 {
			out = append(out, bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: t}}}})
			continue
		}
		out = append(out, f)
	}
	return out
}

func extractFilterType(f bson.D) (string, bool) {
	if len(f) != 1 || f[0].Key != "_id" {
		return "", false
	}
	cond, ok := f[0].Value.(bson.D)
	if !ok {
		return "", false
	}
	for _, elem := range cond {
		if elem.Key == "$type" {
			if s, ok := elem.Value.(string); ok {
				return s, true
			}
		}
	}
	return "", false
}

// closeConnections closes each non-nil MongoDB connection using a short
// background timeout so cleanup succeeds even when the caller context is canceled.
func closeConnections(conns ...*db.MongoDB) {
	closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, conn := range conns {
		if conn != nil {
			_ = conn.Close(closeCtx)
		}
	}
}

func readConnectionStringFile(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read %q: %w", path, err)
	}
	uri := strings.TrimSpace(string(data))
	if uri == "" {
		return "", fmt.Errorf("connection string file %q is empty", path)
	}
	return uri, nil
}

// validateEndpointTransport enforces TLS 1.2+ transport security on source/target URIs
// via the shared pkg/config.ValidateConnectionTransport helper used by migration tooling.
func validateEndpointTransport(role, uri string) error {
	_, err := pkgconfig.ValidateConnectionTransport(role+" connectionString", uri, false)
	return err
}

func resolveCollections(ctx context.Context, sourceDB *mongo.Database, configured config.CollectionsConfig) ([]CollectionPair, error) {
	if len(configured.Include) > 0 {
		pairs := make([]CollectionPair, 0, len(configured.Include))
		for _, src := range configured.Include {
			tgt := src
			if renamed, ok := configured.Rename[src]; ok && renamed != "" {
				tgt = renamed
			}
			pairs = append(pairs, CollectionPair{Source: src, Target: tgt})
		}
		return pairs, nil
	}

	listCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cursor, err := sourceDB.ListCollections(listCtx, bson.D{})
	if err != nil {
		return nil, err
	}
	defer cursor.Close(listCtx)

	var pairs []CollectionPair
	for cursor.Next(listCtx) {
		raw := cursor.Current
		nameVal, err := raw.LookupErr("name")
		if err != nil {
			continue
		}
		name, ok := nameVal.StringValueOK()
		if !ok || strings.HasPrefix(name, "system.") {
			continue
		}
		if tv, err := raw.LookupErr("type"); err == nil {
			if s, ok := tv.StringValueOK(); ok && s == "view" {
				continue
			}
		}
		tgt := name
		if renamed, ok := configured.Rename[name]; ok && renamed != "" {
			tgt = renamed
		}
		pairs = append(pairs, CollectionPair{Source: name, Target: tgt})
	}
	if err := cursor.Err(); err != nil {
		return nil, err
	}
	sort.Slice(pairs, func(i, j int) bool { return pairs[i].Source < pairs[j].Source })
	return pairs, nil
}

// generateRunID returns a collision-free run ID formatted as
// "verify-YYYYMMDD-HHMMSS-<8 lowercase hex chars>".
func generateRunID(now time.Time, rng io.Reader) string {
	var suffix [4]byte
	if _, err := io.ReadFull(rng, suffix[:]); err != nil {
		return "verify-" + now.UTC().Format("20060102-150405.000000000")
	}
	return fmt.Sprintf("verify-%s-%s", now.UTC().Format("20060102-150405"), hex.EncodeToString(suffix[:]))
}
