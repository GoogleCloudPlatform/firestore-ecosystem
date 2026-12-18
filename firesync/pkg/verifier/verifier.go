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

package verifier

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/db"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/migration"
)

// CollectionPair maps a source collection name to its target collection name.
type CollectionPair struct {
	Source string
	Target string
}

// Options holds runtime parameters for a verification run.
type Options struct {
	RunID                      string
	Workers                    int
	BatchSize                  int
	MaxPartitionsPerCollection int
	MinDocsPerPartition        int
	SampleSize                 int
	MaxMismatches              int
	Comparator                 SliceComparator // Optional custom slice comparison algorithm (defaults to BatchInIDComparator)
}

// OptionsFromConfig constructs verifier Options from FireSync's Config.Verify settings.
func OptionsFromConfig(cfg *config.Config) Options {
	v := cfg.Verify
	return Options{
		Workers:                    v.Workers,
		BatchSize:                  v.BatchSize,
		MaxPartitionsPerCollection: v.MaxPartitionsPerCollection,
		MinDocsPerPartition:        v.MinDocsPerPartition,
		SampleSize:                 cfg.SampleSize,
		MaxMismatches:              v.MaxMismatches,
	}
}

// Verifier orchestrates parallel per-slice ID verification directly inside FireSync:
//  1. Plan non-overlapping _id slices via migration.CollectionPartitioner.
//  2. Delegate each slice comparison to the configured SliceComparator (default: BatchInIDComparator).
//  3. Aggregate slice counts and write collection_stats.jsonl and validation_summary.json.
type Verifier struct {
	cfg        *config.Config
	opts       Options
	log        *logger.Logger
	comparator SliceComparator
}

// New creates a new Verifier instance.
func New(cfg *config.Config, opts Options, log *logger.Logger) *Verifier {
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
	if opts.SampleSize <= 0 {
		opts.SampleSize = 1000
	}
	if opts.RunID == "" {
		opts.RunID = generateRunID(time.Now().UTC(), rand.Reader)
	}
	comp := opts.Comparator
	if comp == nil {
		comp = NewBatchInIDComparator(opts.BatchSize)
	}
	return &Verifier{cfg: cfg, opts: opts, log: log, comparator: comp}
}

type sliceWork struct {
	sliceID string
	filter  bson.D
}

// Run executes ID-only verification across all configured DatabasePairs and writes
// validation_summary.json and collection_stats.jsonl.
func (v *Verifier) Run(ctx context.Context) (*ValidationSummary, error) {
	startTime := time.Now().UTC()
	writer, err := NewReportWriter(DefaultOutputDir, v.opts.RunID)
	if err != nil {
		return nil, err
	}
	v.log.Infof("Starting FireSync ID verification (runId=%s, workers=%d, batchSize=%d, output=%s)",
		v.opts.RunID, v.opts.Workers, v.opts.BatchSize, writer.RunDir())

	poolSize := uint64(max(v.opts.Workers*2, v.cfg.TargetMaxPoolSize))
	var allStats []CollectionStat
	var srcDBNames, tgtDBNames []string

	summary := &ValidationSummary{
		RunID:          v.opts.RunID,
		Status:         StatusMatch,
		StartTimestamp: startTime,
	}

	for pairIdx, pair := range v.cfg.DatabasePairs {
		if ctx.Err() != nil {
			summary.Status = StatusIncomplete
			break
		}
		srcDBNames = append(srcDBNames, pair.Source.Database)
		tgtDBNames = append(tgtDBNames, pair.Target.Database)

		srcConn, err := db.NewMongoDB(pair.Source.ConnectionString, pair.Source.Database, 4, poolSize, 0, nil, v.log)
		if err != nil {
			return nil, fmt.Errorf("database pair %d source connection failed: %w", pairIdx, err)
		}
		tgtConn, err := db.NewMongoDB(pair.Target.ConnectionString, pair.Target.Database, 4, poolSize, 0, nil, v.log)
		if err != nil {
			_ = srcConn.Close(ctx)
			return nil, fmt.Errorf("database pair %d target connection failed: %w", pairIdx, err)
		}

		srcMongo := srcConn.GetClient().Database(pair.Source.Database)
		tgtMongo := tgtConn.GetClient().Database(pair.Target.Database)

		collections, err := resolveCollections(ctx, srcMongo, pair.Target.Collections)
		if err != nil {
			_ = srcConn.Close(ctx)
			_ = tgtConn.Close(ctx)
			return nil, fmt.Errorf("database pair %d collection discovery failed: %w", pairIdx, err)
		}

		for _, cp := range collections {
			if ctx.Err() != nil {
				summary.Status = StatusIncomplete
				break
			}
			stat := v.verifyCollection(ctx, srcMongo, tgtMongo, cp)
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

		closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_ = srcConn.Close(closeCtx)
		_ = tgtConn.Close(closeCtx)
		cancel()
	}

	summary.SourceDatabase = strings.Join(srcDBNames, ",")
	summary.TargetDatabase = strings.Join(tgtDBNames, ",")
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
	ctx context.Context,
	srcDB *mongo.Database,
	tgtDB *mongo.Database,
	cp CollectionPair,
) CollectionStat {
	collStart := time.Now().UTC()
	srcColl := srcDB.Collection(cp.Source)
	tgtColl := tgtDB.Collection(cp.Target)

	partitioner := migration.NewCollectionPartitioner(
		srcColl,
		v.log,
		v.opts.MaxPartitionsPerCollection,
		v.opts.MinDocsPerPartition,
		v.opts.SampleSize,
		"auto",
	)
	filters, err := partitioner.Partition(ctx)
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
				if ctx.Err() != nil {
					mu.Lock()
					failed++
					mu.Unlock()
					return
				}
				out := v.comparator.CompareSlice(ctx, srcColl, tgtColl, work.filter)
				if out.Err != nil {
					v.log.Errorf("Slice %s failed: %v", work.sliceID, out.Err)
					mu.Lock()
					failed++
					mu.Unlock()
					continue
				}
				mu.Lock()
				stat.SourceDocCount += out.SourceCount
				stat.TargetDocCount += out.TargetCount
				stat.MatchedDocCount += out.Matched
				stat.MissingInTarget += out.Missing
				stat.ExtraInTarget += out.Extra
				stat.MismatchedDocCount += out.Missing + out.Extra
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	collDuration := time.Since(collStart)
	v.log.Infof("Verification finished for %s.%s in %.2fs (source=%d matched=%d missing=%d)",
		srcDB.Name(), cp.Source, collDuration.Seconds(),
		stat.SourceDocCount, stat.MatchedDocCount, stat.MissingInTarget)

	stat.EndTimestamp = time.Now().UTC()
	if failed > 0 || ctx.Err() != nil {
		stat.Status = StatusIncomplete
	} else if stat.MismatchedDocCount > 0 {
		stat.Status = StatusMismatch
	} else {
		stat.Status = StatusMatch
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

func resolveCollections(ctx context.Context, sourceDB *mongo.Database, configured []config.CollectionConfig) ([]CollectionPair, error) {
	if len(configured) > 0 {
		pairs := make([]CollectionPair, 0, len(configured))
		for _, c := range configured {
			tgt := c.TargetCollection
			if tgt == "" {
				tgt = c.SourceCollection
			}
			pairs = append(pairs, CollectionPair{Source: c.SourceCollection, Target: tgt})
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
		pairs = append(pairs, CollectionPair{Source: name, Target: name})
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
