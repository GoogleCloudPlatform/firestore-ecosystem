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
	"bytes"
	"context"
	"os"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/config"
)

type sliceIDStream struct {
	items []idRecord
	idx   int
}

func (s *sliceIDStream) Next() (idRecord, bool, error) {
	if s.idx >= len(s.items) {
		return idRecord{}, false, nil
	}
	v := s.items[s.idx]
	s.idx++
	return v, true, nil
}

func mustIDRecord(t *testing.T, id any) idRecord {
	t.Helper()
	raw, err := bson.Marshal(bson.D{{Key: "_id", Value: id}})
	if err != nil {
		t.Fatalf("bson.Marshal failed: %v", err)
	}
	rec, err := decodeRawID(bson.Raw(raw))
	if err != nil {
		t.Fatalf("decodeRawID failed: %v", err)
	}
	return rec
}

func TestReportWriter_Outputs(t *testing.T) {
	writer, err := NewReportWriter(t.TempDir(), "run-ids-01")
	if err != nil {
		t.Fatalf("NewReportWriter failed: %v", err)
	}

	now := time.Now().UTC()

	if err := writer.WriteCollectionStats([]CollectionStat{
		{
			RunID:              "run-ids-01",
			SourceDatabase:     "src_db",
			TargetDatabase:     "tgt_db",
			SourceCollection:   "orders",
			TargetCollection:   "orders",
			Status:             StatusMismatch,
			SourceDocCount:     3,
			TargetDocCount:     2,
			MatchedDocCount:    2,
			MismatchedDocCount: 1,
			MissingInTarget:    1,
			StartTimestamp:     now,
			EndTimestamp:       now,
		},
	}); err != nil {
		t.Fatalf("WriteCollectionStats failed: %v", err)
	}

	if err := writer.WriteSummary(&ValidationSummary{
		RunID:                 "run-ids-01",
		SourceDatabase:        "src_db",
		TargetDatabase:        "tgt_db",
		Status:                StatusMismatch,
		TotalCollections:      1,
		MismatchedCollections: 1,
		TotalSourceDocs:       3,
		TotalTargetDocs:       2,
		TotalMatchedDocs:      2,
		TotalMismatchedDocs:   1,
		TotalMissingInTarget:  1,
		StartTimestamp:        now,
		EndTimestamp:          now,
	}); err != nil {
		t.Fatalf("WriteSummary failed: %v", err)
	}

	for _, rel := range []string{
		"validation_summary.json",
		"collection_stats.jsonl",
	} {
		if _, err := os.Stat(filepath.Join(writer.RunDir(), rel)); err != nil {
			t.Fatalf("expected output file %s: %v", rel, err)
		}
	}
}

func TestDecodeRawID(t *testing.T) {
	oid := primitive.NewObjectID()
	rec := mustIDRecord(t, oid)
	if rec.ID != oid {
		t.Fatalf("expected ObjectID %v, got %v (%T)", oid, rec.ID, rec.ID)
	}
	if rec.IDKey == "" {
		t.Fatalf("expected non-empty IDKey")
	}
}

func TestDecodeRawID_CompoundID(t *testing.T) {
	cid := bson.D{{Key: "tenant", Value: "t1"}, {Key: "seq", Value: int32(42)}}
	rec := mustIDRecord(t, cid)
	if _, ok := rec.ID.(bson.D); !ok {
		t.Fatalf("expected compound _id to decode as bson.D, got %T", rec.ID)
	}
	if rec.IDKey == "" {
		t.Fatalf("expected non-empty IDKey for compound _id")
	}
}

func TestNormalizeVerificationFilters_UnboundsSingleSliceTypes(t *testing.T) {
	in := []bson.D{
		{{Key: "_id", Value: bson.D{{Key: "$type", Value: "number"}, {Key: "$gte", Value: int64(0)}}}},
		{{Key: "_id", Value: bson.D{{Key: "$type", Value: "objectId"}, {Key: "$lt", Value: "b0"}}}},
		{{Key: "_id", Value: bson.D{{Key: "$type", Value: "objectId"}, {Key: "$gte", Value: "b0"}}}},
	}
	got := normalizeVerificationFilters(in)
	if len(got) != 3 {
		t.Fatalf("expected 3 filters, got %d", len(got))
	}
	// Single-slice "number" must have $gte stripped so Target IDs < 0 are included.
	numCond := got[0][0].Value.(bson.D)
	if len(numCond) != 1 || numCond[0].Key != "$type" || numCond[0].Value != "number" {
		t.Fatalf("expected single-slice number filter to be {$type: number}, got %+v", numCond)
	}
	// Multi-slice "objectId" must preserve $lt and $gte bounds.
	oidCond1 := got[1][0].Value.(bson.D)
	if len(oidCond1) != 2 || oidCond1[1].Key != "$lt" {
		t.Fatalf("expected multi-slice objectId[0] to keep $lt, got %+v", oidCond1)
	}
}

func TestCompareBatchInIDStream(t *testing.T) {
	srcIDs := []idRecord{
		mustIDRecord(t, int64(1)),
		mustIDRecord(t, int64(2)),
		mustIDRecord(t, int64(3)),
		mustIDRecord(t, bson.D{{Key: "k", Value: "a"}}),
		mustIDRecord(t, int64(5)),
	}
	tgtPresent := map[string]struct{}{
		srcIDs[0].IDKey: {},
		srcIDs[1].IDKey: {},
		srcIDs[3].IDKey: {},
		srcIDs[4].IDKey: {},
	}

	var batchesSeen int
	lookup := func(_ context.Context, ids []any) (map[string]struct{}, error) {
		batchesSeen++
		found := make(map[string]struct{}, len(ids))
		for _, id := range ids {
			raw, err := bson.Marshal(bson.D{{Key: "_id", Value: id}})
			if err != nil {
				return nil, err
			}
			rawID, _ := bson.Raw(raw).LookupErr("_id")
			k := bsonIDKey(rawID)
			if _, ok := tgtPresent[k]; ok {
				found[k] = struct{}{}
			}
		}
		return found, nil
	}

	res := compareBatchInIDStream(context.Background(), &sliceIDStream{items: srcIDs}, 2, 100, lookup)
	if res.Err != nil {
		t.Fatalf("unexpected error: %v", res.Err)
	}
	if batchesSeen != 3 {
		t.Fatalf("expected 3 batches (2+2+1), got %d", batchesSeen)
	}
	if res.SourceCount != 5 || res.TargetCount != 4 || res.Matched != 4 || res.Missing != 1 || res.Extra != 0 {
		t.Fatalf("unexpected result: %+v", res)
	}
}

func TestCompareBatchInIDStream_Sampling(t *testing.T) {
	const totalDocs = 100
	srcIDs := make([]idRecord, totalDocs)
	tgtPresent := make(map[string]struct{}, totalDocs)
	for i := range totalDocs {
		rec := mustIDRecord(t, int64(i))
		srcIDs[i] = rec
		tgtPresent[rec.IDKey] = struct{}{}
	}

	t.Run("zero_percent_is_count_only_without_target_lookups", func(t *testing.T) {
		var lookups int
		lookup := func(_ context.Context, _ []any) (map[string]struct{}, error) {
			lookups++
			return nil, nil
		}
		res := compareBatchInIDStream(context.Background(), &sliceIDStream{items: srcIDs}, 10, 0, lookup)
		if res.Err != nil {
			t.Fatalf("unexpected error: %v", res.Err)
		}
		if lookups != 0 {
			t.Fatalf("expected 0 target lookups for samplePercent=0, got %d", lookups)
		}
		if res.SourceCount != totalDocs || res.Matched != 0 || res.Missing != 0 || res.TargetCount != 0 {
			t.Fatalf("unexpected result: %+v", res)
		}
	})

	t.Run("partial_percent_samples_deterministic_subset", func(t *testing.T) {
		lookup := func(_ context.Context, ids []any) (map[string]struct{}, error) {
			found := make(map[string]struct{}, len(ids))
			for _, id := range ids {
				raw, err := bson.Marshal(bson.D{{Key: "_id", Value: id}})
				if err != nil {
					return nil, err
				}
				rawID, _ := bson.Raw(raw).LookupErr("_id")
				k := bsonIDKey(rawID)
				if _, ok := tgtPresent[k]; ok {
					found[k] = struct{}{}
				}
			}
			return found, nil
		}
		res1 := compareBatchInIDStream(context.Background(), &sliceIDStream{items: srcIDs}, 10, 50, lookup)
		res2 := compareBatchInIDStream(context.Background(), &sliceIDStream{items: srcIDs}, 10, 50, lookup)
		if res1.Err != nil || res2.Err != nil {
			t.Fatalf("unexpected errors: %v, %v", res1.Err, res2.Err)
		}
		if res1 != res2 {
			t.Fatalf("sampling was non-deterministic: %+v vs %+v", res1, res2)
		}
		if res1.SourceCount != totalDocs {
			t.Fatalf("SourceCount = %d, want %d", res1.SourceCount, totalDocs)
		}
		if res1.Matched == 0 || res1.Matched >= totalDocs {
			t.Fatalf("expected partial sample 0 < Matched < %d, got %d", totalDocs, res1.Matched)
		}
		if res1.Missing != 0 {
			t.Fatalf("Missing = %d, want 0", res1.Missing)
		}
	})
}

func TestOptionsFromConfig(t *testing.T) {
	cfg := &config.SyncConfig{
		Verify: config.VerifyConfig{
			Workers:                    16,
			BatchSize:                  500,
			MaxPartitionsPerCollection: 128,
			MinDocsPerPartition:        10000,
			SamplePercent:              25,
			MaxMismatches:              50,
		},
	}
	opts := OptionsFromConfig(cfg)
	if opts.Workers != 16 || opts.BatchSize != 500 || opts.MaxPartitionsPerCollection != 128 || opts.MinDocsPerPartition != 10000 || opts.SamplePercent != 25 || opts.MaxMismatches != 50 {
		t.Fatalf("unexpected OptionsFromConfig result: %+v", opts)
	}

	v := New(cfg, opts, nil)
	comp, ok := v.comparator.(*BatchInIDComparator)
	if !ok {
		t.Fatalf("expected default comparator to be *BatchInIDComparator, got %T", v.comparator)
	}
	if comp.SamplePercent != 25 {
		t.Fatalf("comparator.SamplePercent = %d, want 25", comp.SamplePercent)
	}
	pattern := regexp.MustCompile(`^verify-\d{8}-\d{6}-[0-9a-f]{8}$`)
	if !pattern.MatchString(v.opts.RunID) {
		t.Fatalf("auto-generated RunID = %q, want match for %s", v.opts.RunID, pattern)
	}
}

func TestGenerateRunID_Deterministic(t *testing.T) {
	ts := time.Date(2026, 12, 18, 8, 45, 38, 0, time.UTC)
	got := generateRunID(ts, bytes.NewReader([]byte{0xde, 0xad, 0xbe, 0xef}))
	want := "verify-20261218-084538-deadbeef"
	if got != want {
		t.Fatalf("generateRunID() = %q, want %q", got, want)
	}
}
