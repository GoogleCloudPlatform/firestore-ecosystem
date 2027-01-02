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
	"strings"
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

	dirInfo, err := os.Stat(writer.RunDir())
	if err != nil {
		t.Fatalf("expected run directory %s: %v", writer.RunDir(), err)
	}
	if perm := dirInfo.Mode().Perm(); perm != 0o700 {
		t.Errorf("run directory perm = %04o, want 0700", perm)
	}

	for _, rel := range []string{
		"validation_summary.json",
		"collection_stats.jsonl",
	} {
		info, err := os.Stat(filepath.Join(writer.RunDir(), rel))
		if err != nil {
			t.Fatalf("expected output file %s: %v", rel, err)
		}
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Errorf("output file %s perm = %04o, want 0600", rel, perm)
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
		t.Fatalf("expected valid compound _id to decode as bson.D, got %T", rec.ID)
	}
	if rec.IDKey == "" {
		t.Fatalf("expected non-empty IDKey for compound _id")
	}
}

func TestDecodeRawID_TransformsUnsupportedIDs(t *testing.T) {
	dec, err := primitive.ParseDecimal128("12.34")
	if err != nil {
		t.Fatalf("ParseDecimal128 failed: %v", err)
	}

	cases := []struct {
		name   string
		srcID  any
		wantID string
	}{
		{
			name:   "datetime",
			srcID:  primitive.DateTime(1700000000000),
			wantID: "_converted:datetime:1700000000000",
		},
		{
			name:   "timestamp",
			srcID:  primitive.Timestamp{T: 1700000000, I: 3},
			wantID: "_converted:timestamp:1700000000_3",
		},
		{
			name:   "decimal128",
			srcID:  dec,
			wantID: "_converted:decimal128:12.34",
		},
		{
			name:   "invalid_composite_dollar_key",
			srcID:  bson.D{{Key: "$bad", Value: int32(1)}},
			wantID: `_converted:document:{"$bad":1}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := mustIDRecord(t, tc.srcID)
			got, ok := rec.ID.(string)
			if !ok || got != tc.wantID {
				t.Fatalf("decodeRawID(%s).ID = %#v, want %q", tc.name, rec.ID, tc.wantID)
			}
			// IDKey must match the raw BSON string key stored on Target.
			tgtRec := mustIDRecord(t, tc.wantID)
			if rec.IDKey != tgtRec.IDKey {
				t.Fatalf("transformed IDKey %q != target string IDKey %q", rec.IDKey, tgtRec.IDKey)
			}
		})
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

	res := compareBatchInIDStream(context.Background(), &sliceIDStream{items: srcIDs}, 2, 100, nil, lookup)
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
		res := compareBatchInIDStream(context.Background(), &sliceIDStream{items: srcIDs}, 10, 0, nil, lookup)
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
		res1 := compareBatchInIDStream(context.Background(), &sliceIDStream{items: srcIDs}, 10, 50, nil, lookup)
		res2 := compareBatchInIDStream(context.Background(), &sliceIDStream{items: srcIDs}, 10, 50, nil, lookup)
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

func TestCompareBatchInIDStream_MaxMismatches(t *testing.T) {
	srcIDs := make([]idRecord, 10)
	for i := range 10 {
		srcIDs[i] = mustIDRecord(t, int64(i))
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tracker := newMismatchTracker(3, cancel)

	var batches int
	lookup := func(_ context.Context, _ []any) (map[string]struct{}, error) {
		batches++
		// Empty target: every source doc is missing (2 mismatches per batch of 2).
		return map[string]struct{}{}, nil
	}

	res := compareBatchInIDStream(ctx, &sliceIDStream{items: srcIDs}, 2, 100, tracker.add, lookup)
	if res.Err != nil {
		t.Fatalf("unexpected error on early stop: %v", res.Err)
	}
	if !tracker.exceeded() {
		t.Fatalf("expected mismatchTracker.exceeded() == true")
	}
	if ctx.Err() == nil {
		t.Fatalf("expected derived context to be canceled once maxMismatches reached")
	}
	if batches != 2 {
		t.Fatalf("expected early stop after 2 batches (4 mismatches >= limit 3), got %d batches", batches)
	}
	if res.SourceCount != 4 || res.Missing != 4 || res.Matched != 0 {
		t.Fatalf("unexpected result: %+v", res)
	}

	if unlimited := newMismatchTracker(0, cancel); unlimited != nil {
		t.Fatalf("expected nil tracker for limit=0, got %+v", unlimited)
	}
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

func TestVerifier_RunNilConfig(t *testing.T) {
	v := New(nil, Options{}, nil)
	if _, err := v.Run(context.Background()); err == nil || !strings.Contains(err.Error(), "config must not be nil") {
		t.Fatalf("Run(nil cfg) err = %v, want nil config error", err)
	}
}

func TestBuildCountOnlyStat(t *testing.T) {
	now := time.Now().UTC()
	cp := CollectionPair{Source: "orders", Target: "orders"}

	t.Run("equal_counts_match", func(t *testing.T) {
		stat := buildCountOnlyStat("run-1", "src", "tgt", cp, 42, 42, now, now)
		if stat.Status != StatusMatch || stat.SourceDocCount != 42 || stat.TargetDocCount != 42 || stat.MismatchedDocCount != 0 {
			t.Fatalf("unexpected stat: %+v", stat)
		}
	})

	t.Run("empty_target_is_mismatch_not_match", func(t *testing.T) {
		stat := buildCountOnlyStat("run-1", "src", "tgt", cp, 100, 0, now, now)
		if stat.Status != StatusMismatch || stat.MissingInTarget != 100 || stat.MismatchedDocCount != 100 || stat.ExtraInTarget != 0 {
			t.Fatalf("unexpected stat: %+v", stat)
		}
	})

	t.Run("extra_in_target_is_mismatch", func(t *testing.T) {
		stat := buildCountOnlyStat("run-1", "src", "tgt", cp, 10, 15, now, now)
		if stat.Status != StatusMismatch || stat.ExtraInTarget != 5 || stat.MismatchedDocCount != 5 || stat.MissingInTarget != 0 {
			t.Fatalf("unexpected stat: %+v", stat)
		}
	})
}

func TestValidateEndpointTransport(t *testing.T) {
	t.Run("accepts_tls_and_srv_uris", func(t *testing.T) {
		for _, uri := range []string{
			"mongodb://user:secret@localhost:27017/?tls=true",
			"mongodb+srv://user:secret@cluster.example.net/db",
		} {
			if err := validateEndpointTransport("source", uri); err != nil {
				t.Errorf("validateEndpointTransport(%q) unexpected error: %v", uri, err)
			}
		}
	})

	t.Run("rejects_plaintext_and_weakened_tls_without_leaking_credentials", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			uri  string
		}{
			{name: "plaintext", uri: "mongodb://alice:supersecret@localhost:27017/db"},
			{name: "tls_insecure", uri: "mongodb://alice:supersecret@localhost:27017/db?tls=true&tlsInsecure=true"},
			{name: "invalid_certs", uri: "mongodb://alice:supersecret@localhost:27017/db?tls=true&tlsAllowInvalidCertificates=true"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				err := validateEndpointTransport("source", tc.uri)
				if err == nil {
					t.Fatalf("expected transport security error for %s, got nil", tc.name)
				}
				if strings.Contains(err.Error(), "supersecret") {
					t.Fatalf("error leaked raw credential: %q", err.Error())
				}
				if !strings.Contains(err.Error(), "transport security policy") {
					t.Errorf("error = %q, want transport security policy message", err.Error())
				}
			})
		}
	})
}
