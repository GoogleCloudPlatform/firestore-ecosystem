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

package collector

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/mongoclient"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

func TestFetchCollectionStats_ShardedCollStatsAndLegacyFallback(t *testing.T) {
	// 1. Sharded $collStats returns one doc per shard: must sum counts/sizes/indexSizes.
	sharded := &fakeMongoClient{
		aggregateFn: func(db, coll string, pipeline [][]mongoclient.KV) ([][]byte, error) {
			return [][]byte{
				mustBSON(t, bson.D{{Key: "storageStats", Value: bson.D{
					{Key: "count", Value: int64(100)},
					{Key: "size", Value: int64(40000)},
					{Key: "storageSize", Value: int64(12000)},
					{Key: "indexSizes", Value: bson.D{{Key: "_id_", Value: int64(4096)}, {Key: "status_1", Value: int64(8192)}}},
				}}}),
				mustBSON(t, bson.D{{Key: "storageStats", Value: bson.D{
					{Key: "count", Value: int64(300)},
					{Key: "size", Value: int64(120000)},
					{Key: "storageSize", Value: int64(36000)},
					{Key: "indexSizes", Value: bson.D{{Key: "_id_", Value: int64(12288)}, {Key: "status_1", Value: int64(16384)}}},
				}}}),
			}, nil
		},
	}
	st, err := fetchCollectionStats(context.Background(), sharded, "app", "orders")
	if err != nil {
		t.Fatalf("sharded $collStats failed: %v", err)
	}
	if st.Count != 400 || st.Size != 160000 || st.StorageSize != 48000 || st.AvgObjSize != 400 {
		t.Errorf("unexpected sharded totals: %+v", st)
	}
	if st.IndexSizes["status_1"] != 24576 {
		t.Errorf("status_1 index size = %d, want 24576", st.IndexSizes["status_1"])
	}

	// 2. MongoDB 3.0/3.2: $collStats fails -> falls back to legacy collStats command.
	legacy := &fakeMongoClient{
		aggregateFn: func(db, coll string, pipeline [][]mongoclient.KV) ([][]byte, error) {
			return nil, errors.New("Unrecognized pipeline stage name: '$collStats'")
		},
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			if cmd[0].Key == "collStats" {
				return mustBSON(t, bson.D{
					{Key: "count", Value: int64(50)},
					{Key: "size", Value: int64(25000)},
					{Key: "storageSize", Value: int64(8000)},
					{Key: "avgObjSize", Value: float64(500)},
				}), nil
			}
			return nil, errors.New("unexpected")
		},
	}
	st2, err := fetchCollectionStats(context.Background(), legacy, "app", "orders")
	if err != nil {
		t.Fatalf("legacy collStats fallback failed: %v", err)
	}
	if st2.Count != 50 || st2.Size != 25000 || st2.AvgObjSize != 500 {
		t.Errorf("unexpected legacy stats: %+v", st2)
	}
}
func TestCollectCollections_SampleFallsBackToFindOnMongo30(t *testing.T) {
	fc := &fakeMongoClient{
		listCollsFn: func(db string) ([]string, error) { return []string{"events"}, nil },
		aggregateFn: func(db, coll string, pipeline [][]mongoclient.KV) ([][]byte, error) {
			stage := pipeline[0][0].Key
			if stage == "$collStats" || stage == "$indexStats" || stage == "$sample" {
				return nil, errors.New("Unrecognized pipeline stage name: " + stage)
			}
			return nil, errors.New("unexpected")
		},
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			if cmd[0].Key == "collStats" {
				return mustBSON(t, bson.D{{Key: "count", Value: int64(10)}, {Key: "size", Value: int64(2000)}, {Key: "avgObjSize", Value: float64(200)}}), nil
			}
			return nil, errors.New("unexpected")
		},
		listIndexesFn: func(db, coll string) ([][]byte, error) {
			return [][]byte{mustBSON(t, bson.D{{Key: "name", Value: "_id_"}, {Key: "key", Value: bson.D{{Key: "_id", Value: 1}}}})}, nil
		},
		findFn: func(db, coll, sortField string, sortDesc bool, limit int64) ([][]byte, error) {
			return [][]byte{
				mustBSON(t, bson.D{{Key: "_id", Value: "e1"}, {Key: "kind", Value: "click"}}),
				mustBSON(t, bson.D{{Key: "_id", Value: "e2"}, {Key: "kind", Value: "view"}}),
			}, nil
		},
	}

	colls, _, _, warns := collectCollections(context.Background(), fc, []string{"app"}, Options{
		SampleDocsPerColl: 10,
		MaxSampleTime:     5 * time.Second,
	}, anonymize.New(false, ""))

	if len(colls) != 1 || colls[0].SampledDocs != 2 || colls[0].CollectionType != "collection" {
		t.Fatalf("expected 1 collection with 2 fallback sampled docs, got %+v", colls)
	}
	foundNote := false
	for _, w := range warns {
		if strings.Contains(w, "sequential Find") {
			foundNote = true
		}
	}
	if !foundNote {
		t.Errorf("expected sequential Find fallback warning, got: %v", warns)
	}
}
func TestCollectCollections_ViewsNeverSampledAndTimeSeriesDetected(t *testing.T) {
	viewTouched := false
	fc := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			if cmd[0].Key == "listCollections" {
				return mustBSON(t, bson.D{{Key: "cursor", Value: bson.D{
					{Key: "id", Value: int64(0)},
					{Key: "firstBatch", Value: bson.A{
						bson.D{{Key: "name", Value: "orders"}, {Key: "type", Value: "collection"}},
						bson.D{{Key: "name", Value: "active_orders_view"}, {Key: "type", Value: "view"}},
						bson.D{{Key: "name", Value: "sensor_metrics"}, {Key: "type", Value: "timeseries"}},
						bson.D{{Key: "name", Value: "system.buckets.sensor_metrics"}, {Key: "type", Value: "collection"}},
					}},
				}}}), nil
			}
			return nil, errors.New("unexpected command: " + cmd[0].Key)
		},
		aggregateFn: func(db, coll string, pipeline [][]mongoclient.KV) ([][]byte, error) {
			if coll == "active_orders_view" {
				viewTouched = true
				return nil, errors.New("CommandNotSupportedOnView")
			}
			stage := pipeline[0][0].Key
			switch stage {
			case "$collStats":
				return [][]byte{mustBSON(t, bson.D{{Key: "storageStats", Value: bson.D{
					{Key: "count", Value: int64(50)},
					{Key: "size", Value: int64(10000)},
					{Key: "storageSize", Value: int64(4000)},
				}}})}, nil
			case "$indexStats":
				return nil, nil
			case "$sample":
				return [][]byte{mustBSON(t, bson.D{{Key: "_id", Value: "d1"}, {Key: "val", Value: int32(1)}})}, nil
			default:
				return nil, errors.New("unexpected stage")
			}
		},
		listIndexesFn: func(db, coll string) ([][]byte, error) {
			if coll == "active_orders_view" {
				viewTouched = true
				return nil, errors.New("CommandNotSupportedOnView")
			}
			return [][]byte{mustBSON(t, bson.D{{Key: "name", Value: "_id_"}, {Key: "key", Value: bson.D{{Key: "_id", Value: 1}}}})}, nil
		},
	}

	colls, _, _, warns := collectCollections(context.Background(), fc, []string{"app"}, Options{
		SampleDocsPerColl: 10,
		MaxSampleTime:     5 * time.Second,
	}, anonymize.New(false, ""))

	if viewTouched {
		t.Fatal("view must NEVER have $collStats, listIndexes, $indexStats, or $sample executed against it")
	}
	if len(colls) != 3 {
		t.Fatalf("expected 3 collections (orders, active_orders_view, sensor_metrics; excluding system.buckets.*), got %d", len(colls))
	}
	byName := make(map[string]schema.CollectionCapture)
	for _, c := range colls {
		byName[c.Collection] = c
	}
	if byName["active_orders_view"].CollectionType != "view" || byName["active_orders_view"].SampledDocs != 0 {
		t.Errorf("view metadata mismatch: %+v", byName["active_orders_view"])
	}
	if byName["sensor_metrics"].CollectionType != "timeseries" || byName["sensor_metrics"].DocumentCount != 50 {
		t.Errorf("timeseries metadata mismatch: %+v", byName["sensor_metrics"])
	}
	if byName["orders"].CollectionType != "collection" || byName["orders"].SampledDocs != 1 {
		t.Errorf("regular collection mismatch: %+v", byName["orders"])
	}
	foundViewWarn := false
	for _, w := range warns {
		if strings.Contains(w, "view") {
			foundViewWarn = true
		}
	}
	if !foundViewWarn {
		t.Errorf("expected informational warning for skipped view, got: %v", warns)
	}
}
func TestCollectCollections_WarningsSearchIndexesAndFreshFallbackCtx(t *testing.T) {
	findCtxHealthy := false
	fc := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			if cmd[0].Key == "listCollections" {
				return mustBSON(t, bson.D{{Key: "cursor", Value: bson.D{
					{Key: "id", Value: int64(0)},
					{Key: "firstBatch", Value: bson.A{
						bson.D{{Key: "name", Value: "docs"}, {Key: "type", Value: "collection"}},
						bson.D{{Key: "name", Value: "metrics_ts"}, {Key: "type", Value: "timeseries"}},
					}},
				}}}), nil
			}
			return nil, errors.New("unexpected command")
		},
		aggregateFn: func(db, coll string, pipeline [][]mongoclient.KV) ([][]byte, error) {
			stage := pipeline[0][0].Key
			switch stage {
			case "$collStats":
				return [][]byte{mustBSON(t, bson.D{{Key: "storageStats", Value: bson.D{
					{Key: "count", Value: int64(10)},
					{Key: "size", Value: int64(2000)},
				}}})}, nil
			case "$indexStats":
				return nil, errors.New("Unauthorized: $indexStats denied")
			case "$listSearchIndexes":
				if coll == "docs" {
					return [][]byte{mustBSON(t, bson.D{
						{Key: "name", Value: "vec_idx"},
						{Key: "type", Value: "vectorSearch"},
						{Key: "latestDefinition", Value: bson.D{
							{Key: "fields", Value: bson.A{bson.D{{Key: "path", Value: "embedding"}}}},
						}},
					})}, nil
				}
				return nil, errors.New("unsupported")
			case "$sample":
				time.Sleep(80 * time.Millisecond)
				return nil, context.DeadlineExceeded
			default:
				return nil, errors.New("unexpected stage")
			}
		},
		listIndexesFn: func(db, coll string) ([][]byte, error) {
			if coll == "metrics_ts" {
				return nil, errors.New("Unauthorized: listIndexes denied")
			}
			return [][]byte{
				mustBSON(t, bson.D{
					{Key: "name", Value: "wc_proj"},
					{Key: "key", Value: bson.D{{Key: "$**", Value: int32(1)}}},
					{Key: "wildcardProjection", Value: bson.D{{Key: "meta", Value: int32(1)}}},
				}),
			}, nil
		},
		findCtxFn: func(ctx context.Context, db, coll, sortField string, sortDesc bool, limit int64) ([][]byte, error) {
			if ctx.Err() == nil {
				findCtxHealthy = true
			}
			return [][]byte{mustBSON(t, bson.D{{Key: "_id", Value: "d1"}, {Key: "a", Value: int32(1)}})}, nil
		},
	}

	colls, _, _, warns := collectCollections(t.Context(), fc, []string{"app"}, Options{
		SampleDocsPerColl: 5,
		MaxSampleTime:     50 * time.Millisecond,
	}, anonymize.New(false, ""))

	if !findCtxHealthy {
		t.Error("FindRaw fallback received an already-expired context after $sample timeout")
	}
	if len(colls) != 2 {
		t.Fatalf("len(colls) = %d, want 2", len(colls))
	}
	foundVector := false
	for _, idx := range colls[0].Indexes {
		if idx.Name == "vec_idx" && len(idx.KeyTypes) == 1 && idx.KeyTypes[0] == "vector" {
			foundVector = true
		}
	}
	if !foundVector {
		t.Errorf("expected Atlas vectorSearch index from $listSearchIndexes, got %+v", colls[0].Indexes)
	}
	joinedWarns := strings.Join(warns, "\n")
	for _, wantSub := range []string{"$indexStats unavailable", "listIndexes failed", "wildcardProjection", "Time-series collection"} {
		if !strings.Contains(joinedWarns, wantSub) {
			t.Errorf("warnings missing %q; got:\n%s", wantSub, joinedWarns)
		}
	}
}
func TestAtlasSearchIndexes_MappingsFieldsVectorFilterAndDocSampling(t *testing.T) {
	red := anonymize.New(true, "search-salt")
	emb := make(bson.A, 16)
	for i := range emb {
		emb[i] = 0.25
	}
	fc := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			if cmd[0].Key == "listCollections" {
				return mustBSON(t, bson.D{{Key: "cursor", Value: bson.D{
					{Key: "id", Value: int64(0)},
					{Key: "firstBatch", Value: bson.A{bson.D{{Key: "name", Value: "articles"}, {Key: "type", Value: "collection"}}}},
				}}}), nil
			}
			return nil, errors.New("unexpected")
		},
		aggregateFn: func(db, coll string, pipeline [][]mongoclient.KV) ([][]byte, error) {
			switch pipeline[0][0].Key {
			case "$collStats":
				return [][]byte{mustBSON(t, bson.D{{Key: "storageStats", Value: bson.D{{Key: "count", Value: int64(1)}, {Key: "size", Value: int64(512)}}}})}, nil
			case "$indexStats":
				return nil, nil
			case "$listSearchIndexes":
				return [][]byte{
					mustBSON(t, bson.D{
						{Key: "name", Value: "default_search"},
						{Key: "type", Value: "search"},
						{Key: "latestDefinition", Value: bson.D{
							{Key: "mappings", Value: bson.D{
								{Key: "dynamic", Value: false},
								{Key: "fields", Value: bson.D{
									{Key: "title", Value: bson.D{{Key: "type", Value: "string"}}},
									{Key: "meta", Value: bson.D{
										{Key: "type", Value: "document"},
										{Key: "fields", Value: bson.D{{Key: "summary", Value: bson.D{{Key: "type", Value: "string"}}}}},
									}},
								}},
							}},
						}},
					}),
					mustBSON(t, bson.D{
						{Key: "name", Value: "vec_idx"},
						{Key: "type", Value: "vectorSearch"},
						{Key: "latestDefinition", Value: bson.D{
							{Key: "fields", Value: bson.A{
								bson.D{{Key: "type", Value: "vector"}, {Key: "path", Value: "embedding"}, {Key: "numDimensions", Value: int32(16)}},
								bson.D{{Key: "type", Value: "filter"}, {Key: "path", Value: "tenant"}},
							}},
						}},
					}),
				}, nil
			case "$sample":
				return [][]byte{mustBSON(t, bson.D{
					{Key: "_id", Value: "a1"},
					{Key: "title", Value: "hello world"},
					{Key: "meta", Value: bson.D{{Key: "summary", Value: "short summary"}}},
					{Key: "embedding", Value: emb},
					{Key: "tenant", Value: "acme"},
				})}, nil
			default:
				return nil, errors.New("unexpected")
			}
		},
		listIndexesFn: func(db, coll string) ([][]byte, error) {
			return [][]byte{mustBSON(t, bson.D{{Key: "name", Value: "_id_"}, {Key: "key", Value: bson.D{{Key: "_id", Value: 1}}}})}, nil
		},
	}

	colls, _, rawKeysByNSIdx, _ := collectCollections(t.Context(), fc, []string{"app"}, Options{SampleDocsPerColl: 5, MaxSampleTime: time.Second}, red)
	if len(colls) != 1 || len(colls[0].DocSamples) != 1 {
		t.Fatalf("collectCollections returned colls=%d samples=%d, want 1 / 1", len(colls), len(colls[0].DocSamples))
	}
	redNS := colls[0].Database + "." + colls[0].Collection
	searchIdxName := red.Index("default_search")
	vecIdxName := red.Index("vec_idx")
	if got := rawKeysByNSIdx[redNS+"|"+searchIdxName]; len(got) != 2 || got[0] != "meta.summary" || got[1] != "title" {
		t.Errorf("rawKeysByNSIdx[search] = %v, want [meta.summary title]", got)
	}
	if got := rawKeysByNSIdx[redNS+"|"+vecIdxName]; len(got) != 2 || got[0] != "embedding" || got[1] != "tenant" {
		t.Errorf("rawKeysByNSIdx[vectorSearch] = %v, want [embedding tenant]", got)
	}
	var vecIdx schema.IndexCapture
	for _, idx := range colls[0].Indexes {
		if idx.Name == vecIdxName {
			vecIdx = idx
		}
	}
	if len(vecIdx.KeyTypes) != 2 || vecIdx.KeyTypes[0] != "vector" || vecIdx.KeyTypes[1] != "asc" {
		t.Errorf("vectorSearch KeyTypes = %v, want [vector asc]", vecIdx.KeyTypes)
	}
	idxSamples := colls[0].DocSamples[0].IndexSamples
	if len(idxSamples) != 2 {
		t.Fatalf("len(IndexSamples) = %d, want 2 (search + vectorSearch)", len(idxSamples))
	}
	for _, s := range idxSamples {
		if s.IndexName == searchIdxName && (s.EntryCount != 1 || s.TextStringCount != 2) {
			t.Errorf("search IndexSample = %+v, want EntryCount=1 TextStringCount=2", s)
		}
		if s.IndexName == vecIdxName && (s.EntryCount != 1 || len(s.EntryShapes) != 1 || s.EntryShapes[0].VectorTotalDims != 16) {
			t.Errorf("vectorSearch IndexSample = %+v, want EntryCount=1 VectorTotalDims=16", s)
		}
	}
}
