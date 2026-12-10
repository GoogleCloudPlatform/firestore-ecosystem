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
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/mongoclient"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/gather/schema"
)

type fakeMongoClient struct {
	runCommandFn      func(db string, cmd []mongoclient.KV) ([]byte, error)
	listDBsFn         func() ([]string, error)
	listCollsFn       func(db string) ([]string, error)
	estCountFn        func(db, coll string) (int64, error)
	listIndexesFn     func(db, coll string) ([][]byte, error)
	aggregateFn       func(db, coll string, pipeline [][]mongoclient.KV) ([][]byte, error)
	findFn            func(db, coll, sortField string, sortDesc bool, limit int64) ([][]byte, error)
	findCtxFn         func(ctx context.Context, db, coll, sortField string, sortDesc bool, limit int64) ([][]byte, error)
	watchClusterFn    func(onEvent func(raw []byte) bool) error
	watchCollectionFn func(db, coll string, onEvent func(raw []byte) bool) error
}

func (f *fakeMongoClient) Ping(context.Context) error       { return nil }
func (f *fakeMongoClient) Disconnect(context.Context) error { return nil }
func (f *fakeMongoClient) ListDatabaseNames(context.Context) ([]string, error) {
	if f.listDBsFn != nil {
		return f.listDBsFn()
	}
	return nil, nil
}
func (f *fakeMongoClient) ListCollectionNames(_ context.Context, db string) ([]string, error) {
	if f.listCollsFn != nil {
		return f.listCollsFn(db)
	}
	return nil, nil
}
func (f *fakeMongoClient) EstimatedDocumentCount(_ context.Context, db, coll string) (int64, error) {
	if f.estCountFn != nil {
		return f.estCountFn(db, coll)
	}
	return 0, errors.New("not implemented")
}
func (f *fakeMongoClient) RunCommandRaw(_ context.Context, db string, cmd []mongoclient.KV) ([]byte, error) {
	if f.runCommandFn != nil {
		return f.runCommandFn(db, cmd)
	}
	return nil, errors.New("command not mocked")
}
func (f *fakeMongoClient) ListIndexesRaw(_ context.Context, db, coll string) ([][]byte, error) {
	if f.listIndexesFn != nil {
		return f.listIndexesFn(db, coll)
	}
	return nil, nil
}
func (f *fakeMongoClient) AggregateRaw(_ context.Context, db, coll string, pipeline [][]mongoclient.KV) ([][]byte, error) {
	if f.aggregateFn != nil {
		return f.aggregateFn(db, coll, pipeline)
	}
	return nil, errors.New("aggregate not mocked")
}
func (f *fakeMongoClient) FindRaw(ctx context.Context, db, coll, sortField string, sortDesc bool, limit int64) ([][]byte, error) {
	if f.findCtxFn != nil {
		return f.findCtxFn(ctx, db, coll, sortField, sortDesc, limit)
	}
	if f.findFn != nil {
		return f.findFn(db, coll, sortField, sortDesc, limit)
	}
	return nil, errors.New("find not mocked")
}
func (f *fakeMongoClient) WatchClusterRaw(_ context.Context, _ bool, _ time.Duration, _ int, onEvent func(raw []byte) bool) error {
	if f.watchClusterFn != nil {
		return f.watchClusterFn(onEvent)
	}
	return errors.New("cluster watch unsupported")
}
func (f *fakeMongoClient) WatchCollectionRaw(_ context.Context, db, coll string, _ bool, _ time.Duration, _ int, onEvent func(raw []byte) bool) error {
	if f.watchCollectionFn != nil {
		return f.watchCollectionFn(db, coll, onEvent)
	}
	return errors.New("collection watch unsupported")
}

func mustBSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := bson.Marshal(v)
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	return b
}

func TestDiscoverTopology_HelloFallsBackToIsMaster(t *testing.T) {
	fc := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			switch cmd[0].Key {
			case "buildInfo":
				return mustBSON(t, bson.D{{Key: "version", Value: "4.0.18"}}), nil
			case "hello":
				return nil, errors.New("CommandNotFound: no such command: 'hello'")
			case "isMaster":
				return mustBSON(t, bson.D{
					{Key: "setName", Value: "rs0"},
					{Key: "primary", Value: "mongo-0:27017"},
					{Key: "hosts", Value: bson.A{"mongo-0:27017", "mongo-1:27017", "mongo-2:27017"}},
					{Key: "arbiters", Value: bson.A{"mongo-arb:27017"}},
					{Key: "me", Value: "mongo-1:27017"},
					{Key: "ismaster", Value: false},
				}), nil
			default:
				return nil, errors.New("unexpected command")
			}
		},
	}

	meta, nodes, warnings := DiscoverTopology(context.Background(), "mongodb://mongo-0:27017", fc)
	if len(warnings) != 0 {
		t.Fatalf("expected 0 warnings when isMaster fallback succeeds, got: %v", warnings)
	}
	if meta.MongoDBVersion != "4.0.18" {
		t.Errorf("version = %q, want 4.0.18", meta.MongoDBVersion)
	}
	if meta.TopologyType != "replicaset" || meta.ReplicaSetName != "rs0" {
		t.Errorf("topology = %s/%s, want replicaset/rs0", meta.TopologyType, meta.ReplicaSetName)
	}
	if len(nodes) != 3 {
		t.Fatalf("discovered %d nodes, want 3 (arbiter must be excluded)", len(nodes))
	}
	for _, n := range nodes {
		if strings.Contains(n.Host, "arb") {
			t.Errorf("arbiter %q must never be added to discovered nodes", n.Host)
		}
	}
}

func TestBuildDirectNodeURIAndShardedRoleVerification(t *testing.T) {
	// 1. Copy path DB into authSource when authSource query param is absent.
	u1, err := buildDirectNodeURI("mongodb://alice:secret@rs0-a:27017/mydb?replicaSet=rs0", "rs0-b:27017")
	if err != nil {
		t.Fatalf("buildDirectNodeURI(path db): %v", err)
	}
	p1, err := url.Parse(u1)
	if err != nil {
		t.Fatalf("parse u1: %v", err)
	}
	if p1.Host != "rs0-b:27017" || p1.Query().Get("authSource") != "mydb" || p1.Query().Get("directConnection") != "true" || p1.Query().Get("replicaSet") != "" {
		t.Errorf("unexpected direct URI from path db: %q", u1)
	}

	// 2. Preserve explicit authSource query param over path DB, and add tls=true for mongodb+srv://.
	u2, err := buildDirectNodeURI("mongodb+srv://alice:secret@cluster0.mongodb.net/appdb?authSource=custom_auth", "shard0-0.mongodb.net:27017")
	if err != nil {
		t.Fatalf("buildDirectNodeURI(srv): %v", err)
	}
	p2, err := url.Parse(u2)
	if err != nil {
		t.Fatalf("parse u2: %v", err)
	}
	if p2.Scheme != "mongodb" || p2.Query().Get("authSource") != "custom_auth" || p2.Query().Get("tls") != "true" {
		t.Errorf("unexpected direct URI from srv: %q", u2)
	}

	// 3. Sharded topology labels shard members as shard-primary / shard-secondary, and verifyDirectNodeRole corrects out-of-order primaries & detects arbiters.
	shardedFC := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			switch cmd[0].Key {
			case "buildInfo":
				return mustBSON(t, bson.D{{Key: "version", Value: "8.0.4"}}), nil
			case "hello":
				return mustBSON(t, bson.D{{Key: "msg", Value: "isdbgrid"}, {Key: "me", Value: "mongos-0:27017"}}), nil
			case "listShards":
				return mustBSON(t, bson.D{{Key: "shards", Value: bson.A{
					bson.D{{Key: "_id", Value: "shard0"}, {Key: "host", Value: "rs0/s0-a:27017,s0-b:27017,s0-arb:27017"}},
				}}}), nil
			default:
				return nil, errors.New("unexpected")
			}
		},
	}
	meta, nodes, warns := DiscoverTopology(context.Background(), "mongodb://mongos-0:27017", shardedFC)
	if len(warns) != 0 || meta.TopologyType != "sharded" || meta.ShardCount != 1 {
		t.Fatalf("sharded discovery failed: meta=%+v warns=%v", meta, warns)
	}
	if len(nodes) != 4 || nodes[0].Role != "mongos" || nodes[1].Role != "shard-primary" || nodes[2].Role != "shard-secondary" {
		t.Fatalf("unexpected sharded roles: %+v", nodes)
	}

	// Suppose s0-a is actually secondary, s0-b is actually primary, and s0-arb is an arbiter.
	secClient := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			return mustBSON(t, bson.D{{Key: "setName", Value: "rs0"}, {Key: "isWritablePrimary", Value: false}}), nil
		},
	}
	primClient := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			return mustBSON(t, bson.D{{Key: "setName", Value: "rs0"}, {Key: "isWritablePrimary", Value: true}}), nil
		},
	}
	arbClient := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			return mustBSON(t, bson.D{{Key: "setName", Value: "rs0"}, {Key: "arbiterOnly", Value: true}}), nil
		},
	}
	if r := verifyDirectNodeRole(context.Background(), secClient, "shard-primary"); r != "shard-secondary" {
		t.Errorf("verifyDirectNodeRole(secondary) = %q, want shard-secondary", r)
	}
	if r := verifyDirectNodeRole(context.Background(), primClient, "shard-secondary"); r != "shard-primary" {
		t.Errorf("verifyDirectNodeRole(primary) = %q, want shard-primary", r)
	}
	if r := verifyDirectNodeRole(context.Background(), arbClient, "shard-secondary"); r != "arbiter" {
		t.Errorf("verifyDirectNodeRole(arbiter) = %q, want arbiter", r)
	}
}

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

func TestLegacySystemProfileAndCurrentOpFallbacks(t *testing.T) {
	captureStart := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	fc := &fakeMongoClient{
		findFn: func(db, coll, sortField string, sortDesc bool, limit int64) ([][]byte, error) {
			if coll != "system.profile" {
				return nil, errors.New("unexpected coll")
			}
			return [][]byte{
				// Stale COLLSCAN entry BEFORE captureStart: MUST be skipped!
				mustBSON(t, bson.D{
					{Key: "ts", Value: bson.NewDateTimeFromTime(captureStart.Add(-2 * time.Hour))},
					{Key: "op", Value: "query"},
					{Key: "ns", Value: "shop.orders"},
					{Key: "planSummary", Value: "COLLSCAN"},
					{Key: "docsExamined", Value: int64(999999)},
					{Key: "query", Value: bson.D{{Key: "old", Value: true}}},
				}),
				// MongoDB 3.0 legacy query format AFTER captureStart: nscanned, nscannedObjects, top-level query (no command)
				mustBSON(t, bson.D{
					{Key: "ts", Value: bson.NewDateTimeFromTime(captureStart.Add(1 * time.Minute))},
					{Key: "op", Value: "query"},
					{Key: "ns", Value: "shop.orders"},
					{Key: "planSummary", Value: "IXSCAN { status: 1 }"},
					{Key: "nscanned", Value: int64(25)},
					{Key: "nscannedObjects", Value: int64(25)},
					{Key: "nreturned", Value: int64(10)},
					{Key: "query", Value: bson.D{{Key: "status", Value: "open"}}},
				}),
				// MongoDB 3.4/4.0 legacy update format AFTER captureStart: query + updateobj with $unset + lowercase nmatched/nmodified
				mustBSON(t, bson.D{
					{Key: "ts", Value: bson.NewDateTimeFromTime(captureStart.Add(2 * time.Minute))},
					{Key: "op", Value: "update"},
					{Key: "ns", Value: "shop.orders"},
					{Key: "planSummary", Value: "IXSCAN { status: 1 }"},
					{Key: "keysExamined", Value: int64(3)},
					{Key: "docsExamined", Value: int64(3)},
					{Key: "nmatched", Value: int64(3)},
					{Key: "nmodified", Value: int64(2)},
					{Key: "query", Value: bson.D{{Key: "status", Value: "open"}}},
					{Key: "updateobj", Value: bson.D{{Key: "$unset", Value: bson.D{{Key: "tmp", Value: ""}}}}},
				}),
			}, nil
		},
		aggregateFn: func(db, coll string, pipeline [][]mongoclient.KV) ([][]byte, error) {
			return nil, errors.New("Unrecognized pipeline stage name: '$currentOp'")
		},
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			if cmd[0].Key == "currentOp" {
				return mustBSON(t, bson.D{
					{Key: "inprog", Value: bson.A{
						bson.D{
							{Key: "op", Value: "query"},
							{Key: "ns", Value: "shop.users"},
							{Key: "planSummary", Value: "IDHACK"},
							{Key: "query", Value: bson.D{{Key: "_id", Value: "u1"}}},
						},
					}},
				}), nil
			}
			return nil, errors.New("unexpected")
		},
	}

	red := anonymize.New(false, "")
	prof := readSystemProfileAcrossDBs(context.Background(), fc, []string{"shop"}, 100, captureStart, red)
	if prof.CollScanCount != 0 {
		t.Fatalf("stale pre-captureStart COLLSCAN entry was not filtered out: %+v", prof)
	}
	if prof.IXScanCount != 1 || prof.AvgIXScanKeysExamined != 25 || prof.AvgIXScanDocsExamined != 25 {
		t.Errorf("legacy nscanned/nscannedObjects failed: %+v", prof)
	}
	if prof.DMLNonIDFilterCount != 1 || prof.DMLUpdateSampled != 1 || prof.DMLUpdateShrinkOps != 1 {
		t.Errorf("legacy updateobj/nmatched/nmodified failed: %+v", prof)
	}
	if prof.OperatorsSeen["$unset"] != 1 {
		t.Errorf("expected $unset operator from updateobj, got %+v", prof.OperatorsSeen)
	}

	// Verify selectProfileClients selects both primary and secondary data-bearing nodes
	// in deterministic sorted nodeID order (since system.profile is local per mongod).
	secClient := &fakeMongoClient{}
	primClient := &fakeMongoClient{}
	selected := selectProfileClients(
		map[string]mongoclient.Client{"n1": secClient, "n2": primClient},
		map[string]string{"n1": "secondary", "n2": "primary"},
		secClient,
	)
	if len(selected) != 2 || selected[0] != secClient || selected[1] != primClient {
		t.Fatalf("selectProfileClients did not return all data-bearing nodes in sorted nodeID order: got %d clients", len(selected))
	}

	acc := newQueryProfileAccumulator("currentOp")
	sampleCurrentOpInto(context.Background(), fc, acc, red)
	cop := acc.finalize()
	if cop.PointLookupCount != 1 {
		t.Errorf("legacy currentOp inprog fallback failed: %+v", cop)
	}
}

func TestChangeStreamBurst_FallsBackToCollectionWatchOnMongo36(t *testing.T) {
	fc := &fakeMongoClient{
		watchClusterFn: func(onEvent func(raw []byte) bool) error {
			return errors.New("NamespaceNotFound: $changeStream requires MongoDB 4.0+ for deployment watch")
		},
		watchCollectionFn: func(db, coll string, onEvent func(raw []byte) bool) error {
			if db == "shop" && coll == "orders" {
				onEvent(mustBSON(t, bson.D{
					{Key: "operationType", Value: "update"},
					{Key: "ns", Value: bson.D{{Key: "db", Value: "shop"}, {Key: "coll", Value: "orders"}}},
					{Key: "updateDescription", Value: bson.D{
						{Key: "updatedFields", Value: bson.D{{Key: "status", Value: "shipped"}}},
						{Key: "removedFields", Value: bson.A{"tmp"}},
					}},
				}))
				return nil
			}
			return nil
		},
	}

	profs := []schema.CollectionCapture{{
		Database:       "shop",
		Collection:     "orders",
		CollectionType: "collection",
		DocumentCount:  1000,
		Indexes: []schema.IndexCapture{{
			Name:      "status_1",
			KeyFields: []string{"status"},
		}},
	}}
	burst, warn := runChangeStreamBurst(
		context.Background(), fc, profs,
		map[string]string{"shop.orders": "shop.orders"},
		map[string][]string{"shop.orders|status_1": {"status"}},
		2*time.Second, 100, false, anonymize.New(false, ""),
	)
	if warn != "" {
		t.Fatalf("expected clean fallback without warning, got: %s", warn)
	}
	if burst == nil || burst.UpdateEvents != 1 || burst.ShrinkUpdateEvents != 1 {
		t.Fatalf("unexpected fallback burst: %+v", burst)
	}
	if burst.IndexHitsByCollIdx["shop.orders|status_1"] != 1 {
		t.Errorf("expected index hit on status_1, got %+v", burst.IndexHitsByCollIdx)
	}
}

func TestChangeStreamBurst_AnonymizedFieldsOverlapReplaceAndRetryableVsTxn(t *testing.T) {
	runWithAnonymize := func(anon bool) (*schema.ChangeStreamBurst, []schema.CollectionCapture, *anonymize.Redactor) {
		red := anonymize.New(anon, "test-salt-42")
		redNS := red.Namespace("shop.orders")
		idxZipName := red.Index("user_zip_idx")
		idxSkuName := red.Index("items_sku_idx")
		idxUserName := red.Index("user_root_idx")

		profs := []schema.CollectionCapture{{
			Database:       red.DB("shop"),
			Collection:     red.Collection("orders"),
			CollectionType: "collection",
			DocumentCount:  5000,
			Indexes: []schema.IndexCapture{
				{Name: "_id_", KeyFields: []string{"_id"}},
				{Name: idxZipName, KeyFields: []string{red.Field("user.address.zip")}},
				{Name: idxSkuName, KeyFields: []string{red.Field("items.sku")}},
				{Name: idxUserName, KeyFields: []string{red.Field("user")}},
			},
		}}
		rawToRed := map[string]string{"shop.orders": redNS}
		rawKeyFields := map[string][]string{
			redNS + "|" + idxZipName:  {"user.address.zip"},
			redNS + "|" + idxSkuName:  {"items.sku"},
			redNS + "|" + idxUserName: {"user"},
		}

		lsidA := mustBSON(t, bson.D{{Key: "id", Value: "session-A"}})
		lsidB := mustBSON(t, bson.D{{Key: "id", Value: "session-B"}})
		txn1, txn2, txn9 := int64(1), int64(2), int64(9)

		events := [][]byte{
			// 1. Update parent "user.address" -> overlaps "user.address.zip" AND "user" (retryable single-doc write: lsidA/txn1)
			mustBSON(t, bson.D{
				{Key: "operationType", Value: "update"},
				{Key: "lsid", Value: bson.Raw(lsidA)},
				{Key: "txnNumber", Value: txn1},
				{Key: "ns", Value: bson.D{{Key: "db", Value: "shop"}, {Key: "coll", Value: "orders"}}},
				{Key: "updateDescription", Value: bson.D{
					{Key: "updatedFields", Value: bson.D{{Key: "user.address", Value: bson.D{{Key: "zip", Value: "98109"}}}}},
				}},
			}),
			// 2. Update array element "items.0.sku" -> normalized to "items.sku" -> overlaps "items.sku" (retryable single-doc write: lsidA/txn2)
			mustBSON(t, bson.D{
				{Key: "operationType", Value: "update"},
				{Key: "lsid", Value: bson.Raw(lsidA)},
				{Key: "txnNumber", Value: txn2},
				{Key: "ns", Value: bson.D{{Key: "db", Value: "shop"}, {Key: "coll", Value: "orders"}}},
				{Key: "updateDescription", Value: bson.D{
					{Key: "updatedFields", Value: bson.D{{Key: "items.0.sku", Value: "SKU-99"}}},
				}},
			}),
			// 3. ReplaceOne -> hits ALL 3 non-_id secondary indexes! (Part 1 of 2-doc ACID txn: lsidB/txn9)
			mustBSON(t, bson.D{
				{Key: "operationType", Value: "replace"},
				{Key: "lsid", Value: bson.Raw(lsidB)},
				{Key: "txnNumber", Value: txn9},
				{Key: "ns", Value: bson.D{{Key: "db", Value: "shop"}, {Key: "coll", Value: "orders"}}},
			}),
			// 4. Insert inside the same multi-doc ACID txn (Part 2 of 2-doc ACID txn: lsidB/txn9)
			mustBSON(t, bson.D{
				{Key: "operationType", Value: "insert"},
				{Key: "lsid", Value: bson.Raw(lsidB)},
				{Key: "txnNumber", Value: txn9},
				{Key: "ns", Value: bson.D{{Key: "db", Value: "shop"}, {Key: "coll", Value: "orders"}}},
			}),
		}

		fc := &fakeMongoClient{
			watchClusterFn: func(onEvent func(raw []byte) bool) error {
				for _, ev := range events {
					if !onEvent(ev) {
						break
					}
				}
				return nil
			},
		}

		burst, warn := runChangeStreamBurst(
			context.Background(), fc, profs, rawToRed, rawKeyFields,
			2*time.Second, 100, false, red,
		)
		if warn != "" {
			t.Fatalf("unexpected warn (anon=%v): %s", anon, warn)
		}
		applyChangeStreamIndexFrequencies(profs, []schema.ChangeStreamBurst{*burst})
		return burst, profs, red
	}

	rawBurst, rawProfs, _ := runWithAnonymize(false)
	anonBurst, anonProfs, anonRed := runWithAnonymize(true)

	// Retryable writes (lsidA/txn1, lsidA/txn2) have count=1 each -> NOT counted.
	// Multi-doc transaction (lsidB/txn9) has count=2 -> TransactionEvents == 2!
	if rawBurst.TransactionEvents != 2 || anonBurst.TransactionEvents != 2 {
		t.Fatalf("TransactionEvents raw=%d anon=%d, want 2 (excluding single-doc retryable writes)",
			rawBurst.TransactionEvents, anonBurst.TransactionEvents)
	}

	// Verify 100% hit parity between anonymized and raw runs:
	// Total updates+replaces = 3 (2 updates + 1 replace):
	//   user_zip_idx: 1 (update #1) + 1 (replace #3) = 2 -> 2/3
	//   items_sku_idx: 1 (update #2 items.0.sku) + 1 (replace #3) = 2 -> 2/3
	//   user_root_idx: 1 (update #1) + 1 (replace #3) = 2 -> 2/3
	wantFreq := 2.0 / 3.0
	for _, idxName := range []string{"user_zip_idx", "items_sku_idx", "user_root_idx"} {
		gotRaw := rawProfs[0].IndexUpdateFreq[idxName]
		gotAnon := anonProfs[0].IndexUpdateFreq[anonRed.Index(idxName)]
		if gotRaw < wantFreq-1e-9 || gotRaw > wantFreq+1e-9 {
			t.Errorf("raw IndexUpdateFreq[%s] = %.4f, want %.4f", idxName, gotRaw, wantFreq)
		}
		if gotAnon != gotRaw {
			t.Errorf("anonymized IndexUpdateFreq[%s] = %.4f != raw %.4f", idxName, gotAnon, gotRaw)
		}
	}

	// Ensure zero raw field/collection/index names leaked into serialized anonymized burst.
	encoded, err := json.Marshal(anonBurst)
	if err != nil {
		t.Fatal(err)
	}
	s := string(encoded)
	for _, secret := range []string{"shop", "orders", "user.address", "items.sku", "user_zip_idx", "SKU-99"} {
		if strings.Contains(s, secret) {
			t.Errorf("raw identifier %q leaked into anonymized ChangeStreamBurst JSON: %s", secret, s)
		}
	}
}

func TestAtlasSharedTierPermissionDeniedDegradation(t *testing.T) {
	permErr := errors.New("Unauthorized: not authorized on admin to execute command")
	fc := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			switch cmd[0].Key {
			case "hello", "isMaster", "serverStatus", "top", "listCollections", "collStats":
				return nil, permErr
			default:
				return nil, permErr
			}
		},
		listCollsFn: func(db string) ([]string, error) {
			return []string{"products"}, nil
		},
		estCountFn: func(db, coll string) (int64, error) {
			return 250, nil
		},
		listIndexesFn: func(db, coll string) ([][]byte, error) {
			return [][]byte{
				mustBSON(t, bson.D{{Key: "name", Value: "_id_"}, {Key: "key", Value: bson.D{{Key: "_id", Value: 1}}}}),
				mustBSON(t, bson.D{{Key: "name", Value: "sku_1"}, {Key: "key", Value: bson.D{{Key: "sku", Value: 1}}}}),
			}, nil
		},
		aggregateFn: func(db, coll string, pipeline [][]mongoclient.KV) ([][]byte, error) {
			stage := pipeline[0][0].Key
			if stage == "$sample" {
				return [][]byte{mustBSON(t, bson.D{{Key: "_id", Value: "p1"}, {Key: "sku", Value: "A1"}})}, nil
			}
			return nil, permErr
		},
		findFn: func(db, coll, sortField string, sortDesc bool, limit int64) ([][]byte, error) {
			return nil, permErr
		},
		watchClusterFn:    func(func([]byte) bool) error { return permErr },
		watchCollectionFn: func(string, string, func([]byte) bool) error { return permErr },
	}

	red := anonymize.New(false, "")
	meta, nodes, topoWarns := DiscoverTopology(context.Background(), "mongodb+srv://ro@cluster0.mongodb.net/", fc)
	if !meta.IsAtlas || len(nodes) != 0 || len(topoWarns) == 0 {
		t.Fatalf("expected Atlas shared topology degradation warning, got meta=%+v nodes=%v warns=%v", meta, nodes, topoWarns)
	}

	colls, rawMap, rawKeys, collWarns := collectCollections(context.Background(), fc, []string{"app"}, Options{
		SampleDocsPerColl: 10,
		MaxSampleTime:     2 * time.Second,
	}, red)
	if len(colls) != 1 || colls[0].DocumentCount != 250 || colls[0].SampledDocs != 1 || len(colls[0].Indexes) != 2 {
		t.Fatalf("expected degraded storage + sample capture to succeed, got %+v", colls)
	}
	if len(collWarns) == 0 {
		t.Errorf("expected warning when $collStats/collStats is denied")
	}

	if _, serr := sampleServerStatus(context.Background(), fc, "n0", "uri-endpoint"); serr == nil {
		t.Errorf("expected serverStatus error on Atlas shared tier")
	}
	topStats := sampleTopStats(context.Background(), map[string]mongoclient.Client{"n0": fc}, red)
	if len(topStats) != 0 {
		t.Errorf("expected empty topStats when denied, got %+v", topStats)
	}
	prof := readSystemProfileAcrossDBs(context.Background(), fc, []string{"app"}, 100, time.Time{}, red)
	if prof.TotalSampledOps != 0 {
		t.Errorf("expected 0 profile ops when denied, got %d", prof.TotalSampledOps)
	}
	burst, bwarn := runChangeStreamBurst(context.Background(), fc, colls, rawMap, rawKeys, 2*time.Second, 10, false, red)
	if burst != nil || bwarn == "" {
		t.Errorf("expected Change Stream skip warning when denied, got burst=%+v warn=%q", burst, bwarn)
	}
}

func TestEnableSampledProfiler_RefusesUnsampledFallbackOnLegacy(t *testing.T) {
	fc := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			if cmd[0].Key == "profile" && cmd[0].Value == -1 {
				return mustBSON(t, bson.D{{Key: "was", Value: int64(0)}, {Key: "slowms", Value: int64(100)}}), nil
			}
			return nil, errors.New("IDLUnknownField: sampleRate is not allowed")
		},
	}
	st, err := probeProfilerState(context.Background(), fc, "shop")
	if err != nil {
		t.Fatalf("probeProfilerState: %v", err)
	}
	needsRestore, err := applySampledProfiler(context.Background(), fc, "shop", 0.02, len(st.filterRaw) > 0)
	if err == nil || !strings.Contains(err.Error(), "MongoDB 3.6+") {
		t.Fatalf("expected MongoDB 3.6+ hint error, got: %v", err)
	}
	if needsRestore {
		t.Fatalf("expected needsRestore=false on explicit server rejection")
	}
}

func TestParseMongoDBLogReader_LegacyPlainTextLogs(t *testing.T) {
	legacyLog := strings.Join([]string{
		`2020-05-12T10:11:12.345+0000 I COMMAND  [conn12] command shop.orders appName: "web" command: find { find: "orders", filter: { status: "open" } } planSummary: IXSCAN { status: 1 } keysExamined:50 docsExamined:50 cursorExhausted:1 numYields:0 nreturned:50 12ms`,
		`2018-01-01T00:00:00.000+0000 I QUERY    [conn5] query shop.users query: { _id: ObjectId('507f1f77bcf86cd799439011') } planSummary: IDHACK nscanned:1 nscannedObjects:1 nreturned:1 2ms`,
		`2020-05-12T10:11:13.000+0000 I WRITE    [conn8] update shop.orders command: { q: { status: "open" }, u: { $unset: { tmp: "" } }, multi: false } planSummary: IXSCAN { status: 1 } keysExamined:5 docsExamined:5 nMatched:5 nModified:4 3ms`,
		`2020-05-12T10:11:14.000+0000 I WRITE    [conn9] remove shop.sessions command: { q: { expired: true }, limit: 0 } planSummary: COLLSCAN keysExamined:0 docsExamined:100 ndeleted:10 4ms`,
	}, "\n")

	prof, err := ParseMongoDBLogReader(strings.NewReader(legacyLog), anonymize.New(false, ""))
	if err != nil {
		t.Fatalf("ParseMongoDBLogReader failed: %v", err)
	}
	if prof.TotalSampledOps != 4 {
		t.Errorf("TotalSampledOps = %d, want 4", prof.TotalSampledOps)
	}
	if prof.IXScanCount != 1 || prof.AvgIXScanKeysExamined != 50 {
		t.Errorf("IXScan = %d (avgKeys=%v), want 1 (50)", prof.IXScanCount, prof.AvgIXScanKeysExamined)
	}
	if prof.PointLookupCount != 1 {
		t.Errorf("PointLookupCount = %d, want 1", prof.PointLookupCount)
	}
	if prof.DMLNonIDFilterCount != 2 || prof.DMLUpdateSampled != 1 || prof.DMLDeleteSampled != 1 || prof.DMLUpdateShrinkOps != 1 {
		t.Errorf("legacy DML mismatch: %+v", prof)
	}
}

func TestWrapWireVersionHint(t *testing.T) {
	err := mongoclient.WrapWireVersionHint(errors.New("server reports wire version 6, but this version of the Go driver requires at least 9"))
	if !strings.Contains(err.Error(), "-mongo36") || !strings.Contains(err.Error(), "-mongo26") {
		t.Errorf("expected binary selection hint, got: %v", err)
	}
}

func TestSelectProfileClients_AllDataBearingNodes(t *testing.T) {
	// 1. 3-node Replica Set + arbiter: selects primary + both secondaries in deterministic sorted nodeID order, excluding arbiter.
	rsPrim := &fakeMongoClient{}
	rsSecA := &fakeMongoClient{}
	rsSecB := &fakeMongoClient{}
	rsArb := &fakeMongoClient{}
	fallback := &fakeMongoClient{}

	rsSelected := selectProfileClients(
		map[string]mongoclient.Client{
			"rs0-2": rsSecB,
			"rs0-0": rsPrim,
			"rs0-3": rsArb,
			"rs0-1": rsSecA,
		},
		map[string]string{
			"rs0-0": "primary",
			"rs0-1": "secondary",
			"rs0-2": "secondary",
			"rs0-3": "arbiter",
		},
		fallback,
	)
	if len(rsSelected) != 3 {
		t.Fatalf("RS3 selected %d clients, want 3 (primary + 2 secondaries, excluding arbiter)", len(rsSelected))
	}
	if rsSelected[0] != rsPrim || rsSelected[1] != rsSecA || rsSelected[2] != rsSecB {
		t.Errorf("RS3 clients not in deterministic sorted nodeID order [rs0-0, rs0-1, rs0-2]")
	}

	// 2. Sharded cluster: selects all shard-primaries + shard-secondaries in sorted order, excluding mongos and arbiter.
	mongos := &fakeMongoClient{}
	s0Prim := &fakeMongoClient{}
	s0Sec := &fakeMongoClient{}
	s1Prim := &fakeMongoClient{}
	s1Sec := &fakeMongoClient{}
	s1Arb := &fakeMongoClient{}

	shardedSelected := selectProfileClients(
		map[string]mongoclient.Client{
			"mongos-0":    mongos,
			"shard1-sec":  s1Sec,
			"shard0-prim": s0Prim,
			"shard1-arb":  s1Arb,
			"shard0-sec":  s0Sec,
			"shard1-prim": s1Prim,
		},
		map[string]string{
			"mongos-0":    "mongos",
			"shard0-prim": "shard-primary",
			"shard0-sec":  "shard-secondary",
			"shard1-prim": "shard-primary",
			"shard1-sec":  "shard-secondary",
			"shard1-arb":  "arbiter",
		},
		fallback,
	)
	if len(shardedSelected) != 4 {
		t.Fatalf("sharded selected %d clients, want 4 (excluding mongos and arbiter)", len(shardedSelected))
	}
	if shardedSelected[0] != s0Prim || shardedSelected[1] != s0Sec || shardedSelected[2] != s1Prim || shardedSelected[3] != s1Sec {
		t.Errorf("sharded clients not in deterministic sorted nodeID order [shard0-prim, shard0-sec, shard1-prim, shard1-sec]")
	}

	// 3. Fallback when only mongos/arbiter exist.
	fbSelected := selectProfileClients(
		map[string]mongoclient.Client{"mongos-0": mongos, "arb-0": rsArb},
		map[string]string{"mongos-0": "mongos", "arb-0": "arbiter"},
		fallback,
	)
	if len(fbSelected) != 1 || fbSelected[0] != fallback {
		t.Fatalf("expected fallback client when no data-bearing nodes exist, got %d clients", len(fbSelected))
	}
}

func TestEnableAndRestoreSampledProfilerAcrossClients(t *testing.T) {
	type profileState struct {
		enabled  bool
		restored bool
		level    int64
		slowms   int64
		rate     float64
	}
	makeNode := func(rejectEnable bool, initWas, initSlowMS int64, initRate float64) (*fakeMongoClient, *profileState) {
		st := &profileState{level: initWas, slowms: initSlowMS, rate: initRate}
		fc := &fakeMongoClient{
			runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
				if len(cmd) == 0 || cmd[0].Key != "profile" {
					return nil, errors.New("unexpected command")
				}
				switch v := cmd[0].Value.(type) {
				case int:
					if v == -1 {
						return mustBSON(t, bson.D{
							{Key: "was", Value: st.level},
							{Key: "slowms", Value: st.slowms},
							{Key: "sampleRate", Value: st.rate},
						}), nil
					}
					if v == 1 {
						if rejectEnable {
							return nil, errors.New("Unauthorized: cannot set profile on member")
						}
						st.enabled = true
						return mustBSON(t, bson.D{{Key: "ok", Value: 1}}), nil
					}
				case int64:
					if v == initWas {
						st.restored = true
						return mustBSON(t, bson.D{{Key: "ok", Value: 1}}), nil
					}
				}
				return nil, errors.New("unexpected profile value")
			},
		}
		return fc, st
	}

	prim, primSt := makeNode(false, 0, 100, 1.0)
	secReject, secRejectSt := makeNode(true, 0, 100, 1.0)
	secOK, secOKSt := makeNode(false, 1, 50, 0.5)

	red := anonymize.New(false, "")
	restoreList, warns := enableSampledProfilerAcrossClients(
		context.Background(),
		[]mongoclient.Client{prim, secReject, secOK},
		[]string{"shop"},
		0.02,
		red,
	)

	if len(warns) != 1 || !strings.Contains(warns[0], "shop") {
		t.Fatalf("expected 1 non-fatal warning for rejecting secondary, got: %v", warns)
	}
	if !primSt.enabled || !secOKSt.enabled || secRejectSt.enabled {
		t.Fatalf("expected primary and healthy secondary enabled, rejecting secondary skipped: prim=%+v secOK=%+v secReject=%+v", primSt, secOKSt, secRejectSt)
	}
	if len(restoreList) != 2 {
		t.Fatalf("restoreList len = %d, want 2", len(restoreList))
	}

	restoreProfilers(context.Background(), restoreList, io.Discard, "")
	if !primSt.restored || !secOKSt.restored || secRejectSt.restored {
		t.Errorf("expected all modified members restored and unmodified skipped: prim=%+v secOK=%+v secReject=%+v", primSt, secOKSt, secRejectSt)
	}
}

func TestSampleCurrentOpAcrossClients_PrimaryAndSecondary(t *testing.T) {
	prim := &fakeMongoClient{
		aggregateFn: func(db, coll string, pipeline [][]mongoclient.KV) ([][]byte, error) {
			return [][]byte{
				mustBSON(t, bson.D{
					{Key: "op", Value: "insert"},
					{Key: "ns", Value: "shop.orders"},
				}),
			}, nil
		},
	}
	sec := &fakeMongoClient{
		aggregateFn: func(db, coll string, pipeline [][]mongoclient.KV) ([][]byte, error) {
			return [][]byte{
				mustBSON(t, bson.D{
					{Key: "op", Value: "query"},
					{Key: "ns", Value: "shop.orders"},
					{Key: "planSummary", Value: "IXSCAN { customerId: 1 }"},
					{Key: "command", Value: bson.D{
						{Key: "find", Value: "orders"},
						{Key: "filter", Value: bson.D{{Key: "customerId", Value: "c1"}}},
					}},
				}),
			}, nil
		},
	}

	acc := newQueryProfileAccumulator("currentOp")
	sampleCurrentOpAcrossClients(context.Background(), []mongoclient.Client{prim, sec}, acc, anonymize.New(false, ""))
	prof := acc.finalize()

	if prof.TotalSampledOps != 2 {
		t.Fatalf("TotalSampledOps = %d, want 2 (1 primary insert + 1 secondary query)", prof.TotalSampledOps)
	}
	if prof.IXScanCount != 1 {
		t.Errorf("IXScanCount = %d, want 1 from secondary $currentOp", prof.IXScanCount)
	}
	if prof.WriteOpsByColl["shop.orders"] != 1 || prof.ReadOpsByColl["shop.orders"] != 1 {
		t.Errorf("expected 1 write (primary) and 1 read (secondary), got reads=%+v writes=%+v", prof.ReadOpsByColl, prof.WriteOpsByColl)
	}
}

func TestChangeStreamBurst_CleanTimeoutHandling(t *testing.T) {
	profs := []schema.CollectionCapture{{
		Database:       "shop",
		Collection:     "orders",
		CollectionType: "collection",
		DocumentCount:  1000,
		Indexes: []schema.IndexCapture{{
			Name:      "status_1",
			KeyFields: []string{"status"},
		}},
	}}
	rawMap := map[string]string{"shop.orders": "shop.orders"}
	rawKeys := map[string][]string{"shop.orders|status_1": {"status"}}
	red := anonymize.New(false, "")

	insertEv := mustBSON(t, bson.D{
		{Key: "operationType", Value: "insert"},
		{Key: "ns", Value: bson.D{{Key: "db", Value: "shop"}, {Key: "coll", Value: "orders"}}},
	})

	// 1. mongo-driver/v2 "calculated server-side timeout (0 ms)" boundary error while burstCtx.Err() is still nil:
	//    must complete cleanly with captured events, zero warnings, and NEVER trigger collection-level fallback.
	fallbackCalled := false
	fcCalcTimeout := &fakeMongoClient{
		watchClusterFn: func(onEvent func(raw []byte) bool) error {
			onEvent(insertEv)
			return errors.New("calculated server-side timeout (0 ms) is less than or equal to 0: context deadline exceeded")
		},
		watchCollectionFn: func(db, coll string, onEvent func(raw []byte) bool) error {
			fallbackCalled = true
			return errors.New("fallback should not be called")
		},
	}
	burst, warn := runChangeStreamBurst(context.Background(), fcCalcTimeout, profs, rawMap, rawKeys, 2*time.Second, 100, false, red)
	if fallbackCalled {
		t.Fatal("collection-level fallback must NOT be triggered on calculated server-side timeout")
	}
	if warn != "" {
		t.Fatalf("expected zero warnings on calculated server-side timeout, got: %q", warn)
	}
	if burst == nil || burst.InsertEvents != 1 {
		t.Fatalf("expected burst with 1 captured insert event, got %+v", burst)
	}

	// 2. "Timeout would be exceeded" boundary error while burstCtx.Err() is still nil: clean completion, no fallback.
	fallbackCalled = false
	fcWouldExceed := &fakeMongoClient{
		watchClusterFn: func(onEvent func(raw []byte) bool) error {
			return errors.New("Timeout would be exceeded")
		},
		watchCollectionFn: func(db, coll string, onEvent func(raw []byte) bool) error {
			fallbackCalled = true
			return errors.New("fallback should not be called")
		},
	}
	burst2, warn2 := runChangeStreamBurst(context.Background(), fcWouldExceed, profs, rawMap, rawKeys, 2*time.Second, 100, false, red)
	if fallbackCalled || warn2 != "" || burst2 == nil {
		t.Fatalf("expected clean completion without fallback on Timeout would be exceeded: fallback=%v warn=%q burst=%+v", fallbackCalled, warn2, burst2)
	}

	// 3. Less than 500ms remaining before burstCtx deadline when WatchClusterRaw returns an error:
	//    must skip collection-level fallback and return cleanly without spurious warning.
	fallbackCalled = false
	fcNearDeadline := &fakeMongoClient{
		watchClusterFn: func(onEvent func(raw []byte) bool) error {
			onEvent(insertEv)
			return errors.New("MaxTimeMSExpired: operation exceeded time limit")
		},
		watchCollectionFn: func(db, coll string, onEvent func(raw []byte) bool) error {
			fallbackCalled = true
			return errors.New("fallback should not be called")
		},
	}
	burst3, warn3 := runChangeStreamBurst(context.Background(), fcNearDeadline, profs, rawMap, rawKeys, 250*time.Millisecond, 100, false, red)
	if fallbackCalled || warn3 != "" || burst3 == nil || burst3.InsertEvents != 1 {
		t.Fatalf("expected clean skip of fallback when < 500ms remains: fallback=%v warn=%q burst=%+v", fallbackCalled, warn3, burst3)
	}

	// 4. MongoDB 3.6 collection-level fallback returning "calculated server-side timeout (0 ms)" on burst completion:
	//    must preserve captured events and return zero warnings.
	fc36FallbackTimeout := &fakeMongoClient{
		watchClusterFn: func(onEvent func(raw []byte) bool) error {
			return errors.New("NamespaceNotFound: $changeStream requires MongoDB 4.0+ for deployment watch")
		},
		watchCollectionFn: func(db, coll string, onEvent func(raw []byte) bool) error {
			onEvent(insertEv)
			return errors.New("calculated server-side timeout (0 ms) is less than or equal to 0")
		},
	}
	burst4, warn4 := runChangeStreamBurst(context.Background(), fc36FallbackTimeout, profs, rawMap, rawKeys, 2*time.Second, 100, false, red)
	if warn4 != "" || burst4 == nil || burst4.InsertEvents != 1 {
		t.Fatalf("expected clean MongoDB 3.6 collection fallback completion on calculated server-side timeout: warn=%q burst=%+v", warn4, burst4)
	}
}

func TestShouldSampleCurrentOp_SkipsWhenProfilerOrLogFileActive(t *testing.T) {
	red := anonymize.New(false, "")

	profOK := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			switch cmd[0].Key {
			case "buildInfo":
				return mustBSON(t, bson.D{{Key: "version", Value: "8.0.4"}}), nil
			case "profile":
				return mustBSON(t, bson.D{{Key: "was", Value: int64(0)}, {Key: "slowms", Value: int64(100)}, {Key: "sampleRate", Value: 1.0}, {Key: "ok", Value: 1}}), nil
			default:
				return nil, errors.New("unexpected")
			}
		},
	}
	restores, warns := enableSampledProfilerAcrossClients(context.Background(), []mongoclient.Client{profOK}, []string{"app"}, 1.0, red)
	if len(warns) != 0 || len(restores) != 1 {
		t.Fatalf("expected 1 active profiler restore entry, got restores=%d warns=%v", len(restores), warns)
	}
	if shouldSampleCurrentOp(len(restores) > 0, "") {
		t.Fatal("shouldSampleCurrentOp must be false when system.profile is active")
	}

	profDenied := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			if cmd[0].Key == "buildInfo" {
				return mustBSON(t, bson.D{{Key: "version", Value: "8.0.4"}}), nil
			}
			return nil, errors.New("not authorized on app to execute command { profile: 1 }")
		},
	}
	deniedRestores, _ := enableSampledProfilerAcrossClients(context.Background(), []mongoclient.Client{profDenied}, []string{"app"}, 1.0, red)
	if len(deniedRestores) != 0 || !shouldSampleCurrentOp(len(deniedRestores) > 0, "") {
		t.Fatal("shouldSampleCurrentOp must remain true when enabling system.profile fails")
	}

	if shouldSampleCurrentOp(false, "/var/log/mongodb/mongod.log") {
		t.Fatal("shouldSampleCurrentOp must be false when --mongo-log-file is provided")
	}
	if !shouldSampleCurrentOp(false, "") {
		t.Fatal("shouldSampleCurrentOp must be true in passive mode without profiler or log file")
	}
}

func TestTopStats_Mongo8ReadLockAndRestartSafety(t *testing.T) {
	red := anonymize.New(false, "")
	call := 0
	primary := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			call++
			if call == 1 {
				return mustBSON(t, bson.D{{Key: "totals", Value: bson.D{
					{Key: "app.orders", Value: bson.D{
						{Key: "queries", Value: bson.D{{Key: "count", Value: int64(0)}}},
						{Key: "readLock", Value: bson.D{{Key: "count", Value: int64(100)}}},
						{Key: "getmore", Value: bson.D{{Key: "count", Value: int64(10)}}},
						{Key: "insert", Value: bson.D{{Key: "count", Value: int64(50)}}},
						{Key: "update", Value: bson.D{{Key: "count", Value: int64(20)}}},
						{Key: "remove", Value: bson.D{{Key: "count", Value: int64(5)}}},
						{Key: "writeLock", Value: bson.D{{Key: "count", Value: int64(75)}}},
					}},
					{Key: "app.events", Value: bson.D{
						{Key: "queries", Value: bson.D{{Key: "count", Value: int64(0)}}},
						{Key: "readLock", Value: bson.D{{Key: "count", Value: int64(20)}}},
						{Key: "getmore", Value: bson.D{{Key: "count", Value: int64(20)}}},
						{Key: "writeLock", Value: bson.D{{Key: "count", Value: int64(10)}}},
					}},
				}}}), nil
			}
			// End snapshot: OP_MSG find increments readLock (+120) and getmore (+20) with queries=0 -> net 100 reads.
			// app.events has pure getmore continuation (+15 readLock, +15 getmore) -> falls back to 15 reads, and writeLock (+40) with insert/update/remove=0 -> 40 writes.
			return mustBSON(t, bson.D{{Key: "totals", Value: bson.D{
				{Key: "app.orders", Value: bson.D{
					{Key: "queries", Value: bson.D{{Key: "count", Value: int64(0)}}},
					{Key: "readLock", Value: bson.D{{Key: "count", Value: int64(220)}}},
					{Key: "getmore", Value: bson.D{{Key: "count", Value: int64(30)}}},
					{Key: "insert", Value: bson.D{{Key: "count", Value: int64(80)}}},
					{Key: "update", Value: bson.D{{Key: "count", Value: int64(40)}}},
					{Key: "remove", Value: bson.D{{Key: "count", Value: int64(10)}}},
					{Key: "writeLock", Value: bson.D{{Key: "count", Value: int64(130)}}},
				}},
				{Key: "app.events", Value: bson.D{
					{Key: "queries", Value: bson.D{{Key: "count", Value: int64(0)}}},
					{Key: "readLock", Value: bson.D{{Key: "count", Value: int64(35)}}},
					{Key: "getmore", Value: bson.D{{Key: "count", Value: int64(35)}}},
					{Key: "writeLock", Value: bson.D{{Key: "count", Value: int64(50)}}},
				}},
			}}}), nil
		},
	}

	secCall := 0
	secondary := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			secCall++
			if secCall == 1 {
				return mustBSON(t, bson.D{{Key: "totals", Value: bson.D{
					// Secondary restarts between start (500) and end (15) on app.orders, while serving +25 reads on app.events.
					{Key: "app.orders", Value: bson.D{
						{Key: "readLock", Value: bson.D{{Key: "count", Value: int64(500)}}},
						{Key: "writeLock", Value: bson.D{{Key: "count", Value: int64(100)}}},
					}},
					{Key: "app.events", Value: bson.D{
						{Key: "readLock", Value: bson.D{{Key: "count", Value: int64(10)}}},
						{Key: "writeLock", Value: bson.D{{Key: "count", Value: int64(10)}}},
					}},
				}}}), nil
			}
			return mustBSON(t, bson.D{{Key: "totals", Value: bson.D{
				{Key: "app.orders", Value: bson.D{
					{Key: "readLock", Value: bson.D{{Key: "count", Value: int64(15)}}},
					{Key: "writeLock", Value: bson.D{{Key: "count", Value: int64(999)}}},
				}},
				{Key: "app.events", Value: bson.D{
					{Key: "readLock", Value: bson.D{{Key: "count", Value: int64(35)}}},
					{Key: "writeLock", Value: bson.D{{Key: "count", Value: int64(999)}}},
				}},
			}}}), nil
		},
	}

	clients := map[string]mongoclient.Client{"n0": primary, "n1": secondary}
	roles := map[string]string{"n0": "primary", "n1": "secondary"}
	topStart := sampleTopStats(context.Background(), clients, red)
	topEnd := sampleTopStats(context.Background(), clients, red)

	colls := []schema.CollectionCapture{
		{Database: "app", Collection: "orders"},
		{Database: "app", Collection: "events"},
	}
	applyPerCollectionActivity(colls, topStart, topEnd, roles, nil, nil, schema.QueryProfileCapture{}, nil)

	// app.orders: primary reads = (220-100)-(30-10) = 100; restarted secondary (15 < 500) skipped -> 100.
	// primary writes = (80-50)+(40-20)+(10-5) = 55; secondary writeLock ignored -> 55.
	if colls[0].ObservedReadOps != 100 || colls[0].ObservedWriteOps != 55 {
		t.Fatalf("app.orders got reads=%d writes=%d, want reads=100 writes=55", colls[0].ObservedReadOps, colls[0].ObservedWriteOps)
	}
	// app.events: primary reads = 15 (fallback to drl when drl == dgm), secondary reads = 25 -> 40.
	// primary writes = 40 (writeLock fallback); secondary writeLock ignored -> 40.
	if colls[1].ObservedReadOps != 40 || colls[1].ObservedWriteOps != 40 {
		t.Fatalf("app.events got reads=%d writes=%d, want reads=40 writes=40", colls[1].ObservedReadOps, colls[1].ObservedWriteOps)
	}
}

func TestCollLatencyStatsFallback_WhenTopDenied(t *testing.T) {
	round := 0
	fc := &fakeMongoClient{
		aggregateFn: func(db, coll string, pipeline [][]mongoclient.KV) ([][]byte, error) {
			if coll == "v_summary" {
				t.Fatalf("must skip views during latencyStats sampling")
			}
			// Simulate 2 shards returning cumulative latencyStats.
			if round == 0 {
				return [][]byte{
					mustBSON(t, bson.D{
						{Key: "host", Value: "shard0:27017"},
						{Key: "latencyStats", Value: bson.D{
							{Key: "reads", Value: bson.D{{Key: "ops", Value: int64(100)}}},
							{Key: "writes", Value: bson.D{{Key: "ops", Value: int64(20)}}},
						}},
					}),
					mustBSON(t, bson.D{
						{Key: "host", Value: "shard1:27017"},
						{Key: "latencyStats", Value: bson.D{
							{Key: "reads", Value: bson.D{{Key: "ops", Value: int64(50)}}},
							{Key: "writes", Value: bson.D{{Key: "ops", Value: int64(10)}}},
						}},
					}),
				}, nil
			}
			return [][]byte{
				mustBSON(t, bson.D{
					{Key: "host", Value: "shard0:27017"},
					{Key: "latencyStats", Value: bson.D{
						{Key: "reads", Value: bson.D{{Key: "ops", Value: int64(260)}}},
						{Key: "writes", Value: bson.D{{Key: "ops", Value: int64(50)}}},
					}},
				}),
				mustBSON(t, bson.D{
					{Key: "host", Value: "shard1:27017"},
					{Key: "latencyStats", Value: bson.D{
						{Key: "reads", Value: bson.D{{Key: "ops", Value: int64(90)}}},
						{Key: "writes", Value: bson.D{{Key: "ops", Value: int64(25)}}},
					}},
				}),
			}, nil
		},
	}

	colls := []schema.CollectionCapture{
		{Database: "app", Collection: "orders", CollectionType: "collection"},
		{Database: "app", Collection: "v_summary", CollectionType: "view"},
	}
	rawMap := map[string]string{
		"app.orders":    "app.orders",
		"app.v_summary": "app.v_summary",
	}

	latStart := sampleCollLatencyStats(context.Background(), fc, colls, rawMap)
	round = 1
	latEnd := sampleCollLatencyStats(context.Background(), fc, colls, rawMap)
	applyPerCollectionActivity(colls, nil, nil, nil, latStart, latEnd, schema.QueryProfileCapture{}, nil)

	// shard0 (+160 reads, +30 writes) + shard1 (+40 reads, +15 writes) = 200 reads, 45 writes.
	if colls[0].ObservedReadOps != 200 || colls[0].ObservedWriteOps != 45 {
		t.Fatalf("app.orders latencyStats fallback got reads=%d writes=%d, want reads=200 writes=45", colls[0].ObservedReadOps, colls[0].ObservedWriteOps)
	}
	if colls[1].ObservedReadOps != 0 || colls[1].ObservedWriteOps != 0 {
		t.Fatalf("view must stay 0/0, got reads=%d writes=%d", colls[1].ObservedReadOps, colls[1].ObservedWriteOps)
	}
}

func TestTopStats_IgnoresNoteFieldAndReadsCommands(t *testing.T) {
	call := 0
	fc := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			call++
			if call == 1 {
				return mustBSON(t, bson.D{{Key: "totals", Value: bson.D{
					// Real MongoDB servers include a string "note" inside totals!
					{Key: "note", Value: "all times in microseconds"},
					{Key: "app.orders", Value: bson.D{
						{Key: "commands", Value: bson.D{{Key: "count", Value: int64(10)}}},
						{Key: "insert", Value: bson.D{{Key: "count", Value: int64(5)}}},
					}},
				}}}), nil
			}
			return mustBSON(t, bson.D{{Key: "totals", Value: bson.D{
				{Key: "note", Value: "all times in microseconds"},
				{Key: "app.orders", Value: bson.D{
					{Key: "commands", Value: bson.D{{Key: "count", Value: int64(85)}}},
					{Key: "insert", Value: bson.D{{Key: "count", Value: int64(25)}}},
				}},
			}}}), nil
		},
	}

	red := anonymize.New(false, "")
	clients := map[string]mongoclient.Client{"n0": fc}
	start := sampleTopStats(t.Context(), clients, red)
	end := sampleTopStats(t.Context(), clients, red)
	colls := []schema.CollectionCapture{{Database: "app", Collection: "orders"}}
	applyPerCollectionActivity(colls, start, end, map[string]string{"n0": "primary"}, nil, nil, schema.QueryProfileCapture{}, nil)

	if colls[0].ObservedReadOps != 75 || colls[0].ObservedWriteOps != 20 {
		t.Fatalf("top with totals.note got reads=%d writes=%d, want 75 / 20", colls[0].ObservedReadOps, colls[0].ObservedWriteOps)
	}
}

func TestBuildDirectNodeURI_MultiSeedWithoutPortAndStripsLoadBalanced(t *testing.T) {
	rawURI := "mongodb://ro_user:sec@rs0-a.internal:27017,rs0-b.internal/commerce?replicaSet=rs0&loadBalanced=true&tls=true"
	got, err := buildDirectNodeURI(rawURI, "rs0-b.internal:27017")
	if err != nil {
		t.Fatalf("buildDirectNodeURI(%q) error = %v", rawURI, err)
	}
	parsed, err := url.Parse(got)
	if err != nil {
		t.Fatalf("url.Parse(%q) error = %v", got, err)
	}
	if parsed.Host != "rs0-b.internal:27017" {
		t.Errorf("Host = %q, want rs0-b.internal:27017", parsed.Host)
	}
	q := parsed.Query()
	if q.Get("directConnection") != "true" {
		t.Errorf("directConnection = %q, want true", q.Get("directConnection"))
	}
	if q.Get("loadBalanced") != "" {
		t.Errorf("loadBalanced = %q, want empty", q.Get("loadBalanced"))
	}
	if q.Get("replicaSet") != "" {
		t.Errorf("replicaSet = %q, want empty", q.Get("replicaSet"))
	}
	if q.Get("authSource") != "commerce" || q.Get("tls") != "true" {
		t.Errorf("authSource=%q tls=%q, want commerce / true", q.Get("authSource"), q.Get("tls"))
	}
}

func TestSampleServerStatus_RefreshesRoleAcrossFailover(t *testing.T) {
	fc := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			return mustBSON(t, bson.D{
				{Key: "uptime", Value: int64(3600)},
				{Key: "repl", Value: bson.D{
					{Key: "setName", Value: "rs0"},
					{Key: "isWritablePrimary", Value: true},
					{Key: "secondary", Value: false},
				}},
			}), nil
		},
	}

	gotRS, err := sampleServerStatus(t.Context(), fc, "n1", "secondary")
	if err != nil {
		t.Fatalf("sampleServerStatus(rs) error = %v", err)
	}
	if gotRS.Role != "primary" {
		t.Errorf("promoted replica-set Role = %q, want primary", gotRS.Role)
	}

	gotShard, err := sampleServerStatus(t.Context(), fc, "s0-1", "shard-secondary")
	if err != nil {
		t.Fatalf("sampleServerStatus(shard) error = %v", err)
	}
	if gotShard.Role != "shard-primary" {
		t.Errorf("promoted shard Role = %q, want shard-primary", gotShard.Role)
	}
}

func TestRestoreProfiler_PreservesFilterAndZeroSampleRate(t *testing.T) {
	var restoreCmd []mongoclient.KV
	fc := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			if cmd[0].Key == "profile" {
				if v, ok := cmd[0].Value.(int); ok && v == -1 {
					return mustBSON(t, bson.D{
						{Key: "was", Value: int64(1)},
						{Key: "slowms", Value: int64(0)},
						{Key: "sampleRate", Value: float64(0.0)},
						{Key: "filter", Value: bson.D{{Key: "millis", Value: bson.D{{Key: "$gt", Value: int32(50)}}}}},
					}), nil
				}
				if v, ok := cmd[0].Value.(int64); ok && v == 1 {
					restoreCmd = cmd
				}
				return mustBSON(t, bson.D{{Key: "ok", Value: 1}}), nil
			}
			return nil, errors.New("unexpected")
		},
	}

	restores, warns := enableSampledProfilerAcrossClients(t.Context(), []mongoclient.Client{fc}, []string{"shop"}, 0.05, anonymize.New(false, ""))
	if len(warns) != 0 || len(restores) != 1 {
		t.Fatalf("enableSampledProfilerAcrossClients restores=%d warns=%v, want 1 / 0", len(restores), warns)
	}
	restoreProfilers(t.Context(), restores, io.Discard, "")

	gotKeys := make(map[string]any)
	for _, kv := range restoreCmd {
		gotKeys[kv.Key] = kv.Value
	}
	if gotKeys["slowms"] != int64(0) {
		t.Errorf("restored slowms = %v, want int64(0)", gotKeys["slowms"])
	}
	if gotKeys["sampleRate"] != float64(0.0) {
		t.Errorf("restored sampleRate = %v, want float64(0.0)", gotKeys["sampleRate"])
	}
	if _, hasFilter := gotKeys["filter"]; !hasFilter {
		t.Errorf("restored command missing custom filter: %+v", restoreCmd)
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

func TestChangeStreamBurstFiltered_DBFilterAndTruncatedArrays(t *testing.T) {
	profs := []schema.CollectionCapture{{
		Database:   "included_db",
		Collection: "orders",
		Indexes: []schema.IndexCapture{
			{Name: "tags_1", KeyFields: []string{"tags"}},
		},
	}}
	rawMap := map[string]string{"included_db.orders": "included_db.orders"}
	rawKeys := map[string][]string{"included_db.orders|tags_1": {"tags"}}

	fc := &fakeMongoClient{
		watchClusterFn: func(onEvent func(raw []byte) bool) error {
			// Excluded database event -> MUST be filtered out.
			onEvent(mustBSON(t, bson.D{
				{Key: "operationType", Value: "insert"},
				{Key: "ns", Value: bson.D{{Key: "db", Value: "other_db"}, {Key: "coll", Value: "logs"}}},
			}))
			// Included database update with truncatedArrays -> counts as shrink + hits tags_1!
			onEvent(mustBSON(t, bson.D{
				{Key: "operationType", Value: "update"},
				{Key: "ns", Value: bson.D{{Key: "db", Value: "included_db"}, {Key: "coll", Value: "orders"}}},
				{Key: "updateDescription", Value: bson.D{
					{Key: "updatedFields", Value: bson.D{}},
					{Key: "truncatedArrays", Value: bson.A{
						bson.D{{Key: "field", Value: "tags"}, {Key: "newSize", Value: int32(2)}},
					}},
				}},
			}))
			return nil
		},
	}

	got, warn := runChangeStreamBurstFiltered(
		t.Context(), fc, profs, rawMap, rawKeys,
		2*time.Second, 100, false, anonymize.New(false, ""),
		map[string]bool{"included_db": true},
	)
	if warn != "" {
		t.Fatalf("unexpected warn = %q", warn)
	}
	if got.TotalEvents != 1 || got.InsertEvents != 0 || got.UpdateEvents != 1 {
		t.Errorf("filtered burst events = %+v, want Total=1 Insert=0 Update=1", got)
	}
	if got.ShrinkUpdateEvents != 1 || got.IndexHitsByCollIdx["included_db.orders|tags_1"] != 1 {
		t.Errorf("truncatedArrays shrink=%d hits=%+v, want 1 / tags_1:1", got.ShrinkUpdateEvents, got.IndexHitsByCollIdx)
	}
}

func TestReadSystemProfile_PeriodicDrainAndWrapDetection(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	var sortFields []string
	drain := 0
	docAtT3 := mustBSON(t, bson.D{
		{Key: "ts", Value: bson.NewDateTimeFromTime(t0.Add(3 * time.Second))},
		{Key: "op", Value: "update"},
		{Key: "ns", Value: "app.orders"},
		{Key: "planSummary", Value: "IDHACK"},
		{Key: "keysInserted", Value: int64(3)},
		{Key: "keysDeleted", Value: int64(2)},
		{Key: "nmatched", Value: int64(1)},
		{Key: "nmodified", Value: int64(1)},
		{Key: "command", Value: bson.D{{Key: "update", Value: "orders"}, {Key: "q", Value: bson.D{{Key: "_id", Value: "1"}}}, {Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "a", Value: 1}}}}}}},
	})
	fc := &fakeMongoClient{
		findFn: func(db, coll, sortField string, sortDesc bool, limit int64) ([][]byte, error) {
			sortFields = append(sortFields, sortField)
			drain++
			if drain == 1 {
				return [][]byte{
					// Should be skipped: $changeStream & failed op
					mustBSON(t, bson.D{
						{Key: "ts", Value: bson.NewDateTimeFromTime(t0.Add(1 * time.Second))},
						{Key: "op", Value: "command"},
						{Key: "ns", Value: "app.orders"},
						{Key: "planSummary", Value: "COLLSCAN"},
						{Key: "command", Value: bson.D{{Key: "aggregate", Value: "orders"}, {Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{}}}}}}},
					}),
					mustBSON(t, bson.D{
						{Key: "ts", Value: bson.NewDateTimeFromTime(t0.Add(2 * time.Second))},
						{Key: "op", Value: "update"},
						{Key: "ns", Value: "app.orders"},
						{Key: "errCode", Value: int32(11000)},
					}),
					docAtT3,
				}, nil
			}
			// Second drain repeats docAtT3 (must be deduped by watermark!) and adds t0+5s hitting limit=2 -> ProfileCollectionWrapped=true.
			return [][]byte{
				docAtT3,
				mustBSON(t, bson.D{
					{Key: "ts", Value: bson.NewDateTimeFromTime(t0.Add(5 * time.Second))},
					{Key: "op", Value: "command"},
					{Key: "ns", Value: "app.orders"},
					{Key: "planSummary", Value: "DISTINCT_SCAN { status: 1 }"},
					{Key: "keysExamined", Value: int64(12)},
					{Key: "command", Value: bson.D{{Key: "distinct", Value: "orders"}, {Key: "key", Value: "status"}}},
				}),
			}, nil
		},
	}

	acc := newQueryProfileAccumulator("system.profile")
	wm := make(map[string]*profileWatermark)
	red := anonymize.New(false, "")
	readSystemProfileAcrossClientsWithWatermark(t.Context(), []mongoclient.Client{fc}, []string{"app"}, 4, t0, nil, wm, acc, red)
	readSystemProfileAcrossClientsWithWatermark(t.Context(), []mongoclient.Client{fc}, []string{"app"}, 2, t0, nil, wm, acc, red)
	got := acc.finalize()

	if len(sortFields) != 2 || sortFields[0] != "$natural" {
		t.Errorf("system.profile sortFields = %v, want [$natural $natural]", sortFields)
	}
	if !got.ProfileCollectionWrapped {
		t.Error("ProfileCollectionWrapped = false, want true when drain hits limitPerDB")
	}
	if got.DMLUpdateSampled != 1 || got.AvgDMLKeysInserted != 3 || got.AvgDMLKeysDeleted != 2 {
		t.Errorf("DML update/key write stats = (sampled=%d ins=%.1f del=%.1f), want (1, 3, 2)", got.DMLUpdateSampled, got.AvgDMLKeysInserted, got.AvgDMLKeysDeleted)
	}
	if got.DistinctScanCount != 1 || got.AvgDistinctScanKeys != 12 {
		t.Errorf("DistinctScanCount=%d AvgDistinctScanKeys=%.1f, want 1 / 12", got.DistinctScanCount, got.AvgDistinctScanKeys)
	}
}

func TestRun_EndToEndAnonymizedCheckpointAndWarnings(t *testing.T) {
	topCalls := 0
	fc := &fakeMongoClient{
		listDBsFn: func() ([]string, error) { return []string{"secret_payments"}, nil },
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			switch cmd[0].Key {
			case "buildInfo":
				return mustBSON(t, bson.D{{Key: "version", Value: "8.0.4"}}), nil
			case "hello":
				return mustBSON(t, bson.D{
					{Key: "setName", Value: "rs-secret-prod"},
					{Key: "me", Value: "secret-host-0.internal:27017"},
					{Key: "isWritablePrimary", Value: true},
				}), nil
			case "listCollections":
				return mustBSON(t, bson.D{{Key: "cursor", Value: bson.D{
					{Key: "id", Value: int64(0)},
					{Key: "firstBatch", Value: bson.A{
						bson.D{{Key: "name", Value: "secret_invoices"}, {Key: "type", Value: "collection"}},
					}},
				}}}), nil
			case "serverStatus":
				return mustBSON(t, bson.D{
					{Key: "uptime", Value: int64(500)},
					{Key: "opcounters", Value: bson.D{{Key: "query", Value: int64(100)}, {Key: "insert", Value: int64(10)}}},
				}), nil
			case "top":
				topCalls++
				rd := int64(10)
				if topCalls > 1 {
					rd = 60
				}
				return mustBSON(t, bson.D{{Key: "totals", Value: bson.D{
					{Key: "note", Value: "all times in microseconds"},
					{Key: "secret_payments.secret_invoices", Value: bson.D{
						{Key: "readLock", Value: bson.D{{Key: "count", Value: rd}}},
						{Key: "insert", Value: bson.D{{Key: "count", Value: rd / 2}}},
					}},
				}}}), nil
			default:
				return nil, errors.New("denied on secret_payments.secret_invoices via secret-host-0.internal:27017")
			}
		},
		aggregateFn: func(db, coll string, pipeline [][]mongoclient.KV) ([][]byte, error) {
			switch pipeline[0][0].Key {
			case "$collStats":
				return [][]byte{mustBSON(t, bson.D{{Key: "storageStats", Value: bson.D{
					{Key: "count", Value: int64(100)},
					{Key: "size", Value: int64(20000)},
				}}})}, nil
			case "$sample":
				return [][]byte{mustBSON(t, bson.D{{Key: "_id", Value: "inv1"}, {Key: "amt", Value: int32(42)}})}, nil
			default:
				return nil, errors.New("denied on secret_payments.secret_invoices")
			}
		},
		listIndexesFn: func(db, coll string) ([][]byte, error) {
			return [][]byte{mustBSON(t, bson.D{{Key: "name", Value: "_id_"}, {Key: "key", Value: bson.D{{Key: "_id", Value: 1}}}})}, nil
		},
	}

	restoreDriver := mongoclient.SnapshotDriver()
	t.Cleanup(restoreDriver)
	origInfo := mongoclient.CurrentDriverInfo()
	mongoclient.RegisterDriver(
		func(ctx context.Context, opts mongoclient.ConnectOptions) (mongoclient.Client, error) {
			return fc, nil
		},
		func() mongoclient.DriverInfo { return origInfo },
	)

	dir := t.TempDir()
	cpPath := filepath.Join(dir, "capture.jsonl")
	outPath := filepath.Join(dir, "capture.json")

	cap, err := Run(t.Context(), Options{
		URI:                    "mongodb://user:pass@secret-host-0.internal:27017/secret_payments",
		AllowInsecureTransport: true,
		Duration:               0,
		EnableChangeStreams:    false,
		AnonymizeNames:         true,
		CheckpointPath:         cpPath,
		OutputPath:             outPath,
	})
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	rawJSON, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatalf("ReadFile(%q) error = %v", outPath, err)
	}
	s := string(rawJSON)
	for _, secret := range []string{"secret_payments", "secret_invoices", "rs-secret-prod", "secret-host-0.internal"} {
		if strings.Contains(s, secret) {
			t.Errorf("anonymized Run() output leaked %q:\n%s", secret, s)
		}
	}
	if !strings.HasPrefix(cap.Cluster.ReplicaSetName, "rs_") {
		t.Errorf("ReplicaSetName = %q, want redacted rs_*", cap.Cluster.ReplicaSetName)
	}
	foundSaltWarn := false
	for _, w := range cap.Warnings {
		if strings.Contains(w, "--anonymize-salt") {
			foundSaltWarn = true
		}
	}
	if !foundSaltWarn {
		t.Errorf("expected random-salt warning when --anonymize-salt is omitted, got: %v", cap.Warnings)
	}
	rawCP, err := os.ReadFile(cpPath)
	if err != nil {
		t.Fatalf("ReadFile(%q) error = %v", cpPath, err)
	}
	cpStr := string(rawCP)
	if !strings.Contains(cpStr, `"record_type":"collection"`) || !strings.Contains(cpStr, `"record_type":"warnings"`) {
		t.Errorf("checkpoint missing per-collection or warnings records:\n%s", cpStr)
	}
}

func TestReadSystemProfile_NoFalseWrapAndSameMillisecondDedup(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)

	// Case 1: Poll #1 starts traffic 20s after captureStart with 250 ops (< limitPerDB=3000) -> MUST NOT flag wrapped.
	var poll1Docs [][]byte
	for i := 0; i < 250; i++ {
		poll1Docs = append(poll1Docs, mustBSON(t, bson.D{
			{Key: "ts", Value: bson.NewDateTimeFromTime(t0.Add(20*time.Second + time.Duration(i)*time.Millisecond))},
			{Key: "op", Value: "query"},
			{Key: "ns", Value: "app.items"},
			{Key: "planSummary", Value: "IDHACK"},
			{Key: "keysExamined", Value: int64(1)},
			{Key: "docsExamined", Value: int64(1)},
			{Key: "command", Value: bson.D{{Key: "find", Value: "items"}, {Key: "filter", Value: bson.D{{Key: "_id", Value: i}}}}},
		}))
	}
	// Case 2: Poll #2 adds a concurrent op at the exact same millisecond as prevWM (t0+20s+249ms) plus 1 older-than-cutoff doc.
	sameMS := t0.Add(20*time.Second + 249*time.Millisecond)
	poll2Docs := [][]byte{
		// Same exact doc as the last doc from Poll #1 -> deduped.
		poll1Docs[249],
		// Distinct concurrent op at the EXACT same millisecond -> MUST be counted!
		mustBSON(t, bson.D{
			{Key: "ts", Value: bson.NewDateTimeFromTime(sameMS)},
			{Key: "op", Value: "query"},
			{Key: "ns", Value: "app.items"},
			{Key: "planSummary", Value: "IXSCAN { sku: 1 }"},
			{Key: "keysExamined", Value: int64(5)},
			{Key: "docsExamined", Value: int64(2)},
			{Key: "command", Value: bson.D{{Key: "find", Value: "items"}, {Key: "filter", Value: bson.D{{Key: "sku", Value: "abc"}}}}},
		}),
		// Older pre-existing doc from before captureStart hitting limit=3 -> reaches before minCutoff, MUST NOT flag wrapped!
		mustBSON(t, bson.D{
			{Key: "ts", Value: bson.NewDateTimeFromTime(t0.Add(-5 * time.Minute))},
			{Key: "op", Value: "query"},
			{Key: "ns", Value: "app.items"},
			{Key: "planSummary", Value: "IDHACK"},
		}),
	}
	// Case 3: Poll #3 has oldest doc strictly after prevWM -> capped buffer evicted prevWM -> MUST flag wrapped!
	poll3Docs := [][]byte{
		mustBSON(t, bson.D{
			{Key: "ts", Value: bson.NewDateTimeFromTime(sameMS.Add(10 * time.Second))},
			{Key: "op", Value: "query"},
			{Key: "ns", Value: "app.items"},
			{Key: "planSummary", Value: "IDHACK"},
		}),
	}

	call := 0
	fc := &fakeMongoClient{
		findFn: func(db, coll, sortField string, sortDesc bool, limit int64) ([][]byte, error) {
			call++
			switch call {
			case 1:
				return poll1Docs, nil
			case 2:
				return poll2Docs, nil
			default:
				return poll3Docs, nil
			}
		},
	}

	acc := newQueryProfileAccumulator("system.profile")
	wm := make(map[string]*profileWatermark)
	red := anonymize.New(false, "")

	readSystemProfileAcrossClientsWithWatermark(t.Context(), []mongoclient.Client{fc}, []string{"app"}, 3000, t0, nil, wm, acc, red)
	if acc.summary.ProfileCollectionWrapped {
		t.Fatal("Poll #1 with 250 delayed ops falsely flagged ProfileCollectionWrapped=true")
	}
	readSystemProfileAcrossClientsWithWatermark(t.Context(), []mongoclient.Client{fc}, []string{"app"}, 3, t0, nil, wm, acc, red)
	if acc.summary.ProfileCollectionWrapped {
		t.Fatal("Poll #2 reaching pre-cutoff history falsely flagged ProfileCollectionWrapped=true")
	}
	if acc.summary.PointLookupCount != 250 || acc.summary.IXScanCount != 1 {
		t.Errorf("Poll #1+#2 counts = (point=%d ixscan=%d), want (250, 1) keeping same-ms concurrent op", acc.summary.PointLookupCount, acc.summary.IXScanCount)
	}
	readSystemProfileAcrossClientsWithWatermark(t.Context(), []mongoclient.Client{fc}, []string{"app"}, 3000, t0, nil, wm, acc, red)
	if !acc.summary.ProfileCollectionWrapped {
		t.Error("Poll #3 after capped eviction past prevWM got ProfileCollectionWrapped=false, want true")
	}
}

func TestEnableRestoreProfiler_UnsetsPreExistingFilterAndPreservesRegexObjectID(t *testing.T) {
	oid := bson.NewObjectID()
	var enableCmd, restoreCmd []mongoclient.KV
	fc := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			if cmd[0].Key == "profile" {
				if v, ok := cmd[0].Value.(int); ok && v == -1 {
					return mustBSON(t, bson.D{
						{Key: "was", Value: int64(1)},
						{Key: "slowms", Value: int64(100)},
						{Key: "sampleRate", Value: float64(0.5)},
						{Key: "filter", Value: bson.D{
							{Key: "ns", Value: bson.Regex{Pattern: "^shop\\.", Options: "i"}},
							{Key: "command._id", Value: oid},
						}},
					}), nil
				}
				if v, ok := cmd[0].Value.(int); ok && v == 1 {
					enableCmd = cmd
				} else if v, ok := cmd[0].Value.(int64); ok && v == 1 {
					restoreCmd = cmd
				}
				return mustBSON(t, bson.D{{Key: "ok", Value: 1}}), nil
			}
			return nil, errors.New("unexpected")
		},
	}

	restores, warns := enableSampledProfilerAcrossClients(t.Context(), []mongoclient.Client{fc}, []string{"shop"}, 0.02, anonymize.New(false, ""))
	if len(warns) != 0 || len(restores) != 1 {
		t.Fatalf("enableSampledProfilerAcrossClients restores=%d warns=%v, want 1 / 0", len(restores), warns)
	}
	foundUnset := false
	for _, kv := range enableCmd {
		if kv.Key == "filter" && kv.Value == "unset" {
			foundUnset = true
		}
	}
	if !foundUnset {
		t.Errorf("enableCmd missing filter:\"unset\" when pre-existing filter was set: %+v", enableCmd)
	}

	restoreProfilers(t.Context(), restores, io.Discard, "")
	var restoredFilter []mongoclient.KV
	for _, kv := range restoreCmd {
		if kv.Key == "filter" {
			restoredFilter, _ = kv.Value.([]mongoclient.KV)
		}
	}
	if len(restoredFilter) != 2 {
		t.Fatalf("restored filter len = %d, want 2 (%+v)", len(restoredFilter), restoreCmd)
	}
	gotRe, okRe := restoredFilter[0].Value.(mongoclient.RegexValue)
	if !okRe || gotRe.Pattern != "^shop\\." || gotRe.Options != "i" {
		t.Errorf("restored RegexValue = %#v, want RegexValue{^shop\\., i}", restoredFilter[0].Value)
	}
	gotOID, okOID := restoredFilter[1].Value.(mongoclient.ObjectIDValue)
	if !okOID || bson.ObjectID(gotOID) != oid {
		t.Errorf("restored ObjectIDValue = %#v, want %v", restoredFilter[1].Value, oid)
	}
}

func TestApplyPerCollectionActivity_HostSwitchSafetyAndShardSecondaryExclusion(t *testing.T) {
	colls := []schema.CollectionCapture{
		{Database: "app", Collection: "orders"},
	}
	// LatencyStats host switch: start on hostA, end on hostB -> hostB missing in start must NOT inject lifetime counters!
	latStart := map[topNodeKey]collLatencyCounts{
		{nodeID: "sec-a:27017", ns: "app.orders"}: {reads: 1000, writes: 200},
	}
	latEnd := map[topNodeKey]collLatencyCounts{
		{nodeID: "sec-b:27017", ns: "app.orders"}: {reads: 999999, writes: 888888},
	}
	applyPerCollectionActivity(colls, nil, nil, nil, latStart, latEnd, schema.QueryProfileCapture{}, nil)
	if colls[0].ObservedReadOps != 0 || colls[0].ObservedWriteOps != 0 {
		t.Errorf("host switch injected lifetime latencyStats: reads=%d writes=%d, want 0 / 0", colls[0].ObservedReadOps, colls[0].ObservedWriteOps)
	}

	// Sharded cluster top stats: shard-secondary writes MUST be excluded when shard-primary is present.
	topStart := map[topNodeKey]topCollCounts{
		{nodeID: "s0-p", ns: "app.orders"}: {writeOps: 10},
		{nodeID: "s0-s", ns: "app.orders"}: {writeOps: 10},
	}
	topEnd := map[topNodeKey]topCollCounts{
		{nodeID: "s0-p", ns: "app.orders"}: {writeOps: 60},
		{nodeID: "s0-s", ns: "app.orders"}: {writeOps: 60},
	}
	roles := map[string]string{"s0-p": "shard-primary", "s0-s": "shard-secondary"}
	applyPerCollectionActivity(colls, topStart, topEnd, roles, nil, nil, schema.QueryProfileCapture{}, nil)
	if colls[0].ObservedWriteOps != 50 {
		t.Errorf("sharded top ObservedWriteOps = %d, want 50 (shard-secondary writes excluded)", colls[0].ObservedWriteOps)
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

func TestDetectPreExistingSlowProfiler_SetsSlowQueryLogOnly(t *testing.T) {
	slowFC := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			if cmd[0].Key == "profile" {
				return mustBSON(t, bson.D{{Key: "was", Value: int64(1)}, {Key: "slowms", Value: int64(100)}}), nil
			}
			return nil, errors.New("unexpected")
		},
	}
	if !detectPreExistingSlowProfiler(t.Context(), []mongoclient.Client{slowFC}, []string{"app"}) {
		t.Error("detectPreExistingSlowProfiler(was=1, slowms=100) = false, want true")
	}

	fullFC := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			if cmd[0].Key == "profile" {
				return mustBSON(t, bson.D{{Key: "was", Value: int64(1)}, {Key: "slowms", Value: int64(0)}}), nil
			}
			return nil, errors.New("unexpected")
		},
	}
	if detectPreExistingSlowProfiler(t.Context(), []mongoclient.Client{fullFC}, []string{"app"}) {
		t.Error("detectPreExistingSlowProfiler(was=1, slowms=0) = true, want false")
	}
}
