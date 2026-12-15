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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/mongoclient"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

func TestParseMongoDBLogReader_ReviewFixes(t *testing.T) {
	t.Parallel()

	// Oversized line (> 4 MiB) followed by a normal line must be skipped without aborting the stream.
	hugePadding := strings.Repeat("x", (4*1024*1024)+1024)
	lines := strings.Join([]string{
		// 1. Oversized line (> 4 MiB)
		`{"t":{"$date":"2026-11-26T12:00:00.000Z"},"c":"COMMAND","msg":"Slow query","attr":{"ns":"app.big","payload":"` + hugePadding + `"}}`,
		// 2. MongoDB 4.4-8.0 JSON "c":"WRITE" entry + upsert:true + nInserted
		`{"t":{"$date":"2026-11-26T12:00:01.000Z"},"c":"WRITE","msg":"Slow query","attr":{"type":"update","ns":"app.orders","command":{"q":{"_id":"1"},"u":{"$set":{"status":"paid"}},"upsert":true},"ninserted":1,"nModified":0,"docsExamined":0,"keysExamined":0,"durationMillis":2}}`,
		// 3. Outer .$cmd wrapper must be skipped so writes are not double-counted
		`{"t":{"$date":"2026-11-26T12:00:01.000Z"},"c":"COMMAND","msg":"Slow query","attr":{"type":"command","ns":"app.$cmd","command":{"update":"orders","updates":[{"q":{"_id":"1"},"u":{"$set":{"status":"paid"}},"upsert":true}]},"nModified":0,"durationMillis":2}}`,
		// 4. Unfiltered countDocuments({}) COLLSCAN -> count_only
		`{"t":{"$date":"2026-11-26T12:00:02.000Z"},"c":"COMMAND","msg":"Slow query","attr":{"type":"command","ns":"app.orders","command":{"aggregate":"orders","pipeline":[{"$match":{}},{"$group":{"_id":1,"n":{"$sum":1}}}]},"planSummary":"COLLSCAN","docsExamined":100,"keysExamined":0,"nreturned":1,"durationMillis":5}}`,
		// 5. Mirrored read must be excluded (MongoDB 4.4+ sets "mirrored": true on command)
		`{"t":{"$date":"2026-11-26T12:00:03.000Z"},"c":"COMMAND","msg":"Slow query","attr":{"type":"command","ns":"app.orders","command":{"find":"orders","filter":{"status":"open"},"mirrored":true},"planSummary":"IXSCAN { status: 1 }","docsExamined":1,"keysExamined":1,"nreturned":1,"durationMillis":1}}`,
		// 6. Unrecognized diagnostic command (ping/hello) must not inflate TotalSampledOps
		`{"t":{"$date":"2026-11-26T12:00:04.000Z"},"c":"COMMAND","msg":"Slow query","attr":{"type":"command","ns":"app.$cmd","command":{"hello":1},"durationMillis":1}}`,
		// 7. Non-MQL dollar keys ($customerSecretTier, $oid, $truncated) must not leak into OperatorsSeen
		`{"t":{"$date":"2026-11-26T12:00:05.000Z"},"c":"COMMAND","msg":"Slow query","attr":{"type":"command","ns":"app.orders","command":{"find":"orders","filter":{"_id":{"$oid":"507f1f77bcf86cd799439011"},"meta":{"$customerSecretTier":"gold","$truncated":true,"tags":{"$in":["a","b"]}}}},"planSummary":"IXSCAN { _id: 1 }","keysExamined":1,"docsExamined":1,"nreturned":1,"durationMillis":1}}`,
		// 8. Different database excluded by targetDBs filter
		`{"t":{"$date":"2026-11-26T12:00:06.000Z"},"c":"COMMAND","msg":"Slow query","attr":{"type":"command","ns":"otherdb.items","command":{"find":"items","filter":{"a":1}},"planSummary":"IXSCAN { a: 1 }","keysExamined":1,"docsExamined":1,"nreturned":1,"durationMillis":1}}`,
		// 9. Legacy plain-text line with embedded "command: SecretCustomerToken" inside document body must not leak into CommandsSeen
		`2026-11-26T12:00:07.000+0000 I COMMAND  [conn1] command app.orders appName: "billing" command: find { find: "orders", filter: { note: "command: SecretCustomerToken", status: "open" } } planSummary: IXSCAN { status: 1 } keysExamined:1 docsExamined:1 nreturned:1 2ms`,
	}, "\n") + "\n"

	qp, err := parseMongoDBLogReaderForDBs(strings.NewReader(lines), nil, []string{"app"})
	if err != nil {
		t.Fatalf("parseMongoDBLogReaderForDBs: %v", err)
	}
	if qp.DMLUpdateSampled != 1 || qp.DMLUpdateUpserted != 1 {
		t.Errorf("DMLUpdateSampled=%d DMLUpdateUpserted=%d, want 1 / 1", qp.DMLUpdateSampled, qp.DMLUpdateUpserted)
	}
	if qp.CountOnlyCount != 1 {
		t.Errorf("CountOnlyCount = %d, want 1 (countDocuments({}) COLLSCAN)", qp.CountOnlyCount)
	}
	// Expected ops on targetDB "app": #2 (update), #4 (countDocuments), #7 (find), #9 (legacy find) = 4
	if qp.TotalSampledOps != 4 {
		t.Errorf("TotalSampledOps = %d, want 4 (got ReadOpsByColl=%+v WriteOpsByColl=%+v)",
			qp.TotalSampledOps, qp.ReadOpsByColl, qp.WriteOpsByColl)
	}
	if qp.ReadOpsByColl["otherdb.items"] != 0 {
		t.Errorf("otherdb.items should be excluded by targetDBs filter: %+v", qp.ReadOpsByColl)
	}
	for _, forbidden := range []string{"$customerSecretTier", "$oid", "$truncated"} {
		if qp.OperatorsSeen[forbidden] != 0 {
			t.Errorf("OperatorsSeen leaked non-MQL key %q: %+v", forbidden, qp.OperatorsSeen)
		}
	}
	if qp.OperatorsSeen["$in"] < 1 {
		t.Errorf("OperatorsSeen missing $in: %+v", qp.OperatorsSeen)
	}
	if qp.CommandsSeen["SecretCustomerToken"] != 0 {
		t.Errorf("CommandsSeen leaked payload substring SecretCustomerToken: %+v", qp.CommandsSeen)
	}
}

type fakeListerClient struct {
	fakeMongoClient
	listCollectionsRawFn func(db string) ([][]byte, error)
}

func (f *fakeListerClient) ListCollectionsRaw(_ context.Context, db string) ([][]byte, error) {
	if f.listCollectionsRawFn != nil {
		return f.listCollectionsRawFn(db)
	}
	return nil, errors.New("not implemented")
}

func TestListCollectionsInfoWithFallback_PreferredListerAndGetMoreKillCursor(t *testing.T) {
	t.Parallel()

	// 1. Native CollectionLister path is preferred over raw RunCommandRaw.
	docA, _ := bson.Marshal(bson.D{{Key: "name", Value: "orders"}, {Key: "type", Value: "collection"}})
	docB, _ := bson.Marshal(bson.D{{Key: "name", Value: "metrics"}, {Key: "type", Value: "timeseries"}})
	lister := &fakeListerClient{
		listCollectionsRawFn: func(db string) ([][]byte, error) {
			return [][]byte{docA, docB}, nil
		},
	}
	metas, usedFallback, warn, err := listCollectionsInfoWithFallback(context.Background(), lister, "app")
	if err != nil || usedFallback || warn != "" {
		t.Fatalf("CollectionLister path failed: metas=%+v fallback=%v warn=%q err=%v", metas, usedFallback, warn, err)
	}
	if len(metas) != 2 || metas[0].Name != "metrics" || metas[0].Type != "timeseries" || metas[1].Name != "orders" {
		t.Errorf("unexpected metas from CollectionLister: %+v", metas)
	}

	// 2. Raw command fallback emits warning and calls killCursors when getMore fails.
	var killedCursorID int64
	rawFallback := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			if len(cmd) == 0 {
				return nil, errors.New("empty cmd")
			}
			switch cmd[0].Key {
			case "listCollections":
				return bson.Marshal(bson.D{{Key: "cursor", Value: bson.D{
					{Key: "id", Value: int64(98765)},
					{Key: "firstBatch", Value: bson.A{bson.D{{Key: "name", Value: "orders"}, {Key: "type", Value: "collection"}}}},
				}}})
			case "getMore":
				return nil, errors.New("CursorNotFound")
			case "killCursors":
				for _, kv := range cmd {
					if kv.Key == "cursors" {
						if ids, ok := kv.Value.([]any); ok && len(ids) == 1 {
							if id, ok := ids[0].(int64); ok {
								killedCursorID = id
							}
						}
					}
				}
				return bson.Marshal(bson.D{{Key: "ok", Value: 1}})
			}
			return nil, errors.New("unexpected command")
		},
	}
	metas2, _, warn2, err2 := listCollectionsInfoWithFallback(context.Background(), rawFallback, "app")
	if err2 != nil {
		t.Fatalf("listCollectionsInfoWithFallback raw fallback err = %v", err2)
	}
	if len(metas2) != 1 || metas2[0].Name != "orders" {
		t.Errorf("unexpected partial metas: %+v", metas2)
	}
	if warn2 == "" || !strings.Contains(warn2, "getMore failed") {
		t.Errorf("expected getMore failure warning, got %q", warn2)
	}
	if killedCursorID != 98765 {
		t.Errorf("killedCursorID = %d, want 98765", killedCursorID)
	}
}

func TestSampleServerStatus_MirroredReadsAndTruncateAndIndexSpecFractionalTTL(t *testing.T) {
	t.Parallel()

	// 1. serverStatus with fractional BSON doubles + mirroredReads deduction.
	ssClient := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			return bson.Marshal(bson.D{
				{Key: "uptime", Value: float64(3600.5)},
				{Key: "opcounters", Value: bson.D{
					{Key: "query", Value: float64(150.0)},
					{Key: "insert", Value: int64(25)},
				}},
				{Key: "mirroredReads", Value: bson.D{
					{Key: "processedAsSecondary", Value: int64(40)},
				}},
			})
		},
	}
	snap, err := sampleServerStatus(context.Background(), ssClient, "node-1", "secondary")
	if err != nil {
		t.Fatalf("sampleServerStatus: %v", err)
	}
	if snap.UptimeSeconds != 3600 || snap.OpQuery != 110 || snap.OpInsert != 25 {
		t.Errorf("sampleServerStatus = %+v, want Uptime=3600 OpQuery=110 OpInsert=25", snap)
	}

	// 2. parseIndexSpecWithMeta with fractional float64 expireAfterSeconds must NOT drop collation.
	rawIdx, err := bson.Marshal(bson.D{
		{Key: "name", Value: "email_ttl"},
		{Key: "key", Value: bson.D{{Key: "email", Value: int32(1)}}},
		{Key: "expireAfterSeconds", Value: float64(86400.5)},
		{Key: "collation", Value: bson.D{{Key: "locale", Value: "en"}, {Key: "strength", Value: int32(2)}}},
	})
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	prof, _, _, perr := parseIndexSpecWithMeta(rawIdx, nil, nil, nil)
	if perr != nil {
		t.Fatalf("parseIndexSpecWithMeta error = %v", perr)
	}
	if !prof.IsTTL || !prof.HasCaseInsensitiveCollation {
		t.Errorf("parseIndexSpecWithMeta lost metadata on fractional TTL: %+v", prof)
	}
}

func TestSampleCollLatencyStatsAcrossClients_ExcludesMongosWhenDirectShardsPresent(t *testing.T) {
	t.Parallel()

	var mongosCalled, shardCalled bool
	mongosClient := &fakeMongoClient{
		aggregateFn: func(db, coll string, _ [][]mongoclient.KV) ([][]byte, error) {
			mongosCalled = true
			doc, _ := bson.Marshal(bson.D{
				{Key: "host", Value: "shard0:27017"},
				{Key: "latencyStats", Value: bson.D{
					{Key: "reads", Value: bson.D{{Key: "ops", Value: int64(999)}}},
					{Key: "writes", Value: bson.D{{Key: "ops", Value: int64(999)}}},
				}},
			})
			return [][]byte{doc}, nil
		},
	}
	shardClient := &fakeMongoClient{
		aggregateFn: func(db, coll string, _ [][]mongoclient.KV) ([][]byte, error) {
			shardCalled = true
			doc, _ := bson.Marshal(bson.D{
				{Key: "host", Value: "shard0:27017"},
				{Key: "latencyStats", Value: bson.D{
					{Key: "reads", Value: bson.D{{Key: "ops", Value: int64(42)}}},
					{Key: "writes", Value: bson.D{{Key: "ops", Value: int64(7)}}},
				}},
			})
			return [][]byte{doc}, nil
		},
	}

	colls := []schema.CollectionCapture{{Database: "app", Collection: "orders", CollectionType: "collection"}}
	rawToRed := map[string]string{"app.orders": "app.orders"}
	got := sampleCollLatencyStatsAcrossClients(
		context.Background(),
		map[string]mongoclient.Client{"mongos-0": mongosClient, "shard-0": shardClient},
		map[string]string{"mongos-0": "mongos", "shard-0": "shard-primary"},
		mongosClient,
		colls,
		rawToRed,
	)
	if !shardCalled || mongosCalled {
		t.Errorf("shardCalled=%v mongosCalled=%v, want shardCalled=true mongosCalled=false", shardCalled, mongosCalled)
	}
	if got[topNodeKey{nodeID: "shard-0", ns: "app.orders"}] != (collLatencyCounts{reads: 42, writes: 7}) {
		t.Errorf("unexpected latency stats: %+v", got)
	}
}

func TestEnableSampledProfiler_TimeoutMarksNeedsRestore(t *testing.T) {
	t.Parallel()

	client := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			if len(cmd) > 0 && cmd[0].Key == "profile" {
				if v, ok := cmd[0].Value.(int); ok && v == -1 {
					return bson.Marshal(bson.D{{Key: "was", Value: int64(0)}, {Key: "slowms", Value: int64(100)}})
				}
				return nil, context.DeadlineExceeded
			}
			return nil, errors.New("unexpected command")
		},
	}
	prev, err := probeProfilerState(context.Background(), client, "app")
	if err != nil {
		t.Fatalf("probeProfilerState: %v", err)
	}
	needsRestore, err := applySampledProfiler(context.Background(), client, "app", 0.05, len(prev.filterRaw) > 0)
	if err == nil {
		t.Fatal("expected error on enable timeout")
	}
	if !needsRestore || prev.was != 0 || prev.slowms != 100 {
		t.Errorf("needsRestore=%v prev=%+v, want needsRestore=true was=0 slowms=100", needsRestore, prev)
	}
}

func TestProfileDrainIntervalAndSelfQueryAdjustment(t *testing.T) {
	t.Parallel()

	if got := profileDrainInterval(30*time.Second, 1.0); got != 1*time.Second {
		t.Errorf("profileDrainInterval(30s, 1.0) = %v, want 1s", got)
	}
	if got := profileDrainInterval(30*time.Second, 0.05); got != 5*time.Second {
		t.Errorf("profileDrainInterval(30s, 0.05) = %v, want 5s", got)
	}
	if got := profileDrainInterval(2*time.Second, 0.05); got != 2*time.Second {
		t.Errorf("profileDrainInterval(2s, 0.05) = %v, want 2s", got)
	}

	counters := newProfileSelfCounters()
	counters.add("node-1", 10, 40)
	q, d := counters.get("node-1")
	if q != 10 || d != 40 {
		t.Fatalf("counters.get(node-1) = (%d, %d), want (10, 40)", q, d)
	}
	prev := schema.NodeCounterSnapshot{UptimeSeconds: 100, OpQuery: 85, DocReturned: 150}
	snap := schema.NodeCounterSnapshot{
		UptimeSeconds: 120,
		OpQuery:       100,
		DocReturned:   200,
	}
	adj := adjustSnapshotForProfileSelfQueries(snap, q, d, prev, true)
	if adj.OpQuery != 90 || adj.DocReturned != 160 {
		t.Errorf("adjustSnapshotForProfileSelfQueries = %+v, want OpQuery=90 DocReturned=160", adj)
	}
}

func TestChangeStreamBurst_IgnoresDDLEventsFromTotalEvents(t *testing.T) {
	t.Parallel()

	client := &fakeMongoClient{
		watchClusterFn: func(onEvent func(raw []byte) bool) error {
			insertEv, _ := bson.Marshal(bson.D{
				{Key: "operationType", Value: "insert"},
				{Key: "ns", Value: bson.D{{Key: "db", Value: "app"}, {Key: "coll", Value: "orders"}}},
				{Key: "fullDocument", Value: bson.D{{Key: "_id", Value: "1"}}},
			})
			dropEv, _ := bson.Marshal(bson.D{
				{Key: "operationType", Value: "drop"},
				{Key: "ns", Value: bson.D{{Key: "db", Value: "app"}, {Key: "coll", Value: "orders"}}},
			})
			invEv, _ := bson.Marshal(bson.D{
				{Key: "operationType", Value: "invalidate"},
			})
			onEvent(insertEv)
			onEvent(dropEv)
			onEvent(invEv)
			return nil
		},
	}
	colls := []schema.CollectionCapture{{Database: "app", Collection: "orders"}}
	burst, warn := runChangeStreamBurst(context.Background(), client, colls, map[string]string{"app.orders": "app.orders"}, nil, time.Second, 100, false, nil)
	if warn != "" || burst == nil {
		t.Fatalf("runChangeStreamBurst warn=%q burst=%+v", warn, burst)
	}
	if burst.TotalEvents != 1 || burst.InsertsByColl["app.orders"] != 1 {
		t.Errorf("burst = %+v, want TotalEvents=1 (DDL drop/invalidate excluded)", burst)
	}
}

func TestRun_InjectedConnectorDeadlineTimerAndDisableDocSampling(t *testing.T) {
	t.Parallel()

	var aggregateSampleCalls int
	client := &fakeMongoClient{
		listDBsFn: func() ([]string, error) { return []string{"app"}, nil },
		listCollsFn: func(db string) ([]string, error) {
			return []string{"orders"}, nil
		},
		listIndexesFn: func(db, coll string) ([][]byte, error) {
			raw, _ := bson.Marshal(bson.D{{Key: "name", Value: "_id_"}, {Key: "key", Value: bson.D{{Key: "_id", Value: int32(1)}}}})
			return [][]byte{raw}, nil
		},
		aggregateFn: func(db, coll string, pipeline [][]mongoclient.KV) ([][]byte, error) {
			if len(pipeline) > 0 && len(pipeline[0]) > 0 && pipeline[0][0].Key == "$sample" {
				aggregateSampleCalls++
			}
			return nil, errors.New("unsupported")
		},
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			if len(cmd) == 0 {
				return nil, errors.New("empty")
			}
			switch cmd[0].Key {
			case "buildInfo":
				return bson.Marshal(bson.D{{Key: "version", Value: "7.0.14"}})
			case "hello", "isMaster":
				return bson.Marshal(bson.D{{Key: "isWritablePrimary", Value: true}})
			case "serverStatus":
				return bson.Marshal(bson.D{{Key: "uptime", Value: int64(100)}})
			case "collStats":
				return bson.Marshal(bson.D{{Key: "count", Value: int64(50)}, {Key: "size", Value: int64(1000)}})
			}
			return nil, errors.New("unmocked")
		},
	}

	start := time.Now()
	capture, err := Run(context.Background(), Options{
		URI:                    "mongodb://localhost:27017",
		AllowInsecureTransport: true,
		Duration:               40 * time.Millisecond,
		PollInterval:           5 * time.Second,
		DisableDocSampling:     true,
		EnableChangeStreams:    false,
		Connector: func(ctx context.Context, opts mongoclient.ConnectOptions) (mongoclient.Client, error) {
			return client, nil
		},
	})
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Run(): %v", err)
	}
	if elapsed > 2*time.Second {
		t.Errorf("Run() took %v for 40ms duration with 5s PollInterval (deadline timer overshot)", elapsed)
	}
	if aggregateSampleCalls != 0 {
		t.Errorf("DisableDocSampling=true still issued %d $sample calls", aggregateSampleCalls)
	}
	if len(capture.Collections) != 1 || len(capture.Collections[0].DocSamples) != 0 {
		t.Errorf("unexpected collections with DisableDocSampling=true: %+v", capture.Collections)
	}

	// Verify registerSensitivePath never registers trivial "." / ".." / "/" tokens.
	tokens := make(map[string]string)
	red := anonymize.New(true, "path-salt")
	registerSensitivePath(tokens, red, ".")
	registerSensitivePath(tokens, red, "..")
	registerSensitivePath(tokens, red, "/")
	for _, forbidden := range []string{".", "..", "/"} {
		if _, ok := tokens[forbidden]; ok {
			t.Errorf("registerSensitivePath registered trivial token %q", forbidden)
		}
	}
}

func TestRun_TransportSecurityPolicy(t *testing.T) {
	t.Parallel()

	called := false
	failConnector := func(ctx context.Context, opts mongoclient.ConnectOptions) (mongoclient.Client, error) {
		called = true
		return nil, errors.New("should not dial when rejected")
	}

	if _, err := Run(context.Background(), Options{
		URI:       "mongodb://ro:MySecret@db.example.com:27017/app",
		Connector: failConnector,
	}); err == nil || !strings.Contains(err.Error(), "--allow-insecure-transport") || strings.Contains(err.Error(), "MySecret") {
		t.Fatalf("plaintext Run err = %v, want sanitized transport security rejection", err)
	}
	if called {
		t.Fatal("Connector was called despite rejected plaintext URI")
	}

	if _, err := Run(context.Background(), Options{
		URI:       "mongodb+srv://ro:MySecret@cluster.example.net/app?tlsInsecure=true",
		Connector: failConnector,
	}); err == nil || !strings.Contains(err.Error(), "tlsInsecure=true") || strings.Contains(err.Error(), "MySecret") {
		t.Fatalf("tlsInsecure Run err = %v, want sanitized transport security rejection", err)
	}
	if called {
		t.Fatal("Connector was called despite tlsInsecure=true")
	}
}

func TestProfilerRestore_MultiDBPreservesNodeWideSlowMSAndSampleRate(t *testing.T) {
	t.Parallel()

	// Model MongoDB's real semantics: profiling level is per-database, while slowms and
	// sampleRate are process-wide on a single mongod.
	levels := map[string]int64{"db1": 0, "db2": 1, "db3": 0}
	var slowms int64 = 100
	sampleRate := 0.5

	client := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			if len(cmd) == 0 || cmd[0].Key != "profile" {
				return nil, errors.New("unexpected command")
			}
			prevLevel := levels[db]
			prevSlow := slowms
			prevRate := sampleRate
			var reqLevel int64
			switch v := cmd[0].Value.(type) {
			case int:
				reqLevel = int64(v)
			case int64:
				reqLevel = v
			}
			if reqLevel != -1 {
				levels[db] = reqLevel
				for _, kv := range cmd[1:] {
					switch kv.Key {
					case "slowms":
						switch sv := kv.Value.(type) {
						case int:
							slowms = int64(sv)
						case int64:
							slowms = sv
						}
					case "sampleRate":
						if rv, ok := kv.Value.(float64); ok {
							sampleRate = rv
						}
					}
				}
			}
			return bson.Marshal(bson.D{
				{Key: "was", Value: prevLevel},
				{Key: "slowms", Value: prevSlow},
				{Key: "sampleRate", Value: prevRate},
			})
		},
	}

	restoreList, warns, perr := enableSampledProfilers(
		context.Background(),
		[]mongoclient.Client{client},
		[]string{"node-0:27017"},
		[]string{"db1", "db2", "db3"},
		0.05,
		"",
		nil,
	)
	if perr != nil || len(warns) > 0 {
		t.Fatalf("unexpected enable error/warnings: err=%v warns=%v", perr, warns)
	}
	if len(restoreList) != 3 {
		t.Fatalf("restoreList len = %d, want 3", len(restoreList))
	}
	if slowms != 0 || math.Abs(sampleRate-0.05) > 1e-9 {
		t.Fatalf("after enable: slowms=%d sampleRate=%v, want 0 / 0.05", slowms, sampleRate)
	}

	if ok := restoreProfilers(context.Background(), restoreList, io.Discard, ""); !ok {
		t.Fatal("restoreProfilers returned false, want true")
	}
	if slowms != 100 || math.Abs(sampleRate-0.5) > 1e-9 {
		t.Errorf("after restore: slowms=%d sampleRate=%v, want original 100 / 0.5", slowms, sampleRate)
	}
	if levels["db1"] != 0 || levels["db2"] != 1 || levels["db3"] != 0 {
		t.Errorf("after restore: levels=%v, want {db1:0 db2:1 db3:0}", levels)
	}
}

func TestPlanTokenParsing_IgnoresFieldNamesInKeyPatterns(t *testing.T) {
	t.Parallel()

	// Field names containing "text" or "geo" inside IXSCAN key patterns must not trigger
	// false-positive text/geo query classification.
	acc := newQueryProfileAccumulator("system.profile")
	acc.recordRead("app.docs", "IXSCAN { context: 1, textHash: 1, geo_nearby: 1 }", nil, 1, 1, 1)
	acc.recordRead("app.docs", "TEXT_MATCH { _fts: \"text\", _ftsx: 1 }", nil, 3, 2, 2)
	acc.recordRead("app.docs", "GEO_NEAR_2DSPHERE { loc: \"2dsphere\" }", nil, 4, 2, 2)

	qp := acc.finalize()
	if qp.TextSearchCount != 1 {
		t.Errorf("TextSearchCount = %d, want 1", qp.TextSearchCount)
	}
	if qp.GeoSearchCount != 1 {
		t.Errorf("GeoSearchCount = %d, want 1", qp.GeoSearchCount)
	}
}

func TestLogParser_ZeroKeyModifyingUpdateDenominatorAndMeasuredZeroCollscan(t *testing.T) {
	t.Parallel()

	// 10 modifying updates where only 1 emits keysInserted: 1 (the other 9 touch non-indexed fields)
	// must average 0.10 keys inserted per modifying update rather than 1.0.
	// A COLLSCAN with explicit docsExamined: 0 must record 0 rather than falling back to 100.
	var sb strings.Builder
	sb.WriteString(`{"t":{"$date":"2026-12-01T10:00:00.000Z"},"c":"WRITE","msg":"Slow query","attr":{"type":"update","ns":"app.orders","command":{"q":{"_id":"0"},"u":{"$set":{"status":"paid"}}},"nModified":1,"keysInserted":1,"keysDeleted":1,"docsExamined":1,"keysExamined":1,"durationMillis":1}}` + "\n")
	for i := 1; i < 10; i++ {
		sb.WriteString(`{"t":{"$date":"2026-12-01T10:00:01.000Z"},"c":"WRITE","msg":"Slow query","attr":{"type":"update","ns":"app.orders","command":{"q":{"_id":"1"},"u":{"$set":{"notes":"updated"}}},"nModified":1,"docsExamined":1,"keysExamined":1,"durationMillis":1}}` + "\n")
	}
	sb.WriteString(`{"t":{"$date":"2026-12-01T10:00:02.000Z"},"c":"COMMAND","msg":"Slow query","attr":{"type":"command","ns":"app.empty","command":{"find":"empty","filter":{}},"planSummary":"COLLSCAN","docsExamined":0,"keysExamined":0,"nreturned":0,"durationMillis":1}}` + "\n")

	qp, err := parseMongoDBLogReaderForDBs(strings.NewReader(sb.String()), nil, []string{"app"})
	if err != nil {
		t.Fatalf("parseMongoDBLogReaderForDBs: %v", err)
	}
	if math.Abs(qp.AvgDMLKeysInserted-0.1) > 1e-6 {
		t.Errorf("AvgDMLKeysInserted = %v, want 0.10", qp.AvgDMLKeysInserted)
	}
	if math.Abs(qp.AvgDMLKeysDeleted-0.1) > 1e-6 {
		t.Errorf("AvgDMLKeysDeleted = %v, want 0.10", qp.AvgDMLKeysDeleted)
	}
	if qp.CollScanCount != 1 || qp.AvgCollScanDocs != 0 {
		t.Errorf("CollScanCount=%d AvgCollScanDocs=%v, want 1 / 0 (measured zero docsExamined)", qp.CollScanCount, qp.AvgCollScanDocs)
	}

	// Missing docsExamined (such as $currentOp) still uses the conservative 100-doc fallback.
	acc := newQueryProfileAccumulator("currentOp")
	acc.recordReadWithDocsKnown("app.orders", "COLLSCAN", nil, 0, 0, 0, false)
	currQP := acc.finalize()
	if currQP.AvgCollScanDocs != 100 {
		t.Errorf("missing docsExamined COLLSCAN AvgCollScanDocs = %v, want 100 fallback", currQP.AvgCollScanDocs)
	}
}

func TestCollectIndexStatsAcrossNodes_SumsNodesAndTracksKnown(t *testing.T) {
	t.Parallel()

	mkNode := func(ops int64, fail bool) mongoclient.Client {
		return &fakeMongoClient{
			aggregateFn: func(db, coll string, _ [][]mongoclient.KV) ([][]byte, error) {
				if fail {
					return nil, errors.New("not authorized")
				}
				doc, _ := bson.Marshal(bson.D{
					{Key: "name", Value: "status_1"},
					{Key: "accesses", Value: bson.D{{Key: "ops", Value: ops}}},
				})
				return [][]byte{doc}, nil
			},
		}
	}

	// 1. Two direct data nodes succeed (all reachable) -> summed ops and known=true.
	budget := 10
	warned := false
	ops, known, warn := collectIndexStatsAcrossNodes(
		context.Background(),
		mkNode(999, false),
		[]mongoclient.Client{mkNode(12, false), mkNode(30, false)},
		true,
		"replicaset",
		"app", "orders",
		&budget, &warned,
	)
	if !known || warn != "" || ops["status_1"] != 42 || budget != 8 {
		t.Fatalf("2-node success: ops=%v known=%v warn=%q budget=%d, want status_1=42 known=true budget=8", ops, known, warn, budget)
	}

	// 1b. Unreachable cluster nodes -> known=false even when connected subset (1 or 2 nodes) succeeds.
	_, oneReachableKnown, _ := collectIndexStatsAcrossNodes(
		context.Background(),
		mkNode(999, false),
		[]mongoclient.Client{mkNode(12, false)},
		false,
		"replicaset",
		"app", "orders",
		&budget, &warned,
	)
	_, twoReachableKnown, _ := collectIndexStatsAcrossNodes(
		context.Background(),
		mkNode(999, false),
		[]mongoclient.Client{mkNode(12, false), mkNode(30, false)},
		false,
		"replicaset",
		"app", "orders",
		&budget, &warned,
	)
	if oneReachableKnown || twoReachableKnown {
		t.Fatalf("partial cluster reachability must set known=false: 1-node=%v 2-node=%v", oneReachableKnown, twoReachableKnown)
	}

	// 2. Partial failure -> known=false with warning.
	ops2, known2, warn2 := collectIndexStatsAcrossNodes(
		context.Background(),
		mkNode(12, false),
		[]mongoclient.Client{mkNode(12, false), mkNode(0, true)},
		true,
		"replicaset",
		"app", "orders",
		&budget, &warned,
	)
	if known2 || warn2 == "" || ops2["status_1"] != 12 {
		t.Fatalf("partial failure: ops=%v known=%v warn=%q, want known=false non-empty warn", ops2, known2, warn2)
	}

	// 3. Budget exhausted -> known=false and budget warning emitted once.
	lowBudget := 1
	budgetWarned := false
	_, known3, warn3 := collectIndexStatsAcrossNodes(
		context.Background(),
		mkNode(5, false),
		[]mongoclient.Client{mkNode(5, false), mkNode(6, false)},
		true,
		"replicaset",
		"app", "orders",
		&lowBudget, &budgetWarned,
	)
	if known3 || warn3 == "" || !budgetWarned {
		t.Fatalf("budget cap: known=%v warn=%q budgetWarned=%v", known3, warn3, budgetWarned)
	}

	// 4. Multi-node replicaset without direct clients -> known=false; standalone -> known=true.
	_, rsKnown, _ := collectIndexStatsAcrossNodes(context.Background(), mkNode(5, false), nil, true, "replicaset", "app", "orders", nil, nil)
	_, saKnown, _ := collectIndexStatsAcrossNodes(context.Background(), mkNode(5, false), nil, true, "standalone", "app", "orders", nil, nil)
	if rsKnown || !saKnown {
		t.Errorf("pooled fallback known: replicaset=%v standalone=%v, want false / true", rsKnown, saKnown)
	}
}

func TestBuildDirectNodeURI_SRVAuthSourceResolutionAndProfileCommand(t *testing.T) {
	origLookup := lookupSRVTXT
	t.Cleanup(func() { lookupSRVTXT = origLookup })

	// 1. TXT authSource=admin overrides path DB /app.
	lookupSRVTXT = func(_ context.Context, _ string) ([]string, error) {
		return []string{"authSource=admin&replicaSet=atlas-rs0"}, nil
	}
	u1, err := buildDirectNodeURI("mongodb+srv://ro:pw@cluster0.example.net/app", "shard-00.example.net:27017")
	if err != nil {
		t.Fatalf("buildDirectNodeURI TXT: %v", err)
	}
	if !strings.Contains(u1, "authSource=admin") || !strings.Contains(u1, "tls=true") {
		t.Errorf("SRV TXT resolution = %q, want authSource=admin and tls=true", u1)
	}

	// 2. Explicit query authSource wins over TXT and path DB.
	u2, err := buildDirectNodeURI("mongodb+srv://ro:pw@cluster0.example.net/app?authSource=customdb", "shard-00.example.net:27017")
	if err != nil {
		t.Fatalf("buildDirectNodeURI query override: %v", err)
	}
	if !strings.Contains(u2, "authSource=customdb") {
		t.Errorf("SRV query override = %q, want authSource=customdb", u2)
	}

	// 3. Self-managed SRV with no TXT authSource falls back to URI path DB /app.
	lookupSRVTXT = func(_ context.Context, _ string) ([]string, error) {
		return nil, errors.New("no TXT record")
	}
	u3, err := buildDirectNodeURI("mongodb+srv://ro:pw@self-managed.example.internal/app", "node0.example.internal:27017")
	if err != nil {
		t.Fatalf("buildDirectNodeURI path fallback: %v", err)
	}
	if !strings.Contains(u3, "authSource=app") {
		t.Errorf("SRV path fallback = %q, want authSource=app", u3)
	}

	// 4. findSystemProfileViaCommand drains multi-batch getMore, and marks truncated + kills cursor on getMore failure.
	var killedID int64
	cmdClient := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			if len(cmd) == 0 {
				return nil, errors.New("empty")
			}
			switch cmd[0].Key {
			case "find":
				doc := bson.D{{Key: "op", Value: "query"}, {Key: "ns", Value: "app.orders"}}
				return bson.Marshal(bson.D{{Key: "cursor", Value: bson.D{
					{Key: "id", Value: int64(555)},
					{Key: "firstBatch", Value: bson.A{doc}},
				}}})
			case "getMore":
				return nil, errors.New("CursorNotFound")
			case "killCursors":
				for _, kv := range cmd {
					if kv.Key == "cursors" {
						if ids, ok := kv.Value.([]any); ok && len(ids) == 1 {
							if id, ok := ids[0].(int64); ok {
								killedID = id
							}
						}
					}
				}
				return bson.Marshal(bson.D{{Key: "ok", Value: 1}})
			}
			return nil, errors.New("unexpected")
		},
	}
	docs, usedFilter, truncated, ferr := findSystemProfileViaCommand(context.Background(), cmdClient, "app", time.Now().UTC(), 100)
	if ferr != nil || !usedFilter || !truncated || len(docs) != 1 || killedID != 555 {
		t.Fatalf("findSystemProfileViaCommand: docs=%d usedFilter=%v truncated=%v killedID=%d err=%v", len(docs), usedFilter, truncated, killedID, ferr)
	}

	// 4b. Multi-batch getMore succeeds cleanly with truncated=false.
	multiBatchClient := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			doc := bson.D{{Key: "op", Value: "query"}, {Key: "ns", Value: "app.orders"}, {Key: "ts", Value: time.Now().UTC()}, {Key: "planSummary", Value: "IXSCAN { _id: 1 }"}, {Key: "command", Value: bson.D{{Key: "find", Value: "orders"}}}}
			switch cmd[0].Key {
			case "find":
				return bson.Marshal(bson.D{{Key: "cursor", Value: bson.D{
					{Key: "id", Value: int64(777)},
					{Key: "firstBatch", Value: bson.A{doc}},
				}}})
			case "getMore":
				return bson.Marshal(bson.D{{Key: "cursor", Value: bson.D{
					{Key: "id", Value: int64(0)},
					{Key: "nextBatch", Value: bson.A{doc, doc}},
				}}})
			}
			return nil, errors.New("unexpected")
		},
	}
	mbDocs, _, mbTrunc, mbErr := findSystemProfileViaCommand(context.Background(), multiBatchClient, "app", time.Now().UTC(), 100)
	if mbErr != nil || mbTrunc || len(mbDocs) != 3 {
		t.Fatalf("multi-batch findSystemProfileViaCommand: docs=%d truncated=%v err=%v, want 3 / false / nil", len(mbDocs), mbTrunc, mbErr)
	}

	// 4c. Legacy MongoDB 2.6/3.0 (`no such cmd: find`) falls back to FindRaw cleanly.
	legacyDoc, _ := bson.Marshal(bson.D{
		{Key: "op", Value: "query"},
		{Key: "ns", Value: "app.orders"},
		{Key: "ts", Value: time.Now().UTC()},
		{Key: "planSummary", Value: "IXSCAN { _id: 1 }"},
		{Key: "query", Value: bson.D{{Key: "status", Value: "open"}}},
	})
	legacyClient := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			return nil, errors.New("no such cmd: find")
		},
		findFn: func(db, coll, sortField string, sortDesc bool, limit int64) ([][]byte, error) {
			return [][]byte{legacyDoc}, nil
		},
	}
	legacyAcc := newQueryProfileAccumulator("system.profile")
	readSystemProfileAcrossClients(context.Background(), profileDrainConfig{
		clients:       []mongoclient.Client{legacyClient},
		dbs:           []string{"app"},
		limitPerDB:    100,
		acc:           legacyAcc,
		usePrimaryCmd: true,
	})
	if legacyAcc.finalize().TotalSampledOps != 1 {
		t.Errorf("legacy find fallback TotalSampledOps = %d, want 1", legacyAcc.finalize().TotalSampledOps)
	}

	// 4d. Truncated getMore flags ProfileCollectionWrapped even when len(docs) < limitPerDB.
	truncAcc := newQueryProfileAccumulator("system.profile")
	readSystemProfileAcrossClients(context.Background(), profileDrainConfig{
		clients:       []mongoclient.Client{cmdClient},
		dbs:           []string{"app"},
		limitPerDB:    100,
		acc:           truncAcc,
		usePrimaryCmd: true,
	})
	if !truncAcc.finalize().ProfileCollectionWrapped {
		t.Error("expected ProfileCollectionWrapped=true when findSystemProfileViaCommand truncates cursor")
	}
}

func TestPersistedProfilerState_SaveAndRestoreFromFile(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	statePath := filepath.Join(dir, "capture.profiler_state.json")
	restoreList := []prevProfile{
		{host: "node-0:27017", dbName: "db1", profilerState: profilerState{was: 0, slowms: 100, hasSlowMS: true, sampleRate: 0.25, hasSampleRate: true}},
		{host: "node-0:27017", dbName: "db2", profilerState: profilerState{was: 1, slowms: 100, hasSlowMS: true, sampleRate: 0.25, hasSampleRate: true}},
	}
	if err := savePriorProfilerState(statePath, restoreList); err != nil {
		t.Fatalf("savePriorProfilerState: %v", err)
	}
	fi, err := os.Stat(statePath)
	if err != nil {
		t.Fatalf("stat state file: %v", err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Errorf("state file perms = %o, want 0600", fi.Mode().Perm())
	}

	var restoredOrder []string
	var lastSlowMS int64
	fakeConn := func(_ context.Context, _ mongoclient.ConnectOptions) (mongoclient.Client, error) {
		return &fakeMongoClient{
			runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
				if len(cmd) > 0 && cmd[0].Key == "profile" {
					restoredOrder = append(restoredOrder, db)
					for _, kv := range cmd[1:] {
						if kv.Key == "slowms" {
							if v, ok := kv.Value.(int64); ok {
								lastSlowMS = v
							}
						}
					}
					return bson.Marshal(bson.D{{Key: "ok", Value: 1}})
				}
				return nil, errors.New("unexpected")
			},
		}, nil
	}
	n, err := RestoreProfilerFromFile(context.Background(), "mongodb://localhost:27017", true, statePath, fakeConn)
	if err != nil || n != 2 {
		t.Fatalf("RestoreProfilerFromFile: restored=%d err=%v, want 2 nil", n, err)
	}
	if strings.Join(restoredOrder, ",") != "db2,db1" || lastSlowMS != 100 {
		t.Errorf("restoredOrder=%v lastSlowMS=%d, want [db2 db1] / 100", restoredOrder, lastSlowMS)
	}
}

func TestSampleCurrentOp_TargetDBFilter(t *testing.T) {
	t.Parallel()

	client := &fakeMongoClient{
		aggregateFn: func(db, coll string, _ [][]mongoclient.KV) ([][]byte, error) {
			d1, _ := bson.Marshal(bson.D{
				{Key: "op", Value: "query"},
				{Key: "ns", Value: "app.orders"},
				{Key: "planSummary", Value: "IXSCAN { _id: 1 }"},
				{Key: "command", Value: bson.D{{Key: "find", Value: "orders"}}},
			})
			d2, _ := bson.Marshal(bson.D{
				{Key: "op", Value: "query"},
				{Key: "ns", Value: "other.secrets"},
				{Key: "planSummary", Value: "IXSCAN { _id: 1 }"},
				{Key: "command", Value: bson.D{{Key: "find", Value: "secrets"}}},
			})
			return [][]byte{d1, d2}, nil
		},
	}

	acc := newQueryProfileAccumulator("currentOp")
	sampleCurrentOpAcrossClientsForDBs(context.Background(), []mongoclient.Client{client}, map[string]bool{"app": true}, acc, nil)
	qp := acc.finalize()
	if qp.ReadOpsByColl["app.orders"] != 1 || qp.ReadOpsByColl["other.secrets"] != 0 {
		t.Errorf("ReadOpsByColl = %+v, want only app.orders=1", qp.ReadOpsByColl)
	}
}

func TestValidateInputsBeforeCapture_AndCheckpointSymlinkRefusal(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	if err := validateInputsBeforeCapture(Options{LogFilePath: filepath.Join(dir, "missing.log")}); err == nil {
		t.Error("expected error for missing --mongo-log-file")
	} else if !strings.Contains(err.Error(), "--mongo-log-file") {
		t.Errorf("missing log file error = %q, want --mongo-log-file reference", err.Error())
	}
	regularFile := filepath.Join(dir, "not_a_dir.txt")
	if err := os.WriteFile(regularFile, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := validateInputsBeforeCapture(Options{SourceDir: regularFile}); err == nil {
		t.Error("expected error when --source-dir is not a directory")
	}

	// Symlink checkpoint path must be rejected.
	linkPath := filepath.Join(dir, "cp_link.jsonl")
	if err := os.Symlink(regularFile, linkPath); err != nil {
		t.Fatal(err)
	}
	if _, err := newCheckpointWriter(linkPath); err == nil {
		t.Error("newCheckpointWriter accepted symlink path, want refusal")
	}

	// Pre-existing permissive checkpoint file must be tightened to 0600.
	cpPath := filepath.Join(dir, "cp_perm.jsonl")
	if err := os.WriteFile(cpPath, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	cw, err := newCheckpointWriter(cpPath)
	if err != nil {
		t.Fatalf("newCheckpointWriter: %v", err)
	}
	cw.close()
	fi, err := os.Stat(cpPath)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Errorf("checkpoint perms = %o, want 0600", fi.Mode().Perm())
	}
}

func TestCollectCollections_CachesUnsupportedListSearchIndexes(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	searchCalls := 0
	client := &fakeMongoClient{
		listCollsFn: func(db string) ([]string, error) {
			return []string{"c1", "c2", "c3"}, nil
		},
		listIndexesFn: func(db, coll string) ([][]byte, error) {
			raw, _ := bson.Marshal(bson.D{{Key: "name", Value: "_id_"}, {Key: "key", Value: bson.D{{Key: "_id", Value: int32(1)}}}})
			return [][]byte{raw}, nil
		},
		aggregateFn: func(db, coll string, pipe [][]mongoclient.KV) ([][]byte, error) {
			if len(pipe) > 0 && len(pipe[0]) > 0 && pipe[0][0].Key == "$listSearchIndexes" {
				mu.Lock()
				searchCalls++
				mu.Unlock()
				return nil, errors.New("Unrecognized pipeline stage name: '$listSearchIndexes'")
			}
			return nil, errors.New("unsupported")
		},
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			if len(cmd) > 0 && cmd[0].Key == "collStats" {
				return bson.Marshal(bson.D{{Key: "count", Value: int64(10)}, {Key: "size", Value: int64(500)}})
			}
			return nil, errors.New("unmocked")
		},
	}

	profiles, _, _, _ := collectCollections(context.Background(), client, []string{"app"}, Options{DisableDocSampling: true}, nil)
	if len(profiles) != 3 {
		t.Fatalf("profiles len = %d, want 3", len(profiles))
	}
	if searchCalls != 1 {
		t.Errorf("$listSearchIndexes calls = %d, want 1 (cached unsupported across remaining collections)", searchCalls)
	}
}

func TestRestoreProfilers_RoutesErrorsToErrWriterAndPreservesSidecar(t *testing.T) {
	t.Parallel()

	failClient := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			return nil, errors.New("not authorized")
		},
	}
	var buf bytes.Buffer
	statePath := filepath.Join(t.TempDir(), "cap.json.profiler_state.json")
	ok := restoreProfilers(context.Background(), []prevProfile{
		{client: failClient, dbName: "app", redactedDB: "db_redacted", profilerState: profilerState{was: 0}},
	}, &buf, statePath)
	if ok {
		t.Fatal("restoreProfilers returned true, want false on command error")
	}
	got := buf.String()
	if !strings.Contains(got, "ERROR: failed to restore profiler state on db_redacted") {
		t.Errorf("ErrWriter = %q, want profiler restore ERROR routed to injected writer", got)
	}
	if !strings.Contains(got, "firesync assess restore-profiler --from "+statePath) {
		t.Errorf("ErrWriter = %q, want restore-profiler recovery hint", got)
	}
}

func TestEnableProfiler_SidecarFailFastPrePersistAndFilterRoundTrip(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	outPath := filepath.Join(dir, "capture.json")
	statePath := outPath + ".profiler_state.json"

	// 1. Pre-existing leftover sidecar must abort validateInputsBeforeCapture without clobbering it.
	origSidecar := []byte(`{"entries":[{"db_name":"app","was":0,"slowms":100,"has_slowms":true}]}`)
	if err := os.WriteFile(statePath, origSidecar, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := validateInputsBeforeCapture(Options{EnableProfiler: true, OutputPath: outPath}); err == nil {
		t.Fatal("validateInputsBeforeCapture succeeded despite leftover .profiler_state.json, want abort")
	} else if !strings.Contains(err.Error(), "restore-profiler --from") {
		t.Errorf("leftover sidecar error = %q, want restore-profiler instructions", err.Error())
	}
	afterRaw, err := os.ReadFile(statePath)
	if err != nil || string(afterRaw) != string(origSidecar) {
		t.Fatalf("leftover sidecar was modified: got %q, err=%v", string(afterRaw), err)
	}
	_ = os.Remove(statePath)

	// 2. Sidecar must exist on disk BEFORE the very first {profile: 1} command is issued,
	//    and must persist MongoDB 4.4.2+ filter expressions for RestoreProfilerFromFile.
	filterBSON, err := bson.Marshal(bson.D{{Key: "millis", Value: bson.D{{Key: "$gt", Value: int32(25)}}}})
	if err != nil {
		t.Fatal(err)
	}
	sidecarExistedBeforeEnable := false
	fc := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			if len(cmd) == 0 || cmd[0].Key != "profile" {
				return nil, errors.New("unexpected")
			}
			if v, ok := cmd[0].Value.(int); ok && v == -1 {
				return bson.Marshal(bson.D{
					{Key: "was", Value: int64(1)},
					{Key: "slowms", Value: int64(100)},
					{Key: "sampleRate", Value: float64(0.5)},
					{Key: "filter", Value: bson.Raw(filterBSON)},
				})
			}
			if v, ok := cmd[0].Value.(int); ok && v == 1 {
				if _, serr := os.Stat(statePath); serr == nil {
					sidecarExistedBeforeEnable = true
				}
				return bson.Marshal(bson.D{{Key: "ok", Value: 1}})
			}
			return nil, errors.New("unexpected profile command")
		},
	}

	restores, warns, perr := enableSampledProfilers(context.Background(), []mongoclient.Client{fc}, []string{"node-0:27017"}, []string{"app"}, 0.02, statePath, nil)
	if perr != nil || len(warns) != 0 || len(restores) != 1 {
		t.Fatalf("enableSampledProfilers: restores=%d warns=%v err=%v", len(restores), warns, perr)
	}
	if !sidecarExistedBeforeEnable {
		t.Fatal("profiler sidecar file did not exist before {profile: 1} was sent to MongoDB")
	}

	// Verify RestoreProfilerFromFile restores the persisted filter expression.
	var restoredFilter []mongoclient.KV
	restoreConn := func(_ context.Context, _ mongoclient.ConnectOptions) (mongoclient.Client, error) {
		return &fakeMongoClient{
			runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
				for _, kv := range cmd {
					if kv.Key == "filter" {
						restoredFilter, _ = kv.Value.([]mongoclient.KV)
					}
				}
				return bson.Marshal(bson.D{{Key: "ok", Value: 1}})
			},
		}, nil
	}
	n, rerr := RestoreProfilerFromFile(context.Background(), "mongodb://localhost:27017", true, statePath, restoreConn)
	if rerr != nil || n != 1 {
		t.Fatalf("RestoreProfilerFromFile: n=%d err=%v, want 1 / nil", n, rerr)
	}
	if len(restoredFilter) != 1 || restoredFilter[0].Key != "millis" {
		t.Errorf("restoredFilter = %+v, want persisted millis filter", restoredFilter)
	}
}

func TestRun_ErrWriterReceivesRestoreFailureWhenLogWriterDiscardedAndPathsAnonymized(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	outPath := filepath.Join(dir, "secret_customer_capture.json")
	cpPath := filepath.Join(dir, "secret_customer_cp.jsonl")
	statePath := cpPath + ".profiler_state.json"

	fakeClient := &fakeMongoClient{
		listDBsFn: func() ([]string, error) { return []string{"app"}, nil },
		listCollsFn: func(db string) ([]string, error) {
			return []string{"orders"}, nil
		},
		listIndexesFn: func(db, coll string) ([][]byte, error) {
			raw, _ := bson.Marshal(bson.D{{Key: "name", Value: "_id_"}, {Key: "key", Value: bson.D{{Key: "_id", Value: int32(1)}}}})
			return [][]byte{raw}, nil
		},
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			if len(cmd) == 0 {
				return nil, errors.New("empty")
			}
			switch cmd[0].Key {
			case "hello", "isMaster":
				return bson.Marshal(bson.D{
					{Key: "ok", Value: 1},
					{Key: "isWritablePrimary", Value: true},
					{Key: "localTime", Value: time.Now().UTC()},
				})
			case "buildInfo":
				return bson.Marshal(bson.D{{Key: "version", Value: "8.0.0"}})
			case "serverStatus":
				return nil, fmt.Errorf("temp failure touching %s and %s and %s", cpPath, outPath, statePath)
			case "collStats":
				return bson.Marshal(bson.D{{Key: "count", Value: int64(5)}, {Key: "size", Value: int64(100)}})
			case "profile":
				if v, ok := cmd[0].Value.(int); ok && v == -1 {
					return bson.Marshal(bson.D{{Key: "was", Value: int64(0)}, {Key: "slowms", Value: int64(100)}, {Key: "sampleRate", Value: float64(1.0)}})
				}
				if v, ok := cmd[0].Value.(int); ok && v == 1 {
					return bson.Marshal(bson.D{{Key: "ok", Value: 1}})
				}
				// Fail restore ({profile: int64(0)}) to verify ErrWriter receives error even when LogWriter is io.Discard.
				return nil, errors.New("restore permission revoked")
			}
			return nil, errors.New("unmocked")
		},
		aggregateFn: func(db, coll string, pipe [][]mongoclient.KV) ([][]byte, error) {
			return nil, errors.New("unsupported")
		},
	}

	var errBuf bytes.Buffer
	cap, err := Run(context.Background(), Options{
		URI:                    "mongodb://localhost:27017",
		AllowInsecureTransport: true,
		Duration:               0,
		DisableDocSampling:     true,
		EnableChangeStreams:    false,
		EnableProfiler:         true,
		AnonymizeNames:         true,
		AnonymizeSalt:          "test-salt",
		CheckpointPath:         cpPath,
		OutputPath:             outPath,
		LogWriter:              io.Discard,
		ErrWriter:              &errBuf,
		Connector: func(_ context.Context, _ mongoclient.ConnectOptions) (mongoclient.Client, error) {
			return fakeClient, nil
		},
	})
	if err != nil {
		t.Fatalf("collector.Run: %v", err)
	}
	// ErrWriter must receive restore failure even though LogWriter was io.Discard.
	if !strings.Contains(errBuf.String(), "ERROR: failed to restore profiler state") ||
		!strings.Contains(errBuf.String(), "firesync assess restore-profiler --from "+statePath) {
		t.Errorf("ErrWriter = %q, want restore ERROR and recovery command", errBuf.String())
	}
	// Sidecar must remain on disk because restore failed.
	if _, serr := os.Stat(statePath); serr != nil {
		t.Errorf("expected sidecar %q to remain after failed restore: %v", statePath, serr)
	}
	// No raw customer filename should leak into anonymized capture warnings.
	for _, w := range cap.Warnings {
		if strings.Contains(w, "secret_customer") {
			t.Errorf("raw path leaked in anonymized warning: %q", w)
		}
	}
}
