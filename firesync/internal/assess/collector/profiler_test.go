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
	"io"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/mongoclient"
)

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

func TestBSONConv_MapAndKVRoundTrip(t *testing.T) {
	t.Parallel()

	oid := bson.ObjectID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}
	ts := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	raw := mustBSON(t, bson.D{
		{Key: "s", Value: "hello"},
		{Key: "i32", Value: int32(7)},
		{Key: "i64", Value: int64(99)},
		{Key: "f", Value: 1.5},
		{Key: "b", Value: true},
		{Key: "n", Value: nil},
		{Key: "dt", Value: bson.NewDateTimeFromTime(ts)},
		{Key: "oid", Value: oid},
		{Key: "re", Value: bson.Regex{Pattern: "^app\\.", Options: "i"}},
		{Key: "bin", Value: bson.Binary{Subtype: 0x04, Data: []byte{0xaa, 0xbb}}},
		{Key: "ts", Value: bson.Timestamp{T: 123, I: 4}},
		{Key: "arr", Value: bson.A{"x", int32(2)}},
		{Key: "sub", Value: bson.D{{Key: "k", Value: "v"}}},
	})

	m := bsonRawToMap(bson.Raw(raw))
	if m["s"] != "hello" || m["i32"] != int32(7) || m["i64"] != int64(99) || m["b"] != true || m["n"] != nil {
		t.Fatalf("unexpected bsonRawToMap scalars: %+v", m)
	}
	if m["oid"] != oid.Hex() {
		t.Errorf("bsonRawToMap oid = %v, want %s", m["oid"], oid.Hex())
	}
	if sub, ok := m["sub"].(map[string]any); !ok || sub["k"] != "v" {
		t.Errorf("bsonRawToMap sub = %#v, want map[k:v]", m["sub"])
	}

	kvs := bsonRawToKV(bson.Raw(raw))
	byKey := make(map[string]any, len(kvs))
	for _, kv := range kvs {
		byKey[kv.Key] = kv.Value
	}
	if gotOID, ok := byKey["oid"].(mongoclient.ObjectIDValue); !ok || bson.ObjectID(gotOID) != oid {
		t.Errorf("bsonRawToKV oid = %#v, want %v", byKey["oid"], oid)
	}
	if gotRe, ok := byKey["re"].(mongoclient.RegexValue); !ok || gotRe.Pattern != "^app\\." || gotRe.Options != "i" {
		t.Errorf("bsonRawToKV re = %#v, want RegexValue", byKey["re"])
	}
	if gotBin, ok := byKey["bin"].(mongoclient.BinaryValue); !ok || gotBin.Subtype != 0x04 || len(gotBin.Data) != 2 {
		t.Errorf("bsonRawToKV bin = %#v, want BinaryValue", byKey["bin"])
	}
	if gotTS, ok := byKey["ts"].(mongoclient.TimestampValue); !ok || gotTS.T != 123 || gotTS.I != 4 {
		t.Errorf("bsonRawToKV ts = %#v, want TimestampValue{123, 4}", byKey["ts"])
	}
}
