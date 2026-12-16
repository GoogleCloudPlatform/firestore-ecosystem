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
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/mongoclient"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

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
