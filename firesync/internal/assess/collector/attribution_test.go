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
	"testing"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

func TestDeriveClusterID_ReplicaSetShardedAndAnonymized(t *testing.T) {
	t.Parallel()

	if got := deriveClusterID("replicaset", "rs-prod-1", nil, "", nil); got != "replicaset:rs-prod-1" {
		t.Fatalf("replica set cluster_id = %q, want replicaset:rs-prod-1", got)
	}
	shardedNodes := []DiscoveredNode{
		{Host: "s1:27017", Role: "shard-primary", ShardID: "shardB"},
		{Host: "s0:27017", Role: "shard-primary", ShardID: "shardA"},
	}
	if got := deriveClusterID("sharded", "", shardedNodes, "", nil); got != "sharded:shardA,shardB" {
		t.Fatalf("sharded cluster_id = %q, want sharded:shardA,shardB", got)
	}
	red := anonymize.New(true, "fixed-salt")
	anonID := deriveClusterID("replicaset", "rs-prod-1", nil, "", red)
	if anonID == "replicaset:rs-prod-1" || anonID == "" {
		t.Fatalf("expected anonymized cluster_id, got %q", anonID)
	}
}

func TestApplyPerCollectionActivityWithShards_VerbSplitAndShardAttribution(t *testing.T) {
	t.Parallel()

	colls := []schema.CollectionCapture{
		{
			Database:   "dbA",
			Collection: "orders",
			ShardDistribution: map[string]schema.ShardCollectionShare{
				"shard0": {DocumentCount: 1000, LogicalBSONBytes: 500000},
			},
		},
		{
			Database:   "dbB",
			Collection: "events",
			ShardDistribution: map[string]schema.ShardCollectionShare{
				"shard1": {DocumentCount: 2000, LogicalBSONBytes: 900000},
			},
		},
	}
	nodeRoles := map[string]string{"n0": "shard-primary", "n1": "shard-primary"}
	nodeShards := map[string]string{"n0": "shard0", "n1": "shard1"}
	topStart := map[topNodeKey]topCollCounts{
		{nodeID: "n0", ns: "dbA.orders"}: {queries: 10, inserts: 5, updates: 2, removes: 1, writeOps: 8},
		{nodeID: "n1", ns: "dbB.events"}: {queries: 20, inserts: 10, updates: 4, removes: 2, writeOps: 16},
	}
	topEnd := map[topNodeKey]topCollCounts{
		{nodeID: "n0", ns: "dbA.orders"}: {queries: 110, inserts: 55, updates: 22, removes: 11, writeOps: 88},
		{nodeID: "n1", ns: "dbB.events"}: {queries: 220, inserts: 110, updates: 14, removes: 12, writeOps: 136},
	}

	applyPerCollectionActivityWithShards(colls, topStart, topEnd, nodeRoles, nodeShards, nil, nil, schema.QueryProfileCapture{}, nil, false, false)

	if colls[0].ObservedReadOps != 100 || colls[0].ObservedInsertOps != 50 || colls[0].ObservedUpdateOps != 20 || colls[0].ObservedDeleteOps != 10 {
		t.Fatalf("unexpected dbA.orders ops: %+v", colls[0])
	}
	sh0 := colls[0].ShardDistribution["shard0"]
	if sh0.ObservedReadOps != 100 || sh0.ObservedWriteOps != 80 || sh0.ObservedInsertOps != 50 || sh0.DocumentCount != 1000 {
		t.Fatalf("unexpected shard0 share for dbA.orders: %+v", sh0)
	}
	if _, leaked := colls[0].ShardDistribution["shard1"]; leaked {
		t.Fatalf("dbA.orders should not have shard1 attribution")
	}
	sh1 := colls[1].ShardDistribution["shard1"]
	if sh1.ObservedReadOps != 200 || sh1.ObservedWriteOps != 120 || sh1.ObservedInsertOps != 100 {
		t.Fatalf("unexpected shard1 share for dbB.events: %+v", sh1)
	}
}

func TestApplyPerCollectionActivityWithShards_SingleSnapshotLatencyFallback(t *testing.T) {
	t.Parallel()

	colls := []schema.CollectionCapture{
		{Database: "shop", Collection: "orders"},
		{Database: "shop", Collection: "users"},
	}
	nodeRoles := map[string]string{"n0": "primary"}
	latencyStart := map[topNodeKey]collLatencyCounts{
		{nodeID: "n0", ns: "shop.orders"}: {reads: 5000, writes: 1200},
		{nodeID: "n0", ns: "shop.users"}:  {reads: 1000, writes: 300},
	}

	applyPerCollectionActivityWithShards(colls, nil, nil, nodeRoles, nil, latencyStart, nil, schema.QueryProfileCapture{}, nil, true, true)

	if colls[0].ObservedReadOps != 5000 || colls[0].ObservedWriteOps != 1200 {
		t.Fatalf("expected lifetime latencyStats fallback on shop.orders, got reads=%d writes=%d", colls[0].ObservedReadOps, colls[0].ObservedWriteOps)
	}
	if colls[1].ObservedReadOps != 1000 || colls[1].ObservedWriteOps != 300 {
		t.Fatalf("expected lifetime latencyStats fallback on shop.users, got reads=%d writes=%d", colls[1].ObservedReadOps, colls[1].ObservedWriteOps)
	}
}

func TestApplyPerCollectionActivityWithShards_DoesNotMixBurstVerbsWithLatencyWindowWrites(t *testing.T) {
	t.Parallel()

	colls := []schema.CollectionCapture{
		{Database: "shop", Collection: "orders"},
	}
	nodeRoles := map[string]string{"n0": "primary"}
	latencyStart := map[topNodeKey]collLatencyCounts{
		{nodeID: "n0", ns: "shop.orders"}: {reads: 100, writes: 1000},
	}
	latencyEnd := map[topNodeKey]collLatencyCounts{
		{nodeID: "n0", ns: "shop.orders"}: {reads: 5100, writes: 21000},
	}
	bursts := []schema.ChangeStreamBurst{
		{
			DurationSeconds: 30,
			InsertsByColl:   map[string]int{"shop.orders": 12},
			UpdatesByColl:   map[string]int{"shop.orders": 5},
			DeletesByColl:   map[string]int{"shop.orders": 2},
		},
	}

	applyPerCollectionActivityWithShards(colls, nil, nil, nodeRoles, nil, latencyStart, latencyEnd, schema.QueryProfileCapture{}, bursts, false, false)

	if colls[0].ObservedWriteOps != 20000 {
		t.Fatalf("ObservedWriteOps = %d, want 20000 (from latencyStats delta)", colls[0].ObservedWriteOps)
	}
	if colls[0].ObservedInsertOps != 0 || colls[0].ObservedUpdateOps != 0 || colls[0].ObservedDeleteOps != 0 {
		t.Fatalf("expected 30s burst verb counts NOT to be mixed onto 24h latencyStats writes, got insert=%d update=%d delete=%d",
			colls[0].ObservedInsertOps, colls[0].ObservedUpdateOps, colls[0].ObservedDeleteOps)
	}
}
