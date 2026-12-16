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
	"net/url"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/mongoclient"
)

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
func TestWrapWireVersionHint(t *testing.T) {
	err := mongoclient.WrapWireVersionHint(errors.New("server reports wire version 6, but this version of the Go driver requires at least 9"))
	if !strings.Contains(err.Error(), "-mongo36") || !strings.Contains(err.Error(), "-mongo26") {
		t.Errorf("expected binary selection hint, got: %v", err)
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

func TestNodeSet_DeterministicRoleSelection(t *testing.T) {
	t.Parallel()

	p1 := &fakeMongoClient{}
	s1 := &fakeMongoClient{}
	m1 := &fakeMongoClient{}
	a1 := &fakeMongoClient{}
	fb := &fakeMongoClient{}

	clients := map[string]mongoclient.Client{
		"n-prim": p1,
		"n-sec":  s1,
		"n-mgs":  m1,
		"n-arb":  a1,
	}
	roles := map[string]string{
		"n-prim": " PRIMARY ",
		"n-sec":  "secondary",
		"n-mgs":  "mongos",
		"n-arb":  "arbiter",
	}
	ns := newNodeSet(clients, roles, nil)

	data, ids := ns.dataBearing()
	if len(data) != 2 || ids[0] != "n-prim" || ids[1] != "n-sec" {
		t.Fatalf("dataBearing = %v, want [n-prim n-sec]", ids)
	}
	secFirst := ns.secondaryFirstData()
	if len(secFirst) != 2 || secFirst[0] != s1 || secFirst[1] != p1 {
		t.Fatalf("secondaryFirstData did not place secondary ahead of primary")
	}
	paramCands := ns.clusterParameterCandidates(fb)
	if len(paramCands) != 4 || paramCands[0] != m1 || paramCands[1] != fb || paramCands[2] != s1 || paramCands[3] != p1 {
		t.Fatalf("clusterParameterCandidates order mismatch")
	}
	csSharded := ns.changeStreamCurrentOpClients("sharded", fb)
	if len(csSharded) != 1 || csSharded[0] != m1 {
		t.Fatalf("changeStreamCurrentOpClients(sharded) = %d, want 1 mongos", len(csSharded))
	}
}
