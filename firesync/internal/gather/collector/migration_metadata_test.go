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

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/mongoclient"
)

func TestListCollectionsInfo_ExtractsPreAndPostImagesAcrossListerAndFallback(t *testing.T) {
	t.Parallel()

	// 1. Native CollectionLister path.
	docOrders := mustBSON(t, bson.D{
		{Key: "name", Value: "orders"},
		{Key: "type", Value: "collection"},
		{Key: "options", Value: bson.D{
			{Key: "changeStreamPreAndPostImages", Value: bson.D{{Key: "enabled", Value: true}}},
		}},
	})
	docSessions := mustBSON(t, bson.D{
		{Key: "name", Value: "sessions"},
		{Key: "type", Value: "collection"},
		{Key: "options", Value: bson.D{
			{Key: "changeStreamPreAndPostImages", Value: bson.D{{Key: "enabled", Value: false}}},
		}},
	})
	lister := &fakeListerClient{
		listCollectionsRawFn: func(db string) ([][]byte, error) {
			return [][]byte{docOrders, docSessions}, nil
		},
	}
	listerMetas, err := ListCollectionsInfo(t.Context(), lister, "app")
	if err != nil {
		t.Fatalf("ListCollectionsInfo(lister) error = %v", err)
	}
	if len(listerMetas) != 2 || !listerMetas[0].HasPreAndPostImages || listerMetas[1].HasPreAndPostImages {
		t.Errorf("ListCollectionsInfo(lister) = %+v, want orders=true sessions=false", listerMetas)
	}

	// 2. Raw listCollections + getMore fallback path.
	fc := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			switch cmd[0].Key {
			case "listCollections":
				return mustBSON(t, bson.D{{Key: "cursor", Value: bson.D{
					{Key: "id", Value: int64(42)},
					{Key: "firstBatch", Value: bson.A{
						bson.D{
							{Key: "name", Value: "orders"},
							{Key: "type", Value: "collection"},
							{Key: "options", Value: bson.D{
								{Key: "changeStreamPreAndPostImages", Value: bson.D{{Key: "enabled", Value: true}}},
							}},
						},
						bson.D{
							{Key: "name", Value: "sessions"},
							{Key: "type", Value: "collection"},
							{Key: "options", Value: bson.D{
								{Key: "changeStreamPreAndPostImages", Value: bson.D{{Key: "enabled", Value: false}}},
							}},
						},
					}},
				}}}), nil
			case "getMore":
				return mustBSON(t, bson.D{{Key: "cursor", Value: bson.D{
					{Key: "id", Value: int64(0)},
					{Key: "nextBatch", Value: bson.A{
						bson.D{
							{Key: "name", Value: "ledger"},
							{Key: "type", Value: "collection"},
							{Key: "options", Value: bson.D{
								{Key: "changeStreamPreAndPostImages", Value: bson.D{{Key: "enabled", Value: true}}},
							}},
						},
					}},
				}}}), nil
			default:
				return nil, errors.New("unexpected command: " + cmd[0].Key)
			}
		},
	}

	metas, err := ListCollectionsInfo(t.Context(), fc, "app")
	if err != nil {
		t.Fatalf("ListCollectionsInfo() returned unexpected error: %v", err)
	}
	want := map[string]bool{
		"ledger":   true,
		"orders":   true,
		"sessions": false,
	}
	if len(metas) != len(want) {
		t.Fatalf("len(ListCollectionsInfo()) = %d, want %d (%+v)", len(metas), len(want), metas)
	}
	for _, m := range metas {
		if m.HasPreAndPostImages != want[m.Name] {
			t.Errorf("collection %q HasPreAndPostImages = %v, want %v", m.Name, m.HasPreAndPostImages, want[m.Name])
		}
	}
}

func TestCollectOplogWindowSeconds(t *testing.T) {
	t.Parallel()

	makeOplogClient := func(oldestSec, newestSec uint32, useFindFallback bool, called *bool) *fakeMongoClient {
		return &fakeMongoClient{
			runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
				if called != nil {
					*called = true
				}
				if db != "local" || len(cmd) == 0 || cmd[0].Key != "find" || cmd[0].Value != "oplog.rs" {
					return nil, errors.New("unexpected command")
				}
				if useFindFallback {
					return nil, errors.New("CommandNotFound: no such command: 'find'")
				}
				var sawSingleBatch bool
				ts := oldestSec
				for _, kv := range cmd {
					if kv.Key == "singleBatch" && kv.Value == true {
						sawSingleBatch = true
					}
					if kv.Key == "sort" {
						if sortDoc, ok := kv.Value.([]mongoclient.KV); ok && len(sortDoc) == 1 && sortDoc[0].Key == "$natural" && sortDoc[0].Value == -1 {
							ts = newestSec
						}
					}
				}
				if !sawSingleBatch {
					return nil, errors.New("missing singleBatch: true on oplog find")
				}
				return mustBSON(t, bson.D{{Key: "cursor", Value: bson.D{
					{Key: "firstBatch", Value: bson.A{
						bson.D{{Key: "ts", Value: bson.Timestamp{T: ts, I: 1}}},
					}},
				}}}), nil
			},
			findFn: func(db, coll, sortField string, sortDesc bool, limit int64) ([][]byte, error) {
				if db != "local" || coll != "oplog.rs" || sortField != "$natural" || limit != 1 {
					return nil, errors.New("unexpected find args")
				}
				ts := oldestSec
				if sortDesc {
					ts = newestSec
				}
				return [][]byte{
					mustBSON(t, bson.D{{Key: "ts", Value: bson.Timestamp{T: ts, I: 1}}}),
				}, nil
			},
		}
	}

	t.Run("standalone_skipped", func(t *testing.T) {
		called := false
		fc := makeOplogClient(100, 200, false, &called)
		got, warn := collectOplogWindowSeconds(t.Context(), "standalone", fc,
			map[string]mongoclient.Client{"n0": fc},
			map[string]string{"n0": "standalone"}, nil)
		if got != 0 || warn != "" || called {
			t.Errorf("collectOplogWindowSeconds(standalone) = (%d, %q), called=%v; want (0, \"\", false)", got, warn, called)
		}
	})

	t.Run("replicaset_prefers_secondary_over_primary", func(t *testing.T) {
		var primCalled, secCalled bool
		prim := makeOplogClient(1_700_000_000, 1_700_086_400, false, &primCalled)
		sec := makeOplogClient(1_700_000_000, 1_700_086_400, false, &secCalled)
		got, warn := collectOplogWindowSeconds(t.Context(), "replicaset", prim,
			map[string]mongoclient.Client{"rs0-0": prim, "rs0-1": sec},
			map[string]string{"rs0-0": "primary", "rs0-1": "secondary"}, nil)
		if got != 86400 || warn != "" {
			t.Errorf("collectOplogWindowSeconds(replicaset) = (%d, %q), want (86400, \"\")", got, warn)
		}
		if !secCalled || primCalled {
			t.Errorf("secCalled=%v primCalled=%v, want secondary queried and primary shielded", secCalled, primCalled)
		}
	})

	t.Run("sharded_groups_by_shard_prefers_secondary_and_returns_minimum", func(t *testing.T) {
		var s0PrimCalled, s0SecCalled, s1SecCalled bool
		mongos := &fakeMongoClient{
			runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
				t.Errorf("mongos should not be queried for local.oplog.rs")
				return nil, errors.New("mongos has no local.oplog.rs")
			},
		}
		shard0Prim := makeOplogClient(1_700_000_000, 1_700_172_800, false, &s0PrimCalled)
		shard0Sec := makeOplogClient(1_700_000_000, 1_700_172_800, false, &s0SecCalled) // 48h
		shard1Sec := makeOplogClient(1_700_000_000, 1_700_043_200, false, &s1SecCalled) // 12h (tightest bound)
		arb := &fakeMongoClient{}

		got, warn := collectOplogWindowSeconds(t.Context(), "sharded", mongos,
			map[string]mongoclient.Client{
				"mongos-0":    mongos,
				"shard0-prim": shard0Prim,
				"shard0-sec":  shard0Sec,
				"shard1-sec":  shard1Sec,
				"shard1-arb":  arb,
			},
			map[string]string{
				"mongos-0":    "mongos",
				"shard0-prim": "shard-primary",
				"shard0-sec":  "shard-secondary",
				"shard1-sec":  "shard-secondary",
				"shard1-arb":  "arbiter",
			},
			map[string]string{
				"shard0-prim": "shard0",
				"shard0-sec":  "shard0",
				"shard1-sec":  "shard1",
			})
		if got != 43200 || warn != "" {
			t.Errorf("collectOplogWindowSeconds(sharded) = (%d, %q), want (43200, \"\")", got, warn)
		}
		if !s0SecCalled || s0PrimCalled || !s1SecCalled {
			t.Errorf("s0Sec=%v s0Prim=%v s1Sec=%v, want shard secondaries queried and shard0 primary shielded", s0SecCalled, s0PrimCalled, s1SecCalled)
		}
	})

	t.Run("sharded_mongos_only_emits_warning", func(t *testing.T) {
		mongos := &fakeMongoClient{}
		got, warn := collectOplogWindowSeconds(t.Context(), "sharded", mongos,
			map[string]mongoclient.Client{"mongos-0": mongos},
			map[string]string{"mongos-0": "mongos"}, nil)
		if got != 0 || !strings.Contains(warn, "oplog_window_seconds") {
			t.Errorf("collectOplogWindowSeconds(mongos-only) = (%d, %q), want (0, warning)", got, warn)
		}
	})

	t.Run("sharded_partial_shard_failure_warns", func(t *testing.T) {
		shard0 := makeOplogClient(1_700_000_000, 1_700_086_400, false, nil)
		shard1Fail := &fakeMongoClient{
			runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
				return nil, errors.New("Unauthorized")
			},
			findFn: func(db, coll, sortField string, sortDesc bool, limit int64) ([][]byte, error) {
				return nil, errors.New("Unauthorized")
			},
		}
		got, warn := collectOplogWindowSeconds(t.Context(), "sharded", shard0,
			map[string]mongoclient.Client{"s0": shard0, "s1": shard1Fail},
			map[string]string{"s0": "shard-secondary", "s1": "shard-secondary"},
			map[string]string{"s0": "shard0", "s1": "shard1"})
		if got != 86400 || !strings.Contains(warn, "1 of 2") {
			t.Errorf("collectOplogWindowSeconds(partial) = (%d, %q), want (86400, warning mentioning 1 of 2)", got, warn)
		}
	})

	t.Run("legacy_mongo26_findraw_fallback", func(t *testing.T) {
		legacyNode := makeOplogClient(1_700_000_000, 1_700_021_600, true, nil)
		got, warn := collectOplogWindowSeconds(t.Context(), "replicaset", legacyNode,
			map[string]mongoclient.Client{"rs0-0": legacyNode},
			map[string]string{"rs0-0": "primary"}, nil)
		if got != 21600 || warn != "" {
			t.Errorf("collectOplogWindowSeconds(legacy FindRaw) = (%d, %q), want (21600, \"\")", got, warn)
		}
	})

	t.Run("permission_denied_preserves_both_errors", func(t *testing.T) {
		denied := &fakeMongoClient{
			runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
				return nil, errors.New("Unauthorized: find command denied")
			},
			findFn: func(db, coll, sortField string, sortDesc bool, limit int64) ([][]byte, error) {
				return nil, errors.New("Unauthorized: FindRaw denied")
			},
		}
		got, warn := collectOplogWindowSeconds(t.Context(), "replicaset", denied,
			map[string]mongoclient.Client{"rs0-0": denied},
			map[string]string{"rs0-0": "primary"}, nil)
		if got != 0 || !strings.Contains(warn, "find command denied") || !strings.Contains(warn, "FindRaw denied") {
			t.Errorf("collectOplogWindowSeconds(denied) = (%d, %q), want both errors preserved", got, warn)
		}
	})
}

func TestSampleCurrentOpChangeStreamsAndGetClusterParameter(t *testing.T) {
	t.Parallel()

	// MongoDB 6.0+ getClusterParameter response shape (NOT getParameter!).
	mongos := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			if db == "admin" && len(cmd) == 1 && cmd[0].Key == "getClusterParameter" && cmd[0].Value == "changeStreamOptions" {
				return mustBSON(t, bson.D{
					{Key: "clusterParameters", Value: bson.A{
						bson.D{
							{Key: "_id", Value: "changeStreamOptions"},
							{Key: "preAndPostImages", Value: bson.D{
								{Key: "expireAfterSeconds", Value: int64(1800)},
							}},
						},
					}},
					{Key: "ok", Value: 1},
				}), nil
			}
			return nil, errors.New("unexpected command: " + cmd[0].Key)
		},
		aggregateFn: func(db, coll string, pipeline [][]mongoclient.KV) ([][]byte, error) {
			// Single customer Change Stream fanned out across 2 shards sharing lsid.id -> counts as 1 consumer!
			// Second distinct session -> counts as consumer #2!
			// Collector's own idle cursor and config.* cursor -> ignored!
			sessionA := bson.Binary{Subtype: 4, Data: []byte("0123456789abcdef")}
			sessionB := bson.Binary{Subtype: 4, Data: []byte("fedcba9876543210")}
			return [][]byte{
				mustBSON(t, bson.D{
					{Key: "type", Value: "idleCursor"},
					{Key: "shard", Value: "shard0"},
					{Key: "ns", Value: "app.orders"},
					{Key: "lsid", Value: bson.D{{Key: "id", Value: sessionA}}},
					{Key: "cursor", Value: bson.D{
						{Key: "cursorId", Value: int64(101)},
						{Key: "originatingCommand", Value: bson.D{
							{Key: "aggregate", Value: "orders"},
							{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{{Key: "fullDocument", Value: "updateLookup"}}}}}},
						}},
					}},
				}),
				mustBSON(t, bson.D{
					{Key: "type", Value: "idleCursor"},
					{Key: "shard", Value: "shard1"},
					{Key: "ns", Value: "app.orders"},
					{Key: "lsid", Value: bson.D{{Key: "id", Value: sessionA}}},
					{Key: "cursor", Value: bson.D{
						{Key: "cursorId", Value: int64(102)},
						{Key: "originatingCommand", Value: bson.D{
							{Key: "aggregate", Value: "orders"},
							{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{{Key: "fullDocument", Value: "updateLookup"}}}}}},
						}},
					}},
				}),
				mustBSON(t, bson.D{
					{Key: "type", Value: "idleCursor"},
					{Key: "shard", Value: "shard0"},
					{Key: "ns", Value: "app.ledger"},
					{Key: "lsid", Value: bson.D{{Key: "id", Value: sessionB}}},
					{Key: "cursor", Value: bson.D{
						{Key: "cursorId", Value: int64(201)},
						{Key: "originatingCommand", Value: bson.D{
							{Key: "aggregate", Value: "ledger"},
							{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{
								{Key: "fullDocument", Value: "whenAvailable"},
								{Key: "fullDocumentBeforeChange", Value: "required"},
							}}}}},
						}},
					}},
				}),
				// Config namespace internal cursor must be ignored.
				mustBSON(t, bson.D{
					{Key: "type", Value: "idleCursor"},
					{Key: "ns", Value: "config.system.sessions"},
					{Key: "cursor", Value: bson.D{
						{Key: "cursorId", Value: int64(999)},
						{Key: "originatingCommand", Value: bson.D{
							{Key: "aggregate", Value: "system.sessions"},
							{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{}}}}},
						}},
					}},
				}),
				// Collector probe cursor (comment-only self-exclusion) must be ignored.
				mustBSON(t, bson.D{
					{Key: "type", Value: "idleCursor"},
					{Key: "ns", Value: "admin.$cmd.aggregate"},
					{Key: "cursor", Value: bson.D{
						{Key: "cursorId", Value: int64(9001)},
						{Key: "originatingCommand", Value: bson.D{
							{Key: "aggregate", Value: 1},
							{Key: "comment", Value: mongoclient.ProbeBurstComment},
							{Key: "pipeline", Value: bson.A{bson.D{{Key: "$changeStream", Value: bson.D{}}}}},
						}},
					}},
				}),
			}, nil
		},
	}

	exp := collectChangeStreamExpireAfterSeconds(
		t.Context(),
		mongos,
		map[string]mongoclient.Client{"m0": mongos},
		map[string]string{"m0": "mongos"},
	)
	if exp != 1800 {
		t.Errorf("collectChangeStreamExpireAfterSeconds = %d, want 1800", exp)
	}

	csAcc := newChangeStreamUsageAccumulator()
	sampleCurrentOpChangeStreams(
		t.Context(),
		"sharded",
		mongos,
		map[string]mongoclient.Client{"m0": mongos},
		map[string]string{"m0": "mongos"},
		csAcc,
		anonymize.New(false, ""),
	)
	got := csAcc.finalize()
	if got == nil || !got.Detected {
		t.Fatalf("expected detected=true, got %+v", got)
	}
	if got.MaxConcurrentConsumers != 2 {
		t.Errorf("MaxConcurrentConsumers = %d, want 2 (shard0+shard1 for sessionA deduplicated into 1 + sessionB = 2)", got.MaxConcurrentConsumers)
	}
	if !got.UsesUpdateLookup || !got.UsesHistoricalPrePostImages || got.UsesDefaultMode {
		t.Errorf("unexpected mode flags: %+v", got)
	}
	if got.NamespacesObserved != 2 {
		t.Errorf("NamespacesObserved = %d, want 2 (app.orders + app.ledger, excluding config.*)", got.NamespacesObserved)
	}

	// Verify string "off" degrades cleanly to 0.
	offNode := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			return mustBSON(t, bson.D{
				{Key: "clusterParameters", Value: bson.A{
					bson.D{
						{Key: "_id", Value: "changeStreamOptions"},
						{Key: "preAndPostImages", Value: bson.D{
							{Key: "expireAfterSeconds", Value: "off"},
						}},
					},
				}},
				{Key: "ok", Value: 1},
			}), nil
		},
	}
	if gotOff := collectChangeStreamExpireAfterSeconds(t.Context(), offNode, nil, nil); gotOff != 0 {
		t.Errorf("collectChangeStreamExpireAfterSeconds(off) = %d, want 0", gotOff)
	}
}

func TestRun_AnonymizedPrePostImagesDoesNotDoubleHashNamespace(t *testing.T) {
	t.Parallel()

	fc := &fakeMongoClient{
		listDBsFn: func() ([]string, error) { return []string{"secret_db"}, nil },
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			switch cmd[0].Key {
			case "buildInfo":
				return mustBSON(t, bson.D{{Key: "version", Value: "8.0.4"}}), nil
			case "hello":
				return mustBSON(t, bson.D{{Key: "me", Value: "node-0:27017"}, {Key: "isWritablePrimary", Value: true}}), nil
			case "listCollections":
				return mustBSON(t, bson.D{{Key: "cursor", Value: bson.D{
					{Key: "id", Value: int64(0)},
					{Key: "firstBatch", Value: bson.A{
						bson.D{
							{Key: "name", Value: "orders"},
							{Key: "type", Value: "collection"},
							{Key: "options", Value: bson.D{
								{Key: "changeStreamPreAndPostImages", Value: bson.D{{Key: "enabled", Value: true}}},
							}},
						},
					}},
				}}}), nil
			case "serverStatus":
				return mustBSON(t, bson.D{{Key: "uptime", Value: int64(100)}}), nil
			default:
				return nil, errors.New("unsupported")
			}
		},
		aggregateFn: func(db, coll string, pipeline [][]mongoclient.KV) ([][]byte, error) {
			switch pipeline[0][0].Key {
			case "$collStats":
				return [][]byte{mustBSON(t, bson.D{{Key: "storageStats", Value: bson.D{{Key: "count", Value: int64(1)}, {Key: "size", Value: int64(100)}}}})}, nil
			case "$sample":
				return [][]byte{mustBSON(t, bson.D{{Key: "_id", Value: "o1"}})}, nil
			default:
				return nil, errors.New("unsupported")
			}
		},
		listIndexesFn: func(db, coll string) ([][]byte, error) {
			return [][]byte{mustBSON(t, bson.D{{Key: "name", Value: "_id_"}, {Key: "key", Value: bson.D{{Key: "_id", Value: 1}}}})}, nil
		},
		findFn: func(db, coll, sortField string, sortDesc bool, limit int64) ([][]byte, error) {
			if coll == "system.profile" {
				return [][]byte{mustBSON(t, bson.D{
					{Key: "op", Value: "command"},
					{Key: "ns", Value: "secret_db.orders"},
					{Key: "command", Value: bson.D{
						{Key: "aggregate", Value: "orders"},
						{Key: "pipeline", Value: bson.A{
							bson.D{{Key: "$changeStream", Value: bson.D{{Key: "fullDocument", Value: "required"}}}},
						}},
					}},
				})}, nil
			}
			return nil, errors.New("unsupported")
		},
	}

	capture, err := Run(t.Context(), Options{
		URI:                 "mongodb://node-0:27017/secret_db?tls=true",
		Duration:            0,
		EnableChangeStreams: false,
		AnonymizeNames:      true,
		AnonymizeSalt:       "fixed-salt",
		Connector: func(ctx context.Context, opts mongoclient.ConnectOptions) (mongoclient.Client, error) {
			return fc, nil
		},
	})
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if capture.ChangeStreamUsage == nil || !capture.ChangeStreamUsage.Detected {
		t.Fatalf("ChangeStreamUsage = %+v, want Detected=true", capture.ChangeStreamUsage)
	}
	if capture.ChangeStreamUsage.NamespacesObserved != 1 {
		t.Errorf("ChangeStreamUsage.NamespacesObserved = %d, want 1 (no double-hashing)", capture.ChangeStreamUsage.NamespacesObserved)
	}
}
