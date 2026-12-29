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

package mongotest_test

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/mongotest"
	"github.com/google/go-cmp/cmp"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/event"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

func TestEvalIDFilter_StrictOperatorsAndNaN(t *testing.T) {
	t.Run("exists_false_returns_false", func(t *testing.T) {
		ok, err := mongotest.EvalIDFilter(int64(5), bson.D{{Key: "_id", Value: bson.D{{Key: "$exists", Value: false}}}})
		if err != nil || ok {
			t.Errorf("EvalIDFilter($exists: false) = (%v, %v), want (false, nil)", ok, err)
		}
	})

	t.Run("nan_bound_does_not_match_finite_value", func(t *testing.T) {
		ok, err := mongotest.EvalIDFilter(int64(5), bson.D{{Key: "_id", Value: bson.D{{Key: "$gte", Value: math.NaN()}}}})
		if err != nil || ok {
			t.Errorf("EvalIDFilter(5 >= NaN) = (%v, %v), want (false, nil)", ok, err)
		}
	})

	t.Run("or_filter_matches_selected_branch", func(t *testing.T) {
		orFilter := bson.D{{Key: "$or", Value: bson.A{
			bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: "string"}}}},
			bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: "number"}, {Key: "$gte", Value: int64(10)}}}},
		}}}
		if ok, err := mongotest.EvalIDFilter(int64(5), orFilter); err != nil || ok {
			t.Errorf("EvalIDFilter(5 in $or) = (%v, %v), want (false, nil)", ok, err)
		}
		if ok, err := mongotest.EvalIDFilter(int64(15), orFilter); err != nil || !ok {
			t.Errorf("EvalIDFilter(15 in $or) = (%v, %v), want (true, nil)", ok, err)
		}
	})

	t.Run("unsupported_operator_and_key_return_errors", func(t *testing.T) {
		if _, err := mongotest.EvalIDFilter(int64(5), bson.D{{Key: "_id", Value: bson.D{{Key: "$mod", Value: bson.A{2, 0}}}}}); err == nil {
			t.Error("EvalIDFilter($mod) error = nil, want unsupported operator error")
		}
		if _, err := mongotest.EvalIDFilter(int64(5), bson.D{{Key: "otherField", Value: 1}}); err == nil {
			t.Error("EvalIDFilter(otherField) error = nil, want unsupported key error")
		}
	})
}

func TestBTreeClient_CountDocumentsAndMonitoring(t *testing.T) {
	store := mongotest.NewBTreeCollection([]any{int64(1), int64(2), "a", "b", "c", true}, false, false)
	var started []string
	client := mongotest.NewBTreeClient(t, store, func(cse *event.CommandStartedEvent) {
		started = append(started, cse.CommandName)
	})
	coll := client.Database("firesync_test").Collection("count_docs")

	strCount, err := coll.CountDocuments(t.Context(), bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: "string"}}}})
	if err != nil || strCount != 3 {
		t.Fatalf("CountDocuments(string) = %d (err=%v), want 3", strCount, err)
	}
	limitedCount, err := coll.CountDocuments(t.Context(), bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: "string"}}}}, options.Count().SetLimit(2))
	if err != nil || limitedCount != 2 {
		t.Fatalf("CountDocuments(string, limit=2) = %d (err=%v), want 2", limitedCount, err)
	}
	zeroCount, err := coll.CountDocuments(t.Context(), bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: "date"}}}})
	if err != nil || zeroCount != 0 {
		t.Fatalf("CountDocuments(date) = %d (err=%v), want 0", zeroCount, err)
	}
	if len(started) != 3 {
		t.Errorf("recorded started events = %v, want 3 aggregate commands", started)
	}

	rawZeroLimit, err := bson.Marshal(bson.D{
		{Key: "aggregate", Value: "count_docs"},
		{Key: "pipeline", Value: bson.A{
			bson.D{{Key: "$limit", Value: int64(0)}},
			bson.D{{Key: "$group", Value: bson.D{{Key: "_id", Value: int32(1)}, {Key: "n", Value: bson.D{{Key: "$sum", Value: int32(1)}}}}}},
		}},
	})
	if err != nil {
		t.Fatalf("bson.Marshal(zero-limit pipeline) failed: %v", err)
	}
	reply := store.Respond("firesync_test", "aggregate", rawZeroLimit)
	rawReply, err := bson.Marshal(reply)
	if err != nil {
		t.Fatalf("bson.Marshal(reply) failed: %v", err)
	}
	var batch []bson.D
	if err := bson.Raw(rawReply).Lookup("cursor", "firstBatch").Unmarshal(&batch); err != nil {
		t.Fatalf("unmarshal firstBatch failed: %v", err)
	}
	if len(batch) != 0 {
		t.Errorf("Respond($limit: 0) firstBatch = %v, want empty batch", batch)
	}
}

func TestDeployment_OpMsgDispatchAndScanCursor(t *testing.T) {
	t.Run("dispatches_insert_document_sequence_and_onSucceeded", func(t *testing.T) {
		var sawDocSeqLen atomic.Int64
		var succeededCount atomic.Int64
		coll := mongotest.NewCollection(t, "testdb", "items", func(_ context.Context, cmdName string, _ bson.Raw, docSeqLen int) bson.D {
			if cmdName == "insert" {
				sawDocSeqLen.Store(int64(docSeqLen))
				return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(docSeqLen)}}
			}
			return bson.D{{Key: "ok", Value: 1}}
		}, mongotest.WithOnSucceeded(func(_ context.Context, cse *event.CommandSucceededEvent) {
			if cse.CommandName == "insert" {
				succeededCount.Add(1)
			}
		}))

		if _, err := coll.InsertMany(t.Context(), []any{bson.D{{Key: "_id", Value: "a"}}, bson.D{{Key: "_id", Value: "b"}}}); err != nil {
			t.Fatalf("InsertMany() failed: %v", err)
		}
		if got := sawDocSeqLen.Load(); got != 2 {
			t.Errorf("docSeqLen = %d, want 2", got)
		}
		if got := succeededCount.Load(); got != 1 {
			t.Errorf("succeededCount = %d, want 1", got)
		}
	})

	t.Run("with_scan_cursor_streams_matching_ids_and_supports_getMore_failure", func(t *testing.T) {
		coll := mongotest.NewCollection(t, "testdb", "scan", nil, mongotest.WithScanCursor([]any{"a", "b", "c"}, false, nil))
		cur, err := coll.Find(t.Context(), bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: "string"}, {Key: "$gte", Value: "b"}}}})
		if err != nil {
			t.Fatalf("Find() failed: %v", err)
		}
		var docs []bson.M
		if err := cur.All(t.Context(), &docs); err != nil {
			t.Fatalf("cur.All() failed: %v", err)
		}
		if len(docs) != 2 || docs[0]["_id"] != "b" || docs[1]["_id"] != "c" {
			t.Errorf("scanned docs = %v, want [_id=b, _id=c]", docs)
		}

		var getMoreCalls atomic.Int64
		failColl := mongotest.NewCollection(t, "testdb", "scan_fail", nil, mongotest.WithScanCursor([]any{"x"}, true, func() {
			getMoreCalls.Add(1)
		}))
		failCur, err := failColl.Find(t.Context(), bson.D{})
		if err != nil {
			t.Fatalf("Find(failGetMore) failed: %v", err)
		}
		var dummy []bson.M
		if err := failCur.All(t.Context(), &dummy); err == nil {
			t.Fatal("cur.All(failGetMore) error = nil, want CursorNotFound error")
		}
		if getMoreCalls.Load() != 1 {
			t.Errorf("getMoreCalls = %d, want 1", getMoreCalls.Load())
		}
	})

	t.Run("concurrent_commands_are_race_free", func(t *testing.T) {
		var calls atomic.Int64
		coll := mongotest.NewCollection(t, "testdb", "concurrent", func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
			n := calls.Add(1)
			if cmdName == "count" {
				return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: n}}
			}
			return bson.D{{Key: "ok", Value: 1}}
		})

		const workers = 8
		var wg sync.WaitGroup
		errCh := make(chan error, workers)
		for range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if _, err := coll.EstimatedDocumentCount(t.Context()); err != nil {
					errCh <- err
				}
			}()
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Errorf("concurrent EstimatedDocumentCount() error = %v", err)
		}
		if got := calls.Load(); got != workers {
			t.Errorf("concurrent handler calls = %d, want %d", got, workers)
		}
	})

	t.Run("nil_reply_and_canceled_context_return_errors", func(t *testing.T) {
		eofColl := mongotest.NewCollection(t, "testdb", "eof", func(_ context.Context, _ string, _ bson.Raw, _ int) bson.D {
			return nil
		})
		if _, err := eofColl.EstimatedDocumentCount(t.Context()); err == nil {
			t.Error("EstimatedDocumentCount(nil reply) error = nil, want connection error")
		}

		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		okColl := mongotest.NewCollection(t, "testdb", "canceled", func(_ context.Context, _ string, _ bson.Raw, _ int) bson.D {
			return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int64(1)}}
		})
		if _, err := okColl.EstimatedDocumentCount(ctx); !errors.Is(err, context.Canceled) {
			t.Errorf("EstimatedDocumentCount(canceled ctx) error = %v, want context.Canceled", err)
		}
	})
}

func TestQueueDeployment_FIFOOrdering(t *testing.T) {
	deployment := mongotest.NewQueueDeployment()
	deployment.EnqueueResponse(bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int64(42)}})
	deployment.EnqueueResponse(bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int64(99)}})

	clientOpts := options.Client()
	clientOpts.Deployment = deployment
	client, err := mongo.Connect(t.Context(), clientOpts)
	if err != nil {
		t.Fatalf("mongo.Connect(QueueDeployment) failed: %v", err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })

	coll := client.Database("qdb").Collection("items")
	first, err := coll.EstimatedDocumentCount(t.Context())
	if err != nil || first != 42 {
		t.Fatalf("first EstimatedDocumentCount() = (%d, %v), want (42, nil)", first, err)
	}
	second, err := coll.EstimatedDocumentCount(t.Context())
	if err != nil || second != 99 {
		t.Fatalf("second EstimatedDocumentCount() = (%d, %v), want (99, nil)", second, err)
	}
	if _, err := coll.EstimatedDocumentCount(t.Context()); err == nil {
		t.Error("third EstimatedDocumentCount() on exhausted QueueDeployment error = nil, want error")
	}
}

func TestReplyHelpers(t *testing.T) {
	t.Run("sanitize_started_command_strips_volatile_fields", func(t *testing.T) {
		raw, err := bson.Marshal(bson.D{
			{Key: "find", Value: "orders"},
			{Key: "lsid", Value: bson.D{{Key: "id", Value: "session-1"}}},
			{Key: "$db", Value: "src"},
			{Key: "$clusterTime", Value: bson.D{}},
			{Key: "$readPreference", Value: bson.D{{Key: "mode", Value: "primary"}}},
			{Key: "txnNumber", Value: int64(1)},
			{Key: "limit", Value: int32(1)},
		})
		if err != nil {
			t.Fatalf("bson.Marshal failed: %v", err)
		}
		got := mongotest.SanitizeStartedCommand(raw)
		want := bson.D{{Key: "find", Value: "orders"}, {Key: "limit", Value: int32(1)}}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("SanitizeStartedCommand() mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("is_midpoint_probe_filter", func(t *testing.T) {
		if mongotest.IsMidpointProbeFilter(bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: "objectId"}}}}) {
			t.Error("type-only filter reported as midpoint probe, want false")
		}
		if !mongotest.IsMidpointProbeFilter(bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: "objectId"}, {Key: "$lt", Value: "z"}}}}) {
			t.Error("range filter reported as non-midpoint probe, want true")
		}
	})

	t.Run("get_bson_value_and_must_make_oid", func(t *testing.T) {
		oid := mongotest.MustMakeOID(t, 0x60000001, "1122334455", 0x000007)
		if oid.Hex() != "600000011122334455000007" {
			t.Errorf("MustMakeOID() = %s, want 600000011122334455000007", oid.Hex())
		}

		filter := bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: "objectId"}, {Key: "$gte", Value: oid}}}}
		got, err := mongotest.GetBSONValue(filter, "_id", "$gte")
		if err != nil || got != oid {
			t.Errorf("GetBSONValue(_id, $gte) = (%v, %v), want (%s, nil)", got, err, oid.Hex())
		}
		if _, err := mongotest.GetBSONValue(filter, "_id", "$lt"); err == nil {
			t.Error("GetBSONValue(missing op) error = nil, want error")
		}
		if _, err := mongotest.GetBSONValue(filter, "missing", "$gte"); err == nil {
			t.Error("GetBSONValue(missing key) error = nil, want error")
		}
		if _, err := mongotest.GetBSONValue(bson.D{{Key: "_id", Value: "scalar"}}, "_id", "$gte"); err == nil {
			t.Error("GetBSONValue(non-bson.D) error = nil, want error")
		}
	})
}
