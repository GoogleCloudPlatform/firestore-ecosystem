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
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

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
