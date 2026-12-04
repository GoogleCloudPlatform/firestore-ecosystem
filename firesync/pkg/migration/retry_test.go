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

package migration

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
)

func TestClassifyError(t *testing.T) {
	log := logger.New()
	r := NewRetryManager(3, 10*time.Millisecond, 100*time.Millisecond, true, 2, true, log)

	// Connection errors (case-insensitive checks)
	connectionCases := []string{
		"socket was unexpectedly closed",
		"Socket was unexpectedly closed",
		"EOF",
		"eof",
		"connection reset by peer",
		"Connection Reset By Peer",
		"broken pipe",
		"Broken Pipe",
		"i/o timeout",
		"I/O Timeout",
		"DeadlineExceeded",
		"Deadline exceeded",
		"deadline exceeded",
		"DEADLINE_EXCEEDED",
		"ShutdownInProgress",
		"shutdowninprogress",
		"shutdown in progress",
		"Shutdown in progress",
		"temporarily unavailable",
		"Temporarily Unavailable",
		"UNAVAILABLE",
		"Unavailable",
		"(Unavailable)",
		"code = Unavailable",
		"service unavailable",
		"ServiceUnavailable",
	}
	for _, msg := range connectionCases {
		if r.ClassifyError(errors.New(msg)) != ErrorTypeConnection {
			t.Errorf("expected ErrorTypeConnection for %q", msg)
		}
	}
	if r.ClassifyError(context.DeadlineExceeded) != ErrorTypeConnection {
		t.Error("expected ErrorTypeConnection for context.DeadlineExceeded")
	}
	if r.ClassifyError(fmt.Errorf("write failed: %w", context.DeadlineExceeded)) != ErrorTypeConnection {
		t.Error("expected ErrorTypeConnection for wrapped context.DeadlineExceeded")
	}

	// Contention errors (case-insensitive checks)
	contentionCases := []string{
		"too much contention",
		"Too much contention on these documents. Please try again.",
		"cross-transaction contention",
		"Cross-Transaction Contention",
		"lock timeout",
		"Lock Timeout",
		"TransientTransactionError",
		"transienttransactionerror",
		"transient transaction error",
		"WriteConflict",
		"write conflict",
		"schema change",
		"Schema Change",
		"request was aborted due to a schema change involving the indexes used in the request. Retry the request to run against the updated schema",
		"OperationFailed: operation was Aborted",
		"operationfailed: aborted",
		"exceeded time limit",
		"Exceeded Time Limit",
		"RESOURCE_EXHAUSTED",
		"ResourceExhausted",
		"resource exhausted",
		"rpc error: code = ResourceExhausted desc = quota exceeded",
	}
	for _, msg := range contentionCases {
		if r.ClassifyError(errors.New(msg)) != ErrorTypeContention {
			t.Errorf("expected ErrorTypeContention for %q", msg)
		}
	}

	// Invalid _id type error (case-insensitive checks)
	invalidIdCases := []string{
		"_id must be an objectId, string, long",
		"_id must be an ObjectId, string, long",
		"_ID MUST BE AN OBJECTID, STRING, LONG",
		"Document IDs of type BSON timestamp are not supported",
		"Document IDs of type timestamp are not supported",
		"Document IDs of type decimal128 are not supported",
		"_id of type array is not supported",
		"_id of type regex is not supported",
		"_id is unsupported",
		"map key in document ID may not begin with '$'",
		`The map key in document ID "__id__" is reserved.`,
		`The string in document ID "__reserved__" is reserved.`,
		`The key path element name "__reserved__" is reserved.`,
		"At most 3 nested array/map values are supported in document IDs",
		"Values of type BSON timestamp are not supported in document IDs",
		"The document ID is larger than 1500 bytes",
		"bulk write exception: write errors: [Document IDs of type BSON timestamp are not supported]",
	}
	for _, msg := range invalidIdCases {
		if r.ClassifyError(errors.New(msg)) != ErrorTypeInvalidIdType {
			t.Errorf("expected ErrorTypeInvalidIdType for %q", msg)
		}
	}

	// Other errors
	if r.ClassifyError(errors.New("some other random database error")) != ErrorTypeOther {
		t.Error("expected ErrorTypeOther")
	}

	// Nil-receiver safety (including invalid _id path where r.logDebugf is called)
	var nilRM *RetryManager
	nilCases := []struct {
		name string
		err  error
		want ErrorType
	}{
		{name: "nil error", err: nil, want: ErrorTypeOther},
		{name: "connection", err: errors.New("UNAVAILABLE"), want: ErrorTypeConnection},
		{name: "contention", err: errors.New("RESOURCE_EXHAUSTED"), want: ErrorTypeContention},
		{name: "invalid _id", err: errors.New("_id must be an objectId, string, long"), want: ErrorTypeInvalidIdType},
		{name: "other", err: errors.New("unclassified error"), want: ErrorTypeOther},
	}
	for _, tc := range nilCases {
		if got := nilRM.ClassifyError(tc.err); got != tc.want {
			t.Errorf("(*RetryManager)(nil).ClassifyError(%s) = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestRetryWithBackoff(t *testing.T) {
	log := logger.New()
	r := NewRetryManager(3, 5*time.Millisecond, 20*time.Millisecond, false, 1, false, log)
	ctx := context.Background()

	// 1. Successful on second attempt
	attempts := 0
	err := r.RetryWithBackoff(ctx, func() error {
		attempts++
		if attempts < 2 {
			return errors.New("temporary connection error")
		}
		return nil
	})

	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if attempts != 2 {
		t.Errorf("expected 2 attempts, got %d", attempts)
	}

	// 2. Exceed max retries
	attempts = 0
	err = r.RetryWithBackoff(ctx, func() error {
		attempts++
		return errors.New("persistent failure")
	})

	if err == nil || err.Error() != "persistent failure" {
		t.Errorf("expected persistent failure error, got %v", err)
	}
	if attempts != 3 {
		t.Errorf("expected 3 attempts, got %d", attempts)
	}

	// 3. Context canceled before retrying
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel() // Cancel immediately

	err = r.RetryWithBackoff(cancelCtx, func() error {
		return errors.New("should not be called multiple times")
	})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("expected context.Canceled error, got %v", err)
	}
}

func TestRetryWithSplit(t *testing.T) {
	log := logger.New()
	r := NewRetryManager(3, 5*time.Millisecond, 20*time.Millisecond, true, 1, true, log)
	ctx := context.Background()

	dt := primitive.DateTime(1700000000000)
	bin := primitive.Binary{Subtype: 4, Data: []byte{1, 2, 3, 4}}

	batch := []interface{}{
		bson.M{"_id": dt, "name": "invalid datetime _id"},
		bson.M{"_id": "valid_str", "name": "valid string _id"},
		bson.M{"_id": float64(1.23), "name": "valid float64 _id"},
		bson.M{"_id": int32(456), "name": "valid int32 _id"},
		bson.M{"_id": true, "name": "valid bool _id"},
		bson.M{"_id": bin, "name": "valid binary _id"},
	}

	// Test _id conversion capability
	err := r.RetryWithSplit(ctx, batch, "test_coll", func(b []interface{}) error {
		for _, doc := range b {
			m := doc.(bson.M)
			id := m["_id"]
			if !isValidIDType(id) {
				return errors.New("_id must be an objectId, string, long")
			}
		}
		return nil
	})

	if err != nil {
		t.Fatalf("expected success after string conversion, got %v", err)
	}

	// Verify documents after conversion
	res := r.convertInvalidIds(batch, nil, "test_coll")

	// Invalid datetime _id should be converted to canonical string
	firstID := res[0].(bson.M)["_id"]
	if firstID != "_converted:datetime:1700000000000" {
		t.Errorf("expected first _id to be converted to _converted:datetime:1700000000000, got %v", firstID)
	}

	// Valid types must NOT be converted to string
	if floatID := res[2].(bson.M)["_id"]; floatID != float64(1.23) {
		t.Errorf("expected float64 _id to remain 1.23, got %T (%v)", floatID, floatID)
	}
	if intID := res[3].(bson.M)["_id"]; intID != int32(456) {
		t.Errorf("expected int32 _id to remain 456, got %T (%v)", intID, intID)
	}
	if boolID := res[4].(bson.M)["_id"]; boolID != true {
		t.Errorf("expected bool _id to remain true, got %T (%v)", boolID, boolID)
	}
	binID, ok := res[5].(bson.M)["_id"].(primitive.Binary)
	if !ok || binID.Subtype != bin.Subtype || !bytes.Equal(binID.Data, bin.Data) {
		t.Errorf("expected binary _id to remain unchanged, got %T (%v)", res[5].(bson.M)["_id"], res[5].(bson.M)["_id"])
	}
}

func TestRetryWithSplit_FirestoreBulkWriteInvalidIDs(t *testing.T) {
	log := logger.New()
	r := NewRetryManager(3, 5*time.Millisecond, 20*time.Millisecond, true, 1, true, log)
	ctx := context.Background()

	dt := primitive.DateTime(1700000000000)
	ts := primitive.Timestamp{T: 1700000001, I: 2}
	dec128, err := primitive.ParseDecimal128("42.50")
	if err != nil {
		t.Fatalf("ParseDecimal128: %v", err)
	}
	arrID := bson.A{int32(1), int32(2)}
	regexID := primitive.Regex{Pattern: "^abc", Options: "i"}
	dollarDocID := bson.D{{Key: "$tenant", Value: "acme"}, {Key: "seq", Value: int32(1)}}
	embeddedID := bson.D{{Key: "tenant", Value: "acme"}, {Key: "seq", Value: int32(1)}}

	batch := []interface{}{
		bson.D{{Key: "_id", Value: "valid_str"}, {Key: "kind", Value: "string"}},
		bson.D{{Key: "_id", Value: true}, {Key: "kind", Value: "bool"}},
		bson.D{{Key: "_id", Value: embeddedID}, {Key: "kind", Value: "embedded_doc"}},
		bson.D{{Key: "_id", Value: dt}, {Key: "kind", Value: "date"}},
		bson.D{{Key: "_id", Value: ts}, {Key: "kind", Value: "timestamp"}},
		bson.D{{Key: "_id", Value: dec128}, {Key: "kind", Value: "decimal128"}},
		bson.D{{Key: "_id", Value: arrID}, {Key: "kind", Value: "array"}},
		bson.D{{Key: "_id", Value: regexID}, {Key: "kind", Value: "regex"}},
		bson.D{{Key: "_id", Value: dollarDocID}, {Key: "kind", Value: "dollar_doc"}},
	}

	insertedKeys := make(map[string]int)
	calls := 0
	err = r.RetryWithSplit(ctx, batch, "coll_mixed_bson_ids", func(b []interface{}) error {
		calls++
		var writeErrs []mongo.BulkWriteError
		for i, rawDoc := range b {
			id := extractDocID(rawDoc)
			switch val := id.(type) {
			case primitive.DateTime:
				writeErrs = append(writeErrs, mongo.BulkWriteError{
					WriteError: mongo.WriteError{
						Index:   i,
						Code:    2,
						Message: "Document IDs of type timestamp are not supported",
					},
				})
			case primitive.Timestamp:
				writeErrs = append(writeErrs, mongo.BulkWriteError{
					WriteError: mongo.WriteError{
						Index:   i,
						Code:    2,
						Message: "Document IDs of type BSON timestamp are not supported",
					},
				})
			case primitive.Decimal128:
				writeErrs = append(writeErrs, mongo.BulkWriteError{
					WriteError: mongo.WriteError{
						Index:   i,
						Code:    2,
						Message: "Document IDs of type decimal128 are not supported",
					},
				})
			case bson.A:
				writeErrs = append(writeErrs, mongo.BulkWriteError{
					WriteError: mongo.WriteError{
						Index:   i,
						Code:    2,
						Message: "_id of type array is not supported",
					},
				})
			case primitive.Regex:
				writeErrs = append(writeErrs, mongo.BulkWriteError{
					WriteError: mongo.WriteError{
						Index:   i,
						Code:    2,
						Message: "_id of type regex is not supported",
					},
				})
			case bson.D:
				if len(val) > 0 && val[0].Key == "$tenant" {
					writeErrs = append(writeErrs, mongo.BulkWriteError{
						WriteError: mongo.WriteError{
							Index:   i,
							Code:    2,
							Message: "map key in document ID may not begin with '$'",
						},
					})
					continue
				}
				insertedKeys[toComparableIDKey(id)]++
			default:
				// Native string and boolean _ids succeed directly in Firestore.
				insertedKeys[toComparableIDKey(id)]++
			}
		}
		if len(writeErrs) > 0 {
			// Include a synthetic negative index to verify bounds-guarded index extraction.
			writeErrs = append(writeErrs, mongo.BulkWriteError{
				WriteError: mongo.WriteError{Index: -1, Code: 2, Message: "_id is unsupported"},
			})
			return mongo.BulkWriteException{WriteErrors: writeErrs}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("RetryWithSplit() error = %v, want nil", err)
	}
	if calls != 2 {
		t.Fatalf("processBatch calls = %d, want 2", calls)
	}
	if len(insertedKeys) != 9 {
		t.Fatalf("inserted unique document count = %d, want 9 (%v)", len(insertedKeys), insertedKeys)
	}
	for _, wantID := range []any{
		"valid_str",
		true,
		embeddedID,
		"_converted:datetime:1700000000000",
		"_converted:timestamp:1700000001_2",
		"_converted:decimal128:42.50",
		"_converted:array:[1,2]",
		serializeIDDeterministically(regexID),
		`_converted:document:{"$tenant":"acme","seq":1}`,
	} {
		key := toComparableIDKey(wantID)
		if count := insertedKeys[key]; count != 1 {
			t.Errorf("inserted count for _id %v = %d, want 1", wantID, count)
		}
	}
}

func TestRetryWithSplit_InvalidIDFailFastWithoutBackoff(t *testing.T) {
	log := logger.New()
	ctx := context.Background()

	t.Run("ConvertInvalidIdsDisabled", func(t *testing.T) {
		r := NewRetryManager(4, 50*time.Millisecond, 200*time.Millisecond, true, 1, false, log)
		calls := 0
		err := r.RetryWithSplit(ctx, []interface{}{
			bson.D{{Key: "_id", Value: primitive.DateTime(1700000000000)}},
		}, "coll_disabled", func(_ []interface{}) error {
			calls++
			return mongo.BulkWriteException{
				WriteErrors: []mongo.BulkWriteError{{
					WriteError: mongo.WriteError{
						Index:   0,
						Code:    2,
						Message: "Document IDs of type timestamp are not supported",
					},
				}},
			}
		})
		if err == nil {
			t.Fatal("RetryWithSplit() succeeded with ConvertInvalidIds=false, want error")
		}
		if calls != 1 {
			t.Fatalf("processBatch calls = %d, want 1 (must fail fast without backoff)", calls)
		}
	})

	t.Run("UnconvertibleReservedTopLevelString", func(t *testing.T) {
		r := NewRetryManager(4, 50*time.Millisecond, 200*time.Millisecond, true, 1, true, log)
		calls := 0
		err := r.RetryWithSplit(ctx, []interface{}{
			bson.D{{Key: "_id", Value: "__reserved__"}},
		}, "coll_reserved_str", func(_ []interface{}) error {
			calls++
			return mongo.BulkWriteException{
				WriteErrors: []mongo.BulkWriteError{{
					WriteError: mongo.WriteError{
						Index:   0,
						Code:    2,
						Message: `The key path element name "__reserved__" is reserved.`,
					},
				}},
			}
		})
		if err == nil {
			t.Fatal("RetryWithSplit() succeeded on unconvertible reserved string _id, want error")
		}
		if calls != 1 {
			t.Fatalf("processBatch calls = %d, want 1 (must fail fast when convertedCount == 0)", calls)
		}
	})
}

func TestBuildUpsertWriteModelsAndRetryIndexAlignment(t *testing.T) {
	t.Run("MissingIDFailsImmediatelyInsteadOfShiftingIndices", func(t *testing.T) {
		batch := []interface{}{
			bson.D{{Key: "_id", Value: "ok_0"}},
			bson.D{{Key: "name", Value: "missing_id"}},
			bson.D{{Key: "_id", Value: primitive.DateTime(1700000000000)}},
		}
		_, err := buildUpsertWriteModels(batch)
		if err == nil {
			t.Fatal("buildUpsertWriteModels() succeeded on document missing _id, want error")
		}
	})

	t.Run("UpsertModePreservesOneToOneIndexAlignmentWithNullAndMapDocs", func(t *testing.T) {
		log := logger.New()
		r := NewRetryManager(3, 5*time.Millisecond, 20*time.Millisecond, true, 1, true, log)

		dt := primitive.DateTime(1700000000000)
		validComposite := bson.D{{Key: "tenant", Value: "acme"}, {Key: "seq", Value: int32(7)}}
		batch := []interface{}{
			bson.D{{Key: "_id", Value: nil}, {Key: "kind", Value: "null_id"}},
			bson.D{{Key: "_id", Value: "keep_me"}, {Key: "kind", Value: "string"}},
			map[string]interface{}{"_id": dt, "kind": "map_date"},
			bson.D{{Key: "_id", Value: validComposite}, {Key: "kind", Value: "composite"}},
		}

		upserted := make(map[string]int)
		calls := 0
		err := r.RetryWithSplit(context.Background(), batch, "coll_upsert", func(b []interface{}) error {
			calls++
			models, err := buildUpsertWriteModels(b)
			if err != nil {
				return err
			}
			if len(models) != len(b) {
				t.Fatalf("len(models) = %d, want len(batch) = %d", len(models), len(b))
			}

			var writeErrs []mongo.BulkWriteError
			for idx, doc := range b {
				id, hasID := lookupDocID(doc)
				if !hasID {
					t.Fatalf("unexpected missing _id at index %d", idx)
				}
				switch id.(type) {
				case nil:
					writeErrs = append(writeErrs, mongo.BulkWriteError{
						WriteError: mongo.WriteError{
							Index:   idx,
							Code:    2,
							Message: "Document IDs of type null are not supported",
						},
					})
				case primitive.DateTime:
					writeErrs = append(writeErrs, mongo.BulkWriteError{
						WriteError: mongo.WriteError{
							Index:   idx,
							Code:    2,
							Message: "Document IDs of type timestamp are not supported",
						},
					})
				default:
					upserted[toComparableIDKey(id)]++
				}
			}
			if len(writeErrs) > 0 {
				return mongo.BulkWriteException{WriteErrors: writeErrs}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("RetryWithSplit(upsert) error = %v, want nil", err)
		}
		if calls != 2 {
			t.Fatalf("upsert calls = %d, want 2", calls)
		}
		for _, wantID := range []any{
			"_converted:null",
			"keep_me",
			"_converted:datetime:1700000000000",
			validComposite,
		} {
			if got := upserted[toComparableIDKey(wantID)]; got != 1 {
				t.Errorf("upserted count for %v = %d, want 1", wantID, got)
			}
		}
	})
}

func TestRetryWithSplit_MixedContentionAndInvalidIDBulkWrite(t *testing.T) {
	// Also exercises nil Logger safety and enableBatchSplitting=false (the default config).
	r := &RetryManager{
		MaxRetries:        3,
		BaseDelay:         5 * time.Millisecond,
		MaxDelay:          20 * time.Millisecond,
		EnableBatchSplit:  false,
		MinBatchSize:      10,
		ConvertInvalidIds: true,
		Logger:            nil,
	}

	ts := primitive.Timestamp{T: 1700000009, I: 1}
	batch := []interface{}{
		bson.D{{Key: "_id", Value: "contended_doc"}},
		bson.D{{Key: "_id", Value: "already_inserted_doc"}},
		bson.D{{Key: "_id", Value: ts}},
	}

	inserted := make(map[string]int)
	contendedAttempts := 0
	calls := 0
	err := r.RetryWithSplit(context.Background(), batch, "mixed_err_coll", func(b []interface{}) error {
		calls++
		var writeErrs []mongo.BulkWriteError
		for idx, doc := range b {
			id := extractDocID(doc)
			switch id {
			case "contended_doc":
				contendedAttempts++
				if contendedAttempts == 1 {
					writeErrs = append(writeErrs, mongo.BulkWriteError{
						WriteError: mongo.WriteError{
							Index:   idx,
							Code:    10,
							Message: "Too much contention on these documents. Please try again.",
						},
					})
					continue
				}
				inserted[toComparableIDKey(id)]++
			case ts:
				writeErrs = append(writeErrs, mongo.BulkWriteError{
					WriteError: mongo.WriteError{
						Index:   idx,
						Code:    2,
						Message: "Document IDs of type BSON timestamp are not supported",
					},
				})
			default:
				inserted[toComparableIDKey(id)]++
			}
		}
		if len(writeErrs) > 0 {
			return mongo.BulkWriteException{WriteErrors: writeErrs}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("RetryWithSplit(mixed contention + invalid _id) error = %v, want nil", err)
	}
	if calls != 2 {
		t.Fatalf("processBatch calls = %d, want 2", calls)
	}
	for _, wantID := range []any{
		"contended_doc",
		"already_inserted_doc",
		"_converted:timestamp:1700000009_1",
	} {
		if got := inserted[toComparableIDKey(wantID)]; got != 1 {
			t.Errorf("inserted count for %v = %d, want 1 (must not re-insert succeeded docs)", wantID, got)
		}
	}
}

func TestRetryManager_NilLoggerSafeAcrossRetryPaths(t *testing.T) {
	r := &RetryManager{
		MaxRetries:        2,
		BaseDelay:         1 * time.Millisecond,
		MaxDelay:          5 * time.Millisecond,
		EnableBatchSplit:  true,
		MinBatchSize:      1,
		ConvertInvalidIds: true,
		Logger:            nil,
	}

	// 1. RetryWithBackoff generic retry path with nil Logger.
	backoffAttempts := 0
	if err := r.RetryWithBackoff(context.Background(), func() error {
		backoffAttempts++
		if backoffAttempts == 1 {
			return errors.New("transient error")
		}
		return nil
	}); err != nil {
		t.Fatalf("RetryWithBackoff(nil logger) error = %v, want nil", err)
	}

	// 2. RetryWithSplit contention batch-split path with nil Logger.
	splitBatch := []interface{}{bson.D{{Key: "_id", Value: "a"}}, bson.D{{Key: "_id", Value: "b"}}}
	if err := r.RetryWithSplit(context.Background(), splitBatch, "nil_log_split", func(b []interface{}) error {
		if len(b) > 1 {
			return errors.New("Too much contention")
		}
		return nil
	}); err != nil {
		t.Fatalf("RetryWithSplit(contention split, nil logger) error = %v, want nil", err)
	}

	// 3. RetryWithSplit duplicate-key path with nil Logger.
	dupAttempts := 0
	if err := r.RetryWithSplit(context.Background(), splitBatch, "nil_log_dup", func(b []interface{}) error {
		dupAttempts++
		if dupAttempts == 1 {
			return mongo.BulkWriteException{
				WriteErrors: []mongo.BulkWriteError{{
					WriteError: mongo.WriteError{Index: 0, Code: 11000, Message: "E11000 duplicate key"},
				}},
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("RetryWithSplit(duplicate key, nil logger) error = %v, want nil", err)
	}
}
