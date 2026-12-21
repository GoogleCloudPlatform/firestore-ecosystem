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
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func TestDLQWriterInitialCountIsZero(t *testing.T) {
	writer := mustNewDLQWriter(t, filepath.Join(t.TempDir(), "test_dlq.jsonl"), logger.New())

	if writer.Count() != 0 {
		t.Errorf("expected initial count to be 0, got %d", writer.Count())
	}
}

func TestDLQWriterIncrementsCountOnWrite(t *testing.T) {
	writer := mustNewDLQWriter(t, filepath.Join(t.TempDir(), "test_dlq.jsonl"), logger.New())

	if err := writer.WriteFailed("source_db", "col_1", "doc_id_123", errors.New("timeout"), "initial", "insert", nil, time.Time{}); err != nil {
		t.Fatalf("WriteFailed() #1 error = %v, want nil", err)
	}
	if err := writer.WriteFailed("source_db", "col_1", "doc_id_456", errors.New("dup key"), "incremental", "replace", nil, time.Now()); err != nil {
		t.Fatalf("WriteFailed() #2 error = %v, want nil", err)
	}

	if writer.Count() != 2 {
		t.Errorf("expected count to be 2, got %d", writer.Count())
	}
}

func TestDLQWriterWritesJSONLRecordsToDisk(t *testing.T) {
	dlqFilePath := filepath.Join(t.TempDir(), "test_dlq.jsonl")
	writer := mustNewDLQWriter(t, dlqFilePath, logger.New())

	testTime := time.Date(2026, 5, 20, 21, 0, 0, 0, time.UTC)
	err1 := errors.New("connection timed out")
	if err := writer.WriteFailed("source_db", "col_1", "doc_id_123", err1, "initial", "insert", map[string]interface{}{"name": "value"}, time.Time{}); err != nil {
		t.Fatalf("WriteFailed() #1 error = %v, want nil", err)
	}

	err2 := errors.New("duplicate key error")
	if err := writer.WriteFailed("source_db", "col_1", "doc_id_456", err2, "incremental", "replace", map[string]interface{}{"name": "value2"}, testTime); err != nil {
		t.Fatalf("WriteFailed() #2 error = %v, want nil", err)
	}

	writer.Close()

	file, err := os.Open(dlqFilePath)
	if err != nil {
		t.Fatalf("failed to open DLQ file for verification: %v", err)
	}
	defer file.Close()

	var records []DLQRecord
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.Contains(line, "dlqVersion") {
			continue
		}
		var record DLQRecord
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("failed to parse DLQ line: %v", err)
		}
		records = append(records, record)
	}

	if len(records) != 2 {
		t.Fatalf("expected 2 records on disk, got %d", len(records))
	}

	// Verify record 1
	r1 := records[0]
	if r1.SourceDB != "source_db" || r1.SourceCollection != "col_1" || r1.DocumentID != "doc_id_123" {
		t.Errorf("invalid record 1 metadata: %+v", r1)
	}
	if r1.Error != "connection timed out" || r1.Phase != "initial" || r1.OpType != "insert" {
		t.Errorf("invalid record 1 error/phase: %+v", r1)
	}

	// Verify record 2
	r2 := records[1]
	if r2.SourceDB != "source_db" || r2.SourceCollection != "col_1" || r2.DocumentID != "doc_id_456" {
		t.Errorf("invalid record 2 metadata: %+v", r2)
	}
	if r2.Error != "duplicate key error" || r2.Phase != "incremental" || r2.OpType != "replace" {
		t.Errorf("invalid record 2 error/phase: %+v", r2)
	}
	if r2.EventTime != testTime.Format(time.RFC3339) {
		t.Errorf("expected EventTime %s, got %s", testTime.Format(time.RFC3339), r2.EventTime)
	}
}

func TestDLQWriterConcurrency(t *testing.T) {
	writer := mustNewDLQWriter(t, filepath.Join(t.TempDir(), "concurrency_dlq.jsonl"), logger.New())

	var wg sync.WaitGroup
	numGoroutines := 10
	writesPerGoroutine := 50

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for j := 0; j < writesPerGoroutine; j++ {
				if err := writer.WriteFailed(
					"db",
					"col",
					j,
					errors.New("concurrent error"),
					"initial",
					"insert",
					nil,
					time.Time{},
				); err != nil {
					t.Errorf("worker %d iter %d WriteFailed() error = %v, want nil", workerID, j, err)
				}
			}
		}(i)
	}

	wg.Wait()

	expectedCount := int64(numGoroutines * writesPerGoroutine)
	if writer.Count() != expectedCount {
		t.Errorf("expected count to be %d, got %d", expectedCount, writer.Count())
	}
}

func TestNopDLQWriter(t *testing.T) {
	nop := &NopDLQWriter{}
	if err := nop.WriteFailed("db", "col", "id", errors.New("test"), "initial", "insert", nil, time.Time{}); err != nil {
		t.Errorf("NopDLQWriter.WriteFailed() error = %v, want nil", err)
	}
	if err := nop.WriteResolved("db", "col", "id", "initial", time.Time{}); err != nil {
		t.Errorf("NopDLQWriter.WriteResolved() error = %v, want nil", err)
	}

	if nop.Count() != 0 {
		t.Errorf("expected NopDLQWriter count to always be 0")
	}

	// Should not panic
	nop.Close()
}

// TestDLQWriterWriteFailedAfterClose verifies post-close thread-safety and panic prevention.
// When DLQWriter is closed, the underlying file resource is set to nil. Concurrently invoking
// Close, WriteFailed, and WriteResolved from multiple goroutines must return ErrDLQWriterClosed
// without panicking or incrementing Count.
func TestDLQWriterWriteFailedAfterClose(t *testing.T) {
	writer := mustNewDLQWriter(t, filepath.Join(t.TempDir(), "closed_dlq.jsonl"), newDiscardLogger())

	// Close the writer immediately to set w.file = nil.
	writer.Close()

	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range 10 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			writer.Close()
			if err := writer.WriteFailed("db", "col", id, errors.New("write after close"), "incremental", "insert", nil, time.Time{}); !errors.Is(err, ErrDLQWriterClosed) {
				t.Errorf("WriteFailed() after Close() error = %v, want errors.Is(_, ErrDLQWriterClosed)", err)
			}
			if err := writer.WriteResolved("db", "col", id, "incremental", time.Time{}); !errors.Is(err, ErrDLQWriterClosed) {
				t.Errorf("WriteResolved() after Close() error = %v, want errors.Is(_, ErrDLQWriterClosed)", err)
			}
		}(i)
	}
	close(start)
	wg.Wait()

	if writer.Count() != 0 {
		t.Errorf("Count() = %d, want 0", writer.Count())
	}
}

// TestDLQWriterFiltersContextCanceled verifies that DLQWriter.WriteFailed ignores context cancellation errors.
func TestDLQWriterFiltersContextCanceled(t *testing.T) {
	writer := mustNewDLQWriter(t, filepath.Join(t.TempDir(), "canceled_dlq.jsonl"), logger.New())

	// 1. Write standard errors (should increment count)
	if err := writer.WriteFailed("db", "col", "id1", errors.New("some standard error"), "initial", "insert", nil, time.Time{}); err != nil {
		t.Fatalf("WriteFailed(id1) error = %v, want nil", err)
	}

	// 2. Write context.Canceled error (should be ignored)
	if err := writer.WriteFailed("db", "col", "id2", context.Canceled, "initial", "insert", nil, time.Time{}); err != nil {
		t.Fatalf("WriteFailed(id2) error = %v, want nil", err)
	}

	// 3. Write custom string error containing "context canceled" (should be ignored)
	if err := writer.WriteFailed("db", "col", "id3", errors.New("context canceled"), "initial", "insert", nil, time.Time{}); err != nil {
		t.Fatalf("WriteFailed(id3) error = %v, want nil", err)
	}
	if err := writer.WriteFailed("db", "col", "id4", errors.New("wrapped error: context canceled"), "initial", "insert", nil, time.Time{}); err != nil {
		t.Fatalf("WriteFailed(id4) error = %v, want nil", err)
	}

	if writer.Count() != 1 {
		t.Errorf("expected count to be 1, got %d", writer.Count())
	}
}

// TestDLQWriterBSONTypesExtendedJSON verifies that DLQWriter handles special BSON types
// (like ObjectID, DateTime, Binary, NaN, and Infinity) using Relaxed Extended JSON
// without any serialization failures or precision/data loss.
func TestDLQWriterBSONTypesExtendedJSON(t *testing.T) {
	dlqFilePath := filepath.Join(t.TempDir(), "bson_types_dlq.jsonl")
	writer := mustNewDLQWriter(t, dlqFilePath, logger.New())

	docID := primitive.NewObjectID()
	testTime := time.Date(2026, 5, 20, 21, 0, 0, 0, time.UTC)
	binaryData := primitive.Binary{Subtype: 0x00, Data: []byte{1, 2, 3}}
	nanVal := math.NaN()
	infVal := math.Inf(1)
	decimalVal, err := primitive.ParseDecimal128("123.456")
	if err != nil {
		t.Fatalf("failed to parse decimal128: %v", err)
	}

	// Create document containing various standard BSON datatypes
	doc := bson.D{
		{Key: "_id", Value: docID},
		{Key: "double_field", Value: float64(1.23)},
		{Key: "string_field", Value: "hello world"},
		{Key: "doc_field", Value: bson.D{{Key: "nested_key", Value: "nested_val"}}},
		{Key: "array_field", Value: bson.A{int32(1), "two", 3.0}},
		{Key: "binary_field", Value: binaryData},
		{Key: "bool_field", Value: true},
		{Key: "datetime_field", Value: primitive.NewDateTimeFromTime(testTime)},
		{Key: "null_field", Value: nil},
		{Key: "regex_field", Value: primitive.Regex{Pattern: "^abc$", Options: "i"}},
		{Key: "javascript_field", Value: primitive.JavaScript("function() { return 1; }")},
		{Key: "symbol_field", Value: primitive.Symbol("test_symbol")},
		{Key: "code_with_scope_field", Value: primitive.CodeWithScope{Code: "function(y) { return y; }", Scope: bson.D{{Key: "y", Value: 42}}}},
		{Key: "int32_field", Value: int32(100)},
		{Key: "timestamp_field", Value: primitive.Timestamp{T: 12345, I: 2}},
		{Key: "int64_field", Value: int64(9876543210)},
		{Key: "decimal128_field", Value: decimalVal},
		{Key: "minkey_field", Value: primitive.MinKey{}},
		{Key: "maxkey_field", Value: primitive.MaxKey{}},
		{Key: "nan_field", Value: nanVal},
		{Key: "inf_field", Value: infVal},
	}

	// This should NOT fail to marshal, and should successfully write to disk
	if err := writer.WriteFailed("test_db", "test_coll", docID, errors.New("bson validation error"), "initial", "insert", doc, testTime); err != nil {
		t.Fatalf("WriteFailed() error = %v, want nil", err)
	}
	writer.Close()

	// Read and verify EJSON contents
	file, err := os.Open(dlqFilePath)
	if err != nil {
		t.Fatalf("failed to open DLQ file: %v", err)
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	var line []byte
	for scanner.Scan() {
		l := scanner.Bytes()
		if strings.Contains(string(l), "dlqVersion") {
			continue
		}
		line = l
		break
	}
	if len(line) == 0 {
		t.Fatal("expected at least 1 record in DLQ, got 0")
	}

	// Unmarshal line back using BSON Extended JSON parser to verify zero loss
	var record bson.M
	if err := bson.UnmarshalExtJSON(line, false, &record); err != nil {
		t.Fatalf("failed to unmarshal Extended JSON: %v. Raw line: %s", err, string(line))
	}

	// Verify metadata
	if record["sourceDB"] != "test_db" || record["sourceCollection"] != "test_coll" {
		t.Errorf("invalid sourceDB/Collection metadata: %+v", record)
	}
	parsedDocID, ok := record["documentID"].(primitive.ObjectID)
	if !ok || parsedDocID != docID {
		t.Errorf("expected documentID to be ObjectID %v, got %v (type: %T)", docID, record["documentID"], record["documentID"])
	}
	parsedEventTime, ok := record["eventTime"].(string)
	if !ok || parsedEventTime != testTime.Format(time.RFC3339) {
		t.Errorf("expected eventTime %s, got %v (type: %T)", testTime.Format(time.RFC3339), record["eventTime"], record["eventTime"])
	}

	// Verify parsed bson document types
	rawDoc, ok := record["document"].(bson.M)
	if !ok {
		t.Fatalf("expected document field of type bson.M, got %T", record["document"])
	}

	// 1. ObjectID check
	parsedID, ok := rawDoc["_id"].(primitive.ObjectID)
	if !ok || parsedID != docID {
		t.Errorf("expected ObjectID %v, got %v (type: %T)", docID, rawDoc["_id"], rawDoc["_id"])
	}

	// 2. Double check
	parsedDouble, ok := rawDoc["double_field"].(float64)
	if !ok || parsedDouble != 1.23 {
		t.Errorf("expected Double 1.23, got %v (type: %T)", rawDoc["double_field"], rawDoc["double_field"])
	}

	// 3. String check
	parsedStr, ok := rawDoc["string_field"].(string)
	if !ok || parsedStr != "hello world" {
		t.Errorf("expected String 'hello world', got %v (type: %T)", rawDoc["string_field"], rawDoc["string_field"])
	}

	// 4. Document check
	parsedDoc, ok := rawDoc["doc_field"].(bson.M)
	if !ok || parsedDoc["nested_key"] != "nested_val" {
		t.Errorf("expected nested document nested_key=nested_val, got %+v (type: %T)", rawDoc["doc_field"], rawDoc["doc_field"])
	}

	// 5. Array check
	parsedArr, ok := rawDoc["array_field"].(primitive.A)
	if !ok || len(parsedArr) != 3 || parsedArr[0] != int32(1) || parsedArr[1] != "two" || parsedArr[2] != float64(3.0) {
		t.Errorf("expected Array [1, 'two', 3.0], got %v (type: %T)", rawDoc["array_field"], rawDoc["array_field"])
	}

	// 6. Binary check
	parsedBin, ok := rawDoc["binary_field"].(primitive.Binary)
	if !ok || parsedBin.Subtype != binaryData.Subtype || string(parsedBin.Data) != string(binaryData.Data) {
		t.Errorf("expected Binary %v, got %v (type: %T)", binaryData, rawDoc["binary_field"], rawDoc["binary_field"])
	}

	// 7. Boolean check
	parsedBool, ok := rawDoc["bool_field"].(bool)
	if !ok || !parsedBool {
		t.Errorf("expected Boolean true, got %v (type: %T)", rawDoc["bool_field"], rawDoc["bool_field"])
	}

	// 8. DateTime check
	parsedTime, ok := rawDoc["datetime_field"].(primitive.DateTime)
	if !ok || parsedTime.Time().UTC() != testTime {
		t.Errorf("expected DateTime %v, got %v (type: %T)", testTime, rawDoc["datetime_field"], rawDoc["datetime_field"])
	}

	// 9. Null check
	if rawDoc["null_field"] != nil {
		t.Errorf("expected Null nil, got %v (type: %T)", rawDoc["null_field"], rawDoc["null_field"])
	}

	// 10. Regex check
	parsedRegex, ok := rawDoc["regex_field"].(primitive.Regex)
	if !ok || parsedRegex.Pattern != "^abc$" || parsedRegex.Options != "i" {
		t.Errorf("expected Regex pattern='^abc$', options='i', got %v (type: %T)", rawDoc["regex_field"], rawDoc["regex_field"])
	}

	// 11. JavaScript check
	parsedJS, ok := rawDoc["javascript_field"].(primitive.JavaScript)
	if !ok || string(parsedJS) != "function() { return 1; }" {
		t.Errorf("expected JavaScript code, got %v (type: %T)", rawDoc["javascript_field"], rawDoc["javascript_field"])
	}

	// 12. Symbol check
	parsedSymbol, ok := rawDoc["symbol_field"].(primitive.Symbol)
	if !ok || string(parsedSymbol) != "test_symbol" {
		t.Errorf("expected Symbol 'test_symbol', got %v (type: %T)", rawDoc["symbol_field"], rawDoc["symbol_field"])
	}

	// 13. CodeWithScope check
	parsedCodeScope, ok := rawDoc["code_with_scope_field"].(primitive.CodeWithScope)
	if !ok || parsedCodeScope.Code != "function(y) { return y; }" || parsedCodeScope.Scope == nil {
		t.Errorf("expected CodeWithScope, got %v (type: %T)", rawDoc["code_with_scope_field"], rawDoc["code_with_scope_field"])
	}

	// 14. Int32 check
	parsedInt32, ok := rawDoc["int32_field"].(int32)
	if !ok || parsedInt32 != 100 {
		t.Errorf("expected Int32 100, got %v (type: %T)", rawDoc["int32_field"], rawDoc["int32_field"])
	}

	// 15. BSON Timestamp check
	parsedTS, ok := rawDoc["timestamp_field"].(primitive.Timestamp)
	if !ok || parsedTS.T != 12345 || parsedTS.I != 2 {
		t.Errorf("expected BSON Timestamp T=12345 I=2, got %v (type: %T)", rawDoc["timestamp_field"], rawDoc["timestamp_field"])
	}

	// 16. Int64 check
	parsedInt64, ok := rawDoc["int64_field"].(int64)
	if !ok || parsedInt64 != 9876543210 {
		t.Errorf("expected Int64 9876543210, got %v (type: %T)", rawDoc["int64_field"], rawDoc["int64_field"])
	}

	// 17. Decimal128 check
	parsedDec, ok := rawDoc["decimal128_field"].(primitive.Decimal128)
	if !ok || parsedDec.String() != decimalVal.String() {
		t.Errorf("expected Decimal128 %v, got %v (type: %T)", decimalVal, rawDoc["decimal128_field"], rawDoc["decimal128_field"])
	}

	// 18. MinKey check
	_, ok = rawDoc["minkey_field"].(primitive.MinKey)
	if !ok {
		t.Errorf("expected MinKey, got %v (type: %T)", rawDoc["minkey_field"], rawDoc["minkey_field"])
	}

	// 19. MaxKey check
	_, ok = rawDoc["maxkey_field"].(primitive.MaxKey)
	if !ok {
		t.Errorf("expected MaxKey, got %v (type: %T)", rawDoc["maxkey_field"], rawDoc["maxkey_field"])
	}

	// 20. NaN check
	parsedNaN, ok := rawDoc["nan_field"].(float64)
	if !ok || !math.IsNaN(parsedNaN) {
		t.Errorf("expected NaN float, got %v (type: %T)", rawDoc["nan_field"], rawDoc["nan_field"])
	}

	// 21. Infinity check
	parsedInf, ok := rawDoc["inf_field"].(float64)
	if !ok || !math.IsInf(parsedInf, 1) {
		t.Errorf("expected +Inf float, got %v (type: %T)", rawDoc["inf_field"], rawDoc["inf_field"])
	}
}

func TestHasActiveFailedRecords(t *testing.T) {
	tmpDir := t.TempDir()
	filePath := filepath.Join(tmpDir, "test_dlq.jsonl")

	// 1. File does not exist
	hasRecords, err := HasActiveFailedRecords(filePath)
	if err != nil {
		t.Fatalf("unexpected error checking non-existent file: %v", err)
	}
	if hasRecords {
		t.Errorf("expected false for non-existent file")
	}

	// 2. File exists but is empty
	mustWriteFile(t, filePath, []byte(""))
	hasRecords, err = HasActiveFailedRecords(filePath)
	if err != nil {
		t.Fatalf("unexpected error checking empty file: %v", err)
	}
	if hasRecords {
		t.Errorf("expected false for empty file")
	}

	// 3. File contains only version header
	mustWriteFile(t, filePath, []byte("{\"dlqVersion\":\"v1\"}\n"))
	hasRecords, err = HasActiveFailedRecords(filePath)
	if err != nil {
		t.Fatalf("unexpected error checking header-only file: %v", err)
	}
	if hasRecords {
		t.Errorf("expected false for header-only file")
	}

	// 4. File contains version header and empty lines
	mustWriteFile(t, filePath, []byte("{\"dlqVersion\":\"v1\"}\n\n  \n"))
	hasRecords, err = HasActiveFailedRecords(filePath)
	if err != nil {
		t.Fatalf("unexpected error checking header and empty lines: %v", err)
	}
	if hasRecords {
		t.Errorf("expected false for header and empty lines")
	}

	// 5. File contains version header and an actual record
	mustWriteFile(t, filePath, []byte("{\"dlqVersion\":\"v1\"}\n{\"sourceDB\":\"db\",\"sourceCollection\":\"coll\",\"documentID\":\"id1\"}\n"))
	hasRecords, err = HasActiveFailedRecords(filePath)
	if err != nil {
		t.Fatalf("unexpected error checking non-empty file: %v", err)
	}
	if !hasRecords {
		t.Errorf("expected true for file with record")
	}
}

func TestCountQueuedBackfillFailures(t *testing.T) {
	log := logger.New()
	rejected := errors.New("rejected")
	doc := bson.D{{Key: "_id", Value: "doc"}}

	t.Run("missing file counts as zero", func(t *testing.T) {
		filePath := filepath.Join(t.TempDir(), "dlq-global.jsonl")
		got, err := CountQueuedBackfillFailures(filePath, log)
		if err != nil || got != 0 {
			t.Errorf("CountQueuedBackfillFailures(missing file) = (%d, %v), want (0, nil)", got, err)
		}
	})

	t.Run("counts only unresolved backfill failures", func(t *testing.T) {
		filePath := filepath.Join(t.TempDir(), "dlq-global.jsonl")
		writer := mustNewDLQWriter(t, filePath, log)
		// Two backfill failures, one of them resolved later, and one CDC failure.
		if err := writer.WriteFailed("db", "coll", "backfill-open", rejected, "initial", "insert", doc, time.Time{}); err != nil {
			t.Fatalf("WriteFailed(backfill-open) error = %v, want nil", err)
		}
		if err := writer.WriteFailed("db", "coll", "backfill-resolved", rejected, "initial", "insert", doc, time.Time{}); err != nil {
			t.Fatalf("WriteFailed(backfill-resolved) error = %v, want nil", err)
		}
		if err := writer.WriteResolved("db", "coll", "backfill-resolved", "initial", time.Now()); err != nil {
			t.Fatalf("WriteResolved(backfill-resolved) error = %v, want nil", err)
		}
		if err := writer.WriteFailed("db", "coll", "cdc-open", rejected, "incremental", "update", doc, time.Now()); err != nil {
			t.Fatalf("WriteFailed(cdc-open) error = %v, want nil", err)
		}
		writer.Close()

		got, err := CountQueuedBackfillFailures(filePath, log)
		if err != nil || got != 1 {
			t.Errorf("CountQueuedBackfillFailures() = (%d, %v), want (1, nil)", got, err)
		}
	})

	t.Run("unreadable file is an error", func(t *testing.T) {
		filePath := filepath.Join(t.TempDir(), "dlq-global.jsonl")
		mustWriteFile(t, filePath, []byte("{\"dlqVersion\":\"v999\"}\n"))
		if got, err := CountQueuedBackfillFailures(filePath, log); err == nil {
			t.Errorf("CountQueuedBackfillFailures(unsupported version) = (%d, nil), want an error", got)
		}
	})
}

func TestNewDLQWriter_PermissionsHeaderAndOpenError(t *testing.T) {
	t.Run("creates 0600 file with version header", func(t *testing.T) {
		filePath := filepath.Join(t.TempDir(), "dlq-global.jsonl")
		writer, err := NewDLQWriter(filePath, newDiscardLogger())
		if err != nil {
			t.Fatalf("NewDLQWriter(%q) error = %v, want nil", filePath, err)
		}
		writer.Close()

		info, err := os.Stat(filePath)
		if err != nil {
			t.Fatalf("os.Stat(%q) error = %v, want nil", filePath, err)
		}
		if runtime.GOOS != "windows" {
			if gotPerm := info.Mode().Perm(); gotPerm != 0o600 {
				t.Errorf("DLQ file mode = %#o, want 0600", gotPerm)
			}
		}

		raw, err := os.ReadFile(filePath)
		if err != nil {
			t.Fatalf("os.ReadFile(%q) error = %v, want nil", filePath, err)
		}
		lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
		if len(lines) != 1 {
			t.Fatalf("header line count = %d, want 1 (content=%q)", len(lines), string(raw))
		}
		var header map[string]string
		if err := json.Unmarshal([]byte(lines[0]), &header); err != nil {
			t.Fatalf("json.Unmarshal(%q) error = %v, want nil", lines[0], err)
		}
		if header["dlqVersion"] != DLQVersion {
			t.Errorf("header[dlqVersion] = %q, want %q", header["dlqVersion"], DLQVersion)
		}
	})

	t.Run("tightens existing 0644 file permissions to 0600", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("POSIX file permissions are not enforced on Windows")
		}
		filePath := filepath.Join(t.TempDir(), "existing-dlq.jsonl")
		const headerLine = "{\"dlqVersion\":\"v1\"}\n"
		if err := os.WriteFile(filePath, []byte(headerLine), 0o644); err != nil {
			t.Fatalf("os.WriteFile(%q) error = %v", filePath, err)
		}
		if err := os.Chmod(filePath, 0o644); err != nil {
			t.Fatalf("os.Chmod(%q, 0644) error = %v", filePath, err)
		}

		writer, err := NewDLQWriter(filePath, newDiscardLogger())
		if err != nil {
			t.Fatalf("NewDLQWriter(%q) error = %v, want nil", filePath, err)
		}
		writer.Close()

		info, err := os.Stat(filePath)
		if err != nil {
			t.Fatalf("os.Stat(%q) error = %v, want nil", filePath, err)
		}
		if gotPerm := info.Mode().Perm(); gotPerm != 0o600 {
			t.Errorf("reopened DLQ file mode = %#o, want 0600", gotPerm)
		}

		raw, err := os.ReadFile(filePath)
		if err != nil {
			t.Fatalf("os.ReadFile(%q) error = %v, want nil", filePath, err)
		}
		if got := string(raw); got != headerLine {
			t.Errorf("reopened DLQ content = %q, want %q", got, headerLine)
		}
	})

	t.Run("opening directory path returns error", func(t *testing.T) {
		dirPath := filepath.Join(t.TempDir(), "dlq-dir.jsonl")
		if err := os.Mkdir(dirPath, 0o700); err != nil {
			t.Fatalf("os.Mkdir(%q) error = %v", dirPath, err)
		}

		writer, err := NewDLQWriter(dirPath, newDiscardLogger())
		if err == nil {
			writer.Close()
			t.Fatalf("NewDLQWriter(%q) error = nil, want non-nil error", dirPath)
		}
		if writer != nil {
			t.Errorf("NewDLQWriter(%q) returned non-nil writer on error", dirPath)
		}
	})
}

func TestDLQWriter_MarshalAndWriteErrors_ReturnErrorWithoutIncrementingCountOrLeakingPayload(t *testing.T) {
	const sensitivePayload = "SENSITIVE_CUSTOMER_PAYLOAD_TOKEN_98765"

	tests := []struct {
		name      string
		closeFile bool
		write     func(w *DLQWriter) error
	}{
		{
			name: "WriteFailed marshal error",
			write: func(w *DLQWriter) error {
				return w.WriteFailed("db", "col", "doc-1", errors.New("rejected"), "initial", "insert", bson.M{
					"secret": sensitivePayload,
					"bad":    make(chan int),
				}, time.Time{})
			},
		},
		{
			name:      "WriteFailed OS write error",
			closeFile: true,
			write: func(w *DLQWriter) error {
				return w.WriteFailed("db", "col", "doc-1", errors.New("rejected"), "initial", "insert", bson.M{
					"secret": sensitivePayload,
				}, time.Time{})
			},
		},
		{
			name: "WriteResolved marshal error",
			write: func(w *DLQWriter) error {
				return w.WriteResolved("db", "col", make(chan int), "incremental", time.Time{})
			},
		},
		{
			name:      "WriteResolved OS write error",
			closeFile: true,
			write: func(w *DLQWriter) error {
				return w.WriteResolved("db", "col", "doc-1", "incremental", time.Time{})
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			log, buf := newBufferedLogger()
			writer := mustNewDLQWriter(t, filepath.Join(t.TempDir(), "dlq.jsonl"), log)
			if tc.closeFile {
				if err := writer.file.Close(); err != nil {
					t.Fatalf("close underlying file: %v", err)
				}
			}

			err := tc.write(writer)
			if err == nil {
				t.Fatalf("%s error = nil, want non-nil error", tc.name)
			}
			if writer.Count() != 0 {
				t.Errorf("Count() = %d, want 0", writer.Count())
			}
			if strings.Contains(err.Error(), sensitivePayload) {
				t.Errorf("%s error leaked raw payload: %v", tc.name, err)
			}
			if strings.Contains(buf.String(), sensitivePayload) {
				t.Errorf("%s log leaked raw payload: %s", tc.name, buf.String())
			}
		})
	}
}

func TestDLQWriter_ConcurrentCloseAndWrites_RaceSafeAndReturnsClosedError(t *testing.T) {
	t.Run("concurrent Close WriteFailed and WriteResolved", func(t *testing.T) {
		filePath := filepath.Join(t.TempDir(), "dlq.jsonl")
		writer, err := NewDLQWriter(filePath, newDiscardLogger())
		if err != nil {
			t.Fatalf("NewDLQWriter() error = %v, want nil", err)
		}

		start := make(chan struct{})
		var wg sync.WaitGroup

		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				writer.Close()
			}()
		}
		for g := range 4 {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				<-start
				for i := range 20 {
					err := writer.WriteFailed("db", "col", id*100+i, errors.New("err"), "incremental", "insert", nil, time.Time{})
					if err != nil && !errors.Is(err, ErrDLQWriterClosed) {
						t.Errorf("concurrent WriteFailed() error = %v, want nil or ErrDLQWriterClosed", err)
					}
				}
			}(g)
		}
		for g := range 4 {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				<-start
				for i := range 20 {
					err := writer.WriteResolved("db", "col", id*100+i, "incremental", time.Time{})
					if err != nil && !errors.Is(err, ErrDLQWriterClosed) {
						t.Errorf("concurrent WriteResolved() error = %v, want nil or ErrDLQWriterClosed", err)
					}
				}
			}(g)
		}

		close(start)
		wg.Wait()

		if err := writer.WriteFailed("db", "col", "after", errors.New("err"), "incremental", "insert", nil, time.Time{}); !errors.Is(err, ErrDLQWriterClosed) {
			t.Errorf("post-Close WriteFailed() error = %v, want ErrDLQWriterClosed", err)
		}
		if err := writer.WriteResolved("db", "col", "after", "incremental", time.Time{}); !errors.Is(err, ErrDLQWriterClosed) {
			t.Errorf("post-Close WriteResolved() error = %v, want ErrDLQWriterClosed", err)
		}
	})
}

func TestDLQWriter_Close_LogsUnresolvedCountsWithoutCountingTombstones(t *testing.T) {
	tests := []struct {
		name          string
		failedCount   int
		resolvedCount int
		wantSubstrs   []string
		forbidSubstr  string
	}{
		{
			name:          "tombstone-only writer logs no unresolved failed documents",
			failedCount:   0,
			resolvedCount: 2,
			wantSubstrs:   []string{"DLQ: No unresolved failed documents (failed: 0, resolved: 2,"},
			forbidSubstr:  "failed documents written to",
		},
		{
			name:          "all failures resolved logs no unresolved failed documents",
			failedCount:   2,
			resolvedCount: 2,
			wantSubstrs:   []string{"DLQ: No unresolved failed documents (failed: 2, resolved: 2,"},
			forbidSubstr:  "failed documents written to",
		},
		{
			name:          "partial resolution logs unresolved count separately from resolved",
			failedCount:   3,
			resolvedCount: 1,
			wantSubstrs:   []string{"DLQ: 2 unresolved failed documents written to ", "(failed: 3, resolved: 1)"},
		},
		{
			name:          "unresolved only logs failed count",
			failedCount:   2,
			resolvedCount: 0,
			wantSubstrs:   []string{"DLQ: 2 failed documents written to "},
		},
		{
			name:          "empty writer logs no failed documents",
			failedCount:   0,
			resolvedCount: 0,
			wantSubstrs:   []string{"DLQ: No failed documents ("},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			log, buf := newBufferedLogger()
			writer := mustNewDLQWriter(t, filepath.Join(t.TempDir(), "dlq.jsonl"), log)

			for i := range tc.failedCount {
				if err := writer.WriteFailed("db", "col", i, errors.New("err"), "incremental", "insert", nil, time.Time{}); err != nil {
					t.Fatalf("WriteFailed(%d) error = %v, want nil", i, err)
				}
			}
			for i := range tc.resolvedCount {
				if err := writer.WriteResolved("db", "col", i, "incremental", time.Time{}); err != nil {
					t.Fatalf("WriteResolved(%d) error = %v, want nil", i, err)
				}
			}

			buf.Reset()
			writer.Close()
			gotLog := buf.String()

			if missing := missingSubstrings(gotLog, tc.wantSubstrs...); len(missing) > 0 {
				t.Errorf("Close() log missing %v; got:\n%s", missing, gotLog)
			}
			if tc.forbidSubstr != "" && strings.Contains(gotLog, tc.forbidSubstr) {
				t.Errorf("Close() log unexpectedly contained %q; got:\n%s", tc.forbidSubstr, gotLog)
			}
		})
	}
}

func assertDLQReaderState(t *testing.T, filePath string, wantActive bool, wantIDs map[string]string, wantQueued int) {
	t.Helper()
	hasActive, err := HasActiveFailedRecords(filePath)
	if err != nil || hasActive != wantActive {
		t.Errorf("HasActiveFailedRecords(%q) = (%v, %v), want (%v, nil)", filePath, hasActive, err, wantActive)
	}
	activeIDs, err := PopulateActiveFailedIDs(filePath, newDiscardLogger())
	if err != nil || !maps.Equal(activeIDs, wantIDs) {
		t.Errorf("PopulateActiveFailedIDs(%q) = (%v, %v), want (%v, nil)", filePath, activeIDs, err, wantIDs)
	}
	queued, err := CountQueuedBackfillFailures(filePath, newDiscardLogger())
	if err != nil || queued != wantQueued {
		t.Errorf("CountQueuedBackfillFailures(%q) = (%d, %v), want (%d, nil)", filePath, queued, err, wantQueued)
	}
}

func TestDLQReaders_TombstonesAndLargeDocumentsOver64KB(t *testing.T) {
	t.Run("tombstone-only and resolved records do not trigger active failures", func(t *testing.T) {
		tombstoneOnlyPath := filepath.Join(t.TempDir(), "tombstones.jsonl")
		w1 := mustNewDLQWriter(t, tombstoneOnlyPath, newDiscardLogger())
		if err := w1.WriteResolved("db", "col", "doc-1", "initial", time.Time{}); err != nil {
			t.Fatalf("WriteResolved() error = %v", err)
		}
		w1.Close()
		assertDLQReaderState(t, tombstoneOnlyPath, false, nil, 0)

		resolvedPath := filepath.Join(t.TempDir(), "resolved.jsonl")
		mustSeedDLQFailed(t, resolvedPath, "db", "col", "initial", "insert", "doc-1")
		w2 := mustNewDLQWriter(t, resolvedPath, newDiscardLogger())
		if err := w2.WriteResolved("db", "col", "doc-1", "initial", time.Time{}); err != nil {
			t.Fatalf("WriteResolved() error = %v", err)
		}
		w2.Close()
		assertDLQReaderState(t, resolvedPath, false, nil, 0)
	})

	t.Run("documents larger than 64KB stream without bufio.ErrTooLong", func(t *testing.T) {
		filePath := filepath.Join(t.TempDir(), "large-dlq.jsonl")
		writer := mustNewDLQWriter(t, filePath, newDiscardLogger())

		largePayload := strings.Repeat("x", 128*1024)
		if err := writer.WriteFailed("db", "col", "large-open", errors.New("too large"), "initial", "insert", bson.M{"_id": "large-open", "blob": largePayload}, time.Time{}); err != nil {
			t.Fatalf("WriteFailed(large-open) error = %v", err)
		}
		if err := writer.WriteFailed("db", "col", "large-resolved", errors.New("too large"), "initial", "insert", bson.M{"_id": "large-resolved", "blob": largePayload}, time.Time{}); err != nil {
			t.Fatalf("WriteFailed(large-resolved) error = %v", err)
		}
		if err := writer.WriteResolved("db", "col", "large-resolved", "initial", time.Time{}); err != nil {
			t.Fatalf("WriteResolved(large-resolved) error = %v", err)
		}
		writer.Close()

		wantActive := map[string]string{MakeDLQKey("db", "col", "large-open"): "initial"}
		assertDLQReaderState(t, filePath, true, wantActive, 1)

		// Resolving the remaining >64 KB record clears all readers cleanly.
		writer = mustNewDLQWriter(t, filePath, newDiscardLogger())
		if err := writer.WriteResolved("db", "col", "large-open", "initial", time.Time{}); err != nil {
			t.Fatalf("WriteResolved(large-open) error = %v", err)
		}
		writer.Close()
		assertDLQReaderState(t, filePath, false, nil, 0)
	})
}

func TestBackupAndClearDLQ_HandlesSuccessNoOpAndErrorsWithoutFatalf(t *testing.T) {
	t.Run("no-op when file missing or tombstone-only", func(t *testing.T) {
		missingPath := filepath.Join(t.TempDir(), "missing.jsonl")
		if err := BackupAndClearDLQ(missingPath, newDiscardLogger()); err != nil {
			t.Fatalf("BackupAndClearDLQ(missing) error = %v, want nil", err)
		}

		tombstonePath := filepath.Join(t.TempDir(), "tombstone.jsonl")
		w := mustNewDLQWriter(t, tombstonePath, newDiscardLogger())
		if err := w.WriteResolved("db", "col", "doc-1", "initial", time.Time{}); err != nil {
			t.Fatalf("WriteResolved() error = %v", err)
		}
		w.Close()

		if err := BackupAndClearDLQ(tombstonePath, newDiscardLogger()); err != nil {
			t.Fatalf("BackupAndClearDLQ(tombstone-only) error = %v, want nil", err)
		}
		if _, err := os.Stat(tombstonePath); err != nil {
			t.Errorf("tombstone-only DLQ file should remain in place, stat error = %v", err)
		}
	})

	t.Run("renames file when active failures exist", func(t *testing.T) {
		filePath := filepath.Join(t.TempDir(), "dlq.jsonl")
		mustSeedDLQFailed(t, filePath, "db", "col", "initial", "insert", "doc-1")

		if err := BackupAndClearDLQ(filePath, newDiscardLogger()); err != nil {
			t.Fatalf("BackupAndClearDLQ(active) error = %v, want nil", err)
		}
		if _, err := os.Stat(filePath); !os.IsNotExist(err) {
			t.Errorf("original DLQ file still exists or unexpected stat error = %v", err)
		}
		backups, err := filepath.Glob(filePath + ".backup-*")
		if err != nil || len(backups) != 1 {
			t.Errorf("backup files = %v (err=%v), want 1 backup file", backups, err)
		}
	})

	t.Run("returns error when DLQ path is unreadable directory", func(t *testing.T) {
		dirPath := filepath.Join(t.TempDir(), "dlq-dir.jsonl")
		if err := os.Mkdir(dirPath, 0o700); err != nil {
			t.Fatalf("os.Mkdir(%q) error = %v", dirPath, err)
		}
		if err := BackupAndClearDLQ(dirPath, newDiscardLogger()); err == nil {
			t.Fatal("BackupAndClearDLQ(directory) error = nil, want error")
		}
	})

	t.Run("returns wrapped error when rename fails in read-only directory", func(t *testing.T) {
		if runtime.GOOS == "windows" || os.Geteuid() == 0 {
			t.Skip("requires non-root Unix directory permissions")
		}

		dir := t.TempDir()
		filePath := filepath.Join(dir, "dlq.jsonl")
		mustSeedDLQFailed(t, filePath, "db", "col", "initial", "insert", "doc-1")

		if err := os.Chmod(dir, 0o500); err != nil {
			t.Fatalf("os.Chmod(%q, 0500) error = %v", dir, err)
		}
		t.Cleanup(func() {
			_ = os.Chmod(dir, 0o700)
		})

		err := BackupAndClearDLQ(filePath, newDiscardLogger())
		if err == nil {
			t.Fatal("BackupAndClearDLQ(read-only dir) error = nil, want wrapped rename error")
		}
		if !strings.Contains(err.Error(), "failed to backup DLQ file") {
			t.Errorf("BackupAndClearDLQ() error = %q, want substring %q", err.Error(), "failed to backup DLQ file")
		}
		if _, statErr := os.Stat(filePath); statErr != nil {
			t.Errorf("original DLQ file should remain after failed rename, stat error = %v", statErr)
		}
	})
}

func TestDLQWriter_NilLogger_SafeAcrossAllOperations(t *testing.T) {
	var nilWriter *DLQWriter
	nilWriter.Close()

	filePath := filepath.Join(t.TempDir(), "nil-log-dlq.jsonl")
	writer := mustNewDLQWriter(t, filePath, nil)

	if err := writer.WriteFailed("db", "col", "doc-1", errors.New("err"), "initial", "insert", bson.M{"k": "v"}, time.Time{}); err != nil {
		t.Errorf("WriteFailed(nil logger) error = %v, want nil", err)
	}
	if err := writer.WriteFailed("db", "col", "doc-bad", errors.New("err"), "initial", "insert", make(chan int), time.Time{}); err == nil {
		t.Error("WriteFailed(marshal err, nil logger) error = nil, want error")
	}
	if err := writer.WriteResolved("db", "col", "doc-1", "initial", time.Time{}); err != nil {
		t.Errorf("WriteResolved(nil logger) error = %v, want nil", err)
	}
	if err := writer.WriteResolved("db", "col", make(chan int), "initial", time.Time{}); err == nil {
		t.Error("WriteResolved(marshal err, nil logger) error = nil, want error")
	}

	writer.Close()

	if err := writer.WriteFailed("db", "col", "doc-2", errors.New("err"), "initial", "insert", nil, time.Time{}); !errors.Is(err, ErrDLQWriterClosed) {
		t.Errorf("WriteFailed(closed, nil logger) error = %v, want ErrDLQWriterClosed", err)
	}
	if err := writer.WriteResolved("db", "col", "doc-2", "initial", time.Time{}); !errors.Is(err, ErrDLQWriterClosed) {
		t.Errorf("WriteResolved(closed, nil logger) error = %v, want ErrDLQWriterClosed", err)
	}

	activeIDs, err := PopulateActiveFailedIDs(filePath, nil)
	if err != nil || len(activeIDs) != 0 {
		t.Errorf("PopulateActiveFailedIDs(nil logger) = (%v, %v), want (empty, nil)", activeIDs, err)
	}
	if err := BackupAndClearDLQ(filePath, nil); err != nil {
		t.Errorf("BackupAndClearDLQ(nil logger) error = %v, want nil", err)
	}
}

func TestDLQWriter_CanonicalExtendedJSONPreservesSmallInt64(t *testing.T) {
	filePath := filepath.Join(t.TempDir(), "canonical-int64-dlq.jsonl")
	log := newDiscardLogger()
	writer := mustNewDLQWriter(t, filePath, log)

	smallID := int64(42)
	doc := bson.D{
		{Key: "_id", Value: smallID},
		{Key: "small_i64", Value: int64(7)},
		{Key: "small_i32", Value: int32(7)},
	}
	if err := writer.WriteFailed("test_db", "test_coll", smallID, errors.New("transient err"), "initial", "insert", doc, time.Time{}); err != nil {
		t.Fatalf("WriteFailed(int64) error = %v", err)
	}
	writer.Close()

	var loaded []DLQRecord
	if err := ReadDLQRecordsStreaming(filePath, false, log, func(_ string, rec DLQRecord) error {
		loaded = append(loaded, rec)
		return nil
	}); err != nil {
		t.Fatalf("ReadDLQRecordsStreaming() error = %v", err)
	}
	if len(loaded) != 1 {
		t.Fatalf("loaded %d records, want 1", len(loaded))
	}
	if gotID, ok := loaded[0].DocumentID.(int64); !ok || gotID != smallID {
		t.Fatalf("DocumentID = %#v (%T), want int64(%d)", loaded[0].DocumentID, loaded[0].DocumentID, smallID)
	}

	rawDoc, ok := loaded[0].Document.(primitive.D)
	if !ok {
		t.Fatalf("Document = %T, want primitive.D", loaded[0].Document)
	}
	m := rawDoc.Map()
	if got, ok := m["_id"].(int64); !ok || got != smallID {
		t.Errorf("doc _id = %#v (%T), want int64(%d)", m["_id"], m["_id"], smallID)
	}
	if got, ok := m["small_i64"].(int64); !ok || got != 7 {
		t.Errorf("doc small_i64 = %#v (%T), want int64(7)", m["small_i64"], m["small_i64"])
	}
	if got, ok := m["small_i32"].(int32); !ok || got != 7 {
		t.Errorf("doc small_i32 = %#v (%T), want int32(7)", m["small_i32"], m["small_i32"])
	}

	activeIDs, err := PopulateActiveFailedIDs(filePath, log)
	if err != nil {
		t.Fatalf("PopulateActiveFailedIDs() error = %v", err)
	}
	wantKey := MakeDLQKey("test_db", "test_coll", smallID)
	if phase, exists := activeIDs[wantKey]; !exists || phase != "initial" {
		t.Errorf("activeIDs[%q] = (%q, %v), want (\"initial\", true)", wantKey, phase, exists)
	}
}

func TestNewDLQWriter_CreatesMissingParentDirOwnerOnly(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "nested", DefaultStateDir)
	filePath := filepath.Join(stateDir, "dlq-global.jsonl")

	writer, err := NewDLQWriter(filePath, newDiscardLogger())
	if err != nil {
		t.Fatalf("NewDLQWriter(%q) error = %v", filePath, err)
	}
	t.Cleanup(func() { writer.Close() })

	dirInfo, err := os.Stat(stateDir)
	if err != nil {
		t.Fatalf("os.Stat(%q) error = %v", stateDir, err)
	}
	if !dirInfo.IsDir() {
		t.Fatalf("%q is not a directory", stateDir)
	}
	fileInfo, err := os.Stat(filePath)
	if err != nil {
		t.Fatalf("os.Stat(%q) error = %v", filePath, err)
	}
	if runtime.GOOS != "windows" {
		if gotPerm := dirInfo.Mode().Perm(); gotPerm != 0o700 {
			t.Errorf("state dir mode = %#o, want 0700", gotPerm)
		}
		if gotPerm := fileInfo.Mode().Perm(); gotPerm != 0o600 {
			t.Errorf("DLQ file mode = %#o, want 0600", gotPerm)
		}
	}

	data, err := os.ReadFile(filePath)
	if err != nil {
		t.Fatalf("os.ReadFile(%q) error = %v", filePath, err)
	}
	if !strings.Contains(string(data), `"dlqVersion":"`+DLQVersion+`"`) {
		t.Errorf("DLQ file content = %q, want v1 header", string(data))
	}
}
