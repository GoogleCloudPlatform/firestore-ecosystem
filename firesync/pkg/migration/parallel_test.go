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
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/db"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/event"
	"go.mongodb.org/mongo-driver/mongo"
)

func TestWorkerProcessEventUpdateWithNullFullDocumentAndDescription(t *testing.T) {
	log := logger.New()
	ctx := context.Background()

	// Create a worker with no targetDB (we won't flush/write to the DB in this test)
	worker := NewWorker(
		1,             // id
		ctx,           // ctx
		log,           // logger
		nil,           // targetDB
		nil,           // collectionMap
		10,            // batch size (larger than 1, so it won't flush)
		false,         // forceOrdered
		nil,           // dlq
		nil,           // retryManager
		nil,           // incrementalStatsManager
		false,         // groupOpsByDistinctID
		5*time.Minute, // flushInterval
		8192,          // batchingQueueSize
		2,             // batchWriteQueueSize
		NewFieldTransformer(false, false, false, log), // transformer
	)

	// Create an update event where both fullDocument and updateDescription are nil/null
	event := bson.D{
		{Key: "operationType", Value: "update"},
		{Key: "ns", Value: bson.D{
			{Key: "db", Value: "testdb"},
			{Key: "coll", Value: "testcoll"},
		}},
		{Key: "documentKey", Value: bson.D{
			{Key: "_id", Value: "doc_123"},
		}},
		{Key: "fullDocument", Value: nil},
		{Key: "updateDescription", Value: nil},
	}

	// Process the event
	worker.ProcessEvent(event)

	// Assertion Correctness Check (Decoupled Null-Document Skip logic):
	// Since we corrected the logic bug to always skip update events with a nil fullDocument payload (regardless
	// of whether a incrementalStatsManager is set), we verify that currentGroup remains nil (event is gracefully skipped).
	// This prevents target database engines from encountering raw parser issues and writing garbage entries to DLQ.
	if worker.currentGroup != nil {
		t.Fatalf("expected event to be skipped (currentGroup == nil), but got currentGroup with %d operations", len(worker.currentGroup.Operations))
	}
}

func TestWorkerProcessEventUpdateWithNullFullDocumentAndIncrementalStatsManager(t *testing.T) {
	log := logger.New()
	ctx := context.Background()
	statsMgr := NewIncrementalStatsManager(log, 0, false)

	worker := NewWorker(
		1,             // id
		ctx,           // ctx
		log,           // logger
		nil,           // targetDB
		nil,           // collectionMap
		10,            // batch size
		false,         // forceOrdered
		nil,           // dlq
		nil,           // retryManager
		statsMgr,      // incrementalStatsManager
		false,         // groupOpsByDistinctID
		5*time.Minute, // flushInterval
		8192,          // batchingQueueSize
		2,             // batchWriteQueueSize
		NewFieldTransformer(false, false, false, log), // transformer
	)

	// Create an update event where fullDocument is nil
	event := bson.D{
		{Key: "operationType", Value: "update"},
		{Key: "ns", Value: bson.D{
			{Key: "db", Value: "testdb"},
			{Key: "coll", Value: "testcoll"},
		}},
		{Key: "documentKey", Value: bson.D{
			{Key: "_id", Value: "doc_123"},
		}},
		{Key: "fullDocument", Value: nil},
		{Key: "updateDescription", Value: nil},
	}

	// Process the event
	worker.ProcessEvent(event)

	// Verify that the event was skipped (currentGroup is nil)
	if worker.currentGroup != nil {
		t.Fatalf("expected event to be skipped (currentGroup == nil), but got currentGroup with %d operations", len(worker.currentGroup.Operations))
	}

	// Verify that "update-doc-missing" metric was incremented
	count := statsMgr.GetUpdatedThenDeleted()

	if count != 1 {
		t.Errorf("expected update-doc-missing metric count to be 1, got %v", count)
	}
}

// BenchmarkOldHashing measures the old way of hashing ObjectID
func BenchmarkOldHashing(b *testing.B) {
	id := primitive.NewObjectID()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		bytes := []byte(id.Hex())
		h := fnv.New32a()
		h.Write(bytes)
		_ = int(h.Sum32())
	}
}

// BenchmarkNewHashing measures the new way of hashing ObjectID
func BenchmarkNewHashing(b *testing.B) {
	id := primitive.NewObjectID()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		bytes := id[:]
		hash := uint32(2166136261)
		for _, v := range bytes {
			hash ^= uint32(v)
			hash *= 16777619
		}
		_ = int(hash)
	}
}

func TestPartitionTrackerCorrectness(t *testing.T) {
	log := logger.New()

	// Create a temporary file for the checkpoints
	tempDir, err := os.MkdirTemp("", "partition-tracker-test")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tempDir)

	checkpointPath := filepath.Join(tempDir, "resumeToken-test.json")

	// Instantiate PartitionTracker (threshold = 2, totalPartitions = 2)
	tracker := NewPartitionTracker(log, checkpointPath, 5*time.Minute, 2, 2)

	// Register 3 events for Partition 0
	token1, _ := bson.Marshal(bson.D{{Key: "_data", Value: "tok1"}})
	token2, _ := bson.Marshal(bson.D{{Key: "_data", Value: "tok2"}})
	token3, _ := bson.Marshal(bson.D{{Key: "_data", Value: "tok3"}})

	seq1 := tracker.Register(0, token1, time.Now())
	seq2 := tracker.Register(0, token2, time.Now())
	seq3 := tracker.Register(0, token3, time.Now())

	if seq1 != 1 || seq2 != 2 || seq3 != 3 {
		t.Errorf("expected sequential sequence numbers 1, 2, 3, got %d, %d, %d", seq1, seq2, seq3)
	}

	// Ack seq2 (out of order)
	tracker.Ack(0, seq2)

	// Verify no checkpoints have been saved yet (since seq1 is unacked)
	partition1Path := GetPartitionResumeTokenPath(checkpointPath, 0, 2)
	if _, err := os.Stat(partition1Path); err == nil {
		t.Error("expected checkpoint file to not exist when consecutive ack prefix is empty")
	}

	// Ack seq1 (now seq1 and seq2 are acked, but seq3 is unacked)
	tracker.Ack(0, seq1)

	// Verify checkpoint file exists and has tok2 as data (since it's the highest safe consecutive one)
	tokenDoc, err := LoadResumeToken(partition1Path)
	if err != nil {
		t.Fatalf("failed to load resume token: %v", err)
	}
	if tokenDoc == nil {
		t.Fatal("expected saved resume token to be non-nil")
	}
	docMap, ok := tokenDoc.(map[string]interface{})
	if !ok || docMap["_data"] != "tok2" {
		t.Errorf("expected checkpointed token value 'tok2', got %v", tokenDoc)
	}

	// Ack seq3
	tracker.Ack(0, seq3)

	// Force close / save
	tracker.Close()

	// Verify final checkpoint file now has tok3
	tokenDocFinal, err := LoadResumeToken(partition1Path)
	if err != nil {
		t.Fatalf("failed to load final resume token: %v", err)
	}
	docMapFinal, ok := tokenDocFinal.(map[string]interface{})
	if !ok || docMapFinal["_data"] != "tok3" {
		t.Errorf("expected final checkpointed token value 'tok3', got %v", tokenDocFinal)
	}
}

func TestPartitionTrackerSinglePartition(t *testing.T) {
	log := logger.New()

	// Create a temporary file for the checkpoints
	tempDir, err := os.MkdirTemp("", "partition-tracker-single-test")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tempDir)

	checkpointPath := filepath.Join(tempDir, "resumeToken-single-test.json")

	// Instantiate PartitionTracker for single partition (threshold = 1, totalPartitions = 1)
	tracker := NewPartitionTracker(log, checkpointPath, 5*time.Minute, 1, 1)

	token1, _ := bson.Marshal(bson.D{{Key: "_data", Value: "tok1"}})
	seq1 := tracker.Register(0, token1, time.Now())

	if seq1 != 1 {
		t.Errorf("expected sequence number 1, got %d", seq1)
	}

	// Ack seq1
	tracker.Ack(0, seq1)

	// Verify checkpoint file exists at the uniform partition path
	partition1Path := GetPartitionResumeTokenPath(checkpointPath, 0, 1)
	if _, err := os.Stat(partition1Path); os.IsNotExist(err) {
		t.Error("expected checkpoint file to exist at the uniform partition path")
	}

	// Load should load it successfully
	tokenDoc, err := LoadResumeToken(partition1Path)
	if err != nil {
		t.Fatalf("failed to load resume token: %v", err)
	}
	docMap, ok := tokenDoc.(map[string]interface{})
	if !ok || docMap["_data"] != "tok1" {
		t.Errorf("expected checkpointed token value 'tok1', got %v", tokenDoc)
	}

	// Force close / save
	tracker.Close()
}

func TestWorkerFlushCurrentGroupResetsIDs(t *testing.T) {
	log := logger.New()
	ctx := context.Background()

	worker := NewWorker(
		1,
		ctx,
		log,
		nil,
		nil,
		10,
		false,
		nil,
		nil,
		nil,
		true, // groupOpsByDistinctId
		5*time.Minute,
		8192,
		2,
		NewFieldTransformer(false, false, false, log),
	)

	// Process an event to establish active group ID cache status
	event1 := bson.D{
		{Key: "operationType", Value: "insert"},
		{Key: "ns", Value: bson.D{
			{Key: "db", Value: "testdb"},
			{Key: "coll", Value: "testcoll"},
		}},
		{Key: "documentKey", Value: bson.D{
			{Key: "_id", Value: "doc_abc"},
		}},
		{Key: "fullDocument", Value: bson.D{{Key: "a", Value: 1}}},
	}
	worker.ProcessEvent(event1)

	worker.mu.Lock()
	docHash1 := hashDocumentID("doc_abc")
	if !worker.currentGroupIDs[docHash1] {
		t.Errorf("expected doc_abc hash to be registered in currentGroupIDs")
	}

	// Flush current group manually (like a timeout flush)
	worker.flushCurrentGroup()
	if worker.currentGroup != nil {
		t.Errorf("expected currentGroup to be nil after flush")
	}
	if len(worker.currentGroupIDs) != 0 {
		t.Errorf("expected currentGroupIDs to be reset/empty after flush, got %d elements", len(worker.currentGroupIDs))
	}
	worker.mu.Unlock()
}

func TestWorkerConcurrencyStateSafety(t *testing.T) {
	log := logger.New()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	worker := NewWorker(
		1,
		ctx,
		log,
		nil,
		nil,
		10,
		false,
		nil,
		nil,
		nil,
		true, // groupOpsByDistinctId
		5*time.Minute,
		8192,
		2,
		NewFieldTransformer(false, false, false, log),
	)

	// Concurrently invoke ProcessEvent and manual flushes to verify Go race detector safety
	done := make(chan bool)
	go func() {
		for i := 0; i < 100; i++ {
			event := bson.D{
				{Key: "operationType", Value: "insert"},
				{Key: "ns", Value: bson.D{
					{Key: "db", Value: "testdb"},
					{Key: "coll", Value: "testcoll"},
				}},
				{Key: "documentKey", Value: bson.D{
					{Key: "_id", Value: i},
				}},
				{Key: "fullDocument", Value: bson.D{{Key: "val", Value: i}}},
			}
			worker.ProcessEvent(event)
		}
		done <- true
	}()

	go func() {
		for i := 0; i < 50; i++ {
			worker.mu.Lock()
			worker.flushCurrentGroup()
			worker.mu.Unlock()
			time.Sleep(1 * time.Millisecond)
		}
		done <- true
	}()

	// Wait for both concurrent thread processes to complete
	<-done
	<-done
}

func TestWorkerShutdownConcurrencyRaceSafety(t *testing.T) {
	log := logger.New()
	ctx := context.Background()

	worker := NewWorker(
		1,
		ctx,
		log,
		nil,
		nil,
		10,
		false,
		nil,
		nil,
		nil,
		false,
		5*time.Minute,
		8192,
		2,
		NewFieldTransformer(false, false, false, log),
	)

	// Keep the consumer loop active by pushing a dummy event to batchingQueue
	worker.batchingQueue <- bson.D{
		{Key: "operationType", Value: "insert"},
		{Key: "ns", Value: bson.D{{Key: "db", Value: "db"}, {Key: "coll", Value: "coll"}}},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: 1}}},
	}

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		time.Sleep(1 * time.Millisecond)
		// Triggers write to w.shutdownInProgress under lock
		worker.Shutdown()
	}()

	go func() {
		defer wg.Done()
		// Concurrently read the state to verify there are no races with target fields
		for i := 0; i < 100; i++ {
			_ = worker.isShutdownInProgress()
			time.Sleep(50 * time.Microsecond)
		}
	}()

	wg.Wait()
}

func TestWorkerTimeoutTickerFlush(t *testing.T) {
	log := logger.New()
	ctx := context.Background()
	statsMgr := NewIncrementalStatsManager(log, 0, false)

	worker := NewWorker(
		1,
		ctx,
		log,
		nil,
		nil,
		10,
		false,
		nil,
		nil,
		statsMgr,
		false,
		10*time.Millisecond, // very short timeout flush interval!
		8192,
		2,
		NewFieldTransformer(false, false, false, log),
	)

	// Process 1 operation to make w.currentGroup non-nil
	event := bson.D{
		{Key: "operationType", Value: "insert"},
		{Key: "ns", Value: bson.D{{Key: "db", Value: "db"}, {Key: "coll", Value: "coll"}}},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "doc_timeout_123"}}},
		{Key: "fullDocument", Value: bson.D{{Key: "foo", Value: "bar"}}},
	}
	worker.ProcessEvent(event)

	// Verify group is active
	worker.mu.Lock()
	isActive := worker.currentGroup != nil
	worker.mu.Unlock()
	if !isActive {
		t.Fatal("expected currentGroup to be active")
	}

	// Wait for the background eventLoop ticker to fire (e.g. 150ms is plenty of time for a 100ms ticker)
	time.Sleep(150 * time.Millisecond)

	// Verify group has been timeout-flushed to the write queue automatically!
	worker.mu.Lock()
	isNil := worker.currentGroup == nil
	worker.mu.Unlock()
	if !isNil {
		t.Errorf("expected currentGroup to be nil/flushed by background timeout ticker")
	}

	// Give background consumer thread a moment to drain and process the group
	time.Sleep(10 * time.Millisecond)

	processedCount := statsMgr.GetProcessedCount("insert")
	if processedCount != 1 {
		t.Errorf("expected processed group count to be 1, got %d", processedCount)
	}
}

func TestWorkerContextCancellationFlush(t *testing.T) {
	log := logger.New()
	ctx, cancel := context.WithCancel(context.Background())
	statsMgr := NewIncrementalStatsManager(log, 0, false)

	worker := NewWorker(
		1,
		ctx,
		log,
		nil,
		nil,
		10,
		false,
		nil,
		nil,
		statsMgr,
		false,
		5*time.Minute, // very large interval so it won't timeout flush
		8192,
		2,
		NewFieldTransformer(false, false, false, log),
	)

	// Process 1 operation to keep group active in memory
	event := bson.D{
		{Key: "operationType", Value: "insert"},
		{Key: "ns", Value: bson.D{{Key: "db", Value: "db"}, {Key: "coll", Value: "coll"}}},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: "doc_cancel_123"}}},
		{Key: "fullDocument", Value: bson.D{{Key: "foo", Value: "bar"}}},
	}
	worker.ProcessEvent(event)

	// Cancel the context!
	cancel()

	// Give background eventLoop thread a microsecond to detect cancellation and exit
	time.Sleep(50 * time.Millisecond)

	// Verify group has been successfully flushed upon cancellation!
	worker.mu.Lock()
	isNil := worker.currentGroup == nil
	worker.mu.Unlock()
	if !isNil {
		t.Errorf("expected currentGroup to be nil/flushed upon context cancellation")
	}

	// Give background consumer thread a moment to drain and process the group
	time.Sleep(50 * time.Millisecond)

	processedCount := statsMgr.GetProcessedCount("insert")
	if processedCount != 1 {
		t.Errorf("expected processed group count to be 1, got %d", processedCount)
	}
}

func TestWorkerSetPartitionTracker(t *testing.T) {
	log := logger.New()
	ctx := context.Background()

	worker := NewWorker(
		1,
		ctx,
		log,
		nil,
		nil,
		10,
		false,
		nil,
		nil,
		nil,
		false,
		5*time.Minute,
		8192,
		2,
		NewFieldTransformer(false, false, false, log),
	)

	tracker := NewPartitionTracker(log, "/tmp/dummy-checkpoint.json", 5*time.Minute, 2, 2)
	defer tracker.Close()

	// Test calling SetPartitionTracker under safe locks
	worker.SetPartitionTracker(tracker)

	worker.mu.Lock()
	if worker.partitionTracker != tracker {
		t.Errorf("expected partitionTracker to be successfully set")
	}
	worker.mu.Unlock()
}

func TestCollectionDropBSONParsing(t *testing.T) {
	// Create a raw drop change event
	eventDoc := bson.D{
		{Key: "operationType", Value: "drop"},
		{Key: "ns", Value: bson.D{
			{Key: "db", Value: "testdb"},
			{Key: "coll", Value: "testcoll"},
		}},
	}
	rawBytes, err := bson.Marshal(eventDoc)
	if err != nil {
		t.Fatalf("failed to marshal event: %v", err)
	}
	rawEvent := bson.Raw(rawBytes)

	// Validate our lookups match
	opTypeVal, err := rawEvent.LookupErr("operationType")
	if err != nil {
		t.Fatalf("failed to lookup operationType: %v", err)
	}
	if opTypeVal.Type != bson.TypeString || opTypeVal.StringValue() != "drop" {
		t.Errorf("expected drop, got %v", opTypeVal.StringValue())
	}

	var nsCtx string
	nsVal, nsErr := rawEvent.LookupErr("ns")
	if nsErr == nil && nsVal.Type == bson.TypeEmbeddedDocument {
		nsDoc := nsVal.Document()
		dbVal, dbErr := nsDoc.LookupErr("db")
		collVal, collErr := nsDoc.LookupErr("coll")
		if dbErr == nil && dbVal.Type == bson.TypeString && collErr == nil && collVal.Type == bson.TypeString {
			nsCtx = fmt.Sprintf(" %s.%s", dbVal.StringValue(), collVal.StringValue())
		}
	}

	expectedErrorMsg := "terminal failure: collection drop event detected in partition 0 testdb.testcoll"
	actualErrorMsg := fmt.Sprintf("terminal failure: collection drop event detected in partition 0%s", nsCtx)
	if actualErrorMsg != expectedErrorMsg {
		t.Errorf("expected error message %q, got %q", expectedErrorMsg, actualErrorMsg)
	}
}

func TestNonDMLGracefulSkipBSONParsing(t *testing.T) {
	// Create a raw DDL change event (e.g. dropIndexes)
	eventDoc := bson.D{
		{Key: "operationType", Value: "dropIndexes"},
		{Key: "ns", Value: bson.D{
			{Key: "db", Value: "testdb"},
			{Key: "coll", Value: "testcoll"},
		}},
	}
	rawBytes, err := bson.Marshal(eventDoc)
	if err != nil {
		t.Fatalf("failed to marshal event: %v", err)
	}
	rawEvent := bson.Raw(rawBytes)

	// Validate our operationType lookup matches
	opTypeVal, err := rawEvent.LookupErr("operationType")
	if err != nil {
		t.Fatalf("failed to lookup operationType: %v", err)
	}
	if opTypeVal.Type != bson.TypeString {
		t.Fatalf("expected string type, got %v", opTypeVal.Type)
	}

	opType := opTypeVal.StringValue()
	if opType != "insert" && opType != "update" && opType != "replace" && opType != "delete" {
		// Harmless non-DML skip path matches!
		if opType == "drop" {
			t.Errorf("expected non-drop skip matching, but got drop")
		}
	} else {
		t.Errorf("expected non-DML type, but got %q", opType)
	}
}

func TestIsDuplicateKeyError(t *testing.T) {
	testCases := []struct {
		code     int
		msg      string
		expected bool
	}{
		{code: 11000, msg: "some error", expected: true},
		{code: 0, msg: "Document already exists", expected: true},
		{code: 0, msg: "document already exists", expected: true},
		{code: 0, msg: "DOCUMENT ALREADY EXISTS", expected: true},
		{code: 0, msg: "E11000 duplicate key error collection", expected: true},
		{code: 0, msg: "e11000 duplicate key error", expected: true},
		{code: 0, msg: "duplicate key error index: _id_", expected: true},
		{code: 0, msg: "Duplicate Key Error", expected: true},
		{code: 0, msg: "connection reset by peer", expected: false},
		{code: 0, msg: "too much contention", expected: false},
		{code: 12345, msg: "random error", expected: false},
	}

	for _, tc := range testCases {
		res := isDuplicateKeyError(tc.code, tc.msg)
		if res != tc.expected {
			t.Errorf("isDuplicateKeyError(%d, %q) = %v; want %v", tc.code, tc.msg, res, tc.expected)
		}
	}
}

func TestWorkerProcessRawEventCompositeIDOrderPreserved(t *testing.T) {
	log := logger.New()
	ctx := context.Background()
	transformer := NewFieldTransformer(false, false, true, log)
	worker := NewWorker(
		1,
		ctx,
		log,
		nil,
		nil,
		10,
		false,
		nil,
		nil,
		nil,
		true,
		5*time.Minute,
		8192,
		2,
		transformer,
	)

	// 1. Valid composite document _id with non-alphabetical key order {z: 100, a: 200} is preserved natively in both CDC and Backfill.
	validCompositeID := bson.D{{Key: "z", Value: int32(100)}, {Key: "a", Value: int32(200)}}
	validFullDoc := bson.D{{Key: "_id", Value: validCompositeID}, {Key: "payload", Value: "test_data"}}
	validFullDocBytes, err := bson.Marshal(validFullDoc)
	if err != nil {
		t.Fatalf("failed to marshal validFullDoc: %v", err)
	}
	validEventBytes, err := bson.Marshal(bson.D{
		{Key: "operationType", Value: "insert"},
		{Key: "ns", Value: bson.D{{Key: "db", Value: "testdb"}, {Key: "coll", Value: "testcoll"}}},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: validCompositeID}}},
		{Key: "fullDocument", Value: bson.Raw(validFullDocBytes)},
	})
	if err != nil {
		t.Fatalf("failed to marshal validEvent: %v", err)
	}
	worker.ProcessEvent(QueueEvent{
		Event:       bson.Raw(validEventBytes),
		ReadTime:    time.Now(),
		StreamIndex: 0,
		SeqNum:      1,
	})

	// 2. Invalid composite document _id ($-prefixed key) with non-alphabetical key order {$z: 100, a: 200}
	// is converted to a deterministic string preserving slice order in both CDC and Backfill.
	compositeID := bson.D{{Key: "$z", Value: int32(100)}, {Key: "a", Value: int32(200)}}
	fullDoc := bson.D{{Key: "_id", Value: compositeID}, {Key: "payload", Value: "test_data"}}
	fullDocBytes, err := bson.Marshal(fullDoc)
	if err != nil {
		t.Fatalf("failed to marshal fullDoc: %v", err)
	}

	rawEventBytes, err := bson.Marshal(bson.D{
		{Key: "operationType", Value: "insert"},
		{Key: "ns", Value: bson.D{{Key: "db", Value: "testdb"}, {Key: "coll", Value: "testcoll"}}},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: compositeID}}},
		{Key: "fullDocument", Value: bson.Raw(fullDocBytes)},
	})
	if err != nil {
		t.Fatalf("failed to marshal rawEvent: %v", err)
	}

	queueEvent := QueueEvent{
		Event:       bson.Raw(rawEventBytes),
		ReadTime:    time.Now(),
		StreamIndex: 0,
		SeqNum:      2,
	}

	worker.ProcessEvent(queueEvent)

	worker.mu.Lock()
	defer worker.mu.Unlock()

	if worker.currentGroup == nil || len(worker.currentGroup.Operations) != 2 {
		t.Fatalf("expected currentGroup with 2 operations, got %v", worker.currentGroup)
	}

	validOp := worker.currentGroup.Operations[0]
	if gotValidID, ok := validOp.DocumentID.(bson.D); !ok || len(gotValidID) != 2 || gotValidID[0].Key != "z" || gotValidID[1].Key != "a" {
		t.Errorf("expected valid composite DocumentID to remain bson.D [{z 100} {a 200}], got %T %v", validOp.DocumentID, validOp.DocumentID)
	}
	validBackfilled, err := transformer.Transform(validFullDoc, "testdb", "testcoll", nil)
	if err != nil {
		t.Fatalf("Backfill Transform(valid) failed: %v", err)
	}
	if gotBackfillValidID, ok := validBackfilled.(bson.D)[0].Value.(bson.D); !ok || len(gotBackfillValidID) != 2 || gotBackfillValidID[0].Key != "z" || gotBackfillValidID[1].Key != "a" {
		t.Errorf("Backfill valid composite ID mismatch: got %T %v", validBackfilled.(bson.D)[0].Value, validBackfilled.(bson.D)[0].Value)
	}

	op := worker.currentGroup.Operations[1]
	expectedID := `_converted:document:{"$z":100,"a":200}`
	if op.DocumentID != expectedID {
		t.Errorf("expected converted DocumentID to be %s (slice order preserved), got %v", expectedID, op.DocumentID)
	}

	// Verify Backfill produces the exact same converted string for the same document
	backfillDoc := bson.D{{Key: "_id", Value: compositeID}, {Key: "payload", Value: "test_data"}}
	backfilled, err := transformer.Transform(backfillDoc, "testdb", "testcoll", nil)
	if err != nil {
		t.Fatalf("Backfill Transform failed: %v", err)
	}
	backfilledDoc := backfilled.(bson.D)
	if backfilledDoc[0].Value != expectedID {
		t.Errorf("Backfill transformed ID mismatch: want %s, got %v", expectedID, backfilledDoc[0].Value)
	}
}

func TestParseBsonDChangeEvent(t *testing.T) {
	compositeID := bson.D{{Key: "z", Value: int32(100)}, {Key: "a", Value: int32(200)}}
	fullDoc := bson.D{{Key: "_id", Value: compositeID}, {Key: "payload", Value: "test_data"}}
	event := bson.D{
		{Key: "operationType", Value: "insert"},
		{Key: "ns", Value: bson.D{{Key: "db", Value: "testdb"}, {Key: "coll", Value: "testcoll"}}},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: compositeID}}},
		{Key: "fullDocument", Value: fullDoc},
		{Key: "clusterTime", Value: primitive.Timestamp{T: 1700000000, I: 1}},
	}

	ce, err := parseBsonDChangeEvent(event)
	if err != nil {
		t.Fatalf("parseBsonDChangeEvent failed: %v", err)
	}
	if ce.OpType != "insert" {
		t.Errorf("expected OpType insert, got %s", ce.OpType)
	}
	if ce.DBName != "testdb" || ce.CollName != "testcoll" {
		t.Errorf("expected testdb.testcoll, got %s.%s", ce.DBName, ce.CollName)
	}
	docIDD, ok := ce.DocID.(bson.D)
	if !ok {
		t.Fatalf("expected DocID to be bson.D, got %T", ce.DocID)
	}
	if len(docIDD) != 2 || docIDD[0].Key != "z" || docIDD[1].Key != "a" {
		t.Errorf("expected composite key order [z, a] preserved, got %v", docIDD)
	}
	if ce.EventTime.Unix() != 1700000000 {
		t.Errorf("expected EventTime unix 1700000000, got %v", ce.EventTime.Unix())
	}
}

type blockingChangeStreamSource struct {
	enteredOnce sync.Once
	enteredNext chan struct{}
	sawCancel   chan struct{}
	allowExit   chan struct{}
	exitOnce    sync.Once

	events       []bson.Raw
	eventIdx     int
	resumeToken  bson.Raw
	resumeTokens []bson.Raw

	// Simulate driver cursor field cleared concurrently by Stream.Close after Start returns.
	cursorOpen bool
	err        error
	exited     atomic.Bool
	nextCalls  atomic.Int64
}

func newBlockingChangeStreamSource() *blockingChangeStreamSource {
	return &blockingChangeStreamSource{
		enteredNext: make(chan struct{}),
		sawCancel:   make(chan struct{}),
		allowExit:   make(chan struct{}),
		cursorOpen:  true,
	}
}

func (s *blockingChangeStreamSource) Next(ctx context.Context) bool {
	s.nextCalls.Add(1)
	if s.eventIdx < len(s.events) {
		s.eventIdx++
		return true
	}
	s.enteredOnce.Do(func() {
		close(s.enteredNext)
	})
	<-ctx.Done()
	close(s.sawCancel)
	<-s.allowExit

	// Mirrors mongo.(*ChangeStream).loopNext accessing cs.cursor after ctx cancellation.
	if !s.cursorOpen {
		panic("cursor accessed concurrently after Close")
	}
	s.err = ctx.Err()
	s.exited.Store(true)
	return false
}

func (s *blockingChangeStreamSource) Err() error { return s.err }
func (s *blockingChangeStreamSource) CurrentRaw() bson.Raw {
	if s.eventIdx > 0 && s.eventIdx <= len(s.events) {
		return s.events[s.eventIdx-1]
	}
	return nil
}
func (s *blockingChangeStreamSource) ResumeToken() bson.Raw {
	if s.eventIdx > 0 && s.eventIdx <= len(s.resumeTokens) {
		return s.resumeTokens[s.eventIdx-1]
	}
	return s.resumeToken
}

func (s *blockingChangeStreamSource) closeCursor() {
	s.cursorOpen = false
}

func (s *blockingChangeStreamSource) release() {
	s.exitOnce.Do(func() {
		close(s.allowExit)
	})
}

func TestEventDistributorStartWaitsForReadersBeforeReturning(t *testing.T) {
	log := logger.New()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := &config.Config{
		IncrementalIncomingQueueSize:   16,
		IncrementalProcessingQueueSize: 16,
		RetryConfig: config.RetryConfig{
			MaxRetries:  1,
			BaseDelayMs: 1,
			MaxDelayMs:  10,
		},
	}

	fakeStream := newBlockingChangeStreamSource()
	t.Cleanup(fakeStream.release)

	resumePath := filepath.Join(t.TempDir(), "resumeToken.json")
	d := NewEventDistributor(
		ctx,
		nil,
		nil,
		nil,
		make([]*mongo.ChangeStream, 1),
		log,
		resumePath,
		5*time.Minute,
		10,
		1,
		10,
		false,
		50*time.Millisecond,
		cfg,
		nil,
		nil,
		false,
	)
	d.streamSources = []changeStreamSource{fakeStream}

	startDone := make(chan error, 1)
	go func() {
		err := d.Start()
		// Replicates replicateChangeStreams defer stream.Close(ctx) running immediately after Start returns.
		fakeStream.closeCursor()
		startDone <- err
	}()

	waitSignal(t, fakeStream.enteredNext, "reader goroutine to enter Next")

	cancel()

	waitSignal(t, fakeStream.sawCancel, "reader goroutine to observe cancellation")

	// Start must not return until the active reader goroutine has exited Next.
	select {
	case err := <-startDone:
		t.Fatalf("EventDistributor.Start returned prematurely before reader exited (err=%v)", err)
	case <-time.After(30 * time.Millisecond):
	}

	fakeStream.release()

	if err := waitErr(t, startDone, "EventDistributor.Start to return"); err != nil {
		t.Fatalf("EventDistributor.Start returned unexpected error: %v", err)
	}

	if !fakeStream.exited.Load() {
		t.Fatal("expected reader goroutine to have exited before Start returned")
	}
}

func mustMarshalChangeEvent(t *testing.T, opType, docID string, withFullDoc bool, vals ...int32) bson.Raw {
	t.Helper()
	doc := bson.D{
		{Key: "operationType", Value: opType},
		{Key: "ns", Value: bson.D{{Key: "db", Value: "src"}, {Key: "coll", Value: "items"}}},
		{Key: "documentKey", Value: bson.D{{Key: "_id", Value: docID}}},
		{Key: "wallTime", Value: time.Now()},
	}
	if withFullDoc {
		val := int32(42)
		if len(vals) > 0 {
			val = vals[0]
		}
		doc = append(doc, bson.E{
			Key:   "fullDocument",
			Value: bson.D{{Key: "_id", Value: docID}, {Key: "val", Value: val}},
		})
	}
	raw, err := bson.Marshal(doc)
	if err != nil {
		t.Fatalf("bson.Marshal(%s event %s): %v", opType, docID, err)
	}
	return raw
}

func mustMarshalInsertEvent(t *testing.T, docID string) bson.Raw {
	t.Helper()
	return mustMarshalChangeEvent(t, "insert", docID, true)
}

func TestEventDistributorKeepsQueuesRegisteredUntilWorkersDrain(t *testing.T) {
	distLog, distBuf := newBufferedLogger()
	statsLog, statsBuf := newBufferedLogger()
	sm := NewIncrementalStatsManager(statsLog, time.Hour, false)

	insertGate := newTestGate(t)
	var gateOnce sync.Once
	_, targetDB := newMockDBPair(t, nil, func(_ context.Context, cmdName string, _ bson.Raw, docSeqLen int) bson.D {
		if cmdName == "insert" {
			gateOnce.Do(insertGate.enter)
			return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(docSeqLen)}}
		}
		return bson.D{{Key: "ok", Value: 1}}
	})

	fakeStream := newBlockingChangeStreamSource()
	fakeStream.events = []bson.Raw{
		mustMarshalInsertEvent(t, "doc_1"),
		mustMarshalInsertEvent(t, "doc_2"),
		mustMarshalInsertEvent(t, "doc_3"),
		mustMarshalInsertEvent(t, "doc_4"),
	}
	fakeStream.resumeToken = mustMarshalResumeToken(t, "tok_1")

	cfg := newBaseTestConfig(0)
	cfg.IncrementalIncomingQueueSize = 1
	cfg.IncrementalProcessingQueueSize = 1
	cfg.IncrementalWriteBatchSize = 1
	cfg.IncrementalWorkerCount = 1

	run := startDistributor(t, distLog, targetDB, cfg, sm, nil, fakeStream)
	t.Cleanup(insertGate.release)

	// Wait until all 4 events occupy distinct pipeline stages:
	// 1 blocked in target insert, 1 filling batchWriteQueue (cap 1),
	// 1 blocking eventLoop in pushToBatchWriteQueue, and 1 queued in batchingQueue (cap 1).
	run.waitSignalOrExit(t, insertGate.entered, "target insert to block")
	waitSignal(t, fakeStream.enteredNext, "reader to deliver all 4 events")
	if !pollCondition(5*time.Second, func() bool {
		c, _ := sm.TelemetryCounters()
		if c.EventsRead != 4 || c.EventsReceived != 3 || c.InFlightEvents != 4 {
			return false
		}
		statsBuf.Reset()
		sm.ReportStats()
		return strings.Contains(statsBuf.String(), "Batching: [avg: 100.0%")
	}) {
		c, _ := sm.TelemetryCounters()
		t.Fatalf("pipeline did not reach 4 in-flight steady state: counters=%+v stats=\n%s", c, statsBuf.String())
	}

	// Cancel ctx and release the reader so Start() passes readerWg.Wait() and enters worker.Shutdown().
	run.cancel()
	waitSignal(t, fakeStream.sawCancel, "reader to observe cancellation")
	fakeStream.release()

	if !pollCondition(5*time.Second, func() bool {
		return strings.Contains(distBuf.String(), "Shutting down workers...")
	}) {
		t.Fatalf("timed out waiting for worker shutdown to begin; logs:\n%s", distBuf.String())
	}
	run.assertStillRunning(t, "worker drain was blocked")

	// While workers are draining, queues must remain registered so queued events stay counted
	// in InFlightEvents and ReportStats logs live queue fullness instead of N/A.
	if c, _ := sm.TelemetryCounters(); c.InFlightEvents != 4 {
		t.Errorf("during worker drain: InFlightEvents = %d, want 4 (counters=%+v)", c.InFlightEvents, c)
	}
	statsBuf.Reset()
	sm.ReportStats()
	duringDrainStats := statsBuf.String()
	if strings.Contains(duringDrainStats, "Queue Fullness: N/A") || !strings.Contains(duringDrainStats, "Queue Fullness: Ingest:") {
		t.Errorf("during worker drain: ReportStats() expected live queue fullness, got:\n%s", duringDrainStats)
	}

	// Unblock target insert so workers finish draining and Start() returns cleanly.
	insertGate.release()
	if err := run.waitFinish(t); err != nil {
		t.Fatalf("EventDistributor.Start() = %v, want nil", err)
	}

	if c, _ := sm.TelemetryCounters(); c.InFlightEvents != 0 {
		t.Errorf("after Start returns: InFlightEvents = %d, want 0 (counters=%+v)", c.InFlightEvents, c)
	}
	statsBuf.Reset()
	sm.ReportStats()
	if !strings.Contains(statsBuf.String(), "Queue Fullness: N/A") {
		t.Errorf("after Start returns: ReportStats() missing %q, got:\n%s", "Queue Fullness: N/A", statsBuf.String())
	}
}

func TestPartitionTrackerFlushStampsCDCCheckpointSource(t *testing.T) {
	t.Run("threshold flush with real eventTime stamps cdc_checkpoint and triggers HasCDCAdvanced", func(t *testing.T) {
		tmpDir := t.TempDir()
		globalPath := filepath.Join(tmpDir, "resumeToken-global.json")
		tracker := NewPartitionTracker(newDiscardLogger(), globalPath, 5*time.Minute, 1, 2)
		eventTS := time.Date(2026, 6, 3, 14, 0, 0, 0, time.UTC)

		tokRaw, err := bson.Marshal(bson.D{{Key: "_data", Value: "tok-real-ts"}})
		if err != nil {
			t.Fatalf("bson.Marshal failed: %v", err)
		}
		seq := tracker.Register(0, tokRaw, eventTS)
		tracker.Ack(0, seq)

		partPath := GetPartitionResumeTokenPath(globalPath, 0, 2)
		rt := mustReadResumeTokenFile(t, partPath)
		if rt.Source != ResumeTokenSourceCDCCheckpoint {
			t.Errorf("Source = %q, want %q", rt.Source, ResumeTokenSourceCDCCheckpoint)
		}
		if !rt.Timestamp.Equal(eventTS) {
			t.Errorf("Timestamp = %v, want %v", rt.Timestamp, eventTS)
		}

		adv, reason, err := HasCDCAdvanced(globalPath)
		if err != nil {
			t.Fatalf("HasCDCAdvanced failed: %v", err)
		}
		if !adv || reason == "" {
			t.Errorf("HasCDCAdvanced = (%v, %q), want (true, non-empty)", adv, reason)
		}
	})

	t.Run("Close flush with zero eventTime still stamps cdc_checkpoint and triggers HasCDCAdvanced", func(t *testing.T) {
		tmpDir := t.TempDir()
		globalPath := filepath.Join(tmpDir, "resumeToken-global.json")
		tracker := NewPartitionTracker(newDiscardLogger(), globalPath, 5*time.Minute, 10, 2)

		tokRaw, err := bson.Marshal(bson.D{{Key: "_data", Value: "tok-zero-ts"}})
		if err != nil {
			t.Fatalf("bson.Marshal failed: %v", err)
		}
		seq := tracker.Register(1, tokRaw, time.Time{})
		tracker.Ack(1, seq)
		tracker.Close()

		partPath := GetPartitionResumeTokenPath(globalPath, 1, 2)
		rt := mustReadResumeTokenFile(t, partPath)
		if rt.Source != ResumeTokenSourceCDCCheckpoint {
			t.Errorf("Source = %q, want %q", rt.Source, ResumeTokenSourceCDCCheckpoint)
		}
		if !rt.Timestamp.IsZero() {
			t.Errorf("Timestamp = %v, want zero", rt.Timestamp)
		}

		adv, reason, err := HasCDCAdvanced(globalPath)
		if err != nil {
			t.Fatalf("HasCDCAdvanced failed: %v", err)
		}
		if !adv || reason == "" {
			t.Errorf("HasCDCAdvanced = (%v, %q), want (true, non-empty)", adv, reason)
		}
	})
}

func TestStatsTrackingDLQPropagatesErrorsAndSkipsStatsOnFailure(t *testing.T) {
	t.Run("WriteFailed_propagates_error", func(t *testing.T) {
		writeFailedErr := errors.New("disk full")
		underlying := &mockDLQ{writeFailedErr: writeFailedErr}
		sm := NewIncrementalStatsManager(newDiscardLogger(), time.Hour, false)
		dlq := &statsTrackingDLQ{
			underlyingDlq:           underlying,
			incrementalStatsManager: sm,
		}

		err := dlq.WriteFailed("src", "items", "doc_1", errors.New("rejected"), "incremental", "insert", nil, time.Now())
		if !errors.Is(err, writeFailedErr) {
			t.Fatalf("WriteFailed() error = %v, want %v", err, writeFailedErr)
		}
		if got := underlying.failedCalls.Load(); got != 1 {
			t.Errorf("underlying.failedCalls = %d, want 1", got)
		}
		if got := underlying.Count(); got != 0 {
			t.Errorf("underlying.Count() = %d, want 0", got)
		}
	})

	t.Run("WriteResolved_propagates_error_without_incrementing_resolved_count", func(t *testing.T) {
		writeResolvedErr := errors.New("read-only DLQ")
		underlying := &mockDLQ{writeResolvedErr: writeResolvedErr}
		sm := NewIncrementalStatsManager(newDiscardLogger(), time.Hour, false)
		dlq := &statsTrackingDLQ{
			underlyingDlq:           underlying,
			incrementalStatsManager: sm,
		}

		err := dlq.WriteResolved("src", "items", "doc_1", "incremental", time.Now())
		if !errors.Is(err, writeResolvedErr) {
			t.Fatalf("WriteResolved() error = %v, want %v", err, writeResolvedErr)
		}
		if got := sm.ResolvedCount(); got != 0 {
			t.Errorf("ResolvedCount() = %d, want 0", got)
		}
		if got := underlying.resolvedCalls.Load(); got != 1 {
			t.Errorf("underlying.resolvedCalls = %d, want 1", got)
		}
	})

	t.Run("WriteResolved_handles_nil_stats_manager_and_increments_when_set", func(t *testing.T) {
		underlying := &mockDLQ{}
		nilStatsDLQ := &statsTrackingDLQ{
			underlyingDlq:           underlying,
			incrementalStatsManager: nil,
		}
		if err := nilStatsDLQ.WriteResolved("src", "items", "doc_1", "incremental", time.Now()); err != nil {
			t.Fatalf("WriteResolved() with nil stats manager error = %v", err)
		}

		sm := NewIncrementalStatsManager(newDiscardLogger(), time.Hour, false)
		withStatsDLQ := &statsTrackingDLQ{
			underlyingDlq:           underlying,
			incrementalStatsManager: sm,
		}
		if err := withStatsDLQ.WriteResolved("src", "items", "doc_2", "incremental", time.Now()); err != nil {
			t.Fatalf("WriteResolved() error = %v", err)
		}
		if got := sm.ResolvedCount(); got != 1 {
			t.Errorf("ResolvedCount() = %d, want 1", got)
		}
	})
}

type distributorRun struct {
	dist    *EventDistributor
	cancel  context.CancelFunc
	sources []changeStreamSource
	done    chan struct{}
	err     error
}

func startDistributor(t *testing.T, log *logger.Logger, targetDB *db.MongoDB, cfg *config.Config, sm *IncrementalStatsManager, dlq DLQ, sources ...changeStreamSource) *distributorRun {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	d := newTestEventDistributor(t, ctx, log, targetDB, cfg, sm, sources...)
	if dlq != nil {
		d.dlq = dlq
	}
	return launchDistributor(t, d, cancel, sources...)
}

func launchDistributor(t *testing.T, d *EventDistributor, cancel context.CancelFunc, sources ...changeStreamSource) *distributorRun {
	t.Helper()
	r := &distributorRun{
		dist:    d,
		cancel:  cancel,
		sources: sources,
		done:    make(chan struct{}),
	}
	go func() {
		defer close(r.done)
		r.err = d.Start()
	}()
	t.Cleanup(func() {
		cancel()
		r.releaseSources()
		select {
		case <-r.done:
		case <-time.After(5 * time.Second):
		}
	})
	return r
}

func (r *distributorRun) releaseSources() {
	for _, src := range r.sources {
		if bs, ok := src.(*blockingChangeStreamSource); ok {
			bs.release()
		}
	}
}

func (r *distributorRun) waitFinish(t *testing.T) error {
	t.Helper()
	waitSignal(t, r.done, "EventDistributor.Start() to return")
	return r.err
}

func (r *distributorRun) stopAndWait(t *testing.T) error {
	t.Helper()
	r.cancel()
	r.releaseSources()
	return r.waitFinish(t)
}

func (r *distributorRun) waitSignalOrExit(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case <-ch:
	case <-r.done:
		t.Fatalf("EventDistributor.Start() exited prematurely before %s (err=%v)", what, r.err)
	case <-timer.C:
		t.Fatalf("timed out waiting for %s", what)
	}
}

func (r *distributorRun) assertStillRunning(t *testing.T, what string) {
	t.Helper()
	select {
	case <-r.done:
		t.Fatalf("EventDistributor.Start() returned prematurely while %s (err=%v)", what, r.err)
	default:
	}
}

func TestEventDistributorStartReturnsErrorWhenDLQWriteFailedFails(t *testing.T) {
	t.Run("active_replication", func(t *testing.T) {
		log := newDiscardLogger()
		sm := NewIncrementalStatsManager(log, time.Hour, false)
		diskErr := errors.New("disk full")
		dlq := &mockDLQ{
			filePath:       filepath.Join(t.TempDir(), "dlq.jsonl"),
			writeFailedErr: diskErr,
		}

		_, targetDB := newMockDBPair(t, nil, func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
			if cmdName == "insert" {
				return mockCommandError(2, "BadValue", "invalid document")
			}
			return bson.D{{Key: "ok", Value: 1}}
		})

		fakeStream := newBlockingChangeStreamSource()
		fakeStream.events = []bson.Raw{mustMarshalInsertEvent(t, "doc_1")}

		cfg := newBaseTestConfig(0)
		cfg.IncrementalWriteBatchSize = 1
		cfg.IncrementalWorkerCount = 1

		run := startDistributor(t, log, targetDB, cfg, sm, dlq, fakeStream)
		run.waitSignalOrExit(t, fakeStream.sawCancel, "stream cancel on DLQ WriteFailed error")
		fakeStream.release()

		startErr := run.waitFinish(t)
		if !errors.Is(startErr, diskErr) {
			t.Fatalf("EventDistributor.Start() error = %v, want %v", startErr, diskErr)
		}
		if active, ok := sm.ActiveFailedCount(); !ok || active != 0 {
			t.Errorf("ActiveFailedCount() = (%d, %t), want (0, true)", active, ok)
		}
		if got := sm.GetDLQCount("insert"); got != 0 {
			t.Errorf("GetDLQCount(\"insert\") = %d, want 0", got)
		}
		if counters, _ := sm.TelemetryCounters(); counters.EventsFailed != 1 {
			t.Errorf("TelemetryCounters().EventsFailed = %d, want 1", counters.EventsFailed)
		}
	})

	t.Run("during_worker_shutdown_drain", func(t *testing.T) {
		distLog, distBuf := newBufferedLogger()
		sm := NewIncrementalStatsManager(newDiscardLogger(), time.Hour, false)
		diskErr := errors.New("disk full during drain")
		dlq := &mockDLQ{
			filePath:       filepath.Join(t.TempDir(), "dlq.jsonl"),
			writeFailedErr: diskErr,
		}

		gate := newTestGate(t)
		var insertCalls atomic.Int32
		_, targetDB := newMockDBPair(t, nil, func(_ context.Context, cmdName string, _ bson.Raw, docSeqLen int) bson.D {
			if cmdName == "insert" {
				if insertCalls.Add(1) == 1 {
					gate.enter()
					return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(docSeqLen)}}
				}
				return mockCommandError(2, "BadValue", "invalid document")
			}
			return bson.D{{Key: "ok", Value: 1}}
		})

		fakeStream := newBlockingChangeStreamSource()
		fakeStream.events = []bson.Raw{
			mustMarshalInsertEvent(t, "doc_1"),
			mustMarshalInsertEvent(t, "doc_2"),
		}

		cfg := newBaseTestConfig(0)
		cfg.IncrementalWriteBatchSize = 1
		cfg.IncrementalWorkerCount = 1

		run := startDistributor(t, distLog, targetDB, cfg, sm, dlq, fakeStream)
		t.Cleanup(gate.release)

		// Wait until doc_1 is blocked in target insert and doc_2 has been queued in the worker.
		run.waitSignalOrExit(t, gate.entered, "worker to enter target insert")
		waitSignal(t, fakeStream.enteredNext, "reader to deliver both events")
		if !pollCondition(5*time.Second, func() bool {
			c, _ := sm.TelemetryCounters()
			return c.EventsReceived == 2
		}) {
			c, _ := sm.TelemetryCounters()
			t.Fatalf("worker did not receive both events before shutdown: counters=%+v", c)
		}

		// Cancel external d.ctx first and release the stream so Start() exits its main loop
		// with nil error and enters defer worker.Shutdown() drain.
		run.cancel()
		waitSignal(t, fakeStream.sawCancel, "reader to observe external cancellation")
		fakeStream.release()
		if !pollCondition(5*time.Second, func() bool {
			return strings.Contains(distBuf.String(), "Shutting down workers...")
		}) {
			t.Fatalf("timed out waiting for EventDistributor.Start() to enter worker shutdown; logs:\n%s", distBuf.String())
		}
		run.assertStillRunning(t, "worker drain was blocked")
		if got := dlq.failedCalls.Load(); got != 0 {
			t.Fatalf("dlq.failedCalls before unblocking drain = %d, want 0", got)
		}

		// Unblock doc_1 so worker drains doc_2 under the shutdown write context, hitting
		// target insert failure and mockDLQ.WriteFailed error during worker.Shutdown().
		gate.release()

		startErr := run.waitFinish(t)
		if !errors.Is(startErr, diskErr) {
			t.Fatalf("EventDistributor.Start() error = %v, want %v", startErr, diskErr)
		}
		if got := dlq.failedCalls.Load(); got != 1 {
			t.Errorf("dlq.failedCalls = %d, want 1", got)
		}
		if active, ok := sm.ActiveFailedCount(); !ok || active != 0 {
			t.Errorf("ActiveFailedCount() = (%d, %t), want (0, true)", active, ok)
		}
		if got := sm.GetDLQCount("insert"); got != 0 {
			t.Errorf("GetDLQCount(\"insert\") = %d, want 0", got)
		}
		if counters, _ := sm.TelemetryCounters(); counters.EventsFailed != 2 {
			t.Errorf("TelemetryCounters().EventsFailed = %d, want 2", counters.EventsFailed)
		}
	})
}

func TestEventDistributorStartReturnsErrorWhenDLQWriteResolvedFails(t *testing.T) {
	log := newDiscardLogger()
	dlqPath := filepath.Join(t.TempDir(), "dlq.jsonl")
	mustSeedDLQFailed(t, dlqPath, "src", "items", "incremental", "insert", "doc_1")

	sm := NewIncrementalStatsManager(log, time.Hour, false)
	readonlyErr := errors.New("read-only DLQ")
	dlq := &mockDLQ{
		filePath:         dlqPath,
		writeResolvedErr: readonlyErr,
	}

	_, targetDB := newMockDBPair(t, nil, func(_ context.Context, cmdName string, _ bson.Raw, docSeqLen int) bson.D {
		if cmdName == "insert" {
			return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(docSeqLen)}}
		}
		return bson.D{{Key: "ok", Value: 1}}
	})

	fakeStream := newBlockingChangeStreamSource()
	fakeStream.events = []bson.Raw{mustMarshalInsertEvent(t, "doc_1")}

	cfg := newBaseTestConfig(0)
	cfg.IncrementalWriteBatchSize = 1
	cfg.IncrementalWorkerCount = 1

	run := startDistributor(t, log, targetDB, cfg, sm, dlq, fakeStream)
	run.waitSignalOrExit(t, fakeStream.sawCancel, "stream cancel on DLQ WriteResolved error")
	fakeStream.release()

	startErr := run.waitFinish(t)
	if !errors.Is(startErr, readonlyErr) {
		t.Fatalf("EventDistributor.Start() error = %v, want %v", startErr, readonlyErr)
	}
	if active, ok := sm.ActiveFailedCount(); !ok || active != 1 {
		t.Errorf("ActiveFailedCount() = (%d, %t), want (1, true)", active, ok)
	}
	if got := sm.ResolvedCount(); got != 0 {
		t.Errorf("ResolvedCount() = %d, want 0", got)
	}
}

func assertSavedResumeToken(t *testing.T, partPath, want string) {
	t.Helper()
	tokenDoc, err := LoadResumeTokenReadOnly(partPath)
	if err != nil {
		t.Fatalf("LoadResumeTokenReadOnly(%s) error = %v", partPath, err)
	}
	docMap, ok := tokenDoc.(map[string]interface{})
	if !ok || docMap["_data"] != want {
		t.Fatalf("saved resume token at %s = %v, want _data=%q", partPath, tokenDoc, want)
	}
}

type blockingResolveDLQ struct {
	*mockDLQ
	*testGate
}

func newBlockingResolveDLQ(t *testing.T, filePath string) *blockingResolveDLQ {
	t.Helper()
	return &blockingResolveDLQ{
		mockDLQ:  &mockDLQ{filePath: filePath},
		testGate: newTestGate(t),
	}
}

func (b *blockingResolveDLQ) WriteResolved(sourceDB, sourceCollection string, documentID interface{}, phase string, eventTime time.Time) error {
	b.enter()
	return b.mockDLQ.WriteResolved(sourceDB, sourceCollection, documentID, phase, eventTime)
}

func mustMarshalResumeToken(t *testing.T, data string) bson.Raw {
	t.Helper()
	raw, err := bson.Marshal(bson.D{{Key: "_data", Value: data}})
	if err != nil {
		t.Fatalf("bson.Marshal(token %s): %v", data, err)
	}
	return raw
}

func TestEventDistributorWithholdsAckOnMidBatchCancel(t *testing.T) {
	log := newDiscardLogger()
	sm := NewIncrementalStatsManager(log, time.Hour, false)
	dlq := &mockDLQ{filePath: filepath.Join(t.TempDir(), "dlq.jsonl")}

	doc2Blocked := make(chan struct{})
	var doc2Once sync.Once
	var insertCalls atomic.Int32

	_, targetDB := newMockDBPair(t, nil, func(ctx context.Context, cmdName string, _ bson.Raw, docSeqLen int) bson.D {
		if cmdName == "insert" {
			if insertCalls.Add(1) == 1 {
				return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(docSeqLen)}}
			}
			doc2Once.Do(func() { close(doc2Blocked) })
			<-ctx.Done()
			return nil
		}
		return bson.D{{Key: "ok", Value: 1}}
	})

	fakeStream := newBlockingChangeStreamSource()
	fakeStream.events = []bson.Raw{
		mustMarshalInsertEvent(t, "doc_1"),
		mustMarshalInsertEvent(t, "doc_2"),
	}
	fakeStream.resumeTokens = []bson.Raw{
		mustMarshalResumeToken(t, "tok_1"),
		mustMarshalResumeToken(t, "tok_2"),
	}

	cfg := newBaseTestConfig(0)
	cfg.IncrementalWriteBatchSize = 1
	cfg.IncrementalWorkerCount = 1
	cfg.SaveThreshold = 1

	run := startDistributor(t, log, targetDB, cfg, sm, dlq, fakeStream)
	partPath := GetPartitionResumeTokenPath(run.dist.resumeTokenPath, 0, 1)

	run.waitSignalOrExit(t, doc2Blocked, "doc_2 write to block")
	if !pollCondition(5*time.Second, func() bool {
		_, err := os.Stat(partPath)
		return err == nil
	}) {
		t.Fatalf("timed out waiting for tok_1 checkpoint at %s", partPath)
	}

	run.cancel()
	waitSignal(t, fakeStream.sawCancel, "stream cancel")
	fakeStream.release()

	if err := run.waitFinish(t); err != nil {
		t.Fatalf("EventDistributor.Start() = %v, want nil", err)
	}
	if got := dlq.failedCalls.Load(); got != 0 {
		t.Errorf("dlq.failedCalls = %d, want 0 on mid-batch cancel", got)
	}
	assertSavedResumeToken(t, partPath, "tok_1")
}

func enterShutdownDrain(
	t *testing.T,
	targetDB *db.MongoDB,
	cfg *config.Config,
	dlq *blockingResolveDLQ,
	drainTimeout time.Duration,
	events, tokens []bson.Raw,
) (*distributorRun, string) {
	t.Helper()
	distLog, distBuf := newBufferedLogger()
	sm := NewIncrementalStatsManager(newDiscardLogger(), time.Hour, false)

	fakeStream := newBlockingChangeStreamSource()
	fakeStream.events = events
	fakeStream.resumeTokens = tokens

	ctx, cancel := context.WithCancel(t.Context())
	d := newTestEventDistributor(t, ctx, distLog, targetDB, cfg, sm, fakeStream)
	d.dlq = dlq
	d.shutdownDrainTimeout = drainTimeout
	partPath := GetPartitionResumeTokenPath(d.resumeTokenPath, 0, 1)

	run := launchDistributor(t, d, cancel, fakeStream)
	t.Cleanup(dlq.release)
	run.waitSignalOrExit(t, dlq.entered, "worker to enter WriteResolved")
	waitSignal(t, fakeStream.enteredNext, "reader to deliver all events")
	if !pollCondition(5*time.Second, func() bool {
		c, _ := sm.TelemetryCounters()
		return c.EventsReceived == int64(len(events))
	}) {
		t.Fatalf("worker did not receive all %d events before cancel", len(events))
	}

	cancel()
	waitSignal(t, fakeStream.sawCancel, "stream cancel")
	fakeStream.release()
	if !pollCondition(5*time.Second, func() bool {
		return strings.Contains(distBuf.String(), "Shutting down workers...")
	}) {
		t.Fatalf("timed out waiting for worker shutdown; logs:\n%s", distBuf.String())
	}
	return run, partPath
}

func TestEventDistributorShutdownDrainTimeoutBehavior(t *testing.T) {
	t.Run("shutdown_drain_deadline_exceeded_skips_dlq_and_withholds_ack", func(t *testing.T) {
		dlqPath := filepath.Join(t.TempDir(), "dlq.jsonl")
		mustSeedDLQFailed(t, dlqPath, "src", "items", "incremental", "insert", "doc_1b")
		dlq := newBlockingResolveDLQ(t, dlqPath)

		var insertCalls atomic.Int32
		var thirdInsertErrMu sync.Mutex
		var thirdInsertCtxErr error
		_, targetDB := newMockDBPair(t, nil, func(ctx context.Context, cmdName string, _ bson.Raw, docSeqLen int) bson.D {
			if cmdName == "insert" {
				if insertCalls.Add(1) <= 2 {
					return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(docSeqLen)}}
				}
				<-ctx.Done()
				thirdInsertErrMu.Lock()
				thirdInsertCtxErr = ctx.Err()
				thirdInsertErrMu.Unlock()
				return nil
			}
			return bson.D{{Key: "ok", Value: 1}}
		})

		cfg := newBaseTestConfig(0)
		cfg.IncrementalWriteBatchSize = 1
		cfg.IncrementalWorkerCount = 1
		cfg.SaveThreshold = 1

		events := []bson.Raw{
			mustMarshalInsertEvent(t, "doc_1a"),
			mustMarshalInsertEvent(t, "doc_1b"),
			mustMarshalInsertEvent(t, "doc_2"),
		}
		tokens := []bson.Raw{
			mustMarshalResumeToken(t, "tok_1a"),
			mustMarshalResumeToken(t, "tok_1b"),
			mustMarshalResumeToken(t, "tok_2"),
		}

		run, partPath := enterShutdownDrain(t, targetDB, cfg, dlq, 50*time.Millisecond, events, tokens)
		dlq.release()
		if err := run.waitFinish(t); err != nil {
			t.Fatalf("EventDistributor.Start() = %v, want nil", err)
		}

		if got := insertCalls.Load(); got != 3 {
			t.Errorf("insertCalls = %d, want 3 (doc_2 must enter shutdown-drain insert and abort without retry)", got)
		}
		thirdInsertErrMu.Lock()
		gotThirdErr := thirdInsertCtxErr
		thirdInsertErrMu.Unlock()
		if !errors.Is(gotThirdErr, context.DeadlineExceeded) {
			t.Errorf("3rd insert ctx.Err() = %v, want context.DeadlineExceeded", gotThirdErr)
		}
		if got := dlq.failedCalls.Load(); got != 0 {
			t.Errorf("dlq.failedCalls = %d, want 0 on shutdown drain timeout", got)
		}
		assertSavedResumeToken(t, partPath, "tok_1b")
	})

	t.Run("shutdown_drain_bulk_write_exception_and_stalled_fallback_all_op_types", func(t *testing.T) {
		opTypes := []struct {
			opType      string
			withFullDoc bool
			cmdName     string
		}{
			{opType: "insert", withFullDoc: true, cmdName: "insert"},
			{opType: "update", withFullDoc: true, cmdName: "update"},
			{opType: "replace", withFullDoc: true, cmdName: "update"},
			{opType: "delete", withFullDoc: false, cmdName: "delete"},
		}

		for _, tc := range opTypes {
			t.Run(tc.opType, func(t *testing.T) {
				dlqPath := filepath.Join(t.TempDir(), "dlq.jsonl")
				mustSeedDLQFailed(t, dlqPath, "src", "items", "incremental", "insert", "doc_1")
				dlq := newBlockingResolveDLQ(t, dlqPath)

				var doc1Done atomic.Bool
				var targetCmdCalls atomic.Int32
				var fallbackStalled atomic.Bool

				_, targetDB := newMockDBPair(t, nil, func(ctx context.Context, cmdName string, _ bson.Raw, docSeqLen int) bson.D {
					if cmdName == "insert" && doc1Done.CompareAndSwap(false, true) {
						return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(docSeqLen)}}
					}
					if cmdName == tc.cmdName {
						if targetCmdCalls.Add(1) == 1 {
							return rejectedWriteReply(0, 0, "batch-specific failure")
						}
						fallbackStalled.Store(true)
						<-ctx.Done()
						return nil
					}
					return bson.D{{Key: "ok", Value: 1}}
				})

				cfg := newBaseTestConfig(0)
				cfg.GroupOpsByDistinctId = false
				cfg.IncrementalWriteBatchSize = 1
				cfg.IncrementalWorkerCount = 1
				cfg.SaveThreshold = 1

				events := []bson.Raw{
					mustMarshalInsertEvent(t, "doc_1"),
					mustMarshalChangeEvent(t, tc.opType, "doc_2", tc.withFullDoc),
				}
				tokens := []bson.Raw{
					mustMarshalResumeToken(t, "tok_1"),
					mustMarshalResumeToken(t, "tok_2"),
				}

				run, partPath := enterShutdownDrain(t, targetDB, cfg, dlq, 200*time.Millisecond, events, tokens)
				dlq.release()
				if err := run.waitFinish(t); err != nil {
					t.Fatalf("EventDistributor.Start() = %v, want nil", err)
				}

				if !fallbackStalled.Load() {
					t.Errorf("expected %s individual fallback to enter and stall past shutdownDrainTimeout", tc.opType)
				}
				if got := dlq.failedCalls.Load(); got != 0 {
					t.Errorf("dlq.failedCalls = %d, want 0 when %s fallback stalls past shutdownDrainTimeout", got, tc.opType)
				}
				assertSavedResumeToken(t, partPath, "tok_1")
			})
		}
	})

	t.Run("active_replication_write_timeout_routes_to_dlq_and_acks", func(t *testing.T) {
		log := newDiscardLogger()
		sm := NewIncrementalStatsManager(log, time.Hour, false)
		dlq := &mockDLQ{filePath: filepath.Join(t.TempDir(), "dlq.jsonl")}

		_, targetDB := newMockDBPair(t, nil, func(ctx context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
			if cmdName == "insert" {
				<-ctx.Done()
				return nil
			}
			return bson.D{{Key: "ok", Value: 1}}
		})

		fakeStream := newBlockingChangeStreamSource()
		fakeStream.events = []bson.Raw{mustMarshalInsertEvent(t, "doc_1")}
		fakeStream.resumeTokens = []bson.Raw{mustMarshalResumeToken(t, "tok_1")}

		cfg := newBaseTestConfig(0)
		cfg.IncrementalWriteBatchSize = 1
		cfg.IncrementalWorkerCount = 1
		cfg.SaveThreshold = 1

		ctx, cancel := context.WithCancel(t.Context())
		d := newTestEventDistributor(t, ctx, log, targetDB, cfg, sm, fakeStream)
		d.dlq = dlq
		d.writeTimeout = 50 * time.Millisecond
		partPath := GetPartitionResumeTokenPath(d.resumeTokenPath, 0, 1)

		run := launchDistributor(t, d, cancel, fakeStream)
		if !pollCondition(5*time.Second, func() bool {
			if dlq.failedCalls.Load() != 1 {
				return false
			}
			_, err := os.Stat(partPath)
			return err == nil
		}) {
			t.Fatalf("timed out waiting for non-shutdown writeTimeout DLQ + ACK (failedCalls=%d)", dlq.failedCalls.Load())
		}

		if err := run.stopAndWait(t); err != nil {
			t.Fatalf("EventDistributor.Start() = %v, want nil", err)
		}
		if got := dlq.failedCalls.Load(); got != 1 {
			t.Errorf("dlq.failedCalls = %d, want 1", got)
		}
		assertSavedResumeToken(t, partPath, "tok_1")
	})
}

func TestEventDistributorWithholdsAckWhenDLQPersistenceFails(t *testing.T) {
	t.Run("write_failed_error_withholds_ack", func(t *testing.T) {
		log := newDiscardLogger()
		sm := NewIncrementalStatsManager(log, time.Hour, false)
		diskErr := errors.New("disk full")
		dlq := &mockDLQ{
			filePath:       filepath.Join(t.TempDir(), "dlq.jsonl"),
			writeFailedErr: diskErr,
		}

		var insertCalls atomic.Int32
		_, targetDB := newMockDBPair(t, nil, func(_ context.Context, cmdName string, _ bson.Raw, docSeqLen int) bson.D {
			if cmdName == "insert" {
				if insertCalls.Add(1) == 1 {
					return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(docSeqLen)}}
				}
				return mockCommandError(2, "BadValue", "invalid document")
			}
			return bson.D{{Key: "ok", Value: 1}}
		})

		fakeStream := newBlockingChangeStreamSource()
		fakeStream.events = []bson.Raw{
			mustMarshalInsertEvent(t, "doc_1"),
			mustMarshalInsertEvent(t, "doc_2"),
		}
		fakeStream.resumeTokens = []bson.Raw{
			mustMarshalResumeToken(t, "tok_1"),
			mustMarshalResumeToken(t, "tok_2"),
		}

		cfg := newBaseTestConfig(0)
		cfg.IncrementalWriteBatchSize = 1
		cfg.IncrementalWorkerCount = 1
		cfg.SaveThreshold = 1

		run := startDistributor(t, log, targetDB, cfg, sm, dlq, fakeStream)
		partPath := GetPartitionResumeTokenPath(run.dist.resumeTokenPath, 0, 1)

		run.waitSignalOrExit(t, fakeStream.sawCancel, "stream cancel")
		fakeStream.release()

		if err := run.waitFinish(t); !errors.Is(err, diskErr) {
			t.Fatalf("EventDistributor.Start() error = %v, want %v", err, diskErr)
		}
		assertSavedResumeToken(t, partPath, "tok_1")
	})

	t.Run("write_resolved_error_withholds_ack_for_all_unresolved_docs_in_batch", func(t *testing.T) {
		log := newDiscardLogger()
		dlqPath := filepath.Join(t.TempDir(), "dlq.jsonl")
		mustSeedDLQFailed(t, dlqPath, "src", "items", "incremental", "insert", "doc_2", "doc_3")

		sm := NewIncrementalStatsManager(log, time.Hour, false)
		readonlyErr := errors.New("read-only DLQ")
		dlq := &mockDLQ{
			filePath:         dlqPath,
			writeResolvedErr: readonlyErr,
		}

		_, targetDB := newMockDBPair(t, nil, func(_ context.Context, cmdName string, _ bson.Raw, docSeqLen int) bson.D {
			if cmdName == "insert" || cmdName == "update" {
				return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(docSeqLen)}}
			}
			return bson.D{{Key: "ok", Value: 1}}
		})

		fakeStream := newBlockingChangeStreamSource()
		fakeStream.events = []bson.Raw{
			mustMarshalChangeEvent(t, "replace", "doc_1", true), // batch 1 (flushed when insert arrives)
			mustMarshalInsertEvent(t, "doc_2"),                  // batch 2 [doc_2, doc_3]
			mustMarshalInsertEvent(t, "doc_3"),
		}
		fakeStream.resumeTokens = []bson.Raw{
			mustMarshalResumeToken(t, "tok_1"),
			mustMarshalResumeToken(t, "tok_2"),
			mustMarshalResumeToken(t, "tok_3"),
		}

		cfg := newBaseTestConfig(0)
		cfg.GroupOpsByDistinctId = false
		cfg.IncrementalWriteBatchSize = 2
		cfg.IncrementalWorkerCount = 1
		cfg.SaveThreshold = 1

		run := startDistributor(t, log, targetDB, cfg, sm, dlq, fakeStream)
		partPath := GetPartitionResumeTokenPath(run.dist.resumeTokenPath, 0, 1)

		run.waitSignalOrExit(t, fakeStream.sawCancel, "stream cancel")
		fakeStream.release()

		if err := run.waitFinish(t); !errors.Is(err, readonlyErr) {
			t.Fatalf("EventDistributor.Start() error = %v, want %v", err, readonlyErr)
		}
		if got := dlq.resolvedCalls.Load(); got != 1 {
			t.Errorf("dlq.resolvedCalls = %d, want 1 (must stop calling WriteResolved after fatal error)", got)
		}
		assertSavedResumeToken(t, partPath, "tok_1")

		// Acking seq 2 (doc_2) must stop at tok_2 and NOT advance to tok_3, proving doc_3 was also withheld.
		run.dist.partitionTracker.Ack(0, 2)
		run.dist.partitionTracker.Close()
		assertSavedResumeToken(t, partPath, "tok_2")
	})
}

func TestEventDistributorWithholdsAckOnQueueCancelPaths(t *testing.T) {
	distLog, distBuf := newBufferedLogger()
	statsLog, statsBuf := newBufferedLogger()
	sm := NewIncrementalStatsManager(statsLog, time.Hour, false)

	insertGate := newTestGate(t)
	var gateOnce sync.Once
	_, targetDB := newMockDBPair(t, nil, func(_ context.Context, cmdName string, _ bson.Raw, docSeqLen int) bson.D {
		if cmdName == "insert" {
			gateOnce.Do(insertGate.enter)
			return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(docSeqLen)}}
		}
		return bson.D{{Key: "ok", Value: 1}}
	})

	fakeStream := newBlockingChangeStreamSource()
	fakeStream.events = []bson.Raw{
		mustMarshalInsertEvent(t, "doc_1"),
		mustMarshalInsertEvent(t, "doc_2"),
		mustMarshalInsertEvent(t, "doc_3"),
		mustMarshalInsertEvent(t, "doc_4"),
		mustMarshalInsertEvent(t, "doc_5"),
		mustMarshalInsertEvent(t, "doc_6"),
		mustMarshalInsertEvent(t, "doc_7"),
	}
	fakeStream.resumeTokens = []bson.Raw{
		mustMarshalResumeToken(t, "tok_1"),
		mustMarshalResumeToken(t, "tok_2"),
		mustMarshalResumeToken(t, "tok_3"),
		mustMarshalResumeToken(t, "tok_4"),
		mustMarshalResumeToken(t, "tok_5"),
		mustMarshalResumeToken(t, "tok_6"),
		mustMarshalResumeToken(t, "tok_7"),
	}

	cfg := newBaseTestConfig(0)
	cfg.IncrementalIncomingQueueSize = 1
	cfg.IncrementalProcessingQueueSize = 1
	cfg.IncrementalWriteBatchSize = 1
	cfg.IncrementalWorkerCount = 1
	cfg.SaveThreshold = 1

	run := startDistributor(t, distLog, targetDB, cfg, sm, nil, fakeStream)
	t.Cleanup(insertGate.release)
	partPath := GetPartitionResumeTokenPath(run.dist.resumeTokenPath, 0, 1)

	run.waitSignalOrExit(t, insertGate.entered, "doc_1 insert to block")

	// Wait until all 7 events fill the pipeline:
	// doc_1 in target insert, doc_2 in batchWriteQueue (cap 1), doc_3 in pushToBatchWriteQueue,
	// doc_4 in batchingQueue (cap 1), doc_5 blocked at batchingQueue <- event,
	// doc_6 in ingestQueue (cap 1), doc_7 registered and blocked at ingestQueue <- event.
	if !pollCondition(5*time.Second, func() bool {
		c, _ := sm.TelemetryCounters()
		if c.EventsRead != 7 || c.EventsReceived != 3 || c.InFlightEvents != 5 {
			return false
		}
		run.dist.partitionTracker.mu.Lock()
		pending := len(run.dist.partitionTracker.pendingSeqs[0])
		run.dist.partitionTracker.mu.Unlock()
		if pending != 7 {
			return false
		}
		statsBuf.Reset()
		sm.ReportStats()
		out := statsBuf.String()
		return strings.Contains(out, "Ingest: 100.0%") && strings.Contains(out, "Batching: [avg: 100.0%")
	}) {
		c, _ := sm.TelemetryCounters()
		t.Fatalf("pipeline did not saturate with 7 events: counters=%+v stats=\n%s", c, statsBuf.String())
	}

	// Cancel while doc_1 remains blocked so both reader (doc_7 at ingestQueue) and
	// distributor (doc_5 at batchingQueue) exit on cancelCtx.Done() before worker shutdown.
	run.cancel()
	if !pollCondition(5*time.Second, func() bool {
		return strings.Contains(distBuf.String(), "Shutting down workers...")
	}) {
		t.Fatalf("timed out waiting for worker shutdown after cancel; logs:\n%s", distBuf.String())
	}
	run.assertStillRunning(t, "doc_1 was still blocked")

	insertGate.release()
	if err := run.waitFinish(t); err != nil {
		t.Fatalf("EventDistributor.Start() = %v, want nil", err)
	}

	// Acking seqs 1..4 must advance only to tok_4 (never tok_5), proving doc_5 was not ACKed on batchingQueue cancel.
	for seq := uint64(1); seq <= 4; seq++ {
		run.dist.partitionTracker.Ack(0, seq)
	}
	run.dist.partitionTracker.Close()
	assertSavedResumeToken(t, partPath, "tok_4")

	// Acking seqs 5..6 must advance only to tok_6 (never tok_7), proving doc_7 was not ACKed on ingestQueue cancel.
	run.dist.partitionTracker.Ack(0, 5)
	run.dist.partitionTracker.Ack(0, 6)
	run.dist.partitionTracker.Close()
	assertSavedResumeToken(t, partPath, "tok_6")
}

func runTwoEventBatch(
	t *testing.T,
	targetDB *db.MongoDB,
	dlq DLQ,
	events []bson.Raw,
	ready func(*IncrementalStatsManager) bool,
) (*IncrementalStatsManager, string) {
	t.Helper()
	log := newDiscardLogger()
	sm := NewIncrementalStatsManager(log, time.Hour, false)

	fakeStream := newBlockingChangeStreamSource()
	fakeStream.events = events
	fakeStream.resumeTokens = []bson.Raw{
		mustMarshalResumeToken(t, "tok_1"),
		mustMarshalResumeToken(t, "tok_2"),
	}

	cfg := newBaseTestConfig(0)
	cfg.GroupOpsByDistinctId = false
	cfg.IncrementalWriteBatchSize = 2
	cfg.IncrementalWorkerCount = 1
	cfg.SaveThreshold = 1

	run := startDistributor(t, log, targetDB, cfg, sm, dlq, fakeStream)
	partPath := GetPartitionResumeTokenPath(run.dist.resumeTokenPath, 0, 1)

	if !pollCondition(5*time.Second, func() bool {
		if _, err := os.Stat(partPath); err != nil {
			return false
		}
		return ready == nil || ready(sm)
	}) {
		t.Fatalf("timed out waiting for batch completion at %s", partPath)
	}

	if err := run.stopAndWait(t); err != nil {
		t.Fatalf("EventDistributor.Start() = %v, want nil", err)
	}
	return sm, partPath
}

func assertActiveFailedDocWithoutTombstone(t *testing.T, dlqPath, docID string) {
	t.Helper()
	activeIDs, err := PopulateActiveFailedIDs(dlqPath, newDiscardLogger())
	if err != nil {
		t.Fatalf("PopulateActiveFailedIDs() error = %v", err)
	}
	wantKey := MakeDLQKey("src", "items", docID)
	if len(activeIDs) != 1 || activeIDs[wantKey] != "incremental" {
		t.Errorf("PopulateActiveFailedIDs() = %v, want map[%q:\"incremental\"]", activeIDs, wantKey)
	}
	content, err := os.ReadFile(dlqPath)
	if err != nil {
		t.Fatalf("os.ReadFile(%s) error = %v", dlqPath, err)
	}
	if strings.Contains(string(content), "resolvedID") {
		t.Errorf("expected zero resolution tombstones in DLQ, got:\n%s", string(content))
	}
}

func TestEventDistributorSameBatchChronologicalOutcomes(t *testing.T) {
	t.Run("E1_succeed_E2_bulk_write_fail_retains_active_failed_without_tombstone", func(t *testing.T) {
		dlqPath := filepath.Join(t.TempDir(), "dlq.jsonl")
		mustSeedDLQFailed(t, dlqPath, "src", "items", "incremental", "insert", "doc_1")
		dlqWriter := mustNewDLQWriter(t, dlqPath, newDiscardLogger())

		var insertCalls atomic.Int32
		_, targetDB := newMockDBPair(t, nil, func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
			if cmdName == "insert" {
				if insertCalls.Add(1) == 1 {
					return rejectedWriteReply(1, 1, "E2 bulk write error")
				}
				return mockCommandError(2, "BadValue", "E2 fallback write error")
			}
			return bson.D{{Key: "ok", Value: 1}}
		})

		sm, _ := runTwoEventBatch(t, targetDB, dlqWriter, []bson.Raw{
			mustMarshalInsertEvent(t, "doc_1"),
			mustMarshalInsertEvent(t, "doc_1"),
		}, nil)

		if got := sm.ResolvedCount(); got != 0 {
			t.Errorf("ResolvedCount() = %d, want 0", got)
		}
		assertActiveFailedDocWithoutTombstone(t, dlqPath, "doc_1")
	})

	t.Run("E1_succeed_E2_transform_fail_retains_active_failed_without_tombstone", func(t *testing.T) {
		dlqPath := filepath.Join(t.TempDir(), "dlq.jsonl")
		mustSeedDLQFailed(t, dlqPath, "src", "items", "incremental", "replace", "doc_1")
		dlqWriter := mustNewDLQWriter(t, dlqPath, newDiscardLogger())

		_, targetDB := newMockDBPair(t, nil, func(_ context.Context, cmdName string, _ bson.Raw, docSeqLen int) bson.D {
			if cmdName == "update" {
				return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(docSeqLen)}}
			}
			return bson.D{{Key: "ok", Value: 1}}
		})

		sm, _ := runTwoEventBatch(t, targetDB, dlqWriter, []bson.Raw{
			mustMarshalChangeEvent(t, "replace", "doc_1", true),
			mustMarshalChangeEvent(t, "replace", "doc_1", false), // nil fullDocument -> buildWriteModel transform fail
		}, nil)

		if got := sm.ResolvedCount(); got != 0 {
			t.Errorf("ResolvedCount() = %d, want 0", got)
		}
		assertActiveFailedDocWithoutTombstone(t, dlqPath, "doc_1")
	})

	t.Run("E1_fail_E2_succeed_writes_single_tombstone_and_clears_active_failed", func(t *testing.T) {
		dlqPath := filepath.Join(t.TempDir(), "dlq.jsonl")
		dlqWriter := mustNewDLQWriter(t, dlqPath, newDiscardLogger())

		var insertCalls atomic.Int32
		_, targetDB := newMockDBPair(t, nil, func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
			if cmdName == "insert" {
				if insertCalls.Add(1) == 1 {
					return rejectedWriteReply(1, 0, "E1 bulk write error")
				}
				return mockCommandError(2, "BadValue", "E1 fallback write error")
			}
			return bson.D{{Key: "ok", Value: 1}}
		})

		sm, _ := runTwoEventBatch(t, targetDB, dlqWriter, []bson.Raw{
			mustMarshalInsertEvent(t, "doc_1"),
			mustMarshalInsertEvent(t, "doc_1"),
		}, func(sm *IncrementalStatsManager) bool {
			return sm.ResolvedCount() == 1
		})

		if got := sm.ResolvedCount(); got != 1 {
			t.Errorf("ResolvedCount() = %d, want 1", got)
		}
		activeIDs, err := PopulateActiveFailedIDs(dlqPath, newDiscardLogger())
		if err != nil {
			t.Fatalf("PopulateActiveFailedIDs() error = %v", err)
		}
		if len(activeIDs) != 0 {
			t.Errorf("PopulateActiveFailedIDs() = %v, want empty map", activeIDs)
		}
	})

	t.Run("submitted_op_indices_maps_bulk_write_errors_past_transform_failure", func(t *testing.T) {
		dlqPath := filepath.Join(t.TempDir(), "dlq.jsonl")
		dlqWriter := mustNewDLQWriter(t, dlqPath, newDiscardLogger())

		var updateCalls atomic.Int32
		_, targetDB := newMockDBPair(t, nil, func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
			if cmdName == "update" {
				if updateCalls.Add(1) == 1 {
					// models[0] corresponds to group.Operations[1] (doc_2), because doc_1 failed buildWriteModel.
					return rejectedWriteReply(0, 0, "doc_2 bulk error")
				}
				return mockCommandError(2, "BadValue", "doc_2 fallback error")
			}
			return bson.D{{Key: "ok", Value: 1}}
		})

		runTwoEventBatch(t, targetDB, dlqWriter, []bson.Raw{
			mustMarshalChangeEvent(t, "replace", "doc_1", false), // index 0 fails buildWriteModel
			mustMarshalChangeEvent(t, "replace", "doc_2", true),  // index 1 -> models[0] fails BulkWrite + fallback
		}, nil)

		activeIDs, err := PopulateActiveFailedIDs(dlqPath, newDiscardLogger())
		if err != nil {
			t.Fatalf("PopulateActiveFailedIDs() error = %v", err)
		}
		wantDoc1 := MakeDLQKey("src", "items", "doc_1")
		wantDoc2 := MakeDLQKey("src", "items", "doc_2")
		if len(activeIDs) != 2 || activeIDs[wantDoc1] != "incremental" || activeIDs[wantDoc2] != "incremental" {
			t.Errorf("PopulateActiveFailedIDs() = %v, want both doc_1 and doc_2 active", activeIDs)
		}
	})
}

func TestEventDistributorStartReturnsErrorWhenDLQPreScanFails(t *testing.T) {
	log := newDiscardLogger()
	sm := NewIncrementalStatsManager(log, time.Hour, false)

	corruptPath := filepath.Join(t.TempDir(), "corrupt-dlq.jsonl")
	mustWriteFile(t, corruptPath, []byte("{not valid json\n{\"sourceDB\":\"src\"}\n"))
	dlq := &mockDLQ{filePath: corruptPath}

	fakeStream := newBlockingChangeStreamSource()
	fakeStream.events = []bson.Raw{mustMarshalInsertEvent(t, "doc_1")}
	t.Cleanup(fakeStream.release)

	cfg := newBaseTestConfig(0)
	cfg.IncrementalWriteBatchSize = 1
	cfg.IncrementalWorkerCount = 1

	d := newTestEventDistributor(t, t.Context(), log, nil, cfg, sm, fakeStream)
	d.dlq = dlq

	err := d.Start()
	if err == nil {
		t.Fatal("EventDistributor.Start() = nil, want pre-scan error")
	}
	if !strings.Contains(err.Error(), "failed to pre-scan DLQ file") {
		t.Errorf("EventDistributor.Start() error = %q, want substring %q", err.Error(), "failed to pre-scan DLQ file")
	}
	if got := fakeStream.nextCalls.Load(); got != 0 {
		t.Errorf("change stream Next() calls = %d, want 0 when pre-scan fails fast", got)
	}
}

func TestEventDistributorInitializesNonNilLedgerWhenDLQFilePathEmpty(t *testing.T) {
	log := newDiscardLogger()
	sm := NewIncrementalStatsManager(log, time.Hour, false)
	dlq := &mockDLQ{filePath: ""}

	batch2Gate := newTestGate(t)
	var gateOnce sync.Once
	var insertCalls atomic.Int32

	_, targetDB := newMockDBPair(t, nil, func(_ context.Context, cmdName string, _ bson.Raw, docSeqLen int) bson.D {
		if cmdName == "insert" {
			if insertCalls.Add(1) <= 2 {
				return mockCommandError(2, "BadValue", "batch 1 failure")
			}
			gateOnce.Do(batch2Gate.enter)
			return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(docSeqLen)}}
		}
		return bson.D{{Key: "ok", Value: 1}}
	})

	fakeStream := newBlockingChangeStreamSource()
	fakeStream.events = []bson.Raw{
		mustMarshalInsertEvent(t, "doc_1"),
		mustMarshalInsertEvent(t, "doc_1"),
	}
	fakeStream.resumeTokens = []bson.Raw{
		mustMarshalResumeToken(t, "tok_1"),
		mustMarshalResumeToken(t, "tok_2"),
	}

	cfg := newBaseTestConfig(0)
	cfg.IncrementalWriteBatchSize = 1
	cfg.IncrementalWorkerCount = 1

	run := startDistributor(t, log, targetDB, cfg, sm, dlq, fakeStream)
	t.Cleanup(batch2Gate.release)
	run.waitSignalOrExit(t, batch2Gate.entered, "batch 2 insert")

	if !pollCondition(5*time.Second, func() bool {
		active, ok := sm.ActiveFailedCount()
		return ok && active == 1 && dlq.failedCalls.Load() == 1
	}) {
		active, ok := sm.ActiveFailedCount()
		t.Fatalf("expected ActiveFailedCount() = (1, true), got (%d, %t)", active, ok)
	}

	batch2Gate.release()
	if !pollCondition(5*time.Second, func() bool {
		active, ok := sm.ActiveFailedCount()
		return ok && active == 0 && dlq.resolvedCalls.Load() == 1
	}) {
		active, ok := sm.ActiveFailedCount()
		t.Fatalf("expected ActiveFailedCount() = (0, true) and resolvedCalls=1, got active=(%d,%t) resolved=%d", active, ok, dlq.resolvedCalls.Load())
	}

	if err := run.stopAndWait(t); err != nil {
		t.Fatalf("EventDistributor.Start() = %v, want nil", err)
	}
}

type recordedUpdateCmd struct {
	ordered bool
	vals    []int32
}

func recordUpdateCommand(cmd bson.Raw) recordedUpdateCmd {
	ordered := true
	if orderedVal, err := cmd.LookupErr("ordered"); err == nil {
		ordered = orderedVal.Boolean()
	}
	var vals []int32
	if updatesVal, err := cmd.LookupErr("updates"); err == nil {
		if elems, err := updatesVal.Array().Values(); err == nil {
			for _, elem := range elems {
				if uVal, err := elem.Document().LookupErr("u"); err == nil {
					if v, err := uVal.Document().LookupErr("val"); err == nil {
						vals = append(vals, v.Int32())
					}
				}
			}
		}
	}
	return recordedUpdateCmd{ordered: ordered, vals: vals}
}

func runMonitoredReplaceBatch(
	t *testing.T,
	dlqWriter *DLQWriter,
	handler opMsgHandler,
	ready func(*IncrementalStatsManager) bool,
) (*IncrementalStatsManager, string, []recordedUpdateCmd) {
	t.Helper()
	var recordedMu sync.Mutex
	var recorded []recordedUpdateCmd
	targetDB := newMonitoredMockDB(t, "dst", handler, func(_ context.Context, cse *event.CommandStartedEvent) {
		if cse.CommandName == "update" {
			recordedMu.Lock()
			recorded = append(recorded, recordUpdateCommand(cse.Command))
			recordedMu.Unlock()
		}
	})
	events := []bson.Raw{
		mustMarshalChangeEvent(t, "replace", "doc_1", true, 1),
		mustMarshalChangeEvent(t, "replace", "doc_1", true, 2),
	}
	sm, partPath := runTwoEventBatch(t, targetDB, dlqWriter, events, ready)
	recordedMu.Lock()
	cmds := append([]recordedUpdateCmd(nil), recorded...)
	recordedMu.Unlock()
	return sm, partPath, cmds
}

func assertOrderedReplaceCmds(t *testing.T, got []recordedUpdateCmd) {
	t.Helper()
	if len(got) != 3 {
		t.Fatalf("target update commands = %+v (len=%d), want 3 (bulk [1,2], E1 [1], E2 [2])", got, len(got))
	}
	if !got[0].ordered || len(got[0].vals) != 2 || got[0].vals[0] != 1 || got[0].vals[1] != 2 {
		t.Errorf("cmd[0] = %+v, want ordered=true vals=[1 2]", got[0])
	}
	if len(got[1].vals) != 1 || got[1].vals[0] != 1 {
		t.Errorf("cmd[1] = %+v, want individual E1 vals=[1]", got[1])
	}
	if len(got[2].vals) != 1 || got[2].vals[0] != 2 {
		t.Errorf("cmd[2] = %+v, want individual E2 vals=[2]", got[2])
	}
}

func TestEventDistributorOrderedBulkWriteExceptionReplaysTrailingOps(t *testing.T) {
	t.Run("ordered_replace_index0_fail_and_E2_fallback_fail_retains_active_failed_without_tombstone", func(t *testing.T) {
		dlqPath := filepath.Join(t.TempDir(), "dlq.jsonl")
		dlqWriter := mustNewDLQWriter(t, dlqPath, newDiscardLogger())

		var updateCalls atomic.Int32
		sm, partPath, gotCmds := runMonitoredReplaceBatch(t, dlqWriter, func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
			if cmdName == "update" {
				switch updateCalls.Add(1) {
				case 1:
					// Ordered bulk write stops at index 0 (E1); index 1 (E2) was never executed on target.
					return rejectedWriteReply(0, 0, "E1 ordered bulk write error")
				case 2:
					return mockCommandError(2, "BadValue", "E1 individual fallback error")
				default:
					return mockCommandError(2, "BadValue", "E2 individual fallback error")
				}
			}
			return bson.D{{Key: "ok", Value: 1}}
		}, func(_ *IncrementalStatsManager) bool {
			return dlqWriter.Count() == 2
		})

		assertOrderedReplaceCmds(t, gotCmds)
		if got := sm.ResolvedCount(); got != 0 {
			t.Errorf("ResolvedCount() = %d, want 0", got)
		}
		if got := dlqWriter.Count(); got != 2 {
			t.Errorf("dlqWriter.Count() = %d, want 2 (both E1 and E2 failed)", got)
		}
		assertActiveFailedDocWithoutTombstone(t, dlqPath, "doc_1")
		assertSavedResumeToken(t, partPath, "tok_2")
	})

	t.Run("ordered_replace_index0_fail_and_E2_fallback_succeed_emits_single_tombstone", func(t *testing.T) {
		dlqPath := filepath.Join(t.TempDir(), "dlq.jsonl")
		dlqWriter := mustNewDLQWriter(t, dlqPath, newDiscardLogger())

		var updateCalls atomic.Int32
		sm, partPath, gotCmds := runMonitoredReplaceBatch(t, dlqWriter, func(_ context.Context, cmdName string, _ bson.Raw, docSeqLen int) bson.D {
			if cmdName == "update" {
				switch updateCalls.Add(1) {
				case 1:
					return rejectedWriteReply(0, 0, "E1 ordered bulk write error")
				case 2:
					return mockCommandError(2, "BadValue", "E1 individual fallback error")
				default:
					return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(docSeqLen)}, {Key: "nModified", Value: int32(docSeqLen)}}
				}
			}
			return bson.D{{Key: "ok", Value: 1}}
		}, func(sm *IncrementalStatsManager) bool {
			return sm.ResolvedCount() == 1
		})

		assertOrderedReplaceCmds(t, gotCmds)
		if got := sm.GetDLQCount("replace"); got != 1 {
			t.Errorf("GetDLQCount(\"replace\") = %d, want 1 (only E1 DLQ'd)", got)
		}
		if got := sm.ResolvedCount(); got != 1 {
			t.Errorf("ResolvedCount() = %d, want 1 (E2 tombstone)", got)
		}
		if got := dlqWriter.Count(); got != 2 {
			t.Errorf("dlqWriter.Count() = %d, want 2 (1 failed record for E1 + 1 resolution tombstone for E2)", got)
		}
		activeIDs, err := PopulateActiveFailedIDs(dlqPath, newDiscardLogger())
		if err != nil {
			t.Fatalf("PopulateActiveFailedIDs() error = %v", err)
		}
		if len(activeIDs) != 0 {
			t.Errorf("PopulateActiveFailedIDs() = %v, want empty map after E2 resolved doc_1", activeIDs)
		}
		content, err := os.ReadFile(dlqPath)
		if err != nil {
			t.Fatalf("os.ReadFile(%s) error = %v", dlqPath, err)
		}
		if !strings.Contains(string(content), "E1 individual fallback error") || !strings.Contains(string(content), "resolvedID") {
			t.Errorf("expected DLQ file to contain E1 failure and resolvedID tombstone, got:\n%s", string(content))
		}
		assertSavedResumeToken(t, partPath, "tok_2")
	})
}

func TestEventDistributorBulkWriteExceptionWriteConcernErrorFallsBack(t *testing.T) {
	dlqPath := filepath.Join(t.TempDir(), "dlq.jsonl")
	dlqWriter := mustNewDLQWriter(t, dlqPath, newDiscardLogger())

	var insertCalls atomic.Int32
	_, targetDB := newMockDBPair(t, nil, func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
		if cmdName == "insert" {
			if insertCalls.Add(1) == 1 {
				return bson.D{
					{Key: "ok", Value: 1},
					{Key: "n", Value: int32(0)},
					{Key: "writeConcernError", Value: bson.D{
						{Key: "code", Value: int32(64)},
						{Key: "codeName", Value: "WriteConcernFailed"},
						{Key: "errmsg", Value: "write concern failed"},
					}},
				}
			}
			return mockCommandError(2, "BadValue", "individual fallback rejected")
		}
		return bson.D{{Key: "ok", Value: 1}}
	})

	sm, _ := runTwoEventBatch(t, targetDB, dlqWriter, []bson.Raw{
		mustMarshalInsertEvent(t, "doc_1"),
		mustMarshalInsertEvent(t, "doc_2"),
	}, func(_ *IncrementalStatsManager) bool {
		return dlqWriter.Count() == 2
	})

	if got := insertCalls.Load(); got != 3 {
		t.Errorf("insertCalls = %d, want 3 (1 bulk + 2 individual fallbacks)", got)
	}
	if counters, _ := sm.TelemetryCounters(); counters.EventsApplied != 0 {
		t.Errorf("TelemetryCounters().EventsApplied = %d, want 0 (ops must not be falsely stamped succeeded)", counters.EventsApplied)
	}
	activeIDs, err := PopulateActiveFailedIDs(dlqPath, newDiscardLogger())
	if err != nil {
		t.Fatalf("PopulateActiveFailedIDs() error = %v", err)
	}
	wantDoc1 := MakeDLQKey("src", "items", "doc_1")
	wantDoc2 := MakeDLQKey("src", "items", "doc_2")
	if len(activeIDs) != 2 || activeIDs[wantDoc1] != "incremental" || activeIDs[wantDoc2] != "incremental" {
		t.Errorf("PopulateActiveFailedIDs() = %v, want both doc_1 and doc_2 active", activeIDs)
	}
}

func TestPartitionTrackerDryRunSkipsDiskWrites(t *testing.T) {
	tmpDir := t.TempDir()
	checkpointPath := filepath.Join(tmpDir, "resumeToken-global.json")

	tracker := NewPartitionTracker(newDiscardLogger(), checkpointPath, 5*time.Millisecond, 1, 2)
	tracker.DryRun = true

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	tracker.Start(ctx)

	seq1 := tracker.Register(0, mustMarshalResumeToken(t, "tok1"), time.Now())
	seq2 := tracker.Register(1, mustMarshalResumeToken(t, "tok2"), time.Now())
	tracker.Ack(0, seq1)
	tracker.Ack(1, seq2)
	tracker.Close()

	assertDirUnchanged(t, tmpDir, map[string][]byte{})
}

func TestEventDistributorDryRunZeroDiskWrites(t *testing.T) {
	cases := []struct {
		name              string
		constructorDryRun bool
		setDryRunAfter    bool
	}{
		{
			name:              "constructor_dry_run_true",
			constructorDryRun: true,
		},
		{
			name:              "post_construction_dry_run_true",
			constructorDryRun: false,
			setDryRunAfter:    true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tmpDir := t.TempDir()
			resumePath := filepath.Join(tmpDir, "resumeToken-global.json")
			log := newDiscardLogger()

			cfg := newBaseTestConfig(0)
			cfg.IncrementalWorkerCount = 1
			cfg.IncrementalWriteBatchSize = 1

			sm := NewIncrementalStatsManager(log, time.Hour, false)
			sm.DryRun = true

			fakeStream := newBlockingChangeStreamSource()
			fakeStream.events = []bson.Raw{
				mustMarshalInsertEvent(t, "doc_1"),
				mustMarshalInsertEvent(t, "doc_2"),
			}
			fakeStream.resumeTokens = []bson.Raw{
				mustMarshalResumeToken(t, "tok1"),
				mustMarshalResumeToken(t, "tok2"),
			}

			ctx, cancel := context.WithCancel(t.Context())
			d := NewEventDistributor(
				ctx,
				nil,
				nil,
				nil,
				make([]*mongo.ChangeStream, 1),
				log,
				resumePath,
				5*time.Millisecond,
				1,
				1,
				1,
				false,
				5*time.Millisecond,
				cfg,
				nil,
				sm,
				tc.constructorDryRun,
			)
			if tc.setDryRunAfter {
				d.DryRun = true
			}
			d.streamSources = []changeStreamSource{fakeStream}

			run := launchDistributor(t, d, cancel, fakeStream)
			run.waitSignalOrExit(t, fakeStream.enteredNext, "dry-run events to be consumed")

			cancel()
			waitSignal(t, fakeStream.sawCancel, "stream cancel")
			fakeStream.release()

			if startErr := run.waitFinish(t); startErr != nil {
				t.Fatalf("EventDistributor.Start() = %v, want nil", startErr)
			}

			counters, _ := sm.TelemetryCounters()
			if counters.EventsRead != 2 {
				t.Errorf("TelemetryCounters().EventsRead = %d, want 2", counters.EventsRead)
			}
			if counters.EventsApplied != 0 {
				t.Errorf("TelemetryCounters().EventsApplied = %d, want 0 in dry-run", counters.EventsApplied)
			}

			assertDirUnchanged(t, tmpDir, map[string][]byte{})
		})
	}
}

func TestPartitionTrackerPreservesStateOnSaveError(t *testing.T) {
	log := newDiscardLogger()
	baseDir := t.TempDir()
	blockingPath := filepath.Join(baseDir, "blocked")
	if err := os.WriteFile(blockingPath, []byte("file-blocks-mkdir"), 0o600); err != nil {
		t.Fatalf("os.WriteFile(%q) error = %v", blockingPath, err)
	}
	resumePath := filepath.Join(blockingPath, "resume.json")
	savedPath := GetPartitionResumeTokenPath(resumePath, 0, 1)

	tracker := NewPartitionTracker(log, resumePath, time.Hour, 1, 1)
	tok1 := mustMarshalResumeToken(t, "tok1")
	tok2 := mustMarshalResumeToken(t, "tok2")

	seq1 := tracker.Register(0, tok1, time.Unix(1700000001, 0))
	seq2 := tracker.Register(0, tok2, time.Unix(1700000002, 0))

	// Save threshold is 1; disk write fails because blockingPath is a regular file.
	tracker.Ack(0, seq1)
	tracker.Ack(0, seq2)

	if _, err := os.ReadFile(savedPath); err == nil {
		t.Fatalf("os.ReadFile(%q) succeeded while checkpoint directory was blocked, want error", savedPath)
	}

	// Unblock disk saves by replacing the blocking file with a real directory and calling Close();
	// the retained highest safe token must persist now.
	if err := os.Remove(blockingPath); err != nil {
		t.Fatalf("os.Remove(%q) error = %v", blockingPath, err)
	}
	if err := os.MkdirAll(blockingPath, 0o755); err != nil {
		t.Fatalf("os.MkdirAll(%q) error = %v", blockingPath, err)
	}
	tracker.Close()

	assertSavedResumeToken(t, savedPath, "tok2")
	rt := mustReadResumeTokenFile(t, savedPath)
	if rt.Source != ResumeTokenSourceCDCCheckpoint {
		t.Errorf("saved resume token Source = %q, want %q", rt.Source, ResumeTokenSourceCDCCheckpoint)
	}
}

func TestPartitionTrackerPartialFailureIsolatesPartitions(t *testing.T) {
	t.Run("disk_save_error_on_partition_0_does_not_block_partition_1", func(t *testing.T) {
		baseDir := t.TempDir()
		resumePath := filepath.Join(baseDir, "resume.json")
		part0Path := GetPartitionResumeTokenPath(resumePath, 0, 2)
		part1Path := GetPartitionResumeTokenPath(resumePath, 1, 2)

		// Pre-create Partition 0's checkpoint path as a directory so saving Partition 0 fails
		// while Partition 1 remains writable in the same parent directory.
		if err := os.MkdirAll(part0Path, 0o755); err != nil {
			t.Fatalf("os.MkdirAll(%q) error = %v", part0Path, err)
		}

		tracker := NewPartitionTracker(newDiscardLogger(), resumePath, time.Hour, 1, 2)
		p0Seq1 := tracker.Register(0, mustMarshalResumeToken(t, "tok0_1"), time.Unix(1700000001, 0))
		p0Seq2 := tracker.Register(0, mustMarshalResumeToken(t, "tok0_2"), time.Unix(1700000002, 0))
		p1Seq1 := tracker.Register(1, mustMarshalResumeToken(t, "tok1_1"), time.Unix(1700000003, 0))
		p1Seq2 := tracker.Register(1, mustMarshalResumeToken(t, "tok1_2"), time.Unix(1700000004, 0))

		tracker.Ack(0, p0Seq1)
		tracker.Ack(0, p0Seq2)
		tracker.Ack(1, p1Seq1)
		tracker.Ack(1, p1Seq2)

		assertSavedResumeToken(t, part1Path, "tok1_2")
		if _, err := os.ReadFile(part0Path); err == nil {
			t.Fatalf("os.ReadFile(%q) succeeded while blocked by directory, want error", part0Path)
		}

		tracker.mu.Lock()
		if len(tracker.pendingSeqs[1]) != 0 || len(tracker.unackedEvents[1]) != 0 {
			tracker.mu.Unlock()
			t.Fatalf("partition 1 pending/unacked = (%d, %d), want (0, 0)", len(tracker.pendingSeqs[1]), len(tracker.unackedEvents[1]))
		}
		tracker.mu.Unlock()

		// Unblock Partition 0 and flush via Close().
		if err := os.Remove(part0Path); err != nil {
			t.Fatalf("os.Remove(%q) error = %v", part0Path, err)
		}
		tracker.Close()

		assertSavedResumeToken(t, part0Path, "tok0_2")
		assertSavedResumeToken(t, part1Path, "tok1_2")
	})

	t.Run("malformed_bson_token_on_partition_0_does_not_block_partition_1", func(t *testing.T) {
		baseDir := t.TempDir()
		resumePath := filepath.Join(baseDir, "resume.json")
		part0Path := GetPartitionResumeTokenPath(resumePath, 0, 2)
		part1Path := GetPartitionResumeTokenPath(resumePath, 1, 2)

		tracker := NewPartitionTracker(newDiscardLogger(), resumePath, time.Hour, 1, 2)
		p0Seq := tracker.Register(0, bson.Raw("bad"), time.Unix(1700000001, 0))
		p1Seq := tracker.Register(1, mustMarshalResumeToken(t, "tok1_1"), time.Unix(1700000002, 0))

		tracker.Ack(0, p0Seq)
		tracker.Ack(1, p1Seq)
		tracker.Close()

		assertSavedResumeToken(t, part1Path, "tok1_1")
		if _, err := os.Stat(part0Path); !os.IsNotExist(err) {
			t.Fatalf("os.Stat(%q) err = %v, want IsNotExist", part0Path, err)
		}
	})
}

func TestPartitionTrackerCompactsSupersededStateDuringSustainedSaveFailures(t *testing.T) {
	t.Run("contiguous_acked_events_stay_bounded", func(t *testing.T) {
		baseDir := t.TempDir()
		blockingPath := filepath.Join(baseDir, "blocked")
		if err := os.WriteFile(blockingPath, []byte("file-blocks-mkdir"), 0o600); err != nil {
			t.Fatalf("os.WriteFile(%q) error = %v", blockingPath, err)
		}
		resumePath := filepath.Join(blockingPath, "resume.json")
		savedPath := GetPartitionResumeTokenPath(resumePath, 0, 1)

		tracker := NewPartitionTracker(newDiscardLogger(), resumePath, time.Hour, 5, 1)

		const totalEvents = 60
		var lastSeq uint64
		for i := 1; i <= totalEvents; i++ {
			tok := mustMarshalResumeToken(t, fmt.Sprintf("tok_%d", i))
			seq := tracker.Register(0, tok, time.Unix(1700000000+int64(i), 0))
			tracker.Ack(0, seq)
			lastSeq = seq
		}

		if _, err := os.ReadFile(savedPath); err == nil {
			t.Fatalf("os.ReadFile(%q) succeeded during sustained failures, want error", savedPath)
		}

		tracker.mu.Lock()
		if got := tracker.lastCheckpointSeq[0]; got != 0 {
			tracker.mu.Unlock()
			t.Fatalf("lastCheckpointSeq[0] during sustained failure = %d, want 0", got)
		}
		if len(tracker.unackedEvents[0]) != 1 {
			tracker.mu.Unlock()
			t.Fatalf("len(unackedEvents[0]) = %d, want 1 (only highestSafeSeq retained)", len(tracker.unackedEvents[0]))
		}
		if len(tracker.pendingSeqs[0]) != 1 || tracker.pendingSeqs[0][0] != lastSeq {
			tracker.mu.Unlock()
			t.Fatalf("pendingSeqs[0] = %v, want [%d]", tracker.pendingSeqs[0], lastSeq)
		}
		if cap(tracker.pendingSeqs[0]) > 32 {
			tracker.mu.Unlock()
			t.Fatalf("cap(pendingSeqs[0]) = %d, want <= 32 (bounded backing array)", cap(tracker.pendingSeqs[0]))
		}
		tracker.mu.Unlock()

		// Recover disk writes and flush via Close().
		if err := os.Remove(blockingPath); err != nil {
			t.Fatalf("os.Remove(%q) error = %v", blockingPath, err)
		}
		if err := os.MkdirAll(blockingPath, 0o755); err != nil {
			t.Fatalf("os.MkdirAll(%q) error = %v", blockingPath, err)
		}
		tracker.Close()

		assertSavedResumeToken(t, savedPath, "tok_60")
		rt := mustReadResumeTokenFile(t, savedPath)
		if rt.Source != ResumeTokenSourceCDCCheckpoint {
			t.Errorf("saved resume token Source = %q, want %q", rt.Source, ResumeTokenSourceCDCCheckpoint)
		}

		tracker.mu.Lock()
		if got := tracker.lastCheckpointSeq[0]; got != lastSeq {
			tracker.mu.Unlock()
			t.Fatalf("lastCheckpointSeq[0] after recovery = %d, want %d", got, lastSeq)
		}
		if len(tracker.unackedEvents[0]) != 0 || tracker.pendingSeqs[0] != nil {
			tracker.mu.Unlock()
			t.Fatalf("pending/unacked after recovery = (%v, %d), want (nil, 0)", tracker.pendingSeqs[0], len(tracker.unackedEvents[0]))
		}
		tracker.mu.Unlock()
	})

	t.Run("out_of_order_burst_shrinks_backing_array_on_failed_save", func(t *testing.T) {
		baseDir := t.TempDir()
		blockingPath := filepath.Join(baseDir, "blocked")
		if err := os.WriteFile(blockingPath, []byte("file-blocks-mkdir"), 0o600); err != nil {
			t.Fatalf("os.WriteFile(%q) error = %v", blockingPath, err)
		}
		resumePath := filepath.Join(blockingPath, "resume.json")
		savedPath := GetPartitionResumeTokenPath(resumePath, 0, 1)

		tracker := NewPartitionTracker(newDiscardLogger(), resumePath, time.Hour, 1, 1)

		headSeq := tracker.Register(0, mustMarshalResumeToken(t, "tok_1"), time.Unix(1700000001, 0))
		const burstEvents = 300
		var lastSeq uint64
		for i := 2; i <= burstEvents; i++ {
			seq := tracker.Register(0, mustMarshalResumeToken(t, fmt.Sprintf("tok_%d", i)), time.Unix(1700000000+int64(i), 0))
			tracker.Ack(0, seq)
			lastSeq = seq
		}

		// Ack headSeq while disk writes fail; all 300 events become contiguous,
		// compacting 299 superseded events and shrinking the oversized backing array.
		tracker.Ack(0, headSeq)

		tracker.mu.Lock()
		if len(tracker.unackedEvents[0]) != 1 {
			tracker.mu.Unlock()
			t.Fatalf("len(unackedEvents[0]) = %d, want 1", len(tracker.unackedEvents[0]))
		}
		if len(tracker.pendingSeqs[0]) != 1 || tracker.pendingSeqs[0][0] != lastSeq {
			tracker.mu.Unlock()
			t.Fatalf("pendingSeqs[0] = %v, want [%d]", tracker.pendingSeqs[0], lastSeq)
		}
		if cap(tracker.pendingSeqs[0]) > 32 {
			tracker.mu.Unlock()
			t.Fatalf("cap(pendingSeqs[0]) = %d, want <= 32 after shrinking burst slice", cap(tracker.pendingSeqs[0]))
		}
		tracker.mu.Unlock()

		if err := os.Remove(blockingPath); err != nil {
			t.Fatalf("os.Remove(%q) error = %v", blockingPath, err)
		}
		if err := os.MkdirAll(blockingPath, 0o755); err != nil {
			t.Fatalf("os.MkdirAll(%q) error = %v", blockingPath, err)
		}
		tracker.Close()

		assertSavedResumeToken(t, savedPath, "tok_300")
	})
}

func TestPartitionTrackerCloseWithNilLoggerAndUnackedEvents(t *testing.T) {
	resumePath := filepath.Join(t.TempDir(), "resume.json")
	tracker := NewPartitionTracker(nil, resumePath, time.Hour, 1, 1)
	tracker.Register(0, mustMarshalResumeToken(t, "tok1"), time.Unix(1700000001, 0))

	// Must not panic when logging unacknowledged events during Close with a nil logger.
	tracker.Close()
}
