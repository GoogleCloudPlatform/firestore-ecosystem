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
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"github.com/google/go-cmp/cmp"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/event"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

func TestMigrator_ParallelResumption_DeterminePlan_DirectResume(t *testing.T) {
	tmpDir := t.TempDir()
	dbName := "test_db"
	collName := "test_coll"
	totalSplits := 4

	oid0_end, _ := primitive.ObjectIDFromHex("60a000000000000000000010")
	oid0_saved, _ := primitive.ObjectIDFromHex("60a000000000000000000005")

	oid1_start := oid0_end
	oid1_end, _ := primitive.ObjectIDFromHex("60a000000000000000000020")
	oid1_saved, _ := primitive.ObjectIDFromHex("60a000000000000000000015")

	oid2_start := oid1_end
	oid2_end, _ := primitive.ObjectIDFromHex("60a000000000000000000030")
	oid2_saved, _ := primitive.ObjectIDFromHex("60a000000000000000000025")

	oid3_start := oid2_end
	oid3_saved, _ := primitive.ObjectIDFromHex("60a000000000000000000035")

	cps := []*PartitionCheckpoint{
		{
			Database:                dbName,
			Collection:              collName,
			PartitionIndex:          0,
			TotalSplits:             totalSplits,
			ApproximateDocsMigrated: 1000,
			TypeProgress: map[BSONType]*TypeRangeBoundary{
				BSONTypeObjectID: {BSONType: BSONTypeObjectID, RangeEndID: oid0_end, SavedLastID: oid0_saved},
			},
			UpdatedAt: time.Now().UTC(),
		},
		{
			Database:                dbName,
			Collection:              collName,
			PartitionIndex:          1,
			TotalSplits:             totalSplits,
			ApproximateDocsMigrated: 2000,
			TypeProgress: map[BSONType]*TypeRangeBoundary{
				BSONTypeObjectID: {BSONType: BSONTypeObjectID, RangeStartID: oid1_start, RangeEndID: oid1_end, SavedLastID: oid1_saved},
			},
			UpdatedAt: time.Now().UTC(),
		},
		{
			Database:                dbName,
			Collection:              collName,
			PartitionIndex:          2,
			TotalSplits:             totalSplits,
			ApproximateDocsMigrated: 3000,
			TypeProgress: map[BSONType]*TypeRangeBoundary{
				BSONTypeObjectID: {BSONType: BSONTypeObjectID, RangeStartID: oid2_start, RangeEndID: oid2_end, SavedLastID: oid2_saved},
			},
			UpdatedAt: time.Now().UTC(),
		},
		{
			Database:                dbName,
			Collection:              collName,
			PartitionIndex:          3,
			TotalSplits:             totalSplits,
			ApproximateDocsMigrated: 4000,
			TypeProgress: map[BSONType]*TypeRangeBoundary{
				BSONTypeObjectID: {BSONType: BSONTypeObjectID, RangeStartID: oid3_start, SavedLastID: oid3_saved},
			},
			UpdatedAt: time.Now().UTC(),
		},
	}

	for i, cp := range cps {
		cpPath := GetPartitionCheckpointPath(tmpDir, dbName, collName, i, totalSplits)
		if err := SavePartitionCheckpoint(cpPath, cp); err != nil {
			t.Fatalf("failed to save checkpoint for partition %d: %v", i, err)
		}
	}

	plan, err := DetermineBackfillResumptionPlan(tmpDir, dbName, collName, totalSplits)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if plan.Mode != ResumptionModeDirect {
		t.Fatalf("expected ResumptionModeDirect, got %v", plan.Mode)
	}
	if plan.TotalDocsMigrated() != 10000 {
		t.Errorf("expected TotalDocsMigrated 10000, got %d", plan.TotalDocsMigrated())
	}
	if len(plan.PartitionFilters) != totalSplits {
		t.Fatalf("expected %d partition filters, got %d", totalSplits, len(plan.PartitionFilters))
	}

	// Verify partition 0 filter
	expected0 := bson.D{{Key: "_id", Value: bson.D{
		{Key: "$type", Value: "objectId"},
		{Key: "$gte", Value: oid0_saved},
		{Key: "$lt", Value: oid0_end},
	}}}
	if diff := cmp.Diff(expected0, plan.PartitionFilters[0]); diff != "" {
		t.Errorf("partition 0 filter mismatch (-want +got):\n%s", diff)
	}

	// Verify partition 3 filter (unbounded upper end)
	expected3 := bson.D{{Key: "_id", Value: bson.D{
		{Key: "$type", Value: "objectId"},
		{Key: "$gte", Value: oid3_saved},
	}}}
	if diff := cmp.Diff(expected3, plan.PartitionFilters[3]); diff != "" {
		t.Errorf("partition 3 filter mismatch (-want +got):\n%s", diff)
	}
}

func TestMigrator_ParallelResumption_DeterminePlan_SubsetCompleted(t *testing.T) {
	tmpDir := t.TempDir()
	dbName := "test_db"
	collName := "test_coll"
	totalSplits := 3

	oid0_end, _ := primitive.ObjectIDFromHex("60a000000000000000000010")
	oid1_end, _ := primitive.ObjectIDFromHex("60a000000000000000000020")
	oid2_saved, _ := primitive.ObjectIDFromHex("60a000000000000000000025")

	// Partition 0 is 100% completed: SavedLastID reached RangeEndID
	cp0 := &PartitionCheckpoint{
		Database:                dbName,
		Collection:              collName,
		PartitionIndex:          0,
		TotalSplits:             totalSplits,
		ApproximateDocsMigrated: 5000,
		TypeProgress: map[BSONType]*TypeRangeBoundary{
			BSONTypeObjectID: {BSONType: BSONTypeObjectID, RangeEndID: oid0_end, SavedLastID: oid0_end},
		},
		UpdatedAt: time.Now().UTC(),
	}

	// Partition 1 is 100% completed: SavedLastID reached RangeEndID
	cp1 := &PartitionCheckpoint{
		Database:                dbName,
		Collection:              collName,
		PartitionIndex:          1,
		TotalSplits:             totalSplits,
		ApproximateDocsMigrated: 5000,
		TypeProgress: map[BSONType]*TypeRangeBoundary{
			BSONTypeObjectID: {BSONType: BSONTypeObjectID, RangeStartID: oid0_end, RangeEndID: oid1_end, SavedLastID: oid1_end},
		},
		UpdatedAt: time.Now().UTC(),
	}

	// Partition 2 is in-flight: SavedLastID is partially through
	cp2 := &PartitionCheckpoint{
		Database:                dbName,
		Collection:              collName,
		PartitionIndex:          2,
		TotalSplits:             totalSplits,
		ApproximateDocsMigrated: 2500,
		TypeProgress: map[BSONType]*TypeRangeBoundary{
			BSONTypeObjectID: {BSONType: BSONTypeObjectID, RangeStartID: oid1_end, SavedLastID: oid2_saved},
		},
		UpdatedAt: time.Now().UTC(),
	}

	_ = SavePartitionCheckpoint(GetPartitionCheckpointPath(tmpDir, dbName, collName, 0, totalSplits), cp0)
	_ = SavePartitionCheckpoint(GetPartitionCheckpointPath(tmpDir, dbName, collName, 1, totalSplits), cp1)
	_ = SavePartitionCheckpoint(GetPartitionCheckpointPath(tmpDir, dbName, collName, 2, totalSplits), cp2)

	plan, err := DetermineBackfillResumptionPlan(tmpDir, dbName, collName, totalSplits)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if plan.Mode != ResumptionModeDirect {
		t.Fatalf("expected ResumptionModeDirect, got %v", plan.Mode)
	}
	if plan.TotalDocsMigrated() != 12500 {
		t.Errorf("expected TotalDocsMigrated 12500, got %d", plan.TotalDocsMigrated())
	}

	// Partitions 0 and 1 must produce $exists: false (0 documents scanned)
	emptyFilter := bson.D{{Key: "_id", Value: bson.D{{Key: "$exists", Value: false}}}}
	if diff := cmp.Diff(emptyFilter, plan.PartitionFilters[0]); diff != "" {
		t.Errorf("partition 0 completed filter mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(emptyFilter, plan.PartitionFilters[1]); diff != "" {
		t.Errorf("partition 1 completed filter mismatch (-want +got):\n%s", diff)
	}

	// Partition 2 must resume from oid2_saved
	expected2 := bson.D{{Key: "_id", Value: bson.D{
		{Key: "$type", Value: "objectId"},
		{Key: "$gte", Value: oid2_saved},
	}}}
	if diff := cmp.Diff(expected2, plan.PartitionFilters[2]); diff != "" {
		t.Errorf("partition 2 filter mismatch (-want +got):\n%s", diff)
	}
}

func TestMigrator_ParallelResumption_DeterminePlan_ResampleWithGlobalMin(t *testing.T) {
	tmpDir := t.TempDir()
	dbName := "test_db"
	collName := "test_coll"
	historicalSplits := 2

	oid1, _ := primitive.ObjectIDFromHex("60a000000000000000000010")
	oid2, _ := primitive.ObjectIDFromHex("60a000000000000000000050")
	oid3, _ := primitive.ObjectIDFromHex("60a000000000000000000090")

	// Historical run had 2 partitions with mixed types
	cp0 := &PartitionCheckpoint{
		Database:                dbName,
		Collection:              collName,
		PartitionIndex:          0,
		TotalSplits:             historicalSplits,
		ApproximateDocsMigrated: 3000,
		TypeProgress: map[BSONType]*TypeRangeBoundary{
			BSONTypeNumber:   {BSONType: BSONTypeNumber, RangeEndID: int64(500), SavedLastID: int64(250)},
			BSONTypeObjectID: {BSONType: BSONTypeObjectID, RangeEndID: oid2, SavedLastID: oid1},
			BSONTypeString:   {BSONType: BSONTypeString, RangeEndID: "m", SavedLastID: "d"},
		},
		UpdatedAt: time.Now().UTC(),
	}
	cp1 := &PartitionCheckpoint{
		Database:                dbName,
		Collection:              collName,
		PartitionIndex:          1,
		TotalSplits:             historicalSplits,
		ApproximateDocsMigrated: 4000,
		TypeProgress: map[BSONType]*TypeRangeBoundary{
			BSONTypeNumber:   {BSONType: BSONTypeNumber, RangeStartID: int64(500), SavedLastID: int64(750)},
			BSONTypeObjectID: {BSONType: BSONTypeObjectID, RangeStartID: oid2, SavedLastID: oid3},
			BSONTypeString:   {BSONType: BSONTypeString, RangeStartID: "m", SavedLastID: "t"},
		},
		UpdatedAt: time.Now().UTC(),
	}

	_ = SavePartitionCheckpoint(GetPartitionCheckpointPath(tmpDir, dbName, collName, 0, historicalSplits), cp0)
	_ = SavePartitionCheckpoint(GetPartitionCheckpointPath(tmpDir, dbName, collName, 1, historicalSplits), cp1)

	// New run is configured for 4 partitions
	plan, err := DetermineBackfillResumptionPlan(tmpDir, dbName, collName, 4)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if plan.Mode != ResumptionModeResampleWithGlobalMin {
		t.Fatalf("expected ResumptionModeResampleWithGlobalMin, got %v", plan.Mode)
	}
	if plan.TotalDocsMigrated() != 7000 {
		t.Errorf("expected TotalDocsMigrated 7000, got %d", plan.TotalDocsMigrated())
	}
	if plan.GlobalMinSafeIDs[BSONTypeNumber] != int64(250) {
		t.Errorf("expected Number GlobalMin 250, got %v", plan.GlobalMinSafeIDs[BSONTypeNumber])
	}
	if plan.GlobalMinSafeIDs[BSONTypeObjectID] != oid1 {
		t.Errorf("expected ObjectID GlobalMin %v, got %v", oid1, plan.GlobalMinSafeIDs[BSONTypeObjectID])
	}
	if plan.GlobalMinSafeIDs[BSONTypeString] != "d" {
		t.Errorf("expected String GlobalMin 'd', got %v", plan.GlobalMinSafeIDs[BSONTypeString])
	}
}

func TestMigrator_ParallelResumption_MultiPartitionTrackerWatermarking(t *testing.T) {
	tmpDir := t.TempDir()
	dbName := "test_db"
	collName := "test_coll"
	totalSplits := 2
	log := logger.New()

	cp0Path := GetPartitionCheckpointPath(tmpDir, dbName, collName, 0, totalSplits)
	cp1Path := GetPartitionCheckpointPath(tmpDir, dbName, collName, 1, totalSplits)

	cp0 := &PartitionCheckpoint{
		Database:                dbName,
		Collection:              collName,
		PartitionIndex:          0,
		TotalSplits:             totalSplits,
		ApproximateDocsMigrated: 0,
		TypeProgress:            make(map[BSONType]*TypeRangeBoundary),
		UpdatedAt:               time.Now().UTC(),
	}
	cp1 := &PartitionCheckpoint{
		Database:                dbName,
		Collection:              collName,
		PartitionIndex:          1,
		TotalSplits:             totalSplits,
		ApproximateDocsMigrated: 0,
		TypeProgress:            make(map[BSONType]*TypeRangeBoundary),
		UpdatedAt:               time.Now().UTC(),
	}

	tracker0 := NewBackfillPartitionTracker(log, cp0, cp0Path, 5*time.Minute, 100)
	tracker1 := NewBackfillPartitionTracker(log, cp1, cp1Path, 5*time.Minute, 100)

	oidA1 := primitive.NewObjectID()
	oidA2 := primitive.NewObjectID()
	oidB1 := primitive.NewObjectID()
	oidB2 := primitive.NewObjectID()

	// Tracker 0: Register 2 batches
	seq0_1 := tracker0.RegisterBatch([]interface{}{bson.D{{Key: "_id", Value: oidA1}}})
	seq0_2 := tracker0.RegisterBatch([]interface{}{bson.D{{Key: "_id", Value: oidA2}}})

	// Tracker 1: Register 2 batches
	seq1_1 := tracker1.RegisterBatch([]interface{}{bson.D{{Key: "_id", Value: oidB1}}})
	seq1_2 := tracker1.RegisterBatch([]interface{}{bson.D{{Key: "_id", Value: oidB2}}})

	var wg sync.WaitGroup
	wg.Add(2)

	// Concurrently simulate workers acknowledging batches
	go func() {
		defer wg.Done()
		tracker0.AckBatch(seq0_2, 1) // Out of order: ack batch 2 before batch 1
		time.Sleep(10 * time.Millisecond)
		tracker0.AckBatch(seq0_1, 1)
		tracker0.Close()
	}()

	go func() {
		defer wg.Done()
		tracker1.AckBatch(seq1_1, 1)
		tracker1.AckBatch(seq1_2, 1)
		tracker1.Close()
	}()

	wg.Wait()

	// Verify Tracker 0 checkpoint
	loaded0, err := LoadPartitionCheckpoint(cp0Path)
	if err != nil || loaded0 == nil {
		t.Fatalf("failed to load partition 0 checkpoint: %v", err)
	}
	if loaded0.ApproximateDocsMigrated != 2 {
		t.Errorf("expected partition 0 migrated count 2, got %d", loaded0.ApproximateDocsMigrated)
	}
	if loaded0.TypeProgress[BSONTypeObjectID] == nil || loaded0.TypeProgress[BSONTypeObjectID].SavedLastID != oidA2 {
		t.Errorf("expected partition 0 SavedLastID %v, got %v", oidA2, loaded0.TypeProgress[BSONTypeObjectID])
	}

	// Verify Tracker 1 checkpoint
	loaded1, err := LoadPartitionCheckpoint(cp1Path)
	if err != nil || loaded1 == nil {
		t.Fatalf("failed to load partition 1 checkpoint: %v", err)
	}
	if loaded1.ApproximateDocsMigrated != 2 {
		t.Errorf("expected partition 1 migrated count 2, got %d", loaded1.ApproximateDocsMigrated)
	}
	if loaded1.TypeProgress[BSONTypeObjectID] == nil || loaded1.TypeProgress[BSONTypeObjectID].SavedLastID != oidB2 {
		t.Errorf("expected partition 1 SavedLastID %v, got %v", oidB2, loaded1.TypeProgress[BSONTypeObjectID])
	}
}

func TestMigrator_ParallelResumption_CleanupOnCompletion(t *testing.T) {
	tmpDir := t.TempDir()
	dbName := "test_db"
	collName := "test_coll"
	totalSplits := 2
	log := logger.New()

	for i := 0; i < totalSplits; i++ {
		cpPath := GetPartitionCheckpointPath(tmpDir, dbName, collName, i, totalSplits)
		cp := &PartitionCheckpoint{
			Database:                dbName,
			Collection:              collName,
			PartitionIndex:          i,
			TotalSplits:             totalSplits,
			ApproximateDocsMigrated: 100,
			TypeProgress:            map[BSONType]*TypeRangeBoundary{BSONTypeObjectID: {BSONType: BSONTypeObjectID}},
			UpdatedAt:               time.Now().UTC(),
		}
		tracker := NewBackfillPartitionTracker(log, cp, cpPath, 5*time.Minute, 1)
		seq := tracker.RegisterBatch([]interface{}{bson.D{{Key: "_id", Value: primitive.NewObjectID()}}})
		tracker.AckBatch(seq, 1) // flushes to disk because saveThreshold = 1

		// Also create a leftover .tmp file
		tmpFile := filepath.Join(tmpDir, filepath.Base(cpPath)+".tmp")
		_ = os.WriteFile(tmpFile, []byte("temporary data"), 0644)

		tracker.MarkCompleted()
		tracker.Close()
	}

	// Verify partition checkpoint files exist on disk with Completed = true
	cps, err := ListPartitionCheckpoints(tmpDir, dbName, collName)
	if err != nil || len(cps) != totalSplits {
		t.Fatalf("expected %d checkpoints after completion, got %d (err: %v)", totalSplits, len(cps), err)
	}
	for i, cp := range cps {
		if !cp.IsCompleted() {
			t.Errorf("expected partition %d to have Completed == true", i)
		}
	}

	// Resumption plan should recognize all partitions completed
	plan, err := DetermineBackfillResumptionPlan(tmpDir, dbName, collName, totalSplits)
	if err != nil {
		t.Fatalf("unexpected error determining resumption plan: %v", err)
	}
	if !plan.IsCompleted() {
		t.Errorf("expected plan.IsCompleted() to be true")
	}
	if !plan.AllCompleted {
		t.Errorf("expected plan.AllCompleted to be true")
	}
}

func TestMigrator_ParallelResumption_CorruptedCheckpointFallbackToFresh(t *testing.T) {
	tmpDir := t.TempDir()
	dbName := "test_db"
	collName := "test_coll"
	totalSplits := 3

	// Only write partition 0 and 2 (missing partition 1)
	cp0 := &PartitionCheckpoint{
		Database:       dbName,
		Collection:     collName,
		PartitionIndex: 0,
		TotalSplits:    totalSplits,
		TypeProgress:   map[BSONType]*TypeRangeBoundary{BSONTypeObjectID: {BSONType: BSONTypeObjectID}},
	}
	cp2 := &PartitionCheckpoint{
		Database:       dbName,
		Collection:     collName,
		PartitionIndex: 2,
		TotalSplits:    totalSplits,
		TypeProgress:   map[BSONType]*TypeRangeBoundary{BSONTypeObjectID: {BSONType: BSONTypeObjectID}},
	}

	_ = SavePartitionCheckpoint(GetPartitionCheckpointPath(tmpDir, dbName, collName, 0, totalSplits), cp0)
	_ = SavePartitionCheckpoint(GetPartitionCheckpointPath(tmpDir, dbName, collName, 2, totalSplits), cp2)

	plan, err := DetermineBackfillResumptionPlan(tmpDir, dbName, collName, totalSplits)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if plan.Mode != ResumptionModeFresh {
		t.Errorf("expected ResumptionModeFresh for corrupted/missing partition checkpoint set, got %v", plan.Mode)
	}
	if plan.TotalDocsMigrated() != 0 {
		t.Errorf("expected TotalDocsMigrated 0 on fresh fallback, got %d", plan.TotalDocsMigrated())
	}
}

func TestMigrator_ParallelResumption_RawByteFilterEquivalence(t *testing.T) {
	oid, _ := primitive.ObjectIDFromHex("60a000000000000000000088")
	filter := bson.D{{Key: "_id", Value: bson.D{
		{Key: "$type", Value: "objectId"},
		{Key: "$gte", Value: oid},
	}}}

	filterBytes, err := bson.Marshal(filter)
	if err != nil {
		t.Fatalf("failed to marshal filter: %v", err)
	}

	var roundtrip bson.D
	if err := bson.Unmarshal(filterBytes, &roundtrip); err != nil {
		t.Fatalf("failed to unmarshal filter: %v", err)
	}

	roundtripBytes, _ := bson.Marshal(roundtrip)
	if !bytes.Equal(filterBytes, roundtripBytes) {
		t.Errorf("expected byte-exact filter roundtrip equivalence")
	}
}

func TestCalculatePartitionCount(t *testing.T) {
	tests := []struct {
		name                string
		totalCount          int64
		minDocsPerPartition int
		maxPartitions       int
		expected            int
	}{
		{
			name:                "SmallCollectionBelowMinDocs",
			totalCount:          500,
			minDocsPerPartition: 1000,
			maxPartitions:       10,
			expected:            1,
		},
		{
			name:                "ModerateCollectionExactMultiple",
			totalCount:          4000,
			minDocsPerPartition: 1000,
			maxPartitions:       10,
			expected:            4,
		},
		{
			name:                "ModerateCollectionWithRemainder",
			totalCount:          4500,
			minDocsPerPartition: 1000,
			maxPartitions:       10,
			expected:            4,
		},
		{
			name:                "HugeCollectionCappedAtMaxPartitions",
			totalCount:          100000,
			minDocsPerPartition: 1000,
			maxPartitions:       8,
			expected:            8,
		},
		{
			name:                "ZeroDocumentCount",
			totalCount:          0,
			minDocsPerPartition: 1000,
			maxPartitions:       10,
			expected:            1,
		},
		{
			name:                "NonPositiveConfigsGuards",
			totalCount:          5000,
			minDocsPerPartition: 0,
			maxPartitions:       0,
			expected:            1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := CalculatePartitionCount(tc.totalCount, tc.minDocsPerPartition, tc.maxPartitions)
			if got != tc.expected {
				t.Errorf("CalculatePartitionCount(%d, %d, %d) = %d; want %d",
					tc.totalCount, tc.minDocsPerPartition, tc.maxPartitions, got, tc.expected)
			}
		})
	}
}

func TestClampPartitionsWithGlobalMinSafeIDs_MultiPartitionReconfiguration(t *testing.T) {
	// Raw 4 partitions for string _id: ["", "e"), ["e", "j"), ["j", "p"), ["p", +inf)
	rawPartitions := []bson.D{
		{{Key: "_id", Value: bson.D{{Key: "$type", Value: "string"}, {Key: "$lt", Value: "e"}}}},
		{{Key: "_id", Value: bson.D{{Key: "$type", Value: "string"}, {Key: "$gte", Value: "e"}, {Key: "$lt", Value: "j"}}}},
		{{Key: "_id", Value: bson.D{{Key: "$type", Value: "string"}, {Key: "$gte", Value: "j"}, {Key: "$lt", Value: "p"}}}},
		{{Key: "_id", Value: bson.D{{Key: "$type", Value: "string"}, {Key: "$gte", Value: "p"}}}},
	}

	// Safe watermark is at string "m" (which falls inside partition 2 ["j", "p"))
	globalMinSafeIDs := map[BSONType]any{
		BSONTypeString: "m",
	}

	clamped := ClampPartitionsWithGlobalMinSafeIDs(rawPartitions, globalMinSafeIDs)

	if len(clamped) != 4 {
		t.Fatalf("expected 4 partitions, got %d", len(clamped))
	}

	// Partition 0: entirely < "m" -> skipped ($exists: false)
	expected0 := bson.D{{Key: "_id", Value: bson.D{{Key: "$exists", Value: false}}}}
	if diff := cmp.Diff(expected0, clamped[0]); diff != "" {
		t.Errorf("partition 0 mismatch (-want +got):\n%s", diff)
	}

	// Partition 1: entirely < "m" -> skipped ($exists: false)
	expected1 := bson.D{{Key: "_id", Value: bson.D{{Key: "$exists", Value: false}}}}
	if diff := cmp.Diff(expected1, clamped[1]); diff != "" {
		t.Errorf("partition 1 mismatch (-want +got):\n%s", diff)
	}

	// Partition 2: straddles "m" -> clamped lower bound $gte: "m", $lt: "p"
	expected2 := bson.D{{Key: "_id", Value: bson.D{
		{Key: "$type", Value: "string"},
		{Key: "$gte", Value: "m"},
		{Key: "$lt", Value: "p"},
	}}}
	if diff := cmp.Diff(expected2, clamped[2]); diff != "" {
		t.Errorf("partition 2 mismatch (-want +got):\n%s", diff)
	}

	// Partition 3: entirely >= "p" > "m" -> untouched
	expected3 := bson.D{{Key: "_id", Value: bson.D{
		{Key: "$type", Value: "string"},
		{Key: "$gte", Value: "p"},
	}}}
	if diff := cmp.Diff(expected3, clamped[3]); diff != "" {
		t.Errorf("partition 3 mismatch (-want +got):\n%s", diff)
	}
}

func TestClampPartitionsWithGlobalMinSafeIDs_MixedTypesDifferentProgress(t *testing.T) {
	// Partition 1 has mixed types in $or:
	// - String: ["e", "j") -> entirely below "m"
	// - Number: [50, 100) -> straddles number watermark 75
	partition1 := bson.D{
		{Key: "$or", Value: bson.A{
			bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: "string"}, {Key: "$gte", Value: "e"}, {Key: "$lt", Value: "j"}}}},
			bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: "number"}, {Key: "$gte", Value: int64(50)}, {Key: "$lt", Value: int64(100)}}}},
		}},
	}

	globalMinSafeIDs := map[BSONType]any{
		BSONTypeString: "m",
		BSONTypeNumber: int64(75),
	}

	clamped := ClampPartitionsWithGlobalMinSafeIDs([]bson.D{partition1}, globalMinSafeIDs)

	if len(clamped) != 1 {
		t.Fatalf("expected 1 partition, got %d", len(clamped))
	}

	// String clause was dropped because it's completely below "m".
	// Number clause was clamped to $gte: 75, $lt: 100.
	// Because only 1 clause remains, it unrolls from $or into a single type clause.
	expected := bson.D{{Key: "_id", Value: bson.D{
		{Key: "$type", Value: "number"},
		{Key: "$gte", Value: int64(75)},
		{Key: "$lt", Value: int64(100)},
	}}}
	if diff := cmp.Diff(expected, clamped[0]); diff != "" {
		t.Errorf("mixed type partition mismatch (-want +got):\n%s", diff)
	}
}

func TestClampPartitionsWithGlobalMinSafeIDs_ObjectIDInference(t *testing.T) {
	oid1, _ := primitive.ObjectIDFromHex("60a000000000000000000010")
	oid2, _ := primitive.ObjectIDFromHex("60a000000000000000000020")
	oid3, _ := primitive.ObjectIDFromHex("60a000000000000000000030")

	// 3 partitions with implicit ObjectID type (no explicit $type field)
	rawPartitions := []bson.D{
		{{Key: "_id", Value: bson.D{{Key: "$lt", Value: oid1}}}},
		{{Key: "_id", Value: bson.D{{Key: "$gte", Value: oid1}, {Key: "$lt", Value: oid3}}}},
		{{Key: "_id", Value: bson.D{{Key: "$gte", Value: oid3}}}},
	}

	globalMinSafeIDs := map[BSONType]any{
		BSONTypeObjectID: oid2,
	}

	clamped := ClampPartitionsWithGlobalMinSafeIDs(rawPartitions, globalMinSafeIDs)

	// Partition 0: < oid1 <= oid2 -> skipped ($exists: false)
	expected0 := bson.D{{Key: "_id", Value: bson.D{{Key: "$exists", Value: false}}}}
	if diff := cmp.Diff(expected0, clamped[0]); diff != "" {
		t.Errorf("partition 0 mismatch (-want +got):\n%s", diff)
	}

	// Partition 1: oid1 < oid2 < oid3 -> clamped to $gte: oid2, $lt: oid3
	expected1 := bson.D{{Key: "_id", Value: bson.D{
		{Key: "$type", Value: "objectId"},
		{Key: "$gte", Value: oid2},
		{Key: "$lt", Value: oid3},
	}}}
	if diff := cmp.Diff(expected1, clamped[1]); diff != "" {
		t.Errorf("partition 1 mismatch (-want +got):\n%s", diff)
	}

	// Partition 2: >= oid3 > oid2 -> untouched
	expected2 := bson.D{{Key: "_id", Value: bson.D{
		{Key: "$type", Value: "objectId"},
		{Key: "$gte", Value: oid3},
	}}}
	if diff := cmp.Diff(expected2, clamped[2]); diff != "" {
		t.Errorf("partition 2 mismatch (-want +got):\n%s", diff)
	}
}

func TestClampPartitionsWithGlobalMinSafeIDs_UnpartitionedSingleFilter(t *testing.T) {
	oid, _ := primitive.ObjectIDFromHex("60a000000000000000000050")
	globalMinSafeIDs := map[BSONType]any{
		BSONTypeObjectID: oid,
		BSONTypeString:   "user_100",
	}

	clamped := ClampPartitionsWithGlobalMinSafeIDs([]bson.D{{}}, globalMinSafeIDs)

	if len(clamped) != 1 {
		t.Fatalf("expected 1 partition, got %d", len(clamped))
	}

	// Should produce $or with both types starting at their safe watermark
	expected := bson.D{
		{Key: "$or", Value: []bson.D{
			{{Key: "_id", Value: bson.D{{Key: "$type", Value: "objectId"}, {Key: "$gte", Value: oid}}}},
			{{Key: "_id", Value: bson.D{{Key: "$type", Value: "string"}, {Key: "$gte", Value: "user_100"}}}},
		}},
	}
	if diff := cmp.Diff(expected, clamped[0]); diff != "" {
		t.Errorf("unpartitioned filter clamp mismatch (-want +got):\n%s", diff)
	}
}

func TestIsFilterSkipped(t *testing.T) {
	skippedFilter := bson.D{{Key: "_id", Value: bson.D{{Key: "$exists", Value: false}}}}
	if !IsFilterSkipped(skippedFilter) {
		t.Errorf("expected IsFilterSkipped to return true for {_id: {$exists: false}}")
	}

	activeFilter := bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: "string"}, {Key: "$gte", Value: "abc"}}}}
	if IsFilterSkipped(activeFilter) {
		t.Errorf("expected IsFilterSkipped to return false for active filter")
	}

	emptyFilter := bson.D{}
	if IsFilterSkipped(emptyFilter) {
		t.Errorf("expected IsFilterSkipped to return false for empty filter")
	}
}

func TestExtractTypeRangeBoundariesFromFilter(t *testing.T) {
	oid1, _ := primitive.ObjectIDFromHex("60a000000000000000000010")
	oid2, _ := primitive.ObjectIDFromHex("60a000000000000000000020")

	// Multi-type $or filter:
	// - string: ["a", "z")
	// - objectId: [oid1, oid2)
	// - number: < 1000
	filter := bson.D{
		{Key: "$or", Value: bson.A{
			bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: "string"}, {Key: "$gte", Value: "a"}, {Key: "$lt", Value: "z"}}}},
			bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: "objectId"}, {Key: "$gte", Value: oid1}, {Key: "$lt", Value: oid2}}}},
			bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: "number"}, {Key: "$lt", Value: int64(1000)}}}},
		}},
	}

	boundaries := ExtractTypeRangeBoundariesFromFilter(filter)

	if len(boundaries) != 3 {
		t.Fatalf("expected 3 boundaries, got %d", len(boundaries))
	}

	// String boundary
	strB := boundaries[BSONTypeString]
	if strB == nil || strB.RangeStartID != "a" || strB.RangeEndID != "z" {
		t.Errorf("string boundary mismatch: %+v", strB)
	}

	// ObjectID boundary
	oidB := boundaries[BSONTypeObjectID]
	if oidB == nil || oidB.RangeStartID != oid1 || oidB.RangeEndID != oid2 {
		t.Errorf("objectID boundary mismatch: %+v", oidB)
	}

	// Number boundary (unbounded start)
	numB := boundaries[BSONTypeNumber]
	if numB == nil || numB.RangeStartID != nil || numB.RangeEndID != int64(1000) {
		t.Errorf("number boundary mismatch: %+v", numB)
	}
}

func TestBackfillPartitionTracker_MarkCompleted_CompletedPartitionSaved(t *testing.T) {
	tmpDir := t.TempDir()
	log := logger.New()

	cpPath := filepath.Join(tmpDir, "backfillCheckpoint-testdb-testcoll-partition-0-of-4.json")
	oidEnd, _ := primitive.ObjectIDFromHex("60a000000000000000000010")

	// Partition 0 is skipped because it was already completed (SavedLastID == RangeEndID)
	cp := &PartitionCheckpoint{
		Database:                "testdb",
		Collection:              "testcoll",
		PartitionIndex:          0,
		TotalSplits:             4,
		ApproximateDocsMigrated: 0,
		TypeProgress: map[BSONType]*TypeRangeBoundary{
			BSONTypeObjectID: {
				BSONType:    BSONTypeObjectID,
				RangeEndID:  oidEnd,
				SavedLastID: oidEnd,
			},
		},
		UpdatedAt: time.Now().UTC(),
	}

	tracker := NewBackfillPartitionTracker(log, cp, cpPath, time.Minute, 100)
	tracker.Start(context.Background())

	// Simulate 0 batches read/acked, partition finishes immediately and calls MarkCompleted
	tracker.MarkCompleted()
	tracker.Close()

	// Verify checkpoint file is physically written to disk
	loadedCP, err := LoadPartitionCheckpoint(cpPath)
	if err != nil {
		t.Fatalf("expected checkpoint to be saved to disk, got err: %v", err)
	}
	if loadedCP == nil {
		t.Fatalf("expected non-nil loaded checkpoint")
	}
	if loadedCP.PartitionIndex != 0 || loadedCP.TotalSplits != 4 {
		t.Errorf("unexpected loaded checkpoint metadata: %+v", loadedCP)
	}
	if loadedCP.TypeProgress[BSONTypeObjectID].SavedLastID != oidEnd {
		t.Errorf("expected SavedLastID to be %v, got %v", oidEnd, loadedCP.TypeProgress[BSONTypeObjectID].SavedLastID)
	}
}

func TestBuildStripedSplitOrder(t *testing.T) {
	totalSplits := 10
	cps := make([]*PartitionCheckpoint, totalSplits)
	for i := 0; i < totalSplits; i++ {
		cps[i] = &PartitionCheckpoint{
			PartitionIndex: i,
			TotalSplits:    totalSplits,
			Completed:      i == 0 || i == 4,
		}
	}

	order := buildStripedSplitOrder(totalSplits, cps, 3)
	// Expected stride = ceil(10 / 3) = 4:
	// offset 0: 0 (skip), 4 (skip), 8
	// offset 1: 1, 5, 9
	// offset 2: 2, 6
	// offset 3: 3, 7
	want := []int{8, 1, 5, 9, 2, 6, 3, 7}
	if diff := cmp.Diff(want, order); diff != "" {
		t.Errorf("buildStripedSplitOrder mismatch (-want +got):\n%s", diff)
	}
}

func TestSplitExecutionState_MarksCompletedOnlyAfterLastWriterAck(t *testing.T) {
	tmpDir := t.TempDir()
	log := logger.New()

	// 1. Happy path: reader finishes and steals next split while 3 batches complete out-of-order on shared writers.
	cp0Path := GetPartitionCheckpointPath(tmpDir, "db", "coll", 0, 2)
	oid1, _ := primitive.ObjectIDFromHex("60a000000000000000000001")
	oid2, _ := primitive.ObjectIDFromHex("60a000000000000000000002")
	oid3, _ := primitive.ObjectIDFromHex("60a000000000000000000003")
	oidEnd, _ := primitive.ObjectIDFromHex("60a000000000000000000010")

	cp0 := &PartitionCheckpoint{
		Database:       "db",
		Collection:     "coll",
		PartitionIndex: 0,
		TotalSplits:    2,
		TypeProgress: map[BSONType]*TypeRangeBoundary{
			BSONTypeObjectID: {BSONType: BSONTypeObjectID, RangeEndID: oidEnd},
		},
	}
	splitCtx0, cancelSplit0 := context.WithCancel(t.Context())
	defer cancelSplit0()
	tracker0 := NewBackfillPartitionTracker(log, cp0, cp0Path, time.Minute, 100)
	tracker0.Start(splitCtx0)

	state0 := newSplitExecutionState(0, tracker0, cancelSplit0, log)
	seq1 := tracker0.RegisterBatch([]any{bson.D{{Key: "_id", Value: oid1}}})
	state0.retainBatch()
	seq2 := tracker0.RegisterBatch([]any{bson.D{{Key: "_id", Value: oid2}}})
	state0.retainBatch()
	seq3 := tracker0.RegisterBatch([]any{bson.D{{Key: "_id", Value: oid3}}})
	state0.retainBatch()

	// Reader hits EOF and releases its ref immediately while writers are still in-flight!
	state0.release(nil, false)
	if tracker0.GetCheckpoint().IsCompleted() {
		t.Fatal("split 0 marked completed prematurely before writer batches finished")
	}

	// Shared writers ack out-of-order: seq3, seq1, then seq2
	tracker0.AckBatch(seq3, 1)
	state0.release(nil, false)
	tracker0.AckBatch(seq1, 1)
	state0.release(nil, false)
	if tracker0.GetCheckpoint().IsCompleted() {
		t.Fatal("split 0 marked completed while seq2 still in-flight")
	}

	tracker0.AckBatch(seq2, 1)
	state0.release(nil, false)

	loaded0, err := LoadPartitionCheckpoint(cp0Path)
	if err != nil || loaded0 == nil {
		t.Fatalf("LoadPartitionCheckpoint(0) failed: %v", err)
	}
	if !loaded0.IsCompleted() {
		t.Error("expected split 0 checkpoint to be marked Completed after final writer ack")
	}
	if loaded0.ApproximateDocsMigrated != 3 {
		t.Errorf("ApproximateDocsMigrated = %d, want 3", loaded0.ApproximateDocsMigrated)
	}
	if loaded0.TypeProgress[BSONTypeObjectID].SavedLastID != oid3 {
		t.Errorf("SavedLastID = %v, want %v", loaded0.TypeProgress[BSONTypeObjectID].SavedLastID, oid3)
	}
	if splitCtx0.Err() == nil {
		t.Error("expected splitCtx0 to be cancelled when splitExecutionState completed")
	}

	// 2. Failure path: aborted batch must NOT mark checkpoint Completed, but MUST flush contiguous progress and cancel splitCtx.
	cp1Path := GetPartitionCheckpointPath(tmpDir, "db", "coll", 1, 2)
	cp1 := &PartitionCheckpoint{
		Database:       "db",
		Collection:     "coll",
		PartitionIndex: 1,
		TotalSplits:    2,
		TypeProgress: map[BSONType]*TypeRangeBoundary{
			BSONTypeObjectID: {BSONType: BSONTypeObjectID, RangeStartID: oidEnd},
		},
	}
	splitCtx1, cancelSplit1 := context.WithCancel(t.Context())
	defer cancelSplit1()
	tracker1 := NewBackfillPartitionTracker(log, cp1, cp1Path, time.Minute, 100)
	tracker1.Start(splitCtx1)

	state1 := newSplitExecutionState(1, tracker1, cancelSplit1, log)
	seq1A := tracker1.RegisterBatch([]any{bson.D{{Key: "_id", Value: oidEnd}}})
	state1.retainBatch()
	_ = tracker1.RegisterBatch([]any{bson.D{{Key: "_id", Value: primitive.NewObjectID()}}})
	state1.retainBatch()

	tracker1.AckBatch(seq1A, 1)
	state1.release(nil, false)
	state1.release(nil, true)
	state1.release(context.Canceled, true)

	loaded1, err := LoadPartitionCheckpoint(cp1Path)
	if err != nil || loaded1 == nil {
		t.Fatalf("LoadPartitionCheckpoint(1) failed: %v", err)
	}
	if loaded1.IsCompleted() {
		t.Error("aborted split 1 must NOT be marked Completed")
	}
	if loaded1.ApproximateDocsMigrated != 1 {
		t.Errorf("ApproximateDocsMigrated = %d, want 1", loaded1.ApproximateDocsMigrated)
	}
	if splitCtx1.Err() == nil {
		t.Error("expected splitCtx1 to be cancelled on abort")
	}
}

func TestWorkStealing_UpfrontCheckpointsSurviveMidQueueInterruption(t *testing.T) {
	tmpDir := t.TempDir()
	dbName := "prod_db"
	collName := "orders"
	log := logger.New()

	const totalSplits = 16
	const configMaxSplits = 20 // Simulates Partition() deduplicating 20 -> 16 splits
	const maxReaders = 2

	partitions := make([]bson.D, totalSplits)
	partitionCheckpoints := make([]*PartitionCheckpoint, totalSplits)
	for i := 0; i < totalSplits; i++ {
		startKey := fmt.Sprintf("order_%04d", i*100)
		endKey := fmt.Sprintf("order_%04d", (i+1)*100)
		cond := bson.D{{Key: "$type", Value: "string"}}
		if i > 0 {
			cond = append(cond, bson.E{Key: "$gte", Value: startKey})
		}
		if i < totalSplits-1 {
			cond = append(cond, bson.E{Key: "$lt", Value: endKey})
		}
		partitions[i] = bson.D{{Key: "_id", Value: cond}}
		partitionCheckpoints[i] = buildFreshPartitionCheckpoint(dbName, collName, i, totalSplits, configMaxSplits, partitions[i], nil)
	}

	// Upfront persistence guarantees all 16 files exist before splitQueue starts.
	if err := persistInitialSplitCheckpoints(tmpDir, dbName, collName, partitionCheckpoints); err != nil {
		t.Fatalf("persistInitialSplitCheckpoints() failed: %v", err)
	}

	// Simulate Ctrl+C after 2 completed splits and 2 in-flight splits (12 splits unpopped in splitQueue).
	splitOrder := buildStripedSplitOrder(totalSplits, partitionCheckpoints, maxReaders)
	for step, splitIdx := range splitOrder {
		if step >= 4 {
			break
		}
		cpPath := GetPartitionCheckpointPath(tmpDir, dbName, collName, splitIdx, totalSplits)
		tracker := NewBackfillPartitionTracker(log, partitionCheckpoints[splitIdx], cpPath, time.Minute, 10)
		if step < 2 {
			seq := tracker.RegisterBatch([]any{bson.D{{Key: "_id", Value: fmt.Sprintf("order_%04d", splitIdx*100+50)}}})
			tracker.AckBatch(seq, 50)
			tracker.MarkCompleted()
		} else {
			seq := tracker.RegisterBatch([]any{bson.D{{Key: "_id", Value: fmt.Sprintf("order_%04d", splitIdx*100+25)}}})
			tracker.AckBatch(seq, 25)
		}
		tracker.Close()
	}

	// Restart with unchanged configMaxSplits (20) must hit ResumptionModeDirect and preserve 150 migrated docs!
	plan, err := DetermineBackfillResumptionPlan(tmpDir, dbName, collName, configMaxSplits)
	if err != nil {
		t.Fatalf("DetermineBackfillResumptionPlan() error = %v", err)
	}
	if plan.Mode != ResumptionModeDirect {
		t.Fatalf("plan.Mode = %v, want ResumptionModeDirect", plan.Mode)
	}
	if plan.TotalDocsMigrated() != 150 {
		t.Errorf("plan.TotalDocsMigrated() = %d, want 150", plan.TotalDocsMigrated())
	}
}

func TestTypeIsolatedCheckpoints_DirectAndGlobalMinResume(t *testing.T) {
	tmpDir := t.TempDir()
	dbName := "mixed_db"
	collName := "mixed_coll"

	oid1, _ := primitive.ObjectIDFromHex("60a000000000000000000010")
	oid2, _ := primitive.ObjectIDFromHex("60a000000000000000000020")
	oidSaved, _ := primitive.ObjectIDFromHex("60a000000000000000000015")

	// 5 type-isolated splits across string (0..1), objectId (2..3), and bool (4)
	filters := []bson.D{
		{{Key: "_id", Value: bson.D{{Key: "$type", Value: "string"}, {Key: "$lt", Value: "m"}}}},
		{{Key: "_id", Value: bson.D{{Key: "$type", Value: "string"}, {Key: "$gte", Value: "m"}}}},
		{{Key: "_id", Value: bson.D{{Key: "$type", Value: "objectId"}, {Key: "$lt", Value: oid1}}}},
		{{Key: "_id", Value: bson.D{{Key: "$type", Value: "objectId"}, {Key: "$gte", Value: oid1}, {Key: "$lt", Value: oid2}}}},
		{{Key: "_id", Value: bson.D{{Key: "$type", Value: "bool"}, {Key: "$gte", Value: false}}}},
	}
	discoveredTypes := []BSONType{BSONTypeString, BSONTypeObjectID, BSONTypeBool}

	for i, f := range filters {
		cp := buildFreshPartitionCheckpoint(dbName, collName, i, len(filters), len(filters), f, discoveredTypes)
		if len(cp.TypeProgress) != 1 {
			t.Fatalf("split %d TypeProgress has %d types (%v), want strictly 1 isolated type", i, len(cp.TypeProgress), cp.TypeProgress)
		}
		switch i {
		case 0, 2, 4:
			cp.Completed = true
			cp.ApproximateDocsMigrated = 50
		case 1:
			cp.TypeProgress[BSONTypeString].SavedLastID = "p"
			cp.ApproximateDocsMigrated = 25
		case 3:
			cp.TypeProgress[BSONTypeObjectID].SavedLastID = oidSaved
			cp.ApproximateDocsMigrated = 30
		}
		if err := SavePartitionCheckpoint(GetPartitionCheckpointPath(tmpDir, dbName, collName, i, len(filters)), cp); err != nil {
			t.Fatalf("SavePartitionCheckpoint(%d) failed: %v", i, err)
		}
	}

	// 1. Direct resume with matching split count (5)
	directPlan, err := DetermineBackfillResumptionPlan(tmpDir, dbName, collName, 5)
	if err != nil {
		t.Fatalf("DetermineBackfillResumptionPlan(5) failed: %v", err)
	}
	if directPlan.Mode != ResumptionModeDirect {
		t.Fatalf("directPlan.Mode = %v, want ResumptionModeDirect", directPlan.Mode)
	}
	if !IsFilterSkipped(directPlan.PartitionFilters[0]) || !IsFilterSkipped(directPlan.PartitionFilters[2]) || !IsFilterSkipped(directPlan.PartitionFilters[4]) {
		t.Errorf("completed splits 0, 2, 4 must produce skipped filter: %v", directPlan.PartitionFilters)
	}
	wantSplit3 := bson.D{{Key: "_id", Value: bson.D{
		{Key: "$type", Value: "objectId"},
		{Key: "$gte", Value: oidSaved},
		{Key: "$lt", Value: oid2},
	}}}
	if diff := cmp.Diff(wantSplit3, directPlan.PartitionFilters[3]); diff != "" {
		t.Errorf("direct resume split 3 mismatch (-want +got):\n%s", diff)
	}

	// 2. Repartition resume with changed split count (5 -> 10):
	// bool was 100% completed across all splits containing it, so CompletedTypes[BSONTypeBool] must be true
	// and ClampPartitionsWithResumptionPlan must skip bool splits rather than re-scanning them!
	repartPlan, err := DetermineBackfillResumptionPlan(tmpDir, dbName, collName, 10)
	if err != nil {
		t.Fatalf("DetermineBackfillResumptionPlan(10) failed: %v", err)
	}
	if repartPlan.Mode != ResumptionModeResampleWithGlobalMin {
		t.Fatalf("repartPlan.Mode = %v, want ResumptionModeResampleWithGlobalMin", repartPlan.Mode)
	}
	if !repartPlan.CompletedTypes[BSONTypeBool] {
		t.Errorf("repartPlan.CompletedTypes = %v, want BSONTypeBool marked completed", repartPlan.CompletedTypes)
	}
	clampedBool := ClampPartitionsWithResumptionPlan(
		[]bson.D{{{Key: "_id", Value: bson.D{{Key: "$type", Value: "bool"}, {Key: "$gte", Value: false}}}}},
		repartPlan.GlobalMinSafeIDs,
		repartPlan.CompletedTypes,
	)
	if !IsFilterSkipped(clampedBool[0]) {
		t.Errorf("clamped completed bool split = %v, want skipped filter", clampedBool[0])
	}

	// Unstarted type (minID == nil in GlobalMinSafeIDs) clamped onto unpartitioned {} filter must NOT be dropped!
	unstartedClamp := ClampPartitionsWithResumptionPlan(
		[]bson.D{{}},
		map[BSONType]any{BSONTypeString: "p", BSONTypeNumber: nil},
		nil,
	)
	wantUnstarted := bson.D{{Key: "$or", Value: []bson.D{
		{{Key: "_id", Value: bson.D{{Key: "$type", Value: "number"}}}},
		{{Key: "_id", Value: bson.D{{Key: "$type", Value: "string"}, {Key: "$gte", Value: "p"}}}},
	}}}
	if diff := cmp.Diff(wantUnstarted, unstartedClamp[0]); diff != "" {
		t.Errorf("unstarted type {} clamp mismatch (-want +got):\n%s", diff)
	}

	// Repartitioned checkpoint built from clamped partition preserves GlobalMinSafeIDs watermark on disk.
	rawSplit0 := bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: "string"}, {Key: "$lt", Value: "doc_0180"}}}}
	clampedSplits := ClampPartitionsWithResumptionPlan([]bson.D{rawSplit0}, map[BSONType]any{BSONTypeString: "doc_0150"}, nil)
	repartCP := buildFreshPartitionCheckpoint(dbName, collName, 0, 2, 2, clampedSplits[0], []BSONType{BSONTypeString})
	if gotStart := repartCP.TypeProgress[BSONTypeString].RangeStartID; gotStart != "doc_0150" {
		t.Errorf("repartitioned checkpoint RangeStartID = %v, want clamped watermark %q", gotStart, "doc_0150")
	}

	// Unpartitioned [{}] fallback on repartitioned checkpoint retains fallback types so ValidateCheckpointSet succeeds.
	fallbackCP := buildFreshPartitionCheckpoint(dbName, collName, 0, 1, 4, bson.D{}, []BSONType{BSONTypeString})
	if !ValidateCheckpointSet([]*PartitionCheckpoint{fallbackCP}, 1) {
		t.Errorf("ValidateCheckpointSet([fallbackCP], 1) = false, want true (TypeProgress=%v)", fallbackCP.TypeProgress)
	}
}

func TestPrepareParallelBackfillState_ResamplePersistsSkippedAndPreservesOnPartitionError(t *testing.T) {
	silentLog := logger.New()
	silentLog.SetOutput(io.Discard)

	seedHistoricalTwoSplits := func(t *testing.T, dir, dbName, collName string) {
		t.Helper()
		cp0 := &PartitionCheckpoint{
			Database:                dbName,
			Collection:              collName,
			PartitionIndex:          0,
			TotalSplits:             2,
			ConfigMaxSplits:         2,
			ApproximateDocsMigrated: 3000,
			TypeProgress: map[BSONType]*TypeRangeBoundary{
				BSONTypeString: {BSONType: BSONTypeString, RangeStartID: "user_0000", SavedLastID: "user_0600"},
			},
			UpdatedAt: time.Now().UTC(),
		}
		cp1 := &PartitionCheckpoint{
			Database:                dbName,
			Collection:              collName,
			PartitionIndex:          1,
			TotalSplits:             2,
			ConfigMaxSplits:         2,
			ApproximateDocsMigrated: 2,
			Completed:               true,
			TypeProgress: map[BSONType]*TypeRangeBoundary{
				BSONTypeBool: {BSONType: BSONTypeBool, RangeStartID: false, SavedLastID: true},
			},
			UpdatedAt: time.Now().UTC(),
		}
		if err := SavePartitionCheckpoint(GetPartitionCheckpointPath(dir, dbName, collName, 0, 2), cp0); err != nil {
			t.Fatal(err)
		}
		if err := SavePartitionCheckpoint(GetPartitionCheckpointPath(dir, dbName, collName, 1, 2), cp1); err != nil {
			t.Fatal(err)
		}
	}

	newMockSourceCollection := func(t *testing.T, dbName, collName string, ids []any) *mongo.Collection {
		t.Helper()
		store := newMockBTreeCollection(ids, false, false)
		deployment := newInMemoryMongoDeployment()
		clientOpts := options.Client().SetMonitor(&event.CommandMonitor{
			Started: func(_ context.Context, cse *event.CommandStartedEvent) {
				deployment.enqueueResponse(store.respond(cse.DatabaseName, cse.CommandName, cse.Command))
			},
		})
		clientOpts.Deployment = deployment
		client, err := mongo.Connect(t.Context(), clientOpts)
		if err != nil {
			t.Fatalf("mongo.Connect(mock) failed: %v", err)
		}
		t.Cleanup(func() { _ = client.Disconnect(context.Background()) })
		return client.Database(dbName).Collection(collName)
	}

	var rawIDs []any
	for i := 0; i < 1000; i++ {
		rawIDs = append(rawIDs, fmt.Sprintf("user_%04d", i))
	}
	rawIDs = append(rawIDs, false, true)

	t.Run("ResampleWithGlobalMin_PersistsSkippedSplitsForSubsequentRuns", func(t *testing.T) {
		tmpDir := t.TempDir()
		const dbName = "repart_db"
		const collName = "repart_coll"
		seedHistoricalTwoSplits(t, tmpDir, dbName, collName)

		srcColl := newMockSourceCollection(t, dbName, collName, rawIDs)
		mig := NewMigrator(&config.Config{
			MaxReadPartitions:   4,
			MinDocsPerPartition: 100,
			SampleSize:          64,
			IDTypeForPartition:  "auto",
		}, silentLog)

		partitions, checkpoints, prevDocs, alreadyCompleted, err := mig.prepareParallelBackfillState(
			t.Context(),
			dbName,
			collName,
			srcColl,
			tmpDir,
			int64(len(rawIDs)),
			MigrateOptions{},
		)
		if err != nil {
			t.Fatalf("prepareParallelBackfillState() unexpected error: %v", err)
		}
		if alreadyCompleted {
			t.Fatalf("alreadyCompleted = true on partially migrated collection, want false")
		}
		if prevDocs != 3002 {
			t.Errorf("previouslyMigratedDocs = %d, want 3002", prevDocs)
		}

		// Verify all 0..N-1 new checkpoints are already persisted on disk before workers run,
		// including skipped splits (both lower string splits < "user_0600" and completed bool split).
		diskCPs, err := ListPartitionCheckpoints(tmpDir, dbName, collName)
		if err != nil || len(diskCPs) != len(partitions) {
			t.Fatalf("ListPartitionCheckpoints() len = %d (err=%v), want %d", len(diskCPs), err, len(partitions))
		}

		skippedCount := 0
		for i, cp := range checkpoints {
			cpPath := GetPartitionCheckpointPath(tmpDir, dbName, collName, i, len(checkpoints))
			if cp.IsCompleted() {
				skippedCount++
				// Mirror worker fast-exit: skipped splits exit immediately without calling tracker.MarkCompleted().
				continue
			}
			tracker := NewBackfillPartitionTracker(silentLog, cp, cpPath, time.Minute, 10)
			tracker.MarkCompleted()
			tracker.Close()
		}
		if skippedCount < 2 {
			t.Fatalf("skippedCount = %d, want >= 2 (completed bool split + lower string split)", skippedCount)
		}

		// Subsequent run must see a complete 100% finished checkpoint set (never ResumptionModeFresh).
		_, _, finalDocs, doneNow, err := mig.prepareParallelBackfillState(
			t.Context(),
			dbName,
			collName,
			srcColl,
			tmpDir,
			int64(len(rawIDs)),
			MigrateOptions{},
		)
		if err != nil {
			t.Fatalf("3rd run prepareParallelBackfillState() unexpected error: %v", err)
		}
		if !doneNow {
			t.Fatalf("3rd run alreadyCompleted = false, want true (skipped splits must remain persisted on disk)")
		}
		if finalDocs != 3002 {
			t.Errorf("3rd run previouslyMigratedDocs = %d, want 3002", finalDocs)
		}
	})

	t.Run("PartitionFailure_PreservesHistoricalCheckpointsOnDisk", func(t *testing.T) {
		assertPreserved := func(t *testing.T, tmpDir, dbName, collName string) {
			t.Helper()
			preservedPlan, planErr := DetermineBackfillResumptionPlan(tmpDir, dbName, collName, 2)
			if planErr != nil {
				t.Fatalf("DetermineBackfillResumptionPlan(2) after failed Partition failed: %v", planErr)
			}
			if preservedPlan.Mode != ResumptionModeDirect {
				t.Fatalf("preservedPlan.Mode = %v, want ResumptionModeDirect (historical checkpoints must not be wiped before Partition succeeds)", preservedPlan.Mode)
			}
			if preservedPlan.TotalDocsMigrated() != 3002 {
				t.Errorf("preservedPlan.TotalDocsMigrated() = %d, want 3002", preservedPlan.TotalDocsMigrated())
			}
		}

		newHookedSourceCollection := func(t *testing.T, dbName, collName string, ids []any, failStage2 bool, onStart func(cmdName string, cmd bson.Raw)) *mongo.Collection {
			t.Helper()
			store := newMockBTreeCollection(ids, false, false)
			store.failStage2 = failStage2
			deployment := newInMemoryMongoDeployment()
			clientOpts := options.Client().SetMonitor(&event.CommandMonitor{
				Started: func(_ context.Context, cse *event.CommandStartedEvent) {
					if onStart != nil {
						onStart(cse.CommandName, cse.Command)
					}
					deployment.enqueueResponse(store.respond(cse.DatabaseName, cse.CommandName, cse.Command))
				},
			})
			clientOpts.Deployment = deployment
			client, err := mongo.Connect(t.Context(), clientOpts)
			if err != nil {
				t.Fatalf("mongo.Connect(mock) failed: %v", err)
			}
			t.Cleanup(func() { _ = client.Disconnect(context.Background()) })
			return client.Database(dbName).Collection(collName)
		}

		cases := []struct {
			name        string
			preCancel   bool
			failStage2  bool
			cancelStage string
		}{
			{name: "Stage1_PreCanceled", preCancel: true},
			{name: "Stage2_DBError", failStage2: true},
			{name: "Stage2_CanceledMidProbe", cancelStage: "find"},
			{name: "Stage3_CanceledMidSample", cancelStage: "aggregate"},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				tmpDir := t.TempDir()
				const dbName = "preserve_db"
				const collName = "preserve_coll"
				seedHistoricalTwoSplits(t, tmpDir, dbName, collName)

				runCtx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if tc.preCancel {
					cancel()
				}

				srcColl := newHookedSourceCollection(t, dbName, collName, rawIDs, tc.failStage2, func(cmdName string, _ bson.Raw) {
					if tc.cancelStage != "" && cmdName == tc.cancelStage {
						cancel()
					}
				})
				mig := NewMigrator(&config.Config{
					MaxReadPartitions:   4,
					MinDocsPerPartition: 100,
					SampleSize:          64,
					IDTypeForPartition:  "auto",
				}, silentLog)

				_, _, _, _, err := mig.prepareParallelBackfillState(
					runCtx,
					dbName,
					collName,
					srcColl,
					tmpDir,
					int64(len(rawIDs)),
					MigrateOptions{},
				)
				if err == nil {
					t.Fatalf("prepareParallelBackfillState(%s) succeeded, want error", tc.name)
				}
				if tc.cancelStage != "" && !errors.Is(err, context.Canceled) {
					t.Errorf("prepareParallelBackfillState(%s) err = %v, want context.Canceled", tc.name, err)
				}
				assertPreserved(t, tmpDir, dbName, collName)
			})
		}

		t.Run("Stage4_CanceledMidGapProbe", func(t *testing.T) {
			tmpDir := t.TempDir()
			const dbName = "preserve_oid_db"
			const collName = "preserve_oid_coll"
			seedHistoricalTwoSplits(t, tmpDir, dbName, collName)

			oidIDs := make([]any, 0, 2000)
			for i := 0; i < 1000; i++ {
				oidIDs = append(oidIDs, mustMakeOID(t, uint32(1700000000+i), "1111111111", uint32(i+1)))
			}
			for i := 0; i < 1000; i++ {
				oidIDs = append(oidIDs, mustMakeOID(t, uint32(1720000000+i), "1111111111", uint32(2000+i)))
			}

			runCtx, cancel := context.WithCancel(t.Context())
			defer cancel()

			srcColl := newHookedSourceCollection(t, dbName, collName, oidIDs, false, func(cmdName string, cmd bson.Raw) {
				if cmdName != "find" {
					return
				}
				var filter bson.D
				if fVal, err := cmd.LookupErr("filter"); err == nil {
					_ = fVal.Unmarshal(&filter)
				}
				if isMidpointProbeFilter(filter) {
					cancel()
				}
			})
			mig := NewMigrator(&config.Config{
				MaxReadPartitions:   4,
				MinDocsPerPartition: 100,
				SampleSize:          64,
				IDTypeForPartition:  "auto",
			}, silentLog)

			_, _, _, _, err := mig.prepareParallelBackfillState(
				runCtx,
				dbName,
				collName,
				srcColl,
				tmpDir,
				int64(len(oidIDs)),
				MigrateOptions{},
			)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("prepareParallelBackfillState(Stage4_Canceled) err = %v, want context.Canceled", err)
			}
			assertPreserved(t, tmpDir, dbName, collName)
		})
	})
}

func TestMigrateCollectionParallel_CompletionAccountingAndShutdownSemantics(t *testing.T) {
	silentLog := logger.New()
	silentLog.SetOutput(io.Discard)

	// Helper that creates a mock source collection supporting EstimatedDocumentCount,
	// Stage 2-4 probes, and full-batch Find cursors for migrateCollectionParallelWithCollections.
	newMockScanSource := func(t *testing.T, dbName, collName string, ids []any) *mongo.Collection {
		t.Helper()
		store := newMockBTreeCollection(ids, false, false)
		deployment := newInMemoryMongoDeployment()
		clientOpts := options.Client().SetMonitor(&event.CommandMonitor{
			Started: func(_ context.Context, cse *event.CommandStartedEvent) {
				if cse.CommandName == "find" {
					limitVal, hasLimit := cse.Command.Lookup("limit").AsInt64OK()
					if !hasLimit || limitVal != 1 {
						var filter bson.D
						if fVal, err := cse.Command.LookupErr("filter"); err == nil {
							_ = fVal.Unmarshal(&filter)
						}
						var batch []bson.D
						for _, id := range store.ids {
							if matchesIDFilter(id, filter) {
								batch = append(batch, bson.D{{Key: "_id", Value: id}})
							}
						}
						deployment.enqueueResponse(mockFirstBatchCursor(dbName+"."+collName, batch))
						return
					}
				}
				deployment.enqueueResponse(store.respond(cse.DatabaseName, cse.CommandName, cse.Command))
			},
		})
		clientOpts.Deployment = deployment
		client, err := mongo.Connect(t.Context(), clientOpts)
		if err != nil {
			t.Fatalf("mongo.Connect(source mock) failed: %v", err)
		}
		t.Cleanup(func() { _ = client.Disconnect(context.Background()) })
		return client.Database(dbName).Collection(collName)
	}

	newMockTarget := func(t *testing.T, dbName, collName string, respondFn func(cmdName string, cmd bson.Raw) bson.D, onSucceeded func(cmdName string)) *mongo.Collection {
		t.Helper()
		deployment := newInMemoryMongoDeployment()
		clientOpts := options.Client().SetMonitor(&event.CommandMonitor{
			Started: func(_ context.Context, cse *event.CommandStartedEvent) {
				deployment.enqueueResponse(respondFn(cse.CommandName, cse.Command))
			},
			Succeeded: func(_ context.Context, cse *event.CommandSucceededEvent) {
				if onSucceeded != nil {
					onSucceeded(cse.CommandName)
				}
			},
		})
		clientOpts.Deployment = deployment
		client, err := mongo.Connect(t.Context(), clientOpts)
		if err != nil {
			t.Fatalf("mongo.Connect(target mock) failed: %v", err)
		}
		t.Cleanup(func() { _ = client.Disconnect(context.Background()) })
		return client.Database(dbName).Collection(collName)
	}

	t.Run("AllClampedSplitsSkipped_ReturnsPreviouslyMigratedDocs", func(t *testing.T) {
		tmpDir := t.TempDir()
		const dbName = "skip_db"
		const collName = "skip_coll"

		// Historical 2-split checkpoint set: cp0.Completed is false (so plan.IsCompleted() is false),
		// but cp0.SavedLastID == RangeEndID and cp1.Completed == true, so CompletedTypes["string"] == true.
		// Under ResampleWithGlobalMin, all clamped splits are skipped (len(splitOrder) == 0).
		cp0 := &PartitionCheckpoint{
			Database:                dbName,
			Collection:              collName,
			PartitionIndex:          0,
			TotalSplits:             2,
			ConfigMaxSplits:         2,
			ApproximateDocsMigrated: 1500,
			Completed:               false,
			TypeProgress: map[BSONType]*TypeRangeBoundary{
				BSONTypeString: {BSONType: BSONTypeString, RangeEndID: "user_0500", SavedLastID: "user_0500"},
			},
			UpdatedAt: time.Now().UTC(),
		}
		cp1 := &PartitionCheckpoint{
			Database:                dbName,
			Collection:              collName,
			PartitionIndex:          1,
			TotalSplits:             2,
			ConfigMaxSplits:         2,
			ApproximateDocsMigrated: 1500,
			Completed:               true,
			TypeProgress: map[BSONType]*TypeRangeBoundary{
				BSONTypeString: {BSONType: BSONTypeString, RangeStartID: "user_0500", SavedLastID: "user_0999"},
			},
			UpdatedAt: time.Now().UTC(),
		}
		if err := SavePartitionCheckpoint(GetPartitionCheckpointPath(tmpDir, dbName, collName, 0, 2), cp0); err != nil {
			t.Fatal(err)
		}
		if err := SavePartitionCheckpoint(GetPartitionCheckpointPath(tmpDir, dbName, collName, 1, 2), cp1); err != nil {
			t.Fatal(err)
		}

		rawIDs := make([]any, 1000)
		for i := range rawIDs {
			rawIDs[i] = fmt.Sprintf("user_%04d", i)
		}

		var logBuf bytes.Buffer
		testLog := logger.New()
		testLog.SetOutput(&logBuf)

		srcColl := newMockScanSource(t, dbName, collName, rawIDs)
		dstColl := newMockTarget(t, dbName, collName, func(_ string, _ bson.Raw) bson.D {
			return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(0)}}
		}, nil)

		mig := NewMigrator(&config.Config{
			MaxReadPartitions:         4,
			MaxBackfillSplits:         4,
			MinDocsPerPartition:       100,
			SampleSize:                64,
			IDTypeForPartition:        "auto",
			WorkersPerPartition:       1,
			InitialReadBatchSize:      10,
			InitialWriteBatchSize:     10,
			InitialChannelBufferSize:  4,
			CheckpointIntervalMinutes: 5,
			SaveThreshold:             10,
		}, testLog)

		gotSuccess, gotFailed, err := mig.migrateCollectionParallelWithCollections(t.Context(), dbName, collName, srcColl, dstColl, tmpDir, int64(len(rawIDs)), MigrateOptions{})
		if err != nil {
			t.Fatalf("migrateCollectionParallelWithCollections() error = %v, want nil", err)
		}
		if gotSuccess != 3000 || gotFailed != 0 {
			t.Errorf("got (success=%d, failed=%d), want (3000, 0)", gotSuccess, gotFailed)
		}
		if !strings.Contains(logBuf.String(), "(100%)") {
			t.Errorf("expected completion log with (100%%), got logs:\n%s", logBuf.String())
		}
	})

	t.Run("FatalWriteError_DoesNotLog100PercentCompleted", func(t *testing.T) {
		tmpDir := t.TempDir()
		const dbName = "err_db"
		const collName = "err_coll"
		rawIDs := []any{"doc_0000", "doc_0001", "doc_0002", "doc_0003"}

		var logBuf bytes.Buffer
		testLog := logger.New()
		testLog.SetOutput(&logBuf)

		srcColl := newMockScanSource(t, dbName, collName, rawIDs)
		dstColl := newMockTarget(t, dbName, collName, func(cmdName string, _ bson.Raw) bson.D {
			if cmdName == "insert" {
				return mockCommandError(13, "Unauthorized", "simulated fatal write permission error")
			}
			return bson.D{{Key: "ok", Value: 1}}
		}, nil)

		mig := NewMigrator(&config.Config{
			MaxReadPartitions:         1,
			MaxBackfillSplits:         1,
			MinDocsPerPartition:       100,
			SampleSize:                64,
			IDTypeForPartition:        "auto",
			WorkersPerPartition:       1,
			InitialReadBatchSize:      2,
			InitialWriteBatchSize:     2,
			InitialChannelBufferSize:  4,
			CheckpointIntervalMinutes: 5,
			SaveThreshold:             10,
			RetryConfig:               config.RetryConfig{MaxRetries: 1, BaseDelayMs: 1, MaxDelayMs: 5},
		}, testLog)

		_, _, err := mig.migrateCollectionParallelWithCollections(t.Context(), dbName, collName, srcColl, dstColl, tmpDir, int64(len(rawIDs)), MigrateOptions{})
		if err == nil {
			t.Fatal("migrateCollectionParallelWithCollections() error = nil, want fatal write error")
		}
		logs := logBuf.String()
		if strings.Contains(logs, "completed:") || strings.Contains(logs, "(100%)") {
			t.Errorf("fatal error run unexpectedly logged 100%% completion:\n%s", logs)
		}
	})

	t.Run("ShutdownRightAfterCleanWrite_PreservesWatermarkWithoutMarkingCompleted", func(t *testing.T) {
		tmpDir := t.TempDir()
		const dbName = "ack_db"
		const collName = "ack_coll"
		rawIDs := []any{"doc_0000", "doc_0001", "doc_0002", "doc_0003"}

		runCtx, cancel := context.WithCancel(t.Context())
		defer cancel()

		srcColl := newMockScanSource(t, dbName, collName, rawIDs)
		var insertCalls int
		dstColl := newMockTarget(t, dbName, collName, func(cmdName string, _ bson.Raw) bson.D {
			if cmdName == "insert" {
				insertCalls++
				return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(2)}}
			}
			return bson.D{{Key: "ok", Value: 1}}
		}, func(cmdName string) {
			// Cancel immediately after batch 1 finishes writing so workCtx.Err() != nil
			// when backfill_parallel.go decides whether to AckBatch.
			if cmdName == "insert" && insertCalls == 1 {
				cancel()
			}
		})

		mig := NewMigrator(&config.Config{
			MaxReadPartitions:         1,
			MaxBackfillSplits:         1,
			MinDocsPerPartition:       100,
			SampleSize:                64,
			IDTypeForPartition:        "auto",
			WorkersPerPartition:       1,
			InitialReadBatchSize:      2,
			InitialWriteBatchSize:     2,
			InitialChannelBufferSize:  4,
			CheckpointIntervalMinutes: 5,
			SaveThreshold:             10,
			RetryConfig:               config.RetryConfig{MaxRetries: 1, BaseDelayMs: 1, MaxDelayMs: 5},
		}, silentLog)

		_, _, err := mig.migrateCollectionParallelWithCollections(runCtx, dbName, collName, srcColl, dstColl, tmpDir, int64(len(rawIDs)), MigrateOptions{})
		if err != context.Canceled {
			t.Fatalf("migrateCollectionParallelWithCollections() error = %v, want bare context.Canceled", err)
		}

		cp, loadErr := LoadPartitionCheckpoint(GetPartitionCheckpointPath(tmpDir, dbName, collName, 0, 1))
		if loadErr != nil || cp == nil {
			t.Fatalf("LoadPartitionCheckpoint() = (%v, %v), want saved checkpoint", cp, loadErr)
		}
		if cp.IsCompleted() {
			t.Error("cancelled split was unexpectedly marked Completed")
		}
		if cp.ApproximateDocsMigrated != 2 {
			t.Errorf("ApproximateDocsMigrated = %d, want 2 (already-written batch must be acked)", cp.ApproximateDocsMigrated)
		}
		if gotID := cp.TypeProgress[BSONTypeString].SavedLastID; gotID != "doc_0001" {
			t.Errorf("SavedLastID = %v, want %q", gotID, "doc_0001")
		}
	})

	t.Run("ShutdownMidWriteInDLQMode_DoesNotAckCancelledBatch", func(t *testing.T) {
		tmpDir := t.TempDir()
		const dbName = "dlq_cancel_db"
		const collName = "dlq_cancel_coll"
		rawIDs := []any{"doc_0000", "doc_0001", "doc_0002", "doc_0003"}

		runCtx, cancel := context.WithCancel(t.Context())
		defer cancel()

		srcColl := newMockScanSource(t, dbName, collName, rawIDs)
		dstColl := newMockTarget(t, dbName, collName, func(cmdName string, _ bson.Raw) bson.D {
			if cmdName == "insert" {
				// Cancel before the wire read completes so InsertMany fails with context.Canceled,
				// causing DLQ-mode writeBatch to return (0, 2, nil).
				cancel()
			}
			return bson.D{{Key: "ok", Value: 1}}
		}, nil)

		mig := NewMigrator(&config.Config{
			MaxReadPartitions:         1,
			MaxBackfillSplits:         1,
			MinDocsPerPartition:       100,
			SampleSize:                64,
			IDTypeForPartition:        "auto",
			WorkersPerPartition:       1,
			InitialReadBatchSize:      2,
			InitialWriteBatchSize:     2,
			InitialChannelBufferSize:  4,
			CheckpointIntervalMinutes: 5,
			SaveThreshold:             10,
			RetryConfig:               config.RetryConfig{MaxRetries: 1, BaseDelayMs: 1, MaxDelayMs: 5},
		}, silentLog)

		_, _, err := mig.migrateCollectionParallelWithCollections(runCtx, dbName, collName, srcColl, dstColl, tmpDir, int64(len(rawIDs)), MigrateOptions{
			DLQ: &NopDLQWriter{},
		})
		if err != context.Canceled {
			t.Fatalf("migrateCollectionParallelWithCollections(DLQ cancel) error = %v, want bare context.Canceled", err)
		}

		cp, loadErr := LoadPartitionCheckpoint(GetPartitionCheckpointPath(tmpDir, dbName, collName, 0, 1))
		if loadErr != nil || cp == nil {
			t.Fatalf("LoadPartitionCheckpoint() = (%v, %v), want saved checkpoint", cp, loadErr)
		}
		if cp.IsCompleted() {
			t.Error("cancelled DLQ split was unexpectedly marked Completed")
		}
		if gotID := cp.TypeProgress[BSONTypeString].SavedLastID; gotID != nil {
			t.Errorf("SavedLastID = %v, want nil (cancelled DLQ batch with failed > 0 must not advance watermark)", gotID)
		}
	})

	t.Run("FailFastCancelMidWrite_ReturnsBareContextCanceled", func(t *testing.T) {
		tmpDir := t.TempDir()
		const dbName = "ff_cancel_db"
		const collName = "ff_cancel_coll"
		rawIDs := []any{"doc_0000", "doc_0001"}

		runCtx, cancel := context.WithCancel(t.Context())
		defer cancel()

		srcColl := newMockScanSource(t, dbName, collName, rawIDs)
		dstColl := newMockTarget(t, dbName, collName, func(cmdName string, _ bson.Raw) bson.D {
			if cmdName == "insert" {
				// Cancel mid-write so writeBatch wraps context.Canceled in firstErr.
				cancel()
			}
			return bson.D{{Key: "ok", Value: 1}}
		}, nil)

		mig := NewMigrator(&config.Config{
			MaxReadPartitions:         1,
			MaxBackfillSplits:         1,
			MinDocsPerPartition:       100,
			SampleSize:                64,
			IDTypeForPartition:        "auto",
			WorkersPerPartition:       1,
			InitialReadBatchSize:      2,
			InitialWriteBatchSize:     2,
			InitialChannelBufferSize:  4,
			CheckpointIntervalMinutes: 5,
			SaveThreshold:             10,
			RetryConfig:               config.RetryConfig{MaxRetries: 1, BaseDelayMs: 1, MaxDelayMs: 5},
		}, silentLog)

		_, _, err := mig.migrateCollectionParallelWithCollections(runCtx, dbName, collName, srcColl, dstColl, tmpDir, int64(len(rawIDs)), MigrateOptions{})
		if err != context.Canceled {
			t.Fatalf("migrateCollectionParallelWithCollections(fail-fast cancel) error = %v, want bare context.Canceled", err)
		}
	})
}
