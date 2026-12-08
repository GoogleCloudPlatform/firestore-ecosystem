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

package state

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func diffWithDecimal128(want, got any) string {
	return cmp.Diff(want, got, cmp.Comparer(func(a, b primitive.Decimal128) bool {
		aHigh, aLow := a.GetBytes()
		bHigh, bLow := b.GetBytes()
		return aHigh == bHigh && aLow == bLow
	}))
}

func openBackfillTestStore(t *testing.T, stateDir string, opts ...Option) *StateStore {
	t.Helper()
	store, err := Open(stateDir, opts...)
	if err != nil {
		t.Fatalf("Open(%q) error = %v", stateDir, err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("store.Close() error = %v", err)
		}
	})
	return store
}

func mustEpochDir(t *testing.T, store *StateStore, pairIndex, epoch int) string {
	t.Helper()
	dir, err := store.EpochDir(pairIndex, epoch)
	if err != nil {
		t.Fatalf("EpochDir(%d, %d) error = %v", pairIndex, epoch, err)
	}
	return dir
}

func mustParseDecimal128(t *testing.T, s string) primitive.Decimal128 {
	t.Helper()
	d, err := primitive.ParseDecimal128(s)
	if err != nil {
		t.Fatalf("primitive.ParseDecimal128(%q) error = %v", s, err)
	}
	return d
}

func mustParseObjectID(t *testing.T, hexStr string) primitive.ObjectID {
	t.Helper()
	oid, err := primitive.ObjectIDFromHex(hexStr)
	if err != nil {
		t.Fatalf("primitive.ObjectIDFromHex(%q) error = %v", hexStr, err)
	}
	return oid
}

func mustMarshalCanonicalFile(t *testing.T, val any) []byte {
	t.Helper()
	raw, err := bson.MarshalExtJSONIndent(val, true, false, "", "  ")
	if err != nil {
		t.Fatalf("bson.MarshalExtJSONIndent() error = %v", err)
	}
	return append(raw, '\n')
}

func mustMarshalCanonicalLine(t *testing.T, val any) []byte {
	t.Helper()
	raw, err := bson.MarshalExtJSON(val, true, false)
	if err != nil {
		t.Fatalf("bson.MarshalExtJSON() error = %v", err)
	}
	return append(raw, '\n')
}

func assertNoSentinels(t *testing.T, err error, sentinels ...string) {
	t.Helper()
	msg := err.Error()
	for _, s := range sentinels {
		if strings.Contains(msg, s) {
			t.Errorf("error message leaked sentinel %q: %s", s, msg)
		}
	}
}

func TestBSONType_IsValid(t *testing.T) {
	cases := []struct {
		name  string
		input BSONType
		want  bool
	}{
		{name: "number", input: BSONTypeNumber, want: true},
		{name: "objectId", input: BSONTypeObjectID, want: true},
		{name: "string", input: BSONTypeString, want: true},
		{name: "object", input: BSONTypeObject, want: true},
		{name: "binData", input: BSONTypeBinary, want: true},
		{name: "date", input: BSONTypeDate, want: true},
		{name: "timestamp", input: BSONTypeTimestamp, want: true},
		{name: "bool", input: BSONTypeBool, want: true},
		{name: "regex", input: BSONTypeRegex, want: true},
		{name: "maxKey", input: BSONTypeMaxKey, want: true},
		{name: "empty", input: "", want: false},
		{name: "unknown", input: "javascript", want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.input.IsValid(); got != tc.want {
				t.Errorf("BSONType(%q).IsValid() = %v, want %v", tc.input, got, tc.want)
			}
		})
	}
}

func TestBackfillPlan_RoundTripCanonicalExtJSONAndOrdering(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	store := openBackfillTestStore(t, stateDir)

	oid := mustParseObjectID(t, "65f0c1a2b3d4e5f60718293a")
	dec := mustParseDecimal128(t, "12345678901234567890.00123")
	dt := primitive.NewDateTimeFromTime(time.Date(2026, 4, 15, 10, 20, 30, 456_000_000, time.UTC))
	ts := primitive.Timestamp{T: 1713176430, I: 7}
	emptyBin := primitive.Binary{Subtype: 0x00, Data: []byte{}}
	popBin := primitive.Binary{Subtype: 0x04, Data: []byte{0xde, 0xad, 0xbe, 0xef}}
	regex := primitive.Regex{Pattern: "^user_[0-9]+$", Options: "im"}
	nestedDoc := bson.D{
		{Key: "z", Value: int32(1)},
		{Key: "a", Value: "two"},
		{Key: "nested", Value: bson.D{{Key: "k2", Value: int64(0)}, {Key: "k1", Value: false}}},
	}

	input := BackfillPlan{
		Generation: 99,
		CreatedAt:  time.Date(2000, 1, 1, 0, 0, 0, 123_456_789, time.UTC),
		Collections: []CollectionPlan{
			{
				Database:    "db_b",
				Collection:  "empty_col",
				TotalSplits: 0,
				Splits:      nil,
			},
			{
				Database:        "db_a",
				Collection:      "items",
				TotalSplits:     3,
				ConfigMaxSplits: 8,
				Splits: []SplitSpec{
					{
						PartitionIndex: 2,
						TypeBoundaries: []TypeRangeBoundary{
							{BSONType: BSONTypeMaxKey, RangeStartID: primitive.MaxKey{}, RangeEndID: nil, SavedLastID: primitive.MaxKey{}},
							{BSONType: BSONTypeNumber, RangeStartID: float64(0), RangeEndID: dec, SavedLastID: int64(42)},
							{BSONType: BSONTypeBinary, RangeStartID: emptyBin, RangeEndID: popBin, SavedLastID: emptyBin},
						},
					},
					{
						PartitionIndex: 0,
						TypeBoundaries: []TypeRangeBoundary{
							{BSONType: BSONTypeString, RangeStartID: "", RangeEndID: "m", SavedLastID: ""},
							{BSONType: BSONTypeBool, RangeStartID: false, RangeEndID: true, SavedLastID: false},
							{BSONType: BSONTypeNumber, RangeStartID: int64(0), RangeEndID: int32(0), SavedLastID: int64(0)},
							{BSONType: BSONTypeObjectID, RangeStartID: nil, RangeEndID: oid, SavedLastID: oid},
						},
					},
					{
						PartitionIndex: 1,
						TypeBoundaries: []TypeRangeBoundary{
							{BSONType: BSONTypeRegex, RangeStartID: regex, RangeEndID: nil, SavedLastID: regex},
							{BSONType: BSONTypeTimestamp, RangeStartID: ts, RangeEndID: nil, SavedLastID: ts},
							{BSONType: BSONTypeDate, RangeStartID: dt, RangeEndID: nil, SavedLastID: dt},
							{BSONType: BSONTypeObject, RangeStartID: nestedDoc, RangeEndID: nil, SavedLastID: nestedDoc},
						},
					},
				},
			},
		},
	}

	saved, err := store.SaveBackfillPlan(0, input)
	if err != nil {
		t.Fatalf("SaveBackfillPlan(0) error = %v", err)
	}
	if saved.Generation != 1 {
		t.Fatalf("saved.Generation = %d, want 1", saved.Generation)
	}
	if saved.CreatedAt.IsZero() || saved.CreatedAt.Location() != time.UTC {
		t.Fatalf("saved.CreatedAt = %v (loc=%v), want non-zero UTC", saved.CreatedAt, saved.CreatedAt.Location())
	}
	if saved.CreatedAt.Nanosecond()%int(time.Millisecond) != 0 {
		t.Errorf("saved.CreatedAt = %v, want millisecond precision", saved.CreatedAt)
	}
	if saved.CreatedAt.Equal(input.CreatedAt) || saved.CreatedAt.Equal(input.CreatedAt.Truncate(time.Millisecond)) {
		t.Errorf("saved.CreatedAt = %v, want caller-supplied CreatedAt %v to be replaced", saved.CreatedAt, input.CreatedAt)
	}

	// Verify caller-slice isolation by mutating input after saving.
	input.Collections[1].Splits[1].PartitionIndex = 777

	epochDir := mustEpochDir(t, store, 0, 1)
	assertNoTempFiles(t, epochDir)
	rawBytes, err := os.ReadFile(filepath.Join(epochDir, "plan-g0001.json"))
	if err != nil {
		t.Fatalf("os.ReadFile(plan-g0001.json) error = %v", err)
	}
	raw := string(rawBytes)
	for _, marker := range []string{`"$numberLong": "0"`, `"$numberInt": "0"`, `"$numberDouble": "0.0"`, `"$numberLong": "42"`, `"$numberDecimal"`} {
		if !strings.Contains(raw, marker) {
			t.Errorf("plan-g0001.json missing canonical ExtJSON marker %s", marker)
		}
	}

	reopened := openBackfillTestStore(t, stateDir, WithReadOnly(true))
	loaded, found, err := reopened.LoadBackfillPlan(0)
	if err != nil {
		t.Fatalf("LoadBackfillPlan(0) error = %v", err)
	}
	if !found {
		t.Fatal("LoadBackfillPlan(0) found = false, want true")
	}

	want := BackfillPlan{
		Generation: 1,
		CreatedAt:  saved.CreatedAt,
		Collections: []CollectionPlan{
			{
				Database:        "db_a",
				Collection:      "items",
				TotalSplits:     3,
				ConfigMaxSplits: 8,
				Splits: []SplitSpec{
					{
						PartitionIndex: 0,
						TypeBoundaries: []TypeRangeBoundary{
							{BSONType: BSONTypeBool, RangeStartID: false, RangeEndID: true, SavedLastID: false},
							{BSONType: BSONTypeNumber, RangeStartID: int64(0), RangeEndID: int32(0), SavedLastID: int64(0)},
							{BSONType: BSONTypeObjectID, RangeStartID: nil, RangeEndID: oid, SavedLastID: oid},
							{BSONType: BSONTypeString, RangeStartID: "", RangeEndID: "m", SavedLastID: ""},
						},
					},
					{
						PartitionIndex: 1,
						TypeBoundaries: []TypeRangeBoundary{
							{BSONType: BSONTypeDate, RangeStartID: dt, RangeEndID: nil, SavedLastID: dt},
							{BSONType: BSONTypeObject, RangeStartID: nestedDoc, RangeEndID: nil, SavedLastID: nestedDoc},
							{BSONType: BSONTypeRegex, RangeStartID: regex, RangeEndID: nil, SavedLastID: regex},
							{BSONType: BSONTypeTimestamp, RangeStartID: ts, RangeEndID: nil, SavedLastID: ts},
						},
					},
					{
						PartitionIndex: 2,
						TypeBoundaries: []TypeRangeBoundary{
							{BSONType: BSONTypeBinary, RangeStartID: emptyBin, RangeEndID: popBin, SavedLastID: emptyBin},
							{BSONType: BSONTypeMaxKey, RangeStartID: primitive.MaxKey{}, RangeEndID: nil, SavedLastID: primitive.MaxKey{}},
							{BSONType: BSONTypeNumber, RangeStartID: float64(0), RangeEndID: dec, SavedLastID: int64(42)},
						},
					},
				},
			},
			{
				Database:    "db_b",
				Collection:  "empty_col",
				TotalSplits: 0,
				Splits:      []SplitSpec{},
			},
		},
	}

	if diff := diffWithDecimal128(want, saved); diff != "" {
		t.Errorf("saved plan mismatch (-want +got):\n%s", diff)
	}
	if diff := diffWithDecimal128(want, loaded); diff != "" {
		t.Errorf("loaded plan mismatch (-want +got):\n%s", diff)
	}

	// Assert explicit dynamic Go types for typed zero values and non-nil empty binary slice.
	split0 := loaded.Collections[0].Splits[0].TypeBoundaries
	if v, ok := split0[0].RangeStartID.(bool); !ok || v {
		t.Errorf("bool RangeStartID = %T(%v), want bool(false)", split0[0].RangeStartID, split0[0].RangeStartID)
	}
	if v, ok := split0[1].RangeStartID.(int64); !ok || v != 0 {
		t.Errorf("number RangeStartID = %T(%v), want int64(0)", split0[1].RangeStartID, split0[1].RangeStartID)
	}
	if v, ok := split0[1].RangeEndID.(int32); !ok || v != 0 {
		t.Errorf("number RangeEndID = %T(%v), want int32(0)", split0[1].RangeEndID, split0[1].RangeEndID)
	}
	if split0[2].RangeStartID != nil {
		t.Errorf("objectId RangeStartID = %T(%v), want nil", split0[2].RangeStartID, split0[2].RangeStartID)
	}
	if v, ok := split0[3].RangeStartID.(string); !ok || v != "" {
		t.Errorf("string RangeStartID = %T(%v), want string(\"\")", split0[3].RangeStartID, split0[3].RangeStartID)
	}
	split2 := loaded.Collections[0].Splits[2].TypeBoundaries
	if bin, ok := split2[0].RangeStartID.(primitive.Binary); !ok || bin.Data == nil || len(bin.Data) != 0 {
		t.Errorf("empty binary RangeStartID = %T(%#v), want non-nil empty slice", split2[0].RangeStartID, split2[0].RangeStartID)
	}
	if v, ok := split2[2].RangeStartID.(float64); !ok || v != 0 {
		t.Errorf("float64 RangeStartID = %T(%v), want float64(0)", split2[2].RangeStartID, split2[2].RangeStartID)
	}

	// Empty Collections saves and reloads as a non-nil slice at generation 2.
	savedEmpty, err := store.SaveBackfillPlan(0, BackfillPlan{})
	if err != nil {
		t.Fatalf("SaveBackfillPlan(0, empty) error = %v", err)
	}
	if savedEmpty.Generation != 2 || savedEmpty.Collections == nil || len(savedEmpty.Collections) != 0 {
		t.Fatalf("savedEmpty = %#v, want gen=2 and non-nil empty Collections", savedEmpty)
	}
	loadedEmpty, found, err := store.LoadBackfillPlan(0)
	if err != nil || !found || loadedEmpty.Generation != 2 || loadedEmpty.Collections == nil || len(loadedEmpty.Collections) != 0 {
		t.Fatalf("LoadBackfillPlan(0) after gen 2 = (%#v, %v, %v), want gen=2 non-nil empty Collections", loadedEmpty, found, err)
	}
}

func TestBackfillProgress_RoundTripAllBSONTypesAndCompaction(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	store := openBackfillTestStore(t, stateDir)

	oid := mustParseObjectID(t, "65f0c1a2b3d4e5f60718293b")
	dec := mustParseDecimal128(t, "987654321.500")
	dt := primitive.NewDateTimeFromTime(time.Date(2026, 6, 1, 8, 15, 0, 250_000_000, time.UTC))
	ts := primitive.Timestamp{T: 1717229700, I: 3}
	emptyBin := primitive.Binary{Subtype: 0x00, Data: []byte{}}
	popBin := primitive.Binary{Subtype: 0x05, Data: []byte{0x01, 0x02, 0x03}}
	regex := primitive.Regex{Pattern: "foo.*bar", Options: "i"}
	nestedDoc := bson.D{{Key: "second", Value: int64(2)}, {Key: "first", Value: int32(1)}}
	multiline := "line1\nline2\r\nline3\rend"
	baseTime := time.Date(2026, 6, 1, 9, 0, 0, 999_123_456, time.FixedZone("UTC+2", 2*3600))

	entries := []ProgressEntry{
		{Database: "app", Collection: "docs", PartitionIndex: 0, BSONType: BSONTypeNumber, LastID: int64(0), ApproximateDocsMigrated: 1, UpdatedAt: baseTime},
		{Database: "app", Collection: "docs", PartitionIndex: 1, BSONType: BSONTypeNumber, LastID: int32(0), ApproximateDocsMigrated: 2, UpdatedAt: baseTime},
		{Database: "app", Collection: "docs", PartitionIndex: 2, BSONType: BSONTypeNumber, LastID: float64(0), ApproximateDocsMigrated: 3, UpdatedAt: baseTime},
		{Database: "app", Collection: "docs", PartitionIndex: 3, BSONType: BSONTypeNumber, LastID: int64(42), ApproximateDocsMigrated: 4, UpdatedAt: baseTime},
		{Database: "app", Collection: "docs", PartitionIndex: 4, BSONType: BSONTypeNumber, LastID: dec, ApproximateDocsMigrated: 5, UpdatedAt: baseTime},
		{Database: "app", Collection: "docs", PartitionIndex: 5, BSONType: BSONTypeString, LastID: "", ApproximateDocsMigrated: 6, UpdatedAt: baseTime},
		{Database: "app", Collection: "docs", PartitionIndex: 6, BSONType: BSONTypeString, LastID: multiline, ApproximateDocsMigrated: 7, UpdatedAt: baseTime},
		{Database: "app", Collection: "docs", PartitionIndex: 7, BSONType: BSONTypeBool, LastID: false, ApproximateDocsMigrated: 8, UpdatedAt: baseTime},
		{Database: "app", Collection: "docs", PartitionIndex: 8, BSONType: BSONTypeObjectID, LastID: oid, ApproximateDocsMigrated: 9, UpdatedAt: baseTime},
		{Database: "app", Collection: "docs", PartitionIndex: 9, BSONType: BSONTypeDate, LastID: dt, ApproximateDocsMigrated: 10, UpdatedAt: baseTime},
		{Database: "app", Collection: "docs", PartitionIndex: 10, BSONType: BSONTypeTimestamp, LastID: ts, ApproximateDocsMigrated: 11, UpdatedAt: baseTime},
		{Database: "app", Collection: "docs", PartitionIndex: 11, BSONType: BSONTypeBinary, LastID: emptyBin, ApproximateDocsMigrated: 12, UpdatedAt: baseTime},
		{Database: "app", Collection: "docs", PartitionIndex: 12, BSONType: BSONTypeBinary, LastID: popBin, ApproximateDocsMigrated: 13, UpdatedAt: baseTime},
		{Database: "app", Collection: "docs", PartitionIndex: 13, BSONType: BSONTypeRegex, LastID: regex, ApproximateDocsMigrated: 14, UpdatedAt: baseTime},
		{Database: "app", Collection: "docs", PartitionIndex: 14, BSONType: BSONTypeMaxKey, LastID: primitive.MaxKey{}, ApproximateDocsMigrated: 15, UpdatedAt: baseTime},
		{Database: "app", Collection: "docs", PartitionIndex: 15, BSONType: BSONTypeObject, LastID: nestedDoc, ApproximateDocsMigrated: 16, UpdatedAt: baseTime},
	}
	for i, entry := range entries {
		if err := store.AppendBackfillProgress(0, entry); err != nil {
			t.Fatalf("AppendBackfillProgress(0) entry[%d] error = %v", i, err)
		}
	}

	// baseTime is 2026-06-01T09:00:00.999123456+02:00, which truncates to 07:00:00.999Z.
	wantTime := time.Date(2026, 6, 1, 7, 0, 0, 999_000_000, time.UTC)
	wantSplits := []SplitProgressState{
		{Database: "app", Collection: "docs", PartitionIndex: 0, TypeProgress: []TypeRangeBoundary{{BSONType: BSONTypeNumber, SavedLastID: int64(0)}}, ApproximateDocsMigrated: 1, UpdatedAt: wantTime},
		{Database: "app", Collection: "docs", PartitionIndex: 1, TypeProgress: []TypeRangeBoundary{{BSONType: BSONTypeNumber, SavedLastID: int32(0)}}, ApproximateDocsMigrated: 2, UpdatedAt: wantTime},
		{Database: "app", Collection: "docs", PartitionIndex: 2, TypeProgress: []TypeRangeBoundary{{BSONType: BSONTypeNumber, SavedLastID: float64(0)}}, ApproximateDocsMigrated: 3, UpdatedAt: wantTime},
		{Database: "app", Collection: "docs", PartitionIndex: 3, TypeProgress: []TypeRangeBoundary{{BSONType: BSONTypeNumber, SavedLastID: int64(42)}}, ApproximateDocsMigrated: 4, UpdatedAt: wantTime},
		{Database: "app", Collection: "docs", PartitionIndex: 4, TypeProgress: []TypeRangeBoundary{{BSONType: BSONTypeNumber, SavedLastID: dec}}, ApproximateDocsMigrated: 5, UpdatedAt: wantTime},
		{Database: "app", Collection: "docs", PartitionIndex: 5, TypeProgress: []TypeRangeBoundary{{BSONType: BSONTypeString, SavedLastID: ""}}, ApproximateDocsMigrated: 6, UpdatedAt: wantTime},
		{Database: "app", Collection: "docs", PartitionIndex: 6, TypeProgress: []TypeRangeBoundary{{BSONType: BSONTypeString, SavedLastID: multiline}}, ApproximateDocsMigrated: 7, UpdatedAt: wantTime},
		{Database: "app", Collection: "docs", PartitionIndex: 7, TypeProgress: []TypeRangeBoundary{{BSONType: BSONTypeBool, SavedLastID: false}}, ApproximateDocsMigrated: 8, UpdatedAt: wantTime},
		{Database: "app", Collection: "docs", PartitionIndex: 8, TypeProgress: []TypeRangeBoundary{{BSONType: BSONTypeObjectID, SavedLastID: oid}}, ApproximateDocsMigrated: 9, UpdatedAt: wantTime},
		{Database: "app", Collection: "docs", PartitionIndex: 9, TypeProgress: []TypeRangeBoundary{{BSONType: BSONTypeDate, SavedLastID: dt}}, ApproximateDocsMigrated: 10, UpdatedAt: wantTime},
		{Database: "app", Collection: "docs", PartitionIndex: 10, TypeProgress: []TypeRangeBoundary{{BSONType: BSONTypeTimestamp, SavedLastID: ts}}, ApproximateDocsMigrated: 11, UpdatedAt: wantTime},
		{Database: "app", Collection: "docs", PartitionIndex: 11, TypeProgress: []TypeRangeBoundary{{BSONType: BSONTypeBinary, SavedLastID: emptyBin}}, ApproximateDocsMigrated: 12, UpdatedAt: wantTime},
		{Database: "app", Collection: "docs", PartitionIndex: 12, TypeProgress: []TypeRangeBoundary{{BSONType: BSONTypeBinary, SavedLastID: popBin}}, ApproximateDocsMigrated: 13, UpdatedAt: wantTime},
		{Database: "app", Collection: "docs", PartitionIndex: 13, TypeProgress: []TypeRangeBoundary{{BSONType: BSONTypeRegex, SavedLastID: regex}}, ApproximateDocsMigrated: 14, UpdatedAt: wantTime},
		{Database: "app", Collection: "docs", PartitionIndex: 14, TypeProgress: []TypeRangeBoundary{{BSONType: BSONTypeMaxKey, SavedLastID: primitive.MaxKey{}}}, ApproximateDocsMigrated: 15, UpdatedAt: wantTime},
		{Database: "app", Collection: "docs", PartitionIndex: 15, TypeProgress: []TypeRangeBoundary{{BSONType: BSONTypeObject, SavedLastID: nestedDoc}}, ApproximateDocsMigrated: 16, UpdatedAt: wantTime},
	}

	loadedGen1, err := store.LoadBackfillProgress(0)
	if err != nil {
		t.Fatalf("LoadBackfillProgress(0) gen 1 error = %v", err)
	}
	wantGen1 := ProgressSnapshot{Generation: 1, UpdatedAt: wantTime, Splits: wantSplits}
	if diff := diffWithDecimal128(wantGen1, loadedGen1); diff != "" {
		t.Errorf("gen 1 snapshot mismatch (-want +got):\n%s", diff)
	}

	compacted, err := store.CompactBackfillProgress(0)
	if err != nil {
		t.Fatalf("CompactBackfillProgress(0) error = %v", err)
	}
	if compacted.Generation != 2 {
		t.Fatalf("compacted.Generation = %d, want 2", compacted.Generation)
	}
	if diff := diffWithDecimal128(wantSplits, compacted.Splits); diff != "" {
		t.Errorf("compacted splits mismatch (-want +got):\n%s", diff)
	}

	pair, ok := store.PairManifest(0)
	if !ok || pair.ActiveBackfillProgressGen != 2 {
		t.Fatalf("PairManifest(0) = (%+v, %v), want ActiveBackfillProgressGen=2", pair, ok)
	}

	epochDir := mustEpochDir(t, store, 0, 1)
	assertNoTempFiles(t, epochDir)
	if _, err := os.Stat(filepath.Join(epochDir, "progress-g0001.jsonl")); err != nil {
		t.Errorf("prior generation journal progress-g0001.jsonl stat error = %v", err)
	}
	if _, err := os.Stat(filepath.Join(epochDir, "progress-g0002.snapshot.json")); err != nil {
		t.Errorf("compacted snapshot progress-g0002.snapshot.json stat error = %v", err)
	}

	reopened := openBackfillTestStore(t, stateDir, WithReadOnly(true))
	loadedGen2, err := reopened.LoadBackfillProgress(0)
	if err != nil {
		t.Fatalf("reopened.LoadBackfillProgress(0) error = %v", err)
	}
	if diff := diffWithDecimal128(compacted, loadedGen2); diff != "" {
		t.Errorf("reloaded gen 2 snapshot mismatch (-want +got):\n%s", diff)
	}
}

func TestBackfillProgress_ImmediateVisibilityLargeLineAndSync(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	store := openBackfillTestStore(t, stateDir)

	if err := store.SyncBackfillProgress(0); err != nil {
		t.Fatalf("SyncBackfillProgress(0) before append error = %v, want nil", err)
	}
	if _, err := os.Stat(stateDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stateDir stat err = %v, want os.ErrNotExist after unopened SyncBackfillProgress", err)
	}

	largeID := strings.Repeat("k", 160*1024)
	if err := store.AppendBackfillProgress(0, ProgressEntry{
		Database:                "app",
		Collection:              "blobs",
		PartitionIndex:          0,
		BSONType:                BSONTypeString,
		LastID:                  largeID,
		ApproximateDocsMigrated: 1,
	}); err != nil {
		t.Fatalf("AppendBackfillProgress(large) error = %v", err)
	}

	// Visible immediately without Close() or Sync().
	snap, err := store.LoadBackfillProgress(0)
	if err != nil {
		t.Fatalf("LoadBackfillProgress(0) error = %v", err)
	}
	if len(snap.Splits) != 1 || len(snap.Splits[0].TypeProgress) != 1 {
		t.Fatalf("unexpected snapshot shape: %+v", snap)
	}
	gotID, ok := snap.Splits[0].TypeProgress[0].SavedLastID.(string)
	if !ok || gotID != largeID {
		t.Fatalf("SavedLastID len=%d ok=%v, want len=%d", len(gotID), ok, len(largeID))
	}
	if snap.Splits[0].UpdatedAt.IsZero() {
		t.Error("expected default non-zero UpdatedAt when caller omits UpdatedAt")
	}

	if err := store.SyncBackfillProgress(0); err != nil {
		t.Fatalf("SyncBackfillProgress(0) with open handle error = %v", err)
	}
	if _, err := store.CompactBackfillProgress(0); err != nil {
		t.Fatalf("CompactBackfillProgress(0) error = %v", err)
	}
	if err := store.SyncBackfillProgress(0); err != nil {
		t.Fatalf("SyncBackfillProgress(0) after compact closed handle error = %v, want nil", err)
	}
}

func TestBackfillProgress_ReplayMergeSemantics(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	store := openBackfillTestStore(t, stateDir)
	if _, err := store.EnsurePairEpoch(0); err != nil {
		t.Fatalf("EnsurePairEpoch(0) error = %v", err)
	}

	t0 := time.Date(2026, 7, 1, 10, 0, 0, 0, time.UTC)
	t1 := time.Date(2026, 7, 1, 10, 1, 0, 0, time.UTC)
	t2 := time.Date(2026, 7, 1, 10, 2, 0, 0, time.UTC)
	t3 := time.Date(2026, 7, 1, 10, 3, 0, 0, time.UTC)

	seed := ProgressSnapshot{
		Generation: 1,
		UpdatedAt:  t0,
		Splits: []SplitProgressState{
			{
				Database:       "db_z",
				Collection:     "orders",
				PartitionIndex: 0,
				TypeProgress: []TypeRangeBoundary{
					{
						BSONType:     BSONTypeString,
						RangeStartID: "a",
						RangeEndID:   "m",
						SavedLastID:  "b",
					},
					{
						BSONType:     BSONTypeNumber,
						RangeStartID: int64(0),
						RangeEndID:   int64(100),
						SavedLastID:  int64(10),
					},
				},
				ApproximateDocsMigrated: 50,
				UpdatedAt:               t0,
			},
		},
	}
	epochDir := mustEpochDir(t, store, 0, 1)
	if err := os.WriteFile(filepath.Join(epochDir, "progress-g0001.snapshot.json"), mustMarshalCanonicalFile(t, seed), FilePerm); err != nil {
		t.Fatalf("write seed snapshot error = %v", err)
	}

	updates := []ProgressEntry{
		// Advance string bookmark while preserving RangeStartID/RangeEndID.
		{Database: "db_z", Collection: "orders", PartitionIndex: 0, BSONType: BSONTypeString, LastID: "g", ApproximateDocsMigrated: 120, UpdatedAt: t1},
		// Per-type update with nil LastID must not erase an existing bookmark or bounds.
		{Database: "db_z", Collection: "orders", PartitionIndex: 0, BSONType: BSONTypeNumber, LastID: nil, ApproximateDocsMigrated: 80, UpdatedAt: t2},
		// Per-type update with nil LastID on an unseen type inserts the boundary entry.
		{Database: "db_z", Collection: "orders", PartitionIndex: 0, BSONType: BSONTypeBool, LastID: nil, ApproximateDocsMigrated: 90, UpdatedAt: t2},
		// Split-level completion with 0 docs preserves monotonic max count and TypeProgress.
		{Database: "db_z", Collection: "orders", PartitionIndex: 0, Completed: true, ApproximateDocsMigrated: 0, UpdatedAt: t3},
		// Earlier timestamp and Completed: false must keep Completed true and snapshot UpdatedAt at t3.
		{Database: "db_z", Collection: "orders", PartitionIndex: 0, Completed: false, ApproximateDocsMigrated: 10, UpdatedAt: t1},
		// Earlier sort-order collection/split to verify canonical sorting.
		{Database: "db_a", Collection: "accounts", PartitionIndex: 1, BSONType: BSONTypeNumber, LastID: int64(5), ApproximateDocsMigrated: 5, UpdatedAt: t1},
		{Database: "db_a", Collection: "accounts", PartitionIndex: 0, BSONType: BSONTypeNumber, LastID: int64(2), ApproximateDocsMigrated: 2, UpdatedAt: t1},
	}
	for i, u := range updates {
		if err := store.AppendBackfillProgress(0, u); err != nil {
			t.Fatalf("AppendBackfillProgress(update %d) error = %v", i, err)
		}
	}

	got, err := store.LoadBackfillProgress(0)
	if err != nil {
		t.Fatalf("LoadBackfillProgress(0) error = %v", err)
	}
	want := ProgressSnapshot{
		Generation: 1,
		UpdatedAt:  t3,
		Splits: []SplitProgressState{
			{
				Database:                "db_a",
				Collection:              "accounts",
				PartitionIndex:          0,
				TypeProgress:            []TypeRangeBoundary{{BSONType: BSONTypeNumber, SavedLastID: int64(2)}},
				ApproximateDocsMigrated: 2,
				UpdatedAt:               t1,
			},
			{
				Database:                "db_a",
				Collection:              "accounts",
				PartitionIndex:          1,
				TypeProgress:            []TypeRangeBoundary{{BSONType: BSONTypeNumber, SavedLastID: int64(5)}},
				ApproximateDocsMigrated: 5,
				UpdatedAt:               t1,
			},
			{
				Database:       "db_z",
				Collection:     "orders",
				PartitionIndex: 0,
				TypeProgress: []TypeRangeBoundary{
					{BSONType: BSONTypeBool},
					{BSONType: BSONTypeNumber, RangeStartID: int64(0), RangeEndID: int64(100), SavedLastID: int64(10)},
					{BSONType: BSONTypeString, RangeStartID: "a", RangeEndID: "m", SavedLastID: "g"},
				},
				ApproximateDocsMigrated: 120,
				Completed:               true,
				UpdatedAt:               t1,
			},
		},
	}
	if diff := diffCmp(want, got); diff != "" {
		t.Errorf("merged snapshot mismatch (-want +got):\n%s", diff)
	}
}

func TestBackfillProgress_SnapshotAndJournalPresenceRules(t *testing.T) {
	t.Run("gen1_pair_absent_returns_empty_without_disk_writes", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "state")
		store := openBackfillTestStore(t, stateDir)
		got, err := store.LoadBackfillProgress(0)
		if err != nil {
			t.Fatalf("LoadBackfillProgress(0) error = %v", err)
		}
		want := ProgressSnapshot{Generation: 1, Splits: []SplitProgressState{}}
		if diff := diffCmp(want, got); diff != "" {
			t.Errorf("snapshot mismatch (-want +got):\n%s", diff)
		}
		if _, err := os.Stat(stateDir); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("stateDir stat error = %v, want os.ErrNotExist", err)
		}
	})

	t.Run("gen1_pair_present_missing_snapshot_and_journal", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "state")
		store := openBackfillTestStore(t, stateDir)
		if _, err := store.EnsurePairEpoch(0); err != nil {
			t.Fatalf("EnsurePairEpoch(0) error = %v", err)
		}
		got, err := store.LoadBackfillProgress(0)
		if err != nil {
			t.Fatalf("LoadBackfillProgress(0) error = %v", err)
		}
		want := ProgressSnapshot{Generation: 1, Splits: []SplitProgressState{}}
		if diff := diffCmp(want, got); diff != "" {
			t.Errorf("snapshot mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("gen1_applies_existing_snapshot_without_journal", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "state")
		store := openBackfillTestStore(t, stateDir)
		if _, err := store.EnsurePairEpoch(0); err != nil {
			t.Fatalf("EnsurePairEpoch(0) error = %v", err)
		}
		ts := time.Date(2026, 7, 2, 12, 0, 0, 0, time.UTC)
		seed := ProgressSnapshot{
			Generation: 1,
			UpdatedAt:  ts,
			Splits: []SplitProgressState{
				{
					Database:                "app",
					Collection:              "users",
					PartitionIndex:          0,
					TypeProgress:            []TypeRangeBoundary{},
					ApproximateDocsMigrated: 7,
					UpdatedAt:               ts,
				},
			},
		}
		epochDir := mustEpochDir(t, store, 0, 1)
		if err := os.WriteFile(filepath.Join(epochDir, "progress-g0001.snapshot.json"), mustMarshalCanonicalFile(t, seed), FilePerm); err != nil {
			t.Fatalf("write seed snapshot error = %v", err)
		}
		got, err := store.LoadBackfillProgress(0)
		if err != nil {
			t.Fatalf("LoadBackfillProgress(0) error = %v", err)
		}
		if diff := diffCmp(seed, got); diff != "" {
			t.Errorf("snapshot mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("gen2_missing_snapshot_fails_closed", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "state")
		store := openBackfillTestStore(t, stateDir)
		if _, err := store.CompactBackfillProgress(0); err != nil {
			t.Fatalf("CompactBackfillProgress(0) error = %v", err)
		}
		epochDir := mustEpochDir(t, store, 0, 1)
		if err := os.Remove(filepath.Join(epochDir, "progress-g0002.snapshot.json")); err != nil {
			t.Fatalf("remove snapshot error = %v", err)
		}
		_, err := store.LoadBackfillProgress(0)
		if !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("LoadBackfillProgress(0) error = %v, want os.ErrNotExist", err)
		}
	})

	t.Run("gen2_snapshot_present_missing_journal_succeeds", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "state")
		store := openBackfillTestStore(t, stateDir)
		compacted, err := store.CompactBackfillProgress(0)
		if err != nil {
			t.Fatalf("CompactBackfillProgress(0) error = %v", err)
		}
		got, err := store.LoadBackfillProgress(0)
		if err != nil {
			t.Fatalf("LoadBackfillProgress(0) error = %v", err)
		}
		if diff := diffCmp(compacted, got); diff != "" {
			t.Errorf("snapshot mismatch (-want +got):\n%s", diff)
		}
	})
}

func TestBackfillProgress_JournalEOFToleranceAndMidFileCorruption(t *testing.T) {
	ts := time.Date(2026, 7, 3, 12, 0, 0, 0, time.UTC)
	valid1 := mustMarshalCanonicalLine(t, ProgressEntry{
		Database:                "app",
		Collection:              "events",
		PartitionIndex:          0,
		BSONType:                BSONTypeString,
		LastID:                  "id-1",
		ApproximateDocsMigrated: 10,
		UpdatedAt:               ts,
	})
	valid2 := mustMarshalCanonicalLine(t, ProgressEntry{
		Database:                "app",
		Collection:              "events",
		PartitionIndex:          0,
		BSONType:                BSONTypeString,
		LastID:                  "id-2",
		ApproximateDocsMigrated: 20,
		UpdatedAt:               ts,
	})
	wantOne := ProgressSnapshot{
		Generation: 1,
		UpdatedAt:  ts,
		Splits: []SplitProgressState{
			{
				Database:                "app",
				Collection:              "events",
				PartitionIndex:          0,
				TypeProgress:            []TypeRangeBoundary{{BSONType: BSONTypeString, SavedLastID: "id-1"}},
				ApproximateDocsMigrated: 10,
				UpdatedAt:               ts,
			},
		},
	}

	toleratedCases := []struct {
		name    string
		content string
		want    ProgressSnapshot
	}{
		{
			name:    "blank_and_crlf_lines_ignored",
			content: "\r\n   \t  \n" + strings.TrimSuffix(string(valid1), "\n") + "\r\n\r\n" + strings.TrimSuffix(string(valid2), "\n") + "\r\n  \n",
			want: ProgressSnapshot{
				Generation: 1,
				UpdatedAt:  ts,
				Splits: []SplitProgressState{
					{
						Database:                "app",
						Collection:              "events",
						PartitionIndex:          0,
						TypeProgress:            []TypeRangeBoundary{{BSONType: BSONTypeString, SavedLastID: "id-2"}},
						ApproximateDocsMigrated: 20,
						UpdatedAt:               ts,
					},
				},
			},
		},
		{
			name:    "single_truncated_trailing_line_without_newline_tolerated",
			content: string(valid1) + `{"database":"app","collection":"events","lastId":"SECRET_EOF`,
			want:    wantOne,
		},
		{
			name:    "single_corrupt_trailing_line_followed_by_blank_lines_tolerated",
			content: string(valid1) + "{corrupt_SECRET_EOF}\n   \r\n\t\n",
			want:    wantOne,
		},
		{
			name:    "single_schema_invalid_trailing_object_tolerated",
			content: string(valid1) + `{"database":"app","collection":"events","partitionIndex":0,"bsonType":"SECRET_TYPE","lastId":"x","approximateDocsMigrated":1,"completed":false}` + "\n",
			want:    wantOne,
		},
	}

	for _, tc := range toleratedCases {
		t.Run(tc.name, func(t *testing.T) {
			stateDir := filepath.Join(t.TempDir(), "state")
			store := openBackfillTestStore(t, stateDir)
			if _, err := store.EnsurePairEpoch(0); err != nil {
				t.Fatalf("EnsurePairEpoch(0) error = %v", err)
			}
			journalPath := filepath.Join(mustEpochDir(t, store, 0, 1), "progress-g0001.jsonl")
			if err := os.WriteFile(journalPath, []byte(tc.content), FilePerm); err != nil {
				t.Fatalf("os.WriteFile(journal) error = %v", err)
			}
			got, err := store.LoadBackfillProgress(0)
			if err != nil {
				t.Fatalf("LoadBackfillProgress(0) error = %v, want nil", err)
			}
			if diff := diffCmp(tc.want, got); diff != "" {
				t.Errorf("snapshot mismatch (-want +got):\n%s", diff)
			}
		})
	}

	fatalCases := []struct {
		name     string
		content  string
		wantLine string
		sentinel string
	}{
		{
			name:     "mid_file_corrupt_line",
			content:  string(valid1) + `{"lastId":"SECRET_MID_CORRUPT"` + "\n" + string(valid2),
			wantLine: "line 2",
			sentinel: "SECRET_MID_CORRUPT",
		},
		{
			name:     "mid_file_invalid_bson_type",
			content:  string(valid1) + `{"database":"SECRET_MID_DB","collection":"SECRET_MID_COLL","partitionIndex":0,"bsonType":"SECRET_MID_BSONTYPE","lastId":"SECRET_MID_ID","approximateDocsMigrated":1,"completed":false}` + "\n" + string(valid2),
			wantLine: "line 2",
			sentinel: "SECRET_MID_BSONTYPE",
		},
		{
			name:     "two_consecutive_corrupt_trailing_lines",
			content:  string(valid1) + "{SECRET_CORRUPT_LINE2}\n{SECRET_CORRUPT_LINE3}\n",
			wantLine: "line 2",
			sentinel: "SECRET_CORRUPT_LINE2",
		},
		{
			name:     "mid_file_trailing_garbage_after_object",
			content:  strings.TrimSuffix(string(valid1), "\n") + " SECRET_TRAILING_GARBAGE\n" + string(valid2),
			wantLine: "line 1",
			sentinel: "SECRET_TRAILING_GARBAGE",
		},
	}

	for _, tc := range fatalCases {
		t.Run(tc.name, func(t *testing.T) {
			stateDir := filepath.Join(t.TempDir(), "state")
			store := openBackfillTestStore(t, stateDir)
			if _, err := store.EnsurePairEpoch(0); err != nil {
				t.Fatalf("EnsurePairEpoch(0) error = %v", err)
			}
			journalPath := filepath.Join(mustEpochDir(t, store, 0, 1), "progress-g0001.jsonl")
			if err := os.WriteFile(journalPath, []byte(tc.content), FilePerm); err != nil {
				t.Fatalf("os.WriteFile(journal) error = %v", err)
			}
			_, err := store.LoadBackfillProgress(0)
			if err == nil {
				t.Fatal("LoadBackfillProgress(0) error = nil, want error")
			}
			if !strings.Contains(err.Error(), tc.wantLine) {
				t.Errorf("error = %q, want substring %q", err.Error(), tc.wantLine)
			}
			assertNoSentinels(t, err, tc.sentinel, "SECRET_MID_DB", "SECRET_MID_COLL", "SECRET_MID_ID", "SECRET_CORRUPT_LINE3")
		})
	}
}

func TestBackfillProgress_CompactAfterTruncatedTailThenAppendNextGen(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	store := openBackfillTestStore(t, stateDir)
	if _, err := store.EnsurePairEpoch(0); err != nil {
		t.Fatalf("EnsurePairEpoch(0) error = %v", err)
	}

	t1 := time.Date(2026, 7, 3, 12, 0, 0, 0, time.UTC)
	validLine := mustMarshalCanonicalLine(t, ProgressEntry{
		Database:                "app",
		Collection:              "events",
		PartitionIndex:          0,
		BSONType:                BSONTypeString,
		LastID:                  "doc-1",
		ApproximateDocsMigrated: 10,
		UpdatedAt:               t1,
	})
	journalPath := filepath.Join(mustEpochDir(t, store, 0, 1), "progress-g0001.jsonl")
	seeded := string(validLine) + `{"database":"app","collection":"events","lastId":"truncated`
	if err := os.WriteFile(journalPath, []byte(seeded), FilePerm); err != nil {
		t.Fatalf("os.WriteFile(journal) error = %v", err)
	}

	compacted, err := store.CompactBackfillProgress(0)
	if err != nil {
		t.Fatalf("CompactBackfillProgress(0) error = %v", err)
	}
	if compacted.Generation != 2 {
		t.Fatalf("compacted.Generation = %d, want 2", compacted.Generation)
	}

	t2 := compacted.UpdatedAt.Add(time.Second)
	if err := store.AppendBackfillProgress(0, ProgressEntry{
		Database:                "app",
		Collection:              "events",
		PartitionIndex:          0,
		BSONType:                BSONTypeNumber,
		LastID:                  int64(42),
		ApproximateDocsMigrated: 25,
		Completed:               true,
		UpdatedAt:               t2,
	}); err != nil {
		t.Fatalf("AppendBackfillProgress(0) onto gen 2 error = %v", err)
	}

	got, err := store.LoadBackfillProgress(0)
	if err != nil {
		t.Fatalf("LoadBackfillProgress(0) error = %v", err)
	}
	want := ProgressSnapshot{
		Generation: 2,
		UpdatedAt:  t2,
		Splits: []SplitProgressState{
			{
				Database:       "app",
				Collection:     "events",
				PartitionIndex: 0,
				TypeProgress: []TypeRangeBoundary{
					{BSONType: BSONTypeNumber, SavedLastID: int64(42)},
					{BSONType: BSONTypeString, SavedLastID: "doc-1"},
				},
				ApproximateDocsMigrated: 25,
				Completed:               true,
				UpdatedAt:               t2,
			},
		},
	}
	if diff := diffCmp(want, got); diff != "" {
		t.Errorf("post-recovery gen 2 snapshot mismatch (-want +got):\n%s", diff)
	}
}

func TestBackfillProgress_CompactPreservesFutureUpdatedAt(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	store := openBackfillTestStore(t, stateDir)

	futureTime := time.Now().UTC().Add(time.Hour).Truncate(time.Millisecond)
	if err := store.AppendBackfillProgress(0, ProgressEntry{
		Database:                "app",
		Collection:              "events",
		PartitionIndex:          0,
		BSONType:                BSONTypeString,
		LastID:                  "doc-future",
		ApproximateDocsMigrated: 5,
		UpdatedAt:               futureTime,
	}); err != nil {
		t.Fatalf("AppendBackfillProgress(0) error = %v", err)
	}

	compacted, err := store.CompactBackfillProgress(0)
	if err != nil {
		t.Fatalf("CompactBackfillProgress(0) error = %v", err)
	}
	if !compacted.UpdatedAt.Equal(futureTime) {
		t.Errorf("compacted.UpdatedAt = %v, want %v", compacted.UpdatedAt, futureTime)
	}

	loaded, err := store.LoadBackfillProgress(0)
	if err != nil {
		t.Fatalf("LoadBackfillProgress(0) error = %v", err)
	}
	if diff := diffCmp(compacted, loaded); diff != "" {
		t.Errorf("reloaded snapshot mismatch after future-timestamp compaction (-want +got):\n%s", diff)
	}
}

func TestBackfillState_CrashRecoveryIgnoresAndOverwritesOrphanNextGen(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	store := openBackfillTestStore(t, stateDir)

	plan1, err := store.SaveBackfillPlan(0, BackfillPlan{
		Collections: []CollectionPlan{
			{Database: "app", Collection: "c1", TotalSplits: 0, Splits: []SplitSpec{}},
		},
	})
	if err != nil {
		t.Fatalf("SaveBackfillPlan(0) gen 1 error = %v", err)
	}
	if err := store.AppendBackfillProgress(0, ProgressEntry{
		Database:                "app",
		Collection:              "c1",
		PartitionIndex:          0,
		BSONType:                BSONTypeString,
		LastID:                  "doc-1",
		ApproximateDocsMigrated: 1,
	}); err != nil {
		t.Fatalf("AppendBackfillProgress(0) error = %v", err)
	}

	epochDir := mustEpochDir(t, store, 0, 1)
	if err := os.WriteFile(filepath.Join(epochDir, "plan-g0002.json"), []byte("{orphan-plan-SECRET}"), FilePerm); err != nil {
		t.Fatalf("write orphan plan error = %v", err)
	}
	if err := os.WriteFile(filepath.Join(epochDir, "progress-g0002.snapshot.json"), []byte("{orphan-snapshot-SECRET}"), FilePerm); err != nil {
		t.Fatalf("write orphan snapshot error = %v", err)
	}

	gotPlan, found, err := store.LoadBackfillPlan(0)
	if err != nil || !found || diffCmp(plan1, gotPlan) != "" {
		t.Fatalf("LoadBackfillPlan(0) = (%+v, %v, %v), want %+v", gotPlan, found, err, plan1)
	}
	gotProgress, err := store.LoadBackfillProgress(0)
	if err != nil || gotProgress.Generation != 1 || len(gotProgress.Splits) != 1 {
		t.Fatalf("LoadBackfillProgress(0) = (%+v, %v), want gen=1 with 1 split", gotProgress, err)
	}

	plan2, err := store.SaveBackfillPlan(0, BackfillPlan{
		Collections: []CollectionPlan{
			{Database: "app", Collection: "c2", TotalSplits: 0, Splits: []SplitSpec{}},
		},
	})
	if err != nil {
		t.Fatalf("SaveBackfillPlan(0) gen 2 error = %v", err)
	}
	gotPlan2, found, err := store.LoadBackfillPlan(0)
	if err != nil || !found || diffCmp(plan2, gotPlan2) != "" {
		t.Fatalf("LoadBackfillPlan(0) gen 2 = (%+v, %v, %v), want %+v", gotPlan2, found, err, plan2)
	}

	compacted2, err := store.CompactBackfillProgress(0)
	if err != nil {
		t.Fatalf("CompactBackfillProgress(0) gen 2 error = %v", err)
	}
	gotProgress2, err := store.LoadBackfillProgress(0)
	if err != nil || diffCmp(compacted2, gotProgress2) != "" {
		t.Fatalf("LoadBackfillProgress(0) gen 2 = (%+v, %v), want %+v", gotProgress2, err, compacted2)
	}
}

func TestBackfillState_EpochIsolationAcrossAdvanceEpoch(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	store := openBackfillTestStore(t, stateDir)

	if _, err := store.SaveBackfillPlan(0, BackfillPlan{
		Collections: []CollectionPlan{
			{Database: "app", Collection: "epoch1", TotalSplits: 0, Splits: []SplitSpec{}},
		},
	}); err != nil {
		t.Fatalf("SaveBackfillPlan(epoch 1) error = %v", err)
	}
	if err := store.AppendBackfillProgress(0, ProgressEntry{
		Database:                "app",
		Collection:              "epoch1",
		PartitionIndex:          0,
		BSONType:                BSONTypeNumber,
		LastID:                  int64(10),
		ApproximateDocsMigrated: 10,
	}); err != nil {
		t.Fatalf("AppendBackfillProgress(epoch 1) error = %v", err)
	}
	if _, err := store.CompactBackfillProgress(0); err != nil {
		t.Fatalf("CompactBackfillProgress(epoch 1) error = %v", err)
	}
	// Keep an open journal handle on epoch 1 generation 2 right before AdvanceEpoch.
	if err := store.AppendBackfillProgress(0, ProgressEntry{
		Database:                "app",
		Collection:              "epoch1",
		PartitionIndex:          0,
		BSONType:                BSONTypeNumber,
		LastID:                  int64(20),
		ApproximateDocsMigrated: 20,
	}); err != nil {
		t.Fatalf("AppendBackfillProgress(epoch 1 gen 2) error = %v", err)
	}

	epoch1Dir := mustEpochDir(t, store, 0, 1)
	dirEntries, err := os.ReadDir(epoch1Dir)
	if err != nil {
		t.Fatalf("os.ReadDir(epoch1Dir) error = %v", err)
	}
	beforeFiles := make(map[string][]byte, len(dirEntries))
	for _, entry := range dirEntries {
		data, readErr := os.ReadFile(filepath.Join(epoch1Dir, entry.Name()))
		if readErr != nil {
			t.Fatalf("os.ReadFile(%q) error = %v", entry.Name(), readErr)
		}
		beforeFiles[entry.Name()] = data
	}

	pair, err := store.AdvanceEpoch(0)
	if err != nil {
		t.Fatalf("AdvanceEpoch(0) error = %v", err)
	}
	if pair.ActiveEpoch != 2 {
		t.Fatalf("pair.ActiveEpoch = %d, want 2", pair.ActiveEpoch)
	}

	if _, found, err := store.LoadBackfillPlan(0); err != nil || found {
		t.Fatalf("LoadBackfillPlan(0) in empty epoch 2 = (_, %v, %v), want (false, nil)", found, err)
	}
	emptySnap, err := store.LoadBackfillProgress(0)
	if err != nil || diffCmp(ProgressSnapshot{Generation: 1, Splits: []SplitProgressState{}}, emptySnap) != "" {
		t.Fatalf("LoadBackfillProgress(0) in empty epoch 2 = (%+v, %v), want empty gen 1", emptySnap, err)
	}

	if _, err := store.SaveBackfillPlan(0, BackfillPlan{
		Collections: []CollectionPlan{
			{Database: "app", Collection: "epoch2", TotalSplits: 0, Splits: []SplitSpec{}},
		},
	}); err != nil {
		t.Fatalf("SaveBackfillPlan(epoch 2) error = %v", err)
	}
	if err := store.AppendBackfillProgress(0, ProgressEntry{
		Database:                "app",
		Collection:              "epoch2",
		PartitionIndex:          0,
		BSONType:                BSONTypeNumber,
		LastID:                  int64(1),
		ApproximateDocsMigrated: 1,
	}); err != nil {
		t.Fatalf("AppendBackfillProgress(epoch 2) error = %v", err)
	}

	afterEntries, err := os.ReadDir(epoch1Dir)
	if err != nil {
		t.Fatalf("os.ReadDir(epoch1Dir) after epoch 2 error = %v", err)
	}
	if len(afterEntries) != len(beforeFiles) {
		t.Fatalf("epoch1 file count = %d, want %d", len(afterEntries), len(beforeFiles))
	}
	for name, wantBytes := range beforeFiles {
		gotBytes, readErr := os.ReadFile(filepath.Join(epoch1Dir, name))
		if readErr != nil {
			t.Fatalf("os.ReadFile(%q) after epoch 2 error = %v", name, readErr)
		}
		if !bytes.Equal(gotBytes, wantBytes) {
			t.Errorf("epoch1 file %q changed after epoch 2 writes", name)
		}
	}
}

func TestBackfillState_NilReadOnlyClosedAndNegativePairGuards(t *testing.T) {
	validEntry := ProgressEntry{Database: "app", Collection: "c", PartitionIndex: 0}

	t.Run("nil_store", func(t *testing.T) {
		var nilStore *StateStore
		if _, err := nilStore.SaveBackfillPlan(0, BackfillPlan{}); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("SaveBackfillPlan error = %v, want ErrStoreClosed", err)
		}
		if _, _, err := nilStore.LoadBackfillPlan(0); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("LoadBackfillPlan error = %v, want ErrStoreClosed", err)
		}
		if err := nilStore.AppendBackfillProgress(0, validEntry); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("AppendBackfillProgress error = %v, want ErrStoreClosed", err)
		}
		if err := nilStore.SyncBackfillProgress(0); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("SyncBackfillProgress error = %v, want ErrStoreClosed", err)
		}
		if _, err := nilStore.LoadBackfillProgress(0); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("LoadBackfillProgress error = %v, want ErrStoreClosed", err)
		}
		if _, err := nilStore.CompactBackfillProgress(0); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("CompactBackfillProgress error = %v, want ErrStoreClosed", err)
		}
	})

	t.Run("read_only_nonexistent_dir", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "missing")
		store := openBackfillTestStore(t, stateDir, WithReadOnly(true))

		if _, found, err := store.LoadBackfillPlan(0); err != nil || found {
			t.Errorf("LoadBackfillPlan(0) = (_, %v, %v), want (false, nil)", found, err)
		}
		if snap, err := store.LoadBackfillProgress(0); err != nil || diffCmp(ProgressSnapshot{Generation: 1, Splits: []SplitProgressState{}}, snap) != "" {
			t.Errorf("LoadBackfillProgress(0) = (%+v, %v), want empty gen 1", snap, err)
		}
		if _, _, err := store.LoadBackfillPlan(-1); err == nil || errors.Is(err, ErrReadOnly) {
			t.Errorf("LoadBackfillPlan(-1) error = %v, want invalid pair index error", err)
		}
		if _, err := store.LoadBackfillProgress(-1); err == nil || errors.Is(err, ErrReadOnly) {
			t.Errorf("LoadBackfillProgress(-1) error = %v, want invalid pair index error", err)
		}
		if _, err := store.SaveBackfillPlan(-1, BackfillPlan{}); !errors.Is(err, ErrReadOnly) {
			t.Errorf("SaveBackfillPlan(-1) error = %v, want ErrReadOnly", err)
		}
		if err := store.AppendBackfillProgress(-1, validEntry); !errors.Is(err, ErrReadOnly) {
			t.Errorf("AppendBackfillProgress(-1) error = %v, want ErrReadOnly", err)
		}
		if err := store.SyncBackfillProgress(-1); !errors.Is(err, ErrReadOnly) {
			t.Errorf("SyncBackfillProgress(-1) error = %v, want ErrReadOnly", err)
		}
		if _, err := store.CompactBackfillProgress(-1); !errors.Is(err, ErrReadOnly) {
			t.Errorf("CompactBackfillProgress(-1) error = %v, want ErrReadOnly", err)
		}
		if _, err := os.Stat(stateDir); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("stateDir stat error = %v, want os.ErrNotExist", err)
		}
	})

	t.Run("negative_pair_index_and_closed_store", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "state")
		store := openBackfillTestStore(t, stateDir)

		if _, err := store.SaveBackfillPlan(-1, BackfillPlan{}); err == nil {
			t.Error("SaveBackfillPlan(-1) error = nil, want error")
		}
		if _, _, err := store.LoadBackfillPlan(-1); err == nil {
			t.Error("LoadBackfillPlan(-1) error = nil, want error")
		}
		if err := store.AppendBackfillProgress(-1, validEntry); err == nil {
			t.Error("AppendBackfillProgress(-1) error = nil, want error")
		}
		if err := store.SyncBackfillProgress(-1); err == nil {
			t.Error("SyncBackfillProgress(-1) error = nil, want error")
		}
		if _, err := store.LoadBackfillProgress(-1); err == nil {
			t.Error("LoadBackfillProgress(-1) error = nil, want error")
		}
		if _, err := store.CompactBackfillProgress(-1); err == nil {
			t.Error("CompactBackfillProgress(-1) error = nil, want error")
		}
		if _, err := os.Stat(stateDir); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("stateDir stat error = %v, want os.ErrNotExist", err)
		}

		if err := store.Close(); err != nil {
			t.Fatalf("store.Close() error = %v", err)
		}
		if _, err := store.SaveBackfillPlan(-1, BackfillPlan{}); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("closed SaveBackfillPlan(-1) error = %v, want ErrStoreClosed", err)
		}
		if _, _, err := store.LoadBackfillPlan(-1); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("closed LoadBackfillPlan(-1) error = %v, want ErrStoreClosed", err)
		}
		if err := store.AppendBackfillProgress(-1, validEntry); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("closed AppendBackfillProgress(-1) error = %v, want ErrStoreClosed", err)
		}
		if err := store.SyncBackfillProgress(-1); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("closed SyncBackfillProgress(-1) error = %v, want ErrStoreClosed", err)
		}
		if _, err := store.LoadBackfillProgress(-1); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("closed LoadBackfillProgress(-1) error = %v, want ErrStoreClosed", err)
		}
		if _, err := store.CompactBackfillProgress(-1); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("closed CompactBackfillProgress(-1) error = %v, want ErrStoreClosed", err)
		}
	})
}

func TestBackfillState_ValidationGenerationMismatchRelaxedExtJSONOverflowAndRedaction(t *testing.T) {
	const (
		sentinelDB   = "SECRET_DB_NAME"
		sentinelColl = "SECRET_COLL_NAME"
		sentinelType = "SECRET_BSON_TYPE"
		sentinelID   = "SECRET_ID_VALUE"
	)

	invalidPlans := []struct {
		name string
		plan BackfillPlan
	}{
		{
			name: "empty_database",
			plan: BackfillPlan{Collections: []CollectionPlan{{Database: "  ", Collection: sentinelColl}}},
		},
		{
			name: "empty_collection",
			plan: BackfillPlan{Collections: []CollectionPlan{{Database: sentinelDB, Collection: ""}}},
		},
		{
			name: "negative_total_splits",
			plan: BackfillPlan{Collections: []CollectionPlan{{Database: sentinelDB, Collection: sentinelColl, TotalSplits: -1}}},
		},
		{
			name: "negative_config_max_splits",
			plan: BackfillPlan{Collections: []CollectionPlan{{Database: sentinelDB, Collection: sentinelColl, ConfigMaxSplits: -1}}},
		},
		{
			name: "split_count_mismatch_max_int",
			plan: BackfillPlan{Collections: []CollectionPlan{{Database: sentinelDB, Collection: sentinelColl, TotalSplits: math.MaxInt}}},
		},
		{
			name: "negative_partition_index",
			plan: BackfillPlan{Collections: []CollectionPlan{{Database: sentinelDB, Collection: sentinelColl, TotalSplits: 1, Splits: []SplitSpec{{PartitionIndex: -1}}}}},
		},
		{
			name: "partition_index_gap",
			plan: BackfillPlan{Collections: []CollectionPlan{{Database: sentinelDB, Collection: sentinelColl, TotalSplits: 2, Splits: []SplitSpec{{PartitionIndex: 0}, {PartitionIndex: 2}}}}},
		},
		{
			name: "duplicate_partition_index",
			plan: BackfillPlan{Collections: []CollectionPlan{{Database: sentinelDB, Collection: sentinelColl, TotalSplits: 2, Splits: []SplitSpec{{PartitionIndex: 0}, {PartitionIndex: 0}}}}},
		},
		{
			name: "missing_bson_type",
			plan: BackfillPlan{Collections: []CollectionPlan{{Database: sentinelDB, Collection: sentinelColl, TotalSplits: 1, Splits: []SplitSpec{{PartitionIndex: 0, TypeBoundaries: []TypeRangeBoundary{{BSONType: ""}}}}}}},
		},
		{
			name: "invalid_bson_type",
			plan: BackfillPlan{Collections: []CollectionPlan{{Database: sentinelDB, Collection: sentinelColl, TotalSplits: 1, Splits: []SplitSpec{{PartitionIndex: 0, TypeBoundaries: []TypeRangeBoundary{{BSONType: sentinelType}}}}}}},
		},
		{
			name: "duplicate_bson_type",
			plan: BackfillPlan{Collections: []CollectionPlan{{Database: sentinelDB, Collection: sentinelColl, TotalSplits: 1, Splits: []SplitSpec{{PartitionIndex: 0, TypeBoundaries: []TypeRangeBoundary{{BSONType: BSONTypeString}, {BSONType: BSONTypeString}}}}}}},
		},
		{
			name: "duplicate_collection",
			plan: BackfillPlan{Collections: []CollectionPlan{{Database: sentinelDB, Collection: sentinelColl}, {Database: sentinelDB, Collection: sentinelColl}}},
		},
		{
			name: "unmarshalable_boundary_value",
			plan: BackfillPlan{Collections: []CollectionPlan{{Database: sentinelDB, Collection: sentinelColl, TotalSplits: 1, Splits: []SplitSpec{{PartitionIndex: 0, TypeBoundaries: []TypeRangeBoundary{{BSONType: BSONTypeString, RangeStartID: make(chan int)}}}}}}},
		},
	}

	for _, tc := range invalidPlans {
		t.Run("invalid_plan_"+tc.name, func(t *testing.T) {
			stateDir := filepath.Join(t.TempDir(), "state")
			store := openBackfillTestStore(t, stateDir)
			_, err := store.SaveBackfillPlan(0, tc.plan)
			if err == nil {
				t.Fatal("SaveBackfillPlan(0) error = nil, want error")
			}
			assertNoSentinels(t, err, sentinelDB, sentinelColl, sentinelType, sentinelID)
			if _, statErr := os.Stat(stateDir); !errors.Is(statErr, os.ErrNotExist) {
				t.Errorf("stateDir stat error = %v, want os.ErrNotExist", statErr)
			}
		})
	}

	invalidEntries := []struct {
		name  string
		entry ProgressEntry
	}{
		{name: "empty_database", entry: ProgressEntry{Database: " ", Collection: sentinelColl}},
		{name: "empty_collection", entry: ProgressEntry{Database: sentinelDB, Collection: ""}},
		{name: "negative_partition_index", entry: ProgressEntry{Database: sentinelDB, Collection: sentinelColl, PartitionIndex: -1}},
		{name: "last_id_without_bson_type", entry: ProgressEntry{Database: sentinelDB, Collection: sentinelColl, LastID: sentinelID}},
		{name: "invalid_bson_type", entry: ProgressEntry{Database: sentinelDB, Collection: sentinelColl, BSONType: sentinelType, LastID: sentinelID}},
		{name: "negative_docs_migrated", entry: ProgressEntry{Database: sentinelDB, Collection: sentinelColl, ApproximateDocsMigrated: -1}},
		{name: "unmarshalable_last_id", entry: ProgressEntry{Database: sentinelDB, Collection: sentinelColl, BSONType: BSONTypeString, LastID: make(chan int)}},
	}

	for _, tc := range invalidEntries {
		t.Run("invalid_entry_"+tc.name, func(t *testing.T) {
			stateDir := filepath.Join(t.TempDir(), "state")
			store := openBackfillTestStore(t, stateDir)
			err := store.AppendBackfillProgress(0, tc.entry)
			if err == nil {
				t.Fatal("AppendBackfillProgress(0) error = nil, want error")
			}
			assertNoSentinels(t, err, sentinelDB, sentinelColl, sentinelType, sentinelID)
			if _, statErr := os.Stat(stateDir); !errors.Is(statErr, os.ErrNotExist) {
				t.Errorf("stateDir stat error = %v, want os.ErrNotExist", statErr)
			}
		})
	}

	badPlanFiles := []struct {
		name    string
		content string
	}{
		{
			name:    "generation_mismatch",
			content: `{"generation":{"$numberInt":"2"},"createdAt":{"$date":{"$numberLong":"1713176430000"}},"collections":[]}`,
		},
		{
			name:    "missing_created_at",
			content: `{"generation":{"$numberInt":"1"},"collections":[]}`,
		},
		{
			name:    "relaxed_date_in_created_at",
			content: `{"generation":{"$numberInt":"1"},"createdAt":{"$date":"2026-05-01T12:34:56Z"},"collections":[]}`,
		},
		{
			name:    "relaxed_date_in_range_start_id",
			content: `{"generation":{"$numberInt":"1"},"createdAt":{"$date":{"$numberLong":"1713176430000"}},"collections":[{"database":"db","collection":"c","totalSplits":{"$numberInt":"1"},"splits":[{"partitionIndex":{"$numberInt":"0"},"typeBoundaries":[{"bsonType":"date","rangeStartId":{"$date":"2026-05-01T12:34:56Z"},"rangeEndId":null,"savedLastId":null}]}]}]}`,
		},
		{
			name:    "corrupt_json_with_sentinel",
			content: `{"generation":"` + sentinelID + `"`,
		},
		{
			name:    "trailing_garbage",
			content: `{"generation":{"$numberInt":"1"},"createdAt":{"$date":{"$numberLong":"1713176430000"}},"collections":[]} ` + sentinelID,
		},
	}

	for _, tc := range badPlanFiles {
		t.Run("bad_plan_file_"+tc.name, func(t *testing.T) {
			stateDir := filepath.Join(t.TempDir(), "state")
			store := openBackfillTestStore(t, stateDir)
			if _, err := store.SaveBackfillPlan(0, BackfillPlan{}); err != nil {
				t.Fatalf("SaveBackfillPlan(0) error = %v", err)
			}
			planPath := filepath.Join(mustEpochDir(t, store, 0, 1), "plan-g0001.json")
			if err := os.WriteFile(planPath, []byte(tc.content), FilePerm); err != nil {
				t.Fatalf("os.WriteFile(plan) error = %v", err)
			}
			_, found, err := store.LoadBackfillPlan(0)
			if err == nil || found {
				t.Fatalf("LoadBackfillPlan(0) = (_, %v, %v), want (false, error)", found, err)
			}
			assertNoSentinels(t, err, sentinelDB, sentinelColl, sentinelType, sentinelID)
		})
	}

	badSnapshotFiles := []struct {
		name    string
		content string
	}{
		{
			name:    "generation_mismatch",
			content: `{"generation":{"$numberInt":"3"},"splits":[]}`,
		},
		{
			name:    "duplicate_split",
			content: `{"generation":{"$numberInt":"1"},"splits":[{"database":"` + sentinelDB + `","collection":"` + sentinelColl + `","partitionIndex":{"$numberInt":"0"},"typeProgress":[],"approximateDocsMigrated":{"$numberLong":"0"},"completed":false},{"database":"` + sentinelDB + `","collection":"` + sentinelColl + `","partitionIndex":{"$numberInt":"0"},"typeProgress":[],"approximateDocsMigrated":{"$numberLong":"0"},"completed":false}]}`,
		},
		{
			name:    "invalid_bson_type",
			content: `{"generation":{"$numberInt":"1"},"splits":[{"database":"` + sentinelDB + `","collection":"` + sentinelColl + `","partitionIndex":{"$numberInt":"0"},"typeProgress":[{"bsonType":"` + sentinelType + `","rangeStartId":null,"rangeEndId":null,"savedLastId":"` + sentinelID + `"}],"approximateDocsMigrated":{"$numberLong":"0"},"completed":false}]}`,
		},
		{
			name:    "relaxed_date_in_snapshot",
			content: `{"generation":{"$numberInt":"1"},"updatedAt":{"$date":"2026-05-01T12:34:56Z"},"splits":[]}`,
		},
		{
			name:    "corrupt_json_with_sentinel",
			content: `not-json-` + sentinelID,
		},
	}

	for _, tc := range badSnapshotFiles {
		t.Run("bad_snapshot_file_"+tc.name, func(t *testing.T) {
			stateDir := filepath.Join(t.TempDir(), "state")
			store := openBackfillTestStore(t, stateDir)
			if _, err := store.EnsurePairEpoch(0); err != nil {
				t.Fatalf("EnsurePairEpoch(0) error = %v", err)
			}
			snapPath := filepath.Join(mustEpochDir(t, store, 0, 1), "progress-g0001.snapshot.json")
			if err := os.WriteFile(snapPath, []byte(tc.content), FilePerm); err != nil {
				t.Fatalf("os.WriteFile(snapshot) error = %v", err)
			}
			_, err := store.LoadBackfillProgress(0)
			if err == nil {
				t.Fatal("LoadBackfillProgress(0) error = nil, want error")
			}
			assertNoSentinels(t, err, sentinelDB, sentinelColl, sentinelType, sentinelID)
		})
	}

	t.Run("generation_overflow_rejected_before_disk_write", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "state")
		if err := os.MkdirAll(stateDir, DirPerm); err != nil {
			t.Fatalf("os.MkdirAll() error = %v", err)
		}
		manifest := RunManifest{
			SchemaVersion: ManifestSchemaVersion,
			Pairs: map[string]PairManifest{
				PairKey(0): {
					ActiveEpoch:               1,
					ActiveBackfillPlanGen:     math.MaxInt,
					ActiveBackfillProgressGen: math.MaxInt,
					ActiveBackfillDLQGen:      1,
					ActiveCDCDLQGen:           1,
				},
			},
		}
		raw, err := json.Marshal(manifest)
		if err != nil {
			t.Fatalf("json.Marshal(manifest) error = %v", err)
		}
		if err := os.WriteFile(filepath.Join(stateDir, ManifestFileName), raw, FilePerm); err != nil {
			t.Fatalf("os.WriteFile(manifest) error = %v", err)
		}

		store := openBackfillTestStore(t, stateDir)
		if _, err := store.SaveBackfillPlan(0, BackfillPlan{}); err == nil {
			t.Error("SaveBackfillPlan(math.MaxInt) error = nil, want overflow error")
		}
		if _, err := store.CompactBackfillProgress(0); err == nil {
			t.Error("CompactBackfillProgress(math.MaxInt) error = nil, want overflow error")
		}
		epochDir := mustEpochDir(t, store, 0, 1)
		if _, statErr := os.Stat(epochDir); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("epochDir stat error = %v, want os.ErrNotExist", statErr)
		}
	})
}

func TestBackfillState_SymlinksFailClosedAndPOSIXPermsTightened(t *testing.T) {
	outsideOriginal := []byte("outside-target-content")

	t.Run("plan_valid_and_dangling_symlinks", func(t *testing.T) {
		for _, dangling := range []bool{false, true} {
			name := "valid"
			if dangling {
				name = "dangling"
			}
			t.Run(name, func(t *testing.T) {
				base := t.TempDir()
				stateDir := filepath.Join(base, "state")
				target := filepath.Join(base, "outside.json")
				if !dangling {
					if err := os.WriteFile(target, outsideOriginal, 0o644); err != nil {
						t.Fatalf("write target error = %v", err)
					}
				}
				store := openBackfillTestStore(t, stateDir)
				if _, err := store.SaveBackfillPlan(0, BackfillPlan{}); err != nil {
					t.Fatalf("SaveBackfillPlan(0) error = %v", err)
				}
				planPath := filepath.Join(mustEpochDir(t, store, 0, 1), "plan-g0001.json")
				if err := os.Remove(planPath); err != nil {
					t.Fatalf("remove plan error = %v", err)
				}
				createTestSymlink(t, target, planPath)

				if _, found, err := store.LoadBackfillPlan(0); err == nil || found {
					t.Fatalf("LoadBackfillPlan(0) = (_, %v, %v), want (false, error)", found, err)
				}
				if !dangling {
					got, err := os.ReadFile(target)
					if err != nil || !bytes.Equal(got, outsideOriginal) {
						t.Errorf("outside target = (%q, %v), want %q", got, err, outsideOriginal)
					}
				}
			})
		}
	})

	t.Run("snapshot_and_journal_valid_and_dangling_symlinks", func(t *testing.T) {
		files := []struct {
			filename string
			appendOp bool
		}{
			{filename: "progress-g0001.snapshot.json", appendOp: false},
			{filename: "progress-g0001.jsonl", appendOp: false},
			{filename: "progress-g0001.jsonl", appendOp: true},
		}
		for _, fc := range files {
			for _, dangling := range []bool{false, true} {
				label := fmt.Sprintf("%s_append=%v_dangling=%v", fc.filename, fc.appendOp, dangling)
				t.Run(label, func(t *testing.T) {
					base := t.TempDir()
					stateDir := filepath.Join(base, "state")
					target := filepath.Join(base, "outside.dat")
					var targetModeBefore os.FileMode
					if !dangling {
						if err := os.WriteFile(target, outsideOriginal, 0o644); err != nil {
							t.Fatalf("write target error = %v", err)
						}
						info, err := os.Stat(target)
						if err != nil {
							t.Fatalf("stat target error = %v", err)
						}
						targetModeBefore = info.Mode().Perm()
					}
					store := openBackfillTestStore(t, stateDir)
					if _, err := store.EnsurePairEpoch(0); err != nil {
						t.Fatalf("EnsurePairEpoch(0) error = %v", err)
					}
					linkPath := filepath.Join(mustEpochDir(t, store, 0, 1), fc.filename)
					createTestSymlink(t, target, linkPath)

					if fc.appendOp {
						err := store.AppendBackfillProgress(0, ProgressEntry{
							Database:       "app",
							Collection:     "c",
							PartitionIndex: 0,
						})
						if err == nil {
							t.Fatal("AppendBackfillProgress(0) on symlink error = nil, want error")
						}
					} else {
						if _, err := store.LoadBackfillProgress(0); err == nil {
							t.Fatal("LoadBackfillProgress(0) on symlink error = nil, want error")
						}
					}

					if !dangling {
						got, err := os.ReadFile(target)
						if err != nil || !bytes.Equal(got, outsideOriginal) {
							t.Errorf("outside target mutated: got (%q, %v), want %q", got, err, outsideOriginal)
						}
						info, err := os.Stat(target)
						if err != nil {
							t.Fatalf("stat target after error = %v", err)
						}
						if info.Mode().Perm() != targetModeBefore {
							t.Errorf("outside target mode = %04o, want unchanged %04o", info.Mode().Perm(), targetModeBefore)
						}
					} else if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
						t.Errorf("dangling symlink target stat error = %v, want os.ErrNotExist", err)
					}
				})
			}
		}
	})

	t.Run("posix_permissions_tightened", func(t *testing.T) {
		requirePOSIXPerms(t)
		stateDir := filepath.Join(t.TempDir(), "state")
		store := openBackfillTestStore(t, stateDir)
		if _, err := store.EnsurePairEpoch(0); err != nil {
			t.Fatalf("EnsurePairEpoch(0) error = %v", err)
		}
		epochDir := mustEpochDir(t, store, 0, 1)
		journalPath := filepath.Join(epochDir, "progress-g0001.jsonl")
		if err := os.WriteFile(journalPath, nil, 0o644); err != nil {
			t.Fatalf("write journal error = %v", err)
		}
		if err := os.Chmod(journalPath, 0o644); err != nil {
			t.Fatalf("chmod journal error = %v", err)
		}
		if err := os.Chmod(epochDir, 0o755); err != nil {
			t.Fatalf("chmod epochDir error = %v", err)
		}
		if err := os.Chmod(stateDir, 0o755); err != nil {
			t.Fatalf("chmod stateDir error = %v", err)
		}

		if err := store.AppendBackfillProgress(0, ProgressEntry{
			Database:       "app",
			Collection:     "c",
			PartitionIndex: 0,
		}); err != nil {
			t.Fatalf("AppendBackfillProgress(0) error = %v", err)
		}

		for _, dir := range []string{stateDir, epochDir} {
			info, err := os.Stat(dir)
			if err != nil {
				t.Fatalf("os.Stat(%q) error = %v", dir, err)
			}
			if got := info.Mode().Perm(); got != DirPerm {
				t.Errorf("dir %q perm = %04o, want %04o", dir, got, DirPerm)
			}
		}
		jInfo, err := os.Stat(journalPath)
		if err != nil {
			t.Fatalf("os.Stat(journalPath) error = %v", err)
		}
		if got := jInfo.Mode().Perm(); got != FilePerm {
			t.Errorf("journal perm = %04o, want %04o", got, FilePerm)
		}
	})
}

func TestBackfillProgress_ConcurrentAppendCompactLoadNoLostEntries(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	store := openBackfillTestStore(t, stateDir)

	const (
		numWorkers       = 4
		entriesPerWorker = 25
		numCompactions   = 8
		numLoads         = 16
	)

	start := make(chan struct{})
	errCh := make(chan error, numWorkers+2)
	var wg sync.WaitGroup

	for worker := range numWorkers {
		wg.Add(1)
		go func(partition int) {
			defer wg.Done()
			<-start
			for seq := 1; seq <= entriesPerWorker; seq++ {
				if err := store.AppendBackfillProgress(0, ProgressEntry{
					Database:                "app",
					Collection:              "records",
					PartitionIndex:          partition,
					BSONType:                BSONTypeNumber,
					LastID:                  int64(seq),
					ApproximateDocsMigrated: int64(seq),
					Completed:               seq == entriesPerWorker,
				}); err != nil {
					errCh <- fmt.Errorf("append worker %d seq %d: %w", partition, seq, err)
					return
				}
			}
		}(worker)
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for i := range numCompactions {
			if _, err := store.CompactBackfillProgress(0); err != nil {
				errCh <- fmt.Errorf("compact %d: %w", i, err)
				return
			}
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for i := range numLoads {
			if _, err := store.LoadBackfillProgress(0); err != nil {
				errCh <- fmt.Errorf("load %d: %w", i, err)
				return
			}
		}
	}()

	close(start)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatal(err)
	}

	finalSnap, err := store.LoadBackfillProgress(0)
	if err != nil {
		t.Fatalf("final LoadBackfillProgress(0) error = %v", err)
	}
	if finalSnap.Generation != numCompactions+1 {
		t.Errorf("finalSnap.Generation = %d, want %d", finalSnap.Generation, numCompactions+1)
	}
	if len(finalSnap.Splits) != numWorkers {
		t.Fatalf("len(finalSnap.Splits) = %d, want %d", len(finalSnap.Splits), numWorkers)
	}
	for partition := range numWorkers {
		st := finalSnap.Splits[partition]
		if st.PartitionIndex != partition {
			t.Errorf("split[%d].PartitionIndex = %d, want %d", partition, st.PartitionIndex, partition)
		}
		if st.ApproximateDocsMigrated != entriesPerWorker {
			t.Errorf("split[%d].ApproximateDocsMigrated = %d, want %d", partition, st.ApproximateDocsMigrated, entriesPerWorker)
		}
		if !st.Completed {
			t.Errorf("split[%d].Completed = false, want true", partition)
		}
		if len(st.TypeProgress) != 1 || st.TypeProgress[0].SavedLastID != int64(entriesPerWorker) {
			t.Errorf("split[%d].TypeProgress = %+v, want single SavedLastID=%d", partition, st.TypeProgress, entriesPerWorker)
		}
	}
}

func TestBackfillProgress_ConcurrentLifecycleWithAdvanceEpochAndClose(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	store := openBackfillTestStore(t, stateDir)

	const (
		numPairs   = 3
		iterations = 15
		numClosers = 3
	)

	start := make(chan struct{})
	errCh := make(chan error, numPairs*5+numClosers)
	var wg sync.WaitGroup

	checkErr := func(op string, pairIndex int, err error) bool {
		if err == nil || errors.Is(err, ErrStoreClosed) {
			return false
		}
		errCh <- fmt.Errorf("%s(pair %d): unexpected error: %w", op, pairIndex, err)
		return true
	}

	for pairIndex := range numPairs {
		wg.Add(5)
		go func(p int) {
			defer wg.Done()
			<-start
			for seq := 1; seq <= iterations; seq++ {
				err := store.AppendBackfillProgress(p, ProgressEntry{
					Database:                "app",
					Collection:              "items",
					PartitionIndex:          0,
					BSONType:                BSONTypeNumber,
					LastID:                  int64(seq),
					ApproximateDocsMigrated: int64(seq),
				})
				if checkErr("AppendBackfillProgress", p, err) {
					return
				}
			}
		}(pairIndex)
		go func(p int) {
			defer wg.Done()
			<-start
			for range iterations {
				if checkErr("SyncBackfillProgress", p, store.SyncBackfillProgress(p)) {
					return
				}
			}
		}(pairIndex)
		go func(p int) {
			defer wg.Done()
			<-start
			for range iterations {
				if _, err := store.CompactBackfillProgress(p); checkErr("CompactBackfillProgress", p, err) {
					return
				}
			}
		}(pairIndex)
		go func(p int) {
			defer wg.Done()
			<-start
			for range iterations {
				if _, err := store.LoadBackfillProgress(p); checkErr("LoadBackfillProgress", p, err) {
					return
				}
			}
		}(pairIndex)
		go func(p int) {
			defer wg.Done()
			<-start
			for range iterations {
				if _, err := store.AdvanceEpoch(p); checkErr("AdvanceEpoch", p, err) {
					return
				}
			}
		}(pairIndex)
	}

	for range numClosers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if err := store.Close(); err != nil {
				errCh <- fmt.Errorf("Close(): %w", err)
			}
		}()
	}

	close(start)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatal(err)
	}

	for pairIndex := range numPairs {
		if _, err := store.SaveBackfillPlan(pairIndex, BackfillPlan{}); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("post-Close SaveBackfillPlan(%d) = %v, want ErrStoreClosed", pairIndex, err)
		}
		if _, _, err := store.LoadBackfillPlan(pairIndex); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("post-Close LoadBackfillPlan(%d) = %v, want ErrStoreClosed", pairIndex, err)
		}
		if err := store.AppendBackfillProgress(pairIndex, ProgressEntry{Database: "app", Collection: "items"}); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("post-Close AppendBackfillProgress(%d) = %v, want ErrStoreClosed", pairIndex, err)
		}
		if err := store.SyncBackfillProgress(pairIndex); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("post-Close SyncBackfillProgress(%d) = %v, want ErrStoreClosed", pairIndex, err)
		}
		if _, err := store.LoadBackfillProgress(pairIndex); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("post-Close LoadBackfillProgress(%d) = %v, want ErrStoreClosed", pairIndex, err)
		}
		if _, err := store.CompactBackfillProgress(pairIndex); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("post-Close CompactBackfillProgress(%d) = %v, want ErrStoreClosed", pairIndex, err)
		}
	}
}
