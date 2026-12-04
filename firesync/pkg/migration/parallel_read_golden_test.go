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
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"github.com/google/go-cmp/cmp"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/event"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/address"
	"go.mongodb.org/mongo-driver/mongo/description"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/x/bsonx/bsoncore"
	"go.mongodb.org/mongo-driver/x/mongo/driver"
	"go.mongodb.org/mongo-driver/x/mongo/driver/topology"
	"go.mongodb.org/mongo-driver/x/mongo/driver/wiremessage"
)

var updateGolden = flag.Bool("update-golden", false, "regenerate golden files under testdata/partition_golden")

type partitionGoldenSnapshot struct {
	Scenario               string                `json:"scenario"`
	Collection             string                `json:"collection"`
	SeedSummary            goldenSeedSummary     `json:"seedSummary"`
	PartitionerConfig      goldenPartitionConfig `json:"partitionerConfig"`
	Stage1SizingQueries    []json.RawMessage     `json:"stage1SizingQueries"`
	Stage2TypeBoundQueries []json.RawMessage     `json:"stage2TypeBoundQueries"`
	Stage3SampleQueries    []json.RawMessage     `json:"stage3SampleQueries"`
	Stage4GapProbeQueries  []json.RawMessage     `json:"stage4GapProbeQueries"`
	Stage5SplitFilters     []json.RawMessage     `json:"stage5SplitFilters"`
}

type goldenSeedSummary struct {
	TotalDocs   int             `json:"totalDocs"`
	TypeCounts  map[string]int  `json:"typeCounts"`
	GlobalMinID json.RawMessage `json:"globalMinId,omitempty"`
	GlobalMaxID json.RawMessage `json:"globalMaxId,omitempty"`
}

type goldenPartitionConfig struct {
	MaxPartitions       int `json:"maxPartitions"`
	MinDocsPerPartition int `json:"minDocsPerPartition"`
	SampleSize          int `json:"sampleSize"`
}

type goldenScenario struct {
	name                string
	collection          string
	maxPartitions       int
	minDocsPerPartition int
	sampleSize          int
	failSample          bool
	failMidpointProbes  bool
	seedIDs             func() []any
}

func TestPartitionQueriesGolden(t *testing.T) {
	scenarios := []goldenScenario{
		{
			name:                "all_objectids_skewed_burst",
			collection:          "events",
			maxPartitions:       6,
			minDocsPerPartition: 1000,
			sampleSize:          64,
			seedIDs: func() []any {
				// 20,000 ObjectIds across 3 bursts separated by 2 wide empty historical gaps:
				// 1,000 in burst 1, 1,000 in burst 2, and 18,000 in recent burst 3.
				procs := []string{"1111111111", "2222222222", "3333333333", "4444444444", "5555555555"}
				ids := make([]any, 0, 20000)
				for i := 0; i < 1000; i++ {
					ids = append(ids, mustMakeOID(t, uint32(1700000000+i), procs[i%len(procs)], uint32(i+1)))
				}
				for i := 0; i < 1000; i++ {
					ids = append(ids, mustMakeOID(t, uint32(1705000000+i), procs[i%len(procs)], uint32(2000+i)))
				}
				for i := 0; i < 18000; i++ {
					ids = append(ids, mustMakeOID(t, uint32(1710000000+i/50), procs[i%len(procs)], uint32(10000+i)))
				}
				return ids
			},
		},
		{
			name:                "all_objectids_uniform",
			collection:          "audit_logs",
			maxPartitions:       4,
			minDocsPerPartition: 1000,
			sampleSize:          64,
			seedIDs: func() []any {
				// 20,000 evenly spaced ObjectIds with no wide gaps (Stage 4 skips unnecessary midpoint seeks).
				procs := []string{"1111111111", "2222222222", "3333333333", "4444444444"}
				ids := make([]any, 20000)
				for i := 0; i < 20000; i++ {
					ids[i] = mustMakeOID(t, uint32(1700000000+i*10), procs[i%len(procs)], uint32(i+1))
				}
				return ids
			},
		},
		{
			name:                "all_objectids_unsampled_interpolation",
			collection:          "burst_logs",
			maxPartitions:       4,
			minDocsPerPartition: 1000,
			sampleSize:          64,
			failSample:          true,
			failMidpointProbes:  true,
			seedIDs: func() []any {
				// 20,000 same-second, same-process ObjectIds spanning a 24-bit counter burst.
				ids := make([]any, 20000)
				for i := 0; i < 20000; i++ {
					ids[i] = mustMakeOID(t, 1715000000, "9988776655", uint32(1000+i))
				}
				return ids
			},
		},
		{
			name:                "all_strings",
			collection:          "tenants",
			maxPartitions:       4,
			minDocsPerPartition: 1000,
			sampleSize:          64,
			seedIDs: func() []any {
				// 20,000 string _ids: 5,000 in cold tenant_a and 15,000 in hot tenant_b.
				ids := make([]any, 0, 20000)
				for i := 0; i < 5000; i++ {
					ids = append(ids, fmt.Sprintf("tenant_a_%05d", i))
				}
				for i := 0; i < 15000; i++ {
					ids = append(ids, fmt.Sprintf("tenant_b_%05d", i))
				}
				return ids
			},
		},
		{
			name:                "all_numbers",
			collection:          "ledger_entries",
			maxPartitions:       4,
			minDocsPerPartition: 1000,
			sampleSize:          64,
			seedIDs: func() []any {
				// 20,000 numeric _ids mixing int32, float64, and >2^53 int64 values.
				const above2Pow53 = int64(1)<<53 + 100
				ids := make([]any, 0, 20000)
				for i := 0; i < 5000; i++ {
					ids = append(ids, int32(i+1))
				}
				for i := 0; i < 5000; i++ {
					ids = append(ids, float64(100000+i)+0.5)
				}
				for i := 0; i < 10000; i++ {
					ids = append(ids, above2Pow53+int64(i*10))
				}
				return ids
			},
		},
		{
			name:                "all_numbers_unsampled_interpolation",
			collection:          "sequences",
			maxPartitions:       4,
			minDocsPerPartition: 1000,
			sampleSize:          64,
			failSample:          true,
			seedIDs: func() []any {
				// 20,000 >2^53 int64 _ids when $sample is unavailable (exercises contiguous int64 interpolation).
				const startID = int64(1)<<53 + 1000
				ids := make([]any, 20000)
				for i := 0; i < 20000; i++ {
					ids[i] = startID + int64(i)
				}
				return ids
			},
		},
		{
			name:                "mixed_bson_types",
			collection:          "legacy_entities",
			maxPartitions:       8,
			minDocsPerPartition: 1000,
			sampleSize:          64,
			seedIDs: func() []any {
				// 25,000 heterogeneous _ids: 6,000 int64, 5,000 string, 13,998 ObjectId (with gap + burst), and 2 bool.
				ids := make([]any, 0, 25000)
				for i := 0; i < 6000; i++ {
					ids = append(ids, int64(10000+i))
				}
				for i := 0; i < 5000; i++ {
					ids = append(ids, fmt.Sprintf("item_%05d", i))
				}
				for i := 0; i < 1000; i++ {
					ids = append(ids, mustMakeOID(t, uint32(1700000000+i), "abcdef0123", uint32(i+1)))
				}
				for i := 0; i < 12998; i++ {
					ids = append(ids, mustMakeOID(t, uint32(1720000000+i/40), "abcdef0123", uint32(5000+i)))
				}
				ids = append(ids, false, true)
				return ids
			},
		},
		{
			name:                "subthreshold_single_scan",
			collection:          "small_config",
			maxPartitions:       8,
			minDocsPerPartition: 5000,
			sampleSize:          64,
			seedIDs: func() []any {
				// 500 documents (< minDocsPerPartition=5000): exits at Stage 1 with a single unpartitioned scan.
				ids := make([]any, 500)
				for i := 0; i < 500; i++ {
					ids[i] = mustMakeOID(t, uint32(1710000000+i), "1234567890", uint32(i+1))
				}
				return ids
			},
		},
		{
			name:                "nan_endpoint_fallback",
			collection:          "sensor_metrics",
			maxPartitions:       4,
			minDocsPerPartition: 1000,
			sampleSize:          64,
			seedIDs: func() []any {
				// 15,000 numeric _ids including NaN (sorts first in MongoDB's number bucket, triggering Stage 2 safety fallback).
				ids := make([]any, 0, 15000)
				ids = append(ids, math.NaN())
				for i := 1; i < 15000; i++ {
					ids = append(ids, float64(i))
				}
				return ids
			},
		},
	}

	silentLog := logger.New()
	silentLog.SetOutput(io.Discard)

	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			store := newMockBTreeCollection(sc.seedIDs(), sc.failSample, sc.failMidpointProbes)
			deployment := newInMemoryMongoDeployment()
			var recordedCmds []bson.D

			clientOpts := options.Client().SetMonitor(&event.CommandMonitor{
				Started: func(_ context.Context, cse *event.CommandStartedEvent) {
					recordedCmds = append(recordedCmds, sanitizeStartedCommand(cse.Command))
					deployment.enqueueResponse(store.respond(cse.DatabaseName, cse.CommandName, cse.Command))
				},
			})
			clientOpts.Deployment = deployment

			client, err := mongo.Connect(t.Context(), clientOpts)
			if err != nil {
				t.Fatalf("mongo.Connect(mock) failed: %v", err)
			}
			t.Cleanup(func() {
				_ = client.Disconnect(context.Background())
			})

			coll := client.Database("firesync_golden").Collection(sc.collection)
			partitioner := NewCollectionPartitioner(coll, silentLog, sc.maxPartitions, sc.minDocsPerPartition, sc.sampleSize, "auto")

			splits, err := partitioner.Partition(t.Context())
			if err != nil {
				t.Fatalf("Partition() unexpected error: %v", err)
			}

			// Verify the generated Stage 5 split filters partition all seeded documents with 0 drops and 0 overlaps.
			store.assertExactPartitionCoverage(t, splits)

			snapshot := buildGoldenSnapshot(t, sc, store, recordedCmds, splits)
			encoded, err := marshalGoldenSnapshot(snapshot)
			if err != nil {
				t.Fatalf("marshalGoldenSnapshot() failed: %v", err)
			}

			goldenPath := filepath.Join("testdata", "partition_golden", sc.name+".golden.json")
			if *updateGolden {
				if mkErr := os.MkdirAll(filepath.Dir(goldenPath), 0755); mkErr != nil {
					t.Fatalf("MkdirAll failed: %v", mkErr)
				}
				if wrErr := os.WriteFile(goldenPath, encoded, 0644); wrErr != nil {
					t.Fatalf("WriteFile(%s) failed: %v", goldenPath, wrErr)
				}
			}

			wantBytes, err := os.ReadFile(goldenPath)
			if err != nil {
				t.Fatalf("ReadFile(%s) failed (run with -update-golden to generate): %v", goldenPath, err)
			}
			if diff := cmp.Diff(string(wantBytes), string(encoded)); diff != "" {
				t.Errorf("golden mismatch for %s (-want +got):\n%s", goldenPath, diff)
			}
		})
	}
}

// inMemoryMongoDeployment implements driver.Deployment + driver.Server + driver.Subscriber
// so unit tests can exercise CollectionPartitioner.Partition end-to-end without network,
// Docker, or external test-only go.mod dependencies.
type inMemoryMongoDeployment struct {
	conn    *inMemoryMongoConn
	updates chan description.Topology
}

type inMemoryMongoConn struct {
	responses []bson.D
}

var mockSessionTimeout int64 = 30

var mockServerDesc = description.Server{
	CanonicalAddr:            address.Address("127.0.0.1:27017"),
	MaxDocumentSize:          16 * 1024 * 1024,
	MaxMessageSize:           48 * 1024 * 1024,
	MaxBatchCount:            100000,
	SessionTimeoutMinutes:    30,
	SessionTimeoutMinutesPtr: &mockSessionTimeout,
	Kind:                     description.RSPrimary,
	WireVersion: &description.VersionRange{
		Max: topology.SupportedWireVersions.Max,
	},
}

func newInMemoryMongoDeployment() *inMemoryMongoDeployment {
	return &inMemoryMongoDeployment{conn: &inMemoryMongoConn{}}
}

func (d *inMemoryMongoDeployment) enqueueResponse(resp bson.D) {
	d.conn.responses = append(d.conn.responses, resp)
}

func (d *inMemoryMongoDeployment) SelectServer(context.Context, description.ServerSelector) (driver.Server, error) {
	return d, nil
}

func (d *inMemoryMongoDeployment) Kind() description.TopologyKind {
	return description.Single
}

func (d *inMemoryMongoDeployment) Connection(context.Context) (driver.Connection, error) {
	return d.conn, nil
}

type zeroRTTMonitor struct{}

func (zeroRTTMonitor) EWMA() time.Duration { return 0 }
func (zeroRTTMonitor) Min() time.Duration  { return 0 }
func (zeroRTTMonitor) P90() time.Duration  { return 0 }
func (zeroRTTMonitor) Stats() string       { return "" }

func (d *inMemoryMongoDeployment) RTTMonitor() driver.RTTMonitor { return zeroRTTMonitor{} }

func (d *inMemoryMongoDeployment) Subscribe() (*driver.Subscription, error) {
	if d.updates == nil {
		d.updates = make(chan description.Topology, 1)
		d.updates <- description.Topology{
			SessionTimeoutMinutes:    30,
			SessionTimeoutMinutesPtr: &mockSessionTimeout,
		}
	}
	return &driver.Subscription{Updates: d.updates}, nil
}

func (d *inMemoryMongoDeployment) Unsubscribe(*driver.Subscription) error { return nil }

func (*inMemoryMongoConn) WriteWireMessage(ctx context.Context, _ []byte) error {
	return ctx.Err()
}

func (c *inMemoryMongoConn) ReadWireMessage(ctx context.Context) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(c.responses) == 0 {
		return nil, errors.New("no mock responses remaining")
	}
	next := c.responses[0]
	c.responses = c.responses[1:]

	var dst []byte
	idx, dst := wiremessage.AppendHeaderStart(dst, wiremessage.NextRequestID(), 0, wiremessage.OpMsg)
	dst = wiremessage.AppendMsgFlags(dst, 0)
	dst = wiremessage.AppendMsgSectionType(dst, wiremessage.SingleDocument)
	resBytes, err := bson.Marshal(next)
	if err != nil {
		return nil, err
	}
	dst = append(dst, resBytes...)
	dst = bsoncore.UpdateLength(dst, idx, int32(len(dst[idx:])))
	return dst, nil
}

func (*inMemoryMongoConn) Description() description.Server { return mockServerDesc }
func (*inMemoryMongoConn) Close() error                    { return nil }
func (*inMemoryMongoConn) ID() string                      { return "mock-conn-1" }
func (*inMemoryMongoConn) ServerConnectionID() *int64      { return nil }
func (*inMemoryMongoConn) DriverConnectionID() uint64      { return 1 }
func (*inMemoryMongoConn) Address() address.Address        { return mockServerDesc.CanonicalAddr }
func (*inMemoryMongoConn) Stale() bool                     { return false }
func (*inMemoryMongoConn) OIDCTokenGenID() uint64          { return 0 }
func (*inMemoryMongoConn) SetOIDCTokenGenID(uint64)        {}

type mockBTreeCollection struct {
	ids                []any
	failStage2         bool
	failSample         bool
	failMidpointProbes bool
}

func newMockBTreeCollection(rawIDs []any, failSample, failMidpointProbes bool) *mockBTreeCollection {
	sorted := make([]any, len(rawIDs))
	copy(sorted, rawIDs)
	sort.SliceStable(sorted, func(i, j int) bool {
		return compareAnyBTreeOrder(sorted[i], sorted[j]) < 0
	})
	return &mockBTreeCollection{
		ids:                sorted,
		failSample:         failSample,
		failMidpointProbes: failMidpointProbes,
	}
}

func compareAnyBTreeOrder(a, b any) int {
	rankA := bsonTypeRankForTest(a)
	rankB := bsonTypeRankForTest(b)
	if rankA != rankB {
		return rankA - rankB
	}
	aNaN := isNaNValue(a)
	bNaN := isNaNValue(b)
	if aNaN || bNaN {
		if aNaN && bNaN {
			return 0
		}
		if aNaN {
			return -1
		}
		return 1
	}
	cmpVal, err := CompareBSONValues(a, b)
	if err != nil {
		return 0
	}
	return cmpVal
}

func bsonTypeRankForTest(v any) int {
	t := GetBSONType(v)
	for i, cand := range CandidateBSONTypes {
		if cand == t {
			return i + 1
		}
	}
	return 100
}

func (m *mockBTreeCollection) respond(dbName, cmdName string, cmd bson.Raw) bson.D {
	switch cmdName {
	case "count":
		return bson.D{
			{Key: "ok", Value: 1},
			{Key: "n", Value: int64(len(m.ids))},
		}

	case "find":
		collName := cmd.Lookup("find").StringValue()
		ns := dbName + "." + collName
		var filter bson.D
		if fVal, err := cmd.LookupErr("filter"); err == nil {
			_ = fVal.Unmarshal(&filter)
		}
		if m.failMidpointProbes && isMidpointProbeFilter(filter) {
			return mockCommandError(50, "MaxTimeMSExpired", "simulated midpoint probe timeout")
		}
		if m.failStage2 && !isMidpointProbeFilter(filter) {
			return mockCommandError(50, "MaxTimeMSExpired", "simulated stage 2 endpoint probe timeout")
		}

		sortDir := 1
		if sVal, err := cmd.LookupErr("sort", "_id"); err == nil {
			if d, ok := sVal.AsInt64OK(); ok && d < 0 {
				sortDir = -1
			}
		}

		batch := []bson.D{}
		if matched, ok := m.findExtremeMatching(filter, sortDir); ok {
			batch = append(batch, bson.D{{Key: "_id", Value: matched}})
		}
		return mockFirstBatchCursor(ns, batch)

	case "aggregate":
		collName := cmd.Lookup("aggregate").StringValue()
		ns := dbName + "." + collName
		pipeline := parseMockPipeline(cmd)
		if isCountAggregatePipeline(pipeline) {
			count := m.countMatchingPipeline(pipeline)
			if count == 0 {
				return mockFirstBatchCursor(ns, []bson.D{})
			}
			return mockFirstBatchCursor(ns, []bson.D{{{Key: "_id", Value: int32(1)}, {Key: "n", Value: count}}})
		}
		if m.failSample {
			return mockCommandError(50, "MaxTimeMSExpired", "simulated $sample timeout")
		}
		sampleSize := extractSampleSizeFromPipeline(pipeline)
		sampled := m.deterministicSample(sampleSize)
		batch := make([]bson.D, len(sampled))
		for i, id := range sampled {
			batch[i] = bson.D{{Key: "_id", Value: id}}
		}
		return mockFirstBatchCursor(ns, batch)

	default:
		return bson.D{{Key: "ok", Value: 1}}
	}
}

func mockFirstBatchCursor(ns string, batch []bson.D) bson.D {
	return bson.D{
		{Key: "ok", Value: 1},
		{Key: "cursor", Value: bson.D{
			{Key: "id", Value: int64(0)},
			{Key: "ns", Value: ns},
			{Key: "firstBatch", Value: batch},
		}},
	}
}

func mockCommandError(code int32, name, msg string) bson.D {
	return bson.D{
		{Key: "ok", Value: 0},
		{Key: "code", Value: code},
		{Key: "codeName", Value: name},
		{Key: "errmsg", Value: msg},
	}
}

func isMidpointProbeFilter(filter bson.D) bool {
	for _, elem := range filter {
		if elem.Key != "_id" {
			continue
		}
		sub, ok := elem.Value.(bson.D)
		if !ok {
			continue
		}
		for _, op := range sub {
			if op.Key == "$gte" || op.Key == "$gt" || op.Key == "$lt" {
				return true
			}
		}
	}
	return false
}

func parseMockPipeline(cmd bson.Raw) []bson.D {
	var parsed struct {
		Pipeline []bson.D `bson:"pipeline"`
	}
	if err := bson.Unmarshal(cmd, &parsed); err != nil {
		return nil
	}
	return parsed.Pipeline
}

func extractSampleSizeFromPipeline(pipeline []bson.D) int {
	for _, stage := range pipeline {
		for _, elem := range stage {
			if elem.Key == "$sample" {
				if sub, ok := elem.Value.(bson.D); ok {
					for _, sElem := range sub {
						if sElem.Key == "size" {
							if v, ok := toInt64(sElem.Value); ok {
								return int(v)
							}
						}
					}
				}
			}
		}
	}
	return 0
}

func isCountAggregatePipeline(pipeline []bson.D) bool {
	for _, stage := range pipeline {
		for _, elem := range stage {
			if elem.Key == "$group" {
				return true
			}
		}
	}
	return false
}

func (m *mockBTreeCollection) countMatchingPipeline(pipeline []bson.D) int64 {
	var matchFilter bson.D
	var skip, limit int64
	hasLimit := false

	for _, stage := range pipeline {
		for _, elem := range stage {
			switch elem.Key {
			case "$match":
				if f, ok := elem.Value.(bson.D); ok {
					matchFilter = f
				}
			case "$skip":
				if v, ok := toInt64(elem.Value); ok && v > 0 {
					skip = v
				}
			case "$limit":
				if v, ok := toInt64(elem.Value); ok && v >= 0 {
					limit = v
					hasLimit = true
				}
			}
		}
	}

	var count int64
	var skipped int64
	for _, id := range m.ids {
		if !matchesIDFilter(id, matchFilter) {
			continue
		}
		if skipped < skip {
			skipped++
			continue
		}
		count++
		if hasLimit && count >= limit {
			break
		}
	}
	return count
}

func (m *mockBTreeCollection) deterministicSample(size int) []any {
	if size <= 0 || len(m.ids) == 0 {
		return nil
	}
	if size >= len(m.ids) {
		out := make([]any, len(m.ids))
		copy(out, m.ids)
		return out
	}

	rng := rand.New(rand.NewPCG(0xF15E594C, 0x20261116))
	perm := rng.Perm(len(m.ids))[:size]
	sort.Ints(perm)
	out := make([]any, size)
	for i, idx := range perm {
		out[i] = m.ids[idx]
	}
	return out
}

func (m *mockBTreeCollection) findExtremeMatching(filter bson.D, sortDir int) (any, bool) {
	if sortDir >= 0 {
		for _, id := range m.ids {
			if matchesIDFilter(id, filter) {
				return id, true
			}
		}
		return nil, false
	}
	for i := len(m.ids) - 1; i >= 0; i-- {
		if matchesIDFilter(m.ids[i], filter) {
			return m.ids[i], true
		}
	}
	return nil, false
}

func matchesIDFilter(id any, filter bson.D) bool {
	matched, err := evalIDFilter(id, filter)
	return err == nil && matched
}

func evalIDFilter(id any, filter bson.D) (bool, error) {
	if len(filter) == 0 {
		return true, nil
	}
	for _, elem := range filter {
		switch elem.Key {
		case "$or":
			var branches []bson.D
			switch v := elem.Value.(type) {
			case bson.A:
				branches = make([]bson.D, 0, len(v))
				for _, raw := range v {
					sub, ok := raw.(bson.D)
					if !ok {
						return false, fmt.Errorf("unsupported $or branch type %T", raw)
					}
					branches = append(branches, sub)
				}
			case []bson.D:
				branches = v
			default:
				return false, fmt.Errorf("unsupported $or value type %T", elem.Value)
			}
			branchMatched := false
			for _, branch := range branches {
				ok, err := evalIDFilter(id, branch)
				if err != nil {
					return false, err
				}
				if ok {
					branchMatched = true
				}
			}
			if !branchMatched {
				return false, nil
			}
		case "_id":
			sub, ok := elem.Value.(bson.D)
			if !ok {
				if !bsonKeysEqual(id, elem.Value) {
					return false, nil
				}
				continue
			}
			idType := GetBSONType(id)
			for _, op := range sub {
				switch op.Key {
				case "$type":
					wantType, ok := op.Value.(string)
					if !ok {
						return false, fmt.Errorf("unsupported $type value type %T", op.Value)
					}
					if string(idType) != wantType {
						return false, nil
					}
				case "$exists":
					wantExists, ok := op.Value.(bool)
					if !ok {
						return false, fmt.Errorf("unsupported $exists value type %T", op.Value)
					}
					if !wantExists {
						return false, nil
					}
				case "$gte", "$gt", "$lt", "$lte":
					if isNaNValue(id) || isNaNValue(op.Value) {
						if isNaNValue(id) && isNaNValue(op.Value) && (op.Key == "$gte" || op.Key == "$lte") {
							continue
						}
						return false, nil
					}
					if idType != GetBSONType(op.Value) {
						return false, nil
					}
					cmpVal, err := CompareBSONValues(id, op.Value)
					if err != nil {
						return false, nil
					}
					switch op.Key {
					case "$gte":
						if cmpVal < 0 {
							return false, nil
						}
					case "$gt":
						if cmpVal <= 0 {
							return false, nil
						}
					case "$lt":
						if cmpVal >= 0 {
							return false, nil
						}
					case "$lte":
						if cmpVal > 0 {
							return false, nil
						}
					}
				default:
					return false, fmt.Errorf("unsupported _id operator %q in mock filter", op.Key)
				}
			}
		default:
			return false, fmt.Errorf("unsupported top-level key %q in mock filter", elem.Key)
		}
	}
	return true, nil
}

func (m *mockBTreeCollection) assertExactPartitionCoverage(t *testing.T, splits []bson.D) {
	t.Helper()
	for idx, id := range m.ids {
		matchedSplits := 0
		for _, f := range splits {
			ok, err := evalIDFilter(id, f)
			if err != nil {
				t.Fatalf("evalIDFilter(doc[%d], %v) failed: %v", idx, f, err)
			}
			if ok {
				matchedSplits++
			}
		}
		if matchedSplits != 1 {
			t.Fatalf("seed doc[%d] (_id=%v, %T) matched %d splits (want 1)", idx, id, id, matchedSplits)
		}
	}
}

func sanitizeStartedCommand(raw bson.Raw) bson.D {
	var doc bson.D
	if err := bson.Unmarshal(raw, &doc); err != nil {
		return nil
	}
	stripped := map[string]bool{
		"lsid":            true,
		"$db":             true,
		"$clusterTime":    true,
		"$readPreference": true,
		"txnNumber":       true,
	}
	out := make(bson.D, 0, len(doc))
	for _, elem := range doc {
		if stripped[elem.Key] {
			continue
		}
		out = append(out, elem)
	}
	return out
}

func buildGoldenSnapshot(t *testing.T, sc goldenScenario, store *mockBTreeCollection, cmds []bson.D, splits []bson.D) partitionGoldenSnapshot {
	t.Helper()
	typeCounts := make(map[string]int)
	for _, id := range store.ids {
		bType := string(GetBSONType(id))
		if bType == "" {
			bType = "unlisted"
		}
		typeCounts[bType]++
	}

	summary := goldenSeedSummary{
		TotalDocs:  len(store.ids),
		TypeCounts: typeCounts,
	}
	if len(store.ids) > 0 {
		summary.GlobalMinID = mustExtJSONValue(t, store.ids[0])
		summary.GlobalMaxID = mustExtJSONValue(t, store.ids[len(store.ids)-1])
	}

	stage1Cmds := []json.RawMessage{}
	stage2Cmds := []json.RawMessage{}
	stage3Cmds := []json.RawMessage{}
	stage4Cmds := []json.RawMessage{}
	for _, c := range cmds {
		encoded := mustExtJSONDoc(t, c)
		switch classifyStageForCommand(c) {
		case 1:
			stage1Cmds = append(stage1Cmds, encoded)
		case 2:
			stage2Cmds = append(stage2Cmds, encoded)
		case 3:
			stage3Cmds = append(stage3Cmds, encoded)
		case 4:
			stage4Cmds = append(stage4Cmds, encoded)
		default:
			t.Fatalf("unclassified command in golden test: %v", c)
		}
	}

	splitJSON := make([]json.RawMessage, len(splits))
	for i, s := range splits {
		splitJSON[i] = mustExtJSONDoc(t, s)
	}

	return partitionGoldenSnapshot{
		Scenario:    sc.name,
		Collection:  sc.collection,
		SeedSummary: summary,
		PartitionerConfig: goldenPartitionConfig{
			MaxPartitions:       sc.maxPartitions,
			MinDocsPerPartition: sc.minDocsPerPartition,
			SampleSize:          sc.sampleSize,
		},
		Stage1SizingQueries:    stage1Cmds,
		Stage2TypeBoundQueries: stage2Cmds,
		Stage3SampleQueries:    stage3Cmds,
		Stage4GapProbeQueries:  stage4Cmds,
		Stage5SplitFilters:     splitJSON,
	}
}

func classifyStageForCommand(cmd bson.D) int {
	if len(cmd) == 0 {
		return 0
	}
	switch cmd[0].Key {
	case "count":
		return 1
	case "aggregate":
		return 3
	case "find":
		for _, elem := range cmd {
			if elem.Key == "filter" {
				if filterDoc, ok := elem.Value.(bson.D); ok && isMidpointProbeFilter(filterDoc) {
					return 4
				}
			}
		}
		return 2
	default:
		return 0
	}
}

func mustExtJSONDoc(t *testing.T, doc bson.D) json.RawMessage {
	t.Helper()
	b, err := bson.MarshalExtJSON(doc, false, false)
	if err != nil {
		t.Fatalf("MarshalExtJSON(%v) failed: %v", doc, err)
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, b); err != nil {
		t.Fatalf("json.Compact failed: %v", err)
	}
	return json.RawMessage(buf.Bytes())
}

func mustExtJSONValue(t *testing.T, val any) json.RawMessage {
	t.Helper()
	wrapped, err := bson.MarshalExtJSON(bson.D{{Key: "v", Value: val}}, false, false)
	if err != nil {
		t.Fatalf("MarshalExtJSON(val=%v) failed: %v", val, err)
	}
	dec := json.NewDecoder(bytes.NewReader(wrapped))
	dec.UseNumber()
	var m map[string]json.RawMessage
	if err := dec.Decode(&m); err != nil {
		t.Fatalf("Decode wrapped extJSON failed: %v", err)
	}
	return m["v"]
}

func marshalGoldenSnapshot(snap partitionGoldenSnapshot) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(snap); err != nil {
		return nil, err
	}
	return []byte(strings.TrimRight(buf.String(), "\n") + "\n"), nil
}

func mustMakeOID(t *testing.T, sec uint32, procHex10 string, ctr uint32) primitive.ObjectID {
	t.Helper()
	oid, err := primitive.ObjectIDFromHex(fmt.Sprintf("%08x%s%06x", sec, procHex10, ctr&0xFFFFFF))
	if err != nil {
		t.Fatalf("ObjectIDFromHex failed: %v", err)
	}
	return oid
}

func TestPartition_SampleCapBelowFivePercentAndNoServerSort(t *testing.T) {
	silentLog := logger.New()
	silentLog.SetOutput(io.Discard)

	ids := make([]any, 10_000)
	for i := range ids {
		ids[i] = int64(i + 1)
	}

	store := newMockBTreeCollection(ids, false, false)
	deployment := newInMemoryMongoDeployment()
	var recordedCmds []bson.D
	clientOpts := options.Client().SetMonitor(&event.CommandMonitor{
		Started: func(_ context.Context, cse *event.CommandStartedEvent) {
			recordedCmds = append(recordedCmds, sanitizeStartedCommand(cse.Command))
			deployment.enqueueResponse(store.respond(cse.DatabaseName, cse.CommandName, cse.Command))
		},
	})
	clientOpts.Deployment = deployment
	client, err := mongo.Connect(t.Context(), clientOpts)
	if err != nil {
		t.Fatalf("mongo.Connect(mock) failed: %v", err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })

	coll := client.Database("firesync_test").Collection("cap_check")
	// 16 splits * 64 samplesPerSplit = 1024 (> 5% of 10k); must cap at 4% (400) and omit $sort.
	p := NewCollectionPartitioner(coll, silentLog, 16, 100, 1000, "auto")
	splits, err := p.Partition(t.Context())
	if err != nil {
		t.Fatalf("Partition() unexpected error: %v", err)
	}
	if len(splits) != 16 {
		t.Fatalf("Partition() len = %d, want 16", len(splits))
	}
	store.assertExactPartitionCoverage(t, splits)

	var foundSample bool
	for _, cmd := range recordedCmds {
		if len(cmd) == 0 || cmd[0].Key != "aggregate" {
			continue
		}
		foundSample = true
		var hasCollation bool
		var sampleSize int64
		for _, elem := range cmd {
			switch elem.Key {
			case "collation":
				if cDoc, ok := elem.Value.(bson.D); ok {
					for _, ce := range cDoc {
						if ce.Key == "locale" && ce.Value == "simple" {
							hasCollation = true
						}
					}
				}
			case "pipeline":
				stages, _ := elem.Value.(bson.A)
				for _, rawStage := range stages {
					stage, _ := rawStage.(bson.D)
					for _, se := range stage {
						if se.Key == "$sort" {
							t.Errorf("Stage 3 $sample pipeline unexpectedly contains redundant $sort: %v", cmd)
						}
						if se.Key == "$sample" {
							if sDoc, ok := se.Value.(bson.D); ok {
								for _, sse := range sDoc {
									if sse.Key == "size" {
										sampleSize, _ = toInt64(sse.Value)
									}
								}
							}
						}
					}
				}
			}
		}
		if !hasCollation {
			t.Errorf("Stage 3 aggregate missing simple collation: %v", cmd)
		}
		if sampleSize != 400 {
			t.Errorf("Stage 3 $sample size = %d, want 400 (4%% cap below MongoDB's 5%% random-cursor threshold)", sampleSize)
		}
	}
	if !foundSample {
		t.Fatalf("no Stage 3 aggregate command recorded")
	}
}

func TestMockWireHarness_StrictFilterAndCountDocuments(t *testing.T) {
	// Verify evalIDFilter handles $or, $exists, NaN bounds, and rejects unknown operators.
	if ok, err := evalIDFilter(int64(5), bson.D{{Key: "_id", Value: bson.D{{Key: "$exists", Value: false}}}}); err != nil || ok {
		t.Errorf("evalIDFilter($exists: false) = (%v, %v), want (false, nil)", ok, err)
	}
	if ok, err := evalIDFilter(int64(5), bson.D{{Key: "_id", Value: bson.D{{Key: "$gte", Value: math.NaN()}}}}); err != nil || ok {
		t.Errorf("evalIDFilter(5 >= NaN) = (%v, %v), want (false, nil)", ok, err)
	}
	orFilter := bson.D{{Key: "$or", Value: bson.A{
		bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: "string"}}}},
		bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: "number"}, {Key: "$gte", Value: int64(10)}}}},
	}}}
	if ok, err := evalIDFilter(int64(5), orFilter); err != nil || ok {
		t.Errorf("evalIDFilter(5 in $or) = (%v, %v), want (false, nil)", ok, err)
	}
	if ok, err := evalIDFilter(int64(15), orFilter); err != nil || !ok {
		t.Errorf("evalIDFilter(15 in $or) = (%v, %v), want (true, nil)", ok, err)
	}
	if _, err := evalIDFilter(int64(5), bson.D{{Key: "_id", Value: bson.D{{Key: "$mod", Value: bson.A{2, 0}}}}}); err == nil {
		t.Errorf("evalIDFilter($mod) returned nil error, want unsupported operator error")
	}
	if _, err := evalIDFilter(int64(5), bson.D{{Key: "otherField", Value: 1}}); err == nil {
		t.Errorf("evalIDFilter(otherField) returned nil error, want unsupported key error")
	}

	// Verify CountDocuments against mockBTreeCollection returns real per-type counts instead of 0.
	store := newMockBTreeCollection([]any{int64(1), int64(2), "a", "b", "c", true}, false, false)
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
}
