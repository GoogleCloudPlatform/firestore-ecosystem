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
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/mongoclient"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/recommend"
)

func TestSampleServerStatus_CapacityFlagGating(t *testing.T) {
	t.Parallel()

	rawSS := mustBSON(t, bson.D{
		{Key: "uptime", Value: int64(3600)},
		{Key: "connections", Value: bson.D{
			{Key: "current", Value: int64(120)},
			{Key: "available", Value: int64(4880)},
		}},
		{Key: "wiredTiger", Value: bson.D{
			{Key: "cache", Value: bson.D{
				{Key: "maximum bytes configured", Value: int64(16 << 30)},
			}},
		}},
		{Key: "opcounters", Value: bson.D{
			{Key: "query", Value: int64(500)},
		}},
	})
	fc := &fakeMongoClient{
		runCommandFn: func(_ string, cmd []mongoclient.KV) ([]byte, error) {
			if len(cmd) > 0 && cmd[0].Key == "serverStatus" {
				return rawSS, nil
			}
			return nil, errors.New("unexpected command")
		},
	}

	// Flag-off: no in-memory capacity sample is returned.
	_, capOff, err := sampleServerStatusWithOptions(context.Background(), fc, "node-1", "primary", false)
	if err != nil {
		t.Fatalf("sampleServerStatus(flag-off): %v", err)
	}
	if capOff != nil {
		t.Fatalf("flag-off returned non-nil capacity sample: %+v", capOff)
	}

	// Flag-on: capacity sample populated in memory from same serverStatus response.
	_, capOn, err := sampleServerStatusWithOptions(context.Background(), fc, "node-1", "primary", true)
	if err != nil {
		t.Fatalf("sampleServerStatus(flag-on): %v", err)
	}
	if capOn == nil || capOn.ConnectionsCurrent != 120 || capOn.ConnectionsAvailable != 4880 ||
		capOn.WiredTigerCacheMaxBytes != 16<<30 {
		t.Fatalf("flag-on unexpected capacity sample: %+v", capOn)
	}
}

func TestCollectSourceClusterCapacity_HostInfoAndGracefulDegradation(t *testing.T) {
	t.Parallel()

	n1 := &fakeMongoClient{
		runCommandFn: func(_ string, cmd []mongoclient.KV) ([]byte, error) {
			if len(cmd) > 0 && cmd[0].Key == "hostInfo" {
				return mustBSON(t, bson.D{
					{Key: "system", Value: bson.D{
						{Key: "hostname", Value: "secret-prod-host.internal"},
						{Key: "numCores", Value: int32(16)},
						{Key: "memSizeMB", Value: int64(65536)},
						{Key: "memLimitMB", Value: int64(32768)}, // container limit lower than host RAM
					}},
				}), nil
			}
			return nil, errors.New("unexpected command")
		},
	}
	n2 := &fakeMongoClient{
		runCommandFn: func(_ string, cmd []mongoclient.KV) ([]byte, error) {
			if len(cmd) > 0 && cmd[0].Key == "hostInfo" {
				return mustBSON(t, bson.D{
					{Key: "system", Value: bson.D{
						{Key: "numCores", Value: int32(8)},
						{Key: "memSizeMB", Value: int64(65536)},
					}},
				}), nil
			}
			return nil, errors.New("unexpected command")
		},
	}
	// Third node simulates unauthorized hostInfo (e.g., restricted role / Atlas tier).
	n3 := &fakeMongoClient{
		runCommandFn: func(_ string, _ []mongoclient.KV) ([]byte, error) {
			return nil, errors.New("not authorized on admin to execute command hostInfo")
		},
	}

	nodeClients := map[string]mongoclient.Client{
		"n1": n1,
		"n2": n2,
		"n3": n3,
	}
	nodeRoles := map[string]string{
		"n1": "primary",
		"n2": "secondary",
		"n3": "secondary",
	}
	var acc capacityAccumulator
	acc.add(nodeCapacitySample{ConnectionsCurrent: 250, ConnectionsAvailable: 1200, HasConnectionsAvailable: true, WiredTigerCacheMaxBytes: 14 << 30})
	acc.add(nodeCapacitySample{ConnectionsCurrent: 400, ConnectionsAvailable: 900, HasConnectionsAvailable: true, WiredTigerCacheMaxBytes: 12 << 30})

	got := collectSourceClusterCapacity(context.Background(), nodeClients, nodeRoles, nil, acc)
	if got == nil {
		t.Fatalf("collectSourceClusterCapacity returned nil")
	}
	if got.DataNodeCount != 3 || got.SecondaryCount != 2 {
		t.Errorf("node counts = (%d, %d), want (3, 2)", got.DataNodeCount, got.SecondaryCount)
	}
	if got.HostInfoInspectedNodes != 2 {
		t.Errorf("HostInfoInspectedNodes = %d, want 2", got.HostInfoInspectedNodes)
	}
	if got.MinNodeCPUCores != 8 || got.TotalDataNodeCPUCores != 24 {
		t.Errorf("CPU = (min=%d, total=%d), want (8, 24)", got.MinNodeCPUCores, got.TotalDataNodeCPUCores)
	}
	if got.MinNodeMemoryBytes != 32768<<20 {
		t.Errorf("MinNodeMemoryBytes = %d, want %d (container memLimitMB)", got.MinNodeMemoryBytes, int64(32768)<<20)
	}
	if got.MinConnectionsAvailable != 900 || got.MaxConnectionsCurrent != 400 {
		t.Errorf("connections = (minAvail=%d, maxCur=%d), want (900, 400)", got.MinConnectionsAvailable, got.MaxConnectionsCurrent)
	}
	if got.MinWiredTigerCacheBytes != 12<<30 {
		t.Errorf("MinWiredTigerCacheBytes = %d, want %d", got.MinWiredTigerCacheBytes, int64(12)<<30)
	}

	raw, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	if strings.Contains(string(raw), "secret-prod-host") {
		t.Fatalf("hostInfo hostname leaked into SourceClusterCapacity JSON: %s", raw)
	}
}

func TestRun_CollectSourceCapacityFlagOffInvariance(t *testing.T) {
	t.Parallel()

	var hostInfoCalls atomic.Int32
	mkClient := func() mongoclient.Client {
		return &fakeMongoClient{
			listDBsFn:   func() ([]string, error) { return []string{"app"}, nil },
			listCollsFn: func(string) ([]string, error) { return []string{"orders"}, nil },
			estCountFn:  func(string, string) (int64, error) { return 10, nil },
			runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
				if len(cmd) == 0 {
					return nil, errors.New("empty cmd")
				}
				switch cmd[0].Key {
				case "buildInfo":
					return mustBSON(t, bson.D{{Key: "version", Value: "7.0.14"}}), nil
				case "hello":
					return mustBSON(t, bson.D{
						{Key: "setName", Value: "rs0"},
						{Key: "primary", Value: "rs0-0:27017"},
						{Key: "hosts", Value: bson.A{"rs0-0:27017", "rs0-1:27017"}},
						{Key: "isWritablePrimary", Value: true},
					}), nil
				case "serverStatus":
					return mustBSON(t, bson.D{
						{Key: "uptime", Value: int64(1000)},
						{Key: "connections", Value: bson.D{
							{Key: "current", Value: int64(50)},
							{Key: "available", Value: int64(2500)},
						}},
						{Key: "wiredTiger", Value: bson.D{
							{Key: "cache", Value: bson.D{
								{Key: "maximum bytes configured", Value: int64(8 << 30)},
							}},
						}},
					}), nil
				case "hostInfo":
					hostInfoCalls.Add(1)
					return mustBSON(t, bson.D{
						{Key: "system", Value: bson.D{
							{Key: "numCores", Value: int32(8)},
							{Key: "memSizeMB", Value: int64(32768)},
						}},
					}), nil
				case "listCollections":
					return mustBSON(t, bson.D{
						{Key: "cursor", Value: bson.D{
							{Key: "firstBatch", Value: bson.A{
								bson.D{{Key: "name", Value: "orders"}, {Key: "type", Value: "collection"}},
							}},
						}},
					}), nil
				default:
					return nil, errors.New("unsupported in test: " + cmd[0].Key)
				}
			},
		}
	}

	dir := t.TempDir()
	baseOpts := Options{
		URI:                 "mongodb://rs0-0:27017/?tls=true",
		Duration:            0,
		DisableDocSampling:  true,
		EnableChangeStreams: false,
		LogWriter:           io.Discard,
		ErrWriter:           io.Discard,
		Connector: func(_ context.Context, _ mongoclient.ConnectOptions) (mongoclient.Client, error) {
			return mkClient(), nil
		},
	}

	// 1. Flag off: zero hostInfo calls, callback not invoked.
	var gotOffCap *recommend.SourceClusterCapacity
	offOpts := baseOpts
	offOpts.OutputPath = filepath.Join(dir, "off.json")
	offOpts.OnSourceCapacity = func(sc *recommend.SourceClusterCapacity) {
		gotOffCap = sc
	}
	if _, err := Run(context.Background(), offOpts); err != nil {
		t.Fatalf("Run(flag-off): %v", err)
	}
	if hostInfoCalls.Load() != 0 {
		t.Fatalf("flag-off made %d hostInfo calls, want 0", hostInfoCalls.Load())
	}
	if gotOffCap != nil {
		t.Fatalf("flag-off delivered SourceCapacity: %+v", gotOffCap)
	}

	// 2. Flag on: hostInfo runs and delivers SourceCapacity strictly in memory,
	// while mongo-capture/1.0 JSON output stays 100% free of capacity fields.
	var gotOnCap *recommend.SourceClusterCapacity
	onOpts := baseOpts
	onOpts.CollectSourceCapacity = true
	onOpts.OutputPath = filepath.Join(dir, "on.json")
	onOpts.OnSourceCapacity = func(sc *recommend.SourceClusterCapacity) {
		gotOnCap = sc
	}
	if _, err := Run(context.Background(), onOpts); err != nil {
		t.Fatalf("Run(flag-on): %v", err)
	}
	if hostInfoCalls.Load() == 0 {
		t.Fatalf("flag-on made 0 hostInfo calls, want > 0")
	}
	if gotOnCap == nil {
		t.Fatalf("flag-on did not deliver SourceCapacity via OnSourceCapacity callback")
	}
	if gotOnCap.MinNodeCPUCores != 8 || gotOnCap.MinConnectionsAvailable != 2500 {
		t.Fatalf("flag-on unexpected SourceCapacity: %+v", gotOnCap)
	}

	rawCapture, err := os.ReadFile(onOpts.OutputPath)
	if err != nil {
		t.Fatalf("read capture file: %v", err)
	}
	for _, forbidden := range []string{
		"source_capacity_collected",
		"source_capacity",
		"connections_current",
		"connections_available",
		"wiredtiger_cache_max_bytes",
		"mem_resident_bytes",
	} {
		if strings.Contains(string(rawCapture), forbidden) {
			t.Errorf("mongo-capture/1.0 JSON must not contain %q:\n%s", forbidden, string(rawCapture))
		}
	}
}

func TestSampleServerStatus_PreservesZeroAvailableConnectionsAndReadTickets(t *testing.T) {
	t.Parallel()

	rawSS := mustBSON(t, bson.D{
		{Key: "uptime", Value: int64(3600)},
		{Key: "connections", Value: bson.D{
			{Key: "current", Value: int64(5000)},
			{Key: "available", Value: int64(0)},
		}},
		{Key: "wiredTiger", Value: bson.D{
			{Key: "cache", Value: bson.D{
				{Key: "maximum bytes configured", Value: int64(16 << 30)},
			}},
			{Key: "concurrentTransactions", Value: bson.D{
				{Key: "read", Value: bson.D{
					{Key: "available", Value: int64(0)},
				}},
			}},
		}},
	})
	fc := &fakeMongoClient{
		runCommandFn: func(_ string, cmd []mongoclient.KV) ([]byte, error) {
			if len(cmd) > 0 && cmd[0].Key == "serverStatus" {
				return rawSS, nil
			}
			return nil, errors.New("unexpected command")
		},
	}

	_, capSample, err := sampleServerStatusWithOptions(context.Background(), fc, "node-sat", "primary", true)
	if err != nil {
		t.Fatalf("sampleServerStatusWithOptions: %v", err)
	}
	if capSample == nil || !capSample.HasConnectionsAvailable || capSample.ConnectionsAvailable != 0 {
		t.Fatalf("expected HasConnectionsAvailable=true, ConnectionsAvailable=0; got %+v", capSample)
	}
	if !capSample.HasReadTicketsAvailable || capSample.ReadTicketsAvailable != 0 {
		t.Fatalf("expected HasReadTicketsAvailable=true, ReadTicketsAvailable=0; got %+v", capSample)
	}

	var acc capacityAccumulator
	acc.add(nodeCapacitySample{ConnectionsAvailable: 200, HasConnectionsAvailable: true, ReadTicketsAvailable: 64, HasReadTicketsAvailable: true})
	acc.add(*capSample)
	got := collectSourceClusterCapacity(context.Background(), nil, nil, nil, acc)
	if got == nil || !got.HasConnectionsAvailable || got.MinConnectionsAvailable != 0 || !got.HasReadTicketsAvailable || got.MinReadTicketsAvailable != 0 {
		t.Fatalf("expected aggregated saturation zeros preserved, got %+v", got)
	}
}

func TestCaptureSession_CollectSourceCapacitySucceedsAfterSignalCancel(t *testing.T) {
	t.Parallel()

	var gotCap *recommend.SourceClusterCapacity
	s, err := newCaptureSession(Options{
		URI:                   "mongodb://rs0-0:27017/?tls=true",
		CollectSourceCapacity: true,
		OnSourceCapacity: func(sc *recommend.SourceClusterCapacity) {
			gotCap = sc
		},
		LogWriter: io.Discard,
		ErrWriter: io.Discard,
	})
	if err != nil {
		t.Fatalf("newCaptureSession: %v", err)
	}
	fc := &fakeMongoClient{
		runCommandFn: func(_ string, cmd []mongoclient.KV) ([]byte, error) {
			if len(cmd) > 0 && cmd[0].Key == "hostInfo" {
				return mustBSON(t, bson.D{
					{Key: "system", Value: bson.D{
						{Key: "numCores", Value: int32(16)},
						{Key: "memSizeMB", Value: int64(32768)},
					}},
				}), nil
			}
			return nil, errors.New("unexpected command")
		},
	}
	s.client = fc
	s.nodeClients = map[string]mongoclient.Client{"n1": fc}
	s.nodeRoles = map[string]string{"n1": "primary"}
	s.collectSourceCapacity()
	if gotCap == nil || gotCap.MinNodeCPUCores != 16 || gotCap.HostInfoInspectedNodes != 1 {
		t.Fatalf("collectSourceCapacity after early stop = %+v, want MinNodeCPUCores=16", gotCap)
	}
}
