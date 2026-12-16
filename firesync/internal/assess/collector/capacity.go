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
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/mongoclient"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/recommend"
)

const hostInfoRPCTimeout = 3 * time.Second

// nodeCapacitySample holds strictly in-memory serverStatus capacity headroom parsed
// when --recommend-config is enabled. It is never persisted to mongo-capture/1.0 files.
type nodeCapacitySample struct {
	ConnectionsCurrent      int64
	ConnectionsAvailable    int64
	WiredTigerCacheMaxBytes int64
}

// collectSourceClusterCapacity aggregates strictly numeric, zero-PII source MongoDB
// capacity signals across reachable nodes when --recommend-config is enabled.
// It consumes connection and WiredTiger cache headroom already parsed in memory from
// serverStatus and performs one best-effort admin.hostInfo RPC per reachable data-bearing
// node (silently degrading when unauthorized, such as on Atlas Shared tiers).
func collectSourceClusterCapacity(
	ctx context.Context,
	nodeClients map[string]mongoclient.Client,
	nodeRoles map[string]string,
	fallbackClient mongoclient.Client,
	samples []nodeCapacitySample,
) *recommend.SourceClusterCapacity {
	ns := newNodeSet(nodeClients, nodeRoles, nil)
	dataClients, _ := ns.dataBearing()

	out := &recommend.SourceClusterCapacity{}
	for _, e := range ns.entries {
		if e.role.isDataBearing() {
			out.DataNodeCount++
			if e.role.isSecondary() {
				out.SecondaryCount++
			}
		}
	}

	// Best-effort hostInfo per reachable data-bearing node (falling back to router/base client).
	probeClients := dataClients
	if len(probeClients) == 0 {
		probeClients, _ = ns.routers()
	}
	if len(probeClients) == 0 && fallbackClient != nil {
		probeClients = []mongoclient.Client{fallbackClient}
	}

	for _, c := range probeClients {
		if ctx.Err() != nil {
			break
		}
		cores, memBytes, ok := queryNodeHostInfo(ctx, c)
		if !ok {
			continue
		}
		out.HostInfoInspectedNodes++
		if cores > 0 {
			if out.MinNodeCPUCores == 0 || cores < out.MinNodeCPUCores {
				out.MinNodeCPUCores = cores
			}
			out.TotalDataNodeCPUCores += cores
		}
		if memBytes > 0 {
			if out.MinNodeMemoryBytes == 0 || memBytes < out.MinNodeMemoryBytes {
				out.MinNodeMemoryBytes = memBytes
			}
		}
	}

	// Aggregate serverStatus connection and WiredTiger cache headroom collected in memory.
	for _, snap := range samples {
		if snap.ConnectionsAvailable > 0 {
			if out.MinConnectionsAvailable == 0 || snap.ConnectionsAvailable < out.MinConnectionsAvailable {
				out.MinConnectionsAvailable = snap.ConnectionsAvailable
			}
		}
		if snap.ConnectionsCurrent > out.MaxConnectionsCurrent {
			out.MaxConnectionsCurrent = snap.ConnectionsCurrent
		}
		if snap.WiredTigerCacheMaxBytes > 0 {
			if out.MinWiredTigerCacheBytes == 0 || snap.WiredTigerCacheMaxBytes < out.MinWiredTigerCacheBytes {
				out.MinWiredTigerCacheBytes = snap.WiredTigerCacheMaxBytes
			}
		}
	}

	if out.DataNodeCount == 0 && out.HostInfoInspectedNodes == 0 &&
		out.MinConnectionsAvailable == 0 && out.MaxConnectionsCurrent == 0 &&
		out.MinWiredTigerCacheBytes == 0 {
		return nil
	}
	return out
}

func queryNodeHostInfo(ctx context.Context, client mongoclient.Client) (numCores int, memBytes int64, ok bool) {
	if client == nil {
		return 0, 0, false
	}
	hctx, cancel := context.WithTimeout(ctx, hostInfoRPCTimeout)
	defer cancel()

	raw, err := client.RunCommandRaw(hctx, "admin", []mongoclient.KV{{Key: "hostInfo", Value: 1}})
	if err != nil {
		return 0, 0, false
	}
	var resp struct {
		System struct {
			NumCores   int   `bson:"numCores,truncate"`
			MemSizeMB  int64 `bson:"memSizeMB,truncate"`
			MemLimitMB int64 `bson:"memLimitMB,truncate"`
		} `bson:"system"`
	}
	if err := bson.Unmarshal(raw, &resp); err != nil {
		return 0, 0, false
	}
	memMB := resp.System.MemSizeMB
	if resp.System.MemLimitMB > 0 && (memMB <= 0 || resp.System.MemLimitMB < memMB) {
		memMB = resp.System.MemLimitMB
	}
	if resp.System.NumCores <= 0 && memMB <= 0 {
		return 0, 0, false
	}
	return resp.System.NumCores, memMB * 1024 * 1024, true
}
