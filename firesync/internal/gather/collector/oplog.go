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
	"fmt"
	"sort"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/mongoclient"
)

type oplogClientGroup struct {
	shardKey string
	clients  []mongoclient.Client
}

// collectOplogWindowSeconds measures the local.oplog.rs time window (newest minus oldest entry ts,
// in seconds) on replica sets and sharded clusters. It prefers secondaries over primaries to shield
// production primaries, queries one reachable member per shard on sharded clusters (returning the
// minimum observed window across shards), and emits warnings when shard access is missing or partial.
// Returns (0, "") on standalone deployments and degrades gracefully if local.oplog.rs is restricted.
func collectOplogWindowSeconds(
	ctx context.Context,
	topologyType string,
	baseClient mongoclient.Client,
	nodeClients map[string]mongoclient.Client,
	nodeRoles map[string]string,
	nodeShards map[string]string,
) (int64, string) {
	topo := strings.ToLower(strings.TrimSpace(topologyType))
	if topo == "standalone" {
		return 0, ""
	}

	groups := selectOplogClientGroups(topo, nodeClients, nodeRoles, nodeShards, baseClient)
	if len(groups) == 0 {
		if topo == "sharded" {
			return 0, "Could not inspect local.oplog.rs retention window on sharded cluster (direct shard member connections were unavailable; continuing without oplog_window_seconds)."
		}
		return 0, ""
	}

	var (
		minWindow    int64
		haveValid    bool
		failedGroups int
		lastErr      error
	)
	for _, grp := range groups {
		var (
			grpWin   int64
			grpValid bool
			grpErr   error
		)
		for _, c := range grp.clients {
			win, err := queryNodeOplogWindowSeconds(ctx, c)
			if err != nil {
				grpErr = err
				continue
			}
			if win > 0 {
				grpWin = win
				grpValid = true
				break
			}
		}
		if grpValid {
			if !haveValid || grpWin < minWindow {
				minWindow = grpWin
				haveValid = true
			}
			if topo != "sharded" {
				break
			}
		} else if grpErr != nil {
			failedGroups++
			lastErr = grpErr
		}
	}

	if haveValid {
		if topo == "sharded" && failedGroups > 0 {
			return minWindow, fmt.Sprintf("Could not inspect local.oplog.rs on %d of %d reachable shard(s); oplog_window_seconds reflects only inspected shards: %v", failedGroups, len(groups), lastErr)
		}
		return minWindow, ""
	}
	if lastErr != nil {
		return 0, fmt.Sprintf("Could not inspect local.oplog.rs retention window (continuing without oplog_window_seconds): %v", lastErr)
	}
	return 0, ""
}

// selectOplogClientGroups builds deterministic, secondary-first candidate groups for local.oplog.rs
// inspection. On sharded clusters, data-bearing nodes are grouped by ShardID so each shard is
// queried once (preferring a secondary, falling back to the shard primary).
func selectOplogClientGroups(
	topo string,
	nodeClients map[string]mongoclient.Client,
	nodeRoles map[string]string,
	nodeShards map[string]string,
	fallback mongoclient.Client,
) []oplogClientGroup {
	ids := make([]string, 0, len(nodeClients))
	for id, c := range nodeClients {
		if c == nil {
			continue
		}
		ids = append(ids, id)
	}
	sort.Strings(ids)

	if topo == "sharded" {
		type shardBucket struct {
			secondaries []mongoclient.Client
			primaries   []mongoclient.Client
		}
		buckets := make(map[string]*shardBucket)
		var shardKeys []string
		for _, id := range ids {
			role := strings.ToLower(strings.TrimSpace(nodeRoles[id]))
			if role == "arbiter" || role == "mongos" {
				continue
			}
			sk := ""
			if nodeShards != nil {
				sk = strings.TrimSpace(nodeShards[id])
			}
			if sk == "" {
				sk = id
			}
			b, exists := buckets[sk]
			if !exists {
				b = &shardBucket{}
				buckets[sk] = b
				shardKeys = append(shardKeys, sk)
			}
			if role == "primary" || role == "shard-primary" {
				b.primaries = append(b.primaries, nodeClients[id])
			} else {
				b.secondaries = append(b.secondaries, nodeClients[id])
			}
		}
		sort.Strings(shardKeys)
		out := make([]oplogClientGroup, 0, len(shardKeys))
		for _, sk := range shardKeys {
			b := buckets[sk]
			clients := make([]mongoclient.Client, 0, len(b.secondaries)+len(b.primaries))
			clients = append(clients, b.secondaries...)
			clients = append(clients, b.primaries...)
			out = append(out, oplogClientGroup{shardKey: sk, clients: clients})
		}
		return out
	}

	var secondaries, primaries []mongoclient.Client
	for _, id := range ids {
		role := strings.ToLower(strings.TrimSpace(nodeRoles[id]))
		switch role {
		case "arbiter", "mongos":
			continue
		case "primary", "shard-primary":
			primaries = append(primaries, nodeClients[id])
		default:
			secondaries = append(secondaries, nodeClients[id])
		}
	}
	clients := make([]mongoclient.Client, 0, len(secondaries)+len(primaries)+1)
	// Shield primaries: try replica-set secondaries first before falling back to primaries.
	clients = append(clients, secondaries...)
	clients = append(clients, primaries...)
	if len(clients) == 0 && fallback != nil {
		clients = append(clients, fallback)
	}
	if len(clients) == 0 {
		return nil
	}
	return []oplogClientGroup{{shardKey: "replicaset", clients: clients}}
}

func queryNodeOplogWindowSeconds(ctx context.Context, client mongoclient.Client) (int64, error) {
	firstTS, err := queryOplogBoundaryTimestamp(ctx, client, false)
	if err != nil {
		return 0, err
	}
	lastTS, err := queryOplogBoundaryTimestamp(ctx, client, true)
	if err != nil {
		return 0, err
	}
	if firstTS == 0 || lastTS == 0 || lastTS < firstTS {
		return 0, nil
	}
	return lastTS - firstTS, nil
}

func queryOplogBoundaryTimestamp(ctx context.Context, client mongoclient.Client, newest bool) (int64, error) {
	qctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	dir := 1
	if newest {
		dir = -1
	}

	// Prefer the find command with {ts: 1} projection and singleBatch: true so only the
	// 12-byte BSON timestamp crosses the wire and the server closes the cursor immediately.
	raw, err := client.RunCommandRaw(qctx, "local", []mongoclient.KV{
		{Key: "find", Value: "oplog.rs"},
		{Key: "projection", Value: []mongoclient.KV{{Key: "ts", Value: 1}}},
		{Key: "sort", Value: []mongoclient.KV{{Key: "$natural", Value: dir}}},
		{Key: "limit", Value: 1},
		{Key: "singleBatch", Value: true},
	})
	if err == nil && len(raw) > 0 {
		var resp struct {
			Cursor struct {
				FirstBatch []struct {
					TS bson.Timestamp `bson:"ts"`
				} `bson:"firstBatch"`
			} `bson:"cursor"`
		}
		if uerr := bson.Unmarshal(raw, &resp); uerr == nil {
			if len(resp.Cursor.FirstBatch) == 0 {
				return 0, nil
			}
			return int64(resp.Cursor.FirstBatch[0].TS.T), nil
		}
	}

	// Fallback for legacy MongoDB 2.6/3.0 servers (pre-3.2 find command) using FindRaw.
	docs, ferr := client.FindRaw(qctx, "local", "oplog.rs", "$natural", newest, 1)
	if ferr != nil {
		if err != nil {
			return 0, fmt.Errorf("find oplog.rs: %v; legacy FindRaw fallback: %w", err, ferr)
		}
		return 0, ferr
	}
	if len(docs) == 0 {
		return 0, nil
	}
	var entry struct {
		TS bson.Timestamp `bson:"ts"`
	}
	if uerr := bson.Unmarshal(docs[0], &entry); uerr != nil {
		return 0, uerr
	}
	return int64(entry.TS.T), nil
}
