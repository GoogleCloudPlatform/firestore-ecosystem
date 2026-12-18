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

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/mongoclient"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

func sampleServerStatus(ctx context.Context, client mongoclient.Client, nodeID, role string) (schema.NodeCounterSnapshot, error) {
	snap, _, err := sampleServerStatusWithOptions(ctx, client, nodeID, role, false)
	return snap, err
}

func sampleServerStatusWithOptions(ctx context.Context, client mongoclient.Client, nodeID, role string, collectCapacity bool) (schema.NodeCounterSnapshot, *nodeCapacitySample, error) {
	sctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()

	var ss struct {
		Uptime int64 `bson:"uptime,truncate"`
		Repl   *struct {
			SetName        string `bson:"setName"`
			IsWritablePrim bool   `bson:"isWritablePrimary"`
			LegacyIsMaster bool   `bson:"ismaster"`
			Secondary      bool   `bson:"secondary"`
		} `bson:"repl"`
		Connections struct {
			Current   int64  `bson:"current,truncate"`
			Available *int64 `bson:"available,truncate"`
		} `bson:"connections"`
		WiredTiger *struct {
			Cache struct {
				MaxBytesConfigured  int64 `bson:"maximum bytes configured,truncate"`
				BytesCurrentlyIn    int64 `bson:"bytes currently in the cache,truncate"`
				TrackedDirtyBytesIn int64 `bson:"tracked dirty bytes in the cache,truncate"`
			} `bson:"cache"`
			ConcurrentTransactions struct {
				Read struct {
					Available *int64 `bson:"available,truncate"`
				} `bson:"read"`
			} `bson:"concurrentTransactions"`
		} `bson:"wiredTiger"`
		Opcounters struct {
			Insert  int64 `bson:"insert,truncate"`
			Query   int64 `bson:"query,truncate"`
			Update  int64 `bson:"update,truncate"`
			Delete  int64 `bson:"delete,truncate"`
			GetMore int64 `bson:"getmore,truncate"`
			Command int64 `bson:"command,truncate"`
		} `bson:"opcounters"`
		Metrics struct {
			Document struct {
				Inserted int64 `bson:"inserted,truncate"`
				Updated  int64 `bson:"updated,truncate"`
				Deleted  int64 `bson:"deleted,truncate"`
				Returned int64 `bson:"returned,truncate"`
			} `bson:"document"`
			QueryExecutor struct {
				Scanned        int64 `bson:"scanned,truncate"`
				ScannedObjects int64 `bson:"scannedObjects,truncate"`
			} `bson:"queryExecutor"`
			TTL struct {
				DeletedDocuments int64 `bson:"deletedDocuments,truncate"`
			} `bson:"ttl"`
		} `bson:"metrics"`
		Network struct {
			BytesOut int64 `bson:"bytesOut,truncate"`
		} `bson:"network"`
		MirroredReads struct {
			ProcessedAsSecondary int64 `bson:"processedAsSecondary,truncate"`
		} `bson:"mirroredReads"`
	}

	raw, err := client.RunCommandRaw(sctx, "admin", []mongoclient.KV{
		{Key: "serverStatus", Value: 1},
		{Key: "mirroredReads", Value: 1},
	})
	if err != nil {
		raw, err = client.RunCommandRaw(sctx, "admin", []mongoclient.KV{{Key: "serverStatus", Value: 1}})
		if err != nil {
			return schema.NodeCounterSnapshot{}, nil, err
		}
	}
	if err := bson.Unmarshal(raw, &ss); err != nil {
		return schema.NodeCounterSnapshot{}, nil, err
	}

	// Subtract MongoDB 4.4+ internal secondary mirrored reads (cache-warming traffic mirrored
	// from primary to secondaries) so they do not inflate application query counters.
	opQuery := ss.Opcounters.Query
	if ss.MirroredReads.ProcessedAsSecondary > 0 {
		if opQuery >= ss.MirroredReads.ProcessedAsSecondary {
			opQuery -= ss.MirroredReads.ProcessedAsSecondary
		} else {
			opQuery = 0
		}
	}

	// Dynamically refresh replica-set / shard primary vs secondary role across failovers.
	liveRole := role
	if ss.Repl != nil && ss.Repl.SetName != "" {
		isPrim := ss.Repl.IsWritablePrim || ss.Repl.LegacyIsMaster
		if strings.HasPrefix(role, "shard-") {
			if isPrim {
				liveRole = "shard-primary"
			} else if ss.Repl.Secondary {
				liveRole = "shard-secondary"
			}
		} else if role == "primary" || role == "secondary" || role == "uri-endpoint" {
			if isPrim {
				liveRole = "primary"
			} else if ss.Repl.Secondary {
				liveRole = "secondary"
			}
		}
	}

	snap := schema.NodeCounterSnapshot{
		Timestamp:           time.Now().UTC(),
		NodeID:              nodeID,
		Role:                liveRole,
		UptimeSeconds:       ss.Uptime,
		OpInsert:            ss.Opcounters.Insert,
		OpQuery:             opQuery,
		OpUpdate:            ss.Opcounters.Update,
		OpDelete:            ss.Opcounters.Delete,
		OpGetMore:           ss.Opcounters.GetMore,
		OpCommand:           ss.Opcounters.Command,
		DocInserted:         ss.Metrics.Document.Inserted,
		DocUpdated:          ss.Metrics.Document.Updated,
		DocDeleted:          ss.Metrics.Document.Deleted,
		DocReturned:         ss.Metrics.Document.Returned,
		KeysExamined:        ss.Metrics.QueryExecutor.Scanned,
		DocsExamined:        ss.Metrics.QueryExecutor.ScannedObjects,
		TTLDeletedDocuments: ss.Metrics.TTL.DeletedDocuments,
		NetworkBytesOut:     ss.Network.BytesOut,
	}
	var capSample *nodeCapacitySample
	if collectCapacity {
		s := nodeCapacitySample{}
		if ss.Connections.Current > 0 {
			s.ConnectionsCurrent = ss.Connections.Current
		}
		if ss.Connections.Available != nil {
			s.HasConnectionsAvailable = true
			s.ConnectionsAvailable = max(int64(0), *ss.Connections.Available)
		}
		if ss.WiredTiger != nil {
			if ss.WiredTiger.Cache.MaxBytesConfigured > 0 {
				s.WiredTigerCacheMaxBytes = ss.WiredTiger.Cache.MaxBytesConfigured
			}
			if ss.WiredTiger.Cache.BytesCurrentlyIn > 0 {
				s.WiredTigerCacheUsedBytes = ss.WiredTiger.Cache.BytesCurrentlyIn
			}
			if ss.WiredTiger.Cache.TrackedDirtyBytesIn > 0 {
				s.WiredTigerCacheDirtyBytes = ss.WiredTiger.Cache.TrackedDirtyBytesIn
			}
			if ss.WiredTiger.ConcurrentTransactions.Read.Available != nil {
				s.HasReadTicketsAvailable = true
				s.ReadTicketsAvailable = max(int64(0), *ss.WiredTiger.ConcurrentTransactions.Read.Available)
			}
		}
		if s.ConnectionsCurrent > 0 || s.HasConnectionsAvailable || s.WiredTigerCacheMaxBytes > 0 || s.HasReadTicketsAvailable {
			capSample = &s
		}
	}
	return snap, capSample, nil
}

type topCollCounts struct {
	queries   int64
	readLock  int64
	getmore   int64
	commands  int64
	inserts   int64
	updates   int64
	removes   int64
	writeOps  int64
	writeLock int64
}

type topNodeKey struct {
	nodeID string
	ns     string
}

type collLatencyCounts struct {
	reads  int64
	writes int64
}

const maxCollLatencyStatsCollections = 200

func sampleTopStats(ctx context.Context, nodeClients map[string]mongoclient.Client, redactor *anonymize.Redactor) map[topNodeKey]topCollCounts {
	out := make(map[topNodeKey]topCollCounts)
	for nodeID, nc := range nodeClients {
		tctx, cancel := context.WithTimeout(ctx, 4*time.Second)
		raw, err := nc.RunCommandRaw(tctx, "admin", []mongoclient.KV{{Key: "top", Value: 1}})
		cancel()
		if err != nil {
			continue
		}
		// Decode totals dynamically as bson.Raw because real MongoDB servers embed non-document
		// metadata entries such as {"note": "all times in microseconds"} alongside namespace maps.
		var envelope struct {
			Totals bson.Raw `bson:"totals"`
		}
		if bson.Unmarshal(raw, &envelope) != nil || len(envelope.Totals) == 0 {
			continue
		}
		elems, eerr := envelope.Totals.Elements()
		if eerr != nil {
			continue
		}
		for _, elem := range elems {
			ns := elem.Key()
			val := elem.Value()
			if val.Type != bson.TypeEmbeddedDocument {
				continue
			}
			if ns == "" || isAdminOrInternalNamespace(ns) {
				continue
			}
			var counts struct {
				ReadLock struct {
					Count int64 `bson:"count,truncate"`
				} `bson:"readLock"`
				WriteLock struct {
					Count int64 `bson:"count,truncate"`
				} `bson:"writeLock"`
				Queries struct {
					Count int64 `bson:"count,truncate"`
				} `bson:"queries"`
				GetMore struct {
					Count int64 `bson:"count,truncate"`
				} `bson:"getmore"`
				Commands struct {
					Count int64 `bson:"count,truncate"`
				} `bson:"commands"`
				Insert struct {
					Count int64 `bson:"count,truncate"`
				} `bson:"insert"`
				Update struct {
					Count int64 `bson:"count,truncate"`
				} `bson:"update"`
				Remove struct {
					Count int64 `bson:"count,truncate"`
				} `bson:"remove"`
			}
			if bson.Unmarshal(val.Document(), &counts) != nil {
				continue
			}
			redNS := redactor.Namespace(ns)
			key := topNodeKey{nodeID: nodeID, ns: redNS}
			cur := out[key]
			cur.queries += counts.Queries.Count
			cur.readLock += counts.ReadLock.Count
			cur.getmore += counts.GetMore.Count
			cur.commands += counts.Commands.Count
			cur.inserts += counts.Insert.Count
			cur.updates += counts.Update.Count
			cur.removes += counts.Remove.Count
			cur.writeOps += counts.Insert.Count + counts.Update.Count + counts.Remove.Count
			cur.writeLock += counts.WriteLock.Count
			out[key] = cur
		}
	}
	return out
}

func isSecondaryRole(role string) bool {
	return parseNodeRole(role).isSecondary()
}

func lookupNodeRole(nodeRoles map[string]string, nodeID string) string {
	if role, ok := nodeRoles[nodeID]; ok {
		return role
	}
	if pipe := strings.IndexByte(nodeID, '|'); pipe > 0 {
		return nodeRoles[nodeID[:pipe]]
	}
	return ""
}

// sampleCollLatencyStatsAcrossClients snapshots per-collection latencyStats per direct
// data-bearing node when available (avoiding secondaryPreferred host switches between start
// and end samples and avoiding mongos+shard double-counting), falling back to mongos or the
// pooled client when no direct shard/replica-set data nodes are connected.
func sampleCollLatencyStatsAcrossClients(ctx context.Context, nodeClients map[string]mongoclient.Client, nodeRoles map[string]string, fallbackClient mongoclient.Client, colls []schema.CollectionCapture, rawToRedactedNS map[string]string) map[topNodeKey]collLatencyCounts {
	ns := newNodeSet(nodeClients, nodeRoles, nil)
	_, directIDs := ns.dataBearing()
	if len(directIDs) == 0 {
		_, directIDs = ns.routers()
	}
	if len(directIDs) == 0 {
		return sampleCollLatencyStats(ctx, fallbackClient, colls, rawToRedactedNS)
	}
	if len(directIDs) == 1 && nodeClients[directIDs[0]] == fallbackClient {
		return sampleCollLatencyStats(ctx, fallbackClient, colls, rawToRedactedNS)
	}
	out := make(map[topNodeKey]collLatencyCounts)
	for _, nodeID := range directIDs {
		if ctx.Err() != nil {
			break
		}
		nodeStats := sampleCollLatencyStats(ctx, nodeClients[nodeID], colls, rawToRedactedNS)
		// Group single-host direct mongod results under nodeID so role filtering matches nodeRoles[nodeID];
		// preserve per-shard host keys when querying a mongos returning multiple shard hosts.
		distinctHosts := make(map[string]bool)
		for k := range nodeStats {
			distinctHosts[k.nodeID] = true
		}
		for k, v := range nodeStats {
			targetNode := nodeID
			if len(distinctHosts) > 1 {
				targetNode = nodeID + "|" + k.nodeID
			}
			key := topNodeKey{nodeID: targetNode, ns: k.ns}
			cur := out[key]
			cur.reads += v.reads
			cur.writes += v.writes
			out[key] = cur
		}
	}
	return out
}

// sampleCollLatencyStats snapshots per-collection cumulative read/write operation counts via
// $collStats: { latencyStats: {} }. Used as a fallback when adminCommand({ top: 1 }) is
// unavailable (for example, Atlas Shared tiers or mongos-only connections).
func sampleCollLatencyStats(ctx context.Context, client mongoclient.Client, colls []schema.CollectionCapture, rawToRedactedNS map[string]string) map[topNodeKey]collLatencyCounts {
	out := make(map[topNodeKey]collLatencyCounts)
	if client == nil || len(rawToRedactedNS) == 0 {
		return out
	}
	viewNS := make(map[string]bool)
	for _, c := range colls {
		if strings.EqualFold(c.CollectionType, "view") {
			viewNS[c.Database+"."+c.Collection] = true
		}
	}
	rawKeys := make([]string, 0, len(rawToRedactedNS))
	for rawNS, redNS := range rawToRedactedNS {
		if !viewNS[redNS] {
			rawKeys = append(rawKeys, rawNS)
		}
	}
	if len(rawKeys) == 0 || len(rawKeys) > maxCollLatencyStatsCollections {
		return out
	}
	sort.Strings(rawKeys)
	pipe := [][]mongoclient.KV{
		{{Key: "$collStats", Value: []mongoclient.KV{
			{Key: "latencyStats", Value: []mongoclient.KV{}},
		}}},
	}
	for _, rawNS := range rawKeys {
		if ctx.Err() != nil {
			break
		}
		parts := strings.SplitN(rawNS, ".", 2)
		if len(parts) != 2 {
			continue
		}
		cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		docs, err := client.AggregateRaw(cctx, parts[0], parts[1], pipe)
		cancel()
		if err != nil {
			lower := strings.ToLower(err.Error())
			if len(out) == 0 && (strings.Contains(lower, "unauthorized") ||
				strings.Contains(lower, "not authorized") ||
				strings.Contains(lower, "unrecognized pipeline stage")) {
				return out
			}
			continue
		}
		redNS := rawToRedactedNS[rawNS]
		for idx, rawDoc := range docs {
			var doc struct {
				Host         string `bson:"host"`
				LatencyStats *struct {
					Reads struct {
						Ops int64 `bson:"ops,truncate"`
					} `bson:"reads"`
					Writes struct {
						Ops int64 `bson:"ops,truncate"`
					} `bson:"writes"`
				} `bson:"latencyStats"`
			}
			if bson.Unmarshal(rawDoc, &doc) != nil || doc.LatencyStats == nil {
				continue
			}
			hostKey := doc.Host
			if hostKey == "" {
				hostKey = fmt.Sprintf("shard-%d", idx)
			}
			key := topNodeKey{nodeID: hostKey, ns: redNS}
			cur := out[key]
			cur.reads += doc.LatencyStats.Reads.Ops
			cur.writes += doc.LatencyStats.Writes.Ops
			out[key] = cur
		}
	}
	return out
}

func sampleCollLatencyStatsAcrossClientsWithWarn(ctx context.Context, nodeClients map[string]mongoclient.Client, nodeRoles map[string]string, fallback mongoclient.Client, colls []schema.CollectionCapture, rawToRedactedNS map[string]string) (map[topNodeKey]collLatencyCounts, string) {
	nonViews := 0
	viewNS := make(map[string]bool)
	for _, c := range colls {
		if strings.EqualFold(c.CollectionType, "view") {
			viewNS[c.Database+"."+c.Collection] = true
		}
	}
	for _, redNS := range rawToRedactedNS {
		if !viewNS[redNS] {
			nonViews++
		}
	}
	if nonViews > maxCollLatencyStatsCollections {
		return make(map[topNodeKey]collLatencyCounts), fmt.Sprintf("Skipped per-collection $collStats.latencyStats fallback across %d collections (exceeds cap of %d).", nonViews, maxCollLatencyStatsCollections)
	}
	return sampleCollLatencyStatsAcrossClients(ctx, nodeClients, nodeRoles, fallback, colls, rawToRedactedNS), ""
}

func applyPerCollectionActivityWithMode(colls []schema.CollectionCapture, topStart, topEnd map[topNodeKey]topCollCounts, nodeRoles map[string]string, latencyStart, latencyEnd map[topNodeKey]collLatencyCounts, qp schema.QueryProfileCapture, bursts []schema.ChangeStreamBurst, useAbsoluteTop bool) {
	applyPerCollectionActivityWithShards(colls, topStart, topEnd, nodeRoles, nil, latencyStart, latencyEnd, qp, bursts, useAbsoluteTop, useAbsoluteTop && len(latencyEnd) == 0)
}

func applyPerCollectionActivityWithShards(colls []schema.CollectionCapture, topStart, topEnd map[topNodeKey]topCollCounts, nodeRoles map[string]string, nodeShards map[string]string, latencyStart, latencyEnd map[topNodeKey]collLatencyCounts, qp schema.QueryProfileCapture, bursts []schema.ChangeStreamBurst, useAbsoluteTop bool, useAbsoluteLatency bool) {
	topReadDelta := make(map[string]int64)
	topWriteDelta := make(map[string]int64)
	topInsertDelta := make(map[string]int64)
	topUpdateDelta := make(map[string]int64)
	topDeleteDelta := make(map[string]int64)
	shardTopByNS := make(map[string]map[string]schema.ShardCollectionShare)
	addShardOp := func(dst map[string]map[string]schema.ShardCollectionShare, ns, shardID string, fn func(*schema.ShardCollectionShare)) {
		if shardID == "" {
			return
		}
		perShard := dst[ns]
		if perShard == nil {
			perShard = make(map[string]schema.ShardCollectionShare)
			dst[ns] = perShard
		}
		sh := perShard[shardID]
		fn(&sh)
		perShard[shardID] = sh
	}
	var hasTopReads, hasTopWrites, hasTopVerbSplit bool
	hasNonSecondary := false
	for _, role := range nodeRoles {
		if !isSecondaryRole(role) {
			hasNonSecondary = true
			break
		}
	}
	topSource := topEnd
	if useAbsoluteTop && len(topStart) > 0 {
		topSource = topStart
	}
	for key, endC := range topSource {
		var startC topCollCounts
		if !useAbsoluteTop {
			startC = topStart[key]
		}
		var dq, drl, dgm, dcmd int64
		if endC.queries >= startC.queries {
			dq = endC.queries - startC.queries
		}
		if endC.readLock >= startC.readLock {
			drl = endC.readLock - startC.readLock
		}
		if endC.getmore >= startC.getmore {
			dgm = endC.getmore - startC.getmore
		}
		if endC.commands >= startC.commands {
			dcmd = endC.commands - startC.commands
		}
		// MongoDB 4.4+/8.0 OP_MSG find/aggregate/count commands increment readLock.count and
		// commands.count rather than legacy queries.count, while getMore increments both
		// readLock.count and getmore.count.
		rlReads := drl - dgm
		if rlReads <= 0 && drl > 0 {
			rlReads = drl
		}
		dr := dq
		if rlReads > dr {
			dr = rlReads
		}
		if dr == 0 && dcmd > 0 {
			dr = dcmd
		}
		shardID := lookupNodeRole(nodeShards, key.nodeID)
		if dr > 0 {
			topReadDelta[key.ns] += dr
			hasTopReads = true
			addShardOp(shardTopByNS, key.ns, shardID, func(sh *schema.ShardCollectionShare) {
				sh.ObservedReadOps += dr
			})
		}

		if hasNonSecondary && isSecondaryRole(lookupNodeRole(nodeRoles, key.nodeID)) {
			continue
		}
		var dw, dwl, di, du, dd int64
		if endC.inserts >= startC.inserts {
			di = endC.inserts - startC.inserts
		}
		if endC.updates >= startC.updates {
			du = endC.updates - startC.updates
		}
		if endC.removes >= startC.removes {
			dd = endC.removes - startC.removes
		}
		if endC.writeOps >= startC.writeOps {
			dw = endC.writeOps - startC.writeOps
		}
		if endC.writeLock >= startC.writeLock {
			dwl = endC.writeLock - startC.writeLock
		}
		if dw == 0 && dwl > 0 {
			dw = dwl
		}
		if di > 0 || du > 0 || dd > 0 {
			topInsertDelta[key.ns] += di
			topUpdateDelta[key.ns] += du
			topDeleteDelta[key.ns] += dd
			hasTopVerbSplit = true
			addShardOp(shardTopByNS, key.ns, shardID, func(sh *schema.ShardCollectionShare) {
				sh.ObservedInsertOps += di
				sh.ObservedUpdateOps += du
				sh.ObservedDeleteOps += dd
			})
		}
		if dw > 0 {
			topWriteDelta[key.ns] += dw
			hasTopWrites = true
			addShardOp(shardTopByNS, key.ns, shardID, func(sh *schema.ShardCollectionShare) {
				sh.ObservedWriteOps += dw
			})
		}
	}

	latencyReadDelta := make(map[string]int64)
	latencyWriteDelta := make(map[string]int64)
	shardLatencyByNS := make(map[string]map[string]schema.ShardCollectionShare)
	var hasLatencyReads, hasLatencyWrites bool
	latSource := latencyEnd
	if useAbsoluteLatency && len(latencyStart) > 0 {
		latSource = latencyStart
	}
	for key, endC := range latSource {
		var startC collLatencyCounts
		if !useAbsoluteLatency {
			// Require a matching start baseline on the same host so secondaryPreferred host switches
			// never inject lifetime cumulative counters as window deltas.
			var ok bool
			if startC, ok = latencyStart[key]; !ok {
				continue
			}
		}
		shardID := lookupNodeRole(nodeShards, key.nodeID)
		if dr := endC.reads - startC.reads; dr > 0 {
			latencyReadDelta[key.ns] += dr
			hasLatencyReads = true
			addShardOp(shardLatencyByNS, key.ns, shardID, func(sh *schema.ShardCollectionShare) {
				sh.ObservedReadOps += dr
			})
		}
		if hasNonSecondary && isSecondaryRole(lookupNodeRole(nodeRoles, key.nodeID)) {
			continue
		}
		if dw := endC.writes - startC.writes; dw > 0 {
			latencyWriteDelta[key.ns] += dw
			hasLatencyWrites = true
			addShardOp(shardLatencyByNS, key.ns, shardID, func(sh *schema.ShardCollectionShare) {
				sh.ObservedWriteOps += dw
			})
		}
	}

	csWrites := make(map[string]int64)
	csInserts := make(map[string]int64)
	csUpdates := make(map[string]int64)
	csDeletes := make(map[string]int64)
	var hasCSWrites bool
	for _, b := range bursts {
		for ns, n := range b.InsertsByColl {
			csWrites[ns] += int64(n)
			csInserts[ns] += int64(n)
			hasCSWrites = true
		}
		for ns, n := range b.UpdatesByColl {
			csWrites[ns] += int64(n)
			csUpdates[ns] += int64(n)
			hasCSWrites = true
		}
		for ns, n := range b.DeletesByColl {
			csWrites[ns] += int64(n)
			csDeletes[ns] += int64(n)
			hasCSWrites = true
		}
	}

	for i := range colls {
		ns := colls[i].Database + "." + colls[i].Collection
		if hasTopReads {
			colls[i].ObservedReadOps = topReadDelta[ns]
		} else if hasLatencyReads {
			colls[i].ObservedReadOps = latencyReadDelta[ns]
		} else if len(qp.ReadOpsByColl) > 0 {
			colls[i].ObservedReadOps = int64(qp.ReadOpsByColl[ns])
		}
		if hasTopWrites {
			colls[i].ObservedWriteOps = topWriteDelta[ns]
			if hasTopVerbSplit {
				colls[i].ObservedInsertOps = topInsertDelta[ns]
				colls[i].ObservedUpdateOps = topUpdateDelta[ns]
				colls[i].ObservedDeleteOps = topDeleteDelta[ns]
			}
		} else if hasLatencyWrites {
			colls[i].ObservedWriteOps = latencyWriteDelta[ns]
		} else if len(qp.WriteOpsByColl) > 0 {
			colls[i].ObservedWriteOps = int64(qp.WriteOpsByColl[ns])
		} else if hasCSWrites {
			colls[i].ObservedWriteOps = csWrites[ns]
			colls[i].ObservedInsertOps = csInserts[ns]
			colls[i].ObservedUpdateOps = csUpdates[ns]
			colls[i].ObservedDeleteOps = csDeletes[ns]
		}
		// Attach per-shard observed op deltas onto ShardDistribution when shard IDs are known.
		if len(nodeShards) > 0 {
			topShards := shardTopByNS[ns]
			latShards := shardLatencyByNS[ns]
			if len(colls[i].ShardDistribution) > 0 || len(topShards) > 0 || len(latShards) > 0 {
				if colls[i].ShardDistribution == nil {
					colls[i].ShardDistribution = make(map[string]schema.ShardCollectionShare, len(topShards)+len(latShards))
				}
				seen := make(map[string]bool, len(colls[i].ShardDistribution)+len(topShards)+len(latShards))
				for sh := range colls[i].ShardDistribution {
					seen[sh] = true
				}
				for sh := range topShards {
					seen[sh] = true
				}
				for sh := range latShards {
					seen[sh] = true
				}
				for sh := range seen {
					cur := colls[i].ShardDistribution[sh]
					if hasTopReads {
						cur.ObservedReadOps = topShards[sh].ObservedReadOps
					} else if hasLatencyReads {
						cur.ObservedReadOps = latShards[sh].ObservedReadOps
					}
					if hasTopWrites {
						cur.ObservedWriteOps = topShards[sh].ObservedWriteOps
						if hasTopVerbSplit {
							cur.ObservedInsertOps = topShards[sh].ObservedInsertOps
							cur.ObservedUpdateOps = topShards[sh].ObservedUpdateOps
							cur.ObservedDeleteOps = topShards[sh].ObservedDeleteOps
						}
					} else if hasLatencyWrites {
						cur.ObservedWriteOps = latShards[sh].ObservedWriteOps
					}
					colls[i].ShardDistribution[sh] = cur
				}
			}
		}
	}
}
