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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/mongoclient"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

// selectProfileClientsWithIDs selects all direct data-bearing node clients (primaries and secondaries
// across replica sets and shards, excluding arbiters and mongos) in deterministic sorted nodeID
// order because MongoDB system.profile is unreplicated and local to each mongod. Falls back to
// the base client when no data-bearing direct clients exist.
func selectProfileClientsWithIDs(nodeClients map[string]mongoclient.Client, nodeRoles map[string]string, fallback mongoclient.Client) ([]mongoclient.Client, []string) {
	clients, ids := newNodeSet(nodeClients, nodeRoles, nil).dataBearing()
	if len(clients) == 0 {
		if fallback == nil {
			return nil, nil
		}
		return []mongoclient.Client{fallback}, []string{""}
	}
	return clients, ids
}

// profileDrainInterval returns a bounded system.profile drain period decoupled from the coarser
// serverStatus poll interval so verbose MongoDB 8.0 profiler entries do not wrap MongoDB's
// default 1 MiB capped system.profile collection before being drained.
func profileDrainInterval(pollInterval time.Duration, sampleRate float64) time.Duration {
	if pollInterval <= 0 {
		return 0
	}
	target := 5 * time.Second
	if sampleRate >= 0.5 {
		target = 1 * time.Second
	}
	if pollInterval < target {
		return pollInterval
	}
	return target
}

type profileSelfCounters struct {
	mu      sync.Mutex
	queries map[string]int64
	docs    map[string]int64
}

func newProfileSelfCounters() *profileSelfCounters {
	return &profileSelfCounters{
		queries: make(map[string]int64),
		docs:    make(map[string]int64),
	}
}

func (c *profileSelfCounters) add(nodeID string, queries, docs int64) {
	if c == nil || nodeID == "" {
		return
	}
	c.mu.Lock()
	c.queries[nodeID] += queries
	c.docs[nodeID] += docs
	c.mu.Unlock()
}

func (c *profileSelfCounters) get(nodeID string) (int64, int64) {
	if c == nil || nodeID == "" {
		return 0, 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.queries[nodeID], c.docs[nodeID]
}

func (c *profileSelfCounters) reset(nodeID string) {
	if c == nil || nodeID == "" {
		return
	}
	c.mu.Lock()
	delete(c.queries, nodeID)
	delete(c.docs, nodeID)
	c.mu.Unlock()
}

// adjustSnapshotForProfileSelfQueries deducts firesync assess's own system.profile drain find
// queries and returned profile documents from a node's serverStatus counters while preserving
// monotonic non-decreasing counters across polls on the same mongod uptime epoch.
func adjustSnapshotForProfileSelfQueries(snap schema.NodeCounterSnapshot, selfQueries, selfDocs int64, prev schema.NodeCounterSnapshot, hasPrev bool) schema.NodeCounterSnapshot {
	if selfQueries > 0 {
		if snap.OpQuery >= selfQueries {
			snap.OpQuery -= selfQueries
		} else {
			snap.OpQuery = 0
		}
	}
	if selfDocs > 0 {
		if snap.DocReturned >= selfDocs {
			snap.DocReturned -= selfDocs
		} else {
			snap.DocReturned = 0
		}
	}
	if hasPrev && snap.UptimeSeconds >= prev.UptimeSeconds {
		if snap.OpQuery < prev.OpQuery {
			snap.OpQuery = prev.OpQuery
		}
		if snap.DocReturned < prev.DocReturned {
			snap.DocReturned = prev.DocReturned
		}
	}
	return snap
}

func extractDocTimestamp(v any) (time.Time, bool) {
	switch tv := v.(type) {
	case time.Time:
		if tv.IsZero() {
			return time.Time{}, false
		}
		return tv, true
	case bson.DateTime:
		return tv.Time(), true
	case string:
		if t, err := time.Parse(time.RFC3339Nano, tv); err == nil {
			return t, true
		}
		if t, err := time.Parse(time.RFC3339, tv); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

func shouldSampleCurrentOp(profilerActive bool, logFilePath string) bool {
	return !profilerActive && logFilePath == ""
}

type profileWatermark struct {
	ts       time.Time
	seenAtTS map[string]int
}

func profileDocFingerprint(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

const maxProfileGetMoreBatches = 64

type profileDrainConfig struct {
	clients              []mongoclient.Client
	nodeIDs              []string
	dbs                  []string
	limitPerDB           int64
	captureStart         time.Time
	captureStartByClient map[int]time.Time
	watermarks           map[string]*profileWatermark
	acc                  *queryProfileAccumulator
	selfCounters         *profileSelfCounters
	redactor             *anonymize.Redactor
	usePrimaryCmd        bool
}

func readSystemProfileAcrossClients(ctx context.Context, cfg profileDrainConfig) {
	for idx, c := range cfg.clients {
		if c == nil {
			continue
		}
		clientStart := cfg.captureStart
		if cfg.captureStartByClient != nil {
			if st, ok := cfg.captureStartByClient[idx]; ok && !st.IsZero() {
				clientStart = st
			}
		}
		nodeID := ""
		if idx < len(cfg.nodeIDs) {
			nodeID = cfg.nodeIDs[idx]
		}
		readSystemProfileIntoClient(ctx, idx, nodeID, c, clientStart, cfg)
	}
}

func findSystemProfileViaCommand(ctx context.Context, client mongoclient.Client, dbName string, minCutoff time.Time, limitPerDB int64) ([][]byte, bool, bool, error) {
	cmd := []mongoclient.KV{
		{Key: "find", Value: "system.profile"},
		{Key: "sort", Value: []mongoclient.KV{{Key: "$natural", Value: -1}}},
	}
	usedFilter := false
	if !minCutoff.IsZero() {
		cmd = append(cmd, mongoclient.KV{
			Key: "filter",
			Value: []mongoclient.KV{
				{Key: "ts", Value: []mongoclient.KV{{Key: "$gte", Value: minCutoff}}},
			},
		})
		usedFilter = true
	}
	if limitPerDB > 0 {
		cmd = append(cmd, mongoclient.KV{Key: "limit", Value: limitPerDB})
		batchSize := limitPerDB
		if batchSize > 10000 {
			batchSize = 10000
		}
		cmd = append(cmd, mongoclient.KV{Key: "batchSize", Value: batchSize})
	}
	raw, err := client.RunCommandRaw(ctx, dbName, cmd)
	if err != nil {
		return nil, usedFilter, false, err
	}
	var resp struct {
		Cursor struct {
			ID         int64      `bson:"id"`
			FirstBatch []bson.Raw `bson:"firstBatch"`
		} `bson:"cursor"`
	}
	if err := bson.Unmarshal(raw, &resp); err != nil {
		return nil, usedFilter, false, err
	}
	docs := make([][]byte, 0, len(resp.Cursor.FirstBatch))
	for _, d := range resp.Cursor.FirstBatch {
		docs = append(docs, append([]byte(nil), d...))
	}
	cursorID := resp.Cursor.ID
	truncated := false
	for batches := 0; cursorID != 0 && (limitPerDB <= 0 || int64(len(docs)) < limitPerDB); batches++ {
		if batches >= maxProfileGetMoreBatches || ctx.Err() != nil {
			truncated = true
			break
		}
		gmCmd := []mongoclient.KV{
			{Key: "getMore", Value: cursorID},
			{Key: "collection", Value: "system.profile"},
		}
		if limitPerDB > 0 {
			rem := limitPerDB - int64(len(docs))
			if rem > 10000 {
				rem = 10000
			}
			if rem > 0 {
				gmCmd = append(gmCmd, mongoclient.KV{Key: "batchSize", Value: rem})
			}
		}
		moreRaw, merr := client.RunCommandRaw(ctx, dbName, gmCmd)
		if merr != nil {
			truncated = true
			break
		}
		var moreResp struct {
			Cursor struct {
				ID        int64      `bson:"id"`
				NextBatch []bson.Raw `bson:"nextBatch"`
			} `bson:"cursor"`
		}
		if uerr := bson.Unmarshal(moreRaw, &moreResp); uerr != nil {
			truncated = true
			break
		}
		for _, d := range moreResp.Cursor.NextBatch {
			if limitPerDB > 0 && int64(len(docs)) >= limitPerDB {
				truncated = true
				break
			}
			docs = append(docs, append([]byte(nil), d...))
		}
		cursorID = moreResp.Cursor.ID
	}
	if cursorID != 0 {
		truncated = true
		killCursorBestEffort(ctx, client, dbName, "system.profile", cursorID)
	}
	return docs, usedFilter, truncated, nil
}

func readSystemProfileIntoClient(ctx context.Context, clientIdx int, nodeID string, client mongoclient.Client, captureStart time.Time, cfg profileDrainConfig) {
	dbs := cfg.dbs
	limitPerDB := cfg.limitPerDB
	watermarks := cfg.watermarks
	acc := cfg.acc
	selfCounters := cfg.selfCounters
	redactor := cfg.redactor
	usePrimaryCmd := cfg.usePrimaryCmd
	for _, dbName := range dbs {
		if ctx.Err() != nil {
			return
		}
		wmKey := fmt.Sprintf("%d|%s", clientIdx, dbName)
		var prevWM *profileWatermark
		var prevTS time.Time
		if watermarks != nil {
			prevWM = watermarks[wmKey]
			if prevWM != nil {
				prevTS = prevWM.ts
			}
		}
		minCutoff := captureStart
		if !prevTS.IsZero() && prevTS.After(minCutoff) {
			minCutoff = prevTS
		}

		// Use $natural: -1 (reverse insertion order on capped system.profile) to avoid an
		// unindexed in-memory ts sort, pushing {ts: {$gte: minCutoff}} server-side when supported
		// so older entries are not re-transferred on every poll. When draining through a pooled
		// client without direct connections, try `find` via RunCommandRaw so enable and drain
		// target the same primary member, falling back to FindRaw on legacy servers (2.6/3.0).
		var (
			docs             [][]byte
			err              error
			usedServerFilter bool
			cmdTruncated     bool
		)
		pctx, pcancel := context.WithTimeout(ctx, 10*time.Second)
		if usePrimaryCmd {
			docs, usedServerFilter, cmdTruncated, err = findSystemProfileViaCommand(pctx, client, dbName, minCutoff, limitPerDB)
		}
		if !usePrimaryCmd || err != nil {
			usedServerFilter = false
			cmdTruncated = false
			if !minCutoff.IsZero() {
				if ff, ok := client.(mongoclient.FilteredFinder); ok {
					filter := []mongoclient.KV{
						{Key: "ts", Value: []mongoclient.KV{{Key: "$gte", Value: minCutoff}}},
					}
					docs, err = ff.FindRawWithFilter(pctx, dbName, "system.profile", filter, "$natural", true, limitPerDB)
					usedServerFilter = true
				}
			}
			if !usedServerFilter {
				docs, err = client.FindRaw(pctx, dbName, "system.profile", "$natural", true, limitPerDB)
			}
		}
		pcancel()
		if err != nil {
			continue
		}
		selfCounters.add(nodeID, 1, int64(len(docs)))

		// Copy boundary-millisecond seen counts so we deduplicate already-processed ops at prevTS
		// without dropping concurrent ops sharing that exact millisecond.
		remainingSeenAtPrev := make(map[string]int)
		if prevWM != nil && len(prevWM.seenAtTS) > 0 {
			for fp, cnt := range prevWM.seenAtTS {
				remainingSeenAtPrev[fp] = cnt
			}
		}

		var earliestTS, latestTS time.Time
		seenAtLatest := make(map[string]int)
		sawPreCapture := false
		for _, rawDoc := range docs {
			doc := bsonRawToMap(bson.Raw(rawDoc))
			if doc == nil || isCollectorClientOp(doc) {
				continue
			}
			ts, hasTS := extractDocTimestamp(doc["ts"])
			if hasTS {
				if !captureStart.IsZero() && ts.Before(captureStart) {
					sawPreCapture = true
					continue
				}
				if earliestTS.IsZero() || ts.Before(earliestTS) {
					earliestTS = ts
				}
				if latestTS.IsZero() || ts.After(latestTS) {
					latestTS = ts
					seenAtLatest = map[string]int{profileDocFingerprint(rawDoc): 1}
				} else if ts.Equal(latestTS) {
					seenAtLatest[profileDocFingerprint(rawDoc)]++
				}
				if !prevTS.IsZero() {
					if ts.Before(prevTS) {
						continue
					}
					if ts.Equal(prevTS) {
						fp := profileDocFingerprint(rawDoc)
						if remainingSeenAtPrev[fp] > 0 {
							remainingSeenAtPrev[fp]--
							continue
						}
					}
				}
			}
			if isFailedOp(doc) {
				continue
			}
			ns, _ := doc["ns"].(string)
			op, _ := doc["op"].(string)
			plan, _ := doc["planSummary"].(string)
			cmd := extractProfileCommand(doc, op)
			origCmd, _ := doc["originatingCommand"].(map[string]any)
			acc.ingestStructured(structuredOpInput{
				csSource:        "system.profile",
				doc:             doc,
				cmd:             cmd,
				origCmd:         origCmd,
				ns:              ns,
				opType:          inferProfileOpType(op, cmd, acc.checkCompatibility),
				planSummary:     plan,
				extractCounters: true,
				redactor:        redactor,
			})
		}

		// Flag ProfileCollectionWrapped ONLY when entries were actually missed:
		//   1. Hit limitPerDB or cursor truncation without reaching older-than-minCutoff history, OR
		//   2. Had a prior watermark prevTS and even the oldest remaining entry is strictly
		//      newer than prevTS (meaning the capped buffer evicted prevTS between drains).
		if (cmdTruncated || (limitPerDB > 0 && int64(len(docs)) >= limitPerDB)) && !sawPreCapture &&
			(usedServerFilter || minCutoff.IsZero() || earliestTS.IsZero() || !earliestTS.Before(minCutoff)) {
			acc.summary.ProfileCollectionWrapped = true
		}
		if !prevTS.IsZero() && !earliestTS.IsZero() && earliestTS.After(prevTS) {
			acc.summary.ProfileCollectionWrapped = true
		}
		if watermarks != nil && !latestTS.IsZero() {
			if latestTS.After(prevTS) {
				watermarks[wmKey] = &profileWatermark{
					ts:       latestTS,
					seenAtTS: seenAtLatest,
				}
			} else if latestTS.Equal(prevTS) {
				watermarks[wmKey] = &profileWatermark{
					ts:       prevTS,
					seenAtTS: seenAtLatest,
				}
			}
		}
	}
}
