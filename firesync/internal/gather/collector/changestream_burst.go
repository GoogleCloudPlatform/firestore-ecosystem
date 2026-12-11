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
	"encoding/hex"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/mongoclient"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/gather/schema"
)

type burstProbeConfig struct {
	client              mongoclient.Client
	profiles            []schema.CollectionCapture
	rawToRedactedNS     map[string]string
	rawKeyFieldsByNSIdx map[string][]string
	burstDuration       time.Duration
	maxEvents           int
	watchFullDoc        bool
	redactor            *anonymize.Redactor
	allowedDBs          map[string]bool
}

func runChangeStreamBurstWithConfig(ctx context.Context, cfg burstProbeConfig) (*schema.ChangeStreamBurst, string) {
	burstCtx, cancel := context.WithTimeout(ctx, cfg.burstDuration)
	defer cancel()

	profByRedNS := make(map[string]*schema.CollectionCapture)
	for i := range cfg.profiles {
		ns := cfg.profiles[i].Database + "." + cfg.profiles[i].Collection
		profByRedNS[ns] = &cfg.profiles[i]
	}

	burst := &schema.ChangeStreamBurst{
		StartedAt:          time.Now().UTC(),
		IndexHitsByCollIdx: make(map[string]int),
		InsertsByColl:      make(map[string]int),
		UpdatesByColl:      make(map[string]int),
		DeletesByColl:      make(map[string]int),
	}
	type txnGroupKey struct {
		lsidHex   string
		txnNumber int64
	}
	txnGroupCounts := make(map[txnGroupKey]int)
	var mu sync.Mutex
	var diffBytesSum int64
	var removedFieldsTotal int

	processEvent := func(raw []byte) bool {
		var ev struct {
			OperationType string   `bson:"operationType"`
			LSID          bson.Raw `bson:"lsid"`
			TxnNumber     *int64   `bson:"txnNumber"`
			NS            struct {
				DB   string `bson:"db"`
				Coll string `bson:"coll"`
			} `bson:"ns"`
			UpdateDescription *struct {
				UpdatedFields   bson.Raw `bson:"updatedFields"`
				RemovedFields   []string `bson:"removedFields"`
				TruncatedArrays []struct {
					Field string `bson:"field"`
				} `bson:"truncatedArrays"`
			} `bson:"updateDescription"`
		}
		if err := bson.Unmarshal(raw, &ev); err != nil {
			return true
		}
		// Ignore non-DML lifecycle/DDL events (drop, invalidate, rename, dropDatabase, create)
		// so TotalEvents always equals InsertEvents + UpdateEvents + ReplaceEvents + DeleteEvents.
		switch ev.OperationType {
		case "insert", "update", "replace", "delete":
		default:
			return true
		}
		if ev.NS.DB == "admin" || ev.NS.DB == "local" || ev.NS.DB == "config" {
			return true
		}
		if len(cfg.allowedDBs) > 0 && !cfg.allowedDBs[ev.NS.DB] {
			return true
		}

		mu.Lock()
		defer mu.Unlock()
		if cfg.maxEvents > 0 && burst.TotalEvents >= cfg.maxEvents {
			return false
		}
		burst.TotalEvents++
		if len(ev.LSID) > 0 && ev.TxnNumber != nil {
			key := txnGroupKey{
				lsidHex:   hex.EncodeToString(ev.LSID),
				txnNumber: *ev.TxnNumber,
			}
			txnGroupCounts[key]++
		}
		rawNS := ev.NS.DB + "." + ev.NS.Coll
		redNS, ok := cfg.rawToRedactedNS[rawNS]
		if !ok {
			redNS = cfg.redactor.Namespace(rawNS)
		}

		switch ev.OperationType {
		case "insert":
			burst.InsertEvents++
			burst.InsertsByColl[redNS]++
		case "replace":
			burst.ReplaceEvents++
			burst.UpdatesByColl[redNS]++
			// Replace events do not carry per-field updateDescription diffs, so record a hit across all non-_id secondary indexes.
			if prof, found := profByRedNS[redNS]; found {
				for _, idx := range prof.Indexes {
					if len(idx.KeyFields) == 1 && idx.KeyFields[0] == "_id" {
						continue
					}
					burst.IndexHitsByCollIdx[redNS+"|"+idx.Name]++
				}
			}
		case "delete":
			burst.DeleteEvents++
			burst.DeletesByColl[redNS]++
		case "update":
			burst.UpdateEvents++
			burst.UpdatesByColl[redNS]++
			var rawModPaths []string
			appendPath := func(p string) {
				if p == "" {
					return
				}
				rawModPaths = append(rawModPaths, p)
				if norm := normalizeArrayPath(p); norm != "" && norm != p {
					rawModPaths = append(rawModPaths, norm)
				}
			}
			if ev.UpdateDescription != nil {
				diffBytesSum += int64(len(ev.UpdateDescription.UpdatedFields))
				elems, _ := ev.UpdateDescription.UpdatedFields.Elements()
				for _, e := range elems {
					appendPath(e.Key())
				}
				removedOrTruncated := len(ev.UpdateDescription.RemovedFields) + len(ev.UpdateDescription.TruncatedArrays)
				if removedOrTruncated > 0 {
					burst.ShrinkUpdateEvents++
					removedFieldsTotal += removedOrTruncated
				}
				for _, rf := range ev.UpdateDescription.RemovedFields {
					appendPath(rf)
				}
				for _, ta := range ev.UpdateDescription.TruncatedArrays {
					appendPath(ta.Field)
				}
			}
			if prof, found := profByRedNS[redNS]; found {
				for _, idx := range prof.Indexes {
					if len(idx.KeyFields) == 1 && idx.KeyFields[0] == "_id" {
						continue
					}
					matchKeyFields := idx.KeyFields
					if rawFields, hasRaw := cfg.rawKeyFieldsByNSIdx[redNS+"|"+idx.Name]; hasRaw {
						matchKeyFields = rawFields
					}
					if fieldsOverlap(matchKeyFields, rawModPaths) {
						burst.IndexHitsByCollIdx[redNS+"|"+idx.Name]++
					}
				}
			}
		}
		return cfg.maxEvents <= 0 || burst.TotalEvents < cfg.maxEvents
	}

	// 1. Preferred: cluster-wide Change Stream (MongoDB 4.0-9.0+ replica set / sharded).
	var fallbackWarn string
	clusterErr := cfg.client.WatchClusterRaw(burstCtx, cfg.watchFullDoc, 1*time.Second, cfg.maxEvents, processEvent)
	if clusterErr != nil && !isBurstTimeoutErr(burstCtx, clusterErr) && !mongoclient.IsBurstContextExpired(burstCtx, 500*time.Millisecond) {
		// 2. Fallback for MongoDB 3.6 replica set / sharded: collection-level Change Streams on up to 4 largest collections.
		targets := selectTopRawCollections(cfg.rawToRedactedNS, profByRedNS, 4)
		if len(targets) > 0 {
			var wg sync.WaitGroup
			var succeeded int
			var errMu sync.Mutex
			var lastErr error
			for _, t := range targets {
				wg.Add(1)
				go func(dbName, collName string) {
					defer wg.Done()
					cerr := cfg.client.WatchCollectionRaw(burstCtx, dbName, collName, cfg.watchFullDoc, 1*time.Second, cfg.maxEvents, processEvent)
					errMu.Lock()
					if cerr == nil || isBurstTimeoutErr(burstCtx, cerr) || mongoclient.IsBurstContextExpired(burstCtx, 500*time.Millisecond) {
						succeeded++
					} else {
						lastErr = cerr
					}
					errMu.Unlock()
				}(t.db, t.coll)
			}
			wg.Wait()
			if succeeded == 0 {
				return nil, fmt.Sprintf("Change Stream watch burst skipped (requires MongoDB 3.6+ replica set / sharded cluster): cluster=%v; collection=%v", clusterErr, lastErr)
			}
			if len(cfg.rawToRedactedNS) > succeeded {
				fallbackWarn = fmt.Sprintf("Cluster-wide Change Stream watch unavailable (%v); burst sampled %d of %d collections.", clusterErr, succeeded, len(cfg.rawToRedactedNS))
			}
		} else {
			return nil, fmt.Sprintf("Change Stream watch burst skipped (requires MongoDB 3.6+ replica set / sharded cluster): %v", clusterErr)
		}
	}

	// Only count events sharing a (lsid, txnNumber) pair across >= 2 events as multi-document
	// ACID transactions; single-document retryable writes emit only 1 event per (lsid, txnNumber).
	for _, cnt := range txnGroupCounts {
		if cnt >= 2 {
			burst.TransactionEvents += cnt
		}
	}

	burst.DurationSeconds = math.Max(0.1, time.Since(burst.StartedAt).Seconds())
	if burst.UpdateEvents > 0 {
		burst.AvgDiffBytes = float64(diffBytesSum) / float64(burst.UpdateEvents)
	}
	if burst.ShrinkUpdateEvents > 0 {
		burst.AvgRemovedFieldsPerShrink = float64(removedFieldsTotal) / float64(burst.ShrinkUpdateEvents)
	}
	return burst, fallbackWarn
}

func isBurstTimeoutErr(ctx context.Context, err error) bool {
	return mongoclient.IsBurstTimeoutErr(ctx, err)
}

type rawCollTarget struct {
	db       string
	coll     string
	docCount int64
}

func selectTopRawCollections(rawToRedactedNS map[string]string, profByRedNS map[string]*schema.CollectionCapture, maxN int) []rawCollTarget {
	var targets []rawCollTarget
	for rawNS, redNS := range rawToRedactedNS {
		dot := strings.IndexByte(rawNS, '.')
		if dot <= 0 || dot >= len(rawNS)-1 {
			continue
		}
		var cnt int64
		if prof, ok := profByRedNS[redNS]; ok {
			if prof.CollectionType == "view" {
				continue
			}
			cnt = prof.DocumentCount
		}
		targets = append(targets, rawCollTarget{
			db:       rawNS[:dot],
			coll:     rawNS[dot+1:],
			docCount: cnt,
		})
	}
	sort.Slice(targets, func(i, j int) bool {
		if targets[i].docCount != targets[j].docCount {
			return targets[i].docCount > targets[j].docCount
		}
		if targets[i].db != targets[j].db {
			return targets[i].db < targets[j].db
		}
		return targets[i].coll < targets[j].coll
	})
	if len(targets) > maxN {
		targets = targets[:maxN]
	}
	return targets
}

// normalizeArrayPath strips numeric array-element segments from Change Stream field paths
// (e.g., "items.0.sku" -> "items.sku", "tags.3" -> "tags") so they match index key paths.
func normalizeArrayPath(path string) string {
	if !strings.Contains(path, ".") {
		return path
	}
	parts := strings.Split(path, ".")
	out := make([]string, 0, len(parts))
	for _, seg := range parts {
		if isDigitsOnly(seg) {
			continue
		}
		out = append(out, seg)
	}
	return strings.Join(out, ".")
}

func isDigitsOnly(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func fieldsOverlap(indexFields, modifiedPaths []string) bool {
	for _, idxF := range indexFields {
		if idxF == "$**" && len(modifiedPaths) > 0 {
			return true
		}
		if strings.HasSuffix(idxF, ".$**") {
			prefix := strings.TrimSuffix(idxF, ".$**")
			for _, modF := range modifiedPaths {
				if modF == prefix || strings.HasPrefix(modF, prefix+".") || strings.HasPrefix(prefix, modF+".") {
					return true
				}
			}
			continue
		}
		for _, modF := range modifiedPaths {
			if modF == idxF || strings.HasPrefix(modF, idxF+".") || strings.HasPrefix(idxF, modF+".") {
				return true
			}
		}
	}
	return false
}

func applyChangeStreamIndexFrequencies(colls []schema.CollectionCapture, bursts []schema.ChangeStreamBurst) {
	updatesByColl := make(map[string]int)
	hitsByCollIdx := make(map[string]int)
	for _, b := range bursts {
		for c, u := range b.UpdatesByColl {
			updatesByColl[c] += u
		}
		for ci, h := range b.IndexHitsByCollIdx {
			hitsByCollIdx[ci] += h
		}
	}
	for i := range colls {
		ns := colls[i].Database + "." + colls[i].Collection
		totUpd := updatesByColl[ns]
		if totUpd == 0 {
			continue
		}
		if colls[i].IndexUpdateFreq == nil {
			colls[i].IndexUpdateFreq = make(map[string]float64)
		}
		for _, idx := range colls[i].Indexes {
			if len(idx.KeyFields) == 1 && idx.KeyFields[0] == "_id" {
				continue
			}
			colls[i].IndexUpdateFreq[idx.Name] = float64(hitsByCollIdx[ns+"|"+idx.Name]) / float64(totUpd)
		}
	}
}
