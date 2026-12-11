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
	"regexp"
	"sort"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/mongoclient"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/gather/schema"
)

var (
	reLegacyFullDoc     = regexp.MustCompile(`\bfullDocument:\s*"([^"]+)"`)
	reLegacyFullDocPrev = regexp.MustCompile(`\bfullDocumentBeforeChange:\s*"([^"]+)"`)
	reLegacyAppName     = regexp.MustCompile(`\bappName:\s*"([^"]+)"`)
)

// changeStreamUsageAccumulator aggregates anonymous, zero-PII signals of customer Change Stream
// consumers across $currentOp (idleCursors), system.profile, offline logs, and listCollections.
type changeStreamUsageAccumulator struct {
	detected                    bool
	maxConcurrentConsumers      int
	usesDefaultMode             bool
	usesUpdateLookup            bool
	usesHistoricalPrePostImages bool
	namespaces                  map[string]struct{}
	sources                     map[string]struct{}
}

func newChangeStreamUsageAccumulator() *changeStreamUsageAccumulator {
	return &changeStreamUsageAccumulator{
		namespaces: make(map[string]struct{}),
		sources:    make(map[string]struct{}),
	}
}

func (a *changeStreamUsageAccumulator) recordCommand(source, redNS string, doc, cmd map[string]any) bool {
	if isCollectorClientOp(doc) {
		return false
	}
	stage, ok := findChangeStreamStage(doc, cmd)
	if !ok {
		return false
	}
	a.recordStage(source, redNS, stage)
	return true
}

func (a *changeStreamUsageAccumulator) recordStage(source, redNS string, stage map[string]any) {
	a.detected = true
	if source != "" {
		a.sources[source] = struct{}{}
	}
	if redNS != "" {
		a.namespaces[redNS] = struct{}{}
	}
	fd := strings.ToLower(strings.TrimSpace(stringField(stage["fullDocument"])))
	fdbc := strings.ToLower(strings.TrimSpace(stringField(stage["fullDocumentBeforeChange"])))

	hasHistorical := fd == "required" || fd == "whenavailable" ||
		fdbc == "required" || fdbc == "whenavailable"
	hasUpdateLookup := fd == "updatelookup"

	if hasHistorical {
		a.usesHistoricalPrePostImages = true
	}
	if hasUpdateLookup {
		a.usesUpdateLookup = true
	}
	if !hasHistorical && !hasUpdateLookup {
		a.usesDefaultMode = true
	}
}

func (a *changeStreamUsageAccumulator) recordPrePostCollection(redNS string) {
	a.detected = true
	a.usesHistoricalPrePostImages = true
	a.sources["listCollections"] = struct{}{}
	if redNS != "" {
		a.namespaces[redNS] = struct{}{}
	}
}

func (a *changeStreamUsageAccumulator) recordPollConsumerCount(count int) {
	if count > a.maxConcurrentConsumers {
		a.maxConcurrentConsumers = count
	}
}

func (a *changeStreamUsageAccumulator) merge(other *schema.ChangeStreamUsageCapture) {
	if other == nil || !other.Detected {
		return
	}
	a.detected = true
	if other.MaxConcurrentConsumers > a.maxConcurrentConsumers {
		a.maxConcurrentConsumers = other.MaxConcurrentConsumers
	}
	if other.UsesDefaultMode {
		a.usesDefaultMode = true
	}
	if other.UsesUpdateLookup {
		a.usesUpdateLookup = true
	}
	if other.UsesHistoricalPrePostImages {
		a.usesHistoricalPrePostImages = true
	}
	for _, s := range other.DetectionSources {
		if s != "" {
			a.sources[s] = struct{}{}
		}
	}
	if len(a.namespaces) < other.NamespacesObserved {
		for i := len(a.namespaces); i < other.NamespacesObserved; i++ {
			a.namespaces[fmt.Sprintf("_merged_%d", i)] = struct{}{}
		}
	}
}

func (a *changeStreamUsageAccumulator) finalize() *schema.ChangeStreamUsageCapture {
	if !a.detected {
		return nil
	}
	consumers := a.maxConcurrentConsumers
	if consumers < 1 {
		consumers = 1
	}
	sources := make([]string, 0, len(a.sources))
	for s := range a.sources {
		sources = append(sources, s)
	}
	sort.Strings(sources)
	return &schema.ChangeStreamUsageCapture{
		Detected:                    true,
		MaxConcurrentConsumers:      consumers,
		UsesDefaultMode:             a.usesDefaultMode,
		UsesUpdateLookup:            a.usesUpdateLookup,
		UsesHistoricalPrePostImages: a.usesHistoricalPrePostImages,
		NamespacesObserved:          len(a.namespaces),
		DetectionSources:            sources,
	}
}

func findChangeStreamStage(doc, cmd map[string]any) (map[string]any, bool) {
	if stage, ok := extractChangeStreamStage(cmd); ok {
		return stage, true
	}
	if doc == nil {
		return nil, false
	}
	if orig, ok := doc["originatingCommand"].(map[string]any); ok {
		if stage, ok := extractChangeStreamStage(orig); ok {
			return stage, true
		}
	}
	if cursor, ok := doc["cursor"].(map[string]any); ok {
		if orig, ok := cursor["originatingCommand"].(map[string]any); ok {
			if stage, ok := extractChangeStreamStage(orig); ok {
				return stage, true
			}
		}
	}
	return nil, false
}

func extractChangeStreamStage(cmd map[string]any) (map[string]any, bool) {
	if cmd == nil {
		return nil, false
	}
	pipeline, ok := cmd["pipeline"].([]any)
	if !ok || len(pipeline) == 0 {
		return nil, false
	}
	first, ok := pipeline[0].(map[string]any)
	if !ok {
		return nil, false
	}
	rawStage, exists := first["$changeStream"]
	if !exists {
		return nil, false
	}
	if stageMap, ok := rawStage.(map[string]any); ok {
		return stageMap, true
	}
	return map[string]any{}, true
}

func extractLegacyChangeStreamOpts(line string) map[string]any {
	opts := make(map[string]any)
	if m := reLegacyFullDoc.FindStringSubmatch(line); len(m) >= 2 {
		opts["fullDocument"] = m[1]
	}
	if m := reLegacyFullDocPrev.FindStringSubmatch(line); len(m) >= 2 {
		opts["fullDocumentBeforeChange"] = m[1]
	}
	return opts
}

func isLegacyCollectorAppName(line string) bool {
	if m := reLegacyAppName.FindStringSubmatch(line); len(m) >= 2 {
		return isCollectorAppName(m[1])
	}
	return false
}

// collectChangeStreamExpireAfterSeconds inspects MongoDB 6.0+ cluster parameter
// changeStreamOptions.preAndPostImages.expireAfterSeconds via adminCommand({getClusterParameter: "changeStreamOptions"})
// across reachable routers and nodes. Returns 0 when "off", unset, unsupported (< 6.0), or unauthorized.
func collectChangeStreamExpireAfterSeconds(
	ctx context.Context,
	baseClient mongoclient.Client,
	nodeClients map[string]mongoclient.Client,
	nodeRoles map[string]string,
) int64 {
	candidates := selectClusterParameterClients(nodeClients, nodeRoles, baseClient)
	for _, c := range candidates {
		if c == nil || ctx.Err() != nil {
			continue
		}
		qctx, cancel := context.WithTimeout(ctx, 4*time.Second)
		raw, err := c.RunCommandRaw(qctx, "admin", []mongoclient.KV{
			{Key: "getClusterParameter", Value: "changeStreamOptions"},
		})
		cancel()
		if err != nil || len(raw) == 0 {
			continue
		}
		doc := bsonRawToMap(bson.Raw(raw))
		if sec := extractChangeStreamExpireAfterSeconds(doc); sec > 0 {
			return sec
		}
	}
	return 0
}

func selectClusterParameterClients(nodeClients map[string]mongoclient.Client, nodeRoles map[string]string, fallback mongoclient.Client) []mongoclient.Client {
	ids := make([]string, 0, len(nodeClients))
	for id, c := range nodeClients {
		if c != nil {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)

	var mongosList, secondaries, primaries []mongoclient.Client
	for _, id := range ids {
		role := strings.ToLower(strings.TrimSpace(nodeRoles[id]))
		switch role {
		case "arbiter":
			continue
		case "mongos":
			mongosList = append(mongosList, nodeClients[id])
		case "primary", "shard-primary":
			primaries = append(primaries, nodeClients[id])
		default:
			secondaries = append(secondaries, nodeClients[id])
		}
	}

	seen := make(map[mongoclient.Client]bool, len(ids)+1)
	var out []mongoclient.Client
	add := func(c mongoclient.Client) {
		if c == nil || seen[c] {
			return
		}
		seen[c] = true
		out = append(out, c)
	}
	for _, c := range mongosList {
		add(c)
	}
	add(fallback)
	for _, c := range secondaries {
		add(c)
	}
	for _, c := range primaries {
		add(c)
	}
	return out
}

func extractChangeStreamExpireAfterSeconds(doc map[string]any) int64 {
	if doc == nil {
		return 0
	}
	// Official MongoDB 6.0+ getClusterParameter response shape:
	// { clusterParameters: [ { _id: "changeStreamOptions", preAndPostImages: { expireAfterSeconds: 100 | "off" } } ], ok: 1 }
	if params, ok := doc["clusterParameters"].([]any); ok {
		for _, item := range params {
			pm, ok := item.(map[string]any)
			if !ok {
				continue
			}
			if stringField(pm["_id"]) != "changeStreamOptions" {
				continue
			}
			if ppi, ok := pm["preAndPostImages"].(map[string]any); ok {
				if sec := jsonInt64(ppi["expireAfterSeconds"]); sec > 0 {
					return sec
				}
			}
		}
	}
	return 0
}

// sampleCurrentOpChangeStreams polls $currentOp with idleCursors: true across cluster nodes to
// discover active or idle-waiting customer Change Stream cursors and peak concurrency. Should be
// invoked when mongo-gather's own probe burst is inactive (and also self-excludes by appName/comment).
func sampleCurrentOpChangeStreams(
	ctx context.Context,
	topologyType string,
	baseClient mongoclient.Client,
	nodeClients map[string]mongoclient.Client,
	nodeRoles map[string]string,
	csAcc *changeStreamUsageAccumulator,
	redactor *anonymize.Redactor,
) {
	if csAcc == nil {
		return
	}
	topo := strings.ToLower(strings.TrimSpace(topologyType))
	clients := selectChangeStreamCurrentOpClients(topo, nodeClients, nodeRoles, baseClient)
	seenKeys := make(map[string]struct{})
	pollCount := 0

	for idx, c := range clients {
		if c == nil || ctx.Err() != nil {
			continue
		}
		cctx, cancel := context.WithTimeout(ctx, 4*time.Second)
		docs, err := c.AggregateRaw(cctx, "admin", "", [][]mongoclient.KV{
			{{Key: "$currentOp", Value: []mongoclient.KV{
				{Key: "allUsers", Value: true},
				{Key: "idleCursors", Value: true},
			}}},
		})
		cancel()
		if err != nil {
			continue
		}
		for docIdx, raw := range docs {
			opDoc := bsonRawToMap(bson.Raw(raw))
			if opDoc == nil || isCollectorClientOp(opDoc) {
				continue
			}
			ns, _ := opDoc["ns"].(string)
			if strings.HasSuffix(ns, ".system.profile") || strings.HasPrefix(ns, "local.") || strings.HasPrefix(ns, "config.") {
				continue
			}
			redNS := ""
			if ns != "" {
				redNS = redactor.Namespace(ns)
			}
			cmd, _ := opDoc["command"].(map[string]any)
			if csAcc.recordCommand("currentOp", redNS, opDoc, cmd) {
				ckey := currentOpConsumerKey(topo, redNS, opDoc, idx, docIdx)
				if _, dup := seenKeys[ckey]; !dup {
					seenKeys[ckey] = struct{}{}
					pollCount++
				}
			}
		}
	}
	csAcc.recordPollConsumerCount(pollCount)
}

func selectChangeStreamCurrentOpClients(
	topo string,
	nodeClients map[string]mongoclient.Client,
	nodeRoles map[string]string,
	fallback mongoclient.Client,
) []mongoclient.Client {
	ids := make([]string, 0, len(nodeClients))
	for id, c := range nodeClients {
		if c == nil {
			continue
		}
		ids = append(ids, id)
	}
	sort.Strings(ids)

	var mongosClients, dataClients []mongoclient.Client
	for _, id := range ids {
		role := strings.ToLower(strings.TrimSpace(nodeRoles[id]))
		switch role {
		case "arbiter":
			continue
		case "mongos":
			mongosClients = append(mongosClients, nodeClients[id])
		default:
			dataClients = append(dataClients, nodeClients[id])
		}
	}
	if topo == "sharded" {
		if len(mongosClients) > 0 {
			return mongosClients
		}
		if fallback != nil {
			return []mongoclient.Client{fallback}
		}
	}
	if len(dataClients) > 0 {
		return dataClients
	}
	if fallback != nil {
		return []mongoclient.Client{fallback}
	}
	return nil
}

// currentOpConsumerKey deduplicates $currentOp Change Stream entries. On sharded clusters,
// mongos fans out a single customer Change Stream into one cursor per shard sharing the same
// logical session (lsid.id), so deduplicating by (lsid.id, namespace) collapses K shard cursors
// back to 1 logical consumer.
func currentOpConsumerKey(topo, redNS string, opDoc map[string]any, clientIdx, docIdx int) string {
	if topo == "sharded" {
		if sid := extractCurrentOpSessionID(opDoc); sid != "" {
			return fmt.Sprintf("lsid:%s:%s", sid, redNS)
		}
	}
	if cursor, ok := opDoc["cursor"].(map[string]any); ok {
		if cid := jsonInt64(cursor["cursorId"]); cid != 0 {
			return fmt.Sprintf("c:%d:%d", clientIdx, cid)
		}
	}
	if cid := jsonInt64(opDoc["cursorId"]); cid != 0 {
		return fmt.Sprintf("c:%d:%d", clientIdx, cid)
	}
	if opid, exists := opDoc["opid"]; exists && opid != nil {
		return fmt.Sprintf("o:%d:%v", clientIdx, opid)
	}
	return fmt.Sprintf("u:%d:%d", clientIdx, docIdx)
}

func extractCurrentOpSessionID(opDoc map[string]any) string {
	if opDoc == nil {
		return ""
	}
	extractFrom := func(m map[string]any) string {
		if m == nil {
			return ""
		}
		lsid, ok := m["lsid"].(map[string]any)
		if !ok {
			return ""
		}
		switch v := lsid["id"].(type) {
		case []byte:
			if len(v) > 0 {
				return hex.EncodeToString(v)
			}
		case bson.Binary:
			if len(v.Data) > 0 {
				return hex.EncodeToString(v.Data)
			}
		case string:
			if v != "" {
				return v
			}
		}
		return ""
	}
	if sid := extractFrom(opDoc); sid != "" {
		return sid
	}
	if cmd, ok := opDoc["command"].(map[string]any); ok {
		if sid := extractFrom(cmd); sid != "" {
			return sid
		}
	}
	if orig, ok := opDoc["originatingCommand"].(map[string]any); ok {
		if sid := extractFrom(orig); sid != "" {
			return sid
		}
	}
	if cursor, ok := opDoc["cursor"].(map[string]any); ok {
		if orig, ok := cursor["originatingCommand"].(map[string]any); ok {
			if sid := extractFrom(orig); sid != "" {
				return sid
			}
		}
	}
	return ""
}
