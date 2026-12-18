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
	"strings"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
)

type dmlCounters struct {
	nMatched         int64
	nModified        int64
	nDeleted         int64
	nUpserted        int64
	hasMatchStats    bool
	hasDeleteStats   bool
	keysInserted     int64
	keysDeleted      int64
	hasKeyWriteStats bool
}

// observedOp is the normalized operation payload fed into queryProfileAccumulator.ingest by all
// four operation telemetry adapters (system.profile, $currentOp, structured JSON logs, and
// legacy 2.6-4.2 plain-text slow logs).
type observedOp struct {
	opType                string
	ns                    string
	redNS                 string
	planSummary           string
	cmd                   map[string]any
	metrics               map[string]any
	keysEx                int64
	docsEx                int64
	docsRet               int64
	hasDocsEx             bool
	redactor              *anonymize.Redactor
	isLegacyText          bool
	legacyUnfilteredCount bool
	legacyShape           commandShape
	legacyDML             dmlCounters
}

type structuredOpInput struct {
	csSource          string
	doc               map[string]any
	cmd               map[string]any
	origCmd           map[string]any
	ns                string
	opType            string
	planSummary       string
	targetDBSet       map[string]bool
	requireNonEmptyNS bool
	skipCmdWrapperDML bool
	extractCounters   bool
	redactor          *anonymize.Redactor
}

// ingestStructured normalizes filtering, bulkWrite namespace resolution, Change Stream usage
// detection, and scan counter extraction across system.profile, $currentOp, and JSON log adapters.
func (a *queryProfileAccumulator) ingestStructured(in structuredOpInput) {
	if isMirroredReadCmd(in.cmd) {
		return
	}
	isCS := isChangeStreamCommand(in.cmd) || isChangeStreamCommand(in.origCmd)
	ns := in.ns
	if in.opType == "bulkWrite" && (ns == "" || strings.HasPrefix(ns, "admin.")) {
		if bwNS := extractBulkWriteNamespace(in.cmd); bwNS != "" {
			ns = bwNS
		}
	}
	if a.checkCompatibility && in.opType == "renameCollection" && (ns == "" || strings.HasPrefix(ns, "admin.")) {
		if rcNS := extractRenameCollectionNamespace(in.cmd); rcNS != "" {
			ns = rcNS
		}
	}
	// MongoDB 4.4-8.0 emits both an outer "$cmd" wrapper line (with no q/u/planSummary/
	// nMatched/keysInserted) and an inner "type":"update"/"remove" line on "<db>.<coll>"
	// carrying full execution counters. Skip the empty outer "$cmd" wrapper to avoid
	// double-counting updates/deletes and misclassifying _id updates as non-_id scans.
	if in.skipCmdWrapperDML && strings.HasSuffix(ns, ".$cmd") && (in.opType == "update" || in.opType == "delete") {
		return
	}
	if len(in.targetDBSet) > 0 && ns != "" && !namespaceMatchesTargetDBs(ns, in.targetDBSet) {
		// Still allow cluster-wide admin.$cmd.aggregate Change Stream detection below.
		if !strings.HasPrefix(ns, "admin.") {
			return
		}
	}
	redNS := ""
	if ns != "" {
		redNS = in.redactor.Namespace(ns)
	}
	if !isInternalNamespace(ns) {
		a.csAcc.recordCommand(in.csSource, redNS, in.doc, in.cmd)
	}
	if isCS || in.opType == "" || isInternalNamespace(ns) {
		return
	}
	if in.requireNonEmptyNS && ns == "" {
		return
	}
	allowCompatAdmin := a.checkCompatibility && isCompatAdminCommand(in.opType)
	if strings.HasPrefix(ns, "admin.") && !allowCompatAdmin && (in.requireNonEmptyNS || in.opType != "bulkWrite") {
		return
	}
	if len(in.targetDBSet) > 0 && ns != "" && !namespaceMatchesTargetDBs(ns, in.targetDBSet) {
		if !(allowCompatAdmin && strings.HasPrefix(ns, "admin.")) {
			return
		}
	}
	if strings.Contains(strings.ToUpper(in.planSummary), "CHANGE_STREAM") {
		return
	}

	var keysEx, docsEx, docsRet int64
	var hasDocs bool
	if in.extractCounters {
		keysEx, docsEx, hasDocs, docsRet = extractScanCounters(in.doc)
	}

	a.ingest(observedOp{
		opType:      in.opType,
		ns:          ns,
		redNS:       redNS,
		planSummary: in.planSummary,
		cmd:         in.cmd,
		metrics:     in.doc,
		keysEx:      keysEx,
		docsEx:      docsEx,
		docsRet:     docsRet,
		hasDocsEx:   hasDocs,
		redactor:    in.redactor,
	})
}

// ingest is the single operation-routing funnel shared by system.profile, $currentOp,
// structured JSON logs, and legacy plain-text slow logs.
func (a *queryProfileAccumulator) ingest(op observedOp) {
	if op.opType == "" {
		return
	}
	a.summary.TotalSampledOps++
	a.summary.CommandsSeen[op.opType]++

	var shape commandShape
	if op.isLegacyText {
		shape = op.legacyShape
	} else if op.cmd != nil {
		shape = inspectCommandShape(op.cmd, a.summary.OperatorsSeen)
		if a.checkCompatibility {
			if a.summary.CommandOptionsSeen == nil {
				a.summary.CommandOptionsSeen = make(map[string]int)
			}
			recordUnsupportedCommandOptions(op.opType, op.cmd, a.summary.CommandOptionsSeen)
		}
	}

	switch op.opType {
	case "find", "aggregate":
		a.recordReadWithShape(op.redNS, op.planSummary, op.cmd, shape, op.keysEx, op.docsEx, op.docsRet, op.hasDocsEx)
		if op.opType == "aggregate" && op.cmd != nil {
			if outNS := extractAggregateWriteTargetNS(op.cmd, op.ns); outNS != "" {
				a.summary.WriteOpsByColl[op.redactor.Namespace(outNS)]++
			}
		}
	case "getMore":
		if strings.Contains(strings.ToUpper(op.planSummary), "COLLSCAN") {
			a.collDocsSum += op.docsEx
		} else {
			a.ixKeysSum += op.keysEx
			a.ixDocsSum += op.docsEx
		}
	case "count":
		planUpper := strings.ToUpper(op.planSummary)
		if !op.isLegacyText && isUnfilteredCountCommand(op.cmd) && op.docsEx == 0 {
			a.recordCount(op.redNS, op.keysEx, op.docsEx, true)
		} else if strings.Contains(planUpper, "COLLSCAN") || op.docsEx > 0 {
			a.recordReadWithShape(op.redNS, op.planSummary, op.cmd, shape, op.keysEx, op.docsEx, op.docsRet, op.hasDocsEx)
		} else {
			a.recordCount(op.redNS, op.keysEx, op.docsEx, op.isLegacyText && op.legacyUnfilteredCount)
		}
	case "distinct":
		planUpper := strings.ToUpper(strings.TrimSpace(op.planSummary))
		if isEOFPlan(planUpper, op.keysEx, op.docsEx) {
			a.recordReadWithShape(op.redNS, op.planSummary, op.cmd, shape, op.keysEx, op.docsEx, op.docsRet, op.hasDocsEx)
		} else if strings.Contains(planUpper, "DISTINCT_SCAN") {
			a.recordDistinctScan(op.redNS, op.keysEx, op.docsEx, op.docsRet)
		} else if op.docsEx > 0 || strings.Contains(planUpper, "COLLSCAN") {
			a.recordReadWithShape(op.redNS, op.planSummary, op.cmd, shape, op.keysEx, op.docsEx, op.docsRet, op.hasDocsEx)
		} else {
			a.recordDistinctScan(op.redNS, op.keysEx, op.docsEx, op.docsRet)
		}
	case "insert":
		if op.redNS != "" {
			a.summary.WriteOpsByColl[op.redNS]++
		}
	case "update", "delete", "findAndModify":
		var c dmlCounters
		if op.isLegacyText {
			c = op.legacyDML
		} else {
			c = extractDMLCounters(op.metrics, op.opType == "update" || op.opType == "findAndModify")
		}
		a.recordDML(dmlRecord{
			redNS:            op.redNS,
			verb:             op.opType,
			planSummary:      op.planSummary,
			cmd:              op.cmd,
			shape:            shape,
			keysEx:           op.keysEx,
			docsEx:           op.docsEx,
			nMatched:         c.nMatched,
			nModified:        c.nModified,
			nDeleted:         c.nDeleted,
			nUpserted:        c.nUpserted,
			hasMatchStats:    c.hasMatchStats,
			hasDeleteStats:   c.hasDeleteStats,
			keysInserted:     c.keysInserted,
			keysDeleted:      c.keysDeleted,
			hasKeyWriteStats: c.hasKeyWriteStats,
		})
	case "bulkWrite":
		hasUpdate, hasDelete, hasInsert := classifyBulkWriteOps(op.cmd)
		if hasUpdate || hasDelete {
			c := extractDMLCounters(op.metrics, false)
			verb := "update"
			if hasDelete && !hasUpdate {
				verb = "delete"
			}
			a.recordDML(dmlRecord{
				redNS:            op.redNS,
				verb:             verb,
				planSummary:      op.planSummary,
				cmd:              op.cmd,
				shape:            shape,
				keysEx:           op.keysEx,
				docsEx:           op.docsEx,
				nMatched:         c.nMatched,
				nModified:        c.nModified,
				nDeleted:         c.nDeleted,
				nUpserted:        c.nUpserted,
				hasMatchStats:    c.hasMatchStats,
				hasDeleteStats:   c.hasDeleteStats,
				keysInserted:     c.keysInserted,
				keysDeleted:      c.keysDeleted,
				hasKeyWriteStats: c.hasKeyWriteStats,
			})
		} else if hasInsert && op.redNS != "" {
			a.summary.WriteOpsByColl[op.redNS]++
		}
	}
}

func extractScanCounters(m map[string]any) (keysEx, docsEx int64, hasDocs bool, docsRet int64) {
	keysEx, hasKeys := jsonInt64Ok(m["keysExamined"])
	if !hasKeys {
		// MongoDB 2.6/3.0 used nscanned prior to keysExamined in 3.2.
		keysEx = jsonInt64(m["nscanned"])
	}
	docsEx, hasDocs = jsonInt64Ok(m["docsExamined"])
	if !hasDocs {
		// MongoDB 2.6/3.0 used nscannedObjects prior to docsExamined in 3.2.
		docsEx, hasDocs = jsonInt64Ok(m["nscannedObjects"])
	}
	docsRet = jsonInt64(m["nreturned"])
	return keysEx, docsEx, hasDocs, docsRet
}

func extractDMLCounters(metrics map[string]any, isSingleUpdate bool) dmlCounters {
	nMatched, hasM := extractMatchedCount(metrics)
	nModified, hasMod := extractModifiedCount(metrics)
	nDeleted, hasDel := extractDeletedCount(metrics)
	nUpserted := extractUpsertedCount(metrics, isSingleUpdate)
	keysIns, hasKI := jsonInt64Ok(metrics["keysInserted"])
	keysDel, hasKD := jsonInt64Ok(metrics["keysDeleted"])
	return dmlCounters{
		nMatched:         nMatched,
		nModified:        nModified,
		nDeleted:         nDeleted,
		nUpserted:        nUpserted,
		hasMatchStats:    hasM || hasMod,
		hasDeleteStats:   hasDel,
		keysInserted:     keysIns,
		keysDeleted:      keysDel,
		hasKeyWriteStats: hasKI || hasKD,
	}
}

// isCollectorClientOp reports whether a profiler, $currentOp, or log operation belongs to
// firesync assess itself so internal probe queries never pollute query profiles or Change Stream telemetry.
func isCollectorClientOp(doc map[string]any) bool {
	if doc == nil {
		return false
	}
	if isCollectorAppName(stringField(doc["appName"])) {
		return true
	}
	if cm, ok := doc["clientMetadata"].(map[string]any); ok {
		if appObj, ok := cm["application"].(map[string]any); ok {
			if isCollectorAppName(stringField(appObj["name"])) {
				return true
			}
		}
	}
	// MongoDB $currentOp idleCursor documents omit appName and clientMetadata; check the
	// embedded command/originatingCommand comment attached to collector probe cursors.
	if cmd, ok := doc["command"].(map[string]any); ok && isCollectorAppName(stringField(cmd["comment"])) {
		return true
	}
	if orig, ok := doc["originatingCommand"].(map[string]any); ok && isCollectorAppName(stringField(orig["comment"])) {
		return true
	}
	if cursor, ok := doc["cursor"].(map[string]any); ok {
		if orig, ok := cursor["originatingCommand"].(map[string]any); ok && isCollectorAppName(stringField(orig["comment"])) {
			return true
		}
	}
	return false
}

func isCollectorAppName(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	return strings.HasPrefix(lower, "firesync-assess") ||
		strings.HasPrefix(lower, "firesync-check") ||
		strings.HasPrefix(lower, "firesync-gather") ||
		strings.HasPrefix(lower, "mongo-gather")
}

func stringField(v any) string {
	s, _ := v.(string)
	return s
}

// extractProfileCommand extracts the command subdocument from a system.profile or currentOp entry,
// falling back to legacy MongoDB 2.6-4.2 top-level "query" and "updateobj" fields when "command" is absent.
func extractProfileCommand(doc map[string]any, op string) map[string]any {
	if cmd, ok := doc["command"].(map[string]any); ok && len(cmd) > 0 {
		return cmd
	}
	q, hasQ := doc["query"].(map[string]any)
	u, hasU := doc["updateobj"].(map[string]any)
	if !hasQ && !hasU {
		return nil
	}
	synth := make(map[string]any)
	switch op {
	case "query":
		synth["find"] = true
		if hasQ {
			synth["filter"] = q
		}
	case "update":
		synth["update"] = true
		if hasQ {
			synth["q"] = q
		}
		if hasU {
			synth["u"] = u
		}
	case "remove":
		synth["delete"] = true
		if hasQ {
			synth["q"] = q
		}
	default:
		if hasQ {
			synth["filter"] = q
		}
		if hasU {
			synth["u"] = u
		}
	}
	return synth
}

func inferProfileOpType(op string, cmd map[string]any, checkCompat bool) string {
	switch op {
	case "query":
		return "find"
	case "getmore":
		return "getMore"
	case "insert":
		return "insert"
	case "update":
		if cmd != nil && cmd["findAndModify"] != nil {
			return "findAndModify"
		}
		return "update"
	case "remove":
		return "delete"
	case "command":
		return detectCommandVerb(cmd, checkCompat)
	default:
		return detectCommandVerb(cmd, checkCompat)
	}
}

func inferLogOpType(cmd, attr map[string]any, checkCompat bool) string {
	if verb := detectCommandVerb(cmd, checkCompat); verb != "" {
		return verb
	}
	rawType, _ := attr["type"].(string)
	switch strings.ToLower(strings.TrimSpace(rawType)) {
	case "update":
		return "update"
	case "remove", "delete":
		return "delete"
	case "insert":
		return "insert"
	case "query":
		return "find"
	case "getmore":
		return "getMore"
	default:
		return ""
	}
}
