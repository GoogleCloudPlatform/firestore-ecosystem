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

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/scanner"
)

// commandShape summarizes all operator and modifier signals extracted in a single recursive walk
// over a MongoDB command tree, replacing repeated per-operator tree traversals.
type commandShape struct {
	hasTextOp      bool
	textSearchStr  string
	hasTextScore   bool
	hasGeoOp       bool
	hasShrinkOp    bool
	hasArrayIncrOp bool
}

func inspectCommandShape(cmd map[string]any, opsOut map[string]int) commandShape {
	var sh commandShape
	if cmd == nil {
		return sh
	}
	walkCommandShape(cmd, opsOut, &sh)
	return sh
}

func walkCommandShape(v any, opsOut map[string]int, sh *commandShape) {
	switch tv := v.(type) {
	case map[string]any:
		for k, val := range tv {
			if k == "$truncated" {
				continue
			}
			if len(k) > 0 && k[0] == '$' {
				// Only record allowlisted MongoDB MQL operators so $-prefixed customer field names
				// (MongoDB 5.0+) and Extended JSON wrappers ($oid, $date) never leak into operators_seen.
				if opsOut != nil && scanner.IsKnownMQLOperator(k) {
					opsOut[k]++
				}
				switch k {
				case "$text":
					sh.hasTextOp = true
					if sh.textSearchStr == "" {
						if textObj, ok := val.(map[string]any); ok {
							if s, ok := textObj["$search"].(string); ok {
								sh.textSearchStr = s
							}
						}
					}
				case "$meta":
					if s, ok := val.(string); ok && strings.EqualFold(s, "textScore") {
						sh.hasTextScore = true
					}
				case "$near", "$nearSphere", "$geoNear", "$geoWithin", "$geoIntersects":
					sh.hasGeoOp = true
				case "$unset":
					sh.hasShrinkOp = true
				case "$pull", "$pullAll", "$pop":
					sh.hasShrinkOp = true
					sh.hasArrayIncrOp = true
				case "$push", "$addToSet":
					sh.hasArrayIncrOp = true
				}
			}
			walkCommandShape(val, opsOut, sh)
		}
	case []any:
		for _, item := range tv {
			walkCommandShape(item, opsOut, sh)
		}
	}
}

func (sh *commandShape) recordLegacyOperatorToken(tok string) {
	switch tok {
	case "$text":
		sh.hasTextOp = true
	case "$near", "$nearSphere", "$geoNear", "$geoWithin", "$geoIntersects":
		sh.hasGeoOp = true
	case "$unset":
		sh.hasShrinkOp = true
	case "$pull", "$pullAll", "$pop":
		sh.hasShrinkOp = true
		sh.hasArrayIncrOp = true
	case "$push", "$addToSet":
		sh.hasArrayIncrOp = true
	}
}

// classifyPlanStages scans uppercase MongoDB execution stage tokens outside of brace-enclosed
// index key patterns (e.g. "FETCH, IXSCAN { context: 1 }") without allocating, so field names
// like "context", "textHash", or "geo_nearby" never trigger text or geo stage matches.
func classifyPlanStages(planUpper string) (hasTextStage, hasGeoStage bool) {
	depth := 0
	tokStart := -1
	flush := func(end int) {
		if tokStart < 0 {
			return
		}
		switch planUpper[tokStart:end] {
		case "TEXT", "TEXT_MATCH", "TEXT_OR":
			hasTextStage = true
		case "GEO_NEAR_2D", "GEO_NEAR_2DSPHERE", "GEOHAYSTACK", "S2_NEAR":
			hasGeoStage = true
		}
		tokStart = -1
	}
	for i := 0; i < len(planUpper); i++ {
		c := planUpper[i]
		switch c {
		case '{':
			flush(i)
			depth++
		case '}':
			if depth > 0 {
				depth--
			}
		default:
			if depth != 0 {
				continue
			}
			if (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' {
				if tokStart < 0 {
					tokStart = i
				}
			} else {
				flush(i)
			}
		}
	}
	flush(len(planUpper))
	return hasTextStage, hasGeoStage
}

func countTextSearchTermsFromString(s string) int {
	if s == "" {
		return 1
	}
	fields := strings.Fields(s)
	if len(fields) == 0 {
		return 1
	}
	return len(fields)
}

var baselineCommandVerbs = []string{
	// Note: "findAndModify" MUST precede "update" because findAndModify commands carry an
	// "update" modifier parameter alongside "findAndModify": "<collection>".
	"findAndModify", "bulkWrite",
	"find", "aggregate", "getMore", "count", "distinct",
	"insert", "update", "delete",
	"mapReduce", "group", "createIndexes", "collMod",
}

var compatExtraCommandVerbs = []string{
	"eval", "createView", "convertToCapped", "cloneCollectionAsCapped",
	"renameCollection", "reIndex", "dropDatabase", "parallelCollectionScan",
	"dbStats", "dataSize", "serverStatus",
	"killSessions", "killAllSessions", "killAllSessionsByPattern", "refreshSessions",
	"createUser", "dropUser", "createRole", "dropRole",
	"copydb", "filemd5", "killOp", "dbHash", "top", "create",
}

var compatAdminCommandVerbs = map[string]bool{
	"renameCollection":         true,
	"copydb":                   true,
	"killOp":                   true,
	"killSessions":             true,
	"killAllSessions":          true,
	"killAllSessionsByPattern": true,
	"refreshSessions":          true,
	"serverStatus":             true,
	"top":                      true,
	"createUser":               true,
	"dropUser":                 true,
	"createRole":               true,
	"dropRole":                 true,
}

func isCompatAdminCommand(opType string) bool {
	return compatAdminCommandVerbs[opType]
}

func extractRenameCollectionNamespace(cmd map[string]any) string {
	if cmd == nil {
		return ""
	}
	src, _ := cmd["renameCollection"].(string)
	src = strings.TrimSpace(src)
	if dot := strings.IndexByte(src, '.'); dot > 0 && dot < len(src)-1 {
		return src
	}
	return ""
}

func detectCommandVerb(cmd map[string]any, checkCompat bool) string {
	for _, k := range baselineCommandVerbs {
		if _, ok := cmd[k]; ok {
			return k
		}
	}
	if checkCompat {
		for _, k := range compatExtraCommandVerbs {
			if _, ok := cmd[k]; ok {
				return k
			}
		}
	}
	return ""
}

func hasNonSimpleCollationMap(v any) bool {
	m, ok := v.(map[string]any)
	if !ok || len(m) == 0 {
		return false
	}
	loc, _ := m["locale"].(string)
	return loc != "" && !strings.EqualFold(loc, "simple")
}

func isTruthyOption(v any) bool {
	b, ok := v.(bool)
	return ok && b
}

func isPresentNonEmptyOption(v any) bool {
	if v == nil {
		return false
	}
	switch tv := v.(type) {
	case map[string]any:
		return len(tv) > 0
	case []any:
		return len(tv) > 0
	case string:
		return tv != ""
	case bool:
		return tv
	default:
		return true
	}
}

// recordUnsupportedCommandOptions records strictly allowlisted "<verb>.<option>" keys for
// command fields documented as unsupported by Firestore Enterprise MongoDB compatibility.
// It stores zero option values or query literals and is called only when --compatibility is enabled.
func recordUnsupportedCommandOptions(verb string, cmd map[string]any, out map[string]int) {
	if cmd == nil || out == nil || verb == "" {
		return
	}
	switch verb {
	case "find":
		if hasNonSimpleCollationMap(cmd["collation"]) {
			out["find.collation"]++
		}
		for _, opt := range []string{"let", "min", "max"} {
			if isPresentNonEmptyOption(cmd[opt]) {
				out["find."+opt]++
			}
		}
		for _, opt := range []string{"returnKey", "showRecordId", "tailable", "oplogReplay", "noCursorTimeout", "awaitData", "allowPartialResults", "allowDiskUse", "allowDiskUsage"} {
			if isTruthyOption(cmd[opt]) {
				out["find."+opt]++
			}
		}
	case "aggregate":
		if hasNonSimpleCollationMap(cmd["collation"]) {
			out["aggregate.collation"]++
		}
		if isPresentNonEmptyOption(cmd["let"]) {
			out["aggregate.let"]++
		}
	case "update":
		if hasNonSimpleCollationMap(cmd["collation"]) {
			out["update.collation"]++
		}
		if arr, ok := cmd["updates"].([]any); ok {
			for _, item := range arr {
				if um, ok := item.(map[string]any); ok && hasNonSimpleCollationMap(um["collation"]) {
					out["update.collation"]++
				}
			}
		}
	case "delete":
		if hasNonSimpleCollationMap(cmd["collation"]) {
			out["delete.collation"]++
		}
		if arr, ok := cmd["deletes"].([]any); ok {
			for _, item := range arr {
				if dm, ok := item.(map[string]any); ok && hasNonSimpleCollationMap(dm["collation"]) {
					out["delete.collation"]++
				}
			}
		}
	case "findAndModify":
		if hasNonSimpleCollationMap(cmd["collation"]) {
			out["findAndModify.collation"]++
		}
		if isPresentNonEmptyOption(cmd["let"]) {
			out["findAndModify.let"]++
		}
	case "count":
		if hasNonSimpleCollationMap(cmd["collation"]) {
			out["count.collation"]++
		}
	case "distinct":
		if hasNonSimpleCollationMap(cmd["collation"]) {
			out["distinct.collation"]++
		}
	case "create":
		if hasNonSimpleCollationMap(cmd["collation"]) {
			out["create.collation"]++
		}
		if isTruthyOption(cmd["capped"]) {
			out["create.capped"]++
		}
		for _, opt := range []string{"timeseries", "clusteredIndex", "validator", "validationLevel", "validationAction", "storageEngine", "encryptedFields", "viewOn"} {
			if isPresentNonEmptyOption(cmd[opt]) {
				out["create."+opt]++
			}
		}
	}
}

func isExtendedJSONScalarMap(m map[string]any) bool {
	if len(m) != 1 {
		return false
	}
	for k := range m {
		switch k {
		case "$oid", "$date", "$binary", "$uuid", "$numberLong", "$numberInt", "$numberDouble", "$numberDecimal", "$timestamp":
			return true
		}
	}
	return false
}

func isIDOnlyMap(m map[string]any) bool {
	if len(m) != 1 {
		return false
	}
	idVal, ok := m["_id"]
	if !ok {
		return false
	}
	// Reject query-operator predicates like {"_id": {"$in": [...]}} or {"_id": {"$gt": ...}},
	// while allowing Extended JSON scalar wrappers (e.g. {"$oid": "..."}) and {"$eq": <scalar>}.
	if sub, isMap := idVal.(map[string]any); isMap {
		if isExtendedJSONScalarMap(sub) {
			return true
		}
		for k, v := range sub {
			if strings.HasPrefix(k, "$") {
				if len(sub) == 1 && k == "$eq" {
					if eqSub, eqIsMap := v.(map[string]any); eqIsMap && !isExtendedJSONScalarMap(eqSub) {
						for ek := range eqSub {
							if strings.HasPrefix(ek, "$") {
								return false
							}
						}
					}
					continue
				}
				return false
			}
		}
	}
	return true
}

// isIDPlanSummary recognizes primary-key _id execution plans across MongoDB 4.4-9.0+,
// including MongoDB 8.0+ Express plans (EXPRESS_IXSCAN { _id: 1 },
// EXPRESS_CLUSTERED_IXSCAN { _id: 1 }, EXPRESS_UPDATE, EXPRESS_DELETE).
func isIDPlanSummary(planUpper string) bool {
	if strings.Contains(planUpper, "IDHACK") ||
		strings.Contains(planUpper, "EXPRESS_UPDATE") ||
		strings.Contains(planUpper, "EXPRESS_DELETE") {
		return true
	}
	if strings.Contains(planUpper, "EXPRESS_IXSCAN") || strings.Contains(planUpper, "EXPRESS_CLUSTERED_IXSCAN") {
		return isSingleIDIndexPlan(planUpper)
	}
	return false
}

// isIDOnlyIXScan recognizes a single-document primary-key IXSCAN { _id: 1 } plan.
func isIDOnlyIXScan(planUpper string, keysEx, docsEx int64) bool {
	if keysEx > 1 || docsEx > 1 {
		return false
	}
	return strings.Contains(planUpper, "IXSCAN") && isSingleIDIndexPlan(planUpper)
}

func isSingleIDIndexPlan(planUpper string) bool {
	start := strings.Index(planUpper, "{")
	end := strings.Index(planUpper, "}")
	if start < 0 || end <= start {
		return false
	}
	inner := strings.TrimSpace(planUpper[start+1 : end])
	if strings.Contains(inner, ",") {
		return false
	}
	return strings.HasPrefix(inner, "_ID:") || strings.HasPrefix(inner, "_ID :")
}

// isIDInMap reports whether m is strictly {"_id": {"$in": [...]}} with no other filter fields.
func isIDInMap(m map[string]any) bool {
	if len(m) != 1 {
		return false
	}
	idVal, ok := m["_id"]
	if !ok {
		return false
	}
	sub, isMap := idVal.(map[string]any)
	if !isMap || len(sub) != 1 {
		return false
	}
	_, hasIn := sub["$in"]
	return hasIn
}

// isAllIDOrIDInDML inspects ALL filter documents across direct DML commands (q/query/filter),
// batched updates[]/deletes[] arrays, and MongoDB 8.0+ bulkWrite ops[]. It returns:
//   - hasFilter: whether at least one filter subdocument was present
//   - allIDOnly: every filter is a single-document _id equality predicate
//   - allIDOrIDIn: every filter is either single-document _id equality or {"_id": {"$in": [...]}}
//   - hasIDIn: at least one filter uses {"_id": {"$in": [...]}}
func isAllIDOrIDInDML(cmd map[string]any) (hasFilter, allIDOnly, allIDOrIDIn, hasIDIn bool) {
	if cmd == nil {
		return false, false, false, false
	}
	evalFilter := func(q map[string]any) (idOnly, idIn bool) {
		if q == nil {
			return false, false
		}
		if isIDOnlyMap(q) {
			return true, false
		}
		if isIDInMap(q) {
			return false, true
		}
		return false, false
	}
	for _, key := range []string{"q", "query", "filter"} {
		if q, ok := cmd[key].(map[string]any); ok {
			idOnly, idIn := evalFilter(q)
			return true, idOnly, idOnly || idIn, idIn
		}
	}
	for _, batchKey := range []string{"updates", "deletes"} {
		if arr, ok := cmd[batchKey].([]any); ok && len(arr) > 0 {
			sawElem := false
			allOnly := true
			allIDOrIn := true
			anyIn := false
			for _, rawItem := range arr {
				item, ok := rawItem.(map[string]any)
				if !ok {
					continue
				}
				sawElem = true
				q, hasQ := item["q"].(map[string]any)
				if !hasQ {
					q, hasQ = item["filter"].(map[string]any)
				}
				if !hasQ {
					return true, false, false, anyIn
				}
				idOnly, idIn := evalFilter(q)
				if !idOnly {
					allOnly = false
				}
				if idIn {
					anyIn = true
				}
				if !idOnly && !idIn {
					allIDOrIn = false
				}
			}
			if sawElem {
				return true, allOnly, allIDOrIn, anyIn
			}
		}
	}
	if ops, ok := cmd["ops"].([]any); ok && len(ops) > 0 {
		sawDML := false
		allOnly := true
		allIDOrIn := true
		anyIn := false
		for _, rawOp := range ops {
			opMap, ok := rawOp.(map[string]any)
			if !ok {
				continue
			}
			if _, isInsert := opMap["insert"]; isInsert {
				continue
			}
			sawDML = true
			f, hasF := opMap["filter"].(map[string]any)
			if !hasF {
				f, hasF = opMap["q"].(map[string]any)
			}
			if !hasF {
				return true, false, false, anyIn
			}
			idOnly, idIn := evalFilter(f)
			if !idOnly {
				allOnly = false
			}
			if idIn {
				anyIn = true
			}
			if !idOnly && !idIn {
				allIDOrIn = false
			}
		}
		if sawDML {
			return true, allOnly, allIDOrIn, anyIn
		}
	}
	return false, false, false, false
}

// isFailedOp reports whether a MongoDB JSON log attr or system.profile document represents
// a failed/errored command (non-zero errCode or explicit ok == 0).
func isFailedOp(m map[string]any) bool {
	if m == nil {
		return false
	}
	if ec, ok := jsonInt64Ok(m["errCode"]); ok && ec != 0 {
		return true
	}
	if okVal, hasOK := jsonInt64Ok(m["ok"]); hasOK && okVal == 0 {
		return true
	}
	return false
}

// isMirroredReadCmd reports whether a MongoDB command is an internal replica-set mirrored read
// (MongoDB 4.4+ mirrorReads cache-warming traffic mirrored from primary to secondaries with
// "mirrored": true).
func isMirroredReadCmd(cmd map[string]any) bool {
	if cmd == nil {
		return false
	}
	mirrored, ok := cmd["mirrored"].(bool)
	return ok && mirrored
}

// isChangeStreamCommand reports whether cmd is an aggregate pipeline starting with $changeStream.
func isChangeStreamCommand(cmd map[string]any) bool {
	if cmd == nil {
		return false
	}
	pipe, ok := cmd["pipeline"].([]any)
	if !ok || len(pipe) == 0 {
		return false
	}
	first, ok := pipe[0].(map[string]any)
	if !ok {
		return false
	}
	_, hasCS := first["$changeStream"]
	return hasCS
}

// isEOFPlan reports whether a plan summary represents an immediate empty EOF plan with zero work.
func isEOFPlan(planUpper string, keysEx, docsEx int64) bool {
	return (planUpper == "EOF" || strings.HasPrefix(planUpper, "EOF ")) && keysEx == 0 && docsEx == 0
}

// isUnfilteredCountCommand reports whether a count command or countDocuments aggregate has no
// query filter (or an empty filter document {}) and no limit/skip bounds, which MongoDB answers
// from collection metadata with keysExamined=0 and docsExamined=0.
func isUnfilteredCountCommand(cmd map[string]any) bool {
	if cmd == nil {
		return false
	}
	if _, isCount := cmd["count"]; isCount {
		if lim, ok := jsonInt64Ok(cmd["limit"]); ok && lim > 0 {
			return false
		}
		if sk, ok := jsonInt64Ok(cmd["skip"]); ok && sk > 0 {
			return false
		}
		q, hasQ := cmd["query"]
		if !hasQ || q == nil {
			return true
		}
		if qm, ok := q.(map[string]any); ok {
			return len(qm) == 0
		}
		return false
	}
	if _, isAgg := cmd["aggregate"]; isAgg {
		pipe, ok := cmd["pipeline"].([]any)
		if !ok {
			return false
		}
		for _, rawStage := range pipe {
			stage, ok := rawStage.(map[string]any)
			if !ok {
				continue
			}
			if _, hasLimit := stage["$limit"]; hasLimit {
				return false
			}
			if _, hasSkip := stage["$skip"]; hasSkip {
				return false
			}
			if m, hasMatch := stage["$match"]; hasMatch {
				if mm, ok := m.(map[string]any); !ok || len(mm) > 0 {
					return false
				}
			}
		}
		return true
	}
	return false
}

// extractAggregateWriteTargetNS returns the target "db.coll" namespace if an aggregate pipeline
// ends with an $out or $merge stage, or "" otherwise.
func extractAggregateWriteTargetNS(cmd map[string]any, sourceNS string) string {
	if cmd == nil {
		return ""
	}
	pipe, ok := cmd["pipeline"].([]any)
	if !ok || len(pipe) == 0 {
		return ""
	}
	sourceDB := ""
	if dot := strings.IndexByte(sourceNS, '.'); dot > 0 {
		sourceDB = sourceNS[:dot]
	}
	last, ok := pipe[len(pipe)-1].(map[string]any)
	if !ok {
		return ""
	}
	if outVal, hasOut := last["$out"]; hasOut {
		switch tv := outVal.(type) {
		case string:
			if tv != "" && sourceDB != "" {
				return sourceDB + "." + tv
			}
		case map[string]any:
			db, _ := tv["db"].(string)
			coll, _ := tv["coll"].(string)
			if db == "" {
				db = sourceDB
			}
			if db != "" && coll != "" {
				return db + "." + coll
			}
		}
		return sourceNS
	}
	if mergeVal, hasMerge := last["$merge"]; hasMerge {
		if mm, ok := mergeVal.(map[string]any); ok {
			switch into := mm["into"].(type) {
			case string:
				if into != "" && sourceDB != "" {
					return sourceDB + "." + into
				}
			case map[string]any:
				db, _ := into["db"].(string)
				coll, _ := into["coll"].(string)
				if db == "" {
					db = sourceDB
				}
				if db != "" && coll != "" {
					return db + "." + coll
				}
			}
		}
		return sourceNS
	}
	return ""
}

func isFindAndModifyRemove(cmd map[string]any) bool {
	if cmd == nil {
		return false
	}
	rm, ok := cmd["remove"].(bool)
	return ok && rm
}

func extractBulkWriteNamespace(cmd map[string]any) string {
	nsInfo, ok := cmd["nsInfo"].([]any)
	if !ok {
		return ""
	}
	for _, item := range nsInfo {
		if m, ok := item.(map[string]any); ok {
			if ns, ok := m["ns"].(string); ok && ns != "" {
				return ns
			}
		}
	}
	return ""
}

func classifyBulkWriteOps(cmd map[string]any) (hasUpdate, hasDelete, hasInsert bool) {
	ops, ok := cmd["ops"].([]any)
	if !ok {
		return false, false, false
	}
	for _, rawOp := range ops {
		opMap, ok := rawOp.(map[string]any)
		if !ok {
			continue
		}
		if _, ok := opMap["update"]; ok {
			hasUpdate = true
		}
		if _, ok := opMap["delete"]; ok {
			hasDelete = true
		}
		if _, ok := opMap["insert"]; ok {
			hasInsert = true
		}
	}
	return hasUpdate, hasDelete, hasInsert
}

func extractMatchedCount(m map[string]any) (int64, bool) {
	if v, ok := jsonInt64Ok(m["nMatched"]); ok {
		return v, true
	}
	return jsonInt64Ok(m["nmatched"])
}

func extractModifiedCount(m map[string]any) (int64, bool) {
	if v, ok := jsonInt64Ok(m["nModified"]); ok {
		return v, true
	}
	return jsonInt64Ok(m["nmodified"])
}

func extractDeletedCount(m map[string]any) (int64, bool) {
	if v, ok := jsonInt64Ok(m["ndeleted"]); ok {
		return v, true
	}
	return jsonInt64Ok(m["nDeleted"])
}

func extractUpsertedCount(m map[string]any, isSingleUpdate bool) int64 {
	if v, ok := jsonInt64Ok(m["nUpserted"]); ok && v > 0 {
		return v
	}
	if v, ok := jsonInt64Ok(m["nupserted"]); ok && v > 0 {
		return v
	}
	// MongoDB 4.4 system.profile emits top-level boolean "upsert": true when an update
	// with upsert:true actually inserted a new document.
	if u, ok := m["upsert"].(bool); ok && u {
		return 1
	}
	// MongoDB 3.6-4.4 update entries may report upserted documents via ninserted/nInserted.
	if isSingleUpdate {
		if v, ok := jsonInt64Ok(m["ninserted"]); ok && v > 0 {
			return v
		}
		if v, ok := jsonInt64Ok(m["nInserted"]); ok && v > 0 {
			return v
		}
	}
	if u, ok := m["upserted"]; ok && u != nil {
		switch tv := u.(type) {
		case bool:
			if tv {
				return 1
			}
		case []any:
			if len(tv) > 0 {
				return int64(len(tv))
			}
		case string:
			if tv != "" && tv != "false" && tv != "null" {
				return 1
			}
		default:
			if n, ok := jsonInt64Ok(tv); ok {
				if n > 0 {
					return n
				}
				return 0
			}
			return 1
		}
	}
	return 0
}

// isCountAggregateCommand detects true count-only aggregation pipelines: either a $count stage
// or a $group stage with a constant _id (no "$field" or "$expr" references) whose accumulators
// are exclusively { $sum: 1 }. Document-scanning rollups like {$group: {_id: "$region", total: {$sum: "$amount"}}}
// return false so they are classified as IXSCAN/COLLSCAN instead of count_only.
func isCountAggregateCommand(cmd map[string]any) bool {
	if cmd == nil || cmd["aggregate"] == nil {
		return false
	}
	pipeline, ok := cmd["pipeline"].([]any)
	if !ok || len(pipeline) == 0 {
		return false
	}
	hasCountStage := false
	for _, rawStage := range pipeline {
		stage, ok := rawStage.(map[string]any)
		if !ok || len(stage) != 1 {
			return false
		}
		for k, v := range stage {
			switch k {
			case "$match", "$skip", "$limit", "$project":
				continue
			case "$count":
				if s, ok := v.(string); !ok || s == "" {
					return false
				}
				hasCountStage = true
			case "$group":
				grp, ok := v.(map[string]any)
				if !ok || !isCountOnlyGroupStage(grp) {
					return false
				}
				hasCountStage = true
			default:
				return false
			}
		}
	}
	return hasCountStage
}

func isCountOnlyGroupStage(grp map[string]any) bool {
	idVal, hasID := grp["_id"]
	if !hasID || !isConstantGroupID(idVal) {
		return false
	}
	accumCount := 0
	for k, v := range grp {
		if k == "_id" {
			continue
		}
		accMap, ok := v.(map[string]any)
		if !ok || len(accMap) != 1 {
			return false
		}
		sumVal, hasSum := accMap["$sum"]
		if !hasSum || !isNumericOne(sumVal) {
			return false
		}
		accumCount++
	}
	return accumCount > 0
}

func isConstantGroupID(v any) bool {
	switch tv := v.(type) {
	case nil, bool, int, int32, int64, float32, float64:
		return true
	case string:
		return !strings.HasPrefix(tv, "$")
	case map[string]any:
		return !containsDollarExpr(tv)
	case []any:
		return !containsDollarExpr(tv)
	default:
		return false
	}
}

func containsDollarExpr(v any) bool {
	switch tv := v.(type) {
	case string:
		return strings.HasPrefix(tv, "$")
	case map[string]any:
		for k, val := range tv {
			if strings.HasPrefix(k, "$") || containsDollarExpr(val) {
				return true
			}
		}
	case []any:
		for _, item := range tv {
			if containsDollarExpr(item) {
				return true
			}
		}
	}
	return false
}

func isNumericOne(v any) bool {
	switch n := v.(type) {
	case int:
		return n == 1
	case int32:
		return n == 1
	case int64:
		return n == 1
	case float32:
		return n == 1
	case float64:
		return n == 1
	default:
		return false
	}
}

func jsonInt64(v any) int64 {
	n, _ := jsonInt64Ok(v)
	return n
}

func jsonInt64Ok(v any) (int64, bool) {
	switch n := v.(type) {
	case float64:
		return int64(n), true
	case int64:
		return n, true
	case int32:
		return int64(n), true
	case int:
		return int64(n), true
	}
	return 0, false
}
