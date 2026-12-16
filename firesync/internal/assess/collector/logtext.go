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
	"regexp"
	"strconv"
	"strings"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/scanner"
)

var (
	reLegacyLogHeader   = regexp.MustCompile(`\]\s+(command|query|getmore|update|remove|insert)\s+([A-Za-z0-9_.-]+\.[A-Za-z0-9_.$-]+)\s+`)
	reLegacyCommandVerb = regexp.MustCompile(`\bcommand:\s+([A-Za-z][A-Za-z0-9_]*)\b`)
	reLegacyPlanSummary = regexp.MustCompile(`planSummary:\s*([A-Z_]+(?:\s*\{[^}]*\})?)`)
	reLegacyKVInt       = regexp.MustCompile(`\b(keysExamined|docsExamined|nscanned|nscannedObjects|nreturned|nMatched|nmatched|nModified|nmodified|ndeleted|nDeleted|nUpserted|nupserted|keysInserted|keysDeleted|errCode):(\d+)`)
	reLegacyDollarOp    = regexp.MustCompile(`(\$\$?[a-zA-Z][a-zA-Z0-9_]*)`)
)

func toVerbSet(verbs []string) map[string]bool {
	m := make(map[string]bool, len(verbs))
	for _, v := range verbs {
		m[v] = true
	}
	return m
}

var (
	allowedLegacyCommandVerbs       = toVerbSet(baselineCommandVerbs)
	allowedLegacyCompatCommandVerbs = toVerbSet(compatExtraCommandVerbs)
)

// parseLegacyPlainTextLogLine extracts zero-PII plan/scan telemetry from MongoDB 2.6-4.2
// unstructured plain-text slow-query log lines (prior to MongoDB 4.4 JSON logv2).
func parseLegacyPlainTextLogLine(line string, acc *queryProfileAccumulator, redactor *anonymize.Redactor, targetDBSet map[string]bool) {
	if isLegacyCollectorAppName(line) {
		return
	}
	if strings.Contains(line, "$changeStream") || strings.Contains(line, "CHANGE_STREAM") {
		if mIdx := reLegacyLogHeader.FindStringSubmatchIndex(line); len(mIdx) >= 6 {
			ns := strings.TrimSpace(line[mIdx[4]:mIdx[5]])
			if ns != "" && !isInternalNamespace(ns) {
				if namespaceMatchesTargetDBs(ns, targetDBSet) || strings.HasPrefix(ns, "admin.") {
					acc.csAcc.recordStage("mongodb_log", redactor.Namespace(ns), extractLegacyChangeStreamOpts(line))
				}
			}
		}
		return
	}
	hasExecMetrics := strings.Contains(line, "planSummary:") ||
		strings.Contains(line, "keysExamined:") ||
		strings.Contains(line, "docsExamined:") ||
		strings.Contains(line, "nscanned:") ||
		strings.Contains(line, "nMatched:") ||
		strings.Contains(line, "ndeleted:") ||
		strings.Contains(line, "nUpserted:") ||
		strings.Contains(line, "nupserted:")
	if !hasExecMetrics && !(acc.checkCompatibility && strings.Contains(line, "command:")) {
		return
	}
	mIdx := reLegacyLogHeader.FindStringSubmatchIndex(line)
	if len(mIdx) < 6 {
		return
	}
	rawOp := strings.ToLower(strings.TrimSpace(line[mIdx[2]:mIdx[3]]))
	ns := strings.TrimSpace(line[mIdx[4]:mIdx[5]])
	// Only inspect the log preamble before the first '{' for "command: <verb>", and restrict
	// to allowlisted MongoDB verbs so customer query literals can never leak into CommandsSeen.
	preamble := line[mIdx[1]:]
	if brace := strings.IndexByte(preamble, '{'); brace >= 0 {
		preamble = preamble[:brace]
	}
	cmdVerb := ""
	if cm := reLegacyCommandVerb.FindStringSubmatch(preamble); len(cm) >= 2 {
		candidate := strings.TrimSpace(cm[1])
		if allowedLegacyCommandVerbs[candidate] || (acc.checkCompatibility && allowedLegacyCompatCommandVerbs[candidate]) {
			cmdVerb = candidate
		}
	}
	if !hasExecMetrics && !(acc.checkCompatibility && allowedLegacyCompatCommandVerbs[cmdVerb]) {
		return
	}
	allowCompatAdmin := acc.checkCompatibility && isCompatAdminCommand(cmdVerb) && strings.HasPrefix(ns, "admin.")
	if ns == "" || isInternalNamespace(ns) || (strings.HasPrefix(ns, "admin.") && !allowCompatAdmin) {
		return
	}
	if !allowCompatAdmin && !namespaceMatchesTargetDBs(ns, targetDBSet) {
		return
	}
	vals := make(map[string]int64)
	for _, kv := range reLegacyKVInt.FindAllStringSubmatch(line, -1) {
		if n, err := strconv.ParseInt(kv[2], 10, 64); err == nil {
			vals[kv[1]] = n
		}
	}
	if errCode, hasErr := vals["errCode"]; hasErr && errCode != 0 {
		return
	}
	redNS := redactor.Namespace(ns)

	var planSummary string
	if pm := reLegacyPlanSummary.FindStringSubmatch(line); len(pm) >= 2 {
		planSummary = strings.TrimSpace(pm[1])
	}

	keysEx, hasKeys := vals["keysExamined"]
	if !hasKeys {
		keysEx = vals["nscanned"]
	}
	docsEx, hasDocs := vals["docsExamined"]
	if !hasDocs {
		docsEx, hasDocs = vals["nscannedObjects"]
	}
	docsRet := vals["nreturned"]

	opType := cmdVerb
	if opType == "" {
		switch rawOp {
		case "query":
			opType = "find"
		case "getmore":
			opType = "getMore"
		case "remove":
			opType = "delete"
		case "command":
			return
		default:
			opType = rawOp
		}
	}

	// Only record allowlisted MongoDB MQL operators so arbitrary $tokens in customer string
	// literals (e.g. passwords or currency tokens) can never leak from plain-text logs.
	var shape commandShape
	for _, om := range reLegacyDollarOp.FindAllStringSubmatch(line, -1) {
		tok := om[1]
		if !scanner.IsKnownMQLOperator(tok) {
			continue
		}
		acc.summary.OperatorsSeen[tok]++
		shape.recordLegacyOperatorToken(tok)
	}

	unfilteredCount := opType == "count" &&
		(!strings.Contains(line, "query:") || strings.Contains(line, "query: {}") || strings.Contains(line, "query: { }")) &&
		!strings.Contains(line, "limit:") && !strings.Contains(line, "skip:")

	acc.ingest(observedOp{
		opType:                opType,
		ns:                    ns,
		redNS:                 redNS,
		planSummary:           planSummary,
		keysEx:                keysEx,
		docsEx:                docsEx,
		docsRet:               docsRet,
		hasDocsEx:             hasDocs,
		redactor:              redactor,
		isLegacyText:          true,
		legacyUnfilteredCount: unfilteredCount,
		legacyShape:           shape,
		legacyDML:             extractLegacyDMLCounters(vals),
	})
}

func extractLegacyDMLCounters(vals map[string]int64) dmlCounters {
	nMatched, hasM := vals["nMatched"]
	if !hasM {
		nMatched, hasM = vals["nmatched"]
	}
	nModified, hasMod := vals["nModified"]
	if !hasMod {
		nModified, hasMod = vals["nmodified"]
	}
	nDeleted, hasDel := vals["ndeleted"]
	if !hasDel {
		nDeleted, hasDel = vals["nDeleted"]
	}
	nUpserted, hasUps := vals["nUpserted"]
	if !hasUps {
		nUpserted = vals["nupserted"]
	}
	keysIns, hasKI := vals["keysInserted"]
	keysDel, hasKD := vals["keysDeleted"]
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
