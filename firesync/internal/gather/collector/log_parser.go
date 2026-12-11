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
	"bufio"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/scanner"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/gather/schema"
)

const (
	maxQuerySamplesRetained = 2000
	maxLogLineBytes         = 4 * 1024 * 1024 // 4 MiB max single log line before skipping
)

// ParseMongoDBLogFile ingests offline MongoDB structured JSON logs (4.4-9.0+) and legacy
// plain-text slow-query logs (2.6-4.2, .log or .gz, including MongoDB Atlas mongodb.gz logs)
// to extract query execution plans, scan counters, DML match/modify/shrink signals, and
// MQL operators with ZERO PII persisted.
func ParseMongoDBLogFile(path string, redactor *anonymize.Redactor) (schema.QueryProfileCapture, error) {
	prof, _, err := parseMongoDBLogFileWithCSForDBs(path, redactor, nil)
	return prof, err
}

// ParseMongoDBLogFileWithCS parses an offline MongoDB .log or .gz file and returns both
// QueryProfileCapture and any detected customer ChangeStreamUsageCapture.
func ParseMongoDBLogFileWithCS(path string, redactor *anonymize.Redactor) (schema.QueryProfileCapture, *schema.ChangeStreamUsageCapture, error) {
	return parseMongoDBLogFileWithCSForDBs(path, redactor, nil)
}

func parseMongoDBLogFileWithCSForDBs(path string, redactor *anonymize.Redactor, targetDBs []string) (schema.QueryProfileCapture, *schema.ChangeStreamUsageCapture, error) {
	cleanPath := filepath.Clean(path)
	displayPath := cleanPath
	var pathRepl map[string]string
	if redactor != nil && redactor.Enabled() {
		displayPath = redactor.Path(cleanPath)
		pathRepl = map[string]string{path: displayPath, cleanPath: displayPath}
	}
	f, err := os.Open(cleanPath)
	if err != nil {
		if pathRepl != nil {
			return schema.QueryProfileCapture{}, nil, fmt.Errorf("open MongoDB log file %q: %s", displayPath, redactor.SanitizeWarning(err.Error(), pathRepl))
		}
		return schema.QueryProfileCapture{}, nil, fmt.Errorf("open MongoDB log file %q: %w", cleanPath, err)
	}
	defer f.Close()

	var reader io.Reader = f
	if strings.HasSuffix(strings.ToLower(cleanPath), ".gz") {
		gz, err := gzip.NewReader(f)
		if err != nil {
			if pathRepl != nil {
				return schema.QueryProfileCapture{}, nil, fmt.Errorf("open gzip log %q: %s", displayPath, redactor.SanitizeWarning(err.Error(), pathRepl))
			}
			return schema.QueryProfileCapture{}, nil, fmt.Errorf("open gzip log %q: %w", cleanPath, err)
		}
		defer gz.Close()
		reader = gz
	}

	return parseMongoDBLogReaderWithCSForDBs(reader, redactor, targetDBs)
}

type queryProfileAccumulator struct {
	summary              schema.QueryProfileCapture
	csAcc                *changeStreamUsageAccumulator
	ixKeysSum            int64
	ixDocsSum            int64
	collDocsSum          int64
	countKeysSum         int64
	distinctKeysSum      int64
	textKeysSum          int64
	textDocsSum          int64
	textTermsSum         int64
	textScoredCount      int
	geoKeysSum           int64
	geoDocsSum           int64
	dmlNonIDKeysSum      int64
	dmlNonIDDocsSum      int64
	dmlKeysInsertedSum   int64
	dmlKeysDeletedSum    int64
	dmlKeyWriteDocWeight int64
	dmlModifiedDocWeight int64
	collScanNamespaces   map[string]bool
	sampleSeen           int
	rng                  *rand.Rand
}

func newQueryProfileAccumulator(source string) *queryProfileAccumulator {
	return &queryProfileAccumulator{
		summary: schema.QueryProfileCapture{
			Source:         source,
			OperatorsSeen:  make(map[string]int),
			CommandsSeen:   make(map[string]int),
			ReadOpsByColl:  make(map[string]int),
			WriteOpsByColl: make(map[string]int),
		},
		csAcc:              newChangeStreamUsageAccumulator(),
		collScanNamespaces: make(map[string]bool),
		rng:                rand.New(rand.NewSource(20261121)),
	}
}

func (a *queryProfileAccumulator) recordSample(s schema.QueryScanSample) {
	a.sampleSeen++
	if len(a.summary.QuerySamples) < maxQuerySamplesRetained {
		a.summary.QuerySamples = append(a.summary.QuerySamples, s)
		return
	}
	// Deterministic reservoir sampling (Algorithm R) so earlier databases or log
	// segments never starve later databases when total read samples exceed 2,000.
	j := a.rng.Intn(a.sampleSeen)
	if j < maxQuerySamplesRetained {
		a.summary.QuerySamples[j] = s
	}
}

func (a *queryProfileAccumulator) recordCount(redNS string, keysEx, docsEx int64, isUnfiltered bool) {
	if redNS != "" {
		a.summary.ReadOpsByColl[redNS]++
	}
	a.summary.CountOnlyCount++
	k := keysEx + docsEx
	if k < 0 {
		k = 0
	}
	if isUnfiltered {
		a.summary.UnfilteredCountOnlyCount++
	} else {
		a.countKeysSum += k
	}
	a.recordSample(schema.QueryScanSample{
		Namespace:         redNS,
		PlanType:          "count_only",
		KeysExamined:      k,
		DocsExamined:      docsEx,
		DocsReturned:      1,
		IsUnfilteredCount: isUnfiltered,
	})
}

func (a *queryProfileAccumulator) recordDistinctScan(redNS string, keysEx, docsEx, docsRet int64) {
	if redNS != "" {
		a.summary.ReadOpsByColl[redNS]++
	}
	a.summary.DistinctScanCount++
	k := keysEx
	if k < 1 {
		k = 1
	}
	a.distinctKeysSum += k
	a.recordSample(schema.QueryScanSample{
		Namespace:    redNS,
		PlanType:     "distinct_scan",
		KeysExamined: k,
		DocsExamined: docsEx,
		DocsReturned: docsRet,
	})
}

func (a *queryProfileAccumulator) recordReadWithDocsKnown(redNS, planSummary string, cmd map[string]any, keysEx, docsEx, docsRet int64, hasDocsEx bool) {
	planUpper := strings.ToUpper(strings.TrimSpace(planSummary))
	if strings.Contains(planUpper, "DISTINCT_SCAN") {
		a.recordDistinctScan(redNS, keysEx, docsEx, docsRet)
		return
	}
	if isCountAggregateCommand(cmd) {
		unfiltered := isUnfilteredCountCommand(cmd)
		if unfiltered {
			// Modern MongoDB drivers implement countDocuments({}) as an aggregate
			// [{$match:{}},{$group:{_id:1,n:{$sum:1}}}] which executes a COLLSCAN with
			// docsExamined > 0; record it as an unfiltered count rather than a general collscan.
			a.recordCount(redNS, keysEx, docsEx, true)
			return
		}
		if !strings.Contains(planUpper, "COLLSCAN") && docsEx == 0 {
			a.recordCount(redNS, keysEx, docsEx, false)
			return
		}
		// Filtered countDocuments executing COLLSCAN or fetching documents falls through
		// to collscan/ixscan so full document scans are recorded accurately.
	} else if strings.Contains(planUpper, "COUNT_SCAN") && docsEx == 0 {
		a.recordCount(redNS, keysEx, docsEx, isUnfilteredCountCommand(cmd))
		return
	}
	if redNS != "" {
		a.summary.ReadOpsByColl[redNS]++
	}
	filterObj, _ := cmd["filter"].(map[string]any)

	if isTextQuery(planUpper, cmd) {
		a.summary.TextSearchCount++
		a.textKeysSum += keysEx
		a.textDocsSum += docsEx
		terms := countTextSearchTerms(cmd)
		scored := hasTextScoreProjectionOrSort(cmd)
		a.textTermsSum += int64(terms)
		if scored {
			a.textScoredCount++
		}
		a.recordSample(schema.QueryScanSample{
			Namespace:    redNS,
			PlanType:     "text_search",
			KeysExamined: keysEx,
			DocsExamined: docsEx,
			DocsReturned: docsRet,
			TextTerms:    terms,
			TextScored:   scored,
		})
		return
	}

	if isGeoQuery(planUpper, cmd) {
		a.summary.GeoSearchCount++
		a.geoKeysSum += keysEx
		a.geoDocsSum += docsEx
		a.recordSample(schema.QueryScanSample{
			Namespace:    redNS,
			PlanType:     "geo_search",
			KeysExamined: keysEx,
			DocsExamined: docsEx,
			DocsReturned: docsRet,
		})
		return
	}

	if (planUpper == "EOF" || strings.HasPrefix(planUpper, "EOF ")) && keysEx == 0 && docsEx == 0 {
		a.summary.PointLookupCount++
		a.recordSample(schema.QueryScanSample{
			Namespace:    redNS,
			PlanType:     "point_lookup",
			KeysExamined: 0,
			DocsExamined: 0,
			DocsReturned: docsRet,
		})
		return
	}

	if (isIDPlanSummary(planUpper) && keysEx <= 1 && docsEx <= 1) || isIDOnlyIXScan(planUpper, keysEx, docsEx) || (isIDOnlyMap(filterObj) && keysEx <= 1 && docsEx <= 1) {
		a.summary.PointLookupCount++
		a.recordSample(schema.QueryScanSample{
			Namespace:    redNS,
			PlanType:     "point_lookup",
			KeysExamined: keysEx,
			DocsExamined: docsEx,
			DocsReturned: docsRet,
		})
		return
	}

	if strings.Contains(planUpper, "COLLSCAN") {
		a.summary.CollScanCount++
		d := docsEx
		if d < 0 {
			d = 0
		}
		if d == 0 && !hasDocsEx {
			d = 100
		}
		a.collDocsSum += d
		if redNS != "" {
			a.collScanNamespaces[redNS] = true
		}
		a.recordSample(schema.QueryScanSample{
			Namespace:    redNS,
			PlanType:     "collscan",
			KeysExamined: keysEx,
			DocsExamined: d,
			DocsReturned: docsRet,
		})
		return
	}

	a.summary.IXScanCount++
	a.ixKeysSum += keysEx
	a.ixDocsSum += docsEx
	a.recordSample(schema.QueryScanSample{
		Namespace:    redNS,
		PlanType:     "ixscan",
		KeysExamined: keysEx,
		DocsExamined: docsEx,
		DocsReturned: docsRet,
	})
}

type dmlRecord struct {
	redNS            string
	verb             string
	planSummary      string
	cmd              map[string]any
	keysEx           int64
	docsEx           int64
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

func (a *queryProfileAccumulator) recordDML(rec dmlRecord) {
	if rec.redNS != "" {
		a.summary.WriteOpsByColl[rec.redNS]++
	}
	a.summary.DMLTotalSampled++

	hasFilter, allIDOnly, allIDOrIDIn, hasIDIn := isAllIDOrIDInDML(rec.cmd)
	planUpper := strings.ToUpper(rec.planSummary)
	isIDPlan := (isIDPlanSummary(planUpper) && rec.keysEx <= 1 && rec.docsEx <= 1) || isIDOnlyIXScan(planUpper, rec.keysEx, rec.docsEx)
	isIDOnly := isIDPlan
	if hasFilter {
		isIDOnly = allIDOnly
	}
	if rec.verb == "findAndModify" {
		if isIDOnly {
			// Track _id-filtered findAndModify separately so non-_id scan averages are not
			// diluted while downstream consumers can still account for its read-before-write.
			a.summary.DMLFindAndModifyIDCount++
		} else {
			a.summary.DMLNonIDFilterCount++
			a.dmlNonIDKeysSum += rec.keysEx
			a.dmlNonIDDocsSum += rec.docsEx
		}
	} else if hasFilter && allIDOrIDIn && hasIDIn {
		// updateMany/deleteMany with {"_id": {"$in": [...]}} targets documents directly by primary key.
		a.summary.DMLIDInBulkCount++
	} else if !isIDOnly {
		a.summary.DMLNonIDFilterCount++
		a.dmlNonIDKeysSum += rec.keysEx
		a.dmlNonIDDocsSum += rec.docsEx
	}

	effectiveVerb := rec.verb
	if rec.verb == "findAndModify" {
		a.summary.DMLFindAndModifyCount++
		if isFindAndModifyRemove(rec.cmd) {
			effectiveVerb = "delete"
		} else {
			effectiveVerb = "update"
		}
	}

	switch effectiveVerb {
	case "update":
		a.summary.DMLUpdateSampled++
		if rec.nUpserted > 0 {
			a.summary.DMLUpdateUpserted++
		} else if rec.hasMatchStats {
			if rec.nMatched == 0 {
				a.summary.DMLUpdateUnmatched++
			} else if rec.nModified == 0 {
				a.summary.DMLUpdateMatchedNoOp++
			}
		}
		if hasShrinkUpdateOperator(rec.cmd) {
			a.summary.DMLUpdateShrinkOps++
		}
		if hasIncrementalArrayOp(rec.cmd) {
			a.summary.DMLUpdateArrayIncr++
		}
		// Measure per-modified-document index key writes only on actual in-place updates
		// (excluding upserts, unmatched updates, and no-op updates) and weight by nModified
		// so multi-document updateMany/bulkWrite commands are normalized per modified doc.
		if rec.nUpserted == 0 && (!rec.hasMatchStats || rec.nModified > 0) {
			docsMod := rec.nModified
			if docsMod < 1 {
				docsMod = 1
			}
			a.dmlModifiedDocWeight += docsMod
			if rec.hasKeyWriteStats {
				a.summary.DMLKeyWriteSampled++
				a.dmlKeyWriteDocWeight += docsMod
				a.dmlKeysInsertedSum += rec.keysInserted
				a.dmlKeysDeletedSum += rec.keysDeleted
			}
		}
	case "delete", "remove":
		a.summary.DMLDeleteSampled++
		if (rec.hasDeleteStats && rec.nDeleted == 0) || (!rec.hasDeleteStats && rec.verb == "findAndModify" && rec.hasMatchStats && rec.nMatched == 0) {
			a.summary.DMLDeleteNoOp++
		}
	}
}

// recordParsedOpWithDocsKnown routes a decoded MongoDB operation (from structured JSON logs or
// system.profile) into the shared queryProfileAccumulator read/count/distinct/DML counters.
func (a *queryProfileAccumulator) recordParsedOpWithDocsKnown(opType, ns, redNS, planSummary string, cmd, metrics map[string]any, keysEx, docsEx, docsRet int64, hasDocsEx bool, redactor *anonymize.Redactor) {
	if opType == "" {
		return
	}
	a.summary.TotalSampledOps++
	if cmd != nil {
		extractOperatorsRecursive(cmd, a.summary.OperatorsSeen)
	}
	a.summary.CommandsSeen[opType]++

	switch opType {
	case "find", "aggregate":
		a.recordReadWithDocsKnown(redNS, planSummary, cmd, keysEx, docsEx, docsRet, hasDocsEx)
		if opType == "aggregate" {
			if outNS := extractAggregateWriteTargetNS(cmd, ns); outNS != "" {
				redOut := outNS
				if redactor != nil {
					redOut = redactor.Namespace(outNS)
				}
				a.summary.WriteOpsByColl[redOut]++
			}
		}
	case "getMore":
		if strings.Contains(strings.ToUpper(planSummary), "COLLSCAN") {
			a.collDocsSum += docsEx
		} else {
			a.ixKeysSum += keysEx
			a.ixDocsSum += docsEx
		}
	case "count":
		planUpper := strings.ToUpper(planSummary)
		if isUnfilteredCountCommand(cmd) && docsEx == 0 {
			a.recordCount(redNS, keysEx, docsEx, true)
		} else if strings.Contains(planUpper, "COLLSCAN") || docsEx > 0 {
			a.recordReadWithDocsKnown(redNS, planSummary, cmd, keysEx, docsEx, docsRet, hasDocsEx)
		} else {
			a.recordCount(redNS, keysEx, docsEx, false)
		}
	case "distinct":
		planUpper := strings.ToUpper(strings.TrimSpace(planSummary))
		if isEOFPlan(planUpper, keysEx, docsEx) {
			a.recordReadWithDocsKnown(redNS, planSummary, cmd, keysEx, docsEx, docsRet, hasDocsEx)
		} else if strings.Contains(planUpper, "DISTINCT_SCAN") {
			a.recordDistinctScan(redNS, keysEx, docsEx, docsRet)
		} else if docsEx > 0 || strings.Contains(planUpper, "COLLSCAN") {
			a.recordReadWithDocsKnown(redNS, planSummary, cmd, keysEx, docsEx, docsRet, hasDocsEx)
		} else {
			a.recordDistinctScan(redNS, keysEx, docsEx, docsRet)
		}
	case "insert":
		if redNS != "" {
			a.summary.WriteOpsByColl[redNS]++
		}
	case "update", "delete", "findAndModify":
		nMatched, hasM := extractMatchedCount(metrics)
		nModified, hasMod := extractModifiedCount(metrics)
		nDeleted, hasDel := extractDeletedCount(metrics)
		nUpserted := extractUpsertedCount(metrics, opType == "update" || opType == "findAndModify")
		keysIns, hasKI := jsonInt64Ok(metrics["keysInserted"])
		keysDel, hasKD := jsonInt64Ok(metrics["keysDeleted"])
		a.recordDML(dmlRecord{
			redNS:            redNS,
			verb:             opType,
			planSummary:      planSummary,
			cmd:              cmd,
			keysEx:           keysEx,
			docsEx:           docsEx,
			nMatched:         nMatched,
			nModified:        nModified,
			nDeleted:         nDeleted,
			nUpserted:        nUpserted,
			hasMatchStats:    hasM || hasMod,
			hasDeleteStats:   hasDel,
			keysInserted:     keysIns,
			keysDeleted:      keysDel,
			hasKeyWriteStats: hasKI || hasKD,
		})
	case "bulkWrite":
		hasUpdate, hasDelete, hasInsert := classifyBulkWriteOps(cmd)
		if hasUpdate || hasDelete {
			nMatched, hasM := extractMatchedCount(metrics)
			nModified, hasMod := extractModifiedCount(metrics)
			nDeleted, hasDel := extractDeletedCount(metrics)
			nUpserted := extractUpsertedCount(metrics, false)
			keysIns, hasKI := jsonInt64Ok(metrics["keysInserted"])
			keysDel, hasKD := jsonInt64Ok(metrics["keysDeleted"])
			verb := "update"
			if hasDelete && !hasUpdate {
				verb = "delete"
			}
			a.recordDML(dmlRecord{
				redNS:            redNS,
				verb:             verb,
				planSummary:      planSummary,
				cmd:              cmd,
				keysEx:           keysEx,
				docsEx:           docsEx,
				nMatched:         nMatched,
				nModified:        nModified,
				nDeleted:         nDeleted,
				nUpserted:        nUpserted,
				hasMatchStats:    hasM || hasMod,
				hasDeleteStats:   hasDel,
				keysInserted:     keysIns,
				keysDeleted:      keysDel,
				hasKeyWriteStats: hasKI || hasKD,
			})
		} else if hasInsert {
			if redNS != "" {
				a.summary.WriteOpsByColl[redNS]++
			}
		}
	}
}

func (a *queryProfileAccumulator) finalize() schema.QueryProfileCapture {
	s := a.summary
	if s.IXScanCount > 0 {
		s.AvgIXScanKeysExamined = float64(a.ixKeysSum) / float64(s.IXScanCount)
		s.AvgIXScanDocsExamined = float64(a.ixDocsSum) / float64(s.IXScanCount)
	}
	if s.CollScanCount > 0 {
		s.AvgCollScanDocs = float64(a.collDocsSum) / float64(s.CollScanCount)
	}
	if filteredCounts := s.CountOnlyCount - s.UnfilteredCountOnlyCount; filteredCounts > 0 {
		s.AvgCountKeysExamined = float64(a.countKeysSum) / float64(filteredCounts)
	}
	if s.DistinctScanCount > 0 {
		s.AvgDistinctScanKeys = float64(a.distinctKeysSum) / float64(s.DistinctScanCount)
	}
	if s.TextSearchCount > 0 {
		s.AvgTextSearchKeys = float64(a.textKeysSum) / float64(s.TextSearchCount)
		s.AvgTextSearchDocs = float64(a.textDocsSum) / float64(s.TextSearchCount)
		s.AvgTextSearchTerms = float64(a.textTermsSum) / float64(s.TextSearchCount)
		s.TextScoredFraction = float64(a.textScoredCount) / float64(s.TextSearchCount)
	}
	if s.GeoSearchCount > 0 {
		s.AvgGeoSearchKeys = float64(a.geoKeysSum) / float64(s.GeoSearchCount)
		s.AvgGeoSearchDocs = float64(a.geoDocsSum) / float64(s.GeoSearchCount)
	}
	if s.DMLNonIDFilterCount > 0 {
		s.AvgDMLNonIDKeys = float64(a.dmlNonIDKeysSum) / float64(s.DMLNonIDFilterCount)
		s.AvgDMLNonIDDocs = float64(a.dmlNonIDDocsSum) / float64(s.DMLNonIDFilterCount)
	}
	if s.DMLKeyWriteSampled > 0 && a.dmlKeyWriteDocWeight > 0 {
		// Include modifying updates whose server version omits keysInserted/keysDeleted on
		// zero-key writes so unindexed field updates are counted as 0 keys in the denominator.
		denom := a.dmlKeyWriteDocWeight
		if a.dmlModifiedDocWeight > denom {
			denom = a.dmlModifiedDocWeight
		}
		s.AvgDMLKeysInserted = float64(a.dmlKeysInsertedSum) / float64(denom)
		s.AvgDMLKeysDeleted = float64(a.dmlKeysDeletedSum) / float64(denom)
	}
	for ns := range a.collScanNamespaces {
		s.CollScanNamespaces = append(s.CollScanNamespaces, ns)
	}
	sort.Strings(s.CollScanNamespaces)
	return s
}

// ParseMongoDBLogReader parses MongoDB 4.4-9.0+ structured JSON logs and MongoDB 2.6-4.2
// plain-text slow-query logs from an io.Reader.
func ParseMongoDBLogReader(r io.Reader, redactor *anonymize.Redactor) (schema.QueryProfileCapture, error) {
	prof, _, err := parseMongoDBLogReaderWithCSForDBs(r, redactor, nil)
	return prof, err
}

// ParseMongoDBLogReaderWithCS parses MongoDB logs from an io.Reader and returns both
// QueryProfileCapture and any detected customer ChangeStreamUsageCapture.
func ParseMongoDBLogReaderWithCS(r io.Reader, redactor *anonymize.Redactor) (schema.QueryProfileCapture, *schema.ChangeStreamUsageCapture, error) {
	return parseMongoDBLogReaderWithCSForDBs(r, redactor, nil)
}

func buildTargetDBSet(targetDBs []string) map[string]bool {
	if len(targetDBs) == 0 {
		return nil
	}
	set := make(map[string]bool, len(targetDBs))
	for _, db := range targetDBs {
		if db = strings.TrimSpace(db); db != "" {
			set[db] = true
		}
	}
	if len(set) == 0 {
		return nil
	}
	return set
}

func namespaceMatchesTargetDBs(ns string, targetDBSet map[string]bool) bool {
	if len(targetDBSet) == 0 || ns == "" {
		return true
	}
	db := ns
	if dot := strings.IndexByte(ns, '.'); dot >= 0 {
		db = ns[:dot]
	}
	return targetDBSet[db]
}

func inferLogOpType(cmd, attr map[string]any) string {
	if verb := detectCommandVerb(cmd); verb != "" {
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

// readBoundedLine reads one newline-delimited line up to maxBytes. If a single line exceeds
// maxBytes, the remaining bytes up to the next newline are drained and skipped=true is returned
// so one oversized log entry never aborts parsing the remainder of the log file.
func readBoundedLine(reader *bufio.Reader, maxBytes int) (line string, skipped bool, err error) {
	var buf []byte
	for {
		frag, rerr := reader.ReadSlice('\n')
		if len(buf)+len(frag) <= maxBytes {
			buf = append(buf, frag...)
		} else {
			skipped = true
			buf = buf[:0]
		}
		if errors.Is(rerr, bufio.ErrBufferFull) {
			continue
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				if len(buf) == 0 && !skipped {
					return "", false, io.EOF
				}
				return string(buf), skipped, nil
			}
			return "", false, rerr
		}
		return string(buf), skipped, nil
	}
}

func parseMongoDBLogReaderWithCSForDBs(r io.Reader, redactor *anonymize.Redactor, targetDBs []string) (schema.QueryProfileCapture, *schema.ChangeStreamUsageCapture, error) {
	acc := newQueryProfileAccumulator("mongodb_log")
	acc.summary.SlowQueryLogOnly = true
	targetDBSet := buildTargetDBSet(targetDBs)

	reader := bufio.NewReaderSize(r, 64*1024)
	for {
		rawLine, skipped, rerr := readBoundedLine(reader, maxLogLineBytes)
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				break
			}
			return acc.finalize(), acc.csAcc.finalize(), rerr
		}
		if skipped {
			continue
		}
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		if !strings.HasPrefix(line, "{") {
			parseLegacyPlainTextLogLine(line, acc, redactor, targetDBSet)
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			continue
		}
		attr, ok := entry["attr"].(map[string]any)
		if !ok {
			continue
		}
		if isCollectorClientOp(attr) || isFailedOp(attr) {
			continue
		}
		cmd, hasCmd := attr["command"].(map[string]any)
		if !hasCmd {
			continue
		}
		if isMirroredReadCmd(cmd) {
			continue
		}
		origCmd, _ := attr["originatingCommand"].(map[string]any)
		isCS := isChangeStreamCommand(cmd) || isChangeStreamCommand(origCmd)
		opType := inferLogOpType(cmd, attr)
		ns, _ := attr["ns"].(string)
		if opType == "bulkWrite" && (ns == "" || strings.HasPrefix(ns, "admin.")) {
			if bwNS := extractBulkWriteNamespace(cmd); bwNS != "" {
				ns = bwNS
			}
		}
		// MongoDB 4.4-8.0 emits both an outer "$cmd" wrapper line (with no q/u/planSummary/
		// nMatched/keysInserted) and an inner "type":"update"/"remove" line on "<db>.<coll>"
		// carrying full execution counters. Skip the empty outer "$cmd" wrapper to avoid
		// double-counting updates/deletes and misclassifying _id updates as non-_id scans.
		if strings.HasSuffix(ns, ".$cmd") && (opType == "update" || opType == "delete") {
			continue
		}
		if !namespaceMatchesTargetDBs(ns, targetDBSet) {
			// Still allow cluster-wide admin.$cmd.aggregate Change Stream detection below.
			if !(strings.HasPrefix(ns, "admin.") && isCS) {
				continue
			}
		}
		redNS := ns
		if ns != "" && redactor != nil {
			redNS = redactor.Namespace(ns)
		}
		if !strings.HasSuffix(ns, ".system.profile") && !strings.HasPrefix(ns, "local.") && !strings.HasPrefix(ns, "config.") {
			acc.csAcc.recordCommand("mongodb_log", redNS, attr, cmd)
		}
		if isCS {
			continue
		}
		if opType == "" {
			continue
		}
		if strings.HasSuffix(ns, ".system.profile") || strings.HasPrefix(ns, "local.") ||
			strings.HasPrefix(ns, "config.") ||
			(strings.HasPrefix(ns, "admin.") && opType != "bulkWrite") {
			continue
		}
		planSummary, _ := attr["planSummary"].(string)
		if strings.Contains(strings.ToUpper(planSummary), "CHANGE_STREAM") {
			continue
		}
		keysExamined, hasKeys := jsonInt64Ok(attr["keysExamined"])
		if !hasKeys {
			keysExamined = jsonInt64(attr["nscanned"])
		}
		docsExamined, hasDocs := jsonInt64Ok(attr["docsExamined"])
		if !hasDocs {
			docsExamined, hasDocs = jsonInt64Ok(attr["nscannedObjects"])
		}
		docsReturned := jsonInt64(attr["nreturned"])

		acc.recordParsedOpWithDocsKnown(opType, ns, redNS, planSummary, cmd, attr, keysExamined, docsExamined, docsReturned, hasDocs, redactor)
	}

	return acc.finalize(), acc.csAcc.finalize(), nil
}

var (
	reLegacyLogHeader   = regexp.MustCompile(`\]\s+(command|query|getmore|update|remove|insert)\s+([A-Za-z0-9_.-]+\.[A-Za-z0-9_.$-]+)\s+`)
	reLegacyCommandVerb = regexp.MustCompile(`\bcommand:\s+([A-Za-z][A-Za-z0-9_]*)\b`)
	reLegacyPlanSummary = regexp.MustCompile(`planSummary:\s*([A-Z_]+(?:\s*\{[^}]*\})?)`)
	reLegacyKVInt       = regexp.MustCompile(`\b(keysExamined|docsExamined|nscanned|nscannedObjects|nreturned|nMatched|nmatched|nModified|nmodified|ndeleted|nDeleted|nUpserted|nupserted|keysInserted|keysDeleted|errCode):(\d+)`)
	reLegacyDollarOp    = regexp.MustCompile(`(\$\$?[a-zA-Z][a-zA-Z0-9_]*)`)
)

var allowedLegacyCommandVerbs = map[string]bool{
	"find": true, "aggregate": true, "getMore": true, "count": true, "distinct": true,
	"insert": true, "update": true, "delete": true, "findAndModify": true, "bulkWrite": true,
	"mapReduce": true, "group": true, "createIndexes": true, "collMod": true,
}

// parseLegacyPlainTextLogLine extracts zero-PII plan/scan telemetry from MongoDB 2.6-4.2
// unstructured plain-text slow-query log lines (prior to MongoDB 4.4 JSON logv2).
func parseLegacyPlainTextLogLine(line string, acc *queryProfileAccumulator, redactor *anonymize.Redactor, targetDBSet map[string]bool) {
	if isLegacyCollectorAppName(line) {
		return
	}
	if strings.Contains(line, "$changeStream") || strings.Contains(line, "CHANGE_STREAM") {
		if mIdx := reLegacyLogHeader.FindStringSubmatchIndex(line); len(mIdx) >= 6 {
			ns := strings.TrimSpace(line[mIdx[4]:mIdx[5]])
			if ns != "" && !strings.HasSuffix(ns, ".system.profile") && !strings.HasPrefix(ns, "local.") && !strings.HasPrefix(ns, "config.") {
				if namespaceMatchesTargetDBs(ns, targetDBSet) || strings.HasPrefix(ns, "admin.") {
					redNS := ns
					if redactor != nil {
						redNS = redactor.Namespace(ns)
					}
					acc.csAcc.recordStage("mongodb_log", redNS, extractLegacyChangeStreamOpts(line))
				}
			}
		}
		return
	}
	if !strings.Contains(line, "planSummary:") &&
		!strings.Contains(line, "keysExamined:") &&
		!strings.Contains(line, "docsExamined:") &&
		!strings.Contains(line, "nscanned:") &&
		!strings.Contains(line, "nMatched:") &&
		!strings.Contains(line, "ndeleted:") &&
		!strings.Contains(line, "nUpserted:") &&
		!strings.Contains(line, "nupserted:") {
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
		if allowedLegacyCommandVerbs[candidate] {
			cmdVerb = candidate
		}
	}
	if ns == "" || strings.HasSuffix(ns, ".system.profile") || strings.HasPrefix(ns, "admin.") || strings.HasPrefix(ns, "local.") || strings.HasPrefix(ns, "config.") {
		return
	}
	if !namespaceMatchesTargetDBs(ns, targetDBSet) {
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
	redNS := ns
	if redactor != nil {
		redNS = redactor.Namespace(ns)
	}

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
	synthCmd := make(map[string]any)
	for _, om := range reLegacyDollarOp.FindAllStringSubmatch(line, -1) {
		tok := om[1]
		if !isKnownMQLOperator(tok) {
			continue
		}
		acc.summary.OperatorsSeen[tok]++
		synthCmd[tok] = true
	}

	acc.summary.TotalSampledOps++
	if opType != "" {
		acc.summary.CommandsSeen[opType]++
	}

	switch opType {
	case "find", "aggregate":
		acc.recordReadWithDocsKnown(redNS, planSummary, synthCmd, keysEx, docsEx, docsRet, hasDocs)
	case "getMore":
		if strings.Contains(strings.ToUpper(planSummary), "COLLSCAN") {
			acc.collDocsSum += docsEx
		} else {
			acc.ixKeysSum += keysEx
			acc.ixDocsSum += docsEx
		}
	case "count":
		planUpper := strings.ToUpper(planSummary)
		if strings.Contains(planUpper, "COLLSCAN") || docsEx > 0 {
			acc.recordReadWithDocsKnown(redNS, planSummary, synthCmd, keysEx, docsEx, docsRet, hasDocs)
		} else {
			unfiltered := (!strings.Contains(line, "query:") || strings.Contains(line, "query: {}") || strings.Contains(line, "query: { }")) &&
				!strings.Contains(line, "limit:") && !strings.Contains(line, "skip:")
			acc.recordCount(redNS, keysEx, docsEx, unfiltered)
		}
	case "distinct":
		planUpper := strings.ToUpper(strings.TrimSpace(planSummary))
		if isEOFPlan(planUpper, keysEx, docsEx) {
			acc.recordReadWithDocsKnown(redNS, planSummary, synthCmd, keysEx, docsEx, docsRet, hasDocs)
		} else if strings.Contains(planUpper, "DISTINCT_SCAN") {
			acc.recordDistinctScan(redNS, keysEx, docsEx, docsRet)
		} else if docsEx > 0 || strings.Contains(planUpper, "COLLSCAN") {
			acc.recordReadWithDocsKnown(redNS, planSummary, synthCmd, keysEx, docsEx, docsRet, hasDocs)
		} else {
			acc.recordDistinctScan(redNS, keysEx, docsEx, docsRet)
		}
	case "insert":
		acc.summary.WriteOpsByColl[redNS]++
	case "update", "delete", "findAndModify":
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
		acc.recordDML(dmlRecord{
			redNS:            redNS,
			verb:             opType,
			planSummary:      planSummary,
			cmd:              synthCmd,
			keysEx:           keysEx,
			docsEx:           docsEx,
			nMatched:         nMatched,
			nModified:        nModified,
			nDeleted:         nDeleted,
			nUpserted:        nUpserted,
			hasMatchStats:    hasM || hasMod,
			hasDeleteStats:   hasDel,
			keysInserted:     keysIns,
			keysDeleted:      keysDel,
			hasKeyWriteStats: hasKI || hasKD,
		})
	}
}

func detectCommandVerb(cmd map[string]any) string {
	// Note: "findAndModify" MUST precede "update" because findAndModify commands carry an
	// "update" modifier parameter alongside "findAndModify": "<collection>".
	known := []string{
		"findAndModify", "bulkWrite",
		"find", "aggregate", "getMore", "count", "distinct",
		"insert", "update", "delete",
		"mapReduce", "group", "createIndexes", "collMod",
	}
	for _, k := range known {
		if _, ok := cmd[k]; ok {
			return k
		}
	}
	return ""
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

func isKnownMQLOperator(tok string) bool {
	return scanner.IsKnownMQLOperator(tok)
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

// extractPlanStageTokens extracts uppercase MongoDB execution stage tokens outside of
// brace-enclosed index key patterns (e.g., "FETCH, IXSCAN { context: 1 }" -> ["FETCH", "IXSCAN"])
// so field names like "context", "textHash", or "geo_nearby" never match stage checks.
func extractPlanStageTokens(planUpper string) []string {
	var sb strings.Builder
	sb.Grow(len(planUpper))
	depth := 0
	for i := 0; i < len(planUpper); i++ {
		switch planUpper[i] {
		case '{':
			depth++
			sb.WriteByte(' ')
		case '}':
			if depth > 0 {
				depth--
			}
			sb.WriteByte(' ')
		default:
			if depth == 0 {
				sb.WriteByte(planUpper[i])
			}
		}
	}
	return strings.FieldsFunc(sb.String(), func(r rune) bool {
		return !(r >= 'A' && r <= 'Z') && !(r >= '0' && r <= '9') && r != '_'
	})
}

func isTextQuery(planUpper string, cmd map[string]any) bool {
	for _, stage := range extractPlanStageTokens(planUpper) {
		switch stage {
		case "TEXT", "TEXT_MATCH", "TEXT_OR":
			return true
		}
	}
	return containsOperatorKey(cmd, "$text")
}

func isGeoQuery(planUpper string, cmd map[string]any) bool {
	for _, stage := range extractPlanStageTokens(planUpper) {
		switch stage {
		case "GEO_NEAR_2D", "GEO_NEAR_2DSPHERE", "GEOHAYSTACK", "S2_NEAR":
			return true
		}
	}
	for _, op := range []string{"$near", "$nearSphere", "$geoNear", "$geoWithin", "$geoIntersects"} {
		if containsOperatorKey(cmd, op) {
			return true
		}
	}
	return false
}

func hasShrinkUpdateOperator(cmd map[string]any) bool {
	for _, op := range []string{"$unset", "$pull", "$pullAll", "$pop"} {
		if containsOperatorKey(cmd, op) {
			return true
		}
	}
	return false
}

func hasIncrementalArrayOp(cmd map[string]any) bool {
	for _, op := range []string{"$push", "$addToSet", "$pull", "$pullAll", "$pop"} {
		if containsOperatorKey(cmd, op) {
			return true
		}
	}
	return false
}

func countTextSearchTerms(cmd map[string]any) int {
	if cmd == nil {
		return 1
	}
	s := findTextSearchString(cmd)
	if s == "" {
		return 1
	}
	fields := strings.Fields(s)
	if len(fields) == 0 {
		return 1
	}
	return len(fields)
}

func findTextSearchString(v any) string {
	switch tv := v.(type) {
	case map[string]any:
		if textObj, ok := tv["$text"].(map[string]any); ok {
			if search, ok := textObj["$search"].(string); ok {
				return search
			}
		}
		for _, val := range tv {
			if s := findTextSearchString(val); s != "" {
				return s
			}
		}
	case []any:
		for _, item := range tv {
			if s := findTextSearchString(item); s != "" {
				return s
			}
		}
	}
	return ""
}

func hasTextScoreProjectionOrSort(cmd map[string]any) bool {
	return containsStringValueForKey(cmd, "$meta", "textScore")
}

func containsStringValueForKey(v any, targetKey, targetVal string) bool {
	switch tv := v.(type) {
	case map[string]any:
		for k, val := range tv {
			if k == targetKey {
				if s, ok := val.(string); ok && strings.EqualFold(s, targetVal) {
					return true
				}
			}
			if containsStringValueForKey(val, targetKey, targetVal) {
				return true
			}
		}
	case []any:
		for _, item := range tv {
			if containsStringValueForKey(item, targetKey, targetVal) {
				return true
			}
		}
	}
	return false
}

func containsOperatorKey(v any, target string) bool {
	switch tv := v.(type) {
	case map[string]any:
		for k, val := range tv {
			if k == target {
				return true
			}
			if containsOperatorKey(val, target) {
				return true
			}
		}
	case []any:
		for _, item := range tv {
			if containsOperatorKey(item, target) {
				return true
			}
		}
	}
	return false
}

func extractOperatorsRecursive(v any, out map[string]int) {
	switch tv := v.(type) {
	case map[string]any:
		for k, val := range tv {
			if k == "$truncated" {
				continue
			}
			// Only record allowlisted MongoDB MQL operators so $-prefixed customer field names
			// (MongoDB 5.0+) and Extended JSON wrappers ($oid, $date) never leak into operators_seen.
			if strings.HasPrefix(k, "$") && isKnownMQLOperator(k) {
				out[k]++
			}
			extractOperatorsRecursive(val, out)
		}
	case []any:
		for _, item := range tv {
			extractOperatorsRecursive(item, out)
		}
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
