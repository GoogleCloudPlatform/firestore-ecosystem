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
	"math/rand"
	"sort"
	"strings"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

const (
	maxQuerySamplesRetained = 2000
	maxLogLineBytes         = 4 * 1024 * 1024 // 4 MiB max single log line before skipping
)

type queryProfileAccumulator struct {
	summary              schema.QueryProfileCapture
	csAcc                *changeStreamUsageAccumulator
	checkCompatibility   bool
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
	return newQueryProfileAccumulatorWithOptions(source, false)
}

func newQueryProfileAccumulatorWithOptions(source string, checkCompat bool) *queryProfileAccumulator {
	var cmdOpts map[string]int
	if checkCompat {
		cmdOpts = make(map[string]int)
	}
	return &queryProfileAccumulator{
		summary: schema.QueryProfileCapture{
			Source:             source,
			OperatorsSeen:      make(map[string]int),
			CommandsSeen:       make(map[string]int),
			CommandOptionsSeen: cmdOpts,
			ReadOpsByColl:      make(map[string]int),
			WriteOpsByColl:     make(map[string]int),
			DMLByColl:          make(map[string]schema.CollectionDMLStats),
		},
		csAcc:              newChangeStreamUsageAccumulator(),
		checkCompatibility: checkCompat,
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
	shape := inspectCommandShape(cmd, nil)
	a.recordReadWithShape(redNS, planSummary, cmd, shape, keysEx, docsEx, docsRet, hasDocsEx)
}

func (a *queryProfileAccumulator) recordReadWithShape(redNS, planSummary string, cmd map[string]any, shape commandShape, keysEx, docsEx, docsRet int64, hasDocsEx bool) {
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
	hasTextStage, hasGeoStage := classifyPlanStages(planUpper)

	if hasTextStage || shape.hasTextOp {
		a.summary.TextSearchCount++
		a.textKeysSum += keysEx
		a.textDocsSum += docsEx
		terms := countTextSearchTermsFromString(shape.textSearchStr)
		scored := shape.hasTextScore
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

	if hasGeoStage || shape.hasGeoOp {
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

	if isEOFPlan(planUpper, keysEx, docsEx) {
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
	shape            commandShape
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

	var collDML schema.CollectionDMLStats
	if rec.redNS != "" {
		if a.summary.DMLByColl == nil {
			a.summary.DMLByColl = make(map[string]schema.CollectionDMLStats)
		}
		collDML = a.summary.DMLByColl[rec.redNS]
		collDML.DMLSampled++
	}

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
			collDML.NonIDFilterCount++
			a.dmlNonIDKeysSum += rec.keysEx
			a.dmlNonIDDocsSum += rec.docsEx
		}
	} else if hasFilter && allIDOrIDIn && hasIDIn {
		// updateMany/deleteMany with {"_id": {"$in": [...]}} targets documents directly by primary key.
		a.summary.DMLIDInBulkCount++
	} else if !isIDOnly {
		a.summary.DMLNonIDFilterCount++
		collDML.NonIDFilterCount++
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
		collDML.UpdateSampled++
		if rec.nUpserted > 0 {
			a.summary.DMLUpdateUpserted++
		} else if rec.hasMatchStats {
			if rec.nMatched == 0 {
				a.summary.DMLUpdateUnmatched++
			} else if rec.nModified == 0 {
				a.summary.DMLUpdateMatchedNoOp++
				collDML.UpdateNoOpCount++
			}
		}
		if rec.shape.hasShrinkOp {
			a.summary.DMLUpdateShrinkOps++
			collDML.ShrinkOps++
		}
		if rec.shape.hasArrayIncrOp {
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
				collDML.KeysInsertedSum += rec.keysInserted
				collDML.KeysDeletedSum += rec.keysDeleted
			}
		}
	case "delete", "remove":
		a.summary.DMLDeleteSampled++
		if (rec.hasDeleteStats && rec.nDeleted == 0) || (!rec.hasDeleteStats && rec.verb == "findAndModify" && rec.hasMatchStats && rec.nMatched == 0) {
			a.summary.DMLDeleteNoOp++
		}
	}
	if rec.redNS != "" {
		a.summary.DMLByColl[rec.redNS] = collDML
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
