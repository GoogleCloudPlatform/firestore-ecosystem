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
	"sync"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/mongoclient"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

type indexCollectionState struct {
	pooledClient             mongoclient.Client
	directDataClients        []mongoclient.Client
	allDataNodesReachable    bool
	topologyType             string
	remainingRPCBudget       int
	budgetWarned             bool
	searchIndexesUnsupported bool
	checkCompatibility       bool
	redactor                 *anonymize.Redactor
}

func (s *indexCollectionState) collectForCollection(
	ctx context.Context,
	dbName, collName, rawNS, redNS string,
	indexSizes map[string]int64,
	prof *schema.CollectionCapture,
	rawKeyFieldsByNSIdx map[string][]string,
) ([][]string, []string) {
	var warnings []string

	idxOps, idxOpsKnown, idxWarn := collectIndexStatsAcrossNodes(
		ctx, s.pooledClient, s.directDataClients, s.allDataNodesReachable, s.topologyType, dbName, collName,
		&s.remainingRPCBudget, &s.budgetWarned,
	)
	if idxWarn != "" {
		warnings = append(warnings, strings.ReplaceAll(idxWarn, rawNS, redNS))
	}

	// Track raw key fields per index slice element so an Atlas Search index sharing a
	// name with a B-tree index never overwrites the B-tree index's raw field paths.
	var indexRawFields [][]string
	liCtx, liCancel := context.WithTimeout(ctx, metadataRPCTimeout)
	idxDocs, lerr := s.pooledClient.ListIndexesRaw(liCtx, dbName, collName)
	liCancel()
	if lerr == nil {
		for _, rawIdx := range idxDocs {
			idxProf, rawFields, hasWildcardProj, perr := parseIndexSpecWithOptions(bson.Raw(rawIdx), idxOps, indexSizes, s.redactor, s.checkCompatibility)
			idxProf.AccessOpsKnown = boolPtr(idxOpsKnown)
			if perr != nil {
				warnings = append(warnings, fmt.Sprintf("Index spec decode warning on %s (%s): %v", redNS, idxProf.Name, perr))
			}
			indexRawFields = append(indexRawFields, rawFields)
			rawKeyFieldsByNSIdx[redNS+"|"+idxProf.Name] = rawFields
			prof.Indexes = append(prof.Indexes, idxProf)
			if hasWildcardProj {
				warnings = append(warnings, fmt.Sprintf("Wildcard index %s on %s specifies wildcardProjection; wildcard inspection covers full document scope.", idxProf.Name, redNS))
			}
		}
	} else {
		warnings = append(warnings, fmt.Sprintf("listIndexes failed on %s (secondary indexes omitted from capture): %v", redNS, lerr))
	}

	// Probe Atlas Search / Atlas Vector Search definitions ($listSearchIndexes, MongoDB 7.0+ / Atlas).
	if !s.searchIndexesUnsupported {
		lsCtx, lsCancel := context.WithTimeout(ctx, metadataRPCTimeout)
		sdocs, serr := s.pooledClient.AggregateRaw(lsCtx, dbName, collName, [][]mongoclient.KV{{{Key: "$listSearchIndexes", Value: []mongoclient.KV{}}}})
		lsCancel()
		if serr == nil {
			for _, rawS := range sdocs {
				if sIdx, rawFields, ok := parseAtlasSearchIndex(bson.Raw(rawS), s.redactor, s.checkCompatibility); ok {
					indexRawFields = append(indexRawFields, rawFields)
					if _, exists := rawKeyFieldsByNSIdx[redNS+"|"+sIdx.Name]; !exists {
						rawKeyFieldsByNSIdx[redNS+"|"+sIdx.Name] = rawFields
					}
					prof.Indexes = append(prof.Indexes, sIdx)
				}
			}
		} else if isSearchIndexUnsupportedErr(serr) {
			s.searchIndexesUnsupported = true
		}
	}

	return indexRawFields, warnings
}

func runSingleIndexStats(ctx context.Context, c mongoclient.Client, dbName, collName string) (map[string]int64, error) {
	isCtx, isCancel := context.WithTimeout(ctx, metadataRPCTimeout)
	idocs, ierr := c.AggregateRaw(isCtx, dbName, collName, [][]mongoclient.KV{{{Key: "$indexStats", Value: []mongoclient.KV{}}}})
	isCancel()
	if ierr != nil {
		return nil, ierr
	}
	ops := make(map[string]int64, len(idocs))
	for _, rawIS := range idocs {
		var is struct {
			Name     string `bson:"name"`
			Accesses struct {
				Ops int64 `bson:"ops,truncate"`
			} `bson:"accesses"`
		}
		if bson.Unmarshal(rawIS, &is) == nil {
			ops[is.Name] += is.Accesses.Ops
		}
	}
	return ops, nil
}

func collectIndexStatsAcrossNodes(
	ctx context.Context,
	pooledClient mongoclient.Client,
	directDataClients []mongoclient.Client,
	allDataNodesReachable bool,
	topologyType string,
	dbName, collName string,
	remainingRPCBudget *int,
	budgetWarned *bool,
) (idxOps map[string]int64, known bool, warn string) {
	idxOps = make(map[string]int64)
	if len(directDataClients) == 0 {
		ops, err := runSingleIndexStats(ctx, pooledClient, dbName, collName)
		if err != nil {
			return idxOps, false, fmt.Sprintf("$indexStats unavailable on %s.%s (index access_ops unknown): %v", dbName, collName, err)
		}
		// On a multi-node replica set or sharded cluster without direct node connections,
		// pooled SecondaryPreferred $indexStats reflects only one member and cannot prove
		// an index is unused cluster-wide.
		return ops, topologyType == "standalone" && allDataNodesReachable, ""
	}
	if len(directDataClients) == 1 {
		ops, err := runSingleIndexStats(ctx, directDataClients[0], dbName, collName)
		if err != nil {
			return idxOps, false, fmt.Sprintf("$indexStats unavailable on %s.%s (index access_ops unknown): %v", dbName, collName, err)
		}
		return ops, allDataNodesReachable, ""
	}
	if remainingRPCBudget != nil && *remainingRPCBudget < len(directDataClients) {
		ops, err := runSingleIndexStats(ctx, pooledClient, dbName, collName)
		if err == nil {
			idxOps = ops
		}
		if budgetWarned != nil && !*budgetWarned {
			*budgetWarned = true
			return idxOps, false, fmt.Sprintf("$indexStats multi-node RPC budget (%d) reached; remaining collections mark access_ops_known=false to avoid excessive cluster load.", maxIndexStatsRPCs)
		}
		return idxOps, false, ""
	}
	if remainingRPCBudget != nil {
		*remainingRPCBudget -= len(directDataClients)
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	sem := make(chan struct{}, indexStatsMaxConcurrency)
	allSucceeded := true
	var firstErr error
	for _, dc := range directDataClients {
		if dc == nil {
			continue
		}
		wg.Add(1)
		sem <- struct{}{}
		go func(c mongoclient.Client) {
			defer wg.Done()
			defer func() { <-sem }()
			ops, err := runSingleIndexStats(ctx, c, dbName, collName)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				allSucceeded = false
				if firstErr == nil {
					firstErr = err
				}
				return
			}
			for k, v := range ops {
				idxOps[k] += v
			}
		}(dc)
	}
	wg.Wait()
	if !allSucceeded {
		return idxOps, false, fmt.Sprintf("$indexStats partially failed across data nodes on %s.%s (access_ops_known=false): %v", dbName, collName, firstErr)
	}
	return idxOps, allDataNodesReachable, ""
}

func isSearchIndexUnsupportedErr(err error) bool {
	if err == nil {
		return false
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "unrecognized pipeline stage") ||
		strings.Contains(lower, "commandnotfound") ||
		strings.Contains(lower, "command not found") ||
		strings.Contains(lower, "atlas search") ||
		strings.Contains(lower, "not supported") ||
		strings.Contains(lower, "unauthorized") ||
		strings.Contains(lower, "not authorized")
}

func parseAtlasSearchIndex(raw bson.Raw, redactor *anonymize.Redactor, checkCompat bool) (schema.IndexCapture, []string, bool) {
	var spec struct {
		Name             string   `bson:"name"`
		Type             string   `bson:"type"`
		LatestDefinition bson.Raw `bson:"latestDefinition"`
	}
	if bson.Unmarshal(raw, &spec) != nil || spec.Name == "" {
		return schema.IndexCapture{}, nil, false
	}

	isVector := strings.EqualFold(spec.Type, "vectorSearch")
	var rawFields []string
	var fields []string
	var lens []int
	var types []string

	if len(spec.LatestDefinition) > 0 {
		if isVector {
			var def struct {
				Fields []struct {
					Type string `bson:"type"`
					Path string `bson:"path"`
				} `bson:"fields"`
			}
			if bson.Unmarshal(spec.LatestDefinition, &def) == nil {
				for _, f := range def.Fields {
					if f.Path == "" {
						continue
					}
					kt := "vector"
					if strings.EqualFold(f.Type, "filter") {
						kt = "asc"
					}
					rawFields = append(rawFields, f.Path)
					fields = append(fields, redactor.Field(f.Path))
					lens = append(lens, len(f.Path))
					types = append(types, kt)
				}
			}
		} else {
			var def struct {
				Mappings struct {
					Dynamic bson.RawValue `bson:"dynamic"`
					Fields  bson.Raw      `bson:"fields"`
				} `bson:"mappings"`
			}
			if bson.Unmarshal(spec.LatestDefinition, &def) == nil {
				seen := make(map[string]bool)
				if len(def.Mappings.Fields) > 0 {
					collectAtlasSearchMappingFields(def.Mappings.Fields, "", seen, &rawFields)
				}
				if def.Mappings.Dynamic.Type == bson.TypeBoolean && def.Mappings.Dynamic.Boolean() && !seen["$**"] {
					seen["$**"] = true
					rawFields = append(rawFields, "$**")
				}
				sort.Strings(rawFields)
				for _, path := range rawFields {
					fields = append(fields, redactor.Field(path))
					lens = append(lens, len(path))
					types = append(types, "text")
				}
			}
		}
	}

	if len(rawFields) == 0 {
		if isVector {
			// Vector search index definition omitted explicit paths; record index type without
			// synthesizing a bogus field path from the index name.
			types = []string{"vector"}
		} else {
			fallbackPath := "$**"
			rawFields = []string{fallbackPath}
			fields = []string{redactor.Field(fallbackPath)}
			lens = []int{len(fallbackPath)}
			types = []string{"text"}
		}
	}
	return schema.IndexCapture{
		Name:             redactor.Index(spec.Name),
		KeyFields:        fields,
		KeyFieldUTF8Lens: lens,
		KeyTypes:         types,
		IsAtlasSearch:    checkCompat && !isVector,
	}, rawFields, true
}

func collectAtlasSearchMappingFields(fieldsRaw bson.Raw, prefix string, seen map[string]bool, out *[]string) {
	elems, err := fieldsRaw.Elements()
	if err != nil {
		return
	}
	addPath := func(p string) {
		if p != "" && !seen[p] {
			seen[p] = true
			*out = append(*out, p)
		}
	}
	for _, e := range elems {
		k := e.Key()
		if k == "" {
			continue
		}
		path := k
		if prefix != "" {
			path = prefix + "." + k
		}
		collectAtlasSearchFieldValue(e.Value(), path, seen, out, addPath)
	}
}

func collectAtlasSearchFieldValue(val bson.RawValue, path string, seen map[string]bool, out *[]string, addPath func(string)) {
	switch val.Type {
	case bson.TypeEmbeddedDocument:
		subDoc := val.Document()
		if nested, err := subDoc.LookupErr("fields"); err == nil && nested.Type == bson.TypeEmbeddedDocument {
			collectAtlasSearchMappingFields(nested.Document(), path, seen, out)
			return
		}
		addPath(path)
	case bson.TypeArray:
		vals, err := val.Array().Values()
		if err != nil || len(vals) == 0 {
			addPath(path)
			return
		}
		for _, item := range vals {
			collectAtlasSearchFieldValue(item, path, seen, out, addPath)
		}
	default:
		addPath(path)
	}
}

func parseIndexSpecWithMeta(raw bson.Raw, idxOps, idxSizes map[string]int64, redactor *anonymize.Redactor) (schema.IndexCapture, []string, bool, error) {
	return parseIndexSpecWithOptions(raw, idxOps, idxSizes, redactor, false)
}

func parseIndexSpecWithOptions(raw bson.Raw, idxOps, idxSizes map[string]int64, redactor *anonymize.Redactor, checkCompat bool) (schema.IndexCapture, []string, bool, error) {
	var spec struct {
		Name               string   `bson:"name"`
		Key                bson.Raw `bson:"key"`
		Weights            bson.Raw `bson:"weights"`
		WildcardProjection bson.Raw `bson:"wildcardProjection"`
		Unique             bool     `bson:"unique"`
		Sparse             bool     `bson:"sparse"`
		Hidden             bool     `bson:"hidden"`
		DropDups           bool     `bson:"dropDups"`
		StorageEngine      bson.Raw `bson:"storageEngine"`
		ExpireAfterSeconds *int64   `bson:"expireAfterSeconds,truncate"`
		PartialFilter      bson.Raw `bson:"partialFilterExpression"`
		Collation          *struct {
			Locale   string `bson:"locale"`
			Strength int    `bson:"strength,truncate"`
		} `bson:"collation"`
	}
	unmarshalErr := bson.Unmarshal(raw, &spec)

	prof := schema.IndexCapture{
		Name:                        redactor.Index(spec.Name),
		Unique:                      spec.Unique,
		Sparse:                      spec.Sparse,
		Hidden:                      spec.Hidden,
		HasPartialFilter:            len(spec.PartialFilter) > 0,
		HasCaseInsensitiveCollation: spec.Collation != nil && (spec.Collation.Strength == 1 || spec.Collation.Strength == 2),
		IsTTL:                       spec.ExpireAfterSeconds != nil,
		ExpireAfterSeconds:          spec.ExpireAfterSeconds,
		AccessOps:                   idxOps[spec.Name],
		MongoStorageBytes:           idxSizes[spec.Name],
	}
	if checkCompat {
		prof.HasCollation = spec.Collation != nil && spec.Collation.Locale != "" && !strings.EqualFold(spec.Collation.Locale, "simple")
		prof.HasStorageEngine = hasNonEmptyBSONDoc(spec.StorageEngine)
		prof.HasDropDups = spec.DropDups
	}

	var rawFields []string
	hasFTSKey := false
	keyElems, _ := spec.Key.Elements()
	for _, ke := range keyElems {
		rawField := ke.Key()
		kv := ke.Value()
		if rawField == "_fts" && kv.Type == bson.TypeString && strings.EqualFold(kv.StringValue(), "text") {
			hasFTSKey = true
			continue
		}
		if rawField == "_ftsx" {
			continue
		}
		rawFields = append(rawFields, rawField)
		prof.KeyFields = append(prof.KeyFields, redactor.Field(rawField))
		prof.KeyFieldUTF8Lens = append(prof.KeyFieldUTF8Lens, len(rawField))

		switch {
		case strings.Contains(rawField, "$**"):
			prof.KeyTypes = append(prof.KeyTypes, "wildcard")
		case kv.Type == bson.TypeString:
			prof.KeyTypes = append(prof.KeyTypes, strings.ToLower(kv.StringValue()))
		case kv.Type == bson.TypeInt32 && kv.Int32() < 0, kv.Type == bson.TypeInt64 && kv.Int64() < 0, kv.Type == bson.TypeDouble && kv.Double() < 0:
			prof.KeyTypes = append(prof.KeyTypes, "desc")
		default:
			prof.KeyTypes = append(prof.KeyTypes, "asc")
		}
	}

	// MongoDB listIndexes encodes $text index keys as {_fts: "text", _ftsx: 1} and stores the
	// actual indexed text field paths in the "weights" subdocument.
	if hasFTSKey {
		addedFromWeights := false
		if len(spec.Weights) > 0 {
			weightElems, _ := spec.Weights.Elements()
			for _, we := range weightElems {
				wf := we.Key()
				if wf == "" {
					continue
				}
				addedFromWeights = true
				rawFields = append(rawFields, wf)
				prof.KeyFields = append(prof.KeyFields, redactor.Field(wf))
				prof.KeyFieldUTF8Lens = append(prof.KeyFieldUTF8Lens, len(wf))
				prof.KeyTypes = append(prof.KeyTypes, "text")
			}
		}
		if !addedFromWeights {
			rawFields = append(rawFields, "_fts")
			prof.KeyFields = append(prof.KeyFields, redactor.Field("_fts"))
			prof.KeyFieldUTF8Lens = append(prof.KeyFieldUTF8Lens, len("_fts"))
			prof.KeyTypes = append(prof.KeyTypes, "text")
		}
	}
	return prof, rawFields, len(spec.WildcardProjection) > 0, unmarshalErr
}
