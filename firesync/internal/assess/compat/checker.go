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

package compat

import (
	"fmt"
	"regexp"
	"sort"
	"strings"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/capturefile"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

var dunderRe = regexp.MustCompile(`^__.*__$`)

// Evaluate analyzes a WorkloadCapture against the embedded Firestore Enterprise MongoDB 8.0
// compatibility catalog and returns structured findings plus proposed FireSync config flags.
func Evaluate(cap *schema.WorkloadCapture) (*CompatibilityResult, error) {
	matrix, err := DefaultMatrix()
	if err != nil {
		return nil, err
	}
	return EvaluateWithMatrix(cap, matrix), nil
}

// EvaluateWithMatrix analyzes a WorkloadCapture against the provided Matrix.
// If m is nil, it falls back to the embedded DefaultMatrix (or an empty matrix on error).
func EvaluateWithMatrix(cap *schema.WorkloadCapture, m *Matrix) *CompatibilityResult {
	if m == nil {
		if dm, err := DefaultMatrix(); err == nil && dm != nil {
			m = dm
		} else {
			m = &Matrix{}
		}
	}
	res := &CompatibilityResult{
		MatrixVersion:          m.MatrixVersion,
		MongoDBAPIVersion:      m.MongoDBAPIVersion,
		CompatibilityCollected: cap != nil && cap.CompatibilityCollected,
		Findings:               []Finding{},
	}
	if cap == nil {
		res.Summary.Status = StatusPass
		return res
	}

	var findings []Finding
	evalCollections(cap, m, &findings)
	evalQueryProfileAndSource(cap, m, &findings)
	evalCoverageNotices(cap, &findings)

	sortFindings(findings)
	res.Findings = findings
	res.Summary = summarizeFindings(findings)
	res.ProposedConfig = deriveProposedConfig(findings)
	return res
}

func evalCollections(cap *schema.WorkloadCapture, m *Matrix, out *[]Finding) {
	indexesPerDB := make(map[string]int)
	ttlPerDB := make(map[string]int)
	gridfsBuckets := make(map[string]bool)

	for _, c := range cap.Collections {
		ns := c.Database + "." + c.Collection
		if evalCollectionMeta(cap, c, ns, m, gridfsBuckets, out) {
			continue // view
		}
		evalCollectionTypesAndIDs(c, ns, m, out)
		evalCollectionLimits(cap, c, ns, m, out)
		evalCollectionIndexSamples(c, ns, m, out)
		evalCollectionIndexes(c, ns, m, indexesPerDB, ttlPerDB, out)
	}

	evalDatabaseQuotas(indexesPerDB, ttlPerDB, m, out)
}

func evalCollectionMeta(cap *schema.WorkloadCapture, c schema.CollectionCapture, ns string, m *Matrix, gridfsBuckets map[string]bool, out *[]Finding) (isView bool) {
	collType := strings.ToLower(strings.TrimSpace(c.CollectionType))
	switch collType {
	case "view":
		*out = append(*out, Finding{
			ID:          "COLLECTION_VIEW",
			Severity:    SeverityBlocker,
			Category:    "collection",
			Feature:     "MongoDB View",
			Location:    ns,
			Detail:      fmt.Sprintf("Collection %s is a MongoDB view; database views are not supported.", ns),
			Remediation: "Execute the view's aggregation pipeline from application code or materialize results into a regular collection.",
		})
		return true
	case "timeseries":
		*out = append(*out, Finding{
			ID:          "COLLECTION_TIMESERIES",
			Severity:    SeverityBlocker,
			Category:    "collection",
			Feature:     "Time-Series Collection",
			Location:    ns,
			Detail:      fmt.Sprintf("Collection %s is a MongoDB time-series collection, which is not supported.", ns),
			Remediation: "Migrate time-series measurements into a standard collection with a timestamp index and TTL policy.",
		})
	}

	if c.Capped {
		*out = append(*out, Finding{
			ID:          "COLLECTION_CAPPED",
			Severity:    SeverityBlocker,
			Category:    "collection",
			Feature:     "Capped Collection",
			Location:    ns,
			Detail:      fmt.Sprintf("Collection %s is a capped collection, which is not supported.", ns),
			Remediation: "Migrate as a standard collection and configure a Firestore TTL policy for automatic expiration.",
		})
	}
	if c.HasCollation {
		*out = append(*out, Finding{
			ID:          "COLLECTION_COLLATION",
			Severity:    SeverityBlocker,
			Category:    "collection",
			Feature:     "Collection Collation",
			Location:    ns,
			Detail:      fmt.Sprintf("Collection %s defines a non-simple default collation, which is not supported.", ns),
			Remediation: "Store normalized sort/comparison keys (for example, lowercase strings) and query using standard binary ordering.",
		})
	}
	if c.HasValidator {
		*out = append(*out, Finding{
			ID:          "COLLECTION_VALIDATOR",
			Severity:    SeverityWarning,
			Category:    "collection",
			Feature:     "Collection Schema Validator",
			Location:    ns,
			Detail:      fmt.Sprintf("Collection %s defines a server-side document validator, which Firestore does not enforce.", ns),
			Remediation: "Move schema validation rules into application code or API middleware.",
		})
	}
	if c.IsClustered {
		*out = append(*out, Finding{
			ID:          "COLLECTION_CLUSTERED",
			Severity:    SeverityWarning,
			Category:    "collection",
			Feature:     "Clustered Collection",
			Location:    ns,
			Detail:      fmt.Sprintf("Collection %s is a MongoDB clustered collection.", ns),
			Remediation: "Documents migrate as a standard Firestore collection; verify any implicit _id ordering assumptions.",
		})
	}
	if c.CollectionNameUTF8Len > m.Limits.MaxCollectionNameBytes {
		*out = append(*out, Finding{
			ID:          "COLLECTION_NAME_TOO_LONG",
			Severity:    SeverityBlocker,
			Category:    "document_limit",
			Feature:     "Collection Name Length",
			Location:    ns,
			Detail:      fmt.Sprintf("Collection name is %d UTF-8 bytes, exceeding the %d-byte limit.", c.CollectionNameUTF8Len, m.Limits.MaxCollectionNameBytes),
			Remediation: "Rename the target collection via FireSync collection mapping before migrating.",
		})
	}
	if c.HasReservedName || (!cap.Anonymized && dunderRe.MatchString(c.Collection)) {
		*out = append(*out, Finding{
			ID:          "COLLECTION_NAME_RESERVED",
			Severity:    SeverityBlocker,
			Category:    "collection",
			Feature:     "Reserved Collection Name",
			Location:    ns,
			Detail:      fmt.Sprintf("Collection %s matches reserved pattern __.*__.", ns),
			Remediation: "Map this collection to a non-dunder target collection name in FireSync config.",
		})
	}
	if !cap.Anonymized && (strings.HasSuffix(c.Collection, ".files") || strings.HasSuffix(c.Collection, ".chunks")) {
		bucket := strings.TrimSuffix(strings.TrimSuffix(c.Collection, ".files"), ".chunks")
		key := c.Database + "." + bucket
		if !gridfsBuckets[key] {
			gridfsBuckets[key] = true
			*out = append(*out, Finding{
				ID:          "COLLECTION_GRIDFS",
				Severity:    SeverityBlocker,
				Category:    "collection",
				Feature:     "GridFS Bucket",
				Location:    key,
				Detail:      fmt.Sprintf("GridFS bucket %s (.files/.chunks) detected; GridFS is not supported.", key),
				Remediation: "Move binary blob storage to Google Cloud Storage and store object URIs in Firestore documents.",
			})
		}
	} else if c.IsGridFS {
		*out = append(*out, Finding{
			ID:          "COLLECTION_GRIDFS",
			Severity:    SeverityBlocker,
			Category:    "collection",
			Feature:     "GridFS Bucket",
			Location:    ns,
			Detail:      fmt.Sprintf("GridFS collection %s (.files/.chunks) detected; GridFS is not supported.", ns),
			Remediation: "Move binary blob storage to Google Cloud Storage and store object URIs in Firestore documents.",
		})
	}
	return false
}

func evalCollectionTypesAndIDs(c schema.CollectionCapture, ns string, m *Matrix, out *[]Finding) {
	bsonTypes := make([]string, 0, len(c.BSONTypeCounts))
	for bt := range c.BSONTypeCounts {
		bsonTypes = append(bsonTypes, bt)
	}
	sort.Strings(bsonTypes)
	for _, bt := range bsonTypes {
		cnt := c.BSONTypeCounts[bt]
		if cnt <= 0 {
			continue
		}
		if note, unsupported := m.UnsupportedBSONTypes[bt]; unsupported {
			*out = append(*out, Finding{
				ID:          "UNSUPPORTED_BSON_TYPE",
				Severity:    SeverityBlocker,
				Category:    "data_type",
				Feature:     "BSON " + bt,
				Location:    ns,
				Occurrences: cnt,
				Detail:      fmt.Sprintf("Sampled %d occurrence(s) of unsupported BSON type %s in %s.", cnt, bt, ns),
				Remediation: note,
			})
		}
	}
	if c.DBRefHits > 0 {
		*out = append(*out, Finding{
			ID:          "DBREF_SUBDOCUMENT",
			Severity:    SeverityBlocker,
			Category:    "data_type",
			Feature:     "DBRef",
			Location:    ns,
			Occurrences: c.DBRefHits,
			Detail:      fmt.Sprintf("Sampled %d MongoDB DBRef subdocument(s) ({$ref, $id}) in %s.", c.DBRefHits, ns),
			Remediation: "Replace DBRef subdocuments with plain reference objects (without $-prefixed keys) or store the referenced _id directly.",
		})
	}

	idTypes := make([]string, 0, len(c.IDTypeCounts))
	for idt := range c.IDTypeCounts {
		idTypes = append(idTypes, idt)
	}
	sort.Strings(idTypes)
	for _, idt := range idTypes {
		cnt := c.IDTypeCounts[idt]
		if cnt <= 0 || m.IsSupportedIDType(idt) {
			continue
		}
		*out = append(*out, Finding{
			ID:                "UNSUPPORTED_ID_TYPE",
			Severity:          SeverityBlocker,
			Category:          "document_id",
			Feature:           "_id type: " + idt,
			Location:          ns,
			Occurrences:       cnt,
			Detail:            fmt.Sprintf("Sampled %d document(s) in %s with unsupported _id type %s.", cnt, ns, idt),
			Remediation:       "Enable retryConfig.convertInvalidIds: true in FireSync config (deterministic string serialization) or convert _id to a supported type.",
			AutoTransformFlag: "retryConfig.convertInvalidIds",
		})
	}
	if c.InvalidCompositeIDHits > 0 {
		*out = append(*out, Finding{
			ID:                "INVALID_COMPOSITE_ID",
			Severity:          SeverityBlocker,
			Category:          "document_id",
			Feature:           "Composite Object _id",
			Location:          ns,
			Occurrences:       c.InvalidCompositeIDHits,
			Detail:            fmt.Sprintf("Sampled %d document(s) in %s with composite Object _id containing unsupported inner types, keys, or nesting > %d.", c.InvalidCompositeIDHits, ns, m.Limits.MaxNestingDepth),
			Remediation:       "Enable retryConfig.convertInvalidIds: true in FireSync config or replace unsupported inner _id values/keys.",
			AutoTransformFlag: "retryConfig.convertInvalidIds",
		})
	}
	if c.MaxIDBytes > m.Limits.MaxIDBytes {
		*out = append(*out, Finding{
			ID:          "ID_TOO_LARGE",
			Severity:    SeverityBlocker,
			Category:    "document_id",
			Feature:     "_id Size Limit",
			Location:    ns,
			Detail:      fmt.Sprintf("Sampled _id up to %d bytes in %s, exceeding the %d-byte limit.", c.MaxIDBytes, ns, m.Limits.MaxIDBytes),
			Remediation: "Shorten or hash oversized document _id values before migrating.",
		})
	}
	if c.IDInvalidUTF8Hits > 0 {
		*out = append(*out, Finding{
			ID:          "ID_INVALID_UTF8",
			Severity:    SeverityBlocker,
			Category:    "document_id",
			Feature:     "Non-UTF-8 String _id",
			Location:    ns,
			Occurrences: c.IDInvalidUTF8Hits,
			Detail:      fmt.Sprintf("Sampled %d string _id value(s) in %s with invalid UTF-8 bytes.", c.IDInvalidUTF8Hits, ns),
			Remediation: "Re-encode invalid UTF-8 document IDs as valid UTF-8 strings or BSON Binary.",
		})
	}
	if c.IDDunderHits > 0 {
		*out = append(*out, Finding{
			ID:          "ID_RESERVED_DUNDER",
			Severity:    SeverityBlocker,
			Category:    "document_id",
			Feature:     "Reserved __.*__ _id",
			Location:    ns,
			Occurrences: c.IDDunderHits,
			Detail:      fmt.Sprintf("Sampled %d string _id value(s) in %s matching reserved pattern __.*__.", c.IDDunderHits, ns),
			Remediation: "Rename string _id values matching __.*__ before migrating.",
		})
	}
}

func evalCollectionLimits(cap *schema.WorkloadCapture, c schema.CollectionCapture, ns string, m *Matrix, out *[]Finding) {
	if c.MaxSampledBSONBytes > m.Limits.MaxDocumentBytes {
		*out = append(*out, Finding{
			ID:          "DOCUMENT_TOO_LARGE",
			Severity:    SeverityBlocker,
			Category:    "document_limit",
			Feature:     "Document Size (>16 MiB)",
			Location:    ns,
			Detail:      fmt.Sprintf("Sampled document size %d bytes in %s exceeds the 16 MiB (%d bytes) limit.", c.MaxSampledBSONBytes, ns, m.Limits.MaxDocumentBytes),
			Remediation: "Split oversized documents or offload large payloads to Google Cloud Storage.",
		})
	} else if c.MaxSampledBSONBytes > (m.Limits.MaxDocumentBytes*3)/4 {
		*out = append(*out, Finding{
			ID:          "DOCUMENT_NEAR_LIMIT",
			Severity:    SeverityWarning,
			Category:    "document_limit",
			Feature:     "Document Size (>12 MiB)",
			Location:    ns,
			Detail:      fmt.Sprintf("Sampled document size %d bytes in %s is close to the 16 MiB limit.", c.MaxSampledBSONBytes, ns),
			Remediation: "Audit large documents in this collection to ensure unsampled documents stay under 16 MiB.",
		})
	}
	if c.MaxFieldValueBytes > m.Limits.MaxFieldValueBytes {
		*out = append(*out, Finding{
			ID:          "FIELD_VALUE_TOO_LARGE",
			Severity:    SeverityBlocker,
			Category:    "document_limit",
			Feature:     "Field Value Size",
			Location:    ns,
			Detail:      fmt.Sprintf("Sampled field value %d bytes in %s exceeds the %d-byte limit.", c.MaxFieldValueBytes, ns, m.Limits.MaxFieldValueBytes),
			Remediation: "Offload oversized binary or string fields to Google Cloud Storage.",
		})
	}
	if c.MaxNestingDepth > m.Limits.MaxNestingDepth {
		*out = append(*out, Finding{
			ID:          "NESTING_DEPTH_EXCEEDED",
			Severity:    SeverityBlocker,
			Category:    "document_limit",
			Feature:     "Nesting Depth (>20)",
			Location:    ns,
			Detail:      fmt.Sprintf("Sampled nesting depth %d in %s exceeds the Firestore limit of %d levels.", c.MaxNestingDepth, ns, m.Limits.MaxNestingDepth),
			Remediation: "Flatten deeply nested documents/arrays to <= 20 levels before migrating.",
		})
	}
	if c.MaxFieldNameBytes > m.Limits.MaxFieldNameBytes {
		flag := ""
		remediation := "Shorten field names to <= 1,500 UTF-8 bytes."
		if c.NestedLongFieldNameHits > 0 {
			flag = "convertLongFieldNamesInNestedDocs"
			remediation = "Enable convertLongFieldNamesInNestedDocs: true in FireSync config for nested keys, or shorten root-level field names to <= 1,500 bytes."
		}
		*out = append(*out, Finding{
			ID:                "FIELD_NAME_TOO_LONG",
			Severity:          SeverityBlocker,
			Category:          "document_limit",
			Feature:           "Field Name Length (>1,500 B)",
			Location:          ns,
			Detail:            fmt.Sprintf("Sampled field name length %d bytes in %s exceeds the %d-byte limit.", c.MaxFieldNameBytes, ns, m.Limits.MaxFieldNameBytes),
			Remediation:       remediation,
			AutoTransformFlag: flag,
		})
	} else if c.NestedLongFieldNameHits > 0 {
		*out = append(*out, Finding{
			ID:                "NESTED_LONG_FIELD_NAME",
			Severity:          SeverityWarning,
			Category:          "document_limit",
			Feature:           "Long Nested Field Name (>1,000 B)",
			Location:          ns,
			Occurrences:       c.NestedLongFieldNameHits,
			Detail:            fmt.Sprintf("Sampled %d nested field name(s) > 1,000 bytes in %s (approaching the 1,500-byte field/path limit).", c.NestedLongFieldNameHits, ns),
			Remediation:       "Consider enabling convertLongFieldNamesInNestedDocs: true in FireSync config if unsampled keys may exceed 1,500 bytes.",
			AutoTransformFlag: "convertLongFieldNamesInNestedDocs",
		})
	}
	if c.MaxFieldPathBytes > m.Limits.MaxFieldPathBytes {
		*out = append(*out, Finding{
			ID:          "FIELD_PATH_TOO_LONG",
			Severity:    SeverityBlocker,
			Category:    "document_limit",
			Feature:     "Field Path Length (>1,500 B)",
			Location:    ns,
			Detail:      fmt.Sprintf("Sampled dot-delimited field path %d bytes in %s exceeds the %d-byte limit.", c.MaxFieldPathBytes, ns, m.Limits.MaxFieldPathBytes),
			Remediation: "Shorten nested field paths or flatten nested objects.",
		})
	}
	if c.EmptyFieldNameHits > 0 {
		*out = append(*out, Finding{
			ID:                "EMPTY_FIELD_NAME",
			Severity:          SeverityBlocker,
			Category:          "document_limit",
			Feature:           "Empty Field Name (\"\")",
			Location:          ns,
			Occurrences:       c.EmptyFieldNameHits,
			Detail:            fmt.Sprintf("Sampled %d empty field name(s) (\"\") in %s.", c.EmptyFieldNameHits, ns),
			Remediation:       "Enable dropEmptyFieldNames: true in FireSync config to drop empty field keys during migration, or rename them in source.",
			AutoTransformFlag: "dropEmptyFieldNames",
		})
	}
	if c.InvalidUTF8FieldHits > 0 {
		*out = append(*out, Finding{
			ID:          "INVALID_UTF8_FIELD_NAME",
			Severity:    SeverityBlocker,
			Category:    "document_limit",
			Feature:     "Non-UTF-8 Field Name",
			Location:    ns,
			Occurrences: c.InvalidUTF8FieldHits,
			Detail:      fmt.Sprintf("Sampled %d field name(s) in %s containing invalid UTF-8 bytes.", c.InvalidUTF8FieldHits, ns),
			Remediation: "Rename fields to valid UTF-8 strings before migrating.",
		})
	}
	if c.ReservedFieldNameHits > 0 {
		*out = append(*out, Finding{
			ID:          "RESERVED_FIELD_NAME",
			Severity:    SeverityBlocker,
			Category:    "document_limit",
			Feature:     "Reserved Field Name (__fs_*/__.{1,3}:*/__esc*)",
			Location:    ns,
			Occurrences: c.ReservedFieldNameHits,
			Detail:      fmt.Sprintf("Sampled %d field name(s) in %s matching reserved Firestore patterns (__fs_.*__, __.{1,3}:.*__, or __esc.*__).", c.ReservedFieldNameHits, ns),
			Remediation: "Rename reserved fields before migrating to Firestore Enterprise.",
		})
	} else if !cap.CompatibilityCollected && c.DunderFieldNameHits > 0 {
		*out = append(*out, Finding{
			ID:          "DUNDER_FIELD_NAME_REVIEW",
			Severity:    SeverityWarning,
			Category:    "document_limit",
			Feature:     "Dunder Field Name (__.*__)",
			Location:    ns,
			Occurrences: c.DunderFieldNameHits,
			Detail:      fmt.Sprintf("Sampled %d field name(s) matching __.*__ in %s (capture predates --compatibility reserved-pattern check).", c.DunderFieldNameHits, ns),
			Remediation: "Verify none match reserved patterns __fs_.*__, __.{1,3}:.*__, or __esc.*__, or re-run with --compatibility.",
		})
	}
	if c.OutOfRangeDateHits > 0 {
		*out = append(*out, Finding{
			ID:          "DATE_OUT_OF_RANGE",
			Severity:    SeverityBlocker,
			Category:    "data_type",
			Feature:     "BSON Date Range",
			Location:    ns,
			Occurrences: c.OutOfRangeDateHits,
			Detail:      fmt.Sprintf("Sampled %d BSON Date value(s) in %s outside Firestore's supported range [0001-01-01T00:00:00Z, 9999-12-31T23:59:59Z].", c.OutOfRangeDateHits, ns),
			Remediation: "Clamp out-of-range dates or store historical/sentinel dates as ISO-8601 strings or int64 timestamps.",
		})
	}
	if c.InvalidRegexOptionHits > 0 {
		*out = append(*out, Finding{
			ID:          "INVALID_REGEX_OPTIONS",
			Severity:    SeverityBlocker,
			Category:    "data_type",
			Feature:     "BSON Regex Options",
			Location:    ns,
			Occurrences: c.InvalidRegexOptionHits,
			Detail:      fmt.Sprintf("Sampled %d BSON Regex value(s) in %s with unsupported, unsorted, or duplicate option flags.", c.InvalidRegexOptionHits, ns),
			Remediation: "Normalize stored BSON regex options to sorted, unique subsets of {i, m, s, u, x}.",
		})
	}
}

func evalCollectionIndexSamples(c schema.CollectionCapture, ns string, m *Matrix, out *[]Finding) {
	vectorIndexes := make(map[string]bool)
	for _, idx := range c.Indexes {
		for _, kt := range idx.KeyTypes {
			if strings.EqualFold(kt, "vector") {
				vectorIndexes[idx.Name] = true
				break
			}
		}
	}
	maxDocIdxEntries := 0
	maxSingleEntryBytes := int64(0)
	for _, ds := range c.DocSamples {
		docEntries := 0
		for _, is := range ds.IndexSamples {
			docEntries += is.EntryCount
			isVector := vectorIndexes[is.IndexName] ||
				(len(is.EntryShapes) > 0 && is.EntryShapes[0].VectorCount > 0) ||
				(is.AvgEntryShape != nil && is.AvgEntryShape.VectorCount > 0)
			if !isVector && is.MaxSingleEntryRawBytes > maxSingleEntryBytes {
				maxSingleEntryBytes = is.MaxSingleEntryRawBytes
			}
		}
		if docEntries > maxDocIdxEntries {
			maxDocIdxEntries = docEntries
		}
	}
	if maxDocIdxEntries > m.Limits.MaxIndexEntriesPerDocument {
		*out = append(*out, Finding{
			ID:          "INDEX_ENTRIES_PER_DOC_EXCEEDED",
			Severity:    SeverityBlocker,
			Category:    "index",
			Feature:     "Index Entries Per Document (>40,000)",
			Location:    ns,
			Detail:      fmt.Sprintf("Sampled document in %s produces %d index entries, exceeding the %d limit.", ns, maxDocIdxEntries, m.Limits.MaxIndexEntriesPerDocument),
			Remediation: "Reduce multikey array cardinality or avoid indexing large arrays together.",
		})
	}
	if maxSingleEntryBytes > m.Limits.MaxIndexEntryBytes {
		*out = append(*out, Finding{
			ID:          "INDEX_ENTRY_TOO_LARGE",
			Severity:    SeverityBlocker,
			Category:    "index",
			Feature:     "Index Entry Size (>7.5 KiB)",
			Location:    ns,
			Detail:      fmt.Sprintf("Sampled index entry in %s is %d bytes, exceeding the %d-byte (7.5 KiB) limit.", ns, maxSingleEntryBytes, m.Limits.MaxIndexEntryBytes),
			Remediation: "Avoid indexing fields with very large string/binary values or use a text search index.",
		})
	}
}

func evalDatabaseQuotas(indexesPerDB, ttlPerDB map[string]int, m *Matrix, out *[]Finding) {
	dbs := make([]string, 0, len(indexesPerDB))
	for db := range indexesPerDB {
		dbs = append(dbs, db)
	}
	sort.Strings(dbs)
	for _, db := range dbs {
		if cnt := indexesPerDB[db]; cnt > m.Limits.MaxIndexesPerDatabase {
			*out = append(*out, Finding{
				ID:          "DB_INDEX_QUOTA_EXCEEDED",
				Severity:    SeverityBlocker,
				Category:    "index",
				Feature:     "Indexes Per Database (>1,000)",
				Location:    db,
				Occurrences: cnt,
				Detail:      fmt.Sprintf("Database %s has %d secondary indexes, exceeding the default %d indexes/database limit.", db, cnt, m.Limits.MaxIndexesPerDatabase),
				Remediation: "Drop unused or redundant indexes before migrating, or split collections across databases.",
			})
		}
		if cnt := ttlPerDB[db]; cnt > m.Limits.MaxTTLConfigsPerDatabase {
			*out = append(*out, Finding{
				ID:          "DB_TTL_QUOTA_EXCEEDED",
				Severity:    SeverityBlocker,
				Category:    "index",
				Feature:     "TTL Policies Per Database (>500)",
				Location:    db,
				Occurrences: cnt,
				Detail:      fmt.Sprintf("Database %s has %d TTL indexes, exceeding the %d TTL policies/database limit.", db, cnt, m.Limits.MaxTTLConfigsPerDatabase),
				Remediation: "Consolidate TTL expiration fields across collections to stay within 500 TTL configs per database.",
			})
		}
	}
}

func evalCollectionIndexes(c schema.CollectionCapture, ns string, m *Matrix, indexesPerDB, ttlPerDB map[string]int, out *[]Finding) {
	for _, idx := range c.Indexes {
		if idx.Name == "_id_" {
			continue
		}
		loc := ns + " (" + idx.Name + ")"
		if idx.IsAtlasSearch {
			note := m.IndexTypes["atlas_search"].Note
			if note == "" {
				note = "MongoDB Atlas Search indexes ($search) are not supported; use Firestore $text search indexes or external search."
			}
			*out = append(*out, Finding{
				ID:          "UNSUPPORTED_INDEX_TYPE",
				Severity:    SeverityBlocker,
				Category:    "index",
				Feature:     "Index type: atlas_search",
				Location:    loc,
				Detail:      fmt.Sprintf("Index %s is a MongoDB Atlas Search index, which is not supported.", loc),
				Remediation: note,
			})
			continue
		}
		indexesPerDB[c.Database]++
		if idx.IsTTL {
			ttlPerDB[c.Database]++
		}

		if len(idx.KeyFields) > m.Limits.MaxFieldsPerIndex {
			*out = append(*out, Finding{
				ID:          "INDEX_TOO_MANY_FIELDS",
				Severity:    SeverityBlocker,
				Category:    "index",
				Feature:     "Index Field Count (>100)",
				Location:    loc,
				Detail:      fmt.Sprintf("Index %s has %d key fields, exceeding the %d-field limit.", loc, len(idx.KeyFields), m.Limits.MaxFieldsPerIndex),
				Remediation: "Split or simplify this composite index to <= 100 fields.",
			})
		}

		// Index key types (deduplicated per index)
		seenTypes := make(map[string]bool)
		for _, kt := range idx.KeyTypes {
			lower := strings.ToLower(strings.TrimSpace(kt))
			if seenTypes[lower] {
				continue
			}
			seenTypes[lower] = true
			spec, ok := m.IndexTypes[lower]
			if !ok {
				continue
			}
			switch spec.Status {
			case "unsupported":
				*out = append(*out, Finding{
					ID:          "UNSUPPORTED_INDEX_TYPE",
					Severity:    SeverityBlocker,
					Category:    "index",
					Feature:     "Index type: " + lower,
					Location:    loc,
					Detail:      fmt.Sprintf("Index %s uses unsupported key type %q.", loc, lower),
					Remediation: spec.Note,
				})
			case "partial":
				*out = append(*out, Finding{
					ID:          "PARTIAL_INDEX_TYPE",
					Severity:    SeverityWarning,
					Category:    "index",
					Feature:     "Index type: " + lower,
					Location:    loc,
					Detail:      fmt.Sprintf("Index %s uses %q index definition requiring Firestore syntax adaptation.", loc, lower),
					Remediation: spec.Note,
				})
			}
		}

		if idx.HasPartialFilter {
			*out = append(*out, Finding{
				ID:          "UNSUPPORTED_INDEX_PARTIAL",
				Severity:    SeverityBlocker,
				Category:    "index",
				Feature:     "Partial Index (partialFilterExpression)",
				Location:    loc,
				Detail:      fmt.Sprintf("Index %s defines partialFilterExpression, which is not supported.", loc),
				Remediation: m.IndexProperties["partialFilterExpression"].Note,
			})
		}
		if idx.Hidden {
			*out = append(*out, Finding{
				ID:          "UNSUPPORTED_INDEX_HIDDEN",
				Severity:    SeverityWarning,
				Category:    "index",
				Feature:     "Hidden Index",
				Location:    loc,
				Detail:      fmt.Sprintf("Index %s is marked hidden; hidden indexes are not supported.", loc),
				Remediation: "Skip creating this index in Firestore if unused, or create it as an active index.",
			})
		}
		if idx.HasCaseInsensitiveCollation {
			*out = append(*out, Finding{
				ID:          "UNSUPPORTED_INDEX_COLLATION",
				Severity:    SeverityBlocker,
				Category:    "index",
				Feature:     "Case-Insensitive Index Collation",
				Location:    loc,
				Detail:      fmt.Sprintf("Index %s uses a case-insensitive collation (strength 1 or 2), which is not supported.", loc),
				Remediation: m.IndexProperties["collation_case_insensitive"].Note,
			})
		} else if idx.HasCollation {
			*out = append(*out, Finding{
				ID:          "UNSUPPORTED_INDEX_COLLATION",
				Severity:    SeverityBlocker,
				Category:    "index",
				Feature:     "Index Collation",
				Location:    loc,
				Detail:      fmt.Sprintf("Index %s specifies a non-simple collation, which is not supported.", loc),
				Remediation: m.IndexProperties["collation"].Note,
			})
		}
		if idx.HasStorageEngine {
			*out = append(*out, Finding{
				ID:          "UNSUPPORTED_INDEX_STORAGE_ENGINE",
				Severity:    SeverityWarning,
				Category:    "index",
				Feature:     "Index storageEngine Option",
				Location:    loc,
				Detail:      fmt.Sprintf("Index %s specifies a MongoDB storageEngine option.", loc),
				Remediation: m.IndexProperties["storageEngine"].Note,
			})
		}
		if idx.HasDropDups {
			*out = append(*out, Finding{
				ID:          "UNSUPPORTED_INDEX_DROP_DUPS",
				Severity:    SeverityWarning,
				Category:    "index",
				Feature:     "Index dropDups Option",
				Location:    loc,
				Detail:      fmt.Sprintf("Index %s carries legacy dropDups option.", loc),
				Remediation: m.IndexProperties["dropDups"].Note,
			})
		}
		if idx.AccessOpsKnown != nil && *idx.AccessOpsKnown && idx.AccessOps == 0 && !idx.Unique && !idx.IsTTL {
			*out = append(*out, Finding{
				ID:          "UNUSED_INDEX",
				Severity:    SeverityInfo,
				Category:    "index",
				Feature:     "Unused Index (0 accesses)",
				Location:    loc,
				Detail:      fmt.Sprintf("Secondary index %s recorded 0 accesses across reachable nodes since server startup.", loc),
				Remediation: "Review whether this index is still needed before recreating it on Firestore.",
			})
		}
	}
}

func evalQueryProfileAndSource(cap *schema.WorkloadCapture, m *Matrix, out *[]Finding) {
	var scanOps, scanCmds map[string]int
	if cap.SourceScan != nil {
		scanOps = cap.SourceScan.OperatorsFound
		scanCmds = cap.SourceScan.CommandsFound
	}
	evalMatrixObservedFeatures(matrixFeatureEvalParams{
		profileSource: cap.QueryProfile.Source,
		profileCounts: cap.QueryProfile.OperatorsSeen,
		scanCounts:    scanOps,
		sourceScan:    cap.SourceScan,
		matrixSpecs:   m.Operators,
		category:      "operator",
		label:         "Operator",
		unsupportedID: "UNSUPPORTED_OPERATOR",
		partialID:     "PARTIAL_OPERATOR",
		skipFn: func(op string, cnt int, allCounts map[string]int) bool {
			// $search inside {$text: {$search: "..."}} is a standard text-query parameter, not Atlas $search.
			if op == "$search" && allCounts["$text"] >= cnt {
				return true
			}
			// $geometry/$maxDistance/$minDistance inside $near queries are supported parameters.
			if (op == "$geometry" || op == "$maxDistance" || op == "$minDistance") &&
				allCounts["$near"] >= cnt &&
				allCounts["$geoWithin"] == 0 &&
				allCounts["$geoIntersects"] == 0 &&
				allCounts["$nearSphere"] == 0 {
				return true
			}
			return false
		},
	}, out)

	evalMatrixObservedFeatures(matrixFeatureEvalParams{
		profileSource: cap.QueryProfile.Source,
		profileCounts: cap.QueryProfile.CommandsSeen,
		scanCounts:    scanCmds,
		sourceScan:    cap.SourceScan,
		matrixSpecs:   m.Commands,
		category:      "command",
		label:         "Command",
		unsupportedID: "UNSUPPORTED_COMMAND",
		partialID:     "UNSUPPORTED_COMMAND",
	}, out)

	// Command options from QueryProfile.CommandOptionsSeen.
	optKeys := make([]string, 0, len(cap.QueryProfile.CommandOptionsSeen))
	for k, cnt := range cap.QueryProfile.CommandOptionsSeen {
		if cnt > 0 {
			optKeys = append(optKeys, k)
		}
	}
	sort.Strings(optKeys)
	for _, optKey := range optKeys {
		note := m.UnsupportedCommandOptions[optKey]
		if note == "" {
			note = fmt.Sprintf("Command option %s is not supported by Firestore Enterprise.", optKey)
		}
		sev := SeverityBlocker
		if optKey == "create.validator" || optKey == "create.validationLevel" || optKey == "create.validationAction" || optKey == "create.storageEngine" {
			sev = SeverityWarning
		}
		*out = append(*out, Finding{
			ID:          "UNSUPPORTED_COMMAND_OPTION",
			Severity:    sev,
			Category:    "command_option",
			Feature:     optKey,
			Location:    cap.QueryProfile.Source,
			Occurrences: cap.QueryProfile.CommandOptionsSeen[optKey],
			Detail:      fmt.Sprintf("Unsupported command option %s observed %d time(s) in %s.", optKey, cap.QueryProfile.CommandOptionsSeen[optKey], cap.QueryProfile.Source),
			Remediation: note,
		})
	}
}

type matrixFeatureEvalParams struct {
	profileSource string
	profileCounts map[string]int
	scanCounts    map[string]int
	sourceScan    *schema.SourceScanCapture
	matrixSpecs   map[string]FeatureSpec
	category      string
	label         string
	unsupportedID string
	partialID     string
	skipFn        func(name string, cnt int, allCounts map[string]int) bool
}

func evalMatrixObservedFeatures(p matrixFeatureEvalParams, out *[]Finding) {
	counts := make(map[string]int)
	sources := make(map[string][]string)
	for name, cnt := range p.profileCounts {
		if cnt > 0 {
			counts[name] += cnt
			sources[name] = append(sources[name], p.profileSource)
		}
	}
	for name, cnt := range p.scanCounts {
		if cnt > 0 {
			counts[name] += cnt
			sources[name] = append(sources[name], "source_scan")
		}
	}

	names := make([]string, 0, len(counts))
	for name := range counts {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		cnt := counts[name]
		if p.skipFn != nil && p.skipFn(name, cnt, counts) {
			continue
		}
		spec, ok := p.matrixSpecs[name]
		if !ok || spec.Status == "supported" {
			continue
		}
		sev := SeverityBlocker
		id := p.unsupportedID
		if spec.Status == "partial" {
			sev = SeverityWarning
			id = p.partialID
		}
		loc := strings.Join(sources[name], ", ")
		var sampleLocs []string
		if p.sourceScan != nil {
			for _, s := range p.sourceScan.SampleLocationLists[name] {
				if s != "" {
					sampleLocs = append(sampleLocs, s)
				}
			}
			if len(sampleLocs) == 0 {
				if single := p.sourceScan.SampleLocations[name]; single != "" {
					sampleLocs = []string{single}
				}
			}
		}
		*out = append(*out, Finding{
			ID:              id,
			Severity:        sev,
			Category:        p.category,
			Feature:         name,
			Location:        loc,
			SampleLocations: sampleLocs,
			Occurrences:     cnt,
			Detail:          fmt.Sprintf("%s %s (%s) observed %d time(s) in %s.", p.label, name, spec.Status, cnt, loc),
			Remediation:     spec.Note,
		})
	}
}

func evalCoverageNotices(cap *schema.WorkloadCapture, out *[]Finding) {
	if cap.QueryProfile.TotalSampledOps == 0 && cap.SourceScan == nil {
		*out = append(*out, Finding{
			ID:          "COVERAGE_NO_QUERY_DATA",
			Severity:    SeverityInfo,
			Category:    "coverage",
			Feature:     "Query & Operator Coverage",
			Detail:      "No query profile, slow-query log, or source directory was included; compatibility reflects schema, sampled documents, and indexes only.",
			Remediation: "Pass --mongo-log-file <mongodb.gz>, --enable-profiler, or --source-dir <repo> with --compatibility to inspect query operators and commands.",
		})
	}
	if !cap.CompatibilityCollected {
		*out = append(*out, Finding{
			ID:          "COVERAGE_OFFLINE_CAPTURE",
			Severity:    SeverityInfo,
			Category:    "coverage",
			Feature:     "Extended Compatibility Signals",
			Detail:      "This capture was collected without --compatibility; extended live signals (DBRef, composite _id validation, date/regex checks, collection collation/validators, command options) were not recorded.",
			Remediation: "Run `firesync assess start --compatibility` against the cluster for complete compatibility coverage.",
		})
	}
}

func severityRank(s string) int {
	switch s {
	case SeverityBlocker:
		return 0
	case SeverityWarning:
		return 1
	default:
		return 2
	}
}

func sortFindings(findings []Finding) {
	sort.Slice(findings, func(i, j int) bool {
		ri, rj := severityRank(findings[i].Severity), severityRank(findings[j].Severity)
		if ri != rj {
			return ri < rj
		}
		if findings[i].Category != findings[j].Category {
			return findings[i].Category < findings[j].Category
		}
		if findings[i].Feature != findings[j].Feature {
			return findings[i].Feature < findings[j].Feature
		}
		return findings[i].Location < findings[j].Location
	})
}

func summarizeFindings(findings []Finding) CompatibilitySummary {
	var sum CompatibilitySummary
	for _, f := range findings {
		switch f.Severity {
		case SeverityBlocker:
			sum.Blockers++
		case SeverityWarning:
			sum.Warnings++
		default:
			sum.Info++
		}
	}
	switch {
	case sum.Blockers > 0:
		sum.Status = "blocked"
	case sum.Warnings > 0:
		sum.Status = "warn"
	default:
		sum.Status = "pass"
	}
	return sum
}

func deriveProposedConfig(findings []Finding) []ProposedConfigChange {
	reasons := make(map[string][]string)
	for _, f := range findings {
		if f.AutoTransformFlag == "" {
			continue
		}
		label := f.Feature
		if f.Location != "" {
			label += " in " + f.Location
		}
		reasons[f.AutoTransformFlag] = append(reasons[f.AutoTransformFlag], label)
	}
	if len(reasons) == 0 {
		return nil
	}
	flags := make([]string, 0, len(reasons))
	for fl := range reasons {
		flags = append(flags, fl)
	}
	sort.Strings(flags)
	out := make([]ProposedConfigChange, 0, len(flags))
	for _, fl := range flags {
		rs := reasons[fl]
		sort.Strings(rs)
		reason := fmt.Sprintf("Detected %s", strings.Join(rs, "; "))
		if len(rs) > 3 {
			reason = fmt.Sprintf("Detected %s (+%d more)", strings.Join(rs[:3], "; "), len(rs)-3)
		}
		out = append(out, ProposedConfigChange{
			Flag:   fl,
			Value:  true,
			Reason: reason,
		})
	}
	return out
}

// SummarizeCapture builds a neutral CaptureSummary from a WorkloadCapture.
func SummarizeCapture(cap *schema.WorkloadCapture) CaptureSummary {
	if cap == nil {
		return CaptureSummary{QueryProfileSource: "none"}
	}
	sum := CaptureSummary{
		Label:              cap.Label,
		DatabasesCount:     len(cap.Cluster.DatabasesScanned),
		SnapshotsCount:     len(cap.Snapshots),
		QueryProfileSource: cap.QueryProfile.Source,
		QueryOpsSampled:    cap.QueryProfile.TotalSampledOps,
		ChangeStreamBursts: len(cap.ChangeStreamBursts),
	}
	if sum.QueryProfileSource == "" {
		sum.QueryProfileSource = "none"
	}
	for _, b := range cap.ChangeStreamBursts {
		sum.ChangeStreamEvents += b.TotalEvents
	}
	var collReadOps, collWriteOps int64
	dbSet := make(map[string]bool)
	for _, c := range cap.Collections {
		collReadOps += c.ObservedReadOps
		collWriteOps += c.ObservedWriteOps
		dbSet[c.Database] = true
		switch strings.ToLower(strings.TrimSpace(c.CollectionType)) {
		case "view":
			sum.ViewsCount++
		case "timeseries":
			sum.TimeSeriesCount++
			sum.CollectionsCount++
		default:
			sum.CollectionsCount++
		}
		if c.Capped {
			sum.CappedCount++
		}
		sum.TotalIndexes += len(c.Indexes)
		sum.TotalDocuments += c.DocumentCount
		sum.TotalLogicalBSONBytes += c.LogicalBSONBytes
		sum.SampledDocuments += c.SampledDocs
	}
	if len(dbSet) > sum.DatabasesCount {
		sum.DatabasesCount = len(dbSet)
	}
	ops := make(map[string]bool)
	for k, v := range cap.QueryProfile.OperatorsSeen {
		if v > 0 {
			ops[k] = true
		}
	}
	cmds := make(map[string]bool)
	for k, v := range cap.QueryProfile.CommandsSeen {
		if v > 0 {
			cmds[k] = true
		}
	}
	if cap.SourceScan != nil {
		sum.SourceFilesScanned = cap.SourceScan.FilesScanned
		for k, v := range cap.SourceScan.OperatorsFound {
			if v > 0 {
				ops[k] = true
			}
		}
		for k, v := range cap.SourceScan.CommandsFound {
			if v > 0 {
				cmds[k] = true
			}
		}
	}
	sum.DistinctOperators = len(ops)
	sum.DistinctCommands = len(cmds)

	snapSum := capturefile.SummarizeSnapshotWindow(cap.Snapshots)
	sum.ObservedWindowSecs = snapSum.WindowSeconds
	sum.NodesObserved = snapSum.NodesObserved
	sum.ObservedReadOps = snapSum.ReadOps
	sum.ObservedWriteOps = snapSum.WriteOps
	if sum.ObservedReadOps == 0 && collReadOps > 0 {
		sum.ObservedReadOps = collReadOps
	}
	if sum.ObservedWriteOps == 0 && collWriteOps > 0 {
		sum.ObservedWriteOps = collWriteOps
	}
	return sum
}
