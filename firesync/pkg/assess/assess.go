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

// Package assess exposes the neutral, value-free MongoDB inspection, log-parsing,
// anonymization, and synthetic capture helpers of firesync assess.
package assess

import (
	"io"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/collector"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/inspector"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/simulate"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

// Public aliases for the neutral mongo-capture/1.0 wire schema types.
type (
	WorkloadCapture          = schema.WorkloadCapture
	CheckpointRecord         = schema.CheckpointRecord
	ClusterMetadata          = schema.ClusterMetadata
	CollectionCapture        = schema.CollectionCapture
	IndexCapture             = schema.IndexCapture
	DocShapeSample           = schema.DocShapeSample
	IndexEntrySample         = schema.IndexEntrySample
	BSONShapeMetrics         = schema.BSONShapeMetrics
	NodeCounterSnapshot      = schema.NodeCounterSnapshot
	QueryProfileCapture      = schema.QueryProfileCapture
	QueryScanSample          = schema.QueryScanSample
	ChangeStreamBurst        = schema.ChangeStreamBurst
	ChangeStreamUsageCapture = schema.ChangeStreamUsageCapture
	SourceScanCapture        = schema.SourceScanCapture
)

// DocInspectionReport holds both the per-document neutral shape sample and document-level
// structural summary metrics extracted by InspectRawDocument.
type DocInspectionReport struct {
	Sample                  DocShapeSample
	MaxFieldNameBytes       int
	MaxFieldPathBytes       int
	MaxFieldValueBytes      int64
	EmptyFieldNameHits      int
	InvalidUTF8FieldHits    int
	DunderFieldNameHits     int
	DBRefHits               int
	NestedLongFieldNameHits int
	ReservedFieldNameHits   int
	InvalidCompositeIDHits  int
	OutOfRangeDateHits      int
	InvalidRegexOptionHits  int
	BSONTypeCounts          map[string]int
	IDRawBytes              int64
	IDInvalidUTF8           bool
	IDDunder                bool
}

// InspectOptions controls optional BSON compatibility inspections during document sampling.
type InspectOptions = inspector.InspectOptions

// Redactor deterministically hashes database, collection, index, field, and node names
// when anonymization is enabled.
type Redactor struct {
	inner *anonymize.Redactor
}

// NewRedactor constructs an optional namespace/field redactor.
func NewRedactor(enabled bool, salt string) *Redactor {
	return &Redactor{inner: anonymize.New(enabled, salt)}
}

func (r *Redactor) unwrap() *anonymize.Redactor {
	if r == nil {
		return nil
	}
	return r.inner
}

// Enabled reports whether identifier anonymization is active.
func (r *Redactor) Enabled() bool { return r.unwrap().Enabled() }

// DB returns the redacted database name when enabled, or name unchanged.
func (r *Redactor) DB(name string) string { return r.unwrap().DB(name) }

// Collection returns the redacted collection name when enabled, or name unchanged.
func (r *Redactor) Collection(name string) string { return r.unwrap().Collection(name) }

// Index returns the redacted index name when enabled, preserving _id_.
func (r *Redactor) Index(name string) string { return r.unwrap().Index(name) }

// Field returns the redacted field path when enabled, preserving _id.
func (r *Redactor) Field(name string) string { return r.unwrap().Field(name) }

// Node returns the redacted node identifier when enabled.
func (r *Redactor) Node(name string) string { return r.unwrap().Node(name) }

// Namespace returns the redacted "db.collection" namespace when enabled.
func (r *Redactor) Namespace(ns string) string { return r.unwrap().Namespace(ns) }

// ScrubURI strips userinfo/passwords and secret query parameters from a MongoDB URI.
func ScrubURI(rawURI string) string {
	return anonymize.ScrubURI(rawURI)
}

// InspectRawDocument extracts neutral, PII-free BSON structural shape metrics.
func InspectRawDocument(raw bson.Raw) DocInspectionReport {
	return InspectRawDocumentWithOptions(raw, InspectOptions{})
}

// InspectRawDocumentWithOptions extracts neutral, PII-free BSON structural shape metrics and
// optionally records Firestore compatibility hit counters when opts.CheckCompatibility is true.
func InspectRawDocumentWithOptions(raw bson.Raw, opts InspectOptions) DocInspectionReport {
	return DocInspectionReport(inspector.InspectRawDocumentWithOptions(raw, opts))
}

// InspectIndexOnDocument extracts neutral per-index entry shape metrics for one document.
func InspectIndexOnDocument(raw bson.Raw, indexName string, keyFields, keyTypes []string, sparse bool) IndexEntrySample {
	return inspector.InspectIndexOnDocument(raw, indexName, keyFields, keyTypes, sparse)
}

// ParseMongoDBLogReader parses MongoDB JSON (4.4+) or plain-text (2.6-4.2) slow-query logs.
func ParseMongoDBLogReader(r io.Reader, redactor *Redactor) (QueryProfileCapture, error) {
	return collector.ParseMongoDBLogReader(r, redactor.unwrap())
}

// ParseMongoDBLogReaderWithCS parses MongoDB logs and returns both query profile metrics and
// any detected customer Change Stream usage summary.
func ParseMongoDBLogReaderWithCS(r io.Reader, redactor *Redactor) (QueryProfileCapture, *ChangeStreamUsageCapture, error) {
	return collector.ParseMongoDBLogReaderWithCS(r, redactor.unwrap())
}

// ParseMongoDBLogFile parses an offline MongoDB .log or .gz slow-query log file.
func ParseMongoDBLogFile(path string, redactor *Redactor) (QueryProfileCapture, error) {
	return collector.ParseMongoDBLogFile(path, redactor.unwrap())
}

// ParseMongoDBLogFileWithCS parses an offline MongoDB .log or .gz file and returns both
// query profile metrics and any detected customer Change Stream usage summary.
func ParseMongoDBLogFileWithCS(path string, redactor *Redactor) (QueryProfileCapture, *ChangeStreamUsageCapture, error) {
	return collector.ParseMongoDBLogFileWithCS(path, redactor.unwrap())
}

// BuildSyntheticCapture creates a deterministic synthetic WorkloadCapture for dry-run validation.
func BuildSyntheticCapture(toolVersion string, durationHours float64) *WorkloadCapture {
	return simulate.BuildSyntheticCapture(toolVersion, durationHours)
}
