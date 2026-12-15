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

package verifier

import "time"

// RunStatus represents the overall or per-collection verification verdict.
type RunStatus string

const (
	StatusMatch      RunStatus = "MATCH"
	StatusMismatch   RunStatus = "MISMATCH"
	StatusIncomplete RunStatus = "INCOMPLETE"
)

// CollectionStat is one JSONL row written to collection_stats.jsonl.
type CollectionStat struct {
	RunID              string    `json:"run_id"`
	SourceDatabase     string    `json:"source_database"`
	TargetDatabase     string    `json:"target_database"`
	SourceCollection   string    `json:"source_collection"`
	TargetCollection   string    `json:"target_collection"`
	Status             RunStatus `json:"status"`
	SourceDocCount     int64     `json:"source_doc_count"`
	TargetDocCount     int64     `json:"target_doc_count"`
	MatchedDocCount    int64     `json:"matched_doc_count"`
	MismatchedDocCount int64     `json:"mismatched_doc_count"`
	MissingInTarget    int64     `json:"missing_in_target"`
	ExtraInTarget      int64     `json:"extra_in_target"`
	StartTimestamp     time.Time `json:"start_timestamp"`
	EndTimestamp       time.Time `json:"end_timestamp"`
}

// ValidationSummary is written as validation_summary.json at the root of the run directory.
type ValidationSummary struct {
	RunID                 string    `json:"run_id"`
	SourceDatabase        string    `json:"source_database"`
	TargetDatabase        string    `json:"target_database"`
	Status                RunStatus `json:"status"`
	TotalCollections      int       `json:"total_collections"`
	MatchedCollections    int       `json:"matched_collections"`
	MismatchedCollections int       `json:"mismatched_collections"`
	IncompleteCollections int       `json:"incomplete_collections"`
	TotalSourceDocs       int64     `json:"total_source_docs"`
	TotalTargetDocs       int64     `json:"total_target_docs"`
	TotalMatchedDocs      int64     `json:"total_matched_docs"`
	TotalMismatchedDocs   int64     `json:"total_mismatched_docs"`
	TotalMissingInTarget  int64     `json:"total_missing_in_target"`
	TotalExtraInTarget    int64     `json:"total_extra_in_target"`
	StartTimestamp        time.Time `json:"start_timestamp"`
	EndTimestamp          time.Time `json:"end_timestamp"`
}
