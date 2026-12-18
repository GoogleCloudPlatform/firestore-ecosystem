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

// Package capturefile implements canonical loading and multi-session merge semantics
// for firesync assess JSON capture files and append-only JSONL checkpoints.
package capturefile

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

// Load reads a WorkloadCapture from a standard JSON file or replays and merges an append-only
// JSONL checkpoint file (.jsonl). Malformed/truncated trailing JSONL lines are skipped with a
// diagnostic note written to stderr, unless zero valid records exist.
func Load(path string, stderr io.Writer) (*schema.WorkloadCapture, error) {
	if stderr == nil {
		stderr = io.Discard
	}
	clean := filepath.Clean(path)
	if strings.HasSuffix(strings.ToLower(clean), ".jsonl") {
		return loadJSONL(clean, stderr)
	}
	raw, err := os.ReadFile(clean)
	if err != nil {
		return nil, err
	}
	var capture schema.WorkloadCapture
	if err := json.Unmarshal(raw, &capture); err != nil {
		return nil, err
	}
	return &capture, nil
}

func loadJSONL(clean string, stderr io.Writer) (*schema.WorkloadCapture, error) {
	f, err := os.Open(clean)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	st := &jsonlReplayState{}
	var nonEmptyLines, validRecords, badLines int
	reader := bufio.NewReaderSize(f, 64*1024)
	for {
		rawLine, rerr := reader.ReadString('\n')
		line := strings.TrimSpace(rawLine)
		if line != "" {
			nonEmptyLines++
			var rec schema.CheckpointRecord
			if err := json.Unmarshal([]byte(line), &rec); err != nil || rec.RecordType == "" {
				badLines++
			} else {
				validRecords++
				st.apply(&rec)
			}
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				break
			}
			st.flushSessionProf()
			return &st.capture, rerr
		}
	}
	st.flushSessionProf()
	if nonEmptyLines > 0 && validRecords == 0 {
		return nil, fmt.Errorf("invalid JSONL checkpoint %q: %d malformed line(s), 0 valid records", clean, badLines)
	}
	if badLines > 0 {
		fmt.Fprintf(stderr, "[firesync assess] note: skipped %d malformed/truncated line(s) while reading %s\n", badLines, clean)
	}
	return &st.capture, nil
}

type jsonlReplayState struct {
	capture        schema.WorkloadCapture
	priorCompat    bool
	sessionCompat  bool
	sessionProf    schema.QueryProfileCapture
	hasSessionProf bool
}

func (st *jsonlReplayState) flushSessionProf() {
	if !st.hasSessionProf {
		return
	}
	st.capture.QueryProfile = mergeQueryProfiles(st.capture.QueryProfile, st.sessionProf)
	st.sessionProf = schema.QueryProfileCapture{}
	st.hasSessionProf = false
}

func (st *jsonlReplayState) apply(rec *schema.CheckpointRecord) {
	switch rec.RecordType {
	case "header":
		st.flushSessionProf()
		if rec.Header != nil {
			st.priorCompat = st.capture.CompatibilityCollected
			st.sessionCompat = rec.Header.CompatibilityCollected
			mergeHeader(&st.capture, rec.Header)
		}
	case "collection":
		if rec.Collection != nil {
			st.capture.Collections = mergeCollectionsWithMode(st.capture.Collections, []schema.CollectionCapture{*rec.Collection}, st.priorCompat || st.capture.CompatibilityCollected, st.sessionCompat, false)
		}
	case "collections":
		if len(rec.Collections) > 0 {
			st.capture.Collections = mergeCollectionsWithMode(st.capture.Collections, rec.Collections, st.priorCompat || st.capture.CompatibilityCollected, st.sessionCompat, false)
		}
	case "snapshot":
		if rec.Snapshot != nil {
			st.capture.Snapshots = append(st.capture.Snapshots, *rec.Snapshot)
		}
	case "changestream_burst":
		if rec.CSBurst != nil {
			st.capture.ChangeStreamBursts = append(st.capture.ChangeStreamBursts, *rec.CSBurst)
		}
	case "changestream_usage":
		if rec.CSUsage != nil {
			st.capture.ChangeStreamUsage = mergeChangeStreamUsage(st.capture.ChangeStreamUsage, rec.CSUsage)
		}
	case "query_profile":
		if rec.QueryProf != nil && (rec.QueryProf.TotalSampledOps > 0 || rec.QueryProf.DMLTotalSampled > 0 || (!st.hasSessionProf && st.capture.QueryProfile.TotalSampledOps == 0 && st.capture.QueryProfile.DMLTotalSampled == 0)) {
			st.sessionProf = *rec.QueryProf
			st.hasSessionProf = true
		}
	case "source_scan":
		if rec.SourceScan != nil {
			st.capture.SourceScan = rec.SourceScan
		}
	case "warnings":
		if len(rec.Warnings) > 0 {
			st.capture.Warnings = mergeUniqueStrings(st.capture.Warnings, rec.Warnings)
		}
	}
}

func mergeHeader(capture, h *schema.WorkloadCapture) {
	if h.SchemaVersion != "" {
		capture.SchemaVersion = h.SchemaVersion
	}
	if h.ToolVersion != "" {
		capture.ToolVersion = h.ToolVersion
	}
	if !h.GeneratedAt.IsZero() {
		capture.GeneratedAt = h.GeneratedAt
	}
	if h.Label != "" {
		capture.Label = h.Label
	}
	if h.WindowWeightHours != 0 {
		capture.WindowWeightHours = h.WindowWeightHours
	}
	capture.Anonymized = capture.Anonymized || h.Anonymized
	capture.CompatibilityCollected = capture.CompatibilityCollected || h.CompatibilityCollected
	capture.Cluster = mergeClusterMetadata(capture.Cluster, h.Cluster)
	if len(h.Warnings) > 0 {
		capture.Warnings = mergeUniqueStrings(capture.Warnings, h.Warnings)
	}
	if len(h.Collections) > 0 {
		capture.Collections = mergeCollectionsWithMode(capture.Collections, h.Collections, capture.CompatibilityCollected, h.CompatibilityCollected, false)
	}
	if len(h.Snapshots) > 0 {
		capture.Snapshots = append(capture.Snapshots, h.Snapshots...)
	}
	if len(h.ChangeStreamBursts) > 0 {
		capture.ChangeStreamBursts = append(capture.ChangeStreamBursts, h.ChangeStreamBursts...)
	}
	if h.ChangeStreamUsage != nil {
		capture.ChangeStreamUsage = mergeChangeStreamUsage(capture.ChangeStreamUsage, h.ChangeStreamUsage)
	}
	if h.QueryProfile.TotalSampledOps > 0 || h.QueryProfile.DMLTotalSampled > 0 || len(h.QueryProfile.OperatorsSeen) > 0 || len(h.QueryProfile.CommandsSeen) > 0 {
		capture.QueryProfile = mergeQueryProfiles(capture.QueryProfile, h.QueryProfile)
	}
	if capture.SourceScan == nil && h.SourceScan != nil {
		capture.SourceScan = h.SourceScan
	}
}

func mergeClusterMetadata(existing, incoming schema.ClusterMetadata) schema.ClusterMetadata {
	out := existing
	if incoming.ClusterID != "" {
		out.ClusterID = incoming.ClusterID
	}
	if incoming.TopologyType != "" {
		out.TopologyType = incoming.TopologyType
	}
	if incoming.MongoDBVersion != "" {
		out.MongoDBVersion = incoming.MongoDBVersion
	}
	out.IsAtlas = out.IsAtlas || incoming.IsAtlas
	if incoming.ReplicaSetName != "" {
		out.ReplicaSetName = incoming.ReplicaSetName
	}
	if incoming.ShardCount > 0 {
		out.ShardCount = incoming.ShardCount
	}
	if incoming.NodeCount > 0 {
		out.NodeCount = incoming.NodeCount
	}
	if incoming.NodesUnreachable > 0 {
		out.NodesUnreachable = incoming.NodesUnreachable
	}
	if len(incoming.NodesDiscovered) > 0 {
		out.NodesDiscovered = mergeUniqueStrings(out.NodesDiscovered, incoming.NodesDiscovered)
	}
	if len(incoming.DatabasesScanned) > 0 {
		out.DatabasesScanned = mergeUniqueStrings(out.DatabasesScanned, incoming.DatabasesScanned)
	}
	if incoming.OplogWindowSeconds > 0 {
		out.OplogWindowSeconds = incoming.OplogWindowSeconds
	}
	if incoming.PreAndPostImagesExpireAfterSeconds > 0 {
		out.PreAndPostImagesExpireAfterSeconds = incoming.PreAndPostImagesExpireAfterSeconds
	}
	return out
}

func mergeChangeStreamUsage(existing, incoming *schema.ChangeStreamUsageCapture) *schema.ChangeStreamUsageCapture {
	if incoming == nil || !incoming.Detected {
		return existing
	}
	if existing == nil || !existing.Detected {
		cp := *incoming
		cp.DetectionSources = append([]string(nil), incoming.DetectionSources...)
		sort.Strings(cp.DetectionSources)
		return &cp
	}
	out := *existing
	out.Detected = true
	if incoming.MaxConcurrentConsumers > out.MaxConcurrentConsumers {
		out.MaxConcurrentConsumers = incoming.MaxConcurrentConsumers
	}
	out.UsesDefaultMode = out.UsesDefaultMode || incoming.UsesDefaultMode
	out.UsesUpdateLookup = out.UsesUpdateLookup || incoming.UsesUpdateLookup
	out.UsesHistoricalPrePostImages = out.UsesHistoricalPrePostImages || incoming.UsesHistoricalPrePostImages
	if incoming.NamespacesObserved > out.NamespacesObserved {
		out.NamespacesObserved = incoming.NamespacesObserved
	}
	out.DetectionSources = mergeUniqueStrings(out.DetectionSources, incoming.DetectionSources)
	sort.Strings(out.DetectionSources)
	return &out
}

func mergeUniqueStrings(existing, incoming []string) []string {
	seen := make(map[string]bool, len(existing))
	out := make([]string, 0, len(existing)+len(incoming))
	for _, s := range existing {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	for _, s := range incoming {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}
