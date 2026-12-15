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
	"strings"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/firesyncrules"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

// PrereqOptions configures FireSync source readiness evaluation.
type PrereqOptions struct {
	FullDocumentMode string // Optional FireSync fullDocumentMode from config ("updateLookup", "whenAvailable", "required", "default")
}

// EvaluatePrerequisites checks FireSync source MongoDB readiness from a WorkloadCapture.
// The rules match FireSync's runtime source prerequisite checks (version floors, replica set /
// sharded topology, oplog window, and changeStreamPreAndPostImages configuration).
func EvaluatePrerequisites(cap *schema.WorkloadCapture, opts PrereqOptions) []PrerequisiteCheck {
	if cap == nil {
		return nil
	}
	mode := firesyncrules.NormalizeFullDocumentMode(opts.FullDocumentMode)

	var checks []PrerequisiteCheck
	checks = append(checks, checkSourceVersion(cap.Cluster.MongoDBVersion, mode))
	checks = append(checks, checkSourceTopology(cap.Cluster))
	checks = append(checks, checkOplogRetention(cap.Cluster))
	checks = append(checks, checkPreAndPostImages(cap, mode))
	return checks
}

func checkSourceVersion(rawVer, normalizedMode string) PrerequisiteCheck {
	ver, err := firesyncrules.ParseMongoVersionString(rawVer)
	if err != nil {
		return PrerequisiteCheck{
			Name:        "source_version",
			Status:      StatusUnknown,
			Summary:     "Source MongoDB server version could not be determined from capture.",
			Remediation: "Verify buildInfo permissions on the source cluster (FireSync requires MongoDB 4.0.21+, 4.2.10+, 4.4.2+, or 5.0+).",
		}
	}

	if !firesyncrules.IsSupportedCDCVersion(ver) {
		return PrerequisiteCheck{
			Name:        "source_version",
			Status:      StatusFail,
			Summary:     fmt.Sprintf("MongoDB %s is below FireSync's minimum supported Change Stream version.", ver),
			Remediation: "Upgrade source MongoDB to 4.0.21+, 4.2.10+, 4.4.2+, or 5.0+ for live CDC migrations (or use offline export/import).",
		}
	}
	if firesyncrules.RequiresMongo6ForFullDocumentMode(normalizedMode) && ver.Major < 6 {
		return PrerequisiteCheck{
			Name:        "source_version",
			Status:      StatusFail,
			Summary:     fmt.Sprintf("MongoDB %s does not support fullDocumentMode=%q (requires 6.0+).", ver, normalizedMode),
			Remediation: "Use fullDocumentMode \"updateLookup\" or upgrade source MongoDB to 6.0+.",
		}
	}
	if firesyncrules.IsAboveVerifiedMongoVersion(ver) {
		return PrerequisiteCheck{
			Name:        "source_version",
			Status:      StatusWarn,
			Summary:     fmt.Sprintf("MongoDB %s is newer than the officially verified 4.0-8.0 range.", ver),
			Remediation: "Validate driver wire compatibility and run a staging dry run before production migration.",
		}
	}
	return PrerequisiteCheck{
		Name:    "source_version",
		Status:  StatusPass,
		Summary: fmt.Sprintf("MongoDB %s meets FireSync Change Stream version requirements.", ver),
	}
}

func checkSourceTopology(cluster schema.ClusterMetadata) PrerequisiteCheck {
	topo := strings.ToLower(strings.TrimSpace(cluster.TopologyType))
	switch topo {
	case "replicaset":
		detail := fmt.Sprintf("Replica set topology (%d node(s)) supports Change Streams.", cluster.NodeCount)
		if cluster.ReplicaSetName != "" {
			detail = fmt.Sprintf("Replica set %q (%d node(s)) supports Change Streams.", cluster.ReplicaSetName, cluster.NodeCount)
		}
		return PrerequisiteCheck{
			Name:    "source_topology",
			Status:  StatusPass,
			Summary: detail,
		}
	case "sharded":
		return PrerequisiteCheck{
			Name:    "source_topology",
			Status:  StatusPass,
			Summary: fmt.Sprintf("Sharded cluster (%d shard(s), %d node(s)) supports Change Streams.", cluster.ShardCount, cluster.NodeCount),
		}
	case "standalone":
		return PrerequisiteCheck{
			Name:        "source_topology",
			Status:      StatusFail,
			Summary:     "Standalone MongoDB does not maintain an oplog and cannot serve Change Streams for FireSync CDC.",
			Remediation: "Convert the source to a single-node replica set for live CDC, or run backfill-only during a maintenance window.",
		}
	default:
		return PrerequisiteCheck{
			Name:        "source_topology",
			Status:      StatusUnknown,
			Summary:     "Source topology could not be verified from capture.",
			Remediation: "Ensure the read-only user can run hello/isMaster on admin.",
		}
	}
}

func checkOplogRetention(cluster schema.ClusterMetadata) PrerequisiteCheck {
	topo := strings.ToLower(strings.TrimSpace(cluster.TopologyType))
	if topo == "standalone" {
		return PrerequisiteCheck{
			Name:        "oplog_retention",
			Status:      StatusFail,
			Summary:     "No oplog available on standalone deployment.",
			Remediation: "Replica set or sharded cluster oplog is required for zero-downtime CDC.",
		}
	}
	sec := cluster.OplogWindowSeconds
	if sec <= 0 {
		return PrerequisiteCheck{
			Name:        "oplog_retention",
			Status:      StatusWarn,
			Summary:     "Oplog retention window could not be measured (local.oplog.rs unreadable or empty).",
			Remediation: "Grant read access to local.oplog.rs or verify your oplog holds at least 24h (longer than expected backfill duration).",
		}
	}
	hours := sec / 3600
	mins := (sec % 3600) / 60
	const recommendedMinOplogSecs = 24 * 3600
	if sec < recommendedMinOplogSecs {
		return PrerequisiteCheck{
			Name:        "oplog_retention",
			Status:      StatusWarn,
			Summary:     fmt.Sprintf("Oplog retention window is ~%dh %dm (%ds), which is below the 24h recommended floor.", hours, mins, sec),
			Remediation: "Increase oplog size so retention comfortably exceeds the expected backfill duration plus a safety margin.",
		}
	}
	return PrerequisiteCheck{
		Name:    "oplog_retention",
		Status:  StatusPass,
		Summary: fmt.Sprintf("Oplog retention window is ~%dh %dm (%ds).", hours, mins, sec),
	}
}

func checkPreAndPostImages(cap *schema.WorkloadCapture, normalizedMode string) PrerequisiteCheck {
	totalNonView := 0
	enabledCount := 0
	for _, c := range cap.Collections {
		if strings.EqualFold(c.CollectionType, "view") {
			continue
		}
		totalNonView++
		if c.HasPreAndPostImages {
			enabledCount++
		}
	}
	if totalNonView == 0 {
		return PrerequisiteCheck{
			Name:    "pre_and_post_images",
			Status:  StatusUnknown,
			Summary: "No non-view collections captured to evaluate changeStreamPreAndPostImages.",
		}
	}
	missingCount := totalNonView - enabledCount

	expNote := ""
	if exp := cap.Cluster.PreAndPostImagesExpireAfterSeconds; exp > 0 {
		expNote = fmt.Sprintf(" (expireAfterSeconds=%ds)", exp)
	}

	switch normalizedMode {
	case "required":
		if missingCount > 0 {
			return PrerequisiteCheck{
				Name:        "pre_and_post_images",
				Status:      StatusFail,
				Summary:     fmt.Sprintf("fullDocumentMode is 'required', but %d/%d collection(s) do not have changeStreamPreAndPostImages enabled.", missingCount, totalNonView),
				Remediation: "Enable changeStreamPreAndPostImages via collMod on missing collections or switch fullDocumentMode to 'updateLookup'.",
			}
		}
		return PrerequisiteCheck{
			Name:    "pre_and_post_images",
			Status:  StatusPass,
			Summary: fmt.Sprintf("changeStreamPreAndPostImages enabled on all %d collection(s)%s.", enabledCount, expNote),
		}
	case "whenavailable":
		if missingCount > 0 {
			return PrerequisiteCheck{
				Name:        "pre_and_post_images",
				Status:      StatusWarn,
				Summary:     fmt.Sprintf("fullDocumentMode is 'whenAvailable', but %d/%d collection(s) lack changeStreamPreAndPostImages%s.", missingCount, totalNonView, expNote),
				Remediation: "Enable changeStreamPreAndPostImages on remaining collections so update events include full post-images.",
			}
		}
		return PrerequisiteCheck{
			Name:    "pre_and_post_images",
			Status:  StatusPass,
			Summary: fmt.Sprintf("changeStreamPreAndPostImages enabled on all %d collection(s)%s.", enabledCount, expNote),
		}
	default:
		if enabledCount == totalNonView {
			return PrerequisiteCheck{
				Name:        "pre_and_post_images",
				Status:      StatusPass,
				Summary:     fmt.Sprintf("changeStreamPreAndPostImages enabled on all %d collection(s)%s.", enabledCount, expNote),
				Remediation: "You can set fullDocumentMode to \"required\" to avoid updateLookup point lookups during CDC.",
			}
		}
		return PrerequisiteCheck{
			Name:        "pre_and_post_images",
			Status:      StatusPass,
			Summary:     fmt.Sprintf("changeStreamPreAndPostImages enabled on %d/%d collection(s)%s (updateLookup fallback active).", enabledCount, totalNonView, expNote),
			Remediation: "Optional: enable changeStreamPreAndPostImages on MongoDB 6.0+ and set fullDocumentMode to \"required\" for higher CDC throughput.",
		}
	}
}
