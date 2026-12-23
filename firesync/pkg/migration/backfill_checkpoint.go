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

package migration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/bsonutil"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/state"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// BSONType aliases bsonutil.Type to preserve source and type compatibility for
// exported checkpoint APIs (such as PartitionCheckpoint.TypeProgress), legacy
// pkg/migration callers, unit tests, and existing firesync/e2e tests while
// pkg/migration is incrementally migrated to internal packages.
//
// TODO: Remove this re-export once legacy pkg/migration is retired and firesync/e2e no longer depends on pkg/migration.
type BSONType = bsonutil.Type

// BSON type constants re-exported from internal/bsonutil to preserve compatibility
// for legacy pkg/migration callers, unit tests, and existing firesync/e2e tests
// while pkg/migration is incrementally migrated to internal packages.
//
// TODO: Remove these re-exports once legacy pkg/migration is retired and firesync/e2e no longer depends on pkg/migration.
const (
	BSONTypeNumber    BSONType = bsonutil.TypeNumber    // Encompasses int32, int64, double, decimal128
	BSONTypeObjectID  BSONType = bsonutil.TypeObjectID  // 12-byte BSON ObjectId
	BSONTypeString    BSONType = bsonutil.TypeString    // UTF-8 string
	BSONTypeObject    BSONType = bsonutil.TypeObject    // Embedded document / composite _id
	BSONTypeBinary    BSONType = bsonutil.TypeBinary    // Binary data / UUID
	BSONTypeDate      BSONType = bsonutil.TypeDate      // UTC DateTime
	BSONTypeTimestamp BSONType = bsonutil.TypeTimestamp // BSON Timestamp
	BSONTypeBool      BSONType = bsonutil.TypeBool      // Boolean
	BSONTypeRegex     BSONType = bsonutil.TypeRegex     // Regular expression
	BSONTypeMaxKey    BSONType = bsonutil.TypeMaxKey    // BSON MaxKey
)

// TypeRangeBoundary represents the range boundaries and progress bookmark for a specific BSON _id type.
// Bounds semantics:
//   - RangeStartID: Lower boundary for the partition (inclusive: $gte). Nil for the first partition (unbounded start).
//   - RangeEndID: Upper boundary for the partition (exclusive: $lt). Nil for the last partition (unbounded end).
//   - SavedLastID: The progress bookmark for this type. The document with this ID has been migrated, but to keep the logic easy, we use the same semantics as the partition boundaries (inclusive resume: $gte). Nil if no documents have been migrated yet.
type TypeRangeBoundary struct {
	BSONType     BSONType `bson:"bsonType" json:"bsonType"`
	RangeStartID any      `bson:"rangeStartId,omitempty" json:"rangeStartId,omitempty"`
	RangeEndID   any      `bson:"rangeEndId,omitempty" json:"rangeEndId,omitempty"`
	SavedLastID  any      `bson:"savedLastId,omitempty" json:"savedLastId,omitempty"`
}

// PartitionCheckpoint represents the checkpoint state for a single reader partition.
type PartitionCheckpoint struct {
	Database                string                          `bson:"database" json:"database"`
	Collection              string                          `bson:"collection" json:"collection"`
	PartitionIndex          int                             `bson:"partitionIndex" json:"partitionIndex"`
	TotalSplits             int                             `bson:"totalSplits" json:"totalSplits"`
	ConfigMaxSplits         int                             `bson:"configMaxSplits,omitempty" json:"configMaxSplits,omitempty"`
	TypeProgress            map[BSONType]*TypeRangeBoundary `bson:"typeProgress" json:"typeProgress"`
	ApproximateDocsMigrated int64                           `bson:"approximateDocsMigrated" json:"approximateDocsMigrated"`
	UpdatedAt               time.Time                       `bson:"updatedAt" json:"updatedAt"`
	Completed               bool                            `bson:"completed,omitempty" json:"completed,omitempty"`
}

// IsCompleted returns whether this partition checkpoint has finished its scan completely.
func (cp *PartitionCheckpoint) IsCompleted() bool {
	return cp != nil && cp.Completed
}

// getCollectionPartitionPrefix returns the standard filename prefix for a given database and collection partition checkpoint.
func getCollectionPartitionPrefix(db, collection string) string {
	return fmt.Sprintf("backfillCheckpoint-%s-%s-partition-", db, collection)
}

// GetPartitionCheckpointPath formats the standard file path for a partition checkpoint file.
func GetPartitionCheckpointPath(dir, db, collection string, partitionIndex, totalSplits int) string {
	filename := fmt.Sprintf("%s%d-of-%d.json", getCollectionPartitionPrefix(db, collection), partitionIndex, totalSplits)
	return filepath.Join(dir, filename)
}

// SavePartitionCheckpoint saves a partition checkpoint atomically using Extended JSON.
func SavePartitionCheckpoint(filePath string, checkpoint *PartitionCheckpoint) error {
	if checkpoint == nil {
		return fmt.Errorf("partition checkpoint should not be nil")
	}

	if err := state.EnsureDir(filepath.Dir(filePath)); err != nil {
		return err
	}

	if checkpoint.UpdatedAt.IsZero() {
		checkpoint.UpdatedAt = time.Now().UTC()
	}

	data, err := bson.MarshalExtJSON(checkpoint, true, false)
	if err != nil {
		return fmt.Errorf("failed to marshal partition checkpoint with extended JSON: %w", err)
	}

	var formatted bytes.Buffer
	if err := json.Indent(&formatted, data, "", "  "); err != nil {
		return fmt.Errorf("failed to format partition checkpoint JSON: %w", err)
	}
	formatted.WriteByte('\n')

	return writeAtomic(filePath, formatted.Bytes(), 0644)
}

// LoadPartitionCheckpoint loads a partition checkpoint from disk using Extended JSON.
func LoadPartitionCheckpoint(filePath string) (*PartitionCheckpoint, error) {
	if _, err := os.Stat(filePath); os.IsNotExist(err) {
		return nil, nil
	}

	data, err := os.ReadFile(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to read partition checkpoint file: %w", err)
	}

	var cp PartitionCheckpoint
	if err := bson.UnmarshalExtJSON(data, false, &cp); err != nil {
		return nil, fmt.Errorf("failed to unmarshal partition checkpoint with extended JSON: %w", err)
	}

	return &cp, nil
}

// ListPartitionCheckpoints returns all partition checkpoints for a given database and collection sorted by partition index.
func ListPartitionCheckpoints(dir, db, collection string) ([]*PartitionCheckpoint, error) {
	if _, err := os.Stat(dir); os.IsNotExist(err) {
		return []*PartitionCheckpoint{}, nil
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("failed to read directory %s: %w", dir, err)
	}

	prefix := getCollectionPartitionPrefix(db, collection)
	var checkpoints []*PartitionCheckpoint

	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasPrefix(name, prefix) && strings.HasSuffix(name, ".json") {
			cpPath := filepath.Join(dir, name)
			cp, err := LoadPartitionCheckpoint(cpPath)
			if err != nil {
				return nil, fmt.Errorf("failed to load partition checkpoint from %s: %w", cpPath, err)
			}
			if cp != nil {
				checkpoints = append(checkpoints, cp)
			}
		}
	}

	sort.Slice(checkpoints, func(i, j int) bool {
		return checkpoints[i].PartitionIndex < checkpoints[j].PartitionIndex
	})

	return checkpoints, nil
}

// DeletePartitionCheckpoints deletes all partition checkpoint files and temporary files for the specified database and collection.
func DeletePartitionCheckpoints(dir, db, collection string) error {
	if _, err := os.Stat(dir); os.IsNotExist(err) {
		return nil
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("failed to read directory %s: %w", dir, err)
	}

	prefix := getCollectionPartitionPrefix(db, collection)
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasPrefix(name, prefix) && (strings.HasSuffix(name, ".json") || strings.HasSuffix(name, ".tmp")) {
			targetPath := filepath.Join(dir, name)
			if err := os.Remove(targetPath); err != nil && !os.IsNotExist(err) {
				return fmt.Errorf("failed to delete checkpoint file %s: %w", targetPath, err)
			}
		}
	}
	return nil
}

func matchesAnyPrefix(name string, prefixes map[string]bool) bool {
	for prefix := range prefixes {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	return false
}

// DeleteAllDatabaseBackfillCheckpoints deletes all partition checkpoint files (.json)
// and associated temporary files (.tmp) in dir belonging to dbName.
// Ownership is verified by inspecting PartitionCheckpoint.Database == dbName so
// databases sharing a name prefix (e.g., "app" and "app-staging") never collide.
func DeleteAllDatabaseBackfillCheckpoints(dir, dbName string) error {
	if dbName == "" {
		return nil
	}
	if dir == "" {
		dir = "."
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("failed to read directory %s: %w", dir, err)
	}

	candidatePrefix := fmt.Sprintf("backfillCheckpoint-%s-", dbName)
	verifiedJSONNames := make(map[string]bool)
	foreignJSONNames := make(map[string]bool)
	verifiedCollPrefixes := make(map[string]bool)
	var ownedJSONPaths []string
	var inspectErrs []error

	// Pass 1: Inspect all candidate .json checkpoint files before deleting anything,
	// so corrupt or ambiguous files abort cleanly with existing checkpoints intact.
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasPrefix(name, candidatePrefix) || !strings.Contains(name, "-partition-") || !strings.HasSuffix(name, ".json") {
			continue
		}

		cpPath := filepath.Join(dir, name)
		cp, err := LoadPartitionCheckpoint(cpPath)
		if err != nil {
			inspectErrs = append(inspectErrs, fmt.Errorf("failed to inspect partition checkpoint %s: %w", cpPath, err))
			continue
		}
		if cp == nil {
			continue
		}
		if cp.Database == "" {
			inspectErrs = append(inspectErrs, fmt.Errorf("partition checkpoint %s is missing database field", cpPath))
			continue
		}
		if cp.Database != dbName {
			foreignJSONNames[name] = true
			continue
		}

		ownedJSONPaths = append(ownedJSONPaths, cpPath)
		verifiedJSONNames[name] = true
		if cp.Collection != "" {
			verifiedCollPrefixes[getCollectionPartitionPrefix(cp.Database, cp.Collection)] = true
		}
	}

	if len(inspectErrs) > 0 {
		return errors.Join(inspectErrs...)
	}

	var errs []error
	removeFile := func(path, desc string) {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			errs = append(errs, fmt.Errorf("failed to delete %s %s: %w", desc, path, err))
		}
	}

	for _, cpPath := range ownedJSONPaths {
		removeFile(cpPath, "partition checkpoint")
	}

	// Pass 2: Clean up .tmp files associated with verified checkpoints or verified orphan .tmp files.
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasPrefix(name, candidatePrefix) || !strings.Contains(name, "-partition-") || !strings.HasSuffix(name, ".tmp") {
			continue
		}

		tmpPath := filepath.Join(dir, name)
		baseName := strings.TrimSuffix(name, ".tmp")

		if verifiedJSONNames[baseName] {
			removeFile(tmpPath, "temporary checkpoint file")
			continue
		}
		if foreignJSONNames[baseName] {
			continue
		}

		cp, err := LoadPartitionCheckpoint(tmpPath)
		if err == nil && cp != nil {
			if cp.Database == dbName {
				removeFile(tmpPath, "temporary checkpoint file")
			}
			continue
		}
		if err != nil && matchesAnyPrefix(name, verifiedCollPrefixes) {
			removeFile(tmpPath, "temporary checkpoint file")
		}
	}

	return errors.Join(errs...)
}

// ParseBSONType maps a MongoDB $type string name (e.g. "objectId", "int", "double", "object") to its canonical BSONType.
//
// Re-exported from internal/bsonutil to preserve compatibility for legacy
// pkg/migration callers and tests during the incremental migration to internal packages.
//
// TODO: Remove this re-export once legacy pkg/migration is retired.
func ParseBSONType(typeName string) BSONType {
	return bsonutil.ParseType(typeName)
}

// GetBSONType maps a runtime BSON _id value to its canonical BSONType.
// Returns an empty string if val is nil, marshaling fails, or the type is unrecognized.
//
// Re-exported from internal/bsonutil to preserve compatibility for legacy
// pkg/migration callers and tests during the incremental migration to internal packages.
//
// TODO: Remove this re-export once legacy pkg/migration is retired.
func GetBSONType(val any) BSONType {
	return bsonutil.TypeOf(val)
}

// CandidateBSONTypes lists the partitionable candidate BSON types checked during _id partitioning,
// ordered by MongoDB canonical B-tree comparison order:
// number < string < object < binData < objectId < bool < date < timestamp
// Reference: https://www.mongodb.com/docs/manual/reference/bson-type-comparison-order/
//
// Re-exported from internal/bsonutil to preserve compatibility for legacy
// pkg/migration callers, unit tests, and existing firesync/e2e tests during the
// incremental migration to internal packages.
//
// TODO: Remove this re-export once legacy pkg/migration is retired and firesync/e2e no longer depends on pkg/migration.
var CandidateBSONTypes = bsonutil.CandidateTypes()

// isPartitionableBSONType reports whether t is a range-partitionable BSON _id type in CandidateBSONTypes.
func isPartitionableBSONType(t BSONType) bool {
	return bsonutil.IsPartitionable(t)
}

// discoverableBSONTypes extends CandidateBSONTypes with trailing types (regex, maxKey) that sort
// after timestamp in MongoDB's B-tree comparison order so unpartitioned fallback checkpointing
// and resumption never silently drop those _id types.
var discoverableBSONTypes = bsonutil.DiscoverableTypes()

// DiscoverPresentBSONTypeCounts probes discoverable BSON _id types using index-covered endpoint seeks and targeted CountDocuments queries.
func DiscoverPresentBSONTypeCounts(ctx context.Context, collection *mongo.Collection, limit int64) (map[BSONType]int64, error) {
	if collection == nil {
		return nil, fmt.Errorf("collection cannot be nil")
	}
	if limit <= 0 {
		limit = 2000
	}

	discoverCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	// Step 1: Fast O(1) index endpoint seeks (Global Min & Max _id)
	var minDoc, maxDoc bson.M
	errMin := collection.FindOne(discoverCtx, bson.D{}, options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}}).SetSort(bson.D{{Key: "_id", Value: 1}})).Decode(&minDoc)
	errMax := collection.FindOne(discoverCtx, bson.D{}, options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}}).SetSort(bson.D{{Key: "_id", Value: -1}})).Decode(&maxDoc)

	// If collection is empty, return empty map immediately (0 count queries)
	if errors.Is(errMin, mongo.ErrNoDocuments) || errors.Is(errMax, mongo.ErrNoDocuments) {
		return make(map[BSONType]int64), nil
	}

	if errMin == nil && errMax == nil && len(minDoc) > 0 && len(maxDoc) > 0 {
		minType := GetBSONType(minDoc["_id"])
		maxType := GetBSONType(maxDoc["_id"])

		// Homogeneous collection: min and max BSON types are identical
		if minType != "" && minType == maxType {
			typeCounts := make(map[BSONType]int64, 1)
			if limit == 1 {
				// Caller only checks for type presence; minDoc already confirms existence
				typeCounts[minType] = 1
				return typeCounts, nil
			}
			filter := bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: string(minType)}}}}
			cnt, err := collection.CountDocuments(discoverCtx, filter, options.Count().SetLimit(limit))
			if err != nil {
				return nil, fmt.Errorf("failed to probe BSON type '%s': %w", minType, err)
			}
			if cnt > 0 {
				typeCounts[minType] = cnt
			}
			return typeCounts, nil
		}

		// Mixed collection: only probe types between minType and maxType in canonical BSON order
		minIdx, maxIdx := -1, -1
		for i, t := range discoverableBSONTypes {
			if t == minType {
				minIdx = i
			}
			if t == maxType {
				maxIdx = i
			}
			if minIdx != -1 && maxIdx != -1 {
				break
			}
		}
		if minIdx != -1 && maxIdx != -1 && minIdx < maxIdx {
			typeCounts := make(map[BSONType]int64)
			for i := minIdx; i <= maxIdx; i++ {
				candType := discoverableBSONTypes[i]
				if limit == 1 && (candType == minType || candType == maxType) {
					// minDoc/maxDoc already confirm presence for the boundary types
					typeCounts[candType] = 1
					continue
				}
				filter := bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: string(candType)}}}}
				cnt, err := collection.CountDocuments(discoverCtx, filter, options.Count().SetLimit(limit))
				if err != nil {
					return nil, fmt.Errorf("failed to probe BSON type '%s': %w", candType, err)
				}
				if cnt > 0 {
					typeCounts[candType] = cnt
				}
			}
			return typeCounts, nil
		}
	}

	// Fallback to legacy probe across all discoverable types if index seek fails
	typeCounts := make(map[BSONType]int64)
	countOpts := options.Count().SetLimit(limit)
	for _, bType := range discoverableBSONTypes {
		filter := bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: string(bType)}}}}
		cnt, err := collection.CountDocuments(discoverCtx, filter, countOpts)
		if err != nil {
			return nil, fmt.Errorf("failed to probe BSON type '%s': %w", bType, err)
		}
		if cnt > 0 {
			typeCounts[bType] = cnt
		}
	}

	return typeCounts, nil
}

// DiscoverPresentBSONTypes returns the unique canonical BSONTypes of the _id field present in the collection.
func DiscoverPresentBSONTypes(ctx context.Context, collection *mongo.Collection) ([]BSONType, error) {
	counts, err := DiscoverPresentBSONTypeCounts(ctx, collection, 1)
	if err != nil {
		return nil, err
	}

	var types []BSONType
	for _, bType := range discoverableBSONTypes {
		if counts[bType] > 0 {
			types = append(types, bType)
		}
	}
	return types, nil
}
