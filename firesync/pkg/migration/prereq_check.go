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
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/db"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo/options"
)

type mongoVersion struct {
	major int
	minor int
	patch int
}

func (v mongoVersion) String() string {
	return fmt.Sprintf("%d.%d.%d", v.major, v.minor, v.patch)
}

// CheckSourceChangeStreamPrerequisites inspects the source cluster and collections before
// starting data migration or CDC.
func CheckSourceChangeStreamPrerequisites(
	ctx context.Context,
	sourceDB *db.MongoDB,
	dbName string,
	collections []config.CollectionConfig,
	fullDocumentMode string,
	log *logger.Logger,
) error {
	mode := strings.ToLower(fullDocumentMode)
	if mode == "" {
		mode = "updatelookup"
	}

	// 1. Validate source MongoDB server version (fail-closed)
	ver, err := checkSourceMongoVersion(ctx, sourceDB, mode, log)
	if err != nil {
		return err
	}
	if log != nil {
		log.Infof("Source MongoDB server version: %s", ver)
	}

	// 2. Validate source topology (replica set or sharded cluster required; fail-closed)
	isSharded, err := checkSourceTopology(ctx, sourceDB)
	if err != nil {
		return err
	}

	// 3. Report oplog retention window for replica sets (or note sharded cluster)
	reportOplogRetentionWithTopology(ctx, sourceDB, isSharded, log)

	// 4. Inspect collection options for pre/post-images
	statusMap, err := getCollectionPrePostImageStatus(ctx, sourceDB, dbName)
	if err != nil {
		log.Debugf("[%s] Could not inspect collection options for pre/post-images: %v", dbName, err)
		return nil
	}

	allEnabled, err := validatePrePostImageRequirements(dbName, collections, statusMap, mode, log)
	if err != nil {
		return err
	}

	// 5. Report post-image expiration only when using post-image mode and all collections have it enabled
	if (mode == "required" || mode == "whenavailable") && allEnabled {
		reportPostImageExpiration(ctx, sourceDB, log)
	}

	return nil
}

// checkSourceMongoVersion queries buildInfo on the admin database and enforces
// minimum MongoDB version requirements.
func checkSourceMongoVersion(ctx context.Context, sourceDB *db.MongoDB, normalizedMode string, log *logger.Logger) (mongoVersion, error) {
	// Blocker 1: Query server version via buildInfo and fail closed on error.
	// Unlike `hello` (which was only backported in 4.0.21 / 4.2.10 / 4.4.2), `buildInfo`
	// is supported across all MongoDB versions. Failing closed prevents silently
	// bypassing version and change-stream resume-fix safety checks on unreachable or
	// misconfigured admin endpoints.
	var buildInfo bson.M
	if err := sourceDB.GetClient().Database("admin").RunCommand(ctx, bson.D{{Key: "buildInfo", Value: 1}}).Decode(&buildInfo); err != nil {
		return mongoVersion{}, fmt.Errorf("failed to determine source MongoDB version via buildInfo: %w", err)
	}

	ver, err := parseMongoVersion(buildInfo)
	if err != nil {
		return mongoVersion{}, fmt.Errorf("failed to parse source MongoDB version from buildInfo: %w", err)
	}

	if err := validateMongoServerVersion(ver, normalizedMode, log); err != nil {
		return mongoVersion{}, err
	}

	return ver, nil
}

func parseMongoVersion(buildInfo bson.M) (mongoVersion, error) {
	if rawArr, ok := buildInfo["versionArray"]; ok && rawArr != nil {
		var ints []int
		switch arr := rawArr.(type) {
		case primitive.A:
			for _, elem := range arr {
				if n, ok := toInt(elem); ok {
					ints = append(ints, n)
				}
			}
		case []interface{}:
			for _, elem := range arr {
				if n, ok := toInt(elem); ok {
					ints = append(ints, n)
				}
			}
		case []int32:
			for _, elem := range arr {
				ints = append(ints, int(elem))
			}
		case []int:
			ints = append(ints, arr...)
		}
		if len(ints) >= 3 {
			return mongoVersion{major: ints[0], minor: ints[1], patch: ints[2]}, nil
		}
	}

	if verStr, ok := buildInfo["version"].(string); ok && strings.TrimSpace(verStr) != "" {
		return parseMongoVersionString(verStr)
	}

	return mongoVersion{}, fmt.Errorf("missing version and versionArray fields")
}

func toInt(v interface{}) (int, bool) {
	switch n := v.(type) {
	case int:
		return n, true
	case int32:
		return int(n), true
	case int64:
		return int(n), true
	case float64:
		return int(n), true
	default:
		return 0, false
	}
}

func parseMongoVersionString(s string) (mongoVersion, error) {
	trimmed := strings.TrimSpace(s)
	// Strip build/prerelease metadata suffixes like "-rc0" or "+ent"
	if idx := strings.IndexAny(trimmed, "-+"); idx != -1 {
		trimmed = trimmed[:idx]
	}
	parts := strings.Split(trimmed, ".")
	if len(parts) < 2 {
		return mongoVersion{}, fmt.Errorf("invalid version string %q", s)
	}
	major, err := strconv.Atoi(parts[0])
	if err != nil {
		return mongoVersion{}, fmt.Errorf("invalid major version in %q: %w", s, err)
	}
	minor, err := strconv.Atoi(parts[1])
	if err != nil {
		return mongoVersion{}, fmt.Errorf("invalid minor version in %q: %w", s, err)
	}
	patch := 0
	if len(parts) >= 3 {
		patch, err = strconv.Atoi(parts[2])
		if err != nil {
			return mongoVersion{}, fmt.Errorf("invalid patch version in %q: %w", s, err)
		}
	}
	return mongoVersion{major: major, minor: minor, patch: patch}, nil
}

func validateMongoServerVersion(ver mongoVersion, normalizedMode string, log *logger.Logger) error {
	// Blocker 2: Minimum MongoDB 4.0 and change-stream resume-fix patch floors.
	// - MongoDB 4.0+ is required because FireSync uses database.Watch() (database-level
	//   change streams, not available in 3.6), SetStartAtOperationTime() (for
	//   -cdc-start-timestamp), and $convert in the partitioned change-stream pipeline
	//   (when incrementalStreamPartitions > 1).
	// - Within 4.x, 4.0.21+, 4.2.10+, and 4.4.2+ are required for change-stream resume
	//   fixes (SERVER-48523: unconditionally check the first oplog entry when resuming)
	//   and to ensure postBatchResumeToken (4.0.7+) is always available. Odd development
	//   branches (4.1.x, 4.3.x) are rejected as unsupported.
	supported := false
	switch {
	case ver.major >= 5:
		supported = true
	case ver.major == 4:
		switch ver.minor {
		case 0:
			supported = ver.patch >= 21
		case 2:
			supported = ver.patch >= 10
		case 4:
			supported = ver.patch >= 2
		}
	}
	if !supported {
		return fmt.Errorf(
			"source MongoDB version %s is unsupported: minimum required is 4.0.21+ (4.0.x), 4.2.10+ (4.2.x), 4.4.2+ (4.4.x), or 5.0+",
			ver,
		)
	}

	// Blocker 3: Enforce MongoDB 6.0+ when fullDocumentMode is "whenAvailable" or "required".
	// Collection-level changeStreamPreAndPostImages (and getClusterParameter changeStreamOptions)
	// was introduced in MongoDB 6.0. On < 6.0 servers, "required" fails on missing collection
	// options and "whenAvailable" silently emits null fullDocument values on updates.
	if (normalizedMode == "whenavailable" || normalizedMode == "required") && ver.major < 6 {
		return fmt.Errorf(
			"fullDocumentMode %q requires source MongoDB 6.0+ for changeStreamPreAndPostImages (got %s)",
			normalizedMode, ver,
		)
	}

	// mongo-driver v1.17.x officially covers MongoDB up to 8.0 and will not automatically
	// block 9.0+ unless the server raises minWireVersion above 25. Warn rather than block
	// so users are informed without breaking compatible workloads.
	if ver.major >= 9 && log != nil {
		log.Warnf("Source MongoDB version %s is newer than the driver's officially supported range (4.0-8.0); proceed with caution", ver)
	}

	return nil
}

// checkSourceTopology queries `hello` (falling back to `isMaster`) on the admin database
// and rejects standalone mongod deployments.
func checkSourceTopology(ctx context.Context, sourceDB *db.MongoDB) (bool, error) {
	// Blocker 4: Reject standalone mongod upfront (replica set or sharded cluster required).
	// Standalone instances have no oplog (local.oplog.rs) and cannot serve Change Streams.
	// Although database.Watch() also fails at stream creation, checking topology upfront
	// catches -mode=cdc-only -cdc-start-timestamp=... and -dry-run runs with existing
	// checkpoints before backfill sampling or index sync begins, and fails closed if
	// hello/isMaster cannot be verified.
	adminDB := sourceDB.GetClient().Database("admin")
	var helloRes bson.M
	if err := adminDB.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&helloRes); err != nil {
		if fallbackErr := adminDB.RunCommand(ctx, bson.D{{Key: "isMaster", Value: 1}}).Decode(&helloRes); fallbackErr != nil {
			return false, fmt.Errorf("failed to verify source MongoDB topology via hello/isMaster: %w (fallback error: %v)", err, fallbackErr)
		}
	}

	return validateSourceTopology(helloRes)
}

func validateSourceTopology(helloRes bson.M) (isSharded bool, err error) {
	if setName, _ := helloRes["setName"].(string); setName != "" {
		return false, nil
	}
	if msg, _ := helloRes["msg"].(string); msg == "isdbgrid" {
		return true, nil
	}
	return false, fmt.Errorf("standalone MongoDB is not supported; replica set or sharded cluster required")
}

// validatePrePostImageRequirements evaluates pre/post-image status for the configured mode.
func validatePrePostImageRequirements(
	dbName string,
	collections []config.CollectionConfig,
	statusMap map[string]bool,
	mode string,
	log *logger.Logger,
) (allEnabled bool, err error) {
	var missing, enabled []string
	for _, coll := range collections {
		if statusMap[coll.SourceCollection] {
			enabled = append(enabled, coll.SourceCollection)
		} else {
			missing = append(missing, coll.SourceCollection)
		}
	}

	switch mode {
	case "updatelookup", "default":
		if len(missing) == 0 && len(enabled) > 0 {
			log.Infof("[%s] Tip: Pre/post-images are enabled on all collections. You can use '-full-document-mode=required' for better CDC throughput.", dbName)
		} else if len(missing) > 0 {
			log.Infof("[%s] Tip: If you enable changeStreamPreAndPostImages on your source collections and specify '-full-document-mode=required', you will be able to reach better CDC replication throughput without point-lookup queries.", dbName)
		}

	case "required":
		if len(missing) > 0 {
			return false, fmt.Errorf("fullDocumentMode is 'required', but pre/post-images are NOT enabled on: %v. Enable with: db.runCommand({collMod: \"%s\", changeStreamPreAndPostImages: {enabled: true}})", missing, "<coll>")
		}
		log.Infof("[%s] Verified pre/post-images enabled on all %d collections", dbName, len(enabled))

	case "whenavailable":
		if len(missing) > 0 {
			log.Warnf("[%s] fullDocumentMode is 'whenAvailable', but pre/post-images not enabled on: %v (updates will have null fullDocument)", dbName, missing)
		}
	}

	return len(missing) == 0 && len(enabled) > 0, nil
}

// getCollectionPrePostImageStatus queries collection options for the given database
func getCollectionPrePostImageStatus(ctx context.Context, sourceDB *db.MongoDB, dbName string) (map[string]bool, error) {
	cursor, err := sourceDB.GetClient().Database(dbName).ListCollections(ctx, bson.M{})
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)

	status := make(map[string]bool)
	for cursor.Next(ctx) {
		var doc struct {
			Name    string `bson:"name"`
			Options struct {
				ChangeStreamPreAndPostImages struct {
					Enabled bool `bson:"enabled"`
				} `bson:"changeStreamPreAndPostImages"`
			} `bson:"options"`
		}
		if err := cursor.Decode(&doc); err == nil {
			status[doc.Name] = doc.Options.ChangeStreamPreAndPostImages.Enabled
		}
	}
	return status, cursor.Err()
}

// parsePostImageExpiration extracts the expireAfterSeconds value from getClusterParameter response.
func parsePostImageExpiration(res bson.M) (float64, bool) {
	var prePost bson.M

	// 1. Standard MongoDB 6.0+ response: clusterParameters array
	if params, ok := res["clusterParameters"].(primitive.A); ok {
		for _, p := range params {
			if paramMap, ok := p.(bson.M); ok && paramMap["_id"] == "changeStreamOptions" {
				if pp, ok := paramMap["preAndPostImages"].(bson.M); ok {
					prePost = pp
					break
				}
			}
		}
	} else if paramsSlice, ok := res["clusterParameters"].([]interface{}); ok {
		for _, p := range paramsSlice {
			if paramMap, ok := p.(bson.M); ok && paramMap["_id"] == "changeStreamOptions" {
				if pp, ok := paramMap["preAndPostImages"].(bson.M); ok {
					prePost = pp
					break
				}
			}
		}
	}

	// 2. Direct format fallback
	if prePost == nil {
		if opts, ok := res["changeStreamOptions"].(bson.M); ok {
			prePost, _ = opts["preAndPostImages"].(bson.M)
		}
	}

	if prePost == nil {
		return 0, false
	}

	val := prePost["expireAfterSeconds"]
	if val == nil || val == "off" {
		return 0, false
	}

	var sec float64
	switch v := val.(type) {
	case int32:
		sec = float64(v)
	case int64:
		sec = float64(v)
	case float64:
		sec = v
	}

	if sec > 0 {
		return sec, true
	}
	return 0, false
}

// reportPostImageExpiration checks cluster-level expireAfterSeconds for pre/post-images
func reportPostImageExpiration(ctx context.Context, sourceDB *db.MongoDB, log *logger.Logger) {
	var res bson.M
	if err := sourceDB.GetClient().Database("admin").RunCommand(ctx, bson.D{{Key: "getClusterParameter", Value: "changeStreamOptions"}}).Decode(&res); err != nil {
		log.Debugf("Could not query changeStreamOptions: %v", err)
		return
	}

	sec, isSet := parsePostImageExpiration(res)
	if !isSet {
		log.Info("Post-image retention (expireAfterSeconds): not set (retained until oplog roll-off)")
		return
	}

	log.Infof("Post-image retention (expireAfterSeconds): %.0fs (~%.1fm)", sec, sec/60.0)
}

// reportOplogRetentionWithTopology queries local.oplog.rs on replica sets, or reports sharded topology on mongos
func reportOplogRetentionWithTopology(ctx context.Context, sourceDB *db.MongoDB, isSharded bool, log *logger.Logger) {
	if isSharded {
		log.Info("Source topology: sharded cluster (mongos) - oplog retention is maintained independently per shard")
		return
	}

	coll := sourceDB.GetClient().Database("local").Collection("oplog.rs")
	var first, last struct {
		Ts primitive.Timestamp `bson:"ts"`
	}
	if err := coll.FindOne(ctx, bson.D{}, options.FindOne().SetSort(bson.D{{Key: "$natural", Value: 1}})).Decode(&first); err != nil {
		log.Debugf("Could not query earliest oplog entry: %v", err)
		return
	}
	if err := coll.FindOne(ctx, bson.D{}, options.FindOne().SetSort(bson.D{{Key: "$natural", Value: -1}})).Decode(&last); err != nil {
		log.Debugf("Could not query latest oplog entry: %v", err)
		return
	}
	if last.Ts.T > first.Ts.T {
		sec := last.Ts.T - first.Ts.T
		log.Infof("Source oplog retention window: ~%dh %dm (%ds)", sec/3600, (sec%3600)/60, sec)
	}
}
