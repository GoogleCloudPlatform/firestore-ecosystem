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

import "github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/bsonutil"

// CompareBSONValues compares two BSON ID values of the same canonical BSON type family.
// Returns -1 if a < b, 0 if a == b, 1 if a > b, or an error if types cannot be compared.
//
// Re-exported from internal/bsonutil to preserve source compatibility for legacy
// pkg/migration callers, unit tests, and existing firesync/e2e tests while
// pkg/migration is incrementally migrated to internal packages.
//
// TODO: Remove this re-export once legacy pkg/migration is retired and firesync/e2e no longer depends on pkg/migration.
func CompareBSONValues(a, b any) (int, error) {
	return bsonutil.Compare(a, b)
}

func toInt64(v any) (int64, bool) {
	return bsonutil.ToInt64(v)
}

func toFloat64(v any) (float64, bool) {
	return bsonutil.ToFloat64(v)
}

func isNaNValue(v any) bool {
	return bsonutil.IsNaN(v)
}

func bsonKeysEqual(a, b any) bool {
	return bsonutil.KeysEqual(a, b)
}
