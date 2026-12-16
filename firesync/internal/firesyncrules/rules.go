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

// Package firesyncrules contains pure Go stdlib-only rules shared between the
// FireSync runtime migrator (pkg/migration) and preflight compatibility checker
// (internal/assess). Keeping this package free of MongoDB driver imports ensures
// legacy standalone check binaries (legacy/mongo36, legacy/mongo26) never pull
// in unintended driver versions.
package firesyncrules

import (
	"fmt"
	"strconv"
	"strings"
)

const (
	// MaxNestedFieldNameBytes is the safety threshold (in UTF-8 bytes) used by
	// FireSync's convertLongFieldNamesInNestedDocs transform for nested documents
	// (below Firestore's 1,500-byte field-name limit).
	MaxNestedFieldNameBytes = 1000

	// MaxCompositeIDDepth is the maximum container nesting depth supported in
	// composite document IDs (counting the outer composite _id document as level 1,
	// plus up to 19 nested map/array levels).
	MaxCompositeIDDepth = 20
)

// MongoVersion represents a parsed MongoDB server semantic version (major.minor.patch).
type MongoVersion struct {
	Major int
	Minor int
	Patch int
}

// String formats v as "major.minor.patch".
func (v MongoVersion) String() string {
	return fmt.Sprintf("%d.%d.%d", v.Major, v.Minor, v.Patch)
}

// ParseMongoVersionString parses a MongoDB version string such as "7.0.14",
// "4.4.2-rc0", or "6.0.15+ent" into a MongoVersion.
func ParseMongoVersionString(s string) (MongoVersion, error) {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return MongoVersion{}, fmt.Errorf("empty version string")
	}
	// Strip build/prerelease metadata suffixes like "-rc0" or "+ent".
	if idx := strings.IndexAny(trimmed, "-+"); idx != -1 {
		trimmed = trimmed[:idx]
	}
	parts := strings.Split(trimmed, ".")
	if len(parts) < 2 {
		return MongoVersion{}, fmt.Errorf("invalid version string %q", s)
	}
	major, err := strconv.Atoi(parts[0])
	if err != nil {
		return MongoVersion{}, fmt.Errorf("invalid major version in %q: %w", s, err)
	}
	minor, err := strconv.Atoi(parts[1])
	if err != nil {
		return MongoVersion{}, fmt.Errorf("invalid minor version in %q: %w", s, err)
	}
	patch := 0
	if len(parts) >= 3 {
		patch, err = strconv.Atoi(parts[2])
		if err != nil {
			return MongoVersion{}, fmt.Errorf("invalid patch version in %q: %w", s, err)
		}
	}
	return MongoVersion{Major: major, Minor: minor, Patch: patch}, nil
}

// NormalizeFullDocumentMode normalizes a FireSync fullDocumentMode value,
// defaulting empty/whitespace strings to "updatelookup".
func NormalizeFullDocumentMode(mode string) string {
	normalized := strings.ToLower(strings.TrimSpace(mode))
	if normalized == "" {
		return "updatelookup"
	}
	return normalized
}

// IsSupportedCDCVersion reports whether ver meets FireSync's minimum MongoDB
// Change Stream version and resume-fix floors: 4.0.21+ (4.0.x), 4.2.10+ (4.2.x),
// 4.4.2+ (4.4.x), or 5.0+. Odd 4.x development branches (4.1.x, 4.3.x) are rejected.
func IsSupportedCDCVersion(ver MongoVersion) bool {
	switch {
	case ver.Major >= 5:
		return true
	case ver.Major == 4:
		switch ver.Minor {
		case 0:
			return ver.Patch >= 21
		case 2:
			return ver.Patch >= 10
		case 4:
			return ver.Patch >= 2
		}
	}
	return false
}

// RequiresMongo6ForFullDocumentMode reports whether a normalized fullDocumentMode
// ("whenavailable" or "required") requires MongoDB 6.0+ for changeStreamPreAndPostImages.
func RequiresMongo6ForFullDocumentMode(normalizedMode string) bool {
	return normalizedMode == "whenavailable" || normalizedMode == "required"
}

// IsAboveVerifiedMongoVersion reports whether ver exceeds the officially verified
// MongoDB 4.0-8.0 range (i.e. 9.0+).
func IsAboveVerifiedMongoVersion(ver MongoVersion) bool {
	return ver.Major >= 9
}

// HasReservedInnerPrefix reports whether the inner portion of a "__<inner>__" name
// starts with "fs_" or contains ':' at index 1, 2, or 3 (positions 3..5 in "__<inner>__").
func HasReservedInnerPrefix(inner string) bool {
	if strings.HasPrefix(inner, "fs_") {
		return true
	}
	for i := 1; i <= 3 && i < len(inner); i++ {
		if inner[i] == ':' {
			return true
		}
	}
	return false
}

// IsReservedFirestoreFieldName reports whether name matches one of Firestore Enterprise's
// reserved field name patterns: __fs_.*__, __.{1,3}:.*__, or __esc.*__.
func IsReservedFirestoreFieldName(name string) bool {
	if len(name) < 5 || !strings.HasPrefix(name, "__") || !strings.HasSuffix(name, "__") {
		return false
	}
	inner := name[2 : len(name)-2]
	if strings.HasPrefix(inner, "esc") {
		return true
	}
	return HasReservedInnerPrefix(inner)
}

// IsValidCompositeIDKey reports whether k is a valid key inside a Firestore Enterprise
// composite document _id, matching FireSync's runtime FieldTransformer rules.
// Unlike document body fields, composite _id keys permit "" and __esc*__, rejecting
// only "$"-prefixed keys, "_id", and "__<inner>__" keys whose inner prefix is reserved.
func IsValidCompositeIDKey(k string) bool {
	if strings.HasPrefix(k, "$") || k == "_id" {
		return false
	}
	if len(k) >= 6 && strings.HasPrefix(k, "__") && strings.HasSuffix(k, "__") {
		return !HasReservedInnerPrefix(k[2 : len(k)-2])
	}
	return true
}

// IsReservedCompositeStringValue reports whether s is a reserved double-underscore
// string value inside a Firestore Enterprise composite document _id.
func IsReservedCompositeStringValue(s string) bool {
	if len(s) < 5 || !strings.HasPrefix(s, "__") || !strings.HasSuffix(s, "__") || s == "__empty__" {
		return false
	}
	inner := s[2 : len(s)-2]
	if rest, ok := strings.CutPrefix(inner, "r:"); ok {
		return HasReservedInnerPrefix(rest)
	}
	return true
}
