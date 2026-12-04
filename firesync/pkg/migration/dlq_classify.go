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

import "strings"

const (
	// DLQCategoryTransient marks errors that are likely recoverable on retry.
	DLQCategoryTransient = "transient"
	// DLQCategoryPermanent marks deterministic schema, transform, or _id errors.
	DLQCategoryPermanent = "permanent"
	// DLQCategoryUnknown marks unrecognized errors requiring manual inspection.
	DLQCategoryUnknown = "unknown"
)

const (
	// DLQErrorTypeConnection identifies network, timeout, or service unavailability errors.
	DLQErrorTypeConnection = "connection"
	// DLQErrorTypeContention identifies write contention, aborted transactions, or throttling.
	DLQErrorTypeContention = "contention"
	// DLQErrorTypeTransform identifies local BSON/JSON transformation failures.
	DLQErrorTypeTransform = "transform"
	// DLQErrorTypeInvalidID identifies missing, oversized, reserved, or unsupported _id errors.
	DLQErrorTypeInvalidID = "invalid_id"
	// DLQErrorTypeValidation identifies Firestore document/field schema validation rejections.
	DLQErrorTypeValidation = "validation"
	// DLQErrorTypeOther identifies unclassified errors.
	DLQErrorTypeOther = "other"
)

// DLQErrorInfo holds the normalized classification and a fixed, zero-leakage
// remediation summary for a failed DLQ write.
type DLQErrorInfo struct {
	Category string
	Type     string
	Message  string
}

// NormalizeDLQErrorCategory trims surrounding whitespace and lowercases raw,
// returning DLQCategoryTransient ("transient") or DLQCategoryPermanent ("permanent")
// for exact matches and DLQCategoryUnknown ("unknown") for empty or unrecognized values.
func NormalizeDLQErrorCategory(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case DLQCategoryTransient:
		return DLQCategoryTransient
	case DLQCategoryPermanent:
		return DLQCategoryPermanent
	default:
		return DLQCategoryUnknown
	}
}

type dlqClassificationRule struct {
	substr  string
	match   func(errLower string) bool
	errType string
	message string
}

func (r dlqClassificationRule) matches(errLower string) bool {
	if r.match != nil {
		return r.match(errLower)
	}
	return strings.Contains(errLower, r.substr)
}

var dlqPermanentRules = []dlqClassificationRule{
	// Priority 1: transform stringify failure on long nested field names.
	{substr: "failed to stringify object with long field name", errType: DLQErrorTypeTransform, message: "Failed to stringify nested object with >1000-byte field name (unsupported JSON value); fix source document before -mode=retry-dlq."},
	// Priority 2: transform BSON unmarshal failure.
	{substr: "failed to unmarshal raw bson for transformation", errType: DLQErrorTypeTransform, message: "Failed to decode raw BSON during field transformation; inspect source document before -mode=retry-dlq."},
	// Priority 3: missing _id.
	{substr: "missing _id", errType: DLQErrorTypeInvalidID, message: "Missing required _id field; fix source document before -mode=retry-dlq."},
	// Priority 4: _id > 1500 bytes (checked before generic isInvalidIDTypeErrorMessage).
	{substr: "the document id is larger than ", errType: DLQErrorTypeInvalidID, message: "_id exceeds Firestore's 1500-byte limit; shorten source _id before -mode=retry-dlq."},
	// Priority 5: unsupported or reserved _id.
	{match: isInvalidIDTypeErrorMessage, errType: DLQErrorTypeInvalidID, message: "Unsupported/invalid _id; enable retryConfig.convertInvalidIds (or fix reserved _id) and run -mode=retry-dlq."},
	// Priority 6: empty field name ("").
	{match: isEmptyFieldNameError, errType: DLQErrorTypeValidation, message: `Empty field name (""); enable dropEmptyFieldNames and re-run -mode=retry-dlq.`},
	// Priority 7: long field name (>1500 bytes).
	{match: isLongFieldNameError, errType: DLQErrorTypeValidation, message: "Field name exceeds 1500-byte limit; enable convertLongFieldNamesInNestedDocs (for nested objects) or shorten root keys, then run -mode=retry-dlq."},
	// Priority 8: nesting depth > 20.
	{match: isNestingDepthError, errType: DLQErrorTypeValidation, message: "Exceeds Firestore's maximum nesting depth of 20 levels; flatten nested document before -mode=retry-dlq."},
	// Priority 9: document size > 1 MiB.
	{match: isDocumentTooLargeError, errType: DLQErrorTypeValidation, message: "Exceeds Firestore's 1 MiB (1,048,576-byte) document size limit; shrink/split source document before -mode=retry-dlq."},
	// Priority 10: generic schema/validation rejection.
	{match: isGenericValidationError, errType: DLQErrorTypeValidation, message: "Schema/validation rejection (INVALID_ARGUMENT); inspect raw error and fix source/config before -mode=retry-dlq."},
}

// ClassifyDLQError maps err to a category, type, and fixed remediation summary.
// It checks deterministic permanent errors before transient retry heuristics and
// never interpolates raw error strings, credentials, or document payloads.
func ClassifyDLQError(err error) DLQErrorInfo {
	if err == nil {
		return DLQErrorInfo{
			Category: DLQCategoryUnknown,
			Type:     DLQErrorTypeOther,
			Message:  "Nil/unknown error; inspect logs before -mode=retry-dlq.",
		}
	}

	errLower := strings.ToLower(err.Error())

	for _, rule := range dlqPermanentRules {
		if rule.matches(errLower) {
			return DLQErrorInfo{
				Category: DLQCategoryPermanent,
				Type:     rule.errType,
				Message:  rule.message,
			}
		}
	}

	// Priorities 11 & 12: transient retry classifications.
	switch classifyRetryError(err) {
	case ErrorTypeConnection:
		return DLQErrorInfo{
			Category: DLQCategoryTransient,
			Type:     DLQErrorTypeConnection,
			Message:  "Transient connection/timeout/unavailability error; re-run -mode=retry-dlq -dlq-error-category=transient.",
		}
	case ErrorTypeContention:
		if isResourceExhaustedError(errLower) {
			return DLQErrorInfo{
				Category: DLQCategoryTransient,
				Type:     DLQErrorTypeContention,
				Message:  "Transient throttling/quota error (RESOURCE_EXHAUSTED); re-run -mode=retry-dlq -dlq-error-category=transient.",
			}
		}
		return DLQErrorInfo{
			Category: DLQCategoryTransient,
			Type:     DLQErrorTypeContention,
			Message:  "Transient write contention/aborted transaction error; re-run -mode=retry-dlq -dlq-error-category=transient.",
		}
	}

	// Priority 13: fallback.
	return DLQErrorInfo{
		Category: DLQCategoryUnknown,
		Type:     DLQErrorTypeOther,
		Message:  "Unclassified write error; inspect raw error field before -mode=retry-dlq.",
	}
}

func hasFieldOrPropertyTerm(errLower string) bool {
	return containsAny(errLower, "field name", "property name", "field path")
}

func isEmptyFieldNameError(errLower string) bool {
	if containsAny(errLower,
		"empty field name",
		"empty property name",
		`field name ""`,
		`property name ""`,
		`field path ""`,
	) {
		return true
	}
	return hasFieldOrPropertyTerm(errLower) && strings.Contains(errLower, "empty")
}

func isLongFieldNameError(errLower string) bool {
	return hasFieldOrPropertyTerm(errLower) && containsAny(errLower,
		"1500",
		"too long",
		"longer than",
		"larger than",
		"maximum length",
		"exceeds maximum",
		"exceeds the maximum",
	)
}

func isNestingDepthError(errLower string) bool {
	return containsAny(errLower,
		"maximum depth",
		"maximum allowed depth",
		"nesting depth",
		"too deeply nested",
		"depth exceeds",
	) || (strings.Contains(errLower, "depth") && strings.Contains(errLower, "20"))
}

func isDocumentTooLargeError(errLower string) bool {
	return containsAny(errLower,
		"1048576",
		"1,048,576",
		"1 mib",
		"bsonobjecttoolarge",
		"maximum document size",
		"maximum size of a document",
		"document exceeds maximum size",
		"document is too large",
		"entity is too big",
	) || (strings.Contains(errLower, "document") && strings.Contains(errLower, "exceeds") && strings.Contains(errLower, "size"))
}

func isGenericValidationError(errLower string) bool {
	return containsAny(errLower,
		"invalid_argument",
		"invalidargument",
		"invalid argument",
		"(badvalue)",
		"documentvalidationfailure",
		"document failed validation",
		"invalid field name",
		"invalid property name",
		"not valid utf-8",
		"invalid utf-8",
		"nested arrays are not supported",
	)
}

func isResourceExhaustedError(errLower string) bool {
	return containsAny(errLower,
		"resource_exhausted",
		"resource exhausted",
		"resourceexhausted",
	)
}
