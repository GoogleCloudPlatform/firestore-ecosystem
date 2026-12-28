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

package db

import (
	"strings"
)

const (
	// appNamePrefix identifies FireSync target connections in the MongoDB
	// handshake client.application.name field. FireSync uses appName because
	// mongo-driver v1 does not expose SetDriverInfo for driver metadata, and
	// only tags target connections so source MongoDB monitoring appNames stay
	// untouched.
	appNamePrefix = "goog-firesync"

	// maxAppNameBytes is the MongoDB handshake specification limit for
	// client.application.name in UTF-8 bytes (enforced by servers and the
	// handshake spec; mongo-driver v1 enforces a 512-byte limit on the full
	// client metadata document).
	maxAppNameBytes = 128

	// 48 bytes accommodates full Go module pseudo-versions (33-40+ bytes)
	// while leaving ample space for mode tags and user appName options.
	maxAppNameVersionBytes = 48
	maxAppNameModeBytes    = 16
)

// TargetAppMode identifies the FireSync execution mode encoded into target
// MongoDB handshake metadata. Short codes keep the token compact inside
// MongoDB's 128-byte appName budget.
type TargetAppMode string

const (
	AppModeBackfill       TargetAppMode = "bf"  // backfill-only
	AppModeCDC            TargetAppMode = "cdc" // cdc-only
	AppModeBackfillAndCDC TargetAppMode = "bc"  // backfill-and-cdc
	AppModeDryRun         TargetAppMode = "dry" // any -dry-run execution
	AppModeRetryDLQ       TargetAppMode = "dlq" // retry-dlq
	AppModeIndex          TargetAppMode = "idx" // index-only runs and async index builds
)

// targetAppNameToken builds the FireSync handshake identifier for ver and mode
// as "goog-firesync/<ver>/m=<mode>" (or "goog-firesync/<ver>" when mode is
// empty).
func targetAppNameToken(ver string, mode TargetAppMode) string {
	rawVer := strings.TrimSpace(ver)
	if before, _, found := strings.Cut(rawVer, "+"); found {
		rawVer = strings.TrimSpace(before)
	}
	if len(rawVer) >= 2 && (rawVer[0] == 'v' || rawVer[0] == 'V') && rawVer[1] >= '0' && rawVer[1] <= '9' {
		rawVer = rawVer[1:]
	}
	v := sanitizeTokenSegment(rawVer, maxAppNameVersionBytes)
	if v == "" {
		v = "dev"
	}
	token := appNamePrefix + "/" + v
	if m := sanitizeTokenSegment(string(mode), maxAppNameModeBytes); m != "" {
		token += "/m=" + m
	}
	return token
}

// mergeTargetAppName combines FireSync's handshake token with any user-supplied
// URI appName within MongoDB's 128-byte UTF-8 limit.
//
// Some MongoDB-compatible servers and proxies parse comma-separated key=value
// options from appName. To avoid corrupting those options during truncation,
// FireSync appends valid key=value options atomically ahead of plain user
// labels and only byte-truncates trailing freeform labels.
func mergeTargetAppName(existing, fireSyncToken string) string {
	if fireSyncToken == "" {
		return existing
	}

	cleanExisting := strings.ToValidUTF8(existing, "")

	var keyValueParts []string
	var labelParts []string
	for _, raw := range strings.Split(cleanExisting, ",") {
		part := strings.TrimSpace(raw)
		if part == "" {
			continue
		}
		// Drop any pre-existing FireSync token so merging stays idempotent if
		// a connection string is reused or already contains an older tag.
		if part == appNamePrefix || strings.HasPrefix(part, appNamePrefix+"/") {
			continue
		}
		if isKeyValueOption(part) {
			keyValueParts = append(keyValueParts, part)
		} else {
			labelParts = append(labelParts, part)
		}
	}

	out := truncateUTF8(fireSyncToken, maxAppNameBytes)
	if len(out) < len(strings.ToValidUTF8(fireSyncToken, "")) || len(out) >= maxAppNameBytes {
		return out
	}

	// Include each key=value option only if it fits intact; never slice mid-value.
	for _, opt := range keyValueParts {
		if len(out)+1+len(opt) <= maxAppNameBytes {
			out += "," + opt
		}
	}

	if len(labelParts) == 0 {
		return out
	}

	remainingBytes := maxAppNameBytes - len(out) - 1 // reserve 1 byte for ","
	if remainingBytes <= 0 {
		return out
	}

	// Trim any dangling comma left when truncation lands on a separator.
	labels := strings.Join(labelParts, ",")
	trimmed := strings.TrimRight(truncateUTF8(labels, remainingBytes), ",")
	if trimmed == "" {
		return out
	}
	return out + "," + trimmed
}

func isKeyValueOption(part string) bool {
	k, v, ok := strings.Cut(part, "=")
	return ok && k != "" && v != "" && !strings.ContainsAny(k, " \t/")
}

// sanitizeTokenSegment strips characters that could break comma- or
// slash-delimited appName parsing (such as ",", "/", ";", "|", or spaces).
func sanitizeTokenSegment(raw string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	s := strings.TrimSpace(raw)
	var b strings.Builder
	b.Grow(min(len(s), maxBytes))
	for i := 0; i < len(s) && b.Len() < maxBytes; i++ {
		c := s[i]
		if (c >= '0' && c <= '9') ||
			(c >= 'a' && c <= 'z') ||
			(c >= 'A' && c <= 'Z') ||
			c == '.' || c == '-' || c == '_' {
			b.WriteByte(c)
		}
	}
	return b.String()
}

// truncateUTF8 normalizes invalid UTF-8 and trims s to at most maxBytes on a
// UTF-8 rune boundary so multi-byte characters are never split into invalid
// BSON strings.
func truncateUTF8(s string, maxBytes int) string {
	s = strings.ToValidUTF8(s, "")
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	prev := 0
	for i := range s {
		if i > maxBytes {
			return s[:prev]
		}
		prev = i
	}
	return s[:prev]
}
