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

// Package mongouri provides offline MongoDB connection URI parsing, credential
// redaction, host normalization, and transport-security inspection without
// performing DNS or SRV lookups.
package mongouri

import (
	"errors"
	"strings"
)

const (
	// SchemeMongoDB is the canonical lowercase scheme for standard MongoDB connection URIs.
	SchemeMongoDB = "mongodb"

	// SchemeMongoDBSRV is the canonical lowercase scheme for DNS seed-list MongoDB connection URIs.
	SchemeMongoDBSRV = "mongodb+srv"

	// RedactedCredential is the placeholder substituted for passwords and tokens by Sanitize.
	RedactedCredential = "*****"

	schemeSeparator      = "://"
	mongoSchemePrefix    = SchemeMongoDB + schemeSeparator
	mongoSRVSchemePrefix = SchemeMongoDBSRV + schemeSeparator

	// authorityDelimiters marks the end of the RFC 3986 authority component.
	authorityDelimiters = "/?#"

	defaultMongoPort = 27017
)

type rawComponents struct {
	rawScheme   string // exact substring before "://" (preserves case and leading whitespace)
	userinfo    string // substring of authority before the last '@'; empty when !hasUserinfo
	hasUserinfo bool   // true when authority contains '@'
	hostList    string // substring of authority after the last '@' (or entire authority)
	suffix      string // remainder starting at the first '/', '?', or '#', or ""
}

// splitRawURI splits uri around the first "://", isolates the RFC 3986 authority
// (bounded by '/', '?', or '#'), and splits authority on the last '@'.
func splitRawURI(uri string) (rawComponents, bool) {
	schemeEnd := strings.Index(uri, schemeSeparator)
	if schemeEnd == -1 {
		return rawComponents{}, false
	}

	rawScheme := uri[:schemeEnd]
	remaining := uri[schemeEnd+len(schemeSeparator):]

	authority := remaining
	suffix := ""
	if delimIdx := strings.IndexAny(remaining, authorityDelimiters); delimIdx != -1 {
		authority = remaining[:delimIdx]
		suffix = remaining[delimIdx:]
	}

	atIdx := strings.LastIndex(authority, "@")
	if atIdx == -1 {
		return rawComponents{
			rawScheme: rawScheme,
			hostList:  authority,
			suffix:    suffix,
		}, true
	}

	return rawComponents{
		rawScheme:   rawScheme,
		userinfo:    authority[:atIdx],
		hasUserinfo: true,
		hostList:    authority[atIdx+1:],
		suffix:      suffix,
	}, true
}

// normalizeScheme lowercases raw without trimming any whitespace and accepts only
// SchemeMongoDB or SchemeMongoDBSRV.
func normalizeScheme(raw string) (string, error) {
	scheme := strings.ToLower(raw)
	if scheme != SchemeMongoDB && scheme != SchemeMongoDBSRV {
		return "", errors.New("unsupported endpoint URI scheme: must be mongodb or mongodb+srv")
	}
	return scheme, nil
}

// Sanitize masks passwords and tokens in connection URIs (including mongodb://,
// mongodb+srv://, and malformed or mistyped schemes) while preserving scheme,
// username, host, path, query, and fragment.
// Strings without a "://" scheme separator or without a credential delimiter in the
// authority component are returned unchanged.
func Sanitize(uri string) string {
	parts, ok := splitRawURI(uri)
	if !ok || !parts.hasUserinfo {
		return uri
	}

	colonIdx := strings.Index(parts.userinfo, ":")
	if colonIdx == -1 {
		return uri
	}

	return parts.rawScheme + schemeSeparator + parts.userinfo[:colonIdx] + ":" + RedactedCredential + "@" + parts.hostList + parts.suffix
}
