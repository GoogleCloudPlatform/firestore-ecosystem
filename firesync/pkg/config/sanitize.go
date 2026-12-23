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

package config

import (
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
)

const (
	mongoSchemePrefix    = "mongodb://"
	mongoSRVSchemePrefix = "mongodb+srv://"
	schemeSeparator      = "://"

	redactedCredential  = "*****"
	redactedPlaceholder = "[REDACTED]"

	// authorityDelimiters marks the end of the RFC 3986 authority component.
	authorityDelimiters = "/?#"

	emptyConfigJSON = "{}"
	jsonIndent      = "  "
)

// SanitizeConnectionString masks passwords and tokens in connection URIs (including
// mongodb://, mongodb+srv://, and malformed or mistyped schemes) as well as sensitive
// query parameters (tlsCertificateKeyFilePassword, sslClientCertificateKeyPassword,
// authMechanismProperties), while preserving scheme, username, host, path, non-sensitive
// query options, and fragment. Query parameters with malformed percent-encoded keys are
// masked fail-closed. Strings without a "://" scheme separator are returned unchanged.
func SanitizeConnectionString(uri string) string {
	schemeEnd := strings.Index(uri, schemeSeparator)
	if schemeEnd == -1 {
		return uri
	}
	prefix := uri[:schemeEnd+len(schemeSeparator)]

	remaining := uri[len(prefix):]
	authority := remaining
	rest := ""
	if delimIdx := strings.IndexAny(remaining, authorityDelimiters); delimIdx != -1 {
		authority = remaining[:delimIdx]
		rest = remaining[delimIdx:]
	}

	masked := uri
	if atIdx := strings.LastIndex(authority, "@"); atIdx != -1 {
		userinfo := authority[:atIdx]
		if colonIdx := strings.Index(userinfo, ":"); colonIdx != -1 {
			masked = prefix + userinfo[:colonIdx] + ":" + redactedCredential + authority[atIdx:] + rest
		}
	}

	return sanitizeQueryParams(masked)
}

// RedactMongoConnectionString masks credentials and sensitive query parameters in
// MongoDB connection URIs validated by IsValidMongoConnectionString. It returns ""
// for empty input and "[REDACTED]" for any non-empty value rejected by
// IsValidMongoConnectionString.
func RedactMongoConnectionString(uri string) string {
	if uri == "" {
		return ""
	}
	if !IsValidMongoConnectionString(uri) {
		return redactedPlaceholder
	}
	return SanitizeConnectionString(uri)
}

func sanitizeQueryParams(uri string) string {
	beforeFrag, frag, hasFrag := strings.Cut(uri, "#")
	base, query, hasQuery := strings.Cut(beforeFrag, "?")
	if !hasQuery || query == "" {
		return uri
	}

	var b strings.Builder
	b.Grow(len(uri))
	b.WriteString(base)
	b.WriteByte('?')

	start := 0
	for i := 0; i <= len(query); i++ {
		if i < len(query) && query[i] != '&' && query[i] != ';' {
			continue
		}
		segment := query[start:i]
		if rawKey, _, hasEq := strings.Cut(segment, "="); hasEq && shouldMaskQueryParam(rawKey) {
			b.WriteString(rawKey)
			b.WriteByte('=')
			b.WriteString(redactedCredential)
		} else {
			b.WriteString(segment)
		}
		if i < len(query) {
			b.WriteByte(query[i])
		}
		start = i + 1
	}

	if hasFrag {
		b.WriteByte('#')
		b.WriteString(frag)
	}
	return b.String()
}

func shouldMaskQueryParam(rawKey string) bool {
	key, err := url.QueryUnescape(rawKey)
	if err != nil {
		// Mask values for keys that cannot be unescaped so malformed or
		// obfuscated sensitive parameter keys cannot leak their values.
		return true
	}
	switch strings.ToLower(key) {
	case "tlscertificatekeyfilepassword",
		"sslclientcertificatekeypassword",
		"authmechanismproperties":
		return true
	default:
		return false
	}
}

// Sanitized returns a copy of Config with a new DatabasePairs slice whose source and
// target connection strings are masked. The receiver and its DatabasePairs slice are
// never mutated. Returns nil when c is nil.
func (c *Config) Sanitized() *Config {
	if c == nil {
		return nil
	}

	sanitized := *c
	if c.DatabasePairs != nil {
		sanitized.DatabasePairs = make([]DatabasePair, len(c.DatabasePairs))
		for i, pair := range c.DatabasePairs {
			pair.Source.ConnectionString = SanitizeConnectionString(pair.Source.ConnectionString)
			pair.Target.ConnectionString = SanitizeConnectionString(pair.Target.ConnectionString)
			sanitized.DatabasePairs[i] = pair
		}
	}

	return &sanitized
}

// SanitizedJSON returns an indented JSON representation of Config with credentials masked.
// Returns "{}" and a nil error when c is nil.
func (c *Config) SanitizedJSON() (string, error) {
	if c == nil {
		return emptyConfigJSON, nil
	}

	data, err := json.MarshalIndent(c.Sanitized(), "", jsonIndent)
	if err != nil {
		return "", fmt.Errorf("failed to marshal sanitized config: %w", err)
	}

	return string(data), nil
}
