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
	"strings"
)

const (
	mongoSchemePrefix    = "mongodb://"
	mongoSRVSchemePrefix = "mongodb+srv://"
	schemeSeparator      = "://"

	redactedCredential = "*****"

	// authorityDelimiters marks the end of the RFC 3986 authority component.
	authorityDelimiters = "/?#"

	emptyConfigJSON = "{}"
	jsonIndent      = "  "
)

// SanitizeConnectionString masks passwords and tokens in connection URIs (including
// mongodb://, mongodb+srv://, and malformed or mistyped schemes) while preserving
// scheme, username, host, path, query, and fragment.
// Strings without a "://" scheme separator or without a credential delimiter in the
// authority component are returned unchanged.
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

	atIdx := strings.LastIndex(authority, "@")
	if atIdx == -1 {
		return uri
	}

	userinfo := authority[:atIdx]
	hostPart := authority[atIdx:]

	colonIdx := strings.Index(userinfo, ":")
	if colonIdx == -1 {
		return uri
	}

	return prefix + userinfo[:colonIdx] + ":" + redactedCredential + hostPart + rest
}

// Sanitized returns a copy of Config with a new DatabasePairs slice whose source and
// target connection strings are masked. The receiver and its DatabasePairs slice are
// never mutated. Returns nil when c is nil.
func (c *Config) Sanitized() *Config {
	if c == nil {
		return nil
	}

	sanitized := *c
	if c.Verify.SamplePercent != nil {
		v := *c.Verify.SamplePercent
		sanitized.Verify.SamplePercent = &v
	}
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
