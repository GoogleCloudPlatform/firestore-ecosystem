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
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"runtime"
	"strings"
	"unicode"

	legacycfg "github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
)

const (
	// maxConnectionFileBytes bounds secret file reads to prevent excessive memory
	// allocation if a config points at a large or unexpected file.
	maxConnectionFileBytes = 64 * 1024

	redactedCredential  = "*****"
	redactedPlaceholder = "[REDACTED]"
)

// ResolveOptions controls connection resolution policy when reading endpoint
// connection string files.
type ResolveOptions struct {
	// AllowInsecureTransport permits plaintext or weakened-TLS connection URIs
	// for local development and debugging while emitting sanitized warnings.
	AllowInsecureTransport bool
}

// ResolvedConnections holds resolved endpoint connection URIs and any transport
// security warnings produced during resolution.
type ResolvedConnections struct {
	SourceURI string   `json:"-"`
	TargetURI string   `json:"-"`
	Warnings  []string `json:"warnings,omitempty"`
}

// String formats ResolvedConnections with credentials redacted so accidental
// logging with %s, %v, or %+v cannot expose secrets.
func (r ResolvedConnections) String() string {
	return fmt.Sprintf("ResolvedConnections{SourceURI:%q, TargetURI:%q, Warnings:%q}",
		redactURI(r.SourceURI), redactURI(r.TargetURI), r.Warnings)
}

// GoString formats ResolvedConnections with credentials redacted so accidental
// logging with %#v cannot expose secrets.
func (r ResolvedConnections) GoString() string {
	return fmt.Sprintf("config.ResolvedConnections{SourceURI:%q, TargetURI:%q, Warnings:%#v}",
		redactURI(r.SourceURI), redactURI(r.TargetURI), r.Warnings)
}

func redactURI(uri string) string {
	if uri == "" {
		return ""
	}
	if !hasMongoScheme(uri) || !hasValidMongoAuthority(uri) {
		return redactedPlaceholder
	}
	return sanitizeQueryParams(legacycfg.SanitizeConnectionString(uri))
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

// ResolveConnections reads the source and target connection string files configured
// on c, enforces TLS 1.2+ transport policy, and returns the resolved URIs without
// mutating c. It returns an error when c is nil and requires each path to be a
// regular file of at most 64 KiB (with owner-only 0400/0600 permissions on Unix).
func (c *SyncConfig) ResolveConnections(opts ResolveOptions) (*ResolvedConnections, error) {
	if c == nil {
		return nil, errors.New("sync config must not be nil")
	}

	sourceURI, sourceWarnings, err := resolveEndpointConnection("spec.source", c.Spec.Source.ConnectionStringFile, opts)
	if err != nil {
		return nil, err
	}
	targetURI, targetWarnings, err := resolveEndpointConnection("spec.target", c.Spec.Target.ConnectionStringFile, opts)
	if err != nil {
		return nil, err
	}

	var warnings []string
	if len(sourceWarnings)+len(targetWarnings) > 0 {
		warnings = make([]string, 0, len(sourceWarnings)+len(targetWarnings))
		warnings = append(warnings, sourceWarnings...)
		warnings = append(warnings, targetWarnings...)
	}

	return &ResolvedConnections{
		SourceURI: sourceURI,
		TargetURI: targetURI,
		Warnings:  warnings,
	}, nil
}

func resolveEndpointConnection(section, path string, opts ResolveOptions) (string, []string, error) {
	if strings.TrimSpace(path) == "" {
		return "", nil, fmt.Errorf("%s.connectionStringFile must not be empty", section)
	}

	// Pre-check file type before os.Open so pointing at a FIFO/named pipe cannot
	// block waiting for a writer.
	preInfo, err := os.Stat(path)
	if err != nil {
		return "", nil, fmt.Errorf("%s.connectionStringFile %q: %w", section, path, err)
	}
	if !preInfo.Mode().IsRegular() {
		return "", nil, fmt.Errorf("%s.connectionStringFile %q must be a regular file", section, path)
	}

	f, err := os.Open(path)
	if err != nil {
		return "", nil, fmt.Errorf("%s.connectionStringFile %q: %w", section, path, err)
	}
	defer f.Close()

	// Re-stat the open descriptor to enforce file type and permissions on the
	// actual opened file (avoiding path-swap TOCTOU races).
	info, err := f.Stat()
	if err != nil {
		return "", nil, fmt.Errorf("%s.connectionStringFile %q: %w", section, path, err)
	}
	if !info.Mode().IsRegular() {
		return "", nil, fmt.Errorf("%s.connectionStringFile %q must be a regular file", section, path)
	}
	if runtime.GOOS != "windows" {
		if perm := info.Mode().Perm(); perm&0o077 != 0 {
			return "", nil, fmt.Errorf("%s.connectionStringFile %q has overly permissive mode %04o (group and other permissions are disallowed; use 0400 or 0600)", section, path, perm)
		}
	}

	raw, err := io.ReadAll(io.LimitReader(f, maxConnectionFileBytes+1))
	if err != nil {
		return "", nil, fmt.Errorf("%s.connectionStringFile %q: %w", section, path, err)
	}
	if len(raw) > maxConnectionFileBytes {
		return "", nil, fmt.Errorf("%s.connectionStringFile %q exceeds maximum size of %d bytes", section, path, maxConnectionFileBytes)
	}
	if bytes.IndexByte(raw, 0) >= 0 {
		return "", nil, fmt.Errorf("%s.connectionStringFile %q must not contain NUL bytes", section, path)
	}

	uri := strings.TrimSpace(string(raw))
	if uri == "" {
		return "", nil, fmt.Errorf("%s.connectionStringFile %q must not be empty", section, path)
	}
	if strings.ContainsAny(uri, "\n\r") {
		return "", nil, fmt.Errorf("%s.connectionStringFile %q must contain a single-line connection string", section, path)
	}

	// Verify the MongoDB scheme and authority syntax offline before calling
	// InspectConnectionTransport so raw non-URI tokens or malformed authorities
	// (such as unescaped '/', '?', or '#' in passwords) are never echoed.
	if !hasMongoScheme(uri) || !hasValidMongoAuthority(uri) {
		return "", nil, fmt.Errorf("%s.connectionStringFile %q must contain a valid mongodb:// or mongodb+srv:// connection string", section, path)
	}

	// Sanitize credentials and sensitive query parameters before passing the URI
	// to InspectConnectionTransport so error messages and warnings can never leak them.
	sanitized := redactURI(uri)
	issues, err := legacycfg.InspectConnectionTransport(sanitized)
	if err != nil {
		return "", nil, fmt.Errorf("%s.connectionStringFile %q: %w", section, path, err)
	}
	if len(issues) == 0 {
		return uri, nil, nil
	}

	issueSummary := strings.Join(issues, "; ")
	if !opts.AllowInsecureTransport {
		return "", nil, fmt.Errorf(
			"%s.connectionStringFile %q (%q) rejected by transport security policy (%s): enable TLS 1.2+ (for example ?tls=true or mongodb+srv://) or pass --allow-insecure-transport for local or debug environments",
			section, path, sanitized, issueSummary,
		)
	}

	warning := fmt.Sprintf(
		"%s (%q) is using insecure transport (%s); --allow-insecure-transport is active and must not be used in production",
		section, sanitized, issueSummary,
	)
	return uri, []string{warning}, nil
}

func splitMongoScheme(uri string) (string, bool) {
	lower := strings.ToLower(uri)
	switch {
	case strings.HasPrefix(lower, "mongodb://"):
		return uri[len("mongodb://"):], true
	case strings.HasPrefix(lower, "mongodb+srv://"):
		return uri[len("mongodb+srv://"):], true
	default:
		return "", false
	}
}

func hasMongoScheme(uri string) bool {
	_, ok := splitMongoScheme(uri)
	return ok
}

// hasValidMongoAuthority performs offline structural validation of the authority
// host list so hostless URIs or unescaped password delimiters cannot bypass
// credential sanitization without issuing DNS lookups.
func hasValidMongoAuthority(uri string) bool {
	rest, ok := splitMongoScheme(uri)
	if !ok {
		return false
	}
	authority := rest
	if delimIdx := strings.IndexAny(rest, "/?#"); delimIdx != -1 {
		authority = rest[:delimIdx]
	}

	hostList := authority
	if atIdx := strings.LastIndex(authority, "@"); atIdx != -1 {
		hostList = authority[atIdx+1:]
	}
	if hostList == "" || hasWhitespaceOrControl(hostList) {
		return false
	}

	for _, entry := range strings.Split(hostList, ",") {
		if !isValidMongoHostPort(entry) {
			return false
		}
	}
	return true
}

func isValidMongoHostPort(entry string) bool {
	if entry == "" {
		return false
	}
	if strings.HasPrefix(entry, "[") {
		end := strings.IndexByte(entry, ']')
		if end <= 1 {
			return false
		}
		if strings.ContainsAny(entry[1:end], "[]") {
			return false
		}
		suffix := entry[end+1:]
		if suffix == "" {
			return true
		}
		if !strings.HasPrefix(suffix, ":") {
			return false
		}
		return isValidPort(suffix[1:])
	}

	if strings.ContainsAny(entry, "[]") {
		return false
	}
	host, port, hasColon := strings.Cut(entry, ":")
	if host == "" {
		return false
	}
	if !hasColon {
		return true
	}
	return isValidPort(port)
}

func isValidPort(s string) bool {
	if s == "" || len(s) > 5 || s[0] == '0' {
		return false
	}
	var port int
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return false
		}
		port = port*10 + int(c-'0')
	}
	return port <= 65535
}

func hasWhitespaceOrControl(s string) bool {
	for _, r := range s {
		if r <= 0x20 || r == 0x7f || unicode.IsSpace(r) {
			return true
		}
	}
	return false
}
