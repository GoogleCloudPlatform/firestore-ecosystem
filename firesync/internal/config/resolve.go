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
	"os"
	"runtime"
	"strings"

	legacycfg "github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
)

// maxConnectionFileBytes bounds secret file reads to prevent excessive memory
// allocation if a config points at a large or unexpected file.
const maxConnectionFileBytes = 64 * 1024

// ResolveOptions controls connection resolution policy when reading endpoint
// connection string files.
type ResolveOptions struct {
	// AllowInsecureTransport permits plaintext or weakened-TLS connection URIs
	// for local development and debugging while emitting sanitized warnings.
	AllowInsecureTransport bool
}

// ResolvedConnections holds resolved endpoint connection URIs and any security
// warnings (such as overly permissive file modes or insecure transport) produced
// during resolution.
type ResolvedConnections struct {
	SourceURI string   `json:"-"`
	TargetURI string   `json:"-"`
	Warnings  []string `json:"warnings,omitempty"`
}

// String formats ResolvedConnections with credentials redacted so accidental
// logging with %s, %v, or %+v cannot expose secrets.
func (r ResolvedConnections) String() string {
	return fmt.Sprintf("ResolvedConnections{SourceURI:%q, TargetURI:%q, Warnings:%q}",
		legacycfg.RedactMongoConnectionString(r.SourceURI),
		legacycfg.RedactMongoConnectionString(r.TargetURI),
		r.Warnings)
}

// GoString formats ResolvedConnections with credentials redacted so accidental
// logging with %#v cannot expose secrets.
func (r ResolvedConnections) GoString() string {
	return fmt.Sprintf("config.ResolvedConnections{SourceURI:%q, TargetURI:%q, Warnings:%#v}",
		legacycfg.RedactMongoConnectionString(r.SourceURI),
		legacycfg.RedactMongoConnectionString(r.TargetURI),
		r.Warnings)
}

// ResolveConnections reads the source and target connection string files configured
// on c, enforces TLS 1.2+ transport policy, and returns the resolved URIs without
// mutating c. It returns an error when c is nil and requires each path to be a
// regular file of at most 64 KiB; overly permissive Unix file modes emit a warning
// rather than failing.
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

	// Re-stat the open descriptor to inspect file type and permissions on the
	// actual opened file (avoiding path-swap TOCTOU races).
	info, err := f.Stat()
	if err != nil {
		return "", nil, fmt.Errorf("%s.connectionStringFile %q: %w", section, path, err)
	}
	if !info.Mode().IsRegular() {
		return "", nil, fmt.Errorf("%s.connectionStringFile %q must be a regular file", section, path)
	}

	var warnings []string
	if runtime.GOOS != "windows" {
		if perm := info.Mode().Perm(); perm&0o077 != 0 {
			warnings = append(warnings, fmt.Sprintf(
				"%s.connectionStringFile %q has overly permissive mode %04o (group or other permissions are set; use 0400 or 0600)",
				section, path, perm,
			))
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

	// Pre-check scheme and authority offline for a consistent file-scoped error
	// and defense-in-depth before transport inspection.
	if !legacycfg.IsValidMongoConnectionString(uri) {
		return "", nil, fmt.Errorf("%s.connectionStringFile %q must contain a valid mongodb:// or mongodb+srv:// connection string", section, path)
	}

	sanitized := legacycfg.RedactMongoConnectionString(uri)
	issues, err := legacycfg.InspectConnectionTransport(uri)
	if err != nil {
		return "", nil, fmt.Errorf("%s.connectionStringFile %q: %w", section, path, err)
	}
	if len(issues) == 0 {
		return uri, warnings, nil
	}

	issueSummary := strings.Join(issues, "; ")
	if !opts.AllowInsecureTransport {
		return "", nil, fmt.Errorf(
			"%s.connectionStringFile %q (%q) rejected by transport security policy (%s): enable TLS 1.2+ (for example ?tls=true or mongodb+srv://) or pass --allow-insecure-transport for local or debug environments",
			section, path, sanitized, issueSummary,
		)
	}

	warnings = append(warnings, fmt.Sprintf(
		"%s (%q) is using insecure transport (%s); --allow-insecure-transport is active and must not be used in production",
		section, sanitized, issueSummary,
	))
	return uri, warnings, nil
}
