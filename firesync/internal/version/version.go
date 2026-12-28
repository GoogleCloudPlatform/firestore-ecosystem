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

// Package version resolves and validates the FireSync semantic version string.
//
// Versioning rules (matching AGENTS.md and .github/workflows/release.yml):
//   - Valid versions are bare SemVer 2.0.0 strings without "+build" metadata:
//     MAJOR.MINOR.PATCH or MAJOR.MINOR.PATCH-<prerelease> (for example,
//     "0.2.0" or "0.2.0-rc.1").
//   - A single leading lowercase "v" (as emitted by git tags and Go module
//     build info) is stripped on input ("v0.2.0" -> "0.2.0").
//   - Unreleased, dirty ("+dirty"), or non-SemVer builds resolve to "dev".
package version

import (
	"regexp"
	"runtime/debug"
	"strings"
)

const defaultVersion = "dev"

// semverRE matches bare SemVer 2.0.0 without "+build" metadata, mirroring the
// tag validation grammar in .github/workflows/release.yml.
var semverRE = regexp.MustCompile(
	`^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-(0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*)(\.(0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*))*)?$`,
)

// Version is the semantic version of FireSync without a leading "v".
// Keep this as a single-line ungrouped `var Version = ...` declaration:
// -ldflags -X requires a var, and .github/workflows/release.yml matches and
// stamps this exact line when packaging source release archives.
var Version = defaultVersion

// Current returns the validated bare SemVer string for FireSync, or "dev" for
// unreleased, dirty, or non-SemVer builds.
func Current() string {
	return resolve(Version, debug.ReadBuildInfo)
}

// resolve picks the FireSync version in priority order:
//  1. An explicit Version (stamped by release.yml or -ldflags), when set to
//     something other than "" or "dev". Invalid/dirty explicit values fall
//     back directly to "dev" rather than inheriting Go build info.
//  2. Go module build info when installed from a clean versioned tag
//     (e.g. "go install .../firesync/cmd/firesync@v0.2.0" -> "0.2.0").
//  3. "dev" for local, "(devel)", or "+dirty" builds.
func resolve(explicit string, readBuildInfo func() (*debug.BuildInfo, bool)) string {
	trimmed := strings.TrimSpace(explicit)
	if trimmed != "" && trimmed != defaultVersion {
		if v := Normalize(trimmed); v != "" {
			return v
		}
		return defaultVersion
	}
	if readBuildInfo != nil {
		if info, ok := readBuildInfo(); ok && info != nil {
			if v := Normalize(info.Main.Version); v != "" {
				return v
			}
		}
	}
	return defaultVersion
}

// Normalize strips whitespace and at most one leading lowercase "v", returning
// the bare SemVer 2.0.0 string when valid (without "+build" metadata) or ""
// otherwise.
//
// Examples:
//   - "v0.2.0"            -> "0.2.0"
//   - "0.2.0-rc.1"        -> "0.2.0-rc.1"
//   - "v0.2.0-rc.1+dirty" -> ""
//   - "(devel)"           -> ""
func Normalize(raw string) string {
	s := strings.TrimPrefix(strings.TrimSpace(raw), "v")
	if !semverRE.MatchString(s) {
		return ""
	}
	return s
}
