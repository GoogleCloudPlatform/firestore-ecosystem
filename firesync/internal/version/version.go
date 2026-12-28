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

// Package version resolves the FireSync semantic version string, supporting
// release-stamped source archives, -ldflags overrides, and versioned
// "go install" builds.
package version

import (
	"runtime/debug"
	"strings"
)

const defaultVersion = "dev"

// Version is the semantic version of FireSync without a leading "v".
// Keep this as a single-line ungrouped `var Version = ...` declaration:
// -ldflags -X requires a var, and .github/workflows/release.yml matches and
// stamps this exact line when packaging source release archives.
var Version = defaultVersion

// Current returns the normalized FireSync version (without a leading "v" or
// "+build" metadata), preferring an explicit Version value, then Go module
// build info, and finally "dev".
func Current() string {
	return resolve(Version, debug.ReadBuildInfo)
}

// resolve picks the most specific available version in priority order:
//  1. An explicit non-"dev" Version (stamped by release.yml or -ldflags),
//     e.g. "v0.2.0-rc.1+dirty" -> "0.2.0-rc.1".
//  2. Go module build info when installed from a versioned tag,
//     e.g. "go install .../firesync/cmd/firesync@v0.2.0" -> "0.2.0".
//  3. "dev" for local/unreleased checkouts where build info reports "(devel)".
func resolve(explicit string, readBuildInfo func() (*debug.BuildInfo, bool)) string {
	if v := normalize(explicit); v != "" && v != defaultVersion {
		return v
	}
	if readBuildInfo != nil {
		if info, ok := readBuildInfo(); ok && info != nil {
			raw := strings.TrimSpace(info.Main.Version)
			if raw != "" && raw != "(devel)" {
				if v := normalize(raw); v != "" {
					return v
				}
			}
		}
	}
	return defaultVersion
}

// normalize trims whitespace, drops SemVer "+build" metadata, and strips a
// single leading "v"/"V" when followed by a digit.
//
// Examples:
//   - "v0.2.0"            -> "0.2.0"
//   - "v0.2.0-rc.1+dirty" -> "0.2.0-rc.1"
//   - "vdev"              -> "vdev"
func normalize(raw string) string {
	s := strings.TrimSpace(raw)
	if before, _, found := strings.Cut(s, "+"); found {
		s = strings.TrimSpace(before)
	}
	if len(s) >= 2 && (s[0] == 'v' || s[0] == 'V') && s[1] >= '0' && s[1] <= '9' {
		s = s[1:]
	}
	return s
}
