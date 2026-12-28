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

package version

import (
	"os"
	"regexp"
	"runtime/debug"
	"strings"
	"testing"
)

func TestResolve(t *testing.T) {
	noBuildInfo := func() (*debug.BuildInfo, bool) { return nil, false }
	buildInfoWith := func(v string) func() (*debug.BuildInfo, bool) {
		return func() (*debug.BuildInfo, bool) {
			return &debug.BuildInfo{Main: debug.Module{Version: v}}, true
		}
	}

	tests := []struct {
		name      string
		explicit  string
		buildInfo func() (*debug.BuildInfo, bool)
		want      string
	}{
		{
			name:      "explicit_semver_preferred_over_build_info",
			explicit:  "v1.2.3",
			buildInfo: buildInfoWith("v0.1.0"),
			want:      "1.2.3",
		},
		{
			name:      "explicit_prerelease_accepted",
			explicit:  "v0.2.0-rc.1",
			buildInfo: noBuildInfo,
			want:      "0.2.0-rc.1",
		},
		{
			name:      "explicit_build_metadata_rejected_to_dev",
			explicit:  "v0.2.0-rc.1+dirty",
			buildInfo: buildInfoWith("v0.1.0"),
			want:      "dev",
		},
		{
			name:      "dev_falls_back_to_module_tag",
			explicit:  "dev",
			buildInfo: buildInfoWith("v0.2.0"),
			want:      "0.2.0",
		},
		{
			name:      "dirty_module_build_info_returns_dev",
			explicit:  "",
			buildInfo: buildInfoWith("v0.2.0+dirty"),
			want:      "dev",
		},
		{
			name:      "preserves_go_pseudo_version_from_build_info",
			explicit:  "dev",
			buildInfo: buildInfoWith("v0.2.1-0.20260415123456-abcdef123456"),
			want:      "0.2.1-0.20260415123456-abcdef123456",
		},
		{
			name:      "non_semver_explicit_rejected_to_dev",
			explicit:  "vdev",
			buildInfo: buildInfoWith("v0.2.0"),
			want:      "dev",
		},
		{
			name:      "uppercase_V_prefix_rejected_to_dev",
			explicit:  "V1.0.0",
			buildInfo: noBuildInfo,
			want:      "dev",
		},
		{
			name:      "leading_zero_in_semver_rejected_to_dev",
			explicit:  "0.02.0",
			buildInfo: noBuildInfo,
			want:      "dev",
		},
		{
			name:      "devel_build_info_returns_dev",
			explicit:  "dev",
			buildInfo: buildInfoWith("(devel)"),
			want:      "dev",
		},
		{
			name:      "missing_build_info_returns_dev",
			explicit:  "dev",
			buildInfo: noBuildInfo,
			want:      "dev",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := resolve(tc.explicit, tc.buildInfo); got != tc.want {
				t.Errorf("resolve(%q) = %q, want %q", tc.explicit, got, tc.want)
			}
		})
	}
}

func TestCurrent(t *testing.T) {
	orig := Version
	t.Cleanup(func() { Version = orig })

	Version = "v1.2.3"
	if got := Current(); got != "1.2.3" {
		t.Errorf("Current() with explicit Version = %q, want %q", got, "1.2.3")
	}

	Version = "v1.2.3+dirty"
	if got := Current(); got != "dev" {
		t.Errorf("Current() with dirty Version = %q, want %q", got, "dev")
	}

	Version = "dev"
	if got := Current(); got != "dev" {
		t.Errorf("Current() with dev Version = %q, want %q", got, "dev")
	}
}

// TestReleaseWorkflowVersionDeclaration verifies that version.go retains the
// exact single-line `var Version = ...` declaration expected by
// .github/workflows/release.yml when stamping source release archives.
func TestReleaseWorkflowVersionDeclaration(t *testing.T) {
	raw, err := os.ReadFile("version.go")
	if err != nil {
		t.Fatalf("os.ReadFile(version.go) error = %v", err)
	}
	re := regexp.MustCompile(`^var Version = (defaultVersion|"[^"]*")$`)
	var matches int
	for _, line := range strings.Split(string(raw), "\n") {
		if re.MatchString(line) {
			matches++
		}
	}
	if matches != 1 {
		t.Fatalf("version.go matched release.yml version declaration %d times, want exactly 1", matches)
	}
}
