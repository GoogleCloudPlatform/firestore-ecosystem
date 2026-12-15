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

package state_test

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/state"
)

func TestCleanDir_ValidNonBlankPaths(t *testing.T) {
	tmpDir := t.TempDir()
	absState := filepath.Join(tmpDir, "state")

	tests := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "relative trailing slash",
			in:   "custom/state/",
			want: filepath.Join("custom", "state"),
		},
		{
			name: "current directory",
			in:   ".",
			want: ".",
		},
		{
			name: "absolute trailing slash",
			in:   absState + string(filepath.Separator),
			want: absState,
		},
		{
			name: "whitespace padded relative path",
			in:   " ./run1 ",
			want: filepath.Join(" .", "run1 "),
		},
		{
			name: "leading whitespace path",
			in:   " run1",
			want: " run1",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := state.CleanDir(tc.in)
			if err != nil {
				t.Fatalf("CleanDir(%q) error = %v, want nil", tc.in, err)
			}
			if got != tc.want {
				t.Errorf("CleanDir(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestCleanDir_BlankPaths(t *testing.T) {
	tests := []struct {
		name string
		in   string
	}{
		{name: "empty", in: ""},
		{name: "spaces", in: "   "},
		{name: "tabs and newline", in: "\t\n"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := state.CleanDir(tc.in)
			if !errors.Is(err, state.ErrEmptyDir) {
				t.Fatalf("CleanDir(%q) error = %v, want errors.Is(_, ErrEmptyDir)", tc.in, err)
			}
			if got != "" {
				t.Errorf("CleanDir(%q) = %q, want empty string", tc.in, got)
			}
		})
	}
}

func TestResolveDir(t *testing.T) {
	tmpDir := t.TempDir()
	absState := filepath.Join(tmpDir, "state")

	tests := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "empty defaults to DefaultStateDir",
			in:   "",
			want: state.DefaultStateDir,
		},
		{
			name: "spaces default to DefaultStateDir",
			in:   "   ",
			want: state.DefaultStateDir,
		},
		{
			name: "tabs and newline default to DefaultStateDir",
			in:   "\t\n",
			want: state.DefaultStateDir,
		},
		{
			name: "relative trailing slash",
			in:   "custom/state/",
			want: filepath.Join("custom", "state"),
		},
		{
			name: "current directory",
			in:   ".",
			want: ".",
		},
		{
			name: "absolute trailing slash",
			in:   absState + string(filepath.Separator),
			want: absState,
		},
		{
			name: "whitespace padded relative path",
			in:   " ./run1 ",
			want: filepath.Join(" .", "run1 "),
		},
		{
			name: "leading whitespace path",
			in:   " run1",
			want: " run1",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := state.ResolveDir(tc.in)
			if got != tc.want {
				t.Errorf("ResolveDir(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestEnsureDir_MissingNestedPath_CreatesWithDirPerm(t *testing.T) {
	target := filepath.Join(t.TempDir(), "nested", state.DefaultStateDir)

	if err := state.EnsureDir(target); err != nil {
		t.Fatalf("EnsureDir(%q) error = %v, want nil", target, err)
	}

	info, err := os.Stat(target)
	if err != nil {
		t.Fatalf("os.Stat(%q) error = %v, want nil", target, err)
	}
	if !info.IsDir() {
		t.Fatalf("os.Stat(%q).IsDir() = false, want true", target)
	}
	if runtime.GOOS != "windows" {
		if gotPerm := info.Mode().Perm(); gotPerm != state.DirPerm {
			t.Errorf("dir %q mode = %#o, want %#o", target, gotPerm, state.DirPerm)
		}
	}
}

func TestEnsureDir_PreExistingDir_PreservesPermissions(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "existing")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatalf("os.Mkdir(%q) error = %v", dir, err)
	}
	if runtime.GOOS != "windows" {
		if err := os.Chmod(dir, 0o755); err != nil {
			t.Fatalf("os.Chmod(%q, 0755) error = %v", dir, err)
		}
	}

	if err := state.EnsureDir(dir); err != nil {
		t.Fatalf("EnsureDir(%q) error = %v, want nil", dir, err)
	}

	info, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("os.Stat(%q) error = %v", dir, err)
	}
	if !info.IsDir() {
		t.Fatalf("os.Stat(%q).IsDir() = false, want true", dir)
	}
	if runtime.GOOS != "windows" {
		if gotPerm := info.Mode().Perm(); gotPerm != 0o755 {
			t.Errorf("dir %q mode = %#o, want 0755 (unchanged)", dir, gotPerm)
		}
	}
}

func TestEnsureDir_CurrentDirectoryDot_PreservesPermissions(t *testing.T) {
	workDir := filepath.Join(t.TempDir(), "workdir")
	if err := os.Mkdir(workDir, 0o755); err != nil {
		t.Fatalf("os.Mkdir(%q) error = %v", workDir, err)
	}
	if runtime.GOOS != "windows" {
		if err := os.Chmod(workDir, 0o755); err != nil {
			t.Fatalf("os.Chmod(%q, 0755) error = %v", workDir, err)
		}
	}

	t.Chdir(workDir)

	if err := state.EnsureDir("."); err != nil {
		t.Fatalf("EnsureDir(\".\") error = %v, want nil", err)
	}

	info, err := os.Stat(".")
	if err != nil {
		t.Fatalf("os.Stat(\".\") error = %v", err)
	}
	if !info.IsDir() {
		t.Fatalf("os.Stat(\".\").IsDir() = false, want true")
	}
	if runtime.GOOS != "windows" {
		if gotPerm := info.Mode().Perm(); gotPerm != 0o755 {
			t.Errorf("working directory mode = %#o, want 0755 (unchanged)", gotPerm)
		}
	}
}

func TestEnsureDir_BlankPaths_ReturnsErrEmptyDir(t *testing.T) {
	tests := []struct {
		name string
		in   string
	}{
		{name: "empty", in: ""},
		{name: "spaces", in: "   "},
		{name: "tabs and newline", in: "\t\n"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := state.EnsureDir(tc.in)
			if !errors.Is(err, state.ErrEmptyDir) {
				t.Errorf("EnsureDir(%q) error = %v, want errors.Is(_, ErrEmptyDir)", tc.in, err)
			}
		})
	}
}

func TestEnsureDir_RegularFilePath_ReturnsError(t *testing.T) {
	filePath := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(filePath, []byte("data"), 0o600); err != nil {
		t.Fatalf("os.WriteFile(%q) error = %v", filePath, err)
	}

	if err := state.EnsureDir(filePath); err == nil {
		t.Fatalf("EnsureDir(%q) error = nil, want non-nil error for regular file", filePath)
	}
}

func TestEnsureDir_ChildUnderRegularFile_ReturnsError(t *testing.T) {
	filePath := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(filePath, []byte("data"), 0o600); err != nil {
		t.Fatalf("os.WriteFile(%q) error = %v", filePath, err)
	}
	childPath := filepath.Join(filePath, "child")

	if err := state.EnsureDir(childPath); err == nil {
		t.Fatalf("EnsureDir(%q) error = nil, want non-nil error for child under regular file", childPath)
	}
}

func TestEnsureDir_SymlinkToExistingDir_Succeeds(t *testing.T) {
	tmpDir := t.TempDir()
	realDir := filepath.Join(tmpDir, "real-dir")
	if err := os.Mkdir(realDir, 0o755); err != nil {
		t.Fatalf("os.Mkdir(%q) error = %v", realDir, err)
	}

	linkPath := filepath.Join(tmpDir, "dir-link")
	if err := os.Symlink(realDir, linkPath); err != nil {
		if runtime.GOOS == "windows" {
			t.Skipf("skipping symlink test on Windows: %v", err)
		}
		t.Fatalf("os.Symlink(%q, %q) error = %v", realDir, linkPath, err)
	}

	if err := state.EnsureDir(linkPath); err != nil {
		t.Fatalf("EnsureDir(%q) error = %v, want nil", linkPath, err)
	}
}

func TestEnsureDir_SymlinkToRegularFile_ReturnsError(t *testing.T) {
	tmpDir := t.TempDir()
	filePath := filepath.Join(tmpDir, "real-file")
	if err := os.WriteFile(filePath, []byte("data"), 0o600); err != nil {
		t.Fatalf("os.WriteFile(%q) error = %v", filePath, err)
	}

	linkPath := filepath.Join(tmpDir, "file-link")
	if err := os.Symlink(filePath, linkPath); err != nil {
		if runtime.GOOS == "windows" {
			t.Skipf("skipping symlink test on Windows: %v", err)
		}
		t.Fatalf("os.Symlink(%q, %q) error = %v", filePath, linkPath, err)
	}

	if err := state.EnsureDir(linkPath); err == nil {
		t.Fatalf("EnsureDir(%q) error = nil, want non-nil error for symlink to regular file", linkPath)
	}
}
