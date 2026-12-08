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

package state

import (
	"bytes"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
)

func requirePOSIXPerms(t *testing.T) {
	t.Helper()
	if !enforcePOSIXPerms {
		t.Skipf("POSIX file permissions are not enforced on %s", runtime.GOOS)
	}
}

func assertNoTempFiles(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("os.ReadDir(%q) error = %v", dir, err)
	}
	for _, entry := range entries {
		matched, err := filepath.Match(atomicTempFilePattern, entry.Name())
		if err != nil {
			t.Fatalf("filepath.Match(%q, %q) error = %v", atomicTempFilePattern, entry.Name(), err)
		}
		if matched {
			t.Errorf("found leftover temp file %q in %q, want zero temp files", entry.Name(), dir)
		}
	}
}

func TestWriteFileAtomic_CreatesNestedDirAndOwnerOnlyFile(t *testing.T) {
	baseDir := t.TempDir()
	nestedDir := filepath.Join(baseDir, "nested", "state")
	target := filepath.Join(nestedDir, "manifest.json")
	payload := []byte(`{"epoch":1}`)

	if err := writeFileAtomic(target, payload); err != nil {
		t.Fatalf("writeFileAtomic(%q) error = %v, want nil", target, err)
	}

	got, err := os.ReadFile(target)
	if err != nil {
		t.Fatalf("os.ReadFile(%q) error = %v", target, err)
	}
	if !bytes.Equal(got, payload) {
		t.Errorf("file content = %q, want %q", got, payload)
	}

	if enforcePOSIXPerms {
		parentInfo, err := os.Stat(filepath.Join(baseDir, "nested"))
		if err != nil {
			t.Fatalf("os.Stat parent dir error = %v", err)
		}
		if gotPerm := parentInfo.Mode().Perm(); gotPerm != DirPerm {
			t.Errorf("created ancestor dir mode = %#o, want %#o", gotPerm, DirPerm)
		}

		dirInfo, err := os.Stat(nestedDir)
		if err != nil {
			t.Fatalf("os.Stat(%q) error = %v", nestedDir, err)
		}
		if gotPerm := dirInfo.Mode().Perm(); gotPerm != DirPerm {
			t.Errorf("target dir mode = %#o, want %#o", gotPerm, DirPerm)
		}

		fileInfo, err := os.Stat(target)
		if err != nil {
			t.Fatalf("os.Stat(%q) error = %v", target, err)
		}
		if gotPerm := fileInfo.Mode().Perm(); gotPerm != FilePerm {
			t.Errorf("target file mode = %#o, want %#o", gotPerm, FilePerm)
		}
	}

	assertNoTempFiles(t, nestedDir)
}

func TestWriteFileAtomic_OverwritesAndTruncatesEmptyPayload(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("os.MkdirAll(%q) error = %v", dir, err)
	}
	if enforcePOSIXPerms {
		if err := os.Chmod(dir, 0o755); err != nil {
			t.Fatalf("os.Chmod(%q, 0755) error = %v", dir, err)
		}
	}

	target := filepath.Join(dir, "checkpoint.json")
	if err := os.WriteFile(target, []byte("stale-longer-payload"), 0o644); err != nil {
		t.Fatalf("os.WriteFile(%q) error = %v", target, err)
	}
	if enforcePOSIXPerms {
		if err := os.Chmod(target, 0o644); err != nil {
			t.Fatalf("os.Chmod(%q, 0644) error = %v", target, err)
		}
	}

	updated := []byte("fresh")
	if err := writeFileAtomic(target, updated); err != nil {
		t.Fatalf("writeFileAtomic(%q, updated) error = %v, want nil", target, err)
	}

	got, err := os.ReadFile(target)
	if err != nil {
		t.Fatalf("os.ReadFile(%q) error = %v", target, err)
	}
	if !bytes.Equal(got, updated) {
		t.Errorf("overwritten content = %q, want %q", got, updated)
	}
	if enforcePOSIXPerms {
		dirInfo, err := os.Stat(dir)
		if err != nil {
			t.Fatalf("os.Stat(%q) error = %v", dir, err)
		}
		if gotPerm := dirInfo.Mode().Perm(); gotPerm != DirPerm {
			t.Errorf("dir mode after write = %#o, want %#o", gotPerm, DirPerm)
		}

		fileInfo, err := os.Stat(target)
		if err != nil {
			t.Fatalf("os.Stat(%q) error = %v", target, err)
		}
		if gotPerm := fileInfo.Mode().Perm(); gotPerm != FilePerm {
			t.Errorf("file mode after write = %#o, want %#o", gotPerm, FilePerm)
		}
	}
	assertNoTempFiles(t, dir)

	for _, emptyCase := range []struct {
		name string
		data []byte
	}{
		{name: "empty_slice", data: []byte{}},
		{name: "nil_slice", data: nil},
	} {
		if err := writeFileAtomic(target, emptyCase.data); err != nil {
			t.Fatalf("%s: writeFileAtomic(%q) error = %v, want nil", emptyCase.name, target, err)
		}
		gotEmpty, err := os.ReadFile(target)
		if err != nil {
			t.Fatalf("%s: os.ReadFile(%q) error = %v", emptyCase.name, target, err)
		}
		if len(gotEmpty) != 0 {
			t.Errorf("%s: file length = %d, want 0", emptyCase.name, len(gotEmpty))
		}
		if enforcePOSIXPerms {
			fileInfo, err := os.Stat(target)
			if err != nil {
				t.Fatalf("%s: os.Stat(%q) error = %v", emptyCase.name, target, err)
			}
			if gotPerm := fileInfo.Mode().Perm(); gotPerm != FilePerm {
				t.Errorf("%s: file mode = %#o, want %#o", emptyCase.name, gotPerm, FilePerm)
			}
		}
		assertNoTempFiles(t, dir)
	}
}

func TestEnsureOwnerOnlyDir_TightensWithoutEscalatingOrMutatingParent(t *testing.T) {
	requirePOSIXPerms(t)

	t.Run("tightens_child_and_preserves_parent", func(t *testing.T) {
		parent := filepath.Join(t.TempDir(), "parent")
		child := filepath.Join(parent, "state")
		if err := os.MkdirAll(child, 0o755); err != nil {
			t.Fatalf("os.MkdirAll(%q) error = %v", child, err)
		}
		if err := os.Chmod(parent, 0o755); err != nil {
			t.Fatalf("os.Chmod(%q, 0755) error = %v", parent, err)
		}
		if err := os.Chmod(child, 0o755); err != nil {
			t.Fatalf("os.Chmod(%q, 0755) error = %v", child, err)
		}

		if err := ensureOwnerOnlyDir(child); err != nil {
			t.Fatalf("ensureOwnerOnlyDir(%q) error = %v, want nil", child, err)
		}

		childInfo, err := os.Stat(child)
		if err != nil {
			t.Fatalf("os.Stat(%q) error = %v", child, err)
		}
		if enforcePOSIXPerms {
			if gotPerm := childInfo.Mode().Perm(); gotPerm != DirPerm {
				t.Errorf("child dir mode = %#o, want %#o", gotPerm, DirPerm)
			}
		}

		parentInfo, err := os.Stat(parent)
		if err != nil {
			t.Fatalf("os.Stat(%q) error = %v", parent, err)
		}
		if enforcePOSIXPerms {
			if gotPerm := parentInfo.Mode().Perm(); gotPerm != 0o755 {
				t.Errorf("parent dir mode = %#o, want %#o (must remain untouched)", gotPerm, 0o755)
			}
		}
	})

	t.Run("strips_group_other_without_escalating_readonly_owner", func(t *testing.T) {
		cases := []struct {
			name     string
			initial  os.FileMode
			wantPerm os.FileMode
		}{
			{name: "0555_to_0500", initial: 0o555, wantPerm: 0o500},
			{name: "0500_stays_0500", initial: 0o500, wantPerm: 0o500},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				dir := filepath.Join(t.TempDir(), tc.name)
				if err := os.MkdirAll(dir, 0o700); err != nil {
					t.Fatalf("os.MkdirAll(%q) error = %v", dir, err)
				}
				if err := os.Chmod(dir, tc.initial); err != nil {
					t.Fatalf("os.Chmod(%q, %#o) error = %v", dir, tc.initial, err)
				}
				t.Cleanup(func() { _ = os.Chmod(dir, DirPerm) })

				if err := ensureOwnerOnlyDir(dir); err != nil {
					t.Fatalf("ensureOwnerOnlyDir(%q) error = %v, want nil", dir, err)
				}

				info, err := os.Stat(dir)
				if err != nil {
					t.Fatalf("os.Stat(%q) error = %v", dir, err)
				}
				if enforcePOSIXPerms {
					if gotPerm := info.Mode().Perm(); gotPerm != tc.wantPerm {
						t.Errorf("dir mode = %#o, want %#o", gotPerm, tc.wantPerm)
					}
				}
			})
		}
	})
}

func TestEnsureOwnerOnlyFile_TightensWithoutEscalatingOwnerBits(t *testing.T) {
	requirePOSIXPerms(t)

	cases := []struct {
		name     string
		initial  os.FileMode
		wantPerm os.FileMode
	}{
		{name: "0644_to_0600", initial: 0o644, wantPerm: FilePerm},
		{name: "0755_to_0600", initial: 0o755, wantPerm: FilePerm},
		{name: "0444_to_0400", initial: 0o444, wantPerm: 0o400},
		{name: "0400_stays_0400", initial: 0o400, wantPerm: 0o400},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), tc.name)
			if err := os.WriteFile(path, []byte("data"), 0o600); err != nil {
				t.Fatalf("os.WriteFile(%q) error = %v", path, err)
			}
			if err := os.Chmod(path, tc.initial); err != nil {
				t.Fatalf("os.Chmod(%q, %#o) error = %v", path, tc.initial, err)
			}

			if err := ensureOwnerOnlyFile(path); err != nil {
				t.Fatalf("ensureOwnerOnlyFile(%q) error = %v, want nil", path, err)
			}

			info, err := os.Stat(path)
			if err != nil {
				t.Fatalf("os.Stat(%q) error = %v", path, err)
			}
			if enforcePOSIXPerms {
				if gotPerm := info.Mode().Perm(); gotPerm != tc.wantPerm {
					t.Errorf("file mode = %#o, want %#o", gotPerm, tc.wantPerm)
				}
			}
		})
	}
}

func TestEnsureOwnerOnly_InvalidPaths_ReturnError(t *testing.T) {
	tmpDir := t.TempDir()
	regFile := filepath.Join(tmpDir, "file.txt")
	if err := os.WriteFile(regFile, []byte("x"), 0o600); err != nil {
		t.Fatalf("os.WriteFile(%q) error = %v", regFile, err)
	}
	subDir := filepath.Join(tmpDir, "subdir")
	if err := os.MkdirAll(subDir, 0o700); err != nil {
		t.Fatalf("os.MkdirAll(%q) error = %v", subDir, err)
	}

	for _, badDir := range []string{"", "   ", regFile} {
		if err := ensureOwnerOnlyDir(badDir); err == nil {
			t.Errorf("ensureOwnerOnlyDir(%q) error = nil, want non-nil", badDir)
		}
	}

	for _, badFile := range []string{"", "   ", filepath.Join(tmpDir, "missing.txt"), subDir} {
		if err := ensureOwnerOnlyFile(badFile); err == nil {
			t.Errorf("ensureOwnerOnlyFile(%q) error = nil, want non-nil", badFile)
		}
	}

	if err := ensureOwnerOnlyOpenFile(nil); err == nil {
		t.Errorf("ensureOwnerOnlyOpenFile(nil) error = nil, want non-nil")
	}
}

func TestWriteFileAtomic_TargetIsDirectory_ReturnsErrorWithoutTempLeak(t *testing.T) {
	parentDir := t.TempDir()
	targetDir := filepath.Join(parentDir, "existing-dir")
	if err := os.MkdirAll(targetDir, 0o700); err != nil {
		t.Fatalf("os.MkdirAll(%q) error = %v", targetDir, err)
	}
	sentinel := filepath.Join(targetDir, "keep.txt")
	if err := os.WriteFile(sentinel, []byte("keep"), 0o600); err != nil {
		t.Fatalf("os.WriteFile(%q) error = %v", sentinel, err)
	}

	if err := writeFileAtomic(targetDir, []byte("overwrite")); err == nil {
		t.Fatalf("writeFileAtomic(%q) error = nil, want error when target is a directory", targetDir)
	}

	info, err := os.Stat(targetDir)
	if err != nil || !info.IsDir() {
		t.Fatalf("targetDir %q was unexpectedly modified: info=%v, err=%v", targetDir, info, err)
	}
	if got, err := os.ReadFile(sentinel); err != nil || string(got) != "keep" {
		t.Fatalf("sentinel file altered: got=%q, err=%v", got, err)
	}
	assertNoTempFiles(t, parentDir)
}

func TestWriteFileAtomic_ReadOnlyDir_PreservesOriginalAndCleansUpTemp(t *testing.T) {
	requirePOSIXPerms(t)
	if os.Geteuid() == 0 {
		t.Skip("root user bypasses 0500 directory write restrictions")
	}

	dir := filepath.Join(t.TempDir(), "readonly")
	if err := os.MkdirAll(dir, DirPerm); err != nil {
		t.Fatalf("os.MkdirAll(%q) error = %v", dir, err)
	}
	target := filepath.Join(dir, "manifest.json")
	original := []byte("original-content")
	if err := os.WriteFile(target, original, FilePerm); err != nil {
		t.Fatalf("os.WriteFile(%q) error = %v", target, err)
	}
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatalf("os.Chmod(%q, 0500) error = %v", dir, err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, DirPerm) })

	if err := writeFileAtomic(target, []byte("new-content")); err == nil {
		t.Fatalf("writeFileAtomic(%q) in read-only dir error = nil, want error", target)
	}

	got, err := os.ReadFile(target)
	if err != nil {
		t.Fatalf("os.ReadFile(%q) error = %v", target, err)
	}
	if !bytes.Equal(got, original) {
		t.Errorf("original content = %q, want %q", got, original)
	}
	assertNoTempFiles(t, dir)
}

func TestWriteFileAtomic_InvalidPaths_ReturnsErrorWithoutStrayFiles(t *testing.T) {
	tmpDir := t.TempDir()
	regFile := filepath.Join(tmpDir, "regular-parent")
	if err := os.WriteFile(regFile, []byte("parent"), 0o600); err != nil {
		t.Fatalf("os.WriteFile(%q) error = %v", regFile, err)
	}

	cases := []struct {
		name string
		path string
	}{
		{name: "empty", path: ""},
		{name: "whitespace", path: "   \t "},
		{name: "trailing_forward_slash", path: filepath.Join(tmpDir, "dir") + "/"},
		{name: "trailing_os_separator", path: filepath.Join(tmpDir, "dir") + string(filepath.Separator)},
		{name: "dot", path: "."},
		{name: "dot_dot", path: ".."},
		{name: "parent_is_regular_file", path: filepath.Join(regFile, "child.json")},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := writeFileAtomic(tc.path, []byte("data")); err == nil {
				t.Fatalf("writeFileAtomic(%q) error = nil, want error", tc.path)
			}
		})
	}

	assertNoTempFiles(t, tmpDir)
}

func TestWriteFileAtomic_ConcurrentWrites_NoCorruptionOrTempLeak(t *testing.T) {
	t.Run("distinct_files", func(t *testing.T) {
		dir := t.TempDir()
		const workers = 8
		start := make(chan struct{})
		var wg sync.WaitGroup
		errs := make(chan error, workers)

		type entry struct {
			path    string
			payload []byte
		}
		entries := make([]entry, workers)
		for i := range workers {
			entries[i] = entry{
				path:    filepath.Join(dir, "worker-"+string(rune('a'+i))+".json"),
				payload: bytes.Repeat([]byte{byte('A' + i)}, 256),
			}
		}

		for i := range workers {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				errs <- writeFileAtomic(entries[idx].path, entries[idx].payload)
			}(i)
		}

		close(start)
		wg.Wait()
		close(errs)

		for err := range errs {
			if err != nil {
				t.Errorf("concurrent writeFileAtomic error = %v, want nil", err)
			}
		}

		for _, e := range entries {
			got, err := os.ReadFile(e.path)
			if err != nil {
				t.Fatalf("os.ReadFile(%q) error = %v", e.path, err)
			}
			if !bytes.Equal(got, e.payload) {
				t.Errorf("file %q payload corrupted: got %d bytes, want %d bytes", e.path, len(got), len(e.payload))
			}
			if enforcePOSIXPerms {
				info, err := os.Stat(e.path)
				if err != nil {
					t.Fatalf("os.Stat(%q) error = %v", e.path, err)
				}
				if gotPerm := info.Mode().Perm(); gotPerm != FilePerm {
					t.Errorf("file %q mode = %#o, want %#o", e.path, gotPerm, FilePerm)
				}
			}
		}
		assertNoTempFiles(t, dir)
	})

	t.Run("shared_target_on_unix", func(t *testing.T) {
		requirePOSIXPerms(t)

		dir := t.TempDir()
		target := filepath.Join(dir, "shared.json")
		const workers = 8
		payloads := make([][]byte, workers)
		for i := range workers {
			payloads[i] = bytes.Repeat([]byte{byte('0' + i)}, 256)
		}

		start := make(chan struct{})
		var wg sync.WaitGroup
		errs := make(chan error, workers)

		for i := range workers {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				errs <- writeFileAtomic(target, payloads[idx])
			}(i)
		}

		close(start)
		wg.Wait()
		close(errs)

		for err := range errs {
			if err != nil {
				t.Errorf("shared target writeFileAtomic error = %v, want nil", err)
			}
		}

		got, err := os.ReadFile(target)
		if err != nil {
			t.Fatalf("os.ReadFile(%q) error = %v", target, err)
		}
		matched := false
		for _, p := range payloads {
			if bytes.Equal(got, p) {
				matched = true
				break
			}
		}
		if !matched {
			t.Errorf("shared target content (%d bytes) did not match any complete worker payload", len(got))
		}
		if enforcePOSIXPerms {
			info, err := os.Stat(target)
			if err != nil {
				t.Fatalf("os.Stat(%q) error = %v", target, err)
			}
			if gotPerm := info.Mode().Perm(); gotPerm != FilePerm {
				t.Errorf("shared target mode = %#o, want %#o", gotPerm, FilePerm)
			}
		}
		assertNoTempFiles(t, dir)
	})
}
