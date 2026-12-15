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
	"sync"
	"testing"
)

func TestWriteFileAtomic_CreatesNestedDirAndOwnerOnlyFile(t *testing.T) {
	baseDir := t.TempDir()
	nestedDir := filepath.Join(baseDir, "nested", "state")
	target := filepath.Join(nestedDir, "manifest.json")
	payload := []byte(`{"epoch":1}`)

	if err := writeFileAtomic(target, payload); err != nil {
		t.Fatalf("writeFileAtomic(%q) error = %v, want nil", target, err)
	}

	got := mustReadFile(t, target)
	if !bytes.Equal(got, payload) {
		t.Errorf("file content = %q, want %q", got, payload)
	}

	assertPOSIXPerm(t, filepath.Join(baseDir, "nested"), DirPerm)
	assertPOSIXPerm(t, nestedDir, DirPerm)
	assertPOSIXPerm(t, target, FilePerm)

	assertNoTempFiles(t, nestedDir)
}

func TestWriteFileAtomic_OverwritesAndTruncatesEmptyPayload(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	mustMkdirAll(t, dir, 0o755)
	if enforcePOSIXPerms {
		mustChmod(t, 0o755, dir)
	}

	target := filepath.Join(dir, "checkpoint.json")
	mustWriteFile(t, target, []byte("stale-longer-payload"), 0o644)
	if enforcePOSIXPerms {
		mustChmod(t, 0o644, target)
	}

	updated := []byte("fresh")
	if err := writeFileAtomic(target, updated); err != nil {
		t.Fatalf("writeFileAtomic(%q, updated) error = %v, want nil", target, err)
	}

	got := mustReadFile(t, target)
	if !bytes.Equal(got, updated) {
		t.Errorf("overwritten content = %q, want %q", got, updated)
	}
	assertPOSIXPerm(t, dir, DirPerm)
	assertPOSIXPerm(t, target, FilePerm)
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
		gotEmpty := mustReadFile(t, target)
		if len(gotEmpty) != 0 {
			t.Errorf("%s: file length = %d, want 0", emptyCase.name, len(gotEmpty))
		}
		assertPOSIXPerm(t, target, FilePerm)
		assertNoTempFiles(t, dir)
	}
}

func TestEnsureOwnerOnlyDir_TightensWithoutEscalatingOrMutatingParent(t *testing.T) {
	requirePOSIXPerms(t)

	t.Run("tightens_child_and_preserves_parent", func(t *testing.T) {
		parent := filepath.Join(t.TempDir(), "parent")
		child := filepath.Join(parent, "state")
		mustMkdirAll(t, child, 0o755)
		mustChmod(t, 0o755, parent, child)

		if err := ensureOwnerOnlyDir(child); err != nil {
			t.Fatalf("ensureOwnerOnlyDir(%q) error = %v, want nil", child, err)
		}

		assertPOSIXPerm(t, child, DirPerm)
		assertPOSIXPerm(t, parent, 0o755)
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
				mustMkdirAll(t, dir, 0o700)
				mustChmod(t, tc.initial, dir)
				t.Cleanup(func() { _ = os.Chmod(dir, DirPerm) })

				if err := ensureOwnerOnlyDir(dir); err != nil {
					t.Fatalf("ensureOwnerOnlyDir(%q) error = %v, want nil", dir, err)
				}

				assertPOSIXPerm(t, dir, tc.wantPerm)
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
			mustWriteFile(t, path, []byte("data"), 0o600)
			mustChmod(t, tc.initial, path)

			if err := ensureOwnerOnlyFile(path); err != nil {
				t.Fatalf("ensureOwnerOnlyFile(%q) error = %v, want nil", path, err)
			}

			assertPOSIXPerm(t, path, tc.wantPerm)
		})
	}
}

func TestEnsureOwnerOnly_InvalidPaths_ReturnError(t *testing.T) {
	tmpDir := t.TempDir()
	regFile := filepath.Join(tmpDir, "file.txt")
	mustWriteFile(t, regFile, []byte("x"), 0o600)
	subDir := filepath.Join(tmpDir, "subdir")
	mustMkdirAll(t, subDir, 0o700)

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
	mustMkdirAll(t, targetDir, 0o700)
	sentinel := filepath.Join(targetDir, "keep.txt")
	mustWriteFile(t, sentinel, []byte("keep"), 0o600)

	if err := writeFileAtomic(targetDir, []byte("overwrite")); err == nil {
		t.Fatalf("writeFileAtomic(%q) error = nil, want error when target is a directory", targetDir)
	}

	info, err := os.Stat(targetDir)
	if err != nil || !info.IsDir() {
		t.Fatalf("targetDir %q was unexpectedly modified: info=%v, err=%v", targetDir, info, err)
	}
	if got := string(mustReadFile(t, sentinel)); got != "keep" {
		t.Fatalf("sentinel file altered: got=%q, want %q", got, "keep")
	}
	assertNoTempFiles(t, parentDir)
}

func TestWriteFileAtomic_ReadOnlyDir_PreservesOriginalAndCleansUpTemp(t *testing.T) {
	requirePOSIXPerms(t)
	if os.Geteuid() == 0 {
		t.Skip("root user bypasses 0500 directory write restrictions")
	}

	dir := filepath.Join(t.TempDir(), "readonly")
	mustMkdirAll(t, dir, DirPerm)
	target := filepath.Join(dir, "manifest.json")
	original := []byte("original-content")
	mustWriteFile(t, target, original, FilePerm)
	mustChmod(t, 0o500, dir)
	t.Cleanup(func() { _ = os.Chmod(dir, DirPerm) })

	if err := writeFileAtomic(target, []byte("new-content")); err == nil {
		t.Fatalf("writeFileAtomic(%q) in read-only dir error = nil, want error", target)
	}

	got := mustReadFile(t, target)
	if !bytes.Equal(got, original) {
		t.Errorf("original content = %q, want %q", got, original)
	}
	assertNoTempFiles(t, dir)
}

func TestWriteFileAtomic_InvalidPaths_ReturnsErrorWithoutStrayFiles(t *testing.T) {
	tmpDir := t.TempDir()
	regFile := filepath.Join(tmpDir, "regular-parent")
	mustWriteFile(t, regFile, []byte("parent"), 0o600)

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
			got := mustReadFile(t, e.path)
			if !bytes.Equal(got, e.payload) {
				t.Errorf("file %q payload corrupted: got %d bytes, want %d bytes", e.path, len(got), len(e.payload))
			}
			assertPOSIXPerm(t, e.path, FilePerm)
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

		got := mustReadFile(t, target)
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
		assertPOSIXPerm(t, target, FilePerm)
		assertNoTempFiles(t, dir)
	})
}
