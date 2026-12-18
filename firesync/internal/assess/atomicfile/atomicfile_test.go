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

package atomicfile

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestWriteReplaceAndWriteExclusive(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	nested := filepath.Join(dir, "sub", "file.json")

	// WriteExclusive creates nested parent dirs and writes with 0600 permissions.
	if err := WriteExclusive(nested, []byte("first\n"), 0o600); err != nil {
		t.Fatalf("WriteExclusive(new): %v", err)
	}
	info, err := os.Stat(nested)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
		t.Errorf("perm = %o, want 0600", info.Mode().Perm())
	}

	// Second WriteExclusive must fail with os.ErrExist without clobbering content.
	if err := WriteExclusive(nested, []byte("second\n"), 0o600); !errors.Is(err, os.ErrExist) {
		t.Fatalf("WriteExclusive(existing) err = %v, want os.ErrExist", err)
	}
	got, err := os.ReadFile(nested)
	if err != nil || string(got) != "first\n" {
		t.Fatalf("content after refused WriteExclusive = %q (err=%v), want first\\n", got, err)
	}

	// WriteReplace atomically replaces existing content.
	if err := WriteReplace(nested, []byte("replaced\n"), 0o600); err != nil {
		t.Fatalf("WriteReplace: %v", err)
	}
	got, err = os.ReadFile(nested)
	if err != nil || string(got) != "replaced\n" {
		t.Fatalf("content after WriteReplace = %q (err=%v), want replaced\\n", got, err)
	}
}
