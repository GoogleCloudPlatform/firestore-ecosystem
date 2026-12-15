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
	"regexp"
	"testing"
	"time"
)

type failingReader struct {
	err error
}

func (f failingReader) Read(_ []byte) (int, error) {
	return 0, f.err
}

func TestGenerateVerifyRunID(t *testing.T) {
	pattern := regexp.MustCompile(`^verify-\d{8}-\d{6}-[0-9a-f]{8}$`)

	seen := make(map[string]struct{}, 64)
	for i := 0; i < 64; i++ {
		id, err := GenerateVerifyRunID()
		if err != nil {
			t.Fatalf("GenerateVerifyRunID() unexpected error: %v", err)
		}
		if !pattern.MatchString(id) {
			t.Fatalf("GenerateVerifyRunID() = %q, want match for %s", id, pattern)
		}
		if _, dup := seen[id]; dup {
			t.Fatalf("GenerateVerifyRunID() produced duplicate ID %q", id)
		}
		seen[id] = struct{}{}
	}
}

func TestGenerateVerifyRunID_DeterministicAndError(t *testing.T) {
	ts := time.Date(2026, 12, 15, 17, 51, 31, 0, time.UTC)
	id, err := generateVerifyRunID(ts, bytes.NewReader([]byte{0xde, 0xad, 0xbe, 0xef}))
	if err != nil {
		t.Fatalf("generateVerifyRunID() unexpected error: %v", err)
	}
	want := "verify-20261215-175131-deadbeef"
	if id != want {
		t.Fatalf("generateVerifyRunID() = %q, want %q", id, want)
	}

	wantErr := errors.New("entropy unavailable")
	if _, err := generateVerifyRunID(ts, failingReader{err: wantErr}); !errors.Is(err, wantErr) {
		t.Fatalf("generateVerifyRunID() error = %v, want %v", err, wantErr)
	}
}
