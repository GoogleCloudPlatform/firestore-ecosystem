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
	"strings"
	"testing"
)

func TestNewUUIDv4_GeneratesCanonicalUniqueRFC9562UUIDs(t *testing.T) {
	const count = 128
	seen := make(map[string]struct{}, count)

	for i := 0; i < count; i++ {
		id, err := NewUUIDv4()
		if err != nil {
			t.Fatalf("NewUUIDv4() #%d error = %v, want nil", i, err)
		}
		if err := ValidateUUID(id); err != nil {
			t.Fatalf("ValidateUUID(%q) error = %v, want nil", id, err)
		}
		if !IsValidUUID(id) {
			t.Fatalf("IsValidUUID(%q) = false, want true", id)
		}
		if id != strings.ToLower(id) {
			t.Errorf("NewUUIDv4() = %q, want canonical lowercase", id)
		}
		// RFC 9562 v4: version nibble at index 14 must be '4'.
		if id[14] != '4' {
			t.Errorf("NewUUIDv4() = %q, version nibble = %q, want '4'", id, id[14])
		}
		// RFC 9562 variant 10xx: nibble at index 19 must be one of '8', '9', 'a', 'b'.
		if !strings.ContainsRune("89ab", rune(id[19])) {
			t.Errorf("NewUUIDv4() = %q, variant nibble = %q, want one of 8/9/a/b", id, id[19])
		}
		if _, dup := seen[id]; dup {
			t.Fatalf("NewUUIDv4() generated duplicate UUID %q", id)
		}
		seen[id] = struct{}{}
	}
}

func TestValidateUUID_AcceptsCanonicalLowercaseNonNilUUIDs(t *testing.T) {
	cases := []struct {
		name string
		id   string
	}{
		{name: "v4_sample", id: "550e8400-e29b-41d4-a716-446655440000"},
		{name: "all_f_hex", id: "ffffffff-ffff-ffff-ffff-ffffffffffff"},
		{name: "single_nonzero_digit", id: "00000000-0000-0000-0000-000000000001"},
		{name: "test_helper_uuid", id: testJobUUID(0)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateUUID(tc.id); err != nil {
				t.Errorf("ValidateUUID(%q) error = %v, want nil", tc.id, err)
			}
			if !IsValidUUID(tc.id) {
				t.Errorf("IsValidUUID(%q) = false, want true", tc.id)
			}
		})
	}
}

func TestValidateUUID_RejectsInvalidInputs(t *testing.T) {
	cases := []struct {
		name string
		id   string
	}{
		{name: "empty", id: ""},
		{name: "nil_uuid", id: "00000000-0000-0000-0000-000000000000"},
		{name: "uppercase_hex", id: "550E8400-e29b-41d4-a716-446655440000"},
		{name: "leading_space", id: " 550e8400-e29b-41d4-a716-446655440000"},
		{name: "trailing_space", id: "550e8400-e29b-41d4-a716-446655440000 "},
		{name: "embedded_space", id: "550e8400-e29b-41d4-a716-44665544000 "},
		{name: "missing_hyphens", id: "550e8400e29b41d4a716446655440000"},
		{name: "missing_hyphen_at_offset_8", id: "550e84000e29b-41d4-a716-446655440000"},
		{name: "wrong_hyphen_offset", id: "550e840-0e29b-41d4-a716-446655440000"},
		{name: "non_hex_character", id: "550e8400-e29b-41d4-a716-44665544000g"},
		{name: "path_traversal", id: "../pair0"},
		{name: "too_short", id: "550e8400-e29b-41d4-a716-44665544000"},
		{name: "too_long", id: "550e8400-e29b-41d4-a716-4466554400000"},
		{name: "urn_prefix", id: "urn:uuid:550e8400-e29b-41d4-a716-446655440000"},
		{name: "braced", id: "{550e8400-e29b-41d4-a716-446655440000}"},
		{name: "unhyphenated_32_hex", id: "550e8400e29b41d4a716446655440000"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateUUID(tc.id); err == nil {
				t.Errorf("ValidateUUID(%q) error = nil, want non-nil error", tc.id)
			}
			if IsValidUUID(tc.id) {
				t.Errorf("IsValidUUID(%q) = true, want false", tc.id)
			}
		})
	}
}
