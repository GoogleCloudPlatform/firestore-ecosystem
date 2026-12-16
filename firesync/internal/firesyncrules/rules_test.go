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

package firesyncrules

import "testing"

func TestParseMongoVersionStringAndCDCFloors(t *testing.T) {
	t.Parallel()

	parseCases := []struct {
		raw     string
		want    MongoVersion
		wantErr bool
	}{
		{raw: "7.0.14", want: MongoVersion{Major: 7, Minor: 0, Patch: 14}},
		{raw: "4.4.2-rc0", want: MongoVersion{Major: 4, Minor: 4, Patch: 2}},
		{raw: "6.0.15+ent", want: MongoVersion{Major: 6, Minor: 0, Patch: 15}},
		{raw: "8.0", want: MongoVersion{Major: 8, Minor: 0, Patch: 0}},
		{raw: "", wantErr: true},
		{raw: "   ", wantErr: true},
		{raw: "invalid", wantErr: true},
		{raw: "7.x.1", wantErr: true},
		{raw: "7.0.x", wantErr: true},
	}
	for _, tc := range parseCases {
		got, err := ParseMongoVersionString(tc.raw)
		if tc.wantErr {
			if err == nil {
				t.Errorf("ParseMongoVersionString(%q) = %v, want error", tc.raw, got)
			}
			continue
		}
		if err != nil {
			t.Errorf("ParseMongoVersionString(%q) unexpected error: %v", tc.raw, err)
			continue
		}
		if got != tc.want {
			t.Errorf("ParseMongoVersionString(%q) = %v, want %v", tc.raw, got, tc.want)
		}
	}

	cdcCases := []struct {
		ver  MongoVersion
		want bool
	}{
		{MongoVersion{3, 6, 23}, false},
		{MongoVersion{4, 0, 20}, false},
		{MongoVersion{4, 0, 21}, true},
		{MongoVersion{4, 1, 0}, false},
		{MongoVersion{4, 2, 9}, false},
		{MongoVersion{4, 2, 10}, true},
		{MongoVersion{4, 3, 5}, false},
		{MongoVersion{4, 4, 1}, false},
		{MongoVersion{4, 4, 2}, true},
		{MongoVersion{5, 0, 0}, true},
		{MongoVersion{8, 0, 4}, true},
		{MongoVersion{9, 0, 0}, true},
	}
	for _, tc := range cdcCases {
		if got := IsSupportedCDCVersion(tc.ver); got != tc.want {
			t.Errorf("IsSupportedCDCVersion(%s) = %v, want %v", tc.ver, got, tc.want)
		}
	}

	if NormalizeFullDocumentMode("") != "updatelookup" || NormalizeFullDocumentMode(" Required ") != "required" {
		t.Errorf("NormalizeFullDocumentMode returned unexpected values")
	}
	if !RequiresMongo6ForFullDocumentMode("required") || !RequiresMongo6ForFullDocumentMode("whenavailable") || RequiresMongo6ForFullDocumentMode("updatelookup") {
		t.Errorf("RequiresMongo6ForFullDocumentMode returned unexpected values")
	}
	if IsAboveVerifiedMongoVersion(MongoVersion{8, 0, 9}) || !IsAboveVerifiedMongoVersion(MongoVersion{9, 0, 0}) {
		t.Errorf("IsAboveVerifiedMongoVersion returned unexpected values")
	}
}

func TestReservedFieldAndCompositeIDStringRules(t *testing.T) {
	t.Parallel()

	reservedFields := []string{"__fs_meta__", "__a:foo__", "__abc:bar__", "__esc1__", "__esc__"}
	for _, f := range reservedFields {
		if !IsReservedFirestoreFieldName(f) {
			t.Errorf("IsReservedFirestoreFieldName(%q) = false, want true", f)
		}
	}
	allowedFields := []string{"normal", "__v__", "__abcd:too_long__", "__", "____", "__id__"}
	for _, f := range allowedFields {
		if IsReservedFirestoreFieldName(f) {
			t.Errorf("IsReservedFirestoreFieldName(%q) = true, want false", f)
		}
	}

	reservedStrings := []string{"__foo__", "__r:fs_x__", "__r:ab:c__"}
	for _, s := range reservedStrings {
		if !IsReservedCompositeStringValue(s) {
			t.Errorf("IsReservedCompositeStringValue(%q) = false, want true", s)
		}
	}
	allowedStrings := []string{"plain", "__empty__", "__r:normal__", "__r:abcd:ok__", "____"}
	for _, s := range allowedStrings {
		if IsReservedCompositeStringValue(s) {
			t.Errorf("IsReservedCompositeStringValue(%q) = true, want false", s)
		}
	}

	validIDKeys := []string{"", "org", "__esc__", "__esc1__", "__v__", "____"}
	for _, k := range validIDKeys {
		if !IsValidCompositeIDKey(k) {
			t.Errorf("IsValidCompositeIDKey(%q) = false, want true", k)
		}
	}
	invalidIDKeys := []string{"_id", "$ref", "$bad", "__fs_meta__", "__a:foo__", "__abc:bar__"}
	for _, k := range invalidIDKeys {
		if IsValidCompositeIDKey(k) {
			t.Errorf("IsValidCompositeIDKey(%q) = true, want false", k)
		}
	}
}
