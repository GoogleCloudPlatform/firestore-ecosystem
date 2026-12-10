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

package migration

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
)

func TestDLQClassify_NormalizeCategory(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want string
	}{
		{name: "empty", raw: "", want: DLQCategoryUnknown},
		{name: "whitespace", raw: "  \t\n ", want: DLQCategoryUnknown},
		{name: "transient lowercase", raw: "transient", want: DLQCategoryTransient},
		{name: "transient uppercase", raw: "TRANSIENT", want: DLQCategoryTransient},
		{name: "permanent padded mixed case", raw: " Permanent ", want: DLQCategoryPermanent},
		{name: "unknown explicit", raw: "unknown", want: DLQCategoryUnknown},
		{name: "unrecognized", raw: "fatal", want: DLQCategoryUnknown},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := NormalizeDLQErrorCategory(tc.raw); got != tc.want {
				t.Errorf("NormalizeDLQErrorCategory(%q) = %q, want %q", tc.raw, got, tc.want)
			}
		})
	}
}

func TestDLQClassify_ErrorClasses(t *testing.T) {
	cases := []struct {
		name         string
		err          error
		wantCategory string
		wantType     string
		wantHintSub  string
	}{
		{
			name:         "nil error",
			err:          nil,
			wantCategory: DLQCategoryUnknown,
			wantType:     DLQErrorTypeOther,
			wantHintSub:  "-mode=retry-dlq",
		},
		{
			name:         "transform stringify long field name",
			err:          errors.New("failed to stringify object with long field name: json: unsupported value: NaN"),
			wantCategory: DLQCategoryPermanent,
			wantType:     DLQErrorTypeTransform,
			wantHintSub:  ">1000-byte",
		},
		{
			name:         "transform unmarshal raw bson",
			err:          errors.New("failed to unmarshal raw BSON for transformation: invalid document length"),
			wantCategory: DLQCategoryPermanent,
			wantType:     DLQErrorTypeTransform,
			wantHintSub:  "raw BSON",
		},
		{
			name:         "missing _id",
			err:          errors.New("missing _id"),
			wantCategory: DLQCategoryPermanent,
			wantType:     DLQErrorTypeInvalidID,
			wantHintSub:  "Missing required _id",
		},
		{
			name:         "missing _id in upsert mode",
			err:          errors.New("document at index 3 is missing _id in upsert mode"),
			wantCategory: DLQCategoryPermanent,
			wantType:     DLQErrorTypeInvalidID,
			wantHintSub:  "Missing required _id",
		},
		{
			name:         "oversized _id >1500 bytes",
			err:          errors.New("The document ID is larger than 1500 bytes"),
			wantCategory: DLQCategoryPermanent,
			wantType:     DLQErrorTypeInvalidID,
			wantHintSub:  "1500-byte",
		},
		{
			name:         "unsupported _id type",
			err:          errors.New("Document IDs of type BSON timestamp are not supported"),
			wantCategory: DLQCategoryPermanent,
			wantType:     DLQErrorTypeInvalidID,
			wantHintSub:  "retryConfig.convertInvalidIds",
		},
		{
			name:         "reserved _id",
			err:          errors.New(`The key path element name "__reserved__" is reserved.`),
			wantCategory: DLQCategoryPermanent,
			wantType:     DLQErrorTypeInvalidID,
			wantHintSub:  "retryConfig.convertInvalidIds",
		},
		{
			name:         "empty field name explicit",
			err:          errors.New("empty field name is not allowed"),
			wantCategory: DLQCategoryPermanent,
			wantType:     DLQErrorTypeValidation,
			wantHintSub:  "dropEmptyFieldNames",
		},
		{
			name:         "empty property name quoted",
			err:          errors.New(`Property name "" is invalid in Firestore`),
			wantCategory: DLQCategoryPermanent,
			wantType:     DLQErrorTypeValidation,
			wantHintSub:  "dropEmptyFieldNames",
		},
		{
			name:         "empty field path quoted",
			err:          errors.New(`Invalid field path ""`),
			wantCategory: DLQCategoryPermanent,
			wantType:     DLQErrorTypeValidation,
			wantHintSub:  "dropEmptyFieldNames",
		},
		{
			name:         "long field name longer than",
			err:          errors.New("field name is longer than 1500 bytes"),
			wantCategory: DLQCategoryPermanent,
			wantType:     DLQErrorTypeValidation,
			wantHintSub:  "convertLongFieldNamesInNestedDocs",
		},
		{
			name:         "long property name larger than",
			err:          errors.New("The property name is larger than the maximum allowed 1500 bytes"),
			wantCategory: DLQCategoryPermanent,
			wantType:     DLQErrorTypeValidation,
			wantHintSub:  "convertLongFieldNamesInNestedDocs",
		},
		{
			name:         "long field name containing unrelated empty quotes",
			err:          errors.New(`field name "very_long_key" at prefix "" is longer than 1500 bytes`),
			wantCategory: DLQCategoryPermanent,
			wantType:     DLQErrorTypeValidation,
			wantHintSub:  "convertLongFieldNamesInNestedDocs",
		},
		{
			name:         "nesting depth >20",
			err:          errors.New("Document exceeds maximum allowed depth of 20"),
			wantCategory: DLQCategoryPermanent,
			wantType:     DLQErrorTypeValidation,
			wantHintSub:  "20 levels",
		},
		{
			name:         "document size >1 MiB",
			err:          errors.New("Document exceeds maximum size of 1048576 bytes"),
			wantCategory: DLQCategoryPermanent,
			wantType:     DLQErrorTypeValidation,
			wantHintSub:  "1 MiB",
		},
		{
			name:         "bson object too large",
			err:          errors.New("(BSONObjectTooLarge) document is too large"),
			wantCategory: DLQCategoryPermanent,
			wantType:     DLQErrorTypeValidation,
			wantHintSub:  "1,048,576-byte",
		},
		{
			name:         "generic INVALID_ARGUMENT",
			err:          errors.New("rpc error: code = INVALID_ARGUMENT desc = invalid utf-8 sequence"),
			wantCategory: DLQCategoryPermanent,
			wantType:     DLQErrorTypeValidation,
			wantHintSub:  "INVALID_ARGUMENT",
		},
		{
			name:         "BadValue validation",
			err:          errors.New("(BadValue) nested arrays are not supported"),
			wantCategory: DLQCategoryPermanent,
			wantType:     DLQErrorTypeValidation,
			wantHintSub:  "INVALID_ARGUMENT",
		},
		{
			name:         "connection unavailable",
			err:          errors.New("rpc error: code = Unavailable desc = upstream reset"),
			wantCategory: DLQCategoryTransient,
			wantType:     DLQErrorTypeConnection,
			wantHintSub:  "re-run -mode=retry-dlq.",
		},
		{
			name:         "connection deadline exceeded",
			err:          fmt.Errorf("bulk insert: %w", context.DeadlineExceeded),
			wantCategory: DLQCategoryTransient,
			wantType:     DLQErrorTypeConnection,
			wantHintSub:  "re-run -mode=retry-dlq.",
		},
		{
			name:         "contention write conflict",
			err:          errors.New("Too much contention on these documents. Please try again."),
			wantCategory: DLQCategoryTransient,
			wantType:     DLQErrorTypeContention,
			wantHintSub:  "re-run -mode=retry-dlq.",
		},
		{
			name:         "throttling RESOURCE_EXHAUSTED",
			err:          errors.New("rpc error: code = RESOURCE_EXHAUSTED desc = write quota exceeded"),
			wantCategory: DLQCategoryTransient,
			wantType:     DLQErrorTypeContention,
			wantHintSub:  "(RESOURCE_EXHAUSTED); re-run -mode=retry-dlq.",
		},
		{
			name:         "unknown unclassified",
			err:          errors.New("unexpected internal invariant failure"),
			wantCategory: DLQCategoryUnknown,
			wantType:     DLQErrorTypeOther,
			wantHintSub:  "Unclassified",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ClassifyDLQError(tc.err)
			if got.Category != tc.wantCategory {
				t.Errorf("Category = %q, want %q", got.Category, tc.wantCategory)
			}
			if got.Type != tc.wantType {
				t.Errorf("Type = %q, want %q", got.Type, tc.wantType)
			}
			if !strings.Contains(got.Message, tc.wantHintSub) {
				t.Errorf("Message = %q, want substring %q", got.Message, tc.wantHintSub)
			}
			if strings.Contains(got.Message, "-dlq-error-category") {
				t.Errorf("Message = %q, must not reference nonexistent -dlq-error-category flag", got.Message)
			}
		})
	}
}

func TestDLQClassify_PermanentWinsOverTransientSubstrings(t *testing.T) {
	cases := []struct {
		name     string
		err      error
		wantType string
	}{
		{
			name:     "INVALID_ARGUMENT mentioning typeOfEvent field (contains eof)",
			err:      errors.New(`INVALID_ARGUMENT: field path "events.typeOfEvent" is invalid`),
			wantType: DLQErrorTypeValidation,
		},
		{
			name:     "INVALID_ARGUMENT mentioning unavailable_at field (contains unavailable)",
			err:      errors.New(`(BadValue) property name "unavailable_at" exceeds maximum length`),
			wantType: DLQErrorTypeValidation,
		},
		{
			name:     "transform BSON unmarshal wrapping io.ErrUnexpectedEOF",
			err:      fmt.Errorf("failed to unmarshal raw BSON for transformation: %w", io.ErrUnexpectedEOF),
			wantType: DLQErrorTypeTransform,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ClassifyDLQError(tc.err)
			if got.Category != DLQCategoryPermanent {
				t.Errorf("Category = %q, want %q", got.Category, DLQCategoryPermanent)
			}
			if got.Type != tc.wantType {
				t.Errorf("Type = %q, want %q", got.Type, tc.wantType)
			}
		})
	}
}

func TestDLQClassify_ZeroCredentialAndPayloadLeakage(t *testing.T) {
	secrets := []string{
		"mongodb+srv://admin:s3cr3tP@ss@cluster0.example.net/prod",
		"Bearer fake-test-oauth-token-12345",
		"customer-ssn-123-45-6789",
	}
	templates := []string{
		"failed to stringify object with long field name: %s",
		"failed to unmarshal raw BSON for transformation: %s",
		"missing _id in payload %s",
		"The document ID is larger than 1500 bytes: %s",
		"Document IDs of type timestamp are not supported: %s",
		`empty field name in doc %s`,
		`field name is longer than 1500 bytes: %s`,
		"maximum allowed depth of 20 exceeded at %s",
		"document exceeds maximum size 1048576: %s",
		"INVALID_ARGUMENT: %s",
		"Unavailable connecting to %s",
		"Too much contention on %s",
		"RESOURCE_EXHAUSTED for %s",
		"unclassified error: %s",
	}

	for _, tmpl := range templates {
		for _, secret := range secrets {
			info := ClassifyDLQError(fmt.Errorf(tmpl, secret))
			if strings.Contains(info.Message, secret) ||
				strings.Contains(info.Message, "s3cr3tP@ss") ||
				strings.Contains(info.Message, "fake-test-oauth-token-12345") ||
				strings.Contains(info.Message, "123-45-6789") {
				t.Fatalf("ClassifyDLQError leaked secret/payload into Message %q for template %q", info.Message, tmpl)
			}
		}
	}
}
