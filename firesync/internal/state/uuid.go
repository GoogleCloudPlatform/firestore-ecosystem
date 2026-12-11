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
	"errors"
	"fmt"

	"github.com/google/uuid"
)

// NewUUIDv4 generates a random RFC 9562 UUID v4 formatted as a canonical
// 36-character lowercase hyphenated hex string.
func NewUUIDv4() (string, error) {
	id, err := uuid.NewRandom()
	if err != nil {
		return "", fmt.Errorf("generate uuid v4: %w", err)
	}
	return id.String(), nil
}

// ValidateUUID validates that id is a canonical 36-character lowercase
// non-nil UUID (xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx).
func ValidateUUID(id string) error {
	if len(id) != 36 {
		return errors.New("invalid job UUID: must be a 36-character canonical lowercase UUID")
	}
	parsed, err := uuid.Parse(id)
	if err != nil {
		return fmt.Errorf("invalid job UUID: %w", err)
	}
	if parsed == uuid.Nil {
		return errors.New("invalid job UUID: nil UUID is not allowed")
	}
	if parsed.String() != id {
		return errors.New("invalid job UUID: must be a canonical lowercase hyphenated UUID")
	}
	return nil
}

// IsValidUUID reports whether id satisfies ValidateUUID.
func IsValidUUID(id string) bool {
	return ValidateUUID(id) == nil
}
