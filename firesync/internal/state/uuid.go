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
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
)

const nilUUID = "00000000-0000-0000-0000-000000000000"

// NewUUIDv4 generates a random RFC 9562 UUID v4 formatted as a canonical
// 36-character lowercase hyphenated hex string.
func NewUUIDv4() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate uuid v4: %w", err)
	}
	// RFC 9562 Section 5.4: set version 4 (0100) and variant (10xx).
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80

	var buf [36]byte
	hex.Encode(buf[0:8], b[0:4])
	buf[8] = '-'
	hex.Encode(buf[9:13], b[4:6])
	buf[13] = '-'
	hex.Encode(buf[14:18], b[6:8])
	buf[18] = '-'
	hex.Encode(buf[19:23], b[8:10])
	buf[23] = '-'
	hex.Encode(buf[24:36], b[10:16])
	return string(buf[:]), nil
}

// ValidateUUID validates that id is a canonical 36-character lowercase
// non-nil UUID (xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx).
func ValidateUUID(id string) error {
	if len(id) != 36 {
		return errors.New("invalid job UUID: must be a 36-character canonical lowercase UUID")
	}
	for i := 0; i < 36; i++ {
		c := id[i]
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if c != '-' {
				return errors.New("invalid job UUID: missing canonical hyphen separator")
			}
			continue
		}
		if !isLowerHexDigit(c) {
			return errors.New("invalid job UUID: must contain only lowercase hexadecimal digits")
		}
	}
	if id == nilUUID {
		return errors.New("invalid job UUID: nil UUID is not allowed")
	}
	return nil
}

// IsValidUUID reports whether id satisfies ValidateUUID.
func IsValidUUID(id string) bool {
	return ValidateUUID(id) == nil
}

func isLowerHexDigit(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')
}
