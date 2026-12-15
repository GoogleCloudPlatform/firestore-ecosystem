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
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"time"
)

// GenerateVerifyRunID returns a collision-free verification run identifier
// formatted as "verify-YYYYMMDD-HHMMSS-<8 lowercase hex chars>" using UTC time
// and cryptographically random bytes.
func GenerateVerifyRunID() (string, error) {
	return generateVerifyRunID(time.Now().UTC(), rand.Reader)
}

func generateVerifyRunID(now time.Time, rng io.Reader) (string, error) {
	var suffix [4]byte
	if _, err := io.ReadFull(rng, suffix[:]); err != nil {
		return "", fmt.Errorf("failed to generate verify run ID: %w", err)
	}
	return fmt.Sprintf("verify-%s-%s", now.UTC().Format("20060102-150405"), hex.EncodeToString(suffix[:])), nil
}
