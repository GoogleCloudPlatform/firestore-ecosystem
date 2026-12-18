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

package simulate

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"testing"
	"time"
)

// TestCharacterization_SyntheticCaptureGoldenDigest locks the exact serialized JSON of
// BuildSyntheticCapture (with normalized timestamps) so refactors cannot subtly alter the
// synthetic capture contract.
func TestCharacterization_SyntheticCaptureGoldenDigest(t *testing.T) {
	t.Parallel()

	normalize := func(hours float64) ([]byte, int, int, int) {
		cap := BuildSyntheticCapture("1.0.0", hours)
		anchor := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
		base := cap.Snapshots[0].Timestamp
		cap.GeneratedAt = anchor
		for i := range cap.Snapshots {
			cap.Snapshots[i].Timestamp = anchor.Add(cap.Snapshots[i].Timestamp.Sub(base))
		}
		for i := range cap.ChangeStreamBursts {
			cap.ChangeStreamBursts[i].StartedAt = anchor.Add(cap.ChangeStreamBursts[i].StartedAt.Sub(base))
		}
		raw, err := json.Marshal(cap)
		if err != nil {
			t.Fatalf("json.Marshal: %v", err)
		}
		return raw, len(cap.Collections), len(cap.Snapshots), len(cap.ChangeStreamBursts)
	}

	raw, colls, snaps, bursts := normalize(24)
	sum := sha256.Sum256(raw)
	gotDigest := hex.EncodeToString(sum[:])

	const wantDigest = "a5da2114a1f3b3bdc4184056ed2fa2f07b4024496f95d89b2af81a0c1a35d403"
	if colls != 3 || snaps != 4 || bursts != 1 {
		t.Fatalf("unexpected synthetic shape: colls=%d snaps=%d bursts=%d", colls, snaps, bursts)
	}
	if gotDigest != wantDigest {
		t.Fatalf("synthetic capture golden SHA-256 = %s, want %s", gotDigest, wantDigest)
	}
}
