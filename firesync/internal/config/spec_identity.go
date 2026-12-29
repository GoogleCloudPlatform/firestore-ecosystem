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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
)

// SyncSpecIdentity captures the immutable migration scope of a SyncSpec across
// restarts, excluding runtime paths such as stateDir and connectionStringFile.
// Equivalent scopes (reordered or duplicate includes, omitted vs. empty
// collections, or no-op renames) share the same canonical identity.
//
// Its serialized JSON layout determines persisted fingerprints and must remain
// backwards-compatible across versions.
type SyncSpecIdentity struct {
	SourceDatabase string            `json:"sourceDatabase"`
	TargetDatabase string            `json:"targetDatabase"`
	Include        []string          `json:"include,omitempty"`
	Rename         map[string]string `json:"rename,omitempty"`
}

// Identity returns the canonical SyncSpecIdentity for s.
func (s SyncSpec) Identity() SyncSpecIdentity {
	return SyncSpecIdentity{
		SourceDatabase: s.Source.Database,
		TargetDatabase: s.Target.Database,
		Include:        s.Collections.Include,
		Rename:         s.Collections.Rename,
	}.canonicalize()
}

// Equal reports whether id and b represent the same canonical sync scope.
func (id SyncSpecIdentity) Equal(b SyncSpecIdentity) bool {
	ca := id.canonicalize()
	cb := b.canonicalize()
	return ca.SourceDatabase == cb.SourceDatabase &&
		ca.TargetDatabase == cb.TargetDatabase &&
		slices.Equal(ca.Include, cb.Include) &&
		maps.Equal(ca.Rename, cb.Rename)
}

// Fingerprint returns a stable lowercase hex SHA-256 digest of id's canonical form.
func (id SyncSpecIdentity) Fingerprint() string {
	data, err := json.Marshal(id.canonicalize())
	if err != nil {
		// Unreachable: SyncSpecIdentity is always JSON-serializable.
		panic(fmt.Sprintf("marshal canonical SyncSpecIdentity: %v", err))
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (id SyncSpecIdentity) canonicalize() SyncSpecIdentity {
	out := SyncSpecIdentity{
		SourceDatabase: id.SourceDatabase,
		TargetDatabase: id.TargetDatabase,
	}

	if len(id.Include) > 0 {
		inc := slices.Clone(id.Include)
		slices.Sort(inc)
		out.Include = slices.Compact(inc)
	}

	if len(id.Rename) > 0 {
		rename := make(map[string]string, len(id.Rename))
		for src, dst := range id.Rename {
			if src == dst {
				continue
			}
			rename[src] = dst
		}
		if len(rename) > 0 {
			out.Rename = rename
		}
	}

	return out
}
