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

package collector

import (
	"sort"
	"strings"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/mongoclient"
)

type nodeRole string

const (
	rolePrimary        nodeRole = "primary"
	roleSecondary      nodeRole = "secondary"
	roleShardPrimary   nodeRole = "shard-primary"
	roleShardSecondary nodeRole = "shard-secondary"
	roleMongos         nodeRole = "mongos"
	roleStandalone     nodeRole = "standalone"
	roleArbiter        nodeRole = "arbiter"
	roleURIEndpoint    nodeRole = "uri-endpoint"
)

func parseNodeRole(raw string) nodeRole {
	return nodeRole(strings.ToLower(strings.TrimSpace(raw)))
}

func (r nodeRole) isArbiter() bool {
	return r == roleArbiter
}

func (r nodeRole) isMongos() bool {
	return r == roleMongos
}

func (r nodeRole) isDataBearing() bool {
	return r != roleArbiter && r != roleMongos
}

func (r nodeRole) isPrimary() bool {
	return r == rolePrimary || r == roleShardPrimary
}

func (r nodeRole) isSecondary() bool {
	return r == roleSecondary || r == roleShardSecondary
}

// isInternalNamespace reports whether ns targets MongoDB internal metadata collections
// (local.*, config.*, or *.system.profile).
func isInternalNamespace(ns string) bool {
	return strings.HasPrefix(ns, "local.") ||
		strings.HasPrefix(ns, "config.") ||
		strings.HasSuffix(ns, ".system.profile")
}

// isAdminOrInternalNamespace reports whether ns targets admin.* or an internal namespace.
func isAdminOrInternalNamespace(ns string) bool {
	return strings.HasPrefix(ns, "admin.") || isInternalNamespace(ns)
}

type nodeEntry struct {
	id      string
	client  mongoclient.Client
	role    nodeRole
	shardID string
}

// nodeSet holds connected cluster nodes sorted deterministically by node ID and exposes
// role-filtered views shared across profiling, oplog, Change Stream, and stats collectors.
type nodeSet struct {
	entries []nodeEntry
}

func newNodeSet(nodeClients map[string]mongoclient.Client, nodeRoles, nodeShards map[string]string) nodeSet {
	ids := make([]string, 0, len(nodeClients))
	for id, c := range nodeClients {
		if c != nil {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	entries := make([]nodeEntry, 0, len(ids))
	for _, id := range ids {
		sk := ""
		if nodeShards != nil {
			sk = strings.TrimSpace(nodeShards[id])
		}
		entries = append(entries, nodeEntry{
			id:      id,
			client:  nodeClients[id],
			role:    parseNodeRole(nodeRoles[id]),
			shardID: sk,
		})
	}
	return nodeSet{entries: entries}
}

func (ns nodeSet) dataBearing() ([]mongoclient.Client, []string) {
	var clients []mongoclient.Client
	var ids []string
	for _, e := range ns.entries {
		if e.role.isDataBearing() {
			clients = append(clients, e.client)
			ids = append(ids, e.id)
		}
	}
	return clients, ids
}

func (ns nodeSet) routers() ([]mongoclient.Client, []string) {
	var clients []mongoclient.Client
	var ids []string
	for _, e := range ns.entries {
		if e.role.isMongos() {
			clients = append(clients, e.client)
			ids = append(ids, e.id)
		}
	}
	return clients, ids
}

// secondaryFirstData returns all data-bearing node clients with non-primary members ordered
// ahead of primaries to shield production primaries.
func (ns nodeSet) secondaryFirstData() []mongoclient.Client {
	var secondaries, primaries []mongoclient.Client
	for _, e := range ns.entries {
		if !e.role.isDataBearing() {
			continue
		}
		if e.role.isPrimary() {
			primaries = append(primaries, e.client)
		} else {
			secondaries = append(secondaries, e.client)
		}
	}
	out := make([]mongoclient.Client, 0, len(secondaries)+len(primaries))
	out = append(out, secondaries...)
	out = append(out, primaries...)
	return out
}

// byShardSecondaryFirst groups data-bearing nodes by shard ID (falling back to node ID when
// shard ID is absent) in deterministic sorted shard-key order, placing secondaries before primaries.
func (ns nodeSet) byShardSecondaryFirst() []oplogClientGroup {
	type shardBucket struct {
		secondaries []mongoclient.Client
		primaries   []mongoclient.Client
	}
	buckets := make(map[string]*shardBucket)
	var shardKeys []string
	for _, e := range ns.entries {
		if !e.role.isDataBearing() {
			continue
		}
		sk := e.shardID
		if sk == "" {
			sk = e.id
		}
		b, exists := buckets[sk]
		if !exists {
			b = &shardBucket{}
			buckets[sk] = b
			shardKeys = append(shardKeys, sk)
		}
		if e.role.isPrimary() {
			b.primaries = append(b.primaries, e.client)
		} else {
			b.secondaries = append(b.secondaries, e.client)
		}
	}
	sort.Strings(shardKeys)
	out := make([]oplogClientGroup, 0, len(shardKeys))
	for _, sk := range shardKeys {
		b := buckets[sk]
		clients := make([]mongoclient.Client, 0, len(b.secondaries)+len(b.primaries))
		clients = append(clients, b.secondaries...)
		clients = append(clients, b.primaries...)
		out = append(out, oplogClientGroup{shardKey: sk, clients: clients})
	}
	return out
}

// clusterParameterCandidates returns deduplicated clients ordered for getClusterParameter:
// mongos routers, then fallback, then secondaries, then primaries.
func (ns nodeSet) clusterParameterCandidates(fallback mongoclient.Client) []mongoclient.Client {
	mongosClients, _ := ns.routers()
	dataClients := ns.secondaryFirstData()

	seen := make(map[mongoclient.Client]bool, len(ns.entries)+1)
	var out []mongoclient.Client
	add := func(c mongoclient.Client) {
		if c == nil || seen[c] {
			return
		}
		seen[c] = true
		out = append(out, c)
	}
	for _, c := range mongosClients {
		add(c)
	}
	add(fallback)
	for _, c := range dataClients {
		add(c)
	}
	return out
}

// changeStreamCurrentOpClients selects clients for $currentOp Change Stream discovery:
// sharded clusters prefer mongos routers (falling back to the pooled client), while
// replica sets and standalones query all direct data-bearing nodes.
func (ns nodeSet) changeStreamCurrentOpClients(topo string, fallback mongoclient.Client) []mongoclient.Client {
	mongosClients, _ := ns.routers()
	dataClients, _ := ns.dataBearing()
	if topo == "sharded" {
		if len(mongosClients) > 0 {
			return mongosClients
		}
		if fallback != nil {
			return []mongoclient.Client{fallback}
		}
	}
	if len(dataClients) > 0 {
		return dataClients
	}
	if fallback != nil {
		return []mongoclient.Client{fallback}
	}
	return nil
}

func hasDirectShardNode(nodeRoles map[string]string) bool {
	for _, raw := range nodeRoles {
		r := parseNodeRole(raw)
		if r != "" && r.isDataBearing() {
			return true
		}
	}
	return false
}
