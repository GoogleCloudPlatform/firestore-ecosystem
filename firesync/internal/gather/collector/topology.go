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
	"context"
	"fmt"
	"net"
	"net/url"
	"sort"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/mongoclient"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/gather/schema"
)

// lookupSRVTXT is injectable for unit tests verifying mongodb+srv TXT option resolution.
var lookupSRVTXT = func(ctx context.Context, host string) ([]string, error) {
	return net.DefaultResolver.LookupTXT(ctx, host)
}

// DiscoveredNode represents a single MongoDB process (primary, secondary, shard member, or mongos)
// that can be queried with directConnection=true for accurate per-node serverStatus sampling.
type DiscoveredNode struct {
	Host    string
	Role    string // "primary", "secondary", "shard-primary", "shard-secondary", "mongos", "standalone"
	ShardID string // Shard identifier from listShards on sharded clusters (empty otherwise)
}

// DiscoverTopology inspects the cluster via buildInfo, hello (with automatic isMaster fallback
// for MongoDB 2.6 through 4.4.1), and listShards to identify Standalone, Replica Set, Sharded,
// or Atlas deployments and enumerate addressable nodes.
func DiscoverTopology(ctx context.Context, uri string, client mongoclient.Client) (schema.ClusterMetadata, []DiscoveredNode, []string) {
	var warnings []string
	meta := schema.ClusterMetadata{
		TopologyType: "standalone",
		IsAtlas:      strings.Contains(strings.ToLower(uri), "mongodb.net"),
	}

	biCtx, biCancel := context.WithTimeout(ctx, metadataRPCTimeout)
	rawBuildInfo, biErr := client.RunCommandRaw(biCtx, "admin", []mongoclient.KV{{Key: "buildInfo", Value: 1}})
	biCancel()
	if biErr == nil {
		var buildInfo struct {
			Version string `bson:"version"`
		}
		if bson.Unmarshal(rawBuildInfo, &buildInfo) == nil {
			meta.MongoDBVersion = buildInfo.Version
		}
	}

	var hello struct {
		Msg            string   `bson:"msg"`
		SetName        string   `bson:"setName"`
		Hosts          []string `bson:"hosts"`
		Passives       []string `bson:"passives"`
		Arbiters       []string `bson:"arbiters"`
		Primary        string   `bson:"primary"`
		Me             string   `bson:"me"`
		IsWritablePrim bool     `bson:"isWritablePrimary"`
		LegacyIsMaster bool     `bson:"ismaster"`
		ArbiterOnly    bool     `bson:"arbiterOnly"`
	}

	hCtx, hCancel := context.WithTimeout(ctx, metadataRPCTimeout)
	rawHello, err := client.RunCommandRaw(hCtx, "admin", []mongoclient.KV{{Key: "hello", Value: 1}})
	hCancel()
	if err != nil {
		// Fallback to legacy isMaster for MongoDB 2.6-4.4.1 (hello was backported in 3.6.21/4.0.21/4.2.10/4.4.2).
		imCtx, imCancel := context.WithTimeout(ctx, metadataRPCTimeout)
		rawIM, imErr := client.RunCommandRaw(imCtx, "admin", []mongoclient.KV{{Key: "isMaster", Value: 1}})
		imCancel()
		if imErr != nil {
			warnings = append(warnings, fmt.Sprintf("hello/isMaster topology command failed (possible Atlas shared tier restriction): hello=%v; isMaster=%v", err, imErr))
			return meta, nil, warnings
		}
		rawHello = rawIM
	}
	if err := bson.Unmarshal(rawHello, &hello); err != nil {
		warnings = append(warnings, fmt.Sprintf("decode topology hello/isMaster response: %v", err))
		return meta, nil, warnings
	}

	var nodes []DiscoveredNode
	seen := make(map[string]bool)
	arbiters := make(map[string]bool, len(hello.Arbiters))
	for _, a := range hello.Arbiters {
		if t := strings.TrimSpace(a); t != "" {
			arbiters[t] = true
		}
	}
	addNode := func(host, role, shardID string) {
		host = strings.TrimSpace(host)
		if host == "" || seen[host] || arbiters[host] {
			return
		}
		seen[host] = true
		nodes = append(nodes, DiscoveredNode{Host: host, Role: role, ShardID: shardID})
	}

	if hello.Msg == "isdbgrid" {
		meta.TopologyType = "sharded"
		if hello.Me != "" {
			addNode(hello.Me, "mongos", "")
		}
		lsCtx, lsCancel := context.WithTimeout(ctx, metadataRPCTimeout)
		rawShards, serr := client.RunCommandRaw(lsCtx, "admin", []mongoclient.KV{{Key: "listShards", Value: 1}})
		lsCancel()
		if serr == nil {
			var shardsResp struct {
				Shards []struct {
					ID   string `bson:"_id"`
					Host string `bson:"host"`
				} `bson:"shards"`
			}
			if bson.Unmarshal(rawShards, &shardsResp) == nil {
				meta.ShardCount = len(shardsResp.Shards)
				for _, sh := range shardsResp.Shards {
					hostList := sh.Host
					if slash := strings.Index(hostList, "/"); slash != -1 {
						hostList = hostList[slash+1:]
					}
					for i, h := range strings.Split(hostList, ",") {
						h = strings.TrimSpace(h)
						role := "shard-secondary"
						if i == 0 {
							role = "shard-primary"
						}
						addNode(h, role, sh.ID)
					}
				}
			}
		} else {
			warnings = append(warnings, fmt.Sprintf("Sharded cluster detected, but listShards was denied (%v); counters reflect only connected mongos.", serr))
		}
	} else if hello.SetName != "" {
		meta.TopologyType = "replicaset"
		meta.ReplicaSetName = hello.SetName
		for _, h := range hello.Hosts {
			role := "secondary"
			if h == hello.Primary {
				role = "primary"
			}
			addNode(h, role, "")
		}
		for _, h := range hello.Passives {
			addNode(h, "secondary", "")
		}
		if len(nodes) == 0 && hello.Me != "" && !hello.ArbiterOnly {
			role := "secondary"
			if hello.IsWritablePrim || hello.LegacyIsMaster {
				role = "primary"
			}
			addNode(hello.Me, role, "")
		}
	} else {
		meta.TopologyType = "standalone"
		if hello.Me != "" && !hello.ArbiterOnly {
			addNode(hello.Me, "standalone", "")
		}
	}

	meta.NodeCount = len(nodes)
	if meta.NodeCount == 0 {
		meta.NodeCount = 1
	}
	return meta, nodes, warnings
}

// buildDirectNodeURI constructs a directConnection=true URI for a specific replica-set or shard
// member while preserving credentials, non-admin authSource (from URI path or query param), and TLS.
// It handles multi-seed MongoDB URIs (including seeds omitting trailing ports) and strips options
// incompatible with directConnection=true (replicaSet, loadBalanced, srvMaxHosts, srvServiceName).
func buildDirectNodeURI(baseURI string, host string) (string, error) {
	sanitizedBase := replaceMongoSeedHosts(baseURI, "placeholder-seed:27017")
	parsed, err := url.Parse(sanitizedBase)
	if err != nil {
		return "", err
	}
	directURL := &url.URL{
		Scheme: "mongodb",
		User:   parsed.User,
		Host:   host,
		Path:   "/",
	}
	q := parsed.Query()
	for k := range q {
		switch strings.ToLower(k) {
		case "replicaset", "loadbalanced", "directconnection", "srvmaxhosts", "srvservicename", "appname":
			q.Del(k)
		}
	}
	q.Set("directConnection", "true")

	hasAuthSource := false
	hasTLS := false
	for k := range q {
		switch strings.ToLower(k) {
		case "authsource":
			if q.Get(k) != "" {
				hasAuthSource = true
			}
		case "tls", "ssl":
			if q.Get(k) != "" {
				hasTLS = true
			}
		}
	}
	isSRV := strings.EqualFold(parsed.Scheme, "mongodb+srv")
	if isSRV && !hasAuthSource && parsed.Hostname() != "" {
		// Per the MongoDB Connection String spec, DNS TXT record options (for example Atlas
		// authSource=admin) take precedence over the URI path database, while explicit query
		// parameters take precedence over TXT records.
		txtCtx, txtCancel := context.WithTimeout(context.Background(), 3*time.Second)
		txtRecords, txtErr := lookupSRVTXT(txtCtx, parsed.Hostname())
		txtCancel()
		if txtErr == nil && len(txtRecords) > 0 {
			if txtQ, perr := url.ParseQuery(strings.Join(txtRecords, "")); perr == nil {
				for k, vals := range txtQ {
					if strings.EqualFold(k, "authsource") && len(vals) > 0 && vals[0] != "" {
						q.Set("authSource", vals[0])
						hasAuthSource = true
					}
				}
			}
		}
	}
	if !hasAuthSource {
		pathDB := strings.Trim(parsed.Path, "/")
		if slash := strings.IndexByte(pathDB, '/'); slash != -1 {
			pathDB = pathDB[:slash]
		}
		if pathDB != "" {
			q.Set("authSource", pathDB)
		}
	}
	if isSRV && !hasTLS {
		q.Set("tls", "true")
	}
	directURL.RawQuery = q.Encode()
	return directURL.String(), nil
}

// discoverMongosHosts enumerates reachable mongos router host:port addresses from the URI seed
// list and active config.mongos entries (pinged within 5 minutes, capped at 32) so sharded
// deployments whose shard members reject direct connections poll each router independently.
func discoverMongosHosts(ctx context.Context, baseURI string, client mongoclient.Client) []string {
	seen := make(map[string]bool)
	var out []string
	add := func(h string) {
		h = strings.TrimSpace(h)
		if h == "" || seen[h] {
			return
		}
		if _, _, err := net.SplitHostPort(h); err != nil {
			h = net.JoinHostPort(strings.Trim(h, "[]"), "27017")
		}
		if seen[h] {
			return
		}
		seen[h] = true
		out = append(out, h)
	}
	if !strings.HasPrefix(strings.ToLower(strings.TrimSpace(baseURI)), "mongodb+srv://") {
		for _, seed := range extractURISeedHosts(baseURI) {
			add(seed)
		}
	}
	if client != nil {
		mctx, cancel := context.WithTimeout(ctx, metadataRPCTimeout)
		docs, err := client.FindRaw(mctx, "config", "mongos", "", false, 64)
		cancel()
		if err == nil {
			cutoff := time.Now().UTC().Add(-5 * time.Minute)
			for _, raw := range docs {
				var doc struct {
					ID   string    `bson:"_id"`
					Ping time.Time `bson:"ping"`
				}
				if bson.Unmarshal(raw, &doc) == nil && doc.ID != "" {
					if doc.Ping.IsZero() || !doc.Ping.Before(cutoff) {
						add(doc.ID)
					}
				}
			}
		}
	}
	sort.Strings(out)
	if len(out) > 32 {
		out = out[:32]
	}
	return out
}

// replaceMongoSeedHosts swaps the host-list portion of a mongodb:// or mongodb+srv:// URI
// with a single RFC 3986-safe placeholder so url.Parse never rejects multi-seed host lists
// such as mongodb://user:pass@h1:27017,h2/mydb where a trailing seed omits a port.
func replaceMongoSeedHosts(rawURI, placeholder string) string {
	schemeEnd := strings.Index(rawURI, "://")
	if schemeEnd < 0 {
		return rawURI
	}
	rest := rawURI[schemeEnd+3:]
	authEnd := strings.IndexAny(rest, "/?")
	suffix := ""
	authority := rest
	if authEnd >= 0 {
		authority = rest[:authEnd]
		suffix = rest[authEnd:]
	}
	userInfo := ""
	hostPart := authority
	if at := strings.LastIndex(authority, "@"); at >= 0 {
		userInfo = authority[:at+1]
		hostPart = authority[at+1:]
	}
	if !strings.Contains(hostPart, ",") {
		return rawURI
	}
	return rawURI[:schemeEnd+3] + userInfo + placeholder + suffix
}

// verifyDirectNodeRole queries hello (with isMaster fallback) on an already-connected direct
// member client so shard-primary/shard-secondary and replica-set primary/secondary roles
// reflect actual live role rather than host-list ordering. Returns "arbiter" for arbiters.
func verifyDirectNodeRole(ctx context.Context, client mongoclient.Client, fallbackRole string) string {
	vctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	rawHello, err := client.RunCommandRaw(vctx, "admin", []mongoclient.KV{{Key: "hello", Value: 1}})
	if err != nil {
		rawIM, imErr := client.RunCommandRaw(vctx, "admin", []mongoclient.KV{{Key: "isMaster", Value: 1}})
		if imErr != nil {
			return fallbackRole
		}
		rawHello = rawIM
	}
	var resp struct {
		Msg            string `bson:"msg"`
		SetName        string `bson:"setName"`
		IsWritablePrim bool   `bson:"isWritablePrimary"`
		LegacyIsMaster bool   `bson:"ismaster"`
		ArbiterOnly    bool   `bson:"arbiterOnly"`
	}
	if bson.Unmarshal(rawHello, &resp) != nil {
		return fallbackRole
	}
	if resp.ArbiterOnly {
		return "arbiter"
	}
	if resp.Msg == "isdbgrid" {
		return "mongos"
	}
	isPrim := resp.IsWritablePrim || resp.LegacyIsMaster
	if strings.HasPrefix(fallbackRole, "shard-") {
		if isPrim {
			return "shard-primary"
		}
		return "shard-secondary"
	}
	if resp.SetName != "" {
		if isPrim {
			return "primary"
		}
		return "secondary"
	}
	return fallbackRole
}

// connectDirectNodeWith attempts a direct read-only connection to a specific replica-set or shard member.
func connectDirectNodeWith(ctx context.Context, baseURI, host string, allowInsecure bool, connector mongoclient.ConnectorFunc) (mongoclient.Client, error) {
	if connector == nil {
		connector = mongoclient.Connect
	}
	directURI, err := buildDirectNodeURI(baseURI, host)
	if err != nil {
		return nil, err
	}

	connCtx, connCancel := context.WithTimeout(ctx, 5*time.Second)
	defer connCancel()
	c, err := connector(connCtx, mongoclient.ConnectOptions{
		URI:                    directURI,
		AppName:                "firesync-gather-readonly",
		DirectConnection:       true,
		AllowInsecureTransport: allowInsecure,
		ConnectTimeout:         5 * time.Second,
		ServerSelectionTimeout: 5 * time.Second,
	})
	if err != nil {
		return nil, err
	}
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := c.Ping(pingCtx); err != nil {
		discCtx, discCancel := context.WithTimeout(context.Background(), 3*time.Second)
		_ = c.Disconnect(discCtx)
		discCancel()
		return nil, err
	}
	return c, nil
}
