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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/mongoclient"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/gather/schema"
)

type profilerState struct {
	was           int64
	slowms        int64
	hasSlowMS     bool
	sampleRate    float64
	hasSampleRate bool
	filter        []mongoclient.KV
	filterRaw     bson.Raw
}

type prevProfile struct {
	client        mongoclient.Client
	host          string
	dbName        string
	redactedDB    string
	was           int64
	slowms        int64
	hasSlowMS     bool
	sampleRate    float64
	hasSampleRate bool
	filter        []mongoclient.KV
	filterRaw     bson.Raw
}

// PersistedProfilerEntry captures the minimum non-credential state needed to restore
// MongoDB profiling settings after an unexpected process termination (SIGKILL/OOM/host loss).
type PersistedProfilerEntry struct {
	Host          string  `json:"host,omitempty"`
	DBName        string  `json:"db_name"`
	Was           int64   `json:"was"`
	SlowMS        int64   `json:"slowms,omitempty"`
	HasSlowMS     bool    `json:"has_slowms,omitempty"`
	SampleRate    float64 `json:"sample_rate,omitempty"`
	HasSampleRate bool    `json:"has_sample_rate,omitempty"`
	FilterBSON    []byte  `json:"filter_bson,omitempty"`
}

// PersistedProfilerState is written with mode 0600 before enabling profiling and removed
// once restoration completes cleanly.
type PersistedProfilerState struct {
	CreatedAt time.Time                `json:"created_at"`
	Entries   []PersistedProfilerEntry `json:"entries"`
}

func savePriorProfilerState(path string, restoreList []prevProfile) error {
	if path == "" || len(restoreList) == 0 {
		return nil
	}
	state := PersistedProfilerState{
		CreatedAt: time.Now().UTC(),
		Entries:   make([]PersistedProfilerEntry, 0, len(restoreList)),
	}
	for _, p := range restoreList {
		var filterBytes []byte
		if len(p.filterRaw) > 0 {
			filterBytes = append([]byte(nil), p.filterRaw...)
		}
		state.Entries = append(state.Entries, PersistedProfilerEntry{
			Host:          p.host,
			DBName:        p.dbName,
			Was:           p.was,
			SlowMS:        p.slowms,
			HasSlowMS:     p.hasSlowMS,
			SampleRate:    p.sampleRate,
			HasSampleRate: p.hasSampleRate,
			FilterBSON:    filterBytes,
		})
	}
	encoded, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')
	return WriteFileAtomic(path, encoded)
}

func removePriorProfilerState(path string) {
	if path == "" {
		return
	}
	_ = os.Remove(path)
}

// RestoreProfilerFromFile restores MongoDB profiler settings saved in a sidecar file from
// an interrupted capture run.
func RestoreProfilerFromFile(ctx context.Context, uri string, allowInsecure bool, statePath string, connector mongoclient.ConnectorFunc) (int, error) {
	if uri == "" {
		return 0, fmt.Errorf("--uri or MONGO_URI is required to restore profiler state")
	}
	if _, err := mongoclient.ValidateTransportSecurity(uri, allowInsecure); err != nil {
		return 0, err
	}
	raw, err := os.ReadFile(filepath.Clean(statePath))
	if err != nil {
		return 0, fmt.Errorf("read profiler state file %q: %w", statePath, err)
	}
	var state PersistedProfilerState
	if err := json.Unmarshal(raw, &state); err != nil {
		return 0, fmt.Errorf("parse profiler state file %q: %w", statePath, err)
	}
	if len(state.Entries) == 0 {
		return 0, nil
	}
	if connector == nil {
		connector = mongoclient.Connect
	}
	clientsByHost := make(map[string]mongoclient.Client)
	defer func() {
		for _, c := range clientsByHost {
			disconnectWithTimeout(c)
		}
	}()
	getClient := func(host string) (mongoclient.Client, error) {
		if c, ok := clientsByHost[host]; ok {
			return c, nil
		}
		targetURI := uri
		if host != "" {
			du, derr := buildDirectNodeURI(uri, host)
			if derr != nil {
				return nil, derr
			}
			targetURI = du
		}
		cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		c, cerr := connector(cctx, mongoclient.ConnectOptions{
			URI:                    targetURI,
			AppName:                "firesync-gather-readonly",
			AllowInsecureTransport: allowInsecure,
			ServerSelectionTimeout: 10 * time.Second,
		})
		cancel()
		if cerr != nil {
			return nil, cerr
		}
		clientsByHost[host] = c
		return c, nil
	}
	restored := 0
	var firstErr error
	// Restore in reverse order so the first database's original process-wide slowms/sampleRate
	// is applied last on every node.
	for i := len(state.Entries) - 1; i >= 0; i-- {
		e := state.Entries[i]
		c, cerr := getClient(e.Host)
		if cerr != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("connect host %q for db %q: %w", e.Host, e.DBName, cerr)
			}
			continue
		}
		rctx, rcancel := context.WithTimeout(ctx, 5*time.Second)
		rerr := restoreProfilerWithState(rctx, c, e.DBName, profilerState{
			was:           e.Was,
			slowms:        e.SlowMS,
			hasSlowMS:     e.HasSlowMS,
			sampleRate:    e.SampleRate,
			hasSampleRate: e.HasSampleRate,
			filter:        bsonRawToKV(bson.Raw(e.FilterBSON)),
		})
		rcancel()
		if rerr != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("restore profiler on db %q: %w", e.DBName, rerr)
			}
			continue
		}
		restored++
	}
	return restored, firstErr
}

// enableSampledProfilers probes pre-existing profiler state across all targets, persists the
// crash-recovery sidecar file (if statePath is set) BEFORE issuing any {profile: 1} command,
// and then enables sampled profiling with slowms=0.
func enableSampledProfilers(ctx context.Context, clients []mongoclient.Client, hosts, dbs []string, sampleRate float64, statePath string, redactor *anonymize.Redactor) ([]prevProfile, []string, error) {
	var planned []prevProfile
	var warnings []string
	for idx, pc := range clients {
		if pc == nil {
			continue
		}
		if ctx.Err() != nil {
			break
		}
		host := ""
		if idx < len(hosts) {
			host = hosts[idx]
		}
		// MongoDB's profiling level is per-database, but slowms and sampleRate are process-wide.
		// Capture the process-wide baseline once per node before enabling any database.
		var (
			nodeBaselineSet   bool
			nodeOrigSlowMS    int64
			nodeHasSlowMS     bool
			nodeOrigRate      float64
			nodeHasSampleRate bool
		)
		for _, dbName := range dbs {
			if ctx.Err() != nil {
				break
			}
			redDB := redactor.DB(dbName)
			prev, perr := probeProfilerState(ctx, pc, dbName)
			if perr != nil {
				warnings = append(warnings,
					fmt.Sprintf("Could not enable sampled profiler on %s: %v", redDB, perr))
				continue
			}
			if !nodeBaselineSet {
				nodeBaselineSet = true
				nodeOrigSlowMS = prev.slowms
				nodeHasSlowMS = prev.hasSlowMS
				nodeOrigRate = prev.sampleRate
				nodeHasSampleRate = prev.hasSampleRate
			} else {
				prev.slowms = nodeOrigSlowMS
				prev.hasSlowMS = nodeHasSlowMS
				prev.sampleRate = nodeOrigRate
				prev.hasSampleRate = nodeHasSampleRate
			}
			planned = append(planned, prevProfile{
				client:        pc,
				host:          host,
				dbName:        dbName,
				redactedDB:    redDB,
				was:           prev.was,
				slowms:        prev.slowms,
				hasSlowMS:     prev.hasSlowMS,
				sampleRate:    prev.sampleRate,
				hasSampleRate: prev.hasSampleRate,
				filter:        prev.filter,
				filterRaw:     prev.filterRaw,
			})
		}
	}

	if len(planned) > 0 && statePath != "" {
		if err := savePriorProfilerState(statePath, planned); err != nil {
			return nil, warnings, fmt.Errorf("persist prior profiler state to %q before enabling profiler: %w", statePath, err)
		}
	}

	var restoreList []prevProfile
	for _, p := range planned {
		if ctx.Err() != nil {
			break
		}
		needsRestore, perr := applySampledProfiler(ctx, p.client, p.dbName, sampleRate, len(p.filterRaw) > 0)
		if needsRestore {
			restoreList = append(restoreList, p)
		}
		if perr != nil {
			warnings = append(warnings,
				fmt.Sprintf("Could not enable sampled profiler on %s: %v", p.redactedDB, perr))
		}
	}

	if statePath != "" && len(planned) > 0 {
		if len(restoreList) == 0 {
			removePriorProfilerState(statePath)
		} else if len(restoreList) < len(planned) {
			_ = savePriorProfilerState(statePath, restoreList)
		}
	}
	return restoreList, warnings, nil
}

func restoreProfilers(ctx context.Context, restoreList []prevProfile, errOut io.Writer, statePath string) bool {
	errOut = logWriterOf(errOut)
	baseCtx := ctx
	if baseCtx == nil || baseCtx.Err() != nil {
		baseCtx = context.Background()
	}
	allOK := true
	// Restore in reverse order with a per-(node, db) timeout so the first database's
	// original process-wide slowms and sampleRate are always applied last on every node.
	for i := len(restoreList) - 1; i >= 0; i-- {
		p := restoreList[i]
		if p.client == nil {
			continue
		}
		pctx, cancel := context.WithTimeout(baseCtx, 5*time.Second)
		err := restoreProfilerWithState(pctx, p.client, p.dbName, profilerState{
			was:           p.was,
			slowms:        p.slowms,
			hasSlowMS:     p.hasSlowMS,
			sampleRate:    p.sampleRate,
			hasSampleRate: p.hasSampleRate,
			filter:        p.filter,
		})
		cancel()
		if err != nil {
			allOK = false
			dbLabel := p.redactedDB
			if dbLabel == "" {
				dbLabel = p.dbName
			}
			fmt.Fprintf(errOut, "[firesync gather] ERROR: failed to restore profiler state on %s (was=%d): %v\n", dbLabel, p.was, err)
		}
	}
	if !allOK && statePath != "" {
		fmt.Fprintf(errOut, "[firesync gather] ERROR: prior profiler state preserved at %s; run `firesync gather restore-profiler --from %s` to retry restoration.\n", statePath, statePath)
	}
	return allOK
}

func probeProfilerState(ctx context.Context, client mongoclient.Client, dbName string) (profilerState, error) {
	if ctx.Err() != nil {
		return profilerState{}, ctx.Err()
	}
	pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 8*time.Second)
	defer cancel()

	var cur struct {
		Was        int64    `bson:"was,truncate"`
		SlowMS     *int64   `bson:"slowms,truncate"`
		SampleRate *float64 `bson:"sampleRate"`
		Filter     bson.Raw `bson:"filter"`
	}
	raw, err := client.RunCommandRaw(pctx, dbName, []mongoclient.KV{{Key: "profile", Value: -1}})
	if err != nil {
		return profilerState{}, err
	}
	if err := bson.Unmarshal(raw, &cur); err != nil {
		return profilerState{}, err
	}
	st := profilerState{
		was:       cur.Was,
		filter:    bsonRawToKV(cur.Filter),
		filterRaw: append(bson.Raw(nil), cur.Filter...),
	}
	if cur.SlowMS != nil {
		st.slowms = *cur.SlowMS
		st.hasSlowMS = true
	}
	if cur.SampleRate != nil {
		st.sampleRate = *cur.SampleRate
		st.hasSampleRate = true
	}
	return st, nil
}

// applySampledProfiler enables sampled profiling on a single database after its prior state
// has been probed and persisted. It decouples the RPC from signal cancellation so an in-flight
// SIGINT/SIGTERM cannot drop the tracking record for a mutation that already reached MongoDB.
func applySampledProfiler(ctx context.Context, client mongoclient.Client, dbName string, sampleRate float64, hasPriorFilter bool) (bool, error) {
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 8*time.Second)
	defer cancel()

	cmd := []mongoclient.KV{
		{Key: "profile", Value: 1},
		{Key: "slowms", Value: 0},
		{Key: "sampleRate", Value: sampleRate},
	}
	// On MongoDB 4.4.2+, a pre-existing profiler filter overrides slowms and sampleRate
	// unless filter: "unset" is explicitly passed when enabling sampled profiling.
	if hasPriorFilter {
		cmd = append(cmd, mongoclient.KV{Key: "filter", Value: "unset"})
	}
	if _, err := client.RunCommandRaw(pctx, dbName, cmd); err != nil {
		// If the command timed out or lost connection after transmit, schedule a best-effort
		// restore so slowms=0 profiling is never stranded on production.
		uncertain := mongoclient.IsBurstTimeoutErr(pctx, err)
		// Never silently fall back to unsampled slowms=0 profiling (100% overhead on production).
		return uncertain, fmt.Errorf("%w (sampled profiling requires MongoDB 3.6+; on MongoDB 2.6-3.4 use passive mode or --mongo-log-file)", err)
	}
	return true, nil
}

func detectPreExistingProfilerState(ctx context.Context, clients []mongoclient.Client, dbs []string) (slowOnly bool, anyActive bool) {
	for _, pc := range clients {
		if pc == nil || ctx.Err() != nil {
			continue
		}
		for _, dbName := range dbs {
			if ctx.Err() != nil {
				return slowOnly, anyActive
			}
			pctx, cancel := context.WithTimeout(ctx, 4*time.Second)
			raw, err := pc.RunCommandRaw(pctx, dbName, []mongoclient.KV{{Key: "profile", Value: -1}})
			cancel()
			if err != nil {
				continue
			}
			var cur struct {
				Was    int64  `bson:"was,truncate"`
				SlowMS *int64 `bson:"slowms,truncate"`
			}
			if bson.Unmarshal(raw, &cur) != nil {
				continue
			}
			if cur.Was > 0 {
				anyActive = true
			}
			if cur.Was == 1 && (cur.SlowMS == nil || *cur.SlowMS > 0) {
				slowOnly = true
			}
		}
	}
	return slowOnly, anyActive
}

func fetchClientServerLocalTime(ctx context.Context, c mongoclient.Client) (time.Time, bool) {
	if c == nil {
		return time.Time{}, false
	}
	tctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	for _, cmdKey := range []string{"hello", "isMaster", "serverStatus"} {
		raw, err := c.RunCommandRaw(tctx, "admin", []mongoclient.KV{{Key: cmdKey, Value: 1}})
		if err != nil {
			continue
		}
		var resp struct {
			LocalTime time.Time `bson:"localTime"`
		}
		if bson.Unmarshal(raw, &resp) == nil && !resp.LocalTime.IsZero() {
			return resp.LocalTime.UTC(), true
		}
	}
	return time.Time{}, false
}

func restoreProfilerWithState(ctx context.Context, client mongoclient.Client, dbName string, st profilerState) error {
	cmd := []mongoclient.KV{{Key: "profile", Value: st.was}}
	if st.hasSlowMS {
		cmd = append(cmd, mongoclient.KV{Key: "slowms", Value: st.slowms})
	}
	if st.hasSampleRate {
		cmd = append(cmd, mongoclient.KV{Key: "sampleRate", Value: st.sampleRate})
	}
	if len(st.filter) > 0 {
		cmd = append(cmd, mongoclient.KV{Key: "filter", Value: st.filter})
	}
	_, err := client.RunCommandRaw(ctx, dbName, cmd)
	return err
}

func bsonRawToKV(raw bson.Raw) []mongoclient.KV {
	if len(raw) == 0 {
		return nil
	}
	elems, err := raw.Elements()
	if err != nil || len(elems) == 0 {
		return nil
	}
	out := make([]mongoclient.KV, 0, len(elems))
	for _, e := range elems {
		out = append(out, mongoclient.KV{Key: e.Key(), Value: bsonRawValueToKV(e.Value())})
	}
	return out
}

func bsonRawValueToKV(val bson.RawValue) any {
	switch val.Type {
	case bson.TypeEmbeddedDocument:
		return bsonRawToKV(val.Document())
	case bson.TypeArray:
		vals, err := val.Array().Values()
		if err != nil {
			return nil
		}
		arr := make([]any, 0, len(vals))
		for _, v := range vals {
			arr = append(arr, bsonRawValueToKV(v))
		}
		return arr
	case bson.TypeRegex:
		pat, opt := val.Regex()
		return mongoclient.RegexValue{Pattern: pat, Options: opt}
	case bson.TypeObjectID:
		return mongoclient.ObjectIDValue(val.ObjectID())
	case bson.TypeBinary:
		sub, data := val.Binary()
		return mongoclient.BinaryValue{Subtype: sub, Data: append([]byte(nil), data...)}
	case bson.TypeTimestamp:
		t, i := val.Timestamp()
		return mongoclient.TimestampValue{T: t, I: i}
	case bson.TypeDateTime:
		return val.Time()
	default:
		return bsonRawValueToGo(val)
	}
}

// isCollectorClientOp reports whether a profiler, $currentOp, or log operation belongs to
// mongo-gather itself so internal probe queries never pollute query profiles or Change Stream telemetry.
func isCollectorClientOp(doc map[string]any) bool {
	if doc == nil {
		return false
	}
	if isCollectorAppName(stringField(doc["appName"])) {
		return true
	}
	if cm, ok := doc["clientMetadata"].(map[string]any); ok {
		if appObj, ok := cm["application"].(map[string]any); ok {
			if isCollectorAppName(stringField(appObj["name"])) {
				return true
			}
		}
	}
	// MongoDB $currentOp idleCursor documents omit appName and clientMetadata; check the
	// embedded command/originatingCommand comment attached to mongo-gather probe cursors.
	if cmd, ok := doc["command"].(map[string]any); ok && isCollectorAppName(stringField(cmd["comment"])) {
		return true
	}
	if orig, ok := doc["originatingCommand"].(map[string]any); ok && isCollectorAppName(stringField(orig["comment"])) {
		return true
	}
	if cursor, ok := doc["cursor"].(map[string]any); ok {
		if orig, ok := cursor["originatingCommand"].(map[string]any); ok && isCollectorAppName(stringField(orig["comment"])) {
			return true
		}
	}
	return false
}

func isCollectorAppName(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	return strings.HasPrefix(lower, "firesync-gather") || strings.HasPrefix(lower, "mongo-gather")
}

func stringField(v any) string {
	s, _ := v.(string)
	return s
}

// extractProfileCommand extracts the command subdocument from a system.profile or currentOp entry,
// falling back to legacy MongoDB 2.6-4.2 top-level "query" and "updateobj" fields when "command" is absent.
func extractProfileCommand(doc map[string]any, op string) map[string]any {
	if cmd, ok := doc["command"].(map[string]any); ok && len(cmd) > 0 {
		return cmd
	}
	q, hasQ := doc["query"].(map[string]any)
	u, hasU := doc["updateobj"].(map[string]any)
	if !hasQ && !hasU {
		return nil
	}
	synth := make(map[string]any)
	switch op {
	case "query":
		synth["find"] = true
		if hasQ {
			synth["filter"] = q
		}
	case "update":
		synth["update"] = true
		if hasQ {
			synth["q"] = q
		}
		if hasU {
			synth["u"] = u
		}
	case "remove":
		synth["delete"] = true
		if hasQ {
			synth["q"] = q
		}
	default:
		if hasQ {
			synth["filter"] = q
		}
		if hasU {
			synth["u"] = u
		}
	}
	return synth
}

// selectProfileClientsWithIDs selects all direct data-bearing node clients (primaries and secondaries
// across replica sets and shards, excluding arbiters and mongos) in deterministic sorted nodeID
// order because MongoDB system.profile is unreplicated and local to each mongod. Falls back to
// the base client when no data-bearing direct clients exist.
func selectProfileClientsWithIDs(nodeClients map[string]mongoclient.Client, nodeRoles map[string]string, fallback mongoclient.Client) ([]mongoclient.Client, []string) {
	var dataIDs []string
	for id, c := range nodeClients {
		if c == nil {
			continue
		}
		role := strings.ToLower(strings.TrimSpace(nodeRoles[id]))
		if role == "arbiter" || role == "mongos" {
			continue
		}
		dataIDs = append(dataIDs, id)
	}
	if len(dataIDs) == 0 {
		if fallback == nil {
			return nil, nil
		}
		return []mongoclient.Client{fallback}, []string{""}
	}
	sort.Strings(dataIDs)
	out := make([]mongoclient.Client, 0, len(dataIDs))
	ids := make([]string, 0, len(dataIDs))
	for _, id := range dataIDs {
		out = append(out, nodeClients[id])
		ids = append(ids, id)
	}
	return out, ids
}

// profileDrainInterval returns a bounded system.profile drain period decoupled from the coarser
// serverStatus poll interval so verbose MongoDB 8.0 profiler entries do not wrap MongoDB's
// default 1 MiB capped system.profile collection before being drained.
func profileDrainInterval(pollInterval time.Duration, sampleRate float64) time.Duration {
	if pollInterval <= 0 {
		return 0
	}
	target := 5 * time.Second
	if sampleRate >= 0.5 {
		target = 1 * time.Second
	}
	if pollInterval < target {
		return pollInterval
	}
	return target
}

type profileSelfCounters struct {
	mu      sync.Mutex
	queries map[string]int64
	docs    map[string]int64
}

func newProfileSelfCounters() *profileSelfCounters {
	return &profileSelfCounters{
		queries: make(map[string]int64),
		docs:    make(map[string]int64),
	}
}

func (c *profileSelfCounters) add(nodeID string, queries, docs int64) {
	if c == nil || nodeID == "" {
		return
	}
	c.mu.Lock()
	c.queries[nodeID] += queries
	c.docs[nodeID] += docs
	c.mu.Unlock()
}

func (c *profileSelfCounters) get(nodeID string) (int64, int64) {
	if c == nil || nodeID == "" {
		return 0, 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.queries[nodeID], c.docs[nodeID]
}

func (c *profileSelfCounters) reset(nodeID string) {
	if c == nil || nodeID == "" {
		return
	}
	c.mu.Lock()
	delete(c.queries, nodeID)
	delete(c.docs, nodeID)
	c.mu.Unlock()
}

// adjustSnapshotForProfileSelfQueries deducts mongo-gather's own system.profile drain find
// queries and returned profile documents from a node's serverStatus counters while preserving
// monotonic non-decreasing counters across polls on the same mongod uptime epoch.
func adjustSnapshotForProfileSelfQueries(snap schema.NodeCounterSnapshot, selfQueries, selfDocs int64, prev schema.NodeCounterSnapshot, hasPrev bool) schema.NodeCounterSnapshot {
	if selfQueries > 0 {
		if snap.OpQuery >= selfQueries {
			snap.OpQuery -= selfQueries
		} else {
			snap.OpQuery = 0
		}
	}
	if selfDocs > 0 {
		if snap.DocReturned >= selfDocs {
			snap.DocReturned -= selfDocs
		} else {
			snap.DocReturned = 0
		}
	}
	if hasPrev && snap.UptimeSeconds >= prev.UptimeSeconds {
		if snap.OpQuery < prev.OpQuery {
			snap.OpQuery = prev.OpQuery
		}
		if snap.DocReturned < prev.DocReturned {
			snap.DocReturned = prev.DocReturned
		}
	}
	return snap
}

func extractDocTimestamp(v any) (time.Time, bool) {
	switch tv := v.(type) {
	case time.Time:
		if tv.IsZero() {
			return time.Time{}, false
		}
		return tv, true
	case bson.DateTime:
		return tv.Time(), true
	case string:
		if t, err := time.Parse(time.RFC3339Nano, tv); err == nil {
			return t, true
		}
		if t, err := time.Parse(time.RFC3339, tv); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

func shouldSampleCurrentOp(profilerActive bool, logFilePath string) bool {
	return !profilerActive && logFilePath == ""
}

type profileWatermark struct {
	ts       time.Time
	seenAtTS map[string]int
}

func profileDocFingerprint(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

const maxProfileGetMoreBatches = 64

type profileDrainConfig struct {
	clients              []mongoclient.Client
	nodeIDs              []string
	dbs                  []string
	limitPerDB           int64
	captureStart         time.Time
	captureStartByClient map[int]time.Time
	watermarks           map[string]*profileWatermark
	acc                  *queryProfileAccumulator
	selfCounters         *profileSelfCounters
	redactor             *anonymize.Redactor
	usePrimaryCmd        bool
}

func readSystemProfileAcrossClients(ctx context.Context, cfg profileDrainConfig) {
	for idx, c := range cfg.clients {
		if c == nil {
			continue
		}
		clientStart := cfg.captureStart
		if cfg.captureStartByClient != nil {
			if st, ok := cfg.captureStartByClient[idx]; ok && !st.IsZero() {
				clientStart = st
			}
		}
		nodeID := ""
		if idx < len(cfg.nodeIDs) {
			nodeID = cfg.nodeIDs[idx]
		}
		readSystemProfileIntoClient(ctx, idx, nodeID, c, clientStart, cfg)
	}
}

func findSystemProfileViaCommand(ctx context.Context, client mongoclient.Client, dbName string, minCutoff time.Time, limitPerDB int64) ([][]byte, bool, bool, error) {
	cmd := []mongoclient.KV{
		{Key: "find", Value: "system.profile"},
		{Key: "sort", Value: []mongoclient.KV{{Key: "$natural", Value: -1}}},
	}
	usedFilter := false
	if !minCutoff.IsZero() {
		cmd = append(cmd, mongoclient.KV{
			Key: "filter",
			Value: []mongoclient.KV{
				{Key: "ts", Value: []mongoclient.KV{{Key: "$gte", Value: minCutoff}}},
			},
		})
		usedFilter = true
	}
	if limitPerDB > 0 {
		cmd = append(cmd, mongoclient.KV{Key: "limit", Value: limitPerDB})
		batchSize := limitPerDB
		if batchSize > 10000 {
			batchSize = 10000
		}
		cmd = append(cmd, mongoclient.KV{Key: "batchSize", Value: batchSize})
	}
	raw, err := client.RunCommandRaw(ctx, dbName, cmd)
	if err != nil {
		return nil, usedFilter, false, err
	}
	var resp struct {
		Cursor struct {
			ID         int64      `bson:"id"`
			FirstBatch []bson.Raw `bson:"firstBatch"`
		} `bson:"cursor"`
	}
	if err := bson.Unmarshal(raw, &resp); err != nil {
		return nil, usedFilter, false, err
	}
	docs := make([][]byte, 0, len(resp.Cursor.FirstBatch))
	for _, d := range resp.Cursor.FirstBatch {
		docs = append(docs, append([]byte(nil), d...))
	}
	cursorID := resp.Cursor.ID
	truncated := false
	for batches := 0; cursorID != 0 && (limitPerDB <= 0 || int64(len(docs)) < limitPerDB); batches++ {
		if batches >= maxProfileGetMoreBatches || ctx.Err() != nil {
			truncated = true
			break
		}
		gmCmd := []mongoclient.KV{
			{Key: "getMore", Value: cursorID},
			{Key: "collection", Value: "system.profile"},
		}
		if limitPerDB > 0 {
			rem := limitPerDB - int64(len(docs))
			if rem > 10000 {
				rem = 10000
			}
			if rem > 0 {
				gmCmd = append(gmCmd, mongoclient.KV{Key: "batchSize", Value: rem})
			}
		}
		moreRaw, merr := client.RunCommandRaw(ctx, dbName, gmCmd)
		if merr != nil {
			truncated = true
			break
		}
		var moreResp struct {
			Cursor struct {
				ID        int64      `bson:"id"`
				NextBatch []bson.Raw `bson:"nextBatch"`
			} `bson:"cursor"`
		}
		if uerr := bson.Unmarshal(moreRaw, &moreResp); uerr != nil {
			truncated = true
			break
		}
		for _, d := range moreResp.Cursor.NextBatch {
			if limitPerDB > 0 && int64(len(docs)) >= limitPerDB {
				truncated = true
				break
			}
			docs = append(docs, append([]byte(nil), d...))
		}
		cursorID = moreResp.Cursor.ID
	}
	if cursorID != 0 {
		truncated = true
		killCursorBestEffort(ctx, client, dbName, "system.profile", cursorID)
	}
	return docs, usedFilter, truncated, nil
}

func inferProfileOpType(op string, cmd map[string]any) string {
	switch op {
	case "query":
		return "find"
	case "getmore":
		return "getMore"
	case "insert":
		return "insert"
	case "update":
		if cmd != nil && cmd["findAndModify"] != nil {
			return "findAndModify"
		}
		return "update"
	case "remove":
		return "delete"
	case "command":
		return detectCommandVerb(cmd)
	default:
		return detectCommandVerb(cmd)
	}
}

func readSystemProfileIntoClient(ctx context.Context, clientIdx int, nodeID string, client mongoclient.Client, captureStart time.Time, cfg profileDrainConfig) {
	dbs := cfg.dbs
	limitPerDB := cfg.limitPerDB
	watermarks := cfg.watermarks
	acc := cfg.acc
	selfCounters := cfg.selfCounters
	redactor := cfg.redactor
	usePrimaryCmd := cfg.usePrimaryCmd
	for _, dbName := range dbs {
		if ctx.Err() != nil {
			return
		}
		wmKey := fmt.Sprintf("%d|%s", clientIdx, dbName)
		var prevWM *profileWatermark
		var prevTS time.Time
		if watermarks != nil {
			prevWM = watermarks[wmKey]
			if prevWM != nil {
				prevTS = prevWM.ts
			}
		}
		minCutoff := captureStart
		if !prevTS.IsZero() && prevTS.After(minCutoff) {
			minCutoff = prevTS
		}

		// Use $natural: -1 (reverse insertion order on capped system.profile) to avoid an
		// unindexed in-memory ts sort, pushing {ts: {$gte: minCutoff}} server-side when supported
		// so older entries are not re-transferred on every poll. When draining through a pooled
		// client without direct connections, try `find` via RunCommandRaw so enable and drain
		// target the same primary member, falling back to FindRaw on legacy servers (2.6/3.0).
		var (
			docs             [][]byte
			err              error
			usedServerFilter bool
			cmdTruncated     bool
		)
		pctx, pcancel := context.WithTimeout(ctx, 10*time.Second)
		if usePrimaryCmd {
			docs, usedServerFilter, cmdTruncated, err = findSystemProfileViaCommand(pctx, client, dbName, minCutoff, limitPerDB)
		}
		if !usePrimaryCmd || err != nil {
			usedServerFilter = false
			cmdTruncated = false
			if !minCutoff.IsZero() {
				if ff, ok := client.(mongoclient.FilteredFinder); ok {
					filter := []mongoclient.KV{
						{Key: "ts", Value: []mongoclient.KV{{Key: "$gte", Value: minCutoff}}},
					}
					docs, err = ff.FindRawWithFilter(pctx, dbName, "system.profile", filter, "$natural", true, limitPerDB)
					usedServerFilter = true
				}
			}
			if !usedServerFilter {
				docs, err = client.FindRaw(pctx, dbName, "system.profile", "$natural", true, limitPerDB)
			}
		}
		pcancel()
		if err != nil {
			continue
		}
		selfCounters.add(nodeID, 1, int64(len(docs)))

		// Copy boundary-millisecond seen counts so we deduplicate already-processed ops at prevTS
		// without dropping concurrent ops sharing that exact millisecond.
		remainingSeenAtPrev := make(map[string]int)
		if prevWM != nil && len(prevWM.seenAtTS) > 0 {
			for fp, cnt := range prevWM.seenAtTS {
				remainingSeenAtPrev[fp] = cnt
			}
		}

		var earliestTS, latestTS time.Time
		seenAtLatest := make(map[string]int)
		sawPreCapture := false
		for _, rawDoc := range docs {
			doc := bsonRawToMap(bson.Raw(rawDoc))
			if doc == nil {
				continue
			}
			if isCollectorClientOp(doc) {
				continue
			}
			ts, hasTS := extractDocTimestamp(doc["ts"])
			if hasTS {
				if !captureStart.IsZero() && ts.Before(captureStart) {
					sawPreCapture = true
					continue
				}
				if earliestTS.IsZero() || ts.Before(earliestTS) {
					earliestTS = ts
				}
				if latestTS.IsZero() || ts.After(latestTS) {
					latestTS = ts
					seenAtLatest = map[string]int{profileDocFingerprint(rawDoc): 1}
				} else if ts.Equal(latestTS) {
					seenAtLatest[profileDocFingerprint(rawDoc)]++
				}
				if !prevTS.IsZero() {
					if ts.Before(prevTS) {
						continue
					}
					if ts.Equal(prevTS) {
						fp := profileDocFingerprint(rawDoc)
						if remainingSeenAtPrev[fp] > 0 {
							remainingSeenAtPrev[fp]--
							continue
						}
					}
				}
			}
			if isFailedOp(doc) {
				continue
			}
			ns, _ := doc["ns"].(string)
			if strings.HasSuffix(ns, ".system.profile") || strings.HasPrefix(ns, "local.") || strings.HasPrefix(ns, "config.") {
				continue
			}
			op, _ := doc["op"].(string)
			plan, _ := doc["planSummary"].(string)
			cmd := extractProfileCommand(doc, op)
			if isMirroredReadCmd(cmd) {
				continue
			}
			origCmd, _ := doc["originatingCommand"].(map[string]any)
			redNS := ""
			if ns != "" {
				redNS = redactor.Namespace(ns)
			}
			acc.csAcc.recordCommand("system.profile", redNS, doc, cmd)
			if strings.Contains(strings.ToUpper(plan), "CHANGE_STREAM") {
				continue
			}
			if isChangeStreamCommand(cmd) || isChangeStreamCommand(origCmd) {
				continue
			}
			opType := inferProfileOpType(op, cmd)
			if opType == "" {
				continue
			}
			keysEx, hasKeys := jsonInt64Ok(doc["keysExamined"])
			if !hasKeys {
				// MongoDB 2.6/3.0 used nscanned prior to keysExamined in 3.2.
				keysEx = jsonInt64(doc["nscanned"])
			}
			docsEx, hasDocs := jsonInt64Ok(doc["docsExamined"])
			if !hasDocs {
				// MongoDB 2.6/3.0 used nscannedObjects prior to docsExamined in 3.2.
				docsEx, hasDocs = jsonInt64Ok(doc["nscannedObjects"])
			}
			docsRet := jsonInt64(doc["nreturned"])
			if opType == "bulkWrite" && (ns == "" || strings.HasPrefix(ns, "admin.")) {
				if bwNS := extractBulkWriteNamespace(cmd); bwNS != "" {
					ns = bwNS
					redNS = redactor.Namespace(ns)
				}
			}
			if strings.HasPrefix(ns, "admin.") && opType != "bulkWrite" {
				continue
			}

			acc.recordParsedOpWithDocsKnown(opType, ns, redNS, plan, cmd, doc, keysEx, docsEx, docsRet, hasDocs, redactor)
		}

		// Flag ProfileCollectionWrapped ONLY when entries were actually missed:
		//   1. Hit limitPerDB or cursor truncation without reaching older-than-minCutoff history, OR
		//   2. Had a prior watermark prevTS and even the oldest remaining entry is strictly
		//      newer than prevTS (meaning the capped buffer evicted prevTS between drains).
		if (cmdTruncated || (limitPerDB > 0 && int64(len(docs)) >= limitPerDB)) && !sawPreCapture &&
			(usedServerFilter || minCutoff.IsZero() || earliestTS.IsZero() || !earliestTS.Before(minCutoff)) {
			acc.summary.ProfileCollectionWrapped = true
		}
		if !prevTS.IsZero() && !earliestTS.IsZero() && earliestTS.After(prevTS) {
			acc.summary.ProfileCollectionWrapped = true
		}
		if watermarks != nil && !latestTS.IsZero() {
			if latestTS.After(prevTS) {
				watermarks[wmKey] = &profileWatermark{
					ts:       latestTS,
					seenAtTS: seenAtLatest,
				}
			} else if latestTS.Equal(prevTS) {
				watermarks[wmKey] = &profileWatermark{
					ts:       prevTS,
					seenAtTS: seenAtLatest,
				}
			}
		}
	}
}

func sampleCurrentOpAcrossClientsForDBs(ctx context.Context, clients []mongoclient.Client, targetDBSet map[string]bool, acc *queryProfileAccumulator, redactor *anonymize.Redactor) {
	for _, c := range clients {
		if c == nil {
			continue
		}
		if ctx.Err() != nil {
			return
		}
		sampleCurrentOpIntoForDBs(ctx, c, targetDBSet, acc, redactor)
	}
}

func sampleCurrentOpIntoForDBs(ctx context.Context, client mongoclient.Client, targetDBSet map[string]bool, acc *queryProfileAccumulator, redactor *anonymize.Redactor) {
	cctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()

	var opMaps []map[string]any

	// 1. Preferred: $currentOp aggregation stage (MongoDB 3.6-9.0+).
	docs, err := client.AggregateRaw(cctx, "admin", "", [][]mongoclient.KV{
		{{Key: "$currentOp", Value: []mongoclient.KV{
			{Key: "allUsers", Value: true},
			{Key: "idleConnections", Value: false},
		}}},
	})
	if err == nil {
		for _, raw := range docs {
			if m := bsonRawToMap(bson.Raw(raw)); m != nil {
				opMaps = append(opMaps, m)
			}
		}
	} else {
		// 2. Fallback: legacy admin currentOp command (MongoDB 2.6-3.4).
		raw, cerr := client.RunCommandRaw(cctx, "admin", []mongoclient.KV{
			{Key: "currentOp", Value: 1},
			{Key: "active", Value: true},
		})
		if cerr != nil {
			return
		}
		topDoc := bsonRawToMap(bson.Raw(raw))
		if inprog, ok := topDoc["inprog"].([]any); ok {
			for _, item := range inprog {
				if m, ok := item.(map[string]any); ok {
					opMaps = append(opMaps, m)
				}
			}
		}
	}

	for _, opDoc := range opMaps {
		if isCollectorClientOp(opDoc) {
			continue
		}
		ns, _ := opDoc["ns"].(string)
		if strings.HasSuffix(ns, ".system.profile") || strings.HasPrefix(ns, "local.") || strings.HasPrefix(ns, "config.") {
			continue
		}
		if len(targetDBSet) > 0 && ns != "" && !strings.HasPrefix(ns, "admin.") && !namespaceMatchesTargetDBs(ns, targetDBSet) {
			continue
		}
		op, _ := opDoc["op"].(string)
		plan, _ := opDoc["planSummary"].(string)
		cmd := extractProfileCommand(opDoc, op)
		if isMirroredReadCmd(cmd) {
			continue
		}
		origCmd, _ := opDoc["originatingCommand"].(map[string]any)
		redNS := ""
		if ns != "" {
			redNS = redactor.Namespace(ns)
		}
		acc.csAcc.recordCommand("currentOp", redNS, opDoc, cmd)
		if ns == "" || strings.HasPrefix(ns, "admin.") || strings.Contains(strings.ToUpper(plan), "CHANGE_STREAM") || isChangeStreamCommand(cmd) || isChangeStreamCommand(origCmd) {
			continue
		}
		opType := inferProfileOpType(op, cmd)
		if opType == "" {
			continue
		}
		acc.recordParsedOpWithDocsKnown(opType, ns, redNS, plan, cmd, opDoc, 0, 0, 0, false, redactor)
	}
}

// bsonRawToMap recursively converts a raw BSON document into nested Go map[string]any / []any
// values so command subdocuments (e.g., system.profile command.filter, command.q, command.pipeline)
// are never lost as bson.D slices during type assertions.
func bsonRawToMap(raw bson.Raw) map[string]any {
	if len(raw) == 0 {
		return nil
	}
	elems, err := raw.Elements()
	if err != nil {
		return nil
	}
	out := make(map[string]any, len(elems))
	for _, e := range elems {
		out[e.Key()] = bsonRawValueToGo(e.Value())
	}
	return out
}

func bsonRawValueToGo(val bson.RawValue) any {
	switch val.Type {
	case bson.TypeEmbeddedDocument:
		return bsonRawToMap(val.Document())
	case bson.TypeArray:
		vals, err := val.Array().Values()
		if err != nil {
			return nil
		}
		arr := make([]any, 0, len(vals))
		for _, v := range vals {
			arr = append(arr, bsonRawValueToGo(v))
		}
		return arr
	case bson.TypeNull:
		return nil
	case bson.TypeDateTime:
		return val.Time()
	case bson.TypeString:
		return val.StringValue()
	case bson.TypeInt32:
		return val.Int32()
	case bson.TypeInt64:
		return val.Int64()
	case bson.TypeDouble:
		return val.Double()
	case bson.TypeBoolean:
		return val.Boolean()
	case bson.TypeObjectID:
		return val.ObjectID().Hex()
	default:
		return val.String()
	}
}
