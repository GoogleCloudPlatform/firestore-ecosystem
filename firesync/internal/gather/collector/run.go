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

// Package collector gathers read-only, zero-PII MongoDB topology, storage, index,
// BSON structural shape, serverStatus, query-profile, and Change Stream telemetry.
package collector

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/mongoclient"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/scanner"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/gather/schema"
)

const profileCheckpointInterval = 10 * time.Minute

// Options controls live read-only workload data collection from a source MongoDB deployment.
type Options struct {
	URI                    string
	Databases              []string
	ExcludeDatabases       []string
	Label                  string
	WindowWeightHours      float64
	Duration               time.Duration
	PollInterval           time.Duration
	SampleDocsPerColl      int
	DisableDocSampling     bool // Explicit opt-out (--sample-docs 0) without breaking zero-value Options default
	MaxSampleTime          time.Duration
	EnableProfiler         bool    // Strictly opt-in; read-only by default
	ProfilerSampleRate     float64 // e.g. 0.02 (2% sample at slowms=0)
	EnableChangeStreams    bool    // Duty-cycled bursts enabled by default
	WatchBurstDuration     time.Duration
	WatchBurstInterval     time.Duration
	WatchMaxEventsPerBurst int
	WatchFullDoc           bool   // Opt-in only; default avoids extra lookup load
	LogFilePath            string // Optional offline mongodb.gz / slow-query log file
	SourceDir              string // Strictly OPTIONAL static source code directory
	AnonymizeNames         bool
	AnonymizeSalt          string
	CheckpointPath         string
	OutputPath             string
	ToolVersion            string
	AllowInsecureTransport bool
	LogWriter              io.Writer                 // Optional writer for non-fatal runtime warnings (defaults to os.Stderr)
	ErrWriter              io.Writer                 // Optional writer for critical errors such as failed profiler restoration (defaults to LogWriter, else os.Stderr)
	Connector              mongoclient.ConnectorFunc // Optional driver connector override (defaults to mongoclient.Connect)
}

func logWriterOf(w io.Writer) io.Writer {
	if w != nil {
		return w
	}
	return os.Stderr
}

func errWriterOf(errW, logW io.Writer) io.Writer {
	if errW != nil {
		return errW
	}
	return logWriterOf(logW)
}

func profilerStatePathFor(opts Options) string {
	if !opts.EnableProfiler {
		return ""
	}
	if opts.CheckpointPath != "" {
		return opts.CheckpointPath + ".profiler_state.json"
	}
	if opts.OutputPath != "" {
		return opts.OutputPath + ".profiler_state.json"
	}
	return ""
}

func normalizeOptions(opts Options) (Options, error) {
	if opts.URI == "" {
		return opts, fmt.Errorf("--uri is required")
	}
	if opts.EnableProfiler && opts.LogFilePath != "" {
		return opts, fmt.Errorf("--enable-profiler and --mongo-log-file cannot be used together (choose live profiling or offline log parsing)")
	}
	if opts.Duration < 0 {
		return opts, fmt.Errorf("--duration must be >= 0")
	}
	if math.IsNaN(opts.WindowWeightHours) || math.IsInf(opts.WindowWeightHours, 0) || opts.WindowWeightHours < 0 {
		return opts, fmt.Errorf("--window-weight-hours must be a finite number >= 0")
	}
	if math.IsNaN(opts.ProfilerSampleRate) || math.IsInf(opts.ProfilerSampleRate, 0) {
		return opts, fmt.Errorf("--profiler-sample-rate must be a finite number in (0, 1.0]")
	}
	if opts.SampleDocsPerColl < 0 {
		return opts, fmt.Errorf("--sample-docs must be >= 0")
	}
	if opts.PollInterval <= 0 {
		opts.PollInterval = 30 * time.Second
	}
	if opts.SampleDocsPerColl == 0 && !opts.DisableDocSampling {
		opts.SampleDocsPerColl = 200
	}
	if opts.MaxSampleTime <= 0 {
		opts.MaxSampleTime = 10 * time.Second
	}
	if opts.WatchBurstDuration <= 0 {
		opts.WatchBurstDuration = 30 * time.Second
	}
	if opts.WatchBurstInterval <= 0 {
		opts.WatchBurstInterval = 1 * time.Hour
	}
	if opts.WatchMaxEventsPerBurst <= 0 {
		opts.WatchMaxEventsPerBurst = 5000
	}
	if opts.ProfilerSampleRate <= 0 || opts.ProfilerSampleRate > 1.0 {
		opts.ProfilerSampleRate = 0.02
	}
	if opts.Label == "" {
		opts.Label = "continuous"
	}
	if opts.Connector == nil {
		opts.Connector = mongoclient.Connect
	}
	return opts, nil
}

func disconnectWithTimeout(c mongoclient.Client) {
	if c == nil {
		return
	}
	dctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = c.Disconnect(dctx)
}

func registerSensitivePath(tokens map[string]string, redactor *anonymize.Redactor, rawPath string) {
	if rawPath == "" || !redactor.Enabled() {
		return
	}
	clean := filepath.Clean(rawPath)
	red := redactor.Path(clean)
	// Avoid registering punctuation-only relative paths like "." or ".." or "/" that would
	// match generic characters inside sentences, decimals, or redacted namespaces.
	isTrivial := func(p string) bool {
		return p == "" || p == "." || p == ".." || p == "/" || p == `\`
	}
	if !isTrivial(rawPath) {
		tokens[rawPath] = red
	}
	if !isTrivial(clean) {
		tokens[clean] = red
	}
	if abs, err := filepath.Abs(clean); err == nil && !isTrivial(abs) {
		tokens[abs] = red
	}
}

// validateInputsBeforeCapture verifies local input/output paths before spending a capture window.
func validateInputsBeforeCapture(opts Options) error {
	if opts.LogFilePath != "" {
		f, err := os.Open(filepath.Clean(opts.LogFilePath))
		if err != nil {
			return fmt.Errorf("open --mongo-log-file %q: %w", opts.LogFilePath, err)
		}
		_ = f.Close()
	}
	if opts.SourceDir != "" {
		fi, err := os.Stat(filepath.Clean(opts.SourceDir))
		if err != nil {
			return fmt.Errorf("stat --source-dir %q: %w", opts.SourceDir, err)
		}
		if !fi.IsDir() {
			return fmt.Errorf("--source-dir %q is not a directory", opts.SourceDir)
		}
	}
	if opts.OutputPath != "" {
		cleanOut := filepath.Clean(opts.OutputPath)
		dir := filepath.Dir(cleanOut)
		if dir != "" && dir != "." {
			if err := os.MkdirAll(dir, 0o750); err != nil {
				return fmt.Errorf("create output directory %q: %w", dir, err)
			}
		} else {
			dir = "."
		}
		probe, err := os.CreateTemp(dir, ".firesync-gather-probe-*.tmp")
		if err != nil {
			return fmt.Errorf("output directory %q is not writable: %w", dir, err)
		}
		probePath := probe.Name()
		_ = probe.Close()
		_ = os.Remove(probePath)
	}
	if statePath := profilerStatePathFor(opts); statePath != "" {
		if _, err := os.Stat(statePath); err == nil {
			return fmt.Errorf("leftover profiler state file %q exists from a previously interrupted run; refusing to overwrite original profiler baseline. Run `firesync gather restore-profiler --from %s` and remove the file before re-running with --enable-profiler", statePath, statePath)
		} else if !os.IsNotExist(err) {
			return fmt.Errorf("stat profiler state file %q: %w", statePath, err)
		}
	}
	return nil
}

// Run executes the production-safe, zero-PII MongoDB workload capture pass.
func Run(ctx context.Context, opts Options) (*schema.WorkloadCapture, error) {
	opts, err := normalizeOptions(opts)
	if err != nil {
		return nil, err
	}
	if err := validateInputsBeforeCapture(opts); err != nil {
		return nil, err
	}

	redactor := anonymize.New(opts.AnonymizeNames, opts.AnonymizeSalt)

	transportWarn, err := mongoclient.ValidateTransportSecurity(opts.URI, opts.AllowInsecureTransport)
	if err != nil {
		return nil, err
	}

	// Connect with secondaryPreferred so production primaries are shielded from read load.
	connCtx, connCancel := context.WithTimeout(ctx, 10*time.Second)
	client, err := opts.Connector(connCtx, mongoclient.ConnectOptions{
		URI:                    opts.URI,
		AppName:                "firesync-gather-readonly",
		AllowInsecureTransport: opts.AllowInsecureTransport,
		ServerSelectionTimeout: 10 * time.Second,
	})
	connCancel()
	if err != nil {
		return nil, fmt.Errorf("connect MongoDB (%s): %w", anonymize.ScrubURI(opts.URI), err)
	}
	defer disconnectWithTimeout(client)

	pingCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	err = client.Ping(pingCtx)
	cancel()
	if err != nil {
		return nil, fmt.Errorf("ping MongoDB (%s): %w", anonymize.ScrubURI(opts.URI), err)
	}

	toolVer := opts.ToolVersion
	if toolVer == "" {
		toolVer = mongoclient.CurrentDriverInfo().Summary()
	}
	capture := &schema.WorkloadCapture{
		SchemaVersion:     schema.CurrentSchemaVersion,
		ToolVersion:       toolVer,
		GeneratedAt:       time.Now().UTC(),
		Label:             opts.Label,
		WindowWeightHours: opts.WindowWeightHours,
		Anonymized:        opts.AnonymizeNames,
	}

	// 1. Discover topology and attempt direct node connections for multi-node serverStatus fan-out.
	meta, discoveredNodes, topoWarnings := DiscoverTopology(ctx, opts.URI, client)
	rawReplicaSetName := meta.ReplicaSetName
	if redactor.Enabled() && meta.ReplicaSetName != "" {
		meta.ReplicaSetName = redactor.ReplicaSet(meta.ReplicaSetName)
	}
	capture.Cluster = meta
	if transportWarn != "" {
		capture.Warnings = append(capture.Warnings, transportWarn)
	}
	capture.Warnings = append(capture.Warnings, topoWarnings...)
	if redactor.UsingRandomSalt() {
		capture.Warnings = append(capture.Warnings,
			"Name anonymization is using a random per-run salt; pass a fixed --anonymize-salt across multi-window runs or resumed checkpoints so hashed names align.")
	}

	profilerStatePath := profilerStatePathFor(opts)
	sensitiveTokens := make(map[string]string)
	if redactor.Enabled() {
		if rawReplicaSetName != "" {
			sensitiveTokens[rawReplicaSetName] = meta.ReplicaSetName
		}
		registerSensitivePath(sensitiveTokens, redactor, opts.LogFilePath)
		registerSensitivePath(sensitiveTokens, redactor, opts.SourceDir)
		registerSensitivePath(sensitiveTokens, redactor, opts.CheckpointPath)
		registerSensitivePath(sensitiveTokens, redactor, opts.OutputPath)
		registerSensitivePath(sensitiveTokens, redactor, profilerStatePath)
		for _, seed := range extractURISeedHosts(opts.URI) {
			registerSensitiveHost(sensitiveTokens, redactor, seed)
		}
		for _, n := range discoveredNodes {
			registerSensitiveHost(sensitiveTokens, redactor, n.Host)
		}
	}

	logOut := logWriterOf(opts.LogWriter)
	errOut := errWriterOf(opts.ErrWriter, opts.LogWriter)

	var cpWriter *checkpointWriter
	var cpWarnedOnce bool
	var capMu sync.Mutex
	appendCheckpointLocked := func(rec schema.CheckpointRecord) {
		if cpWriter == nil {
			return
		}
		if cerr := cpWriter.append(rec); cerr != nil && !cpWarnedOnce {
			cpWarnedOnce = true
			msg := redactor.SanitizeWarning(fmt.Sprintf("Checkpoint write failed: %v", cerr), sensitiveTokens)
			capture.Warnings = append(capture.Warnings, msg)
			fmt.Fprintf(logOut, "[firesync gather] WARNING: %s\n", msg)
		}
	}
	warningIdx := make(map[string]int)
	warningCounts := make(map[string]int)
	addWarning := func(w string) {
		if w == "" {
			return
		}
		capMu.Lock()
		sanitized := redactor.SanitizeWarning(w, sensitiveTokens)
		if idx, seen := warningIdx[sanitized]; seen {
			warningCounts[sanitized]++
			capture.Warnings[idx] = fmt.Sprintf("%s (repeated %dx)", sanitized, warningCounts[sanitized])
			capMu.Unlock()
			return
		}
		warningIdx[sanitized] = len(capture.Warnings)
		warningCounts[sanitized] = 1
		capture.Warnings = append(capture.Warnings, sanitized)
		appendCheckpointLocked(schema.CheckpointRecord{
			RecordType: "warnings",
			RecordedAt: time.Now().UTC(),
			Warnings:   []string{sanitized},
		})
		capMu.Unlock()
	}

	nodeClients := make(map[string]mongoclient.Client)
	nodeRoles := make(map[string]string)
	nodeShards := make(map[string]string)
	nodeRawHosts := make(map[string]string)
	unreachableNodes := 0
	unreachableDataNodes := 0
	for _, n := range discoveredNodes {
		if n.Host == "" {
			continue
		}
		if dc, derr := connectDirectNodeWith(ctx, opts.URI, n.Host, opts.AllowInsecureTransport, opts.Connector); derr == nil {
			verifiedRole := verifyDirectNodeRole(ctx, dc, n.Role)
			if verifiedRole == "arbiter" {
				disconnectWithTimeout(dc)
				continue
			}
			nodeID := redactor.Node(n.Host)
			nodeClients[nodeID] = dc
			nodeRoles[nodeID] = verifiedRole
			nodeRawHosts[nodeID] = n.Host
			if n.ShardID != "" {
				nodeShards[nodeID] = n.ShardID
			}
			capture.Cluster.NodesDiscovered = append(capture.Cluster.NodesDiscovered, nodeID)
		} else {
			unreachableNodes++
			role := strings.ToLower(strings.TrimSpace(n.Role))
			if role != "mongos" && role != "arbiter" {
				unreachableDataNodes++
			}
			addWarning(fmt.Sprintf("Direct connection to node %s failed (%v); counters from this member will be missing.", redactor.Node(n.Host), derr))
		}
	}
	// On sharded clusters where direct shard connections failed, connect directly to each
	// mongos router (URI seeds and active config.mongos) under its own node_id rather than
	// polling a pooled multi-router client under a single node_id.
	if meta.TopologyType == "sharded" && !hasDirectShardNode(nodeRoles) {
		for _, mh := range discoverMongosHosts(ctx, opts.URI, client) {
			if redactor.Enabled() {
				registerSensitiveHost(sensitiveTokens, redactor, mh)
			}
			nodeID := redactor.Node(mh)
			if _, exists := nodeClients[nodeID]; exists {
				continue
			}
			if dc, derr := connectDirectNodeWith(ctx, opts.URI, mh, opts.AllowInsecureTransport, opts.Connector); derr == nil {
				verifiedRole := verifyDirectNodeRole(ctx, dc, "mongos")
				if verifiedRole == "arbiter" {
					disconnectWithTimeout(dc)
					continue
				}
				if verifiedRole == "uri-endpoint" || verifiedRole == "" {
					verifiedRole = "mongos"
				}
				nodeClients[nodeID] = dc
				nodeRoles[nodeID] = verifiedRole
				nodeRawHosts[nodeID] = mh
				capture.Cluster.NodesDiscovered = append(capture.Cluster.NodesDiscovered, nodeID)
			}
		}
	}
	capture.Cluster.NodesUnreachable = unreachableNodes
	defer func() {
		for _, nc := range nodeClients {
			if nc == client {
				continue
			}
			disconnectWithTimeout(nc)
		}
	}()
	pooledFallback := false
	if len(nodeClients) == 0 {
		pooledFallback = true
		nodeID := redactor.Node("primary-uri-endpoint")
		nodeClients[nodeID] = client
		endpointRole := "uri-endpoint"
		switch meta.TopologyType {
		case "sharded":
			endpointRole = "mongos"
		case "standalone":
			endpointRole = "standalone"
		case "replicaset":
			endpointRole = verifyDirectNodeRole(ctx, client, "uri-endpoint")
		}
		nodeRoles[nodeID] = endpointRole
		capture.Cluster.NodesDiscovered = []string{nodeID}
		if len(discoveredNodes) > 1 {
			addWarning(fmt.Sprintf("Direct connections to %d replica-set/shard members were blocked; serverStatus reflects only the connected endpoint. Consider running against each member or supplying Atlas logs.", len(discoveredNodes)))
		}
	} else if meta.TopologyType == "sharded" && len(discoveredNodes) > 1 && !hasDirectShardNode(nodeRoles) {
		addWarning(fmt.Sprintf("Direct connections to %d shard members were blocked; serverStatus reflects only reachable mongos router(s).", len(discoveredNodes)-1))
	}

	// 1b. Measure oplog retention window on replica sets and reachable shard members, and inspect
	//     MongoDB 6.0+ changeStreamOptions cluster parameter (read-only, best-effort).
	oplogSec, oplogWarn := collectOplogWindowSeconds(ctx, capture.Cluster.TopologyType, client, nodeClients, nodeRoles, nodeShards)
	capture.Cluster.OplogWindowSeconds = oplogSec
	if oplogWarn != "" {
		capture.Warnings = append(capture.Warnings, oplogWarn)
	}
	capture.Cluster.PreAndPostImagesExpireAfterSeconds = collectChangeStreamExpireAfterSeconds(ctx, client, nodeClients, nodeRoles)

	// 2. Discover target databases.
	targetDBs, err := discoverDatabases(ctx, client, opts.Databases, opts.ExcludeDatabases)
	if err != nil {
		return nil, fmt.Errorf("list databases: %w", err)
	}
	targetDBSet := make(map[string]bool, len(targetDBs))
	for _, d := range targetDBs {
		targetDBSet[d] = true
		redDB := redactor.DB(d)
		capture.Cluster.DatabasesScanned = append(capture.Cluster.DatabasesScanned, redDB)
		if redactor.Enabled() {
			sensitiveTokens[d] = redDB
		}
	}

	// Sanitize any early topology warnings (and scrub embedded URIs even if not anonymizing)
	// before writing the header checkpoint.
	for i, w := range capture.Warnings {
		capture.Warnings[i] = redactor.SanitizeWarning(w, sensitiveTokens)
	}

	if opts.CheckpointPath != "" {
		cpWriter, err = newCheckpointWriter(opts.CheckpointPath)
		if err != nil {
			return nil, fmt.Errorf("open checkpoint file %q: %w", opts.CheckpointPath, err)
		}
		defer cpWriter.close()
		capMu.Lock()
		appendCheckpointLocked(schema.CheckpointRecord{
			RecordType: "header",
			RecordedAt: time.Now().UTC(),
			Header:     capture,
		})
		capMu.Unlock()
	}

	// 3. Collect storage stats, indexes, $indexStats, and bounded $sample BSON structural shapes
	//    BEFORE enabling system.profile so the collector's own $sample/$collStats/$indexStats
	//    commands never pollute query profiling or inflate COLLSCAN counts on cold collections.
	var directDataClients []mongoclient.Client
	if !pooledFallback {
		for id, nc := range nodeClients {
			role := strings.ToLower(strings.TrimSpace(nodeRoles[id]))
			if nc != nil && role != "arbiter" && role != "mongos" {
				directDataClients = append(directDataClients, nc)
			}
		}
	}
	allDataNodesReachable := unreachableDataNodes == 0
	colls, rawCollNameMap, rawKeyFieldsByNSIdx, collWarnings := collectCollectionsWithNodes(ctx, client, directDataClients, allDataNodesReachable, capture.Cluster.TopologyType, targetDBs, opts, redactor)
	if redactor.Enabled() {
		for rawNS, redNS := range rawCollNameMap {
			sensitiveTokens[rawNS] = redNS
			if dot := strings.IndexByte(rawNS, '.'); dot > 0 && dot < len(rawNS)-1 {
				rawColl := rawNS[dot+1:]
				if rdot := strings.IndexByte(redNS, '.'); rdot > 0 && rdot < len(redNS)-1 {
					sensitiveTokens[rawColl] = redNS[rdot+1:]
				}
			}
		}
	}
	capture.Collections = colls
	for _, w := range collWarnings {
		addWarning(w)
	}
	csUsageAcc := newChangeStreamUsageAccumulator()
	for _, c := range colls {
		if c.HasPreAndPostImages {
			// c.Database and c.Collection are already redacted by collectCollections.
			csUsageAcc.recordPrePostCollection(c.Database + "." + c.Collection)
		}
	}
	if cpWriter != nil {
		// Emit one JSONL line per collection to stay well below line-scanner memory bounds on
		// large multi-hundred-collection deployments.
		capMu.Lock()
		now := time.Now().UTC()
		for i := range colls {
			cCopy := colls[i]
			appendCheckpointLocked(schema.CheckpointRecord{
				RecordType: "collection",
				RecordedAt: now,
				Collection: &cCopy,
			})
		}
		capMu.Unlock()
	}

	profileClients, profileNodeIDs := selectProfileClientsWithIDs(nodeClients, nodeRoles, client)
	profileHosts := make([]string, len(profileNodeIDs))
	for i, nid := range profileNodeIDs {
		profileHosts[i] = nodeRawHosts[nid]
	}
	usePrimaryProfileCmd := pooledFallback && capture.Cluster.TopologyType == "replicaset"
	captureStart := time.Now().UTC()
	captureStartByClient := make(map[int]time.Time, len(profileClients))
	anchoredServerClock := false
	for idx, pc := range profileClients {
		if st, ok := fetchClientServerLocalTime(ctx, pc); ok {
			captureStartByClient[idx] = st
			if !anchoredServerClock {
				captureStart = st
				anchoredServerClock = true
			}
		}
	}

	currentOpAcc := newQueryProfileAccumulator("currentOp")
	profileAcc := newQueryProfileAccumulator("system.profile")

	// 4. Optionally enable sampled profiling (ONLY if explicitly passed --enable-profiler),
	//    recording previous state so it is ALWAYS restored on exit or SIGINT/SIGTERM/SIGHUP.
	//    When profiling is not toggled by this tool, probe {profile: -1} to detect pre-existing
	//    level-1 slow-query profiling (slowms > 0) or disabled profiling (level 0) so stale
	//    or incomplete system.profile entries are flagged with slow_query_log_only=true.
	profilerActive := false
	preExistingProfilerAnyActive := false
	if opts.EnableProfiler {
		restoreList, profWarnings, perr := enableSampledProfilers(ctx, profileClients, profileHosts, targetDBs, opts.ProfilerSampleRate, profilerStatePath, redactor)
		for _, w := range profWarnings {
			addWarning(w)
		}
		if perr != nil {
			return nil, perr
		}
		profilerActive = len(restoreList) > 0
		defer func() {
			if restoreProfilers(context.Background(), restoreList, errOut, profilerStatePath) {
				removePriorProfilerState(profilerStatePath)
			}
		}()
	} else if opts.LogFilePath == "" {
		slowOnly, anyActive := detectPreExistingProfilerState(ctx, profileClients, targetDBs)
		preExistingProfilerAnyActive = anyActive
		if slowOnly {
			profileAcc.summary.SlowQueryLogOnly = true
			addWarning("Detected pre-existing MongoDB level-1 profiler (slowms > 0); fast point lookups are under-represented in system.profile, so query shapes are flagged with slow_query_log_only=true.")
		}
	}

	// 5. Periodic serverStatus polling loop + non-blocking duty-cycled Change Stream bursts +
	//    periodic system.profile draining (to prevent 1 MiB capped wrap) / $currentOp fallback.
	deadline := time.Now().Add(opts.Duration)
	profileSelf := newProfileSelfCounters()
	lastSnapByNode := make(map[string]schema.NodeCounterSnapshot, len(nodeClients))
	takeSnapshot := func(sctx context.Context) {
		for nodeID, nc := range nodeClients {
			capMu.Lock()
			curRole := nodeRoles[nodeID]
			capMu.Unlock()
			snap, serr := sampleServerStatus(sctx, nc, nodeID, curRole)
			if serr != nil {
				addWarning(fmt.Sprintf("serverStatus failed on %s: %v", nodeID, serr))
				continue
			}
			capMu.Lock()
			if prev, ok := lastSnapByNode[nodeID]; ok && snap.UptimeSeconds < prev.UptimeSeconds {
				profileSelf.reset(nodeID)
			}
			selfQ, selfDocs := profileSelf.get(nodeID)
			snap = adjustSnapshotForProfileSelfQueries(snap, selfQ, selfDocs, lastSnapByNode[nodeID], lastSnapByNode[nodeID].NodeID != "")
			lastSnapByNode[nodeID] = snap
			if snap.Role != "" && snap.Role != nodeRoles[nodeID] {
				nodeRoles[nodeID] = snap.Role
			}
			capture.Snapshots = append(capture.Snapshots, snap)
			appendCheckpointLocked(schema.CheckpointRecord{
				RecordType: "snapshot",
				RecordedAt: snap.Timestamp,
				Snapshot:   &snap,
			})
			capMu.Unlock()
		}
	}

	takeSnapshot(ctx)
	topStartAt := time.Now()
	topStart := sampleTopStats(ctx, nodeClients, redactor)
	var latencyStart map[topNodeKey]collLatencyCounts
	if opts.Duration > 0 && len(topStart) == 0 {
		var latWarn string
		latencyStart, latWarn = sampleCollLatencyStatsAcrossClientsWithWarn(ctx, nodeClients, nodeRoles, client, capture.Collections, rawCollNameMap)
		if latWarn != "" {
			addWarning(latWarn)
		}
	}

	profileWatermarks := make(map[string]*profileWatermark)
	var lastProfileCheckpointAt time.Time
	drainSystemProfile := func(pctx context.Context, allowCheckpoint bool) {
		if opts.LogFilePath != "" {
			return
		}
		readSystemProfileAcrossClients(pctx, profileDrainConfig{
			clients:              profileClients,
			nodeIDs:              profileNodeIDs,
			dbs:                  targetDBs,
			limitPerDB:           3000,
			captureStart:         captureStart,
			captureStartByClient: captureStartByClient,
			watermarks:           profileWatermarks,
			acc:                  profileAcc,
			selfCounters:         profileSelf,
			redactor:             redactor,
			usePrimaryCmd:        usePrimaryProfileCmd,
		})
		if allowCheckpoint && cpWriter != nil && (profileAcc.summary.TotalSampledOps > 0 || profileAcc.summary.DMLTotalSampled > 0) {
			if lastProfileCheckpointAt.IsZero() || time.Since(lastProfileCheckpointAt) >= profileCheckpointInterval {
				lastProfileCheckpointAt = time.Now()
				profSnap := profileAcc.finalize()
				capMu.Lock()
				appendCheckpointLocked(schema.CheckpointRecord{
					RecordType: "query_profile",
					RecordedAt: time.Now().UTC(),
					QueryProf:  &profSnap,
				})
				capMu.Unlock()
			}
		}
	}

	var allowedBurstDBs map[string]bool
	if len(opts.Databases) > 0 || len(opts.ExcludeDatabases) > 0 {
		allowedBurstDBs = targetDBSet
	}

	var burstWG sync.WaitGroup
	var burstStateMu sync.Mutex
	burstRunning := false
	lastBurstAt := time.Time{}
	startBurstAsync := func() {
		if !opts.EnableChangeStreams {
			return
		}
		burstStateMu.Lock()
		if burstRunning {
			burstStateMu.Unlock()
			return
		}
		burstDur := opts.WatchBurstDuration
		if opts.Duration > 0 {
			remaining := time.Until(deadline)
			if remaining < 2*time.Second {
				burstStateMu.Unlock()
				return
			}
			if remaining < burstDur {
				burstDur = remaining
			}
		}
		if burstDur < 2*time.Second {
			burstStateMu.Unlock()
			return
		}
		burstRunning = true
		lastBurstAt = time.Now()
		burstStateMu.Unlock()

		burstWG.Add(1)
		go func(dur time.Duration) {
			defer burstWG.Done()
			defer func() {
				burstStateMu.Lock()
				burstRunning = false
				lastBurstAt = time.Now()
				burstStateMu.Unlock()
			}()
			burst, bwarn := runChangeStreamBurstWithConfig(ctx, burstProbeConfig{
				client:              client,
				profiles:            colls,
				rawToRedactedNS:     rawCollNameMap,
				rawKeyFieldsByNSIdx: rawKeyFieldsByNSIdx,
				burstDuration:       dur,
				maxEvents:           opts.WatchMaxEventsPerBurst,
				watchFullDoc:        opts.WatchFullDoc,
				redactor:            redactor,
				allowedDBs:          allowedBurstDBs,
			})
			if bwarn != "" {
				addWarning(bwarn)
			}
			if burst != nil {
				capMu.Lock()
				capture.ChangeStreamBursts = append(capture.ChangeStreamBursts, *burst)
				appendCheckpointLocked(schema.CheckpointRecord{
					RecordType: "changestream_burst",
					RecordedAt: time.Now().UTC(),
					CSBurst:    burst,
				})
				capMu.Unlock()
			}
		}(burstDur)
	}

	var lastCheckpointedCSUsage string
	checkpointCSUsage := func() {
		if cpWriter == nil {
			return
		}
		cur := csUsageAcc.finalize()
		if cur == nil {
			return
		}
		sigBytes, err := json.Marshal(cur)
		if err != nil {
			return
		}
		sig := string(sigBytes)
		if sig == lastCheckpointedCSUsage {
			return
		}
		lastCheckpointedCSUsage = sig
		capMu.Lock()
		appendCheckpointLocked(schema.CheckpointRecord{
			RecordType: "changestream_usage",
			RecordedAt: time.Now().UTC(),
			CSUsage:    cur,
		})
		capMu.Unlock()
	}

	// Sample open customer Change Stream cursors (including idle awaiting cursors) BEFORE starting
	// mongo-gather's own probe burst so we observe baseline concurrency cleanly.
	sampleCurrentOpChangeStreams(ctx, capture.Cluster.TopologyType, client, nodeClients, nodeRoles, csUsageAcc, redactor)
	checkpointCSUsage()

	if opts.EnableChangeStreams && opts.Duration >= 5*time.Second {
		startBurstAsync()
	}

	if opts.Duration > 0 {
		runPollingLoop(ctx, deadline, opts, profilerActive,
			func(pctx context.Context) { drainSystemProfile(pctx, false) },
			func(tctx context.Context) {
				takeSnapshot(tctx)
				if profilerActive && opts.LogFilePath == "" {
					drainSystemProfile(tctx, true)
				}
				if shouldSampleCurrentOp(profilerActive, opts.LogFilePath) {
					sampleCurrentOpAcrossClientsForDBs(tctx, profileClients, allowedBurstDBs, currentOpAcc, redactor)
				}
				burstStateMu.Lock()
				isBurstActive := burstRunning
				dueForBurst := opts.EnableChangeStreams && !burstRunning && time.Since(lastBurstAt) >= opts.WatchBurstInterval
				burstStateMu.Unlock()
				if !isBurstActive {
					sampleCurrentOpChangeStreams(tctx, capture.Cluster.TopologyType, client, nodeClients, nodeRoles, csUsageAcc, redactor)
					checkpointCSUsage()
				}
				if dueForBurst {
					startBurstAsync()
				}
			},
		)
	}

	if ctx.Err() != nil {
		if profilerActive {
			fmt.Fprintf(errOut, "[firesync gather] Signal received; finalizing capture and restoring MongoDB profiler settings (do not kill -9)...\n")
		} else {
			fmt.Fprintf(logOut, "[firesync gather] WARNING: signal received; finalizing capture early...\n")
		}
	}

	// Wait for any in-flight Change Stream burst goroutine to finish before aggregating bursts.
	burstWG.Wait()

	// Use independent per-step bounded contexts during finalization so one slow RPC cannot
	// starve final snapshots, top collection weights, or the final system.profile drain.
	if opts.Duration > 0 {
		snapFinCtx, snapFinCancel := context.WithTimeout(context.Background(), 15*time.Second)
		takeSnapshot(snapFinCtx)
		snapFinCancel()
	}
	csFinCtx, csFinCancel := context.WithTimeout(context.Background(), 10*time.Second)
	sampleCurrentOpChangeStreams(csFinCtx, capture.Cluster.TopologyType, client, nodeClients, nodeRoles, csUsageAcc, redactor)
	csFinCancel()

	topElapsed := time.Since(topStartAt)
	useAbsoluteTop := opts.Duration == 0 || topElapsed < 5*time.Second
	var topEnd map[topNodeKey]topCollCounts
	if !useAbsoluteTop {
		topFinCtx, topFinCancel := context.WithTimeout(context.Background(), 10*time.Second)
		topEnd = sampleTopStats(topFinCtx, nodeClients, redactor)
		topFinCancel()
	}
	var latencyEnd map[topNodeKey]collLatencyCounts
	if opts.Duration > 0 && len(latencyStart) > 0 {
		latFinCtx, latFinCancel := context.WithTimeout(context.Background(), 15*time.Second)
		latencyEnd = sampleCollLatencyStatsAcrossClients(latFinCtx, nodeClients, nodeRoles, client, capture.Collections, rawCollNameMap)
		latFinCancel()
	}

	applyChangeStreamIndexFrequencies(capture.Collections, capture.ChangeStreamBursts)

	// 6. Gather query execution telemetry from offline log file, system.profile, or $currentOp.
	if opts.LogFilePath != "" {
		logProf, logCS, lerr := parseMongoDBLogFileWithCSForDBs(opts.LogFilePath, redactor, targetDBs)
		if lerr != nil {
			addWarning(fmt.Sprintf("Failed to parse log file %q: %v", opts.LogFilePath, lerr))
		} else {
			capture.QueryProfile = logProf
			csUsageAcc.merge(logCS)
			if logProf.TotalSampledOps == 0 {
				addWarning(fmt.Sprintf("Log file %q yielded 0 slow-query entries (ensure slow-query logging is enabled on MongoDB; supports 4.4-9.0+ JSON logs and 2.6-4.2 plain-text slow-query logs).", opts.LogFilePath))
			} else {
				addWarning("Query profile was parsed from an offline MongoDB slow-query log (default slowms=100ms); fast point lookups are under-represented, so slow-query shapes are flagged with slow_query_log_only=true.")
			}
		}
	} else {
		profStart := captureStart
		profStartByClient := captureStartByClient
		if opts.Duration == 0 && !opts.EnableProfiler {
			profStart = time.Time{}
			profStartByClient = nil
		}
		profFinCtx, profFinCancel := context.WithTimeout(context.Background(), 15*time.Second)
		readSystemProfileAcrossClients(profFinCtx, profileDrainConfig{
			clients:              profileClients,
			nodeIDs:              profileNodeIDs,
			dbs:                  targetDBs,
			limitPerDB:           3000,
			captureStart:         profStart,
			captureStartByClient: profStartByClient,
			watermarks:           profileWatermarks,
			acc:                  profileAcc,
			selfCounters:         profileSelf,
			redactor:             redactor,
			usePrimaryCmd:        usePrimaryProfileCmd,
		})
		profFinCancel()
		profSum := profileAcc.finalize()
		csUsageAcc.merge(profileAcc.csAcc.finalize())
		csUsageAcc.merge(currentOpAcc.csAcc.finalize())
		if profSum.ProfileCollectionWrapped {
			addWarning("MongoDB system.profile capped collection wrapped or hit the per-drain limit during capture; query-shape ratios may under-represent part of the window. Consider increasing system.profile size or lowering --profiler-sample-rate.")
		}
		if !opts.EnableProfiler && !preExistingProfilerAnyActive && profSum.TotalSampledOps > 0 && !profSum.SlowQueryLogOnly {
			profSum.SlowQueryLogOnly = true
			addWarning("Read pre-existing system.profile entries while MongoDB profiling is currently disabled (level 0); entries may reflect a historical or slow-query session, so slow_query_log_only=true is set.")
		}
		if profSum.TotalSampledOps > 0 {
			capture.QueryProfile = profSum
		} else if currentOpAcc.summary.TotalSampledOps > 0 {
			capture.QueryProfile = currentOpAcc.finalize()
		} else {
			capture.QueryProfile = schema.QueryProfileCapture{Source: "none"}
			addWarning("No system.profile entries or active $currentOp queries observed; only aggregate serverStatus counters were captured. To include per-query execution plans, run with --enable-profiler (on Atlas M10+ or self-managed clusters) or pass --mongo-log-file <mongodb.gz>.")
		}
	}
	capture.ChangeStreamUsage = csUsageAcc.finalize()

	applyPerCollectionActivityWithMode(capture.Collections, topStart, topEnd, nodeRoles, latencyStart, latencyEnd, capture.QueryProfile, capture.ChangeStreamBursts, useAbsoluteTop)

	// 7. Strictly OPTIONAL static source-code operator inventory if --source-dir was explicitly provided.
	if opts.SourceDir != "" {
		scanSum, serr := scanner.ScanSourceDirRedacted(opts.SourceDir, 0, redactor)
		if serr != nil {
			addWarning(fmt.Sprintf("Source directory scan failed: %v", serr))
		} else {
			capture.SourceScan = scanSum
		}
	}

	// Final sanitization sweep over all warnings (scrubs embedded URIs unconditionally, and
	// hashes raw tokens when anonymization is enabled).
	capMu.Lock()
	for i, w := range capture.Warnings {
		capture.Warnings[i] = redactor.SanitizeWarning(w, sensitiveTokens)
	}
	if cpWriter != nil {
		now := time.Now().UTC()
		// Re-emit updated per-collection records carrying final ObservedReadOps, ObservedWriteOps,
		// and IndexUpdateFreq so JSONL checkpoint consumers have full parity with the final JSON.
		for i := range capture.Collections {
			cCopy := capture.Collections[i]
			appendCheckpointLocked(schema.CheckpointRecord{
				RecordType: "collection",
				RecordedAt: now,
				Collection: &cCopy,
			})
		}
		if capture.ChangeStreamUsage != nil {
			appendCheckpointLocked(schema.CheckpointRecord{
				RecordType: "changestream_usage",
				RecordedAt: now,
				CSUsage:    capture.ChangeStreamUsage,
			})
		}
		appendCheckpointLocked(schema.CheckpointRecord{
			RecordType: "query_profile",
			RecordedAt: now,
			QueryProf:  &capture.QueryProfile,
		})
		if capture.SourceScan != nil {
			appendCheckpointLocked(schema.CheckpointRecord{
				RecordType: "source_scan",
				RecordedAt: now,
				SourceScan: capture.SourceScan,
			})
		}
		if len(capture.Warnings) > 0 {
			appendCheckpointLocked(schema.CheckpointRecord{
				RecordType: "warnings",
				RecordedAt: now,
				Warnings:   capture.Warnings,
			})
		}
	}
	capMu.Unlock()

	if opts.OutputPath != "" {
		if err := WriteCaptureJSON(opts.OutputPath, capture); err != nil {
			return capture, fmt.Errorf("write capture output: %w", err)
		}
	}

	return capture, nil
}

func runPollingLoop(ctx context.Context, deadline time.Time, opts Options, profilerActive bool, onProfileDrain func(context.Context), onTick func(context.Context)) {
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return
	}
	deadlineTimer := time.NewTimer(remaining)
	defer deadlineTimer.Stop()

	ticker := time.NewTicker(opts.PollInterval)
	defer ticker.Stop()

	var profileTickerC <-chan time.Time
	if profilerActive && opts.LogFilePath == "" {
		drainEvery := profileDrainInterval(opts.PollInterval, opts.ProfilerSampleRate)
		if drainEvery > 0 && drainEvery < opts.PollInterval {
			pt := time.NewTicker(drainEvery)
			defer pt.Stop()
			profileTickerC = pt.C
		}
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-deadlineTimer.C:
			return
		case <-profileTickerC:
			onProfileDrain(ctx)
		case <-ticker.C:
			if !time.Now().Before(deadline) {
				return
			}
			onTick(ctx)
		}
	}
}

func hasDirectShardNode(nodeRoles map[string]string) bool {
	for _, role := range nodeRoles {
		r := strings.ToLower(strings.TrimSpace(role))
		if r != "" && r != "mongos" && r != "arbiter" {
			return true
		}
	}
	return false
}

// WriteCaptureJSON persists a WorkloadCapture atomically as compact JSON with 0600 permissions.
func WriteCaptureJSON(path string, capture *schema.WorkloadCapture) error {
	encoded, err := json.Marshal(capture)
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')
	return WriteFileAtomic(path, encoded)
}

// WriteFileAtomic writes encoded bytes to path via a 0600 temp file + fsync + atomic rename.
func WriteFileAtomic(path string, encoded []byte) error {
	cleanPath := filepath.Clean(path)
	dir := filepath.Dir(cleanPath)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			return err
		}
	} else {
		dir = "."
	}

	tmp, err := os.CreateTemp(dir, ".firesync-gather-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(encoded); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, cleanPath); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func registerSensitiveHost(tokens map[string]string, redactor *anonymize.Redactor, hostPort string) {
	h := strings.TrimSpace(hostPort)
	if h == "" {
		return
	}
	tokens[h] = redactor.Node(h)
	if host, _, err := net.SplitHostPort(h); err == nil && host != "" {
		tokens[host] = redactor.Node(host)
		if strings.Contains(host, ":") {
			bracketed := "[" + host + "]"
			tokens[bracketed] = redactor.Node(bracketed)
		}
	}
}

func extractURISeedHosts(rawURI string) []string {
	schemeEnd := strings.Index(rawURI, "://")
	if schemeEnd < 0 {
		return nil
	}
	rest := rawURI[schemeEnd+3:]
	if end := strings.IndexAny(rest, "/?"); end >= 0 {
		rest = rest[:end]
	}
	if at := strings.LastIndex(rest, "@"); at >= 0 {
		rest = rest[at+1:]
	}
	var out []string
	for _, part := range strings.Split(rest, ",") {
		if h := strings.TrimSpace(part); h != "" {
			out = append(out, h)
		}
	}
	return out
}
