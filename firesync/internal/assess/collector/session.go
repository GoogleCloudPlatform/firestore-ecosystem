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
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/mongoclient"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/scanner"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

// captureSession owns all mutable state for a single Run execution, replacing nested closures
// over shared local variables with cohesive lifecycle methods.
type captureSession struct {
	opts              Options
	redactor          *anonymize.Redactor
	transportWarn     string
	profilerStatePath string
	logOut            io.Writer
	errOut            io.Writer

	client          mongoclient.Client
	discoveredNodes []DiscoveredNode
	nodeClients     map[string]mongoclient.Client
	nodeRoles       map[string]string
	nodeShards      map[string]string
	nodeRawHosts    map[string]string
	pooledFallback  bool
	unreachableData int

	targetDBs       []string
	targetDBSet     map[string]bool
	allowedBurstDBs map[string]bool

	rawCollNameMap      map[string]string
	rawKeyFieldsByNSIdx map[string][]string

	profileClients       []mongoclient.Client
	profileNodeIDs       []string
	profileHosts         []string
	usePrimaryProfileCmd bool
	captureStart         time.Time
	captureStartByClient map[int]time.Time

	profilerActive               bool
	preExistingProfilerAnyActive bool

	currentOpAcc            *queryProfileAccumulator
	profileAcc              *queryProfileAccumulator
	csUsageAcc              *changeStreamUsageAccumulator
	profileSelf             *profileSelfCounters
	profileWatermarks       map[string]*profileWatermark
	lastProfileCheckpointAt time.Time
	lastSnapByNode          map[string]schema.NodeCounterSnapshot
	lastCheckpointedCSUsage string

	deadline       time.Time
	topStartAt     time.Time
	topStart       map[topNodeKey]topCollCounts
	topEnd         map[topNodeKey]topCollCounts
	useAbsoluteTop bool
	latencyStart   map[topNodeKey]collLatencyCounts
	latencyEnd     map[topNodeKey]collLatencyCounts

	burstWG      sync.WaitGroup
	burstStateMu sync.Mutex
	burstRunning bool
	lastBurstAt  time.Time

	capMu           sync.Mutex
	capture         *schema.WorkloadCapture
	capacitySamples []nodeCapacitySample
	sensitiveTokens map[string]string
	cpWriter        *checkpointWriter
	cpWarnedOnce    bool
	warnings        *warningSink
}

func newCaptureSession(opts Options) (*captureSession, error) {
	transportWarn, err := mongoclient.ValidateTransportSecurity(opts.URI, opts.AllowInsecureTransport)
	if err != nil {
		return nil, err
	}
	toolVer := opts.ToolVersion
	if toolVer == "" {
		toolVer = mongoclient.CurrentDriverInfo().Summary()
	}
	redactor := opts.Redactor
	if redactor == nil {
		redactor = anonymize.New(opts.AnonymizeNames, opts.AnonymizeSalt)
	}
	capture := &schema.WorkloadCapture{
		SchemaVersion:          schema.CurrentSchemaVersion,
		ToolVersion:            toolVer,
		GeneratedAt:            time.Now().UTC(),
		Label:                  opts.Label,
		WindowWeightHours:      opts.WindowWeightHours,
		Anonymized:             opts.AnonymizeNames,
		CompatibilityCollected: opts.CheckCompatibility,
	}
	s := &captureSession{
		opts:              opts,
		redactor:          redactor,
		transportWarn:     transportWarn,
		profilerStatePath: profilerStatePathFor(opts),
		logOut:            logWriterOf(opts.LogWriter),
		errOut:            errWriterOf(opts.ErrWriter, opts.LogWriter),
		nodeClients:       make(map[string]mongoclient.Client),
		nodeRoles:         make(map[string]string),
		nodeShards:        make(map[string]string),
		nodeRawHosts:      make(map[string]string),
		capture:           capture,
		sensitiveTokens:   make(map[string]string),
		currentOpAcc:      newQueryProfileAccumulatorWithOptions("currentOp", opts.CheckCompatibility),
		profileAcc:        newQueryProfileAccumulatorWithOptions("system.profile", opts.CheckCompatibility),
		csUsageAcc:        newChangeStreamUsageAccumulator(),
		profileSelf:       newProfileSelfCounters(),
		profileWatermarks: make(map[string]*profileWatermark),
	}
	s.warnings = newWarningSink(&s.capMu, s.capture, s.redactor, s.sensitiveTokens, s.appendCheckpointLocked)
	return s, nil
}

func (s *captureSession) appendCheckpointLocked(rec schema.CheckpointRecord) {
	if s.cpWriter == nil {
		return
	}
	if cerr := s.cpWriter.append(rec); cerr != nil && !s.cpWarnedOnce {
		s.cpWarnedOnce = true
		msg := s.redactor.SanitizeWarning(fmt.Sprintf("Checkpoint write failed: %v", cerr), s.sensitiveTokens)
		s.capture.Warnings = append(s.capture.Warnings, msg)
		fmt.Fprintf(s.logOut, "[firesync assess] WARNING: %s\n", msg)
	}
}

func (s *captureSession) connectBaseClient(ctx context.Context) error {
	// Connect with secondaryPreferred so production primaries are shielded from read load.
	connCtx, connCancel := context.WithTimeout(ctx, 10*time.Second)
	client, err := s.opts.Connector(connCtx, mongoclient.ConnectOptions{
		URI:                    s.opts.URI,
		AppName:                "firesync-assess-readonly",
		AllowInsecureTransport: s.opts.AllowInsecureTransport,
		ServerSelectionTimeout: 10 * time.Second,
	})
	connCancel()
	if err != nil {
		return fmt.Errorf("connect MongoDB (%s): %w", anonymize.ScrubURI(s.opts.URI), err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	err = client.Ping(pingCtx)
	cancel()
	if err != nil {
		disconnectWithTimeout(client)
		return fmt.Errorf("ping MongoDB (%s): %w", anonymize.ScrubURI(s.opts.URI), err)
	}
	s.client = client
	return nil
}

func (s *captureSession) discoverTopologyAndSeedTokens(ctx context.Context) {
	meta, discoveredNodes, topoWarnings := DiscoverTopology(ctx, s.opts.URI, s.client)
	rawReplicaSetName := meta.ReplicaSetName
	if s.redactor.Enabled() && meta.ReplicaSetName != "" {
		meta.ReplicaSetName = s.redactor.ReplicaSet(meta.ReplicaSetName)
	}
	s.capture.Cluster = meta
	s.discoveredNodes = discoveredNodes
	if s.transportWarn != "" {
		s.capture.Warnings = append(s.capture.Warnings, s.transportWarn)
	}
	s.capture.Warnings = append(s.capture.Warnings, topoWarnings...)
	if s.redactor.UsingRandomSalt() {
		s.capture.Warnings = append(s.capture.Warnings,
			"Name anonymization is using a random per-run salt; pass a fixed --anonymize-salt across multi-window runs or resumed checkpoints so hashed names align.")
	}

	if s.redactor.Enabled() {
		if rawReplicaSetName != "" {
			s.sensitiveTokens[rawReplicaSetName] = meta.ReplicaSetName
		}
		registerSensitivePath(s.sensitiveTokens, s.redactor, s.opts.LogFilePath)
		registerSensitivePath(s.sensitiveTokens, s.redactor, s.opts.SourceDir)
		registerSensitivePath(s.sensitiveTokens, s.redactor, s.opts.CheckpointPath)
		registerSensitivePath(s.sensitiveTokens, s.redactor, s.opts.OutputPath)
		registerSensitivePath(s.sensitiveTokens, s.redactor, s.profilerStatePath)
		for _, seed := range extractURISeedHosts(s.opts.URI) {
			registerSensitiveHost(s.sensitiveTokens, s.redactor, seed)
		}
		for _, n := range discoveredNodes {
			registerSensitiveHost(s.sensitiveTokens, s.redactor, n.Host)
		}
	}
}

func (s *captureSession) connectDirectNodes(ctx context.Context) {
	unreachableNodes := 0
	for _, n := range s.discoveredNodes {
		if n.Host == "" {
			continue
		}
		dc, derr := connectDirectNodeWith(ctx, s.opts.URI, n.Host, s.opts.AllowInsecureTransport, s.opts.Connector)
		if derr != nil {
			unreachableNodes++
			if parseNodeRole(n.Role).isDataBearing() {
				s.unreachableData++
			}
			s.warnings.add(fmt.Sprintf("Direct connection to node %s failed (%v); counters from this member will be missing.", s.redactor.Node(n.Host), derr))
			continue
		}
		verifiedRole := verifyDirectNodeRole(ctx, dc, n.Role)
		if parseNodeRole(verifiedRole).isArbiter() {
			disconnectWithTimeout(dc)
			continue
		}
		nodeID := s.redactor.Node(n.Host)
		s.nodeClients[nodeID] = dc
		s.nodeRoles[nodeID] = verifiedRole
		s.nodeRawHosts[nodeID] = n.Host
		if n.ShardID != "" {
			s.nodeShards[nodeID] = n.ShardID
		}
		s.capture.Cluster.NodesDiscovered = append(s.capture.Cluster.NodesDiscovered, nodeID)
	}

	if s.capture.Cluster.TopologyType == "sharded" && !hasDirectShardNode(s.nodeRoles) {
		s.connectDirectMongosRouters(ctx)
	}
	s.capture.Cluster.NodesUnreachable = unreachableNodes
	s.applyNodeFallbacks(ctx)
}

func (s *captureSession) connectDirectMongosRouters(ctx context.Context) {
	for _, mh := range discoverMongosHosts(ctx, s.opts.URI, s.client) {
		if s.redactor.Enabled() {
			registerSensitiveHost(s.sensitiveTokens, s.redactor, mh)
		}
		nodeID := s.redactor.Node(mh)
		if _, exists := s.nodeClients[nodeID]; exists {
			continue
		}
		dc, derr := connectDirectNodeWith(ctx, s.opts.URI, mh, s.opts.AllowInsecureTransport, s.opts.Connector)
		if derr != nil {
			continue
		}
		verifiedRole := verifyDirectNodeRole(ctx, dc, string(roleMongos))
		if parseNodeRole(verifiedRole).isArbiter() {
			disconnectWithTimeout(dc)
			continue
		}
		if verifiedRole == string(roleURIEndpoint) || verifiedRole == "" {
			verifiedRole = string(roleMongos)
		}
		s.nodeClients[nodeID] = dc
		s.nodeRoles[nodeID] = verifiedRole
		s.nodeRawHosts[nodeID] = mh
		s.capture.Cluster.NodesDiscovered = append(s.capture.Cluster.NodesDiscovered, nodeID)
	}
}

func (s *captureSession) applyNodeFallbacks(ctx context.Context) {
	topo := s.capture.Cluster.TopologyType
	if len(s.nodeClients) == 0 {
		s.pooledFallback = true
		nodeID := s.redactor.Node("primary-uri-endpoint")
		s.nodeClients[nodeID] = s.client
		endpointRole := string(roleURIEndpoint)
		switch topo {
		case "sharded":
			endpointRole = string(roleMongos)
		case "standalone":
			endpointRole = string(roleStandalone)
		case "replicaset":
			endpointRole = verifyDirectNodeRole(ctx, s.client, string(roleURIEndpoint))
		}
		s.nodeRoles[nodeID] = endpointRole
		s.capture.Cluster.NodesDiscovered = []string{nodeID}
		if len(s.discoveredNodes) > 1 {
			s.warnings.add(fmt.Sprintf("Direct connections to %d replica-set/shard members were blocked; serverStatus reflects only the connected endpoint. Consider running against each member or supplying Atlas logs.", len(s.discoveredNodes)))
		}
		return
	}
	if topo == "sharded" && len(s.discoveredNodes) > 1 && !hasDirectShardNode(s.nodeRoles) {
		s.warnings.add(fmt.Sprintf("Direct connections to %d shard members were blocked; serverStatus reflects only reachable mongos router(s).", len(s.discoveredNodes)-1))
	}
}

func (s *captureSession) disconnectDirectNodes() {
	for _, nc := range s.nodeClients {
		if nc == s.client {
			continue
		}
		disconnectWithTimeout(nc)
	}
}

func (s *captureSession) collectClusterOplogAndParams(ctx context.Context) {
	oplogSec, oplogWarn := collectOplogWindowSeconds(ctx, s.capture.Cluster.TopologyType, s.client, s.nodeClients, s.nodeRoles, s.nodeShards)
	s.capture.Cluster.OplogWindowSeconds = oplogSec
	if oplogWarn != "" {
		s.capture.Warnings = append(s.capture.Warnings, oplogWarn)
	}
	s.capture.Cluster.PreAndPostImagesExpireAfterSeconds = collectChangeStreamExpireAfterSeconds(ctx, s.client, s.nodeClients, s.nodeRoles)
}

func (s *captureSession) discoverTargetDatabases(ctx context.Context) error {
	targetDBs, err := discoverDatabases(ctx, s.client, s.opts.Databases, s.opts.ExcludeDatabases)
	if err != nil {
		return fmt.Errorf("list databases: %w", err)
	}
	s.targetDBs = targetDBs
	s.targetDBSet = make(map[string]bool, len(targetDBs))
	for _, d := range targetDBs {
		s.targetDBSet[d] = true
		redDB := s.redactor.DB(d)
		s.capture.Cluster.DatabasesScanned = append(s.capture.Cluster.DatabasesScanned, redDB)
		if s.redactor.Enabled() {
			s.sensitiveTokens[d] = redDB
		}
	}
	if len(s.opts.Databases) > 0 || len(s.opts.ExcludeDatabases) > 0 {
		s.allowedBurstDBs = s.targetDBSet
	}

	// Sanitize any early topology warnings (and scrub embedded URIs even if not anonymizing)
	// before writing the header checkpoint.
	s.capMu.Lock()
	s.warnings.sanitizeExistingLocked()
	s.capMu.Unlock()
	return nil
}

func (s *captureSession) openCheckpoint() error {
	if s.opts.CheckpointPath == "" {
		return nil
	}
	cpWriter, err := newCheckpointWriter(s.opts.CheckpointPath)
	if err != nil {
		return fmt.Errorf("open checkpoint file %q: %w", s.opts.CheckpointPath, err)
	}
	s.cpWriter = cpWriter
	s.capMu.Lock()
	s.appendCheckpointLocked(schema.CheckpointRecord{
		RecordType: "header",
		RecordedAt: time.Now().UTC(),
		Header:     s.capture,
	})
	s.capMu.Unlock()
	return nil
}

func (s *captureSession) closeCheckpoint() {
	if s.cpWriter != nil {
		s.cpWriter.close()
	}
}

func (s *captureSession) collectStaticMetadata(ctx context.Context) {
	// Collect storage stats, indexes, $indexStats, and bounded $sample BSON structural shapes
	// BEFORE enabling system.profile so the collector's own metadata queries never pollute profiling.
	var directDataClients []mongoclient.Client
	if !s.pooledFallback {
		directDataClients, _ = newNodeSet(s.nodeClients, s.nodeRoles, s.nodeShards).dataBearing()
	}
	colls, rawCollNameMap, rawKeyFieldsByNSIdx, collWarnings := collectCollectionsWithNodes(
		ctx, s.client, directDataClients, s.unreachableData == 0, s.capture.Cluster.TopologyType, s.targetDBs, s.opts, s.redactor,
	)
	s.rawCollNameMap = rawCollNameMap
	s.rawKeyFieldsByNSIdx = rawKeyFieldsByNSIdx
	if s.redactor.Enabled() {
		for rawNS, redNS := range rawCollNameMap {
			s.sensitiveTokens[rawNS] = redNS
			if dot := strings.IndexByte(rawNS, '.'); dot > 0 && dot < len(rawNS)-1 {
				rawColl := rawNS[dot+1:]
				if rdot := strings.IndexByte(redNS, '.'); rdot > 0 && rdot < len(redNS)-1 {
					s.sensitiveTokens[rawColl] = redNS[rdot+1:]
				}
			}
		}
	}
	s.capture.Collections = colls
	for _, w := range collWarnings {
		s.warnings.add(w)
	}
	for _, c := range colls {
		if c.HasPreAndPostImages {
			s.csUsageAcc.recordPrePostCollection(c.Database + "." + c.Collection)
		}
	}
	s.checkpointCollections(colls)
	s.prepareProfileTargets(ctx)
}

func (s *captureSession) checkpointCollections(colls []schema.CollectionCapture) {
	if s.cpWriter == nil {
		return
	}
	s.capMu.Lock()
	now := time.Now().UTC()
	for i := range colls {
		cCopy := colls[i]
		s.appendCheckpointLocked(schema.CheckpointRecord{
			RecordType: "collection",
			RecordedAt: now,
			Collection: &cCopy,
		})
	}
	s.capMu.Unlock()
}

func (s *captureSession) prepareProfileTargets(ctx context.Context) {
	s.profileClients, s.profileNodeIDs = selectProfileClientsWithIDs(s.nodeClients, s.nodeRoles, s.client)
	s.profileHosts = make([]string, len(s.profileNodeIDs))
	for i, nid := range s.profileNodeIDs {
		s.profileHosts[i] = s.nodeRawHosts[nid]
	}
	s.usePrimaryProfileCmd = s.pooledFallback && s.capture.Cluster.TopologyType == "replicaset"
	s.captureStart = time.Now().UTC()
	s.captureStartByClient = make(map[int]time.Time, len(s.profileClients))
	anchoredServerClock := false
	for idx, pc := range s.profileClients {
		if st, ok := fetchClientServerLocalTime(ctx, pc); ok {
			s.captureStartByClient[idx] = st
			if !anchoredServerClock {
				s.captureStart = st
				anchoredServerClock = true
			}
		}
	}
}

func (s *captureSession) setupProfiler(ctx context.Context) ([]prevProfile, error) {
	if s.opts.EnableProfiler {
		restoreList, profWarnings, perr := enableSampledProfilers(
			ctx, s.profileClients, s.profileHosts, s.targetDBs, s.opts.ProfilerSampleRate, s.profilerStatePath, s.redactor,
		)
		for _, w := range profWarnings {
			s.warnings.add(w)
		}
		if perr != nil {
			return nil, perr
		}
		s.profilerActive = len(restoreList) > 0
		return restoreList, nil
	}
	if s.opts.LogFilePath == "" {
		slowOnly, anyActive := detectPreExistingProfilerState(ctx, s.profileClients, s.targetDBs)
		s.preExistingProfilerAnyActive = anyActive
		if slowOnly {
			s.profileAcc.summary.SlowQueryLogOnly = true
			s.warnings.add("Detected pre-existing MongoDB level-1 profiler (slowms > 0); fast point lookups are under-represented in system.profile, so query shapes are flagged with slow_query_log_only=true.")
		}
	}
	return nil, nil
}

func (s *captureSession) restoreProfilers(restoreList []prevProfile) {
	if restoreProfilers(context.Background(), restoreList, s.errOut, s.profilerStatePath) {
		removePriorProfilerState(s.profilerStatePath)
	}
}

func (s *captureSession) takeSnapshot(sctx context.Context) {
	for nodeID, nc := range s.nodeClients {
		s.capMu.Lock()
		curRole := s.nodeRoles[nodeID]
		s.capMu.Unlock()
		snap, capSample, serr := sampleServerStatusWithOptions(sctx, nc, nodeID, curRole, s.opts.CollectSourceCapacity)
		if serr != nil {
			s.warnings.add(fmt.Sprintf("serverStatus failed on %s: %v", nodeID, serr))
			continue
		}
		s.capMu.Lock()
		if capSample != nil {
			s.capacitySamples = append(s.capacitySamples, *capSample)
		}
		if prev, ok := s.lastSnapByNode[nodeID]; ok && snap.UptimeSeconds < prev.UptimeSeconds {
			s.profileSelf.reset(nodeID)
		}
		selfQ, selfDocs := s.profileSelf.get(nodeID)
		snap = adjustSnapshotForProfileSelfQueries(snap, selfQ, selfDocs, s.lastSnapByNode[nodeID], s.lastSnapByNode[nodeID].NodeID != "")
		s.lastSnapByNode[nodeID] = snap
		if snap.Role != "" && snap.Role != s.nodeRoles[nodeID] {
			s.nodeRoles[nodeID] = snap.Role
		}
		s.capture.Snapshots = append(s.capture.Snapshots, snap)
		s.appendCheckpointLocked(schema.CheckpointRecord{
			RecordType: "snapshot",
			RecordedAt: snap.Timestamp,
			Snapshot:   &snap,
		})
		s.capMu.Unlock()
	}
}

func (s *captureSession) drainSystemProfile(pctx context.Context, allowCheckpoint bool) {
	if s.opts.LogFilePath != "" {
		return
	}
	readSystemProfileAcrossClients(pctx, profileDrainConfig{
		clients:              s.profileClients,
		nodeIDs:              s.profileNodeIDs,
		dbs:                  s.targetDBs,
		limitPerDB:           3000,
		captureStart:         s.captureStart,
		captureStartByClient: s.captureStartByClient,
		watermarks:           s.profileWatermarks,
		acc:                  s.profileAcc,
		selfCounters:         s.profileSelf,
		redactor:             s.redactor,
		usePrimaryCmd:        s.usePrimaryProfileCmd,
	})
	if allowCheckpoint && s.cpWriter != nil && (s.profileAcc.summary.TotalSampledOps > 0 || s.profileAcc.summary.DMLTotalSampled > 0) {
		if s.lastProfileCheckpointAt.IsZero() || time.Since(s.lastProfileCheckpointAt) >= profileCheckpointInterval {
			s.lastProfileCheckpointAt = time.Now()
			profSnap := s.profileAcc.finalize()
			s.capMu.Lock()
			s.appendCheckpointLocked(schema.CheckpointRecord{
				RecordType: "query_profile",
				RecordedAt: time.Now().UTC(),
				QueryProf:  &profSnap,
			})
			s.capMu.Unlock()
		}
	}
}

func (s *captureSession) startBurstAsync(ctx context.Context) {
	if !s.opts.EnableChangeStreams {
		return
	}
	s.burstStateMu.Lock()
	if s.burstRunning {
		s.burstStateMu.Unlock()
		return
	}
	burstDur := s.opts.WatchBurstDuration
	if s.opts.Duration > 0 {
		remaining := time.Until(s.deadline)
		if remaining < 2*time.Second {
			s.burstStateMu.Unlock()
			return
		}
		if remaining < burstDur {
			burstDur = remaining
		}
	}
	if burstDur < 2*time.Second {
		s.burstStateMu.Unlock()
		return
	}
	s.burstRunning = true
	s.lastBurstAt = time.Now()
	s.burstStateMu.Unlock()

	s.burstWG.Add(1)
	go func(dur time.Duration) {
		defer s.burstWG.Done()
		defer func() {
			s.burstStateMu.Lock()
			s.burstRunning = false
			s.lastBurstAt = time.Now()
			s.burstStateMu.Unlock()
		}()
		burst, bwarn := runChangeStreamBurstWithConfig(ctx, burstProbeConfig{
			client:              s.client,
			profiles:            s.capture.Collections,
			rawToRedactedNS:     s.rawCollNameMap,
			rawKeyFieldsByNSIdx: s.rawKeyFieldsByNSIdx,
			burstDuration:       dur,
			maxEvents:           s.opts.WatchMaxEventsPerBurst,
			watchFullDoc:        s.opts.WatchFullDoc,
			redactor:            s.redactor,
			allowedDBs:          s.allowedBurstDBs,
		})
		if bwarn != "" {
			s.warnings.add(bwarn)
		}
		if burst != nil {
			s.capMu.Lock()
			s.capture.ChangeStreamBursts = append(s.capture.ChangeStreamBursts, *burst)
			s.appendCheckpointLocked(schema.CheckpointRecord{
				RecordType: "changestream_burst",
				RecordedAt: time.Now().UTC(),
				CSBurst:    burst,
			})
			s.capMu.Unlock()
		}
	}(burstDur)
}

func (s *captureSession) checkpointCSUsage() {
	if s.cpWriter == nil {
		return
	}
	cur := s.csUsageAcc.finalize()
	if cur == nil {
		return
	}
	sigBytes, err := json.Marshal(cur)
	if err != nil {
		return
	}
	sig := string(sigBytes)
	if sig == s.lastCheckpointedCSUsage {
		return
	}
	s.lastCheckpointedCSUsage = sig
	s.capMu.Lock()
	s.appendCheckpointLocked(schema.CheckpointRecord{
		RecordType: "changestream_usage",
		RecordedAt: time.Now().UTC(),
		CSUsage:    cur,
	})
	s.capMu.Unlock()
}

func (s *captureSession) pollWindow(ctx context.Context) {
	s.deadline = time.Now().Add(s.opts.Duration)
	s.lastSnapByNode = make(map[string]schema.NodeCounterSnapshot, len(s.nodeClients))

	s.takeSnapshot(ctx)
	s.topStartAt = time.Now()
	s.topStart = sampleTopStats(ctx, s.nodeClients, s.redactor)
	if s.opts.Duration > 0 && len(s.topStart) == 0 {
		var latWarn string
		s.latencyStart, latWarn = sampleCollLatencyStatsAcrossClientsWithWarn(ctx, s.nodeClients, s.nodeRoles, s.client, s.capture.Collections, s.rawCollNameMap)
		if latWarn != "" {
			s.warnings.add(latWarn)
		}
	}

	// Sample open customer Change Stream cursors (including idle awaiting cursors) BEFORE starting
	// our own probe burst so we observe baseline concurrency cleanly.
	sampleCurrentOpChangeStreams(ctx, s.capture.Cluster.TopologyType, s.client, s.nodeClients, s.nodeRoles, s.csUsageAcc, s.redactor)
	s.checkpointCSUsage()

	if s.opts.EnableChangeStreams && s.opts.Duration >= 5*time.Second {
		s.startBurstAsync(ctx)
	}
	if s.opts.Duration <= 0 {
		return
	}
	runPollingLoop(ctx, s.deadline, s.opts, s.profilerActive,
		func(pctx context.Context) { s.drainSystemProfile(pctx, false) },
		func(tctx context.Context) { s.onPollTick(ctx, tctx) },
	)
}

func (s *captureSession) onPollTick(runCtx, tickCtx context.Context) {
	s.takeSnapshot(tickCtx)
	if s.profilerActive && s.opts.LogFilePath == "" {
		s.drainSystemProfile(tickCtx, true)
	}
	if shouldSampleCurrentOp(s.profilerActive, s.opts.LogFilePath) {
		sampleCurrentOpAcrossClientsForDBs(tickCtx, s.profileClients, s.allowedBurstDBs, s.currentOpAcc, s.redactor)
	}
	s.burstStateMu.Lock()
	isBurstActive := s.burstRunning
	dueForBurst := s.opts.EnableChangeStreams && !s.burstRunning && time.Since(s.lastBurstAt) >= s.opts.WatchBurstInterval
	s.burstStateMu.Unlock()
	if !isBurstActive {
		sampleCurrentOpChangeStreams(tickCtx, s.capture.Cluster.TopologyType, s.client, s.nodeClients, s.nodeRoles, s.csUsageAcc, s.redactor)
		s.checkpointCSUsage()
	}
	if dueForBurst {
		s.startBurstAsync(runCtx)
	}
}

func (s *captureSession) finalizeWindow(ctx context.Context) {
	if ctx.Err() != nil {
		if s.profilerActive {
			fmt.Fprintf(s.errOut, "[firesync assess] Signal received; finalizing capture and restoring MongoDB profiler settings (do not kill -9)...\n")
		} else {
			fmt.Fprintf(s.logOut, "[firesync assess] WARNING: signal received; finalizing capture early...\n")
		}
	}

	// Wait for any in-flight Change Stream burst goroutine to finish before aggregating bursts.
	s.burstWG.Wait()

	// Use independent per-step bounded contexts during finalization so one slow RPC cannot
	// starve final snapshots, top collection weights, or the final system.profile drain.
	if s.opts.Duration > 0 {
		snapFinCtx, snapFinCancel := context.WithTimeout(context.Background(), 15*time.Second)
		s.takeSnapshot(snapFinCtx)
		snapFinCancel()
	}
	csFinCtx, csFinCancel := context.WithTimeout(context.Background(), 10*time.Second)
	sampleCurrentOpChangeStreams(csFinCtx, s.capture.Cluster.TopologyType, s.client, s.nodeClients, s.nodeRoles, s.csUsageAcc, s.redactor)
	csFinCancel()

	s.useAbsoluteTop = s.opts.Duration == 0 || time.Since(s.topStartAt) < 5*time.Second
	if !s.useAbsoluteTop {
		topFinCtx, topFinCancel := context.WithTimeout(context.Background(), 10*time.Second)
		s.topEnd = sampleTopStats(topFinCtx, s.nodeClients, s.redactor)
		topFinCancel()
	}
	if s.opts.Duration > 0 && len(s.latencyStart) > 0 {
		latFinCtx, latFinCancel := context.WithTimeout(context.Background(), 15*time.Second)
		s.latencyEnd = sampleCollLatencyStatsAcrossClients(latFinCtx, s.nodeClients, s.nodeRoles, s.client, s.capture.Collections, s.rawCollNameMap)
		latFinCancel()
	}

	applyChangeStreamIndexFrequencies(s.capture.Collections, s.capture.ChangeStreamBursts)
}

func (s *captureSession) collectSourceCapacity(ctx context.Context) {
	if !s.opts.CollectSourceCapacity {
		return
	}
	capCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	s.capMu.Lock()
	samples := append([]nodeCapacitySample(nil), s.capacitySamples...)
	roles := make(map[string]string, len(s.nodeRoles))
	for k, v := range s.nodeRoles {
		roles[k] = v
	}
	s.capMu.Unlock()

	srcCap := collectSourceClusterCapacity(capCtx, s.nodeClients, roles, s.client, samples)
	if srcCap != nil && s.opts.OnSourceCapacity != nil {
		s.opts.OnSourceCapacity(srcCap)
	}
}

func (s *captureSession) collectQueryProfileAndActivity() {
	if s.opts.LogFilePath != "" {
		logProf, logCS, lerr := parseMongoDBLogFileWithCSForDBs(s.opts.LogFilePath, s.redactor, s.targetDBs, s.opts.CheckCompatibility)
		if lerr != nil {
			s.warnings.add(fmt.Sprintf("Failed to parse log file %q: %v", s.opts.LogFilePath, lerr))
		} else {
			s.capture.QueryProfile = logProf
			s.csUsageAcc.merge(logCS)
			if logProf.TotalSampledOps == 0 {
				s.warnings.add(fmt.Sprintf("Log file %q yielded 0 slow-query entries (ensure slow-query logging is enabled on MongoDB; supports 4.4-9.0+ JSON logs and 2.6-4.2 plain-text slow-query logs).", s.opts.LogFilePath))
			} else {
				s.warnings.add("Query profile was parsed from an offline MongoDB slow-query log (default slowms=100ms); fast point lookups are under-represented, so slow-query shapes are flagged with slow_query_log_only=true.")
			}
		}
	} else {
		profStart := s.captureStart
		profStartByClient := s.captureStartByClient
		if s.opts.Duration == 0 && !s.opts.EnableProfiler {
			profStart = time.Time{}
			profStartByClient = nil
		}
		profFinCtx, profFinCancel := context.WithTimeout(context.Background(), 15*time.Second)
		readSystemProfileAcrossClients(profFinCtx, profileDrainConfig{
			clients:              s.profileClients,
			nodeIDs:              s.profileNodeIDs,
			dbs:                  s.targetDBs,
			limitPerDB:           3000,
			captureStart:         profStart,
			captureStartByClient: profStartByClient,
			watermarks:           s.profileWatermarks,
			acc:                  s.profileAcc,
			selfCounters:         s.profileSelf,
			redactor:             s.redactor,
			usePrimaryCmd:        s.usePrimaryProfileCmd,
		})
		profFinCancel()
		profSum := s.profileAcc.finalize()
		s.csUsageAcc.merge(s.profileAcc.csAcc.finalize())
		s.csUsageAcc.merge(s.currentOpAcc.csAcc.finalize())
		if profSum.ProfileCollectionWrapped {
			s.warnings.add("MongoDB system.profile capped collection wrapped or hit the per-drain limit during capture; query-shape ratios may under-represent part of the window. Consider increasing system.profile size or lowering --profiler-sample-rate.")
		}
		if !s.opts.EnableProfiler && !s.preExistingProfilerAnyActive && profSum.TotalSampledOps > 0 && !profSum.SlowQueryLogOnly {
			profSum.SlowQueryLogOnly = true
			s.warnings.add("Read pre-existing system.profile entries while MongoDB profiling is currently disabled (level 0); entries may reflect a historical or slow-query session, so slow_query_log_only=true is set.")
		}
		if profSum.TotalSampledOps > 0 {
			s.capture.QueryProfile = profSum
		} else if s.currentOpAcc.summary.TotalSampledOps > 0 {
			s.capture.QueryProfile = s.currentOpAcc.finalize()
		} else {
			s.capture.QueryProfile = schema.QueryProfileCapture{Source: "none"}
			s.warnings.add("No system.profile entries or active $currentOp queries observed; only aggregate serverStatus counters were captured. To include per-query execution plans, run with --enable-profiler (on Atlas M10+ or self-managed clusters) or pass --mongo-log-file <mongodb.gz>.")
		}
	}
	s.capture.ChangeStreamUsage = s.csUsageAcc.finalize()
	applyPerCollectionActivityWithMode(s.capture.Collections, s.topStart, s.topEnd, s.nodeRoles, s.latencyStart, s.latencyEnd, s.capture.QueryProfile, s.capture.ChangeStreamBursts, s.useAbsoluteTop)
}

func (s *captureSession) scanOptionalSourceDir() {
	if s.opts.SourceDir == "" {
		return
	}
	scanSum, serr := scanner.ScanSourceDirWithOptions(s.opts.SourceDir, scanner.ScanOptions{
		Redactor:           s.redactor,
		CheckCompatibility: s.opts.CheckCompatibility,
	})
	if serr != nil {
		s.warnings.add(fmt.Sprintf("Source directory scan failed: %v", serr))
		return
	}
	s.capture.SourceScan = scanSum
}

func (s *captureSession) emitFinalOutputs() error {
	// Final sanitization sweep over all warnings (scrubs embedded URIs unconditionally, and
	// hashes raw tokens when anonymization is enabled).
	s.capMu.Lock()
	s.warnings.sanitizeExistingLocked()
	if s.cpWriter != nil {
		now := time.Now().UTC()
		// Re-emit updated per-collection records carrying final ObservedReadOps, ObservedWriteOps,
		// and IndexUpdateFreq so JSONL checkpoint consumers have full parity with the final JSON.
		for i := range s.capture.Collections {
			cCopy := s.capture.Collections[i]
			s.appendCheckpointLocked(schema.CheckpointRecord{
				RecordType: "collection",
				RecordedAt: now,
				Collection: &cCopy,
			})
		}
		if s.capture.ChangeStreamUsage != nil {
			s.appendCheckpointLocked(schema.CheckpointRecord{
				RecordType: "changestream_usage",
				RecordedAt: now,
				CSUsage:    s.capture.ChangeStreamUsage,
			})
		}
		s.appendCheckpointLocked(schema.CheckpointRecord{
			RecordType: "query_profile",
			RecordedAt: now,
			QueryProf:  &s.capture.QueryProfile,
		})
		if s.capture.SourceScan != nil {
			s.appendCheckpointLocked(schema.CheckpointRecord{
				RecordType: "source_scan",
				RecordedAt: now,
				SourceScan: s.capture.SourceScan,
			})
		}
		if len(s.capture.Warnings) > 0 {
			s.appendCheckpointLocked(schema.CheckpointRecord{
				RecordType: "warnings",
				RecordedAt: now,
				Warnings:   s.capture.Warnings,
			})
		}
	}
	s.capMu.Unlock()

	if s.opts.OutputPath != "" {
		if err := WriteCaptureJSON(s.opts.OutputPath, s.capture); err != nil {
			return fmt.Errorf("write capture output: %w", err)
		}
	}
	return nil
}
