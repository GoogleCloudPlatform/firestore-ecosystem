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
	"os"
	"path/filepath"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/mongoclient"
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
	client           mongoclient.Client
	host             string
	dbName           string
	redactedDB       string
	fromPriorSidecar bool
	profilerState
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

func prevProfileToEntry(p prevProfile) PersistedProfilerEntry {
	var filterBytes []byte
	if len(p.filterRaw) > 0 {
		filterBytes = append([]byte(nil), p.filterRaw...)
	}
	return PersistedProfilerEntry{
		Host:          p.host,
		DBName:        p.dbName,
		Was:           p.was,
		SlowMS:        p.slowms,
		HasSlowMS:     p.hasSlowMS,
		SampleRate:    p.sampleRate,
		HasSampleRate: p.hasSampleRate,
		FilterBSON:    filterBytes,
	}
}

func savePriorProfilerEntries(path string, entries []PersistedProfilerEntry) error {
	if path == "" || len(entries) == 0 {
		return nil
	}
	state := PersistedProfilerState{
		CreatedAt: time.Now().UTC(),
		Entries:   entries,
	}
	encoded, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')
	return WriteFileAtomic(path, encoded)
}

func savePriorProfilerState(path string, restoreList []prevProfile) error {
	if path == "" || len(restoreList) == 0 {
		return nil
	}
	entries := make([]PersistedProfilerEntry, 0, len(restoreList))
	for _, p := range restoreList {
		entries = append(entries, prevProfileToEntry(p))
	}
	return savePriorProfilerEntries(path, entries)
}

func loadPriorProfilerState(path string) (*PersistedProfilerState, error) {
	if path == "" {
		return nil, os.ErrNotExist
	}
	raw, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return nil, err
	}
	var state PersistedProfilerState
	if err := json.Unmarshal(raw, &state); err != nil {
		return nil, fmt.Errorf("parse profiler state file %q: %w", path, err)
	}
	return &state, nil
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
			AppName:                "firesync-assess-readonly",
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
// If a leftover crash-recovery sidecar already exists at statePath from an interrupted run,
// its original pre-assess baseline entries are preserved instead of being overwritten by our
// own active profiler settings.
func enableSampledProfilers(ctx context.Context, clients []mongoclient.Client, hosts, dbs []string, sampleRate float64, statePath string, redactor *anonymize.Redactor) ([]prevProfile, []string, error) {
	var planned []prevProfile
	var warnings []string

	var priorEntries []PersistedProfilerEntry
	savedByHostDB := make(map[string]PersistedProfilerEntry)
	savedHostBaseline := make(map[string]profilerState)
	if statePath != "" {
		if prior, lerr := loadPriorProfilerState(statePath); lerr == nil && prior != nil && len(prior.Entries) > 0 {
			priorEntries = prior.Entries
			for _, e := range prior.Entries {
				savedByHostDB[e.Host+"\x00"+e.DBName] = e
				if _, exists := savedHostBaseline[e.Host]; !exists && (e.HasSlowMS || e.HasSampleRate) {
					savedHostBaseline[e.Host] = profilerState{
						slowms:        e.SlowMS,
						hasSlowMS:     e.HasSlowMS,
						sampleRate:    e.SampleRate,
						hasSampleRate: e.HasSampleRate,
					}
				}
			}
		} else if lerr != nil && !os.IsNotExist(lerr) {
			warnings = append(warnings, fmt.Sprintf("Could not read leftover profiler state file %q (%v); probing current profiler baseline.", statePath, lerr))
		}
	}

	matchedPrior := make(map[string]bool)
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
		// Pre-seed from any leftover crash-recovery sidecar entry for this host so probing a
		// newly targeted DB cannot overwrite the original pre-assess process-wide settings.
		nodeBaseline, nodeBaselineSet := savedHostBaseline[host]
		for _, dbName := range dbs {
			if ctx.Err() != nil {
				break
			}
			redDB := redactor.DB(dbName)
			key := host + "\x00" + dbName
			if saved, ok := savedByHostDB[key]; ok {
				matchedPrior[key] = true
				st := profilerState{
					was:           saved.Was,
					slowms:        saved.SlowMS,
					hasSlowMS:     saved.HasSlowMS,
					sampleRate:    saved.SampleRate,
					hasSampleRate: saved.HasSampleRate,
					filter:        bsonRawToKV(bson.Raw(saved.FilterBSON)),
					filterRaw:     append(bson.Raw(nil), saved.FilterBSON...),
				}
				if !nodeBaselineSet && (st.hasSlowMS || st.hasSampleRate) {
					nodeBaselineSet = true
					nodeBaseline = st
				}
				planned = append(planned, prevProfile{
					client:           pc,
					host:             host,
					dbName:           dbName,
					redactedDB:       redDB,
					fromPriorSidecar: true,
					profilerState:    st,
				})
				continue
			}
			prev, perr := probeProfilerState(ctx, pc, dbName)
			if perr != nil {
				warnings = append(warnings,
					fmt.Sprintf("Could not enable sampled profiler on %s: %v", redDB, perr))
				continue
			}
			if !nodeBaselineSet {
				nodeBaselineSet = true
				nodeBaseline = prev
			} else {
				prev.slowms = nodeBaseline.slowms
				prev.hasSlowMS = nodeBaseline.hasSlowMS
				prev.sampleRate = nodeBaseline.sampleRate
				prev.hasSampleRate = nodeBaseline.hasSampleRate
			}
			planned = append(planned, prevProfile{
				client:        pc,
				host:          host,
				dbName:        dbName,
				redactedDB:    redDB,
				profilerState: prev,
			})
		}
	}

	var unmatchedPrior []PersistedProfilerEntry
	for _, e := range priorEntries {
		if !matchedPrior[e.Host+"\x00"+e.DBName] {
			unmatchedPrior = append(unmatchedPrior, e)
		}
	}

	allToPersist := make([]PersistedProfilerEntry, 0, len(planned)+len(unmatchedPrior))
	for _, p := range planned {
		allToPersist = append(allToPersist, prevProfileToEntry(p))
	}
	allToPersist = append(allToPersist, unmatchedPrior...)
	if len(allToPersist) > 0 && statePath != "" {
		if err := savePriorProfilerEntries(statePath, allToPersist); err != nil {
			return nil, warnings, fmt.Errorf("persist prior profiler state to %q before enabling profiler: %w", statePath, err)
		}
	}

	var restoreList []prevProfile
	for _, p := range planned {
		var needsRestore bool
		var perr error
		if ctx.Err() == nil {
			needsRestore, perr = applySampledProfiler(ctx, p.client, p.dbName, sampleRate, len(p.filterRaw) > 0)
		}
		if needsRestore || p.fromPriorSidecar {
			restoreList = append(restoreList, p)
		}
		if perr != nil {
			warnings = append(warnings,
				fmt.Sprintf("Could not enable sampled profiler on %s: %v", p.redactedDB, perr))
		}
	}

	if statePath != "" && len(allToPersist) > 0 {
		persisted := make([]PersistedProfilerEntry, 0, len(restoreList)+len(unmatchedPrior))
		for _, p := range restoreList {
			persisted = append(persisted, prevProfileToEntry(p))
		}
		persisted = append(persisted, unmatchedPrior...)
		if len(persisted) == 0 {
			removePriorProfilerState(statePath)
		} else if len(persisted) < len(allToPersist) {
			_ = savePriorProfilerEntries(statePath, persisted)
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
	restoredKeys := make(map[string]bool, len(restoreList))
	// Restore in reverse order with a per-(node, db) timeout so the first database's
	// original process-wide slowms and sampleRate are always applied last on every node.
	for i := len(restoreList) - 1; i >= 0; i-- {
		p := restoreList[i]
		if p.client == nil {
			continue
		}
		pctx, cancel := context.WithTimeout(baseCtx, 5*time.Second)
		err := restoreProfilerWithState(pctx, p.client, p.dbName, p.profilerState)
		cancel()
		if err != nil {
			allOK = false
			dbLabel := p.redactedDB
			if dbLabel == "" {
				dbLabel = p.dbName
			}
			fmt.Fprintf(errOut, "[firesync assess] ERROR: failed to restore profiler state on %s (was=%d): %v\n", dbLabel, p.was, err)
		} else {
			restoredKeys[p.host+"\x00"+p.dbName] = true
		}
	}
	hasRemaining := false
	if statePath != "" {
		if prior, lerr := loadPriorProfilerState(statePath); lerr == nil && prior != nil {
			var remaining []PersistedProfilerEntry
			for _, e := range prior.Entries {
				if !restoredKeys[e.Host+"\x00"+e.DBName] {
					remaining = append(remaining, e)
				}
			}
			if len(remaining) == 0 && allOK {
				removePriorProfilerState(statePath)
			} else if len(remaining) > 0 {
				hasRemaining = true
				_ = savePriorProfilerEntries(statePath, remaining)
				if allOK {
					fmt.Fprintf(errOut, "[firesync assess] WARNING: %d leftover profiler baseline(s) from a prior run remain in %s; re-run `firesync assess start` without --db filtering to restore them.\n", len(remaining), statePath)
				}
			}
		} else if allOK {
			removePriorProfilerState(statePath)
		}
	}
	if !allOK && statePath != "" {
		fmt.Fprintf(errOut, "[firesync assess] ERROR: prior profiler state preserved at %s; re-run `firesync assess start` with the same --out path to automatically restore profiler settings.\n", statePath)
	}
	return allOK && !hasRemaining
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
