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
	client     mongoclient.Client
	host       string
	dbName     string
	redactedDB string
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
			nodeBaselineSet bool
			nodeBaseline    profilerState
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
		err := restoreProfilerWithState(pctx, p.client, p.dbName, p.profilerState)
		cancel()
		if err != nil {
			allOK = false
			dbLabel := p.redactedDB
			if dbLabel == "" {
				dbLabel = p.dbName
			}
			fmt.Fprintf(errOut, "[firesync assess] ERROR: failed to restore profiler state on %s (was=%d): %v\n", dbLabel, p.was, err)
		}
	}
	if !allOK && statePath != "" {
		fmt.Fprintf(errOut, "[firesync assess] ERROR: prior profiler state preserved at %s; run `firesync assess restore-profiler --from %s` to retry restoration.\n", statePath, statePath)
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
