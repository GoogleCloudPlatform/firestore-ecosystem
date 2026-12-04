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

package telemetry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
)

func newTestHTTPClient() *http.Client {
	return &http.Client{
		Timeout: 5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func doHTTPRequest(client *http.Client, method, url string) (*http.Response, []byte, error) {
	req, err := http.NewRequest(method, url, nil)
	if err != nil {
		return nil, nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, nil, err
	}
	return resp, body, nil
}

func checkSecurityHeaders(resp *http.Response) error {
	if got := resp.Header.Get("Cache-Control"); got != "no-store" {
		return fmt.Errorf("Cache-Control = %q, want %q", got, "no-store")
	}
	if got := resp.Header.Get("X-Content-Type-Options"); got != "nosniff" {
		return fmt.Errorf("X-Content-Type-Options = %q, want %q", got, "nosniff")
	}
	return nil
}

func TestNewHTTPServerValidationAndHardening(t *testing.T) {
	t.Parallel()

	stub := &stubSnapshotter{snap: richTestSnapshot()}
	if _, err := NewHTTPServer("127.0.0.1:0", nil); err == nil {
		t.Fatal("NewHTTPServer with nil source succeeded, want error")
	}
	for _, tc := range []struct {
		name string
		addr string
		opts []HTTPServerOption
	}{
		{name: "invalid_port", addr: "127.0.0.1:abc"},
		{name: "non_loopback_default", addr: "0.0.0.0:9090"},
		{name: "non_loopback_explicit_false", addr: "0.0.0.0:9090", opts: []HTTPServerOption{WithAllowNonLoopback(false)}},
		{name: "non_loopback_last_option_wins", addr: "0.0.0.0:9090", opts: []HTTPServerOption{WithAllowNonLoopback(true), WithAllowNonLoopback(false)}},
		{name: "non_loopback_nil_option", addr: "0.0.0.0:9090", opts: []HTTPServerOption{nil}},
	} {
		if _, err := NewHTTPServer(tc.addr, stub, tc.opts...); err == nil {
			t.Fatalf("%s: NewHTTPServer(%q, stub, ...) succeeded, want error", tc.name, tc.addr)
		}
	}

	for _, addr := range []string{"127.0.0.1:0", "[::1]:0", "localhost:0"} {
		srv, err := NewHTTPServer(addr, stub)
		if err != nil {
			t.Fatalf("NewHTTPServer(%q, stub) error = %v", addr, err)
		}
		if srv.Addr() != "" {
			t.Fatalf("pre-Start Addr() = %q, want empty", srv.Addr())
		}
	}

	if _, err := NewHTTPServer("127.0.0.1:0", stub, nil); err != nil {
		t.Fatalf("NewHTTPServer(127.0.0.1:0, stub, nil) error = %v", err)
	}

	srv, err := NewHTTPServer("0.0.0.0:0", stub, nil, WithAllowNonLoopback(true))
	if err != nil {
		t.Fatalf("NewHTTPServer(0.0.0.0:0, stub, nil, WithAllowNonLoopback(true)) error = %v", err)
	}
	if srv.srv == nil || srv.srv.Handler == nil {
		t.Fatal("internal http.Server or Handler is nil")
	}
	if srv.srv.ReadHeaderTimeout != 5*time.Second ||
		srv.srv.ReadTimeout != 5*time.Second ||
		srv.srv.WriteTimeout != 10*time.Second ||
		srv.srv.IdleTimeout != 30*time.Second ||
		srv.srv.MaxHeaderBytes != 64<<10 {
		t.Fatalf("unexpected hardening config: ReadHeaderTimeout=%v ReadTimeout=%v WriteTimeout=%v IdleTimeout=%v MaxHeaderBytes=%d",
			srv.srv.ReadHeaderTimeout, srv.srv.ReadTimeout, srv.srv.WriteTimeout, srv.srv.IdleTimeout, srv.srv.MaxHeaderBytes)
	}
}

func TestHTTPServerStatusEndpoint(t *testing.T) {
	t.Parallel()

	snap := richTestSnapshot()
	srv, baseURL := startTestHTTPServer(t, &stubSnapshotter{snap: snap})

	addr := srv.Addr()
	if host, port, err := net.SplitHostPort(addr); err != nil || host != "127.0.0.1" || port == "0" || port == "" {
		t.Fatalf("unexpected Addr() = %q (err=%v)", addr, err)
	}

	wantJSON, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("json.Marshal(snap) error = %v", err)
	}
	wantJSON = append(wantJSON, '\n')

	client := newTestHTTPClient()
	for _, tc := range []struct {
		method      string
		path        string
		contentType string
		wantLen     int
	}{
		{method: http.MethodGet, path: "/status", contentType: "application/json; charset=utf-8", wantLen: len(wantJSON)},
		{method: http.MethodHead, path: "/status", contentType: "application/json; charset=utf-8", wantLen: len(wantJSON)},
	} {
		t.Run(tc.method+"_"+strings.TrimPrefix(tc.path, "/"), func(t *testing.T) {
			resp, body, err := doHTTPRequest(client, tc.method, baseURL+tc.path)
			if err != nil {
				t.Fatalf("doHTTPRequest(%s, %s) error = %v", tc.method, tc.path, err)
			}
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("%s %s status = %d, want 200", tc.method, tc.path, resp.StatusCode)
			}
			if err := checkSecurityHeaders(resp); err != nil {
				t.Fatalf("%s %s %v", tc.method, tc.path, err)
			}
			if got := resp.Header.Get("Content-Type"); got != tc.contentType {
				t.Fatalf("Content-Type = %q, want %q", got, tc.contentType)
			}
			if gotCL := resp.Header.Get("Content-Length"); gotCL != strconv.Itoa(tc.wantLen) {
				t.Fatalf("Content-Length = %q, want %d", gotCL, tc.wantLen)
			}
			if tc.method == http.MethodHead {
				if len(body) != 0 {
					t.Fatalf("HEAD %s body len = %d, want 0", tc.path, len(body))
				}
				return
			}
			if len(body) == 0 || body[len(body)-1] != '\n' {
				t.Fatalf("GET /status body does not end with newline: %q", string(body))
			}
			var decoded Snapshot
			if err := json.Unmarshal(body, &decoded); err != nil {
				t.Fatalf("json.Unmarshal(/status) error = %v", err)
			}
			if diff := cmp.Diff(snap, decoded); diff != "" {
				t.Errorf("GET /status snapshot mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestHTTPServerMethodsUnknownPathsAndMarshalError(t *testing.T) {
	t.Parallel()

	stub := &stubSnapshotter{snap: richTestSnapshot()}
	_, baseURL := startTestHTTPServer(t, stub)
	client := newTestHTTPClient()

	for _, tc := range []struct {
		method string
		path   string
	}{
		{method: http.MethodGet, path: "/"},
		{method: http.MethodGet, path: "/unknown"},
		{method: http.MethodPost, path: "/unknown"},
		{method: http.MethodGet, path: "/status/"},
		{method: http.MethodGet, path: "/status/x"},
		{method: http.MethodGet, path: "/metrics"},
		{method: http.MethodPost, path: "/metrics"},
		{method: http.MethodGet, path: "/metrics/"},
		{method: http.MethodGet, path: "//status"},
		{method: http.MethodGet, path: "/debug/pprof/"},
		{method: http.MethodGet, path: "/config"},
	} {
		resp, _, err := doHTTPRequest(client, tc.method, baseURL+tc.path)
		if err != nil {
			t.Fatalf("doHTTPRequest(%s, %s) error = %v", tc.method, tc.path, err)
		}
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("%s %s status = %d, want 404", tc.method, tc.path, resp.StatusCode)
		}
		if err := checkSecurityHeaders(resp); err != nil {
			t.Fatalf("%s %s %v", tc.method, tc.path, err)
		}
	}

	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete} {
		resp, _, err := doHTTPRequest(client, method, baseURL+"/status")
		if err != nil {
			t.Fatalf("doHTTPRequest(%s, /status) error = %v", method, err)
		}
		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Fatalf("%s /status status = %d, want 405", method, resp.StatusCode)
		}
		if gotAllow := resp.Header.Get("Allow"); gotAllow != "GET, HEAD" {
			t.Fatalf("%s /status Allow = %q, want %q", method, gotAllow, "GET, HEAD")
		}
		if err := checkSecurityHeaders(resp); err != nil {
			t.Fatalf("%s /status %v", method, err)
		}
	}

	badSnap := richTestSnapshot()
	badSnap.UptimeSeconds = math.NaN()
	stub.Set(badSnap)

	for _, method := range []string{http.MethodGet, http.MethodHead} {
		resp, body, err := doHTTPRequest(client, method, baseURL+"/status")
		if err != nil {
			t.Fatalf("doHTTPRequest(%s, /status) error = %v", method, err)
		}
		if resp.StatusCode != http.StatusInternalServerError {
			t.Fatalf("%s /status with NaN status = %d, want 500", method, resp.StatusCode)
		}
		if err := checkSecurityHeaders(resp); err != nil {
			t.Fatalf("%s /status %v", method, err)
		}
		if strings.Contains(string(body), "{") {
			t.Fatalf("%s /status with NaN leaked partial JSON: %q", method, string(body))
		}
	}
}

func TestHTTPServerLifecycleAndPortConflict(t *testing.T) {
	t.Parallel()

	stub := &stubSnapshotter{snap: richTestSnapshot()}

	t.Run("shutdown_before_start", func(t *testing.T) {
		t.Parallel()
		var nilCtx context.Context
		srv, err := NewHTTPServer("127.0.0.1:0", stub)
		if err != nil {
			t.Fatalf("NewHTTPServer error = %v", err)
		}
		if err := srv.Shutdown(nilCtx); err != nil {
			t.Fatalf("pre-Start Shutdown(nil) error = %v", err)
		}
		if srv.Addr() != "" {
			t.Fatalf("pre-Start Shutdown Addr() = %q, want empty", srv.Addr())
		}
		if err := srv.Start(); !errors.Is(err, ErrHTTPServerClosed) {
			t.Fatalf("Start after Shutdown error = %v, want ErrHTTPServerClosed", err)
		}
		if err := srv.Shutdown(context.Background()); err != nil {
			t.Fatalf("repeated Shutdown error = %v", err)
		}
	})

	t.Run("port_conflict", func(t *testing.T) {
		t.Parallel()
		blocker, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("net.Listen blocker error = %v", err)
		}
		t.Cleanup(func() { _ = blocker.Close() })

		srv, err := NewHTTPServer(blocker.Addr().String(), stub)
		if err != nil {
			t.Fatalf("NewHTTPServer conflict error = %v", err)
		}
		t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })

		if err := srv.Start(); err == nil {
			t.Fatal("Start() on already-bound port succeeded, want error")
		}
		if srv.Addr() != "" {
			t.Fatalf("failed Start() Addr() = %q, want empty", srv.Addr())
		}
		if err := srv.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown() after failed Start() error = %v", err)
		}
		if err := srv.Start(); !errors.Is(err, ErrHTTPServerClosed) {
			t.Fatalf("Start() after Shutdown = %v, want ErrHTTPServerClosed", err)
		}
	})

	t.Run("retry_after_listen_error", func(t *testing.T) {
		t.Parallel()
		srv, err := NewHTTPServer("127.0.0.1:0", stub)
		if err != nil {
			t.Fatalf("NewHTTPServer error = %v", err)
		}
		t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })

		listenErr := errors.New("injected bind failure")
		attempts := 0
		srv.listen = func(network, address string) (net.Listener, error) {
			attempts++
			if attempts == 1 {
				return nil, listenErr
			}
			return net.Listen(network, address)
		}

		if err := srv.Start(); !errors.Is(err, listenErr) {
			t.Fatalf("first Start() error = %v, want %v", err, listenErr)
		}
		if srv.Addr() != "" {
			t.Fatalf("failed Start() Addr() = %q, want empty", srv.Addr())
		}

		if err := srv.Start(); err != nil {
			t.Fatalf("retry Start() error = %v", err)
		}
		addr := srv.Addr()
		if host, port, err := net.SplitHostPort(addr); err != nil || host != "127.0.0.1" || port == "0" || port == "" {
			t.Fatalf("retry Start() Addr() = %q (err=%v), want bound 127.0.0.1:<port>", addr, err)
		}
		resp, _, err := doHTTPRequest(newTestHTTPClient(), http.MethodGet, "http://"+addr+"/status")
		if err != nil {
			t.Fatalf("GET /status after retry Start() error = %v", err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET /status after retry Start() status = %d, want 200", resp.StatusCode)
		}

		var nilCtx context.Context
		if err := srv.Shutdown(nilCtx); err != nil {
			t.Fatalf("Shutdown(nil) error = %v", err)
		}
		if err := srv.Start(); !errors.Is(err, ErrHTTPServerClosed) {
			t.Fatalf("Start() after Shutdown = %v, want ErrHTTPServerClosed", err)
		}
	})

	t.Run("idempotent_start_and_concurrent_shutdown", func(t *testing.T) {
		t.Parallel()
		srv, err := NewHTTPServer("127.0.0.1:0", stub)
		if err != nil {
			t.Fatalf("NewHTTPServer error = %v", err)
		}
		if err := srv.Start(); err != nil {
			t.Fatalf("first Start error = %v", err)
		}
		addr1 := srv.Addr()
		if err := srv.Start(); err != nil {
			t.Fatalf("second Start error = %v", err)
		}
		if srv.Addr() != addr1 {
			t.Fatalf("Addr changed on second Start: %q != %q", srv.Addr(), addr1)
		}

		const workers = 8
		var wg sync.WaitGroup
		errs := make(chan error, workers)
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				errs <- srv.Shutdown(context.Background())
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatalf("concurrent Shutdown error = %v", err)
			}
		}

		if srv.Addr() != addr1 {
			t.Fatalf("Addr after Shutdown = %q, want retained %q", srv.Addr(), addr1)
		}
		if err := srv.Start(); !errors.Is(err, ErrHTTPServerClosed) {
			t.Fatalf("Start after Shutdown = %v, want ErrHTTPServerClosed", err)
		}
		if _, _, err := doHTTPRequest(newTestHTTPClient(), http.MethodGet, "http://"+addr1+"/status"); err == nil {
			t.Fatal("GET /status succeeded after Shutdown, want connection error")
		}
	})
}

func TestHTTPServerConcurrentRequestsWithLiveSampler(t *testing.T) {
	t.Parallel()

	clock := newFakeClock(time.Date(2026, 11, 27, 15, 0, 0, 0, time.UTC))
	counters := &stubCounters{
		rc: RawCounters{
			Phase:         PhaseBackfill,
			DatabasePairs: 1,
			Backfill:      BackfillCounters{TargetDocs: 1000, DocsRead: 10},
		},
	}
	sampler, ft := newTestSampler(
		t,
		Metadata{PID: 9999, Mode: "live", DryRun: false},
		counters.Get,
		WithSampleInterval(time.Second),
		WithClock(clock.Now),
	)
	sampler.Start(t.Context())
	ft.waitCreated(t)

	_, baseURL := startTestHTTPServer(t, sampler)

	stopTicks := make(chan struct{})
	var tickerWG sync.WaitGroup
	tickerWG.Add(1)
	defer func() {
		close(stopTicks)
		tickerWG.Wait()
	}()
	go func() {
		defer tickerWG.Done()
		for i := 1; i <= 20; i++ {
			now := clock.Advance(time.Second)
			counters.Set(RawCounters{
				Phase:         PhaseBackfill,
				DatabasePairs: 1,
				Backfill: BackfillCounters{
					TargetDocs:  1000,
					DocsRead:    int64(10 + i*25),
					DocsApplied: int64(i * 20),
					BytesRead:   int64(i * 4096),
				},
			})
			select {
			case ft.tickCh <- now:
			case <-stopTicks:
				return
			}
		}
	}()

	const clientWorkers = 6
	const requestsPerWorker = 10
	var reqWG sync.WaitGroup
	for w := 0; w < clientWorkers; w++ {
		reqWG.Add(1)
		go func() {
			defer reqWG.Done()
			client := newTestHTTPClient()
			for i := 0; i < requestsPerWorker; i++ {
				resp, body, err := doHTTPRequest(client, http.MethodGet, baseURL+"/status")
				if err != nil || resp.StatusCode != http.StatusOK {
					t.Errorf("GET /status = (%v, %v), want 200", resp, err)
					return
				}
				var snap Snapshot
				if err := json.Unmarshal(body, &snap); err != nil || snap.PID != 9999 || snap.SchemaVersion != SchemaVersion {
					t.Errorf("GET /status decode/metadata err=%v snap=%+v", err, snap)
					return
				}

				headResp, headBody, err := doHTTPRequest(client, http.MethodHead, baseURL+"/status")
				if err != nil || headResp.StatusCode != http.StatusOK || len(headBody) != 0 {
					t.Errorf("HEAD /status = (%v, len=%d, err=%v)", headResp, len(headBody), err)
					return
				}
			}
		}()
	}
	reqWG.Wait()
}

func getStatusJSON(t *testing.T, snap Snapshot) (map[string]any, Snapshot) {
	t.Helper()
	_, baseURL := startTestHTTPServer(t, &stubSnapshotter{snap: snap})
	resp, body, err := doHTTPRequest(newTestHTTPClient(), http.MethodGet, baseURL+"/status")
	if err != nil {
		t.Fatalf("GET /status error = %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /status status = %d, want 200", resp.StatusCode)
	}
	if err := checkSecurityHeaders(resp); err != nil {
		t.Fatalf("GET /status %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatalf("json.Unmarshal map error = %v", err)
	}
	var gotSnap Snapshot
	if err := json.Unmarshal(body, &gotSnap); err != nil {
		t.Fatalf("json.Unmarshal Snapshot error = %v", err)
	}
	return decoded, gotSnap
}

func TestHTTPServerStatusDLQSchemaFields(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		mutate    func(*Snapshot)
		wantPhase string
		wantCat   map[string]any
		wantRetry map[string]any // nil asserts "dlq_retry" is omitted
	}{
		{
			name: "omits_dlq_retry_when_nil",
			mutate: func(s *Snapshot) {
				s.DLQByCategory = DLQCategoryCounts{Transient: 4, Permanent: 2, Unknown: 1}
				s.DLQRetry = nil
			},
			wantPhase: string(PhaseStreamingCDC),
			wantCat:   map[string]any{"transient": float64(4), "permanent": float64(2), "unknown": float64(1)},
		},
		{
			name: "serializes_retry_dlq_and_populated_dlq_retry",
			mutate: func(s *Snapshot) {
				s.Mode = "retry-dlq"
				s.Phase = PhaseRetryDLQ
				s.DLQCount = 10
				s.ErrorsTotal = 15
				s.DLQByCategory = DLQCategoryCounts{Transient: 5, Permanent: 3, Unknown: 2}
				s.DLQRetry = &DLQRetrySnapshot{
					TargetPhase: "BACKFILL", ErrorCategoryFilter: "transient",
					RecordsTotal: 50, RecordsAttempted: 40, RecordsSucceeded: 34,
					RecordsFailed: 4, RecordsRemaining: 10, RecordsSkipped: 2,
				}
			},
			wantPhase: "RETRY_DLQ",
			wantCat:   map[string]any{"transient": float64(5), "permanent": float64(3), "unknown": float64(2)},
			wantRetry: map[string]any{
				"target_phase": "BACKFILL", "error_category_filter": "transient",
				"records_total": float64(50), "records_attempted": float64(40), "records_succeeded": float64(34),
				"records_failed": float64(4), "records_remaining": float64(10), "records_skipped": float64(2),
			},
		},
		{
			name: "serializes_empty_non_nil_dlq_retry",
			mutate: func(s *Snapshot) {
				s.Mode = "retry-dlq"
				s.Phase = PhaseRetryDLQ
				s.DLQRetry = &DLQRetrySnapshot{}
			},
			wantPhase: "RETRY_DLQ",
			wantRetry: map[string]any{
				"target_phase": "", "error_category_filter": "",
				"records_total": float64(0), "records_attempted": float64(0), "records_succeeded": float64(0),
				"records_failed": float64(0), "records_remaining": float64(0), "records_skipped": float64(0),
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			snap := richTestSnapshot()
			tc.mutate(&snap)

			decoded, gotSnap := getStatusJSON(t, snap)
			if decoded["schema_version"] != float64(1) {
				t.Fatalf("schema_version = %v, want 1", decoded["schema_version"])
			}
			if decoded["phase"] != tc.wantPhase {
				t.Fatalf("phase = %v, want %q", decoded["phase"], tc.wantPhase)
			}
			if decoded["errors_total"] != float64(snap.ErrorsTotal) {
				t.Fatalf("errors_total = %v, want %v", decoded["errors_total"], snap.ErrorsTotal)
			}
			if tc.wantCat != nil {
				if diff := cmp.Diff(tc.wantCat, decoded["dlq_by_category"]); diff != "" {
					t.Errorf("dlq_by_category JSON mismatch (-want +got):\n%s", diff)
				}
			}
			if tc.wantRetry == nil {
				if _, exists := decoded["dlq_retry"]; exists {
					t.Fatalf("dlq_retry key unexpectedly present when nil: %v", decoded["dlq_retry"])
				}
			} else if diff := cmp.Diff(tc.wantRetry, decoded["dlq_retry"]); diff != "" {
				t.Errorf("dlq_retry JSON mismatch (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(snap, gotSnap); diff != "" {
				t.Errorf("Snapshot round-trip mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
