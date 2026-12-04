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
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"
)

const (
	httpReadHeaderTimeout = 5 * time.Second
	httpReadTimeout       = 5 * time.Second
	httpWriteTimeout      = 10 * time.Second
	httpIdleTimeout       = 30 * time.Second
	httpMaxHeaderBytes    = 64 << 10
)

// ErrHTTPServerClosed is returned when Start is called on an HTTPServer that
// has already been shut down.
var ErrHTTPServerClosed = errors.New("telemetry HTTP server is closed")

type httpServerConfig struct {
	allowNonLoopback bool
}

// HTTPServerOption configures optional HTTPServer settings.
type HTTPServerOption func(*httpServerConfig)

// WithAllowNonLoopback controls whether NewHTTPServer permits non-loopback bind
// addresses (defaults to false, restricting binds to loopback interfaces).
func WithAllowNonLoopback(allow bool) HTTPServerOption {
	return func(c *httpServerConfig) {
		c.allowNonLoopback = allow
	}
}

// HTTPServer serves point-in-time JSON telemetry over HTTP on /status.
type HTTPServer struct {
	addr   string
	source Snapshotter
	listen func(network, address string) (net.Listener, error)

	mu        sync.Mutex
	srv       *http.Server
	boundAddr string
	started   bool
	closed    bool
	doneCh    chan struct{}
}

// NewHTTPServer validates addr and constructs a hardened HTTPServer backed by source.
// By default, non-loopback bind addresses are rejected unless WithAllowNonLoopback(true) is passed.
func NewHTTPServer(addr string, source Snapshotter, opts ...HTTPServerOption) (*HTTPServer, error) {
	if source == nil {
		return nil, errors.New("telemetry snapshot source must not be nil")
	}
	var cfg httpServerConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if err := ValidateListenAddr(addr, cfg.allowNonLoopback); err != nil {
		return nil, err
	}

	s := &HTTPServer{
		addr:   addr,
		source: source,
		listen: net.Listen,
	}
	s.srv = &http.Server{
		Addr:              addr,
		Handler:           http.HandlerFunc(s.serveHTTP),
		ReadHeaderTimeout: httpReadHeaderTimeout,
		ReadTimeout:       httpReadTimeout,
		WriteTimeout:      httpWriteTimeout,
		IdleTimeout:       httpIdleTimeout,
		MaxHeaderBytes:    httpMaxHeaderBytes,
	}
	return s, nil
}

// Start binds the TCP listener synchronously and begins serving HTTP requests in
// a background goroutine. Start is idempotent once running and returns
// ErrHTTPServerClosed if Shutdown has already been called.
func (s *HTTPServer) Start() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrHTTPServerClosed
	}
	if s.started {
		s.mu.Unlock()
		return nil
	}

	ln, err := s.listen("tcp", s.addr)
	if err != nil {
		s.mu.Unlock()
		return fmt.Errorf("listen telemetry HTTP server on %q: %w", s.addr, err)
	}

	doneCh := make(chan struct{})
	s.boundAddr = ln.Addr().String()
	s.started = true
	s.doneCh = doneCh
	srv := s.srv
	s.mu.Unlock()

	go func() {
		defer close(doneCh)
		_ = srv.Serve(ln)
	}()

	return nil
}

// Addr returns the bound listener address ("host:port"), or "" before Start
// succeeds. The bound address remains available after Shutdown.
func (s *HTTPServer) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.boundAddr
}

// Shutdown gracefully stops the HTTP server and waits for the serving goroutine
// to exit. Shutdown is idempotent and safe to call before Start, after a failed
// Start, or concurrently from multiple goroutines.
func (s *HTTPServer) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	s.mu.Lock()
	s.closed = true
	started := s.started
	srv := s.srv
	doneCh := s.doneCh
	s.mu.Unlock()

	if !started {
		return nil
	}

	err := srv.Shutdown(ctx)
	<-doneCh
	return err
}

func (s *HTTPServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")

	// Check exact path before method so unknown paths always return 404 without
	// redirects or 405 responses.
	if r.URL.Path != "/status" {
		http.NotFound(w, r)
		return
	}

	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
		return
	}

	payload, err := json.Marshal(s.source.SnapshotNow())
	if err != nil {
		http.Error(w, "failed to marshal telemetry snapshot", http.StatusInternalServerError)
		return
	}
	body := append(payload, '\n')

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodGet {
		_, _ = w.Write(body)
	}
}
