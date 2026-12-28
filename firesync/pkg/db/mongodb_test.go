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

package db

import (
	"context"
	"crypto/tls"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"go.mongodb.org/mongo-driver/event"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

func TestSetFullDocumentMode(t *testing.T) {
	tests := []struct {
		input    string
		expected options.FullDocument
	}{
		{"updateLookup", options.UpdateLookup},
		{"whenAvailable", options.WhenAvailable},
		{"required", options.Required},
		{"default", options.Default},
		{"", options.UpdateLookup}, // default fallback
	}

	for _, tt := range tests {
		m := &MongoDB{}
		m.SetFullDocumentMode(tt.input)
		if got := m.GetFullDocument(); got != tt.expected {
			t.Errorf("SetFullDocumentMode(%q) = %q, expected %q", tt.input, got, tt.expected)
		}
	}
}

func TestNewMongoDBFromClient(t *testing.T) {
	t.Run("validation_errors", func(t *testing.T) {
		validClient, err := mongo.Connect(t.Context(), options.Client().ApplyURI("mongodb://127.0.0.1:27017"))
		if err != nil {
			t.Fatalf("mongo.Connect() error = %v", err)
		}
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = validClient.Disconnect(ctx)
		})

		tests := []struct {
			name         string
			client       *mongo.Client
			databaseName string
		}{
			{
				name:         "nil_client",
				client:       nil,
				databaseName: "appdb",
			},
			{
				name:         "empty_database_name",
				client:       validClient,
				databaseName: "",
			},
			{
				name:         "whitespace_database_name",
				client:       validClient,
				databaseName: " \t\n ",
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := NewMongoDBFromClient(tc.client, tc.databaseName, nil); err == nil {
					t.Errorf("NewMongoDBFromClient(%p, %q, nil) error = nil, want error", tc.client, tc.databaseName)
				}
			})
		}
	})

	t.Run("valid_defaults_nil_logger_and_closes", func(t *testing.T) {
		client, err := mongo.Connect(t.Context(), options.Client().ApplyURI("mongodb://127.0.0.1:27017"))
		if err != nil {
			t.Fatalf("mongo.Connect() error = %v", err)
		}

		m, err := NewMongoDBFromClient(client, "appdb", nil)
		if err != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = client.Disconnect(ctx)
			t.Fatalf("NewMongoDBFromClient() error = %v", err)
		}

		if m.GetClient() != client {
			t.Errorf("GetClient() = %p, want %p", m.GetClient(), client)
		}
		if got := m.GetDatabaseName(); got != "appdb" {
			t.Errorf("GetDatabaseName() = %q, want %q", got, "appdb")
		}
		if m.log == nil {
			t.Error("m.log = nil, want non-nil default logger")
		}
		if got := cap(m.indexSemaphore); got != 1 {
			t.Errorf("cap(indexSemaphore) = %d, want 1", got)
		}
		if err := m.Close(t.Context()); err != nil {
			t.Errorf("Close() error = %v", err)
		}
	})

	t.Run("preserves_provided_logger", func(t *testing.T) {
		client, err := mongo.Connect(t.Context(), options.Client().ApplyURI("mongodb://127.0.0.1:27017"))
		if err != nil {
			t.Fatalf("mongo.Connect() error = %v", err)
		}

		customLog := logger.New()
		m, err := NewMongoDBFromClient(client, "customdb", customLog)
		if err != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = client.Disconnect(ctx)
			t.Fatalf("NewMongoDBFromClient() error = %v", err)
		}

		if m.log != customLog {
			t.Errorf("m.log = %p, want %p", m.log, customLog)
		}
		if err := m.Close(t.Context()); err != nil {
			t.Errorf("Close() error = %v", err)
		}
	})
}

func TestNewMongoDB_DisconnectsOnPingFailure(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen() error = %v", err)
	}
	addr := ln.Addr().String()
	// Close listener immediately so ping fails deterministically via connection refused.
	_ = ln.Close()

	var poolCreated, poolClosed atomic.Int32
	monitor := &event.PoolMonitor{
		Event: func(e *event.PoolEvent) {
			switch e.Type {
			case event.PoolCreated:
				poolCreated.Add(1)
			case event.PoolClosedEvent:
				poolClosed.Add(1)
			}
		},
	}

	uri := "mongodb://" + addr + "/?serverSelectionTimeoutMS=100&connectTimeoutMS=100"
	_, pingErr := NewMongoDB(uri, "testdb", 0, 2, 0, monitor, nil)
	if pingErr == nil {
		t.Fatal("NewMongoDB() error = nil, want ping failure")
	}
	if poolCreated.Load() == 0 {
		t.Fatal("expected MongoDB driver pool to be created before ping failure")
	}
	if poolClosed.Load() < poolCreated.Load() {
		t.Fatalf("poolClosed=%d < poolCreated=%d: client was not disconnected on ping failure", poolClosed.Load(), poolCreated.Load())
	}
}

func TestBuildClientOptions_EnforcesTLS12Minimum(t *testing.T) {
	tests := []struct {
		name          string
		uri           string
		socketTimeout time.Duration
		wantTLS       bool
		wantMinTLS    uint16
	}{
		{
			name:          "tls_true_with_socket_timeout",
			uri:           "mongodb://127.0.0.1:27017/db?tls=true",
			socketTimeout: 120 * time.Second,
			wantTLS:       true,
			wantMinTLS:    tls.VersionTLS12,
		},
		{
			name:          "ssl_true_async_index_no_socket_timeout",
			uri:           "mongodb://127.0.0.1:27017/db?ssl=true",
			socketTimeout: 0,
			wantTLS:       true,
			wantMinTLS:    tls.VersionTLS12,
		},
		{
			name:          "plaintext_uri_leaves_tls_nil",
			uri:           "mongodb://127.0.0.1:27017/db",
			socketTimeout: 120 * time.Second,
			wantTLS:       false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			opts := buildClientOptions(tc.uri, 1, 4, 10*time.Second, tc.socketTimeout, nil, "")
			if err := opts.Validate(); err != nil {
				t.Fatalf("opts.Validate() error = %v", err)
			}
			if tc.wantTLS {
				if opts.TLSConfig == nil {
					t.Fatal("opts.TLSConfig = nil, want non-nil *tls.Config")
				}
				if opts.TLSConfig.MinVersion != tc.wantMinTLS {
					t.Errorf("opts.TLSConfig.MinVersion = %#x, want %#x", opts.TLSConfig.MinVersion, tc.wantMinTLS)
				}
			} else if opts.TLSConfig != nil {
				t.Errorf("opts.TLSConfig = %+v, want nil for plaintext URI", opts.TLSConfig)
			}

			if tc.socketTimeout > 0 {
				if opts.SocketTimeout == nil || *opts.SocketTimeout != tc.socketTimeout {
					t.Errorf("opts.SocketTimeout = %v, want %v", opts.SocketTimeout, tc.socketTimeout)
				}
			} else if opts.SocketTimeout != nil {
				t.Errorf("opts.SocketTimeout = %v, want nil when socketTimeout=0", *opts.SocketTimeout)
			}
		})
	}
}
