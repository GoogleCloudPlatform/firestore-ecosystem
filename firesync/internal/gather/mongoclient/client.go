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

// Package mongoclient defines the narrow read-only MongoDB driver interface shared across
// the standard (v2.10.1), legacy36 (v2.1.0), and legacy26 (v1.10.6) build variants.
package mongoclient

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"
)

// ProbeBurstComment is attached to firesync gather's duty-cycled Change Stream probe cursors
// so $currentOp idleCursor inspection can exclude firesync gather's own probe streams.
const ProbeBurstComment = "firesync-gather-probe-burst"

// KV represents an ordered BSON document key-value pair so callers can build
// MongoDB commands and aggregation pipelines without coupling to driver v1 or v2 types.
// Value may be a Go scalar, time.Time, RegexValue, ObjectIDValue, BinaryValue, TimestampValue,
// RawBSONDocument, []KV (embedded document), or []any (array of scalars / []KV).
type KV struct {
	Key   string
	Value any
}

// RegexValue represents a driver-neutral BSON regular expression.
type RegexValue struct {
	Pattern string
	Options string
}

// ObjectIDValue represents a driver-neutral 12-byte BSON ObjectID.
type ObjectIDValue [12]byte

// BinaryValue represents a driver-neutral BSON binary payload.
type BinaryValue struct {
	Subtype byte
	Data    []byte
}

// TimestampValue represents a driver-neutral BSON timestamp.
type TimestampValue struct {
	T uint32
	I uint32
}

// RawBSONDocument represents a driver-neutral pre-encoded BSON document payload.
type RawBSONDocument []byte

// ConnectOptions controls read-only connection behavior across driver variants.
type ConnectOptions struct {
	URI                    string
	AppName                string
	DirectConnection       bool
	AllowInsecureTransport bool
	ConnectTimeout         time.Duration
	ServerSelectionTimeout time.Duration
}

// DriverInfo describes the compiled MongoDB Go driver variant and its supported server range.
type DriverInfo struct {
	Variant        string // "standard", "legacy36", "legacy26"
	DriverModule   string
	DriverVersion  string
	MinMongoServer string
	MaxMongoServer string
	WireRange      string
}

// Summary formats DriverInfo for CLI version output and capture metadata.
func (d DriverInfo) Summary() string {
	return fmt.Sprintf("%s %s (MongoDB %s-%s, wire %s)",
		d.DriverModule, d.DriverVersion, d.MinMongoServer, d.MaxMongoServer, d.WireRange)
}

// Client is the narrow, read-only MongoDB driver interface shared by all three
// build variants (v2.10.1 standard, v2.1.0 legacy36, and v1.10.6 legacy26).
// Methods returning raw BSON return standard wire-format bytes that callers decode
// uniformly regardless of the underlying driver version.
type Client interface {
	Ping(ctx context.Context) error
	Disconnect(ctx context.Context) error
	ListDatabaseNames(ctx context.Context) ([]string, error)
	ListCollectionNames(ctx context.Context, db string) ([]string, error)
	EstimatedDocumentCount(ctx context.Context, db, coll string) (int64, error)
	RunCommandRaw(ctx context.Context, db string, cmd []KV) ([]byte, error)
	ListIndexesRaw(ctx context.Context, db, coll string) ([][]byte, error)
	AggregateRaw(ctx context.Context, db, coll string, pipeline [][]KV) ([][]byte, error)
	FindRaw(ctx context.Context, db, coll string, sortField string, sortDesc bool, limit int64) ([][]byte, error)
	WatchClusterRaw(ctx context.Context, fullDoc bool, maxAwait time.Duration, maxEvents int, onEvent func(raw []byte) bool) error
	WatchCollectionRaw(ctx context.Context, db, coll string, fullDoc bool, maxAwait time.Duration, maxEvents int, onEvent func(raw []byte) bool) error
}

// FilteredFinder is an optional extension implemented by live driver clients to push a BSON
// filter document server-side on Find queries.
type FilteredFinder interface {
	FindRawWithFilter(ctx context.Context, db, coll string, filter []KV, sortField string, sortDesc bool, limit int64) ([][]byte, error)
}

// CollectionLister is an optional extension implemented by live driver clients to iterate
// listCollections via a server-pinned native cursor (avoiding pooled getMore routing errors).
type CollectionLister interface {
	ListCollectionsRaw(ctx context.Context, db string) ([][]byte, error)
}

// ConnectorFunc establishes a read-only Client connection.
type ConnectorFunc func(ctx context.Context, opts ConnectOptions) (Client, error)

var (
	regMu         sync.RWMutex
	activeConnect ConnectorFunc
	activeInfo    func() DriverInfo
)

// RegisterDriver sets the active MongoDB driver backend (defaulting to mongo-driver/v2,
// overridden by the legacy MongoDB 2.6-6.0 binary which links mongo-driver v1.10.6).
func RegisterDriver(connect ConnectorFunc, info func() DriverInfo) {
	regMu.Lock()
	defer regMu.Unlock()
	activeConnect = connect
	activeInfo = info
}

// SnapshotDriver captures the currently registered driver backend and returns a restore function.
func SnapshotDriver() func() {
	regMu.RLock()
	prevConnect := activeConnect
	prevInfo := activeInfo
	regMu.RUnlock()
	return func() {
		RegisterDriver(prevConnect, prevInfo)
	}
}

// Connect establishes a read-only MongoDB connection using the active compiled driver.
func Connect(ctx context.Context, opts ConnectOptions) (Client, error) {
	regMu.RLock()
	fn := activeConnect
	regMu.RUnlock()
	if fn == nil {
		return nil, fmt.Errorf("no MongoDB driver backend registered")
	}
	return fn(ctx, opts)
}

// CurrentDriverInfo returns compatibility metadata for the active compiled driver.
func CurrentDriverInfo() DriverInfo {
	regMu.RLock()
	fn := activeInfo
	regMu.RUnlock()
	if fn == nil {
		return DriverInfo{Variant: "unknown"}
	}
	return fn()
}

// WrapWireVersionHint appends an actionable binary-selection hint when a MongoDB
// wire-protocol compatibility error occurs during handshake or ping.
func WrapWireVersionHint(err error) error {
	if err == nil {
		return nil
	}
	lower := strings.ToLower(err.Error())
	if strings.Contains(lower, "wire version") {
		info := CurrentDriverInfo()
		return fmt.Errorf("%w (hint: this binary uses %s; for MongoDB 3.6-4.2 use firesync-gather-mongo36, for MongoDB 2.6-3.4 use firesync-gather-mongo26, and for MongoDB 4.4-9.0+ use standard firesync gather)", err, info.Summary())
	}
	return err
}

// ClampMaxAwait bounds a Change Stream maxAwaitTime duration below ctx's remaining
// deadline so short timed bursts do not send server-side await durations exceeding
// the client context timeout.
func ClampMaxAwait(ctx context.Context, maxAwait time.Duration) time.Duration {
	if ctx == nil {
		return maxAwait
	}
	if dl, ok := ctx.Deadline(); ok {
		if rem := time.Until(dl); rem > 0 && maxAwait >= rem {
			clamped := rem / 2
			if clamped < 100*time.Millisecond {
				clamped = 100 * time.Millisecond
			}
			if clamped >= rem {
				clamped = rem / 4
			}
			if clamped < time.Millisecond {
				clamped = time.Millisecond
			}
			return clamped
		}
	}
	return maxAwait
}

// IsBurstContextExpired reports whether ctx is already done or has less than
// margin remaining before its deadline.
func IsBurstContextExpired(ctx context.Context, margin time.Duration) bool {
	if ctx == nil {
		return false
	}
	if ctx.Err() != nil {
		return true
	}
	if dl, ok := ctx.Deadline(); ok {
		rem := time.Until(dl)
		return rem <= 0 || rem < margin
	}
	return false
}

// IsBurstTimeoutErr reports whether err represents normal completion of a timed
// Change Stream burst rather than an operational or feature-support failure.
// mongo-driver/v2 can return a server-side timeout boundary error (e.g.
// "calculated server-side timeout (0 ms) is less than or equal to 0" or
// "Timeout would be exceeded") right before ctx.Err() transitions to non-nil.
func IsBurstTimeoutErr(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	if ctx != nil && ctx.Err() != nil {
		return true
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "calculated server-side timeout") ||
		strings.Contains(lower, "timeout would be exceeded") ||
		strings.Contains(lower, "context deadline exceeded") ||
		strings.Contains(lower, "context canceled")
}
