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

// Package mongotest provides in-memory MongoDB OP_MSG wire deployments,
// deterministic B-tree collection fakes, and BSON command/filter helpers for
// hermetic unit tests.
//
// This package is strictly test-only and must never be imported by production
// packages or binaries.
package mongotest

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/event"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/address"
	"go.mongodb.org/mongo-driver/mongo/description"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/x/bsonx/bsoncore"
	"go.mongodb.org/mongo-driver/x/mongo/driver"
	"go.mongodb.org/mongo-driver/x/mongo/driver/topology"
	"go.mongodb.org/mongo-driver/x/mongo/driver/wiremessage"
)

// Handler processes a decoded OP_MSG command and returns the BSON reply
// document. docSeqLen is the total number of documents carried in OP_MSG
// DocumentSequence sections. Deployment auto-acknowledges ping, endSessions,
// and killCursors before invoking Handler. Returning nil simulates an abrupt
// connection close (io.EOF).
type Handler func(ctx context.Context, cmdName string, cmd bson.Raw, docSeqLen int) bson.D

var mockSessionTimeout int64 = 30

var mockServerDesc = description.Server{
	CanonicalAddr:            address.Address("127.0.0.1:27017"),
	MaxDocumentSize:          16 * 1024 * 1024,
	MaxMessageSize:           48 * 1024 * 1024,
	MaxBatchCount:            100000,
	SessionTimeoutMinutes:    30,
	SessionTimeoutMinutesPtr: &mockSessionTimeout,
	Kind:                     description.RSPrimary,
	WireVersion: &description.VersionRange{
		Max: topology.SupportedWireVersions.Max,
	},
}

type zeroRTTMonitor struct{}

func (zeroRTTMonitor) EWMA() time.Duration { return 0 }
func (zeroRTTMonitor) Min() time.Duration  { return 0 }
func (zeroRTTMonitor) P90() time.Duration  { return 0 }
func (zeroRTTMonitor) Stats() string       { return "" }

func newTopologyUpdates() chan description.Topology {
	updates := make(chan description.Topology, 1)
	updates <- description.Topology{
		SessionTimeoutMinutes:    30,
		SessionTimeoutMinutesPtr: &mockSessionTimeout,
	}
	return updates
}

func marshalOpMsgReply(reply bson.D) ([]byte, error) {
	resBytes, err := bson.Marshal(reply)
	if err != nil {
		return nil, err
	}
	var dst []byte
	idx, dst := wiremessage.AppendHeaderStart(dst, wiremessage.NextRequestID(), 0, wiremessage.OpMsg)
	dst = wiremessage.AppendMsgFlags(dst, 0)
	dst = wiremessage.AppendMsgSectionType(dst, wiremessage.SingleDocument)
	dst = append(dst, resBytes...)
	return bsoncore.UpdateLength(dst, idx, int32(len(dst[idx:]))), nil
}

// Deployment is a race-safe, context-aware in-memory driver.Deployment speaking OP_MSG.
type Deployment struct {
	handler Handler
	updates chan description.Topology
}

// NewDeployment constructs a race-safe OP_MSG Deployment backed by handler.
func NewDeployment(handler Handler) *Deployment {
	return &Deployment{
		handler: handler,
		updates: newTopologyUpdates(),
	}
}

// SelectServer returns d as a single in-memory server unless ctx is already done.
func (d *Deployment) SelectServer(ctx context.Context, _ description.ServerSelector) (driver.Server, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return d, nil
}

// Connection returns a fresh per-operation OP_MSG connection unless ctx is already done.
func (d *Deployment) Connection(ctx context.Context) (driver.Connection, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &opMsgConn{handler: d.handler}, nil
}

// Kind reports description.Single.
func (*Deployment) Kind() description.TopologyKind { return description.Single }

// RTTMonitor returns a zero-latency RTT monitor.
func (*Deployment) RTTMonitor() driver.RTTMonitor { return zeroRTTMonitor{} }

// Subscribe returns a topology subscription preloaded with a primary description.
func (d *Deployment) Subscribe() (*driver.Subscription, error) {
	return &driver.Subscription{Updates: d.updates}, nil
}

// Unsubscribe is a no-op for the in-memory deployment.
func (*Deployment) Unsubscribe(*driver.Subscription) error { return nil }

type opMsgConn struct {
	handler Handler
	reply   bson.D
}

func decodeOpMsg(wm []byte) (string, bson.Raw, int, error) {
	_, _, _, opCode, rem, ok := wiremessage.ReadHeader(wm)
	if !ok || opCode != wiremessage.OpMsg {
		return "", nil, 0, errors.New("unsupported wire message opcode")
	}
	flags, body, ok := wiremessage.ReadMsgFlags(rem)
	if !ok {
		return "", nil, 0, errors.New("malformed OP_MSG flags")
	}
	if flags&wiremessage.ChecksumPresent != 0 && len(body) >= 4 {
		body = body[:len(body)-4]
	}
	var cmdRaw bson.Raw
	var docSeqLen int
	for len(body) > 0 {
		stype, next, ok := wiremessage.ReadMsgSectionType(body)
		if !ok {
			return "", nil, 0, errors.New("malformed OP_MSG section")
		}
		switch stype {
		case wiremessage.SingleDocument:
			var doc bsoncore.Document
			if doc, body, ok = wiremessage.ReadMsgSectionSingleDocument(next); !ok {
				return "", nil, 0, errors.New("malformed OP_MSG document")
			}
			cmdRaw = bson.Raw(doc)
		case wiremessage.DocumentSequence:
			var docs []bsoncore.Document
			if _, docs, body, ok = wiremessage.ReadMsgSectionDocumentSequence(next); !ok {
				return "", nil, 0, errors.New("malformed OP_MSG sequence")
			}
			docSeqLen += len(docs)
		default:
			return "", nil, 0, errors.New("unknown OP_MSG section type")
		}
	}
	var cmdName string
	if elems, err := cmdRaw.Elements(); err == nil && len(elems) > 0 {
		cmdName = elems[0].Key()
	}
	return cmdName, cmdRaw, docSeqLen, nil
}

func (c *opMsgConn) WriteWireMessage(ctx context.Context, wm []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	cmdName, cmdRaw, docSeqLen, err := decodeOpMsg(wm)
	if err != nil {
		return err
	}
	switch cmdName {
	case "ping", "endSessions", "killCursors":
		c.reply = bson.D{{Key: "ok", Value: 1}}
	default:
		if c.handler != nil {
			c.reply = c.handler(ctx, cmdName, cmdRaw, docSeqLen)
		} else {
			c.reply = bson.D{{Key: "ok", Value: 1}}
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.reply == nil {
		return io.EOF
	}
	return nil
}

func (c *opMsgConn) ReadWireMessage(ctx context.Context) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.reply == nil {
		return nil, errors.New("no mock reply queued")
	}
	reply := c.reply
	c.reply = nil
	return marshalOpMsgReply(reply)
}

func (*opMsgConn) Description() description.Server { return mockServerDesc }
func (*opMsgConn) Close() error                    { return nil }
func (*opMsgConn) ID() string                      { return "opmsg-mock-conn" }
func (*opMsgConn) ServerConnectionID() *int64      { return nil }
func (*opMsgConn) DriverConnectionID() uint64      { return 1 }
func (*opMsgConn) Address() address.Address        { return mockServerDesc.CanonicalAddr }
func (*opMsgConn) Stale() bool                     { return false }
func (*opMsgConn) OIDCTokenGenID() uint64          { return 0 }
func (*opMsgConn) SetOIDCTokenGenID(uint64)        {}

// QueueDeployment is a single-flight FIFO driver.Deployment whose replies are
// enqueued (for example, from a CommandMonitor.Started hook) before each
// ReadWireMessage. Construct via NewQueueDeployment; the zero value is not
// usable. Its response queue is mutex-guarded and its topology subscription
// channel is eagerly initialized, but callers running concurrent in-flight
// commands should use Deployment instead.
type QueueDeployment struct {
	conn    *queueConn
	updates chan description.Topology
}

type queueConn struct {
	mu        sync.Mutex
	responses []bson.D
}

// NewQueueDeployment constructs an initialized single-flight FIFO QueueDeployment.
func NewQueueDeployment() *QueueDeployment {
	return &QueueDeployment{
		conn:    &queueConn{},
		updates: newTopologyUpdates(),
	}
}

// EnqueueResponse appends resp to the FIFO reply queue.
func (d *QueueDeployment) EnqueueResponse(resp bson.D) {
	d.conn.mu.Lock()
	defer d.conn.mu.Unlock()
	d.conn.responses = append(d.conn.responses, resp)
}

// SelectServer returns d as a single in-memory server.
func (d *QueueDeployment) SelectServer(context.Context, description.ServerSelector) (driver.Server, error) {
	return d, nil
}

// Kind reports description.Single.
func (*QueueDeployment) Kind() description.TopologyKind { return description.Single }

// Connection returns the shared FIFO connection.
func (d *QueueDeployment) Connection(context.Context) (driver.Connection, error) {
	return d.conn, nil
}

// RTTMonitor returns a zero-latency RTT monitor.
func (*QueueDeployment) RTTMonitor() driver.RTTMonitor { return zeroRTTMonitor{} }

// Subscribe returns the preloaded topology subscription.
func (d *QueueDeployment) Subscribe() (*driver.Subscription, error) {
	return &driver.Subscription{Updates: d.updates}, nil
}

// Unsubscribe is a no-op for the in-memory deployment.
func (*QueueDeployment) Unsubscribe(*driver.Subscription) error { return nil }

func (*queueConn) WriteWireMessage(ctx context.Context, _ []byte) error {
	return ctx.Err()
}

func (c *queueConn) ReadWireMessage(ctx context.Context) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.mu.Lock()
	if len(c.responses) == 0 {
		c.mu.Unlock()
		return nil, errors.New("no mock responses remaining")
	}
	next := c.responses[0]
	c.responses = c.responses[1:]
	c.mu.Unlock()

	return marshalOpMsgReply(next)
}

func (*queueConn) Description() description.Server { return mockServerDesc }
func (*queueConn) Close() error                    { return nil }
func (*queueConn) ID() string                      { return "mock-conn-1" }
func (*queueConn) ServerConnectionID() *int64      { return nil }
func (*queueConn) DriverConnectionID() uint64      { return 1 }
func (*queueConn) Address() address.Address        { return mockServerDesc.CanonicalAddr }
func (*queueConn) Stale() bool                     { return false }
func (*queueConn) OIDCTokenGenID() uint64          { return 0 }
func (*queueConn) SetOIDCTokenGenID(uint64)        {}

type collectionConfig struct {
	onSucceeded func(context.Context, *event.CommandSucceededEvent)
	hasScan     bool
	scanIDs     []any
	failGetMore bool
	onGetMore   func()
}

// CollectionOption configures optional behavior on NewCollection.
type CollectionOption func(*collectionConfig)

// WithOnSucceeded attaches a CommandMonitor.Succeeded hook to NewCollection.
func WithOnSucceeded(fn func(context.Context, *event.CommandSucceededEvent)) CollectionOption {
	return func(c *collectionConfig) { c.onSucceeded = fn }
}

// WithScanCursor configures NewCollection with a B-tree scan cursor handler
// when no explicit Handler is provided.
func WithScanCursor(ids []any, failGetMore bool, onGetMore func()) CollectionOption {
	return func(c *collectionConfig) {
		c.hasScan, c.scanIDs, c.failGetMore, c.onGetMore = true, ids, failGetMore, onGetMore
	}
}

func disconnectWithTimeout(client *mongo.Client) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = client.Disconnect(ctx)
}

// ConnectClient connects a *mongo.Client backed by a race-safe OP_MSG Deployment.
// The returned client is unowned: callers are responsible for disconnecting or
// closing it (for example, via a wrapper's single Close cleanup).
func ConnectClient(
	t testing.TB,
	handler Handler,
	onStarted func(context.Context, *event.CommandStartedEvent),
	onSucceeded func(context.Context, *event.CommandSucceededEvent),
) *mongo.Client {
	t.Helper()
	clientOpts := options.Client()
	clientOpts.Deployment = NewDeployment(handler)
	if onStarted != nil || onSucceeded != nil {
		clientOpts.SetMonitor(&event.CommandMonitor{
			Started:   onStarted,
			Succeeded: onSucceeded,
		})
	}
	client, err := mongo.Connect(t.Context(), clientOpts)
	if err != nil {
		t.Fatalf("mongo.Connect(mock) failed: %v", err)
	}
	return client
}

// NewCollection returns a *mongo.Collection backed by Deployment and registers
// t.Cleanup to disconnect the underlying client with a bounded 5s timeout.
func NewCollection(t testing.TB, dbName, collName string, handler Handler, opts ...CollectionOption) *mongo.Collection {
	t.Helper()
	var cfg collectionConfig
	for _, opt := range opts {
		opt(&cfg)
	}
	if handler == nil && cfg.hasScan {
		handler = NewScanCursorHandler(dbName, collName, cfg.scanIDs, cfg.failGetMore, cfg.onGetMore)
	}
	client := ConnectClient(t, handler, nil, cfg.onSucceeded)
	t.Cleanup(func() { disconnectWithTimeout(client) })
	return client.Database(dbName).Collection(collName)
}

// NewBTreeClient returns a *mongo.Client backed by a race-safe OP_MSG Deployment
// routing each command to store.Respond. Registers t.Cleanup to disconnect the
// client with a bounded 5s timeout.
func NewBTreeClient(t testing.TB, store *BTreeCollection, onStarted func(*event.CommandStartedEvent)) *mongo.Client {
	t.Helper()
	if store == nil {
		t.Fatal("mongotest.NewBTreeClient: store must not be nil")
	}
	var startedHook func(context.Context, *event.CommandStartedEvent)
	if onStarted != nil {
		startedHook = func(_ context.Context, cse *event.CommandStartedEvent) {
			onStarted(cse)
		}
	}
	handler := func(_ context.Context, cmdName string, cmd bson.Raw, _ int) bson.D {
		dbName, _ := cmd.Lookup("$db").StringValueOK()
		return store.Respond(dbName, cmdName, cmd)
	}
	client := ConnectClient(t, handler, startedHook, nil)
	t.Cleanup(func() { disconnectWithTimeout(client) })
	return client
}
