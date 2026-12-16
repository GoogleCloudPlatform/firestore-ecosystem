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

//go:build !legacy26

package mongoclient

import (
	"context"
	"runtime/debug"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

const driverV2Module = "go.mongodb.org/mongo-driver/v2"

func init() {
	RegisterDriver(connectV2, v2DriverInfo)
}

// v2DriverInfo inspects the compiled v2 driver version from Go build info
// to report exact MongoDB server compatibility bounds.
func v2DriverInfo() DriverInfo {
	ver := "v2"
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, dep := range bi.Deps {
			if dep.Path == driverV2Module {
				if dep.Replace != nil && dep.Replace.Version != "" {
					ver = dep.Replace.Version
				} else if dep.Version != "" {
					ver = dep.Version
				}
				break
			}
		}
	}
	info := DriverInfo{
		Variant:        "standard",
		DriverModule:   driverV2Module,
		DriverVersion:  ver,
		MinMongoServer: "4.4",
		MaxMongoServer: "9.0+",
		WireRange:      "9..29",
	}
	switch {
	case strings.HasPrefix(ver, "v2.0."), strings.HasPrefix(ver, "v2.1."):
		info.Variant = "legacy36"
		info.MinMongoServer = "3.6"
		info.MaxMongoServer = "8.0"
		info.WireRange = "6..25"
	case strings.HasPrefix(ver, "v2.2."), strings.HasPrefix(ver, "v2.3."):
		info.MinMongoServer = "4.0"
		info.MaxMongoServer = "8.0"
		info.WireRange = "7..25"
	case strings.HasPrefix(ver, "v2.4."), strings.HasPrefix(ver, "v2.5."),
		strings.HasPrefix(ver, "v2.6."), strings.HasPrefix(ver, "v2.7."):
		info.MinMongoServer = "4.2"
		info.MaxMongoServer = "8.0"
		info.WireRange = "8..25"
	case strings.HasPrefix(ver, "v2.8."):
		info.MinMongoServer = "4.2"
		info.MaxMongoServer = "9.0+"
		info.WireRange = "8..29"
	}
	return info
}

type v2Client struct {
	c *mongo.Client
}

// buildV2ClientOptions constructs read-only mongo-driver/v2 options, validating
// transport security and enforcing TLS 1.2+ whenever TLS is enabled.
func buildV2ClientOptions(opts ConnectOptions) (*options.ClientOptions, error) {
	if _, err := ValidateTransportSecurity(opts.URI, opts.AllowInsecureTransport); err != nil {
		return nil, err
	}
	_, tlsEnabled, err := InspectConnectionTransport(opts.URI)
	if err != nil {
		return nil, err
	}
	cOpts := options.Client().
		ApplyURI(opts.URI).
		SetReadPreference(readpref.SecondaryPreferred())
	if opts.AppName != "" {
		cOpts.SetAppName(opts.AppName)
	}
	if opts.DirectConnection {
		cOpts.SetDirect(true)
	}
	if opts.ConnectTimeout > 0 {
		cOpts.SetConnectTimeout(opts.ConnectTimeout)
	}
	if opts.ServerSelectionTimeout > 0 {
		cOpts.SetServerSelectionTimeout(opts.ServerSelectionTimeout)
	}
	if tlsCfg := EnforceMinTLSVersion(cOpts.TLSConfig, tlsEnabled); tlsCfg != nil {
		cOpts.SetTLSConfig(tlsCfg)
	}
	return cOpts, nil
}

// connectV2 establishes a read-only MongoDB connection using mongo-driver/v2.
func connectV2(_ context.Context, opts ConnectOptions) (Client, error) {
	cOpts, err := buildV2ClientOptions(opts)
	if err != nil {
		return nil, err
	}
	c, err := mongo.Connect(cOpts)
	if err != nil {
		return nil, WrapWireVersionHint(err)
	}
	return &v2Client{c: c}, nil
}

func (v *v2Client) Ping(ctx context.Context) error {
	return WrapWireVersionHint(v.c.Ping(ctx, readpref.SecondaryPreferred()))
}

func (v *v2Client) Disconnect(ctx context.Context) error {
	return v.c.Disconnect(ctx)
}

func (v *v2Client) ListDatabaseNames(ctx context.Context) ([]string, error) {
	return v.c.ListDatabaseNames(ctx, bson.D{})
}

func (v *v2Client) ListCollectionNames(ctx context.Context, db string) ([]string, error) {
	return v.c.Database(db).ListCollectionNames(ctx, bson.D{})
}

func (v *v2Client) ListCollectionsRaw(ctx context.Context, db string) ([][]byte, error) {
	cur, err := v.c.Database(db).ListCollections(ctx, bson.D{})
	if err != nil {
		return nil, err
	}
	defer closeCursorV2(ctx, cur)
	return drainCursorV2(ctx, cur)
}

func (v *v2Client) EstimatedDocumentCount(ctx context.Context, db, coll string) (int64, error) {
	return v.c.Database(db).Collection(coll).EstimatedDocumentCount(ctx)
}

func (v *v2Client) RunCommandRaw(ctx context.Context, db string, cmd []KV) ([]byte, error) {
	raw, err := v.c.Database(db).RunCommand(ctx, toBSOND(cmd)).Raw()
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), raw...), nil
}

func (v *v2Client) ListIndexesRaw(ctx context.Context, db, coll string) ([][]byte, error) {
	cur, err := v.c.Database(db).Collection(coll).Indexes().List(ctx)
	if err != nil {
		return nil, err
	}
	defer closeCursorV2(ctx, cur)
	return drainCursorV2(ctx, cur)
}

func (v *v2Client) AggregateRaw(ctx context.Context, db, coll string, pipeline [][]KV) ([][]byte, error) {
	pipe := make(bson.A, 0, len(pipeline))
	for _, stage := range pipeline {
		pipe = append(pipe, toBSOND(stage))
	}
	var (
		cur *mongo.Cursor
		err error
	)
	if coll == "" {
		cur, err = v.c.Database(db).Aggregate(ctx, pipe)
	} else {
		cur, err = v.c.Database(db).Collection(coll).Aggregate(ctx, pipe)
	}
	if err != nil {
		return nil, err
	}
	defer closeCursorV2(ctx, cur)
	return drainCursorV2(ctx, cur)
}

func (v *v2Client) FindRaw(ctx context.Context, db, coll string, sortField string, sortDesc bool, limit int64) ([][]byte, error) {
	return v.FindRawWithFilter(ctx, db, coll, nil, sortField, sortDesc, limit)
}

func (v *v2Client) FindRawWithFilter(ctx context.Context, db, coll string, filter []KV, sortField string, sortDesc bool, limit int64) ([][]byte, error) {
	fOpts := options.Find()
	if sortField != "" {
		dir := 1
		if sortDesc {
			dir = -1
		}
		fOpts.SetSort(bson.D{{Key: sortField, Value: dir}})
	}
	if limit > 0 {
		fOpts.SetLimit(limit)
		batchSize := limit
		if batchSize > 10000 {
			batchSize = 10000
		}
		fOpts.SetBatchSize(int32(batchSize))
	}
	filterDoc := bson.D{}
	if len(filter) > 0 {
		filterDoc = toBSOND(filter)
	}
	cur, err := v.c.Database(db).Collection(coll).Find(ctx, filterDoc, fOpts)
	if err != nil {
		return nil, err
	}
	defer closeCursorV2(ctx, cur)
	return drainCursorV2(ctx, cur)
}

func (v *v2Client) WatchClusterRaw(ctx context.Context, fullDoc bool, maxAwait time.Duration, maxEvents int, onEvent func(raw []byte) bool) error {
	if IsBurstContextExpired(ctx, 250*time.Millisecond) {
		return nil
	}
	csOpts := options.ChangeStream().
		SetMaxAwaitTime(ClampMaxAwait(ctx, maxAwait)).
		SetComment(ProbeBurstComment)
	pipeline := mongo.Pipeline{}
	if fullDoc {
		csOpts.SetFullDocument(options.UpdateLookup)
	} else {
		// Omit fullDocument on insert/replace events when --watch-full-document is disabled
		// so document payloads do not cross the wire, while preserving updateDescription.
		pipeline = mongo.Pipeline{{{Key: "$project", Value: bson.D{{Key: "fullDocument", Value: 0}}}}}
	}
	stream, err := v.c.Watch(ctx, pipeline, csOpts)
	if err != nil {
		if IsBurstTimeoutErr(ctx, err) || IsBurstContextExpired(ctx, 250*time.Millisecond) {
			return nil
		}
		return err
	}
	defer closeStreamV2(ctx, stream)
	return pumpStreamV2(ctx, stream, maxAwait, maxEvents, onEvent)
}

func (v *v2Client) WatchCollectionRaw(ctx context.Context, db, coll string, fullDoc bool, maxAwait time.Duration, maxEvents int, onEvent func(raw []byte) bool) error {
	if IsBurstContextExpired(ctx, 250*time.Millisecond) {
		return nil
	}
	csOpts := options.ChangeStream().
		SetMaxAwaitTime(ClampMaxAwait(ctx, maxAwait)).
		SetComment(ProbeBurstComment)
	pipeline := mongo.Pipeline{}
	if fullDoc {
		csOpts.SetFullDocument(options.UpdateLookup)
	} else {
		pipeline = mongo.Pipeline{{{Key: "$project", Value: bson.D{{Key: "fullDocument", Value: 0}}}}}
	}
	stream, err := v.c.Database(db).Collection(coll).Watch(ctx, pipeline, csOpts)
	if err != nil {
		if IsBurstTimeoutErr(ctx, err) || IsBurstContextExpired(ctx, 250*time.Millisecond) {
			return nil
		}
		return err
	}
	defer closeStreamV2(ctx, stream)
	return pumpStreamV2(ctx, stream, maxAwait, maxEvents, onEvent)
}

func closeCursorV2(ctx context.Context, cur *mongo.Cursor) {
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	_ = cur.Close(closeCtx)
}

func closeStreamV2(ctx context.Context, stream *mongo.ChangeStream) {
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	_ = stream.Close(closeCtx)
}

func pumpStreamV2(ctx context.Context, stream *mongo.ChangeStream, maxAwait time.Duration, maxEvents int, onEvent func(raw []byte) bool) error {
	// Keep a clean margin before ctx's deadline and poll with TryNext (which returns after a
	// single maxAwait getMore without canceling the socket) so defer closeStreamV2 always sends
	// killCursors cleanly, leaving zero orphaned idleCursors on MongoDB.
	margin := maxAwait + 300*time.Millisecond
	if margin > 1500*time.Millisecond {
		margin = 1500 * time.Millisecond
	}
	count := 0
	for maxEvents <= 0 || count < maxEvents {
		if IsBurstContextExpired(ctx, margin) {
			return nil
		}
		if !stream.TryNext(ctx) {
			if stream.Err() != nil {
				break
			}
			continue
		}
		count++
		cp := append([]byte(nil), stream.Current...)
		if !onEvent(cp) {
			break
		}
	}
	if err := stream.Err(); err != nil {
		if IsBurstTimeoutErr(ctx, err) || IsBurstContextExpired(ctx, margin) {
			return nil
		}
		return err
	}
	return nil
}

func drainCursorV2(ctx context.Context, cur *mongo.Cursor) ([][]byte, error) {
	var docs [][]byte
	for cur.Next(ctx) {
		docs = append(docs, append([]byte(nil), cur.Current...))
	}
	return docs, cur.Err()
}

func toBSOND(kvs []KV) bson.D {
	d := make(bson.D, 0, len(kvs))
	for _, kv := range kvs {
		d = append(d, bson.E{Key: kv.Key, Value: toBSONValue(kv.Value)})
	}
	return d
}

func toBSONValue(v any) any {
	switch tv := v.(type) {
	case []KV:
		return toBSOND(tv)
	case []any:
		arr := make(bson.A, 0, len(tv))
		for _, item := range tv {
			arr = append(arr, toBSONValue(item))
		}
		return arr
	case RegexValue:
		return bson.Regex{Pattern: tv.Pattern, Options: tv.Options}
	case ObjectIDValue:
		return bson.ObjectID(tv)
	case BinaryValue:
		return bson.Binary{Subtype: tv.Subtype, Data: tv.Data}
	case TimestampValue:
		return bson.Timestamp{T: tv.T, I: tv.I}
	case RawBSONDocument:
		return bson.Raw(tv)
	default:
		return v
	}
}
