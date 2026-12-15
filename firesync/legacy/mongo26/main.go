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

// Binary firesync-assess-mongo26 builds the firesync assess CLI against
// mongo-driver v1.10.6 for legacy MongoDB 2.6 through 6.0 servers (wire protocol 2..17).
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"go.mongodb.org/mongo-driver/mongo/readpref"

	assesscli "github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/cli"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/mongoclient"
)

const driverV1Module = "go.mongodb.org/mongo-driver"

func init() {
	mongoclient.RegisterDriver(connectV1, v1DriverInfo)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	stopAfter := context.AfterFunc(ctx, stop)

	args := os.Args[1:]
	if extracted, ok := assesscli.ExtractSubcommandArgs(args, "assess"); ok {
		args = extracted
	}
	err := assesscli.Run(ctx, args, os.Stdout, os.Stderr, os.Getenv)

	stopAfter()
	stop()
	if err != nil {
		if !assesscli.IsAlreadyReported(err) {
			fmt.Fprintf(os.Stderr, "firesync-assess-mongo26: %v\n", err)
		}
		os.Exit(assesscli.ExitCode(err))
	}
}

func v1DriverInfo() mongoclient.DriverInfo {
	ver := "v1.10.6"
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, dep := range bi.Deps {
			if dep.Path == driverV1Module {
				if dep.Replace != nil && dep.Replace.Version != "" {
					ver = dep.Replace.Version
				} else if dep.Version != "" {
					ver = dep.Version
				}
				break
			}
		}
	}
	return mongoclient.DriverInfo{
		Variant:        "legacy26",
		DriverModule:   driverV1Module,
		DriverVersion:  ver,
		MinMongoServer: "2.6",
		MaxMongoServer: "6.0",
		WireRange:      "2..17",
	}
}

type v1Client struct {
	c *mongo.Client
}

func buildV1ClientOptions(opts mongoclient.ConnectOptions) (*options.ClientOptions, error) {
	if _, err := mongoclient.ValidateTransportSecurity(opts.URI, opts.AllowInsecureTransport); err != nil {
		return nil, err
	}
	_, tlsEnabled, err := mongoclient.InspectConnectionTransport(opts.URI)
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
	if tlsCfg := mongoclient.EnforceMinTLSVersion(cOpts.TLSConfig, tlsEnabled); tlsCfg != nil {
		cOpts.SetTLSConfig(tlsCfg)
	}
	return cOpts, nil
}

func connectV1(ctx context.Context, opts mongoclient.ConnectOptions) (mongoclient.Client, error) {
	cOpts, err := buildV1ClientOptions(opts)
	if err != nil {
		return nil, err
	}
	c, err := mongo.Connect(ctx, cOpts)
	if err != nil {
		return nil, mongoclient.WrapWireVersionHint(err)
	}
	return &v1Client{c: c}, nil
}

func (v *v1Client) Ping(ctx context.Context) error {
	return mongoclient.WrapWireVersionHint(v.c.Ping(ctx, readpref.SecondaryPreferred()))
}

func (v *v1Client) Disconnect(ctx context.Context) error {
	return v.c.Disconnect(ctx)
}

func (v *v1Client) ListDatabaseNames(ctx context.Context) ([]string, error) {
	return v.c.ListDatabaseNames(ctx, bson.D{})
}

func (v *v1Client) ListCollectionNames(ctx context.Context, db string) ([]string, error) {
	return v.c.Database(db).ListCollectionNames(ctx, bson.D{})
}

func (v *v1Client) ListCollectionsRaw(ctx context.Context, db string) ([][]byte, error) {
	cur, err := v.c.Database(db).ListCollections(ctx, bson.D{})
	if err != nil {
		return nil, err
	}
	defer closeCursorV1(ctx, cur)
	return drainCursorV1(ctx, cur)
}

func (v *v1Client) EstimatedDocumentCount(ctx context.Context, db, coll string) (int64, error) {
	return v.c.Database(db).Collection(coll).EstimatedDocumentCount(ctx)
}

func (v *v1Client) RunCommandRaw(ctx context.Context, db string, cmd []mongoclient.KV) ([]byte, error) {
	raw, err := v.c.Database(db).RunCommand(ctx, toBSONDV1(cmd)).DecodeBytes()
	if err != nil {
		return nil, err
	}
	return append([]byte(nil), raw...), nil
}

func (v *v1Client) ListIndexesRaw(ctx context.Context, db, coll string) ([][]byte, error) {
	cur, err := v.c.Database(db).Collection(coll).Indexes().List(ctx)
	if err != nil {
		return nil, err
	}
	defer closeCursorV1(ctx, cur)
	return drainCursorV1(ctx, cur)
}

func (v *v1Client) AggregateRaw(ctx context.Context, db, coll string, pipeline [][]mongoclient.KV) ([][]byte, error) {
	pipe := make(bson.A, 0, len(pipeline))
	for _, stage := range pipeline {
		pipe = append(pipe, toBSONDV1(stage))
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
	defer closeCursorV1(ctx, cur)
	return drainCursorV1(ctx, cur)
}

func (v *v1Client) FindRaw(ctx context.Context, db, coll string, sortField string, sortDesc bool, limit int64) ([][]byte, error) {
	return v.FindRawWithFilter(ctx, db, coll, nil, sortField, sortDesc, limit)
}

func (v *v1Client) FindRawWithFilter(ctx context.Context, db, coll string, filter []mongoclient.KV, sortField string, sortDesc bool, limit int64) ([][]byte, error) {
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
		filterDoc = toBSONDV1(filter)
	}
	cur, err := v.c.Database(db).Collection(coll).Find(ctx, filterDoc, fOpts)
	if err != nil {
		return nil, err
	}
	defer closeCursorV1(ctx, cur)
	return drainCursorV1(ctx, cur)
}

func (v *v1Client) WatchClusterRaw(ctx context.Context, fullDoc bool, maxAwait time.Duration, maxEvents int, onEvent func(raw []byte) bool) error {
	if mongoclient.IsBurstContextExpired(ctx, 250*time.Millisecond) {
		return nil
	}
	csOpts := options.ChangeStream().
		SetMaxAwaitTime(mongoclient.ClampMaxAwait(ctx, maxAwait)).
		SetComment(mongoclient.ProbeBurstComment)
	pipeline := mongo.Pipeline{}
	if fullDoc {
		csOpts.SetFullDocument(options.UpdateLookup)
	} else {
		pipeline = mongo.Pipeline{{{Key: "$project", Value: bson.D{{Key: "fullDocument", Value: 0}}}}}
	}
	stream, err := v.c.Watch(ctx, pipeline, csOpts)
	if err != nil {
		if mongoclient.IsBurstTimeoutErr(ctx, err) || mongoclient.IsBurstContextExpired(ctx, 250*time.Millisecond) {
			return nil
		}
		return err
	}
	defer closeStreamV1(ctx, stream)
	return pumpStreamV1(ctx, stream, maxAwait, maxEvents, onEvent)
}

func (v *v1Client) WatchCollectionRaw(ctx context.Context, db, coll string, fullDoc bool, maxAwait time.Duration, maxEvents int, onEvent func(raw []byte) bool) error {
	if mongoclient.IsBurstContextExpired(ctx, 250*time.Millisecond) {
		return nil
	}
	csOpts := options.ChangeStream().
		SetMaxAwaitTime(mongoclient.ClampMaxAwait(ctx, maxAwait)).
		SetComment(mongoclient.ProbeBurstComment)
	pipeline := mongo.Pipeline{}
	if fullDoc {
		csOpts.SetFullDocument(options.UpdateLookup)
	} else {
		pipeline = mongo.Pipeline{{{Key: "$project", Value: bson.D{{Key: "fullDocument", Value: 0}}}}}
	}
	stream, err := v.c.Database(db).Collection(coll).Watch(ctx, pipeline, csOpts)
	if err != nil {
		if mongoclient.IsBurstTimeoutErr(ctx, err) || mongoclient.IsBurstContextExpired(ctx, 250*time.Millisecond) {
			return nil
		}
		return err
	}
	defer closeStreamV1(ctx, stream)
	return pumpStreamV1(ctx, stream, maxAwait, maxEvents, onEvent)
}

func closeCursorV1(ctx context.Context, cur *mongo.Cursor) {
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	_ = cur.Close(closeCtx)
}

func closeStreamV1(ctx context.Context, stream *mongo.ChangeStream) {
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	_ = stream.Close(closeCtx)
}

func pumpStreamV1(ctx context.Context, stream *mongo.ChangeStream, maxAwait time.Duration, maxEvents int, onEvent func(raw []byte) bool) error {
	margin := maxAwait + 300*time.Millisecond
	if margin > 1500*time.Millisecond {
		margin = 1500 * time.Millisecond
	}
	count := 0
	for maxEvents <= 0 || count < maxEvents {
		if mongoclient.IsBurstContextExpired(ctx, margin) {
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
		if mongoclient.IsBurstTimeoutErr(ctx, err) || mongoclient.IsBurstContextExpired(ctx, margin) {
			return nil
		}
		return err
	}
	return nil
}

func drainCursorV1(ctx context.Context, cur *mongo.Cursor) ([][]byte, error) {
	var docs [][]byte
	for cur.Next(ctx) {
		docs = append(docs, append([]byte(nil), cur.Current...))
	}
	return docs, cur.Err()
}

func toBSONDV1(kvs []mongoclient.KV) bson.D {
	d := make(bson.D, 0, len(kvs))
	for _, kv := range kvs {
		d = append(d, bson.E{Key: kv.Key, Value: toBSONValueV1(kv.Value)})
	}
	return d
}

func toBSONValueV1(v any) any {
	switch tv := v.(type) {
	case []mongoclient.KV:
		return toBSONDV1(tv)
	case []any:
		arr := make(bson.A, 0, len(tv))
		for _, item := range tv {
			arr = append(arr, toBSONValueV1(item))
		}
		return arr
	case mongoclient.RegexValue:
		return primitive.Regex{Pattern: tv.Pattern, Options: tv.Options}
	case mongoclient.ObjectIDValue:
		return primitive.ObjectID(tv)
	case mongoclient.BinaryValue:
		return primitive.Binary{Subtype: tv.Subtype, Data: tv.Data}
	case mongoclient.TimestampValue:
		return primitive.Timestamp{T: tv.T, I: tv.I}
	case mongoclient.RawBSONDocument:
		return bson.Raw(tv)
	default:
		return v
	}
}
