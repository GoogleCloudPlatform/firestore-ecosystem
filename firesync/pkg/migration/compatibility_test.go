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

package migration

import (
	"context"
	"errors"
	"testing"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

type fakeProbeCollection struct {
	insertFn func(ctx context.Context, doc interface{}) error
	deleted  []interface{}
	dropped  bool
}

func (f *fakeProbeCollection) InsertOne(ctx context.Context, document interface{}, _ ...*options.InsertOneOptions) (*mongo.InsertOneResult, error) {
	if f.insertFn != nil {
		if err := f.insertFn(ctx, document); err != nil {
			return nil, err
		}
	}
	return &mongo.InsertOneResult{}, nil
}

func (f *fakeProbeCollection) DeleteOne(_ context.Context, filter interface{}, _ ...*options.DeleteOptions) (*mongo.DeleteResult, error) {
	f.deleted = append(f.deleted, filter)
	return &mongo.DeleteResult{DeletedCount: 1}, nil
}

func (f *fakeProbeCollection) Drop(_ context.Context) error {
	f.dropped = true
	return nil
}

func TestRunTargetWriteProbes_ValidationAndCanceledContext(t *testing.T) {
	t.Parallel()

	if _, err := RunTargetWriteProbes(context.Background(), nil, nil); err == nil {
		t.Fatal("expected error for nil config")
	}
	if _, err := RunTargetWriteProbes(context.Background(), &config.Config{}, nil); err == nil {
		t.Fatal("expected error for empty databasePairs")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cfg := &config.Config{
		DatabasePairs: []config.DatabasePair{
			{Target: config.TargetConfig{ConnectionString: "mongodb://127.0.0.1:1/test", Database: "target_db"}},
		},
	}
	_, err := RunTargetWriteProbes(ctx, cfg, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("RunTargetWriteProbes(canceled ctx) error = %v, want context.Canceled", err)
	}
}

func TestRunTargetWriteProbesOnCollection_MixedOutcomesAndCleanup(t *testing.T) {
	t.Parallel()

	cases := []CompatibilityTestCase{
		{Category: "ID Type Support", TestName: "String as _id", Document: bson.D{{Key: "_id", Value: "ok_id"}}},
		{Category: "ID Type Support", TestName: "Array as _id", Document: bson.D{{Key: "_id", Value: bson.A{1, 2}}}},
	}
	coll := &fakeProbeCollection{
		insertFn: func(_ context.Context, doc interface{}) error {
			d := doc.(bson.D)
			if _, isArr := d[0].Value.(bson.A); isArr {
				return errors.New("unsupported _id type: array")
			}
			return nil
		},
	}

	outcomes, err := runTargetWriteProbesOnCollection(context.Background(), 1, "app_fs", "_compatibility_test_1", coll, cases, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !coll.dropped {
		t.Error("expected temporary probe collection to be dropped")
	}
	if len(coll.deleted) != 1 {
		t.Errorf("deleted count = %d, want 1 (only succeeded insert)", len(coll.deleted))
	}
	if len(outcomes) != 2 {
		t.Fatalf("len(outcomes) = %d, want 2", len(outcomes))
	}
	if !outcomes[0].Supported || outcomes[0].Error != "" || outcomes[0].TargetDatabase != "app_fs" {
		t.Errorf("outcomes[0] = %+v, want supported", outcomes[0])
	}
	if outcomes[1].Supported || outcomes[1].Error == "" {
		t.Errorf("outcomes[1] = %+v, want unsupported with error", outcomes[1])
	}
}

func TestRunTargetWriteProbesOnCollection_CancellationNotMisclassified(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	cases := []CompatibilityTestCase{
		{Category: "ID Type Support", TestName: "Case 1", Document: bson.D{{Key: "_id", Value: "id1"}}},
		{Category: "ID Type Support", TestName: "Case 2", Document: bson.D{{Key: "_id", Value: "id2"}}},
		{Category: "ID Type Support", TestName: "Case 3", Document: bson.D{{Key: "_id", Value: "id3"}}},
	}
	calls := 0
	coll := &fakeProbeCollection{
		insertFn: func(callCtx context.Context, _ interface{}) error {
			calls++
			if calls == 2 {
				cancel()
				return context.Canceled
			}
			return callCtx.Err()
		},
	}

	outcomes, err := runTargetWriteProbesOnCollection(ctx, 1, "app_fs", "_compatibility_test_2", coll, cases, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if !coll.dropped {
		t.Error("expected temporary probe collection to be dropped even on cancellation")
	}
	if len(outcomes) != 1 || !outcomes[0].Supported {
		t.Errorf("outcomes = %+v, want only first completed case without bogus unsupported records", outcomes)
	}
}
