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

package verify

import (
	"context"
	"fmt"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/migration"
)

// SliceResult holds the verification counts and optional error for one slice.
type SliceResult struct {
	SourceCount int64
	TargetCount int64
	Matched     int64
	Missing     int64
	Extra       int64
	Err         error
}

// SliceComparator compares a single _id range slice between source and target collections.
type SliceComparator interface {
	CompareSlice(ctx context.Context, srcColl, tgtColl *mongo.Collection, filter bson.D) SliceResult
}

type idRecord struct {
	ID    any
	IDKey string
}

type idStream interface {
	Next() (rec idRecord, ok bool, err error)
}

type mongoIDStream struct {
	ctx  context.Context
	cur  *mongo.Cursor
	side string
}

func (s *mongoIDStream) Next() (idRecord, bool, error) {
	if !s.cur.Next(s.ctx) {
		if err := s.cur.Err(); err != nil {
			return idRecord{}, false, fmt.Errorf("%s cursor error: %w", s.side, err)
		}
		return idRecord{}, false, nil
	}
	rec, err := decodeRawID(s.cur.Current)
	if err != nil {
		return idRecord{}, false, fmt.Errorf("%s %w", s.side, err)
	}
	return rec, true, nil
}

func decodeRawID(raw bson.Raw) (idRecord, error) {
	rawID, err := raw.LookupErr("_id")
	if err != nil {
		return idRecord{}, fmt.Errorf("document missing _id field")
	}
	var id any
	if err := rawID.Unmarshal(&id); err != nil {
		return idRecord{}, fmt.Errorf("failed unmarshaling _id: %w", err)
	}
	targetID, converted := migration.TargetDocumentID(id)
	if !converted {
		return idRecord{ID: id, IDKey: bsonIDKey(rawID)}, nil
	}
	valType, valBytes, err := bson.MarshalValue(targetID)
	if err != nil {
		return idRecord{}, fmt.Errorf("failed marshaling transformed _id: %w", err)
	}
	return idRecord{
		ID:    targetID,
		IDKey: bsonIDKey(bson.RawValue{Type: valType, Value: valBytes}),
	}, nil
}

// bsonIDKey builds a comparable, collision-free Go map key from a raw BSON _id value.
func bsonIDKey(rawID bson.RawValue) string {
	buf := make([]byte, 1+len(rawID.Value))
	buf[0] = byte(rawID.Type)
	copy(buf[1:], rawID.Value)
	return string(buf)
}
