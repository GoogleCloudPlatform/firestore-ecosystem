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

package partition

import (
	"context"
	"testing"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/mongotest"
	"github.com/google/go-cmp/cmp"
	"go.mongodb.org/mongo-driver/bson"
)

func TestCalculatePartitionCount(t *testing.T) {
	tests := []struct {
		name                string
		totalCount          int64
		minDocsPerPartition int
		maxPartitions       int
		want                int
	}{
		{name: "zero_docs", totalCount: 0, minDocsPerPartition: 100, maxPartitions: 8, want: 1},
		{name: "negative_docs", totalCount: -5, minDocsPerPartition: 100, maxPartitions: 8, want: 1},
		{name: "below_threshold", totalCount: 99, minDocsPerPartition: 100, maxPartitions: 8, want: 1},
		{name: "exact_threshold", totalCount: 100, minDocsPerPartition: 100, maxPartitions: 8, want: 1},
		{name: "proportional_within_cap", totalCount: 350, minDocsPerPartition: 100, maxPartitions: 8, want: 3},
		{name: "capped_at_max_partitions", totalCount: 10_000, minDocsPerPartition: 100, maxPartitions: 8, want: 8},
		{name: "zero_min_docs_clamped_to_1", totalCount: 5, minDocsPerPartition: 0, maxPartitions: 8, want: 5},
		{name: "negative_min_docs_clamped_to_1", totalCount: 5, minDocsPerPartition: -10, maxPartitions: 8, want: 5},
		{name: "zero_max_partitions_clamped_to_1", totalCount: 500, minDocsPerPartition: 10, maxPartitions: 0, want: 1},
		{name: "negative_max_partitions_clamped_to_1", totalCount: 500, minDocsPerPartition: 10, maxPartitions: -4, want: 1},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := CalculatePartitionCount(tc.totalCount, tc.minDocsPerPartition, tc.maxPartitions); got != tc.want {
				t.Errorf("CalculatePartitionCount(%d, %d, %d) = %d, want %d",
					tc.totalCount, tc.minDocsPerPartition, tc.maxPartitions, got, tc.want)
			}
			p := NewCollectionPartitioner(nil, nil, tc.maxPartitions, tc.minDocsPerPartition, 64, "auto")
			if got := p.CalculatePartitionCount(tc.totalCount); got != tc.want {
				t.Errorf("p.CalculatePartitionCount(%d) = %d, want %d", tc.totalCount, got, tc.want)
			}
		})
	}

	var nilPartitioner *CollectionPartitioner
	if got := nilPartitioner.CalculatePartitionCount(10_000); got != 1 {
		t.Errorf("(*CollectionPartitioner)(nil).CalculatePartitionCount(10000) = %d, want 1", got)
	}
}

func TestCollectionPartitioner_NilGuardsAndLogger(t *testing.T) {
	t.Run("nil_receiver_partition_returns_error", func(t *testing.T) {
		var p *CollectionPartitioner
		if _, err := p.Partition(t.Context()); err == nil {
			t.Fatal("(*CollectionPartitioner)(nil).Partition() error = nil, want error")
		}
	})

	t.Run("zero_value_partitioner_returns_error", func(t *testing.T) {
		p := &CollectionPartitioner{}
		if _, err := p.Partition(t.Context()); err == nil {
			t.Fatal("(&CollectionPartitioner{}).Partition() error = nil, want error")
		}
	})

	t.Run("nil_collection_returns_error", func(t *testing.T) {
		p := NewCollectionPartitioner(nil, nil, 8, 100, 64, "auto")
		if _, err := p.Partition(t.Context()); err == nil {
			t.Fatal("NewCollectionPartitioner(nil, nil, ...).Partition() error = nil, want error")
		}
	})

	t.Run("nil_logger_executes_partition_without_panic", func(t *testing.T) {
		coll := mongotest.NewCollection(t, "src", "small", func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
			if cmdName == "count" {
				return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int64(5)}}
			}
			return bson.D{{Key: "ok", Value: 1}}
		})
		p := NewCollectionPartitioner(coll, nil, 4, 100, 64, "objectid")
		got, err := p.Partition(t.Context())
		if err != nil {
			t.Fatalf("Partition() with nil logger error = %v", err)
		}
		if diff := cmp.Diff([]bson.D{{}}, got); diff != "" {
			t.Errorf("Partition() mismatch (-want +got):\n%s", diff)
		}
	})
}

func TestSimpleIDCollation(t *testing.T) {
	c1 := SimpleIDCollation()
	c2 := SimpleIDCollation()
	if c1 == nil || c1.Locale != "simple" {
		t.Fatalf("SimpleIDCollation() = %#v, want Locale \"simple\"", c1)
	}
	if c1 == c2 {
		t.Error("SimpleIDCollation() returned shared pointer; want fresh Collation per call")
	}
}

func TestDiscoverPresentBSONTypes_NilCollection(t *testing.T) {
	if _, err := DiscoverPresentBSONTypes(t.Context(), nil); err == nil {
		t.Error("DiscoverPresentBSONTypes(nil) error = nil, want error")
	}
	if _, err := DiscoverPresentBSONTypeCounts(t.Context(), nil, 2000); err == nil {
		t.Error("DiscoverPresentBSONTypeCounts(nil) error = nil, want error")
	}
}
