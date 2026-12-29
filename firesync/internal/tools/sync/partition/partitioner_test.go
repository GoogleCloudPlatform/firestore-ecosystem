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
	"fmt"
	"testing"

	"go.mongodb.org/mongo-driver/bson"
)

func getBSONValue(filter bson.D, key, op string) (any, error) {
	for _, elem := range filter {
		if elem.Key == key {
			subD, ok := elem.Value.(bson.D)
			if !ok {
				return nil, fmt.Errorf("value for key %q is not bson.D", key)
			}
			for _, subElem := range subD {
				if subElem.Key == op {
					return subElem.Value, nil
				}
			}
			return nil, fmt.Errorf("operator %q not found inside key %q", op, key)
		}
	}
	return nil, fmt.Errorf("key %q not found in filter", key)
}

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
		p.logger().Debugf("noop %d", 1)
		p.logger().Infof("noop %d", 2)
		p.logger().Warnf("noop %d", 3)
	})

	t.Run("zero_value_partitioner_returns_error", func(t *testing.T) {
		p := &CollectionPartitioner{}
		if _, err := p.Partition(t.Context()); err == nil {
			t.Fatal("(&CollectionPartitioner{}).Partition() error = nil, want error")
		}
		p.logger().Infof("noop")
	})

	t.Run("nil_collection_and_nil_logger_are_safe", func(t *testing.T) {
		p := NewCollectionPartitioner(nil, nil, 8, 100, 64, "auto")
		if _, err := p.Partition(t.Context()); err == nil {
			t.Fatal("NewCollectionPartitioner(nil, nil, ...).Partition() error = nil, want error")
		}
		p.logger().Debugf("noop")
		p.logger().Infof("noop")
		p.logger().Warnf("noop")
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
