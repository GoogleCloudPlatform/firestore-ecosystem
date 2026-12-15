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

package inspector

import (
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func buildBenchmarkDoc(b *testing.B) bson.Raw {
	b.Helper()
	vec := make(bson.A, 128)
	for i := range vec {
		vec[i] = float64(i) * 0.01
	}
	items := make(bson.A, 12)
	for i := range items {
		items[i] = bson.D{
			{Key: "sku", Value: "SKU-000123"},
			{Key: "qty", Value: int32(i + 1)},
			{Key: "price", Value: float64(19.95 + float64(i))},
			{Key: "flags", Value: bson.A{"prime", "in_stock"}},
		}
	}
	doc := bson.D{
		{Key: "_id", Value: bson.NewObjectID()},
		{Key: "tenant", Value: "tenant_alpha"},
		{Key: "status", Value: "active"},
		{Key: "created_at", Value: bson.NewDateTimeFromTime(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))},
		{Key: "count", Value: int32(42)},
		{Key: "total", Value: int64(123456789)},
		{Key: "verified", Value: true},
		{Key: "title", Value: "High efficiency wireless noise cancelling studio headphones"},
		{Key: "body", Value: "Detailed description with multiple searchable keywords and technical specs for testing."},
		{Key: "tags", Value: bson.A{"audio", "studio", "wireless", "pro", "usb-c"}},
		{Key: "items", Value: items},
		{Key: "location", Value: bson.D{
			{Key: "type", Value: "Polygon"},
			{Key: "coordinates", Value: bson.A{
				bson.A{
					bson.A{-122.42, 37.78},
					bson.A{-122.41, 37.78},
					bson.A{-122.41, 37.79},
					bson.A{-122.42, 37.79},
					bson.A{-122.42, 37.78},
				},
			}},
		}},
		{Key: "embedding", Value: vec},
		{Key: "meta", Value: bson.D{
			{Key: "region", Value: "us-central1"},
			{Key: "nested", Value: bson.D{
				{Key: "version", Value: int32(3)},
				{Key: "raw_blob", Value: bson.Binary{Subtype: 0x00, Data: []byte("0123456789abcdef0123456789abcdef")}},
			}},
		}},
	}
	raw, err := bson.Marshal(doc)
	if err != nil {
		b.Fatalf("bson.Marshal: %v", err)
	}
	return raw
}

func BenchmarkInspectRawDocument(b *testing.B) {
	raw := buildBenchmarkDoc(b)
	b.ReportAllocs()
	b.ResetTimer()
	var sink DocInspectionReport
	for i := 0; i < b.N; i++ {
		sink = InspectRawDocument(raw)
	}
	_ = sink
}

func BenchmarkInspectIndexOnDocument(b *testing.B) {
	raw := buildBenchmarkDoc(b)
	b.Run("compound_scalar", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = InspectIndexOnDocument(raw, "tenant_1_status_1_created_at_-1",
				[]string{"tenant", "status", "created_at"},
				[]string{"1", "1", "-1"}, false)
		}
	})
	b.Run("multikey_aligned_subdoc", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = InspectIndexOnDocument(raw, "items.sku_1_items.qty_1",
				[]string{"items.sku", "items.qty"},
				[]string{"1", "1"}, false)
		}
	})
	b.Run("text", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = InspectIndexOnDocument(raw, "title_text_body_text",
				[]string{"title", "body"},
				[]string{"text", "text"}, false)
		}
	})
	b.Run("2dsphere", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = InspectIndexOnDocument(raw, "location_2dsphere",
				[]string{"location"},
				[]string{"2dsphere"}, false)
		}
	})
	b.Run("vector", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = InspectIndexOnDocument(raw, "embedding_vector",
				[]string{"embedding"},
				[]string{"vector"}, false)
		}
	})
}
