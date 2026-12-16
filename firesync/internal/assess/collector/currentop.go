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

package collector

import (
	"context"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/mongoclient"
)

func sampleCurrentOpAcrossClientsForDBs(ctx context.Context, clients []mongoclient.Client, targetDBSet map[string]bool, acc *queryProfileAccumulator, redactor *anonymize.Redactor) {
	for _, c := range clients {
		if c == nil {
			continue
		}
		if ctx.Err() != nil {
			return
		}
		sampleCurrentOpIntoForDBs(ctx, c, targetDBSet, acc, redactor)
	}
}

func sampleCurrentOpIntoForDBs(ctx context.Context, client mongoclient.Client, targetDBSet map[string]bool, acc *queryProfileAccumulator, redactor *anonymize.Redactor) {
	cctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()

	var opMaps []map[string]any

	// 1. Preferred: $currentOp aggregation stage (MongoDB 3.6-9.0+).
	docs, err := client.AggregateRaw(cctx, "admin", "", [][]mongoclient.KV{
		{{Key: "$currentOp", Value: []mongoclient.KV{
			{Key: "allUsers", Value: true},
			{Key: "idleConnections", Value: false},
		}}},
	})
	if err == nil {
		for _, raw := range docs {
			if m := bsonRawToMap(bson.Raw(raw)); m != nil {
				opMaps = append(opMaps, m)
			}
		}
	} else {
		// 2. Fallback: legacy admin currentOp command (MongoDB 2.6-3.4).
		raw, cerr := client.RunCommandRaw(cctx, "admin", []mongoclient.KV{
			{Key: "currentOp", Value: 1},
			{Key: "active", Value: true},
		})
		if cerr != nil {
			return
		}
		topDoc := bsonRawToMap(bson.Raw(raw))
		if inprog, ok := topDoc["inprog"].([]any); ok {
			for _, item := range inprog {
				if m, ok := item.(map[string]any); ok {
					opMaps = append(opMaps, m)
				}
			}
		}
	}

	for _, opDoc := range opMaps {
		if isCollectorClientOp(opDoc) {
			continue
		}
		ns, _ := opDoc["ns"].(string)
		op, _ := opDoc["op"].(string)
		plan, _ := opDoc["planSummary"].(string)
		cmd := extractProfileCommand(opDoc, op)
		origCmd, _ := opDoc["originatingCommand"].(map[string]any)
		acc.ingestStructured(structuredOpInput{
			csSource:          "currentOp",
			doc:               opDoc,
			cmd:               cmd,
			origCmd:           origCmd,
			ns:                ns,
			opType:            inferProfileOpType(op, cmd, acc.checkCompatibility),
			planSummary:       plan,
			targetDBSet:       targetDBSet,
			requireNonEmptyNS: true,
			extractCounters:   false,
			redactor:          redactor,
		})
	}
}
