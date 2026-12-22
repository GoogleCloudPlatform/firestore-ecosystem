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

package tui_test

import (
	"context"
	"os"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/tui"
)

func ExampleReport() {
	r := &tui.Report{
		Header: tui.Header{Title: "Batch Job Status", Tag: "run-42"},
		Sections: []tui.Section{
			{
				Heading: "Overview",
				Blocks: []tui.Block{
					tui.KVList{
						tui.KVInline("Status", tui.Badge{Text: "RUNNING", Tone: tui.ToneInfo}),
						tui.KVInline("Progress", tui.Join(" ",
							tui.ProgressBar{Percent: 75, Width: 20},
							tui.Text("("+tui.FormatInt(7500)+" / "+tui.FormatInt(10000)+")"),
						)),
						tui.KV("Throughput", tui.FormatRate(1250, "items/s")),
						tui.KV("Elapsed", tui.FormatDuration(2*time.Minute+5*time.Second)),
					},
				},
			},
			{
				Heading: "Workers",
				Blocks: []tui.Block{
					tui.Table{
						Headers: []string{"Worker", "State", "Processed"},
						Rows: [][]tui.Inline{
							{tui.Text("w-1"), tui.Badge{Text: "OK", Tone: tui.ToneSuccess}, tui.Text(tui.FormatInt(4000))},
							{tui.Text("w-2"), tui.Badge{Text: "OK", Tone: tui.ToneSuccess}, tui.Text(tui.FormatInt(3500))},
						},
					},
				},
			},
		},
	}
	_ = r.Render(os.Stdout, tui.Options{})

	// Output:
	// Batch Job Status  [run-42]
	// ==========================================================================
	// Overview
	//   Status           : [RUNNING]
	//   Progress         : [███████████████░░░░░]  75.0% (7,500 / 10,000)
	//   Throughput       : 1,250 items/s
	//   Elapsed          : 02:05
	// Workers
	//   Worker  State  Processed
	//   ------  -----  ---------
	//   w-1     [OK]   4,000
	//   w-2     [OK]   3,500
}

func ExampleWatch() {
	ticks := make(chan time.Time, 1)
	ticks <- time.Now()

	step := 0
	_ = tui.Watch(context.Background(), os.Stdout, tui.WatchConfig{
		Options: tui.Options{},
		Ticks:   ticks,
	}, func(context.Context) (*tui.Report, bool, error) {
		step++
		pct := 50.0
		done := false
		if step >= 2 {
			pct = 100.0
			done = true
		}
		return &tui.Report{
			Header: tui.Header{Title: "Sync Progress", Width: 24},
			Sections: []tui.Section{{
				Blocks: []tui.Block{
					tui.KVList{
						tui.KVInline("Progress", tui.ProgressBar{Percent: pct, Width: 10}),
					},
				},
			}},
		}, done, nil
	})

	// Output:
	// Sync Progress
	// ========================
	//   Progress         : [█████░░░░░]  50.0%
	//
	// Sync Progress
	// ========================
	//   Progress         : [██████████] 100.0%
}
