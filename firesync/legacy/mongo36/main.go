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

// Binary firesync-assess-mongo36 builds the firesync assess CLI against
// mongo-driver/v2 v2.1.0 for MongoDB 3.6 through 8.0 servers (wire protocol 6..25).
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	assesscli "github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/cli"
)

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
			fmt.Fprintf(os.Stderr, "firesync-assess-mongo36: %v\n", err)
		}
		os.Exit(assesscli.ExitCode(err))
	}
}
