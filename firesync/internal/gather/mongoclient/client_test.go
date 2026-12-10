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

package mongoclient

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestIsBurstTimeoutErr(t *testing.T) {
	liveCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	canceledCtx, cancelNow := context.WithCancel(context.Background())
	cancelNow()

	expiredCtx, cancelExp := context.WithDeadline(context.Background(), time.Now().Add(-1*time.Second))
	defer cancelExp()

	cases := []struct {
		name string
		ctx  context.Context
		err  error
		want bool
	}{
		{
			name: "nil error",
			ctx:  liveCtx,
			err:  nil,
			want: false,
		},
		{
			name: "direct DeadlineExceeded",
			ctx:  liveCtx,
			err:  context.DeadlineExceeded,
			want: true,
		},
		{
			name: "wrapped DeadlineExceeded",
			ctx:  liveCtx,
			err:  fmt.Errorf("getMore failed: %w", context.DeadlineExceeded),
			want: true,
		},
		{
			name: "direct Canceled",
			ctx:  liveCtx,
			err:  context.Canceled,
			want: true,
		},
		{
			name: "calculated server-side timeout with live ctx",
			ctx:  liveCtx,
			err:  errors.New("calculated server-side timeout (0 ms) is less than or equal to 0"),
			want: true,
		},
		{
			name: "Timeout would be exceeded with live ctx",
			ctx:  liveCtx,
			err:  errors.New("Timeout would be exceeded"),
			want: true,
		},
		{
			name: "expired ctx with generic error",
			ctx:  expiredCtx,
			err:  errors.New("socket closed"),
			want: true,
		},
		{
			name: "canceled ctx with generic error",
			ctx:  canceledCtx,
			err:  errors.New("operation aborted"),
			want: true,
		},
		{
			name: "MongoDB 3.6 unsupported cluster watch",
			ctx:  liveCtx,
			err:  errors.New("NamespaceNotFound: $changeStream requires MongoDB 4.0+ for deployment watch"),
			want: false,
		},
		{
			name: "unauthorized error",
			ctx:  liveCtx,
			err:  errors.New("Unauthorized: not authorized on admin to execute command"),
			want: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsBurstTimeoutErr(tc.ctx, tc.err); got != tc.want {
				t.Errorf("IsBurstTimeoutErr(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestIsBurstContextExpired(t *testing.T) {
	if IsBurstContextExpired(context.Background(), 500*time.Millisecond) {
		t.Errorf("background context without deadline should not be expired")
	}

	longCtx, cancelLong := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelLong()
	if IsBurstContextExpired(longCtx, 500*time.Millisecond) {
		t.Errorf("5s context should not be expired for 500ms margin")
	}

	shortCtx, cancelShort := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancelShort()
	if !IsBurstContextExpired(shortCtx, 500*time.Millisecond) {
		t.Errorf("200ms context should be treated as expired for 500ms margin")
	}

	canceledCtx, cancelNow := context.WithCancel(context.Background())
	cancelNow()
	if !IsBurstContextExpired(canceledCtx, 0) {
		t.Errorf("canceled context should be expired")
	}
}

func TestClampMaxAwait(t *testing.T) {
	if got := ClampMaxAwait(context.Background(), 1*time.Second); got != 1*time.Second {
		t.Errorf("ClampMaxAwait(no deadline) = %v, want 1s", got)
	}

	shortCtx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
	defer cancel()
	got := ClampMaxAwait(shortCtx, 1*time.Second)
	if got <= 0 || got >= 400*time.Millisecond {
		t.Errorf("ClampMaxAwait(400ms deadline, 1s await) = %v, want in (0, 400ms)", got)
	}
}
