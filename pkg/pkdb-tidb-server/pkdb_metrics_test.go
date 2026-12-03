// Copyright 2026 PingCAP, Inc.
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

package tidbserver

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestPKDBRegisterMetricsRetriesDeadlineExceeded(t *testing.T) {
	for _, test := range []struct {
		name string
		err  error
	}{
		{name: "context", err: context.DeadlineExceeded},
		{name: "gRPC", err: status.Error(codes.DeadlineExceeded, "test deadline")},
	} {
		t.Run(test.name, func(t *testing.T) {
			calls := 0
			err := pkdbRegisterMetricsWithRetry(func() error {
				calls++
				if calls == 1 {
					return test.err
				}
				return nil
			})

			if err != nil {
				t.Fatalf("pkdbRegisterMetricsWithRetry() error = %v", err)
			}
			if calls != 2 {
				t.Fatalf("pkdbRegisterMetricsWithRetry() calls = %d, want 2", calls)
			}
		})
	}
}

func TestPKDBRegisterMetricsDoesNotRetryOtherErrors(t *testing.T) {
	calls := 0
	err := pkdbRegisterMetricsWithRetry(func() error {
		calls++
		if calls == 1 {
			return status.Error(codes.Unavailable, "test unavailable")
		}
		return nil
	})

	if err == nil || err.Error() != "rpc error: code = Unavailable desc = test unavailable" {
		t.Fatalf("pkdbRegisterMetricsWithRetry() error = %v", err)
	}
	if calls != 1 {
		t.Fatalf("pkdbRegisterMetricsWithRetry() calls = %d, want 1", calls)
	}
}

func TestPKDBRegisterMetricsImmediateSuccess(t *testing.T) {
	calls := 0
	err := pkdbRegisterMetricsWithRetry(func() error { calls++; return nil })
	if err != nil || calls != 1 {
		t.Fatalf("metrics registration = %v after %d calls, want success after 1", err, calls)
	}
}

func TestPKDBRegisterMetricsStopsAfterDeadlineLimit(t *testing.T) {
	calls := 0
	err := pkdbRegisterMetricsWithRetry(func() error {
		calls++
		return context.DeadlineExceeded
	})
	if !errors.Is(err, context.DeadlineExceeded) || calls != pkdbRegisterMetricsMaxRetries {
		t.Fatalf("metrics registration = %v after %d calls, want deadline after %d", err, calls, pkdbRegisterMetricsMaxRetries)
	}
}
