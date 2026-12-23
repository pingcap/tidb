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
	stderrs "errors"
	"fmt"
	"io"
	"syscall"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	drivererr "github.com/pingcap/tidb/pkg/store/driver/error"
	"github.com/stretchr/testify/require"
	tikverr "github.com/tikv/client-go/v2/error"
	pderr "github.com/tikv/pd/client/errs"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeTimeoutNetError struct{}

func (fakeTimeoutNetError) Error() string   { return "i/o timeout" }
func (fakeTimeoutNetError) Timeout() bool   { return true }
func (fakeTimeoutNetError) Temporary() bool { return true }

// uncomparableWrapperError intentionally contains a slice field so that any
// direct interface comparison (== / !=) against another value of the same
// concrete type would panic at runtime.
type uncomparableWrapperError struct {
	tags []string
	next error
}

func (e uncomparableWrapperError) Error() string { return "uncomparable wrapper" }
func (e uncomparableWrapperError) Unwrap() error { return e.next }

type stubStartupStorage struct {
	kv.Storage
	closeCalls int
}

func (s *stubStartupStorage) Close() error {
	s.closeCalls++
	return nil
}

func TestIsRetryableStartupError(t *testing.T) {
	retryableCases := []struct {
		name string
		err  error
	}{
		{"driver region unavailable", drivererr.ErrRegionUnavailable},
		{"driver region unavailable traced", errors.Trace(drivererr.ErrRegionUnavailable)},
		{"driver region unavailable annotated", errors.Annotate(drivererr.ErrRegionUnavailable, "bootstrap")},
		{"driver region unavailable wrapped fmt", fmt.Errorf("bootstrap: %w", drivererr.ErrRegionUnavailable)},
		{"driver tikv timeout", drivererr.ErrTiKVServerTimeout},
		{"driver tikv busy", drivererr.ErrTiKVServerBusy},
		{"driver pd timeout", drivererr.ErrPDServerTimeout.GenWithStackByArgs("pd timeout")},
		{"driver stale command", drivererr.ErrTiKVStaleCommand},
		{"driver token limit", drivererr.ErrTokenLimit.GenWithStackByArgs(1)},
		{"driver resource group unavailable", drivererr.ErrResourceGroupConfigUnavailable},
		{"pd get member", pderr.ErrClientGetMember.FastGenByArgs()},
		{"pd no available member", pderr.ErrClientNoAvailableMember.GenWithStackByArgs()},
		{"pd get tso timeout", pderr.ErrClientGetTSOTimeout},
		{"pd get leader", pderr.ErrClientGetLeader.FastGenByArgs("unavailable")},
		{"tikv region unavailable", tikverr.ErrRegionUnavailable},
		{"tikv server timeout", tikverr.ErrTiKVServerTimeout},
		{"tikv server busy", tikverr.ErrTiKVServerBusy},
		{"tikv pd timeout", &tikverr.ErrPDServerTimeout{}},
		{"tikv token limit", &tikverr.ErrTokenLimit{StoreID: 1}},
		{"kv txn retryable", kv.ErrTxnRetryable.FastGenByArgs("retry")},
		{"context deadline exceeded", context.DeadlineExceeded},
		{"wrapped deadline exceeded", fmt.Errorf("rpc: %w", context.DeadlineExceeded)},
		{"grpc unavailable", status.Error(codes.Unavailable, "transport closing")},
		{"grpc unavailable wrapped", errors.Annotate(status.Error(codes.Unavailable, "closing"), "pd")},
		{"grpc deadline exceeded", status.Error(codes.DeadlineExceeded, "timeout")},
		{"grpc resource exhausted", status.Error(codes.ResourceExhausted, "busy")},
		{"grpc aborted", status.Error(codes.Aborted, "leader changed")},
		{"net timeout", fakeTimeoutNetError{}},
		{"econnrefused", fmt.Errorf("dial: %w", syscall.ECONNREFUSED)},
		{"econnreset", fmt.Errorf("read: %w", syscall.ECONNRESET)},
		{"io eof", fmt.Errorf("stream: %w", io.EOF)},
		{"io unexpected eof", io.ErrUnexpectedEOF},
	}
	for _, tc := range retryableCases {
		t.Run("retryable/"+tc.name, func(t *testing.T) {
			require.True(t, isRetryableStartupError(tc.err))
		})
	}

	nonRetryableCases := []struct {
		name string
		err  error
	}{
		{"nil", nil},
		{"context canceled", context.Canceled},
		{"wrapped context canceled", fmt.Errorf("shutdown: %w", context.Canceled)},
		{"grpc canceled", status.Error(codes.Canceled, "canceled")},
		{"grpc invalid argument", status.Error(codes.InvalidArgument, "bad arg")},
		{"grpc permission denied", status.Error(codes.PermissionDenied, "denied")},
		{"config mismatch", stderrs.New("lower_case_table_names in config (0) does not match the value in mysql.tidb (2)")},
		{"unknown store scheme", stderrs.New("unknown store scheme")},
	}
	for _, tc := range nonRetryableCases {
		t.Run("non-retryable/"+tc.name, func(t *testing.T) {
			require.False(t, isRetryableStartupError(tc.err))
		})
	}
}

func TestIsRetryableStartupErrorDeepTraceAndUncomparable(t *testing.T) {
	// Deeply nested pingcap/errors (implementing both Unwrap and Cause) must
	// traverse in linear time without exponential blowup.
	deepRetryable := error(drivererr.ErrRegionUnavailable)
	deepNonRetryable := stderrs.New("permanent failure")
	for i := 0; i < 40; i++ {
		deepRetryable = errors.Annotate(errors.Trace(deepRetryable), "layer")
		deepNonRetryable = errors.Annotate(errors.Trace(deepNonRetryable), "layer")
	}
	start := time.Now()
	require.True(t, isRetryableStartupError(deepRetryable))
	require.False(t, isRetryableStartupError(deepNonRetryable))
	require.Less(t, time.Since(start), time.Second)

	// Uncomparable error wrappers must never panic during chain traversal.
	uncompRetryable := uncomparableWrapperError{
		tags: []string{"outer"},
		next: uncomparableWrapperError{
			tags: []string{"inner"},
			next: drivererr.ErrRegionUnavailable,
		},
	}
	uncompNonRetryable := uncomparableWrapperError{
		tags: []string{"outer"},
		next: uncomparableWrapperError{
			tags: []string{"inner"},
			next: stderrs.New("permanent"),
		},
	}
	require.True(t, isRetryableStartupError(uncompRetryable))
	require.False(t, isRetryableStartupError(uncompNonRetryable))
}

func TestCreateStoreDDLOwnerMgrAndDomainRetrySucceeds(t *testing.T) {
	now := time.Unix(1000, 0)
	var sleeps []time.Duration
	retryCfg := startupRetryConfig{
		initialBackoff: 100 * time.Millisecond,
		maxBackoff:     300 * time.Millisecond,
		maxElapsed:     10 * time.Second,
		now:            func() time.Time { return now },
		sleep: func(_ context.Context, d time.Duration) error {
			sleeps = append(sleeps, d)
			now = now.Add(d)
			return nil
		},
	}

	store := &stubStartupStorage{}
	expectedDom := &domain.Domain{}
	var (
		newStoreAttempts  int
		mppProberRuns     int
		mppCoordRuns      int
		ownerMgrAttempts  int
		bootstrapAttempts int
		ownerMgrClosed    int
		mppProberStops    int
		mppCoordStops     int
	)
	deps := startupDeps{
		newStore: func(fullPath string) (kv.Storage, error) {
			require.Equal(t, "tikv://127.0.0.1:2379", fullPath)
			newStoreAttempts++
			if newStoreAttempts < 2 {
				return nil, status.Error(codes.Unavailable, "pd starting")
			}
			return store, nil
		},
		runMPPProber:  func() { mppProberRuns++ },
		stopMPPProber: func() { mppProberStops++ },
		runMPPCoord:   func() { mppCoordRuns++ },
		stopMPPCoord:  func() { mppCoordStops++ },
		startOwnerManager: func(_ context.Context, s kv.Storage) error {
			require.Same(t, store, s)
			ownerMgrAttempts++
			if ownerMgrAttempts < 2 {
				return context.DeadlineExceeded
			}
			return nil
		},
		closeOwnerManager: func() { ownerMgrClosed++ },
		bootstrapSession: func(s kv.Storage) (*domain.Domain, error) {
			require.Same(t, store, s)
			bootstrapAttempts++
			if bootstrapAttempts < 4 {
				return nil, errors.Trace(drivererr.ErrRegionUnavailable)
			}
			return expectedDom, nil
		},
	}

	gotStore, gotDom, err := createStoreDDLOwnerMgrAndDomainWithDeps(
		context.Background(),
		"tikv://127.0.0.1:2379",
		retryCfg,
		deps,
	)
	require.NoError(t, err)
	require.Same(t, store, gotStore)
	require.Same(t, expectedDom, gotDom)
	require.Equal(t, 2, newStoreAttempts)
	require.Equal(t, 1, mppProberRuns)
	require.Equal(t, 1, mppCoordRuns)
	require.Equal(t, 2, ownerMgrAttempts)
	require.Equal(t, 4, bootstrapAttempts)
	require.Equal(t, 0, ownerMgrClosed)
	require.Equal(t, 0, mppProberStops)
	require.Equal(t, 0, mppCoordStops)
	require.Equal(t, 0, store.closeCalls)
	// Step 1: 100ms; Step 3: 100ms; Step 4: 100ms, 200ms, 300ms (capped).
	require.Equal(t, []time.Duration{
		100 * time.Millisecond,
		100 * time.Millisecond,
		100 * time.Millisecond,
		200 * time.Millisecond,
		300 * time.Millisecond,
	}, sleeps)
}

func TestCreateStoreDDLOwnerMgrAndDomainNonRetryableFailsFast(t *testing.T) {
	sleepCalls := 0
	retryCfg := startupRetryConfig{
		initialBackoff: 100 * time.Millisecond,
		maxBackoff:     500 * time.Millisecond,
		maxElapsed:     5 * time.Second,
		sleep: func(_ context.Context, _ time.Duration) error {
			sleepCalls++
			return nil
		},
	}

	store := &stubStartupStorage{}
	configErr := stderrs.New("lower_case_table_names in config (0) does not match the value in mysql.tidb (2)")
	var (
		bootstrapAttempts int
		ownerMgrClosed    int
		mppProberStops    int
		mppCoordStops     int
	)
	deps := startupDeps{
		newStore:          func(string) (kv.Storage, error) { return store, nil },
		runMPPProber:      func() {},
		stopMPPProber:     func() { mppProberStops++ },
		runMPPCoord:       func() {},
		stopMPPCoord:      func() { mppCoordStops++ },
		startOwnerManager: func(context.Context, kv.Storage) error { return nil },
		closeOwnerManager: func() { ownerMgrClosed++ },
		bootstrapSession: func(kv.Storage) (*domain.Domain, error) {
			bootstrapAttempts++
			return nil, configErr
		},
	}

	gotStore, gotDom, err := createStoreDDLOwnerMgrAndDomainWithDeps(
		context.Background(),
		"tikv://127.0.0.1:2379",
		retryCfg,
		deps,
	)
	require.ErrorIs(t, err, configErr)
	require.Nil(t, gotStore)
	require.Nil(t, gotDom)
	require.Equal(t, 1, bootstrapAttempts)
	require.Equal(t, 0, sleepCalls)
	require.Equal(t, 1, ownerMgrClosed)
	require.Equal(t, 1, mppProberStops)
	require.Equal(t, 1, mppCoordStops)
	require.Equal(t, 1, store.closeCalls)
}

func TestCreateStoreDDLOwnerMgrAndDomainBoundedRetryStops(t *testing.T) {
	now := time.Unix(2000, 0)
	retryCfg := startupRetryConfig{
		initialBackoff: 100 * time.Millisecond,
		maxBackoff:     200 * time.Millisecond,
		maxElapsed:     350 * time.Millisecond,
		now:            func() time.Time { return now },
		sleep: func(_ context.Context, d time.Duration) error {
			now = now.Add(d)
			return nil
		},
	}

	store := &stubStartupStorage{}
	var (
		bootstrapAttempts int
		ownerMgrClosed    int
		mppProberStops    int
		mppCoordStops     int
	)
	deps := startupDeps{
		newStore:          func(string) (kv.Storage, error) { return store, nil },
		runMPPProber:      func() {},
		stopMPPProber:     func() { mppProberStops++ },
		runMPPCoord:       func() {},
		stopMPPCoord:      func() { mppCoordStops++ },
		startOwnerManager: func(context.Context, kv.Storage) error { return nil },
		closeOwnerManager: func() { ownerMgrClosed++ },
		bootstrapSession: func(kv.Storage) (*domain.Domain, error) {
			bootstrapAttempts++
			return nil, drivererr.ErrRegionUnavailable
		},
	}

	gotStore, gotDom, err := createStoreDDLOwnerMgrAndDomainWithDeps(
		context.Background(),
		"tikv://127.0.0.1:2379",
		retryCfg,
		deps,
	)
	require.True(t, drivererr.ErrRegionUnavailable.Equal(err))
	require.Nil(t, gotStore)
	require.Nil(t, gotDom)
	// Attempt 1 (t=0, sleep 100ms), attempt 2 (t=100ms, sleep 200ms),
	// attempt 3 (t=300ms, clamped sleep 50ms), attempt 4 (t=350ms -> exhausted).
	require.Equal(t, 4, bootstrapAttempts)
	require.Equal(t, 350*time.Millisecond, now.Sub(time.Unix(2000, 0)))
	require.Equal(t, 1, ownerMgrClosed)
	require.Equal(t, 1, mppProberStops)
	require.Equal(t, 1, mppCoordStops)
	require.Equal(t, 1, store.closeCalls)
}

func TestCreateStoreDDLOwnerMgrAndDomainContextCancelAbortsWait(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	retryCfg := startupRetryConfig{
		initialBackoff: 5 * time.Second,
		maxBackoff:     5 * time.Second,
		maxElapsed:     30 * time.Second,
		sleep: func(sleepCtx context.Context, d time.Duration) error {
			cancel()
			return sleepWithContext(sleepCtx, d)
		},
	}

	store := &stubStartupStorage{}
	var (
		bootstrapAttempts int
		ownerMgrClosed    int
		mppProberStops    int
		mppCoordStops     int
	)
	deps := startupDeps{
		newStore:          func(string) (kv.Storage, error) { return store, nil },
		runMPPProber:      func() {},
		stopMPPProber:     func() { mppProberStops++ },
		runMPPCoord:       func() {},
		stopMPPCoord:      func() { mppCoordStops++ },
		startOwnerManager: func(context.Context, kv.Storage) error { return nil },
		closeOwnerManager: func() { ownerMgrClosed++ },
		bootstrapSession: func(kv.Storage) (*domain.Domain, error) {
			bootstrapAttempts++
			return nil, drivererr.ErrRegionUnavailable
		},
	}

	start := time.Now()
	gotStore, gotDom, err := createStoreDDLOwnerMgrAndDomainWithDeps(
		ctx,
		"tikv://127.0.0.1:2379",
		retryCfg,
		deps,
	)
	require.ErrorIs(t, err, context.Canceled)
	require.Less(t, time.Since(start), time.Second)
	require.Nil(t, gotStore)
	require.Nil(t, gotDom)
	require.Equal(t, 1, bootstrapAttempts)
	require.Equal(t, 1, ownerMgrClosed)
	require.Equal(t, 1, mppProberStops)
	require.Equal(t, 1, mppCoordStops)
	require.Equal(t, 1, store.closeCalls)
}
