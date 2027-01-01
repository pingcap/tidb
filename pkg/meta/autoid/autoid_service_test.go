// Copyright 2025 PingCAP, Inc.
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

package autoid

import (
	"context"
	"errors"
	"net"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pingcap/kvproto/pkg/autoid"
	"github.com/pingcap/log"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/tests/v3/integration"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/status"
)

// mockAutoIDClient implements autoid.AutoIDAllocClient for testing.
type mockAutoIDClient struct {
	autoid.AutoIDAllocClient // embed to satisfy interface without implementing all methods
	allocCallCount           atomic.Int64
	rebaseCallCount          atomic.Int64
	allocResp                *autoid.AutoIDResponse
	rebaseResp               *autoid.RebaseResponse
	allocReq                 *autoid.AutoIDRequest
	rebaseReq                *autoid.RebaseRequest
	alloc                    func(context.Context, int64, *autoid.AutoIDRequest) (*autoid.AutoIDResponse, error)
	rebase                   func(context.Context, int64, *autoid.RebaseRequest) (*autoid.RebaseResponse, error)
	allocErr                 error
	rebaseErr                error
}

func (m *mockAutoIDClient) AllocAutoID(ctx context.Context, req *autoid.AutoIDRequest, _ ...grpc.CallOption) (*autoid.AutoIDResponse, error) {
	call := m.allocCallCount.Add(1)
	if m.alloc != nil {
		return m.alloc(ctx, call, req)
	}
	m.allocReq = req
	return m.allocResp, m.allocErr
}

func (m *mockAutoIDClient) Rebase(ctx context.Context, req *autoid.RebaseRequest, _ ...grpc.CallOption) (*autoid.RebaseResponse, error) {
	call := m.rebaseCallCount.Add(1)
	if m.rebase != nil {
		return m.rebase(ctx, call, req)
	}
	m.rebaseReq = req
	return m.rebaseResp, m.rebaseErr
}

type transferMockState struct {
	sourceBase      atomic.Int64
	destinationBase atomic.Int64
	allocRequests   chan *autoid.AutoIDRequest
	rebaseRequests  chan *autoid.RebaseRequest
	beforeAlloc     func(*autoid.AutoIDRequest)
	beforeRebase    func(*autoid.RebaseRequest)
}

func newTransferMockState() *transferMockState {
	return &transferMockState{
		allocRequests:  make(chan *autoid.AutoIDRequest, 3),
		rebaseRequests: make(chan *autoid.RebaseRequest, 2),
	}
}

func (s *transferMockState) client() *mockAutoIDClient {
	return &mockAutoIDClient{
		alloc: func(_ context.Context, _ int64, req *autoid.AutoIDRequest) (*autoid.AutoIDResponse, error) {
			s.allocRequests <- req
			if s.beforeAlloc != nil {
				s.beforeAlloc(req)
			}
			base, err := s.base(req.DbID)
			if err != nil {
				return nil, err
			}
			minBase := base.Load()
			maxBase := minBase + int64(req.N)
			base.Store(maxBase)
			return &autoid.AutoIDResponse{Min: minBase, Max: maxBase}, nil
		},
		rebase: func(_ context.Context, _ int64, req *autoid.RebaseRequest) (*autoid.RebaseResponse, error) {
			s.rebaseRequests <- req
			if s.beforeRebase != nil {
				s.beforeRebase(req)
			}
			base, err := s.base(req.DbID)
			if err != nil {
				return nil, err
			}
			base.Store(req.Base)
			return &autoid.RebaseResponse{}, nil
		},
	}
}

func (s *transferMockState) base(dbID int64) (*atomic.Int64, error) {
	switch dbID {
	case 1:
		return &s.sourceBase, nil
	case 2:
		return &s.destinationBase, nil
	default:
		return nil, errors.New("unexpected database ID")
	}
}

func requireAllocRequest(t *testing.T, req *autoid.AutoIDRequest, dbID int64, n uint64) {
	t.Helper()
	require.Equal(t, dbID, req.DbID)
	require.Equal(t, int64(1), req.TblID)
	require.Equal(t, n, req.N)
}

func requireRebaseRequest(t *testing.T, req *autoid.RebaseRequest, dbID, base int64) {
	t.Helper()
	require.Equal(t, dbID, req.DbID)
	require.Equal(t, int64(1), req.TblID)
	require.Equal(t, base, req.Base)
}

func startTransfer(allocator *singlePointAlloc, dbID, tableID int64) <-chan error {
	done := make(chan error, 1)
	go func() {
		done <- allocator.Transfer(dbID, tableID)
	}()
	for allocator.stateMu.TryRLock() {
		allocator.stateMu.RUnlock()
		runtime.Gosched()
	}
	return done
}

type scriptedServer struct {
	autoid.UnimplementedAutoIDAllocServer
	allocCallCount  atomic.Int64
	rebaseCallCount atomic.Int64
	alloc           func(int64) (*autoid.AutoIDResponse, error)
	rebase          func(int64) (*autoid.RebaseResponse, error)
}

func (s *scriptedServer) AllocAutoID(_ context.Context, _ *autoid.AutoIDRequest) (*autoid.AutoIDResponse, error) {
	call := s.allocCallCount.Add(1)
	return s.alloc(call)
}

func (s *scriptedServer) Rebase(_ context.Context, _ *autoid.RebaseRequest) (*autoid.RebaseResponse, error) {
	call := s.rebaseCallCount.Add(1)
	return s.rebase(call)
}

func startScriptedServer(t *testing.T, service *scriptedServer) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	autoid.RegisterAutoIDAllocServer(server, service)
	go func() {
		_ = server.Serve(listener)
	}()
	t.Cleanup(server.Stop)
	return listener.Addr().String()
}

func newTestEtcdClient(t *testing.T) *clientv3.Client {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("integration.NewClusterV3 creates filenames that are invalid on Windows")
	}
	integration.BeforeTestExternal(t)
	cluster := integration.NewClusterV3(t, &integration.ClusterConfig{Size: 1})
	t.Cleanup(func() {
		cluster.Terminate(t)
	})
	return cluster.RandClient()
}

func putServiceEndpoint(t *testing.T, cli *clientv3.Client, address string) {
	t.Helper()
	_, err := cli.Put(testContext(t), AutoIDLeaderPath+"/candidate", address)
	require.NoError(t, err)
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func observeRetryLogs(t *testing.T) *observer.ObservedLogs {
	t.Helper()
	core, logs := observer.New(zap.InfoLevel)
	restore := log.ReplaceGlobals(zap.New(core), &log.ZapProperties{
		Core:  core,
		Level: zap.NewAtomicLevelAt(zap.InfoLevel),
	})
	t.Cleanup(restore)
	return logs
}

func newRPCRetryTestAllocator(t *testing.T, etcdCli *clientv3.Client) *singlePointAlloc {
	t.Helper()
	allocator := &singlePointAlloc{
		dbID:           11,
		tblID:          22,
		ClientDiscover: NewClientDiscover(etcdCli),
		keyspaceID:     uint32(tikv.NullspaceID),
		rpcRetryPolicy: rpcRetryPolicy{
			minErrors:   3,
			minDuration: 0,
		},
	}
	t.Cleanup(func() {
		allocator.mu.RLock()
		grpcConn := allocator.mu.ClientConn
		allocator.mu.RUnlock()
		allocator.ResetConn(nil)
		if grpcConn != nil {
			require.Eventually(t, func() bool {
				return grpcConn.GetState() == connectivity.Shutdown
			}, 2*time.Second, 10*time.Millisecond)
		}
	})
	return allocator
}

func runOperation(ctx context.Context, operation string, allocator *singlePointAlloc) error {
	if operation == "alloc" {
		_, _, err := allocator.Alloc(ctx, 1, 1, 1)
		return err
	}
	return allocator.Rebase(ctx, 100, false)
}

func operationCallCount(operation string, service *scriptedServer) int64 {
	if operation == "alloc" {
		return service.allocCallCount.Load()
	}
	return service.rebaseCallCount.Load()
}

func successfulAllocResponse() (*autoid.AutoIDResponse, error) {
	return &autoid.AutoIDResponse{Min: 100, Max: 101}, nil
}

// newTestSinglePointAlloc creates a singlePointAlloc with a mock client.
// The mock client is set directly on ClientDiscover so GetClient returns it.
// After resetConn clears the client, GetClient will fail without etcd,
// but that's OK for the canceled-context tests since they return before retrying.
func newTestSinglePointAlloc(mockCli *mockAutoIDClient) *singlePointAlloc {
	cd := &ClientDiscover{}
	cd.mu.AutoIDAllocClient = mockCli
	return &singlePointAlloc{
		dbID:           1,
		tblID:          1,
		isUnsigned:     false,
		ClientDiscover: cd,
		keyspaceID:     0,
	}
}

// TestAllocCanceledRPCReturnsQuickly verifies that when AllocAutoID returns an RPC error
// and the context is already canceled, Alloc returns immediately without retrying.
// This is the core fix for the KILL QUERY taking 20 minutes issue.
func TestAllocCanceledRPCReturnsQuickly(t *testing.T) {
	// Simulate the gRPC error seen in production: rpc error with Canceled code.
	rpcErr := status.Error(codes.Canceled, "rpc error: code = Canceled desc = context canceled")

	mockCli := &mockAutoIDClient{
		allocErr: rpcErr,
	}
	sp := newTestSinglePointAlloc(mockCli)

	// Use an already-canceled context (simulating KILL QUERY).
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	start := time.Now()
	_, _, err := sp.Alloc(ctx, 1, 1, 1)
	elapsed := time.Since(start)

	require.Error(t, err)
	require.ErrorIs(t, err, context.Canceled)
	// Should return within 1 second (not 20 minutes as in the bug).
	require.Less(t, elapsed, time.Second, "Alloc should return quickly when context is canceled, took %v", elapsed)
	// Should only call the RPC once — no retries, no resetConn.
	require.Equal(t, int64(1), mockCli.allocCallCount.Load(), "Alloc should not retry on canceled context")
}

// TestRebaseCanceledRPCReturnsQuickly verifies that rebase also checks ctx.Err()
// before resetting connection and retrying on RPC errors.
func TestRebaseCanceledRPCReturnsQuickly(t *testing.T) {
	rpcErr := status.Error(codes.Canceled, "rpc error: code = Canceled desc = context canceled")

	mockCli := &mockAutoIDClient{
		rebaseErr: rpcErr,
	}
	sp := newTestSinglePointAlloc(mockCli)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	start := time.Now()
	err := sp.Rebase(ctx, 100, false)
	elapsed := time.Since(start)

	require.Error(t, err)
	require.ErrorIs(t, err, context.Canceled)
	require.Less(t, elapsed, time.Second, "rebase should return quickly when context is canceled")
	require.Equal(t, int64(1), mockCli.rebaseCallCount.Load(), "rebase should not retry on canceled context")
}

// TestBackoffCtxAware verifies that backoffer.Backoff respects context cancellation.
func TestBackoffCtxAware(t *testing.T) {
	var bo backoffer

	// Without ctx, Backoff should behave as before by blocking for the current backoff.
	start := time.Now()
	err := bo.Backoff()
	require.NoError(t, err)
	require.GreaterOrEqual(t, time.Since(start), 2*backoffMin)

	// With a canceled ctx, Backoff should return immediately.
	synctest.Test(t, func(t *testing.T) {
		bo := backoffer{}
		bo.Reset()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		start := time.Now()
		err := bo.Backoff(ctx)
		require.ErrorIs(t, err, context.Canceled)
		require.Zero(t, time.Since(start), "Backoff should return without advancing time for canceled ctx")
	})

	// With a valid ctx that gets canceled during sleep, Backoff should return early.
	synctest.Test(t, func(t *testing.T) {
		bo := backoffer{Duration: backoffMax / 2}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		backoffErr := make(chan error, 1)
		go func() {
			backoffErr <- bo.Backoff(ctx)
		}()

		// Wait until Backoff is blocked in its timer/context select without advancing time.
		synctest.Wait()
		select {
		case err := <-backoffErr:
			t.Fatalf("Backoff returned before cancellation: %v", err)
		default:
		}
		start := time.Now()
		cancel()
		err := <-backoffErr
		require.ErrorIs(t, err, context.Canceled)
		require.Zero(t, time.Since(start), "Backoff should return before the timer expires")
	})
}

func TestAutoIDRPCRetryPolicy(t *testing.T) {
	t.Run("production default", func(t *testing.T) {
		policy := (&singlePointAlloc{}).effectiveRPCRetryPolicy()
		require.Equal(t, 10, policy.minErrors)
		require.Equal(t, 15*time.Second, policy.minDuration)
	})

	policy := rpcRetryPolicy{minErrors: 3, minDuration: 2 * time.Second}
	start := time.Unix(100, 0)
	var state rpcRetryState

	require.False(t, state.observe(start, policy))
	require.False(t, state.observe(start.Add(time.Second), policy))
	require.True(t, state.observe(start.Add(2*time.Second), policy))
	require.Equal(t, 3, state.errorCount)
	require.Equal(t, start, state.firstError)

	t.Run("count and duration use AND semantics", func(t *testing.T) {
		var countOnly rpcRetryState
		require.False(t, countOnly.observe(start, policy))
		require.False(t, countOnly.observe(start, policy))
		require.False(t, countOnly.observe(start, policy))

		var durationOnly rpcRetryState
		require.False(t, durationOnly.observe(start, policy))
		require.False(t, durationOnly.observe(start.Add(3*time.Second), policy))
	})
}

func TestSinglePointAllocTransfer(t *testing.T) {
	t.Run("uses authoritative source base", func(t *testing.T) {
		mockCli := &mockAutoIDClient{
			allocResp:  &autoid.AutoIDResponse{Min: 2, Max: 2},
			rebaseResp: &autoid.RebaseResponse{},
		}
		allocator := newTestSinglePointAlloc(mockCli)

		require.NoError(t, allocator.Transfer(2, 1))
		require.Equal(t, int64(2), allocator.dbID)
		require.Equal(t, int64(1), mockCli.allocCallCount.Load())
		require.NotNil(t, mockCli.allocReq)
		require.Equal(t, int64(1), mockCli.allocReq.DbID)
		require.Equal(t, uint64(0), mockCli.allocReq.N)
		require.Equal(t, ReadStoredCounter, mockCli.allocReq.Increment)
		require.NotNil(t, mockCli.rebaseReq)
		require.Equal(t, int64(2), mockCli.rebaseReq.Base)

		// An ordinary lookup does not ask for the stored counter.
		_, err := allocator.NextGlobalAutoID()
		require.NoError(t, err)
		require.Equal(t, int64(1), mockCli.allocReq.Increment)
	})

	t.Run("uses one deadline for transfer RPCs", func(t *testing.T) {
		missingDeadlineErr := errors.New("missing transfer deadline")
		var sourceDeadline, destinationDeadline time.Time
		mockCli := &mockAutoIDClient{
			alloc: func(ctx context.Context, _ int64, _ *autoid.AutoIDRequest) (*autoid.AutoIDResponse, error) {
				var ok bool
				sourceDeadline, ok = ctx.Deadline()
				if !ok {
					return nil, missingDeadlineErr
				}
				return &autoid.AutoIDResponse{Min: 2, Max: 2}, nil
			},
			rebase: func(ctx context.Context, _ int64, _ *autoid.RebaseRequest) (*autoid.RebaseResponse, error) {
				var ok bool
				destinationDeadline, ok = ctx.Deadline()
				if !ok {
					return nil, missingDeadlineErr
				}
				return &autoid.RebaseResponse{}, nil
			},
		}
		allocator := newTestSinglePointAlloc(mockCli)

		require.NoError(t, allocator.Transfer(2, 1))
		require.Equal(t, sourceDeadline, destinationDeadline)
	})

	t.Run("uses a deadline for force rebase", func(t *testing.T) {
		missingDeadlineErr := errors.New("missing force-rebase deadline")
		mockCli := &mockAutoIDClient{
			rebase: func(ctx context.Context, _ int64, _ *autoid.RebaseRequest) (*autoid.RebaseResponse, error) {
				if _, ok := ctx.Deadline(); !ok {
					return nil, missingDeadlineErr
				}
				return &autoid.RebaseResponse{}, nil
			},
		}
		allocator := newTestSinglePointAlloc(mockCli)

		require.NoError(t, allocator.ForceRebase(2))
	})

	t.Run("keeps source owner when destination rebase fails", func(t *testing.T) {
		rebaseErr := errors.New("rebase failed")
		mockCli := &mockAutoIDClient{
			allocResp: &autoid.AutoIDResponse{Min: 2, Max: 2},
			rebaseErr: rebaseErr,
		}
		allocator := newTestSinglePointAlloc(mockCli)

		require.ErrorIs(t, allocator.Transfer(2, 1), rebaseErr)
		require.Equal(t, int64(1), allocator.dbID)
		require.Equal(t, int64(1), allocator.tblID)
	})

	t.Run("uses local bound when the source base is stale", func(t *testing.T) {
		mockCli := &mockAutoIDClient{
			allocResp:  &autoid.AutoIDResponse{Min: 0, Max: 0},
			rebaseResp: &autoid.RebaseResponse{},
		}
		allocator := newTestSinglePointAlloc(mockCli)
		allocator.lastAllocated.Store(4)

		require.NoError(t, allocator.Transfer(2, 1))
		require.NotNil(t, mockCli.rebaseReq)
		require.Equal(t, int64(4), mockCli.rebaseReq.Base)
	})

	t.Run("does not regress after a lower rebase", func(t *testing.T) {
		mockCli := &mockAutoIDClient{
			allocResp:  &autoid.AutoIDResponse{Min: 0, Max: 2},
			rebaseResp: &autoid.RebaseResponse{},
		}
		allocator := newTestSinglePointAlloc(mockCli)

		_, _, err := allocator.Alloc(context.Background(), 2, 1, 1)
		require.NoError(t, err)
		require.NoError(t, allocator.Rebase(context.Background(), 1, false))
		require.Equal(t, int64(2), allocator.Base())
		require.NoError(t, allocator.ForceRebase(1))
		require.Equal(t, int64(1), allocator.Base())
	})

	t.Run("keeps the greatest out-of-order allocation response", func(t *testing.T) {
		firstRequestStarted := make(chan struct{})
		releaseFirstRequest := make(chan struct{})
		mockCli := &mockAutoIDClient{
			alloc: func(_ context.Context, call int64, _ *autoid.AutoIDRequest) (*autoid.AutoIDResponse, error) {
				if call == 1 {
					close(firstRequestStarted)
					<-releaseFirstRequest
					return &autoid.AutoIDResponse{Min: 0, Max: 1}, nil
				}
				return &autoid.AutoIDResponse{Min: 1, Max: 2}, nil
			},
		}
		allocator := newTestSinglePointAlloc(mockCli)
		firstErr := make(chan error, 1)
		go func() {
			_, _, err := allocator.Alloc(context.Background(), 1, 1, 1)
			firstErr <- err
		}()

		<-firstRequestStarted
		_, _, err := allocator.Alloc(context.Background(), 1, 1, 1)
		require.NoError(t, err)
		close(releaseFirstRequest)
		require.NoError(t, <-firstErr)
		require.Equal(t, int64(2), allocator.Base())
	})

	t.Run("keeps unsigned allocation order", func(t *testing.T) {
		mockCli := &mockAutoIDClient{rebaseResp: &autoid.RebaseResponse{}}
		allocator := newTestSinglePointAlloc(mockCli)
		allocator.isUnsigned = true
		allocator.updateLastAllocated(2)
		allocator.updateLastAllocated(-2) // -2 represents MaxUint64-1.

		require.Equal(t, int64(-2), allocator.Base())
		require.NoError(t, allocator.Rebase(context.Background(), 3, false))
		require.Equal(t, int64(-2), allocator.Base())
		require.NoError(t, allocator.ForceRebase(3))
		require.Equal(t, int64(3), allocator.Base())
	})

	t.Run("transfers after an in-flight allocation", func(t *testing.T) {
		allocationStarted := make(chan struct{})
		releaseAllocation := make(chan struct{})
		state := newTransferMockState()
		state.beforeAlloc = func(req *autoid.AutoIDRequest) {
			if req.DbID == 1 && req.N == 2 {
				close(allocationStarted)
				<-releaseAllocation
			}
		}
		allocator := newTestSinglePointAlloc(state.client())
		allocationDone := make(chan error, 1)
		var allocatedMin, allocatedMax int64
		go func() {
			var err error
			allocatedMin, allocatedMax, err = allocator.Alloc(context.Background(), 2, 1, 1)
			allocationDone <- err
		}()

		<-allocationStarted
		transferDone := startTransfer(allocator, 2, 1)
		close(releaseAllocation)

		require.NoError(t, <-allocationDone)
		require.NoError(t, <-transferDone)
		require.Equal(t, int64(0), allocatedMin)
		require.Equal(t, int64(2), allocatedMax)
		minBase, maxBase, err := allocator.Alloc(context.Background(), 1, 1, 1)
		require.NoError(t, err)
		require.Equal(t, int64(2), minBase)
		require.Equal(t, int64(3), maxBase)
		require.Equal(t, int64(3), allocator.Base())

		requireAllocRequest(t, <-state.allocRequests, 1, 2)
		requireAllocRequest(t, <-state.allocRequests, 1, 0)
		requireRebaseRequest(t, <-state.rebaseRequests, 2, 2)
		requireAllocRequest(t, <-state.allocRequests, 2, 1)
	})

	t.Run("transfers after an in-flight rebase", func(t *testing.T) {
		rebaseStarted := make(chan struct{})
		releaseRebase := make(chan struct{})
		state := newTransferMockState()
		state.beforeRebase = func(req *autoid.RebaseRequest) {
			if req.DbID == 1 {
				close(rebaseStarted)
				<-releaseRebase
			}
		}
		allocator := newTestSinglePointAlloc(state.client())
		rebaseErr := make(chan error, 1)
		go func() {
			rebaseErr <- allocator.Rebase(context.Background(), 4, false)
		}()

		<-rebaseStarted
		transferDone := startTransfer(allocator, 2, 1)
		close(releaseRebase)

		require.NoError(t, <-rebaseErr)
		require.NoError(t, <-transferDone)
		minBase, maxBase, err := allocator.Alloc(context.Background(), 1, 1, 1)
		require.NoError(t, err)
		require.Equal(t, int64(4), minBase)
		require.Equal(t, int64(5), maxBase)
		require.Equal(t, int64(5), allocator.Base())

		requireRebaseRequest(t, <-state.rebaseRequests, 1, 4)
		requireAllocRequest(t, <-state.allocRequests, 1, 0)
		requireRebaseRequest(t, <-state.rebaseRequests, 2, 4)
		requireAllocRequest(t, <-state.allocRequests, 2, 1)
	})
}

func TestAutoIDRPCRetry(t *testing.T) {
	t.Run("reaches the common limit", func(t *testing.T) {
		tests := []struct {
			name      string
			operation string
			rpcErrors []error
		}{
			{
				name:      "alloc repeated original RPC error",
				operation: "alloc",
				rpcErrors: []error{
					status.Error(codes.Unknown, "not leader"),
					status.Error(codes.Unknown, "not leader"),
					status.Error(codes.Unknown, "not leader"),
				},
			},
			{
				name:      "rebase mixed RPC errors",
				operation: "rebase",
				rpcErrors: []error{
					status.Error(codes.Unknown, "not leader"),
					status.Error(codes.Unavailable, "temporary connection failure"),
					status.Error(codes.Internal, "final retry failure at 100%"),
				},
			},
		}

		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				logs := observeRetryLogs(t)
				etcdCli := newTestEtcdClient(t)
				service := &scriptedServer{
					alloc:  func(int64) (*autoid.AutoIDResponse, error) { return successfulAllocResponse() },
					rebase: func(int64) (*autoid.RebaseResponse, error) { return &autoid.RebaseResponse{}, nil },
				}
				nextError := func(call int64) error {
					return test.rpcErrors[call-1]
				}
				if test.operation == "alloc" {
					service.alloc = func(call int64) (*autoid.AutoIDResponse, error) {
						return nil, nextError(call)
					}
				} else {
					service.rebase = func(call int64) (*autoid.RebaseResponse, error) {
						return nil, nextError(call)
					}
				}

				address := startScriptedServer(t, service)
				putServiceEndpoint(t, etcdCli, address)
				allocator := newRPCRetryTestAllocator(t, etcdCli)

				err := runOperation(testContext(t), test.operation, allocator)
				require.Error(t, err)
				require.True(t, ErrAutoincReadFailed.Equal(err))
				require.True(t, IsRPCRetryLimitError(err))
				require.Contains(t, err.Error(), "3 RPC errors")
				require.Contains(t, err.Error(), test.rpcErrors[2].Error())
				require.Contains(t, err.Error(), rpcRetryAction)
				require.Equal(t, int64(3), operationCallCount(test.operation, service))

				starts := logs.FilterMessage("autoid request entered RPC retry").All()
				terminals := logs.FilterMessage("autoid request stopped after reaching RPC retry limit").All()
				require.Len(t, starts, 1)
				require.Len(t, terminals, 1)
				require.Equal(t, starts[0].ContextMap()["autoid-request-id"], terminals[0].ContextMap()["autoid-request-id"])
				require.Equal(t, test.operation, terminals[0].ContextMap()["operation"])
				require.Equal(t, int64(3), terminals[0].ContextMap()["rpc-error-count"])
				require.Equal(t, "fast-failed", terminals[0].ContextMap()["outcome"])
				require.Empty(t, logs.FilterMessage("autoid request completed after RPC retry").All())
			})
		}
	})

	t.Run("recovers before the limit", func(t *testing.T) {
		for _, operation := range []string{"alloc", "rebase"} {
			t.Run(operation, func(t *testing.T) {
				logs := observeRetryLogs(t)
				etcdCli := newTestEtcdClient(t)
				retryErr := status.Error(codes.Unavailable, "temporary connection failure")
				service := &scriptedServer{
					alloc: func(call int64) (*autoid.AutoIDResponse, error) {
						if call < 3 {
							return nil, retryErr
						}
						return successfulAllocResponse()
					},
					rebase: func(call int64) (*autoid.RebaseResponse, error) {
						if call < 3 {
							return nil, retryErr
						}
						return &autoid.RebaseResponse{}, nil
					},
				}

				address := startScriptedServer(t, service)
				putServiceEndpoint(t, etcdCli, address)
				allocator := newRPCRetryTestAllocator(t, etcdCli)

				require.NoError(t, runOperation(testContext(t), operation, allocator))
				require.Equal(t, int64(3), operationCallCount(operation, service))

				starts := logs.FilterMessage("autoid request entered RPC retry").All()
				completions := logs.FilterMessage("autoid request completed after RPC retry").All()
				require.Len(t, starts, 1)
				require.Len(t, completions, 1)
				require.Equal(t, starts[0].ContextMap()["autoid-request-id"], completions[0].ContextMap()["autoid-request-id"])
				require.Equal(t, int64(2), completions[0].ContextMap()["rpc-error-count"])
				require.Equal(t, "recovered", completions[0].ContextMap()["outcome"])
				require.Empty(t, logs.FilterMessage("autoid request stopped after reaching RPC retry limit").All())
			})
		}
	})

	t.Run("non RPC errors are not retried", func(t *testing.T) {
		logs := observeRetryLogs(t)
		nonRPCErr := errors.New("local validation failed")
		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		tests := []struct {
			name      string
			operation string
			ctx       context.Context
		}{
			{name: "alloc", operation: "alloc", ctx: context.Background()},
			{name: "rebase", operation: "rebase", ctx: context.Background()},
			{name: "alloc with canceled context", operation: "alloc", ctx: canceledCtx},
			{name: "rebase with canceled context", operation: "rebase", ctx: canceledCtx},
		}
		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				mockCli := &mockAutoIDClient{
					allocErr:  nonRPCErr,
					rebaseErr: nonRPCErr,
				}
				allocator := newTestSinglePointAlloc(mockCli)
				err := runOperation(test.ctx, test.operation, allocator)
				require.ErrorIs(t, err, nonRPCErr)
				require.False(t, IsRPCRetryLimitError(err))
				if test.operation == "alloc" {
					require.Equal(t, int64(1), mockCli.allocCallCount.Load())
				} else {
					require.Equal(t, int64(1), mockCli.rebaseCallCount.Load())
				}
			})
		}
		require.Empty(t, logs.FilterMessage("autoid request entered RPC retry").All())
	})

	t.Run("normal success adds no retry logs", func(t *testing.T) {
		logs := observeRetryLogs(t)
		etcdCli := newTestEtcdClient(t)
		service := &scriptedServer{
			alloc:  func(int64) (*autoid.AutoIDResponse, error) { return successfulAllocResponse() },
			rebase: func(int64) (*autoid.RebaseResponse, error) { return &autoid.RebaseResponse{}, nil },
		}
		address := startScriptedServer(t, service)
		putServiceEndpoint(t, etcdCli, address)
		allocator := newRPCRetryTestAllocator(t, etcdCli)

		require.NoError(t, runOperation(testContext(t), "alloc", allocator))
		require.NoError(t, runOperation(testContext(t), "rebase", allocator))
		require.Empty(t, logs.FilterMessage("autoid request entered RPC retry").All())
		require.Empty(t, logs.FilterMessage("autoid request completed after RPC retry").All())
		require.Empty(t, logs.FilterMessage("autoid request stopped after reaching RPC retry limit").All())
	})

	t.Run("write operations release locks when leader discovery times out", func(t *testing.T) {
		tests := []struct {
			name string
			run  func(context.Context, *singlePointAlloc) error
		}{
			{
				name: "transfer",
				run: func(ctx context.Context, allocator *singlePointAlloc) error {
					return allocator.transfer(ctx, 33, 44)
				},
			},
			{
				name: "force rebase",
				run: func(ctx context.Context, allocator *singlePointAlloc) error {
					return allocator.forceRebase(ctx, 100)
				},
			},
		}

		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				allocator := newRPCRetryTestAllocator(t, newTestEtcdClient(t))
				ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
				defer cancel()

				err := test.run(ctx, allocator)
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.Equal(t, int64(11), allocator.dbID)
				require.Equal(t, int64(22), allocator.tblID)

				allocator.mu.Lock()
				allocator.mu.AutoIDAllocClient = &mockAutoIDClient{
					allocResp: &autoid.AutoIDResponse{Min: 100, Max: 101},
				}
				allocator.mu.Unlock()
				_, maxID, err := allocator.Alloc(testContext(t), 1, 1, 1)
				require.NoError(t, err)
				require.Equal(t, int64(101), maxID)
			})
		}
	})
}
