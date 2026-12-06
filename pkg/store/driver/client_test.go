// Copyright 2023 PingCAP, Inc.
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

package driver

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/tidb/pkg/util/tracing"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
)

type mockTiKVClient struct {
	tikv.Client
	mock.Mock
}

func (c *mockTiKVClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	args := c.Called(ctx, addr, req, timeout)
	var resp *tikvrpc.Response
	if v := args.Get(0); v != nil {
		resp = v.(*tikvrpc.Response)
	}
	return resp, args.Error(1)
}

func TestInjectTracingClient(t *testing.T) {
	cases := []struct {
		name            string
		trace           *tracing.TraceInfo
		existSourceStmt *kvrpcpb.SourceStmt
	}{
		{
			name:  "trace is nil",
			trace: nil,
		},
		{
			name: "trace not nil",
			trace: &tracing.TraceInfo{
				ConnectionID: 123,
				SessionAlias: "alias123",
			},
		},
		{
			name: "only connection id in trace valid",
			trace: &tracing.TraceInfo{
				ConnectionID: 456,
			},
		},
		{
			name: "only session alias in trace valid and sourceStmt exists",
			trace: &tracing.TraceInfo{
				SessionAlias: "alias456",
			},
			existSourceStmt: &kvrpcpb.SourceStmt{},
		},
	}

	cli := &mockTiKVClient{}
	inject := injectTraceClient{Client: cli}
	for _, c := range cases {
		ctx := context.Background()
		if c.trace != nil {
			ctx = tracing.ContextWithTraceInfo(ctx, c.trace)
		}

		req := &tikvrpc.Request{}
		expectedResp := &tikvrpc.Response{}
		verifySendRequest := func(args mock.Arguments) {
			inj := args.Get(2).(*tikvrpc.Request)
			if c.trace == nil {
				require.Nil(t, inj.Context.SourceStmt, c.name)
			} else {
				require.NotNil(t, inj.Context.SourceStmt, c.name)
				require.Equal(t, c.trace.ConnectionID, inj.Context.SourceStmt.ConnectionId, c.name)
				require.Equal(t, c.trace.SessionAlias, inj.Context.SourceStmt.SessionAlias, c.name)
			}
		}

		cli.On("SendRequest", ctx, "addr1", req, time.Second).Return(expectedResp, nil).Once().Run(verifySendRequest)
		resp, err := inject.SendRequest(ctx, "addr1", req, time.Second)
		cli.AssertExpectations(t)
		require.NoError(t, err)
		require.Same(t, expectedResp, resp)

		expectedErr := errors.New("mockErr")
		cli.On("SendRequest", ctx, "addr2", req, time.Minute).Return(nil, expectedErr).Once().Run(verifySendRequest)
		resp, err = inject.SendRequest(ctx, "addr2", req, time.Minute)
		require.Same(t, expectedErr, err)
		require.Nil(t, resp)
	}
}

func TestInjectTracingClientCachedSourceStmtAndCOW(t *testing.T) {
	// ContextWithTraceInfo must NOT mutate caller-owned *TraceInfo in place, even under concurrency.
	sharedInfo := &tracing.TraceInfo{ConnectionID: 123, SessionAlias: "oltp"}
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				ctx := tracing.ContextWithTraceInfo(context.Background(), sharedInfo)
				got := tracing.TraceInfoFromContext(ctx)
				require.NotNil(t, got)
				require.NotNil(t, got.CachedSourceStmt)
				require.Equal(t, uint64(123), got.CachedSourceStmt.ConnectionId)
				require.Equal(t, "oltp", got.CachedSourceStmt.SessionAlias)
			}
		}()
	}
	wg.Wait()
	require.Nil(t, sharedInfo.CachedSourceStmt)

	// Reuses CachedSourceStmt across requests and copy-on-writes when another context overrides it.
	ctx1 := tracing.ContextWithTraceInfo(context.Background(), &tracing.TraceInfo{ConnectionID: 1, SessionAlias: "a1"})
	ctx2 := tracing.ContextWithTraceInfo(context.Background(), &tracing.TraceInfo{ConnectionID: 2, SessionAlias: "a2"})
	cached1 := tracing.TraceInfoFromContext(ctx1).CachedSourceStmt
	require.NotNil(t, cached1)

	req := &tikvrpc.Request{}
	attachTraceSourceStmt(ctx1, req)
	require.Same(t, cached1, req.Context.SourceStmt)

	attachTraceSourceStmt(ctx2, req)
	require.NotSame(t, cached1, req.Context.SourceStmt)
	require.Equal(t, uint64(2), req.Context.SourceStmt.ConnectionId)
	require.Equal(t, "a2", req.Context.SourceStmt.SessionAlias)
	// Original cached1 must remain untouched.
	require.Equal(t, uint64(1), cached1.ConnectionId)
	require.Equal(t, "a1", cached1.SessionAlias)
}
