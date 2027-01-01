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

package server

import (
	"context"
	"encoding/json"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/coprocessor"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/tikvpb"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/store/helper"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util/globalconn"
	"github.com/pingcap/tidb/pkg/util/logutil"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRemoteKillRPCRetry(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	account := auth.UserIdentity{AuthUsername: "app", AuthHostname: "%"}
	target := &TiDBContext{Session: testkit.NewTestKit(t, store).Session(), authenticatedUser: account}
	id := globalconn.GCID{ServerID: dom.ServerID(), LocalConnID: 1}
	conn := &clientConn{connectionID: id.ToConnID()}
	conn.SetCtx(target)
	server := &Server{dom: dom, clients: map[uint64]*clientConn{conn.connectionID: conn}}

	var attempts atomic.Int32
	core, logs := observer.New(zap.InfoLevel)
	grpcServer := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		attempt := attempts.Add(1)
		resp, err := handler(logutil.WithLogger(ctx, zap.New(core)), req)
		if attempt == 1 && err == nil && resp.(*coprocessor.Response).GetOtherError() == "" {
			// The target executed the KILL, but the client cannot see the response.
			return nil, status.Error(codes.Unavailable, "test dropped the first KILL response")
		}
		return resp, err
	}))
	t.Cleanup(grpcServer.Stop)
	tikvpb.RegisterTikvServer(grpcServer, &rpcServer{dom: dom, sm: server})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = grpcServer.Serve(listener) }()

	codec := store.GetCodec()
	client := tikv.NewRPCClient(tikv.WithCodec(codec))
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	sender := tikv.NewRegionRequestSender(store.(helper.Storage).GetRegionCache(), client, nil)
	sender.SetStoreAddr(listener.Addr().String())

	data, err := json.Marshal(map[string]any{
		"Version": 1, "KeyspaceID": codec.GetKeyspaceID(),
		"Authorization": map[string]any{
			"ConnID": conn.connectionID, "Query": true, "Username": account.AuthUsername, "Hostname": account.AuthHostname,
		},
	})
	require.NoError(t, err)
	request := tikvrpc.NewRequest(tikvrpc.CmdCop, &coprocessor.Request{Tp: kv.ReqTypeTiDBKill, Data: data})
	request.StoreTp = tikvrpc.TiDB
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	kills := metrics.ServerEventCounter.WithLabelValues(metrics.EventKill)
	before := promtestutil.ToFloat64(kills)
	resp, _, retries, err := sender.SendReqCtx(tikv.NewBackoffer(ctx, 3000), request, tikv.RegionVerID{}, 3*time.Second, tikvrpc.TiDB)
	require.NoError(t, err)
	require.Equal(t, 1, retries)
	require.EqualValues(t, 2, attempts.Load())
	require.Equal(t, before+1, promtestutil.ToFloat64(kills))
	require.Error(t, target.GetSessionVars().SQLKiller.HandleSignal())
	require.Contains(t, resp.Resp.(*coprocessor.Response).GetOtherError(), "remote KILL retry is not supported")
	entries := logs.FilterMessage("Processed remote KILL request").All()
	require.Len(t, entries, 1)
	fields := entries[0].ContextMap()
	require.Equal(t, conn.connectionID, fields["conn"])
	require.Equal(t, true, fields["query"])
	require.Equal(t, "127.0.0.1", fields["sourceAddr"])
}

func TestUnsupportedTiKVRPC(t *testing.T) {
	var srv tikvpb.TikvServer = &rpcServer{}
	ctx := context.Background()
	calls := map[string]func() error{
		"prewrite": func() error {
			_, err := srv.KvPrewrite(ctx, &kvrpcpb.PrewriteRequest{})
			return err
		},
		"commit": func() error {
			_, err := srv.KvCommit(ctx, &kvrpcpb.CommitRequest{})
			return err
		},
		"raw get": func() error {
			_, err := srv.RawGet(ctx, &kvrpcpb.RawGetRequest{})
			return err
		},
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			var err error
			require.NotPanics(t, func() { err = call() })
			require.Equal(t, codes.Unimplemented, status.Code(err))
		})
	}
}
