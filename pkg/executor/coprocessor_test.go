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

package executor

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/coprocessor"
	"github.com/pingcap/kvproto/pkg/errorpb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/tikvpb"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/metadef"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/privilege"
	"github.com/pingcap/tidb/pkg/session/sessmgr"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/globalconn"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/pingcap/tidb/pkg/util/sem"
	"github.com/pingcap/tipb/go-tipb"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
)

type coprocessorTestStream struct {
	tikvpb.Tikv_CoprocessorStreamServer
	responses []*coprocessor.Response
	sendErr   error
}

func (s *coprocessorTestStream) Send(resp *coprocessor.Response) error {
	s.responses = append(s.responses, resp)
	return s.sendErr
}

func TestLegacyKillDAGIsRejected(t *testing.T) {
	builder := infoschema.NewBuilder(nil, 0, nil, infoschema.NewData(), false)
	require.NoError(t, builder.InitWithDBInfos(nil, nil, nil, nil, 0))
	sctx := mock.NewContext()
	sctx.SetInfoSchema(builder.Build(0))
	dag := &tipb.DAGRequest{Executors: []*tipb.Executor{{
		Tp: tipb.ExecType_TypeKill, Kill: &tipb.Kill{},
	}}}
	send := func(ranges ...*coprocessor.KeyRange) *coprocessor.Response {
		t.Helper()
		data, err := dag.Marshal()
		require.NoError(t, err)
		return NewCoprocessorDAGHandler(sctx).HandleRequest(context.Background(), &coprocessor.Request{
			Tp: kv.ReqTypeDAG, Context: &kvrpcpb.Context{}, Data: data, Ranges: ranges,
		})
	}
	for _, query := range []bool{true, false} {
		dag.Executors[0].Kill.Query = query
		resp := send()
		require.Empty(t, resp.OtherError)
		require.Equal(t, &errorpb.Error{Message: errLegacyKill.Error()}, resp.RegionError)
	}
	// Only the rangeless, single-executor request needs the compatibility response.
	resp := send(&coprocessor.KeyRange{})
	require.Nil(t, resp.RegionError)
	require.Contains(t, resp.OtherError, "exec type TypeKill")

	// A preceding plan must not mask the unsupported executor error.
	query := "ADMIN RELOAD BINDINGS"
	dag.Executors = append([]*tipb.Executor{{
		Tp: tipb.ExecType_TypeBroadcastQuery, BroadcastQuery: &tipb.BroadcastQuery{Query: &query},
	}}, dag.Executors...)
	resp = send()
	require.Nil(t, resp.RegionError)
	require.Contains(t, resp.OtherError, "exec type TypeKill")
}

type remoteKillTestManager struct {
	sessmgr.Manager
	target *auth.UserIdentity
	killed bool
}

func (*remoteKillTestManager) ServerID() uint64 { return 1 }

type remoteKillTestStore struct{ kv.Storage }

func (remoteKillTestStore) GetCodec() tikv.Codec { return keyspace.CodecV1 }

func TestRemoteKillRequest(t *testing.T) {
	sctx := mock.NewContext()
	sctx.Store = remoteKillTestStore{}
	manager := &remoteKillTestManager{target: &auth.UserIdentity{AuthUsername: "app", AuthHostname: "%"}}
	sctx.SetSessionManager(manager)
	handler := NewCoprocessorDAGHandler(sctx)
	conn := globalconn.GCID{ServerID: manager.ServerID(), LocalConnID: 1}
	keyspaceID := uint32(sctx.GetStore().GetCodec().GetKeyspaceID())
	otherKeyspaceID := keyspaceID ^ 1
	authorization := remoteKillAuthorization{
		ConnID: conn.ToConnID(), Query: true, IssuerAuthUsername: "app", IssuerAuthHostname: "%",
	}
	for _, tc := range []struct {
		name       string
		version    uint8
		keyspaceID *uint32
		retry      bool
		wantErr    string
	}{
		{name: "current version", version: 1, keyspaceID: &keyspaceID},
		{name: "unknown version", version: 2, keyspaceID: &keyspaceID, wantErr: "unsupported remote KILL authorization version"},
		{name: "missing keyspace", version: 1, wantErr: "invalid remote KILL authorization"},
		{name: "other keyspace", version: 1, keyspaceID: &otherKeyspaceID, wantErr: "invalid remote KILL authorization"},
		{name: "retry", version: 1, keyspaceID: &keyspaceID, retry: true, wantErr: "remote KILL retry is not supported"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := json.Marshal(struct {
				Version       uint8
				KeyspaceID    *uint32
				Authorization remoteKillAuthorization
			}{tc.version, tc.keyspaceID, authorization})
			require.NoError(t, err)
			manager.killed = false
			resp := handler.HandleRequest(context.Background(), &coprocessor.Request{
				Tp: kv.ReqTypeTiDBKill, Context: &kvrpcpb.Context{IsRetryRequest: tc.retry}, Data: data,
			})
			require.Nil(t, resp.RegionError)
			if tc.wantErr != "" {
				require.Contains(t, resp.OtherError, tc.wantErr)
				require.False(t, manager.killed)
				return
			}
			require.Empty(t, resp.OtherError)
			require.True(t, manager.killed)
		})
	}

	t.Run("legacy token", func(t *testing.T) {
		manager.killed = false
		resp := handler.HandleRequest(t.Context(), &coprocessor.Request{Tp: kv.ReqTypeTiDBKill, Data: make([]byte, 16)})
		require.Contains(t, resp.GetOtherError(), "invalid remote KILL authorization")
		require.False(t, manager.killed)
	})
}

type remoteKillTestPrivileges struct{ privilege.Manager }

func (remoteKillTestPrivileges) RequestDynamicVerificationWithUser(_ context.Context, name string, _ bool, _ *auth.UserIdentity) bool {
	return name == "RESTRICTED_USER_ADMIN"
}

func (m *remoteKillTestManager) KillRemote(_ context.Context, _ uint64, _ bool, authorize func(*auth.UserIdentity) error) error {
	if err := authorize(m.target); err != nil {
		return err
	}
	m.killed = true
	return nil
}

func TestExecuteRemoteKillAuthorization(t *testing.T) {
	issuer := remoteKillAuthorization{IssuerAuthUsername: "app", IssuerAuthHostname: "%"}
	admin := remoteKillAuthorization{IssuerAuthUsername: "app", IssuerAuthHostname: "%", ConnectionAdmin: true}
	restrictedAdmin := remoteKillAuthorization{IssuerAuthUsername: "app", IssuerAuthHostname: "%", ConnectionAdmin: true, RestrictedConnectionAdmin: true}
	for _, tc := range []struct {
		name    string
		auth    remoteKillAuthorization
		host    string
		sem     bool
		wantErr string
	}{
		{name: "same name different account", auth: issuer, host: "localhost", wantErr: "SUPER or CONNECTION_ADMIN"},
		{name: "authorized cross-account", auth: admin, host: "localhost"},
		{name: "SEM protected target", auth: admin, host: "localhost", sem: true, wantErr: "RESTRICTED_CONNECTION_ADMIN"},
		{name: "SEM authorized cross-account", auth: restrictedAdmin, host: "localhost", sem: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sctx := mock.NewContext()
			if tc.sem {
				sem.Enable()
				t.Cleanup(sem.Disable)
				privilege.BindPrivilegeManager(sctx, remoteKillTestPrivileges{})
			}
			manager := &remoteKillTestManager{target: &auth.UserIdentity{AuthUsername: "app", AuthHostname: tc.host}}
			sctx.SetSessionManager(manager)
			err := executeRemoteKill(context.Background(), sctx, tc.auth)
			if tc.wantErr == "" {
				require.NoError(t, err)
				require.True(t, manager.killed)
			} else {
				require.ErrorContains(t, err, tc.wantErr)
				require.False(t, manager.killed)
			}
		})
	}
}

func TestCoprocessorExecutorClose(t *testing.T) {
	ctx := context.Background()
	builder := infoschema.NewBuilder(nil, 0, nil, infoschema.NewData(), false)
	require.NoError(t, builder.InitWithDBInfos(nil, nil, nil, nil, 0))
	is := builder.Build(0)
	tbl, err := is.TableByName(ctx, metadef.InformationSchemaName, ast.NewCIStr(infoschema.ClusterTableSlowLog))
	require.NoError(t, err)
	openErr := errors.New("coprocessor open failed")
	nextErr := errors.New("coprocessor next failed")
	closeErr := errors.New("coprocessor close failed")
	sendErr := errors.New("coprocessor send failed")

	for _, streaming := range []bool{false, true} {
		mode := "unary"
		if streaming {
			mode = "streaming"
		}
		t.Run(mode, func(t *testing.T) {
			for _, tt := range []struct {
				name       string
				rows       []int64
				openErr    error
				nextErr    error
				closeErr   error
				sendErr    error
				encodeType tipb.EncodeType
				wantError  string
				buildError bool
			}{
				{name: "empty"},
				{name: "rows", rows: []int64{1, 2}},
				{name: "chunk encoding", rows: []int64{1, 2}, encodeType: tipb.EncodeType_TypeChunk},
				{name: "open error", openErr: openErr, closeErr: closeErr, wantError: openErr.Error()},
				{name: "next error", nextErr: nextErr, closeErr: closeErr, wantError: nextErr.Error()},
				{name: "canceled", nextErr: context.Canceled, closeErr: closeErr, wantError: context.Canceled.Error()},
				{name: "encoding error", rows: []int64{1}, encodeType: tipb.EncodeType(100), closeErr: closeErr, wantError: "unknown DAG encode type"},
				{name: "close error", closeErr: closeErr},
				{name: "send error", rows: []int64{1}, sendErr: sendErr, closeErr: closeErr},
				{name: "error response send error", nextErr: nextErr, sendErr: sendErr, closeErr: closeErr, wantError: nextErr.Error()},
				{name: "build error", buildError: true, wantError: "unsupported request type"},
			} {
				if !streaming && tt.sendErr != nil {
					continue
				}
				t.Run(tt.name, func(t *testing.T) {
					sctx := mock.NewContext()
					sctx.SetInfoSchema(is)
					e := newFoundRowsTestExecutor(sctx, tt.rows...)
					e.openErr, e.nextErr, e.closeErr = tt.openErr, tt.nextErr, tt.closeErr
					const fp = "github.com/pingcap/tidb/pkg/executor/mockCoprocessorDAGExecutor"
					require.NoError(t, failpoint.EnableCall(fp, func(executor *exec.Executor) {
						*executor = e
					}))
					t.Cleanup(func() { require.NoError(t, failpoint.Disable(fp)) })
					dag := &tipb.DAGRequest{
						Executors: []*tipb.Executor{{
							Tp: tipb.ExecType_TypeTableScan,
							TblScan: &tipb.TableScan{
								TableId: tbl.Meta().ID,
								Columns: util.ColumnsToProto(tbl.Meta().Columns, tbl.Meta().PKIsHandle, false, false),
							},
						}},
						OutputOffsets: []uint32{0},
						EncodeType:    tt.encodeType,
					}
					data, err := dag.Marshal()
					require.NoError(t, err)
					req := &coprocessor.Request{Tp: kv.ReqTypeDAG, Data: data, Context: &kvrpcpb.Context{}}
					if tt.buildError {
						req.Tp = -1
					}
					h := NewCoprocessorDAGHandler(sctx)
					var responses []*coprocessor.Response
					if streaming {
						stream := &coprocessorTestStream{sendErr: tt.sendErr}
						err := h.HandleStreamRequest(ctx, req, stream)
						if tt.sendErr != nil {
							require.ErrorIs(t, err, tt.sendErr)
						} else {
							require.NoError(t, err)
						}
						responses = stream.responses
					} else {
						responses = []*coprocessor.Response{h.HandleRequest(ctx, req)}
					}
					if tt.buildError {
						require.Zero(t, e.opens)
						require.Zero(t, e.closes)
					} else {
						require.Equal(t, 1, e.opens)
						require.Equal(t, 1, e.closes, "every opened executor must be closed exactly once")
					}
					wantError := tt.wantError
					if !streaming && tt.name == "close error" {
						wantError = closeErr.Error()
					}
					if wantError != "" {
						require.NotEmpty(t, responses)
						require.Contains(t, responses[0].OtherError, wantError)
						if wantError != closeErr.Error() {
							require.NotContains(t, responses[0].OtherError, closeErr.Error())
						}
					} else if tt.sendErr == nil {
						for _, resp := range responses {
							require.Empty(t, resp.OtherError)
						}
					}
				})
			}
		})
	}
}
