// Copyright 2018 PingCAP, Inc.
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
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	servererr "github.com/pingcap/tidb/pkg/server/err"
	"github.com/pingcap/tidb/pkg/server/internal/column"
	"github.com/pingcap/tidb/pkg/server/internal/packetio"
	"github.com/pingcap/tidb/pkg/server/internal/resultset"
	"github.com/pingcap/tidb/pkg/session/sessionapi"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/arena"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/execdetails"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/stretchr/testify/require"
	clientutil "github.com/tikv/client-go/v2/util"
)

type mockCursorTrackerRecordSet struct{}

func (*mockCursorTrackerRecordSet) Fields() []*resolve.ResultField { return nil }
func (*mockCursorTrackerRecordSet) Next(context.Context, *chunk.Chunk) error {
	return nil
}
func (*mockCursorTrackerRecordSet) NewChunk(chunk.Allocator) *chunk.Chunk {
	return chunk.New(nil, 0, 0)
}
func (*mockCursorTrackerRecordSet) Close() error { return nil }

var _ sqlexec.RecordSet = &mockCursorTrackerRecordSet{}

type detachableCursorRecordSet struct {
	mockCursorTrackerRecordSet
	detached      sqlexec.RecordSet
	detachErr     error
	detachOnError bool
	closeCount    int
}

func (rs *detachableCursorRecordSet) TryDetach() (sqlexec.RecordSet, bool, error) {
	return rs.detached, rs.detached != nil || rs.detachOnError, rs.detachErr
}

func (rs *detachableCursorRecordSet) Close() error {
	rs.closeCount++
	return nil
}

type executeStmtRecordSetSession struct {
	sessionapi.Session
	recordSet sqlexec.RecordSet
}

func (s *executeStmtRecordSetSession) ExecuteStmt(context.Context, ast.StmtNode) (sqlexec.RecordSet, error) {
	return s.recordSet, nil
}

type connectionAliveCheckRecordSet struct {
	check      func()
	nextCalled bool
}

func (*connectionAliveCheckRecordSet) Fields() []*resolve.ResultField { return nil }

func (rs *connectionAliveCheckRecordSet) Next(_ context.Context, req *chunk.Chunk) error {
	req.Reset()
	rs.check()
	rs.nextCalled = true
	return nil
}

func (*connectionAliveCheckRecordSet) NewChunk(chunk.Allocator) *chunk.Chunk {
	return chunk.New(nil, 0, 0)
}

func (*connectionAliveCheckRecordSet) Close() error { return nil }

var _ sqlexec.RecordSet = &connectionAliveCheckRecordSet{}

type firstNextErrRecordSet struct{}

func (*firstNextErrRecordSet) Fields() []*resolve.ResultField {
	panic("Fields should not be called before the first successful Next")
}

func (*firstNextErrRecordSet) Next(context.Context, *chunk.Chunk) error {
	return fmt.Errorf("first next failed")
}

func (*firstNextErrRecordSet) NewChunk(chunk.Allocator) *chunk.Chunk {
	return chunk.New(nil, 0, 0)
}

func (*firstNextErrRecordSet) Close() error { return nil }

var _ sqlexec.RecordSet = &firstNextErrRecordSet{}

type failedWriteResponseWriter struct {
	delay       time.Duration
	failOnWrite int
	writes      int
}

func (w *failedWriteResponseWriter) Write(p []byte) (int, error) {
	w.writes++
	if w.writes == w.failOnWrite {
		time.Sleep(w.delay)
		return 0, mysql.ErrBadConn
	}
	return len(p), nil
}

func TestCursorExistsFlag(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	srv := CreateMockServer(t, store)
	srv.SetDomain(dom)
	defer srv.Close()

	appendUint32 := binary.LittleEndian.AppendUint32
	ctx := context.Background()
	c := CreateMockConn(t, srv).(*mockConn)
	out := new(bytes.Buffer)
	c.pkt.ResetBufWriter(out)
	c.capability |= mysql.ClientDeprecateEOF | mysql.ClientProtocol41
	tk := testkit.NewTestKitWithSession(t, store, c.Context().Session)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a int primary key)")
	tk.MustExec("insert into t values (1), (2), (3), (4), (5), (6), (7), (8)")
	tk.MustQuery("select count(*) from t").Check(testkit.Rows("8"))

	getLastStatus := func() uint16 {
		raw := out.Bytes()
		return binary.LittleEndian.Uint16(raw[len(raw)-4 : len(raw)-2])
	}

	stmt, _, _, err := c.Context().Prepare("select * from t")
	require.NoError(t, err)

	require.NoError(t, c.Dispatch(ctx, append(
		appendUint32([]byte{mysql.ComStmtExecute}, uint32(stmt.ID())),
		mysql.CursorTypeReadOnly, 0x1, 0x0, 0x0, 0x0,
	)))
	require.True(t, mysql.HasCursorExistsFlag(getLastStatus()))

	// fetch first 5
	require.NoError(t, c.Dispatch(ctx, appendUint32(appendUint32([]byte{mysql.ComStmtFetch}, uint32(stmt.ID())), 5)))
	require.True(t, mysql.HasCursorExistsFlag(getLastStatus()))

	// COM_QUERY during fetch
	require.NoError(t, c.Dispatch(ctx, append([]byte{mysql.ComQuery}, "select * from t"...)))
	require.False(t, mysql.HasCursorExistsFlag(getLastStatus()))

	// fetch last 3, the `CursorExist` flag should have been unset and the `LastRowSend` flag should have been set
	require.NoError(t, c.Dispatch(ctx, appendUint32(appendUint32([]byte{mysql.ComStmtFetch}, uint32(stmt.ID())), 5)))
	require.False(t, mysql.HasCursorExistsFlag(getLastStatus()))
	require.True(t, getLastStatus()&mysql.ServerStatusLastRowSend > 0)

	// COM_QUERY after fetch
	require.NoError(t, c.Dispatch(ctx, append([]byte{mysql.ComQuery}, "select * from t"...)))
	require.False(t, mysql.HasCursorExistsFlag(getLastStatus()))

	// try another query without response
	stmt, _, _, err = c.Context().Prepare("select * from t where a = 100")
	require.NoError(t, err)

	require.NoError(t, c.Dispatch(ctx, append(
		appendUint32([]byte{mysql.ComStmtExecute}, uint32(stmt.ID())),
		mysql.CursorTypeReadOnly, 0x1, 0x0, 0x0, 0x0,
	)))
	require.True(t, mysql.HasCursorExistsFlag(getLastStatus()))

	// fetch 5 rows, it will return no data with the `CursorExist` unset and `LastRowSend` set.
	require.NoError(t, c.Dispatch(ctx, appendUint32(appendUint32([]byte{mysql.ComStmtFetch}, uint32(stmt.ID())), 5)))
	require.False(t, mysql.HasCursorExistsFlag(getLastStatus()))
	require.True(t, getLastStatus()&mysql.ServerStatusLastRowSend > 0)

	// the following FETCH should fail, as the cursor has been automatically closed
	require.Error(t, c.Dispatch(ctx, appendUint32(appendUint32([]byte{mysql.ComStmtFetch}, uint32(stmt.ID())), 5)))
}

func TestResultSetWriteSQLRespDurationIncludesFailedRowWrite(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	srv := CreateMockServer(t, store)
	srv.SetDomain(dom)
	defer srv.Close()

	c := CreateMockConn(t, srv).(*mockConn)
	c.capability &^= mysql.ClientDeprecateEOF
	tk := testkit.NewTestKitWithSession(t, store, c.Context().Session)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int)")
	tk.MustExec("insert into t values (1)")

	const delay = 50 * time.Millisecond
	c.pkt.SetBufWriter(bufio.NewWriterSize(&failedWriteResponseWriter{
		delay:       delay,
		failOnWrite: 4,
	}, 1))
	require.Error(t, c.Dispatch(context.Background(), append([]byte{mysql.ComQuery}, "select * from t"...)))

	require.GreaterOrEqual(t, c.Context().GetSessionVars().CacheStmtExecInfo.WriteSQLRespDuration, delay)
}

func TestCursorWithParams(t *testing.T) {
	t.Run("cursor ruv2 delta reporting", func(t *testing.T) {
		goCtx := execdetails.ContextWithInitializedExecDetails(context.Background())
		ruv2Metrics := execdetails.RUV2MetricsFromContext(goCtx)
		require.NotNil(t, ruv2Metrics)
		ruDetails := goCtx.Value(clientutil.RUDetailsCtxKey).(*clientutil.RUDetails)
		ruDetails.AddRUV2(&kvrpcpb.RUV2{CoprocessorResponseBytes: 3})
		tracker := resultset.NewCursorRUV2Tracker(ruv2Metrics, ruDetails)
		require.Equal(t, int64(3), ruv2Metrics.TiKVCoprocessorResponseBytes())
		resultsetRS := resultset.New(&mockCursorTrackerRecordSet{}, nil)
		resultset.AttachCursorRUV2Tracker(resultsetRS, tracker)
		ruDetails.AddRUV2(&kvrpcpb.RUV2{CoprocessorResponseBytes: 6})
		resultset.ReportCursorRUV2Delta(resultsetRS)

		require.Equal(t, int64(9), ruv2Metrics.TiKVCoprocessorResponseBytes())

		ruDetails.AddRUV2(&kvrpcpb.RUV2{CoprocessorResponseBytes: 4})
		resultset.ReportCursorRUV2Delta(resultsetRS)
		require.Equal(t, int64(13), ruv2Metrics.TiKVCoprocessorResponseBytes())
	})

	t.Run("cursor ruv2 bypass skips tracker creation", func(t *testing.T) {
		goCtx := execdetails.ContextWithInitializedExecDetails(context.Background())
		ruv2Metrics := execdetails.RUV2MetricsFromContext(goCtx)
		require.NotNil(t, ruv2Metrics)
		ruv2Metrics.SetBypass(true)
		ruDetails := goCtx.Value(clientutil.RUDetailsCtxKey).(*clientutil.RUDetails)
		tracker := resultset.NewCursorRUV2Tracker(ruv2Metrics, ruDetails)
		require.Nil(t, tracker)
	})

	t.Run("write chunks skips column access on first next error", func(t *testing.T) {
		store, dom := testkit.CreateMockStoreAndDomain(t)
		srv := CreateMockServer(t, store)
		srv.SetDomain(dom)
		defer srv.Close()

		c := CreateMockConn(t, srv).(*mockConn)
		ctx := execdetails.ContextWithInitializedExecDetails(context.Background())
		rs := resultset.New(&firstNextErrRecordSet{}, nil)

		retryable, err := c.writeChunks(ctx, rs, false, mysql.ServerStatusAutocommit)
		require.True(t, retryable)
		require.ErrorContains(t, err, "first next failed")
	})

	store, dom := testkit.CreateMockStoreAndDomain(t)
	srv := CreateMockServer(t, store)
	srv.SetDomain(dom)
	defer srv.Close()

	appendUint32 := binary.LittleEndian.AppendUint32
	ctx := context.Background()
	c := CreateMockConn(t, srv).(*mockConn)

	tk := testkit.NewTestKitWithSession(t, store, c.Context().Session)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(id_1 int, id_2 int)")
	tk.MustExec("insert into t values (1, 1), (1, 2)")

	stmt1, _, _, err := c.Context().Prepare("select * from t where id_1 = ? and id_2 = ?")
	require.NoError(t, err)
	stmt2, _, _, err := c.Context().Prepare("select * from t where id_1 = ?")
	require.NoError(t, err)

	// `execute stmt1 using 1,2` with cursor
	require.NoError(t, c.Dispatch(ctx, append(
		appendUint32([]byte{mysql.ComStmtExecute}, uint32(stmt1.ID())),
		mysql.CursorTypeReadOnly, 0x1, 0x0, 0x0, 0x0,
		0x0, 0x1, 0x3, 0x0, 0x3, 0x0,
		0x1, 0x0, 0x0, 0x0, 0x2, 0x0, 0x0, 0x0,
	)))
	rows := c.Context().stmts[stmt1.ID()].GetResultSet().GetRowIterator()
	require.Equal(t, int64(1), rows.Current(context.Background()).GetInt64(0))
	require.Equal(t, int64(2), rows.Current(context.Background()).GetInt64(1))
	rows.Next(context.Background())
	require.Equal(t, rows.End(), rows.Current(context.Background()))

	// `execute stmt2 using 1` with cursor
	require.NoError(t, c.Dispatch(ctx, append(
		appendUint32([]byte{mysql.ComStmtExecute}, uint32(stmt2.ID())),
		mysql.CursorTypeReadOnly, 0x1, 0x0, 0x0, 0x0,
		0x0, 0x1, 0x3, 0x0,
		0x1, 0x0, 0x0, 0x0,
	)))
	rows = c.Context().stmts[stmt2.ID()].GetResultSet().GetRowIterator()
	require.Equal(t, int64(1), rows.Current(context.Background()).GetInt64(0))
	require.Equal(t, int64(1), rows.Current(context.Background()).GetInt64(1))
	require.Equal(t, int64(1), rows.Next(context.Background()).GetInt64(0))
	require.Equal(t, int64(2), rows.Current(context.Background()).GetInt64(1))
	rows.Next(context.Background())
	require.Equal(t, rows.End(), rows.Current(context.Background()))

	// fetch stmt2 with fetch size 256
	require.NoError(t, c.Dispatch(ctx, append(
		appendUint32([]byte{mysql.ComStmtFetch}, uint32(stmt2.ID())),
		0x0, 0x1, 0x0, 0x0,
	)))

	// fetch stmt1 with fetch size 256, as it has more params, if we fetch the result at the first execute command, it
	// will panic because the params have been overwritten and is not long enough.
	require.NoError(t, c.Dispatch(ctx, append(
		appendUint32([]byte{mysql.ComStmtFetch}, uint32(stmt1.ID())),
		0x0, 0x1, 0x0, 0x0,
	)))
}

func TestCursorDetachMemTracker(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	srv := CreateMockServer(t, store)
	srv.SetDomain(dom)
	defer srv.Close()

	appendUint32 := binary.LittleEndian.AppendUint32
	ctx := context.Background()
	c := CreateMockConn(t, srv).(*mockConn)

	tk := testkit.NewTestKitWithSession(t, store, c.Context().Session)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(id_1 int, id_2 int)")
	tk.MustExec("insert into t values (1, 1), (1, 2)")
	tk.MustExec("set global tidb_mem_oom_action = 'CANCEL'")
	defer tk.MustExec("set global tidb_mem_oom_action= DEFAULT")
	// TODO: find whether it's expected to have one child at the beginning
	require.Len(t, tk.Session().GetSessionVars().MemTracker.GetChildrenForTest(), 1)

	// execute a normal statement, it'll success
	stmt, _, _, err := c.Context().Prepare("select count(id_2) from t")
	require.NoError(t, err)

	require.NoError(t, c.Dispatch(ctx, append(
		appendUint32([]byte{mysql.ComStmtExecute}, uint32(stmt.ID())),
		mysql.CursorTypeReadOnly, 0x1, 0x0, 0x0, 0x0,
	)))
	maxConsumed := tk.Session().GetSessionVars().MemTracker.MaxConsumed()

	// testkit also uses `PREPARE` related calls to run statement with arguments.
	// format the SQL to avoid the interference from testkit.
	tk.MustExec(fmt.Sprintf("set tidb_mem_quota_query=%d", maxConsumed/2))
	// there is one memTracker for the resultSet spill-disk
	require.Len(t, tk.Session().GetSessionVars().MemTracker.GetChildrenForTest(), 1)

	// This query should exceed the memory limitation during `openExecutor`
	require.Error(t, c.Dispatch(ctx, append(
		appendUint32([]byte{mysql.ComStmtExecute}, uint32(stmt.ID())),
		mysql.CursorTypeReadOnly, 0x1, 0x0, 0x0, 0x0,
	)))
	require.Len(t, tk.Session().GetSessionVars().MemTracker.GetChildrenForTest(), 0)

	// The next query should succeed
	tk.MustExec(fmt.Sprintf("set tidb_mem_quota_query=%d", maxConsumed+1))
	require.Len(t, tk.Session().GetSessionVars().MemTracker.GetChildrenForTest(), 0)
	// This query should succeed
	require.NoError(t, c.Dispatch(ctx, append(
		appendUint32([]byte{mysql.ComStmtExecute}, uint32(stmt.ID())),
		mysql.CursorTypeReadOnly, 0x1, 0x0, 0x0, 0x0,
	)))
	// there is one memTracker for the resultSet spill-disk
	require.Len(t, tk.Session().GetSessionVars().MemTracker.GetChildrenForTest(), 1)
}

func TestMemoryTrackForPrepareBinaryProtocol(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	srv := CreateMockServer(t, store)
	srv.SetDomain(dom)
	defer srv.Close()

	c := CreateMockConn(t, srv).(*mockConn)

	tk := testkit.NewTestKitWithSession(t, store, c.Context().Session)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(id_2 int)")
	for i := 0; i <= 10; i++ {
		stmt, _, _, err := c.Context().Prepare("select count(id_2) from t")
		require.NoError(t, err)
		require.NoError(t, stmt.Close())
	}
	require.Len(t, tk.Session().GetSessionVars().MemTracker.GetChildrenForTest(), 0)
}

func TestShouldInstallConnectionAlive(t *testing.T) {
	tests := []struct {
		name       string
		stmt       ast.StmtNode
		autocommit bool
		inTxn      bool
		expected   bool
	}{
		{name: "autocommit DML", stmt: &ast.UpdateStmt{}, autocommit: true, expected: true},
		{name: "explicit transaction DML", stmt: &ast.UpdateStmt{}, autocommit: true, inTxn: true, expected: true},
		{name: "autocommit select", stmt: &ast.SelectStmt{}, autocommit: true, expected: true},
		{name: "explicit transaction select", stmt: &ast.SelectStmt{}, autocommit: true, inTxn: true, expected: true},
		{name: "autocommit do", stmt: &ast.DoStmt{}, autocommit: true, expected: true},
		{name: "explicit transaction do", stmt: &ast.DoStmt{}, autocommit: true, inTxn: true, expected: true},
		{name: "autocommit off do", stmt: &ast.DoStmt{}, expected: true},
		{name: "set", stmt: &ast.SetStmt{}, autocommit: true, expected: true},
		{name: "begin", stmt: &ast.BeginStmt{}, autocommit: true, expected: true},
		{name: "explicit transaction DDL", stmt: &ast.CreateTableStmt{}, autocommit: true, inTxn: true, expected: false},
		{name: "autocommit off DDL", stmt: &ast.CreateTableStmt{}, expected: false},
		{name: "analyze", stmt: &ast.AnalyzeTableStmt{}, autocommit: true, expected: false},
		{name: "load data", stmt: &ast.LoadDataStmt{}, autocommit: true, expected: false},
		{name: "import into", stmt: &ast.ImportIntoStmt{}, autocommit: true, expected: false},
		{name: "backup", stmt: &ast.BRIEStmt{Kind: ast.BRIEKindBackup}, autocommit: true, expected: false},
		{name: "restore", stmt: &ast.BRIEStmt{Kind: ast.BRIEKindRestore}, autocommit: true, expected: false},
		{name: "show BR job", stmt: &ast.BRIEStmt{Kind: ast.BRIEKindShowJob}, autocommit: true, expected: true},
		{name: "commit", stmt: &ast.CommitStmt{}, autocommit: true, inTxn: true, expected: false},
		{name: "rollback", stmt: &ast.RollbackStmt{}, autocommit: true, inTxn: true, expected: false},
		{name: "trace select", stmt: &ast.TraceStmt{Stmt: &ast.SelectStmt{}}, autocommit: true, expected: true},
		{name: "trace analyze", stmt: &ast.TraceStmt{Stmt: &ast.AnalyzeTableStmt{}}, autocommit: true, expected: false},
		{name: "trace load data", stmt: &ast.TraceStmt{Stmt: &ast.LoadDataStmt{}}, autocommit: true, expected: false},
		{name: "trace commit", stmt: &ast.TraceStmt{Stmt: &ast.CommitStmt{}}, autocommit: true, inTxn: true, expected: false},
		{name: "trace rollback", stmt: &ast.TraceStmt{Stmt: &ast.RollbackStmt{}}, autocommit: true, inTxn: true, expected: false},
		{name: "explain DDL", stmt: &ast.ExplainStmt{Stmt: &ast.AlterTableStmt{}}, autocommit: true, expected: true},
		{name: "explain import into", stmt: &ast.ExplainStmt{Stmt: &ast.ImportIntoStmt{}}, autocommit: true, expected: true},
		{name: "explain analyze select", stmt: &ast.ExplainStmt{Stmt: &ast.SelectStmt{}, Analyze: true}, autocommit: true, expected: true},
		{name: "explain analyze DDL", stmt: &ast.ExplainStmt{Stmt: &ast.AlterTableStmt{}, Analyze: true}, autocommit: true, expected: false},
		{name: "explain analyze import into", stmt: &ast.ExplainStmt{Stmt: &ast.ImportIntoStmt{}, Analyze: true}, autocommit: true, expected: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sessVars := variable.NewSessionVars(nil)
			sessVars.SetStatusFlag(mysql.ServerStatusAutocommit, tt.autocommit)
			sessVars.SetInTxn(tt.inTxn)
			require.Equal(t, tt.expected, shouldInstallConnectionAlive(tt.stmt, sessVars))
		})
	}

	t.Run("late cleanup preserves the next probe", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		cc := &clientConn{}
		cc.SetCtx(&TiDBContext{Session: tk.Session()})
		probe := &tk.Session().GetSessionVars().SQLKiller.IsConnectionAlive
		first := cc.setSQLKillerConnectionAlive()
		second := cc.setSQLKillerConnectionAlive()
		current := probe.Load()
		require.NotNil(t, current)
		first()
		first()
		require.Same(t, current, probe.Load())
		second()
		second()
		require.Nil(t, probe.Load())
	})

	t.Run("denylisted lazy result set", func(t *testing.T) {
		store, dom := testkit.CreateMockStoreAndDomain(t)
		srv := CreateMockServer(t, store)
		srv.SetDomain(dom)
		defer srv.Close()

		conn := CreateMockConn(t, srv).(*mockConn)
		defer conn.Close()
		sessVars := conn.Context().GetSessionVars()
		rs := &connectionAliveCheckRecordSet{
			check: func() {
				require.Nil(t, sessVars.SQLKiller.IsConnectionAlive.Load())
			},
		}
		conn.Context().Session = &executeStmtRecordSetSession{
			Session:   conn.Context().Session,
			recordSet: rs,
		}

		_, err := conn.clientConn.handleStmt(
			context.Background(),
			&ast.BRIEStmt{Kind: ast.BRIEKindBackup},
			nil,
			true,
		)
		require.NoError(t, err)
		require.True(t, rs.nextCalled)
	})
}

func getExpectOutput(t *testing.T, originalConn *mockConn, writeFn func(conn *clientConn)) []byte {
	buf := bytes.NewBuffer([]byte{})
	conn := &clientConn{
		alloc:      arena.NewAllocator(1024),
		capability: originalConn.capability,
		pkt:        packetio.NewForTest(bufio.NewWriter(buf)),
	}
	conn.pkt.SetSequence(originalConn.pkt.Sequence())
	conn.SetCtx(originalConn.getCtx())
	writeFn(conn)
	require.NoError(t, conn.flush(context.Background()))

	return buf.Bytes()
}

func expectedLonglongFetchResult(t *testing.T, c *mockConn, i int64) []byte {
	return getExpectOutput(t, c, func(conn *clientConn) {
		var err error

		cols := []*column.Info{{
			Name:  "id",
			Table: "t",
			Type:  mysql.TypeLonglong,
		}}

		chk := chunk.NewChunkWithCapacity([]*types.FieldType{types.NewFieldType(mysql.TypeLonglong)}, 1)
		chk.AppendInt64(0, i)

		data := make([]byte, 4)
		data, err = column.DumpBinaryRow(data, cols, chk.GetRow(0), conn.rsEncoder)
		require.NoError(t, err)
		require.NoError(t, conn.writePacket(data))
		require.NoError(t, conn.writeEOF(context.Background(), mysql.ServerStatusCursorExists|mysql.ServerStatusAutocommit))
	})
}

func TestCursorFetchExecuteWithOpenCursor(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	srv := CreateMockServer(t, store)
	srv.SetDomain(dom)
	defer srv.Close()

	appendUint32 := binary.LittleEndian.AppendUint32
	ctx := context.Background()
	c := CreateMockConn(t, srv).(*mockConn)
	c.capability = mysql.ClientProtocol41

	stmt, _, _, err := c.Context().Prepare("select * from (select 1 as id union all select 2 as id union all select 3 as id) t order by id")
	require.NoError(t, err)

	// execute the statement
	require.NoError(t, c.Dispatch(ctx, append(
		appendUint32([]byte{mysql.ComStmtExecute}, uint32(stmt.ID())),
		mysql.CursorTypeReadOnly, 0x1, 0x0, 0x0, 0x0,
	)))

	out := c.GetOutput()
	// fetch one row
	expected := expectedLonglongFetchResult(t, c, 1)
	require.NoError(t, c.Dispatch(ctx, appendUint32(appendUint32([]byte{mysql.ComStmtFetch}, uint32(stmt.ID())), 1)))
	require.NoError(t, c.flush(context.Background()))
	require.Equal(t, expected, out.Bytes())

	out = c.GetOutput()
	// fetch the next row
	expected = expectedLonglongFetchResult(t, c, 2)
	require.NoError(t, c.Dispatch(ctx, appendUint32(appendUint32([]byte{mysql.ComStmtFetch}, uint32(stmt.ID())), 1)))
	require.NoError(t, c.flush(context.Background()))
	require.Equal(t, expected, out.Bytes())

	// re-execute the statement
	require.NoError(t, c.Dispatch(ctx, append(
		appendUint32([]byte{mysql.ComStmtExecute}, uint32(stmt.ID())),
		mysql.CursorTypeReadOnly, 0x1, 0x0, 0x0, 0x0,
	)))
	out = c.GetOutput()
	// the first row should be 1 again
	expected = expectedLonglongFetchResult(t, c, 1)
	require.NoError(t, c.Dispatch(ctx, appendUint32(appendUint32([]byte{mysql.ComStmtFetch}, uint32(stmt.ID())), 1)))
	require.NoError(t, c.flush(context.Background()))
	require.Equal(t, expected, out.Bytes())

	// Re-executing without a cursor must release the previous cursor too.
	require.NoError(t, c.Dispatch(ctx, append(
		appendUint32([]byte{mysql.ComStmtExecute}, uint32(stmt.ID())),
		0x0, 0x1, 0x0, 0x0, 0x0,
	)))
	require.False(t, stmt.GetCursorActive())
	require.Nil(t, stmt.GetResultSet())
	require.Nil(t, stmt.GetRowContainer())
	require.Error(t, c.Dispatch(ctx, appendUint32(appendUint32([]byte{mysql.ComStmtFetch}, uint32(stmt.ID())), 1)))
}

func TestCursorFetchReset(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	srv := CreateMockServer(t, store)
	srv.SetDomain(dom)
	defer srv.Close()

	appendUint32 := binary.LittleEndian.AppendUint32
	ctx := context.Background()
	c := CreateMockConn(t, srv).(*mockConn)
	c.capability = mysql.ClientProtocol41

	tk := testkit.NewTestKitWithSession(t, store, c.Context().Session)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(id_1 BIGINT, id_2 BIGINT)")
	tk.MustExec("insert into t values (1, 1), (1, 2)")

	stmt, _, _, err := c.Context().Prepare("select id_1 from t where id_1 = ?")
	require.NoError(t, err)

	// execute the statement with id_1 = 1
	require.NoError(t, c.Dispatch(ctx, append(
		appendUint32([]byte{mysql.ComStmtExecute}, uint32(stmt.ID())),
		mysql.CursorTypeReadOnly, 0x1, 0x0, 0x0, 0x0,
		0x0, 0x1, 0x3, 0x0,
		0x1, 0x0, 0x0, 0x0,
	)))

	out := c.GetOutput()
	// fetch one row
	expected := expectedLonglongFetchResult(t, c, 1)
	require.NoError(t, c.Dispatch(ctx, appendUint32(appendUint32([]byte{mysql.ComStmtFetch}, uint32(stmt.ID())), 1)))
	require.NoError(t, c.flush(context.Background()))
	require.Equal(t, expected, out.Bytes())
	// reset the statement
	require.NoError(t, c.Dispatch(ctx, appendUint32(
		[]byte{mysql.ComStmtReset}, uint32(stmt.ID()),
	)))
	// the following fetch will fail
	require.Error(t, c.Dispatch(ctx, appendUint32(appendUint32([]byte{mysql.ComStmtFetch}, uint32(stmt.ID())), 1)))

	t.Run("lazy metadata failures release the detached cursor", func(t *testing.T) {
		c.ctx.GetSessionVars().EnableLazyCursorFetch = true
		for _, tc := range []struct {
			name       string
			bufferSize int
		}{
			{name: "column count", bufferSize: 1},
			{name: "EOF", bufferSize: 5},
			{name: "flush", bufferSize: 4096},
		} {
			t.Run(tc.name, func(t *testing.T) {
				writer := &failedWriteResponseWriter{failOnWrite: 1}
				c.pkt.SetBufWriter(bufio.NewWriterSize(writer, tc.bufferSize))
				detached := &detachableCursorRecordSet{}
				source := resultset.New(&detachableCursorRecordSet{detached: detached}, nil)
				defer source.Close()
				cursorStmt := &TiDBStatement{}
				_, err := c.executeWithCursor(ctx, cursorStmt, source)
				require.Error(t, err)
				require.Equal(t, 1, detached.closeCount)
				require.Nil(t, cursorStmt.GetResultSet())
				require.False(t, cursorStmt.GetCursorActive())
				require.NoError(t, cursorStmt.Reset())
				require.Equal(t, 1, detached.closeCount)
			})
		}
	})

	t.Run("detach errors do not fall back to eager execution", func(t *testing.T) {
		c.ctx.GetSessionVars().EnableLazyCursorFetch = true
		c.pkt.ResetBufWriter(new(bytes.Buffer))
		for _, detached := range []bool{false, true} {
			detachErr := errors.New("cannot detach cursor")
			source := resultset.New(&detachableCursorRecordSet{detachErr: detachErr, detachOnError: detached}, nil)
			defer source.Close()
			cursorStmt := &TiDBStatement{}
			gotDetached, err := c.executeWithCursor(ctx, cursorStmt, source)
			require.ErrorIs(t, err, detachErr)
			require.Equal(t, detached, gotDetached)
			require.Nil(t, cursorStmt.GetRowContainer())
			require.Nil(t, cursorStmt.GetResultSet())
			require.False(t, cursorStmt.GetCursorActive())
		}
	})

	t.Run("lazy cursor column charset", func(t *testing.T) {
		c.ctx.GetSessionVars().EnableLazyCursorFetch = true
		tk.MustExec("set character_set_results = gbk")
		defer tk.MustExec("set character_set_results = utf8mb4")
		stmt, _, _, err := c.Context().Prepare("select id_1 as 测试 from t")
		require.NoError(t, err)
		defer stmt.Close()
		// The preceding command has already released its encoder.
		c.initResultEncoder(ctx)
		c.releaseResultEncoder()
		var buf bytes.Buffer
		c.pkt.ResetBufWriter(&buf)
		require.NoError(t, c.Dispatch(ctx, append(
			appendUint32([]byte{mysql.ComStmtExecute}, uint32(stmt.ID())),
			mysql.CursorTypeReadOnly, 1, 0, 0, 0,
		)))
		require.Nil(t, stmt.GetRowContainer(), "cursor should be lazy")
		require.True(t, bytes.Contains(buf.Bytes(), []byte{178, 226, 202, 212}), "expected GBK column alias, got %x", buf.Bytes())
	})

	t.Run("successful lazy cursor stays open until release", func(t *testing.T) {
		c.ctx.GetSessionVars().EnableLazyCursorFetch = true
		c.pkt.ResetBufWriter(new(bytes.Buffer))
		detached := &detachableCursorRecordSet{}
		source := resultset.New(&detachableCursorRecordSet{detached: detached}, nil)
		defer source.Close()
		cursorStmt := &TiDBStatement{boundParams: [][]byte{[]byte("long data")}}
		gotDetached, err := c.executeWithCursor(ctx, cursorStmt, source)
		require.NoError(t, err)
		require.True(t, gotDetached)
		require.True(t, cursorStmt.GetCursorActive())
		require.Zero(t, detached.closeCount)
		require.NoError(t, cursorStmt.CloseCursor())
		require.Equal(t, [][]byte{[]byte("long data")}, cursorStmt.BoundParams())
		require.NoError(t, cursorStmt.CloseCursor())
		require.NoError(t, cursorStmt.Reset())
		require.Nil(t, cursorStmt.BoundParams()[0])
		require.Equal(t, 1, detached.closeCount)
		require.Nil(t, cursorStmt.GetResultSet())
		require.False(t, cursorStmt.GetCursorActive())
	})

	t.Run("eager metadata failures release the row container", func(t *testing.T) {
		c.ctx.GetSessionVars().EnableLazyCursorFetch = false
		for _, bufferSize := range []int{1, 5, 4096} {
			writer := &failedWriteResponseWriter{failOnWrite: 1}
			c.pkt.SetBufWriter(bufio.NewWriterSize(writer, bufferSize))
			source := resultset.New(&mockCursorTrackerRecordSet{}, nil)
			defer source.Close()
			cursorStmt := &TiDBStatement{}
			_, err := c.executeWithCursor(ctx, cursorStmt, source)
			require.Error(t, err)
			require.Nil(t, cursorStmt.GetRowContainer())
			require.Nil(t, cursorStmt.GetResultSet())
			require.False(t, cursorStmt.GetCursorActive())
			require.NoError(t, cursorStmt.CloseCursor())
		}
	})
}

func dispatchSendLongData(c *mockConn, stmtID int, paramIndex uint16, parameter []byte) error {
	appendUint16 := binary.LittleEndian.AppendUint16
	appendUint32 := binary.LittleEndian.AppendUint32

	return c.Dispatch(context.Background(),
		append(
			appendUint16(
				appendUint32([]byte{mysql.ComStmtSendLongData}, uint32(stmtID)),
				paramIndex), // the index of parameter
			parameter..., // the parameter
		),
	)
}

func TestStmtSendLongDataMaxAllowedPacket(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	srv := CreateMockServer(t, store)
	srv.SetDomain(dom)
	defer srv.Close()

	c := CreateMockConn(t, srv).(*mockConn)
	c.capability = mysql.ClientProtocol41

	tk := testkit.NewTestKitWithSession(t, store, c.Context().Session)
	tk.MustExec("use test")

	stmt, _, _, err := c.Context().Prepare("select ?, ?")
	require.NoError(t, err)

	c.Context().GetSessionVars().MaxAllowedPacket = 1024
	require.NoError(t, dispatchSendLongData(c, stmt.ID(), 0, bytes.Repeat([]byte{'a'}, 1024)))
	require.NoError(t, dispatchSendLongData(c, stmt.ID(), 1, bytes.Repeat([]byte{'b'}, 1024)))
	require.NoError(t, stmt.CheckLongDataSize())

	err = dispatchSendLongData(c, stmt.ID(), 0, []byte{'c'})
	require.NoError(t, err)
	require.Len(t, stmt.BoundParams()[0], 1024)
	require.Len(t, stmt.BoundParams()[1], 1024)

	err = c.Dispatch(context.Background(), append(
		binary.LittleEndian.AppendUint32([]byte{mysql.ComStmtExecute}, uint32(stmt.ID())),
		0x0, 0x1, 0x0, 0x0, 0x0,
		0x0, 0x0,
	))
	require.ErrorIs(t, err, servererr.ErrNetPacketTooLarge)
	require.Nil(t, stmt.BoundParams()[0])
	require.Nil(t, stmt.BoundParams()[1])
	require.NoError(t, stmt.CheckLongDataSize())
}

func TestStmtSendLongDataMemQuotaQuery(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	srv := CreateMockServer(t, store)
	srv.SetDomain(dom)
	defer srv.Close()

	c := CreateMockConn(t, srv).(*mockConn)
	c.capability = mysql.ClientProtocol41

	tk := testkit.NewTestKitWithSession(t, store, c.Context().Session)
	tk.MustExec("use test")

	stmt, _, _, err := c.Context().Prepare("select ?")
	require.NoError(t, err)

	vars := c.Context().GetSessionVars()
	vars.MaxAllowedPacket = 64 << 20
	require.NoError(t, vars.SetSystemVar("tidb_mem_quota_query", "1024"))
	require.Equal(t, int64(1024), vars.MemQuotaQuery)
	require.Equal(t, int64(1024), vars.MemTracker.GetBytesLimit())

	base := vars.MemTracker.BytesConsumed()
	require.NoError(t, dispatchSendLongData(c, stmt.ID(), 0, bytes.Repeat([]byte{'a'}, 600)))
	require.Equal(t, base+600, vars.MemTracker.BytesConsumed())
	require.Equal(t, int64(1024), vars.MemTracker.GetBytesLimit())
	require.NoError(t, stmt.CheckLongDataSize())

	// Further long-data that would reach/exceed tidb_mem_quota_query is refused.
	require.NoError(t, dispatchSendLongData(c, stmt.ID(), 0, bytes.Repeat([]byte{'b'}, 500)))
	require.Equal(t, int64(1024), vars.MemTracker.GetBytesLimit())
	require.Len(t, stmt.BoundParams()[0], 600)
	require.Equal(t, base+600, vars.MemTracker.BytesConsumed())

	err = c.Dispatch(context.Background(), append(
		binary.LittleEndian.AppendUint32([]byte{mysql.ComStmtExecute}, uint32(stmt.ID())),
		0x0, 0x1, 0x0, 0x0, 0x0,
		0x0, 0x0,
	))
	require.Error(t, err)
	require.True(t, exeerrors.ErrMemoryExceedForQuery.Equal(err) ||
		exeerrors.ErrMemoryExceedForQuery.Equal(errors.Cause(err)))
	require.Equal(t, base, vars.MemTracker.BytesConsumed())

	// After release, the session can accept long-data again within the quota.
	require.NoError(t, dispatchSendLongData(c, stmt.ID(), 0, bytes.Repeat([]byte{'c'}, 1023)))
	require.Len(t, stmt.BoundParams()[0], 1023)
	require.Equal(t, base+1023, vars.MemTracker.BytesConsumed())
	require.NoError(t, stmt.Close())
	require.Equal(t, base, vars.MemTracker.BytesConsumed())
}

func TestCursorFetchSendLongData(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	srv := CreateMockServer(t, store)
	srv.SetDomain(dom)
	defer srv.Close()

	appendUint32 := binary.LittleEndian.AppendUint32
	appendUint64 := binary.LittleEndian.AppendUint64

	ctx := context.Background()
	c := CreateMockConn(t, srv).(*mockConn)
	c.capability = mysql.ClientProtocol41

	tk := testkit.NewTestKitWithSession(t, store, c.Context().Session)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(id_1 BIGINT, id_2 BIGINT)")
	tk.MustExec("insert into t values (1, 1), (1, 2)")

	// as the `ComStmtSendLongData` only sends bytes parameters, use `SUBSTR(HEX(?), 1, 2)` to convert a little endian 1 to
	// a string "1"
	stmt, _, _, err := c.Context().Prepare("select id_1 from t where id_1 = cast(SUBSTR(HEX(?), 1, 2) as UNSIGNED)")
	require.NoError(t, err)

	// send a parameter to the server
	require.NoError(t, dispatchSendLongData(c, stmt.ID(), 0, appendUint64([]byte{}, 1)))

	// execute the statement without argument
	require.NoError(t, c.Dispatch(ctx, append(
		appendUint32([]byte{mysql.ComStmtExecute}, uint32(stmt.ID())),
		mysql.CursorTypeReadOnly, 0x1, 0x0, 0x0, 0x0,
		0x0, 0x0,
	)))

	out := c.GetOutput()
	// fetch one row
	expected := expectedLonglongFetchResult(t, c, 1)
	require.NoError(t, c.Dispatch(ctx, appendUint32(appendUint32([]byte{mysql.ComStmtFetch}, uint32(stmt.ID())), 1)))
	require.NoError(t, c.flush(context.Background()))
	require.Equal(t, expected, out.Bytes())
}

func TestCursorFetchSendLongDataReset(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	srv := CreateMockServer(t, store)
	srv.SetDomain(dom)
	defer srv.Close()

	appendUint32 := binary.LittleEndian.AppendUint32
	appendUint64 := binary.LittleEndian.AppendUint64
	ctx := context.Background()
	c := CreateMockConn(t, srv).(*mockConn)
	c.capability = mysql.ClientProtocol41

	tk := testkit.NewTestKitWithSession(t, store, c.Context().Session)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(id_1 BIGINT, id_2 BIGINT)")
	tk.MustExec("insert into t values (1, 1), (1, 1), (2, 2), (2, 2)")

	// as the `ComStmtSendLongData` only sends bytes parameters, use `SUBSTR(HEX(?), 1, 2)` to convert a little endian 2 to
	// a string "2"
	stmt, _, _, err := c.Context().Prepare("select id_1 from t where id_1 = cast(SUBSTR(HEX(?), 1, 2) as UNSIGNED)")
	require.NoError(t, err)

	// send a parameter to the server
	require.NoError(t, dispatchSendLongData(c, stmt.ID(), 0, appendUint64([]byte{}, 1)))
	// reset the statement
	require.NoError(t, c.Dispatch(ctx, appendUint32(
		[]byte{mysql.ComStmtReset}, uint32(stmt.ID())),
	))
	// execute directly will fail
	require.Error(t, c.Dispatch(ctx, append(
		appendUint32([]byte{mysql.ComStmtExecute}, uint32(stmt.ID())),
		mysql.CursorTypeReadOnly, 0x1, 0x0, 0x0, 0x0,
		0x0, 0x0,
	)))

	// send a parameter to the server
	require.NoError(t, dispatchSendLongData(c, stmt.ID(), 0, appendUint64([]byte{}, 2)))
	require.NoError(t, c.Dispatch(ctx, append(
		appendUint32([]byte{mysql.ComStmtExecute}, uint32(stmt.ID())),
		mysql.CursorTypeReadOnly, 0x1, 0x0, 0x0, 0x0,
		0x0, 0x0,
	)))

	out := c.GetOutput()
	// fetch one row, it will get "2" because the argument is 2 now.
	expected := expectedLonglongFetchResult(t, c, 2)
	require.NoError(t, c.Dispatch(ctx, appendUint32(appendUint32([]byte{mysql.ComStmtFetch}, uint32(stmt.ID())), 1)))
	require.NoError(t, c.flush(context.Background()))
	require.Equal(t, expected, out.Bytes())
}

func TestLazyCursorFoundRows(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	srv := CreateMockServer(t, store)
	srv.SetDomain(dom)
	defer srv.Close()

	appendUint32 := binary.LittleEndian.AppendUint32
	ctx := context.Background()

	newConn := func(t *testing.T) (*mockConn, *testkit.TestKit) {
		c := CreateMockConn(t, srv).(*mockConn)
		c.pkt.ResetBufWriter(new(bytes.Buffer))
		c.capability |= mysql.ClientDeprecateEOF | mysql.ClientProtocol41
		tk := testkit.NewTestKitWithSession(t, store, c.Context().Session)
		tk.MustExec("use test")
		return c, tk
	}

	_, setupTK := newConn(t)
	setupTK.MustExec("drop table if exists t_lazy_found_rows")
	setupTK.MustExec("create table t_lazy_found_rows(id int primary key, v int)")
	setupTK.MustExec("insert into t_lazy_found_rows values (1, 10), (2, 20), (3, 30)")

	execCursor := func(t *testing.T, c *mockConn, stmtID int, cursorFlag byte) {
		require.NoError(t, c.Dispatch(ctx, append(
			appendUint32([]byte{mysql.ComStmtExecute}, uint32(stmtID)),
			cursorFlag, 0x1, 0x0, 0x0, 0x0,
		)))
	}
	fetchCursor := func(t *testing.T, c *mockConn, stmtID int, fetchSize uint32) {
		require.NoError(t, c.Dispatch(ctx, appendUint32(appendUint32([]byte{mysql.ComStmtFetch}, uint32(stmtID)), fetchSize)))
	}

	t.Run("lazy cursor updates FOUND_ROWS after final fetch", func(t *testing.T) {
		for _, fetchSize := range []uint32{1, 2, 3, 10} {
			c, tk := newConn(t)
			tk.MustExec("set session tidb_enable_lazy_cursor_fetch = ON")
			tk.MustQuery("select 1").Check(testkit.Rows("1"))
			tk.MustQuery("select found_rows()").Check(testkit.Rows("1"))

			stmt, _, _, err := c.Context().Prepare("select id from t_lazy_found_rows order by id")
			require.NoError(t, err)
			execCursor(t, c, stmt.ID(), mysql.CursorTypeReadOnly)
			require.True(t, stmt.GetCursorActive())
			require.Nil(t, stmt.GetRowContainer(), "expected lazy cursor path")

			for stmt.GetCursorActive() {
				fetchCursor(t, c, stmt.ID(), fetchSize)
			}

			tk.MustQuery("select found_rows()").Check(testkit.Rows("3"))
		}
	})

	t.Run("lazy cursor FOUND_ROWS predicate matches immediate execution", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			lazy       string
			cursorFlag byte
		}{
			{name: "lazy cursor", lazy: "ON", cursorFlag: mysql.CursorTypeReadOnly},
			{name: "eager cursor", lazy: "OFF", cursorFlag: mysql.CursorTypeReadOnly},
			{name: "immediate read", lazy: "ON", cursorFlag: 0},
		} {
			t.Run(tc.name, func(t *testing.T) {
				c, tk := newConn(t)
				tk.MustExec("set session tidb_enable_lazy_cursor_fetch = " + tc.lazy)
				tk.MustQuery("select 1").Check(testkit.Rows("1"))

				stmt, _, _, err := c.Context().Prepare("select id from t_lazy_found_rows order by id")
				require.NoError(t, err)
				execCursor(t, c, stmt.ID(), tc.cursorFlag)
				if tc.cursorFlag == mysql.CursorTypeReadOnly {
					if tc.lazy == "ON" {
						require.Nil(t, stmt.GetRowContainer())
					} else {
						require.NotNil(t, stmt.GetRowContainer())
					}
					for stmt.GetCursorActive() {
						fetchCursor(t, c, stmt.ID(), 1)
					}
				}

				tk.MustQuery("select id from t_lazy_found_rows where id + found_rows() > 4 order by id").
					Check(testkit.Rows("2", "3"))
			})
		}
	})

	t.Run("zero rows lazy cursor sets FOUND_ROWS to 0", func(t *testing.T) {
		c, tk := newConn(t)
		tk.MustExec("set session tidb_enable_lazy_cursor_fetch = ON")
		tk.MustQuery("select 1").Check(testkit.Rows("1"))

		stmt, _, _, err := c.Context().Prepare("select id from t_lazy_found_rows where id > 10 order by id")
		require.NoError(t, err)
		execCursor(t, c, stmt.ID(), mysql.CursorTypeReadOnly)
		require.Nil(t, stmt.GetRowContainer())

		fetchCursor(t, c, stmt.ID(), 1)
		require.False(t, stmt.GetCursorActive())
		tk.MustQuery("select found_rows()").Check(testkit.Rows("0"))
	})

	t.Run("early reset leaves previous FOUND_ROWS unchanged", func(t *testing.T) {
		c, tk := newConn(t)
		tk.MustExec("set session tidb_enable_lazy_cursor_fetch = ON")
		tk.MustQuery("select 1").Check(testkit.Rows("1"))

		stmt, _, _, err := c.Context().Prepare("select id from t_lazy_found_rows order by id")
		require.NoError(t, err)
		execCursor(t, c, stmt.ID(), mysql.CursorTypeReadOnly)
		require.Nil(t, stmt.GetRowContainer())

		fetchCursor(t, c, stmt.ID(), 1)
		require.True(t, stmt.GetCursorActive())
		require.NoError(t, c.Dispatch(ctx, appendUint32([]byte{mysql.ComStmtReset}, uint32(stmt.ID()))))
		require.False(t, stmt.GetCursorActive())

		tk.MustQuery("select found_rows()").Check(testkit.Rows("1"))
	})

	t.Run("interleaved EXPLAIN does not suppress cursor FOUND_ROWS update", func(t *testing.T) {
		c, tk := newConn(t)
		tk.MustExec("set session tidb_enable_lazy_cursor_fetch = ON")
		tk.MustQuery("select 1").Check(testkit.Rows("1"))

		stmt, _, _, err := c.Context().Prepare("select id from t_lazy_found_rows order by id")
		require.NoError(t, err)
		execCursor(t, c, stmt.ID(), mysql.CursorTypeReadOnly)
		require.Nil(t, stmt.GetRowContainer())

		fetchCursor(t, c, stmt.ID(), 1)
		require.True(t, stmt.GetCursorActive())
		// EXPLAIN sets StmtCtx.PreserveFoundRows = true on the session's current StmtCtx,
		// which must not affect the already-opened lazy cursor.
		tk.MustQuery("explain select id from t_lazy_found_rows")
		for stmt.GetCursorActive() {
			fetchCursor(t, c, stmt.ID(), 1)
		}

		tk.MustQuery("select found_rows()").Check(testkit.Rows("3"))
	})

	t.Run("SQL_CALC_FOUND_ROWS cursor keeps full found rows count", func(t *testing.T) {
		c, tk := newConn(t)
		tk.MustExec("set session tidb_enable_lazy_cursor_fetch = ON")
		tk.MustQuery("select 1").Check(testkit.Rows("1"))

		stmt, _, _, err := c.Context().Prepare("select sql_calc_found_rows id from t_lazy_found_rows order by id limit 1")
		require.NoError(t, err)
		execCursor(t, c, stmt.ID(), mysql.CursorTypeReadOnly)
		require.NotNil(t, stmt.GetRowContainer(), "SQL_CALC_FOUND_ROWS should fall back to eager cursor")

		for stmt.GetCursorActive() {
			fetchCursor(t, c, stmt.ID(), 1)
		}
		tk.MustQuery("select found_rows()").Check(testkit.Rows("3"))
	})

	t.Run("fetch write failure leaves previous FOUND_ROWS unchanged", func(t *testing.T) {
		c, tk := newConn(t)
		tk.MustExec("set session tidb_enable_lazy_cursor_fetch = ON")
		tk.MustQuery("select 1").Check(testkit.Rows("1"))

		stmt, _, _, err := c.Context().Prepare("select id from t_lazy_found_rows order by id")
		require.NoError(t, err)
		execCursor(t, c, stmt.ID(), mysql.CursorTypeReadOnly)
		require.Nil(t, stmt.GetRowContainer())

		c.pkt.SetBufWriter(bufio.NewWriterSize(&failedWriteResponseWriter{failOnWrite: 1}, 1))
		require.Error(t, c.Dispatch(ctx, appendUint32(appendUint32([]byte{mysql.ComStmtFetch}, uint32(stmt.ID())), 10)))
		require.False(t, stmt.GetCursorActive())
		tk.MustQuery("select found_rows()").Check(testkit.Rows("1"))
	})
}
