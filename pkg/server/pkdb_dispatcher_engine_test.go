// Copyright 2026 PingCAP, Inc.

package server

import (
	"bufio"
	"bytes"
	"context"
	"net"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/server/internal"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util/arena"
	"github.com/pingcap/tidb/pkg/util/chunk"
	plannererrors "github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/stretchr/testify/require"
)

func TestClassifyDispatcherEngineStatement(t *testing.T) {
	parser := parser.New()
	// Keep this matrix in lockstep with Rust
	// `explicit_engine_control_fixture_matrix_matches_go`.
	tests := []struct {
		sql      string
		expected dispatcherEngineStatement
	}{
		{"SET SESSION tidbx_execution_engine = 'v1'", dispatcherEngineSetV1},
		{"SET @@LOCAL.tidbx_execution_engine = 'V1'", dispatcherEngineSetV1},
		{"SET SESSION tidbx_execution_engine = 'v2'", dispatcherEngineSetV2},
		{"SET GLOBAL tidbx_execution_engine = 'v1'", dispatcherEngineUnsupported},
		{"SET SESSION tidbx_execution_engine = N'v1'", dispatcherEngineUnsupported},
		{"SET SESSION tidbx_execution_engine = _utf8'v1'", dispatcherEngineUnsupported},
		{"SET tidbx_execution_engine = CONCAT('v', '1')", dispatcherEngineUnsupported},
		{"SET tidbx_execution_engine = 'v1', autocommit = 0", dispatcherEngineUnsupported},
		{"SELECT @@SESSION.tidbx_execution_engine", dispatcherEngineSelect},
		{"SELECT @@tidbx_execution_engine", dispatcherEngineSelect},
		{"SELECT @@GLOBAL.tidbx_execution_engine", dispatcherEngineNotControl},
		{"SELECT DISTINCT @@SESSION.tidbx_execution_engine", dispatcherEngineNotControl},
		{"SELECT /*+ MAX_EXECUTION_TIME(1000) */ @@SESSION.tidbx_execution_engine", dispatcherEngineNotControl},
		{"SELECT SQL_CALC_FOUND_ROWS @@SESSION.tidbx_execution_engine", dispatcherEngineNotControl},
		{"SELECT @@SESSION.tidbx_execution_engine AS engine", dispatcherEngineNotControl},
		{"SELECT @@SESSION.tidbx_execution_engine FROM mysql.user", dispatcherEngineNotControl},
		{"SHOW SESSION VARIABLES LIKE 'tidbx_execution_engine'", dispatcherEngineShow},
		{"SHOW VARIABLES LIKE 'tidbx_execution_engine'", dispatcherEngineShow},
		{"SHOW GLOBAL VARIABLES LIKE 'tidbx_execution_engine'", dispatcherEngineNotControl},
		{"SHOW SESSION VARIABLES LIKE N'tidbx_execution_engine'", dispatcherEngineNotControl},
		{"SHOW SESSION VARIABLES WHERE Variable_name = 'tidbx_execution_engine'", dispatcherEngineNotControl},
		{"SET autocommit = 1", dispatcherEngineNotControl},
	}
	for _, test := range tests {
		statement, err := parser.ParseOneStmt(test.sql, "", "")
		require.NoError(t, err, test.sql)
		require.Equal(t, test.expected, classifyDispatcherEngineStatement(statement), test.sql)
	}
}

func TestDispatcherV1SessionRequiresBothInternalAttributes(t *testing.T) {
	previous := dispatcherFDHandoffEnabled.Swap(true)
	t.Cleanup(func() { dispatcherFDHandoffEnabled.Store(previous) })
	connection := &clientConn{attrs: map[string]string{
		dispatcherTransportAttr: dispatcherFDHandoffV1,
		dispatcherEngineAttr:    dispatcherEngineV1,
	}, isUnixSocket: true}
	require.True(t, connection.isDispatcherV1Session())
	connection.isUnixSocket = false
	require.False(t, connection.isDispatcherV1Session())
	control, peer := net.Pipe()
	t.Cleanup(func() {
		_ = control.Close()
		_ = peer.Close()
	})
	connection.dispatcherControlConn = control
	require.True(t, connection.isDispatcherV1Session())
	connection.isUnixSocket = true
	delete(connection.attrs, dispatcherEngineAttr)
	require.False(t, connection.isDispatcherV1Session())
}

func TestCouldBeDispatcherEngineQuery(t *testing.T) {
	require.True(t, couldBeDispatcherEngineQuery("SET SESSION tidbx_execution_engine = 'v1'"))
	require.True(t, couldBeDispatcherEngineQuery("SELECT @@SESSION.tidbx_execution_engine"))
	require.True(t, couldBeDispatcherEngineQuery("SHOW VARIABLES LIKE 'tidbx_execution_engine'"))
	require.True(t, couldBeDispatcherEngineQuery("/* comment */ SELECT 'tidbx_execution_engine'"))
	require.False(t, couldBeDispatcherEngineQuery("SELECT 1"))
}

func TestDispatcherEngineFastFilterDoesNotAllocateForLargeBulkInsert(t *testing.T) {
	bulkInsert := "INSERT INTO sbtest1 VALUES " + strings.Repeat("(1,1,'PAYLOAD'),", 16*1024)
	require.False(t, couldBeDispatcherEngineQuery(bulkInsert))
	require.Zero(t, testing.AllocsPerRun(100, func() {
		if couldBeDispatcherEngineQuery(bulkInsert) {
			panic("bulk INSERT must not match the dispatcher variable")
		}
	}))
}

func TestHandleDispatcherEngineQuery(t *testing.T) {
	if !intest.InTest {
		t.Skip("requires --tags=intest")
	}
	previous := dispatcherFDHandoffEnabled.Swap(true)
	t.Cleanup(func() { dispatcherFDHandoffEnabled.Store(previous) })
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	var output bytes.Buffer
	control, peer := net.Pipe()
	t.Cleanup(func() {
		_ = control.Close()
		_ = peer.Close()
	})
	connection := &clientConn{
		alloc:                 arena.NewAllocator(1024),
		chunkAlloc:            chunk.NewAllocator(),
		pkt:                   internal.NewPacketIOForTest(bufio.NewWriter(&output)),
		capability:            mysql.ClientProtocol41,
		dispatcherControlConn: control,
		attrs: map[string]string{
			dispatcherTransportAttr: dispatcherFDHandoffV1,
			dispatcherEngineAttr:    dispatcherEngineV1,
		},
	}
	connection.SetCtx(&TiDBContext{Session: tk.Session(), stmts: make(map[int]*TiDBStatement)})
	ctx := context.Background()

	handled, err := connection.handleDispatcherEngineQuery(ctx, "SET SESSION tidbx_execution_engine = 'v1'")
	require.True(t, handled)
	require.NoError(t, err)
	require.NotEmpty(t, output.Bytes())

	handled, err = connection.handleDispatcherEngineQuery(ctx, "SET SESSION tidbx_execution_engine = 'v2'")
	require.True(t, handled)
	require.True(t, plannererrors.ErrNotSupportedYet.Equal(err))

	handled, err = connection.handleDispatcherEngineQuery(ctx, "SET SESSION tidbx_execution_engine = N'v1'")
	require.True(t, handled)
	require.True(t, plannererrors.ErrNotSupportedYet.Equal(err))

	handled, err = connection.handleDispatcherEngineQuery(ctx, "SET SESSION tidbx_execution_engine = 'v1'; SELECT 1")
	require.True(t, handled)
	require.True(t, plannererrors.ErrNotSupportedYet.Equal(err))

	handled, err = connection.handleDispatcherEngineQuery(ctx, "SELECT @@SESSION.tidbx_execution_engine")
	require.True(t, handled)
	require.NoError(t, err)

	handled, err = connection.handleDispatcherEngineQuery(ctx, "SHOW SESSION VARIABLES LIKE 'tidbx_execution_engine'")
	require.True(t, handled)
	require.NoError(t, err)

	handled, err = connection.handleDispatcherEngineQuery(ctx, "SELECT 'tidbx_execution_engine'")
	require.False(t, handled)
	require.NoError(t, err)
}
