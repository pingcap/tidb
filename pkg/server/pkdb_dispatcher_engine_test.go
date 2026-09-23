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
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util/arena"
	"github.com/pingcap/tidb/pkg/util/chunk"
	plannererrors "github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/stretchr/testify/require"
)

// TestClassifyDispatcherEngineStatement pins what the dispatcher interprets. Only
// the session read surfaces are classified: they cannot be answered by the Go
// session, because that session resolves the variable from the persisted GLOBAL
// row while the connection is owned by `v1`. Every write is left to the normal
// query path, where the sysvar descriptor is the single authority for the engine
// owner on every connection - an unknown value is 1231 and a session scope write
// is 1238 - so the dispatcher owns no second value whitelist.
func TestClassifyDispatcherEngineStatement(t *testing.T) {
	parser := parser.New()
	tests := []struct {
		sql      string
		expected dispatcherEngineStatement
	}{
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
		// Writes, canonical or not, are always delegated to the normal query path.
		{"SET SESSION tidbx_execution_engine = 'v1'", dispatcherEngineNotControl},
		{"SET @@LOCAL.tidbx_execution_engine = 'V1'", dispatcherEngineNotControl},
		{"SET SESSION tidbx_execution_engine = 'v2'", dispatcherEngineNotControl},
		{"SET SESSION tidbx_execution_engine = N'v1'", dispatcherEngineNotControl},
		{"SET SESSION tidbx_execution_engine = _utf8'v1'", dispatcherEngineNotControl},
		{"SET SESSION tidbx_execution_engine = 'bogus'", dispatcherEngineNotControl},
		{"SET GLOBAL tidbx_execution_engine = 'v1'", dispatcherEngineNotControl},
		{"SET GLOBAL tidbx_execution_engine = 'V2'", dispatcherEngineNotControl},
		{"SET GLOBAL tidbx_execution_engine = 'auto'", dispatcherEngineNotControl},
		{"SET @@GLOBAL.tidbx_execution_engine = 'v1'", dispatcherEngineNotControl},
		{"SET GLOBAL tidbx_execution_engine = 'bogus'", dispatcherEngineNotControl},
		{"SET GLOBAL tidbx_execution_engine = N'v1'", dispatcherEngineNotControl},
		{"SET GLOBAL tidbx_execution_engine = _utf8'v1'", dispatcherEngineNotControl},
		{"SET GLOBAL tidbx_execution_engine = CONCAT('v', '1')", dispatcherEngineNotControl},
		{"SET GLOBAL tidbx_execution_engine = 1", dispatcherEngineNotControl},
		{"SET GLOBAL tidbx_execution_engine = 'v1', autocommit = 0", dispatcherEngineNotControl},
		{"SET tidbx_execution_engine = CONCAT('v', '1')", dispatcherEngineNotControl},
		{"SET tidbx_execution_engine = 'v1', autocommit = 0", dispatcherEngineNotControl},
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
	var (
		handled bool
		err     error
	)

	// The dispatcher never answers a write, on any connection: every `SET` reaches the
	// normal query path, where the sysvar descriptor owns the value whitelist and the
	// read only session half. This is what makes a Go-owned connection refuse
	// `SET SESSION` exactly like a session the dispatcher does not govern.
	for _, sql := range []string{
		"SET SESSION tidbx_execution_engine = 'v1'",
		"SET @@LOCAL.tidbx_execution_engine = 'V1'",
		"SET SESSION tidbx_execution_engine = 'v2'",
		"SET SESSION tidbx_execution_engine = N'v1'",
		"SET SESSION tidbx_execution_engine = 'v1'; SELECT 1",
		"SET GLOBAL tidbx_execution_engine = 'v1'",
	} {
		handled, err := connection.handleDispatcherEngineQuery(ctx, sql)
		require.False(t, handled, sql)
		require.NoError(t, err, sql)
	}

	err = connection.handleQuery(ctx, "SET SESSION tidbx_execution_engine = 'v1'")
	require.True(t, variable.ErrIncorrectScope.Equal(err), err)
	require.Contains(t, err.Error(), "[variable:1238]")
	require.Contains(t, err.Error(), "read only")

	// The GLOBAL half stays writable and persisted, so the connection can still move
	// the owner of newly created connections.
	require.NoError(t, connection.handleQuery(ctx, "SET GLOBAL tidbx_execution_engine = 'v2'"))
	tk.MustQuery("SELECT @@GLOBAL.tidbx_execution_engine").Check(testkit.Rows("v2"))

	// The canonical read shapes are answered from the connection's real owner rather
	// than from the persisted GLOBAL row above.
	handled, err = connection.handleDispatcherEngineQuery(ctx, "SELECT @@SESSION.tidbx_execution_engine")
	require.True(t, handled)
	require.NoError(t, err)
	require.NotEmpty(t, output.Bytes())

	handled, err = connection.handleDispatcherEngineQuery(ctx, "SHOW SESSION VARIABLES LIKE 'tidbx_execution_engine'")
	require.True(t, handled)
	require.NoError(t, err)

	// A compound statement would be resolved by the Go session from the persisted
	// GLOBAL row, so it is refused instead of reporting an owner this connection does
	// not run with.
	handled, err = connection.handleDispatcherEngineQuery(ctx, "SELECT @@SESSION.tidbx_execution_engine; SELECT 1")
	require.True(t, handled)
	require.True(t, plannererrors.ErrNotSupportedYet.Equal(err))

	handled, err = connection.handleDispatcherEngineQuery(ctx, "SELECT 'tidbx_execution_engine'")
	require.False(t, handled)
	require.NoError(t, err)
}
