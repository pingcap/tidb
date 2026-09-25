// Copyright 2026 PingCAP, Inc.

package server

import (
	"bufio"
	"bytes"
	"context"
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/server/internal"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util/arena"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/stretchr/testify/require"
)

func TestTiDBXDisabledExecutionEngineWritesNormalizeToV1(t *testing.T) {
	if !intest.InTest {
		t.Skip("requires --tags=intest")
	}
	originalConfig := config.GetGlobalConfig()
	t.Cleanup(func() { config.StoreGlobalConfig(originalConfig) })

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("SET GLOBAL tidbx_execution_engine = 'v2'")

	disabledConfig := *originalConfig
	disabledConfig.TiDBX.Enable = false
	config.StoreGlobalConfig(&disabledConfig)

	goOnlySession := testkit.NewTestKit(t, store)
	goOnlySession.MustQuery("SELECT @@SESSION.tidbx_execution_engine").Check(testkit.Rows("v2"))
	goOnlySession.MustQuery("SELECT @@GLOBAL.tidbx_execution_engine").Check(testkit.Rows("v2"))
	for _, value := range []string{"'v2'", "'auto'"} {
		goOnlySession.MustExec("SET GLOBAL tidbx_execution_engine = " + value)
		goOnlySession.MustQuery("SHOW WARNINGS").Check(testkit.Rows("Warning 1105 tidbx is disabled; execution engine is set to v1"))
		goOnlySession.MustQuery("SELECT @@GLOBAL.tidbx_execution_engine").Check(testkit.Rows("v1"))
		goOnlySession.MustQuery("SELECT variable_value FROM mysql.global_variables WHERE variable_name = 'tidbx_execution_engine'").Check(testkit.Rows("v1"))
	}
	for _, value := range []string{"DEFAULT", "'v1'"} {
		goOnlySession.MustExec("SET GLOBAL tidbx_execution_engine = " + value)
		goOnlySession.MustQuery("SHOW WARNINGS").Check(testkit.Rows())
		goOnlySession.MustQuery("SELECT @@GLOBAL.tidbx_execution_engine").Check(testkit.Rows("v1"))
	}

	err := goOnlySession.ExecToErr("SET GLOBAL tidbx_execution_engine = 'bogus'")
	require.True(t, variable.ErrWrongValueForVar.Equal(err), err)
	err = goOnlySession.ExecToErr("SET SESSION tidbx_execution_engine = 'v2'")
	require.True(t, variable.ErrIncorrectScope.Equal(err), err)
}

// TestDispatcherEngineGlobalSwitchOnGoOwnedConnection covers the GLOBAL half of
// tidbx_execution_engine on a Go-owned (`v1` handoff) connection: the dispatcher
// must delegate a canonical `SET GLOBAL` to the normal query path, which is the
// only path that persists the value into mysql.global_variables.
func TestDispatcherEngineGlobalSwitchOnGoOwnedConnection(t *testing.T) {
	if !intest.InTest {
		t.Skip("requires --tags=intest")
	}
	previous := dispatcherFDHandoffEnabled.Swap(true)
	t.Cleanup(func() { dispatcherFDHandoffEnabled.Store(previous) })
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	var output bytes.Buffer
	connection := &clientConn{
		alloc:      arena.NewAllocator(1024),
		chunkAlloc: chunk.NewAllocator(),
		pkt:        internal.NewPacketIOForTest(bufio.NewWriter(&output)),
		capability: mysql.ClientProtocol41,
		attrs: map[string]string{
			dispatcherTransportAttr: dispatcherFDHandoffV1,
			dispatcherEngineAttr:    dispatcherEngineV1,
		},
		isUnixSocket: true,
	}
	connection.SetCtx(&TiDBContext{Session: tk.Session(), stmts: make(map[int]*TiDBStatement)})
	ctx := context.Background()

	// The canonical form is not answered by the dispatcher itself: it has to reach
	// the normal path so that the value is validated and persisted.
	handled, err := connection.handleDispatcherEngineQuery(ctx, "SET GLOBAL tidbx_execution_engine = 'v2'")
	require.False(t, handled)
	require.NoError(t, err)

	// The factory default owner is `v1` and it is visible through both GLOBAL
	// read surfaces.
	tk.MustQuery("SELECT @@GLOBAL.tidbx_execution_engine").Check(testkit.Rows("v1"))
	tk.MustQuery("SHOW GLOBAL VARIABLES LIKE 'tidbx_execution_engine'").Check(testkit.Rows("tidbx_execution_engine v1"))

	require.NoError(t, connection.handleQuery(ctx, "SET GLOBAL tidbx_execution_engine = 'v2'"))
	tk.MustQuery("SELECT variable_value FROM mysql.global_variables WHERE variable_name = 'tidbx_execution_engine'").Check(testkit.Rows("v2"))
	tk.MustQuery("SELECT @@GLOBAL.tidbx_execution_engine").Check(testkit.Rows("v2"))
	tk.MustQuery("SHOW GLOBAL VARIABLES LIKE 'tidbx_execution_engine'").Check(testkit.Rows("tidbx_execution_engine v2"))

	// Values are normalized, and `@@GLOBAL.` spelled explicitly is accepted too.
	require.NoError(t, connection.handleQuery(ctx, "SET @@GLOBAL.tidbx_execution_engine = 'AUTO'"))
	tk.MustQuery("SELECT @@GLOBAL.tidbx_execution_engine").Check(testkit.Rows("auto"))

	// Only the GLOBAL half is writable and the session half is read only, on every
	// connection, Go-owned handoff connections included: engine selection uses the
	// connection attributes, and the handoff dispatcher answers only the session
	// *reads* for Go-owned connections, because its Go session would otherwise
	// resolve the variable from the persisted GLOBAL row.

	tk2 := testkit.NewTestKit(t, store)
	tk2.MustQuery("SELECT @@GLOBAL.tidbx_execution_engine").Check(testkit.Rows("auto"))
	tk2.MustQuery("SELECT @@tidbx_execution_engine").Check(testkit.Rows("auto"))
	tk2.MustQuery("SELECT @@SESSION.tidbx_execution_engine").Check(testkit.Rows("auto"))
	tk2.MustQuery("SHOW SESSION VARIABLES LIKE 'tidbx_execution_engine'").Check(testkit.Rows("tidbx_execution_engine auto"))
	tk2.MustQuery("SELECT VARIABLE_VALUE FROM information_schema.SESSION_VARIABLES WHERE VARIABLE_NAME = 'tidbx_execution_engine'").Check(testkit.Rows("auto"))

	err = tk2.ExecToErr("SET SESSION tidbx_execution_engine = 'v1'")
	require.True(t, variable.ErrIncorrectScope.Equal(err), err)
	require.Contains(t, err.Error(), "[variable:1238]")
	require.Contains(t, err.Error(), "read only")
	err = tk2.ExecToErr("SET SESSION tidbx_execution_engine = DEFAULT")
	require.True(t, variable.ErrIncorrectScope.Equal(err), err)
	tk2.MustQuery("SELECT @@SESSION.tidbx_execution_engine").Check(testkit.Rows("auto"))
	tk2.MustQuery("SELECT @@GLOBAL.tidbx_execution_engine").Check(testkit.Rows("auto"))

	// The GLOBAL write must not disturb the handoff state of the connection that
	// issued it: the transport attribute, both handoff decisions and the
	// socket-only switch stay exactly as they were.
	require.Equal(t, dispatcherFDHandoffV1, connection.attrs[dispatcherTransportAttr])
	require.Equal(t, dispatcherEngineV1, connection.attrs[dispatcherEngineAttr])
	require.True(t, connection.wantsDispatcherFDHandoff())
	require.True(t, connection.isDispatcherV1Session())
	require.False(t, SQLDispatcherSocketOnly)

	// An invalid value is rejected and the stored owner is left untouched.
	err = connection.handleQuery(ctx, "SET GLOBAL tidbx_execution_engine = 'bogus'")

	require.Error(t, err)
	require.True(t, variable.ErrWrongValueForVar.Equal(err), err.Error())
	tk.MustQuery("SELECT @@GLOBAL.tidbx_execution_engine").Check(testkit.Rows("auto"))

	// The session half is read only on every connection, Go-owned handoff
	// connections included: the dispatcher does not interpret a write, so it reaches
	// the descriptor and is refused with the same error and the same code as on a
	// session the dispatcher does not govern.
	for _, sql := range []string{
		"SET SESSION tidbx_execution_engine = 'v1'",
		"SET @@LOCAL.tidbx_execution_engine = 'V1'",
		"SET SESSION tidbx_execution_engine = 'v2'",
		"SET SESSION tidbx_execution_engine = N'v1'",
		"SET SESSION tidbx_execution_engine = 'v1'; SELECT 1",
	} {
		handled, err = connection.handleDispatcherEngineQuery(ctx, sql)
		require.False(t, handled, sql)
		require.NoError(t, err, sql)
	}
	err = connection.handleQuery(ctx, "SET SESSION tidbx_execution_engine = 'v1'")
	require.True(t, variable.ErrIncorrectScope.Equal(err), err)
	require.Contains(t, err.Error(), "[variable:1238]")
	require.Contains(t, err.Error(), "read only")
	err = connection.handleQuery(ctx, "SET SESSION tidbx_execution_engine = DEFAULT")
	require.True(t, variable.ErrIncorrectScope.Equal(err), err)
	tk.MustQuery("SELECT @@GLOBAL.tidbx_execution_engine").Check(testkit.Rows("auto"))

	// The canonical session reads are still answered from the connection's real
	// owner, which is `v1` by handoff construction.
	handled, err = connection.handleDispatcherEngineQuery(ctx, "SELECT @@SESSION.tidbx_execution_engine")
	require.True(t, handled)
	require.NoError(t, err)
	handled, err = connection.handleDispatcherEngineQuery(ctx, "SHOW SESSION VARIABLES LIKE 'tidbx_execution_engine'")
	require.True(t, handled)
	require.NoError(t, err)

	// A non-canonical write shape is not refused by the dispatcher either: it reaches
	// the normal path, which validates and persists it as it does on a plain session.
	for _, sql := range []string{
		"SET GLOBAL tidbx_execution_engine = N'v1'",
		"SET GLOBAL tidbx_execution_engine = 'v1', autocommit = 0",
	} {
		handled, err = connection.handleDispatcherEngineQuery(ctx, sql)
		require.False(t, handled, sql)
		require.NoError(t, err, sql)
	}
	require.NoError(t, connection.handleQuery(ctx, "SET GLOBAL tidbx_execution_engine = N'v1'"))
	tk.MustQuery("SELECT @@GLOBAL.tidbx_execution_engine").Check(testkit.Rows("v1"))

	// Every GLOBAL read is delegated as well, so a Go-owned connection reads the
	// persisted owner instead of a value fixed at handoff time.
	for _, sql := range []string{
		"SELECT @@GLOBAL.tidbx_execution_engine",
		"SHOW GLOBAL VARIABLES LIKE 'tidbx_execution_engine'",
	} {
		handled, err = connection.handleDispatcherEngineQuery(ctx, sql)
		require.False(t, handled, sql)
		require.NoError(t, err, sql)
	}

	// A plain (non-handoff) session writes the same persisted owner.
	tk.MustExec("SET GLOBAL tidbx_execution_engine = 'v1'")
	tk.MustQuery("SELECT @@GLOBAL.tidbx_execution_engine").Check(testkit.Rows("v1"))
	tk.MustQuery("SHOW GLOBAL VARIABLES LIKE 'tidbx_execution_engine'").Check(testkit.Rows("tidbx_execution_engine v1"))
	tk.MustQuery("SELECT variable_value FROM mysql.global_variables WHERE variable_name = 'tidbx_execution_engine'").Check(testkit.Rows("v1"))
}
