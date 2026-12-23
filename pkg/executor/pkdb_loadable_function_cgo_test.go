//go:build cgo
// +build cgo

// Copyright 2026 PingCAP, Inc.

package executor_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/privilege"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/stretchr/testify/require"
)

func TestLoadableFunctionMockedCreateSelectDrop(t *testing.T) {
	restore := expression.SetLoadUDFHookForTest(expression.MockLoadUDFForTest)
	t.Cleanup(restore)
	expression.ResetMockUDFCountersForTest()

	store := testkit.CreateMockStore(t)
	tk1 := testkit.NewTestKit(t, store)
	tk1.InProcedure()
	tk1.MustExec("use test")

	tkNoCurrDB := testkit.NewTestKit(t, store)
	tkNoCurrDB.InProcedure()

	tk1.MustExec("create function udf1 returns integer soname 'udf1.so'")
	tk1.MustQuery("select name, ret, dl, type from mysql.func where name='udf1'").Check(
		testkit.Rows("udf1 2 udf1.so function"),
	)

	tk1.MustQuery("select udf1(1)").Check(testkit.Rows("2"))
	tkNoCurrDB.MustQuery("select udf1(41)").Check(testkit.Rows("42"))

	initCalls, deinitCalls, callCalls := expression.MockUDFCountersForTest()
	require.GreaterOrEqual(t, initCalls, 2)
	require.Equal(t, initCalls, deinitCalls)
	require.GreaterOrEqual(t, callCalls, 2)

	err := tk1.ExecToErr("create function udf1 returns integer soname 'udf1.so'")
	require.ErrorContains(t, err, "[executor:1125]Function 'udf1' already exists")
	tk1.MustExec("create function if not exists udf1 returns integer soname 'udf1.so'")

	// DROP UDF doesn't require a current database.
	tkNoCurrDB.MustExec("drop function udf1")
	// ErrSpDoesNotExist
	tk1.MustGetErrCode("select udf1(1)", 1305)

	tkNoCurrDB.MustExec("drop function if exists udf1")
	tk1.MustQuery("select name from mysql.func where name='udf1'").Check(testkit.Rows())
}

func TestLoadableFunctionMockedErrorCases(t *testing.T) {
	restore := expression.SetLoadUDFHookForTest(expression.MockLoadUDFForTest)
	t.Cleanup(restore)

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.InProcedure()
	tk.MustExec("use test")

	// soName contains path separator -> ErrUdfNoPaths (1124)
	tk.MustGetErrCode("create function bad_udf returns integer soname '../bad.so'", 1124)

	// mock missing shared library -> ErrCantOpenLibrary (1126)
	tk.MustGetErrCode("create function open_fail returns integer soname 'missing.so'", 1126)

	// mock missing symbol -> ErrCantFindDlEntry (1127)
	tk.MustGetErrCode("create function missing_symbol returns integer soname 'udf1.so'", 1127)

	// name collision with native builtin function -> ErrNativeFctNameCollision (1585)
	tk.MustGetErrCode("create function abs returns integer soname 'udf1.so'", 1585)
	// Special native functions are not in funcs map, but still should be treated as native
	// to match MySQL behavior (e.g. CAST / GET_VAR / internal functions).
	tk.MustGetErrCode("create function `cast` returns integer soname 'udf1.so'", 1585)
	tk.MustGetErrCode("create function getvar returns integer soname 'udf1.so'", 1585)
	tk.MustGetErrCode("create function getprocedurevar returns integer soname 'udf1.so'", 1585)
	tk.MustGetErrCode("create function from_binary returns integer soname 'udf1.so'", 1585)
	tk.MustGetErrCode("create function to_binary returns integer soname 'udf1.so'", 1585)

	tk.MustQuery("select name from mysql.func where name in ('bad_udf', 'open_fail', 'missing_symbol', 'abs', 'cast', 'getvar', 'getprocedurevar', 'from_binary', 'to_binary')").Check(testkit.Rows())
}

func TestLoadableFunctionPluginDirValidation(t *testing.T) {
	restoreConf := config.RestoreFunc()
	t.Cleanup(restoreConf)

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.InProcedure()
	tk.MustExec("use test")

	config.UpdateGlobal(func(conf *config.Config) {
		conf.Instance.PluginDir = ""
	})
	err := tk.ExecToErr("create function udf_plugin_dir_empty returns integer soname 'udf1.so'")
	require.ErrorContains(t, err, "[expression:1126]")
	require.ErrorContains(t, err, "plugin-dir")
	tk.MustQuery("select name from mysql.func where name='udf_plugin_dir_empty'").Check(testkit.Rows())

	config.UpdateGlobal(func(conf *config.Config) {
		conf.Instance.PluginDir = "relative-plugin-dir"
	})
	err = tk.ExecToErr("create function udf_plugin_dir_relative returns integer soname 'udf1.so'")
	require.ErrorContains(t, err, "[expression:1126]")
	require.ErrorContains(t, err, "absolute")
	tk.MustQuery("select name from mysql.func where name='udf_plugin_dir_relative'").Check(testkit.Rows())
}

func TestLoadableFunctionMockedDropPrivilegeDenied(t *testing.T) {
	restore := expression.SetLoadUDFHookForTest(expression.MockLoadUDFForTest)
	t.Cleanup(restore)

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.InProcedure()

	tk.MustExec("create function udf_priv returns integer soname 'udf1.so'")

	// Trigger privilege check in dropLoadableFunction (DELETE on mysql.func).
	tk.Session().GetSessionVars().User = &auth.UserIdentity{AuthUsername: "u1", AuthHostname: "h1"}
	mgr := &udfPrivManager{allowInsert: true, allowDelete: false}
	privilege.BindPrivilegeManager(tk.Session(), mgr)

	tk.MustGetErrCode("drop function udf_priv", 1142)
	mgr.allowDelete = true
	tk.MustExec("drop function udf_priv")
}

func TestLoadableFunctionMockedCreatePrivilegeDenied(t *testing.T) {
	restore := expression.SetLoadUDFHookForTest(expression.MockLoadUDFForTest)
	t.Cleanup(restore)

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.InProcedure()

	// CREATE FUNCTION ... SONAME requires INSERT privilege on mysql.func.
	tk.Session().GetSessionVars().User = &auth.UserIdentity{AuthUsername: "u1", AuthHostname: "h1"}
	mgr := &udfPrivManager{allowInsert: false, allowDelete: true}
	privilege.BindPrivilegeManager(tk.Session(), mgr)

	tk.MustGetErrCode("create function udf_priv_create returns integer soname 'udf1.so'", 1142)

	mgr.allowInsert = true
	tk.MustExec("create function udf_priv_create returns integer soname 'udf1.so'")
	tk.MustExec("drop function udf_priv_create")
}

func TestLoadableFunctionMockedExecutePrivilegeCompatibility(t *testing.T) {
	restore := expression.SetLoadUDFHookForTest(expression.MockLoadUDFForTest)
	t.Cleanup(restore)

	store := testkit.CreateMockStore(t)
	tkRoot := testkit.NewTestKit(t, store)
	tkRoot.InProcedure()
	tkRoot.MustExec("create function udf_exec returns integer soname 'udf1.so'")
	tkRoot.MustExec(`create user 'udf_user'@'%'`)

	tkUser := testkit.NewTestKit(t, store)
	tkUser.InProcedure()
	require.NoError(t, tkUser.Session().Auth(&auth.UserIdentity{Username: "udf_user", Hostname: "127.0.0.1", AuthHostname: "%"}, nil, nil, nil))
	// Match MySQL: loadable UDF invocation is not gated by GRANT EXECUTE ON *.*.
	tkUser.MustQuery("select udf_exec(1)").Check(testkit.Rows("2"))
}

func TestLoadableFunctionMockedSelectOnTable(t *testing.T) {
	restore := expression.SetLoadUDFHookForTest(expression.MockLoadUDFForTest)
	t.Cleanup(restore)

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.InProcedure()
	tk.MustExec("use test")

	tk.MustExec("create function udf_tbl returns integer soname 'udf1.so'")

	tk.MustExec("drop table if exists t_udf_tbl")
	tk.MustExec("create table t_udf_tbl (id int)")
	tk.MustExec("insert into t_udf_tbl values (1), (2), (3)")
	tk.MustQuery("select udf_tbl(id) from t_udf_tbl order by id").Check(
		testkit.Rows("2", "3", "4"),
	)

	tk.Session().GetSessionVars().SetProjectionConcurrency(4)
	rows := tk.MustQuery("explain analyze select sum(udf_tbl(id)) from t_udf_tbl").Rows()
	projectionFound := false
	for _, row := range rows {
		if !strings.Contains(row[0].(string), "Projection") {
			continue
		}
		projectionFound = true
		require.Contains(t, row[5], "Concurrency:OFF")
	}
	require.True(t, projectionFound)

	// A Projection with independent regular expressions can keep those
	// expressions on its workers while the loadable UDF itself remains on the
	// ordered single-threaded Next path.
	var values strings.Builder
	values.WriteString("insert into t_udf_tbl values ")
	for i := 4; i <= 2048; i++ {
		if i > 4 {
			values.WriteByte(',')
		}
		fmt.Fprintf(&values, "(%d)", i)
	}
	tk.MustExec(values.String())
	result := tk.MustQuery("select sum(udf_tbl(id)), sum(length(format_bytes(id))) from t_udf_tbl")
	require.Equal(t, "2100224", result.Rows()[0][0])

	rows = tk.MustQuery("explain analyze select sum(udf_tbl(id)), sum(length(format_bytes(id))) from t_udf_tbl").Rows()
	projectionFound = false
	for _, row := range rows {
		if !strings.Contains(row[0].(string), "Projection") {
			continue
		}
		projectionFound = true
		require.Contains(t, row[5], "Concurrency:4")
		require.Contains(t, row[5], "LoadableUDFConcurrency:1")
	}
	require.True(t, projectionFound)
}

func TestLoadableFunctionParallelProjection(t *testing.T) {
	t.Cleanup(expression.SetLoadUDFHookForTest(expression.MockLoadUDFForTest))
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.InProcedure()
	tk.MustExec("use test")
	tk.MustExec("create function udf_parallel returns integer soname 'udf1.so' allow parallel")
	tk.MustExec("create table udf_rows (id int primary key)")
	tk.MustExec("insert into udf_rows values (1)")
	for range 10 {
		tk.MustExec("insert into udf_rows select id + (select max(id) from udf_rows) from udf_rows")
	}
	tk.MustExec("set tidb_max_chunk_size = 32")
	tk.Session().GetSessionVars().SetProjectionConcurrency(4)

	const mixed = "select id, cast(udf_parallel(id) as decimal(22,6)), id+2, udf_parallel(id+2), id from udf_rows order by id"
	const onlyUDF = "select udf_parallel(id) from udf_rows order by id"
	for _, query := range []string{mixed, onlyUDF} {
		plan := tk.MustQuery("explain analyze " + query).Rows()
		require.Contains(t, fmt.Sprint(plan), "Concurrency:4, LoadableUDFConcurrency:4")
	}

	expression.ResetMockUDFCountersForTest()
	rows := tk.MustQuery(mixed).Rows()
	require.Len(t, rows, 1024)
	for i, row := range rows {
		require.Equal(t, []any{fmt.Sprint(i + 1), fmt.Sprintf("%d.000000", i+2), fmt.Sprint(i + 3), fmt.Sprint(i + 4), fmt.Sprint(i + 1)}, row)
	}
	initCalls, deinitCalls, calls := expression.MockUDFCountersForTest()
	require.GreaterOrEqual(t, initCalls, 4*2)
	require.Equal(t, initCalls, deinitCalls)
	require.Equal(t, 2048, calls)

	expression.ResetMockUDFCountersForTest()
	require.Len(t, tk.MustQuery(onlyUDF+" limit 64").Rows(), 64)
	initCalls, deinitCalls, _ = expression.MockUDFCountersForTest()
	require.Positive(t, initCalls)
	require.Equal(t, initCalls, deinitCalls)

	// One undeclared or explicitly serial UDF keeps the entire UDF stage
	// serial, including when it is nested inside a parallel-safe function.
	tk.MustExec("create function udf_default returns integer soname 'udf1.so'")
	tk.MustExec("create function udf_serial returns integer soname 'udf1.so' disallow parallel")
	tk.MustQuery("select name, allow_parallel from mysql.func where name in ('udf_parallel','udf_default','udf_serial') order by name").
		Check(testkit.Rows("udf_default 0", "udf_parallel 1", "udf_serial 0"))
	for _, expr := range []string{
		"udf_default(id)",
		"udf_serial(id)",
		"udf_parallel(id), udf_default(id)",
		"udf_parallel(udf_serial(id))",
	} {
		plan := tk.MustQuery("explain analyze select id+1, " + expr + " from udf_rows").Rows()
		require.Contains(t, fmt.Sprint(plan), "Concurrency:4, LoadableUDFConcurrency:1", expr)
	}

	// Simulate a fresh registry on a different node.
	expression.DropLoadableFunction("udf_parallel")
	tk.MustExec("create function udf_reload_trigger returns integer soname 'udf1.so'")
	reloaded := tk.MustQuery("explain analyze " + mixed).Rows()
	require.Contains(t, fmt.Sprint(reloaded), "LoadableUDFConcurrency:4")

	// Simulate a node that skipped the DROP and sees a recreated function
	// with the same name and library but without ALLOW PARALLEL.
	tk.MustExec("update mysql.func set allow_parallel=0 where name='udf_parallel'")
	tk.MustExec("drop function udf_reload_trigger")
	reloaded = tk.MustQuery("explain analyze " + mixed).Rows()
	require.Contains(t, fmt.Sprint(reloaded), "LoadableUDFConcurrency:1")
	tk.MustExec("drop function udf_parallel")
	tk.MustExec("create function udf_parallel returns integer soname 'udf1.so' allow parallel")

	// Interdependent sequence expressions must still run in row order.
	tk.MustExec("create sequence parallel_udf_seq")
	rows = tk.MustQuery("select udf_parallel(nextval(parallel_udf_seq)), lastval(parallel_udf_seq) from udf_rows").Rows()
	require.Len(t, rows, 1024)
	for i, row := range rows {
		require.Equal(t, []any{fmt.Sprint(i + 2), fmt.Sprint(i + 1)}, row)
	}

	// Recreating the function without ALLOW PARALLEL restores the default.
	tk.MustExec("drop function udf_parallel")
	tk.MustExec("create function udf_parallel returns integer soname 'udf1.so'")
	plan := tk.MustQuery("explain analyze " + mixed).Rows()
	require.Contains(t, fmt.Sprint(plan), "LoadableUDFConcurrency:1")
}

func TestParallelLoadableFunctionCleanupOnApplyReopen(t *testing.T) {
	t.Cleanup(expression.SetLoadUDFHookForTest(expression.MockLoadUDFForTest))
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.InProcedure()
	tk.MustExec("use test")
	tk.MustExec("create function udf_apply returns integer soname 'udf1.so' allow parallel")
	tk.MustExec("create table outer_rows (id int primary key)")
	tk.MustExec("insert into outer_rows values (1), (2), (3), (4)")
	tk.MustExec("create table inner_rows (id int primary key)")
	tk.MustExec("insert into inner_rows values (1)")
	for range 8 {
		tk.MustExec("insert into inner_rows select id + (select max(id) from inner_rows) from inner_rows")
	}
	tk.MustExec("set tidb_max_chunk_size = 32, tidb_enable_parallel_apply = 0")
	tk.Session().GetSessionVars().SetProjectionConcurrency(4)

	// Apply reopens the inner projection for each outer row. Both nested
	// runtimes must be released while the statement is still open.
	expression.ResetMockUDFCountersForTest()
	rs, err := tk.Exec("select (select /*+ NO_DECORRELATE() */ sum(udf_apply(udf_apply(i.id))) " +
		"from inner_rows i where i.id > o.id) from outer_rows o")
	require.NoError(t, err)
	defer func() { require.NoError(t, rs.Close()) }()
	initialInits, initialDeinits, _ := expression.MockUDFCountersForTest()
	req := rs.NewChunk(nil)
	require.NoError(t, rs.Next(context.Background(), req))
	require.Equal(t, 4, req.NumRows())
	inits, deinits, _ := expression.MockUDFCountersForTest()
	require.GreaterOrEqual(t, inits-initialInits, 4*2)
	require.Equal(t, inits-initialInits, deinits-initialDeinits)
}

func TestLoadableFunctionOrderedSerialProjectionLane(t *testing.T) {
	restore := expression.SetLoadUDFHookForTest(expression.MockLoadUDFForTest)
	t.Cleanup(restore)

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.InProcedure()
	tk.MustExec("use test")
	tk.MustExec("create function udf_stateful returns integer soname 'udf1.so'")
	tk.MustExec("create table t_udf_serial_lane (id int primary key)")

	var values strings.Builder
	values.WriteString("insert into t_udf_serial_lane values ")
	for i := 1; i <= 2048; i++ {
		if i > 1 {
			values.WriteByte(',')
		}
		fmt.Fprintf(&values, "(%d)", i)
	}
	tk.MustExec(values.String())
	tk.Session().GetSessionVars().SetProjectionConcurrency(4)
	tk.MustExec("set @@tidb_max_chunk_size = 32")

	// The mock UDF keeps its counter in UDF_INIT.ptr. Even though independent
	// expressions run on four workers, the UDF must observe one ordered runtime
	// and LIMIT must not cause speculative calls for rows the parent never reads.
	expression.ResetMockUDFCountersForTest()
	const query = "select id, udf_stateful(id), length(sha2(repeat(format_bytes(id), 10), 512)) from t_udf_serial_lane limit 64"
	rows := tk.MustQuery(query).Rows()
	require.Len(t, rows, 64)
	for i, row := range rows {
		require.Equal(t, fmt.Sprintf("%d", i+1), row[1])
		require.Equal(t, "128", row[2])
	}
	initCalls, deinitCalls, callCalls := expression.MockUDFCountersForTest()
	require.GreaterOrEqual(t, initCalls, 1)
	require.Equal(t, initCalls, deinitCalls)
	require.Equal(t, 64, callCalls)

	expression.ResetMockUDFCountersForTest()
	rows = tk.MustQuery("explain analyze " + query).Rows()
	projectionFound := false
	for _, row := range rows {
		if !strings.Contains(row[0].(string), "Projection") {
			continue
		}
		projectionFound = true
		require.Contains(t, row[5], "Concurrency:4")
		require.Contains(t, row[5], "LoadableUDFConcurrency:1")
	}
	require.True(t, projectionFound)
	_, _, callCalls = expression.MockUDFCountersForTest()
	require.Equal(t, 64, callCalls)
}

func TestLoadableFunctionNestedSequenceOrder(t *testing.T) {
	restore := expression.SetLoadUDFHookForTest(expression.MockLoadUDFForTest)
	t.Cleanup(restore)

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.InProcedure()
	tk.MustExec("use test")
	tk.MustExec("create function udf_review_seq returns integer soname 'udf1.so'")
	tk.MustExec("create sequence review_seq")
	tk.MustExec("create table review_seq_rows (id int primary key)")
	tk.MustExec("insert into review_seq_rows values (1)")
	for range 6 {
		tk.MustExec("insert into review_seq_rows select id + (select max(id) from review_seq_rows) from review_seq_rows")
	}
	tk.MustExec("set tidb_max_chunk_size = 32")
	tk.Session().GetSessionVars().SetProjectionConcurrency(4)

	rows := tk.MustQuery("select udf_review_seq(nextval(review_seq)), lastval(review_seq) from review_seq_rows").Rows()
	require.Len(t, rows, 64)
	for i, row := range rows {
		require.Equal(t, fmt.Sprintf("%d", i+2), row[0])
		require.Equal(t, fmt.Sprintf("%d", i+1), row[1], "row %d", i)
	}
}

func TestLoadableFunctionSetValOrder(t *testing.T) {
	restore := expression.SetLoadUDFHookForTest(expression.MockLoadUDFForTest)
	t.Cleanup(restore)

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.InProcedure()
	tk.MustExec("use test")
	tk.MustExec("create function udf_review_setval returns integer soname 'udf1.so'")
	tk.MustExec("create sequence review_setval_seq")
	tk.MustExec("create table review_setval_rows (id int primary key)")
	tk.MustExec("insert into review_setval_rows values (1)")
	for range 6 {
		tk.MustExec("insert into review_setval_rows select id + (select max(id) from review_setval_rows) from review_setval_rows")
	}
	tk.MustExec("set tidb_max_chunk_size = 32")
	tk.Session().GetSessionVars().SetProjectionConcurrency(4)

	rows := tk.MustQuery("select udf_review_setval(setval(review_setval_seq, 10)), setval(review_setval_seq, 20) from review_setval_rows").Rows()
	require.Len(t, rows, 64)
	require.Equal(t, "11", rows[0][0])
	require.Equal(t, "20", rows[0][1])
	for i, row := range rows[1:] {
		require.Equal(t, "<nil>", row[0], "UDF result at row %d", i+1)
		require.Equal(t, "<nil>", row[1], "SETVAL result at row %d", i+1)
	}

	tk.MustExec("create function udf_review_setval_parallel returns integer soname 'udf1.so' allow parallel")
	tk.MustExec("create sequence review_single_setval_seq")
	const query = "select id, udf_review_setval_parallel(setval(review_single_setval_seq, 10)) from review_setval_rows order by id"
	rows = tk.MustQuery(query).Rows()
	require.Len(t, rows, 64)
	require.Equal(t, []any{"1", "11"}, rows[0])
	for i, row := range rows[1:] {
		require.Equal(t, "<nil>", row[1], "UDF result at row %d", i+2)
	}
	projectionFound := false
	for _, row := range tk.MustQuery("explain analyze " + query).Rows() {
		if strings.Contains(row[0].(string), "Projection") {
			projectionFound = true
			require.Contains(t, row[5], "Concurrency:OFF")
		}
	}
	require.True(t, projectionFound)
}

func TestLoadableFunctionMockedInitFailure(t *testing.T) {
	restore := expression.SetLoadUDFHookForTest(expression.MockLoadUDFForTest)
	t.Cleanup(restore)

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.InProcedure()
	tk.MustExec("use test")

	// Create succeeds (no init at load time), but evaluation fails at runtime init().
	tk.MustExec("create function init_fail returns integer soname 'udf1.so'")
	//t.Cleanup(func() { tk.MustExec("drop function if exists init_fail") })
	tk.MustGetErrCode("select init_fail(1)", 1123)
}

func TestLoadableFunctionMockedReloadFromMySQLFunc(t *testing.T) {
	restore := expression.SetLoadUDFHookForTest(expression.MockLoadUDFForTest)
	t.Cleanup(restore)

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.InProcedure()
	tk.MustExec("use test")

	tk.MustExec("create function udf_reload returns integer soname 'udf1.so'")
	tk.MustQuery("select udf_reload(1)").Check(testkit.Rows("2"))

	// Simulate a fresh node: clear in-memory registry, then rely on infoschema reload.
	expression.DropLoadableFunction("udf_reload")
	tk.MustGetErrCode("select udf_reload(1)", 1305)

	// A schema diff reload (ActionCreateProcedure/DropProcedure) will trigger reloadLoadableFunctions.
	tk.MustExec("create procedure reload_udf_p() begin select 1; end;")
	tk.MustQuery("select udf_reload(1)").Check(testkit.Rows("2"))
	tk.MustExec("drop procedure reload_udf_p")
	tk.MustExec("drop function udf_reload")
}

func TestLoadableFunctionMockedConcurrentSelect(t *testing.T) {
	restore := expression.SetLoadUDFHookForTest(expression.MockLoadUDFForTest)
	t.Cleanup(restore)

	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.InProcedure()
	tk.MustExec("use test")
	tk.MustExec("create function udf_conc returns integer soname 'udf1.so'")

	const (
		sessionN = 8
		iterN    = 20
	)

	tks := make([]*testkit.TestKit, 0, sessionN)
	for i := 0; i < sessionN; i++ {
		tk := testkit.NewTestKit(t, store)
		tk.InProcedure()
		tk.MustExec("use test")
		tks = append(tks, tk)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, sessionN)
	for i := 0; i < sessionN; i++ {
		tk := tks[i]
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iterN; j++ {
				rs, err := tk.Exec("select udf_conc(1)")
				if err != nil {
					errCh <- err
					return
				}
				rows, err := session.ResultSetToStringSlice(context.Background(), tk.Session(), rs)
				if err != nil {
					errCh <- err
					return
				}
				if len(rows) != 1 || len(rows[0]) != 1 || rows[0][0] != "2" {
					errCh <- fmt.Errorf("unexpected result: %v", rows)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		require.NoError(t, err)
	}

	tk.MustExec("drop function udf_conc")
}

func TestLoadableFunctionMockedCreateVisibleBeforeMySQLFuncRow(t *testing.T) {
	// Regression test: UDF should not become callable before it is persisted in mysql.func
	// and published by schema version update.
	restore := expression.SetLoadUDFHookForTest(expression.MockLoadUDFForTest)
	t.Cleanup(restore)

	store := testkit.CreateMockStore(t)

	tkCreate := testkit.NewTestKit(t, store)
	tkCreate.InProcedure()
	tkCreate.MustExec("use test")

	tkObserver := testkit.NewTestKit(t, store)
	tkObserver.InProcedure()
	tkObserver.MustExec("use test")

	createDone := make(chan error, 1)
	createFinished := false

	fpPause := "github.com/pingcap/tidb/pkg/ddl/pauseAfterCreateLoadableFunctionRegistered"
	require.NoError(t, failpoint.Enable(fpPause, "pause"))
	paused := true
	t.Cleanup(func() {
		if paused {
			_ = failpoint.Disable(fpPause)
		}
		// Avoid leaking a blocked CREATE FUNCTION goroutine if the test fails early.
		if !createFinished {
			select {
			case <-createDone:
			case <-time.After(10 * time.Second):
			}
		}
		// Best-effort cleanup if DROP FUNCTION is unimplemented in this fork.
		expression.DropLoadableFunction("udf_pause")
		tkObserver.MustExec("delete from mysql.func where name='udf_pause' and type='function'")
	})

	go func() {
		_, err := tkCreate.Exec("create function udf_pause returns integer soname 'udf1.so'")
		createDone <- err
	}()

	// CREATE FUNCTION should be blocked by failpoint pause.
	select {
	case err := <-createDone:
		t.Fatalf("create function finished unexpectedly: %v", err)
	case <-time.After(time.Second):
	}

	// At the pause point, mysql.func has not been updated and the UDF must not be callable.
	tkObserver.MustQuery("select count(*) from mysql.func where name='udf_pause' and type='function'").Check(testkit.Rows("0"))
	tkObserver.MustGetErrCode("select udf_pause(1)", 1305)

	require.NoError(t, failpoint.Disable(fpPause))
	paused = false

	select {
	case err := <-createDone:
		createFinished = true
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting create function to finish")
	}
	tkObserver.MustQuery("select count(*) from mysql.func where name='udf_pause' and type='function'").Check(testkit.Rows("1"))
	tkObserver.MustQuery("select udf_pause(1)").Check(testkit.Rows("2"))
}

func TestLoadableFunctionMockedCreateFailureLeavesMySQLFuncResidue(t *testing.T) {
	// Regression test: when CREATE FUNCTION fails, mysql.func should not keep a residue
	// entry that may be loaded on later infoschema reload.
	restore := expression.SetLoadUDFHookForTest(expression.MockLoadUDFForTest)
	t.Cleanup(restore)

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.InProcedure()
	tk.MustExec("use test")

	fpFail := "github.com/pingcap/tidb/pkg/ddl/failAfterCreateLoadableFunctionInserted"
	testfailpoint.Enable(t, fpFail, "return(true)")
	t.Cleanup(func() {
		// Best-effort cleanup if DROP FUNCTION is unimplemented in this fork.
		expression.DropLoadableFunction("udf_residue")
		tk.MustExec("delete from mysql.func where name='udf_residue' and type='function'")
	})

	// CREATE FUNCTION fails (simulated by failpoint after INSERT).
	err := tk.ExecToErr("create function udf_residue returns integer soname 'udf1.so'")
	require.Error(t, err)

	// No metadata residue, and it isn't callable.
	tk.MustQuery("select name from mysql.func where name='udf_residue'").Check(testkit.Rows())
	tk.MustGetErrCode("select udf_residue(1)", 1305)

	// Later unrelated DDL should not "resurrect" a ghost UDF.
	tk.MustExec("create procedure reload_udf_residue_p() begin select 1; end;")
	tk.MustGetErrCode("select udf_residue(1)", 1305)
	tk.MustExec("drop procedure reload_udf_residue_p")
}
