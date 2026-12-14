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

package executor_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/ddl/placement"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/terror"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	storeerr "github.com/pingcap/tidb/pkg/store/driver/error"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/external"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
)

func TestSelectCheckVisibility(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (a varchar(10) key, b int,index idx(b))")
	tk.MustExec("insert into t values('1',1)")
	tk.MustExec("begin")
	txn, err := tk.Session().Txn(false)
	require.NoError(t, err)
	ts := txn.StartTS()
	sessionStore := tk.Session().GetStore().(tikv.Storage)
	// Update gc safe time for check data visibility.
	sessionStore.UpdateTxnSafePointCache(ts+1, time.Now())
	checkSelectResultError := func(sql string, expectErr *terror.Error) {
		re, err := tk.Exec(sql)
		require.NoError(t, err)
		defer re.Close()
		_, err = session.ResultSetToStringSlice(context.Background(), tk.Session(), re)
		require.Error(t, err)
		require.True(t, expectErr.Equal(err))
	}
	// Test point get.
	checkSelectResultError("select * from t where a='1'", storeerr.ErrTxnAbortedByGC)
	// Test batch point get.
	checkSelectResultError("select * from t where a in ('1','2')", storeerr.ErrTxnAbortedByGC)
	// Test Index look up read.
	checkSelectResultError("select * from t where b > 0 ", storeerr.ErrTxnAbortedByGC)
	// Test Index read.
	checkSelectResultError("select b from t where b > 0 ", storeerr.ErrTxnAbortedByGC)
	// Test table read.
	checkSelectResultError("select * from t", storeerr.ErrTxnAbortedByGC)
}

func TestReturnValues(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.Session().GetSessionVars().EnableClusteredIndex = vardef.ClusteredIndexDefModeIntOnly
	tk.MustExec("create table t (a varchar(64) primary key, b int)")
	tk.MustExec("insert t values ('a', 1), ('b', 2), ('c', 3)")
	tk.MustExec("begin pessimistic")
	tk.MustQuery("select * from t where a = 'b' for update").Check(testkit.Rows("b 2"))
	tid := external.GetTableByName(t, tk, "test", "t").Meta().ID
	idxVal, err := codec.EncodeKey(tk.Session().GetSessionVars().StmtCtx.TimeZone(), nil, types.NewStringDatum("b"))
	require.NoError(t, err)
	pk := tablecodec.EncodeIndexSeekKey(tid, 1, idxVal)
	txnCtx := tk.Session().GetSessionVars().TxnCtx
	val, ok := txnCtx.GetKeyInPessimisticLockCache(pk)
	require.True(t, ok)
	handle, err := tablecodec.DecodeHandleInIndexValue(val)
	require.NoError(t, err)
	rowKey := tablecodec.EncodeRowKeyWithHandle(tid, handle)
	_, ok = txnCtx.GetKeyInPessimisticLockCache(rowKey)
	require.True(t, ok)
	tk.MustExec("rollback")
}

func mustExecDDL(tk *testkit.TestKit, t *testing.T, sql string, dom *domain.Domain) {
	tk.MustExec(sql)
	require.NoError(t, dom.Reload())
}

func TestMemCacheReadLock(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.EnableTableLock = true
	})
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.Session().GetSessionVars().EnablePointGetCache = true
	defer func() {
		tk.Session().GetSessionVars().EnablePointGetCache = false
		tk.MustExec("drop table if exists point")
	}()

	tk.MustExec("drop table if exists point")
	tk.MustExec("create table point (id int primary key, c int, d varchar(10), unique c_d (c, d))")
	tk.MustExec("insert point values (1, 1, 'a')")
	tk.MustExec("insert point values (2, 2, 'b')")

	// Simply check the cached results.
	mustExecDDL(tk, t, "lock tables point read", dom)
	tk.MustQuery("select id from point where id = 1").Check(testkit.Rows("1"))
	tk.MustQuery("select id from point where id = 1").Check(testkit.Rows("1"))
	mustExecDDL(tk, t, "unlock tables", dom)

	cases := []struct {
		sql string
		r1  bool
		r2  bool
	}{
		{"explain analyze select * from point where id = 1", false, false},
		{"explain analyze select * from point where id in (1, 2)", false, false},

		// Cases for not exist keys.
		{"explain analyze select * from point where id = 3", true, true},
		{"explain analyze select * from point where id in (1, 3)", true, true},
		{"explain analyze select * from point where id in (3, 4)", true, true},
	}

	for _, ca := range cases {
		mustExecDDL(tk, t, "lock tables point read", dom)

		rows := tk.MustQuery(ca.sql).Rows()
		require.Lenf(t, rows, 1, "%v", ca.sql)
		explain := fmt.Sprintf("%v", rows[0])
		require.Regexp(t, ".*num_rpc.*", explain)

		rows = tk.MustQuery(ca.sql).Rows()
		require.Len(t, rows, 1)
		explain = fmt.Sprintf("%v", rows[0])
		ok := strings.Contains(explain, "num_rpc")
		require.Equalf(t, ok, ca.r1, "%v", ca.sql)
		mustExecDDL(tk, t, "unlock tables", dom)

		rows = tk.MustQuery(ca.sql).Rows()
		require.Len(t, rows, 1)
		explain = fmt.Sprintf("%v", rows[0])
		require.Regexp(t, ".*num_rpc.*", explain)

		// Test cache release after unlocking tables.
		mustExecDDL(tk, t, "lock tables point read", dom)
		rows = tk.MustQuery(ca.sql).Rows()
		require.Len(t, rows, 1)
		explain = fmt.Sprintf("%v", rows[0])
		require.Regexp(t, ".*num_rpc.*", explain)

		rows = tk.MustQuery(ca.sql).Rows()
		require.Len(t, rows, 1)
		explain = fmt.Sprintf("%v", rows[0])
		ok = strings.Contains(explain, "num_rpc")
		require.Equal(t, ok, ca.r2, "%v", ca.sql)

		mustExecDDL(tk, t, "unlock tables", dom)
		mustExecDDL(tk, t, "lock tables point read", dom)

		rows = tk.MustQuery(ca.sql).Rows()
		require.Len(t, rows, 1)
		explain = fmt.Sprintf("%v", rows[0])
		require.Regexp(t, ".*num_rpc.*", explain)

		mustExecDDL(tk, t, "unlock tables", dom)
	}
}

func TestPartitionMemCacheReadLock(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.EnableTableLock = true
	})
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.Session().GetSessionVars().EnablePointGetCache = true
	defer func() {
		tk.Session().GetSessionVars().EnablePointGetCache = false
		tk.MustExec("drop table if exists point")
	}()

	tk.MustExec("drop table if exists point")
	tk.MustExec("create table point (id int unique key, c int, d varchar(10)) partition by hash (id) partitions 4")
	tk.MustExec("insert point values (1, 1, 'a')")
	tk.MustExec("insert point values (2, 2, 'b')")

	// Confirm _tidb_rowid will not be duplicated.
	tk.MustQuery("select distinct(_tidb_rowid) from point order by _tidb_rowid").Check(testkit.Rows("1", "2"))

	mustExecDDL(tk, t, "lock tables point read", dom)

	tk.MustQuery("select _tidb_rowid from point where id = 1").Check(testkit.Rows("1"))
	mustExecDDL(tk, t, "unlock tables", dom)

	tk.MustQuery("select _tidb_rowid from point where id = 1").Check(testkit.Rows("1"))
	tk.MustExec("update point set id = -id")

	// Test cache release after unlocking tables.
	mustExecDDL(tk, t, "lock tables point read", dom)
	tk.MustQuery("select _tidb_rowid from point where id = 1").Check(testkit.Rows())

	tk.MustQuery("select _tidb_rowid from point where id = -1").Check(testkit.Rows("1"))
	tk.MustQuery("select _tidb_rowid from point where id = -1").Check(testkit.Rows("1"))
	tk.MustQuery("select _tidb_rowid from point where id = -2").Check(testkit.Rows("2"))

	mustExecDDL(tk, t, "unlock tables", dom)
}

func TestPointGetLockExistKey(t *testing.T) {
	testLock := func(t *testing.T, rc bool, key string, tableName string) {
		store := testkit.CreateMockStore(t)
		tk1, tk2 := testkit.NewTestKit(t, store), testkit.NewTestKit(t, store)

		tk1.MustExec("use test")
		tk2.MustExec("use test")
		tk1.Session().GetSessionVars().EnableClusteredIndex = vardef.ClusteredIndexDefModeIntOnly

		tk1.MustExec(fmt.Sprintf("drop table if exists %s", tableName))
		tk1.MustExec(fmt.Sprintf("create table %s(id int, v int, k int, %s key0(id, v))", tableName, key))
		tk1.MustExec(fmt.Sprintf("insert into %s values(1, 1, 1)", tableName))

		if rc {
			tk1.MustExec("set tx_isolation = 'READ-COMMITTED'")
			tk2.MustExec("set tx_isolation = 'READ-COMMITTED'")
		}

		// select for update
		tk1.MustExec("begin pessimistic")
		tk2.MustExec("begin pessimistic")
		// lock exist key
		tk1.MustExec(fmt.Sprintf("select * from %s where id = 1 and v = 1 for update", tableName))
		// read committed will not lock non-exist key
		if rc {
			tk1.MustExec(fmt.Sprintf("select * from %s where id = 2 and v = 2 for update", tableName))
		}
		tk2.MustExec(fmt.Sprintf("insert into %s values(2, 2, 2)", tableName))
		var wg3 util.WaitGroupWrapper
		wg3.Run(func() {
			tk2.MustExec(fmt.Sprintf("insert into %s values(1, 1, 10)", tableName))
			// tk2.MustExec(fmt.Sprintf("insert into %s values(1, 1, 10)", tableName))
		})
		time.Sleep(150 * time.Millisecond)
		tk1.MustExec(fmt.Sprintf("update %s set v = 2 where id = 1 and v = 1", tableName))
		tk1.MustExec("commit")
		wg3.Wait()
		tk2.MustExec("commit")
		tk1.MustQuery(fmt.Sprintf("select * from %s", tableName)).Check(testkit.Rows(
			"1 2 1",
			"2 2 2",
			"1 1 10",
		))

		// update
		tk1.MustExec("begin pessimistic")
		tk2.MustExec("begin pessimistic")
		// lock exist key
		tk1.MustExec(fmt.Sprintf("update %s set v = 3 where id = 2 and v = 2", tableName))
		// read committed will not lock non-exist key
		if rc {
			tk1.MustExec(fmt.Sprintf("update %s set v =4 where id = 3 and v = 3", tableName))
		}
		tk2.MustExec(fmt.Sprintf("insert into %s values(3, 3, 3)", tableName))
		var wg2 util.WaitGroupWrapper
		wg2.Run(func() {
			tk2.MustExec(fmt.Sprintf("insert into %s values(2, 2, 20)", tableName))
		})
		time.Sleep(150 * time.Millisecond)
		tk1.MustExec("commit")
		wg2.Wait()
		tk2.MustExec("commit")
		tk1.MustQuery(fmt.Sprintf("select * from %s", tableName)).Check(testkit.Rows(
			"1 2 1",
			"2 3 2",
			"1 1 10",
			"3 3 3",
			"2 2 20",
		))

		// delete
		tk1.MustExec("begin pessimistic")
		tk2.MustExec("begin pessimistic")
		// lock exist key
		tk1.MustExec(fmt.Sprintf("delete from %s where id = 3 and v = 3", tableName))
		// read committed will not lock non-exist key
		if rc {
			tk1.MustExec(fmt.Sprintf("delete from %s where id = 4 and v = 4", tableName))
		}
		tk2.MustExec(fmt.Sprintf("insert into %s values(4, 4, 4)", tableName))
		var wg1 util.WaitGroupWrapper
		wg1.Run(func() {
			tk2.MustExec(fmt.Sprintf("insert into %s values(3, 3, 30)", tableName))
		})
		time.Sleep(50 * time.Millisecond)
		tk1.MustExec("commit")
		wg1.Wait()
		tk2.MustExec("commit")
		tk1.MustQuery(fmt.Sprintf("select * from %s", tableName)).Check(testkit.Rows(
			"1 2 1",
			"2 3 2",
			"1 1 10",
			"2 2 20",
			"4 4 4",
			"3 3 30",
		))
	}

	for i, one := range []struct {
		rc  bool
		key string
	}{
		{rc: false, key: "primary key"},
		{rc: false, key: "unique key"},
		{rc: true, key: "primary key"},
		{rc: true, key: "unique key"},
	} {
		tableName := fmt.Sprintf("t_%d", i)
		t.Run(tableName, func(t *testing.T) {
			func(rc bool, key string, tableName string) {
				testLock(t, rc, key, tableName)
			}(one.rc, one.key, tableName)
		})
	}
}

func TestWithTiDBSnapshot(t *testing.T) {
	// Fix issue https://github.com/pingcap/tidb/issues/22436
	// Point get should not use math.MaxUint64 when variable @@tidb_snapshot is set.
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists xx")
	tk.MustExec(`create table xx (id int key)`)
	tk.MustExec(`insert into xx values (1), (7)`)

	// Unrelated code, to make this test pass in the unit test.
	// The `tikv_gc_safe_point` global variable must be there, otherwise the 'set @@tidb_snapshot' operation fails.
	timeSafe := time.Now().Add(-48 * 60 * 60 * time.Second).Format("20060102-15:04:05 -0700 MST")
	safePointSQL := `INSERT HIGH_PRIORITY INTO mysql.tidb VALUES ('tikv_gc_safe_point', '%[1]s', '')
			       ON DUPLICATE KEY
			       UPDATE variable_value = '%[1]s'`
	tk.MustExec(fmt.Sprintf(safePointSQL, timeSafe))

	// Record the current tso.
	tk.MustExec("begin")
	tso := tk.Session().GetSessionVars().TxnCtx.StartTS
	tk.MustExec("rollback")
	require.True(t, tso > 0)

	// Insert data.
	tk.MustExec("insert into xx values (8)")

	// Change the snapshot before the tso, the inserted data should not be seen.
	tk.MustExec(fmt.Sprintf("set @@tidb_snapshot = '%d'", tso))
	tk.MustQuery("select * from xx where id = 8").Check(testkit.Rows())

	tk.MustQuery("select * from xx").Check(testkit.Rows("1", "7"))
}

func TestPointGetPartitionedReuseAndTableDualPlanCacheOff(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create table t_pg_part (id int primary key, v int) partition by range (id) (
		partition p0 values less than (10),
		partition p1 values less than (20)
	)`)
	tk.MustExec("insert into t_pg_part values (5, 50), (15, 150)")
	tk.MustExec("prepare s from 'select id, v from t_pg_part where id = ?'")

	tk.MustExec("set @a = 5")
	tk.MustQuery("execute s using @a").Check(testkit.Rows("5 50"))
	tk.MustExec("set @a = 15")
	tk.MustQuery("execute s using @a").Check(testkit.Rows("15 150"))

	// Out-of-range partition pruning with prepared plan cache disabled must cleanly return 0 rows.
	tk.MustExec("set @@tidb_enable_prepared_plan_cache = OFF")
	tk.MustExec("set @a = 999")
	tk.MustQuery("execute s using @a").Check(testkit.Rows())
	tk.MustExec("set @a = 5")
	tk.MustQuery("execute s using @a").Check(testkit.Rows("5 50"))
}

func TestPointGetPartitionedReuseStateRefresh(t *testing.T) {
	oldConf := *config.GetGlobalConfig()
	defer config.StoreGlobalConfig(&oldConf)
	oldLocalTxn := vardef.EnableLocalTxn.Load()
	defer vardef.EnableLocalTxn.Store(oldLocalTxn)
	defer variable.SetEnableAdaptiveReplicaRead(false)
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create placement policy p_bj leader_constraints="[+zone=bj]"`)
	tk.MustExec(`create table t_pg_refresh (id int primary key, v int) partition by range (id) (
		partition p0 values less than (10) placement policy=p_bj,
		partition p1 values less than (20)
	)`)
	tk.MustExec("insert into t_pg_refresh values (5, 50), (15, 150)")

	stmtID, _, _, err := tk.Session().PrepareStmt("select id, v from t_pg_refresh where id = ?")
	require.NoError(t, err)
	psStmt := tk.Session().GetSessionVars().PreparedStmts[stmtID].(*plannercore.PlanCacheStmt)

	execPrepared := func(id int) [][]any {
		ctx := context.Background()
		rs, execErr := tk.Session().ExecutePreparedStmt(ctx, stmtID, expression.Args2Expressions4Test(id))
		require.NoError(t, execErr)
		rows, readErr := session.ResultSetToStringSlice(ctx, tk.Session(), rs)
		require.NoError(t, rs.Close())
		require.NoError(t, readErr)
		out := make([][]any, len(rows))
		for i := range rows {
			out[i] = make([]any, len(rows[i]))
			for j := range rows[i] {
				out[i][j] = rows[i][j]
			}
		}
		return out
	}

	// 1. Initial execution populates PsStmt.PointGet.Executor and marks StmtCtx.IsTiKV.
	rows := execPrepared(15)
	require.Len(t, rows, 1)
	require.True(t, tk.Session().GetSessionVars().StmtCtx.IsTiKV.Load())
	firstExec, ok := psStmt.PointGet.Executor.(*executor.PointGetExecutor)
	require.True(t, ok)
	require.NotNil(t, firstExec)
	st := executor.InspectPointGetExecutorForTest(firstExec)
	require.Equal(t, kv.GlobalTxnScope, st.TxnScope)
	require.Equal(t, kv.GlobalTxnScope, st.ReadReplicaScope)
	require.Equal(t, kv.ReplicaReadLeader, st.SnapReplicaRead)
	require.Equal(t, time.Second, st.SnapLoadBasedThreshold)
	require.False(t, st.HasMatchStoreLabels)
	require.False(t, st.HasReplicaReadAdjuster)

	// 2. Reused execution on another partition (both hit and miss) keeps IsTiKV=true and reuses the same executor.
	rows = execPrepared(5)
	require.Len(t, rows, 1)
	require.True(t, tk.Session().GetSessionVars().StmtCtx.IsTiKV.Load())
	require.Same(t, firstExec, psStmt.PointGet.Executor)

	rows = execPrepared(6)
	require.Empty(t, rows)
	require.True(t, tk.Session().GetSessionVars().StmtCtx.IsTiKV.Load())
	require.Same(t, firstExec, psStmt.PointGet.Executor)

	// 3. Out-of-range partition pruning returns TableDual without touching TiKV (IsTiKV=false) while preserving cached executor.
	rows = execPrepared(999)
	require.Empty(t, rows)
	require.False(t, tk.Session().GetSessionVars().StmtCtx.IsTiKV.Load())
	require.Same(t, firstExec, psStmt.PointGet.Executor)

	// 4. Follower read + load-based threshold refresh on reuse.
	tk.MustExec("set @@tidb_replica_read = 'follower'")
	tk.MustExec("set @@tidb_load_based_replica_read_threshold = '50ms'")
	rows = execPrepared(15)
	require.Len(t, rows, 1)
	require.True(t, tk.Session().GetSessionVars().StmtCtx.IsTiKV.Load())
	require.Same(t, firstExec, psStmt.PointGet.Executor)
	st = executor.InspectPointGetExecutorForTest(firstExec)
	require.Equal(t, kv.ReplicaReadFollower, st.SnapReplicaRead)
	require.Equal(t, 50*time.Millisecond, st.SnapLoadBasedThreshold)
	require.False(t, st.HasMatchStoreLabels)
	require.False(t, st.HasReplicaReadAdjuster)

	// 5. Configure DC label "sh" -> "bj" -> "sh" and switch to closest-replicas & closest-adaptive; verify scope and adjuster refresh.
	shConf := *config.GetGlobalConfig()
	shConf.Labels = map[string]string{placement.DCLabelKey: "sh"}
	config.StoreGlobalConfig(&shConf)
	variable.SetEnableAdaptiveReplicaRead(true)
	tk.MustExec("set @@tidb_replica_read = 'closest-replicas'")
	rows = execPrepared(15)
	require.Len(t, rows, 1)
	st = executor.InspectPointGetExecutorForTest(firstExec)
	require.Equal(t, "sh", st.ReadReplicaScope)
	require.Equal(t, kv.ReplicaReadClosest, st.SnapReplicaRead)
	require.True(t, st.HasMatchStoreLabels)
	require.False(t, st.HasReplicaReadAdjuster)

	bjConf := *config.GetGlobalConfig()
	bjConf.Labels = map[string]string{placement.DCLabelKey: "bj"}
	config.StoreGlobalConfig(&bjConf)
	rows = execPrepared(15)
	require.Len(t, rows, 1)
	st = executor.InspectPointGetExecutorForTest(firstExec)
	require.Equal(t, "bj", st.ReadReplicaScope)
	require.Equal(t, kv.ReplicaReadClosest, st.SnapReplicaRead)
	require.True(t, st.HasMatchStoreLabels)
	config.StoreGlobalConfig(&shConf)

	tk.MustExec("set @@tidb_replica_read = 'closest-adaptive'")
	rows = execPrepared(15)
	require.Len(t, rows, 1)
	st = executor.InspectPointGetExecutorForTest(firstExec)
	require.Equal(t, kv.GlobalReplicaScope, st.ReadReplicaScope)
	require.Equal(t, kv.ReplicaReadClosestAdaptive, st.SnapReplicaRead)
	require.False(t, st.HasMatchStoreLabels)
	require.True(t, st.HasReplicaReadAdjuster)

	// 6. Placement policy txn_scope validation on reused PointGetExecutor.
	vardef.EnableLocalTxn.Store(true)
	tk.Session().GetSessionVars().TxnScope = kv.NewLocalTxnScopeVar("sh")
	// Partition p1 has no conflicting leader DC constraint, so local ("sh") txn_scope succeeds.
	rows = execPrepared(15)
	require.Len(t, rows, 1)
	st = executor.InspectPointGetExecutorForTest(firstExec)
	require.Equal(t, "sh", st.TxnScope)
	// Partition p0 requires primary_region="bj", so reused PointGetExecutor must reject local ("sh") txn_scope.
	_, err = tk.Session().ExecutePreparedStmt(context.Background(), stmtID, expression.Args2Expressions4Test(5))
	require.Error(t, err)
	terr, ok := errors.Cause(err).(*terror.Error)
	require.True(t, ok)
	require.Equal(t, errors.ErrCode(errno.ErrPlacementPolicyCheck), terr.Code())
	require.ErrorContains(t, err, "can not be read by sh txn_scope")

	// 7. Reset back to leader, 0s threshold, and global scope; verify typed-nil cleanup does not panic and clears flags.
	config.StoreGlobalConfig(&oldConf)
	vardef.EnableLocalTxn.Store(oldLocalTxn)
	tk.Session().GetSessionVars().TxnScope = kv.NewGlobalTxnScopeVar()
	tk.MustExec("set @@tidb_replica_read = 'leader'")
	tk.MustExec("set @@tidb_load_based_replica_read_threshold = '0s'")
	rows = execPrepared(5)
	require.Len(t, rows, 1)
	require.Same(t, firstExec, psStmt.PointGet.Executor)
	st = executor.InspectPointGetExecutorForTest(firstExec)
	require.Equal(t, kv.GlobalTxnScope, st.TxnScope)
	require.Equal(t, kv.ReplicaReadLeader, st.SnapReplicaRead)
	require.Zero(t, st.SnapLoadBasedThreshold)
	require.False(t, st.HasMatchStoreLabels)
	require.False(t, st.HasReplicaReadAdjuster)
}

func TestKeyPartitionDecimalAndNegativeZeroUpdatePointGet(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// Case 1: Table.UpdateRecord with untouched DECIMAL differing only in scale (1.0 vs 1.00).
	// Datum.Compare(1.0, 1.00) == 0 (touched[0] == false), while KEY(d) CRC32("1.0")%16 != CRC32("1.00")%16.
	tk.MustExec("create table t_key_dec (d decimal(10, 2) not null, v int, unique key uk(d)) partition by key(d) partitions 16")
	tbl := external.GetTableByName(t, tk, "test", "t_key_dec")
	tk.MustExec("begin")
	txn, err := tk.Session().Txn(true)
	require.NoError(t, err)
	dec1 := types.NewDecFromStringForTest("1.0")
	dec2 := types.NewDecFromStringForTest("1.00")
	oldDecDatum := types.NewDecimalDatum(dec1)
	oldDecDatum.SetLength(10)
	oldDecDatum.SetFrac(1)
	newDecDatum := types.NewDecimalDatum(dec2)
	newDecDatum.SetLength(10)
	newDecDatum.SetFrac(2)
	oldRow := []types.Datum{oldDecDatum, types.NewIntDatum(10)}
	h, err := tbl.AddRecord(tk.Session().GetTableCtx(), txn, oldRow)
	require.NoError(t, err)
	newRow := []types.Datum{newDecDatum, types.NewIntDatum(20)}
	require.NoError(t, tbl.UpdateRecord(tk.Session().GetTableCtx(), txn, h, oldRow, newRow, []bool{false, true}))
	tk.MustExec("commit")
	tk.MustExec("admin check table t_key_dec")

	tk.MustExec("prepare s_dec from 'select v from t_key_dec where d = ?'")
	tk.MustExec("set @d = 1.00")
	tk.MustQuery("execute s_dec using @d").Check(testkit.Rows("20"))
	tk.MustExec("set @d = 1.0")
	tk.MustQuery("execute s_dec using @d").Check(testkit.Rows("20"))

	// Case 2: SQL UPDATE of DOUBLE +0.0 to -0.0 on KEY(f) partition table.
	// write.go marks modified[1] == false because Datum.Compare(+0.0, -0.0) == 0, while CRC32("0")%4 != CRC32("-0")%4.
	tk.MustExec("create table t_key_dbl (id int, f double not null, v int, unique key uk(f)) partition by key(f) partitions 4")
	tk.MustExec("insert into t_key_dbl values (1, 0, 10)")
	tk.MustExec("update t_key_dbl set f = -0e0, v = 20 where f = 0")
	tk.MustExec("admin check table t_key_dbl")
	tk.MustQuery("select id, v from t_key_dbl").Check(testkit.Rows("1 20"))
}

func TestFastKeyPartitionPointGetEdgeCasesAndConcurrentPlanCache(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// 1. Non-binary collation (utf8mb4_general_ci) + virtual generated column + nullable unique key on KEY(col).
	tk.MustExec(`create table t_key_ci (
		id int,
		k varchar(32) collate utf8mb4_general_ci,
		v int,
		vg int as (v + 100) virtual,
		unique key uk(k)
	) partition by key(k) partitions 8`)
	tk.MustExec("insert into t_key_ci (id, k, v) values (1, 'AbC ', 10), (2, 'xyz', 20), (3, null, 30)")
	tk.MustExec("prepare s_ci from 'select id, v, vg from t_key_ci where k = ?'")
	tk.MustExec("set @k = 'abc'")
	tk.MustQuery("execute s_ci using @k").Check(testkit.Rows("1 10 110"))
	tk.MustExec("set @k = 'XYZ   '")
	tk.MustQuery("execute s_ci using @k").Check(testkit.Rows("2 20 120"))
	tk.MustExec("set @k = 'missing'")
	tk.MustQuery("execute s_ci using @k").Check(testkit.Rows())
	tk.MustExec("set @k = null")
	tk.MustQuery("execute s_ci using @k").Check(testkit.Rows())

	// 2. Unsigned BIGINT and negative signed BIGINT PKIsHandle KEY(col).
	tk.MustExec("create table t_key_u64 (id bigint unsigned primary key, v int) partition by key(id) partitions 8")
	tk.MustExec("insert into t_key_u64 values (0, 1), (18446744073709551615, 2)")
	tk.MustExec("prepare s_u64 from 'select v from t_key_u64 where id = ?'")
	tk.MustExec("set @u = 18446744073709551615")
	tk.MustQuery("execute s_u64 using @u").Check(testkit.Rows("2"))
	tk.MustExec("set @u = 0")
	tk.MustQuery("execute s_u64 using @u").Check(testkit.Rows("1"))

	tk.MustExec("create table t_key_i64 (id bigint primary key, v int) partition by key(id) partitions 8")
	tk.MustExec("insert into t_key_i64 values (-9223372036854775808, 11), (-1, 12), (42, 13)")
	tk.MustExec("prepare s_i64 from 'select v from t_key_i64 where id = ?'")
	for _, tc := range []struct {
		id  int64
		exp string
	}{
		{-9223372036854775808, "11"},
		{-1, "12"},
		{42, "13"},
	} {
		tk.MustExec(fmt.Sprintf("set @i = %d", tc.id))
		tk.MustQuery("execute s_i64 using @i").Check(testkit.Rows(tc.exp))
	}

	// 3. Concurrent sessions sharing Instance Plan Cache on KEY(col) partitioned table with virtual column.
	tk.MustExec(`create table t_key_conc (
		k varchar(64) not null primary key clustered,
		v int not null,
		vg int as (v * 2) virtual
	) character set ascii collate ascii_bin partition by key(k) partitions 16`)
	const numRows = 32
	for i := range numRows {
		tk.MustExec("insert into t_key_conc (k, v) values (?, ?)", fmt.Sprintf("key_%04d", i), i)
	}
	tk.MustExec("set global tidb_enable_instance_plan_cache = ON")
	defer tk.MustExec("set global tidb_enable_instance_plan_cache = DEFAULT")

	const workers = 4
	const iters = 40
	tks := make([]*testkit.TestKit, workers)
	for w := range workers {
		tks[w] = testkit.NewTestKit(t, store)
		tks[w].MustExec("use test")
		tks[w].MustExec("prepare s_conc from 'select v, vg from t_key_conc where k = ?'")
	}

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := range workers {
		wg.Add(1)
		go func(workerID int, wtk *testkit.TestKit) {
			defer wg.Done()
			ctx := context.Background()
			stmtID := wtk.Session().GetSessionVars().PreparedStmtNameToID["s_conc"]
			for i := range iters {
				idx := (workerID*7 + i) % numRows
				key := fmt.Sprintf("key_%04d", idx)
				rs, err := wtk.Session().ExecutePreparedStmt(ctx, stmtID, expression.Args2Expressions4Test(key))
				if err != nil {
					errCh <- err
					return
				}
				rows, readErr := session.ResultSetToStringSlice(ctx, wtk.Session(), rs)
				closeErr := rs.Close()
				if readErr != nil {
					errCh <- readErr
					return
				}
				if closeErr != nil {
					errCh <- closeErr
					return
				}
				if len(rows) != 1 || rows[0][0] != fmt.Sprintf("%d", idx) || rows[0][1] != fmt.Sprintf("%d", idx*2) {
					errCh <- fmt.Errorf("unexpected rows for %s: %v", key, rows)
					return
				}
			}
		}(w, tks[w])
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		require.NoError(t, err)
	}
}

func BenchmarkPartitionedKeyPointGetExecute(b *testing.B) {
	store := testkit.CreateMockStore(b)
	tk := testkit.NewTestKit(b, store)
	tk.MustExec("use test")
	tk.MustExec(`create table usertable (
		YCSB_KEY varchar(64) not null primary key clustered,
		FIELD0 varchar(100), FIELD1 varchar(100), FIELD2 varchar(100), FIELD3 varchar(100), FIELD4 varchar(100),
		FIELD5 varchar(100), FIELD6 varchar(100), FIELD7 varchar(100), FIELD8 varchar(100), FIELD9 varchar(100)
	) character set ascii collate ascii_bin partition by key(YCSB_KEY) partitions 64`)
	val := strings.Repeat("a", 100)
	const numKeys = 64
	keys := make([]string, numKeys)
	for i := range numKeys {
		keys[i] = fmt.Sprintf("user%020d", i)
		tk.MustExec("insert into usertable values (?,?,?,?,?,?,?,?,?,?,?)",
			keys[i], val, val, val, val, val, val, val, val, val, val)
	}
	stmtID, _, _, err := tk.Session().PrepareStmt("select * from usertable where YCSB_KEY = ?")
	require.NoError(b, err)
	args := make([][]expression.Expression, numKeys)
	for i := range numKeys {
		args[i] = expression.Args2Expressions4Test(keys[i])
	}
	ctx := context.Background()
	// Warm up plan cache and executor cache.
	rs, err := tk.Session().ExecutePreparedStmt(ctx, stmtID, args[0])
	require.NoError(b, err)
	chk := rs.NewChunk(nil)
	require.NoError(b, rs.Next(ctx, chk))
	require.Equal(b, 1, chk.NumRows())
	require.NoError(b, rs.Close())

	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		rs, err := tk.Session().ExecutePreparedStmt(ctx, stmtID, args[i%numKeys])
		if err != nil {
			b.Fatal(err)
		}
		chk.Reset()
		if err := rs.Next(ctx, chk); err != nil {
			b.Fatal(err)
		}
		if chk.NumRows() != 1 {
			b.Fatalf("expected 1 row, got %d", chk.NumRows())
		}
		if err := rs.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
