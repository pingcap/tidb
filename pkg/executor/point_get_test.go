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
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl/placement"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/terror"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/session/sessionapi"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	storeerr "github.com/pingcap/tidb/pkg/store/driver/error"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/external"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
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
	oldAdaptive := variable.IsAdaptiveReplicaReadEnabled()
	defer variable.SetEnableAdaptiveReplicaRead(oldAdaptive)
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

	execPrepared := func(id int, expectedChunkCap int) [][]any {
		ctx := context.Background()
		rs, execErr := tk.Session().ExecutePreparedStmt(ctx, stmtID, expression.Args2Expressions4Test(id))
		require.NoError(t, execErr)
		if expectedChunkCap > 0 {
			require.Equal(t, expectedChunkCap, rs.NewChunk(nil).Capacity())
		}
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

	// 1. Initial execution populates PsStmt.PointGet.Executor, keeps chunk initCap=1, and marks StmtCtx.IsTiKV.
	rows := execPrepared(15, 1)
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

	// 2. Reused execution on another partition (both hit and miss) keeps initCap=1, IsTiKV=true, and reuses the same executor.
	rows = execPrepared(5, 1)
	require.Len(t, rows, 1)
	require.True(t, tk.Session().GetSessionVars().StmtCtx.IsTiKV.Load())
	require.Same(t, firstExec, psStmt.PointGet.Executor)

	rows = execPrepared(6, 1)
	require.Empty(t, rows)
	require.True(t, tk.Session().GetSessionVars().StmtCtx.IsTiKV.Load())
	require.Same(t, firstExec, psStmt.PointGet.Executor)

	// 3. Out-of-range partition pruning returns TableDual without touching TiKV (IsTiKV=false) while preserving cached executor.
	rows = execPrepared(999, 0)
	require.Empty(t, rows)
	require.False(t, tk.Session().GetSessionVars().StmtCtx.IsTiKV.Load())
	require.Same(t, firstExec, psStmt.PointGet.Executor)

	if kerneltype.IsClassic() {
		// 4. Follower read + load-based threshold refresh on reuse (classic kernel only; tidb_replica_read is unsupported in next-gen).
		tk.MustExec("set @@tidb_replica_read = 'follower'")
		tk.MustExec("set @@tidb_load_based_replica_read_threshold = '50ms'")
		rows = execPrepared(15, 1)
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
		rows = execPrepared(15, 1)
		require.Len(t, rows, 1)
		st = executor.InspectPointGetExecutorForTest(firstExec)
		require.Equal(t, "sh", st.ReadReplicaScope)
		require.Equal(t, kv.ReplicaReadClosest, st.SnapReplicaRead)
		require.True(t, st.HasMatchStoreLabels)
		require.False(t, st.HasReplicaReadAdjuster)

		bjConf := *config.GetGlobalConfig()
		bjConf.Labels = map[string]string{placement.DCLabelKey: "bj"}
		config.StoreGlobalConfig(&bjConf)
		rows = execPrepared(15, 1)
		require.Len(t, rows, 1)
		st = executor.InspectPointGetExecutorForTest(firstExec)
		require.Equal(t, "bj", st.ReadReplicaScope)
		require.Equal(t, kv.ReplicaReadClosest, st.SnapReplicaRead)
		require.True(t, st.HasMatchStoreLabels)
		config.StoreGlobalConfig(&shConf)

		tk.MustExec("set @@tidb_replica_read = 'closest-adaptive'")
		rows = execPrepared(15, 1)
		require.Len(t, rows, 1)
		st = executor.InspectPointGetExecutorForTest(firstExec)
		require.Equal(t, kv.GlobalReplicaScope, st.ReadReplicaScope)
		require.Equal(t, kv.ReplicaReadClosestAdaptive, st.SnapReplicaRead)
		require.False(t, st.HasMatchStoreLabels)
		require.True(t, st.HasReplicaReadAdjuster)
	}

	// 6. Placement policy txn_scope validation on reused PointGetExecutor.
	shScopeConf := *config.GetGlobalConfig()
	shScopeConf.Labels = map[string]string{placement.DCLabelKey: "sh"}
	config.StoreGlobalConfig(&shScopeConf)
	vardef.EnableLocalTxn.Store(true)
	tk.Session().GetSessionVars().TxnScope = kv.NewLocalTxnScopeVar("sh")
	// Partition p1 has no conflicting leader DC constraint, so local ("sh") txn_scope succeeds.
	rows = execPrepared(15, 1)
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
	if kerneltype.IsClassic() {
		tk.MustExec("set @@tidb_replica_read = 'leader'")
		tk.MustExec("set @@tidb_load_based_replica_read_threshold = '0s'")
	}
	rows = execPrepared(5, 1)
	require.Len(t, rows, 1)
	require.Same(t, firstExec, psStmt.PointGet.Executor)
	st = executor.InspectPointGetExecutorForTest(firstExec)
	require.Equal(t, kv.GlobalTxnScope, st.TxnScope)
	require.Equal(t, kv.ReplicaReadLeader, st.SnapReplicaRead)
	if kerneltype.IsClassic() {
		require.Zero(t, st.SnapLoadBasedThreshold)
	}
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
	// write.go marks modified[1] == false because Datum.Compare(+0.0, -0.0) == 0,
	// while CRC32("0")%4 == 1 (p1) and CRC32("-0")%4 == 0 (p0).
	tk.MustExec("create table t_key_dbl (id int, f double not null, v int, unique key uk(f)) partition by key(f) partitions 4")
	tk.MustExec("insert into t_key_dbl values (1, 0, 10)")
	tk.MustQuery("select id, v from t_key_dbl partition (p1)").Check(testkit.Rows("1 10"))
	tk.MustQuery("select id, v from t_key_dbl partition (p0)").Check(testkit.Rows())
	tk.MustExec("update t_key_dbl set f = -0e0, v = 20 where f = 0")
	tk.MustExec("admin check table t_key_dbl")
	tk.MustQuery("select id, v from t_key_dbl partition (p1)").Check(testkit.Rows())
	tk.MustQuery("select id, v from t_key_dbl partition (p0)").Check(testkit.Rows("1 20"))
	tk.MustQuery("select id, v from t_key_dbl where f = -0e0").Check(testkit.Rows("1 20"))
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
	oldInstCache := tk.MustQuery("select @@global.tidb_enable_instance_plan_cache").Rows()[0][0].(string)
	tk.MustExec("set global tidb_enable_instance_plan_cache = ON")
	defer tk.MustExec(fmt.Sprintf("set global tidb_enable_instance_plan_cache = %s", oldInstCache))

	const workers = 4
	const iters = 40
	tks := make([]*testkit.TestKit, workers)
	for w := range workers {
		tks[w] = testkit.NewTestKit(t, store)
		tks[w].MustExec("use test")
		tks[w].MustExec("prepare s_conc from 'select v, vg from t_key_conc where k = ?'")
	}
	// Warm up the instance plan cache once so subsequent worker executions hit the shared cached plan.
	warmStmtID := tks[0].Session().GetSessionVars().PreparedStmtNameToID["s_conc"]
	warmRS, err := tks[0].Session().ExecutePreparedStmt(context.Background(), warmStmtID, expression.Args2Expressions4Test("key_0000"))
	require.NoError(t, err)
	_, err = session.ResultSetToStringSlice(context.Background(), tks[0].Session(), warmRS)
	require.NoError(t, warmRS.Close())
	require.NoError(t, err)

	var wg sync.WaitGroup
	var cacheHits atomic.Int64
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
				if wtk.Session().GetSessionVars().FoundInPlanCache {
					cacheHits.Add(1)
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
	require.Equal(t, int64(workers*iters), cacheHits.Load())
}

func TestPartitionedPointGetInstancePlanCacheFastCloneAndExplainRace(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	oldInstCache := tk.MustQuery("select @@global.tidb_enable_instance_plan_cache").Rows()[0][0].(string)
	tk.MustExec("set global tidb_enable_instance_plan_cache = ON")
	defer tk.MustExec(fmt.Sprintf("set global tidb_enable_instance_plan_cache = %s", oldInstCache))

	t.Run("ZeroParamLiteralHandle", func(t *testing.T) {
		tk.MustExec(`create table t_lit_handle (
			id int not null primary key,
			v int
		) partition by range (id) (
			partition p0 values less than (10),
			partition p1 values less than (20)
		)`)
		tk.MustExec("insert into t_lit_handle values (5, 50), (15, 150)")
		tk.MustExec("prepare s_hit from 'select v from t_lit_handle where id = 5'")
		for i := range 3 {
			tk.MustQuery("execute s_hit").Check(testkit.Rows("50"))
			if i > 0 {
				tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
			}
		}
		tk.MustExec("prepare s_dual from 'select v from t_lit_handle where id = 999'")
		for range 3 {
			tk.MustQuery("execute s_dual").Check(testkit.Rows())
		}
	})

	t.Run("CompositeKeyMixedLiteralAndParam", func(t *testing.T) {
		tk.MustExec(`create table t_mix_pk (
			a varchar(32) not null,
			b int not null,
			v int not null,
			primary key (a, b) clustered
		) character set ascii collate ascii_bin partition by key(a) partitions 16`)
		tk.MustExec("insert into t_mix_pk values ('user_key_1', 10, 999), ('user_key_1', 20, 1999)")
		tk.MustExec(`prepare s_mix from 'select v from t_mix_pk where a = "user_key_1" and b = ?'`)
		tk.MustExec("set @b = 10")
		tk.MustQuery("execute s_mix using @b").Check(testkit.Rows("999"))
		tk.MustQuery("execute s_mix using @b").Check(testkit.Rows("999"))
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
		tk.MustExec("set @b = 20")
		tk.MustQuery("execute s_mix using @b").Check(testkit.Rows("1999"))
		tk.MustExec("set @b = 10")
		tk.MustQuery("execute s_mix using @b").Check(testkit.Rows("999"))
	})

	t.Run("CBOPointGetPreservesAccessColsAvgRowSize", func(t *testing.T) {
		tk.MustExec(`create table t_cbo_avg (
			id int not null primary key,
			payload varchar(128) not null,
			vg int as (length(payload)) virtual
		) partition by key(id) partitions 4`)
		tk.MustExec("insert into t_cbo_avg (id, payload) values (1, repeat('x', 80)), (2, repeat('y', 80))")
		tk.MustExec("analyze table t_cbo_avg")

		stmtID, _, _, err := tk.Session().PrepareStmt("select id, payload, vg from t_cbo_avg where id = ?")
		require.NoError(t, err)
		psStmt := tk.Session().GetSessionVars().PreparedStmts[stmtID].(*plannercore.PlanCacheStmt)
		ctx := context.Background()

		for i, id := range []int{1, 2, 1} {
			rs, execErr := tk.Session().ExecutePreparedStmt(ctx, stmtID, expression.Args2Expressions4Test(id))
			require.NoError(t, execErr)
			rows, readErr := session.ResultSetToStringSlice(ctx, tk.Session(), rs)
			require.NoError(t, rs.Close())
			require.NoError(t, readErr)
			require.Len(t, rows, 1)
			if i >= 1 {
				require.True(t, tk.Session().GetSessionVars().FoundInPlanCache)
				require.NotNil(t, psStmt.PointGet.FastPlan)
				var pg *physicalop.PointGetPlan = psStmt.PointGet.FastPlan
				require.NotEmpty(t, pg.AccessCols())
				require.Greater(t, pg.GetAvgRowSize(), float64(0))
			}
		}
	})

	t.Run("SQLTextExecuteDetachesPublishedFastPlanAndConcurrentSessions", func(t *testing.T) {
		tkExec := testkit.NewTestKit(t, store)
		tkExplain := testkit.NewTestKit(t, store)
		tkExec.MustExec("use test")
		tkExplain.MustExec("use test")
		const targetConnID = uint64(9001)
		tkExec.Session().SetConnectionID(targetConnID)
		tkExplain.Session().SetConnectionID(9002)
		sm := &testkit.MockSessionManager{
			Conn: map[uint64]sessionapi.Session{
				targetConnID: tkExec.Session(),
			},
		}
		tkExec.Session().SetSessionManager(sm)
		tkExplain.Session().SetSessionManager(sm)

		tkExec.MustExec(`create table t_race_exp (
			id int not null primary key,
			v int
		) partition by range (id) (
			partition p0 values less than (10),
			partition p1 values less than (20)
		)`)
		tkExec.MustExec("insert into t_race_exp values (5, 50), (15, 150)")

		// 1. Binary-protocol ExecutePreparedStmt never publishes FastPlan to ProcessInfo and reuses FastPlan in place.
		binStmtID, _, _, err := tkExec.Session().PrepareStmt("select id, v from t_race_exp where id = ?")
		require.NoError(t, err)
		binPsStmt := tkExec.Session().GetSessionVars().PreparedStmts[binStmtID].(*plannercore.PlanCacheStmt)
		for range 2 {
			rs, execErr := tkExec.Session().ExecutePreparedStmt(context.Background(), binStmtID, expression.Args2Expressions4Test(5))
			require.NoError(t, execErr)
			_, readErr := session.ResultSetToStringSlice(context.Background(), tkExec.Session(), rs)
			require.NoError(t, rs.Close())
			require.NoError(t, readErr)
		}
		fpBin1 := binPsStmt.PointGet.FastPlan
		require.NotNil(t, fpBin1)
		rs, err := tkExec.Session().ExecutePreparedStmt(context.Background(), binStmtID, expression.Args2Expressions4Test(15))
		require.NoError(t, err)
		_, err = session.ResultSetToStringSlice(context.Background(), tkExec.Session(), rs)
		require.NoError(t, rs.Close())
		require.NoError(t, err)
		require.Same(t, fpBin1, binPsStmt.PointGet.FastPlan)

		// 2. SQL-text EXECUTE publishes the plan to ProcessInfo and must detach FastPlan so subsequent
		// executions do not overwrite fields of an already-published plan snapshot.
		tkExec.MustExec("prepare s_race from 'select id, v from t_race_exp where id = ?'")
		sqlStmtID := tkExec.Session().GetSessionVars().PreparedStmtNameToID["s_race"]
		sqlPsStmt := tkExec.Session().GetSessionVars().PreparedStmts[sqlStmtID].(*plannercore.PlanCacheStmt)

		tkExec.MustExec("set @k = 5")
		tkExec.MustQuery("execute s_race using @k").Check(testkit.Rows("5 50"))
		require.Nil(t, sqlPsStmt.PointGet.FastPlan)
		pi1 := tkExec.Session().ShowProcess()
		require.NotNil(t, pi1)
		plan1, ok := pi1.Plan.(*physicalop.PointGetPlan)
		require.True(t, ok)
		require.Equal(t, int64(5), plan1.Handle.IntValue())
		require.NotNil(t, plan1.PartitionIdx)
		require.Equal(t, 0, *plan1.PartitionIdx)
		tkExplain.MustQuery(fmt.Sprintf("explain for connection %d", targetConnID)).CheckContain("partition:p0")

		tkExec.MustExec("set @k = 15")
		tkExec.MustQuery("execute s_race using @k").Check(testkit.Rows("15 150"))
		require.Nil(t, sqlPsStmt.PointGet.FastPlan)
		pi2 := tkExec.Session().ShowProcess()
		plan2, ok := pi2.Plan.(*physicalop.PointGetPlan)
		require.True(t, ok)
		require.NotSame(t, plan1, plan2)
		// plan1 remains intact even after subsequent SQL-text EXECUTE on another partition.
		require.Equal(t, int64(5), plan1.Handle.IntValue())
		require.Equal(t, 0, *plan1.PartitionIdx)
		require.Equal(t, int64(15), plan2.Handle.IntValue())
		require.Equal(t, 1, *plan2.PartitionIdx)
		tkExplain.MustQuery(fmt.Sprintf("explain for connection %d", targetConnID)).CheckContain("partition:p1")

		// Explicit-transaction SQL-text EXECUTE keeps the *Execute wrapper in ProcessInfo.Plan
		// (stmt.PsStmt == nil) and must also detach FastPlan so subsequent executions cannot mutate it.
		tkExec.MustExec("begin")
		tkExec.MustExec("set @k = 5")
		tkExec.MustQuery("execute s_race using @k").Check(testkit.Rows("5 50"))
		require.Nil(t, sqlPsStmt.PointGet.FastPlan)
		piTxn := tkExec.Session().ShowProcess()
		require.NotNil(t, piTxn)
		execWrapper, ok := piTxn.Plan.(*plannercore.Execute)
		require.True(t, ok)
		txnChildPlan, ok := execWrapper.Plan.(*physicalop.PointGetPlan)
		require.True(t, ok)
		require.Equal(t, int64(5), txnChildPlan.Handle.IntValue())
		require.NotNil(t, txnChildPlan.PartitionIdx)
		require.Equal(t, 0, *txnChildPlan.PartitionIdx)
		tkExec.MustExec("commit")

		tkExec.MustExec("set @k = 15")
		tkExec.MustQuery("execute s_race using @k").Check(testkit.Rows("15 150"))
		require.Equal(t, int64(5), txnChildPlan.Handle.IntValue())
		require.Equal(t, 0, *txnChildPlan.PartitionIdx)

		// 3. Multi-session concurrent SQL-text EXECUTE + binary ExecutePreparedStmt sharing Instance Plan Cache.
		const workers = 4
		workerTKs := make([]*testkit.TestKit, workers)
		for w := range workers {
			workerTKs[w] = testkit.NewTestKit(t, store)
			workerTKs[w].MustExec("use test")
			workerTKs[w].MustExec("prepare s_race from 'select id, v from t_race_exp where id = ?'")
		}
		var wg sync.WaitGroup
		errCh := make(chan error, workers)
		for w := range workers {
			wg.Add(1)
			go func(workerID int, wtk *testkit.TestKit) {
				defer wg.Done()
				for i := range 30 {
					id, exp := 5, "50"
					if (workerID+i)%2 == 1 {
						id, exp = 15, "150"
					}
					if _, err := wtk.Exec(fmt.Sprintf("set @k = %d", id)); err != nil {
						errCh <- err
						return
					}
					rs, err := wtk.Exec("execute s_race using @k")
					if err != nil {
						errCh <- err
						return
					}
					rows, readErr := session.ResultSetToStringSlice(context.Background(), wtk.Session(), rs)
					closeErr := rs.Close()
					if readErr != nil {
						errCh <- readErr
						return
					}
					if closeErr != nil {
						errCh <- closeErr
						return
					}
					if len(rows) != 1 || rows[0][1] != exp {
						errCh <- fmt.Errorf("unexpected rows for id=%d: %v", id, rows)
						return
					}
				}
			}(w, workerTKs[w])
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			require.NoError(t, err)
		}
	})
}

type pointGetReuseLockHintClient struct {
	tikv.Client
	p0ID                 atomic.Int64
	p1ID                 atomic.Int64
	mode                 atomic.Int32 // 1: committed+skipped locks on p0; 2: verify clean hints on p1; 3: skipped lock without RuntimeStats
	p0GetCount           atomic.Int32
	p0SawSkippedHint     atomic.Bool
	p0SawCommittedHint   atomic.Bool
	p1GetCount           atomic.Int32
	p1LeakedResolvedLen  atomic.Int32
	p1LeakedCommittedLen atomic.Int32
}

func (c *pointGetReuseLockHintClient) SendRequest(
	ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration,
) (*tikvrpc.Response, error) {
	const (
		txnFirstLockID   = uint64(101)
		txnSkippedLockID = uint64(202)
	)
	mode := c.mode.Load()
	if mode == 0 {
		return c.Client.SendRequest(ctx, addr, req, timeout)
	}
	if req.Type == tikvrpc.CmdCheckTxnStatus && req.CheckTxnStatus().LockTs == txnFirstLockID {
		if mode == 1 {
			return &tikvrpc.Response{Resp: &kvrpcpb.CheckTxnStatusResponse{CommitVersion: txnFirstLockID + 1}}, nil
		}
		return &tikvrpc.Response{Resp: &kvrpcpb.CheckTxnStatusResponse{Action: kvrpcpb.Action_TTLExpireRollback}}, nil
	}
	if req.Type == tikvrpc.CmdResolveLock && req.ResolveLock().StartVersion == txnFirstLockID {
		return &tikvrpc.Response{Resp: &kvrpcpb.ResolveLockResponse{}}, nil
	}
	if req.Type != tikvrpc.CmdGet {
		return c.Client.SendRequest(ctx, addr, req, timeout)
	}
	tblID := tablecodec.DecodeTableID(req.Get().Key)
	if (mode == 1 || mode == 3) && tblID == c.p0ID.Load() {
		cnt := c.p0GetCount.Add(1)
		switch cnt {
		case 1:
			return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{Error: &kvrpcpb.KeyError{Locked: &kvrpcpb.LockInfo{
				Key:         req.Get().Key,
				PrimaryLock: req.Get().Key,
				LockVersion: txnFirstLockID,
				LockTtl:     1,
				TxnSize:     1,
				LockType:    kvrpcpb.Op_Put,
			}}}}, nil
		case 2:
			if mode == 1 && slices.Contains(req.CommittedLocks, txnFirstLockID) {
				c.p0SawCommittedHint.Store(true)
			}
			return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{Error: &kvrpcpb.KeyError{Locked: &kvrpcpb.LockInfo{
				Key:         req.Get().Key,
				PrimaryLock: req.Get().Key,
				LockVersion: txnSkippedLockID,
				LockTtl:     5000,
				TxnSize:     2,
				LockType:    kvrpcpb.Op_Put,
			}}}}, nil
		default:
			if slices.Contains(req.ResolvedLocks, txnSkippedLockID) {
				c.p0SawSkippedHint.Store(true)
			}
		}
	} else if mode == 2 && tblID == c.p1ID.Load() {
		if c.p1GetCount.Add(1) == 1 {
			c.p1LeakedResolvedLen.Store(int32(len(req.ResolvedLocks)))
			c.p1LeakedCommittedLen.Store(int32(len(req.CommittedLocks)))
		}
	}
	return c.Client.SendRequest(ctx, addr, req, timeout)
}

func TestPartitionedPointGetReuseClearsLockHints(t *testing.T) {
	client := &pointGetReuseLockHintClient{}
	store := testkit.CreateMockStore(t,
		mockstore.WithStoreType(mockstore.EmbedUnistore),
		mockstore.WithClientHijacker(func(base tikv.Client) tikv.Client {
			client.Client = base
			return client
		}),
	)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create table t_lock_reuse (
		id int not null primary key,
		v int
	) partition by range (id) (
		partition p0 values less than (10),
		partition p1 values less than (20)
	)`)
	tk.MustExec("insert into t_lock_reuse values (5, 50), (15, 150)")

	tbl := external.GetTableByName(t, tk, "test", "t_lock_reuse")
	defs := tbl.Meta().GetPartitionInfo().Definitions
	client.p0ID.Store(defs[0].ID)
	client.p1ID.Store(defs[1].ID)

	stmtID, _, _, err := tk.Session().PrepareStmt("select id, v from t_lock_reuse where id = ?")
	require.NoError(t, err)
	psStmt := tk.Session().GetSessionVars().PreparedStmts[stmtID].(*plannercore.PlanCacheStmt)
	ctx := context.Background()

	execID := func(id int, expVal string) {
		rs, execErr := tk.Session().ExecutePreparedStmt(ctx, stmtID, expression.Args2Expressions4Test(id))
		require.NoError(t, execErr)
		rows, readErr := session.ResultSetToStringSlice(ctx, tk.Session(), rs)
		require.NoError(t, rs.Close())
		require.NoError(t, readErr)
		require.Equal(t, [][]string{{fmt.Sprintf("%d", id), expVal}}, rows)
	}

	// Warm up cached PointGetExecutor.
	execID(15, "150")
	cachedExec, ok := psStmt.PointGet.Executor.(*executor.PointGetExecutor)
	require.True(t, ok)
	require.NotNil(t, cachedExec)

	// 1. Statement on p0 populates both committedLocks (101) and resolvedLocks skip-hint (202).
	client.mode.Store(1)
	execID(5, "50")
	require.True(t, client.p0SawCommittedHint.Load())
	require.True(t, client.p0SawSkippedHint.Load())
	require.Same(t, cachedExec, psStmt.PointGet.Executor)

	// 2. Subsequent reused statement on p1 must send neither stale ResolvedLocks nor stale CommittedLocks.
	client.mode.Store(2)
	execID(15, "150")
	require.Same(t, cachedExec, psStmt.PointGet.Executor)
	require.Equal(t, int32(1), client.p1GetCount.Load())
	require.Zero(t, client.p1LeakedResolvedLen.Load())
	require.Zero(t, client.p1LeakedCommittedLen.Load())

	// 3. Even with runtime stats disabled, SetOption(kv.SnapshotTS, MaxUint64) clears skip-lock ResolvedLocks on reuse.
	tk.MustExec("set @@tidb_enable_collect_execution_info = 0")
	defer tk.MustExec("set @@tidb_enable_collect_execution_info = 1")
	client.p0GetCount.Store(0)
	client.p0SawSkippedHint.Store(false)
	client.p1GetCount.Store(0)
	client.p1LeakedResolvedLen.Store(-1)

	client.mode.Store(3)
	execID(5, "50")
	require.True(t, client.p0SawSkippedHint.Load())

	client.mode.Store(2)
	execID(15, "150")
	require.Equal(t, int32(1), client.p1GetCount.Load())
	require.Zero(t, client.p1LeakedResolvedLen.Load())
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
