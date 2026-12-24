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
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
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

func TestPointGetLockCacheForNonExistingKeys(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk1 := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	tk2.MustExec("use test")

	encodeUK := func(tk *testkit.TestKit, tblName string, idxID, val int64) []byte {
		t.Helper()
		tbl := external.GetTableByName(t, tk, "test", tblName)
		encoded, err := codec.EncodeKey(tk.Session().GetSessionVars().StmtCtx.TimeZone(), nil, types.NewIntDatum(val))
		require.NoError(t, err)
		return tablecodec.EncodeIndexSeekKey(tbl.Meta().ID, idxID, encoded)
	}

	assertExplainContains := func(tk *testkit.TestKit, sql, expected string) {
		t.Helper()
		rows := tk.MustQuery("explain " + sql).Rows()
		var buf strings.Builder
		for _, row := range rows {
			fmt.Fprintf(&buf, "%v\n", row)
		}
		require.Contains(t, buf.String(), expected, buf.String())
	}

	t.Run("RCPrimaryKeyMiss", func(t *testing.T) {
		tk1.MustExec("drop table if exists t_rc_pk")
		tk1.MustExec("create table t_rc_pk (id int primary key, v int)")
		tbl := external.GetTableByName(t, tk1, "test", "t_rc_pk")
		rowKey := tablecodec.EncodeRowKeyWithHandle(tbl.Meta().ID, kv.IntHandle(1))

		tk1.MustExec("set session transaction_isolation = 'READ-COMMITTED'")
		tk2.MustExec("set session transaction_isolation = 'READ-COMMITTED'")

		tk1.MustExec("begin pessimistic")
		assertExplainContains(tk1, "select * from t_rc_pk where id = 1 for update", "Point_Get")
		tk1.MustQuery("select * from t_rc_pk where id = 1 for update").Check(testkit.Rows())
		_, ok := tk1.Session().GetSessionVars().TxnCtx.GetKeyInPessimisticLockCache(rowKey)
		require.False(t, ok, "unlocked RC PointGet miss must not be cached")

		tk2.MustExec("begin pessimistic")
		tk2.MustExec("insert into t_rc_pk values (1, 10)")
		tk2.MustExec("commit")

		tk1.MustQuery("select * from t_rc_pk where id in (1, 2)").Check(testkit.Rows("1 10"))
		assertExplainContains(tk1, "update t_rc_pk set v = v + 1 where id in (1, 2)", "Batch_Point_Get")
		tk1.MustExec("update t_rc_pk set v = v + 1 where id in (1, 2)")
		require.Equal(t, uint64(1), tk1.Session().AffectedRows())
		tk1.MustQuery("select * from t_rc_pk").Check(testkit.Rows("1 11"))
		tk1.MustExec("commit")
	})

	t.Run("RCUniqueKeyMiss", func(t *testing.T) {
		tk1.MustExec("drop table if exists t_rc_uk")
		tk1.MustExec("create table t_rc_uk (id int primary key, u int unique, v int)")
		tbl := external.GetTableByName(t, tk1, "test", "t_rc_uk")
		ukID := tbl.Meta().Indices[0].ID
		idxKey := encodeUK(tk1, "t_rc_uk", ukID, 100)

		tk1.MustExec("set session transaction_isolation = 'READ-COMMITTED'")
		tk2.MustExec("set session transaction_isolation = 'READ-COMMITTED'")

		tk1.MustExec("begin pessimistic")
		assertExplainContains(tk1, "select * from t_rc_uk where u = 100 for update", "Point_Get")
		tk1.MustQuery("select * from t_rc_uk where u = 100 for update").Check(testkit.Rows())
		_, ok := tk1.Session().GetSessionVars().TxnCtx.GetKeyInPessimisticLockCache(idxKey)
		require.False(t, ok, "unlocked RC unique index PointGet miss must not be cached")

		tk2.MustExec("begin pessimistic")
		tk2.MustExec("insert into t_rc_uk values (1, 100, 10)")
		tk2.MustExec("commit")

		assertExplainContains(tk1, "update t_rc_uk set v = v + 1 where u in (100, 200)", "Batch_Point_Get")
		tk1.MustExec("update t_rc_uk set v = v + 1 where u in (100, 200)")
		require.Equal(t, uint64(1), tk1.Session().AffectedRows())
		tk1.MustQuery("select * from t_rc_uk").Check(testkit.Rows("1 100 11"))
		tk1.MustExec("commit")
	})

	t.Run("RCExistingKeyStillCached", func(t *testing.T) {
		tk1.MustExec("drop table if exists t_rc_exist")
		tk1.MustExec("create table t_rc_exist (id int primary key, u int unique, v int)")
		tk1.MustExec("insert into t_rc_exist values (1, 100, 10)")
		tbl := external.GetTableByName(t, tk1, "test", "t_rc_exist")
		ukID := tbl.Meta().Indices[0].ID
		idxKey := encodeUK(tk1, "t_rc_exist", ukID, 100)
		rowKey := tablecodec.EncodeRowKeyWithHandle(tbl.Meta().ID, kv.IntHandle(1))

		tk1.MustExec("set session transaction_isolation = 'READ-COMMITTED'")
		tk1.MustExec("begin pessimistic")
		tk1.MustQuery("select * from t_rc_exist where u = 100 for update").Check(testkit.Rows("1 100 10"))
		txnCtx := tk1.Session().GetSessionVars().TxnCtx
		cachedIdxVal, ok := txnCtx.GetKeyInPessimisticLockCache(idxKey)
		require.True(t, ok)
		require.NotEmpty(t, cachedIdxVal)
		cachedRowVal, ok := txnCtx.GetKeyInPessimisticLockCache(rowKey)
		require.True(t, ok)
		require.NotEmpty(t, cachedRowVal)

		// Repeating FOR UPDATE on the already-locked key must not clobber cached values.
		tk1.MustQuery("select * from t_rc_exist where u = 100 for update").Check(testkit.Rows("1 100 10"))
		cachedIdxVal2, ok := txnCtx.GetKeyInPessimisticLockCache(idxKey)
		require.True(t, ok)
		require.Equal(t, cachedIdxVal, cachedIdxVal2)
		cachedRowVal2, ok := txnCtx.GetKeyInPessimisticLockCache(rowKey)
		require.True(t, ok)
		require.Equal(t, cachedRowVal, cachedRowVal2)
		tk1.MustExec("rollback")
	})

	t.Run("RRMissStillCachedControl", func(t *testing.T) {
		tk1.MustExec("drop table if exists t_rr_miss")
		tk1.MustExec("create table t_rr_miss (id int primary key, u int unique, v int)")
		tbl := external.GetTableByName(t, tk1, "test", "t_rr_miss")
		ukID := tbl.Meta().Indices[0].ID
		rowKey := tablecodec.EncodeRowKeyWithHandle(tbl.Meta().ID, kv.IntHandle(999))
		idxKey := encodeUK(tk1, "t_rr_miss", ukID, 999)

		tk1.MustExec("set session transaction_isolation = 'REPEATABLE-READ'")
		tk1.MustExec("begin pessimistic")
		tk1.MustQuery("select * from t_rr_miss where id = 999 for update").Check(testkit.Rows())
		tk1.MustQuery("select * from t_rr_miss where u = 999 for update").Check(testkit.Rows())
		txnCtx := tk1.Session().GetSessionVars().TxnCtx
		val, ok := txnCtx.GetKeyInPessimisticLockCache(rowKey)
		require.True(t, ok, "RR locks non-existing PK and caches nil")
		require.Empty(t, val)
		val, ok = txnCtx.GetKeyInPessimisticLockCache(idxKey)
		require.True(t, ok, "RR locks non-existing UK and caches nil")
		require.Empty(t, val)
		tk1.MustExec("rollback")
	})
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
