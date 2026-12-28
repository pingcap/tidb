// Copyright 2019 PingCAP, Inc.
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
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/session/sessionapi"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessiontxn"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

func TestPessimisticUpdatePKLazyCheck(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	testUpdatePKLazyCheck(t, tk, vardef.ClusteredIndexDefModeOn)
	testUpdatePKLazyCheck(t, tk, vardef.ClusteredIndexDefModeOff)
	testUpdatePKLazyCheck(t, tk, vardef.ClusteredIndexDefModeIntOnly)
}

func testUpdatePKLazyCheck(t *testing.T, tk *testkit.TestKit, clusteredIndex vardef.ClusteredIndexDefMode) {
	tk.Session().GetSessionVars().EnableClusteredIndex = clusteredIndex
	tk.MustExec(`drop table if exists upk`)
	tk.MustExec(`create table upk (a int, b int, c int, primary key (a, b))`)
	tk.MustExec(`insert upk values (1, 1, 1), (2, 2, 2), (3, 3, 3)`)
	tk.MustExec("begin pessimistic")
	tk.MustExec("update upk set b = b + 1 where a between 1 and 2")
	require.Equal(t, 2, getPresumeExistsCount(t, tk.Session()))
	err := tk.ExecToErr("update upk set a = 3, b = 3 where a between 1 and 2")
	require.True(t, kv.ErrKeyExists.Equal(err))
	tk.MustExec("commit")
}

func getPresumeExistsCount(t *testing.T, se sessionapi.Session) int {
	txn, err := se.Txn(false)
	require.NoError(t, err)
	buf := txn.GetMemBuffer()
	it, err := buf.Iter(nil, nil)
	require.NoError(t, err)
	presumeNotExistsCnt := 0
	for it.Valid() {
		flags, err1 := buf.GetFlags(it.Key())
		require.Nil(t, err1)
		err = it.Next()
		require.NoError(t, err)
		if flags.HasPresumeKeyNotExists() {
			presumeNotExistsCnt++
		}
	}
	return presumeNotExistsCnt
}

func TestLockUnchangedUniqueKeys(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk1 := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	tk2.MustExec("use test")

	for _, shouldLock := range []bool{true, false} {
		for _, tt := range []struct {
			name          string
			create        string
			insert        string
			update        string
			isClusteredPK bool
		}{
			{
				// ref https://github.com/pingcap/tidb/issues/36438
				"Issue36438",
				"create table t (i varchar(10), unique key(i))",
				"insert into t values ('a')",
				"update t set i = 'a'",
				false,
			},
			{
				"ClusteredAndRowUnchanged",
				"create table t (k int, v int, primary key(k) clustered, key sk(k))",
				"insert into t values (1, 10)",
				"update t force index(sk) set v = 10 where k = 1",
				true,
			},
			{
				"ClusteredAndRowUnchangedAndParted",
				"create table t (k int, v int, primary key(k) clustered, key sk(k)) partition by hash(k) partitions 4",
				"insert into t values (1, 10)",
				"update t force index(sk) set v = 10 where k = 1",
				true,
			},
			{
				"ClusteredAndRowChanged",
				"create table t (k int, v int, primary key(k) clustered, key sk(k))",
				"insert into t values (1, 10)",
				"update t force index(sk) set v = 11 where k = 1",
				true,
			},
			{
				"NonClusteredAndRowUnchanged",
				"create table t (k int, v int, primary key(k) nonclustered, key sk(k))",
				"insert into t values (1, 10)",
				"update t force index(sk) set v = 10 where k = 1",
				false,
			},
			{
				"NonClusteredAndRowUnchangedAndParted",
				"create table t (k int, v int, primary key(k) nonclustered, key sk(k)) partition by hash(k) partitions 4",
				"insert into t values (1, 10)",
				"update t force index(sk) set v = 10 where k = 1",
				false,
			},
			{
				"NonClusteredAndRowChanged",
				"create table t (k int, v int, primary key(k) nonclustered, key sk(k))",
				"insert into t values (1, 10)",
				"update t force index(sk) set v = 11 where k = 1",
				false,
			},
			{
				"UniqueAndRowUnchanged",
				"create table t (k int, v int, unique key uk(k), key sk(k))",
				"insert into t values (1, 10)",
				"update t force index(sk) set v = 10 where k = 1",
				false,
			},
			{
				"UniqueAndRowUnchangedAndParted",
				"create table t (k int, v int, unique key uk(k), key sk(k)) partition by hash(k) partitions 4",
				"insert into t values (1, 10)",
				"update t force index(sk) set v = 10 where k = 1",
				false,
			},
			{
				"UniqueAndRowChanged",
				"create table t (k int, v int, unique key uk(k), key sk(k))",
				"insert into t values (1, 10)",
				"update t force index(sk) set v = 11 where k = 1",
				false,
			},
		} {
			t.Run(
				tt.name+"-"+strconv.FormatBool(shouldLock), func(t *testing.T) {
					tk1.MustExec(fmt.Sprintf("set @@tidb_lock_unchanged_keys = %v", shouldLock))
					tk1.MustExec("drop table if exists t")
					tk1.MustExec(tt.create)
					tk1.MustExec(tt.insert)
					tk1.MustExec("begin pessimistic")

					tk1.MustExec(tt.update)

					errCh := make(chan error, 1)
					go func() {
						_, err := tk2.Exec(tt.insert)
						errCh <- err
					}()

					select {
					case <-time.After(100 * time.Millisecond):
						if !shouldLock && !tt.isClusteredPK {
							require.Fail(t, "insert is blocked by update")
						}
						tk1.MustExec("rollback")
						require.Error(t, <-errCh)
					case err := <-errCh:
						require.Error(t, err)
						if shouldLock {
							require.Fail(t, "insert is not blocked by update")
						}
					}
				},
			)
		}
	}
}

func TestLockUnchangedKeysGlobalIndex(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// Regression test: UNIQUE GLOBAL index on nullable column with NULL values.
	// Under pessimistic txn with tidb_lock_unchanged_keys=ON (default),
	// UPDATE SET col=col was failing because addUnchangedKeysForLockByRow called
	// tablecodec.GenIndexKey directly without wrapping the handle as PartitionHandle
	// for V1+ global indexes, causing "handle is not a PartitionHandle" error.
	tk.MustExec("set @@tidb_lock_unchanged_keys = true")
	tk.MustExec(`CREATE TABLE t_gi (
		a INT,
		b INT,
		UNIQUE KEY uk_b(b) GLOBAL
	) PARTITION BY HASH(a) PARTITIONS 4`)
	tk.MustExec("INSERT INTO t_gi VALUES (1, NULL)")
	tk.MustExec("INSERT INTO t_gi VALUES (2, NULL)")
	tk.MustExec("INSERT INTO t_gi VALUES (3, 30)")

	// Unchanged UPDATE with NULL in unique global index column (distinct=false path).
	tk.MustExec("begin pessimistic")
	tk.MustExec("UPDATE t_gi SET b = b WHERE a = 1")
	tk.MustExec("UPDATE t_gi SET a = a WHERE a = 2")
	tk.MustExec("UPDATE t_gi SET b = b WHERE a = 3")
	tk.MustExec("commit")

	// INSERT ON DUPLICATE KEY UPDATE with unchanged row.
	tk.MustExec("begin pessimistic")
	tk.MustExec("INSERT INTO t_gi VALUES (3, 30) ON DUPLICATE KEY UPDATE b = VALUES(b)")
	tk.MustExec("commit")

	tk.MustExec("ADMIN CHECK TABLE t_gi")
}

func TestUpdateRowRetryAndThenDupKey(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.PessimisticTxn.PessimisticAutoCommit.Store(false)
	})
	store := testkit.CreateMockStore(t)
	tk := testkit.NewSteppedTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(id int primary key, u int unique)")
	tk.MustExec("insert into t values(1, 1)")

	// session 1 update u=2 for id=1 and halt before executor first runs.
	tk.SetBreakPoints(sessiontxn.BreakPointBeforeExecutorFirstRun)
	tk.SteppedMustExec("update ignore t set u = 2 where id = 1").
		ExpectStopOnBreakPoint(sessiontxn.BreakPointBeforeExecutorFirstRun)

	// session 2  insert a new row (2, 2) to make the unique key conflict.
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	tk2.MustExec("insert into t values(2, 2)")

	// Continue the execution of session1, it should meet an optimistic conflict and retry.
	// The second execution is still failed because of the unique key conflict.
	// But the `update ignore` statement should not give any error.
	tk.Continue().ExpectStopOnBreakPoint(sessiontxn.BreakPointBeforeExecutorFirstRun)
	tk.Continue().ExpectIdle()
	// Should only a dup-key warning and the row 1 is not updated.
	tk.MustQuery("show warnings").Check(testkit.Rows("Warning 1062 Duplicate entry '2' for key 't.u'"))
	tk.MustQuery("select * from t order by id").Check(testkit.Rows("1 1", "2 2"))
}

func TestUpdateWithOnUpdateAndAutoGenerated(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewSteppedTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec(`
		CREATE TABLE cache (
			cache_key varchar(512) NOT NULL,
			updated_at datetime NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
			expired_at datetime GENERATED ALWAYS AS (if(expires > 0, date_add(updated_at, interval expires second), date_add(updated_at, interval 99 year))) VIRTUAL,
			expires int(11),
			PRIMARY KEY (cache_key) /*T![clustered_index] CLUSTERED */,
			KEY idx_c_on_expired_at (expired_at)
		)`)
	tk.MustExec("INSERT INTO cache(cache_key, expires) VALUES ('2001-01-01 11:11:11', 60) ON DUPLICATE KEY UPDATE expires = expires + 1")
	tk.MustExec("select sleep(1)")
	tk.MustExec("UPDATE cache SET expires = expires + 1 WHERE cache_key = '2001-01-01 11:11:11'")
	for _, enabled := range []bool{false, true} {
		tk.MustExec(fmt.Sprintf("set @@tidb_enable_fast_table_check = %v", enabled))
		tk.MustExec("admin check table cache")
	}

	rs1 := tk.MustQuery("select cache_key, expired_at from cache use index(idx_c_on_expired_at) order by cache_key")
	rs2 := tk.MustQuery("select cache_key, expired_at from cache use index() order by cache_key")
	require.True(t, rs1.Equal(rs2.Rows()))

	tk.MustExec(`
		CREATE TABLE ttime (
			id int,
			time1 datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
			time2 datetime GENERATED ALWAYS AS (date_add(time1, interval 1 day)) VIRTUAL,
			time3 datetime GENERATED ALWAYS AS (date_add(time2, interval 1 day)) VIRTUAL,
			KEY idx (id, time2),
			KEY idx2 (time3)
		)`)

	tk.MustExec("INSERT INTO ttime SET id = 1")
	tk.MustExec("SELECT sleep(1)")
	tk.MustExec("UPDATE ttime SET id = 2")
	for _, enabled := range []bool{false, true} {
		tk.MustExec(fmt.Sprintf("set @@tidb_enable_fast_table_check = %v", enabled))
		tk.MustExec("admin check table ttime")
	}

	rs1 = tk.MustQuery("select time3 from ttime use index(idx2)")
	rs2 = tk.MustQuery("select time3 from ttime use index()")
	require.True(t, rs1.Equal(rs2.Rows()))

	rs1 = tk.MustQuery("select time2 from ttime use index(idx)")
	rs2 = tk.MustQuery("select time2 from ttime use index()")
	require.True(t, rs1.Equal(rs2.Rows()))
}

func TestUpdateReusePathsAndEdgeCases(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// 1. Multi-column expression RHS must see pre-update values, matching existing UpdateExec semantics.
	tk.MustExec("CREATE TABLE t_expr (id INT PRIMARY KEY, a INT, b INT, s VARCHAR(32))")
	tk.MustExec("INSERT INTO t_expr VALUES (1, 10, 0, 'init')")
	tk.MustExec("UPDATE t_expr SET a = a + 1, b = a + 1 WHERE id = 1")
	tk.MustQuery("SELECT a, b, s FROM t_expr WHERE id = 1").Check(testkit.Rows("11 11 init"))

	// 2. Multi-row update exceeding chunk capacity (both expression RHS and constant RHS).
	tk.MustExec("SET @@tidb_max_chunk_size = 32")
	tk.MustExec("CREATE TABLE t_multi (id INT PRIMARY KEY, v INT, pad VARCHAR(64))")
	for i := 1; i <= 80; i++ {
		tk.MustExec(fmt.Sprintf("INSERT INTO t_multi VALUES (%d, %d, 'row-%03d')", i, i, i))
	}
	tk.MustExec("UPDATE t_multi SET v = v + 100")
	tk.MustQuery("SELECT COUNT(*), SUM(v), MIN(pad), MAX(pad) FROM t_multi").Check(testkit.Rows("80 11240 row-001 row-080"))
	tk.MustExec("UPDATE t_multi SET v = 42 WHERE id <= 70")
	tk.MustQuery("SELECT COUNT(*), SUM(v) FROM t_multi").Check(testkit.Rows("80 4695"))
	tk.MustExec("DELETE FROM t_multi WHERE id > 40")
	tk.MustQuery("SELECT COUNT(*) FROM t_multi").Check(testkit.Rows("40"))
	tk.MustExec("ADMIN CHECK TABLE t_multi")

	// 3. Multi-table self-join update (exercises multiUpdateOnSameTable + mergedRowData fallback).
	tk.MustExec("CREATE TABLE t_self (id INT PRIMARY KEY, v INT, w VARCHAR(32))")
	tk.MustExec("INSERT INTO t_self VALUES (1, 10, 'a'), (2, 20, 'b')")
	tk.MustExec("UPDATE t_self a JOIN t_self b ON a.id = b.id SET a.v = a.v + 5, b.w = CONCAT(b.w, '_x')")
	tk.MustQuery("SELECT id, v, w FROM t_self ORDER BY id").Check(testkit.Rows("1 15 a_x", "2 25 b_x"))

	// 4. Stored & virtual generated columns with ON UPDATE CURRENT_TIMESTAMP.
	tk.MustExec(`CREATE TABLE t_gen (
		id INT PRIMARY KEY,
		v INT,
		g_v INT GENERATED ALWAYS AS (v * 2) VIRTUAL,
		g_s INT GENERATED ALWAYS AS (v + 10) STORED,
		ts DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
		KEY idx_gv(g_v),
		KEY idx_gs(g_s)
	)`)
	tk.MustExec("INSERT INTO t_gen(id, v) VALUES (1, 5)")
	oldTS := tk.MustQuery("SELECT ts FROM t_gen WHERE id = 1").Rows()[0][0].(string)
	tk.MustExec("SELECT SLEEP(0.05)")
	tk.MustExec("UPDATE t_gen SET v = 7 WHERE id = 1")
	newTS := tk.MustQuery("SELECT ts FROM t_gen WHERE id = 1").Rows()[0][0].(string)
	require.NotEqual(t, oldTS, newTS)
	tk.MustQuery("SELECT v, g_v, g_s FROM t_gen WHERE id = 1").Check(testkit.Rows("7 14 17"))
	tk.MustExec("ADMIN CHECK TABLE t_gen")

	// 5. Foreign key ON UPDATE CASCADE across multiple chunks (tests canReuseRowMem == false safety).
	tk.MustExec("SET @@foreign_key_checks = 1")
	tk.MustExec("CREATE TABLE t_parent (id INT PRIMARY KEY, k VARCHAR(32), UNIQUE KEY idx_k(k))")
	tk.MustExec("CREATE TABLE t_child (id INT PRIMARY KEY, pk VARCHAR(32), CONSTRAINT fk_p FOREIGN KEY (pk) REFERENCES t_parent(k) ON UPDATE CASCADE)")
	for i := 1; i <= 45; i++ {
		tk.MustExec(fmt.Sprintf("INSERT INTO t_parent VALUES (%d, 'k-%03d')", i, i))
		tk.MustExec(fmt.Sprintf("INSERT INTO t_child VALUES (%d, 'k-%03d')", i, i))
	}
	tk.MustExec("UPDATE t_parent SET k = CONCAT(k, '-new')")
	tk.MustQuery("SELECT COUNT(*) FROM t_child WHERE pk LIKE '%-new'").Check(testkit.Rows("45"))
}

func TestPessimisticUpdateDeleteSelectLock(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_pess_upd (id int primary key, v int, s varchar(32))")
	tk.MustExec("insert into t_pess_upd values (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c')")

	tk.MustExec("begin pessimistic")
	tk.MustQuery("select id, v, s from t_pess_upd where id = 1 for update").Check(testkit.Rows("1 10 a"))
	tk.MustExec("update t_pess_upd set v = v + 5, s = 'a_upd' where id = 1")
	tk.MustExec("delete from t_pess_upd where id = 2")
	tk.MustExec("commit")

	tk.MustQuery("select id, v, s from t_pess_upd order by id").Check(testkit.Rows(
		"1 15 a_upd",
		"3 30 c",
	))
}
