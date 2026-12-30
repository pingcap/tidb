// Copyright 2022 PingCAP, Inc.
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

package txn_test

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/external"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/pingcap/tidb/pkg/util/deadlockhistory"
	"github.com/stretchr/testify/require"
	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/tikvrpc/interceptor"
)

func TestInvalidReadTemporaryTable(t *testing.T) {
	store := testkit.CreateMockStoreWithSchemaLease(t, time.Second)
	tk := testkit.NewTestKit(t, store)
	// For mocktikv, safe point is not initialized, we manually insert it for snapshot to use.
	safePointName := "tikv_gc_safe_point"
	safePointValue := "20160102-15:04:05 -0700"
	safePointComment := "All versions after safe point can be accessed. (DO NOT EDIT)"
	updateSafePoint := fmt.Sprintf(`INSERT INTO mysql.tidb VALUES ('%[1]s', '%[2]s', '%[3]s')
	ON DUPLICATE KEY
	UPDATE variable_value = '%[2]s', comment = '%[3]s'`, safePointName, safePointValue, safePointComment)
	tk.MustExec(updateSafePoint)

	tk.MustExec("use test")
	tk.MustExec("drop table if exists tmp1")
	tk.MustExec("create global temporary table tmp1 " +
		"(id int not null primary key, code int not null, value int default null, unique key code(code))" +
		"on commit delete rows")
	tk.MustExec("use test")
	tk.MustExec("drop table if exists tmp2")
	tk.MustExec("create temporary table tmp2 (id int not null primary key, code int not null, value int default null, unique key code(code));")
	tk.MustExec("create table tmp3 (id int not null primary key, code int not null, value int default null, unique key code(code));")
	tk.MustExec("create table tmp4 (id int not null primary key, code int not null, value int default null, unique key code(code));")
	tk.MustExec("create temporary table tmp5(id int);")
	tk.MustExec("create table tmp6 (id int primary key);")

	// sleep 1us to make test stale
	time.Sleep(time.Microsecond)

	queries := []struct {
		sql string
	}{
		{
			sql: "select * from tmp1 where id=1",
		},
		{
			sql: "select * from tmp1 where code=1",
		},
		{
			sql: "select * from tmp1 where id in (1, 2, 3)",
		},
		{
			sql: "select * from tmp1 where code in (1, 2, 3)",
		},
		{
			sql: "select * from tmp1 where id > 1",
		},
		{
			sql: "select /*+use_index(tmp1, code)*/ * from tmp1 where code > 1",
		},
		{
			sql: "select /*+use_index(tmp1, code)*/ code from tmp1 where code > 1",
		},
		{
			sql: "select /*+ use_index_merge(tmp1, primary, code) */ * from tmp1 where id > 1 or code > 2",
		},
	}

	addStaleReadToSQL := func(sql string) string {
		idx := strings.Index(sql, " where ")
		if idx < 0 {
			return ""
		}
		return sql[0:idx] + " as of timestamp NOW(6)" + sql[idx:]
	}
	genLocalTemporarySQL := func(sql string) string {
		return strings.Replace(sql, "tmp1", "tmp2", -1)
	}

	for _, query := range queries {
		localSQL := genLocalTemporarySQL(query.sql)
		queries = append(queries, struct{ sql string }{sql: localSQL})
	}
	for _, query := range queries {
		sql := addStaleReadToSQL(query.sql)
		if sql != "" {
			tk.MustGetErrMsg(sql, "can not stale read temporary table")
		}
	}

	tk.MustExec("start transaction read only as of timestamp NOW(6)")
	for _, query := range queries {
		tk.MustGetErrMsg(query.sql, "can not stale read temporary table")
	}
	tk.MustExec("commit")

	for _, query := range queries {
		tk.MustQuery(query.sql)
	}

	// Test normal table when local temporary exits.
	tk.MustExec("insert into tmp6 values(1);")
	time.Sleep(100 * time.Millisecond)
	tk.MustExec("set @a=now(6);")
	tk.MustExec("drop table tmp6")
	tk.MustExec("create table tmp6 (id int primary key);")
	tk.MustQuery("select * from tmp6 as of timestamp(@a) where id=1;").Check(testkit.Rows("1"))
	tk.MustQuery("select * from tmp4 as of timestamp(@a), tmp3 as of timestamp(@a) where tmp3.id=1;")
	tk.MustGetErrMsg("select * from tmp4 as of timestamp(@a), tmp2 as of timestamp(@a) where tmp2.id=1;", "can not stale read temporary table")

	tk.MustExec("set transaction read only as of timestamp NOW(6)")
	tk.MustExec("start transaction")
	for _, query := range queries {
		tk.MustGetErrMsg(query.sql, "can not stale read temporary table")
	}
	tk.MustExec("commit")

	for _, query := range queries {
		tk.MustExec(query.sql)
	}

	tk.MustExec("set @@tidb_snapshot=NOW(6)")
	for _, query := range queries {
		// forbidden historical read local temporary table
		if strings.Contains(query.sql, "tmp2") {
			tk.MustGetErrMsg(query.sql, "can not read local temporary table when 'tidb_snapshot' is set")
			continue
		}
		// Will success here for compatibility with some tools like dumping
		tk.MustQuery(query.sql).Check(testkit.Rows())
	}
}

func TestInvalidReadCacheTable(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	// For mocktikv, safe point is not initialized, we manually insert it for snapshot to use.
	safePointName := "tikv_gc_safe_point"
	safePointValue := "20160102-15:04:05 -0700"
	safePointComment := "All versions after safe point can be accessed. (DO NOT EDIT)"
	updateSafePoint := fmt.Sprintf(`INSERT INTO mysql.tidb VALUES ('%[1]s', '%[2]s', '%[3]s')
	ON DUPLICATE KEY
	UPDATE variable_value = '%[2]s', comment = '%[3]s'`, safePointName, safePointValue, safePointComment)
	tk.MustExec(updateSafePoint)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists cache_tmp1")
	tk.MustExec("create table cache_tmp1 " +
		"(id int not null primary key, code int not null, value int default null, unique key code(code))")
	tk.MustExec("alter table cache_tmp1 cache")
	tk.MustExec("drop table if exists cache_tmp2")
	tk.MustExec("create table cache_tmp2 (id int not null primary key, code int not null, value int default null, unique key code(code));")
	tk.MustExec("alter table cache_tmp2 cache")
	tk.MustExec("drop table if exists cache_tmp3 , cache_tmp4, cache_tmp5")
	tk.MustExec("create table cache_tmp3 (id int not null primary key, code int not null, value int default null, unique key code(code));")
	tk.MustExec("create table cache_tmp4 (id int not null primary key, code int not null, value int default null, unique key code(code));")
	tk.MustExec("create table cache_tmp5 (id int primary key);")
	// sleep 1us to make test stale
	time.Sleep(time.Microsecond)

	queries := []struct {
		sql string
	}{
		{
			sql: "select * from cache_tmp1 where id=1",
		},
		{
			sql: "select * from cache_tmp1 where code=1",
		},
		{
			sql: "select * from cache_tmp1 where id in (1, 2, 3)",
		},
		{
			sql: "select * from cache_tmp1 where code in (1, 2, 3)",
		},
		{
			sql: "select * from cache_tmp1 where id > 1",
		},
		{
			sql: "select /*+use_index(cache_tmp1, code)*/ * from cache_tmp1 where code > 1",
		},
		{
			sql: "select /*+use_index(cache_tmp1, code)*/ code from cache_tmp1 where code > 1",
		},
	}

	addStaleReadToSQL := func(sql string) string {
		idx := strings.Index(sql, " where ")
		if idx < 0 {
			return ""
		}
		return sql[0:idx] + " as of timestamp NOW(6)" + sql[idx:]
	}
	for _, query := range queries {
		sql := addStaleReadToSQL(query.sql)
		if sql != "" {
			tk.MustGetErrMsg(sql, "can not stale read cache table")
		}
	}

	tk.MustExec("start transaction read only as of timestamp NOW(6)")
	for _, query := range queries {
		tk.MustGetErrMsg(query.sql, "can not stale read cache table")
	}
	tk.MustExec("commit")

	for _, query := range queries {
		tk.MustQuery(query.sql)
	}

	// Test normal table when cache table exits.
	tk.MustExec("insert into cache_tmp5 values(1);")
	time.Sleep(100 * time.Millisecond)
	tk.MustExec("set @a=now(6);")
	tk.MustExec("drop table cache_tmp5")
	tk.MustExec("create table cache_tmp5 (id int primary key);")
	tk.MustQuery("select * from cache_tmp5 as of timestamp(@a) where id=1;").Check(testkit.Rows("1"))
	tk.MustQuery("select * from cache_tmp4 as of timestamp(@a), cache_tmp3 as of timestamp(@a) where cache_tmp3.id=1;")
	tk.MustGetErrMsg("select * from cache_tmp4 as of timestamp(@a), cache_tmp2 as of timestamp(@a) where cache_tmp2.id=1;", "can not stale read cache table")
	tk.MustExec("set transaction read only as of timestamp NOW(6)")
	tk.MustExec("start transaction")
	for _, query := range queries {
		tk.MustGetErrMsg(query.sql, "can not stale read cache table")
	}
	tk.MustExec("commit")

	for _, query := range queries {
		tk.MustExec(query.sql)
	}

	tk.MustExec("set @@tidb_snapshot=NOW(6)")
	for _, query := range queries {
		// enable historical read cache table
		tk.MustExec(query.sql)
	}
}

func TestTxnSavepoint0(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(id int, a int, unique index idx(id))")

	cases := []struct {
		sql string
		sps []string
		err string
	}{
		{"set autocommit=1", nil, ""},
		{"delete from t", nil, ""},

		{"savepoint s1", nil, ""},
		{"rollback to s1", nil, "[executor:1305]SAVEPOINT s1 does not exist"},
		{"begin", nil, ""},
		{"savepoint s1", []string{"s1"}, ""},
		{"savepoint s2", []string{"s1", "s2"}, ""},
		{"savepoint s3", []string{"s1", "s2", "s3"}, ""},
		{"savepoint S1", []string{"s2", "s3", "s1"}, ""},
		{"rollback to S3", []string{"s2", "s3"}, ""},
		{"rollback to S1", []string{"s2", "s3"}, "[executor:1305]SAVEPOINT S1 does not exist"},
		{"rollback to s1", []string{"s2", "s3"}, "[executor:1305]SAVEPOINT s1 does not exist"},
		{"rollback to S3", []string{"s2", "s3"}, ""},
		{"rollback to S2", []string{"s2"}, ""},
		{"rollback to S2", []string{"s2"}, ""},
		{"rollback", nil, ""},

		{"set autocommit=1", nil, ""},
		{"savepoint s1", nil, ""},
		{"set autocommit=0", nil, ""},
		{"savepoint s1", []string{"s1"}, ""},
		{"savepoint s2", []string{"s1", "s2"}, ""},
		{"savepoint S1", []string{"s2", "s1"}, ""},
		{"set autocommit=1", nil, ""},
		{"savepoint s1", nil, ""},

		{"set autocommit=0", nil, ""},
		{"begin", nil, ""},
		{"savepoint s1", []string{"s1"}, ""},
		{"set autocommit=1", nil, ""},
		{"set autocommit=0", nil, ""},
		{"savepoint s1", []string{"s1"}, ""},
		{"commit", nil, ""},

		{"begin", nil, ""},
		{"savepoint s1", []string{"s1"}, ""},
		{"savepoint s2", []string{"s1", "s2"}, ""},
		{"savepoint s3", []string{"s1", "s2", "s3"}, ""},
		{"release savepoint s2", []string{"s1"}, ""},
		{"rollback to S2", []string{"s1"}, "[executor:1305]SAVEPOINT S2 does not exist"},
		{"release savepoint s3", []string{"s1"}, "[executor:1305]SAVEPOINT s3 does not exist"},
		{"savepoint s2", []string{"s1", "s2"}, ""},
		{"release savepoint s1", nil, ""},
		{"release savepoint s1", nil, "[executor:1305]SAVEPOINT s1 does not exist"},
		{"release savepoint S2", nil, "[executor:1305]SAVEPOINT S2 does not exist"},
		{"commit", nil, ""},
	}

	txnModes := []string{"optimistic", "pessimistic", ""}
	for _, txnMode := range txnModes {
		tk.MustExec(fmt.Sprintf("set session tidb_txn_mode='%v';", txnMode))
		for idx, ca := range cases {
			comment := fmt.Sprintf("txn_mode: %v,idx: %v, %#v", txnMode, idx, ca)
			_, err := tk.Exec(ca.sql)
			if ca.err == "" {
				require.NoError(t, err, comment)
			} else {
				require.Error(t, err, comment)
				require.Equal(t, ca.err, err.Error(), comment)
			}
			txnCtx := tk.Session().GetSessionVars().TxnCtx
			require.Equal(t, len(ca.sps), len(txnCtx.Savepoints), comment)
			for i, sp := range ca.sps {
				require.Equal(t, sp, txnCtx.Savepoints[i].Name, comment)
			}
		}
	}
}

func TestTxnSavepoint1(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(id int, a int, unique index idx(id))")

	cases := []struct {
		sql    string
		result []string
		err    string
	}{
		// execute savepoint not in transaction
		{sql: "commit"},
		{sql: "savepoint s1"},
		{sql: "insert into t values (3, 3)"},
		{sql: "rollback to s1", err: "[executor:1305]SAVEPOINT s1 does not exist"},
		{sql: "delete from t"},

		{sql: "begin"},
		{sql: "release savepoint x", err: "[executor:1305]SAVEPOINT x does not exist"},
		{sql: "savepoint s1"},
		{sql: "savepoint s2"},
		{sql: "savepoint s3"},
		{sql: "savepoint s4"},
		{sql: "release savepoint s1"},
		{sql: "rollback to s1", err: "[executor:1305]SAVEPOINT s1 does not exist"},
		{sql: "rollback to s2", err: "[executor:1305]SAVEPOINT s2 does not exist"},
		{sql: "rollback to s3", err: "[executor:1305]SAVEPOINT s3 does not exist"},
		{sql: "rollback to savepoint s4", err: "[executor:1305]SAVEPOINT s4 does not exist"},
		{sql: "rollback"},

		{sql: "begin"},
		{sql: "insert into t values (1, 1), (2, 2)"},
		{sql: "savepoint s1"},
		{sql: "insert into t values (3, 3)"},
		{sql: "savepoint s2"},
		{sql: "select * from t order by id", result: []string{"1 1", "2 2", "3 3"}},
		{sql: "rollback to s1"},
		{sql: "select * from t order by id", result: []string{"1 1", "2 2"}},
		{sql: "insert into t values (3, 4), (4, 4)"},
		{sql: "select * from t order by id", result: []string{"1 1", "2 2", "3 4", "4 4"}},
		{sql: "rollback to s1"},
		{sql: "insert into t values (3, 5)"},
		{sql: "select * from t order by id", result: []string{"1 1", "2 2", "3 5"}},
		{sql: "rollback to s2", err: "[executor:1305]SAVEPOINT s2 does not exist"},
		{sql: "rollback to s1"},
		{sql: "select * from t order by id", result: []string{"1 1", "2 2"}},
		{sql: "commit"},
		{sql: "select * from t order by id", result: []string{"1 1", "2 2"}},

		{sql: "begin"},
		{sql: "insert into t values (1, 1), (3, 3) on duplicate key update a=a+1"},
		{sql: "select * from t order by id", result: []string{"1 2", "2 2", "3 3"}},
		{sql: "savepoint s1"},
		{sql: "update t set a=a+1 where id in (1, 2)"},
		{sql: "rollback to s1"},
		{sql: "insert into t values (4, 4)"},
		{sql: "commit"},
		{sql: "select * from t order by id", result: []string{"1 2", "2 2", "3 3", "4 4"}},

		{sql: "delete from t"},
		{sql: "begin"},
		{sql: "savepoint s1"},
		{sql: "insert into t values (1, 1)"},
		{sql: "savepoint s2"},
		{sql: "insert into t values (2, 2)"},
		{sql: "savepoint s1"},
		{sql: "insert into t values (3, 3)"},
		{sql: "rollback to s1"},
		{sql: "select * from t order by id", result: []string{"1 1", "2 2"}},
		{sql: "commit"},
		{sql: "select * from t order by id", result: []string{"1 1", "2 2"}},

		// test for savepoint name case
		{sql: "delete from t"},
		{sql: "begin"},
		{sql: "savepoint s1"},
		{sql: "insert into t values (1, 1)"},
		{sql: "release savepoint S1"},
		{sql: "rollback to s1", err: "[executor:1305]SAVEPOINT s1 does not exist"},
		{sql: "rollback to S1", err: "[executor:1305]SAVEPOINT S1 does not exist"},
		{sql: "rollback"},

		{sql: "begin"},
		{sql: "savepoint s1"},
		{sql: "insert into t values (1, 1)"},
		{sql: "savepoint s2"},
		{sql: "insert into t values (2, 2)"},
		{sql: "savepoint S1"},
		{sql: "insert into t values (3, 3)"},
		{sql: "rollback to s1"},
		{sql: "select * from t order by id", result: []string{"1 1", "2 2"}},
		{sql: "commit"},
		{sql: "select * from t order by id", result: []string{"1 1", "2 2"}},
		{sql: "delete from t"},

		// Test for release savepoint
		{sql: "begin;"},
		{sql: "insert into t values (1, 1)"},
		{sql: "savepoint s1"},
		{sql: "insert into t values (2, 2)"},
		{sql: "savepoint s2"},
		{sql: "select * from t order by id", result: []string{"1 1", "2 2"}},
		{sql: "release savepoint s1;"},
		{sql: "select * from t order by id", result: []string{"1 1", "2 2"}},
		{sql: "rollback to s2", err: "[executor:1305]SAVEPOINT s2 does not exist"},
		{sql: "select * from t order by id", result: []string{"1 1", "2 2"}},
		{sql: "rollback"},
	}
	txnModes := []string{"optimistic", "pessimistic", ""}
	for _, txnMode := range txnModes {
		tk.MustExec(fmt.Sprintf("set session tidb_txn_mode='%v';", txnMode))
		for idx, ca := range cases {
			comment := fmt.Sprintf("idx: %v, %#v", idx, ca)
			if ca.result == nil {
				if ca.err == "" {
					tk.MustExec(ca.sql)
				} else {
					err := tk.ExecToErr(ca.sql)
					require.Error(t, err, comment)
					require.Equal(t, ca.err, err.Error(), comment)
				}
			} else {
				tk.MustQuery(ca.sql).Check(testkit.Rows(ca.result...))
			}
		}
	}
}

func TestRollbackToSavepointReleasePessimisticLock(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	tk1.MustExec("create table t(id int key, a int)")

	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")

	tk1.MustExec("begin pessimistic")
	tk1.MustExec("insert into t values (1,1)")
	tk1.MustExec("savepoint s1")
	tk1.MustExec("insert into t values (2,2)")
	tk1.MustExec("rollback to s1")

	tk2.MustExec("begin pessimistic")
	start := time.Now()
	// test for release lock after rollback to savepoint then commit.
	tk1.MustExec("commit")
	tk2.MustExec("insert into t values (2,2)")
	require.Less(t, time.Since(start).Seconds(), float64(2))

	tk2.MustExec("commit")
	tk1.MustExec("delete from t")
	tk1.MustExec("insert into t values (1, 1)")

	tk1.MustExec("begin pessimistic")
	tk1.MustExec("select * from t where a= 1 for update")
	tk1.MustExec("savepoint s1")
	tk1.MustExec("delete from t where a = 1")
	// After rollback to s1, should not release lock in the row which a = 1
	tk1.MustExec("rollback to s1")

	tk2.MustExec("begin pessimistic")
	start = time.Now()
	var wait time.Duration
	go func() {
		time.Sleep(time.Millisecond * 100)
		wait = time.Since(start)
		tk1.MustExec("rollback")
	}()
	// should wait until tk1 rollback and release the lock.
	tk2.MustExec("select * from t where a= 1 for update")
	require.Less(t, wait.Seconds(), time.Since(start).Seconds())
}

func TestSavepointInPessimisticAndOptimistic(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	tk1.MustExec("create table t(id int key, a int)")

	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")

	// Test for rollback savepoint in pessimistic txn.
	tk1.MustExec("begin pessimistic")
	tk1.MustExec("insert into t values (1,1)")
	tk1.MustExec("savepoint s1")
	tk1.MustExec("insert into t values (2,2)")
	tk1.MustExec("rollback to s1")

	tk2.MustExec("begin optimistic")
	tk2.MustExec("insert into t values (2,2)")
	tk1.MustExec("commit")
	tk1.MustQuery("select * from t").Check(testkit.Rows("1 1"))
	tk2.MustQuery("select * from t").Check(testkit.Rows("2 2"))
	tk2.MustExec("commit")
	tk1.MustQuery("select * from t").Check(testkit.Rows("1 1", "2 2"))

	// Test for rollback savepoint in optimistic txn.
	tk1.MustExec("truncate table t")
	tk1.MustExec("begin optimistic")
	tk1.MustExec("insert into t values (1,1)")
	tk1.MustExec("savepoint s1")
	tk1.MustExec("insert into t values (2,2)")
	tk1.MustExec("rollback to s1")

	tk2.MustExec("begin pessimistic")
	tk2.MustExec("insert into t values (2,2)")
	tk1.MustExec("commit")
	tk1.MustQuery("select * from t").Check(testkit.Rows("1 1"))
	tk2.MustQuery("select * from t").Check(testkit.Rows("2 2"))
	tk2.MustExec("commit")
	tk1.MustQuery("select * from t").Check(testkit.Rows("1 1", "2 2"))
}

func TestSavepointInBigTxn(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	tk1.MustExec("create table t(id int key, a int)")
	rowCount := 10000

	// Test for rollback batch insert
	tk1.MustExec("begin pessimistic")
	tk1.MustExec("insert into t values (0, 0)")
	tk1.MustExec("savepoint s1")
	for i := 1; i < rowCount; i++ {
		insert := fmt.Sprintf("insert into t values (%v, %v)", i, i)
		tk1.MustExec(insert)
	}
	tk1.MustQuery("select count(*) from t").Check(testkit.Rows(strconv.Itoa(rowCount)))
	tk1.MustExec("rollback to s1")
	tk1.MustQuery("select count(*) from t").Check(testkit.Rows("1"))
	tk1.MustExec("commit")
	tk1.MustQuery("select count(*) from t").Check(testkit.Rows("1"))

	// Test for rollback batch update
	tk1.MustExec("begin")
	for i := 1; i < rowCount; i++ {
		insert := fmt.Sprintf("insert into t values (%v, %v)", i, i)
		tk1.MustExec(insert)
	}
	tk1.MustExec("commit")
	tk1.MustExec("begin pessimistic")
	tk1.MustExec("savepoint s1")
	for i := 1; i < rowCount; i++ {
		update := fmt.Sprintf("update t set a=a+1 where id = %v", i)
		tk1.MustExec(update)
	}
	tk1.MustQuery("select count(*) from t where id != a").Check(testkit.Rows(strconv.Itoa(rowCount - 1)))
	tk1.MustExec("rollback to s1")
	tk1.MustQuery("select count(*) from t where id != a").Check(testkit.Rows("0"))
	tk1.MustExec("commit")
	tk1.MustQuery("select count(*) from t").Check(testkit.Rows(strconv.Itoa(rowCount)))

	// Test for rollback batch insert on duplicate update
	tk1.MustExec("begin pessimistic")
	tk1.MustExec("savepoint s1")
	for i := 1; i < rowCount; i++ {
		insert := fmt.Sprintf("insert into t values (%v, %v) on duplicate key update a=a+1", i, i)
		tk1.MustExec(insert)
	}
	tk1.MustQuery("select count(*) from t where id != a").Check(testkit.Rows(strconv.Itoa(rowCount - 1)))
	tk1.MustExec("rollback to s1")
	tk1.MustQuery("select count(*) from t where id != a").Check(testkit.Rows("0"))
	tk1.MustExec("commit")
	tk1.MustQuery("select count(*) from t").Check(testkit.Rows(strconv.Itoa(rowCount)))

	// Test for rollback batch delete.
	tk1.MustExec("begin pessimistic")
	tk1.MustExec("insert into t values (-1, -1)")
	tk1.MustExec("savepoint s1")
	for i := range rowCount {
		update := fmt.Sprintf("delete from t where id = %v", i)
		tk1.MustExec(update)
	}
	tk1.MustQuery("select count(*) from t").Check(testkit.Rows("1"))
	tk1.MustExec("rollback to s1")
	tk1.MustQuery("select count(*) from t").Check(testkit.Rows(strconv.Itoa(rowCount + 1)))
	tk1.MustExec("rollback")
	tk1.MustQuery("select count(*) from t").Check(testkit.Rows(strconv.Itoa(rowCount)))

	// Test for many savepoint in 1 txn.
	tk1.MustExec("truncate table t")
	tk1.MustExec("begin pessimistic")
	for i := range rowCount {
		insert := fmt.Sprintf("insert into t values (%v, %v)", i, i)
		tk1.MustExec(insert)
		tk1.MustExec(fmt.Sprintf("savepoint s%v", i))
	}
	tk1.MustQuery("select count(*) from t").Check(testkit.Rows(strconv.Itoa(rowCount)))
	tk1.MustExec("rollback to s1")
	tk1.MustExec("commit")
	tk1.MustQuery("select * from t order by id").Check(testkit.Rows("0 0", "1 1"))
}

func TestSavepointWithCacheTable(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t0 (id int primary key, v int)")

	txnModes := []string{"optimistic", "pessimistic", ""}
	for _, txnMode := range txnModes {
		tk.MustExec(fmt.Sprintf("set session tidb_txn_mode='%v';", txnMode))
		tk.MustExec("create table if not exists t (id int primary key auto_increment, u int unique, v int)")
		tk.MustExec("delete from t")
		tk.MustExec("delete from t0")
		tk.MustExec("ALTER TABLE t CACHE;")
		tk.MustExec("begin")
		tk.MustExec("insert into t0 values(1, 1)")
		tk.MustExec("savepoint sp0;")
		tk.MustExec("insert into t values(1, 11, 101)")
		txnCtx := tk.Session().GetSessionVars().TxnCtx
		require.Equal(t, 1, len(txnCtx.CachedTables))
		tk.MustExec("savepoint sp1;")
		tk.MustExec("insert into t values(2, 22, 202)")
		tk.MustExec("savepoint sp2;")
		tk.MustExec("insert into t values(3, 33, 303)")
		tk.MustExec("rollback to sp2;")
		require.Equal(t, 1, len(txnCtx.CachedTables))
		tk.MustQuery("select * from t order by id").Check(testkit.Rows("1 11 101", "2 22 202"))
		tk.MustExec("rollback to sp1;")
		require.Equal(t, 1, len(txnCtx.CachedTables))
		tk.MustQuery("select * from t order by id").Check(testkit.Rows("1 11 101"))
		tk.MustExec("rollback to sp0;")
		tk.MustQuery("select * from t order by id").Check(testkit.Rows())
		tk.MustQuery("select * from t0 order by id").Check(testkit.Rows("1 1"))
		require.Equal(t, 0, len(txnCtx.CachedTables))
		tk.MustExec("commit")
		tk.MustQuery("select * from t order by id").Check(testkit.Rows())
		tk.MustQuery("select * from t0 order by id").Check(testkit.Rows("1 1"))
	}
}

func TestColumnNotMatchError(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("MDL is always enabled and read only in nextgen")
	}
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_metadata_lock=0")
	tk.MustExec("use test")
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	tk.MustExec("create table t(id int primary key, a int)")
	tk.MustExec("insert into t values(1, 2)")

	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/onAddColumnStateWriteReorg", func() {
		tk.MustExec("begin;")
	})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		tk2.MustExec("alter table t add column wait_notify int")
		wg.Done()
	}()
	wg.Wait()
	tk.MustExec("delete from t where id=1")
	tk.MustGetErrCode("commit", errno.ErrInfoSchemaChanged)

	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/onDropColumnStateWriteOnly", func() {
		tk.MustExec("begin;")
	})
	wg.Add(1)
	go func() {
		tk2.MustExec("alter table t drop column wait_notify")
		wg.Done()
	}()
	wg.Wait()
	tk.MustExec("delete from t where id=1")
	tk.MustGetErrCode("commit", errno.ErrInfoSchemaChanged)
}

func TestSavepointWithForeignKey(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table parent (id int primary key)")
	tk.MustExec("create table child (id int primary key, parent_id int, foreign key (parent_id) references parent(id))")

	tk.MustExec("begin")
	// rollback insertion to child table
	tk.MustExec("savepoint sp1")
	tk.MustExec("insert into parent values (1)")
	tk.MustExec("savepoint sp2")
	tk.MustExec("insert into child values (1, 1)")
	tk.MustExec("rollback to sp2")
	tk.MustQuery("select * from child").Check(testkit.Rows())
	// rollback insertion to parent table
	tk.MustExec("rollback to sp1")
	require.Contains(t, tk.ExecToErr("insert into child values (1, 1)").Error(), "a foreign key constraint fails")
	tk.MustQuery("select * from parent").Check(testkit.Rows())
	tk.MustExec("rollback")

	// A known limitation: the lock of the parent table is not released after rollback to savepoint.
	tk.MustExec("insert into parent values (1)")

	tk.MustExec("begin")
	tk.MustExec("savepoint sp1")
	tk.MustExec("insert into child values (1, 1)")
	// Now, the row in parent table is locked
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	var wg sync.WaitGroup
	wg.Add(1)
	var updateTime, beforeCommitTime time.Time
	go func() {
		defer wg.Done()

		// This SQL will be blocked until the transaction is committed. It's a known limitation that the pessimistic lock
		// is not released after rollback to savepoint. If the lock can be released after rollback in the future, this test
		// can be modified.
		tk2.MustExec("update parent set id = 2 where id = 1")
		updateTime = time.Now()
	}()
	tk.MustExec("rollback to sp1")
	time.Sleep(500 * time.Millisecond)
	beforeCommitTime = time.Now()
	tk.MustExec("commit")

	wg.Wait()
	require.Greater(t, updateTime, beforeCommitTime)
}

func TestInnodbLockWaitTimeout(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (id int auto_increment, k int,c varchar(255), unique index idx(id))")
	tk.MustExec("insert into t (k,c) values (1,'abcdefg');")
	for range 8 {
		tk.MustExec("insert into t (k,c) select k,c from t;")
	}
	tk.MustExec("update t set k= id, c = id")
	tk.MustExec("split table t by (0), (50), (100);")
	tk.MustExec("split table t index idx by (0), (50), (100);")
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/store/mockstore/unistore/tikv/pessimisticLockReturnWriteConflict", `return(true)`))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/store/mockstore/unistore/tikv/pessimisticLockReturnWriteConflict"))
	}()
	tk.MustExec("set @@innodb_lock_wait_timeout=1")
	isolations := []string{"REPEATABLE READ", "READ COMMITTED"}
	for _, isolation := range isolations {
		tk.MustExec("SET SESSION TRANSACTION ISOLATION LEVEL " + isolation)
		tk.MustExec("begin")
		start := time.Now()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
		res, err := tk.ExecWithContext(ctx, "update t use index (idx) set k=k+1 where id >0;")
		cancel()
		if res != nil {
			require.NoError(t, res.Close())
		}
		require.Error(t, err)
		msg := fmt.Sprintf("cost: %v", time.Since(start))
		require.Equal(t, "lock wait timeout", err.Error(), msg)
		require.Less(t, time.Since(start), time.Second*2)
		tk.MustExec("commit")
	}
}

// TestNoopForShareIsDecidedPerLockClause checks that a `for share` clause that is only a noop
// (noop functions enabled, shared lock promotion disabled) acquires no locks by itself, and
// does not disable the locks of a `for update` in another query block of the same statement.
// See https://github.com/pingcap/tidb/issues/74111.
func TestNoopForShareIsDecidedPerLockClause(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk2.MustExec("use test")
	tk.MustExec("create table t1 (id int primary key, v int)")
	tk.MustExec("create table t2 (id int primary key, v int)")
	tk.MustExec("insert into t1 values (1, 1), (2, 2), (3, 3)")
	tk.MustExec("insert into t2 values (1, 1), (2, 2), (3, 3)")

	// isLocked reports whether another session is blocked from locking the row id = 1.
	isLocked := func(table string) bool {
		tk2.MustExec("begin pessimistic")
		defer tk2.MustExec("rollback")
		err := tk2.ExecToErr("select * from " + table + " where id = 1 for update nowait")
		if err == nil {
			return false
		}
		require.ErrorContains(t, err, "NOWAIT is set")
		return true
	}

	cases := []struct {
		sql string
		// hasForUpdate: the statement has a `for update` clause on t1.
		hasForUpdate bool
		// forShareTable is the table read by the `for share` clause.
		forShareTable string
	}{
		{"select id from t1 where id in (select id from t2 for share) for update", true, "t2"},
		{"select id from t1 where id in (select id from t2 for share nowait) for update", true, "t2"},
		{"select id from t1 where id in (select id from t2 lock in share mode) for update", true, "t2"},
		{"select id from t1 where id = (select id from t2 where id = 1 for share) for update", true, "t2"},
		// A noop `for share` alone: point get, batch point get and table scan.
		{"select id from t1 where id = 1 for share", false, "t1"},
		{"select id from t1 where id in (1, 2) for share nowait", false, "t1"},
		{"select id from t1 where v < 100 lock in share mode", false, "t1"},
	}
	for _, promotion := range []bool{false, true} {
		tk.MustExec(fmt.Sprintf("set @@tidb_enable_shared_lock_promotion = %v", promotion))
		for _, noopMode := range []string{"ON", "WARN"} {
			tk.MustExec("set @@tidb_enable_noop_functions = " + noopMode)
			for _, tc := range cases {
				tk.MustExec("prepare st from '" + tc.sql + "'")
				// The prepared statement runs twice to cover both a plan cache miss and a hit.
				for _, run := range []string{tc.sql, "execute st", "execute st"} {
					comment := fmt.Sprintf("promotion: %v, noop: %s, sql: %s, run: %s", promotion, noopMode, tc.sql, run)
					tk.MustExec("begin pessimistic")
					tk.MustQuery(run)
					if run == tc.sql {
						// The noop is reported only in WARN mode.
						warnings := tk.MustQuery("show warnings").Rows()
						if noopMode == "WARN" && !promotion {
							require.Len(t, warnings, 1, comment)
							require.Contains(t, warnings[0][2], "LOCK IN SHARE MODE has only noop implementation", comment)
						} else {
							require.Empty(t, warnings, comment)
						}
					}
					locked := map[string]bool{"t1": isLocked("t1"), "t2": isLocked("t2")}
					tk.MustExec("rollback")

					expected := map[string]bool{"t1": tc.hasForUpdate, "t2": false}
					if promotion {
						// With shared lock promotion `for share` executes as `for update`.
						expected[tc.forShareTable] = true
					}
					require.Equal(t, expected, locked, comment)
				}
			}
		}
	}
}

func TestNativeSharedLockExecution(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("native shared reads are Classic-only")
	}
	store := testkit.CreateMockStore(t)
	newSession := func(t *testing.T) *testkit.TestKit {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set tidb_enable_select_for_share=on")
		t.Cleanup(tk.Session().Close)
		return tk
	}
	admin := newSession(t)
	admin.MustExec("create table t (id int primary key, u int unique, v int)")
	admin.MustExec("insert into t values (1,10,100),(2,20,200)")

	t.Run("duplicate check at lock acquisition", func(t *testing.T) {
		tk := newSession(t)
		key := tablecodec.EncodeRowKeyWithHandle(external.GetTableByName(t, tk, "test", "t").Meta().ID, kv.IntHandle(3))
		tk.MustExec("set tidb_constraint_check_in_place_pessimistic=off")
		for _, disableAfterRead := range []bool{false, true} {
			tk.MustExec("begin pessimistic")
			txn, err := tk.Session().Txn(true)
			require.NoError(t, err)
			db := txn.GetMemBuffer().(interface{ GetMemDB() *tikv.MemDB }).GetMemDB()
			if disableAfterRead {
				tk.MustQuery("select id from t where id=3 for share").Check(testkit.Rows())
				flags, err := db.GetFlags(key)
				require.NoError(t, err)
				require.True(t, flags.HasLockedInShareMode())
				tk.MustExec("set tidb_enable_select_for_share=off")
			}
			tk.MustExec("insert into t values (3,30,300)")
			flags, err := db.GetFlags(key)
			require.NoError(t, err)
			require.False(t, flags.HasNeedConstraintCheckInPrewrite())
			require.True(t, flags.HasLocked())
			require.False(t, flags.HasLockedInShareMode())
			tk.MustContainErrMsg("insert into t values (1,40,400)", "[kv:1062]Duplicate entry '1'")
			require.True(t, tk.Session().GetSessionVars().InTxn())
			tk.MustExec("rollback")
		}
		// The next transaction can defer checks again.
		tk.MustExec("begin pessimistic")
		tk.MustExec("insert into t values (3,30,300)")
		require.True(t, tk.Session().GetSessionVars().TxnCtx.UsedDeferredConstraintCheck.Load())
		require.Nil(t, tk.Session().GetSessionVars().StmtCtx.GetExecDetails().LockKeysDetail)
		tk.MustExec("set tidb_enable_select_for_share=on")
		tk.MustQuery("select id from t where id=1 for share").Check(testkit.Rows("1"))
		tk.MustGetErrCode("select id from t where id=3 for share", mysql.ErrNotSupportedYet)
		tk.MustGetErrCode("set @present=exists(select id from t where v=300 for share)", mysql.ErrNotSupportedYet)
	})

	t.Run("non-key update does not defer checks", func(t *testing.T) {
		tk := newSession(t)
		tk.MustExec("create table plain (id int primary key clustered, v int)")
		tk.MustExec("insert into plain values (1,10)")
		tk.MustExec("set tidb_enable_select_for_share=off, tidb_constraint_check_in_place_pessimistic=off")
		tk.MustExec("begin pessimistic")
		tk.MustExec("update plain set v=11 where id=1")
		require.False(t, tk.Session().GetSessionVars().TxnCtx.UsedDeferredConstraintCheck.Load())
		tk.MustExec("set tidb_enable_select_for_share=on, tidb_constraint_check_in_place_pessimistic=on")
		tk.MustGetErrCode("insert into plain values (1,12)", mysql.ErrDupEntry)
		require.True(t, tk.Session().GetSessionVars().InTxn())
		tk.MustExec("commit")
		admin.MustQuery("select v from plain where id=1").Check(testkit.Rows("11"))
	})

	t.Run("INSERT SELECT preserves deferred read refusal", func(t *testing.T) {
		tk := newSession(t)
		tk.MustExec("create table sink (v int)")
		tk.MustExec("set tidb_enable_select_for_share=off, tidb_constraint_check_in_place_pessimistic=off")
		tk.MustExec("begin pessimistic")
		tk.MustExec("insert into t values (3,30,300)")
		tk.MustExec("set tidb_enable_select_for_share=on, tidb_constraint_check_in_place_pessimistic=on")
		tk.MustGetErrCode("insert into sink(v) select v from t where id=3 for share", mysql.ErrNotSupportedYet)
	})

	t.Run("cascade preserves deferred checks", func(t *testing.T) {
		tk := newSession(t)
		tk.MustExec("create table parent (id int primary key clustered)")
		tk.MustExec("create table child (pid int primary key clustered, foreign key (pid) references parent(id) on update cascade)")
		tk.MustExec("insert into parent values (1)")
		tk.MustExec("insert into child values (1)")
		tk.MustExec("set tidb_enable_select_for_share=off, tidb_constraint_check_in_place_pessimistic=off")
		tk.MustExec("begin pessimistic")
		tk.MustExec("update parent set id=11 where id=1")
		tk.MustQuery("select pid from child").Check(testkit.Rows("11"))
		tk.MustExec("set tidb_enable_select_for_share=on")
		require.True(t, tk.Session().GetSessionVars().TxnCtx.UsedDeferredConstraintCheck.Load())
		tk.MustGetErrCode("select pid from child where pid=11 for share", mysql.ErrNotSupportedYet)
	})

	t.Run("deferred duplicate before enabling shared reads", func(t *testing.T) {
		tk := newSession(t)
		tk.MustExec("set tidb_enable_select_for_share=off, tidb_constraint_check_in_place_pessimistic=off")
		tk.MustExec("begin pessimistic")
		tk.MustExec("insert into t values (1,11,110),(3,30,300)")
		tk.MustExec("set tidb_enable_select_for_share=on")
		tk.MustGetErrCode("delete from t where id=1", errno.ErrLazyUniquenessCheckFailure)
		require.False(t, tk.Session().GetSessionVars().InTxn())
	})

	t.Run("lock mode after optimization", func(t *testing.T) {
		tk := newSession(t)
		for _, tc := range []struct {
			pred, plan string
			rows       []string
		}{
			{"id=1", "Point_Get", []string{"1"}},
			{"id in (1,2)", "Batch_Point_Get", []string{"1", "2"}},
			{"v>0", "SelectLock", []string{"1", "2"}},
		} {
			// The expression bypasses TryFastPlan.
			sql := "select id+0 from t where " + tc.pred + " for share"
			tk.MustExec("begin pessimistic")
			tk.MustHavePlan(sql, tc.plan)
			tk.MustQuery(sql).Sort().Check(testkit.Rows(tc.rows...))
			require.NotNil(t, tk.Session().GetSessionVars().StmtCtx.GetExecDetails().SharedLockKeysDetail)
			tk.MustExec("rollback")
		}
	})

	admin.MustExec("create table dst (id int primary key, v int)")
	for _, tc := range []struct{ sql, query, result string }{
		{"set @x=1+(select u from t where id=1 for share)", "select @x", "11"},
		{"set @y=(select u from t where id=1 for share)+(select u from t where id=2 for share)", "select @y", "30"},
		{"insert into dst values (3, 1+(select u from t where id=1 for share))", "select * from dst", "3 11"},
		{"insert into dst set id=3, v=(select u from t where id=1 for share)", "select * from dst", "3 10"},
		{"insert into dst values (3, exists(select id from t where v=100 for share))", "select * from dst", "3 1"},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			tk := newSession(t)
			tk.MustExec("begin pessimistic")
			tk.MustExec(tc.sql)
			require.NotNil(t, tk.Session().GetSessionVars().StmtCtx.GetExecDetails().SharedLockKeysDetail)
			tk.MustQuery(tc.query).Check(testkit.Rows(tc.result))
			tk.MustExec("rollback")
			tk.MustExec("begin optimistic")
			tk.MustGetErrCode(tc.sql, mysql.ErrNotSupportedYet)
		})
	}

	t.Run("scan-backed EXISTS locks its witness", func(t *testing.T) {
		tk, peer := newSession(t), newSession(t)
		tk.MustExec("begin pessimistic")
		tk.MustExec("set @present=exists(select id from t where v=100 for share)")
		tk.MustQuery("select @present").Check(testkit.Rows("1"))
		peer.MustExec("begin pessimistic")
		peer.MustGetErrCode("select * from t where id=1 for update nowait", errno.ErrLockAcquireFailAndNoWaitSet)
	})

	t.Run("forced cache re-evaluates locking values", func(t *testing.T) {
		tk, peer := newSession(t), newSession(t)
		tk.MustExec("set tidb_enable_prepared_plan_cache=on, tidb_enable_plan_cache_for_subquery=on, tidb_opt_fix_control='49736:ON'")
		tk.MustExec("prepare i from 'insert into dst values (3,(select v from t where id=2 for share))'")
		tk.MustExec("begin pessimistic")
		tk.MustExec("execute i")
		tk.MustQuery("select v from dst").Check(testkit.Rows("200"))
		tk.MustExec("rollback")
		peer.MustExec("update t set v=201 where id=2")
		tk.MustExec("begin pessimistic")
		tk.MustExec("execute i")
		tk.MustQuery("select v from dst").Check(testkit.Rows("201"))
		peer.MustExec("begin pessimistic")
		peer.MustGetErrCode("select * from t where id=2 for update nowait", errno.ErrLockAcquireFailAndNoWaitSet)
	})

	t.Run("forced cache after partition miss", func(t *testing.T) {
		tk, peer := newSession(t), newSession(t)
		tk.MustExec("set tidb_enable_prepared_plan_cache=on, tidb_enable_plan_cache_for_subquery=on, tidb_opt_fix_control='49736:ON', tidb_partition_prune_mode='dynamic'")
		tk.MustExec("create table src (id int primary key clustered, v int) partition by range(id) (partition p0 values less than (10), partition p1 values less than (20))")
		tk.MustExec("insert into src values (1,100),(11,110)")
		tk.MustExec("analyze table src")
		tk.MustExec("prepare i from 'insert into dst values (3,(select v from src where id=? for share))'")
		tk.MustExec("set @k=20")
		tk.MustExec("begin pessimistic")
		tk.MustExec("execute i using @k")
		tk.MustQuery("select v from dst").Check(testkit.Rows("<nil>"))
		tk.MustExec("rollback")
		tk.MustExec("set @k=1")
		tk.MustExec("begin pessimistic")
		tk.MustExec("execute i using @k")
		tk.MustQuery("select v from dst").Check(testkit.Rows("100"))
		peer.MustExec("begin pessimistic")
		peer.MustGetErrCode("select * from src where id=1 for update nowait", errno.ErrLockAcquireFailAndNoWaitSet)
	})

	t.Run("DO defers locking until execution", func(t *testing.T) {
		tk := newSession(t)
		tk.MustExec("begin optimistic")
		tk.MustExec("prepare d from 'do (select v from t where id=1 for share)'")
		tk.MustGetErrCode("execute d", mysql.ErrNotSupportedYet)
		tk.MustExec("rollback")

		peer := newSession(t)
		for _, sql := range []string{"do ((select v from t where id=1 for share))", "execute d"} {
			tk.MustExec("begin pessimistic")
			rs, err := tk.Exec(sql)
			require.NoError(t, err)
			require.Nil(t, rs)
			peer.MustExec("begin pessimistic")
			peer.MustGetErrCode("select * from t where id=1 for update nowait", errno.ErrLockAcquireFailAndNoWaitSet)
			peer.MustExec("rollback")
			tk.MustExec("rollback")
		}
	})

	t.Run("SET locking subquery", func(t *testing.T) {
		tk := newSession(t)
		const sql = "set @x=(select v from t where id=1 for share)"
		tk.MustExec("begin optimistic")
		tk.MustGetErrCode(sql, mysql.ErrNotSupportedYet)
		require.Zero(t, tk.Session().GetSessionVars().TxnCtx.ForUpdate)
		require.True(t, tk.Session().GetSessionVars().InTxn())
		tk.MustExec("rollback")

		tk.MustExec("begin pessimistic")
		tk.MustExec("insert into t values (3,30,300)")
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/store/mockstore/unistore/tikv/pessimisticLockReturnDeadlock", "return(true)")
		tk.MustGetErrCode(sql, mysql.ErrLockDeadlock)
		require.False(t, tk.Session().GetSessionVars().InTxn())
		tk.MustExec("commit")
		admin.MustQuery("select id from t where id=3").Check(testkit.Rows())
	})

	admin.MustExec("create view vw as select (select v from t where id=1 for share) as val")
	t.Run("disabled share errors", func(t *testing.T) {
		tk := newSession(t)
		tk.MustExec("prepare s from 'select id from t for share'")
		tk.MustExec("set tidb_enable_select_for_share=off, tidb_enable_noop_functions=off")
		tk.MustGetErrCode("select * from vw", mysql.ErrNotSupportedYet)
		tk.MustExec("alter table dst add index(v)")
		tk.MustGetErrCode("execute s", mysql.ErrNotSupportedYet)
	})

	t.Run("noop view preserves outer FOR UPDATE", func(t *testing.T) {
		tk, peer := newSession(t), newSession(t)
		tk.MustExec("set tidb_enable_select_for_share=off, tidb_enable_shared_lock_promotion=off, tidb_enable_noop_functions=on")
		tk.MustExec("insert into dst values (1,100)")
		tk.MustExec("begin pessimistic")
		tk.MustQuery("select d.id,vw.val from dst d cross join vw where d.id=1 for update of d").Check(testkit.Rows("1 100"))
		peer.MustExec("begin pessimistic")
		peer.MustGetErrCode("select * from dst where id=1 for update nowait", errno.ErrLockAcquireFailAndNoWaitSet)
	})

	t.Run("optimistic validation", func(t *testing.T) {
		tk := newSession(t)
		tk.MustExec("begin optimistic")
		for _, sql := range []string{
			"select * from t where id=1 for share", "select * from t limit 0 for share",
			"select (select id from t where id=1 for share)", "select * from vw",
		} {
			tk.MustExec("explain " + sql)
			tk.MustGetErrCode("explain analyze "+sql, mysql.ErrNotSupportedYet)
			tk.MustGetErrCode(sql, mysql.ErrNotSupportedYet)
		}
		tk.MustExec("set tidb_enable_prepared_plan_cache=ON")
		tk.MustExec("prepare v from 'select * from vw'")
		for range 2 {
			tk.MustGetErrCode("execute v", mysql.ErrNotSupportedYet)
		}
		tk.MustExec("prepare s from 'select (select id from t where id=1 for share)'")
		tk.MustGetErrCode("execute s", mysql.ErrNotSupportedYet)
		tk.MustExec("set tidb_enable_select_for_share=off, tidb_enable_noop_functions=on")
		tk.MustQuery("select * from vw").Check(testkit.Rows("100"))
		require.True(t, tk.Session().GetSessionVars().StmtCtx.ForShareLockEnabledByNoop)
	})

	t.Run("cached privileges and mode hints", func(t *testing.T) {
		admin.MustExec("create role updater")
		admin.MustExec("grant update on test.t to updater")
		admin.MustExec("create user reader@'%'")
		admin.MustExec("grant select on test.t to reader@'%'")
		admin.MustExec("grant updater to reader@'%'")
		tk := newSession(t)
		require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "reader", Hostname: "localhost"}, nil, nil, nil))
		tk.MustExec("set tidb_enable_prepared_plan_cache=on, tidb_enable_shared_lock_promotion=on")
		tk.MustExec("begin pessimistic")
		tk.MustQuery("select /*+ SET_VAR(TIDB_ENABLE_SELECT_FOR_SHARE=OFF) */ id from t where v=100 for share").Check(testkit.Rows("1"))
		sc := tk.Session().GetSessionVars().StmtCtx
		require.NotEmpty(t, sc.GetWarnings())
		require.True(t, plannererrors.ErrNotHintUpdatable.Equal(sc.GetWarnings()[0].Err))
		require.NotNil(t, sc.GetExecDetails().SharedLockKeysDetail)
		tk.MustExec("rollback")

		const sql = "select /*+ use_plan_cache() */ id from t where id=? for share"
		tk.Session().GetSessionVars().EnableCachePrepareStmt = true
		_, _, _, err := tk.Session().PrepareStmt(sql)
		require.NoError(t, err)
		tk.MustExec("prepare s from '" + sql + "'")
		tk.MustExec("set @id=1, tidb_enable_select_for_share=off")
		_, _, _, err = tk.Session().PrepareStmt(sql)
		require.ErrorContains(t, err, "SELECT with locking clause command denied")
		tk.MustExec("begin pessimistic")
		tk.MustGetErrCode("select /*+ SET_VAR(tidb_enable_shared_lock_promotion=OFF) */ id from t where id=1 for share", mysql.ErrTableaccessDenied)
		tk.MustGetErrCode("execute s using @id", mysql.ErrTableaccessDenied)
		tk.MustExec("rollback")
		tk.MustExec("set role updater")
		for i := range 2 {
			tk.MustExec("begin pessimistic")
			tk.MustQuery("execute s using @id").Check(testkit.Rows("1"))
			require.Equal(t, i > 0, tk.Session().GetSessionVars().FoundInPlanCache)
			tk.MustExec("rollback")
		}
		tk.MustExec("set tidb_enable_select_for_share=on")
		tk.MustExec("begin pessimistic")
		tk.MustQuery("execute s using @id").Check(testkit.Rows("1"))
		require.False(t, tk.Session().GetSessionVars().FoundInPlanCache)
		require.NotNil(t, tk.Session().GetSessionVars().StmtCtx.GetExecDetails().SharedLockKeysDetail)
		tk.MustExec("rollback")
		tk.MustExec("set role none")
		tk.MustExec("set tidb_enable_select_for_share=off")
		tk.MustExec("begin pessimistic")
		tk.MustGetErrCode("execute s using @id", mysql.ErrTableaccessDenied)
	})

	for _, tc := range []struct {
		code int
		view bool
	}{
		{errno.ErrLockDeadlock, false}, {errno.ErrSharedLockLost, false},
		{errno.ErrLockDeadlock, true}, {errno.ErrSharedLockLost, true},
	} {
		t.Run(fmt.Sprintf("upgrade error %d view=%t", tc.code, tc.view), func(t *testing.T) {
			tk := newSession(t)
			tk.MustExec("set tidb_constraint_check_in_place_pessimistic=off, tidb_enable_select_for_share=off")
			tk.MustExec("begin pessimistic")
			tk.MustExec("insert into t values (3,30,300)")
			require.True(t, tk.Session().GetSessionVars().TxnCtx.UsedDeferredConstraintCheck.Load())
			tk.MustExec("set tidb_enable_select_for_share=on")
			tk.MustQuery("select id from t where id=1 for share").Check(testkit.Rows("1"))
			txn, err := tk.Session().Txn(true)
			require.NoError(t, err)
			txn.SetOption(kv.RPCInterceptor, interceptor.NewRPCInterceptor("upgrade", func(next interceptor.RPCInterceptorFunc) interceptor.RPCInterceptorFunc {
				return func(target string, req *tikvrpc.Request) (*tikvrpc.Response, error) {
					if req.Type != tikvrpc.CmdPessimisticLock {
						return next(target, req)
					}
					key := req.PessimisticLock().Mutations[0].Key
					keyErr := &kvrpcpb.KeyError{}
					if tc.code == errno.ErrLockDeadlock {
						keyErr.LockUpgradeConflict = &kvrpcpb.LockUpgradeConflict{
							Key: key, StartTs: txn.StartTS(), OwnerStartTs: txn.StartTS() + 1,
							Reason: kvrpcpb.LockUpgradeConflict_SecondUpgrader,
						}
					} else {
						keyErr.SharedLockLost = &kvrpcpb.SharedLockLost{Key: key, StartTs: txn.StartTS()}
					}
					return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{Errors: []*kvrpcpb.KeyError{keyErr}}}, nil
				}
			}))
			sql := "update t set v=v+1 where id=1"
			if tc.view {
				tk.MustExec("set tidb_enable_select_for_share=off, tidb_enable_shared_lock_promotion=on")
				sql = "select * from vw"
			}
			tk.MustGetErrCode(sql, tc.code)
			require.False(t, tk.Session().GetSessionVars().InTxn())
		})
	}

	t.Run("upgrade deadlock history", func(t *testing.T) {
		deadlockhistory.GlobalDeadlockHistory.Resize(2)
		defer deadlockhistory.GlobalDeadlockHistory.Resize(0)
		tk := newSession(t)
		require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
		key := tablecodec.EncodeRowKeyWithHandle(external.GetTableByName(t, tk, "test", "t").Meta().ID, kv.IntHandle(1))
		const sql = "select id from t where id=1 for update"
		tk.MustQuery(sql).Check(testkit.Rows("1"))
		normalized, digest := parser.NormalizeDigest(sql)
		for _, tc := range []struct {
			reason        kvrpcpb.LockUpgradeConflict_Reason
			victim, owner uint64
			record        bool
		}{
			{kvrpcpb.LockUpgradeConflict_DuplicateInFlight, 41, 42, false},
			{kvrpcpb.LockUpgradeConflict_Unknown, 41, 42, false},
			{kvrpcpb.LockUpgradeConflict_SecondUpgrader, 0, 42, false},
			{kvrpcpb.LockUpgradeConflict_SecondUpgrader, 41, 0, false},
			{kvrpcpb.LockUpgradeConflict_SecondUpgrader, 41, 41, false},
			{kvrpcpb.LockUpgradeConflict_SecondUpgrader, 41, 42, true},
		} {
			tk.MustExec("begin pessimistic")
			tk.MustQuery("select id from t where id=1 for share").Check(testkit.Rows("1"))
			txn, err := tk.Session().Txn(true)
			require.NoError(t, err)
			conflict := &kvrpcpb.LockUpgradeConflict{Key: key, StartTs: tc.victim, OwnerStartTs: tc.owner, Reason: tc.reason}
			ctx := interceptor.WithRPCInterceptor(context.Background(), interceptor.NewRPCInterceptor("upgrade", func(next interceptor.RPCInterceptorFunc) interceptor.RPCInterceptorFunc {
				return func(target string, req *tikvrpc.Request) (*tikvrpc.Response, error) {
					if req.Type == tikvrpc.CmdPessimisticLock {
						return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{
							Errors: []*kvrpcpb.KeyError{{LockUpgradeConflict: conflict}},
						}}, nil
					}
					return next(target, req)
				}
			}))
			lockCtx := &kv.LockCtx{ForUpdateTS: txn.StartTS(), AllowSharedLockUpgrade: true}
			lockCtx.ResourceGroupTagger = func(req *kvrpcpb.PessimisticLockRequest) []byte {
				return kv.NewResourceGroupTagBuilder(nil).SetSQLDigest(digest).EncodeTagWithKey(req.Mutations[0].Key)
			}
			lockCtx.OnDeadlock = func(dl *tikverr.ErrDeadlock) {
				require.True(t, tc.record, "unexpected deadlock callback for %+v", tc)
				deadlockhistory.GlobalDeadlockHistory.Push(deadlockhistory.ErrDeadlockToDeadlockRecord(dl))
			}
			var dl *tikverr.ErrDeadlock
			require.ErrorAs(t, txn.LockKeys(ctx, lockCtx, key), &dl)
			require.ErrorAs(t, txn.LockKeys(context.Background(), lockCtx, key), &dl) // Sticky abort.
			tk.MustExec("rollback")
			rows := tk.MustQuery(fmt.Sprintf("select trx_holding_lock, retryable, `key`, key_info is not null, current_sql_digest, current_sql_digest_text from information_schema.deadlocks where try_lock_trx_id=%d", tc.victim))
			if tc.record {
				rows.Check(testkit.Rows(fmt.Sprintf("42 0 %X 1 %s %s", []byte(key), digest, normalized)))
			} else {
				rows.Check(testkit.Rows())
			}
		}
	})

	t.Run("cached lock timeout", func(t *testing.T) {
		tk := newSession(t)
		tk.MustExec("set tidb_enable_prepared_plan_cache=on, @id=1")
		var observed atomic.Int64
		ctx := interceptor.WithRPCInterceptor(context.Background(), interceptor.NewRPCInterceptor("timeout", func(next interceptor.RPCInterceptorFunc) interceptor.RPCInterceptorFunc {
			return func(target string, req *tikvrpc.Request) (*tikvrpc.Response, error) {
				if req.Type == tikvrpc.CmdPessimisticLock {
					observed.Store(req.PessimisticLock().WaitTimeout)
				}
				return next(target, req)
			}
		}))
		for _, pred := range []string{"id=?", "id in(?,999)"} {
			for _, clause := range []string{"for share", "for share nowait", "for update wait 7"} {
				tk.MustExec("prepare s from 'select /*+ use_plan_cache() */ id from t where " + pred + " " + clause + "'")
				for i, timeout := range []int64{60, 30} {
					tk.MustExec(fmt.Sprintf("set innodb_lock_wait_timeout=%d", timeout))
					tk.MustExec("begin pessimistic")
					observed.Store(0)
					tk.MustQueryWithContext(ctx, "execute s using @id").Check(testkit.Rows("1"))
					require.Equal(t, i > 0, tk.Session().GetSessionVars().FoundInPlanCache)
					require.Equal(t, clause != "for update wait 7", tk.Session().GetSessionVars().StmtCtx.GetExecDetails().SharedLockKeysDetail != nil)
					wait := observed.Load()
					switch clause {
					case "for share nowait":
						require.EqualValues(t, -1, wait)
					case "for update wait 7":
						require.Positive(t, wait)
						require.LessOrEqual(t, wait, int64(7000))
					default:
						require.Greater(t, wait, (timeout-10)*1000)
						require.LessOrEqual(t, wait, timeout*1000)
					}
					tk.MustExec("rollback")
				}
			}
		}
	})
}
