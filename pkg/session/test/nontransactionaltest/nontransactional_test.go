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

package nontransactionaltest

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	tikvutil "github.com/tikv/client-go/v2/util"
)

func TestNonTransactionalDMLSharding(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@tidb_max_chunk_size=35")
	tk.MustExec("use test")

	// On int
	tables := []string{
		"create table t(a int, b int, primary key(a, b) clustered)",
		"create table t(a int, b int, primary key(a, b) nonclustered)",
		"create table t(a int, b int, primary key(a) clustered)",
		"create table t(a int, b int, primary key(a) nonclustered)",
		"create table t(a int, b int, key(a, b))",
		"create table t(a int, b int, key(a))",
		"create table t(a int, b int, unique key(a, b))",
		"create table t(a int, b int, unique key(a))",
	}
	testSharding(tables, tk, "int")

	// On varchar
	tables = []string{
		"create table t(a varchar(30), b int, primary key(a, b) clustered)",
		"create table t(a varchar(30), b int, primary key(a, b) nonclustered)",
		"create table t(a varchar(30), b int, primary key(a) clustered)",
		"create table t(a varchar(30), b int, primary key(a) nonclustered)",
		"create table t(a varchar(30), b int, key(a, b))",
		"create table t(a varchar(30), b int, key(a))",
		"create table t(a varchar(30), b int, unique key(a, b))",
		"create table t(a varchar(30), b int, unique key(a))",
	}
	testSharding(tables, tk, "varchar(30)")
}

func testSharding(tables []string, tk *testkit.TestKit, tp string) {
	compositions := []struct{ tableSize, batchSize int }{
		{0, 10},
		{1, 1},
		{1, 2},
		{30, 25},
		{30, 35},
		{35, 25},
		{35, 35},
		{35, 40},
		{40, 25},
		{40, 35},
		{100, 25},
		{100, 40},
	}
	tk.MustExec("drop table if exists t2")
	tk.MustExec(fmt.Sprintf("create table t2(a %s, b int, primary key(a) clustered)", tp))
	for _, table := range tables {
		tk.MustExec("drop table if exists t, t1")
		tk.MustExec(table)
		tk.MustExec(strings.Replace(table, "create table t", "create table t1", 1))
		for _, c := range compositions {
			tk.MustExec("truncate t2")
			rows := make([]string, 0, c.tableSize)
			for i := range c.tableSize {
				tk.MustExec(fmt.Sprintf("insert into t values ('%d', %d)", i, i*2))
				tk.MustExec(fmt.Sprintf("insert into t2 values ('%d', %d)", i, i))
				rows = append(rows, fmt.Sprintf("%d %d", i, i*2))
			}
			tk.MustExec("truncate t1")
			tk.MustQuery(
				fmt.Sprintf("batch on a limit %d insert into t1 select * from t", c.batchSize),
			).Check(testkit.Rows(fmt.Sprintf("%d all succeeded", (c.tableSize+c.batchSize-1)/c.batchSize)))
			tk.MustQuery("select a, b from t1 order by b").
				Check(testkit.Rows(rows...))
			tk.MustQuery(
				fmt.Sprintf("batch on a limit %d insert into t2 select * from t on duplicate key update t2.b = t.b", c.batchSize),
			).Check(testkit.Rows(fmt.Sprintf("%d all succeeded", (c.tableSize+c.batchSize-1)/c.batchSize)))
			tk.MustQuery("select a, b from t2 order by b").
				Check(testkit.Rows(rows...))
			tk.MustQuery(
				fmt.Sprintf(
					"batch on a limit %d update t set b = b * 2", c.batchSize,
				),
			).Check(testkit.Rows(fmt.Sprintf("%d all succeeded", (c.tableSize+c.batchSize-1)/c.batchSize)))
			tk.MustQuery("select coalesce(sum(b), 0) from t").Check(
				testkit.Rows(
					fmt.Sprintf(
						"%d", (c.tableSize-1)*c.tableSize*2,
					),
				),
			)
			tk.MustQuery(
				fmt.Sprintf(
					"batch on a limit %d delete from t", c.batchSize,
				),
			).Check(testkit.Rows(fmt.Sprintf("%d all succeeded", (c.tableSize+c.batchSize-1)/c.batchSize)))
			tk.MustQuery("select count(*) from t").Check(testkit.Rows("0"))
		}
	}
}

func TestNonTransactionalDMLErrorMessage(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@tidb_max_chunk_size=35")
	tk.MustExec("use test")
	tk.MustExec("create table t(a int, b int, primary key(a, b) clustered)")
	tk.MustExec("create table t1(a int, b int, primary key(a, b) clustered)")
	for i := range 100 {
		tk.MustExec(fmt.Sprintf("insert into t values ('%d', %d)", i, i*2))
	}
	tk.MustExec("set @@tidb_nontransactional_ignore_error=1")
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/session/batchDMLError", `return(true)`))
	defer failpoint.Disable("github.com/pingcap/tidb/pkg/session/batchDMLError")
	err := tk.ExecToErr("batch on a limit 3 insert into t1 select * from t")
	require.EqualError(
		t, err,
		"Early return: error occurred in the first job. All jobs are canceled: injected batch(non-transactional) DML error",
	)
	err = tk.ExecToErr("batch on a limit 3 insert into t1 select * from t on duplicate key update t1.b=t.b")
	require.EqualError(
		t, err,
		"Early return: error occurred in the first job. All jobs are canceled: injected batch(non-transactional) DML error",
	)
	err = tk.ExecToErr("batch on a limit 3 delete from t")
	require.EqualError(
		t, err,
		"Early return: error occurred in the first job. All jobs are canceled: injected batch(non-transactional) DML error",
	)
	err = tk.ExecToErr("batch on a limit 3 update t set b = 42")
	require.EqualError(
		t, err,
		"Early return: error occurred in the first job. All jobs are canceled: injected batch(non-transactional) DML error",
	)

	tk.MustExec("truncate t")
	tk.MustExec("truncate t1")
	for i := range 100 {
		tk.MustExec(fmt.Sprintf("insert into t values ('%d', %d)", i, i*2))
	}
	tk.MustExec("set @@tidb_nontransactional_ignore_error=1")

	require.NoError(
		t, failpoint.Enable("github.com/pingcap/tidb/pkg/session/batchDMLError", `1*return(false)->return(true)`),
	)
	err = tk.ExecToErr("batch on a limit 3 insert into t1 select * from t")
	require.ErrorContains(
		t, err,
		"33/34 jobs failed in the non-transactional DML: job id: 2, estimated size: 3, sql: INSERT INTO `test`.`t1` SELECT * FROM `test`.`t` WHERE `a` BETWEEN 3 AND 5, injected batch(non-transactional) DML error;\n",
	)
	require.NoError(
		t, failpoint.Enable("github.com/pingcap/tidb/pkg/session/batchDMLError", `1*return(false)->return(true)`),
	)
	err = tk.ExecToErr("batch on a limit 3 insert into t1 select * from t on duplicate key update t1.b=t.b")
	require.ErrorContains(
		t, err,
		"33/34 jobs failed in the non-transactional DML: job id: 2, estimated size: 3, sql: INSERT INTO `test`.`t1` SELECT * FROM `test`.`t` WHERE `a` BETWEEN 3 AND 5 ON DUPLICATE KEY UPDATE `t1`.`b`=`t`.`b`, injected batch(non-transactional) DML error;\n",
	)

	require.NoError(
		t, failpoint.Enable("github.com/pingcap/tidb/pkg/session/batchDMLError", `1*return(false)->return(true)`),
	)
	err = tk.ExecToErr("batch on a limit 3 update t set b = 42")
	require.ErrorContains(
		t, err,
		"33/34 jobs failed in the non-transactional DML: job id: 2, estimated size: 3, sql: UPDATE `test`.`t` SET `b`=42 WHERE `a` BETWEEN 3 AND 5, injected batch(non-transactional) DML error;\n",
	)

	tk.MustExec("set @@global.tidb_redact_log=marker")
	require.NoError(
		t, failpoint.Enable("github.com/pingcap/tidb/pkg/session/batchDMLError", `1*return(false)->return(true)`),
	)
	err = tk.ExecToErr("batch on a limit 3 update t set b = 32")
	require.ErrorContains(
		t, err,
		"33/34 jobs failed in the non-transactional DML: job id: 2, estimated size: 3, sql: ‹UPDATE `test`.`t` SET `b`=32 WHERE `a` BETWEEN 3 AND 5›, injected batch(non-transactional) DML error;\n",
	)
	tk.MustExec("set @@global.tidb_redact_log=0")

	require.NoError(
		t, failpoint.Enable("github.com/pingcap/tidb/pkg/session/batchDMLError", `1*return(false)->return(true)`),
	)
	err = tk.ExecToErr("batch on a limit 3 delete from t")
	require.ErrorContains(
		t, err,
		"33/34 jobs failed in the non-transactional DML: job id: 2, estimated size: 3, sql: DELETE FROM `test`.`t` WHERE `a` BETWEEN 3 AND 5, injected batch(non-transactional) DML error;\n",
	)

	tk.MustExec("truncate t")
	tk.MustExec("truncate t1")
	for i := range 100 {
		tk.MustExec(fmt.Sprintf("insert into t values ('%d', %d)", i, i*2))
	}
	tk.MustExec("set @@tidb_nontransactional_ignore_error=0")

	require.NoError(
		t, failpoint.Enable("github.com/pingcap/tidb/pkg/session/batchDMLError", `1*return(false)->return(true)`),
	)
	err = tk.ExecToErr("batch on a limit 3 insert into t1 select * from t")
	require.EqualError(
		t, err,
		"[session:8143]non-transactional job failed, job id: 2, total jobs: 34. job range: [KindInt64 3, KindInt64 5], job sql: job id: 2, estimated size: 3, sql: INSERT INTO `test`.`t1` SELECT * FROM `test`.`t` WHERE `a` BETWEEN 3 AND 5, err: injected batch(non-transactional) DML error",
	)

	require.NoError(
		t, failpoint.Enable("github.com/pingcap/tidb/pkg/session/batchDMLError", `1*return(false)->return(true)`),
	)
	err = tk.ExecToErr("batch on a limit 3 insert into t1 select * from t on duplicate key update t1.b=t.b")
	require.EqualError(
		t, err,
		"[session:8143]non-transactional job failed, job id: 2, total jobs: 34. job range: [KindInt64 3, KindInt64 5], job sql: job id: 2, estimated size: 3, sql: INSERT INTO `test`.`t1` SELECT * FROM `test`.`t` WHERE `a` BETWEEN 3 AND 5 ON DUPLICATE KEY UPDATE `t1`.`b`=`t`.`b`, err: injected batch(non-transactional) DML error",
	)

	require.NoError(
		t, failpoint.Enable("github.com/pingcap/tidb/pkg/session/batchDMLError", `1*return(false)->return(true)`),
	)
	err = tk.ExecToErr("batch on a limit 3 update t set b = b + 42")
	require.EqualError(
		t, err,
		"[session:8143]non-transactional job failed, job id: 2, total jobs: 34. job range: [KindInt64 3, KindInt64 5], job sql: job id: 2, estimated size: 3, sql: UPDATE `test`.`t` SET `b`=(`b` + 42) WHERE `a` BETWEEN 3 AND 5, err: injected batch(non-transactional) DML error",
	)

	require.NoError(
		t, failpoint.Enable("github.com/pingcap/tidb/pkg/session/batchDMLError", `1*return(false)->return(true)`),
	)
	err = tk.ExecToErr("batch on a limit 3 delete from t")
	require.EqualError(
		t, err,
		"[session:8143]non-transactional job failed, job id: 2, total jobs: 34. job range: [KindInt64 3, KindInt64 5], job sql: job id: 2, estimated size: 3, sql: DELETE FROM `test`.`t` WHERE `a` BETWEEN 3 AND 5, err: injected batch(non-transactional) DML error",
	)
}

func TestNonTransactionalWithCheckConstraint(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test")
	tk.MustExec("drop table if exists t, t1")
	tk.MustExec("create table t(a int, b int, key(a))")
	tk.MustExec("create table t1(a int, b int, key(a))")

	checkFn := func() {
		tk.MustQuery("select count(*) from t").Check(testkit.Rows("100"))
		tk.MustQuery("select count(*) from t1").Check(testkit.Rows("0"))
	}

	// For mocked tikv, safe point is not initialized, we manually insert it for snapshot to use.
	safePointName := "tikv_gc_safe_point"
	now := time.Now()
	safePointValue := now.Format(tikvutil.GCTimeFormat)
	safePointComment := "All versions after safe point can be accessed. (DO NOT EDIT)"
	updateSafePoint := fmt.Sprintf(
		"INSERT INTO mysql.tidb VALUES ('%[1]s', '%[2]s', '%[3]s') ON DUPLICATE KEY UPDATE variable_value = '%[2]s', comment = '%[3]s'",
		safePointName, safePointValue, safePointComment,
	)
	tk.MustExec(updateSafePoint)

	tk.MustExec("set @@tidb_max_chunk_size=35")
	tk.MustExec("set @a=now(6)")

	for i := range 100 {
		tk.MustExec(fmt.Sprintf("insert into t values (%d, %d)", i, i*2))
	}
	tk.MustExec("set @@tidb_snapshot=@a")
	err := tk.ExecToErr("batch on a limit 10 insert into t1 select * from t")
	require.Error(t, err)
	err = tk.ExecToErr("batch on a limit 10 insert into t1 select * from t on duplicate key update t1.b=t.b")
	require.Error(t, err)
	err = tk.ExecToErr("batch on a limit 10 delete from t")
	require.Error(t, err)
	tk.MustExec("set @@tidb_snapshot=''")
	checkFn()

	tk.MustExec("set transaction read only as of timestamp @a")
	require.ErrorContains(t, tk.ExecToErr("batch on a limit 10 update t set b = b + 100"), "tx_read_ts")
	tk.MustQuery("select count(*) from t").Check(testkit.Rows("0"))
	tk.MustQuery("select sum(b) from t").Check(testkit.Rows("9900"))

	tk.MustExec("set @@tidb_read_consistency=weak")
	err = tk.ExecToErr("batch on a limit 10 insert into t1 select * from t")
	require.Error(t, err)
	err = tk.ExecToErr("batch on a limit 10 insert into t1 select * from t on duplicate key update t1.b=t.b")
	require.Error(t, err)
	err = tk.ExecToErr("batch on a limit 10 delete from t")
	require.Error(t, err)
	tk.MustExec("set @@tidb_read_consistency=strict")
	checkFn()

	tk.MustExec("set autocommit=0")
	err = tk.ExecToErr("batch on a limit 10 insert into t1 select * from t")
	require.Error(t, err)
	err = tk.ExecToErr("batch on a limit 10 insert into t1 select * from t on duplicate key update t1.b=t.b")
	require.Error(t, err)
	err = tk.ExecToErr("batch on a limit 10 delete from t")
	require.Error(t, err)
	tk.MustExec("commit")
	tk.MustExec("set autocommit=1")
	checkFn()

	tk.MustExec("begin")
	err = tk.ExecToErr("batch on a limit 10 insert into t1 select * from t")
	require.Error(t, err)
	err = tk.ExecToErr("batch on a limit 10 insert into t1 select * from t on duplicate key update t1.b=t.b")
	require.Error(t, err)
	err = tk.ExecToErr("batch on a limit 10 delete from t")
	require.Error(t, err)
	tk.MustExec("commit")
	checkFn()

	tk.MustExec("SET GLOBAL tidb_enable_batch_dml = 1")
	tk.MustExec("SET tidb_batch_insert = 1")
	tk.MustExec("SET tidb_dml_batch_size = 1")
	err = tk.ExecToErr("batch on a limit 10 insert into t1 select * from t")
	require.Error(t, err)
	err = tk.ExecToErr("batch on a limit 10 insert into t1 select * from t on duplicate key update t1.b=t.b")
	require.Error(t, err)
	err = tk.ExecToErr("batch on a limit 10 delete from t")
	require.Error(t, err)
	tk.MustExec("SET GLOBAL tidb_enable_batch_dml = 0")
	tk.MustExec("SET tidb_batch_insert = 0")
	tk.MustExec("SET tidb_dml_batch_size = 0")
	checkFn()

	err = tk.ExecToErr("batch on a limit 10 insert into t1 select * from t limit 10")
	require.EqualError(t, err, "Non-transactional statements don't support limit")
	err = tk.ExecToErr("batch on a limit 10 insert into t1 select * from t limit 10 on duplicate key update t1.b=t.b")
	require.EqualError(t, err, "Non-transactional statements don't support limit")
	err = tk.ExecToErr("batch on a limit 10 delete from t limit 10")
	require.EqualError(t, err, "Non-transactional statements don't support limit")
	checkFn()

	err = tk.ExecToErr("batch on a limit 10 insert into t1 select * from t order by a")
	require.EqualError(t, err, "Non-transactional statements don't support order by")
	err = tk.ExecToErr("batch on a limit 10 insert into t1 select * from t order by a on duplicate key update t1.b=t.b")
	require.EqualError(t, err, "Non-transactional statements don't support order by")
	err = tk.ExecToErr("batch on a limit 10 delete from t order by a")
	require.EqualError(t, err, "Non-transactional statements don't support order by")
	checkFn()

	err = tk.ExecToErr("prepare nt FROM 'batch limit 1 insert into t1 select * from t'")
	require.EqualError(t, err, "[executor:1295]This command is not supported in the prepared statement protocol yet")
	err = tk.ExecToErr("prepare nt FROM 'batch on a limit 10 insert into t1 select * from t on duplicate key update t1.b=t.b'")
	require.EqualError(t, err, "[executor:1295]This command is not supported in the prepared statement protocol yet")
	err = tk.ExecToErr("prepare nt FROM 'batch limit 1 delete from t'")
	require.EqualError(t, err, "[executor:1295]This command is not supported in the prepared statement protocol yet")

	err = tk.ExecToErr("batch limit 1 insert into t select 1, 1")
	require.EqualError(t, err, "table reference is nil")
	err = tk.ExecToErr("batch limit 1 insert into t select * from (select 1, 2) tmp")
	require.EqualError(t, err, "Non-transactional DML, table name not found in join")
}

func TestNonTransactionalDMLWorkWithForeignKey(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	// t1 is the parent table, t2 is the child table, t3 is a helper table.
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1, t2, t3")
	tk.MustExec("create table t1(a int, b int, key(a), key(b))")
	tk.MustExec("create table t2(a int, b int, foreign key (a) references t1(a), key(b))")
	tk.MustExec("create table t3(a int, b int, key(a))")

	cleanFn := func() {
		tk.MustExec("truncate t3")
		tk.MustExec("truncate t2")
		// Cannot truncate t1 because it is the parent table
		tk.MustExec("delete from t1")
	}

	// The check should work for INSERT
	for i := range 100 {
		tk.MustExec(fmt.Sprintf("insert into t1 values (%d, %d)", i, i))
		tk.MustExec(fmt.Sprintf("insert into t3 values (%d, %d)", i, i))
	}
	tk.MustExec("DELETE FROM t1 WHERE a = 55")
	tk.MustContainErrMsg("BATCH ON a LIMIT 10 INSERT INTO t2 SELECT * FROM t3", "Cannot add or update a child row: a foreign key constraint fails")
	// Though it failed, some data is still inserted
	tk.MustQuery("select count(*) from t2").Check(testkit.Rows("50"))
	cleanFn()

	// The check should work for UPDATE
	for i := range 100 {
		tk.MustExec(fmt.Sprintf("insert into t1 values (%d, %d)", i, i))
	}
	tk.MustExec("DELETE FROM t1 WHERE a = 55")
	for i := range 100 {
		if i != 55 {
			tk.MustExec(fmt.Sprintf("insert into t2 values (%d, %d)", i, i))
		}
	}
	tk.MustContainErrMsg("BATCH ON b LIMIT 10 UPDATE t2 SET a = a + 1", "Cannot add or update a child row: a foreign key constraint fails")
	tk.MustQuery("select min(a) from t2").Check(testkit.Rows("1"))
	cleanFn()

	// The check should work for DELETE
	for i := range 100 {
		tk.MustExec(fmt.Sprintf("insert into t1 values (%d, %d)", i, i))
	}
	tk.MustExec("DELETE FROM t1 WHERE a = 55")
	for i := 56; i < 100; i++ {
		tk.MustExec(fmt.Sprintf("insert into t2 values (%d, %d)", i, i))
	}
	tk.MustContainErrMsg("BATCH ON b LIMIT 10 DELETE FROM t1", "Cannot delete or update a parent row: a foreign key constraint fails")
	tk.MustQuery("select count(*) from t1").Check(testkit.Rows("49"))
	cleanFn()
}

func TestNonTransactionalMetrics(t *testing.T) {
	readCounter := func(counter prometheus.Counter) float64 {
		var metric dto.Metric
		require.Nil(t, counter.Write(&metric))
		return metric.Counter.GetValue()
	}
	type checkMetric struct {
		metric prometheus.Counter
		diff   int
	}
	readCounters := func(checkMetrics []checkMetric) []float64 {
		counters := make([]float64, len(checkMetrics))
		for i, cm := range checkMetrics {
			counters[i] = readCounter(cm.metric)
		}
		return counters
	}

	runAndCheck := func(tp string, fn func()) {
		var (
			affectedRowsCounter prometheus.Counter
			stmtNodeCounter     prometheus.Counter
		)
		switch tp {
		case "insert":
			affectedRowsCounter = metrics.AffectedRowsCounterNTDMLInsert
			stmtNodeCounter = metrics.StmtNodeCounter.WithLabelValues("NTDML-Insert", "", "default")
		case "replace":
			affectedRowsCounter = metrics.AffectedRowsCounterNTDMLReplace
			stmtNodeCounter = metrics.StmtNodeCounter.WithLabelValues("NTDML-Replace", "", "default")
		case "delete":
			affectedRowsCounter = metrics.AffectedRowsCounterNTDMLDelete
			stmtNodeCounter = metrics.StmtNodeCounter.WithLabelValues("NTDML-Delete", "", "default")
		case "update":
			affectedRowsCounter = metrics.AffectedRowsCounterNTDMLUpdate
			stmtNodeCounter = metrics.StmtNodeCounter.WithLabelValues("NTDML-Update", "", "default")
		default:
			require.Fail(t, "Unknown type of DML", tp)
		}
		checkMetrics := []checkMetric{
			{affectedRowsCounter, 100},
			{stmtNodeCounter, 11}, // 1 Select + 10 split DMLs
			{metrics.AffectedRowsCounterInsert, 0},
			{metrics.AffectedRowsCounterReplace, 0},
			{metrics.AffectedRowsCounterDelete, 0},
			{metrics.AffectedRowsCounterUpdate, 0},
			{metrics.StmtNodeCounter.WithLabelValues("Insert", "", "default"), 0},
			{metrics.StmtNodeCounter.WithLabelValues("Replace", "", "default"), 0},
			{metrics.StmtNodeCounter.WithLabelValues("Delete", "", "default"), 0},
			{metrics.StmtNodeCounter.WithLabelValues("Update", "", "default"), 0},
		}

		before := readCounters(checkMetrics)
		fn()
		after := readCounters(checkMetrics)
		for i, cm := range checkMetrics {
			require.Equal(t, cm.diff, int(after[i]-before[i]+0.001), "metric %s should increase by %d", cm.metric.Desc().String(), cm.diff)
		}
	}

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1, t2")
	tk.MustExec("create table t1(a int)")
	tk.MustExec("create table t2(a int)")
	for i := 0; i < 100; i++ {
		tk.MustExec(fmt.Sprintf("insert into t1 values (%d)", i))
	}
	runAndCheck("insert", func() {
		tk.MustExec("BATCH LIMIT 10 INSERT INTO t2 SELECT * FROM t1")
	})
	runAndCheck("update", func() {
		tk.MustExec("BATCH LIMIT 10 UPDATE t2 SET a = a + 1")
	})
	runAndCheck("delete", func() {
		tk.MustExec("BATCH LIMIT 10 DELETE FROM t2")
	})
	runAndCheck("replace", func() {
		tk.MustExec("BATCH LIMIT 10 REPLACE INTO t2 SELECT * FROM t1")
	})
}

func TestNonTransactionalDmlIgnoreMaxExecutionTime(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@tidb_max_chunk_size=10")
	tk.MustExec("set @@max_execution_time=1000")
	tk.MustExec("set @@tidb_dml_max_execution_time=1000")
	tk.MustExec("use test")
	tk.MustExec("create table t(a int, b int, key(a))")
	for i := range 100 {
		tk.MustExec(fmt.Sprintf("insert into t values (%d, %d)", i, i*2))
	}
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/session/CheckMaxExecutionTime", `return(true)`))
	defer failpoint.Disable("github.com/pingcap/tidb/pkg/session/CheckMaxExecutionTime")
	tk.MustExec("batch on a limit 10 update t set b = b + 1 where b > 0")
	require.Equal(t, uint64(0), tk.Session().ShowProcess().MaxExecutionTime)
	require.Equal(t, uint64(1000), tk.Session().GetSessionVars().DMLMaxExecutionTime)

	tk.MustExec("update t set b = b + 1 where a = 0")
	require.Equal(t, uint64(1000), tk.Session().ShowProcess().MaxExecutionTime)
}

func TestNonTransactionalDMLWithMaskedShardColumn(t *testing.T) {
	store := testkit.CreateMockStore(t)
	root := testkit.NewTestKit(t, store)
	root.MustExec("use test")
	root.MustExec("create user nt_masked, nt_unmasked")
	root.MustExec("grant select, update, delete on test.* to nt_masked, nt_unmasked")
	masked := testkit.NewTestKit(t, store)
	require.NoError(t, masked.Session().Auth(&auth.UserIdentity{Username: "nt_masked", Hostname: "%"}, nil, nil, nil))
	masked.MustExec("use test")
	unmasked := testkit.NewTestKit(t, store)
	require.NoError(t, unmasked.Session().Auth(&auth.UserIdentity{Username: "nt_unmasked", Hostname: "%"}, nil, nil, nil))
	unmasked.MustExec("use test")

	reset := func(policy string) {
		root.MustExec("drop table if exists t")
		root.MustExec("create table t(id int primary key, c varchar(20), v int, key(c))")
		root.MustExec("insert into t values (1, 'aa', 0), (2, 'bb', 0), (3, 'cc', 0), (4, null, 0)")
		if policy != "" {
			root.MustExec("create masking policy p on t(c) as " + policy + " enable")
		}
	}
	const maskedErr = "shard column c is masked for the current user"
	dmls := []string{"delete from t", "update t set v = 1"}
	check := func(tk *testkit.TestKit, dml string) {
		tk.MustQuery("batch on c limit 1 " + dml).Check(testkit.Rows("4 all succeeded"))
		if strings.HasPrefix(dml, "delete") {
			root.MustQuery("select count(*) from t").Check(testkit.Rows("0"))
		} else {
			root.MustQuery("select count(*) from t where v = 1").Check(testkit.Rows("4"))
		}
	}

	// Shard boundaries read through a mask would match no stored row: the
	// statement is rejected before any job runs, in every form.
	for _, tk := range []*testkit.TestKit{root, masked} {
		for _, dml := range dmls {
			reset("mask_full(c)")
			tk.MustContainErrMsg("batch on c limit 1 "+dml, maskedErr)
			tk.MustContainErrMsg("batch on c limit 1 dry run "+dml, maskedErr)
			tk.MustContainErrMsg("batch on c limit 1 dry run query "+dml, maskedErr)
			root.MustQuery("select count(*) from t where v = 0").Check(testkit.Rows("4"))
			// Another shard column still works on the same table.
			tk.MustQuery("batch on id limit 1 " + dml).Check(testkit.Rows("4 all succeeded"))
		}
	}

	// A user who cannot select the shard column gets the errors and output of
	// a table without policy, so the check does not reveal the policy.
	root.MustExec("create user nt_none, nt_dml, nt_other_col")
	for _, policy := range []string{"mask_full(c)", ""} {
		reset(policy)
		root.MustExec("grant update, delete on test.t to nt_dml")
		root.MustExec("grant select(id, v), update, delete on test.t to nt_other_col")
		for user, selectErr := range map[string]string{
			"nt_none":      "[planner:1142]SELECT command denied to user 'nt_none'@'%' for table 't'",
			"nt_dml":       "[planner:1142]SELECT command denied to user 'nt_dml'@'%' for table 't'",
			"nt_other_col": "[planner:1142]SELECT command denied to user 'nt_other_col'@'%' for table 't'",
		} {
			tk := testkit.NewTestKit(t, store)
			require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: user, Hostname: "%"}, nil, nil, nil))
			for _, dml := range []string{"delete from test.t", "update test.t set v = 1"} {
				require.EqualError(t, tk.ExecToErr("batch on c limit 1 "+dml), selectErr)
				require.EqualError(t, tk.ExecToErr("batch on c limit 1 dry run "+dml), selectErr)
				tk.MustQuery("batch on c limit 1 dry run query " + dml).Check(testkit.Rows(
					"SELECT `c` FROM `test`.`t` WHERE TRUE ORDER BY IF(ISNULL(`c`),0,1),`c`"))
			}
		}
		root.MustQuery("select count(*) from t where v = 0").Check(testkit.Rows("4"))
	}

	// A column-level SELECT privilege on the shard column is enough to see the
	// masked values, hence to be told about the mask.
	reset("mask_full(c)")
	root.MustExec("create user nt_shard_col")
	root.MustExec("grant select(c), update, delete on test.t to nt_shard_col")
	shardCol := testkit.NewTestKit(t, store)
	require.NoError(t, shardCol.Session().Auth(&auth.UserIdentity{Username: "nt_shard_col", Hostname: "%"}, nil, nil, nil))
	for _, form := range []string{"", "dry run ", "dry run query "} {
		shardCol.MustContainErrMsg("batch on c limit 1 "+form+"delete from test.t", maskedErr)
	}

	// A user the policy does not mask reads the stored boundaries.
	for _, dml := range dmls {
		reset("case when current_user() = 'nt_unmasked@%' then c else mask_full(c) end")
		masked.MustContainErrMsg("batch on c limit 1 "+dml, maskedErr)
		rows := unmasked.MustQuery("batch on c limit 1 dry run " + dml).Rows()
		require.Len(t, rows, 2)
		require.Contains(t, rows[1][0], "'cc'")
		check(unmasked, dml)
	}

	// A disabled policy and a table without policy are not affected.
	for _, dml := range dmls {
		reset("mask_full(c)")
		root.MustExec("alter table t disable masking policy p")
		check(masked, dml)
		reset("")
		check(masked, dml)
	}
}

// TestNonTransactionalDmlNonDefaultScanConcurrency is the regression test for
// issue #67329: the shard-discovery SELECT inside a non-transactional DML used
// to inherit the default tidb_distsql_scan_concurrency, which the request
// builder caps to 2 for ordered scans on the assumption that the bottleneck is
// the MySQL protocol returning rows to the client. That assumption does not
// hold for the internal NT-DML SELECT, which feeds the shard planner. With the
// fix, buildShardJobs nudges DistSQLScanConcurrency off the default for the
// duration of the inner SELECT and restores it via defer.
//
// The CheckShardSelectScanConcurrency failpoint, enabled below, asserts the
// invariant from inside buildShardJobs: while the inner SELECT runs, the
// session's DistSQLScanConcurrency is NOT the default value. On the
// pre-fix code this assertion would fail and surface as an execution error
// from the BATCH ... DELETE statement.
func TestNonTransactionalDmlNonDefaultScanConcurrency(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@tidb_max_chunk_size=10")
	tk.MustExec("use test")
	tk.MustExec("create table t(a int, b int, key(a))")
	for i := range 50 {
		tk.MustExec(fmt.Sprintf("insert into t values (%d, %d)", i, i*2))
	}

	// Confirm the session is at default scan concurrency before the test.
	original := tk.MustQuery("select @@tidb_distsql_scan_concurrency").Rows()[0][0].(string)

	require.NoError(t, failpoint.Enable(
		"github.com/pingcap/tidb/pkg/session/CheckShardSelectScanConcurrency",
		`return(true)`))
	defer failpoint.Disable("github.com/pingcap/tidb/pkg/session/CheckShardSelectScanConcurrency")

	tk.MustExec("batch on a limit 10 delete from t where b >= 0")

	// The session-level value MUST be unchanged after the NT-DML completes;
	// the defer in buildShardJobs is responsible for the restore.
	after := tk.MustQuery("select @@tidb_distsql_scan_concurrency").Rows()[0][0].(string)
	require.Equal(t, original, after,
		"tidb_distsql_scan_concurrency was not restored after non-transactional DML")
}
