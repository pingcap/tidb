// Copyright 2021 PingCAP, Inc.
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

package ctetest

import (
	"fmt"
	"math/rand"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestCTEIssue49096(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test;")
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/executor/mock_cte_exec_panic_avoid_deadlock", "return(true)"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/executor/mock_cte_exec_panic_avoid_deadlock"))
	}()
	insertStr := "insert into t1 values(0)"
	rowNum := 10
	vals := make([]int, rowNum)
	vals[0] = 0
	for i := 1; i < rowNum; i++ {
		v := rand.Intn(100)
		vals[i] = v
		insertStr += fmt.Sprintf(", (%d)", v)
	}
	tk.MustExec("drop table if exists t1, t2;")
	tk.MustExec("create table t1(c1 int);")
	tk.MustExec("create table t2(c1 int);")
	tk.MustExec(insertStr)
	// should be insert statement, otherwise it couldn't step int resetCTEStorageMap in handleNoDelay func.
	sql := "insert into t2 with cte1 as ( " +
		"select c1 from t1) " +
		"select c1 from cte1 natural join (select * from cte1 where c1 > 0) cte2 order by c1;"
	tk.MustExec(sql) // No deadlock
}

func TestSpillToDisk(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("SET GLOBAL tidb_enable_tmp_storage_on_oom = 1")
	defer tk.MustExec("SET GLOBAL tidb_enable_tmp_storage_on_oom = 0")
	tk.MustExec("use test;")

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/executor/testCTEStorageSpill", "return(true)"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/executor/testCTEStorageSpill"))
		tk.MustExec("set tidb_mem_quota_query = 1073741824;")
	}()
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/executor/sortexec/testSortedRowContainerSpill", "return(true)"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/executor/sortexec/testSortedRowContainerSpill"))
	}()

	// Use duplicated rows to test UNION DISTINCT.
	tk.MustExec("set tidb_mem_quota_query = 1073741824;")
	insertStr := "insert into t1 values(0)"
	rowNum := 1000
	vals := make([]int, rowNum)
	vals[0] = 0
	for i := 1; i < rowNum; i++ {
		v := rand.Intn(100)
		vals[i] = v
		insertStr += fmt.Sprintf(", (%d)", v)
	}
	tk.MustExec("drop table if exists t1;")
	tk.MustExec("create table t1(c1 int);")
	tk.MustExec(insertStr)
	tk.MustExec("set tidb_mem_quota_query = 40000;")
	tk.MustExec("set cte_max_recursion_depth = 500000;")
	sql := fmt.Sprintf("with recursive cte1 as ( "+
		"select c1 from t1 "+
		"union "+
		"select c1 + 1 c1 from cte1 where c1 < %d) "+
		"select c1 from cte1 order by c1;", rowNum)
	rows := tk.MustQuery(sql)

	memTracker := tk.Session().GetSessionVars().StmtCtx.MemTracker
	diskTracker := tk.Session().GetSessionVars().StmtCtx.DiskTracker
	require.Greater(t, memTracker.MaxConsumed(), int64(0))
	require.Greater(t, diskTracker.MaxConsumed(), int64(0))

	slices.Sort(vals)
	resRows := make([]string, 0, rowNum)
	for i := vals[0]; i <= rowNum; i++ {
		resRows = append(resRows, fmt.Sprintf("%d", i))
	}
	rows.Check(testkit.Rows(resRows...))
}

func TestCTEExecError(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	tk.MustExec("drop table if exists src;")
	tk.MustExec("create table src(first int, second int);")

	insertStr := fmt.Sprintf("insert into src values (%d, %d)", rand.Intn(1000), rand.Intn(1000))
	for range 1000 {
		insertStr += fmt.Sprintf(",(%d, %d)", rand.Intn(1000), rand.Intn(1000))
	}
	insertStr += ";"
	tk.MustExec(insertStr)

	// Increase projection concurrency and decrease chunk size
	// to increase the probability of reproducing the problem.
	tk.MustExec("set tidb_max_chunk_size = 32")
	tk.MustExec("set tidb_projection_concurrency = 20")
	for range 10 {
		err := tk.QueryToErr("with recursive cte(iter, first, second, result) as " +
			"(select 1, first, second, first+second from src " +
			" union all " +
			"select iter+1, second, result, second+result from cte where iter < 80 )" +
			"select * from cte")
		require.True(t, terror.ErrorEqual(err, types.ErrOverflow))
	}
}

func TestCTEPanic(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	tk.MustExec("create table t1(c1 int)")
	tk.MustExec("insert into t1 values(1), (2), (3)")

	fpPathPrefix := "github.com/pingcap/tidb/pkg/executor/"
	fp := "testCTESeedPanic"
	require.NoError(t, failpoint.Enable(fpPathPrefix+fp, fmt.Sprintf(`panic("%s")`, fp)))
	err := tk.QueryToErr("with recursive cte1 as (select c1 from t1 union all select c1 + 1 from cte1 where c1 < 5) select t_alias_1.c1 from cte1 as t_alias_1 inner join cte1 as t_alias_2 on t_alias_1.c1 = t_alias_2.c1 order by c1")
	require.Contains(t, err.Error(), fp)
	require.NoError(t, failpoint.Disable(fpPathPrefix+fp))

	fp = "testCTERecursivePanic"
	require.NoError(t, failpoint.Enable(fpPathPrefix+fp, fmt.Sprintf(`panic("%s")`, fp)))
	err = tk.QueryToErr("with recursive cte1 as (select c1 from t1 union all select c1 + 1 from cte1 where c1 < 5) select t_alias_1.c1 from cte1 as t_alias_1 inner join cte1 as t_alias_2 on t_alias_1.c1 = t_alias_2.c1 order by c1")
	require.Contains(t, err.Error(), fp)
	require.NoError(t, failpoint.Disable(fpPathPrefix+fp))
}

func TestCTEDelSpillFile(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	tk.MustExec("drop table if exists t1, t2;")
	tk.MustExec("create table t1(c1 int, c2 int);")
	tk.MustExec("create table t2(c1 int);")
	tk.MustExec("insert into t2 values(1);")
	tk.MustExec("set @@cte_max_recursion_depth = 100;")
	tk.MustExec("set @@tidb_mem_quota_query = 100;")
	tk.MustExec("set global tidb_mem_oom_action = 'cancel';")
	// Make sure the OOM happens.
	tk.MustExecToErr("insert into t1 (c1, c2) with recursive cte1 as (select c1 from t2 union select cte1.c1 + 1 from cte1 where cte1.c1 < 100) select cte1.c1, cte1.c1+1 from cte1;")
	tk.MustExec("set global tidb_mem_oom_action = 'log';")
	// Test that the storage is cleaned as expected.
	tk.MustExec("insert into t1 (c1, c2) with recursive cte1 as (select c1 from t2 union select cte1.c1 + 1 from cte1 where cte1.c1 < 100) select cte1.c1, cte1.c1+1 from cte1;")
	require.Nil(t, tk.Session().GetSessionVars().StmtCtx.CTEStorageMap)
}

func TestCTEShareCorColumn(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	tk.MustExec("drop table if exists t1, t2;")
	tk.MustExec("create table t1(c1 int, c2 varchar(100));")
	tk.MustExec("insert into t1 values(1, '2020-10-10');")
	tk.MustExec("create table t2(c1 int, c2 date);")
	tk.MustExec("insert into t2 values(1, '2020-10-10');")
	for range 100 {
		tk.MustQuery("with cte1 as (select t1.c1, (select t2.c2 from t2 where t2.c2 = str_to_date(t1.c2, '%Y-%m-%d')) from t1 inner join t2 on t1.c1 = t2.c1) select /*+ hash_join_build(alias1) */ * from cte1 alias1 inner join cte1 alias2 on alias1.c1 =   alias2.c1;").Check(testkit.Rows("1 2020-10-10 1 2020-10-10"))
		tk.MustQuery("with cte1 as (select t1.c1, (select t2.c2 from t2 where t2.c2 = str_to_date(t1.c2, '%Y-%m-%d')) from t1 inner join t2 on t1.c1 = t2.c1) select /*+ hash_join_build(alias2) */ * from cte1 alias1 inner join cte1 alias2 on alias1.c1 =   alias2.c1;").Check(testkit.Rows("1 2020-10-10 1 2020-10-10"))
	}

	tk.MustExec("drop table if exists t1;")
	tk.MustExec("create table t1(a int);")
	tk.MustExec("insert into t1 values(1), (2);")
	tk.MustQuery("SELECT * FROM t1 dt WHERE EXISTS( WITH RECURSIVE qn AS (SELECT a AS b UNION ALL SELECT b+1 FROM qn WHERE b=0 or b = 1) SELECT * FROM qn dtqn1 where exists (select /*+ NO_DECORRELATE() */ b from qn where dtqn1.b+1));").Check(testkit.Rows("1", "2"))
}

func TestCTEIterationMemTracker(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	insertStr := "insert into t1 values(0)"
	rowNum := 1000
	vals := make([]int, rowNum)
	vals[0] = 0
	for i := 1; i < rowNum; i++ {
		v := rand.Intn(100)
		vals[i] = v
		insertStr += fmt.Sprintf(", (%d)", v)
	}
	tk.MustExec("use test;")
	tk.MustExec("drop table if exists t1;")
	tk.MustExec("create table t1(c1 int);")
	tk.MustExec(insertStr)

	tk.MustExec("set @@cte_max_recursion_depth=1000000")
	tk.MustExec("set global tidb_mem_oom_action = 'log';")
	defer func() {
		tk.MustExec("set global tidb_mem_oom_action = default;")
	}()
	tk.MustExec("set @@tidb_mem_quota_query=10;")
	maxIter := 5000
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/executor/assertIterTableSpillToDisk", fmt.Sprintf("return(%d)", maxIter)))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/executor/assertIterTableSpillToDisk"))
	}()
	tk.MustQuery(fmt.Sprintf("explain analyze with recursive cte1 as (select c1 from t1 union all select c1 + 1 c1 from cte1 where c1 < %d) select * from cte1", maxIter))
}

func TestCTETableInvalidTask(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("CREATE TABLE p ( groupid bigint(20) DEFAULT NULL, KEY k1 (groupid));")
	tk.MustExec(`CREATE TABLE g (groupid bigint(20) DEFAULT NULL,parentid bigint(20) NOT NULL,KEY k1 (parentid),KEY k2 (groupid,parentid));`)
	tk.MustExec(`set tidb_opt_enable_hash_join=off;`)
	tk.MustQuery(`explain format='brief' WITH RECURSIVE w(gid) AS (
  SELECT
    groupId
  FROM
    p
  UNION
  SELECT
    g.groupId
  FROM
    g
    JOIN w ON g.parentId = w.gid
)
SELECT
  1
FROM
  g
WHERE
  g.groupId IN (
    SELECT
      gid
    FROM
      w
  );`).Check(testkit.Rows(
		"Projection 9990.00 root  1->Column#22",
		"└─IndexJoin 9990.00 root  inner join, inner:IndexReader, outer key:test.p.groupid, inner key:test.g.groupid, equal cond:eq(test.p.groupid, test.g.groupid)",
		"  ├─HashAgg(Build) 12800.00 root  group by:test.p.groupid, funcs:firstrow(test.p.groupid)->test.p.groupid",
		"  │ └─Selection 12800.00 root  not(isnull(test.p.groupid))",
		"  │   └─CTEFullScan 16000.00 root CTE:w data:CTE_0",
		"  └─IndexReader(Probe) 9990.00 root  index:Selection",
		"    └─Selection 9990.00 cop[tikv]  not(isnull(test.g.groupid))",
		"      └─IndexRangeScan 10000.00 cop[tikv] table:g, index:k2(groupid, parentid) range: decided by [eq(test.g.groupid, test.p.groupid)], keep order:false, stats:pseudo",
		"CTE_0 16000.00 root  Recursive CTE",
		"├─IndexReader(Seed Part) 10000.00 root  index:IndexFullScan",
		"│ └─IndexFullScan 10000.00 cop[tikv] table:p, index:k1(groupid) keep order:false, stats:pseudo",
		"└─IndexHashJoin(Recursive Part) 10000.00 root  inner join, inner:IndexLookUp, outer key:test.p.groupid, inner key:test.g.parentid, equal cond:eq(test.p.groupid, test.g.parentid)",
		"  ├─Selection(Build) 8000.00 root  not(isnull(test.p.groupid))",
		"  │ └─CTETable 10000.00 root  Scan on CTE_0",
		"  └─IndexLookUp(Probe) 10000.00 root  ",
		"    ├─IndexRangeScan(Build) 10000.00 cop[tikv] table:g, index:k1(parentid) range: decided by [eq(test.g.parentid, test.p.groupid)], keep order:false, stats:pseudo",
		"    └─TableRowIDScan(Probe) 10000.00 cop[tikv] table:g keep order:false, stats:pseudo"))
	tk.MustQuery(`show warnings`).Check(testkit.Rows())
}

func TestCTEReuseHashTableAcrossIterations(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table seed (id int)")
	tk.MustExec("create table g (id int, parent int, key(parent))")
	// 3 chains of 50 rows: the recursive part runs 50 times with 3 rows in the working table.
	tk.MustExec("insert into seed values (1), (2), (3)")
	tk.MustExec("insert into g with recursive c(n) as (select 4 union all select n + 1 from c where n < 153) select n, n - 3 from c")
	tk.MustExec("analyze table seed, g all columns")

	query := func(hint, union, join string) string {
		return fmt.Sprintf("with recursive w(id, d) as (select id, 0 from seed %s select /*+ %s */ g.id, w.d + 1 from g %s w on g.parent = w.id where w.d < 100) "+
			"select count(*), sum(id), sum(d), max(d) from w", union, hint, join)
	}
	// buildRows returns the rows that the build side of the hash join in the recursive part returned.
	buildRows := func(sql string) string {
		rows := tk.MustQuery("explain analyze " + sql).Rows()
		inRecursivePart := false
		for i, row := range rows {
			inRecursivePart = inRecursivePart || strings.Contains(row[0].(string), "Recursive Part")
			if inRecursivePart && strings.Contains(row[0].(string), "HashJoin") {
				require.Contains(t, rows[i+1][0], "(Build)")
				return rows[i+1][2].(string)
			}
		}
		require.Fail(t, "no hash join in the recursive part", "%v", rows)
		return ""
	}

	for _, union := range []string{"union", "union all"} {
		expected := tk.MustQuery(query("inl_join(g)", union, "join")).Rows()
		require.Equal(t, "153", expected[0][0])
		require.Equal(t, "50", expected[0][3])
		// g is the build side and is the same in every iteration: it is read and built once.
		reuse := query("hash_join_build(g)", union, "join")
		tk.MustQuery(reuse).Check(expected)
		require.Equal(t, "150", buildRows(reuse))
		// The working table is the build side: nothing can be kept.
		rebuild := query("hash_join_probe(g)", union, "join")
		tk.MustQuery(rebuild).Check(expected)
		require.Equal(t, "153", buildRows(rebuild))
		// The hash table of an outer join is not kept.
		outer := query("hash_join_build(g)", union, "right join")
		tk.MustQuery(outer).Check(tk.MustQuery(query("merge_join(g)", union, "right join")).Rows())
	}

	// A build side that can differ from one iteration to the next is built by every iteration.
	tk.MustExec("create sequence seq")
	for _, volatile := range []string{
		"(select id, parent from g where rand() < 2)",
		"(select id, parent from g where nextval(seq) > 0)",
		"(select id, parent from g where sleep(0) = 0)",
	} {
		sql := fmt.Sprintf("with recursive w(id, d) as (select id, 0 from seed union all select /*+ hash_join_build(g) */ g.id, w.d + 1 from %s g join w on g.parent = w.id where w.d < 100) "+
			"select count(*), sum(id), sum(d), max(d) from w", volatile)
		rows := tk.MustQuery("explain analyze " + sql).Rows()
		hasHashJoin := false
		for i, row := range rows {
			if strings.Contains(row[0].(string), "HashJoin") {
				hasHashJoin = true
				require.Contains(t, rows[i+1][0], "(Build)", volatile)
				// 51 iterations read the 150 rows of g.
				require.Equal(t, "7650", rows[i+1][2], "%s\n%v", volatile, rows)
			}
		}
		require.True(t, hasHashJoin, "%s\n%v", volatile, rows)
		tk.MustQuery(sql).Check(testkit.Rows("153 11781 3825 50"))
	}
	// Each of the 51 iterations of each of the two executions took 150 values of the sequence.
	tk.MustQuery("select nextval(seq)").Check(testkit.Rows(strconv.Itoa(2*51*150 + 1)))

	// A parallel merge join runs its children as data sources of a shuffle.
	tk.MustExec("set @@tidb_merge_join_concurrency = 4")
	shuffled := "with recursive w(id, d) as (select id, 0 from seed union all " +
		"select /*+ merge_join(h), hash_join_build(g) */ g.id, w.d + 1 from g join w on g.parent = w.id join g h on h.id = g.id where w.d < 100) " +
		"select count(*), sum(id), sum(d), max(d) from w"
	rows := tk.MustQuery("explain analyze " + shuffled).Rows()
	hasShuffle, hasHashJoin := false, false
	for i, row := range rows {
		hasShuffle = hasShuffle || strings.Contains(row[0].(string), "Shuffle")
		if strings.Contains(row[0].(string), "HashJoin") {
			hasHashJoin = true
			require.True(t, hasShuffle, "%v", rows)
			require.Contains(t, rows[i+1][0], "(Build)")
			require.Equal(t, "150", rows[i+1][2], "%v", rows)
		}
	}
	require.True(t, hasShuffle, "%v", rows)
	require.True(t, hasHashJoin, "%v", rows)
	tk.MustQuery(shuffled).Check(testkit.Rows("153 11781 3825 50"))
	tk.MustExec("set @@tidb_merge_join_concurrency = default")

	// The execution is the same when the statement runs again.
	reuse := query("hash_join_build(g)", "union", "join")
	tk.MustExec("prepare st from '" + strings.ReplaceAll(reuse, "'", "''") + "'")
	for range 3 {
		tk.MustQuery("execute st").Check(testkit.Rows("153 11781 3825 50"))
	}

	// A build side that is read once is cheaper than a probe side that every iteration reads.
	cost := func(hint string) float64 {
		rows := tk.MustQuery("explain format = 'verbose' " + query(hint, "union", "join")).Rows()
		for _, row := range rows {
			if strings.Contains(row[0].(string), "Recursive Part") {
				c, err := strconv.ParseFloat(row[2].(string), 64)
				require.NoError(t, err)
				return c
			}
		}
		require.Fail(t, "no recursive part", "%v", rows)
		return 0
	}
	require.Less(t, cost("hash_join_build(g)"), cost("hash_join_probe(g)"))
}

func TestCTEReuseHashTableSpill(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table seed (id int)")
	tk.MustExec("create table g (id int, parent int, pad varchar(200))")
	tk.MustExec("insert into seed values (1), (2), (3)")
	// 3 chains of 5 rows, and rows that match nothing to make the build side large.
	tk.MustExec("insert into g with recursive c(n) as (select 4 union all select n + 1 from c where n < 18) select n, n - 3, repeat('x', 200) from c")
	tk.MustExec("set @@cte_max_recursion_depth = 100000")
	tk.MustExec("insert into g with recursive c(n) as (select 1000 union all select n + 1 from c where n < 21000) select n, -n, repeat('x', 200) from c")
	tk.MustExec("analyze table seed, g all columns")

	sql := "with recursive w(id, d) as (select id, 0 from seed union all select /*+ hash_join_build(g) */ g.id, w.d + length(g.pad) - 199 from g join w on g.parent = w.id where w.d < 100) " +
		"select count(*), sum(id), sum(d), max(d) from w"
	expected := tk.MustQuery(sql).Rows()
	require.Equal(t, "18", expected[0][0])

	buildRows := func() (rows string, spilled bool) {
		for i, row := range tk.MustQuery("explain analyze " + sql).Rows() {
			if strings.Contains(row[0].(string), "HashJoin") {
				return tk.MustQuery("explain analyze " + sql).Rows()[i+1][2].(string), strings.Contains(row[5].(string), "spill:{round")
			}
		}
		require.Fail(t, "no hash join")
		return "", false
	}
	rows, spilled := buildRows()
	require.False(t, spilled)
	require.Equal(t, "20016", rows)

	// A join that spilled has released its hash table: the next iteration reads the build side again.
	tk.MustExec("set @@tidb_mem_quota_query = 3000000")
	tk.MustQuery(sql).Check(expected)
	rows, spilled = buildRows()
	require.True(t, spilled, "%v", tk.MustQuery("explain analyze "+sql).Rows())
	require.Equal(t, strconv.Itoa(6*20016), rows)
}
