// Copyright 2024 PingCAP, Inc.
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

package join

import (
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

func TestSemiJoinOrder(t *testing.T) {
	t.Run("prefix index inner aggregation", func(t *testing.T) {
		tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
		tk.MustExec("use test")
		for _, tc := range []struct{ columnType, indexColumn string }{
			{"blob(54)", "c0(58)"},
			{"blob(54)", "c0(11)"},
			{"varbinary(54)", "c0"},
		} {
			tk.MustExec("create table t0(c0 " + tc.columnType + " not null)")
			tk.MustExec("create table t1(c0 " + tc.columnType + " not null)")
			tk.MustExec("insert into t0 values (unhex('')),(unhex('')),(unhex('302E36313136373338343339313134343736')),(unhex('2D5E097B69')),(unhex('2D31353234393434393733')),(unhex('3147')),(unhex('')),(unhex('534A4959EC92A54F5075'))")
			tk.MustExec("insert into t1 values " + strings.Repeat("(''),", 32) + "('-1524944973')")
			tk.MustExec("create index i0 on t0(" + tc.indexColumn + ")")
			tk.MustExec("analyze table t0,t1")
			tk.MustExec("drop stats t0")
			tk.MustExec("drop stats t1")
			rows := make([]string, 33)
			rows[32] = "-1524944973"
			tk.MustQuery("select t1.c0 from t1 where t1.c0 in (select t0.c0 from t0)").Sort().Check(testkit.Rows(rows...))
			tk.MustQuery("select ref0 from (select t1.c0 as ref0,t1.c0 in (select t0.c0 from t0) as ref1 from t1) s where ref1").Sort().Check(testkit.Rows(rows...))
			tk.MustExec("drop table t0,t1")
		}
	})
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test;")
		tk.MustExec("create table t1 (col0 int, col1 int);")
		tk.MustExec("create table t2 (col0 int, col1 int);")
		tk.MustExec("insert into t1 values (null, 3), (null, 5), (null, null), (1, 1), (1, 2), (1, null), (2, 1), (2, 2), (2, null), (3, 1), (3, 2), (3, 4), (3, null);")
		tk.MustExec("insert into t2 values (null, 3), (null, 4), (null, null), (1, 1), (3, 1), (3, 3), (3, null), (4, null), (4, 1), (4, 2), (4, 10);")
		result := testkit.Rows("1 <nil>",
			"1 1",
			"1 2",
			"3 <nil>",
			"3 1",
			"3 2",
			"3 4")
		tk.MustExec("set tidb_hash_join_version=optimized")
		tk.MustQuery("select * from t1 where exists (select 1 from t2 where t1.col0 = t2.col0) order by t1.col0, t1.col1;").Check(result)
		tk.MustQuery("select /*+ HASH_JOIN_BUILD(t1) */ * from t1 where exists (select 1 from t2 where t1.col0 = t2.col0) order by t1.col0, t1.col1;").Check(result)
		tk.MustQuery("select /*+ HASH_JOIN_BUILD(t2@sel_2) */ * from t1 where exists (select 1 from t2 where t1.col0 = t2.col0) order by t1.col0, t1.col1;").Check(result)
		tk.MustQuery("explain format = 'plan_tree' select  /*+ HASH_JOIN_BUILD(t1) */ * from t1 where exists (select 1 from t2 where t1.col0 = t2.col0) order by t1.col0, t1.col1;").Check(testkit.Rows(
			"Sort root  test.t1.col0, test.t1.col1",
			"└─HashJoin root  semi join, left side:TableReader, equal:[eq(test.t1.col0, test.t2.col0)]",
			"  ├─TableReader(Build) root  data:Selection",
			"  │ └─Selection cop[tikv]  not(isnull(test.t1.col0))",
			"  │   └─TableFullScan cop[tikv] table:t1 keep order:false, stats:pseudo",
			"  └─TableReader(Probe) root  data:Selection",
			"    └─Selection cop[tikv]  not(isnull(test.t2.col0))",
			"      └─TableFullScan cop[tikv] table:t2 keep order:false, stats:pseudo"))
		tk.MustQuery("show warnings").Check(testkit.Rows())
		tk.MustQuery("explain format = 'plan_tree' select  /*+ HASH_JOIN_BUILD(t2@sel_2) */ * from t1 where exists (select 1 from t2 where t1.col0 = t2.col0) order by t1.col0, t1.col1;").Check(testkit.Rows(
			"Sort root  test.t1.col0, test.t1.col1",
			"└─HashJoin root  semi join, left side:TableReader, equal:[eq(test.t1.col0, test.t2.col0)]",
			"  ├─TableReader(Build) root  data:Selection",
			"  │ └─Selection cop[tikv]  not(isnull(test.t2.col0))",
			"  │   └─TableFullScan cop[tikv] table:t2 keep order:false, stats:pseudo",
			"  └─TableReader(Probe) root  data:Selection",
			"    └─Selection cop[tikv]  not(isnull(test.t1.col0))",
			"      └─TableFullScan cop[tikv] table:t1 keep order:false, stats:pseudo"))
		tk.MustQuery("show warnings").Check(testkit.Rows())
		tk.MustExec("set tidb_hash_join_version=legacy")
		tk.MustQuery("select * from t1 where exists (select 1 from t2 where t1.col0 = t2.col0) order by t1.col0, t1.col1;").Check(result)
		tk.MustQuery("select /*+ HASH_JOIN_BUILD(t1) */ * from t1 where exists (select 1 from t2 where t1.col0 = t2.col0) order by t1.col0, t1.col1;").Check(result)
		tk.MustQuery("select /*+ HASH_JOIN_BUILD(t2@sel_2) */ * from t1 where exists (select 1 from t2 where t1.col0 = t2.col0) order by t1.col0, t1.col1;").Check(result)
		tk.MustQuery("explain format = 'plan_tree' select  /*+ HASH_JOIN_BUILD(t1) */ * from t1 where exists (select 1 from t2 where t1.col0 = t2.col0) order by t1.col0, t1.col1;").Check(testkit.Rows(
			"Sort root  test.t1.col0, test.t1.col1",
			"└─HashJoin root  semi join, left side:TableReader, equal:[eq(test.t1.col0, test.t2.col0)]",
			"  ├─TableReader(Build) root  data:Selection",
			"  │ └─Selection cop[tikv]  not(isnull(test.t2.col0))",
			"  │   └─TableFullScan cop[tikv] table:t2 keep order:false, stats:pseudo",
			"  └─TableReader(Probe) root  data:Selection",
			"    └─Selection cop[tikv]  not(isnull(test.t1.col0))",
			"      └─TableFullScan cop[tikv] table:t1 keep order:false, stats:pseudo"))
		tk.MustQuery("show warnings").Check(testkit.Rows(
			"Warning 1815 The HASH_JOIN_BUILD and HASH_JOIN_PROBE hints are not supported for semi join with hash join version 1. Please remove these hints",
			"Warning 1815 The HASH_JOIN_BUILD and HASH_JOIN_PROBE hints are not supported for semi join with hash join version 1. Please remove these hints"))
		tk.MustQuery("explain format = 'plan_tree' select  /*+ HASH_JOIN_BUILD(t2@sel_2) */ * from t1 where exists (select 1 from t2 where t1.col0 = t2.col0) order by t1.col0, t1.col1;").Check(testkit.Rows(
			"Sort root  test.t1.col0, test.t1.col1",
			"└─HashJoin root  semi join, left side:TableReader, equal:[eq(test.t1.col0, test.t2.col0)]",
			"  ├─TableReader(Build) root  data:Selection",
			"  │ └─Selection cop[tikv]  not(isnull(test.t2.col0))",
			"  │   └─TableFullScan cop[tikv] table:t2 keep order:false, stats:pseudo",
			"  └─TableReader(Probe) root  data:Selection",
			"    └─Selection cop[tikv]  not(isnull(test.t1.col0))",
			"      └─TableFullScan cop[tikv] table:t1 keep order:false, stats:pseudo"))
		tk.MustQuery("show warnings").Check(testkit.Rows(
			"Warning 1815 The HASH_JOIN_BUILD and HASH_JOIN_PROBE hints are not supported for semi join with hash join version 1. Please remove these hints",
			"Warning 1815 The HASH_JOIN_BUILD and HASH_JOIN_PROBE hints are not supported for semi join with hash join version 1. Please remove these hints"))
	})
}

func TestJoinWithNullEQ(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test;")
		// https://github.com/pingcap/tidb/issues/57583
		tk.MustExec("create table t1(id int, v1 int, v2 int, v3 int);")
		tk.MustExec(" create table t2(id int, v1 int, v2 int, v3 int);")
		tk.MustQuery("explain format = 'plan_tree' select t1.id from t1 join t2 on t1.v1 = t2.v2 intersect select t1.id from t1 join t2 on t1.v1 = t2.v2;").Check(testkit.Rows(
			"HashJoin root  semi join, left side:HashAgg, equal:[nulleq(test.t1.id, test.t1.id)]",
			"├─HashJoin(Build) root  inner join, equal:[eq(test.t1.v1, test.t2.v2)]",
			"│ ├─TableReader(Build) root  data:Selection",
			"│ │ └─Selection cop[tikv]  not(isnull(test.t2.v2))",
			"│ │   └─TableFullScan cop[tikv] table:t2 keep order:false, stats:pseudo",
			"│ └─TableReader(Probe) root  data:Selection",
			"│   └─Selection cop[tikv]  not(isnull(test.t1.v1))",
			"│     └─TableFullScan cop[tikv] table:t1 keep order:false, stats:pseudo",
			"└─HashAgg(Probe) root  group by:test.t1.id, funcs:firstrow(test.t1.id)->test.t1.id",
			"  └─HashJoin root  inner join, equal:[eq(test.t1.v1, test.t2.v2)]",
			"    ├─TableReader(Build) root  data:Selection",
			"    │ └─Selection cop[tikv]  not(isnull(test.t2.v2))",
			"    │   └─TableFullScan cop[tikv] table:t2 keep order:false, stats:pseudo",
			"    └─TableReader(Probe) root  data:Selection",
			"      └─Selection cop[tikv]  not(isnull(test.t1.v1))",
			"        └─TableFullScan cop[tikv] table:t1 keep order:false, stats:pseudo"))

		// https://github.com/pingcap/tidb/issues/60322
		tk.MustExec("CREATE TABLE tt0(c0 BOOL );")
		tk.MustExec("CREATE TABLE tt1(c0 CHAR );")
		tk.MustExec("INSERT INTO tt1 VALUES (NULL);")
		tk.MustExec("INSERT INTO tt0(c0) VALUES (false);")
		tk.MustQuery(`explain format = 'plan_tree' SELECT * FROM tt1
         LEFT JOIN (SELECT (0) AS col_0
                          FROM tt0) as subQuery1 ON ((subQuery1.col_0) = (tt1.c0))
         INNER JOIN tt0 ON (subQuery1.col_0 <=> tt0.c0);`).Check(testkit.Rows(
			"HashJoin root  inner join, equal:[nulleq(Column, test.tt0.c0)]",
			"├─TableReader(Build) root  data:TableFullScan",
			"│ └─TableFullScan cop[tikv] table:tt0 keep order:false, stats:pseudo",
			"└─HashJoin(Probe) root  left outer join, left side:Projection, equal:[eq(Column, Column)]",
			"  ├─Projection(Build) root  test.tt1.c0, cast(test.tt1.c0, double BINARY)->Column",
			"  │ └─TableReader root  data:TableFullScan",
			"  │   └─TableFullScan cop[tikv] table:tt1 keep order:false, stats:pseudo",
			"  └─Projection(Probe) root  0->Column, 0->Column",
			"    └─TableReader root  data:TableFullScan",
			"      └─TableFullScan cop[tikv] table:tt0 keep order:false, stats:pseudo"))
		tk.MustQuery(`SELECT * FROM tt1
         LEFT JOIN (SELECT (0) AS col_0
                          FROM tt0) as subQuery1 ON ((subQuery1.col_0) = (tt1.c0))
         INNER JOIN tt0 ON (subQuery1.col_0 <=> tt0.c0);`).Check(testkit.Rows())

		// https://github.com/pingcap/tidb/issues/75523
		// Merge join cannot run a join on a null-safe key, so with hash join disabled the
		// join had no physical plan. The hash join must stay available for it.
		tk.MustExec("create table n1(a int, b int);")
		tk.MustExec("create table n2(a int, b int);")
		tk.MustExec("insert into n1 values (1, 1), (2, null), (null, 3);")
		tk.MustExec("insert into n2 values (1, 1), (null, 3), (4, 4);")
		check := func() {
			tk.MustQuery("select a from n1 intersect select a from n2").Sort().Check(testkit.Rows("1", "<nil>"))
			tk.MustQuery("select a from n1 except select a from n2").Check(testkit.Rows("2"))
			tk.MustQuery("select n1.a, n2.b from n1 join n2 on n1.a <=> n2.a").Sort().Check(testkit.Rows("1 1", "<nil> 3"))
			tk.MustQuery("select n1.a, n2.b from n1 left join n2 on n1.a <=> n2.a and n1.b = n2.b").Sort().Check(
				testkit.Rows("1 1", "2 <nil>", "<nil> 3"))
			tk.MustQuery("select a from n1 where exists (select 1 from n2 where n1.a <=> n2.a)").Sort().Check(testkit.Rows("1", "<nil>"))
			tk.MustQuery("select a from n1 where not exists (select 1 from n2 where n1.a <=> n2.a)").Check(testkit.Rows("2"))
			// A CTE that is used twice is optimized inside a logical rule.
			tk.MustQuery("with c as (select a from n1 intersect select a from n2) select count(*) from c x, c y").Check(testkit.Rows("4"))
		}
		check()
		tk.MustExec("set tidb_opt_enable_hash_join = off")
		check()
		tk.MustQuery("show warnings").Check(testkit.Rows())
		tk.MustQuery("explain format = 'plan_tree' select n1.a from n1 join n2 on n1.a <=> n2.a").Check(testkit.Rows(
			"HashJoin root  inner join, equal:[nulleq(test.n1.a, test.n2.a)]",
			"├─TableReader(Build) root  data:TableFullScan",
			"│ └─TableFullScan cop[tikv] table:n2 keep order:false, stats:pseudo",
			"└─TableReader(Probe) root  data:TableFullScan",
			"  └─TableFullScan cop[tikv] table:n1 keep order:false, stats:pseudo"))
		// Joins that merge join can run still avoid the hash join.
		tk.MustQuery("explain format = 'plan_tree' select n1.a from n1 join n2 on n1.a = n2.a").CheckNotContain("HashJoin")
		tk.MustQuery("explain format = 'plan_tree' select n1.a from n1 join n2 on n1.a > n2.a").CheckNotContain("HashJoin")
		tk.MustExec("set tidb_opt_enable_hash_join = on")

		tk.MustQuery("select /*+ no_hash_join(n1, n2) */ n1.a, n2.b from n1 join n2 on n1.a <=> n2.a").Sort().Check(testkit.Rows("1 1", "<nil> 3"))
		tk.MustQuery("show warnings").Check(testkit.Rows(
			"Warning 1815 The NO_HASH_JOIN hint does not apply to a join that merge join cannot execute"))
		tk.MustQuery("select /*+ no_hash_join(n1, n2) */ n1.a from n1 join n2 on n1.a = n2.a").Check(testkit.Rows("1"))
		tk.MustQuery("show warnings").Check(testkit.Rows())
		// A join that merge join can run does not get the hash join back when the
		// hints remove both.
		tk.MustContainErrMsg("select /*+ no_hash_join(n1, n2), no_merge_join(n1, n2) */ n1.a from n1 join n2 on n1.a = n2.a",
			"Can't find a proper physical plan for this query")

		// Only the hash join runs a full outer join, with any join key.
		tk.MustExec("set tidb_enable_full_outer_join = on")
		checkFull := func() {
			tk.MustQuery("select n1.a, n2.a from n1 full outer join n2 on n1.a <=> n2.a").Sort().Check(
				testkit.Rows("1 1", "2 <nil>", "<nil> 4", "<nil> <nil>"))
			tk.MustQuery("select n1.a, n2.a from n1 full outer join n2 on n1.a = n2.a").Sort().Check(
				testkit.Rows("1 1", "2 <nil>", "<nil> 4", "<nil> <nil>", "<nil> <nil>"))
		}
		checkFull()
		tk.MustExec("set tidb_opt_enable_hash_join = off")
		checkFull()
		tk.MustQuery("show warnings").Check(testkit.Rows())
		tk.MustExec("set tidb_opt_enable_hash_join = on")
		tk.MustQuery("select /*+ no_hash_join(n1, n2) */ n1.a, n2.a from n1 full outer join n2 on n1.a <=> n2.a").Sort().Check(
			testkit.Rows("1 1", "2 <nil>", "<nil> 4", "<nil> <nil>"))
		tk.MustQuery("show warnings").Check(testkit.Rows(
			"Warning 1815 The NO_HASH_JOIN hint does not apply to a join that merge join cannot execute"))
		tk.MustExec("set tidb_enable_full_outer_join = default")
	})
}

func TestJoinSimplifyCondition(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test;")
		tk.MustExec(`CREATE TABLE t1 (a int(11) DEFAULT NULL,b int(11) DEFAULT NULL,c int(11) DEFAULT NULL,KEY idx_a (a));`)
		tk.MustExec(`CREATE TABLE t2 (a int(11) DEFAULT NULL,b int(11) DEFAULT NULL,c int(11) DEFAULT NULL,KEY idx_a (a));`)
		tk.MustQuery(`explain format = 'plan_tree' select * from t1,t2 where t1.a=t2.a and t1.b = 1 or 1=2;`).
			Check(testkit.Rows(
				"IndexHashJoin root  inner join, inner:IndexLookUp, outer key:test.t1.a, inner key:test.t2.a, equal cond:eq(test.t1.a, test.t2.a)",
				"├─TableReader(Build) root  data:Selection",
				"│ └─Selection cop[tikv]  eq(test.t1.b, 1), not(isnull(test.t1.a))",
				"│   └─TableFullScan cop[tikv] table:t1 keep order:false, stats:pseudo",
				"└─IndexLookUp(Probe) root  ",
				"  ├─Selection(Build) cop[tikv]  not(isnull(test.t2.a))",
				"  │ └─IndexRangeScan cop[tikv] table:t2, index:idx_a(a) range: decided by [eq(test.t2.a, test.t1.a)], keep order:false, stats:pseudo",
				"  └─TableRowIDScan(Probe) cop[tikv] table:t2 keep order:false, stats:pseudo"))

		const largeInListThreshold = 10000
		const largeInListLength = largeInListThreshold + 1
		var inListBuilder strings.Builder
		for i := 1; i <= largeInListLength; i++ {
			if i > 1 {
				inListBuilder.WriteByte(',')
			}
			inListBuilder.WriteString(strconv.Itoa(i))
		}

		rows := tk.MustQuery("explain format = 'plan_tree' select /*+ INL_HASH_JOIN(t1, t2) */ * from t1 join t2 on t1.a = t2.a " +
			"where t2.b = 1 or t2.c in (" + inListBuilder.String() + ")").Rows()
		require.NotEmpty(t, rows)

		// The join hint should keep this query on IndexJoin family, and the large IN-list
		// predicate should stay at root instead of cop[tikv] on the probe side.
		plan := fmt.Sprint(rows)
		require.True(t,
			strings.Contains(plan, "IndexJoin") || strings.Contains(plan, "IndexHashJoin") || strings.Contains(plan, "IndexMergeJoin"),
			"expected index join family plan under INL_HASH_JOIN hint")
		require.Contains(t, plan, "Selection(Probe) root")
		require.Contains(t, plan, "or(eq(test.t2.b, 1), in(test.t2.c")
		require.NotContains(t, plan, "Selection(Probe) cop[tikv]  or(eq(test.t2.b, 1), in(test.t2.c")
	})
}

func TestKeepingJoinKeys(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec(`create table t1 (a int, b int, c int)`)
		tk.MustExec(`create table t2 (a int, b int, c int)`)
		tk.MustExec(`set @@tidb_opt_always_keep_join_key=true`)

		// join keys are kept
		tk.MustQuery(`explain format='plan_tree' select 1 from t1 left join t2 on t1.a=t2.a where t1.a=1`).Check(testkit.Rows(
			`Projection root  1->Column`,
			`└─HashJoin root  left outer join, left side:TableReader, equal:[eq(test.t1.a, test.t2.a)]`,
			`  ├─TableReader(Build) root  data:Selection`,
			`  │ └─Selection cop[tikv]  eq(test.t2.a, 1)`,
			`  │   └─TableFullScan cop[tikv] table:t2 keep order:false, stats:pseudo`,
			`  └─TableReader(Probe) root  data:Selection`,
			`    └─Selection cop[tikv]  eq(test.t1.a, 1)`,
			`      └─TableFullScan cop[tikv] table:t1 keep order:false, stats:pseudo`))
		tk.MustQuery(`explain format='plan_tree' select 1 from t1 left join t2 on t1.a=t2.a where t2.a=1`).Check(testkit.Rows(
			`Projection root  1->Column`,
			`└─HashJoin root  inner join, equal:[eq(test.t1.a, test.t2.a)]`,
			`  ├─TableReader(Build) root  data:Selection`,
			`  │ └─Selection cop[tikv]  eq(test.t2.a, 1)`,
			`  │   └─TableFullScan cop[tikv] table:t2 keep order:false, stats:pseudo`,
			`  └─TableReader(Probe) root  data:Selection`,
			`    └─Selection cop[tikv]  eq(test.t1.a, 1)`,
			`      └─TableFullScan cop[tikv] table:t1 keep order:false, stats:pseudo`))
		tk.MustQuery(`explain format='plan_tree' select 1 from t1, t2 where t1.a=1 and t1.a=t2.a`).Check(testkit.Rows(
			`Projection root  1->Column`,
			`└─HashJoin root  inner join, equal:[eq(test.t1.a, test.t2.a)]`,
			`  ├─TableReader(Build) root  data:Selection`,
			`  │ └─Selection cop[tikv]  eq(test.t2.a, 1)`,
			`  │   └─TableFullScan cop[tikv] table:t2 keep order:false, stats:pseudo`,
			`  └─TableReader(Probe) root  data:Selection`,
			`    └─Selection cop[tikv]  eq(test.t1.a, 1)`,
			`      └─TableFullScan cop[tikv] table:t1 keep order:false, stats:pseudo`))
	})
}

func TestJoinRegression(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec(`CREATE TABLE t0(c0 BLOB);`)
		tk.MustExec(`CREATE definer='root'@'localhost' VIEW v0(c0) AS SELECT NULL FROM t0 GROUP BY NULL;`)
		tk.MustExec(`SELECT t0.c0 FROM t0 NATURAL JOIN v0 WHERE v0.c0 LIKE v0.c0;`) // no error
		tk.MustQuery(`explain format = 'plan_tree' SELECT /* issue:46556 */ t0.c0 FROM t0 NATURAL JOIN v0 WHERE v0.c0 LIKE v0.c0`).Check(
			testkit.Rows(`HashJoin root  inner join, equal:[eq(Column, test.t0.c0)]`,
				`├─Projection(Build) root  <nil>->Column`,
				`│ └─TableDual root  rows:0`,
				`└─TableReader(Probe) root  data:Selection`,
				`  └─Selection cop[tikv]  not(isnull(test.t0.c0))`,
				`    └─TableFullScan cop[tikv] table:t0 keep order:false, stats:pseudo`))

		tk.MustExec(`drop table if exists issue65325_t0, issue65325_t1`)
		tk.MustExec(`create table issue65325_t0(c0 bool)`)
		tk.MustExec(`create table issue65325_t1(c0 double)`)
		tk.MustQuery(`SELECT /* issue:65325 */ issue65325_t1.c0, issue65325_t1.c0 FROM issue65325_t0 NATURAL JOIN issue65325_t1 ORDER BY CASE DEFAULT(issue65325_t1.c0) WHEN issue65325_t1.c0 THEN 397344251 ELSE issue65325_t0.c0 END`).Check(testkit.Rows())

		tk.MustExec(`drop table if exists issue67731_t1, issue67731_t2`)
		tk.MustExec(`create table issue67731_t1(a varchar(20))`)
		tk.MustExec(`create table issue67731_t2(a bigint)`)
		tk.MustExec(`insert into issue67731_t1 values('9007199254740993')`)
		tk.MustExec(`insert into issue67731_t2 values(9007199254740992)`)
		tk.MustQuery(`select /* issue:67731 */ '9007199254740993' = 9007199254740992`).Check(testkit.Rows("1"))
		tk.MustQuery(`select /* issue:67731 */ issue67731_t1.a, issue67731_t2.a from issue67731_t1 join issue67731_t2 on issue67731_t1.a = issue67731_t2.a`).Check(testkit.Rows("9007199254740993 9007199254740992"))

		tk.MustExec(`create table t1 (a int)`)
		tk.MustExec(`create table t2 (a int, b int, c int, d int, key ab(a, b), key abcd(a, b, c, d))`)
		tk.MustUseIndex(`select /* issue:63949 */ /*+ tidb_inlj(t2) */ t2.a from t1, t2 where t1.a=t2.a and t2.b=1 and t2.d=1`, "abcd")

		tk.MustExec(`
CREATE TABLE B (
  ROW_NO bigint NOT NULL AUTO_INCREMENT,
  RCRD_NO varchar(20) NOT NULL,
  FILE_NO varchar(20) DEFAULT NULL,
  BSTPRTFL_NO varchar(20) DEFAULT NULL,
  MDL_DT date DEFAULT NULL,
  TS varchar(19) DEFAULT NULL,
  LD varchar(19) DEFAULT NULL,
  MDL_NO varchar(50) DEFAULT NULL,
  TXN_NO varchar(90) DEFAULT NULL,
  SCR_NO varchar(20) DEFAULT NULL,
  DAM decimal(25, 8) DEFAULT NULL,
  DT date DEFAULT NULL,
  PRIMARY KEY (ROW_NO),
  KEY IDX1_ETF_FLR_PRCHRDMP_TXN_DTL (BSTPRTFL_NO, DT, MDL_DT, TS, LD),
  KEY IDX2_ETF_FLR_PRCHRDMP_TXN_DTL (BSTPRTFL_NO, MDL_DT, SCR_NO, TXN_NO),
  KEY IDX1_ETF_FLR_PRCHRDMP_TXNDTL (FILE_NO, BSTPRTFL_NO),
  KEY IDX_ETF_FLR_PRCHRDMP_TXN_FIX (MDL_NO, BSTPRTFL_NO, MDL_DT),
  UNIQUE UI_ETF_FLR_PRCHRDMP_TXN_DTLTB (RCRD_NO),
  KEY IDX3_ETF_FLR_PRCHRDMP_TXN_DTL (DT)
) ENGINE = InnoDB CHARSET = utf8mb4 COLLATE utf8mb4_bin AUTO_INCREMENT = 2085290754;`)
		tk.MustExec(`
CREATE TABLE A (
  ROW_NO bigint NOT NULL AUTO_INCREMENT,
  TEMP_NO varchar(20) NOT NULL,
  VCHR_TPCD varchar(19) DEFAULT NULL,
  LD varchar(19) DEFAULT NULL,
  BSTPRTFL_NO varchar(20) DEFAULT NULL,
  DAM decimal(25, 8) DEFAULT NULL,
  DT date DEFAULT NULL,
  CASH_RPLC_AMT decimal(19, 2) DEFAULT NULL,
  PCSG_BTNO_NO varchar(20) DEFAULT NULL,
  KEY INX_TEMP_NO (TEMP_NO),
  PRIMARY KEY (ROW_NO),
  KEY idx2_ETF_FNDTA_SALE_PA (PCSG_BTNO_NO, DT, VCHR_TPCD)
) ENGINE = InnoDB CHARSET = utf8mb4 COLLATE utf8mb4_bin AUTO_INCREMENT = 900006;`)
		r := tk.MustQuery(`
explain format = 'plan_tree' SELECT /* issue:61669 */ *
FROM A A
JOIN
    (SELECT CASH_RPLC_AMT,
         S.BSTPRTFL_NO
    FROM
        (SELECT BSTPRTFL_NO,
         SUM(CASE
            WHEN LD IN ('03') THEN
            DAM
            ELSE 0 END) AS CASH_RPLC_AMT
        FROM
            (SELECT B.LD,
         SUM(B.DAM) DAM,
         B.BSTPRTFL_NO
            FROM B B
            GROUP BY  B.LD, B.BSTPRTFL_NO) ff
            GROUP BY  BSTPRTFL_NO) S ) f
            ON A.BSTPRTFL_NO = f.BSTPRTFL_NO
    WHERE A.PCSG_BTNO_NO = 'MXUU2022123043502318'`)
		require.True(t, len(r.Rows()) > 0) // no error

		tk.MustExec(`create table t1_issue60076 (a int, b int, c int)`)
		tk.MustExec(`create table t2_issue60076 (a int, b int, c int)`)
		tk.MustExec(`create table t3_issue60076 (a int, b int, c int)`)
		tk.MustExec(`create table t4_issue60076 (a int, b int, c int)`)
		tk.MustExec(`set @@tidb_opt_always_keep_join_key=true`)

		tk.MustQuery(`explain format='plan_tree' select /* issue:60076 */ /*+ leading(t1_issue60076, t4_issue60076) */ * from t1_issue60076 join t2_issue60076 on
             t1_issue60076.a=t2_issue60076.a join t3_issue60076 on t1_issue60076.a=t3_issue60076.a join t4_issue60076 on t1_issue60076.a=t4_issue60076.a`).Check(testkit.Rows(
			`Projection root  test.t1_issue60076.a, test.t1_issue60076.b, test.t1_issue60076.c, test.t2_issue60076.a, test.t2_issue60076.b, test.t2_issue60076.c, test.t3_issue60076.a, test.t3_issue60076.b, test.t3_issue60076.c, test.t4_issue60076.a, test.t4_issue60076.b, test.t4_issue60076.c`,
			`└─HashJoin root  inner join, equal:[eq(test.t1_issue60076.a, test.t3_issue60076.a)]`,
			`  ├─TableReader(Build) root  data:Selection`,
			`  │ └─Selection cop[tikv]  not(isnull(test.t3_issue60076.a))`,
			`  │   └─TableFullScan cop[tikv] table:t3_issue60076 keep order:false, stats:pseudo`,
			`  └─HashJoin(Probe) root  inner join, equal:[eq(test.t1_issue60076.a, test.t2_issue60076.a)]`,
			`    ├─TableReader(Build) root  data:Selection`,
			`    │ └─Selection cop[tikv]  not(isnull(test.t2_issue60076.a))`,
			`    │   └─TableFullScan cop[tikv] table:t2_issue60076 keep order:false, stats:pseudo`,
			`    └─HashJoin(Probe) root  inner join, equal:[eq(test.t1_issue60076.a, test.t4_issue60076.a)]`,
			`      ├─TableReader(Build) root  data:Selection`,
			`      │ └─Selection cop[tikv]  not(isnull(test.t4_issue60076.a))`,
			`      │   └─TableFullScan cop[tikv] table:t4_issue60076 keep order:false, stats:pseudo`,
			`      └─TableReader(Probe) root  data:Selection`,
			`        └─Selection cop[tikv]  not(isnull(test.t1_issue60076.a))`,
			`          └─TableFullScan cop[tikv] table:t1_issue60076 keep order:false, stats:pseudo`))
		tk.MustQuery(`show warnings`).Check(testkit.Rows())

		tk.MustQuery(`explain format='plan_tree' select /* issue:63314 */ /*+ leading(t1_issue60076, t3_issue60076) */ 1 from
			t1_issue60076 left join t2_issue60076 on t1_issue60076.a=t2_issue60076.a join t3_issue60076 on t1_issue60076.b=t3_issue60076.b where t1_issue60076.a=1`).Check(testkit.Rows(
			`Projection root  1->Column`,
			`└─HashJoin root  left outer join, left side:HashJoin, equal:[eq(test.t1_issue60076.a, test.t2_issue60076.a)]`,
			`  ├─TableReader(Build) root  data:Selection`,
			`  │ └─Selection cop[tikv]  eq(test.t2_issue60076.a, 1)`,
			`  │   └─TableFullScan cop[tikv] table:t2_issue60076 keep order:false, stats:pseudo`,
			`  └─HashJoin(Probe) root  inner join, equal:[eq(test.t1_issue60076.b, test.t3_issue60076.b)]`,
			`    ├─TableReader(Build) root  data:Selection`,
			`    │ └─Selection cop[tikv]  eq(test.t1_issue60076.a, 1), not(isnull(test.t1_issue60076.b))`,
			`    │   └─TableFullScan cop[tikv] table:t1_issue60076 keep order:false, stats:pseudo`,
			`    └─TableReader(Probe) root  data:Selection`,
			`      └─Selection cop[tikv]  not(isnull(test.t3_issue60076.b))`,
			`        └─TableFullScan cop[tikv] table:t3_issue60076 keep order:false, stats:pseudo`))
		tk.MustQuery(`show warnings`).Check(testkit.Rows())

		tk.MustExec(`create table t_int_issue67366 (id int primary key auto_increment, val varchar(100))`)
		tk.MustExec(`create table t_varchar_issue67366 (id varchar(20) primary key, info text)`)
		tk.MustQuery(`explain format='plan_tree' select /* issue:67366 */ count(*) from t_int_issue67366 join t_varchar_issue67366 on t_int_issue67366.id = t_varchar_issue67366.id`).CheckContain("cast(test.t_varchar_issue67366.id, bigint(20) BINARY)")
		tk.MustQuery(`show warnings`).Check(testkit.Rows(
			`Warning 1105 Implicit type or collation conversion on join keys (test.t_int_issue67366.id = test.t_varchar_issue67366.id) may make indexes unusable`,
		))

		tk.MustExec(`drop table if exists issue66859_t0, issue66859_t1, issue66859_t2`)
		tk.MustExec(`create table issue66859_t0(c0 int)`)
		tk.MustExec(`create table issue66859_t1 like issue66859_t0`)
		tk.MustExec(`create index i0 on issue66859_t1((5))`)
		tk.MustExec(`insert into issue66859_t0(c0) values(-1)`)
		tk.MustQuery(`select /* issue:66859 */ issue66859_t0.c0 as ref0, issue66859_t1.c0 as ref2
			from issue66859_t0 left join issue66859_t1 on issue66859_t0.c0 = issue66859_t1.c0
			where 5 >= issue66859_t0.c0`).Check(testkit.Rows("-1 <nil>"))
	})
}

func TestIndexJoinInnerRowCountUsesUsableJoinKeys(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t1 (k1 int not null, k2 int not null)")
	tk.MustExec(`create table t2 (
		k1 int not null,
		id int not null,
		k2 int not null,
		pad varchar(100),
		primary key (k1, id) clustered,
		key idx_k1_k2 (k1, k2))`)
	tk.MustExec("insert into t1 values (1, 1), (2, 1)")
	// For each k1 value, 1000 rows share the same primary-key prefix; only one row matches each k2.
	for _, k1 := range []int{1, 2} {
		var sb strings.Builder
		sb.WriteString("insert into t2 values ")
		for n := 1; n <= 1000; n++ {
			if n > 1 {
				sb.WriteString(",")
			}
			fmt.Fprintf(&sb, "(%d, %d, %d, repeat('x', 50))", k1, n, n)
		}
		tk.MustExec(sb.String())
	}
	tk.MustExec("analyze table t1, t2")
	// Issue 69974: the clustered PK can only use the k1 join key, so each probe scans ~1000 rows,
	// while idx_k1_k2 covers both join keys and reads a single row per probe. The PK path used to
	// be costed with the post-join cardinality (~1 row per probe) and win.
	query := `select /*+ inl_hash_join(i) */ o.k1, i.pad from t1 o join t2 i on i.k1 = o.k1 and i.k2 = o.k2`
	tk.MustQuery("explain format='plan_tree' " + query).CheckContain("idx_k1_k2")
	// Disabling the fix restores the old estimation and the PK range-scan probe.
	tk.MustExec("set tidb_opt_fix_control = '44855:OFF'")
	tk.MustQuery("explain format='plan_tree' " + query).CheckNotContain("idx_k1_k2")
	tk.MustExec("set tidb_opt_fix_control = ''")
}

func TestIssue70757IndexJoinInnerIndexSelection(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create table t_outer (
		id int not null,
		c varchar(36) not null,
		primary key (id),
		key idx_c (c))`)
	tk.MustExec(`create table t_inner (
		id int not null auto_increment,
		k int not null,
		c varchar(36) not null,
		primary key (id),
		key idx_k (k),
		key idx_c (c))`)

	const (
		rowsPerC = 101
		cNDV     = 3
	)
	outerValues := make([]string, 0, rowsPerC)
	for id := 1; id <= rowsPerC; id++ {
		outerValues = append(outerValues, fmt.Sprintf("(%d, 'cust-1')", id))
	}
	tk.MustExec("insert into t_outer (id, c) values " + strings.Join(outerValues, ","))

	innerValues := make([]string, 0, rowsPerC*cNDV)
	for k := 1; k <= rowsPerC*cNDV; k++ {
		innerValues = append(innerValues, fmt.Sprintf("(%d, 'cust-%d')", k, (k-1)/rowsPerC+1))
	}
	tk.MustExec("insert into t_inner (k, c) values " + strings.Join(innerValues, ","))
	tk.MustExec("analyze table t_outer, t_inner")

	// This is a scaled-down form of issue 70757: idx_k has higher NDV, while idx_c
	// gets a much smaller CountAfterAccess from the propagated c='cust-1' predicate.
	// Lower the Fix45132 threshold so the small data set triggers the same comparison.
	// tk.MustExec("set tidb_opt_fix_control = '45132:2'")
	query := `select /*+ inl_join(i) */ * from t_outer o join t_inner i on i.k = o.id and i.c = o.c where o.c = 'cust-1'`
	plan := tk.MustQuery("explain format='plan_tree' " + query)
	plan.CheckContain("outer key:test.t_outer.id, inner key:test.t_inner.k")
	plan.CheckContain("table:i, index:idx_k(k)")
	plan.CheckNotContain("table:i, index:idx_c(c)")
}

func TestMergeJoinCollationMismatchOrder(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table l (k blob)")
	tk.MustExec("create table r (k text character set utf8mb4 collate utf8mb4_bin)")
	tk.MustExec("insert into l values ('b'), ('a'), ('b')")
	tk.MustExec("insert into r values ('a'), ('b')")

	// Issue #75791: MergeJoin clears its join keys on collation mismatch, so it must
	// not claim to satisfy a required sort order for StreamAgg or ORDER BY.
	t.Run("left join stream agg and order by", func(t *testing.T) {
		q1 := `select /*+ MERGE_JOIN(r) STREAM_AGG() */ hex(l.k), count(*) from l left join r on l.k = r.k group by l.k`
		tk.MustQuery(q1).Sort().Check(testkit.Rows("61 1", "62 2"))
		tk.MustQuery(`select /*+ MERGE_JOIN(r) STREAM_AGG() */ hex(l.k), count(*) from l left join r on l.k = r.k group by l.k having count(*) = 2`).
			Check(testkit.Rows("62 2"))
		plan1 := tk.MustQuery("explain format='plan_tree' " + q1)
		plan1.CheckContain("StreamAgg")
		plan1.CheckContain("Sort")
		plan1.CheckContain("MergeJoin")

		q2 := `select /*+ MERGE_JOIN(r) HASH_AGG() */ hex(l.k), count(*) from l left join r on l.k = r.k group by l.k`
		tk.MustQuery(q2).Sort().Check(testkit.Rows("61 1", "62 2"))

		q3 := `select /*+ MERGE_JOIN(r) */ hex(l.k), hex(r.k) from l left join r on l.k = r.k order by l.k`
		tk.MustQuery(q3).Check(testkit.Rows("61 61", "62 62", "62 62"))
		plan3 := tk.MustQuery("explain format='plan_tree' " + q3)
		plan3.CheckContain("Sort")
		plan3.CheckContain("MergeJoin")

		q3Desc := `select /*+ MERGE_JOIN(r) */ hex(l.k), hex(r.k) from l left join r on l.k = r.k order by l.k desc`
		tk.MustQuery(q3Desc).Check(testkit.Rows("62 62", "62 62", "61 61"))
	})

	// When no sort order is required, enforced MergeJoin with empty join keys still
	// succeeds without an unnecessary Sort (preserving issue #15770 / PR #15841).
	t.Run("no required order keeps empty-key merge join", func(t *testing.T) {
		q := `select /*+ MERGE_JOIN(r) */ hex(l.k), hex(r.k) from l left join r on l.k = r.k`
		tk.MustQuery(q).Sort().Check(testkit.Rows("61 61", "62 62", "62 62"))
		plan := tk.MustQuery("explain format='plan_tree' " + q)
		plan.CheckContain("MergeJoin")
		plan.CheckNotContain("Sort")
	})

	// Composite join keys where only one key has a collation mismatch also clear all
	// join keys, so ordering on the non-string key still requires a Sort.
	t.Run("composite join keys with partial collation mismatch", func(t *testing.T) {
		tk.MustExec("create table lc (id int, k blob)")
		tk.MustExec("create table rc (id int, k text character set utf8mb4 collate utf8mb4_bin)")
		tk.MustExec("insert into lc values (2, 'b'), (1, 'a'), (2, 'b')")
		tk.MustExec("insert into rc values (1, 'a'), (2, 'b')")

		q := `select /*+ MERGE_JOIN(rc) */ lc.id, hex(lc.k) from lc left join rc on lc.id = rc.id and lc.k = rc.k order by lc.id`
		tk.MustQuery(q).Check(testkit.Rows("1 61", "2 62", "2 62"))
		plan := tk.MustQuery("explain format='plan_tree' " + q)
		plan.CheckContain("Sort")
		plan.CheckContain("MergeJoin")
	})

	// Also verify when hash join is disabled via session variable (no MERGE_JOIN hint).
	t.Run("hash join disabled without merge join hint", func(t *testing.T) {
		tk.MustExec("set @@tidb_opt_enable_hash_join = 0")
		defer tk.MustExec("set @@tidb_opt_enable_hash_join = 1")

		tk.MustQuery(`select /*+ STREAM_AGG() */ hex(l.k), count(*) from l left join r on l.k = r.k group by l.k`).
			Sort().Check(testkit.Rows("61 1", "62 2"))
		tk.MustQuery(`select hex(l.k), hex(r.k) from l left join r on l.k = r.k order by l.k`).
			Check(testkit.Rows("61 61", "62 62", "62 62"))
	})

	// Also verify inner join and right join with mismatched string collations.
	t.Run("inner and right join with mismatched collations", func(t *testing.T) {
		tk.MustExec("create table s1 (k varchar(10) character set utf8mb4 collate utf8mb4_general_ci)")
		tk.MustExec("create table s2 (k varchar(10) character set utf8mb4 collate utf8mb4_bin)")
		tk.MustExec("insert into s1 values ('b'), ('a'), ('b')")
		tk.MustExec("insert into s2 values ('b'), ('a')")

		tk.MustQuery(`select /*+ MERGE_JOIN(s2) */ s1.k, s2.k from s1 join s2 on s1.k = s2.k order by s1.k`).
			Check(testkit.Rows("a a", "b b", "b b"))
		tk.MustQuery(`select /*+ MERGE_JOIN(s1) */ s2.k, count(*) from s1 right join s2 on s1.k = s2.k group by s2.k`).
			Sort().Check(testkit.Rows("a 1", "b 2"))
		tk.MustQuery(`select /*+ MERGE_JOIN(s1) */ s2.k, s1.k from s1 right join s2 on s1.k = s2.k order by s2.k`).
			Check(testkit.Rows("a a", "b b", "b b"))
	})
}
