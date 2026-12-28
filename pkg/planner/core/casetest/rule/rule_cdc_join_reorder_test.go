// Copyright 2026 PingCAP, Inc.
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

package rule

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/planner"
	"github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testdata"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/sqlkiller"
	"github.com/stretchr/testify/require"
)

func prepareOrderAwareJoinReorderTables(tk *testkit.TestKit) {
	tk.MustExec("use test")
	tk.MustExec("set @@tidb_opt_enable_alternative_logical_plans = 0")
	tk.MustExec("drop table if exists t6, t7, t8, t9")
	tk.MustExec("create table t6(id int not null, category varchar(20), payload int, key idx_id(id), key idx_category_id_payload(category, id, payload))")
	tk.MustExec("create table t7(id int not null, payload int, key idx_id(id))")
	tk.MustExec("create table t8(id int not null, payload int, key idx_id(id), key idx_payload_id(payload, id))")
	tk.MustExec("create table t9(id int not null, payload int, key idx_id(id), key idx_payload_id(payload, id))")

	t6Rows := make([]string, 0, 8000)
	t7Rows := make([]string, 0, 6000)
	t8Rows := make([]string, 0, 7000)
	t9Rows := make([]string, 0, 9000)
	for i := 1; i <= 8000; i++ {
		category := "cold"
		if i <= 2000 {
			category = "hot"
		}
		t6Rows = append(t6Rows, fmt.Sprintf("(%d,'%s',%d)", i, category, i*10))
	}
	for i := 1; i <= 6000; i++ {
		t7Rows = append(t7Rows, fmt.Sprintf("(%d,%d)", i, i*100))
	}
	for i := 1; i <= 7000; i++ {
		payload := 0
		if i <= 100 {
			payload = 1
		}
		t8Rows = append(t8Rows, fmt.Sprintf("(%d,%d)", i, payload))
	}
	for i := 1; i <= 9000; i++ {
		payload := 0
		if i <= 130 {
			payload = 1
		}
		t9Rows = append(t9Rows, fmt.Sprintf("(%d,%d)", i, payload))
	}
	tk.MustExec("insert into t6 values " + strings.Join(t6Rows, ","))
	tk.MustExec("insert into t7 values " + strings.Join(t7Rows, ","))
	tk.MustExec("insert into t8 values " + strings.Join(t8Rows, ","))
	tk.MustExec("insert into t9 values " + strings.Join(t9Rows, ","))
	tk.MustExec("analyze table t6 all columns")
	tk.MustExec("analyze table t7 all columns")
	tk.MustExec("analyze table t8 all columns")
	tk.MustExec("analyze table t9 all columns")
}

func prepareOrderAwareAlternativeRoundTables(tk *testkit.TestKit) {
	tk.MustExec("use test")
	tk.MustExec("drop table if exists oa_order_t1, oa_order_t2, oa_order_t3, oa_order_t4, obj, relationship")
	tk.MustExec("create table oa_order_t1(id int not null primary key, category varchar(20), created_at int, key idx_category_created(category, created_at, id))")
	tk.MustExec("create table oa_order_t2(id int not null primary key, t1_id int not null, key idx_t1_id(t1_id))")
	tk.MustExec("create table oa_order_t3(id int not null primary key, t2_id int not null, key idx_t2_id(t2_id))")
	tk.MustExec("create table oa_order_t4(id int not null primary key, t3_id int not null, payload int, key idx_payload_t3(payload, t3_id))")
	tk.MustExec("create table obj(id int not null, label varchar(32), workid varchar(32), type_id int, txt_val varchar(32), key idx_workid_label(workid, label), key idx_id(id), key idx_label(label))")
	tk.MustExec("create table relationship(obj_id int, ref_ojb_id int, key idx_obj_id(obj_id, ref_ojb_id), key idx_ref_obj_id(ref_ojb_id, obj_id))")

	oaOrderT1Rows := make([]string, 0, 5000)
	oaOrderT2Rows := make([]string, 0, 5000)
	oaOrderT3Rows := make([]string, 0, 5000)
	oaOrderT4Rows := make([]string, 0, 5000)
	for i := 1; i <= 5000; i++ {
		oaOrderT1Rows = append(oaOrderT1Rows, fmt.Sprintf("(%d,'hot',%d)", i, i))
		oaOrderT2Rows = append(oaOrderT2Rows, fmt.Sprintf("(%d,%d)", i, i))
		oaOrderT3Rows = append(oaOrderT3Rows, fmt.Sprintf("(%d,%d)", i, i))
		payload := 0
		if i%10 == 0 {
			payload = 1
		}
		oaOrderT4Rows = append(oaOrderT4Rows, fmt.Sprintf("(%d,%d,%d)", i, i, payload))
	}
	tk.MustExec("insert into oa_order_t1 values " + strings.Join(oaOrderT1Rows, ","))
	tk.MustExec("insert into oa_order_t2 values " + strings.Join(oaOrderT2Rows, ","))
	tk.MustExec("insert into oa_order_t3 values " + strings.Join(oaOrderT3Rows, ","))
	tk.MustExec("insert into oa_order_t4 values " + strings.Join(oaOrderT4Rows, ","))
	// insert rows to obj and relationship.
	tk.MustExec("SET SESSION cte_max_recursion_depth = 10000;")
	tk.MustExec("INSERT INTO obj (id, label, workid, type_id, txt_val) " +
		"SELECT n, CONCAT('label_', LPAD(CAST(FLOOR(RAND()*100000) AS CHAR), 5, '0'))," +
		"CONCAT('w', LPAD(CAST(1 + FLOOR(RAND()*50) AS CHAR), 3, '0'))," +
		"1 + FLOOR(RAND()*3)," +
		"CONCAT('txt_', SUBSTRING(MD5(RAND()), 1, 12)) FROM ( WITH RECURSIVE seq(n) AS ( SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 10000)" +
		" SELECT n FROM seq ) s;")

	tk.MustExec("INSERT INTO relationship (obj_id, ref_ojb_id) SELECT  obj_id,  CASE  WHEN obj_id = ref_ojb_id THEN IF(obj_id = 1000, 9999, obj_id + 1)" +
		"   ELSE ref_ojb_id  END FROM (   WITH RECURSIVE seq(n) AS (    SELECT 1    UNION ALL    SELECT n + 1 FROM seq WHERE n < 1000 )  " +
		" SELECT    1 + FLOOR(RAND()*1000) AS obj_id,    1 + FLOOR(RAND()*1000) AS ref_ojb_id  FROM seq) r;")
	tk.MustExec("analyze table oa_order_t1 all columns")
	tk.MustExec("analyze table oa_order_t2 all columns")
	tk.MustExec("analyze table oa_order_t3 all columns")
	tk.MustExec("analyze table oa_order_t4 all columns")
	tk.MustExec("analyze table obj all columns")
	tk.MustExec("analyze table relationship all columns")
}

func TestCDCJoinReorder(tt *testing.T) {
	testkit.RunTestUnderCascades(tt, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t1, t2, t3, t4, t5")
		tk.MustExec("CREATE TABLE t1 (a INT, b INT)")
		tk.MustExec("CREATE TABLE t2 (a INT, b INT)")
		tk.MustExec("CREATE TABLE t3 (a INT, b INT)")
		tk.MustExec("CREATE TABLE t4 (a INT, b INT)")
		tk.MustExec("CREATE TABLE t5 (a INT, b INT)")

		tk.MustExec("INSERT INTO t1 VALUES (1, 10), (2, 20), (3, 30)")
		tk.MustExec("INSERT INTO t2 VALUES (1, 100), (2, 200), (4, 400)")
		tk.MustExec("INSERT INTO t3 VALUES (1, 1000), (3, 3000), (5, 5000)")
		tk.MustExec("INSERT INTO t4 VALUES (1, 10000), (4, 40000), (6, 60000)")
		tk.MustExec("INSERT INTO t5 VALUES (2, 20000), (5, 50000), (7, 70000)")

		tk.MustExec("analyze table t1 all columns;")
		tk.MustExec("analyze table t2 all columns;")
		tk.MustExec("analyze table t3 all columns;")
		tk.MustExec("analyze table t4 all columns;")
		tk.MustExec("analyze table t5 all columns;")

		var input []string
		var output []struct {
			SQL    string
			Plan   []string
			Result []string
		}
		suite := GetCDCJoinReorderSuiteData()
		suite.LoadTestCases(t, &input, &output, cascades, caller)

		// Phase 1: Collect expected results using the old join reorder algorithm
		// (CD-C is NOT enabled yet). These serve as the ground-truth baseline.
		expectedResults := make([][]string, len(input))
		for i, sql := range input {
			expectedResults[i] = testdata.ConvertRowsToStrings(tk.MustQuery(sql).Rows())
		}

		// Phase 2: Enable CD-C algorithm, then verify both the plan and the
		// result correctness for every case.
		for i, sql := range input {
			testdata.OnRecord(func() {
				output[i].SQL = sql
				output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery("EXPLAIN FORMAT='plan_tree' " + sql).Rows())
				output[i].Result = testdata.ConvertRowsToStrings(tk.MustQuery(sql).Rows())
			})
			tk.MustQuery("EXPLAIN FORMAT='plan_tree' " + sql).Check(testkit.Rows(output[i].Plan...))

			// Run with CD-C and cross-validate against the old algorithm baseline.
			cdcResult := testdata.ConvertRowsToStrings(tk.MustQuery(sql).Rows())
			require.Equalf(t, expectedResults[i], cdcResult,
				"CD-C result differs from old algorithm for case[%d]: %s", i, sql)
		}
	})
}

func TestJoinReorderPushSelection(tt *testing.T) {
	testkit.RunTestUnderCascades(tt, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t1, t2, t3, t4, t5")
		tk.MustExec("create table t1(id int not null primary key, name varchar(100))")
		tk.MustExec("create table t2(id int not null primary key, name varchar(100))")
		tk.MustExec("create table t3(id int not null primary key, name varchar(100))")
		tk.MustExec("create table t4(id int not null primary key, name varchar(100))")
		tk.MustExec("create table t5(id int not null primary key, name varchar(100))")
		tk.MustExec("set @@tidb_opt_join_reorder_through_sel = 1")

		tk.MustExec("insert into t1 values (1,'a'),(2,'b'),(3,'c')")
		tk.MustExec("insert into t2 values (1,'a'),(2,'b'),(4,'d')")
		tk.MustExec("insert into t3 values (1,'a'),(3,'c'),(5,'e')")
		tk.MustExec("insert into t4 values (1,'a'),(4,'d'),(6,'f')")
		tk.MustExec("insert into t5 values (2,'b'),(5,'e'),(7,'g')")
		tk.MustExec("analyze table t1 all columns")
		tk.MustExec("analyze table t2 all columns")
		tk.MustExec("analyze table t3 all columns")
		tk.MustExec("analyze table t4 all columns")
		tk.MustExec("analyze table t5 all columns")

		var input []string
		var output []struct {
			SQL  string
			Plan []string
		}
		suite := GetCDCJoinReorderSuiteData()
		suite.LoadTestCasesByName("TestJoinReorderPushSelection", t, &input, &output, cascades, caller)

		planCaseIdx := 0
		for _, sql := range input {
			normalized := strings.ToLower(strings.TrimSpace(sql))
			if strings.HasPrefix(normalized, "set ") {
				tk.MustExec(sql)
				continue
			}

			plan := tk.MustQuery(sql)
			testdata.OnRecord(func() {
				if planCaseIdx >= len(output) {
					output = append(output, struct {
						SQL  string
						Plan []string
					}{})
				}
				output[planCaseIdx].SQL = sql
				output[planCaseIdx].Plan = testdata.ConvertRowsToStrings(plan.Rows())
			})

			require.Lessf(t, planCaseIdx, len(output),
				"missing expected output for plan case[%d], sql: %s", planCaseIdx, sql)
			require.Equalf(t, sql, output[planCaseIdx].SQL,
				"input/output SQL mismatch at plan case[%d]", planCaseIdx)
			plan.Check(testkit.Rows(output[planCaseIdx].Plan...))
			planCaseIdx++
		}
		require.Equalf(t, len(output), planCaseIdx,
			"unexpected output case count, output=%d, actual explain cases=%d", len(output), planCaseIdx)
	})
}

// TestDPJoinReorder verifies the DP join reorder algorithm produces correct results.
// It enables the advanced join reorder framework and sets the threshold high enough
// so that all test groups (≤5 tables) are handled by DP rather than greedy.
// Results are cross-validated against the greedy baseline to ensure correctness.
func TestDPJoinReorder(tt *testing.T) {
	testkit.RunTestUnderCascades(tt, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t1, t2, t3, t4, t5")
		tk.MustExec("CREATE TABLE t1 (a INT, b INT)")
		tk.MustExec("CREATE TABLE t2 (a INT, b INT)")
		tk.MustExec("CREATE TABLE t3 (a INT, b INT)")
		tk.MustExec("CREATE TABLE t4 (a INT, b INT)")
		tk.MustExec("CREATE TABLE t5 (a INT, b INT)")

		tk.MustExec("INSERT INTO t1 VALUES (1, 10), (2, 20), (3, 30)")
		tk.MustExec("INSERT INTO t2 VALUES (1, 100), (2, 200), (4, 400)")
		tk.MustExec("INSERT INTO t3 VALUES (1, 1000), (3, 3000), (5, 5000)")
		tk.MustExec("INSERT INTO t4 VALUES (1, 10000), (4, 40000), (6, 60000)")
		tk.MustExec("INSERT INTO t5 VALUES (2, 20000), (5, 50000), (7, 70000)")

		tk.MustExec("analyze table t1 all columns")
		tk.MustExec("analyze table t2 all columns")
		tk.MustExec("analyze table t3 all columns")
		tk.MustExec("analyze table t4 all columns")
		tk.MustExec("analyze table t5 all columns")
		var input []string
		var output []struct {
			SQL    string
			Plan   []string
			Result []string
		}
		suite := GetCDCJoinReorderSuiteData()
		suite.LoadTestCasesByName("TestDPJoinReorder", t, &input, &output, cascades, caller)

		// Phase 1: collect greedy baseline results (threshold=0, DP is not used).
		tk.MustExec("set @@tidb_opt_enable_advanced_join_reorder = 1")
		tk.MustExec("set @@tidb_opt_join_reorder_threshold = 0")
		greedyResults := make([][]string, len(input))
		for i, sql := range input {
			greedyResults[i] = testdata.ConvertRowsToStrings(tk.MustQuery(sql).Rows())
		}

		// Phase 2: enable DP (threshold=10 covers all test groups with ≤5 tables).
		tk.MustExec("set @@tidb_opt_join_reorder_threshold = 10")
		for i, sql := range input {
			testdata.OnRecord(func() {
				output[i].SQL = sql
				output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery("EXPLAIN FORMAT='plan_tree' " + sql).Rows())
				output[i].Result = testdata.ConvertRowsToStrings(tk.MustQuery(sql).Rows())
			})
			tk.MustQuery("EXPLAIN FORMAT='plan_tree' " + sql).Check(testkit.Rows(output[i].Plan...))

			dpResult := testdata.ConvertRowsToStrings(tk.MustQuery(sql).Rows())
			require.Equalf(t, greedyResults[i], dpResult,
				"DP result differs from greedy baseline for case[%d]: %s", i, sql)
		}
	})
}

func TestOrderAwareJoinReorderPushSelection(tt *testing.T) {
	testkit.RunTestUnderCascades(tt, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		prepareOrderAwareJoinReorderTables(tk)
		tk.MustExec("set @@tidb_opt_join_reorder_through_sel = 1")

		var input []string
		var output []struct {
			SQL  string
			Plan []string
		}
		suite := GetOrderAwareJoinReorderSuiteData()
		suite.LoadTestCasesByName("TestOrderAwareJoinReorderPushSelection", t, &input, &output, cascades, caller)

		for i, sql := range input {
			normalized := strings.ToLower(strings.TrimSpace(sql))
			if strings.HasPrefix(normalized, "set ") {
				testdata.OnRecord(func() {
					if i >= len(output) {
						output = append(output, struct {
							SQL  string
							Plan []string
						}{})
					}
					output[i].SQL = sql
					output[i].Plan = nil
				})
				require.Lessf(t, i, len(output), "missing expected output for case[%d], sql: %s", i, sql)
				require.Equalf(t, sql, output[i].SQL, "input/output SQL mismatch at case[%d]", i)
				tk.MustExec(sql)
				continue
			}

			testdata.OnRecord(func() {
				if i >= len(output) {
					output = append(output, struct {
						SQL  string
						Plan []string
					}{})
				}
				output[i].SQL = sql
				output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery(sql).Rows())
			})
			require.Lessf(t, i, len(output), "missing expected output for case[%d], sql: %s", i, sql)
			require.Equalf(t, sql, output[i].SQL, "input/output SQL mismatch at case[%d]", i)
			tk.MustQuery(sql).Check(testkit.Rows(output[i].Plan...))
			require.NotContains(t, strings.Join(testdata.ConvertRowsToStrings(tk.MustQuery("show warnings").Rows()), "\n"),
				"leading hint is inapplicable")
		}
	})
}

func TestOrderAwareJoinReorderAlternativeRound(tt *testing.T) {
	testkit.RunTestUnderCascades(tt, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		prepareOrderAwareAlternativeRoundTables(tk)

		var input []string
		var output []struct {
			SQL  string
			Plan []string
		}
		suite := GetOrderAwareJoinReorderSuiteData()
		suite.LoadTestCasesByName("TestOrderAwareJoinReorderAlternativeRound", t, &input, &output, cascades, caller)

		expectedExplainCnt := 0
		for _, sql := range input {
			normalized := strings.ToLower(strings.TrimSpace(sql))
			if !strings.HasPrefix(normalized, "set ") {
				expectedExplainCnt++
			}
		}
		for i, sql := range input {
			normalized := strings.ToLower(strings.TrimSpace(sql))
			if strings.HasPrefix(normalized, "set ") {
				testdata.OnRecord(func() {
					output[i].SQL = sql
					output[i].Plan = nil
				})
				require.Equalf(t, sql, output[i].SQL, "input/output SQL mismatch at case[%d]", i)
				tk.MustExec(sql)
				continue
			}

			plan := tk.MustQuery(sql)
			rows := testdata.ConvertRowsToStrings(plan.Rows())
			testdata.OnRecord(func() {
				output[i].SQL = sql
				output[i].Plan = rows
			})
		}
	})
}

// TestDPJoinReorderLeadingHint verifies that a leading hint produces a warning
// when the DP algorithm is active, since DP does not support leading hints.
func TestDPJoinReorderLeadingHint(tt *testing.T) {
	testkit.RunTestUnderCascades(tt, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t1, t2, t3")
		tk.MustExec("CREATE TABLE t1 (a INT, b INT)")
		tk.MustExec("CREATE TABLE t2 (a INT, b INT)")
		tk.MustExec("CREATE TABLE t3 (a INT, b INT)")
		tk.MustExec("set @@tidb_opt_enable_advanced_join_reorder = 1")
		tk.MustExec("set @@tidb_opt_join_reorder_threshold = 10")

		tk.MustQuery("SELECT /*+ LEADING(t2, t3) */ * FROM t1 JOIN t2 ON t1.a = t2.a JOIN t3 ON t2.a = t3.a")
		warnings := tk.MustQuery("show warnings").Rows()
		found := false
		for _, w := range warnings {
			if strings.Contains(fmt.Sprintf("%v", w), "leading hint is inapplicable for the DP join reorder algorithm") {
				found = true
				break
			}
		}
		require.Truef(t, found, "expected warning about leading hint being inapplicable for DP, got: %v", warnings)
	})
}

// TestDPJoinReorderSearchSize verifies that the DP join reorder search stays
// small: it does not build the joins it would cost +Inf, and a search with too
// many candidate joins is handed to the greedy algorithm.
func TestDPJoinReorderSearchSize(tt *testing.T) {
	testkit.RunTestUnderCascades(tt, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		const tables = 18
		tk.MustExec("use test")
		tk.MustExec("set @@tidb_opt_enable_advanced_join_reorder = 1")
		tk.MustExec("set @@tidb_opt_join_reorder_threshold = 63")
		var factCols, names, chainConds, starConds []string
		tk.MustExec("drop table if exists f")
		for i := 1; i < tables; i++ {
			tk.MustExec(fmt.Sprintf("drop table if exists d%d", i))
			tk.MustExec(fmt.Sprintf("create table d%d (id int primary key, next_id int, v int)", i))
			tk.MustExec(fmt.Sprintf("insert into d%d values (1, 1, 1), (2, 2, 2)", i))
			factCols = append(factCols, fmt.Sprintf("d%d_id int", i))
			names = append(names, fmt.Sprintf("d%d", i))
			starConds = append(starConds, fmt.Sprintf("f.d%d_id = d%d.id", i, i))
			if i > 1 {
				chainConds = append(chainConds, fmt.Sprintf("d%d.next_id = d%d.id", i-1, i))
			}
		}
		tk.MustExec("create table f (" + strings.Join(factCols, ", ") + ")")
		tk.MustExec("insert into f values (" + strings.TrimSuffix(strings.Repeat("1, ", tables-1), ", ") + ")")

		warned := func(text string) bool {
			for _, w := range tk.MustQuery("show warnings").Rows() {
				if strings.Contains(fmt.Sprintf("%v", w), text) {
					return true
				}
			}
			return false
		}
		const (
			leftDeep = "the rest of it only tries joins with a single table or partial plan on one side"
			collapse = "its best partial plans are kept and the search goes on with them"
			greedy   = "is too large, the greedy algorithm is used instead"
			tooLong  = "has used too much of max_execution_time"
			joined   = "its best partial plans are kept and the greedy algorithm joins them"
		)

		// A chain of 17 tables has 3^17/2 pairs of subsets but fewer than a
		// thousand joins with an EQ edge, so the DP search finishes.
		chain := "select count(*) from " + strings.Join(names, ", ") + " where " + strings.Join(chainConds, " and ")
		tk.MustQuery(chain).Check(testkit.Rows("2"))
		require.False(t, warned("the DP join reorder search"))

		// A star of 16 tables has hundreds of thousands of connected pairs: the
		// search goes left-deep, and then goes on with its partial plans.
		star := func(dims int) string {
			return "select count(*) from f, " + strings.Join(names[:dims], ", ") + " where " + strings.Join(starConds[:dims], " and ")
		}
		tk.MustQuery(star(15)).Check(testkit.Rows("1"))
		require.True(t, warned("is too large, "+leftDeep))
		tk.MustQuery(star(15)).Check(testkit.Rows("1"))
		require.True(t, warned("is too large, "+collapse))
		tk.MustQuery(star(15)).Check(testkit.Rows("1"))
		require.False(t, warned(greedy))

		// 18 tables are searched left-deep from the start, whatever the shape.
		tk.MustQuery(star(17)).Check(testkit.Rows("1"))
		require.True(t, warned("is too large, "+leftDeep))
		chain18 := "select count(*) from f, " + strings.Join(names, ", ") + " where f.d1_id = d1.id and " + strings.Join(chainConds, " and ")
		tk.MustQuery(chain18).Check(testkit.Rows("1"))
		require.True(t, warned("is too large, "+leftDeep))
		tk.MustQuery(chain18).Check(testkit.Rows("1"))
		require.False(t, warned(collapse))

		// 21 tables are more than the search takes: the greedy algorithm orders
		// them. It applies the leading hint, so the DP warning about the hint
		// must not appear.
		star21 := "select /*+ leading(d3, f) */ count(*) from f, " + strings.Join(names, ", ") + ", d1 x1, d2 x2, d3 x3 where " +
			strings.Join(starConds, " and ") + " and f.d1_id = x1.id and f.d2_id = x2.id and f.d3_id = x3.id"
		tk.MustQuery(star21).Check(testkit.Rows("1"))
		require.True(t, warned(greedy))
		tk.MustQuery(star21).Check(testkit.Rows("1"))
		require.False(t, warned("leading hint is inapplicable"))

		// With a time limit the search is reduced in the same two steps, when
		// planning has used half and three quarters of the limit. The statement
		// is not failed. The failpoint puts the first deadline (1) or both (2)
		// at the start of the statement.
		tk.MustExec("set @@max_execution_time = 600000")
		tk.MustQuery(chain).Check(testkit.Rows("2"))
		require.False(t, warned("the DP join reorder search"))
		tk.MustExec("set @@max_execution_time = 0")
		fp := "github.com/pingcap/tidb/pkg/planner/core/joinorder/dpSearchOutOfTime"
		testfailpoint.Enable(t, fp, "return(1)")
		tk.MustQuery(chain).Check(testkit.Rows("2"))
		require.True(t, warned(tooLong+", "+leftDeep))
		tk.MustQuery(chain).Check(testkit.Rows("2"))
		require.False(t, warned(collapse))
		testfailpoint.Enable(t, fp, "return(2)")
		tk.MustQuery(chain).Check(testkit.Rows("2"))
		require.True(t, warned(tooLong+", "+joined))
		tk.MustQuery(star(15)).Check(testkit.Rows("1"))
		require.True(t, warned(tooLong+", "+joined))
		testfailpoint.Disable(t, fp)
		tk.MustQuery(chain).Check(testkit.Rows("2"))
		require.False(t, warned("the DP join reorder search"))

		// A killed statement leaves the search with the interruption, also when
		// nearly all of the pairs it visits are skipped, as in the chain, and
		// when it builds a join for most of the pairs it visits, as in the
		// cartesian join of 10 tables. The planner is called directly, because
		// running a statement resets the kill signal first.
		planKilled := func(sql string) error {
			stmt, err := parser.New().ParseOneStmt(sql, "", "")
			require.NoError(t, err)
			require.NoError(t, executor.ResetContextOfStmt(tk.Session(), stmt))
			killer := &tk.Session().GetSessionVars().SQLKiller
			killer.SendKillSignal(sqlkiller.QueryInterrupted)
			defer killer.Reset()
			nodeW := resolve.NewNodeW(stmt)
			is := domain.GetDomain(tk.Session()).InfoSchema()
			require.NoError(t, core.Preprocess(context.Background(), tk.Session(), nodeW, core.WithPreprocessorReturn(&core.PreprocessorReturn{InfoSchema: is})))
			_, _, err = planner.Optimize(context.Background(), tk.Session(), nodeW, is)
			return err
		}
		require.ErrorIs(t, planKilled(chain), exeerrors.ErrQueryInterrupted)
		tk.MustExec("set @@tidb_opt_cartesian_join_order_threshold = 100")
		require.ErrorIs(t, planKilled("select count(*) from "+strings.Join(names[:10], ", ")), exeerrors.ErrQueryInterrupted)
		// 9 tables: 18660 pairs and 9330 candidate joins, fewer than a kill check
		// by pairs and than the limit on candidate joins.
		require.ErrorIs(t, planKilled("select count(*) from "+strings.Join(names[:9], ", ")), exeerrors.ErrQueryInterrupted)
		tk.MustExec("set @@tidb_opt_cartesian_join_order_threshold = default")

		// A reduced search that ends without a plan for the whole group goes on
		// with its partial plans. Here the group has 18 inputs, so it is searched
		// left-deep, and the outer joins can only join the three inner-join
		// chains as wholes, which a left-deep search does not try.
		innerChain := func(from, to int) string {
			parts := []string{names[from]}
			for i := from + 1; i <= to; i++ {
				parts = append(parts, fmt.Sprintf("join %s on %s.next_id = %s.id", names[i], names[i-1], names[i]))
			}
			return strings.Join(parts, " ")
		}
		// eachLeaf compares every table of names[lFrom..lTo] with a table of right
		// and the other way round, so that the ON clause needs all of them.
		eachLeaf := func(lFrom, lTo int, right []string) string {
			var conds []string
			for i := 0; i <= lTo-lFrom || i < len(right); i++ {
				conds = append(conds, fmt.Sprintf("%s.v = %s.v", names[lFrom+i%(lTo-lFrom+1)], right[i%len(right)]))
			}
			return strings.Join(conds, " and ")
		}
		outer := "select count(*) from (" + innerChain(0, 7) + ") left join (" + innerChain(8, 10) + ") on " + eachLeaf(0, 7, names[8:11]) +
			" left join (" + innerChain(11, 16) + " join f on f.d17_id = d17.id) on " + eachLeaf(0, 10, names[11:17]) + " and d1.v = f.d1_id"
		tk.MustQuery(outer).Check(testkit.Rows("2"))
		require.True(t, warned("is too large, "+leftDeep))

		// The same for a group that needs a cartesian join: f has no join
		// condition here, and the greedy algorithm adds it to the chain.
		tk.MustQuery("select count(*) from f, " + strings.Join(names, ", ") + " where " + strings.Join(chainConds, " and ")).
			Check(testkit.Rows("2"))
		require.True(t, warned("is too large, "+leftDeep))

		// A small star still gets the full search.
		tk.MustQuery("select count(*) from f, d1, d2, d3 where f.d1_id = d1.id and f.d2_id = d2.id and f.d3_id = d3.id").
			Check(testkit.Rows("1"))
		require.False(t, warned("the DP join reorder search"))
	})
}
