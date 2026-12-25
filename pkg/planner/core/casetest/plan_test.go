// Copyright 2023 PingCAP, Inc.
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

package casetest

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testdata"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/pingcap/tidb/pkg/util/plancodec"
	"github.com/stretchr/testify/require"
)

func getPlanRows(planStr string) []string {
	planStr = strings.Replace(planStr, "\t", " ", -1)
	return strings.Split(planStr, "\n")
}

func compareStringSlice(t *testing.T, ss1, ss2 []string) {
	require.Equal(t, len(ss1), len(ss2))
	for i, s := range ss1 {
		require.Equal(t, len(s), len(ss2[i]))
	}
}

func TestPreferRangeScan(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec(`set @@tidb_enable_non_prepared_plan_cache=0`) // affect this ut: tidb_opt_prefer_range_scan
		tk.MustExec("drop table if exists test;")
		tk.MustExec("create table test(`id` int(10) NOT NULL AUTO_INCREMENT,`name` varchar(50) NOT NULL DEFAULT 'tidb',`age` int(11) NOT NULL,`addr` varchar(50) DEFAULT 'The ocean of stars',PRIMARY KEY (`id`),KEY `idx_age` (`age`))")
		tk.MustExec("insert into test(age) values(5);")
		tk.MustExec("insert into test(name,age,addr) select name,age,addr from test;")
		tk.MustExec("insert into test(name,age,addr) select name,age,addr from test;")
		tk.MustExec("insert into test(name,age,addr) select name,age,addr from test;")
		tk.MustExec("insert into test(name,age,addr) select name,age,addr from test;")
		tk.MustExec("insert into test(name,age,addr) select name,age,addr from test;")
		tk.MustExec("insert into test(name,age,addr) select name,age,addr from test;")
		tk.MustExec("insert into test(name,age,addr) select name,age,addr from test;")
		tk.MustExec("insert into test(name,age,addr) select name,age,addr from test;")
		tk.MustExec("insert into test(name,age,addr) select name,age,addr from test;")
		tk.MustExec("insert into test(name,age,addr) select name,age,addr from test;")
		tk.MustExec("insert into test(name,age,addr) select name,age,addr from test;")
		tk.MustExec("analyze table test;")

		// Default RPC encoding may cause statistics explain result differ and then the test unstable.
		tk.MustExec("set @@tidb_enable_chunk_rpc = on")

		var input []string
		var output []struct {
			SQL  string
			Plan []string
		}
		planNormalizedSuiteData := GetPlanNormalizedSuiteData()
		planNormalizedSuiteData.LoadTestCases(t, &input, &output, cascades, caller)
		for i, tt := range input {
			switch i {
			case 0:
				tk.MustExec("set session tidb_opt_prefer_range_scan=0")
			case 1:
				tk.MustExec("set session tidb_opt_prefer_range_scan=1")
			}
			tk.Session().GetSessionVars().PlanID.Store(0)
			tk.MustExec(tt)
			info := tk.Session().ShowProcess()
			require.NotNil(t, info)
			p, ok := info.Plan.(base.Plan)
			require.True(t, ok)
			normalized, digest := core.NormalizePlan(p)

			// test the new normalization code
			flat := core.FlattenPhysicalPlan(p, false)
			newNormalized, newDigest := core.NormalizeFlatPlan(flat)
			require.Equal(t, normalized, newNormalized)
			require.Equal(t, digest, newDigest)

			normalizedPlan, err := plancodec.DecodeNormalizedPlan(normalized)
			normalizedPlanRows := getPlanRows(normalizedPlan)
			require.NoError(t, err)
			testdata.OnRecord(func() {
				output[i].SQL = tt
				output[i].Plan = normalizedPlanRows
			})
			compareStringSlice(t, normalizedPlanRows, output[i].Plan)
		}
	})
}

func TestPreferRangeScanForDNF(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@session.tidb_opt_prefer_range_scan=1")
	tk.MustExec("set @@global.tidb_enable_auto_analyze='OFF'")
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	// Create table without inserting data to test pseudo stats behavior
	tk.MustExec("create table t (a int, b int, c int, index idx_a_b(a, b))")

	// DNF with only equal predicates - should prefer IndexLookUp
	result := tk.MustQuery("explain format = 'plan_tree' select * from t where (a = 1 and b = 1) or (a = 2 and b = 2)")
	require.Contains(t, result.Rows()[0][0], "IndexLookUp")

	// Longer DNF with only equal predicates - should prefer IndexLookUp
	result = tk.MustQuery("explain format = 'plan_tree' select * from t where a = 1 or a = 3 or a = 5 or a = 7 or a = 9 or a = 11 or a = 13 or a = 15 or a = 17 or a = 19 or a = 21 or a = 23 or a = 25 or a = 27 or a = 29 or a = 31 or a = 33 or a = 35 or a = 37 or a = 39 or a = 41 or a = 43 or a = 45 or a = 47 or a = 49 or a = 51 or a = 53 or a = 55 or a = 57 or a = 59")
	require.Contains(t, result.Rows()[0][0], "IndexLookUp")

	// DNF with leading equal conditions plus range predicates - should prefer IndexLookUp
	result = tk.MustQuery("explain format = 'plan_tree' select * from t where (a = 1 and b > 0) or (a = 2 and b < 5)")
	require.Contains(t, result.Rows()[0][0], "IndexLookUp")

	// DNF with NOT operators - should not prefer IndexLookUp
	// This should fall back to TableReader since NOT operators don't qualify
	result = tk.MustQuery("explain format = 'plan_tree' select * from t where (a = 1 and b = 1) or not (a = 2 and b = 2)")
	require.Contains(t, result.Rows()[0][0], "TableReader")

	// DNF with mixed predicates - should not prefer IndexLookUp
	// This should fall back to TableReader since it contains non-equal predicates
	result = tk.MustQuery("explain format = 'plan_tree' select * from t where (a = 1 and b = 1) or (a >= 2 and b <= 3) or (a = 4 and b = 4) or (a = 5 and b > 0) or (a < 6 and b < 6)")
	require.Contains(t, result.Rows()[0][0], "TableReader")

	// Disabling prefer_range_scan should not use IndexLookUp for long set of DNF conditions
	// NOTE: This test could become flaky if "cost" of IndexLookup is lowered in future. Consider adding
	// more "or a = N" terms if that happens.
	tk.MustExec("set @@session.tidb_opt_prefer_range_scan=0")
	result = tk.MustQuery("explain format = 'plan_tree' select * from t where a = 1 or a = 3 or a = 5 or a = 7 or a = 9 or a = 11 or a = 13 or a = 15 or a = 17 or a = 19 or a = 21 or a = 23 or a = 25 or a = 27 or a = 29 or a = 31 or a = 33 or a = 35 or a = 37 or a = 39 or a = 41 or a = 43 or a = 45 or a = 47 or a = 49 or a = 51 or a = 53 or a = 55 or a = 57 or a = 59")
	require.Contains(t, result.Rows()[0][0], "TableReader")

	// Restore settings
	tk.MustExec("set @@global.tidb_enable_auto_analyze='ON'")
	tk.MustExec("set @@session.tidb_opt_prefer_range_scan=1")
}

func testNormalizedPlan(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
	tk.MustExec("use test")
	tk.MustExec("set @@tidb_partition_prune_mode='static';")
	tk.MustExec("drop table if exists t1,t2,t3,t4")
	tk.MustExec("create table t1 (a int key,b int,c int, index (b));")
	tk.MustExec("create table t2 (a int key,b int,c int, index (b));")
	tk.MustExec("create table t3 (a int key,b int) partition by hash(a) partitions 2;")
	tk.MustExec("create table t4 (a int, b int, index(a)) partition by range(a) (partition p0 values less than (10),partition p1 values less than MAXVALUE);")
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("create table t5 (id int key, id2 int, id3 int, unique index idx2(id2), index idx3(id3));")
	tk.MustExec("create table t6 (id int,     id2 int, id3 int, index idx_id(id), index idx_id2(id2), " +
		"foreign key fk_1 (id) references t5(id) ON UPDATE CASCADE ON DELETE CASCADE, " +
		"foreign key fk_2 (id2) references t5(id2) ON UPDATE CASCADE, " +
		"foreign key fk_3 (id3) references t5(id3) ON DELETE CASCADE);")
	tk.MustExec("insert into t5 values (1,1,1), (2,2,2)")
	var input []string
	var output []struct {
		SQL  string
		Plan []string
	}
	planNormalizedSuiteData := GetPlanNormalizedSuiteData()
	planNormalizedSuiteData.LoadTestCases(t, &input, &output, cascades, caller)
	for i, tt := range input {
		tk.Session().GetSessionVars().PlanID.Store(0)
		tk.MustExec(tt)
		info := tk.Session().ShowProcess()
		require.NotNil(t, info)
		p, ok := info.Plan.(base.Plan)
		require.True(t, ok)
		normalized, digest := core.NormalizePlan(p)

		// test the new normalization code
		flat := core.FlattenPhysicalPlan(p, false)
		newNormalized, newDigest := core.NormalizeFlatPlan(flat)
		require.Equal(t, normalized, newNormalized)
		require.Equal(t, digest, newDigest)
		// Test for GenHintsFromFlatPlan won't panic.
		core.GenHintsFromFlatPlan(flat)

		normalizedPlan, err := plancodec.DecodeNormalizedPlan(normalized)
		normalizedPlanRows := getPlanRows(normalizedPlan)
		require.NoError(t, err)
		testdata.OnRecord(func() {
			output[i].SQL = tt
			output[i].Plan = normalizedPlanRows
		})
		compareStringSlice(t, normalizedPlanRows, output[i].Plan)
	}
}

func TestNormalizedPlan(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("Please run TestNormalizedPlanForNextGen under the next-gen mode")
	}
	testkit.RunTestUnderCascades(t, testNormalizedPlan)
}

func TestNormalizedPlanForNextGen(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("Please run TestNormalizedPlan under the non next-gen mode")
	}
	testkit.RunTestUnderCascades(t, testNormalizedPlan)
}

func TestPlanDigest4InList(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (a int);")
		tk.Session().GetSessionVars().PlanID.Store(0)
		var queriesGroup1, queriesGroup2 []string
		queriesGroup1 = []string{
			"select * from t where a in (1, 2);",
			"select a in (1, 2) from t;",
		}
		queriesGroup2 = []string{
			"select * from t where a in (1, 2, 3);",
			"select a in (1, 2, 3) from t;",
		}
		for i := range queriesGroup1 {
			query1 := queriesGroup1[i]
			query2 := queriesGroup2[i]
			t.Run(query1+" vs "+query2, func(t *testing.T) {
				tk.MustExec(query1)
				info1 := tk.Session().ShowProcess()
				require.NotNil(t, info1)
				p1, ok1 := info1.Plan.(base.Plan)
				require.True(t, ok1)
				_, digest1 := core.NormalizePlan(p1)
				tk.MustExec(query2)
				info2 := tk.Session().ShowProcess()
				require.NotNil(t, info2)
				p2, ok2 := info2.Plan.(base.Plan)
				require.True(t, ok2)
				_, digest2 := core.NormalizePlan(p2)
				require.Equal(t, digest1, digest2)
			})
		}

		// Issue 66623: same plans with different in-list lengths should have the same plan digest
		t.Run("issue 66623: select * from t where a in (...) with varying lengths", func(t *testing.T) {
			queries := []string{
				"select * from t where a in (1, 2);",
				"select * from t where a in (1, 2, 3);",
				"select * from t where a in (1, 2, 3, 4);",
				"select * from t where a in (1, 2, 3, 4, 5);",
				"select * from t where a in (1, 2, 3, 4, 5, 6);",
				"select * from t where a in (1, 2, 3, 4, 5, 6, 7);",
			}
			var firstDigest *parser.Digest
			for i, query := range queries {
				tk.MustExec(query)
				info := tk.Session().ShowProcess()
				require.NotNil(t, info)
				p, ok := info.Plan.(base.Plan)
				require.True(t, ok)
				_, digest := core.NormalizePlan(p)
				if i == 0 {
					firstDigest = digest
				} else {
					require.Equal(t, firstDigest, digest, "query %d: %s", i, query)
				}
			}
		})

		tk.MustExec("drop table if exists t3,t4,t5")
		tk.MustExec("create table t3(a int, b int, c int);")
		tk.MustExec("create table t4(a int, b int, c int, primary key (a, b) clustered);")
		tk.MustExec("create table t5(a int, b int, c int, key idx_a_b (a, b));")
		tk.Session().GetSessionVars().PlanID.Store(0)
		queriesGroup1 = []string{
			"explain format = 'plan_tree' select /* issue:47634 */ /*+ inl_join(t4) */ * from t3 join t4 on t3.b = t4.b where t4.a = 1;",
			"explain format = 'plan_tree' select /* issue:47634 */ /*+ inl_join(t5) */ * from t3 join t5 on t3.b = t5.b where t5.a = 1;",
		}
		queriesGroup2 = []string{
			"explain format = 'plan_tree' select /* issue:47634 */ /*+ inl_join(t4) */ * from t3 join t4 on t3.b = t4.b where t4.a = 2;",
			"explain format = 'plan_tree' select /* issue:47634 */ /*+ inl_join(t5) */ * from t3 join t5 on t3.b = t5.b where t5.a = 2;",
		}
		for i := range queriesGroup1 {
			query1 := queriesGroup1[i]
			query2 := queriesGroup2[i]
			t.Run(query1+" vs "+query2, func(t *testing.T) {
				tk.MustExec(query1)
				info1 := tk.Session().ShowProcess()
				require.NotNil(t, info1)
				p1, ok1 := info1.Plan.(base.Plan)
				require.True(t, ok1)
				_, digest1 := core.NormalizePlan(p1)
				tk.MustExec(query2)
				info2 := tk.Session().ShowProcess()
				require.NotNil(t, info2)
				p2, ok2 := info2.Plan.(base.Plan)
				require.True(t, ok2)
				_, digest2 := core.NormalizePlan(p2)
				require.Equal(t, digest1, digest2)
			})
		}
	})
}

func TestNormalizedPlanForDiffStore(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t1")
		tk.MustExec("create table t1 (a int, b int, c int, primary key(a))")
		tk.MustExec("insert into t1 values(1,1,1), (2,2,2), (3,3,3)")
		tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.CIStr{O: "test", L: "test"}, ast.CIStr{O: "t1", L: "t1"})
		require.NoError(t, err)
		// Set the hacked TiFlash replica for explain tests.
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{Count: 1, Available: true}

		var input []string
		var output []struct {
			Digest string
			Plan   []string
		}
		planNormalizedSuiteData := GetPlanNormalizedSuiteData()
		planNormalizedSuiteData.LoadTestCases(t, &input, &output, cascades, caller)
		lastDigest := ""
		for i, tt := range input {
			tk.Session().GetSessionVars().PlanID.Store(0)
			tk.MustExec(tt)
			info := tk.Session().ShowProcess()
			require.NotNil(t, info)
			ep, ok := info.Plan.(*core.Explain)
			require.True(t, ok)
			normalized, digest := core.NormalizePlan(ep.TargetPlan)

			// test the new normalization code
			flat := core.FlattenPhysicalPlan(ep.TargetPlan, false)
			newNormalized, newPlanDigest := core.NormalizeFlatPlan(flat)
			require.Equal(t, digest, newPlanDigest)
			require.Equal(t, normalized, newNormalized)

			normalizedPlan, err := plancodec.DecodeNormalizedPlan(normalized)
			normalizedPlanRows := getPlanRows(normalizedPlan)
			require.NoError(t, err)
			testdata.OnRecord(func() {
				output[i].Digest = digest.String()
				output[i].Plan = normalizedPlanRows
			})
			compareStringSlice(t, normalizedPlanRows, output[i].Plan)
			require.NotEqual(t, digest.String(), lastDigest)
			lastDigest = digest.String()
		}
	})
}

func testJSONPlanInExplain(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1, t2")
	tk.MustExec("create table t1(id int, key(id))")
	tk.MustExec("create table t2(id int, key(id))")

	var input []string
	var output []struct {
		SQL      string
		JSONPlan []*core.ExplainInfoForEncode
	}
	planSuiteData := GetJSONPlanSuiteData()
	planSuiteData.LoadTestCases(t, &input, &output, cascades, caller)

	for i, test := range input {
		resJSON := tk.MustQuery(test).Rows()
		var res []*core.ExplainInfoForEncode
		require.NoError(t, json.Unmarshal([]byte(resJSON[0][0].(string)), &res))
		testdata.OnRecord(func() {
			output[i].SQL = test
			output[i].JSONPlan = res
		})
		for j, expect := range output[i].JSONPlan {
			require.Equal(t, expect.ID, res[j].ID)
			require.Equal(t, expect.EstRows, res[j].EstRows)
			require.Equal(t, expect.ActRows, res[j].ActRows)
			require.Equal(t, expect.TaskType, res[j].TaskType)
			require.Equal(t, expect.AccessObject, res[j].AccessObject)
			require.Equal(t, expect.OperatorInfo, res[j].OperatorInfo)
		}
	}
}

func TestJSONPlanInExplain(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("Please run TestJSONPlanInExplainForNextGen under the next-gen mode")
	}
	testkit.RunTestUnderCascades(t, testJSONPlanInExplain)
}

func TestJSONPlanInExplainForNextGen(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("Please run TestJSONPlanInExplain under the non next-gen mode")
	}
	testkit.RunTestUnderCascades(t, testJSONPlanInExplain)
}

func TestHandleEQAll(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("CREATE TABLE t1 (c1 int, c2 int, UNIQUE i1 (c1, c2));")
		tk.MustExec("INSERT INTO t1 VALUES (7, null),(5,1);")
		tk.MustQuery("SELECT c1 FROM t1 WHERE ('m' = ALL (SELECT /*+ IGNORE_INDEX(t1, i1) */ c2 FROM t1)) IS NOT UNKNOWN; ").Check(testkit.Rows("5", "7"))
		tk.MustQuery("SELECT c1 FROM t1 WHERE ('m' = ALL (SELECT /*+ use_INDEX(t1, i1) */ c2 FROM t1)) IS NOT UNKNOWN; ").Check(testkit.Rows("5", "7"))
		tk.MustQuery("select (null = ALL (SELECT /*+ NO_INDEX() */ c2 FROM t1)) IS NOT UNKNOWN").Check(testkit.Rows("0"))
		tk.MustExec("CREATE TABLE t2 (c1 int, c2 int, UNIQUE i1 (c1, c2));")
		tk.MustExec("INSERT INTO t2 VALUES (7, null),(5,null);")
		tk.MustQuery("select (null = ALL (SELECT /*+ NO_INDEX() */ c2 FROM t2)) IS NOT UNKNOWN").Check(testkit.Rows("0"))
		tk.MustQuery("SELECT c1 FROM t2 WHERE ('m' = ALL (SELECT /*+ IGNORE_INDEX(t2, i1) */ c2 FROM t2)) IS NOT UNKNOWN; ").Check(testkit.Rows())
		tk.MustQuery("SELECT c1 FROM t2 WHERE ('m' = ALL (SELECT /*+ use_INDEX(t2, i1) */ c2 FROM t2)) IS NOT UNKNOWN; ").Check(testkit.Rows())
		tk.MustExec("truncate table t2")
		tk.MustExec("INSERT INTO t2 VALUES (7, null),(7,null);")
		tk.MustQuery("select c1 from t2 where (c1 = all (select /*+ IGNORE_INDEX(t2, i1) */ c1 from t2))").Check(testkit.Rows("7", "7"))
		tk.MustQuery("select c1 from t2 where (c1 = all (select /*+ use_INDEX(t2, i1) */ c1 from t2))").Check(testkit.Rows("7", "7"))
		tk.MustQuery("select c2 from t2 where (c2 = all (select /*+ IGNORE_INDEX(t2, i1) */ c2 from t2))").Check(testkit.Rows())
		tk.MustQuery("select c2 from t2 where (c2 = all (select /*+ use_INDEX(t2, i1) */ c2 from t2))").Check(testkit.Rows())
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (c int)")
		tk.MustExec("insert into t values (1)")

		expr := "(not exists (select 1 from t)) <= all (select c from t)"
		tk.MustQuery("select " + expr).Check(testkit.Rows("1"))
		tk.MustQuery("select * from t where " + expr).Check(testkit.Rows("1"))
		tk.MustNotHavePlan("select * from t where "+expr, "TableDual")
	})
}

func TestOuterJoinElimination(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec(`create table t1 (a int, b int, c int)`)
		tk.MustExec(`create table t2 (a int, b int, c int)`)
		tk.MustExec(`create table t2_k (a int, b int, c int, key(a))`)
		tk.MustExec(`create table t2_uk (a int, b int, c int, unique key(a))`)
		tk.MustExec(`create table t2_nnuk (a int not null, b int, c int, unique key(a))`)
		tk.MustExec(`create table t2_pk (a int, b int, c int, primary key(a))`)
		tk.MustExec(`create table t1_window (a int, b int, c int, key idx_a(a))`)
		tk.MustExec(`create table t2_window (a int, b int, c int, key(a))`)

		tk.MustNotHavePlan("select * from t1 left join t2 on false", "Join")
		tk.MustNotHavePlan("select * from t1 right join t2 on false", "Join")

		// only when t2.a has unique attribute, we can eliminate the outer join.
		// nullable unique index is not allowed to trigger the outer join elinimation.
		tk.MustHavePlan("select count(*) from t1 left join t2 on t1.a = t2.a", "Join")
		tk.MustHavePlan("select count(*) from t1 left join t2_k on t1.a = t2_k.a", "Join")
		tk.MustNotHavePlan("select count(*) from t1 left join t2_uk on t1.a = t2_uk.a", "Join")
		tk.MustNotHavePlan("select count(*) from t1 left join t2_nnuk on t1.a = t2_nnuk.a", "Join")
		tk.MustNotHavePlan("select count(*) from t1 left join t2_pk on t1.a = t2_pk.a", "Join")

		tk.MustHavePlan("select count(*) from t1 left join t2 on t1.a = t2.a group by t1.a", "Join")
		tk.MustHavePlan("select count(*) from t1 left join t2_k on t1.a = t2_k.a group by t1.a", "Join")
		tk.MustNotHavePlan("select count(*) from t1 left join t2_uk on t1.a = t2_uk.a group by t1.a", "Join")
		tk.MustNotHavePlan("select count(*) from t1 left join t2_nnuk on t1.a = t2_nnuk.a group by t1.a", "Join")
		tk.MustNotHavePlan("select count(*) from t1 left join t2_pk on t1.a = t2_pk.a group by t1.a", "Join")

		// test distinct aggregation
		tk.MustNotHavePlan("select distinct t1.a from t1 left join t2 on t1.a = t2.a", "Join")
		tk.MustNotHavePlan("select distinct t1.a from t1 left join t2_k t2 on t1.a = t2.a", "Join")
		tk.MustNotHavePlan("select distinct t1.a from t1 left join t2_uk t2 on t1.a = t2.a", "Join")
		tk.MustNotHavePlan("select distinct t1.a from t1 left join t2_nnuk t2 on t1.a = t2.a", "Join")
		tk.MustNotHavePlan("select distinct t1.a from t1 left join t2_pk t2 on t1.a = t2.a", "Join")
		// test constant columns with distinct
		tk.MustNotHavePlan("select distinct 1 from t1 left join t2 on t1.a = t2.a", "Join")
		tk.MustNotHavePlan("select distinct 1 from t1 left join t2_k t2 on t1.a = t2.a", "Join")
		tk.MustNotHavePlan("select distinct 1 from t1 left join t2_uk t2 on t1.a = t2.a", "Join")
		tk.MustNotHavePlan("select distinct 1 from t1 left join t2_nnuk t2 on t1.a = t2.a", "Join")
		tk.MustNotHavePlan("select distinct 1 from t1 left join t2_pk t2 on t1.a = t2.a", "Join")
		// test constant columns with distinct
		tk.MustHavePlan("select 1 from t1 left join t2 on t1.a = t2.a", "Join")
		tk.MustHavePlan("select 1 from t1 left join t2_k t2 on t1.a = t2.a", "Join")
		tk.MustNotHavePlan("select 1 from t1 left join t2_uk t2 on t1.a = t2.a", "Join")
		tk.MustNotHavePlan("select 1 from t1 left join t2_nnuk t2 on t1.a = t2.a", "Join")
		tk.MustNotHavePlan("select 1 from t1 left join t2_pk t2 on t1.a = t2.a", "Join")
		tk.MustHavePlan("select count(*) from t1 left join t2_uk t2 on t1.a <=> t2.a", "Join")
		tk.MustNotHavePlan("select count(*) from t1 left join t2_nnuk t2 on t1.a <=> t2.a", "Join")
		tk.MustNotHavePlan("select count(*) from t1 left join t2_pk t2 on t1.a <=> t2.a", "Join")
		// test subqueries
		tk.MustHavePlan("select 1 from (select distinct a from t1) t1 left join t2 on t1.a = t2.a", "Join")
		tk.MustNotHavePlan("select distinct 1 from (select distinct a from t1) t1 left join t2 on t1.a = t2.a", "Join")
		tk.MustHavePlan("select t1.a from (select distinct a from t1) t1 left join t2 on t1.a = t2.a", "Join")
		tk.MustNotHavePlan("select distinct t1.a from (select distinct a from t1) t1 left join t2 on t1.a = t2.a", "Join")
		// test subqueries in the select list with no_decorrelate_in_select=OFF
		tk.MustExec("set @@tidb_opt_enable_no_decorrelate_in_select=OFF")
		tk.MustHavePlan("select t1a.a, if(exists(select 1 from t2_uk t2b where t2b.a = t1a.a), 1, 0) as founda from t1 t1a left join t2_pk t2 on t1a.a = t2.a", "Join")
		// test subqueries in the select list with no_decorrelate_in_select=ON
		tk.MustExec("set @@tidb_opt_enable_no_decorrelate_in_select=ON")
		tk.MustNotHavePlan("select t1a.a, if(exists(select 1 from t2_uk t2b where t2b.a = t1a.a), 1, 0) as founda from t1 t1a left join t2_pk t2 on t1a.a = t2.a", "Join")
		// next query correlates on t2, so outer join elimination can't be applied
		tk.MustHavePlan("select t1a.a, if(exists(select 1 from t2_uk t2b where t2b.a = t2.a), 1, 0) as founda from t1 t1a left join t2_pk t2 on t1a.a = t2.a", "Join")

		tk.MustExec("insert into t1_window values (1, 10, 100), (2, 20, 200)")
		tk.MustExec("insert into t2_window values (1, 10, 1), (1, 10, 2), (2, 20, 3)")
		sql := `select t1.a from t1_window t1 use index(idx_a) left join (
			select a, row_number() over(partition by a order by c desc) as rn
			from t2_window
		) t2 on t1.a = t2.a and t2.rn = 1
		where t1.a = 1`
		tk.MustQuery(sql).Check(testkit.Rows("1"))
		tk.MustQuery("explain format = 'plan_tree' " + sql).Check(testkit.Rows(
			"IndexReader root  index:IndexRangeScan",
			"└─IndexRangeScan cop[tikv] table:t1, index:idx_a(a) range:[1,1], keep order:false, stats:pseudo",
		))

		// issue #74082: a duplicate agnostic aggregation must not eliminate an outer join
		// below a LIMIT or a window function, because the join's duplicate rows decide
		// which rows survive the LIMIT and what the window function returns.
		tk.MustExec("create table t1_dup (id int primary key, b int)")
		tk.MustExec("create table t2_dup (id int primary key, b int, key(b))")
		tk.MustExec("insert into t1_dup values (4, 4), (9, 4)")
		tk.MustExec("insert into t2_dup values (1, 4), (2, 4)")
		sql = "select sum(distinct x.id) from (select t1.id from t1_dup t1 left join t2_dup t2 on t1.b = t2.b order by t1.id limit 2) x"
		tk.MustQuery(sql).Check(testkit.Rows("4"))
		tk.MustHavePlan(sql, "Join")
		// `t1.id + 1` keeps the projection between the window and the join.
		sql = "select sum(distinct x.rn) from (select y.k, row_number() over (order by y.k) as rn from (select t1.id + 1 as k from t1_dup t1 left join t2_dup t2 on t1.b = t2.b) y) x"
		tk.MustQuery(sql).Check(testkit.Rows("10"))
		tk.MustHavePlan(sql, "Join")
		sql = "select sum(distinct x.k) from (select y.k, row_number() over (order by y.k) as rn from (select t1.id + 1 as k from t1_dup t1 left join t2_dup t2 on t1.b = t2.b) y) x where x.rn <= 2"
		tk.MustQuery(sql).Check(testkit.Rows("5"))
		tk.MustHavePlan(sql, "Join")
		// the scalar subquery must still see the duplicate rows and fail.
		sql = "select max(t3.id) from t1_dup t3 where t3.b = (select t1.b from t1_dup t1 left join t2_dup t2 on t1.b = t2.b where t1.id = t3.id)"
		require.ErrorContains(t, tk.QueryToErr(sql), "Subquery returns more than 1 row")
		// without a LIMIT the join can still be eliminated.
		tk.MustNotHavePlan("select sum(distinct x.id) from (select t1.id from t1_dup t1 left join t2_dup t2 on t1.b = t2.b order by t1.id) x", "Join")
	})
}

func TestCTEErrNotSupportedYet(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec(`
CREATE TABLE pub_branch (
  id int(5) NOT NULL,
  code varchar(12) NOT NULL,
  type_id int(3) DEFAULT NULL,
  name varchar(64) NOT NULL,
  short_name varchar(32) DEFAULT NULL,
  organ_code varchar(15) DEFAULT NULL,
  parent_code varchar(12) DEFAULT NULL,
  organ_layer tinyint(1) NOT NULL,
  inputcode1 varchar(12) DEFAULT NULL,
  inputcode2 varchar(12) DEFAULT NULL,
  state tinyint(1) NOT NULL,
  modify_empid int(9) NOT NULL,
  modify_time datetime NOT NULL,
  organ_level int(9) DEFAULT NULL,
  address varchar(256) DEFAULT NULL,
  db_user varchar(32) DEFAULT NULL,
  db_password varchar(64) DEFAULT NULL,
  org_no int(3) DEFAULT NULL,
  ord int(5) DEFAULT NULL,
  org_code_mpa varchar(10) DEFAULT NULL,
  org_code_gb varchar(30) DEFAULT NULL,
  wdchis_id int(5) DEFAULT NULL,
  medins_code varchar(32) DEFAULT NULL,
  PRIMARY KEY (id),
  UNIQUE KEY pub_barnch_unique (code),
  KEY idx_pub_branch_parent (parent_code)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
`)
		tk.MustExec(`
CREATE VIEW udc_branch_test (
  branch_id,
  his_branch_id,
  branch_code,
  branch_name,
  pid,
  his_pid,
  short_name,
  inputcode1,
  inputcode2,
  org_no,
  org_code,
  org_level,
  org_layer,
  address,
  state,
  modify_by,
  modify_time,
  remark
)
AS
SELECT a.id AS branch_id, a.id AS his_branch_id, a.code AS branch_code, a.name AS branch_name
  , a.id + 1000000 AS pid, id AS his_pid, a.short_name AS short_name
  , a.inputcode1 AS inputcode1, a.inputcode2 AS inputcode2, a.id AS org_no, a.code AS org_code, a.organ_level AS org_level
  , a.organ_layer AS org_layer, a.address AS address, a.state AS state, a.modify_empid AS modify_by, a.modify_time AS modify_time
  , NULL AS remark
FROM pub_branch a
WHERE organ_layer = 4
UNION ALL
SELECT a.id + 1000000 AS branch_id, a.id AS his_branch_id, a.code AS branch_code
  , CONCAT(a.name, _UTF8MB4 '(中心)') AS branch_name
  , (
    SELECT id AS id
    FROM pub_branch a
    WHERE organ_layer = 2
      AND state = 1
    LIMIT 1
  ) AS pid, id AS his_pid, a.short_name AS short_name, a.inputcode1 AS inputcode1, a.inputcode2 AS inputcode2
  , a.id AS org_no, a.code AS org_code, a.organ_level AS org_level, a.organ_layer AS org_layer, a.address AS address
  , a.state AS state, 1 AS modify_by, a.modify_time AS modify_time, NULL AS remark
FROM pub_branch a
WHERE organ_layer = 4
UNION ALL
SELECT a.id AS branch_id, a.id AS his_branch_id, a.code AS branch_code, a.name AS branch_name, NULL AS pid
  , id AS his_pid, a.short_name AS short_name, a.inputcode1 AS inputcode1, a.inputcode2 AS inputcode2, a.id AS org_no
  , a.code AS org_code, a.organ_level AS org_level, a.organ_layer AS org_layer, a.address AS address, a.state AS state
  , a.modify_empid AS modify_by, a.modify_time AS modify_time, NULL AS remark
FROM pub_branch a
WHERE organ_layer = 2;
`)
		tk.MustExec(`
CREATE TABLE udc_branch_temp (
  branch_id int(11) NOT NULL AUTO_INCREMENT COMMENT '',
  his_branch_id varchar(20) DEFAULT NULL COMMENT '',
  branch_code varchar(20) DEFAULT NULL COMMENT '',
  branch_name varchar(64) NOT NULL COMMENT '',
  pid int(11) DEFAULT NULL COMMENT '',
  his_pid varchar(20) DEFAULT NULL COMMENT '',
  short_name varchar(64) DEFAULT NULL COMMENT '',
  inputcode1 varchar(12) DEFAULT NULL COMMENT '辅码1',
  inputcode2 varchar(12) DEFAULT NULL COMMENT '辅码2',
  org_no int(11) DEFAULT NULL COMMENT '',
  org_code varchar(20) DEFAULT NULL COMMENT ',',
  org_level tinyint(4) DEFAULT NULL COMMENT '',
  org_layer tinyint(4) DEFAULT NULL COMMENT '',
  address varchar(255) DEFAULT NULL COMMENT '机构地址',
  state tinyint(4) NOT NULL DEFAULT '1' COMMENT '',
  modify_by int(11) NOT NULL COMMENT '',
  modify_time datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '修改时间',
  remark varchar(255) DEFAULT NULL COMMENT '备注',
  PRIMARY KEY (branch_id) /*T![clustered_index] CLUSTERED */
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin AUTO_INCREMENT=1030102 COMMENT='';
`)
		tk.MustGetErrCode(`
SELECT res.*
FROM (
    (
        WITH RECURSIVE d AS (
            SELECT ub.*
            FROM udc_branch_test ub
            WHERE ub.branch_id = 1000102
            UNION ALL
            SELECT ub1.*
            FROM udc_branch_test ub1
            INNER JOIN d ON d.branch_id = ub1.pid
        )
        SELECT d.*
        FROM d
    )
) AS res
WHERE res.state != 2
ORDER BY res.branch_id;
`, errno.ErrNotSupportedYet)
	})
}

func TestAffinityTableGroupSyntaxUnsupported(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int) comment = 'c'")

	cases := []struct {
		sql  string
		name string
	}{
		{"admin repair affinity table group g", "ADMIN REPAIR AFFINITY TABLE GROUP"},
		{"admin repair affinity table group g force", "ADMIN REPAIR AFFINITY TABLE GROUP"},
		{"/*T![affinity_table_group] admin repair affinity table group g */", "ADMIN REPAIR AFFINITY TABLE GROUP"},
		{"show affinity table groups", "SHOW AFFINITY TABLE GROUPS"},
		{"show affinity table groups like 'g%'", "SHOW AFFINITY TABLE GROUPS"},
		{"show affinity table group status g where single_region = 'NO'", "SHOW AFFINITY TABLE GROUP STATUS"},
		{"show create affinity table group g", "SHOW CREATE AFFINITY TABLE GROUP"},
		{"create table t1 (a int) affinity table group = g partition by hash (a) partitions 4", "AFFINITY TABLE GROUP"},
		{"create table t1 (a int) /*T![affinity_table_group] AFFINITY TABLE GROUP = `g` */ partition by hash (a) partitions 4", "AFFINITY TABLE GROUP"},
		{"create temporary table t1 (a int) affinity table group 'g'", "AFFINITY TABLE GROUP"},
		{"alter table t affinity table group = g", "AFFINITY TABLE GROUP"},
		{"alter table t /*T![affinity_table_group] AFFINITY TABLE GROUP = `g` */", "AFFINITY TABLE GROUP"},
		{"alter table t comment = 'x' affinity table group = g", "AFFINITY TABLE GROUP"},
	}
	for _, c := range cases {
		err := tk.ExecToErr(c.sql)
		require.EqualError(t, err, plannererrors.ErrNotSupportedYet.GenWithStackByArgs(c.name).Error(), c.sql)
	}
	// Rejected statements leave no table behind and no option applied.
	tk.MustQuery("show tables like 't1'").Check(testkit.Rows())
	tk.MustQuery("select table_comment from information_schema.tables where table_schema = 'test' and table_name = 't'").Check(testkit.Rows("c"))
}
