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

package windows

import (
	"fmt"
	"strings"
	"testing"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testdata"
	"github.com/stretchr/testify/require"
)

type Input []string
type Output []struct {
	SQL  string
	Plan []string
	Warn []string
}

func testWithData(t *testing.T, tk *testkit.TestKit, input Input, output Output) {
	for i, tt := range input {
		testdata.OnRecord(func() {
			output[i].SQL = tt
		})
		if strings.HasPrefix(tt, "set") || strings.HasPrefix(tt, "UPDATE") {
			tk.MustExec(tt)
			continue
		}
		testdata.OnRecord(func() {
			output[i].SQL = tt
			output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery(tt).Rows())
			output[i].Warn = testdata.ConvertSQLWarnToStrings(tk.Session().GetSessionVars().StmtCtx.GetWarnings())
		})
		res := tk.MustQuery(tt)
		res.Check(testkit.Rows(output[i].Plan...))
		require.Equal(t, output[i].Warn, testdata.ConvertSQLWarnToStrings(tk.Session().GetSessionVars().StmtCtx.GetWarnings()))
		// c.Assert(len(output[i].Warn), Equals, 0)
	}
}

// Test WindowFuncDesc.CanPushDownToTiFlash
func TestWindowFunctionDescCanPushDown(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists employee")
		tk.MustExec("create table employee (empid int, deptid int, salary decimal(10,2))")
		testkit.SetTiFlashReplica(t, dom, "test", "employee")

		var input Input
		var output Output
		suiteData := getWindowPushDownSuiteData()
		suiteData.LoadTestCases(t, &input, &output, cascades, caller)
		testWithData(t, tk, input, output)
	})
}

func TestWindowPushDownPlans(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists employee")
		tk.MustExec("create table employee (empid int, deptid int, salary decimal(10,2))")
		testkit.SetTiFlashReplica(t, dom, "test", "employee")

		var input Input
		var output Output
		suiteData := getWindowPushDownSuiteData()
		suiteData.LoadTestCases(t, &input, &output, cascades, caller)
		testWithData(t, tk, input, output)
	})
}

func TestWindowPlanWithOtherOperators(t *testing.T) {
	t.Run("preserve nominal sort order", func(t *testing.T) {
		tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
		tk.MustExec("use test")
		tk.MustExec("set tidb_window_concurrency=4")
		tk.MustExec("create table wm(v int,g int)")
		tk.MustExec("insert into wm values(1,1),(2,1),(5,1),(3,2),(3,2)")
		query := "select v,count(v) over (partition by g order by v) c from wm"
		require.NotContains(t, tk.MustQuery("explain format='brief' "+query+" order by g,v").String(), "Shuffle")
		for range 10 {
			tk.MustQuery(query + " order by g,v").Check(testkit.Rows("1 1", "2 2", "5 3", "3 2", "3 2"))
		}
		tk.MustQuery(query + " order by g desc,v").Check(testkit.Rows("3 2", "3 2", "1 1", "2 2", "5 3"))
		require.Contains(t, tk.MustQuery("explain format='brief' "+query).String(), "Shuffle")
	})
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists employee")
		tk.MustExec("create table employee (empid int, deptid int, salary decimal(10,2))")
		testkit.SetTiFlashReplica(t, dom, "test", "employee")

		var input Input
		var output Output
		suiteData := getWindowPushDownSuiteData()
		suiteData.LoadTestCases(t, &input, &output, cascades, caller)
		testWithData(t, tk, input, output)

		tk.MustExec("drop table if exists t1, t2")
		tk.MustExec("create table t1(c1 varchar(32), c2 datetime, c3 bigint, c4 varchar(64));")
		tk.MustExec("create table t2(b2 varchar(64));")
		tk.MustExec("set tidb_enforce_mpp=1;")
		testkit.SetTiFlashReplica(t, dom, "test", "t1")
		testkit.SetTiFlashReplica(t, dom, "test", "t2")

		require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/planner/core/CheckMPPWindowSchemaLength", "return"))
		defer func() {
			require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/planner/core/CheckMPPWindowSchemaLength"))
		}()
		tk.MustExec("explain format = 'plan_tree' select /* issue:34765 */ count(*) from (select row_number() over (partition by c1 order by c2) num from (select * from t1 left join t2 on t1.c4 = t2.b2) tem2 ) tx where num = 1;")
	})
}

func TestWindowPredicatePushDownEqualValues(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		defer tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (ci varchar(20) collate utf8mb4_general_ci, bin varchar(20) collate utf8mb4_bin, vb varbinary(20), st set('', 'x'), en enum('', 'x'), j json, v vector(1), d double, dt date, b int)")
		tk.MustExec("set sql_mode = ''")               // allows the ENUM value 0
		tk.MustExec("set tidb_window_concurrency = 1") // a parallel window puts the vectors [-0] and [0] in different partitions
		tk.MustExec("insert into t values ('a', 'a', 'a', 0, 0, '1', '[-0.0]', 0, '2020-01-01', 1), ('A', 'a ', 'A', 1, 1, '1.0', '[0]', 0, '2020-01-01', 2), ('b', 'b', 'b', 2, 2, '2', '[2]', 2, '2020-01-02', 4)")

		for _, tc := range []struct {
			partition, cond string
			pushed          bool
			rows            []string
		}{
			// These tell apart values of one partition, so they must be evaluated above the window.
			{"ci", "binary x.p = 'a'", false, []string{"1 3"}},
			{"ci", "x.p collate utf8mb4_bin = 'a'", false, []string{"1 3"}},
			{"bin", "length(x.p) = 1", false, []string{"1 3", "4 4"}},
			{"bin", "x.p like 'a'", false, []string{"1 3"}},
			{"st", "cast(x.p as unsigned) = 1", false, []string{"2 3"}},
			{"en", "x.p = 1", false, []string{"2 3"}},
			{"j", "json_type(x.p) = 'INTEGER'", false, []string{"1 3", "4 4"}},
			{"j", "x.p = 1", false, []string{"1 3", "2 3"}},
			{"v", "vec_as_text(x.p) = '[0]'", false, []string{"2 3"}},
			{"cast(if(b = 1, '-0', '0') as double)", "cast(x.p as char) = '0'", false, []string{"2 7", "4 7"}},
			{"truncate(1.0000, b)", "cast(x.p as char) = '1.0'", false, []string{"1 7"}},
			{"timestamp(if(b = 1, '2020-01-01', '2020-01-01 00:00:00.0'))", "cast(x.p as char) = '2020-01-01 00:00:00'", false, []string{"1 7"}},
			// The result of these can differ for each row.
			{"ci", "x.p = 'b' or rand() < -1", false, []string{"4 4"}},
			{"dt", "x.p = '2020-01-02' or ord(random_bytes(day(x.p))) < 0", false, []string{"4 4"}},
			// These keep or drop each partition as a whole.
			{"ci", "x.p = 'a'", true, []string{"1 3", "2 3"}},
			{"ci", "x.p in ('A', 'c') or x.p is null", true, []string{"1 3", "2 3"}},
			{"bin", "x.p = 'a'", true, []string{"1 3", "2 3"}},
			{"st", "x.p = ''", true, []string{"1 3", "2 3"}},
			{"vb", "length(x.p) = 1 and x.p like 'a'", true, []string{"1 1"}},
			{"d", "x.p > 1 or x.p in (3, 5)", true, []string{"4 4"}},
			{"truncate(1.0000, b)", "x.p = 1 or x.p is null", true, []string{"1 7", "2 7", "4 7"}},
			{"timestamp(dt)", "x.p >= '2020-01-02'", true, []string{"4 4"}},
			{"dt", "day(x.p) = 1", true, []string{"1 3", "2 3"}},
			// Only the first conjunct is pushed.
			{"ci", "x.p = 'A' and hex(x.p) = '61'", true, []string{"1 3"}},
		} {
			sql := fmt.Sprintf("select x.b, x.s from (select p, b, sum(b) over (partition by p) as s from (select %s as p, b from t) y) x where %s order by x.b",
				tc.partition, tc.cond)
			tk.MustQuery(sql).Check(testkit.Rows(tc.rows...))
			belowWindow, selectionPushed := false, false
			for _, row := range tk.MustQuery("explain format = 'brief' " + sql).Rows() {
				op := row[0].(string)
				belowWindow = belowWindow || strings.Contains(op, "Window")
				selectionPushed = selectionPushed || (belowWindow && strings.Contains(op, "Selection"))
			}
			require.Equal(t, tc.pushed, selectionPushed, sql)
		}
	})
}
