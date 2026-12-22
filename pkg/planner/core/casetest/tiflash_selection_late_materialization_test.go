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
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testdata"
	"github.com/pingcap/tidb/pkg/util/plancodec"
	"github.com/stretchr/testify/require"
)

func TestTiFlashLateMaterialization(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1;")
	tk.MustExec("create table t1 (a int, b int, c int, t time, index idx(a, b, c, t))")
	tk.MustExec("insert into t1 values(1,1,1,'08:00:00'), (2,2,2,'09:00:00'), (3,3,3,'10:00:00')")
	for i := 0; i < 14; i++ {
		tk.MustExec("insert into t1(a,b,c,t) select a,b,c,t from t1;")
	}
	h := dom.StatsHandle()
	require.NoError(t, h.DumpStatsDeltaToKV(true))
	tk.MustExec("analyze table t1;")
	tk.MustExec("set @@session.tidb_allow_tiflash_cop=ON")

	// Create virtual `tiflash` replica info.
	testkit.SetTiFlashReplica(t, dom, "test", "t1")
	// Enable late materialization.
	tk.MustExec("set @@tidb_opt_enable_late_materialization = on")
	tk.MustExec("set @@tidb_isolation_read_engines = 'tiflash'")

	// Equal-selectivity filters must keep the same pushdown choice across optimizations.
	for range 64 {
		rows := testdata.ConvertRowsToStrings(tk.MustQuery("explain format = 'brief' select a from t1 where a > 1 and b > 1").Rows())
		plan := strings.Join(rows, "\n")
		require.Contains(t, plan, "pushed down filter:gt(test.t1.a, 1)")
	}

	var input []string
	var output []struct {
		SQL  string
		Plan []string
	}
	planNormalizedSuiteData := GetPlanNormalizedSuiteData()
	planNormalizedSuiteData.LoadTestCases(t, &input, &output)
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

		normalizedPlan, err := plancodec.DecodeNormalizedPlan(normalized)
		normalizedPlanRows := getPlanRows(normalizedPlan)
		require.NoError(t, err)
		testdata.OnRecord(func() {
			output[i].SQL = tt
			output[i].Plan = normalizedPlanRows
		})
		require.Equal(t, output[i].Plan, normalizedPlanRows, tt)
	}

	tk.MustExec("set @@tidb_opt_enable_late_materialization = off")
	rows := testdata.ConvertRowsToStrings(tk.MustQuery("explain format = 'brief' select /*+ tiflash_lm_filter(t1, a, b) */ * from t1 where a + b > 100 and c in (1,2,3)").Rows())
	plan := strings.Join(rows, "\n")
	require.Contains(t, plan, "Selection")
	require.Contains(t, plan, "gt(plus(test.t1.a, test.t1.b)")
	require.NotContains(t, plan, "pushed down filter")

	// Forced filters also apply below the cost-based small-table threshold.
	tk.MustExec("create table t_lm_small (a int, b int)")
	tk.MustExec("insert into t_lm_small values (1, 1)")
	tk.MustExec("analyze table t_lm_small all columns")
	testkit.SetTiFlashReplica(t, dom, "test", "t_lm_small")
	tk.MustExec("set @@tidb_opt_enable_late_materialization = on")
	rows = testdata.ConvertRowsToStrings(tk.MustQuery("explain format = 'brief' select /*+ tiflash_lm_filter(t_lm_small, a) */ * from t_lm_small where a > 1 and b > 1").Rows())
	plan = strings.Join(rows, "\n")
	require.Contains(t, plan, "pushed down filter:gt(test.t_lm_small.a, 1)")
	require.Contains(t, plan, "Selection")
	require.Contains(t, plan, "gt(test.t_lm_small.b, 1)")

	// Repeated predicates on a should charge one column for a and leave b for the second scan.
	for _, predicate := range []string{"a between 1 and 2", "a <> 2 and a <> 3 and a <> 4"} {
		t.Run(predicate, func(t *testing.T) {
			rows := tk.MustQuery("explain format='cost_trace' select /*+ tiflash_lm_filter(t_lm_small, a) */ b from t_lm_small where " + predicate).Rows()
			scan := rows[len(rows)-1]
			require.NotEqual(t, "NaN", scan[2])
			require.Contains(t, scan[3], "lm_rest_col_scan")
			require.Equal(t, 2, strings.Count(scan[3].(string), "logrowsize(16)"), scan[3])
		})
	}
}
