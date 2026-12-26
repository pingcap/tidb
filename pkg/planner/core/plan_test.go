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

package core_test

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/expression/aggregation"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/planner/util/coretestsdk"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/pingcap/tidb/pkg/util/plancodec"
	"github.com/stretchr/testify/require"
)

func TestStreamAggSkipScan(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table skip_idx (g int, n int, key idx(g, n))")
	tk.MustExec("create table skip_pk (g int, n int, primary key(g, n) clustered, key idx(g, n))")
	tk.MustExec("create table skip_pk_only (g int, n int, primary key(g, n) clustered)")
	tk.MustExec("create table skip_pseudo (g int, n int, key idx(g, n))")
	tk.MustExec("insert into skip_pseudo values (0, 1), (0, 2), (1, 3)")
	tk.MustExec("create table skip_nullable (a int, b int, c int, d int, key idx(a, b, c, d))")
	for _, table := range []string{"skip_idx", "skip_pk", "skip_pk_only"} {
		values := make([]string, 0, 120)
		for i := range 120 {
			values = append(values, fmt.Sprintf("(%d,%d)", i%3, i))
		}
		tk.MustExec("insert into " + table + " values " + strings.Join(values, ","))
		tk.MustExec("analyze table " + table)
	}
	values := make([]string, 0, 120)
	for i := range 40 {
		// The first group has a NULL key and a mix of NULL and non-NULL
		// targets; the second group has only NULL targets.
		c := fmt.Sprint(i)
		if i%2 == 0 {
			c = "null"
		}
		values = append(values,
			fmt.Sprintf("(null, 1, %s, %d)", c, i),
			fmt.Sprintf("(1, 1, null, %d)", i),
			fmt.Sprintf("(2, null, %d, %d)", i, i))
	}
	tk.MustExec("insert into skip_nullable values " + strings.Join(values, ","))
	tk.MustExec("analyze table skip_nullable")
	explain := func(sql string) string {
		return fmt.Sprint(tk.MustQuery("explain format='verbose' " + sql).Rows())
	}
	indexSQL := "select /*+ stream_agg() */ g from skip_idx group by g"
	tableSQL := "select /*+ stream_agg() */ g from skip_pk_only group by g"
	tk.MustExec("set session sql_mode = 'ONLY_FULL_GROUP_BY'")
	require.NotContains(t, explain(indexSQL), "skip scan:true")
	require.NotContains(t, explain(tableSQL), "skip scan:true")

	tk.MustExec("set session tidb_opt_enable_skip_scan = ON")
	scanCost := func(sql, name string, expectSkip, desc bool) float64 {
		t.Helper()
		rows := tk.MustQuery("explain format='verbose' " + sql).Rows()
		for _, row := range rows {
			if strings.Contains(fmt.Sprint(row[0]), name) {
				if expectSkip {
					require.Contains(t, fmt.Sprint(row), "skip scan:true, prefix column count:1", "%s", sql)
					require.Equal(t, desc, strings.Contains(fmt.Sprint(row), "keep order:true, desc"), "%s", sql)
					require.Equal(t, "3.00", row[1])
				} else {
					require.NotContains(t, fmt.Sprint(row), "skip scan:true")
					require.Equal(t, "120.00", row[1])
				}
				var cost float64
				_, err := fmt.Sscan(fmt.Sprint(row[2]), &cost)
				require.NoError(t, err)
				return cost
			}
		}
		require.FailNow(t, "missing scan", "expected %s in %v", name, rows)
		return 0
	}
	for _, version := range []int{1, 2} {
		tk.MustExec(fmt.Sprintf("set tidb_cost_model_version = %d", version))
		for _, tc := range []struct {
			sql, scan string
			desc      bool
		}{
			{indexSQL, "IndexFullScan", false},
			{tableSQL, "TableFullScan", false},
			{"select /*+ stream_agg() */ g, min(g) from skip_idx group by g", "IndexFullScan", false},
			{"select /*+ stream_agg() */ g, min(g), max(g) from skip_pk_only group by g", "TableFullScan", false},
			{"select /*+ stream_agg() */ g, min(n) from skip_idx group by g", "IndexFullScan", false},
			{"select /*+ stream_agg() */ g, max(n) from skip_idx group by g", "IndexFullScan", true},
			{"select /*+ stream_agg() */ g, min(n) from skip_pk_only group by g", "TableFullScan", false},
			{"select /*+ stream_agg() */ g, max(n) from skip_pk_only group by g", "TableFullScan", true},
		} {
			skipCost := scanCost(tc.sql, tc.scan, true, tc.desc)
			tk.MustExec("set session tidb_opt_enable_skip_scan = OFF")
			normalCost := scanCost(tc.sql, tc.scan, false, false)
			tk.MustExec("set session tidb_opt_enable_skip_scan = ON")
			require.Less(t, skipCost, normalCost)
		}
	}
	for _, tc := range []struct {
		selectList string
		desc       bool
	}{
		{"a, b", false},
		{"a, b, min(c)", false},
		{"a, b, max(c)", true},
		{"a, b, min(a), max(c)", true},
	} {
		rows := tk.MustQuery("explain format='verbose' select /*+ stream_agg() */ " + tc.selectList + " from skip_nullable group by a, b").Rows()
		var found bool
		for _, row := range rows {
			if strings.Contains(fmt.Sprint(row[0]), "IndexFullScan") {
				found = true
				require.Contains(t, fmt.Sprint(row), "skip scan:true, prefix column count:2")
				require.Equal(t, tc.desc, strings.Contains(fmt.Sprint(row), "keep order:true, desc"))
				require.Equal(t, "3.00", row[1])
			}
		}
		require.True(t, found, "%v", rows)
	}
	tk.MustExec("set session sql_mode = ''")
	require.NotContains(t, explain(indexSQL), "skip scan:true")
	require.NotContains(t, explain(tableSQL), "skip scan:true")
	require.NotContains(t, explain("select /*+ stream_agg() */ a, b, c from skip_nullable group by a, b"), "skip scan:true")
	tk.MustExec("set session sql_mode = 'ONLY_FULL_GROUP_BY'")
	orderedMax := explain("select /*+ stream_agg() */ g, max(n) from skip_idx group by g order by g asc")
	if strings.Contains(orderedMax, "skip scan:true") {
		// A reverse skip scan needs an upper sort to provide ascending order.
		require.Contains(t, orderedMax, "keep order:true, desc")
		require.Contains(t, orderedMax, "Sort")
	}
	// Apply keeps the outer aggregation at root, while its scan can run a Skip Scan in TiKV.
	for _, tc := range []struct{ table, scan string }{{"skip_idx", "IndexFullScan"}, {"skip_pk_only", "TableFullScan"}} {
		sql := "select q.g, (select /*+ no_decorrelate() */ count(*) from skip_pseudo where n = q.n) " +
			"from (select /*+ stream_agg() */ g, min(n) as n from " + tc.table + " group by g) q"
		require.Contains(t, explain(sql), "Apply", "%s", sql)
		scanCost(sql, tc.scan, true, false)
	}
	bothSQL := "select /*+ stream_agg() */ g from skip_pk group by g"
	// Both paths satisfy the same required property and compete on scan cost.
	tk.MustExec("set tidb_opt_index_scan_cost_factor = 1000")
	plan := explain(bothSQL)
	require.Contains(t, plan, "TableFullScan")
	require.Contains(t, plan, "skip scan:true")
	tk.MustExec("set tidb_opt_index_scan_cost_factor = 0.001")
	plan = explain(bothSQL)
	require.Contains(t, plan, "IndexFullScan")
	require.Contains(t, plan, "skip scan:true")
	t.Run("timestamp extrema", func(t *testing.T) {
		tk.MustExec("create table skip_timestamp (g int, ts timestamp null, key idx(g, ts))")
		values := make([]string, 0, 120)
		for i := range 120 {
			values = append(values, fmt.Sprintf("(%d, '2024-01-01 00:00:%02d')", i%3, i/3))
		}
		tk.MustExec("insert into skip_timestamp values " + strings.Join(values, ","))
		tk.MustExec("analyze table skip_timestamp")

		require.Contains(t, explain("select /*+ stream_agg() */ g from skip_timestamp group by g"), "skip scan:true")
		for _, agg := range []string{"min", "max"} {
			sql := "select /*+ stream_agg() */ g, " + agg + "(ts) from skip_timestamp group by g"
			require.NotContains(t, explain(sql), "skip scan:true", sql)
		}
	})
	for _, sql := range []string{
		"select /*+ stream_agg() */ g from skip_idx where n > 0 group by g",
		"select /*+ stream_agg() */ g from skip_idx where g > 0 group by g",
		"select /*+ stream_agg() */ n from skip_idx group by n",
		"select /*+ stream_agg() */ g, min(n), max(n) from skip_idx group by g",
		"select /*+ stream_agg() */ a, b, min(d) from skip_nullable group by a, b",
		"select /*+ stream_agg() */ a, b, min(c), min(d) from skip_nullable group by a, b",
		"select /*+ stream_agg() */ b, c from skip_nullable group by b, c",
		"select /*+ stream_agg() */ g, count(*) from skip_idx group by g",
		"select /*+ stream_agg() */ a.g from skip_idx a join skip_idx b on a.g=b.g group by a.g",
		"select /*+ stream_agg() */ g from skip_pseudo group by g",
	} {
		require.NotContains(t, explain(sql), "skip scan:true", sql)
	}
	tk.MustExec("set tidb_opt_stream_agg_cost_factor = 10000")
	plan = explain("select g from skip_pk group by g")
	require.Contains(t, plan, "HashAgg")
	require.NotContains(t, plan, "skip scan:true")
}

func TestSkipScanHints(t *testing.T) {
	tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
	tk.MustExec("use test")
	tk.MustExec("set sql_mode = 'ONLY_FULL_GROUP_BY'")
	tk.MustExec("set tidb_opt_enable_skip_scan = ON")
	tk.MustExec("create table skip_hints (g int, n int, primary key(g, n) clustered, key idx(g, n), key wrong_idx(n, g))")
	values := make([]string, 0, 120)
	for i := range 120 {
		values = append(values, fmt.Sprintf("(%d,%d)", i%3, i))
	}
	tk.MustExec("insert into skip_hints values " + strings.Join(values, ","))
	tk.MustExec("analyze table skip_hints")

	t.Run("partitioned index availability", func(t *testing.T) {
		defaultPruneMode := tk.MustQuery("select @@tidb_partition_prune_mode").Rows()[0][0].(string)
		t.Cleanup(func() {
			tk.MustExec("set tidb_partition_prune_mode = '" + defaultPruneMode + "', tidb_opt_use_invisible_indexes = default")
		})
		tk.MustExec("create table skip_partitioned (g int, n int, key idx(g, n) invisible, unique key global_idx(n) global) partition by hash(g) partitions 2")
		tk.MustExec("insert into skip_partitioned select g, n from skip_hints")
		tk.MustExec("analyze table skip_partitioned")
		explain := func(index string) string {
			t.Helper()
			return tk.MustQuery("explain format='brief' select /*+ skip_scan(s, " + index + ") */ g, n from skip_partitioned s").String()
		}
		warnings := func() string {
			t.Helper()
			return tk.MustQuery("show warnings").String()
		}
		const unavailable = "is inapplicable because the named index is unavailable"
		for _, tc := range []struct{ mode, operator string }{
			{"static", "PartitionUnion"},
			{"dynamic", "partition:all"},
		} {
			t.Run(tc.mode, func(t *testing.T) {
				tk.MustExec("set tidb_partition_prune_mode = '" + tc.mode + "', tidb_opt_use_invisible_indexes = OFF")
				plan := explain("idx")
				require.Contains(t, plan, tc.operator)
				require.Equal(t, 1, strings.Count(warnings(), "skip_scan(test.s, idx) "+unavailable))

				tk.MustExec("set tidb_opt_use_invisible_indexes = ON")
				explain("idx")
				require.NotContains(t, warnings(), "skip_scan")
			})
		}
		t.Run("unavailable in both static partitions", func(t *testing.T) {
			tk.MustExec("set tidb_partition_prune_mode = 'static'")
			require.Contains(t, explain("global_idx"), "PartitionUnion")
			require.Equal(t, 1, strings.Count(warnings(), "skip_scan(test.s, global_idx) "+unavailable))
		})
	})

	const query = " g, min(n) from skip_hints group by g"
	explain := func(hints string) string {
		t.Helper()
		return tk.MustQuery("explain format='brief' select " + hints + query).String()
	}
	warnings := func() string {
		t.Helper()
		return tk.MustQuery("show warnings").String()
	}

	tk.MustExec("set tidb_opt_index_scan_cost_factor=1000")
	require.Contains(t, explain("/*+ stream_agg() */"), "TableFullScan")
	tk.MustExec("set tidb_opt_stream_agg_cost_factor=10000")
	plan := explain("/*+ skip_scan(skip_hints, idx) */")
	require.Contains(t, plan, "index:idx")
	require.Contains(t, plan, "skip scan:true")
	require.NotContains(t, warnings(), "skip_scan")

	plan = explain("/*+ skip_scan(skip_hints, wrong_idx) */")
	require.Contains(t, plan, "HashAgg")
	require.NotContains(t, plan, "skip scan:true")
	require.Contains(t, warnings(), "skip_scan is inapplicable because the index cannot match the skip scan query pattern")

	tk.MustExec("set tidb_opt_stream_agg_cost_factor=default")
	plan = explain("/*+ stream_agg() skip_scan(skip_hints, missing) */")
	require.Contains(t, plan, "TableFullScan")
	require.Contains(t, plan, "skip scan:true")
	require.Contains(t, warnings(), "skip_scan(test.skip_hints, missing) is inapplicable because the named index is unavailable")
	for _, hint := range []string{"no_skip_scan()", "no_skip_scan(skip_hints)", "no_skip_scan(skip_hints, primary, idx)"} {
		require.NotContains(t, explain("/*+ stream_agg() "+hint+" */"), "skip scan:true", hint)
	}
	tk.MustExec("set tidb_opt_index_scan_cost_factor=0.001")
	plan = explain("/*+ stream_agg() no_skip_scan(skip_hints, primary) */")
	require.Contains(t, plan, "IndexFullScan")
	require.Contains(t, plan, "skip scan:true")
	tk.MustExec("set tidb_opt_index_scan_cost_factor=1000")
	plan = explain("/*+ stream_agg() skip_scan(skip_hints, idx) no_skip_scan() */")
	require.Contains(t, plan, "TableFullScan")
	require.NotContains(t, plan, "skip scan:true")
	require.Contains(t, warnings(), "skip_scan(test.skip_hints, idx) conflicts with no_skip_scan()")
	plan = explain("/*+ stream_agg() skip_scan(skip_hints, idx) skip_scan(skip_hints, primary) */")
	require.Contains(t, plan, "TableFullScan")
	require.Contains(t, warnings(), "conflicting SKIP_SCAN")

	t.Run("Skip Scan hint scope conflicts", func(t *testing.T) {
		baseline := explain("/*+ stream_agg() */")
		for _, disable := range []string{"no_skip_scan(skip_hints)", "no_skip_scan(skip_hints, idx, wrong_idx)"} {
			require.Equal(t, baseline, explain("/*+ stream_agg() skip_scan(skip_hints, idx) "+disable+" */"))
			require.Contains(t, warnings(), "skip_scan(test.skip_hints, idx) conflicts with no_skip_scan(test.skip_hints")
		}
		disjoint := explain("/*+ stream_agg() skip_scan(skip_hints, idx) no_skip_scan(skip_hints, primary) */")
		require.Contains(t, disjoint, "index:idx")
		require.Contains(t, disjoint, "skip scan:true")

		outerDisable := "explain format='brief' select /*+ no_skip_scan() */ * from"
		innerForce := " (select /*+ stream_agg() skip_scan(skip_hints, idx) */" + query + ") q"
		plan := tk.MustQuery(outerDisable + innerForce).String()
		require.NotContains(t, plan, "skip scan:true")
	})

	plan = tk.MustQuery("explain format='brief' select /*+ skip_scan(s, idx) */ g, max(n) from skip_hints s group by g order by g").String()
	require.Contains(t, plan, "index:idx")
	require.Contains(t, plan, "skip scan:true")
	require.Contains(t, plan, "keep order:true, desc")
	require.Contains(t, plan, "Sort")
	require.NotContains(t, warnings(), "skip_scan")
	plan = tk.MustQuery("explain format='brief' select /*+ skip_scan(s, idx) */ g, max(n) from skip_hints s group by g order by g limit 1").String()
	require.Contains(t, plan, "index:idx")
	require.Contains(t, plan, "skip scan:true")
	require.NotContains(t, warnings(), "skip_scan")

	t.Run("continue alternative rounds after applying hint", func(t *testing.T) {
		t.Cleanup(func() { tk.MustExec("set tidb_opt_enable_alternative_logical_plans=default") })
		const sql = "select q.g, q.n from (select /*+ skip_scan(skip_hints, idx) */ g, min(n) as n " +
			"from skip_hints group by g) q cross join (select 1 as x) d order by q.g limit 1000"
		tk.MustExec("set tidb_opt_enable_alternative_logical_plans=off")
		plan := tk.MustQuery("explain format='brief' " + sql).String()
		require.Contains(t, plan, "index:idx")
		require.Contains(t, plan, "skip scan:true")
		tk.MustExec("set tidb_opt_enable_alternative_logical_plans=on")
		const roundHook = "github.com/pingcap/tidb/pkg/planner/failIfAlternativeLogicalPlanRoundTriggered"
		require.NoError(t, failpoint.Enable(roundHook, fmt.Sprintf("return(%q)", "order-aware-reorder:"+sql)))
		t.Cleanup(func() { require.NoError(t, failpoint.Disable(roundHook)) })
		require.ErrorContains(t, tk.ExecToErr(sql), "unexpected alternative logical plan round")
	})

	t.Run("conflicting index hints", func(t *testing.T) {
		baseline := explain("/*+ stream_agg() */")
		for _, tc := range []struct{ hints, warning string }{
			{"skip_scan(skip_hints, idx) use_index(skip_hints, wrong_idx)", "skip_scan(test.skip_hints, idx) conflicts with use_index(test.skip_hints, wrong_idx)"},
			{"force_index(skip_hints, wrong_idx) skip_scan(skip_hints, idx)", "skip_scan(test.skip_hints, idx) conflicts with force_index(test.skip_hints, wrong_idx)"},
			{"skip_scan(skip_hints, primary) ignore_index(skip_hints, primary)", "skip_scan(test.skip_hints, primary) conflicts with ignore_index(test.skip_hints, primary)"},
		} {
			require.Equal(t, baseline, explain("/*+ stream_agg() "+tc.hints+" */"), tc.hints)
			require.Contains(t, warnings(), tc.warning)
		}
		plan := explain("/*+ skip_scan(skip_hints, idx) use_index(skip_hints, idx, wrong_idx) */")
		require.Contains(t, plan, "index:idx")
		require.Contains(t, plan, "skip scan:true")
		require.NotContains(t, warnings(), "skip_scan")
		plan = explain("/*+ stream_agg() skip_scan(skip_hints, idx) use_index(skip_hints, id) */")
		require.Equal(t, baseline, plan)
		require.Contains(t, warnings(), "skip_scan(test.skip_hints, idx) conflicts with use_index(test.skip_hints, id)")
	})

	t.Run("grouping order", func(t *testing.T) {
		tk.MustExec("set tidb_opt_index_scan_cost_factor=default")
		t.Cleanup(func() { tk.MustExec("set tidb_opt_index_scan_cost_factor=1000") })
		tk.MustExec("create table skip_order(a int, b int, c int, d int, " +
			"key idx_ab(a,b,c), key idx_ba(b,a,c), key idx_gap(b,a,d,c), key idx_wrong(a,c,b))")
		tk.MustExec("insert into skip_order select g, n % 5, n, n % 2 from skip_hints")
		tk.MustExec("analyze table skip_order")
		ordered := func(hint, agg, orderBy string) string {
			t.Helper()
			return tk.MustQuery("explain format='brief' select /*+ stream_agg() " + hint + " */ a,b," + agg +
				"(c) from skip_order group by a,b" + orderBy).String()
		}
		for _, index := range []string{"idx_ab", "idx_ba"} {
			for _, hint := range []string{"use_index", "skip_scan"} {
				plan := ordered(hint+"(skip_order, "+index+")", "min", "")
				require.Contains(t, plan, "StreamAgg")
				require.Contains(t, plan, "index:"+index+"(")
				require.Contains(t, plan, "skip scan:true, prefix column count:2")
				require.NotContains(t, warnings(), "skip_scan")
			}
		}
		plan := ordered("use_index(skip_order, idx_gap)", "min", "")
		require.Contains(t, plan, "StreamAgg")
		require.Contains(t, plan, "IndexFullScan")
		require.Contains(t, plan, "index:idx_gap(")
		require.Contains(t, plan, "keep order:true")
		require.NotContains(t, plan, "skip scan:true")
		require.NotContains(t, ordered("use_index(skip_order, idx_wrong)", "min", ""), "skip scan:true")
		for _, index := range []string{"idx_gap", "idx_wrong"} {
			plan := ordered("skip_scan(skip_order, "+index+")", "min", "")
			for _, line := range strings.Split(plan, "\n") {
				if strings.Contains(line, "index:"+index+"(") {
					require.NotContains(t, line, "skip scan:true")
				}
			}
			require.Contains(t, warnings(), "skip_scan is inapplicable because the index cannot match the skip scan query pattern")
		}

		plan = ordered("use_index(skip_order, idx_ba)", "max", " order by b desc,a desc")
		require.Contains(t, plan, "index:idx_ba(")
		require.Contains(t, plan, "keep order:true, desc")
		require.Contains(t, plan, "skip scan:true, prefix column count:2")
		plan = ordered("use_index(skip_order, idx_ba)", "max", " order by b,a")
		if strings.Contains(plan, "skip scan:true") {
			require.Contains(t, plan, "keep order:true, desc")
			require.Contains(t, plan, "Sort")
		}
	})

	t.Run("removed data source", func(t *testing.T) {
		for _, predicate := range []string{"false", "g = 1 and g = 2"} {
			plan := tk.MustQuery("explain format='brief' select /*+ skip_scan(s, idx) */ g from skip_hints as s where " + predicate).String()
			require.Contains(t, plan, "TableDual", predicate)
			require.NotContains(t, warnings(), "skip_scan", predicate)
		}
	})

	t.Run("honor hint without estimated row reduction", func(t *testing.T) {
		tk.MustExec("create table skip_unique_group(a int, n int, key idx(a,n))")
		tk.MustExec("insert into skip_unique_group select n, g from skip_hints")
		tk.MustExec("analyze table skip_unique_group")
		plan := tk.MustQuery("explain format='brief' select /*+ skip_scan(s, idx) */ a,min(n) from skip_unique_group s group by a").String()
		require.Regexp(t, `IndexFullScan[[:space:]]+120[.]00[[:space:]]`, plan)
		require.Contains(t, plan, "index:idx(a, n)")
		require.Contains(t, plan, "skip scan:true, prefix column count:1")
		require.NotContains(t, warnings(), "skip_scan")
	})

	const inner = " (select /*+ stream_agg() skip_scan(skip_hints, primary) */" + query + ") q"
	require.Contains(t, tk.MustQuery("explain format='brief' select * from"+inner).String(), "skip scan:true")
	const innerWithoutHint = " (select /*+ stream_agg() */" + query + ") q"
	require.NotContains(t, tk.MustQuery("explain format='brief' select /*+ no_skip_scan() */ * from"+innerWithoutHint).String(), "skip scan:true")
	require.Contains(t, tk.MustQuery("explain format='brief' select /*+ no_skip_scan(skip_hints) */ * from"+inner).String(), "skip scan:true")

	tk.MustExec("set tidb_opt_enable_skip_scan=OFF")
	require.NotContains(t, explain("/*+ skip_scan(skip_hints, idx) */"), "skip scan:true")
	require.NotContains(t, warnings(), "skip_scan")

	tk.MustExec("set tidb_opt_enable_skip_scan=ON")
	for _, hint := range []string{"skip_scan(skip_hints)", "skip_scan(skip_hints, idx, primary)"} {
		require.Contains(t, explain("/*+ stream_agg() "+hint+" */"), "TableFullScan")
		require.Contains(t, warnings(), "specify exactly one index")
	}

	t.Run("pruned index falls back", func(t *testing.T) {
		tk.MustExec("set tidb_opt_index_prune_threshold=1, tidb_opt_index_scan_cost_factor=0.001")
		t.Cleanup(func() {
			tk.MustExec("set tidb_opt_index_prune_threshold=default, tidb_opt_index_scan_cost_factor=1000")
		})
		tk.MustExec("create table skip_prune(g int, n int, a int, b int, key idx1(g, n, a), key idx2(g, n, b))")
		tk.MustExec("insert into skip_prune select g, n, n, n from skip_hints")
		tk.MustExec("analyze table skip_prune")
		const pruneHook = "github.com/pingcap/tidb/pkg/planner/core/rule/InjectCheckForIndexPrune"
		var sawPruning, keptNamedIndex bool
		require.NoError(t, failpoint.EnableCall(pruneHook, func(paths []*util.AccessPath) {
			for _, path := range paths {
				if path.Index == nil {
					continue
				}
				sawPruning = sawPruning || path.Index.Name.L == "idx1"
				keptNamedIndex = keptNamedIndex || path.Index.Name.L == "idx2"
			}
		}))
		t.Cleanup(func() { require.NoError(t, failpoint.Disable(pruneHook)) })
		pruneExplain := func(hint string) string {
			return tk.MustQuery("explain format='brief' select /*+ stream_agg() " + hint + " */ g, min(n) from skip_prune group by g").String()
		}
		baseline := pruneExplain("")
		require.Contains(t, baseline, "index:idx1")
		require.Contains(t, baseline, "skip scan:true")
		sawPruning, keptNamedIndex = false, false
		const hint = "skip_scan(skip_prune, idx2)"
		tk.MustExec("set tidb_opt_enable_skip_scan=OFF")
		planWithoutSkipScan := pruneExplain(hint)
		require.NotContains(t, planWithoutSkipScan, "skip scan:true")
		require.NotContains(t, warnings(), "skip_scan")
		tk.MustExec("set tidb_opt_enable_skip_scan=ON")
		sawPruning, keptNamedIndex = false, false
		plan := pruneExplain(hint)
		require.True(t, sawPruning)
		require.False(t, keptNamedIndex)
		require.Equal(t, baseline, plan)
		require.Equal(t, 1, strings.Count(warnings(), "skip_scan is inapplicable because the named index is missing from the remaining access paths"))

		tk.MustExec("set tidb_opt_index_prune_threshold=-1")
		plan = pruneExplain(hint)
		require.Contains(t, plan, "index:idx2")
		require.Contains(t, plan, "skip scan:true")
		require.NotContains(t, warnings(), "skip_scan")
	})

	tk.MustExec("set tidb_enable_prepared_plan_cache=ON")
	tk.MustExec("prepare forced_scan from 'select /*+ skip_scan(skip_hints, idx) */" + query + "'")
	tk.MustExec("prepare missing_scan from 'select /*+ skip_scan(skip_hints, missing) */" + query + "'")
	tk.MustExec("prepare wrong_scan from 'select /*+ stream_agg() skip_scan(skip_hints, wrong_idx) */" + query + "'")
	checkPreparedSkipScan := func(enabled bool, fromCache bool) {
		t.Helper()
		tk.MustQuery("execute forced_scan").Sort().Check(testkit.Rows("0 0", "1 1", "2 2"))
		require.Equal(t, fromCache, tk.Session().GetSessionVars().FoundInPlanCache)
		plan := tk.Session().ShowProcess().Plan.(base.Plan)
		var foundSkipScan bool
		for _, op := range core.FlattenPhysicalPlan(plan, false).Main {
			if scan, ok := op.Origin.(*physicalop.PhysicalIndexScan); ok && scan.Index.Name.L == "idx" && scan.SkipScan {
				foundSkipScan = true
			}
		}
		require.Equal(t, enabled, foundSkipScan)
	}
	checkPreparedSkipScan(true, false)
	checkPreparedSkipScan(true, true)
	tk.MustExec("set tidb_opt_enable_skip_scan=OFF")
	checkPreparedSkipScan(false, false)
	tk.MustExec("set tidb_opt_enable_skip_scan=ON")
	checkPreparedSkipScan(true, true)
	t.Run("warnings on plan cache miss", func(t *testing.T) {
		for _, tc := range []struct{ statement, warning string }{
			{"missing_scan", "skip_scan(test.skip_hints, missing)"},
			{"wrong_scan", "skip_scan is inapplicable because the index cannot match the skip scan query pattern"},
		} {
			tk.MustQuery("execute " + tc.statement).Sort().Check(testkit.Rows("0 0", "1 1", "2 2"))
			require.False(t, tk.Session().GetSessionVars().FoundInPlanCache)
			require.Contains(t, warnings(), tc.warning)
			tk.MustQuery("execute " + tc.statement).Sort().Check(testkit.Rows("0 0", "1 1", "2 2"))
			require.True(t, tk.Session().GetSessionVars().FoundInPlanCache)
			require.NotContains(t, warnings(), tc.warning)
		}
	})
}

func TestEncodeDecodePlan(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1,t2")
	tk.MustExec("create table t1 (a int key,b int,c int, index (b));")
	tk.MustExec("create table tp (a int ,b int,c int) partition by hash(b) partitions 5;")
	tk.MustExec("set tidb_enable_collect_execution_info=1;")
	tk.MustExec("set tidb_partition_prune_mode='static';")

	tk.Session().GetSessionVars().PlanID.Store(0)
	getPlanTree := func() (str1, str2 string) {
		info := tk.Session().ShowProcess()
		require.NotNil(t, info)
		p, ok := info.Plan.(base.Plan)
		require.True(t, ok)
		encodeStr := core.EncodePlan(p)
		planTree, err := plancodec.DecodePlan(encodeStr)
		require.NoError(t, err)

		// test the new encoding method
		flat := core.FlattenPhysicalPlan(p, true)
		newEncodeStr := core.EncodeFlatPlan(flat)
		newPlanTree, err := plancodec.DecodePlan(newEncodeStr)
		require.NoError(t, err)

		return planTree, newPlanTree
	}
	tk.MustExec("select max(a) from t1 where a>0;")
	planTree, newplanTree := getPlanTree()
	require.Contains(t, planTree, "time")
	require.Contains(t, planTree, "loops")
	require.Contains(t, newplanTree, "time")
	require.Contains(t, newplanTree, "loops")

	tk.MustExec("prepare stmt from \"select max(a) from t1 where a > ?\";")
	tk.MustExec("set @a = 1;")
	tk.MustExec("execute stmt using @a;")
	planTree, newplanTree = getPlanTree()
	require.Empty(t, planTree)
	require.Empty(t, newplanTree)

	tk.MustExec("insert into t1 values (1,1,1), (2,2,2);")
	planTree, newplanTree = getPlanTree()
	require.Contains(t, planTree, "Insert")
	require.Contains(t, planTree, "time")
	require.Contains(t, planTree, "loops")
	require.Contains(t, newplanTree, "Insert")
	require.Contains(t, newplanTree, "time")
	require.Contains(t, newplanTree, "loops")

	tk.MustExec("update t1 set b = 3 where c = 1;")
	planTree, newplanTree = getPlanTree()
	require.Contains(t, planTree, "Update")
	require.Contains(t, planTree, "time")
	require.Contains(t, planTree, "loops")
	require.Contains(t, newplanTree, "Update")
	require.Contains(t, newplanTree, "time")
	require.Contains(t, newplanTree, "loops")

	tk.MustExec("delete from t1 where b = 3;")
	planTree, newplanTree = getPlanTree()
	require.Contains(t, planTree, "Delete")
	require.Contains(t, planTree, "time")
	require.Contains(t, planTree, "loops")
	require.Contains(t, newplanTree, "Delete")
	require.Contains(t, newplanTree, "time")
	require.Contains(t, newplanTree, "loops")

	tk.MustExec("with cte(a) as (select 1) select * from cte")
	planTree, newplanTree = getPlanTree()
	require.Contains(t, planTree, "Projection_7")
	require.Contains(t, planTree, "1->Column#3")
	require.Contains(t, planTree, "time")
	require.Contains(t, planTree, "loops")
	require.Contains(t, newplanTree, "Projection_7")
	require.Contains(t, newplanTree, "1->Column#3")
	require.Contains(t, newplanTree, "time")
	require.Contains(t, newplanTree, "loops")

	tk.MustExec("with cte(a) as (select 2) select * from cte")
	planTree, newplanTree = getPlanTree()
	require.Contains(t, planTree, "Projection_7")
	require.Contains(t, planTree, "2->Column#3")
	require.Contains(t, planTree, "time")
	require.Contains(t, planTree, "loops")
	require.Contains(t, newplanTree, "Projection_7")
	require.Contains(t, newplanTree, "2->Column#3")
	require.Contains(t, newplanTree, "time")
	require.Contains(t, newplanTree, "loops")

	tk.MustExec("select * from tp")
	planTree, newplanTree = getPlanTree()
	require.Contains(t, planTree, "PartitionUnion")
	require.Contains(t, newplanTree, "PartitionUnion")

	tk.MustExec("select row_number() over (partition by c) from t1;")
	planTree, newplanTree = getPlanTree()
	require.Contains(t, planTree, "Shuffle")
	require.Contains(t, planTree, "ShuffleReceiver")
	require.Contains(t, newplanTree, "Shuffle")
	require.Contains(t, newplanTree, "ShuffleReceiver")
}

func TestNormalizedDigest(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1,t2,t3,t4, bmsql_order_line, bmsql_district,bmsql_stock")
	tk.MustExec("create table t1 (a int key,b int,c int, index (b));")
	tk.MustExec("create table t2 (a int key,b int,c int, index (b));")
	tk.MustExec("create table t3 (a int, b int, index(a)) partition by range(a) (partition p0 values less than (10),partition p1 values less than MAXVALUE);")
	tk.MustExec("create table t4 (a int key,b int) partition by hash(a) partitions 2;")
	tk.MustExec(`CREATE TABLE  bmsql_order_line  (
	   ol_w_id  int(11) NOT NULL,
	   ol_d_id  int(11) NOT NULL,
	   ol_o_id  int(11) NOT NULL,
	   ol_number  int(11) NOT NULL,
	   ol_i_id  int(11) NOT NULL,
	   ol_delivery_d  timestamp NULL DEFAULT NULL,
	   ol_amount  decimal(6,2) DEFAULT NULL,
	   ol_supply_w_id  int(11) DEFAULT NULL,
	   ol_quantity  int(11) DEFAULT NULL,
	   ol_dist_info  char(24) DEFAULT NULL,
	  PRIMARY KEY ( ol_w_id , ol_d_id , ol_o_id , ol_number ) NONCLUSTERED
	);`)
	tk.MustExec(`CREATE TABLE  bmsql_district  (
	   d_w_id  int(11) NOT NULL,
	   d_id  int(11) NOT NULL,
	   d_ytd  decimal(12,2) DEFAULT NULL,
	   d_tax  decimal(4,4) DEFAULT NULL,
	   d_next_o_id  int(11) DEFAULT NULL,
	   d_name  varchar(10) DEFAULT NULL,
	   d_street_1  varchar(20) DEFAULT NULL,
	   d_street_2  varchar(20) DEFAULT NULL,
	   d_city  varchar(20) DEFAULT NULL,
	   d_state  char(2) DEFAULT NULL,
	   d_zip  char(9) DEFAULT NULL,
	  PRIMARY KEY ( d_w_id , d_id ) NONCLUSTERED
	);`)
	tk.MustExec(`CREATE TABLE  bmsql_stock  (
	   s_w_id  int(11) NOT NULL,
	   s_i_id  int(11) NOT NULL,
	   s_quantity  int(11) DEFAULT NULL,
	   s_ytd  int(11) DEFAULT NULL,
	   s_order_cnt  int(11) DEFAULT NULL,
	   s_remote_cnt  int(11) DEFAULT NULL,
	   s_data  varchar(50) DEFAULT NULL,
	   s_dist_01  char(24) DEFAULT NULL,
	   s_dist_02  char(24) DEFAULT NULL,
	   s_dist_03  char(24) DEFAULT NULL,
	   s_dist_04  char(24) DEFAULT NULL,
	   s_dist_05  char(24) DEFAULT NULL,
	   s_dist_06  char(24) DEFAULT NULL,
	   s_dist_07  char(24) DEFAULT NULL,
	   s_dist_08  char(24) DEFAULT NULL,
	   s_dist_09  char(24) DEFAULT NULL,
	   s_dist_10  char(24) DEFAULT NULL,
	  PRIMARY KEY ( s_w_id , s_i_id ) NONCLUSTERED
	);`)

	err := failpoint.Enable("github.com/pingcap/tidb/pkg/planner/mockRandomPlanID", "return(true)")
	require.NoError(t, err)
	defer func() {
		err = failpoint.Disable("github.com/pingcap/tidb/pkg/planner/mockRandomPlanID")
		require.NoError(t, err)
	}()

	normalizedDigestCases := []struct {
		sql1   string
		sql2   string
		isSame bool
	}{
		{
			sql1:   "select * from t1;",
			sql2:   "select * from t2;",
			isSame: false,
		},
		{ // test for tableReader and tableScan.
			sql1:   "select * from t1 where a<1",
			sql2:   "select * from t1 where a<2",
			isSame: true,
		},
		{
			sql1:   "select * from t1 where a<1",
			sql2:   "select * from t1 where a=2",
			isSame: false,
		},
		{ // test for point get.
			sql1:   "select * from t1 where a=3",
			sql2:   "select * from t1 where a=2",
			isSame: true,
		},
		{ // test for indexLookUp.
			sql1:   "select * from t1 use index(b) where b=3",
			sql2:   "select * from t1 use index(b) where b=1",
			isSame: true,
		},
		{ // test for indexReader.
			sql1:   "select a+1,b+2 from t1 use index(b) where b=3",
			sql2:   "select a+2,b+3 from t1 use index(b) where b=2",
			isSame: true,
		},
		{ // test for merge join.
			sql1:   "SELECT /*+ TIDB_SMJ(t1, t2) */ * from t1, t2 where t1.a = t2.a and t1.c>1;",
			sql2:   "SELECT /*+ TIDB_SMJ(t1, t2) */ * from t1, t2 where t1.a = t2.a and t1.c>2;",
			isSame: true,
		},
		{ // test for indexLookUpJoin.
			sql1:   "SELECT /*+ TIDB_INLJ(t1, t2) */ * from t1, t2 where t1.a = t2.a and t1.c>1;",
			sql2:   "SELECT /*+ TIDB_INLJ(t1, t2) */ * from t1, t2 where t1.a = t2.a and t1.c>3;",
			isSame: true,
		},
		{ // test for hashJoin.
			sql1:   "SELECT /*+ TIDB_HJ(t1, t2) */ * from t1, t2 where t1.a = t2.a and t1.c>1;",
			sql2:   "SELECT /*+ TIDB_HJ(t1, t2) */ * from t1, t2 where t1.a = t2.a and t1.c>3;",
			isSame: true,
		},
		{ // test for diff join.
			sql1:   "SELECT /*+ TIDB_HJ(t1, t2) */ * from t1, t2 where t1.a = t2.a and t1.c>1;",
			sql2:   "SELECT /*+ TIDB_INLJ(t1, t2) */ * from t1, t2 where t1.a = t2.a and t1.c>3;",
			isSame: false,
		},
		{ // test for diff join.
			sql1:   "SELECT /*+ TIDB_INLJ(t1, t2) */ * from t1, t2 where t1.a = t2.a and t1.c>1;",
			sql2:   "SELECT /*+ TIDB_SMJ(t1, t2) */ * from t1, t2 where t1.a = t2.a and t1.c>3;",
			isSame: false,
		},
		{ // test for apply.
			sql1:   "select * from t1 where t1.b > 0 and  t1.a in (select sum(t2.b) from t2 where t2.a=t1.a and t2.b is not null and t2.c >1)",
			sql2:   "select * from t1 where t1.b > 1 and  t1.a in (select sum(t2.b) from t2 where t2.a=t1.a and t2.b is not null and t2.c >0)",
			isSame: true,
		},
		{ // test for apply.
			sql1:   "select * from t1 where t1.b > 0 and  t1.a in (select sum(t2.b) from t2 where t2.a=t1.a and t2.b is not null and t2.c >1)",
			sql2:   "select * from t1 where t1.b > 1 and  t1.a in (select sum(t2.b) from t2 where t2.a=t1.a and t2.b is not null)",
			isSame: false,
		},
		{ // test for topN.
			sql1:   "SELECT * from t1 where a!=1 order by c limit 1",
			sql2:   "SELECT * from t1 where a!=2 order by c limit 2",
			isSame: true,
		},
		{ // test for union
			sql1:   "select count(1) as num,a from t1 where a=1 group by a union select count(1) as num,a from t1 where a=3 group by a;",
			sql2:   "select count(1) as num,a from t1 where a=2 group by a union select count(1) as num,a from t1 where a=4 group by a;",
			isSame: true,
		},
		{ // test for tablescan partition
			sql1:   "select * from t3 where a=5",
			sql2:   "select * from t3 where a=15",
			isSame: true,
		},
		{ // test for point get partition
			sql1:   "select * from t4 where a=4",
			sql2:   "select * from t4 where a=30",
			isSame: true,
		},
		{
			sql1: `SELECT  COUNT(*) AS low_stock
					FROM
					(
						SELECT  *
						FROM bmsql_stock
						WHERE s_w_id = 1
						AND s_quantity < 2
						AND s_i_id IN ( SELECT /*+ TIDB_INLJ(bmsql_order_line) */ ol_i_id FROM bmsql_district JOIN bmsql_order_line ON ol_w_id = d_w_id AND ol_d_id = d_id AND ol_o_id >= d_next_o_id - 20 AND ol_o_id < d_next_o_id WHERE d_w_id = 1 AND d_id = 2 )
					) AS L;`,
			sql2: `SELECT  COUNT(*) AS low_stock
					FROM
					(
						SELECT  *
						FROM bmsql_stock
						WHERE s_w_id = 5
						AND s_quantity < 6
						AND s_i_id IN ( SELECT /*+ TIDB_INLJ(bmsql_order_line) */ ol_i_id FROM bmsql_district JOIN bmsql_order_line ON ol_w_id = d_w_id AND ol_d_id = d_id AND ol_o_id >= d_next_o_id - 70 AND ol_o_id < d_next_o_id WHERE d_w_id = 5 AND d_id = 6 )
					) AS L;`,
			isSame: true,
		},
	}
	for _, testCase := range normalizedDigestCases {
		testNormalizeDigest(tk, t, testCase.sql1, testCase.sql2, testCase.isSame)
	}
}

func testNormalizeDigest(tk *testkit.TestKit, t *testing.T, sql1, sql2 string, isSame bool) {
	tk.MustQuery(sql1)
	info := tk.Session().ShowProcess()
	require.NotNil(t, info)
	physicalPlan, ok := info.Plan.(base.PhysicalPlan)
	require.True(t, ok)
	normalized1, digest1 := core.NormalizePlan(physicalPlan)

	// test the new normalization code
	flat := core.FlattenPhysicalPlan(physicalPlan, false)
	newNormalized, newPlanDigest := core.NormalizeFlatPlan(flat)
	require.Equal(t, digest1, newPlanDigest)
	require.Equal(t, normalized1, newNormalized)

	tk.MustQuery(sql2)
	info = tk.Session().ShowProcess()
	require.NotNil(t, info)
	physicalPlan, ok = info.Plan.(base.PhysicalPlan)
	require.True(t, ok)
	normalized2, digest2 := core.NormalizePlan(physicalPlan)

	// test the new normalization code
	flat = core.FlattenPhysicalPlan(physicalPlan, false)
	newNormalized, newPlanDigest = core.NormalizeFlatPlan(flat)
	require.Equal(t, digest2, newPlanDigest)
	require.Equal(t, normalized2, newNormalized)

	comment := fmt.Sprintf("sql1: %v, sql2: %v\n%v !=\n%v\n", sql1, sql2, normalized1, normalized2)
	if isSame {
		require.Equal(t, normalized1, normalized2, comment)
		require.Equal(t, digest1.String(), digest2.String(), comment)
	} else {
		require.NotEqual(t, normalized1, normalized2, comment)
		require.NotEqual(t, digest1.String(), digest2.String(), comment)
	}
}

func TestExplainFormatHintRecoverableForTiFlashReplica(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a int)")
	// Create virtual `tiflash` replica info.
	is := dom.InfoSchema()
	tblInfo, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tblInfo.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{
		Count:     1,
		Available: true,
	}

	rows := tk.MustQuery("explain select * from t").Rows()
	require.Equal(t, rows[len(rows)-1][2], "mpp[tiflash]")

	rows = tk.MustQuery("explain format='hint' select * from t").Rows()
	require.Equal(t, rows[0][0], "read_from_storage(@`sel_1` tiflash[`test`.`t`])")

	hints := tk.MustQuery("explain format='hint' select * from t;").Rows()[0][0]
	rows = tk.MustQuery(fmt.Sprintf("explain select /*+ %s */ * from t", hints)).Rows()
	require.Equal(t, rows[len(rows)-1][2], "mpp[tiflash]")
}

func BenchmarkDecodePlan(b *testing.B) {
	store := testkit.CreateMockStore(b)
	tk := testkit.NewTestKit(b, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (a varchar(10) key,b int);")
	tk.MustExec("set @@tidb_slow_log_threshold=200000")

	// generate SQL
	buf := bytes.NewBuffer(make([]byte, 0, 1024*1024*4))
	for i := range 50000 {
		if i > 0 {
			buf.WriteString(" union ")
		}
		buf.WriteString(fmt.Sprintf("select count(1) as num,a from t where a='%v' group by a", i))
	}
	query := buf.String()
	tk.Session().GetSessionVars().PlanID.Store(0)
	tk.MustExec(query)
	info := tk.Session().ShowProcess()
	require.NotNil(b, info)
	p, ok := info.Plan.(base.PhysicalPlan)
	require.True(b, ok)
	// TODO: optimize the encode plan performance when encode plan with runtimeStats
	tk.Session().GetSessionVars().StmtCtx.RuntimeStatsColl = nil
	encodedPlanStr := core.EncodePlan(p)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := plancodec.DecodePlan(encodedPlanStr)
		require.NoError(b, err)
	}
}

func BenchmarkEncodePlan(b *testing.B) {
	store := testkit.CreateMockStore(b)
	tk := testkit.NewTestKit(b, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists th")
	tk.MustExec(`set @@tidb_partition_prune_mode='` + string(variable.Static) + `'`)
	tk.MustExec("create table th (i int, a int,b int, c int, index (a)) partition by hash (a) partitions 8192;")
	tk.MustExec("set @@tidb_slow_log_threshold=200000")

	query := "select count(*) from th t1 join th t2 join th t3 join th t4 join th t5 join th t6 where t1.i=t2.a and t1.i=t3.i and t3.i=t4.i and t4.i=t5.i and t5.i=t6.i"
	tk.Session().GetSessionVars().PlanID.Store(0)
	tk.MustExec(query)
	info := tk.Session().ShowProcess()
	require.NotNil(b, info)
	p, ok := info.Plan.(base.PhysicalPlan)
	require.True(b, ok)
	tk.Session().GetSessionVars().StmtCtx.RuntimeStatsColl = nil
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		core.EncodePlan(p)
	}
}

func BenchmarkEncodeFlatPlan(b *testing.B) {
	store := testkit.CreateMockStore(b)
	tk := testkit.NewTestKit(b, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists th")
	tk.MustExec(`set @@tidb_partition_prune_mode='` + string(variable.Static) + `'`)
	tk.MustExec("create table th (i int, a int,b int, c int, index (a)) partition by hash (a) partitions 8192;")
	tk.MustExec("set @@tidb_slow_log_threshold=200000")

	query := "select count(*) from th t1 join th t2 join th t3 join th t4 join th t5 join th t6 where t1.i=t2.a and t1.i=t3.i and t3.i=t4.i and t4.i=t5.i and t5.i=t6.i"
	tk.Session().GetSessionVars().PlanID.Store(0)
	tk.MustExec(query)
	info := tk.Session().ShowProcess()
	require.NotNil(b, info)
	p, ok := info.Plan.(base.PhysicalPlan)
	require.True(b, ok)
	tk.Session().GetSessionVars().StmtCtx.RuntimeStatsColl = nil
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		flat := core.FlattenPhysicalPlan(p, false)
		core.EncodeFlatPlan(flat)
	}
}

func TestCopPaging(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("drop table if exists t")
	tk.MustExec("set session tidb_enable_paging = 1")
	tk.MustExec("create table t(id int, c1 int, c2 int, primary key (id), key i(c1))")
	defer tk.MustExec("drop table t")
	for i := range 1024 {
		tk.MustExec("insert into t values(?, ?, ?)", i, i, i)
	}
	tk.MustExec("analyze table t all columns")

	// limit 960 should go paging
	for range 10 {
		tk.MustQuery("explain format='plan_tree' select * from t force index(i) where id <= 1024 and c1 >= 0 and c1 <= 1024 and c2 in (2, 4, 6, 8) order by c1 limit 960").Check(testkit.Rows(
			"Limit root  offset:0, count:960",
			"└─IndexLookUp root  ",
			"  ├─Selection(Build) cop[tikv]  le(test.t.id, 1024)",
			"  │ └─IndexRangeScan cop[tikv] table:t, index:i(c1) range:[0,1024], keep order:true",
			"  └─Selection(Probe) cop[tikv]  in(test.t.c2, 2, 4, 6, 8)",
			"    └─TableRowIDScan cop[tikv] table:t keep order:false"))
	}

	// selection between limit and indexlookup, limit 960 should also go paging
	for range 10 {
		tk.MustQuery("explain format='plan_tree' select * from t force index(i) where mod(id, 2) > 0 and id <= 1024 and c1 >= 0 and c1 <= 1024 and c2 in (2, 4, 6, 8) order by c1 limit 960").Check(testkit.Rows(
			"Limit root  offset:0, count:960",
			"└─IndexLookUp root  ",
			"  ├─Selection(Build) cop[tikv]  gt(mod(test.t.id, 2), 0), le(test.t.id, 1024)",
			"  │ └─IndexRangeScan cop[tikv] table:t, index:i(c1) range:[0,1024], keep order:true",
			"  └─Selection(Probe) cop[tikv]  in(test.t.c2, 2, 4, 6, 8)",
			"    └─TableRowIDScan cop[tikv] table:t keep order:false"))
	}

	// limit 961 exceeds the threshold, it should not go paging
	for range 10 {
		tk.MustQuery("explain format='plan_tree' select * from t force index(i) where id <= 1024 and c1 >= 0 and c1 <= 1024 and c2 in (2, 4, 6, 8) order by c1 limit 961").Check(testkit.Rows(
			"Limit root  offset:0, count:961",
			"└─IndexLookUp root  ",
			"  ├─Selection(Build) cop[tikv]  le(test.t.id, 1024)",
			"  │ └─IndexRangeScan cop[tikv] table:t, index:i(c1) range:[0,1024], keep order:true",
			"  └─Selection(Probe) cop[tikv]  in(test.t.c2, 2, 4, 6, 8)",
			"    └─TableRowIDScan cop[tikv] table:t keep order:false"))
	}

	// selection between limit and indexlookup, limit 961 should not go paging too
	for range 10 {
		tk.MustQuery("explain format='plan_tree' select * from t force index(i) where mod(id, 2) > 0 and id <= 1024 and c1 >= 0 and c1 <= 1024 and c2 in (2, 4, 6, 8) order by c1 limit 961").Check(testkit.Rows(
			"Limit root  offset:0, count:961",
			"└─IndexLookUp root  ",
			"  ├─Selection(Build) cop[tikv]  gt(mod(test.t.id, 2), 0), le(test.t.id, 1024)",
			"  │ └─IndexRangeScan cop[tikv] table:t, index:i(c1) range:[0,1024], keep order:true",
			"  └─Selection(Probe) cop[tikv]  in(test.t.c2, 2, 4, 6, 8)",
			"    └─TableRowIDScan cop[tikv] table:t keep order:false"))
	}
}

func TestBuildFinalModeAggregation(t *testing.T) {
	aggSchemaBuilder := func(sctx base.PlanContext, aggFuncs []*aggregation.AggFuncDesc) *expression.Schema {
		schema := expression.NewSchema(make([]*expression.Column, 0, len(aggFuncs))...)
		for _, agg := range aggFuncs {
			newCol := &expression.Column{
				UniqueID: sctx.GetSessionVars().AllocPlanColumnID(),
				RetType:  agg.RetTp,
			}
			schema.Append(newCol)
		}
		return schema
	}
	isFinalAggMode := func(mode aggregation.AggFunctionMode) bool {
		return mode == aggregation.FinalMode || mode == aggregation.CompleteMode
	}
	checkResult := func(sctx base.PlanContext, aggFuncs []*aggregation.AggFuncDesc, groubyItems []expression.Expression) {
		for partialIsCop := range 2 {
			for isMPPTask := range 2 {
				partial, final, _ := physicalop.BuildFinalModeAggregation(sctx, &physicalop.AggInfo{
					AggFuncs:     aggFuncs,
					GroupByItems: groubyItems,
					Schema:       aggSchemaBuilder(sctx, aggFuncs),
				}, partialIsCop == 0, isMPPTask == 0)
				if partial != nil {
					for _, aggFunc := range partial.AggFuncs {
						if partialIsCop == 0 {
							require.True(t, !isFinalAggMode(aggFunc.Mode))
						} else {
							require.True(t, isFinalAggMode(aggFunc.Mode))
						}
					}
				}
				if final != nil {
					for _, aggFunc := range final.AggFuncs {
						require.True(t, isFinalAggMode(aggFunc.Mode))
					}
				}
			}
		}
	}

	ctx := coretestsdk.MockContext()
	defer func() {
		domain.GetDomain(ctx).StatsHandle().Close()
	}()
	aggCol := &expression.Column{
		Index:   0,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	gbyCol := &expression.Column{
		Index:   1,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}
	orderCol := &expression.Column{
		Index:   2,
		RetType: types.NewFieldType(mysql.TypeLonglong),
	}

	emptyGroupByItems := make([]expression.Expression, 0, 1)
	groupByItems := make([]expression.Expression, 0, 1)
	groupByItems = append(groupByItems, gbyCol)

	orderByItems := make([]*util.ByItems, 0, 1)
	orderByItems = append(orderByItems, &util.ByItems{
		Expr: orderCol,
		Desc: true,
	})

	aggFuncs := make([]*aggregation.AggFuncDesc, 0, 5)
	desc, err := aggregation.NewAggFuncDesc(ctx, ast.AggFuncMax, []expression.Expression{aggCol}, false)
	require.NoError(t, err)
	aggFuncs = append(aggFuncs, desc)
	desc, err = aggregation.NewAggFuncDesc(ctx, ast.AggFuncFirstRow, []expression.Expression{aggCol}, false)
	require.NoError(t, err)
	aggFuncs = append(aggFuncs, desc)
	desc, err = aggregation.NewAggFuncDesc(ctx, ast.AggFuncCount, []expression.Expression{aggCol}, false)
	require.NoError(t, err)
	aggFuncs = append(aggFuncs, desc)
	desc, err = aggregation.NewAggFuncDesc(ctx, ast.AggFuncSum, []expression.Expression{aggCol}, false)
	require.NoError(t, err)
	aggFuncs = append(aggFuncs, desc)
	desc, err = aggregation.NewAggFuncDesc(ctx, ast.AggFuncAvg, []expression.Expression{aggCol}, false)
	require.NoError(t, err)
	aggFuncs = append(aggFuncs, desc)

	aggFuncsWithDistinct := make([]*aggregation.AggFuncDesc, 0, 2)
	desc, err = aggregation.NewAggFuncDesc(ctx, ast.AggFuncAvg, []expression.Expression{aggCol}, true)
	require.NoError(t, err)
	aggFuncsWithDistinct = append(aggFuncsWithDistinct, desc)
	desc, err = aggregation.NewAggFuncDesc(ctx, ast.AggFuncCount, []expression.Expression{aggCol}, true)
	require.NoError(t, err)
	aggFuncsWithDistinct = append(aggFuncsWithDistinct, desc)

	groupConcatAggFuncs := make([]*aggregation.AggFuncDesc, 0, 4)
	groupConcatWithoutDistinctWithoutOrderBy, err := aggregation.NewAggFuncDesc(ctx, ast.AggFuncGroupConcat, []expression.Expression{aggCol, aggCol}, false)
	require.NoError(t, err)
	groupConcatAggFuncs = append(groupConcatAggFuncs, groupConcatWithoutDistinctWithoutOrderBy)
	groupConcatWithoutDistinctWithOrderBy, err := aggregation.NewAggFuncDesc(ctx, ast.AggFuncGroupConcat, []expression.Expression{aggCol, aggCol}, false)
	require.NoError(t, err)
	groupConcatWithoutDistinctWithOrderBy.OrderByItems = orderByItems
	groupConcatAggFuncs = append(groupConcatAggFuncs, groupConcatWithoutDistinctWithOrderBy)
	groupConcatWithDistinctWithoutOrderBy, err := aggregation.NewAggFuncDesc(ctx, ast.AggFuncGroupConcat, []expression.Expression{aggCol, aggCol}, true)
	require.NoError(t, err)
	groupConcatAggFuncs = append(groupConcatAggFuncs, groupConcatWithDistinctWithoutOrderBy)
	groupConcatWithDistinctWithOrderBy, err := aggregation.NewAggFuncDesc(ctx, ast.AggFuncGroupConcat, []expression.Expression{aggCol, aggCol}, true)
	require.NoError(t, err)
	groupConcatWithDistinctWithOrderBy.OrderByItems = orderByItems
	groupConcatAggFuncs = append(groupConcatAggFuncs, groupConcatWithDistinctWithOrderBy)

	// case 1 agg without distinct
	checkResult(ctx, aggFuncs, emptyGroupByItems)
	checkResult(ctx, aggFuncs, groupByItems)

	// case 2 agg with distinct
	checkResult(ctx, aggFuncsWithDistinct, emptyGroupByItems)
	checkResult(ctx, aggFuncsWithDistinct, groupByItems)

	// case 3 mixed with distinct and without distinct
	mixedAggFuncs := make([]*aggregation.AggFuncDesc, 0, 10)
	mixedAggFuncs = append(mixedAggFuncs, aggFuncs...)
	mixedAggFuncs = append(mixedAggFuncs, aggFuncsWithDistinct...)
	checkResult(ctx, mixedAggFuncs, emptyGroupByItems)
	checkResult(ctx, mixedAggFuncs, groupByItems)

	// case 4 group concat
	for _, groupConcatAggFunc := range groupConcatAggFuncs {
		checkResult(ctx, []*aggregation.AggFuncDesc{groupConcatAggFunc}, emptyGroupByItems)
		checkResult(ctx, []*aggregation.AggFuncDesc{groupConcatAggFunc}, groupByItems)
	}
	checkResult(ctx, groupConcatAggFuncs, emptyGroupByItems)
	checkResult(ctx, groupConcatAggFuncs, groupByItems)

	// case 5 mixed group concat and other agg funcs
	for _, groupConcatAggFunc := range groupConcatAggFuncs {
		funcs := make([]*aggregation.AggFuncDesc, 0, 10)
		funcs = append(funcs, groupConcatAggFunc)
		funcs = append(funcs, aggFuncs...)
		checkResult(ctx, funcs, emptyGroupByItems)
		checkResult(ctx, funcs, groupByItems)
		funcs = append(funcs, aggFuncsWithDistinct...)
		checkResult(ctx, funcs, emptyGroupByItems)
		checkResult(ctx, funcs, groupByItems)
	}
	mixedAggFuncs = append(mixedAggFuncs, groupConcatAggFuncs...)
	checkResult(ctx, mixedAggFuncs, emptyGroupByItems)
	checkResult(ctx, mixedAggFuncs, groupByItems)
}

func TestBuildFinalModeAggregationMaxMinCountSchema(t *testing.T) {
	ctx := coretestsdk.MockContext()
	defer func() {
		domain.GetDomain(ctx).StatsHandle().Close()
	}()

	argType := types.NewFieldType(mysql.TypeString)
	argType.SetCharset(charset.CharsetUTF8MB4)
	argType.SetCollate("utf8mb4_general_ci")
	argType.DelFlag(mysql.NotNullFlag)
	argCol := &expression.Column{
		Index:   0,
		RetType: argType,
	}

	desc, err := aggregation.NewAggFuncDesc(ctx, ast.AggFuncMaxCount, []expression.Expression{argCol}, false)
	require.NoError(t, err)

	schema := expression.NewSchema()
	schema.Append(&expression.Column{
		UniqueID: ctx.GetSessionVars().AllocPlanColumnID(),
		RetType:  desc.RetTp,
	})

	partial, final, _ := physicalop.BuildFinalModeAggregation(ctx, &physicalop.AggInfo{
		AggFuncs:     []*aggregation.AggFuncDesc{desc},
		GroupByItems: nil,
		Schema:       schema,
	}, true, false)
	require.NotNil(t, partial)
	require.NotNil(t, final)
	require.Len(t, partial.Schema.Columns, 2)
	require.Equal(t, mysql.TypeLonglong, partial.Schema.Columns[0].RetType.GetType())
	require.Equal(t, mysql.TypeString, partial.Schema.Columns[1].RetType.GetType())
	require.Equal(t, "utf8mb4_general_ci", partial.Schema.Columns[1].RetType.GetCollate())
	require.Len(t, final.AggFuncs[0].Args, 2)
	require.Equal(t, mysql.TypeLonglong, final.AggFuncs[0].Args[0].GetType(ctx.GetExprCtx().GetEvalCtx()).GetType())
	require.Equal(t, mysql.TypeString, final.AggFuncs[0].Args[1].GetType(ctx.GetExprCtx().GetEvalCtx()).GetType())
	require.Equal(t, "utf8mb4_general_ci", final.AggFuncs[0].Args[1].GetType(ctx.GetExprCtx().GetEvalCtx()).GetCollate())
}

func TestCloneFineGrainedShuffleStreamCount(t *testing.T) {
	window := &physicalop.PhysicalWindow{}
	newPlan, err := window.Clone(nil)
	require.NoError(t, err)
	newWindow, ok := newPlan.(*physicalop.PhysicalWindow)
	require.Equal(t, ok, true)
	require.Equal(t, window.TiFlashFineGrainedShuffleStreamCount, newWindow.TiFlashFineGrainedShuffleStreamCount)

	window.TiFlashFineGrainedShuffleStreamCount = 8
	newPlan, err = window.Clone(nil)
	require.NoError(t, err)
	newWindow, ok = newPlan.(*physicalop.PhysicalWindow)
	require.Equal(t, ok, true)
	require.Equal(t, window.TiFlashFineGrainedShuffleStreamCount, newWindow.TiFlashFineGrainedShuffleStreamCount)

	sort := &physicalop.PhysicalSort{}
	newPlan, err = sort.Clone(nil)
	require.NoError(t, err)
	newSort, ok := newPlan.(*physicalop.PhysicalSort)
	require.Equal(t, ok, true)
	require.Equal(t, sort.TiFlashFineGrainedShuffleStreamCount, newSort.TiFlashFineGrainedShuffleStreamCount)

	sort.TiFlashFineGrainedShuffleStreamCount = 8
	newPlan, err = sort.Clone(nil)
	require.NoError(t, err)
	newSort, ok = newPlan.(*physicalop.PhysicalSort)
	require.Equal(t, ok, true)
	require.Equal(t, sort.TiFlashFineGrainedShuffleStreamCount, newSort.TiFlashFineGrainedShuffleStreamCount)
}

func TestImportIntoBuildPlan(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t1 (a int, b int, c datetime on update CURRENT_TIMESTAMP);")
	tk.MustExec("create table t2 (a int, b int, c datetime on update CURRENT_TIMESTAMP);")
	require.ErrorIs(t, tk.ExecToErr("IMPORT INTO t1 FROM select a from t2;"),
		plannererrors.ErrWrongValueCountOnRow)
	require.ErrorIs(t, tk.ExecToErr("IMPORT INTO t1(a) FROM select * from t2;"),
		plannererrors.ErrWrongValueCountOnRow)

	time.Sleep(100 * time.Millisecond)
	now := tk.MustQuery("select now(6)").Rows()[0][0].(string)
	time.Sleep(100 * time.Millisecond)
	tk.MustExec("create table t3 (a int, b int);")
	// set tidb_snapshot will fail without this
	tk.MustExec(`replace into mysql.tidb(variable_name, variable_value) values ('tikv_gc_safe_point', '20240131-00:00:00.000 +0800')`)
	tk.MustExec("set tidb_snapshot = '" + now + "'")
	require.ErrorContains(t, tk.ExecToErr("IMPORT INTO t1 FROM select * from t2"),
		"can not execute write statement when 'tidb_snapshot' is set")
	require.ErrorIs(t, tk.ExecToErr("IMPORT INTO t3 FROM select * from t2"),
		infoschema.ErrTableNotExists)
}

func TestUnsupportedStatementDoesNotLeakInternalType(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t0 (a int)")

	for _, sql := range []string{
		"call nonexistent_procedure_xyz",
		"drop statistics t0",
	} {
		tk.MustGetErrCode(sql, errno.ErrNotSupportedYet)
		err := tk.ExecToErr(sql)
		require.ErrorContains(t, err, "doesn't yet support 'this statement'")
		require.NotContains(t, err.Error(), "resolve.NodeW")
		require.NotContains(t, err.Error(), "*ast.")
	}

	// The diagnostic must not include SQL text, even with redaction enabled and
	// a non-default SQL mode that can confuse a default-mode SQL scanner.
	tk.MustExec("set @@tidb_redact_log = ON, @@sql_mode = 'NO_BACKSLASH_ESCAPES'")
	for _, sql := range []string{
		"call nonexistent_procedure_xyz('private-value')",
		`call nonexistent_procedure_xyz('\','privatevalue')`,
	} {
		tk.MustGetErrCode(sql, errno.ErrNotSupportedYet)
		err := tk.ExecToErr(sql)
		require.ErrorContains(t, err, "doesn't yet support 'this statement'")
		require.NotContains(t, err.Error(), "private-value")
		require.NotContains(t, err.Error(), "privatevalue")
	}
}
