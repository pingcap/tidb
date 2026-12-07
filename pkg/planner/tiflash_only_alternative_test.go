// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package planner_test

import (
	"archive/zip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/sqlkiller"
	"github.com/pingcap/tidb/pkg/util/tracing"
	"github.com/stretchr/testify/require"
)

func TestTiFlashOnlyRoundIntegration(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t, mockstore.WithMockTiFlash(2))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int primary key, b int, key(b))")
	tk.MustExec("create table no_replica(a int)")
	tk.MustExec("create table replica_t(a int, b int, key(a))")
	testkit.SetTiFlashReplica(t, dom, "test", "replica_t")
	testkit.SetTiFlashReplica(t, dom, "test", "t")
	tk.MustExec("set tidb_opt_enable_alternative_logical_plans=on")
	tk.MustExec("set tidb_allow_mpp=on, tidb_enforce_mpp=off")
	tk.MustExec("set tidb_isolation_read_engines='tikv,tiflash,tidb'")
	trace := func(sql string) string {
		return tk.MustQuery("trace plan target='debug' " + sql).Rows()[0][0].(string)
	}
	profile := trace("select * from t where b=1")
	require.NotContains(t, profile, `"Alternative round":"tiflash-only"`)
	joinSQL := "select * from t join replica_t n on t.b=n.a"
	tk.MustExec("set tidb_opt_table_tiflash_scan_cost_factor=1000000")
	for _, mode := range []string{"OFF", "ON"} {
		tk.MustExec("set tidb_opt_enable_risk_based_plan_selection=" + mode)
		decision := trace(joinSQL)
		require.Equal(t, 1, strings.Count(decision, `"Alternative round":"tiflash-only"`))
		require.Contains(t, decision, `"cbo_risk":false`)
		apply := trace("select a, (select /*+ no_decorrelate() */ n.b from replica_t n where n.a=t.b order by n.b limit 1) from t")
		require.Contains(t, apply, "Apply")
		require.Equal(t, 1, strings.Count(apply, `"Alternative round":"tiflash-only"`))
	}
	tk.MustExec("set tidb_opt_enable_risk_based_plan_selection=off")
	require.Contains(t, profile, `"Physical plan risk":{"risk":false,"signals":[]}`)
	require.Contains(t, profile, `"cbo_read_rows":`)
	tk.MustQuery("select @@tidb_isolation_read_engines").Check(testkit.Rows("tikv,tiflash,tidb"))
	require.Contains(t, trace("select /*+ read_from_storage(tikv[t]) */ * from t where b=1"), `"reason":"mode_off"`)
	for _, sql := range []string{
		"select /*+ read_from_storage(tikv[t]) */ * from t join replica_t n on t.b=n.a",
		"select * from t join no_replica n on t.a=n.a",
	} {
		require.NotContains(t, trace(sql), `"Alternative round":"tiflash-only"`)
	}
	finalPlan := func() []*tracing.PlanTrace {
		t.Helper()
		name := tk.MustQuery("trace plan " + joinSQL).Rows()[0][0].(string)
		path := filepath.Join(domain.GetOptimizerTraceDirName(), name)
		t.Cleanup(func() { _ = os.Remove(path) })
		z, err := zip.OpenReader(path)
		require.NoError(t, err)
		defer z.Close()
		f, err := z.Open("trace.json")
		require.NoError(t, err)
		defer f.Close()
		var result tracing.OptimizeTracer
		require.NoError(t, json.NewDecoder(f).Decode(&result))
		require.NotEmpty(t, result.FinalPlan)
		return result.FinalPlan
	}
	withAlternative := finalPlan()
	tk.MustExec("set tidb_opt_enable_alternative_logical_plans=off")
	require.Equal(t, finalPlan(), withAlternative)
	tk.MustExec("set tidb_opt_enable_alternative_logical_plans=on")
	tk.MustExec("set tidb_enforce_mpp=on")
	require.NotContains(t, trace(joinSQL), `"Alternative round":"tiflash-only"`)
	tk.MustExec("set tidb_enforce_mpp=off, tidb_allow_mpp=off")
	require.NotContains(t, trace(joinSQL), `"Alternative round":"tiflash-only"`)
	tk.MustExec("set tidb_allow_mpp=on, tidb_opt_enable_alternative_logical_plans=off")
	require.NotContains(t, trace(joinSQL), `"Alternative round":"tiflash-only"`)
}

func TestAlternativeRiskPlanCacheIsolation(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table cache_t(a int primary key, b int, key(b))")
	tk.MustExec("insert into cache_t values(1,10),(2,20)")
	tk.MustExec("set tidb_enable_prepared_plan_cache=on, tidb_opt_enable_alternative_logical_plans=on")
	tk.MustExec("set tidb_isolation_read_engines='tikv'")
	tk.MustExec("prepare s from 'select a from cache_t where b=?'")
	tk.MustExec("set @b=10")
	for _, mode := range []string{"OFF", "ON"} {
		tk.MustExec("set tidb_opt_enable_risk_based_plan_selection=" + mode)
		tk.MustQuery("execute s using @b").Check(testkit.Rows("1"))
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
		tk.MustQuery("execute s using @b").Check(testkit.Rows("1"))
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
	}
	// Switching back can reuse only the previously cached OFF plan.
	tk.MustExec("set tidb_opt_enable_risk_based_plan_selection=OFF")
	tk.MustQuery("execute s using @b").Check(testkit.Rows("1"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
}

func TestMPPVirtualTextFilter(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t, mockstore.WithMockTiFlash(2))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table objects(id int primary key, label varchar(32), txt text, txt_lower text as (lower(txt)) virtual) collate utf8mb4_bin")
	tk.MustExec("create table edges(obj_id int)")
	testkit.SetTiFlashReplica(t, dom, "test", "objects")
	testkit.SetTiFlashReplica(t, dom, "test", "edges")
	tk.MustExec("set tidb_allow_mpp=on, tidb_allow_tiflash_cop=off, tidb_enforce_mpp=off")
	tk.MustExec("set tidb_isolation_read_engines='tiflash,tidb', tidb_opt_enable_alternative_logical_plans=on")
	const query = "select o.id, o.label from objects o where o.txt_lower = 'fagor' and exists " +
		"(select 1 from edges d where d.obj_id = o.id) order by o.label limit 1000"
	explain := func(query string) string {
		return fmt.Sprint(tk.MustQuery("explain format='brief' " + query).Rows())
	}
	require.Contains(t, explain(query), "Apply")

	tk.MustExec("set mpp_version=3")
	plan := explain(query)
	require.Regexp(t, `HashJoin[^]]*mpp\[tiflash\]`, plan)
	require.Regexp(t, `Selection[^]]*mpp\[tiflash\][^]]*cast[(]lower`, plan)
	require.NotContains(t, plan, "Apply")
	projected := explain("select txt_lower from objects where txt_lower = 'fagor'")
	require.Regexp(t, `Selection[^]]*root[^]]*txt_lower`, projected)
	require.NotContains(t, projected, "cast(lower")

	tk.MustExec("insert into mysql.opt_rule_blacklist values ('column_prune')")
	tk.MustExec("admin reload opt_rule_blacklist")
	t.Cleanup(func() {
		tk.MustExec("delete from mysql.opt_rule_blacklist where name = 'column_prune'")
		tk.MustExec("admin reload opt_rule_blacklist")
	})
	withoutPruning := explain(strings.Replace(query, "o.id, o.label", "o.txt_lower, o.label", 1))
	require.Regexp(t, `Selection[^]]*root[^]]*txt_lower`, withoutPruning)
	require.NotContains(t, withoutPruning, "cast(lower")
}

func TestMPPVirtualTextFilterWithCommonHandle(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t, mockstore.WithMockTiFlash(2))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create table obj_new(
		workspace_id varchar(255) not null, id binary(16) not null,
		obj_type_id binary(16) not null, sequential_id bigint, label varchar(255),
		text_value_7 text, text_value_7_lower text as (lower(text_value_7)) virtual,
		primary key (workspace_id, id) clustered,
		key ix_obj_type_lower (workspace_id(36), obj_type_id, text_value_7_lower(500))
	) collate utf8mb4_bin`)
	tk.MustExec(`create table obj_relationship_new(
		workspace_id varchar(255) not null, id binary(16) not null,
		object_id binary(16) not null, object_type_attribute_id binary(16) not null,
		primary key (workspace_id, id) clustered
	) collate utf8mb4_bin`)
	testkit.SetTiFlashReplica(t, dom, "test", "obj_new")
	testkit.SetTiFlashReplica(t, dom, "test", "obj_relationship_new")
	tk.MustExec("set tidb_allow_mpp=on, tidb_allow_tiflash_cop=off, tidb_enforce_mpp=off")
	tk.MustExec("set tidb_isolation_read_engines='tiflash,tidb', tidb_opt_enable_alternative_logical_plans=on")
	const query = `explain format='brief'
		select hex(o.id), o.sequential_id, o.label from obj_new o
		where o.workspace_id = 'workspace' and o.obj_type_id = x'00000000000000000000000000000001'
		and o.text_value_7_lower = 'fagor'
		and exists (
			select 1 from obj_relationship_new d
			where d.object_id = o.id and d.object_type_attribute_id = x'00000000000000000000000000000002'
		)
		order by o.label, o.id limit 1000`

	tk.MustExec("set mpp_version=2")
	require.NotContains(t, fmt.Sprint(tk.MustQuery(query).Rows()), "cast(lower")

	tk.MustExec("set mpp_version=3")
	plan := fmt.Sprint(tk.MustQuery(query).Rows())
	require.Regexp(t, `Selection[^]]*mpp\[tiflash\][^]]*cast[(]lower`, plan)
	require.Regexp(t, `HashJoin[^]]*mpp\[tiflash\][^]]*semi join`, plan)
	require.NotContains(t, plan, "Apply")
}

func TestMPPVirtualIntegerFilter(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t, mockstore.WithMockTiFlash(2))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create table t(
		id int primary key, a bigint, b bigint as (abs(a)) virtual,
		alias_col bigint as (a) virtual, narrow tinyint as (abs(a)) virtual
	)`)
	tk.MustExec("insert into t (id, a) values (1, -2), (2, null), (3, 4)")
	testkit.SetTiFlashReplica(t, dom, "test", "t")
	tk.MustExec("set tidb_allow_mpp=on, tidb_allow_tiflash_cop=off, tidb_enforce_mpp=on")
	tk.MustExec("set tidb_isolation_read_engines='tiflash,tidb', mpp_version=2")

	const query = "select id from t where b = 2"
	plan := fmt.Sprint(tk.MustQuery("explain format='brief' " + query).Rows())
	require.Regexp(t, `Selection[^]]*mpp\[tiflash\][^]]*abs\(`, plan)
	tk.MustQuery(query).Check(testkit.Rows("1"))
	tk.MustQuery("select id from t where b is null").Check(testkit.Rows("2"))
	alias := fmt.Sprint(tk.MustQuery("explain format='brief' select id from t where alias_col = -2").Rows())
	require.Regexp(t, `mpp\[tiflash\][^]]*eq\(test\.t\.a, -2\)`, alias)

	narrow := fmt.Sprint(tk.MustQuery("explain format='brief' select id from t where narrow = 2").Rows())
	require.NotRegexp(t, `Selection[^]]*mpp\[tiflash\][^]]*abs\(`, narrow)
	projected := fmt.Sprint(tk.MustQuery("explain format='brief' select b from t where b = 2").Rows())
	require.NotRegexp(t, `Selection[^]]*mpp\[tiflash\][^]]*abs\(`, projected)
}

func TestOrderedScanRiskIntegration(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t, mockstore.WithMockTiFlash(2))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create table q03 (id int primary key, tenant int not null, label varchar(24),
		payload varchar(24), key page_idx (tenant, label, id)) collate utf8mb4_bin`)
	tk.MustExec(`insert into q03
		with digits as (select 0 n union all select 1 union all select 2 union all select 3
			union all select 4 union all select 5 union all select 6 union all select 7
			union all select 8 union all select 9)
		select a.n+10*b.n+100*c.n+1000*d.n+10000*e.n, 1, 'common', 'common'
		from digits a, digits b, digits c, digits d, digits e where e.n < 7`)
	tk.MustExec("analyze table q03")
	tk.MustExec("set tidb_enable_non_prepared_plan_cache=off, tidb_allow_mpp=on, tidb_enforce_mpp=off")
	tk.MustExec("set tidb_isolation_read_engines='tikv,tiflash,tidb', tidb_opt_enable_alternative_logical_plans=on")
	tk.MustExec("set tidb_opt_enable_risk_based_plan_selection=on, tidb_opt_table_tiflash_scan_cost_factor=100")
	// Use label order so the clustered primary key cannot satisfy ORDER BY.
	const query = "select label, id from q03 where tenant=1 and label like '%rare%' order by label, id limit 3 offset 2"
	trace := func(sql string) string {
		t.Helper()
		return tk.MustQuery("trace plan target='debug' " + sql).Rows()[0][0].(string)
	}
	const round = `"Alternative round":"tiflash-only"`
	const signal = `"kind":"ordered_index_limit_like"`
	noReplica := trace(query)
	require.Contains(t, noReplica, signal)
	require.NotContains(t, noReplica, round)
	testkit.SetTiFlashReplica(t, dom, "test", "q03")
	requireTrace := func(sql, reader, side string) {
		t.Helper()
		result := trace(sql)
		require.Contains(t, result, signal, result)
		require.Equal(t, 1, strings.Count(result, round), result)
		for _, expected := range []string{
			`"reader_type":"` + reader + `"`, `"filter_side":"` + side + `"`,
			`"limit_offset":2`, `"limit_count":3`, `"limit_demand":5`,
			`"ordered_scan_matched":true`, `"search_requested":true`, `"mpp_found":true`,
			`"ordinary_cbo_switched":false`, `"reason":"ordered_scan_trace_only"`,
		} {
			require.Contains(t, result, expected)
		}
		require.Regexp(t, `"tikv_pressure_cost":[0-9]`, result)
		tk.MustQuery(sql).Check(testkit.Rows())
	}
	requireTrace(query, "IndexReader", "index_side")
	requireTrace(strings.Replace(query, "select label, id", "select label, id, payload", 1), "IndexLookUp", "index_side")
	requireTrace(strings.Replace(query, "label like", "payload like", 1), "IndexLookUp", "table_side")
	tk.MustExec("insert into mysql.expr_pushdown_blacklist values ('like','tikv','')")
	tk.MustExec("admin reload expr_pushdown_blacklist")
	t.Cleanup(func() {
		tk.MustExec("delete from mysql.expr_pushdown_blacklist where name='like'")
		tk.MustExec("admin reload expr_pushdown_blacklist")
	})
	requireTrace(query, "IndexReader", "root_side")
	requireTrace(strings.Replace(query, "label like", "payload like", 1), "IndexLookUp", "root_side")
	tk.MustExec("delete from mysql.expr_pushdown_blacklist where name='like'")
	tk.MustExec("admin reload expr_pushdown_blacklist")
	clamped := trace(strings.Replace(query, "limit 3 offset 2", "limit 18446744073709551615 offset 2", 1))
	require.Contains(t, clamped, `"limit_count":18446744073709551613`)
	require.Contains(t, clamped, `"limit_demand":18446744073709551615`)
	tk.MustQuery("select @@tidb_isolation_read_engines").Check(testkit.Rows("tikv,tiflash,tidb"))

	for _, pred := range []string{
		"label like 'com%'", "label like ''", "label like '%'", "label like '%%'", "label like '%_%'",
		"label like '\\\\%rare'", "label like '%rare' escape '%'", "label like null",
		"label like _binary'%rare%'", "binary label like '%rare%'", "label not like '%rare%'",
		"(label like '%rare%' or id=4)", "label ilike '%rare%'", "label like concat('%','rare','%')",
	} {
		t.Run(pred, func(t *testing.T) {
			result := trace(strings.Replace(query, "label like '%rare%'", pred, 1))
			require.NotContains(t, result, signal)
			require.NotContains(t, result, round)
		})
	}
	for _, pred := range []string{"label like '%_rare%'", "label like '%__rare'", "lower(label) like ('%rare%')"} {
		t.Run(pred, func(t *testing.T) {
			result := trace(strings.Replace(query, "label like '%rare%'", pred, 1))
			require.Contains(t, result, signal)
		})
	}
	require.NotContains(t, trace(query+" for update"), round)
	require.NotContains(t, trace(strings.Replace(query, "from q03", "from q03 use index(page_idx)", 1)), round)
	binding := strings.Replace(query, "select ", "select /*+ set_var(tidb_allow_mpp=ON) */ ", 1)
	tk.MustExec("create session binding for " + query + " using " + binding)
	require.NotContains(t, trace(query), round)
	tk.MustExec("drop session binding for " + query)
	for _, setting := range []string{"tidb_opt_enable_risk_based_plan_selection", "tidb_opt_enable_alternative_logical_plans"} {
		tk.MustExec("set " + setting + "=off")
		require.NotContains(t, trace(query), round)
		tk.MustExec("set " + setting + "=on")
	}
	tk.MustExec("set tidb_cost_model_version=1")
	result := trace(query)
	require.Contains(t, result, signal)
	require.Contains(t, result, `"tikv_pressure_cost":null`)
	tk.MustExec("set tidb_cost_model_version=2")
	for _, tc := range []struct{ mode, reason string }{
		{"fail", "tiflash_search_failed"},
		{"cheaper", "ordinary_cbo_switched"},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/planner/afterOrderedScanTiFlashRound", func(cost *float64, err *error) {
				if tc.mode == "fail" {
					*err = errors.New("mock TiFlash-only round failure")
				} else {
					*cost = 1
				}
			})
			result := trace(query)
			require.Equal(t, 1, strings.Count(result, round))
			require.Contains(t, result, signal)
			require.Contains(t, result, `"reason":"`+tc.reason+`"`)
			require.Contains(t, result, fmt.Sprintf(`"ordinary_cbo_switched":%t`, tc.mode == "cheaper"))
			tk.MustQuery("select @@tidb_isolation_read_engines").Check(testkit.Rows("tikv,tiflash,tidb"))
		})
	}

	t.Run("cancel", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/planner/afterOrderedScanTiFlashRound", func(*float64, *error) {
			cancel()
		})
		_, err := tk.ExecWithContext(ctx, query)
		require.ErrorIs(t, err, context.Canceled)
		tk.MustQuery("select @@tidb_isolation_read_engines").Check(testkit.Rows("tikv,tiflash,tidb"))
	})
	t.Run("kill", func(t *testing.T) {
		killer := &tk.Session().GetSessionVars().SQLKiller
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/planner/afterOrderedScanTiFlashRound", func(*float64, *error) {
			killer.SendKillSignal(sqlkiller.QueryInterrupted)
		})
		_, err := tk.Exec(query)
		killer.Reset()
		require.ErrorContains(t, err, "Query execution was interrupted")
		tk.MustQuery("select @@tidb_isolation_read_engines").Check(testkit.Rows("tikv,tiflash,tidb"))
	})
	tk.MustExec("set tidb_isolation_read_engines='tiflash,tidb'")
	mpp := trace(query)
	require.Contains(t, mpp, `"mpp_cost":`)
	require.NotContains(t, mpp, signal)
	require.NotContains(t, mpp, round)
	tk.MustExec("set tidb_isolation_read_engines='tikv,tiflash,tidb'")
	common := strings.Replace(query, "%rare%", "%common%", 1)
	require.Contains(t, trace(common), `"reason":"ordered_scan_trace_only"`)
	tk.MustQuery(common).Check(testkit.Rows("common 2", "common 3", "common 4"))

	// Parameterized pattern values remain ineligible regardless of how the
	// prepared plan was built. A different parameter can reuse the same plan.
	tk.MustExec("prepare parameter_pattern from " + fmt.Sprintf("%q", strings.Replace(query, "'%rare%'", "?", 1)))
	for _, cache := range []string{"on", "off"} {
		tk.MustExec("set tidb_enable_prepared_plan_cache=" + cache)
		tk.MustExec("set @p='%%'")
		tk.MustQuery("execute parameter_pattern using @p").Check(testkit.Rows("common 2", "common 3", "common 4"))
		tk.MustExec("set @p='%rare%'")
		tk.MustQuery("execute parameter_pattern using @p").Check(testkit.Rows())
		if cache == "on" {
			tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
		}
		tk.Session().GetSessionVars().InPlanReplayer = true
		tk.MustQuery("execute parameter_pattern using @p").Check(testkit.Rows())
		tk.Session().GetSessionVars().InPlanReplayer = false
		debug, err := json.Marshal(tk.Session().GetSessionVars().StmtCtx.OptimizerDebugTrace)
		require.NoError(t, err)
		prepared := string(debug)
		if cache == "off" {
			require.Contains(t, prepared, `"Physical plan risk"`)
		}
		require.NotContains(t, prepared, signal)
		require.NotContains(t, prepared, round)
	}
	tk.MustExec("set tidb_enable_prepared_plan_cache=on")
	tk.MustExec("prepare literal_pattern from " + fmt.Sprintf("%q", strings.Replace(query, "tenant=1", "tenant=?", 1)))
	tk.MustExec("set @tenant=1")
	for _, risk := range []string{"off", "on"} {
		tk.MustExec("set tidb_opt_enable_risk_based_plan_selection=" + risk)
		tk.MustQuery("execute literal_pattern using @tenant").Check(testkit.Rows())
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
		tk.MustQuery("execute literal_pattern using @tenant").Check(testkit.Rows())
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
	}
	tk.MustExec("set tidb_enable_prepared_plan_cache=off")
	tk.Session().GetSessionVars().InPlanReplayer = true
	tk.MustQuery("execute literal_pattern using @tenant").Check(testkit.Rows())
	tk.Session().GetSessionVars().InPlanReplayer = false
	debug, err := json.Marshal(tk.Session().GetSessionVars().StmtCtx.OptimizerDebugTrace)
	require.NoError(t, err)
	require.Contains(t, string(debug), signal)
	require.Contains(t, string(debug), round)
}
