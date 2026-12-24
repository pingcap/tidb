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

package pushdown

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testdata"
	"github.com/stretchr/testify/require"
)

func TestPushDownToTiFlashWithKeepOrder(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, testKit *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists t")
		testKit.MustExec("create table t(a int primary key, b varchar(20))")
		// since allow-mpp is adjusted to false, there will be no physical plan if TiFlash cop is banned.
		testKit.MustExec("set @@session.tidb_allow_tiflash_cop=ON")

		// Create virtual tiflash replica info.
		is := dom.InfoSchema()
		tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{
			Count:     1,
			Available: true,
		}

		testKit.MustExec("set @@session.tidb_isolation_read_engines = 'tiflash'")
		testKit.MustExec("set @@session.tidb_allow_mpp = 0")
		var input []string
		var output []struct {
			SQL  string
			Plan []string
		}
		integrationSuiteData := GetIntegrationSuiteData()
		integrationSuiteData.LoadTestCases(t, &input, &output, cascades, caller)
		for i, tt := range input {
			testdata.OnRecord(func() {
				output[i].SQL = tt
				output[i].Plan = testdata.ConvertRowsToStrings(testKit.MustQuery(tt).Rows())
			})
			testKit.MustQuery(tt).Check(testkit.Rows(output[i].Plan...))
		}
	})
}

func TestVirtualColumnIndexPushdown(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec(`create table t (id int,
deleted_at datetime(3) NOT NULL DEFAULT '1970-01-01 01:00:01.000',
is_deleted tinyint(1) GENERATED ALWAYS AS ((deleted_at > _utf8mb4'1970-01-01 01:00:01.000')) VIRTUAL NOT NULL,
key k(id, is_deleted))`)
		tk.MustExec(`begin`)
		tk.MustExec(`insert into t (id, deleted_at) values (1, now())`)
		tk.MustHavePlan(`select /* issue:54870 */ 1 from t where id=1 and is_deleted=true`, "IndexRangeScan")
	})
}

func TestPushDownToTiFlashWithKeepOrderInFastMode(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, testKit *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists t")
		testKit.MustExec("create table t(a int primary key, b varchar(20))")
		testKit.MustExec("set @@session.tiflash_fastscan=ON")
		// since allow-mpp is adjusted to false, there will be no physical plan if TiFlash cop is banned.
		testKit.MustExec("set @@session.tidb_allow_tiflash_cop=ON")

		// Create virtual tiflash replica info.
		is := dom.InfoSchema()
		tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{
			Count:     1,
			Available: true,
		}

		testKit.MustExec("set @@session.tidb_isolation_read_engines = 'tiflash'")
		testKit.MustExec("set @@session.tidb_allow_mpp = 0")
		var input []string
		var output []struct {
			SQL  string
			Plan []string
		}
		integrationSuiteData := GetIntegrationSuiteData()
		integrationSuiteData.LoadTestCases(t, &input, &output, cascades, caller)
		for i, tt := range input {
			testdata.OnRecord(func() {
				output[i].SQL = tt
				output[i].Plan = testdata.ConvertRowsToStrings(testKit.MustQuery(tt).Rows())
			})
			testKit.MustQuery(tt).Check(testkit.Rows(output[i].Plan...))
		}
	})
}

func TestPushDownProjectionForTiFlash(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, testKit *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists t")
		testKit.MustExec("create table t (id int, value decimal(6,3), name char(128))")
		testKit.MustExec("analyze table t")
		testKit.MustExec("set session tidb_allow_mpp=OFF")
		// since allow-mpp is adjusted to false, there will be no physical plan if TiFlash cop is banned.
		testKit.MustExec("set @@session.tidb_allow_tiflash_cop=ON")

		// Create virtual tiflash replica info.
		testkit.SetTiFlashReplica(t, dom, "test", "t")

		var input []string
		var output []struct {
			SQL  string
			Plan []string
		}
		integrationSuiteData := GetIntegrationSuiteData()
		integrationSuiteData.LoadTestCases(t, &input, &output, cascades, caller)
		for i, tt := range input {
			testdata.OnRecord(func() {
				output[i].SQL = tt
				output[i].Plan = testdata.ConvertRowsToStrings(testKit.MustQuery(tt).Rows())
			})
			testKit.MustQuery(tt).Check(testkit.Rows(output[i].Plan...))
		}
	})
}

func TestPushDownProjectionForTiFlashCoprocessor(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, testKit *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists t")
		testKit.MustExec("create table t (a int, b real, i int, id int, value decimal(6,3), name char(128), d decimal(6,3), s char(128), t datetime, c bigint as ((a+1)) virtual, e real as ((b+a)))")
		testKit.MustExec("analyze table t")
		testKit.MustExec("set session tidb_opt_projection_push_down=1")

		// Create virtual tiflash replica info.
		is := dom.InfoSchema()
		tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{
			Count:     1,
			Available: true,
		}

		var input []string
		var output []struct {
			SQL  string
			Plan []string
		}
		integrationSuiteData := GetIntegrationSuiteData()
		integrationSuiteData.LoadTestCases(t, &input, &output, cascades, caller)
		for i, tt := range input {
			testdata.OnRecord(func() {
				output[i].SQL = tt
				output[i].Plan = testdata.ConvertRowsToStrings(testKit.MustQuery(tt).Rows())
			})
			testKit.MustQuery(tt).Check(testkit.Rows(output[i].Plan...))
		}
	})
}

func TestSelPushDownTiFlash(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, testKit *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists t")
		testKit.MustExec("create table t(a int primary key, b varchar(20))")
		// since allow-mpp is adjusted to false, there will be no physical plan if TiFlash cop is banned.
		testKit.MustExec("set @@session.tidb_allow_tiflash_cop=ON")

		// Create virtual tiflash replica info.
		is := dom.InfoSchema()
		tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{
			Count:     1,
			Available: true,
		}

		testKit.MustExec("set @@session.tidb_isolation_read_engines = 'tiflash'")
		testKit.MustExec("set @@session.tidb_allow_mpp = 0")

		var input []string
		var output []struct {
			SQL  string
			Plan []string
		}
		integrationSuiteData := GetIntegrationSuiteData()
		integrationSuiteData.LoadTestCases(t, &input, &output, cascades, caller)
		for i, tt := range input {
			testdata.OnRecord(func() {
				output[i].SQL = tt
				output[i].Plan = testdata.ConvertRowsToStrings(testKit.MustQuery(tt).Rows())
			})
			testKit.MustQuery(tt).Check(testkit.Rows(output[i].Plan...))
		}
	})
}

func TestJoinNotSupportedByTiFlash(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, testKit *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists table_1")
		testKit.MustExec("create table table_1(id int not null, bit_col bit(2) not null, datetime_col datetime not null, index idx(id, bit_col, datetime_col))")
		testKit.MustExec("insert into table_1 values(1,b'1','2020-01-01 00:00:00'),(2,b'0','2020-01-01 00:00:00')")
		testKit.MustExec("analyze table table_1")

		testKit.MustExec("insert into mysql.expr_pushdown_blacklist values('dayofmonth', 'tiflash', '');")
		testKit.MustExec("admin reload expr_pushdown_blacklist;")

		// Create virtual tiflash replica info.
		testkit.SetTiFlashReplica(t, dom, "test", "table_1")

		testKit.MustExec("set @@session.tidb_isolation_read_engines = 'tiflash'")
		testKit.MustExec("set @@session.tidb_allow_mpp = 1")
		var input []string
		var output []struct {
			SQL  string
			Plan []string
		}
		integrationSuiteData := GetIntegrationSuiteData()
		integrationSuiteData.LoadTestCases(t, &input, &output, cascades, caller)
		for i, tt := range input {
			testdata.OnRecord(func() {
				output[i].SQL = tt
				output[i].Plan = testdata.ConvertRowsToStrings(testKit.MustQuery(tt).Rows())
			})
			testKit.MustQuery(tt).Check(testkit.Rows(output[i].Plan...))
		}

		testKit.MustExec("set @@session.tidb_broadcast_join_threshold_size = 1")
		testKit.MustExec("set @@session.tidb_broadcast_join_threshold_count = 1")
		integrationSuiteData.LoadTestCases(t, &input, &output, cascades, caller)
		for i, tt := range input {
			testdata.OnRecord(func() {
				output[i].SQL = tt
				output[i].Plan = testdata.ConvertRowsToStrings(testKit.MustQuery(tt).Rows())
			})
			testKit.MustQuery(tt).Check(testkit.Rows(output[i].Plan...))
		}
	})
}

func TestMPPVirtualTextFilter(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t, mockstore.WithMockTiFlash(2))
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table objects(id int primary key, label varchar(32), txt text, txt_lower text as (lower(txt)) virtual) collate utf8mb4_bin")
	tk.MustExec("create table edges(obj_id int)")
	testkit.SetTiFlashReplica(t, dom, "test", "objects")
	testkit.SetTiFlashReplica(t, dom, "test", "edges")
	tk.MustExec("set tidb_allow_mpp=on, tidb_allow_tiflash_cop=off, tidb_enforce_mpp=on")
	tk.MustExec("set tidb_isolation_read_engines='tiflash,tidb'")
	const query = "select o.id, o.label from objects o where o.txt_lower = 'fagor' and exists " +
		"(select 1 from edges d where d.obj_id = o.id) order by o.label limit 1000"
	explain := func(query string) string {
		return fmt.Sprint(tk.MustQuery("explain format='brief' " + query).Rows())
	}
	require.NotContains(t, explain(query), "cast(lower")

	tk.MustExec("set mpp_version=4")
	plan := explain(query)
	require.Regexp(t, `HashJoin[^]]*mpp\[tiflash\]`, plan)
	require.Regexp(t, `Selection[^]]*mpp\[tiflash\][^]]*cast[(]lower`, plan)
	require.NotContains(t, plan, "Apply")
	projected := explain("select txt_lower from objects where txt_lower = 'fagor'")
	require.NotContains(t, projected, "cast(lower")

	tk.MustExec("set tidb_opt_enable_mpp_shared_cte_execution=on")
	require.NotContains(t, explain(query), "cast(lower")
	tk.MustExec("set tidb_opt_enable_mpp_shared_cte_execution=off")

	// TiFlash plans are currently excluded from the cache. Check that a cached
	// TiKV plan also gets a fresh lookup when the MPP protocol changes.
	tk.MustExec("set tidb_isolation_read_engines='tikv,tidb'")
	tk.MustExec("insert into edges values (1), (2)")
	tk.MustExec("set tidb_enable_prepared_plan_cache=on")
	tk.MustExec("prepare cache_probe from 'select obj_id from edges where obj_id < ?'")
	tk.MustExec("set @edge_limit = 2")
	tk.MustQuery("execute cache_probe using @edge_limit").Check(testkit.Rows("1"))
	tk.MustQuery("execute cache_probe using @edge_limit").Check(testkit.Rows("1"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
	tk.MustExec("set mpp_version=3")
	tk.MustQuery("execute cache_probe using @edge_limit").Check(testkit.Rows("1"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	tk.MustExec("set mpp_version=4")
	tk.MustQuery("execute cache_probe using @edge_limit").Check(testkit.Rows("1"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
	tk.MustExec("deallocate prepare cache_probe")
	tk.MustExec("set tidb_isolation_read_engines='tiflash,tidb'")

	tk.MustExec("insert into mysql.opt_rule_blacklist values ('column_prune')")
	tk.MustExec("admin reload opt_rule_blacklist")
	t.Cleanup(func() {
		tk.MustExec("delete from mysql.opt_rule_blacklist where name = 'column_prune'")
		tk.MustExec("admin reload opt_rule_blacklist")
	})
	withoutPruning := explain(strings.Replace(query, "o.id, o.label", "o.txt_lower, o.label", 1))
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
	tk.MustExec("set tidb_allow_mpp=on, tidb_allow_tiflash_cop=off, tidb_enforce_mpp=on")
	tk.MustExec("set tidb_isolation_read_engines='tiflash,tidb'")
	const query = `explain format='brief'
		select hex(o.id), o.sequential_id, o.label from obj_new o
		where o.workspace_id = 'workspace' and o.obj_type_id = x'00000000000000000000000000000001'
		and o.text_value_7_lower = 'fagor'
		and exists (
			select 1 from obj_relationship_new d
			where d.object_id = o.id and d.object_type_attribute_id = x'00000000000000000000000000000002'
		)
		order by o.label, o.id limit 1000`

	tk.MustExec("set mpp_version=3")
	require.NotContains(t, fmt.Sprint(tk.MustQuery(query).Rows()), "cast(lower")

	tk.MustExec("set mpp_version=4")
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

	// Limit and Join may choose the virtual column as an output placeholder
	// after the DataSource has recorded the columns requested by its parent.
	for _, tc := range []struct {
		name, query, expected string
	}{
		{"Limit", "select 1 from t where alias_col <> 0 limit 1", "1"},
		{"CrossJoin", "select count(*) from t x cross join t y where x.alias_col <> 0 and y.alias_col <> 0", "4"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("set tidb_allow_mpp=on, tidb_allow_tiflash_cop=off, tidb_enforce_mpp=on")
			tk.MustExec("set tidb_isolation_read_engines='tiflash,tidb', tidb_opt_broadcast_cartesian_join=2")
			for _, version := range []int{3, 4} {
				tk.MustExec(fmt.Sprintf("set mpp_version=%d", version))
				tk.MustQuery(tc.query).Check(testkit.Rows(tc.expected))
			}
		})
	}
}
