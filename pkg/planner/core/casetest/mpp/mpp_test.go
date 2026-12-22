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

package mpp

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/planner/property"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testdata"
	"github.com/stretchr/testify/require"
)

func TestMPPJoin(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists d1_t")
		tk.MustExec("create table d1_t(d1_k int, value int)")
		tk.MustExec("insert into d1_t values(1,2),(2,3)")
		tk.MustExec("analyze table d1_t all columns")
		tk.MustExec("drop table if exists d2_t")
		tk.MustExec("create table d2_t(d2_k decimal(10,2), value int)")
		tk.MustExec("insert into d2_t values(10.11,2),(10.12,3)")
		tk.MustExec("analyze table d2_t all columns")
		tk.MustExec("drop table if exists d3_t")
		tk.MustExec("create table d3_t(d3_k date, value int)")
		tk.MustExec("insert into d3_t values(date'2010-01-01',2),(date'2010-01-02',3)")
		tk.MustExec("analyze table d3_t all columns")
		tk.MustExec("drop table if exists fact_t")
		tk.MustExec("create table fact_t(d1_k int, d2_k decimal(10,2), d3_k date, col1 int, col2 int, col3 int)")
		tk.MustExec("insert into fact_t values(1,10.11,date'2010-01-01',1,2,3),(1,10.11,date'2010-01-02',1,2,3),(1,10.12,date'2010-01-01',1,2,3),(1,10.12,date'2010-01-02',1,2,3)")
		tk.MustExec("insert into fact_t values(2,10.11,date'2010-01-01',1,2,3),(2,10.11,date'2010-01-02',1,2,3),(2,10.12,date'2010-01-01',1,2,3),(2,10.12,date'2010-01-02',1,2,3)")
		tk.MustExec("analyze table fact_t all columns")

		// Create virtual tiflash replica info.
		testkit.SetTiFlashReplica(t, dom, "test", "fact_t")
		testkit.SetTiFlashReplica(t, dom, "test", "d1_t")
		testkit.SetTiFlashReplica(t, dom, "test", "d2_t")
		testkit.SetTiFlashReplica(t, dom, "test", "d3_t")

		tk.MustExec("set @@session.tidb_isolation_read_engines = 'tiflash'")
		tk.MustExec("set @@session.tidb_allow_mpp = 1")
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
				output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery(tt).Rows())
			})
			res := tk.MustQuery(tt)
			res.Check(testkit.Rows(output[i].Plan...))
		}
	})
}

func TestMPPExchangeSender(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t(a int)")

		testkit.SetTiFlashReplica(t, dom, "test", "t")

		tk.MustQuery("explain format = 'plan_tree' select /* issue:36194 */ /*+ read_from_storage(tiflash[t]) */ * from t where a + 1 > 20 limit 100").Check(testkit.Rows(
			"Limit root  offset:0, count:100",
			"└─TableReader root  MppVersion: 3, data:ExchangeSender",
			"  └─ExchangeSender mpp[tiflash]  ExchangeType: PassThrough",
			"    └─Selection mpp[tiflash]  gt(plus(test.t.a, 1), 20)",
			"      └─TableFullScan mpp[tiflash] table:t keep order:false, stats:pseudo"))
	})
}

func TestMPPLeftSemiJoin(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		// test table
		tk.MustExec("use test")
		tk.MustExec("create table test.t(a int not null, b int null);")
		tk.MustExec("set tidb_allow_mpp=1; set tidb_enforce_mpp=1;")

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
			Warn []string
		}
		integrationSuiteData := GetIntegrationSuiteData()
		integrationSuiteData.LoadTestCases(t, &input, &output, cascades, caller)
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
		}

		tk.MustExec("set tidb_opt_broadcast_cartesian_join=0")
		sql := "explain format='plan_tree' select b in (select b from t) from t"
		plan := strings.Join(testdata.ConvertRowsToStrings(tk.MustQuery(sql).Rows()), "\n")
		require.Contains(t, plan, "mpp[tiflash]  Null-aware left outer semi join")
		require.Contains(t, plan, "ExchangeType: Broadcast")
		tk.MustQuery("show warnings").Check(testkit.Rows())

		// The same hint can select shuffle for the NOT NULL key.
		ordinary := "explain format='plan_tree' select /*+ shuffle_join(r@sel_2) */ a in (select r.a from t r) from t"
		plan = strings.Join(testdata.ConvertRowsToStrings(tk.MustQuery(ordinary).Rows()), "\n")
		require.Contains(t, plan, "ExchangeType: HashPartition")

		// A SHUFFLE_JOIN hint must not partition null-aware IN keys across tasks.
		hinted := "explain format='plan_tree' select /*+ shuffle_join(r@sel_2) */ b in (select r.b from t r) from t"
		plan = strings.Join(testdata.ConvertRowsToStrings(tk.MustQuery(hinted).Rows()), "\n")
		require.Contains(t, plan, "mpp[tiflash]  Null-aware left outer semi join")
		require.Contains(t, plan, "ExchangeType: Broadcast")
		require.NotContains(t, plan, "ExchangeType: HashPartition")

		tk.MustExec("set tidb_broadcast_join_threshold_size=0, tidb_broadcast_join_threshold_count=0")
		plan = strings.Join(testdata.ConvertRowsToStrings(tk.MustQuery(sql).Rows()), "\n")
		require.Contains(t, plan, "HashJoin root  Null-aware left outer semi join")
		require.Contains(t, strings.Join(testdata.ConvertRowsToStrings(tk.MustQuery("show warnings").Rows()), "\n"), "null-aware joins require a broadcast join")
	})
}

func TestMPPOuterJoinBuildSideForBroadcastJoin(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists a")
		tk.MustExec("create table a(id int, value int)")
		tk.MustExec("insert into a values(1,2),(2,3)")
		tk.MustExec("analyze table a all columns")
		tk.MustExec("drop table if exists b")
		tk.MustExec("create table b(id int, value int)")
		tk.MustExec("insert into b values(1,2),(2,3),(3,4)")
		tk.MustExec("analyze table b all columns")
		// Create virtual tiflash replica info.
		testkit.SetTiFlashReplica(t, dom, "test", "a")
		testkit.SetTiFlashReplica(t, dom, "test", "b")

		tk.MustExec("set @@session.tidb_isolation_read_engines = 'tiflash'")
		tk.MustExec("set @@session.tidb_opt_mpp_outer_join_fixed_build_side = 0")
		tk.MustExec("set @@session.tidb_broadcast_join_threshold_size = 10000")
		tk.MustExec("set @@session.tidb_broadcast_join_threshold_count = 10000")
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
				output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery(tt).Rows())
			})
			res := tk.MustQuery(tt)
			res.Check(testkit.Rows(output[i].Plan...))
		}
	})
}

func TestMPPOuterJoinBuildSideForShuffleJoinWithFixedBuildSide(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists a")
		tk.MustExec("create table a(id int, value int, index idx(id, value))")
		tk.MustExec("insert into a values(1,2),(2,3)")
		tk.MustExec("analyze table a")
		tk.MustExec("drop table if exists b")
		tk.MustExec("create table b(id int, value int, index idx(id, value))")
		tk.MustExec("insert into b values(1,2),(2,3),(3,4)")
		tk.MustExec("analyze table b")
		// Create virtual tiflash replica info.
		testkit.SetTiFlashReplica(t, dom, "test", "a")
		testkit.SetTiFlashReplica(t, dom, "test", "b")
		tk.MustExec("set @@session.tidb_isolation_read_engines = 'tiflash'")
		tk.MustExec("set @@session.tidb_opt_mpp_outer_join_fixed_build_side = 1")
		tk.MustExec("set @@session.tidb_broadcast_join_threshold_size = 0")
		tk.MustExec("set @@session.tidb_broadcast_join_threshold_count = 0")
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
				output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery(tt).Rows())
			})
			res := tk.MustQuery(tt)
			res.Check(testkit.Rows(output[i].Plan...))
		}
	})
}

func TestMPPOuterJoinBuildSideForShuffleJoin(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists a")
		tk.MustExec("create table a(id int, value int)")
		tk.MustExec("insert into a values(1,2),(2,3)")
		tk.MustExec("analyze table a all columns")
		tk.MustExec("drop table if exists b")
		tk.MustExec("create table b(id int, value int)")
		tk.MustExec("insert into b values(1,2),(2,3),(3,4)")
		tk.MustExec("analyze table b all columns")
		// Create virtual tiflash replica info.
		testkit.SetTiFlashReplica(t, dom, "test", "a")
		testkit.SetTiFlashReplica(t, dom, "test", "b")

		tk.MustExec("set @@session.tidb_isolation_read_engines = 'tiflash'")
		tk.MustExec("set @@session.tidb_opt_mpp_outer_join_fixed_build_side = 0")
		tk.MustExec("set @@session.tidb_broadcast_join_threshold_size = 0")
		tk.MustExec("set @@session.tidb_broadcast_join_threshold_count = 0")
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
				output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery(tt).Rows())
			})
			res := tk.MustQuery(tt)
			res.Check(testkit.Rows(output[i].Plan...))
		}
	})
}

func TestMPPShuffledJoin(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists d1_t")
		tk.MustExec("create table d1_t(d1_k int, value int)")
		tk.MustExec("insert into d1_t values(1,2),(2,3)")
		tk.MustExec("insert into d1_t values(1,2),(2,3)")
		tk.MustExec("analyze table d1_t all columns")
		tk.MustExec("drop table if exists d2_t")
		tk.MustExec("create table d2_t(d2_k decimal(10,2), value int)")
		tk.MustExec("insert into d2_t values(10.11,2),(10.12,3)")
		tk.MustExec("insert into d2_t values(10.11,2),(10.12,3)")
		tk.MustExec("analyze table d2_t all columns")
		tk.MustExec("drop table if exists d3_t")
		tk.MustExec("create table d3_t(d3_k date, value int)")
		tk.MustExec("insert into d3_t values(date'2010-01-01',2),(date'2010-01-02',3)")
		tk.MustExec("insert into d3_t values(date'2010-01-01',2),(date'2010-01-02',3)")
		tk.MustExec("analyze table d3_t all columns")
		tk.MustExec("drop table if exists fact_t")
		tk.MustExec("create table fact_t(d1_k int, d2_k decimal(10,2), d3_k date, col1 int, col2 int, col3 int)")
		tk.MustExec("insert into fact_t values(1,10.11,date'2010-01-01',1,2,3),(1,10.11,date'2010-01-02',1,2,3),(1,10.12,date'2010-01-01',1,2,3),(1,10.12,date'2010-01-02',1,2,3)")
		tk.MustExec("insert into fact_t values(2,10.11,date'2010-01-01',1,2,3),(2,10.11,date'2010-01-02',1,2,3),(2,10.12,date'2010-01-01',1,2,3),(2,10.12,date'2010-01-02',1,2,3)")
		tk.MustExec("insert into fact_t values(2,10.11,date'2010-01-01',1,2,3),(2,10.11,date'2010-01-02',1,2,3),(2,10.12,date'2010-01-01',1,2,3),(2,10.12,date'2010-01-02',1,2,3)")
		tk.MustExec("insert into fact_t values(2,10.11,date'2010-01-01',1,2,3),(2,10.11,date'2010-01-02',1,2,3),(2,10.12,date'2010-01-01',1,2,3),(2,10.12,date'2010-01-02',1,2,3)")
		tk.MustExec("analyze table fact_t all columns")

		// Create virtual tiflash replica info.
		testkit.SetTiFlashReplica(t, dom, "test", "fact_t")
		testkit.SetTiFlashReplica(t, dom, "test", "d1_t")
		testkit.SetTiFlashReplica(t, dom, "test", "d2_t")
		testkit.SetTiFlashReplica(t, dom, "test", "d3_t")

		tk.MustExec("set @@session.tidb_isolation_read_engines = 'tiflash'")
		tk.MustExec("set @@session.tidb_allow_mpp = 1")
		tk.MustExec("set @@session.tidb_broadcast_join_threshold_size = 1")
		tk.MustExec("set @@session.tidb_broadcast_join_threshold_count = 1")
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
				output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery(tt).Rows())
			})
			res := tk.MustQuery(tt)
			res.Check(testkit.Rows(output[i].Plan...))
		}
	})
}

func TestMPPJoinWithCanNotFoundColumnInSchemaColumnsError(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t1")
		tk.MustExec("create table t1(id int, v1 decimal(20,2), v2 decimal(20,2))")
		tk.MustExec("create table t2(id int, v1 decimal(10,2), v2 decimal(10,2))")
		tk.MustExec("create table t3(id int, v1 decimal(10,2), v2 decimal(10,2))")
		tk.MustExec("insert into t1 values(1,1,1),(2,2,2)")
		tk.MustExec("insert into t2 values(1,1,1),(2,2,2),(3,3,3),(4,4,4),(5,5,5),(6,6,6),(7,7,7),(8,8,8)")
		tk.MustExec("insert into t3 values(1,1,1)")
		tk.MustExec("analyze table t1 all columns")
		tk.MustExec("analyze table t2 all columns")
		tk.MustExec("analyze table t3 all columns")

		testkit.SetTiFlashReplica(t, dom, "test", "t1")
		testkit.SetTiFlashReplica(t, dom, "test", "t2")
		testkit.SetTiFlashReplica(t, dom, "test", "t3")

		tk.MustExec("set @@session.tidb_isolation_read_engines = 'tiflash'")
		tk.MustExec("set @@session.tidb_enforce_mpp = 1")
		tk.MustExec("set @@session.tidb_broadcast_join_threshold_size = 0")
		tk.MustExec("set @@session.tidb_broadcast_join_threshold_count = 0")
		tk.MustExec("set @@session.tidb_opt_mpp_outer_join_fixed_build_side = 0")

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
				output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery(tt).Rows())
			})
			res := tk.MustQuery(tt)
			res.Check(testkit.Rows(output[i].Plan...))
		}
	})
}

func TestMPPWithHashExchangeUnderNewCollation(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists table_1")
		tk.MustExec("create table table_1(id int not null, value char(10), index idx(id, value)) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci;")
		tk.MustExec("insert into table_1 values(1,'1'),(2,'2')")
		tk.MustExec("drop table if exists table_2")
		tk.MustExec("create table table_2(id int not null, value char(10), index idx(id, value)) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;")
		tk.MustExec("insert into table_2 values(1,'1'),(2,'2')")
		tk.MustExec("analyze table table_1")
		tk.MustExec("analyze table table_2")

		// Create virtual tiflash replica info.
		testkit.SetTiFlashReplica(t, dom, "test", "table_1")
		testkit.SetTiFlashReplica(t, dom, "test", "table_2")

		tk.MustExec("set @@session.tidb_isolation_read_engines = 'tiflash'")
		tk.MustExec("set @@session.tidb_allow_mpp = 1")
		tk.MustExec("set @@session.tidb_broadcast_join_threshold_count = 0")
		tk.MustExec("set @@session.tidb_broadcast_join_threshold_size = 0")
		tk.MustExec("set @@session.tidb_hash_exchange_with_new_collation = 1")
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
				output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery(tt).Rows())
			})
			res := tk.MustQuery(tt)
			res.Check(testkit.Rows(output[i].Plan...))
		}
	})
}

func TestMPPWithBroadcastExchangeUnderNewCollation(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists table_1")
		tk.MustExec("create table table_1(id int not null, value char(10), index idx(id, value))")
		tk.MustExec("insert into table_1 values(1,'1'),(2,'2')")
		tk.MustExec("analyze table table_1")

		// Create virtual tiflash replica info.
		testkit.SetTiFlashReplica(t, dom, "test", "table_1")

		tk.MustExec("set @@session.tidb_isolation_read_engines = 'tiflash'")
		tk.MustExec("set @@session.tidb_allow_mpp = 1")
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
				output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery(tt).Rows())
			})
			res := tk.MustQuery(tt)
			res.Check(testkit.Rows(output[i].Plan...))
		}
	})
}

func TestMPPAvgRewrite(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists table_1")
		tk.MustExec("create table table_1(id int not null, value decimal(10,2), index idx(id, value))")
		tk.MustExec("insert into table_1 values(1,1),(2,2)")
		tk.MustExec("analyze table table_1")

		// Create virtual tiflash replica info.
		testkit.SetTiFlashReplica(t, dom, "test", "table_1")

		tk.MustExec("set @@session.tidb_isolation_read_engines = 'tiflash'")
		tk.MustExec("set @@session.tidb_allow_mpp = 1")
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
				output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery(tt).Rows())
			})
			res := tk.MustQuery(tt)
			res.Check(testkit.Rows(output[i].Plan...))
		}
	})
}

func TestMppUnionAll(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		tk.MustExec("drop table if exists t1")
		tk.MustExec("create table t (a int not null, b int, c varchar(20))")
		tk.MustExec("create table t1 (a int, b int not null, c double)")

		// Create virtual tiflash replica info.
		testkit.SetTiFlashReplica(t, dom, "test", "t")
		testkit.SetTiFlashReplica(t, dom, "test", "t1")
		tk.MustExec("set @@tidb_allow_mpp=1")
		tk.MustExec("set @@tidb_enforce_mpp=1")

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
				output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery(tt).Rows())
			})
			res := tk.MustQuery(tt)
			res.Check(testkit.Rows(output[i].Plan...))
		}
	})
}

func TestMppJoinDecimal(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		tk.MustExec("drop table if exists tt")
		tk.MustExec("create table t (c1 decimal(8, 5), c2 decimal(9, 5), c3 decimal(9, 4) NOT NULL, c4 decimal(8, 4) NOT NULL, c5 decimal(40, 20))")
		tk.MustExec("create table tt (pk int(11) NOT NULL AUTO_INCREMENT primary key,col_varchar_64 varchar(64),col_char_64_not_null char(64) NOT null, col_decimal_30_10_key decimal(30,10), col_tinyint tinyint, col_varchar_key varchar(1), key col_decimal_30_10_key (col_decimal_30_10_key), key col_varchar_key(col_varchar_key));")
		tk.MustExec("analyze table t")
		tk.MustExec("analyze table tt")

		// Create virtual tiflash replica info.
		testkit.SetTiFlashReplica(t, dom, "test", "t")
		testkit.SetTiFlashReplica(t, dom, "test", "tt")

		tk.MustExec("set @@tidb_allow_mpp=1;")
		tk.MustExec("set @@session.tidb_broadcast_join_threshold_size = 1")
		tk.MustExec("set @@session.tidb_broadcast_join_threshold_count = 1")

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
				output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery(tt).Rows())
			})
			res := tk.MustQuery(tt)
			res.Check(testkit.Rows(output[i].Plan...))
		}
	})
}

func TestMppJoinExchangeColumnPrune(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		tk.MustExec("drop table if exists tt")
		tk.MustExec("create table t (c1 int, c2 int, c3 int NOT NULL, c4 int NOT NULL, c5 int)")
		tk.MustExec("create table tt (b1 int)")
		tk.MustExec("analyze table t")
		tk.MustExec("analyze table tt")

		// Create virtual tiflash replica info.
		testkit.SetTiFlashReplica(t, dom, "test", "t")
		testkit.SetTiFlashReplica(t, dom, "test", "tt")

		tk.MustExec("set @@tidb_allow_mpp=1;")
		tk.MustExec("set @@tidb_enforce_mpp=1;")
		tk.MustExec("set @@session.tidb_broadcast_join_threshold_size = 1")
		tk.MustExec("set @@session.tidb_broadcast_join_threshold_count = 1")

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
				output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery(tt).Rows())
			})
			res := tk.MustQuery(tt)
			res.Check(testkit.Rows(output[i].Plan...))
		}
	})
}

func TestMppFineGrainedJoinAndAgg(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		tk.MustExec("drop table if exists tt")
		tk.MustExec("create table t (c1 int, c2 int, c3 int NOT NULL, c4 int NOT NULL, c5 int)")
		tk.MustExec("create table tt (b1 int)")
		tk.MustExec("analyze table t")
		tk.MustExec("analyze table tt")

		instances := []string{
			"tiflash,127.0.0.1:3933,127.0.0.1:7777,,",
			"tikv,127.0.0.1:11080,127.0.0.1:10080,,",
		}
		fpName := "github.com/pingcap/tidb/pkg/infoschema/mockStoreServerInfo"
		fpExpr := `return("` + strings.Join(instances, ";") + `")`
		require.NoError(t, failpoint.Enable(fpName, fpExpr))
		defer func() { require.NoError(t, failpoint.Disable(fpName)) }()
		fpName2 := "github.com/pingcap/tidb/pkg/planner/core/mockTiFlashStreamCountUsingMinLogicalCores"
		require.NoError(t, failpoint.Enable(fpName2, `return("8")`))
		defer func() { require.NoError(t, failpoint.Disable(fpName2)) }()

		// Create virtual tiflash replica info.
		testkit.SetTiFlashReplica(t, dom, "test", "t")
		testkit.SetTiFlashReplica(t, dom, "test", "tt")

		tk.MustExec("set @@tidb_allow_mpp=1;")
		tk.MustExec("set @@tidb_enforce_mpp=1;")
		tk.MustExec("set @@session.tidb_broadcast_join_threshold_size = 1")
		tk.MustExec("set @@session.tidb_broadcast_join_threshold_count = 1")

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
				output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery(tt).Rows())
			})
			res := tk.MustQuery(tt)
			res.Check(testkit.Rows(output[i].Plan...))
		}
	})
}

func TestMppAggTopNWithJoin(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")

		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (id int, value decimal(6,3))")
		tk.MustExec("analyze table t")

		// Create virtual tiflash replica info.
		is := dom.InfoSchema()
		tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{
			Count:     1,
			Available: true,
		}

		tk.MustExec(" set @@tidb_allow_mpp=1;")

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
				output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery(tt).Rows())
			})
			res := tk.MustQuery(tt)
			res.Check(testkit.Rows(output[i].Plan...))
		}
	})
}

func TestRejectSortForMPP(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (id int, value decimal(6,3), name char(128))")
		tk.MustExec("analyze table t")

		// Create virtual tiflash replica info.
		is := dom.InfoSchema()
		tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{
			Count:     1,
			Available: true,
		}

		tk.MustExec("set @@tidb_allow_mpp=1; set @@tidb_enforce_mpp=1;")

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
				output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery(tt).Rows())
			})
			res := tk.MustQuery(tt)
			res.Check(testkit.Rows(output[i].Plan...))
		}
	})
}

func TestPushDownSelectionForMPP(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (id int, value decimal(6,3), name char(128))")
		tk.MustExec("analyze table t")

		// Create virtual tiflash replica info.
		is := dom.InfoSchema()
		tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{
			Count:     1,
			Available: true,
		}

		tk.MustExec("set @@tidb_allow_mpp=1; set @@tidb_enforce_mpp=1;")
		tk.MustExec("set @@tidb_isolation_read_engines='tiflash,tidb';")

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
				output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery(tt).Rows())
			})
			res := tk.MustQuery(tt)
			res.Check(testkit.Rows(output[i].Plan...))
		}
	})
}

func TestPushDownProjectionForMPP(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (id int, value decimal(6,3), name char(128))")
		tk.MustExec("analyze table t")

		// Create virtual tiflash replica info.
		is := dom.InfoSchema()
		tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{
			Count:     1,
			Available: true,
		}

		tk.MustExec("set @@tidb_allow_mpp=1; set @@tidb_enforce_mpp=1;")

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
				output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery(tt).Rows())
			})
			res := tk.MustQuery(tt)
			res.Check(testkit.Rows(output[i].Plan...))
		}
	})
}

func TestPushDownAggForMPP(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (id int, value decimal(6,3))")
		tk.MustExec("analyze table t")

		// Create virtual tiflash replica info.
		is := dom.InfoSchema()
		tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{
			Count:     1,
			Available: true,
		}

		tk.MustExec(" set @@tidb_allow_mpp=1; set @@tidb_broadcast_join_threshold_count = 1; set @@tidb_broadcast_join_threshold_size=1;")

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
				output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery(tt).Rows())
			})
			res := tk.MustQuery(tt)
			res.Check(testkit.Rows(output[i].Plan...))
		}
	})
}

func TestMppVersion(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t(a bigint, b bigint)")
		tk.MustExec("set @@tidb_allow_mpp=1; set @@tidb_enforce_mpp=1")
		tk.MustExec("set @@tidb_isolation_read_engines = 'tiflash'")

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
			Warn []string
		}
		integrationSuiteData := GetIntegrationSuiteData()
		integrationSuiteData.LoadTestCases(t, &input, &output, cascades, caller)
		for i, tt := range input {
			setStmt := strings.HasPrefix(tt, "set")
			testdata.OnRecord(func() {
				output[i].SQL = tt
				if !setStmt {
					output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery(tt).Rows())
					output[i].Warn = testdata.ConvertSQLWarnToStrings(tk.Session().GetSessionVars().StmtCtx.GetWarnings())
				}
			})
			if setStmt {
				tk.MustExec(tt)
			} else {
				tk.MustQuery(tt).Check(testkit.Rows(output[i].Plan...))
				require.Equal(t, output[i].Warn, testdata.ConvertSQLWarnToStrings(tk.Session().GetSessionVars().StmtCtx.GetWarnings()))
			}
		}

		// issue:52828
		tk.MustExec("DROP TABLE IF EXISTS b")
		tk.MustExec("CREATE TABLE b (col_int int(11) DEFAULT NULL, col_datetime_not_null datetime NOT NULL, col_int_not_null int(11) NOT NULL, col_decimal_not_null decimal(10,0) NOT NULL)")
		tk.MustExec("INSERT INTO b VALUES (0,'2001-09-16 00:00:00',1,1622212608)")
		tk.MustExec("DROP TABLE IF EXISTS c")
		tk.MustExec("CREATE TABLE c (pk int(11) NOT NULL, col_decimal_not_null decimal(10,0) NOT NULL)")
		tk.MustExec("INSERT INTO C VALUES (30,-636485632); INSERT INTO c VALUES (50,-1094713344)")
		tk.MustExec("DROP TABLE IF EXISTS dd")
		tk.MustExec("CREATE TABLE dd (col_varchar_10 varchar(10) DEFAULT NULL, col_varchar_10_not_null varchar(10) NOT NULL, pk int(11), col_int_not_null int(11) NOT NULL)")
		tk.MustExec("INSERT INTO dd VALUES ('','t',1,-1823473664), ('for','p',2,1150025728), ('p','',3,2014511104), ('y','this',4,0), ('y','w',5,-510132224)")
		tk.MustExec("analyze table b")
		tk.MustExec("analyze table c")
		tk.MustExec("analyze table dd")

		// Create virtual tiflash replica info.
		testkit.SetTiFlashReplica(t, dom, "test", "b")
		testkit.SetTiFlashReplica(t, dom, "test", "c")
		testkit.SetTiFlashReplica(t, dom, "test", "dd")

		tk.MustExec("set @@tidb_allow_mpp=1; set @@tidb_enforce_mpp=1")
		tk.MustExec("set @@tidb_isolation_read_engines = 'tiflash'")
		tk.MustExec("set @@tidb_broadcast_join_threshold_size = 0")
		tk.MustExec("set @@tidb_broadcast_join_threshold_count = 0")
		tk.MustQuery("explain format = 'plan_tree' select /* issue:52828 */ MAX( OUTR . col_int ) AS X FROM C AS OUTR2 INNER JOIN B AS OUTR ON ( OUTR2 . col_decimal_not_null = OUTR . col_decimal_not_null AND OUTR2 . pk = OUTR . col_int_not_null ) " +
			"WHERE OUTR . col_decimal_not_null IN ( SELECT INNR . col_int_not_null + 1 AS Y FROM DD AS INNR WHERE INNR . pk > INNR . pk OR INNR . col_varchar_10_not_null >= INNR . col_varchar_10 ) GROUP BY OUTR . col_datetime_not_null")
	})
}

func TestMPPProjectionDropsShuffleKey(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table b (d decimal(10,0) not null)")
	tk.MustExec("create table c (d decimal(10,0) not null)")
	tk.MustExec("create table dd (i bigint not null)")
	tk.MustExec("insert into b values (10)")
	tk.MustExec("insert into c values (10), (20)")
	tk.MustExec("insert into dd values (10), (20), (30)")
	for _, table := range []string{"b", "c", "dd"} {
		testkit.SetTiFlashReplica(t, dom, "test", table)
	}
	tk.MustExec("analyze table b, c, dd")
	tk.MustExec("set tidb_allow_mpp = on, tidb_enforce_mpp = on, tidb_isolation_read_engines = 'tiflash'")
	tk.MustExec("set tidb_broadcast_join_threshold_size = 0, tidb_broadcast_join_threshold_count = 0")
	const query = "select b.d from c join b on c.d = b.d where exists (select 1 from dd where dd.i = b.d)"
	plan := tk.MustQuery("explain format = 'plan_tree' " + query)
	plan.MultiCheckContain([]string{"mpp[tiflash]", "semi join", "cast(test.b.d,"})
}

func TestMPPRollupRepartitionsAfterExpand(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	for _, table := range []string{"t", "t2", "t3"} {
		tk.MustExec("create table " + table + " (k int not null)")
		testkit.SetTiFlashReplica(t, dom, "test", table)
	}
	tk.MustExec("insert into t values (1),(2),(3),(4),(5),(6),(7),(8),(9)")
	tk.MustExec("insert into t2 values (1),(2),(3),(4)")
	tk.MustExec("insert into t3 values (1),(2),(3),(4)")
	tk.MustExec("analyze table t, t2, t3")
	tk.MustExec("set tidb_allow_mpp = on, tidb_enforce_mpp = on, tidb_isolation_read_engines = 'tiflash'")
	tk.MustExec("set tidb_broadcast_join_threshold_size = 0, tidb_broadcast_join_threshold_count = 0")
	plan := tk.MustQuery(`explain format='plan_tree'
		select g.k, g.n, t3.k from (
			select /*+ mpp_1phase_agg() hash_join_build(t2) */ t.k, count(*) n
			from t join t2 on t.k = t2.k group by t.k with rollup
		) g left join t3 on g.k = t3.k`).String()
	// Rows for the grand total must be shuffled together after Expand sets the grouping key to NULL.
	require.Regexp(t, `HashAgg.*\n.*ExchangeReceiver.*\n`+
		`.*ExchangeSender.*HashPartition.*Hash Cols: \[name: Column, collate: binary\] *\n`+
		`.*Expand .*level-projection:\[<nil>->Column,`, plan)
}

func TestMPPProjectionWithCompositeShuffleJoin(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table l(a int not null, b int not null)")
	tk.MustExec("create table r(c int not null, d int not null)")
	tk.MustExec("create table lk(k int not null)")
	tk.MustExec("create table rk(k int not null)")
	tk.MustExec("insert into lk values (1),(2),(3),(4),(5),(6),(7),(8)")
	tk.MustExec("insert into rk select k from lk")
	tk.MustExec("insert into l select lk.k, rk.k from lk, rk")
	tk.MustExec("insert into r select a, b from l")
	for _, table := range []string{"l", "r", "lk", "rk"} {
		testkit.SetTiFlashReplica(t, dom, "test", table)
	}
	tk.MustExec("analyze table l,r,lk,rk")
	tk.MustExec("set tidb_allow_mpp = on, tidb_enforce_mpp = on, tidb_isolation_read_engines = 'tiflash'")
	tk.MustExec("set tidb_broadcast_join_threshold_size = 0, tidb_broadcast_join_threshold_count = 0")

	// The lower joins partition on l.a and r.d, which belong to different
	// equalities of the upper join.
	const query = `select x.a,x.b,x.z,y.z from
		(select l.a,l.b,l.a+100 z from lk join l on l.a=lk.k
		 group by l.a,l.b order by count(*)) x join
		(select r.c,r.d,r.c+100 z from rk join r on r.d=rk.k
		 group by r.c,r.d order by count(*)) y on x.a=y.c and x.b=y.d`
	const (
		hashAB = "[name: test.l.a, collate: binary], [name: test.l.b, collate: binary]"
		hashCD = "[name: test.r.c, collate: binary], [name: test.r.d, collate: binary]"
	)
	checkUpperJoin := func(query string, joinType string, wantHashCols ...string) {
		tk.MustQuery("explain " + query)
		explain := tk.Session().GetSessionVars().StmtCtx.GetPlan().(*core.Explain)
		for _, op := range core.FlattenPhysicalPlan(explain.TargetPlan, false).Main {
			join, ok := op.Origin.(*physicalop.PhysicalHashJoin)
			// The plan is flattened from top to bottom, so the first join is the upper one.
			if !ok {
				continue
			}
			require.GreaterOrEqual(t, len(join.EqualConditions), 2, query)
			require.Equal(t, joinType, join.JoinType.String(), query)
			require.True(t, join.MppShuffleJoin, query)
			for i, want := range wantHashCols {
				receiver, ok := join.Children()[i].(*physicalop.PhysicalExchangeReceiver)
				if want == "" {
					require.False(t, ok, "child %d should reuse the distribution of the lower join: %s", i, query)
					continue
				}
				require.True(t, ok, "child %d should be repartitioned: %s", i, query)
				sender := receiver.GetExchangeSender()
				require.Equal(t, property.HashType.ToExchangeType(), sender.ExchangeType, query)
				require.Equal(t, want, string(property.ExplainColumnList(tk.Session().GetExprCtx().GetEvalCtx(), sender.HashCols)), query)
			}
			return
		}
		t.Fatalf("missing upper shuffle join: %s", query)
	}
	checkUpperJoin(query, "inner join", hashAB, hashCD)

	// issue:74873, no projection separates the upper join from the lower joins,
	// so the upper join can reuse their distributions. It may do so only when both
	// of them come from the same equality.
	const (
		joinQuery = `select /*+ shuffle_join(x,y) */ x.*,y.* from
			(select /*+ shuffle_join(l,lk) */ * from l left join lk on l.%s=lk.k) x %s
			(select /*+ shuffle_join(r,rk) */ * from r left join rk on r.%s=rk.k) y
			on x.a=y.c and x.b=y.d`
		semiJoinQuery = `select x.* from
			(select /*+ shuffle_join(l,lk) */ * from l left join lk on l.%s=lk.k) x where %s
			(select /*+ shuffle_join(r,rk) */ 1 from r left join rk on r.%s=rk.k
			 where x.a=r.c and x.b=r.d and ifnull(x.k,0)<=ifnull(rk.k,0))`
	)
	for _, tc := range []struct {
		query    string
		join     string
		joinType string
	}{
		{joinQuery, "straight_join", "inner join"},
		{joinQuery, "left join", "left outer join"},
		{joinQuery, "right join", "right outer join"},
		{semiJoinQuery, "exists", "semi join"},
		{semiJoinQuery, "not exists", "anti semi join"},
	} {
		checkUpperJoin(fmt.Sprintf(tc.query, "a", tc.join, "d"), tc.joinType, hashAB, hashCD)
		checkUpperJoin(fmt.Sprintf(tc.query, "b", tc.join, "c"), tc.joinType, hashAB, hashCD)
		checkUpperJoin(fmt.Sprintf(tc.query, "a", tc.join, "c"), tc.joinType, "", "")
		checkUpperJoin(fmt.Sprintf(tc.query, "b", tc.join, "d"), tc.joinType, "", "")
	}

	// The lower joins partition on the same two equalities of the upper join but in
	// different orders, (l.a, l.b) and (r.d, r.c), so the hash values are different.
	checkUpperJoin(`select /*+ shuffle_join(x,y) */ x.*,y.* from
		(select /*+ shuffle_join(l,lk) */ * from l left join lk on l.a=lk.k and l.b=lk.k) x straight_join
		(select /*+ shuffle_join(r,rk) */ * from r left join rk on r.d=rk.k and r.c=rk.k) y
		on x.a=y.c and x.b=y.d and x.k=y.k`, "inner join",
		hashAB+", [name: test.lk.k, collate: binary]", hashCD+", [name: test.rk.k, collate: binary]")
}

func TestMPPJoinWithRemoveUselessExchange(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec(`CREATE TABLE t1 (
    v1 INT NOT NULL,
    v2 INT NOT NULL,
    PRIMARY KEY (v1)
);`)
		tk.MustExec(`CREATE TABLE t2 (
    v1 INT NOT NULL,
    v2 INT NOT NULL,
    PRIMARY KEY (v1)
);`)
		tk.MustExec(`CREATE TABLE t3 (
    v1 INT NOT NULL,
    v2 INT NOT NULL,
    PRIMARY KEY (v1)
);`)
		tk.MustExec(`CREATE TABLE t4 (
    v1 INT NOT NULL,
    v2 INT NOT NULL,
    PRIMARY KEY (v1)
);`)
		testkit.SetTiFlashReplica(t, dom, "test", "t1")
		testkit.SetTiFlashReplica(t, dom, "test", "t2")
		testkit.SetTiFlashReplica(t, dom, "test", "t3")
		testkit.SetTiFlashReplica(t, dom, "test", "t4")
		var input []string
		var output []struct {
			SQL  string
			Plan []string
			Warn []string
		}
		integrationSuiteData := GetIntegrationSuiteData()
		integrationSuiteData.LoadTestCases(t, &input, &output, cascades, caller)
		for i, tt := range input {
			setStmt := strings.HasPrefix(tt, "set")
			testdata.OnRecord(func() {
				output[i].SQL = tt
				if !setStmt {
					output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery(tt).Rows())
					output[i].Warn = testdata.ConvertSQLWarnToStrings(tk.Session().GetSessionVars().StmtCtx.GetWarnings())
				}
			})
			if setStmt {
				tk.MustExec(tt)
			} else {
				tk.MustQuery(tt).Check(testkit.Rows(output[i].Plan...))
				require.Equal(t, output[i].Warn, testdata.ConvertSQLWarnToStrings(tk.Session().GetSessionVars().StmtCtx.GetWarnings()))
			}
		}
	})
}

func TestMPPJoinWithoutUselessExchange(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t1")
		tk.MustExec("create table t1(id int, v1 decimal(20,2), v2 decimal(20,2))")
		tk.MustExec("create table t2(id int, v1 decimal(10,2), v2 decimal(10,2))")
		tk.MustExec("create table t3(id int, v1 decimal(10,2), v2 decimal(10,2))")
		tk.MustExec("insert into t1 values(1,1,1),(2,2,2)")
		tk.MustExec("insert into t2 values(1,1,1),(2,2,2),(3,3,3),(4,4,4),(5,5,5),(6,6,6),(7,7,7),(8,8,8)")
		tk.MustExec("insert into t3 values(1,1,1)")
		tk.MustExec("analyze table t1 all columns")
		tk.MustExec("analyze table t2 all columns")
		tk.MustExec("analyze table t3 all columns")

		tk.MustExec("create table d1_t(d1_k int, value int)")
		tk.MustExec("create table d2_t(d2_k decimal(10,2), value int)")
		tk.MustExec("create table d3_t(d3_k date, value int)")
		tk.MustExec("create table fact_t(d1_k int, d2_k decimal(10,2), d3_k date, col1 int, col2 int, col3 int)")

		testkit.SetTiFlashReplica(t, dom, "test", "t1")
		testkit.SetTiFlashReplica(t, dom, "test", "t2")
		testkit.SetTiFlashReplica(t, dom, "test", "t3")
		testkit.SetTiFlashReplica(t, dom, "test", "fact_t")
		testkit.SetTiFlashReplica(t, dom, "test", "d1_t")
		testkit.SetTiFlashReplica(t, dom, "test", "d2_t")
		testkit.SetTiFlashReplica(t, dom, "test", "d3_t")

		tk.MustExec("set @@session.tidb_isolation_read_engines = 'tiflash'")
		tk.MustExec("set @@session.tidb_enforce_mpp = 1")
		tk.MustExec("set @@session.tidb_broadcast_join_threshold_size = 0")
		tk.MustExec("set @@session.tidb_broadcast_join_threshold_count = 0")
		tk.MustExec("set @@session.tidb_opt_mpp_outer_join_fixed_build_side = 0")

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
				output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery(tt).Rows())
			})
			res := tk.MustQuery(tt)
			res.Check(testkit.Rows(output[i].Plan...))
		}
	})
}
