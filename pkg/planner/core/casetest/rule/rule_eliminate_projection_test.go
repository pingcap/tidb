// Copyright 2025 PingCAP, Inc.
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
	"fmt"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

func TestEliminateProjectionSuite(t *testing.T) {
	t.Run("TestWithApply", testWithApply)
	t.Run("TestElinimateProjectionWithExpressionIndex", testElinimateProjectionWithExpressionIndex)
	t.Run("TestEliminateProjectionSideEffectsAndVolatile", testEliminateProjectionSideEffectsAndVolatile)
}

func testWithApply(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("drop table if exists t11, t22")
	tk.MustExec("create table t11(id int, name varchar(20))")
	tk.MustExec("create table t22(id int, name varchar(20))")
	tk.MustExec("insert into t11(id, name) values(1, 'test')")
	tk.MustExec("insert into t22(id, name) values(1, 'test')")

	sqls := []string{
		`with temp as (
select id from t22 order by name
)
select (select name from t11 where id = (case when temp.id = 1 then temp.id else temp.id end)) = 'test'
from temp where id = 1`,
		`with temp as (
select id from t22
)
select (select name from t11 where id = (case when temp.id = 1 then temp.id else temp.id end)) = 'test'
from temp where id = 1`,
	}
	for _, sql := range sqls {
		tk.MustQuery(sql).Check(testkit.Rows("1"))
		planRows := tk.MustQuery("explain " + sql).Rows()
		hasApply := false
		for _, row := range planRows {
			if strings.Contains(fmt.Sprintf("%v", row), "Apply") {
				hasApply = true
				break
			}
		}
		require.True(t, hasApply, "plan should contain Apply, sql: %s", sql)
	}
}

func testElinimateProjectionWithExpressionIndex(t *testing.T) {
	originCfg := config.GetGlobalConfig()
	newCfg := *originCfg
	newCfg.Experimental.AllowsExpressionIndex = true
	config.StoreGlobalConfig(&newCfg)
	defer func() {
		config.StoreGlobalConfig(originCfg)
	}()

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("drop table if exists t1, t2;")
	tk.MustExec(`CREATE TABLE t1 (
		namespace_id char(64) NOT NULL,
		run_id char(64) NOT NULL,
		start_time datetime(6) NOT NULL,
		execution_time datetime(6) NOT NULL,
		workflow_id varchar(255) NOT NULL,
		status int NOT NULL,
		close_time datetime(6) DEFAULT NULL,
		PRIMARY KEY (namespace_id,run_id) /*T![clustered_index] CLUSTERED */,
		KEY by_execution_time (namespace_id,execution_time,(coalesce(close_time, cast(_utf8mb4'9999-12-31 23:59:59' as datetime))),start_time,run_id),
		KEY by_workflow_id (namespace_id,workflow_id,(coalesce(close_time, cast(_utf8mb4'9999-12-31 23:59:59' as datetime))),start_time,run_id)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;`)

	tk.MustExec(`CREATE TABLE t2 (
		namespace_id CHAR(64) NOT NULL,
		run_id CHAR(64) NOT NULL
	);`)

	// This issue can reproduce by running 20 times.
	for i := 0; i < 20; i++ {
		tk.MustQuery(`SELECT close_time
		FROM t1
		LEFT JOIN t2
		USING (namespace_id,run_id)
		ORDER BY  coalesce(close_time, CAST('9999-12-31 23:59:59' AS DATETIME));`).Check(testkit.Rows())
	}
}

func testEliminateProjectionSideEffectsAndVolatile(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t1")
		tk.MustExec("create table t1(id int primary key)")
		tk.MustExec("insert into t1 values (1), (2)")
		tk.MustExec("drop sequence if exists seq")
		tk.MustExec("create sequence seq")

		// Side-effecting functions must not be duplicated by projection elimination.
		tk.MustQuery("SELECT x, x AS x2 FROM (SELECT nextval(seq) AS x FROM t1) d").
			Check(testkit.Rows("1 1", "2 2"))
		// Side-effecting functions must not be pruned by PruneColumns.
		tk.MustQuery("SELECT 1 FROM (SELECT nextval(seq) AS x FROM t1) d").
			Check(testkit.Rows("1", "1"))
		tk.MustQuery("SELECT lastval(seq)").Check(testkit.Rows("4"))
		tk.MustQuery("SELECT 1 FROM (SELECT setval(seq, 100) AS x FROM t1 WHERE id = 1) d").
			Check(testkit.Rows("1"))
		tk.MustQuery("SELECT nextval(seq)").Check(testkit.Rows("101"))

		// Advisory lock side-effect functions must not be pruned.
		tk.MustQuery("SELECT 1 FROM (SELECT get_lock('proj_prune_lock', 0) AS x FROM t1 WHERE id = 1) d").
			Check(testkit.Rows("1"))
		tk.MustQuery("SELECT is_free_lock('proj_prune_lock')").Check(testkit.Rows("0"))
		tk.MustQuery("SELECT 1 FROM (SELECT release_lock('proj_prune_lock') AS x FROM t1 WHERE id = 1) d").
			Check(testkit.Rows("1"))
		tk.MustQuery("SELECT is_free_lock('proj_prune_lock')").Check(testkit.Rows("1"))

		// Volatile/non-deterministic functions referenced multiple times must not be duplicated.
		tk.MustQuery("SELECT x = x2 FROM (SELECT x, x AS x2 FROM (SELECT uuid() AS x FROM t1) d) d2").
			Check(testkit.Rows("1", "1"))
		tk.MustQuery("SELECT x = x2 FROM (SELECT x, x AS x2 FROM (SELECT rand() AS x FROM t1) d) d2").
			Check(testkit.Rows("1", "1"))

		// Aggregation over projection must not duplicate side-effecting or multi-referenced volatile expressions.
		tk.MustQuery("SELECT count(distinct x), sum(x) FROM (SELECT nextval(seq) AS x FROM t1) d").
			Check(testkit.Rows("2 205"))
		tk.MustQuery("SELECT min(x) <= max(x) FROM (SELECT uuid() AS x FROM t1) d").
			Check(testkit.Rows("1"))
		uuidAggPlan := fmt.Sprintf("%v", tk.MustQuery("EXPLAIN format='plan_tree' SELECT min(x), max(x) FROM (SELECT uuid() AS x FROM t1) d").Rows())
		require.Equal(t, 1, strings.Count(uuidAggPlan, "uuid()"), uuidAggPlan)
	})
}
