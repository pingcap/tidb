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

package hashjoin

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/errno"
	executormetrics "github.com/pingcap/tidb/pkg/executor/metrics"
	"github.com/pingcap/tidb/pkg/kv"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	promtestutils "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

const (
	disableOneLineJoinFailpoint = "github.com/pingcap/tidb/pkg/planner/core/disableOneLineJoin"
	tpccOneLineJoinQuery        = `select c_discount, c_last, c_credit, w_tax
	from bmsql_customer
	join bmsql_warehouse on (w_id = c_w_id)
	where c_w_id = 321 and c_d_id = 1 and c_id = 2439`

	tpccOneLineJoinPreparedQuery = `select c_discount, c_last, c_credit, w_tax
	from bmsql_customer
	join bmsql_warehouse on (w_id = c_w_id)
	where c_w_id = ? and c_d_id = ? and c_id = ?`
)

func TestOneLineJoinTPCCQueryUsesTwoPointGets(t *testing.T) {
	tk := setupTPCCOneLineJoin(t)

	for _, costModelVersion := range []int{1, 2} {
		t.Run(fmt.Sprintf("cost_model_v%d", costModelVersion), func(t *testing.T) {
			tk.MustExec(fmt.Sprintf("set tidb_cost_model_version=%d", costModelVersion))
			plan := tk.MustQuery("explain format='brief' " + tpccOneLineJoinQuery)
			oneLineJoinCount := 0
			pointGetCount := 0
			for _, row := range plan.Rows() {
				switch strings.TrimLeft(row[0].(string), " \t│├└─") {
				case "OneLineJoin":
					oneLineJoinCount++
				case "Point_Get":
					pointGetCount++
				}
			}
			require.Equalf(t, 1, oneLineJoinCount, "unexpected OneLineJoin count; full plan:\n%s", plan.String())
			require.Equalf(t, 2, pointGetCount, "unexpected Point_Get count; full plan:\n%s", plan.String())
		})
	}
	tk.MustQuery(tpccOneLineJoinQuery).Check(testkit.Rows("0.1250 BARBARBAR GC 0.0825"))
}

func TestOneLineJoinExecutorCounter(t *testing.T) {
	tk := setupTPCCOneLineJoin(t)
	tk.MustHavePlan(tpccOneLineJoinQuery, "OneLineJoin")

	counter := executormetrics.ExecutorCounterOneLineJoinExec
	before := promtestutils.ToFloat64(counter)
	tk.MustQuery(tpccOneLineJoinQuery).Check(testkit.Rows("0.1250 BARBARBAR GC 0.0825"))
	require.Equal(t, before+1, promtestutils.ToFloat64(counter))
}

func TestOneLineJoinReturnsNoRowsWhenEitherPointGetMisses(t *testing.T) {
	testCases := []struct {
		name      string
		deleteSQL string
	}{
		{
			name:      "warehouse_missing",
			deleteSQL: "delete from bmsql_warehouse where w_id = 321",
		},
		{
			name:      "customer_missing",
			deleteSQL: "delete from bmsql_customer where c_w_id = 321 and c_d_id = 1 and c_id = 2439",
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			tk := setupTPCCOneLineJoin(t)
			tk.MustExec(testCase.deleteSQL)
			tk.MustQuery(tpccOneLineJoinQuery).Check(testkit.Rows())
		})
	}
}

func TestOneLineJoinFallsBackToHashJoinWhenDisabled(t *testing.T) {
	tk := setupTPCCOneLineJoin(t)
	testfailpoint.Enable(t, disableOneLineJoinFailpoint, "return(true)")
	tk.MustHavePlan(tpccOneLineJoinQuery, "HashJoin")
}

func TestOneLineJoinSingleSideOutput(t *testing.T) {
	tk := setupTPCCOneLineJoin(t)
	testCases := []struct {
		name string
		sql  string
		row  string
	}{
		{
			name: "left",
			sql: `select c_discount
				from bmsql_customer
				join bmsql_warehouse on (w_id = c_w_id)
				where c_w_id = 321 and c_d_id = 1 and c_id = 2439`,
			row: "0.1250",
		},
		{
			name: "right",
			sql: `select w_tax
				from bmsql_customer
				join bmsql_warehouse on (w_id = c_w_id)
				where c_w_id = 321 and c_d_id = 1 and c_id = 2439`,
			row: "0.0825",
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			tk.MustQuery(testCase.sql).Check(testkit.Rows(testCase.row))
			tk.MustHavePlan(testCase.sql, "OneLineJoin")
		})
	}
}

func TestOneLineJoinForUpdateLocksBothRows(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk1 := setupTPCCOneLineJoinWithStore(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")

	lockingSQL := tpccOneLineJoinQuery + " for update"
	tk1.MustQuery("explain format='brief' " + lockingSQL).MultiCheckContain([]string{"SelectLock", "OneLineJoin"})

	// Execute the locking join in the first session. The SelectLock above
	// OneLineJoin should lock the matching rows from both PointGet children.
	tk1.MustExec("begin pessimistic")
	tk1.MustQuery(lockingSQL).Check(testkit.Rows("0.1250 BARBARBAR GC 0.0825"))

	// Verify each side separately in another session so the test can identify
	// whether either joined row was left unlocked.
	tk2.MustExec("begin pessimistic")
	tk2.MustGetErrCode(
		"select * from bmsql_customer where c_w_id = 321 and c_d_id = 1 and c_id = 2439 for update nowait",
		errno.ErrLockAcquireFailAndNoWaitSet,
	)
	tk2.MustExec("rollback")

	tk2.MustExec("begin pessimistic")
	tk2.MustGetErrCode(
		"select * from bmsql_warehouse where w_id = 321 for update nowait",
		errno.ErrLockAcquireFailAndNoWaitSet,
	)
	tk2.MustExec("rollback")
	tk1.MustExec("rollback")
}

func TestOneLineJoinPreparedPlanCacheRebuildsPointGetRanges(t *testing.T) {
	tk := setupTPCCOneLineJoin(t)
	tk.MustExec("set tidb_enable_prepared_plan_cache=1")
	tk.MustExec("set @w_id = 321, @d_id = 1, @c_id = 2439")
	tk.MustExec("prepare one_line_join_stmt from '" + tpccOneLineJoinPreparedQuery + "'")
	execSQL := "execute one_line_join_stmt using @w_id, @d_id, @c_id"

	tk.MustQuery(execSQL).Check(testkit.Rows("0.1250 BARBARBAR GC 0.0825"))
	require.False(t, tk.Session().GetSessionVars().FoundInPlanCache)

	tk.MustExec("set @w_id = 322, @d_id = 2, @c_id = 2440")
	tk.MustQuery(execSQL).Check(testkit.Rows("0.2500 BAZ BC 0.0750"))
	require.True(t, tk.Session().GetSessionVars().FoundInPlanCache)
}

func TestOneLineJoinPreparedPlanCachePreservesSingleSideOutput(t *testing.T) {
	testCases := []struct {
		name       string
		selectExpr string
		firstRow   string
		secondRow  string
	}{
		{name: "left", selectExpr: "c_discount", firstRow: "0.1250", secondRow: "0.2500"},
		{name: "right", selectExpr: "w_tax", firstRow: "0.0825", secondRow: "0.0750"},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			tk := setupTPCCOneLineJoin(t)
			tk.MustExec("set tidb_enable_prepared_plan_cache=1")
			tk.MustExec("set @w_id = 321, @d_id = 1, @c_id = 2439")
			prepareSQL := fmt.Sprintf(`select %s
				from bmsql_customer
				join bmsql_warehouse on (w_id = c_w_id)
				where c_w_id = ? and c_d_id = ? and c_id = ?`, testCase.selectExpr)
			tk.MustExec("prepare one_line_join_output_stmt from '" + prepareSQL + "'")
			execSQL := "execute one_line_join_output_stmt using @w_id, @d_id, @c_id"

			tk.MustQuery(execSQL).Check(testkit.Rows(testCase.firstRow))
			require.False(t, tk.Session().GetSessionVars().FoundInPlanCache)
			tk.MustExec("set @w_id = 322, @d_id = 2, @c_id = 2440")
			tk.MustQuery(execSQL).Check(testkit.Rows(testCase.secondRow))
			require.True(t, tk.Session().GetSessionVars().FoundInPlanCache)
		})
	}
}

func TestOneLineJoinInstancePlanCacheHitsAcrossSessions(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk1 := setupTPCCOneLineJoinWithStore(t, store)
	ctx := context.WithValue(t.Context(), plannercore.PlanCacheKeyEnableInstancePlanCache{}, true)

	tk1.MustExecWithContext(ctx, "set @w_id = 321, @d_id = 1, @c_id = 2439")
	tk1.MustExecWithContext(ctx, "prepare one_line_join_stmt from '"+tpccOneLineJoinPreparedQuery+"'")
	execSQL := "execute one_line_join_stmt using @w_id, @d_id, @c_id"
	tk1.MustQueryWithContext(ctx, execSQL).Check(testkit.Rows("0.1250 BARBARBAR GC 0.0825"))
	require.False(t, tk1.Session().GetSessionVars().FoundInPlanCache)

	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExecWithContext(ctx, "use test")
	tk2.MustExecWithContext(ctx, "set @w_id = 322, @d_id = 2, @c_id = 2440")
	tk2.MustExecWithContext(ctx, "prepare one_line_join_stmt from '"+tpccOneLineJoinPreparedQuery+"'")
	tk2.MustQueryWithContext(ctx, execSQL).Check(testkit.Rows("0.2500 BAZ BC 0.0750"))
	require.True(t, tk2.Session().GetSessionVars().FoundInPlanCache)
}

func TestOneLineJoinMultiTableDML(t *testing.T) {
	type dmlResult struct {
		left  string
		right string
		child string
	}
	type dmlStep struct {
		sql       string
		extraPlan string
		wantErr   bool
		skipJoin  bool
	}
	type dmlCase struct {
		name       string
		setupSQL   []string
		steps      []dmlStep
		withChild  bool
		wantResult dmlResult
	}

	mutationSetup := []string{
		"create table p1 (id int primary key, v varchar(20))",
		"create table p2 (id int primary key, v varchar(20))",
		"insert into p1 values (1, 'a'), (2, 'left-only')",
		"insert into p2 values (1, 'b'), (3, 'right-only')",
	}
	foreignKeySetup := func(parent string) []string {
		return []string{
			"create table p1 (id int primary key)",
			"create table p2 (id int primary key)",
			"insert into p1 values (1)",
			"insert into p2 values (1)",
			"create table child (id int primary key, parent_id int, foreign key (parent_id) references " + parent + "(id))",
			"insert into child values (100, 1)",
		}
	}
	cascadeSetup := []string{
		"create table p1 (id int primary key)",
		"create table p2 (id int primary key)",
		`create table child (
			id int primary key,
			p1_id int,
			p2_id int,
			foreign key (p1_id) references p1(id) on update cascade on delete cascade,
			foreign key (p2_id) references p2(id) on update cascade on delete cascade
		)`,
		"insert into p1 values (1)",
		"insert into p2 values (1)",
		"insert into child values (100, 1, 1)",
	}
	updateParentSQL := "update p1,p2 set p1.id=11,p2.id=12 where p1.id=p2.id and p1.id=1"
	testCases := []dmlCase{
		{
			name:     "update",
			setupSQL: mutationSetup,
			steps: []dmlStep{
				{sql: "update p1,p2 set p1.v=concat(p1.v,p2.v), p2.v=concat(p2.v,p1.v) where p1.id=p2.id and p1.id=1"},
				{sql: "update p1,p2 set p1.v='changed', p2.v='changed' where p1.id=p2.id and p1.id=2"},
			},
			wantResult: dmlResult{left: "1 ab\n2 left-only", right: "1 ba\n3 right-only"},
		},
		{
			name:     "delete",
			setupSQL: mutationSetup,
			steps: []dmlStep{
				{sql: "delete p1,p2 from p1 join p2 where p1.id=p2.id and p1.id=1"},
				{sql: "delete p1,p2 from p1 join p2 where p1.id=p2.id and p1.id=2"},
			},
			wantResult: dmlResult{left: "2 left-only", right: "3 right-only"},
		},
		{
			name:      "foreign_key_check_p1",
			setupSQL:  foreignKeySetup("p1"),
			withChild: true,
			steps: []dmlStep{
				{sql: updateParentSQL, extraPlan: "Foreign_Key_Check", wantErr: true},
				{sql: "set @@foreign_key_checks=0", skipJoin: true},
				{sql: updateParentSQL},
			},
			wantResult: dmlResult{left: "11", right: "12", child: "100 1"},
		},
		{
			name:      "foreign_key_check_p2",
			setupSQL:  foreignKeySetup("p2"),
			withChild: true,
			steps: []dmlStep{
				{sql: updateParentSQL, extraPlan: "Foreign_Key_Check", wantErr: true},
				{sql: "set @@foreign_key_checks=0", skipJoin: true},
				{sql: updateParentSQL},
			},
			wantResult: dmlResult{left: "11", right: "12", child: "100 1"},
		},
		{
			name:       "foreign_key_update_cascade",
			setupSQL:   cascadeSetup,
			withChild:  true,
			steps:      []dmlStep{{sql: updateParentSQL, extraPlan: "Foreign_Key_Cascade"}},
			wantResult: dmlResult{left: "11", right: "12", child: "100 11 12"},
		},
		{
			name:      "foreign_key_delete_cascade",
			setupSQL:  cascadeSetup,
			withChild: true,
			steps: []dmlStep{{
				sql:       "delete p1,p2 from p1 join p2 where p1.id=p2.id and p1.id=1",
				extraPlan: "Foreign_Key_Cascade",
			}},
		},
	}
	joinModes := []struct {
		name     string
		plan     string
		disabled bool
	}{
		{name: "one_line_join", plan: "OneLineJoin"},
		{name: "hash_join", plan: "HashJoin", disabled: true},
	}

	for _, txnMode := range []string{"optimistic", "pessimistic"} {
		t.Run(txnMode, func(t *testing.T) {
			for _, testCase := range testCases {
				t.Run(testCase.name, func(t *testing.T) {
					var results [2]dmlResult
					for i, joinMode := range joinModes {
						ok := t.Run(joinMode.name, func(t *testing.T) {
							if joinMode.disabled {
								testfailpoint.Enable(t, disableOneLineJoinFailpoint, "return(true)")
							}
							tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
							tk.MustExec("set @@global.tidb_enable_foreign_key=1")
							tk.MustExec("set @@foreign_key_checks=1")
							tk.MustExec("set @@tidb_txn_mode='" + txnMode + "'")
							tk.MustExec("use test")
							for _, sql := range testCase.setupSQL {
								tk.MustExec(sql)
							}
							for _, step := range testCase.steps {
								if !step.skipJoin {
									tk.MustHavePlan(step.sql, joinMode.plan)
								}
								if step.extraPlan != "" {
									tk.MustHavePlan(step.sql, step.extraPlan)
								}
								if step.wantErr {
									if err := tk.ExecToErr(step.sql); err == nil {
										t.Fatalf("%s unexpectedly succeeded", step.sql)
									}
									continue
								}
								tk.MustExec(step.sql)
							}
							result := dmlResult{
								left:  tk.MustQuery("select * from p1 order by id").String(),
								right: tk.MustQuery("select * from p2 order by id").String(),
							}
							if testCase.withChild {
								result.child = tk.MustQuery("select * from child order by id").String()
							}
							results[i] = result
						})
						if !ok {
							t.FailNow()
						}
					}
					if results[0] != results[1] {
						t.Fatalf("OneLineJoin result differs from HashJoin: got %+v, want %+v", results[0], results[1])
					}
					if results[0] != testCase.wantResult {
						t.Errorf("DML result mismatch: got %+v, want %+v", results[0], testCase.wantResult)
					}
				})
			}
		})
	}
}

func setupTPCCOneLineJoin(t testing.TB) *testkit.TestKit {
	t.Helper()
	return setupTPCCOneLineJoinWithStore(t, testkit.CreateMockStore(t))
}

func setupTPCCOneLineJoinWithStore(t testing.TB, store kv.Storage) *testkit.TestKit {
	t.Helper()
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists bmsql_customer, bmsql_warehouse")
	tk.MustExec("create table bmsql_warehouse (w_id int primary key, w_tax decimal(4, 4))")
	tk.MustExec(`create table bmsql_customer (
		c_w_id int,
		c_d_id int,
		c_id int,
		c_discount decimal(4, 4),
		c_last varchar(16),
		c_credit varchar(2),
		primary key(c_w_id, c_d_id, c_id)
	)`)
	tk.MustExec("insert into bmsql_warehouse values (321, 0.0825), (322, 0.0750)")
	tk.MustExec("insert into bmsql_customer values (321, 1, 2439, 0.1250, 'BARBARBAR', 'GC'), (322, 2, 2440, 0.2500, 'BAZ', 'BC')")
	return tk
}
