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

package plancache

import (
	"fmt"
	"strconv"
	"testing"

	"github.com/pingcap/tidb/pkg/parser/auth"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/benchdaily"
	"github.com/stretchr/testify/require"
)

func TestNullSafeDurationPlanCache(t *testing.T) {
	t.Run("issue70681", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t(tm time null)")
		tk.MustExec("insert into t values (null),('12:00:00')")
		for _, enabled := range []string{"1", "0"} {
			t.Run("cache="+enabled, func(t *testing.T) {
				tk := testkit.NewTestKit(t, store)
				tk.MustExec("use test")
				tk.MustExec("set tidb_enable_prepared_plan_cache=" + enabled)
				for _, predicate := range []string{"tm <=> ?", "? <=> tm"} {
					tk.MustExec("prepare s from 'select count(*) from t where " + predicate + "'")
					for _, tc := range []struct{ value, count string }{
						{"'12:00:00'", "1"}, {"'not-a-time'", "0"}, {"NULL", "1"},
						{"'00:00:00'", "0"}, {"'12:00:00'", "1"},
					} {
						tk.MustExec("set @p=" + tc.value)
						tk.MustQuery("execute s using @p").Check(testkit.Rows(tc.count))
					}
					tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
				}
				// Ordinary TIME equality must remain cacheable.
				tk.MustExec("prepare s from 'select count(*) from t where tm = ?'")
				tk.MustExec("set @p='12:00:00'")
				tk.MustQuery("execute s using @p").Check(testkit.Rows("1"))
				tk.MustExec("set @p='13:00:00'")
				tk.MustQuery("execute s using @p").Check(testkit.Rows("0"))
				tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows(enabled))
			})
		}
	})
}

func TestDropPrepare(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a int not null, b int not null, key(a), key(b))")
	tk.MustExec(`insert into t values (1, 1), (2, 2), (3, 3)`)
	tk.MustExec("set @@tidb_enable_prepared_plan_cache=1")

	// 1. Prepare and execute statement A to cache its plan.
	tk.MustExec(`prepare stmt from 'select * from t where a = ?'`)
	tk.MustExec(`set @a=1`)
	tk.MustQuery(`execute stmt using @a`) // First execution to generate a plan.
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	tk.MustExec(`set @a=2`)
	tk.MustQuery(`execute stmt using @a`) // Second execution to cache the plan.
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))

	// 2. Get the cached plan for statement A.
	// Note: `explain for connection` is used to get the real cached plan.
	tk.MustQuery(`execute stmt using @a`)
	planA := tk.MustQuery("explain for connection " + strconv.FormatUint(tk.Session().ShowProcess().ID, 10))
	// 3. Deallocate/drop the prepared statement.
	tk.MustExec(`deallocate prepare stmt`)

	// 4. Prepare and execute statement B with the same name.
	// This statement has a different structure and should generate a different plan.
	tk.MustExec(`prepare stmt from 'select * from t where b = ?'`)
	tk.MustExec(`set @b=1`)
	tk.MustExec(`execute stmt using @b`)

	// 5. Check if the cache was hit. It must NOT be hit because of the deallocation.
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	tk.MustExec(`set @b=3`)
	tk.MustExec(`execute stmt using @b`)
	// 6. Get the new plan for statement B.
	planB := tk.MustQuery("explain for connection " + strconv.FormatUint(tk.Session().ShowProcess().ID, 10))

	// 7. Core Assertions:
	//    a. Assert that Plan A and Plan B are different.
	require.NotEqual(t, planA.Rows(), planB.Rows(), "Plan A and Plan B should be different")
	//    b. Check the content of the plans to be sure.
	//       Plan A should use index `a`. Plan B should use index `b`.
	planA.Check(testkit.Rows(
		`IndexLookUp_7 10.00 0 root  time:0s, open:0s, close:0s, loops:0  N/A N/A`,
		`├─IndexRangeScan_5(Build) 10.00 0 cop[tikv] table:t, index:a(a)  range:[2,2], keep order:false, stats:pseudo N/A N/A`,
		`└─TableRowIDScan_6(Probe) 10.00 0 cop[tikv] table:t  keep order:false, stats:pseudo N/A N/A`))
	planB.Check(testkit.Rows(
		`IndexLookUp_7 10.00 0 root  time:0s, open:0s, close:0s, loops:0  N/A N/A`,
		`├─IndexRangeScan_5(Build) 10.00 0 cop[tikv] table:t, index:b(b)  range:[3,3], keep order:false, stats:pseudo N/A N/A`,
		`└─TableRowIDScan_6(Probe) 10.00 0 cop[tikv] table:t  keep order:false, stats:pseudo N/A N/A`))

	// 8. Execute statement B again and verify it hits the cache now.
	tk.MustExec(`execute stmt using @b`)
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
}

func BenchmarkNewPlanCacheKey(b *testing.B) {
	store := testkit.CreateMockStore(b)
	tk := testkit.NewTestKit(b, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int, b int, c varchar(100), key(a), key(b, c))")
	tk.MustExec("prepare st from 'select * from t where a = ? and b = ? and c = ?'")
	tk.MustExec("set @a=1, @b=2, @c='test'")
	tk.MustExec("execute st using @a, @b, @c") // first execution to prepare the statement

	sctx := tk.Session().(sessionctx.Context)
	stmtID, _, _, err := tk.Session().PrepareStmt("select * from t where a = ? and b = ? and c = ?")
	require.NoError(b, err)
	prepStmt, err := sctx.GetSessionVars().GetPreparedStmtByID(stmtID)
	require.NoError(b, err)
	stmt := prepStmt.(*plannercore.PlanCacheStmt)

	b.ResetTimer()
	for b.Loop() {
		_, _, _, _, _ = plannercore.NewPlanCacheKey(sctx, stmt)
	}
}

func BenchmarkNewPlanCacheKeyInTxn(b *testing.B) {
	store := testkit.CreateMockStore(b)
	tk := testkit.NewTestKit(b, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int, b int, key(a))")
	tk.MustExec("insert into t values (1, 1), (2, 2)")

	stmtID, _, _, err := tk.Session().PrepareStmt("select * from t where a = ?")
	require.NoError(b, err)
	sctx := tk.Session().(sessionctx.Context)
	prepStmt, err := sctx.GetSessionVars().GetPreparedStmtByID(stmtID)
	require.NoError(b, err)
	stmt := prepStmt.(*plannercore.PlanCacheStmt)

	// Start a transaction and make the table dirty
	tk.MustExec("begin")
	tk.MustExec("insert into t values (3, 3)")

	b.ResetTimer()
	for b.Loop() {
		_, _, _, _, _ = plannercore.NewPlanCacheKey(sctx, stmt)
	}
	b.StopTimer()
	tk.MustExec("rollback")
}

func TestBenchDaily(t *testing.T) {
	benchdaily.Run(
		BenchmarkNewPlanCacheKey,
		BenchmarkNewPlanCacheKeyInTxn,
		BenchmarkPlanCacheBindingMatch,
		BenchmarkPlanCacheInsert,
		BenchmarkNonPreparedPlanCacheDML,
	)
}

func TestPreparedMultiDeleteDatabaseBinding(t *testing.T) {
	for _, cache := range []int{0, 1} {
		for _, phase := range []string{"first execution", "warmed cache", "schema change"} {
			for _, target := range []struct{ name, sql string }{
				{"unqualified", "delete t from bind_a.t join bind_b.t on bind_a.t.id = bind_b.t.id where bind_a.t.id = ?"},
				{"qualified", "delete bind_a.t from bind_a.t join bind_b.t on bind_a.t.id = bind_b.t.id where bind_a.t.id = ?"},
				{"alias", "delete x from bind_a.t x join bind_b.t y on x.id = y.id where x.id = ?"},
				{"explain analyze", "explain analyze delete t from bind_a.t join bind_b.t on bind_a.t.id = bind_b.t.id where bind_a.t.id = ?"},
			} {
				t.Run(fmt.Sprintf("cache=%d/%s/%s", cache, phase, target.name), func(t *testing.T) {
					testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockModifySchemaReadOnlyDDL", "return")
					testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/mockModifySchemaReadOnlyDDL", "return")
					store := testkit.CreateMockStore(t)
					tk := testkit.NewTestKit(t, store)
					tk.MustExec("create database bind_a")
					tk.MustExec("create database bind_b")
					tk.MustExec("create table bind_a.t(id int primary key)")
					tk.MustExec("create table bind_b.t(id int primary key)")
					tk.MustExec("insert into bind_a.t values (1)")
					tk.MustExec("insert into bind_b.t values (1)")
					tk.MustExec("alter database bind_b read only = 1")
					tk.MustExec("use bind_a")
					tk.MustExec(fmt.Sprintf("set tidb_enable_prepared_plan_cache = %d", cache))
					tk.MustExec("set @id = 1")
					tk.MustExec("prepare d from '" + target.sql + "'")
					tk.MustExec("prepare db from 'select database()'")
					execute := func() {
						if target.name == "explain analyze" {
							tk.MustQuery("execute d using @id")
						} else {
							tk.MustExec("execute d using @id")
						}
					}
					if phase == "warmed cache" {
						execute()
						tk.MustExec("insert into bind_a.t values (1)")
					}
					tk.MustExec("use bind_b")
					if phase == "schema change" {
						tk.MustExec("alter table bind_a.t add column extra int")
					}
					execute()
					if phase == "warmed cache" && (target.name == "unqualified" || target.name == "qualified") {
						tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows(fmt.Sprint(cache)))
					}
					tk.MustQuery("select id from bind_a.t").Check(testkit.Rows())
					tk.MustQuery("select id from bind_b.t").Check(testkit.Rows("1"))
					tk.MustQuery("execute db").Check(testkit.Rows("bind_b"))
					tk.MustGetErrCode("delete from bind_b.t", 3989)
				})
			}
		}
		t.Run(fmt.Sprintf("cache=%d/read-only target", cache), func(t *testing.T) {
			testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockModifySchemaReadOnlyDDL", "return")
			testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/mockModifySchemaReadOnlyDDL", "return")
			store := testkit.CreateMockStore(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("create database bind_a")
			tk.MustExec("create database bind_b")
			tk.MustExec("create table bind_a.t(id int primary key)")
			tk.MustExec("create table bind_b.t(id int primary key)")
			tk.MustExec("insert into bind_a.t values (1)")
			tk.MustExec("insert into bind_b.t values (1)")
			tk.MustExec("use bind_a")
			tk.MustExec(fmt.Sprintf("set tidb_enable_prepared_plan_cache = %d", cache))
			tk.MustExec("prepare d from 'delete t from bind_a.t join bind_b.t on bind_a.t.id = bind_b.t.id'")
			tk.MustExec("alter database bind_a read only = 1")
			tk.MustExec("use bind_b")
			tk.MustGetErrCode("execute d", 3989)
			tk.MustQuery("select * from bind_a.t").Check(testkit.Rows("1"))
			tk.MustQuery("select * from bind_b.t").Check(testkit.Rows("1"))
		})
	}
}

func TestPreparedMultiDeletePrivilegeRevocation(t *testing.T) {
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockModifySchemaReadOnlyDDL", "return")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/mockModifySchemaReadOnlyDDL", "return")
	store := testkit.CreateMockStore(t)
	admin := testkit.NewTestKit(t, store)
	admin.MustExec("create database bind_a")
	admin.MustExec("create database bind_b")
	admin.MustExec("create table bind_a.t(id int primary key)")
	admin.MustExec("create table bind_b.t(id int primary key)")
	admin.MustExec("insert into bind_a.t values (1), (2)")
	admin.MustExec("insert into bind_b.t values (1), (2)")
	admin.MustExec("create user 'writer'@'%'")
	admin.MustExec("grant select, delete on bind_a.* to 'writer'@'%'")
	admin.MustExec("grant select, delete on bind_b.* to 'writer'@'%'")
	admin.MustExec("grant RESTRICTED_REPLICA_WRITER_ADMIN on *.* to 'writer'@'%'")
	admin.MustExec("alter database bind_b read only = 1")

	writer := testkit.NewTestKit(t, store)
	require.NoError(t, writer.Session().Auth(&auth.UserIdentity{Username: "writer", Hostname: "%"}, nil, nil, nil))
	writer.MustExec("set tidb_enable_prepared_plan_cache = 1")
	writer.MustExec("use bind_a")
	writer.MustExec("prepare d from 'delete t from bind_a.t join bind_b.t on bind_a.t.id = bind_b.t.id where bind_a.t.id = ?'")
	writer.MustExec("use bind_b")
	writer.MustExec("set @id = 1")
	writer.MustExec("execute d using @id")

	// Revocation does not change the schema version or invalidate the cached plan.
	admin.MustExec("revoke RESTRICTED_REPLICA_WRITER_ADMIN on *.* from 'writer'@'%'")
	writer.MustExec("use bind_a")
	writer.MustExec("set @id = 2")
	writer.MustExec("execute d using @id")
	writer.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
	admin.MustQuery("select id from bind_a.t").Check(testkit.Rows())
	admin.MustQuery("select id from bind_b.t order by id").Check(testkit.Rows("1", "2"))
	writer.MustGetErrCode("delete from bind_b.t", 3989)
}
