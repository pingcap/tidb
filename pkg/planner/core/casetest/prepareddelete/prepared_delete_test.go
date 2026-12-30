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

package prepareddelete

import (
	"fmt"
	"testing"

	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/stretchr/testify/require"
)

func TestPreparedMultiDeleteDatabaseBinding(t *testing.T) {
	newTestKit := func(t *testing.T, cache int) *testkit.TestKit {
		t.Helper()
		tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
		tk.MustExec("create database bind_a")
		tk.MustExec("create database bind_b")
		tk.MustExec("create table bind_a.t(id int primary key)")
		tk.MustExec("create table bind_b.t(id int primary key)")
		tk.MustExec("insert into bind_a.t values (1)")
		tk.MustExec("insert into bind_b.t values (1)")
		tk.MustExec(fmt.Sprintf("set tidb_enable_prepared_plan_cache = %d", cache))
		return tk
	}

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
					tk := newTestKit(t, cache)
					tk.MustExec("alter database bind_b read only = 1")
					tk.MustExec("use bind_a")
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
		const join = " from bind_a.t join bind_b.t on bind_a.t.id = bind_b.t.id"
		const checkTargets = "select (select count(*) from bind_a.t), (select count(*) from bind_b.t), database()"
		for _, target := range []struct {
			name, sql string
			readOnlyB bool
			want      string
		}{
			{"unqualified", "delete t" + join, false, "0 1 bind_b"},
			{"qualified", "delete bind_a.t" + join, false, "0 1 bind_b"},
			{"alias", "delete x from bind_a.t x join bind_b.t y on x.id = y.id", false, "0 1 bind_b"},
			{"alias before table name", "delete t from bind_a.t join bind_b.t as t using(id)", false, "1 0 bind_b"},
			{"read-only source", "delete t" + join + " where database() = ''bind_b''", true, "0 1 bind_b"},
		} {
			t.Run(fmt.Sprintf("cache=%d/trace/%s", cache, target.name), func(t *testing.T) {
				tk := newTestKit(t, cache)
				tk.MustExec("use bind_a")
				tk.MustExec("prepare d from 'trace " + target.sql + "'")
				if target.readOnlyB {
					testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockModifySchemaReadOnlyDDL", "return")
					testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/mockModifySchemaReadOnlyDDL", "return")
					tk.MustExec("alter database bind_b read only = 1")
				}
				tk.MustExec("use bind_b")
				// TRACE runs the DELETE only when its result is consumed.
				tk.MustQuery("execute d")
				tk.MustQuery(checkTargets).Check(testkit.Rows(target.want))
			})
		}
		t.Run(fmt.Sprintf("cache=%d/trace/transaction retry", cache), func(t *testing.T) {
			tk := newTestKit(t, cache)
			other := testkit.NewTestKit(t, tk.Session().GetStore())
			tk.MustExec("alter table bind_a.t add column v int default 0")
			tk.MustExec("set tidb_txn_mode = 'optimistic'")
			tk.MustExec("use bind_a")
			tk.MustExec("prepare d from 'trace delete t" + join + "'")
			tk.MustExec("use bind_b")
			// Let the TRACE child activate the transaction so it can be retried at COMMIT.
			tk.MustExec("set autocommit = 0")
			tk.MustQuery("execute d")
			require.True(t, tk.Session().GetSessionVars().TxnCtx.CouldRetry)
			tk.MustQuery(checkTargets).Check(testkit.Rows("0 1 bind_b"))

			// Force a write conflict without changing which rows match the join on replay.
			other.MustExec("update bind_a.t set v = v + 1 where id = 1")
			tk.MustExec("commit")
			require.Positive(t, tk.Session().GetSessionVars().StmtCtx.ExecRetryCount)
			tk.MustQuery(checkTargets).Check(testkit.Rows("0 1 bind_b"))
		})
		t.Run(fmt.Sprintf("cache=%d/trace/no default database", cache), func(t *testing.T) {
			tk := newTestKit(t, cache)
			tk.MustQuery("select database()").Check(testkit.Rows("<nil>"))
			tk.MustExec("prepare d from 'trace format = ''log'' delete t" + join + "'")
			tk.MustExec("use bind_b")
			// TRACE reports the unresolved target in its log instead of returning a SQL error.
			tk.MustQuery("execute d").CheckContain("Unknown table 't' in MULTI DELETE")
			tk.MustQuery("select id from bind_a.t").Check(testkit.Rows("1"))
			tk.MustQuery("select id from bind_b.t").Check(testkit.Rows("1"))
			tk.MustQuery("select database()").Check(testkit.Rows("bind_b"))
		})
		t.Run(fmt.Sprintf("cache=%d/read-only target", cache), func(t *testing.T) {
			testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockModifySchemaReadOnlyDDL", "return")
			testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/mockModifySchemaReadOnlyDDL", "return")
			tk := newTestKit(t, cache)
			tk.MustExec("use bind_a")
			tk.MustExec("prepare d from 'delete t" + join + "'")
			tk.MustExec("prepare trace_d from 'trace delete t" + join + "'")
			tk.MustExec("alter database bind_a read only = 1")
			tk.MustExec("use bind_b")
			tk.MustGetErrCode("execute d", 3989)
			tk.MustGetErrCode("execute trace_d", 3989)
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
