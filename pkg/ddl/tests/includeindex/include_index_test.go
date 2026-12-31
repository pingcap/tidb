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

package includeindex

import (
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/stretchr/testify/require"
)

// requireIndexOnly checks that the index-only result equals the table scan result.
func requireIndexOnly(tk *testkit.TestKit, t *testing.T, tbl, idx, cols, where string) {
	q := func(hint string) string {
		return "select " + cols + " from " + tbl + " " + hint + " where " + where
	}
	covered := q("use index(" + idx + ")")
	plan := fmt.Sprint(tk.MustQuery("explain format='brief' " + covered).Rows())
	require.NotContains(t, plan, "TableRowIDScan", covered)
	require.Contains(t, plan, "index:"+idx, covered)
	want := tk.MustQuery(q("ignore index(" + idx + ")")).Sort().Rows()
	tk.MustQuery(covered).Sort().Check(want)
}

func TestIncludeIndexBasic(t *testing.T) {
	store := testkit.CreateMockStore(t)
	for _, pk := range []string{
		"id bigint primary key",
		"id bigint",
		"id varchar(20) collate utf8mb4_general_ci primary key clustered",
		"id varchar(20) collate utf8mb4_bin primary key clustered",
		"id varchar(20) collate utf8mb4_bin primary key nonclustered",
	} {
		t.Run(pk, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("drop table if exists t")
			tk.MustExec("create table t (" + pk + ", a int, b varchar(20) collate utf8mb4_general_ci, c decimal(10,2), d json, e text, f datetime, " +
				"key ia(a) include (b, c), unique key ub(b, a) include (d, e, f))")
			tk.MustExec("insert into t values (1, 1, 'Aa ', 1.5, '{\"x\": 1}', 'text1', '2020-01-01 00:00:00'), (2, 1, 'b', null, null, null, null)," +
				"('3', null, null, 3.5, '[1,2]', 'text3', '2020-01-03 01:02:03')")
			// Added after the data exists: use the backfill.
			tk.MustExec("create index iall on t(a, b(1)) include (*)")
			tk.MustExec("create unique index uall on t(c) include (*)")
			check := func() {
				tk.MustExec("admin check table t")
				requireIndexOnly(tk, t, "t", "ia", "a, b, c", "a >= 0 or a is null")
				requireIndexOnly(tk, t, "t", "ia", "c, b, a", "a = 1 and b like 'a%'")
				requireIndexOnly(tk, t, "t", "ub", "a, b, d, e, f", "b > '' or b is null")
				requireIndexOnly(tk, t, "t", "iall", "*", "a = 1")
				requireIndexOnly(tk, t, "t", "iall", "*", "a = 1 and e = 'text1'")
				requireIndexOnly(tk, t, "t", "uall", "*", "c > 0 or c is null")
				// Double read with an index filter on an included column.
				want := tk.MustQuery("select * from t ignore index(ia) where a = 1 and c > 1").Sort().Rows()
				tk.MustQuery("select * from t use index(ia) where a = 1 and c > 1").Sort().Check(want)
			}
			check()
			tk.MustExec("update t set c = c + 1, e = 'new' where a = 1")
			check()
			tk.MustExec("update t set b = 'AA' where b = 'aa'")
			check()
			tk.MustExec("begin")
			tk.MustExec("insert into t values (4, 1, 'C', 9, null, 'dirty', null)")
			tk.MustExec("update t set e = 'dirty2' where a = 1 and b = 'b'")
			tk.MustQuery("select * from t use index(iall) where a = 1").Sort().Check(
				tk.MustQuery("select * from t ignore index(ia, ub, iall, uall) where a = 1").Sort().Rows())
			tk.MustQuery("select * from t use index(ia) where a = 1 and c > 1").Sort().Check(
				tk.MustQuery("select * from t ignore index(ia, ub, iall, uall) where a = 1 and c > 1").Sort().Rows())
			tk.MustExec("commit")
			check()
			tk.MustContainErrMsg("insert into t values (5, 1, 'c', 100, null, 'x', null)", "Duplicate entry 'c-1' for key 't.ub'")
			tk.MustExec("delete from t where a = 1 and b = 'b'")
			check()
			t.Log(tk.MustQuery("show create table t").Rows()[0][1])
		})
	}
}

func TestIncludeAllAddDropColumn(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (id int primary key, a int, b int, index ia(a) include (*), index ib(a) include (b))")
	tk.MustExec("insert into t values (1, 1, 1), (2, 1, 2)")

	// In every state of ADD COLUMN and DROP COLUMN, write with the current and the previous schema.
	// The last callback of a job can still run after ALTER TABLE returns, so it writes nothing.
	tkw := testkit.NewTestKit(t, store)
	tkw.MustExec("use test")
	next := 10
	write := func() {
		next++
		tkw.MustExec(fmt.Sprintf("insert into t (id, a, b) values (%d, 1, %d)", next, next))
		tkw.MustExec("update t set a = 1 - a where id = 1")
		tkw.MustExec("update t set a = 1 - a where id = 1")
		// UPDATE and DELETE read the columns that are not public yet from the index too.
		tkw.MustExec("update t use index(ia) set b = b + 100 where a = 1")
		tkw.MustExec("begin")
		tkw.MustExec(fmt.Sprintf("insert into t (id, a, b) values (%d, 1, %d)", next+1000, next))
		tkw.MustExec("update t use index(ia) set b = b - 100 where a = 1 and b is not null")
		tkw.MustExec("commit")
		tkw.MustExec(fmt.Sprintf("delete from t use index(ia) where a = 1 and id = %d", next+1000))
		tkw.MustExec("admin check table t")
	}
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if !job.IsDone() && !job.IsSynced() {
			write()
		}
	})

	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	tk1.MustExec("alter table t add column c varchar(10) not null default 'old' after id")
	tk1.MustExec("alter table t alter column c set default 'new'")
	tk1.MustExec("alter table t add column d int")
	tk.MustExec("insert into t (id, a) values (3, 1)")
	tk.MustExec("insert into t values (4, 'x', null, 1, 4)")
	tk.MustExec("update t set c = 'upd' where id = 2")
	requireIndexOnly(tk, t, "t", "ia", "*", "a = 1 or a is null")
	requireIndexOnly(tk, t, "t", "ia", "id, c", "a = 1 and c = 'old'")
	tk.MustQuery("select id, c, d from t use index(ia) where a = 1 and id < 5").Sort().Check(testkit.Rows("1 old <nil>", "2 upd <nil>", "3 new <nil>"))
	tk.MustExec("admin check table t")

	tk1.MustContainErrMsg("alter table t drop column b", "can't drop column b included in index ib")
	tk1.MustExec("alter table t drop index ib")
	tk1.MustExec("alter table t drop column c")
	requireIndexOnly(tk, t, "t", "ia", "*", "a = 1 or a is null")
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced")
	tk1.MustExec("alter table t rename column b to bb, add column c int default 7")
	requireIndexOnly(tk, t, "t", "ia", "id, bb, c, d", "a = 1")
	tk.MustExec("admin check table t")
}

// TestIncludeIndexModifyColumn runs every ALTER on a table where b is a key column, an included column, or both.
func TestIncludeIndexModifyColumn(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	for _, c := range []struct{ tp, alter string }{
		{"int", "alter table t rename column b to bb"},
		{"int", "alter table t rename column b to bb, add column c int default 7"},
		{"int", "alter table t change column b bb bigint"},
		{"int", "alter table t change column b bb bigint after id"},
		{"int", "alter table t change column b bb int unsigned first"},
		{"int", "alter table t change column b bb varchar(20)"},
		{"int", "alter table t change column b bb varchar(20) first, modify column a varchar(20)"},
		{"int", "alter table t modify column a varchar(20), change column b bb int unsigned"},
		{"varchar(20)", "alter table t change column b bb char(10)"},
		{"varchar(20)", "alter table t change column b bb int after id, add column c int default 7"},
		{"varchar(20) collate utf8mb4_bin", "alter table t change column b bb varchar(20) collate utf8mb4_general_ci"},
		{"varchar(20) collate utf8mb4_general_ci", "alter table t change column b bb varchar(30) collate utf8mb4_bin first"},
	} {
		tk.MustExec("drop table if exists t")
		prefix := ""
		if strings.HasPrefix(c.tp, "varchar") {
			prefix = ", index ip(b(1)) include (a, b)"
		}
		tk.MustExec("create table t (id int primary key, a int, b " + c.tp + ", index ia(a) include (*), index ib(b) include (a), index iab(a, b) include (*)" + prefix + ")")
		tk.MustExec("insert into t values (1, 1, 11), (2, 1, 200), (3, 2, null)")
		tk.MustExec(c.alter)
		tk.MustExec("insert into t (id, a, bb) values (4, 1, 44)")
		tk.MustExec("update t set bb = 55 where id = 2")
		tk.MustExec("admin check table t")
		for _, idx := range []string{"ia", "iab"} {
			requireIndexOnly(tk, t, "t", idx, "*", "a = 1")
		}
		requireIndexOnly(tk, t, "t", "ib", "id, a, bb", "bb >= '1'")
	}
}

// TestIncludeIndexRollback cancels every ALTER in every schema state and checks that the table is as before.
func TestIncludeIndexRollback(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tkw := testkit.NewTestKit(t, store)
	tkw.MustExec("use test")

	var mu sync.Mutex
	next := 10
	cancelAt, cancelled := model.StateNone, false
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		mu.Lock()
		defer mu.Unlock()
		state := job.SchemaState
		if job.MultiSchemaInfo != nil {
			state = job.MultiSchemaInfo.SubJobs[0].SchemaState
		}
		if cancelAt == model.StateNone {
			return
		}
		next++
		tkw.MustExec(fmt.Sprintf("insert into t (id, a, b, u) values (%d, 1, %d, %d)", next, next, next))
		tkw.MustExec("update t set a = 1 - a where id = 1")
		tkw.MustExec("update t set a = 1 - a where id = 1")
		if state == cancelAt && !cancelled {
			cancelled = true
			tkw.MustExec(fmt.Sprintf("admin cancel ddl jobs %d", job.ID))
		}
	})

	for _, alter := range []string{
		"alter table t add column c int default 7",
		"alter table t add column c int default 7 first, add column d int",
		"alter table t add column c int default 7, add index ic(a) include (c)",
		"alter table t add index ic(a) include (b)",
		"alter table t add unique index ic(u) include (*)",
		"alter table t modify column b varchar(20)",
		"alter table t modify column a varchar(20)",
	} {
		count := 0
		for _, state := range []model.SchemaState{model.StateDeleteOnly, model.StateWriteOnly, model.StateWriteReorganization} {
			tk.MustExec("drop table if exists t")
			tk.MustExec("create table t (id int primary key, a int, b int, u int, index ia(a) include (*), index ib(a) include (b))")
			tk.MustExec("insert into t values (1, 1, 1, 1), (2, 1, 2, 2)")
			ddl := tk.MustQuery("show create table t").Rows()[0][1]
			mu.Lock()
			cancelAt, cancelled = state, false
			mu.Unlock()
			err := tk.ExecToErr(alter)
			mu.Lock()
			cancelAt = model.StateNone
			mu.Unlock()
			if err != nil {
				count++
				require.ErrorContains(t, err, "Cancelled DDL job", "%s in %s", alter, state)
				require.Equal(t, ddl, tk.MustQuery("show create table t").Rows()[0][1])
				tbl := getTable(t, tk, "t")
				for _, idx := range tbl.Meta().Indices {
					for _, col := range idx.EntryColumns() {
						require.Less(t, col.Offset, len(tbl.Meta().Columns), "%s in %s", alter, state)
						require.Equal(t, tbl.Meta().Columns[col.Offset].Name, col.Name, "%s in %s", alter, state)
					}
				}
			}
			tk.MustExec("admin check table t")
			requireIndexOnly(tk, t, "t", "ia", "*", "a = 1")
			requireIndexOnly(tk, t, "t", "ib", "id, a, b", "a = 1")
			if err != nil {
				tk.MustExec(alter)
				tk.MustExec("admin check table t")
				requireIndexOnly(tk, t, "t", "ia", "*", "a = 1")
			}
		}
		require.Positive(t, count, alter)
	}

	// A duplicate key found by the backfill also rolls back the column of the same statement.
	tk.MustExec("drop table t")
	tk.MustExec("create table t (id int primary key, a int, b int, u int, index ia(a) include (*))")
	tk.MustExec("insert into t values (1, 1, 1, 1), (2, 1, 2, 2)")
	ddl := tk.MustQuery("show create table t").Rows()[0][1]
	tk.MustContainErrMsg("alter table t add column c int default 7, add unique index ua(a) include (c)", "Duplicate entry '1' for key 't.ua'")
	require.Equal(t, ddl, tk.MustQuery("show create table t").Rows()[0][1])
	tk.MustExec("admin check table t")
	requireIndexOnly(tk, t, "t", "ia", "*", "a = 1")
}
