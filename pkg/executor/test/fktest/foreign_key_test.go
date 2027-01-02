// Copyright 2022 PingCAP, Inc.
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

package fk_test

import (
	"bytes"
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/format"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/pingcap/tidb/tests/realtikvtest"
	"github.com/stretchr/testify/require"
)

var foreignKeyTestCase1 = []struct {
	prepareSQLs []string
	notNull     bool
}{
	// Case-1: test unique index only contain foreign key columns.
	{
		prepareSQLs: []string{
			"create table t1 (id int, a int, b int,  unique index(id), unique index(a, b));",
			"create table t2 (b int, name varchar(10), a int, id int, unique index(id), unique index (a,b), foreign key fk(a, b) references t1(a, b));",
		},
	},
	// Case-2: test unique index contain foreign key columns and other columns.
	{
		prepareSQLs: []string{
			"create table t1 (id int key, a int, b int, unique index(id), unique index(a, b, id));",
			"create table t2 (b int, a int, id int key, name varchar(10), unique index (a,b, id), foreign key fk(a, b) references t1(a, b));",
		},
	},
	// Case-3: test non-unique index only contain foreign key columns.
	{
		prepareSQLs: []string{
			"create table t1 (id int key,a int, b int, unique index(id), index(a, b));",
			"create table t2 (b int, a int, name varchar(10), id int key, index (a, b), foreign key fk(a, b) references t1(a, b));",
		},
	},
	// Case-4: test non-unique index contain foreign key columns and other columns.
	{
		prepareSQLs: []string{
			"create table t1 (id int key,a int, b int,  unique index(id), index(a, b, id));",
			"create table t2 (name varchar(10), b int, a int, id int key, index (a, b, id), foreign key fk(a, b) references t1(a, b));",
		},
	},
	//Case-5: test primary key only contain foreign key columns, and disable tidb_enable_clustered_index.
	{
		prepareSQLs: []string{
			"set @@tidb_enable_clustered_index=0;",
			"create table t1 (id int, a int, b int,  unique index(id), primary key (a, b));",
			"create table t2 (b int, name varchar(10), a int, id int, unique index(id), primary key (a, b), foreign key fk(a, b) references t1(a, b));",
		},
		notNull: true,
	},
	// Case-6: test primary key only contain foreign key columns, and enable tidb_enable_clustered_index.
	{
		prepareSQLs: []string{
			"set @@tidb_enable_clustered_index=1;",
			"create table t1 (id int, a int, b int,  unique index(id), primary key (a, b));",
			"create table t2 (b int,  a int, name varchar(10), id int, unique index(id), primary key (a, b), foreign key fk(a, b) references t1(a, b));",
		},
		notNull: true,
	},
	// Case-7: test primary key contain foreign key columns and other column, and disable tidb_enable_clustered_index.
	{
		prepareSQLs: []string{
			"set @@tidb_enable_clustered_index=0;",
			"create table t1 (id int, a int, b int,  unique index(id), primary key (a, b, id));",
			"create table t2 (b int,  a int, id int, name varchar(10), unique index(id), primary key (a, b, id), foreign key fk(a, b) references t1(a, b));",
		},
		notNull: true,
	},
	// Case-8: test primary key contain foreign key columns and other column, and enable tidb_enable_clustered_index.
	{
		prepareSQLs: []string{
			"set @@tidb_enable_clustered_index=1;",
			"create table t1 (id int, a int, b int,  unique index(id), primary key (a, b, id));",
			"create table t2 (name varchar(10), b int,  a int, id int, unique index(id), primary key (a, b, id), foreign key fk(a, b) references t1(a, b));",
		},
		notNull: true,
	},
}

func TestForeignKeyOnInsertChildTable(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("use test")

	tk.MustExec("create table t_data (id int, a int, b int)")
	tk.MustExec("insert into t_data (id, a, b) values (1, 1, 1), (2, 2, 2);")
	for _, ca := range foreignKeyTestCase1 {
		tk.MustExec("drop table if exists t2;")
		tk.MustExec("drop table if exists t1;")
		for _, sql := range ca.prepareSQLs {
			tk.MustExec(sql)
		}
		tk.MustExec("insert into t1 (id, a, b) values (1, 1, 1);")
		tk.MustExec("insert into t2 (id, a, b) values (1, 1, 1)")
		if !ca.notNull {
			tk.MustExec("insert into t2 (id, a, b) values (2, null, 1)")
			tk.MustExec("insert into t2 (id, a, b) values (3, 1, null)")
			tk.MustExec("insert into t2 (id, a, b) values (4, null, null)")
		}
		tk.MustGetDBError("insert into t2 (id, a, b) values (5, 1, 0);", plannererrors.ErrNoReferencedRow2)
		tk.MustGetDBError("insert into t2 (id, a, b) values (6, 0, 1);", plannererrors.ErrNoReferencedRow2)
		tk.MustGetDBError("insert into t2 (id, a, b) values (7, 2, 2);", plannererrors.ErrNoReferencedRow2)
		// Test insert from select.
		tk.MustExec("delete from t2")
		tk.MustExec("insert into t2 (id, a, b) select id, a, b from t_data where t_data.id=1")
		tk.MustGetDBError("insert into t2 (id, a, b) select id, a, b from t_data where t_data.id=2", plannererrors.ErrNoReferencedRow2)

		// Test in txn
		tk.MustExec("delete from t2")
		tk.MustExec("begin")
		tk.MustExec("delete from t1 where a=1")
		tk.MustGetDBError("insert into t2 (id, a, b) values (1, 1, 1)", plannererrors.ErrNoReferencedRow2)
		tk.MustExec("insert into t1 (id, a, b) values (2, 2, 2)")
		tk.MustExec("insert into t2 (id, a, b) values (2, 2, 2)")
		tk.MustExec("rollback")
		tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("1 1 1"))
		tk.MustQuery("select id, a, b from t2 order by id").Check(testkit.Rows())
	}

	// Case-10: test primary key is handle and contain foreign key column, and foreign key column has default value.
	tk.MustExec("drop table if exists t2;")
	tk.MustExec("drop table if exists t1;")
	tk.MustExec("set @@tidb_enable_clustered_index=0;")
	tk.MustExec("drop table if exists t2;")
	tk.MustExec("drop table if exists t1;")
	tk.MustExec("create table t1 (id int,a int, primary key(id));")
	tk.MustExec("create table t2 (id int key,a int not null default 0, index (a), foreign key fk(a) references t1(id));")
	tk.MustExec("insert into t1 values (1, 1);")
	tk.MustExec("insert into t2 values (1, 1);")
	tk.MustGetDBError("insert into t2 (id) values (10);", plannererrors.ErrNoReferencedRow2)
	tk.MustGetDBError("insert into t2 values (3, 2);", plannererrors.ErrNoReferencedRow2)

	// Case-11: test primary key is handle and contain foreign key column, and foreign key column doesn't have default value.
	tk.MustExec("drop table if exists t2;")
	tk.MustExec("create table t2 (id int key,a int, index (a), foreign key fk(a) references t1(id));")
	tk.MustExec("insert into t2 values (1, 1);")
	tk.MustExec("insert into t2 (id) values (10);")
	tk.MustGetDBError("insert into t2 values (3, 2);", plannererrors.ErrNoReferencedRow2)
}

func TestForeignKeyOnInsertDuplicateUpdateChildTable(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("use test")

	for _, ca := range foreignKeyTestCase1 {
		tk.MustExec("drop table if exists t2;")
		tk.MustExec("drop table if exists t1;")
		for _, sql := range ca.prepareSQLs {
			tk.MustExec(sql)
		}
		tk.MustExec("insert into t1 (id, a, b) values (1, 11, 21),(2, 12, 22), (3, 13, 23), (4, 14, 24)")
		tk.MustExec("insert into t2 (id, a, b, name) values (1, 11, 21, 'a')")

		sqls := []string{
			"insert into t2 (id, a, b, name) values (1, 12, 22, 'b') on duplicate key update a = 100",
			"insert into t2 (id, a, b, name) values (1, 13, 23, 'c') on duplicate key update a = a+10",
			"insert into t2 (id, a, b, name) values (1, 14, 24, 'd') on duplicate key update a = a + 100",
			"insert into t2 (id, a, b, name) values (1, 14, 24, 'd') on duplicate key update a = 12, b = 23",
		}
		for _, sqlStr := range sqls {
			tk.MustGetDBError(sqlStr, plannererrors.ErrNoReferencedRow2)
		}
		tk.MustExec("insert into t2 (id, a, b, name) values (1, 14, 26, 'b') on duplicate key update a = 12, b = 22, name = 'x'")
		tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 12 22 x"))
		if !ca.notNull {
			tk.MustExec("insert into t2 (id, a, b, name) values (1, 14, 26, 'b') on duplicate key update a = null, b = 22, name = 'y'")
			tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 <nil> 22 y"))
			tk.MustExec("insert into t2 (id, a, b, name) values (1, 15, 26, 'b') on duplicate key update b = null, name = 'z'")
			tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 <nil> <nil> z"))
		}
		tk.MustExec("insert into t2 (id, a, b, name) values (1, 15, 26, 'b') on duplicate key update a=13,b=23, name = 'c'")
		tk.MustQuery("select id, a, b, name from t2").Check(testkit.Rows("1 13 23 c"))

		// Test In txn.
		tk.MustExec("delete from t2")
		tk.MustExec("delete from t1")
		tk.MustExec("insert into t1 (id, a, b) values (1, 11, 21),(2, 12, 22), (3, 13, 23), (4, 14, 24)")
		tk.MustExec("insert into t2 (id, a, b, name) values (2, 11, 21, 'a')")
		tk.MustExec("begin")
		tk.MustExec("insert into t2 (id, a, b, name) values (2, 14, 26, 'b') on duplicate key update a = 12, b = 22, name = 'x'")
		tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("2 12 22 x"))
		tk.MustExec("rollback")
		tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("2 11 21 a"))

		tk.MustExec("begin")
		tk.MustExec("delete from t1 where id=3")
		tk.MustGetDBError("insert into t2 (id, a, b, name) values (2, 13, 23, 'y') on duplicate key update a = 13, b = 23, name = 'y'", plannererrors.ErrNoReferencedRow2)
		tk.MustExec("insert into t2 (id, a, b, name) values (2, 14, 24, 'z') on duplicate key update a = 14, b = 24, name = 'z'")
		tk.MustExec("insert into t1 (id, a, b) values (5, 15, 25)")
		tk.MustExec("insert into t2 (id, a, b, name) values (2, 15, 25, 'o') on duplicate key update a = 15, b = 25, name = 'o'")
		tk.MustExec("delete from t1 where id=1")
		tk.MustGetDBError("insert into t2 (id, a, b, name) values (2, 11, 21, 'y') on duplicate key update a = 11, b = 21, name = 'p'", plannererrors.ErrNoReferencedRow2)
		tk.MustExec("commit")
		tk.MustQuery("select id, a, b, name from t2").Check(testkit.Rows("2 15 25 o"))
	}

	// Case-9: test primary key is handle and contain foreign key column.
	tk.MustExec("drop table if exists t2;")
	tk.MustExec("drop table if exists t1;")
	tk.MustExec("set @@tidb_enable_clustered_index=0;")
	tk.MustExec("create table t1 (id int, a int, b int,  primary key (id));")
	tk.MustExec("create table t2 (b int,  a int, id int, name varchar(10), primary key (a), foreign key fk(a) references t1(id));")
	tk.MustExec("insert into t1 (id, a, b) values       (1, 11, 21),(2, 12, 22), (3, 13, 23), (4, 14, 24)")
	tk.MustExec("insert into t2 (id, a, b, name) values (11, 1, 21, 'a')")

	tk.MustExec("insert into t2 (id, a) values (11, 1) on duplicate key update a = 2, name = 'b'")
	tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("11 2 21 b"))
	tk.MustExec("insert into t2 (id, a, b)    values (11, 2, 22) on duplicate key update a = 3, name = 'c'")
	tk.MustExec("insert into t2 (id, a, name) values (11, 3, 'b') on duplicate key update b = b+10, name = 'd'")
	tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("11 3 31 d"))
	tk.MustExec("insert into t2 (id, a, name) values (11, 3, 'b') on duplicate key update id = 1, name = 'f'")
	tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 3 31 f"))
	tk.MustGetDBError("insert into t2 (id, a, name) values (1, 3, 'b') on duplicate key update a = 10", plannererrors.ErrNoReferencedRow2)
	tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 3 31 f"))

	// Test In txn.
	tk.MustExec("delete from t2")
	tk.MustExec("delete from t1")
	tk.MustExec("insert into t1 (id, a, b) values       (1, 11, 21),(2, 12, 22), (3, 13, 23), (4, 14, 24)")
	tk.MustExec("insert into t2 (id, a, b, name) values (1, 1, 21, 'a')")
	tk.MustExec("begin")
	tk.MustExec("insert into t2 (id, a) values (11, 1) on duplicate key update a = 2, name = 'b'")
	tk.MustExec("rollback")

	tk.MustExec("begin")
	tk.MustExec("delete from t1 where id=2")
	tk.MustGetDBError("insert into t2 (id, a) values (1, 1) on duplicate key update a = 2, name = 'b'", plannererrors.ErrNoReferencedRow2)
	tk.MustExec("insert into t2 (id, a) values (1, 1) on duplicate key update a = 3, name = 'c'")
	tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 3 21 c"))
	tk.MustExec("insert into t1 (id, a, b) values (5, 15, 25)")
	tk.MustExec("insert into t2 (id, a) values (3, 3) on duplicate key update a = 5, name = 'd'")
	tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 5 21 d"))
	tk.MustExec("delete from t1 where id=1")
	tk.MustGetDBError("insert into t2 (id, a) values (1, 5) on duplicate key update a = 1, name = 'e'", plannererrors.ErrNoReferencedRow2)
	tk.MustExec("commit")
	tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 5 21 d"))

	for _, ca := range []struct {
		name         string
		seed         string
		values       string
		affectedRows uint64
		rows         []string
	}{
		{
			name:         "insert after missing parent becomes available",
			values:       "(2, 1), (1, null), (3, 1)",
			affectedRows: 2,
			rows:         []string{"1 <nil>", "3 1"},
		},
		{
			name:         "update after missing parent becomes available",
			seed:         "(4, null)",
			values:       "(2, 1), (1, null), (4, 1)",
			affectedRows: 3,
			rows:         []string{"1 <nil>", "4 1"},
		},
	} {
		t.Run(ca.name, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("set @@foreign_key_checks=1")
			tk.MustExec("create table t_self_fk (id int primary key clustered, pid int, index(pid), constraint fk_pid foreign key(pid) references t_self_fk(id))")
			t.Cleanup(func() {
				tk.MustExec("drop table t_self_fk")
			})
			if ca.seed != "" {
				tk.MustExec("insert into t_self_fk values " + ca.seed)
			}
			tk.MustExec("insert ignore into t_self_fk values " + ca.values + " on duplicate key update pid=values(pid)")
			sc := tk.Session().GetSessionVars().StmtCtx
			affectedRows := sc.AffectedRows()
			warnings := sc.GetWarnings()
			require.Equal(t, ca.affectedRows, affectedRows)
			require.Len(t, warnings, 1)
			require.Equal(t, "Warning", warnings[0].Level)
			require.True(t, plannererrors.ErrNoReferencedRow2.Equal(warnings[0].Err), "%v", warnings[0].Err)
			tk.MustQuery("select id, pid from t_self_fk order by id").Check(testkit.Rows(ca.rows...))
			tk.MustExec("admin check table t_self_fk")
		})
	}

	for _, ca := range []struct {
		name         string
		definition   string
		values       string
		update       string
		normalInsert bool
		otherFK      bool
		affectedRows uint64
		warnings     int
		rows         []string
	}{
		{
			name:         "normal insert self reference",
			values:       "(1, 1)",
			normalInsert: true,
			affectedRows: 1,
			rows:         []string{"1 1"},
		},
		{
			name:         "ignore insert self reference",
			values:       "(1, 1)",
			affectedRows: 1,
			rows:         []string{"1 1"},
		},
		{
			name:         "ignore insert composite nonprimary self reference",
			definition:   "(id int primary key clustered, a varchar(20) not null, b int not null, pb int, pa varchar(20), unique key (b, a), foreign key (pb, pa) references t_self_fk(b, a)) charset utf8mb4 collate utf8mb4_general_ci",
			values:       "(1, 'Parent', 7, 7, 'parent')",
			update:       "pb=values(pb), pa=values(pa)",
			affectedRows: 1,
			rows:         []string{"1 Parent 7 7 parent"},
		},
		{
			name:         "ignore duplicate moves prechecked self reference",
			values:       "(1, 1), (1, 1)",
			update:       "id=2, pid=2",
			affectedRows: 3,
			rows:         []string{"2 2"},
		},
		{
			name:     "ignore insert missing other parent",
			values:   "(1, 2)",
			warnings: 1,
		},
		{
			name:         "rejected self reference does not become a parent",
			definition:   "(id int primary key clustered, pid int, guard_id int, constraint fk_pid foreign key(pid) references t_self_fk(id), constraint fk_guard foreign key(guard_id) references t_self_fk_guard(id))",
			values:       "(1, 1, 99), (2, 1, null), (3, 3, null)",
			otherFK:      true,
			affectedRows: 1,
			warnings:     2,
			rows:         []string{"3 3 <nil>"},
		},
	} {
		t.Run(ca.name, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("set @@foreign_key_checks=1")
			t.Cleanup(func() {
				tk.MustExec("drop table if exists t_self_fk")
				tk.MustExec("drop table if exists t_self_fk_guard")
			})
			if ca.otherFK {
				tk.MustExec("create table t_self_fk_guard (id int primary key)")
			}
			definition := ca.definition
			if definition == "" {
				definition = "(id int primary key clustered, pid int, index(pid), foreign key(pid) references t_self_fk(id))"
			}
			tk.MustExec("create table t_self_fk " + definition)
			if ca.normalInsert {
				tk.MustExec("insert into t_self_fk values " + ca.values)
			} else {
				update := ca.update
				if update == "" {
					update = "pid=values(pid)"
				}
				tk.MustExec("insert ignore into t_self_fk values " + ca.values + " on duplicate key update " + update)
			}
			sc := tk.Session().GetSessionVars().StmtCtx
			affectedRows := sc.AffectedRows()
			warnings := sc.GetWarnings()
			require.Equal(t, ca.affectedRows, affectedRows)
			require.Len(t, warnings, ca.warnings)
			for _, warning := range warnings {
				require.Equal(t, "Warning", warning.Level)
				require.True(t, plannererrors.ErrNoReferencedRow2.Equal(warning.Err), "%v", warning.Err)
			}
			tk.MustQuery("select * from t_self_fk order by id").Check(testkit.Rows(ca.rows...))
			tk.MustExec("admin check table t_self_fk")
		})
	}

	t.Run("ODKU without IGNORE still checks foreign keys", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set @@foreign_key_checks=1")
		tk.MustExec("create table t_odku_fk (id int primary key clustered, pid int, foreign key(pid) references t_odku_fk(id))")
		t.Cleanup(func() {
			tk.MustExec("drop table t_odku_fk")
		})
		err := tk.ExecToErr(
			"insert into t_odku_fk values (1, 99) on duplicate key update pid=values(pid)")
		require.True(t, plannererrors.ErrNoReferencedRow2.Equal(err), "%v", err)
		tk.MustQuery("select * from t_odku_fk").Check(testkit.Rows())
	})
}

func TestForeignKeyCheckAndLock(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("use test")

	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("set @@foreign_key_checks=1")
	tk2.MustExec("use test")

	if !*realtikvtest.WithRealTiKV {
		// Unistore doesn't write lock records on secondary keys with value unchanged, causing it incorrectly ignores
		// conflicts between transactions on these kinds of keys. This may make the test fail if fair locking is
		// enabled. So disable it if it's not running with real tikv.
		tk.MustExec("set @@tidb_pessimistic_txn_fair_locking = 0")
		tk2.MustExec("set @@tidb_pessimistic_txn_fair_locking = 0")
	}

	cases := []struct {
		prepareSQLs []string
	}{
		// Case-1: test unique index only contain foreign key columns.
		{
			prepareSQLs: []string{
				"create table t1 (id int, name varchar(10), unique index (id))",
				"create table t2 (a int,  name varchar(10), unique index (a), foreign key fk(a) references t1(id))",
			},
		},
		//Case-2: test unique index contain foreign key columns and other columns.
		{
			prepareSQLs: []string{
				"create table t1 (id int, name varchar(10), unique index (id, name))",
				"create table t2 (name varchar(10), a int,  unique index (a,  name), foreign key fk(a) references t1(id))",
			},
		},
		//Case-3: test non-unique index only contain foreign key columns.
		{
			prepareSQLs: []string{
				"create table t1 (id int, name varchar(10), index (id))",
				"create table t2 (a int,  name varchar(10), index (a), foreign key fk(a) references t1(id))",
			},
		},
		//Case-4: test non-unique index contain foreign key columns and other columns.
		{
			prepareSQLs: []string{
				"create table t1 (id int, name varchar(10), index (id, name))",
				"create table t2 (name varchar(10), a int,  index (a,  name), foreign key fk(a) references t1(id))",
			},
		},
		//Case-5: test primary key only contain foreign key columns, and disable tidb_enable_clustered_index.
		{
			prepareSQLs: []string{
				"set @@tidb_enable_clustered_index=0;",
				"create table t1 (id int, name varchar(10), primary key (id))",
				"create table t2 (a int,  name varchar(10), primary key (a), foreign key fk(a) references t1(id))",
			},
		},
		//Case-6: test primary key only contain foreign key columns, and enable tidb_enable_clustered_index.
		{
			prepareSQLs: []string{
				"set @@tidb_enable_clustered_index=1;",
				"create table t1 (id int, name varchar(10), primary key (id))",
				"create table t2 (a int,  name varchar(10), primary key (a), foreign key fk(a) references t1(id))",
			},
		},
		//Case-7: test primary key contain foreign key columns and other column, and disable tidb_enable_clustered_index.
		{
			prepareSQLs: []string{
				"set @@tidb_enable_clustered_index=0;",
				"create table t1 (id int, name varchar(10), primary key (id, name))",
				"create table t2 (a int,  name varchar(10), primary key (a , name), foreign key fk(a) references t1(id))",
			},
		},
		// Case-8: test primary key contain foreign key columns and other column, and enable tidb_enable_clustered_index.
		{
			prepareSQLs: []string{
				"set @@tidb_enable_clustered_index=1;",
				"create table t1 (id int, name varchar(10), primary key (id, name))",
				"create table t2 (a int,  name varchar(10), primary key (a , name), foreign key fk(a) references t1(id))",
			},
		},
	}

	for _, ca := range cases {
		tk.MustExec("drop table if exists t2;")
		tk.MustExec("drop table if exists t1;")
		for _, sql := range ca.prepareSQLs {
			tk.MustExec(sql)
		}
		// Test delete in optimistic txn
		tk.MustExec("insert into t1 (id, name) values (1, 'a');")
		// Test insert child table
		tk.MustExec("begin optimistic")
		tk.MustExec("insert into t2 (a, name) values (1, 'a');")
		tk2.MustExec("delete from t1 where id = 1")
		err := tk.ExecToErr("commit")
		require.NotNil(t, err)
		require.Contains(t, err.Error(), "Write conflict")
		tk.MustQuery("select id, name from t1 order by name").Check(testkit.Rows())
		tk.MustQuery("select a,  name from t2 order by name").Check(testkit.Rows())

		// Test update in optimistic txn
		tk.MustExec("insert into t1 (id, name) values (1, 'a');")
		tk.MustExec("begin optimistic")
		tk.MustExec("insert into t2 (a, name) values (1, 'a');")
		tk2.MustExec("update t1 set id=2 where id = 1")
		err = tk.ExecToErr("commit")
		require.NotNil(t, err)
		require.Contains(t, err.Error(), "Write conflict")
		tk.MustQuery("select id, name from t1 order by name").Check(testkit.Rows("2 a"))
		tk.MustQuery("select a,  name from t2 order by name").Check(testkit.Rows())

		// Test update child table
		tk.MustExec("delete from t1")
		tk.MustExec("delete from t2")
		tk.MustExec("insert into t1 (id, name) values (1, 'a'), (2, 'b');")
		tk.MustExec("insert into t2 (a, name) values (1, 'a');")
		tk.MustExec("begin optimistic")
		tk.MustExec("update t2 set a=2 where a = 1")
		tk2.MustExec("delete from t1 where id = 2")
		err = tk.ExecToErr("commit")
		require.Error(t, err)
		require.Contains(t, err.Error(), "Write conflict")
		tk.MustQuery("select id, name from t1 order by name").Check(testkit.Rows("1 a"))
		tk.MustQuery("select a,  name from t2 order by name").Check(testkit.Rows("1 a"))

		// Test in pessimistic txn
		tk.MustExec("delete from t2")
		// Test insert child table
		tk.MustExec("begin pessimistic")
		tk.MustExec("insert into t2 (a, name) values (1, 'a');")
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			tk2.MustExec("begin pessimistic")
			err := tk2.ExecToErr("update t1 set id = 2 where id = 1")
			require.NotNil(t, err)
			require.Equal(t, "[planner:1451]Cannot delete or update a parent row: a foreign key constraint fails (`test`.`t2`, CONSTRAINT `fk` FOREIGN KEY (`a`) REFERENCES `t1` (`id`))", err.Error())
			tk2.MustExec("commit")
		}()
		time.Sleep(time.Millisecond * 50)
		tk.MustExec("commit")
		wg.Wait()
		tk.MustQuery("select id, name from t1 order by name").Check(testkit.Rows("1 a"))
		tk.MustQuery("select a,  name from t2 order by name").Check(testkit.Rows("1 a"))

		// Test update child table
		tk.MustExec("insert into t1 (id, name) values (2, 'b');")
		tk.MustExec("begin pessimistic")
		tk.MustExec("update t2 set a=2 where a = 1")
		wg.Add(1)
		go func() {
			defer wg.Done()
			tk2.MustExec("begin pessimistic")
			err := tk2.ExecToErr("update t1 set id = 3 where id = 2")
			require.NotNil(t, err)
			require.Equal(t, "[planner:1451]Cannot delete or update a parent row: a foreign key constraint fails (`test`.`t2`, CONSTRAINT `fk` FOREIGN KEY (`a`) REFERENCES `t1` (`id`))", err.Error())
			tk2.MustExec("commit")
		}()
		time.Sleep(time.Millisecond * 50)
		tk.MustExec("commit")
		wg.Wait()
		tk.MustQuery("select id, name from t1 order by name").Check(testkit.Rows("1 a", "2 b"))
		tk.MustQuery("select a,  name from t2 order by name").Check(testkit.Rows("2 a"))

		// Test delete parent table in pessimistic txn
		tk.MustExec("begin pessimistic")
		tk.MustExec("insert into t2 (a, name) values (1, 'a');")
		wg.Add(1)
		go func() {
			defer wg.Done()
			tk2.MustExec("begin pessimistic")
			err := tk2.ExecToErr("delete from t1 where id = 1")
			require.NotNil(t, err)
			require.Equal(t, "[planner:1451]Cannot delete or update a parent row: a foreign key constraint fails (`test`.`t2`, CONSTRAINT `fk` FOREIGN KEY (`a`) REFERENCES `t1` (`id`))", err.Error())
			tk2.MustExec("commit")
		}()
		time.Sleep(time.Millisecond * 50)
		tk.MustExec("commit")
		wg.Wait()
		tk.MustQuery("select id, name from t1 order by name").Check(testkit.Rows("1 a", "2 b"))
		tk.MustQuery("select a,  name from t2 order by a").Check(testkit.Rows("1 a", "2 a"))

		tk.MustExec("delete from t2")
		tk.MustExec("begin pessimistic")
		tk.MustExec("insert into t2 (a, name) values (1, 'a');")
		wg.Add(1)
		go func() {
			defer wg.Done()
			tk2.MustExec("begin pessimistic")
			err := tk2.ExecToErr("delete from t1 where id < 5") // Also test the non-fast path
			require.NotNil(t, err)
			require.Equal(t, "[planner:1451]Cannot delete or update a parent row: a foreign key constraint fails (`test`.`t2`, CONSTRAINT `fk` FOREIGN KEY (`a`) REFERENCES `t1` (`id`))", err.Error())
			tk2.MustExec("commit")
		}()
		time.Sleep(time.Millisecond * 50)
		tk.MustExec("commit")
		wg.Wait()
		tk.MustQuery("select id, name from t1 order by name").Check(testkit.Rows("1 a", "2 b"))
		tk.MustQuery("select a,  name from t2 order by a").Check(testkit.Rows("1 a"))

		// Test delete parent table in auto-commit txn
		// TODO(crazycs520): fix following test.
		/*
			tk.MustExec("delete from t2")
			tk.MustExec("begin pessimistic")
			tk.MustExec("delete from t2;") // active txn
			tk.MustExec("insert into t2 (a, name) values (1, 'a');")
			wg.Add(1)
			go func() {
				defer wg.Done()
				tk2.MustGetDBError("delete from t1 where id = 1", plannererrors.ErrRowIsReferenced2)
			}()
			time.Sleep(time.Millisecond * 50)
			tk.MustExec("commit")
			wg.Wait()
		*/
	}
}

func TestForeignKeyOnInsertOnDuplicateParentTableCheck(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("use test")

	for _, ca := range foreignKeyTestCase1 {
		tk.MustExec("drop table if exists t2;")
		tk.MustExec("drop table if exists t1;")
		for _, sql := range ca.prepareSQLs {
			tk.MustExec(sql)
		}
		if !ca.notNull {
			tk.MustExec("insert into t1 (id, a, b) values (1, 11, 21),(2, 12, 22), (3, 13, 23), (4, 14, 24), (5, 15, null), (6, null, 26), (7, null, null);")
			tk.MustExec("insert into t2 (id, a, b, name) values (1, 11, 21, 'a'), (5, 15, null, 'e'), (6, null, 26, 'f'), (7, null, null, 'g');")

			tk.MustExec("insert into t1 (id, a) values (2, 12) on duplicate key update a=a+100, b=b+200")
			tk.MustExec("insert into t1 (id, a) values (3, 13), (2, 12) on duplicate key update a=a+1000, b=b+2000")
			tk.MustExec("insert into t1 (id) values (5), (6), (7) on duplicate key update a=a+10000, b=b+20000")
			tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("1 11 21", "2 1112 2222", "3 1013 2023", "4 14 24", "5 10015 <nil>", "6 <nil> 20026", "7 <nil> <nil>"))
			tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 11 21 a", "5 15 <nil> e", "6 <nil> 26 f", "7 <nil> <nil> g"))

			tk.MustGetDBError("insert into t1 (id, a) values (1, 11) on duplicate key update a=a+10, b=b+20", plannererrors.ErrRowIsReferenced2)
			tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("1 11 21", "2 1112 2222", "3 1013 2023", "4 14 24", "5 10015 <nil>", "6 <nil> 20026", "7 <nil> <nil>"))
			tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 11 21 a", "5 15 <nil> e", "6 <nil> 26 f", "7 <nil> <nil> g"))
		} else {
			tk.MustExec("insert into t1 (id, a, b) values (1, 11, 21),(2, 12, 22), (3, 13, 23), (4, 14, 24)")
			tk.MustExec("insert into t2 (id, a, b, name) values (1, 11, 21, 'a');")

			tk.MustExec("insert into t1 (id, a, b) values (2, 12, 22) on duplicate key update a=a+100, b=b+200")
			tk.MustExec("insert into t1 (id, a, b) values (3, 13, 23), (2, 12, 22) on duplicate key update a=a+1000, b=b+2000")
			tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("1 11 21", "2 1112 2222", "3 1013 2023", "4 14 24"))
			tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 11 21 a"))

			tk.MustExec("insert into t1 (id, a, b) values (1, 11, 21) on duplicate key update id=11")
			tk.MustGetDBError("insert into t1 (id, a, b) values (11, 11, 21) on duplicate key update a=a+10, b=b+20", plannererrors.ErrRowIsReferenced2)
			tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("2 1112 2222", "3 1013 2023", "4 14 24", "11 11 21"))
			tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 11 21 a"))
		}
	}

	// Case-9: test primary key is handle and contain foreign key column.
	tk.MustExec("drop table if exists t2;")
	tk.MustExec("drop table if exists t1;")
	tk.MustExec("set @@tidb_enable_clustered_index=0;")
	tk.MustExec("create table t1 (id int, a int, b int,  primary key (id));")
	tk.MustExec("create table t2 (b int,  a int, id int, name varchar(10), primary key (a), foreign key fk(a) references t1(id));")
	tk.MustExec("insert into t1 (id, a, b) values       (1, 11, 21),(2, 12, 22), (3, 13, 23), (4, 14, 24)")
	tk.MustExec("insert into t2 (id, a, b, name) values (11, 1, 21, 'a')")

	tk.MustExec("insert into t1 (id, a, b) values (2, 0, 0), (3, 0, 0) on duplicate key update id=id+100")
	tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("1 11 21", "4 14 24", "102 12 22", "103 13 23"))

	tk.MustExec("insert into t1 (id, a, b) values (1, 0, 0) on duplicate key update a=a+100")
	tk.MustGetDBError("insert into t1 (id, a, b) values (1, 0, 0) on duplicate key update id=100+id", plannererrors.ErrRowIsReferenced2)
	tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("1 111 21", "4 14 24", "102 12 22", "103 13 23"))
	tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("11 1 21 a"))

	// Case-10: Test insert into parent table failed cause by foreign key check, see https://github.com/pingcap/tidb/issues/39200.
	tk.MustExec("drop table if exists t1,t2;")
	tk.MustExec("create table t1 (id int key);")
	tk.MustExec("create table t2 (id int, foreign key fk(id) references t1(id));")
	tk.MustExec("set @@foreign_key_checks=0")
	tk.MustExec("insert into t2 values (1)")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("insert into t1 values (1) on duplicate key update id=2")
}

func TestForeignKeyConcurrentInsertChildTable(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("use test")
	tk.MustExec("create table t1 (id int, a int, primary key (id));")
	tk.MustExec("create table t2 (id int, a int, index(a),  foreign key fk(a) references t1(id));")
	tk.MustExec("insert into  t1 (id, a) values (1, 11),(2, 12), (3, 13), (4, 14)")
	var wg sync.WaitGroup
	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("set @@global.tidb_enable_foreign_key=1")
			tk.MustExec("set @@foreign_key_checks=1")
			tk.MustExec("use test")
			for cnt := range 20 {
				id := cnt%4 + 1
				sql := fmt.Sprintf("insert into t2 (id, a) values (%v, %v)", cnt, id)
				tk.MustExec(sql)
			}
		}()
	}
	wg.Wait()
}

func TestForeignKeyOnUpdateChildTable(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("use test")

	for _, ca := range foreignKeyTestCase1 {
		tk.MustExec("drop table if exists t2;")
		tk.MustExec("drop table if exists t1;")
		for _, sql := range ca.prepareSQLs {
			tk.MustExec(sql)
		}
		tk.MustExec("insert into t1 (id, a, b) values (1, 11, 21),(2, 12, 22), (3, 13, 23), (4, 14, 24)")
		tk.MustExec("insert into t2 (id, a, b, name) values (1, 11, 21, 'a')")

		sqls := []string{
			"update t2 set a=100, b = 200 where id = 1",
			"update t2 set a=a+10, b = b+20 where a = 11",
			"update t2 set a=a+100, b = b+200",
			"update t2 set a=12, b = 23 where id = 1",
		}
		for _, sqlStr := range sqls {
			tk.MustGetDBError(sqlStr, plannererrors.ErrNoReferencedRow2)
		}
		tk.MustExec("update t2 set a=12, b = 22 where id = 1")
		tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 12 22 a"))
		if !ca.notNull {
			tk.MustExec("update t2 set a=null, b = 22 where a = 12 ")
			tk.MustExec("update t2 set b = null where b = 22 ")
			tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 <nil> <nil> a"))
		}
		tk.MustExec("update t2 set a=13, b=23 where id = 1")
		tk.MustQuery("select id, a, b, name from t2").Check(testkit.Rows("1 13 23 a"))

		// Test In txn.
		tk.MustExec("delete from t2")
		tk.MustExec("delete from t1")
		tk.MustExec("insert into t1 (id, a, b) values (1, 11, 21),(2, 12, 22), (3, 13, 23), (4, 14, 24)")
		tk.MustExec("insert into t2 (id, a, b, name) values (1, 11, 21, 'a')")
		tk.MustExec("begin")
		tk.MustExec("update t2 set a=12, b=22 where id=1")
		tk.MustExec("rollback")

		tk.MustExec("begin")
		tk.MustExec("delete from t1 where id=2")
		tk.MustGetDBError("update t2 set a=12, b=22 where id=1", plannererrors.ErrNoReferencedRow2)
		tk.MustExec("update t2 set a=13, b=23 where id=1")
		tk.MustExec("insert into t1 (id, a, b) values (5, 15, 25)")
		tk.MustExec("update t2 set a=15, b=25 where id=1")
		tk.MustExec("delete from t1 where id=1")
		tk.MustGetDBError("update t2 set a=11, b=21 where id=1", plannererrors.ErrNoReferencedRow2)
		tk.MustExec("commit")
		tk.MustQuery("select id, a, b, name from t2").Check(testkit.Rows("1 15 25 a"))
	}

	// Case-9: test primary key is handle and contain foreign key column.
	tk.MustExec("drop table if exists t2;")
	tk.MustExec("drop table if exists t1;")
	tk.MustExec("set @@tidb_enable_clustered_index=0;")
	tk.MustExec("create table t1 (id int, a int, b int,  primary key (id));")
	tk.MustExec("create table t2 (b int,  a int, id int, name varchar(10), primary key (a), foreign key fk(a) references t1(id));")
	tk.MustExec("insert into t1 (id, a, b) values       (1, 11, 21),(2, 12, 22), (3, 13, 23), (4, 14, 24)")
	tk.MustExec("insert into t2 (id, a, b, name) values (11, 1, 21, 'a')")
	tk.MustExec("update t2 set a = 2 where id = 11")
	tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("11 2 21 a"))
	tk.MustExec("update t2 set a = 3 where id = 11")
	tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("11 3 21 a"))
	tk.MustExec("update t2 set b=b+1 where id = 11")
	tk.MustQuery("select id, a, b , name from t2 order by id").Check(testkit.Rows("11 3 22 a"))
	tk.MustExec("update t2 set id = 1 where id = 11")
	tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 3 22 a"))
	tk.MustGetDBError("update t2 set a = 10 where id = 1", plannererrors.ErrNoReferencedRow2)
	tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 3 22 a"))

	// Test In txn.
	tk.MustExec("delete from t2")
	tk.MustExec("delete from t1")
	tk.MustExec("insert into t1 (id, a, b) values       (1, 11, 21),(2, 12, 22), (3, 13, 23), (4, 14, 24)")
	tk.MustExec("insert into t2 (id, a, b, name) values (1, 1, 21, 'a')")
	tk.MustExec("begin")
	tk.MustExec("update t2 set a=2, b=22 where id=1")
	tk.MustExec("rollback")

	tk.MustExec("begin")
	tk.MustExec("delete from t1 where id=2")
	tk.MustGetDBError("update t2 set a=2, b=22 where id=1", plannererrors.ErrNoReferencedRow2)
	tk.MustExec("update t2 set a=3, b=23 where id=1")
	tk.MustExec("insert into t1 (id, a, b) values (5, 15, 25)")
	tk.MustExec("update t2 set a=5, b=25 where id=1")
	tk.MustExec("delete from t1 where id=1")
	tk.MustGetDBError("update t2 set a=1, b=21 where id=1", plannererrors.ErrNoReferencedRow2)
	tk.MustExec("commit")
	tk.MustQuery("select id, a, b, name from t2").Check(testkit.Rows("1 5 25 a"))
}

func TestForeignKeyOnUpdateParentTableCheck(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("use test")
	for _, ca := range foreignKeyTestCase1 {
		tk.MustExec("drop table if exists t2;")
		tk.MustExec("drop table if exists t1;")
		for _, sql := range ca.prepareSQLs {
			tk.MustExec(sql)
		}
		if !ca.notNull {
			tk.MustExec("insert into t1 (id, a, b) values (1, 11, 21),(2, 12, 22), (3, 13, 23), (4, 14, 24), (5, 15, null), (6, null, 26), (7, null, null);")
			tk.MustExec("insert into t2 (id, a, b, name) values (1, 11, 21, 'a'), (5, 15, null, 'e'), (6, null, 26, 'f'), (7, null, null, 'g');")

			tk.MustExec("update t1 set a=a+100, b = b+200 where id = 2")
			tk.MustExec("update t1 set a=a+1000, b = b+2000 where a = 13 or b=222")
			tk.MustExec("update t1 set a=a+10000, b = b+20000 where id = 5 or a is null or b is null")
			tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("1 11 21", "2 1112 2222", "3 1013 2023", "4 14 24", "5 10015 <nil>", "6 <nil> 20026", "7 <nil> <nil>"))
			tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 11 21 a", "5 15 <nil> e", "6 <nil> 26 f", "7 <nil> <nil> g"))
			tk.MustGetDBError("update t1 set a=a+10, b = b+20 where id = 1 or a = 1112 or b = 24", plannererrors.ErrRowIsReferenced2)
			tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("1 11 21", "2 1112 2222", "3 1013 2023", "4 14 24", "5 10015 <nil>", "6 <nil> 20026", "7 <nil> <nil>"))
			tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 11 21 a", "5 15 <nil> e", "6 <nil> 26 f", "7 <nil> <nil> g"))
		} else {
			tk.MustExec("insert into t1 (id, a, b) values (1, 11, 21),(2, 12, 22), (3, 13, 23), (4, 14, 24)")
			tk.MustExec("insert into t2 (id, a, b, name) values (1, 11, 21, 'a');")
			tk.MustExec("update t1 set a=a+100, b = b+200 where id = 2")
			tk.MustExec("update t1 set a=a+1000, b = b+2000 where a = 13 or b=222")
			tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("1 11 21", "2 1112 2222", "3 1013 2023", "4 14 24"))
			tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 11 21 a"))
			tk.MustGetDBError("update t1 set a=a+10, b = b+20 where id = 1 or a = 1112 or b = 24", plannererrors.ErrRowIsReferenced2)
			tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("1 11 21", "2 1112 2222", "3 1013 2023", "4 14 24"))
			tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 11 21 a"))
		}
	}
	// Case-9: test primary key is handle and contain foreign key column.
	tk.MustExec("drop table if exists t2;")
	tk.MustExec("drop table if exists t1;")
	tk.MustExec("set @@tidb_enable_clustered_index=0;")
	tk.MustExec("create table t1 (id int, a int, b int,  primary key (id));")
	tk.MustExec("create table t2 (b int,  a int, id int, name varchar(10), primary key (a), foreign key fk(a) references t1(id));")
	tk.MustExec("insert into t1 (id, a, b) values       (1, 11, 21),(2, 12, 22), (3, 13, 23), (4, 14, 24)")
	tk.MustExec("insert into t2 (id, a, b, name) values (11, 1, 21, 'a')")
	tk.MustExec("update t1 set id = id + 100 where id =2 or a = 13")
	tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("1 11 21", "4 14 24", "102 12 22", "103 13 23"))
	tk.MustGetDBError("update t1 set id = id+10 where id = 1 or b = 24", plannererrors.ErrRowIsReferenced2)
	tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("1 11 21", "4 14 24", "102 12 22", "103 13 23"))
	tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("11 1 21 a"))
	for _, ca := range []struct {
		name         string
		definition   string
		prepareSQLs  []string
		sql          string
		affectedRows uint64
		warnings     []error
		rows         []string
		otherParent  bool
		inTxn        bool
	}{
		{
			name:         "normal self update",
			prepareSQLs:  []string{"insert into t_self_update values (1, 1)"},
			sql:          "update t_self_update set id=2, pid=2 where id=1",
			affectedRows: 1,
			rows:         []string{"2 2"},
		},
		{
			name:         "ignore self update",
			prepareSQLs:  []string{"insert into t_self_update values (1, 1)"},
			sql:          "update ignore t_self_update set id=2, pid=2 where id=1",
			affectedRows: 1,
			rows:         []string{"2 2"},
		},
		{
			name:         "ignore previously null self reference",
			prepareSQLs:  []string{"insert into t_self_update values (1, null)"},
			sql:          "update ignore t_self_update set id=2, pid=2 where id=1",
			affectedRows: 1,
			rows:         []string{"2 2"},
		},
		{
			name:         "ignore duplicate update self reference",
			prepareSQLs:  []string{"insert into t_self_update values (1, 1)"},
			sql:          "insert ignore into t_self_update values (1, 1) on duplicate key update id=2, pid=2",
			affectedRows: 2,
			rows:         []string{"2 2"},
		},
		{
			name:         "ignore nullable self reference removed",
			prepareSQLs:  []string{"insert into t_self_update values (1, 1)"},
			sql:          "update ignore t_self_update set id=2, pid=null where id=1",
			affectedRows: 1,
			rows:         []string{"2 <nil>"},
		},
		{
			name:        "ignore retains another child",
			prepareSQLs: []string{"insert into t_self_update values (1, 1), (3, 1)"},
			sql:         "update ignore t_self_update set id=2, pid=2 where id=1",
			warnings:    []error{plannererrors.ErrRowIsReferenced2},
			rows:        []string{"1 1", "3 1"},
		},
		{
			name:        "ignore retains new memory child",
			prepareSQLs: []string{"insert into t_self_update values (1, 1)", "begin", "insert into t_self_update values (3, 1)"},
			sql:         "update ignore t_self_update set id=2, pid=2 where id=1",
			warnings:    []error{plannererrors.ErrRowIsReferenced2},
			rows:        []string{"1 1", "3 1"},
			inTxn:       true,
		},
		{
			name:        "ignore retains new reference to removed parent",
			prepareSQLs: []string{"insert into t_self_update values (1, 1)"},
			sql:         "update ignore t_self_update set id=2 where id=1",
			warnings:    []error{plannererrors.ErrRowIsReferenced2},
			rows:        []string{"1 1"},
		},
		{
			name:        "ignore missing other parent without parent update",
			prepareSQLs: []string{"insert into t_self_update values (1, 1)"},
			sql:         "update ignore t_self_update set pid=99 where id=1",
			warnings:    []error{plannererrors.ErrNoReferencedRow2},
			rows:        []string{"1 1"},
		},
		{
			name:         "ignore unique child index",
			definition:   "(id int primary key clustered, pid int, unique index(pid), foreign key(pid) references t_self_update(id))",
			prepareSQLs:  []string{"insert into t_self_update values (1, 1)"},
			sql:          "update ignore t_self_update set id=2, pid=2 where id=1",
			affectedRows: 1,
			rows:         []string{"2 2"},
		},
		{
			name:         "ignore primary child record key",
			definition:   "(id int primary key clustered, pid int, unique index(pid), foreign key(id) references t_self_update(pid))",
			prepareSQLs:  []string{"insert into t_self_update values (1, 1)"},
			sql:          "update ignore t_self_update set id=2, pid=2 where id=1",
			affectedRows: 1,
			rows:         []string{"2 2"},
		},
		{
			name:         "ignore hidden old handle",
			definition:   "(id int, pid int, unique index(id), index(pid), foreign key(pid) references t_self_update(id))",
			prepareSQLs:  []string{"insert into t_self_update values (40, 40)"},
			sql:          "update ignore t_self_update set id=41, pid=41 where id=40",
			affectedRows: 1,
			rows:         []string{"41 41"},
		},
		{
			name:         "ignore composite nonprimary self reference",
			definition:   "(id int primary key clustered, a varchar(20) collate utf8mb4_general_ci, b int, pb int, pa varchar(20) collate utf8mb4_general_ci, unique index(b,a), index(pb,pa), foreign key(pb,pa) references t_self_update(b,a))",
			prepareSQLs:  []string{"insert into t_self_update values (11, 'Parent', 7, 7, 'parent')"},
			sql:          "update ignore t_self_update set a='Other', b=8, pb=8, pa='other' where id=11",
			affectedRows: 1,
			rows:         []string{"11 Other 8 8 other"},
		},
		{
			name:         "ignore common old handle",
			definition:   "(id varchar(20), seq int, pid varchar(20), pseq int, primary key(id,seq) clustered, index(pid,pseq), foreign key(pid,pseq) references t_self_update(id,seq))",
			prepareSQLs:  []string{"insert into t_self_update values ('a', 40, 'a', 40)"},
			sql:          "update ignore t_self_update set id='b', seq=41, pid='b', pseq=41 where id='a'",
			affectedRows: 1,
			rows:         []string{"b 41 b 41"},
		},
		{
			name:         "ignore memory own key shadows old snapshot child",
			definition:   "(id int primary key clustered, pid int, aux int, unique index(pid,aux), foreign key(pid) references t_self_update(id))",
			prepareSQLs:  []string{"insert into t_self_update values (1, 1, 10), (3, 1, 20)", "begin", "delete from t_self_update where id=3", "update t_self_update set aux=20 where id=1"},
			sql:          "update ignore t_self_update set id=2, pid=2 where id=1",
			affectedRows: 1,
			rows:         []string{"2 2 20"},
			inTxn:        true,
		},
		{
			name:        "ignore normalized null needs real parent",
			definition:  "(id int primary key clustered, pid int not null, index(pid), foreign key(pid) references t_self_update(id))",
			prepareSQLs: []string{"insert into t_self_update values (1, 1)"},
			sql:         "update ignore t_self_update set id=2, pid=null where id=1",
			warnings:    []error{table.ErrColumnCantNull, plannererrors.ErrNoReferencedRow2},
			rows:        []string{"1 1"},
		},
		{
			name:         "ignore normalized null with real parent",
			definition:   "(id int primary key clustered, pid int not null, index(pid), foreign key(pid) references t_self_update(id))",
			prepareSQLs:  []string{"insert into t_self_update values (0, 0), (1, 1)"},
			sql:          "update ignore t_self_update set id=2, pid=null where id=1",
			affectedRows: 1,
			warnings:     []error{table.ErrColumnCantNull},
			rows:         []string{"0 0", "2 0"},
		},
		{
			name:        "ignore nonself normalized null needs real parent",
			definition:  "(id int primary key clustered, pid int not null, foreign key(pid) references t_self_update_guard(id))",
			otherParent: true,
			prepareSQLs: []string{"insert into t_self_update_guard values (1)", "insert into t_self_update values (1, 1)"},
			sql:         "update ignore t_self_update set pid=null where id=1",
			warnings:    []error{table.ErrColumnCantNull, plannererrors.ErrNoReferencedRow2},
			rows:        []string{"1 1"},
		},
		{
			name:         "ignore rejected update does not publish parent",
			definition:   "(id int primary key clustered, pid int, guard_id int, index(pid), foreign key(pid) references t_self_update(id), foreign key(guard_id) references t_self_update_guard(id))",
			otherParent:  true,
			prepareSQLs:  []string{"insert into t_self_update_guard values (1)", "insert into t_self_update values (1, 1, 1), (3, null, null), (5, null, null)"},
			sql:          "update ignore t_self_update set pid=case id when 1 then 2 when 3 then 2 else 6 end, guard_id=case id when 1 then 99 else guard_id end, id=case id when 1 then 2 when 5 then 6 else id end order by id",
			affectedRows: 1,
			warnings:     []error{plannererrors.ErrNoReferencedRow2, plannererrors.ErrNoReferencedRow2},
			rows:         []string{"1 1 1", "3 <nil> <nil>", "6 6 <nil>"},
		},
		{
			name:         "ignore existing cascade order",
			definition:   "(id int primary key clustered, pid int, index(pid), foreign key(pid) references t_self_update(id) on update cascade)",
			prepareSQLs:  []string{"insert into t_self_update values (1, 1), (3, 1)"},
			sql:          "update ignore t_self_update set id=2 where id=1",
			affectedRows: 1,
			rows:         []string{"2 2", "3 2"},
		},
		{
			name:         "ignore existing set null order",
			definition:   "(id int primary key clustered, pid int, index(pid), foreign key(pid) references t_self_update(id) on update set null)",
			prepareSQLs:  []string{"insert into t_self_update values (1, 1), (3, 1)"},
			sql:          "update ignore t_self_update set id=2 where id=1",
			affectedRows: 1,
			rows:         []string{"2 <nil>", "3 <nil>"},
		},
		{
			name:         "ignore changed child retains cascade fallback",
			definition:   "(id int primary key clustered, pid int, index(pid), foreign key(pid) references t_self_update(id) on update cascade)",
			prepareSQLs:  []string{"insert into t_self_update values (1, null), (3, 1)"},
			sql:          "update ignore t_self_update set id=2, pid=1 where id=1",
			affectedRows: 1,
			rows:         []string{"2 2", "3 2"},
		},
		{
			name:         "ignore changed child retains set null fallback",
			definition:   "(id int primary key clustered, pid int, index(pid), foreign key(pid) references t_self_update(id) on update set null)",
			prepareSQLs:  []string{"insert into t_self_update values (1, null), (3, 1)"},
			sql:          "update ignore t_self_update set id=2, pid=1 where id=1",
			affectedRows: 1,
			rows:         []string{"2 <nil>", "3 <nil>"},
		},
	} {
		t.Run(ca.name, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("set @@foreign_key_checks=1")
			t.Cleanup(func() {
				tk.MustExec("rollback")
				tk.MustExec("set @@foreign_key_checks=0")
				tk.MustExec("drop table if exists t_self_update, t_self_update_guard")
			})
			if ca.otherParent {
				tk.MustExec("create table t_self_update_guard (id int primary key)")
			}
			definition := ca.definition
			if definition == "" {
				definition = "(id int primary key clustered, pid int, index(pid), foreign key(pid) references t_self_update(id))"
			}
			tk.MustExec("create table t_self_update " + definition)
			for _, sql := range ca.prepareSQLs {
				tk.MustExec(sql)
			}
			tk.MustExec(ca.sql)
			sc := tk.Session().GetSessionVars().StmtCtx
			require.Equal(t, ca.affectedRows, sc.AffectedRows())
			warnings := sc.GetWarnings()
			require.Len(t, warnings, len(ca.warnings))
			for i, warning := range warnings {
				require.Equal(t, "Warning", warning.Level)
				switch ca.warnings[i] {
				case table.ErrColumnCantNull:
					require.True(t, table.ErrColumnCantNull.Equal(warning.Err), "%v", warning.Err)
				case plannererrors.ErrNoReferencedRow2:
					require.True(t, plannererrors.ErrNoReferencedRow2.Equal(warning.Err), "%v", warning.Err)
				case plannererrors.ErrRowIsReferenced2:
					require.True(t, plannererrors.ErrRowIsReferenced2.Equal(warning.Err), "%v", warning.Err)
				default:
					t.Fatalf("unexpected warning oracle: %v", ca.warnings[i])
				}
			}
			if ca.inTxn {
				tk.MustExec("commit")
			}
			tk.MustQuery("select * from t_self_update order by id").Check(testkit.Rows(ca.rows...))
			tk.MustExec("admin check table t_self_update")
		})
	}
}

func TestForeignKeyOnDeleteParentTableCheck(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("use test")

	for _, ca := range foreignKeyTestCase1 {
		tk.MustExec("drop table if exists t2;")
		tk.MustExec("drop table if exists t1;")
		for _, sql := range ca.prepareSQLs {
			tk.MustExec(sql)
		}
		if !ca.notNull {
			tk.MustExec("insert into t1 (id, a, b) values (1, 1, 1), (2, 2, 2), (3, 3, 3), (4, 4, 4), (5, 5, null), (6, null, 6), (7, null, null);")
			tk.MustExec("insert into t2 (id, a, b) values (1, 1, 1), (5, 5, null), (6, null, 6), (7, null, null);;")

			tk.MustExec("delete from t1 where id = 2")
			tk.MustExec("delete from t1 where a = 3 or b = 4")
			tk.MustExec("delete from t1 where a = 5 or b = 6 or a is null or b is null;")
			tk.MustGetDBError("delete from t1 where id = 1", plannererrors.ErrRowIsReferenced2)
			tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("1 1 1"))
		} else {
			tk.MustExec("insert into t1 (id, a, b) values (1, 1, 1), (2, 2, 2), (3, 3, 3), (4, 4, 4);")
			tk.MustExec("insert into t2 (id, a, b) values (1, 1, 1);")

			tk.MustExec("delete from t1 where id = 2")
			tk.MustExec("delete from t1 where a = 3 or b = 4")
			tk.MustGetDBError("delete from t1 where id = 1", plannererrors.ErrRowIsReferenced2)
			tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("1 1 1"))
		}
		models := []string{"pessimistic", "optimistic"}
		for _, model := range models {
			// Test in transaction.
			tk.MustExec("delete from t2")
			tk.MustExec("delete from t1")
			tk.MustExec("begin " + model)
			tk.MustExec("insert into t1 (id, a, b) values (1, 1, 1), (2, 2, 2);")
			tk.MustExec("insert into t2 (id, a, b) values (1, 1, 1);")
			tk.MustGetDBError("delete from t1 where id = 1", plannererrors.ErrRowIsReferenced2)
			tk.MustExec("delete from t1 where id = 2")
			tk.MustExec("delete from t2 where id = 1")
			tk.MustExec("delete from t1 where id = 1")
			tk.MustExec("commit")
			tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows())
			tk.MustQuery("select id, a, b from t2 order by id").Check(testkit.Rows())
		}
	}

	// Case-9: test primary key is handle and contain foreign key column.
	tk.MustExec("drop table if exists t2;")
	tk.MustExec("drop table if exists t1;")
	tk.MustExec("create table t1 (id int,a int, primary key(id));")
	tk.MustExec("create table t2 (id int,a int, primary key(a), foreign key fk(a) references t1(id));")
	tk.MustExec("insert into t1 values (1, 1), (2, 2), (3, 3), (4, 4);")
	tk.MustExec("insert into t2 values (1, 1);")
	tk.MustExec("delete from t1 where id = 2;")
	tk.MustExec("delete from t1 where a = 3 or a = 4;")
	tk.MustGetDBError("delete from t1 where id = 1", plannererrors.ErrRowIsReferenced2)
	tk.MustQuery("select id, a from t1 order by id").Check(testkit.Rows("1 1"))
}

func TestForeignKeyOnDeleteCascade(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("use test")
	cases := []struct {
		prepareSQLs []string
	}{
		// Case-1: test unique index only contain foreign key columns.
		{
			prepareSQLs: []string{
				"create table t1 (id int, a int, b int,  unique index(a, b));",
				"create table t2 (b int, name varchar(10), a int, id int, unique index (a,b), foreign key fk(a, b) references t1(a, b) ON DELETE CASCADE);",
			},
		},
		// Case-2: test unique index contain foreign key columns and other columns.
		{
			prepareSQLs: []string{
				"create table t1 (id int key, a int, b int, unique index(a, b, id));",
				"create table t2 (b int, a int, id int key, name varchar(10), unique index (a,b, id), foreign key fk(a, b) references t1(a, b) ON DELETE CASCADE);",
			},
		},
		// Case-3: test non-unique index only contain foreign key columns.
		{
			prepareSQLs: []string{
				"create table t1 (id int key,a int, b int, index(a, b));",
				"create table t2 (b int, a int, name varchar(10), id int key, index (a, b), foreign key fk(a, b) references t1(a, b) ON DELETE CASCADE);",
			},
		},
		// Case-4: test non-unique index contain foreign key columns and other columns.
		{
			prepareSQLs: []string{
				"create table t1 (id int key,a int, b int,  index(a, b, id));",
				"create table t2 (name varchar(10), b int, a int, id int key, index (a, b, id), foreign key fk(a, b) references t1(a, b) ON DELETE CASCADE);",
			},
		},
	}

	for idx, ca := range cases {
		tk.MustExec("drop table if exists t1, t2;")
		for _, sql := range ca.prepareSQLs {
			tk.MustExec(sql)
		}
		tk.MustExec("insert into t1 values (1, 1, 1),(2, 2, 2), (3, 3, 3), (4, 4, 4), (5, 5, null), (6, null, 6), (7, null, null);")
		tk.MustExec("insert into t2 (id, a, b, name) values (1, 1, 1, 'a'),(2, 2, 2, 'b'), (3, 3, 3, 'c'), (4, 4, 4, 'd'), (5, 5, null, 'e'), (6, null, 6, 'f'), (7, null, null, 'g');")
		tk.MustExec("delete from t1 where id = 1")
		tk.MustExec("delete from t1 where id = 2 or a = 2")
		tk.MustExec("delete from t1 where a in (2,3,4) or b in (5,6,7) or id=7")
		tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("5 5 <nil>"))
		tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("5 5 <nil> e", "6 <nil> 6 f", "7 <nil> <nil> g"))

		// Test in transaction.
		tk.MustExec("delete from t2")
		tk.MustExec("delete from t1")
		tk.MustExec("begin")
		tk.MustExec("insert into t1 values (1, 1, 1),(2, 2, 2), (3, 3, 3), (4, 4, 4), (5, 5, null), (6, null, 6), (7, null, null);")
		tk.MustExec("insert into t2 (id, a, b, name) values (1, 1, 1, 'a'),(2, 2, 2, 'b'), (3, 3, 3, 'c'), (4, 4, 4, 'd'), (5, 5, null, 'e'), (6, null, 6, 'f'), (7, null, null, 'g');")
		tk.MustExec("delete from t1 where id = 1 or a = 2")
		tk.MustExec("delete from t1 where a in (2,3,4) or b in (5,6,7)")
		tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("5 5 <nil> e", "6 <nil> 6 f", "7 <nil> <nil> g"))
		tk.MustExec("rollback")
		tk.MustQuery("select * from t1").Check(testkit.Rows())
		tk.MustQuery("select * from t2").Check(testkit.Rows())

		tk.MustExec("insert into t1 values (1, 1, 1),(2, 2, 2);")
		tk.MustExec("begin")
		tk.MustExec("insert into t2 (id, a, b, name) values (1, 1, 1, 'a'),(2, 2, 2, 'b')")
		tk.MustExec("delete from t1 where id = 1")
		tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("2 2 2"))
		tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("2 2 2 b"))
		err := tk.ExecToErr("insert into t2 (id, a, b, name) values (1, 1, 1, 'a')")
		require.Error(t, err)
		require.True(t, plannererrors.ErrNoReferencedRow2.Equal(err), err.Error())
		tk.MustExec("insert into t1 values (1, 1, 1);")
		tk.MustExec("insert into t2 (id, a, b, name) values (1, 1, 1, 'c')")
		tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("1 1 1", "2 2 2"))
		tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 1 1 c", "2 2 2 b"))
		tk.MustExec("delete from t1")
		tk.MustExec("commit")
		tk.MustQuery("select * from t1").Check(testkit.Rows())
		tk.MustQuery("select * from t2").Check(testkit.Rows())

		// only test in non-unique index
		if idx >= 2 {
			tk.MustExec("insert into t1 values (1, 1, 1),(2, 1, 1);")
			tk.MustExec("begin")
			tk.MustExec("delete from t1 where id = 1")
			tk.MustExec("insert into t2 (id, a, b, name) values (1, 1, 1, 'a')")
			tk.MustExec("delete from t1 where id = 2")
			tk.MustQuery("select * from t1").Check(testkit.Rows())
			tk.MustQuery("select * from t2").Check(testkit.Rows())
			err := tk.ExecToErr("insert into t2 (id, a, b, name) values (1, 1, 1, 'a')")
			require.Error(t, err)
			require.True(t, plannererrors.ErrNoReferencedRow2.Equal(err), err.Error())
			tk.MustExec("insert into t1 values (3, 1, 1);")
			tk.MustExec("insert into t2 (id, a, b, name) values (3, 1, 1, 'e')")
			tk.MustExec("commit")
			tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("3 1 1"))
			tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("3 1 1 e"))

			tk.MustExec("delete from t2")
			tk.MustExec("delete from t1")
			tk.MustExec("begin")
			tk.MustExec("insert into t1 values (1, 1, 1),(2, 1, 1);")
			tk.MustExec("insert into t2 (id, a, b, name) values (1, 1, 1, 'a'), (2, 1, 1, 'b')")
			tk.MustExec("delete from t1 where id = 1")
			tk.MustExec("commit")
			tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("2 1 1"))
			tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows())
		}
	}

	cases = []struct {
		prepareSQLs []string
	}{
		// Case-5: test primary key only contain foreign key columns, and disable tidb_enable_clustered_index.
		{
			prepareSQLs: []string{
				"set @@tidb_enable_clustered_index=0;",
				"create table t1 (id int, a int, b int,  primary key (a, b));",
				"create table t2 (b int, name varchar(10),  a int, id int, primary key (a, b), foreign key fk(a, b) references t1(a, b) ON DELETE CASCADE);",
			},
		},
		// Case-6: test primary key only contain foreign key columns, and enable tidb_enable_clustered_index.
		{
			prepareSQLs: []string{
				"set @@tidb_enable_clustered_index=1;",
				"create table t1 (id int, a int, b int,  primary key (a, b));",
				"create table t2 (name varchar(10), b int,  a int, id int, primary key (a, b), foreign key fk(a, b) references t1(a, b) ON DELETE CASCADE);",
			},
		},
		// Case-7: test primary key contain foreign key columns and other column, and disable tidb_enable_clustered_index.
		{
			prepareSQLs: []string{
				"set @@tidb_enable_clustered_index=0;",
				"create table t1 (id int, a int, b int,  primary key (a, b, id));",
				"create table t2 (b int,  a int, name varchar(10), id int, primary key (a, b, id), foreign key fk(a, b) references t1(a, b) ON DELETE CASCADE);",
			},
		},
		// Case-8: test primary key contain foreign key columns and other column, and enable tidb_enable_clustered_index.
		{
			prepareSQLs: []string{
				"set @@tidb_enable_clustered_index=1;",
				"create table t1 (id int, a int, b int,  primary key (a, b, id));",
				"create table t2 (b int, name varchar(10),  a int, id int, primary key (a, b, id), foreign key fk(a, b) references t1(a, b) ON DELETE CASCADE);",
			},
		},
		// Case-9: test primary key is handle and contain foreign key column.
		{
			prepareSQLs: []string{
				"set @@tidb_enable_clustered_index=0;",
				"create table t1 (id int, a int, b int,  primary key (id));",
				"create table t2 (b int,  a int, id int, name varchar(10), primary key (a), foreign key fk(a) references t1(id) ON DELETE CASCADE);",
			},
		},
	}
	for _, ca := range cases {
		tk.MustExec("drop table if exists t1, t2;")
		for _, sql := range ca.prepareSQLs {
			tk.MustExec(sql)
		}
		tk.MustExec("insert into t1 values (1, 1, 1),(2, 2, 2), (3, 3, 3), (4, 4, 4);")
		tk.MustExec("insert into t2 (id, a, b, name) values (1, 1, 1, 'a'),(2, 2, 2, 'b'), (3, 3, 3, 'c'), (4, 4, 4, 'd');")
		tk.MustExec("delete from t1 where id = 1 or a = 2")
		tk.MustQuery("select id, a, b from t2 order by id").Check(testkit.Rows("3 3 3", "4 4 4"))
		tk.MustExec("delete from t1 where a in (2,3) or b < 5")
		tk.MustQuery("select * from t1").Check(testkit.Rows())
		tk.MustQuery("select * from t2").Check(testkit.Rows())

		// test in transaction.
		tk.MustExec("begin")
		tk.MustExec("insert into t1 values (1, 1, 1),(2, 2, 2), (3, 3, 3), (4, 4, 4);")
		tk.MustExec("insert into t2 (id, a, b, name) values (1, 1, 1, 'a'),(2, 2, 2, 'b'), (3, 3, 3, 'c'), (4, 4, 4, 'd');")
		tk.MustExec("delete from t1 where id = 1 or a = 2")
		tk.MustExec("delete from t1 where a in (2,3,4) or b in (5,6,7)")
		tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows())
		tk.MustExec("rollback")
		tk.MustQuery("select * from t1").Check(testkit.Rows())
		tk.MustQuery("select * from t2").Check(testkit.Rows())

		tk.MustExec("insert into t1 values (1, 1, 1),(2, 2, 2);")
		tk.MustExec("begin")
		tk.MustExec("insert into t2 (id, a, b, name) values (1, 1, 1, 'a'),(2, 2, 2, 'b')")
		tk.MustExec("delete from t1 where id = 1")
		tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("2 2 2"))
		tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("2 2 2 b"))
		err := tk.ExecToErr("insert into t2 (id, a, b, name) values (1, 1, 1, 'a')")
		require.Error(t, err)
		require.True(t, plannererrors.ErrNoReferencedRow2.Equal(err), err.Error())
		tk.MustExec("insert into t1 values (1, 1, 1);")
		tk.MustExec("insert into t2 (id, a, b, name) values (1, 1, 1, 'c')")
		tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("1 1 1", "2 2 2"))
		tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 1 1 c", "2 2 2 b"))
		tk.MustExec("delete from t1")
		tk.MustExec("commit")
		tk.MustQuery("select * from t1").Check(testkit.Rows())
		tk.MustQuery("select * from t2").Check(testkit.Rows())
	}

	tk.MustExec("drop table if exists t2;")
	tk.MustExec("drop table if exists t1;")
	tk.MustExec("create table t1 (id int key);")
	tk.MustExec("create table t2 (id int key, pid int, index safe_pid(pid) where pid is not null, foreign key fk_pid(pid) references t1(id) on delete cascade);")
	tk.MustExec("insert into t1 values (1),(2);")
	tk.MustExec("insert into t2 values (1, 1),(2, 2),(3, null);")
	tk.MustExec("delete from t1 where id = 1;")
	tk.MustQuery("select id, pid from t2 order by id").Check(testkit.Rows("2 2", "3 <nil>"))
}

func TestForeignKeyOnDeleteCascade2(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("use test")

	// Test cascade delete in self table.
	tk.MustExec("create table t1 (id int key, name varchar(10), leader int,  index(leader), foreign key (leader) references t1(id) ON DELETE CASCADE);")
	tk.MustExec("insert into t1 values (1, 'boss', null), (10, 'l1_a', 1), (11, 'l1_b', 1), (12, 'l1_c', 1)")
	tk.MustExec("insert into t1 values (100, 'l2_a1', 10), (101, 'l2_a2', 10), (102, 'l2_a3', 10)")
	tk.MustExec("insert into t1 values (110, 'l2_b1', 11), (111, 'l2_b2', 11), (112, 'l2_b3', 11)")
	tk.MustExec("insert into t1 values (120, 'l2_c1', 12), (121, 'l2_c2', 12), (122, 'l2_c3', 12)")
	tk.MustExec("insert into t1 values (1000,'l3_a1', 100)")
	tk.MustExec("delete from t1 where id=11")
	tk.MustQuery("select id from t1 order by id").Check(testkit.Rows("1", "10", "12", "100", "101", "102", "120", "121", "122", "1000"))
	tk.MustExec("delete from t1 where id=1")
	// The affect rows doesn't contain the cascade deleted rows, the behavior is compatible with MySQL.
	require.Equal(t, uint64(1), tk.Session().GetSessionVars().StmtCtx.AffectedRows())
	tk.MustQuery("select id from t1 order by id").Check(testkit.Rows())

	// Test explain analyze with foreign key cascade.
	tk.MustExec("insert into t1 values (1, 'boss', null), (10, 'l1_a', 1), (11, 'l1_b', 1), (12, 'l1_c', 1)")
	tk.MustExec("explain analyze delete from t1 where id=1")
	tk.MustQuery("select * from t1").Check(testkit.Rows())

	// Test string type foreign key.
	tk.MustExec("drop table t1")
	tk.MustExec("create table t1 (id varchar(10) key, name varchar(10), leader varchar(10),  index(leader), foreign key (leader) references t1(id) ON DELETE CASCADE);")
	tk.MustExec("insert into t1 values (1, 'boss', null)")
	tk.MustExec("insert into t1 values (10, 'l1_a', 1), (11, 'l1_b', 1), (12, 'l1_c', 1)")
	tk.MustExec("insert into t1 values (100, 'l2_a1', 10), (101, 'l2_a2', 10), (102, 'l2_a3', 10)")
	tk.MustExec("insert into t1 values (110, 'l2_b1', 11), (111, 'l2_b2', 11), (112, 'l2_b3', 11)")
	tk.MustExec("insert into t1 values (120, 'l2_c1', 12), (121, 'l2_c2', 12), (122, 'l2_c3', 12)")
	tk.MustExec("insert into t1 values (1000,'l3_a1', 100)")
	tk.MustExec("delete from t1 where id=11")
	tk.MustQuery("select id from t1 order by id").Check(testkit.Rows("1", "10", "100", "1000", "101", "102", "12", "120", "121", "122"))
	tk.MustExec("delete from t1 where id=1")
	require.Equal(t, uint64(1), tk.Session().GetSessionVars().StmtCtx.AffectedRows())
	tk.MustQuery("select id from t1 order by id").Check(testkit.Rows())

	// Test cascade delete depth.
	tk.MustExec("drop table t1")
	tk.MustExec("create table t1(id int primary key, pid int, index(pid), foreign key(pid) references t1(id) on delete cascade);")
	tk.MustExec("insert into t1 values(0,0),(1,0),(2,1),(3,2),(4,3),(5,4),(6,5),(7,6),(8,7),(9,8),(10,9),(11,10),(12,11),(13,12),(14,13),(15,14);")
	tk.MustGetDBError("delete from t1 where id=0;", exeerrors.ErrForeignKeyCascadeDepthExceeded)
	tk.MustExec("delete from t1 where id=15;")
	tk.MustExec("delete from t1 where id=0;")
	tk.MustQuery("select * from t1").Check(testkit.Rows())
	tk.MustExec("insert into t1 values(0,0)")
	tk.MustExec("delete from t1 where id=0;")
	tk.MustQuery("select * from t1").Check(testkit.Rows())

	// Test for cascade delete failed.
	tk.MustExec("drop table t1")
	tk.MustExec("create table t1 (id int key)")
	tk.MustExec("create table t2 (id int key, foreign key (id) references t1 (id) on delete cascade)")
	tk.MustExec("create table t3 (id int key, foreign key (id) references t2(id))")
	tk.MustExec("insert into t1 values (1)")
	tk.MustExec("insert into t2 values (1)")
	tk.MustExec("insert into t3 values (1)")
	// test in autocommit transaction
	tk.MustGetDBError("delete from t1 where id = 1", plannererrors.ErrRowIsReferenced2)
	require.Equal(t, 0, len(tk.Session().GetSessionVars().TxnCtx.Savepoints))
	tk.MustQuery("select * from t1").Check(testkit.Rows("1"))
	tk.MustQuery("select * from t2").Check(testkit.Rows("1"))
	tk.MustQuery("select * from t3").Check(testkit.Rows("1"))
	// Test in transaction and commit transaction.
	tk.MustExec("begin")
	tk.MustExec("insert into t1 values (2),(3),(4)")
	tk.MustExec("insert into t2 values (2),(3)")
	tk.MustExec("insert into t3 values (3)")
	tk.MustGetDBError("delete from t1 where id = 1", plannererrors.ErrRowIsReferenced2)
	require.Equal(t, 0, len(tk.Session().GetSessionVars().TxnCtx.Savepoints))
	tk.MustExec("delete from t1 where id = 2")
	require.Equal(t, 0, len(tk.Session().GetSessionVars().TxnCtx.Savepoints))
	tk.MustQuery("select * from t1").Check(testkit.Rows("1", "3", "4"))
	tk.MustQuery("select * from t2").Check(testkit.Rows("1", "3"))
	tk.MustQuery("select * from t3").Check(testkit.Rows("1", "3"))
	tk.MustExec("commit")
	tk.MustQuery("select * from t1").Check(testkit.Rows("1", "3", "4"))
	tk.MustQuery("select * from t2").Check(testkit.Rows("1", "3"))
	tk.MustQuery("select * from t3").Check(testkit.Rows("1", "3"))
	// Test in transaction and rollback transaction.
	tk.MustExec("begin")
	tk.MustExec("insert into t1 values (5), (6)")
	tk.MustExec("insert into t2 values (4), (5), (6)")
	tk.MustExec("insert into t3 values (5)")
	tk.MustGetDBError("delete from t1 where id = 1", plannererrors.ErrRowIsReferenced2)
	require.Equal(t, 0, len(tk.Session().GetSessionVars().TxnCtx.Savepoints))
	tk.MustExec("delete from t1 where id = 4")
	require.Equal(t, 0, len(tk.Session().GetSessionVars().TxnCtx.Savepoints))
	tk.MustQuery("select * from t1").Check(testkit.Rows("1", "3", "5", "6"))
	tk.MustQuery("select * from t2").Check(testkit.Rows("1", "3", "5", "6"))
	tk.MustQuery("select * from t3").Check(testkit.Rows("1", "3", "5"))
	tk.MustExec("rollback")
	tk.MustQuery("select * from t1").Check(testkit.Rows("1", "3", "4"))
	tk.MustQuery("select * from t2").Check(testkit.Rows("1", "3"))
	tk.MustQuery("select * from t3").Check(testkit.Rows("1", "3"))
	tk.MustExec("delete from t3 where id = 1")
	tk.MustExec("delete from t1 where id = 1")
	tk.MustQuery("select * from t1").Check(testkit.Rows("3", "4"))
	tk.MustQuery("select * from t2").Check(testkit.Rows("3"))
	tk.MustQuery("select * from t3").Check(testkit.Rows("3"))
	// Test in autocommit=0 transaction
	tk.MustExec("set autocommit=0")
	tk.MustExec("insert into t1 values (1), (2)")
	tk.MustExec("insert into t2 values (1), (2)")
	tk.MustExec("insert into t3 values (1)")
	tk.MustGetDBError("delete from t1 where id = 1", plannererrors.ErrRowIsReferenced2)
	require.Equal(t, 0, len(tk.Session().GetSessionVars().TxnCtx.Savepoints))
	tk.MustExec("delete from t1 where id = 2")
	require.Equal(t, 0, len(tk.Session().GetSessionVars().TxnCtx.Savepoints))
	tk.MustQuery("select * from t1").Check(testkit.Rows("1", "3", "4"))
	tk.MustQuery("select * from t2").Check(testkit.Rows("1", "3"))
	tk.MustQuery("select * from t3").Check(testkit.Rows("1", "3"))
	tk.MustExec("set autocommit=1")
	tk.MustQuery("select * from t1").Check(testkit.Rows("1", "3", "4"))
	tk.MustQuery("select * from t2").Check(testkit.Rows("1", "3"))
	tk.MustQuery("select * from t3").Check(testkit.Rows("1", "3"))

	// Test StmtCommit after fk cascade executor execute finish.
	tk.MustExec("drop table if exists t1,t2,t3")
	tk.MustExec("create table t0(id int primary key);")
	tk.MustExec("create table t1(id int primary key, pid int, index(pid), a int, foreign key(pid) references t1(id) on delete cascade, foreign key(a) references t0(id) on delete cascade);")
	tk.MustExec("insert into t0 values (0)")
	tk.MustExec("insert into t1 values (0, 0, 0)")
	tk.MustExec("insert into t1 (id, pid) values(1,0),(2,1),(3,2),(4,3),(5,4),(6,5),(7,6),(8,7),(9,8),(10,9),(11,10),(12,11),(13,12),(14,13);")
	tk.MustGetDBError("delete from t0 where id=0;", exeerrors.ErrForeignKeyCascadeDepthExceeded)
	require.Equal(t, 0, len(tk.Session().GetSessionVars().TxnCtx.Savepoints))
	tk.MustExec("delete from t1 where id=14;")
	tk.MustExec("delete from t0 where id=0;")
	require.Equal(t, 0, len(tk.Session().GetSessionVars().TxnCtx.Savepoints))
	tk.MustQuery("select * from t0").Check(testkit.Rows())
	tk.MustQuery("select * from t1").Check(testkit.Rows())

	// Test multi-foreign key cascade in one table.
	tk.MustExec("drop table if exists t1,t2,t3")
	tk.MustExec("create table t1 (id int key)")
	tk.MustExec("create table t2 (id int key)")
	tk.MustExec("create table t3 (id1 int, id2 int, constraint fk_id1 foreign key (id1) references t1 (id) on delete cascade, " +
		"constraint fk_id2 foreign key (id2) references t2 (id) on delete cascade)")
	tk.MustExec("insert into t1 values (1), (2), (3)")
	tk.MustExec("insert into t2 values (1), (2), (3)")
	tk.MustExec("insert into t3 values (1,1), (1, 2), (1, 3), (2, 1), (2, 2)")
	tk.MustExec("delete from t1 where id=1")
	tk.MustQuery("select * from t1").Check(testkit.Rows("2", "3"))
	tk.MustQuery("select * from t2").Check(testkit.Rows("1", "2", "3"))
	tk.MustQuery("select * from t3 order by id1").Check(testkit.Rows("2 1", "2 2"))
	tk.MustExec("create table t4 (id3 int key, constraint fk_id3 foreign key (id3) references t3 (id2))")
	tk.MustExec("insert into t4 values (2)")
	tk.MustGetDBError("delete from t1 where id = 2", plannererrors.ErrRowIsReferenced2)
	tk.MustGetDBError("delete from t2 where id = 2", plannererrors.ErrRowIsReferenced2)
	tk.MustExec("delete from t2 where id=1")
	tk.MustQuery("select * from t1").Check(testkit.Rows("2", "3"))
	tk.MustQuery("select * from t2").Check(testkit.Rows("2", "3"))
	tk.MustQuery("select * from t3 order by id1").Check(testkit.Rows("2 2"))

	// Test multi-foreign key cascade in one table.
	tk.MustExec("drop table if exists t1,t2,t3, t4")
	tk.MustExec(`create table t1 (c0 int, index(c0))`)
	cnt := 20
	for i := 1; i < cnt; i++ {
		tk.MustExec(fmt.Sprintf("alter table t1 add column c%v int", i))
		tk.MustExec(fmt.Sprintf("alter table t1 add index idx_%v (c%v) ", i, i))
		tk.MustExec(fmt.Sprintf("alter table t1 add foreign key (c%v) references t1 (c%v) on delete cascade", i, i-1))
	}
	for i := range cnt {
		vals := strings.Repeat(strconv.Itoa(i)+",", 20)
		tk.MustExec(fmt.Sprintf("insert into t1 values (%v)", vals[:len(vals)-1]))
	}
	tk.MustExec("delete from t1 where c0 in (0, 1, 2, 3, 4)")
	tk.MustQuery("select count(*) from t1").Check(testkit.Rows("15"))

	// Test foreign key cascade execution meet lock and do retry.
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk2.MustExec("set @@foreign_key_checks=1")
	tk2.MustExec("use test")
	tk.MustExec("drop table if exists t1")
	tk.MustExec("create table t1 (id int key, name varchar(10), pid int, index(pid), constraint fk foreign key (pid) references t1 (id) on delete cascade)")
	tk.MustExec("insert into t1 values (1, 'boss', null), (2, 'a', 1), (3, 'b', 1), (4, 'c', '2')")
	tk.MustExec("begin pessimistic")
	tk.MustExec("insert into t1 values (5, 'd', 3)")
	tk2.MustExec("begin pessimistic")
	tk2.MustExec("insert into t1 values (6, 'e', 4)")
	tk2.MustExec("delete from t1 where id=2")
	tk2.MustExec("commit")
	tk.MustExec("delete from t1 where id = 1")
	tk.MustExec("commit")
	tk.MustQuery("select * from t1").Check(testkit.Rows())

	// Test handle many foreign key value in one cascade.
	tk.MustExec("drop table if exists t1, t2")
	tk.MustExec("create table t1 (id int auto_increment key, b int);")
	tk.MustExec("create table t2 (id int, b int, foreign key fk(id) references t1(id) on delete cascade)")
	tk.MustExec("insert into t1 (b) values (1),(1),(1),(1),(1),(1),(1),(1);")
	for range 12 {
		tk.MustExec("insert into t1 (b) select b from t1")
	}
	tk.MustQuery("select count(*) from t1").Check(testkit.Rows("32768"))
	tk.MustExec("insert into t2 select * from t1")
	tk.MustExec("delete from t1")
	tk.MustQuery("select count(*) from t1").Check(testkit.Rows("0"))
	tk.MustQuery("select count(*) from t2").Check(testkit.Rows("0"))
}

func TestForeignKeyGenerateCascadeAST(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	fkValues := [][]types.Datum{
		{types.NewDatum(1), types.NewDatum("a")},
		{types.NewDatum(2), types.NewDatum("b")},
	}
	cols := []*model.ColumnInfo{
		{ID: 1, Name: ast.NewCIStr("a"), FieldType: *types.NewFieldType(mysql.TypeLonglong)},
		{ID: 2, Name: ast.NewCIStr("name"), FieldType: *types.NewFieldType(mysql.TypeVarchar)},
	}
	restoreFn := func(stmt ast.StmtNode) string {
		var sb strings.Builder
		fctx := format.NewRestoreCtx(format.DefaultRestoreFlags, &sb)
		err := stmt.Restore(fctx)
		require.NoError(t, err)
		return sb.String()
	}
	checkStmtFn := func(stmt ast.StmtNode, sql string) {
		exec := tk.Session().GetRestrictedSQLExecutor()
		expectedStmt, err := exec.ParseWithParams(context.Background(), sql)
		require.NoError(t, err)
		require.Equal(t, restoreFn(expectedStmt), restoreFn(stmt))
	}
	var stmt ast.StmtNode
	stmt = executor.GenCascadeDeleteAST(ast.NewCIStr("test"), ast.NewCIStr("t2"), ast.NewCIStr(""), cols, fkValues)
	checkStmtFn(stmt, "delete from test.t2 where (a,name) in ((1,'a'), (2,'b'))")
	stmt = executor.GenCascadeDeleteAST(ast.NewCIStr("test"), ast.NewCIStr("t2"), ast.NewCIStr("idx"), cols, fkValues)
	checkStmtFn(stmt, "delete from test.t2 use index(idx) where (a,name) in ((1,'a'), (2,'b'))")
	stmt = executor.GenCascadeSetNullAST(ast.NewCIStr("test"), ast.NewCIStr("t2"), ast.NewCIStr(""), cols, fkValues)
	checkStmtFn(stmt, "update test.t2 set a = null, name = null where (a,name) in ((1,'a'), (2,'b'))")
	stmt = executor.GenCascadeSetNullAST(ast.NewCIStr("test"), ast.NewCIStr("t2"), ast.NewCIStr("idx"), cols, fkValues)
	checkStmtFn(stmt, "update test.t2 use index(idx) set a = null, name = null where (a,name) in ((1,'a'), (2,'b'))")
	newValue1 := []types.Datum{types.NewDatum(10), types.NewDatum("aa")}
	couple := &executor.UpdatedValuesCouple{
		NewValues:     newValue1,
		OldValuesList: fkValues,
	}
	stmt = executor.GenCascadeUpdateAST(ast.NewCIStr("test"), ast.NewCIStr("t2"), ast.NewCIStr(""), cols, couple)
	checkStmtFn(stmt, "update test.t2 set a = 10, name = 'aa' where (a,name) in ((1,'a'), (2,'b'))")
	stmt = executor.GenCascadeUpdateAST(ast.NewCIStr("test"), ast.NewCIStr("t2"), ast.NewCIStr("idx"), cols, couple)
	checkStmtFn(stmt, "update test.t2 use index(idx) set a = 10, name = 'aa' where (a,name) in ((1,'a'), (2,'b'))")
	// Test for 1 fk column.
	fkValues = [][]types.Datum{{types.NewDatum(1)}, {types.NewDatum(2)}}
	cols = []*model.ColumnInfo{{ID: 1, Name: ast.NewCIStr("a"), FieldType: *types.NewFieldType(mysql.TypeLonglong)}}
	stmt = executor.GenCascadeDeleteAST(ast.NewCIStr("test"), ast.NewCIStr("t2"), ast.NewCIStr(""), cols, fkValues)
	checkStmtFn(stmt, "delete from test.t2 where a in (1,2)")
	stmt = executor.GenCascadeDeleteAST(ast.NewCIStr("test"), ast.NewCIStr("t2"), ast.NewCIStr("idx"), cols, fkValues)
	checkStmtFn(stmt, "delete from test.t2 use index(idx) where a in (1,2)")
}

func TestForeignKeyOnDeleteSetNull(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("use test")

	cases := []struct {
		prepareSQLs []string
	}{
		// Case-1: test unique index only contain foreign key columns.
		{
			prepareSQLs: []string{
				"create table t1 (id int, a int, b int,  unique index(a, b));",
				"create table t2 (b int, name varchar(10), a int, id int, unique index (a,b), foreign key fk(a, b) references t1(a, b) ON DELETE SET NULL);",
			},
		},
		// Case-2: test unique index contain foreign key columns and other columns.
		{
			prepareSQLs: []string{
				"create table t1 (id int key, a int, b int, unique index(a, b, id));",
				"create table t2 (b int, a int, id int key, name varchar(10), unique index (a,b, id), foreign key fk(a, b) references t1(a, b) ON DELETE SET NULL);",
			},
		},
		// Case-3: test non-unique index only contain foreign key columns.
		{
			prepareSQLs: []string{
				"create table t1 (id int key,a int, b int, index(a, b));",
				"create table t2 (b int, a int, name varchar(10), id int key, index (a, b), foreign key fk(a, b) references t1(a, b) ON DELETE SET NULL);",
			},
		},
		// Case-4: test non-unique index contain foreign key columns and other columns.
		{
			prepareSQLs: []string{
				"create table t1 (id int key,a int, b int,  index(a, b, id));",
				"create table t2 (name varchar(10), b int, a int, id int key, index (a, b, id), foreign key fk(a, b) references t1(a, b) ON DELETE SET NULL);",
			},
		},
	}

	for idx, ca := range cases {
		tk.MustExec("drop table if exists t2;")
		tk.MustExec("drop table if exists t1;")
		for _, sql := range ca.prepareSQLs {
			tk.MustExec(sql)
		}
		tk.MustExec("insert into t1 values (1, 1, 1),(2, 2, 2), (3, 3, 3), (4, 4, 4), (5, 5, null), (6, null, 6), (7, null, null);")
		tk.MustExec("insert into t2 (id, a, b, name) values (1, 1, 1, 'a'),(2, 2, 2, 'b'), (3, 3, 3, 'c'), (4, 4, 4, 'd'), (5, 5, null, 'e'), (6, null, 6, 'f'), (7, null, null, 'g');")
		tk.MustExec("delete from t1 where id = 1 or a = 2")
		tk.MustExec("delete from t1 where a in (2,3,4) or b in (5,6,7)")
		tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 <nil> <nil> a", "2 <nil> <nil> b", "3 <nil> <nil> c", "4 <nil> <nil> d", "5 5 <nil> e", "6 <nil> 6 f", "7 <nil> <nil> g"))

		// Test in transaction.
		tk.MustExec("delete from t2")
		tk.MustExec("delete from t1")
		tk.MustExec("begin")
		tk.MustExec("insert into t1 values (1, 1, 1),(2, 2, 2), (3, 3, 3), (4, 4, 4), (5, 5, null), (6, null, 6), (7, null, null);")
		tk.MustExec("insert into t2 (id, a, b, name) values (1, 1, 1, 'a'),(2, 2, 2, 'b'), (3, 3, 3, 'c'), (4, 4, 4, 'd'), (5, 5, null, 'e'), (6, null, 6, 'f'), (7, null, null, 'g');")
		tk.MustExec("delete from t1 where id = 1 or a = 2")
		tk.MustExec("delete from t1 where a in (2,3,4) or b in (5,6,7)")
		tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 <nil> <nil> a", "2 <nil> <nil> b", "3 <nil> <nil> c", "4 <nil> <nil> d", "5 5 <nil> e", "6 <nil> 6 f", "7 <nil> <nil> g"))
		tk.MustExec("rollback")
		tk.MustQuery("select * from t1").Check(testkit.Rows())
		tk.MustQuery("select * from t2").Check(testkit.Rows())

		tk.MustExec("insert into t1 values (1, 1, 1),(2, 2, 2);")
		tk.MustExec("begin")
		tk.MustExec("insert into t2 (id, a, b, name) values (1, 1, 1, 'a'),(2, 2, 2, 'b')")
		tk.MustExec("delete from t1 where id = 1")
		tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("2 2 2"))
		tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 <nil> <nil> a", "2 2 2 b"))
		err := tk.ExecToErr("insert into t2 (id, a, b, name) values (11, 1, 1, 'c')")
		require.Error(t, err)
		require.True(t, plannererrors.ErrNoReferencedRow2.Equal(err), err.Error())
		tk.MustExec("insert into t1 values (1, 1, 1);")
		tk.MustExec("insert into t2 (id, a, b, name) values (11, 1, 1, 'c')")
		tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("1 1 1", "2 2 2"))
		tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 <nil> <nil> a", "2 2 2 b", "11 1 1 c"))
		tk.MustExec("delete from t1")
		tk.MustExec("commit")
		tk.MustQuery("select * from t1").Check(testkit.Rows())
		tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 <nil> <nil> a", "2 <nil> <nil> b", "11 <nil> <nil> c"))

		// only test in non-unique index
		if idx >= 2 {
			tk.MustExec("delete from t2")
			tk.MustExec("insert into t1 values (1, 1, 1),(2, 1, 1);")
			tk.MustExec("begin")
			tk.MustExec("delete from t1 where id = 1")
			tk.MustExec("insert into t2 (id, a, b, name) values (1, 1, 1, 'a')")
			tk.MustExec("delete from t1 where id = 2")
			tk.MustQuery("select * from t1").Check(testkit.Rows())
			tk.MustQuery("select id, a, b, name from t2").Check(testkit.Rows("1 <nil> <nil> a"))
			err := tk.ExecToErr("insert into t2 (id, a, b, name) values (2, 1, 1, 'b')")
			require.Error(t, err)
			require.True(t, plannererrors.ErrNoReferencedRow2.Equal(err), err.Error())
			tk.MustExec("insert into t1 values (3, 1, 1);")
			tk.MustExec("insert into t2 (id, a, b, name) values (3, 1, 1, 'e')")
			tk.MustExec("commit")
			tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("3 1 1"))
			tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 <nil> <nil> a", "3 1 1 e"))

			tk.MustExec("delete from t2")
			tk.MustExec("delete from t1")
			tk.MustExec("begin")
			tk.MustExec("insert into t1 values (1, 1, 1),(2, 1, 1);")
			tk.MustExec("insert into t2 (id, a, b, name) values (1, 1, 1, 'a'), (2, 1, 1, 'b')")
			tk.MustExec("delete from t1 where id = 1")
			tk.MustExec("commit")
			tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("2 1 1"))
			tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 <nil> <nil> a", "2 <nil> <nil> b"))
		}
	}

	tk.MustExec("drop table if exists t2;")
	tk.MustExec("drop table if exists t1;")
	tk.MustExec("create table t1 (id int key);")
	tk.MustExec("create table t2 (id int key, pid int, marker int, index unsafe_pid(pid) where marker is not null, foreign key fk_pid(pid) references t1(id) on delete set null);")
	tk.MustExec("insert into t1 values (1),(2);")
	tk.MustExec("insert into t2 values (1, 1, null),(2, 2, 1),(3, null, null);")
	tk.MustExec("delete from t1 where id = 1;")
	tk.MustQuery("select id, pid, marker from t2 order by id").Check(testkit.Rows("1 <nil> <nil>", "2 2 1", "3 <nil> <nil>"))
}

func TestForeignKeyOnDeleteSetNull2(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("use test")

	// Test cascade delete in self table.
	tk.MustExec("create table t1 (id int key, name varchar(10), leader int,  index(leader), foreign key (leader) references t1(id) ON DELETE SET NULL);")
	tk.MustExec("insert into t1 values (1, 'boss', null), (10, 'l1_a', 1), (11, 'l1_b', 1), (12, 'l1_c', 1)")
	tk.MustExec("insert into t1 values (100, 'l2_a1', 10), (101, 'l2_a2', 10), (102, 'l2_a3', 10)")
	tk.MustExec("insert into t1 values (110, 'l2_b1', 11), (111, 'l2_b2', 11), (112, 'l2_b3', 11)")
	tk.MustExec("insert into t1 values (120, 'l2_c1', 12), (121, 'l2_c2', 12), (122, 'l2_c3', 12)")
	tk.MustExec("insert into t1 values (1000,'l3_a1', 100)")
	tk.MustExec("delete from t1 where id=11")
	tk.MustQuery("select id, name, leader from t1 order by id").Check(testkit.Rows("1 boss <nil>", "10 l1_a 1", "12 l1_c 1", "100 l2_a1 10", "101 l2_a2 10", "102 l2_a3 10", "110 l2_b1 <nil>", "111 l2_b2 <nil>", "112 l2_b3 <nil>", "120 l2_c1 12", "121 l2_c2 12", "122 l2_c3 12", "1000 l3_a1 100"))
	tk.MustExec("delete from t1 where id=1")
	// The affect rows doesn't contain the cascade deleted rows, the behavior is compatible with MySQL.
	require.Equal(t, uint64(1), tk.Session().GetSessionVars().StmtCtx.AffectedRows())
	tk.MustQuery("select id, name, leader from t1 order by id").Check(testkit.Rows("10 l1_a <nil>", "12 l1_c <nil>", "100 l2_a1 10", "101 l2_a2 10", "102 l2_a3 10", "110 l2_b1 <nil>", "111 l2_b2 <nil>", "112 l2_b3 <nil>", "120 l2_c1 12", "121 l2_c2 12", "122 l2_c3 12", "1000 l3_a1 100"))

	// Test explain analyze with foreign key cascade.
	tk.MustExec("delete from t1")
	tk.MustExec("insert into t1 values (1, 'boss', null), (10, 'l1_a', 1), (11, 'l1_b', 1), (12, 'l1_c', 1)")
	tk.MustExec("explain analyze delete from t1 where id=1")
	tk.MustQuery("select id, name, leader from t1 order by id").Check(testkit.Rows("10 l1_a <nil>", "11 l1_b <nil>", "12 l1_c <nil>"))

	// Test explain analyze issue #https://github.com/pingcap/tidb/issues/63276
	tk.MustExec("delete from t1")
	tk.MustExec("insert into t1 values (1, 'boss', null), (10, 'l1_a', 1)")
	tk.MustExec("explain analyze delete from t1")
	tk.MustQuery("select * from t1").Check(testkit.Rows())

	// Test string type foreign key.
	tk.MustExec("drop table t1")
	tk.MustExec("create table t1 (id varchar(10) key, name varchar(10), leader varchar(10),  index(leader), foreign key (leader) references t1(id) ON DELETE SET NULL);")
	tk.MustExec("insert into t1 values (1, 'boss', null)")
	tk.MustExec("insert into t1 values (10, 'l1_a', 1), (11, 'l1_b', 1), (12, 'l1_c', 1)")
	tk.MustExec("insert into t1 values (100, 'l2_a1', 10), (101, 'l2_a2', 10), (102, 'l2_a3', 10)")
	tk.MustExec("insert into t1 values (110, 'l2_b1', 11), (111, 'l2_b2', 11), (112, 'l2_b3', 11)")
	tk.MustExec("insert into t1 values (120, 'l2_c1', 12), (121, 'l2_c2', 12), (122, 'l2_c3', 12)")
	tk.MustExec("insert into t1 values (1000,'l3_a1', 100)")
	tk.MustExec("delete from t1 where id=11")
	tk.MustQuery("select id, name, leader from t1 order by name").Check(testkit.Rows("1 boss <nil>", "10 l1_a 1", "12 l1_c 1", "100 l2_a1 10", "101 l2_a2 10", "102 l2_a3 10", "110 l2_b1 <nil>", "111 l2_b2 <nil>", "112 l2_b3 <nil>", "120 l2_c1 12", "121 l2_c2 12", "122 l2_c3 12", "1000 l3_a1 100"))
	tk.MustExec("delete from t1 where id=1")
	require.Equal(t, uint64(1), tk.Session().GetSessionVars().StmtCtx.AffectedRows())
	tk.MustQuery("select id, name, leader from t1 order by name").Check(testkit.Rows("10 l1_a <nil>", "12 l1_c <nil>", "100 l2_a1 10", "101 l2_a2 10", "102 l2_a3 10", "110 l2_b1 <nil>", "111 l2_b2 <nil>", "112 l2_b3 <nil>", "120 l2_c1 12", "121 l2_c2 12", "122 l2_c3 12", "1000 l3_a1 100"))

	// Test cascade set null depth.
	tk.MustExec("drop table t1")
	tk.MustExec("create table t1(id int primary key, pid int, index(pid), foreign key(pid) references t1(id) on delete set null);")
	tk.MustExec("insert into t1 values(0,0),(1,0),(2,1),(3,2),(4,3),(5,4),(6,5),(7,6),(8,7),(9,8),(10,9),(11,10),(12,11),(13,12),(14,13),(15,14);")
	tk.MustExec("delete from t1 where id=0;")
	tk.MustQuery("select id, pid from t1").Check(testkit.Rows("1 <nil>", "2 1", "3 2", "4 3", "5 4", "6 5", "7 6", "8 7", "9 8", "10 9", "11 10", "12 11", "13 12", "14 13", "15 14"))

	// Test for cascade delete failed.
	tk.MustExec("drop table t1")
	tk.MustExec("create table t1 (id int key)")
	tk.MustExec("create table t2 (id int, foreign key (id) references t1 (id) on delete set null)")
	tk.MustExec("create table t3 (id int, foreign key (id) references t2(id))")
	tk.MustExec("insert into t1 values (1)")
	tk.MustExec("insert into t2 values (1)")
	tk.MustExec("insert into t3 values (1)")
	// test in autocommit transaction
	tk.MustGetDBError("delete from t1 where id = 1", plannererrors.ErrRowIsReferenced2)
	require.Equal(t, 0, len(tk.Session().GetSessionVars().TxnCtx.Savepoints))
	tk.MustQuery("select * from t1").Check(testkit.Rows("1"))
	tk.MustQuery("select * from t2").Check(testkit.Rows("1"))
	tk.MustQuery("select * from t3").Check(testkit.Rows("1"))
	// Test in transaction and commit transaction.
	tk.MustExec("begin")
	tk.MustExec("insert into t1 values (2),(3),(4)")
	tk.MustExec("insert into t2 values (2),(3)")
	tk.MustExec("insert into t3 values (3)")
	tk.MustGetDBError("delete from t1 where id = 1", plannererrors.ErrRowIsReferenced2)
	require.Equal(t, 0, len(tk.Session().GetSessionVars().TxnCtx.Savepoints))
	tk.MustExec("delete from t1 where id = 2")
	require.Equal(t, 0, len(tk.Session().GetSessionVars().TxnCtx.Savepoints))
	tk.MustQuery("select * from t1").Check(testkit.Rows("1", "3", "4"))
	tk.MustQuery("select * from t2 order by id").Check(testkit.Rows("<nil>", "1", "3"))
	tk.MustQuery("select * from t3").Check(testkit.Rows("1", "3"))
	tk.MustExec("commit")
	tk.MustQuery("select * from t1 order by id").Check(testkit.Rows("1", "3", "4"))
	tk.MustQuery("select * from t2 order by id").Check(testkit.Rows("<nil>", "1", "3"))
	tk.MustQuery("select * from t3 order by id").Check(testkit.Rows("1", "3"))
	// Test in transaction and rollback transaction.
	tk.MustExec("begin")
	tk.MustExec("insert into t1 values (5), (6)")
	tk.MustExec("insert into t2 values (4), (5), (6)")
	tk.MustExec("insert into t3 values (5)")
	tk.MustGetDBError("delete from t1 where id = 1", plannererrors.ErrRowIsReferenced2)
	require.Equal(t, 0, len(tk.Session().GetSessionVars().TxnCtx.Savepoints))
	tk.MustExec("delete from t1 where id = 4")
	require.Equal(t, 0, len(tk.Session().GetSessionVars().TxnCtx.Savepoints))
	tk.MustQuery("select * from t1 order by id").Check(testkit.Rows("1", "3", "5", "6"))
	tk.MustQuery("select * from t2 order by id").Check(testkit.Rows("<nil>", "<nil>", "1", "3", "5", "6"))
	tk.MustQuery("select * from t3 order by id").Check(testkit.Rows("1", "3", "5"))
	tk.MustExec("rollback")
	tk.MustQuery("select * from t1").Check(testkit.Rows("1", "3", "4"))
	tk.MustQuery("select * from t2 order by id").Check(testkit.Rows("<nil>", "1", "3"))
	tk.MustQuery("select * from t3").Check(testkit.Rows("1", "3"))
	tk.MustExec("delete from t3 where id = 1")
	tk.MustExec("delete from t1 where id = 1")
	tk.MustQuery("select * from t1 order by id").Check(testkit.Rows("3", "4"))
	tk.MustQuery("select * from t2 order by id").Check(testkit.Rows("<nil>", "<nil>", "3"))
	tk.MustQuery("select * from t3").Check(testkit.Rows("3"))

	// Test in autocommit=0 transaction
	tk.MustExec("set autocommit=0")
	tk.MustExec("insert into t1 values (1), (2)")
	tk.MustExec("insert into t2 values (1), (2)")
	tk.MustExec("insert into t3 values (1)")
	tk.MustGetDBError("delete from t1 where id = 1", plannererrors.ErrRowIsReferenced2)
	require.Equal(t, 0, len(tk.Session().GetSessionVars().TxnCtx.Savepoints))
	tk.MustExec("delete from t1 where id = 2")
	require.Equal(t, 0, len(tk.Session().GetSessionVars().TxnCtx.Savepoints))
	tk.MustQuery("select * from t1 order by id").Check(testkit.Rows("1", "3", "4"))
	tk.MustQuery("select * from t2 order by id").Check(testkit.Rows("<nil>", "<nil>", "<nil>", "1", "3"))
	tk.MustQuery("select * from t3 order by id").Check(testkit.Rows("1", "3"))
	tk.MustExec("set autocommit=1")
	tk.MustQuery("select * from t1 order by id").Check(testkit.Rows("1", "3", "4"))
	tk.MustQuery("select * from t2 order by id").Check(testkit.Rows("<nil>", "<nil>", "<nil>", "1", "3"))
	tk.MustQuery("select * from t3 order by id").Check(testkit.Rows("1", "3"))

	// Test StmtCommit after fk cascade executor execute finish.
	tk.MustExec("drop table if exists t1,t2,t3")
	tk.MustExec("create table t0(id int primary key);")
	tk.MustExec("create table t1(id int primary key, pid int, index(pid), a int, foreign key(pid) references t1(id) on delete set null, foreign key(a) references t0(id) on delete set null);")
	tk.MustExec("insert into t0 values (0), (1)")
	tk.MustExec("insert into t1 values (0, 0, 0)")
	tk.MustExec("insert into t1 (id, pid) values(1,0),(2,1),(3,2),(4,3),(5,4),(6,5),(7,6),(8,7),(9,8),(10,9),(11,10),(12,11),(13,12),(14,13);")
	tk.MustExec("update t1 set a=1 where a is null")
	tk.MustExec("delete from t0 where id=0;")
	require.Equal(t, 0, len(tk.Session().GetSessionVars().TxnCtx.Savepoints))
	tk.MustQuery("select * from t0").Check(testkit.Rows("1"))
	tk.MustQuery("select id, pid, a from t1 order by id").Check(testkit.Rows("0 0 <nil>", "1 0 1", "2 1 1", "3 2 1", "4 3 1", "5 4 1", "6 5 1", "7 6 1", "8 7 1", "9 8 1", "10 9 1", "11 10 1", "12 11 1", "13 12 1", "14 13 1"))

	// Test multi-foreign key set null in one table.
	tk.MustExec("drop table if exists t1,t2,t3")
	tk.MustExec("create table t1 (id int key)")
	tk.MustExec("create table t2 (id int key)")
	tk.MustExec("create table t3 (id1 int, id2 int, constraint fk_id1 foreign key (id1) references t1 (id) on delete set null, " +
		"constraint fk_id2 foreign key (id2) references t2 (id) on delete set null)")
	tk.MustExec("insert into t1 values (1), (2), (3)")
	tk.MustExec("insert into t2 values (1), (2), (3)")
	tk.MustExec("insert into t3 values (1,1), (1, 2), (1, 3), (2, 1), (2, 2)")
	tk.MustExec("delete from t1 where id=1")
	tk.MustQuery("select * from t1").Check(testkit.Rows("2", "3"))
	tk.MustQuery("select * from t2").Check(testkit.Rows("1", "2", "3"))
	tk.MustQuery("select * from t3 order by id1").Check(testkit.Rows("<nil> 1", "<nil> 2", "<nil> 3", "2 1", "2 2"))
	tk.MustExec("create table t4 (id3 int key, constraint fk_id3 foreign key (id3) references t3 (id2))")
	tk.MustExec("insert into t4 values (2)")
	tk.MustExec("delete from t1 where id=2")
	tk.MustGetDBError("delete from t2 where id = 2", plannererrors.ErrRowIsReferenced2)
	tk.MustQuery("select * from t1").Check(testkit.Rows("3"))
	tk.MustQuery("select * from t2 order by id").Check(testkit.Rows("1", "2", "3"))
	tk.MustQuery("select * from t3 order by id1, id2").Check(testkit.Rows("<nil> 1", "<nil> 1", "<nil> 2", "<nil> 2", "<nil> 3"))

	// Test foreign key set null execution meet lock and do retry.
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk2.MustExec("set @@foreign_key_checks=1")
	tk2.MustExec("use test")
	tk.MustExec("drop table if exists t1, t2, t3, t4")
	tk.MustExec("create table t1 (id int key, name varchar(10), pid int, index(pid), constraint fk foreign key (pid) references t1 (id) on delete set null)")
	tk.MustExec("insert into t1 values (1, 'boss', null), (2, 'a', 1), (3, 'b', 1), (4, 'c', '2')")
	tk.MustExec("begin pessimistic")
	tk.MustExec("insert into t1 values (5, 'd', 3)")
	tk2.MustExec("begin pessimistic")
	tk2.MustExec("insert into t1 values (6, 'e', 4)")
	tk2.MustExec("delete from t1 where id=2")
	tk2.MustExec("commit")
	tk.MustExec("delete from t1 where id = 1")
	tk.MustExec("commit")
	tk.MustQuery("select * from t1 order by id").Check(testkit.Rows("3 b <nil>", "4 c <nil>", "5 d 3", "6 e 4"))

	// Test foreign key cascade delete and set null in one row.
	tk.MustExec("drop table if exists t1")
	tk.MustExec("create table t1 (id int key, name varchar(10), pid int, ppid int, index(pid), index(ppid) , constraint fk_pid foreign key (pid) references t1 (id) on delete cascade, " +
		"constraint fk_ppid foreign key (ppid) references t1 (id) on delete set null)")
	tk.MustExec("insert into t1 values (1, 'boss', null, null), (2, 'a', 1, 1), (3, 'b', 1, 1), (4, 'c', '2', 1)")
	tk.MustExec("delete from t1 where id = 1")
	tk.MustQuery("select * from t1 order by id").Check(testkit.Rows())
	tk.MustExec("drop table if exists t1")
	tk.MustExec("create table t1 (id int key, name varchar(10), pid int, oid int, poid int, index(pid), index (oid), index(poid) , constraint fk_pid foreign key (pid) references t1 (id) on delete cascade, " +
		"constraint fk_poid foreign key (poid) references t1 (oid) on delete set null)")
	tk.MustExec("insert into t1 values (1, 'boss', null, 0, 0), (2, 'a', 1, 1, 0), (3, 'b', null, 2, 1), (4, 'c', 2, 3, 2)")
	tk.MustExec("delete from t1 where id = 1")
	tk.MustQuery("select * from t1 order by id").Check(testkit.Rows("3 b <nil> 2 <nil>"))

	// Test handle many foreign key value in one cascade.
	tk.MustExec("drop table if exists t1, t2")
	tk.MustExec("create table t1 (id int auto_increment key, b int);")
	tk.MustExec("create table t2 (id int, b int, foreign key fk(id) references t1(id) on delete set null)")
	tk.MustExec("insert into t1 (b) values (1),(1),(1),(1),(1),(1),(1),(1);")
	for range 12 {
		tk.MustExec("insert into t1 (b) select b from t1")
	}
	tk.MustQuery("select count(*) from t1").Check(testkit.Rows("32768"))
	tk.MustExec("insert into t2 select * from t1")
	tk.MustExec("delete from t1")
	tk.MustQuery("select count(*) from t1").Check(testkit.Rows("0"))
	tk.MustQuery("select count(*) from t2 where id is null").Check(testkit.Rows("32768"))
}

func TestForeignKeyOnUpdateCascade(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("use test")

	cases := []struct {
		prepareSQLs []string
	}{
		// Case-1: test unique index only contain foreign key columns.
		{
			prepareSQLs: []string{
				"create table t1 (id int, a int, b int,  unique index(a, b));",
				"create table t2 (b int, name varchar(10), a int, id int, unique index (a,b), foreign key fk(a, b) references t1(a, b) ON UPDATE CASCADE);",
			},
		},
		// Case-2: test unique index contain foreign key columns and other columns.
		{
			prepareSQLs: []string{
				"create table t1 (id int key, a int, b int, unique index(a, b, id));",
				"create table t2 (b int, name varchar(10), a int, id int key, unique index (a,b, id), foreign key fk(a, b) references t1(a, b) ON UPDATE CASCADE);",
			},
		},
		// Case-3: test non-unique index only contain foreign key columns.
		{
			prepareSQLs: []string{
				"create table t1 (id int key,a int, b int, index(a, b));",
				"create table t2 (b int, a int, name varchar(10), id int key, index (a, b), foreign key fk(a, b) references t1(a, b) ON UPDATE CASCADE);",
			},
		},
		// Case-4: test non-unique index contain foreign key columns and other columns.
		{
			prepareSQLs: []string{
				"create table t1 (id int key,a int, b int,  index(a, b, id));",
				"create table t2 (name varchar(10), b int, id int key, a int, index (a, b, id), foreign key fk(a, b) references t1(a, b) ON UPDATE CASCADE);",
			},
		},
	}

	for idx, ca := range cases {
		tk.MustExec("drop table if exists t2;")
		tk.MustExec("drop table if exists t1;")
		for _, sql := range ca.prepareSQLs {
			tk.MustExec(sql)
		}
		tk.MustExec("insert into t1 (id, a, b) values (1, 11, 21),(2, 12, 22), (3, 13, 23), (4, 14, 24), (5, 15, null), (6, null, 26), (7, null, null);")
		tk.MustExec("insert into t2 (id, a, b, name) values (1, 11, 21, 'a'),(2, 12, 22, 'b'), (3, 13, 23, 'c'), (4, 14, 24, 'd'), (5, 15, null, 'e'), (6, null, 26, 'f'), (7, null, null, 'g');")
		tk.MustExec("update t1 set a=a+100, b = b+200 where id in (1, 2)")
		tk.MustQuery("select id, a, b from t1 where id in (1,2) order by id").Check(testkit.Rows("1 111 221", "2 112 222"))
		tk.MustQuery("select id, a, b, name from t2 where id in (1,2,3) order by id").Check(testkit.Rows("1 111 221 a", "2 112 222 b", "3 13 23 c"))
		// Test update fk column to null
		tk.MustExec("update t1 set a=101, b=null where id = 1 or b = 222")
		tk.MustQuery("select id, a, b from t1 where id in (1,2) order by id").Check(testkit.Rows("1 101 <nil>", "2 101 <nil>"))
		tk.MustQuery("select id, a, b, name from t2 where id in (1,2,3) order by id").Check(testkit.Rows("1 101 <nil> a", "2 101 <nil> b", "3 13 23 c"))
		tk.MustExec("update t1 set a=null where b is null")
		tk.MustQuery("select id, a, b from t1 where b is null order by id").Check(testkit.Rows("1 <nil> <nil>", "2 <nil> <nil>", "5 <nil> <nil>", "7 <nil> <nil>"))
		tk.MustQuery("select id, a, b, name from t2 where b is null order by id").Check(testkit.Rows("1 101 <nil> a", "2 101 <nil> b", "5 15 <nil> e", "7 <nil> <nil> g"))
		// Test update fk column from null to not-null value
		tk.MustExec("update t1 set a=0, b = 0 where id = 7")
		tk.MustQuery("select id, a, b from t1 where a=0 and b=0 order by id").Check(testkit.Rows("7 0 0"))
		tk.MustQuery("select id, a, b from t2 where a=0 and b=0 order by id").Check(testkit.Rows())

		// Test in transaction.
		tk.MustExec("delete from t2")
		tk.MustExec("delete from t1")
		tk.MustExec("begin")
		tk.MustExec("insert into t1 values (1, 1, 1),(2, 2, 2), (3, 3, 3), (4, 4, 4), (5, 5, null), (6, null, 6), (7, null, null);")
		tk.MustExec("insert into t2 (id, a, b, name) values (1, 1, 1, 'a'),(2, 2, 2, 'b'), (3, 3, 3, 'c'), (4, 4, 4, 'd'), (5, 5, null, 'e'), (6, null, 6, 'f'), (7, null, null, 'g');")
		tk.MustExec("update t1 set a=a+100, b = b+200 where id in (1, 2)")
		tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 101 201 a", "2 102 202 b", "3 3 3 c", "4 4 4 d", "5 5 <nil> e", "6 <nil> 6 f", "7 <nil> <nil> g"))
		tk.MustExec("rollback")
		tk.MustQuery("select * from t1").Check(testkit.Rows())
		tk.MustQuery("select * from t2").Check(testkit.Rows())

		tk.MustExec("insert into t1 values (1, 1, 1),(2, 2, 2);")
		tk.MustExec("begin")
		tk.MustExec("insert into t2 (id, a, b, name) values (1, 1, 1, 'a'),(2, 2, 2, 'b')")
		tk.MustExec("update t1 set a=101 where a = 1")
		tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("1 101 1", "2 2 2"))
		tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 101 1 a", "2 2 2 b"))
		err := tk.ExecToErr("insert into t2 (id, a, b, name) values (3, 1, 1, 'c')")
		require.Error(t, err)
		require.True(t, plannererrors.ErrNoReferencedRow2.Equal(err), err.Error())
		tk.MustExec("insert into t1 values (3, 1, 1);")
		tk.MustExec("insert into t2 (id, a, b, name) values (3, 1, 1, 'c')")
		tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("1 101 1", "2 2 2", "3 1 1"))
		tk.MustQuery("select id, a, b, name from t2 order by id, a").Check(testkit.Rows("1 101 1 a", "2 2 2 b", "3 1 1 c"))
		tk.MustExec("update t1 set a=null, b=2000 where id in (1, 2)")
		tk.MustExec("commit")
		tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("1 <nil> 2000", "2 <nil> 2000", "3 1 1"))
		tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 <nil> 2000 a", "2 <nil> 2000 b", "3 1 1 c"))

		// only test in non-unique index
		if idx >= 2 {
			tk.MustExec("delete from t2")
			tk.MustExec("delete from t1")
			tk.MustExec("insert into t1 values (1, 1, 1),(2, 1, 1);")
			tk.MustExec("begin")
			tk.MustExec("update t1 set a=101 where id = 1")
			tk.MustExec("insert into t2 (id, a, b, name) values (1, 1, 1, 'a')")
			tk.MustExec("update t1 set b=102 where id = 2")
			tk.MustQuery("select * from t1").Sort().Check(testkit.Rows("1 101 1", "2 1 102"))
			tk.MustQuery("select id, a, b, name from t2").Check(testkit.Rows("1 1 102 a"))
			err := tk.ExecToErr("insert into t2 (id, a, b, name) values (3, 1, 1, 'e')")
			require.Error(t, err)
			require.True(t, plannererrors.ErrNoReferencedRow2.Equal(err), err.Error())
			tk.MustExec("insert into t1 values (3, 1, 1);")
			tk.MustExec("insert into t2 (id, a, b, name) values (3, 1, 1, 'e')")
			tk.MustExec("commit")
			tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("1 101 1", "2 1 102", "3 1 1"))
			tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 1 102 a", "3 1 1 e"))

			tk.MustExec("delete from t2")
			tk.MustExec("delete from t1")
			tk.MustExec("begin")
			tk.MustExec("insert into t1 values (1, 1, 1),(2, 1, 1);")
			tk.MustExec("insert into t2 (id, a, b, name) values (1, 1, 1, 'a'), (2, 1, 1, 'b')")
			tk.MustExec("update t1 set a=101, b=102 where id = 1")
			tk.MustExec("commit")
			tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("1 101 102", "2 1 1"))
			tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 101 102 a", "2 101 102 b"))
		}
	}

	cases = []struct {
		prepareSQLs []string
	}{
		// Case-5: test primary key only contain foreign key columns, and disable tidb_enable_clustered_index.
		{
			prepareSQLs: []string{
				"set @@tidb_enable_clustered_index=0;",
				"create table t1 (id int, a int, b int,  primary key (a, b));",
				"create table t2 (b int,  a int, name varchar(10), id int, primary key (a, b), foreign key fk(a, b) references t1(a, b) ON UPDATE CASCADE);",
			},
		},
		// Case-6: test primary key only contain foreign key columns, and enable tidb_enable_clustered_index.
		{
			prepareSQLs: []string{
				"set @@tidb_enable_clustered_index=1;",
				"create table t1 (id int, a int, b int,  primary key (a, b));",
				"create table t2 (name varchar(10), b int,  a int, id int, primary key (a, b), foreign key fk(a, b) references t1(a, b) ON UPDATE CASCADE);",
			},
		},
		// Case-7: test primary key contain foreign key columns and other column, and disable tidb_enable_clustered_index.
		{
			prepareSQLs: []string{
				"set @@tidb_enable_clustered_index=0;",
				"create table t1 (id int, a int, b int,  primary key (a, b, id));",
				"create table t2 (b int, name varchar(10),  a int, id int, primary key (a, b, id), foreign key fk(a, b) references t1(a, b) ON UPDATE CASCADE);",
			},
		},
		// Case-8: test primary key contain foreign key columns and other column, and enable tidb_enable_clustered_index.
		{
			prepareSQLs: []string{
				"set @@tidb_enable_clustered_index=1;",
				"create table t1 (id int, a int, b int,  primary key (a, b, id));",
				"create table t2 (b int,  a int, id int, name varchar(10), primary key (a, b, id), foreign key fk(a, b) references t1(a, b) ON UPDATE CASCADE);",
			},
		},
	}
	for idx, ca := range cases {
		tk.MustExec("drop table if exists t2;")
		tk.MustExec("drop table if exists t1;")
		for _, sql := range ca.prepareSQLs {
			tk.MustExec(sql)
		}
		tk.MustExec("insert into t1 (id, a, b) values (1, 11, 21),(2, 12, 22), (3, 13, 23), (4, 14, 24)")
		tk.MustExec("insert into t2 (id, a, b, name) values (1, 11, 21, 'a'),(2, 12, 22, 'b'), (3, 13, 23, 'c'), (4, 14, 24, 'd')")
		tk.MustExec("update t1 set a=a+100, b = b+200 where id in (1, 2)")
		tk.MustQuery("select id, a, b from t1 where id in (1,2) order by id").Check(testkit.Rows("1 111 221", "2 112 222"))
		tk.MustQuery("select id, a, b, name from t2 where id in (1,2,3) order by id").Check(testkit.Rows("1 111 221 a", "2 112 222 b", "3 13 23 c"))
		tk.MustExec("update t1 set a=101 where id = 1 or b = 222")
		tk.MustQuery("select id, a, b from t1 where id in (1,2) order by id").Check(testkit.Rows("1 101 221", "2 101 222"))
		tk.MustQuery("select id, a, b, name from t2 where id in (1,2,3) order by id").Check(testkit.Rows("1 101 221 a", "2 101 222 b", "3 13 23 c"))

		if idx < 2 {
			tk.MustGetDBError("update t1 set b=200 where id in (1,2);", kv.ErrKeyExists)
		}

		// test in transaction.
		tk.MustExec("delete from t2")
		tk.MustExec("delete from t1")
		tk.MustExec("begin")
		tk.MustExec("insert into t1 values (1, 1, 1),(2, 2, 2), (3, 3, 3), (4, 4, 4);")
		tk.MustExec("insert into t2 (id, a, b, name) values (1, 1, 1, 'a'),(2, 2, 2, 'b'), (3, 3, 3, 'c'), (4, 4, 4, 'd');")
		tk.MustExec("update t1 set a=a+100, b=b+200 where id = 1 or a = 2")
		tk.MustExec("update t1 set a=a+1000, b=b+2000 where a in (2,3,4) or b in (5,6,7) or id=2")
		tk.MustQuery("select id, a, b from t2 order by id").Check(testkit.Rows("1 101 201", "2 1102 2202", "3 1003 2003", "4 1004 2004"))
		tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 101 201 a", "2 1102 2202 b", "3 1003 2003 c", "4 1004 2004 d"))
		tk.MustExec("commit")
		tk.MustQuery("select id, a, b from t2 order by id").Check(testkit.Rows("1 101 201", "2 1102 2202", "3 1003 2003", "4 1004 2004"))
		tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 101 201 a", "2 1102 2202 b", "3 1003 2003 c", "4 1004 2004 d"))

		tk.MustExec("delete from t2")
		tk.MustExec("delete from t1")
		tk.MustExec("insert into t1 values (1, 1, 1),(2, 2, 2);")
		tk.MustExec("begin")
		tk.MustExec("insert into t2 (id, a, b, name) values (1, 1, 1, 'a'),(2, 2, 2, 'b')")
		tk.MustExec("update t1 set a=a+100, b=b+200 where id = 1")
		tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("1 101 201", "2 2 2"))
		tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 101 201 a", "2 2 2 b"))
		err := tk.ExecToErr("insert into t2 (id, a, b, name) values (3, 1, 1, 'e')")
		require.Error(t, err)
		require.True(t, plannererrors.ErrNoReferencedRow2.Equal(err), err.Error())
		tk.MustExec("insert into t1 values (3, 1, 1);")
		tk.MustExec("insert into t2 (id, a, b, name) values (3, 1, 1, 'c')")
		tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("1 101 201", "2 2 2", "3 1 1"))
		tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 101 201 a", "2 2 2 b", "3 1 1 c"))
		tk.MustExec("update t1 set a=a+1000, b=b+2000 where a>1")
		tk.MustExec("commit")
		tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("1 1101 2201", "2 1002 2002", "3 1 1"))
		tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("1 1101 2201 a", "2 1002 2002 b", "3 1 1 c"))
	}

	// Case-9: test primary key is handle and contain foreign key column.
	tk.MustExec("drop table if exists t2;")
	tk.MustExec("drop table if exists t1;")
	tk.MustExec("set @@tidb_enable_clustered_index=0;")
	tk.MustExec("create table t1 (id int, a int, b int,  primary key (id));")
	tk.MustExec("create table t2 (b int,  a int, id int, name varchar(10), primary key (a), foreign key fk(a) references t1(id) ON UPDATE CASCADE);")
	tk.MustExec("insert into t1 (id, a, b) values       (1, 11, 21),(2, 12, 22), (3, 13, 23), (4, 14, 24)")
	tk.MustExec("insert into t2 (id, a, b, name) values (11, 1, 21, 'a'),(12, 2, 22, 'b'), (13, 3, 23, 'c'), (14, 4, 24, 'd')")
	tk.MustExec("update t1 set id = id + 100 where id in (1, 2, 3)")
	tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("4 14 24", "101 11 21", "102 12 22", "103 13 23"))
	tk.MustQuery("select id, a, b, name from t2 order by id").Check(testkit.Rows("11 101 21 a", "12 102 22 b", "13 103 23 c", "14 4 24 d"))

	tk.MustExec("drop table if exists t2;")
	tk.MustExec("drop table if exists t1;")
	tk.MustExec("create table t1 (id int key);")
	tk.MustExec("create table t2 (id int key, pid int, marker int, index unsafe_pid(pid) where marker is not null, foreign key fk_pid(pid) references t1(id) on update cascade);")
	tk.MustExec("insert into t1 values (1),(2);")
	tk.MustExec("insert into t2 values (1, 1, null),(2, 2, 1),(3, null, null);")
	tk.MustExec("update t1 set id = 10 where id = 1;")
	tk.MustQuery("select id, pid, marker from t2 order by id").Check(testkit.Rows("1 10 <nil>", "2 2 1", "3 <nil> <nil>"))
}

func TestForeignKeyOnUpdateCascade2(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("use test")

	// Test update same old row in parent, but only the first old row do cascade update
	tk.MustExec("create table t1 (id int key, a int,  index (a));")
	tk.MustExec("create table t2 (id int key, pid int, constraint fk_pid foreign key (pid) references t1(a) ON UPDATE CASCADE);")
	tk.MustExec("insert into t1 (id, a) values   (1,1), (2, 1)")
	tk.MustExec("insert into t2 (id, pid) values (1,1), (2, 1)")
	tk.MustExec("update t1 set a=id+1")
	tk.MustQuery("select id, a from t1 order by id").Check(testkit.Rows("1 2", "2 3"))
	tk.MustQuery("select id, pid from t2 order by id").Check(testkit.Rows("1 2", "2 2"))

	// Test cascade delete in self table.
	tk.MustExec("drop table if exists t1, t2")
	tk.MustExec("create table t1 (id int key, name varchar(10), leader int,  index(leader), foreign key (leader) references t1(id) ON UPDATE CASCADE);")
	tk.MustExec("insert into t1 values (1, 'boss', null), (10, 'l1_a', 1), (11, 'l1_b', 1), (12, 'l1_c', 1)")
	tk.MustExec("insert into t1 values (100, 'l2_a1', 10)")
	tk.MustExec("insert into t1 values (110, 'l2_b1', 11)")
	tk.MustExec("insert into t1 values (1000,'l3_a1', 100)")
	tk.MustExec("update t1 set id=id+10000 where id=11")
	tk.MustQuery("select id, name, leader from t1 order by id").Check(testkit.Rows("1 boss <nil>", "10 l1_a 1", "12 l1_c 1", "100 l2_a1 10", "110 l2_b1 10011", "1000 l3_a1 100", "10011 l1_b 1"))
	tk.MustExec("update t1 set id=0 where id=1")
	tk.MustQuery("select id, name, leader from t1 order by id").Check(testkit.Rows("0 boss <nil>", "10 l1_a 0", "12 l1_c 0", "100 l2_a1 10", "110 l2_b1 10011", "1000 l3_a1 100", "10011 l1_b 0"))

	// Test explain analyze with foreign key cascade.
	tk.MustExec("explain analyze update t1 set id=1 where id=10")
	tk.MustQuery("select id, name, leader from t1 order by id").Check(testkit.Rows("0 boss <nil>", "1 l1_a 0", "12 l1_c 0", "100 l2_a1 1", "110 l2_b1 10011", "1000 l3_a1 100", "10011 l1_b 0"))

	// Test cascade delete in self table with string type foreign key.
	tk.MustExec("drop table if exists t1, t2")
	tk.MustExec("create table t1 (id varchar(100) key, name varchar(10), leader varchar(100),  index(leader), foreign key (leader) references t1(id) ON UPDATE CASCADE);")
	tk.MustExec("insert into t1 values (1, 'boss', null), (10, 'l1_a', 1), (11, 'l1_b', 1), (12, 'l1_c', 1)")
	tk.MustExec("insert into t1 values (100, 'l2_a1', 10)")
	tk.MustExec("insert into t1 values (110, 'l2_b1', 11)")
	tk.MustExec("insert into t1 values (1000,'l3_a1', 100)")
	tk.MustExec("update t1 set id=id+10000 where id=11")
	tk.MustQuery("select id, name, leader from t1 order by name").Check(testkit.Rows("1 boss <nil>", "10 l1_a 1", "10011 l1_b 1", "12 l1_c 1", "100 l2_a1 10", "110 l2_b1 10011", "1000 l3_a1 100"))
	tk.MustExec("update t1 set id=0 where id=1")
	tk.MustQuery("select id, name, leader from t1 order by name").Check(testkit.Rows("0 boss <nil>", "10 l1_a 0", "10011 l1_b 0", "12 l1_c 0", "100 l2_a1 10", "110 l2_b1 10011", "1000 l3_a1 100"))

	// Test cascade delete depth error.
	tk.MustExec("drop table if exists t1, t2")
	tk.MustExec("create table t0 (id int, unique index(id))")
	tk.MustExec("insert into t0 values (1)")
	for i := 1; i < 17; i++ {
		tk.MustExec(fmt.Sprintf("create table t%v (id int, unique index(id), foreign key (id) references t%v(id) on update cascade)", i, i-1))
		tk.MustExec(fmt.Sprintf("insert into t%v values (1)", i))
	}
	tk.MustGetDBError("update t0 set id=10 where id=1;", exeerrors.ErrForeignKeyCascadeDepthExceeded)
	tk.MustQuery("select id from t0").Check(testkit.Rows("1"))
	tk.MustQuery("select id from t15").Check(testkit.Rows("1"))
	tk.MustExec("drop table if exists t16")
	tk.MustExec("update t0 set id=10 where id=1;")
	tk.MustQuery("select id from t0").Check(testkit.Rows("10"))
	tk.MustQuery("select id from t15").Check(testkit.Rows("10"))
	for i := 16; i > -1; i-- {
		tk.MustExec("drop table if exists t" + strconv.Itoa(i))
	}

	// Test handle many foreign key value in one cascade.
	tk.MustExec("create table t1 (id int auto_increment key, b int, index(b));")
	tk.MustExec("create table t2 (id int, b int, foreign key fk(b) references t1(b) on update cascade)")
	tk.MustExec("insert into t1 (b) values (1),(2),(3),(4),(5),(6),(7),(8);")
	for range 12 {
		tk.MustExec("insert into t1 (b) select id from t1")
	}
	tk.MustQuery("select count(*) from t1").Check(testkit.Rows("32768"))
	tk.MustExec("insert into t2 select * from t1")
	tk.MustExec("update t1 set b=2")
	tk.MustQuery("select count(*) from t1 join t2 where t1.id=t2.id and t1.b=t2.b").Check(testkit.Rows("32768"))
}

func TestDMLExplainAnalyzeFKInfo(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("use test")

	// Test for Insert ignore foreign check runtime stats.
	tk.MustExec("drop table if exists t1,t2,t3")
	tk.MustExec("create table t1 (id int key)")
	tk.MustExec("create table t2 (id int key)")
	tk.MustExec("create table t3 (id int key, id1 int, id2 int, constraint fk_id1 foreign key (id1) references t1 (id) on delete cascade, " +
		"constraint fk_id2 foreign key (id2) references t2 (id) on delete cascade)")
	tk.MustExec("insert into t1 values (1), (2)")
	tk.MustExec("insert into t2 values (1)")
	res := tk.MustQuery("explain analyze insert ignore into t3 values (1, 1, 1), (2, 1, 1), (3, 2, 1), (4, 1, 1), (5, 2, 1), (6, 2, 1)")
	explain := getExplainResult(res)
	require.Regexpf(t, "time:.* loops:.* prepare:.* check_insert: {total_time:.* mem_insert_time:.* prefetch:.* fk_check:.*", explain, "")
	res = tk.MustQuery("explain analyze insert ignore into t3 values (7, null, null), (8, null, null)")
	explain = getExplainResult(res)
	require.Regexpf(t, "time:.* loops:.* prepare:.* check_insert: {total_time:.* mem_insert_time:.* prefetch:.* fk_check:.*", explain, "")
}

func getExplainResult(res *testkit.Result) string {
	resBuff := bytes.NewBufferString("")
	for _, row := range res.Rows() {
		_, _ = fmt.Fprintf(resBuff, "%s\t", row)
	}
	return resBuff.String()
}

func TestForeignKeyOnInsertOnDuplicateUpdate(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("use test")
	tk.MustExec("create table t1 (id int key, name varchar(10));")
	tk.MustExec("create table t2 (id int key, pid int, foreign key fk(pid) references t1(id) ON UPDATE CASCADE ON DELETE CASCADE);")
	tk.MustExec("insert into t1 values (1, 'a'), (2, 'b')")
	tk.MustExec("insert into t2 values (1, 1), (2, 2), (3, 1), (4, 2), (5, null)")
	tk.MustExec("insert into t1 values (1, 'aa') on duplicate key update name = 'aa'")
	tk.MustQuery("select * from t1 order by id").Check(testkit.Rows("1 aa", "2 b"))
	tk.MustQuery("select * from t2 order by id").Check(testkit.Rows("1 1", "2 2", "3 1", "4 2", "5 <nil>"))
	tk.MustExec("insert into t1 values (1, 'aaa') on duplicate key update id = 10")
	tk.MustQuery("select * from t1 order by id").Check(testkit.Rows("2 b", "10 aa"))
	tk.MustQuery("select * from t2 order by id").Check(testkit.Rows("1 10", "2 2", "3 10", "4 2", "5 <nil>"))
	// Test in transaction.
	tk.MustExec("begin")
	tk.MustExec("insert into t1 values (3, 'c')")
	tk.MustExec("insert into t2 values (6, 3)")
	tk.MustExec("insert into t1 values (2, 'bb'), (3, 'cc') on duplicate key update id =id*10")
	tk.MustQuery("select * from t1 order by id").Check(testkit.Rows("10 aa", "20 b", "30 c"))
	tk.MustQuery("select * from t2 order by id").Check(testkit.Rows("1 10", "2 20", "3 10", "4 20", "5 <nil>", "6 30"))
	tk.MustExec("commit")
	tk.MustQuery("select * from t1 order by id").Check(testkit.Rows("10 aa", "20 b", "30 c"))
	tk.MustQuery("select * from t2 order by id").Check(testkit.Rows("1 10", "2 20", "3 10", "4 20", "5 <nil>", "6 30"))
	tk.MustExec("delete from t1")
	tk.MustQuery("select * from t2").Check(testkit.Rows("5 <nil>"))
	// Test for cascade update failed.
	tk.MustExec("drop table t1, t2")
	tk.MustExec("create table t1 (id int key)")
	tk.MustExec("create table t2 (id int key, foreign key (id) references t1 (id) on update cascade)")
	tk.MustExec("create table t3 (id int key, foreign key (id) references t2(id))")
	tk.MustExec("begin")
	tk.MustExec("insert into t1 values (1)")
	tk.MustExec("insert into t2 values (1)")
	tk.MustExec("insert into t3 values (1)")
	tk.MustGetDBError("insert into t1 values (1) on duplicate key update id = 2", plannererrors.ErrRowIsReferenced2)
	require.Equal(t, 0, len(tk.Session().GetSessionVars().TxnCtx.Savepoints))
	tk.MustExec("commit")
	tk.MustQuery("select * from t1").Check(testkit.Rows("1"))
	tk.MustQuery("select * from t2").Check(testkit.Rows("1"))
	tk.MustQuery("select * from t3").Check(testkit.Rows("1"))
}

func TestExplainAnalyzeDMLWithFKInfo(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("use test")
	tk.MustExec("create table t1 (id int key);")
	tk.MustExec("create table t2 (id int key, foreign key fk(id) references t1(id) ON UPDATE CASCADE ON DELETE CASCADE);")
	tk.MustExec("create table t3 (id int, unique index idx(id));")
	tk.MustExec("create table t4 (id int, index idx_id(id),foreign key fk(id) references t3(id));")
	tk.MustExec("create table t5 (id int key, id2 int, id3 int, unique index idx2(id2), index idx3(id3));")
	tk.MustExec("create table t6 (id int,     id2 int, id3 int, index idx_id(id), index idx_id2(id2), " +
		"foreign key fk_1 (id) references t5(id) ON UPDATE CASCADE ON DELETE SET NULL, " +
		"foreign key fk_2 (id2) references t5(id2) ON UPDATE CASCADE, " +
		"foreign key fk_3 (id3) references t5(id3) ON DELETE CASCADE);")
	tk.MustExec("create table t7(id int primary key, pid int, index(pid), foreign key(pid) references t7(id) on delete cascade);")

	cases := []struct {
		prepare     []string
		sql         string
		plan        string
		nextGen     string
		skipNextGen bool // next-gen
	}{
		// Test foreign key use primary key.
		{
			prepare: []string{
				"insert into t1 values (1),(2),(3),(4),(5)",
			},
			sql: "explain analyze insert into t2 values (1),(2),(3);",
			plan: "Insert_. N/A 0 root  time:.*, loops:1, prepare:.*, insert:.*" +
				"└─Foreign_Key_Check_. 0.00 0 root table:t1 total:.*, check:.*, lock:.*, foreign_keys:3 foreign_key:fk, check_exist N/A N/A",
			nextGen: "Insert_. N/A 0 root  time:.*, open:.*, close:.*, loops:.*, prepare:.*, insert:.*" +
				"└─Foreign_Key_Check_. 0.00 0 root table:t1 total:.*, check:.*, lock:.*, foreign_keys:3 foreign_key:fk, check_exist N/A N/A",
		},
		{
			sql: "explain analyze insert ignore into t2 values (10),(11),(12);",
			plan: "Insert_.* fk_check.*" +
				"└─Foreign_Key_Check_.* 0 root table:t1 total:0s, foreign_keys:3 foreign_key:fk, check_exist N/A N/A",
		},
		{
			sql: "explain analyze update t2 set id=id+2 where id >1",
			plan: "Update_.* 0 root  time:.*, loops:1.*" +
				"├─TableReader_.*" +
				"│ └─TableRangeScan.*" +
				"└─Foreign_Key_Check_.* 0 root table:t1 total:.*, check:.*, lock:.*, foreign_keys:2 foreign_key:fk, check_exist N/A N/A",
			skipNextGen: true, // TODO: fix it
		},
		{
			sql: "explain analyze delete from t1 where id>1",
			plan: "Delete_.*" +
				"├─TableReader_.*" +
				"│ └─TableRangeScan_.*" +
				"└─Foreign_Key_Cascade_.* 0 root table:t2 total:.*, foreign_keys:4 foreign_key:fk, on_delete:CASCADE N/A N/A.*" +
				"  └─Delete_.*" +
				"    └─Batch_Point_Get_.*",
			skipNextGen: true, // TODO: fix it
		},
		{
			sql: "explain analyze update t1 set id=id+1 where id = 1",
			plan: "Update_.*" +
				"├─Point_Get_.*" +
				"└─Foreign_Key_Cascade_.* 0 root table:t2 total:.*, foreign_keys:1 foreign_key:fk, on_update:CASCADE N/A N/A.*" +
				"  └─Update_.*" +
				"    ├─Point_Get_.*" +
				"    └─Foreign_Key_Check_.*",
			skipNextGen: true, // TODO: fix it
		},
		{
			sql: "explain analyze insert into t1 values (1) on duplicate key update id = 100",
			plan: "Insert_.*" +
				"└─Foreign_Key_Cascade_.* 0 root table:t2 total:0s foreign_key:fk, on_update:CASCADE N/A N/A",
			skipNextGen: true, // TODO: fix it
		},
		{
			sql: "explain analyze insert into t1 values (2) on duplicate key update id = 100",
			plan: "Insert_.*" +
				"└─Foreign_Key_Cascade_.* 0 root table:t2 total:.*, foreign_keys:1 foreign_key:fk, on_update:CASCADE N/A N/A.*" +
				"  └─Update_.*" +
				"    ├─Point_Get_.*" +
				"    └─Foreign_Key_Check_.* 0 root table:t1 total:.*, check:.*, lock:.*, foreign_keys:1 foreign_key:fk, check_exist N/A N/A",
			skipNextGen: true, // TODO: fix it
		},
		// Test foreign key use index.
		{
			prepare: []string{
				"insert into t3 values (1),(2),(3),(4),(5)",
			},
			sql: "explain analyze insert into t4 values (1),(2),(3);",
			plan: "Insert_.*" +
				"└─Foreign_Key_Check_.* 0 root table:t3, index:idx total:.*, check:.*, lock:.*, foreign_keys:3 foreign_key:fk, check_exist N/A N/A",
			skipNextGen: true, // TODO: fix it
		},
		{
			sql: "explain analyze update t4 set id=id+2 where id >1",
			plan: "Update_.*" +
				"├─IndexReader_.*" +
				"│ └─IndexRangeScan_.*" +
				"└─Foreign_Key_Check_.* 0 root table:t3, index:idx total:.*, check:.*, lock:.*, foreign_keys:2 foreign_key:fk, check_exist N/A N/A",
			skipNextGen: true, // TODO: fix it
		},
		{
			sql: "explain analyze delete from t3 where id in (2,3)",
			plan: "Delete_.*" +
				"├─Batch_Point_Get_.*" +
				"└─Foreign_Key_Check_.* 0 root table:t4, index:idx_id total:.*, check:.*, foreign_keys:2 foreign_key:fk, check_not_exist N/A N/A",
			skipNextGen: true, // TODO: fix it
		},
		{
			prepare: []string{
				"insert into t3 values (2)",
			},
			sql: "explain analyze update t3 set id=id+1 where id = 2",
			plan: "Update_.*" +
				"├─Point_Get_.*" +
				"└─Foreign_Key_Check_.* 0 root table:t4, index:idx_id total:.*, check:.*, foreign_keys:1 foreign_key:fk, check_not_exist N/A N/A",
			skipNextGen: true, // TODO: fix it
		},

		{
			sql: "explain analyze insert into t3 values (2) on duplicate key update id = 100",
			plan: "Insert_.*" +
				"└─Foreign_Key_Check_.* 0 root table:t4, index:idx_id total:0s foreign_key:fk, check_not_exist N/A N/A",
			skipNextGen: true, // TODO: fix it
		},
		{
			sql: "explain analyze insert into t3 values (3) on duplicate key update id = 100",
			plan: "Insert_.*" +
				"└─Foreign_Key_Check_.* 0 root table:t4, index:idx_id total:.*, check:.*, foreign_keys:1 foreign_key:fk, check_not_exist N/A N/A",
			skipNextGen: true, // TODO: fix it
		},
		// Test multi-foreign keys in on table.
		{
			prepare: []string{
				"insert into t5 values (1,1,1),(2,2,2),(3,3,3),(4,4,4),(5,5,5)",
			},
			sql: "explain analyze insert into t6 values (1,1,1)",
			plan: "Insert_.*" +
				"├─Foreign_Key_Check_.* 0 root table:t5 total:.*, check:.*, lock:.*, foreign_keys:1 foreign_key:fk_1, check_exist N/A N/A.*" +
				"├─Foreign_Key_Check_.* 0 root table:t5, index:idx2 total:.*, check:.*, lock:.*, foreign_keys:1 foreign_key:fk_2, check_exist N/A N/A.*" +
				"└─Foreign_Key_Check_.* 0 root table:t5, index:idx3 total:.*, check:.*, lock:.*, foreign_keys:1 foreign_key:fk_3, check_exist N/A N/A",
			skipNextGen: true, // TODO: fix it
		},
		{
			sql: "explain analyze insert ignore into t6 values (1,1,10)",
			plan: "Insert_.* root  time:.* loops:.* prepare:.* check_insert.* fk_check:.*" +
				"├─Foreign_Key_Check.* 0 root table:t5 total:.*, lock:.*, foreign_keys:1 foreign_key:fk_1, check_exist N/A N/A.*" +
				"├─Foreign_Key_Check.* 0 root table:t5, index:idx2 total:.*, lock:.*, foreign_keys:1 foreign_key:fk_2, check_exist N/A N/A.*" +
				"└─Foreign_Key_Check.* 0 root table:t5, index:idx3 total:0s, foreign_keys:1 foreign_key:fk_3, check_exist N/A N/A",
			skipNextGen: true, // TODO: fix it
		},
		{
			sql: "explain analyze update t6 set id=id+1, id3=id2+1 where id = 1",
			plan: "Update_.*" +
				"├─IndexLookUp_.*" +
				"│ ├─IndexRangeScan_.*" +
				"│ └─TableRowIDScan_.*" +
				"├─Foreign_Key_Check_.* 0 root table:t5 total:.*, check:.*, lock:.*, foreign_keys:1 foreign_key:fk_1, check_exist N/A N/A.*" +
				"└─Foreign_Key_Check_.* 0 root table:t5, index:idx3 total:.*, check:.*, lock:.*, foreign_keys:1 foreign_key:fk_3, check_exist N/A N/A",
			skipNextGen: true, // TODO: fix it
		},
		{
			sql: "explain analyze delete from t5 where id in (4,5)",
			plan: "Delete_.*" +
				"├─Batch_Point_Get_.*" +
				"├─Foreign_Key_Check_.* 0 root table:t6, index:idx_id2 total:.*, check:.*, foreign_keys:2 foreign_key:fk_2, check_not_exist N/A N/A.*" +
				"├─Foreign_Key_Cascade_.* 0 root table:t6, index:idx_id total:.*, foreign_keys:2 foreign_key:fk_1, on_delete:SET NULL N/A N/A.*" +
				"│ └─Update_.*" +
				"│   │ ├─IndexRangeScan_.*" +
				"│   │ └─TableRowIDScan_.*" +
				"│   └─Foreign_Key_Check_.* 0 root table:t5 total:0s foreign_key:fk_1, check_exist N/A N/A.*" +
				"└─Foreign_Key_Cascade_.* 0 root table:t6, index:fk_3 total:.*, foreign_keys:2 foreign_key:fk_3, on_delete:CASCADE N/A N/A.*" +
				"  └─Delete_.*" +
				"    └─IndexLookUp_.*" +
				"      ├─IndexRangeScan_.*" +
				"      └─TableRowIDScan_.*",
			skipNextGen: true, // TODO: fix it
		},
		{
			sql: "explain analyze update t5 set id=id+1, id2=id2+1 where id = 3",
			plan: "Update_.*" +
				"├─Point_Get_.*" +
				"├─Foreign_Key_Cascade_.* 0 root table:t6, index:idx_id total:.*, foreign_keys:1 foreign_key:fk_1, on_update:CASCADE N/A N/A.*" +
				"│ └─Update_.*" +
				"│   ├─IndexLookUp_.*" +
				"│   │ ├─IndexRangeScan_.*" +
				"│   │ └─TableRowIDScan_.*" +
				"│   └─Foreign_Key_Check_.* 0 root table:t5 total:0s foreign_key:fk_1, check_exist N/A N/A.*" +
				"└─Foreign_Key_Cascade_.* 0 root table:t6, index:idx_id2 total:.*, foreign_keys:1 foreign_key:fk_2, on_update:CASCADE N/A N/A.*" +
				"  └─Update_.*" +
				"    ├─IndexLookUp_.*" +
				"    │ ├─IndexRangeScan_.*" +
				"    │ └─TableRowIDScan_.*" +
				"    └─Foreign_Key_Check_.* 0 root table:t5, index:idx2 total:0s foreign_key:fk_2, check_exist N/A N/A",
			skipNextGen: true, // TODO: fix it
		},
		{
			prepare: []string{
				"insert into t5 values (10,10,10)",
			},
			sql: "explain analyze update t5 set id=id+1, id2=id2+1, id3=id3+1 where id = 10",
			plan: "Update_.*" +
				"├─Point_Get_.*" +
				"├─Foreign_Key_Check_.* 0 root table:t6, index:fk_3 total:.*, check:.*, foreign_keys:1 foreign_key:.*, check_not_exist N/A N/A.*" +
				"├─Foreign_Key_Cascade_.* 0 root table:t6, index:idx_id total:.*, foreign_keys:1 foreign_key:fk_1, on_update:CASCADE N/A N/A.*" +
				"│ └─Update_.*" +
				"│   ├─IndexLookUp_.*" +
				"│   │ ├─IndexRangeScan_.*" +
				"│   │ └─TableRowIDScan_.*" +
				"│   └─Foreign_Key_Check_.*" +
				"└─Foreign_Key_Cascade_.* 0 root table:t6, index:idx_id2 total:.*, foreign_keys:1 foreign_key:fk_2, on_update:CASCADE N/A N/A.*" +
				"  └─Update_.*" +
				"    ├─IndexLookUp_.*" +
				"    │ ├─IndexRangeScan_.*" +
				"    │ └─TableRowIDScan_.*" +
				"    └─Foreign_Key_Check_.* 0 root table:t5, index:idx2 total:0s foreign_key:fk_2, check_exist N/A N/A",
			skipNextGen: true, // TODO: fix it
		},
		{
			sql: "explain analyze insert into t5 values (1,1,1) on duplicate key update id = 100, id3=100",
			plan: "Insert_.*" +
				"├─Foreign_Key_Check_.* 0 root table:t6, index:fk_3 total:.*, check:.*, foreign_keys:1 foreign_key:fk_3, check_not_exist N/A N/A.*" +
				"└─Foreign_Key_Cascade_.* 0 root table:t6, index:idx_id total:.*, foreign_keys:1 foreign_key:fk_1, on_update:CASCADE N/A N/A.*" +
				"  └─Update_.*" +
				"    ├─IndexLookUp_.*" +
				"    │ ├─IndexRangeScan_.*" +
				"    │ └─TableRowIDScan_.*" +
				"    └─Foreign_Key_Check_.* 0 root table:t5 total:0s foreign_key:fk_1, check_exist N/A N/A",
			skipNextGen: true, // TODO: fix it
		},
		{
			prepare: []string{
				"insert into t7 values(0,0),(1,0),(2,1),(3,2),(4,3),(5,4),(6,5),(7,6),(8,7),(9,8),(10,9),(11,10),(12,11),(13,12),(14,13);",
			},
			sql: "explain analyze delete from t7 where id = 0;",
			plan: "Delete_.*" +
				"├─Point_Get_.*" +
				"└─Foreign_Key_Cascade_.* 0 root table:t7, index:pid total:.* foreign_keys:1 foreign_key:fk_1, on_delete:CASCADE.*" +
				"  └─Delete_.*" +
				"    ├─UnionScan_.*" +
				"    │ └─IndexReader_.*" +
				"    │   └─IndexRangeScan_.*" +
				"    └─Foreign_Key_Cascade_.* 0 root table:t7, index:pid total:.* foreign_keys:1 foreign_key:fk_1, on_delete:CASCADE.*" +
				"      └─Delete_.*" +
				"        ├─UnionScan_.*" +
				"        │ └─IndexReader_.*" +
				"        │   └─IndexRangeScan_.*" +
				"        └─Foreign_Key_Cascade_.* 0 root table:t7, index:pid total:.*, foreign_keys:1 foreign_key:fk_1, on_delete:CASCADE.*" +
				"          └─Delete_.*" +
				"            ├─UnionScan_.*" +
				"            │ └─IndexReader_.*" +
				"            │   └─IndexRangeScan_.*" +
				"            └─Foreign_Key_Cascade_.* 0 root table:t7, index:pid total:.*, foreign_keys:1 foreign_key:fk_1, on_delete:CASCADE.*" +
				"              └─Delete_.*" +
				"                ├─UnionScan_.*" +
				"                │ └─IndexReader_.*" +
				"                │   └─IndexRangeScan_.*" +
				"                └─Foreign_Key_Cascade_.* 0 root table:t7, index:pid total:.*, foreign_keys:1 foreign_key:fk_1, on_delete:CASCADE.*" +
				"                  └─Delete_.*" +
				"                    ├─UnionScan_.*" +
				"                    │ └─IndexReader_.*" +
				"                    │   └─IndexRangeScan_.*" +
				"                    └─Foreign_Key_Cascade_.* 0 root table:t7, index:pid total:.*, foreign_keys:1 foreign_key:fk_1, on_delete:CASCADE.*" +
				"                      └─Delete_.*" +
				"                        ├─UnionScan_.*" +
				"                        │ └─IndexReader_.*" +
				"                        │   └─IndexRangeScan_.*" +
				"                        └─Foreign_Key_Cascade_.* 0 root table:t7, index:pid total:.*, foreign_keys:1 foreign_key:fk_1, on_delete:CASCADE.*" +
				"                          └─Delete_.*" +
				"                            ├─UnionScan_.*" +
				"                            │ └─IndexReader_.*" +
				"                            │   └─IndexRangeScan_.*" +
				"                            └─Foreign_Key_Cascade_.* 0 root table:t7, index:pid total:.*, foreign_keys:1 foreign_key:fk_1, on_delete:CASCADE.*" +
				"                              └─Delete_.*" +
				"                                ├─UnionScan_.*" +
				"                                │ └─IndexReader_.*" +
				"                                │   └─IndexRangeScan_.*" +
				"                                └─Foreign_Key_Cascade_.* 0 root table:t7, index:pid total:.*, foreign_keys:1 foreign_key:fk_1, on_delete:CASCADE.*" +
				"                                  └─Delete_.*" +
				"                                    ├─UnionScan_.*" +
				"                                    │ └─IndexReader_.*" +
				"                                    │   └─IndexRangeScan_.*" +
				"                                    └─Foreign_Key_Cascade_.* 0 root table:t7, index:pid total:.*, foreign_keys:1 foreign_key:fk_1, on_delete:CASCADE.*" +
				"                                      └─Delete_.*" +
				"                                        ├─UnionScan_.*" +
				"                                        │ └─IndexReader_.*" +
				"                                        │   └─IndexRangeScan_.*" +
				"                                        └─Foreign_Key_Cascade_.* 0 root table:t7, index:pid total:.*, foreign_keys:1 foreign_key:fk_1, on_delete:CASCADE.*" +
				"                                          └─Delete_.*" +
				"                                            ├─UnionScan_.*" +
				"                                            │ └─IndexReader_.*" +
				"                                            │   └─IndexRangeScan_.*" +
				"                                            └─Foreign_Key_Cascade_.* 0 root table:t7, index:pid total:.*, foreign_keys:1 foreign_key:fk_1, on_delete:CASCADE.*" +
				"                                              └─Delete_.*" +
				"                                                ├─UnionScan_.*" +
				"                                                │ └─IndexReader_.*" +
				"                                                │   └─IndexRangeScan_.*" +
				"                                                └─Foreign_Key_Cascade_.* 0 root table:t7, index:pid total:.*, foreign_keys:1 foreign_key:fk_1, on_delete:CASCADE.*" +
				"                                                  └─Delete_.*" +
				"                                                    ├─UnionScan_.*" +
				"                                                    │ └─IndexReader_.*" +
				"                                                    │   └─IndexRangeScan_.*" +
				"                                                    └─Foreign_Key_Cascade_.* 0 root table:t7, index:pid total:.*, foreign_keys:1 foreign_key:fk_1, on_delete:CASCADE.*" +
				"                                                      └─Delete_.*" +
				"                                                        ├─UnionScan_.*" +
				"                                                        │ └─IndexReader_.*" +
				"                                                        │   └─IndexRangeScan_.*" +
				"                                                        └─Foreign_Key_Cascade_.* 0 root table:t7, index:pid total:.*, foreign_keys:1 foreign_key:fk_1, on_delete:CASCADE.*" +
				"                                                          └─Delete_.*" +
				"                                                            ├─UnionScan_.*" +
				"                                                            │ └─IndexReader_.*" +
				"                                                            │   └─IndexRangeScan_.*" +
				"                                                            └─Foreign_Key_Cascade_.* 0 root table:t7, index:pid total:0s foreign_key:fk_1, on_delete:CASCADE.*",
			skipNextGen: true, // TODO: fix it
		},
	}
	for _, ca := range cases {
		for _, sql := range ca.prepare {
			tk.MustExec(sql)
		}
		res := tk.MustQuery(ca.sql)
		explain := getExplainResult(res)
		if kerneltype.IsNextGen() && ca.skipNextGen {
			continue
		}
		if kerneltype.IsNextGen() && ca.nextGen != "" {
			require.Regexp(t, ca.nextGen, explain, ca.sql)
		} else {
			require.Regexp(t, ca.plan, explain, ca.sql)
		}
	}
}

func TestForeignKeyRuntimeStats(t *testing.T) {
	checkStats := executor.FKCheckRuntimeStats{
		Total: time.Second * 3,
		Check: time.Second * 2,
		Lock:  time.Second,
		Keys:  10,
	}
	require.Equal(t, "total:3s, check:2s, lock:1s, foreign_keys:10", checkStats.String())
	checkStats.Merge(checkStats.Clone())
	require.Equal(t, "total:6s, check:4s, lock:2s, foreign_keys:20", checkStats.String())
	cascadeStats := executor.FKCascadeRuntimeStats{
		Total: time.Second,
		Keys:  10,
	}
	require.Equal(t, "total:1s, foreign_keys:10", cascadeStats.String())
	cascadeStats.Merge(cascadeStats.Clone())
	require.Equal(t, "total:2s, foreign_keys:20", cascadeStats.String())
}

func TestPrivilegeCheckInForeignKeyCascade(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("use test")
	tk.MustExec("create table t1 (id int key);")
	tk.MustExec("create table t2 (id int key, foreign key fk (id) references t1(id) ON DELETE CASCADE ON UPDATE CASCADE);")
	tk.MustExec("insert into t1 values (1), (2), (3);")
	cases := []struct {
		prepares []string
		sql      string
		err      error
		t1Rows   []string
		t2Rows   []string
	}{
		{
			prepares: []string{"grant insert on test.t2 to 'u1'@'%';"},
			sql:      "insert into t2 values (1), (2), (3);",
			t1Rows:   []string{"1", "2", "3"},
			t2Rows:   []string{"1", "2", "3"},
		},
		{
			prepares: []string{"grant select, delete on test.t1 to 'u1'@'%';"},
			sql:      "delete from t1 where id=1;",
			t1Rows:   []string{"2", "3"},
			t2Rows:   []string{"2", "3"},
		},
		{
			prepares: []string{"grant select, update on test.t1 to 'u1'@'%';"},
			sql:      "update t1 set id=id+10 where id=2;",
			t1Rows:   []string{"3", "12"},
			t2Rows:   []string{"3", "12"},
		},
	}
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	tk2.MustExec("set @@foreign_key_checks=1")
	for _, ca := range cases {
		tk.MustExec("drop user if exists 'u1'@'%'")
		tk.MustExec("create user 'u1'@'%' identified by '';")
		for _, sql := range ca.prepares {
			tk.MustExec(sql)
		}
		err := tk2.Session().Auth(&auth.UserIdentity{Username: "u1", Hostname: "localhost", CurrentUser: true, AuthUsername: "u1", AuthHostname: "%"}, nil, []byte("012345678901234567890"), nil)
		require.NoError(t, err)
		if ca.err == nil {
			tk2.MustExec(ca.sql)
		} else {
			err = tk2.ExecToErr(ca.sql)
			require.Error(t, err)
		}
		tk.MustQuery("select * from t1 order by id").Check(testkit.Rows(ca.t1Rows...))
		tk.MustQuery("select * from t2 order by id").Check(testkit.Rows(ca.t2Rows...))
	}
}

func TestForeignKeyIssue39732(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_stmt_summary=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("use test")
	tk.MustExec("create user 'u1'@'%' identified by '';")
	tk.MustExec("GRANT ALL PRIVILEGES ON *.* TO 'u1'@'%'")
	err := tk.Session().Auth(&auth.UserIdentity{Username: "u1", Hostname: "localhost", CurrentUser: true, AuthUsername: "u1", AuthHostname: "%"}, nil, []byte("012345678901234567890"), nil)
	require.NoError(t, err)
	tk.MustExec("create table t1 (id int key, leader int,  index(leader), foreign key (leader) references t1(id) ON DELETE CASCADE);")
	tk.MustExec("insert into t1 values (1, null), (10, 1), (11, 1), (20, 10)")
	tk.MustExec(`prepare stmt1 from 'delete from t1 where id = ?';`)
	tk.MustExec(`set @a = 1;`)
	tk.MustExec("execute stmt1 using @a;")
	tk.MustQuery("select * from t1 order by id").Check(testkit.Rows())
}

func TestForeignKeyOnReplaceIntoChildTable(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("use test")
	tk.MustExec("create table t_data (id int, a int, b int)")
	tk.MustExec("insert into t_data (id, a, b) values (1, 1, 1), (2, 2, 2);")
	for _, ca := range foreignKeyTestCase1 {
		tk.MustExec("drop table if exists t2;")
		tk.MustExec("drop table if exists t1;")
		for _, sql := range ca.prepareSQLs {
			tk.MustExec(sql)
		}
		tk.MustExec("replace into t1 (id, a, b) values (1, 1, 1);")
		tk.MustExec("replace into t2 (id, a, b) values (1, 1, 1)")
		tk.MustGetDBError("replace into t1 (id, a, b) values (1, 2, 3);", plannererrors.ErrRowIsReferenced2)
		if !ca.notNull {
			tk.MustExec("replace into t2 (id, a, b) values (2, null, 1)")
			tk.MustExec("replace into t2 (id, a, b) values (3, 1, null)")
			tk.MustExec("replace into t2 (id, a, b) values (4, null, null)")
		}
		tk.MustGetDBError("replace into t2 (id, a, b) values (5, 1, 0);", plannererrors.ErrNoReferencedRow2)
		tk.MustGetDBError("replace into t2 (id, a, b) values (6, 0, 1);", plannererrors.ErrNoReferencedRow2)
		tk.MustGetDBError("replace into t2 (id, a, b) values (7, 2, 2);", plannererrors.ErrNoReferencedRow2)
		// Test replace into from select.
		tk.MustExec("delete from t2")
		tk.MustExec("replace into t2 (id, a, b) select id, a, b from t_data where t_data.id=1")
		tk.MustGetDBError("replace into t2 (id, a, b) select id, a, b from t_data where t_data.id=2", plannererrors.ErrNoReferencedRow2)

		// Test in txn
		tk.MustExec("delete from t2")
		tk.MustExec("begin")
		tk.MustExec("delete from t1 where a=1")
		tk.MustGetDBError("replace into t2 (id, a, b) values (1, 1, 1)", plannererrors.ErrNoReferencedRow2)
		tk.MustExec("replace into t1 (id, a, b) values (2, 2, 2)")
		tk.MustExec("replace into t2 (id, a, b) values (2, 2, 2)")
		tk.MustGetDBError("replace into t1 (id, a, b) values (2, 2, 3);", plannererrors.ErrRowIsReferenced2)
		tk.MustExec("rollback")
		tk.MustQuery("select id, a, b from t1 order by id").Check(testkit.Rows("1 1 1"))
		tk.MustQuery("select id, a, b from t2 order by id").Check(testkit.Rows())
	}

	// Case-10: test primary key is handle and contain foreign key column, and foreign key column has default value.
	tk.MustExec("drop table if exists t2;")
	tk.MustExec("drop table if exists t1;")
	tk.MustExec("set @@tidb_enable_clustered_index=0;")
	tk.MustExec("create table t1 (id int,a int, primary key(id));")
	tk.MustExec("create table t2 (id int key,a int not null default 0, index (a), foreign key fk(a) references t1(id));")
	tk.MustExec("replace into t1 values (1, 1);")
	tk.MustExec("replace into t2 values (1, 1);")
	tk.MustGetDBError("replace into t2 (id) values (10);", plannererrors.ErrNoReferencedRow2)
	tk.MustGetDBError("replace into t2 values (3, 2);", plannererrors.ErrNoReferencedRow2)

	// Case-11: test primary key is handle and contain foreign key column, and foreign key column doesn't have default value.
	tk.MustExec("drop table if exists t2;")
	tk.MustExec("create table t2 (id int key,a int, index (a), foreign key fk(a) references t1(id));")
	tk.MustExec("replace into t2 values (1, 1);")
	tk.MustExec("replace into t2 (id) values (10);")
	tk.MustGetDBError("replace into t2 values (3, 2);", plannererrors.ErrNoReferencedRow2)
}

func TestForeignKeyLargeTxnErr(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("use test")
	tk.MustExec("create table t1 (id int auto_increment key, pid int, name varchar(200), index(pid));")
	tk.MustExec("insert into t1 (name) values ('abcdefghijklmnopqrstuvwxyz1234567890abcdefghijklmnopqrstuvwxyz1234567890abcdefghijklmnopqrstuvwxyz1234567890abcdefghijklmnopqrstuvwxyz1234567890abcdefghijklmnopqrstuvwxyz1234567890');")
	for range 8 {
		tk.MustExec("insert into t1 (name) select name from t1;")
	}
	tk.MustQuery("select count(*) from t1").Check(testkit.Rows("256"))
	tk.MustExec("update t1 set pid=1 where id>1")
	tk.MustExec("alter table t1 add foreign key (pid) references t1 (id) on update cascade")
	originLimit := kv.TxnTotalSizeLimit.Load()
	defer func() {
		kv.TxnTotalSizeLimit.Store(originLimit)
	}()
	// Set the limitation to a small value, make it easier to reach the limitation.
	kv.TxnTotalSizeLimit.Store(10240)
	tk.MustQuery("select sum(id) from t1").Check(testkit.Rows("32896"))
	// foreign key cascade behaviour will cause ErrTxnTooLarge.
	tk.MustGetDBError("update t1 set id=id+100000 where id=1", kv.ErrTxnTooLarge)
	tk.MustQuery("select sum(id) from t1").Check(testkit.Rows("32896"))
	tk.MustGetDBError("update t1 set id=id+100000 where id=1", kv.ErrTxnTooLarge)
	tk.MustQuery("select id,pid from t1 where id<3 order by id").Check(testkit.Rows("1 <nil>", "2 1"))
	tk.MustExec("set @@foreign_key_checks=0")
	tk.MustExec("update t1 set id=id+100000 where id=1")
	tk.MustQuery("select id,pid from t1 where id<3 or pid is null order by id").Check(testkit.Rows("2 1", "100001 <nil>"))
}

func TestForeignKeyAndLockView(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t1 (id int key)")
	tk.MustExec("create table t2 (id int key, foreign key (id) references t1(id) ON DELETE CASCADE ON UPDATE CASCADE)")
	tk.MustExec("insert into t1 values (1)")
	tk.MustExec("insert into t2 values (1)")
	tk.MustExec("begin pessimistic")
	tk.MustExec("set @@foreign_key_checks=0")
	tk.MustExec("update t2 set id=2")

	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("set @@foreign_key_checks=1")
	tk2.MustExec("use test")
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		tk2.MustExec("begin pessimistic")
		tk2.MustExec("update t1 set id=2 where id=1")
		tk2.MustExec("commit")
	}()
	time.Sleep(time.Millisecond * 200)
	_, digest := parser.NormalizeDigest("update t1 set id=2 where id=1")
	tk.MustQuery("select CURRENT_SQL_DIGEST from information_schema.tidb_trx where state='LockWaiting' and db='test'").Check(testkit.Rows(digest.String()))
	tk.MustGetErrMsg("update t1 set id=2", "[executor:1213]Deadlock found when trying to get lock; try restarting transaction")
	wg.Wait()
}

func TestFKBuild(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("use test")
	tk.MustExec("create table t1 (id int key);")
	tk.MustExec("create table t2 (id int key, foreign key fk (id) references t1(id) ON DELETE CASCADE ON UPDATE CASCADE);")

	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/infoschema/issyncer/MockTryLoadDiffError", `return("renametable")`)

	tk.MustExec("rename table t1 to t3;")
	tk.MustExec("insert into test.t3 values (1)")
	tk.MustExec("insert into test.t2 values (1)")
	tk.MustExec("delete from test.t3")
	tk.MustQuery("select * from test.t2").Check(testkit.Rows())
}

func TestLockKeysInDML(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t1 (id int primary key);")
	tk.MustExec("create table t2 (id int primary key, foreign key fk (id) references t1(id));")

	tk.MustExec("insert into t1 values (1)")
	tk.MustExec("BEGIN")
	tk.MustExec("INSERT INTO t2 VALUES (1)")
	var wg sync.WaitGroup
	var tk2CommitTime time.Time
	tk2StartTime := time.Now()
	wg.Add(1)
	go func() {
		defer wg.Done()
		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("use test")
		tk2.MustExec("BEGIN")
		require.NotNil(t, tk2.ExecToErr("UPDATE t1 SET id = 2 WHERE id = 1"))
		tk2.MustExec("COMMIT")
		tk2CommitTime = time.Now()
	}()
	sleepDuration := 500 * time.Millisecond
	time.Sleep(sleepDuration)
	tk.MustExec("COMMIT")
	wg.Wait()
	tk.MustQuery("SELECT * FROM t2").Check(testkit.Rows("1"))
	require.Greater(t, tk2CommitTime.Sub(tk2StartTime), sleepDuration)
	tk.MustQuery("SELECT * FROM t1").Check(testkit.Rows("1"))
	tk.MustQuery("SELECT * FROM t2").Check(testkit.Rows("1"))
}

func TestLockKeysInInsertIgnore(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t1 (id int primary key);")
	tk.MustExec("create table t2 (id int primary key, foreign key fk (id) references t1(id));")
	tk.MustExec("insert into t1 values (1)")

	tk.MustExec("BEGIN")
	tk.MustExec("INSERT IGNORE INTO t2 VALUES (1)")

	var wg sync.WaitGroup
	var tk2CommitTime time.Time
	tk2StartTime := time.Now()
	wg.Add(1)
	go func() {
		defer wg.Done()

		tk2 := testkit.NewTestKit(t, store)
		// unistore has a bug to handle the fair locking mechanism. We need to disable it to pass this test.
		// Ref: https://github.com/pingcap/tidb/issues/56663
		tk2.MustExec("set tidb_pessimistic_txn_fair_locking = 'OFF'")
		tk2.MustExec("use test")
		tk2.MustExec("BEGIN")
		require.NotNil(t, tk2.ExecToErr("UPDATE t1 SET id = 2 WHERE id = 1"))
		tk2.MustExec("COMMIT")
		tk2CommitTime = time.Now()
	}()

	sleepDuration := 500 * time.Millisecond
	time.Sleep(sleepDuration)
	tk.MustExec("COMMIT")
	wg.Wait()

	require.Greater(t, tk2CommitTime.Sub(tk2StartTime), sleepDuration)
	tk.MustQuery("SELECT * FROM t1").Check(testkit.Rows("1"))
	tk.MustQuery("SELECT * FROM t2").Check(testkit.Rows("1"))
}

func TestForeignKeyOnUpdateUnchangedKey(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("use test")

	// Case 1: Reproducer for issue #74595 - single-column PK with ON UPDATE SET NULL.
	tk.MustExec("create table fk_sn_p (id int primary key, v int)")
	tk.MustExec("create table fk_sn_c (id int primary key, pid int, " +
		"foreign key (pid) references fk_sn_p(id) on update set null)")
	tk.MustExec("insert into fk_sn_p values (1, 10), (2, 20)")
	tk.MustExec("insert into fk_sn_c values (100, 1), (200, 2)")

	// Parent key id is assigned its unchanged value (1 -> 1); ON UPDATE SET NULL must not fire.
	res := tk.MustQuery("explain analyze update fk_sn_p set id = 1, v = 20 where id = 1")
	explain := getExplainResult(res)
	require.Contains(t, explain, "Foreign_Key_Cascade")
	require.Contains(t, explain, "total:0s")
	require.NotContains(t, explain, "foreign_keys:")
	tk.MustQuery("select * from fk_sn_p order by id").Check(testkit.Rows("1 20", "2 20"))
	tk.MustQuery("select * from fk_sn_c order by id").Check(testkit.Rows("100 1", "200 2"))

	// When the parent key actually changes, ON UPDATE SET NULL must still fire.
	tk.MustExec("update fk_sn_p set id = 10, v = 30 where id = 1")
	tk.MustQuery("select * from fk_sn_p order by id").Check(testkit.Rows("2 20", "10 30"))
	tk.MustQuery("select * from fk_sn_c order by id").Check(testkit.Rows("100 <nil>", "200 2"))

	// Case 2: Multi-row UPDATE mixing unchanged and changed parent keys (SET NULL & CASCADE).
	tk.MustExec("drop table if exists fk_c_sn, fk_c_cas, fk_p")
	tk.MustExec("create table fk_p (id int primary key, v int)")
	tk.MustExec("create table fk_c_sn (id int primary key, pid int, " +
		"foreign key (pid) references fk_p(id) on update set null)")
	tk.MustExec("create table fk_c_cas (id int primary key, pid int, " +
		"foreign key (pid) references fk_p(id) on update cascade)")
	tk.MustExec("insert into fk_p values (1, 10), (2, 20), (3, 30)")
	tk.MustExec("insert into fk_c_sn values (101, 1), (102, 2), (103, 3)")
	tk.MustExec("insert into fk_c_cas values (201, 1), (202, 2), (203, 3)")

	tk.MustExec("update fk_p set id = case when id = 2 then 20 else id end, v = v + 100")
	tk.MustQuery("select * from fk_p order by id").Check(testkit.Rows("1 110", "3 130", "20 120"))
	tk.MustQuery("select * from fk_c_sn order by id").Check(testkit.Rows("101 1", "102 <nil>", "103 3"))
	tk.MustQuery("select * from fk_c_cas order by id").Check(testkit.Rows("201 1", "202 20", "203 3"))

	// Case 3: Composite foreign key (both unchanged, partial change, to NULL, from NULL).
	tk.MustExec("drop table if exists fk_comp_sn, fk_comp_cas, fk_comp_p")
	tk.MustExec("create table fk_comp_p (id int primary key, a int, b int, v int, unique index idx_ab(a, b))")
	tk.MustExec("create table fk_comp_sn (id int primary key, a int, b int, " +
		"foreign key (a, b) references fk_comp_p(a, b) on update set null)")
	tk.MustExec("create table fk_comp_cas (id int primary key, a int, b int, " +
		"foreign key (a, b) references fk_comp_p(a, b) on update cascade)")
	tk.MustExec("insert into fk_comp_p values (1, 1, 2, 10), (2, 3, null, 20)")
	tk.MustExec("insert into fk_comp_sn values (100, 1, 2), (101, 3, null)")
	tk.MustExec("insert into fk_comp_cas values (200, 1, 2), (201, 3, null)")

	// Both FK columns unchanged.
	tk.MustExec("update fk_comp_p set a = 1, b = 2, v = 11 where id = 1")
	tk.MustQuery("select * from fk_comp_sn order by id").Check(testkit.Rows("100 1 2", "101 3 <nil>"))
	tk.MustQuery("select * from fk_comp_cas order by id").Check(testkit.Rows("200 1 2", "201 3 <nil>"))

	// Old FK value contains NULL -> no cascade when updated to non-NULL.
	tk.MustExec("update fk_comp_p set a = 3, b = 4, v = 21 where id = 2")
	tk.MustQuery("select * from fk_comp_sn order by id").Check(testkit.Rows("100 1 2", "101 3 <nil>"))
	tk.MustQuery("select * from fk_comp_cas order by id").Check(testkit.Rows("200 1 2", "201 3 <nil>"))

	// One FK column changed -> both SET NULL and CASCADE must fire.
	tk.MustExec("update fk_comp_p set a = 1, b = 5, v = 12 where id = 1")
	tk.MustQuery("select * from fk_comp_sn order by id").Check(testkit.Rows("100 <nil> <nil>", "101 3 <nil>"))
	tk.MustQuery("select * from fk_comp_cas order by id").Check(testkit.Rows("200 1 5", "201 3 <nil>"))

	// One FK column changed to NULL -> CASCADE updates child column to NULL.
	tk.MustExec("update fk_comp_p set a = 1, b = null, v = 13 where id = 1")
	tk.MustQuery("select * from fk_comp_cas order by id").Check(testkit.Rows("200 1 <nil>", "201 3 <nil>"))

	// Case 4: INSERT ... ON DUPLICATE KEY UPDATE with unchanged vs changed parent key.
	tk.MustExec("drop table if exists fk_dup_sn, fk_dup_cas, fk_dup_p")
	tk.MustExec("create table fk_dup_p (id int primary key, v int)")
	tk.MustExec("create table fk_dup_sn (id int primary key, pid int, " +
		"foreign key (pid) references fk_dup_p(id) on update set null)")
	tk.MustExec("create table fk_dup_cas (id int primary key, pid int, " +
		"foreign key (pid) references fk_dup_p(id) on update cascade)")
	tk.MustExec("insert into fk_dup_p values (1, 10)")
	tk.MustExec("insert into fk_dup_sn values (100, 1)")
	tk.MustExec("insert into fk_dup_cas values (200, 1)")

	tk.MustExec("insert into fk_dup_p values (1, 99) on duplicate key update id = 1, v = 20")
	tk.MustQuery("select * from fk_dup_p").Check(testkit.Rows("1 20"))
	tk.MustQuery("select * from fk_dup_sn").Check(testkit.Rows("100 1"))
	tk.MustQuery("select * from fk_dup_cas").Check(testkit.Rows("200 1"))

	tk.MustExec("insert into fk_dup_p values (1, 99) on duplicate key update id = 2, v = 30")
	tk.MustQuery("select * from fk_dup_p").Check(testkit.Rows("2 30"))
	tk.MustQuery("select * from fk_dup_sn").Check(testkit.Rows("100 <nil>"))
	tk.MustQuery("select * from fk_dup_cas").Check(testkit.Rows("200 2"))

	// Case 5: Case-insensitive collation (utf8mb4_general_ci) & PAD SPACE (utf8mb4_bin).
	// Unchanged byte value ('a' -> 'a') must not trigger cascade/set-null even when child holds 'A',
	// while byte-distinct collation-equal changes ('a' -> 'A', 'a' -> 'a ') must trigger, matching MySQL.
	tk.MustExec("drop table if exists fk_ci_sn, fk_ci_cas, fk_ci_p")
	tk.MustExec("create table fk_ci_p (k varchar(10) collate utf8mb4_general_ci primary key, v int)")
	tk.MustExec("create table fk_ci_sn (id int primary key, pk varchar(10) collate utf8mb4_general_ci, " +
		"foreign key (pk) references fk_ci_p(k) on update set null)")
	tk.MustExec("create table fk_ci_cas (id int primary key, pk varchar(10) collate utf8mb4_general_ci, " +
		"foreign key (pk) references fk_ci_p(k) on update cascade)")
	tk.MustExec("insert into fk_ci_p values ('a', 1)")
	tk.MustExec("insert into fk_ci_sn values (1, 'A')")
	tk.MustExec("insert into fk_ci_cas values (1, 'A')")

	// Byte-identical parent key ('a' -> 'a'): neither SET NULL nor CASCADE fires.
	tk.MustExec("update fk_ci_p set k = 'a', v = 2 where k = 'a'")
	tk.MustQuery("select * from fk_ci_p").Check(testkit.Rows("a 2"))
	tk.MustQuery("select * from fk_ci_sn").Check(testkit.Rows("1 A"))
	tk.MustQuery("select * from fk_ci_cas").Check(testkit.Rows("1 A"))

	// Reset child cascade row to 'a', then update parent 'a' -> 'A': both must fire.
	tk.MustExec("update fk_ci_cas set pk = 'a' where id = 1")
	tk.MustExec("update fk_ci_p set k = 'A', v = 3 where k = 'a'")
	tk.MustQuery("select * from fk_ci_p").Check(testkit.Rows("A 3"))
	tk.MustQuery("select * from fk_ci_sn").Check(testkit.Rows("1 <nil>"))
	tk.MustQuery("select * from fk_ci_cas").Check(testkit.Rows("1 A"))

	// PAD SPACE collation (utf8mb4_bin): 'a' -> 'a' skips, 'a' -> 'a ' triggers.
	tk.MustExec("drop table if exists fk_bin_sn, fk_bin_cas, fk_bin_p")
	tk.MustExec("create table fk_bin_p (k varchar(10) collate utf8mb4_bin primary key, v int)")
	tk.MustExec("create table fk_bin_sn (id int primary key, pk varchar(10) collate utf8mb4_bin, " +
		"foreign key (pk) references fk_bin_p(k) on update set null)")
	tk.MustExec("create table fk_bin_cas (id int primary key, pk varchar(10) collate utf8mb4_bin, " +
		"foreign key (pk) references fk_bin_p(k) on update cascade)")
	tk.MustExec("insert into fk_bin_p values ('a', 1)")
	tk.MustExec("insert into fk_bin_sn values (1, 'a')")
	tk.MustExec("insert into fk_bin_cas values (1, 'a')")

	tk.MustExec("update fk_bin_p set k = 'a', v = 2 where k = 'a'")
	tk.MustQuery("select id, hex(pk) from fk_bin_sn").Check(testkit.Rows("1 61"))
	tk.MustQuery("select id, hex(pk) from fk_bin_cas").Check(testkit.Rows("1 61"))

	tk.MustExec("update fk_bin_p set k = 'a ', v = 3 where k = 'a'")
	tk.MustQuery("select id, hex(pk) from fk_bin_sn").Check(testkit.Rows("1 <nil>"))
	tk.MustQuery("select id, hex(pk) from fk_bin_cas").Check(testkit.Rows("1 6120"))

	// Case 6: Non-unique parent index - unchanged row must not pollute dedup set for subsequent changed row.
	tk.MustExec("drop table if exists fk_nu_sn, fk_nu_p")
	tk.MustExec("create table fk_nu_p (id int primary key, k int, v int, index(k))")
	tk.MustExec("create table fk_nu_sn (id int primary key, pk int, " +
		"foreign key (pk) references fk_nu_p(k) on update set null)")
	tk.MustExec("insert into fk_nu_p values (1, 10, 1), (2, 10, 2)")
	tk.MustExec("insert into fk_nu_sn values (100, 10)")

	// Both parent rows keep k=10 -> child stays 10.
	tk.MustExec("update fk_nu_p set k = 10, v = v + 10")
	tk.MustQuery("select * from fk_nu_sn").Check(testkit.Rows("100 10"))

	// Row 1 keeps k=10 while row 2 changes k=10 -> 20 -> row 2's change must still be processed.
	tk.MustExec("update fk_nu_p set k = case when id = 1 then 10 else 20 end, v = v + 10")
	tk.MustQuery("select * from fk_nu_p order by id").Check(testkit.Rows("1 10 21", "2 20 22"))
	tk.MustQuery("select * from fk_nu_sn").Check(testkit.Rows("100 <nil>"))

	// Case 7: Self-referencing foreign key with ON UPDATE SET NULL.
	tk.MustExec("drop table if exists fk_self")
	tk.MustExec("create table fk_self (id int primary key, pid int, v int, index(pid), " +
		"foreign key (pid) references fk_self(id) on update set null)")
	tk.MustExec("insert into fk_self values (1, null, 10), (2, 1, 20)")

	tk.MustExec("update fk_self set id = 1, v = 100 where id = 1")
	tk.MustQuery("select * from fk_self order by id").Check(testkit.Rows("1 <nil> 100", "2 1 20"))

	tk.MustExec("update fk_self set id = 10, v = 200 where id = 1")
	tk.MustQuery("select * from fk_self order by id").Check(testkit.Rows("2 <nil> 20", "10 <nil> 200"))

	// Case 8: Stored generated column referenced by FK with ON UPDATE SET NULL.
	tk.MustExec("drop table if exists fk_gen_c, fk_gen_p")
	tk.MustExec("create table fk_gen_p (id int primary key, a json, " +
		"b int generated always as (a->'$.id') stored, unique index(b))")
	tk.MustExec("create table fk_gen_c (id int primary key, pb int, " +
		"foreign key (pb) references fk_gen_p(b) on update set null)")
	tk.MustExec(`insert into fk_gen_p (id, a) values (1, '{"id": 1, "x": 10}')`)
	tk.MustExec("insert into fk_gen_c values (100, 1)")

	// Generated FK column b remains 1 -> child stays 1.
	tk.MustExec(`update fk_gen_p set a = '{"id": 1, "x": 20}' where id = 1`)
	tk.MustQuery("select id, b from fk_gen_p").Check(testkit.Rows("1 1"))
	tk.MustQuery("select * from fk_gen_c").Check(testkit.Rows("100 1"))

	// Generated FK column b changes 1 -> 2 -> child becomes NULL.
	tk.MustExec(`update fk_gen_p set a = '{"id": 2, "x": 20}' where id = 1`)
	tk.MustQuery("select id, b from fk_gen_p").Check(testkit.Rows("1 2"))
	tk.MustQuery("select * from fk_gen_c").Check(testkit.Rows("100 <nil>"))

	// Case 9: Cascading chain (CASCADE -> SET NULL) with unchanged parent key inside a transaction.
	tk.MustExec("drop table if exists fk_chain_3, fk_chain_2, fk_chain_1")
	tk.MustExec("create table fk_chain_1 (id int primary key, v int)")
	tk.MustExec("create table fk_chain_2 (id int primary key, " +
		"foreign key (id) references fk_chain_1(id) on update cascade)")
	tk.MustExec("create table fk_chain_3 (id int primary key, pid int, " +
		"foreign key (pid) references fk_chain_2(id) on update set null)")
	tk.MustExec("insert into fk_chain_1 values (1, 10)")
	tk.MustExec("insert into fk_chain_2 values (1)")
	tk.MustExec("insert into fk_chain_3 values (100, 1)")

	tk.MustExec("begin")
	res = tk.MustQuery("explain analyze update fk_chain_1 set id = 1, v = 20 where id = 1")
	explain = getExplainResult(res)
	require.Contains(t, explain, "Foreign_Key_Cascade")
	require.Contains(t, explain, "total:0s")
	require.NotContains(t, explain, "foreign_keys:")
	tk.MustQuery("select * from fk_chain_1").Check(testkit.Rows("1 20"))
	tk.MustQuery("select * from fk_chain_2").Check(testkit.Rows("1"))
	tk.MustQuery("select * from fk_chain_3").Check(testkit.Rows("100 1"))
	tk.MustExec("commit")
	tk.MustQuery("select * from fk_chain_3").Check(testkit.Rows("100 1"))
}

func TestForeignKeyParentNameUsedByTemporaryTable(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table parent (id int primary key, v int)")
	tk.MustExec("create table child_cascade (id int primary key, pid int, foreign key (pid) references parent(id) on delete cascade on update cascade)")
	tk.MustExec("create table child_set_null (id int primary key, pid int, foreign key (pid) references parent(id) on delete set null on update set null)")
	tk.MustExec("create table child_restrict (id int primary key, pid int, foreign key (pid) references parent(id))")
	tk.MustExec("insert into parent values (1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6), (7, 7)")
	tk.MustExec("insert into child_cascade values (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)")
	tk.MustExec("insert into child_set_null values (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)")
	tk.MustExec("insert into child_restrict values (6, 6)")

	checkChildren := func() {
		tk.MustQuery("select * from child_cascade order by id").Check(testkit.Rows("1 1", "2 2", "3 3", "4 4", "5 5"))
		tk.MustQuery("select * from child_set_null order by id").Check(testkit.Rows("1 1", "2 2", "3 3", "4 4", "5 5"))
		tk.MustQuery("select * from child_restrict order by id").Check(testkit.Rows("6 6"))
	}

	// The foreign keys refer to the normal table, so the temporary table can be modified freely.
	tk.MustExec("create temporary table parent (id int primary key, v int)")
	tk.MustExec("insert into parent values (1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6)")
	for _, sql := range []string{
		"delete from parent where id = 1",
		"delete from parent where v = 6",
		"update parent set id = 12 where id = 2",
		"update parent set id = 13 where v = 3",
		"replace into parent values (4, 40)",
		"insert into parent values (5, 5) on duplicate key update id = 15",
	} {
		rows := tk.MustQuery("explain format = 'brief' " + sql).String()
		require.NotContains(t, rows, "Foreign_Key", sql)
		tk.MustExec(sql)
		checkChildren()
	}
	tk.MustQuery("select * from parent order by id").Check(testkit.Rows("4 40", "12 2", "13 3", "15 5"))
	tk.MustExec("prepare stmt from 'delete from parent where id = ?'")
	tk.MustExec("set @id = 4")
	tk.MustExec("execute stmt using @id")
	checkChildren()

	// The rows of the child tables are checked against the normal table.
	tk.MustExec("insert into child_restrict values (7, 7)")
	tk.MustGetErrCode("insert into child_restrict values (12, 12)", mysql.ErrNoReferencedRow2)
	tk.MustExec("update child_restrict set pid = 5 where id = 7")
	tk.MustGetErrCode("update child_restrict set pid = 15 where id = 7", mysql.ErrNoReferencedRow2)

	// The foreign keys still work after the temporary table is dropped.
	tk.MustExec("drop temporary table parent")
	tk.MustExec("delete from parent where id = 1")
	tk.MustQuery("select * from child_cascade order by id").Check(testkit.Rows("2 2", "3 3", "4 4", "5 5"))
	tk.MustQuery("select * from child_set_null order by id").Check(testkit.Rows("1 <nil>", "2 2", "3 3", "4 4", "5 5"))
	tk.MustGetErrCode("delete from parent where id = 6", mysql.ErrRowIsReferenced2)
}

func TestForeignKeyChildNameUsedByTemporaryTable(t *testing.T) {
	store := testkit.CreateMockStore(t)
	for _, inTxn := range []bool{false, true} {
		t.Run(fmt.Sprintf("in_txn=%v", inTxn), func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("drop table if exists grandchild, child_restrict, child_set_null, child_cascade, parent")
			tk.MustExec("create table parent (id int primary key, v int)")
			tk.MustExec("create table child_cascade (id int primary key, pid int, foreign key (pid) references parent(id) on delete cascade on update cascade)")
			tk.MustExec("create table child_set_null (id int primary key, pid int, foreign key (pid) references parent(id) on delete set null on update set null)")
			tk.MustExec("create table child_restrict (id int primary key, pid int, foreign key (pid) references parent(id))")
			tk.MustExec("create table grandchild (id int primary key, pid int, foreign key (pid) references child_cascade(id) on delete cascade)")
			tk.MustExec("insert into parent values (1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6)")
			tk.MustExec("insert into child_cascade values (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)")
			tk.MustExec("insert into child_set_null values (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)")
			tk.MustExec("insert into child_restrict values (6, 6)")
			tk.MustExec("insert into grandchild values (1, 1), (2, 2), (3, 3)")

			// The child tables of the foreign keys are the normal tables. The temporary tables with the same names
			// don't change that, no matter whether they have the same columns or not.
			tk.MustExec("create temporary table child_cascade (id int primary key, pid int)")
			tk.MustExec("create temporary table child_set_null (a int)")
			tk.MustExec("create temporary table child_restrict (a int)")
			tk.MustExec("create temporary table grandchild (id int primary key, pid int)")
			if inTxn {
				tk.MustExec("begin")
			}
			tk.MustExec("insert into child_cascade values (1, 1), (2, 2)")
			tk.MustExec("insert into child_set_null values (1)")
			tk.MustExec("insert into child_restrict values (1)")
			tk.MustExec("insert into grandchild values (1, 1)")

			rows := tk.MustQuery("explain format = 'brief' delete from parent where id = 1").String()
			require.Contains(t, rows, "table:child_cascade")
			require.Contains(t, rows, "table:child_set_null")
			require.Contains(t, rows, "table:child_restrict")
			tk.MustExec("delete from parent where id = 1")
			tk.MustExec("update parent set id = 12 where id = 2")
			tk.MustExec("replace into parent values (3, 30)")
			tk.MustExec("insert into parent values (4, 4) on duplicate key update id = 14")
			tk.MustGetErrCode("delete from parent where id = 6", mysql.ErrRowIsReferenced2)
			tk.MustGetErrCode("update parent set id = 16 where id = 6", mysql.ErrRowIsReferenced2)

			tk.MustQuery("select * from child_cascade order by id").Check(testkit.Rows("1 1", "2 2"))
			tk.MustQuery("select * from child_set_null").Check(testkit.Rows("1"))
			tk.MustQuery("select * from child_restrict").Check(testkit.Rows("1"))
			tk.MustQuery("select * from grandchild").Check(testkit.Rows("1 1"))
			if inTxn {
				tk.MustExec("commit")
			}
			tk.MustExec("drop temporary table child_cascade, child_set_null, child_restrict, grandchild")
			tk.MustQuery("select * from parent order by id").Check(testkit.Rows("3 30", "5 5", "6 6", "12 2", "14 4"))
			tk.MustQuery("select * from child_cascade order by id").Check(testkit.Rows("2 12", "4 14", "5 5"))
			tk.MustQuery("select * from child_set_null order by id").Check(testkit.Rows("1 <nil>", "2 <nil>", "3 <nil>", "4 <nil>", "5 5"))
			tk.MustQuery("select * from child_restrict").Check(testkit.Rows("6 6"))
			tk.MustQuery("select * from grandchild order by id").Check(testkit.Rows("2 2"))
			for _, tbl := range []string{"parent", "child_cascade", "child_set_null", "child_restrict", "grandchild"} {
				tk.MustExec("admin check table " + tbl)
			}
		})
	}
}

func TestForeignKeyCascadeWithSchemaChangeInTxn(t *testing.T) {
	store := testkit.CreateMockStore(t)
	for _, withTempTable := range []bool{false, true} {
		t.Run(fmt.Sprintf("temporary_table=%v", withTempTable), func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("drop table if exists grandchild, child, parent, other")
			tk.MustExec("create table other (id int primary key)")
			tk.MustExec("create table parent (id int primary key)")
			tk.MustExec("create table child (id int primary key, pid int, foreign key (pid) references parent(id) on delete cascade)")
			tk.MustExec("create table grandchild (id int primary key, pid int, v int, foreign key (pid) references child(id) on delete cascade)")
			tk.MustExec("insert into parent values (1), (2), (3)")
			tk.MustExec("insert into child values (1, 1), (2, 2), (3, 3)")
			tk.MustExec("insert into grandchild values (1, 1, 1), (2, 2, 2), (3, 3, 3)")
			if withTempTable {
				tk.MustExec("create temporary table child (a int)")
				tk.MustExec("create temporary table grandchild (a int)")
			}

			// The index is added after the transaction starts. All the cascades in the transaction must maintain it.
			tk.MustExec("begin pessimistic")
			tk.MustExec("insert into other values (1)")
			tk2 := testkit.NewTestKit(t, store)
			tk2.MustExec("use test")
			tk2.MustExec("alter table grandchild add index idx_v(v)")
			tk.MustExec("delete from parent where id = 1")
			tk.MustExec("delete from parent where id = 2")
			tk.MustExec("commit")

			tk2.MustExec("admin check table child")
			tk2.MustExec("admin check table grandchild")
			tk2.MustQuery("select v from grandchild use index(idx_v)").Check(testkit.Rows("3"))
		})
	}
}

func TestForeignKeyParentChangedInTxn(t *testing.T) {
	for _, withTempTable := range []bool{false, true} {
		for _, ca := range []struct {
			name string
			// parent is the name of the parent table after the DDL statements.
			parent string
			// before is executed before the child table is used in the transaction.
			before []string
			// after is executed after the child table is used in the transaction.
			after []string
		}{
			{name: "rename", parent: "parent2", before: []string{"rename table parent to parent2"}},
			{name: "rename to another database", parent: "test2.parent2", before: []string{"rename table parent to test2.parent2"}},
			{name: "swap", parent: "other", before: []string{"rename table parent to tmp, other to parent, tmp to other"}},
			{name: "replace", parent: "other", before: []string{"drop table other", "rename table parent to other"}},
			{name: "rename after using child", parent: "parent2", after: []string{"rename table parent to parent2"}},
			{name: "swap after using child", parent: "other", after: []string{"rename table parent to tmp, other to parent, tmp to other"}},
			{name: "rename twice", parent: "parent3", before: []string{"rename table parent to parent2"}, after: []string{"rename table parent2 to parent3"}},
			{name: "truncate", parent: "parent", before: []string{"set foreign_key_checks = 0", "truncate table parent", "insert into parent values (1), (2)"}},
		} {
			t.Run(fmt.Sprintf("%s, temporary table: %v", ca.name, withTempTable), func(t *testing.T) {
				store := testkit.CreateMockStore(t)
				tk := testkit.NewTestKit(t, store)
				tk.MustExec("use test")
				tk.MustExec("create database test2")
				tk.MustExec("create table unrelated (id int)")
				tk.MustExec("create table other (id int primary key)")
				tk.MustExec("create table parent (id int primary key)")
				tk.MustExec("create table child (pid int, foreign key (pid) references parent(id))")
				tk.MustExec("insert into parent values (1), (2)")
				tk.MustExec("insert into other values (42), (43)")
				if withTempTable {
					tk.MustExec(fmt.Sprintf("create temporary table %s (a int)", ca.parent))
				}

				tk.MustExec("begin pessimistic")
				tk.MustQuery("select * from unrelated").Check(testkit.Rows())
				tk2 := testkit.NewTestKit(t, store)
				tk2.MustExec("use test")
				for _, sql := range ca.before {
					tk2.MustExec(sql)
				}
				tk.MustQuery("select * from child").Check(testkit.Rows())
				for _, sql := range ca.after {
					tk2.MustExec(sql)
				}

				// The rows must be checked against the same parent table, whatever its name is.
				for range 2 {
					tk.MustGetErrCode("insert into child values (42)", mysql.ErrNoReferencedRow2)
					tk.MustExec("insert into child values (1)")
					tk.MustGetErrCode("update child set pid = 43 where pid = 1", mysql.ErrNoReferencedRow2)
				}
				tk.MustExec("commit")
				tk2.MustQuery("select * from child").Check(testkit.Rows("1", "1"))
				tk2.MustQuery("select * from " + ca.parent + " order by id").Check(testkit.Rows("1", "2"))
			})
		}
	}

	// The transaction can't use the parent table if it's created after the transaction starts.
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table unrelated (id int)")
	tk.MustExec("set foreign_key_checks = 0")
	tk.MustExec("create table child (pid int, foreign key (pid) references parent(id))")
	tk.MustExec("set foreign_key_checks = 1")
	tk.MustExec("begin pessimistic")
	tk.MustQuery("select * from unrelated").Check(testkit.Rows())
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	tk2.MustExec("create table parent (id int primary key)")
	require.ErrorContains(t, tk.ExecToErr("insert into child values (42)"), "was created after the transaction started")
	tk.MustExec("rollback")
	tk.MustGetErrCode("insert into child values (42)", mysql.ErrNoReferencedRow2)
	tk.MustQuery("select * from child").Check(testkit.Rows())
}

func TestForeignKeyFailToLoadTable(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_schema_cache_size = 512 * 1024 * 1024")
	tk.MustExec("use test")
	tk.MustExec("create table parent (id int primary key)")
	tk.MustExec("create table child (id int primary key, pid int, foreign key (pid) references parent(id) on delete cascade)")
	tk.MustExec("insert into parent values (1)")
	tk.MustExec("insert into child values (1, 1)")

	for _, withTempTable := range []bool{false, true} {
		for _, ca := range []struct {
			evicted string
			loaded  string
			sql     string
		}{
			{evicted: "parent", loaded: "child", sql: "insert into child values (2, 2)"},
			{evicted: "parent", loaded: "child", sql: "update child set pid = 2 where id = 1"},
			{evicted: "child", loaded: "parent", sql: "delete from parent where id = 1"},
		} {
			comment := fmt.Sprintf("%s, temporary table: %v", ca.sql, withTempTable)
			if withTempTable {
				tk.MustExec(fmt.Sprintf("create temporary table %s (a int)", ca.evicted))
			}
			tk.MustQuery("select count(*) from " + ca.loaded).Check(testkit.Rows("1"))
			ok, v2 := infoschema.IsV2(dom.InfoSchema())
			require.True(t, ok)
			v2.EvictTable(ast.NewCIStr("test"), ast.NewCIStr(ca.evicted))
			// The foreign key must not be ignored if the other table can't be loaded.
			testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/infoschema/mockLoadTableInfoError", `return(true)`)
			err := tk.ExecToErr(ca.sql)
			testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/infoschema/mockLoadTableInfoError")
			require.ErrorContains(t, err, "mockLoadTableInfoError", comment)
			if withTempTable {
				tk.MustExec("drop temporary table " + ca.evicted)
			}
			tk.MustQuery("select * from parent").Check(testkit.Rows("1"))
			tk.MustQuery("select * from child").Check(testkit.Rows("1 1"))
		}
	}
}

func TestForeignKeyCascadeWithReplacedMaskedTableInTxn(t *testing.T) {
	store := testkit.CreateMockStore(t)
	root := testkit.NewTestKit(t, store)
	require.NoError(t, root.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))
	root.MustExec("use test")
	root.MustExec("create table parent (id int primary key)")
	root.MustExec("create table child (id int primary key, pid int, foreign key (pid) references parent(id) on delete cascade)")
	root.MustExec("create table grandchild (id int primary key, pid int, c varchar(20), foreign key (pid) references child(id) on delete cascade)")
	root.MustExec("create masking policy p on grandchild(c) as case when current_user()='root@%' then c else mask_full(c) end enable")
	root.MustExec("insert into parent values (1), (2)")
	root.MustExec("insert into child values (1, 1), (2, 2)")
	root.MustExec("create user u_fk_mask")
	root.MustExec("grant select, delete on test.* to u_fk_mask")

	// The nested cascade is the first access to the table that is replaced after the transaction starts.
	// The later statements in the transaction must still find its masking policy.
	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "u_fk_mask", Hostname: "%"}, nil, nil, nil))
	tk.MustExec("use test")
	tk.MustExec("set transaction_isolation='READ-COMMITTED'")
	tk.MustExec("begin pessimistic")
	root.MustExec("truncate table grandchild")
	root.MustExec("insert into grandchild values (1, 1, 'abc'), (2, 2, 'abc')")
	tk.MustExec("delete from parent where id = 1")
	tk.MustQuery("select * from grandchild").Check(testkit.Rows("2 2 XXX"))
	tk.MustExec("rollback")
}

func TestForeignKeyOnUpdateCurrentTimestamp(t *testing.T) {
	newTK := func(t *testing.T) *testkit.TestKit {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("set @@global.tidb_enable_foreign_key=1")
		tk.MustExec("set @@foreign_key_checks=1")
		tk.MustExec("use test")
		return tk
	}
	assertNoFKPlan := func(t *testing.T, tk *testkit.TestKit, sql string) {
		t.Helper()
		res := tk.MustQuery("EXPLAIN FORMAT='brief' " + sql)
		var buf strings.Builder
		for _, row := range res.Rows() {
			for _, col := range row {
				buf.WriteString(fmt.Sprint(col))
				buf.WriteByte(' ')
			}
			buf.WriteByte('\n')
		}
		explain := buf.String()
		require.NotContains(t, explain, "Foreign_Key_Check", sql)
		require.NotContains(t, explain, "Foreign_Key_Cascade", sql)
	}

	const oldTS = "2020-01-01 00:00:00.000"

	t.Run("ParentAndChildUpdateAndUpsert", func(t *testing.T) {
		tk := newTK(t)
		tk.MustExec(`CREATE TABLE doc (
			id INT PRIMARY KEY,
			body VARCHAR(20),
			rev_ts DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
			UNIQUE KEY uk_rev (id, rev_ts)
		)`)
		tk.MustExec(`CREATE TABLE snapshot (
			id INT PRIMARY KEY,
			doc_id INT,
			doc_rev_ts DATETIME(3),
			KEY (doc_id, doc_rev_ts),
			CONSTRAINT fk_snap FOREIGN KEY (doc_id, doc_rev_ts) REFERENCES doc (id, rev_ts)
				ON UPDATE CASCADE ON DELETE CASCADE
		)`)
		tk.MustExec(`CREATE TABLE pin (
			id INT PRIMARY KEY,
			doc_id INT,
			doc_rev_ts DATETIME(3),
			KEY (doc_id, doc_rev_ts),
			CONSTRAINT fk_pin FOREIGN KEY (doc_id, doc_rev_ts) REFERENCES doc (id, rev_ts)
		)`)
		tk.MustExec(`CREATE TABLE note (
			id INT PRIMARY KEY,
			txt VARCHAR(10),
			doc_id INT,
			doc_rev_ts DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
			KEY (doc_id, doc_rev_ts),
			CONSTRAINT fk_note FOREIGN KEY (doc_id, doc_rev_ts) REFERENCES doc (id, rev_ts)
		)`)

		tk.MustExec(fmt.Sprintf(
			"INSERT INTO doc VALUES (1, 'a1', '%s'), (2, 'b1', '%s'), (3, 'c1', '%s'), (4, 'd1', '%s')",
			oldTS, oldTS, oldTS, oldTS,
		))
		tk.MustExec(fmt.Sprintf(
			"INSERT INTO snapshot VALUES (10, 1, '%s'), (20, 2, '%s'), (40, 4, '%s')",
			oldTS, oldTS, oldTS,
		))
		tk.MustExec(fmt.Sprintf("INSERT INTO pin VALUES (30, 3, '%s')", oldTS))

		// Single-table PointGet UPDATE cascades implicit rev_ts bump.
		tk.MustExec("UPDATE doc SET body = 'a2' WHERE id = 1")
		// Single-table non-PointGet UPDATE cascades implicit rev_ts bump.
		tk.MustExec("UPDATE doc SET body = 'd2' WHERE body = 'd1'")
		// Upsert cascades implicit rev_ts bump.
		tk.MustExec("INSERT INTO doc (id, body) VALUES (2, 'x') ON DUPLICATE KEY UPDATE body = 'b2'")
		// Parent NO ACTION rejects UPDATE and upsert when implicit rev_ts bump breaks child ref.
		tk.MustGetDBError("UPDATE doc SET body = 'c2' WHERE id = 3", plannererrors.ErrRowIsReferenced2)
		tk.MustGetDBError("INSERT INTO doc (id, body) VALUES (3, 'x') ON DUPLICATE KEY UPDATE body = 'c3'", plannererrors.ErrRowIsReferenced2)

		tk.MustQuery(fmt.Sprintf("SELECT id, body, rev_ts = '%s' FROM doc ORDER BY id", oldTS)).Check(testkit.Rows(
			"1 a2 0",
			"2 b2 0",
			"3 c1 1",
			"4 d2 0",
		))
		tk.MustQuery(`SELECT s.id, s.doc_id, s.doc_rev_ts = d.rev_ts FROM snapshot s JOIN doc d ON d.id = s.doc_id ORDER BY s.id`).Check(testkit.Rows(
			"10 1 1",
			"20 2 1",
			"40 4 1",
		))
		// No orphan rows in snapshot or pin.
		tk.MustQuery(`SELECT 'snapshot', s.id FROM snapshot s
			WHERE NOT EXISTS (SELECT 1 FROM doc d WHERE d.id = s.doc_id AND d.rev_ts = s.doc_rev_ts)
			UNION ALL
			SELECT 'pin', p.id FROM pin p
			WHERE NOT EXISTS (SELECT 1 FROM doc d WHERE d.id = p.doc_id AND d.rev_ts = p.doc_rev_ts)`).Check(testkit.Rows())

		// ON DELETE CASCADE still reaches snapshot 10 because rev_ts stayed in sync.
		tk.MustExec("DELETE FROM doc WHERE id = 1")
		tk.MustQuery("SELECT id, doc_id FROM snapshot ORDER BY id").Check(testkit.Rows("20 2", "40 4"))

		// Plain INSERT into parent does not add FK triggers for ON UPDATE CURRENT_TIMESTAMP.
		assertNoFKPlan(t, tk, "INSERT INTO doc (id, body) VALUES (99, 'new')")

		// Child side: reference doc row 3 (still at oldTS) so the implicit bump is independent of wall-clock timing.
		tk.MustExec(fmt.Sprintf("INSERT INTO note VALUES (40, 'n1', 3, '%s')", oldTS))
		tk.MustGetDBError("UPDATE note SET txt = 'n2' WHERE id = 40", plannererrors.ErrNoReferencedRow2)
		tk.MustGetDBError("UPDATE note SET txt = 'n2' WHERE txt = 'n1'", plannererrors.ErrNoReferencedRow2)
		tk.MustGetDBError(fmt.Sprintf(
			"INSERT INTO note (id, txt, doc_id, doc_rev_ts) VALUES (40, 'x', 3, '%s') ON DUPLICATE KEY UPDATE txt = 'n2'",
			oldTS,
		), plannererrors.ErrNoReferencedRow2)
		tk.MustQuery(`SELECT n.id, n.txt, EXISTS (SELECT 1 FROM doc d WHERE d.id = n.doc_id AND d.rev_ts = n.doc_rev_ts) FROM note n`).Check(testkit.Rows("40 n1 1"))
	})

	t.Run("OnUpdateSetNullAndReplace", func(t *testing.T) {
		tk := newTK(t)
		tk.MustExec(`CREATE TABLE p (
			id INT PRIMARY KEY,
			body VARCHAR(20),
			rev_ts TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
			UNIQUE KEY uk_ts (rev_ts)
		)`)
		tk.MustExec(`CREATE TABLE c (
			id INT PRIMARY KEY,
			p_ts TIMESTAMP(3) NULL,
			KEY (p_ts),
			CONSTRAINT fk_c FOREIGN KEY (p_ts) REFERENCES p (rev_ts)
				ON UPDATE SET NULL ON DELETE SET NULL
		)`)
		tk.MustExec(`CREATE TABLE p_ups (
			id INT PRIMARY KEY,
			body VARCHAR(20),
			rev_ts TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
			UNIQUE KEY uk_ts (rev_ts)
		)`)
		tk.MustExec(`CREATE TABLE c_ups (
			id INT PRIMARY KEY,
			p_ts TIMESTAMP(3) NULL,
			KEY (p_ts),
			CONSTRAINT fk_cups FOREIGN KEY (p_ts) REFERENCES p_ups (rev_ts)
				ON UPDATE SET NULL ON DELETE SET NULL
		)`)
		tk.MustExec("INSERT INTO p VALUES (1, 'a1', '2020-01-01 00:00:00.000'), (3, 'c1', '2020-01-03 00:00:00.000')")
		tk.MustExec("INSERT INTO c VALUES (10, '2020-01-01 00:00:00.000'), (30, '2020-01-03 00:00:00.000')")
		tk.MustExec("INSERT INTO p_ups VALUES (2, 'b1', '2020-01-02 00:00:00.000')")
		tk.MustExec("INSERT INTO c_ups VALUES (20, '2020-01-02 00:00:00.000')")

		tk.MustExec("UPDATE p SET body = 'a2' WHERE id = 1")
		tk.MustExec("INSERT INTO p_ups (id, body) VALUES (2, 'x') ON DUPLICATE KEY UPDATE body = 'b2'")
		tk.MustExec("REPLACE INTO p (id, body, rev_ts) VALUES (3, 'c2', '2020-01-04 00:00:00.000')")

		tk.MustQuery("SELECT id, p_ts FROM c ORDER BY id").Check(testkit.Rows(
			"10 <nil>",
			"30 <nil>",
		))
		tk.MustQuery("SELECT id, p_ts FROM c_ups ORDER BY id").Check(testkit.Rows(
			"20 <nil>",
		))
	})

	t.Run("MultiTableUpdate", func(t *testing.T) {
		tk := newTK(t)
		tk.MustExec(`CREATE TABLE q (
			id INT PRIMARY KEY,
			qty INT,
			rev_ts DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
			UNIQUE KEY uk_q (id, rev_ts)
		)`)
		tk.MustExec(`CREATE TABLE q_snap (
			id INT PRIMARY KEY,
			q_id INT,
			q_rev_ts DATETIME(3),
			KEY (q_id, q_rev_ts),
			CONSTRAINT fk_qsnap FOREIGN KEY (q_id, q_rev_ts) REFERENCES q (id, rev_ts) ON UPDATE CASCADE
		)`)
		tk.MustExec(`CREATE TABLE q_pin (
			id INT PRIMARY KEY,
			q_id INT,
			q_rev_ts DATETIME(3),
			KEY (q_id, q_rev_ts),
			CONSTRAINT fk_qpin FOREIGN KEY (q_id, q_rev_ts) REFERENCES q (id, rev_ts)
		)`)
		tk.MustExec("CREATE TABLE src (id INT PRIMARY KEY, qty INT)")
		tk.MustExec(fmt.Sprintf("INSERT INTO q VALUES (1, 10, '%s'), (2, 20, '%s')", oldTS, oldTS))
		tk.MustExec(fmt.Sprintf("INSERT INTO q_snap VALUES (10, 1, '%s')", oldTS))
		tk.MustExec(fmt.Sprintf("INSERT INTO q_pin VALUES (20, 2, '%s')", oldTS))
		tk.MustExec("INSERT INTO src VALUES (1, 11), (2, 22)")

		// Multi-table UPDATE modifying parent cascades rev_ts to q_snap and rejects NO ACTION on q_pin.
		tk.MustExec("UPDATE q JOIN src ON q.id = src.id SET q.qty = src.qty WHERE q.id = 1")
		tk.MustQuery(`SELECT s.id, s.q_rev_ts = q.rev_ts FROM q_snap s JOIN q ON q.id = s.q_id`).Check(testkit.Rows("10 1"))
		tk.MustGetDBError("UPDATE q JOIN src ON q.id = src.id SET q.qty = src.qty WHERE q.id = 2", plannererrors.ErrRowIsReferenced2)

		// Read-only joined parent must not attach FK triggers or bump rev_ts.
		readOnlySQL := "UPDATE src JOIN q ON src.id = q.id SET src.qty = q.qty + 100 WHERE src.id = 2"
		assertNoFKPlan(t, tk, readOnlySQL)
		tk.MustExec(readOnlySQL)
		tk.MustQuery("SELECT qty FROM src WHERE id = 2").Check(testkit.Rows("120"))
		tk.MustQuery(fmt.Sprintf("SELECT rev_ts = '%s' FROM q WHERE id = 2", oldTS)).Check(testkit.Rows("1"))

		// Read-only joined parent with a STORED generated column depending on rev_ts must also skip FK triggers.
		tk.MustExec(`CREATE TABLE q_gen (
			id INT PRIMARY KEY,
			qty INT,
			rev_ts DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
			rev_year INT AS (YEAR(rev_ts)) STORED,
			UNIQUE KEY uk_qgen (id, rev_year)
		)`)
		tk.MustExec(`CREATE TABLE q_gen_pin (
			id INT PRIMARY KEY,
			q_id INT,
			q_rev_year INT,
			KEY (q_id, q_rev_year),
			CONSTRAINT fk_qgen_pin FOREIGN KEY (q_id, q_rev_year) REFERENCES q_gen (id, rev_year)
		)`)
		tk.MustExec(fmt.Sprintf("INSERT INTO q_gen (id, qty, rev_ts) VALUES (1, 50, '%s')", oldTS))
		tk.MustExec("INSERT INTO q_gen_pin VALUES (10, 1, 2020)")
		readOnlyGenSQL := "UPDATE src JOIN q_gen ON src.id = q_gen.id SET src.qty = q_gen.qty + 1 WHERE src.id = 1"
		assertNoFKPlan(t, tk, readOnlyGenSQL)
		tk.MustExec(readOnlyGenSQL)
		tk.MustQuery("SELECT qty FROM src WHERE id = 1").Check(testkit.Rows("51"))
		tk.MustQuery(fmt.Sprintf("SELECT rev_ts = '%s' FROM q_gen WHERE id = 1", oldTS)).Check(testkit.Rows("1"))
	})

	t.Run("NoopUpdateAndExplicitAssignment", func(t *testing.T) {
		tk := newTK(t)
		tk.MustExec("SET time_zone = '+00:00'")
		defer tk.MustExec("SET time_zone = DEFAULT")
		defer tk.MustExec("SET timestamp = DEFAULT")
		tk.MustExec(`CREATE TABLE doc (
			id INT PRIMARY KEY,
			body VARCHAR(20),
			rev_ts DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
			UNIQUE KEY uk_rev (id, rev_ts)
		)`)
		tk.MustExec(`CREATE TABLE pin (
			id INT PRIMARY KEY,
			doc_id INT,
			doc_rev_ts DATETIME(3),
			KEY (doc_id, doc_rev_ts),
			CONSTRAINT fk_pin FOREIGN KEY (doc_id, doc_rev_ts) REFERENCES doc (id, rev_ts)
		)`)
		tk.MustExec(`CREATE TABLE note (
			id INT PRIMARY KEY,
			txt VARCHAR(10),
			doc_id INT,
			doc_rev_ts DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
			KEY (doc_id, doc_rev_ts),
			CONSTRAINT fk_note FOREIGN KEY (doc_id, doc_rev_ts) REFERENCES doc (id, rev_ts)
		)`)
		tk.MustExec(`CREATE TABLE p_sn (
			id INT PRIMARY KEY,
			body VARCHAR(20),
			rev_ts TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
			UNIQUE KEY uk_ts (rev_ts)
		)`)
		tk.MustExec(`CREATE TABLE c_sn (
			id INT PRIMARY KEY,
			p_ts TIMESTAMP(3) NULL,
			KEY (p_ts),
			CONSTRAINT fk_csn FOREIGN KEY (p_ts) REFERENCES p_sn (rev_ts) ON UPDATE SET NULL
		)`)
		tk.MustExec(fmt.Sprintf("INSERT INTO doc VALUES (3, 'c1', '%s')", oldTS))
		tk.MustExec(fmt.Sprintf("INSERT INTO pin VALUES (30, 3, '%s')", oldTS))
		tk.MustExec(fmt.Sprintf("INSERT INTO note VALUES (40, 'n1', 3, '%s')", oldTS))
		tk.MustExec(fmt.Sprintf("INSERT INTO p_sn VALUES (1, 'a1', '%s')", oldTS))
		tk.MustExec(fmt.Sprintf("INSERT INTO c_sn VALUES (10, '%s')", oldTS))

		// No-op UPDATE and upsert leave rev_ts unchanged and do not fire FK checks/cascades.
		tk.MustExec("UPDATE doc SET body = body WHERE id = 3")
		tk.MustQuery(fmt.Sprintf("SELECT body, rev_ts = '%s' FROM doc WHERE id = 3", oldTS)).Check(testkit.Rows("c1 1"))
		tk.MustExec("UPDATE p_sn SET body = body WHERE id = 1")
		tk.MustQuery(fmt.Sprintf("SELECT p_ts = '%s' FROM c_sn WHERE id = 10", oldTS)).Check(testkit.Rows("1"))
		tk.MustExec("INSERT INTO doc (id, body) VALUES (3, 'x') ON DUPLICATE KEY UPDATE body = body")
		tk.MustQuery(fmt.Sprintf("SELECT body, rev_ts = '%s' FROM doc WHERE id = 3", oldTS)).Check(testkit.Rows("c1 1"))

		// Explicit assignment of rev_ts prevents implicit bump, so NO ACTION checks pass on parent and child.
		tk.MustExec("UPDATE doc SET body = 'c2', rev_ts = rev_ts WHERE id = 3")
		tk.MustQuery(fmt.Sprintf("SELECT body, rev_ts = '%s' FROM doc WHERE id = 3", oldTS)).Check(testkit.Rows("c2 1"))
		tk.MustExec("UPDATE note SET txt = 'n2', doc_rev_ts = doc_rev_ts WHERE id = 40")
		tk.MustQuery(fmt.Sprintf("SELECT txt, doc_rev_ts = '%s' FROM note WHERE id = 40", oldTS)).Check(testkit.Rows("n2 1"))

		// Body-only UPDATE / upsert where implicit TIMESTAMP evaluates to the same value must not trigger ON UPDATE SET NULL.
		tk.MustExec("SET timestamp = 1577836800") // 2020-01-01 00:00:00 UTC
		tk.MustExec("UPDATE p_sn SET body = 'a2' WHERE id = 1")
		tk.MustQuery(fmt.Sprintf("SELECT body, rev_ts = '%s' FROM p_sn WHERE id = 1", oldTS)).Check(testkit.Rows("a2 1"))
		tk.MustQuery(fmt.Sprintf("SELECT p_ts = '%s' FROM c_sn WHERE id = 10", oldTS)).Check(testkit.Rows("1"))
		tk.MustExec("INSERT INTO p_sn (id, body) VALUES (1, 'x') ON DUPLICATE KEY UPDATE body = 'a3'")
		tk.MustQuery(fmt.Sprintf("SELECT body, rev_ts = '%s' FROM p_sn WHERE id = 1", oldTS)).Check(testkit.Rows("a3 1"))
		tk.MustQuery(fmt.Sprintf("SELECT p_ts = '%s' FROM c_sn WHERE id = 10", oldTS)).Check(testkit.Rows("1"))

		// Explicit assignment preserving rev_ts keeps child intact; a real timestamp bump triggers SET NULL.
		tk.MustExec("SET timestamp = DEFAULT")
		tk.MustExec("UPDATE p_sn SET body = 'a4', rev_ts = rev_ts WHERE id = 1")
		tk.MustQuery(fmt.Sprintf("SELECT body, rev_ts = '%s' FROM p_sn WHERE id = 1", oldTS)).Check(testkit.Rows("a4 1"))
		tk.MustQuery(fmt.Sprintf("SELECT p_ts = '%s' FROM c_sn WHERE id = 10", oldTS)).Check(testkit.Rows("1"))
		tk.MustExec("UPDATE p_sn SET body = 'a5' WHERE id = 1")
		tk.MustQuery("SELECT p_ts FROM c_sn WHERE id = 10").Check(testkit.Rows("<nil>"))

		// STORED generated column YEAR(rev_ts) staying equal across timestamp bumps must not trigger ON UPDATE SET NULL.
		tk.MustExec(`CREATE TABLE g_sn_parent (
			id INT PRIMARY KEY,
			body VARCHAR(20),
			rev_ts DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
			rev_year INT AS (YEAR(rev_ts)) STORED,
			UNIQUE KEY uk_gsn (id, rev_year)
		)`)
		tk.MustExec(`CREATE TABLE g_sn_child (
			id INT PRIMARY KEY,
			p_id INT NULL,
			p_rev_year INT NULL,
			KEY (p_id, p_rev_year),
			CONSTRAINT fk_gsn FOREIGN KEY (p_id, p_rev_year) REFERENCES g_sn_parent (id, rev_year) ON UPDATE SET NULL
		)`)
		tk.MustExec(fmt.Sprintf("INSERT INTO g_sn_parent (id, body, rev_ts) VALUES (1, 'a1', '%s')", oldTS))
		tk.MustExec("INSERT INTO g_sn_child VALUES (10, 1, 2020)")

		tk.MustExec("SET timestamp = 1577923200") // 2020-01-02 00:00:00 UTC
		tk.MustExec("UPDATE g_sn_parent SET body = 'a2' WHERE id = 1")
		tk.MustQuery("SELECT body, rev_ts = '2020-01-02 00:00:00.000', rev_year FROM g_sn_parent WHERE id = 1").Check(testkit.Rows("a2 1 2020"))
		tk.MustQuery("SELECT p_id, p_rev_year FROM g_sn_child WHERE id = 10").Check(testkit.Rows("1 2020"))

		tk.MustExec("SET timestamp = 1578009600") // 2020-01-03 00:00:00 UTC
		tk.MustExec("INSERT INTO g_sn_parent (id, body) VALUES (1, 'x') ON DUPLICATE KEY UPDATE body = 'a3'")
		tk.MustQuery("SELECT body, rev_ts = '2020-01-03 00:00:00.000', rev_year FROM g_sn_parent WHERE id = 1").Check(testkit.Rows("a3 1 2020"))
		tk.MustQuery("SELECT p_id, p_rev_year FROM g_sn_child WHERE id = 10").Check(testkit.Rows("1 2020"))

		tk.MustExec("SET timestamp = DEFAULT")
		tk.MustExec("UPDATE g_sn_parent SET body = 'a4' WHERE id = 1")
		tk.MustQuery("SELECT rev_year > 2020 FROM g_sn_parent WHERE id = 1").Check(testkit.Rows("1"))
		tk.MustQuery("SELECT p_id, p_rev_year FROM g_sn_child WHERE id = 10").Check(testkit.Rows("<nil> <nil>"))
	})

	t.Run("SelfReferencingFK", func(t *testing.T) {
		tk := newTK(t)
		tk.MustExec(`CREATE TABLE self_doc (
			id INT PRIMARY KEY,
			body VARCHAR(20),
			rev_ts DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
			parent_id INT,
			parent_rev_ts DATETIME(3),
			UNIQUE KEY uk_rev (id, rev_ts),
			KEY idx_parent (parent_id, parent_rev_ts),
			CONSTRAINT fk_self FOREIGN KEY (parent_id, parent_rev_ts) REFERENCES self_doc (id, rev_ts) ON UPDATE CASCADE
		)`)
		tk.MustExec(fmt.Sprintf(
			"INSERT INTO self_doc VALUES (1, 'r1', '%s', NULL, NULL), (2, 'c1', '%s', 1, '%s'), (3, 'g1', '%s', 2, '%s')",
			oldTS, oldTS, oldTS, oldTS, oldTS,
		))

		tk.MustExec("UPDATE self_doc SET body = 'r2' WHERE id = 1")
		tk.MustQuery(fmt.Sprintf("SELECT id, body, rev_ts = '%s' FROM self_doc WHERE id = 1", oldTS)).Check(testkit.Rows("1 r2 0"))
		tk.MustQuery(`SELECT c.id, c.parent_rev_ts = p.rev_ts FROM self_doc c JOIN self_doc p ON p.id = c.parent_id ORDER BY c.id`).Check(testkit.Rows(
			"2 1",
			"3 1",
		))
		tk.MustQuery(`SELECT c.id FROM self_doc c WHERE c.parent_id IS NOT NULL AND NOT EXISTS (
			SELECT 1 FROM self_doc p WHERE p.id = c.parent_id AND p.rev_ts = c.parent_rev_ts
		)`).Check(testkit.Rows())
	})

	t.Run("StoredGeneratedColumnDependingOnOnUpdateNow", func(t *testing.T) {
		tk := newTK(t)
		tk.MustExec(`CREATE TABLE g_parent (
			id INT PRIMARY KEY,
			body VARCHAR(20),
			rev_ts DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
			rev_year INT AS (YEAR(rev_ts)) STORED,
			UNIQUE KEY uk_gp (id, rev_year)
		)`)
		tk.MustExec(`CREATE TABLE g_snap (
			id INT PRIMARY KEY,
			p_id INT,
			p_rev_year INT,
			KEY (p_id, p_rev_year),
			CONSTRAINT fk_gsnap FOREIGN KEY (p_id, p_rev_year) REFERENCES g_parent (id, rev_year) ON UPDATE CASCADE
		)`)
		tk.MustExec(`CREATE TABLE g_pin (
			id INT PRIMARY KEY,
			p_id INT,
			p_rev_year INT,
			KEY (p_id, p_rev_year),
			CONSTRAINT fk_gpin FOREIGN KEY (p_id, p_rev_year) REFERENCES g_parent (id, rev_year)
		)`)
		tk.MustExec(`CREATE TABLE g_note (
			id INT PRIMARY KEY,
			txt VARCHAR(10),
			doc_id INT,
			doc_rev_ts DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
			doc_rev_year INT AS (YEAR(doc_rev_ts)) STORED,
			KEY (doc_id, doc_rev_year),
			CONSTRAINT fk_gnote FOREIGN KEY (doc_id, doc_rev_year) REFERENCES g_parent (id, rev_year)
		)`)

		tk.MustExec(fmt.Sprintf(
			"INSERT INTO g_parent (id, body, rev_ts) VALUES (1, 'a1', '%s'), (2, 'b1', '%s'), (3, 'c1', '%s')",
			oldTS, oldTS, oldTS,
		))
		tk.MustExec("INSERT INTO g_snap VALUES (10, 1, 2020), (20, 2, 2020)")
		tk.MustExec("INSERT INTO g_pin VALUES (30, 3, 2020)")

		tk.MustExec("UPDATE g_parent SET body = 'a2' WHERE id = 1")
		tk.MustExec("INSERT INTO g_parent (id, body) VALUES (2, 'x') ON DUPLICATE KEY UPDATE body = 'b2'")
		tk.MustGetDBError("UPDATE g_parent SET body = 'c2' WHERE id = 3", plannererrors.ErrRowIsReferenced2)
		tk.MustGetDBError("INSERT INTO g_parent (id, body) VALUES (3, 'x') ON DUPLICATE KEY UPDATE body = 'c3'", plannererrors.ErrRowIsReferenced2)

		tk.MustQuery("SELECT id, rev_year > 2020 FROM g_parent ORDER BY id").Check(testkit.Rows(
			"1 1",
			"2 1",
			"3 0",
		))
		tk.MustQuery(`SELECT s.id, s.p_rev_year = p.rev_year FROM g_snap s JOIN g_parent p ON p.id = s.p_id ORDER BY s.id`).Check(testkit.Rows(
			"10 1",
			"20 1",
		))

		// Child-side STORED generated column depending on ON UPDATE CURRENT_TIMESTAMP.
		tk.MustExec(fmt.Sprintf("INSERT INTO g_note (id, txt, doc_id, doc_rev_ts) VALUES (1, 'n1', 3, '%s')", oldTS))
		tk.MustGetDBError("UPDATE g_note SET txt = 'n2' WHERE id = 1", plannererrors.ErrNoReferencedRow2)

		// Stored generated column declared BEFORE the ON UPDATE CURRENT_TIMESTAMP column.
		tk.MustExec(`CREATE TABLE g_parent_before (
			id INT PRIMARY KEY,
			rev_year INT AS (YEAR(rev_ts)) STORED,
			body VARCHAR(20),
			rev_ts DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
			UNIQUE KEY uk_gpb (id, rev_year)
		)`)
		tk.MustExec(`CREATE TABLE g_snap_before (
			id INT PRIMARY KEY,
			p_id INT,
			p_rev_year INT,
			KEY (p_id, p_rev_year),
			CONSTRAINT fk_gsnap_before FOREIGN KEY (p_id, p_rev_year) REFERENCES g_parent_before (id, rev_year) ON UPDATE CASCADE
		)`)
		tk.MustExec(`CREATE TABLE g_pin_before (
			id INT PRIMARY KEY,
			p_id INT,
			p_rev_year INT,
			KEY (p_id, p_rev_year),
			CONSTRAINT fk_gpin_before FOREIGN KEY (p_id, p_rev_year) REFERENCES g_parent_before (id, rev_year)
		)`)
		tk.MustExec(`CREATE TABLE g_note_before (
			id INT PRIMARY KEY,
			doc_rev_year INT AS (YEAR(doc_rev_ts)) STORED,
			txt VARCHAR(10),
			doc_id INT,
			doc_rev_ts DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
			KEY (doc_id, doc_rev_year),
			CONSTRAINT fk_gnote_before FOREIGN KEY (doc_id, doc_rev_year) REFERENCES g_parent_before (id, rev_year)
		)`)
		tk.MustExec(fmt.Sprintf(
			"INSERT INTO g_parent_before (id, body, rev_ts) VALUES (1, 'a1', '%s'), (2, 'b1', '%s'), (3, 'c1', '%s')",
			oldTS, oldTS, oldTS,
		))
		tk.MustExec("INSERT INTO g_snap_before VALUES (10, 1, 2020), (20, 2, 2020)")
		tk.MustExec("INSERT INTO g_pin_before VALUES (30, 3, 2020)")

		tk.MustExec("UPDATE g_parent_before SET body = 'a2' WHERE id = 1")
		tk.MustExec("INSERT INTO g_parent_before (id, body) VALUES (2, 'x') ON DUPLICATE KEY UPDATE body = 'b2'")
		tk.MustGetDBError("INSERT INTO g_parent_before (id, body) VALUES (3, 'x') ON DUPLICATE KEY UPDATE body = 'c2'", plannererrors.ErrRowIsReferenced2)
		// Plain INSERT duplicate key must still fail with 1062 rather than acting as an upsert.
		tk.MustGetDBError("INSERT INTO g_parent_before (id, body) VALUES (3, 'dup')", kv.ErrKeyExists)

		tk.MustQuery("SELECT id, rev_year > 2020 FROM g_parent_before ORDER BY id").Check(testkit.Rows(
			"1 1",
			"2 1",
			"3 0",
		))
		tk.MustQuery(`SELECT s.id, s.p_rev_year = p.rev_year FROM g_snap_before s JOIN g_parent_before p ON p.id = s.p_id ORDER BY s.id`).Check(testkit.Rows(
			"10 1",
			"20 1",
		))

		tk.MustExec(fmt.Sprintf("INSERT INTO g_note_before (id, txt, doc_id, doc_rev_ts) VALUES (1, 'n1', 3, '%s')", oldTS))
		tk.MustGetDBError("UPDATE g_note_before SET txt = 'n2' WHERE id = 1", plannererrors.ErrNoReferencedRow2)
		tk.MustGetDBError(fmt.Sprintf(
			"INSERT INTO g_note_before (id, txt, doc_id, doc_rev_ts) VALUES (1, 'x', 3, '%s') ON DUPLICATE KEY UPDATE txt = 'n2'",
			oldTS,
		), plannererrors.ErrNoReferencedRow2)
	})
}
