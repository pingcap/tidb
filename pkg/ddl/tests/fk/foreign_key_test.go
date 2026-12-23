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

package ddl_test

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl/testutil"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/sessiontxn"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/stretchr/testify/require"
)

func TestCreateTableWithForeignKeyMetaInfo(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("use test")
	tk.MustExec("create table t1 (id int key, a int,b int as (a) virtual);")
	tk.MustExec("create database test2")
	tk.MustExec("use test2")
	tk.MustExec("create table t2 (id int key, b int, foreign key fk_b(b) references test.t1(id) ON UPDATE RESTRICT ON DELETE CASCADE)")
	tb1Info := getTableInfo(t, dom, "test", "t1")
	tb2Info := getTableInfo(t, dom, "test2", "t2")
	require.Equal(t, 1, len(dom.InfoSchema().GetTableReferredForeignKeys("test", "t1")))
	require.Equal(t, 0, len(dom.InfoSchema().GetTableReferredForeignKeys("test2", "t2")))
	require.Equal(t, 0, len(tb1Info.ForeignKeys))
	tb1ReferredFKs := getTableInfoReferredForeignKeys(t, dom, "test", "t1")
	require.Equal(t, 1, len(tb1ReferredFKs))
	require.Equal(t, model.ReferredFKInfo{
		Cols:        []ast.CIStr{ast.NewCIStr("id")},
		ChildSchema: ast.NewCIStr("test2"),
		ChildTable:  ast.NewCIStr("t2"),
		ChildFKName: ast.NewCIStr("fk_b"),
	}, *tb1ReferredFKs[0])
	tb2ReferredFKs := getTableInfoReferredForeignKeys(t, dom, "test2", "t2")
	require.Equal(t, 0, len(tb2ReferredFKs))
	require.Equal(t, 1, len(tb2Info.ForeignKeys))
	require.Equal(t, model.FKInfo{
		ID:        1,
		Name:      ast.NewCIStr("fk_b"),
		RefSchema: ast.NewCIStr("test"),
		RefTable:  ast.NewCIStr("t1"),
		RefCols:   []ast.CIStr{ast.NewCIStr("id")},
		Cols:      []ast.CIStr{ast.NewCIStr("b")},
		OnDelete:  2,
		OnUpdate:  1,
		State:     model.StatePublic,
		Version:   1,
	}, *tb2Info.ForeignKeys[0])
	// Auto create index for foreign key usage.
	require.Equal(t, 1, len(tb2Info.Indices))
	require.Equal(t, "fk_b", tb2Info.Indices[0].Name.L)
	require.Equal(t, "`test2`.`t2`, CONSTRAINT `fk_b` FOREIGN KEY (`b`) REFERENCES `test`.`t1` (`id`) ON DELETE CASCADE ON UPDATE RESTRICT", tb2Info.ForeignKeys[0].String("test2", "t2"))

	tk.MustExec("create table t3 (id int, b int, index idx_b(b), foreign key fk_b(b) references t2(id) ON UPDATE SET NULL ON DELETE NO ACTION)")
	tb2Info = getTableInfo(t, dom, "test2", "t2")
	tb3Info := getTableInfo(t, dom, "test2", "t3")
	require.Equal(t, 1, len(dom.InfoSchema().GetTableReferredForeignKeys("test2", "t2")))
	require.Equal(t, 0, len(dom.InfoSchema().GetTableReferredForeignKeys("test2", "t3")))
	require.Equal(t, 1, len(tb2Info.ForeignKeys))
	tb2ReferredFKs = getTableInfoReferredForeignKeys(t, dom, "test2", "t2")
	require.Equal(t, 1, len(tb2ReferredFKs))
	require.Equal(t, model.ReferredFKInfo{
		Cols:        []ast.CIStr{ast.NewCIStr("id")},
		ChildSchema: ast.NewCIStr("test2"),
		ChildTable:  ast.NewCIStr("t3"),
		ChildFKName: ast.NewCIStr("fk_b"),
	}, *tb2ReferredFKs[0])
	tb3ReferredFKs := getTableInfoReferredForeignKeys(t, dom, "test2", "t3")
	require.Equal(t, 0, len(tb3ReferredFKs))
	require.Equal(t, 1, len(tb3Info.ForeignKeys))
	require.Equal(t, model.FKInfo{
		ID:        1,
		Name:      ast.NewCIStr("fk_b"),
		RefSchema: ast.NewCIStr("test2"),
		RefTable:  ast.NewCIStr("t2"),
		RefCols:   []ast.CIStr{ast.NewCIStr("id")},
		Cols:      []ast.CIStr{ast.NewCIStr("b")},
		OnDelete:  4,
		OnUpdate:  3,
		State:     model.StatePublic,
		Version:   1,
	}, *tb3Info.ForeignKeys[0])
	require.Equal(t, 1, len(tb3Info.Indices))
	require.Equal(t, "idx_b", tb3Info.Indices[0].Name.L)
	require.Equal(t, "`test2`.`t3`, CONSTRAINT `fk_b` FOREIGN KEY (`b`) REFERENCES `t2` (`id`) ON DELETE NO ACTION ON UPDATE SET NULL", tb3Info.ForeignKeys[0].String("test2", "t3"))

	tk.MustExec("create table t5 (id int key, a int, b int, foreign key (a) references t5(id));")
	tb5Info := getTableInfo(t, dom, "test2", "t5")
	require.Equal(t, 1, len(dom.InfoSchema().GetTableReferredForeignKeys("test2", "t5")))
	require.Equal(t, 1, len(tb5Info.ForeignKeys))
	tb5ReferredFKs := getTableInfoReferredForeignKeys(t, dom, "test2", "t5")
	require.Equal(t, 1, len(tb5ReferredFKs))
	require.Equal(t, model.ReferredFKInfo{
		Cols:        []ast.CIStr{ast.NewCIStr("id")},
		ChildSchema: ast.NewCIStr("test2"),
		ChildTable:  ast.NewCIStr("t5"),
		ChildFKName: ast.NewCIStr("fk_1"),
	}, *tb5ReferredFKs[0])
	require.Equal(t, model.FKInfo{
		ID:        1,
		Name:      ast.NewCIStr("fk_1"),
		RefSchema: ast.NewCIStr("test2"),
		RefTable:  ast.NewCIStr("t5"),
		RefCols:   []ast.CIStr{ast.NewCIStr("id")},
		Cols:      []ast.CIStr{ast.NewCIStr("a")},
		State:     model.StatePublic,
		Version:   1,
	}, *tb5Info.ForeignKeys[0])
	require.Equal(t, 1, len(tb5Info.Indices))
	require.Equal(t, "fk_1", tb5Info.Indices[0].Name.L)

	tk.MustExec("create table partial_parent (id int key)")
	tk.MustExec("create table partial_child_unsafe (id int key, pid int, marker int, index unsafe_pid(pid) where marker is not null, foreign key fk_pid(pid) references partial_parent(id))")
	partialUnsafeInfo := getTableInfo(t, dom, "test2", "partial_child_unsafe")
	require.Equal(t, 2, len(partialUnsafeInfo.Indices))
	require.Equal(t, "unsafe_pid", partialUnsafeInfo.Indices[0].Name.L)
	require.Equal(t, "fk_pid", partialUnsafeInfo.Indices[1].Name.L)

	tk.MustExec("create table partial_child_safe (id int key, pid int, index safe_pid(pid) where pid is not null, foreign key fk_pid(pid) references partial_parent(id))")
	partialSafeInfo := getTableInfo(t, dom, "test2", "partial_child_safe")
	require.Equal(t, 1, len(partialSafeInfo.Indices))
	require.Equal(t, "safe_pid", partialSafeInfo.Indices[0].Name.L)

	require.Equal(t, 1, len(dom.InfoSchema().GetTableReferredForeignKeys("test", "t1")))
	require.Equal(t, 1, len(dom.InfoSchema().GetTableReferredForeignKeys("test2", "t2")))
	require.Equal(t, 0, len(dom.InfoSchema().GetTableReferredForeignKeys("test2", "t3")))
	require.Equal(t, 1, len(dom.InfoSchema().GetTableReferredForeignKeys("test2", "t5")))

	tk.MustExec("set @@global.tidb_enable_foreign_key=0")
	tk.MustExec("drop database test2")
	require.Equal(t, 0, len(dom.InfoSchema().GetTableReferredForeignKeys("test2", "t2")))
	require.Equal(t, 0, len(dom.InfoSchema().GetTableReferredForeignKeys("test2", "t3")))
	require.Equal(t, 0, len(dom.InfoSchema().GetTableReferredForeignKeys("test2", "t5")))
}

func TestCreateTableWithForeignKeyMetaInfo2(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("create database test2")
	tk.MustExec("set @@foreign_key_checks=0")
	tk.MustExec("use test2")
	tk.MustExec("create table t2 (id int key, b int, foreign key fk_b(b) references test.t1(id) ON UPDATE RESTRICT ON DELETE CASCADE)")
	tk.MustExec("use test")
	tk.MustExec("create table t1 (id int key, a int, b int as (a) virtual);")
	tb1Info := getTableInfo(t, dom, "test", "t1")
	tb2Info := getTableInfo(t, dom, "test2", "t2")
	require.Equal(t, 0, len(tb1Info.ForeignKeys))
	tb1ReferredFKs := getTableInfoReferredForeignKeys(t, dom, "test", "t1")
	require.Equal(t, 1, len(tb1ReferredFKs))
	require.Equal(t, model.ReferredFKInfo{
		Cols:        []ast.CIStr{ast.NewCIStr("id")},
		ChildSchema: ast.NewCIStr("test2"),
		ChildTable:  ast.NewCIStr("t2"),
		ChildFKName: ast.NewCIStr("fk_b"),
	}, *tb1ReferredFKs[0])
	tb2ReferredFKs := getTableInfoReferredForeignKeys(t, dom, "test2", "t2")
	require.Equal(t, 0, len(tb2ReferredFKs))
	require.Equal(t, 1, len(tb2Info.ForeignKeys))
	require.Equal(t, model.FKInfo{
		ID:        1,
		Name:      ast.NewCIStr("fk_b"),
		RefSchema: ast.NewCIStr("test"),
		RefTable:  ast.NewCIStr("t1"),
		RefCols:   []ast.CIStr{ast.NewCIStr("id")},
		Cols:      []ast.CIStr{ast.NewCIStr("b")},
		OnDelete:  2,
		OnUpdate:  1,
		State:     model.StatePublic,
		Version:   1,
	}, *tb2Info.ForeignKeys[0])
	// Auto create index for foreign key usage.
	require.Equal(t, 1, len(tb2Info.Indices))
	require.Equal(t, "fk_b", tb2Info.Indices[0].Name.L)
	require.Equal(t, "`test2`.`t2`, CONSTRAINT `fk_b` FOREIGN KEY (`b`) REFERENCES `test`.`t1` (`id`) ON DELETE CASCADE ON UPDATE RESTRICT", tb2Info.ForeignKeys[0].String("test2", "t2"))

	tk.MustExec("create table t3 (id int key, a int, foreign key fk_a(a) references test.t1(id) ON DELETE CASCADE ON UPDATE RESTRICT, foreign key fk_a2(a) references test2.t2(id))")
	tb1Info = getTableInfo(t, dom, "test", "t1")
	tb3Info := getTableInfo(t, dom, "test", "t3")
	require.Equal(t, 0, len(tb1Info.ForeignKeys))
	tb1ReferredFKs = getTableInfoReferredForeignKeys(t, dom, "test", "t1")
	require.Equal(t, 2, len(tb1ReferredFKs))
	require.Equal(t, model.ReferredFKInfo{
		Cols:        []ast.CIStr{ast.NewCIStr("id")},
		ChildSchema: ast.NewCIStr("test"),
		ChildTable:  ast.NewCIStr("t3"),
		ChildFKName: ast.NewCIStr("fk_a"),
	}, *tb1ReferredFKs[0])
	require.Equal(t, model.ReferredFKInfo{
		Cols:        []ast.CIStr{ast.NewCIStr("id")},
		ChildSchema: ast.NewCIStr("test2"),
		ChildTable:  ast.NewCIStr("t2"),
		ChildFKName: ast.NewCIStr("fk_b"),
	}, *tb1ReferredFKs[1])
	tb3ReferredFKs := getTableInfoReferredForeignKeys(t, dom, "test", "t3")
	require.Equal(t, 0, len(tb3ReferredFKs))
	require.Equal(t, 2, len(tb3Info.ForeignKeys))
	require.Equal(t, model.FKInfo{
		ID:        1,
		Name:      ast.NewCIStr("fk_a"),
		RefSchema: ast.NewCIStr("test"),
		RefTable:  ast.NewCIStr("t1"),
		RefCols:   []ast.CIStr{ast.NewCIStr("id")},
		Cols:      []ast.CIStr{ast.NewCIStr("a")},
		OnDelete:  2,
		OnUpdate:  1,
		State:     model.StatePublic,
		Version:   1,
	}, *tb3Info.ForeignKeys[0])
	require.Equal(t, model.FKInfo{
		ID:        2,
		Name:      ast.NewCIStr("fk_a2"),
		RefSchema: ast.NewCIStr("test2"),
		RefTable:  ast.NewCIStr("t2"),
		RefCols:   []ast.CIStr{ast.NewCIStr("id")},
		Cols:      []ast.CIStr{ast.NewCIStr("a")},
		State:     model.StatePublic,
		Version:   1,
	}, *tb3Info.ForeignKeys[1])
	// Auto create index for foreign key usage.
	require.Equal(t, 1, len(tb3Info.Indices))
	require.Equal(t, "fk_a", tb3Info.Indices[0].Name.L)
	require.Equal(t, "`test`.`t3`, CONSTRAINT `fk_a` FOREIGN KEY (`a`) REFERENCES `t1` (`id`) ON DELETE CASCADE ON UPDATE RESTRICT", tb3Info.ForeignKeys[0].String("test", "t3"))
	require.Equal(t, "`test`.`t3`, CONSTRAINT `fk_a2` FOREIGN KEY (`a`) REFERENCES `test2`.`t2` (`id`)", tb3Info.ForeignKeys[1].String("test", "t3"))

	tk.MustExec("set @@foreign_key_checks=0")
	tk.MustExec("drop table test2.t2")
	tb1Info = getTableInfo(t, dom, "test", "t1")
	tb3Info = getTableInfo(t, dom, "test", "t3")
	require.Equal(t, 0, len(tb1Info.ForeignKeys))
	tb1ReferredFKs = getTableInfoReferredForeignKeys(t, dom, "test", "t1")
	require.Equal(t, 1, len(tb1ReferredFKs))
	require.Equal(t, model.ReferredFKInfo{
		Cols:        []ast.CIStr{ast.NewCIStr("id")},
		ChildSchema: ast.NewCIStr("test"),
		ChildTable:  ast.NewCIStr("t3"),
		ChildFKName: ast.NewCIStr("fk_a"),
	}, *tb1ReferredFKs[0])
	tb3ReferredFKs = getTableInfoReferredForeignKeys(t, dom, "test", "t3")
	require.Equal(t, 0, len(tb3ReferredFKs))
	require.Equal(t, 2, len(tb3Info.ForeignKeys))
	require.Equal(t, model.FKInfo{
		ID:        1,
		Name:      ast.NewCIStr("fk_a"),
		RefSchema: ast.NewCIStr("test"),
		RefTable:  ast.NewCIStr("t1"),
		RefCols:   []ast.CIStr{ast.NewCIStr("id")},
		Cols:      []ast.CIStr{ast.NewCIStr("a")},
		OnDelete:  2,
		OnUpdate:  1,
		State:     model.StatePublic,
		Version:   1,
	}, *tb3Info.ForeignKeys[0])
	require.Equal(t, model.FKInfo{
		ID:        2,
		Name:      ast.NewCIStr("fk_a2"),
		RefSchema: ast.NewCIStr("test2"),
		RefTable:  ast.NewCIStr("t2"),
		RefCols:   []ast.CIStr{ast.NewCIStr("id")},
		Cols:      []ast.CIStr{ast.NewCIStr("a")},
		State:     model.StatePublic,
		Version:   1,
	}, *tb3Info.ForeignKeys[1])
}

func TestCreateTableWithForeignKeyMetaInfo3(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("use test")
	tk.MustExec("create table t1 (id int key, a int, b int as (a) virtual);")
	tk.MustExec("create table t2 (id int key, b int, foreign key fk_b(b) references test.t1(id))")
	tk.MustExec("create table t3 (id int key, b int, foreign key fk_b(b) references test.t1(id))")
	tk.MustExec("create table t4 (id int key, b int, foreign key fk_b(b) references test.t1(id))")
	tb1ReferredFKs := getTableInfoReferredForeignKeys(t, dom, "test", "t1")
	tk.MustExec("drop table t3")
	tk.MustExec("create table t5 (id int key, b int, foreign key fk_b(b) references test.t1(id))")
	require.Equal(t, 3, len(tb1ReferredFKs))
	require.Equal(t, "t2", tb1ReferredFKs[0].ChildTable.L)
	require.Equal(t, "t3", tb1ReferredFKs[1].ChildTable.L)
	require.Equal(t, "t4", tb1ReferredFKs[2].ChildTable.L)
}

func TestCreateTableWithForeignKeyPrivilegeCheck(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("create user 'u1'@'%' identified by '';")
	tk.MustExec("grant create on *.* to 'u1'@'%';")
	tk.MustExec("create table t1 (id int key);")

	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	tk2.Session().Auth(&auth.UserIdentity{Username: "u1", Hostname: "localhost", CurrentUser: true, AuthUsername: "u1", AuthHostname: "%"}, nil, []byte("012345678901234567890"), nil)
	err := tk2.ExecToErr("create table t2 (a int, foreign key fk(a) references t1(id));")
	require.Error(t, err)
	require.Equal(t, "[planner:1142]REFERENCES command denied to user 'u1'@'%' for table 't1'", err.Error())

	tk.MustExec("grant references on test.t1 to 'u1'@'%';")
	tk2.MustExec("create table t2 (a int, foreign key fk(a) references t1(id));")
	tk2.MustExec("create table t3 (id int key)")
	err = tk2.ExecToErr("create table t4 (a int, foreign key fk(a) references t1(id), foreign key (a) references t3(id));")
	require.Error(t, err)
	require.Equal(t, "[planner:1142]REFERENCES command denied to user 'u1'@'%' for table 't3'", err.Error())

	tk.MustExec("grant references on test.t3 to 'u1'@'%';")
	tk2.MustExec("create table t4 (a int, foreign key fk(a) references t1(id), foreign key (a) references t3(id));")
}

func TestAlterTableWithForeignKeyPrivilegeCheck(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create user 'u1'@'%' identified by '';")
	tk.MustExec("grant create,alter on *.* to 'u1'@'%';")
	tk.MustExec("create table t1 (id int key);")
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	tk2.Session().Auth(&auth.UserIdentity{Username: "u1", Hostname: "localhost", CurrentUser: true, AuthUsername: "u1", AuthHostname: "%"}, nil, []byte("012345678901234567890"), nil)
	tk2.MustExec("create table t2 (a int)")
	err := tk2.ExecToErr("alter table t2 add foreign key (a) references t1 (id) on update cascade")
	require.Error(t, err)
	require.Equal(t, "[planner:1142]REFERENCES command denied to user 'u1'@'%' for table 't1'", err.Error())
	tk.MustExec("grant references on test.t1 to 'u1'@'%';")
	tk2.MustExec("alter table t2 add foreign key (a) references t1 (id) on update cascade")
}

func TestRenameTableWithForeignKeyMetaInfo(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("create database test2")
	tk.MustExec("create database test3")
	tk.MustExec("use test")
	tk.MustExec("create table t1 (id int key, a int, b int, foreign key fk(a) references t1(id))")
	tk.MustExec("rename table test.t1 to test2.t2")
	// check the schema diff
	diff := getLatestSchemaDiff(t, tk)
	require.Equal(t, model.ActionRenameTable, diff.Type)
	require.Equal(t, 0, len(diff.AffectedOpts))
	tk.MustQuery("show create table test2.t2").Check(testkit.Rows("t2 CREATE TABLE `t2` (\n" +
		"  `id` int(11) NOT NULL,\n" +
		"  `a` int(11) DEFAULT NULL,\n" +
		"  `b` int(11) DEFAULT NULL,\n" +
		"  PRIMARY KEY (`id`) /*T![clustered_index] CLUSTERED */,\n" +
		"  KEY `fk` (`a`),\n" +
		"  CONSTRAINT `fk` FOREIGN KEY (`a`) REFERENCES `t2` (`id`)\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
	tblInfo := getTableInfo(t, dom, "test2", "t2")
	tbReferredFKs := getTableInfoReferredForeignKeys(t, dom, "test2", "t2")
	require.Equal(t, 1, len(tblInfo.ForeignKeys))
	require.Equal(t, 1, len(tbReferredFKs))
	require.Equal(t, model.ReferredFKInfo{
		Cols:        []ast.CIStr{ast.NewCIStr("id")},
		ChildSchema: ast.NewCIStr("test2"),
		ChildTable:  ast.NewCIStr("t2"),
		ChildFKName: ast.NewCIStr("fk"),
	}, *tbReferredFKs[0])
	require.Equal(t, model.FKInfo{
		ID:        1,
		Name:      ast.NewCIStr("fk"),
		RefSchema: ast.NewCIStr("test2"),
		RefTable:  ast.NewCIStr("t2"),
		RefCols:   []ast.CIStr{ast.NewCIStr("id")},
		Cols:      []ast.CIStr{ast.NewCIStr("a")},
		State:     model.StatePublic,
		Version:   1,
	}, *tblInfo.ForeignKeys[0])

	tk.MustExec("drop table test2.t2")
	tk.MustExec("use test")
	tk.MustExec("create table t1 (id int key, a int, b int as (a) virtual);")
	tk.MustExec("create table t2 (id int key, b int, foreign key fk_b(b) references test.t1(id))")
	tk.MustExec("use test2")
	tk.MustExec("rename table test.t2 to test2.tt2")
	// check the schema diff
	diff = getLatestSchemaDiff(t, tk)
	require.Equal(t, model.ActionRenameTable, diff.Type)
	require.Equal(t, 0, len(diff.AffectedOpts))
	tb1Info := getTableInfo(t, dom, "test", "t1")
	tb2Info := getTableInfo(t, dom, "test2", "tt2")
	require.Equal(t, 0, len(tb1Info.ForeignKeys))
	tb1ReferredFKs := getTableInfoReferredForeignKeys(t, dom, "test", "t1")
	require.Equal(t, 1, len(tb1ReferredFKs))
	require.Equal(t, model.ReferredFKInfo{
		Cols:        []ast.CIStr{ast.NewCIStr("id")},
		ChildSchema: ast.NewCIStr("test2"),
		ChildTable:  ast.NewCIStr("tt2"),
		ChildFKName: ast.NewCIStr("fk_b"),
	}, *tb1ReferredFKs[0])
	tb2ReferredFKs := getTableInfoReferredForeignKeys(t, dom, "test2", "tt2")
	require.Equal(t, 0, len(tb2ReferredFKs))
	require.Equal(t, 1, len(tb2Info.ForeignKeys))
	require.Equal(t, model.FKInfo{
		ID:        1,
		Name:      ast.NewCIStr("fk_b"),
		RefSchema: ast.NewCIStr("test"),
		RefTable:  ast.NewCIStr("t1"),
		RefCols:   []ast.CIStr{ast.NewCIStr("id")},
		Cols:      []ast.CIStr{ast.NewCIStr("b")},
		State:     model.StatePublic,
		Version:   1,
	}, *tb2Info.ForeignKeys[0])
	// Auto create index for foreign key usage.
	require.Equal(t, 1, len(tb2Info.Indices))
	require.Equal(t, "fk_b", tb2Info.Indices[0].Name.L)
	require.Equal(t, "`test2`.`tt2`, CONSTRAINT `fk_b` FOREIGN KEY (`b`) REFERENCES `test`.`t1` (`id`)", tb2Info.ForeignKeys[0].String("test2", "tt2"))

	tk.MustExec("rename table test.t1 to test3.tt1")
	tb1ReferredFKs = getTableInfoReferredForeignKeys(t, dom, "test3", "tt1")
	require.Equal(t, 1, len(tb1ReferredFKs))
	require.Equal(t, 1, len(tb1ReferredFKs[0].Cols))
	// check the schema diff
	diff = getLatestSchemaDiff(t, tk)
	require.Equal(t, model.ActionRenameTable, diff.Type)
	require.Equal(t, 0, len(diff.AffectedOpts))
	require.Equal(t, model.ReferredFKInfo{
		Cols:        []ast.CIStr{ast.NewCIStr("id")},
		ChildSchema: ast.NewCIStr("test2"),
		ChildTable:  ast.NewCIStr("tt2"),
		ChildFKName: ast.NewCIStr("fk_b"),
	}, *tb1ReferredFKs[0])
	tbl2Info := getTableInfo(t, dom, "test2", "tt2")
	tb2ReferredFKs = getTableInfoReferredForeignKeys(t, dom, "test2", "tt2")
	require.Equal(t, 0, len(tb2ReferredFKs))
	require.Equal(t, 1, len(tbl2Info.ForeignKeys))
	require.Equal(t, model.FKInfo{
		ID:        1,
		Name:      ast.NewCIStr("fk_b"),
		RefSchema: ast.NewCIStr("test3"),
		RefTable:  ast.NewCIStr("tt1"),
		RefCols:   []ast.CIStr{ast.NewCIStr("id")},
		Cols:      []ast.CIStr{ast.NewCIStr("b")},
		State:     model.StatePublic,
		Version:   1,
	}, *tbl2Info.ForeignKeys[0])
	tk.MustQuery("show create table test2.tt2").Check(testkit.Rows("tt2 CREATE TABLE `tt2` (\n" +
		"  `id` int(11) NOT NULL,\n" +
		"  `b` int(11) DEFAULT NULL,\n" +
		"  PRIMARY KEY (`id`) /*T![clustered_index] CLUSTERED */,\n" +
		"  KEY `fk_b` (`b`),\n" +
		"  CONSTRAINT `fk_b` FOREIGN KEY (`b`) REFERENCES `test3`.`tt1` (`id`)\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
}

func TestRenameReferredTableToAnotherDatabaseWithSameName(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("create database db0")
	tk.MustExec("create database db1")
	tk.MustExec("use db0")
	tk.MustExec("create table parent (id int primary key)")
	tk.MustExec("create table child (id int, constraint fk0 foreign key (id) references parent(id))")
	tk.MustExec("insert into parent values (1)")
	tk.MustExec("rename table parent to db1.parent")

	childInfo := getTableInfo(t, dom, "db0", "child")
	require.Equal(t, 1, len(childInfo.ForeignKeys))
	require.Equal(t, "db1", childInfo.ForeignKeys[0].RefSchema.L)
	require.Equal(t, "parent", childInfo.ForeignKeys[0].RefTable.L)
	tk.MustQuery("select unique_constraint_schema, referenced_table_name from information_schema.referential_constraints " +
		"where constraint_schema = 'db0' and constraint_name = 'fk0'").Check(testkit.Rows("db1 parent"))
	require.Equal(t, 1, len(getTableInfoReferredForeignKeys(t, dom, "db1", "parent")))
	require.Equal(t, 0, len(getTableInfoReferredForeignKeys(t, dom, "db0", "parent")))

	tk.MustExec("insert into child values (1)")
	tk.MustGetDBError("insert into child values (2)", plannererrors.ErrNoReferencedRow2)
	tk.MustGetDBError("delete from db1.parent where id = 1", plannererrors.ErrRowIsReferenced2)

	tk.MustExec("create table db1.other (id int)")
	tk.MustExec("rename table db1.parent to db0.parent, db1.other to db0.other")
	childInfo = getTableInfo(t, dom, "db0", "child")
	require.Equal(t, "db0", childInfo.ForeignKeys[0].RefSchema.L)
	tk.MustGetDBError("insert into child values (2)", plannererrors.ErrNoReferencedRow2)
}

func TestRenameReferredTableInSameDatabase(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("use test")
	tk.MustExec("create table parent (id int primary key)")
	tk.MustExec("create table child (id int, constraint fk0 foreign key (id) references parent(id))")
	tk.MustExec("insert into parent values (1)")
	tk.MustExec("rename table parent to parent2")

	childInfo := getTableInfo(t, dom, "test", "child")
	require.Equal(t, "test", childInfo.ForeignKeys[0].RefSchema.L)
	require.Equal(t, "parent2", childInfo.ForeignKeys[0].RefTable.L)
	require.Equal(t, 1, len(getTableInfoReferredForeignKeys(t, dom, "test", "parent2")))
	tk.MustExec("insert into child values (1)")
	tk.MustGetDBError("insert into child values (2)", plannererrors.ErrNoReferencedRow2)
}

func TestRenameTablesMovesChildBetweenReferredTables(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	testkit.NewTestKit(t, store).MustExec("set @@global.tidb_enable_foreign_key=1")

	cases := []struct {
		rename string
		schema string
		child  string
		p, r   string
	}{
		{"rename table d0.p to d1.p, d0.c to d1.c, d0.r to d1.r", "d1", "c", "p", "r"},
		{"rename table d0.p to d0.p2, d0.c to d0.c2, d0.r to d0.r2", "d0", "c2", "p2", "r2"},
		{"rename table d0.p to d1.p, d0.c to d1.c, d1.c to d1.c2, d0.r to d1.r", "d1", "c2", "p", "r"},
	}
	for _, ca := range cases {
		t.Run(ca.rename, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("set @@foreign_key_checks=1")
			tk.MustExec("drop database if exists d0")
			tk.MustExec("drop database if exists d1")
			tk.MustExec("create database d0")
			tk.MustExec("create database d1")
			tk.MustExec("create table d0.p (id int primary key)")
			tk.MustExec("create table d0.r (id int primary key)")
			tk.MustExec("create table d0.c (a int, b int, " +
				"constraint fk_p foreign key (a) references d0.p(id), constraint fk_r foreign key (b) references d0.r(id))")
			tk.MustExec(ca.rename)

			childInfo := getTableInfo(t, dom, ca.schema, ca.child)
			require.Equal(t, ca.child, childInfo.Name.L)
			require.Equal(t, 2, len(childInfo.ForeignKeys))
			for _, fk := range childInfo.ForeignKeys {
				require.Equal(t, ca.schema, fk.RefSchema.L)
			}
			require.Equal(t, ca.p, model.FindFKInfoByName(childInfo.ForeignKeys, "fk_p").RefTable.L)
			require.Equal(t, ca.r, model.FindFKInfoByName(childInfo.ForeignKeys, "fk_r").RefTable.L)

			tk.MustExec(fmt.Sprintf("insert into %s.%s values (1)", ca.schema, ca.p))
			tk.MustExec(fmt.Sprintf("insert into %s.%s values (1)", ca.schema, ca.r))
			tk.MustExec(fmt.Sprintf("insert into %s.%s values (1, 1)", ca.schema, ca.child))
			tk.MustGetDBError(fmt.Sprintf("insert into %s.%s values (2, 1)", ca.schema, ca.child), plannererrors.ErrNoReferencedRow2)
			tk.MustGetDBError(fmt.Sprintf("insert into %s.%s values (1, 2)", ca.schema, ca.child), plannererrors.ErrNoReferencedRow2)
		})
	}
}

func TestCreateTableWithForeignKeyError(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("use test")

	cases := []struct {
		prepare []string
		refer   string
		create  string
		err     string
	}{
		{
			refer:  "create table t1 (id int, a int, b int);",
			create: "create table t2 (a int, b int, foreign key fk_b(b) references T_unknown(b));",
			err:    "[schema:1824]Failed to open the referenced table 'T_unknown'",
		},
		{
			refer:  "create table t1 (id int, a int, b int);",
			create: "create table t2 (a int, b int, foreign key fk_b(b) references t1(c_unknown));",
			err:    "[schema:3734]Failed to add the foreign key constraint. Missing column 'c_unknown' for constraint 'fk_b' in the referenced table 't1'",
		},
		{
			refer:  "create table t1 (id int key, a int, b int);",
			create: "create table t2 (a int, b int, foreign key fk(c_unknown) references t1(id));",
			err:    "[ddl:1072]Key column 'c_unknown' doesn't exist in table",
		},
		{
			refer:  "create table t1 (id int, a int, b int);",
			create: "create table t2 (a int, b int, foreign key fk_b(b) references t1(b));",
			err:    "[schema:1822]Failed to add the foreign key constraint. Missing index for constraint 'fk_b' in the referenced table 't1'",
		},
		{
			refer:  "create table t1 (id int, a int, b int not null, index(b));",
			create: "create table t2 (a int, b int not null, foreign key fk_b(b) references t1(b) on update set null);",
			err:    "[schema:1830]Column 'b' cannot be NOT NULL: needed in a foreign key constraint 'fk_b' SET NULL",
		},
		{
			refer:  "create table t1 (id int, a int, b int not null, index(b));",
			create: "create table t2 (a int, b int not null, foreign key fk_b(b) references t1(b) on delete set null);",
			err:    "[schema:1830]Column 'b' cannot be NOT NULL: needed in a foreign key constraint 'fk_b' SET NULL",
		},
		{
			refer:  "create table t1 (id int key, a int, b int as (a) virtual, index(b));",
			create: "create table t2 (a int, b int, foreign key fk_b(b) references t1(b));",
			err:    "[schema:3733]Foreign key 'fk_b' uses virtual column 'b' which is not supported.",
		},
		{
			refer:  "create table t1 (id int key, a int, b int, index(b));",
			create: "create table t2 (a int, b int as (a) virtual, foreign key fk_b(b) references t1(b));",
			err:    "[schema:3733]Foreign key 'fk_b' uses virtual column 'b' which is not supported.",
		},
		{
			refer:  "create table t1 (id int key, a int);",
			create: "create table t2 (a int, b varchar(10), foreign key fk(b) references t1(id));",
			err:    "[ddl:3780]Referencing column 'b' and referenced column 'id' in foreign key constraint 'fk' are incompatible.",
		},
		{
			refer:  "create table t1 (id int key, a int not null, index(a));",
			create: "create table t2 (a int, b int unsigned, foreign key fk_b(b) references t1(a));",
			err:    "[ddl:3780]Referencing column 'b' and referenced column 'a' in foreign key constraint 'fk_b' are incompatible.",
		},
		{
			refer:  "create table t1 (id int key, a bigint, index(a));",
			create: "create table t2 (a int, b int, foreign key fk_b(b) references t1(a));",
			err:    "[ddl:3780]Referencing column 'b' and referenced column 'a' in foreign key constraint 'fk_b' are incompatible.",
		},
		{
			refer:  "create table t1 (id int key, a varchar(10) charset utf8, index(a));",
			create: "create table t2 (a int, b varchar(10) charset utf8mb4, foreign key fk_b(b) references t1(a));",
			err:    "[ddl:3780]Referencing column 'b' and referenced column 'a' in foreign key constraint 'fk_b' are incompatible.",
		},
		{
			refer:  "create table t1 (id int key, a varchar(10) collate utf8_bin, index(a));",
			create: "create table t2 (a int, b varchar(10) collate utf8mb4_bin, foreign key fk_b(b) references t1(a));",
			err:    "[ddl:3780]Referencing column 'b' and referenced column 'a' in foreign key constraint 'fk_b' are incompatible.",
		},
		{
			refer:  "create table t1 (id int key, a varchar(10));",
			create: "create table t2 (a int, b varchar(10), foreign key fk_b(b) references t1(a));",
			err:    "[schema:1822]Failed to add the foreign key constraint. Missing index for constraint 'fk_b' in the referenced table 't1'",
		},
		{
			refer:  "create table t1 (id int key, a varchar(10), index (a(5)));",
			create: "create table t2 (a int, b varchar(10), foreign key fk_b(b) references t1(a));",
			err:    "[schema:1822]Failed to add the foreign key constraint. Missing index for constraint 'fk_b' in the referenced table 't1'",
		},
		{
			refer:  "create table t1 (id int key, a int, index(a));",
			create: "create table t2 (a int, b int, foreign key fk_b(b) references t1(id, a));",
			err:    "[schema:1239]Incorrect foreign key definition for 'fk_b': Key reference and table reference don't match",
		},
		{
			create: "create table t2 (a int key, foreign key (a) references t2(a));",
			err:    "[schema:1215]Cannot add foreign key constraint",
		},
		{
			create: "create table t2 (a int, b int, index(a,b), index(b,a), foreign key (a,b) references t2(a,b));",
			err:    "[schema:1215]Cannot add foreign key constraint",
		},
		{
			create: "create table t2 (a int, b int, index(a,b), foreign key (a,b) references t2(b,a));",
			err:    "[schema:1822]Failed to add the foreign key constraint. Missing index for constraint 'fk_1' in the referenced table 't2'",
		},
		{
			prepare: []string{
				"set @@foreign_key_checks=0;",
				"create table t2 (a int, b int, index(a), foreign key (a) references t1(id));",
			},
			create: "create table t1 (id int, a int);",
			err:    "[schema:1822]Failed to add the foreign key constraint. Missing index for constraint 'fk_1' in the referenced table 't1'",
		},
		{
			prepare: []string{
				"set @@foreign_key_checks=0;",
				"create table t2 (a int, b int, index(a), foreign key (a) references t1(id));",
			},
			create: "create table t1 (id bigint key, a int);",
			err:    "[ddl:3780]Referencing column 'a' and referenced column 'id' in foreign key constraint 'fk_1' are incompatible.",
		},
		{
			// foreign key is not support in temporary table.
			refer:  "create temporary table t1 (id int key, b int, index(b))",
			create: "create table t2 (a int, b int, foreign key fk(b) references t1(b))",
			err:    "[schema:1824]Failed to open the referenced table 't1'",
		},
		{
			// foreign key is not support in temporary table.
			refer:  "create global temporary table t1 (id int key, b int, index(b)) on commit delete rows",
			create: "create table t2 (a int, b int, foreign key fk(b) references t1(b))",
			err:    "[schema:1215]Cannot add foreign key constraint",
		},
		{
			// foreign key is not support in temporary table.
			refer:  "create table t1 (id int key, b int, index(b))",
			create: "create temporary table t2 (a int, b int, foreign key fk(b) references t1(b))",
			err:    "[schema:1215]Cannot add foreign key constraint",
		},
		{
			// foreign key is not support in temporary table.
			refer:  "create table t1 (id int key, b int, index(b))",
			create: "create global temporary table t2 (a int, b int, foreign key fk(b) references t1(b)) on commit delete rows",
			err:    "[schema:1215]Cannot add foreign key constraint",
		},
		{
			create: "create table t1 (a int, foreign key ``(a) references t1(a));",
			err:    "[ddl:1280]Incorrect index name ''",
		},
		{
			create: "create table t1 (a int, constraint `` foreign key (a) references t1(a));",
			err:    "[ddl:1280]Incorrect index name ''",
		},
		{
			create: "create table t1 (a int, constraint `fk` foreign key (a,a) references t1(a, b));",
			err:    "[schema:1060]Duplicate column name 'a'",
		},
		{
			refer:  "create table t1(a int, b int, index(a,b));",
			create: "create table t2 (a int, b int, foreign key (a,b) references t1(a,a));",
			err:    "[schema:1822]Failed to add the foreign key constraint. Missing index for constraint 'fk_1' in the referenced table 't1'",
		},
		{
			refer:  "create table t1 (id int key, b int, index(b))",
			create: "create table t2 (a int, b int, index fk_1(a), foreign key (b) references t1(b));",
			err:    "[ddl:1061]duplicate key name fk_1",
		},
		{
			refer:  "create table t1 (id int key);",
			create: "create table t2 (id int key, foreign key name5678901234567890123456789012345678901234567890123456789012345(id) references t1(id));",
			err:    "[ddl:1059]Identifier name 'name5678901234567890123456789012345678901234567890123456789012345' is too long",
		},
		{
			refer:  "create table t1 (id int key);",
			create: "create table t2 (id int key, constraint name5678901234567890123456789012345678901234567890123456789012345 foreign key (id) references t1(id));",
			err:    "[ddl:1059]Identifier name 'name5678901234567890123456789012345678901234567890123456789012345' is too long",
		},
		{
			create: "create table t2 (id int key, constraint fk foreign key (id) references name5678901234567890123456789012345678901234567890123456789012345.t1(id));",
			err:    "[ddl:1059]Identifier name 'name5678901234567890123456789012345678901234567890123456789012345' is too long",
		},
		{
			prepare: []string{
				"set @@foreign_key_checks=0;",
			},
			create: "create table t2 (id int key, constraint fk foreign key (id) references name5678901234567890123456789012345678901234567890123456789012345(id));",
			err:    "[ddl:1059]Identifier name 'name5678901234567890123456789012345678901234567890123456789012345' is too long",
		},
		{
			prepare: []string{
				"set @@foreign_key_checks=0;",
			},
			create: "create table t2 (id int key, constraint fk foreign key (id) references t1(name5678901234567890123456789012345678901234567890123456789012345));",
			err:    "[ddl:1059]Identifier name 'name5678901234567890123456789012345678901234567890123456789012345' is too long",
		},
		// Test foreign key with temporary table
		{
			refer:  "create temporary table t1 (id int key);",
			create: "create table t2 (id int key, constraint fk foreign key (id) references t1(id));",
			err:    "[schema:1824]Failed to open the referenced table 't1'",
		},
		{
			refer:  "create table t1 (id int key);",
			create: "create temporary table t2 (id int key, constraint fk foreign key (id) references t1(id));",
			err:    "[schema:1215]Cannot add foreign key constraint",
		},
		// Test foreign key with partition table
		{
			refer:  "create table t1 (id int key) partition by hash(id) partitions 3;",
			create: "create table t2 (id int key, constraint fk foreign key (id) references t1(id));",
			err:    "[schema:1506]Foreign key clause is not yet supported in conjunction with partitioning",
		},
		{
			refer:  "create table t1 (id int key);",
			create: "create table t2 (id int key, constraint fk foreign key (id) references t1(id)) partition by hash(id) partitions 3;",
			err:    "[schema:1506]Foreign key clause is not yet supported in conjunction with partitioning",
		},
	}
	for _, ca := range cases {
		tk.MustExec("drop table if exists t2")
		tk.MustExec("drop table if exists t1")
		tk.MustExec("set @@foreign_key_checks=1")
		for _, sql := range ca.prepare {
			tk.MustExec(sql)
		}
		if ca.refer != "" {
			tk.MustExec(ca.refer)
		}
		err := tk.ExecToErr(ca.create)
		require.Error(t, err, ca.create)
		require.Equal(t, ca.err, err.Error(), ca.create)
	}

	passCases := [][]string{
		{
			"create table t1 (id int key, a int, b int, foreign key fk(a) references t1(id))",
		},
		{
			"create table t1 (id int key, b int not null, index(b))",
			"create table t2 (a int, b int, foreign key fk_b(b) references t1(b));",
		},
		{
			"create table t1 (id int key, a varchar(10), index(a));",
			"create table t2 (a int, b varchar(20), foreign key fk_b(b) references t1(a));",
		},
		{
			"create table t1 (id int key, a decimal(10,5), index(a));",
			"create table t2 (a int, b decimal(20, 10), foreign key fk_b(b) references t1(a));",
		},
		{
			"create table t1 (id int key, a varchar(10), index (a(10)));",
			"create table t2 (a int, b varchar(20), foreign key fk_b(b) references t1(a));",
		},
		{
			"set @@foreign_key_checks=0;",
			"create table t2 (a int, b int, foreign key fk_b(b) references t_unknown(b));",
			"set @@foreign_key_checks=1;",
		},
		{
			"create table t2 (a int, b int, index(a,b), index(b,a), foreign key (a,b) references t2(b,a));",
		},
		{
			"create table t1 (a int key, b int, index(b))",
			"create table t2 (a int, b int, foreign key (a) references t1(a), foreign key (b) references t1(b));",
		},
		{
			"create table t1 (id int key);",
			"create table t2 (id int key, foreign key name567890123456789012345678901234567890123456789012345678901234(id) references t1(id));",
		},
	}
	for _, ca := range passCases {
		tk.MustExec("drop table if exists t2")
		tk.MustExec("drop table if exists t1")
		for _, sql := range ca {
			tk.MustExec(sql)
		}
	}
}

func TestDropChildTableForeignKeyMetaInfo(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("use test")
	tk.MustExec("create table t1 (id int key, a int, b int, CONSTRAINT fk foreign key (a) references t1(id))")
	tb1ReferredFKs := getTableInfoReferredForeignKeys(t, dom, "test", "t1")
	require.Equal(t, 1, len(tb1ReferredFKs))
	tk.MustExec("drop table t1")
	tb1ReferredFKs = getTableInfoReferredForeignKeys(t, dom, "test", "t1")
	require.Equal(t, 0, len(tb1ReferredFKs))

	tk.MustExec("create table t1 (id int key, b int, index(b))")
	tk.MustExec("create table t2 (a int, b int, foreign key fk (a) references t1(b));")
	tb1ReferredFKs = getTableInfoReferredForeignKeys(t, dom, "test", "t1")
	require.Equal(t, 1, len(tb1ReferredFKs))
	tk.MustExec("drop table t2")
	tb1ReferredFKs = getTableInfoReferredForeignKeys(t, dom, "test", "t1")
	require.Equal(t, 0, len(tb1ReferredFKs))
}

func TestDropForeignKeyMetaInfo(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("use test")
	tk.MustExec("create table t1 (id int key, a int, b int, CONSTRAINT fk foreign key (a) references t1(id))")
	tb1ReferredFKs := getTableInfoReferredForeignKeys(t, dom, "test", "t1")
	require.Equal(t, 1, len(tb1ReferredFKs))
	tk.MustExec("alter table t1 drop foreign key fk")
	tbl1Info := getTableInfo(t, dom, "test", "t1")
	tb1ReferredFKs = getTableInfoReferredForeignKeys(t, dom, "test", "t1")
	require.Equal(t, 0, len(tbl1Info.ForeignKeys))
	require.Equal(t, 0, len(tb1ReferredFKs))

	tk.MustExec("drop table t1")
	tk.MustExec("create table t1 (id int key, b int, index(b))")
	tk.MustExec("create table t2 (a int, b int, foreign key fk (a) references t1(b));")
	tb1ReferredFKs = getTableInfoReferredForeignKeys(t, dom, "test", "t1")
	require.Equal(t, 1, len(tb1ReferredFKs))
	tk.MustExec("alter table t2 drop foreign key fk")
	tb1ReferredFKs = getTableInfoReferredForeignKeys(t, dom, "test", "t1")
	require.Equal(t, 0, len(tb1ReferredFKs))
	tbl2Info := getTableInfo(t, dom, "test", "t2")
	require.Equal(t, 0, len(tbl2Info.ForeignKeys))
}

func TestTruncateOrDropTableWithForeignKeyReferred(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("use test")

	cases := []struct {
		prepares    []string
		tbl         string
		truncateErr string
		dropErr     string
	}{
		{
			prepares: []string{
				"create table t1 (id int key, b int not null, index(b))",
				"create table t2 (a int, b int, foreign key fk_b(b) references t1(b));",
			},
			tbl:         "t1",
			truncateErr: "[ddl:1701]Cannot truncate a table referenced in a foreign key constraint (`test`.`t2` CONSTRAINT `fk_b`)",
			dropErr:     "[ddl:3730]Cannot drop table 't1' referenced by a foreign key constraint 'fk_b' on table 't2'.",
		},
		{
			prepares: []string{
				"create table t1 (id int key, a varchar(10), index(a));",
				"create table t2 (a int, b varchar(20), foreign key fk_b(b) references t1(a));",
			},
			tbl:         "t1",
			truncateErr: "[ddl:1701]Cannot truncate a table referenced in a foreign key constraint (`test`.`t2` CONSTRAINT `fk_b`)",
			dropErr:     "[ddl:3730]Cannot drop table 't1' referenced by a foreign key constraint 'fk_b' on table 't2'.",
		},
		{
			prepares: []string{
				"create table t1 (id int key, a varchar(10), index (a(10)));",
				"create table t2 (a int, b varchar(20), foreign key fk_b(b) references t1(a));",
			},
			tbl:         "t1",
			truncateErr: "[ddl:1701]Cannot truncate a table referenced in a foreign key constraint (`test`.`t2` CONSTRAINT `fk_b`)",
			dropErr:     "[ddl:3730]Cannot drop table 't1' referenced by a foreign key constraint 'fk_b' on table 't2'.",
		},
	}

	for _, ca := range cases {
		tk.MustExec("drop table if exists t2")
		tk.MustExec("drop table if exists t1")
		for _, sql := range ca.prepares {
			tk.MustExec(sql)
		}
		truncateSQL := fmt.Sprintf("truncate table %v", ca.tbl)
		tk.MustExec("set @@foreign_key_checks=1;")
		err := tk.ExecToErr(truncateSQL)
		require.Error(t, err)
		require.Equal(t, ca.truncateErr, err.Error())
		dropSQL := fmt.Sprintf("drop table %v", ca.tbl)
		err = tk.ExecToErr(dropSQL)
		require.Error(t, err)
		require.Equal(t, ca.dropErr, err.Error())

		tk.MustExec("set @@foreign_key_checks=0;")
		tk.MustExec(truncateSQL)
	}
	passCases := [][]string{
		{
			"create table t1 (id int key, a int, b int, foreign key fk(a) references t1(id))",
			"truncate table t1",
			"drop table t1",
		},
		{
			"create table t1 (id int key, a varchar(10), index (a(10)));",
			"create table t2 (a int, b varchar(20), foreign key fk_b(b) references t1(a));",
			"drop table t1, t2",
		},
		{
			"set @@foreign_key_checks=0;",
			"create table t1 (id int key, a varchar(10), index (a(10)));",
			"create table t2 (a int, b varchar(20), foreign key fk_b(b) references t1(a));",
			"truncate table t1",
			"drop table t1",
		},
	}
	for _, ca := range passCases {
		tk.MustExec("drop table if exists t1, t2")
		tk.MustExec("set @@foreign_key_checks=1;")
		for _, sql := range ca {
			tk.MustExec(sql)
		}
	}

	tk.MustExec("drop table if exists c, c_survivor, p")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("create table p (id int primary key)")
	tk.MustExec("create table c (id int primary key, pid int, foreign key (pid) references p(id))")
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	var renameErr error
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterDropTableObject", func(tableName string) {
		if tableName == "p" {
			renameErr = tk2.ExecToErr("rename table c to c_survivor")
		}
	})
	tk.MustExec("drop table if exists p, c")
	require.Error(t, renameErr)
	tk.MustGetErrCode("show create table p", errno.ErrNoSuchTable)
	tk.MustGetErrCode("show create table c", errno.ErrNoSuchTable)
	tk.MustGetErrCode("show create table c_survivor", errno.ErrNoSuchTable)
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterDropTableObject")

	// A cycle cannot be safely dropped through independent jobs while FK
	// checks are enabled. Reject it without making either parent disappear.
	tk.MustExec("create table cycle_a (id int primary key, pid int)")
	tk.MustExec("create table cycle_b (id int primary key, pid int, foreign key(pid) references cycle_a(id))")
	tk.MustExec("alter table cycle_a add foreign key(pid) references cycle_b(id)")
	require.Error(t, tk.ExecToErr("drop table cycle_a, cycle_b"))
	tk.MustQuery("select count(*) from cycle_a").Check(testkit.Rows("0"))
	tk.MustQuery("select count(*) from cycle_b").Check(testkit.Rows("0"))
	tk.MustExec("set @@foreign_key_checks=0")
	tk.MustExec("drop table cycle_a, cycle_b")
}

func TestDropIndexNeededInForeignKey(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("use test")

	cases := []struct {
		prepares []string
		drops    []string
		err      string
	}{
		{
			prepares: []string{
				"create table t1 (id int key, b int, index idx (b))",
				"create table t2 (a int, b int, index idx (b), foreign key fk_b(b) references t1(b));",
			},
			drops: []string{
				"alter table t1 drop index idx",
				"alter table t2 drop index idx",
			},
			err: "[ddl:1553]Cannot drop index 'idx': needed in a foreign key constraint",
		},
		{
			prepares: []string{
				"create table t1 (id int, b int, index idx (id, b))",
				"create table t2 (a int, b int, index idx (b, a), foreign key fk_b(b) references t1(id));",
			},
			drops: []string{
				"alter table t1 drop index idx",
				"alter table t2 drop index idx",
			},
			err: "[ddl:1553]Cannot drop index 'idx': needed in a foreign key constraint",
		},
	}

	for _, ca := range cases {
		tk.MustExec("drop table if exists t2")
		tk.MustExec("drop table if exists t1")
		for _, sql := range ca.prepares {
			tk.MustExec(sql)
		}
		for _, drop := range ca.drops {
			// even disable foreign key check, still can't drop the index used by foreign key.
			tk.MustExec("set @@foreign_key_checks=0;")
			err := tk.ExecToErr(drop)
			require.Error(t, err)
			require.Equal(t, ca.err, err.Error())
			tk.MustExec("set @@foreign_key_checks=1;")
			err = tk.ExecToErr(drop)
			require.Error(t, err)
			require.Equal(t, ca.err, err.Error())
		}
	}
	passCases := [][]string{
		{
			"create table t1 (id int key, b int, index idxb (b))",
			"create table t2 (a int, b int key, index idxa (a),index idxb (b), foreign key fk_b(b) references t1(id));",
			"alter table t1 drop index idxb",
			"alter table t2 drop index idxa",
			"alter table t2 drop index idxb",
		},
		{
			"create table t1 (id int key, b int, index idxb (b), unique index idx(b, id))",
			"create table t2 (a int, b int key, index idx (b, a),index idxb (b), index idxab(a, b), foreign key fk_b(b) references t1(b));",
			"alter table t1 drop index idxb",
			"alter table t1 add index idxb (b)",
			"alter table t1 drop index idx",
			"alter table t2 drop index idx",
			"alter table t2 add index idx (b, a)",
			"alter table t2 drop index idxb",
			"alter table t2 drop index idxab",
		},
	}
	tk.MustExec("set @@foreign_key_checks=1;")
	for _, ca := range passCases {
		tk.MustExec("drop table if exists t2")
		tk.MustExec("drop table if exists t1")
		for _, sql := range ca {
			tk.MustExec(sql)
		}
	}
}

func getTableInfo(t *testing.T, dom *domain.Domain, db, tb string) *model.TableInfo {
	err := dom.Reload()
	require.NoError(t, err)
	is := dom.InfoSchema()
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr(db), ast.NewCIStr(tb))
	require.NoError(t, err)
	_, exist := is.TableByID(context.Background(), tbl.Meta().ID)
	require.True(t, exist)
	return tbl.Meta()
}

func getTableInfoReferredForeignKeys(t *testing.T, dom *domain.Domain, db, tb string) []*model.ReferredFKInfo {
	err := dom.Reload()
	require.NoError(t, err)
	return dom.InfoSchema().GetTableReferredForeignKeys(db, tb)
}

func TestRenameColumnWithForeignKeyMetaInfo(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1;")
	tk.MustExec("use test")

	tk.MustExec("create table t1 (id int key, a int, b int, foreign key fk(a) references t1(id))")
	tk.MustExec("alter table t1 change id kid int")
	tk.MustExec("alter table t1 rename column a to aa")
	tbl1Info := getTableInfo(t, dom, "test", "t1")
	tb1ReferredFKs := getTableInfoReferredForeignKeys(t, dom, "test", "t1")
	require.Equal(t, 1, len(tbl1Info.ForeignKeys))
	require.Equal(t, 1, len(tb1ReferredFKs))
	require.Equal(t, "kid", tb1ReferredFKs[0].Cols[0].L)
	require.Equal(t, "kid", tbl1Info.ForeignKeys[0].RefCols[0].L)
	require.Equal(t, "aa", tbl1Info.ForeignKeys[0].Cols[0].L)

	tk.MustExec("drop table t1")
	tk.MustExec("create table t1 (id int key, b int, index(b))")
	tk.MustExec("create table t2 (a int, b int, foreign key fk(a) references t1(b));")
	tk.MustExec("alter table t2 change a aa int")
	tbl1Info = getTableInfo(t, dom, "test", "t1")
	tb1ReferredFKs = getTableInfoReferredForeignKeys(t, dom, "test", "t1")
	require.Equal(t, 1, len(tb1ReferredFKs))
	require.Equal(t, 1, len(tb1ReferredFKs[0].Cols))
	require.Equal(t, "b", tb1ReferredFKs[0].Cols[0].L)
	tbl2Info := getTableInfo(t, dom, "test", "t2")
	tb2ReferredFKs := getTableInfoReferredForeignKeys(t, dom, "test", "t2")
	require.Equal(t, 0, len(tb2ReferredFKs))
	require.Equal(t, 1, len(tbl2Info.ForeignKeys))
	require.Equal(t, 1, len(tbl2Info.ForeignKeys[0].Cols))
	require.Equal(t, 1, len(tbl2Info.ForeignKeys[0].RefCols))
	require.Equal(t, "aa", tbl2Info.ForeignKeys[0].Cols[0].L)
	require.Equal(t, "b", tbl2Info.ForeignKeys[0].RefCols[0].L)

	tk.MustExec("alter table t1 change id kid int")
	tk.MustExec("alter table t1 change b bb int")
	tbl1Info = getTableInfo(t, dom, "test", "t1")
	tb1ReferredFKs = getTableInfoReferredForeignKeys(t, dom, "test", "t1")
	require.Equal(t, 1, len(tb1ReferredFKs))
	require.Equal(t, 1, len(tb1ReferredFKs[0].Cols))
	require.Equal(t, "bb", tb1ReferredFKs[0].Cols[0].L)
	tbl2Info = getTableInfo(t, dom, "test", "t2")
	tb2ReferredFKs = getTableInfoReferredForeignKeys(t, dom, "test", "t2")
	require.Equal(t, 0, len(tb2ReferredFKs))
	require.Equal(t, 1, len(tbl2Info.ForeignKeys))
	require.Equal(t, 1, len(tbl2Info.ForeignKeys[0].Cols))
	require.Equal(t, 1, len(tbl2Info.ForeignKeys[0].RefCols))
	require.Equal(t, "aa", tbl2Info.ForeignKeys[0].Cols[0].L)
	require.Equal(t, "bb", tbl2Info.ForeignKeys[0].RefCols[0].L)

	tk.MustExec("drop table t1, t2")
	tk.MustExec("create table t1 (id int key, b int, index(b))")
	tk.MustExec("create table t2 (a int, b int, foreign key (a) references t1(b), foreign key (b) references t1(b));")
	tk.MustExec("alter table t1 change b bb int")
	tbl1Info = getTableInfo(t, dom, "test", "t1")
	tb1ReferredFKs = getTableInfoReferredForeignKeys(t, dom, "test", "t1")
	require.Equal(t, 2, len(tb1ReferredFKs))
	require.Equal(t, 1, len(tb1ReferredFKs[0].Cols))
	require.Equal(t, 1, len(tb1ReferredFKs[1].Cols))
	require.Equal(t, "bb", tb1ReferredFKs[0].Cols[0].L)
	require.Equal(t, "bb", tb1ReferredFKs[1].Cols[0].L)
	tbl2Info = getTableInfo(t, dom, "test", "t2")
	tb2ReferredFKs = getTableInfoReferredForeignKeys(t, dom, "test", "t2")
	require.Equal(t, 0, len(tb2ReferredFKs))
	require.Equal(t, 2, len(tbl2Info.ForeignKeys))
	require.Equal(t, 1, len(tbl2Info.ForeignKeys[0].Cols))
	require.Equal(t, 1, len(tbl2Info.ForeignKeys[0].RefCols))
	require.Equal(t, "a", tbl2Info.ForeignKeys[0].Cols[0].L)
	require.Equal(t, "bb", tbl2Info.ForeignKeys[0].RefCols[0].L)
	require.Equal(t, 1, len(tbl2Info.ForeignKeys[1].Cols))
	require.Equal(t, 1, len(tbl2Info.ForeignKeys[1].RefCols))
	require.Equal(t, "b", tbl2Info.ForeignKeys[1].Cols[0].L)
	require.Equal(t, "bb", tbl2Info.ForeignKeys[1].RefCols[0].L)
	tk.MustExec("alter table t2 rename column a to aa")
	tk.MustExec("alter table t2 change b bb int")
	tk.MustQuery("show create table t2").
		Check(testkit.Rows("t2 CREATE TABLE `t2` (\n" +
			"  `aa` int(11) DEFAULT NULL,\n" +
			"  `bb` int(11) DEFAULT NULL,\n" +
			"  KEY `fk_1` (`aa`),\n  KEY `fk_2` (`bb`),\n" +
			"  CONSTRAINT `fk_1` FOREIGN KEY (`aa`) REFERENCES `t1` (`bb`),\n" +
			"  CONSTRAINT `fk_2` FOREIGN KEY (`bb`) REFERENCES `t1` (`bb`)\n" +
			") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
}

func TestAddForeignKey(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1;")
	tk.MustExec("use test")
	tk.MustExec("create table t1 (id int key, b int);")
	tk.MustExec("create table t2 (id int key, b int);")
	tk.MustExec("alter table t2 add index(b)")
	tk.MustExec("alter table t2 add foreign key (b) references t1(id);")
	tbl2Info := getTableInfo(t, dom, "test", "t2")
	require.Equal(t, int64(1), tbl2Info.MaxForeignKeyID)
	tk.MustGetDBError("alter table t2 add foreign key (b) references t1(b);", infoschema.ErrForeignKeyNoIndexInParent)
	tk.MustExec("alter table t1 add index(b)")
	tk.MustExec("alter table t2 add foreign key (b) references t1(b);")
	tk.MustGetDBError("alter table t2 add foreign key (b) references t2(b);", infoschema.ErrCannotAddForeign)
	// Test auto-create index when create foreign key constraint.
	tk.MustExec("drop table if exists t1,t2")
	tk.MustExec("create table t1 (id int key, b int, index(b));")
	tk.MustExec("create table t2 (id int key, b int);")
	tk.MustExec("alter table t2 add constraint fk foreign key (b) references t1(b);")
	tbl2Info = getTableInfo(t, dom, "test", "t2")
	require.Equal(t, 1, len(tbl2Info.Indices))
	require.Equal(t, "fk", tbl2Info.Indices[0].Name.L)
	require.Equal(t, model.StatePublic, tbl2Info.Indices[0].State)
	tk.MustQuery("select b from t2 use index(fk)").Check(testkit.Rows())
	res := tk.MustQuery("explain select b from t2 use index(fk)")
	plan := bytes.NewBuffer(nil)
	rows := res.Rows()
	for _, row := range rows {
		for _, c := range row {
			plan.WriteString(c.(string))
			plan.WriteString(" ")
		}
	}
	require.Regexp(t, ".*IndexReader.*index:fk.*", plan.String())

	// Test add multiple foreign key constraint in one statement.
	tk.MustExec("alter table t2 add column c int, add column d int, add column e int;")
	tk.MustExec("alter table t2 add index idx_c(c, d, e)")
	tk.MustExec("alter table t2 add constraint fk_c foreign key (c) references t1(b), " +
		"add constraint fk_d foreign key (d) references t1(b)," +
		"add constraint fk_e foreign key (e) references t1(b)")
	tbl2Info = getTableInfo(t, dom, "test", "t2")
	require.Equal(t, 4, len(tbl2Info.Indices))
	names := []string{"fk", "idx_c", "fk_d", "fk_e"}
	for i, idx := range tbl2Info.Indices {
		require.Equal(t, names[i], idx.Name.L)
		require.Equal(t, model.StatePublic, idx.State)
	}
	names = []string{"fk", "fk_c", "fk_d", "fk_e"}
	for i, fkInfo := range tbl2Info.ForeignKeys {
		require.Equal(t, names[i], fkInfo.Name.L)
		require.Equal(t, model.StatePublic, fkInfo.State)
	}
	tk.MustGetDBError("insert into t2 (id, b) values (1,1)", plannererrors.ErrNoReferencedRow2)
	tk.MustGetDBError("insert into t2 (id, c) values (1,1)", plannererrors.ErrNoReferencedRow2)
	tk.MustGetDBError("insert into t2 (id, d) values (1,1)", plannererrors.ErrNoReferencedRow2)
	tk.MustGetDBError("insert into t2 (id, e) values (1,1)", plannererrors.ErrNoReferencedRow2)

	// Test add multiple foreign key constraint in one statement but failed.
	tk.MustExec("alter table t2 drop foreign key fk")
	tk.MustExec("alter table t2 drop foreign key fk_c")
	tk.MustExec("alter table t2 drop foreign key fk_d")
	tk.MustExec("alter table t2 drop foreign key fk_e")
	tk.MustGetDBError("alter table t2 add constraint fk_c foreign key (c) references t1(b), "+
		"add constraint fk_d foreign key (d) references t1(b),"+
		"add constraint fk_e foreign key (e) references t1(unknown_col)", infoschema.ErrForeignKeyNoColumnInParent)
	tbl2Info = getTableInfo(t, dom, "test", "t2")
	require.Equal(t, 0, len(tbl2Info.ForeignKeys))
	tk.MustGetDBError("alter table t2 drop index idx_c, add constraint fk_c foreign key (c) references t1(b)", dbterror.ErrDropIndexNeededInForeignKey)

	// Test circular dependency add foreign key failed.
	tk.MustExec("drop table if exists t1,t2")
	tk.MustExec("create table t1 (id int key,a int, index(a));")
	tk.MustExec("create table t2 (id int key,a int, foreign key fk(a) references t1(id) ON DELETE CASCADE);")
	tk.MustExec("insert into t1 values (1,1);")
	err := tk.ExecToErr("ALTER TABLE t1 ADD foreign key fk(a) references t2(id) ON DELETE CASCADE;")
	require.Error(t, err)
	require.Equal(t, "[ddl:1452]Cannot add or update a child row: a foreign key constraint fails (`test`.`t1`, CONSTRAINT `fk` FOREIGN KEY (`a`) REFERENCES `t2` (`id`) ON DELETE CASCADE)", err.Error())
	tbl1Info := getTableInfo(t, dom, "test", "t1")
	require.Equal(t, 0, len(tbl1Info.ForeignKeys))
	referredFKs := dom.InfoSchema().GetTableReferredForeignKeys("test", "t2")
	require.Equal(t, 0, len(referredFKs))
	tk.MustQuery("show create table t1").Check(testkit.Rows("t1 CREATE TABLE `t1` (\n" +
		"  `id` int(11) NOT NULL,\n" +
		"  `a` int(11) DEFAULT NULL,\n" +
		"  PRIMARY KEY (`id`) /*T![clustered_index] CLUSTERED */,\n" +
		"  KEY `a` (`a`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))

	// Test add foreign key with auto-create index failed.
	tk.MustExec("drop table if exists t1,t2")
	tk.MustExec("create table t1 (id int key,a int);")
	tk.MustExec("create table t2 (id int key);")
	tk.MustExec("insert into t1 values (1,1);")
	err = tk.ExecToErr("ALTER TABLE t1 ADD foreign key fk(a) references t2(id) ON DELETE CASCADE;")
	require.Error(t, err)
	require.Equal(t, "[ddl:1452]Cannot add or update a child row: a foreign key constraint fails (`test`.`t1`, CONSTRAINT `fk` FOREIGN KEY (`a`) REFERENCES `t2` (`id`) ON DELETE CASCADE)", err.Error())
	tbl1Info = getTableInfo(t, dom, "test", "t1")
	require.Equal(t, 0, len(tbl1Info.ForeignKeys))
	referredFKs = dom.InfoSchema().GetTableReferredForeignKeys("test", "t2")
	require.Equal(t, 0, len(referredFKs))
	tk.MustQuery("show create table t1").Check(testkit.Rows("t1 CREATE TABLE `t1` (\n" +
		"  `id` int(11) NOT NULL,\n" +
		"  `a` int(11) DEFAULT NULL,\n" +
		"  PRIMARY KEY (`id`) /*T![clustered_index] CLUSTERED */\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))

	// Test unsafe partial index should not be used as the child foreign key index.
	tk.MustExec("drop table if exists t1,t2")
	tk.MustExec("create table t1 (id int key);")
	tk.MustExec("create table t2 (id int key, b int, c int, index idx_b(b) where c is not null);")
	tk.MustExec("alter table t2 add constraint fk_b foreign key (b) references t1(id);")
	tbl2Info = getTableInfo(t, dom, "test", "t2")
	require.Equal(t, 2, len(tbl2Info.Indices))
	require.Equal(t, "idx_b", tbl2Info.Indices[0].Name.L)
	require.Equal(t, "fk_b", tbl2Info.Indices[1].Name.L)
	tk.MustExec("insert into t1 values (1);")
	tk.MustExec("insert into t2 values (1, 1, null);")
	tk.MustGetDBError("delete from t1 where id = 1", plannererrors.ErrRowIsReferenced2)
	tk.MustExec("alter table t2 drop index idx_b;")
	tk.MustGetDBError("alter table t2 drop index fk_b", dbterror.ErrDropIndexNeededInForeignKey)

	// Test IS NOT NULL partial indexes are safe for foreign key checks.
	tk.MustExec("drop table if exists t1,t2")
	tk.MustExec("create table t1 (id int key);")
	tk.MustExec("create table t2 (id int key, b int, index idx_b(b) where b is not null);")
	tk.MustExec("alter table t2 add constraint fk_b foreign key (b) references t1(id);")
	tbl2Info = getTableInfo(t, dom, "test", "t2")
	require.Equal(t, 1, len(tbl2Info.Indices))
	require.Equal(t, "idx_b", tbl2Info.Indices[0].Name.L)
	tk.MustExec("insert into t1 values (1);")
	tk.MustExec("insert into t2 values (1, 1);")
	tk.MustGetDBError("delete from t1 where id = 1", plannererrors.ErrRowIsReferenced2)

	// Test IS NOT NULL partial indexes are safe for referenced columns.
	tk.MustExec("drop table if exists t1,t2")
	tk.MustExec("create table t1 (id int key, a int, index idx_a(a) where a is not null);")
	tk.MustExec("create table t2 (id int key, b int, index idx_b(b));")
	tk.MustExec("alter table t2 add constraint fk_b foreign key (b) references t1(a);")
	tk.MustExec("insert into t1 values (1, 10);")
	tk.MustExec("insert into t2 values (1, 10);")
	tk.MustGetDBError("insert into t2 values (2, 20)", plannererrors.ErrNoReferencedRow2)

	// Test adding a foreign key rejects orphan child rows even when the
	// referenced key contains NULL values.
	tk.MustExec("drop table if exists t1,t2")
	tk.MustExec("create table t1 (id int key, business_key int, unique key uk_business_key(business_key));")
	tk.MustExec("create table t2 (id int key, parent_key int, index idx_parent_key(parent_key));")
	tk.MustExec("insert into t1 values (1, 1), (2, null);")
	tk.MustExec("insert into t2 values (1, 1), (2, 2);")
	tk.MustGetErrCode("alter table t2 add constraint fk_parent foreign key (parent_key) references t1(business_key)", 1452)
	tbl2Info = getTableInfo(t, dom, "test", "t2")
	require.Equal(t, 0, len(tbl2Info.ForeignKeys))

	// Control: a NULL child key is exempt, and every non-NULL child key has a match.
	tk.MustExec("delete from t2 where parent_key = 2;")
	tk.MustExec("insert into t2 values (2, null);")
	tk.MustExec("alter table t2 add constraint fk_parent foreign key (parent_key) references t1(business_key)")
	tbl2Info = getTableInfo(t, dom, "test", "t2")
	require.Equal(t, 1, len(tbl2Info.ForeignKeys))

	// Test the composite-key case with a NULL component in the referenced key.
	tk.MustExec("drop table if exists t1,t2")
	tk.MustExec("create table t1 (id int key, a int, b int, unique key uk_ab(a, b));")
	tk.MustExec("create table t2 (id int key, x int, y int, index idx_xy(x, y));")
	tk.MustExec("insert into t1 values (1, 1, 1), (2, 2, null);")
	tk.MustExec("insert into t2 values (1, 1, 1), (2, 2, 2);")
	tk.MustGetErrCode("alter table t2 add constraint fk_xy foreign key (x, y) references t1(a, b)", 1452)
	tbl2Info = getTableInfo(t, dom, "test", "t2")
	require.Equal(t, 0, len(tbl2Info.ForeignKeys))
}

func TestAlterTableAddForeignKeyError(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1;")
	tk.MustExec("use test")
	cases := []struct {
		prepares []string
		alter    string
		err      string
	}{
		{
			prepares: []string{
				"create table t1 (id int, a int, b int);",
				"create table t2 (a int, b int);",
			},
			alter: "alter  table t2 add foreign key fk(b) references t_unknown(id)",
			err:   "[schema:1824]Failed to open the referenced table 't_unknown'",
		},
		{
			prepares: []string{
				"create table t1 (id int, a int, b int);",
				"create table t2 (a int, b int);",
			},
			alter: "alter  table t2 add foreign key fk(b) references t1(c_unknown)",
			err:   "[schema:3734]Failed to add the foreign key constraint. Missing column 'c_unknown' for constraint 'fk' in the referenced table 't1'",
		},
		{
			prepares: []string{
				"create table t1 (id int, a int, b int);",
				"create table t2 (a int, b int);",
			},
			alter: "alter  table t2 add foreign key fk_b(b) references t1(b)",
			err:   "[schema:1822]Failed to add the foreign key constraint. Missing index for constraint 'fk_b' in the referenced table 't1'",
		},
		{
			prepares: []string{
				"create table t1 (id int, a int, b int not null, index(b));",
				"create table t2 (a int, b int not null);",
			},
			alter: "alter  table t2 add foreign key fk_b(b) references t1(b) on update set null",
			err:   "[schema:1830]Column 'b' cannot be NOT NULL: needed in a foreign key constraint 'fk_b' SET NULL",
		},
		{
			prepares: []string{
				"create table t1 (id int, a int, b int not null, index(b));",
				"create table t2 (a int, b int not null);",
			},
			alter: "alter  table t2 add foreign key fk_b(b) references t1(b) on delete set null",
			err:   "[schema:1830]Column 'b' cannot be NOT NULL: needed in a foreign key constraint 'fk_b' SET NULL",
		},
		{
			prepares: []string{
				"create table t1 (id int key, a int, b int as (a) virtual, index(b));",
				"create table t2 (a int, b int);",
			},
			alter: "alter  table t2 add foreign key fk_b(b) references t1(b)",
			err:   "[schema:3733]Foreign key 'fk_b' uses virtual column 'b' which is not supported.",
		},
		{
			prepares: []string{
				"create table t1 (id int key, a int, b int, index(b));",
				"create table t2 (a int, b int as (a) virtual);",
			},
			alter: "alter  table t2 add foreign key fk_b(b) references t1(b)",
			err:   "[schema:3733]Foreign key 'fk_b' uses virtual column 'b' which is not supported.",
		},
		{
			prepares: []string{
				"create table t1 (id int key, a int);",
				"create table t2 (a int, b varchar(10));",
			},
			alter: "alter  table t2 add foreign key fk(b) references t1(id)",
			err:   "[ddl:3780]Referencing column 'b' and referenced column 'id' in foreign key constraint 'fk' are incompatible.",
		},
		{
			prepares: []string{
				"create table t1 (id int key, a int not null, index(a));",
				"create table t2 (a int, b int unsigned);",
			},
			alter: "alter  table t2 add foreign key fk_b(b) references t1(a)",
			err:   "[ddl:3780]Referencing column 'b' and referenced column 'a' in foreign key constraint 'fk_b' are incompatible.",
		},
		{
			prepares: []string{
				"create table t1 (id int key, a bigint, index(a));",
				"create table t2 (a int, b int);",
			},
			alter: "alter  table t2 add foreign key fk_b(b) references t1(a)",
			err:   "[ddl:3780]Referencing column 'b' and referenced column 'a' in foreign key constraint 'fk_b' are incompatible.",
		},
		{
			prepares: []string{
				"create table t1 (id int key, a varchar(10) charset utf8, index(a));",
				"create table t2 (a int, b varchar(10) charset utf8mb4);",
			},
			alter: "alter  table t2 add foreign key fk_b(b) references t1(a)",
			err:   "[ddl:3780]Referencing column 'b' and referenced column 'a' in foreign key constraint 'fk_b' are incompatible.",
		},
		{
			prepares: []string{
				"create table t1 (id int key, a varchar(10) collate utf8_bin, index(a));",
				"create table t2 (a int, b varchar(10) collate utf8mb4_bin);",
			},
			alter: "alter  table t2 add foreign key fk_b(b) references t1(a)",
			err:   "[ddl:3780]Referencing column 'b' and referenced column 'a' in foreign key constraint 'fk_b' are incompatible.",
		},
		{
			prepares: []string{
				"create table t1 (id int key, a varchar(10));",
				"create table t2 (a int, b varchar(10));",
			},
			alter: "alter  table t2 add foreign key fk_b(b) references t1(a)",
			err:   "[schema:1822]Failed to add the foreign key constraint. Missing index for constraint 'fk_b' in the referenced table 't1'",
		},
		{
			prepares: []string{
				"create table t1 (id int key, a varchar(10), index (a(5)));",
				"create table t2 (a int, b varchar(10));",
			},
			alter: "alter  table t2 add foreign key fk_b(b) references t1(a)",
			err:   "[schema:1822]Failed to add the foreign key constraint. Missing index for constraint 'fk_b' in the referenced table 't1'",
		},
		{
			prepares: []string{
				"create table t1 (id int key, a int, b int, index idx_a(a) where b = 1);",
				"create table t2 (a int, b int, index(b));",
			},
			alter: "alter table t2 add foreign key fk_b(b) references t1(a)",
			err:   "[schema:1822]Failed to add the foreign key constraint. Missing index for constraint 'fk_b' in the referenced table 't1'",
		},
		{
			prepares: []string{
				"create table t1 (id int key, a int, index idx_a(a) where a is null);",
				"create table t2 (a int, b int, index(b));",
			},
			alter: "alter table t2 add foreign key fk_b(b) references t1(a)",
			err:   "[schema:1822]Failed to add the foreign key constraint. Missing index for constraint 'fk_b' in the referenced table 't1'",
		},
		{
			prepares: []string{
				"create table t1 (id int key, a int, b int, index idx_a(a) where b is not null);",
				"create table t2 (a int, b int, index(b));",
			},
			alter: "alter table t2 add foreign key fk_b(b) references t1(a)",
			err:   "[schema:1822]Failed to add the foreign key constraint. Missing index for constraint 'fk_b' in the referenced table 't1'",
		},
		{
			prepares: []string{
				"create table t1 (id int key, a int)",
				"create table t2 (id int,     b int, index(b))",
				"insert into t2 values (1,1)",
			},
			alter: "alter table t2 add foreign key fk_b(b) references t1(id)",
			err:   "[ddl:1452]Cannot add or update a child row: a foreign key constraint fails (`test`.`t2`, CONSTRAINT `fk_b` FOREIGN KEY (`b`) REFERENCES `t1` (`id`))",
		},
		{
			prepares: []string{
				"create table t1 (id int, a int, b int, index(a,b))",
				"create table t2 (id int, a int, b int, index(a,b))",
				"insert into t2 values (1, 1, null), (2, null, 1), (3, null, null), (4, 1, 1)",
			},
			alter: "alter table t2 add foreign key fk_b(a, b) references t1(a, b)",
			err:   "[ddl:1452]Cannot add or update a child row: a foreign key constraint fails (`test`.`t2`, CONSTRAINT `fk_b` FOREIGN KEY (`a`, `b`) REFERENCES `t1` (`a`, `b`))",
		},
		{
			prepares: []string{
				"create table t1 (id int key);",
				"create table t2 (a int, b int unique);",
			},
			alter: "alter  table t2 add foreign key name5678901234567890123456789012345678901234567890123456789012345(b) references t1(id)",
			err:   "[ddl:1059]Identifier name 'name5678901234567890123456789012345678901234567890123456789012345' is too long",
		},
		{
			prepares: []string{
				"create table t1 (id int key);",
				"create table t2 (a int, b int unique);",
			},
			alter: "alter  table t2 add constraint name5678901234567890123456789012345678901234567890123456789012345 foreign key (b) references t1(id)",
			err:   "[ddl:1059]Identifier name 'name5678901234567890123456789012345678901234567890123456789012345' is too long",
		},
		// Test foreign key with temporary table.
		{
			prepares: []string{
				"create temporary table t1 (id int key);",
				"create table t2 (a int, b int unique);",
			},
			alter: "alter  table t2 add constraint fk foreign key (b) references t1(id)",
			err:   "[schema:1824]Failed to open the referenced table 't1'",
		},
		{
			prepares: []string{
				"create table t1 (id int key);",
				"create temporary table t2 (a int, b int unique);",
			},
			alter: "alter  table t2 add constraint fk foreign key (b) references t1(id)",
			err:   "[ddl:8200]TiDB doesn't support ALTER TABLE for local temporary table",
		},
		{
			prepares: []string{
				"create table t1 (id int primary key)",
				"create table t2 (id int primary key, foreign key (id) references t1(id))",
			},
			alter: "alter table t1 partition by hash(id) partitions 2",
			err:   "[schema:1506]Foreign key clause is not yet supported in conjunction with partitioning",
		},
		{
			prepares: []string{
				"create table t1 (id int primary key)",
				"create table t2 (id int primary key, foreign key (id) references t1(id))",
			},
			alter: "alter table t2 partition by hash(id) partitions 2",
			err:   "[schema:1506]Foreign key clause is not yet supported in conjunction with partitioning",
		},
		// Test foreign key with partition table
		{
			prepares: []string{
				"create table t1 (id int key) partition by hash(id) partitions 3;",
				"create table t2 (id int key);",
			},
			alter: "alter  table t2 add constraint fk foreign key (id) references t1(id)",
			err:   "[schema:1506]Foreign key clause is not yet supported in conjunction with partitioning",
		},
		{
			prepares: []string{
				"create table t1 (id int key);",
				"create table t2 (id int key) partition by hash(id) partitions 3;;",
			},
			alter: "alter  table t2 add constraint fk foreign key (id) references t1(id)",
			err:   "[schema:1506]Foreign key clause is not yet supported in conjunction with partitioning",
		},
	}
	for i, ca := range cases {
		tk.MustExec("drop table if exists t2")
		tk.MustExec("drop table if exists t1")
		for _, sql := range ca.prepares {
			tk.MustExec(sql)
		}
		err := tk.ExecToErr(ca.alter)
		require.Error(t, err, fmt.Sprintf("%v, %v", i, ca.err))
		require.Equal(t, ca.err, err.Error())
	}

	passCases := [][]string{
		{
			"create table t1 (id int key, a int, b int, index(a))",
			"alter table t1 add foreign key fk(a) references t1(id)",
		},
		{
			"create table t1 (id int key, b int not null, index(b))",
			"create table t2 (a int, b int, index(b));",
			"alter table t2 add foreign key fk_b(b) references t1(b)",
		},
		{
			"create table t1 (id int key, a varchar(10), index(a));",
			"create table t2 (a int, b varchar(20), index(b));",
			"alter table t2 add foreign key fk_b(b) references t1(a)",
		},
		{
			"create table t1 (id int key, a decimal(10,5), index(a));",
			"create table t2 (a int, b decimal(20, 10), index(b));",
			"alter table t2 add foreign key fk_b(b) references t1(a)",
		},
		{
			"create table t1 (id int key, a varchar(10), index (a(10)));",
			"create table t2 (a int, b varchar(20), index(b));",
			"alter table t2 add foreign key fk_b(b) references t1(a)",
		},
		{
			"create table t1 (id int key, a int)",
			"create table t2 (id int,     b int, index(b))",
			"insert into t2 values (1, null)",
			"alter table t2 add foreign key fk_b(b) references t1(id)",
		},
		{
			"create table t1 (id int, a int, b int, index(a,b))",
			"create table t2 (id int, a int, b int, index(a,b))",
			"insert into t2 values (1, 1, null), (2, null, 1), (3, null, null)",
			"alter table t2 add foreign key fk_b(a, b) references t1(a, b)",
		},
		{
			"set @@foreign_key_checks=0;",
			"create table t1 (id int, a int, b int, index(a,b))",
			"create table t2 (id int, a int, b int, index(a,b))",
			"insert into t2 values (1, 1, 1)",
			"alter table t2 add foreign key fk_b(a, b) references t1(a, b)",
			"set @@foreign_key_checks=1;",
		},
		{
			"set @@foreign_key_checks=0;",
			"create table t2 (a int, b int, index(b));",
			"alter table t2 add foreign key fk_b(b) references t_unknown(a)",
			"set @@foreign_key_checks=1;",
		},
		{
			"create table t1 (id int key);",
			"create table t2 (a int, b int unique);",
			"alter  table t2 add foreign key name567890123456789012345678901234567890123456789012345678901234(b) references t1(id)",
		},
	}
	for _, ca := range passCases {
		tk.MustExec("drop table if exists t2")
		tk.MustExec("drop table if exists t1")
		for _, sql := range ca {
			tk.MustExec(sql)
		}
	}
}

func TestRenameTablesWithForeignKey(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=0;")
	tk.MustExec("create database test1")
	tk.MustExec("create database test2")
	tk.MustExec("use test")
	tk.MustExec("create table t0 (id int key, b int);")
	tk.MustExec("create table t1 (id int key, b int, index(b), foreign key fk(b) references t2(id));")
	tk.MustExec("create table t2 (id int key, b int, index(b), foreign key fk(b) references t1(id));")
	tk.MustExec("rename table test.t1 to test1.tt1, test.t2 to test2.tt2, test.t0 to test.tt0")

	// check the schema diff
	diff := getLatestSchemaDiff(t, tk)
	require.Equal(t, model.ActionRenameTables, diff.Type)
	require.Equal(t, 2, len(diff.AffectedOpts))

	// check referred foreign key information.
	t1ReferredFKs := getTableInfoReferredForeignKeys(t, dom, "test", "t1")
	t2ReferredFKs := getTableInfoReferredForeignKeys(t, dom, "test", "t2")
	require.Equal(t, 0, len(t1ReferredFKs))
	require.Equal(t, 0, len(t2ReferredFKs))
	tt1ReferredFKs := getTableInfoReferredForeignKeys(t, dom, "test1", "tt1")
	tt2ReferredFKs := getTableInfoReferredForeignKeys(t, dom, "test2", "tt2")
	require.Equal(t, 1, len(tt1ReferredFKs))
	require.Equal(t, 1, len(tt2ReferredFKs))
	require.Equal(t, model.ReferredFKInfo{
		Cols:        []ast.CIStr{ast.NewCIStr("id")},
		ChildSchema: ast.NewCIStr("test2"),
		ChildTable:  ast.NewCIStr("tt2"),
		ChildFKName: ast.NewCIStr("fk"),
	}, *tt1ReferredFKs[0])
	require.Equal(t, model.ReferredFKInfo{
		Cols:        []ast.CIStr{ast.NewCIStr("id")},
		ChildSchema: ast.NewCIStr("test1"),
		ChildTable:  ast.NewCIStr("tt1"),
		ChildFKName: ast.NewCIStr("fk"),
	}, *tt2ReferredFKs[0])

	// check show create table information
	tk.MustQuery("show create table test1.tt1").Check(testkit.Rows("tt1 CREATE TABLE `tt1` (\n" +
		"  `id` int(11) NOT NULL,\n" +
		"  `b` int(11) DEFAULT NULL,\n" +
		"  PRIMARY KEY (`id`) /*T![clustered_index] CLUSTERED */,\n" +
		"  KEY `b` (`b`),\n" +
		"  CONSTRAINT `fk` FOREIGN KEY (`b`) REFERENCES `test2`.`tt2` (`id`)\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))
	tk.MustQuery("show create table test2.tt2").Check(testkit.Rows("tt2 CREATE TABLE `tt2` (\n" +
		"  `id` int(11) NOT NULL,\n" +
		"  `b` int(11) DEFAULT NULL,\n" +
		"  PRIMARY KEY (`id`) /*T![clustered_index] CLUSTERED */,\n" +
		"  KEY `b` (`b`),\n" +
		"  CONSTRAINT `fk` FOREIGN KEY (`b`) REFERENCES `test1`.`tt1` (`id`)\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"))

	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("use test")
	tk.MustExec("create table p1 (id int primary key)")
	tk.MustExec("create table p2 (id int primary key)")
	tk.MustExec("create table p3 (id int primary key)")
	tk.MustExec("create table c1 (id int primary key, pid int, index(pid), constraint fk_c1 foreign key(pid) references p1(id))")
	tk.MustExec("insert into p1 values (1)")
	tk.MustExec("insert into p3 values (3)")
	tk.MustExec("insert into c1 values (1, 1)")

	tk.MustExec("rename table p1 to tmp, p2 to p1, tmp to p2, p3 to tmp")
	tk.MustQuery("select referenced_table_name from information_schema.referential_constraints where constraint_schema = 'test' and constraint_name = 'fk_c1'").Check(testkit.Rows("p2"))
	tk.MustGetDBError("insert into c1 values (3, 3)", plannererrors.ErrNoReferencedRow2)
	tk.MustGetDBError("delete from p2 where id = 1", plannererrors.ErrRowIsReferenced2)
	tk.MustQuery("select * from c1").Check(testkit.Rows("1 1"))

	// Move both the parent and its child through reused intermediate names.
	tk.MustExec("rename table p2 to tmp_parent, c1 to tmp_child, tmp_parent to p2_final, tmp_child to c1_final")
	child := getTableInfo(t, dom, "test", "c1_final")
	require.Equal(t, "test", child.ForeignKeys[0].RefSchema.L)
	require.Equal(t, "p2_final", child.ForeignKeys[0].RefTable.L)
	tk.MustGetDBError("insert into c1_final values (3, 3)", plannererrors.ErrNoReferencedRow2)
	tk.MustGetDBError("delete from p2_final where id = 1", plannererrors.ErrRowIsReferenced2)

	tk.MustExec("create table self_ref (id int primary key, pid int, foreign key(pid) references self_ref(id))")
	tk.MustExec("insert into self_ref values (1, null), (2, 1)")
	tk.MustExec("rename table self_ref to self_tmp, self_tmp to self_final")
	self := getTableInfo(t, dom, "test", "self_final")
	require.Equal(t, "test", self.ForeignKeys[0].RefSchema.L)
	require.Equal(t, "self_final", self.ForeignKeys[0].RefTable.L)
	tk.MustGetDBError("delete from self_final where id = 1", plannererrors.ErrRowIsReferenced2)
}

func getLatestSchemaDiff(t *testing.T, tk *testkit.TestKit) *model.SchemaDiff {
	ctx := tk.Session()
	err := sessiontxn.NewTxn(context.Background(), ctx)
	require.NoError(t, err)
	txn, err := ctx.Txn(true)
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	ver, err := m.GetSchemaVersion()
	require.NoError(t, err)
	diff, err := m.GetSchemaDiff(ver)
	require.NoError(t, err)
	return diff
}

func TestAddForeignKeyInBigTable(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@foreign_key_checks=1;")
	tk.MustExec("use test")
	tk.MustExec("create table employee (id bigint auto_increment key, pid bigint)")
	tk.MustExec("insert into employee (id) values (1),(2),(3),(4),(5),(6),(7),(8)")
	for range 14 {
		tk.MustExec("insert into employee (pid) select pid from employee")
	}
	tk.MustExec("update employee set pid=id-1 where id>1")
	start := time.Now()
	tk.MustExec("alter table employee add foreign key fk_1(pid) references employee(id)")
	require.Less(t, time.Since(start), time.Minute)
}

func TestForeignKeyAndConcurrentDDL(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@foreign_key_checks=1;")
	tk.MustExec("use test")
	// Test foreign key refer cache table.
	tk.MustExec("create table t1 (a int, b int, c int, index(a), index(b), index(c));")
	tk.MustExec("create table t2 (a int, b int, c int, index(a), index(b), index(c));")
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("set @@foreign_key_checks=1;")
	tk2.MustExec("use test")
	passCases := []struct {
		prepare []string
		ddl1    string
		ddl2    string
	}{
		{
			ddl1: "alter  table t2 add constraint fk_1 foreign key (a) references t1(a)",
			ddl2: "alter  table t2 add constraint fk_2 foreign key (b) references t1(b)",
		},
		{
			ddl1: "alter table t2 drop foreign key fk_1",
			ddl2: "alter table t2 drop foreign key fk_2",
		},
		{
			prepare: []string{
				"alter  table t2 drop index a",
			},
			ddl1: "alter  table t2 add index(a)",
			ddl2: "alter  table t2 add constraint fk_1 foreign key (a) references t1(a)",
		},
		{
			ddl1: "alter  table t2 drop index c",
			ddl2: "alter  table t2 add constraint fk_2 foreign key (b) references t1(b)",
		},
	}
	for _, ca := range passCases {
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			tk.MustExec(ca.ddl1)
		}()
		go func() {
			defer wg.Done()
			tk2.MustExec(ca.ddl2)
		}()
		wg.Wait()
	}
	errorCases := []struct {
		prepare []string
		ddl1    string
		err1    string
		ddl2    string
		err2    string
	}{
		{
			ddl1: "alter  table t2 add constraint fk foreign key (a) references t1(a)",
			err1: "[ddl:1826]Duplicate foreign key constraint name 'fk'",
			ddl2: "alter  table t2 add constraint fk foreign key (b) references t1(b)",
			err2: "[ddl:1826]Duplicate foreign key constraint name 'fk'",
		},
		{
			prepare: []string{
				"alter  table t2 add constraint fk_1 foreign key (a) references t1(a)",
			},
			ddl1: "alter table t2 drop foreign key fk_1",
			err1: "[schema:1091]Can't DROP 'fk_1'; check that column/key exists",
			ddl2: "alter table t2 drop foreign key fk_1",
			err2: "[schema:1091]Can't DROP 'fk_1'; check that column/key exists",
		},
		{
			ddl1: "alter table t2 drop index a",
			err1: "[ddl:1553]Cannot drop index 'a': needed in a foreign key constraint",
			ddl2: "alter  table t2 add constraint fk_1 foreign key (a) references t1(a)",
			err2: "[ddl:-1]Failed to add the foreign key constraint. Missing index for 'fk_1' foreign key columns in the table 't2'",
		},
	}
	tk.MustExec("drop table t1,t2")
	tk.MustExec("create table t1 (a int, b int, c int, index(a), index(b), index(c));")
	tk.MustExec("create table t2 (a int, b int, c int, index(a), index(b), index(c));")
	for i, ca := range errorCases {
		for _, sql := range ca.prepare {
			tk.MustExec(sql)
		}
		var wg sync.WaitGroup
		var err1, err2 error
		wg.Add(2)
		go func() {
			defer wg.Done()
			err1 = tk.ExecToErr(ca.ddl1)
		}()
		go func() {
			defer wg.Done()
			err2 = tk2.ExecToErr(ca.ddl2)
		}()
		wg.Wait()
		if (err1 == nil && err2 == nil) || (err1 != nil && err2 != nil) {
			require.Failf(t, "both ddl1 and ddl2 execute success, but expect 1 error", fmt.Sprintf("idx: %v, err1: %v, err2: %v", i, err1, err2))
		}
		if err1 != nil {
			require.Equal(t, ca.err1, err1.Error())
		}
		if err2 != nil {
			require.Equal(t, ca.err2, err2.Error())
		}
	}
}

func TestForeignKeyWithTableMode(t *testing.T) {
	store, domain := testkit.CreateMockStoreAndDomain(t)
	de := domain.DDLExecutor()
	tk := testkit.NewTestKit(t, store)
	ctx := testkit.NewTestKit(t, store).Session()
	tk.MustExec("use test")
	tk.MustExec(`create table parent_1(id int primary key, name varchar(50), index idx_id(id))`)
	tk.MustExec(`create table parent_2(id int primary key, name varchar(50), index idx_id(id))`)
	tk.MustExec(`create table parent_3(id int primary key, name varchar(50), index idx_id(id))`)
	tk.MustExec(`create table parent_4(id int primary key, name varchar(50), index idx_id(id))`)

	// Create child tables with different FK options, include cascade, set null,
	// restrict, no action and set default options.
	childTables := []string{"child_delete_cascade", "child_update_cascade", "child_delete_set_null",
		"child_update_set_null", "child_delete_restrict", "child_update_no_action", "child_update_set_default"}
	// CASCADE option
	tk.MustExec(`create table child_delete_cascade(id int primary key, parent_id int,
        constraint fk_cascade foreign key (parent_id) references parent_1(id) on delete cascade)`)
	tk.MustExec(`create table child_update_cascade(id int primary key, parent_id int,
        constraint fk_cascade foreign key (parent_id) references parent_2(id) on update cascade)`)
	// SET NULL option
	tk.MustExec(`create table child_delete_set_null(id int primary key, parent_id int,
        constraint fk_cascade foreign key (parent_id) references parent_3(id) on delete SET NULL)`)
	tk.MustExec(`create table child_update_set_null(id int primary key, parent_id int,
        constraint fk_cascade foreign key (parent_id) references parent_4(id) on update SET NULL)`)
	// RESTRICT/NO ACTION/SET DEFAULT option
	tk.MustExec(`create table child_delete_restrict(id int primary key, parent_id int,
		constraint fk_cascade foreign key (parent_id) references parent_2(id) on delete restrict)`)
	tk.MustExec(`create table child_update_no_action(id int primary key, parent_id int,
		constraint fk_cascade foreign key (parent_id) references parent_3(id) on update no action)`)
	tk.MustExec(`create table child_update_set_default(id int primary key, parent_id int,
		constraint fk_cascade foreign key (parent_id) references parent_3(id) on update set default)`)
	// Init test data
	tk.MustExec(`insert into parent_1 values(1, 'parent_1')`)
	tk.MustExec(`insert into child_delete_cascade values(111, 1)`)
	tk.MustExec(`insert into parent_2 values(2, 'parent_2'), (22222, 'parent_22')`)
	tk.MustExec(`insert into child_update_cascade values(222, 2)`)
	tk.MustExec(`insert into child_delete_restrict values(222222, 22222)`)
	tk.MustExec(`insert into parent_3 values(3, 'parent_3'), (33333, 'parent_33'), (333333, 'parent_333')`)
	tk.MustExec(`insert into child_delete_set_null values(333, 3)`)
	tk.MustExec(`insert into child_update_no_action values(333333, 33333)`)
	tk.MustExec(`insert into child_update_set_default values(3333333, 333333)`)
	tk.MustExec(`insert into parent_4 values(4, 'parent_4'),(5, 'parent_5')`)
	tk.MustExec(`insert into child_update_set_null values(444, 4), (555, 5)`)
	// Set table mode to import for all child tables
	dbInfo, ok := domain.InfoSchema().SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)
	for _, tbl := range childTables {
		tblInfo := getTableInfo(t, domain, "test", tbl)
		testutil.SetTableMode(ctx, t, store, de, dbInfo, tblInfo, model.TableModeImport)
	}

	// Test operations for each reference option type
	// 1. CASCADE
	tk.MustGetErrCode("delete from parent_1 where id = 1", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("update parent_2 set id = 22 where id = 2", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("insert into parent_2 values (2, 'parent_11') on duplicate key update id =22", errno.ErrProtectedTableMode)
	// 2. SET NULL
	tk.MustGetErrCode("delete from parent_3 where id = 3", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("update parent_4 set id = 44 where id = 4", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("insert into parent_4 values (4, 'parent_44') on duplicate key update id =44", errno.ErrProtectedTableMode)

	// 3. Parent in Import mode rejects child INSERT / UPDATE that checks the parent FK,
	// including in a two-session pessimistic RR transaction that read an unrelated table
	// and when reusing a warm session-cached prepared INSERT plan.
	tk.MustExec("create table t_fk_unrelated(id int primary key)")
	tk.MustExec("insert into t_fk_unrelated values(1)")
	parent1Info := getTableInfo(t, domain, "test", "parent_1")
	childCascadeInfo := getTableInfo(t, domain, "test", "child_delete_cascade")
	testutil.SetTableMode(ctx, t, store, de, dbInfo, childCascadeInfo, model.TableModeNormal)

	tkStale := testkit.NewTestKit(t, store)
	tkStale.MustExec("use test")
	tkStale.MustExec("begin pessimistic")
	tkStale.MustQuery("select * from t_fk_unrelated").Check(testkit.Rows("1"))
	testutil.SetTableMode(ctx, t, store, de, dbInfo, parent1Info, model.TableModeImport)
	tk.MustGetErrCode("insert into child_delete_cascade values(999, 1)", errno.ErrProtectedTableMode)
	tk.MustGetErrCode("update child_delete_cascade set parent_id = 1 where id = 111", errno.ErrProtectedTableMode)
	tkStale.MustGetErrCode("insert into child_delete_cascade values(999, 1)", errno.ErrProtectedTableMode)
	tkStale.MustGetErrCode("update child_delete_cascade set parent_id = 1 where id = 111", errno.ErrProtectedTableMode)
	_, hasLeakedMDL := tkStale.Session().GetSessionVars().GetRelatedTableForMDL().Load(parent1Info.ID)
	require.False(t, hasLeakedMDL)

	// Switching parent_1 back to Normal allows tkStale to write and registers parent_1 in MDL.
	testutil.SetTableMode(ctx, t, store, de, dbInfo, parent1Info, model.TableModeNormal)
	tkStale.MustExec("insert into child_delete_cascade values(996, 1)")
	_, hasParentMDL := tkStale.Session().GetSessionVars().GetRelatedTableForMDL().Load(parent1Info.ID)
	require.True(t, hasParentMDL)
	tkStale.MustExec("rollback")

	// Verify a transaction that snapshotted parent_1 in Import mode refreshes it once
	// parent_1 returns to Normal, while still rejecting while parent_1 remains in Import mode.
	parent1Info = getTableInfo(t, domain, "test", "parent_1")
	testutil.SetTableMode(ctx, t, store, de, dbInfo, parent1Info, model.TableModeImport)
	tkObsolete := testkit.NewTestKit(t, store)
	tkObsolete.MustExec("use test")
	tkObsolete.MustExec("begin pessimistic")
	tkObsolete.MustQuery("select * from t_fk_unrelated").Check(testkit.Rows("1"))
	tkObsolete.MustGetErrCode("insert into child_delete_cascade values(993, 1)", errno.ErrProtectedTableMode)
	testutil.SetTableMode(ctx, t, store, de, dbInfo, parent1Info, model.TableModeNormal)
	tkObsolete.MustExec("insert into child_delete_cascade values(993, 1)")
	tkObsolete.MustExec("rollback")

	// Verify a stale referral in a transaction snapshot does not cascade when a same-name
	// FK on the child table has been repointed to a different parent table.
	tk.MustExec("create table p_repoint_1(id int primary key)")
	tk.MustExec("create table p_repoint_2(id int primary key)")
	tk.MustExec("create table c_repoint(id int primary key, pid int, constraint fk_repoint foreign key (pid) references p_repoint_1(id))")
	tk.MustExec("insert into p_repoint_1 values(1)")
	tk.MustExec("insert into p_repoint_2 values(1)")
	tk.MustExec("insert into c_repoint values(10, 1)")
	tkRef := testkit.NewTestKit(t, store)
	tkRef.MustExec("use test")
	tkRef.MustExec("begin pessimistic")
	tkRef.MustQuery("select * from t_fk_unrelated").Check(testkit.Rows("1"))
	tk.MustExec("alter table c_repoint drop foreign key fk_repoint")
	tk.MustExec("alter table c_repoint add constraint fk_repoint foreign key (pid) references p_repoint_2(id) on delete cascade")
	tkRef.MustExec("delete from p_repoint_1 where id = 1")
	tkRef.MustExec("commit")
	tk.MustQuery("select * from c_repoint").Check(testkit.Rows("10 1"))
	tk.MustExec("drop table c_repoint, p_repoint_1, p_repoint_2")

	// Verify that a failed FK mode check in a subsequent statement preserves an MDL
	// registration that already existed in the transaction's MDL map.
	parent1Info = getTableInfo(t, domain, "test", "parent_1")
	priorSchemaVer := domain.InfoSchema().SchemaMetaVersion()
	testutil.SetTableMode(ctx, t, store, de, dbInfo, parent1Info, model.TableModeImport)
	tkPriorMDL := testkit.NewTestKit(t, store)
	tkPriorMDL.MustExec("use test")
	tkPriorMDL.MustExec("begin pessimistic")
	tkPriorMDL.MustQuery("select * from t_fk_unrelated").Check(testkit.Rows("1"))
	tkPriorMDL.Session().GetSessionVars().GetRelatedTableForMDL().Store(parent1Info.ID, priorSchemaVer)
	tkPriorMDL.MustGetErrCode("insert into child_delete_cascade values(991, 1)", errno.ErrProtectedTableMode)
	afterFailMDLVal, stillHasPriorMDL := tkPriorMDL.Session().GetSessionVars().GetRelatedTableForMDL().Load(parent1Info.ID)
	require.True(t, stillHasPriorMDL)
	require.Equal(t, priorSchemaVer, afterFailMDLVal)
	tkPriorMDL.MustExec("rollback")
	parent1Info = getTableInfo(t, domain, "test", "parent_1")
	testutil.SetTableMode(ctx, t, store, de, dbInfo, parent1Info, model.TableModeNormal)

	// Verify warm session-cached prepared child INSERT plans reject a protected parent
	// both with metadata lock enabled and disabled (Classic) or enabled (NextGen).
	tkCache := testkit.NewTestKit(t, store)
	tkCache.MustExec("use test")
	tkCache.MustExec("prepare stmt_fk_ins from 'insert into child_delete_cascade values(?, ?)'")
	mdlVals := []string{"ON", "OFF"}
	if kerneltype.IsNextGen() {
		mdlVals = []string{"ON"}
	}
	for _, mdlVal := range mdlVals {
		if !kerneltype.IsNextGen() {
			tk.MustExec("set global tidb_enable_metadata_lock = " + mdlVal)
		}
		tkCache.MustExec("set @id = 994, @pid = 1")
		tkCache.MustExec("execute stmt_fk_ins using @id, @pid")
		tkCache.MustExec("set @id = 995, @pid = 1")
		tkCache.MustExec("execute stmt_fk_ins using @id, @pid")
		tkCache.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
		tkCache.MustExec("delete from child_delete_cascade where id in (994, 995)")

		tkCache.MustExec("begin pessimistic")
		tkCache.MustQuery("select * from t_fk_unrelated").Check(testkit.Rows("1"))
		parent1Info = getTableInfo(t, domain, "test", "parent_1")
		testutil.SetTableMode(ctx, t, store, de, dbInfo, parent1Info, model.TableModeImport)
		tkCache.MustExec("set @id = 998, @pid = 1")
		tkCache.MustGetErrCode("execute stmt_fk_ins using @id, @pid", errno.ErrProtectedTableMode)
		_, hasLeakedParentMDL := tkCache.Session().GetSessionVars().GetRelatedTableForMDL().Load(parent1Info.ID)
		require.False(t, hasLeakedParentMDL)
		// Verify the failed prepared child INSERT does not hold MDL on parent_1,
		// so parent_1 can return to Normal before tkCache rolls back.
		parent1Info = getTableInfo(t, domain, "test", "parent_1")
		testutil.SetTableMode(ctx, t, store, de, dbInfo, parent1Info, model.TableModeNormal)
		tkCache.MustExec("rollback")
	}
	if !kerneltype.IsNextGen() {
		tk.MustExec("set global tidb_enable_metadata_lock = ON")
	}
	tkCache.MustExec("deallocate prepare stmt_fk_ins")

	// Verify a concurrent RENAME TABLE on an FK child table does not cause a
	// pessimistic RR transaction to skip the FK check and leave orphan rows.
	tk.MustExec("create table p_rename(id int primary key)")
	tk.MustExec("create table c_rename(id int primary key, pid int, constraint fk_rename foreign key (pid) references p_rename(id))")
	tk.MustExec("insert into p_rename values(1)")
	tk.MustExec("insert into c_rename values(10, 1)")
	tkRename := testkit.NewTestKit(t, store)
	tkRename.MustExec("use test")
	tkRename.MustExec("begin pessimistic")
	tkRename.MustQuery("select * from t_fk_unrelated").Check(testkit.Rows("1"))
	tk.MustExec("rename table c_rename to c_rename_2")
	tkRename.MustGetErrCode("delete from p_rename where id = 1", errno.ErrRowIsReferenced2)
	tkRename.MustExec("rollback")
	tk.MustQuery("select * from p_rename").Check(testkit.Rows("1"))
	tk.MustQuery("select * from c_rename_2").Check(testkit.Rows("10 1"))
	tk.MustExec("drop table c_rename_2, p_rename")

	// Verify a concurrent RENAME TABLE racing with MDL lookup returns a schema
	// change error instead of skipping the FK check.
	tk.MustExec("create table p_rename_race(id int primary key)")
	tk.MustExec("create table c_rename_race(id int primary key, pid int, constraint fk_rename_race foreign key (pid) references p_rename_race(id))")
	tk.MustExec("insert into p_rename_race values(1)")
	tk.MustExec("insert into c_rename_race values(10, 1)")
	cRenameRaceInfo := getTableInfo(t, domain, "test", "c_rename_race")
	tkRenameRace := testkit.NewTestKit(t, store)
	tkRenameRace.MustExec("use test")
	tkRenameRace.MustExec("begin pessimistic")
	tkRenameRace.MustQuery("select * from t_fk_unrelated").Check(testkit.Rows("1"))
	origTryLockMDL := physicalop.TryLockMDLAndUpdateSchemaIfNecessary
	defer func() {
		physicalop.TryLockMDLAndUpdateSchemaIfNecessary = origTryLockMDL
	}()
	renameTriggered := false
	physicalop.TryLockMDLAndUpdateSchemaIfNecessary = func(
		hookCtx context.Context,
		sctx base.PlanContext,
		dbName ast.CIStr,
		tbl table.Table,
		is infoschema.InfoSchema,
	) (table.Table, error) {
		if tbl.Meta().ID == cRenameRaceInfo.ID && !renameTriggered {
			renameTriggered = true
			tk.MustExec("rename table c_rename_race to c_rename_race_2")
		}
		return origTryLockMDL(hookCtx, sctx, dbName, tbl, is)
	}
	renameErr := tkRenameRace.ExecToErr("delete from p_rename_race where id > 0")
	physicalop.TryLockMDLAndUpdateSchemaIfNecessary = origTryLockMDL
	require.True(t, renameTriggered)
	require.Error(t, renameErr)
	require.True(t, plannererrors.ErrSchemaChanged.Equal(renameErr), "unexpected error: %v", renameErr)
	tkRenameRace.MustExec("rollback")
	tk.MustQuery("select * from p_rename_race").Check(testkit.Rows("1"))
	tk.MustQuery("select * from c_rename_race_2").Check(testkit.Rows("10 1"))
	tk.MustExec("drop table c_rename_race_2, p_rename_race")

	// Verify a prepared parent DELETE remains executable after dropping its FK
	// child table, both with prepared plan cache enabled and disabled.
	for _, cacheEnabled := range []string{"ON", "OFF"} {
		tk.MustExec("create table p_drop_child(id int primary key)")
		tk.MustExec("create table c_drop_child(id int primary key, pid int, foreign key (pid) references p_drop_child(id))")
		tk.MustExec("insert into p_drop_child values(1), (2)")
		tk.MustExec("insert into c_drop_child values(10, 1)")
		tkDrop := testkit.NewTestKit(t, store)
		tkDrop.MustExec("use test")
		tkDrop.MustExec("set @@tidb_enable_prepared_plan_cache = " + cacheEnabled)
		tkDrop.MustExec("prepare stmt_del_p from 'delete from p_drop_child where id = ?'")
		tkDrop.MustExec("set @id = 2")
		tkDrop.MustExec("execute stmt_del_p using @id")
		tk.MustExec("drop table c_drop_child")
		tkDrop.MustExec("set @id = 1")
		tkDrop.MustExec("execute stmt_del_p using @id")
		tkDrop.MustExec("deallocate prepare stmt_del_p")
		tk.MustQuery("select * from p_drop_child").Check(testkit.Rows())
		tk.MustExec("drop table p_drop_child")
	}

	tk.MustExec("drop table t_fk_unrelated")
	testutil.SetTableMode(ctx, t, store, de, dbInfo, childCascadeInfo, model.TableModeImport)

	// set table mode to normal, expect all operations are allowed
	for _, tbl := range childTables {
		tblInfo := getTableInfo(t, domain, "test", tbl)
		testutil.SetTableMode(ctx, t, store, de, dbInfo, tblInfo, model.TableModeNormal)
	}
	tk.MustExec("delete from parent_1 where id = 1")
	tk.MustQuery("select * from child_delete_cascade").Check(testkit.Rows())
	tk.MustExec("update parent_2 set id = 22 where id = 2")
	tk.MustQuery("select * from child_update_cascade").Check(testkit.Rows("222 22"))
	tk.MustExec("insert into parent_2 values (22, 'parent_11') on duplicate key update id =222")
	tk.MustQuery("select * from child_update_cascade").Check(testkit.Rows("222 222"))
	tk.MustExec("delete from parent_3 where id = 3")
	tk.MustQuery("select * from child_delete_set_null").Check(testkit.Rows("333 <nil>"))
	tk.MustExec("update parent_4 set id = 44 where id = 4")
	tk.MustQuery("select * from child_update_set_null").Check(testkit.Rows("444 <nil>", "555 5"))
	tk.MustExec("insert into parent_4 values (5, 'parent_55') on duplicate key update id =55")
	tk.MustQuery("select * from child_update_set_null").Check(testkit.Rows("444 <nil>", "555 <nil>"))
}

func TestRenameTableCrossSchemaSameNameForeignKey(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("create database fk_rename_db")
	tk.MustExec("use test")

	tk.MustExec("create table parent (id int primary key, note varchar(16))")
	tk.MustExec("insert into parent values (1, 'orig')")
	tk.MustExec("create table child (id int primary key, pid int, index(pid), constraint fk_c foreign key (pid) references parent(id) on delete cascade)")
	tk.MustExec("insert into child values (1, 1), (2, 1)")

	// Single-table cross-schema rename keeping the same table name (#72714, #71514).
	tk.MustExec("rename table parent to fk_rename_db.parent")
	childInfo := getTableInfo(t, dom, "test", "child")
	require.Equal(t, "fk_rename_db", childInfo.ForeignKeys[0].RefSchema.L)
	require.Equal(t, "parent", childInfo.ForeignKeys[0].RefTable.L)
	tk.MustGetDBError("insert into child values (3, 99)", plannererrors.ErrNoReferencedRow2)

	// Recreating an unrelated table at the old name must not detach or mis-cascade child rows.
	tk.MustExec("create table parent (id int primary key, note varchar(16))")
	tk.MustExec("insert into parent values (1, 'unrelated')")
	tk.MustExec("delete from parent where id = 1")
	tk.MustQuery("select id, pid from child order by id").Check(testkit.Rows("1 1", "2 1"))

	// Deleting from the real moved parent must cascade to child.
	tk.MustExec("delete from fk_rename_db.parent where id = 1")
	tk.MustQuery("select id, pid from child").Check(testkit.Rows())

	// Self-referencing single-table cross-schema same-name rename.
	tk.MustExec("create table self_same (id int primary key, pid int, foreign key (pid) references self_same(id))")
	tk.MustExec("insert into self_same values (1, null), (2, 1)")
	tk.MustExec("alter table self_same rename to fk_rename_db.self_same")
	selfInfo := getTableInfo(t, dom, "fk_rename_db", "self_same")
	require.Equal(t, "fk_rename_db", selfInfo.ForeignKeys[0].RefSchema.L)
	tk.MustGetDBError("delete from fk_rename_db.self_same where id = 1", plannererrors.ErrRowIsReferenced2)
	tk.MustGetDBError("insert into fk_rename_db.self_same values (3, 99)", plannererrors.ErrNoReferencedRow2)
}

func TestModifyColumnForeignKeyCompatibilityAndReorgRename(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("use test")

	// Case 1 (#69652): SET NULL child column cannot become NOT NULL.
	tk.MustExec("create table p_null (id int primary key)")
	tk.MustExec("create table c_null (id int primary key, pid int, index(pid), constraint fk_null foreign key (pid) references p_null(id) on delete set null)")
	tk.MustGetDBError("alter table c_null modify column pid int not null", infoschema.ErrForeignKeyColumnNotNull)

	// Case 2 (#69652): Signed/unsigned and collation changes must match referenced/referencing columns.
	tk.MustExec("create table p_sign (a int primary key, s varchar(10) collate utf8mb4_bin, index(s))")
	tk.MustExec("create table c_sign (a int, s varchar(10) collate utf8mb4_bin, index(a), index(s), constraint fk_a foreign key (a) references p_sign(a), constraint fk_s foreign key (s) references p_sign(s))")
	tk.MustGetDBError("alter table c_sign modify column a int unsigned", dbterror.ErrFKIncompatibleColumns)
	tk.MustGetDBError("alter table p_sign modify column a int unsigned", dbterror.ErrFKIncompatibleColumns)
	tk.MustGetDBError("alter table c_sign modify column s varchar(10) collate utf8mb4_general_ci", dbterror.ErrFKIncompatibleColumns)
	tk.MustGetDBError("alter table p_sign modify column s varchar(10) collate utf8mb4_general_ci", dbterror.ErrFKIncompatibleColumns)

	// Case 3: Reorg / IndexReorg CHANGE COLUMN widening CHAR(10) -> CHAR(20) while renaming must update FK cols.
	tk.MustExec("create table p_char (id int primary key, code char(10), unique key uk_code(code))")
	tk.MustExec("create table c_char (id int primary key, pcode char(10), key idx_pcode(pcode), constraint fk_code foreign key (pcode) references p_char(code))")
	tk.MustExec("insert into p_char values (1, 'abc')")
	tk.MustExec("insert into c_char values (10, 'abc')")

	// Parent CHAR(10) -> CHAR(20) + rename first so child widening remains compatible.
	tk.MustExec("alter table p_char change column code code_v2 char(20)")
	cCharInfo := getTableInfo(t, dom, "test", "c_char")
	require.Equal(t, "code_v2", cCharInfo.ForeignKeys[0].RefCols[0].L)
	tk.MustExec("alter table c_char change column pcode pcode_v2 char(20)")
	cCharInfo = getTableInfo(t, dom, "test", "c_char")
	require.Equal(t, "pcode_v2", cCharInfo.ForeignKeys[0].Cols[0].L)
	require.Equal(t, "code_v2", cCharInfo.ForeignKeys[0].RefCols[0].L)
	tk.MustGetDBError("insert into c_char values (11, 'missing')", plannererrors.ErrNoReferencedRow2)
	tk.MustGetDBError("delete from p_char where id = 1", plannererrors.ErrRowIsReferenced2)
}

func TestForeignKeySupportingIndexPKAndRollback(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("use test")
	tk2.MustExec("use test")

	// Clustered single-column PK covers FK without creating a redundant secondary index,
	// and allows dropping a redundant secondary index in the same ALTER TABLE.
	tk.MustExec("create table pk_p (id int primary key)")
	tk.MustExec("create table pk_c (id int primary key)")
	tk.MustExec("alter table pk_c add constraint fk_pk foreign key (id) references pk_p(id)")
	pkCInfo := getTableInfo(t, dom, "test", "pk_c")
	require.Empty(t, pkCInfo.Indices)

	tk.MustExec("create table pk_c2 (id int primary key, key idx_dup(id))")
	tk.MustExec("alter table pk_c2 drop index idx_dup, add constraint fk_pk2 foreign key (id) references pk_p(id)")
	pkC2Info := getTableInfo(t, dom, "test", "pk_c2")
	require.Empty(t, pkC2Info.Indices)
	require.Len(t, pkC2Info.ForeignKeys, 1)

	// Non-public index must not count as FK coverage for DROP INDEX, and rolling back
	// an ADD INDEX (standalone or multi-schema) when no other valid FK index exists must not loop (#66650).
	tk.MustExec("create table rb_c (id int primary key, pid int, marker int, key idx_unsafe(pid) where marker is not null)")
	// Simulate a legacy persisted FK whose only index was an unsafe partial index (#71405).
	rbCInfo := getTableInfo(t, dom, "test", "rb_c")
	ctx := tk.Session()
	require.NoError(t, sessiontxn.NewTxn(context.Background(), ctx))
	txn, err := ctx.Txn(true)
	require.NoError(t, err)
	dbInfo, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)
	cloned := rbCInfo.Clone()
	cloned.MaxForeignKeyID = 1
	cloned.ForeignKeys = []*model.FKInfo{{
		ID:        1,
		Name:      ast.NewCIStr("fk_legacy"),
		RefSchema: ast.NewCIStr("test"),
		RefTable:  ast.NewCIStr("pk_p"),
		RefCols:   []ast.CIStr{ast.NewCIStr("id")},
		Cols:      []ast.CIStr{ast.NewCIStr("pid")},
		State:     model.StatePublic,
		Version:   model.FKVersion1,
	}}
	m := meta.NewMutator(txn)
	require.NoError(t, m.UpdateTable(dbInfo.ID, cloned))
	ver, err := m.GenSchemaVersion()
	require.NoError(t, err)
	require.NoError(t, m.SetSchemaDiff(&model.SchemaDiff{
		Version:  ver,
		Type:     model.ActionAddForeignKey,
		SchemaID: dbInfo.ID,
		TableID:  cloned.ID,
	}))
	require.NoError(t, txn.Commit(context.Background()))
	require.NoError(t, dom.Reload())

	cancelled := false
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.TableName == "rb_c" && job.Type == model.ActionMultiSchemaChange && !cancelled {
			for _, sub := range job.MultiSchemaInfo.SubJobs {
				if sub.Type == model.ActionAddIndex && sub.SchemaState == model.StateDeleteOnly {
					cancelled = true
					_, _ = tk2.Exec(fmt.Sprintf("admin cancel ddl jobs %d", job.ID))
					break
				}
			}
		}
	})
	tk.MustGetDBError("alter table rb_c add index idx_good(pid), add column extra int", dbterror.ErrCancelledDDLJob)
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep")
	require.True(t, cancelled)
	rbCAfter := getTableInfo(t, dom, "test", "rb_c")
	require.Len(t, rbCAfter.Indices, 1)
	require.Equal(t, "idx_unsafe", rbCAfter.Indices[0].Name.L)
}

func TestPartitionAndExchangeForeignKeyChecks(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@global.tidb_enable_foreign_key=1")
	tk.MustExec("set @@foreign_key_checks=1")
	tk.MustExec("use test")

	tk.MustExec("create table part_p (id int primary key)")
	tk.MustExec("create table part_c (id int primary key, foreign key (id) references part_p(id))")
	tk.MustExec("insert into part_p values (1)")
	tk.MustExec("insert into part_c values (1)")

	// #71014: ALTER TABLE ... PARTITION BY must reject both parent and child FK tables.
	tk.MustGetDBError("alter table part_p partition by hash(id) partitions 2", infoschema.ErrForeignKeyOnPartitioned)
	tk.MustGetDBError("alter table part_c partition by hash(id) partitions 2", infoschema.ErrForeignKeyOnPartitioned)

	// EXCHANGE PARTITION must also reject a non-partitioned table referenced as a parent by an FK.
	tk.MustExec("create table part_target (id int primary key) partition by range (id) (partition p0 values less than (100))")
	tk.MustGetDBError("alter table part_target exchange partition p0 with table part_p", dbterror.ErrPartitionExchangeForeignKey)
	tk.MustGetDBError("alter table part_target exchange partition p0 with table part_c", dbterror.ErrPartitionExchangeForeignKey)
	tk.MustQuery("select * from part_p").Check(testkit.Rows("1"))
	tk.MustQuery("select * from part_c").Check(testkit.Rows("1"))
}

func TestAddForeignKeyParentDiff(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	other := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table p(id int primary key)")
	tk.MustExec("create table c(id int primary key,pid int,key(pid))")
	original := getTableInfo(t, dom, "test", "p").ID
	// The name still resolves, but the submitted snapshot has the wrong physical ID.
	const hook = "github.com/pingcap/tidb/pkg/ddl/beforeSubmitAddForeignKey"
	testfailpoint.EnableCall(t, hook, func() { other.MustExec("truncate table test.p") })
	tk.MustExec("alter table c add constraint fk foreign key(pid) references p(id)")
	testfailpoint.Disable(t, hook)
	current := getTableInfo(t, dom, "test", "p").ID
	require.NotEqual(t, original, current)
	diff := getLatestSchemaDiff(t, tk)
	require.Equal(t, model.ActionAddForeignKey, diff.Type)
	require.Len(t, diff.AffectedOpts, 1)
	require.Equal(t, current, diff.AffectedOpts[0].TableID)
	require.Equal(t, diff.SchemaID, diff.AffectedOpts[0].SchemaID)
	tk.MustExec("alter table c add foreign key(pid) references c(id)")
	require.Empty(t, getLatestSchemaDiff(t, tk).AffectedOpts)
	tk.MustExec("set foreign_key_checks=0")
	tk.MustExec("alter table c add foreign key(pid) references missing(id)")
	require.Empty(t, getLatestSchemaDiff(t, tk).AffectedOpts)
}
