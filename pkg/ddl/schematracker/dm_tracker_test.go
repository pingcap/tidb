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

// Copyright 2013 The ql Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSES/QL-LICENSE file.

package schematracker_test

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/ddl/schematracker"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/autoid"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/stretchr/testify/require"
)

func execCreate(t *testing.T, tracker schematracker.SchemaTracker, sql string) {
	sctx := mock.NewContext()
	p := parser.New()
	stmt, err := p.ParseOneStmt(sql, "", "")
	require.NoError(t, err)
	err = tracker.CreateTable(sctx, stmt.(*ast.CreateTableStmt))
	require.NoError(t, err)
}

func TestNoNumLimit(t *testing.T) {
	sql := "create table test.t_too_large ("
	cnt := 3000
	for i := 1; i <= cnt; i++ {
		sql += fmt.Sprintf("a%d double, b%d double, c%d double, d%d double", i, i, i, i)
		if i != cnt {
			sql += ","
		}
	}
	sql += ");"

	tracker := schematracker.NewSchemaTracker(2)
	tracker.CreateTestDB(nil)
	execCreate(t, tracker, sql)

	sql = "create table test.t_too_many_indexes ("
	for i := range 100 {
		if i != 0 {
			sql += ","
		}
		sql += fmt.Sprintf("c%d int", i)
	}
	for i := range 100 {
		sql += ","
		sql += fmt.Sprintf("key k%d(c%d)", i, i)
	}
	sql += ");"
	execCreate(t, tracker, sql)

	sql = "alter table test.t_too_large add column alter_new_col int"
	execAlter(t, tracker, sql)
}

func TestCreateTableLongIndex(t *testing.T) {
	sql := "create table test.t (c1 int, c2 blob, c3 varchar(64), index idx_c2(c2(555555)));"

	tracker := schematracker.NewSchemaTracker(2)
	tracker.CreateTestDB(nil)
	execCreate(t, tracker, sql)
	sql2 := "create table test.t2 (c1 int, c2 blob, c3 varchar(64), unique index idx_c2(c2(555555)));"
	execCreate(t, tracker, sql2)
	sql3 := "create table test.t3 (c1 int, c2 blob, c3 varchar(64), index idx_c2_c3(c3, c2(555555)));"
	execCreate(t, tracker, sql3)
}

func execAlter(t *testing.T, tracker schematracker.SchemaTracker, sql string) {
	ctx := context.Background()
	sctx := mock.NewContext()
	p := parser.New()
	stmt, err := p.ParseOneStmt(sql, "", "")
	require.NoError(t, err)
	err = tracker.AlterTable(ctx, sctx, stmt.(*ast.AlterTableStmt))
	require.NoError(t, err)
}

func execDDL(t *testing.T, tracker schematracker.SchemaTracker, sql string) {
	p := parser.New()
	stmt, err := p.ParseOneStmt(sql, "", "")
	require.NoError(t, err)
	switch stmt := stmt.(type) {
	case *ast.CreateTableStmt:
		execCreate(t, tracker, sql)
		return
	case *ast.AlterTableStmt:
		execAlter(t, tracker, sql)
		return
	case *ast.CreateIndexStmt:
		sctx := mock.NewContext()
		err = tracker.CreateIndex(sctx, stmt)
	case *ast.DropIndexStmt:
		sctx := mock.NewContext()
		err = tracker.DropIndex(sctx, stmt)
	default:
		require.Failf(t, "unsupported DDL", "%T", stmt)
	}
	require.NoError(t, err)
}

func mustTableByName(t *testing.T, tracker schematracker.SchemaTracker, schema, table string) *model.TableInfo {
	tblInfo, err := tracker.TableByName(context.Background(), ast.NewCIStr(schema), ast.NewCIStr(table))
	require.NoError(t, err)
	return tblInfo
}

func TestSchemaTrackerAddPartitionRebuildsStorageClass(t *testing.T) {
	tests := []struct {
		name         string
		create       string
		alter        string
		expectedTier string
	}{
		{
			name: "range expression",
			create: `create table test.t (id int) ENGINE_ATTRIBUTE = '{"storage_class": {"tier":"IA", "less_than":"300"}}'
partition by range (id) (partition p0 values less than (100), partition p1 values less than (200))`,
			alter:        `alter table test.t add partition (partition p2 values less than (100 + 200))`,
			expectedTier: model.StorageClassTierIA,
		},
		{
			name: "range expression out of scope",
			create: `create table test.t (id int) ENGINE_ATTRIBUTE = '{"storage_class": {"tier":"IA", "less_than":"200"}}'
partition by range (id) (partition p0 values less than (100), partition p1 values less than (200))`,
			alter:        `alter table test.t add partition (partition p2 values less than (100 + 200))`,
			expectedTier: model.StorageClassTierStandard,
		},
		{
			name: "list expression",
			create: `create table test.t (id int) ENGINE_ATTRIBUTE = '{"storage_class": {"tier":"IA", "values_in":["4"]}}'
partition by list (id) (partition p0 values in (1, 2))`,
			alter:        `alter table test.t add partition (partition p1 values in (2 + 2))`,
			expectedTier: model.StorageClassTierIA,
		},
		{
			name: "list expression out of scope",
			create: `create table test.t (id int) ENGINE_ATTRIBUTE = '{"storage_class": {"tier":"IA", "values_in":["5"]}}'
partition by list (id) (partition p0 values in (1, 2))`,
			alter:        `alter table test.t add partition (partition p1 values in (2 + 2))`,
			expectedTier: model.StorageClassTierStandard,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tracker := schematracker.NewSchemaTracker(2)
			tracker.CreateTestDB(nil)
			execCreate(t, tracker, tt.create)
			execAlter(t, tracker, tt.alter)

			tblInfo := mustTableByName(t, tracker, "test", "t")
			require.Equal(t, tt.expectedTier, tblInfo.Partition.Definitions[len(tblInfo.Partition.Definitions)-1].StorageClassTier)
		})
	}

	t.Run("show create propagates invalid storage class engine attribute", func(t *testing.T) {
		tracker := schematracker.NewSchemaTracker(2)
		tracker.CreateTestDB(nil)
		execCreate(t, tracker, "create table test.t (id int)")

		tblInfo := mustTableByName(t, tracker, "test", "t")
		tblInfo.EngineAttribute = `{"storage_class":`
		checkShowCreateTableError(t, tblInfo, "unexpected end of JSON input")
	})
}

func requireExpressionIndexHiddenColumnsPublic(t *testing.T, tblInfo *model.TableInfo) {
	t.Helper()

	found := false
	for _, idx := range tblInfo.Indices {
		if idx.State != model.StatePublic {
			continue
		}
		for _, idxCol := range idx.Columns {
			col := tblInfo.Columns[idxCol.Offset]
			if !col.Hidden || !col.IsGenerated() {
				continue
			}
			found = true
			require.Equal(t, model.StatePublic, col.State)
		}
	}
	require.True(t, found, "table %s should contain at least one public expression index hidden column", tblInfo.Name.O)
}

func TestExpressionIndexHiddenColumnState(t *testing.T) {
	cases := []struct {
		name string
		ddls []string
	}{
		{
			name: "create table",
			ddls: []string{
				"create table test.t (id int primary key, name varchar(64), unique key uk_lower_name ((lower(name))))",
			},
		},
		{
			name: "create index",
			ddls: []string{
				"create table test.t (id int primary key, name varchar(64))",
				"create unique index uk_lower_name on test.t ((lower(name)))",
			},
		},
		{
			name: "alter table add index",
			ddls: []string{
				"create table test.t (id int primary key, name varchar(64))",
				"alter table test.t add unique key uk_lower_name ((lower(name)))",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tracker := schematracker.NewSchemaTracker(2)
			tracker.CreateTestDB(nil)
			for _, ddl := range tc.ddls {
				execDDL(t, tracker, ddl)
			}

			tblInfo := mustTableByName(t, tracker, "test", "t")
			requireExpressionIndexHiddenColumnsPublic(t, tblInfo)
		})
	}
}

func TestAlterPK(t *testing.T) {
	sql := "create table test.t (c1 int primary key, c2 blob);"

	tracker := schematracker.NewSchemaTracker(2)
	tracker.CreateTestDB(nil)
	execCreate(t, tracker, sql)

	tblInfo := mustTableByName(t, tracker, "test", "t")
	require.Equal(t, 1, len(tblInfo.Indices))

	sql = "alter table test.t drop primary key;"
	execAlter(t, tracker, sql)
	// TableInfo should be immutable.
	require.Equal(t, 1, len(tblInfo.Indices))
	tblInfo = mustTableByName(t, tracker, "test", "t")
	require.Equal(t, 0, len(tblInfo.Indices))

	sql = "alter table test.t add primary key(c1);"
	execAlter(t, tracker, sql)
	tblInfo = mustTableByName(t, tracker, "test", "t")
	require.Equal(t, 1, len(tblInfo.Indices))

	sql = "alter table test.t drop primary key;"
	execAlter(t, tracker, sql)
	tblInfo = mustTableByName(t, tracker, "test", "t")
	require.Equal(t, 0, len(tblInfo.Indices))
}

func TestDropColumn(t *testing.T) {
	sql := "create table test.t(a int, b int auto_increment, c int, key(b))"

	tracker := schematracker.NewSchemaTracker(2)
	tracker.CreateTestDB(nil)
	execCreate(t, tracker, sql)

	tblInfo := mustTableByName(t, tracker, "test", "t")
	require.Equal(t, 1, len(tblInfo.Indices))

	sql = "alter table test.t drop column b"
	execAlter(t, tracker, sql)
	tblInfo = mustTableByName(t, tracker, "test", "t")
	require.Equal(t, 0, len(tblInfo.Indices))

	sql = "alter table test.t add index idx_2_col(a, c)"
	execAlter(t, tracker, sql)
	tblInfo = mustTableByName(t, tracker, "test", "t")
	require.Equal(t, 1, len(tblInfo.Indices))

	sql = "alter table test.t drop column c"
	execAlter(t, tracker, sql)
	tblInfo = mustTableByName(t, tracker, "test", "t")
	require.Equal(t, 1, len(tblInfo.Indices))
	require.Equal(t, 1, len(tblInfo.Columns))
}

func checkShowCreateTable(t *testing.T, tblInfo *model.TableInfo, expected string) {
	sctx := mock.NewContext()

	result := bytes.NewBuffer(make([]byte, 0, 512))
	err := executor.ConstructResultOfShowCreateTable(sctx, ast.CIStr{}, tblInfo, autoid.Allocators{}, result)
	require.NoError(t, err)
	require.Equal(t, expected, result.String())
}

func checkShowCreateTableError(t *testing.T, tblInfo *model.TableInfo, expectedErr string) {
	sctx := mock.NewContext()

	result := bytes.NewBuffer(make([]byte, 0, 512))
	err := executor.ConstructResultOfShowCreateTable(sctx, ast.CIStr{}, tblInfo, autoid.Allocators{}, result)
	require.ErrorContains(t, err, expectedErr)
}

func TestIndexLength(t *testing.T) {
	// copy TestIndexLength in db_integration_test.go
	sql := "create table test.t(a text, b text charset ascii, c blob, index(a(768)), index (b(3072)), index (c(3072)));"

	tracker := schematracker.NewSchemaTracker(2)
	tracker.CreateTestDB(nil)
	execCreate(t, tracker, sql)

	tblInfo := mustTableByName(t, tracker, "test", "t")

	expected := "CREATE TABLE `t` (\n" +
		"  `a` text DEFAULT NULL,\n" +
		"  `b` text CHARACTER SET ascii COLLATE ascii_bin DEFAULT NULL,\n" +
		"  `c` blob DEFAULT NULL,\n" +
		"  KEY `a` (`a`(768)),\n" +
		"  KEY `b` (`b`(3072)),\n" +
		"  KEY `c` (`c`(3072))\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
	checkShowCreateTable(t, tblInfo, expected)

	err := tracker.DeleteTable(ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)

	sql = "create table test.t(a text, b text charset ascii, c blob);"
	execCreate(t, tracker, sql)

	sql = "alter table test.t add index (a(768))"
	execAlter(t, tracker, sql)
	sql = "alter table test.t add index (b(3072))"
	execAlter(t, tracker, sql)
	sql = "alter table test.t add index (c(3072))"
	execAlter(t, tracker, sql)

	tblInfo = mustTableByName(t, tracker, "test", "t")
	checkShowCreateTable(t, tblInfo, expected)
}

func TestCreateTableWithIndex(t *testing.T) {
	// See issue 56045
	sql := "create table test.t(col_1 json, KEY idx_1 ((cast(col_1 as char(64) array))))"
	tracker := schematracker.NewSchemaTracker(2)
	tracker.CreateTestDB(nil)
	execCreate(t, tracker, sql)

	sql = "alter table test.t rename index idx_1 to idx_1_1"
	execAlter(t, tracker, sql)
	sql = "alter table test.t add index idx_1 ((cast(col_1 as char(64) array)))"
	execAlter(t, tracker, sql)

	tblInfo := mustTableByName(t, tracker, "test", "t")
	expected := "CREATE TABLE `t` (\n" +
		"  `col_1` json DEFAULT NULL,\n" +
		"  KEY `idx_1_1` ((cast(`col_1` as char(64) array))),\n" +
		"  KEY `idx_1` ((cast(`col_1` as char(64) array)))\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
	checkShowCreateTable(t, tblInfo, expected)
}

func TestCreateIgnoredIndexTypeWithNilIndexOption(t *testing.T) {
	tracker := schematracker.NewSchemaTracker(2)
	tracker.CreateTestDB(nil)
	execCreate(t, tracker, "create table test.t (a int, b text)")

	// Non-btree indexes are ignored, so DM may construct statements internally
	// without an IndexOption without panicking.
	stmt := &ast.CreateIndexStmt{
		KeyType:   ast.IndexKeyTypeColumnar,
		IndexName: "ft",
		Table:     &ast.TableName{Schema: ast.NewCIStr("test"), Name: ast.NewCIStr("t")},
		IndexPartSpecifications: []*ast.IndexPartSpecification{
			{Column: &ast.ColumnName{Name: ast.NewCIStr("b")}},
		},
	}
	require.NoError(t, tracker.CreateIndex(mock.NewContext(), stmt))

	tblInfo := mustTableByName(t, tracker, "test", "t")
	require.Empty(t, tblInfo.Indices)
}

func TestSchemaTrackerIgnoresNonBTreeIndexes(t *testing.T) {
	tracker := schematracker.NewSchemaTracker(2)
	tracker.CreateTestDB(nil)

	// The tracker only maintains btree indexes. FULLTEXT indexes are ignored
	// instead of being approximated as btree indexes, which would reject TEXT
	// columns without a prefix length.
	execCreate(t, tracker, "create table test.t (a int, b text, fulltext key ft_b (b), columnar index ci_b (b) using inverted)")
	tblInfo := mustTableByName(t, tracker, "test", "t")
	require.Empty(t, tblInfo.Indices)

	execCreate(t, tracker, "create table test.t_anon (a int, b text, fulltext (b))")
	tblInfo = mustTableByName(t, tracker, "test", "t_anon")
	require.Empty(t, tblInfo.Indices)

	execDDL(t, tracker, "create fulltext index ft_b2 on test.t (b)")
	execAlter(t, tracker, "alter table test.t add fulltext key ft_b3 (b)")
	execDDL(t, tracker, "create index ci_b2 on test.t (b) using inverted")
	tblInfo = mustTableByName(t, tracker, "test", "t")
	require.Empty(t, tblInfo.Indices)

	// Dropping, renaming or changing the visibility of an ignored index is a
	// no-op.
	execDDL(t, tracker, "drop index ft_b on test.t")
	execAlter(t, tracker, "alter table test.t rename index ft_b3 to ft_b4")
	execAlter(t, tracker, "alter table test.t alter index ft_b visible")
	tblInfo = mustTableByName(t, tracker, "test", "t")
	require.Empty(t, tblInfo.Indices)

	// Visibility changes must still be applied to tracked btree indexes.
	execCreate(t, tracker, "create table test.t_btree (a int, key idx_a (a))")
	execAlter(t, tracker, "alter table test.t_btree alter index idx_a invisible")
	tblInfo = mustTableByName(t, tracker, "test", "t_btree")
	require.Len(t, tblInfo.Indices, 1)
	require.True(t, tblInfo.Indices[0].Invisible)
	execAlter(t, tracker, "alter table test.t_btree alter index idx_a visible")
	tblInfo = mustTableByName(t, tracker, "test", "t_btree")
	require.False(t, tblInfo.Indices[0].Invisible)

	// Tables restored from TableInfo use the same filter, including index types
	// that only exist in the AST (e.g. hypothetical indexes).
	info := &model.TableInfo{
		Name:    ast.NewCIStr("t_info"),
		Columns: []*model.ColumnInfo{{Name: ast.NewCIStr("a"), ID: 1, State: model.StatePublic}},
		Indices: []*model.IndexInfo{
			{Name: ast.NewCIStr("idx_btree"), Tp: ast.IndexTypeBtree, State: model.StatePublic},
			{Name: ast.NewCIStr("idx_ft"), Tp: ast.IndexTypeFulltext, State: model.StatePublic, FullTextInfo: &model.FullTextIndexInfo{}},
			{Name: ast.NewCIStr("idx_hypo"), Tp: ast.IndexTypeHypo, State: model.StatePublic},
		},
	}
	require.NoError(t, tracker.CreateTableWithInfo(mock.NewContext(), ast.NewCIStr("test"), info, nil))
	tblInfo = mustTableByName(t, tracker, "test", "t_info")
	require.Len(t, tblInfo.Indices, 1)
	require.Equal(t, "idx_btree", tblInfo.Indices[0].Name.L)
	require.Len(t, info.Indices, 3, "the original table info must not be mutated")

	// Anonymous constraint names are allocated by the table builder over the
	// complete constraint list, so the tracked UNIQUE index keeps the name it
	// gets upstream ("b_2", because the ignored FULLTEXT index takes "b").
	// Otherwise the tracker would name it "b" and a later "DROP INDEX b"
	// (aimed at the FULLTEXT index) would remove the wrong index.
	execCreate(t, tracker, "create table test.t_anon_name (b text, fulltext (b), unique (b(10)))")
	tblInfo = mustTableByName(t, tracker, "test", "t_anon_name")
	require.Len(t, tblInfo.Indices, 1)
	require.Equal(t, "b_2", tblInfo.Indices[0].Name.L)
	execDDL(t, tracker, "drop index b on test.t_anon_name")
	tblInfo = mustTableByName(t, tracker, "test", "t_anon_name")
	require.Len(t, tblInfo.Indices, 1)
	require.Equal(t, "b_2", tblInfo.Indices[0].Name.L)

	// Column-level constraints are expanded after the table-level ones, so an
	// inline UNIQUE index must keep the upstream name as well.
	execCreate(t, tracker, "create table test.t_inline_anon (b varchar(32) unique, fulltext (b))")
	tblInfo = mustTableByName(t, tracker, "test", "t_inline_anon")
	require.Len(t, tblInfo.Indices, 1)
	require.Equal(t, "b_2", tblInfo.Indices[0].Name.L)
	execDDL(t, tracker, "drop index b on test.t_inline_anon")
	tblInfo = mustTableByName(t, tracker, "test", "t_inline_anon")
	require.Len(t, tblInfo.Indices, 1)
	require.Equal(t, "b_2", tblInfo.Indices[0].Name.L)

	// Anonymous name allocation must stay case-insensitive when the preliminary
	// pass makes a table-level index name explicit: the regenerated inline
	// UNIQUE still needs the upstream "B_2" name, otherwise the tracker stores
	// two indexes named "B" and a later DROP INDEX removes both.
	execCreate(t, tracker, "create table test.t_mixed_case (B int unique, key (B))")
	tblInfo = mustTableByName(t, tracker, "test", "t_mixed_case")
	require.Len(t, tblInfo.Indices, 2)
	require.Equal(t, "b", tblInfo.Indices[0].Name.L)
	require.Equal(t, "b_2", tblInfo.Indices[1].Name.L)
	execDDL(t, tracker, "drop index B on test.t_mixed_case")
	tblInfo = mustTableByName(t, tracker, "test", "t_mixed_case")
	require.Len(t, tblInfo.Indices, 1)
	require.Equal(t, "b_2", tblInfo.Indices[0].Name.L)

	// With CHECK constraints enabled, the preliminary naming pass must expand
	// inline constraints just like the builder: an anonymous table-level CHECK
	// must not take a name reserved by an inline named CHECK.
	prevCheckConstraint := vardef.EnableCheckConstraint.Load()
	vardef.EnableCheckConstraint.Store(true)
	defer vardef.EnableCheckConstraint.Store(prevCheckConstraint)

	checkTracker := schematracker.NewSchemaTracker(2)
	checkTracker.CreateTestDB(nil)
	execCreate(t, checkTracker, "create table test.t (a int constraint t_chk_1 check (a > 0), check (a < 100))")
	tblInfo = mustTableByName(t, checkTracker, "test", "t")
	require.Len(t, tblInfo.Constraints, 2)
	require.Equal(t, "t_chk_2", tblInfo.Constraints[0].Name.L)
	require.Equal(t, "t_chk_1", tblInfo.Constraints[1].Name.L)

	// The same expansion keeps the generated name of an inline UNIQUE index
	// aligned, so a later DROP INDEX targets the same index upstream.
	uniqueTracker := schematracker.NewSchemaTracker(2)
	uniqueTracker.CreateTestDB(nil)
	execCreate(t, uniqueTracker, "create table test.t (t_chk_1 int unique, check (t_chk_1 > 0))")
	tblInfo = mustTableByName(t, uniqueTracker, "test", "t")
	require.Len(t, tblInfo.Indices, 1)
	require.Equal(t, "t_chk_1", tblInfo.Indices[0].Name.L)
	require.Len(t, tblInfo.Constraints, 1)
	require.Equal(t, "t_chk_2", tblInfo.Constraints[0].Name.L)

	// Repeated inline options must be expanded exactly like the builder: its
	// duplicate guard reads mysql.UniqueFlag, which is never set, so every
	// UNIQUE option yields a constraint. Compare independently parsed ASTs so
	// neither side reuses names allocated by the other.
	repeatedSQL := "create table test.t_repeated (t_chk int unique unique, check (t_chk > 0), check (t_chk < 100))"
	repeatedTracker := schematracker.NewSchemaTracker(2)
	repeatedTracker.CreateTestDB(nil)
	execCreate(t, repeatedTracker, repeatedSQL)
	tblInfo = mustTableByName(t, repeatedTracker, "test", "t_repeated")

	upstreamParser := parser.New()
	upstreamStmt, err := upstreamParser.ParseOneStmt(repeatedSQL, "", "")
	require.NoError(t, err)
	upstreamInfo, err := ddl.BuildTableInfoWithStmt(
		ddl.NewMetaBuildContextWithSctx(mock.NewContext()),
		upstreamStmt.(*ast.CreateTableStmt), "utf8mb4", "utf8mb4_bin", nil)
	require.NoError(t, err)

	names := func(info *model.TableInfo) ([]string, []string) {
		indices := make([]string, 0, len(info.Indices))
		for _, idx := range info.Indices {
			indices = append(indices, idx.Name.L)
		}
		constraints := make([]string, 0, len(info.Constraints))
		for _, constr := range info.Constraints {
			constraints = append(constraints, constr.Name.L)
		}
		return indices, constraints
	}
	repeatedIndices, repeatedConstraints := names(tblInfo)
	upstreamIndices, upstreamConstraints := names(upstreamInfo)
	require.Equal(t, upstreamIndices, repeatedIndices)
	require.Equal(t, upstreamConstraints, repeatedConstraints)

	// Name allocation must not leak into the caller's AST.
	p := parser.New()
	stmt, err := p.ParseOneStmt("create table test.t_ast (b varchar(32) unique, fulltext (b))", "", "")
	require.NoError(t, err)
	createStmt := stmt.(*ast.CreateTableStmt)
	require.NoError(t, tracker.CreateTable(mock.NewContext(), createStmt))
	for _, constr := range createStmt.Constraints {
		require.Empty(t, constr.Name)
	}

	// Tables loaded from an InfoSchema (e.g. when DM resumes tracking after a
	// restart) go through the same filter. Otherwise the tracker would keep
	// non-btree indexes that were dropped when the same table was created from
	// DDL text, and comparisons against the real table would diverge.
	is := infoschema.MockInfoSchema([]*model.TableInfo{
		{
			ID:      100,
			Name:    ast.NewCIStr("t_from_is"),
			Columns: []*model.ColumnInfo{{Name: ast.NewCIStr("a"), ID: 1, State: model.StatePublic}},
			Indices: []*model.IndexInfo{
				{Name: ast.NewCIStr("idx_btree"), Tp: ast.IndexTypeBtree, State: model.StatePublic},
				{Name: ast.NewCIStr("idx_ft"), Tp: ast.IndexTypeFulltext, State: model.StatePublic, FullTextInfo: &model.FullTextIndexInfo{}},
			},
		},
	})
	restored := schematracker.NewSchemaTracker(2)
	require.NoError(t, restored.InitFromIS(is))
	tblInfo = mustTableByName(t, restored, "test", "t_from_is")
	require.Len(t, tblInfo.Indices, 1)
	require.Equal(t, "idx_btree", tblInfo.Indices[0].Name.L)
}

func TestIssue5092(t *testing.T) {
	// copy TestIssue5092 in db_integration_test.go
	sql := "create table test.t (a int)"

	tracker := schematracker.NewSchemaTracker(2)
	tracker.CreateTestDB(nil)
	execCreate(t, tracker, sql)

	sql = "alter table test.t add column (b int, c int)"
	execAlter(t, tracker, sql)
	sql = "alter table test.t add column if not exists (b int, c int)"
	execAlter(t, tracker, sql)
	sql = "alter table test.t add column b1 int after b, add column c1 int after c"
	execAlter(t, tracker, sql)
	sql = "alter table test.t add column d int after b, add column e int first, add column f int after c1, add column g int, add column h int first"
	execAlter(t, tracker, sql)
	sql = "alter table test.t add column if not exists (d int, e int), add column ff text"
	execAlter(t, tracker, sql)
	sql = "alter table test.t add column b2 int after b1, add column c2 int first"
	execAlter(t, tracker, sql)

	tblInfo := mustTableByName(t, tracker, "test", "t")

	expected := "CREATE TABLE `t` (\n" +
		"  `c2` int(11) DEFAULT NULL,\n" +
		"  `h` int(11) DEFAULT NULL,\n" +
		"  `e` int(11) DEFAULT NULL,\n" +
		"  `a` int(11) DEFAULT NULL,\n" +
		"  `b` int(11) DEFAULT NULL,\n" +
		"  `d` int(11) DEFAULT NULL,\n" +
		"  `b1` int(11) DEFAULT NULL,\n" +
		"  `b2` int(11) DEFAULT NULL,\n" +
		"  `c` int(11) DEFAULT NULL,\n" +
		"  `c1` int(11) DEFAULT NULL,\n" +
		"  `f` int(11) DEFAULT NULL,\n" +
		"  `g` int(11) DEFAULT NULL,\n" +
		"  `ff` text DEFAULT NULL\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
	checkShowCreateTable(t, tblInfo, expected)
}

func TestBitDefaultValues(t *testing.T) {
	// copy TestBitDefaultValues in db_integration_test.go
	sql := `create table test.testalltypes2 (
    field_1 bit null default null,
    field_2 tinyint null default null,
    field_3 tinyint unsigned null default null,
    field_4 bigint null default null,
    field_5 bigint unsigned null default null,
    field_6 mediumblob null default null,
    field_7 longblob null default null,
    field_8 blob null default null,
    field_9 tinyblob null default null,
    field_10 varbinary(255) null default null,
    field_11 binary(255) null default null,
    field_12 mediumtext null default null,
    field_13 longtext null default null,
    field_14 text null default null,
    field_15 tinytext null default null,
    field_16 char(255) null default null,
    field_17 numeric null default null,
    field_18 decimal null default null,
    field_19 integer null default null,
    field_20 integer unsigned null default null,
    field_21 int null default null,
    field_22 int unsigned null default null,
    field_23 mediumint null default null,
    field_24 mediumint unsigned null default null,
    field_25 smallint null default null,
    field_26 smallint unsigned null default null,
    field_27 float null default null,
    field_28 double null default null,
    field_29 double precision null default null,
    field_30 real null default null,
    field_31 varchar(255) null default null,
    field_32 date null default null,
    field_33 time null default null,
    field_34 datetime null default null,
    field_35 timestamp null default null
	);`

	tracker := schematracker.NewSchemaTracker(2)
	tracker.CreateTestDB(nil)
	execCreate(t, tracker, sql)
}

func TestAddExpressionIndex(t *testing.T) {
	sql := "create table test.t (a int, b real);"

	tracker := schematracker.NewSchemaTracker(2)
	tracker.CreateTestDB(nil)
	execCreate(t, tracker, sql)

	sql = "alter table test.t add index idx((a+b))"
	execAlter(t, tracker, sql)
	sql = "alter table test.t add index idx_multi((a+b),(a+1), b);"
	execAlter(t, tracker, sql)

	tblInfo := mustTableByName(t, tracker, "test", "t")

	expected := "CREATE TABLE `t` (\n" +
		"  `a` int(11) DEFAULT NULL,\n" +
		"  `b` double DEFAULT NULL,\n" +
		"  KEY `idx` ((`a` + `b`)),\n" +
		"  KEY `idx_multi` ((`a` + `b`),(`a` + 1),`b`)\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
	checkShowCreateTable(t, tblInfo, expected)

	sql = "alter table test.t drop index idx;"
	execAlter(t, tracker, sql)
	sql = "alter table test.t drop index idx_multi;"
	execAlter(t, tracker, sql)

	tblInfo = mustTableByName(t, tracker, "test", "t")

	expected = "CREATE TABLE `t` (\n" +
		"  `a` int(11) DEFAULT NULL,\n" +
		"  `b` double DEFAULT NULL\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
	checkShowCreateTable(t, tblInfo, expected)

	sql = "create table test.t2 (a varchar(10), b varchar(10));"
	execCreate(t, tracker, sql)
	sql = "alter table test.t2 add unique index ei_ab ((concat(a, b)));"
	execAlter(t, tracker, sql)

	tblInfo = mustTableByName(t, tracker, "test", "t2")

	expected = "CREATE TABLE `t2` (\n" +
		"  `a` varchar(10) DEFAULT NULL,\n" +
		"  `b` varchar(10) DEFAULT NULL,\n" +
		"  UNIQUE KEY `ei_ab` ((concat(`a`, `b`)))\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
	checkShowCreateTable(t, tblInfo, expected)

	sql = "alter table test.t2 alter index ei_ab invisible;"
	execAlter(t, tracker, sql)

	tblInfo = mustTableByName(t, tracker, "test", "t2")

	expected = "CREATE TABLE `t2` (\n" +
		"  `a` varchar(10) DEFAULT NULL,\n" +
		"  `b` varchar(10) DEFAULT NULL,\n" +
		"  UNIQUE KEY `ei_ab` ((concat(`a`, `b`))) /*!80000 INVISIBLE */\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
	checkShowCreateTable(t, tblInfo, expected)

	sql = "create table test.t3(a int, key((a+1)), key((a+2)), key idx((a+3)), key((a+4)), UNIQUE KEY ((a * 2)));"
	execCreate(t, tracker, sql)

	tblInfo = mustTableByName(t, tracker, "test", "t3")

	expected = "CREATE TABLE `t3` (\n" +
		"  `a` int(11) DEFAULT NULL,\n" +
		"  KEY `expression_index` ((`a` + 1)),\n" +
		"  KEY `expression_index_2` ((`a` + 2)),\n" +
		"  KEY `idx` ((`a` + 3)),\n" +
		"  KEY `expression_index_3` ((`a` + 4)),\n" +
		"  UNIQUE KEY `expression_index_4` ((`a` * 2))\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
	checkShowCreateTable(t, tblInfo, expected)

	sql = `create table test.t4(
	a int,
	b varchar(100),
	c int)
	PARTITION BY RANGE ( a ) (
		PARTITION p0 VALUES LESS THAN (6),
		PARTITION p1 VALUES LESS THAN (11),
		PARTITION p2 VALUES LESS THAN (16),
		PARTITION p3 VALUES LESS THAN (21)
	);`
	execCreate(t, tracker, sql)

	sql = "alter table test.t4 add index idx((a+c));"
	execAlter(t, tracker, sql)

	tblInfo = mustTableByName(t, tracker, "test", "t4")

	expected = "CREATE TABLE `t4` (\n" +
		"  `a` int(11) DEFAULT NULL,\n" +
		"  `b` varchar(100) DEFAULT NULL,\n" +
		"  `c` int(11) DEFAULT NULL,\n" +
		"  KEY `idx` ((`a` + `c`))\n" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin\n" +
		"PARTITION BY RANGE (`a`)\n" +
		"(PARTITION `p0` VALUES LESS THAN (6),\n" +
		" PARTITION `p1` VALUES LESS THAN (11),\n" +
		" PARTITION `p2` VALUES LESS THAN (16),\n" +
		" PARTITION `p3` VALUES LESS THAN (21))"
	checkShowCreateTable(t, tblInfo, expected)
}

func TestAtomicMultiSchemaChange(t *testing.T) {
	sql := "create table test.t (a int);"

	tracker := schematracker.NewSchemaTracker(2)
	tracker.CreateTestDB(nil)
	execCreate(t, tracker, sql)

	sql = "alter table test.t add b int, add c int;"
	execAlter(t, tracker, sql)

	tblInfo := mustTableByName(t, tracker, "test", "t")
	require.Len(t, tblInfo.Columns, 3)

	sql = "alter table test.t add d int, add a int;"

	ctx := context.Background()
	sctx := mock.NewContext()
	p := parser.New()
	stmt, err := p.ParseOneStmt(sql, "", "")
	require.NoError(t, err)
	err = tracker.AlterTable(ctx, sctx, stmt.(*ast.AlterTableStmt))
	require.True(t, infoschema.ErrColumnExists.Equal(err))

	tblInfo = mustTableByName(t, tracker, "test", "t")
	require.Len(t, tblInfo.Columns, 3)
}

func TestImmutableTableInfo(t *testing.T) {
	sql := "create table test.t (a varchar(20)) charset latin1;"

	tracker := schematracker.NewSchemaTracker(2)
	tracker.CreateTestDB(nil)
	execCreate(t, tracker, sql)

	tblInfo := mustTableByName(t, tracker, "test", "t")
	require.Equal(t, "", tblInfo.Comment)

	sql = "alter table test.t comment = '123';"
	execAlter(t, tracker, sql)
	require.Equal(t, "", tblInfo.Comment)

	tblInfo = mustTableByName(t, tracker, "test", "t")
	require.Equal(t, "123", tblInfo.Comment)

	require.Equal(t, "latin1", tblInfo.Charset)
	require.Equal(t, "latin1_bin", tblInfo.Collate)
	require.Equal(t, "latin1", tblInfo.Columns[0].GetCharset())
	require.Equal(t, "latin1_bin", tblInfo.Columns[0].GetCollate())

	sql = "alter table test.t convert to character set utf8mb4 collate utf8mb4_general_ci;"
	execAlter(t, tracker, sql)
	require.Equal(t, "latin1", tblInfo.Charset)
	require.Equal(t, "latin1_bin", tblInfo.Collate)
	require.Equal(t, "latin1", tblInfo.Columns[0].GetCharset())
	require.Equal(t, "latin1_bin", tblInfo.Columns[0].GetCollate())
	tblInfo = mustTableByName(t, tracker, "test", "t")
	require.Equal(t, "utf8mb4", tblInfo.Charset)
	require.Equal(t, "utf8mb4_general_ci", tblInfo.Collate)
	require.Equal(t, "utf8mb4", tblInfo.Columns[0].GetCharset())
	require.Equal(t, "utf8mb4_general_ci", tblInfo.Columns[0].GetCollate())

	t.Run("affinity", func(t *testing.T) {
		execCreate(t, tracker, "CREATE TABLE test.affinity_test (id BIGINT PRIMARY KEY)")
		original := mustTableByName(t, tracker, "test", "affinity_test")
		require.Nil(t, original.Affinity)

		execAlter(t, tracker, "ALTER TABLE test.affinity_test AFFINITY = 'TABLE'")
		assigned := mustTableByName(t, tracker, "test", "affinity_test")
		want := &model.TableAffinityInfo{Level: ast.TableAffinityLevelTable}
		require.Equal(t, want, assigned.Affinity)
		require.Nil(t, original.Affinity)

		beforeRejected := assigned.Clone()
		stmt, err := parser.New().ParseOneStmt(
			"ALTER TABLE test.affinity_test ADD COLUMN discarded INT, AFFINITY = 'none', AFFINITY = 'TaBlE-ish'", "", "",
		)
		require.NoError(t, err)
		err = tracker.AlterTable(context.Background(), mock.NewContext(), stmt.(*ast.AlterTableStmt))
		require.ErrorIs(t, err, dbterror.ErrInvalidTableAffinity)
		require.Equal(t, beforeRejected, mustTableByName(t, tracker, "test", "affinity_test"))
		require.Equal(t, beforeRejected, assigned)
		require.ErrorContains(t, err, "Invalid AFFINITY 'TaBlE-ish'")

		execAlter(t, tracker, "ALTER TABLE test.affinity_test AFFINITY = 'none'")
		cleared := mustTableByName(t, tracker, "test", "affinity_test")
		require.Nil(t, cleared.Affinity)
		require.Equal(t, want, assigned.Affinity)
		require.Nil(t, original.Affinity)
	})
}

var _ sqlexec.RestrictedSQLExecutor = (*mockRestrictedSQLExecutor)(nil)

type mockRestrictedSQLExecutor struct {
	sessionctx.Context
}

func (m mockRestrictedSQLExecutor) ParseWithParams(ctx context.Context, sql string, args ...any) (ast.StmtNode, error) {
	return nil, nil
}

func (m mockRestrictedSQLExecutor) ExecRestrictedStmt(ctx context.Context, stmt ast.StmtNode, opts ...sqlexec.OptionFuncAlias) ([]chunk.Row, []*resolve.ResultField, error) {
	return nil, nil, nil
}

func (m mockRestrictedSQLExecutor) ExecRestrictedSQL(ctx context.Context, opts []sqlexec.OptionFuncAlias, sql string, args ...any) ([]chunk.Row, []*resolve.ResultField, error) {
	return nil, nil, nil
}

func (m mockRestrictedSQLExecutor) GetRestrictedSQLExecutor() sqlexec.RestrictedSQLExecutor {
	return m
}

func TestModifyFromNullToNotNull(t *testing.T) {
	sql := "create table test.t (a int, b int);"
	tracker := schematracker.NewSchemaTracker(2)
	tracker.CreateTestDB(nil)
	execCreate(t, tracker, sql)

	sql = "alter table test.t modify column a int not null;"
	ctx := context.Background()
	sctx := mock.NewContext()
	p := parser.New()
	stmt, err := p.ParseOneStmt(sql, "", "")
	require.NoError(t, err)
	// converting from NULL to NOT NULL needs to check data, so caller should provide a RestrictedSQLExecutor
	executorCtx := mockRestrictedSQLExecutor{sctx}
	err = tracker.AlterTable(ctx, executorCtx, stmt.(*ast.AlterTableStmt))
	require.NoError(t, err)

	tblInfo := mustTableByName(t, tracker, "test", "t")
	require.Len(t, tblInfo.Columns, 2)
}

func TestDropListPartition(t *testing.T) {
	sql := `
CREATE TABLE test.employees11 (
id INT NOT NULL,
hired DATE NOT NULL DEFAULT '1970-01-01',
store_id INT,
PRIMARY KEY (id,store_id)
)
PARTITION BY LIST (store_id) (
PARTITION pNorth VALUES IN (1, 2, 3, 4, 5),
PARTITION pEast VALUES IN (6, 7, 8, 9, 10),
PARTITION pWest VALUES IN (11, 12, 13, 14, 15),
PARTITION pCentral VALUES IN (16, 17, 18, 19, 20)
);`
	tracker := schematracker.NewSchemaTracker(2)
	tracker.CreateTestDB(nil)
	execCreate(t, tracker, sql)

	sql = "ALTER TABLE test.employees11 DROP PARTITION pEast;"
	execAlter(t, tracker, sql)
}

// TestAffinityPolicyKeepsTableInfo checks that AFFINITY_POLICY, which PD
// stores, does not change the table info that the tracker keeps.
func TestAffinityPolicyKeepsTableInfo(t *testing.T) {
	tracker := schematracker.NewSchemaTracker(2)
	tracker.CreateTestDB(nil)
	execCreate(t, tracker, "create table test.t (a int) affinity = 'partition' partition by hash(a) partitions 2")
	before := mustTableByName(t, tracker, "test", "t").Clone()

	execAlter(t, tracker, "alter table test.t affinity_policy = 'fixed'")
	require.Equal(t, before, mustTableByName(t, tracker, "test", "t").Clone())
	execAlter(t, tracker, "alter table test.t partition p0 affinity_policy = 'auto'")
	require.Equal(t, before, mustTableByName(t, tracker, "test", "t").Clone())
}

func TestCreateMaterializedViewLogScheduleExprTypeCheck(t *testing.T) {
	tracker := schematracker.NewSchemaTracker(2)
	tracker.CreateTestDB(nil)
	execCreate(t, tracker, "create table test.t (a int)")

	sctx := mock.NewContext()
	p := parser.New()
	parseStmt := func(sql string) *ast.CreateMaterializedViewLogStmt {
		stmt, err := p.ParseOneStmt(sql, "", "")
		require.NoError(t, err)
		return stmt.(*ast.CreateMaterializedViewLogStmt)
	}

	err := tracker.CreateMaterializedViewLog(sctx, parseStmt("create materialized view log on test.t (a) purge start with 1 next date_add(now(), interval 1 hour)"))
	require.ErrorContains(t, err, "PURGE START WITH expression must return DATE/DATETIME/TIMESTAMP")
	err = tracker.CreateMaterializedViewLog(sctx, parseStmt("create materialized view log on test.t (a) purge start with now() next 1"))
	require.ErrorContains(t, err, "PURGE NEXT expression must return DATE/DATETIME/TIMESTAMP")
	execCreate(t, tracker, "create table test.t_date (a int)")
	require.NoError(t, tracker.CreateMaterializedViewLog(sctx, parseStmt("create materialized view log on test.t_date (a) purge next cast('2030-01-02' as date)")))

	stmt := parseStmt("create materialized view log on test.t (a) purge start with now() next now()")
	stmt.Purge.Next = nil
	err = tracker.CreateMaterializedViewLog(sctx, stmt)
	require.Truef(t, dbterror.ErrGeneralUnsupportedDDL.Equal(err), "err %v", err)
	require.ErrorContains(t, err, "PURGE NEXT is required for CREATE MATERIALIZED VIEW LOG")
}

func TestCreateMaterializedViewLogRejectMaterializedObjects(t *testing.T) {
	tracker := schematracker.NewSchemaTracker(2)
	tracker.CreateTestDB(nil)
	execCreate(t, tracker, "create table test.t (a int)")
	execCreate(t, tracker, "create table test.mv (a int)")
	execCreate(t, tracker, "create table test.shadow (a int)")

	sctx := mock.NewContext()
	p := parser.New()
	parseStmt := func(sql string) *ast.CreateMaterializedViewLogStmt {
		stmt, err := p.ParseOneStmt(sql, "", "")
		require.NoError(t, err)
		return stmt.(*ast.CreateMaterializedViewLogStmt)
	}

	require.NoError(t, tracker.CreateMaterializedViewLog(sctx, parseStmt("create materialized view log on test.t (a)")))
	err := tracker.CreateMaterializedViewLog(sctx, parseStmt("create materialized view log on test.`$mlog$t` (a)"))
	require.Equal(t, dbterror.ErrWrongObject.GenWithStackByArgs("test", "$mlog$t", "BASE TABLE").Error(), err.Error())

	mvInfo := mustTableByName(t, tracker, "test", "mv")
	mvInfo.MaterializedView = &model.MaterializedViewInfo{}
	require.NoError(t, tracker.PutTable(ast.NewCIStr("test"), mvInfo))
	err = tracker.CreateMaterializedViewLog(sctx, parseStmt("create materialized view log on test.mv (a)"))
	require.Equal(t, dbterror.ErrWrongObject.GenWithStackByArgs("test", "mv", "BASE TABLE").Error(), err.Error())

	shadowInfo := mustTableByName(t, tracker, "test", "shadow").Clone()
	shadowInfo.MaterializedViewShadow = &model.MaterializedViewShadowInfo{SourceMViewID: 1}
	require.NoError(t, tracker.PutTable(ast.NewCIStr("test"), shadowInfo))
	err = tracker.CreateMaterializedViewLog(sctx, parseStmt("create materialized view log on test.shadow (a)"))
	require.Equal(t, dbterror.ErrWrongObject.GenWithStackByArgs("test", "shadow", "BASE TABLE").Error(), err.Error())
}

func TestCreateMaterializedViewLogTruncatesLongPhysicalName(t *testing.T) {
	tracker := schematracker.NewSchemaTracker(2)
	tracker.CreateTestDB(nil)
	baseName := strings.Repeat("t", mysql.MaxTableNameLength)
	execCreate(t, tracker, fmt.Sprintf("create table test.`%s` (a int)", baseName))

	sctx := mock.NewContext()
	p := parser.New()
	stmt, err := p.ParseOneStmt(fmt.Sprintf("create materialized view log on test.`%s` (a)", baseName), "", "")
	require.NoError(t, err)
	require.NoError(t, tracker.CreateMaterializedViewLog(sctx, stmt.(*ast.CreateMaterializedViewLogStmt)))

	mlogName := model.MaterializedViewLogTableName(ast.NewCIStr(baseName))
	require.Equal(t, mysql.MaxTableNameLength, len([]rune(mlogName.O)))
	mlogInfo := mustTableByName(t, tracker, "test", mlogName.O)
	require.NotNil(t, mlogInfo.MaterializedViewLog)
}

func TestDropMaterializedViewLog(t *testing.T) {
	tracker := schematracker.NewSchemaTracker(2)
	tracker.CreateTestDB(nil)
	execCreate(t, tracker, "create table test.t (a int)")
	execCreate(t, tracker, "create table test.shadow (a int)")

	sctx := mock.NewContext()
	p := parser.New()
	createStmt, err := p.ParseOneStmt("create materialized view log on test.t (a)", "", "")
	require.NoError(t, err)
	require.NoError(t, tracker.CreateMaterializedViewLog(sctx, createStmt.(*ast.CreateMaterializedViewLogStmt)))

	dropStmt, err := p.ParseOneStmt("drop materialized view log on test.t", "", "")
	require.NoError(t, err)
	require.NoError(t, tracker.DropMaterializedViewLog(sctx, dropStmt.(*ast.DropMaterializedViewLogStmt)))

	_, err = tracker.TableByName(context.Background(), ast.NewCIStr("test"), model.MaterializedViewLogTableName(ast.NewCIStr("t")))
	require.ErrorIs(t, err, infoschema.ErrTableNotExists)
	baseTable := mustTableByName(t, tracker, "test", "t")
	require.Nil(t, baseTable.MaterializedViewBase)

	shadowInfo := mustTableByName(t, tracker, "test", "shadow").Clone()
	shadowInfo.MaterializedViewShadow = &model.MaterializedViewShadowInfo{SourceMViewID: 1}
	require.NoError(t, tracker.PutTable(ast.NewCIStr("test"), shadowInfo))
	dropShadowStmt, err := p.ParseOneStmt("drop materialized view log on test.shadow", "", "")
	require.NoError(t, err)
	err = tracker.DropMaterializedViewLog(sctx, dropShadowStmt.(*ast.DropMaterializedViewLogStmt))
	require.Equal(t, dbterror.ErrWrongObject.GenWithStackByArgs("test", "shadow", "BASE TABLE").Error(), err.Error())
}

func TestDropMaterializedViewLogWithDependentMaterializedView(t *testing.T) {
	tracker := schematracker.NewSchemaTracker(2)
	tracker.CreateTestDB(nil)
	execCreate(t, tracker, "create table test.t (a int)")

	sctx := mock.NewContext()
	p := parser.New()
	createStmt, err := p.ParseOneStmt("create materialized view log on test.t (a)", "", "")
	require.NoError(t, err)
	require.NoError(t, tracker.CreateMaterializedViewLog(sctx, createStmt.(*ast.CreateMaterializedViewLogStmt)))

	mlogName := model.MaterializedViewLogTableName(ast.NewCIStr("t"))
	mlogTable := mustTableByName(t, tracker, "test", mlogName.O).Clone()
	mlogTable.MaterializedViewLog.DependentMViewIDs = []int64{123}
	require.NoError(t, tracker.PutTable(ast.NewCIStr("test"), mlogTable))

	dropStmt, err := p.ParseOneStmt("drop materialized view log on test.t", "", "")
	require.NoError(t, err)
	err = tracker.DropMaterializedViewLog(sctx, dropStmt.(*ast.DropMaterializedViewLogStmt))
	require.ErrorContains(t, err, "dependent materialized views exist")
	require.NotNil(t, mustTableByName(t, tracker, "test", mlogName.O).MaterializedViewLog)
}

func TestCreateMaterializedViewLogIfNotExists(t *testing.T) {
	tracker := schematracker.NewSchemaTracker(2)
	tracker.CreateTestDB(nil)
	execCreate(t, tracker, "create table test.t (a int, b int)")

	sctx := mock.NewContext()
	p := parser.New()
	parseStmt := func(sql string) *ast.CreateMaterializedViewLogStmt {
		stmt, err := p.ParseOneStmt(sql, "", "")
		require.NoError(t, err)
		return stmt.(*ast.CreateMaterializedViewLogStmt)
	}

	err := tracker.CreateMaterializedViewLog(sctx, parseStmt("create materialized view log if not exists on test.t (a)"))
	require.NoError(t, err)
	baseInfo := mustTableByName(t, tracker, "test", "t").Clone()
	mlogInfo := mustTableByName(t, tracker, "test", "$mlog$t").Clone()

	err = tracker.CreateMaterializedViewLog(sctx, parseStmt("create materialized view log on test.t (b)"))
	require.Truef(t, infoschema.ErrTableExists.Equal(err), "err %v", err)
	err = tracker.CreateMaterializedViewLog(sctx, parseStmt("create materialized view log if not exists on test.t (b)"))
	require.NoError(t, err)
	require.Equal(t, baseInfo, mustTableByName(t, tracker, "test", "t").Clone())
	require.Equal(t, mlogInfo, mustTableByName(t, tracker, "test", "$mlog$t").Clone())

	err = tracker.CreateMaterializedViewLog(sctx, parseStmt("create materialized view log if not exists on test.missing (a)"))
	require.Truef(t, infoschema.ErrTableNotExists.Equal(err), "err %v", err)
}

type materializedViewLogExecutor struct {
	ddl.Executor
	afterCreate func(*ast.CreateMaterializedViewLogStmt)
}

func (e *materializedViewLogExecutor) CreateMaterializedViewLog(ctx sessionctx.Context, stmt *ast.CreateMaterializedViewLogStmt) error {
	err := e.Executor.CreateMaterializedViewLog(ctx, stmt)
	if err == nil {
		e.afterCreate(stmt)
	}
	return err
}

func TestCreateMaterializedViewLogIfNotExistsConcurrentWithDDLChecker(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	realDDL, realExecutor := dom.DDL(), dom.DDLExecutor()
	created, release := make(chan struct{}), make(chan struct{})
	executor := &materializedViewLogExecutor{
		Executor: realExecutor,
		afterCreate: func(stmt *ast.CreateMaterializedViewLogStmt) {
			if stmt.Cols[0].L == "a" {
				close(created)
				<-release
			}
		},
	}
	checker := schematracker.NewChecker(realDDL, executor, dom.InfoCache())
	checker.CreateTestDB(nil)
	dom.SetDDL(realDDL, checker)
	t.Cleanup(func() { dom.SetDDL(realDDL, realExecutor) })

	first, second := testkit.NewTestKit(t, store), testkit.NewTestKit(t, store)
	first.MustExec("set tidb_mview_enable=on")
	first.MustExec("use test")
	second.MustExec("set tidb_mview_enable=on")
	second.MustExec("use test")
	first.MustExec("create table t (a int, b int)")

	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	var wg sync.WaitGroup
	defer func() { unblock(); wg.Wait() }()
	var firstErr, secondErr error
	wg.Add(1)
	go func() {
		defer wg.Done()
		firstErr = first.ExecToErr("create materialized view log if not exists on t (a)")
	}()
	select {
	case <-created:
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for the first real DDL to finish")
	}

	secondDone := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(secondDone)
		secondErr = second.ExecToErr("create materialized view log if not exists on t (b)")
	}()
	// Without serialization, the second call can populate the tracker with column b
	// while the real log contains column a. A serialized call waits for the first
	// call to finish updating and checking the tracker.
	select {
	case <-secondDone:
	case <-time.After(time.Second):
	}
	unblock()
	wg.Wait()
	require.NoError(t, firstErr)
	require.NoError(t, secondErr)
	first.MustQuery("show warnings").Check(testkit.Rows())
	second.MustQuery("show warnings").Check(testkit.Rows("Note 1050 Table 'test.$mlog$t' already exists"))
	first.MustQuery("select column_name from information_schema.columns where table_schema = 'test' and table_name = '$mlog$t' order by ordinal_position").Check(testkit.Rows("a", model.MaterializedViewLogDMLTypeColumnName, model.MaterializedViewLogOldNewColumnName))
}

// pauseDDLExecutor pauses the first DDL that succeeds after it's armed. The pause is
// after the real DDL and before the checker replays the statement on the tracker.
type pauseDDLExecutor struct {
	ddl.Executor
	armed           atomic.Bool
	paused, release chan struct{}
}

func (e *pauseDDLExecutor) pause(err error) error {
	if err == nil && e.armed.CompareAndSwap(true, false) {
		close(e.paused)
		<-e.release
	}
	return err
}

func (e *pauseDDLExecutor) CreateView(ctx sessionctx.Context, stmt *ast.CreateViewStmt) error {
	return e.pause(e.Executor.CreateView(ctx, stmt))
}

func (e *pauseDDLExecutor) CreateTable(ctx sessionctx.Context, stmt *ast.CreateTableStmt) error {
	return e.pause(e.Executor.CreateTable(ctx, stmt))
}

func (e *pauseDDLExecutor) AlterTable(ctx context.Context, sctx sessionctx.Context, stmt *ast.AlterTableStmt) error {
	return e.pause(e.Executor.AlterTable(ctx, sctx, stmt))
}

func (e *pauseDDLExecutor) CreateIndex(ctx sessionctx.Context, stmt *ast.CreateIndexStmt) error {
	return e.pause(e.Executor.CreateIndex(ctx, stmt))
}

func (e *pauseDDLExecutor) DropIndex(ctx sessionctx.Context, stmt *ast.DropIndexStmt) error {
	return e.pause(e.Executor.DropIndex(ctx, stmt))
}

const ignoredCreateView = "create view if not exists v (b) as select 2"

// TestCreateViewIfNotExistsConcurrentWithDDLChecker ignores a CREATE VIEW while another
// DDL on the same name is in the real schema but not in the tracker yet.
func TestCreateViewIfNotExistsConcurrentWithDDLChecker(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup string
		ddl   string
	}{
		{"create view", "", "create view if not exists v (a) as select 1"},
		{"create table", "", "create table v (a int)"},
		{"alter table", "create table v (a int)", "alter table v comment = 'c'"},
		{"create index", "create table v (a int)", "create index i on v (a)"},
		{"drop index", "create table v (a int, index i (a))", "drop index i on v"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			paused, concurrent := runConcurrentDDLWithChecker(t, tc.setup, tc.ddl, ignoredCreateView)
			paused.MustQuery("show warnings").Check(testkit.Rows())
			concurrent.MustQuery("show warnings").Check(testkit.Rows("Note 1050 Table 'd.v' already exists"))
			paused.MustQuery("select column_name from information_schema.columns where table_schema = 'd' and table_name = 'v'").Check(testkit.Rows("a"))
		})
	}
}

// TestCreateViewIfNotExistsConcurrentWithNameRemovalAndDDLChecker removes the name after
// the real DDL has ignored a CREATE VIEW and before the checker handles the statement.
func TestCreateViewIfNotExistsConcurrentWithNameRemovalAndDDLChecker(t *testing.T) {
	const (
		createView  = "create view v (a) as select 1"
		createTable = "create table v (a int)"
	)
	for _, tc := range []struct {
		name   string
		setup  string
		remove string
	}{
		{"drop view", createView, "drop view v"},
		{"rename view", createView, "rename table v to v2"},
		{"drop database", createView, "drop database d"},
		{"drop table", createTable, "drop table v"},
		{"alter table rename", createTable, "alter table v rename to v2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			paused, _ := runConcurrentDDLWithChecker(t, tc.setup, ignoredCreateView, tc.remove)
			paused.MustQuery("select table_name from information_schema.tables where table_schema = 'd' and table_name = 'v'").Check(testkit.Rows())
		})
	}
}

// runConcurrentDDLWithChecker runs concurrentDDL while pausedDDL waits between the real
// DDL and the tracker. It returns the sessions that ran them, in database d.
func runConcurrentDDLWithChecker(t *testing.T, setup, pausedDDL, concurrentDDL string) (paused, concurrent *testkit.TestKit) {
	executor := &pauseDDLExecutor{paused: make(chan struct{}), release: make(chan struct{})}
	// Install the checker before bootstrap, because background loops read the domain's DDL.
	newInjector := mockstore.DDLCheckerInjector
	mockstore.DDLCheckerInjector = func(store kv.Storage) kv.Storage {
		injector := newInjector(store).(schematracker.StorageDDLInjector)
		injector.Injector = func(realDDL ddl.DDL, realExecutor ddl.Executor, infoCache *infoschema.InfoCache) *schematracker.Checker {
			executor.Executor = realExecutor
			return schematracker.NewChecker(realDDL, executor, infoCache)
		}
		return injector
	}
	defer func() { mockstore.DDLCheckerInjector = newInjector }()
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())

	paused, concurrent = testkit.NewTestKit(t, store), testkit.NewTestKit(t, store)
	paused.MustExec("create database d")
	paused.MustExec("use d")
	concurrent.MustExec("use d")
	if setup != "" {
		paused.MustExec(setup)
	}
	executor.armed.Store(true)

	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(executor.release) }) }
	var wg sync.WaitGroup
	defer func() { unblock(); wg.Wait() }()
	var pausedErr, concurrentErr error
	wg.Add(1)
	go func() {
		defer wg.Done()
		pausedErr = paused.ExecToErr(pausedDDL)
	}()
	select {
	case <-executor.paused:
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for the real DDL to finish")
	}

	concurrentDone := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(concurrentDone)
		concurrentErr = concurrent.ExecToErr(concurrentDDL)
	}()
	select {
	case <-concurrentDone:
	case <-time.After(10 * time.Second):
		t.Error("the concurrent DDL is blocked by the paused one")
	}
	unblock()
	wg.Wait()
	require.NoError(t, pausedErr)
	require.NoError(t, concurrentErr)
	return paused, concurrent
}
