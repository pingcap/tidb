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

package ddl

import (
	"testing"

	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/stretchr/testify/require"
)

func TestMultiSchemaPlannerGraph(t *testing.T) {
	orig := &model.TableInfo{ID: 1, Name: ast.NewCIStr("t"), Columns: []*model.ColumnInfo{{ID: 1, Name: ast.NewCIStr("b"), State: model.StatePublic}}}
	t.Run("preserve parsed default expression", func(t *testing.T) {
		meta := orig.Clone()
		tbl, ok := infoschema.MockInfoSchema([]*model.TableInfo{meta}).TableByID(t.Context(), meta.ID)
		require.True(t, ok)
		expr := ast.NewValueExpr(1, "", "")
		tbl.Cols()[0].DefaultExpr = expr
		projected := newMultiSchemaBuildCtx(newMultiSchemaPlanner(meta)).columnTable(tbl)
		require.Same(t, expr, projected.Cols()[0].DefaultExpr)
		require.NotSame(t, tbl.Cols()[0], projected.Cols()[0])
	})
	t.Run("primary key added after planning", func(t *testing.T) {
		bctx := newMultiSchemaBuildCtx(newMultiSchemaPlanner(orig))
		refreshed := orig.Clone()
		pk := &model.IndexInfo{ID: 1, Name: ast.NewCIStr("PRIMARY"), Primary: true, State: model.StatePublic,
			Columns: []*model.IndexColumn{{Name: refreshed.Columns[0].Name, Offset: 0}}}
		refreshed.Indices = []*model.IndexInfo{pk}
		AddIndexColumnFlag(refreshed, pk)
		tbl, ok := infoschema.MockInfoSchema([]*model.TableInfo{refreshed}).TableByID(t.Context(), refreshed.ID)
		require.True(t, ok)
		require.Equal(t, refreshed.Columns[0].GetFlag(), bctx.columnTable(tbl).Cols()[0].GetFlag())
	})
	bind := func(sql string) *multiSchemaPlanner {
		t.Helper()
		stmt, err := parser.New().ParseOneStmt("alter table t "+sql, "", "")
		require.NoError(t, err)
		p := newMultiSchemaPlanner(orig)
		require.NoError(t, p.bindSpecs(stmt.(*ast.AlterTableStmt).Specs))
		return p
	}
	for _, sql := range []string{
		"add c int not null, add primary key(b,c) nonclustered",
		"add c int, add unique index u(c) global",
		"add c int, add index imix((b+1),c)",
	} {
		p := bind(sql)
		require.NoError(t, p.buildGraph(), sql)
		require.Equal(t, []mscEdge{{0, 1, mscEdgeCreateBeforeUse}}, p.edges, sql)
		require.NoError(t, p.checkCapabilities(), sql)
	}
	for _, sql := range []string{
		"rename column b to x, add index ix(x) global",
		"rename column b to x, add unique index ux(x) global",
		"rename column b to x, add primary key(x) nonclustered global",
	} {
		p := bind(sql)
		require.NoError(t, p.buildGraph(), sql)
		require.Equal(t, []mscEdge{{1, 0, mscEdgeUseBeforeRename}}, p.edges, sql)
		require.NoError(t, p.checkCapabilities(), sql)
	}
	for _, sql := range []string{
		"add c int not null, add primary key(c) clustered",
		"rename column b to x, add primary key(x) clustered",
		"rename column b to x, add g int as (x+1), add index ig(g)",
		"add c int, add index imix((c+1),c)",
	} {
		p := bind(sql)
		require.NoError(t, p.buildGraph(), sql)
		require.True(t, dbterror.ErrRunMultiSchemaChanges.Equal(p.checkCapabilities()), sql)
	}
	for _, tc := range []struct{ sql, action string }{
		{"rename column b to x, add index imix((x+1),x)", "dependent expression index"},
		{"rename column b to x, add c int, add index imix((x+1),c)", "dependent expression index"},
		{"add g int as (b+1) virtual, add index ig(g)", "dependent generated column"},
		{"add c int remove partitioning", "alter table remove partitioning"},
		{"add c int, set tiflash replica 1", "set tiflash replica"},
		{"add c int, ttl = b + interval 1 day", "alter table ttl"},
		{"add c int, placement policy pp", "alter table placement"},
		{"add c int, add columnar index idx(b) using inverted", "add columnar index"},
		{"add c int partition p0 placement policy pp", "alter table partition placement"},
		{"add c int, auto_random_base = 100", "rebase auto_random ID"},
		{"add c int, shard_row_id_bits = 1", "shard row ID"},
		{"add c int, add partition partitions 2", "add partition"},
		{"add c int, coalesce partition 1", "alter table reorganize partition"},
	} {
		p := bind(tc.sql)
		require.NoError(t, p.buildGraph(), tc.sql)
		require.EqualError(t, p.checkCapabilities(), "[ddl:8200]Unsupported multi schema change for "+tc.action, tc.sql)
	}
	charsets := bind("rename column b to x, convert to character set utf8mb4, default character set latin1")
	require.NoError(t, charsets.buildGraph())
	require.Empty(t, charsets.edges)
	order, err := charsets.topoSort()
	require.NoError(t, err)
	require.Equal(t, []int{0, 1, 2}, []int{order[0].id, order[1].id, order[2].id})

	convert := bind("convert to character set utf8mb4, default character set latin1, add c varchar(10)")
	require.NoError(t, convert.buildGraph())
	require.ElementsMatch(t, []mscEdge{{2, 0, mscEdgeOrder}, {0, 1, mscEdgeOrder}}, convert.edges)

	hash := bind("add c int, add partition partitions 2")
	hash.origTable = &model.TableInfo{Partition: &model.PartitionInfo{Enable: true, Type: ast.PartitionTypeHash}}
	require.EqualError(t, hash.checkCapabilities(), "[ddl:8200]Unsupported multi schema change for alter table reorganize partition")
	p := bind("rename column b to x, add index ix(x,f), add column f int after x")
	require.NoError(t, p.buildGraph())
	require.NoError(t, p.checkCapabilities())
	require.ElementsMatch(t, []mscEdge{{1, 0, mscEdgeUseBeforeRename}, {2, 1, mscEdgeCreateBeforeUse}, {2, 0, mscEdgeUseBeforeRename}}, p.edges)
	order, err = p.topoSort()
	require.NoError(t, err)
	require.Equal(t, []int{2, 1, 0}, []int{order[0].id, order[1].id, order[2].id})
	require.Equal(t, "b", orig.Columns[0].Name.L)
	require.Equal(t, "x", p.projectedTable.Columns[0].Name.L)
	p.edges = append(p.edges, mscEdge{0, 2, mscEdgeCreateBeforeUse})
	_, err = p.topoSort()
	require.Error(t, err)
	require.True(t, dbterror.ErrOperateSameColumn.Equal(bind("drop column b, rename column b to x").buildGraph()))

	for _, clause := range []string{"drop column b", "modify column b int", "change column b x int", "rename column b to x", "alter column b drop default"} {
		require.True(t, dbterror.ErrOperateSameColumn.Equal(bind("alter column b set default 1, "+clause).buildGraph()), clause)
	}
	for _, sql := range []string{
		"alter column b set default null, add primary key(b) nonclustered",
		"add primary key(b) nonclustered, alter column b set default null",
	} {
		require.True(t, dbterror.ErrOperateSameColumn.Equal(bind(sql).buildGraph()), sql)
	}

	orig.Columns = append(orig.Columns,
		&model.ColumnInfo{ID: 2, Name: ast.NewCIStr("c"), Offset: 1, State: model.StatePublic},
		&model.ColumnInfo{ID: 3, Name: ast.NewCIStr("_V$_ix_0"), Offset: 2, State: model.StatePublic, Hidden: true},
	)
	mixed := bind("rename column b to x, add index imix((c+1),x)")
	require.NoError(t, mixed.buildGraph())
	require.Equal(t, []mscEdge{{1, 0, mscEdgeUseBeforeRename}}, mixed.edges)
	require.NoError(t, mixed.checkCapabilities())

	for _, tc := range []struct{ sql, name string }{
		{"modify column c int", "c"},
		{"change column c x int", "x"},
		{"rename column c to x", "x"},
	} {
		p := bind(tc.sql)
		col := &model.ColumnInfo{Name: ast.NewCIStr("c"), Comment: "updated"}
		args := &model.ModifyColumnArgs{OldColumnName: ast.NewCIStr("c"), Column: col}
		w := NewJobWrapperWithArgs(&model.Job{Type: model.ActionModifyColumn}, args, false)
		require.NoError(t, newMultiSchemaBuildCtx(p).collect(w))
		want := orig.Columns[1].Clone()
		want.Name, want.Comment = ast.NewCIStr(tc.name), "updated"
		require.Equal(t, want, p.projectedTable.Columns[1], tc.sql)
		require.NotSame(t, col, p.projectedTable.Columns[1])
	}
	for _, prefix := range []string{"drop column ", "drop column if exists "} {
		require.Equal(t, orig.Columns, bind(prefix+"missing").projectedTable.Columns)
		require.Nil(t, model.FindColumnInfo(bind(prefix+"c").projectedTable.Columns, "c"))
	}
	require.Equal(t, orig.Columns, bind("drop column if exists _V$_ix_0").projectedTable.Columns)
}

func TestMultiSchemaPlannerExpressionProjection(t *testing.T) {
	stmt, err := parser.New().ParseOneStmt("alter table t add index iexpr((a + 1))", "", "")
	require.NoError(t, err)
	parts := stmt.(*ast.AlterTableStmt).Specs[0].Constraint.Keys
	hidden := &model.ColumnInfo{Name: ast.NewCIStr("_V$_iexpr_0"), Hidden: true}
	parts[0].Expr = nil
	parts[0].Column = &ast.ColumnName{Name: hidden.Name}
	arg := &model.IndexArg{IndexName: ast.NewCIStr("iexpr"), IndexPartSpecifications: parts, HiddenCols: []*model.ColumnInfo{hidden}}
	b := newMultiSchemaBuildCtx(newMultiSchemaPlanner(&model.TableInfo{}))
	w := NewJobWrapperWithArgs(&model.Job{Type: model.ActionAddIndex}, &model.ModifyIndexArgs{IndexArgs: []*model.IndexArg{arg}}, false)
	require.NoError(t, b.collect(w))
	tbl := b.planner.projectedTable
	require.Len(t, tbl.Indices, 1)
	require.Len(t, tbl.Columns, 1)
	require.NotSame(t, hidden, tbl.Columns[0])
	require.Negative(t, tbl.Columns[0].ID)
	require.True(t, tbl.Columns[0].Hidden)
	require.Equal(t, model.StatePublic, tbl.Columns[0].State)
	require.Equal(t, hidden.Name, tbl.Indices[0].Columns[0].Name)
	require.Zero(t, hidden.ID)
	require.Len(t, b.info.SubJobs, 1)
	require.True(t, dbterror.ErrTableMustHaveColumns.Equal(checkVisibleColumnCnt(tbl, 0, 0)))
	second := &model.ColumnInfo{Name: ast.NewCIStr("_V$_j_0")}
	b.planner.projectIndex(&model.IndexArg{
		IndexName:               ast.NewCIStr("j"),
		HiddenCols:              []*model.ColumnInfo{second},
		IndexPartSpecifications: []*ast.IndexPartSpecification{{Column: &ast.ColumnName{Name: second.Name}}},
		Unique:                  true,
		IndexOption:             &ast.IndexOption{Visibility: ast.IndexVisibilityInvisible},
	}, false)
	require.NotEqual(t, tbl.Columns[0].ID, tbl.Columns[1].ID)
	require.Equal(t, 1, tbl.Indices[1].Columns[0].Offset)
	require.True(t, tbl.Indices[1].Unique)
	require.NoError(t, checkInvisibleIndexOnPK(tbl))
}

func TestMultiSchemaReplacementDuplicateError(t *testing.T) {
	tbl := &model.TableInfo{Name: ast.NewCIStr("t")}
	indexes := []*model.IndexInfo{{Name: ast.NewCIStr("j")}, {Name: ast.NewCIStr("_msc_1_2")}}
	args := []*model.IndexArg{{IndexName: ast.NewCIStr("j")}, {IndexName: ast.NewCIStr("ix")}}
	for _, prefix := range []string{"", "t."} {
		err := kv.GenKeyExistsErr([]string{"_msc_1_2"}, prefix+"_msc_1_2")
		data, marshalErr := toTError(err).MarshalJSON()
		require.NoError(t, marshalErr)
		restored := *kv.ErrKeyExists
		require.NoError(t, restored.UnmarshalJSON(data))
		got := replacementDuplicateError(&restored, tbl, indexes, args)
		require.EqualError(t, got, kv.GenKeyExistsErr([]string{"_msc_1_2"}, prefix+"ix").Error())
	}
}

func TestMultiSchemaPlannerMixedIndexPublication(t *testing.T) {
	t.Run("already public hidden column", func(t *testing.T) {
		a := &model.ColumnInfo{State: model.StatePublic}
		public := &model.ColumnInfo{Offset: 1, Hidden: true, State: model.StatePublic}
		newHidden := &model.ColumnInfo{Offset: 2, Hidden: true, State: model.StateWriteReorganization}
		idx := &model.IndexInfo{Columns: []*model.IndexColumn{{Offset: 2}, {Offset: 1}}}
		tbl := &model.TableInfo{Columns: []*model.ColumnInfo{a, public, newHidden}, Indices: []*model.IndexInfo{idx}}
		require.NotPanics(t, func() { moveAndUpdateHiddenColumnsToPublic(tbl, idx) })
		require.Same(t, public, tbl.Columns[1])
		require.Equal(t, 1, public.Offset)
		require.Same(t, newHidden, tbl.Columns[2])
		require.Equal(t, model.StatePublic, newHidden.State)
	})

	added := &model.ColumnInfo{Offset: 0, State: model.StateWriteReorganization}
	hidden := &model.ColumnInfo{Offset: 1, Hidden: true, State: model.StateNone}
	idx := &model.IndexInfo{Columns: []*model.IndexColumn{{Offset: 1}, {Offset: 0}}}
	tbl := &model.TableInfo{Columns: []*model.ColumnInfo{added, hidden}, Indices: []*model.IndexInfo{idx}}
	moveAndUpdateHiddenColumnsToPublic(tbl, idx)
	require.Equal(t, model.StateWriteReorganization, added.State)
	require.Equal(t, model.StatePublic, hidden.State)
	require.Same(t, hidden, tbl.Columns[0])
	require.Same(t, added, tbl.Columns[idx.Columns[1].Offset])
}

func TestMultiSchemaPlannerRefreshedMView(t *testing.T) {
	a, b, ia := ast.NewCIStr("a"), ast.NewCIStr("b"), ast.NewCIStr("ia")
	orig := &model.TableInfo{
		ID: 1, Name: ast.NewCIStr("t"), State: model.StatePublic,
		Columns: []*model.ColumnInfo{{ID: 1, Name: a, State: model.StatePublic}, {ID: 2, Name: b, Offset: 1, State: model.StatePublic}},
		Indices: []*model.IndexInfo{{ID: 1, Name: ia, State: model.StatePublic, Columns: []*model.IndexColumn{{Name: a, Length: -1}}}},
	}
	p := newMultiSchemaPlanner(orig)
	stmt, err := parser.New().ParseOneStmt("alter table t add c int, drop index ia", "", "")
	require.NoError(t, err)
	require.NoError(t, p.bindSpecs(stmt.(*ast.AlterTableStmt).Specs))

	// A view created after planning now depends on the index being dropped.
	base := orig.Clone()
	base.MaterializedViewBase = &model.MaterializedViewBaseInfo{MLogID: 2, MViewIDs: []int64{3}}
	is := infoschema.MockInfoSchema([]*model.TableInfo{
		base,
		{ID: 2, Name: ast.NewCIStr("mlog"), State: model.StatePublic,
			MaterializedViewLog: &model.MaterializedViewLogInfo{BaseTableID: 1, Columns: []ast.CIStr{a, b}},
		},
		{ID: 3, Name: ast.NewCIStr("mv"), State: model.StatePublic,
			MaterializedView: &model.MaterializedViewInfo{BaseTableIDs: []int64{1}, SQLContent: "select a,min(b),count(1) from t group by a"},
		},
	})
	info := model.NewMultiSchemaInfo()
	info.SubJobs = []*model.SubJob{
		{Type: model.ActionAddColumn},
		{Type: model.ActionDropIndex, JobArgs: &model.ModifyIndexArgs{IndexArgs: []*model.IndexArg{{IndexName: ia}}}},
	}
	require.ErrorContains(t, p.validate(info, is, nil, ast.NewCIStr("test"), base), "required by materialized view mv")

	ddl, err := parser.New().ParseOneStmt("create table t (a varchar(10))", "", "")
	require.NoError(t, err)
	for _, tc := range []struct {
		key        string
		wantLength int
	}{
		{"a(10)", -1},
		{"a(3)", 3},
	} {
		t.Run(tc.key, func(t *testing.T) {
			tbl := base.Clone()
			tbl.Columns[0].FieldType = *ddl.(*ast.CreateTableStmt).Cols[0].Tp
			planner := newMultiSchemaPlanner(tbl)
			alter, err := parser.New().ParseOneStmt("alter table t add c int, add index j("+tc.key+"), drop index ia", "", "")
			require.NoError(t, err)
			specs := alter.(*ast.AlterTableStmt).Specs
			require.NoError(t, planner.prepare(specs))
			arg := &model.IndexArg{IndexName: ast.NewCIStr("j"), IndexPartSpecifications: specs[1].Constraint.Keys}
			arg.IndexOption = &ast.IndexOption{Global: true}
			planner.projectIndex(arg, false)
			require.True(t, planner.projectedTable.FindIndexByName("j").Global)
			require.Equal(t, tc.wantLength, planner.projectedTable.FindIndexByName("j").Columns[0].Length)
			err = planner.validate(info, is, nil, ast.NewCIStr("test"), tbl)
			if tc.wantLength > 0 {
				require.ErrorContains(t, err, "required by materialized view mv")
			} else {
				require.NoError(t, err)
			}
		})
	}

	before := base.Clone()
	ib := before.Indices[0].Clone()
	ib.ID, ib.Name = 2, ast.NewCIStr("ib")
	before.Indices = append(before.Indices, ib)
	t.Run("concurrent drop of covering index", func(t *testing.T) {
		planner := newMultiSchemaPlanner(before)
		require.NoError(t, planner.prepare(stmt.(*ast.AlterTableStmt).Specs))
		require.ErrorContains(t, planner.validate(info, is, nil, ast.NewCIStr("test"), base), "required by materialized view mv")
	})
	t.Run("covering index transitioning to write only", func(t *testing.T) {
		planner := newMultiSchemaPlanner(before)
		require.NoError(t, planner.prepare(stmt.(*ast.AlterTableStmt).Specs))
		refreshed := before.Clone()
		refreshed.FindIndexByID(ib.ID).State = model.StateWriteOnly
		require.ErrorContains(t, planner.validate(info, is, nil, ast.NewCIStr("test"), refreshed), "required by materialized view mv")
		require.Equal(t, model.StateWriteOnly, planner.projectedTable.FindIndexByID(ib.ID).State)
	})
	t.Run("concurrent visibility change of covering index", func(t *testing.T) {
		planner := newMultiSchemaPlanner(before)
		require.NoError(t, planner.prepare(stmt.(*ast.AlterTableStmt).Specs))
		refreshed := before.Clone()
		refreshed.FindIndexByID(ib.ID).Invisible = true
		require.ErrorContains(t, planner.validate(info, is, nil, ast.NewCIStr("test"), refreshed), "required by materialized view mv")
	})
}
