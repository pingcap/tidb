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

	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/stretchr/testify/require"
)

func TestMscPlannerGraph(t *testing.T) {
	orig := &model.TableInfo{Name: ast.NewCIStr("t"), Columns: []*model.ColumnInfo{{ID: 1, Name: ast.NewCIStr("b"), State: model.StatePublic}}}
	bind := func(sql string) *mscPlanner {
		t.Helper()
		stmt, err := parser.New().ParseOneStmt("alter table t "+sql, "", "")
		require.NoError(t, err)
		p := newMSCPlanner(orig)
		require.NoError(t, p.bindSpecs(stmt.(*ast.AlterTableStmt).Specs))
		return p
	}
	p := bind("rename column b to x, add index ix(x,f), add column f int after x")
	require.NoError(t, p.buildGraph())
	require.NoError(t, p.checkCapabilities())
	require.ElementsMatch(t, []mscEdge{{1, 0, edgePrePublishName}, {2, 1, edgeData}, {2, 0, edgePrePublishName}}, p.edges)
	order, err := p.topoSort()
	require.NoError(t, err)
	require.Equal(t, []int{2, 1, 0}, []int{order[0].id, order[1].id, order[2].id})
	require.Equal(t, "b", orig.Columns[0].Name.L)
	require.Equal(t, "x", p.projectedTable.Columns[0].Name.L)
	p.edges = append(p.edges, mscEdge{0, 2, edgeData})
	_, err = p.topoSort()
	require.Error(t, err)
	require.True(t, dbterror.ErrOperateSameColumn.Equal(bind("drop column b, rename column b to x").buildGraph()))
}

func TestMscPlannerExpressionProjection(t *testing.T) {
	stmt, err := parser.New().ParseOneStmt("alter table t add index iexpr((a + 1))", "", "")
	require.NoError(t, err)
	parts := stmt.(*ast.AlterTableStmt).Specs[0].Constraint.Keys
	hidden := &model.ColumnInfo{Name: ast.NewCIStr("_V$_iexpr_0"), Hidden: true}
	for _, normalized := range []bool{false, true} {
		arg := &model.IndexArg{IndexName: ast.NewCIStr("iexpr"), IndexPartSpecifications: parts}
		if normalized {
			parts[0].Expr = nil
			parts[0].Column = &ast.ColumnName{Name: hidden.Name}
			arg.HiddenCols = []*model.ColumnInfo{hidden}
		}
		b := &mscBuildCtx{planner: newMSCPlanner(&model.TableInfo{}), info: model.NewMultiSchemaInfo()}
		w := NewJobWrapperWithArgs(&model.Job{Type: model.ActionAddIndex}, &model.ModifyIndexArgs{IndexArgs: []*model.IndexArg{arg}}, false)
		require.NoError(t, b.submit(nil, nil, w))
		require.Empty(t, b.planner.projectedTable.Indices)
		require.Len(t, b.info.SubJobs, 1)
	}
}
