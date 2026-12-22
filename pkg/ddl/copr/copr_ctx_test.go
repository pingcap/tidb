// Copyright 2023 PingCAP, Inc.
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

package copr

import (
	"fmt"
	"testing"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/expression/exprstatic"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

func TestNewCopContextSingleIndex(t *testing.T) {
	colCnt := 6
	mockColInfos := make([]*model.ColumnInfo, 0, colCnt)
	for i := range colCnt {
		mockColInfos = append(mockColInfos, &model.ColumnInfo{
			ID:        int64(i),
			Offset:    i,
			Name:      ast.NewCIStr(fmt.Sprintf("c%d", i)),
			FieldType: *types.NewFieldType(1),
			State:     model.StatePublic,
		})
	}
	findColByName := func(name string) *model.ColumnInfo {
		for _, info := range mockColInfos {
			if info.Name.L == name {
				return info
			}
		}
		return nil
	}
	const (
		pkTypeRowID        = 0
		pkTypePKHandle     = 1
		pkTypeCommonHandle = 2
	)

	testCases := []struct {
		pkType       int
		cols         []string
		expectedCols []string
	}{
		{pkTypeRowID, []string{"c1"}, []string{"c1", "_tidb_rowid"}},
		{pkTypeRowID, []string{"c1", "c3"}, []string{"c1", "c3", "_tidb_rowid"}},
		{pkTypePKHandle, []string{"c1"}, []string{"c0", "c1"}},
		{pkTypeCommonHandle, []string{"c4", "c1"}, []string{"c1", "c2", "c4"}},
	}

	for i, tt := range testCases {
		var idxCols []*model.IndexColumn
		for _, cn := range tt.cols {
			idxCols = append(idxCols, &model.IndexColumn{
				Name:   ast.NewCIStr(cn),
				Offset: findColByName(cn).Offset,
			})
		}
		mockIdxInfo := &model.IndexInfo{
			ID:      int64(i),
			Name:    ast.NewCIStr(fmt.Sprintf("i%d", i)),
			Columns: idxCols,
			State:   model.StatePublic,
		}
		mockTableInfo := &model.TableInfo{
			Name:           ast.NewCIStr("t"),
			Columns:        mockColInfos,
			Indices:        []*model.IndexInfo{mockIdxInfo},
			PKIsHandle:     tt.pkType == pkTypePKHandle,
			IsCommonHandle: tt.pkType == pkTypeCommonHandle,
		}
		if mockTableInfo.PKIsHandle {
			mockTableInfo.Columns[0].SetFlag(mysql.PriKeyFlag)
		}
		if mockTableInfo.IsCommonHandle {
			mockTableInfo.Indices = append(mockTableInfo.Indices, &model.IndexInfo{
				Columns: []*model.IndexColumn{
					{
						Name:   ast.NewCIStr("c2"),
						Offset: 2,
					},
					{
						Name:   ast.NewCIStr("c4"),
						Offset: 4,
					},
				},
				State:   model.StatePublic,
				Primary: true,
			})
		}

		sctx := mock.NewContext()
		copCtx, err := NewCopContextSingleIndex(
			sctx.GetExprCtx(),
			sctx.GetSessionVars().StmtCtx.PushDownFlags(),
			mockTableInfo,
			mockIdxInfo,
			"",
		)
		require.NoError(t, err)
		base := copCtx.GetBase()
		require.Equal(t, "t", base.TableInfo.Name.L)
		if tt.pkType != pkTypeCommonHandle {
			require.Nil(t, base.PrimaryKeyInfo)
		}
		expectedLen := len(tt.expectedCols)
		require.Equal(t, expectedLen, len(base.ColumnInfos))
		require.Equal(t, expectedLen, len(base.FieldTypes))
		require.Equal(t, expectedLen, len(base.ExprColumnInfos))
		for i, col := range base.ColumnInfos {
			require.Equal(t, tt.expectedCols[i], col.Name.L)
		}
	}

	t.Run("SET pass-through blocks JSON projection", func(t *testing.T) {
		original := expression.BuildSimpleExpr
		defer func() { expression.BuildSimpleExpr = original }()
		expression.BuildSimpleExpr = func(ctx expression.BuildContext, _ ast.ExprNode, opts ...expression.BuildOption) (expression.Expression, error) {
			var options expression.BuildOptions
			for _, opt := range opts {
				opt(&options)
			}
			return expression.NewFunction(ctx, ast.JSONLength, types.NewFieldType(mysql.TypeLonglong), options.InputSchema.Columns[1])
		}

		idx := &model.IndexInfo{ID: 1, Name: ast.NewCIStr("idx"), State: model.StatePublic,
			Columns: []*model.IndexColumn{{Name: ast.NewCIStr("s"), Offset: 0}, {Name: ast.NewCIStr("g"), Offset: 2}},
		}
		sctx := mock.NewContext()
		build := func(tp byte) *CopContextSingleIndex {
			t.Helper()
			tbl := &model.TableInfo{Name: ast.NewCIStr("t"), Indices: []*model.IndexInfo{idx},
				Columns: []*model.ColumnInfo{
					{ID: 1, Offset: 0, Name: ast.NewCIStr("s"), State: model.StatePublic, FieldType: *types.NewFieldType(tp)},
					{ID: 2, Offset: 1, Name: ast.NewCIStr("j"), State: model.StatePublic, FieldType: *types.NewFieldType(mysql.TypeJSON)},
					{ID: 3, Offset: 2, Name: ast.NewCIStr("g"), State: model.StatePublic, FieldType: *types.NewFieldType(mysql.TypeLonglong),
						GeneratedExprString: "json_length(j)", Dependences: map[string]struct{}{"j": {}}},
				},
			}
			copCtx, err := NewCopContextSingleIndex(sctx.GetExprCtx(), sctx.GetSessionVars().StmtCtx.PushDownFlags(), tbl, idx, "")
			require.NoError(t, err)
			return copCtx
		}
		require.NotEmpty(t, build(mysql.TypeLong).GetBase().ProjectionPBExprs)
		require.Empty(t, build(mysql.TypeSet).GetBase().ProjectionPBExprs)
	})
}

func TestCopContextConditionUsesFixedCollation(t *testing.T) {
	origin := collate.NewCollationEnabled()
	collate.SetNewCollationEnabledForTest(true)
	defer collate.SetNewCollationEnabledForTest(origin)

	colTp := types.NewFieldTypeWithCollation(mysql.TypeVarchar, "utf8mb4_general_ci", 16)
	colInfo := &model.ColumnInfo{
		ID:        1,
		Offset:    0,
		Name:      ast.NewCIStr("c0"),
		FieldType: *colTp,
		State:     model.StatePublic,
	}
	generatedColInfo := &model.ColumnInfo{
		ID:                  2,
		Offset:              1,
		Name:                ast.NewCIStr("g0"),
		FieldType:           *colTp,
		State:               model.StatePublic,
		GeneratedExprString: "lower(c0)",
		GeneratedStored:     false,
		Dependences:         map[string]struct{}{"c0": {}},
	}

	originBuildSimpleExpr := expression.BuildSimpleExpr
	defer func() {
		expression.BuildSimpleExpr = originBuildSimpleExpr
	}()
	var seenUseNewCollates []bool
	expression.BuildSimpleExpr = func(ctx expression.BuildContext, expr ast.ExprNode, _ ...expression.BuildOption) (expression.Expression, error) {
		seenUseNewCollates = append(seenUseNewCollates, ctx.NewCollationEnabled())
		return expression.NewOne(), nil
	}
	idxInfo := &model.IndexInfo{
		ID:                  1,
		Name:                ast.NewCIStr("idx"),
		Columns:             []*model.IndexColumn{{Name: generatedColInfo.Name, Offset: generatedColInfo.Offset}},
		State:               model.StatePublic,
		ConditionExprString: "1",
	}
	tblInfo := &model.TableInfo{
		Name:    ast.NewCIStr("t"),
		Columns: []*model.ColumnInfo{colInfo, generatedColInfo},
		Indices: []*model.IndexInfo{idxInfo},
	}

	sctx := mock.NewContext()
	exprCtx := sctx.ExprContext.IntoStatic().Apply(exprstatic.WithNewCollationEnabled(false))
	copCtx, err := NewCopContextSingleIndex(
		exprCtx,
		sctx.GetSessionVars().StmtCtx.PushDownFlags(),
		tblInfo,
		idxInfo,
		"",
	)
	require.NoError(t, err)
	condition, err := copCtx.GetCondition()
	require.NoError(t, err)
	require.NotNil(t, condition)
	require.NotEmpty(t, seenUseNewCollates)
	for _, useNewCollate := range seenUseNewCollates {
		require.False(t, useNewCollate)
	}
}

func TestResolveIndicesForHandle(t *testing.T) {
	type args struct {
		cols      []*expression.Column
		handleIDs []int64
	}
	tests := []struct {
		name string
		args args
		want []int
	}{
		{
			name: "Basic 1",
			args: args{
				cols:      []*expression.Column{{ID: 1}, {ID: 2}, {ID: 3}},
				handleIDs: []int64{2},
			},
			want: []int{1},
		},
		{
			name: "Basic 2",
			args: args{
				cols:      []*expression.Column{{ID: 1}, {ID: 2}, {ID: 3}},
				handleIDs: []int64{3, 2, 1},
			},
			want: []int{2, 1, 0},
		},
		{
			name: "Basic 3",
			args: args{
				cols:      []*expression.Column{{ID: 1}, {ID: 2}, {ID: 3}},
				handleIDs: []int64{1, 3},
			},
			want: []int{0, 2},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := resolveIndicesForHandle(tt.args.cols, tt.args.handleIDs)
			require.Equal(t, got, tt.want)
		})
	}
}

func TestCollectVirtualColumnOffsetsAndTypes(t *testing.T) {
	tests := []struct {
		name    string
		cols    []*expression.Column
		offsets []int
		fieldTp []int
	}{
		{
			name: "Basic 1",
			cols: []*expression.Column{
				{VirtualExpr: &expression.Constant{}, RetType: types.NewFieldType(1)},
				{VirtualExpr: nil},
				{VirtualExpr: &expression.Constant{}, RetType: types.NewFieldType(2)},
			},
			offsets: []int{0, 2},
			fieldTp: []int{1, 2},
		},
		{
			name: "Basic 2",
			cols: []*expression.Column{
				{VirtualExpr: nil},
				{VirtualExpr: &expression.Constant{}, RetType: types.NewFieldType(1)},
				{VirtualExpr: nil},
			},
			offsets: []int{1},
			fieldTp: []int{1},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := exprstatic.NewEvalContext()
			gotOffsets, gotFt := collectVirtualColumnOffsetsAndTypes(ctx, tt.cols)
			require.Equal(t, gotOffsets, tt.offsets)
			require.Equal(t, len(gotFt), len(tt.fieldTp))
			for i, ft := range gotFt {
				require.Equal(t, int(ft.GetType()), tt.fieldTp[i])
			}
		})
	}
}
