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

package rule

import (
	"testing"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

// TestEffectiveIndexColumnIDsWithUnresolvedColumn covers an index whose declared columns
// cannot all be resolved to schema columns: util.IndexInfo2FullCols leaves a nil entry in
// FullIdxCols for such a position. The effective key must stop crediting columns there and
// must not append the clustered handle, matching what fillIndexPath derives later from the
// resolved prefix.
func TestEffectiveIndexColumnIDsWithUnresolvedColumn(t *testing.T) {
	newIntCol := func(id int64) *expression.Column {
		return &expression.Column{ID: id, UniqueID: id, RetType: types.NewFieldType(mysql.TypeLonglong)}
	}
	handleCol := newIntCol(3)
	ds := &logicalop.DataSource{
		TableInfo:        &model.TableInfo{IsCommonHandle: true, CommonHandleVersion: 1},
		CommonHandleCols: []*expression.Column{handleCol},
		CommonHandleLens: []int{types.UnspecifiedLength},
	}
	newPath := func(fullIdxCols []*expression.Column) *util.AccessPath {
		return &util.AccessPath{
			Index: &model.IndexInfo{
				Columns: []*model.IndexColumn{{Name: ast.NewCIStr("a")}, {Name: ast.NewCIStr("b")}},
			},
			FullIdxCols: fullIdxCols,
		}
	}

	resolved := effectiveIndexColumnIDs(ds, newPath([]*expression.Column{newIntCol(1), newIntCol(2)}))
	require.Equal(t, []int64{1, 2, handleCol.ID}, resolved)

	unresolvedPath := newPath([]*expression.Column{newIntCol(1), nil})
	appendCols, appendLens := ds.HandleColsToAppend(unresolvedPath, unresolvedPath.FullIdxCols)
	require.Nil(t, appendCols)
	require.Nil(t, appendLens)
	require.Equal(t, []int64{1, -1}, effectiveIndexColumnIDs(ds, unresolvedPath))
}

// TestScoreIndexPathPartialIndexBadOffset covers a partial index whose constraint column
// offset does not resolve within the table columns passed to scoreIndexPath. The pre-check
// must treat the column as not found (zero score) instead of indexing out of bounds.
func TestScoreIndexPathPartialIndexBadOffset(t *testing.T) {
	ds := &logicalop.DataSource{TableInfo: &model.TableInfo{}}
	req := columnRequirements{interestingColIDs: map[int64]struct{}{1: {}}}
	tableColumns := []*model.ColumnInfo{{ID: 1}}
	path := &util.AccessPath{
		Index: &model.IndexInfo{
			ConditionExprString: "a > 0",
			AffectColumn:        []*model.IndexColumn{{Offset: len(tableColumns)}},
		},
		FullIdxCols: []*expression.Column{{ID: 1, RetType: types.NewFieldType(mysql.TypeLonglong)}},
	}
	score := scoreIndexPath(ds, path, req, tableColumns)
	require.Zero(t, score.interestingCount)
}

// TestPruneIndexesWithIncludedColumns checks that an index is not dominated by one that only has a
// prefix of a column of which the former includes the complete value, and that an index is not
// redundant to the clustered primary key if it has an included column that the query uses.
func TestPruneIndexesWithIncludedColumns(t *testing.T) {
	newCol := func(id int64) *expression.Column {
		return &expression.Column{ID: id, UniqueID: id, RetType: types.NewFieldType(mysql.TypeVarchar)}
	}
	ds := &logicalop.DataSource{TableInfo: &model.TableInfo{}}
	req := columnRequirements{interestingColIDs: map[int64]struct{}{1: {}}}
	newPath := func(id int64, keyLen int, include ...*expression.Column) indexWithScore {
		path := &util.AccessPath{
			Index:          &model.IndexInfo{ID: id, Columns: []*model.IndexColumn{{Name: ast.NewCIStr("a"), Length: keyLen}}},
			FullIdxCols:    []*expression.Column{newCol(1)},
			FullIdxColLens: []int{keyLen},
			IncludeCols:    include,
		}
		for _, col := range include {
			path.Index.IncludeColumns = append(path.Index.IncludeColumns, &model.IndexColumn{Offset: int(col.ID) - 1})
		}
		return scoreIndexPath(ds, path, req, nil)
	}
	count := func(indexes ...indexWithScore) int {
		return len(buildFinalResult(nil, nil, nil, indexes, defaultMaxIndexes, false, req))
	}
	require.Equal(t, 2, count(newPath(1, 1), newPath(2, 1, newCol(1))))
	// The key has the complete value, or the included column is not used by the query.
	require.Equal(t, 1, count(newPath(1, types.UnspecifiedLength), newPath(2, types.UnspecifiedLength, newCol(1))))
	require.Equal(t, 1, count(newPath(1, 1), newPath(2, 1, newCol(2))))

	// The clustered primary key starts with a too, so only an included column makes the index useful.
	req.interestingColIDs[2] = struct{}{}
	req.discountedColIDs = map[int64]struct{}{1: {}}
	for _, onlyPruneZeroScore := range []bool{true, false} {
		keep := func(index indexWithScore) int {
			return len(buildFinalResult(nil, nil, nil, []indexWithScore{index}, defaultMaxIndexes, onlyPruneZeroScore, req))
		}
		require.Equal(t, 0, keep(newPath(1, types.UnspecifiedLength)))
		require.Equal(t, 1, keep(newPath(1, types.UnspecifiedLength, newCol(2))))
	}
}
