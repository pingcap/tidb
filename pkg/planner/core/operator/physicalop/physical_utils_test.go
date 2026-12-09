// Copyright 2025 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package physicalop

import (
	"math"
	"testing"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/property"
	"github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/pingcap/tipb/go-tipb"
	"github.com/stretchr/testify/require"
)

func connectOneChildPlans(plans ...base.PhysicalPlan) base.PhysicalPlan {
	for i := 0; i < len(plans)-1; i++ {
		plans[i].SetChildren(plans[i+1])
	}
	return plans[0]
}

func TestFlattenListPushDownPlan(t *testing.T) {
	plans := []base.PhysicalPlan{
		&PhysicalLimit{},
		&PhysicalSelection{},
		&PhysicalProjection{},
		&PhysicalTableReader{},
	}
	flatten := FlattenListPushDownPlan(connectOneChildPlans(plans...))
	require.Equal(t, len(plans), len(flatten))
	require.Same(t, plans[0], flatten[3])
	require.Same(t, plans[1], flatten[2])
	require.Same(t, plans[2], flatten[1])
	require.Same(t, plans[3], flatten[0])
}

func TestFlattenTreePushDownPlan(t *testing.T) {
	//  Though the below tree is not a valid plan tree, it is only used to test the FlattenTreePushDownPlan function.
	//	         Limit1
	//	        /
	//	       IndexLookUp1
	//	     /          \
	//	    Limit2      IndexLookUp2
	//	   /           /           \
	//	  Projection  IndexScan2   TableScan
	//	 /
	//	IndexScan1
	//  Should have order: IndexScan1, Projection, Limit2, IndexScan2, TableScan, IndexLookUp2, IndexLookUp1, Limit1

	limit1 := &PhysicalLimit{}
	indexLoopUp1 := &PhysicalLocalIndexLookUp{}
	limit2 := &PhysicalLimit{}
	projection := &PhysicalProjection{}
	indexScan1 := &PhysicalIndexScan{}
	indexLoopUp2 := &PhysicalLocalIndexLookUp{}
	indexScan2 := &PhysicalIndexScan{}
	tableScan := &PhysicalTableScan{}

	limit1.SetChildren(indexLoopUp1)
	indexLoopUp1.SetChildren(connectOneChildPlans(limit2, projection, indexScan1), indexLoopUp2)
	indexLoopUp2.SetChildren(indexScan2, tableScan)
	flatten, m := FlattenTreePushDownPlan(limit1)
	require.Equal(t, 8, len(flatten))
	require.Same(t, indexScan1, flatten[0])
	require.Same(t, projection, flatten[1])
	require.Same(t, limit2, flatten[2])
	require.Same(t, indexScan2, flatten[3])
	require.Same(t, tableScan, flatten[4])
	require.Same(t, indexLoopUp2, flatten[5])
	require.Same(t, indexLoopUp1, flatten[6])
	require.Same(t, limit1, flatten[7])
	require.Equal(t, 2, len(m))
	require.Equal(t, 6, m[2])
	require.Equal(t, 5, m[3])
}

// TestFTSHandleRangeAndTopK checks the physical boundary after range extraction
// has consumed a handle predicate and left TableFilters empty.
func TestFTSHandleRangeAndTopK(t *testing.T) {
	ctx := mock.NewContext()
	column := &expression.Column{ID: 1, UniqueID: 1, RetType: types.NewFieldType(mysql.TypeLonglong)}
	handleCond := expression.NewFunctionInternal(ctx.GetExprCtx(), ast.EQ,
		types.NewFieldType(mysql.TypeTiny), column, expression.NewInt64Const(42))
	searchColumn := &expression.Column{ID: 2, UniqueID: 2, RetType: types.NewFieldType(mysql.TypeVarchar)}
	search := expression.NewFunctionInternal(ctx.GetExprCtx(), ast.FTSMatchWord,
		types.NewFieldType(mysql.TypeDouble), expression.NewStrConst("foo"), searchColumn)
	topK := uint32(10)
	query := &tipb.FTSQueryInfo{IndexId: 3, TopK: &topK}
	pkInfo := &model.ColumnInfo{ID: 1, FieldType: *column.RetType.Clone()}
	pkInfo.AddFlag(mysql.PriKeyFlag)
	ds := logicalop.DataSource{
		TableInfo:  &model.TableInfo{ID: 1, PKIsHandle: true, Columns: []*model.ColumnInfo{pkInfo}},
		TableStats: &property.StatsInfo{RowCount: 100},
	}.Init(ctx, 0)
	ds.SetSchema(expression.NewSchema(column, searchColumn))
	ds.SetStats(&property.StatsInfo{RowCount: 8})
	for _, tc := range []struct {
		name                         string
		handle, covered, tableFilter bool
		wantTopK                     uint32
	}{
		{"search only", false, false, false, 10},
		{"uncovered handle consumed by range", true, false, false, ^uint32(0)},
		{"handle also covered by inverted query", true, true, false, 10},
		{"table recheck", false, false, true, ^uint32(0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := &util.AccessPath{Index: &model.IndexInfo{ID: 3},
				CountAfterAccess: 10, CountAfterIndex: 10, StoreType: kv.TiFlash,
				IsIntHandlePath: true, AccessConds: []expression.Expression{search}, FTSQueryInfo: query,
			}
			ds.PushedDownConds = []expression.Expression{search}
			var handleConds []expression.Expression
			if tc.handle {
				handleConds = []expression.Expression{handleCond}
				ds.PushedDownConds = append(ds.PushedDownConds, handleCond)
			}
			if tc.covered {
				path.AccessConds = append(path.AccessConds, handleCond.Clone())
			}
			if tc.tableFilter {
				path.TableFilters = []expression.Expression{handleCond}
			}
			path = path.Clone()
			scan, _, err := GetOriginalPhysicalTableScan(ds, &property.PhysicalProperty{ExpectedCnt: math.MaxFloat64}, path, false)
			require.NoError(t, err)
			require.Equal(t, handleConds, scan.AccessCondition)
			for _, cond := range scan.AccessCondition {
				require.False(t, expression.ContainsFullTextSearchFn(cond))
			}
			require.False(t, path.IsTiFlashSimpleTablePath())
			require.Equal(t, float64(10), scan.StatsInfo().RowCount)
			limited, _, err := GetOriginalPhysicalTableScan(ds, &property.PhysicalProperty{ExpectedCnt: 4}, path, false)
			require.NoError(t, err)
			require.Equal(t, float64(5), limited.StatsInfo().RowCount, "limit costing must use the access count")
			require.Equal(t, path.CountAfterAccess, path.CountAfterIndex, "there is no separate index selection stage")
			require.Equal(t, float64(10), path.CountAfterIndex)
			require.NotSame(t, query, path.FTSQueryInfo)
			actual := scan.UsedColumnarIndexes[0].QueryInfo.GetFtsQueryInfo()
			require.Equal(t, tc.wantTopK, actual.GetTopK())
			require.NotSame(t, query, actual)
			require.Equal(t, uint32(10), query.GetTopK(), "costing one path must not change another path's candidate")
		})
	}
}
