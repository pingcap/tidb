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
	"github.com/pingcap/tidb/pkg/expression/aggregation"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/property"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/mock"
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

func TestTryToGetMppHashAggsForMaxMinCount(t *testing.T) {
	buildAgg := func(aggName string, withGroupBy bool) *logicalop.LogicalAggregation {
		ctx := mock.NewContext()
		argCol := &expression.Column{
			UniqueID: ctx.GetSessionVars().AllocPlanColumnID(),
			RetType:  types.NewFieldType(mysql.TypeLonglong),
		}
		aggDesc, err := aggregation.NewAggFuncDesc(ctx.GetExprCtx(), aggName, []expression.Expression{argCol}, false)
		require.NoError(t, err)
		groupByItems := make([]expression.Expression, 0, 1)
		schemaCols := make([]*expression.Column, 0, 2)
		schemaCols = append(schemaCols, &expression.Column{
			UniqueID: ctx.GetSessionVars().AllocPlanColumnID(),
			RetType:  aggDesc.RetTp,
		})
		if withGroupBy {
			groupByCol := &expression.Column{
				UniqueID: ctx.GetSessionVars().AllocPlanColumnID(),
				RetType:  types.NewFieldType(mysql.TypeLonglong),
			}
			groupByItems = append(groupByItems, groupByCol)
			schemaCols = append(schemaCols, groupByCol)
		}
		la := logicalop.LogicalAggregation{
			AggFuncs:     []*aggregation.AggFuncDesc{aggDesc},
			GroupByItems: groupByItems,
		}.Init(ctx.GetPlanCtx(), 0)
		la.SetSchema(expression.NewSchema(schemaCols...))
		la.SetStats(&property.StatsInfo{RowCount: 1024})
		return la
	}

	containsRunMode := func(plans []base.PhysicalPlan, mode AggMppRunMode) bool {
		for _, plan := range plans {
			hashAgg, ok := plan.(*PhysicalHashAgg)
			if ok && hashAgg.MppRunMode == mode {
				return true
			}
		}
		return false
	}

	prop := &property.PhysicalProperty{
		TaskTp:         property.RootTaskType,
		ExpectedCnt:    math.MaxFloat64,
		MPPPartitionTp: property.AnyType,
	}

	normalAggPlans := tryToGetMppHashAggs(buildAgg(ast.AggFuncMax, true), prop)
	require.True(t, containsRunMode(normalAggPlans, Mpp2Phase))

	for _, aggName := range []string{ast.AggFuncMaxCount, ast.AggFuncMinCount} {
		plans := tryToGetMppHashAggs(buildAgg(aggName, true), prop)
		require.NotEmpty(t, plans)
		require.False(t, containsRunMode(plans, Mpp2Phase))
		require.False(t, containsRunMode(plans, MppTiDB))
	}

	for _, aggName := range []string{ast.AggFuncMaxCount, ast.AggFuncMinCount} {
		plans := tryToGetMppHashAggs(buildAgg(aggName, false), prop)
		require.NotEmpty(t, plans)
		require.True(t, containsRunMode(plans, MppScalar))
		require.False(t, containsRunMode(plans, MppTiDB))
	}
}

func TestStorageEngineUsage(t *testing.T) {
	// A single reader reports the engine of its own StoreType. A kv.TiDB reader
	// (cluster / memory tables) is a TiDB-side read and counts as neither engine.
	single := []struct {
		name       string
		plan       base.PhysicalPlan
		hasTiKV    bool
		hasTiFlash bool
	}{
		{"tableReader-tikv", &PhysicalTableReader{StoreType: kv.TiKV}, true, false},
		{"tableReader-tiflash", &PhysicalTableReader{StoreType: kv.TiFlash}, false, true},
		{"tableReader-tidb", &PhysicalTableReader{StoreType: kv.TiDB}, false, false},
		{"indexReader", &PhysicalIndexReader{}, true, false},
		{"indexLookUpReader", &PhysicalIndexLookUpReader{}, true, false},
		{"pointGet", &PointGetPlan{}, true, false},
		{"batchPointGet", &BatchPointGetPlan{}, true, false},
	}
	for _, c := range single {
		hasTiKV, hasTiFlash := StorageEngineUsage(c.plan)
		require.Equal(t, c.hasTiKV, hasTiKV, "%s hasTiKV", c.name)
		require.Equal(t, c.hasTiFlash, hasTiFlash, "%s hasTiFlash", c.name)
	}

	// A plan joining a TiFlash read with a TiDB-side (cluster-table) read must
	// not register as a TiKV/TiFlash mix: there is no TiKV read to arm against.
	flashAndTiDB := &PhysicalHashJoin{}
	flashAndTiDB.SetChildren(&PhysicalTableReader{StoreType: kv.TiFlash}, &PhysicalTableReader{StoreType: kv.TiDB})
	hasTiKV, hasTiFlash := StorageEngineUsage(flashAndTiDB)
	require.False(t, hasTiKV)
	require.True(t, hasTiFlash)

	// A genuine TiKV/TiFlash mix reports both.
	flashAndTiKV := &PhysicalHashJoin{}
	flashAndTiKV.SetChildren(&PhysicalTableReader{StoreType: kv.TiFlash}, &PhysicalTableReader{StoreType: kv.TiKV})
	hasTiKV, hasTiFlash = StorageEngineUsage(flashAndTiKV)
	require.True(t, hasTiKV)
	require.True(t, hasTiFlash)
}

func TestHasSingleScanIndexJoin(t *testing.T) {
	// newIndexJoin wires an index join with the inner side on child 1, the
	// layout the planner produces for a right-side inner.
	newIndexJoin := func(inner base.PhysicalPlan) *PhysicalIndexJoin {
		ij := &PhysicalIndexJoin{}
		ij.InnerChildIdx = 1
		ij.SetChildren(&PhysicalTableReader{StoreType: kv.TiFlash}, inner)
		return ij
	}
	// A Selection wrapping the inner reader must not hide it.
	wrapped := &PhysicalSelection{}
	wrapped.SetChildren(&PhysicalTableReader{StoreType: kv.TiKV})

	inners := []struct {
		name       string
		inner      base.PhysicalPlan
		singleScan bool
	}{
		{"handle-probe", &PhysicalTableReader{StoreType: kv.TiKV}, true},
		{"covering-index", &PhysicalIndexReader{}, true},
		{"wrapped-handle-probe", wrapped, true},
		{"double-read", &PhysicalIndexLookUpReader{}, false},
		{"index-merge", &PhysicalIndexMergeReader{}, false},
		{"tiflash-reader", &PhysicalTableReader{StoreType: kv.TiFlash}, false},
	}
	for _, c := range inners {
		require.Equal(t, c.singleScan, HasSingleScanIndexJoin(newIndexJoin(c.inner)), c.name)
	}

	// The hash and merge variants embed PhysicalIndexJoin by value, so they must
	// be recognised too.
	hashJoin := &PhysicalIndexHashJoin{PhysicalIndexJoin: *newIndexJoin(&PhysicalIndexReader{})}
	require.True(t, HasSingleScanIndexJoin(hashJoin))
	mergeJoin := &PhysicalIndexMergeJoin{PhysicalIndexJoin: *newIndexJoin(&PhysicalIndexReader{})}
	require.True(t, HasSingleScanIndexJoin(mergeJoin))

	// Only the inner side counts: a single-scan reader on the outer side of a
	// double-reading index join is not the access method being protected.
	outerSingleScan := &PhysicalIndexJoin{}
	outerSingleScan.InnerChildIdx = 1
	outerSingleScan.SetChildren(&PhysicalTableReader{StoreType: kv.TiKV}, &PhysicalIndexLookUpReader{})
	require.False(t, HasSingleScanIndexJoin(outerSingleScan))

	// A plan without any index join reports false, and one buried under other
	// operators is still found.
	plainJoin := &PhysicalHashJoin{}
	plainJoin.SetChildren(&PhysicalTableReader{StoreType: kv.TiKV}, &PhysicalIndexReader{})
	require.False(t, HasSingleScanIndexJoin(plainJoin))
	buried := &PhysicalHashAgg{}
	buried.SetChildren(newIndexJoin(&PhysicalIndexReader{}))
	require.True(t, HasSingleScanIndexJoin(buried))
	require.False(t, HasSingleScanIndexJoin(nil))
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
<<<<<<< HEAD
=======

func TestMatchItems(t *testing.T) {
	ctx := mock.NewContext()
	newCol := func() *expression.Column {
		return &expression.Column{UniqueID: ctx.GetSessionVars().AllocPlanColumnID(), RetType: types.NewFieldType(mysql.TypeLonglong)}
	}
	a, b := newCol(), newCol()
	isNullA := expression.NewFunctionInternal(ctx.GetExprCtx(), ast.IsNull, types.NewFieldType(mysql.TypeTiny), a)
	aPlus1 := expression.NewFunctionInternal(ctx.GetExprCtx(), ast.Plus, types.NewFieldType(mysql.TypeLonglong), a, expression.NewOne())
	prop := func(items ...property.SortItem) *property.PhysicalProperty {
		return &property.PhysicalProperty{SortItems: items}
	}
	by := func(expr expression.Expression, desc bool) *util.ByItems {
		return &util.ByItems{Expr: expr, Desc: desc}
	}

	cases := []struct {
		prop  *property.PhysicalProperty
		items []*util.ByItems
		match bool
	}{
		// An empty property matches anything, even non-column items.
		{prop(), []*util.ByItems{by(aPlus1, false)}, true},
		{prop(property.SortItem{Col: a}), []*util.ByItems{by(a, false), by(aPlus1, false)}, true},
		{prop(property.SortItem{Col: a}), []*util.ByItems{by(a, true)}, false},
		{prop(property.SortItem{Col: a}, property.SortItem{Col: b}), []*util.ByItems{by(a, false)}, false},
		{prop(property.SortItem{Col: a}), []*util.ByItems{by(aPlus1, false)}, false},
		// `ISNULL(a), a` with the same direction is a NULLs-high order on a.
		{prop(property.SortItem{Col: a, NullsHigh: true}), []*util.ByItems{by(isNullA, false), by(a, false)}, true},
		{prop(property.SortItem{Col: a, Desc: true, NullsHigh: true}, property.SortItem{Col: b}),
			[]*util.ByItems{by(isNullA, true), by(a, true), by(b, false)}, true},
		// `ISNULL(a) DESC, a` keeps NULLs low, which is the plain order on a.
		{prop(property.SortItem{Col: a}), []*util.ByItems{by(isNullA, true), by(a, false)}, true},
		{prop(property.SortItem{Col: a, NullsHigh: true}), []*util.ByItems{by(isNullA, true), by(a, false)}, false},
		// NullsHigh must not match a plain column item.
		{prop(property.SortItem{Col: a, NullsHigh: true}), []*util.ByItems{by(a, false)}, false},
		{prop(property.SortItem{Col: a}), []*util.ByItems{by(isNullA, false), by(a, false)}, false},
	}
	for i, c := range cases {
		require.Equal(t, c.match, MatchItems(c.prop, c.items), "case %d", i)
	}
}

// TestFTSHandleRangeAndTopK checks the physical boundary after range extraction
// has consumed a handle predicate and left TableFilters empty.
func TestFTSHandleRangeAndTopK(t *testing.T) {
	ctx := mock.NewContext()
	column := &expression.Column{ID: 1, UniqueID: 1, RetType: types.NewFieldType(mysql.TypeLonglong)}
	handleCond := expression.NewFunctionInternal(ctx.GetExprCtx(), ast.EQ,
		types.NewFieldType(mysql.TypeTiny), column, expression.NewInt64Const(42))
	searchColumn := &expression.Column{ID: 2, UniqueID: 2, RetType: types.NewFieldType(mysql.TypeVarchar)}
	parserArg, err := expression.NewFTSParserArg(nil)
	require.NoError(t, err)
	search := expression.NewFunctionInternal(ctx.GetExprCtx(), ast.FTSMatchWord,
		types.NewFieldType(mysql.TypeDouble), expression.NewStrConst("foo"), searchColumn, parserArg)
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
>>>>>>> 36e8a30ec43 (planner, executor: avoid the sort for ORDER BY col IS NULL, col and CASE WHEN col IS NULL with an index (#72700))
