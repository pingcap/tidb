// Copyright 2025 PingCAP, Inc.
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

package core

import (
	"testing"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/planner/property"
	"github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/statistics"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/pingcap/tidb/pkg/util/ranger"
	"github.com/stretchr/testify/require"
)

func TestSkipScanCandidateProperties(t *testing.T) {
	retType := types.NewFieldType(mysql.TypeLonglong)
	groupCol := &expression.Column{UniqueID: 1, ID: 1, RetType: retType}
	secondCol := &expression.Column{UniqueID: 2, ID: 2, RetType: retType}
	thirdCol := &expression.Column{UniqueID: 3, ID: 3, RetType: retType}
	normal := &property.PhysicalProperty{
		TaskTp:    property.CopSingleReadTaskType,
		SortItems: []property.SortItem{{Col: groupCol}},
	}
	strict := normal.CloneEssentialFields()
	strict.SkipScanInfo = &property.SkipScanInfo{}
	ordinaryClone := strict.CloneEssentialFields()
	require.Nil(t, ordinaryClone.SkipScanInfo)
	require.Equal(t, normal.HashCode(), ordinaryClone.HashCode())
	otherGroup := strict.CloneEssentialFields()
	otherGroup.SkipScanInfo = strict.SkipScanInfo
	otherGroup.SortItems = []property.SortItem{{Col: secondCol}}
	require.NotEqual(t, strict.HashCode(), normal.HashCode())
	require.NotEqual(t, strict.HashCode(), otherGroup.HashCode())
	twoColumnPrefix := strict.CloneEssentialFields()
	twoColumnPrefix.SortItems = []property.SortItem{{Col: groupCol}, {Col: secondCol}}
	twoColumnPrefix.SkipScanInfo = &property.SkipScanInfo{TargetCol: thirdCol}
	reversedPrefix := twoColumnPrefix.CloneEssentialFields()
	reversedPrefix.SkipScanInfo = twoColumnPrefix.SkipScanInfo
	reversedPrefix.SortItems = []property.SortItem{{Col: secondCol}, {Col: groupCol}}
	require.NotEqual(t, twoColumnPrefix.HashCode(), reversedPrefix.HashCode())

	withTarget := strict.CloneEssentialFields()
	withTarget.SkipScanInfo = &property.SkipScanInfo{TargetCol: secondCol}
	otherTarget := strict.CloneEssentialFields()
	otherTarget.SkipScanInfo = &property.SkipScanInfo{TargetCol: thirdCol}
	require.NotEqual(t, strict.HashCode(), withTarget.HashCode())
	require.NotEqual(t, withTarget.HashCode(), otherTarget.HashCode())
	descendingTarget := withTarget.CloneEssentialFields()
	descendingTarget.SkipScanInfo = withTarget.SkipScanInfo
	descendingTarget.SortItems = []property.SortItem{{Col: groupCol, Desc: true}}
	require.NotEqual(t, withTarget.HashCode(), descendingTarget.HashCode())

	cols := []*expression.Column{groupCol, secondCol, thirdCol}
	lengths := []int{types.UnspecifiedLength, types.UnspecifiedLength, types.UnspecifiedLength}
	indexCols := []*model.IndexColumn{
		{Offset: 0, Length: types.UnspecifiedLength},
		{Offset: 1, Length: types.UnspecifiedLength},
		{Offset: 2, Length: types.UnspecifiedLength},
	}
	secondary := &util.AccessPath{
		Index: &model.IndexInfo{
			Tp:      ast.IndexTypeBtree,
			Columns: indexCols,
		},
		IdxCols:      cols,
		IdxColLens:   lengths,
		Ranges:       ranger.FullRange(),
		IsSingleScan: true,
	}
	clustered := &util.AccessPath{
		Index: &model.IndexInfo{
			Tp:      ast.IndexTypeBtree,
			Columns: indexCols,
			Primary: true,
			Unique:  true,
		},
		Ranges:             ranger.FullRange(),
		IsCommonHandlePath: true,
	}
	prefix := *secondary
	prefix.Index = secondary.Index.Clone()
	prefix.Index.Columns[2].Length = 4

	t.Run("skyline filters paths before pruning", func(t *testing.T) {
		ctx := mock.NewContext()
		ctx.GetSessionVars().IsolationReadEngines[kv.TiKV] = struct{}{}
		tblInfo := &model.TableInfo{ID: 1, Name: ast.NewCIStr("skip_scan"), IsCommonHandle: true}
		hist := statistics.NewHistColl(tblInfo.ID, 120, 0, 0, 0)
		indexPath, tablePath := *secondary, *clustered
		indexPath.CountAfterAccess = 120
		tablePath.CountAfterAccess = 120
		tablePath.IdxCols, tablePath.IdxColLens = cols, lengths
		tablePath.IsSingleScan = true
		flashPath := tablePath
		flashPath.StoreType = kv.TiFlash
		emptyPath := indexPath
		emptyPath.Ranges = nil
		ds := (logicalop.DataSource{
			Table:            tables.MockTableFromMeta(tblInfo),
			TableInfo:        tblInfo,
			TableAsName:      &tblInfo.Name,
			CommonHandleCols: cols,
			CommonHandleLens: lengths,
			TableStats: &property.StatsInfo{
				RowCount:     120,
				StatsVersion: 1,
				HistColl:     hist,
				GroupNDVs: []property.GroupNDV{
					{Cols: []int64{groupCol.UniqueID}, NDV: 3},
					{Cols: []int64{groupCol.UniqueID, secondCol.UniqueID}, NDV: 12},
				},
			},
			StatisticTable: &statistics.Table{
				HistColl:              *hist,
				ColAndIdxExistenceMap: statistics.NewColAndIndexExistenceMapWithoutSize(),
			},
		}).Init(ctx, 0)
		ds.SetSchema(expression.NewSchema(cols...))
		ds.SetStats(ds.TableStats)
		ds.TblColHists = hist
		ds.PossibleAccessPaths = []*util.AccessPath{&emptyPath, &prefix, &flashPath, &indexPath, &tablePath}
		require.Len(t, skylinePruning(ds, strict), 2)
		candidates := skylinePruning(ds, withTarget)
		require.Len(t, candidates, 2)
		require.Same(t, indexPath.Index, candidates[0].path.Index)
		require.Same(t, tablePath.Index, candidates[1].path.Index)
		require.Same(t, &indexPath, candidates[0].path)
		require.Same(t, &tablePath, candidates[1].path)
		for _, candidate := range candidates {
			require.Equal(t, 1, candidate.skipScanPrefixColumnCount)
			require.Equal(t, 3.0, candidate.skipScanNDV)
		}
		candidates = skylinePruning(ds, twoColumnPrefix)
		require.Len(t, candidates, 2)
		for _, candidate := range candidates {
			require.Equal(t, 2, candidate.skipScanPrefixColumnCount)
			require.Equal(t, 12.0, candidate.skipScanNDV)
		}
		require.Empty(t, skylinePruning(ds, otherTarget))
		implicitTargetPath := indexPath.Clone()
		implicitTargetPath.Index.Columns = implicitTargetPath.Index.Columns[:2]
		reversedPath := indexPath.Clone()
		reversedPath.IdxCols = []*expression.Column{secondCol, groupCol, thirdCol}
		reversedPath.Index.Columns[0], reversedPath.Index.Columns[1] = reversedPath.Index.Columns[1], reversedPath.Index.Columns[0]
		gapPath := reversedPath.Clone()
		gapCol := &expression.Column{UniqueID: 4, ID: 4, RetType: retType}
		gapPath.IdxCols = []*expression.Column{secondCol, groupCol, gapCol, thirdCol}
		gapPath.IdxColLens = append(gapPath.IdxColLens, types.UnspecifiedLength)
		gapPath.Index.Columns = []*model.IndexColumn{
			indexCols[1], indexCols[0], {Offset: 3, Length: types.UnspecifiedLength}, indexCols[2],
		}
		wrongPrefix := indexPath.Clone()
		wrongPrefix.IdxCols = []*expression.Column{groupCol, thirdCol, secondCol}
		wrongPrefix.Index.Columns[1], wrongPrefix.Index.Columns[2] = wrongPrefix.Index.Columns[2], wrongPrefix.Index.Columns[1]
		for _, tc := range []struct {
			name                   string
			path                   *util.AccessPath
			prop                   *property.PhysicalProperty
			matched, ignoringOrder bool
		}{
			{"exact order", &indexPath, twoColumnPrefix, true, true},
			{"other order", reversedPath, twoColumnPrefix, false, true},
			{"exact reversed order", reversedPath, reversedPrefix, true, true},
			{"target separated by another key", gapPath, twoColumnPrefix, false, false},
			{"noncontiguous grouping prefix", wrongPrefix, twoColumnPrefix, false, false},
			{"implicit target", implicitTargetPath, twoColumnPrefix, false, false},
			{"missing leading key", &indexPath, otherGroup, false, false},
			{"clustered index", &tablePath, twoColumnPrefix, true, true},
			{"no target", &indexPath, strict, true, true},
		} {
			matched, ignoringOrder := matchesSkipScan(ds, tc.path, tc.prop)
			require.Equal(t, tc.matched, matched, tc.name)
			require.Equal(t, tc.ignoringOrder, ignoringOrder, tc.name)
		}
		ds.PossibleAccessPaths = []*util.AccessPath{reversedPath}
		groupedRanges := [][]*ranger.Range{reversedPath.Ranges}
		reversedPath.GroupedRanges = groupedRanges
		reversedPath.GroupByColIdxs = []int{0}
		candidates = skylinePruning(ds, reversedPrefix)
		require.Len(t, candidates, 1)
		require.Equal(t, 2, candidates[0].skipScanPrefixColumnCount)
		require.Equal(t, reversedPrefix.SortItems[0].Col, candidates[0].matchedSortCols[0])
		require.Same(t, reversedPath, candidates[0].path)
		require.Empty(t, reversedPath.GroupByColIdxs)
		require.Empty(t, reversedPath.GroupedRanges)
		reversedPath.GroupedRanges = groupedRanges
		reversedPath.GroupByColIdxs = []int{0}
		require.Empty(t, skylinePruning(ds, twoColumnPrefix))
		require.Empty(t, reversedPath.GroupByColIdxs)
		require.Empty(t, reversedPath.GroupedRanges)
		candidates = skylinePruning(ds, reversedPrefix)
		require.Len(t, candidates, 1)
		require.Equal(t, property.PropMatched, candidates[0].matchPropResult)
		require.Equal(t, []*expression.Column{secondCol, groupCol}, candidates[0].matchedSortCols)

		indexPath.Index = indexPath.Index.Clone()
		indexPath.Index.Name = ast.NewCIStr("hinted_idx")
		ds.SkipScanHint = indexPath.Index.Name.L
		paths := []*util.AccessPath{&tablePath, &indexPath, &prefix}
		ds.PossibleAccessPaths = paths
		require.True(t, ds.MarkSkipScanHintPath(paths))
		cloned := indexPath.Clone()
		require.True(t, cloned.ForceSkipScan)
		match, _ := matchProperty(ds, cloned, withTarget)
		require.Equal(t, property.PropMatched, match)
		withPartialOrder := withTarget.CloneEssentialFields()
		withPartialOrder.SkipScanInfo = withTarget.SkipScanInfo
		withPartialOrder.PartialOrderInfo = &property.PartialOrderInfo{SortItems: []*property.SortItem{{Col: thirdCol}}}
		for _, path := range []*util.AccessPath{cloned, &tablePath} {
			match, _ := matchProperty(ds, path, withPartialOrder)
			require.Equal(t, property.PropMatched, match)
		}
		require.True(t, freshAccessPath(&indexPath).ForceSkipScan)
		hinted := skylinePruning(ds, withTarget)
		require.Len(t, hinted, 1)
		require.Same(t, indexPath.Index, hinted[0].path.Index)
		require.True(t, hinted[0].skipScanHinted)
		require.Equal(t, []*util.AccessPath{&tablePath, &indexPath, &prefix}, ds.PossibleAccessPaths)

		request := withTarget.CloneEssentialFields()
		request.SkipScanInfo = withTarget.SkipScanInfo
		request.ExpectedCnt = ds.TableStats.RowCount
		indexPath.GroupedRanges = [][]*ranger.Range{indexPath.Ranges}
		indexPath.GroupByColIdxs = []int{0}
		best, err := physicalop.FindBestTask(ds, request)
		require.NoError(t, err)
		require.False(t, best.Invalid())
		scan := best.Plan().(*physicalop.PhysicalIndexScan)
		require.Same(t, indexPath.Index, scan.Index)
		require.True(t, scan.SkipScanHinted)
		require.Empty(t, scan.GroupedRanges)
		require.Empty(t, scan.GroupByColIdxs)
		require.Empty(t, indexPath.GroupedRanges)
		require.Empty(t, indexPath.GroupByColIdxs)

		stmtCtx := ctx.GetSessionVars().StmtCtx
		require.Empty(t, stmtCtx.GetWarnings())

		t.Run("early rejection warns once for a bound hint", func(t *testing.T) {
			statsVersion := ds.TableStats.StatsVersion
			t.Cleanup(func() {
				ds.AllConds = nil
				indexPath.ForceSkipScan = true
				ds.TableStats.StatsVersion = statsVersion
				stmtCtx.SetWarnings(nil)
			})
			ds.AllConds = []expression.Expression{expression.NewOne()}
			for range 2 {
				require.Empty(t, skylinePruning(ds, withTarget))
			}
			require.Len(t, stmtCtx.GetWarnings(), 1)
			require.ErrorContains(t, stmtCtx.GetWarnings()[0].Err, "is inapplicable because the query does not meet the Skip Scan requirements")

			stmtCtx.SetWarnings(nil)
			indexPath.ForceSkipScan = false
			require.Empty(t, skylinePruning(ds, withTarget))
			require.Empty(t, stmtCtx.GetWarnings())
			indexPath.ForceSkipScan = true
			ds.AllConds = nil

			ds.TableStats.StatsVersion = statistics.PseudoVersion
			for range 2 {
				require.Empty(t, skylinePruning(ds, withTarget))
			}
			require.Len(t, stmtCtx.GetWarnings(), 1)
			require.ErrorContains(t, stmtCtx.GetWarnings()[0].Err, "is inapplicable because statistics for the grouping columns are unavailable")
		})

		flash := withTarget.CloneEssentialFields()
		flash.SkipScanInfo = withTarget.SkipScanInfo
		flash.TaskTp = property.MppTaskType
		require.Empty(t, skylinePruning(ds, flash))
		require.Len(t, stmtCtx.GetWarnings(), 1)
		require.ErrorContains(t, stmtCtx.GetWarnings()[0].Err, "is inapplicable because the query does not meet the Skip Scan requirements")
		stmtCtx.SetWarnings(nil)

		require.Empty(t, skylinePruning(ds, reversedPrefix))
		require.Empty(t, stmtCtx.GetWarnings(), "the hinted index can match another grouping order")

		indexPath.ForceNoKeepOrder = true
		candidates = skylinePruning(ds, withTarget)
		require.Len(t, candidates, 1)
		require.Same(t, tablePath.Index, candidates[0].path.Index)
		require.False(t, candidates[0].skipScanHinted)
		indexPath.ForceNoKeepOrder = false
		stmtCtx.SetWarnings(nil)
		require.Empty(t, skylinePruning(ds, otherTarget))
		warnings := stmtCtx.GetWarnings()
		require.Len(t, warnings, 1)
		require.ErrorContains(t, warnings[0].Err, "skip_scan is inapplicable because the index cannot match the skip scan query pattern")

		ds.PossibleAccessPaths = []*util.AccessPath{&indexPath}
		ordinary := skylinePruning(ds, &property.PhysicalProperty{TaskTp: property.RootTaskType})
		require.Len(t, ordinary, 1)
		require.False(t, ordinary[0].skipScanHinted)
		require.Zero(t, ordinary[0].skipScanPrefixColumnCount)

		indexPath.ForceSkipScan = false
		tablePath.Index = tablePath.Index.Clone()
		tablePath.Index.Name = ast.NewCIStr("PRIMARY")
		ds.SkipScanHint = tablePath.Index.Name.L
		ds.PossibleAccessPaths = []*util.AccessPath{&indexPath, &tablePath}
		require.True(t, ds.MarkSkipScanHintPath(ds.PossibleAccessPaths))
		hinted = skylinePruning(ds, withTarget)
		require.Len(t, hinted, 1)
		require.Same(t, tablePath.Index, hinted[0].path.Index)
		require.True(t, hinted[0].skipScanHinted)

		t.Run("honor hint without estimated row reduction", func(t *testing.T) {
			fallbackPath := indexPath.Clone()
			fallbackPath.Index.Name = ast.NewCIStr("fallback_idx")
			// The hinted path matches even though its scan estimate equals the prefix NDV.
			indexPath.CountAfterAccess = 3
			ds.SkipScanHint = indexPath.Index.Name.L
			ds.PossibleAccessPaths = []*util.AccessPath{&indexPath, fallbackPath}
			require.True(t, ds.MarkSkipScanHintPath(ds.PossibleAccessPaths))
			prop := withTarget.CloneEssentialFields()
			prop.SkipScanInfo = withTarget.SkipScanInfo
			prop.ExpectedCnt = ds.TableStats.RowCount + 1
			candidates := skylinePruning(ds, prop)
			require.Len(t, candidates, 1)
			require.Same(t, indexPath.Index, candidates[0].path.Index)
			require.Equal(t, indexPath.CountAfterAccess, candidates[0].skipScanNDV)
			require.True(t, candidates[0].skipScanHinted)

			best, err := physicalop.FindBestTask(ds, prop)
			require.NoError(t, err)
			require.False(t, best.Invalid())
			scan := best.Plan().(*physicalop.PhysicalIndexScan)
			require.Same(t, indexPath.Index, scan.Index)
			require.True(t, scan.SkipScan)
			require.True(t, scan.SkipScanHinted)
		})

		ds.SkipScanHint = ""
		ds.PossibleAccessPaths = []*util.AccessPath{&emptyPath, &prefix, &flashPath}
		require.Empty(t, skylinePruning(ds, withTarget))
	})

	t.Run("constant false produces a table dual", func(t *testing.T) {
		ctx := mock.NewContext()
		ds := (logicalop.DataSource{PushedDownConds: []expression.Expression{expression.NewZero()}}).Init(ctx, 0)
		ds.SetSchema(expression.NewSchema(groupCol))
		ds.SetStats(&property.StatsInfo{})
		rootProp := strict.CloneEssentialFields()
		rootProp.TaskTp = property.RootTaskType
		rootProp.SkipScanInfo = strict.SkipScanInfo
		task, err := physicalop.FindBestTask(ds, rootProp)
		require.NoError(t, err)
		require.IsType(t, &physicalop.PhysicalTableDual{}, task.Plan())
	})

	ctx := mock.NewContext()
	projection := (logicalop.LogicalProjection{Exprs: []expression.Expression{secondCol, thirdCol}}).Init(ctx, 0)
	projection.SetSchema(expression.NewSchema(groupCol, secondCol))
	t.Run("projection missing sort column", func(t *testing.T) {
		missing := strict.CloneEssentialFields()
		missing.SkipScanInfo = strict.SkipScanInfo
		missing.SortItems = []property.SortItem{{Col: thirdCol}}
		_, ok := projection.TryToGetChildProp(missing)
		require.False(t, ok)
	})
	groupingChild, ok := projection.TryToGetChildProp(strict)
	require.True(t, ok)
	require.Equal(t, []property.SortItem{{Col: secondCol}}, groupingChild.SortItems)
	require.Same(t, strict.SkipScanInfo, groupingChild.SkipScanInfo)
	mapped, ok := projection.TryToGetChildProp(descendingTarget)
	require.True(t, ok)
	require.Equal(t, []property.SortItem{{Col: secondCol, Desc: true}}, mapped.SortItems)
	require.Equal(t, thirdCol, mapped.SkipScanInfo.TargetCol)
	require.Equal(t, groupCol, descendingTarget.SortItems[0].Col)
	require.Equal(t, secondCol, descendingTarget.SkipScanInfo.TargetCol)
	t.Run("cop projection preserves skip scan", func(t *testing.T) {
		ctx.Store = &mock.Store{Client: &mock.Client{}}
		ctx.GetSessionVars().AllowProjectionPushDown = true
		child := (logicalop.DataSource{}).Init(ctx, 0)
		child.SetSchema(expression.NewSchema(cols...))
		projection.SetChildren(child)
		projection.SetStats(&property.StatsInfo{RowCount: 1})
		root := descendingTarget.CloneEssentialFields()
		root.TaskTp = property.RootTaskType
		root.SkipScanInfo = descendingTarget.SkipScanInfo
		plans, _, err := physicalop.ExhaustPhysicalPlans4LogicalProjection(projection, root)
		require.NoError(t, err)
		require.Len(t, plans, 2)
		cop := plans[1].GetChildReqProps(0)
		require.Equal(t, property.CopSingleReadTaskType, cop.TaskTp)
		require.Equal(t, mapped.SortItems, cop.SortItems)
		require.Equal(t, mapped.SkipScanInfo, cop.SkipScanInfo)
	})
	_, ok = projection.TryToGetChildProp(otherTarget)
	require.False(t, ok)
	projection.Exprs[0] = &expression.Constant{RetType: retType}
	_, ok = projection.TryToGetChildProp(strict)
	require.False(t, ok)
	selection := (logicalop.LogicalSelection{}).Init(ctx, 0)
	task, err := physicalop.FindBestTask(selection, strict)
	require.NoError(t, err)
	require.True(t, task.Invalid())

	stats := &property.StatsInfo{RowCount: 100, ColNDVs: map[int64]float64{1: 5, 2: 50}}
	scan := (&physicalop.PhysicalIndexScan{}).Init(ctx, 0)
	scan.SetStats(stats)
	setSkipScanRows(scan, 5)
	require.Equal(t, float64(5), scan.StatsCount())
	require.Equal(t, map[int64]float64{1: 5, 2: 5}, scan.StatsInfo().ColNDVs)
	require.Equal(t, float64(100), stats.RowCount)
	require.Equal(t, float64(50), stats.ColNDVs[2])

	rootProp := strict.CloneEssentialFields()
	rootProp.TaskTp = property.RootTaskType
	rootProp.SkipScanInfo = strict.SkipScanInfo
	rootScan := &physicalop.RootTask{}
	rootScan.SetPlan(scan)
	rootProjection := (physicalop.PhysicalProjection{}).Init(ctx, stats, 0, rootProp)
	cloned, err := rootProjection.Clone(ctx)
	require.NoError(t, err)
	require.True(t, cloned.(*physicalop.PhysicalProjection).RequiresSkipScan())
	rootTask := rootProjection.Attach2Task(rootScan)
	require.Equal(t, scan.StatsCount(), rootProjection.StatsCount())
	scan.SkipScan = true
	require.False(t, applyLogicalHintVarEigen(projection, rootProjection, nil, rootTask))
	scan.SkipScanHinted = true
	require.True(t, applyLogicalHintVarEigen(projection, rootProjection, nil, rootTask))

	t.Run("same access path competes on cost", func(t *testing.T) {
		ctx := mock.NewContext()
		ctx.Store = &mock.Store{Client: &mock.Client{}}
		ctx.GetSessionVars().CostModelVersion = modelVer1
		table := &model.TableInfo{ID: 1}
		index := &model.IndexInfo{ID: 1}
		schema := expression.NewSchema(groupCol)
		ds := (logicalop.DataSource{TableInfo: table}).Init(ctx, 0)
		groups := []expression.Expression{groupCol}
		agg := (logicalop.LogicalAggregation{GroupByItems: groups}).Init(ctx, 0)
		agg.SetChildren(ds)

		// Cache tasks for the exact same access path with controlled costs.
		// Enumerate the strict candidate first to exercise the former pruning.
		for _, skipWins := range []bool{false, true} {
			var candidates []base.PhysicalPlan
			for _, req := range []*property.PhysicalProperty{strict, normal} {
				skip := req.SkipScanInfo != nil
				scan := physicalop.PhysicalIndexScan{
					Table: table, Index: index, KeepOrder: true, SkipScan: skip,
					Ranges: ranger.FullRange(), TblColHists: &statistics.HistColl{},
				}.Init(ctx, 0)
				scan.SetSchema(schema)
				scan.SetStats(&property.StatsInfo{RowCount: 5})
				scan.PlanCostInit = true
				scan.PlanCost = 1
				if skip != skipWins {
					scan.PlanCost = 10000
				}
				ds.StoreTask(req, &physicalop.CopTask{IndexPlan: scan, KeepOrder: true, SkipScan: skip})
				candidate := physicalop.BasePhysicalAgg{GroupByItems: groups}
				candidates = append(candidates, candidate.InitForStream(ctx, scan.StatsInfo(), 0, schema, req))
			}
			root := &property.PhysicalProperty{TaskTp: property.RootTaskType, SortItems: normal.SortItems}
			best, _, err := enumeratePhysicalPlans4TaskHelper(agg, candidates, root, false)
			require.NoError(t, err)
			require.False(t, best.Invalid())
			reader := best.Plan().Children()[0].(*physicalop.PhysicalIndexReader)
			require.Equal(t, skipWins, reader.IndexPlans[0].(*physicalop.PhysicalIndexScan).SkipScan)
		}
	})

	t.Run("table skip scan cost uses operator cardinality", func(t *testing.T) {
		ctx := mock.NewContext()
		ctx.GetSessionVars().CostModelVersion = modelVer2
		ctx.GetSessionVars().StmtCtx.SetIndexForce()
		normal := physicalop.PhysicalTableScan{
			Table:       &model.TableInfo{},
			TblCols:     []*expression.Column{groupCol},
			Ranges:      ranger.FullRange(),
			TblColHists: statistics.NewHistColl(0, 5000, 0, 0, 0),
		}.Init(ctx, 0)
		normal.SetStats(&property.StatsInfo{RowCount: 5})
		skip := physicalop.PhysicalTableScan{
			Table:                     normal.Table,
			TblCols:                   normal.TblCols,
			Ranges:                    normal.Ranges,
			TblColHists:               normal.TblColHists,
			SkipScan:                  true,
			SkipScanPrefixColumnCount: 1,
		}.Init(ctx, 0)
		skip.SetStats(&property.StatsInfo{RowCount: 5000})
		setSkipScanRows(skip, normal.StatsCount())

		cost := func(scan *physicalop.PhysicalTableScan) float64 {
			t.Helper()
			result, invalid, err := getTaskPlanCost(&physicalop.CopTask{TablePlan: scan, IndexPlanFinished: true})
			require.NoError(t, err)
			require.False(t, invalid)
			return result
		}
		require.Equal(t, cost(normal), cost(skip))
	})

	t.Run("skip scan uses the same low estimate penalty", func(t *testing.T) {
		ctx := mock.NewContext()
		ctx.GetSessionVars().SetAllowPreferRangeScan(true)
		hists := statistics.NewHistColl(0, 5000, 10, 1, 0)
		hists.SetCol(secondCol.ID, &statistics.Column{
			Histogram:         *statistics.NewHistogram(secondCol.ID, 0, 5000, 0, retType, 0, 0),
			StatsLoadedStatus: statistics.NewStatsFullLoadStatus(),
		})
		scan := physicalop.PhysicalTableScan{TblColHists: hists}.Init(ctx, 0)
		penalty := getTableScanPenalty(scan, 5)
		require.Positive(t, penalty)
		scan.SkipScan = true
		require.Equal(t, penalty, getTableScanPenalty(scan, 5))
	})
}

func TestMPPProjectionPreservesHashKeys(t *testing.T) {
	ctx := mock.NewContext()
	ctx.Store = &mock.Store{Client: &mock.Client{}}
	fieldType := types.NewFieldType(mysql.TypeVarchar)
	a := &expression.Column{UniqueID: 1, RetType: fieldType}
	b := &expression.Column{UniqueID: 2, RetType: fieldType}
	alias := &expression.Column{UniqueID: 3, RetType: fieldType}
	keys := []*property.MPPPartitionColumn{
		{Col: a, CollateID: mysql.UTF8MB4DefaultCollationID},
		{Col: b, CollateID: mysql.BinaryDefaultCollationID},
	}
	required := &property.PhysicalProperty{
		TaskTp:           property.MppTaskType,
		MPPPartitionTp:   property.HashType,
		MPPPartitionCols: keys,
	}
	scan := (physicalop.PhysicalTableScan{}).Init(ctx, 0)
	scan.SetSchema(expression.NewSchema(a, b))
	child := physicalop.NewMppTask(scan, property.HashType, keys, nil)

	for _, tc := range []struct {
		name      string
		exprs     []expression.Expression
		schema    *expression.Schema
		parentKey *expression.Column
		preserves bool
	}{
		{"reordered", []expression.Expression{b, a}, expression.NewSchema(b, a), b, true},
		{"renamed", []expression.Expression{a, b}, expression.NewSchema(a, alias), alias, false},
		{"pruned", []expression.Expression{a}, expression.NewSchema(a), b, false},
		{"replaced", []expression.Expression{a, a}, expression.NewSchema(a, b), b, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logical := (logicalop.LogicalProjection{Exprs: tc.exprs}).Init(ctx, 0)
			logical.SetSchema(tc.schema)
			parentProp := required.CloneEssentialFields()
			parentProp.MPPPartitionCols = []*property.MPPPartitionColumn{
				keys[0], {Col: tc.parentKey, CollateID: keys[1].CollateID},
			}
			_, ok := logical.TryToGetChildProp(parentProp)
			require.Equal(t, tc.preserves, ok)

			project := func(prop *property.PhysicalProperty) base.Task {
				p := (physicalop.PhysicalProjection{Exprs: tc.exprs}).Init(ctx, nil, 0, prop)
				p.SetSchema(tc.schema)
				return p.Attach2Task(child)
			}
			mpp := project(&property.PhysicalProperty{TaskTp: property.MppTaskType}).(*physicalop.MppTask)
			if tc.preserves {
				require.Equal(t, property.HashType, mpp.GetPartitionType())
				require.Equal(t, keys, mpp.GetHashCols())
			} else {
				require.Equal(t, property.AnyType, mpp.GetPartitionType())
				require.Empty(t, mpp.GetHashCols())
				require.True(t, project(required).Invalid())
			}
			require.Equal(t, keys, child.GetHashCols())
		})
	}
}

func TestMPPExpandPreservesHashKeys(t *testing.T) {
	ctx := mock.NewContext()
	tp := types.NewFieldType(mysql.TypeLong)
	a := &expression.Column{UniqueID: 1, RetType: tp}
	b := &expression.Column{UniqueID: 2, RetType: tp}
	scan := (physicalop.PhysicalTableScan{}).Init(ctx, 0)
	scan.SetSchema(expression.NewSchema(a, b))
	keys := []*property.MPPPartitionColumn{{Col: a}, {Col: b}}
	child := physicalop.NewMppTask(scan, property.HashType, keys, nil)

	expandWith := func(secondLevelB expression.Expression) *physicalop.MppTask {
		expand := (physicalop.PhysicalExpand{
			LevelExprs: [][]expression.Expression{{a, b}, {a, secondLevelB}},
		}).Init(ctx, nil, 0)
		expand.SetSchema(scan.Schema().Clone())
		return expand.Attach2Task(child).(*physicalop.MppTask)
	}

	preserved := expandWith(b)
	require.Equal(t, property.HashType, preserved.GetPartitionType())
	require.Equal(t, keys, preserved.GetHashCols())

	nulled := expandWith(expression.NewNullWithFieldType(tp))
	require.Equal(t, property.AnyType, nulled.GetPartitionType())
	require.Empty(t, nulled.GetHashCols())
}

func TestPhysicalUnionScanAttach2Task(t *testing.T) {
	ctx := mock.NewContext()
	col, cst := &expression.Column{RetType: types.NewFieldType(mysql.TypeString)}, &expression.Constant{RetType: types.NewFieldType(mysql.TypeLonglong)}
	stats := &property.StatsInfo{RowCount: 1000}
	schema := expression.NewSchema(col)
	tblInfo := &model.TableInfo{}

	// table scan
	tableScan := &physicalop.PhysicalTableScan{
		AccessCondition: []expression.Expression{col, cst},
		Table:           tblInfo,
	}
	tableScan = tableScan.Init(ctx, 0)
	tableScan.SetSchema(schema)

	// table reader
	tableReader := &physicalop.PhysicalTableReader{
		TablePlan:  tableScan,
		TablePlans: []base.PhysicalPlan{tableScan},
		StoreType:  kv.TiKV,
	}
	tableReader = tableReader.Init(ctx, 0)
	tableReader.SetSchema(schema)

	// selection
	sel := &physicalop.PhysicalSelection{Conditions: []expression.Expression{col, cst}}
	sel = sel.Init(ctx, stats, 0)

	// projection
	proj := &physicalop.PhysicalProjection{Exprs: []expression.Expression{col}}
	proj = proj.Init(ctx, stats, 0)
	proj.SetSchema(schema)

	// wrap as pointer p
	sel.SetChildren(proj)
	proj.SetChildren(tableReader)

	task := &physicalop.RootTask{}
	task.SetPlan(sel)
	// mock a union-scan and attach to task.
	unionScan := &physicalop.PhysicalUnionScan{Conditions: []expression.Expression{col, cst}}
	unionScan.Attach2Task(task)

	// assert the child task's p is unchanged.
	require.Equal(t, task.Plan(), sel)
	require.Equal(t, task.Plan().Children()[0], proj)
	require.Equal(t, task.Plan().Children()[0].Children()[0], tableReader)
	require.Equal(t, task.Plan().Children()[0].Children()[0].(*physicalop.PhysicalTableReader).TablePlans[0], tableScan)

	task2 := &physicalop.RootTask{}
	task2.SetPlan(proj)
	// mock a union-scan and attach to task.
	unionScan2 := &physicalop.PhysicalUnionScan{Conditions: []expression.Expression{col, cst}}
	unionScan2.Self = unionScan2
	unionScan2.Attach2Task(task2)

	// assert the child task's p is unchanged.
	require.Equal(t, task2.Plan(), proj)
	require.Equal(t, task2.Plan().Children()[0], tableReader)
	require.Equal(t, task2.Plan().Children()[0].(*physicalop.PhysicalTableReader).TablePlans[0], tableScan)
}
