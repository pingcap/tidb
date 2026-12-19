// Copyright 2017 PingCAP, Inc.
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
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/cardinality"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/cost"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/core/stats"
	"github.com/pingcap/tidb/pkg/planner/mview"
	"github.com/pingcap/tidb/pkg/planner/property"
	"github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/sessionctx/stmtctx"
	"github.com/pingcap/tidb/pkg/statistics"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/collate"
	h "github.com/pingcap/tidb/pkg/util/hint"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/ranger"
	rangerctx "github.com/pingcap/tidb/pkg/util/ranger/context"
	"go.uber.org/zap"
)

// RecursiveDeriveStats4Test is a exporter just for test.
func RecursiveDeriveStats4Test(p base.LogicalPlan) (*property.StatsInfo, bool, error) {
	return p.RecursiveDeriveStats(nil)
}

// GetStats4Test is a exporter just for test.
func GetStats4Test(p base.LogicalPlan) *property.StatsInfo {
	return p.StatsInfo()
}

func deriveStats4LogicalTableScan(lp base.LogicalPlan) (_ *property.StatsInfo, _ bool, err error) {
	ts := lp.(*logicalop.LogicalTableScan)
	initStats(ts.Source)
	ts.SetStats(deriveStatsByFilter(ts.Source, ts.AccessConds, nil))
	// ts.Handle could be nil if PK is Handle, and PK column has been pruned.
	// TODO: support clustered index.
	if ts.HandleCols != nil {
		// TODO: restrict mem usage of table ranges.
		ts.Ranges, _, _, err = ranger.BuildTableRange(ts.AccessConds, ts.SCtx().GetRangerCtx(), ts.HandleCols.GetCol(0).RetType, 0)
	} else {
		isUnsigned := false
		if ts.Source.TableInfo.PKIsHandle {
			if pkColInfo := ts.Source.TableInfo.GetPkColInfo(); pkColInfo != nil {
				isUnsigned = mysql.HasUnsignedFlag(pkColInfo.GetFlag())
			}
		}
		ts.Ranges = ranger.FullIntRange(isUnsigned)
	}
	if err != nil {
		return nil, false, err
	}
	return ts.StatsInfo(), true, nil
}

func deriveStats4LogicalIndexScan(lp base.LogicalPlan, selfSchema *expression.Schema) (*property.StatsInfo, bool, error) {
	is := lp.(*logicalop.LogicalIndexScan)
	initStats(is.Source)
	is.SetStats(deriveStatsByFilter(is.Source, is.AccessConds, nil))
	if len(is.AccessConds) == 0 {
		is.Ranges = ranger.FullRange()
	}
	is.IdxCols, is.IdxColLens, is.FullIdxCols, is.FullIdxColLens =
		util.IndexInfo2Cols(is.Columns, selfSchema.Columns, is.Index)
	if !is.Index.Unique && !is.Index.Primary && len(is.Index.Columns) == len(is.IdxCols) {
		handleCol := is.GetPKIsHandleCol(selfSchema)
		if handleCol != nil && !mysql.HasUnsignedFlag(handleCol.RetType.GetFlag()) {
			is.IdxCols = append(is.IdxCols, handleCol)
			is.IdxColLens = append(is.IdxColLens, types.UnspecifiedLength)
		}
	}
	return is.StatsInfo(), true, nil
}

// deriveStats4DataSource initialize or derive the stats property for type of DataSource plan.
// It returns the stats, a bool value indicating whether the stats is changed and an error.
// The ds.stats represent the stats after applying all pushed down conditions
//
//	(include all predicates which directly infer the range or predicates that require additional selection execution).
//
// So the ds.stats.rowcount is the output rowcount of ds after applying all pushed down conditions,
//
//	it's not equal to the rowcount after applying only the access conditions and also not equal to the ds.TableStats.RowCount.
//
// The ds.TableStats.RowCount >= ds.stats.RowCount >= ds.stats.CountAfterAccess
func deriveStats4DataSource(lp base.LogicalPlan) (*property.StatsInfo, bool, error) {
	ds := lp.(*logicalop.DataSource)
	hasFTSPushDown := ds.FTSQueryInfo() != nil
	if ds.StatsInfo() != nil {
		return ds.StatsInfo(), false, nil
	}
	initStats(ds)
	if ds.StatsInfo() != nil {
		// Just reload the GroupNDVs.
		selectivity := ds.StatsInfo().RowCount / ds.TableStats.RowCount
		ds.SetStats(setNDVsOfReducedKeys(ds, ds.TableStats.Scale(lp.SCtx().GetSessionVars(), selectivity)))
		return ds.StatsInfo(), false, nil
	}
	// two preprocess here.
	// 1: PushDownNot here can convert query 'not (a != 1)' to 'a = 1'.
	// 2: EliminateNoPrecisionCast here can convert query 'cast(c<int> as bigint) = 1' to 'c = 1' to leverage access range.
	exprCtx := ds.SCtx().GetExprCtx()
	for i, expr := range ds.PushedDownConds {
		ds.PushedDownConds[i] = expression.EliminateNoPrecisionLossCast(exprCtx, expr)
	}
	ds.CheckPartialIndexes()
	filledPaths := ds.AllPossibleAccessPaths
	selectivityConds := ds.PushedDownConds
	if hasFTSPushDown {
		path := ds.PossibleAccessPaths[0]
		for i, cond := range path.AccessConds {
			path.AccessConds[i] = expression.EliminateNoPrecisionLossCast(exprCtx, cond)
		}
		selectivityConds = ftsSelectivityConds(selectivityConds)
		// The FTS path's Index/AccessConds describe inverted access, not a
		// B-tree statistics path. Let selectivity derive ordinary column and
		// primary-index ranges directly from the logical predicates.
		filledPaths = nil
	} else {
		for _, path := range filledPaths {
			if path.IsTablePath() {
				continue
			}
			if err := fillIndexPath(ds, path, ds.PushedDownConds); err != nil {
				return nil, false, err
			}
		}
	}
	// TODO: Can we move ds.deriveStatsByFilter after pruning by heuristics? In this way some computation can be avoided
	// when ds.PossibleAccessPaths are pruned.
	ds.SetStats(setNDVsOfReducedKeys(ds, deriveStatsByFilter(ds, selectivityConds, filledPaths)))
	if hasFTSPushDown {
		path := ds.PossibleAccessPaths[0]
		if err := deriveFullTextIndexStats(ds, path); err != nil {
			return nil, false, err
		}
	} else {
		if err := derivePathStatsAndTryHeuristics(ds); err != nil {
			return nil, false, err
		}
		// Index merge paths are generated only from ordinary candidate paths.
		if err := generateIndexMergePath(ds); err != nil {
			return nil, false, err
		}
	}
	indexForce := false
	ds.AccessPathMinSelectivity, indexForce = getGeneralAttributesFromPaths(ds.PossibleAccessPaths, float64(ds.TblColHists.RealtimeCount))
	if indexForce {
		ds.SCtx().GetSessionVars().StmtCtx.SetIndexForce()
	}

	return ds.StatsInfo(), true, nil
}

// ftsSelectivityConds preserves the existing unknown selectivity of an FTS
// search, while keeping ordinary SQL predicates visible to the estimator even
// when the columnar index executes them. It does not alter the logical predicates.
func ftsSelectivityConds(conds []expression.Expression) []expression.Expression {
	result := make([]expression.Expression, 0, len(conds))
	for _, cond := range conds {
		if !expression.ContainsFullTextSearchFn(cond) {
			result = append(result, cond)
		}
	}
	return result
}

// deriveFullTextIndexStats estimates the single access stage: handle bounds
// and inverted retrieval jointly produce candidates, before scalar rechecks.
func deriveFullTextIndexStats(ds *logicalop.DataSource, path *util.AccessPath) error {
	handle, err := ds.BuildHandleRanges()
	if err != nil {
		return err
	}
	path.Ranges = handle.Ranges
	handleCount := statistics.RowEstimate{Est: float64(ds.StatisticTable.RealtimeCount)}
	if ds.TableInfo.IsCommonHandle {
		primary := ds.TableInfo.GetPrimaryKey()
		cols, _, _, _ := util.IndexInfo2Cols(ds.Columns, ds.Schema().Columns, primary)
		if len(handle.AccessConds) > 0 {
			handleCount, err = cardinality.GetRowCountByIndexRanges(ds.SCtx(), ds.TableStats.HistColl, primary.ID, handle.Ranges, cols)
		}
		// Correlated access extends the constant prefix. Keep the same
		// conditional-NDV estimate as ordinary common-handle scans.
		hasCorrelatedAccess := slices.ContainsFunc(handle.AccessConds, func(cond expression.Expression) bool {
			return len(expression.ExtractCorColumns(cond)) > 0
		})
		if hasCorrelatedAccess {
			before := handleCount.Est
			if ds.StatisticTable.Pseudo {
				handleCount.Est = cardinality.PseudoAvgCountPerValue(ds.StatisticTable)
			} else {
				selectivity := before / float64(ds.StatisticTable.RealtimeCount)
				for i := handle.EqOrInCount; i < len(handle.AccessConds) && i < len(cols); i++ {
					ndv := max(1, cardinality.EstimateColumnNDV(ds.StatisticTable, cols[i].ID)*selectivity)
					handleCount.Est /= ndv
				}
			}
			if before > 0 {
				handleCount.MinEst *= handleCount.Est / before
				handleCount.MaxEst *= handleCount.Est / before
			} else {
				handleCount.MinEst, handleCount.MaxEst = handleCount.Est, handleCount.Est
			}
		}
	} else if len(handle.AccessConds) > 0 || ds.Table.GetPartitionedTable() != nil {
		if len(handle.AccessConds) > 0 && len(expression.ExtractCorColumns(handle.AccessConds[0])) > 0 {
			handleCount.Est = 1
		} else {
			id := int64(model.ExtraHandleID)
			if ds.TableInfo.PKIsHandle {
				id = ds.TableInfo.GetPkColInfo().ID
			}
			handleCount, err = cardinality.GetRowCountByColumnRanges(ds.SCtx(), &ds.StatisticTable.HistColl, id, handle.Ranges, true)
		}
	}
	if err != nil {
		return err
	}
	path.CountAfterAccess = handleCount.Est
	path.MinCountAfterAccess, path.MaxCountAfterAccess = handleCount.MinEst, handleCount.MaxEst
	adjustCountAfterAccess(ds, path)
	// Access predicates can constrain both representations. Estimate their
	// union once, using the handle estimate only as an intermediate bound.
	if indexConds := ftsSelectivityConds(path.AccessConds); len(indexConds) > 0 {
		conds := expression.RemoveDupExprs(append(slices.Clone(handle.AccessConds), indexConds...))
		count := deriveStatsByFilter(ds, conds, nil).RowCount
		before := path.CountAfterAccess
		path.CountAfterAccess = max(ds.StatsInfo().RowCount, min(before, count))
		if before > 0 {
			path.MinCountAfterAccess *= path.CountAfterAccess / before
			path.MaxCountAfterAccess *= path.CountAfterAccess / before
		}
	}
	// The inverted library has no additional selection after access.
	path.CountAfterIndex = path.CountAfterAccess
	path.IndexFilters = nil
	path.TableFilters = nil
	for _, cond := range handle.RemainedConds {
		if !slices.ContainsFunc(path.AccessConds, func(indexCond expression.Expression) bool {
			return indexCond.Equal(ds.SCtx().GetExprCtx().GetEvalCtx(), cond)
		}) {
			path.TableFilters = append(path.TableFilters, cond)
		}
	}
	path.IsSingleScan = true
	return nil
}

func fillIndexPath(ds *logicalop.DataSource, path *util.AccessPath, conds []expression.Expression) error {
	path.Ranges = ranger.FullRange()
	path.CountAfterAccess = float64(ds.StatisticTable.RealtimeCount)
	path.MinCountAfterAccess = 0
	path.MaxCountAfterAccess = 0
	path.IdxCols, path.IdxColLens, path.FullIdxCols, path.FullIdxColLens =
		util.IndexInfo2Cols(ds.Columns, ds.Schema().Columns, path.Index)
	// Append the clustered-handle columns TiKV stores in a non-unique secondary index's
	// key so ranger can turn predicates on them into scan ranges. The same layout is used
	// by index pruning via ds.HandleColsToAppend (see rule_prune_indexes.go).
	if appendCols, appendLens := ds.HandleColsToAppend(path, path.IdxCols); len(appendCols) > 0 {
		path.FullIdxCols = append(path.FullIdxCols, appendCols...)
		path.FullIdxColLens = append(path.FullIdxColLens, appendLens...)
		path.IdxCols = append(path.IdxCols, appendCols...)
		path.IdxColLens = append(path.IdxColLens, appendLens...)
		// Also updates the map that maps the index id to its prefix column ids.
		if len(ds.TableStats.HistColl.Idx2ColUniqueIDs[path.Index.ID]) == len(path.Index.Columns) {
			for _, col := range appendCols {
				ds.TableStats.HistColl.Idx2ColUniqueIDs[path.Index.ID] =
					append(ds.TableStats.HistColl.Idx2ColUniqueIDs[path.Index.ID], col.UniqueID)
			}
		}
	}
	err := detachCondAndBuildRangeForPath(ds.SCtx(), path, conds, ds.TableStats.HistColl, path.Index)
	return err
}

// pathRangesIncludeAppendedHandle reports whether the ranges of a non-unique index path
// extend past the declared index columns into the appended handle columns.
func pathRangesIncludeAppendedHandle(path *util.AccessPath) bool {
	if path.Index == nil || len(path.IdxCols) <= len(path.Index.Columns) {
		return false
	}
	for _, ran := range path.Ranges {
		if len(ran.LowVal) > len(path.Index.Columns) || len(ran.HighVal) > len(path.Index.Columns) {
			return true
		}
	}
	return false
}

// adjustCountAfterAccess adjusts the CountAfterAccess when it's less than the estimated table row count.
func adjustCountAfterAccess(ds *logicalop.DataSource, path *util.AccessPath) {
	// If the `CountAfterAccess` is less than `stats.RowCount`, it means that paths were estimated using
	// different assumptions regarding individual or compound selectivity estimates.
	// We prefer the `stats.RowCount` to provide consistency in estimation across all paths.
	// Add an arbitrary tolerance factor to account for comparison with floating point
	if (path.CountAfterAccess + cost.ToleranceFactor) < ds.StatsInfo().RowCount {
		// When the ranges include the appended handle columns, the handle predicates were
		// credited with deliberately damped exponential backoff, so falling below the
		// independence-leaning stats.RowCount is expected rather than a sign of
		// inconsistent assumptions. Align to stats.RowCount without the SelectionFactor
		// penalty so the credited path is not made more expensive than an uncredited one.
		if pathRangesIncludeAppendedHandle(path) {
			if path.MinCountAfterAccess > 0 {
				path.MinCountAfterAccess = min(path.MinCountAfterAccess, path.CountAfterAccess)
			} else {
				path.MinCountAfterAccess = path.CountAfterAccess
			}
			path.CountAfterAccess = ds.StatsInfo().RowCount
			path.MaxCountAfterAccess = max(path.CountAfterAccess, path.MaxCountAfterAccess)
			return
		}
		// Store the MinCountAfterAccess "before" adjusting the "CountAfterAccess". This can be used to differentiate
		// the "Min" estimate for each index/inthandle path when CountAfterAccess has been equalized.
		if path.MinCountAfterAccess > 0 {
			path.MinCountAfterAccess = min(path.MinCountAfterAccess, path.CountAfterAccess)
		} else {
			path.MinCountAfterAccess = path.CountAfterAccess
		}
		path.CountAfterAccess = min(ds.StatsInfo().RowCount/cost.SelectionFactor, float64(ds.StatisticTable.RealtimeCount))
		// Ensure MaxCountAfterAccess is updated to reflect that "after" result
		path.MaxCountAfterAccess = max(path.CountAfterAccess, path.MaxCountAfterAccess)
	}
}

// scaleCorColCountAfterAccess scales the min/max row estimates by the same factor that
// the correlated equalities applied to CountAfterAccess. Those equalities cannot be
// turned into ranges at plan time, so CountAfterAccess is re-derived by dividing by the
// NDV of each correlated column instead of being estimated from ranges, while the min/max
// still describe the pre-split ranges. Leaving them means a path that started from a full
// range keeps a table-sized max next to a one-row estimate, and the risk comparison in
// skyline pruning drops it for phantom risk before cost is considered.
//
// Scaling rather than collapsing onto CountAfterAccess keeps whatever spread the
// remaining (non-correlated) predicates contributed, so a path whose other predicates
// carry genuine estimation risk is still reported as risky.
func scaleCorColCountAfterAccess(path *util.AccessPath, countBeforeSplit float64) {
	if countBeforeSplit <= 0 {
		path.MinCountAfterAccess = path.CountAfterAccess
		path.MaxCountAfterAccess = path.CountAfterAccess
		return
	}
	scale := path.CountAfterAccess / countBeforeSplit
	path.MinCountAfterAccess *= scale
	path.MaxCountAfterAccess *= scale
}

// deriveIndexPathStats will fulfill the information that the AccessPath need.
// conds is the conditions used to generate the DetachRangeResult for path.
// isIm indicates whether this function derives an IndexMerge partial path. For
// partial paths, it skips the CountAfterAccess lower-bound adjustment and lets
// CountAfterIndex use the index-filter selectivity without the DataSource row-count lower bound.
func deriveIndexPathStats(ds *logicalop.DataSource, path *util.AccessPath, _ []expression.Expression, isIm bool) {
	if path.EqOrInCondCount == len(path.AccessConds) {
		accesses, remained := path.SplitCorColAccessCondFromFilters(ds.SCtx(), path.EqOrInCondCount)
		path.AccessConds = append(path.AccessConds, accesses...)
		path.TableFilters = remained
		countBeforeSplit := path.CountAfterAccess
		if len(accesses) > 0 && ds.StatisticTable.Pseudo {
			path.CountAfterAccess = cardinality.PseudoAvgCountPerValue(ds.StatisticTable)
		} else {
			selectivity := path.CountAfterAccess / float64(ds.StatisticTable.RealtimeCount)
			for i := range accesses {
				col := path.IdxCols[path.EqOrInCondCount+i]
				ndv := cardinality.EstimateColumnNDV(ds.StatisticTable, col.ID)
				ndv *= selectivity
				if ndv < 1 {
					ndv = 1.0
				}
				path.CountAfterAccess = path.CountAfterAccess / ndv
			}
		}
		if len(accesses) > 0 {
			scaleCorColCountAfterAccess(path, countBeforeSplit)
		}
	}
	var indexFilters []expression.Expression
	indexFilters, path.TableFilters = splitIndexFilterConditions(ds, path.TableFilters, path.FullIdxCols, path.FullIdxColLens)
	path.IndexFilters = append(path.IndexFilters, indexFilters...)
	if !isIm {
		// Check if we need to apply a lower bound to CountAfterAccess
		adjustCountAfterAccess(ds, path)
	}
	if path.IndexFilters != nil {
		selectivity, err := cardinality.Selectivity(ds.SCtx(), ds.TableStats.HistColl, path.IndexFilters, nil)
		if err != nil {
			logutil.BgLogger().Debug("calculate selectivity failed, use selection factor", zap.Error(err))
			selectivity = cost.SelectionFactor
		}
		if isIm {
			path.CountAfterIndex = path.CountAfterAccess * selectivity
		} else {
			path.CountAfterIndex = math.Max(path.CountAfterAccess*selectivity, ds.StatsInfo().RowCount)
		}
	} else {
		path.CountAfterIndex = path.CountAfterAccess
	}
}

// deriveTablePathStats will fulfill the information that the AccessPath need.
// skipCountAfterAccessAdjustment skips the CountAfterAccess lower-bound adjustment.
func deriveTablePathStats(ds *logicalop.DataSource, path *util.AccessPath, conds []expression.Expression, skipCountAfterAccessAdjustment bool) error {
	if path.IsCommonHandlePath {
		return deriveCommonHandleTablePathStats(ds, path, conds, skipCountAfterAccessAdjustment)
	}
	var err error
	path.CountAfterAccess = float64(ds.StatisticTable.RealtimeCount)
	path.TableFilters = conds
	var pkCol *expression.Column
	isUnsigned := false
	if ds.TableInfo.PKIsHandle {
		if pkColInfo := ds.TableInfo.GetPkColInfo(); pkColInfo != nil {
			isUnsigned = mysql.HasUnsignedFlag(pkColInfo.GetFlag())
			pkCol = expression.ColInfo2Col(ds.Schema().Columns, pkColInfo)
		}
	} else {
		pkCol = ds.Schema().GetExtraHandleColumn()
	}
	if pkCol == nil {
		path.Ranges = ranger.FullIntRange(isUnsigned)
		return nil
	}

	path.Ranges = ranger.FullIntRange(isUnsigned)
	if len(conds) == 0 {
		return nil
	}
	// for cnf condition combination, c=1 and c=2 and (1 member of (a)),
	// c=1 and c=2 will derive invalid range represented by an access condition as constant of 0 (false).
	// later this constant of 0 will be built as empty range.
	path.AccessConds, path.TableFilters = ranger.DetachCondsForColumn(ds.SCtx().GetRangerCtx(), conds, pkCol)
	// If there's no access cond, we try to find that whether there's expression containing correlated column that
	// can be used to access data.
	corColInAccessConds := false
	if len(path.AccessConds) == 0 {
		for i, filter := range path.TableFilters {
			eqFunc, ok := filter.(*expression.ScalarFunction)
			if !ok || eqFunc.FuncName.L != ast.EQ {
				continue
			}
			lCol, lOk := eqFunc.GetArgs()[0].(*expression.Column)
			if lOk && lCol.Equal(ds.SCtx().GetExprCtx().GetEvalCtx(), pkCol) {
				_, rOk := eqFunc.GetArgs()[1].(*expression.CorrelatedColumn)
				if rOk {
					path.AccessConds = append(path.AccessConds, filter)
					path.TableFilters = slices.Delete(path.TableFilters, i, i+1)
					corColInAccessConds = true
					break
				}
			}
			rCol, rOk := eqFunc.GetArgs()[1].(*expression.Column)
			if rOk && rCol.Equal(ds.SCtx().GetExprCtx().GetEvalCtx(), pkCol) {
				_, lOk := eqFunc.GetArgs()[0].(*expression.CorrelatedColumn)
				if lOk {
					path.AccessConds = append(path.AccessConds, filter)
					path.TableFilters = slices.Delete(path.TableFilters, i, i+1)
					corColInAccessConds = true
					break
				}
			}
		}
	}
	if corColInAccessConds {
		path.CountAfterAccess = 1
		return nil
	}
	lenAccessConds := len(path.AccessConds)
	var remainedConds []expression.Expression
	path.Ranges, path.AccessConds, remainedConds, err = ranger.BuildTableRange(path.AccessConds, ds.SCtx().GetRangerCtx(), pkCol.RetType, ds.SCtx().GetSessionVars().RangeMaxSize)
	path.TableFilters = append(path.TableFilters, remainedConds...)
	if err != nil {
		return err
	}
	// Optimization: If there are no AccessConds, the ranges will be full range and the count will be the full table count.
	// Skip the expensive GetRowCountByIntColumnRanges call in this case.
	// Current code will exclude partitioned tables from this optimization.
	// TODO: Enhance this optimization to support partitioned tables.
	if lenAccessConds == 0 && len(path.Ranges) > 0 && ds.Table.GetPartitionedTable() == nil {
		path.CountAfterAccess = float64(ds.StatisticTable.RealtimeCount)
	} else {
		var countEst statistics.RowEstimate
		countEst, err = cardinality.GetRowCountByColumnRanges(ds.SCtx(), &ds.StatisticTable.HistColl, pkCol.ID, path.Ranges, true)
		path.CountAfterAccess = countEst.Est
	}
	if !skipCountAfterAccessAdjustment {
		// Check if we need to apply a lower bound to CountAfterAccess
		adjustCountAfterAccess(ds, path)
	}
	return err
}

func deriveCommonHandleTablePathStats(ds *logicalop.DataSource, path *util.AccessPath, conds []expression.Expression, skipCountAfterAccessAdjustment bool) error {
	path.CountAfterAccess = float64(ds.StatisticTable.RealtimeCount)
	path.Ranges = ranger.FullNotNullRange()
	// A TiFlash-only index can be attached to a table access path so the optimizer can
	// select that storage path. The physical table range is still encoded by the
	// common handle, so always derive it from the primary index instead of path.Index.
	primaryIndex := ds.TableInfo.GetPrimaryKey()
	if primaryIndex == nil || !primaryIndex.Primary {
		return errors.New("primary index is missing for common handle table")
	}
	path.IdxCols, path.IdxColLens, path.FullIdxCols, path.FullIdxColLens =
		util.IndexInfo2Cols(ds.Columns, ds.Schema().Columns, primaryIndex)
	if len(conds) == 0 {
		return nil
	}
	if err := detachCondAndBuildRangeForPath(ds.SCtx(), path, conds, ds.TableStats.HistColl, primaryIndex); err != nil {
		return err
	}
	if path.EqOrInCondCount == len(path.AccessConds) {
		accesses, remained := path.SplitCorColAccessCondFromFilters(ds.SCtx(), path.EqOrInCondCount)
		path.AccessConds = append(path.AccessConds, accesses...)
		path.TableFilters = remained
		countBeforeSplit := path.CountAfterAccess
		if len(accesses) > 0 && ds.StatisticTable.Pseudo {
			path.CountAfterAccess = cardinality.PseudoAvgCountPerValue(ds.StatisticTable)
		} else {
			selectivity := path.CountAfterAccess / float64(ds.StatisticTable.RealtimeCount)
			for i := range accesses {
				col := path.IdxCols[path.EqOrInCondCount+i]
				ndv := cardinality.EstimateColumnNDV(ds.StatisticTable, col.ID)
				ndv *= selectivity
				if ndv < 1 {
					ndv = 1.0
				}
				path.CountAfterAccess = path.CountAfterAccess / ndv
			}
		}
		if len(accesses) > 0 {
			scaleCorColCountAfterAccess(path, countBeforeSplit)
		}
	}
	if !skipCountAfterAccessAdjustment {
		// Check if we need to apply a lower bound to CountAfterAccess
		adjustCountAfterAccess(ds, path)
	}
	return nil
}

func detachCondAndBuildRangeForPath(
	sctx base.PlanContext,
	path *util.AccessPath,
	conds []expression.Expression,
	histColl *statistics.HistColl,
	statsIndex *model.IndexInfo,
) error {
	if len(path.IdxCols) == 0 {
		path.TableFilters = conds
		return nil
	}
	res, err := ranger.DetachCondAndBuildRangeForIndex(sctx.GetRangerCtx(), conds, path.IdxCols, path.IdxColLens, sctx.GetSessionVars().RangeMaxSize)
	if err != nil {
		return err
	}
	path.Ranges = res.Ranges
	path.AccessConds = res.AccessConds
	path.TableFilters = res.RemainedConds
	path.EqCondCount = res.EqCondCount
	path.EqOrInCondCount = res.EqOrInCount
	path.IsDNFCond = res.IsDNFCond
	path.MinAccessCondsForDNFCond = res.MinAccessCondsForDNFCond
	path.ConstCols = make([]bool, len(path.IdxCols))
	if res.ColumnValues != nil {
		for i := range path.ConstCols {
			path.ConstCols[i] = res.ColumnValues[i] != nil
		}
	}
	indexCols := path.IdxCols
	if len(indexCols) > len(statsIndex.Columns) {
		// Trim appended handle dimensions and keep only real index-definition columns for stats estimation.
		indexCols = indexCols[0:len(statsIndex.Columns)]
	}
	needPruneEstimateRange := false
	if len(indexCols) < len(path.IdxCols) {
		for _, ran := range path.Ranges {
			if len(ran.LowVal) > len(indexCols) || len(ran.HighVal) > len(indexCols) {
				needPruneEstimateRange = true
				break
			}
		}
	}
	estimateRanges := path.Ranges
	if needPruneEstimateRange {
		// Non-unique index paths may append handle columns in `path.IdxCols` for execution ranges.
		// Rebuild estimation ranges with the same column set used in row-count estimation.
		estimateRanges, err = pruneEstimateRange(sctx.GetRangerCtx(), path.Ranges, len(indexCols))
		if err != nil {
			return err
		}
	}
	count, err := cardinality.GetRowCountByIndexRanges(sctx, histColl, statsIndex.ID, estimateRanges, indexCols)
	if err != nil {
		return err
	}
	if needPruneEstimateRange {
		// The pruned estimate gives the appended handle predicates no credit; damp it
		// with the handle columns' selectivities.
		count = cardinality.AdjustRowCountForAppendedHandleColumns(sctx, histColl, path.Ranges, path.IdxCols, len(indexCols), count)
	}
	path.CountAfterAccess, path.MinCountAfterAccess, path.MaxCountAfterAccess = count.Est, count.MinEst, count.MaxEst
	return nil
}

// pruneEstimateRange truncates ranges built over the index columns plus the appended handle
// columns down to keepColCnt columns, so that they align with the index statistics, which
// only cover the declared index columns. Truncating a bound widens it to the whole prefix:
// a bound that lost values must become inclusive (otherwise a range like (10 1, 10 +inf]
// would collapse to the empty (10, 10]), and ranges that collapse to the same prefix must
// be merged so the prefix rows are not counted once per pruned range.
func pruneEstimateRange(rctx *rangerctx.RangerContext, ranges []*ranger.Range, keepColCnt int) ([]*ranger.Range, error) {
	estimateRanges := make(ranger.Ranges, 0, len(ranges))
	for _, ran := range ranges {
		newRange := &ranger.Range{
			LowVal:      make([]types.Datum, 0, keepColCnt),
			HighVal:     make([]types.Datum, 0, keepColCnt),
			Collators:   make([]collate.Collator, 0, keepColCnt),
			LowExclude:  ran.LowExclude && len(ran.LowVal) <= keepColCnt,
			HighExclude: ran.HighExclude && len(ran.HighVal) <= keepColCnt,
		}
		for idx := range min(keepColCnt, len(ran.LowVal)) {
			newRange.LowVal = append(newRange.LowVal, ran.LowVal[idx])
			newRange.HighVal = append(newRange.HighVal, ran.HighVal[idx])
			newRange.Collators = append(newRange.Collators, ran.Collators[idx])
		}
		estimateRanges = append(estimateRanges, newRange)
	}
	return ranger.UnionRanges(rctx, estimateRanges, false)
}

func getGeneralAttributesFromPaths(paths []*util.AccessPath, totalRowCount float64) (float64, bool) {
	minSelectivity := 1.0
	indexForce := false
	for _, path := range paths {
		// Table and index-merge paths have no separate index selection stage.
		if totalRowCount > 0 {
			if path.IsTablePath() || path.PartialIndexPaths != nil {
				minSelectivity = min(minSelectivity, path.CountAfterAccess/totalRowCount)
			} else {
				minSelectivity = min(minSelectivity, path.CountAfterIndex/totalRowCount)
			}
		}
		if !indexForce && path.Forced {
			indexForce = true
		}
	}
	return minSelectivity, indexForce
}

// setNDVsOfReducedKeys corrects the NDVs in stats, the stats of the rows that
// ds returns, for the keys that hold because the conditions of ds fix the other
// columns of a unique key to constants, see DataSource.KeysWithoutConstCols.
// The returned rows have one row per value of such a key, so its NDV is their
// row count. The key is not unique in the whole table, where one value repeats
// for each combination of the fixed columns, so scaling the NDV of the whole
// table by the selectivity gives too small a number. A parent that removed its
// aggregation on the key, or a join on the key, would underestimate with it.
//
// stats must be the stats after all pushed down conditions: such a key does not
// hold for the rows that pass only the access conditions of one path.
func setNDVsOfReducedKeys(ds *logicalop.DataSource, stats *property.StatsInfo) *property.StatsInfo {
	keys := ds.KeysWithoutConstCols(ds.PushedDownConds)
	if len(keys) == 0 {
		return stats
	}
	for _, key := range keys {
		if len(key) == 1 {
			if _, ok := stats.ColNDVs[key[0].UniqueID]; ok {
				stats.ColNDVs[key[0].UniqueID] = stats.RowCount
			}
		}
	}
	// A column group that contains every column of a key is a key as well.
	for _, group := range ds.AskedColumnGroup {
		if len(group) < 2 || !slices.ContainsFunc(keys, func(key expression.KeyInfo) bool {
			return len(key) <= len(group) && !slices.ContainsFunc(key, func(keyCol *expression.Column) bool {
				return !slices.ContainsFunc(group, func(col *expression.Column) bool { return col.UniqueID == keyCol.UniqueID })
			})
		}) {
			continue
		}
		// AskedColumnGroup and GroupNDV.Cols are both sorted by UniqueID.
		cols := make([]int64, len(group))
		for i, col := range group {
			cols[i] = col.UniqueID
		}
		if i := slices.IndexFunc(stats.GroupNDVs, func(g property.GroupNDV) bool { return slices.Equal(g.Cols, cols) }); i >= 0 {
			stats.GroupNDVs[i].NDV = stats.RowCount
		} else {
			stats.GroupNDVs = append(stats.GroupNDVs, property.GroupNDV{Cols: cols, NDV: stats.RowCount})
		}
	}
	return stats
}

func getGroupNDVs(ds *logicalop.DataSource) []property.GroupNDV {
	colGroups := ds.AskedColumnGroup
	if len(ds.AskedColumnGroup) == 0 {
		return nil
	}
	tbl := ds.TableStats.HistColl
	ndvs := make([]property.GroupNDV, 0, len(colGroups))
	tbl.ForEachIndexImmutable(func(idxID int64, idx *statistics.Index) bool {
		colsLen := len(tbl.Idx2ColUniqueIDs[idxID])
		// tbl.Idx2ColUniqueIDs may only contain the prefix of index columns.
		// But it may exceeds the total index since the index would contain the handle column if it's not a unique index.
		// We append the handle at fillIndexPath.
		if colsLen < len(idx.Info.Columns) {
			return false
		} else if colsLen > len(idx.Info.Columns) {
			// Ignore the appended handle columns: one column for an int handle, and
			// possibly several for a common handle.
			colsLen = len(idx.Info.Columns)
		}
		idxCols := make([]int64, colsLen)
		copy(idxCols, tbl.Idx2ColUniqueIDs[idxID])
		slices.Sort(idxCols)
		for _, g := range colGroups {
			// We only want those exact matches.
			if len(g) != colsLen {
				return false
			}
			match := true
			for i, col := range g {
				// Both slices are sorted according to UniqueID.
				if col.UniqueID != idxCols[i] {
					match = false
					break
				}
			}
			if match && idx.IsEssentialStatsLoaded() {
				ndv := property.GroupNDV{
					Cols: idxCols,
					NDV:  float64(idx.NDV),
				}
				ndvs = append(ndvs, ndv)
				return true
			}
		}
		return false
	})
	return ndvs
}

func initStats(ds *logicalop.DataSource) {
	if ds.StatisticTable == nil {
		ds.StatisticTable = stats.GetStatsTable(ds.SCtx(), ds.TableInfo, ds.PhysicalTableID)
	}
	tableStats := &property.StatsInfo{
		RowCount:     float64(ds.StatisticTable.RealtimeCount),
		ColNDVs:      make(map[int64]float64, ds.Schema().Len()),
		HistColl:     ds.StatisticTable.GenerateHistCollFromColumnInfo(ds.TableInfo, ds.TblCols),
		StatsVersion: ds.StatisticTable.Version,
	}
	if ds.StatisticTable.Pseudo {
		tableStats.StatsVersion = statistics.PseudoVersion
	}

	statsRecord := ds.SCtx().GetSessionVars().StmtCtx.GetUsedStatsInfo(true)
	name, tblInfo := stats.GetTblInfoForUsedStatsByPhysicalID(ds.SCtx(), ds.PhysicalTableID)
	statsRecord.RecordUsedInfo(ds.PhysicalTableID, &stmtctx.UsedStatsInfoForTable{
		Name:            name,
		TblInfo:         tblInfo,
		Version:         tableStats.StatsVersion,
		RealtimeCount:   tableStats.HistColl.RealtimeCount,
		ModifyCount:     tableStats.HistColl.ModifyCount,
		ColAndIdxStatus: ds.StatisticTable.ColAndIdxExistenceMap,
	})

	for _, col := range ds.Schema().Columns {
		tableStats.ColNDVs[col.UniqueID] = cardinality.EstimateColumnNDV(ds.StatisticTable, col.ID)
	}
	ds.TableStats = tableStats
	ds.TableStats.GroupNDVs = getGroupNDVs(ds)
	ds.TblColHists = ds.StatisticTable.ID2UniqueID(ds.TblCols)
	for _, col := range ds.TableInfo.Columns {
		if col.State != model.StatePublic {
			continue
		}
	}
}

func deriveStatsByFilter(ds *logicalop.DataSource, conds expression.CNFExprs, filledPaths []*util.AccessPath) *property.StatsInfo {
	selectivityConds, mlogCommitTSSelectivity, hasMLogCommitTSSelectivity :=
		mview.SplitMLogCommitTSFilterSelectivity(ds.SCtx(), ds.TableInfo, ds.Schema(), conds)
	selectivity, err := cardinality.Selectivity(ds.SCtx(), ds.TableStats.HistColl, selectivityConds, filledPaths)
	if err != nil {
		logutil.BgLogger().Debug("something wrong happened, use the default selectivity", zap.Error(err))
		selectivity = cost.SelectionFactor
	}
	if hasMLogCommitTSSelectivity {
		selectivity *= mlogCommitTSSelectivity
	}
	// TODO: remove NewHistCollBySelectivity later on.
	// if ds.SCtx().GetSessionVars().OptimizerSelectivityLevel >= 1 {
	// Only '0' is suggested, see https://docs.pingcap.com/zh/tidb/stable/system-variables#tidb_optimizer_selectivity_level.
	// stats.HistColl = stats.HistColl.NewHistCollBySelectivity(ds.SCtx(), nodes)
	// }
	return ds.TableStats.Scale(ds.SCtx().GetSessionVars(), selectivity)
}

// We bind logic of derivePathStats and tryHeuristics together. When some path matches the heuristic rule, we don't need
// to derive stats of subsequent paths. In this way we can save unnecessary computation of derivePathStats.
func derivePathStatsAndTryHeuristics(ds *logicalop.DataSource) error {
	uniqueIdxsWithDoubleScan := make([]*util.AccessPath, 0, len(ds.AllPossibleAccessPaths))
	singleScanIdxs := make([]*util.AccessPath, 0, len(ds.AllPossibleAccessPaths))
	var (
		selected, uniqueBest, refinedBest *util.AccessPath
		isRefinedPath                     bool
	)
	// step1: if user prefer tiFlash store type, tiFlash path should always be built anyway ahead.
	var tiflashPath *util.AccessPath
	isMPPEnforced := ds.SCtx().GetSessionVars().IsMPPEnforced()
	// Use table info/hypo replicas here because PreparePossibleProperties has not run yet.
	hasTiFlashReplica := ds.HasTiFlash()
	if (ds.PreferStoreType&h.PreferTiFlash != 0 || isMPPEnforced) && hasTiFlashReplica {
		for _, path := range ds.AllPossibleAccessPaths {
			if path.StoreType == kv.TiFlash {
				err := deriveTablePathStats(ds, path, ds.PushedDownConds, false)
				if err != nil {
					return err
				}
				path.IsSingleScan = true
				tiflashPath = path
				break
			}
		}
	}
	// step2: kv path should follow the heuristic rules.
	for _, path := range ds.AllPossibleAccessPaths {
		if path.IsTablePath() {
			err := deriveTablePathStats(ds, path, ds.PushedDownConds, false)
			if err != nil {
				return err
			}
			path.IsSingleScan = true
		} else {
			deriveIndexPathStats(ds, path, ds.PushedDownConds, false)
			// Reevaluate path.IsSingleScan because it may have been set incorrectly
			// in the pruning logic.
			path.IsSingleScan = ds.IsSingleScan(path.FullIdxCols, path.FullIdxColLens)
		}
		// step: 3
		// Try some heuristic rules to select access path.
		// tiFlash path also have table-range-scan (range point like here) to be heuristic treated.
		if len(path.Ranges) == 0 {
			selected = path
			break
		}
		if path.OnlyPointRange(ds.SCtx().GetSessionVars().StmtCtx.TypeCtx()) {
			if path.IsTablePath() || path.Index.Unique {
				if path.IsSingleScan {
					selected = path
					break
				}
				uniqueIdxsWithDoubleScan = append(uniqueIdxsWithDoubleScan, path)
			}
		} else if path.IsSingleScan {
			singleScanIdxs = append(singleScanIdxs, path)
		}
	}
	if selected == nil && len(uniqueIdxsWithDoubleScan) > 0 {
		uniqueIdxAccessCols := make([]util.Col2Len, 0, len(uniqueIdxsWithDoubleScan))
		for _, uniqueIdx := range uniqueIdxsWithDoubleScan {
			uniqueIdxAccessCols = append(uniqueIdxAccessCols, uniqueIdx.GetCol2LenFromAccessConds(ds.SCtx()))
			// Find the unique index with the minimal number of ranges as `uniqueBest`.
			/*
				If the number of scan ranges are equal, choose the one with the least table predicates - meaning the unique index with the most index predicates.
				Because the most index predicates means that it is more likely to fetch 0 index rows.
				Example in the test "TestPointgetIndexChoosen".
			*/
			if uniqueBest == nil || len(uniqueIdx.Ranges) < len(uniqueBest.Ranges) ||
				(len(uniqueIdx.Ranges) == len(uniqueBest.Ranges) && len(uniqueIdx.TableFilters) < len(uniqueBest.TableFilters)) {
				uniqueBest = uniqueIdx
			}
		}
		// `uniqueBest` may not always be the best.
		// ```
		// create table t(a int, b int, c int, unique index idx_b(b), index idx_b_c(b, c));
		// select b, c from t where b = 5 and c > 10;
		// ```
		// In the case, `uniqueBest` is `idx_b`. However, `idx_b_c` is better than `idx_b`.
		// Hence, for each index in `singleScanIdxs`, we check whether it is better than some index in `uniqueIdxsWithDoubleScan`.
		// If yes, the index is a refined one. We find the refined index with the minimal number of ranges as `refineBest`.
		for _, singleScanIdx := range singleScanIdxs {
			col2Len := singleScanIdx.GetCol2LenFromAccessConds(ds.SCtx())
			for _, uniqueIdxCol2Len := range uniqueIdxAccessCols {
				accessResult, comparable1 := util.CompareCol2Len(col2Len, uniqueIdxCol2Len)
				if comparable1 && accessResult == 1 {
					if refinedBest == nil || len(singleScanIdx.Ranges) < len(refinedBest.Ranges) {
						refinedBest = singleScanIdx
					}
				}
			}
		}
		// `refineBest` may not always be better than `uniqueBest`.
		// ```
		// create table t(a int, b int, c int, d int, unique index idx_a(a), unique index idx_b_c(b, c), unique index idx_b_c_a_d(b, c, a, d));
		// select a, b, c from t where a = 1 and b = 2 and c in (1, 2, 3, 4, 5);
		// ```
		// In the case, `refinedBest` is `idx_b_c_a_d` and `uniqueBest` is `a`. `idx_b_c_a_d` needs to access five points while `idx_a`
		// only needs one point access and one table access.
		// Hence we should compare `len(refinedBest.Ranges)` and `2*len(uniqueBest.Ranges)` to select the better one.
		if refinedBest != nil && (uniqueBest == nil || len(refinedBest.Ranges) < 2*len(uniqueBest.Ranges)) {
			selected = refinedBest
			isRefinedPath = true
		} else {
			selected = uniqueBest
		}
	}
	// heuristic rule pruning other path should consider hint prefer.
	// If no hints and some path matches a heuristic rule, just remove other possible paths.
	if selected != nil {
		// heuristic rule pruning only affect current DS's PossibleAccessPaths, where physical plan will be generated.
		ds.PossibleAccessPaths[0] = selected
		ds.PossibleAccessPaths = ds.PossibleAccessPaths[:1]
		// if user wanna tiFlash read, while current heuristic choose a TiKV path. so we shouldn't prune tiFlash path.
		keep := (ds.PreferStoreType&h.PreferTiFlash != 0 || isMPPEnforced) && selected.StoreType != kv.TiFlash
		if keep && tiflashPath != nil {
			// TiFlash replicas may exist while the current session has filtered TiFlash out of
			// the available access paths, for example via tidb_isolation_read_engines.
			// Only keep the TiFlash path when it was actually built.
			ds.PossibleAccessPaths = append(ds.PossibleAccessPaths, tiflashPath)
			return nil
		}
		var tableName string
		if ds.TableAsName.O == "" {
			tableName = ds.TableInfo.Name.O
		} else {
			tableName = ds.TableAsName.O
		}
		var sb strings.Builder
		if selected.IsTablePath() {
			// TODO: primary key / handle / real name?
			fmt.Fprintf(&sb, "handle of %s is selected since the path only has point ranges", tableName)
		} else {
			if selected.Index.Unique {
				sb.WriteString("unique ")
			}
			fmt.Fprintf(&sb, "index %s of %s is selected since the path", selected.Index.Name.O, tableName)
			if isRefinedPath {
				sb.WriteString(" only fetches limited number of rows")
			} else {
				sb.WriteString(" only has point ranges")
			}
			if selected.IsSingleScan {
				sb.WriteString(" with single scan")
			} else {
				sb.WriteString(" with double scan")
			}
		}
		if ds.SCtx().GetSessionVars().StmtCtx.InVerboseExplain {
			ds.SCtx().GetSessionVars().StmtCtx.AppendNote(errors.NewNoStackError(sb.String()))
		} else {
			ds.SCtx().GetSessionVars().StmtCtx.AppendExtraNote(errors.NewNoStackError(sb.String()))
		}
	}
	return nil
}
