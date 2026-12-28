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

package cardinality

import (
	"cmp"
	"maps"
	"math"
	"math/bits"
	"slices"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/planner/planctx"
	planutil "github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/statistics"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/mathutil"
	"github.com/pingcap/tidb/pkg/util/ranger"
	"github.com/pingcap/tidb/pkg/util/stringutil"
	"go.uber.org/zap"
)

var (
	outOfRangeBetweenRate int64 = 100
)

// Selectivity is a function calculate the selectivity of the expressions on the specified HistColl.
// The definition of selectivity is (row count after filter / row count before filter).
// And exprs must be CNF now, in other words, `exprs[0] and exprs[1] and ... and exprs[len - 1]`
// should be held when you call this.
// Currently, the time complexity is o(n^2).
func Selectivity(
	ctx planctx.PlanContext,
	coll *statistics.HistColl,
	exprs []expression.Expression,
	filledPaths []*planutil.AccessPath,
) (
	result float64,
	err error,
) {
	// If the table's count is zero or conditions are empty, we should return 100% selectivity.
	if coll.RealtimeCount == 0 || len(exprs) == 0 {
		return 1, nil
	}
	ret := 1.0
	sc := ctx.GetSessionVars().StmtCtx
	tableID := coll.PhysicalID
	// TODO: If len(exprs) is bigger than 63, we could use bitset structure to replace the int64.
	// This will simplify some code and speed up if we use this rather than a boolean slice.
	if len(exprs) > 63 || (coll.ColNum() == 0 && coll.IdxNum() == 0) {
		ret = pseudoSelectivity(ctx, coll, exprs)
		ctx.GetSessionVars().RecordRelevantOptVar(vardef.TiDBOptSelectivityFactor)
		return ret, nil
	}

	var nodes []*StatsNode
	remainedExprs := make([]expression.Expression, 0, len(exprs))

	// Deal with the correlated column.
	for _, expr := range exprs {
		c := isColEqCorCol(expr)
		if c == nil {
			remainedExprs = append(remainedExprs, expr)
			continue
		}

		colHist := coll.GetCol(c.UniqueID)
		var sel float64
		if statistics.ColumnStatsIsInvalid(colHist, ctx, coll, c.ID) {
			sel = 1.0 / pseudoEqualRate
		} else if colHist.Histogram.NDV > 0 {
			sel = 1 / float64(colHist.Histogram.NDV)
		} else {
			sel = 1.0 / pseudoEqualRate
		}
		ret *= sel
	}

	extractedCols := slices.Collect(maps.Values(expression.ExtractColumnsMapFromExpressions(nil, remainedExprs...)))
	slices.SortFunc(extractedCols, func(a *expression.Column, b *expression.Column) int {
		return cmp.Compare(a.ID, b.ID)
	})
	extractedCols = slices.CompactFunc(extractedCols, func(a, b *expression.Column) bool {
		return a.ID == b.ID
	})
	// The base columns that virtualColumnStatsNodes has handled: true when its
	// nodes cover the conditions on the virtual columns over them.
	coveredBases := make(map[int64]bool)
	for _, col := range extractedCols {
		if col.IsHidden && col.VirtualExpr != nil {
			// For expression index, only the index stats should be used,
			// column stats can be ignored.
			continue
		}
		if col.RetType != nil && col.RetType.EvalType() == types.ETJson {
			// JSON columns have no column statistics (ANALYZE builds none; only
			// multi-valued indexes over them are analyzed), so they contribute no
			// selectivity. Skip them to avoid recording a meaningless, stats-load-
			// timing-dependent status that surfaces as stats:partial[<json col>:...].
			continue
		}
		if vcolNodes, handled := virtualColumnStatsNodes(ctx, coll, col, remainedExprs, coveredBases); handled {
			nodes = append(nodes, vcolNodes...)
			continue
		}
		id := col.UniqueID
		colStats := coll.GetCol(id)
		if colStats != nil {
			maskCovered, ranges, _, _, err :=
				getMaskAndRanges(ctx, remainedExprs, ranger.ColumnRangeType, nil, nil, col)
			if err != nil {
				return 0, errors.Trace(err)
			}
			nodes = append(nodes, &StatsNode{Tp: ColType, ID: id, mask: maskCovered, Ranges: ranges, numCols: 1})
			var cnt float64
			var cntEst statistics.RowEstimate
			if colStats.IsHandle {
				nodes[len(nodes)-1].Tp = PkType
				cntEst, err = GetRowCountByColumnRanges(ctx, coll, id, ranges, true)
				if err != nil {
					return 0, errors.Trace(err)
				}
				cnt = cntEst.Est
				nodes[len(nodes)-1].Selectivity = cnt / float64(coll.RealtimeCount)
				continue
			}
			cntEst, err = GetRowCountByColumnRanges(ctx, coll, id, ranges, false)
			if err != nil {
				return 0, errors.Trace(err)
			}
			cnt = cntEst.Est
			nodes[len(nodes)-1].Selectivity = cnt / float64(coll.RealtimeCount)
		} else if !col.IsHidden {
			// TODO: We are able to remove this path if we remove the async stats load.
			statistics.ColumnStatsIsInvalid(nil, ctx, coll, col.ID)
			recordUsedItemStatsStatus(ctx, (*statistics.Column)(nil), tableID, col.ID)
		}
	}
	id2Paths := make(map[int64]*planutil.AccessPath)
	for _, path := range filledPaths {
		// Index merge and integer handle paths have no associated index.
		if path.Index == nil {
			continue
		}
		id2Paths[path.Index.ID] = path
	}
	idxIDs := make([]int64, 0, coll.IdxNum())
	coll.ForEachIndexImmutable(func(id int64, _ *statistics.Index) bool {
		idxIDs = append(idxIDs, id)
		return false
	})
	// Stabilize the result.
	slices.Sort(idxIDs)
	for _, id := range idxIDs {
		idxStats := coll.GetIdx(id)
		idxInfo := idxStats.Info
		if idxInfo.MVIndex {
			totalSelectivity, mask, ok := getMaskAndSelectivityForMVIndex(ctx, coll, id, remainedExprs)
			if !ok {
				continue
			}
			nodes = append(nodes, &StatsNode{
				Tp:          IndexType,
				ID:          id,
				mask:        mask,
				numCols:     len(idxInfo.Columns),
				Selectivity: totalSelectivity,
			})
			continue
		}
		path := id2Paths[idxStats.ID]
		colIDs := coll.Idx2ColUniqueIDs[id]
		rebuildCommonHandle := path != nil && path.IsCommonHandlePath && len(path.IdxCols) == 0
		if rebuildCommonHandle {
			// The table path is filled after this estimate. Rebuild its ranges
			// using only full-length leading columns: truncated bounds cannot
			// be compared with the full values in column statistics.
			path = nil
		}
		idxCols := findPrefixOfIndexByCol(ctx, extractedCols, colIDs, path)
		if len(idxCols) > 0 {
			// Without usable primary-key statistics, keep the existing column
			// estimate instead of introducing a pseudo index estimate here.
			if rebuildCommonHandle && (coll.Pseudo || idxStats.TotalRowCount() == 0) {
				continue
			}
			lengths := make([]int, 0, len(idxCols))
			for i := 0; i < len(idxCols) && i < len(idxStats.Info.Columns); i++ {
				length := idxInfo.Columns[i].Length
				if rebuildCommonHandle {
					length = planutil.IndexColumnLength(idxInfo.Columns[i], idxCols[i])
					if length != types.UnspecifiedLength {
						idxCols = idxCols[:i]
						break
					}
				}
				lengths = append(lengths, length)
			}
			if len(idxCols) == 0 {
				continue
			}
			// The found columns can outnumber the columns held by the index, because the handle is
			// appended to the index key when storing index data to key-value store:
			// (idx_col1, ...., idx_coln, handle_col1, ..., handle_colm). That is one column for an
			// int handle and possibly several for a clustered common handle. Every appended column
			// needs its own length entry, because range building indexes lengths in step with the
			// columns.
			//
			// The appended columns are given the full length even when the clustered index declares
			// a prefix for them. These lengths only shape the ranges built here for estimation -
			// the ranges the storage layer scans come from path.IdxColLens, which fillIndexPath
			// fills from the primary key prefix metadata, and getMaskAndRanges takes those ranges
			// verbatim whenever a filled path exists. The appended dimensions are estimated from
			// the handle columns' own column statistics, which hold untruncated values, so bounds
			// truncated to the stored prefix would be compared against the wrong domain.
			for range len(idxCols) - len(lengths) {
				lengths = append(lengths, types.UnspecifiedLength)
			}
			maskCovered, ranges, partCover, minAccessCondsForDNFCond, err :=
				getMaskAndRanges(ctx, remainedExprs, ranger.IndexRangeType, lengths, path, idxCols...)
			if err != nil {
				return 0, errors.Trace(err)
			}
			countResult, err := GetRowCountByIndexRanges(ctx, coll, id, ranges, idxCols)
			if err != nil {
				return 0, errors.Trace(err)
			}
			countResult.DivideAll(float64(coll.RealtimeCount))
			selectivity, minSelectivity, maxSelectivity := countResult.Est, countResult.MinEst, countResult.MaxEst
			nodes = append(nodes, &StatsNode{
				Tp:                       IndexType,
				ID:                       id,
				mask:                     maskCovered,
				Ranges:                   ranges,
				numCols:                  len(idxStats.Info.Columns),
				Selectivity:              selectivity,
				MinSelectivity:           minSelectivity,
				MaxSelectivity:           maxSelectivity,
				partCover:                partCover,
				minAccessCondsForDNFCond: minAccessCondsForDNFCond,
			})
		}
	}
	usedSets := GetUsableSetsByGreedy(nodes)
	// Initialize the mask with the full set.
	mask := (int64(1) << uint(len(remainedExprs))) - 1

	for _, set := range usedSets {
		mask &^= set.mask
		ret *= set.Selectivity
		// If `partCover` is true, it means that the conditions are in DNF form, and only part
		// of the DNF expressions are extracted as access conditions, so besides from the selectivity
		// of the extracted access conditions, we multiply another selectionFactor for the residual
		// conditions.
		if set.partCover {
			ret *= ctx.GetSessionVars().SelectivityFactor
		}
	}

	notCoveredConstants := make(map[int]*expression.Constant)
	notCoveredDNF := make(map[int]*expression.ScalarFunction)
	notCoveredStrMatch := make(map[int]*expression.ScalarFunction)
	notCoveredNegateStrMatch := make(map[int]*expression.ScalarFunction)
	notCoveredOtherExpr := make(map[int]expression.Expression)
	if mask > 0 {
		for i, expr := range remainedExprs {
			if mask&(1<<uint64(i)) == 0 {
				continue
			}
			switch x := expr.(type) {
			case *expression.Constant:
				notCoveredConstants[i] = x
				continue
			case *expression.ScalarFunction:
				switch x.FuncName.L {
				case ast.LogicOr:
					notCoveredDNF[i] = x
					continue
				case ast.Like, ast.Ilike, ast.Regexp, ast.RegexpLike:
					notCoveredStrMatch[i] = x
					continue
				case ast.FTSMysqlMatchAgainst:
					// FTSMysqlMatchAgainst is opaque to the stats engine — its
					// evalReal errors when called outside TiFlash, so TopN-based
					// estimation can't run on it directly and the generic fallback
					// would use SelectivityFactor (0.8) regardless of column stats.
					// Substitute the equivalent ILIKE-based expression so the cost
					// of round 1's native plan reflects the column's histogram /
					// TopN rather than the flat default — this affects join order,
					// index selection, etc., even though round 1's plan is the
					// only candidate when every predicate MATCH is native-viable
					// (the fts-like-fallback round only fires when round 1 is
					// discarded).
					//
					// The substitution only fires for single-column MATCH(...);
					// GetSelectivityByFilter declines multi-column expressions, so a
					// multi-column substitute would just fall through to the same
					// str-match default that the un-substituted FTS expression already
					// receives. BuildFTSToILikeExpressionFromBuiltin returns an error
					// for the multi-column case to keep that path explicit here.
					if substitute, err := expression.BuildFTSToILikeExpressionFromBuiltin(ctx.GetExprCtx(), x); err == nil {
						switch sub := substitute.(type) {
						case *expression.ScalarFunction:
							notCoveredStrMatch[i] = sub
							continue
						case *expression.Constant:
							// AGAINST(NULL) produces Constant(NULL) (preserves SQL
							// three-valued logic — matches the planner-side
							// matchAgainstToLike NULL fast-path); empty-string
							// search produces Constant(0). Route either to the
							// constants bucket so the stats engine recognizes the
							// substitute as constant-false (the IsNull / ToBool
							// pass at line ~309 zeroes selectivity for both
							// shapes) instead of applying the str-match default
							// (0.1).
							notCoveredConstants[i] = sub
							continue
						}
					}
					// Fall through if substitution failed; the FTS expression will
					// use the str-match default selectivity (0.1) instead of 0.8.
					notCoveredStrMatch[i] = x
					continue
				case ast.UnaryNot:
					inner := expression.GetExprInsideIsTruth(x.GetArgs()[0])
					innerSF, ok := inner.(*expression.ScalarFunction)
					if ok {
						switch innerSF.FuncName.L {
						case ast.Like, ast.Ilike, ast.Regexp, ast.RegexpLike:
							notCoveredNegateStrMatch[i] = x
							continue
						}
					}
				}
			}
			notCoveredOtherExpr[i] = expr
		}
	}

	// Try to cover remaining Constants
	for i, c := range notCoveredConstants {
		if expression.MaybeOverOptimized4PlanCache(ctx.GetExprCtx(), c) {
			continue
		}
		if c.Value.IsNull() {
			// c is null
			ret *= 0
			mask &^= 1 << uint64(i)
			delete(notCoveredConstants, i)
		} else if isTrue, err := c.Value.ToBool(sc.TypeCtx()); err == nil {
			if isTrue == 0 {
				// c is false
				ret *= 0
			}
			// c is true, no need to change ret
			mask &^= 1 << uint64(i)
			delete(notCoveredConstants, i)
		}
		// Not expected to come here:
		// err != nil, no need to do anything.
	}

	// Try to cover remaining DNF conditions using independence assumption,
	// i.e., sel(condA or condB) = sel(condA) + sel(condB) - sel(condA) * sel(condB)
OUTER:
	for i, scalarCond := range notCoveredDNF {
		// If there are columns not in stats, we won't handle them. This case might happen after DDL operations.
		cols := expression.ExtractColumns(scalarCond)
		for i := range cols {
			if colStats := coll.GetCol(cols[i].UniqueID); colStats == nil {
				continue OUTER
			}
		}

		dnfItems := expression.FlattenDNFConditions(scalarCond)
		dnfItems = ranger.MergeDNFItems4Col(ctx.GetRangerCtx(), dnfItems)
		// If the conditions only contain a single column, we won't handle them.
		if len(dnfItems) <= 1 {
			continue
		}

		selectivity := 0.0
		for _, cond := range dnfItems {
			// In selectivity calculation, we don't handle CorrelatedColumn, so we directly skip over it.
			// Other kinds of `Expression`, i.e., Constant, Column and ScalarFunction all can possibly be built into
			// ranges and used to calculation selectivity, so we accept them all.
			_, ok := cond.(*expression.CorrelatedColumn)
			if ok {
				continue
			}

			var cnfItems []expression.Expression
			if scalar, ok := cond.(*expression.ScalarFunction); ok && scalar.FuncName.L == ast.LogicAnd {
				cnfItems = expression.FlattenCNFConditions(scalar)
			} else {
				cnfItems = append(cnfItems, cond)
			}

			curSelectivity, err := Selectivity(ctx, coll, cnfItems, nil)
			if err != nil {
				logutil.BgLogger().Debug("something wrong happened, use the default selectivity", zap.Error(err))
				curSelectivity = ctx.GetSessionVars().SelectivityFactor
			}

			selectivity = selectivity + curSelectivity - selectivity*curSelectivity
		}

		if selectivity != 0 {
			ret *= selectivity
			mask &^= 1 << uint64(i)
			delete(notCoveredDNF, i)
		}
	}

	// Try to cover remaining string matching functions by evaluating the expressions with TopN to estimate.
	if ctx.GetSessionVars().EnableEvalTopNEstimationForStrMatch() {
		for i, scalarCond := range notCoveredStrMatch {
			ok, sel, err := GetSelectivityByFilter(ctx, coll, scalarCond)
			if err != nil {
				sc.AppendWarning(errors.NewNoStackError("Error when using TopN-assisted estimation: " + err.Error()))
			}
			if !ok {
				continue
			}
			ret *= sel
			mask &^= 1 << uint64(i)
			delete(notCoveredStrMatch, i)
		}
		for i, scalarCond := range notCoveredNegateStrMatch {
			ok, sel, err := GetSelectivityByFilter(ctx, coll, scalarCond)
			if err != nil {
				sc.AppendWarning(errors.NewNoStackError("Error when using TopN-assisted estimation: " + err.Error()))
			}
			if !ok {
				continue
			}
			ret *= sel
			mask &^= 1 << uint64(i)
			delete(notCoveredNegateStrMatch, i)
		}
	}

	// At last, if there are still conditions which cannot be estimated, we multiply the selectivity with
	// the minimal default selectivity of the remaining conditions.
	// Currently, only string matching functions (like and regexp) may have a different default selectivity,
	// other expressions' default selectivity is selectionFactor.
	if mask > 0 {
		minSelectivity := 1.0
		if len(notCoveredConstants) > 0 || len(notCoveredDNF) > 0 || len(notCoveredOtherExpr) > 0 {
			minSelectivity = math.Min(minSelectivity, ctx.GetSessionVars().SelectivityFactor)
		}
		for _, scalarCond := range notCoveredStrMatch {
			minSelectivity = math.Min(minSelectivity, strMatchDefaultSelectivity(ctx, scalarCond, false))
		}
		for _, scalarCond := range notCoveredNegateStrMatch {
			minSelectivity = math.Min(minSelectivity, strMatchDefaultSelectivity(ctx, scalarCond, true))
		}
		ret *= minSelectivity
		ctx.GetSessionVars().RecordRelevantOptVar(vardef.TiDBOptSelectivityFactor)
	}

	// Don't allow the result to be less than 1 row
	ret = max(ret, 1.0/float64(coll.RealtimeCount))
	return ret, nil
}

// CalcTotalSelectivityForMVIdxPath calculates the total selectivity for the given partial paths of an MV index merge path.
// It corresponds with the meaning of AccessPath.CountAfterAccess, as used in buildPartialPathUp4MVIndex.
// It uses the independence assumption to estimate the selectivity.
func CalcTotalSelectivityForMVIdxPath(
	coll *statistics.HistColl,
	partialPaths []*planutil.AccessPath,
	isIntersection bool,
) float64 {
	selectivities := make([]float64, 0, len(partialPaths))
	for _, path := range partialPaths {
		// For a partial path, we distinguish between two cases if it's a mv index path.
		// 1. We will access a single value on the virtual column of the mv index.
		//   In this case, handles from a single partial path must be unique.
		//   The CountAfterAccess of a partial path will never be larger than the table total row count.
		//   For an index merge path with only one partial path, the CountAfterAccess will be exactly the same as the
		//   CountAfterAccess of the partial path (currently there's no index filter for partial path of mv index merge
		//   path).
		// 2. We use the mv index as if it's a non-MV index, which means the virtual column is not involved in the access
		//   conditions.
		//   In this case, we may read repeated handles from a single partial path.
		//   The CountAfterAccess of a partial path might be larger than the table total row count.
		//   For an index merge path with only one partial path, the CountAfterAccess might be less than the CountAfterAccess
		//   of the partial path
		// For example:
		// create table t(a int, d json, index iad(a, (cast(d->'$.b' as signed array))));
		// insert into t value(1,'{"b":[1,2,3,4]}'), (2,'{"b":[3,4,5,6]}');
		// The index has 8 entries.
		// Case 1:
		//   select * from t use index (iad) where a = 1 and 1 member of (d->'$.b');
		//   IndexMerge
		//   ├─IndexRangeScan RowCount:1 Range:[1 1,1 1]
		//   └─TableRowIDScan RowCount:1
		// Case 2:
		//   select * from t use index (iad) where a = 1;
		//   IndexMerge
		//   ├─IndexRangeScan RowCount:4 Range:[1,1]
		//   └─TableRowIDScan RowCount:1
		// From the example, it should be obvious that we need different total row count to calculate the selectivity of
		// the access conditions:
		// Case 1: Here we should use the table total row count
		//   Selectivity( a = 1 and 1 member of (d->'$.b') ) = 1 / 2
		// Case 2: Here we should use the index total row count
		//   Selectivity( a = 1 ) = 4 / 8
		//
		// Now, the `Case 2` above has been avoided because a mv index may not contain all rows. See the related issue
		// https://github.com/pingcap/tidb/issues/50125 and fix https://github.com/pingcap/tidb/pull/50183
		realtimeCount := coll.RealtimeCount
		if !path.IsTablePath() && path.Index.MVIndex {
			var virtualCol *expression.Column
			for _, col := range coll.MVIdx2Columns[path.Index.ID] {
				if col.VirtualExpr != nil {
					virtualCol = col
					break
				}
			}
			cols := expression.ExtractColumnsMapFromExpressions(
				func(column *expression.Column) bool {
					return virtualCol != nil && column.UniqueID == virtualCol.UniqueID
				},
				path.AccessConds...,
			)
			// If we can't find the virtual column from the access conditions, it's the case 2.
			if len(cols) == 0 {
				realtimeCount, _ = coll.GetScaledRealtimeAndModifyCnt(coll.GetIdx(path.Index.ID))
			}
		}
		sel := path.CountAfterAccess / float64(realtimeCount)
		sel = mathutil.Clamp(sel, 0, 1)
		selectivities = append(selectivities, sel)
	}
	var totalSelectivity float64
	if isIntersection {
		totalSelectivity = 1
		for _, sel := range selectivities {
			totalSelectivity *= sel
		}
	} else {
		totalSelectivity = 0
		for _, sel := range selectivities {
			totalSelectivity = (sel + totalSelectivity) - totalSelectivity*sel
		}
	}
	return totalSelectivity
}

// StatsNode is used for calculating selectivity.
type StatsNode struct {
	// Ranges contains all the Ranges we got.
	Ranges []*ranger.Range
	Tp     int
	ID     int64
	// mask is a bit pattern whose ith bit will indicate whether the ith expression is covered by this index/column.
	mask int64
	// Selectivity indicates the Selectivity of this column/index.
	Selectivity float64
	// MinSelectivity indicates the Selectivity of this column/index for the least rows that can qualify.
	// It takes into account situations that would decrease the row count, such as fully independent columns.
	MinSelectivity float64
	// MaxSelectivity indicates the Selectivity of this column/index for the most rows that can qualify.
	// It takes into account situations that would increase the row count, such as correlated columns.
	MaxSelectivity float64
	// numCols is the number of columns contained in the index or column(which is always 1).
	numCols int
	// partCover indicates whether the bit in the mask is for a full cover or partial cover. It is only true
	// when the condition is a DNF expression on index, and the expression is not totally extracted as access condition.
	partCover bool
	// Please see comments of planner/util.AccessPath.MinAccessCondsForDNFCond for more details.
	minAccessCondsForDNFCond int
}

// The type of the StatsNode.
const (
	IndexType = iota
	PkType
	ColType
)

func compareType(l, r int) int {
	if l == r {
		return 0
	}
	if l == ColType {
		return -1
	}
	if l == PkType {
		return 1
	}
	if r == ColType {
		return 1
	}
	return -1
}

const unknownColumnID = math.MinInt64

// staleLastBucketThreshold is the threshold for detecting stale last bucket estimates.
// If the last bucket's count is less than 30% of the average bucket count, we consider
// it potentially stale.
const staleLastBucketThreshold = 0.3

// valueAwareRowAddedThreshold is the minimum ratio of newly added rows relative to
// the average value count required to trigger the stale bucket heuristic.
// If new rows >= (avgValueCount * threshold), we consider applying the heuristic.
const valueAwareRowAddedThreshold = 0.5

// IsLastBucketEndValueUnderrepresented detects when the last value (upper bound) of the last bucket
// has a suspiciously low count that may be stale due to concentrated writes after ANALYZE.
func IsLastBucketEndValueUnderrepresented(sctx planctx.PlanContext, hg *statistics.Histogram, val types.Datum,
	histCnt float64, histNDV float64, realtimeRowCount, modifyCount int64) bool {
	if modifyCount <= 0 || len(hg.Buckets) == 0 || histNDV <= 0 {
		return false
	}

	// This represents data changes since ANALYZE - we use absolute difference as a proxy for
	// activity level since we cannot distinguish between inserts, deletes, and updates
	newRowsAdded := hg.AbsRowCountDifference(realtimeRowCount)

	// Calculate average count per distinct value
	avgValueCount := hg.NotNullCount() / histNDV

	// Only apply heuristic when new rows are significant relative to average value count
	if newRowsAdded < avgValueCount*valueAwareRowAddedThreshold {
		return false
	}

	// Use LocateBucket to check if this value is at the last bucket's upper bound
	_, bucketIdx, inBucket, matchLastValue := hg.LocateBucket(sctx, val)

	// Check if this is the last bucket's upper bound value (end value)
	isLastBucketEndValue := (bucketIdx == len(hg.Buckets)-1) && inBucket && matchLastValue
	if !isLastBucketEndValue {
		return false
	}

	// If count is much less than average value count, it's likely underrepresented
	return histCnt < avgValueCount*staleLastBucketThreshold
}

// getConstantColumnID receives two expressions and if one of them is column and another is constant, it returns the
// ID of the column.
func getConstantColumnID(e []expression.Expression) int64 {
	if len(e) != 2 {
		return unknownColumnID
	}
	col, ok1 := e[0].(*expression.Column)
	_, ok2 := e[1].(*expression.Constant)
	if ok1 && ok2 {
		return col.ID
	}
	col, ok1 = e[1].(*expression.Column)
	_, ok2 = e[0].(*expression.Constant)
	if ok1 && ok2 {
		return col.ID
	}
	return unknownColumnID
}

// GetUsableSetsByGreedy will select the indices and pk used for calculate selectivity by greedy algorithm.
func GetUsableSetsByGreedy(nodes []*StatsNode) (newBlocks []*StatsNode) {
	slices.SortFunc(nodes, func(i, j *StatsNode) int {
		if r := compareType(i.Tp, j.Tp); r != 0 {
			return r
		}
		return cmp.Compare(i.ID, j.ID)
	})
	marked := make([]bool, len(nodes))
	mask := int64(math.MaxInt64)
	for {
		// Choose the index that covers most.
		bestMask := int64(0)
		best := &statsNodeForGreedyChoice{
			StatsNode: &StatsNode{
				Tp:                       ColType,
				Selectivity:              0,
				numCols:                  0,
				partCover:                true,
				minAccessCondsForDNFCond: -1,
			},
			idx:        -1,
			coverCount: 0,
		}
		for i, set := range nodes {
			if marked[i] {
				continue
			}
			curMask := set.mask & mask
			if curMask != set.mask {
				marked[i] = true
				continue
			}
			bits := bits.OnesCount64(uint64(curMask))
			// This set cannot cover any thing, just skip it.
			if bits == 0 {
				marked[i] = true
				continue
			}
			current := &statsNodeForGreedyChoice{
				StatsNode:  set,
				idx:        i,
				coverCount: bits,
			}
			if current.isBetterThan(best) {
				best = current
				bestMask = curMask
			}
		}
		if best.coverCount == 0 {
			break
		}

		// Update the mask, remove the bit that nodes[best.idx].mask has.
		mask &^= bestMask

		newBlocks = append(newBlocks, nodes[best.idx])
		marked[best.idx] = true
	}
	return
}

type statsNodeForGreedyChoice struct {
	*StatsNode
	idx        int
	coverCount int
}

func (s *statsNodeForGreedyChoice) isBetterThan(other *statsNodeForGreedyChoice) bool {
	// none of them should be nil
	if s == nil || other == nil {
		return false
	}
	// 1. The stats type, always prefer the primary key or index.
	if s.Tp != ColType && other.Tp == ColType {
		return true
	}
	// 2. The number of expression that it covers, the more, the better.
	if s.coverCount > other.coverCount {
		return true
	}
	// Worse or equal. We return false for both cases. The same for the following rules.
	if s.coverCount != other.coverCount {
		return false
	}
	// 3. It's only for DNF. Full cover is better than partial cover
	if !s.partCover && other.partCover {
		return true
	}
	if s.partCover != other.partCover {
		return false
	}
	// 4. It's only for DNF. The minimum number of access conditions among all DNF items, the more, the better.
	// s.coverCount is not enough for DNF, so we use this field to make the judgment more accurate.
	if s.minAccessCondsForDNFCond > other.minAccessCondsForDNFCond {
		return true
	}
	if s.minAccessCondsForDNFCond != other.minAccessCondsForDNFCond {
		return false
	}

	// 5. The number of columns that it contains, the less, the better.
	if s.numCols < other.numCols {
		return true
	}
	if s.numCols != other.numCols {
		return false
	}
	// 6. The selectivity of the covered conditions, the less, the better.
	// The rationale behind is that lower selectivity tends to reflect more functional dependencies
	// between columns. It's hard to decide the priority of this rule against rules above, in order
	// to avoid massive plan changes between tidb-server versions, I adopt this conservative strategy
	// to impose this rule after rules above.
	if s.Selectivity < other.Selectivity {
		return true
	}
	return false
}

// isColEqCorCol checks if the expression is an eq function that one side is correlated column and another is column.
// If so, it will return the column's reference. Otherwise, return nil instead.
func isColEqCorCol(filter expression.Expression) *expression.Column {
	f, ok := filter.(*expression.ScalarFunction)
	if !ok || f.FuncName.L != ast.EQ {
		return nil
	}
	if c, ok := f.GetArgs()[0].(*expression.Column); ok {
		if _, ok := f.GetArgs()[1].(*expression.CorrelatedColumn); ok {
			return c
		}
	}
	if c, ok := f.GetArgs()[1].(*expression.Column); ok {
		if _, ok := f.GetArgs()[0].(*expression.CorrelatedColumn); ok {
			return c
		}
	}
	return nil
}

// findPrefixOfIndex will find columns in index by checking the unique id.
// So it will return at once no matching column is found.
func findPrefixOfIndex(cols []*expression.Column, idxColIDs []int64) []*expression.Column {
	retCols := make([]*expression.Column, 0, len(idxColIDs))
idLoop:
	for _, id := range idxColIDs {
		for _, col := range cols {
			if col.UniqueID == id {
				retCols = append(retCols, col)
				continue idLoop
			}
		}
		// If no matching column is found, just return.
		return retCols
	}
	return retCols
}

// findPrefixOfIndexByCol will find columns in index by checking the unique id or the virtual expression.
// So it will return at once no matching column is found.
func findPrefixOfIndexByCol(ctx planctx.PlanContext, cols []*expression.Column, idxColIDs []int64,
	cachedPath *planutil.AccessPath) []*expression.Column {
	if cachedPath != nil {
		evalCtx := ctx.GetExprCtx().GetEvalCtx()
		idxCols := cachedPath.IdxCols
		retCols := make([]*expression.Column, 0, len(idxCols))
	idLoop:
		for _, idCol := range idxCols {
			for _, col := range cols {
				if col.EqualByExprAndID(evalCtx, idCol) {
					retCols = append(retCols, col)
					continue idLoop
				}
			}
			// If no matching column is found, just return.
			return retCols
		}
		return retCols
	}
	return findPrefixOfIndex(cols, idxColIDs)
}

func getMaskAndRanges(ctx planctx.PlanContext, exprs []expression.Expression, rangeType ranger.RangeType,
	lengths []int, cachedPath *planutil.AccessPath, cols ...*expression.Column) (
	mask int64, ranges []*ranger.Range, partCover bool, minAccessCondsForDNFCond int, err error) {
	isDNF := false
	var accessConds, remainedConds []expression.Expression
	switch rangeType {
	case ranger.ColumnRangeType:
		accessConds = ranger.ExtractAccessConditionsForColumn(ctx.GetRangerCtx(), exprs, cols[0])
		ranges, accessConds, _, err = ranger.BuildColumnRange(accessConds, ctx.GetRangerCtx(), cols[0].RetType,
			types.UnspecifiedLength, ctx.GetSessionVars().RangeMaxSize)
	case ranger.IndexRangeType:
		if cachedPath != nil {
			ranges = cachedPath.Ranges
			accessConds = cachedPath.AccessConds
			remainedConds = cachedPath.TableFilters
			isDNF = cachedPath.IsDNFCond
			minAccessCondsForDNFCond = cachedPath.MinAccessCondsForDNFCond
			break
		}
		var res *ranger.DetachRangeResult
		res, err = ranger.DetachCondAndBuildRangeForIndex(ctx.GetRangerCtx(), exprs, cols, lengths, ctx.GetSessionVars().RangeMaxSize)
		if err != nil {
			return 0, nil, false, 0, err
		}
		ranges = res.Ranges
		accessConds = res.AccessConds
		remainedConds = res.RemainedConds
		isDNF = res.IsDNFCond
		minAccessCondsForDNFCond = res.MinAccessCondsForDNFCond
	default:
		panic("should never be here")
	}
	if err != nil {
		return 0, nil, false, 0, err
	}
	if isDNF && len(accessConds) > 0 {
		mask |= 1
		return mask, ranges, len(remainedConds) > 0, minAccessCondsForDNFCond, nil
	}
	for i := range exprs {
		for j := range accessConds {
			if exprs[i].Equal(ctx.GetExprCtx().GetEvalCtx(), accessConds[j]) {
				mask |= 1 << uint64(i)
				break
			}
		}
	}
	return mask, ranges, false, 0, nil
}

func getMaskAndSelectivityForMVIndex(
	ctx planctx.PlanContext,
	coll *statistics.HistColl,
	id int64,
	exprs []expression.Expression,
) (float64, int64, bool) {
	cols := coll.MVIdx2Columns[id]
	if len(cols) == 0 {
		return 1.0, 0, false
	}
	// You can find more examples and explanations in comments for collectFilters4MVIndex() and
	// buildPartialPaths4MVIndex() in planner/core.
	idxInfo := coll.GetIdx(id).Info
	accessConds, _, _ := CollectFilters4MVIndex(ctx, exprs, cols, idxInfo)
	paths, isIntersection, ok, err := BuildPartialPaths4MVIndex(ctx, accessConds, cols, idxInfo, coll)
	if err != nil || !ok {
		return 1.0, 0, false
	}
	totalSelectivity := CalcTotalSelectivityForMVIdxPath(coll, paths, isIntersection)
	var mask int64
	for i := range exprs {
		for _, accessCond := range accessConds {
			if exprs[i].Equal(ctx.GetExprCtx().GetEvalCtx(), accessCond) {
				mask |= 1 << uint64(i)
				break
			}
		}
	}
	return totalSelectivity, mask, true
}

// GetSelectivityByFilter try to estimate selectivity of expressions by evaluate the expressions using TopN, Histogram buckets boundaries and NULL.
// Currently, this method can only handle expressions involving a single column.
func GetSelectivityByFilter(sctx planctx.PlanContext, coll *statistics.HistColl, filters expression.Expression) (ok bool, selectivity float64, err error) {
	// 1. Make sure the expressions
	//   (1) are safe to be evaluated here,
	//   (2) involve only one column,
	//   (3) and this column is not a "new collation" string column so that we're able to restore values from the stats.
	if expression.IsMutableEffectsExpr(filters) {
		return false, 0, nil
	}
	if expression.ContainCorrelatedColumn(filters) {
		return false, 0, nil
	}
	cols := expression.ExtractColumnsMapFromExpressions(nil, filters)
	if len(cols) != 1 {
		return false, 0, nil
	}
	var col *expression.Column
	for _, c := range cols {
		col = c
		break
	}
	tp := col.RetType
	// For a "new collation" string column the stats hold sort keys, so the expression
	// cannot be evaluated on them. A LIKE can still be matched against the keys directly.
	var keyMatcher *sortKeyLikeMatcher
	if types.IsString(tp.GetType()) && collate.NewCollationEnabled() && !collate.IsBinCollation(tp.GetCollate()) {
		keyMatcher = newSortKeyLikeMatcher(sctx, filters, col)
		if keyMatcher == nil {
			return false, 0, nil
		}
	}

	// 2. Get the available stats, make sure it's a ver2 stats and get the needed data structure from it.
	isIndex, i := findAvailableStatsForCol(sctx, coll, col.UniqueID, col.ID)
	if i < 0 {
		return false, 0, nil
	}
	var statsVer, nullCnt int64
	var histTotalCnt, totalCnt float64
	var topnTotalCnt uint64
	var hist *statistics.Histogram
	var topn *statistics.TopN
	if isIndex {
		stats := coll.GetIdx(i)
		statsVer = stats.StatsVer
		hist = &stats.Histogram
		nullCnt = hist.NullCount
		topn = stats.TopN
	} else {
		stats := coll.GetCol(i)
		statsVer = stats.StatsVer
		hist = &stats.Histogram
		nullCnt = hist.NullCount
		topn = stats.TopN
	}
	// Only in stats ver2, we can assume that: TopN + Histogram + NULL == All data
	if statsVer != statistics.Version2 {
		return false, 0, nil
	}
	// TopN.TotalCount sums uint64 counts without checking for overflow.
	if topn != nil {
		for _, item := range topn.TopN {
			if item.Count > math.MaxUint64-topnTotalCnt {
				return false, 0, nil
			}
			topnTotalCnt += item.Count
		}
	}
	histTotalCnt = hist.NotNullCount()
	totalCnt = float64(topnTotalCnt) + histTotalCnt + float64(nullCnt)
	if totalCnt <= 0 || histTotalCnt < 0 || nullCnt < 0 {
		return false, 0, nil
	}
	if histTotalCnt == 0 {
		for _, bucket := range hist.Buckets {
			if bucket.Count != 0 || bucket.Repeat != 0 {
				return false, 0, nil
			}
		}
	}
	isStringIndex := isIndex && types.IsString(tp.GetType())

	var topNSel, histSel, nullSel float64

	// Prepare for evaluation.

	// For execution, we use Column.Index instead of Column.UniqueID to locate a column.
	// We have only one column here, so we set it to 0.
	originalIndex := col.Index
	col.Index = 0
	defer func() {
		// Restore the original Index to avoid unexpected situation.
		col.Index = originalIndex
	}()
	topNLen := 0
	histBucketsLen := hist.Len()
	if topn != nil {
		topNLen = len(topn.TopN)
	}
	c := chunk.NewChunkWithCapacity([]*types.FieldType{tp}, max(1, topNLen))
	selected := make([]bool, 0, max(histBucketsLen, topNLen))
	vecEnabled := sctx.GetSessionVars().EnableVectorizedExpression

	// 3. Calculate the TopN part selectivity.
	// This stage is considered as the core functionality of this method, errors in this stage would make this entire method fail.
	var topNSelectedCnt uint64
	if topn != nil {
		for _, item := range topn.TopN {
			remain, val, err := codec.DecodeOne(item.Encoded)
			if err != nil {
				return false, 0, err
			}
			if isStringIndex && (len(remain) != 0 || !types.IsStringKind(val.Kind())) {
				return false, 0, nil
			}
			if keyMatcher != nil {
				if keyMatcher.match(val.GetBytes()) {
					topNSelectedCnt += item.Count
				}
			} else {
				c.AppendDatum(0, &val)
			}
		}
		if keyMatcher == nil {
			selected, err = expression.VectorizedFilter(sctx.GetExprCtx().GetEvalCtx(), vecEnabled, []expression.Expression{filters}, chunk.NewIterator4Chunk(c), selected)
			if err != nil {
				return false, 0, err
			}
			for i, isTrue := range selected {
				if isTrue {
					topNSelectedCnt += topn.TopN[i].Count
				}
			}
		}
	}
	topNSel = float64(topNSelectedCnt) / totalCnt

	// 4. Calculate the Histogram part selectivity.
	// The buckets upper bounds and the Bucket.Repeat are used like the TopN above.
	// The buckets lower bounds are used as random samples and are regarded equally.
	var residualCount float64
	if hist != nil && histTotalCnt > 0 {
		if hist.Bounds == nil || hist.Bounds.NumCols() != 1 || hist.Bounds.Column(0).Rows() != 2*histBucketsLen {
			return false, 0, nil
		}
		selected = selected[:0]
		// hist.Bounds is a stats-cache chunk that can be shared by planner sessions.
		// VectorizedFilter reads the input chunk's existing Sel as a caller mask
		// and also rewrites Sel while evaluating the filter. Use a shallow chunk
		// header copy so the bound column data is reused, but the evaluation owns
		// its Sel state; then clear that Sel to sample all histogram bounds. The
		// sort-key match reads the same header: a Sel would hide bounds from it.
		histBounds := hist.Bounds.Prune([]int{0})
		histBounds.SetSel(nil)
		if isStringIndex {
			// Index bounds store encoded keys. Decode the single string value
			// before evaluating either the sort-key matcher or the SQL filter.
			encodedBounds := histBounds
			if keyMatcher == nil {
				histBounds = chunk.NewChunkWithCapacity([]*types.FieldType{tp}, encodedBounds.NumRows())
			}
			for i := range encodedBounds.NumRows() {
				remain, val, err := codec.DecodeOne(encodedBounds.GetRow(i).GetBytes(0))
				if err != nil {
					return false, 0, err
				}
				if len(remain) != 0 || !types.IsStringKind(val.Kind()) {
					return false, 0, nil
				}
				if keyMatcher != nil {
					selected = append(selected, keyMatcher.match(val.GetBytes()))
				} else {
					histBounds.AppendDatum(0, &val)
				}
			}
		} else if keyMatcher != nil {
			for i := range histBounds.NumRows() {
				selected = append(selected, keyMatcher.match(histBounds.GetRow(i).GetBytes(0)))
			}
		}
		if keyMatcher == nil {
			selected, err = expression.VectorizedFilter(sctx.GetExprCtx().GetEvalCtx(), vecEnabled, []expression.Expression{filters}, chunk.NewIterator4Chunk(histBounds), selected)
			if err != nil {
				return false, 0, err
			}
		}
		if len(selected) != 2*histBucketsLen {
			return false, 0, nil
		}
		// Each repeat must fit in its bucket's mass. With nondecreasing counts,
		// the accumulated repeats cannot exceed the histogram count.
		var prevCount, bucketRepeatTotalCnt, bucketRepeatSelectedCnt, lowerBoundMatchCnt int64
		for i, bucket := range hist.Buckets {
			if bucket.Count < prevCount || bucket.Repeat < 0 || bucket.Repeat > bucket.Count-prevCount {
				return false, 0, nil
			}
			prevCount = bucket.Count
			bucketRepeatTotalCnt += bucket.Repeat
			if selected[2*i] {
				lowerBoundMatchCnt++
			}
			if selected[2*i+1] {
				bucketRepeatSelectedCnt += bucket.Repeat
			}
		}
		residualCount = float64(prevCount - bucketRepeatTotalCnt)
		var lowerBoundsRatio, upperBoundsRatio, lowerBoundsSel, upperBoundsSel float64
		upperBoundsRatio = min(float64(bucketRepeatTotalCnt)/histTotalCnt, 1)
		lowerBoundsRatio = 1 - upperBoundsRatio
		if bucketRepeatTotalCnt > 0 {
			upperBoundsSel = float64(bucketRepeatSelectedCnt) / float64(bucketRepeatTotalCnt)
		}
		lowerBoundsSel = float64(lowerBoundMatchCnt) / float64(histBucketsLen)
		histSel = lowerBoundsSel*lowerBoundsRatio + upperBoundsSel*upperBoundsRatio
		histSel *= histTotalCnt / totalCnt
	}

	// A zero-hit sample of a non-prefix LIKE can miss values inside histogram
	// buckets. Within the statistics key model, exclude the TopN, NULL and
	// bucket upper-bound repeat mass from the pattern-based estimate.
	if histTotalCnt > 0 && residualCount > 0 && residualCount <= totalCnt &&
		topNSelectedCnt == 0 && histSel == 0 && !slices.Contains(selected, true) {
		if ok, sel, err := estimateZeroHitLike(sctx, filters, col, hist, topn, isIndex, residualCount/totalCnt); ok || err != nil {
			return ok, sel, err
		}
	}

	// 5. Calculate the NULL part selectivity.
	// Errors in this staged would be returned, but would not make this entire method fail.
	if keyMatcher != nil {
		// Neither LIKE nor NOT LIKE is true for NULL.
		return true, topNSel + histSel, nil
	}
	c.Reset()
	c.AppendNull(0)
	selected = selected[:0]
	selected, err = expression.VectorizedFilter(sctx.GetExprCtx().GetEvalCtx(), vecEnabled, []expression.Expression{filters}, chunk.NewIterator4Chunk(c), selected)
	if err != nil || len(selected) != 1 || !selected[0] {
		nullSel = 0
	} else {
		nullSel = float64(nullCnt) / totalCnt
	}

	// 6. Get the final result.
	res := topNSel + histSel + nullSel
	return true, res, err
}

// estimateZeroHitLike estimates a direct, positive LIKE with leading wildcards
// and a literal when the sample may omit matching values. residualSel bounds
// the estimate by the fraction of rows whose values are not accounted for.
func estimateZeroHitLike(sctx planctx.PlanContext, filter expression.Expression, col *expression.Column,
	hist *statistics.Histogram, topn *statistics.TopN, isIndex bool, residualSel float64) (bool, float64, error) {
	if !sctx.GetSessionVars().EnableEvalTopNEstimationForStrMatch() || !types.IsString(col.RetType.GetType()) || hist.NDV < 0 {
		return false, 0, nil
	}
	like, ok := filter.(*expression.ScalarFunction)
	if !ok || like.FuncName.L != ast.Like {
		return false, 0, nil
	}
	pattern, escape, ok := constLikePattern(sctx, like)
	if !ok {
		return false, 0, nil
	}
	if argCol, ok := like.GetArgs()[0].(*expression.Column); !ok || argCol.UniqueID != col.UniqueID {
		return false, 0, nil
	}
	_, patTypes := stringutil.CompilePatternInner(pattern, escape)
	if len(patTypes) == 0 || patTypes[0] == stringutil.PatMatch ||
		!slices.Contains(patTypes, stringutil.PatAny) || !slices.Contains(patTypes, stringutil.PatMatch) {
		return false, 0, nil
	}

	// Stats v2 NDV includes TopN. Treat NDV <= observed distinct keys as
	// exhaustive for estimation purposes; NDV is itself an estimate. A zero
	// NDV with residual histogram rows does not establish exhaustiveness.
	observedNDV := int64(topn.Num())
	if hist.NDV > 0 && hist.NDV <= observedNDV+int64(hist.Len())*2 {
		if hist.NDV <= observedNDV {
			return false, 0, nil
		}
		// Count the union of TopN and distinct histogram bounds. Global
		// histograms may retain TopN values as bounds even though TopN owns
		// their rows. Access the bound column directly to ignore the Sel on
		// the shared histogram chunk.
		bounds := hist.Bounds.Column(0)
		var previous string
		var encoded []byte
		for i := range bounds.Rows() {
			value := bounds.GetString(i)
			if i > 0 && value == previous {
				continue
			}
			previous = value
			if topn.Num() > 0 {
				key := bounds.GetBytes(i)
				if !isIndex {
					// Column bounds already store collation keys. Encode
					// their bytes without applying the collation again.
					var err error
					encoded, err = codec.EncodeKey(sctx.GetSessionVars().StmtCtx.TimeZone(), encoded[:0], types.NewBytesDatum(key))
					if err != nil {
						return false, 0, err
					}
					key = encoded
				}
				if topn.FindTopN(key) >= 0 {
					continue
				}
			}
			observedNDV++
			if hist.NDV <= observedNDV {
				return false, 0, nil
			}
		}
	}
	return true, min(likePatternSelectivity(pattern, escape), residualSel), nil
}

// sortKeyLikeMatcher evaluates `col [NOT] LIKE 'pattern'` on the sort keys kept in the
// stats of a string column with a non-binary collation.
type sortKeyLikeMatcher struct {
	pattern collate.SortKeyPattern
	negate  bool
}

func (m *sortKeyLikeMatcher) match(key []byte) bool {
	return m.pattern.DoMatch(key) != m.negate
}

// newSortKeyLikeMatcher returns nil unless filter is `col [NOT] LIKE const [ESCAPE const]`
// compared under col's own collation, and that collation supports matching on sort keys.
func newSortKeyLikeMatcher(sctx planctx.PlanContext, filter expression.Expression, col *expression.Column) *sortKeyLikeMatcher {
	sf, ok := filter.(*expression.ScalarFunction)
	if !ok {
		return nil
	}
	negate := false
	if sf.FuncName.L == ast.UnaryNot {
		negate = true
		if sf, ok = sf.GetArgs()[0].(*expression.ScalarFunction); !ok {
			return nil
		}
	}
	// Not ILIKE: it lower-cases ASCII letters and then compares under the binary collation,
	// so 'é' does not match '%e%' although both have the same general_ci weight.
	if sf.FuncName.L != ast.Like {
		return nil
	}
	args := sf.GetArgs()
	if len(args) != 3 {
		return nil
	}
	if argCol, ok := args[0].(*expression.Column); !ok || argCol.UniqueID != col.UniqueID {
		return nil
	}
	if _, funcCollation := sf.CharsetAndCollation(); funcCollation != col.RetType.GetCollate() {
		return nil
	}
	patternStr, escape, ok := constLikePattern(sctx, sf)
	if !ok {
		return nil
	}
	pattern, ok := collate.NewSortKeyPattern(col.RetType.GetCollate())
	if !ok {
		return nil
	}
	pattern.Compile(patternStr, escape)
	return &sortKeyLikeMatcher{pattern: pattern, negate: negate}
}

// constLikePattern returns the pattern and escape character of a LIKE or ILIKE whose
// pattern and escape arguments are non-NULL constants.
func constLikePattern(sctx planctx.PlanContext, like *expression.ScalarFunction) (pattern string, escape byte, ok bool) {
	args := like.GetArgs()
	if len(args) != 3 {
		return "", 0, false
	}
	patternArg, ok1 := args[1].(*expression.Constant)
	escapeArg, ok2 := args[2].(*expression.Constant)
	if !ok1 || !ok2 {
		return "", 0, false
	}
	evalCtx := sctx.GetExprCtx().GetEvalCtx()
	pattern, isNull, err := patternArg.EvalString(evalCtx, chunk.Row{})
	if isNull || err != nil {
		return "", 0, false
	}
	escapeInt, isNull, err := escapeArg.EvalInt(evalCtx, chunk.Row{})
	if isNull || err != nil {
		return "", 0, false
	}
	return pattern, byte(escapeInt), true
}

// Factors of likePatternSelectivity.
const (
	// likeExtraCharSelectivity is applied for every literal character after the first.
	likeExtraCharSelectivity = 0.3
	// likeAnyCharSelectivity is applied for every '_'.
	likeAnyCharSelectivity = 0.9
)

// likePatternSelectivity guesses the selectivity of a LIKE from its pattern alone.
// It knows nothing about the data, so it is only for patterns without a
// reliable estimate from statistics.
// An empty pattern uses the default string match selectivity. A non-empty pattern
// without a literal character, such as '%', filters nothing by content.
// A pattern with one literal character gets the general default selectivity, and
// every further literal character makes a match less likely, so for a pattern that
// names any character the guess only ever lowers that default. Where the '%'
// wildcards are does not change the guess.
func likePatternSelectivity(pattern string, escape byte) float64 {
	if pattern == "" {
		// Without statistics, retain the default selectivity for empty strings.
		return 0.1
	}
	_, patTypes := stringutil.CompilePatternInner(pattern, escape)
	selectivity := 1.0
	seenLiteral := false
	for _, patType := range patTypes {
		switch patType {
		case stringutil.PatMatch:
			if seenLiteral {
				selectivity *= likeExtraCharSelectivity
			} else {
				selectivity *= vardef.DefOptSelectivityFactor
			}
			seenLiteral = true
		case stringutil.PatOne:
			selectivity *= likeAnyCharSelectivity
		}
	}
	return selectivity
}

// strMatchDefaultSelectivity returns the selectivity of a string matching condition
// that could not be estimated from statistics. cond is the condition itself, or
// NOT(condition) when negate is true. With TopN-assisted estimation enabled, a LIKE
// with a constant pattern is guessed from the pattern; everything else gets the
// default selectivity of the session.
func strMatchDefaultSelectivity(sctx planctx.PlanContext, cond *expression.ScalarFunction, negate bool) float64 {
	vars := sctx.GetSessionVars()
	if vars.EnableEvalTopNEstimationForStrMatch() {
		like := cond
		if negate {
			like, _ = expression.GetExprInsideIsTruth(cond.GetArgs()[0]).(*expression.ScalarFunction)
		}
		if like != nil && (like.FuncName.L == ast.Like || like.FuncName.L == ast.Ilike) {
			if pattern, escape, ok := constLikePattern(sctx, like); ok {
				selectivity := likePatternSelectivity(pattern, escape)
				if negate {
					return 1 - selectivity
				}
				return selectivity
			}
		}
	}
	if negate {
		return vars.GetNegateStrMatchDefaultSelectivity()
	}
	return vars.GetStrMatchDefaultSelectivity()
}

// findAvailableStatsForCol finds the column or single-column index statistics
// of the column with the given UniqueID. colID is the column's ID in the
// table, whose statistics are requested for loading when they are missing.
func findAvailableStatsForCol(sctx planctx.PlanContext, coll *statistics.HistColl, uniqueID, colID int64) (isIndex bool, idx int64) {
	// try to find available stats in column stats
	if colStats := coll.GetCol(uniqueID); !statistics.ColumnStatsIsInvalid(colStats, sctx, coll, colID) && colStats.IsFullLoad() {
		return false, uniqueID
	}
	// try to find available stats in single column index stats (except for prefix index)
	for idxStatsIdx, cols := range coll.Idx2ColUniqueIDs {
		if len(cols) == 1 && cols[0] == uniqueID {
			idxStats := coll.GetIdx(idxStatsIdx)
			if !statistics.IndexStatsIsInvalid(sctx, idxStats, coll, idxStatsIdx) &&
				idxStats.Info != nil && len(idxStats.Info.Columns) == 1 && idxStats.Info.Columns[0] != nil &&
				idxStats.Info.Columns[0].Length == types.UnspecifiedLength &&
				idxStats.IsFullLoad() {
				return true, idxStatsIdx
			}
		}
	}
	return false, -1
}

// getEqualCondSelectivity gets the selectivity of the equal conditions.
func getEqualCondSelectivity(sctx planctx.PlanContext, coll *statistics.HistColl, idx *statistics.Index, bytes []byte,
	usedColsLen int, idxPointRange *ranger.Range) (result float64, err error) {
	coverAll := len(idx.Info.Columns) == usedColsLen
	// In this case, the row count is at most 1.
	if idx.Info.Unique && coverAll {
		return 1.0 / idx.TotalRowCount(), nil
	}
	val := types.NewBytesDatum(bytes)
	if outOfRangeOnIndex(idx, val) {
		realtimeCnt, _ := coll.GetScaledRealtimeAndModifyCnt(idx)
		// When the value is out of range, we could not found this value in the CM Sketch,
		// so we use heuristic methods to estimate the selectivity.
		if idx.NDV > 0 && coverAll {
			return outOfRangeEQSelectivity(sctx, idx.NDV, realtimeCnt, int64(idx.TotalRowCount())), nil
		}
		// The equal condition only uses prefix columns of the index.
		colIDs := coll.Idx2ColUniqueIDs[idx.ID]
		var ndv int64
		for i, colID := range colIDs {
			if i >= usedColsLen {
				break
			}
			if col := coll.GetCol(colID); col != nil {
				ndv = max(ndv, col.Histogram.NDV)
			}
		}
		return outOfRangeEQSelectivity(sctx, ndv, realtimeCnt, int64(idx.TotalRowCount())), nil
	}

	minRowCount, crossValidSelectivity, err := crossValidationSelectivity(sctx, coll, idx, usedColsLen, idxPointRange)
	if err != nil {
		return 0, err
	}

	idxCount := float64(idx.QueryBytes(sctx, bytes))
	if minRowCount < idxCount {
		return crossValidSelectivity, nil
	}
	return idxCount / idx.TotalRowCount(), nil
}

// outOfRangeEQSelectivity estimates selectivities for out-of-range values.
// It assumes all modifications are insertions and all new-inserted rows are uniformly distributed
// and has the same distribution with analyzed rows, which means each unique value should have the
// same number of rows(Tot/NDV) of it.
// The input sctx is just for debug trace, you can pass nil safely if that's not needed.
func outOfRangeEQSelectivity(_ planctx.PlanContext, ndv, realtimeRowCount, columnRowCount int64) (result float64) {
	increaseRowCount := realtimeRowCount - columnRowCount
	if increaseRowCount <= 0 {
		return 0 // it must be 0 since the histogram contains the whole data
	}
	if ndv < outOfRangeBetweenRate {
		ndv = outOfRangeBetweenRate // avoid inaccurate selectivity caused by small NDV
	}
	selectivity := 1 / float64(ndv)
	if selectivity*float64(columnRowCount) > float64(increaseRowCount) {
		selectivity = float64(increaseRowCount) / float64(columnRowCount)
	}
	return selectivity
}

// outOfRangeFullNDV estimates the number of qualified rows when the topN represents all NDV values
// and the searched value does not appear in the topN
func outOfRangeFullNDV(ndv, origRowCount, notNullCount, realtimeRowCount, increaseFactor float64, modifyCount int64) (result float64) {
	// TODO: align or merge this out-of-range-est methods with `Histogram.OutOfRangeRowCount`.
	// If the table hasn't been modified, it's safe to return 0.
	if modifyCount == 0 {
		return 0
	}
	// Calculate "newly added rows" using original row count. We do NOT use notNullCount here
	// because that can always be less than realtimeRowCount if NULLs exist
	newRows := realtimeRowCount - origRowCount
	// If the original row count is zero - take the min of original row count and realtimeRowCount
	if notNullCount <= 0 {
		notNullCount = min(origRowCount, realtimeRowCount)
	}
	// If realtimeRowCount has reduced below the original, we can't determine if there has been a
	// combination of inserts/updates/deletes or only deletes - any out of range estimate is unreliable
	if newRows < 0 {
		newRows = min(notNullCount, realtimeRowCount)
	}
	// if no NDV - derive an NDV using sqrt, this could happen for unanalyzed tables
	if ndv <= 0 {
		ndv = math.Sqrt(max(notNullCount, realtimeRowCount))
	} else {
		// We need to increase the ndv by increaseFactor because the estimate will be increased by
		// the caller of the function
		ndv *= increaseFactor
	}
	// If topN represents all NDV values, the NDV should be relatively small.
	// Small NDV could cause extremely inaccurate result, use `outOfRangeBetweenRate` to smooth the result.
	// For example, TopN = {(value:1, rows: 10000), (2, 10000), (3, 10000)} and newRows = 15000, we should assume most
	// newly added rows are 1, 2 or 3. Then for an out-of-range estimation like `where col=9999`, the result should be
	// close to 0, but if we still use the original NDV, the result could be extremely large: 15000/3 = 5000.
	// See #64137 for a concrete example.
	ndv = max(ndv, float64(outOfRangeBetweenRate)) // avoid inaccurate estimate caused by small NDV
	return max(1, newRows/ndv)
}

// crossValidationSelectivity gets the selectivity of multi-column equal conditions by cross validation.
func crossValidationSelectivity(
	sctx planctx.PlanContext,
	coll *statistics.HistColl,
	idx *statistics.Index,
	usedColsLen int,
	idxPointRange *ranger.Range,
) (
	minRowCount float64,
	crossValidationSelectivity float64,
	err error,
) {
	minRowCount = math.MaxFloat64
	cols := coll.Idx2ColUniqueIDs[idx.ID]
	crossValidationSelectivity = 1.0
	totalRowCount := idx.TotalRowCount()
	for i, colID := range cols {
		if i >= usedColsLen {
			break
		}
		col := coll.GetCol(colID)
		if statistics.ColumnStatsIsInvalid(col, sctx, coll, colID) {
			continue
		}
		// Since the column range is point range(LowVal is equal to HighVal), we need to set both LowExclude and HighExclude to false.
		// Otherwise we would get 0.0 estRow from GetColumnRowCount.
		rang := ranger.Range{
			LowVal:      []types.Datum{idxPointRange.LowVal[i]},
			LowExclude:  false,
			HighVal:     []types.Datum{idxPointRange.HighVal[i]},
			HighExclude: false,
			Collators:   []collate.Collator{idxPointRange.Collators[i]},
		}

		rowCountEst, err := getColumnRowCount(sctx, col, []*ranger.Range{&rang}, coll.RealtimeCount, coll.ModifyCount, col.IsHandle)
		if err != nil {
			return 0, 0, err
		}
		rowCount := rowCountEst.Est
		crossValidationSelectivity = crossValidationSelectivity * (rowCount / totalRowCount)

		if rowCount < minRowCount {
			minRowCount = rowCount
		}
	}
	return minRowCount, crossValidationSelectivity, nil
}

// CollectFilters4MVIndex and BuildPartialPaths4MVIndex are for matching JSON expressions against mv index.
// This logic is shared between the estimation logic and the access path generation logic. But the two functions are
// defined in planner/core package and hard to move here. So we use this trick to avoid the import cycle.
var (
	CollectFilters4MVIndex func(
		sctx planctx.PlanContext,
		filters []expression.Expression,
		idxCols []*expression.Column,
		idxInfo *model.IndexInfo,
	) (
		accessFilters,
		remainingFilters []expression.Expression,
		accessTp int,
	)
	BuildPartialPaths4MVIndex func(
		sctx planctx.PlanContext,
		accessFilters []expression.Expression,
		idxCols []*expression.Column,
		mvIndex *model.IndexInfo,
		histColl *statistics.HistColl,
	) (
		partialPaths []*planutil.AccessPath,
		isIntersection bool,
		ok bool,
		err error,
	)
)
