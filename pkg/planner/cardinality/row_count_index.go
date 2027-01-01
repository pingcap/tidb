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
	"bytes"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/planner/core/cost"
	"github.com/pingcap/tidb/pkg/planner/planctx"
	"github.com/pingcap/tidb/pkg/planner/util/debugtrace"
	"github.com/pingcap/tidb/pkg/planner/util/fixcontrol"
	"github.com/pingcap/tidb/pkg/sessionctx/stmtctx"
	"github.com/pingcap/tidb/pkg/statistics"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/ranger"
)

// GetRowCountByIndexRanges estimates the row count by a slice of Range.
// idxCols is used to recognize virtual columns inside expBackoffEstimation.
// It can be nil, in which case virtual-column fallback is skipped.
// When exp-backoff cannot estimate a virtual column, prefer the composite-index estimate as a fallback.
// This may improve estimation but remains subject to encoded index histogram interpolation accuracy.
func GetRowCountByIndexRanges(sctx planctx.PlanContext, coll *statistics.HistColl, idxID int64, indexRanges []*ranger.Range, idxCols []*expression.Column) (result statistics.RowEstimate, err error) {
	var name string
	if sctx.GetSessionVars().StmtCtx.EnableOptimizerDebugTrace {
		debugtrace.EnterContextCommon(sctx)
		debugTraceGetRowCountInput(sctx, idxID, indexRanges)
		defer func() {
			debugtrace.RecordAnyValuesWithNames(sctx, "Name", name, "Result", result.Est)
			debugtrace.LeaveContextCommon(sctx)
		}()
	}
	sc := sctx.GetSessionVars().StmtCtx
	idx := coll.GetIdx(idxID)
	colNames := make([]string, 0, 8)
	if idx != nil {
		if idx.Info != nil {
			name = idx.Info.Name.O
			for _, col := range idx.Info.Columns {
				colNames = append(colNames, col.Name.O)
			}
		}
	}
	recordUsedItemStatsStatus(sctx, idx, coll.PhysicalID, idxID)
	// Fast-path: a full-range scan over a non-MV index returns exactly RealtimeCount
	// regardless of histogram availability, so we can short-circuit before
	// IndexStatsIsInvalid — which would otherwise queue an unnecessary async
	// histogram load whenever the index stats are not fully loaded.
	if idx != nil && canSkipIndexEstimation(idx, indexRanges) {
		realtimeCnt, _ := coll.GetScaledRealtimeAndModifyCnt(idx)
		return statistics.DefaultRowEst(float64(realtimeCnt)), nil
	}
	if statistics.IndexStatsIsInvalid(sctx, idx, coll, idxID) {
		colsLen := -1
		if idx != nil && idx.Info.Unique {
			colsLen = len(idx.Info.Columns)
		}
		// The index has no statistics, but its columns may. Estimate from the column statistics so that
		// the result agrees with the skyline pruning, which treats such an index as having statistics.
		var ok bool
		result, ok, err = getRowCountByColumnStatsForIndex(sctx, coll, indexRanges, idxCols, colsLen)
		if err != nil || ok {
			if err == nil && sc.EnableOptimizerCETrace && idx != nil {
				ceTraceRange(sctx, coll.PhysicalID, colNames, indexRanges, "Index Stats-Column Stats", uint64(result.Est))
			}
			return result, errors.Trace(err)
		}
		var pseudoResult float64
		pseudoResult, err = getPseudoRowCountByIndexRanges(sc.TypeCtx(), indexRanges, float64(coll.RealtimeCount), colsLen)
		if err == nil && sc.EnableOptimizerCETrace && idx != nil {
			ceTraceRange(sctx, coll.PhysicalID, colNames, indexRanges, "Index Stats-Pseudo", uint64(pseudoResult))
		}
		return statistics.DefaultRowEst(pseudoResult), err
	}
	realtimeCnt, modifyCount := coll.GetScaledRealtimeAndModifyCnt(idx)
	if sctx.GetSessionVars().StmtCtx.EnableOptimizerDebugTrace {
		debugtrace.RecordAnyValuesWithNames(sctx,
			"Histogram NotNull Count", idx.Histogram.NotNullCount(),
			"TopN total count", idx.TopN.TotalCount(),
			"Increase Factor", idx.GetIncreaseFactor(realtimeCnt),
		)
	}
	if idx.CMSketch != nil && idx.StatsVer == statistics.Version1 {
		var v1Result float64
		v1Result, err = getIndexRowCountForStatsV1(sctx, coll, idxID, indexRanges)
		result = statistics.DefaultRowEst(v1Result)
	} else {
		result, err = getIndexRowCountForStatsV2(sctx, idx, coll, indexRanges, idxCols, realtimeCnt, modifyCount)
	}
	if sc.EnableOptimizerCETrace {
		ceTraceRange(sctx, coll.PhysicalID, colNames, indexRanges, "Index Stats", uint64(result.Est))
	}
	return result, errors.Trace(err)
}

func getIndexRowCountForStatsV1(sctx planctx.PlanContext, coll *statistics.HistColl, idxID int64, indexRanges []*ranger.Range) (float64, error) {
	sc := sctx.GetSessionVars().StmtCtx
	debugTrace := sc.EnableOptimizerDebugTrace
	if debugTrace {
		debugtrace.EnterContextCommon(sctx)
		defer debugtrace.LeaveContextCommon(sctx)
	}
	idx := coll.GetIdx(idxID)
	totalCount := float64(0)
	for _, ran := range indexRanges {
		if debugTrace {
			debugTraceStartEstimateRange(sctx, ran, nil, nil, totalCount)
		}
		rangePosition := getOrdinalOfRangeCond(sc, ran)
		var rangeVals []types.Datum
		// Try to enum the last range values.
		if rangePosition != len(ran.LowVal) {
			rangeVals = statistics.EnumRangeValues(ran.LowVal[rangePosition], ran.HighVal[rangePosition], ran.LowExclude, ran.HighExclude)
			if rangeVals != nil {
				rangePosition++
			}
		}
		// If first one is range, just use the previous way to estimate; if it is [NULL, NULL] range
		// on single-column index, use previous way as well, because CMSketch does not contain null
		// values in this case.
		if rangePosition == 0 || isSingleColIdxNullRange(idx, ran) {
			realtimeCnt, modifyCount := coll.GetScaledRealtimeAndModifyCnt(idx)
			countEst, err := getIndexRowCountForStatsV2(sctx, idx, nil, []*ranger.Range{ran}, nil, realtimeCnt, modifyCount)
			if err != nil {
				return 0, errors.Trace(err)
			}
			count := countEst.Est
			if debugTrace {
				debugTraceEndEstimateRange(sctx, count, debugTraceRange)
			}
			totalCount += count
			continue
		}
		var selectivity float64
		// use CM Sketch to estimate the equal conditions
		if rangeVals == nil {
			bytes, err := codec.EncodeKey(sc.TimeZone(), nil, ran.LowVal[:rangePosition]...)
			err = sc.HandleError(err)
			if err != nil {
				return 0, errors.Trace(err)
			}
			selectivity, err = getEqualCondSelectivity(sctx, coll, idx, bytes, rangePosition, ran)
			if err != nil {
				return 0, errors.Trace(err)
			}
		} else {
			bytes, err := codec.EncodeKey(sc.TimeZone(), nil, ran.LowVal[:rangePosition-1]...)
			err = sc.HandleError(err)
			if err != nil {
				return 0, errors.Trace(err)
			}
			prefixLen := len(bytes)
			for _, val := range rangeVals {
				bytes = bytes[:prefixLen]
				bytes, err = codec.EncodeKey(sc.TimeZone(), bytes, val)
				err = sc.HandleError(err)
				if err != nil {
					return 0, err
				}
				res, err := getEqualCondSelectivity(sctx, coll, idx, bytes, rangePosition, ran)
				if err != nil {
					return 0, errors.Trace(err)
				}
				selectivity += res
			}
		}
		// use histogram to estimate the range condition
		if rangePosition != len(ran.LowVal) {
			rang := ranger.Range{
				LowVal:      []types.Datum{ran.LowVal[rangePosition]},
				LowExclude:  ran.LowExclude,
				HighVal:     []types.Datum{ran.HighVal[rangePosition]},
				HighExclude: ran.HighExclude,
				Collators:   []collate.Collator{ran.Collators[rangePosition]},
			}
			var count float64
			var err error
			colUniqueIDs := coll.Idx2ColUniqueIDs[idxID]
			var colUniqueID int64
			if rangePosition >= len(colUniqueIDs) {
				colUniqueID = -1
			} else {
				colUniqueID = colUniqueIDs[rangePosition]
			}
			// prefer index stats over column stats
			if idxIDs, ok := coll.ColUniqueID2IdxIDs[colUniqueID]; ok && len(idxIDs) > 0 {
				idxID := idxIDs[0]
				var countEst statistics.RowEstimate
				countEst, err = GetRowCountByIndexRanges(sctx, coll, idxID, []*ranger.Range{&rang}, nil)
				count = countEst.Est
			} else {
				var countEst statistics.RowEstimate
				countEst, err = GetRowCountByColumnRanges(sctx, coll, colUniqueID, []*ranger.Range{&rang})
				count = countEst.Est
			}
			if err != nil {
				return 0, errors.Trace(err)
			}
			selectivity = selectivity * count / idx.TotalRowCount()
		}
		count := selectivity * idx.TotalRowCount()
		if debugTrace {
			debugTraceEndEstimateRange(sctx, count, debugTraceRange)
		}
		totalCount += count
	}
	if totalCount > idx.TotalRowCount() {
		totalCount = idx.TotalRowCount()
	}
	return totalCount, nil
}

// isSingleColIdxNullRange checks if a range is [NULL, NULL] on a single-column index.
func isSingleColIdxNullRange(idx *statistics.Index, ran *ranger.Range) bool {
	if len(idx.Info.Columns) > 1 {
		return false
	}
	l, h := ran.LowVal[0], ran.HighVal[0]
	if l.IsNull() && h.IsNull() {
		return true
	}
	return false
}

// It uses the modifyCount to validate, and realtimeRowCount to adjust the influence of modifications on the table.
func getIndexRowCountForStatsV2(sctx planctx.PlanContext, idx *statistics.Index, coll *statistics.HistColl, indexRanges []*ranger.Range, idxCols []*expression.Column, realtimeRowCount, modifyCount int64) (statistics.RowEstimate, error) {
	sc := sctx.GetSessionVars().StmtCtx
	debugTrace := sc.EnableOptimizerDebugTrace
	if debugTrace {
		debugtrace.EnterContextCommon(sctx)
		defer debugtrace.LeaveContextCommon(sctx)
	}
	var totalCount statistics.RowEstimate
	isSingleColIdx := len(idx.Info.Columns) == 1
	for _, indexRange := range indexRanges {
		// count is the estimate of this range. maxExtra is what its worst case adds to it.
		var count, maxExtra float64
		lb, err := codec.EncodeKey(sc.TimeZone(), nil, indexRange.LowVal...)
		err = sc.HandleError(err)
		if err != nil {
			return statistics.DefaultRowEst(0), err
		}
		rb, err := codec.EncodeKey(sc.TimeZone(), nil, indexRange.HighVal...)
		err = sc.HandleError(err)
		if err != nil {
			return statistics.DefaultRowEst(0), err
		}
		if debugTrace {
			debugTraceStartEstimateRange(sctx, indexRange, lb, rb, totalCount.Est)
		}
		fullLen := len(indexRange.LowVal) == len(indexRange.HighVal) && len(indexRange.LowVal) == len(idx.Info.Columns)
		if bytes.Equal(lb, rb) {
			// case 1: it's a point
			if indexRange.LowExclude || indexRange.HighExclude {
				if debugTrace {
					debugTraceEndEstimateRange(sctx, 0, debugTraceImpossible)
				}
				continue
			}
			if fullLen {
				// At most 1 in this case.
				if idx.Info.Unique {
					if !indexRange.IsOnlyNull() {
						totalCount.AddAll(1)
						if debugTrace {
							debugTraceEndEstimateRange(sctx, 1, debugTraceUniquePoint)
						}
						continue
					}
					totalCount = statistics.DefaultRowEst(float64(idx.NullCount))
					if debugTrace {
						debugTraceEndEstimateRange(sctx, float64(idx.NullCount), debugTraceUniquePoint)
					}
					continue
				}
				count = equalRowCountOnIndex(sctx, idx, lb, realtimeRowCount, modifyCount)
				// If the current table row count has changed, we should scale the row count accordingly.
				count *= idx.GetIncreaseFactor(realtimeRowCount)
				if debugTrace {
					debugTraceEndEstimateRange(sctx, count, debugTracePoint)
				}
				totalCount.AddAll(count)
				continue
			}
		}

		// case 2: it's an interval
		// The final interval is [low, high)
		if indexRange.LowExclude {
			lb = kv.Key(lb).PrefixNext()
		}
		if !indexRange.HighExclude {
			rb = kv.Key(rb).PrefixNext()
		}
		l := types.NewBytesDatum(lb)
		r := types.NewBytesDatum(rb)
		lowIsNull := bytes.Equal(lb, nullKeyBytes)
		if isSingleColIdx && lowIsNull {
			count += float64(idx.Histogram.NullCount)
		}
		expBackoffSuccess := false
		// Due to the limitation of calcFraction and convertDatumToScalar, the histogram actually won't estimate anything.
		// If the first column's range is point.
		if rangePosition := getOrdinalOfRangeCond(sc, indexRange); rangePosition > 0 && idx.StatsVer >= statistics.Version2 && coll != nil {
			var expBackoffSel, expBackoffMaxSel float64
			expBackoffSel, expBackoffMaxSel, expBackoffSuccess, err = expBackoffEstimation(sctx, idx, coll, indexRange, idxCols)
			if err != nil {
				return statistics.DefaultRowEst(0), err
			}
			if expBackoffSuccess {
				expBackoffCnt := expBackoffSel * idx.TotalRowCount()

				upperLimit := expBackoffCnt
				// Use the multi-column stats to calculate the max possible row count of [l, r)
				if idx.Histogram.Len() > 0 {
					_, lowerBkt, _, _ := idx.Histogram.LocateBucket(sctx, l)
					_, upperBkt, _, _ := idx.Histogram.LocateBucket(sctx, r)
					if debugTrace {
						statistics.DebugTraceBuckets(sctx, &idx.Histogram, []int{lowerBkt - 1, upperBkt})
					}
					// Use Count of the Bucket before l as the lower bound.
					preCount := float64(0)
					if lowerBkt > 0 {
						preCount = float64(idx.Histogram.Buckets[lowerBkt-1].Count)
					}
					// Use Count of the Bucket where r exists as the upper bound.
					upperCnt := float64(idx.Histogram.Buckets[upperBkt].Count)
					upperLimit = upperCnt - preCount
					upperLimit += float64(idx.TopN.BetweenCount(sctx, lb, rb))
				}

				// If the result of exponential backoff strategy is larger than the result from multi-column stats,
				// 	use the upper limit from multi-column histogram instead.
				if expBackoffCnt > upperLimit {
					expBackoffCnt = upperLimit
				}
				count += expBackoffCnt
				// The worst case of a column is rows that are outside its histogram, which the
				// histogram of the index does not have either, so upperLimit does not apply to it.
				if expBackoffMaxSel > expBackoffSel {
					maxExtra += max(expBackoffMaxSel*idx.TotalRowCount()-expBackoffCnt, 0)
				}
			}
		}
		if !expBackoffSuccess {
			count += betweenRowCountOnIndex(sctx, idx, l, r)
		}

		// If the current table row count has changed, we should scale the row count accordingly.
		increaseFactor := idx.GetIncreaseFactor(realtimeRowCount)
		count *= increaseFactor
		maxExtra *= increaseFactor

		// Calculate if the estimate already covers the full range of realtimeRowCount.
		// Use a tolerance factor to avoid precision issues.
		atFullRange := count >= float64(realtimeRowCount)*(1-cost.ToleranceFactor)
		// handling the out-of-range part if the estimate does not cover the full range.
		var outOfRangeCnt statistics.RowEstimate
		if !atFullRange && ((outOfRangeOnIndex(idx, l) && !(isSingleColIdx && lowIsNull)) || outOfRangeOnIndex(idx, r)) {
			histNDV := idx.NDV
			// Exclude the TopN in Stats Version 2
			if idx.StatsVer == statistics.Version2 {
				colIDs := coll.Idx2ColUniqueIDs[idx.Histogram.ID]
				// Retrieve column statistics for the 1st index column
				c := coll.GetCol(colIDs[0])
				// If this is single column predicate - use the column's information rather than index.
				// Index histograms are converted to string. Column uses original type - which can be more accurate for out of range
				isSingleColRange := len(indexRange.LowVal) == len(indexRange.HighVal) && len(indexRange.LowVal) == 1
				// A partial index keeps its own histogram: the column's describes every row of the
				// table, while the row counts given here are those of the index.
				if isSingleColRange && !idx.Info.HasCondition() && c != nil && c.Histogram.NDV > 0 && c.Histogram.Len() > 0 {
					histNDV = c.Histogram.NDV - int64(c.TopN.Num())
					outOfRangeCnt = c.Histogram.OutOfRangeRowCount(sctx, &indexRange.LowVal[0], &indexRange.HighVal[0], realtimeRowCount, modifyCount, histNDV)
				} else {
					// TODO: Extend original datatype out-of-range estimation to multi-column
					histNDV -= int64(idx.TopN.Num())
					outOfRangeCnt = idx.Histogram.OutOfRangeRowCount(sctx, &l, &r, realtimeRowCount, modifyCount, histNDV)
				}
			} else {
				outOfRangeCnt = idx.Histogram.OutOfRangeRowCount(sctx, &l, &r, realtimeRowCount, modifyCount, histNDV)
			}
		}

		rangeCnt := statistics.DefaultRowEst(count)
		rangeCnt.MaxEst += maxExtra
		rangeCnt.Add(outOfRangeCnt)

		if debugTrace {
			debugTraceEndEstimateRange(sctx, rangeCnt.Est, debugTraceRange)
		}
		totalCount.Add(rangeCnt)
	}
	allowZeroEst := fixcontrol.GetBoolWithDefault(
		sctx.GetSessionVars().GetOptimizerFixControlMap(),
		fixcontrol.Fix47400,
		false,
	)
	// Don't allow the final result to go below 1 row
	minCount := float64(1)
	if allowZeroEst {
		minCount = 0
	}
	totalCount.Clamp(minCount, float64(realtimeRowCount))
	return totalCount, nil
}

var nullKeyBytes, _ = codec.EncodeKey(time.UTC, nil, types.NewDatum(nil))

// StatsProvider defines the interface for statistics that can provide the necessary
// information for row count estimation with uniform distribution.
type StatsProvider interface {
	// GetHistogram returns the histogram for this stats object
	GetHistogram() *statistics.Histogram
	// GetTopN returns the TopN for this stats object
	GetTopN() *statistics.TopN
	// TotalRowCount returns the total row count
	TotalRowCount() float64
	// GetIncreaseFactor returns the increase factor for the given realtime row count
	GetIncreaseFactor(realtimeRowCount int64) float64
}

// estimateRowCountWithUniformDistribution estimates row count using uniform distribution assumption
// for values not covered by TopN or histograms. This function handles the common logic used by
// both equalRowCountOnIndex and equalRowCountOnColumn.
func estimateRowCountWithUniformDistribution(
	_ planctx.PlanContext,
	stats StatsProvider,
	realtimeRowCount int64,
	modifyCount int64,
) float64 {
	if stats == nil {
		// Return a default estimate when stats are nil
		return 1
	}
	histogram := stats.GetHistogram()
	topN := stats.GetTopN()
	// Calculate histNDV excluding TopN from NDV
	histNDV := float64(histogram.NDV - int64(topN.Num()))
	notNullCount := histogram.NotNullCount()

	// Branch 1: all NDV's are in TopN, and no histograms.
	if histNDV <= 0 || notNullCount == 0 {
		// We have no histograms, but c.Histogram.NDV > c.TopN.Num().
		// This can happen when sampling collects fewer than all NDV.
		if histNDV > 0 && modifyCount == 0 {
			topNMinCount := uint64(0)
			if topN != nil && len(topN.TopN) > 0 {
				topNMinCount = topN.TopN[0].Count
				for _, item := range topN.TopN {
					topNMinCount = min(topNMinCount, item.Count)
				}
			}
			return max(float64(topNMinCount-1), 1)
		}
		// If histNDV is zero - we have all NDV's in TopN - and no histograms. This function uses
		// idx.TotalRowCount rather than idx.Histogram.NotNullCount() since the histograms are empty.
		//
		// If the table hasn't been modified, it's safe to return 0.
		if modifyCount == 0 {
			return 0
		}
		// ELSE calculate an approximate estimate based upon newly inserted rows.
		//
		// Reset to the original NDV, or if no NDV - derive an NDV using sqrt
		if stats.GetHistogram().NDV > 0 {
			histNDV = float64(stats.GetHistogram().NDV)
		} else {
			histNDV = math.Sqrt(max(stats.TotalRowCount(), float64(realtimeRowCount)))
		}
		// If topN represents all NDV values, the NDV should be relatively small.
		// Small NDV could cause extremely inaccurate result, use `outOfRangeBetweenRate` to smooth the result.
		// For example, TopN = {(value:1, rows: 10000), (2, 10000), (3, 10000)} and newRows = 15000, we should assume most
		// newly added rows are 1, 2 or 3. Then for an out-of-range estimation like `where col=9999`, the result should be
		// close to 0, but if we still use the original NDV, the result could be extremely large: 15000/3 = 5000.
		// See #64137 for a concrete example.
		histNDV = max(histNDV, float64(outOfRangeBetweenRate)) // avoid inaccurate estimate caused by small NDV
		// As a conservative estimate - take the smaller of the orignal totalRows or the additions.
		// "realtimeRowCount - original count" is a better measure of inserts than modifyCount
		totalRowCount := min(stats.TotalRowCount(), float64(realtimeRowCount)-stats.TotalRowCount())
		return max(1, totalRowCount/histNDV)
	}
	// branch 2: some NDV's are in histograms
	// Calculate the average histogram rows (which excludes topN) and NDV that excluded topN
	avgRowEstimate := notNullCount / histNDV

	return avgRowEstimate
}

// equalRowCountOnIndex estimates the row count by a slice of Range and a Datum.
func equalRowCountOnIndex(sctx planctx.PlanContext, idx *statistics.Index, b []byte, realtimeRowCount, modifyCount int64) (result float64) {
	if sctx.GetSessionVars().StmtCtx.EnableOptimizerDebugTrace {
		debugtrace.EnterContextCommon(sctx)
		debugtrace.RecordAnyValuesWithNames(sctx, "Encoded Value", b)
		defer func() {
			debugtrace.RecordAnyValuesWithNames(sctx, "Result", result)
			debugtrace.LeaveContextCommon(sctx)
		}()
	}
	if len(idx.Info.Columns) == 1 {
		if bytes.Equal(b, nullKeyBytes) {
			return float64(idx.Histogram.NullCount)
		}
	}
	val := types.NewBytesDatum(b)
	if idx.StatsVer < statistics.Version2 {
		if idx.Histogram.NDV > 0 && outOfRangeOnIndex(idx, val) {
			return outOfRangeEQSelectivity(sctx, idx.Histogram.NDV, realtimeRowCount, int64(idx.TotalRowCount())) * idx.TotalRowCount()
		}
		if idx.CMSketch != nil {
			return float64(idx.QueryBytes(sctx, b))
		}
		histRowCount, _ := idx.Histogram.EqualRowCount(sctx, val, false)
		return histRowCount
	}
	// stats version == 2
	// 1. try to find this value in TopN
	if idx.TopN != nil {
		count, found := idx.TopN.QueryTopN(sctx, b)
		if found {
			return float64(count)
		}
	}
	// 2. try to find this value in bucket.Repeat(the last value in every bucket)
	histCnt, matched := idx.Histogram.EqualRowCount(sctx, val, true)
	// Calculate histNDV here as it's needed for both the underrepresented check and later calculations
	histNDV := float64(idx.Histogram.NDV - int64(idx.TopN.Num()))
	// A zero Repeat means no point frequency was recorded for this upper
	// bound, not that the value has no rows. See equalRowCount in
	// row_count_column.go.
	// also check if this last bucket end value is underrepresented
	if matched && histCnt > 0 && !IsLastBucketEndValueUnderrepresented(sctx,
		&idx.Histogram, val, histCnt, histNDV, realtimeRowCount, modifyCount) {
		return histCnt
	}
	// 3. use uniform distribution assumption for the rest (even when this value is not covered by the range of stats)
	// branch1: histDNV <= 0 means that all NDV's are in TopN, and no histograms.
	// branch2: histDNA > 0 basically means while there is still a case, c.Histogram.NDV >
	// c.TopN.Num() a little bit, but the histogram is still empty. In this case, we should use the branch1 and for the diff
	// in NDV, it's mainly comes from the NDV is conducted and calculated ahead of sampling.
	return estimateRowCountWithUniformDistribution(sctx, idx, realtimeRowCount, modifyCount)
}

// getRowCountByColumnStatsForIndex estimates the row count of indexRanges from the column statistics of
// idxCols, for an index that has no statistics of its own. Multi-column ranges use exponential backoff,
// because multiplying single column selectivities can badly underestimate an index whose columns each
// have a low NDV. ok is false, and the caller should fall back to pseudo estimation, when idxCols is
// unavailable or some column covered by a range lacks valid statistics (e.g. a virtual column).
// uniqueColsLen is the number of columns of a unique index, or -1 for a non-unique index: a point
// range over all of its columns matches at most one row.
func getRowCountByColumnStatsForIndex(sctx planctx.PlanContext, coll *statistics.HistColl, indexRanges []*ranger.Range,
	idxCols []*expression.Column, uniqueColsLen int) (count statistics.RowEstimate, ok bool, err error) {
	if coll == nil || coll.RealtimeCount <= 0 || len(idxCols) == 0 || len(indexRanges) == 0 {
		return statistics.DefaultRowEst(0), false, nil
	}
	colsIDs := make([]int64, len(idxCols))
	for i, col := range idxCols {
		if col == nil {
			return statistics.DefaultRowEst(0), false, nil
		}
		colsIDs[i] = col.UniqueID
	}
	for _, ran := range indexRanges {
		if len(ran.LowVal) == 0 || len(ran.LowVal) > len(idxCols) {
			return statistics.DefaultRowEst(0), false, nil
		}
		for _, colID := range colsIDs[:len(ran.LowVal)] {
			if statistics.ColumnStatsIsInvalid(coll.GetCol(colID), sctx, coll, colID) {
				return statistics.DefaultRowEst(0), false, nil
			}
		}
	}
	tc := sctx.GetSessionVars().StmtCtx.TypeCtx()
	realtimeCount := float64(coll.RealtimeCount)
	for _, ran := range indexRanges {
		if uniqueColsLen > 0 && !ran.LowExclude && !ran.HighExclude {
			eqLen, err := ran.PrefixEqualLen(tc)
			if err != nil {
				return statistics.DefaultRowEst(0), false, errors.Trace(err)
			}
			if eqLen == uniqueColsLen {
				count.AddAll(1)
				continue
			}
		}
		if len(ran.LowVal) == 1 {
			cnt, err := GetRowCountByColumnRanges(sctx, coll, colsIDs[0], []*ranger.Range{ran})
			if err != nil {
				return statistics.DefaultRowEst(0), false, errors.Trace(err)
			}
			count.Add(cnt)
			continue
		}
		sel, maxSel, success, err := expBackoffEstimationByColIDs(sctx, coll, colsIDs, 0, len(idxCols), false, ran, idxCols)
		if err != nil {
			return statistics.DefaultRowEst(0), false, errors.Trace(err)
		}
		if !success {
			return statistics.DefaultRowEst(0), false, nil
		}
		rangeCnt := statistics.DefaultRowEst(sel * realtimeCount)
		rangeCnt.MaxEst = max(rangeCnt.MaxEst, maxSel*realtimeCount)
		count.Add(rangeCnt)
	}
	count.Clamp(1, realtimeCount)
	return count, true, nil
}

// expBackoffEstimation estimate the multi-col cases following the Exponential Backoff. See comment below for details.
// maxSel is the same estimation made from the worst case of each column (RowEstimate.MaxEst). It equals sel
// unless some column has a worst case above its estimate.
func expBackoffEstimation(sctx planctx.PlanContext, idx *statistics.Index, coll *statistics.HistColl, indexRange *ranger.Range, idxCols []*expression.Column) (sel, maxSel float64, success bool, err error) {
	idxHasStats := idx.Histogram.Len() > 0 || idx.TopN.Num() > 0
	return expBackoffEstimationByColIDs(sctx, coll, coll.Idx2ColUniqueIDs[idx.Histogram.ID], idx.NDV, len(idx.Info.Columns), idxHasStats, indexRange, idxCols)
}

// expBackoffEstimationByColIDs is the core of expBackoffEstimation. It does not require index statistics:
// colsIDs are the unique IDs of the index columns, idxNDV is the index NDV (0 if unknown), numIdxCols is the
// number of index columns, and idxHasStats indicates whether the index itself has a histogram or TopN.
func expBackoffEstimationByColIDs(sctx planctx.PlanContext, coll *statistics.HistColl, colsIDs []int64, idxNDV int64, numIdxCols int, idxHasStats bool,
	indexRange *ranger.Range, idxCols []*expression.Column) (sel, maxSel float64, success bool, err error) {
	if sctx.GetSessionVars().StmtCtx.EnableOptimizerDebugTrace {
		debugtrace.EnterContextCommon(sctx)
		defer func() {
			debugtrace.RecordAnyValuesWithNames(sctx,
				"Result", sel,
				"Success", success,
				"error", err,
			)
			debugtrace.LeaveContextCommon(sctx)
		}()
	}
	tmpRan := []*ranger.Range{
		{
			LowVal:    make([]types.Datum, 1),
			HighVal:   make([]types.Datum, 1),
			Collators: make([]collate.Collator, 1),
		},
	}
	singleColumnEstResults := make([]float64, 0, len(indexRange.LowVal))
	singleColumnMaxResults := make([]float64, 0, len(indexRange.LowVal))
	hasWorstCase := false
	// The following codes uses Exponential Backoff to reduce the impact of independent assumption. It works like:
	//   1. Calc the selectivity of each column.
	//   2. Sort them and choose the first 4 most selective filter and the corresponding selectivity is sel_1, sel_2, sel_3, sel_4 where i < j => sel_i < sel_j.
	//   3. The final selectivity would be sel_1 * sel_2^{1/2} * sel_3^{1/4} * sel_4^{1/8}.
	// This calculation reduced the independence assumption and can work well better than it.
	for i := 0; i < len(indexRange.LowVal); i++ {
		tmpRan[0].LowVal[0] = indexRange.LowVal[i]
		tmpRan[0].HighVal[0] = indexRange.HighVal[i]
		tmpRan[0].Collators[0] = indexRange.Collators[0]
		if i == len(indexRange.LowVal)-1 {
			tmpRan[0].LowExclude = indexRange.LowExclude
			tmpRan[0].HighExclude = indexRange.HighExclude
		}
		colID := colsIDs[i]
		var (
			count          float64
			selectivity    float64
			maxSelectivity float64
			err            error
			foundStats     bool
		)
		if !statistics.ColumnStatsIsInvalid(coll.GetCol(colID), sctx, coll, colID) {
			foundStats = true
			var countEst statistics.RowEstimate
			countEst, err = GetRowCountByColumnRanges(sctx, coll, colID, tmpRan)
			count = countEst.Est
			selectivity = count / float64(coll.RealtimeCount)
			maxSelectivity = countEst.MaxEst / float64(coll.RealtimeCount)
		}
		if idxIDs, ok := coll.ColUniqueID2IdxIDs[colID]; ok && !foundStats && len(indexRange.LowVal) > 1 {
			// Note the `len(indexRange.LowVal) > 1` condition here, it means we only recursively call
			// `GetRowCountByIndexRanges()` when the input `indexRange` is a multi-column range. This
			// check avoids infinite recursion.
			for _, idxID := range idxIDs {
				idxStats := coll.GetIdx(idxID)
				if idxStats == nil || statistics.IndexStatsIsInvalid(sctx, idxStats, coll, idxID) {
					continue
				}
				foundStats = true
				var countEst statistics.RowEstimate
				countEst, err = GetRowCountByIndexRanges(sctx, coll, idxID, tmpRan, nil)
				count = countEst.Est
				if err == nil {
					break
				}
				realtimeCnt, _ := coll.GetScaledRealtimeAndModifyCnt(idxStats)
				selectivity = count / float64(realtimeCnt)
			}
		}
		if !foundStats {
			// A virtual column never has column statistics, so skipping it would
			// drop what may be the most selective column of the index. Fall back
			// to the index-stats-based estimation instead, provided the index has
			// statistics. See https://github.com/pingcap/tidb/issues/69134.
			// Any other column lacking statistics keeps the existing behavior:
			// skip it and estimate from the remaining columns.
			if i < len(idxCols) && idxCols[i] != nil && idxCols[i].VirtualExpr != nil && idxHasStats {
				return 0, 0, false, nil
			}
			continue
		}
		if err != nil {
			return 0, 0, false, err
		}
		singleColumnEstResults = append(singleColumnEstResults, selectivity)
		if maxSelectivity > selectivity {
			hasWorstCase = true
		} else {
			maxSelectivity = selectivity
		}
		singleColumnMaxResults = append(singleColumnMaxResults, maxSelectivity)
	}
	// Sort them.
	slices.Sort(singleColumnEstResults)
	slices.Sort(singleColumnMaxResults)
	l := len(singleColumnEstResults)
	failpoint.Inject("cleanEstResults", func() {
		singleColumnEstResults = singleColumnEstResults[:0]
		l = 0
	})
	if l == 1 {
		return singleColumnEstResults[0], singleColumnMaxResults[0], true, nil
	} else if l == 0 {
		return 0, 0, false, nil
	}
	// Do not allow the exponential backoff to go below the available index bound. If the number of predicates
	// is less than the number of index columns - use 90% of the bound to differentiate a subset from full index match.
	// If there is an individual column selectivity that goes below this bound, use that selectivity only.
	histNDV := coll.RealtimeCount
	if idxNDV > 0 {
		histNDV = idxNDV
	}
	idxLowBound := 1 / float64(min(histNDV, coll.RealtimeCount))
	// Adjust idxLowBound upwards if we have not used all index columns.
	if l < numIdxCols {
		idxLowBound /= 0.9
	}
	sel = expBackoffSelectivity(singleColumnEstResults, idxLowBound)
	maxSel = sel
	if hasWorstCase {
		maxSel = max(sel, expBackoffSelectivity(singleColumnMaxResults, idxLowBound))
	}
	return sel, maxSel, true, nil
}

// expBackoffSelectivity applies exponential backoff to at least two single column selectivities,
// sorted in ascending order. See expBackoffEstimationByColIDs.
func expBackoffSelectivity(sels []float64, idxLowBound float64) float64 {
	l := len(sels)
	minTwoCol := min(sels[0], sels[1], idxLowBound)
	multTwoCol := sels[0] * math.Sqrt(sels[1])
	if l == 2 {
		return max(minTwoCol, multTwoCol)
	}
	minThreeCol := min(minTwoCol, sels[2])
	multThreeCol := multTwoCol * math.Sqrt(math.Sqrt(sels[2]))
	if l == 3 {
		return max(minThreeCol, multThreeCol)
	}
	minFourCol := min(minThreeCol, sels[3])
	multFourCol := multThreeCol * math.Sqrt(math.Sqrt(math.Sqrt(sels[3])))
	return max(minFourCol, multFourCol)
}

// outOfRangeOnIndex checks if the datum is out of the range.
func outOfRangeOnIndex(idx *statistics.Index, val types.Datum) bool {
	if !idx.Histogram.OutOfRange(val) {
		return false
	}
	if idx.Histogram.Len() > 0 && matchPrefix(idx.Histogram.Bounds.GetRow(0), 0, &val) {
		return false
	}
	return true
}

// matchPrefix checks whether ad is the prefix of value
func matchPrefix(row chunk.Row, colIdx int, ad *types.Datum) bool {
	switch ad.Kind() {
	case types.KindString, types.KindBytes, types.KindBinaryLiteral, types.KindMysqlBit:
		return strings.HasPrefix(row.GetString(colIdx), ad.GetString())
	}
	return false
}

// betweenRowCountOnIndex estimates the row count for interval [l, r).
// The input sctx is just for debug trace, you can pass nil safely if that's not needed.
func betweenRowCountOnIndex(sctx planctx.PlanContext, idx *statistics.Index, l, r types.Datum) float64 {
	histBetweenCnt := idx.Histogram.BetweenRowCount(sctx, l, r)
	if idx.StatsVer == statistics.Version1 {
		return histBetweenCnt
	}
	return float64(idx.TopN.BetweenCount(sctx, l.GetBytes(), r.GetBytes())) + histBetweenCnt
}

// getOrdinalOfRangeCond gets the ordinal of the position range condition,
// if not exist, it returns the end position.
func getOrdinalOfRangeCond(sc *stmtctx.StatementContext, ran *ranger.Range) int {
	for i := range ran.LowVal {
		a, b := ran.LowVal[i], ran.HighVal[i]
		cmp, err := a.Compare(sc.TypeCtx(), &b, ran.Collators[0])
		if err != nil {
			return 0
		}
		if cmp != 0 {
			return i
		}
	}
	return len(ran.LowVal)
}

// canSkipIndexEstimation checks whether expensive index row count estimation
// (V1/V2) can be skipped because the ranges cover all rows. Returns true only when:
//  1. The ranges include a truly full range including NULLs ([NULL, +inf)),
//     not just [MinNotNull, +inf) which excludes NULLs and would overestimate.
//  2. The index is not an MV index (which can have multiple entries per row).
func canSkipIndexEstimation(idx *statistics.Index, indexRanges []*ranger.Range) bool {
	if idx.Info.MVIndex {
		return false
	}
	return slices.ContainsFunc(indexRanges, isFullRangeIncludingNulls)
}

// isFullRangeIncludingNulls checks if a single range covers all values including NULLs.
// Unlike ranger.IsFullRange, this requires the low bound to be NULL (KindNull) inclusive,
// not KindMinNotNull and not an exclusive lower bound, so NULL rows are guaranteed to be
// included in the count.
func isFullRangeIncludingNulls(ran *ranger.Range) bool {
	if len(ran.LowVal) != len(ran.HighVal) || len(ran.LowVal) == 0 {
		return false
	}
	// An exclusive bound on NULL (low) or +inf (high) would drop those endpoints
	// and shrink the range, so the fast path must not apply.
	if ran.LowExclude || ran.HighExclude {
		return false
	}
	for i := range ran.LowVal {
		if ran.LowVal[i].Kind() != types.KindNull {
			return false
		}
		if ran.HighVal[i].Kind() != types.KindMaxValue {
			return false
		}
	}
	return true
}
