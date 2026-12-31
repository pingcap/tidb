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

package ranger

import (
	"bytes"
	"fmt"
	"math"
	"regexp"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/errctx"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/format"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/sessionctx/stmtctx"
	"github.com/pingcap/tidb/pkg/types"
	driver "github.com/pingcap/tidb/pkg/types/parser_driver"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tidb/pkg/util/collate"
	rangerctx "github.com/pingcap/tidb/pkg/util/ranger/context"
)

// errInvalidTimestampRange requests a wider range with the original conditions retained as filters.
var errInvalidTimestampRange = errors.New("invalid TIMESTAMP range endpoint")

func validInterval(ec errctx.Context, loc *time.Location, low, high *point) (bool, error) {
	l, err := codec.EncodeKey(loc, nil, low.value)
	err = ec.HandleError(err)
	if err != nil {
		return false, errors.Trace(err)
	}
	if low.excl {
		l = kv.Key(l).PrefixNext()
	}
	r, err := codec.EncodeKey(loc, nil, high.value)
	err = ec.HandleError(err)
	if err != nil {
		return false, errors.Trace(err)
	}
	if !high.excl {
		r = kv.Key(r).PrefixNext()
	}
	return bytes.Compare(l, r) < 0, nil
}

// convertPointsInPlace does some preprocessing on rangePoints to make them ready to build ranges. It converts
// points to the specified type in place, validates intervals, and compacts valid intervals to the front of rangePoints.
func convertPointsInPlace(sctx *rangerctx.RangerContext, rangePoints []*point, newTp *types.FieldType, skipNull bool, tableRange bool) ([]*point, error) {
	i := 0
	numPoints := len(rangePoints)
	var minValueDatum, maxValueDatum types.Datum
	if tableRange {
		// Currently, table's kv range cannot accept encoded value of MaxValueDatum. we need to convert it.
		isUnsigned := mysql.HasUnsignedFlag(newTp.GetFlag())
		if isUnsigned {
			minValueDatum.SetUint64(0)
			maxValueDatum.SetUint64(math.MaxUint64)
		} else {
			minValueDatum.SetInt64(math.MinInt64)
			maxValueDatum.SetInt64(math.MaxInt64)
		}
	}
	for j := 0; j < numPoints; j += 2 {
		startPoint := rangePoints[j]
		if err := convertPointInPlace(sctx, startPoint, newTp); err != nil {
			return nil, errors.Trace(err)
		}
		if tableRange {
			switch startPoint.value.Kind() {
			case types.KindNull:
				startPoint.excl = false
				fallthrough
			case types.KindMinNotNull:
				startPoint.value = minValueDatum
				startPoint.unbounded = true
			}
		}
		endPoint := rangePoints[j+1]
		if err := convertPointInPlace(sctx, endPoint, newTp); err != nil {
			return nil, errors.Trace(err)
		}
		if tableRange && endPoint.value.Kind() == types.KindMaxValue {
			endPoint.value = maxValueDatum
			endPoint.unbounded = true
		}
		if skipNull && endPoint.value.Kind() == types.KindNull {
			continue
		}
		less, err := validInterval(sctx.ErrCtx, sctx.TypeCtx.Location(), startPoint, endPoint)
		if err != nil {
			return nil, errors.Trace(err)
		}
		if !less {
			continue
		}
		rangePoints[i] = startPoint
		rangePoints[i+1] = endPoint
		i += 2
	}
	return rangePoints[:i], nil
}

// estimateMemUsageForPoints2Ranges estimates the memory usage of ranges converted from points.
func estimateMemUsageForPoints2Ranges(rangePoints []*point) int64 {
	// 16 is the size of Range.Collators
	return (EmptyRangeSize+16)*int64(len(rangePoints))/2 + getPointsTotalDatumSize(rangePoints)
}

// points2Ranges build index ranges from range points.
// Only one column is built there. If there're multiple columns, use appendPoints2Ranges.
// rangeMaxSize is the max memory limit for ranges. O indicates no memory limit.
// The second return value reports fallback to full range because of invalid TIMESTAMP endpoints or the memory limit.
func points2Ranges(sctx *rangerctx.RangerContext, rangePoints []*point, newTp *types.FieldType, rangeMaxSize int64) (Ranges, bool, error) {
	rangePoints, err := convertPointsInPlace(sctx, rangePoints, newTp, mysql.HasNotNullFlag(newTp.GetFlag()), false)
	if errors.Cause(err) == errInvalidTimestampRange {
		return FullRange(), true, nil
	}
	if err != nil {
		return nil, false, errors.Trace(err)
	}
	// Estimate whether rangeMaxSize will be exceeded first before converting points to ranges.
	if rangeMaxSize > 0 && estimateMemUsageForPoints2Ranges(rangePoints) > rangeMaxSize {
		sctx.RecordRangeFallback(rangeMaxSize)
		var fullRange Ranges
		if mysql.HasNotNullFlag(newTp.GetFlag()) {
			fullRange = FullNotNullRange()
		} else {
			fullRange = FullRange()
		}
		return fullRange, true, nil
	}
	rangeCount := len(rangePoints) / 2
	// Keep emitted ranges and their single-column backing slices in batch
	// storage to avoid per-range heap allocations on long-IN workloads.
	ranges := make(Ranges, rangeCount)
	rangeObjs := make([]Range, rangeCount)
	lowValBuf := make([]types.Datum, rangeCount)
	highValBuf := make([]types.Datum, rangeCount)
	collatorBuf := make([]collate.Collator, rangeCount)
	rangeCollator := collate.GetCollator(newTp.GetCollate())
	for i := range rangeCount {
		startPoint, endPoint := rangePoints[i*2], rangePoints[i*2+1]
		// Batch-allocate the backing arrays, but clamp each slice to len==cap.
		// Some callers append tail datums to an emitted range later, and that append
		// must not overwrite the neighboring ranges that share the same buffer.
		lowVal := lowValBuf[i : i+1 : i+1]
		lowVal[0] = startPoint.value
		highVal := highValBuf[i : i+1 : i+1]
		highVal[0] = endPoint.value
		collators := collatorBuf[i : i+1 : i+1]
		collators[0] = rangeCollator

		rangeObjs[i] = Range{
			LowVal:      lowVal,
			LowExclude:  startPoint.excl,
			HighVal:     highVal,
			HighExclude: endPoint.excl,
			Collators:   collators,
		}
		ranges[i] = &rangeObjs[i]
	}
	return ranges, false, nil
}

func convertPointInPlace(sctx *rangerctx.RangerContext, p *point, newTp *types.FieldType) error {
	switch p.value.Kind() {
	case types.KindMaxValue, types.KindMinNotNull:
		return nil
	}
	if p.value.Kind() == types.KindMysqlTime && newTp.GetType() == mysql.TypeTimestamp {
		t := p.value.GetMysqlTime()
		// Check before ConvertTo can adjust an invalid date near a DST transition.
		// UTC checks calendar validity without rejecting valid local DST-gap times.
		if !t.IsZero() {
			if _, err := t.GoTime(time.UTC); err != nil {
				sctx.SetSkipPlanCache(fmt.Sprintf("%s when converting %v", err.Error(), p.value))
				return errInvalidTimestampRange
			}
		}
	}
	casted, err := p.value.ConvertTo(sctx.TypeCtx, newTp)
	if err != nil {
		// skip plan cache in this case for safety.
		sctx.SetSkipPlanCache(fmt.Sprintf("%s when converting %v", err.Error(), p.value))

		//revive:disable:empty-block
		if newTp.GetType() == mysql.TypeYear && terror.ErrorEqual(err, types.ErrWarnDataOutOfRange) {
			// see issue #20101: overflow when converting integer to year
		} else if newTp.GetType() == mysql.TypeBit && terror.ErrorEqual(err, types.ErrDataTooLong) {
			// see issue #19067: we should ignore the types.ErrDataTooLong when we convert value to TypeBit value
		} else if (newTp.GetType() == mysql.TypeNewDecimal || mysql.IsIntegerType(newTp.GetType()) || newTp.GetType() == mysql.TypeFloat) && terror.ErrorEqual(err, types.ErrOverflow) {
			// Ignore the types.ErrOverflow when we convert TypeNewDecimal/TypeTiny/TypeShort/TypeInt24/TypeLong/TypeLonglong/TypeFloat values.
			// A trimmed valid boundary point value would be returned then. Accordingly, the `excl` of the point
			// would be adjusted. Impossible ranges would be skipped by the `validInterval` call later.
			// tests in TestIndexRange/TestIndexRangeForDecimal
		} else if p.value.Kind() == types.KindMysqlTime && newTp.GetType() == mysql.TypeTimestamp && terror.ErrorEqual(err, types.ErrWrongValue) {
			// See issue #28424: query failed after add index
			// Keep calendar-valid out-of-range values as bounds; invalid dates were rejected above.
		} else if newTp.GetType() == mysql.TypeEnum && terror.ErrorEqual(err, types.ErrTruncated) {
			// Ignore the types.ErrorTruncated when we convert TypeEnum values.
			// We should cover Enum upper overflow, and convert to the biggest value.
			if p.value.GetInt64() > 0 {
				upperEnum, err := types.ParseEnumValue(newTp.GetElems(), uint64(len(newTp.GetElems())))
				if err != nil {
					return err
				}
				casted.SetMysqlEnum(upperEnum, newTp.GetCollate())
			}
		} else if terror.ErrorEqual(err, charset.ErrInvalidCharacterString) {
			// The invalid string can be produced by changing datum's underlying bytes directly.
			// For example, newBuildFromPatternLike calculates the end point by adding 1 to bytes.
			// We need to skip these invalid strings.
			return nil
		} else {
			return errors.Trace(err)
		}
		//revive:enable:empty-block
	}
	valCmpCasted, err := p.value.Compare(sctx.TypeCtx, &casted, collate.GetCollator(newTp.GetCollate()))
	if err != nil {
		return errors.Trace(err)
	}
	p.value = casted
	if valCmpCasted == 0 {
		return nil
	}
	if p.start {
		if p.excl {
			if valCmpCasted < 0 {
				// e.g. "a > 1.9" convert to "a >= 2".
				p.excl = false
			}
		} else {
			if valCmpCasted > 0 {
				// e.g. "a >= 1.1 convert to "a > 1"
				p.excl = true
			}
		}
	} else {
		if p.excl {
			if valCmpCasted > 0 {
				// e.g. "a < 1.1" convert to "a <= 1"
				p.excl = false
			}
		} else {
			if valCmpCasted < 0 {
				// e.g. "a <= 1.9" convert to "a < 2"
				p.excl = true
			}
		}
	}
	return nil
}

func getRangesTotalDatumSize(ranges Ranges) (sum int64) {
	for _, ran := range ranges {
		for _, val := range ran.LowVal {
			sum += val.MemUsage()
		}
		for _, val := range ran.HighVal {
			sum += val.MemUsage()
		}
	}
	return
}

func getPointsTotalDatumSize(points []*point) (sum int64) {
	for _, pt := range points {
		sum += pt.value.MemUsage()
	}
	return
}

// estimateMemUsageForAppendPoints2Ranges estimates the memory usage of results of appending points to ranges.
func estimateMemUsageForAppendPoints2Ranges(origin Ranges, rangePoints []*point) int64 {
	if len(origin) == 0 || len(rangePoints) == 0 {
		return 0
	}
	originDatumSize := getRangesTotalDatumSize(origin)
	pointDatumSize := getPointsTotalDatumSize(rangePoints)
	len1, len2 := int64(len(origin)), int64(len(rangePoints))/2
	// (int64(len(origin[0].LowVal))+1)*16 is the size of Range.Collators.
	return (EmptyRangeSize+(int64(len(origin[0].LowVal))+1)*16)*len1*len2 + originDatumSize*len2 + pointDatumSize*len1
}

// appendPoints2Ranges appends additional column ranges for multi-column index. The additional column ranges can only be
// appended to point ranges. For example, we have an index (a, b), if the condition is (a > 1 and b = 2), then we can not
// build a conjunctive ranges for this index.
// rangeMaxSize is the max memory limit for ranges. O indicates no memory limit.
// The second return value reports that invalid TIMESTAMP endpoints or the memory limit prevented appending points.
func appendPoints2Ranges(sctx *rangerctx.RangerContext, origin Ranges, rangePoints []*point,
	newTp *types.FieldType, rangeMaxSize int64) (Ranges, bool, error) {
	rangePoints, err := convertPointsInPlace(sctx, rangePoints, newTp, false, false)
	if errors.Cause(err) == errInvalidTimestampRange {
		return origin, true, nil
	}
	if err != nil {
		return nil, false, errors.Trace(err)
	}
	// Estimate whether rangeMaxSize will be exceeded first before appending points to ranges.
	if rangeMaxSize > 0 && estimateMemUsageForAppendPoints2Ranges(origin, rangePoints) > rangeMaxSize {
		sctx.RecordRangeFallback(rangeMaxSize)
		return origin, true, nil
	}
	var newIndexRanges Ranges
	for i := range origin {
		oRange := origin[i]
		if !oRange.IsPoint(sctx) {
			newIndexRanges = append(newIndexRanges, oRange)
		} else {
			newRanges, err := appendPoints2IndexRange(oRange, rangePoints, newTp)
			if err != nil {
				return nil, false, errors.Trace(err)
			}
			newIndexRanges = append(newIndexRanges, newRanges...)
		}
	}
	return newIndexRanges, false, nil
}

func appendPoints2IndexRange(origin *Range, rangePoints []*point, ft *types.FieldType) (Ranges, error) {
	rangeCount := len(rangePoints) / 2
	// Keep emitted ranges in batch storage; each range will take one widened
	// low/high/collator segment from the backing buffers below.
	newRanges := make(Ranges, rangeCount)
	rangeObjs := make([]Range, rangeCount)
	lowWidth := len(origin.LowVal) + 1
	highWidth := len(origin.HighVal) + 1
	collatorWidth := len(origin.Collators) + 1
	extraCollator := collate.GetCollator(ft.GetCollate())

	lowValBuf := make([]types.Datum, rangeCount*lowWidth)
	highValBuf := make([]types.Datum, rangeCount*highWidth)
	collatorBuf := make([]collate.Collator, rangeCount*collatorWidth)
	for i := 0; i < len(rangePoints); i += 2 {
		rangeIdx := i / 2
		startPoint, endPoint := rangePoints[i], rangePoints[i+1]

		// Batch-allocate the backing arrays, but clamp each slice to len==cap.
		// Some callers append tail datums to an emitted range later, and that append
		// must not overwrite the neighboring ranges that share the same buffer.
		lowOffset := rangeIdx * lowWidth
		lowVal := lowValBuf[lowOffset : lowOffset+lowWidth : lowOffset+lowWidth]
		copy(lowVal, origin.LowVal)
		lowVal[len(origin.LowVal)] = startPoint.value

		highOffset := rangeIdx * highWidth
		highVal := highValBuf[highOffset : highOffset+highWidth : highOffset+highWidth]
		copy(highVal, origin.HighVal)
		highVal[len(origin.HighVal)] = endPoint.value

		collatorOffset := rangeIdx * collatorWidth
		collators := collatorBuf[collatorOffset : collatorOffset+collatorWidth : collatorOffset+collatorWidth]
		copy(collators, origin.Collators)
		collators[len(origin.Collators)] = extraCollator

		rangeObjs[rangeIdx] = Range{
			LowVal:      lowVal,
			LowExclude:  startPoint.excl,
			HighVal:     highVal,
			HighExclude: endPoint.excl,
			Collators:   collators,
		}
		newRanges[rangeIdx] = &rangeObjs[rangeIdx]
	}
	return newRanges, nil
}

// estimateMemUsageForAppendRanges2PointRanges estimates the memory usage of results of appending ranges to point ranges.
func estimateMemUsageForAppendRanges2PointRanges(pointRanges Ranges, ranges Ranges) int64 {
	len1, len2 := int64(len(pointRanges)), int64(len(ranges))
	if len1 == 0 || len2 == 0 {
		return 0
	}
	collatorSize := (int64(len(pointRanges[0].LowVal)) + int64(len(ranges[0].LowVal))) * 16
	return (EmptyRangeSize+collatorSize)*len1*len2 + getRangesTotalDatumSize(pointRanges)*len2 + getRangesTotalDatumSize(ranges)*len1
}

// AppendRanges2PointRanges appends additional ranges to point ranges.
// rangeMaxSize is the max memory limit for ranges. O indicates no memory limit.
// If the second return value is true, it means that the estimated memory after appending additional ranges to point ranges
// exceeds rangeMaxSize and the function rejects appending additional ranges to point ranges.
func AppendRanges2PointRanges(pointRanges Ranges, ranges Ranges, rangeMaxSize int64) (Ranges, bool) {
	if len(ranges) == 0 {
		return pointRanges, false
	}
	// Estimate whether rangeMaxSize will be exceeded first before appending ranges to point ranges.
	if rangeMaxSize > 0 && estimateMemUsageForAppendRanges2PointRanges(pointRanges, ranges) > rangeMaxSize {
		return pointRanges, true
	}
	rangeCount := len(pointRanges) * len(ranges)
	sumPointLow := 0
	sumPointHigh := 0
	sumPointCollator := 0
	for _, pointRange := range pointRanges {
		sumPointLow += len(pointRange.LowVal)
		sumPointHigh += len(pointRange.HighVal)
		sumPointCollator += len(pointRange.Collators)
	}
	sumRangeLow := 0
	sumRangeHigh := 0
	sumRangeCollator := 0
	for _, r := range ranges {
		sumRangeLow += len(r.LowVal)
		sumRangeHigh += len(r.HighVal)
		sumRangeCollator += len(r.Collators)
	}
	totalLowDatumCount := sumPointLow*len(ranges) + sumRangeLow*len(pointRanges)
	totalHighDatumCount := sumPointHigh*len(ranges) + sumRangeHigh*len(pointRanges)
	totalCollatorCount := sumPointCollator*len(ranges) + sumRangeCollator*len(pointRanges)

	// Allocate storage for the full fanout once. Individual result ranges take
	// capped subslices below, which avoids per-result slice allocation.
	newRanges := make(Ranges, rangeCount)
	rangeObjs := make([]Range, rangeCount)
	lowValBuf := make([]types.Datum, totalLowDatumCount)
	highValBuf := make([]types.Datum, totalHighDatumCount)
	collatorBuf := make([]collate.Collator, totalCollatorCount)
	rangeIdx := 0
	lowDatumOffset := 0
	highDatumOffset := 0
	collatorOffset := 0
	for _, pointRange := range pointRanges {
		pointLowWidth := len(pointRange.LowVal)
		pointHighWidth := len(pointRange.HighVal)
		pointCollatorWidth := len(pointRange.Collators)
		for _, r := range ranges {
			lowWidth := pointLowWidth + len(r.LowVal)
			highWidth := pointHighWidth + len(r.HighVal)
			// Batch-allocate the backing arrays, but clamp each slice to len==cap.
			// Some callers append tail datums to an emitted range later, and that append
			// must not overwrite the neighboring ranges that share the same buffer.
			lowVal := lowValBuf[lowDatumOffset : lowDatumOffset+lowWidth : lowDatumOffset+lowWidth]
			copy(lowVal, pointRange.LowVal)
			copy(lowVal[pointLowWidth:], r.LowVal)

			highVal := highValBuf[highDatumOffset : highDatumOffset+highWidth : highDatumOffset+highWidth]
			copy(highVal, pointRange.HighVal)
			copy(highVal[pointHighWidth:], r.HighVal)

			collatorWidth := pointCollatorWidth + len(r.Collators)
			collators := collatorBuf[collatorOffset : collatorOffset+collatorWidth : collatorOffset+collatorWidth]
			copy(collators, pointRange.Collators)
			copy(collators[pointCollatorWidth:], r.Collators)

			rangeObjs[rangeIdx] = Range{
				LowVal:      lowVal,
				LowExclude:  r.LowExclude,
				HighVal:     highVal,
				HighExclude: r.HighExclude,
				Collators:   collators,
			}
			newRanges[rangeIdx] = &rangeObjs[rangeIdx]
			rangeIdx++
			lowDatumOffset += lowWidth
			highDatumOffset += highWidth
			collatorOffset += collatorWidth
		}
	}
	return newRanges, false
}

// points2TableRanges build ranges for table scan from range points.
// It will remove the nil and convert MinNotNull and MaxValue to MinInt64 or MinUint64 and MaxInt64 or MaxUint64.
// rangeMaxSize is the max memory limit for ranges. O indicates no memory limit.
// If the second return value is true, it means that the estimated memory usage of ranges exceeds rangeMaxSize and it falls back to full range.
func points2TableRanges(sctx *rangerctx.RangerContext, rangePoints []*point, newTp *types.FieldType, rangeMaxSize int64) (Ranges, bool, error) {
	rangePoints, err := convertPointsInPlace(sctx, rangePoints, newTp, true, true)
	if err != nil {
		return nil, false, errors.Trace(err)
	}
	if rangeMaxSize > 0 && estimateMemUsageForPoints2Ranges(rangePoints) > rangeMaxSize {
		sctx.RecordRangeFallback(rangeMaxSize)
		return FullIntRange(mysql.HasUnsignedFlag(newTp.GetFlag())), true, nil
	}
	ranges := make(Ranges, 0, len(rangePoints)/2)
	for i := 0; i < len(rangePoints); i += 2 {
		startPoint, endPoint := rangePoints[i], rangePoints[i+1]
		ran := &Range{
			LowVal:        []types.Datum{startPoint.value},
			LowExclude:    startPoint.excl,
			HighVal:       []types.Datum{endPoint.value},
			HighExclude:   endPoint.excl,
			Collators:     []collate.Collator{collate.GetCollator(newTp.GetCollate())},
			lowUnbounded:  startPoint.unbounded,
			highUnbounded: endPoint.unbounded,
		}
		ranges = append(ranges, ran)
	}
	return ranges, false, nil
}

// buildColumnRange builds range from CNF conditions.
// rangeMaxSize is the max memory limit for ranges. O indicates no memory limit.
// The second return value is the conditions used to build ranges and the third return value is the remained conditions.
func buildColumnRange(accessConditions []expression.Expression, sctx *rangerctx.RangerContext, tp *types.FieldType, tableRange bool,
	colLen int, rangeMaxSize int64) (ranges Ranges, _, _ []expression.Expression, err error) {
	rb := builder{sctx: sctx}
	newTp := newFieldType(tp)
	rangePoints := getFullRange()
	for _, cond := range accessConditions {
		collator := collate.GetCollator(charset.CollationBin)
		rangePoints = rb.intersection(rangePoints, rb.build(cond, newTp, colLen, true), collator)
		if rb.err != nil {
			return nil, nil, nil, errors.Trace(rb.err)
		}
	}
	var (
		rangeFallback bool
	)
	newTp = convertStringFTToBinaryCollate(newTp)
	if tableRange {
		ranges, rangeFallback, err = points2TableRanges(sctx, rangePoints, newTp, rangeMaxSize)
	} else {
		ranges, rangeFallback, err = points2Ranges(sctx, rangePoints, newTp, rangeMaxSize)
	}
	if err != nil {
		return nil, nil, nil, errors.Trace(err)
	}
	if rangeFallback {
		return ranges, nil, accessConditions, nil
	}
	if colLen != types.UnspecifiedLength {
		ranges, err = UnionRanges(sctx, ranges, true)
		if err != nil {
			return nil, nil, nil, err
		}
	}
	return ranges, accessConditions, nil, nil
}

// BuildTableRange builds range of PK column for PhysicalTableScan.
// rangeMaxSize limits the memory used by ranges; 0 disables only memory-limit fallback.
// Conditions not represented by the returned ranges must still be applied as filters.
// The second return value is the conditions used to build ranges and the third return value is the remained conditions.
// If you use the function to build ranges for some access path, you need to update the path's access conditions and filter
// conditions by the second and third return values respectively.
func BuildTableRange(accessConditions []expression.Expression, sctx *rangerctx.RangerContext, tp *types.FieldType,
	rangeMaxSize int64) (_ Ranges, _, _ []expression.Expression, _ error) {
	return buildColumnRange(accessConditions, sctx, tp, true, types.UnspecifiedLength, rangeMaxSize)
}

// BuildColumnRange builds range from access conditions for general columns.
// rangeMemQuota limits the memory used by ranges; 0 disables only memory-limit fallback.
// Conditions not represented by the returned ranges must still be applied as filters.
// The second return value is the conditions used to build ranges and the third return value is the remained conditions.
// If you use the function to build ranges for some access path, you need to update the path's access conditions and filter
// conditions by the second and third return values respectively.
func BuildColumnRange(conds []expression.Expression, sctx *rangerctx.RangerContext, tp *types.FieldType, colLen int,
	rangeMemQuota int64) (_ Ranges, _, _ []expression.Expression, _ error) {
	if len(conds) == 0 {
		return FullRange(), nil, nil, nil
	}
	return buildColumnRange(conds, sctx, tp, false, colLen, rangeMemQuota)
}

func (d *rangeDetacher) buildRangeOnColsByCNFCond(eqAndInCount int, accessConds []expression.Expression) (ranges Ranges, _, _ []expression.Expression, err error) {
	rb := builder{sctx: d.sctx}
	var (
		rangeFallback bool
	)
	for i := range eqAndInCount {
		// Build ranges for equal or in access conditions.
		point := rb.build(accessConds[i], d.newTpSlice[i], d.lengths[i], d.convertToSortKey)
		if rb.err != nil {
			return nil, nil, nil, errors.Trace(rb.err)
		}
		tmpNewTp := d.newTpSlice[i]
		if d.convertToSortKey {
			tmpNewTp = convertStringFTToBinaryCollate(tmpNewTp)
		}
		if i == 0 {
			ranges, rangeFallback, err = points2Ranges(d.sctx, point, tmpNewTp, d.rangeMaxSize)
		} else {
			ranges, rangeFallback, err = appendPoints2Ranges(d.sctx, ranges, point, tmpNewTp, d.rangeMaxSize)
		}
		if err != nil {
			return nil, nil, nil, errors.Trace(err)
		}
		if rangeFallback {
			return ranges, accessConds[:i], accessConds[i:], nil
		}
	}
	rangePoints := getFullRange()
	// Build rangePoints for non-equal access conditions.
	for i := eqAndInCount; i < len(accessConds); i++ {
		collator := collate.GetCollator(d.newTpSlice[eqAndInCount].GetCollate())
		if d.convertToSortKey {
			collator = collate.GetCollator(charset.CollationBin)
		}
		rangePoints = rb.intersection(rangePoints, rb.build(accessConds[i], d.newTpSlice[eqAndInCount], d.lengths[eqAndInCount], d.convertToSortKey), collator)
		if rb.err != nil {
			return nil, nil, nil, errors.Trace(rb.err)
		}
	}
	var tmpNewTp *types.FieldType
	if eqAndInCount == 0 || eqAndInCount < len(accessConds) {
		if d.convertToSortKey {
			tmpNewTp = convertStringFTToBinaryCollate(d.newTpSlice[eqAndInCount])
		} else {
			tmpNewTp = d.newTpSlice[eqAndInCount]
		}
	}
	if eqAndInCount == 0 {
		ranges, rangeFallback, err = points2Ranges(d.sctx, rangePoints, tmpNewTp, d.rangeMaxSize)
	} else if eqAndInCount < len(accessConds) {
		ranges, rangeFallback, err = appendPoints2Ranges(d.sctx, ranges, rangePoints, tmpNewTp, d.rangeMaxSize)
	}
	if err != nil {
		return nil, nil, nil, errors.Trace(err)
	}
	if rangeFallback {
		return ranges, accessConds[:eqAndInCount], accessConds[eqAndInCount:], nil
	}
	return ranges, accessConds, nil, nil
}

func convertStringFTToBinaryCollate(ft *types.FieldType) *types.FieldType {
	if ft.EvalType() != types.ETString ||
		ft.GetType() == mysql.TypeEnum ||
		ft.GetType() == mysql.TypeSet {
		return ft
	}
	newTp := ft.Clone()
	newTp.SetCharset(charset.CharsetBin)
	newTp.SetCollate(charset.CollationBin)
	return newTp
}

// buildCNFIndexRange builds the range for index where the top layer is CNF.
func (d *rangeDetacher) buildCNFIndexRange(eqAndInCount int, accessConds []expression.Expression) (ranges Ranges, newAccessConds, remainedConds []expression.Expression, err error) {
	ranges, newAccessConds, remainedConds, err = d.buildRangeOnColsByCNFCond(eqAndInCount, accessConds)
	if err != nil {
		return nil, nil, nil, err
	}

	// Take prefix index into consideration.
	if hasPrefix(d.lengths) {
		ranges, err = UnionRanges(d.sctx, ranges, d.mergeConsecutive)
		if err != nil {
			return nil, nil, nil, errors.Trace(err)
		}
	}

	return ranges, newAccessConds, remainedConds, nil
}

type sortRange struct {
	originalValue *Range
	encodedStart  []byte
	encodedEnd    []byte
}

// IntersectSortedRanges intersects sorted, non-overlapping index ranges. Input
// string datums must already be converted to index sort keys, as for UnionRanges.
// For input sizes N and M and output size K, the sweep takes O(N+M)
// range comparisons and O(K) output space. Unsorted or overlapping inputs
// return an error; callers can conservatively retain their original ranges.
// The bool reports that the output exceeded rangeMaxSize (zero means unlimited).
func IntersectSortedRanges(sctx *rangerctx.RangerContext, left, right Ranges, rangeMaxSize int64, mergeConsecutive bool) (Ranges, bool, error) {
	// Check the sweep invariant before narrowing any range. This also protects
	// callers if a future range-construction path stops normalizing its output.
	for _, ranges := range []Ranges{left, right} {
		for i := 1; i < len(ranges); i++ {
			prev, next := ranges[i-1], ranges[i]
			if !checkCollators(prev, next, min(len(prev.LowVal), len(next.LowVal))) {
				return nil, false, errors.New("incompatible range collators")
			}
			collators := prev.Collators
			if len(next.Collators) > len(collators) {
				collators = next.Collators
			}
			cmp, err := compareLexicographically(sctx.TypeCtx, prev.HighVal, next.LowVal, collators, prev.HighExclude, next.LowExclude, false, true)
			if err != nil {
				return nil, false, err
			}
			if cmp >= 0 {
				return nil, false, errors.New("intersection requires sorted, non-overlapping ranges")
			}
		}
	}
	intersection := make(Ranges, 0)
	var memUsage int64
	var lastEnd []byte
	for i, j := 0, 0; i < len(left) && j < len(right); {
		l, r := left[i], right[j]
		if !checkCollators(l, r, min(len(l.LowVal), len(r.LowVal))) {
			return nil, false, errors.New("incompatible range collators")
		}
		collators := l.Collators
		if len(r.Collators) > len(collators) {
			collators = r.Collators
		}
		cmp, err := compareLexicographically(sctx.TypeCtx, l.HighVal, r.HighVal, collators, l.HighExclude, r.HighExclude, false, false)
		if err != nil {
			return nil, false, err
		}
		x, err := l.IntersectRange(sctx.TypeCtx, r)
		if err != nil {
			return nil, false, err
		}
		// The interval ending first cannot intersect any later interval in the
		// opposite input. Advancing both on equal ends bounds visits by N+M.
		if cmp <= 0 {
			i++
		}
		if cmp >= 0 {
			j++
		}
		if x == nil {
			continue
		}
		memUsage += x.MemUsage()
		if rangeMaxSize > 0 && memUsage > rangeMaxSize {
			return nil, true, nil
		}
		start, err := codec.EncodeKey(sctx.TypeCtx.Location(), nil, x.LowVal...)
		if err = sctx.ErrCtx.HandleError(err); err != nil {
			return nil, false, err
		}
		if x.LowExclude {
			start = kv.Key(start).PrefixNext()
		}
		end, err := codec.EncodeKey(sctx.TypeCtx.Location(), nil, x.HighVal...)
		if err = sctx.ErrCtx.HandleError(err); err != nil {
			return nil, false, err
		}
		if !x.HighExclude {
			end = kv.Key(end).PrefixNext()
		}
		// Intersections arrive in order. Coalesce using the same encoded-key
		// adjacency rule as UnionRanges, without sorting or retaining all keys.
		if len(intersection) > 0 && (bytes.Compare(lastEnd, start) > 0 || (mergeConsecutive && bytes.Equal(lastEnd, start))) {
			if bytes.Compare(end, lastEnd) > 0 {
				last := intersection[len(intersection)-1]
				last.HighVal, last.HighExclude = x.HighVal, x.HighExclude
				last.highUnbounded = x.highUnbounded
				lastEnd = end
			}
		} else {
			intersection = append(intersection, x)
			lastEnd = end
		}
	}
	return intersection, false, nil
}

// UnionRanges sorts `ranges`, union adjacent ones if possible.
// For two intervals [a, b], [c, d], we have guaranteed that a <= c. If b >= c. Then two intervals are overlapped.
// And this two can be merged as [a, max(b, d)].
// Otherwise they aren't overlapped.
func UnionRanges(sctx *rangerctx.RangerContext, ranges Ranges, mergeConsecutive bool) (Ranges, error) {
	if len(ranges) == 0 {
		return nil, nil
	}
	objects := make([]*sortRange, 0, len(ranges))
	for _, ran := range ranges {
		left, err := codec.EncodeKey(sctx.TypeCtx.Location(), nil, ran.LowVal...)
		err = sctx.ErrCtx.HandleError(err)
		if err != nil {
			return nil, errors.Trace(err)
		}
		if ran.LowExclude {
			left = kv.Key(left).PrefixNext()
		}
		right, err := codec.EncodeKey(sctx.TypeCtx.Location(), nil, ran.HighVal...)
		err = sctx.ErrCtx.HandleError(err)
		if err != nil {
			return nil, errors.Trace(err)
		}
		if !ran.HighExclude {
			right = kv.Key(right).PrefixNext()
		}
		objects = append(objects, &sortRange{originalValue: ran, encodedStart: left, encodedEnd: right})
	}
	slices.SortFunc(objects, func(i, j *sortRange) int {
		return bytes.Compare(i.encodedStart, j.encodedStart)
	})
	ranges = ranges[:0]
	lastRange := objects[0]
	for i := 1; i < len(objects); i++ {
		if (mergeConsecutive && bytes.Compare(lastRange.encodedEnd, objects[i].encodedStart) >= 0) ||
			(!mergeConsecutive && bytes.Compare(lastRange.encodedEnd, objects[i].encodedStart) > 0) {
			next := objects[i]
			if next.originalValue.lowUnbounded && bytes.Equal(lastRange.encodedStart, next.encodedStart) {
				lastRange.originalValue.lowUnbounded = true
			}
			endCmp := bytes.Compare(lastRange.encodedEnd, next.encodedEnd)
			if endCmp < 0 {
				lastRange.encodedEnd = next.encodedEnd
				lastRange.originalValue.HighVal = next.originalValue.HighVal
				lastRange.originalValue.HighExclude = next.originalValue.HighExclude
				lastRange.originalValue.highUnbounded = next.originalValue.highUnbounded
			} else if endCmp == 0 && next.originalValue.highUnbounded {
				lastRange.originalValue.highUnbounded = true
			}
		} else {
			ranges = append(ranges, lastRange.originalValue)
			lastRange = objects[i]
		}
	}
	ranges = append(ranges, lastRange.originalValue)
	return ranges, nil
}

func hasPrefix(lengths []int) bool {
	for _, l := range lengths {
		if l != types.UnspecifiedLength {
			return true
		}
	}
	return false
}

// cutPrefixForPoints cuts the prefix of points according to the prefix length of the prefix index.
// It may modify the point.value and point.excl. The modification is in-place.
// This function doesn't require the start and end points to be paired in the input.
func cutPrefixForPoints(points []*point, length int, tp *types.FieldType) {
	if length == types.UnspecifiedLength {
		return
	}
	for _, p := range points {
		if p == nil {
			continue
		}
		cut := CutDatumByPrefixLen(&p.value, length, tp)
		// In two cases, we need to convert the exclusive point to an inclusive point.
		// case 1: we actually cut the value to accommodate the prefix index.
		if cut ||
			// case 2: the value is not longer than the prefix index.
			// For example, col_varchar > 'xx' should be converted to range [xx, +inf) when the prefix index length of
			// `col_varchar` is 2. Otherwise, we would miss values like 'xxx' if we execute (xx, +inf) index range scan.
			// Similarly, col_varchar > 'x' should include values like 'xx'.
			(p.start && notExceedPrefixLen(&p.value, length, tp)) {
			p.excl = false
		}
	}
}

// CutDatumByPrefixLen cuts the datum according to the prefix length.
// If it's binary or ascii encoded, we will cut it by bytes rather than characters.
func CutDatumByPrefixLen(v *types.Datum, length int, tp *types.FieldType) bool {
	if (v.Kind() == types.KindString || v.Kind() == types.KindBytes) && length != types.UnspecifiedLength {
		colCharset := tp.GetCharset()
		colValue := v.GetBytes()
		if colCharset == charset.CharsetBin || colCharset == charset.CharsetASCII {
			if len(colValue) > length {
				// truncate value and limit its length
				if v.Kind() == types.KindBytes {
					v.SetBytes(colValue[:length])
				} else {
					v.SetString(v.GetString()[:length], tp.GetCollate())
				}
				return true
			}
		} else if utf8.RuneCount(colValue) > length {
			rs := bytes.Runes(colValue)
			truncateStr := string(rs[:length])
			// truncate value and limit its length
			v.SetString(truncateStr, tp.GetCollate())
			return true
		}
	}
	return false
}

// ReachPrefixLen checks whether the length of v is equal to the prefix length.
func ReachPrefixLen(v *types.Datum, length int, tp *types.FieldType) bool {
	if (v.Kind() == types.KindString || v.Kind() == types.KindBytes) && length != types.UnspecifiedLength {
		colCharset := tp.GetCharset()
		colValue := v.GetBytes()
		if colCharset == charset.CharsetBin || colCharset == charset.CharsetASCII {
			return len(colValue) == length
		}
		return utf8.RuneCount(colValue) == length
	}
	return false
}

func notExceedPrefixLen(v *types.Datum, length int, tp *types.FieldType) bool {
	if (v.Kind() == types.KindString || v.Kind() == types.KindBytes) && length != types.UnspecifiedLength {
		colCharset := tp.GetCharset()
		colValue := v.GetBytes()
		if colCharset == charset.CharsetBin || colCharset == charset.CharsetASCII {
			return len(colValue) <= length
		}
		return utf8.RuneCount(colValue) <= length
	}
	return false
}

// In util/ranger, for each datum that is used in the Range, we will convert data type for them.
// But we cannot use the FieldType of column directly. e.g. the column a is int32 and we have a > 1111111111111111111.
// Obviously the constant is bigger than MaxInt32, so we will get overflow error if we use the FieldType of column a.
// In util/ranger here, we usually use "newTp" to emphasize its difference from the original FieldType of the column.
func newFieldType(tp *types.FieldType) *types.FieldType {
	switch tp.GetType() {
	// To avoid overflow error.
	case mysql.TypeTiny, mysql.TypeShort, mysql.TypeInt24, mysql.TypeLong, mysql.TypeLonglong:
		newTp := types.NewFieldType(mysql.TypeLonglong)
		newTp.SetFlag(tp.GetFlag())
		newTp.SetCharset(tp.GetCharset())
		return newTp
	// To avoid data truncate error.
	case mysql.TypeFloat, mysql.TypeDouble, mysql.TypeBlob, mysql.TypeTinyBlob, mysql.TypeMediumBlob, mysql.TypeLongBlob,
		mysql.TypeString, mysql.TypeVarchar, mysql.TypeVarString:
		newTp := types.NewFieldTypeWithCollation(tp.GetType(), tp.GetCollate(), types.UnspecifiedLength)
		newTp.SetCharset(tp.GetCharset())
		return newTp
	default:
		return tp
	}
}

// points2EqOrInCond constructs a 'EQUAL' or 'IN' scalar function based on the
// 'points'. `col` is the target column to construct the Equal or In condition.
// NOTE:
// 1. 'points' should not be empty.
func points2EqOrInCond(ctx expression.BuildContext, points []*point, col *expression.Column) expression.Expression {
	// len(points) cannot be 0 here, since we impose early termination in ExtractEqAndInCondition
	// Constant and Column args should have same RetType, simply get from first arg
	retType := col.GetType(ctx.GetEvalCtx())
	args := make([]expression.Expression, 0, len(points)/2)
	args = append(args, col)
	orArgs := make([]expression.Expression, 0, 2)
	for i := 0; i < len(points); i = i + 2 {
		if points[i].value.IsNull() {
			orArgs = append(orArgs, expression.NewFunctionInternal(ctx, ast.IsNull, retType, col))
		} else {
			value := &expression.Constant{
				Value:   points[i].value,
				RetType: retType,
			}
			args = append(args, value)
		}
	}
	var result expression.Expression
	if len(args) > 1 {
		funcName := ast.EQ
		if len(args) > 2 {
			funcName = ast.In
		}
		result = expression.NewFunctionInternal(ctx, funcName, col.GetType(ctx.GetEvalCtx()), args...)
	}
	if len(orArgs) == 0 {
		return result
	}
	if result != nil {
		orArgs = append(orArgs, result)
	}
	if len(orArgs) == 1 {
		return orArgs[0]
	}
	return expression.NewFunctionInternal(ctx, ast.LogicOr, col.GetType(ctx.GetEvalCtx()), orArgs...)
}

// RangesToString print a list of Ranges into a string which can appear in an SQL as a condition.
func RangesToString(sc *stmtctx.StatementContext, rans Ranges, colNames []string) (string, error) {
	for _, ran := range rans {
		if len(ran.LowVal) != len(ran.HighVal) {
			return "", errors.New("range length mismatch")
		}
	}
	var buffer bytes.Buffer
	for i, ran := range rans {
		buffer.WriteString("(")
		for j := range ran.LowVal {
			buffer.WriteString("(")

			// The `Exclude` information is only useful for the last columns.
			// If it's not the last column, it should always be false, which means it's inclusive.
			lowExclude := false
			if ran.LowExclude && j == len(ran.LowVal)-1 {
				lowExclude = true
			}
			highExclude := false
			if ran.HighExclude && j == len(ran.LowVal)-1 {
				highExclude = true
			}

			// sanity check: only last column of the `Range` can be an interval
			if j < len(ran.LowVal)-1 {
				cmp, err := ran.LowVal[j].Compare(sc.TypeCtx(), &ran.HighVal[j], ran.Collators[j])
				if err != nil {
					return "", errors.New("comparing values error: " + err.Error())
				}
				if cmp != 0 {
					return "", errors.New("unexpected form of range")
				}
			}
			str, err := RangeSingleColToString(sc, ran.LowVal[j], ran.HighVal[j], lowExclude, highExclude, colNames[j], ran.Collators[j])
			if err != nil {
				return "false", err
			}
			buffer.WriteString(str)
			buffer.WriteString(")")
			if j < len(ran.LowVal)-1 {
				// Conditions on different columns of a range are implicitly connected with AND.
				buffer.WriteString(" and ")
			}
		}
		buffer.WriteString(")")
		if i < len(rans)-1 {
			// Conditions of different ranges are implicitly connected with OR.
			buffer.WriteString(" or ")
		}
	}
	result := buffer.String()

	// Simplify some useless conditions.
	if matched, err := regexp.MatchString(`^\(*true\)*$`, result); matched || (err != nil) {
		return "true", nil
	}
	return result, nil
}

// RangeSingleColToString prints a single column of a Range into a string which can appear in an SQL as a condition.
func RangeSingleColToString(sc *stmtctx.StatementContext, lowVal, highVal types.Datum, lowExclude, highExclude bool, colName string, collator collate.Collator) (string, error) {
	// case 1: low and high are both special values(null, min not null, max value)
	lowKind := lowVal.Kind()
	highKind := highVal.Kind()
	if (lowKind == types.KindNull || lowKind == types.KindMinNotNull || lowKind == types.KindMaxValue) &&
		(highKind == types.KindNull || highKind == types.KindMinNotNull || highKind == types.KindMaxValue) {
		if lowKind == types.KindNull && highKind == types.KindNull && !lowExclude && !highExclude {
			return colName + " is null", nil
		}
		if lowKind == types.KindNull && highKind == types.KindMaxValue && !lowExclude {
			return "true", nil
		}
		if lowKind == types.KindMinNotNull && highKind == types.KindMaxValue {
			return colName + " is not null", nil
		}
		return "false", nil
	}

	var buf bytes.Buffer
	restoreCtx := format.NewRestoreCtx(format.DefaultRestoreFlags, &buf)

	// case 2: low value and high value are the same, and low value and high value are both inclusive.
	cmp, err := lowVal.Compare(sc.TypeCtx(), &highVal, collator)
	if err != nil {
		return "false", errors.Trace(err)
	}
	if cmp == 0 && !lowExclude && !highExclude && !lowVal.IsNull() {
		buf.WriteString(colName)
		buf.WriteString(" = ")
		lowValExpr := driver.ValueExpr{Datum: lowVal}
		err := lowValExpr.Restore(restoreCtx)
		if err != nil {
			return "false", errors.Trace(err)
		}
		return buf.String(), nil
	}

	// case 3: it's an interval.
	useOR := false
	noLowerPart := false

	// Handle the low value part.
	if lowKind == types.KindNull {
		buf.WriteString(colName + " is null")
		useOR = true
	} else if lowKind == types.KindMinNotNull {
		noLowerPart = true
	} else {
		buf.WriteString(colName)
		if lowExclude {
			buf.WriteString(" > ")
		} else {
			buf.WriteString(" >= ")
		}
		lowValExpr := driver.ValueExpr{Datum: lowVal}
		err := lowValExpr.Restore(restoreCtx)
		if err != nil {
			return "false", errors.Trace(err)
		}
	}

	if !noLowerPart {
		if useOR {
			buf.WriteString(" or ")
		} else {
			buf.WriteString(" and ")
		}
	}

	// Handle the high value part
	if highKind == types.KindMaxValue {
		buf.WriteString("true")
	} else {
		buf.WriteString(colName)
		if highExclude {
			buf.WriteString(" < ")
		} else {
			buf.WriteString(" <= ")
		}
		highValExpr := driver.ValueExpr{Datum: highVal}
		err := highValExpr.Restore(restoreCtx)
		if err != nil {
			return "false", errors.Trace(err)
		}
	}

	return buf.String(), nil
}
