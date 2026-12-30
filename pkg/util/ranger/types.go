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
	"strconv"
	"strings"
	"time"
	"unsafe"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/errctx"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/planner/planctx"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tidb/pkg/util/collate"
	rangerctx "github.com/pingcap/tidb/pkg/util/ranger/context"
)

// MutableRanges represents a range may change after it is created.
// It's mainly designed for plan-cache, since some ranges in a cached plan have to be rebuild when reusing.
type MutableRanges interface {
	// Range returns the underlying range values.
	Range() Ranges
	// Rebuild rebuilds the underlying ranges again.
	Rebuild(sctx planctx.PlanContext) error
	// CloneForPlanCache clones the MutableRanges for plan cache.
	CloneForPlanCache() MutableRanges
}

// Ranges implements the MutableRanges interface for range array.
type Ranges []*Range

// Range returns the range array.
func (rs Ranges) Range() Ranges {
	return rs
}

// Rebuild rebuilds this range.
func (Ranges) Rebuild(planctx.PlanContext) error {
	return nil
}

// CloneForPlanCache clones the MutableRanges for plan cache.
func (rs Ranges) CloneForPlanCache() MutableRanges {
	if rs == nil {
		return nil
	}
	cloned := make([]*Range, 0, len(rs))
	for _, r := range rs {
		cloned = append(cloned, r.Clone())
	}
	return Ranges(cloned)
}

// MemUsage gets the memory usage of ranges.
func (rs Ranges) MemUsage() (sum int64) {
	for _, ran := range rs {
		sum += ran.MemUsage()
	}
	return
}

// IsSubsetOf reports whether every encoded key in rs is covered by superRanges.
// Both lists must be sorted by encoded lower bound; overlapping ranges are allowed.
// The ranges must describe the same key space: column types and widths must match,
// and strings must already be converted to collation sort keys, as in BuildColumnRange.
// Unlike Subset, an empty list denotes the empty set, and containment uses boundary
// ordering rather than matching datum prefixes. Neither input is modified.
func (rs Ranges) IsSubsetOf(sctx *rangerctx.RangerContext, superRanges Ranges) (bool, error) {
	var low, high, superLow, superHigh, covered []byte
	var err error
	j := 0
	for _, ran := range rs {
		low, high, err = ran.Encode(sctx.ErrCtx, sctx.TypeCtx.Location(), low, high)
		if err != nil {
			return false, err
		}
		// Earlier query intervals may already have proved coverage of this prefix.
		if bytes.Compare(low, covered) < 0 {
			low = append(low[:0], covered...)
		}
		// Empty encoded intervals do not need coverage.
		for bytes.Compare(low, high) < 0 {
			// Retain the current covering interval for the next query interval.
			if bytes.Compare(superHigh, low) <= 0 {
				if j == len(superRanges) {
					return false, nil
				}
				superLow, superHigh, err = superRanges[j].Encode(sctx.ErrCtx, sctx.TypeCtx.Location(), superLow, superHigh)
				if err != nil {
					return false, err
				}
				j++
				continue
			}
			if bytes.Compare(superLow, low) > 0 {
				return false, nil
			}
			if bytes.Compare(superHigh, high) >= 0 {
				break
			}
			// Continue covering this interval with the next parent. Copy the key
			// because encoding that parent reuses the superHigh buffer.
			low = append(low[:0], superHigh...)
		}
		if bytes.Compare(high, covered) > 0 {
			covered = append(covered[:0], high...)
		}
	}
	return true, nil
}

// Range represents a range generated in physical plan building phase.
type Range struct {
	LowVal      []types.Datum // Low value is exclusive.
	HighVal     []types.Datum // High value is exclusive.
	Collators   []collate.Collator
	LowExclude  bool
	HighExclude bool
	// Integer handle ranges encode unbounded ends as finite values. Keep their origin for diagnostics.
	lowUnbounded  bool
	highUnbounded bool
}

// Width returns the width of this range.
func (ran *Range) Width() int {
	return len(ran.LowVal)
}

// Clone clones a Range.
func (ran *Range) Clone() *Range {
	if ran == nil {
		return nil
	}
	newRange := &Range{
		LowVal:        make([]types.Datum, 0, len(ran.LowVal)),
		HighVal:       make([]types.Datum, 0, len(ran.HighVal)),
		LowExclude:    ran.LowExclude,
		HighExclude:   ran.HighExclude,
		lowUnbounded:  ran.lowUnbounded,
		highUnbounded: ran.highUnbounded,
	}
	for i, length := 0, len(ran.LowVal); i < length; i++ {
		newRange.LowVal = append(newRange.LowVal, ran.LowVal[i])
	}
	for i, length := 0, len(ran.HighVal); i < length; i++ {
		newRange.HighVal = append(newRange.HighVal, ran.HighVal[i])
	}
	newRange.Collators = append(newRange.Collators, ran.Collators...)
	return newRange
}

// IsPoint returns if the range is a point.
func (ran *Range) IsPoint(sctx *rangerctx.RangerContext) bool {
	return ran.isPoint(sctx.TypeCtx, sctx.RegardNULLAsPoint)
}

func (ran *Range) isPoint(tc types.Context, regardNullAsPoint bool) bool {
	if len(ran.LowVal) != len(ran.HighVal) {
		return false
	}
	for i := range ran.LowVal {
		a := ran.LowVal[i]
		b := ran.HighVal[i]
		if a.Kind() == types.KindMinNotNull || b.Kind() == types.KindMaxValue {
			return false
		}
		cmp, err := a.Compare(tc, &b, ran.Collators[i])
		if err != nil {
			return false
		}
		if cmp != 0 {
			return false
		}

		if a.IsNull() && b.IsNull() { // [NULL, NULL]
			if !regardNullAsPoint {
				return false
			}
		}
	}
	return !ran.LowExclude && !ran.HighExclude
}

// IsOnlyNull checks if the range has [NULL, NULL] or [NULL NULL, NULL NULL] range.
func (ran *Range) IsOnlyNull() bool {
	for i := range ran.LowVal {
		a := ran.LowVal[i]
		b := ran.HighVal[i]
		if !(a.IsNull() && b.IsNull()) {
			return false
		}
	}
	return true
}

// IsPointNonNullable returns if the range is a point without NULL.
func (ran *Range) IsPointNonNullable(tc types.Context) bool {
	return ran.isPoint(tc, false)
}

// IsPointNullable returns if the range is a point.
// TODO: unify the parameter type with IsPointNullable and IsPoint
func (ran *Range) IsPointNullable(tc types.Context) bool {
	return ran.isPoint(tc, true)
}

// IsFullRange check if the range is full scan range
func (ran *Range) IsFullRange(unsignedIntHandle bool) bool {
	if unsignedIntHandle {
		if len(ran.LowVal) != 1 || len(ran.HighVal) != 1 {
			return false
		}
		return isBoundaryValue(ran.LowVal[0], true, true) &&
			isBoundaryValue(ran.HighVal[0], true, false)
	}
	if len(ran.LowVal) != len(ran.HighVal) {
		return false
	}
	for i := range ran.LowVal {
		leftIsBoundary := isBoundaryValue(ran.LowVal[i], false, true)
		leftIsNull := ran.LowVal[i].IsNull()
		rightIsBoundary := isBoundaryValue(ran.HighVal[i], false, false)
		rightIsNull := ran.HighVal[i].IsNull()
		// treat [NULL, +inf), (-inf, NULL] as full range
		if (!leftIsBoundary && !leftIsNull) ||
			(!rightIsBoundary && !rightIsNull) ||
			(leftIsNull && rightIsNull) {
			return false
		}
	}
	return true
}

// HasFullRange checks if any range in the slice is a full range.
func HasFullRange(ranges []*Range, unsignedIntHandle bool) bool {
	for _, ran := range ranges {
		if ran.IsFullRange(unsignedIntHandle) {
			return true
		}
	}
	return false
}

// Redact formats the ranges with the given redaction mode.
func (rs Ranges) Redact(redact string) string {
	var buf strings.Builder
	buf.WriteByte('[')
	for i, ran := range rs {
		if i > 0 {
			buf.WriteByte(' ')
		}
		ran.writeRedacted(&buf, redact)
	}
	buf.WriteByte(']')
	return buf.String()
}

// String implements the Stringer interface.
// Don't use it in the product.
func (ran *Range) String() string {
	return ran.Redact(errors.RedactLogDisable)
}

// Redact formats the range with the given redaction mode.
func (ran *Range) Redact(redact string) string {
	var buf strings.Builder
	ran.writeRedacted(&buf, redact)
	return buf.String()
}

func (ran *Range) writeRedacted(buf *strings.Builder, redact string) {
	if ran == nil {
		buf.WriteString("<nil>")
		return
	}
	l, r := byte('['), byte(']')
	if ran.LowExclude {
		l = '('
	}
	if ran.HighExclude {
		r = ')'
	}
	buf.WriteByte(l)
	writeRangeBound(buf, ran.LowVal, true, ran.lowUnbounded, redact)
	buf.WriteByte(',')
	writeRangeBound(buf, ran.HighVal, false, ran.highUnbounded, redact)
	buf.WriteByte(r)
}

func writeRangeBound(buf *strings.Builder, bound []types.Datum, isLeftSide, unbounded bool, redact string) {
	if unbounded && redact != errors.RedactLogDisable {
		if isLeftSide {
			buf.WriteString("-inf")
		} else {
			buf.WriteString("+inf")
		}
		return
	}
	for i, d := range bound {
		if i > 0 {
			buf.WriteByte(' ')
		}
		switch {
		case redact == errors.RedactLogDisable || d.Kind() == types.KindMinNotNull || d.Kind() == types.KindMaxValue:
			buf.WriteString(formatDatum(d, isLeftSide, true))
		case redact == errors.RedactLogEnable:
			buf.WriteByte('?')
		default:
			buf.WriteString("‹")
			buf.WriteString(formatDatum(d, isLeftSide, false))
			buf.WriteString("›")
		}
	}
}

// Encode encodes the range to its encoded value.
func (ran *Range) Encode(ec errctx.Context, loc *time.Location, lowBuffer, highBuffer []byte) (_, _ []byte, err error) {
	lowBuffer, err = codec.EncodeKey(loc, lowBuffer[:0], ran.LowVal...)
	err = ec.HandleError(err)
	if err != nil {
		return nil, nil, err
	}
	if ran.LowExclude {
		lowBuffer = kv.Key(lowBuffer).PrefixNext()
	}
	highBuffer, err = codec.EncodeKey(loc, highBuffer[:0], ran.HighVal...)
	err = ec.HandleError(err)
	if err != nil {
		return nil, nil, err
	}
	if !ran.HighExclude {
		highBuffer = kv.Key(highBuffer).PrefixNext()
	}
	return lowBuffer, highBuffer, nil
}

// Equal checks if two ranges are equal.
func (ran *Range) Equal(other *Range) bool {
	if ran == other {
		return true
	}
	if ran == nil || other == nil {
		return false
	}
	if ran.LowExclude != other.LowExclude || ran.HighExclude != other.HighExclude {
		return false
	}
	if len(ran.LowVal) != len(other.LowVal) || len(ran.HighVal) != len(other.HighVal) {
		return false
	}
	for i := range ran.LowVal {
		if !ran.LowVal[i].Equals(other.LowVal[i]) {
			return false
		}
	}
	for i := range ran.HighVal {
		if !ran.HighVal[i].Equals(other.HighVal[i]) {
			return false
		}
	}
	return true
}

// PrefixEqualLen tells you how long the prefix of the range is a point.
// e.g. If this range is (1 2 3, 1 2 +inf), then the return value is 2.
func (ran *Range) PrefixEqualLen(tc types.Context) (int, error) {
	// Here, len(ran.LowVal) always equal to len(ran.HighVal)
	for i := range len(ran.LowVal) {
		cmp, err := ran.LowVal[i].Compare(tc, &ran.HighVal[i], ran.Collators[i])
		if err != nil {
			return 0, errors.Trace(err)
		}
		if cmp != 0 {
			return i, nil
		}
	}
	return len(ran.LowVal), nil
}

// EmptyRangeSize is the size of empty range.
const EmptyRangeSize = int64(unsafe.Sizeof(Range{}))

// MemUsage gets the memory usage of range.
func (ran *Range) MemUsage() (sum int64) {
	// 16 is the size of Collator interface.
	sum = EmptyRangeSize + int64(len(ran.Collators))*16
	for _, val := range ran.LowVal {
		sum += val.MemUsage()
	}
	for _, val := range ran.HighVal {
		sum += val.MemUsage()
	}
	// We ignore size of collator currently.
	return sum
}

func isBoundaryValue(d types.Datum, unsignedIntHandle, isLeftSide bool) bool {
	isRightSide := !isLeftSide
	switch d.Kind() {
	case types.KindMinNotNull:
		return isLeftSide // -inf
	case types.KindMaxValue:
		return isRightSide // +inf
	case types.KindInt64:
		v := d.GetInt64()
		return (v == math.MinInt64 && isLeftSide) || // -inf
			(v == math.MaxInt64 && isRightSide) // +inf
	case types.KindUint64:
		v := d.GetUint64()
		return (v == 0 && unsignedIntHandle && isLeftSide) || // 0
			(v == math.MaxUint64 && isRightSide) // +inf
	default: // for other types, no concept of boundary value
		return false
	}
}

func formatDatum(d types.Datum, isLeftSide, formatIntExtrema bool) string {
	switch d.Kind() {
	case types.KindNull:
		return "NULL"
	case types.KindMinNotNull:
		return "-inf"
	case types.KindMaxValue:
		return "+inf"
	case types.KindInt64:
		v := d.GetInt64()
		if formatIntExtrema && isLeftSide && v == math.MinInt64 {
			return "-inf"
		}
		if formatIntExtrema && !isLeftSide && v == math.MaxInt64 {
			return "+inf"
		}
		return strconv.FormatInt(v, 10)
	case types.KindUint64:
		v := d.GetUint64()
		if formatIntExtrema && v == math.MaxUint64 && !isLeftSide {
			return "+inf"
		}
		return strconv.FormatUint(v, 10)
	case types.KindBytes:
		return fmt.Sprintf("%q", d.GetValue())
	case types.KindString:
		return fmt.Sprintf("%q", d.GetValue())
	case types.KindMysqlEnum, types.KindMysqlSet,
		types.KindMysqlJSON, types.KindBinaryLiteral, types.KindMysqlBit:
		return fmt.Sprintf("\"%v\"", d.GetValue())
	}
	return fmt.Sprintf("%v", d.GetValue())
}

// indexOrderDatum preserves the numeric index ordering of ENUM, SET and BIT values.
func indexOrderDatum(d types.Datum) (types.Datum, error) {
	switch d.Kind() {
	case types.KindMysqlEnum:
		return types.NewUintDatum(d.GetMysqlEnum().Value), nil
	case types.KindMysqlSet:
		return types.NewUintDatum(d.GetMysqlSet().Value), nil
	case types.KindMysqlBit, types.KindBinaryLiteral:
		// Match codec.EncodeKey: an unrepresentable literal must fail even if
		// the statement context would otherwise truncate it to a warning.
		value, err := d.GetBinaryLiteral().ToInt(types.StrictContext)
		if err != nil {
			return types.Datum{}, err
		}
		return types.NewUintDatum(value), nil
	default:
		return d, nil
	}
}

// compareLexicographically compares two bounds from two ranges and returns 0, 1, -1
// for equal, greater than or less than respectively. It gets the two bounds,
// collations and if each bound is open (open1, open2) or closed. In addition,
// it also gets if each bound is lower or upper (low1, low2).
// Lower bounds logically can be extended with -infinity and upper bounds can be extended with +infinity.
func compareLexicographically(tc types.Context, bound1, bound2 []types.Datum, collators []collate.Collator,
	open1, open2, low1, low2 bool) (int, error) {
	n1 := len(bound1)
	n2 := len(bound2)
	for i := range min(n1, n2) {
		// Datum.Compare uses names for ENUM/SET and bytes for BIT literals.
		// Range bounds must instead follow their numeric index storage order.
		left, err := indexOrderDatum(bound1[i])
		if err != nil {
			return 0, err
		}
		right, err := indexOrderDatum(bound2[i])
		if err != nil {
			return 0, err
		}
		cmp, err := left.Compare(tc, &right, collators[i])
		if err != nil {
			return 0, err
		}
		if cmp != 0 {
			return cmp, nil
		}
	}
	// A closed lower prefix precedes every suffix, including NULL. An open
	// upper prefix does too; the other prefix bounds follow every suffix.
	// No Datum sentinel represents these positions outside all suffix values.
	if n1 < n2 {
		if low1 != open1 {
			return -1, nil
		}
		return 1, nil
	}
	if n2 < n1 {
		if low2 != open2 {
			return 1, nil
		}
		return -1, nil
	}

	switch {
	case !open1 && !open2:
		return 0, nil
	case open1 == open2:
		if low1 == low2 {
			return 0, nil
		} else if low1 {
			return 1, nil
		}
		return -1, nil
	case open1:
		if low1 {
			return 1, nil
		}
		return -1, nil
	default:
		// Same as case open2:
		if low2 {
			return -1, nil
		}
		return 1, nil
	}
}

// Check if a list of Datum is a prefix of another list of Datum. This is useful for checking if
// lower/upper bound of a range is a subset of another.
func prefix(tc types.Context, superValue []types.Datum, supValue []types.Datum, length int, collators []collate.Collator) bool {
	for i := range length {
		cmp, err := superValue[i].Compare(tc, &supValue[i], collators[i])
		if (err != nil) || (cmp != 0) {
			return false
		}
	}
	return true
}

// Subset checks if a list of ranges(rs) is a subset of another list of ranges(superRanges).
// This is true if every range in the first list is a subset of any
// range in the second list. Also, we check if all elements of superRanges are covered.
func (rs Ranges) Subset(tc types.Context, superRanges Ranges) bool {
	var subset bool
	superRangesCovered := make([]bool, len(superRanges))
	if len(rs) == 0 {
		return len(superRanges) == 0
	} else if len(superRanges) == 0 {
		// unrestricted superRanges and restricted rs
		return true
	}

	for _, subRange := range rs {
		subset = false
		for i, superRange := range superRanges {
			if subRange.Subset(tc, superRange) {
				subset = true
				superRangesCovered[i] = true
				break
			}
		}
		if !subset {
			return false
		}
	}
	for i := range superRangesCovered {
		if !superRangesCovered[i] {
			return false
		}
	}

	return true
}

func checkCollators(ran1 *Range, ran2 *Range, length int) bool {
	// Make sure both ran and superRange have the same collations.
	// The current code path for this function always will have same collation
	// for ran and superRange. It is added here for future
	// use of the function.
	for i := range length {
		if ran1.Collators[i] != ran2.Collators[i] {
			return false
		}
	}
	return true
}

// Subset for Range type, check if range(ran)  is a subset of another range(otherRange).
// This is done by:
//   - Both ran and otherRange have the same collators. This is not needed for the current code path.
//     But, it is used here for future use of the function.
//   - Checking if the lower/upper bound of otherRange covers the corresponding lower/upper bound of ran.
//     Thus include checking open/closed inetrvals.
func (ran *Range) Subset(tc types.Context, otherRange *Range) bool {
	if len(ran.LowVal) < len(otherRange.LowVal) {
		return false
	}

	if !checkCollators(ran, otherRange, len(otherRange.LowVal)) {
		return false
	}

	// Either otherRange is closed or both ranges have the same open/close setting.
	lowExcludeOK := !otherRange.LowExclude || ran.LowExclude == otherRange.LowExclude
	highExcludeOK := !otherRange.HighExclude || ran.HighExclude == otherRange.HighExclude
	if !lowExcludeOK || !highExcludeOK {
		return false
	}

	return prefix(tc, otherRange.LowVal, ran.LowVal, len(otherRange.LowVal), ran.Collators) &&
		prefix(tc, otherRange.HighVal, ran.HighVal, len(otherRange.LowVal), ran.Collators)
}

// IntersectRange computes intersection between two ranges. err is set of something went wrong
// during comparison.
func (ran *Range) IntersectRange(tc types.Context, otherRange *Range) (*Range, error) {
	intersectLength := max(len(ran.LowVal), len(otherRange.LowVal))
	result := &Range{
		LowVal:    make([]types.Datum, 0, intersectLength),
		HighVal:   make([]types.Datum, 0, intersectLength),
		Collators: make([]collate.Collator, 0, intersectLength),
	}

	otherRangeMoreGranual := false
	if len(ran.LowVal) > len(otherRange.LowVal) {
		result.Collators = ran.Collators
	} else {
		result.Collators = otherRange.Collators
		otherRangeMoreGranual = true
	}

	lowVsHigh, err := compareLexicographically(tc, ran.LowVal, otherRange.HighVal, result.Collators,
		ran.LowExclude, otherRange.HighExclude, true, false)
	if err != nil {
		return &Range{}, err
	}
	if lowVsHigh == 1 {
		return nil, nil
	}

	lowVsHigh, err = compareLexicographically(tc, otherRange.LowVal, ran.HighVal, result.Collators,
		otherRange.LowExclude, ran.HighExclude, true, false)
	if err != nil {
		return &Range{}, err
	}
	if lowVsHigh == 1 {
		return nil, nil
	}

	lowVsLow, err := compareLexicographically(tc, ran.LowVal, otherRange.LowVal,
		result.Collators, ran.LowExclude, otherRange.LowExclude, true, true)
	if err != nil {
		return &Range{}, err
	}
	if lowVsLow == -1 || (lowVsLow == 0 && otherRangeMoreGranual) {
		result.LowVal = otherRange.LowVal
		result.LowExclude = otherRange.LowExclude
		result.lowUnbounded = otherRange.lowUnbounded && (lowVsLow != 0 || ran.lowUnbounded)
	} else {
		result.LowVal = ran.LowVal
		result.LowExclude = ran.LowExclude
		result.lowUnbounded = ran.lowUnbounded && (lowVsLow != 0 || otherRange.lowUnbounded)
	}

	highVsHigh, err := compareLexicographically(tc, ran.HighVal, otherRange.HighVal,
		result.Collators, ran.HighExclude, otherRange.HighExclude, false, false)
	if err != nil {
		return &Range{}, err
	}
	if highVsHigh == 1 || (highVsHigh == 0 && otherRangeMoreGranual) {
		result.HighVal = otherRange.HighVal
		result.HighExclude = otherRange.HighExclude
		result.highUnbounded = otherRange.highUnbounded && (highVsHigh != 0 || ran.highUnbounded)
	} else {
		result.HighVal = ran.HighVal
		result.HighExclude = ran.HighExclude
		result.highUnbounded = ran.highUnbounded && (highVsHigh != 0 || otherRange.highUnbounded)
	}
	return result, nil
}

// IntersectRanges computes pairwise intersection between each element in rs and otherRangeList.
func (rs Ranges) IntersectRanges(tc types.Context, otherRanges Ranges) Ranges {
	result := Ranges{}
	for _, rsRange := range rs {
		for _, otherRange := range otherRanges {
			subsetLength := min(len(rsRange.LowVal), len(otherRange.LowVal))
			if !checkCollators(rsRange, otherRange, subsetLength) {
				return nil
			}
			oneIntersection, err := rsRange.IntersectRange(tc, otherRange)
			if err != nil {
				return nil
			}
			if oneIntersection != nil {
				result = append(result, oneIntersection)
			}
		}
	}
	return result
}
