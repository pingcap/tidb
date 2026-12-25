// Copyright 2015 PingCAP, Inc.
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

package expression

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"testing"
	"time"
	"unsafe"

	"github.com/pingcap/tidb/pkg/param"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/cascades/base"
	"github.com/pingcap/tidb/pkg/sessionctx/stmtctx"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

func TestBaseBuiltin(t *testing.T) {
	ctx := mock.NewContext()
	bf, err := newBaseBuiltinFuncWithTp(ctx, "", nil, types.ETTimestamp)
	require.NoError(t, err)
	_, _, err = bf.evalInt(ctx, chunk.Row{})
	require.Error(t, err)
	_, _, err = bf.evalReal(ctx, chunk.Row{})
	require.Error(t, err)
	_, _, err = bf.evalString(ctx, chunk.Row{})
	require.Error(t, err)
	_, _, err = bf.evalDecimal(ctx, chunk.Row{})
	require.Error(t, err)
	_, _, err = bf.evalTime(ctx, chunk.Row{})
	require.Error(t, err)
	_, _, err = bf.evalDuration(ctx, chunk.Row{})
	require.Error(t, err)
	_, _, err = bf.evalJSON(ctx, chunk.Row{})
	require.Error(t, err)
}

func TestClone(t *testing.T) {
	builtinFuncs := []builtinFunc{
		&builtinArithmeticPlusRealSig{}, &builtinArithmeticPlusDecimalSig{}, &builtinArithmeticPlusIntSig{}, &builtinArithmeticMinusRealSig{}, &builtinArithmeticMinusDecimalSig{},
		&builtinArithmeticMinusIntSig{}, &builtinArithmeticDivideRealSig{}, &builtinArithmeticDivideDecimalSig{}, &builtinArithmeticMultiplyRealSig{}, &builtinArithmeticMultiplyDecimalSig{},
		&builtinArithmeticMultiplyIntUnsignedSig{}, &builtinArithmeticMultiplyIntSig{}, &builtinArithmeticIntDivideIntSig{}, &builtinArithmeticIntDivideDecimalSig{},
		&builtinArithmeticModIntUnsignedUnsignedSig{}, &builtinArithmeticModIntUnsignedSignedSig{}, &builtinArithmeticModIntSignedUnsignedSig{}, &builtinArithmeticModIntSignedSignedSig{},
		&builtinArithmeticModRealSig{}, &builtinArithmeticModDecimalSig{}, &builtinCastIntAsIntSig{}, &builtinCastIntAsRealSig{}, &builtinCastIntAsStringSig{},
		&builtinCastIntAsDecimalSig{}, &builtinCastIntAsTimeSig{}, &builtinCastIntAsDurationSig{}, &builtinCastIntAsJSONSig{}, &builtinCastRealAsIntSig{},
		&builtinCastRealAsRealSig{}, &builtinCastRealAsStringSig{}, &builtinCastRealAsDecimalSig{}, &builtinCastRealAsTimeSig{}, &builtinCastRealAsDurationSig{},
		&builtinCastRealAsJSONSig{}, &builtinCastDecimalAsIntSig{}, &builtinCastDecimalAsRealSig{}, &builtinCastDecimalAsStringSig{}, &builtinCastDecimalAsDecimalSig{},
		&builtinCastDecimalAsTimeSig{}, &builtinCastDecimalAsDurationSig{}, &builtinCastDecimalAsJSONSig{}, &builtinCastStringAsIntSig{}, &builtinCastStringAsRealSig{},
		&builtinCastStringAsStringSig{}, &builtinCastStringAsDecimalSig{}, &builtinCastStringAsTimeSig{}, &builtinCastStringAsDurationSig{}, &builtinCastStringAsJSONSig{},
		&builtinCastTimeAsIntSig{}, &builtinCastTimeAsRealSig{}, &builtinCastTimeAsStringSig{}, &builtinCastTimeAsDecimalSig{}, &builtinCastTimeAsTimeSig{},
		&builtinCastTimeAsDurationSig{}, &builtinCastTimeAsJSONSig{}, &builtinCastDurationAsIntSig{}, &builtinCastDurationAsRealSig{}, &builtinCastDurationAsStringSig{},
		&builtinCastDurationAsDecimalSig{}, &builtinCastDurationAsTimeSig{}, &builtinCastDurationAsDurationSig{}, &builtinCastDurationAsJSONSig{}, &builtinCastJSONAsIntSig{},
		&builtinCastJSONAsRealSig{}, &builtinCastJSONAsStringSig{}, &builtinCastJSONAsDecimalSig{}, &builtinCastJSONAsTimeSig{}, &builtinCastJSONAsDurationSig{},
		&builtinCastJSONAsJSONSig{}, &builtinCoalesceIntSig{}, &builtinCoalesceRealSig{}, &builtinCoalesceDecimalSig{}, &builtinCoalesceStringSig{},
		&builtinCoalesceTimeSig{}, &builtinCoalesceDurationSig{}, &builtinGreatestIntSig{}, &builtinGreatestRealSig{}, &builtinGreatestDecimalSig{},
		&builtinGreatestStringSig{}, &builtinGreatestTimeSig{}, &builtinLeastIntSig{}, &builtinLeastRealSig{}, &builtinLeastDecimalSig{},
		&builtinLeastStringSig{}, &builtinLeastTimeSig{}, &builtinIntervalIntSig{}, &builtinIntervalRealSig{}, &builtinLTIntSig{},
		&builtinLTRealSig{}, &builtinLTDecimalSig{}, &builtinLTStringSig{}, &builtinLTDurationSig{}, &builtinLTTimeSig{},
		&builtinLEIntSig{}, &builtinLERealSig{}, &builtinLEDecimalSig{}, &builtinLEStringSig{}, &builtinLEDurationSig{},
		&builtinLETimeSig{}, &builtinGTIntSig{}, &builtinGTRealSig{}, &builtinGTDecimalSig{}, &builtinGTStringSig{},
		&builtinGTTimeSig{}, &builtinGTDurationSig{}, &builtinGEIntSig{}, &builtinGERealSig{}, &builtinGEDecimalSig{},
		&builtinGEStringSig{}, &builtinGETimeSig{}, &builtinGEDurationSig{}, &builtinNEIntSig{}, &builtinNERealSig{},
		&builtinNEDecimalSig{}, &builtinNEStringSig{}, &builtinNETimeSig{}, &builtinNEDurationSig{}, &builtinNullEQIntSig{},
		&builtinNullEQRealSig{}, &builtinNullEQDecimalSig{}, &builtinNullEQStringSig{}, &builtinNullEQTimeSig{}, &builtinNullEQDurationSig{},
		&builtinCaseWhenIntSig{}, &builtinCaseWhenRealSig{}, &builtinCaseWhenDecimalSig{}, &builtinCaseWhenStringSig{}, &builtinCaseWhenTimeSig{},
		&builtinCaseWhenDurationSig{}, &builtinIfNullIntSig{}, &builtinIfNullRealSig{}, &builtinIfNullDecimalSig{}, &builtinIfNullStringSig{},
		&builtinIfNullTimeSig{}, &builtinIfNullDurationSig{}, &builtinIfNullJSONSig{}, &builtinIfIntSig{}, &builtinIfRealSig{},
		&builtinIfDecimalSig{}, &builtinIfStringSig{}, &builtinIfTimeSig{}, &builtinIfDurationSig{}, &builtinIfJSONSig{},
		&builtinAesDecryptSig{}, &builtinAesDecryptIVSig{}, &builtinAesEncryptSig{}, &builtinAesEncryptIVSig{}, &builtinCompressSig{},
		&builtinMD5Sig{}, &builtinPasswordSig{}, &builtinRandomBytesSig{}, &builtinSHA1Sig{}, &builtinSHA2Sig{},
		&builtinUncompressSig{}, &builtinUncompressedLengthSig{}, &builtinDatabaseSig{}, &builtinFoundRowsSig{}, &builtinCurrentUserSig{},
		&builtinUserSig{}, &builtinConnectionIDSig{}, &builtinLastInsertIDSig{}, &builtinLastInsertIDWithIDSig{}, &builtinVersionSig{}, &builtinVersionWithUpdateSig{},
		&builtinTiDBVersionSig{}, &builtinRowCountSig{}, &builtinJSONTypeSig{}, &builtinJSONQuoteSig{}, &builtinJSONUnquoteSig{},
		&builtinJSONArraySig{}, &builtinJSONArrayAppendSig{}, &builtinJSONObjectSig{}, &builtinJSONExtractSig{}, &builtinJSONSetSig{},
		&builtinJSONInsertSig{}, &builtinJSONReplaceSig{}, &builtinJSONRemoveSig{}, &builtinJSONMergeSig{}, &builtinJSONContainsSig{},
		&builtinJSONStorageSizeSig{}, &builtinJSONDepthSig{}, &builtinJSONSearchSig{}, &builtinJSONKeysSig{}, &builtinJSONKeys2ArgsSig{}, &builtinJSONLengthSig{},
		&builtinLikeSig{}, &builtinIlikeSig{}, &builtinRegexpLikeFuncSig{}, &builtinRegexpSubstrFuncSig{}, &builtinRegexpInStrFuncSig{}, &builtinRegexpReplaceFuncSig{}, &builtinAbsRealSig{}, &builtinAbsIntSig{},
		&builtinAbsUIntSig{}, &builtinAbsDecSig{}, &builtinRoundRealSig{}, &builtinRoundIntSig{}, &builtinRoundDecSig{},
		&builtinRoundWithFracRealSig{}, &builtinRoundWithFracIntSig{}, &builtinRoundWithFracDecSig{}, &builtinCeilRealSig{}, &builtinCeilIntToDecSig{},
		&builtinCeilIntToIntSig{}, &builtinCeilDecToIntSig{}, &builtinCeilDecToDecSig{}, &builtinFloorRealSig{}, &builtinFloorIntToDecSig{},
		&builtinFloorIntToIntSig{}, &builtinFloorDecToIntSig{}, &builtinFloorDecToDecSig{}, &builtinLog1ArgSig{}, &builtinLog2ArgsSig{},
		&builtinLog2Sig{}, &builtinLog10Sig{}, &builtinRandSig{}, &builtinRandWithSeedFirstGenSig{}, &builtinPowSig{},
		&builtinConvSig{}, &builtinCRC32Sig{}, &builtinSignSig{}, &builtinSqrtSig{}, &builtinAcosSig{},
		&builtinAsinSig{}, &builtinAtan1ArgSig{}, &builtinAtan2ArgsSig{}, &builtinCosSig{}, &builtinCotSig{},
		&builtinDegreesSig{}, &builtinExpSig{}, &builtinPISig{}, &builtinRadiansSig{}, &builtinSinSig{},
		&builtinTanSig{}, &builtinTruncateIntSig{}, &builtinTruncateRealSig{}, &builtinTruncateDecimalSig{}, &builtinTruncateUintSig{},
		&builtinSleepSig{}, &builtinLockSig{}, &builtinReleaseLockSig{}, &builtinDecimalAnyValueSig{}, &builtinDurationAnyValueSig{},
		&builtinIntAnyValueSig{}, &builtinJSONAnyValueSig{}, &builtinRealAnyValueSig{}, &builtinStringAnyValueSig{}, &builtinTimeAnyValueSig{},
		&builtinInetAtonSig{}, &builtinInetNtoaSig{}, &builtinInet6AtonSig{}, &builtinInet6NtoaSig{}, &builtinIsIPv4Sig{},
		&builtinIsIPv4CompatSig{}, &builtinIsIPv4MappedSig{}, &builtinIsIPv6Sig{}, &builtinUUIDSig{}, &builtinNameConstIntSig{},
		&builtinNameConstRealSig{}, &builtinNameConstDecimalSig{}, &builtinNameConstTimeSig{}, &builtinNameConstDurationSig{}, &builtinNameConstStringSig{},
		&builtinNameConstJSONSig{}, &builtinLogicAndSig{}, &builtinLogicOrSig{}, &builtinLogicXorSig{}, &builtinRealIsTrueSig{},
		&builtinDecimalIsTrueSig{}, &builtinIntIsTrueSig{}, &builtinRealIsFalseSig{}, &builtinDecimalIsFalseSig{}, &builtinIntIsFalseSig{},
		&builtinUnaryMinusIntSig{}, &builtinDecimalIsNullSig{}, &builtinDurationIsNullSig{}, &builtinIntIsNullSig{}, &builtinRealIsNullSig{},
		&builtinStringIsNullSig{}, &builtinTimeIsNullSig{}, &builtinUnaryNotRealSig{}, &builtinUnaryNotDecimalSig{}, &builtinUnaryNotIntSig{}, &builtinSleepSig{}, &builtinInIntSig{},
		&builtinInStringSig{}, &builtinInDecimalSig{}, &builtinInRealSig{}, &builtinInTimeSig{}, &builtinInDurationSig{},
		&builtinInJSONSig{}, &builtinRowSig{}, &builtinSetStringVarSig{}, &builtinSetIntVarSig{}, &builtinSetRealVarSig{}, &builtinSetDecimalVarSig{},
		&builtinGetIntVarSig{}, &builtinGetRealVarSig{}, &builtinGetDecimalVarSig{}, &builtinGetStringVarSig{}, &builtinLockSig{},
		&builtinReleaseLockSig{}, &builtinValuesIntSig{}, &builtinValuesRealSig{}, &builtinValuesDecimalSig{}, &builtinValuesStringSig{},
		&builtinValuesTimeSig{}, &builtinValuesDurationSig{}, &builtinValuesJSONSig{}, &builtinBitCountSig{}, &builtinGetParamStringSig{},
		&builtinLengthSig{}, &builtinASCIISig{}, &builtinConcatSig{}, &builtinConcatWSSig{}, &builtinLeftSig{},
		&builtinLeftUTF8Sig{}, &builtinRightSig{}, &builtinRightUTF8Sig{}, &builtinRepeatSig{}, &builtinLowerSig{},
		&builtinReverseUTF8Sig{}, &builtinReverseSig{}, &builtinSpaceSig{}, &builtinUpperSig{}, &builtinStrcmpSig{},
		&builtinReplaceSig{}, &builtinConvertSig{}, &builtinSubstring2ArgsSig{}, &builtinSubstring3ArgsSig{}, &builtinSubstring2ArgsUTF8Sig{},
		&builtinSubstring3ArgsUTF8Sig{}, &builtinSubstringIndexSig{}, &builtinLocate2ArgsUTF8Sig{}, &builtinLocate3ArgsUTF8Sig{}, &builtinLocate2ArgsSig{},
		&builtinLocate3ArgsSig{}, &builtinHexStrArgSig{}, &builtinHexIntArgSig{}, &builtinUnHexSig{}, &builtinTrim1ArgSig{},
		&builtinTrim2ArgsSig{}, &builtinTrim3ArgsSig{}, &builtinLTrimSig{}, &builtinRTrimSig{}, &builtinLpadUTF8Sig{},
		&builtinLpadSig{}, &builtinRpadUTF8Sig{}, &builtinRpadSig{}, &builtinBitLengthSig{}, &builtinCharSig{},
		&builtinCharLengthUTF8Sig{}, &builtinFindInSetSig{}, &builtinMakeSetSig{}, &builtinOctIntSig{}, &builtinOctStringSig{},
		&builtinOrdSig{}, &builtinQuoteSig{}, &builtinBinSig{}, &builtinEltSig{}, &builtinExportSet3ArgSig{},
		&builtinExportSet4ArgSig{}, &builtinExportSet5ArgSig{}, &builtinFormatWithLocaleSig{}, &builtinFormatSig{}, &builtinFromBase64Sig{},
		&builtinToBase64Sig{}, &builtinInsertSig{}, &builtinInsertUTF8Sig{}, &builtinInstrUTF8Sig{}, &builtinInstrSig{},
		&builtinFieldRealSig{}, &builtinFieldIntSig{}, &builtinFieldStringSig{}, &builtinDateSig{}, &builtinDateLiteralSig{},
		&builtinDateDiffSig{}, &builtinNullTimeDiffSig{}, &builtinTimeStringTimeDiffSig{}, &builtinDurationStringTimeDiffSig{}, &builtinDurationDurationTimeDiffSig{},
		&builtinStringTimeTimeDiffSig{}, &builtinStringDurationTimeDiffSig{}, &builtinStringStringTimeDiffSig{}, &builtinTimeTimeTimeDiffSig{}, &builtinDateFormatSig{},
		&builtinHourSig{}, &builtinMinuteSig{}, &builtinSecondSig{}, &builtinMicroSecondSig{}, &builtinMonthSig{},
		&builtinMonthNameSig{}, &builtinNowWithArgSig{}, &builtinNowWithoutArgSig{}, &builtinDayNameSig{}, &builtinDayOfMonthSig{},
		&builtinDayOfWeekSig{}, &builtinDayOfYearSig{}, &builtinWeekWithModeSig{}, &builtinWeekWithoutModeSig{}, &builtinWeekDaySig{},
		&builtinWeekOfYearSig{}, &builtinYearSig{}, &builtinYearWeekWithModeSig{}, &builtinYearWeekWithoutModeSig{}, &builtinGetFormatSig{},
		&builtinSysDateWithFspSig{}, &builtinSysDateWithoutFspSig{}, &builtinCurrentDateSig{}, &builtinCurrentTime0ArgSig{}, &builtinCurrentTime1ArgSig{},
		&builtinTimeSig{}, &builtinTimeLiteralSig{}, &builtinUTCDateSig{}, &builtinUTCTimestampWithArgSig{}, &builtinUTCTimestampWithoutArgSig{},
		&builtinAddDatetimeAndDurationSig{}, &builtinAddDatetimeAndStringSig{}, &builtinAddTimeDateTimeNullSig{}, &builtinAddStringAndDurationSig{}, &builtinAddStringAndStringSig{},
		&builtinAddTimeStringNullSig{}, &builtinAddDurationAndDurationSig{}, &builtinAddDurationAndStringSig{}, &builtinAddTimeDurationNullSig{}, &builtinAddDateAndDurationSig{},
		&builtinAddDateAndStringSig{}, &builtinSubDatetimeAndDurationSig{}, &builtinSubDatetimeAndStringSig{}, &builtinSubTimeDateTimeNullSig{}, &builtinSubStringAndDurationSig{},
		&builtinSubStringAndStringSig{}, &builtinSubTimeStringNullSig{}, &builtinSubDurationAndDurationSig{}, &builtinSubDurationAndStringSig{}, &builtinSubTimeDurationNullSig{},
		&builtinSubDateAndDurationSig{}, &builtinSubDateAndStringSig{}, &builtinUnixTimestampCurrentSig{}, &builtinUnixTimestampIntSig{}, &builtinUnixTimestampDecSig{},
		&builtinConvertTzSig{}, &builtinMakeDateSig{}, &builtinMakeTimeSig{}, &builtinPeriodAddSig{}, &builtinPeriodDiffSig{},
		&builtinQuarterSig{}, &builtinSecToTimeSig{}, &builtinTimeToSecSig{}, &builtinTimestampAddSig{}, &builtinToDaysSig{},
		&builtinToSecondsSig{}, &builtinUTCTimeWithArgSig{}, &builtinUTCTimeWithoutArgSig{}, &builtinTimestamp1ArgSig{}, &builtinTimestamp2ArgsSig{},
		&builtinTimestampLiteralSig{}, &builtinLastDaySig{}, &builtinStrToDateDateSig{}, &builtinStrToDateDatetimeSig{}, &builtinStrToDateDurationSig{},
		&builtinFromUnixTime1ArgSig{}, &builtinFromUnixTime2ArgSig{}, &builtinExtractDatetimeFromStringSig{}, &builtinExtractDatetimeSig{}, &builtinExtractDurationSig{}, &builtinAddSubDateAsStringSig{},
		&builtinAddSubDateDatetimeAnySig{}, &builtinAddSubDateDurationAnySig{}, &builtinUUIDv4Sig{}, &builtinUUIDv7Sig{}, &builtinUUIDVersionSig{}, &builtinUUIDTimestampSig{},
	}
	for _, f := range builtinFuncs {
		cf := f.Clone()
		require.IsType(t, f, cf)
	}
}

func TestSubstituteSource(t *testing.T) {
	ctx := mock.NewContext()
	tp := types.NewFieldType(mysql.TypeTiny)
	col := &Column{UniqueID: 1, RetType: types.NewFieldType(mysql.TypeLonglong)}
	other := &Column{UniqueID: 2, RetType: types.NewFieldType(mysql.TypeLonglong)}
	newLT := func() *ScalarFunction {
		f, err := NewFunction(ctx, ast.LT, tp, col, NewOne())
		require.NoError(t, err)
		return f.(*ScalarFunction)
	}
	// The name of the substituted function tells whether it was built from its
	// source (gt) or from its current arguments (lt).
	substitute := func(f *ScalarFunction, fromSource bool) string {
		schema, replacements := NewSchema(col), []Expression{other}
		failed, result := ColumnSubstituteAll(ctx, f, schema, replacements)
		if fromSource {
			var err error
			failed, result, err = ColumnSubstituteAllFromSource(ctx, f, schema, replacements)
			require.NoError(t, err)
		}
		require.False(t, failed)
		require.Equal(t, []*Column{other}, ExtractColumns(result))
		return result.(*ScalarFunction).FuncName.L
	}
	hash64 := func(f *ScalarFunction) uint64 {
		hasher := base.NewHashEqualer()
		f.Hash64(hasher)
		return hasher.Sum64()
	}
	requireSame := func(a, b *ScalarFunction) {
		require.True(t, a.Equal(ctx, b))
		require.True(t, a.Equals(b))
		require.Equal(t, a.HashCode(), b.HashCode())
		require.Equal(t, a.CanonicalHashCode(), b.CanonicalHashCode())
		require.Equal(t, hash64(a), hash64(b))
		require.Equal(t, a.MemoryUsage(), b.MemoryUsage())
	}

	plain, sourced := newLT(), newLT()
	sources := &SubstituteSources{}
	sources.Set(sourced, []Expression{col, NewOne()}, func(ctx BuildContext, args []Expression) (Expression, error) {
		return NewFunction(ctx, ast.GT, tp, args...)
	})
	clone := sourced.Clone().(*ScalarFunction)
	cloneWithArgs := sourced.CloneWithArgs(sourced.GetArgs()).(*ScalarFunction)
	requireSame(plain, sourced)
	requireSame(plain, clone)
	requireSame(plain, cloneWithArgs)
	require.Equal(t, ast.LT, substitute(plain, true))
	require.Equal(t, ast.GT, substitute(sourced, true))
	require.Equal(t, ast.GT, substitute(clone, true))
	require.Equal(t, ast.GT, substitute(cloneWithArgs, true))
	// Only ColumnSubstituteAllFromSource uses the source.
	require.Equal(t, ast.LT, substitute(sourced, false))

	// Changing the source of a clone does not change the one it was cloned
	// from. A source over other columns than the function is not used.
	clone.transformSubstituteSource(func(e Expression) Expression {
		if e == col {
			return other
		}
		return e
	})
	requireSame(plain, clone)
	require.Equal(t, ast.LT, substitute(clone, true))
	require.Equal(t, ast.GT, substitute(sourced, true))

	// Wrap applies to what the source builds. The error of building a
	// function from its source is returned as it is.
	wrapped, twin := newLT(), newLT()
	require.False(t, sources.Wrap(wrapped, nil))
	sources.Set(wrapped, []Expression{col, NewOne()}, func(ctx BuildContext, args []Expression) (Expression, error) {
		return NewFunction(ctx, ast.GT, tp, args...)
	})
	require.True(t, sources.Wrap(wrapped, func(ctx BuildContext, built Expression) (Expression, error) {
		return NewFunction(ctx, ast.UnaryNot, tp, built)
	}))
	requireSame(twin, wrapped)
	require.Equal(t, ast.UnaryNot, substitute(wrapped, true))
	buildErr := errors.New("cannot build")
	require.True(t, sources.Wrap(wrapped, func(BuildContext, Expression) (Expression, error) { return nil, buildErr }))
	failed, _, err := ColumnSubstituteAllFromSource(ctx, wrapped, NewSchema(col), []Expression{other})
	require.True(t, failed)
	require.ErrorIs(t, err, buildErr)

	// A deferred error is pending until a function sharing its key is built
	// again from its source.
	require.False(t, sources.Defer(newLT(), "key", buildErr))
	require.NoError(t, sources.PendingError())
	deferred, duplicate := newLT(), newLT()
	for _, f := range []*ScalarFunction{deferred, duplicate} {
		sources.Set(f, []Expression{col, NewOne()}, func(ctx BuildContext, args []Expression) (Expression, error) {
			return NewFunction(ctx, ast.GT, tp, args...)
		})
		require.True(t, sources.Defer(f, "key", buildErr))
	}
	requireSame(twin, deferred)
	require.ErrorIs(t, sources.PendingError(), buildErr)
	require.Equal(t, ast.LT, substitute(deferred, false))
	require.ErrorIs(t, sources.PendingError(), buildErr)
	require.True(t, sources.Wrap(duplicate, func(_ BuildContext, built Expression) (Expression, error) { return built, nil }))
	require.Equal(t, ast.GT, substitute(duplicate, true))
	require.NoError(t, sources.PendingError())

	sources.Release()
	require.NoError(t, sources.PendingError())
	requireSame(plain, sourced)
	require.Equal(t, ast.LT, substitute(sourced, true))
	require.Equal(t, ast.LT, substitute(sourced.Clone().(*ScalarFunction), true))
	require.Equal(t, ast.LT, substitute(cloneWithArgs, true))
	clone.transformSubstituteSource(func(e Expression) Expression { return e })
	require.Equal(t, ast.LT, substitute(clone, true))
}

func TestSubstituteSourceInPlaceTransform(t *testing.T) {
	ctx := mock.NewContext()
	tp := types.NewFieldType(mysql.TypeLonglong)
	col := &Column{UniqueID: 1, RetType: types.NewFieldType(mysql.TypeLonglong)}
	other := &Column{UniqueID: 2, RetType: types.NewFieldType(mysql.TypeLonglong)}
	third := &Column{UniqueID: 3, RetType: types.NewFieldType(mysql.TypeLonglong)}
	sources := &SubstituteSources{}
	// Each level is a function of the level below, held twice as the same
	// object by both the arguments and the source of the function.
	const depth = 6
	var expr Expression = col
	nodes := []Expression{col}
	for range depth {
		f, err := NewFunction(ctx, ast.Plus, tp, expr, expr)
		require.NoError(t, err)
		sf := f.(*ScalarFunction)
		require.Same(t, expr, sf.GetArgs()[0])
		require.Same(t, expr, sf.GetArgs()[1])
		sources.Set(sf, []Expression{expr, expr}, func(ctx BuildContext, args []Expression) (Expression, error) {
			return NewFunction(ctx, ast.Minus, tp, args...)
		})
		expr = sf
		nodes = append(nodes, sf)
	}
	clone := nodes[1].Clone().(*ScalarFunction)
	require.Len(t, sources.entries, depth)

	visits := make(map[Expression]int)
	replace := func(e Expression) (Expression, bool) {
		visits[e]++
		if e == col {
			return other, true
		}
		return e, false
	}
	require.Same(t, expr, NewInPlaceTransformer(replace).Transform(expr))
	// Every node is transformed once, however many times it is referenced.
	require.Len(t, visits, len(nodes))
	for _, node := range nodes {
		require.Equal(t, 1, visits[node])
	}
	// Only the function whose source held the column gets a new source.
	require.Len(t, sources.entries, depth+1)
	require.Equal(t, []*Column{other}, ExtractColumns(expr)[:1])
	for _, c := range ExtractColumns(expr) {
		require.Same(t, other, c)
	}
	// The sources follow the arguments, so they are still used.
	failed, result, err := ColumnSubstituteAllFromSource(ctx, expr, NewSchema(other), []Expression{third})
	require.NoError(t, err)
	require.False(t, failed)
	require.Equal(t, ast.Minus, result.(*ScalarFunction).FuncName.L)
	for _, c := range ExtractColumns(result) {
		require.Same(t, third, c)
	}
	// A clone taken before keeps the source recorded for it.
	require.Same(t, col, clone.source.get().args[0])
	require.Same(t, other, nodes[1].(*ScalarFunction).source.get().args[0])

	// Another round over the transformed expression changes nothing.
	clear(visits)
	NewInPlaceTransformer(replace).Transform(expr)
	require.Len(t, visits, len(nodes))
	require.Len(t, sources.entries, depth+1)
}

func TestGetUint64FromConstant(t *testing.T) {
	ctx := mock.NewContext()
	con := &Constant{
		Value: types.NewDatum(nil),
	}
	_, isNull, ok := GetUint64FromConstant(ctx, con)
	require.True(t, ok)
	require.True(t, isNull)

	con = &Constant{
		Value: types.NewIntDatum(-1),
	}
	_, _, ok = GetUint64FromConstant(ctx, con)
	require.False(t, ok)

	con.Value = types.NewIntDatum(1)
	num, isNull, ok := GetUint64FromConstant(ctx, con)
	require.True(t, ok)
	require.False(t, isNull)
	require.Equal(t, uint64(1), num)

	con.Value = types.NewUintDatum(1)
	num, _, _ = GetUint64FromConstant(ctx, con)
	require.Equal(t, uint64(1), num)

	con.DeferredExpr = &Constant{Value: types.NewIntDatum(1)}
	num, _, _ = GetUint64FromConstant(ctx, con)
	require.Equal(t, uint64(1), num)

	ctx.GetSessionVars().PlanCacheParams.Append(types.NewUintDatum(100))
	con.ParamMarker = &ParamMarker{order: 0}
	num, _, _ = GetUint64FromConstant(ctx, con)
	require.Equal(t, uint64(100), num)
}

func TestSetExprColumnInOperand(t *testing.T) {
	col := &Column{RetType: newIntFieldType()}
	require.True(t, SetExprColumnInOperand(col).(*Column).InOperand)

	ctx := mock.NewContext()
	f, err := funcs[ast.Abs].getFunction(ctx, []Expression{col})
	require.NoError(t, err)
	fun := &ScalarFunction{Function: f}
	SetExprColumnInOperand(fun)
	require.True(t, f.getArgs()[0].(*Column).InOperand)
}

func TestPopRowFirstArg(t *testing.T) {
	ctx := mock.NewContext()
	c1, c2, c3 := &Column{RetType: newIntFieldType()}, &Column{RetType: newIntFieldType()}, &Column{RetType: newIntFieldType()}
	f, err := funcs[ast.RowFunc].getFunction(ctx, []Expression{c1, c2, c3})
	require.NoError(t, err)
	fun := &ScalarFunction{Function: f, FuncName: ast.NewCIStr(ast.RowFunc), RetType: newIntFieldType()}
	fun2, err := PopRowFirstArg(mock.NewContext(), fun)
	require.NoError(t, err)
	require.Len(t, fun2.(*ScalarFunction).GetArgs(), 2)
}

func TestGetStrIntFromConstant(t *testing.T) {
	col := &Column{}
	_, _, err := GetStringFromConstant(mock.NewContext(), col)
	require.Error(t, err)

	con := &Constant{RetType: types.NewFieldType(mysql.TypeNull)}
	_, isNull, err := GetStringFromConstant(mock.NewContext(), con)
	require.NoError(t, err)
	require.True(t, isNull)

	con = &Constant{RetType: newIntFieldType(), Value: types.NewIntDatum(1)}
	ret, _, _ := GetStringFromConstant(mock.NewContext(), con)
	require.Equal(t, "1", ret)

	con = &Constant{RetType: types.NewFieldType(mysql.TypeNull)}
	_, isNull, _ = GetIntFromConstant(mock.NewContext(), con)
	require.True(t, isNull)

	con = &Constant{RetType: newStringFieldType(), Value: types.NewStringDatum("abc")}
	_, isNull, _ = GetIntFromConstant(mock.NewContext(), con)
	require.True(t, isNull)

	con = &Constant{RetType: newStringFieldType(), Value: types.NewStringDatum("123")}
	num, _, _ := GetIntFromConstant(mock.NewContext(), con)
	require.Equal(t, 123, num)
}

func TestSubstituteCorCol2Constant(t *testing.T) {
	ctx := mock.NewContext()
	corCol1 := &CorrelatedColumn{Data: &NewOne().Value}
	corCol1.RetType = types.NewFieldType(mysql.TypeLonglong)
	corCol2 := &CorrelatedColumn{Data: &NewOne().Value}
	corCol2.RetType = types.NewFieldType(mysql.TypeLonglong)
	cast := BuildCastFunction(ctx, corCol1, types.NewFieldType(mysql.TypeLonglong))
	plus := newFunctionWithMockCtx(ast.Plus, cast, corCol2)
	plus2 := newFunctionWithMockCtx(ast.Plus, plus, NewOne())
	ans1 := &Constant{Value: types.NewIntDatum(3), RetType: types.NewFieldType(mysql.TypeLonglong)}
	ret, err := SubstituteCorCol2Constant(ctx, plus2)
	require.NoError(t, err)
	require.True(t, ret.Equal(ctx, ans1))
	col1 := &Column{Index: 1, RetType: types.NewFieldType(mysql.TypeLonglong)}
	ret, err = SubstituteCorCol2Constant(ctx, col1)
	require.NoError(t, err)
	ans2 := col1
	require.True(t, ret.Equal(ctx, ans2))
	plus3 := newFunctionWithMockCtx(ast.Plus, plus2, col1)
	ret, err = SubstituteCorCol2Constant(ctx, plus3)
	require.NoError(t, err)
	ans3 := newFunctionWithMockCtx(ast.Plus, ans1, col1)
	require.False(t, ret.Equal(ctx, ans3))
}

func TestPushDownNot(t *testing.T) {
	ctx := mock.NewContext()
	col := &Column{Index: 1, RetType: types.NewFieldType(mysql.TypeLonglong)}
	// !((a=1||a=1)&&a=1)
	eqFunc := newFunctionWithMockCtx(ast.EQ, col, NewOne())
	orFunc := newFunctionWithMockCtx(ast.LogicOr, eqFunc, eqFunc)
	andFunc := newFunctionWithMockCtx(ast.LogicAnd, orFunc, eqFunc)
	notFunc := newFunctionWithMockCtx(ast.UnaryNot, andFunc)
	// (a!=1&&a!=1)||a=1
	neFunc := newFunctionWithMockCtx(ast.NE, col, NewOne())
	andFunc2 := newFunctionWithMockCtx(ast.LogicAnd, neFunc, neFunc)
	orFunc2 := newFunctionWithMockCtx(ast.LogicOr, andFunc2, neFunc)
	notFuncCopy := notFunc.Clone()
	ret := PushDownNot(ctx, notFunc)
	require.True(t, ret.Equal(ctx, orFunc2))
	require.True(t, notFunc.Equal(ctx, notFuncCopy))

	// issue 15725
	// (not not a) should be optimized to (a is true)
	notFunc = newFunctionWithMockCtx(ast.UnaryNot, col)
	notFunc = newFunctionWithMockCtx(ast.UnaryNot, notFunc)
	ret = PushDownNot(ctx, notFunc)
	require.True(t, ret.Equal(ctx, newFunctionWithMockCtx(ast.IsTruthWithNull, col)))

	// (not not (a=1)) should be optimized to (a=1)
	eqFunc = newFunctionWithMockCtx(ast.EQ, col, NewOne())
	notFunc = newFunctionWithMockCtx(ast.UnaryNot, eqFunc)
	notFunc = newFunctionWithMockCtx(ast.UnaryNot, notFunc)
	ret = PushDownNot(ctx, notFunc)
	require.True(t, ret.Equal(ctx, eqFunc))

	// (not not (a+1)) should be optimized to (a+1 is true)
	plusFunc := newFunctionWithMockCtx(ast.Plus, col, NewOne())
	notFunc = newFunctionWithMockCtx(ast.UnaryNot, plusFunc)
	notFunc = newFunctionWithMockCtx(ast.UnaryNot, notFunc)
	ret = PushDownNot(ctx, notFunc)
	require.True(t, ret.Equal(ctx, newFunctionWithMockCtx(ast.IsTruthWithNull, plusFunc)))
	// (not not not a) should be optimized to (not (a is true))
	notFunc = newFunctionWithMockCtx(ast.UnaryNot, col)
	notFunc = newFunctionWithMockCtx(ast.UnaryNot, notFunc)
	notFunc = newFunctionWithMockCtx(ast.UnaryNot, notFunc)
	ret = PushDownNot(ctx, notFunc)
	require.True(t, ret.Equal(ctx, newFunctionWithMockCtx(ast.UnaryNot, newFunctionWithMockCtx(ast.IsTruthWithNull, col))))
	// (not not not (a > 1)) should be optimized to (a <= 1)
	gtFunc := newFunctionWithMockCtx(ast.GT, col, NewOne())
	notFunc = newFunctionWithMockCtx(ast.UnaryNot, gtFunc)
	notFunc = newFunctionWithMockCtx(ast.UnaryNot, notFunc)
	notFunc = newFunctionWithMockCtx(ast.UnaryNot, notFunc)
	ret = PushDownNot(ctx, notFunc)
	require.True(t, ret.Equal(ctx, newFunctionWithMockCtx(ast.LE, col, NewOne())))
	// (not not not not a) should be optimized to (a is true)
	notFunc = newFunctionWithMockCtx(ast.UnaryNot, col)
	notFunc = newFunctionWithMockCtx(ast.UnaryNot, notFunc)
	notFunc = newFunctionWithMockCtx(ast.UnaryNot, notFunc)
	notFunc = newFunctionWithMockCtx(ast.UnaryNot, notFunc)
	ret = PushDownNot(ctx, notFunc)
	require.True(t, ret.Equal(ctx, newFunctionWithMockCtx(ast.IsTruthWithNull, col)))

	// (not not not not (a <= 1)) should be optimized to (a <= 1)
	leFunc := newFunctionWithMockCtx(ast.LE, col, NewOne())
	notFunc = newFunctionWithMockCtx(ast.UnaryNot, leFunc)
	notFunc = newFunctionWithMockCtx(ast.UnaryNot, notFunc)
	notFunc = newFunctionWithMockCtx(ast.UnaryNot, notFunc)
	notFunc = newFunctionWithMockCtx(ast.UnaryNot, notFunc)
	ret = PushDownNot(ctx, notFunc)
	require.True(t, ret.Equal(ctx, leFunc))
}

func TestFilter(t *testing.T) {
	conditions := []Expression{
		newFunctionWithMockCtx(ast.EQ, newColumn(0), newColumn(1)),
		newFunctionWithMockCtx(ast.EQ, newColumn(1), newColumn(2)),
		newFunctionWithMockCtx(ast.LogicOr, newLonglong(1), newColumn(0)),
	}
	result := make([]Expression, 0, 5)
	result = Filter(result, conditions, isLogicOrFunction)
	require.Len(t, result, 1)
}

func TestFilterOutInPlace(t *testing.T) {
	conditions := []Expression{
		newFunctionWithMockCtx(ast.EQ, newColumn(0), newColumn(1)),
		newFunctionWithMockCtx(ast.EQ, newColumn(1), newColumn(2)),
		newFunctionWithMockCtx(ast.LogicOr, newLonglong(1), newColumn(0)),
	}
	remained, filtered := FilterOutInPlace(conditions, isLogicOrFunction)
	require.Equal(t, 2, len(remained))
	require.Equal(t, "eq", remained[0].(*ScalarFunction).FuncName.L)
	require.Equal(t, "eq", remained[1].(*ScalarFunction).FuncName.L)
	require.Equal(t, 1, len(filtered))
	require.Equal(t, "or", filtered[0].(*ScalarFunction).FuncName.L)
}

func TestHashGroupKey(t *testing.T) {
	ctx := mock.NewContext()
	sc := stmtctx.NewStmtCtxWithTimeZone(time.Local)
	eTypes := []types.EvalType{types.ETInt, types.ETReal, types.ETDecimal, types.ETString, types.ETTimestamp, types.ETDatetime, types.ETDuration}
	tNames := []string{"int", "real", "decimal", "string", "timestamp", "datetime", "duration"}
	for i := range tNames {
		ft := eType2FieldType(eTypes[i])
		if eTypes[i] == types.ETDecimal {
			ft.SetFlen(0)
		}
		colExpr := &Column{Index: 0, RetType: ft}
		input := chunk.New([]*types.FieldType{ft}, 1024, 1024)
		fillColumnWithGener(eTypes[i], input, 0, nil)
		colBuf := chunk.NewColumn(ft, 1024)
		bufs := make([][]byte, 1024)
		for j := range 1024 {
			bufs[j] = bufs[j][:0]
		}
		var err error
		err = EvalExpr(ctx, ctx.GetSessionVars().EnableVectorizedExpression, colExpr, colExpr.GetType(ctx).EvalType(), input, colBuf)
		require.NoError(t, err)
		bufs, err = codec.HashGroupKey(sc.TimeZone(), 1024, colBuf, bufs, ft)
		require.NoError(t, err)

		var buf []byte
		for j := range input.NumRows() {
			d, err := colExpr.Eval(ctx, input.GetRow(j))
			require.NoError(t, err)
			buf, err = codec.EncodeValue(sc.TimeZone(), buf[:0], d)
			require.NoError(t, err)
			require.Equal(t, string(bufs[j]), string(buf))
		}
	}
}

func isLogicOrFunction(e Expression) bool {
	if f, ok := e.(*ScalarFunction); ok {
		return f.FuncName.L == ast.LogicOr
	}
	return false
}

func TestDisableParseJSONFlag4Expr(t *testing.T) {
	var expr Expression
	ctx := createContext(t)
	expr = &Column{RetType: newIntFieldType()}
	ft := expr.GetType(ctx)
	ft.AddFlag(mysql.ParseToJSONFlag)
	DisableParseJSONFlag4Expr(ctx, expr)
	require.True(t, mysql.HasParseToJSONFlag(ft.GetFlag()))

	expr = &CorrelatedColumn{Column: Column{RetType: newIntFieldType()}}
	ft = expr.GetType(ctx)
	ft.AddFlag(mysql.ParseToJSONFlag)
	DisableParseJSONFlag4Expr(ctx, expr)
	require.True(t, mysql.HasParseToJSONFlag(ft.GetFlag()))
	expr = &ScalarFunction{RetType: newIntFieldType()}
	ft = expr.GetType(ctx)
	ft.AddFlag(mysql.ParseToJSONFlag)
	DisableParseJSONFlag4Expr(ctx, expr)
	require.False(t, mysql.HasParseToJSONFlag(ft.GetFlag()))
}

func TestSQLDigestTextRetriever(t *testing.T) {
	t.Run("empty digests do not trigger lookups", func(t *testing.T) {
		for _, global := range []bool{false, true} {
			for _, unresolved := range []bool{false, true} {
				r := NewSQLDigestTextRetriever()
				r.SQLDigestsMap = map[string]string{"": "", "known": "known SQL"}
				if unresolved {
					r.SQLDigestsMap["digest1"] = ""
				}
				calls := 0
				r.mockQuery = func(queryGlobal, history bool, inValues []any) (map[string]string, error) {
					calls++
					require.False(t, queryGlobal)
					require.False(t, history)
					require.Equal(t, []any{"digest1"}, inValues)
					return map[string]string{"digest1": "text1"}, nil
				}
				var err error
				if global {
					err = r.RetrieveGlobal(context.Background(), nil)
				} else {
					err = r.RetrieveLocal(context.Background(), nil)
				}
				require.NoError(t, err)
				require.Empty(t, r.SQLDigestsMap[""])
				require.Equal(t, "known SQL", r.SQLDigestsMap["known"])
				if unresolved {
					require.Equal(t, 1, calls)
					require.Equal(t, "text1", r.SQLDigestsMap["digest1"])
				} else {
					require.Zero(t, calls)
				}
			}
		}
	})

	t.Run("global lookup error precedence", func(t *testing.T) {
		for _, tc := range []struct {
			name            string
			localHistory    map[string]string
			localHistoryErr error
			wantErr         error
		}{
			{"local history resolves all", map[string]string{"digest1": "text1"}, nil, nil},
			{"unresolved returns cluster current error", nil, nil, context.Canceled},
			{"local history error wins", nil, context.DeadlineExceeded, context.DeadlineExceeded},
		} {
			t.Run(tc.name, func(t *testing.T) {
				r := NewSQLDigestTextRetriever()
				r.SQLDigestsMap = map[string]string{"digest1": ""}
				var calls [][2]bool
				r.mockQuery = func(global, history bool, _ []any) (map[string]string, error) {
					calls = append(calls, [2]bool{global, history})
					switch {
					case global && !history:
						return nil, context.Canceled
					case !global && history:
						return tc.localHistory, tc.localHistoryErr
					case global && history:
						t.Fatal("cluster history must not be queried after a cluster-current error")
					}
					return nil, nil
				}
				err := r.RetrieveGlobal(context.Background(), nil)
				if tc.wantErr == nil {
					require.NoError(t, err)
					require.Equal(t, "text1", r.SQLDigestsMap["digest1"])
				} else {
					require.ErrorIs(t, err, tc.wantErr)
				}
				require.Equal(t, [][2]bool{{false, false}, {true, false}, {false, true}}, calls)
			})
		}
	})

	// Create a fake session as the argument to the retriever, though it's actually not used when mock data is set.

	r := NewSQLDigestTextRetriever()
	clearResult := func() {
		r.SQLDigestsMap = map[string]string{
			"digest1": "",
			"digest2": "",
			"digest3": "",
			"digest4": "",
			"digest5": "",
		}
	}
	clearResult()
	localData := map[string]string{
		"digest1": "text1",
		"digest2": "text2",
		"digest6": "text6",
	}
	globalData := map[string]string{
		"digest2": "text2",
		"digest3": "text3",
		"digest4": "text4",
		"digest7": "text7",
	}
	localHistoryData := map[string]string{}
	globalHistoryData := map[string]string{"digest5": "text5"}
	r.mockQuery = func(queryGlobal, history bool, inValues []any) (map[string]string, error) {
		if history {
			if queryGlobal {
				return r.runMockQuery(globalHistoryData, inValues)
			}
			return r.runMockQuery(localHistoryData, inValues)
		}
		if queryGlobal {
			return r.runMockQuery(globalData, inValues)
		}
		return r.runMockQuery(localData, inValues)
	}

	expectedLocalResult := map[string]string{
		"digest1": "text1",
		"digest2": "text2",
		"digest3": "",
		"digest4": "",
		"digest5": "",
	}
	expectedGlobalResult := map[string]string{
		"digest1": "text1",
		"digest2": "text2",
		"digest3": "text3",
		"digest4": "text4",
		"digest5": "text5",
	}

	err := r.RetrieveLocal(context.Background(), nil)
	require.NoError(t, err)
	require.Equal(t, expectedLocalResult, r.SQLDigestsMap)
	clearResult()

	err = r.RetrieveGlobal(context.Background(), nil)
	require.NoError(t, err)
	require.Equal(t, expectedGlobalResult, r.SQLDigestsMap)
	clearResult()

	r.fetchAllLimit = 1
	err = r.RetrieveLocal(context.Background(), nil)
	require.NoError(t, err)
	require.Equal(t, expectedLocalResult, r.SQLDigestsMap)
	clearResult()

	err = r.RetrieveGlobal(context.Background(), nil)
	require.NoError(t, err)
	require.Equal(t, expectedGlobalResult, r.SQLDigestsMap)

	t.Run("current summary hit skips history", func(t *testing.T) {
		r := NewSQLDigestTextRetriever()
		r.SQLDigestsMap = map[string]string{"digest1": ""}
		historyQueries := 0
		r.mockQuery = func(_, history bool, _ []any) (map[string]string, error) {
			if history {
				historyQueries++
				return nil, nil
			}
			return map[string]string{"digest1": "text1"}, nil
		}

		err := r.RetrieveLocal(context.Background(), nil)
		require.NoError(t, err)
		require.Zero(t, historyQueries)
		require.Equal(t, map[string]string{"digest1": "text1"}, r.SQLDigestsMap)
	})

	t.Run("cluster current hit precedes local history", func(t *testing.T) {
		type queryCall struct {
			queryGlobal bool
			history     bool
			digests     []string
		}
		r := NewSQLDigestTextRetriever()
		r.SQLDigestsMap = map[string]string{"digest1": "", "digest2": "", "digest3": ""}
		var calls []queryCall
		r.mockQuery = func(queryGlobal, history bool, inValues []any) (map[string]string, error) {
			digests := make([]string, len(inValues))
			for i, value := range inValues {
				digests[i] = value.(string)
			}
			calls = append(calls, queryCall{queryGlobal: queryGlobal, history: history, digests: digests})
			switch {
			case queryGlobal && !history:
				return map[string]string{"digest3": "text3"}, nil
			case !queryGlobal && !history:
				return map[string]string{"digest1": "text1"}, nil
			case !queryGlobal && history:
				return map[string]string{"digest2": "text2"}, nil
			default:
				return nil, nil
			}
		}

		err := r.RetrieveGlobal(context.Background(), nil)
		require.NoError(t, err)
		require.Equal(t, map[string]string{
			"digest1": "text1",
			"digest2": "text2",
			"digest3": "text3",
		}, r.SQLDigestsMap)
		require.Equal(t, []queryCall{
			{queryGlobal: false, history: false, digests: []string{"digest1", "digest2", "digest3"}},
			{queryGlobal: true, history: false, digests: []string{"digest2", "digest3"}},
			{queryGlobal: false, history: true, digests: []string{"digest2"}},
		}, calls)
	})

	t.Run("unrequested results do not replace requested digests", func(t *testing.T) {
		r := NewSQLDigestTextRetriever()
		r.SQLDigestsMap = map[string]string{"requested": ""}
		r.mockQuery = func(_, _ bool, _ []any) (map[string]string, error) {
			return map[string]string{"unrequested": "some SQL"}, nil
		}

		err := r.RetrieveLocal(context.Background(), nil)
		require.NoError(t, err)
		require.Equal(t, map[string]string{"requested": ""}, r.SQLDigestsMap)
	})

	t.Run("large history lookup scans history once", func(t *testing.T) {
		r := NewSQLDigestTextRetriever()
		r.fetchAllLimit = 2
		r.SQLDigestsMap = map[string]string{
			"digest1": "",
			"digest2": "",
			"digest3": "",
			"digest4": "",
			"digest5": "",
		}
		// Every history query rescans all summary files, so the number of history
		// queries equals the number of history scans. Record len(inValues) per call:
		// more digests than the limit must fetch all rows in one unfiltered query.
		var historyCalls []int
		r.mockQuery = func(_, history bool, inValues []any) (map[string]string, error) {
			if history {
				historyCalls = append(historyCalls, len(inValues))
			}
			return nil, nil
		}

		err := r.RetrieveLocal(context.Background(), nil)
		require.NoError(t, err)
		require.Equal(t, []int{0}, historyCalls)
	})
}

func TestProjectionBenefitsFromPushedDown(t *testing.T) {
	type testDataType struct {
		exprs          []Expression
		inputSchemaLen int
		expectResult   bool
	}
	castFunc, _ := NewFunction(mock.NewContext(), ast.Cast, types.NewFieldType(mysql.TypeString), newFunctionWithMockCtx(ast.JSONExtract, newColJSON(), newColString("str", "binary")))
	testDataArray := []testDataType{
		{[]Expression{newColumn(0), newColumn(1)}, 5, true},
		{[]Expression{newColumn(0), newColumn(1)}, 2, false},
		{[]Expression{
			newColumn(0),
			newFunctionWithMockCtx(ast.JSONExtract, newColJSON(), newColString("str", "binary")),
			newFunctionWithMockCtx(ast.JSONDepth, newColJSON()),
			newFunctionWithMockCtx(ast.JSONLength, newColJSON()),
			newFunctionWithMockCtx(ast.JSONType, newColJSON()),
			newFunctionWithMockCtx(ast.JSONValid, newColJSON()),
			newFunctionWithMockCtx(ast.JSONContains, newColJSON(), newColString("str", "binary")),
			newFunctionWithMockCtx(ast.JSONContainsPath, newColJSON(), newConstString("str", CoercibilityNone, "str", "binary"), newColString("str", "binary"), newColString("str", "binary")),
			newFunctionWithMockCtx(ast.JSONKeys, newColJSON()),
			newFunctionWithMockCtx(ast.JSONSearch, newColJSON(), newConstString("str", CoercibilityNone, "str", "binary"), newColString("str", "binary")),
			newFunctionWithMockCtx(ast.JSONMemberOf, newColString("str", "binary"), newColJSON()),
			newFunctionWithMockCtx(ast.JSONOverlaps, newColJSON(), newColJSON()),
		}, 3, true},
		{[]Expression{
			newFunctionWithMockCtx(ast.JSONUnquote, newColString("str", "binary")),
		}, 3, false},
		{[]Expression{
			newFunctionWithMockCtx(ast.JSONUnquote, castFunc),
		}, 3, true},
	}
	for _, testData := range testDataArray {
		result := ProjectionBenefitsFromPushedDown(testData.exprs, testData.inputSchemaLen)
		require.Equal(t, result, testData.expectResult)
	}
}

func BenchmarkExtractColumns(b *testing.B) {
	conditions := []Expression{
		newFunctionWithMockCtx(ast.EQ, newColumn(0), newColumn(1)),
		newFunctionWithMockCtx(ast.EQ, newColumn(1), newColumn(2)),
		newFunctionWithMockCtx(ast.EQ, newColumn(2), newColumn(3)),
		newFunctionWithMockCtx(ast.EQ, newColumn(3), newLonglong(1)),
		newFunctionWithMockCtx(ast.LogicOr, newLonglong(1), newColumn(0)),
	}
	expr := ComposeCNFCondition(mock.NewContext(), conditions...)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ExtractColumns(expr)
	}
	b.ReportAllocs()
}
func (m *MockExpr) VecEvalVectorFloat32(ctx EvalContext, input *chunk.Chunk, result *chunk.Column) error {
	return nil
}

func BenchmarkExprFromSchema(b *testing.B) {
	conditions := []Expression{
		newFunctionWithMockCtx(ast.EQ, newColumn(0), newColumn(1)),
		newFunctionWithMockCtx(ast.EQ, newColumn(1), newColumn(2)),
		newFunctionWithMockCtx(ast.EQ, newColumn(2), newColumn(3)),
		newFunctionWithMockCtx(ast.EQ, newColumn(3), newLonglong(1)),
		newFunctionWithMockCtx(ast.LogicOr, newLonglong(1), newColumn(0)),
	}
	expr := ComposeCNFCondition(mock.NewContext(), conditions...)
	schema := &Schema{Columns: ExtractColumns(expr)}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ExprFromSchema(expr, schema)
	}
	b.ReportAllocs()
}

// MockExpr is mainly for test.
type MockExpr struct {
	err error
	t   *types.FieldType
	i   any
}

func (m *MockExpr) SafeToShareAcrossSession() bool {
	return false
}

func (m *MockExpr) VecEvalInt(ctx EvalContext, input *chunk.Chunk, result *chunk.Column) error {
	return nil
}
func (m *MockExpr) VecEvalReal(ctx EvalContext, input *chunk.Chunk, result *chunk.Column) error {
	return nil
}
func (m *MockExpr) VecEvalString(ctx EvalContext, input *chunk.Chunk, result *chunk.Column) error {
	return nil
}
func (m *MockExpr) VecEvalDecimal(ctx EvalContext, input *chunk.Chunk, result *chunk.Column) error {
	return nil
}
func (m *MockExpr) VecEvalTime(ctx EvalContext, input *chunk.Chunk, result *chunk.Column) error {
	return nil
}
func (m *MockExpr) VecEvalDuration(ctx EvalContext, input *chunk.Chunk, result *chunk.Column) error {
	return nil
}
func (m *MockExpr) VecEvalJSON(ctx EvalContext, input *chunk.Chunk, result *chunk.Column) error {
	return nil
}

func (m *MockExpr) StringWithCtx(ParamValues, string) string { return "" }

func (m *MockExpr) Eval(ctx EvalContext, row chunk.Row) (types.Datum, error) {
	return types.NewDatum(m.i), m.err
}
func (m *MockExpr) EvalInt(ctx EvalContext, row chunk.Row) (val int64, isNull bool, err error) {
	if x, ok := m.i.(int64); ok {
		return x, false, m.err
	}
	return 0, m.i == nil, m.err
}
func (m *MockExpr) EvalReal(ctx EvalContext, row chunk.Row) (val float64, isNull bool, err error) {
	if x, ok := m.i.(float64); ok {
		return x, false, m.err
	}
	return 0, m.i == nil, m.err
}
func (m *MockExpr) EvalString(ctx EvalContext, row chunk.Row) (val string, isNull bool, err error) {
	if x, ok := m.i.(string); ok {
		return x, false, m.err
	}
	return "", m.i == nil, m.err
}
func (m *MockExpr) EvalDecimal(ctx EvalContext, row chunk.Row) (val *types.MyDecimal, isNull bool, err error) {
	if x, ok := m.i.(*types.MyDecimal); ok {
		return x, false, m.err
	}
	return nil, m.i == nil, m.err
}
func (m *MockExpr) EvalTime(ctx EvalContext, row chunk.Row) (val types.Time, isNull bool, err error) {
	if x, ok := m.i.(types.Time); ok {
		return x, false, m.err
	}
	return types.ZeroTime, m.i == nil, m.err
}
func (m *MockExpr) EvalDuration(ctx EvalContext, row chunk.Row) (val types.Duration, isNull bool, err error) {
	if x, ok := m.i.(types.Duration); ok {
		return x, false, m.err
	}
	return types.Duration{}, m.i == nil, m.err
}
func (m *MockExpr) EvalJSON(ctx EvalContext, row chunk.Row) (val types.BinaryJSON, isNull bool, err error) {
	if x, ok := m.i.(types.BinaryJSON); ok {
		return x, false, m.err
	}
	return types.BinaryJSON{}, m.i == nil, m.err
}
func (m *MockExpr) EvalVectorFloat32(ctx EvalContext, row chunk.Row) (val types.VectorFloat32, isNull bool, err error) {
	if x, ok := m.i.(types.VectorFloat32); ok {
		return x, false, m.err
	}
	return types.ZeroVectorFloat32, m.i == nil, m.err
}
func (m *MockExpr) GetType(_ EvalContext) *types.FieldType { return m.t }

func (m *MockExpr) Clone() Expression {
	cloned := new(MockExpr)
	cloned.i = m.i
	cloned.err = m.err
	if m.t != nil {
		cloned.t = m.t.Clone()
	}
	return cloned
}

func (m *MockExpr) Equal(ctx EvalContext, e Expression) bool          { return false }
func (m *MockExpr) IsCorrelated() bool                                { return false }
func (m *MockExpr) ConstLevel() ConstLevel                            { return ConstNone }
func (m *MockExpr) Decorrelate(schema *Schema) Expression             { return m }
func (m *MockExpr) ResolveIndices(schema *Schema) (Expression, error) { return m, nil }
func (m *MockExpr) resolveIndices(schema *Schema) error               { return nil }
func (m *MockExpr) ResolveIndicesByVirtualExpr(ctx EvalContext, schema *Schema) (Expression, bool) {
	return m, true
}
func (m *MockExpr) resolveIndicesByVirtualExpr(ctx EvalContext, schema *Schema) bool {
	return true
}
func (m *MockExpr) RemapColumn(_ map[int64]*Column) (Expression, error) { return m, nil }
func (m *MockExpr) ExplainInfo(EvalContext) string                      { return "" }
func (m *MockExpr) ExplainNormalizedInfo() string                       { return "" }
func (m *MockExpr) ExplainNormalizedInfo4InList() string                { return "" }
func (m *MockExpr) HashCode() []byte                                    { return nil }
func (m *MockExpr) CanonicalHashCode() []byte                           { return nil }
func (m *MockExpr) Vectorized() bool                                    { return false }
func (m *MockExpr) HasCoercibility() bool                               { return false }
func (m *MockExpr) Coercibility() Coercibility                          { return 0 }
func (m *MockExpr) SetCoercibility(Coercibility)                        {}
func (m *MockExpr) Repertoire() Repertoire                              { return UNICODE }
func (m *MockExpr) SetRepertoire(Repertoire)                            {}
func (m *MockExpr) IsExplicitCharset() bool                             { return false }
func (m *MockExpr) SetExplicitCharset(bool)                             {}

func (m *MockExpr) CharsetAndCollation() (string, string) {
	return "", ""
}
func (m *MockExpr) SetCharsetAndCollation(chs, coll string) {}

func (m *MockExpr) MemoryUsage() (sum int64) {
	return
}
func (m *MockExpr) Traverse(action TraverseAction) Expression {
	return action.Transform(m)
}
func (m *MockExpr) Hash64(_ base.Hasher) {}
func (m *MockExpr) Equals(_ any) bool    { return false }

func TestColumnSubstituteNullableCastPreservesOriginalType(t *testing.T) {
	ctx := mock.NewContext().GetExprCtx()
	tp := types.NewFieldType(mysql.TypeVarString)
	tp.AddFlag(mysql.NotNullFlag)
	col := &Column{UniqueID: 1, RetType: tp}
	castType := types.NewFieldType(mysql.TypeDouble)
	castType.AddFlag(mysql.NotNullFlag)
	original := BuildCastFunction(ctx, col, castType)
	replacement, err := NewFunction(ctx, ast.MaskNull, tp.Clone(), col)
	require.NoError(t, err)
	failed, result := ColumnSubstituteAll(ctx, original, NewSchema(col), []Expression{replacement})
	require.False(t, failed)
	require.False(t, mysql.HasNotNullFlag(result.GetType(ctx.GetEvalCtx()).GetFlag()))
	require.True(t, mysql.HasNotNullFlag(original.GetType(ctx.GetEvalCtx()).GetFlag()))
	require.True(t, mysql.HasNotNullFlag(col.GetType(ctx.GetEvalCtx()).GetFlag()))
	value, err := result.Eval(ctx.GetEvalCtx(), chunk.MutRowFromValues("42").ToRow())
	require.NoError(t, err)
	require.True(t, value.IsNull())
}

func TestLockFunctionsKeepEveryEvaluation(t *testing.T) {
	ctx := mock.NewContext()
	tp := types.NewFieldType(mysql.TypeLonglong)
	name := &Constant{Value: types.NewStringDatum("lock"), RetType: types.NewFieldType(mysql.TypeVarString)}
	build := func(funcName string, args ...Expression) Expression {
		f, err := NewFunctionBase(ctx, funcName, tp, args...)
		require.NoError(t, err)
		return f
	}
	for _, tc := range []struct {
		funcName string
		args     []Expression
	}{
		{ast.GetLock, []Expression{name, NewZero()}},
		{ast.ReleaseLock, []Expression{name}},
		{ast.ReleaseAllLocks, nil},
		{ast.IsFreeLock, []Expression{name}},
		{ast.IsUsedLock, []Expression{name}},
		// The control: SLEEP is evaluated once per call as well.
		{ast.Sleep, []Expression{NewZero()}},
	} {
		first, second := build(tc.funcName, tc.args...), build(tc.funcName, tc.args...)
		require.True(t, IsMutableEffectsExpr(first), tc.funcName)
		// Two calls with the same arguments are two evaluations: the second
		// GET_LOCK takes the lock again, the second RELEASE_LOCK finds it gone.
		require.Len(t, RemoveDupExprs([]Expression{first, second}), 2, tc.funcName)
		_, ok := first.(*ScalarFunction)
		require.True(t, ok, "%s must not be folded", tc.funcName)
	}
	plus := func() Expression { return build(ast.Plus, NewOne(), &Column{UniqueID: 1, RetType: tp}) }
	require.Len(t, RemoveDupExprs([]Expression{plus(), plus()}), 1)
}

func TestExecBinaryParamWithCache(t *testing.T) {
	ctx := mock.NewContext()
	defer ctx.Close()
	sessVars := ctx.GetSessionVars()

	var u16 [2]byte
	binary.LittleEndian.PutUint16(u16[:], 1234)
	var u32 [4]byte
	binary.LittleEndian.PutUint32(u32[:], 0x12345678)
	var f32 [4]byte
	binary.LittleEndian.PutUint32(f32[:], math.Float32bits(1.25))
	var f64 [8]byte
	binary.LittleEndian.PutUint64(f64[:], math.Float64bits(2.75))
	var i64 [8]byte
	binary.LittleEndian.PutUint64(i64[:], uint64(^uint64(41)))
	var u64 [8]byte
	binary.LittleEndian.PutUint64(u64[:], ^uint64(5))
	var dt4 [4]byte
	binary.LittleEndian.PutUint16(dt4[:2], 2026)
	dt4[2] = 12
	dt4[3] = 15
	var dur8 [8]byte
	binary.LittleEndian.PutUint32(dur8[1:5], 2)
	dur8[5] = 3
	dur8[6] = 4
	dur8[7] = 5

	assertParity := func(bp []param.BinaryParam) {
		want, wantErr := ExecBinaryParam(sessVars.StmtCtx.TypeCtx(), bp)
		require.NoError(t, wantErr)
		got, usedCache, gotErr := ExecBinaryParamWithCache(sessVars, bp)
		require.NoError(t, gotErr)
		require.True(t, usedCache)
		require.Len(t, got, len(want))
		for i := range want {
			gc := got[i].(*Constant)
			wc := want[i].(*Constant)
			require.Equal(t, wc.RetType, gc.RetType)
			require.Equal(t, wc.Value.Kind(), gc.Value.Kind())
			cmp, err := gc.Value.Compare(sessVars.StmtCtx.TypeCtx(), &wc.Value, collate.GetBinaryCollator())
			require.NoError(t, err)
			require.Zero(t, cmp)
		}
		ResetBinaryParamCache(sessVars, len(got))
	}

	// Pass 1: unsigned scalars, decimals, date/duration, blob, varchar.
	pass1 := []param.BinaryParam{
		{Tp: mysql.TypeLonglong, IsUnsigned: true, Val: u64[:]},
		{Tp: mysql.TypeDouble, Val: f64[:]},
		{Tp: mysql.TypeVarchar, Val: []byte("tpcc-customer")},
		{Tp: mysql.TypeNewDecimal, Val: []byte("98.76")},
		{Tp: mysql.TypeDate, Val: dt4[:]},
		{Tp: mysql.TypeDuration, Val: dur8[:]},
		{Tp: mysql.TypeBlob, Val: []byte{0xde, 0xad, 0xbe, 0xef}},
		{Tp: mysql.TypeFloat, Val: f32[:]},
	}
	assertParity(pass1)

	// Pass 2: signed / null / zero-length reuses the same cached slots to ensure no stale FieldType flags or collations leak.
	pass2 := []param.BinaryParam{
		{Tp: mysql.TypeLonglong, IsUnsigned: false, Val: i64[:]},
		{Tp: mysql.TypeNull, IsNull: true},
		{Tp: mysql.TypeTiny, IsUnsigned: false, Val: []byte{0xfe}},
		{Tp: mysql.TypeShort, IsUnsigned: true, Val: u16[:]},
		{Tp: mysql.TypeLong, IsUnsigned: false, Val: u32[:]},
		{Tp: mysql.TypeNewDecimal, Val: []byte("0.00")},
		{Tp: mysql.TypeVarchar, IsNull: true},
		{Tp: mysql.TypeBlob, IsNull: true},
	}
	assertParity(pass2)

	// Verify ResetBinaryParamCache cleared all slot references.
	buf := sessVars.BinaryParamCache.(*binaryParamBuf)
	for i := range buf.params {
		require.Nil(t, buf.params[i])
		require.True(t, buf.consts[i].Value.IsNull())
		require.Nil(t, buf.consts[i].RetType)
		require.Equal(t, byte(0), buf.fts[i].GetType())
	}
	require.Equal(t, 0, buf.dirtyLen)

	// Verify fallback above MaxCachedBinaryParams does not use or bloat session cache.
	capBefore := cap(buf.consts)
	oversize := make([]param.BinaryParam, MaxCachedBinaryParams+5)
	for i := range oversize {
		oversize[i] = param.BinaryParam{Tp: mysql.TypeLong, Val: u32[:]}
	}
	gotOver, usedOver, err := ExecBinaryParamWithCache(sessVars, oversize)
	require.NoError(t, err)
	require.False(t, usedOver)
	require.Len(t, gotOver, MaxCachedBinaryParams+5)
	require.Equal(t, capBefore, cap(buf.consts))

	// Zero-allocation verification for both n <= 8 (4) and n > 8 (20).
	smallParams := []param.BinaryParam{
		{Tp: mysql.TypeLonglong, Val: i64[:]},
		{Tp: mysql.TypeLonglong, IsUnsigned: true, Val: u64[:]},
		{Tp: mysql.TypeDouble, Val: f64[:]},
		{Tp: mysql.TypeNull, IsNull: true},
	}
	mediumParams := make([]param.BinaryParam, 20)
	for i := range mediumParams {
		mediumParams[i] = smallParams[i%len(smallParams)]
	}
	// Warm buffer capacity to 20 outside AllocsPerRun.
	warmArgs, used, err := ExecBinaryParamWithCache(sessVars, mediumParams)
	require.NoError(t, err)
	require.True(t, used)
	ResetBinaryParamCache(sessVars, len(warmArgs))

	for _, batch := range [][]param.BinaryParam{smallParams, mediumParams} {
		require.Equal(t, float64(0), testing.AllocsPerRun(50, func() {
			args, ok, err := ExecBinaryParamWithCache(sessVars, batch)
			if err != nil || !ok || len(args) != len(batch) {
				t.Fatal("unexpected ExecBinaryParamWithCache failure")
			}
			ResetBinaryParamCache(sessVars, len(args))
		}))
	}

	exprSize := unsafe.Sizeof(Expression(nil))
	constSize := unsafe.Sizeof(Constant{})
	ftSize := unsafe.Sizeof(types.FieldType{})
	slotSize := exprSize + constSize + ftSize
	t.Logf("BinaryParamCache sizes: Expression=%dB Constant=%dB FieldType=%dB slot=%dB maxWorstCase(%d)=%dB",
		exprSize, constSize, ftSize, slotSize, MaxCachedBinaryParams, int(slotSize)*MaxCachedBinaryParams)
}
