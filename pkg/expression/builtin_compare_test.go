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

package expression

import (
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
)

func TestCompareFunctionWithRefine(t *testing.T) {
	ctx := createContext(t)

	tblInfo := newTestTableBuilder("").add("a", mysql.TypeLong, mysql.NotNullFlag).build()
	tests := []struct {
		exprStr string
		result  string
	}{
		{"a < '1.0'", "lt(a, 1)"},
		{"a <= '1.0'", "le(a, 1)"},
		{"a > '1'", "gt(a, 1)"},
		{"a >= '1'", "ge(a, 1)"},
		{"a = '1'", "eq(a, 1)"},
		{"a <=> '1'", "nulleq(a, 1)"},
		{"a != '1'", "ne(a, 1)"},
		{"a < '1.1'", "lt(a, 2)"},
		{"a <= '1.1'", "le(a, 1)"},
		{"a > 1.1", "gt(a, 1)"},
		{"a >= '1.1'", "ge(a, 2)"},
		{"a = '1.1'", "0"},
		{"a <=> '1.1'", "0"},
		{"a != '1.1'", "ne(cast(a, double BINARY), 1.1)"},
		{"'1' < a", "lt(1, a)"},
		{"'1' <= a", "le(1, a)"},
		{"'1' > a", "gt(1, a)"},
		{"'1' >= a", "ge(1, a)"},
		{"'1' = a", "eq(1, a)"},
		{"'1' <=> a", "nulleq(1, a)"},
		{"'1' != a", "ne(1, a)"},
		{"'1.1' < a", "lt(1, a)"},
		{"'1.1' <= a", "le(2, a)"},
		{"'1.1' > a", "gt(2, a)"},
		{"'1.1' >= a", "ge(1, a)"},
		{"'1.1' = a", "0"},
		{"'1.1' <=> a", "0"},
		{"'1.1' != a", "ne(1.1, cast(a, double BINARY))"},
		{"'123456789123456711111189' = a", "0"},
		{"123456789123456789.12345 = a", "0"},
		{"123456789123456789123456789.12345 > a", "1"},
		{"-123456789123456789123456789.12345 > a", "0"},
		{"123456789123456789123456789.12345 < a", "0"},
		{"-123456789123456789123456789.12345 < a", "1"},
		{"'aaaa'=a", "eq(0, a)"},
	}
	for _, test := range tests {
		f, err := ParseSimpleExpr(ctx, test.exprStr, WithTableInfo("", tblInfo))
		require.NoError(t, err)
		require.Equal(t, test.result, f.StringWithCtx(ctx, errors.RedactLogDisable))
	}
}

func TestCompare(t *testing.T) {
	ctx := createContext(t)

	intVal, uintVal, realVal, stringVal, decimalVal := 1, uint64(1), 1.1, "123", types.NewDecFromFloatForTest(123.123)
	timeVal := types.NewTime(types.FromGoTime(time.Now()), mysql.TypeDatetime, 6)
	durationVal := types.Duration{Duration: 12*time.Hour + 1*time.Minute + 1*time.Second}
	jsonVal := types.CreateBinaryJSON("123")
	// test cases for generating function signatures.
	tests := []struct {
		arg0     any
		arg1     any
		funcName string
		tp       byte
		expected int64
	}{
		{intVal, intVal, ast.LT, mysql.TypeLonglong, 0},
		{stringVal, stringVal, ast.LT, mysql.TypeVarString, 0},
		{intVal, decimalVal, ast.LT, mysql.TypeNewDecimal, 1},
		{realVal, decimalVal, ast.LT, mysql.TypeDouble, 1},
		{durationVal, durationVal, ast.LT, mysql.TypeDuration, 0},
		{realVal, realVal, ast.LT, mysql.TypeDouble, 0},
		{intVal, intVal, ast.NullEQ, mysql.TypeLonglong, 1},
		{decimalVal, decimalVal, ast.LE, mysql.TypeNewDecimal, 1},
		{decimalVal, decimalVal, ast.GT, mysql.TypeNewDecimal, 0},
		{decimalVal, decimalVal, ast.GE, mysql.TypeNewDecimal, 1},
		{decimalVal, decimalVal, ast.NE, mysql.TypeNewDecimal, 0},
		{decimalVal, decimalVal, ast.EQ, mysql.TypeNewDecimal, 1},
		{decimalVal, decimalVal, ast.NullEQ, mysql.TypeNewDecimal, 1},
		{durationVal, durationVal, ast.LE, mysql.TypeDuration, 1},
		{durationVal, durationVal, ast.GT, mysql.TypeDuration, 0},
		{durationVal, durationVal, ast.GE, mysql.TypeDuration, 1},
		{durationVal, durationVal, ast.EQ, mysql.TypeDuration, 1},
		{durationVal, durationVal, ast.NE, mysql.TypeDuration, 0},
		{durationVal, durationVal, ast.NullEQ, mysql.TypeDuration, 1},
		{nil, nil, ast.NullEQ, mysql.TypeNull, 1},
		{nil, intVal, ast.NullEQ, mysql.TypeDouble, 0},
		{uintVal, intVal, ast.NullEQ, mysql.TypeLonglong, 1},
		{uintVal, intVal, ast.EQ, mysql.TypeLonglong, 1},
		{intVal, uintVal, ast.NullEQ, mysql.TypeLonglong, 1},
		{intVal, uintVal, ast.EQ, mysql.TypeLonglong, 1},
		{timeVal, timeVal, ast.LT, mysql.TypeDatetime, 0},
		{timeVal, timeVal, ast.LE, mysql.TypeDatetime, 1},
		{timeVal, timeVal, ast.GT, mysql.TypeDatetime, 0},
		{timeVal, timeVal, ast.GE, mysql.TypeDatetime, 1},
		{timeVal, timeVal, ast.EQ, mysql.TypeDatetime, 1},
		{timeVal, timeVal, ast.NE, mysql.TypeDatetime, 0},
		{timeVal, timeVal, ast.NullEQ, mysql.TypeDatetime, 1},
		{jsonVal, jsonVal, ast.LT, mysql.TypeJSON, 0},
		{jsonVal, jsonVal, ast.LE, mysql.TypeJSON, 1},
		{jsonVal, jsonVal, ast.GT, mysql.TypeJSON, 0},
		{jsonVal, jsonVal, ast.GE, mysql.TypeJSON, 1},
		{jsonVal, jsonVal, ast.NE, mysql.TypeJSON, 0},
		{jsonVal, jsonVal, ast.EQ, mysql.TypeJSON, 1},
		{jsonVal, jsonVal, ast.NullEQ, mysql.TypeJSON, 1},
	}

	for _, test := range tests {
		bf, err := funcs[test.funcName].getFunction(ctx, primitiveValsToConstants(ctx, []any{test.arg0, test.arg1}))
		require.NoError(t, err)
		args := bf.getArgs()
		require.Equal(t, test.tp, args[0].GetType(ctx).GetType())
		require.Equal(t, test.tp, args[1].GetType(ctx).GetType())
		res, err := evalBuiltinFunc(bf, ctx, chunk.Row{})
		require.NoError(t, err)
		require.False(t, res.IsNull())
		require.Equal(t, types.KindInt64, res.Kind())
		require.Equal(t, test.expected, res.GetInt64())
	}

	// test <non-const decimal expression> <cmp> <const string expression>
	decimalCol, stringCon := &Column{RetType: types.NewFieldType(mysql.TypeNewDecimal)}, &Constant{RetType: types.NewFieldType(mysql.TypeVarchar)}
	bf, err := funcs[ast.LT].getFunction(ctx, []Expression{decimalCol, stringCon})
	require.NoError(t, err)
	args := bf.getArgs()
	require.Equal(t, mysql.TypeNewDecimal, args[0].GetType(ctx).GetType())
	require.Equal(t, mysql.TypeNewDecimal, args[1].GetType(ctx).GetType())

	// test <time column> <cmp> <non-time const>
	timeCol := &Column{RetType: types.NewFieldType(mysql.TypeDatetime)}
	bf, err = funcs[ast.LT].getFunction(ctx, []Expression{timeCol, stringCon})
	require.NoError(t, err)
	args = bf.getArgs()
	require.Equal(t, mysql.TypeDatetime, args[0].GetType(ctx).GetType())
	require.Equal(t, mysql.TypeDatetime, args[1].GetType(ctx).GetType())

	// test <json column> <cmp> <const int expression>
	jsonCol, intCon := &Column{RetType: types.NewFieldType(mysql.TypeJSON)}, &Constant{RetType: types.NewFieldType(mysql.TypeLong)}
	bf, err = funcs[ast.LT].getFunction(ctx, []Expression{jsonCol, intCon})
	require.NoError(t, err)
	args = bf.getArgs()
	require.Equal(t, mysql.TypeJSON, args[0].GetType(ctx).GetType())
	require.Equal(t, mysql.TypeJSON, args[1].GetType(ctx).GetType())

	// Some callers override a comparison function's derived collation after construction.
	bf, err = funcs[ast.EQ].getFunction(ctx, primitiveValsToConstants(ctx, []any{"a", "A"}))
	require.NoError(t, err)
	bf.SetCharsetAndCollation("utf8mb4", "utf8mb4_unicode_ci")
	result, err := evalBuiltinFunc(bf, ctx, chunk.Row{})
	require.NoError(t, err)
	require.Equal(t, int64(1), result.GetInt64())
}

func TestCoalesce(t *testing.T) {
	ctx := createContext(t)

	cases := []struct {
		args     []any
		expected any
		isNil    bool
		getErr   bool
	}{
		{[]any{nil}, nil, true, false},
		{[]any{nil, nil}, nil, true, false},
		{[]any{nil, nil, nil}, nil, true, false},
		{[]any{nil, 1}, int64(1), false, false},
		{[]any{nil, 1.1}, 1.1, false, false},
		{[]any{1, 1.1}, float64(1), false, false},
		{[]any{nil, types.NewDecFromFloatForTest(123.456)}, types.NewDecFromFloatForTest(123.456), false, false},
		{[]any{1, types.NewDecFromFloatForTest(123.456)}, types.NewDecFromInt(1), false, false},
		{[]any{nil, duration}, duration, false, false},
		{[]any{nil, durationWithFsp}, durationWithFsp, false, false},
		{[]any{durationWithFsp, duration}, durationWithFsp, false, false},
		{[]any{duration, durationWithFsp}, durationWithFspAndZeroMicrosecond, false, false},
		{[]any{nil, tm, nil}, tm, false, false},
		{[]any{nil, tmWithFsp, nil}, tmWithFsp, false, false},
		{[]any{tmWithFsp, tm, nil}, tmWithFsp, false, false},
		{[]any{tm, tmWithFsp, nil}, tmWithFspAndZeroMicrosecond, false, false},
		{[]any{nil, dt, nil}, dt, false, false},
		{[]any{tm, dt}, tm, false, false},
	}

	for _, test := range cases {
		f, err := newFunctionForTest(ctx, ast.Coalesce, primitiveValsToConstants(ctx, test.args)...)
		require.NoError(t, err)

		d, err := f.Eval(ctx, chunk.Row{})

		if test.getErr {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
			if test.isNil {
				require.Equal(t, types.KindNull, d.Kind())
			} else {
				if f.GetType(ctx).EvalType() == types.ETDuration {
					require.Equal(t, test.expected.(types.Duration).String(), d.GetValue().(types.Duration).String())
				} else {
					require.Equal(t, test.expected, d.GetValue())
				}
			}
		}
	}

	_, err := funcs[ast.Length].getFunction(ctx, []Expression{NewZero()})
	require.NoError(t, err)
}

func TestIntervalFunc(t *testing.T) {
	ctx := createContext(t)

	sc := ctx.GetSessionVars().StmtCtx
	oldTypeFlags := sc.TypeFlags()
	defer func() {
		sc.SetTypeFlags(oldTypeFlags)
	}()
	sc.SetTypeFlags(oldTypeFlags.WithIgnoreTruncateErr(true))

	for _, test := range []struct {
		args   []types.Datum
		ret    int64
		getErr bool
	}{
		{types.MakeDatums(nil, 1, 2), -1, false},
		{types.MakeDatums(1, 2, 3), 0, false},
		{types.MakeDatums(2, 1, 3), 1, false},
		{types.MakeDatums(3, 1, 2), 2, false},
		{types.MakeDatums(0, "b", "1", "2"), 1, false},
		{types.MakeDatums("a", "b", "1", "2"), 1, false},
		{types.MakeDatums(23, 1, 23, 23, 23, 30, 44, 200), 4, false},
		{types.MakeDatums(23, 1.7, 15.3, 23.1, 30, 44, 200), 2, false},
		{types.MakeDatums(9007199254740992, 9007199254740993), 0, false},
		{types.MakeDatums(uint64(9223372036854775808), uint64(9223372036854775809)), 0, false},
		{types.MakeDatums(9223372036854775807, uint64(9223372036854775808)), 0, false},
		{types.MakeDatums(-9223372036854775807, uint64(9223372036854775808)), 0, false},
		{types.MakeDatums(uint64(9223372036854775806), 9223372036854775807), 0, false},
		{types.MakeDatums(uint64(9223372036854775806), -9223372036854775807), 1, false},
		{types.MakeDatums("9007199254740991", "9007199254740992"), 0, false},
		{types.MakeDatums(1, uint32(1), uint32(1)), 0, true},
		{types.MakeDatums(-1, 2333, nil), 0, false},
		{types.MakeDatums(1, nil, nil, nil), 3, false},
		{types.MakeDatums(1, nil, nil, nil, 2), 3, false},
		{types.MakeDatums(uint64(9223372036854775808), nil, nil, nil, 4), 4, false},

		// tests for appropriate precision loss
		{types.MakeDatums(9007199254740992, "9007199254740993"), 1, false},
		{types.MakeDatums("9007199254740992", 9007199254740993), 1, false},
		{types.MakeDatums("9007199254740992", "9007199254740993"), 1, false},
	} {
		fc := funcs[ast.Interval]
		f, err := fc.getFunction(ctx, datumsToConstants(test.args))
		require.NoError(t, err)
		if test.getErr {
			v, err := evalBuiltinFunc(f, ctx, chunk.Row{})
			require.Error(t, err)
			require.Equal(t, test.ret, v.GetInt64())
			continue
		}
		v, err := evalBuiltinFunc(f, ctx, chunk.Row{})
		require.NoError(t, err)
		require.Equal(t, test.ret, v.GetInt64())
	}
}

func TestIntervalFuncCloneKeepsHasNullable(t *testing.T) {
	ctx := createContext(t)
	intTp := types.NewFieldType(mysql.TypeLonglong)
	notNullIntTp := types.NewFieldType(mysql.TypeLonglong)
	notNullIntTp.AddFlag(mysql.NotNullFlag)
	notNullRealTp := types.NewFieldType(mysql.TypeDouble)
	notNullRealTp.AddFlag(mysql.NotNullFlag)
	// The list is not sorted, so the linear search and the binary search give different results.
	row := chunk.MutRowFromDatums(types.MakeDatums(10, nil, 1)).ToRow()
	cols := []Expression{
		&Column{Index: 0, RetType: notNullIntTp},
		&Column{Index: 1, RetType: intTp},
		&Column{Index: 2, RetType: notNullIntTp},
	}
	for _, n := range []*Constant{
		{Value: types.NewIntDatum(5), RetType: notNullIntTp},
		{Value: types.NewFloat64Datum(5.5), RetType: notNullRealTp},
	} {
		f, err := funcs[ast.Interval].getFunction(ctx, append([]Expression{n}, cols...))
		require.NoError(t, err)
		for _, sig := range []builtinFunc{f, f.Clone()} {
			v, err := evalBuiltinFunc(sig, ctx, row)
			require.NoError(t, err)
			require.Equal(t, int64(0), v.GetInt64(), "%T", sig)
		}
	}
}

// greatest/least function is compatible with MySQL 8.0
func TestGreatestLeastFunc(t *testing.T) {
	ctx := createContext(t)
	sc := ctx.GetSessionVars().StmtCtx
	oldTypeFlags := sc.TypeFlags()
	defer func() {
		sc.SetTypeFlags(oldTypeFlags)
	}()
	sc.SetTypeFlags(oldTypeFlags.WithIgnoreTruncateErr(true))

	decG := &types.MyDecimal{}
	decL := &types.MyDecimal{}

	for _, test := range []struct {
		args             []any
		expectedGreatest any
		expectedLeast    any
		isNil            bool
		getErr           bool
	}{
		{
			[]any{int64(-9223372036854775808), uint64(9223372036854775809)},
			decG.FromUint(9223372036854775809), decL.FromInt(-9223372036854775808), false, false,
		},
		{
			[]any{uint64(9223372036854775808), uint64(9223372036854775809)},
			uint64(9223372036854775809), uint64(9223372036854775808), false, false,
		},
		{
			[]any{1, 2, 3, 4},
			int64(4), int64(1), false, false,
		},
		{
			[]any{"a", "b", "c"},
			"c", "a", false, false,
		},
		{
			[]any{"123a", "b", "c", 12},
			"c", "12", false, false,
		},
		{
			[]any{tm, "123"},
			curTimeString, "123", false, false,
		},
		{
			[]any{tm, 123},
			curTimeString, "123", false, false,
		},
		{
			[]any{tm, "invalid_time_1", "invalid_time_2", tmWithFsp},
			"invalid_time_2", curTimeString, false, false,
		},
		{
			[]any{tm, "invalid_time_2", "invalid_time_1", tmWithFsp},
			"invalid_time_2", curTimeString, false, false,
		},
		{
			[]any{tm, "invalid_time", nil, tmWithFsp},
			nil, nil, true, false,
		},
		{
			[]any{duration, "123"},
			"12:59:59", "123", false, false,
		},
		{
			[]any{duration, duration},
			duration, duration, false, false,
		},
		{
			[]any{"123", nil, "123"},
			nil, nil, true, false,
		},
		{
			[]any{errors.New("must error"), 123},
			nil, nil, false, true,
		},
		{
			[]any{794755072.0, 4556, "2000-01-09"},
			"794755072", "2000-01-09", false, false,
		},
		{
			[]any{905969664.0, 4556, "1990-06-16 17:22:56.005534"},
			"905969664", "1990-06-16 17:22:56.005534", false, false,
		},
		{
			[]any{105969664.0, 120000, types.Duration{Duration: 20*time.Hour + 0*time.Minute + 0*time.Second}},
			"20:00:00", "105969664", false, false,
		},
	} {
		f0, err := newFunctionForTest(ctx, ast.Greatest, primitiveValsToConstants(ctx, test.args)...)
		require.NoError(t, err)
		d, err := f0.Eval(ctx, chunk.Row{})
		if test.getErr {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
			if test.isNil {
				require.Equal(t, types.KindNull, d.Kind())
			} else {
				require.Equal(t, test.expectedGreatest, d.GetValue())
			}
		}

		f1, err := newFunctionForTest(ctx, ast.Least, primitiveValsToConstants(ctx, test.args)...)
		require.NoError(t, err)
		d, err = f1.Eval(ctx, chunk.Row{})
		if test.getErr {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
			if test.isNil {
				require.Equal(t, types.KindNull, d.Kind())
			} else {
				require.Equal(t, test.expectedLeast, d.GetValue())
			}
		}
	}
	_, err := funcs[ast.Greatest].getFunction(ctx, []Expression{NewZero(), NewOne()})
	require.NoError(t, err)
	_, err = funcs[ast.Least].getFunction(ctx, []Expression{NewZero(), NewOne()})
	require.NoError(t, err)
}

func TestGreatestLeastFreezesWarningArgs(t *testing.T) {
	for _, funcName := range []string{ast.Greatest, ast.Least} {
		for _, tp := range []byte{mysql.TypeDate, mysql.TypeDatetime} {
			for _, vectorized := range []bool{false, true} {
				t.Run(funcName+"/"+types.TypeToStr(tp, "")+"/"+map[bool]string{false: "scalar", true: "vectorized"}[vectorized], func(t *testing.T) {
					ctx := createContext(t)
					strType := types.NewFieldType(mysql.TypeVarString)
					date := types.NewTime(types.FromDate(2026, 1, 1, 12, 0, 0, 123456), tp, types.MaxFsp)
					if tp == mysql.TypeDate {
						date = types.NewTime(types.FromDate(2026, 1, 1, 0, 0, 0, 0), tp, types.MinFsp)
					}
					args := []Expression{&Column{Index: 0, RetType: strType}}
					args = append(args, primitiveValsToConstants(ctx, []any{date})...)
					f, err := funcs[funcName].getFunction(ctx, args)
					require.NoError(t, err)
					input := chunk.NewChunkWithCapacity([]*types.FieldType{strType}, 1)
					result := chunk.NewColumn(f.getRetTp(), 1)
					eval := func(value string) {
						input.Reset()
						input.AppendString(0, value)
						expected := date.String()
						if funcName == ast.Greatest {
							expected = value
						}
						if vectorized {
							require.True(t, f.isChildrenVectorized())
							require.NoError(t, f.vecEvalString(ctx, input, result))
							require.False(t, result.IsNull(0))
							require.Equal(t, expected, result.GetString(0))
						} else {
							got, err := evalBuiltinFunc(f, ctx, input.GetRow(0))
							require.NoError(t, err)
							require.False(t, got.IsNull())
							require.Equal(t, expected, got.GetString())
						}
					}
					sc := ctx.GetSessionVars().StmtCtx
					eval("invalid-one")
					warnings := sc.GetWarnings()
					require.Len(t, warnings, 1)
					before := warnings[0].Err.Error()
					require.Contains(t, before, "invalid-one")
					eval("invalid-two")
					require.Len(t, sc.GetWarnings(), 2)
					require.Equal(t, before, warnings[0].Err.Error())
					require.Contains(t, sc.GetWarnings()[1].Err.Error(), "invalid-two")
				})
			}
		}
	}
}

func TestRefineArgsWithCastEnum(t *testing.T) {
	ctx := createContext(t)
	zeroUintConst := primitiveValsToConstants(ctx, []any{uint64(0)})[0]
	enumType := types.NewFieldTypeBuilder().SetType(mysql.TypeEnum).SetElems([]string{"1", "2", "3"}).AddFlag(mysql.EnumSetAsIntFlag).Build()
	enumCol := &Column{RetType: &enumType}

	f := funcs[ast.EQ].(*compareFunctionClass)
	require.NotNil(t, f)

	args := f.refineArgsByUnsignedFlag(ctx, []Expression{zeroUintConst, enumCol})
	require.Equal(t, zeroUintConst, args[0])
	require.Equal(t, enumCol, args[1])
}

func TestIssue46475(t *testing.T) {
	ctx := createContext(t)
	args := []any{nil, dt, nil}

	f, err := newFunctionForTest(ctx, ast.Coalesce, primitiveValsToConstants(ctx, args)...)
	require.NoError(t, err)
	require.Equal(t, f.GetType(ctx).GetType(), mysql.TypeDate)
}

type skipNotNullFoldingBuildContext struct{ BuildContext }

func (skipNotNullFoldingBuildContext) SkipNotNullFolding() bool { return true }

func TestRefineArgsWithNullableColumn(t *testing.T) {
	ctx := createContext(t)
	uint64Const := primitiveValsToConstants(ctx, []any{uint64(9223372036854775808)})[0]
	int64Column := &Column{RetType: types.NewFieldType(mysql.TypeLonglong)}

	f := funcs[ast.EQ].(*compareFunctionClass)
	require.NotNil(t, f)

	args := f.refineArgsByUnsignedFlag(ctx, []Expression{uint64Const, int64Column})
	require.Equal(t, uint64Const, args[0])
	require.Equal(t, int64Column, args[1])

	// Result masking may replace a signed column with an unsigned value. Keep
	// its dependency until substitution, even when the original column is nullable.
	for _, notNull := range []bool{false, true} {
		int64Column.RetType = types.NewFieldType(mysql.TypeLonglong)
		if notNull {
			int64Column.RetType.AddFlag(mysql.NotNullFlag)
		}
		for _, skipFolding := range []bool{false, true} {
			var buildCtx BuildContext = ctx
			if skipFolding {
				buildCtx = skipNotNullFoldingBuildContext{ctx}
			}
			for _, args := range [][]Expression{{int64Column, uint64Const}, {uint64Const, int64Column}} {
				expr, err := NewFunction(buildCtx, ast.NullEQ, types.NewFieldType(mysql.TypeLonglong), args...)
				require.NoError(t, err)
				if skipFolding {
					require.Equal(t, []*Column{int64Column}, ExtractColumns(expr))
				} else {
					require.IsType(t, &Constant{}, expr)
					value, isNull, err := expr.EvalInt(ctx, chunk.Row{})
					require.NoError(t, err)
					require.False(t, isNull)
					require.Zero(t, value)
				}
			}
		}
	}

	// An invalid TIME constant must keep the column dependency for masking,
	// without making a NULL column match the failed cast's NULL result.
	durationColumn := &Column{RetType: types.NewFieldType(mysql.TypeDuration)}
	invalidDuration := primitiveValsToConstants(ctx, []any{"not-a-time"})[0]
	for _, args := range [][]Expression{{durationColumn, invalidDuration}, {invalidDuration, durationColumn}} {
		expr, err := NewFunction(skipNotNullFoldingBuildContext{ctx}, ast.NullEQ, types.NewFieldType(mysql.TypeLonglong), args...)
		require.NoError(t, err)
		require.Equal(t, []*Column{durationColumn}, ExtractColumns(expr))
		value, isNull, err := expr.EvalInt(ctx, chunk.MutRowFromValues(nil).ToRow())
		require.NoError(t, err)
		require.False(t, isNull)
		require.Zero(t, value)
	}
}

func TestIntervalClonePreservesNullable(t *testing.T) {
	ctx := createContext(t)

	intConstant := func(value any) Expression {
		retType := types.NewFieldType(mysql.TypeLonglong)
		if value != nil {
			retType.AddFlag(mysql.NotNullFlag)
		}
		return &Constant{Value: types.NewDatum(value), RetType: retType}
	}
	args := []Expression{
		intConstant(1),
		intConstant(nil),
		intConstant(nil),
		intConstant(nil),
		intConstant(2),
	}
	f, err := funcs[ast.Interval].getFunction(ctx, args)
	require.NoError(t, err)
	intSig, ok := f.(*builtinIntervalIntSig)
	require.True(t, ok)
	require.True(t, intSig.hasNullable)

	eval := func(f builtinFunc) int64 {
		v, err := evalBuiltinFunc(f, ctx, chunk.Row{})
		require.NoError(t, err)
		return v.GetInt64()
	}
	require.Equal(t, int64(3), eval(f))

	cloned, ok := f.Clone().(*builtinIntervalIntSig)
	require.True(t, ok)
	require.True(t, cloned.hasNullable)
	require.Equal(t, int64(3), eval(cloned))

	clonedWithArgs, ok := f.CloneWithArgs(f.getArgs()).(*builtinIntervalIntSig)
	require.True(t, ok)
	require.True(t, clonedWithArgs.hasNullable)
	require.Equal(t, int64(3), eval(clonedWithArgs))
}
