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
	"fmt"
	"testing"

	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/testkit/testutil"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/stretchr/testify/require"
)

func TestLike(t *testing.T) {
	ctx := createContext(t)
	tests := []struct {
		input   string
		pattern string
		match   int
	}{
		{"a", "", 0},
		{"a", "a", 1},
		{"a", "b", 0},
		{"aA", "Aa", 0},
		{"aAb", `Aa%`, 0},
		{"aAb", "aA_", 1},
		{"baab", "b_%b", 1},
		{"baab", "b%_b", 1},
		{"bab", "b_%b", 1},
		{"bab", "b%_b", 1},
		{"bb", "b_%b", 0},
		{"bb", "b%_b", 0},
		{"baabccc", "b_%b%", 1},
		{"a", `\a`, 1},
	}

	for _, tt := range tests {
		comment := fmt.Sprintf(`for input = "%s", pattern = "%s"`, tt.input, tt.pattern)
		fc := funcs[ast.Like]
		f, err := fc.getFunction(ctx, datumsToConstants(types.MakeDatums(tt.input, tt.pattern, int('\\'))))
		require.NoError(t, err, comment)
		r, err := evalBuiltinFuncConcurrent(f, ctx, chunk.Row{})
		require.NoError(t, err, comment)
		testutil.DatumEqual(t, types.NewDatum(tt.match), r, comment)
	}
}

func TestRegexp(t *testing.T) {
	ctx := createContext(t)
	tests := []struct {
		pattern string
		input   string
		match   int64
		err     error
	}{
		{"^$", "a", 0, nil},
		{"a", "a", 1, nil},
		{"a", "b", 0, nil},
		{"aA", "aA", 1, nil},
		{".", "a", 1, nil},
		{"^.$", "ab", 0, nil},
		{"..", "b", 0, nil},
		{".ab", "aab", 1, nil},
		{".*", "abcd", 1, nil},
		{"(", "", 0, ErrRegexp},
		{"(*", "", 0, ErrRegexp},
		{"[a", "", 0, ErrRegexp},
		{"\\", "", 0, ErrRegexp},
	}
	for _, tt := range tests {
		fc := funcs[ast.Regexp]
		f, err := fc.getFunction(ctx, datumsToConstants(types.MakeDatums(tt.input, tt.pattern)))
		require.NoError(t, err)
		match, err := evalBuiltinFunc(f, ctx, chunk.Row{})
		if tt.err == nil {
			require.NoError(t, err)
			testutil.DatumEqual(t, types.NewDatum(tt.match), match, fmt.Sprintf("%v", tt))
		} else {
			require.True(t, terror.ErrorEqual(err, tt.err))
		}
	}
}

func TestCILike(t *testing.T) {
	ctx := createContext(t)
	tests := []struct {
		input            string
		pattern          string
		generalMatch     int
		unicodeMatch     int
		unicode0900Match int
	}{
		{"a", "", 0, 0, 0},
		{"a", "a", 1, 1, 1},
		{"a", "á", 1, 1, 1},
		{"a", "b", 0, 0, 0},
		{"aA", "Aa", 1, 1, 1},
		{"áAb", `Aa%`, 1, 1, 1},
		{"áAb", `%ab%`, 1, 1, 1},
		{"áAb", `%ab`, 1, 1, 1},
		{"ÀAb", "aA_", 1, 1, 1},
		{"áééá", "a_%a", 1, 1, 1},
		{"áééá", "a%_a", 1, 1, 1},
		{"áéá", "a_%a", 1, 1, 1},
		{"áéá", "a%_a", 1, 1, 1},
		{"áá", "a_%a", 0, 0, 0},
		{"áá", "a%_a", 0, 0, 0},
		{"áééáííí", "a_%a%", 1, 1, 1},
		{"数汉据字库", "数%据_库", 1, 1, 1},

		// performs matching on a per-character basis
		// https://dev.mysql.com/doc/refman/5.7/en/string-comparison-functions.html#operator_like
		{"ß", "s%", 1, 0, 0},
		{"ß", "%s", 1, 0, 0},
		{"ß", "ss", 0, 0, 0},
		{"ß", "s", 1, 0, 0},
		{"ss", "%ß%", 1, 0, 0},
		{"ß", "_", 1, 1, 1},
		{"ß", "__", 0, 0, 0},
		{"Ⱕ", "ⱕ", 0, 0, 1},
	}
	for _, tt := range tests {
		comment := fmt.Sprintf(`for input = "%s", pattern = "%s"`, tt.input, tt.pattern)
		fc := funcs[ast.Like]
		inputs := datumsToConstants(types.MakeDatums(tt.input, tt.pattern, 0))
		f, err := fc.getFunction(ctx, inputs)
		require.NoError(t, err, comment)
		f.setCollator(collate.GetCollator("utf8mb4_general_ci"))
		r, err := evalBuiltinFunc(f, ctx, chunk.Row{})
		require.NoError(t, err, comment)
		testutil.DatumEqual(t, types.NewDatum(tt.generalMatch), r, comment)
	}

	for _, tt := range tests {
		comment := fmt.Sprintf(`for input = "%s", pattern = "%s"`, tt.input, tt.pattern)
		fc := funcs[ast.Like]
		inputs := datumsToConstants(types.MakeDatums(tt.input, tt.pattern, 0))
		f, err := fc.getFunction(ctx, inputs)
		require.NoError(t, err, comment)
		f.setCollator(collate.GetCollator("utf8mb4_unicode_ci"))
		r, err := evalBuiltinFunc(f, ctx, chunk.Row{})
		require.NoError(t, err, comment)
		testutil.DatumEqual(t, types.NewDatum(tt.unicodeMatch), r, comment)
	}

	for _, tt := range tests {
		comment := fmt.Sprintf(`for input = "%s", pattern = "%s"`, tt.input, tt.pattern)
		fc := funcs[ast.Like]
		inputs := datumsToConstants(types.MakeDatums(tt.input, tt.pattern, 0))
		f, err := fc.getFunction(ctx, inputs)
		require.NoError(t, err, comment)
		f.setCollator(collate.GetCollator("utf8mb4_0900_ai_ci"))
		r, err := evalBuiltinFunc(f, ctx, chunk.Row{})
		require.NoError(t, err, comment)
		testutil.DatumEqual(t, types.NewDatum(tt.unicode0900Match), r, comment)
	}
}

func TestLikeNonPrefixLiteralPreservedOnRebuild(t *testing.T) {
	ctx := createContext(t)
	strTP := func(coll string, flag uint) *types.FieldType {
		tp := types.NewFieldType(mysql.TypeVarchar)
		tp.SetCharset(charset.CharsetUTF8MB4)
		tp.SetCollate(coll)
		tp.AddFlag(flag)
		return tp
	}
	binTP := types.NewFieldType(mysql.TypeVarchar)
	binTP.SetCharset(charset.CharsetBin)
	binTP.SetCollate(charset.CollationBin)
	binTP.AddFlag(mysql.BinaryFlag)

	srcCol := &Column{UniqueID: 1, RetType: strTP("utf8mb4_bin", 0)}
	dstCol := &Column{UniqueID: 2, RetType: strTP("utf8mb4_bin", 0)}
	binCol := &Column{UniqueID: 3, RetType: binTP}
	pat := &Constant{Value: types.NewStringDatum("%x%"), RetType: strTP("utf8mb4_bin", 0)}
	esc := NewInt64Const('\\')
	schema := NewSchema(srcCol)

	newLike := func(arg0 Expression, marked bool) *ScalarFunction {
		sf := NewFunctionInternal(ctx, ast.Like, types.NewFieldType(mysql.TypeTiny), arg0, pat, esc).(*ScalarFunction)
		if marked {
			sf.MarkNonPrefixLikeLiteral(ctx.GetEvalCtx(), "%x%", '\\')
			require.True(t, sf.IsNonPrefixLikeLiteral())
		}
		return sf
	}

	// ColumnSubstituteImpl rebuilds via NewFunction and must preserve AST literal-origin only when already marked.
	emptyConst := &Constant{Value: types.NewStringDatum(""), RetType: strTP("utf8mb4_bin", 0)}
	concat := NewFunctionInternal(ctx, ast.Concat, strTP("utf8mb4_bin", 0), dstCol, emptyConst)
	changed, failed, rebuilt := ColumnSubstituteImpl(ctx, newLike(srcCol, true), schema, []Expression{concat}, false)
	require.True(t, changed)
	require.False(t, failed)
	require.True(t, rebuilt.(*ScalarFunction).IsNonPrefixLikeLiteral())

	changed, failed, rebuilt = ColumnSubstituteImpl(ctx, newLike(srcCol, false), schema, []Expression{concat}, false)
	require.True(t, changed)
	require.False(t, failed)
	require.False(t, rebuilt.(*ScalarFunction).IsNonPrefixLikeLiteral())

	binLike := NewFunctionInternal(ctx, ast.Like, types.NewFieldType(mysql.TypeTiny), binCol, pat, esc).(*ScalarFunction)
	binLike.preserveNonPrefixLikeLiteral(ctx.GetEvalCtx(), newLike(srcCol, true))
	require.False(t, binLike.IsNonPrefixLikeLiteral())

	// SubstituteCorCol2Constant also rebuilds via NewFunction when remaining args keep it non-constant.
	corCol := &CorrelatedColumn{Column: *srcCol, Data: func() *types.Datum { d := types.NewStringDatum("a"); return &d }()}
	corArg := NewFunctionInternal(ctx, ast.Concat, strTP("utf8mb4_bin", 0), corCol, dstCol)
	subMarked, err := SubstituteCorCol2Constant(ctx, newLike(corArg, true))
	require.NoError(t, err)
	require.True(t, subMarked.(*ScalarFunction).IsNonPrefixLikeLiteral())

	subUnmarked, err := SubstituteCorCol2Constant(ctx, newLike(corArg, false))
	require.NoError(t, err)
	require.False(t, subUnmarked.(*ScalarFunction).IsNonPrefixLikeLiteral())
}
