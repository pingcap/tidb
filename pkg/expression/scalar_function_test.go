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
	"encoding/json"
	"testing"

	"github.com/pingcap/tidb/pkg/config/deploymode"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/cascades/base"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/pingcap/tipb/go-tipb"
	"github.com/stretchr/testify/require"
)

func TestExpressionSemanticEqual(t *testing.T) {
	a := &Column{
		UniqueID: 1,
		RetType:  types.NewFieldType(mysql.TypeDouble),
	}
	b := &Column{
		UniqueID: 2,
		RetType:  types.NewFieldType(mysql.TypeLong),
	}
	// order sensitive cases
	// a < b; b > a
	sf1 := newFunctionWithMockCtx(ast.LT, a, b)
	sf2 := newFunctionWithMockCtx(ast.GT, b, a)
	require.True(t, ExpressionsSemanticEqual(sf1, sf2))

	// a > b; b < a
	sf3 := newFunctionWithMockCtx(ast.GT, a, b)
	sf4 := newFunctionWithMockCtx(ast.LT, b, a)
	require.True(t, ExpressionsSemanticEqual(sf3, sf4))

	// a<=b; b>=a
	sf5 := newFunctionWithMockCtx(ast.LE, a, b)
	sf6 := newFunctionWithMockCtx(ast.GE, b, a)
	require.True(t, ExpressionsSemanticEqual(sf5, sf6))

	// a>=b; b<=a
	sf7 := newFunctionWithMockCtx(ast.GE, a, b)
	sf8 := newFunctionWithMockCtx(ast.LE, b, a)
	require.True(t, ExpressionsSemanticEqual(sf7, sf8))

	// not(a<b); a >= b
	sf9 := newFunctionWithMockCtx(ast.UnaryNot, sf1)
	require.True(t, ExpressionsSemanticEqual(sf9, sf7))

	// a < b; not(a>=b)
	sf10 := newFunctionWithMockCtx(ast.UnaryNot, sf7)
	require.True(t, ExpressionsSemanticEqual(sf1, sf10))

	// order insensitive cases
	// a + b; b + a
	p1 := newFunctionWithMockCtx(ast.Plus, a, b)
	p2 := newFunctionWithMockCtx(ast.Plus, b, a)
	require.True(t, ExpressionsSemanticEqual(p1, p2))

	// a * b; b * a
	m1 := newFunctionWithMockCtx(ast.Mul, a, b)
	m2 := newFunctionWithMockCtx(ast.Mul, b, a)
	require.True(t, ExpressionsSemanticEqual(m1, m2))

	// a = b; b = a
	e1 := newFunctionWithMockCtx(ast.EQ, a, b)
	e2 := newFunctionWithMockCtx(ast.EQ, b, a)
	require.True(t, ExpressionsSemanticEqual(e1, e2))

	// a = b AND b + a; a + b AND b = a
	a1 := newFunctionWithMockCtx(ast.LogicAnd, e1, p2)
	a2 := newFunctionWithMockCtx(ast.LogicAnd, p1, e2)
	require.True(t, ExpressionsSemanticEqual(a1, a2))

	// a * b OR a + b;  b + a OR b * a
	o1 := newFunctionWithMockCtx(ast.LogicOr, m1, p1)
	o2 := newFunctionWithMockCtx(ast.LogicOr, p2, m2)
	require.True(t, ExpressionsSemanticEqual(o1, o2))
}

func TestPredicateCompatibility(t *testing.T) {
	ctx := mock.NewContext()
	fn := func(name string, args ...Expression) Expression {
		expr, err := NewFunctionBase(ctx, name, types.NewFieldType(mysql.TypeUnspecified), args...)
		require.NoError(t, err)
		return expr
	}
	col := func(id int64, tp byte, flags uint) *Column {
		ft := types.NewFieldType(tp)
		ft.AddFlag(flags)
		return &Column{ID: id, UniqueID: ctx.AllocPlanColumnID(), RetType: ft}
	}

	a, b := col(1, mysql.TypeLong, 0), col(2, mysql.TypeLong, 0)
	wideA, wideB := col(1, mysql.TypeLonglong, 0), col(2, mysql.TypeLonglong, 0)
	unsignedA := col(1, mysql.TypeLonglong, mysql.UnsignedFlag)
	notNullA := col(1, mysql.TypeLong, mysql.NotNullFlag|mysql.NoDefaultValueFlag)
	one := newLonglong(1)
	for _, op := range []string{ast.Plus, ast.Minus, ast.Mul} {
		before, after := fn(op, a, b), fn(op, wideA, wideB)
		require.True(t, IsPredicateCompatible(fn(ast.Abs, before), fn(ast.Abs, after)), op)
		require.False(t, IsPredicateCompatible(before, fn(op, wideA, col(2, mysql.TypeLonglong, mysql.UnsignedFlag))), op)
		require.False(t, IsPredicateCompatible(before, fn(op, unsignedA, b)), op)
		require.False(t, IsPredicateCompatible(after, before), op)
		require.False(t, IsPredicateCompatible(fn(op, notNullA, b), after), op)
	}
	for _, op := range []string{ast.EQ, ast.NE, ast.NullEQ, ast.LT, ast.LE, ast.GT, ast.GE} {
		require.True(t, IsPredicateCompatible(fn(op, a, b), fn(op, wideA, wideB)), op)
		require.True(t, IsPredicateCompatible(fn(op, notNullA, one), fn(op, a, one)), op)
	}
	// A comparison can become nullable without changing its truth value on
	// existing rows, but this does not allow arbitrary bare-column filters.
	negated := func(c *Column) Expression {
		return fn(ast.UnaryNot, fn(ast.LogicOr, fn(ast.GT, c, one), fn(ast.IsNull, b)))
	}
	require.True(t, IsPredicateCompatible(negated(notNullA), negated(a)))
	require.False(t, IsPredicateCompatible(fn(ast.UnaryNot, notNullA), fn(ast.UnaryNot, a)))
	require.True(t, IsPredicateCompatible(fn(ast.IsNull, a), fn(ast.IsNull, wideA)))
	require.False(t, IsPredicateCompatible(fn(ast.IsNull, notNullA), fn(ast.IsNull, wideA)))
	require.False(t, IsPredicateCompatible(fn(ast.Abs, a), fn(ast.Abs, wideA)))
	require.False(t, IsPredicateCompatible(fn(ast.GT, a, one), fn(ast.GT, wideB, one)))
	require.False(t, IsPredicateCompatible(fn(ast.GT, a, one), fn(ast.GT, wideA, newLonglong(2))))
	require.False(t, IsPredicateCompatible(fn(ast.GT, a, one), fn(ast.LT, wideA, one)))
	require.False(t, IsPredicateCompatible(fn(ast.GT, a, one), fn(ast.GT, col(1, mysql.TypeDouble, 0), one)))

	s := col(1, mysql.TypeVarchar, 0)
	s.RetType.SetFlen(8)
	longer := col(1, mysql.TypeVarchar, 0)
	longer.RetType.SetFlen(16)
	lit := newString("abc", s.RetType.GetCollate())
	require.True(t, IsPredicateCompatible(fn(ast.EQ, s, lit), fn(ast.EQ, longer, lit)))
	require.True(t, IsPredicateCompatible(fn(ast.IsNull, s), fn(ast.IsNull, longer)))
	require.False(t, IsPredicateCompatible(fn(ast.Length, s), fn(ast.Length, longer)))
}

func TestScalarFunction(t *testing.T) {
	ctx := mock.NewContext()
	a := &Column{
		UniqueID: 1,
		RetType:  types.NewFieldType(mysql.TypeDouble),
	}

	sf := newFunctionWithMockCtx(ast.LT, a, NewOne())
	require.False(t, sf.IsCorrelated())
	require.Equal(t, ConstNone, sf.ConstLevel())
	require.True(t, sf.Decorrelate(nil).Equal(ctx, sf))
	require.EqualValues(t, []byte{0x3, 0x4, 0x6c, 0x74, 0x1, 0x80, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0x0, 0x5, 0xbf, 0xf0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0}, sf.HashCode())

	sf = NewValuesFunc(ctx, 0, types.NewFieldType(mysql.TypeLonglong))
	newSf, ok := sf.Clone().(*ScalarFunction)
	require.True(t, ok)
	require.True(t, sf.Equal(ctx, newSf))
	require.Equal(t, "values", newSf.FuncName.O)
	require.Equal(t, mysql.TypeLonglong, newSf.RetType.GetType())
	require.Equal(t, sf.Coercibility(), newSf.Coercibility())
	require.Equal(t, sf.Repertoire(), newSf.Repertoire())
	_, ok = newSf.Function.(*builtinValuesIntSig)
	require.True(t, ok)
}

func TestScalarFunctionEqualAfterCleanHashCode(t *testing.T) {
	ctx := mock.NewContext()
	a := &Column{
		UniqueID: 1,
		RetType:  types.NewFieldType(mysql.TypeDouble),
	}

	sf0, _ := newFunctionWithMockCtx(ast.LT, a, NewZero()).(*ScalarFunction)
	sf1, _ := newFunctionWithMockCtx(ast.LT, a, NewOne()).(*ScalarFunction)
	require.False(t, sf0.Equal(ctx, sf1))

	// Compute hash codes then clear them; Equal must not treat "cleared" hashcodes as valid.
	_ = sf0.HashCode()
	_ = sf1.HashCode()
	sf0.CleanHashCode()
	sf1.CleanHashCode()
	require.False(t, sf0.Equal(ctx, sf1))
}

func TestColumnSubstituteGroupingCleansHashCode(t *testing.T) {
	ctx := mock.NewContext()

	col0 := &Column{
		UniqueID: 1,
		RetType:  types.NewFieldType(mysql.TypeLonglong),
	}
	col1 := &Column{
		UniqueID: 2,
		RetType:  types.NewFieldType(mysql.TypeLonglong),
	}
	schema := NewSchema(col0)

	initGroupingMeta := func(sf *ScalarFunction) (*ScalarFunction, error) {
		err := sf.Function.(*BuiltinGroupingImplSig).SetMetadata(
			tipb.GroupingMode_ModeBitAnd,
			[]map[uint64]struct{}{
				{1: {}},
			},
		)
		return sf, err
	}

	// Prime the cached canonical hashcode so Clone() copies it.
	orig, err := NewFunctionWithInit(ctx, ast.Grouping, types.NewFieldType(mysql.TypeLonglong), initGroupingMeta, col0)
	require.NoError(t, err)
	origSF := orig.(*ScalarFunction)
	_ = orig.CanonicalHashCode()

	changed, _, substituted := ColumnSubstituteImpl(ctx, origSF, schema, []Expression{col1}, false)
	require.True(t, changed)

	got := substituted.(*ScalarFunction)
	wantExpr, err := NewFunctionWithInit(ctx, ast.Grouping, types.NewFieldType(mysql.TypeLonglong), initGroupingMeta, col1)
	require.NoError(t, err)
	want := wantExpr.(*ScalarFunction)
	require.True(t, ExpressionsSemanticEqual(got, want))
	require.False(t, ExpressionsSemanticEqual(origSF, got))
}

func TestFTSMatchWordParserArgument(t *testing.T) {
	setupStarterFTSTest(t)
	ctx := mock.NewContext()
	column := &Column{ID: 11, UniqueID: 21, RetType: types.NewFieldType(mysql.TypeVarchar)}
	newMatchWord := func(col *Column, parserName string) *ScalarFunction {
		t.Helper()
		parserArg, err := NewFTSParserArg([]string{parserName})
		require.NoError(t, err)
		require.Equal(t, ASCII, parserArg.Repertoire())
		require.Equal(t, mysql.DefaultCharset, parserArg.RetType.GetCharset())
		require.Equal(t, CoercibilityCoercible, parserArg.Coercibility())
		fn, err := NewFunction(ctx, ast.FTSMatchWord, types.NewFieldType(mysql.TypeDouble), NewStrConst("hello"), col, parserArg)
		require.NoError(t, err)
		return fn.(*ScalarFunction)
	}

	t.Run("legacy two-argument call uses the default parser", func(t *testing.T) {
		legacy, err := NewFunction(ctx, ast.FTSMatchWord, types.NewFieldType(mysql.TypeDouble), NewStrConst("hello"), column)
		require.NoError(t, err)
		require.Equal(t, mysql.TypeFloat, legacy.GetType(ctx.GetEvalCtx()).GetType())
		parserArg, err := NewFTSParserArg([]string{""})
		require.NoError(t, err)
		withDefault, err := NewFunction(ctx, ast.FTSMatchWord, types.NewFieldType(mysql.TypeDouble), NewStrConst("hello"), column, parserArg)
		require.NoError(t, err)
		require.True(t, withDefault.Equals(legacy))
		require.NoError(t, VerifyArgsWrapper(ast.FTSMatchWord, 2))
		require.Error(t, VerifyArgsWrapper(ast.FTSMatchWord, 1))
	})

	standard := newMatchWord(column, "STANDARD")
	ngram := newMatchWord(column, "NGRAM")
	require.False(t, standard.Equal(ctx, ngram))
	require.False(t, standard.Equals(ngram))
	require.NotEqual(t, standard.HashCode(), ngram.HashCode())
	require.NotEqual(t, standard.CanonicalHashCode(), ngram.CanonicalHashCode())
	hash64 := func(sf *ScalarFunction) uint64 {
		h := base.NewHashEqualer()
		sf.Hash64(h)
		return h.Sum64()
	}
	require.NotEqual(t, hash64(standard), hash64(ngram))
	for _, equivalent := range []*ScalarFunction{standard.Clone().(*ScalarFunction), newMatchWord(column, "STANDARD_V1")} {
		require.True(t, standard.Equal(ctx, equivalent))
		require.True(t, standard.Equals(equivalent))
		require.Equal(t, standard.HashCode(), equivalent.HashCode())
		require.Equal(t, standard.CanonicalHashCode(), equivalent.CanonicalHashCode())
		require.Equal(t, hash64(standard), hash64(equivalent))
	}

	rebuilt, err := EvaluateExprWithNull(ctx, NewSchema(), standard, false)
	require.NoError(t, err)
	require.True(t, standard.Equals(rebuilt))
	for _, charset := range []string{"gbk", "latin1"} {
		t.Run(charset, func(t *testing.T) {
			col := column.Clone().(*Column)
			col.RetType = types.NewFieldTypeWithCollation(mysql.TypeVarchar, charset+"_bin", 10)
			original := newMatchWord(col, "STANDARD")
			replacement := col.Clone().(*Column)
			replacement.UniqueID++
			substituted := ColumnSubstitute(ctx, original, NewSchema(col), []Expression{replacement})
			info := InterpretFullTextSearchExpr(substituted)
			require.NotNil(t, info)
			require.Equal(t, replacement.UniqueID, info.Columns[0].UniqueID)
			require.Equal(t, "STANDARD_V1", info.Clause.Fields[0].IndexField)
		})
	}

	for _, names := range [][]string{nil, {"", ""}} {
		arg, err := NewFTSParserArg(names)
		require.NoError(t, err)
		require.Empty(t, arg.Value.GetString())
	}
	for _, invalid := range []string{"STANDARD", "unknown", "STANDARD_V1,", ","} {
		_, err := NewFunction(ctx, ast.FTSMatchWord, standard.RetType, NewStrConst("hello"), column, NewStrConst(invalid))
		require.Error(t, err)
	}
	_, err = NewFTSParserArg([]string{"not a parser"})
	require.Error(t, err)

	t.Run("phrase options survive cloning and determine scoring identity", func(t *testing.T) {
		_, err := NewFunction(ctx, ast.FTSMatchPhrase, standard.RetType,
			NewStrConst("go go"), column, NewStrConst(`|{"last_as_prefix":true}`))
		require.Error(t, err)
		_, err = NewFunction(ctx, ast.FTSMatchWord, standard.RetType,
			NewStrConst("go go"), column, NewStrConst(`|{"slop":2}`))
		require.Error(t, err)

		phrase := func(slop uint32) (*ScalarFunction, tipb.Expr) {
			t.Helper()
			arg, err := NewFTSMatchPhraseArg([]string{"STANDARD"}, slop)
			require.NoError(t, err)
			fn, err := NewFunction(ctx, ast.FTSMatchPhrase, types.NewFieldType(mysql.TypeDouble),
				NewStrConst("go go"), column, arg)
			require.NoError(t, err)
			match := fn.Clone().(*ScalarFunction)
			require.True(t, fn.Equals(match))
			info := InterpretFullTextSearchExpr(match)
			require.NotNil(t, info)
			pb, err := FTSQueryExpressionToPB(ctx, &mock.Client{}, match, map[*ScalarFunction]*QueryClause{match: info.Clause})
			require.NoError(t, err)
			require.Equal(t, tipb.ScalarFuncSig_FTSMatchPhrase, pb.Sig)
			require.Len(t, pb.Children, 2)
			clause, err := DecodeFTSQueryClause(pb)
			require.NoError(t, err)
			require.Equal(t, slop, clause.Slop)
			require.NotContains(t, string(pb.Val), "word_options")
			require.Equal(t, "STANDARD_V1", clause.Fields[0].IndexField)
			return match, pb
		}
		exact, exactPB := phrase(0)
		loose, loosePB := phrase(2)
		require.NotContains(t, string(exactPB.Val), "slop")
		require.JSONEq(t, `{"version":1,"score_mode":"inherit","query":"go go","slop":2,
			"fields":[{"col_id":11,"index_field":"STANDARD_V1"}]}`, string(loosePB.Val))
		require.False(t, exact.Equals(loose))
		require.NotEqual(t, exact.HashCode(), loose.HashCode())
		require.NotEqual(t, hash64(exact), hash64(loose))
		require.False(t, FTSQueryPBMatchesScoringExpr(&exactPB, loosePB))
		require.True(t, FTSQueryPBMatchesScoringExpr(&loosePB, loosePB))
		wordPB := exactPB
		wordPB.Sig = tipb.ScalarFuncSig_FTSMatchWord
		require.False(t, FTSQueryPBMatchesScoringExpr(&exactPB, wordPB))
		both := tipb.Expr{Sig: tipb.ScalarFuncSig_LogicalAnd, Children: []*tipb.Expr{&wordPB, &loosePB}}
		require.False(t, FTSQueryPBMatchesScoringExpr(&both, wordPB))
	})

	t.Run("word options survive cloning and affect scoring identity", func(t *testing.T) {
		options := FTSWordOptions{Operator: "AND", Distance: 1, LastAsPrefix: true}
		arg, err := NewFTSMatchWordArg([]string{"STANDARD"}, options)
		require.NoError(t, err)
		fn, err := NewFunction(ctx, ast.FTSMatchWord, standard.RetType, NewStrConst("hello"), column, arg)
		require.NoError(t, err)
		match := fn.Clone().(*ScalarFunction)
		require.False(t, standard.Equals(match))
		require.NotEqual(t, standard.HashCode(), match.HashCode())
		require.NotEqual(t, hash64(standard), hash64(match))
		info := InterpretFullTextSearchExpr(match)
		require.Equal(t, options, info.Clause.WordOptions)
		require.Equal(t, "STANDARD_V1", info.Clause.Fields[0].IndexField)
		wire, err := FTSQueryExpressionToPB(ctx, &mock.Client{}, match, map[*ScalarFunction]*QueryClause{match: info.Clause})
		require.NoError(t, err)
		require.Len(t, wire.Children, 2)
		require.JSONEq(t, `{"version":1,"score_mode":"inherit","query":"hello",
			"fields":[{"col_id":11,"index_field":"STANDARD_V1"}],
			"word_options":{"operator":"AND","distance":1,"last_as_prefix":true}}`, string(wire.Val))
		require.True(t, FTSQueryPBMatchesScoringExpr(&wire, wire))
		for _, other := range []FTSWordOptions{
			{Operator: "OR", Distance: 1, LastAsPrefix: true},
			{Operator: "AND", Distance: 2, LastAsPrefix: true},
			{Operator: "AND", Distance: 1},
		} {
			candidate := wire
			info.Clause.WordOptions = other
			candidate.Val, err = json.Marshal(info.Clause)
			require.NoError(t, err)
			require.False(t, FTSQueryPBMatchesScoringExpr(&wire, candidate))
		}
	})

	// Each nested FTS leaf consumes its own selectors. The wire children
	// retain the query and column, and Val carries the bound analyzers.
	root := NewFunctionInternal(ctx, ast.LogicAnd, types.NewFieldType(mysql.TypeTiny), standard, ngram)
	clauses := map[*ScalarFunction]*QueryClause{
		standard: InterpretFullTextSearchExpr(standard).Clause,
		ngram:    InterpretFullTextSearchExpr(ngram).Clause,
	}
	wire, err := FTSQueryExpressionToPB(ctx, &mock.Client{}, root, clauses)
	require.NoError(t, err)
	require.Len(t, wire.Children, 2)
	for i, name := range []string{"STANDARD_V1", "NGRAM_V1"} {
		leaf := wire.Children[i]
		require.Equal(t, tipb.ScalarFuncSig_FTSMatchWord, leaf.Sig)
		require.Len(t, leaf.Children, 2)
		require.NotContains(t, string(leaf.Val), "word_options")
		clause, err := DecodeFTSQueryClause(*leaf)
		require.NoError(t, err)
		require.Equal(t, name, clause.Fields[0].IndexField)
	}
}

func TestMatchFTSQueryPBAndMarkFiltersAcceptsMatchWordRoot(t *testing.T) {
	newMatch := func(query string) *tipb.Expr {
		clause, err := json.Marshal(QueryClause{
			Version:   FTSQueryClauseVersion,
			ScoreMode: FtsScoreModeInherit,
			Query:     query,
			Fields:    []QueryField{{ColID: 1, IndexField: "STANDARD_V1"}},
		})
		require.NoError(t, err)
		return &tipb.Expr{
			Tp:  tipb.ExprType_ScalarFunc,
			Sig: tipb.ScalarFuncSig_FTSMatchWord,
			Val: clause,
		}
	}

	root := newMatch("foo")
	matchCount, ok := matchFTSQueryPBAndMarkFilters(root, newMatch("foo"))
	require.True(t, ok)
	require.Equal(t, 1, matchCount)

	matchCount, ok = matchFTSQueryPBAndMarkFilters(root, newMatch("bar"))
	require.True(t, ok)
	require.Zero(t, matchCount)

	other := newMatch("bar")
	compound := &tipb.Expr{Sig: tipb.ScalarFuncSig_LogicalAnd, Children: []*tipb.Expr{root, other}}
	require.False(t, FTSQueryPBMatchesScoringExpr(compound, *newMatch("foo")))
	require.Equal(t, newMatch("bar"), other)
	compound.Children[1] = &tipb.Expr{Sig: tipb.ScalarFuncSig_UnaryNotReal, Children: []*tipb.Expr{other}}
	require.False(t, FTSQueryPBMatchesScoringExpr(compound, *newMatch("foo")))
	require.Empty(t, compound.Children[1].Val)
}

func TestIssue23309(t *testing.T) {
	a := &Column{
		UniqueID: 1,
		RetType:  types.NewFieldType(mysql.TypeDouble),
	}

	a.RetType.SetFlag(a.RetType.GetFlag() | mysql.NotNullFlag)
	null := NewNull()
	null.RetType = types.NewFieldType(mysql.TypeNull)
	sf, _ := newFunctionWithMockCtx(ast.NE, a, null).(*ScalarFunction)
	v, err := sf.GetArgs()[1].Eval(mock.NewContext(), chunk.Row{})
	require.NoError(t, err)
	require.True(t, v.IsNull())

	ctx := createContext(t)
	require.False(t, mysql.HasNotNullFlag(sf.GetArgs()[1].GetType(ctx).GetFlag()))
}

func TestScalarFuncs2Exprs(t *testing.T) {
	ctx := mock.NewContext()
	a := &Column{
		UniqueID: 1,
		RetType:  types.NewFieldType(mysql.TypeDouble),
	}
	sf0, _ := newFunctionWithMockCtx(ast.LT, a, NewZero()).(*ScalarFunction)
	sf1, _ := newFunctionWithMockCtx(ast.LT, a, NewOne()).(*ScalarFunction)

	funcs := []*ScalarFunction{sf0, sf1}
	exprs := ScalarFuncs2Exprs(funcs)
	for i := range exprs {
		require.True(t, exprs[i].Equal(ctx, funcs[i]))
	}
}

func TestScalarFunctionHash64Equals(t *testing.T) {
	a := &Column{
		UniqueID: 1,
		RetType:  types.NewFieldType(mysql.TypeDouble),
	}
	sf0, _ := newFunctionWithMockCtx(ast.LT, a, NewZero()).(*ScalarFunction)
	sf1, _ := newFunctionWithMockCtx(ast.LT, a, NewZero()).(*ScalarFunction)
	hasher1 := base.NewHashEqualer()
	hasher2 := base.NewHashEqualer()
	sf0.Hash64(hasher1)
	sf1.Hash64(hasher2)
	require.Equal(t, hasher1.Sum64(), hasher2.Sum64())
	require.True(t, sf0.Equals(sf1))

	// change the func name
	sf2, _ := newFunctionWithMockCtx(ast.GT, a, NewZero()).(*ScalarFunction)
	hasher2.Reset()
	sf2.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, sf0.Equals(sf2))

	// change the args
	sf3, _ := newFunctionWithMockCtx(ast.LT, a, NewOne()).(*ScalarFunction)
	hasher2.Reset()
	sf3.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, sf0.Equals(sf3))

	// change the ret type
	sf4, _ := newFunctionWithMockCtx(ast.LT, a, NewZero()).(*ScalarFunction)
	sf4.RetType = types.NewFieldType(mysql.TypeLong)
	hasher2.Reset()
	sf4.Hash64(hasher2)
	require.NotEqual(t, hasher1.Sum64(), hasher2.Sum64())
	require.False(t, sf0.Equals(sf4))
}

// To test that when argument number is 0, unix_timestamp can not be pushed down to tikv
func TestForbidUnixTimestampPushdown(t *testing.T) {
	ctx := mock.NewContext()
	fc := &unixTimestampFunctionClass{baseFunctionClass{ast.UnixTimestamp, 0, 1}}
	bt, err := fc.getFunction(ctx, nil)
	require.NoError(t, err)
	sf := &ScalarFunction{
		Function: bt,
	}
	require.False(t, scalarExprSupportedByTiKV(ctx, sf))
}

func setupStarterFTSTest(t *testing.T) {
	t.Helper()

	if !kerneltype.IsNextGen() {
		t.Skip("starter deploy mode is nextgen-only")
	}
	originalMode := deploymode.Get()
	require.NoError(t, deploymode.Set(deploymode.Starter))
	t.Cleanup(func() {
		require.NoError(t, deploymode.Set(originalMode))
	})
}

func TestScalarFunctionCloneWithArgs(t *testing.T) {
	a := &Column{
		UniqueID: 1,
		RetType:  types.NewFieldType(mysql.TypeDouble),
	}
	b := &Column{
		UniqueID: 2,
		RetType:  types.NewFieldType(mysql.TypeDouble),
	}

	sf := newFunctionWithMockCtx(ast.Plus, a, b).(*ScalarFunction)
	sf.HashCode()
	sf.CanonicalHashCode()

	deepCloned := sf.Clone().(*ScalarFunction)
	require.NotSame(t, sf.GetArgs()[0], deepCloned.GetArgs()[0])
	require.NotSame(t, sf.GetArgs()[1], deepCloned.GetArgs()[1])
	require.Equal(t, sf.HashCode(), deepCloned.HashCode())
	require.Equal(t, sf.CanonicalHashCode(), deepCloned.CanonicalHashCode())

	cloneArg0 := a.Clone()
	cloneArg1 := b.Clone()
	cloneArgs := []Expression{cloneArg0, cloneArg1}
	cloned := sf.CloneWithArgs(cloneArgs).(*ScalarFunction)

	cloneArgs[0] = b
	require.Same(t, cloneArg0, cloned.GetArgs()[0])
	require.Same(t, cloneArg1, cloned.GetArgs()[1])
	require.Same(t, a, sf.GetArgs()[0])
	require.Same(t, b, sf.GetArgs()[1])
	require.Equal(t, sf.HashCode(), cloned.HashCode())
	require.Equal(t, sf.CanonicalHashCode(), cloned.CanonicalHashCode())

	differentArg := b.Clone()
	different := sf.CloneWithArgs([]Expression{differentArg, b.Clone()}).(*ScalarFunction)
	require.NotEqual(t, sf.HashCode(), different.HashCode())

	t.Run("explicit charset", func(t *testing.T) {
		ctx := createContext(t)
		tp := types.NewFieldType(mysql.TypeVarString)
		tp.SetCharset("utf8mb4")
		tp.SetCollate("utf8mb4_bin")
		cast, err := BuildCastFunctionWithCheck(ctx, a, tp, false, true)
		require.NoError(t, err)
		original := cast.(*ScalarFunction)
		require.True(t, original.IsExplicitCharset())
		require.True(t, original.CloneWithArgs(original.GetArgs()).IsExplicitCharset())
	})

	t.Run("IN with equivalent arguments", func(t *testing.T) {
		ctx := createContext(t)
		col := &Column{UniqueID: 1, RetType: types.NewFieldType(mysql.TypeLonglong)}
		in, err := NewFunctionBase(ctx, ast.In, types.NewFieldType(mysql.TypeLonglong), NewOne(), col, NewOne())
		require.NoError(t, err)
		original := in.(*ScalarFunction)
		resolved := col.Clone().(*Column)
		resolved.Index = 1
		args := original.GetArgs()
		cloned := original.CloneWithArgs([]Expression{args[0], resolved, args[2].Clone()})
		sig := cloned.(*ScalarFunction).Function.(*builtinInIntSig)
		require.NotEmpty(t, sig.hashSet)
		require.Equal(t, []int{1}, sig.nonConstArgsIdx)
	})

	t.Run("IN list metadata", func(t *testing.T) {
		ctx := createContext(t)
		for _, tp := range []byte{mysql.TypeLonglong, mysql.TypeDouble, mysql.TypeNewDecimal,
			mysql.TypeVarchar, mysql.TypeDatetime, mysql.TypeDuration} {
			col := &Column{UniqueID: 1, RetType: types.NewFieldType(tp)}
			if tp == mysql.TypeVarchar {
				col.RetType.SetCharset("utf8mb4")
				col.RetType.SetCollate("utf8mb4_bin")
			}
			in, err := NewFunctionBase(ctx, ast.In, types.NewFieldType(mysql.TypeLonglong), col, col.Clone())
			require.NoError(t, err)
			original := in.(*ScalarFunction)
			require.True(t, original.HasLeafOnlyInList(), "type %d", tp)
			cloned := original.CloneWithArgs(original.GetArgs()).(*ScalarFunction)
			require.True(t, cloned.HasLeafOnlyInList(), "type %d", tp)
		}
	})
}
