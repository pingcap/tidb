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

package expression

import (
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/expression/expropt"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tipb/go-tipb"
)

var (
	_ functionClass = &ftsMatchFunctionClass{}
	_ functionClass = &ftsScoreFunctionClass{}
	_ functionClass = &ftsMysqlMatchAgainstFunctionClass{}
)

var (
	_ builtinFunc = &builtinFtsMatchWordSig{}
	_ builtinFunc = &builtinFtsMysqlMatchAgainstSig{}
)

type ftsMatchFunctionClass struct {
	baseFunctionClass
	expropt.SessionVarsPropReader
}

// NewFTSScoreFieldType matches the Float32 value returned by a full-text scan.
func NewFTSScoreFieldType() *types.FieldType {
	tp := types.NewFieldType(mysql.TypeFloat)
	tp.SetFlag(mysql.NotNullFlag)
	return tp
}

// FTS_SCORE() is a reference to a scan column. Only the planner can resolve
// it against the WHERE clause of the current query block.
type ftsScoreFunctionClass struct {
	baseFunctionClass
}

func (c *ftsScoreFunctionClass) getFunction(_ BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgs(args); err != nil {
		return nil, err
	}
	return nil, errors.New("FTS_SCORE() requires a full-text match in WHERE of the same query block")
}

// Both explicit match functions share one signature. The protobuf code
// distinguishes positional phrase matching from word matching.
type builtinFtsMatchWordSig struct {
	baseBuiltinFunc
}

type ftsMysqlMatchAgainstFunctionClass struct {
	baseFunctionClass
}

type builtinFtsMysqlMatchAgainstSig struct {
	baseBuiltinFunc
	modifier ast.FulltextSearchModifier
}

func (b *builtinFtsMatchWordSig) Clone() builtinFunc {
	newSig := &builtinFtsMatchWordSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinFtsMysqlMatchAgainstSig) Clone() builtinFunc {
	newSig := &builtinFtsMysqlMatchAgainstSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	newSig.modifier = b.modifier
	return newSig
}

func (b *builtinFtsMysqlMatchAgainstSig) SetModifier(modifier ast.FulltextSearchModifier) {
	b.modifier = modifier
}

// SetFTSMysqlMatchAgainstModifier sets the modifier for the internal `MATCH ... AGAINST` builtin signature.
// It is expected to be called by planner right after building the scalar function.
func SetFTSMysqlMatchAgainstModifier(sf *ScalarFunction, modifier ast.FulltextSearchModifier) error {
	sig, ok := sf.Function.(*builtinFtsMysqlMatchAgainstSig)
	if !ok {
		return errors.Errorf("unexpected builtin signature for %s: %T", ast.FTSMysqlMatchAgainst, sf.Function)
	}
	sig.SetModifier(modifier)
	return nil
}

func (c *ftsMatchFunctionClass) getFunction(ctx BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgs(args); err != nil {
		return nil, err
	}
	argAgainst := args[0]
	argAgainstConstant, ok := argAgainst.(*Constant)
	if !ok {
		return nil, ErrNotSupportedYet.GenWithStackByArgs("match against a non-constant string")
	}
	if argAgainstConstant.Value.Kind() != types.KindString {
		return nil, ErrNotSupportedYet.GenWithStackByArgs("match against a non-constant string")
	}
	// Legacy callers omit the parser selector. Normalize them to the same
	// expression as a SQL call without WITH PARSER.
	if len(args) == 2 {
		parserArg, err := NewFTSParserArg(nil)
		if err != nil {
			return nil, err
		}
		args = append(args, parserArg)
	}
	argsMatch := args[1 : len(args)-1]
	if _, _, ok := decodeFTSMatchArg(c.funcName, args[len(args)-1], len(argsMatch)); !ok {
		return nil, errors.Errorf("invalid %s parser or options argument", strings.ToUpper(c.funcName))
	}
	for _, arg := range argsMatch {
		_, ok := arg.(*Column)
		if !ok {
			return nil, ErrNotSupportedYet.GenWithStackByArgs("not matching a column")
		}
		// Reject native EXACT columns before a string cast hides the column.
		if arg.GetType(ctx.GetEvalCtx()).EvalType() != types.ETString {
			return nil, errors.Errorf("%s requires a string column", strings.ToUpper(c.funcName))
		}
	}

	argTps := make([]types.EvalType, len(args))
	for i := range argTps {
		argTps[i] = types.ETString
	}

	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETReal, argTps...)
	if err != nil {
		return nil, err
	}

	sessionVars, err := c.GetSessionVars(ctx.GetEvalCtx())
	if err != nil {
		return nil, err
	}
	sessionVars.StmtCtx.FTSFunctionIsUsed = true

	// TopN and outer projections may copy the result type before the
	// planner replaces the match expression with the scan's score column.
	bf.tp = NewFTSScoreFieldType()
	sig := &builtinFtsMatchWordSig{baseBuiltinFunc: bf}
	if c.funcName == ast.FTSMatchPhrase {
		sig.setPbCode(tipb.ScalarFuncSig_FTSMatchPhrase)
	} else {
		sig.setPbCode(tipb.ScalarFuncSig_FTSMatchWord)
	}
	return sig, nil
}

func (b *builtinFtsMatchWordSig) evalReal(ctx EvalContext, row chunk.Row) (float64, bool, error) {
	// Reject executing match against in TiDB side.
	if b.PbCode() == tipb.ScalarFuncSig_FTSMatchPhrase {
		return 0, false, errors.New("cannot use 'FTS_MATCH_PHRASE()' outside of fulltext index")
	}
	return 0, false, errors.New("cannot use 'FTS_MATCH_WORD()' outside of fulltext index")
}

func (c *ftsMysqlMatchAgainstFunctionClass) getFunction(ctx BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgs(args); err != nil {
		return nil, err
	}

	argAgainst := args[0]
	argAgainstConstant, ok := argAgainst.(*Constant)
	if !ok {
		return nil, ErrNotSupportedYet.GenWithStackByArgs("match against a non-constant string")
	}
	if argAgainstConstant.Value.Kind() != types.KindString && !argAgainstConstant.Value.IsNull() {
		return nil, ErrNotSupportedYet.GenWithStackByArgs("match against a non-string constant")
	}

	argsMatch := args[1:]
	for _, arg := range argsMatch {
		_, ok := arg.(*Column)
		if !ok {
			return nil, ErrNotSupportedYet.GenWithStackByArgs("not matching a column")
		}
	}

	argTps := make([]types.EvalType, 0, len(args))
	argTps = append(argTps, types.ETString)
	for _, arg := range argsMatch {
		if arg.GetType(ctx.GetEvalCtx()).EvalType() != types.ETString {
			return nil, ErrNotSupportedYet.GenWithStackByArgs("Doesn't support match search on a non-string column without fulltext index")
		}
		argTps = append(argTps, types.ETString)
	}

	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETReal, argTps...)
	if err != nil {
		return nil, err
	}

	sig := &builtinFtsMysqlMatchAgainstSig{baseBuiltinFunc: bf}
	sig.setPbCode(tipb.ScalarFuncSig_FTSMatchExpression)
	return sig, nil
}

func (b *builtinFtsMysqlMatchAgainstSig) evalReal(ctx EvalContext, row chunk.Row) (float64, bool, error) {
	// args[0] is validated to be a *Constant by getFunction; guard defensively
	// since the sig may be reconstructed via the distsql path without that check.
	if constArg, ok := b.args[0].(*Constant); ok && constArg.Value.IsNull() {
		return 0, true, nil
	}
	return 0, false, errors.Errorf("cannot use 'MATCH ... AGAINST' outside of fulltext index")
}
