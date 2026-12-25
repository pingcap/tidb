// Copyright 2016 PingCAP, Inc.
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
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

// specialFoldHandler handles functions with custom folding rules.
// Handlers follow foldConstant's return-value contract.
var specialFoldHandler = map[string]func(BuildContext, *ScalarFunction) (Expression, bool, *types.FieldType){}

func init() {
	specialFoldHandler = map[string]func(BuildContext, *ScalarFunction) (Expression, bool, *types.FieldType){
		ast.If:     ifFoldHandler,
		ast.Ifnull: ifNullFoldHandler,
		ast.Case:   caseWhenHandler,
		ast.IsNull: isNullHandler,
	}
}

// FoldConstant does constant folding optimization on an expression excluding deferred ones.
func FoldConstant(ctx BuildContext, expr Expression) Expression {
	e, _, retType := foldConstant(ctx, expr)
	if e == expr {
		return e
	}
	// Folding may return an existing shared child, e.g. IF(TRUE, child, other).
	// Isolate that result before updating its metadata.
	e = cloneIfShared(ctx.GetEvalCtx(), e)
	if retType == nil {
		// No override: retain the original expression's charset/collation.
		retType = expr.GetType(ctx.GetEvalCtx())
	}
	// Preserve the input's coercibility and repertoire, while using the selected
	// charset/collation source (which can differ for IFNULL).
	e.SetCoercibility(expr.Coercibility())

	charset, collate := retType.GetCharset(), retType.GetCollate()
	e.GetType(ctx.GetEvalCtx()).SetCharset(charset)
	e.GetType(ctx.GetEvalCtx()).SetCollate(collate)
	e.SetRepertoire(expr.Repertoire())
	return e
}

// skipNotNullFolding reports whether expressions are being built for a result
// whose columns may later be replaced by nullable expressions, as result masking
// does. Rewrites that rely on a column's NOT NULL constraint must then be left
// to the rebuild that follows the replacement.
func skipNotNullFolding(ctx BuildContext) bool {
	guard, ok := ctx.(interface{ SkipNotNullFolding() bool })
	return ok && guard.SkipNotNullFolding()
}

func isNullHandler(ctx BuildContext, expr *ScalarFunction) (Expression, bool, *types.FieldType) {
	arg0 := expr.GetArgs()[0]
	if constArg, isConst := arg0.(*Constant); isConst {
		isDeferredConst := constArg.DeferredExpr != nil || constArg.ParamMarker != nil
		value, err := expr.Eval(ctx.GetEvalCtx(), chunk.Row{})
		if err != nil {
			// Failed to fold this expr to a constant, print the DEBUG log and
			// return the original expression to let the error to be evaluated
			// again, in that time, the error is returned to the client.
			logutil.BgLogger().Debug("fold expression to constant", zap.String("expression", expr.ExplainInfo(ctx.GetEvalCtx())), zap.Error(err))
			return expr, isDeferredConst, nil
		}
		retType := cloneTypeIfShared(ctx.GetEvalCtx(), expr, expr.RetType)
		if isDeferredConst {
			return &Constant{Value: value, RetType: retType, DeferredExpr: expr}, true, nil
		}
		return &Constant{Value: value, RetType: retType}, false, nil
	}
	if mysql.HasNotNullFlag(arg0.GetType(ctx.GetEvalCtx()).GetFlag()) {
		// Result masking can make a base column nullable. Keep its dependency
		// until the planner substitutes the policy, while still folding constants.
		if skipNotNullFolding(ctx) {
			return expr, false, nil
		}
		return NewZero(), false, nil
	}
	return expr, false, nil
}

func ifFoldHandler(ctx BuildContext, expr *ScalarFunction) (Expression, bool, *types.FieldType) {
	args := expr.GetArgs()
	foldedArg0, _, _ := foldConstant(ctx, args[0])
	if constArg, isConst := foldedArg0.(*Constant); isConst {
		arg0, isNull0, err := constArg.EvalInt(ctx.GetEvalCtx(), chunk.Row{})
		if err != nil {
			// Failed to fold this expr to a constant, print the DEBUG log and
			// return the original expression to let the error to be evaluated
			// again, in that time, the error is returned to the client.
			logutil.BgLogger().Debug("fold expression to constant", zap.String("expression", expr.ExplainInfo(ctx.GetEvalCtx())), zap.Error(err))
			return expr, false, nil
		}
		selected := args[2]
		if !isNull0 && arg0 != 0 {
			selected = args[1]
		}
		folded, isDeferred, _ := foldConstant(ctx, selected)
		return folded, isDeferred, nil
	}
	// if the condition is not const, which branch is unknown to run, so directly return.
	return expr, false, nil
}

func ifNullFoldHandler(ctx BuildContext, expr *ScalarFunction) (Expression, bool, *types.FieldType) {
	args := expr.GetArgs()
	foldedArg0, isDeferred, _ := foldConstant(ctx, args[0])
	if constArg, isConst := foldedArg0.(*Constant); isConst {
		// Only check constArg.Value here. Because deferred expression is
		// evaluated to constArg.Value after foldConstant(args[0]), it's not
		// needed to be checked.
		if constArg.Value.IsNull() {
			// Propagate a nested IFNULL's override; otherwise use the second argument's type.
			foldedExpr, isConstant, retType := foldConstant(ctx, args[1])
			if retType == nil {
				retType = args[1].GetType(ctx.GetEvalCtx())
			}

			// See https://github.com/pingcap/tidb/issues/51765. Preserve the second
			// argument's collation without changing the possibly shared IFNULL node.
			return foldedExpr, isConstant, retType
		}
		return constArg, isDeferred, nil
	}
	// if the condition is not const, which branch is unknown to run, so directly return.
	return expr, false, nil
}

func caseWhenHandler(ctx BuildContext, expr *ScalarFunction) (Expression, bool, *types.FieldType) {
	args, l := expr.GetArgs(), len(expr.GetArgs())
	var isDeferredConst bool
	for i := 0; i < l-1; i += 2 {
		folded, isDeferred, _ := foldConstant(ctx, args[i])
		if folded != args[i] {
			expr = cloneIfShared(ctx.GetEvalCtx(), expr).(*ScalarFunction)
			args = expr.GetArgs()
			args[i] = folded
		}
		isDeferredConst = isDeferredConst || isDeferred
		if _, isConst := expr.GetArgs()[i].(*Constant); !isConst {
			// for no-const, here should return directly, because the following branches are unknown to be run or not
			return expr, false, nil
		}
		// If the condition is const and true, and the previous conditions
		// has no expr, then the folded execution body is returned, otherwise
		// the arguments of the casewhen are folded and replaced.
		val, isNull, err := args[i].EvalInt(ctx.GetEvalCtx(), chunk.Row{})
		if err != nil {
			return expr, false, nil
		}
		if val != 0 && !isNull {
			foldedExpr, isDeferred, _ := foldConstant(ctx, args[i+1])
			isDeferredConst = isDeferredConst || isDeferred
			if _, isConst := foldedExpr.(*Constant); isConst {
				foldedExpr = cloneIfShared(ctx.GetEvalCtx(), foldedExpr)
				foldedExpr.GetType(ctx.GetEvalCtx()).SetDecimal(expr.GetType(ctx.GetEvalCtx()).GetDecimal())
				return foldedExpr, isDeferredConst, nil
			}
			return foldedExpr, isDeferredConst, nil
		}
	}
	// If number of arguments in casewhen is odd, and the previous conditions
	// is false, then the folded else execution body is returned. Otherwise
	// the execution body of the else are folded and replaced.
	if l%2 == 1 {
		foldedExpr, isDeferred, _ := foldConstant(ctx, args[l-1])
		isDeferredConst = isDeferredConst || isDeferred
		if _, isConst := foldedExpr.(*Constant); isConst {
			foldedExpr = cloneIfShared(ctx.GetEvalCtx(), foldedExpr)
			foldedExpr.GetType(ctx.GetEvalCtx()).SetDecimal(expr.GetType(ctx.GetEvalCtx()).GetDecimal())
			return foldedExpr, isDeferredConst, nil
		}
		return foldedExpr, isDeferredConst, nil
	}
	// If case expression contains deferred constants (e.g., ParamMarkers or DeferredExpr like user variables),
	// return the expression as-is but marked as deferred, so it will be re-evaluated at runtime.
	if isDeferredConst {
		return expr, true, nil
	}
	return expr, isDeferredConst, nil
}

// foldConstant returns the folded expression, a deferred-constant flag, and an
// optional charset/collation source for FoldConstant's metadata restoration.
// Only IFNULL supplies a non-nil third result: when its first argument folds to
// NULL, the result must use its second argument's charset/collation. Returning
// this type avoids passing that information by mutating the shared IFNULL node.
// A nil third result means to use the input expression's type. The returned type
// is read-only metadata; it does not replace the folded expression's whole type.
func foldConstant(ctx BuildContext, expr Expression) (Expression, bool, *types.FieldType) {
	switch x := expr.(type) {
	case *ScalarFunction:
		if _, ok := unFoldableFunctions[x.FuncName.L]; ok {
			return expr, false, nil
		}
		if _, ok := x.Function.(*extensionFuncSig); ok {
			// we should not fold the extension function, because it may have a side effect.
			return expr, false, nil
		}
		if function := specialFoldHandler[x.FuncName.L]; function != nil {
			canFold := true
			if x.FuncName.L == ast.Case {
				// A mutable result arm does not affect which CASE branch is selected.
				// Only mutable WHEN conditions make branch elimination unsafe for plan cache.
				args := x.GetArgs()
				for i := 0; i < len(args)-1; i += 2 {
					if MaybeOverOptimized4PlanCache(ctx, args[i]) {
						canFold = false
						break
					}
				}
			} else {
				canFold = !MaybeOverOptimized4PlanCache(ctx, expr)
			}
			if canFold {
				return function(ctx, x)
			}
		}

		args := x.GetArgs()
		argIsConst := make([]bool, len(args))
		hasNullArg := false
		allConstArg := true
		isDeferredConst := false
		for i := range args {
			switch x := args[i].(type) {
			case *Constant:
				isDeferredConst = isDeferredConst || x.DeferredExpr != nil || x.ParamMarker != nil
				argIsConst[i] = true
				hasNullArg = hasNullArg || x.Value.IsNull()
			default:
				allConstArg = false
			}
		}
		if !allConstArg {
			// try to optimize on the situation when not all arguments are const
			// for most functions, if one of the arguments are NULL, the result can be a constant (NULL or something else)
			//
			// NullEQ, ConcatWS and Field are excluded, because they could have different value when the non-constant
			// value is 1 or NULL. For example, concat_ws(NULL, NULL) gives NULL, but concat_ws(1, NULL) gives '';
			// FIELD(0, 0.0, NULL) gives 1, but FIELD(1, 0.0, NULL) gives 0.
			if !hasNullArg || !ctx.IsInNullRejectCheck() || x.FuncName.L == ast.NullEQ || x.FuncName.L == ast.ConcatWS || x.FuncName.L == ast.Field {
				return expr, isDeferredConst, nil
			}
			constArgs := make([]Expression, len(args))
			for i, arg := range args {
				if argIsConst[i] {
					constArgs[i] = arg
				} else {
					constArgs[i] = NewOne()
				}
			}
			dummyScalarFunc, err := NewFunctionBase(ctx, x.FuncName.L, x.GetType(ctx.GetEvalCtx()), constArgs...)
			if err != nil {
				return expr, isDeferredConst, nil
			}
			value, err := dummyScalarFunc.Eval(ctx.GetEvalCtx(), chunk.Row{})
			if err != nil {
				return expr, isDeferredConst, nil
			}
			if value.IsNull() {
				// This Constant is created to compose the result expression of EvaluateExprWithNull when InNullRejectCheck
				// is true. We just check whether the result expression is null or false and then let it die. Basically,
				// the constant is used once briefly and will not be retained for a long time. Hence setting DeferredExpr
				// of Constant to nil is ok.
				return &Constant{Value: value, RetType: cloneTypeIfShared(ctx.GetEvalCtx(), x, x.RetType)}, false, nil
			}
			evalCtx := ctx.GetEvalCtx()
			if isTrue, err := value.ToBool(evalCtx.TypeCtx()); err == nil && isTrue == 0 {
				// This Constant is created to compose the result expression of EvaluateExprWithNull when InNullRejectCheck
				// is true. We just check whether the result expression is null or false and then let it die. Basically,
				// the constant is used once briefly and will not be retained for a long time. Hence setting DeferredExpr
				// of Constant to nil is ok.
				return &Constant{Value: value, RetType: cloneTypeIfShared(evalCtx, x, x.RetType)}, false, nil
			}
			return expr, isDeferredConst, nil
		}
		value, err := x.Eval(ctx.GetEvalCtx(), chunk.Row{})
		retType := x.RetType.Clone()
		if !hasNullArg {
			// set right not null flag for constant value
			switch value.Kind() {
			case types.KindNull:
				retType.DelFlag(mysql.NotNullFlag)
			default:
				retType.AddFlag(mysql.NotNullFlag)
			}
		}
		if err != nil {
			logutil.BgLogger().Debug("fold expression to constant", zap.String("expression", x.ExplainInfo(ctx.GetEvalCtx())), zap.Error(err))
			return expr, isDeferredConst, nil
		}
		if isDeferredConst {
			return &Constant{Value: value, RetType: retType, DeferredExpr: x}, true, nil
		}
		// Extract SubqueryRefID from function arguments
		var subqRef int64
		for _, arg := range x.GetArgs() {
			if c, ok := arg.(*Constant); ok && c.SubqueryRefID > 0 {
				subqRef = c.SubqueryRefID
				break
			}
		}
		return &Constant{Value: value, RetType: retType, SubqueryRefID: subqRef}, false, nil
	case *Constant:
		if x.ParamMarker != nil {
			val, err := x.ParamMarker.GetUserVar(ctx.GetEvalCtx())
			intest.AssertNoError(err, "fail to get param")
			if err != nil {
				logutil.BgLogger().Warn("fail to get param", zap.Error(err))
				return expr, true, nil
			}
			return &Constant{
				Value:        val,
				RetType:      cloneTypeIfShared(ctx.GetEvalCtx(), x, x.RetType),
				DeferredExpr: x.DeferredExpr,
				ParamMarker:  x.ParamMarker,
			}, true, nil
		} else if x.DeferredExpr != nil {
			value, err := x.DeferredExpr.Eval(ctx.GetEvalCtx(), chunk.Row{})
			if err != nil {
				logutil.BgLogger().Debug("fold expression to constant", zap.String("expression", x.ExplainInfo(ctx.GetEvalCtx())), zap.Error(err))
				return expr, true, nil
			}
			return &Constant{Value: value, RetType: cloneTypeIfShared(ctx.GetEvalCtx(), x, x.RetType), DeferredExpr: x.DeferredExpr}, true, nil
		}
	}
	return expr, false, nil
}
