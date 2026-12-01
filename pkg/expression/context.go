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

package expression

import (
	"time"

	"github.com/pingcap/tidb/pkg/errctx"
	"github.com/pingcap/tidb/pkg/expression/exprctx"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	contextutil "github.com/pingcap/tidb/pkg/util/context"
	"github.com/pingcap/tidb/pkg/util/intest"
)

// ParamValues is used to store the values of params in context
type ParamValues = exprctx.ParamValues

// EvalContext is used to evaluate an expression
type EvalContext = exprctx.EvalContext

// BuildContext is used to build an expression
type BuildContext = exprctx.BuildContext

// AggFuncBuildContext is used to build an aggregation expression
type AggFuncBuildContext = exprctx.ExprContext

// OptionalEvalPropKey is an alias of context.OptionalEvalPropKey
type OptionalEvalPropKey = exprctx.OptionalEvalPropKey

// OptionalEvalPropProvider is an alias of context.OptionalEvalPropProvider
type OptionalEvalPropProvider = exprctx.OptionalEvalPropProvider

// OptionalEvalPropKeySet is an alias of context.OptionalEvalPropKeySet
type OptionalEvalPropKeySet = exprctx.OptionalEvalPropKeySet

// OptionalEvalPropDesc is an alias of context.OptionalEvalPropDesc
type OptionalEvalPropDesc = exprctx.OptionalEvalPropDesc

// SharedExpressions tracks nodes published in an expression reuse cache.
// Nodes are protected from their first insertion, before a parent can rewrite them.
type SharedExpressions map[Expression]struct{}

// Mark protects expr and its children from subsequent in-place rewrites.
func (s SharedExpressions) Mark(expr Expression) {
	if _, ok := s[expr]; ok {
		return
	}
	s[expr] = struct{}{}
	if sf, ok := expr.(*ScalarFunction); ok {
		for _, arg := range sf.GetArgs() {
			s.Mark(arg)
		}
	}
}

type sharedExpressionsEvalContext struct {
	EvalContext
	shared SharedExpressions
}

func (ctx *sharedExpressionsEvalContext) MayHaveSharedExpressions() bool { return true }

type sharedExpressionsBuildContext struct {
	BuildContext
	evalCtx sharedExpressionsEvalContext
}

func (ctx *sharedExpressionsBuildContext) GetEvalCtx() EvalContext { return &ctx.evalCtx }

// WithContext limits copy-on-write protection to this expression-building scope.
func (s SharedExpressions) WithContext(ctx BuildContext) BuildContext {
	return &sharedExpressionsBuildContext{
		BuildContext: ctx,
		evalCtx:      sharedExpressionsEvalContext{EvalContext: ctx.GetEvalCtx(), shared: s},
	}
}

func isSharedExpression(ctx EvalContext, expr Expression) bool {
	if ctx == nil || !ctx.MayHaveSharedExpressions() {
		return false
	}
	for {
		if sharedCtx, ok := ctx.(*sharedExpressionsEvalContext); ok {
			_, shared := sharedCtx.shared[expr]
			return shared
		}
		wrapped, ok := ctx.(interface{ Unwrap() EvalContext })
		if !ok {
			return false
		}
		ctx = wrapped.Unwrap()
	}
}

// cloneTypeIfShared isolates the stored type when a rewrite creates a new node.
// The new node is not in SharedExpressions, so later cloneIfShared calls cannot
// detect that its type still belongs to a shared input.
func cloneTypeIfShared(ctx EvalContext, expr Expression, retType *types.FieldType) *types.FieldType {
	if isSharedExpression(ctx, expr) {
		return retType.Clone()
	}
	return retType
}

// cloneIfShared isolates the node, its arguments and its type before mutation.
// Children stay shared and must themselves be isolated if a rewrite changes them.
func cloneIfShared(ctx EvalContext, expr Expression) Expression {
	if !isSharedExpression(ctx, expr) {
		return expr
	}
	if sf, ok := expr.(*ScalarFunction); ok {
		cloned := sf.CloneWithArgs(sf.GetArgs()).(*ScalarFunction)
		cloned.RetType = sf.RetType.Clone()
		cloned.Function.setRetTp(cloned.RetType)
		cloned.SetExplicitCharset(sf.IsExplicitCharset())
		return cloned
	}
	cloned := expr.Clone()
	switch x := cloned.(type) {
	case *Column:
		x.RetType = x.RetType.Clone()
	case *CorrelatedColumn:
		x.RetType = x.RetType.Clone()
	}
	return cloned
}

func sqlMode(ctx EvalContext) mysql.SQLMode {
	return ctx.SQLMode()
}

func typeCtx(ctx EvalContext) types.Context {
	return ctx.TypeCtx()
}

func errCtx(ctx EvalContext) errctx.Context {
	return ctx.ErrCtx()
}

func location(ctx EvalContext) (loc *time.Location) {
	return ctx.Location()
}

func warningCount(ctx EvalContext) int {
	return ctx.WarningCount()
}

func truncateWarnings(ctx EvalContext, start int) []contextutil.SQLWarn {
	return ctx.TruncateWarnings(start)
}

// assertionEvalContext is used to do some assertions.
// It is only used in tests.
type assertionEvalContext struct {
	EvalContext
	fn builtinFunc
}

type allowOptionalEvalProps interface {
	AllowedOptionalEvalProps() OptionalEvalPropKeySet
}

func wrapEvalAssert(ctx EvalContext, fn builtinFunc) (ret *assertionEvalContext) {
	originalCtx := ctx
	if assertCtx, ok := ctx.(*assertionEvalContext); ok {
		originalCtx = assertCtx.EvalContext
		if assertCtx.fn == fn {
			ret = assertCtx
		}
	}

	checkEvalCtx(originalCtx)
	if ret == nil {
		ret = &assertionEvalContext{EvalContext: originalCtx, fn: fn}
	}

	return
}

func checkEvalCtx(ctx EvalContext) {
	tc := ctx.TypeCtx()
	intest.Assert(ctx.Location() == tc.Location(),
		"location is not equal, ctxLoc: %s, tcLoc: %s", ctx.Location(), tc.Location())
}

func (ctx *assertionEvalContext) GetOptionalPropProvider(key OptionalEvalPropKey) (OptionalEvalPropProvider, bool) {
	var declaredOptionalProps OptionalEvalPropKeySet
	if ctx.fn != nil {
		declaredOptionalProps = ctx.fn.RequiredOptionalEvalProps()
		if fn, ok := ctx.fn.(allowOptionalEvalProps); ok {
			declaredOptionalProps |= fn.AllowedOptionalEvalProps()
		}
	}

	intest.Assert(
		declaredOptionalProps.Contains(key),
		"optional property '%s' is read in function '%T' but not declared in RequiredOptionalEvalProps or AllowedOptionalEvalProps",
		key, ctx.fn,
	)
	return ctx.EvalContext.GetOptionalPropProvider(key)
}

// StringerWithCtx is the interface for expressions that can be stringified with context.
type StringerWithCtx interface {
	// StringWithCtx returns the string representation of the expression with context.
	// NOTE: any implementation of `StringWithCtx` should not panic if the context is nil.
	StringWithCtx(ctx ParamValues, redact string) string
}
