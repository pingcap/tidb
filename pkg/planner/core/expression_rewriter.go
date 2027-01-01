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

package core

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/expression/aggregation"
	"github.com/pingcap/tidb/pkg/expression/exprctx"
	"github.com/pingcap/tidb/pkg/expression/expropt"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/opcode"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/planner/core/rule"
	"github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/planner/util/coreusage"
	"github.com/pingcap/tidb/pkg/privilege"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/types"
	driver "github.com/pingcap/tidb/pkg/types/parser_driver"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/pingcap/tidb/pkg/util/hint"
	"github.com/pingcap/tidb/pkg/util/intest"
	sem "github.com/pingcap/tidb/pkg/util/sem/compat"
	sliceutil "github.com/pingcap/tidb/pkg/util/slice"
	"github.com/pingcap/tidb/pkg/util/stringutil"
)

// EvalSubqueryFirstRow evaluates incorrelated subqueries once, and get first row.
var EvalSubqueryFirstRow func(ctx context.Context, p base.PhysicalPlan, is infoschema.InfoSchema, sctx base.PlanContext) (row []types.Datum, err error)

// evalAstExprWithPlanCtx evaluates ast expression with plan context.
// Different with expression.EvalSimpleAst, it uses planner context and is more powerful to build some special expressions
// like subquery, window function, etc.
func evalAstExprWithPlanCtx(sctx base.PlanContext, expr ast.ExprNode) (types.Datum, error) {
	if val, ok := expr.(*driver.ValueExpr); ok {
		return val.Datum, nil
	}
	newExpr, _, err := rewriteAstExprWithPlanCtx(sctx, expr, nil, nil, false)
	if err != nil {
		return types.Datum{}, err
	}
	return newExpr.Eval(sctx.GetExprCtx().GetEvalCtx(), chunk.Row{})
}

// evalAstExpr evaluates ast expression directly.
func evalAstExpr(ctx expression.BuildContext, expr ast.ExprNode) (types.Datum, error) {
	if val, ok := expr.(*driver.ValueExpr); ok {
		return val.Datum, nil
	}
	newExpr, err := buildSimpleExpr(ctx, expr)
	if err != nil {
		return types.Datum{}, err
	}
	return newExpr.Eval(ctx.GetEvalCtx(), chunk.Row{})
}

// rewriteAstExprWithPlanCtx rewrites ast expression directly.
// Different with expression.BuildSimpleExpr, it uses planner context and is more powerful to build some special expressions
// like subquery, window function, etc.
// implicitDefaults are bare DEFAULT keywords in expr whose Name was filled
// with the assigned column.
func rewriteAstExprWithPlanCtx(sctx base.PlanContext, expr ast.ExprNode, schema *expression.Schema, names types.NameSlice, allowCastArray bool, implicitDefaults ...*ast.DefaultExpr) (expression.Expression, []visitInfo, error) {
	var is infoschema.InfoSchema
	// in tests, it may be null
	if s, ok := sctx.GetInfoSchema().(infoschema.InfoSchema); ok {
		is = s
	}
	b, savedBlockNames := NewPlanBuilder().Init(sctx, is, hint.NewQBHintHandler(nil))
	b.allowBuildCastArray = allowCastArray
	for _, d := range implicitDefaults {
		if b.implicitDefaultExprs == nil {
			b.implicitDefaultExprs = make(map[*ast.DefaultExpr]struct{})
		}
		b.implicitDefaultExprs[d] = struct{}{}
	}
	fakePlan := logicalop.LogicalTableDual{}.Init(sctx, 0)
	if schema != nil {
		fakePlan.SetSchema(schema)
		fakePlan.SetOutputNames(names)
	}
	b.curClause = expressionClause
	b.checkColPriv = reportColumnErrOption
	newExpr, _, err := b.rewrite(context.TODO(), expr, fakePlan, nil, true)
	if err != nil {
		return nil, nil, err
	}
	sctx.GetSessionVars().PlannerSelectBlockAsName.Store(&savedBlockNames)
	return newExpr, b.GetVisitInfo(), nil
}

func buildSimpleExpr(ctx expression.BuildContext, node ast.ExprNode, opts ...expression.BuildOption) (expression.Expression, error) {
	intest.AssertNotNil(node)
	if node == nil {
		// This should never happen. Return error to make it easy to debug in case we have some unexpected bugs.
		return nil, errors.New("expression node should be present")
	}

	var options expression.BuildOptions
	for _, opt := range opts {
		opt(&options)
	}

	if options.InputSchema == nil && len(options.InputNames) > 0 {
		return nil, errors.New("InputSchema and InputNames should be specified at the same time")
	}

	if options.InputSchema != nil && len(options.InputSchema.Columns) != len(options.InputNames) {
		return nil, errors.New("InputSchema and InputNames should be the same length")
	}

	// assert all input db names are the same if specified
	intest.AssertFunc(func() bool {
		if len(options.InputNames) == 0 {
			return true
		}

		dbName := options.InputNames[0].DBName
		if options.SourceTableDB.L != "" {
			intest.Assert(dbName.L == options.SourceTableDB.L)
		}

		for _, name := range options.InputNames {
			intest.Assert(name.DBName.L == dbName.L)
		}
		return true
	})

	rewriter := &expressionRewriter{
		ctx:                 context.TODO(),
		sctx:                ctx,
		schema:              options.InputSchema,
		names:               options.InputNames,
		sourceTable:         options.SourceTable,
		allowBuildCastArray: options.AllowCastArray,
		deferredFunctions:   options.DeferredFunctions,
		asScalar:            true,
	}

	if options.DisableFold {
		rewriter.disableFoldCounter++
	}
	if tbl := options.SourceTable; tbl != nil && rewriter.schema == nil {
		cols, names, err := expression.ColumnInfos2ColumnsAndNames(ctx, options.SourceTableDB, tbl.Name, tbl.Cols(), tbl)
		if err != nil {
			return nil, err
		}
		intest.Assert(len(cols) == len(names))
		rewriter.schema = expression.NewSchema(cols...)
		rewriter.names = names
	}

	if rewriter.schema == nil {
		rewriter.schema = expression.NewSchema()
	}

	expr, _, err := rewriteExprNode(rewriter, node, rewriter.asScalar)
	if err != nil {
		return nil, err
	}

	if ft := options.TargetFieldType; ft != nil {
		expr = expression.BuildCastFunction(ctx, expr, ft.DeepCopy())
	}

	return expr, err
}

func (b *PlanBuilder) rewriteInsertOnDuplicateUpdate(ctx context.Context, exprNode ast.ExprNode, mockPlan base.LogicalPlan, insertPlan *physicalop.Insert, onDupMemo *onDuplicateExprMemo) (expression.Expression, error) {
	defer b.enterMaskedValueContext()()
	b.rewriterCounter++
	defer func() { b.rewriterCounter-- }()

	b.curClause = fieldList
	rewriter := b.getExpressionRewriter(ctx, mockPlan)
	// The rewriter maybe is obtained from "b.rewriterPool", "rewriter.err" is
	// not nil means certain previous procedure has not handled this error.
	// Here we give us one more chance to make a correct behavior by handling
	// this missed error.
	if rewriter.err != nil {
		return nil, rewriter.err
	}

	rewriter.planCtx.insertPlan = insertPlan
	rewriter.asScalar = true
	rewriter.allowBuildCastArray = b.allowBuildCastArray
	if onDupMemo != nil {
		onDupMemo.resetPerAssignmentState()
		onDupMemo.prepareAssignment(exprNode)
		rewriter.onDuplicateMemo = onDupMemo
		originalCtx := rewriter.sctx
		rewriter.sctx = onDupMemo.shared.WithContext(originalCtx)
		defer func() {
			rewriter.sctx = originalCtx
			rewriter.onDuplicateMemo = nil
			rewriter.onDuplicateMemoDisableDepth = 0
			onDupMemo.resetPerAssignmentState()
		}()
	}

	expr, _, err := rewriteExprNode(rewriter, exprNode, true)
	return expr, err
}

// rewrite function rewrites ast expr to expression.Expression.
// aggMapper maps ast.AggregateFuncExpr to the columns offset in p's output schema.
// asScalar means whether this expression must be treated as a scalar expression.
// And this function returns a result expression, a new plan that may have apply or semi-join.
func (b *PlanBuilder) rewrite(ctx context.Context, exprNode ast.ExprNode, p base.LogicalPlan,
	aggMapper map[*ast.AggregateFuncExpr]int, asScalar bool) (expression.Expression, base.LogicalPlan, error) {
	return b.rewriteWithPreprocess(ctx, exprNode, p, aggMapper, nil, asScalar, nil)
}

// rewriteWithPreprocess is for handling the situation that we need to adjust the input ast tree
// before really using its node in `expressionRewriter.Leave`. In that case, we first call
// er.preprocess(expr), which returns a new expr. Then we use the new expr in `Leave`.
func (b *PlanBuilder) rewriteWithPreprocess(
	ctx context.Context,
	exprNode ast.ExprNode,
	p base.LogicalPlan, aggMapper map[*ast.AggregateFuncExpr]int,
	windowMapper map[*ast.WindowFuncExpr]int,
	asScalar bool,
	preprocess func(ast.Node) ast.Node,
) (expression.Expression, base.LogicalPlan, error) {
	b.rewriterCounter++
	defer func() { b.rewriterCounter-- }()

	rewriter := b.getExpressionRewriter(ctx, p)
	// The rewriter maybe is obtained from "b.rewriterPool", "rewriter.err" is
	// not nil means certain previous procedure has not handled this error.
	// Here we give us one more chance to make a correct behavior by handling
	// this missed error.
	if rewriter.err != nil {
		return nil, nil, rewriter.err
	}

	rewriter.planCtx.aggrMap = aggMapper
	rewriter.planCtx.windowMap = windowMapper
	rewriter.asScalar = asScalar
	rewriter.allowBuildCastArray = b.allowBuildCastArray
	rewriter.preprocess = preprocess
	if b.curClause == fieldList && p != nil {
		var err error
		rewriter.preserveMaskingDependencies, err = b.maskingEnabled(ctx, p)
		if err != nil {
			return nil, nil, err
		}
	}

	return rewriteExprNode(rewriter, exprNode, asScalar)
}

// rewriterSchemaAndNames returns the schema and names an expression rewriter
// over p resolves column references against.
func rewriterSchemaAndNames(p base.LogicalPlan) (*expression.Schema, types.NameSlice) {
	switch x := p.(type) {
	case *logicalop.LogicalJoin:
		if x.FullSchema != nil {
			return x.FullSchema, x.FullNames
		}
	case *logicalop.LogicalApply:
		if x.FullSchema != nil {
			return x.FullSchema, x.FullNames
		}
	}
	return p.Schema(), p.OutputNames()
}

// onClauseJoinPlan returns the join whose ON condition is being rewritten when p
// is a join or a LATERAL apply. Both reject ON rewrites that change the plan.
func onClauseJoinPlan(p base.LogicalPlan) *logicalop.LogicalJoin {
	switch x := p.(type) {
	case *logicalop.LogicalJoin:
		return x
	case *logicalop.LogicalApply:
		return &x.LogicalJoin
	}
	return nil
}

// rewriterNames returns the names an expression rewriter over p resolves column
// references against.
func rewriterNames(p base.LogicalPlan) types.NameSlice {
	if p == nil {
		return nil
	}
	_, names := rewriterSchemaAndNames(p)
	return names
}

func (b *PlanBuilder) getExpressionRewriter(ctx context.Context, p base.LogicalPlan) (rewriter *expressionRewriter) {
	defer func() {
		if p != nil {
			rewriter.schema, rewriter.names = rewriterSchemaAndNames(p)
		}
	}()

	if len(b.rewriterPool) < b.rewriterCounter {
		rewriter = &expressionRewriter{
			sctx: b.ctx.GetExprCtx(), ctx: ctx,
			planCtx: &exprRewriterPlanCtx{plan: p, builder: b, curClause: b.curClause, rollExpand: b.currentBlockExpand, colNamesForLazilyPrivilegeCheck: make([]*ast.ColumnName, 0, 8)},
		}
		b.rewriterPool = append(b.rewriterPool, rewriter)
		return
	}

	rewriter = b.rewriterPool[b.rewriterCounter-1]
	rewriter.asScalar = false
	rewriter.preprocess = nil
	rewriter.disableFoldCounter = 0
	rewriter.preserveMaskingDependencies = false
	rewriter.tryFoldCounter = 0
	rewriter.ctxStack = rewriter.ctxStack[:0]
	rewriter.ctxNameStk = rewriter.ctxNameStk[:0]
	rewriter.ctx = ctx
	rewriter.err = nil
	rewriter.onDuplicateMemo = nil
	rewriter.onDuplicateMemoDisableDepth = 0
	rewriter.planCtx.plan = p
	rewriter.planCtx.curClause = b.curClause
	rewriter.planCtx.aggrMap = nil
	rewriter.planCtx.insertPlan = nil
	rewriter.planCtx.rollExpand = b.currentBlockExpand
	rewriter.planCtx.colNamesForLazilyPrivilegeCheck = make([]*ast.ColumnName, 0, 8)
	return
}

func rewriteExprNode(rewriter *expressionRewriter, exprNode ast.ExprNode, asScalar bool) (expression.Expression, base.LogicalPlan, error) {
	rewriter.isFilter = !asScalar
	planCtx := rewriter.planCtx
	// sourceTable is only used to build simple expression with one table
	// when planCtx is present, sourceTable should be nil.
	intest.Assert(planCtx == nil || rewriter.sourceTable == nil)
	if planCtx != nil && planCtx.plan != nil {
		curColLen := planCtx.plan.Schema().Len()
		defer func() {
			if planCtx.plan.Schema().Len() == curColLen && len(planCtx.plan.OutputNames()) == curColLen {
				// No column was added, so the names below would be an element-wise copy
				// of the current ones. Skip the copy: it is O(columns) per rewritten
				// expression, which is quadratic for SELECT * on a wide table.
				return
			}
			names := planCtx.plan.OutputNames().Shallow()[:curColLen]
			for i := curColLen; i < planCtx.plan.Schema().Len(); i++ {
				names = append(names, types.EmptyName)
			}
			// After rewriting finished, only old columns are visible.
			// e.g. select * from t where t.a in (select t1.a from t1);
			// The output columns before we enter the subquery are the columns from t.
			// But when we leave the subquery `t.a in (select t1.a from t1)`, we got a Apply operator
			// and the output columns become [t.*, t1.*]. But t1.* is used only inside the subquery. If there's another filter
			// which is also a subquery where t1 is involved. The name resolving will fail if we still expose the column from
			// the previous subquery.
			// So here we just reset the names to empty to avoid this situation.
			// TODO: implement ScalarSubQuery and resolve it during optimizing. In building phase, we will not change the plan's structure.
			planCtx.plan.SetOutputNames(names)
		}()
	}
	defer func() {
		if planCtx != nil && len(planCtx.colNamesForLazilyPrivilegeCheck) > 0 && planCtx.builder.checkColPriv != noCheckOption {
			planCtx.builder.appendColNamesToVisitInfo(planCtx.colNamesForLazilyPrivilegeCheck)
		}
	}()
	ast.Walk(exprNode, rewriter)
	if rewriter.err != nil {
		return nil, nil, errors.Trace(rewriter.err)
	}

	var plan base.LogicalPlan
	if planCtx != nil {
		plan = planCtx.plan
	}

	if !asScalar && len(rewriter.ctxStack) == 0 {
		return nil, plan, nil
	}
	if len(rewriter.ctxStack) != 1 {
		return nil, nil, errors.Errorf("context len %v is invalid", len(rewriter.ctxStack))
	}
	rewriter.err = expression.CheckArgsNotMultiColumnRow(rewriter.ctxStack[0])
	if rewriter.err != nil {
		return nil, nil, errors.Trace(rewriter.err)
	}
	return rewriter.ctxStack[0], plan, nil
}

type exprRewriterPlanCtx struct {
	plan    base.LogicalPlan
	builder *PlanBuilder

	// curClause tracks which part of the query is being processed
	curClause clauseCode

	aggrMap   map[*ast.AggregateFuncExpr]int
	windowMap map[*ast.WindowFuncExpr]int

	// insertPlan is only used to rewrite the expressions inside the assignment
	// of the "INSERT" statement.
	insertPlan *physicalop.Insert

	rollExpand *logicalop.LogicalExpand

	// colNamesForLazilyPrivilegeCheck pre-collects the visited columns during rewriting, These columns
	// will be added to PlanBuilder.visitInfo, and be later checked in CheckPrivilege after building plan.
	colNamesForLazilyPrivilegeCheck []*ast.ColumnName
}

type expressionRewriter struct {
	ctxStack   []expression.Expression
	ctxNameStk []*types.FieldName
	schema     *expression.Schema
	names      []*types.FieldName
	err        error

	sctx expression.BuildContext
	ctx  context.Context

	// asScalar indicates the return value must be a scalar value.
	// NOTE: This value can be changed during expression rewritten.
	asScalar bool
	// isFilter records whether the root expression is consumed as a filter.
	// Unlike asScalar, it stays unchanged during AST traversal.
	isFilter bool
	// allowBuildCastArray indicates whether allow cast(... as ... array).
	allowBuildCastArray bool
	// sourceTable is only used to build simple expression without all columns from a single table
	sourceTable *model.TableInfo

	// preprocess is called for every ast.Node in Leave.
	preprocess func(ast.Node) ast.Node

	// disableFoldCounter controls fold-disabled scope. If > 0, rewriter will NOT do constant folding.
	// Typically, during visiting AST, while entering the scope(disable), the counter will +1; while
	// leaving the scope(enable again), the counter will -1.
	// NOTE: This value can be changed during expression rewritten.
	disableFoldCounter int
	// Preserve column dependencies in result expressions until policies have
	// been substituted, since a policy can change a NOT NULL column to NULL.
	preserveMaskingDependencies bool
	tryFoldCounter              int
	deferredFunctions           map[string]struct{}

	astNodeStack []ast.Node

	planCtx                     *exprRewriterPlanCtx
	onDuplicateMemo             *onDuplicateExprMemo
	onDuplicateMemoDisableDepth int
}

// onDuplicateExprMemo caches rewritten expression subtrees across ON DUPLICATE KEY UPDATE assignments.
type onDuplicateExprMemo struct {
	// cache maps an AST subtree key to the expression produced by the expression rewriter.
	cache map[onDuplicateMemoKey]expression.Expression
	// shared includes cached nodes and their children, including implicit casts.
	shared expression.SharedExpressions
	// frames mirrors the AST visitor stack and carries memo state from Enter to Leave.
	frames     []onDuplicateMemoFrame
	keyBuilder onDuplicateExprKeyBuilder

	// keyableNodes contains subtrees that are worth building keys for in the current assignment.
	keyableNodes map[ast.Node]struct{}
	// depthFrames is a temporary stack used by prepareAssignment to track subtree depths and eligibility.
	depthFrames []onDuplicateExprDepthFrame
}

const maxOnDuplicateExprReuseKeyDepth = 16

type onDuplicateMemoKey struct {
	expr string
	// Ordinary folding can retain warnings that try-folding suppresses.
	tryFold bool
}

type onDuplicateMemoFrame struct {
	// key is the memo key for the current node if valid is true.
	key onDuplicateMemoKey
	// stackLen records ctxStack length before entering the node, so Leave can validate the rewrite result.
	stackLen int
	// warnCount is recorded before rewriting children, so warnings also prevent caching ancestors.
	warnCount int
	// hit means the current node has already been rewritten and pushed from cache in Enter.
	hit bool
	// valid means the current node has a usable memo key and can populate cache after Leave.
	valid bool
	// disableMemo marks nodes such as SetCollationExpr that disable memo for their whole subtree.
	disableMemo bool
}

type onDuplicateExprDepthFrame struct {
	// maxChildDepth tracks the largest child expression depth while walking bottom-up.
	maxChildDepth int
	// An ineligible child also prevents restoring a key for any ancestor.
	unreusable bool
}

func newOnDuplicateExprMemo() *onDuplicateExprMemo {
	return &onDuplicateExprMemo{
		cache:        make(map[onDuplicateMemoKey]expression.Expression),
		shared:       make(expression.SharedExpressions),
		keyableNodes: make(map[ast.Node]struct{}),
	}
}

func (m *onDuplicateExprMemo) resetPerAssignmentState() {
	m.frames = m.frames[:0]
	m.depthFrames = m.depthFrames[:0]
	clear(m.keyableNodes)
}

func (m *onDuplicateExprMemo) prepareAssignment(expr ast.ExprNode) {
	if expr == nil {
		return
	}
	preparer := onDuplicateExprReusePreparer{memo: m}
	expr.Accept(&preparer)
	m.depthFrames = m.depthFrames[:0]
}

type onDuplicateExprReusePreparer struct {
	memo *onDuplicateExprMemo
}

func (p *onDuplicateExprReusePreparer) Enter(in ast.Node) (ast.Node, bool) {
	p.memo.depthFrames = append(p.memo.depthFrames, onDuplicateExprDepthFrame{})
	return in, false
}

func (p *onDuplicateExprReusePreparer) Leave(in ast.Node) (ast.Node, bool) {
	frame := p.memo.depthFrames[len(p.memo.depthFrames)-1]
	p.memo.depthFrames = p.memo.depthFrames[:len(p.memo.depthFrames)-1]
	if call, ok := in.(*ast.FuncCallExpr); ok && (call.Schema.L != "" ||
		!expression.IsFunctionSafeToReuse(call.FnName.L) || !isOnDuplicateFuncCallSafeToRestore(call)) {
		frame.unreusable = true
	}

	// Reject large literals before Restore allocates an escaped copy at each level.
	if value, ok := in.(*driver.ValueExpr); ok && len(value.GetBytes()) > maxOnDuplicateExprKeyBytes {
		frame.unreusable = true
	}

	depth := frame.maxChildDepth
	if _, ok := in.(ast.ExprNode); ok {
		depth++
	}
	if depth > maxOnDuplicateExprReuseKeyDepth+1 {
		depth = maxOnDuplicateExprReuseKeyDepth + 1
	}
	if !frame.unreusable && depth <= maxOnDuplicateExprReuseKeyDepth && isOnDuplicateFunctionLikeExprNode(in) {
		p.memo.keyableNodes[in] = struct{}{}
	}
	if len(p.memo.depthFrames) > 0 {
		parentFrame := &p.memo.depthFrames[len(p.memo.depthFrames)-1]
		if depth > parentFrame.maxChildDepth {
			parentFrame.maxChildDepth = depth
		}
		parentFrame.unreusable = parentFrame.unreusable || frame.unreusable
	}
	return in, true
}

func (m *onDuplicateExprMemo) pushFrame(frame onDuplicateMemoFrame) {
	m.frames = append(m.frames, frame)
}

func (m *onDuplicateExprMemo) popFrame() onDuplicateMemoFrame {
	frame := m.frames[len(m.frames)-1]
	m.frames = m.frames[:len(m.frames)-1]
	return frame
}

func (m *onDuplicateExprMemo) buildKey(node ast.Node) (string, bool) {
	exprNode, ok := node.(ast.ExprNode)
	if !ok {
		return "", false
	}
	if _, ok := m.keyableNodes[node]; !ok {
		return "", false
	}
	switch v := node.(type) {
	case *driver.ParamMarkerExpr:
		return "", false
	case *ast.SubqueryExpr, *ast.CompareSubqueryExpr, *ast.ExistsSubqueryExpr, *ast.AggregateFuncExpr,
		*ast.WindowFuncExpr, *ast.VariableExpr:
		return "", false
	case *ast.PatternInExpr:
		if v.Sel != nil {
			return "", false
		}
	}
	const unsafeFlags = ast.FlagHasSubquery | ast.FlagHasAggregateFunc | ast.FlagHasWindowFunc |
		ast.FlagHasVariable | ast.FlagHasParamMarker | ast.FlagHasDefault
	if exprNode.GetFlag()&unsafeFlags != 0 {
		return "", false
	}
	return m.keyBuilder.build(node)
}

func (er *expressionRewriter) ctxStackLen() int {
	return len(er.ctxStack)
}

func (er *expressionRewriter) ctxStackPop(num int) {
	l := er.ctxStackLen()
	er.ctxStack = er.ctxStack[:l-num]
	er.ctxNameStk = er.ctxNameStk[:l-num]
}

func (er *expressionRewriter) ctxStackAppend(col expression.Expression, name *types.FieldName) {
	er.ctxStack = append(er.ctxStack, col)
	er.ctxNameStk = append(er.ctxNameStk, name)
}

// constructBinaryOpFunction converts binary operator functions
/*
	The algorithm is as follows:
	1. If the length of the two sides of the expression is 1, return l op r directly.
    2. If the length of the two sides of the expression is not equal, return an error.
	3. If the operator is EQ, NE, or NullEQ, converts (a0,a1,a2) op (b0,b1,b2) to (a0 op b0) and (a1 op b1) and (a2 op b2)
	4. If the operator is not EQ, NE, or NullEQ,
            converts (a0,a1,a2) op (b0,b1,b2) to (a0 > b0) or (a0 = b0 and a1 > b1) or (a0 = b0 and a1 = b1 and a2 op b2)
	   Especially, op is GE or LE, the prefix element will be converted to > or <.
            converts (a0,a1,a2) >= (b0,b1,b2) to (a0 > b0) or (a0 = b0 and a1 > b1) or (a0 = b0 and a1 = b1 and a2 >= b2)
       The only different between >= and > is that >= additional include the (x,y,z) = (a,b,c).
*/
func (er *expressionRewriter) constructBinaryOpFunction(l expression.Expression, r expression.Expression, op string) (expression.Expression, error) {
	lLen, rLen := expression.GetRowLen(l), expression.GetRowLen(r)
	if lLen == 1 && rLen == 1 {
		return er.newFunction(op, types.NewFieldType(mysql.TypeTiny), l, r)
	} else if rLen != lLen {
		return nil, expression.ErrOperandColumns.GenWithStackByArgs(lLen)
	}
	switch op {
	case ast.EQ, ast.NE, ast.NullEQ:
		funcs := make([]expression.Expression, lLen)
		for i := range lLen {
			var err error
			funcs[i], err = er.constructBinaryOpFunction(expression.GetFuncArg(l, i), expression.GetFuncArg(r, i), op)
			if err != nil {
				return nil, err
			}
		}
		if op == ast.NE {
			return expression.ComposeDNFCondition(er.sctx, funcs...), nil
		}
		return expression.ComposeCNFCondition(er.sctx, funcs...), nil
	default:
		/*
				The algorithm is as follows:
				1. Iterate over i left columns and construct his own CNF for each left column.
			        1.1 Iterate over j (every i-1 columns) to l[j]=r[j]
			        1.2 Build current i column with op to l[i] op r[i]
			        1.3 Combine 1.1 and 1.2 predicates with AND operator
				2. Combine every i CNF with OR operator.
		*/
		resultDNFList := make([]expression.Expression, 0, lLen)
		// Step 1
		for i := range lLen {
			exprList := make([]expression.Expression, 0, i+1)
			// Step 1.1 build prefix equal conditions
			// (l[0], ... , l[i-1], ...) op (r[0], ... , r[i-1], ...) should be convert to
			// l[0] = r[0] and l[1] = r[1] and ... and l[i-1] = r[i-1]
			for j := range i {
				jExpr, err := er.constructBinaryOpFunction(expression.GetFuncArg(l, j), expression.GetFuncArg(r, j), ast.EQ)
				if err != nil {
					return nil, err
				}
				exprList = append(exprList, jExpr)
			}

			// Especially, op is GE or LE, the prefix element will be converted to > or <.
			degeneratedOp := op
			if i < lLen-1 {
				switch op {
				case ast.GE:
					degeneratedOp = ast.GT
				case ast.LE:
					degeneratedOp = ast.LT
				}
			}
			// Step 1.2
			currentIndexExpr, err := er.constructBinaryOpFunction(expression.GetFuncArg(l, i), expression.GetFuncArg(r, i), degeneratedOp)
			if err != nil {
				return nil, err
			}
			exprList = append(exprList, currentIndexExpr)
			// Step 1.3
			currentExpr := expression.ComposeCNFCondition(er.sctx, exprList...)
			resultDNFList = append(resultDNFList, currentExpr)
		}
		// Step 2
		return expression.ComposeDNFCondition(er.sctx, resultDNFList...), nil
	}
}

// buildSubquery translates the subquery ast to plan.
// Subquery related hints are returned through hintFlags. Please see comments around HintFlagSemiJoinRewrite and PlanBuilder.subQueryHintFlags for details.
func (er *expressionRewriter) buildSubquery(ctx context.Context, planCtx *exprRewriterPlanCtx, subq *ast.SubqueryExpr, subqueryCtx subQueryCtx) (np base.LogicalPlan, hintFlags uint64, err error) {
	intest.AssertNotNil(planCtx)
	b := planCtx.builder
	b.maskingOuterPlans = append(b.maskingOuterPlans, planCtx.plan)
	defer func() { b.maskingOuterPlans = b.maskingOuterPlans[:len(b.maskingOuterPlans)-1] }()
	// The inner query block is not a value context of the outer statement.
	// Scalar callers decide before this call whether to mask their own result.
	savedValueCtx := b.maskScalarSubqueryValue
	b.maskScalarSubqueryValue = 0
	defer func() { b.maskScalarSubqueryValue = savedValueCtx }()
	// Nor is it a key of the window whose items are being rewritten.
	savedWindowKey := b.rewritingWindowKey
	b.rewritingWindowKey = false
	defer func() { b.rewritingWindowKey = savedWindowKey }()
	// UPDATE and DELETE only compare or sort by the subqueries outside their
	// assignments, so the fields of these, and of the query blocks whose fields
	// make up their fields, are not results.
	useClause := b.curClause
	if b.scalarSubqueryClause != unknowClause {
		useClause = b.scalarSubqueryClause
	}
	savedComparedSubquery := b.comparedSubquery
	b.comparedSubquery = (b.inUpdateStmt || b.inDeleteStmt) && savedValueCtx == 0 && (useClause != fieldList || savedComparedSubquery)
	defer func() { b.comparedSubquery = savedComparedSubquery }()
	// Its own clauses decide how the scalar subqueries inside it are used.
	defer b.enterScalarSubqueryClause(unknowClause)()
	if er.schema != nil {
		outerSchema := er.schema.Clone()
		b.outerSchemas = append(b.outerSchemas, outerSchema)
		b.outerNames = append(b.outerNames, er.names)
		b.outerBlockExpand = append(b.outerBlockExpand, b.currentBlockExpand)
		// set it to nil, otherwise, inner qb will use outer expand meta to rewrite expressions.
		b.currentBlockExpand = nil
		defer func() {
			b.outerSchemas = b.outerSchemas[0 : len(b.outerSchemas)-1]
			b.outerNames = b.outerNames[0 : len(b.outerNames)-1]
			b.currentBlockExpand = b.outerBlockExpand[len(b.outerBlockExpand)-1]
			b.outerBlockExpand = b.outerBlockExpand[0 : len(b.outerBlockExpand)-1]
		}()
	}
	// Store the old value before we enter the subquery and reset they to default value.
	oldSubQCtx := b.subQueryCtx
	b.subQueryCtx = subqueryCtx
	oldHintFlags := b.subQueryHintFlags
	b.subQueryHintFlags = 0
	outerWindowSpecs := b.windowSpecs
	defer func() {
		b.windowSpecs = outerWindowSpecs
		b.subQueryCtx = oldSubQCtx
		b.subQueryHintFlags = oldHintFlags
	}()

	// The subquery's clauses must not replace the clause of the outer
	// expression: the fields after it are still built for the outer clause.
	outerClause := b.curClause
	np, err = b.buildResultSetNode(ctx, subq.Query, false)
	b.curClause = outerClause
	if err != nil {
		return nil, 0, err
	}
	restrictOp := ast.MaskingPolicyRestrictOpNone
	// Every subquery of an UPDATE or DELETE statement is a SELECT source of the
	// write, whichever clause holds it: one in JOIN ON or ORDER BY decides the
	// written rows as much as one in WHERE, and may be evaluated right here.
	if b.inUpdateStmt {
		restrictOp = ast.MaskingPolicyRestrictOpUpdateSelect
	} else if b.inDeleteStmt {
		restrictOp = ast.MaskingPolicyRestrictOpDeleteSelect
	}
	if restrictOp != ast.MaskingPolicyRestrictOpNone {
		if err = b.checkMaskingPolicyRestrictOnSelectPlan(ctx, np, restrictOp); err != nil {
			return nil, 0, err
		}
	}
	hintFlags = b.subQueryHintFlags
	// Pop the handle map generated by the subquery.
	b.handleHelper.popMap()
	return np, hintFlags, nil
}

func (er *expressionRewriter) requirePlanCtx(inNode ast.Node, detail string) (ctx *exprRewriterPlanCtx, err error) {
	if ctx = er.planCtx; ctx == nil {
		if detail != "" {
			detail = ", " + detail
		}
		err = errors.Errorf("planCtx is required when rewriting node: '%T'%s", inNode, detail)
	}
	return
}

// Enter implements InPlaceVisitor interface.
func (er *expressionRewriter) Enter(inNode ast.Node) bool {
	er.astNodeStack = append(er.astNodeStack, inNode)
	if er.onDuplicateMemo != nil {
		frame := onDuplicateMemoFrame{stackLen: er.ctxStackLen()}
		switch node := inNode.(type) {
		case *ast.SetCollationExpr:
			// SetCollationExpr is produced by expressions like `expr COLLATE utf8mb4_bin`.
			// Its Leave mutates or wraps the rewritten child expression with explicit collation and
			// coercibility. If assignments such as `(if(...) COLLATE utf8mb4_bin)` and
			// `(if(...) COLLATE utf8mb4_general_ci)` shared the same cached inner `if(...)`, one
			// assignment could overwrite the other's FieldType collation. Disable memo for the
			// whole COLLATE subtree so those side effects stay local to each assignment.
			frame.disableMemo = true
		case *ast.FuncCallExpr:
			// Children must be rewritten with this scope's folding rules.
			_, frame.disableMemo = expression.DisableFoldFunctions[node.FnName.L]
		case *ast.CaseExpr:
			_, frame.disableMemo = expression.DisableFoldFunctions[ast.Case]
		}
		if frame.disableMemo {
			er.onDuplicateMemoDisableDepth++
		}
		if er.onDuplicateMemoDisableDepth == 0 {
			key, ok := er.onDuplicateMemo.buildKey(inNode)
			if !ok {
				er.onDuplicateMemo.pushFrame(frame)
				return er.enterWithoutOnDuplicateMemo(inNode)
			}
			frame.valid = true
			frame.key = onDuplicateMemoKey{expr: key, tryFold: er.tryFoldCounter > 0}
			if expr, ok := er.onDuplicateMemo.cache[frame.key]; ok {
				frame.hit = true
				er.ctxStackAppend(expr, types.EmptyName)
				er.onDuplicateMemo.pushFrame(frame)
				return true
			}
			frame.warnCount = er.sctx.GetEvalCtx().WarningCount()
		}
		er.onDuplicateMemo.pushFrame(frame)
	}

	return er.enterWithoutOnDuplicateMemo(inNode)
}

func (er *expressionRewriter) enterWithoutOnDuplicateMemo(inNode ast.Node) bool {
	enterWithPlanCtx := func(fn func(*exprRewriterPlanCtx) bool) bool {
		planCtx, err := er.requirePlanCtx(inNode, "")
		if err != nil {
			er.err = err
			return true
		}
		return fn(planCtx)
	}

	switch v := inNode.(type) {
	case *ast.AggregateFuncExpr:
		return enterWithPlanCtx(func(planCtx *exprRewriterPlanCtx) bool {
			index, ok := -1, false
			if planCtx.aggrMap != nil {
				index, ok = planCtx.aggrMap[v]
			}
			if ok {
				// index < 0 indicates this is a correlated aggregate belonging to outer query,
				// for which a correlated column will be created later, so we append a null constant
				// as a temporary result expression.
				if index < 0 {
					er.ctxStackAppend(expression.NewNull(), types.EmptyName)
				} else {
					// index >= 0 indicates this is a regular aggregate column
					er.ctxStackAppend(er.schema.Columns[index], er.names[index])
				}
				return true
			}
			// replace correlated aggregate in sub-query with its corresponding correlated column
			if col, ok := planCtx.builder.correlatedAggMapper[v]; ok {
				er.ctxStackAppend(col, types.EmptyName)
				return true
			}
			er.err = plannererrors.ErrInvalidGroupFuncUse
			return true
		})
	case *ast.ColumnNameExpr:
		if planCtx := er.planCtx; planCtx != nil {
			if index, ok := planCtx.builder.colMapper[v]; ok {
				er.ctxStackAppend(er.schema.Columns[index], er.names[index])
				return true
			}
		}
	case *ast.CompareSubqueryExpr:
		return enterWithPlanCtx(func(planCtx *exprRewriterPlanCtx) bool {
			return er.handleCompareSubquery(er.ctx, planCtx, v)
		})
	case *ast.ExistsSubqueryExpr:
		return enterWithPlanCtx(func(planCtx *exprRewriterPlanCtx) bool {
			return er.handleExistSubquery(er.ctx, planCtx, v)
		})
	case *ast.PatternInExpr:
		if v.Sel != nil {
			return enterWithPlanCtx(func(planCtx *exprRewriterPlanCtx) bool {
				return er.handleInSubquery(er.ctx, planCtx, v)
			})
		}
		if len(v.List) != 1 {
			// IN-list operands are scalar expression children. A nested IN-subquery on the left
			// must therefore append its boolean result for this parent IN expression.
			er.asScalar = true
			return false
		}
		// For 10 in ((select * from t)), the parser won't set v.Sel.
		// So we must process this case here.
		x := v.List[0]
		for {
			switch y := x.(type) {
			case *ast.SubqueryExpr:
				v.Sel = y
				return enterWithPlanCtx(func(planCtx *exprRewriterPlanCtx) bool {
					return er.handleInSubquery(er.ctx, planCtx, v)
				})
			case *ast.ParenthesesExpr:
				x = y.Expr
			default:
				// Expect its left and right child to be a scalar value.
				er.asScalar = true
				return false
			}
		}
	case *ast.SubqueryExpr:
		return enterWithPlanCtx(func(planCtx *exprRewriterPlanCtx) bool {
			return er.handleScalarSubquery(er.ctx, planCtx, v)
		})
	case *ast.ParenthesesExpr:
	case *ast.ValuesExpr:
		return enterWithPlanCtx(func(planCtx *exprRewriterPlanCtx) bool {
			schema, names := er.schema, er.names
			// NOTE: "er.insertPlan != nil" means that we are rewriting the
			// expressions inside the assignment of "INSERT" statement. we have to
			// use the "tableSchema" of that "insertPlan".
			if planCtx.insertPlan != nil {
				schema = planCtx.insertPlan.TableSchema
				names = planCtx.insertPlan.TableColNames
			}
			idx, err := expression.FindFieldName(names, v.Column.Name)
			if err != nil {
				er.err = err
				return false
			}
			if idx < 0 {
				er.err = plannererrors.ErrUnknownColumn.GenWithStackByArgs(v.Column.Name.OrigColName(), "field list")
				return false
			}
			col := schema.Columns[idx]
			er.ctxStackAppend(expression.NewValuesFunc(er.sctx, col.Index, col.RetType), types.EmptyName)
			return true
		})
	case *ast.WindowFuncExpr:
		return enterWithPlanCtx(func(planCtx *exprRewriterPlanCtx) bool {
			intest.AssertNotNil(planCtx)
			index, ok := -1, false
			if planCtx.windowMap != nil {
				index, ok = planCtx.windowMap[v]
			}
			if !ok {
				er.err = plannererrors.ErrWindowInvalidWindowFuncUse.GenWithStackByArgs(strings.ToLower(v.Name))
				return true
			}
			er.ctxStackAppend(er.schema.Columns[index], er.names[index])
			return true
		})
	case *ast.VariableExpr:
		er.asScalar = true
		er.enterMaskingStateWrite(v, 1)
		// A rebuild can repeat a user variable assignment or read the value it left behind.
		if er.planCtx != nil && !v.IsSystem {
			er.planCtx.builder.ctx.GetSessionVars().StmtCtx.SkipAlternativeLogicalPlans = true
		}
	case *ast.FuncCallExpr:
		er.asScalar = true
		er.enterMaskingStateWrite(v, 1)
		// A scalar subquery can call NEXTVAL() during planning. Rebuilding for
		// a different predicate would advance the sequence again.
		if er.planCtx != nil {
			vars := er.planCtx.builder.ctx.GetSessionVars()
			if vars.EnableAlternativeLogicalPlans && !vars.StmtCtx.SkipAlternativeLogicalPlans &&
				!expression.IsFunctionSafeToReuse(v.FnName.L) {
				vars.StmtCtx.SkipAlternativeLogicalPlans = true
			}
		}
		if _, ok := expression.DisableFoldFunctions[v.FnName.L]; ok {
			er.disableFoldCounter++
		}
		if _, ok := expression.TryFoldFunctions[v.FnName.L]; ok {
			er.tryFoldCounter++
		}
	case *ast.CaseExpr:
		er.asScalar = true
		if _, ok := expression.DisableFoldFunctions["case"]; ok {
			er.disableFoldCounter++
		}
		if _, ok := expression.TryFoldFunctions["case"]; ok {
			er.tryFoldCounter++
		}
	case *ast.BinaryOperationExpr:
		er.asScalar = true
		if v.Op == opcode.LogicAnd || v.Op == opcode.LogicOr {
			er.tryFoldCounter++
		}
	case *ast.SetCollationExpr:
		// Do nothing
	default:
		er.asScalar = true
	}
	return false
}

// canTreatInSubqueryAsExistsForFilter reports whether the IN subquery is in a WHERE/HAVING boolean chain
// composed only of AND/OR and parentheses, so it can be treated like EXISTS for filter context.
func (er *expressionRewriter) canTreatInSubqueryAsExistsForFilter(planCtx *exprRewriterPlanCtx) bool {
	// curClause may still refer to a preceding WHERE when rewriting scalar roots,
	// such as aggregate arguments, whose parents are absent from astNodeStack.
	if !er.isFilter || planCtx == nil {
		return false
	}
	if planCtx.curClause != whereClause && planCtx.curClause != havingClause {
		return false
	}
	if len(er.astNodeStack) == 0 {
		return false
	}
	for i := len(er.astNodeStack) - 2; i >= 0; i-- {
		switch n := er.astNodeStack[i].(type) {
		case *ast.ParenthesesExpr:
		case *ast.BinaryOperationExpr:
			if n.Op != opcode.LogicAnd && n.Op != opcode.LogicOr {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// inDirectMatchBooleanContext reports whether the MATCH...AGAINST currently
// being rewritten sits in a position where its boolean (0/1) result is
// directly consumed as a predicate — i.e. every ancestor up to the WHERE /
// HAVING / JOIN ON root is one of: parentheses, AND, OR, or NOT.
//
// Any other ancestor (comparison `= 0` / `> 0.5`, `IS NULL`, CASE, arithmetic,
// XOR, scalar function, etc.) means MATCH is being used as a scalar relevance
// score, where the LIKE rewrite's 0/1 output would diverge from the native
// float score and silently produce wrong rows. In those positions the
// rewriter must fall through to the native FTSMysqlMatchAgainst builtin,
// which preserves the relevance-score semantics (and errors at execution if
// no FTS index is available — the same behavior the user would see with
// alternative logical plans disabled).
func (er *expressionRewriter) inDirectMatchBooleanContext() bool {
	if er.planCtx == nil {
		return false
	}
	switch er.planCtx.builder.curClause {
	case whereClause, havingClause, onClause:
	default:
		return false
	}
	if len(er.astNodeStack) == 0 {
		return false
	}
	for i := len(er.astNodeStack) - 2; i >= 0; i-- {
		switch n := er.astNodeStack[i].(type) {
		case *ast.ParenthesesExpr:
		case *ast.BinaryOperationExpr:
			if n.Op != opcode.LogicAnd && n.Op != opcode.LogicOr {
				return false
			}
		case *ast.UnaryOperationExpr:
			if n.Op != opcode.Not && n.Op != opcode.Not2 {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// matchHasLikeFallbackRescue reports whether matchAgainstToBuiltin is being
// invoked in a position where the alt-rounds driver will discard the produced
// plan and rebuild via the fts-like-fallback round. It is used by the modifier
// guard in matchAgainstToBuiltin to allow native emission of a non-default
// modifier when round 1's plan is destined for discard anyway. The rescue
// conditions mirror the ones in matchAgainstToExpression that trigger
// MarkNonViableFTSMatch — alternative logical plans enabled AND a direct
// boolean predicate context.
func (er *expressionRewriter) matchHasLikeFallbackRescue() bool {
	if er.planCtx == nil || er.planCtx.builder == nil || er.planCtx.builder.ctx == nil {
		return false
	}
	if !er.planCtx.builder.ctx.GetSessionVars().EnableAlternativeLogicalPlans {
		return false
	}
	return er.inDirectMatchBooleanContext()
}

func (er *expressionRewriter) buildSemiApplyFromEqualSubq(np base.LogicalPlan, planCtx *exprRewriterPlanCtx, l, r expression.Expression, not, markNoDecorrelate bool) {
	intest.AssertNotNil(planCtx)
	if er.asScalar || not {
		if expression.GetRowLen(r) == 1 {
			rCol := r.(*expression.Column)
			// If both input columns of `!= all / = any` expression are not null, we can treat the expression
			// as normal column equal condition.
			if !expression.ExprNotNull(er.sctx.GetEvalCtx(), l) || !expression.ExprNotNull(er.sctx.GetEvalCtx(), rCol) {
				rColCopy := *rCol
				rColCopy.InOperand = true
				r = &rColCopy
				l = expression.SetExprColumnInOperand(l)
			}
		} else {
			rowFunc := r.(*expression.ScalarFunction)
			rargs := rowFunc.GetArgs()
			args := make([]expression.Expression, 0, len(rargs))
			modified := false
			for i, rarg := range rargs {
				larg := expression.GetFuncArg(l, i)
				if !expression.ExprNotNull(er.sctx.GetEvalCtx(), larg) || !expression.ExprNotNull(er.sctx.GetEvalCtx(), rarg) {
					rCol := rarg.(*expression.Column)
					rColCopy := *rCol
					rColCopy.InOperand = true
					rarg = &rColCopy
					modified = true
				}
				args = append(args, rarg)
			}
			if modified {
				r, er.err = er.newFunction(ast.RowFunc, args[0].GetType(er.sctx.GetEvalCtx()), args...)
				if er.err != nil {
					return
				}
				l = expression.SetExprColumnInOperand(l)
			}
		}
	}
	var condition expression.Expression
	condition, er.err = er.constructBinaryOpFunction(l, r, ast.EQ)
	if er.err != nil {
		return
	}
	planCtx.plan, er.err = planCtx.builder.buildSemiApply(planCtx.plan, np, []expression.Expression{condition}, er.asScalar, not, false, markNoDecorrelate)
}

func (er *expressionRewriter) handleCompareSubquery(ctx context.Context, planCtx *exprRewriterPlanCtx, v *ast.CompareSubqueryExpr) bool {
	intest.AssertNotNil(planCtx)
	b := planCtx.builder
	ci := b.prepareCTECheckForSubQuery()
	defer resetCTECheckForSubQuery(ci)
	asScalar := er.asScalar
	er.asScalar = true
	ast.Walk(v.L, er)
	if er.err != nil {
		return true
	}
	lexpr := er.ctxStack[len(er.ctxStack)-1]
	er.asScalar = asScalar
	subq, ok := v.R.(*ast.SubqueryExpr)
	if !ok {
		er.err = errors.Errorf("Unknown compare type %T", v.R)
		return true
	}
	np, hintFlags, err := er.buildSubquery(ctx, planCtx, subq, handlingCompareSubquery)
	if err != nil {
		er.err = err
		return true
	}
	if np, err = er.maskSubqueryResult(ctx, planCtx, np); err != nil {
		er.err = err
		return true
	}
	corCols := coreusage.ExtractCorColumnsBySchema4LogicalPlan(np, planCtx.plan.Schema())
	noDecorrelate := isNoDecorrelate(planCtx, corCols, hintFlags, handlingCompareSubquery)

	// Only (a,b,c) = any (...) and (a,b,c) != all (...) can use row expression.
	canMultiCol := (!v.All && v.Op == opcode.EQ) || (v.All && v.Op == opcode.NE)
	if !canMultiCol && (expression.GetRowLen(lexpr) != 1 || np.Schema().Len() != 1) {
		er.err = expression.ErrOperandColumns.GenWithStackByArgs(1)
		return true
	}
	lLen := expression.GetRowLen(lexpr)
	if lLen != np.Schema().Len() {
		er.err = expression.ErrOperandColumns.GenWithStackByArgs(lLen)
		return true
	}
	var rexpr expression.Expression
	if np.Schema().Len() == 1 {
		rexpr = np.Schema().Columns[0]
	} else {
		args := make([]expression.Expression, 0, np.Schema().Len())
		for _, col := range np.Schema().Columns {
			args = append(args, col)
		}
		rexpr, er.err = er.newFunction(ast.RowFunc, args[0].GetType(er.sctx.GetEvalCtx()), args...)
		if er.err != nil {
			return true
		}
	}

	// Lexpr cannot compare with rexpr by different collate
	opString := new(strings.Builder)
	v.Op.Format(opString)
	_, er.err = expression.CheckAndDeriveCollationFromExprs(er.sctx, opString.String(), types.ETInt, lexpr, rexpr)
	if er.err != nil {
		return true
	}

	switch v.Op {
	// Only EQ, NE and NullEQ can be composed with and.
	case opcode.EQ, opcode.NE, opcode.NullEQ:
		if v.Op == opcode.EQ {
			if v.All {
				er.handleEQAll(planCtx, lexpr, rexpr, np, noDecorrelate)
			} else {
				// `a = any(subq)` will be rewriten as `a in (subq)`.
				er.asScalar = true
				er.buildSemiApplyFromEqualSubq(np, planCtx, lexpr, rexpr, false, noDecorrelate)
				if er.err != nil {
					return true
				}
			}
		} else if v.Op == opcode.NE {
			if v.All {
				// `a != all(subq)` will be rewriten as `a not in (subq)`.
				er.asScalar = true
				er.buildSemiApplyFromEqualSubq(np, planCtx, lexpr, rexpr, true, noDecorrelate)
				if er.err != nil {
					return true
				}
			} else {
				er.handleNEAny(planCtx, lexpr, rexpr, np, noDecorrelate)
			}
		} else {
			// TODO: Support this in future.
			er.err = errors.New("We don't support <=> all or <=> any now")
			return true
		}
	default:
		// When < all or > any , the agg function should use min.
		useMin := ((v.Op == opcode.LT || v.Op == opcode.LE) && v.All) || ((v.Op == opcode.GT || v.Op == opcode.GE) && !v.All)
		er.handleOtherComparableSubq(planCtx, lexpr, rexpr, np, useMin, v.Op.String(), v.All, noDecorrelate)
	}
	er.ctxStackPop(1)
	if er.asScalar {
		// The parent expression only use the last column in schema, which represents whether the condition is matched.
		col := planCtx.plan.Schema().Columns[planCtx.plan.Schema().Len()-1]
		er.ctxStackAppend(col, planCtx.plan.OutputNames()[planCtx.plan.Schema().Len()-1])
	}
	return true
}

// handleOtherComparableSubq handles the queries like < any, < max, etc. For example, if the query is t.id < any (select s.id from s),
// it will be rewrote to t.id < (select max(s.id) from s).
func (er *expressionRewriter) handleOtherComparableSubq(planCtx *exprRewriterPlanCtx, lexpr, rexpr expression.Expression, np base.LogicalPlan, useMin bool, cmpFunc string, all, markNoDecorrelate bool) {
	intest.AssertNotNil(planCtx)
	plan4Agg := logicalop.LogicalAggregation{}.Init(planCtx.builder.ctx, planCtx.builder.getSelectOffset())
	if hintinfo := planCtx.builder.TableHints(); hintinfo != nil {
		plan4Agg.PreferAggType = hintinfo.PreferAggType
		plan4Agg.PreferAggToCop = hintinfo.PreferAggToCop
	}
	plan4Agg.SetChildren(np)

	// Create a "max" or "min" aggregation.
	funcName := ast.AggFuncMax
	if useMin {
		funcName = ast.AggFuncMin
	}
	funcMaxOrMin, err := aggregation.NewAggFuncDesc(planCtx.builder.ctx.GetExprCtx(), funcName, []expression.Expression{rexpr}, false)
	if err != nil {
		er.err = err
		return
	}

	// Create a column and append it to the schema of that aggregation.
	colMaxOrMin := &expression.Column{
		UniqueID: planCtx.builder.ctx.GetSessionVars().AllocPlanColumnID(),
		RetType:  funcMaxOrMin.RetTp,
	}
	colMaxOrMin.SetCoercibility(rexpr.Coercibility())
	schema := expression.NewSchema(colMaxOrMin)

	plan4Agg.SetOutputNames(append(plan4Agg.OutputNames(), types.EmptyName))
	plan4Agg.SetSchema(schema)
	plan4Agg.AggFuncs = []*aggregation.AggFuncDesc{funcMaxOrMin}

	cond := expression.NewFunctionInternal(er.sctx, cmpFunc, types.NewFieldType(mysql.TypeTiny), lexpr, colMaxOrMin)
	er.buildQuantifierPlan(planCtx, plan4Agg, cond, lexpr, rexpr, all, markNoDecorrelate)
}

// buildQuantifierPlan adds extra condition for any / all subquery.
func (er *expressionRewriter) buildQuantifierPlan(planCtx *exprRewriterPlanCtx, plan4Agg *logicalop.LogicalAggregation, cond, lexpr, rexpr expression.Expression, all, markNoDecorrelate bool) {
	intest.AssertNotNil(planCtx)
	innerIsNull := expression.NewFunctionInternal(er.sctx, ast.IsNull, types.NewFieldType(mysql.TypeTiny), rexpr)
	outerIsNull := expression.NewFunctionInternal(er.sctx, ast.IsNull, types.NewFieldType(mysql.TypeTiny), lexpr)
	exprCtx := planCtx.builder.ctx.GetExprCtx()
	funcSum, err := aggregation.NewAggFuncDesc(exprCtx, ast.AggFuncSum, []expression.Expression{innerIsNull}, false)
	if err != nil {
		er.err = err
		return
	}
	sessVars := planCtx.builder.ctx.GetSessionVars()
	colSum := &expression.Column{
		UniqueID: sessVars.AllocPlanColumnID(),
		RetType:  funcSum.RetTp,
	}
	plan4Agg.AggFuncs = append(plan4Agg.AggFuncs, funcSum)
	plan4Agg.Schema().Append(colSum)
	innerHasNull := expression.NewFunctionInternal(er.sctx, ast.NE, types.NewFieldType(mysql.TypeTiny), colSum, expression.NewZero())

	// Build `count(1)` aggregation to check if subquery is empty.
	funcCount, err := aggregation.NewAggFuncDesc(exprCtx, ast.AggFuncCount, []expression.Expression{expression.NewOne()}, false)
	if err != nil {
		er.err = err
		return
	}
	colCount := &expression.Column{
		UniqueID: sessVars.AllocPlanColumnID(),
		RetType:  funcCount.RetTp,
	}
	plan4Agg.AggFuncs = append(plan4Agg.AggFuncs, funcCount)
	plan4Agg.Schema().Append(colCount)

	if all {
		// All of the inner record set should not contain null value. So for t.id < all(select s.id from s), it
		// should be rewrote to t.id < min(s.id) and if(sum(s.id is null) != 0, null, true).
		innerNullChecker := expression.NewFunctionInternal(er.sctx, ast.If, types.NewFieldType(mysql.TypeTiny), innerHasNull, expression.NewNull(), expression.NewOne())
		cond = expression.ComposeCNFCondition(er.sctx, cond, innerNullChecker)
		// If the subquery is empty, it should always return true.
		emptyChecker := expression.NewFunctionInternal(er.sctx, ast.EQ, types.NewFieldType(mysql.TypeTiny), colCount, expression.NewZero())
		// If outer key is null, and subquery is not empty, it should always return null, even when it is `null = all (1, 2)`.
		outerNullChecker := expression.NewFunctionInternal(er.sctx, ast.If, types.NewFieldType(mysql.TypeTiny), outerIsNull, expression.NewNull(), expression.NewZero())
		cond = expression.ComposeDNFCondition(er.sctx, cond, emptyChecker, outerNullChecker)
	} else {
		// For "any" expression, if the subquery has null and the cond returns false, the result should be NULL.
		// Specifically, `t.id < any (select s.id from s)` would be rewrote to `t.id < max(s.id) or if(sum(s.id is null) != 0, null, false)`
		innerNullChecker := expression.NewFunctionInternal(er.sctx, ast.If, types.NewFieldType(mysql.TypeTiny), innerHasNull, expression.NewNull(), expression.NewZero())
		cond = expression.ComposeDNFCondition(er.sctx, cond, innerNullChecker)
		// If the subquery is empty, it should always return false.
		emptyChecker := expression.NewFunctionInternal(er.sctx, ast.NE, types.NewFieldType(mysql.TypeTiny), colCount, expression.NewZero())
		// If outer key is null, and subquery is not empty, it should return null.
		outerNullChecker := expression.NewFunctionInternal(er.sctx, ast.If, types.NewFieldType(mysql.TypeTiny), outerIsNull, expression.NewNull(), expression.NewOne())
		cond = expression.ComposeCNFCondition(er.sctx, cond, emptyChecker, outerNullChecker)
	}

	// TODO: Add a Projection if any argument of aggregate funcs or group by items are scalar functions.
	// plan4Agg.buildProjectionIfNecessary()
	if !er.asScalar {
		// For Semi LogicalApply without aux column, the result is no matter false or null. So we can add it to join predicate.
		planCtx.plan, er.err = planCtx.builder.buildSemiApply(planCtx.plan, plan4Agg, []expression.Expression{cond}, false, false, false, markNoDecorrelate)
		return
	}
	// If we treat the result as a scalar value, we will add a projection with a extra column to output true, false or null.
	outerSchemaLen := planCtx.plan.Schema().Len()
	planCtx.plan = planCtx.builder.buildApplyWithJoinType(planCtx.plan, plan4Agg, base.InnerJoin, markNoDecorrelate)
	joinSchema := planCtx.plan.Schema()
	proj := logicalop.LogicalProjection{
		Exprs: expression.Column2Exprs(joinSchema.Clone().Columns[:outerSchemaLen]),
	}.Init(planCtx.builder.ctx, planCtx.builder.getSelectOffset())
	proj.SetOutputNames(make([]*types.FieldName, outerSchemaLen, outerSchemaLen+1))
	names := proj.OutputNames()
	copy(names, planCtx.plan.OutputNames())
	proj.SetOutputNames(names)
	proj.SetSchema(expression.NewSchema(joinSchema.Clone().Columns[:outerSchemaLen]...))
	proj.Exprs = append(proj.Exprs, cond)
	proj.Schema().Append(&expression.Column{
		UniqueID: sessVars.AllocPlanColumnID(),
		RetType:  cond.GetType(er.sctx.GetEvalCtx()),
	})
	proj.SetOutputNames(append(proj.OutputNames(), types.EmptyName))
	proj.SetChildren(planCtx.plan)
	planCtx.plan = proj
}

// handleNEAny handles the case of != any. For example, if the query is t.id != any (select s.id from s), it will be rewrote to
// t.id != s.id or count(distinct s.id) > 1 or [any checker]. If there are two different values in s.id ,
// there must exist a s.id that doesn't equal to t.id.
func (er *expressionRewriter) handleNEAny(planCtx *exprRewriterPlanCtx, lexpr, rexpr expression.Expression, np base.LogicalPlan, markNoDecorrelate bool) {
	intest.AssertNotNil(planCtx)
	sctx := planCtx.builder.ctx
	exprCtx := sctx.GetExprCtx()
	// If there is NULL in s.id column, s.id should be the value that isn't null in condition t.id != s.id.
	// So use function max to filter NULL.
	maxFunc, err := aggregation.NewAggFuncDesc(exprCtx, ast.AggFuncMax, []expression.Expression{rexpr}, false)
	if err != nil {
		er.err = err
		return
	}
	countFunc, err := aggregation.NewAggFuncDesc(exprCtx, ast.AggFuncCount, []expression.Expression{rexpr}, true)
	if err != nil {
		er.err = err
		return
	}
	plan4Agg := logicalop.LogicalAggregation{
		AggFuncs: []*aggregation.AggFuncDesc{maxFunc, countFunc},
	}.Init(sctx, planCtx.builder.getSelectOffset())
	if hintinfo := planCtx.builder.TableHints(); hintinfo != nil {
		plan4Agg.PreferAggType = hintinfo.PreferAggType
		plan4Agg.PreferAggToCop = hintinfo.PreferAggToCop
	}
	plan4Agg.SetChildren(np)
	maxResultCol := &expression.Column{
		UniqueID: sctx.GetSessionVars().AllocPlanColumnID(),
		RetType:  maxFunc.RetTp,
	}
	maxResultCol.SetCoercibility(rexpr.Coercibility())
	count := &expression.Column{
		UniqueID: sctx.GetSessionVars().AllocPlanColumnID(),
		RetType:  countFunc.RetTp,
	}
	plan4Agg.SetOutputNames(append(plan4Agg.OutputNames(), types.EmptyName, types.EmptyName))
	plan4Agg.SetSchema(expression.NewSchema(maxResultCol, count))
	gtFunc := expression.NewFunctionInternal(er.sctx, ast.GT, types.NewFieldType(mysql.TypeTiny), count, expression.NewOne())
	neCond := expression.NewFunctionInternal(er.sctx, ast.NE, types.NewFieldType(mysql.TypeTiny), lexpr, maxResultCol)
	cond := expression.ComposeDNFCondition(er.sctx, gtFunc, neCond)
	er.buildQuantifierPlan(planCtx, plan4Agg, cond, lexpr, rexpr, false, markNoDecorrelate)
}

// handleEQAll handles the case of = all. For example, if the query is t.id = all (select s.id from s), it will be rewrote to
// t.id = (select s.id from s having count(distinct s.id) <= 1 and [all checker]).
func (er *expressionRewriter) handleEQAll(planCtx *exprRewriterPlanCtx, lexpr, rexpr expression.Expression, np base.LogicalPlan, markNoDecorrelate bool) {
	intest.AssertNotNil(planCtx)
	sctx := planCtx.builder.ctx
	exprCtx := sctx.GetExprCtx()
	// If there is NULL in s.id column, s.id should be the value that isn't null in condition t.id == s.id.
	// So use function max to filter NULL.
	maxFunc, err := aggregation.NewAggFuncDesc(exprCtx, ast.AggFuncMax, []expression.Expression{rexpr}, false)
	if err != nil {
		er.err = err
		return
	}
	countFunc, err := aggregation.NewAggFuncDesc(exprCtx, ast.AggFuncCount, []expression.Expression{rexpr}, true)
	if err != nil {
		er.err = err
		return
	}
	plan4Agg := logicalop.LogicalAggregation{
		AggFuncs: []*aggregation.AggFuncDesc{maxFunc, countFunc},
	}.Init(sctx, planCtx.builder.getSelectOffset())
	if hintinfo := planCtx.builder.TableHints(); hintinfo != nil {
		plan4Agg.PreferAggType = hintinfo.PreferAggType
		plan4Agg.PreferAggToCop = hintinfo.PreferAggToCop
	}
	plan4Agg.SetChildren(np)
	plan4Agg.SetOutputNames(append(plan4Agg.OutputNames(), types.EmptyName))

	maxResultCol := &expression.Column{
		UniqueID: sctx.GetSessionVars().AllocPlanColumnID(),
		RetType:  maxFunc.RetTp,
	}
	maxResultCol.SetCoercibility(rexpr.Coercibility())
	plan4Agg.SetOutputNames(append(plan4Agg.OutputNames(), types.EmptyName))
	count := &expression.Column{
		UniqueID: sctx.GetSessionVars().AllocPlanColumnID(),
		RetType:  countFunc.RetTp,
	}
	plan4Agg.SetSchema(expression.NewSchema(maxResultCol, count))
	leFunc := expression.NewFunctionInternal(er.sctx, ast.LE, types.NewFieldType(mysql.TypeTiny), count, expression.NewOne())
	eqCond := expression.NewFunctionInternal(er.sctx, ast.EQ, types.NewFieldType(mysql.TypeTiny), lexpr, maxResultCol)
	cond := expression.ComposeCNFCondition(er.sctx, leFunc, eqCond)
	er.buildQuantifierPlan(planCtx, plan4Agg, cond, lexpr, rexpr, true, markNoDecorrelate)
}

func (er *expressionRewriter) handleExistSubquery(ctx context.Context, planCtx *exprRewriterPlanCtx, v *ast.ExistsSubqueryExpr) bool {
	intest.AssertNotNil(planCtx)
	b := planCtx.builder
	ci := b.prepareCTECheckForSubQuery()
	defer resetCTECheckForSubQuery(ci)
	subq, ok := v.Sel.(*ast.SubqueryExpr)
	if !ok {
		er.err = errors.Errorf("Unknown exists type %T", v.Sel)
		return true
	}
	np, hintFlags, err := er.buildSubquery(ctx, planCtx, subq, handlingExistsSubquery)
	if err != nil {
		er.err = err
		return true
	}
	// Add LIMIT 1 when noDecorrelate is true for EXISTS subqueries to enable early exit
	corCols := coreusage.ExtractCorColumnsBySchema4LogicalPlan(np, planCtx.plan.Schema())
	noDecorrelate := isNoDecorrelate(planCtx, corCols, hintFlags, handlingExistsSubquery)
	// When EnableCorrelateSubquery is ON (set by the correlate alternative round),
	// prevent decorrelation of correlated subqueries so they stay as Apply with index lookups.
	// Skip when SEMI_JOIN_REWRITE() hint is present, since that hint explicitly requires
	// decorrelation and would be silently ineffective on LogicalApply nodes.
	semiJoinRewriteHint := hintFlags&hint.HintFlagSemiJoinRewrite > 0
	if !noDecorrelate && len(corCols) > 0 && !semiJoinRewriteHint {
		b.ctx.GetSessionVars().RecordRelevantOptVar(vardef.TiDBOptEnableAlternativeLogicalPlans)
		if b.ctx.GetSessionVars().EnableCorrelateSubquery {
			noDecorrelate = true
		}
	}
	if noDecorrelate {
		// Only add LIMIT 1 if the query doesn't already contain a LIMIT clause
		if !hasLimit(np) {
			limitClause := &ast.Limit{
				Count: ast.NewValueExpr(1, "", ""),
			}
			var err error
			np, err = planCtx.builder.buildLimit(np, limitClause, np.QueryBlockOffset())
			if err != nil {
				er.err = err
				return true
			}
		}
	}
	np = er.popExistsSubPlan(planCtx, np)
	semiJoinRewrite := semiJoinRewriteHint
	if semiJoinRewrite && hintFlags&hint.HintFlagNoDecorrelate > 0 {
		b.ctx.GetSessionVars().StmtCtx.SetHintWarning(
			"NO_DECORRELATE() and SEMI_JOIN_REWRITE() are in conflict. Both will be ineffective.")
		noDecorrelate = false
		semiJoinRewrite = false
	}

	hasCorrelatedCols := len(coreusage.ExtractCorrelatedCols4LogicalPlan(np)) > 0
	if b.disableSubQueryPreprocessing || hasCorrelatedCols || b.requiresSubqueryExecution(np) {
		// When preprocessing is disabled, an uncorrelated EXISTS subquery in a
		// JOIN ON condition cannot be folded into a constant nor turned into an
		// Apply over the whole join: the ON handler rejects a changed plan.
		// Attach it to the join's right child instead, so the ON condition can
		// reference the resulting boolean column as an expression.
		if planCtx.curClause == onClause && b.disableSubQueryPreprocessing && !hasCorrelatedCols && !hasCTEConsumerInSubPlan(np) {
			if joinPlan := onClauseJoinPlan(planCtx.plan); joinPlan != nil {
				boolCol, err := b.attachExistsSubqueryToJoinRight(joinPlan, np, v.Not, semiJoinRewrite, noDecorrelate)
				if err != nil {
					er.err = err
					return true
				}
				// The attachment may insert hidden columns into the join's FullSchema
				// (right-first order for RIGHT JOIN), so refresh the cached schema
				// and names pair before resolving later column references.
				er.schema, er.names = rewriterSchemaAndNames(planCtx.plan)
				er.ctxStackAppend(boolCol, types.EmptyName)
				return true
			}
		}
		planCtx.plan, er.err = b.buildSemiApply(planCtx.plan, np, nil, er.asScalar, v.Not, semiJoinRewrite, noDecorrelate)
		if er.err != nil || !er.asScalar {
			return true
		}
		er.ctxStackAppend(planCtx.plan.Schema().Columns[planCtx.plan.Schema().Len()-1], planCtx.plan.OutputNames()[planCtx.plan.Schema().Len()-1])
	} else {
		er.flushColPrivsForSubqueryCheck()
		if err := b.checkSubQueryPrivilege(ctx); err != nil {
			er.err = err
			return true
		}
		// We don't want nth_plan hint to affect separately executed subqueries here, so disable nth_plan temporarily.
		nthPlanBackup := b.ctx.GetSessionVars().StmtCtx.StmtHints.ForceNthPlan
		b.ctx.GetSessionVars().StmtCtx.StmtHints.ForceNthPlan = -1
		physicalPlan, _, err := DoOptimize(ctx, planCtx.builder.ctx, b.optFlag, np)
		b.ctx.GetSessionVars().StmtCtx.StmtHints.ForceNthPlan = nthPlanBackup
		if err != nil {
			er.err = err
			return true
		}
		if b.ctx.GetSessionVars().StmtCtx.InExplainStmt && !b.ctx.GetSessionVars().StmtCtx.InExplainAnalyzeStmt && b.ctx.GetSessionVars().ExplainNonEvaledSubQuery {
			newColID := b.ctx.GetSessionVars().AllocPlanColumnID()
			subqueryCtx := ScalarSubqueryEvalCtx{
				scalarSubQuery: physicalPlan,
				ctx:            ctx,
				is:             b.is,
				outputColIDs:   []int64{newColID},
			}.Init(b.ctx, np.QueryBlockOffset())
			scalarSubQ := &ScalarSubQueryExpr{
				scalarSubqueryColID: newColID,
				evalCtx:             subqueryCtx,
			}
			scalarSubQ.RetType = np.Schema().Columns[0].GetType(er.sctx.GetEvalCtx())
			scalarSubQ.SetCoercibility(np.Schema().Columns[0].Coercibility())
			b.ctx.GetSessionVars().RegisterScalarSubQ(subqueryCtx)
			if v.Not {
				notWrapped, err := expression.NewFunction(b.ctx.GetExprCtx(), ast.UnaryNot, types.NewFieldType(mysql.TypeTiny), scalarSubQ)
				if err != nil {
					er.err = err
					return true
				}
				er.ctxStackAppend(notWrapped, types.EmptyName)
				return true
			}
			er.ctxStackAppend(scalarSubQ, types.EmptyName)
			return true
		}
		// register the subquery plan but continue with normal execution
		subqueryCtx := ScalarSubqueryEvalCtx{
			scalarSubQuery: physicalPlan,
			ctx:            ctx,
			is:             b.is,
		}.Init(planCtx.builder.ctx, np.QueryBlockOffset())
		newColIDs := make([]int64, 0, np.Schema().Len())
		for range np.Schema().Columns {
			newColID := planCtx.builder.ctx.GetSessionVars().AllocPlanColumnID()
			newColIDs = append(newColIDs, newColID)
		}
		subqueryCtx.outputColIDs = newColIDs

		planCtx.builder.ctx.GetSessionVars().RegisterScalarSubQ(subqueryCtx)

		row, err := EvalSubqueryFirstRow(ctx, physicalPlan, b.is, b.ctx)
		if err != nil {
			er.err = err
			return true
		}
		if (row != nil && !v.Not) || (row == nil && v.Not) {
			er.ctxStackAppend(expression.NewSignedOne(), types.EmptyName)
		} else {
			er.ctxStackAppend(expression.NewSignedZero(), types.EmptyName)
		}
	}
	return true
}

// popExistsSubPlan will remove the useless plan in exist's child.
// See comments inside the method for more details.
func (*expressionRewriter) popExistsSubPlan(planCtx *exprRewriterPlanCtx, p base.LogicalPlan) base.LogicalPlan {
	intest.AssertNotNil(planCtx)
out:
	for {
		switch plan := p.(type) {
		// This can be removed when in exists clause,
		// e.g. exists(select count(*) from t order by a) is equal to exists t.
		case *logicalop.LogicalProjection, *logicalop.LogicalSort:
			p = p.Children()[0]
		case *logicalop.LogicalAggregation:
			if len(plan.GroupByItems) == 0 {
				p = logicalop.LogicalTableDual{RowCount: 1}.Init(planCtx.builder.ctx, planCtx.builder.getSelectOffset())
				break out
			}
			p = p.Children()[0]
		default:
			break out
		}
	}
	return p
}

func (er *expressionRewriter) buildInSubqueryConditions(left expression.Expression, innerCols []*expression.Column, markInOperand bool) ([]expression.Expression, error) {
	evalCtx := er.sctx.GetEvalCtx()
	onConds := make([]expression.Expression, len(innerCols))
	for i, col := range innerCols {
		lhs := left
		if len(innerCols) > 1 {
			lhs = expression.GetFuncArg(left, i)
		}
		var rhs expression.Expression = col
		// When both operands are non-null, an ordinary equality suffices.
		if markInOperand && (!expression.ExprNotNull(evalCtx, lhs) || !expression.ExprNotNull(evalCtx, col)) {
			// Mark both sides. If projection elimination replaces the inner column
			// with a constant, the outer column's mark keeps the EQ NULL-aware.
			lhs = expression.SetExprColumnInOperand(lhs)
			rhs = expression.SetExprColumnInOperand(col)
		}
		eq, err := er.constructBinaryOpFunction(lhs, rhs, ast.EQ)
		if err != nil {
			return nil, err
		}
		onConds[i] = eq
	}
	return onConds, nil
}

// inSubqueryDistinctKeys returns the inner comparison keys, or nil if DISTINCT
// cannot safely group them. Grouping must agree with equality after coercion,
// including the comparison collation. For example, '1' and '01' are distinct
// strings but both match the number 1, so grouping the raw strings would
// duplicate the outer row.
func (er *expressionRewriter) inSubqueryDistinctKeys(left expression.Expression, onConds []expression.Expression, inner base.LogicalPlan) []expression.Expression {
	innerCols := inner.Schema().Columns
	evalCtx := er.sctx.GetEvalCtx()
	keys := make([]expression.Expression, len(innerCols))
	for i, col := range innerCols {
		lhs := left
		if len(innerCols) > 1 {
			lhs = expression.GetFuncArg(left, i)
		}
		// Check the operands' original collations before considering the coerced key.
		if !collate.CompatibleCollate(lhs.GetType(evalCtx).GetCollate(), col.GetType(evalCtx).GetCollate()) {
			return nil
		}
		eq, ok := onConds[i].(*expression.ScalarFunction)
		if !ok || eq.FuncName.L != ast.EQ {
			return nil
		}
		args := eq.GetArgs()
		key := args[1]
		if !isInnerColumnOrCastOf(key, col) || !logicalop.CanDeduplicateJoinKey(eq, inner) {
			return nil
		}
		keys[i] = key
	}
	return keys
}

// projectInSubqueryKeys projects implicit casts below DISTINCT and updates the
// join conditions to use the same projected columns as DISTINCT.
func (b *PlanBuilder) projectInSubqueryKeys(inner base.LogicalPlan, keys, onConds []expression.Expression) base.LogicalPlan {
	var proj *logicalop.LogicalProjection
	for i, key := range keys {
		if _, ok := key.(*expression.Column); ok {
			continue
		}
		if proj == nil {
			proj = logicalop.LogicalProjection{Exprs: keys}.Init(b.ctx, inner.QueryBlockOffset())
			proj.SetChildren(inner)
			proj.SetSchema(expression.NewSchema(slices.Clone(inner.Schema().Columns)...))
		}
		col := &expression.Column{UniqueID: b.ctx.GetSessionVars().AllocPlanColumnID(), RetType: key.GetType(b.ctx.GetExprCtx().GetEvalCtx()).Clone()}
		col.SetCoercibility(key.Coercibility())
		if col.RetType.EvalType() == types.ETString {
			col.SetRepertoire(key.Repertoire())
		}
		proj.Schema().Columns[i] = col
		eq := onConds[i].(*expression.ScalarFunction)
		eq.GetArgs()[1] = col
		eq.CleanHashCode()
	}
	if proj != nil {
		return proj
	}
	return inner
}

func isInnerColumnOrCastOf(expr expression.Expression, col *expression.Column) bool {
	if c, ok := expr.(*expression.Column); ok {
		return c.EqualColumn(col)
	}
	sf, ok := expr.(*expression.ScalarFunction)
	if !ok || sf.FuncName.L != ast.Cast {
		return false
	}
	c, ok := sf.GetArgs()[0].(*expression.Column)
	return ok && c.EqualColumn(col)
}

// inSubqueryPredicatesAreImmutable checks the WHERE and ON predicates directly
// below the subquery's SELECT projection. Join reordering and correlated Apply
// can change how often these predicates are evaluated.
func inSubqueryPredicatesAreImmutable(p base.LogicalPlan) bool {
	if proj, ok := p.(*logicalop.LogicalProjection); ok {
		p = proj.Children()[0]
	}
	if sel, ok := p.(*logicalop.LogicalSelection); ok {
		if !sliceutil.AllOf(sel.Conditions, expression.IsImmutableFunc) {
			return false
		}
		p = sel.Children()[0]
		if proj, ok := p.(*logicalop.LogicalProjection); ok {
			// WHERE can directly reference a volatile derived column by name.
			for _, col := range expression.ExtractColumnsFromExpressions(sel.Conditions, nil) {
				if i := proj.Schema().ColumnIndex(col); i >= 0 && !expression.IsImmutableFunc(proj.Exprs[i]) {
					return false
				}
			}
		}
	}
	if apply, ok := p.(*logicalop.LogicalApply); ok {
		p = &apply.LogicalJoin
	}
	if join, ok := p.(*logicalop.LogicalJoin); ok {
		// At plan construction, equal conditions compare plain columns.
		return sliceutil.AllOf(join.LeftConditions, expression.IsImmutableFunc) &&
			sliceutil.AllOf(join.RightConditions, expression.IsImmutableFunc) &&
			sliceutil.AllOf(join.OtherConditions, expression.IsImmutableFunc)
	}
	return true
}

// canCorrelateInInner checks expressions that an Apply would reevaluate for
// each outer key. A LIMIT can hide a volatile projection or predicate below it.
func canCorrelateInInner(p base.LogicalPlan) bool {
	if !sliceutil.AllOf(p.Children(), canCorrelateInInner) {
		return false
	}
	immutableOrder := func(item *util.ByItems) bool { return expression.IsImmutableFunc(item.Expr) }
	switch x := p.(type) {
	case *logicalop.DataSource, *logicalop.LogicalLimit:
		return true
	case *logicalop.LogicalProjection:
		return sliceutil.AllOf(x.Exprs, expression.IsImmutableFunc)
	case *logicalop.LogicalSelection:
		return sliceutil.AllOf(x.Conditions, expression.IsImmutableFunc)
	case *logicalop.LogicalJoin, *logicalop.LogicalApply:
		return inSubqueryPredicatesAreImmutable(p)
	case *logicalop.LogicalSort:
		return sliceutil.AllOf(x.ByItems, immutableOrder)
	case *logicalop.LogicalTopN:
		return sliceutil.AllOf(x.ByItems, immutableOrder)
	case *logicalop.LogicalAggregation:
		for _, agg := range x.AggFuncs {
			if !sliceutil.AllOf(agg.Args, expression.IsImmutableFunc) || !sliceutil.AllOf(agg.OrderByItems, immutableOrder) {
				return false
			}
		}
		return sliceutil.AllOf(x.GroupByItems, expression.IsImmutableFunc)
	default:
		return false
	}
}

// A global aggregate returns one row even on empty input. NestedLoopApplyExec
// treats that row as unmatched without probing, which can change the IN result.
func hasOuterScalarAggregation(p base.LogicalPlan) bool {
	if agg, ok := p.(*logicalop.LogicalAggregation); ok && len(agg.GroupByItems) == 0 {
		return true
	}
	// Keep looking below joins: IndexJoin exposes only its outer child to
	// aggExecutorTreeInputEmpty, so it can still see the empty aggregate input.
	return slices.ContainsFunc(p.Children(), hasOuterScalarAggregation)
}

// canCorrelateInFilter checks whether a filtering NOT IN or one IN predicate
// under OR can probe the inner plan by outer key in a correlated Apply. For example,
//
//	WHERE t.id IN (SELECT task_id FROM a) OR t.id IN (SELECT task_id FROM b)
//
// Each IN produces a match flag because the other branch can still keep the row.
// The caller checks that the filter treats UNKNOWN like FALSE for positive IN.
// For NOT IN, buildInSubqueryConditions marks nullable comparisons with InOperand,
// so they cannot use an ordinary equality probe.
func canCorrelateInFilter(conds []expression.Expression, outer, inner base.LogicalPlan) bool {
	if len(conds) != 1 {
		return false
	}
	eq, ok := conds[0].(*expression.ScalarFunction)
	if !ok || eq.FuncName.L != ast.EQ {
		return false
	}
	left, right, ok := expression.IsColOpCol(eq)
	if !ok || left.InOperand || right.InOperand || !left.RetType.Equal(right.RetType) {
		return false
	}
	return !hasOuterScalarAggregation(outer) && canProbeInFilterInner(inner)
}

// Probing per outer key can change how often expressions run. Accept only
// simple joins and filters, without barriers such as LIMIT or aggregation.
func canProbeInFilterInner(p base.LogicalPlan) bool {
	stable := func(e expression.Expression) bool {
		return !e.IsCorrelated() && expression.IsImmutableFunc(e)
	}
	switch x := p.(type) {
	case *logicalop.DataSource:
		// Reopening the inner executor for each outer key does not reset the sampler.
		return x.SampleInfo == nil
	case *logicalop.LogicalProjection:
		for _, expr := range x.Exprs {
			if _, ok := expr.(*expression.Column); !ok {
				return false
			}
		}
	case *logicalop.LogicalSelection:
		if !sliceutil.AllOf(x.Conditions, stable) {
			return false
		}
	case *logicalop.LogicalJoin:
		// EqualConditions are already column equalities.
		if x.JoinType != base.InnerJoin ||
			!sliceutil.AllOf(x.LeftConditions, stable) ||
			!sliceutil.AllOf(x.RightConditions, stable) ||
			!sliceutil.AllOf(x.OtherConditions, stable) {
			return false
		}
	default:
		return false
	}
	return sliceutil.AllOf(p.Children(), canProbeInFilterInner)
}

func (er *expressionRewriter) handleInSubquery(ctx context.Context, planCtx *exprRewriterPlanCtx, v *ast.PatternInExpr) bool {
	intest.AssertNotNil(planCtx)
	ci := planCtx.builder.prepareCTECheckForSubQuery()
	defer resetCTECheckForSubQuery(ci)
	asScalar := er.asScalar
	er.asScalar = true
	ast.Walk(v.Expr, er)
	if er.err != nil {
		return true
	}
	lexpr := er.ctxStack[len(er.ctxStack)-1]
	subq, ok := v.Sel.(*ast.SubqueryExpr)
	if !ok {
		er.err = errors.Errorf("Unknown compare type %T", v.Sel)
		return true
	}
	np, hintFlags, err := er.buildSubquery(ctx, planCtx, subq, handlingInSubquery)
	if err != nil {
		er.err = err
		return true
	}
	if np, err = er.maskSubqueryResult(ctx, planCtx, np); err != nil {
		er.err = err
		return true
	}
	lLen := expression.GetRowLen(lexpr)
	if lLen != np.Schema().Len() {
		er.err = expression.ErrOperandColumns.GenWithStackByArgs(lLen)
		return true
	}
	// AntiSemiJoin, LeftOuterSemiJoin and AntiLeftOuterSemiJoin need to
	// distinguish UNKNOWN from FALSE when comparing nullable IN operands.
	markInOperand := v.Not || (asScalar && !er.canTreatInSubqueryAsExistsForFilter(planCtx))
	onConds, err := er.buildInSubqueryConditions(lexpr, np.Schema().Columns, markInOperand)
	if err != nil {
		er.err = err
		return true
	}

	corCols := coreusage.ExtractCorColumnsBySchema4LogicalPlan(np, planCtx.plan.Schema())
	noDecorrelate := isNoDecorrelate(planCtx, corCols, hintFlags, handlingInSubquery)
	// When EnableCorrelateSubquery is ON (set by the correlate alternative round),
	// prevent decorrelation of correlated IN subqueries so they stay as Apply with index lookups.
	if !noDecorrelate && len(corCols) > 0 && !v.Not {
		planCtx.builder.ctx.GetSessionVars().RecordRelevantOptVar(vardef.TiDBOptEnableAlternativeLogicalPlans)
		if planCtx.builder.ctx.GetSessionVars().EnableAlternativeLogicalPlans {
			planCtx.builder.ctx.GetSessionVars().StmtCtx.MarkAlternativeLogicalPlanPreferCorrelate()
		}
		if planCtx.builder.ctx.GetSessionVars().EnableCorrelateSubquery {
			noDecorrelate = true
		}
	}

	sessVars := planCtx.builder.ctx.GetSessionVars()
	// The IN conditions can reference columns that hide volatile expressions
	// in either input's top projection. Inlining such a projection after the
	// rewrite can evaluate the same column more than once per row. For example,
	// both occurrences of k in (k, k) IN (...) must see the same RAND() value.
	projectionIsImmutable := func(p base.LogicalPlan) bool {
		proj, ok := p.(*logicalop.LogicalProjection)
		return !ok || sliceutil.AllOf(proj.Exprs, expression.IsImmutableFunc)
	}
	var keys []expression.Expression
	var outerHandle []*expression.Column
	outer := planCtx.plan
	outerSchema, outerNames := outer.Schema(), outer.OutputNames()
	isCrossTableEQ := func(cond expression.Expression) bool {
		eq, ok := cond.(*expression.ScalarFunction)
		return ok && eq.FuncName.L == ast.EQ &&
			expression.ExprReferenceSchema(eq.GetArgs()[0], outerSchema) &&
			expression.ExprReferenceSchema(eq.GetArgs()[1], np.Schema())
	}
	// Rewrite a positive IN used as a filter, where only TRUE retains the outer row.
	// The subquery must be independent of the current outer row. References to
	// higher query blocks are constant for each invocation of this query block.
	//
	// To return each matching outer row once, try these rewrites in order:
	//   1. InnerJoin(outer, Distinct(inner comparison keys))
	//   2. Aggregate(InnerJoin(outer, inner), group by outer handle)
	// The second plan evaluates the original comparisons before deduplication.
	// Grouping by handle keeps distinct outer rows with identical values.
	// If neither plan is safe, fall back to SemiApply.
	if !v.Not && !asScalar && len(corCols) == 0 && !sessVars.StmtCtx.HasAllowInSubqToJoinAndAggHint {
		// A USE_TOJA hint overrides the variable, which then has no effect on this statement.
		sessVars.RecordRelevantOptVar(vardef.TiDBOptInSubqToJoinAndAgg)
	}
	if sessVars.GetAllowInSubqToJoinAndAgg() && !v.Not && !asScalar && len(corCols) == 0 &&
		sliceutil.AllOf(onConds, expression.IsImmutableFunc) && projectionIsImmutable(planCtx.plan) && projectionIsImmutable(np) {
		// The correlate alternative skips both rewrites so CorrelateSolver can
		// turn the semi join into a correlated Apply with index lookups.
		sessVars.RecordRelevantOptVar(vardef.TiDBOptEnableAlternativeLogicalPlans)
		if sessVars.EnableAlternativeLogicalPlans && inSubqueryPredicatesAreImmutable(np) {
			sessVars.StmtCtx.MarkAlternativeLogicalPlanPreferCorrelate()
		}
		// When Cartesian joins are disabled, the inner join needs a cross-table equality.
		allowCartesian := AllowCartesianProduct.Load()
		if !sessVars.EnableCorrelateSubquery && (allowCartesian || slices.ContainsFunc(onConds, isCrossTableEQ)) {
			keys = er.inSubqueryDistinctKeys(lexpr, onConds, np)
			if keys == nil && allowCartesian && !planCtx.builder.buildingCTE && inSubqueryPredicatesAreImmutable(np) {
				// Deduplicating after the join lets reorder introduce a Cartesian
				// join between the outer table and a table from the subquery.
				outerHandle = logicalop.ExposeOuterHandle(outer)
			}
		}
	}
	if keys != nil || outerHandle != nil {
		planCtx.builder.optFlag |= rule.FlagEliminateProjection
		planCtx.builder.optFlag |= rule.FlagJoinReOrder
		planCtx.builder.optFlag |= rule.FlagEmptySelectionEliminator
		if keys != nil {
			planCtx.builder.optFlag |= rule.FlagEliminateAgg
			distinctChild := planCtx.builder.projectInSubqueryKeys(np, keys, onConds)
			np, er.err = planCtx.builder.buildDistinct(distinctChild, len(keys))
			if er.err != nil {
				return true
			}
		}
		join := logicalop.LogicalJoin{JoinType: base.InnerJoin}.Init(planCtx.builder.ctx, planCtx.builder.getSelectOffset())
		join.SetChildren(outer, np)
		join.SetSchema(expression.MergeSchema(outer.Schema(), np.Schema()))
		join.SetOutputNames(make([]*types.FieldName, join.Schema().Len()))
		copy(join.OutputNames(), outer.OutputNames())
		copy(join.OutputNames()[outer.Schema().Len():], np.OutputNames())
		join.AttachOnConds(onConds)
		// Preserve qualified references to columns hidden by USING or NATURAL JOIN.
		if left, ok := outer.(*logicalop.LogicalJoin); ok && left.FullSchema != nil {
			join.FullSchema = left.FullSchema
			join.FullNames = left.FullNames
		}
		if planCtx.builder.TableHints() != nil {
			join.SetPreferredJoinTypeAndOrder(planCtx.builder.TableHints())
		}
		planCtx.plan = join
		if outerHandle != nil {
			planCtx.plan, er.err = planCtx.builder.buildDistinctForSchema(join, outerSchema, outerNames, outerHandle)
			if er.err != nil {
				return true
			}
		}
	} else {
		// A different subquery may have requested the correlate round for the
		// whole statement. Check eligibility separately for each SemiApply.
		preferCorrelate := false
		// An IN under OR needs a marker, but a positive AND/OR filter only
		// observes whether it is TRUE. Check each branch independently.
		filterMarker := asScalar && !markInOperand
		if len(corCols) == 0 && !v.Not && !filterMarker {
			sessVars.RecordRelevantOptVar(vardef.TiDBOptEnableAlternativeLogicalPlans)
			preferCorrelate = sessVars.EnableCorrelateSubquery &&
				!hasOuterScalarAggregation(outer) && canCorrelateInInner(np)
		} else if len(corCols) == 0 && lLen == 1 && (filterMarker || (v.Not && !asScalar)) {
			evalCtx := er.sctx.GetEvalCtx()
			lhs, rhs := lexpr.GetType(evalCtx), np.Schema().Columns[0].GetType(evalCtx)
			if collate.CompatibleCollate(lhs.GetCollate(), rhs.GetCollate()) && canCorrelateInFilter(onConds, outer, np) {
				sessVars.RecordRelevantOptVar(vardef.TiDBOptEnableAlternativeLogicalPlans)
				if sessVars.EnableAlternativeLogicalPlans {
					sessVars.StmtCtx.MarkAlternativeLogicalPlanPreferCorrelate()
				}
				preferCorrelate = sessVars.EnableCorrelateSubquery
			}
		}
		semiRewrite := hintFlags&hint.HintFlagSemiJoinRewrite > 0
		planCtx.plan, er.err = planCtx.builder.buildSemiApply(planCtx.plan, np, onConds, asScalar, v.Not, semiRewrite, noDecorrelate)
		if er.err != nil {
			return true
		}
		if ap, ok := planCtx.plan.(*logicalop.LogicalApply); ok {
			ap.PreferCorrelate = preferCorrelate
			ap.CanTreatUnknownAsFalse = filterMarker
		}
	}

	er.ctxStackPop(1)
	if asScalar {
		col := planCtx.plan.Schema().Columns[planCtx.plan.Schema().Len()-1]
		er.ctxStackAppend(col, planCtx.plan.OutputNames()[planCtx.plan.Schema().Len()-1])
	}
	return true
}

func isNoDecorrelate(planCtx *exprRewriterPlanCtx, corCols []*expression.CorrelatedColumn, hintFlags uint64, sCtx subQueryCtx) bool {
	noDecorrelate := hintFlags&hint.HintFlagNoDecorrelate > 0

	if len(corCols) == 0 {
		if noDecorrelate {
			planCtx.builder.ctx.GetSessionVars().StmtCtx.SetHintWarning(
				"NO_DECORRELATE() is inapplicable because there are no correlated columns.")
			noDecorrelate = false
		}
	} else {
		semiJoinRewrite := hintFlags&hint.HintFlagSemiJoinRewrite > 0
		// We can't override noDecorrelate via the variable for EXISTS subqueries with semi join rewrite
		// as this will cause a conflict that will result in both being disabled in later code
		// SemiJoinRewrite does not check the variable TiDBOptEnableSemiJoinRewrite.
		// If that variable is enabled - we can still choose NOT to decorrelate here.
		if !(semiJoinRewrite && sCtx == handlingExistsSubquery) {
			// Only support scalar and exists subqueries
			validSubqType := sCtx == handlingScalarSubquery || sCtx == handlingExistsSubquery
			if validSubqType && planCtx.curClause == fieldList { // subquery is in the select list
				planCtx.builder.ctx.GetSessionVars().RecordRelevantOptVar(vardef.TiDBOptEnableNoDecorrelateInSelect)
				// If it isn't already enabled via hint, and variable is set, then enable it
				if !noDecorrelate && planCtx.builder.ctx.GetSessionVars().EnableNoDecorrelateInSelect {
					noDecorrelate = true
				}
			}
		}
	}
	return noDecorrelate
}

func (er *expressionRewriter) handleScalarSubquery(ctx context.Context, planCtx *exprRewriterPlanCtx, v *ast.SubqueryExpr) bool {
	intest.AssertNotNil(planCtx)
	clause := planCtx.curClause
	if c := planCtx.builder.scalarSubqueryClause; c != unknowClause {
		// Aggregate and window function arguments are rewritten while curClause
		// still holds an earlier clause, such as WHERE.
		clause = c
	}
	// The fields of a query block are its results, unless an UPDATE or DELETE
	// only compares them. In 8.5, UPDATE assignments also use fieldList, but
	// they are stored values, which take precedence below.
	resultField := clause == fieldList && !planCtx.builder.comparedSubquery
	// Outside the displayed fields, a scalar subquery masks its own result:
	// SET, DO, UPDATE assignments and INSERT values store or return it without
	// a final SELECT projection, and predicates compare against the masked
	// value. buildSubquery resets the context, so subqueries nested in it keep
	// the ordinary rules.
	storedValue := planCtx.builder.maskScalarSubqueryValue > 0
	// Grouping, ordering and window keys are relational operations: like any
	// other expression below the final projection they work on the original
	// values. Masking the key first would merge the groups whose keys mask to
	// the same value, and no final projection could tell them apart again.
	relationalKey := planCtx.builder.rewritingWindowKey
	switch clause {
	case groupByClause, orderByClause, globalOrderByClause:
		relationalKey = true
	}
	relationalKey = relationalKey && !storedValue
	predicateValue := !storedValue && !resultField && !relationalKey
	ci := planCtx.builder.prepareCTECheckForSubQuery()
	defer resetCTECheckForSubQuery(ci)
	savedClause := planCtx.builder.curClause
	np, hintFlags, err := er.buildSubquery(ctx, planCtx, v, handlingScalarSubquery)
	planCtx.builder.curClause = savedClause
	if err != nil {
		er.err = err
		return true
	}
	maskingEnabled, err := planCtx.builder.maskingEnabled(ctx, np, planCtx.plan)
	if err != nil {
		er.err = err
		return true
	}
	if predicateValue && maskingEnabled {
		np, err = maskPredicateSubqueryResult(ctx, planCtx, np)
		if err != nil {
			er.err = err
			return true
		}
	} else if storedValue && maskingEnabled {
		np, err = planCtx.builder.buildFinalProjectionWithMasking(ctx, np, np.Schema().Len(), planCtx.plan)
		if err != nil {
			er.err = err
			return true
		}
	} else if maskingEnabled && !relationalKey {
		// Scalar preprocessing may turn the raw result into a constant, losing
		// its policy identity before the outer final projection can inspect it.
		m := maskingResultBuilder{b: planCtx.builder, ctx: ctx, outerPlan: planCtx.plan, cache: make(map[maskingResultKey]maskingResult)}
		for _, col := range np.Schema().Columns {
			result, err := m.column(np, col)
			if err != nil {
				er.err = err
				return true
			}
			if result.masked {
				er.err = errors.New("masking policy cannot be preserved through scalar subquery")
				return true
			}
		}
	}
	np = planCtx.builder.buildMaxOneRow(np)
	correlatedColumn := coreusage.ExtractCorColumnsBySchema4LogicalPlan(np, planCtx.plan.Schema())
	noDecorrelate := isNoDecorrelate(planCtx, correlatedColumn, hintFlags, handlingScalarSubquery)

	hasCorrelatedCols := len(coreusage.ExtractCorrelatedCols4LogicalPlan(np)) > 0
	if planCtx.builder.disableSubQueryPreprocessing || hasCorrelatedCols || planCtx.builder.requiresSubqueryExecution(np) {
		// See handleExistSubquery: attach an uncorrelated scalar subquery in a JOIN
		// ON condition to the join's right child when preprocessing is disabled.
		if planCtx.curClause == onClause && planCtx.builder.disableSubQueryPreprocessing && !hasCorrelatedCols && !hasCTEConsumerInSubPlan(np) {
			if joinPlan := onClauseJoinPlan(planCtx.plan); joinPlan != nil {
				newCols := planCtx.builder.attachScalarSubqueryToJoinRight(joinPlan, np, noDecorrelate)
				// See handleExistSubquery: refresh the cached schema and names pair
				// after the attachment modifies the join's FullSchema.
				er.schema, er.names = rewriterSchemaAndNames(planCtx.plan)
				if len(newCols) > 1 {
					exprs := make([]expression.Expression, 0, len(newCols))
					for _, col := range newCols {
						exprs = append(exprs, col)
					}
					expr, err1 := er.newFunction(ast.RowFunc, newCols[0].GetType(er.sctx.GetEvalCtx()), exprs...)
					if err1 != nil {
						er.err = err1
						return true
					}
					er.ctxStackAppend(expr, types.EmptyName)
				} else {
					er.ctxStackAppend(newCols[0], types.EmptyName)
				}
				return true
			}
		}
		planCtx.plan = planCtx.builder.buildApplyWithJoinType(planCtx.plan, np, base.LeftOuterJoin, noDecorrelate)
		if np.Schema().Len() > 1 {
			newCols := make([]expression.Expression, 0, np.Schema().Len())
			for _, col := range np.Schema().Columns {
				newCols = append(newCols, col)
			}
			expr, err1 := er.newFunction(ast.RowFunc, newCols[0].GetType(er.sctx.GetEvalCtx()), newCols...)
			if err1 != nil {
				er.err = err1
				return true
			}
			er.ctxStackAppend(expr, types.EmptyName)
		} else {
			er.ctxStackAppend(planCtx.plan.Schema().Columns[planCtx.plan.Schema().Len()-1], planCtx.plan.OutputNames()[planCtx.plan.Schema().Len()-1])
		}
		return true
	}
	er.flushColPrivsForSubqueryCheck()
	if err := planCtx.builder.checkSubQueryPrivilege(ctx); err != nil {
		er.err = err
		return true
	}
	// We don't want nth_plan hint to affect separately executed subqueries here, so disable nth_plan temporarily.
	nthPlanBackup := planCtx.builder.ctx.GetSessionVars().StmtCtx.StmtHints.ForceNthPlan
	planCtx.builder.ctx.GetSessionVars().StmtCtx.StmtHints.ForceNthPlan = -1
	physicalPlan, _, err := DoOptimize(ctx, planCtx.builder.ctx, planCtx.builder.optFlag, np)
	planCtx.builder.ctx.GetSessionVars().StmtCtx.StmtHints.ForceNthPlan = nthPlanBackup
	if err != nil {
		er.err = err
		return true
	}
	if planCtx.builder.ctx.GetSessionVars().StmtCtx.InExplainStmt && !planCtx.builder.ctx.GetSessionVars().StmtCtx.InExplainAnalyzeStmt && planCtx.builder.ctx.GetSessionVars().ExplainNonEvaledSubQuery {
		subqueryCtx := ScalarSubqueryEvalCtx{
			scalarSubQuery: physicalPlan,
			ctx:            ctx,
			is:             planCtx.builder.is,
		}.Init(planCtx.builder.ctx, np.QueryBlockOffset())
		newColIDs := make([]int64, 0, np.Schema().Len())
		newScalarSubQueryExprs := make([]expression.Expression, 0, np.Schema().Len())
		for _, col := range np.Schema().Columns {
			newColID := planCtx.builder.ctx.GetSessionVars().AllocPlanColumnID()
			scalarSubQ := &ScalarSubQueryExpr{
				scalarSubqueryColID: newColID,
				evalCtx:             subqueryCtx,
			}
			scalarSubQ.RetType = col.RetType
			scalarSubQ.SetCoercibility(col.Coercibility())
			newColIDs = append(newColIDs, newColID)
			newScalarSubQueryExprs = append(newScalarSubQueryExprs, scalarSubQ)
		}
		subqueryCtx.outputColIDs = newColIDs

		planCtx.builder.ctx.GetSessionVars().RegisterScalarSubQ(subqueryCtx)
		if len(newScalarSubQueryExprs) == 1 {
			er.ctxStackAppend(newScalarSubQueryExprs[0], types.EmptyName)
		} else {
			rowFunc, err := er.newFunction(ast.RowFunc, newScalarSubQueryExprs[0].GetType(er.sctx.GetEvalCtx()), newScalarSubQueryExprs...)
			if err != nil {
				er.err = err
				return true
			}
			er.ctxStack = append(er.ctxStack, rowFunc)
		}
		return true
	}

	// register the subquery plan but continue with normal execution
	subqueryCtx := ScalarSubqueryEvalCtx{
		scalarSubQuery: physicalPlan,
		ctx:            ctx,
		is:             planCtx.builder.is,
	}.Init(planCtx.builder.ctx, np.QueryBlockOffset())
	newColIDs := make([]int64, 0, np.Schema().Len())
	for range np.Schema().Columns {
		newColID := planCtx.builder.ctx.GetSessionVars().AllocPlanColumnID()
		newColIDs = append(newColIDs, newColID)
	}
	subqueryCtx.outputColIDs = newColIDs

	planCtx.builder.ctx.GetSessionVars().RegisterScalarSubQ(subqueryCtx)
	row, err := EvalSubqueryFirstRow(ctx, physicalPlan, planCtx.builder.is, planCtx.builder.ctx)
	if err != nil {
		er.err = err
		return true
	}
	newCols := make([]expression.Expression, 0, np.Schema().Len())
	for i, data := range row {
		constant := &expression.Constant{
			Value:         data,
			RetType:       np.Schema().Columns[i].GetType(er.sctx.GetEvalCtx()),
			SubqueryRefID: newColIDs[i],
		}
		constant.SetCoercibility(np.Schema().Columns[i].Coercibility())
		newCols = append(newCols, constant)
	}

	if np.Schema().Len() > 1 {
		expr, err := er.newFunction(ast.RowFunc, newCols[0].GetType(er.sctx.GetEvalCtx()), newCols...)
		if err != nil {
			er.err = err
			return true
		}
		er.ctxStackAppend(expr, types.EmptyName)
	} else {
		er.ctxStackAppend(newCols[0], types.EmptyName)
	}
	return true
}

func hasCTEConsumerInSubPlan(p base.LogicalPlan) bool {
	if _, ok := p.(*logicalop.LogicalCTE); ok {
		return true
	}
	return slices.ContainsFunc(p.Children(), hasCTEConsumerInSubPlan)
}

// CTE consumers depend on their producer. Keep locking reads in the outer query
// block when there is one. SET and INSERT VALUES need the subquery value during
// rewriting because they have no outer query plan to execute an Apply.
func (b *PlanBuilder) requiresSubqueryExecution(p base.LogicalPlan) bool {
	switch x := p.(type) {
	case *logicalop.LogicalCTE:
		return true
	case *logicalop.LogicalLock:
		if len(b.qbOffset) > 0 && b.ctx.GetSessionVars().UseSelectForShare(x.Lock) {
			return true
		}
	}
	return slices.ContainsFunc(p.Children(), b.requiresSubqueryExecution)
}

func initConstantRepertoire(ctx expression.EvalContext, c *expression.Constant) {
	c.SetRepertoire(expression.ASCII)
	if c.GetType(ctx).EvalType() == types.ETString {
		for _, b := range c.Value.GetBytes() {
			// if any character in constant is not ascii, set the repertoire to UNICODE.
			if b >= 0x80 {
				c.SetRepertoire(expression.UNICODE)
				break
			}
		}
	}
}

func (er *expressionRewriter) adjustUTF8MB4Collation(tp *types.FieldType) {
	if tp.GetFlag()&mysql.UnderScoreCharsetFlag > 0 && charset.CharsetUTF8MB4 == tp.GetCharset() {
		tp.SetCollate(er.sctx.GetDefaultCollationForUTF8MB4())
	}
}

// Leave implements InPlaceVisitor interface.
func (er *expressionRewriter) Leave(originInNode ast.Node) bool {
	defer func() {
		if len(er.astNodeStack) > 0 {
			er.astNodeStack = er.astNodeStack[:len(er.astNodeStack)-1]
		}
	}()
	var onDupFrame onDuplicateMemoFrame
	var hasOnDupFrame bool
	if er.onDuplicateMemo != nil {
		onDupFrame = er.onDuplicateMemo.popFrame()
		hasOnDupFrame = true
		if onDupFrame.disableMemo {
			er.onDuplicateMemoDisableDepth--
		}
		if onDupFrame.hit {
			return true
		}
	}
	if er.err != nil {
		return false
	}
	var inNode = originInNode
	if er.preprocess != nil {
		inNode = er.preprocess(inNode)
	}

	withPlanCtx := func(fn func(*exprRewriterPlanCtx), detail string) {
		planCtx, err := er.requirePlanCtx(inNode, detail)
		if err != nil {
			er.err = err
			return
		}
		fn(planCtx)
	}

	switch v := inNode.(type) {
	case *ast.AggregateFuncExpr:
		if v.F == ast.AggFuncCount {
			er.collectPrivsForCount()
		}
	case *ast.ColumnNameExpr, *ast.ParenthesesExpr, *ast.WhenClause, *ast.SubqueryExpr,
		*ast.ExistsSubqueryExpr, *ast.CompareSubqueryExpr, *ast.ValuesExpr, *ast.WindowFuncExpr, *ast.TableNameExpr:
	case *ast.FTSQueryFieldExpr:
		if er.ctxStackLen() == 0 {
			er.err = plannererrors.ErrWrongUsage.FastGen("invalid FTS_MATCH_WORD field")
			break
		}
		if _, ok := er.ctxStack[er.ctxStackLen()-1].(*expression.Column); !ok {
			er.err = plannererrors.ErrWrongUsage.FastGen("FTS_MATCH_WORD fields must be columns")
		}
	case *driver.ValueExpr:
		// set right not null flag for constant value
		retType := v.Type.Clone()
		switch v.Datum.Kind() {
		case types.KindNull:
			retType.DelFlag(mysql.NotNullFlag)
		default:
			retType.AddFlag(mysql.NotNullFlag)
		}
		v.Datum.SetValue(v.Datum.GetValue(), retType)
		value := &expression.Constant{Value: v.Datum, RetType: retType}
		initConstantRepertoire(er.sctx.GetEvalCtx(), value)
		er.adjustUTF8MB4Collation(retType)
		if er.err != nil {
			return false
		}
		er.ctxStackAppend(value, types.EmptyName)
	case *driver.ParamMarkerExpr:
		er.toParamMarker(v)
	case *ast.VariableExpr:
		if v.IsSystem {
			withPlanCtx(func(planCtx *exprRewriterPlanCtx) {
				er.rewriteSystemVariable(planCtx, v)
			}, "accessing system variable requires plan context")
		} else {
			er.enterMaskingStateWrite(v, -1)
			er.rewriteUserVariable(v)
		}
	case *ast.FuncCallExpr:
		er.enterMaskingStateWrite(v, -1)
		switch v.FnName.L {
		case ast.Grouping:
			withPlanCtx(func(planCtx *exprRewriterPlanCtx) {
				er.funcCallToExpressionWithPlanCtx(planCtx, v)
			}, "grouping function requires plan context")
		default:
			if _, ok := expression.TryFoldFunctions[v.FnName.L]; ok {
				er.tryFoldCounter--
			}
			er.funcCallToExpression(v)
			if _, ok := expression.DisableFoldFunctions[v.FnName.L]; ok {
				er.disableFoldCounter--
			}
		}
	case *ast.TableName:
		er.toTable(v)
	case *ast.ColumnName:
		er.toColumn(v)
	case *ast.UnaryOperationExpr:
		er.unaryOpToExpression(v)
	case *ast.BinaryOperationExpr:
		if v.Op == opcode.LogicAnd || v.Op == opcode.LogicOr {
			er.tryFoldCounter--
		}
		er.binaryOpToExpression(v)
	case *ast.BetweenExpr:
		er.betweenToExpression(v.Not, &v.Type)
	case *ast.CaseExpr:
		if _, ok := expression.TryFoldFunctions["case"]; ok {
			er.tryFoldCounter--
		}
		er.caseToExpression(v)
		if _, ok := expression.DisableFoldFunctions["case"]; ok {
			er.disableFoldCounter--
		}
	case *ast.FuncCastExpr:
		if v.Tp.IsArray() && !er.allowBuildCastArray {
			er.err = expression.ErrNotSupportedYet.GenWithStackByArgs("Use of CAST( .. AS .. ARRAY) outside of functional index in CREATE(non-SELECT)/ALTER TABLE or in general expressions")
			return false
		}
		arg := er.ctxStack[len(er.ctxStack)-1]
		er.err = expression.CheckArgsNotMultiColumnRow(arg)
		if er.err != nil {
			return false
		}

		// check the decimal precision of "CAST(AS TIME)".
		er.err = er.checkTimePrecision(v.Tp)
		if er.err != nil {
			return false
		}

		source := er.maskingSource([]expression.Expression{arg})
		// Building the cast completes its type, for example with the length
		// of its argument. A prepared statement is planned again from this
		// AST, by then maybe for another argument type or masking policy,
		// so the type must stay as written. So must the definition stored
		// for a view, which is restored from this AST.
		castType, sourceType := v.Tp.DeepCopy(), v.Tp.DeepCopy()
		if source != nil {
			sourceType = v.Tp.DeepCopy()
		}
		castFunction, err := buildExplicitCast(er.sctx, arg, castType, v.ExplicitCharSet)
		if err != nil {
			er.err = err
			return false
		}
		if source != nil {
			explicitCharset := v.ExplicitCharSet
			er.setMaskingSource(castFunction, source, func(ctx expression.BuildContext, args []expression.Expression) (expression.Expression, error) {
				return buildExplicitCast(ctx, args[0], sourceType.Clone(), explicitCharset)
			})
		}

		er.ctxStack[len(er.ctxStack)-1] = castFunction
		er.ctxNameStk[len(er.ctxNameStk)-1] = types.EmptyName
	case *ast.JSONSumCrc32Expr:
		arg := er.ctxStack[len(er.ctxStack)-1]
		targetTp := v.Tp.DeepCopy()
		jsonSumFunction, err := expression.BuildJSONSumCrc32FunctionWithCheck(er.sctx, arg, targetTp)
		if err != nil {
			er.err = err
			return false
		}

		jsonSumFunction.SetCoercibility(expression.CoercibilityNumeric)
		jsonSumFunction.SetRepertoire(expression.ASCII)
		er.ctxStack[len(er.ctxStack)-1] = jsonSumFunction
		er.ctxNameStk[len(er.ctxNameStk)-1] = types.EmptyName
	case *ast.PatternLikeOrIlikeExpr:
		er.patternLikeOrIlikeToExpression(v)
	case *ast.PatternRegexpExpr:
		er.regexpToScalarFunc(v)
	case *ast.RowExpr:
		er.rowToScalarFunc(v)
	case *ast.PatternInExpr:
		if v.Sel == nil {
			er.inToExpression(len(v.List), v.Not, v.Type.DeepCopy())
		}
	case *ast.PositionExpr:
		withPlanCtx(func(planCtx *exprRewriterPlanCtx) {
			er.positionToScalarFunc(planCtx, v)
		}, "")
	case *ast.IsNullExpr:
		er.isNullToExpression(v)
	case *ast.IsTruthExpr:
		er.isTrueToScalarFunc(v)
	case *ast.DefaultExpr:
		if planCtx := er.planCtx; planCtx != nil {
			er.evalDefaultExprWithPlanCtx(planCtx, v)
		} else if er.sourceTable != nil {
			er.evalDefaultExprForTable(v, er.sourceTable)
		} else {
			er.err = errors.Errorf("Unsupported expr %T when source table not provided", v)
		}
	// TODO: Perhaps we don't need to transcode these back to generic integers/strings
	case *ast.TrimDirectionExpr:
		er.ctxStackAppend(&expression.Constant{
			Value:   types.NewIntDatum(int64(v.Direction)),
			RetType: types.NewFieldType(mysql.TypeTiny),
		}, types.EmptyName)
	case *ast.TimeUnitExpr:
		er.ctxStackAppend(&expression.Constant{
			Value:   types.NewStringDatum(v.Unit.String()),
			RetType: types.NewFieldType(mysql.TypeVarchar),
		}, types.EmptyName)
	case *ast.GetFormatSelectorExpr:
		er.ctxStackAppend(&expression.Constant{
			Value:   types.NewStringDatum(v.Selector.String()),
			RetType: types.NewFieldType(mysql.TypeVarchar),
		}, types.EmptyName)
	case *ast.SetCollationExpr:
		arg := er.ctxStack[len(er.ctxStack)-1]
		// A masking policy may replace the argument: the collation is then
		// applied again to what the expression becomes.
		collation := v.Collate
		reapply := func(ctx expression.BuildContext, arg expression.Expression) (expression.Expression, error) {
			return applyExplicitCollation(ctx, arg, collation)
		}
		if er.sctx.NewCollationEnabled() {
			var collInfo *charset.Collation
			// TODO(bb7133): use charset.ValidCharsetAndCollation when its bug is fixed.
			if collInfo, er.err = collate.GetCollationByName(v.Collate); er.err != nil {
				break
			}
			chs := arg.GetType(er.sctx.GetEvalCtx()).GetCharset()
			// if the field is json, the charset is always utf8mb4.
			if arg.GetType(er.sctx.GetEvalCtx()).GetType() == mysql.TypeJSON {
				chs = mysql.UTF8MB4Charset
			}
			if chs != "" && collInfo.CharsetName != chs {
				mismatch := charset.ErrCollationCharsetMismatch.GenWithStackByArgs(collInfo.Name, chs)
				// The collation may be valid for what a masking policy returns.
				if deferred := er.deferCollation(v, arg, mismatch, reapply); deferred != nil {
					er.ctxStack[len(er.ctxStack)-1] = deferred
					break
				}
				er.err = mismatch
				break
			}
		}
		// SetCollationExpr sets the collation explicitly, even when the evaluation type of the expression is non-string.
		if _, ok := arg.(*expression.Column); ok || arg.GetType(er.sctx.GetEvalCtx()).GetType() == mysql.TypeJSON {
			if arg.GetType(er.sctx.GetEvalCtx()).GetType() == mysql.TypeEnum || arg.GetType(er.sctx.GetEvalCtx()).GetType() == mysql.TypeSet {
				er.err = plannererrors.ErrNotSupportedYet.GenWithStackByArgs("use collate clause for enum or set")
				break
			}
			// Wrap a cast here to avoid changing the original FieldType of the column expression.
			exprType := arg.GetType(er.sctx.GetEvalCtx()).Clone()
			// if arg type is json, we should cast it to longtext if there is collate clause.
			if arg.GetType(er.sctx.GetEvalCtx()).GetType() == mysql.TypeJSON {
				exprType = types.NewFieldType(mysql.TypeLongBlob)
				exprType.SetCharset(mysql.UTF8MB4Charset)
			}
			exprType.SetCollate(v.Collate)
			source := er.maskingSource([]expression.Expression{arg})
			casted := expression.BuildCastFunction(er.sctx, arg, exprType)
			// The cast is built for the length of the original argument.
			er.setMaskingSource(casted, source, func(ctx expression.BuildContext, args []expression.Expression) (expression.Expression, error) {
				return reapply(ctx, args[0])
			})
			arg = casted
			er.ctxStackPop(1)
			er.ctxStackAppend(casted, types.EmptyName)
		} else {
			// For constant and scalar function, we can set its collate directly.
			arg.GetType(er.sctx.GetEvalCtx()).SetCollate(v.Collate)
			if sf, ok := arg.(*expression.ScalarFunction); ok && er.preserveMaskingDependencies {
				// Building the function again derives its collation from its arguments.
				er.planCtx.builder.maskingSources.Wrap(sf, reapply)
			}
		}
		er.ctxStack[len(er.ctxStack)-1].SetCoercibility(expression.CoercibilityExplicit)
		er.ctxStack[len(er.ctxStack)-1].SetCharsetAndCollation(arg.GetType(er.sctx.GetEvalCtx()).GetCharset(), arg.GetType(er.sctx.GetEvalCtx()).GetCollate())
	case *ast.MatchAgainst:
		er.matchAgainstToExpression(v)
	default:
		er.err = errors.Errorf("UnknownType: %T", v)
		return false
	}

	if er.err != nil {
		return false
	}
	if hasOnDupFrame && onDupFrame.valid && er.ctxStackLen() == onDupFrame.stackLen+1 &&
		er.sctx.GetEvalCtx().WarningCount() == onDupFrame.warnCount {
		expr := er.ctxStack[len(er.ctxStack)-1]
		if !expression.IsMutableEffectsExpr(expr) {
			er.onDuplicateMemo.shared.Mark(expr)
			er.onDuplicateMemo.cache[onDupFrame.key] = expr
		}
	}
	return true
}

// buildCtx returns the context to build functions with. A result expression
// that masking may substitute later must not be simplified using the NOT NULL
// constraint of its original columns.
func (er *expressionRewriter) buildCtx() expression.BuildContext {
	if er.preserveMaskingDependencies {
		return maskingProjectionBuildContext{er.sctx}
	}
	return er.sctx
}

// deferCollation handles an explicit collation that is invalid for the charset
// of arg in a result expression. The charset that matters is the one of the
// value a masking policy returns for the columns of arg, so the expression is
// kept without the collation and mismatch is deferred: it is raised when the
// statement is built unless the expression was built again for such a value,
// which validates the collation for it. The statement may build node more than
// once. It returns nil when the error cannot be deferred.
func (er *expressionRewriter) deferCollation(
	node *ast.SetCollationExpr, arg expression.Expression, mismatch error,
	reapply func(expression.BuildContext, expression.Expression) (expression.Expression, error),
) expression.Expression {
	if !er.preserveMaskingDependencies || len(expression.ExtractColumns(arg)) == 0 {
		return nil
	}
	b := er.planCtx.builder
	if sf, ok := arg.(*expression.ScalarFunction); ok {
		if !b.maskingSources.Wrap(sf, reapply) {
			return nil
		}
		b.maskingSources.Defer(sf, node, mismatch)
		return sf
	}
	// A column has no source: keep it in a cast to its own type.
	source := er.maskingSource([]expression.Expression{arg})
	kept, ok := expression.BuildCastFunction(er.sctx, arg, arg.GetType(er.sctx.GetEvalCtx()).Clone()).(*expression.ScalarFunction)
	if !ok {
		return nil
	}
	er.setMaskingSource(kept, source, func(ctx expression.BuildContext, args []expression.Expression) (expression.Expression, error) {
		return reapply(ctx, args[0])
	})
	b.maskingSources.Defer(kept, node, mismatch)
	return kept
}

// buildExplicitCast builds CAST(arg AS tp) as written in the statement.
func buildExplicitCast(ctx expression.BuildContext, arg expression.Expression, tp *types.FieldType, explicitCharset bool) (expression.Expression, error) {
	castFunction, err := expression.BuildCastFunctionWithCheck(ctx, arg, tp, false, explicitCharset)
	if err != nil {
		return nil, err
	}
	if tp.EvalType() == types.ETString {
		castFunction.SetCoercibility(expression.CoercibilityImplicit)
		if tp.GetCharset() == charset.CharsetASCII {
			castFunction.SetRepertoire(expression.ASCII)
		} else {
			castFunction.SetRepertoire(expression.UNICODE)
		}
	} else {
		castFunction.SetCoercibility(expression.CoercibilityNumeric)
		castFunction.SetRepertoire(expression.ASCII)
	}
	return castFunction, nil
}

// applyExplicitCollation builds `arg COLLATE collation` for an argument that
// replaced the one of the statement. The argument may be shared with other
// expressions, so it is always wrapped rather than changed. The cast keeps the
// type of the argument, and with it its length.
func applyExplicitCollation(ctx expression.BuildContext, arg expression.Expression, collation string) (expression.Expression, error) {
	argType := arg.GetType(ctx.GetEvalCtx())
	isJSON := argType.GetType() == mysql.TypeJSON
	if collate.NewCollationEnabled() {
		collInfo, err := collate.GetCollationByName(collation)
		if err != nil {
			return nil, err
		}
		chs := argType.GetCharset()
		if isJSON {
			chs = mysql.UTF8MB4Charset
		}
		if chs != "" && collInfo.CharsetName != chs {
			return nil, charset.ErrCollationCharsetMismatch.GenWithStackByArgs(collInfo.Name, chs)
		}
	}
	if _, ok := arg.(*expression.Column); ok && (argType.GetType() == mysql.TypeEnum || argType.GetType() == mysql.TypeSet) {
		return nil, plannererrors.ErrNotSupportedYet.GenWithStackByArgs("use collate clause for enum or set")
	}
	exprType := argType.Clone()
	if isJSON {
		exprType = types.NewFieldType(mysql.TypeLongBlob)
		exprType.SetCharset(mysql.UTF8MB4Charset)
	}
	exprType.SetCollate(collation)
	casted := expression.BuildCastFunction(ctx, arg, exprType)
	casted.SetCoercibility(expression.CoercibilityExplicit)
	casted.SetCharsetAndCollation(exprType.GetCharset(), exprType.GetCollate())
	return casted, nil
}

// maskingSource returns the arguments a result expression is about to be built
// from. A masking policy may replace a column by a value of another type, and
// the expression is then built again from these arguments rather than from the
// constants and implicit casts chosen for the original column. It returns nil
// when masking cannot apply.
func (er *expressionRewriter) maskingSource(args []expression.Expression) []expression.Expression {
	if !er.preserveMaskingDependencies {
		return nil
	}
	return expression.CloneConstants(args)
}

// setMaskingSource records the source of expr: the arguments returned by
// maskingSource, and how to build expr from such arguments. build must not keep
// anything of this statement or session: the plan holding expr may be cached.
func (er *expressionRewriter) setMaskingSource(
	expr expression.Expression, source []expression.Expression,
	build func(ctx expression.BuildContext, args []expression.Expression) (expression.Expression, error),
) {
	sf, ok := expr.(*expression.ScalarFunction)
	if !ok || source == nil {
		return
	}
	b := er.planCtx.builder
	if b.maskingSources == nil {
		b.maskingSources = &expression.SubstituteSources{}
	}
	b.maskingSources.Set(sf, source, build)
}

// maskingRebuilder returns how to build an expression again from its source:
// build runs as it does for an ordinary expression, with the source as stack
// and the given context.
func maskingRebuilder(build func(er *expressionRewriter)) func(expression.BuildContext, []expression.Expression) (expression.Expression, error) {
	return func(ctx expression.BuildContext, args []expression.Expression) (expression.Expression, error) {
		sub := &expressionRewriter{
			sctx:     ctx,
			ctxStack: slices.Clone(args), ctxNameStk: make([]*types.FieldName, len(args)),
		}
		build(sub)
		if sub.err != nil {
			return nil, sub.err
		}
		return sub.ctxStack[len(sub.ctxStack)-1], nil
	}
}

// newFunctionWithInit chooses which expression.NewFunctionImpl() will be used.
func (er *expressionRewriter) newFunctionWithInit(funcName string, retType *types.FieldType, init expression.ScalarFunctionCallBack, args ...expression.Expression) (ret expression.Expression, err error) {
	buildCtx := er.buildCtx()
	newFunc := expression.NewFunction
	if init != nil {
		ret, err = expression.NewFunctionWithInit(buildCtx, funcName, retType, init, args...)
	} else {
		if er.disableFoldCounter > 0 {
			newFunc = expression.NewFunctionBase
		} else if er.tryFoldCounter > 0 {
			newFunc = expression.NewFunctionTryFold
		}
		source := er.maskingSource(args)
		ret, err = newFunc(buildCtx, funcName, retType, args...)
		// Folding may return an argument, which keeps its own source.
		if err == nil && source != nil && !slices.Contains(args, ret) {
			// The caller's type often belongs to the statement's AST.
			sourceType := retType.Clone()
			er.setMaskingSource(ret, source, func(ctx expression.BuildContext, args []expression.Expression) (expression.Expression, error) {
				return newFunc(ctx, funcName, sourceType, args...)
			})
		}
	}
	if err != nil {
		return
	}
	if scalarFunc, ok := ret.(*expression.ScalarFunction); ok {
		if er.planCtx != nil && er.planCtx.builder != nil {
			er.planCtx.builder.ctx.BuiltinFunctionUsageInc(scalarFunc.Function.PbCode().String())
		}
	}
	return
}

// newFunction is being redirected to newFunctionWithInit.
func (er *expressionRewriter) newFunction(funcName string, retType *types.FieldType, args ...expression.Expression) (ret expression.Expression, err error) {
	return er.newFunctionWithInit(funcName, retType, nil, args...)
}

func (*expressionRewriter) checkTimePrecision(ft *types.FieldType) error {
	if ft.EvalType() == types.ETDuration && ft.GetDecimal() > types.MaxFsp {
		return plannererrors.ErrTooBigPrecision.GenWithStackByArgs(ft.GetDecimal(), "CAST", types.MaxFsp)
	}
	return nil
}

func (er *expressionRewriter) useCache() bool {
	return er.sctx.IsUseCache()
}

// maskingStateWriteFuncArgs maps the functions that keep arguments in observable
// state to the number of those leading arguments. SETVAR is what a user
// variable assignment is rewritten to, and can also be called by name: it
// keeps its value under its name, which is evaluated for every row as well.
// GET_LOCK keeps the lock name in the session and in the lock it holds.
var maskingStateWriteFuncArgs = map[string]int{ast.SetVar: 2, ast.LastInsertId: 1, ast.GetLock: 1, ast.SetVal: 2}

// enterMaskingStateWrite enters (delta 1) or leaves (delta -1) an expression
// that keeps its argument in observable state, including session state and shared
// sequence state. A scalar subquery in the argument is a stored value and masks
// its own result, as in SET and DO.
func (er *expressionRewriter) enterMaskingStateWrite(node ast.Node, delta int) {
	if er.planCtx == nil || er.planCtx.builder == nil {
		return
	}
	switch v := node.(type) {
	case *ast.VariableExpr:
		if v.IsSystem || v.Value == nil {
			return
		}
	case *ast.FuncCallExpr:
		if _, ok := maskingStateWriteFuncArgs[v.FnName.L]; !ok || len(v.Args) == 0 {
			return
		}
	}
	er.planCtx.builder.maskScalarSubqueryValue += delta
}

// checkMaskingStateWrite rejects keeping stored in observable state, including
// session state and shared sequence state, when it reads a column that is masked
// for the current session.
func (er *expressionRewriter) checkMaskingStateWrite(stored expression.Expression, shape string) {
	if er.planCtx == nil || er.planCtx.builder == nil {
		return
	}
	er.err = er.planCtx.builder.checkMaskingPolicyStateWrite(er.ctx, er.planCtx.plan, er.planCtx.insertPlan, stored, shape)
}

func (er *expressionRewriter) rewriteUserVariable(v *ast.VariableExpr) {
	stkLen := len(er.ctxStack)
	name := strings.ToLower(v.Name)
	evalCtx := er.sctx.GetEvalCtx()
	if v.Value != nil {
		if !evalCtx.GetOptionalPropSet().Contains(exprctx.OptPropSessionVars) {
			er.err = errors.Errorf("rewriting user variable requires '%s' in evalCtx", exprctx.OptPropSessionVars.String())
			return
		}

		sessionVars, err := expropt.SessionVarsPropReader{}.GetSessionVars(evalCtx)
		if err != nil {
			er.err = err
			return
		}

		intest.Assert(er.planCtx == nil || sessionVars == er.planCtx.builder.ctx.GetSessionVars())

		if er.checkMaskingStateWrite(er.ctxStack[stkLen-1], "user variable assignment"); er.err != nil {
			return
		}
		tp := er.ctxStack[stkLen-1].GetType(er.sctx.GetEvalCtx())
		er.ctxStack[stkLen-1], er.err = er.newFunction(ast.SetVar, tp,
			expression.DatumToConstant(types.NewDatum(name), mysql.TypeString, 0),
			er.ctxStack[stkLen-1])
		er.ctxNameStk[stkLen-1] = types.EmptyName
		// Store the field type of the variable into SessionVars.UserVarTypes.
		// Normally we can infer the type from SessionVars.User, but we need SessionVars.UserVarTypes when
		// GetVar has not been executed to fill the SessionVars.Users.
		sessionVars.SetUserVarType(name, tp)
		return
	}
	tp, ok := evalCtx.GetUserVarsReader().GetUserVarType(name)
	if !ok {
		tp = types.NewFieldType(mysql.TypeVarString)
		tp.SetFlen(mysql.MaxFieldVarCharLength)
	}
	f, err := er.newFunction(ast.GetVar, tp, expression.DatumToConstant(types.NewStringDatum(name), mysql.TypeString, 0))
	if err != nil {
		er.err = err
		return
	}
	f.SetCoercibility(expression.CoercibilityImplicit)
	er.ctxStackAppend(f, types.EmptyName)
}

func (er *expressionRewriter) rewriteSystemVariable(planCtx *exprRewriterPlanCtx, v *ast.VariableExpr) {
	name := strings.ToLower(v.Name)
	sessionVars := planCtx.builder.ctx.GetSessionVars()
	sysVar := variable.GetSysVar(name)
	if sysVar == nil {
		er.err = variable.ErrUnknownSystemVar.FastGenByArgs(name)
		if err := variable.CheckSysVarIsRemoved(name); err != nil {
			// Removed vars still return an error, but we customize it from
			// "unknown" to an explanation of why it is not supported.
			// This is important so users at least know they had the name correct.
			er.err = err
		}
		return
	}
	if sysVar.IsNoop && !vardef.EnableNoopVariables.Load() {
		// The variable does nothing, append a warning to the statement output.
		sessionVars.StmtCtx.AppendWarning(plannererrors.ErrGettingNoopVariable.FastGenByArgs(sysVar.Name))
	}
	if sem.IsEnabled() && sem.IsInvisibleSysVar(sysVar.Name) {
		err := plannererrors.ErrSpecificAccessDenied.GenWithStackByArgs("RESTRICTED_VARIABLES_ADMIN")
		planCtx.builder.visitInfo = appendDynamicVisitInfo(planCtx.builder.visitInfo, []string{"RESTRICTED_VARIABLES_ADMIN"}, false, err)
	}
	if v.ExplicitScope && !sysVar.HasNoneScope() {
		if v.IsGlobal && !(sysVar.HasGlobalScope() || sysVar.HasInstanceScope()) {
			er.err = variable.ErrIncorrectScope.GenWithStackByArgs(name, "SESSION")
			return
		}
		if v.IsInstance && !sysVar.HasInstanceScope() {
			er.err = variable.ErrIncorrectScope.GenWithStackByArgs(name, "SESSION or GLOBAL")
			return
		}
		if !v.IsGlobal && !v.IsInstance {
			if !sysVar.HasSessionScope() {
				er.err = variable.ErrIncorrectScope.GenWithStackByArgs(name, "GLOBAL")
				return
			}
			if sysVar.InternalSessionVariable {
				er.err = variable.ErrUnknownSystemVar.GenWithStackByArgs(name)
				return
			}
		}
	}
	var val string
	var err error
	if sysVar.HasNoneScope() {
		val = sysVar.Value
	} else if v.IsGlobal || v.IsInstance {
		val, err = sessionVars.GetGlobalSystemVar(er.ctx, name)
	} else {
		val, err = sessionVars.GetSessionOrGlobalSystemVar(er.ctx, name)
	}
	if err != nil {
		er.err = err
		return
	}
	nativeVal, nativeType, nativeFlag := sysVar.GetNativeValType(val)
	e := expression.DatumToConstant(nativeVal, nativeType, nativeFlag)
	switch nativeType {
	case mysql.TypeVarString:
		charset, _ := sessionVars.GetSystemVar(vardef.CharacterSetConnection)
		e.GetType(er.sctx.GetEvalCtx()).SetCharset(charset)
		collate, _ := sessionVars.GetSystemVar(vardef.CollationConnection)
		e.GetType(er.sctx.GetEvalCtx()).SetCollate(collate)
	case mysql.TypeLong, mysql.TypeLonglong:
		e.GetType(er.sctx.GetEvalCtx()).SetCharset(charset.CharsetBin)
		e.GetType(er.sctx.GetEvalCtx()).SetCollate(charset.CollationBin)
	default:
		er.err = errors.Errorf("Not supported type(%x) in GetNativeValType() function", nativeType)
		return
	}
	er.ctxStackAppend(e, types.EmptyName)
}

func (er *expressionRewriter) unaryOpToExpression(v *ast.UnaryOperationExpr) {
	stkLen := len(er.ctxStack)
	var op string
	switch v.Op {
	case opcode.Plus:
		// expression (+ a) is equal to a
		return
	case opcode.Minus:
		op = ast.UnaryMinus
	case opcode.BitNeg:
		op = ast.BitNeg
	case opcode.Not, opcode.Not2:
		op = ast.UnaryNot
	default:
		er.err = errors.Errorf("Unknown Unary Op %T", v.Op)
		return
	}
	if expression.GetRowLen(er.ctxStack[stkLen-1]) != 1 {
		er.err = expression.ErrOperandColumns.GenWithStackByArgs(1)
		return
	}
	er.ctxStack[stkLen-1], er.err = er.newFunction(op, v.Type.DeepCopy(), er.ctxStack[stkLen-1])
	er.ctxNameStk[stkLen-1] = types.EmptyName
}

func (er *expressionRewriter) binaryOpToExpression(v *ast.BinaryOperationExpr) {
	stkLen := len(er.ctxStack)
	var function expression.Expression
	switch v.Op {
	case opcode.EQ, opcode.NE, opcode.NullEQ, opcode.GT, opcode.GE, opcode.LT, opcode.LE:
		function, er.err = er.constructBinaryOpFunction(er.ctxStack[stkLen-2], er.ctxStack[stkLen-1],
			v.Op.String())
	default:
		lLen := expression.GetRowLen(er.ctxStack[stkLen-2])
		rLen := expression.GetRowLen(er.ctxStack[stkLen-1])
		if lLen != 1 || rLen != 1 {
			er.err = expression.ErrOperandColumns.GenWithStackByArgs(1)
			return
		}
		function, er.err = er.newFunction(v.Op.String(), types.NewFieldType(mysql.TypeUnspecified), er.ctxStack[stkLen-2:]...)
	}
	if er.err != nil {
		return
	}
	er.ctxStackPop(2)
	er.ctxStackAppend(function, types.EmptyName)
}

func (er *expressionRewriter) notToExpression(hasNot bool, op string, tp *types.FieldType,
	args ...expression.Expression) expression.Expression {
	opFunc, err := er.newFunction(op, tp, args...)
	if err != nil {
		er.err = err
		return nil
	}
	if !hasNot {
		return opFunc
	}

	opFunc, err = er.newFunction(ast.UnaryNot, tp, opFunc)
	if err != nil {
		er.err = err
		return nil
	}
	return opFunc
}

func (er *expressionRewriter) isNullToExpression(v *ast.IsNullExpr) {
	stkLen := len(er.ctxStack)
	if expression.GetRowLen(er.ctxStack[stkLen-1]) != 1 {
		er.err = expression.ErrOperandColumns.GenWithStackByArgs(1)
		return
	}
	function := er.notToExpression(v.Not, ast.IsNull, v.Type.DeepCopy(), er.ctxStack[stkLen-1])
	er.ctxStackPop(1)
	er.ctxStackAppend(function, types.EmptyName)
}

func (er *expressionRewriter) positionToScalarFunc(planCtx *exprRewriterPlanCtx, v *ast.PositionExpr) {
	intest.AssertNotNil(planCtx)
	pos := v.N
	str := strconv.Itoa(pos)
	if v.P != nil {
		stkLen := len(er.ctxStack)
		val := er.ctxStack[stkLen-1]
		intNum, isNull, err := expression.GetIntFromConstant(er.sctx.GetEvalCtx(), val)
		str = "?"
		if err == nil {
			if isNull {
				return
			}
			pos = intNum
			er.ctxStackPop(1)
		}
		er.err = err
	}
	if er.err == nil && pos > 0 && pos <= er.schema.Len() && !er.schema.Columns[pos-1].IsHidden {
		er.ctxStackAppend(er.schema.Columns[pos-1], er.names[pos-1])
	} else {
		er.err = plannererrors.ErrUnknownColumn.GenWithStackByArgs(str, clauseMsg[planCtx.builder.curClause])
	}
}

func (er *expressionRewriter) isTrueToScalarFunc(v *ast.IsTruthExpr) {
	stkLen := len(er.ctxStack)
	op := ast.IsTruthWithoutNull
	if v.True == 0 {
		op = ast.IsFalsity
	}
	if expression.GetRowLen(er.ctxStack[stkLen-1]) != 1 {
		er.err = expression.ErrOperandColumns.GenWithStackByArgs(1)
		return
	}
	function := er.notToExpression(v.Not, op, v.Type.DeepCopy(), er.ctxStack[stkLen-1])
	er.ctxStackPop(1)
	er.ctxStackAppend(function, types.EmptyName)
}

// inToExpression converts in expression to a scalar function. The argument lLen means the length of in list.
// The argument not means if the expression is not in. The tp stands for the expression type, which is always bool.
// a in (b, c, d) will be rewritten as `(a = b) or (a = c) or (a = d)`.
func (er *expressionRewriter) inToExpression(lLen int, not bool, tp *types.FieldType) {
	stkLen := len(er.ctxStack)
	l := expression.GetRowLen(er.ctxStack[stkLen-lLen-1])
	for i := range lLen {
		if l != expression.GetRowLen(er.ctxStack[stkLen-lLen+i]) {
			er.err = expression.ErrOperandColumns.GenWithStackByArgs(l)
			return
		}
	}
	args := er.ctxStack[stkLen-lLen-1:]
	source := er.maskingSource(args)
	leftFt := args[0].GetType(er.sctx.GetEvalCtx())
	leftEt, leftIsNull := leftFt.EvalType(), leftFt.GetType() == mysql.TypeNull
	if leftIsNull {
		er.ctxStackPop(lLen + 1)
		er.ctxStackAppend(expression.NewNull(), types.EmptyName)
		return
	}
	if leftEt == types.ETInt {
		for i := 1; i < len(args); i++ {
			if c, ok := args[i].(*expression.Constant); ok {
				var isExceptional bool
				if expression.MaybeOverOptimized4PlanCache(er.sctx, c) {
					if c.GetType(er.sctx.GetEvalCtx()).EvalType() == types.ETInt {
						continue // no need to refine it
					}
					er.sctx.SetSkipPlanCache(fmt.Sprintf("'%v' may be converted to INT", c.StringWithCtx(er.sctx.GetEvalCtx(), errors.RedactLogDisable)))
					if err := expression.RemoveMutableConst(er.sctx, c); err != nil {
						er.err = err
						return
					}
				}
				args[i], isExceptional = expression.RefineComparedConstant(er.sctx, *leftFt, c, opcode.EQ)
				if isExceptional {
					args[i] = c
				}
			}
		}
	}
	allSameType := true
	for _, arg := range args[1:] {
		if arg.GetType(er.sctx.GetEvalCtx()).GetType() != mysql.TypeNull && expression.GetAccurateCmpType(er.sctx.GetEvalCtx(), args[0], arg) != leftEt {
			allSameType = false
			break
		}
	}
	var function expression.Expression
	if allSameType && l == 1 && lLen > 1 {
		function = er.notToExpression(not, ast.In, tp, er.ctxStack[stkLen-lLen-1:]...)
	} else {
		// If we rewrite IN to EQ, we need to decide what's the collation EQ uses.
		coll := er.deriveCollationForIn(l, lLen, args)
		if er.err != nil {
			return
		}
		er.castCollationForIn(l, lLen, stkLen, coll)
		eqFunctions := make([]expression.Expression, 0, lLen)
		for i := stkLen - lLen; i < stkLen; i++ {
			expr, err := er.constructBinaryOpFunction(args[0], er.ctxStack[i], ast.EQ)
			if err != nil {
				er.err = err
				return
			}
			eqFunctions = append(eqFunctions, expr)
		}
		function = expression.ComposeDNFCondition(er.sctx, eqFunctions...)
		if not {
			var err error
			function, err = er.newFunction(ast.UnaryNot, tp, function)
			if err != nil {
				er.err = err
				return
			}
		}
	}
	if source != nil {
		sourceType := tp.Clone()
		er.setMaskingSource(function, source, maskingRebuilder(func(sub *expressionRewriter) { sub.inToExpression(lLen, not, sourceType) }))
	}
	er.ctxStackPop(lLen + 1)
	er.ctxStackAppend(function, types.EmptyName)
}

// deriveCollationForIn derives collation for in expression.
// We don't handle the cases if the element is a tuple, such as (a, b, c) in ((x1, y1, z1), (x2, y2, z2)).
func (er *expressionRewriter) deriveCollationForIn(colLen int, _ int, args []expression.Expression) *expression.ExprCollation {
	if colLen == 1 {
		// a in (x, y, z) => coll[0]
		coll2, err := expression.CheckAndDeriveCollationFromExprs(er.sctx, "IN", types.ETInt, args...)
		er.err = err
		if er.err != nil {
			return nil
		}
		return coll2
	}
	return nil
}

// castCollationForIn casts collation info for arguments in the `in clause` to make sure the used collation is correct after we
// rewrite it to equal expression.
func (er *expressionRewriter) castCollationForIn(colLen int, elemCnt int, stkLen int, coll *expression.ExprCollation) {
	// We don't handle the cases if the element is a tuple, such as (a, b, c) in ((x1, y1, z1), (x2, y2, z2)).
	if colLen != 1 {
		return
	}
	if !er.sctx.NewCollationEnabled() {
		// See https://github.com/pingcap/tidb/issues/52772
		// This function will apply CoercibilityExplicit to the casted expression, but some checks(during ColumnSubstituteImpl) is missed when the new
		// collation is disabled, then lead to panic.
		// To work around this issue, we can skip the function, it should be good since the collation is disabled.
		return
	}
	for i := stkLen - elemCnt; i < stkLen; i++ {
		// todo: consider refining the code and reusing expression.BuildCollationFunction here
		if er.ctxStack[i].GetType(er.sctx.GetEvalCtx()).EvalType() == types.ETString {
			rowFunc, ok := er.ctxStack[i].(*expression.ScalarFunction)
			if ok && rowFunc.FuncName.String() == ast.RowFunc {
				continue
			}
			// Don't convert it if it's charset is binary. So that we don't convert 0x12 to a string.
			if er.ctxStack[i].GetType(er.sctx.GetEvalCtx()).GetCollate() == coll.Collation {
				continue
			}
			tp := er.ctxStack[i].GetType(er.sctx.GetEvalCtx()).Clone()
			if er.ctxStack[i].GetType(er.sctx.GetEvalCtx()).Hybrid() {
				if !(expression.GetAccurateCmpType(er.sctx.GetEvalCtx(), er.ctxStack[stkLen-elemCnt-1], er.ctxStack[i]) == types.ETString) {
					continue
				}
				tp = types.NewFieldType(mysql.TypeVarString)
			} else if coll.Charset == charset.CharsetBin {
				// When cast character string to binary string, if we still use fixed length representation,
				// then 0 padding will be used, which can affect later execution.
				// e.g. https://github.com/pingcap/tidb/pull/35053#pullrequestreview-1008757770 gives an unexpected case.
				// On the other hand, we can not directly return origin expr back,
				// since we need binary collation to do string comparison later.
				// Here we use VarString type of cast, i.e `cast(a as binary)`, to avoid this problem.
				tp.SetType(mysql.TypeVarString)
			}
			tp.SetCharset(coll.Charset)
			tp.SetCollate(coll.Collation)
			er.ctxStack[i] = expression.BuildCastFunction(er.sctx, er.ctxStack[i], tp)
			er.ctxStack[i].SetCoercibility(expression.CoercibilityExplicit)
		}
	}
}

func (er *expressionRewriter) caseToExpression(v *ast.CaseExpr) {
	stkLen := len(er.ctxStack)
	argsLen := 2 * len(v.WhenClauses)
	if v.ElseClause != nil {
		argsLen++
	}
	er.err = expression.CheckArgsNotMultiColumnRow(er.ctxStack[stkLen-argsLen:]...)
	if er.err != nil {
		return
	}

	// value                          -> ctxStack[stkLen-argsLen-1]
	// when clause(condition, result) -> ctxStack[stkLen-argsLen:stkLen-1];
	// else clause                    -> ctxStack[stkLen-1]
	var args []expression.Expression
	if v.Value != nil {
		// args:  eq scalar func(args: value, condition1), result1,
		//        eq scalar func(args: value, condition2), result2,
		//        ...
		//        else clause
		value := er.ctxStack[stkLen-argsLen-1]
		args = make([]expression.Expression, 0, argsLen)
		for i := stkLen - argsLen; i < stkLen-1; i += 2 {
			arg, err := er.newFunction(ast.EQ, types.NewFieldType(mysql.TypeTiny), value, er.ctxStack[i])
			if err != nil {
				er.err = err
				return
			}
			args = append(args, arg)
			args = append(args, er.ctxStack[i+1])
		}
		if v.ElseClause != nil {
			args = append(args, er.ctxStack[stkLen-1])
		}
		argsLen++ // for trimming the value element later
	} else {
		// args:  condition1, result1,
		//        condition2, result2,
		//        ...
		//        else clause
		args = er.ctxStack[stkLen-argsLen:]
	}
	function, err := er.newFunction(ast.Case, v.Type.DeepCopy(), args...)
	if err != nil {
		er.err = err
		return
	}
	er.ctxStackPop(argsLen)
	er.ctxStackAppend(function, types.EmptyName)
}

func (er *expressionRewriter) patternLikeOrIlikeToExpression(v *ast.PatternLikeOrIlikeExpr) {
	l := len(er.ctxStack)
	er.err = expression.CheckArgsNotMultiColumnRow(er.ctxStack[l-2:]...)
	if er.err != nil {
		return
	}

	escape := v.Escape
	evalCtx := er.sctx.GetEvalCtx()
	if !v.EscapeExplicit && evalCtx.SQLMode().HasNoBackslashEscapesMode() &&
		evalCtx.GetOptionalPropSet().Contains(exprctx.OptPropSessionVars) {
		sessionVars, err := expropt.SessionVarsPropReader{}.GetSessionVars(evalCtx)
		if err != nil {
			er.err = err
			return
		}
		if sessionVars.EnableNoBackslashEscapesInLike {
			escape = 0
		}
	}

	char, col := er.sctx.GetCharsetInfo()
	var function expression.Expression
	fieldType := &types.FieldType{}
	isPatternExactMatch := false
	// Treat predicate 'like' or 'ilike' the same way as predicate '=' when it is an exact match and new collation is not enabled.
	if patExpression, ok := er.ctxStack[l-1].(*expression.Constant); ok && !er.sctx.NewCollationEnabled() {
		patString, isNull, err := patExpression.EvalString(er.sctx.GetEvalCtx(), chunk.Row{})
		if err != nil {
			er.err = err
			return
		}
		if !isNull {
			patValue, patTypes := stringutil.CompilePattern(patString, escape)
			if stringutil.IsExactMatch(patTypes) && er.ctxStack[l-2].GetType(er.sctx.GetEvalCtx()).EvalType() == types.ETString {
				op := ast.EQ
				if v.Not {
					op = ast.NE
				}
				types.DefaultTypeForValue(string(patValue), fieldType, char, col)
				function, er.err = er.constructBinaryOpFunction(er.ctxStack[l-2],
					&expression.Constant{Value: types.NewStringDatum(string(patValue)), RetType: fieldType},
					op)
				isPatternExactMatch = true
			}
		}
	}
	if !isPatternExactMatch {
		funcName := ast.Like
		if !v.IsLike {
			funcName = ast.Ilike
		}
		types.DefaultTypeForValue(int(escape), fieldType, char, col)
		function = er.notToExpression(v.Not, funcName, v.Type.DeepCopy(),
			er.ctxStack[l-2], er.ctxStack[l-1], &expression.Constant{Value: types.NewIntDatum(int64(escape)), RetType: fieldType})
	}

	er.ctxStackPop(2)
	er.ctxStackAppend(function, types.EmptyName)
}

func (er *expressionRewriter) matchAgainstToExpression(v *ast.MatchAgainst) {
	// Both the column expressions and Against expression have been visited
	// and pushed onto the ctxStack. The stack layout is:
	// [..., col1, col2, ..., colN, against]
	numCols := len(v.ColumnNames)
	stackLen := len(er.ctxStack)
	if stackLen < numCols+1 {
		er.err = errors.Errorf("Unexpected stack length for MatchAgainst: %d", stackLen)
		return
	}

	// Default behavior (Alt-disabled or Alt-enabled round 1) is to emit the
	// native FTSMysqlMatchAgainst builtin. The alternative-rounds driver flips
	// AlternativeLogicalPlanFTSLikeFallback to true and re-runs the build
	// only when round 1 reported a direct-boolean-context MATCH that the
	// native builtin cannot serve (no FTS index on a TiFlash replica /
	// modifier not pushdown-supported). In that second pass the rewriter
	// emits ILIKE for direct-boolean-context MATCH only — scoring contexts
	// (SELECT field list / ORDER BY) and scalar predicate positions
	// (IS NULL, comparisons, CASE, arithmetic) need the float relevance
	// score, so they keep using the native builtin and will error at
	// execution if no FTS index exists there.
	//
	// "Direct boolean context" requires that every ancestor up to the
	// WHERE/HAVING/ON root is AND/OR/NOT/parens — see inDirectMatchBooleanContext.
	// Limiting the LIKE rewrite to that subset preserves the 0/1-vs-float
	// distinction: in scalar positions, `MATCH(...) IS NULL`, `MATCH(...) > 0.5`,
	// etc. would silently produce wrong rows if the LIKE rewrite's integer
	// result were substituted for the native float score.
	//
	// Round 1 also has to record viability before committing to native: if
	// any boolean-context MATCH is non-viable, the resulting plan would
	// fail at execution. The rewriter records that on the planBuilder so the
	// round driver can invalidate the plan and trigger the fallback round.
	// Round 1 additionally records that a direct-boolean-context MATCH was
	// seen so the driver runs the LIKE round for cost competition even when
	// round 1's native plan is executable.
	useLikeFallback := false
	if er.planCtx != nil && er.planCtx.builder != nil && er.planCtx.builder.ctx != nil {
		sessVars := er.planCtx.builder.ctx.GetSessionVars()
		if er.inDirectMatchBooleanContext() {
			if sessVars.StmtCtx.AlternativeLogicalPlanFTSLikeFallback {
				// fts-like-fallback round: boolean-context MATCH rewrites to ILIKE.
				useLikeFallback = true
			} else if sessVars.EnableAlternativeLogicalPlans {
				// Round 1 (native). Mark the build so the driver runs the LIKE
				// round and cost-compares its plan against round 1's. If this
				// MATCH cannot run natively, also mark the build as non-viable
				// so the driver discards round 1's plan; the rewrite continues
				// with the native builtin to keep round 1 internally consistent.
				er.planCtx.builder.MarkPredicateMatch()
				if !er.ftsNativeViable(v.Modifier, numCols, stackLen) {
					er.planCtx.builder.MarkNonViableFTSMatch()
				}
			}
		}
	}

	if useLikeFallback {
		er.matchAgainstToLike(v, numCols, stackLen)
	} else {
		er.matchAgainstToBuiltin(v, numCols, stackLen)
	}
}

// ftsNativeViable reports whether the MATCH(...) currently being rewritten
// can be served on TiFlash by the native FTSMysqlMatchAgainst builtin. It
// walks the resolved column FieldNames sitting on ctxNameStk (stack layout is
// [..., col1, ..., colN, against]) and requires for each column:
//   - the originating table has an available TiFlash replica;
//   - the column is covered by a public FULLTEXT index on that table.
//
// In addition, the modifier must be the default natural-language mode. Boolean
// mode and WITH QUERY EXPANSION are not encoded in the tipb pushdown today
// (only ScalarFuncSig_FTSMatchExpression is emitted regardless of modifier),
// so a native plan that wins on cost would execute on TiFlash with the modifier
// silently dropped. Until the modifier is carried in the pushdown protocol, we
// treat those modifiers as non-viable for native pushdown.
func (er *expressionRewriter) ftsNativeViable(modifier ast.FulltextSearchModifier, numCols, stackLen int) bool {
	if numCols <= 0 {
		return false
	}
	if !ftsModifierAllowsNativePushdown(modifier) {
		return false
	}
	builder := er.planCtx.builder
	sessVars := builder.ctx.GetSessionVars()
	nameStart := stackLen - numCols - 1
	for i := range numCols {
		name := er.ctxNameStk[nameStart+i]
		if name == nil {
			return false
		}
		tblName := name.OrigTblName
		if tblName.L == "" {
			tblName = name.TblName
		}
		if tblName.L == "" {
			return false
		}
		dbName := name.DBName
		if dbName.L == "" {
			dbName = ast.NewCIStr(sessVars.CurrentDB)
		}
		tblInfo, err := builder.is.TableInfoByName(dbName, tblName)
		if err != nil {
			return false
		}
		if tblInfo.TiFlashReplica == nil || !tblInfo.TiFlashReplica.Available || tblInfo.TiFlashReplica.Count == 0 {
			return false
		}
		colName := name.OrigColName
		if colName.L == "" {
			colName = name.ColName
		}
		if !tableHasPublicFTSIndexOnColumn(tblInfo, colName.L) {
			return false
		}
	}
	return true
}

// ftsModifierAllowsNativePushdown reports whether an FTS modifier can be
// safely served by the native FTSMysqlMatchAgainst builtin pushed to TiFlash.
// Today the tipb pushdown encodes only ScalarFuncSig_FTSMatchExpression and
// drops the modifier, so any non-default modifier would be executed by TiFlash
// as natural-language mode, silently producing wrong results. Only the default
// (natural-language, no query expansion) modifier is currently safe.
func ftsModifierAllowsNativePushdown(modifier ast.FulltextSearchModifier) bool {
	return !modifier.IsBooleanMode() && !modifier.WithQueryExpansion()
}

// tableHasPublicFTSIndexOnColumn reports whether tblInfo has a public FULLTEXT
// index covering the given column. TiDB's FULLTEXT index is single-column, so
// each column in MATCH(...) needs its own FTS index for the native path to be
// viable.
func tableHasPublicFTSIndexOnColumn(tblInfo *model.TableInfo, columnNameL string) bool {
	for _, idx := range tblInfo.Indices {
		if idx.FullTextInfo == nil || !idx.IsPublic() {
			continue
		}
		if idx.FindColumnByName(columnNameL) != nil {
			return true
		}
	}
	return false
}

// matchAgainstToBuiltin converts MATCH...AGAINST to the FTSMysqlMatchAgainst
// builtin scalar function which can be pushed down to TiFlash for execution
// against a fulltext index.
func (er *expressionRewriter) matchAgainstToBuiltin(v *ast.MatchAgainst, numCols, stackLen int) {
	// Reject non-default modifiers when native is the final plan. The tipb
	// pushdown protocol (see expression/distsql_builtin.go for the explicit
	// note) does not serialize the FTS modifier, so TiFlash would silently
	// execute Boolean-mode / query-expansion searches as natural-language
	// mode. Until the modifier rides through pushdown, refuse to emit
	// native here unless the alt-rounds driver is expected to discard this
	// emission and rebuild via the fts-like-fallback round (which handles
	// Boolean mode correctly via ILIKE; query expansion still errors there
	// with a specific message).
	if !ftsModifierAllowsNativePushdown(v.Modifier) && !er.matchHasLikeFallbackRescue() {
		er.err = expression.ErrNotSupportedYet.GenWithStackByArgs(
			"MATCH...AGAINST with this modifier on the native FTS path (modifier is not carried through pushdown to TiFlash)")
		return
	}

	against := er.ctxStack[stackLen-1]
	cols := er.ctxStack[stackLen-numCols-1 : stackLen-1]

	args := make([]expression.Expression, 0, 1+numCols)
	args = append(args, against)
	args = append(args, cols...)

	er.ctxStackPop(numCols + 1)
	fn, err := er.newFunction(ast.FTSMysqlMatchAgainst, &v.Type, args...)
	if err != nil {
		er.err = err
		return
	}
	sf, ok := fn.(*expression.ScalarFunction)
	if !ok {
		er.err = errors.Errorf("unexpected expression type for %s: %T", ast.FTSMysqlMatchAgainst, fn)
		return
	}
	if err := expression.SetFTSMysqlMatchAgainstModifier(sf, v.Modifier); err != nil {
		er.err = err
		return
	}
	er.ctxStackAppend(fn, types.EmptyName)
}

// matchAgainstToLike converts MATCH...AGAINST to LIKE predicates as a
// fallback when the native FTS pushdown path is not viable.
func (er *expressionRewriter) matchAgainstToLike(v *ast.MatchAgainst, numCols, stackLen int) {
	againstExpr := er.ctxStack[stackLen-1]

	constExpr, ok := againstExpr.(*expression.Constant)
	if !ok {
		er.err = expression.ErrNotSupportedYet.GenWithStackByArgs("MATCH...AGAINST with non-constant search string")
		return
	}

	// The LIKE fallback bakes the search value into the produced plan — either
	// as ILIKE pattern constants (non-NULL case) or as a Constant(NULL)
	// short-circuit. A cached plan would reuse the first execution's baked
	// value for later executions, producing wrong results whenever the AGAINST
	// argument is mutable: a `?` parameter marker, a user variable, or another
	// deferred expression. In particular, a NULL first bind would bake a
	// Constant(NULL) plan and reuse it for a later non-NULL bind. Mark the
	// plan non-cacheable here, before the NULL fast-path and before Eval, so
	// the skip applies uniformly across all branches below.
	if expression.MaybeOverOptimized4PlanCache(er.sctx, constExpr) {
		er.sctx.SetSkipPlanCache("MATCH...AGAINST LIKE fallback bakes a mutable search string into plan constants")
	}

	// Reject non-string matched columns before any value-based branch so the
	// column-type error always wins. In current architecture round 1's
	// matchAgainstToBuiltin → getFunction (builtin_fts.go) already rejects
	// non-string columns before round 2 (this function) can run, but keep
	// the check here too as defense in depth: the LIKE fallback's own NULL
	// fast-path and strict-subset validator below should never accept a
	// non-string column, regardless of any future code path that might
	// reach this function around round 1.
	columns := make([]expression.Expression, numCols)
	for i := range numCols {
		col := er.ctxStack[stackLen-numCols-1+i]
		if col.GetType(er.sctx.GetEvalCtx()).EvalType() != types.ETString {
			er.err = expression.ErrNotSupportedYet.GenWithStackByArgs("Doesn't support match search on a non-string column without fulltext index")
			return
		}
		columns[i] = col
	}

	searchText, err := constExpr.Eval(er.sctx.GetEvalCtx(), chunk.Row{})
	if err != nil {
		er.err = err
		return
	}

	if searchText.IsNull() {
		// NULL search yields NULL in MySQL FTS semantics
		// (builtin_fts.go evalReal returns isNull=true for NULL args), so we
		// emit Constant(NULL) rather than Constant(0). This preserves
		// three-valued logic under NOT — NOT NULL = NULL filters the row —
		// and under IS NULL / IS NOT NULL. A literal Constant(0) would make
		// NOT(MATCH...) admit every row when the search is NULL, diverging
		// from native semantics.
		er.ctxStackPop(numCols + 1)
		er.ctxStackAppend(&expression.Constant{
			Value:   types.Datum{},
			RetType: types.NewFieldType(mysql.TypeTiny),
		}, types.EmptyName)
		return
	}

	if searchText.Kind() != types.KindString {
		er.err = expression.ErrNotSupportedYet.GenWithStackByArgs("MATCH...AGAINST with non-string search expression")
		return
	}

	// The LIKE fallback only translates a strict subset of MySQL FTS search
	// strings (alphanumeric words, optionally prefixed with + or - in boolean
	// mode). Anything outside that subset would tokenize differently in MySQL
	// FTS than a substring LIKE match, so refuse it here. If the same MATCH
	// is independently native-viable (FTS index + supported modifier),
	// delegate to the native builtin so TiFlash serves it correctly; otherwise
	// surface the error to the user.
	if err := expression.ValidateFTSSearchStringForLikeFallback(searchText.GetString(), v.Modifier); err != nil {
		if er.ftsNativeViable(v.Modifier, numCols, stackLen) {
			er.matchAgainstToBuiltin(v, numCols, stackLen)
			return
		}
		er.err = err
		return
	}

	er.ctxStackPop(numCols + 1)

	result, err := er.convertMatchAgainstToLike(columns, searchText.GetString(), v.Modifier)
	if err != nil {
		er.err = err
		return
	}

	er.ctxStackAppend(result, types.EmptyName)
}

func (er *expressionRewriter) regexpToScalarFunc(v *ast.PatternRegexpExpr) {
	l := len(er.ctxStack)
	er.err = expression.CheckArgsNotMultiColumnRow(er.ctxStack[l-2:]...)
	if er.err != nil {
		return
	}
	function := er.notToExpression(v.Not, ast.Regexp, v.Type.DeepCopy(), er.ctxStack[l-2], er.ctxStack[l-1])
	er.ctxStackPop(2)
	er.ctxStackAppend(function, types.EmptyName)
}

func (er *expressionRewriter) rowToScalarFunc(v *ast.RowExpr) {
	stkLen := len(er.ctxStack)
	length := len(v.Values)
	rows := make([]expression.Expression, 0, length)
	for i := stkLen - length; i < stkLen; i++ {
		rows = append(rows, er.ctxStack[i])
	}
	er.ctxStackPop(length)
	function, err := er.newFunction(ast.RowFunc, rows[0].GetType(er.sctx.GetEvalCtx()), rows...)
	if err != nil {
		er.err = err
		return
	}
	er.ctxStackAppend(function, types.EmptyName)
}

func (er *expressionRewriter) wrapExpWithCast() (expr, lexp, rexp expression.Expression) {
	stkLen := len(er.ctxStack)
	expr, lexp, rexp = er.ctxStack[stkLen-3], er.ctxStack[stkLen-2], er.ctxStack[stkLen-1]
	var castFunc func(expression.BuildContext, expression.Expression) expression.Expression
	switch expression.ResolveType4Between(er.sctx.GetEvalCtx(), [3]expression.Expression{expr, lexp, rexp}) {
	case types.ETInt:
		expr = expression.WrapWithCastAsInt(er.sctx, expr, nil)
		lexp = expression.WrapWithCastAsInt(er.sctx, lexp, nil)
		rexp = expression.WrapWithCastAsInt(er.sctx, rexp, nil)
		return
	case types.ETReal:
		castFunc = expression.WrapWithCastAsReal
	case types.ETDecimal:
		castFunc = expression.WrapWithCastAsDecimal
	case types.ETString:
		castFunc = func(ctx expression.BuildContext, e expression.Expression) expression.Expression {
			// string kind expression do not need cast
			if e.GetType(er.sctx.GetEvalCtx()).EvalType().IsStringKind() {
				return e
			}
			return expression.WrapWithCastAsString(ctx, e)
		}
	case types.ETDuration:
		expr = expression.WrapWithCastAsTime(er.sctx, expr, types.NewFieldType(mysql.TypeDuration))
		lexp = expression.WrapWithCastAsTime(er.sctx, lexp, types.NewFieldType(mysql.TypeDuration))
		rexp = expression.WrapWithCastAsTime(er.sctx, rexp, types.NewFieldType(mysql.TypeDuration))
		return
	case types.ETDatetime:
		expr = expression.WrapWithCastAsTime(er.sctx, expr, types.NewFieldType(mysql.TypeDatetime))
		lexp = expression.WrapWithCastAsTime(er.sctx, lexp, types.NewFieldType(mysql.TypeDatetime))
		rexp = expression.WrapWithCastAsTime(er.sctx, rexp, types.NewFieldType(mysql.TypeDatetime))
		return
	default:
		return
	}

	expr = castFunc(er.sctx, expr)
	lexp = castFunc(er.sctx, lexp)
	rexp = castFunc(er.sctx, rexp)
	return
}

func (er *expressionRewriter) betweenToExpression(not bool, tp *types.FieldType) {
	stkLen := len(er.ctxStack)
	er.err = expression.CheckArgsNotMultiColumnRow(er.ctxStack[stkLen-3:]...)
	if er.err != nil {
		return
	}

	source := er.maskingSource(er.ctxStack[stkLen-3:])
	expr, lexp, rexp := er.wrapExpWithCast()

	coll, err := expression.CheckAndDeriveCollationFromExprs(er.sctx, "BETWEEN", types.ETInt, expr, lexp, rexp)
	er.err = err
	if er.err != nil {
		return
	}

	// Handle enum or set. We need to know their real type to decide whether to cast them.
	lt := expression.GetAccurateCmpType(er.sctx.GetEvalCtx(), expr, lexp)
	rt := expression.GetAccurateCmpType(er.sctx.GetEvalCtx(), expr, rexp)
	enumOrSetRealTypeIsStr := lt != types.ETInt && rt != types.ETInt

	expr = expression.BuildCastCollationFunction(er.sctx, expr, coll, enumOrSetRealTypeIsStr)
	lexp = expression.BuildCastCollationFunction(er.sctx, lexp, coll, enumOrSetRealTypeIsStr)
	rexp = expression.BuildCastCollationFunction(er.sctx, rexp, coll, enumOrSetRealTypeIsStr)

	var l, r expression.Expression
	buildCtx := er.buildCtx()
	l, er.err = expression.NewFunction(buildCtx, ast.GE, tp, expr, lexp)
	if er.err != nil {
		return
	}
	r, er.err = expression.NewFunction(buildCtx, ast.LE, tp, expr, rexp)
	if er.err != nil {
		return
	}
	function, err := er.newFunction(ast.LogicAnd, tp, l, r)
	if err != nil {
		er.err = err
		return
	}
	if not {
		function, err = er.newFunction(ast.UnaryNot, tp, function)
		if err != nil {
			er.err = err
			return
		}
	}
	if source != nil {
		sourceType := tp.Clone()
		er.setMaskingSource(function, source, maskingRebuilder(func(sub *expressionRewriter) { sub.betweenToExpression(not, sourceType) }))
	}
	er.ctxStackPop(3)
	er.ctxStackAppend(function, types.EmptyName)
}

// rewriteFuncCall handles a FuncCallExpr and generates a customized function.
// It should return true if for the given FuncCallExpr a rewrite is performed so that original behavior is skipped.
// Otherwise it should return false to indicate (the caller) that original behavior needs to be performed.
func (er *expressionRewriter) rewriteFuncCall(v *ast.FuncCallExpr) bool {
	switch v.FnName.L {
	// when column is not null, ifnull on such column can be optimized to a cast.
	case ast.Ifnull:
		if len(v.Args) != 2 {
			er.err = expression.ErrIncorrectParameterCount.GenWithStackByArgs(v.FnName.O)
			return true
		}
		stackLen := len(er.ctxStack)
		lhs := er.ctxStack[stackLen-2]
		rhs := er.ctxStack[stackLen-1]
		col, isColumn := lhs.(*expression.Column)
		var isEnumSet bool
		if lhs.GetType(er.sctx.GetEvalCtx()).GetType() == mysql.TypeEnum || lhs.GetType(er.sctx.GetEvalCtx()).GetType() == mysql.TypeSet {
			isEnumSet = true
		}
		// if expr1 is a column with not null flag, then we can optimize it as a cast.
		if !er.preserveMaskingDependencies && isColumn && !isEnumSet && mysql.HasNotNullFlag(col.RetType.GetFlag()) {
			retTp, err := expression.InferType4ControlFuncs(er.sctx, ast.Ifnull, lhs, rhs)
			if err != nil {
				er.err = err
				return true
			}
			retTp.AddFlag((lhs.GetType(er.sctx.GetEvalCtx()).GetFlag() & mysql.NotNullFlag) | (rhs.GetType(er.sctx.GetEvalCtx()).GetFlag() & mysql.NotNullFlag))
			if lhs.GetType(er.sctx.GetEvalCtx()).GetType() == mysql.TypeNull && rhs.GetType(er.sctx.GetEvalCtx()).GetType() == mysql.TypeNull {
				retTp.SetType(mysql.TypeNull)
				retTp.SetFlen(0)
				retTp.SetDecimal(0)
				types.SetBinChsClnFlag(retTp)
			}
			lhsTp := lhs.GetType(er.sctx.GetEvalCtx())
			// Keep the IFNULL call when its inferred return type differs from the non-null column.
			// Replacing it with CAST can change comparison semantics for mixed-type expressions.
			if lhsTp.GetType() != retTp.GetType() || lhsTp.GetCharset() != retTp.GetCharset() || lhsTp.GetCollate() != retTp.GetCollate() ||
				lhsTp.GetFlen() != retTp.GetFlen() || lhsTp.GetDecimal() != retTp.GetDecimal() || lhsTp.GetFlag() != retTp.GetFlag() {
				return false
			}
			er.ctxStackPop(len(v.Args))
			er.ctxStackAppend(lhs, types.EmptyName)
			return true
		}

		return false
	case ast.Nullif:
		if len(v.Args) != 2 {
			er.err = expression.ErrIncorrectParameterCount.GenWithStackByArgs(v.FnName.O)
			return true
		}
		stackLen := len(er.ctxStack)
		param1 := er.ctxStack[stackLen-2]
		param2 := er.ctxStack[stackLen-1]
		// Build the comparison with cloned operands. The comparison branch may refine
		// argument types or wrap casts, while NULLIF must still return the original
		// first-argument semantics when the comparison is false.
		funcCompare, err := er.constructBinaryOpFunction(param1.Clone(), param2.Clone(), ast.EQ)
		if err != nil {
			er.err = err
			return true
		}
		// NULLIF returns the first argument when the comparison is false, otherwise NULL.
		// Keep the NULL branch as TypeNull so IF inherits the return type from the
		// value branch instead of aggregating it with a typed NULL and rewriting metadata.
		valueBranch := param1.Clone()
		retTp := valueBranch.GetType(er.sctx.GetEvalCtx()).Clone()
		retTp.DelFlag(mysql.NotNullFlag)
		if !retTp.EvalType().IsStringKind() {
			retTp.SetCharset(charset.CharsetBin)
			retTp.SetCollate(charset.CollationBin)
		}
		setExprRetType(valueBranch, retTp.Clone())
		paramNull := &expression.Constant{
			Value:   types.NewDatum(nil),
			RetType: types.NewFieldType(mysql.TypeNull),
		}
		funcIf, err := er.newFunction(ast.If, retTp, funcCompare, paramNull, valueBranch)
		if err != nil {
			er.err = err
			return true
		}
		er.ctxStackPop(len(v.Args))
		er.ctxStackAppend(funcIf, types.EmptyName)
		return true
	default:
		return false
	}
}

func setExprRetType(expr expression.Expression, retTp *types.FieldType) {
	switch x := expr.(type) {
	case *expression.Column:
		x.RetType = retTp
	case *expression.CorrelatedColumn:
		x.RetType = retTp
	case *expression.Constant:
		x.RetType = retTp
	case *expression.ScalarFunction:
		x.RetType = retTp
	}
}

func (er *expressionRewriter) funcCallToExpressionWithPlanCtx(planCtx *exprRewriterPlanCtx, v *ast.FuncCallExpr) {
	stackLen := len(er.ctxStack)
	args := er.ctxStack[stackLen-len(v.Args):]
	er.err = expression.CheckArgsNotMultiColumnRow(args...)
	if er.err != nil {
		return
	}

	var function expression.Expression
	er.ctxStackPop(len(v.Args))
	switch v.FnName.L {
	case ast.Grouping:
		// grouping function should fetch the underlying grouping-sets meta and rewrite the args here.
		// eg: grouping(a) actually is try to find in which grouping-set that the column 'a' is remained,
		// collecting those gid as a collection and filling it into the grouping function meta. Besides,
		// the first arg of grouping function should be rewritten as gid column defined/passed by Expand
		// from the bottom up.
		intest.AssertNotNil(planCtx)
		if planCtx.rollExpand == nil {
			er.err = plannererrors.ErrInvalidGroupFuncUse
			er.ctxStackAppend(nil, types.EmptyName)
		} else {
			// whether there is some duplicate grouping sets, gpos is only be used in shuffle keys and group keys
			// rather than grouping function.
			// eg: rollup(a,a,b), the decided grouping sets are {a,a,b},{a,a,null},{a,null,null},{null,null,null}
			// for the second and third grouping set: {a,a,null} and {a,null,null}, a here is the col ref of original
			// column `a`. So from the static layer, this two grouping set are equivalent, we don't need to copy col
			// `a double times at the every beginning and resort to gpos to distinguish them.
			//  {col-a, col-b, gid, gpos}
			//  {a, b, 0, 1}, {a, null, 1, 2}, {a, null, 1, 3}, {null, null, 2, 4}
			// grouping function still only need to care about gid is enough, gpos what group and shuffle keys cared.
			if len(args) > 64 {
				er.err = plannererrors.ErrInvalidNumberOfArgs.GenWithStackByArgs("GROUPING", 64)
				er.ctxStackAppend(nil, types.EmptyName)
				return
			}
			// resolve grouping args in group by items or not.
			resolvedCols, err := planCtx.rollExpand.ResolveGroupingFuncArgsInGroupBy(args)
			if err != nil {
				er.err = err
				er.ctxStackAppend(nil, types.EmptyName)
				return
			}
			newArg := planCtx.rollExpand.GID.Clone()
			init := func(groupingFunc *expression.ScalarFunction) (*expression.ScalarFunction, error) {
				err = groupingFunc.Function.(*expression.BuiltinGroupingImplSig).SetMetadata(planCtx.rollExpand.GroupingMode, planCtx.rollExpand.GenerateGroupingMarks(resolvedCols))
				return groupingFunc, err
			}
			function, er.err = er.newFunctionWithInit(v.FnName.L, v.Type.DeepCopy(), init, newArg)
			er.ctxStackAppend(function, types.EmptyName)
		}
	default:
		er.err = errors.Errorf("invalid function: %s", v.FnName.L)
		er.ctxStackAppend(nil, types.EmptyName)
	}
}

func (er *expressionRewriter) funcCallToExpression(v *ast.FuncCallExpr) {
	if v.FnName.L == ast.SetVal && er.planCtx != nil && er.planCtx.builder != nil {
		// View bodies are expanded after the AST cache check. SETVAL must be
		// replanned to recheck masking access, even when plan caching is forced.
		stmtCtx := er.planCtx.builder.ctx.GetSessionVars().StmtCtx
		stmtCtx.SetForcePlanCache(false)
		stmtCtx.SetSkipPlanCache("query has 'setval' is un-cacheable")
	}
	stackLen := len(er.ctxStack)
	args := er.ctxStack[stackLen-len(v.Args):]
	er.err = expression.CheckArgsNotMultiColumnRow(args...)
	if er.err != nil {
		return
	}

	if er.rewriteFuncCall(v) {
		return
	}
	for _, arg := range args[:min(len(args), maskingStateWriteFuncArgs[v.FnName.L])] {
		if er.checkMaskingStateWrite(arg, strings.ToUpper(v.FnName.L)); er.err != nil {
			return
		}
	}

	if v.FnName.L == ast.FTSMatchWord {
		parserArg, err := ftsMatchWordParserArg(v)
		if err != nil {
			er.err = err
			return
		}
		args = append(args, parserArg)
	}
	var function expression.Expression
	er.ctxStackPop(len(v.Args))
	_, forceDeferred := er.deferredFunctions[v.FnName.L]
	if forceDeferred || (er.useCache() && expression.IsDeferredFunctions(er.sctx, v.FnName.L)) {
		// When the expression is unix_timestamp and the number of argument is not zero,
		// we deal with it as normal expression.
		if v.FnName.L == ast.UnixTimestamp && len(v.Args) != 0 {
			function, er.err = er.newFunction(v.FnName.L, v.Type.DeepCopy(), args...)
			er.ctxStackAppend(function, types.EmptyName)
		} else {
			function, er.err = expression.NewFunctionBase(er.sctx, v.FnName.L, v.Type.DeepCopy(), args...)
			if er.err != nil {
				return
			}
			c := &expression.Constant{Value: types.NewDatum(nil), RetType: function.GetType(er.sctx.GetEvalCtx()).Clone(), DeferredExpr: function}
			er.ctxStackAppend(c, types.EmptyName)
		}
	} else {
		function, er.err = er.newFunction(v.FnName.L, v.Type.DeepCopy(), args...)
		er.ctxStackAppend(function, types.EmptyName)
	}
}

// Keep WITH PARSER selectors in the expression arguments so rebuilding the
// function from its arguments preserves the SQL meaning.
func ftsMatchWordParserArg(call *ast.FuncCallExpr) (*expression.Constant, error) {
	if len(call.Args) < 2 {
		return nil, expression.ErrIncorrectParameterCount.GenWithStackByArgs(call.FnName.O)
	}
	names := make([]string, len(call.Args)-1)
	for i, arg := range call.Args[1:] {
		switch field := arg.(type) {
		case *ast.FTSQueryFieldExpr:
			names[i] = field.ParserName
		case *ast.ColumnNameExpr:
			// A field without WITH PARSER is an ordinary column reference.
		default:
			return nil, plannererrors.ErrWrongUsage.FastGen("FTS_MATCH_WORD fields must be columns")
		}
	}
	return expression.NewFTSParserArg(names)
}

// Assume that there are two tables t and t1, which contain a and b columns individually. In MySQL:
// -- Require `a` or `b` SELECT privilege
// select count(*) from t;
// select count(1) from t;
// -- Require `a` SELECT privilege
// select count(a) from t;
// -- Require `b` SELECT privilege
// select count(b) from t;
// -- Require `SELCT` privilege of `t.a` and `t1.a`
// select count(*) from t join t1 on t.a = t1.a;
func (er *expressionRewriter) collectPrivsForCount() {
	b := er.planCtx.builder
	if b == nil {
		return
	}
	// dbName -> tableName
	tableNames := make(map[string]map[string]struct{})
	for _, fieldName := range er.names {
		colName := columnNameForPrivCheck(fieldName)
		if colName == nil {
			continue
		}
		if _, ok := tableNames[colName.Schema.L]; !ok {
			tableNames[colName.Schema.L] = make(map[string]struct{})
		}
		tableNames[colName.Schema.L][colName.Table.L] = struct{}{}
	}

	user, host := auth.GetUserAndHostName(b.ctx.GetSessionVars().User)
	ignoreLocalTempTable := len(b.buildingViewStack) > 0
	for db, tables := range tableNames {
		for table := range tables {
			b.visitInfo = appendVisitInfo(b.visitInfo, mysql.SelectPriv, db, table, privilege.AnyColumn,
				plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", user, host, table))
			b.visitInfo[len(b.visitInfo)-1].ignoreLocalTempTable = ignoreLocalTempTable
		}
	}
}

// Now TableName in expression only used by sequence function like nextval(seq).
// The function arg should be evaluated as a table name rather than normal column name like mysql does.
func (er *expressionRewriter) toTable(v *ast.TableName) {
	fullName := v.Name.L
	if len(v.Schema.L) != 0 {
		fullName = v.Schema.L + "." + fullName
	}
	val := &expression.Constant{
		Value:   types.NewDatum(fullName),
		RetType: types.NewFieldType(mysql.TypeString),
	}
	er.ctxStackAppend(val, types.EmptyName)
}

func (er *expressionRewriter) toParamMarker(v *driver.ParamMarkerExpr) {
	var value *expression.Constant
	value, er.err = expression.ParamMarkerExpression(er.sctx, v, false)
	if er.err != nil {
		return
	}
	initConstantRepertoire(er.sctx.GetEvalCtx(), value)
	er.adjustUTF8MB4Collation(value.RetType)
	if er.err != nil {
		return
	}
	er.ctxStackAppend(value, types.EmptyName)
}

func (er *expressionRewriter) clause() clauseCode {
	if er.planCtx != nil {
		return er.planCtx.builder.curClause
	}
	return expressionClause
}

func shouldRemapRedundantBaseColumn(planCtx *exprRewriterPlanCtx, clause clauseCode, name *types.FieldName) bool {
	if planCtx == nil || planCtx.builder == nil || name == nil {
		return false
	}
	if clause != whereClause && clause != havingClause {
		return false
	}
	// UPDATE/DELETE build JOIN schema/output names in merged (non-coalesced) order.
	// Skip redundant-column remap in DML to avoid mixing coalesced mapping semantics.
	if planCtx.builder.inUpdateStmt || planCtx.builder.inDeleteStmt {
		return false
	}
	return name.Redundant && name.OrigTblName.L != ""
}

// fieldNameLookupHookForTest, when set in tests, is told for each column
// reference resolved by findFieldName whether the projection name index served it.
var fieldNameLookupHookForTest func(v *ast.ColumnName, indexed bool)

func (er *expressionRewriter) findFieldName(v *ast.ColumnName) (int, error) {
	if planCtx := er.planCtx; planCtx != nil && planCtx.builder != nil {
		if nameIdx := planCtx.builder.projNameIndex; nameIdx.Covers(er.names) {
			if intest.InTest && fieldNameLookupHookForTest != nil {
				fieldNameLookupHookForTest(v, true)
			}
			return nameIdx.FindFieldName(v)
		}
	}
	if intest.InTest && fieldNameLookupHookForTest != nil {
		fieldNameLookupHookForTest(v, false)
	}
	return expression.FindFieldName(er.names, v)
}

func (er *expressionRewriter) toColumn(v *ast.ColumnName) {
	planCtx := er.planCtx
	var fieldName4PrivilegeCheck *types.FieldName
	defer func() {
		if fieldName4PrivilegeCheck != nil && er.planCtx != nil {
			er.precollectColNames(fieldName4PrivilegeCheck)
		}
	}()
	idx, err := er.findFieldName(v)
	if err != nil {
		er.err = plannererrors.ErrAmbiguous.GenWithStackByArgs(v.Name, clauseMsg[fieldList])
		return
	}
	if idx >= 0 {
		column := er.schema.Columns[idx]
		name := er.names[idx]
		if column.IsHidden {
			er.err = plannererrors.ErrUnknownColumn.GenWithStackByArgs(v.Name, clauseMsg[er.clause()])
			return
		}
		if shouldRemapRedundantBaseColumn(planCtx, er.clause(), name) {
			// JOIN ... USING/NATURAL keeps redundant side in FullSchema for name-resolution,
			// but the executable Join.Schema() only keeps canonical visible columns.
			// For qualified base-table references (OrigTblName != ""), remap redundant
			// column to canonical output to avoid carrying an unresolvable redundant column
			// into later physical ResolveIndices.
			if mappedCol, mappedName := resolveRedundantColumnFromNaturalUsingJoinPlan(planCtx.plan, column); mappedCol != nil {
				column, name = mappedCol, mappedName
			}
		}
		er.ctxStackAppend(column, name)
		fieldName4PrivilegeCheck = er.names[idx]
		return
	} else if er.planCtx == nil && er.sourceTable != nil &&
		(v.Table.L == "" || er.sourceTable.Name.L == v.Table.L) {
		colInfo := er.sourceTable.FindPublicColumnByName(v.Name.L)
		if colInfo == nil || colInfo.Hidden {
			er.err = plannererrors.ErrUnknownColumn.GenWithStackByArgs(v.Name, clauseMsg[er.clause()])
			return
		}
		er.ctxStackAppend(&expression.Column{
			RetType:  &colInfo.FieldType,
			ID:       colInfo.ID,
			UniqueID: colInfo.ID,
			OrigName: fmt.Sprintf("%s.%s", er.sourceTable.Name.L, colInfo.Name.L),
		}, &types.FieldName{ColName: v.Name})
		return
	}

	if planCtx == nil {
		er.err = plannererrors.ErrUnknownColumn.GenWithStackByArgs(v.String(), clauseMsg[er.clause()])
		return
	}

	col, name, err := findFieldNameFromNaturalUsingJoin(planCtx.plan, v)
	if err != nil {
		er.err = err
		return
	} else if col != nil {
		if shouldRemapRedundantBaseColumn(planCtx, er.clause(), name) {
			// Keep behavior consistent with direct-name hit above: only remap redundant
			// base-table names from natural/using join to canonical visible output.
			if mappedCol, mappedName := resolveRedundantColumnFromNaturalUsingJoinPlan(planCtx.plan, col); mappedCol != nil {
				col, name = mappedCol, mappedName
			}
		}
		er.ctxStackAppend(col, name)
		fieldName4PrivilegeCheck = name
		return
	}
	for i := len(planCtx.builder.outerSchemas) - 1; i >= 0; i-- {
		outerSchema, outerName := planCtx.builder.outerSchemas[i], planCtx.builder.outerNames[i]
		idx, err = expression.FindFieldName(outerName, v)
		if idx >= 0 {
			column := outerSchema.Columns[idx]
			er.ctxStackAppend(&expression.CorrelatedColumn{Column: *column, Data: new(types.Datum)}, outerName[idx])
			fieldName4PrivilegeCheck = outerName[idx]
			return
		}
		if err != nil {
			er.err = plannererrors.ErrAmbiguous.GenWithStackByArgs(v.Name, clauseMsg[fieldList])
			return
		}
	}
	if _, ok := planCtx.plan.(*logicalop.LogicalUnionAll); ok && v.Table.O != "" {
		er.err = plannererrors.ErrTablenameNotAllowedHere.GenWithStackByArgs(v.Table.O, "SELECT", clauseMsg[planCtx.builder.curClause])
		return
	}
	if planCtx.builder.curClause == globalOrderByClause {
		planCtx.builder.curClause = orderByClause
	}
	er.err = plannererrors.ErrUnknownColumn.GenWithStackByArgs(v.String(), clauseMsg[planCtx.builder.curClause])
}

func findFieldNameFromNaturalUsingJoin(p base.LogicalPlan, v *ast.ColumnName) (col *expression.Column, name *types.FieldName, err error) {
	switch x := p.(type) {
	case *logicalop.LogicalLimit, *logicalop.LogicalSelection, *logicalop.LogicalTopN, *logicalop.LogicalSort, *logicalop.LogicalMaxOneRow:
		return findFieldNameFromNaturalUsingJoin(p.Children()[0], v)
	case *logicalop.LogicalJoin:
		if x.FullSchema != nil {
			idx, err := expression.FindFieldName(x.FullNames, v)
			if err != nil {
				return nil, nil, err
			}
			if idx >= 0 {
				return x.FullSchema.Columns[idx], x.FullNames[idx], nil
			}
		}
	case *logicalop.LogicalApply:
		// LogicalApply embeds LogicalJoin, so it also has FullSchema/FullNames for USING/NATURAL joins.
		// When FullSchema is nil, treat Apply as a transparent wrapper and recurse into the outer
		// (left) child, which may itself be a LogicalJoin with FullSchema for a USING/NATURAL join.
		if x.FullSchema == nil {
			return findFieldNameFromNaturalUsingJoin(x.Children()[0], v)
		}
		idx, err := expression.FindFieldName(x.FullNames, v)
		if err != nil {
			return nil, nil, err
		}
		if idx >= 0 {
			return x.FullSchema.Columns[idx], x.FullNames[idx], nil
		}
	}
	return nil, nil, nil
}

func resolveRedundantColumnFromNaturalUsingJoinPlan(p base.LogicalPlan, col *expression.Column) (*expression.Column, *types.FieldName) {
	switch x := p.(type) {
	case *logicalop.LogicalLimit, *logicalop.LogicalSelection, *logicalop.LogicalTopN, *logicalop.LogicalSort, *logicalop.LogicalMaxOneRow:
		// These nodes preserve child's column identity; continue tracing down.
		return resolveRedundantColumnFromNaturalUsingJoinPlan(p.Children()[0], col)
	case *logicalop.LogicalApply:
		// LogicalApply embeds LogicalJoin, so handle it the same way for USING/NATURAL remapping.
		if x.JoinType == base.InnerJoin && x.FullSchema != nil && x.FullSchema.Contains(col) {
			if mappedCol, mappedName := x.ResolveRedundantColumn(col); mappedCol != nil {
				return mappedCol, mappedName
			}
		}
		for _, child := range x.Children() {
			if mappedCol, mappedName := resolveRedundantColumnFromNaturalUsingJoinPlan(child, col); mappedCol != nil {
				return mappedCol, mappedName
			}
		}
	case *logicalop.LogicalJoin:
		// Remapping is only defined for inner JOIN ... USING/NATURAL semantics.
		// When an ancestor join contains this column but has no mapping, continue
		// descending so child joins can provide the canonical output mapping.
		if x.JoinType == base.InnerJoin && x.FullSchema != nil && x.FullSchema.Contains(col) {
			if mappedCol, mappedName := x.ResolveRedundantColumn(col); mappedCol != nil {
				return mappedCol, mappedName
			}
		}
		for _, child := range x.Children() {
			if mappedCol, mappedName := resolveRedundantColumnFromNaturalUsingJoinPlan(child, col); mappedCol != nil {
				return mappedCol, mappedName
			}
		}
	}
	return nil, nil
}

func (er *expressionRewriter) evalDefaultExprForTable(v *ast.DefaultExpr, tbl *model.TableInfo) {
	idx, err := expression.FindFieldName(er.names, v.Name)
	if err != nil {
		er.err = err
		return
	}
	if idx < 0 {
		er.err = plannererrors.ErrUnknownColumn.GenWithStackByArgs(v.Name.OrigColName(), "field list")
		return
	}
	name := er.names[idx]
	er.evalFieldDefaultValue(name, tbl)
}

func (er *expressionRewriter) evalDefaultExprWithPlanCtx(planCtx *exprRewriterPlanCtx, v *ast.DefaultExpr) {
	intest.AssertNotNil(planCtx)
	var name *types.FieldName
	// Here we will find the corresponding column for default function. At the same time, we need to consider the issue
	// of subquery and name space.
	// For example, we have two tables t1(a int default 1, b int) and t2(a int default -1, c int). Consider the following SQL:
	// 		select a from t1 where a > (select default(a) from t2)
	// Refer to the behavior of MySQL, we need to find column a in table t2. If table t2 does not have column a, then find it
	// in table t1. If there are none, return an error message.
	// Based on the above description, we need to look in er.b.allNames from back to front.
	for i := len(planCtx.builder.allNames) - 1; i >= 0; i-- {
		idx, err := expression.FindFieldName(planCtx.builder.allNames[i], v.Name)
		if err != nil {
			er.err = err
			return
		}
		if idx >= 0 {
			name = planCtx.builder.allNames[i][idx]
			break
		}
	}
	if name == nil {
		idx, err := expression.FindFieldName(er.names, v.Name)
		if err != nil {
			er.err = err
			return
		}
		if idx < 0 {
			er.err = plannererrors.ErrUnknownColumn.GenWithStackByArgs(v.Name.OrigColName(), "field list")
			return
		}
		name = er.names[idx]
	}
	// DEFAULT(col) reads the definition of col, so it requires SELECT on col
	// like a reference to col does. A bare DEFAULT assigned to col does not.
	if _, implicit := planCtx.builder.implicitDefaultExprs[v]; !implicit {
		er.precollectColNames(name)
	}

	dbName := name.DBName
	if dbName.O == "" {
		// if database name is not specified, use current database name
		dbName = ast.NewCIStr(planCtx.builder.ctx.GetSessionVars().CurrentDB)
	}
	if name.OrigTblName.O == "" {
		// column is evaluated by some expressions, for example:
		// `select default(c) from (select (a+1) as c from t) as t0`
		// in such case, a 'no default' error is returned
		er.err = table.ErrNoDefaultValue.GenWithStackByArgs(name.ColName)
		return
	}
	var tbl table.Table
	tbl, er.err = planCtx.builder.is.TableByName(context.Background(), dbName, name.OrigTblName)
	if er.err != nil {
		return
	}
	er.evalFieldDefaultValue(name, tbl.Meta())
}

func (er *expressionRewriter) evalFieldDefaultValue(field *types.FieldName, tblInfo *model.TableInfo) {
	colName := field.OrigColName.L
	if colName == "" {
		// in some cases, OrigColName is empty, use ColName instead
		colName = field.ColName.L
	}
	col := tblInfo.FindPublicColumnByName(colName)
	if col == nil {
		er.err = plannererrors.ErrUnknownColumn.GenWithStackByArgs(colName, "field_list")
		return
	}
	isCurrentTimestamp := hasCurrentDatetimeDefault(col)
	var val *expression.Constant
	switch {
	case isCurrentTimestamp && (col.GetType() == mysql.TypeDatetime || col.GetType() == mysql.TypeTimestamp):
		t, err := expression.GetTimeValue(er.sctx, ast.CurrentTimestamp, col.GetType(), col.GetDecimal(), nil)
		if err != nil {
			return
		}
		val = &expression.Constant{
			Value:   t,
			RetType: types.NewFieldType(col.GetType()),
		}
	default:
		// GetColDefaultValue can evaluate NEXTVAL() through a rewriter without a plan context.
		if er.planCtx != nil && col.DefaultIsExpr {
			er.planCtx.builder.ctx.GetSessionVars().StmtCtx.SkipAlternativeLogicalPlans = true
		}
		d, err := table.GetColDefaultValue(er.sctx, col)
		if err != nil {
			er.err = err
			return
		}
		val = &expression.Constant{
			Value:   d,
			RetType: col.FieldType.Clone(),
		}
	}
	if er.err != nil {
		return
	}
	er.ctxStackAppend(val, types.EmptyName)
}

// hasCurrentDatetimeDefault checks if column has current_timestamp default value
func hasCurrentDatetimeDefault(col *model.ColumnInfo) bool {
	x, ok := col.DefaultValue.(string)
	if !ok {
		return false
	}
	return strings.ToLower(x) == ast.CurrentTimestamp
}

// hasLimit checks if the plan already contains a LIMIT operator
func hasLimit(plan base.LogicalPlan) bool {
	if plan == nil {
		return false
	}
	// Check if this is a LogicalLimit
	if _, ok := plan.(*logicalop.LogicalLimit); ok {
		return true
	}
	// Recursively check children
	for _, child := range plan.Children() {
		if hasLimit(child) {
			return true
		}
	}
	return false
}

func (*expressionRewriter) maskSubqueryResult(ctx context.Context, planCtx *exprRewriterPlanCtx, np base.LogicalPlan) (base.LogicalPlan, error) {
	enabled, err := planCtx.builder.maskingEnabled(ctx, np, planCtx.plan)
	if err != nil || !enabled {
		return np, err
	}
	return maskPredicateSubqueryResult(ctx, planCtx, np)
}

func maskPredicateSubqueryResult(ctx context.Context, planCtx *exprRewriterPlanCtx, np base.LogicalPlan) (base.LogicalPlan, error) {
	return planCtx.builder.buildPredicateProjectionWithMasking(ctx, np, planCtx.plan)
}

func (b *PlanBuilder) appendColNamesToVisitInfo(columnVisited []*ast.ColumnName) {
	user, host := auth.GetUserAndHostName(b.ctx.GetSessionVars().User)
	ignoreLocalTempTable := len(b.buildingViewStack) > 0
	views := b.SavedViews
	switch {
	case len(views) > 0:
		view := views[len(views)-1]
		for _, colName := range columnVisited {
			b.visitInfo = appendVisitInfo(b.visitInfo,
				mysql.SelectPriv,
				colName.Schema.L,
				colName.Table.L,
				colName.Name.L,
				plannererrors.ErrViewInvalid.GenWithStackByArgs(view.Schema.O, view.Name.O),
			)
			b.visitInfo[len(b.visitInfo)-1].ignoreLocalTempTable = ignoreLocalTempTable
		}
	case b.checkColPriv == reportTableErrOption:
		for _, colName := range columnVisited {
			b.visitInfo = appendVisitInfo(b.visitInfo,
				mysql.SelectPriv,
				colName.Schema.L,
				colName.Table.L,
				colName.Name.L,
				plannererrors.ErrTableaccessDenied.FastGenByArgs("SELECT", user, host, colName.Table.L),
			)
			b.visitInfo[len(b.visitInfo)-1].ignoreLocalTempTable = ignoreLocalTempTable
		}
	default:
		for _, colName := range columnVisited {
			b.visitInfo = appendVisitInfo(b.visitInfo,
				mysql.SelectPriv,
				colName.Schema.L,
				colName.Table.L,
				colName.Name.L,
				plannererrors.ErrColumnaccessDenied.FastGenByArgs("SELECT", user, host, colName.Name.L, colName.Table.L),
			)
			b.visitInfo[len(b.visitInfo)-1].ignoreLocalTempTable = ignoreLocalTempTable
		}
	}
}

func (er *expressionRewriter) precollectColNames(fieldName *types.FieldName) {
	if colName := columnNameForPrivCheck(fieldName); colName != nil {
		er.planCtx.colNamesForLazilyPrivilegeCheck = append(er.planCtx.colNamesForLazilyPrivilegeCheck, colName)
	}
}

func (er *expressionRewriter) flushColPrivsForSubqueryCheck() {
	if er.planCtx != nil && len(er.planCtx.colNamesForLazilyPrivilegeCheck) > 0 && er.planCtx.builder.checkColPriv != noCheckOption {
		er.planCtx.builder.appendColNamesToVisitInfo(er.planCtx.colNamesForLazilyPrivilegeCheck)
		er.planCtx.colNamesForLazilyPrivilegeCheck = er.planCtx.colNamesForLazilyPrivilegeCheck[:0]
	}
}

// columnNameForPrivCheck returns the table or view column whose SELECT
// privilege is required to read fieldName, or nil if reading it needs no
// column privilege check.
//
// The identity comes from the Orig* fields, never from the alias in TblName,
// so an alias cannot redirect the check to another table or view. Columns
// of derived tables have an empty DBName and are checked in the definition
// of the derived table. Columns of a CTE (FieldName.FromCTE) are checked in
// the definition of the CTE.
func columnNameForPrivCheck(fieldName *types.FieldName) *ast.ColumnName {
	if fieldName.FromCTE {
		return nil
	}
	colName := &ast.ColumnName{
		Name:   fieldName.OrigColName,
		Table:  fieldName.OrigTblName,
		Schema: fieldName.DBName,
	}
	if fieldName.OrigViewName.L != "" {
		colName.Table = fieldName.OrigViewName
		colName.Name = fieldName.OrigViewColName
	}
	if len(colName.Name.L) == 0 || len(colName.Table.L) == 0 || len(colName.Schema.L) == 0 {
		return nil
	}
	return colName
}
