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

package core

import (
	"bytes"
	"cmp"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/cardinality"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/cost"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/core/rule"
	"github.com/pingcap/tidb/pkg/planner/planctx"
	"github.com/pingcap/tidb/pkg/planner/property"
	"github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/planner/util/fixcontrol"
	"github.com/pingcap/tidb/pkg/planner/util/optimizetrace"
	"github.com/pingcap/tidb/pkg/statistics"
	"github.com/pingcap/tidb/pkg/types"
	tidbutil "github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tidb/pkg/util/collate"
	h "github.com/pingcap/tidb/pkg/util/hint"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/ranger"
	"github.com/pingcap/tidb/pkg/util/tracing"
	"github.com/pingcap/tipb/go-tipb"
	"go.uber.org/zap"
)

// PlanCounterDisabled is the default value of PlanCounterTp, indicating that optimizer needn't force a plan.
var PlanCounterDisabled base.PlanCounterTp = -1

// GetPropByOrderByItems will check if this sort property can be pushed or not. In order to simplify the problem, we only
// consider the case that all expression are columns.
func GetPropByOrderByItems(items []*util.ByItems) (*property.PhysicalProperty, bool) {
	propItems := make([]property.SortItem, 0, len(items))
	for i := 0; i < len(items); i++ {
		item := items[i]
		if col, nullsHigh, ok := matchIsNullPair(items, i); ok {
			propItems = append(propItems, property.SortItem{Col: col, Desc: items[i+1].Desc, NullsHigh: nullsHigh})
			i++
			continue
		}
		col, ok := item.Expr.(*expression.Column)
		if !ok {
			return nil, false
		}
		propItems = append(propItems, property.SortItem{Col: col, Desc: item.Desc})
	}
	return &property.PhysicalProperty{SortItems: propItems}, true
}

// GetPropByOrderByItemsContainScalarFunc will check if this sort property can be pushed or not. In order to simplify the
// problem, we only consider the case that all expression are columns or some special scalar functions.
func GetPropByOrderByItemsContainScalarFunc(items []*util.ByItems) (*property.PhysicalProperty, bool, bool) {
	propItems := make([]property.SortItem, 0, len(items))
	onlyColumn := true
	for i := 0; i < len(items); i++ {
		item := items[i]
		if col, nullsHigh, ok := matchIsNullPair(items, i); ok {
			propItems = append(propItems, property.SortItem{Col: col, Desc: items[i+1].Desc, NullsHigh: nullsHigh})
			i++
			continue
		}
		switch expr := item.Expr.(type) {
		case *expression.Column:
			propItems = append(propItems, property.SortItem{Col: expr, Desc: item.Desc})
		case *expression.ScalarFunction:
			col, desc := expr.GetSingleColumn(item.Desc)
			if col == nil {
				return nil, false, false
			}
			// The order of col decides ties of expr only when expr never maps
			// distinct values of col to the same value. Otherwise the later items
			// must break those ties, which the order of col does not do.
			if i+1 < len(items) && mayTieDistinctValues(expr) {
				return nil, false, false
			}
			// Reversing value order does not reverse NULL order: -NULL is still
			// NULL. So `-c DESC` on a nullable column is `c ASC NULLS LAST`, which
			// is the NULLs-high order of c rather than its plain opposite order.
			nullsHigh := desc != item.Desc && !mysql.HasNotNullFlag(col.RetType.GetFlag())
			propItems = append(propItems, property.SortItem{Col: col, Desc: desc, NullsHigh: nullsHigh})
			onlyColumn = false
		default:
			return nil, false, false
		}
	}
	return &property.PhysicalProperty{SortItems: propItems}, true, onlyColumn
}

// mayTieDistinctValues reports whether sf, which GetSingleColumn maps to a
// single column, can map distinct values of that column to the same result.
// Floating-point addition or subtraction of a constant can round distinct
// values together (1+1e20 = 2+1e20). Negation, and integer or decimal
// arithmetic, which is exact or fails with an overflow error, cannot.
func mayTieDistinctValues(sf *expression.ScalarFunction) bool {
	switch sf.FuncName.L {
	case ast.Plus, ast.Minus:
		if sf.RetType.EvalType() == types.ETReal {
			return true
		}
	}
	for _, arg := range sf.GetArgs() {
		if f, ok := arg.(*expression.ScalarFunction); ok && mayTieDistinctValues(f) {
			return true
		}
	}
	return false
}

// matchIsNullPair checks whether items[i] and items[i+1] are a NULL indicator
// of col followed by col, such as `ISNULL(col), col` or
// `CASE WHEN col IS NULL THEN 1 ELSE 0 END, col`, the usual ways to write
// NULLS LAST in MySQL (see nullIndicator). The pair
// orders exactly like col alone, except that NULLs sort high when the indicator
// puts NULLs in the same place as a NULLs-high order of col would.
func matchIsNullPair(items []*util.ByItems, i int) (col *expression.Column, nullsHigh, ok bool) {
	if i+1 >= len(items) {
		return nil, false, false
	}
	col, highForNull, ok := nullIndicator(items[i].Expr)
	if !ok || !col.EqualColumn(items[i+1].Expr) {
		return nil, false, false
	}
	// NULLs come last iff the indicator gives them the higher key in an ASC item,
	// or the lower key in a DESC item. A NULLs-high order of col puts NULLs last
	// iff col is ASC.
	nullsLast := highForNull != items[i].Desc
	return col, nullsLast != items[i+1].Desc, true
}

// nullIndicator checks whether expr takes exactly two distinct values, one for
// the rows where col is NULL and another for the rest. highForNull reports
// whether the value for NULL rows is the higher one in sort order. It accepts:
//   - ISNULL(col) and NOT(ISNULL(col)), that is col IS [NOT] NULL;
//   - CASE WHEN c THEN x [ELSE y] END and IF(c, x, y), where c is one of the
//     above and x, y are distinct literals. A missing ELSE is NULL, which sorts
//     lowest.
func nullIndicator(expr expression.Expression) (col *expression.Column, highForNull, ok bool) {
	if col, trueForNull, ok := nullTest(expr); ok {
		// TRUE (1) sorts higher than FALSE (0).
		return col, trueForNull, true
	}
	sf, isFunc := expr.(*expression.ScalarFunction)
	if !isFunc || (sf.FuncName.L != ast.Case && sf.FuncName.L != ast.If) {
		return nil, false, false
	}
	args := sf.GetArgs()
	if len(args) != 3 && (sf.FuncName.L == ast.If || len(args) != 2) {
		return nil, false, false
	}
	col, condTrueForNull, ok := nullTest(args[0])
	if !ok {
		return nil, false, false
	}
	thenVal, ok := literalForOrder(args[1], sf.RetType)
	if !ok {
		return nil, false, false
	}
	var elseVal types.Datum // NULL when there is no ELSE.
	if len(args) == 3 {
		if elseVal, ok = literalForOrder(args[2], sf.RetType); !ok {
			return nil, false, false
		}
	}
	cmp, err := thenVal.Compare(types.DefaultStmtNoWarningContext, &elseVal, collate.GetCollator(sf.RetType.GetCollate()))
	if err != nil || cmp == 0 {
		return nil, false, false
	}
	// The NULL rows get the THEN value when the condition is true for them.
	return col, (cmp > 0) == condTrueForNull, true
}

// nullTest checks whether expr is `col IS NULL` or `col IS NOT NULL`, and
// reports whether it is true for the rows where col is NULL.
func nullTest(expr expression.Expression) (col *expression.Column, trueForNull, ok bool) {
	sf, isFunc := expr.(*expression.ScalarFunction)
	if !isFunc {
		return nil, false, false
	}
	trueForNull = true
	if sf.FuncName.L == ast.UnaryNot {
		if sf, isFunc = sf.GetArgs()[0].(*expression.ScalarFunction); !isFunc {
			return nil, false, false
		}
		trueForNull = false
	}
	if sf.FuncName.L != ast.IsNull {
		return nil, false, false
	}
	col, ok = sf.GetArgs()[0].(*expression.Column)
	return col, trueForNull, ok
}

// literalForOrder returns the value of expr when it is a literal of the same
// evaluation type as the CASE/IF result, so that comparing the two branch
// values gives the order the result is sorted in. Parameters of prepared
// statements are rejected, so a cached plan does not depend on their values.
func literalForOrder(expr expression.Expression, retType *types.FieldType) (types.Datum, bool) {
	c, ok := expr.(*expression.Constant)
	if !ok || c.ParamMarker != nil || c.DeferredExpr != nil {
		return types.Datum{}, false
	}
	if c.Value.IsNull() {
		return c.Value, true
	}
	switch et := retType.EvalType(); et {
	case types.ETInt, types.ETDecimal:
		return c.Value, c.RetType.EvalType() == et
	case types.ETString:
		if c.RetType.EvalType() != et {
			return types.Datum{}, false
		}
		if k := c.Value.Kind(); k == types.KindBinaryLiteral || k == types.KindMysqlBit {
			// Hex and bit literals compare as numbers, ignoring leading zero bytes,
			// but CASE/IF evaluates them as strings that keep those bytes.
			return types.NewBytesDatum(c.Value.GetBytes()), true
		}
		return c.Value, true
	case types.ETReal:
		if c.RetType.EvalType() != et {
			return types.Datum{}, false
		}
		if retType.GetType() == mysql.TypeFloat {
			// A FLOAT result is materialized as float32, which can make distinct
			// float64 literals equal. Rounding preserves order, so comparing the
			// rounded values is conservative.
			var d types.Datum
			d.SetFloat64(float64(float32(c.Value.GetFloat64())))
			return d, true
		}
		return c.Value, true
	}
	return types.Datum{}, false
}

func findBestTask4LogicalTableDual(lp base.LogicalPlan, prop *property.PhysicalProperty, planCounter *base.PlanCounterTp, opt *optimizetrace.PhysicalOptimizeOp) (base.Task, int64, error) {
	p := lp.(*logicalop.LogicalTableDual)
	// If the required property is not empty and the row count > 1,
	// we cannot ensure this required property.
	// But if the row count is 0 or 1, we don't need to care about the property.
	if (!prop.IsSortItemEmpty() && p.RowCount > 1) || planCounter.Empty() {
		return base.InvalidTask, 0, nil
	}
	dual := PhysicalTableDual{
		RowCount: p.RowCount,
	}.Init(p.SCtx(), p.StatsInfo(), p.QueryBlockOffset())
	dual.SetSchema(p.Schema())
	planCounter.Dec(1)
	appendCandidate4PhysicalOptimizeOp(opt, p, dual, prop)
	rt := &RootTask{}
	rt.SetPlan(dual)
	rt.SetEmpty(p.RowCount == 0)
	return rt, 1, nil
}

func findBestTask4LogicalShow(lp base.LogicalPlan, prop *property.PhysicalProperty, planCounter *base.PlanCounterTp, _ *optimizetrace.PhysicalOptimizeOp) (base.Task, int64, error) {
	p := lp.(*logicalop.LogicalShow)
	if !prop.IsSortItemEmpty() || planCounter.Empty() {
		return base.InvalidTask, 0, nil
	}
	pShow := PhysicalShow{ShowContents: p.ShowContents, Extractor: p.Extractor}.Init(p.SCtx())
	pShow.SetSchema(p.Schema())
	planCounter.Dec(1)
	rt := &RootTask{}
	rt.SetPlan(pShow)
	return rt, 1, nil
}

func findBestTask4LogicalShowDDLJobs(lp base.LogicalPlan, prop *property.PhysicalProperty, planCounter *base.PlanCounterTp, _ *optimizetrace.PhysicalOptimizeOp) (base.Task, int64, error) {
	p := lp.(*logicalop.LogicalShowDDLJobs)
	if !prop.IsSortItemEmpty() || planCounter.Empty() {
		return base.InvalidTask, 0, nil
	}
	pShow := PhysicalShowDDLJobs{JobNumber: p.JobNumber}.Init(p.SCtx())
	pShow.SetSchema(p.Schema())
	planCounter.Dec(1)
	rt := &RootTask{}
	rt.SetPlan(pShow)
	return rt, 1, nil
}

// rebuildChildTasks rebuilds the childTasks to make the clock_th combination.
func rebuildChildTasks(p *logicalop.BaseLogicalPlan, childTasks *[]base.Task, pp base.PhysicalPlan, childCnts []int64, planCounter int64, ts uint64, opt *optimizetrace.PhysicalOptimizeOp) error {
	// The taskMap of children nodes should be rolled back first.
	for _, child := range p.Children() {
		child.RollBackTaskMap(ts)
	}

	multAll := int64(1)
	var curClock base.PlanCounterTp
	for _, x := range childCnts {
		multAll *= x
	}
	*childTasks = (*childTasks)[:0]
	for j, child := range p.Children() {
		multAll /= childCnts[j]
		curClock = base.PlanCounterTp((planCounter-1)/multAll + 1)
		childTask, _, err := child.FindBestTask(pp.GetChildReqProps(j), &curClock, opt)
		planCounter = (planCounter-1)%multAll + 1
		if err != nil {
			return err
		}
		if curClock != 0 {
			return errors.Errorf("PlanCounterTp planCounter is not handled")
		}
		if childTask != nil && childTask.Invalid() {
			return errors.Errorf("The current plan is invalid, please skip this plan")
		}
		*childTasks = append(*childTasks, childTask)
	}
	return nil
}

func enumeratePhysicalPlans4Task(
	p *logicalop.BaseLogicalPlan,
	physicalPlans []base.PhysicalPlan,
	prop *property.PhysicalProperty,
	addEnforcer bool,
	planCounter *base.PlanCounterTp,
	opt *optimizetrace.PhysicalOptimizeOp,
) (base.Task, int64, error) {
	var bestTask base.Task = base.InvalidTask
	var curCntPlan, cntPlan int64
	var err error
	childTasks := make([]base.Task, 0, p.ChildLen())
	childCnts := make([]int64, p.ChildLen())
	cntPlan = 0
	iteration := iteratePhysicalPlan4BaseLogical
	if _, ok := p.Self().(*logicalop.LogicalSequence); ok {
		iteration = iterateChildPlan4LogicalSequence
	}

	for _, pp := range physicalPlans {
		timeStampNow := p.GetLogicalTS4TaskMap()
		savedPlanID := p.SCtx().GetSessionVars().PlanID.Load()

		childTasks, curCntPlan, childCnts, err = iteration(p, pp, childTasks, childCnts, prop, opt)
		if err != nil {
			return nil, 0, err
		}

		// This check makes sure that there is no invalid child task.
		if len(childTasks) != p.ChildLen() {
			continue
		}

		// If the target plan can be found in this physicalPlan(pp), rebuild childTasks to build the corresponding combination.
		if planCounter.IsForce() && int64(*planCounter) <= curCntPlan {
			p.SCtx().GetSessionVars().PlanID.Store(savedPlanID)
			curCntPlan = int64(*planCounter)
			err := rebuildChildTasks(p, &childTasks, pp, childCnts, int64(*planCounter), timeStampNow, opt)
			if err != nil {
				return nil, 0, err
			}
		}

		// Combine the best child tasks with parent physical plan.
		curTask := pp.Attach2Task(childTasks...)
		if curTask.Invalid() {
			continue
		}

		// An optimal task could not satisfy the property, so it should be converted here.
		if _, ok := curTask.(*RootTask); !ok && prop.TaskTp == property.RootTaskType {
			curTask = curTask.ConvertToRootTask(p.SCtx())
		}

		// Enforce curTask property
		if addEnforcer {
			curTask = enforceProperty(prop, curTask, p.Plan.SCtx())
		}

		// Optimize by shuffle executor to running in parallel manner.
		if _, isMpp := curTask.(*MppTask); !isMpp && prop.IsSortItemEmpty() {
			// Currently, we do not regard shuffled plan as a new plan.
			curTask = optimizeByShuffle(curTask, p.Plan.SCtx())
		}

		cntPlan += curCntPlan
		planCounter.Dec(curCntPlan)

		if planCounter.Empty() {
			bestTask = curTask
			break
		}
		appendCandidate4PhysicalOptimizeOp(opt, p, curTask.Plan(), prop)
		// Get the most efficient one.
		if curIsBetter, err := compareTaskCost(curTask, bestTask, opt); err != nil {
			return nil, 0, err
		} else if curIsBetter {
			bestTask = curTask
		}
	}
	return bestTask, cntPlan, nil
}

// iteratePhysicalPlan4BaseLogical is used to iterate the physical plan and get all child tasks.
func iteratePhysicalPlan4BaseLogical(
	p *logicalop.BaseLogicalPlan,
	selfPhysicalPlan base.PhysicalPlan,
	childTasks []base.Task,
	childCnts []int64,
	_ *property.PhysicalProperty,
	opt *optimizetrace.PhysicalOptimizeOp,
) ([]base.Task, int64, []int64, error) {
	// Find best child tasks firstly.
	childTasks = childTasks[:0]
	// The curCntPlan records the number of possible plans for pp
	curCntPlan := int64(1)
	for j, child := range p.Children() {
		childProp := selfPhysicalPlan.GetChildReqProps(j)
		childTask, cnt, err := child.FindBestTask(childProp, &PlanCounterDisabled, opt)
		childCnts[j] = cnt
		if err != nil {
			return nil, 0, childCnts, err
		}
		curCntPlan = curCntPlan * cnt
		if childTask != nil && childTask.Invalid() {
			return nil, 0, childCnts, nil
		}
		childTasks = append(childTasks, childTask)
	}

	// This check makes sure that there is no invalid child task.
	if len(childTasks) != p.ChildLen() {
		return nil, 0, childCnts, nil
	}
	return childTasks, curCntPlan, childCnts, nil
}

// iterateChildPlan4LogicalSequence does the special part for sequence. We need to iterate its child one by one to check whether the former child is a valid plan and then go to the nex
func iterateChildPlan4LogicalSequence(
	p *logicalop.BaseLogicalPlan,
	selfPhysicalPlan base.PhysicalPlan,
	childTasks []base.Task,
	childCnts []int64,
	prop *property.PhysicalProperty,
	opt *optimizetrace.PhysicalOptimizeOp,
) ([]base.Task, int64, []int64, error) {
	// Find best child tasks firstly.
	childTasks = childTasks[:0]
	// The curCntPlan records the number of possible plans for pp
	curCntPlan := int64(1)
	lastIdx := p.ChildLen() - 1
	for j := 0; j < lastIdx; j++ {
		child := p.Children()[j]
		childProp := selfPhysicalPlan.GetChildReqProps(j)
		childTask, cnt, err := child.FindBestTask(childProp, &PlanCounterDisabled, opt)
		childCnts[j] = cnt
		if err != nil {
			return nil, 0, nil, err
		}
		curCntPlan = curCntPlan * cnt
		if childTask != nil && childTask.Invalid() {
			return nil, 0, nil, nil
		}
		_, isMpp := childTask.(*MppTask)
		if !isMpp && prop.IsFlashProp() {
			break
		}
		childTasks = append(childTasks, childTask)
	}
	// This check makes sure that there is no invalid child task.
	if len(childTasks) != p.ChildLen()-1 {
		return nil, 0, nil, nil
	}

	lastChildProp := selfPhysicalPlan.GetChildReqProps(lastIdx).CloneEssentialFields()
	if lastChildProp.IsFlashProp() {
		lastChildProp.CTEProducerStatus = property.AllCTECanMpp
	}
	lastChildTask, cnt, err := p.Children()[lastIdx].FindBestTask(lastChildProp, &PlanCounterDisabled, opt)
	childCnts[lastIdx] = cnt
	if err != nil {
		return nil, 0, nil, err
	}
	curCntPlan = curCntPlan * cnt
	if lastChildTask != nil && lastChildTask.Invalid() {
		return nil, 0, nil, nil
	}

	if _, ok := lastChildTask.(*MppTask); !ok && lastChildProp.CTEProducerStatus == property.AllCTECanMpp {
		return nil, 0, nil, nil
	}

	childTasks = append(childTasks, lastChildTask)
	return childTasks, curCntPlan, childCnts, nil
}

// compareTaskCost compares cost of curTask and bestTask and returns whether curTask's cost is smaller than bestTask's.
func compareTaskCost(curTask, bestTask base.Task, op *optimizetrace.PhysicalOptimizeOp) (curIsBetter bool, err error) {
	curCost, curInvalid, err := getTaskPlanCost(curTask, op)
	if err != nil {
		return false, err
	}
	bestCost, bestInvalid, err := getTaskPlanCost(bestTask, op)
	if err != nil {
		return false, err
	}
	if curInvalid {
		return false, nil
	}
	if bestInvalid {
		return true, nil
	}
	return curCost < bestCost, nil
}

// getTaskPlanCost returns the cost of this task.
// The new cost interface will be used if EnableNewCostInterface is true.
// The second returned value indicates whether this task is valid.
func getTaskPlanCost(t base.Task, pop *optimizetrace.PhysicalOptimizeOp) (float64, bool, error) {
	if t.Invalid() {
		return math.MaxFloat64, true, nil
	}

	// use the new cost interface
	var (
		taskType         property.TaskType
		indexPartialCost float64
	)
	switch t.(type) {
	case *RootTask:
		taskType = property.RootTaskType
	case *CopTask: // no need to know whether the task is single-read or double-read, so both CopSingleReadTaskType and CopDoubleReadTaskType are OK
		cop := t.(*CopTask)
		if cop.indexPlan != nil && cop.tablePlan != nil { // handle IndexLookup specially
			taskType = property.CopMultiReadTaskType
			// keep compatible with the old cost interface, for CopMultiReadTask, the cost is idxCost + tblCost.
			if !cop.indexPlanFinished { // only consider index cost in this case
				idxCost, err := getPlanCost(cop.indexPlan, taskType, optimizetrace.NewDefaultPlanCostOption().WithOptimizeTracer(pop))
				return idxCost, false, err
			}
			// consider both sides
			idxCost, err := getPlanCost(cop.indexPlan, taskType, optimizetrace.NewDefaultPlanCostOption().WithOptimizeTracer(pop))
			if err != nil {
				return 0, false, err
			}
			tblCost, err := getPlanCost(cop.tablePlan, taskType, optimizetrace.NewDefaultPlanCostOption().WithOptimizeTracer(pop))
			if err != nil {
				return 0, false, err
			}
			return idxCost + tblCost, false, nil
		}

		taskType = property.CopSingleReadTaskType

		// TiFlash can run cop task as well, check whether this cop task will run on TiKV or TiFlash.
		if cop.tablePlan != nil {
			leafNode := cop.tablePlan
			for len(leafNode.Children()) > 0 {
				leafNode = leafNode.Children()[0]
			}
			if tblScan, isScan := leafNode.(*PhysicalTableScan); isScan && tblScan.StoreType == kv.TiFlash {
				taskType = property.MppTaskType
			}
		}

		// Detail reason ref about comment in function `convertToIndexMergeScan`
		// for cop task with {indexPlan=nil, tablePlan=xxx, idxMergePartPlans=[x,x,x], indexPlanFinished=true} we should
		// plus the partial index plan cost into the final cost. Because t.plan() the below code used only calculate the
		// cost about table plan.
		if cop.indexPlanFinished && len(cop.idxMergePartPlans) != 0 {
			for _, partialScan := range cop.idxMergePartPlans {
				partialCost, err := getPlanCost(partialScan, taskType, optimizetrace.NewDefaultPlanCostOption().WithOptimizeTracer(pop))
				if err != nil {
					return 0, false, err
				}
				indexPartialCost += partialCost
			}
		}
	case *MppTask:
		taskType = property.MppTaskType
	default:
		return 0, false, errors.New("unknown task type")
	}
	if t.Plan() == nil {
		// It's a very special case for index merge case.
		// t.plan() == nil in index merge COP case, it means indexPlanFinished is false in other words.
		cost := 0.0
		copTsk := t.(*CopTask)
		for _, partialScan := range copTsk.idxMergePartPlans {
			partialCost, err := getPlanCost(partialScan, taskType, optimizetrace.NewDefaultPlanCostOption().WithOptimizeTracer(pop))
			if err != nil {
				return 0, false, err
			}
			cost += partialCost
		}
		return cost, false, nil
	}
	cost, err := getPlanCost(t.Plan(), taskType, optimizetrace.NewDefaultPlanCostOption().WithOptimizeTracer(pop))
	return cost + indexPartialCost, false, err
}

func appendCandidate4PhysicalOptimizeOp(pop *optimizetrace.PhysicalOptimizeOp, lp base.LogicalPlan, pp base.PhysicalPlan, prop *property.PhysicalProperty) {
	if pop == nil || pop.GetTracer() == nil || pp == nil {
		return
	}
	candidate := &tracing.CandidatePlanTrace{
		PlanTrace: &tracing.PlanTrace{TP: pp.TP(), ID: pp.ID(),
			ExplainInfo: pp.ExplainInfo(), ProperType: prop.String()},
		MappingLogicalPlan: tracing.CodecPlanName(lp.TP(), lp.ID())}
	pop.GetTracer().AppendCandidate(candidate)

	// for PhysicalIndexMergeJoin/PhysicalIndexHashJoin/PhysicalIndexJoin, it will use innerTask as a child instead of calling findBestTask,
	// and innerTask.plan() will be appended to planTree in appendChildCandidate using empty MappingLogicalPlan field, so it won't mapping with the logic plan,
	// that will cause no physical plan when the logic plan got selected.
	// the fix to add innerTask.plan() to planTree and mapping correct logic plan
	index := -1
	var plan base.PhysicalPlan
	switch join := pp.(type) {
	case *PhysicalIndexMergeJoin:
		index = join.InnerChildIdx
		plan = join.innerPlan
	case *PhysicalIndexHashJoin:
		index = join.InnerChildIdx
		plan = join.innerPlan
	case *PhysicalIndexJoin:
		index = join.InnerChildIdx
		plan = join.innerPlan
	}
	if index != -1 {
		child := lp.(*logicalop.BaseLogicalPlan).Children()[index]
		candidate := &tracing.CandidatePlanTrace{
			PlanTrace: &tracing.PlanTrace{TP: plan.TP(), ID: plan.ID(),
				ExplainInfo: plan.ExplainInfo(), ProperType: prop.String()},
			MappingLogicalPlan: tracing.CodecPlanName(child.TP(), child.ID())}
		pop.GetTracer().AppendCandidate(candidate)
	}
	pp.AppendChildCandidate(pop)
}

func appendPlanCostDetail4PhysicalOptimizeOp(pop *optimizetrace.PhysicalOptimizeOp, detail *tracing.PhysicalPlanCostDetail) {
	if pop == nil || pop.GetTracer() == nil {
		return
	}
	pop.GetTracer().PhysicalPlanCostDetails[fmt.Sprintf("%v_%v", detail.GetPlanType(), detail.GetPlanID())] = detail
}

// findBestTask is key workflow that drive logic plan tree to generate optimal physical ones.
// The logic inside it is mainly about physical plan numeration and task encapsulation, it should
// be defined in core pkg, and be called by logic plan in their logic interface implementation.
func findBestTask(lp base.LogicalPlan, prop *property.PhysicalProperty, planCounter *base.PlanCounterTp,
	opt *optimizetrace.PhysicalOptimizeOp) (bestTask base.Task, cntPlan int64, err error) {
	p := lp.GetBaseLogicalPlan().(*logicalop.BaseLogicalPlan)
	// If p is an inner plan in an IndexJoin, the IndexJoin will generate an inner plan by itself,
	// and set inner child prop nil, so here we do nothing.
	if prop == nil {
		return nil, 1, nil
	}
	// Look up the task with this prop in the task map.
	// It's used to reduce double counting.
	bestTask = p.GetTask(prop)
	if bestTask != nil {
		planCounter.Dec(1)
		return bestTask, 1, nil
	}

	canAddEnforcer := prop.CanAddEnforcer

	if prop.TaskTp != property.RootTaskType && !prop.IsFlashProp() {
		// Currently all plan cannot totally push down to TiKV.
		p.StoreTask(prop, base.InvalidTask)
		return base.InvalidTask, 0, nil
	}

	cntPlan = 0
	// prop should be read only because its cached hashcode might be not consistent
	// when it is changed. So we clone a new one for the temporary changes.
	newProp := prop.CloneEssentialFields()
	var plansFitsProp, plansNeedEnforce []base.PhysicalPlan
	var hintWorksWithProp bool
	// Maybe the plan can satisfy the required property,
	// so we try to get the task without the enforced sort first.
	if newProp.HasNullsHigh() && !canPassNullsHighProp(p.Self()) {
		// Only a DataSource can provide NULLs-high order without a Sort, through
		// the operators that canPassNullsHighProp allows in between.
		hintWorksWithProp = true
	} else {
		plansFitsProp, hintWorksWithProp, err = p.Self().ExhaustPhysicalPlans(newProp)
		if err != nil {
			return nil, 0, err
		}
	}
	if !hintWorksWithProp && !newProp.IsSortItemEmpty() {
		// If there is a hint in the plan and the hint cannot satisfy the property,
		// we enforce this property and try to generate the PhysicalPlan again to
		// make sure the hint can work.
		canAddEnforcer = true
	}

	if canAddEnforcer {
		// Then, we use the empty property to get physicalPlans and
		// try to get the task with an enforced sort.
		newProp.SortItems = []property.SortItem{}
		newProp.SortItemsForPartition = []property.SortItem{}
		newProp.ExpectedCnt = math.MaxFloat64
		newProp.MPPPartitionCols = nil
		newProp.MPPPartitionTp = property.AnyType
		var hintCanWork bool
		plansNeedEnforce, hintCanWork, err = p.Self().ExhaustPhysicalPlans(newProp)
		if err != nil {
			return nil, 0, err
		}
		if hintCanWork && !hintWorksWithProp {
			// If the hint can work with the empty property, but cannot work with
			// the required property, we give up `plansFitProp` to make sure the hint
			// can work.
			plansFitsProp = nil
		}
		if !hintCanWork && !hintWorksWithProp && !prop.CanAddEnforcer {
			// If the original property is not enforced and hint cannot
			// work anyway, we give up `plansNeedEnforce` for efficiency,
			plansNeedEnforce = nil
		}
		newProp = prop
	}

	var cnt int64
	var curTask base.Task
	if bestTask, cnt, err = enumeratePhysicalPlans4Task(p, plansFitsProp, newProp, false, planCounter, opt); err != nil {
		return nil, 0, err
	}
	cntPlan += cnt
	if planCounter.Empty() {
		goto END
	}

	curTask, cnt, err = enumeratePhysicalPlans4Task(p, plansNeedEnforce, newProp, true, planCounter, opt)
	if err != nil {
		return nil, 0, err
	}
	cntPlan += cnt
	if planCounter.Empty() {
		bestTask = curTask
		goto END
	}
	appendCandidate4PhysicalOptimizeOp(opt, p, curTask.Plan(), prop)
	if curIsBetter, err := compareTaskCost(curTask, bestTask, opt); err != nil {
		return nil, 0, err
	} else if curIsBetter {
		bestTask = curTask
	}

END:
	p.StoreTask(prop, bestTask)
	return bestTask, cntPlan, nil
}

func findBestTask4LogicalMemTable(lp base.LogicalPlan, prop *property.PhysicalProperty, planCounter *base.PlanCounterTp, opt *optimizetrace.PhysicalOptimizeOp) (t base.Task, cntPlan int64, err error) {
	p := lp.(*logicalop.LogicalMemTable)
	if prop.MPPPartitionTp != property.AnyType {
		return base.InvalidTask, 0, nil
	}

	// If prop.CanAddEnforcer is true, the prop.SortItems need to be set nil for p.findBestTask.
	// Before function return, reset it for enforcing task prop.
	oldProp := prop.CloneEssentialFields()
	if prop.CanAddEnforcer {
		// First, get the bestTask without enforced prop
		prop.CanAddEnforcer = false
		cnt := int64(0)
		t, cnt, err = p.FindBestTask(prop, planCounter, opt)
		if err != nil {
			return nil, 0, err
		}
		prop.CanAddEnforcer = true
		if t != base.InvalidTask {
			cntPlan = cnt
			return
		}
		// Next, get the bestTask with enforced prop
		prop.SortItems = []property.SortItem{}
	}
	defer func() {
		if err != nil {
			return
		}
		if prop.CanAddEnforcer {
			*prop = *oldProp
			t = enforceProperty(prop, t, p.Plan.SCtx())
			prop.CanAddEnforcer = true
		}
	}()

	if !prop.IsSortItemEmpty() || planCounter.Empty() {
		return base.InvalidTask, 0, nil
	}
	memTable := PhysicalMemTable{
		DBName:         p.DBName,
		Table:          p.TableInfo,
		Columns:        p.Columns,
		Extractor:      p.Extractor,
		QueryTimeRange: p.QueryTimeRange,
	}.Init(p.SCtx(), p.StatsInfo(), p.QueryBlockOffset())
	memTable.SetSchema(p.Schema())
	planCounter.Dec(1)
	appendCandidate4PhysicalOptimizeOp(opt, p, memTable, prop)
	rt := &RootTask{}
	rt.SetPlan(memTable)
	return rt, 1, nil
}

// canPassNullsHighProp reports whether p passes a NULLs-high sort property (see
// property.SortItem.NullsHigh) to its child unchanged. Operators that order or
// merge rows themselves (merge join, stream agg, union scan...) only know the
// default NULL order, so they must not receive such a property.
func canPassNullsHighProp(p base.LogicalPlan) bool {
	switch p.(type) {
	case *logicalop.LogicalSelection, *logicalop.LogicalProjection:
		return true
	}
	return false
}

// tryToGetDualTask will check if the push down predicate has false constant. If so, it will return table dual.
func tryToGetDualTask(ds *logicalop.DataSource) (base.Task, error) {
	for _, cond := range ds.PushedDownConds {
		if con, ok := cond.(*expression.Constant); ok && con.DeferredExpr == nil && con.ParamMarker == nil {
			result, _, err := expression.EvalBool(ds.SCtx().GetExprCtx().GetEvalCtx(), []expression.Expression{cond}, chunk.Row{})
			if err != nil {
				return nil, err
			}
			if !result {
				dual := PhysicalTableDual{}.Init(ds.SCtx(), ds.StatsInfo(), ds.QueryBlockOffset())
				dual.SetSchema(ds.Schema())
				rt := &RootTask{}
				rt.SetPlan(dual)
				return rt, nil
			}
		}
	}
	return nil, nil
}

// indexMergePathMatch keeps a partial path's ordering decision and columns together
// as alternative paths are selected and copied into the IndexMerge candidate.
type indexMergePathMatch struct {
	result          property.PhysicalPropMatchResult
	matchedSortCols []*expression.Column
}

// candidatePath is used to maintain required info for skyline pruning.
type candidatePath struct {
	// TODO: This field is temporary for IS NOT NULL partial indexes. Remove it
	// once partial index planning derives residual filters and reader output columns together.
	notNullIndexReaderSchema *expression.Schema
	path                     *util.AccessPath
	accessCondsColMap        util.Col2Len // accessCondsColMap maps Column.UniqueID to column length for the columns in AccessConds.
	indexCondsColMap         util.Col2Len // indexCondsColMap maps Column.UniqueID to column length for the columns in AccessConds and indexFilters.
	matchPropResult          property.PhysicalPropMatchResult
	// matchedSortCols records the index columns satisfying SortItems for this candidate.
	matchedSortCols []*expression.Column
	// partialOrderMatchResult records whether this path can provide partial order using prefix index.
	partialOrderMatchResult property.PartialOrderMatchResult
	// matchWithAdvisorySortItems indicates the property matching used advisory
	// sort items (i.e. noSortItem && len(prop.AdvisorySortItems) > 0). Only relevant for IndexMerge.
	matchWithAdvisorySortItems bool
	// partialPathMatchResults stores each partial path's matchProperty result.
	// Length equals len(path.PartialIndexPaths). Only set for IndexMerge paths.
	partialPathMatchResults      []indexMergePathMatch
	countAfterAccess4IndexJoin   float64
	countAfterAccess4IndexJoinOK bool
	indexJoinCols                int  // how many index columns are used in access conditions in this IndexJoin.
	isFullRange                  bool // cached result of whether this path covers the full scan range.
	eqOrInCount                  int  // cached result of equalPredicateCount().
}

func compareBool(l, r bool) int {
	if l == r {
		return 0
	}
	if !l {
		return -1
	}
	return 1
}

func compareIndexBack(lhs, rhs *candidatePath) (int, bool) {
	result := compareBool(lhs.path.IsSingleScan, rhs.path.IsSingleScan)
	if result == 0 && !lhs.path.IsSingleScan {
		// if both lhs and rhs need to access table after IndexScan, we utilize the set of columns that occurred in AccessConds and IndexFilters
		// to compare how many table rows will be accessed.
		return util.CompareCol2Len(lhs.indexCondsColMap, rhs.indexCondsColMap)
	}
	return result, true
}

func compareGlobalIndex(lhs, rhs *candidatePath) int {
	if lhs.path.IsTablePath() || rhs.path.IsTablePath() ||
		len(lhs.path.PartialIndexPaths) != 0 || len(rhs.path.PartialIndexPaths) != 0 {
		return 0
	}
	return compareBool(lhs.path.Index.Global, rhs.path.Index.Global)
}

func (c *candidatePath) getCountAfterAccess4SkylinePruning() (float64, bool) {
	if c.indexJoinCols > 0 {
		if !c.countAfterAccess4IndexJoinOK {
			return 0, false
		}
		return c.countAfterAccess4IndexJoin, true
	}
	return c.path.CountAfterAccess, true
}

// compareRiskRatio compares the risk that the actual CountAfterAccess of two candidates is higher than
// estimated. The first return value is 1 if lhs has the lower risk, -1 if rhs has, 0 if neither does.
// The second is the risk ratio of the winner.
func compareRiskRatio(lhs, rhs *candidatePath) (int, float64) {
	lhsRiskRatio, rhsRiskRatio := 0.0, 0.0
	// MaxCountAfterAccess tracks the worst case "CountAfterAccess", accounting for scenarios that could
	// increase our row estimation, thus lhs/rhsRiskRatio represents the "risk" of the CountAfterAccess value.
	// Lower value means less risk that the actual row count is higher than the estimated one.
	if lhs.path.MaxCountAfterAccess > lhs.path.CountAfterAccess && lhs.path.CountAfterAccess > 0 {
		lhsRiskRatio = lhs.path.MaxCountAfterAccess / lhs.path.CountAfterAccess
	}
	if rhs.path.MaxCountAfterAccess > rhs.path.CountAfterAccess && rhs.path.CountAfterAccess > 0 {
		rhsRiskRatio = rhs.path.MaxCountAfterAccess / rhs.path.CountAfterAccess
	}
	sumLHS := lhs.path.CountAfterAccess + lhs.path.MaxCountAfterAccess
	sumRHS := rhs.path.CountAfterAccess + rhs.path.MaxCountAfterAccess
	// lhs has lower risk
	if lhsRiskRatio < rhsRiskRatio {
		if lhs.path.CountAfterAccess <= rhs.path.CountAfterAccess {
			return 1, lhsRiskRatio
		}
		if sumLHS < sumRHS && lhs.path.MinCountAfterAccess > 0 &&
			(lhs.path.MinCountAfterAccess <= rhs.path.MinCountAfterAccess || lhs.path.CountAfterIndex <= rhs.path.CountAfterIndex) {
			return 1, lhsRiskRatio
		}
	}
	// rhs has lower risk
	if rhsRiskRatio < lhsRiskRatio {
		if rhs.path.CountAfterAccess <= lhs.path.CountAfterAccess {
			return -1, rhsRiskRatio
		}
		if sumRHS < sumLHS && rhs.path.MinCountAfterAccess > 0 &&
			(rhs.path.MinCountAfterAccess <= lhs.path.MinCountAfterAccess || rhs.path.CountAfterIndex <= lhs.path.CountAfterIndex) {
			return -1, rhsRiskRatio
		}
	}
	return 0, 0
}

// compareCandidates is the core of skyline pruning, which is used to decide which candidate path is better.
// The first return value is 1 if lhs is better, -1 if rhs is better, 0 if they are equivalent or not comparable.
// The 2nd return value indicates whether the "better path" is missing statistics or not.
func compareCandidates(sctx base.PlanContext, statsTbl *statistics.Table, prop *property.PhysicalProperty, lhs, rhs *candidatePath) (int, bool) {
	// Due to #50125, full scan on MVIndex has been disabled, so MVIndex path might lead to 'can't find a proper plan' error at the end.
	// Avoid MVIndex path to exclude all other paths and leading to 'can't find a proper plan' error, see #49438 for an example.
	if isMVIndexPath(lhs.path) || isMVIndexPath(rhs.path) {
		return 0, false
	}
	// lhsPseudo == lhs has pseudo (no) stats for the table or index for the lhs path.
	// rhsPseudo == rhs has pseudo (no) stats for the table or index for the rhs path.
	//
	// For the return value - if lhs wins (1), we return lhsPseudo. If rhs wins (-1), we return rhsPseudo.
	// If there is no winner (0), we return false.
	//
	// This return value is used later in SkyLinePruning to determine whether we should preference an index scan
	// over a table scan. Allowing indexes without statistics to survive means they can win via heuristics where
	// they otherwise would have lost on cost.
	lhsPseudo, rhsPseudo, tablePseudo := false, false, false
	if statsTbl != nil {
		tablePseudo = statsTbl.HistColl.Pseudo
		lhsPseudo, rhsPseudo = isCandidatesPseudo(lhs, rhs, statsTbl)
	}
	// matchResult: comparison result of whether LHS vs RHS matches the required properties (1=LHS better, -1=RHS better, 0=equal)
	// globalResult: comparison result of global index vs local index preference (1=LHS better, -1=RHS better, 0=equal)
	matchResult, globalResult := compareBool(lhs.matchPropResult.Matched(), rhs.matchPropResult.Matched()), compareGlobalIndex(lhs, rhs)
	// accessResult: comparison result of access condition coverage (1=LHS better, -1=RHS better, 0=equal)
	// comparable1: whether the access conditions are comparable between LHS and RHS
	accessResult, comparable1 := util.CompareCol2Len(lhs.accessCondsColMap, rhs.accessCondsColMap)
	// scanResult: comparison result of index back scan efficiency (1=LHS better, -1=RHS better, 0=equal)
	//             scanResult will always be true for a table scan (because it is a single scan).
	//             This has the effect of allowing the table scan plan to not be pruned.
	// comparable2: whether the index back scan characteristics are comparable between LHS and RHS
	scanResult, comparable2 := compareIndexBack(lhs, rhs)
	// eqOrInResult: comparison result of equal/IN predicate coverage (1=LHS better, -1=RHS better, 0=equal)
	eqOrInResult := compareEqOrIn(lhs, rhs, sctx.GetSessionVars().RangeMaxCount)
	// riskResult: comparison result of risk factor (1=LHS better, -1=RHS better, 0=equal)
	// It is non-zero only when the worst case of one candidate's CountAfterAccess is above its estimate,
	// which today means that its ranges reach outside the statistics. When it is zero, every rule below
	// decides exactly as it did before risk was considered.
	riskResult, _ := compareRiskRatio(lhs, rhs)

	// totalSum is the aggregate score of all comparison metrics
	totalSum := accessResult + scanResult + matchResult + globalResult + eqOrInResult

	// predicateResult and riskTotalSum are used only when riskResult is non-zero.
	// An index may "win" because it has a better accessResult - but that access has high risk.
	// accessResult does not differentiate between range or equal/IN predicates.
	// Summing these 3 metrics ensures that a "high risk" index won't win ONLY on accessResult.
	// The high risk will negate that accessResult with eqOrIn being the tiebreaker or equalizer.
	predicateResult := accessResult + riskResult + eqOrInResult
	riskTotalSum := accessResult + scanResult + matchResult + globalResult
	leftDidNotLose := predicateResult >= 0 && scanResult >= 0 && matchResult >= 0 && globalResult >= 0
	rightDidNotLose := predicateResult <= 0 && scanResult <= 0 && matchResult <= 0 && globalResult <= 0

	pseudoResult := 0
	// Determine winner if one index doesn't have statistics and another has statistics
	if (lhsPseudo || rhsPseudo) && !tablePseudo && // At least one index doesn't have statistics
		(lhs.eqOrInCount > 0 || rhs.eqOrInCount > 0) { // At least one index has equal/IN predicates
		lhsFullMatch := isFullIndexMatch(lhs)
		rhsFullMatch := isFullIndexMatch(rhs)
		pseudoResult = comparePseudo(lhsPseudo, rhsPseudo, lhsFullMatch, rhsFullMatch, eqOrInResult, lhs.eqOrInCount, rhs.eqOrInCount)
		// A broad index lookup must not prune a table path on predicate counts alone.
		rangeMaxCount := sctx.GetSessionVars().RangeMaxCount
		if (pseudoResult > 0 && !canPseudoWinnerPrune(lhs, rhs, rangeMaxCount)) ||
			(pseudoResult < 0 && !canPseudoWinnerPrune(rhs, lhs, rangeMaxCount)) {
			pseudoResult = 0
		}
		// Predicate counts alone cannot justify pruning an index on different columns.
		// The winner must also strictly dominate the other path's access conditions.
		if pseudoResult > 0 && comparable1 && accessResult > 0 && totalSum >= 0 {
			return pseudoResult, lhsPseudo
		}
		if pseudoResult < 0 && comparable1 && accessResult < 0 && totalSum <= 0 {
			return pseudoResult, rhsPseudo
		}
	}

	// This rule is empirical but not always correct.
	// If x's range row count is significantly lower than y's, for example, 1000 times, we think x is better.
	lhsCountAfterAccess, lhsCountAfterAccessOK := lhs.getCountAfterAccess4SkylinePruning()
	rhsCountAfterAccess, rhsCountAfterAccessOK := rhs.getCountAfterAccess4SkylinePruning()
	// Runtime join keys reduce per-probe access counts. Skip this strong pruning rule
	// when their NDV is unstable and let the later IndexJoin NDV comparison decide.
	if lhsCountAfterAccessOK && rhsCountAfterAccessOK &&
		lhsCountAfterAccess > 100 && rhsCountAfterAccess > 100 && // to prevent some extreme cases, e.g. 0.01 : 10
		len(lhs.path.PartialIndexPaths) == 0 && len(rhs.path.PartialIndexPaths) == 0 && // not IndexMerge since its row count estimation is not accurate enough
		prop.ExpectedCnt == math.MaxFloat64 { // Limit may affect access row count
		threshold := float64(fixcontrol.GetIntWithDefault(sctx.GetSessionVars().OptimizerFixControl, fixcontrol.Fix45132, 1000))
		if threshold > 0 { // set it to 0 to disable this rule
			// riskResult is included to ensure we don't preference to a higher risk plan given that
			// this rule does not check the other criteria included below.
			if lhsCountAfterAccess/rhsCountAfterAccess > threshold && riskResult <= 0 {
				return -1, rhsPseudo // right wins - also return whether it has statistics (pseudo) or not
			}
			if rhsCountAfterAccess/lhsCountAfterAccess > threshold && riskResult >= 0 {
				return 1, lhsPseudo // left wins - also return whether it has statistics (pseudo) or not
			}
		}
	}

	if !comparable1 || !comparable2 {
		// These aren't comparable - meaning that they have different combinations of columns in
		// the access conditions or filters.
		// One or more predicates could carry high risk - so we want to compare that risk and other
		// metrics to see if we can determine a clear winner.
		// The 2 key metrics here are riskResult and predicateResult.
		// - riskResult tells us which candidate has lower risk
		// - predicateResult already includes risk - we need ">1" or "<-1" to counteract the risk factor.
		// "DidNotLose" and riskTotalSum are also factored in to ensure that the winner is better overall.
		if riskResult > 0 && leftDidNotLose && riskTotalSum >= 0 && predicateResult > 1 {
			return 1, lhsPseudo // left wins - also return whether it has statistics (pseudo) or not
		}
		if riskResult < 0 && rightDidNotLose && riskTotalSum <= 0 && predicateResult < -1 {
			return -1, rhsPseudo // right wins - also return whether it has statistics (pseudo) or not
		}
		return 0, false // No winner (0). Do not return the pseudo result
	}
	if riskResult != 0 {
		// One candidate carries more risk than the other: it must not win on accessResult alone.
		// leftDidNotLose, but one of the metrics is a win
		if leftDidNotLose && riskTotalSum > 0 {
			return 1, lhsPseudo // left wins - also return whether it has statistics (pseudo) or not
		}
		// rightDidNotLose, but one of the metrics is a win
		if rightDidNotLose && riskTotalSum < 0 {
			return -1, rhsPseudo // right wins - also return whether it has statistics (pseudo) or not
		}
		return 0, false // No winner (0). Do not return the pseudo result
	}
	if accessResult >= 0 && scanResult >= 0 && matchResult >= 0 && globalResult >= 0 && eqOrInResult >= 0 && totalSum > 0 {
		return 1, lhsPseudo // left wins - also return whether it has statistics (pseudo) or not
	}
	if accessResult <= 0 && scanResult <= 0 && matchResult <= 0 && globalResult <= 0 && eqOrInResult <= 0 && totalSum < 0 {
		return -1, rhsPseudo // right wins - also return whether it has statistics (pseudo) or not
	}
	return 0, false // No winner (0). Do not return the pseudo result
}

func isCandidatesPseudo(lhs, rhs *candidatePath, statsTbl *statistics.Table) (lhsPseudo, rhsPseudo bool) {
	lhsPseudo, rhsPseudo = statsTbl.HistColl.Pseudo, statsTbl.HistColl.Pseudo
	if len(lhs.path.PartialIndexPaths) == 0 && len(rhs.path.PartialIndexPaths) == 0 {
		if !lhs.path.IsTablePath() && lhs.path.Index != nil {
			lhsPseudo = !hasStatsForEstimation(lhs, statsTbl)
		}
		if !rhs.path.IsTablePath() && rhs.path.Index != nil {
			rhsPseudo = !hasStatsForEstimation(rhs, statsTbl)
		}
	}
	return lhsPseudo, rhsPseudo
}

// hasStatsForEstimation returns true if the index of the candidate has statistics, or if every column
// referenced by its access conditions has statistics. In the latter case, the row count of the index
// is estimated from the column statistics (using exponential backoff for multiple columns), so the
// candidate can be compared on its estimates rather than on the missing-statistics heuristics.
func hasStatsForEstimation(c *candidatePath, statsTbl *statistics.Table) bool {
	if statsTbl.ColAndIdxExistenceMap.HasAnalyzed(c.path.Index.ID, true) {
		return true
	}
	if len(c.accessCondsColMap) == 0 {
		return false
	}
	found := 0
	for _, col := range c.path.IdxCols {
		if _, ok := c.accessCondsColMap[col.UniqueID]; !ok {
			continue
		}
		if !statsTbl.ColAndIdxExistenceMap.HasAnalyzed(col.ID, false) {
			return false
		}
		found++
	}
	return found == len(c.accessCondsColMap)
}

// isBroadIndexLookup returns true if c is a non-covering index that may read so much of the table that a
// table lookup per row can cost more than scanning the table. That is the case if either:
//   - its own estimate reads at least cost.SelectionFactor (the default selectivity) of tableRows. The estimate
//     of an index without statistics is unreliable, but it still scales with the number of ranges. For example,
//     a single column IN list with 900 values is estimated to read 90% of the table.
//   - it has more ranges than rangeMaxCount (tidb_opt_range_max_count). Zero disables this check.
//
// See https://github.com/pingcap/tidb/issues/72561.
func isBroadIndexLookup(c *candidatePath, tableRows float64, rangeMaxCount int64) bool {
	if c.path.IsTablePath() || c.path.IsSingleScan {
		return false
	}
	if rangeMaxCount > 0 && int64(len(c.path.Ranges)) > rangeMaxCount {
		return true
	}
	return c.path.CountAfterAccess > 0 && c.path.CountAfterAccess >= tableRows*cost.SelectionFactor
}

// canPseudoWinnerPrune returns false if winner is a broad index lookup relative to the table path loser,
// so that both paths are left for cost comparison.
func canPseudoWinnerPrune(winner, loser *candidatePath, rangeMaxCount int64) bool {
	return !loser.path.IsTablePath() || !isBroadIndexLookup(winner, loser.path.CountAfterAccess, rangeMaxCount)
}

func comparePseudo(lhsPseudo, rhsPseudo, lhsFullMatch, rhsFullMatch bool, eqOrInResult, lhsEqOrInCount, rhsEqOrInCount int) int {
	// TO-DO: Consider a separate set of rules for global indexes.
	// If one index has statistics and the other does not, choose the index with statistics if it
	// has the same or higher number of equal/IN predicates.
	if !lhsPseudo && lhsEqOrInCount > 0 && eqOrInResult >= 0 {
		return 1 // left wins
	}
	if !rhsPseudo && rhsEqOrInCount > 0 && eqOrInResult <= 0 {
		return -1 // right wins
	}
	// keep an index without statistics if that index has more equal/IN predicates, AND:
	// 1) there are at least 2 equal/INs
	// 2) OR - it's a full index match for all index predicates
	if lhsPseudo && eqOrInResult > 0 &&
		(lhsEqOrInCount > 1 || lhsFullMatch) {
		return 1 // left wins
	}
	if rhsPseudo && eqOrInResult < 0 &&
		(rhsEqOrInCount > 1 || rhsFullMatch) {
		return -1 // right wins
	}
	return 0
}

// Return the index with the higher EqOrInCondCount as winner (1 for lhs, -1 for rhs, 0 for tie),
// unless its range count exceeds rangeMaxCount. Zero disables this threshold.
// For example:
//
//	where a=1 and b=1 and c=1 and d=1
//	lhs == idx(a, b, e) <-- lhsEqOrInCount == 2 (loser)
//	rhs == idx(d, c, b) <-- rhsEqOrInCount == 3 (winner)
func compareEqOrIn(lhs, rhs *candidatePath, rangeMaxCount int64) (predCompare int) {
	if len(lhs.path.PartialIndexPaths) > 0 || len(rhs.path.PartialIndexPaths) > 0 {
		// If either path has partial index paths, we cannot reliably compare EqOrIn conditions.
		return 0
	}
	if lhs.eqOrInCount > rhs.eqOrInCount {
		// More equality/IN predicates can produce many seeks. Do not give that path an
		// advantage on predicate count alone; leave the other skyline dimensions intact.
		if rangeMaxCount > 0 && int64(len(lhs.path.Ranges)) > rangeMaxCount {
			return 0
		}
		return 1
	}
	if lhs.eqOrInCount < rhs.eqOrInCount {
		if rangeMaxCount > 0 && int64(len(rhs.path.Ranges)) > rangeMaxCount {
			return 0
		}
		return -1
	}
	// We didn't find a winner
	return 0
}

func isFullIndexMatch(candidate *candidatePath) bool {
	// Check if the DNF condition is a full match
	if candidate.path.IsDNFCond && candidate.hasOnlyEqualPredicatesInDNF() {
		return candidate.path.MinAccessCondsForDNFCond >= len(candidate.path.Index.Columns)
	}
	// Check if the index covers all access conditions for non-DNF conditions
	return candidate.path.EqOrInCondCount > 0 && len(candidate.indexCondsColMap) >= len(candidate.path.Index.Columns)
}

// matchProperty returns the index columns satisfying SortItems in sort-item order.
func matchProperty(ds *logicalop.DataSource, path *util.AccessPath, prop *property.PhysicalProperty) (property.PhysicalPropMatchResult, []*expression.Column) {
	// This function may set the two fields below for the PropMatchedNeedMergeSort case, so we reset them here to
	// avoid leaving the AccessPath with an inconsistent state when there are multiple calls to matchProperty with
	// different properties.
	path.GroupedRanges = nil
	path.GroupByColIdxs = nil
	path.NullsHighColIdxs = nil

	if ds.Table.Type().IsClusterTable() && !prop.IsSortItemEmpty() {
		// TableScan with cluster table can't keep order.
		return property.PropNotMatched, nil
	}
	if prop.VectorProp.VectorHelper != nil && path.Index != nil && path.Index.VectorInfo != nil {
		if path.Index == nil || path.Index.VectorInfo == nil {
			return property.PropNotMatched, nil
		}
		if ds.TableInfo.Columns[path.Index.Columns[0].Offset].ID != prop.VectorProp.Column.ID {
			return property.PropNotMatched, nil
		}

		if model.IndexableFnNameToDistanceMetric[prop.VectorProp.DistanceFnName.L] != path.Index.VectorInfo.DistanceMetric {
			return property.PropNotMatched, nil
		}
		return property.PropMatched, nil
	}
	if path.IsIntHandlePath {
		pkCol := ds.GetPKIsHandleCol()
		if len(prop.SortItems) != 1 || pkCol == nil {
			return property.PropNotMatched, nil
		}
		item := prop.SortItems[0]
		if !item.Col.EqualColumn(pkCol) ||
			path.StoreType == kv.TiFlash && item.Desc {
			return property.PropNotMatched, nil
		}
		return property.PropMatched, nil
	}
	all, _ := prop.AllSameOrder()
	// When the prop is empty or `all` is false, `matchProperty` is better to be `PropNotMatched` because
	// it needs not to keep order for index scan.
	if prop.IsSortItemEmpty() || !all {
		return property.PropNotMatched, nil
	}

	// For non-unique secondary indexes on CommonHandle tables, the index physically
	// stores (index_cols, PK_cols). Build an effective column list that includes the
	// PK suffix so that ORDER BY on PK columns can be recognised.
	//
	// Skip this when CommonHandleVersion == 0 with new collation enabled and
	// the handle contains non-binary string columns. In v0, string handle columns
	// are stored as sortKey bytes (collation weight), not original values. If we
	// extend idxCols and the query triggers PropMatchedNeedMergeSort (e.g. IN
	// predicate), the merge-sort comparator would apply the column's collation to
	// sortKey bytes, producing incorrect ordering.
	idxCols := path.IdxCols
	idxColLens := path.IdxColLens
	if path.Index != nil && !path.Index.Unique && !path.Index.Primary &&
		ds.TableInfo.IsCommonHandle && len(ds.CommonHandleCols) > 0 &&
		len(ds.CommonHandleLens) == len(ds.CommonHandleCols) &&
		len(path.Index.Columns) == len(path.IdxCols) &&
		!ds.HasV0NewCollationStringHandle() {
		extended := false
		for i, handleCol := range ds.CommonHandleCols {
			if handleCol == nil {
				continue
			}
			alreadyInIndex := false
			for _, col := range idxCols {
				if col != nil && col.EqualColumn(handleCol) {
					alreadyInIndex = true
					break
				}
			}
			if !alreadyInIndex {
				if !extended {
					idxCols = make([]*expression.Column, len(path.IdxCols), len(path.IdxCols)+len(ds.CommonHandleCols))
					copy(idxCols, path.IdxCols)
					idxColLens = make([]int, len(path.IdxColLens), len(path.IdxColLens)+len(ds.CommonHandleCols))
					copy(idxColLens, path.IdxColLens)
					extended = true
				}
				idxCols = append(idxCols, handleCol)
				idxColLens = append(idxColLens, ds.CommonHandleLens[i])
			}
		}
	}

	if len(idxCols) < len(prop.SortItems) {
		return property.PropNotMatched, nil
	}

	// Basically, if `prop.SortItems` is the prefix of `idxCols`, then the property is matched.
	// However, we need to consider the situations when some columns of `path.IdxCols` are evaluated as constant.
	// For example:
	// ```
	// create table t(a int, b int, c int, d int, index idx_a_b_c(a, b, c), index idx_d_c_b_a(d, c, b, a));
	// select * from t where a = 1 order by b, c;
	// select * from t where b = 1 order by a, c;
	// select * from t where d = 1 and b = 2 order by c, a;
	// select * from t where d = 1 and b = 2 order by c, b, a;
	// ```
	// In the first two `SELECT` statements, `idx_a_b_c` matches the sort order.
	// In the last two `SELECT` statements, `idx_d_c_b_a` matches the sort order.
	// Hence, we use `path.ConstCols` to deal with the above situations. This corresponds to Case 2 in the code below.
	//
	// Moreover, we also need to consider the situation when some columns of `path.IdxCols` are a list of constant
	// values. For example, for query `SELECT * FROM t WHERE a IN (1,2,3) ORDER BY b, c`, we can use `idx_a_b_c` to
	// access 3 ranges and use a merge sort to satisfy `ORDER BY b, c`. This corresponds to Case 3 in the code below.
	//
	// A sort item with NullsHigh on a nullable column is special: the index returns NULLs first. For the first
	// matched sort item, we split the ranges into a NULL part and a non-NULL part and merge sort them, which puts
	// the NULLs last. See GroupRangesByCols.
	matchedCols := make([]*expression.Column, 0, len(prop.SortItems))
	groupByColIdxs := make([]int, 0)
	var nullsHighColIdxs []int
	colIdx := 0
	evalCtx := ds.SCtx().GetExprCtx().GetEvalCtx()
	for i, sortItem := range prop.SortItems {
		found := false
		for ; colIdx < len(idxCols); colIdx++ {
			// Case 1: this sort item is satisfied by the index column, go to match the next sort item.
			// EqualByExprAndID, not EqualColumn: when several expression indexes repeat the same
			// expression, each one owns a distinct hidden generated column, and the sort item was
			// substituted with only one of them. Those columns compute the same value, so an index
			// carrying any of them still delivers the requested order.
			idxCol := idxCols[colIdx]
			// INSERT IGNORE can coerce NULL to a zero value in a NOT NULL generated
			// column, so equal expressions alone do not guarantee equal ordering.
			if idxCol != nil && idxColLens[colIdx] == types.UnspecifiedLength &&
				(sortItem.Col.EqualColumn(idxCol) ||
					mysql.HasNotNullFlag(sortItem.Col.RetType.GetFlag()) == mysql.HasNotNullFlag(idxCol.RetType.GetFlag()) &&
						sortItem.Col.EqualByExprAndID(evalCtx, idxCol)) {
				found = true
				if sortItem.NullsHigh && !mysql.HasNotNullFlag(idxCol.RetType.GetFlag()) {
					// Splitting only works when the index columns before this one are constant in each range,
					// and the merge sort only supports index scans.
					if i > 0 || path.Index == nil || path.IsCommonHandlePath {
						found = false
						break
					}
					nullsHighColIdxs = append(nullsHighColIdxs, colIdx)
				}
				matchedCols = append(matchedCols, idxCol)
				colIdx++
				break
			}
			// Below: this sort item is not satisfied by the index column

			// Case 2: the accessed range on this index column is a single constant value, so we can skip this
			// column and try to use the next index column to satisfy this sort item.
			if path.ConstCols != nil && colIdx < len(path.ConstCols) && path.ConstCols[colIdx] {
				continue
			}

			// Check if the accessed range on this index column is a single constant value **for each range**.
			allRangesPoint := true
			for _, ran := range path.Ranges {
				if len(ran.LowVal) <= colIdx || len(ran.HighVal) <= colIdx {
					allRangesPoint = false
					break
				}
				cmpResult, err := ran.LowVal[colIdx].Compare(
					ds.SCtx().GetSessionVars().StmtCtx.TypeCtx(),
					&ran.HighVal[colIdx],
					ran.Collators[colIdx],
				)
				if err != nil || cmpResult != 0 {
					allRangesPoint = false
					break
				}
			}
			// Case 3: the accessed range on this index column is a constant value in each range respectively,
			// we can also skip this column and try the next index column. But we need to record this column
			// as a "group by" column, because we need to do a merge sort on these ranges later.
			// So `len(groupByColIdxs) > 0` means we need to do a merge sort to satisfy the required property.
			if allRangesPoint {
				groupByColIdxs = append(groupByColIdxs, colIdx)
				continue
			}
			// Case 4: cannot satisfy this sort item, the path cannot match the required property.
			intest.Assert(!found)
			break
		}
		if !found {
			return property.PropNotMatched, nil
		}
	}
	if len(groupByColIdxs) > 0 || len(nullsHighColIdxs) > 0 {
		// Ranges on correlated columns are placeholders here and are not single values yet. They are rebuilt
		// from the outer row, and checked by GroupRangesByCols, when the executor opens the scan.
		checkPoints := true
		for _, cond := range path.AccessConds {
			if len(expression.ExtractCorColumns(cond)) == 0 {
				continue
			}
			checkPoints = false
			// A correlated TIMESTAMP bound can be calendar-invalid for some outer rows. The rebuilt range then
			// falls back to a wider one with the predicate kept as a filter (see
			// SplitCorColAccessCondFromFilters), so the columns before a NULLs-high column are no longer
			// single values and the NULLs cannot be split off.
			condCols := expression.ExtractColumns(cond)
			for _, nullsHighColIdx := range nullsHighColIdxs {
				for _, idxCol := range idxCols[:nullsHighColIdx] {
					if idxCol.RetType.GetType() == mysql.TypeTimestamp && slices.ContainsFunc(condCols, func(c *expression.Column) bool { return c.EqualColumn(idxCol) }) {
						return property.PropNotMatched, nil
					}
				}
			}
		}
		groups, err := groupRangesByCols(path.Ranges, groupByColIdxs, nullsHighColIdxs, checkPoints)
		if err != nil {
			return property.PropNotMatched, nil
		}
		// Multiple ranges can be put into one cop task. But when we group them, they are forced to be split into
		// multiple cop tasks. This can cause large overhead besides the merge sort operation itself.
		// After some performance tests, we set a threshold here to limit the max number of groups to prevent this
		// overhead becomes too large unexpectedly.
		const maxGroupCount = 2048
		if len(groups) > maxGroupCount {
			return property.PropNotMatched, nil
		}
		// With nullsHighColIdxs we always merge sort, even when the ranges contain no NULLs, because rebuilt
		// ranges (plan cache, correlated columns) may contain them.
		if len(groups) > 0 || len(nullsHighColIdxs) > 0 {
			path.GroupedRanges = groups
			path.GroupByColIdxs = groupByColIdxs
			path.NullsHighColIdxs = nullsHighColIdxs
			return property.PropMatchedNeedMergeSort, matchedCols
		}
	}
	return property.PropMatched, matchedCols
}

// matchPartialOrderProperty checks if the index can provide partial order for TopN optimization.
// Unlike matchProperty, this function allows a prefix index to match ORDER BY columns.
func matchPartialOrderProperty(path *util.AccessPath, partialOrderInfo *property.PartialOrderInfo) property.PartialOrderMatchResult {
	emptyResult := property.PartialOrderMatchResult{Matched: false}
	if partialOrderInfo == nil || path.Index == nil || len(path.IdxCols) == 0 {
		return emptyResult
	}

	sortItems := partialOrderInfo.SortItems
	if len(sortItems) == 0 {
		return emptyResult
	}

	allSameOrder, _ := partialOrderInfo.AllSameOrder()
	if !allSameOrder {
		return emptyResult
	}

	indexColCount := len(path.Index.Columns)
	if len(path.FullIdxCols) < indexColCount || len(path.FullIdxColLens) < indexColCount {
		return emptyResult
	}
	if indexColCount > len(sortItems) {
		return emptyResult
	}
	if path.Index.Columns[indexColCount-1].Length == types.UnspecifiedLength {
		return emptyResult
	}

	orderByCols := make([]*expression.Column, 0, len(sortItems))
	for _, item := range sortItems {
		orderByCols = append(orderByCols, item.Col)
	}

	for i := range indexColCount {
		idxCol := path.FullIdxCols[i]
		if idxCol == nil {
			return emptyResult
		}
		if !orderByCols[i].EqualColumn(idxCol) {
			return emptyResult
		}
		if path.FullIdxColLens[i] != types.UnspecifiedLength {
			if i != indexColCount-1 {
				return emptyResult
			}
			return property.PartialOrderMatchResult{
				Matched:   true,
				PrefixCol: idxCol,
				PrefixLen: path.FullIdxColLens[i],
			}
		}
	}
	return emptyResult
}

// GroupRangesByCols groups the ranges by the values of the columns specified by groupByColIdxs. Then, for each
// column in nullsHighColIdxs, every group is split into the ranges where that column is NULL and the ranges where
// it is not. A keep-order scan returns NULLs first, so a merge sort that orders NULLs high needs them in separate
// groups. The index columns before a nullsHighColIdxs column must be constant within each range.
//
// The grouping is only valid when those columns hold a single value in each range. That is checked when the plan is
// built, but ranges rebuilt later (plan cache parameters, correlated columns) can lose it: `c = ? OR c = ?` gives
// two point ranges for (1, 3) and one range [1,2] for (1, 2). An error is returned then, so a cached plan is
// abandoned and the statement is optimized again.
func GroupRangesByCols(ranges []*ranger.Range, groupByColIdxs, nullsHighColIdxs []int) ([][]*ranger.Range, error) {
	return groupRangesByCols(ranges, groupByColIdxs, nullsHighColIdxs, true)
}

// groupRangesByCols is GroupRangesByCols with the single-value check made optional. Only matchProperty turns it
// off, for the placeholder ranges of correlated columns.
func groupRangesByCols(ranges []*ranger.Range, groupByColIdxs, nullsHighColIdxs []int, checkPoints bool) ([][]*ranger.Range, error) {
	if checkPoints {
		for _, ran := range ranges {
			for _, colIdx := range groupByColIdxs {
				if !rangeColIsPoint(ran, colIdx) {
					return nil, errors.Errorf("unexpected range %v when grouping by index column %d", ran, colIdx)
				}
			}
			for _, nullsHighColIdx := range nullsHighColIdxs {
				for colIdx := range nullsHighColIdx {
					if !rangeColIsPoint(ran, colIdx) {
						return nil, errors.Errorf("unexpected range %v when splitting NULLs of index column %d", ran, nullsHighColIdx)
					}
				}
			}
		}
	}
	groups := [][]*ranger.Range{ranges}
	if len(groupByColIdxs) > 0 {
		var err error
		groups, err = groupRangesByColValues(ranges, groupByColIdxs)
		if err != nil {
			return nil, err
		}
	}
	for _, colIdx := range nullsHighColIdxs {
		split := make([][]*ranger.Range, 0, 2*len(groups))
		for _, group := range groups {
			nonNull, null, err := splitRangesByNull(group, colIdx)
			if err != nil {
				return nil, err
			}
			if len(nonNull) > 0 {
				split = append(split, nonNull)
			}
			if len(null) > 0 {
				split = append(split, null)
			}
		}
		groups = split
	}
	return groups, nil
}

// rangeColIsPoint reports whether the range restricts the index column colIdx to a single value.
func rangeColIsPoint(ran *ranger.Range, colIdx int) bool {
	if len(ran.LowVal) <= colIdx || len(ran.HighVal) <= colIdx {
		return false
	}
	cmpResult, err := ran.LowVal[colIdx].Compare(types.DefaultStmtNoWarningContext, &ran.HighVal[colIdx], ran.Collators[colIdx])
	return err == nil && cmpResult == 0
}

// splitRangesByNull splits the ranges into the parts where the index column colIdx is NULL and is not NULL. The
// columns before colIdx must be constant within each range.
func splitRangesByNull(ranges []*ranger.Range, colIdx int) (nonNull, null []*ranger.Range, _ error) {
	for _, ran := range ranges {
		width := len(ran.LowVal)
		if len(ran.HighVal) != width || width < colIdx {
			return nil, nil, errors.Errorf("unexpected range %v when splitting NULLs of index column %d", ran, colIdx)
		}
		switch {
		case width > colIdx && !ran.LowVal[colIdx].IsNull():
			nonNull = append(nonNull, ran)
		case width > colIdx && ran.HighVal[colIdx].IsNull():
			null = append(null, ran)
		default:
			// The range spans NULL and non-NULL values of the column: either the column is not constrained
			// (width == colIdx), or the range is [NULL, x] on the last column.
			if width > colIdx+1 || (width == colIdx && (ran.LowExclude || ran.HighExclude)) {
				return nil, nil, errors.Errorf("unexpected range %v when splitting NULLs of index column %d", ran, colIdx)
			}
			prefix := ran.LowVal[:colIdx]
			collators := slices.Clone(ran.Collators[:colIdx])
			collators = append(collators, collate.GetBinaryCollator())
			if !ran.LowExclude {
				null = append(null, &ranger.Range{
					LowVal:    append(slices.Clone(prefix), types.Datum{}),
					HighVal:   append(slices.Clone(prefix), types.Datum{}),
					Collators: collators,
				})
			}
			nonNullRange := &ranger.Range{
				LowVal:    append(slices.Clone(prefix), types.MinNotNullDatum()),
				HighVal:   append(slices.Clone(prefix), types.MaxValueDatum()),
				Collators: slices.Clone(collators),
			}
			if width > colIdx {
				nonNullRange.HighVal[colIdx] = ran.HighVal[colIdx]
				nonNullRange.HighExclude = ran.HighExclude
				nonNullRange.Collators[colIdx] = ran.Collators[colIdx]
			}
			nonNull = append(nonNull, nonNullRange)
		}
	}
	return nonNull, null, nil
}

// groupRangesByColValues groups the ranges by the values of the columns specified by groupByColIdxs.
func groupRangesByColValues(ranges []*ranger.Range, groupByColIdxs []int) ([][]*ranger.Range, error) {
	groups := make(map[string][]*ranger.Range)
	for _, ran := range ranges {
		var datums []types.Datum
		for _, idx := range groupByColIdxs {
			datums = append(datums, ran.LowVal[idx])
		}
		// We just use it to group the values, so any time zone is ok.
		keyBytes, err := codec.EncodeValue(time.UTC, nil, datums...)
		intest.AssertNoError(err)
		if err != nil {
			return nil, err
		}
		key := string(keyBytes)
		groups[key] = append(groups[key], ran)
	}

	// Convert map to slice
	result := slices.Collect(maps.Values(groups))
	return result, nil
}

// matchPropForIndexMergeAlternatives will match the prop with inside PartialAlternativeIndexPaths, and choose
// 1 matched alternative to be a determined index merge partial path for each dimension in PartialAlternativeIndexPaths.
// finally, after we collected the all decided index merge partial paths, we will output a concrete index merge path
// with field PartialIndexPaths is fulfilled here.
//
// as we mentioned before, after deriveStats is done, the normal index OR path will be generated like below:
//
//	    `create table t (a int, b int, c int, key a(a), key b(b), key ac(a, c), key bc(b, c))`
//		`explain format='verbose' select * from t where a=1 or b=1 order by c`
//
// like the case here:
// normal index merge OR path should be:
// for a=1, it has two partial alternative paths: [a, ac]
// for b=1, it has two partial alternative paths: [b, bc]
// and the index merge path:
//
//	indexMergePath: {
//	    PartialIndexPaths: empty                          // 1D array here, currently is not decided yet.
//	    PartialAlternativeIndexPaths: [[a, ac], [b, bc]]  // 2D array here, each for one DNF item choices.
//	}
//
// let's say we have a prop requirement like sort by [c] here, we will choose the better one [ac] (because it can keep
// order) for the first batch [a, ac] from PartialAlternativeIndexPaths; and choose the better one [bc] (because it can
// keep order too) for the second batch [b, bc] from PartialAlternativeIndexPaths. Finally we output a concrete index
// merge path as
//
//	indexMergePath: {
//	    PartialIndexPaths: [ac, bc]                       // just collected since they match the prop.
//	    ...
//	}
//
// how about the prop is empty? that means the choice to be decided from [a, ac] and [b, bc] is quite random just according
// to their countAfterAccess. That's why we use a slices.SortFunc(matchIdxes, func(a, b int){}) inside there. After sort,
// the ASC order of matchIdxes of matched paths are ordered by their countAfterAccess, choosing the first one is straight forward.
//
// there is another case shown below, just the pick the first one after matchIdxes is ordered is not always right, as shown:
// special logic for alternative paths:
//
//	index merge:
//	   matched paths-1: {pk, index1}
//	   matched paths-2: {pk}
//
// if we choose first one as we talked above, says pk here in the first matched paths, then path2 has no choice(avoiding all same
// index logic inside) but pk, this will result in all single index failure. so we need to sort the matchIdxes again according to
// their matched paths length, here mean:
//
//	index merge:
//	   matched paths-1: {pk, index1}
//	   matched paths-2: {pk}
//
// and let matched paths-2 to be the first to make their determination --- choosing pk here, then next turn is matched paths-1 to
// make their choice, since pk is occupied, avoiding-all-same-index-logic inside will try to pick index1 here, so work can be done.
//
// at last, according to determinedIndexPartialPaths to rewrite their real countAfterAccess, this part is move from deriveStats to
// here.
func matchPropForIndexMergeAlternatives(ds *logicalop.DataSource, path *util.AccessPath, prop *property.PhysicalProperty) (*util.AccessPath, []indexMergePathMatch, bool, property.PhysicalPropMatchResult) {
	// target:
	//	1: index merge case, try to match the every alternative partial path to the order property as long as
	//	possible, and generate that property-matched index merge path out if any.
	//	2: If the prop is empty (means no sort requirement) but AdvisorySortItems is set, prefer alternatives
	//	that can satisfy the advisory sort items for potential Limit pushdown.
	//	3: If neither, generate a random index partial combination path from all alternatives.

	// Execution part doesn't support the merge operation for intersection case yet.
	// The index merge reader's merge sort does not support NULLs-high order either.
	if path.IndexMergeIsIntersection || prop.HasNullsHigh() {
		return nil, nil, false, property.PropNotMatched
	}

	noSortItem := prop.IsSortItemEmpty()
	allSame, _ := prop.AllSameOrder()
	if !allSame {
		return nil, nil, false, property.PropNotMatched
	}

	// When SortItems is empty and AdvisorySortItems is set, use advisory items
	// as soft sort requirements. Alternatives that satisfy AdvisorySortItems
	// can benefit from Limit pushdown.
	useAdvisorySortItems := noSortItem && len(prop.AdvisorySortItems) > 0
	var advisoryProp *property.PhysicalProperty
	if useAdvisorySortItems {
		advisoryProp = prop.CloneEssentialFields()
		advisoryProp.SortItems = advisoryProp.AdvisorySortItems
	}

	// step1: match the property from all the index partial alternative paths.
	determinedIndexPartialPaths := make([]*util.AccessPath, 0, len(path.PartialAlternativeIndexPaths))
	partialPathMatchResults := make([]indexMergePathMatch, 0, len(path.PartialAlternativeIndexPaths))
	usedIndexMap := make(map[int64]struct{}, 1)
	useMVIndex := false
	for _, oneORBranch := range path.PartialAlternativeIndexPaths {
		matchIdxes := make([]int, 0, 1)
		// altMatchResults[i] stores matchProperty results for each access path
		// in oneORBranch[i]. It is populated during advisory or fallback matching.
		var altMatchResults [][]indexMergePathMatch

		if useAdvisorySortItems {
			// First pass: prefer alternatives that satisfy AdvisorySortItems.
			altMatchResults = make([][]indexMergePathMatch, len(oneORBranch))
			for i, oneAlternative := range oneORBranch {
				match := true
				results := make([]indexMergePathMatch, 0, len(oneAlternative))
				for _, oneAccessPath := range oneAlternative {
					result, cols := matchProperty(ds, oneAccessPath, advisoryProp)
					results = append(results, indexMergePathMatch{result: result, matchedSortCols: cols})
					if !result.Matched() {
						match = false
					}
				}
				altMatchResults[i] = results
				if match {
					matchIdxes = append(matchIdxes, i)
				}
			}
		}

		// If no matches are found with advisory items, fall back to the default
		// matching logic.
		if len(matchIdxes) == 0 {
			altMatchResults = make([][]indexMergePathMatch, len(oneORBranch))
			for i, oneAlternative := range oneORBranch {
				// if there is some sort items and this path doesn't match this prop, continue.
				match := true
				results := make([]indexMergePathMatch, 0, len(oneAlternative))
				for _, oneAccessPath := range oneAlternative {
					var result property.PhysicalPropMatchResult
					var cols []*expression.Column
					if !noSortItem {
						result, cols = matchProperty(ds, oneAccessPath, prop)
					}
					results = append(results, indexMergePathMatch{result: result, matchedSortCols: cols})
					if !noSortItem && !result.Matched() {
						match = false
					}
				}
				altMatchResults[i] = results
				if !match {
					continue
				}
				// two possibilities here:
				// 1. no sort items requirement.
				// 2. matched with sorted items.
				matchIdxes = append(matchIdxes, i)
			}
		}
		if len(matchIdxes) == 0 {
			// if all index alternative of one of the cnf item's couldn't match the sort property,
			// the entire index merge union path can be ignored for this sort property, return false.
			return nil, nil, false, property.PropNotMatched
		}
		if len(matchIdxes) > 1 {
			// if matchIdxes greater than 1, we should sort this match alternative path by its CountAfterAccess.
			alternatives := oneORBranch
			slices.SortStableFunc(matchIdxes, func(a, b int) int {
				res := cmpAlternatives(ds.SCtx().GetSessionVars())(alternatives[a], alternatives[b])
				if res != 0 {
					return res
				}
				// If CountAfterAccess is same, any path is global index should be the first one.
				var lIsGlobalIndex, rIsGlobalIndex int
				if !alternatives[a][0].IsTablePath() && alternatives[a][0].Index.Global {
					lIsGlobalIndex = 1
				}
				if !alternatives[b][0].IsTablePath() && alternatives[b][0].Index.Global {
					rIsGlobalIndex = 1
				}
				return -cmp.Compare(lIsGlobalIndex, rIsGlobalIndex)
			})
		}
		lowestCountAfterAccessIdx := matchIdxes[0]
		determinedIndexPartialPaths = append(determinedIndexPartialPaths, util.SliceDeepClone(oneORBranch[lowestCountAfterAccessIdx])...)
		partialPathMatchResults = append(partialPathMatchResults, altMatchResults[lowestCountAfterAccessIdx]...)
		// record the index usage info to avoid choosing a single index for all partial paths
		var indexID int64
		if oneORBranch[lowestCountAfterAccessIdx][0].IsTablePath() {
			indexID = -1
		} else {
			indexID = oneORBranch[lowestCountAfterAccessIdx][0].Index.ID
			// record mv index because it's not affected by the all single index limitation.
			if oneORBranch[lowestCountAfterAccessIdx][0].Index.MVIndex {
				useMVIndex = true
			}
		}
		// record the lowestCountAfterAccessIdx's chosen index.
		usedIndexMap[indexID] = struct{}{}
	}
	// since all the choice is done, check the all single index limitation, skip check for mv index.
	// since ds index merge hints will prune other path ahead, lift the all single index limitation here.
	if len(usedIndexMap) == 1 && !useMVIndex && len(ds.IndexMergeHints) <= 0 {
		// if all partial path are using a same index, meaningless and fail over.
		return nil, nil, false, property.PropNotMatched
	}

	// Some top-level AND filters have already been used to build every chosen partial path.
	// For example, `a = 1 AND (b = 2 OR c = 3)` for index (a,b) and (a,c) doesn't need any global Selection.
	// Remove them after the alternatives are fixed, so the global Selection only keeps predicates that are not
	// guaranteed by all partial paths.
	tableFilters := removeCoveredIndexMergeTopLevelFilters(ds, path.TableFilters, determinedIndexPartialPaths)

	// step2: gen a new **concrete** index merge path.
	indexMergePath := &util.AccessPath{
		IndexMergeAccessMVIndex:  useMVIndex,
		PartialIndexPaths:        determinedIndexPartialPaths,
		IndexMergeIsIntersection: false,
		// inherit those determined can't pushed-down table filters.
		TableFilters: tableFilters,
	}
	// path.ShouldBeKeptCurrentFilter record that whether there are some part of the cnf item couldn't be pushed down to tikv already.
	shouldKeepCurrentFilter := path.KeepIndexMergeORSourceFilter
	for _, p := range determinedIndexPartialPaths {
		if p.KeepIndexMergeORSourceFilter {
			shouldKeepCurrentFilter = true
			break
		}
	}
	if shouldKeepCurrentFilter {
		// add the cnf expression back as table filer.
		indexMergePath.TableFilters = append(indexMergePath.TableFilters, path.IndexMergeORSourceFilter)
	}

	// step3: after the index merge path is determined, compute the countAfterAccess as usual.
	indexMergePath.CountAfterAccess = estimateCountAfterAccessForIndexMergeOR(ds, determinedIndexPartialPaths)
	if noSortItem {
		// since there is no sort property, index merge case is generated by random combination, each alternative with the lower/lowest
		// countAfterAccess, here the returned matchProperty should be PropNotMatched.
		return indexMergePath, partialPathMatchResults, useAdvisorySortItems, property.PropNotMatched
	}
	return indexMergePath, partialPathMatchResults, useAdvisorySortItems, property.PropMatched
}

func removeCoveredIndexMergeTopLevelFilters(
	ds *logicalop.DataSource,
	filters []expression.Expression,
	partialPaths []*util.AccessPath,
) []expression.Expression {
	if len(filters) == 0 || len(partialPaths) == 0 {
		return filters
	}
	remaining := make([]expression.Expression, 0, len(filters))
	for _, filter := range filters {
		if indexMergeTopLevelFilterCovered(ds, filter, partialPaths) {
			continue
		}
		remaining = append(remaining, filter)
	}
	return remaining
}

func indexMergeTopLevelFilterCovered(
	ds *logicalop.DataSource,
	filter expression.Expression,
	partialPaths []*util.AccessPath,
) bool {
	if expression.MaybeOverOptimized4PlanCache(ds.SCtx().GetExprCtx(), []expression.Expression{filter}) {
		return false
	}
	for _, path := range partialPaths {
		if !indexMergePartialPathCoversFilter(ds, path, filter) {
			return false
		}
	}
	return true
}

func indexMergePartialPathCoversFilter(
	ds *logicalop.DataSource,
	partialPath *util.AccessPath,
	filter expression.Expression,
) bool {
	filterHash := filter.HashCode()
	// Be conservative: only remove a filter when a normal index partial path
	// carries the exact predicate in AccessConds. Filters handled by table/MV
	// paths or by residual TableFilters still need the global Selection.
	if partialPath == nil || partialPath.IsTablePath() || isMVIndexPath(partialPath) {
		return false
	}
	if !isIndexCoveringCondition(ds, filter, partialPath.FullIdxCols, partialPath.FullIdxColLens) {
		return false
	}
	if expressionContainsHash(partialPath.TableFilters, filterHash) {
		return false
	}
	return expressionContainsHash(partialPath.AccessConds, filterHash)
}

func expressionContainsHash(exprs []expression.Expression, hash []byte) bool {
	for _, expr := range exprs {
		if bytes.Equal(expr.HashCode(), hash) {
			return true
		}
	}
	return false
}

func isMatchPropForIndexMerge(ds *logicalop.DataSource, path *util.AccessPath, prop *property.PhysicalProperty) ([]indexMergePathMatch, property.PhysicalPropMatchResult) {
	// Execution part doesn't support the merge operation for intersection case yet.
	// The index merge reader's merge sort does not support NULLs-high order either.
	if path.IndexMergeIsIntersection || prop.HasNullsHigh() {
		return nil, property.PropNotMatched
	}
	allSame, _ := prop.AllSameOrder()
	if !allSame {
		return nil, property.PropNotMatched
	}
	results := make([]indexMergePathMatch, 0, len(path.PartialIndexPaths))
	for _, partialPath := range path.PartialIndexPaths {
		result, cols := matchProperty(ds, partialPath, prop)
		results = append(results, indexMergePathMatch{result: result, matchedSortCols: cols})
		if !result.Matched() {
			return nil, property.PropNotMatched
		}
	}
	return results, property.PropMatched
}

func getTableCandidate(ds *logicalop.DataSource, path *util.AccessPath, prop *property.PhysicalProperty) *candidatePath {
	candidate := &candidatePath{path: path}
	candidate.matchPropResult, _ = matchProperty(ds, path, prop)
	candidate.accessCondsColMap = util.ExtractCol2Len(ds.SCtx().GetExprCtx().GetEvalCtx(), path.AccessConds, nil, nil)
	candidate.isFullRange = path.IsFullScanRange(ds.TableInfo)
	candidate.eqOrInCount = candidate.equalPredicateCount()
	return candidate
}

// notNullIndexSchema returns the ordinary index reader's output when the
// only unavailable column is used exclusively by the index's IS NOT NULL
// predicate. A nil result keeps the original lookup path.
func notNullIndexSchema(ds *logicalop.DataSource, path *util.AccessPath) *expression.Schema {
	predicate := path.NotNullPredicate
	if predicate == nil || ds.PartialIndexParentSchema == nil || ds.ColsRequiringFullLen == nil {
		return nil
	}
	if len(path.TableFilters) != 1 || !predicate.Equals(path.TableFilters[0]) {
		return nil
	}
	// Keep the existing unique point/batch-point access path for complete key lookups.
	if path.Index.Unique && path.OnlyPointRange(ds.SCtx().GetSessionVars().StmtCtx.TypeCtx()) {
		return nil
	}
	col := logicalop.NotNullIndexColumn(predicate)
	schema := ds.Schema()
	pos := schema.ColumnIndex(col)
	if pos < 0 || ds.PartialIndexParentSchema.Contains(col) || expression.NewSchema(ds.ColsRequiringFullLen...).Contains(col) {
		return nil
	}
	// The reader must still return at least one column.
	if schema.Len() == 1 {
		return nil
	}
	for _, cond := range ds.AllConds {
		if !predicate.Equals(cond) && !isIndexCoveringCondition(ds, cond, path.FullIdxCols, path.FullIdxColLens) {
			return nil
		}
	}
	columns := slices.Delete(slices.Clone(schema.Columns), pos, pos+1)
	for _, output := range columns {
		if output.VirtualExpr != nil {
			// Equal virtual expressions can have different column constraints. The
			// reader must return the indexed value of this exact generated column.
			i := slices.IndexFunc(path.FullIdxCols, func(key *expression.Column) bool {
				return key != nil && output.EqualColumn(key)
			})
			if i < 0 || (path.FullIdxColLens[i] != types.UnspecifiedLength && path.FullIdxColLens[i] != output.RetType.GetFlen()) {
				return nil
			}
		} else if !indexCoveringColumn(ds, output, path.FullIdxCols, path.FullIdxColLens, false) {
			return nil
		}
	}
	return expression.NewSchema(columns...)
}

func getIndexCandidate(ds *logicalop.DataSource, path *util.AccessPath, prop *property.PhysicalProperty, readerSchema *expression.Schema) *candidatePath {
	if readerSchema != nil {
		// IndexJoin and IndexMerge keep the shared path and its residual filter.
		covered := *path
		covered.IsSingleScan = true
		covered.TableFilters = nil
		path = &covered
	}
	candidate := &candidatePath{path: path, notNullIndexReaderSchema: readerSchema}
	candidate.matchPropResult, candidate.matchedSortCols = matchProperty(ds, path, prop)
	if ds.SCtx().GetSessionVars().IsPartialOrderedIndexForTopNEnabled() && prop.PartialOrderInfo != nil {
		candidate.partialOrderMatchResult = matchPartialOrderProperty(path, prop.PartialOrderInfo)
	}
	candidate.accessCondsColMap = util.ExtractCol2Len(ds.SCtx().GetExprCtx().GetEvalCtx(), path.AccessConds, path.IdxCols, path.IdxColLens)
	candidate.indexCondsColMap = util.ExtractCol2Len(ds.SCtx().GetExprCtx().GetEvalCtx(), append(path.AccessConds, path.IndexFilters...), path.FullIdxCols, path.FullIdxColLens)
	candidate.isFullRange = path.IsFullScanRange(ds.TableInfo)
	candidate.eqOrInCount = candidate.equalPredicateCount()
	return candidate
}

// buildPrunedRangeAccessPath creates a new AccessPath that uses only the first `cutoff` index columns
// for range construction. This reduces the number of ranges when IN-list columns are dropped.
func buildPrunedRangeAccessPath(ds *logicalop.DataSource, originalPath *util.AccessPath, cutoff int) (*util.AccessPath, error) {
	if cutoff >= len(originalPath.IdxCols) || cutoff < 1 {
		return nil, nil
	}
	sctx := ds.SCtx()
	res, err := ranger.DetachCondAndBuildRangeForIndex(
		sctx.GetRangerCtx(),
		ds.PushedDownConds,
		originalPath.IdxCols[:cutoff],
		originalPath.IdxColLens[:cutoff],
		sctx.GetSessionVars().RangeMaxSize,
	)
	if err != nil {
		return nil, err
	}
	if len(res.Ranges) == 0 {
		return nil, nil
	}

	prunedPath := &util.AccessPath{
		Index:           originalPath.Index,
		IdxCols:         originalPath.IdxCols,
		IdxColLens:      originalPath.IdxColLens,
		FullIdxCols:     originalPath.FullIdxCols,
		FullIdxColLens:  originalPath.FullIdxColLens,
		IsSingleScan:    originalPath.IsSingleScan,
		StoreType:       originalPath.StoreType,
		Ranges:          res.Ranges,
		AccessConds:     res.AccessConds,
		TableFilters:    res.RemainedConds,
		EqCondCount:     res.EqCondCount,
		EqOrInCondCount: res.EqOrInCount,
		IsDNFCond:       res.IsDNFCond,
		// Carry over hint and plan-cache state so the pruned alternative obeys the same
		// constraints as the path it was derived from.
		Forced:                originalPath.Forced,
		ForceKeepOrder:        originalPath.ForceKeepOrder,
		ForceNoKeepOrder:      originalPath.ForceNoKeepOrder,
		ForcePartialOrder:     originalPath.ForcePartialOrder,
		IsUkShardIndexPath:    originalPath.IsUkShardIndexPath,
		IndexLookUpPushDownBy: originalPath.IndexLookUpPushDownBy,
		// PartIdxCondNotAlwaysValid marks a partial-index path whose predicate may not hold for
		// every plan-cache parameter binding; the pruned path must keep it so the cached plan
		// is rejected as on the original path.
		PartIdxCondNotAlwaysValid: originalPath.PartIdxCondNotAlwaysValid,
		NotNullPredicate:          originalPath.NotNullPredicate,
	}
	prunedPath.ConstCols = make([]bool, len(originalPath.IdxCols))
	if res.ColumnValues != nil {
		for i := range min(len(prunedPath.ConstCols), len(res.ColumnValues)) {
			prunedPath.ConstCols[i] = res.ColumnValues[i] != nil
		}
	}

	// Split remaining conditions into index filters and table filters.
	indexFilters, tableFilters := splitIndexFilterConditions(ds, prunedPath.TableFilters, prunedPath.FullIdxCols, prunedPath.FullIdxColLens)
	prunedPath.IndexFilters = indexFilters
	prunedPath.TableFilters = tableFilters

	// Estimate row count the same way detachCondAndBuildRangeForPath does for the original path.
	countEst, err := cardinality.GetRowCountByIndexRanges(sctx, ds.TableStats.HistColl, prunedPath.Index.ID, prunedPath.Ranges, prunedPath.IdxCols)
	if err != nil {
		return nil, err
	}
	count := countEst.Est
	// The pruned ranges are a superset of the original ranges, so they cannot return fewer rows.
	// Bound the estimate by the original path's CountAfterAccess, which has already been through
	// adjustCountAfterAccess. Calling adjustCountAfterAccess here instead would charge the
	// SelectionFactor penalty a second time whenever the original multi-range estimate exceeds
	// the coarser prefix estimate, which is common because per-range estimates are summed.
	prunedPath.CountAfterAccess = max(count, originalPath.CountAfterAccess)
	if prunedPath.IndexFilters != nil {
		selectivity, _, sErr := cardinality.Selectivity(sctx, ds.TableStats.HistColl, prunedPath.IndexFilters, nil)
		if sErr != nil {
			selectivity = cost.SelectionFactor
		}
		prunedPath.CountAfterIndex = max(prunedPath.CountAfterAccess*selectivity, ds.StatsInfo().RowCount)
	} else {
		prunedPath.CountAfterIndex = prunedPath.CountAfterAccess
	}

	return prunedPath, nil
}

// prunedRangeMaxRowsPerSavedSeek bounds how many rows a pruned-range alternative may scan, at
// its estimated row count, for each seek it saves compared with the original path. The cost
// model charges a seek as roughly 30 rows (see rangeSeekCostVer2), so this allows about three
// times the break-even scan before the alternative is rejected regardless of its estimated cost.
const prunedRangeMaxRowsPerSavedSeek = 100

// appendPrunedRangeCandidates derives, for each index candidate that survived skyline pruning,
// alternatives that build ranges on a shorter prefix of its EqOrIn columns. The dropped IN-lists
// become filters, trading seeks for scanned rows. The derived candidates go through the same task
// conversion and cost comparison as every other candidate.
// Eligibility: need a strong equality prefix (EqCondCount > 1) or at least 2 IN-list columns.
func appendPrunedRangeCandidates(ds *logicalop.DataSource, prop *property.PhysicalProperty, candidates []*candidatePath) []*candidatePath {
	// Pruned candidates are index scans, which TiFlash and TableSample don't support.
	if ds.PreferStoreType&h.PreferTiFlash != 0 || ds.SampleInfo != nil {
		return candidates
	}
	for _, candidate := range candidates[:len(candidates):len(candidates)] {
		path := candidate.path
		if path.PartialIndexPaths != nil || path.IsTablePath() || path.IsDNFCond ||
			path.Index == nil || path.Index.MVIndex ||
			path.EqOrInCondCount <= path.EqCondCount || len(path.Ranges) <= 1 {
			continue
		}
		// Count actual IN-list columns using ConstCols: a column in the EqOrIn prefix that is not
		// constant (i.e. ConstCols[i] == false) is an IN-list column. This correctly handles cases
		// like a IN(1,2) AND b = 1 AND c IN(1,2) where EqCondCount = 0 but b is an equality.
		inListCount := 0
		for i := range path.EqOrInCondCount {
			if i < len(path.ConstCols) && !path.ConstCols[i] {
				inListCount++
			}
		}
		if (path.EqCondCount <= 1 && inListCount < 2) || !indexHasAnalyzedStats(ds, path) {
			continue
		}
		// Full-key ranges on a unique index read at most one row each and can become a
		// [Batch]PointGet; shortening them saves no meaningful work.
		if path.Index.Unique && rangesAreFullKeyPoints(ds, path) {
			continue
		}
		for cutoff := max(1, path.EqCondCount); cutoff < path.EqOrInCondCount; cutoff++ {
			// The pruned path is only an optional alternative: if building it fails, log it and
			// skip it, keeping the original path.
			prunedPath, err := buildPrunedRangeAccessPath(ds, path, cutoff)
			if err != nil {
				logSkippedPrunedRangePath(path, cutoff, err)
				continue
			}
			if prunedPath == nil || len(prunedPath.Ranges) >= len(path.Ranges) {
				continue
			}
			// Safeguard: the dropped columns may be selective, and the cost comparison trusts
			// the row estimate. Reject the alternative if it scans too many rows for the seeks
			// it saves. This branch has no upper-bound estimate, so use CountAfterAccess, which
			// is already at least the original path's estimate (see buildPrunedRangeAccessPath).
			savedSeeks := float64(len(path.Ranges) - len(prunedPath.Ranges))
			if prunedPath.CountAfterAccess > savedSeeks*prunedRangeMaxRowsPerSavedSeek {
				continue
			}
			if candidate.notNullIndexReaderSchema != nil {
				// The shorter range has a new set of residual filters.
				prunedPath.IsSingleScan = false
			}
			prunedCandidate := getIndexCandidate(ds, prunedPath, prop, notNullIndexSchema(ds, prunedPath))
			// Skyline pruning guarantees the original path matches a required partial order,
			// but derived candidates skip skyline pruning, and dropping range columns can break
			// that match.
			if prop.PartialOrderInfo != nil && !prunedCandidate.partialOrderMatchResult.Matched {
				continue
			}
			candidates = append(candidates, prunedCandidate)
		}
	}
	return candidates
}

// rangesAreFullKeyPoints reports whether every range of path is a non-null point on all columns
// of its index. A range that has all index columns but is not a point, such as one ending in a
// BETWEEN, cannot become a PointGet, so it does not qualify.
func rangesAreFullKeyPoints(ds *logicalop.DataSource, path *util.AccessPath) bool {
	tc := ds.SCtx().GetSessionVars().StmtCtx.TypeCtx()
	for _, ran := range path.Ranges {
		if len(ran.LowVal) != len(path.Index.Columns) || !ran.IsPointNonNullable(tc) {
			return false
		}
	}
	return true
}

// logSkippedPrunedRangePath records why a pruned-range alternative was dropped.
func logSkippedPrunedRangePath(path *util.AccessPath, cutoff int, err error) {
	logutil.BgLogger().Debug("skip pruned-range alternative", zap.String("index", path.Index.Name.O), zap.Int("cutoff", cutoff), zap.Error(err))
}

// indexHasAnalyzedStats reports whether the path's index has analyzed and fully loaded stats.
// The row estimates that decide between the original and the pruned ranges come from the index
// histogram, and are not reliable enough to trade seeks for scanned rows without it. An analyzed
// index whose histogram/TopN were evicted falls back to cruder estimates, so it is rejected too.
func indexHasAnalyzedStats(ds *logicalop.DataSource, path *util.AccessPath) bool {
	if ds.StatisticTable == nil || ds.StatisticTable.Pseudo {
		return false
	}
	idx := ds.StatisticTable.GetIdx(path.Index.ID)
	return idx != nil && idx.IsAnalyzed() && idx.IsFullLoad()
}

func getIndexCandidateForIndexJoin(sctx planctx.PlanContext, path *util.AccessPath, indexJoinCols int, countAfterAccess4IndexJoin float64, countAfterAccess4IndexJoinOK bool) *candidatePath {
	candidate := &candidatePath{
		path:                         path,
		indexJoinCols:                indexJoinCols,
		countAfterAccess4IndexJoin:   countAfterAccess4IndexJoin,
		countAfterAccess4IndexJoinOK: countAfterAccess4IndexJoinOK,
	}
	// cherry-pick from the master: false instead of property.PropNotMatched in PR#63958
	candidate.matchPropResult = property.PropNotMatched
	candidate.accessCondsColMap = util.ExtractCol2Len(sctx.GetExprCtx().GetEvalCtx(), path.AccessConds, path.IdxCols, path.IdxColLens)
	candidate.indexCondsColMap = util.ExtractCol2Len(sctx.GetExprCtx().GetEvalCtx(), append(path.AccessConds, path.IndexFilters...), path.FullIdxCols, path.FullIdxColLens)
	// AccessConds could miss some predicates since the DataSource can't see join predicates.
	// For example, `where t1.a=t2.a and t2.b=1`, `t1=a=t2.a` is not pushed down to t2's accessConds since it's a join
	// predicate. We need to set columns used as join keys to accessCondsColMap/indexCondsColMap manually.
	for i := range indexJoinCols {
		candidate.accessCondsColMap[path.IdxCols[i].UniqueID] = path.IdxColLens[i]
		candidate.indexCondsColMap[path.IdxCols[i].UniqueID] = path.IdxColLens[i]
	}
	candidate.isFullRange = ranger.HasFullRange(path.Ranges, false)
	candidate.eqOrInCount = candidate.equalPredicateCount()
	return candidate
}

func convergeIndexMergeCandidate(ds *logicalop.DataSource, path *util.AccessPath, prop *property.PhysicalProperty) *candidatePath {
	// since the all index path alternative paths is collected and undetermined, and we should determine a possible and concrete path for this prop.
	possiblePath, partialMatchResults, matchWithAdvisory, match := matchPropForIndexMergeAlternatives(ds, path, prop)
	if possiblePath == nil {
		return nil
	}
	candidate := &candidatePath{
		path:                       possiblePath,
		matchPropResult:            match,
		matchWithAdvisorySortItems: matchWithAdvisory,
		partialPathMatchResults:    partialMatchResults,
	}
	candidate.isFullRange = possiblePath.IsFullScanRange(ds.TableInfo)
	candidate.eqOrInCount = candidate.equalPredicateCount()
	return candidate
}

func getIndexMergeCandidate(ds *logicalop.DataSource, path *util.AccessPath, prop *property.PhysicalProperty) *candidatePath {
	tableFilters := removeCoveredIndexMergeTopLevelFilters(ds, path.TableFilters, path.PartialIndexPaths)
	if len(tableFilters) != len(path.TableFilters) {
		updatedPath := *path
		updatedPath.TableFilters = tableFilters
		path = &updatedPath
	}
	candidate := &candidatePath{path: path}

	allSameOrder, _ := prop.AllSameOrder()
	// When SortItems is empty and AdvisorySortItems is set, check which partial
	// paths satisfy the advisory items for Limit pushdown.
	if prop.IsSortItemEmpty() && len(prop.AdvisorySortItems) > 0 && !path.IndexMergeIsIntersection && allSameOrder {
		advisoryProp := prop.CloneEssentialFields()
		advisoryProp.SortItems = advisoryProp.AdvisorySortItems
		candidate.matchWithAdvisorySortItems = true
		candidate.partialPathMatchResults, _ = isMatchPropForIndexMerge(ds, path, advisoryProp)
		// When using advisory items, there are no real sort items, so the
		// overall match against the original property is PropNotMatched.
		candidate.matchPropResult = property.PropNotMatched
	} else {
		candidate.partialPathMatchResults, candidate.matchPropResult = isMatchPropForIndexMerge(ds, path, prop)
	}
	candidate.isFullRange = path.IsFullScanRange(ds.TableInfo)
	candidate.eqOrInCount = candidate.equalPredicateCount()
	return candidate
}

// skylinePruning prunes access paths according to different factors. An access path can be pruned only if
// there exists a path that is not worse than it at all factors and there is at least one better factor.
func skylinePruning(ds *logicalop.DataSource, prop *property.PhysicalProperty) []*candidatePath {
	candidates := make([]*candidatePath, 0, 4)
	idxMissingStats := false
	// tidb_opt_prefer_range_scan is the master switch to control index preferencing
	preferRange := ds.SCtx().GetSessionVars().GetAllowPreferRangeScan()
	for _, path := range ds.PossibleAccessPaths {
		// We should check whether the possible access path is valid first.
		if path.StoreType != kv.TiFlash && prop.IsFlashProp() {
			continue
		}
		if len(path.PartialAlternativeIndexPaths) > 0 {
			// OR normal index merge path, try to determine every index partial path for this property.
			candidate := convergeIndexMergeCandidate(ds, path, prop)
			if candidate != nil {
				candidates = append(candidates, candidate)
			}
			continue
		}
		if path.PartialIndexPaths != nil {
			candidates = append(candidates, getIndexMergeCandidate(ds, path, prop))
			continue
		}
		// if we already know the range of the scan is empty, just return a TableDual
		if len(path.Ranges) == 0 {
			return []*candidatePath{{path: path}}
		}
		var currentCandidate *candidatePath
		if path.IsTablePath() {
			if prop.PartialOrderInfo != nil {
				continue
			}
			currentCandidate = getTableCandidate(ds, path, prop)
		} else {
			var matchPartialOrderIndex bool
			if ds.SCtx().GetSessionVars().IsPartialOrderedIndexForTopNEnabled() &&
				prop.PartialOrderInfo != nil {
				if !matchPartialOrderProperty(path, prop.PartialOrderInfo).Matched {
					continue
				}
				matchPartialOrderIndex = true
				if path.Forced && !path.ForceNoKeepOrder {
					path.ForcePartialOrder = true
				}
			}
			readerSchema := notNullIndexSchema(ds, path)
			keepIndex := len(path.AccessConds) > 0 || !prop.IsSortItemEmpty() || path.Forced || path.IsSingleScan || readerSchema != nil || matchPartialOrderIndex
			if !keepIndex {
				continue
			}
			// We will use index to generate physical plan if any of the following conditions is satisfied:
			// 1. This path's access cond is not nil.
			// 2. We have a non-empty prop to match.
			// 3. This index is forced to choose.
			// 4. The needed columns are all covered by index columns(and handleCol).
			// 5. It matches PartialOrderInfo physical property for partial order optimization.
			currentCandidate = getIndexCandidate(ds, path, prop, readerSchema)
		}
		pruned := false
		for i := len(candidates) - 1; i >= 0; i-- {
			if candidates[i].path.StoreType == kv.TiFlash {
				continue
			}
			result, missingStats := compareCandidates(ds.SCtx(), ds.StatisticTable, prop, candidates[i], currentCandidate)
			winner := currentCandidate
			if result == 1 {
				winner = candidates[i]
			}
			// idxMissingStats removes full scan paths below, so a broad index lookup must not set it,
			// even if it won against another index.
			if missingStats && !isBroadIndexLookup(winner, ds.TableStats.RowCount, ds.SCtx().GetSessionVars().RangeMaxCount) {
				idxMissingStats = true // Ensure that we track idxMissingStats across all iterations
			}
			if result == 1 {
				pruned = true
				// We can break here because the current candidate lost to another plan.
				// This means that we won't add it to the candidates below.
				break
			} else if result == -1 {
				// The current candidate is better - so remove the old one from "candidates"
				candidates = slices.Delete(candidates, i, i+1)
			}
		}
		if !pruned {
			candidates = append(candidates, currentCandidate)
		}
	}

	// If we've forced an index merge - we want to keep these plans
	preferMerge := rule.ShouldPreferIndexMerge(ds)
	if preferRange {
		// Override preferRange with the following limitations to scope
		preferRange = preferMerge || idxMissingStats || ds.TableStats.HistColl.Pseudo || ds.TableStats.RowCount < 1
	}
	if preferRange && len(candidates) > 1 {
		// If a candidate path is TiFlash-path or forced-path or MV index, we just keep them. For other candidate paths, if there exists
		// any range scan path, we remove full scan paths and keep range scan paths.
		preferredPaths := make([]*candidatePath, 0, len(candidates))
		var hasRangeScanPath bool
		for _, c := range candidates {
			if c.path.Forced || c.path.StoreType == kv.TiFlash || (c.path.Index != nil && (c.path.Index.Global || c.path.Index.MVIndex)) {
				preferredPaths = append(preferredPaths, c)
				continue
			}
			// Preference plans with equals/IN predicates or where there is more filtering in the index than against the table
			indexFilters := c.eqOrInCount > 0 || len(c.path.TableFilters) < len(c.path.IndexFilters)
			if preferMerge || ((c.path.IsSingleScan || indexFilters) && (prop.IsSortItemEmpty() || c.matchPropResult.Matched())) {
				if !c.isFullRange {
					preferredPaths = append(preferredPaths, c)
					hasRangeScanPath = true
				}
			}
		}
		if hasRangeScanPath {
			return preferredPaths
		}
	}

	return candidates
}

// hasOnlyEqualPredicatesInDNF checks if all access conditions in DNF form contain at least one equal predicate
func (c *candidatePath) hasOnlyEqualPredicatesInDNF() bool {
	// Helper function to check if a condition is an equal/IN predicate or a LogicOr of equal/IN predicates
	var isEqualPredicateOrOr func(expr expression.Expression) bool
	isEqualPredicateOrOr = func(expr expression.Expression) bool {
		sf, ok := expr.(*expression.ScalarFunction)
		if !ok {
			return false
		}

		// Reject NOT operators - they can make predicates non-equal
		if sf.FuncName.L == ast.UnaryNot {
			return false
		}

		if sf.FuncName.L == ast.LogicOr || sf.FuncName.L == ast.LogicAnd {
			for _, arg := range sf.GetArgs() {
				if !isEqualPredicateOrOr(arg) {
					return false
				}
			}
			return true
		}

		// Check if it's an equal predicate (eq) or IN predicate (in)
		// Also reject any other comparison operators that are not equal/IN
		if sf.FuncName.L == ast.EQ || sf.FuncName.L == ast.In {
			return true
		}

		// Reject all other comparison operators (LT, GT, LE, GE, NE, etc.)
		// and any other functions that are not equal/IN predicates
		return false
	}

	// Check all access conditions
	for _, cond := range c.path.AccessConds {
		if !isEqualPredicateOrOr(cond) {
			return false
		}
	}
	return true
}

func (c *candidatePath) equalPredicateCount() int {
	if c.indexJoinCols > 0 { // this candidate path is for Index Join
		// Specially handle indexes under Index Join, since these indexes can't see the join key themselves, we can't
		// use path.EqOrInCondCount here.
		// For example, for "where t1.a=t2.a and t2.b=1" and index "idx(t2, a, b)", since the DataSource of t2 can't
		// see the join key "t1.a=t2.a", it only considers "t2.b=1" as access condition, so its EqOrInCondCount is 0,
		// but actually it should be 2.
		return c.indexJoinCols
	}
	// Exit if this isn't a DNF condition or has no access conditions
	if !c.path.IsDNFCond || len(c.path.AccessConds) == 0 {
		return c.path.EqOrInCondCount
	}
	if c.hasOnlyEqualPredicatesInDNF() {
		return c.path.MinAccessCondsForDNFCond
	}
	return max(0, c.path.MinAccessCondsForDNFCond-1)
}

func getPruningInfo(ds *logicalop.DataSource, candidates []*candidatePath, prop *property.PhysicalProperty) string {
	if len(candidates) == len(ds.PossibleAccessPaths) {
		return ""
	}
	if len(candidates) == 1 && len(candidates[0].path.Ranges) == 0 {
		// For TableDual, we don't need to output pruning info.
		return ""
	}
	names := make([]string, 0, len(candidates))
	var tableName string
	if ds.TableAsName.O == "" {
		tableName = ds.TableInfo.Name.O
	} else {
		tableName = ds.TableAsName.O
	}
	getSimplePathName := func(path *util.AccessPath) string {
		if path.IsTablePath() {
			if path.StoreType == kv.TiFlash {
				return tableName + "(tiflash)"
			}
			return tableName
		}
		return path.Index.Name.O
	}
	for _, cand := range candidates {
		if cand.path.PartialIndexPaths != nil {
			partialNames := make([]string, 0, len(cand.path.PartialIndexPaths))
			for _, partialPath := range cand.path.PartialIndexPaths {
				partialNames = append(partialNames, getSimplePathName(partialPath))
			}
			names = append(names, fmt.Sprintf("IndexMerge{%s}", strings.Join(partialNames, ",")))
		} else {
			names = append(names, getSimplePathName(cand.path))
		}
	}
	items := make([]string, 0, len(prop.SortItems))
	for _, item := range prop.SortItems {
		items = append(items, item.String())
	}
	return fmt.Sprintf("[%s] remain after pruning paths for %s given Prop{SortItems: [%s], TaskTp: %s}",
		strings.Join(names, ","), tableName, strings.Join(items, " "), prop.TaskTp)
}

func isPointGetConvertableSchema(ds *logicalop.DataSource) bool {
	for _, col := range ds.Columns {
		if col.Name.L == model.ExtraHandleName.L {
			continue
		}

		// Only handle tables that all columns are public.
		if col.State != model.StatePublic {
			return false
		}
	}
	return true
}

// exploreEnforcedPlan determines whether to explore enforced plans for this DataSource if it has already found an unenforced plan.
// See #46177 for more information.
func exploreEnforcedPlan(ds *logicalop.DataSource) bool {
	// default value is true which is different than original implementation.
	return fixcontrol.GetBoolWithDefault(ds.SCtx().GetSessionVars().GetOptimizerFixControlMap(), fixcontrol.Fix46177, true)
}

func findBestTask4LogicalDataSource(lp base.LogicalPlan, prop *property.PhysicalProperty, planCounter *base.PlanCounterTp, opt *optimizetrace.PhysicalOptimizeOp) (t base.Task, cntPlan int64, err error) {
	ds := lp.(*logicalop.DataSource)
	// If ds is an inner plan in an IndexJoin, the IndexJoin will generate an inner plan by itself,
	// and set inner child prop nil, so here we do nothing.
	if prop == nil {
		planCounter.Dec(1)
		return nil, 1, nil
	}
	sessionVars := ds.SCtx().GetSessionVars()
	_, isolationReadEnginesHasTiKV := sessionVars.GetIsolationReadEngines()[kv.TiKV]
	if ds.IsForUpdateRead && sessionVars.TxnCtx.IsExplicit && isolationReadEnginesHasTiKV {
		hasPointGetPath := false
		for _, path := range ds.PossibleAccessPaths {
			if isPointGetPath(ds, path) {
				hasPointGetPath = true
				break
			}
		}
		tblName := ds.TableInfo.Name
		ds.PossibleAccessPaths, err = filterPathByIsolationRead(ds.SCtx(), ds.PossibleAccessPaths, tblName, ds.DBName)
		if err != nil {
			return nil, 1, err
		}
		if hasPointGetPath {
			newPaths := make([]*util.AccessPath, 0)
			for _, path := range ds.PossibleAccessPaths {
				// if the path is the point get range path with for update lock, we should forbid tiflash as it's store path (#39543)
				if path.StoreType != kv.TiFlash {
					newPaths = append(newPaths, path)
				}
			}
			ds.PossibleAccessPaths = newPaths
		}
	}
	t = ds.GetTask(prop)
	if t != nil {
		cntPlan = 1
		planCounter.Dec(1)
		return
	}
	var cnt int64
	var unenforcedTask base.Task
	// If prop.CanAddEnforcer is true, the prop.SortItems need to be set nil for ds.findBestTask.
	// Before function return, reset it for enforcing task prop and storing map<prop,task>.
	oldProp := prop.CloneEssentialFields()
	if prop.CanAddEnforcer {
		// First, get the bestTask without enforced prop
		prop.CanAddEnforcer = false
		unenforcedTask, cnt, err = ds.FindBestTask(prop, planCounter, opt)
		if err != nil {
			return nil, 0, err
		}
		if !unenforcedTask.Invalid() && !exploreEnforcedPlan(ds) {
			ds.StoreTask(prop, unenforcedTask)
			return unenforcedTask, cnt, nil
		}

		// Then, explore the bestTask with enforced prop
		prop.CanAddEnforcer = true
		cntPlan += cnt
		prop.SortItems = []property.SortItem{}
		prop.MPPPartitionTp = property.AnyType
	} else if prop.MPPPartitionTp != property.AnyType {
		return base.InvalidTask, 0, nil
	}
	defer func() {
		if err != nil {
			return
		}
		if prop.CanAddEnforcer {
			*prop = *oldProp
			t = enforceProperty(prop, t, ds.Plan.SCtx())
			prop.CanAddEnforcer = true
		}

		if unenforcedTask != nil && !unenforcedTask.Invalid() {
			curIsBest, cerr := compareTaskCost(unenforcedTask, t, opt)
			if cerr != nil {
				err = cerr
				return
			}
			if curIsBest {
				t = unenforcedTask
			}
		}

		ds.StoreTask(prop, t)
		err = validateTableSamplePlan(ds, t, err)
	}()

	t, err = tryToGetDualTask(ds)
	if err != nil || t != nil {
		planCounter.Dec(1)
		if t != nil {
			appendCandidate(ds, t, prop, opt)
		}
		return t, 1, err
	}

	t = base.InvalidTask
	candidates := skylinePruning(ds, prop)
	pruningInfo := getPruningInfo(ds, candidates, prop)
	candidates = appendPrunedRangeCandidates(ds, prop, candidates)
	defer func() {
		if err == nil && t != nil && !t.Invalid() && pruningInfo != "" {
			warnErr := errors.NewNoStackError(pruningInfo)
			if ds.SCtx().GetSessionVars().StmtCtx.InVerboseExplain {
				ds.SCtx().GetSessionVars().StmtCtx.AppendNote(warnErr)
			} else {
				ds.SCtx().GetSessionVars().StmtCtx.AppendExtraNote(warnErr)
			}
		}
	}()

	cntPlan = 0
	for _, candidate := range candidates {
		path := candidate.path
		if path.PartialIndexPaths != nil {
			// prefer tiflash, while current table path is tikv, skip it.
			if ds.PreferStoreType&h.PreferTiFlash != 0 && path.StoreType == kv.TiKV {
				continue
			}
			// prefer tikv, while current table path is tiflash, skip it.
			if ds.PreferStoreType&h.PreferTiKV != 0 && path.StoreType == kv.TiFlash {
				continue
			}
			idxMergeTask, err := convertToIndexMergeScan(ds, prop, candidate, opt)
			if err != nil {
				return nil, 0, err
			}
			if !idxMergeTask.Invalid() {
				cntPlan++
				planCounter.Dec(1)
			}
			appendCandidate(ds, idxMergeTask, prop, opt)

			curIsBetter, err := compareTaskCost(idxMergeTask, t, opt)
			if err != nil {
				return nil, 0, err
			}
			if curIsBetter || planCounter.Empty() {
				t = idxMergeTask
			}
			if planCounter.Empty() {
				return t, cntPlan, nil
			}
			continue
		}
		// if we already know the range of the scan is empty, just return a TableDual
		if len(path.Ranges) == 0 {
			// We should uncache the tableDual plan.
			if expression.MaybeOverOptimized4PlanCache(ds.SCtx().GetExprCtx(), path.AccessConds) {
				ds.SCtx().GetSessionVars().StmtCtx.SetSkipPlanCache("get a TableDual plan")
			}
			dual := PhysicalTableDual{}.Init(ds.SCtx(), ds.StatsInfo(), ds.QueryBlockOffset())
			dual.SetSchema(ds.Schema())
			cntPlan++
			planCounter.Dec(1)
			t := &RootTask{}
			t.SetPlan(dual)
			appendCandidate(ds, t, prop, opt)
			return t, cntPlan, nil
		}

		canConvertPointGet := len(path.Ranges) > 0 && path.StoreType == kv.TiKV && isPointGetConvertableSchema(ds)
		if fixcontrol.GetBoolWithDefault(ds.SCtx().GetSessionVars().OptimizerFixControl, fixcontrol.Fix52592, false) {
			canConvertPointGet = false
		}

		if canConvertPointGet && path.Index != nil && path.Index.MVIndex {
			canConvertPointGet = false // cannot use PointGet upon MVIndex
		}

		if canConvertPointGet && !path.IsIntHandlePath {
			// We simply do not build [batch] point get for prefix indexes. This can be optimized.
			canConvertPointGet = path.Index.Unique && !path.Index.HasPrefixIndex()
			// If any range cannot cover all columns of the index, we cannot build [batch] point get.
			idxColsLen := len(path.Index.Columns)
			for _, ran := range path.Ranges {
				if len(ran.LowVal) != idxColsLen {
					canConvertPointGet = false
					break
				}
			}
		}
		if canConvertPointGet && ds.Table.Meta().GetPartitionInfo() != nil {
			// partition table with dynamic prune not support batchPointGet
			// Due to sorting?
			// Please make sure handle `where _tidb_rowid in (xx, xx)` correctly when delete this if statements.
			if canConvertPointGet && len(path.Ranges) > 1 && ds.SCtx().GetSessionVars().StmtCtx.UseDynamicPartitionPrune() {
				canConvertPointGet = false
			}
			if canConvertPointGet && len(path.Ranges) > 1 {
				// if LIST COLUMNS/RANGE COLUMNS partitioned, and any of the partitioning columns are string based
				// and having non-binary collations, then we currently cannot support BatchPointGet,
				// since the candidate.path.Ranges already have been converted to SortKey, meaning we cannot use it
				// for PartitionLookup/PartitionPruning currently.

				// TODO: This is now implemented, but to decrease
				// the impact of supporting plan cache for partitioning,
				// this is not yet enabled.
				// TODO: just remove this if block and update/add tests...
				// We can only build batch point get for hash partitions on a simple column now. This is
				// decided by the current implementation of `BatchPointGetExec::initialize()`, specifically,
				// the `getPhysID()` function. Once we optimize that part, we can come back and enable
				// BatchPointGet plan for more cases.
				hashPartColName := getHashOrKeyPartitionColumnName(ds.SCtx(), ds.Table.Meta())
				if hashPartColName == nil {
					canConvertPointGet = false
				}
			}
			// Partition table can't use `_tidb_rowid` to generate PointGet Plan unless one partition is explicitly specified.
			if canConvertPointGet && path.IsIntHandlePath && !ds.Table.Meta().PKIsHandle && len(ds.PartitionNames) != 1 {
				canConvertPointGet = false
			}
		}
		if canConvertPointGet {
			allRangeIsPoint := true
			tc := ds.SCtx().GetSessionVars().StmtCtx.TypeCtx()
			for _, ran := range path.Ranges {
				if !ran.IsPointNonNullable(tc) {
					// unique indexes can have duplicated NULL rows so we cannot use PointGet if there is NULL
					allRangeIsPoint = false
					break
				}
			}
			if allRangeIsPoint {
				var pointGetTask base.Task
				if len(path.Ranges) == 1 {
					pointGetTask = convertToPointGet(ds, prop, candidate)
				} else {
					pointGetTask = convertToBatchPointGet(ds, prop, candidate)
				}

				// Batch/PointGet plans may be over-optimized, like `a>=1(?) and a<=1(?)` --> `a=1` --> PointGet(a=1).
				// For safety, prevent these plans from the plan cache here.
				if !pointGetTask.Invalid() && expression.MaybeOverOptimized4PlanCache(ds.SCtx().GetExprCtx(), candidate.path.AccessConds) && !isSafePointGetPath4PlanCache(ds.SCtx(), candidate.path) {
					ds.SCtx().GetSessionVars().StmtCtx.SetSkipPlanCache("Batch/PointGet plans may be over-optimized")
				}

				appendCandidate(ds, pointGetTask, prop, opt)
				if !pointGetTask.Invalid() {
					cntPlan++
					planCounter.Dec(1)
				}
				curIsBetter, cerr := compareTaskCost(pointGetTask, t, opt)
				if cerr != nil {
					return nil, 0, cerr
				}
				if curIsBetter || planCounter.Empty() {
					t = pointGetTask
					if planCounter.Empty() {
						return
					}
					continue
				}
			}
		}
		if path.IsTablePath() {
			// prefer tiflash, while current table path is tikv, skip it.
			if ds.PreferStoreType&h.PreferTiFlash != 0 && path.StoreType == kv.TiKV {
				continue
			}
			// prefer tikv, while current table path is tiflash, skip it.
			if ds.PreferStoreType&h.PreferTiKV != 0 && path.StoreType == kv.TiFlash {
				continue
			}
			var tblTask base.Task
			if ds.SampleInfo != nil {
				tblTask, err = convertToSampleTable(ds, prop, candidate, opt)
			} else {
				tblTask, err = convertToTableScan(ds, prop, candidate, opt)
			}
			if err != nil {
				return nil, 0, err
			}
			if !tblTask.Invalid() {
				cntPlan++
				planCounter.Dec(1)
			}
			appendCandidate(ds, tblTask, prop, opt)
			curIsBetter, err := compareTaskCost(tblTask, t, opt)
			if err != nil {
				return nil, 0, err
			}
			if curIsBetter || planCounter.Empty() {
				t = tblTask
			}
			if planCounter.Empty() {
				return t, cntPlan, nil
			}
			continue
		}
		// TiFlash storage do not support index scan.
		if ds.PreferStoreType&h.PreferTiFlash != 0 {
			continue
		}
		// TableSample do not support index scan.
		if ds.SampleInfo != nil {
			continue
		}
		idxTask, err := convertToIndexScan(ds, prop, candidate, opt)
		if err != nil {
			return nil, 0, err
		}
		if !idxTask.Invalid() {
			cntPlan++
			planCounter.Dec(1)
		}
		appendCandidate(ds, idxTask, prop, opt)
		curIsBetter, err := compareTaskCost(idxTask, t, opt)
		if err != nil {
			return nil, 0, err
		}
		if curIsBetter || planCounter.Empty() {
			t = idxTask
		}
		if planCounter.Empty() {
			return t, cntPlan, nil
		}
	}

	return
}

// convertToIndexMergeScan builds the index merge scan for intersection or union cases.
func convertToIndexMergeScan(ds *logicalop.DataSource, prop *property.PhysicalProperty, candidate *candidatePath, _ *optimizetrace.PhysicalOptimizeOp) (task base.Task, err error) {
	if prop.IsFlashProp() || prop.TaskTp == property.CopSingleReadTaskType {
		return base.InvalidTask, nil
	}
	// lift the limitation of that double read can not build index merge **COP** task with intersection.
	// that means we can output a cop task here without encapsulating it as root task, for the convenience of attaching limit to its table side.

	intest.Assert(candidate.matchPropResult != property.PropMatchedNeedMergeSort,
		"index merge path should not match property using merge sort")

	if !prop.IsSortItemEmpty() && !candidate.matchPropResult.Matched() {
		return base.InvalidTask, nil
	}
	// while for now, we still can not push the sort prop to the intersection index plan side, temporarily banned here.
	if !prop.IsSortItemEmpty() && candidate.path.IndexMergeIsIntersection {
		return base.InvalidTask, nil
	}
	failpoint.Inject("forceIndexMergeKeepOrder", func(_ failpoint.Value) {
		if len(candidate.path.PartialIndexPaths) > 0 && !candidate.path.IndexMergeIsIntersection {
			if prop.IsSortItemEmpty() {
				failpoint.Return(base.InvalidTask, nil)
			}
		}
	})
	path := candidate.path
	scans := make([]base.PhysicalPlan, 0, len(path.PartialIndexPaths))
	cop := &CopTask{
		indexPlanFinished: false,
		tblColHists:       ds.TblColHists,
	}
	cop.physPlanPartInfo = &PhysPlanPartInfo{
		PruningConds:   pushDownNot(ds.SCtx().GetExprCtx(), ds.AllConds),
		PartitionNames: ds.PartitionNames,
		Columns:        ds.TblCols,
		ColumnNames:    ds.OutputNames(),
	}

	advisoryProp := prop
	if candidate.matchWithAdvisorySortItems {
		advisoryProp = prop.CloneEssentialFields()
		advisoryProp.SortItems = advisoryProp.AdvisorySortItems
	}
	globalRemainingFilters := make([]expression.Expression, 0, 3)
	for i, partPath := range path.PartialIndexPaths {
		var scan base.PhysicalPlan
		partMatchPropResult := property.PropNotMatched
		if len(candidate.partialPathMatchResults) == len(path.PartialIndexPaths) {
			partMatchPropResult = candidate.partialPathMatchResults[i].result
		}
		effectiveProp := prop
		// If matchWithAdvisorySortItems is true and this partial path can match the property,
		// it means it actually matches the advisory property.
		if candidate.matchWithAdvisorySortItems && partMatchPropResult.Matched() {
			effectiveProp = advisoryProp
		}
		// Each partial index has its own generated-column IDs. Use the columns
		// that satisfied its effective ordering, including advisory ordering.
		var byItems []*util.ByItems
		if partMatchPropResult.Matched() {
			byItems = make([]*util.ByItems, 0, len(effectiveProp.SortItems))
			for j, si := range effectiveProp.SortItems {
				col := si.Col
				if !partPath.IsTablePath() {
					cols := candidate.partialPathMatchResults[i].matchedSortCols
					intest.Assert(len(cols) == len(effectiveProp.SortItems))
					col = cols[j]
				}
				byItems = append(byItems, &util.ByItems{Expr: col, Desc: si.Desc})
			}
		}
		if partPath.IsTablePath() {
			scan = convertToPartialTableScan(ds, effectiveProp, partPath, partMatchPropResult, byItems)
		} else {
			var remainingFilters []expression.Expression
			scan, remainingFilters, err = convertToPartialIndexScan(ds, cop.physPlanPartInfo, effectiveProp, partPath, partMatchPropResult, byItems)
			if err != nil {
				return base.InvalidTask, err
			}
			if prop.TaskTp != property.RootTaskType && len(remainingFilters) > 0 {
				return base.InvalidTask, nil
			}
			globalRemainingFilters = append(globalRemainingFilters, remainingFilters...)
		}
		scans = append(scans, scan)
	}
	totalRowCount := path.CountAfterAccess
	// Add an arbitrary tolerance factor to account for comparison with floating point
	if (prop.ExpectedCnt + cost.ToleranceFactor) < ds.StatsInfo().RowCount {
		totalRowCount *= prop.ExpectedCnt / ds.StatsInfo().RowCount
	}
	ts, remainingFilters2, moreColumn, err := buildIndexMergeTableScan(ds, path.TableFilters, totalRowCount, candidate.matchPropResult == property.PropMatched)
	if err != nil {
		return base.InvalidTask, err
	}
	if prop.TaskTp != property.RootTaskType && len(remainingFilters2) > 0 {
		return base.InvalidTask, nil
	}
	globalRemainingFilters = append(globalRemainingFilters, remainingFilters2...)
	cop.keepOrder = candidate.matchPropResult == property.PropMatched
	cop.tablePlan = ts
	cop.idxMergePartPlans = scans
	cop.idxMergeIsIntersection = path.IndexMergeIsIntersection
	cop.idxMergeAccessMVIndex = path.IndexMergeAccessMVIndex
	cop.idxMergePartPlansMatchResults = make([]property.PhysicalPropMatchResult, len(candidate.partialPathMatchResults))
	for i, match := range candidate.partialPathMatchResults {
		cop.idxMergePartPlansMatchResults[i] = match.result
	}
	cop.idxMergeMatchWithAdvisorySortItems = candidate.matchWithAdvisorySortItems
	if moreColumn {
		cop.needExtraProj = true
		cop.originSchema = ds.Schema()
	}
	if len(globalRemainingFilters) != 0 {
		cop.rootTaskConds = globalRemainingFilters
	}
	// after we lift the limitation of intersection and cop-type task in the code in this
	// function above, we could set its index plan finished as true once we found its table
	// plan is pure table scan below.
	// And this will cause cost underestimation when we estimate the cost of the entire cop
	// task plan in function `getTaskPlanCost`.
	if prop.TaskTp == property.RootTaskType {
		cop.indexPlanFinished = true
		task = cop.ConvertToRootTask(ds.SCtx())
	} else {
		_, pureTableScan := ts.(*PhysicalTableScan)
		if !pureTableScan {
			cop.indexPlanFinished = true
		}
		task = cop
	}
	return task, nil
}

func convertToPartialIndexScan(ds *logicalop.DataSource, physPlanPartInfo *PhysPlanPartInfo, prop *property.PhysicalProperty, path *util.AccessPath, matchProp property.PhysicalPropMatchResult, byItems []*util.ByItems) (base.PhysicalPlan, []expression.Expression, error) {
	is := getOriginalPhysicalIndexScan(ds, prop, path, matchProp.Matched(), false)
	// TODO: Consider using isIndexCoveringColumns() to avoid another TableRead
	indexConds := path.IndexFilters
	if matchProp.Matched() {
		if is.Table.GetPartitionInfo() != nil && !is.Index.Global && is.SCtx().GetSessionVars().StmtCtx.UseDynamicPartitionPrune() {
			is.Columns, is.schema, _ = AddExtraPhysTblIDColumn(is.SCtx(), is.Columns, is.schema)
		}
		// Add sort items for index scan for merge-sort operation between partitions or range groups.
		is.ByItems = byItems
		// Copy GroupedRanges for merge sort within this partial path (for IN conditions).
		if len(path.GroupedRanges) > 0 {
			is.GroupedRanges = path.GroupedRanges
			is.GroupByColIdxs = path.GroupByColIdxs
		}
	}

	// Add a `Selection` for `IndexScan` with global index.
	// It should pushdown to TiKV, DataSource schema doesn't contain partition id column.
	indexConds, err := is.addSelectionConditionForGlobalIndex(ds, physPlanPartInfo, indexConds)
	if err != nil {
		return nil, nil, err
	}

	if len(indexConds) > 0 {
		pushedFilters, remainingFilter := extractFiltersForIndexMerge(util.GetPushDownCtx(ds.SCtx()), indexConds)
		var selectivity float64
		if path.CountAfterAccess > 0 {
			selectivity = path.CountAfterIndex / path.CountAfterAccess
		}
		rowCount := is.StatsInfo().RowCount * selectivity
		stats := &property.StatsInfo{RowCount: rowCount}
		stats.StatsVersion = ds.StatisticTable.Version
		if ds.StatisticTable.Pseudo {
			stats.StatsVersion = statistics.PseudoVersion
		}
		indexPlan := PhysicalSelection{Conditions: pushedFilters}.Init(is.SCtx(), stats, ds.QueryBlockOffset())
		indexPlan.SetChildren(is)
		return indexPlan, remainingFilter, nil
	}
	return is, nil, nil
}

func checkColinSchema(cols []*expression.Column, schema *expression.Schema) bool {
	for _, col := range cols {
		if schema.ColumnIndex(col) == -1 {
			return false
		}
	}
	return true
}

func convertToPartialTableScan(ds *logicalop.DataSource, prop *property.PhysicalProperty, path *util.AccessPath, matchProp property.PhysicalPropMatchResult, byItems []*util.ByItems) (tablePlan base.PhysicalPlan) {
	ts, rowCount := getOriginalPhysicalTableScan(ds, prop, path, matchProp.Matched())
	overwritePartialTableScanSchema(ds, ts)
	// remove ineffetive filter condition after overwriting physicalscan schema
	newFilterConds := make([]expression.Expression, 0, len(path.TableFilters))
	for _, cond := range ts.filterCondition {
		cols := expression.ExtractColumns(cond)
		if checkColinSchema(cols, ts.schema) {
			newFilterConds = append(newFilterConds, cond)
		}
	}
	ts.filterCondition = newFilterConds
	if matchProp.Matched() {
		if ts.Table.GetPartitionInfo() != nil && ts.SCtx().GetSessionVars().StmtCtx.UseDynamicPartitionPrune() {
			ts.Columns, ts.schema, _ = AddExtraPhysTblIDColumn(ts.SCtx(), ts.Columns, ts.schema)
		}
		ts.ByItems = byItems
		if len(path.GroupedRanges) > 0 {
			ts.GroupedRanges = path.GroupedRanges
			ts.GroupByColIdxs = path.GroupByColIdxs
		}
	}
	if len(ts.filterCondition) > 0 {
		selectivity, _, err := cardinality.Selectivity(ds.SCtx(), ds.TableStats.HistColl, ts.filterCondition, nil)
		if err != nil {
			logutil.BgLogger().Debug("calculate selectivity failed, use selection factor", zap.Error(err))
			selectivity = cost.SelectionFactor
		}
		tablePlan = PhysicalSelection{Conditions: ts.filterCondition}.Init(ts.SCtx(), ts.StatsInfo().ScaleByExpectCnt(selectivity*rowCount), ds.QueryBlockOffset())
		tablePlan.SetChildren(ts)
		return tablePlan
	}
	tablePlan = ts
	return tablePlan
}

// overwritePartialTableScanSchema change the schema of partial table scan to handle columns.
func overwritePartialTableScanSchema(ds *logicalop.DataSource, ts *PhysicalTableScan) {
	handleCols := ds.HandleCols
	if handleCols == nil {
		handleCols = util.NewIntHandleCols(ds.NewExtraHandleSchemaCol())
	}
	hdColNum := handleCols.NumCols()
	exprCols := make([]*expression.Column, 0, hdColNum)
	infoCols := make([]*model.ColumnInfo, 0, hdColNum)
	for i := 0; i < hdColNum; i++ {
		col := handleCols.GetCol(i)
		exprCols = append(exprCols, col)
		if c := model.FindColumnInfoByID(ds.TableInfo.Columns, col.ID); c != nil {
			infoCols = append(infoCols, c)
		} else {
			infoCols = append(infoCols, col.ToInfo())
		}
	}
	ts.schema = expression.NewSchema(exprCols...)
	ts.Columns = infoCols
}

// setIndexMergeTableScanHandleCols set the handle columns of the table scan.
func setIndexMergeTableScanHandleCols(ds *logicalop.DataSource, ts *PhysicalTableScan) (err error) {
	handleCols := ds.HandleCols
	if handleCols == nil {
		handleCols = util.NewIntHandleCols(ds.NewExtraHandleSchemaCol())
	}
	hdColNum := handleCols.NumCols()
	exprCols := make([]*expression.Column, 0, hdColNum)
	for i := 0; i < hdColNum; i++ {
		col := handleCols.GetCol(i)
		exprCols = append(exprCols, col)
	}
	ts.HandleCols, err = handleCols.ResolveIndices(expression.NewSchema(exprCols...))
	return
}

// buildIndexMergeTableScan() returns Selection that will be pushed to TiKV.
// Filters that cannot be pushed to TiKV are also returned, and an extra Selection above IndexMergeReader will be constructed later.
func buildIndexMergeTableScan(ds *logicalop.DataSource, tableFilters []expression.Expression,
	totalRowCount float64, matchProp bool) (base.PhysicalPlan, []expression.Expression, bool, error) {
	ts := PhysicalTableScan{
		Table:                                    ds.TableInfo,
		Columns:                                  slices.Clone(ds.Columns),
		TableAsName:                              ds.TableAsName,
		DBName:                                   ds.DBName,
		isPartition:                              ds.PartitionDefIdx != nil,
		physicalTableID:                          ds.PhysicalTableID,
		HandleCols:                               ds.HandleCols,
		tblCols:                                  ds.TblCols,
		tblColHists:                              ds.TblColHists,
		ForcedLateMaterializationFilterColumnIDs: slices.Clone(ds.TiFlashLMFilterColumnIDs),
	}.Init(ds.SCtx(), ds.QueryBlockOffset())
	ts.SetSchema(ds.Schema().Clone())
	err := setIndexMergeTableScanHandleCols(ds, ts)
	if err != nil {
		return nil, nil, false, err
	}
	ts.SetStats(ds.TableStats.ScaleByExpectCnt(totalRowCount))
	usedStats := ds.SCtx().GetSessionVars().StmtCtx.GetUsedStatsInfo(false)
	if usedStats != nil && usedStats.GetUsedInfo(ts.physicalTableID) != nil {
		ts.usedStatsInfo = usedStats.GetUsedInfo(ts.physicalTableID)
	}
	if ds.StatisticTable.Pseudo {
		ts.StatsInfo().StatsVersion = statistics.PseudoVersion
	}
	var currentTopPlan base.PhysicalPlan = ts
	// remainingFilters can't be pushed to TiKV. The caller evaluates them above the IndexMergeReader.
	var remainingFilters []expression.Expression
	if len(tableFilters) > 0 {
		var pushedFilters, remainingFilters1 []expression.Expression
		pushedFilters, remainingFilters = extractFiltersForIndexMerge(util.GetPushDownCtx(ds.SCtx()), tableFilters)
		pushedFilters, remainingFilters1 = SplitSelCondsWithVirtualColumn(pushedFilters)
		remainingFilters = append(remainingFilters, remainingFilters1...)
		if len(pushedFilters) != 0 {
			selectivity, _, err := cardinality.Selectivity(ds.SCtx(), ds.TableStats.HistColl, pushedFilters, nil)
			if err != nil {
				logutil.BgLogger().Debug("calculate selectivity failed, use selection factor", zap.Error(err))
				selectivity = cost.SelectionFactor
			}
			sel := PhysicalSelection{Conditions: pushedFilters}.Init(ts.SCtx(), ts.StatsInfo().ScaleByExpectCnt(selectivity*totalRowCount), ts.QueryBlockOffset())
			sel.SetChildren(ts)
			currentTopPlan = sel
		}
	}
	// If we don't need to use ordered scan, we don't need do the following codes for adding new columns.
	if !matchProp {
		return currentTopPlan, remainingFilters, false, nil
	}

	// Add the row handle into the schema.
	columnAdded := false
	if ts.Table.PKIsHandle {
		pk := ts.Table.GetPkColInfo()
		pkCol := expression.ColInfo2Col(ts.tblCols, pk)
		if !ts.schema.Contains(pkCol) {
			ts.schema.Append(pkCol)
			ts.Columns = append(ts.Columns, pk)
			columnAdded = true
		}
	} else if ts.Table.IsCommonHandle {
		idxInfo := ts.Table.GetPrimaryKey()
		for _, idxCol := range idxInfo.Columns {
			col := ts.tblCols[idxCol.Offset]
			if !ts.schema.Contains(col) {
				columnAdded = true
				ts.schema.Append(col)
				ts.Columns = append(ts.Columns, col.ToInfo())
			}
		}
	} else if !ts.schema.Contains(ts.HandleCols.GetCol(0)) {
		ts.schema.Append(ts.HandleCols.GetCol(0))
		ts.Columns = append(ts.Columns, model.NewExtraHandleColInfo())
		columnAdded = true
	}

	// For the global index of the partitioned table, we also need the PhysicalTblID to identify the rows from each partition.
	if ts.Table.GetPartitionInfo() != nil && ts.SCtx().GetSessionVars().StmtCtx.UseDynamicPartitionPrune() {
		var newColAdded bool
		ts.Columns, ts.schema, newColAdded = AddExtraPhysTblIDColumn(ts.SCtx(), ts.Columns, ts.schema)
		columnAdded = columnAdded || newColAdded
	}
	return currentTopPlan, remainingFilters, columnAdded, nil
}

// extractFiltersForIndexMerge returns:
// `pushed`: exprs that can be pushed to TiKV.
// `remaining`: exprs that can NOT be pushed to TiKV but can be pushed to other storage engines.
// Why do we need this func?
// IndexMerge only works on TiKV, so we need to find all exprs that cannot be pushed to TiKV, and add a new Selection above IndexMergeReader.
//
//	But the new Selection should exclude the exprs that can NOT be pushed to ALL the storage engines.
//	Because these exprs have already been put in another Selection(check rule_predicate_push_down).
func extractFiltersForIndexMerge(ctx expression.PushDownContext, filters []expression.Expression) (pushed []expression.Expression, remaining []expression.Expression) {
	for _, expr := range filters {
		if expression.CanExprsPushDown(ctx, []expression.Expression{expr}, kv.TiKV) {
			pushed = append(pushed, expr)
			continue
		}
		if expression.CanExprsPushDown(ctx, []expression.Expression{expr}, kv.UnSpecified) {
			remaining = append(remaining, expr)
		}
	}
	return
}

func isIndexColsCoveringCol(sctx expression.EvalContext, col *expression.Column, indexCols []*expression.Column, idxColLens []int, ignoreLen bool) bool {
	for i, indexCol := range indexCols {
		if indexCol == nil || !col.EqualByExprAndID(sctx, indexCol) {
			continue
		}
		if ignoreLen || idxColLens[i] == types.UnspecifiedLength || idxColLens[i] == col.RetType.GetFlen() {
			return true
		}
	}
	return false
}

func indexCoveringColumn(ds *logicalop.DataSource, column *expression.Column, indexColumns []*expression.Column, idxColLens []int, ignoreLen bool) bool {
	if ds.TableInfo.PKIsHandle && mysql.HasPriKeyFlag(column.RetType.GetFlag()) {
		return true
	}
	if column.ID == model.ExtraHandleID || column.ID == model.ExtraPhysTblID {
		return true
	}
	evalCtx := ds.SCtx().GetExprCtx().GetEvalCtx()
	coveredByPlainIndex := isIndexColsCoveringCol(evalCtx, column, indexColumns, idxColLens, ignoreLen)
	coveredByClusteredIndex := isIndexColsCoveringCol(evalCtx, column, ds.CommonHandleCols, ds.CommonHandleLens, ignoreLen)
	if !coveredByPlainIndex && !coveredByClusteredIndex {
		return false
	}
	isClusteredNewCollationIdx := collate.NewCollationEnabled() &&
		column.GetType(evalCtx).EvalType() == types.ETString &&
		!mysql.HasBinaryFlag(column.GetType(evalCtx).GetFlag())
	if !coveredByPlainIndex && coveredByClusteredIndex && isClusteredNewCollationIdx && ds.Table.Meta().CommonHandleVersion == 0 {
		return false
	}
	return true
}

func isIndexCoveringColumns(ds *logicalop.DataSource, columns, indexColumns []*expression.Column, idxColLens []int) bool {
	for _, col := range columns {
		if !indexCoveringColumn(ds, col, indexColumns, idxColLens, false) {
			return false
		}
	}
	return true
}

func isIndexCoveringCondition(ds *logicalop.DataSource, condition expression.Expression, indexColumns []*expression.Column, idxColLens []int) bool {
	switch v := condition.(type) {
	case *expression.Column:
		return indexCoveringColumn(ds, v, indexColumns, idxColLens, false)
	case *expression.ScalarFunction:
		// Even if the index only contains prefix `col`, the index can cover `col is null`.
		if v.FuncName.L == ast.IsNull {
			if col, ok := v.GetArgs()[0].(*expression.Column); ok {
				return indexCoveringColumn(ds, col, indexColumns, idxColLens, true)
			}
		}
		for _, arg := range v.GetArgs() {
			if !isIndexCoveringCondition(ds, arg, indexColumns, idxColLens) {
				return false
			}
		}
		return true
	}
	return true
}

func isSingleScan(lp base.LogicalPlan, indexColumns []*expression.Column, idxColLens []int) bool {
	ds := lp.(*logicalop.DataSource)
	if !ds.SCtx().GetSessionVars().OptPrefixIndexSingleScan || ds.ColsRequiringFullLen == nil {
		// ds.ColsRequiringFullLen is set at (*DataSource).PruneColumns. In some cases we don't reach (*DataSource).PruneColumns
		// and ds.ColsRequiringFullLen is nil, so we fall back to ds.isIndexCoveringColumns(ds.schema.Columns, indexColumns, idxColLens).
		return isIndexCoveringColumns(ds, ds.Schema().Columns, indexColumns, idxColLens)
	}
	if !isIndexCoveringColumns(ds, ds.ColsRequiringFullLen, indexColumns, idxColLens) {
		return false
	}
	for _, cond := range ds.AllConds {
		if !isIndexCoveringCondition(ds, cond, indexColumns, idxColLens) {
			return false
		}
	}
	return true
}

// If there is a table reader which needs to keep order, we should append a pk to table scan.
func (ts *PhysicalTableScan) appendExtraHandleCol(ds *logicalop.DataSource) (*expression.Column, bool) {
	handleCols := ds.HandleCols
	if handleCols != nil {
		return handleCols.GetCol(0), false
	}
	handleCol := ds.NewExtraHandleSchemaCol()
	ts.schema.Append(handleCol)
	ts.Columns = append(ts.Columns, model.NewExtraHandleColInfo())
	return handleCol, true
}

// convertToIndexScan converts the DataSource to index scan with idx.
func convertToIndexScan(ds *logicalop.DataSource, prop *property.PhysicalProperty,
	candidate *candidatePath, _ *optimizetrace.PhysicalOptimizeOp) (task base.Task, err error) {
	if candidate.path.Index.MVIndex {
		// MVIndex is special since different index rows may return the same _row_id and this can break some assumptions of IndexReader.
		// Currently only support using IndexMerge to access MVIndex instead of IndexReader.
		// TODO: make IndexReader support accessing MVIndex directly.
		return base.InvalidTask, nil
	}
	if !candidate.path.IsSingleScan {
		// If it's parent requires single read task, return max cost.
		if prop.TaskTp == property.CopSingleReadTaskType {
			return base.InvalidTask, nil
		}
	} else if prop.TaskTp == property.CopMultiReadTaskType {
		// If it's parent requires double read task, return max cost.
		return base.InvalidTask, nil
	}
	if !prop.IsSortItemEmpty() && !candidate.matchPropResult.Matched() {
		return base.InvalidTask, nil
	}
	// If we need to keep order for the index scan, we should forbid the non-keep-order index scan when we try to generate the path.
	if !prop.NeedKeepOrder() && candidate.path.ForceKeepOrder {
		return base.InvalidTask, nil
	}
	// If we don't need to keep order for the index scan, we should forbid the non-keep-order index scan when we try to generate the path.
	if prop.NeedKeepOrder() && candidate.path.ForceNoKeepOrder {
		return base.InvalidTask, nil
	}
	// If partial order is forced, reject normal full-order or no-order candidates.
	if candidate.path.ForcePartialOrder && prop.PartialOrderInfo == nil {
		return base.InvalidTask, nil
	}
	path := candidate.path
	is := getOriginalPhysicalIndexScan(ds, prop, path, candidate.matchPropResult.Matched(), candidate.path.IsSingleScan)
	if candidate.notNullIndexReaderSchema != nil {
		is.dataSourceSchema = candidate.notNullIndexReaderSchema
	}
	cop := &CopTask{
		indexPlan:   is,
		tblColHists: ds.TblColHists,
		tblCols:     ds.TblCols,
		expectCnt:   uint64(prop.ExpectedCnt),
	}
	if candidate.partialOrderMatchResult.Matched {
		cop.partialOrderMatchResult = &candidate.partialOrderMatchResult
	}
	cop.physPlanPartInfo = &PhysPlanPartInfo{
		PruningConds:   pushDownNot(ds.SCtx().GetExprCtx(), ds.AllConds),
		PartitionNames: ds.PartitionNames,
		Columns:        ds.TblCols,
		ColumnNames:    ds.OutputNames(),
	}
	if !candidate.path.IsSingleScan {
		// On this way, it's double read case.
		ts := PhysicalTableScan{
			Columns:                                  util.CloneColInfos(ds.Columns),
			Table:                                    is.Table,
			TableAsName:                              ds.TableAsName,
			DBName:                                   ds.DBName,
			isPartition:                              ds.PartitionDefIdx != nil,
			physicalTableID:                          ds.PhysicalTableID,
			tblCols:                                  ds.TblCols,
			tblColHists:                              ds.TblColHists,
			ForcedLateMaterializationFilterColumnIDs: slices.Clone(ds.TiFlashLMFilterColumnIDs),
		}.Init(ds.SCtx(), is.QueryBlockOffset())
		ts.SetSchema(ds.Schema().Clone())
		// We set `StatsVersion` here and fill other fields in `(*copTask).finishIndexPlan`. Since `copTask.indexPlan` may
		// change before calling `(*copTask).finishIndexPlan`, we don't know the stats information of `ts` currently and on
		// the other hand, it may be hard to identify `StatsVersion` of `ts` in `(*copTask).finishIndexPlan`.
		ts.SetStats(&property.StatsInfo{StatsVersion: ds.TableStats.StatsVersion})
		usedStats := ds.SCtx().GetSessionVars().StmtCtx.GetUsedStatsInfo(false)
		if usedStats != nil && usedStats.GetUsedInfo(ts.physicalTableID) != nil {
			ts.usedStatsInfo = usedStats.GetUsedInfo(ts.physicalTableID)
		}
		cop.tablePlan = ts
		cop.indexLookUpPushDownBy = candidate.path.IndexLookUpPushDownBy
	}
	task = cop
	if cop.tablePlan != nil && ds.TableInfo.IsCommonHandle {
		cop.commonHandleCols = ds.CommonHandleCols
		commonHandle := ds.HandleCols.(*util.CommonHandleCols)
		for _, col := range commonHandle.GetColumns() {
			if ds.Schema().ColumnIndex(col) == -1 {
				ts := cop.tablePlan.(*PhysicalTableScan)
				ts.Schema().Append(col)
				ts.Columns = append(ts.Columns, col.ToInfo())
				cop.needExtraProj = true
			}
		}
	}
	if prop.NeedKeepOrder() {
		cop.keepOrder = true
		if cop.tablePlan != nil && !ds.TableInfo.IsCommonHandle {
			col, isNew := cop.tablePlan.(*PhysicalTableScan).appendExtraHandleCol(ds)
			cop.extraHandleCol = col
			cop.needExtraProj = cop.needExtraProj || isNew
		}

		// Add sort items for index scan for the merge-sort operation
		// Case 1: keep order between partitions (only required for local index)
		// Case 2: keep order between range groups (see comments of PropMatchedNeedMergeSort and
		// AccessPath.GroupedRanges for details)
		// Case 3: both
		if (ds.TableInfo.GetPartitionInfo() != nil && !is.Index.Global) ||
			candidate.matchPropResult == property.PropMatchedNeedMergeSort {
			sortItems := prop.GetSortItemsForKeepOrder()
			byItems := make([]*util.ByItems, 0, len(sortItems))
			for i, si := range sortItems {
				col := si.Col
				if cop.tablePlan != nil && prop.PartialOrderInfo == nil {
					// IndexLookUp merges index-side rows, so use the actual full-length
					// columns selected by matchProperty. IndexReader merges output rows;
					// partial-order plans use the original keys, which may be prefixes.
					intest.Assert(len(candidate.matchedSortCols) == len(sortItems))
					col = candidate.matchedSortCols[i]
				}
				byItems = append(byItems, &util.ByItems{
					Expr:      col,
					Desc:      si.Desc,
					NullsHigh: si.NullsHigh,
				})
			}
			cop.indexPlan.(*PhysicalIndexScan).ByItems = byItems
		}
		if candidate.matchPropResult == property.PropMatchedNeedMergeSort {
			is.GroupedRanges = candidate.path.GroupedRanges
			is.GroupByColIdxs = candidate.path.GroupByColIdxs
			is.NullsHighColIdxs = candidate.path.NullsHighColIdxs
		}
		if ds.TableInfo.GetPartitionInfo() != nil {
			if cop.tablePlan != nil && ds.SCtx().GetSessionVars().StmtCtx.UseDynamicPartitionPrune() {
				if !is.Index.Global {
					is.Columns, is.schema, _ = AddExtraPhysTblIDColumn(is.SCtx(), is.Columns, is.Schema())
				}
				var succ bool
				// global index for tableScan with keepOrder also need PhysicalTblID
				ts := cop.tablePlan.(*PhysicalTableScan)
				ts.Columns, ts.schema, succ = AddExtraPhysTblIDColumn(ts.SCtx(), ts.Columns, ts.Schema())
				cop.needExtraProj = cop.needExtraProj || succ
			}
		}
	}
	if cop.needExtraProj {
		cop.originSchema = ds.Schema()
	}
	// prop.IsSortItemEmpty() would always return true when coming to here,
	// so we can just use prop.ExpectedCnt as parameter of addPushedDownSelection.
	finalStats := ds.StatsInfo().ScaleByExpectCnt(prop.ExpectedCnt)
	if err = is.addPushedDownSelection(cop, ds, path, finalStats); err != nil {
		return base.InvalidTask, err
	}
	if prop.TaskTp == property.RootTaskType {
		task = task.ConvertToRootTask(ds.SCtx())
	} else if _, ok := task.(*RootTask); ok {
		return base.InvalidTask, nil
	}
	return task, nil
}

func (is *PhysicalIndexScan) getScanRowSize() float64 {
	idx := is.Index
	scanCols := make([]*expression.Column, 0, len(idx.Columns)+1)
	// If `initSchema` has already appended the handle column in schema, just use schema columns, otherwise, add extra handle column.
	if len(idx.Columns) == len(is.schema.Columns) {
		scanCols = append(scanCols, is.schema.Columns...)
		handleCol := is.pkIsHandleCol
		if handleCol != nil {
			scanCols = append(scanCols, handleCol)
		}
	} else {
		scanCols = is.schema.Columns
	}
	return cardinality.GetIndexAvgRowSize(is.SCtx(), is.tblColHists, scanCols, is.Index.Unique)
}

// initSchema is used to set the schema of PhysicalIndexScan. Before calling this,
// make sure the following field of PhysicalIndexScan are initialized:
//
//	PhysicalIndexScan.Table         *model.TableInfo
//	PhysicalIndexScan.Index         *model.IndexInfo
//	PhysicalIndexScan.Index.Columns []*IndexColumn
//	PhysicalIndexScan.IdxCols       []*expression.Column
//	PhysicalIndexScan.Columns       []*model.ColumnInfo
func (is *PhysicalIndexScan) initSchema(idxExprCols []*expression.Column, isDoubleRead bool) {
	// IdxCols may exceed the declared index columns when handle columns were appended
	// (one for an int handle, possibly several for a common handle).
	indexCols := make([]*expression.Column, len(is.IdxCols), max(len(is.IdxCols), len(is.Index.Columns))+1)
	copy(indexCols, is.IdxCols)

	for i := len(is.IdxCols); i < len(is.Index.Columns); i++ {
		if idxExprCols[i] != nil {
			indexCols = append(indexCols, idxExprCols[i])
		} else {
			// TODO: try to reuse the col generated when building the DataSource.
			indexCols = append(indexCols, &expression.Column{
				ID:       is.Table.Columns[is.Index.Columns[i].Offset].ID,
				RetType:  &is.Table.Columns[is.Index.Columns[i].Offset].FieldType,
				UniqueID: is.SCtx().GetSessionVars().AllocPlanColumnID(),
			})
		}
	}
	is.NeedCommonHandle = is.Table.IsCommonHandle

	// fillIndexPath may have appended the full common-handle suffix to IdxCols for
	// non-unique indexes, in which case indexCols already ends with the handle columns
	// and appending idxExprCols' handle segment would duplicate them. Otherwise append
	// the segment verbatim — it must stay complete even when a handle column repeats a
	// declared index column, because the executor addresses the handle at the offsets
	// right after the declared index columns (see buildIndexScanOutputOffsets).
	if is.NeedCommonHandle && len(is.IdxCols) <= len(is.Index.Columns) {
		for i := len(is.Index.Columns); i < len(idxExprCols); i++ {
			indexCols = append(indexCols, idxExprCols[i])
		}
	}
	setHandle := len(indexCols) > len(is.Index.Columns)
	if !setHandle {
		for i, col := range is.Columns {
			if (mysql.HasPriKeyFlag(col.GetFlag()) && is.Table.PKIsHandle) || col.ID == model.ExtraHandleID {
				indexCols = append(indexCols, is.dataSourceSchema.Columns[i])
				setHandle = true
				break
			}
		}
	}

	var extraPhysTblCol *expression.Column
	// If `dataSouceSchema` contains `model.ExtraPhysTblID`, we should add it into `indexScan.schema`
	for _, col := range is.dataSourceSchema.Columns {
		if col.ID == model.ExtraPhysTblID {
			extraPhysTblCol = col.Clone().(*expression.Column)
			break
		}
	}

	if isDoubleRead || is.Index.Global {
		// If it's double read case, the first index must return handle. So we should add extra handle column
		// if there isn't a handle column.
		if !setHandle {
			if !is.Table.IsCommonHandle {
				indexCols = append(indexCols, &expression.Column{
					RetType:  types.NewFieldType(mysql.TypeLonglong),
					ID:       model.ExtraHandleID,
					UniqueID: is.SCtx().GetSessionVars().AllocPlanColumnID(),
					OrigName: model.ExtraHandleName.O,
				})
			}
		}
		// If it's global index, handle and PhysTblID columns has to be added, so that needed pids can be filtered.
		if is.Index.Global && extraPhysTblCol == nil {
			indexCols = append(indexCols, &expression.Column{
				RetType:  types.NewFieldType(mysql.TypeLonglong),
				ID:       model.ExtraPhysTblID,
				UniqueID: is.SCtx().GetSessionVars().AllocPlanColumnID(),
				OrigName: model.ExtraPhysTblIDName.O,
			})
		}
	}

	if extraPhysTblCol != nil {
		indexCols = append(indexCols, extraPhysTblCol)
	}

	is.SetSchema(expression.NewSchema(indexCols...))
}

func (is *PhysicalIndexScan) addSelectionConditionForGlobalIndex(p *logicalop.DataSource, physPlanPartInfo *PhysPlanPartInfo, conditions []expression.Expression) ([]expression.Expression, error) {
	if !is.Index.Global {
		return conditions, nil
	}
	args := make([]expression.Expression, 0, len(p.PartitionNames)+1)
	for _, col := range is.schema.Columns {
		if col.ID == model.ExtraPhysTblID {
			args = append(args, col.Clone())
			break
		}
	}

	if len(args) != 1 {
		return nil, errors.Errorf("Can't find column %s in schema %s", model.ExtraPhysTblIDName.O, is.schema)
	}

	// For SQL like 'select x from t partition(p0, p1) use index(idx)',
	// we will add a `Selection` like `in(t._tidb_pid, p0, p1)` into the plan.
	// For truncate/drop partitions, we should only return indexes where partitions still in public state.
	idxArr, err := PartitionPruning(p.SCtx(), p.Table.GetPartitionedTable(),
		physPlanPartInfo.PruningConds,
		physPlanPartInfo.PartitionNames,
		physPlanPartInfo.Columns,
		physPlanPartInfo.ColumnNames)
	if err != nil {
		return nil, err
	}
	needNot := false
	// TODO: Move all this into PartitionPruning or the PartitionProcessor!
	pInfo := p.TableInfo.GetPartitionInfo()
	if len(idxArr) == 1 && idxArr[0] == FullRange {
		// Filter away partitions that may exists in Global Index,
		// but should not be seen.
		needNot = true
		for _, id := range pInfo.IDsInDDLToIgnore() {
			args = append(args, expression.NewInt64Const(id))
		}
	} else if len(idxArr) == 0 {
		// TODO: Can we change to Table Dual somehow?
		// Add an invalid pid as param for `IN` function
		args = append(args, expression.NewInt64Const(-1))
	} else {
		// TODO: When PartitionPruning is guaranteed to not
		// return old/blocked partition ids then ignoreMap can be removed.
		ignoreMap := make(map[int64]struct{})
		for _, id := range pInfo.IDsInDDLToIgnore() {
			ignoreMap[id] = struct{}{}
		}
		for _, idx := range idxArr {
			id := pInfo.Definitions[idx].ID
			_, ok := ignoreMap[id]
			if !ok {
				args = append(args, expression.NewInt64Const(id))
			}
			intest.Assert(!ok, "PartitionPruning returns partitions which should be ignored!")
		}
	}
	if len(args) == 1 {
		return conditions, nil
	}
	condition, err := expression.NewFunction(p.SCtx().GetExprCtx(), ast.In, types.NewFieldType(mysql.TypeLonglong), args...)
	if err != nil {
		return nil, err
	}
	if needNot {
		condition, err = expression.NewFunction(p.SCtx().GetExprCtx(), ast.UnaryNot, types.NewFieldType(mysql.TypeLonglong), condition)
		if err != nil {
			return nil, err
		}
	}
	return append(conditions, condition), nil
}

func (is *PhysicalIndexScan) addPushedDownSelection(copTask *CopTask, p *logicalop.DataSource, path *util.AccessPath, finalStats *property.StatsInfo) error {
	// Add filter condition to table plan now.
	indexConds, tableConds := path.IndexFilters, path.TableFilters
	tableConds, copTask.rootTaskConds = SplitSelCondsWithVirtualColumn(tableConds)

	var newRootConds []expression.Expression
	pctx := util.GetPushDownCtx(is.SCtx())
	indexConds, newRootConds = expression.PushDownExprs(pctx, indexConds, kv.TiKV)
	copTask.rootTaskConds = append(copTask.rootTaskConds, newRootConds...)

	tableConds, newRootConds = expression.PushDownExprs(pctx, tableConds, kv.TiKV)
	copTask.rootTaskConds = append(copTask.rootTaskConds, newRootConds...)

	// Add a `Selection` for `IndexScan` with global index.
	// It should pushdown to TiKV, DataSource schema doesn't contain partition id column.
	indexConds, err := is.addSelectionConditionForGlobalIndex(p, copTask.physPlanPartInfo, indexConds)
	if err != nil {
		return err
	}

	if indexConds != nil {
		var selectivity float64
		if path.CountAfterAccess > 0 {
			selectivity = path.CountAfterIndex / path.CountAfterAccess
		}
		count := is.StatsInfo().RowCount * selectivity
		stats := p.TableStats.ScaleByExpectCnt(count)
		indexSel := PhysicalSelection{Conditions: indexConds}.Init(is.SCtx(), stats, is.QueryBlockOffset())
		indexSel.SetChildren(is)
		copTask.indexPlan = indexSel
	}
	if len(tableConds) > 0 {
		copTask.finishIndexPlan()
		tableSel := PhysicalSelection{Conditions: tableConds}.Init(is.SCtx(), finalStats, is.QueryBlockOffset())
		if len(copTask.rootTaskConds) != 0 {
			selectivity, _, err := cardinality.Selectivity(is.SCtx(), copTask.tblColHists, tableConds, nil)
			if err != nil {
				logutil.BgLogger().Debug("calculate selectivity failed, use selection factor", zap.Error(err))
				selectivity = cost.SelectionFactor
			}
			tableSel.SetStats(copTask.Plan().StatsInfo().Scale(selectivity))
		}
		tableSel.SetChildren(copTask.tablePlan)
		copTask.tablePlan = tableSel
	}
	return nil
}

// NeedExtraOutputCol is designed for check whether need an extra column for
// pid or physical table id when build indexReq.
func (is *PhysicalIndexScan) NeedExtraOutputCol() bool {
	if is.Table.Partition == nil {
		return false
	}
	// has global index, should return pid
	if is.Index.Global {
		return true
	}
	// has embedded limit, should return physical table id
	if len(is.ByItems) != 0 && is.SCtx().GetSessionVars().StmtCtx.UseDynamicPartitionPrune() {
		return true
	}
	return false
}

// SplitSelCondsWithVirtualColumn filter the select conditions which contain virtual column
func SplitSelCondsWithVirtualColumn(conds []expression.Expression) (withoutVirt []expression.Expression, withVirt []expression.Expression) {
	for i := range conds {
		if expression.ContainVirtualColumn(conds[i : i+1]) {
			withVirt = append(withVirt, conds[i])
		} else {
			withoutVirt = append(withoutVirt, conds[i])
		}
	}
	return withoutVirt, withVirt
}

func splitIndexFilterConditions(ds *logicalop.DataSource, conditions []expression.Expression, indexColumns []*expression.Column,
	idxColLens []int) (indexConds, tableConds []expression.Expression) {
	var indexConditions, tableConditions []expression.Expression
	for _, cond := range conditions {
		var covered bool
		if ds.SCtx().GetSessionVars().OptPrefixIndexSingleScan {
			covered = isIndexCoveringCondition(ds, cond, indexColumns, idxColLens)
		} else {
			covered = isIndexCoveringColumns(ds, expression.ExtractColumns(cond), indexColumns, idxColLens)
		}
		if covered {
			indexConditions = append(indexConditions, cond)
		} else {
			tableConditions = append(tableConditions, cond)
		}
	}
	return indexConditions, tableConditions
}

// GetPhysicalScan4LogicalTableScan returns PhysicalTableScan for the LogicalTableScan.
func GetPhysicalScan4LogicalTableScan(s *logicalop.LogicalTableScan, schema *expression.Schema, stats *property.StatsInfo) *PhysicalTableScan {
	ds := s.Source
	ts := PhysicalTableScan{
		Table:                                    ds.TableInfo,
		Columns:                                  ds.Columns,
		TableAsName:                              ds.TableAsName,
		DBName:                                   ds.DBName,
		isPartition:                              ds.PartitionDefIdx != nil,
		physicalTableID:                          ds.PhysicalTableID,
		Ranges:                                   s.Ranges,
		AccessCondition:                          s.AccessConds,
		tblCols:                                  ds.TblCols,
		tblColHists:                              ds.TblColHists,
		ForcedLateMaterializationFilterColumnIDs: slices.Clone(ds.TiFlashLMFilterColumnIDs),
	}.Init(s.SCtx(), s.QueryBlockOffset())
	ts.SetStats(stats)
	ts.SetSchema(schema.Clone())
	return ts
}

// GetPhysicalIndexScan4LogicalIndexScan returns PhysicalIndexScan for the logical IndexScan.
func GetPhysicalIndexScan4LogicalIndexScan(s *logicalop.LogicalIndexScan, _ *expression.Schema, stats *property.StatsInfo) *PhysicalIndexScan {
	ds := s.Source
	is := PhysicalIndexScan{
		Table:            ds.TableInfo,
		TableAsName:      ds.TableAsName,
		DBName:           ds.DBName,
		Columns:          s.Columns,
		Index:            s.Index,
		IdxCols:          s.IdxCols,
		IdxColLens:       s.IdxColLens,
		AccessCondition:  s.AccessConds,
		Ranges:           s.Ranges,
		dataSourceSchema: ds.Schema(),
		isPartition:      ds.PartitionDefIdx != nil,
		physicalTableID:  ds.PhysicalTableID,
		tblColHists:      ds.TblColHists,
		pkIsHandleCol:    ds.GetPKIsHandleCol(),
		NotAlwaysValid:   s.NotAlwaysValid,
	}.Init(ds.SCtx(), ds.QueryBlockOffset())
	is.SetStats(stats)
	is.initSchema(s.FullIdxCols, s.IsDoubleRead)
	return is
}

// isPointGetPath indicates whether the conditions are point-get-able.
// eg: create table t(a int, b int,c int unique, primary (a,b))
// select * from t where a = 1 and b = 1 and c =1;
// the datasource can access by primary key(a,b) or unique key c which are both point-get-able
func isPointGetPath(ds *logicalop.DataSource, path *util.AccessPath) bool {
	if len(path.Ranges) < 1 {
		return false
	}
	if !path.IsIntHandlePath {
		if path.Index == nil {
			return false
		}
		if !path.Index.Unique || path.Index.HasPrefixIndex() {
			return false
		}
		idxColsLen := len(path.Index.Columns)
		for _, ran := range path.Ranges {
			if len(ran.LowVal) != idxColsLen {
				return false
			}
		}
	}
	tc := ds.SCtx().GetSessionVars().StmtCtx.TypeCtx()
	for _, ran := range path.Ranges {
		if !ran.IsPointNonNullable(tc) {
			return false
		}
	}
	return true
}

// convertToTableScan converts the DataSource to table scan.
func convertToTableScan(ds *logicalop.DataSource, prop *property.PhysicalProperty, candidate *candidatePath, _ *optimizetrace.PhysicalOptimizeOp) (base.Task, error) {
	// It will be handled in convertToIndexScan.
	if prop.TaskTp == property.CopMultiReadTaskType {
		return base.InvalidTask, nil
	}
	if !prop.IsSortItemEmpty() && !candidate.matchPropResult.Matched() {
		return base.InvalidTask, nil
	}
	// If we need to keep order for the index scan, we should forbid the non-keep-order index scan when we try to generate the path.
	if prop.IsSortItemEmpty() && candidate.path.ForceKeepOrder {
		return base.InvalidTask, nil
	}
	// If we don't need to keep order for the index scan, we should forbid the non-keep-order index scan when we try to generate the path.
	if !prop.IsSortItemEmpty() && candidate.path.ForceNoKeepOrder {
		return base.InvalidTask, nil
	}
	ts, _ := getOriginalPhysicalTableScan(ds, prop, candidate.path, candidate.matchPropResult.Matched())
	if ts.KeepOrder && ts.StoreType == kv.TiFlash && (ts.Desc || ds.SCtx().GetSessionVars().TiFlashFastScan) {
		// TiFlash fast mode(https://github.com/pingcap/tidb/pull/35851) does not keep order in TableScan
		return base.InvalidTask, nil
	}

	// In disaggregated tiflash mode, only MPP is allowed, cop and batchCop is deprecated.
	// So if prop.TaskTp is RootTaskType, have to use mppTask then convert to rootTask.
	isTiFlashPath := ts.StoreType == kv.TiFlash
	canMppConvertToRoot := prop.TaskTp == property.RootTaskType && ds.SCtx().GetSessionVars().IsMPPAllowed() && isTiFlashPath
	canMppConvertToRootForDisaggregatedTiFlash := config.GetGlobalConfig().DisaggregatedTiFlash && canMppConvertToRoot
	canMppConvertToRootForWhenTiFlashCopIsBanned := ds.SCtx().GetSessionVars().IsTiFlashCopBanned() && canMppConvertToRoot
	if prop.TaskTp == property.MppTaskType || canMppConvertToRootForDisaggregatedTiFlash || canMppConvertToRootForWhenTiFlashCopIsBanned {
		if ts.KeepOrder {
			return base.InvalidTask, nil
		}
		if prop.MPPPartitionTp != property.AnyType {
			return base.InvalidTask, nil
		}
		// If it has vector property, we need to check the candidate.matchProperty.
		if candidate.path.Index != nil && candidate.path.Index.VectorInfo != nil && !candidate.matchPropResult.Matched() {
			return base.InvalidTask, nil
		}
		if candidate.path.Index != nil && candidate.path.Index.VectorInfo != nil {
			// Only the corresponding index can generate a valid task.
			intest.Assert(ts.Table.Columns[candidate.path.Index.Columns[0].Offset].ID == prop.VectorProp.Column.ID, "The passed vector column is not matched with the index")
			distanceMetric := model.IndexableFnNameToDistanceMetric[prop.VectorProp.DistanceFnName.L]
			distanceMetricPB := tipb.VectorDistanceMetric_value[string(distanceMetric)]
			intest.Assert(distanceMetricPB != 0, "unexpected distance metric")

			ts.AnnIndexExtra = &VectorIndexExtra{
				IndexInfo: candidate.path.Index,
				PushDownQueryInfo: &tipb.ANNQueryInfo{
					QueryType:      tipb.ANNQueryType_OrderBy,
					DistanceMetric: tipb.VectorDistanceMetric(distanceMetricPB),
					TopK:           prop.VectorProp.TopK,
					ColumnName:     ts.Table.Columns[candidate.path.Index.Columns[0].Offset].Name.L,
					ColumnId:       prop.VectorProp.Column.ID,
					IndexId:        candidate.path.Index.ID,
					RefVecF32:      prop.VectorProp.Vec.SerializeTo(nil),
				},
			}
			ts.SetStats(util.DeriveLimitStats(ts.StatsInfo(), float64(prop.VectorProp.TopK)))
		}
		// A common-handle table scan carries PRIMARY as handle metadata.
		idx := candidate.path.Index
		isPlainTiFlashScan := isTiFlashPath && (idx == nil || (candidate.path.IsCommonHandlePath && idx.Primary))
		if prop.TaskTp == property.MppTaskType && isPlainTiFlashScan {
			ts.expandMPPVirtualColumnFilters(ds)
		}
		// ********************************** future deprecated start **************************/
		var hasVirtualColumn bool
		for _, col := range ts.schema.Columns {
			if col.VirtualExpr != nil {
				ds.SCtx().GetSessionVars().RaiseWarningWhenMPPEnforced("MPP mode may be blocked because column `" + col.OrigName + "` is a virtual column which is not supported now.")
				hasVirtualColumn = true
				break
			}
		}
		// in general, since MPP has supported the Gather operator to fill the virtual column, we should full lift restrictions here.
		// we left them here, because cases like:
		// parent-----+
		//            V  (when parent require a root task type here, we need convert mpp task to root task)
		//    projection [mpp task] [a]
		//      table-scan [mpp task] [a(virtual col as: b+1), b]
		// in the process of converting mpp task to root task, the encapsulated table reader will use its first children schema [a]
		// as its schema, so when we resolve indices later, the virtual column 'a' itself couldn't resolve itself anymore.
		//
		if hasVirtualColumn && !canMppConvertToRootForDisaggregatedTiFlash && !canMppConvertToRootForWhenTiFlashCopIsBanned {
			return base.InvalidTask, nil
		}
		// ********************************** future deprecated end **************************/
		mppTask := &MppTask{
			p:           ts,
			partTp:      property.AnyType,
			tblColHists: ds.TblColHists,
		}
		ts.PlanPartInfo = &PhysPlanPartInfo{
			PruningConds:   pushDownNot(ds.SCtx().GetExprCtx(), ds.AllConds),
			PartitionNames: ds.PartitionNames,
			Columns:        ds.TblCols,
			ColumnNames:    ds.OutputNames(),
		}
		mppTask = ts.addPushedDownSelectionToMppTask(mppTask, ds.StatsInfo().ScaleByExpectCnt(prop.ExpectedCnt))
		var task base.Task = mppTask
		if !mppTask.Invalid() {
			if prop.TaskTp == property.MppTaskType && len(mppTask.rootTaskConds) > 0 {
				// If got filters cannot be pushed down to tiflash, we have to make sure it will be executed in TiDB,
				// So have to return a rootTask, but prop requires mppTask, cannot meet this requirement.
				task = base.InvalidTask
			} else if prop.TaskTp == property.RootTaskType {
				// When got here, canMppConvertToRootX is true.
				// This is for situations like cannot generate mppTask for some operators.
				// Such as when the build side of HashJoin is Projection,
				// which cannot pushdown to tiflash(because TiFlash doesn't support some expr in Proj)
				// So HashJoin cannot pushdown to tiflash. But we still want TableScan to run on tiflash.
				task = mppTask
				task = task.ConvertToRootTask(ds.SCtx())
			}
		}
		return task, nil
	}
	if isTiFlashPath && config.GetGlobalConfig().DisaggregatedTiFlash || isTiFlashPath && ds.SCtx().GetSessionVars().IsTiFlashCopBanned() {
		// prop.TaskTp is cop related, just return base.InvalidTask.
		return base.InvalidTask, nil
	}
	copTask := &CopTask{
		tablePlan:         ts,
		indexPlanFinished: true,
		tblColHists:       ds.TblColHists,
	}
	copTask.physPlanPartInfo = &PhysPlanPartInfo{
		PruningConds:   pushDownNot(ds.SCtx().GetExprCtx(), ds.AllConds),
		PartitionNames: ds.PartitionNames,
		Columns:        ds.TblCols,
		ColumnNames:    ds.OutputNames(),
	}
	ts.PlanPartInfo = copTask.physPlanPartInfo
	var task base.Task = copTask
	if candidate.matchPropResult.Matched() {
		copTask.keepOrder = true
		if ds.TableInfo.GetPartitionInfo() != nil {
			// TableScan on partition table on TiFlash can't keep order.
			if ts.StoreType == kv.TiFlash {
				return base.InvalidTask, nil
			}
		}
		if ds.TableInfo.GetPartitionInfo() != nil || candidate.matchPropResult == property.PropMatchedNeedMergeSort {
			// Add sort items for table scan for merge-sort operation between partitions.
			byItems := make([]*util.ByItems, 0, len(prop.SortItems))
			for _, si := range prop.SortItems {
				byItems = append(byItems, &util.ByItems{
					Expr: si.Col,
					Desc: si.Desc,
				})
			}
			ts.ByItems = byItems
		}
		if candidate.matchPropResult == property.PropMatchedNeedMergeSort {
			ts.GroupedRanges = candidate.path.GroupedRanges
			ts.GroupByColIdxs = candidate.path.GroupByColIdxs
		}
	}
	ts.addPushedDownSelection(copTask, ds.StatsInfo().ScaleByExpectCnt(prop.ExpectedCnt))
	if prop.IsFlashProp() && len(copTask.rootTaskConds) != 0 {
		return base.InvalidTask, nil
	}
	if prop.TaskTp == property.RootTaskType {
		task = task.ConvertToRootTask(ds.SCtx())
	} else if _, ok := task.(*RootTask); ok {
		return base.InvalidTask, nil
	}
	return task, nil
}

func convertToSampleTable(ds *logicalop.DataSource, prop *property.PhysicalProperty,
	candidate *candidatePath, _ *optimizetrace.PhysicalOptimizeOp) (base.Task, error) {
	if prop.TaskTp == property.CopMultiReadTaskType {
		return base.InvalidTask, nil
	}
	if !prop.IsSortItemEmpty() && !candidate.matchPropResult.Matched() {
		return base.InvalidTask, nil
	}
	if candidate.matchPropResult.Matched() {
		// Disable keep order property for sample table path.
		return base.InvalidTask, nil
	}
	p := PhysicalTableSample{
		TableSampleInfo: ds.SampleInfo,
		TableInfo:       ds.Table,
		PhysicalTableID: ds.PhysicalTableID,
		Desc:            candidate.matchPropResult.Matched() && prop.SortItems[0].Desc,
	}.Init(ds.SCtx(), ds.QueryBlockOffset())
	p.schema = ds.Schema()
	rt := &RootTask{}
	rt.SetPlan(p)
	return rt, nil
}

func convertToPointGet(ds *logicalop.DataSource, prop *property.PhysicalProperty, candidate *candidatePath) base.Task {
	if !prop.IsSortItemEmpty() && !candidate.matchPropResult.Matched() {
		return base.InvalidTask
	}
	if prop.TaskTp == property.CopMultiReadTaskType && candidate.path.IsSingleScan ||
		prop.TaskTp == property.CopSingleReadTaskType && !candidate.path.IsSingleScan {
		return base.InvalidTask
	}

	if tidbutil.IsMemDB(ds.DBName.L) {
		return base.InvalidTask
	}

	accessCnt := math.Min(candidate.path.CountAfterAccess, float64(1))
	pointGetPlan := PointGetPlan{
		ctx:              ds.SCtx(),
		AccessConditions: candidate.path.AccessConds,
		schema:           ds.Schema().Clone(),
		dbName:           ds.DBName.L,
		TblInfo:          ds.TableInfo,
		outputNames:      ds.OutputNames(),
		LockWaitTime:     ds.SCtx().GetSessionVars().LockWaitTimeout,
		Columns:          ds.Columns,
	}.Init(ds.SCtx(), ds.TableStats.ScaleByExpectCnt(accessCnt), ds.QueryBlockOffset())
	if ds.PartitionDefIdx != nil {
		pointGetPlan.PartitionIdx = ds.PartitionDefIdx
	}
	pointGetPlan.PartitionNames = ds.PartitionNames
	rTsk := &RootTask{}
	rTsk.SetPlan(pointGetPlan)
	if candidate.path.IsIntHandlePath {
		pointGetPlan.Handle = kv.IntHandle(candidate.path.Ranges[0].LowVal[0].GetInt64())
		pointGetPlan.UnsignedHandle = mysql.HasUnsignedFlag(ds.HandleCols.GetCol(0).RetType.GetFlag())
		pointGetPlan.accessCols = ds.TblCols
		found := false
		for i := range ds.Columns {
			if ds.Columns[i].ID == ds.HandleCols.GetCol(0).ID {
				pointGetPlan.HandleColOffset = ds.Columns[i].Offset
				found = true
				break
			}
		}
		if !found {
			return base.InvalidTask
		}
		// Add filter condition to table plan now.
		if len(candidate.path.TableFilters) > 0 {
			sel := PhysicalSelection{
				Conditions: candidate.path.TableFilters,
			}.Init(ds.SCtx(), ds.StatsInfo().ScaleByExpectCnt(prop.ExpectedCnt), ds.QueryBlockOffset())
			sel.SetChildren(pointGetPlan)
			rTsk.SetPlan(sel)
		}
	} else {
		pointGetPlan.IndexInfo = candidate.path.Index
		pointGetPlan.IdxCols = candidate.path.IdxCols
		pointGetPlan.IdxColLens = candidate.path.IdxColLens
		pointGetPlan.IndexValues = candidate.path.Ranges[0].LowVal
		if candidate.path.IsSingleScan {
			pointGetPlan.accessCols = candidate.path.IdxCols
		} else {
			pointGetPlan.accessCols = ds.TblCols
		}
		// Add index condition to table plan now.
		if len(candidate.path.IndexFilters)+len(candidate.path.TableFilters) > 0 {
			sel := PhysicalSelection{
				Conditions: append(candidate.path.IndexFilters, candidate.path.TableFilters...),
			}.Init(ds.SCtx(), ds.StatsInfo().ScaleByExpectCnt(prop.ExpectedCnt), ds.QueryBlockOffset())
			sel.SetChildren(pointGetPlan)
			rTsk.SetPlan(sel)
		}
	}

	return rTsk
}

func convertToBatchPointGet(ds *logicalop.DataSource, prop *property.PhysicalProperty, candidate *candidatePath) base.Task {
	// For batch point get, we don't try to satisfy the sort property with an extra merge sort,
	// so only PropMatched is allowed.
	if !prop.IsSortItemEmpty() && candidate.matchPropResult != property.PropMatched {
		return base.InvalidTask
	}
	if prop.TaskTp == property.CopMultiReadTaskType && candidate.path.IsSingleScan ||
		prop.TaskTp == property.CopSingleReadTaskType && !candidate.path.IsSingleScan {
		return base.InvalidTask
	}

	accessCnt := math.Min(candidate.path.CountAfterAccess, float64(len(candidate.path.Ranges)))
	batchPointGetPlan := &BatchPointGetPlan{
		ctx:              ds.SCtx(),
		dbName:           ds.DBName.L,
		AccessConditions: candidate.path.AccessConds,
		TblInfo:          ds.TableInfo,
		KeepOrder:        !prop.IsSortItemEmpty(),
		Columns:          ds.Columns,
		PartitionNames:   ds.PartitionNames,
	}
	if ds.PartitionDefIdx != nil {
		batchPointGetPlan.SinglePartition = true
		batchPointGetPlan.PartitionIdxs = []int{*ds.PartitionDefIdx}
	}
	if batchPointGetPlan.KeepOrder {
		batchPointGetPlan.Desc = prop.SortItems[0].Desc
	}
	rTsk := &RootTask{}
	if candidate.path.IsIntHandlePath {
		for _, ran := range candidate.path.Ranges {
			batchPointGetPlan.Handles = append(batchPointGetPlan.Handles, kv.IntHandle(ran.LowVal[0].GetInt64()))
		}
		batchPointGetPlan.accessCols = ds.TblCols
		found := false
		for i := range ds.Columns {
			if ds.Columns[i].ID == ds.HandleCols.GetCol(0).ID {
				batchPointGetPlan.HandleColOffset = ds.Columns[i].Offset
				found = true
				break
			}
		}
		if !found {
			return base.InvalidTask
		}

		// Add filter condition to table plan now.
		if len(candidate.path.TableFilters) > 0 {
			batchPointGetPlan.Init(ds.SCtx(), ds.TableStats.ScaleByExpectCnt(accessCnt), ds.Schema().Clone(), ds.OutputNames(), ds.QueryBlockOffset())
			sel := PhysicalSelection{
				Conditions: candidate.path.TableFilters,
			}.Init(ds.SCtx(), ds.StatsInfo().ScaleByExpectCnt(prop.ExpectedCnt), ds.QueryBlockOffset())
			sel.SetChildren(batchPointGetPlan)
			rTsk.SetPlan(sel)
		}
	} else {
		batchPointGetPlan.IndexInfo = candidate.path.Index
		batchPointGetPlan.IdxCols = candidate.path.IdxCols
		batchPointGetPlan.IdxColLens = candidate.path.IdxColLens
		for _, ran := range candidate.path.Ranges {
			batchPointGetPlan.IndexValues = append(batchPointGetPlan.IndexValues, ran.LowVal)
		}
		if !prop.IsSortItemEmpty() {
			batchPointGetPlan.KeepOrder = true
			batchPointGetPlan.Desc = prop.SortItems[0].Desc
		}
		if candidate.path.IsSingleScan {
			batchPointGetPlan.accessCols = candidate.path.IdxCols
		} else {
			batchPointGetPlan.accessCols = ds.TblCols
		}
		// Add index condition to table plan now.
		if len(candidate.path.IndexFilters)+len(candidate.path.TableFilters) > 0 {
			batchPointGetPlan.Init(ds.SCtx(), ds.TableStats.ScaleByExpectCnt(accessCnt), ds.Schema().Clone(), ds.OutputNames(), ds.QueryBlockOffset())
			sel := PhysicalSelection{
				Conditions: append(candidate.path.IndexFilters, candidate.path.TableFilters...),
			}.Init(ds.SCtx(), ds.StatsInfo().ScaleByExpectCnt(prop.ExpectedCnt), ds.QueryBlockOffset())
			sel.SetChildren(batchPointGetPlan)
			rTsk.SetPlan(sel)
		}
	}
	if rTsk.GetPlan() == nil {
		tmpP := batchPointGetPlan.Init(ds.SCtx(), ds.TableStats.ScaleByExpectCnt(accessCnt), ds.Schema().Clone(), ds.OutputNames(), ds.QueryBlockOffset())
		rTsk.SetPlan(tmpP)
	}

	return rTsk
}

func (ts *PhysicalTableScan) buildPushedDownSelection(stats *property.StatsInfo) *PhysicalSelection {
	if ts.StoreType == kv.TiFlash {
		pushDownLateMaterializationFilters(ts.SCtx(), ts)
		conditions := make([]expression.Expression, 0, len(ts.filterCondition))
		for _, cond := range ts.filterCondition {
			if !expression.Contains(ts.SCtx().GetExprCtx().GetEvalCtx(), ts.LateMaterializationFilterCondition, cond) {
				conditions = append(conditions, cond)
			}
		}
		if len(conditions) == 0 {
			return nil
		}
		return PhysicalSelection{Conditions: conditions}.Init(ts.SCtx(), stats, ts.QueryBlockOffset())
	}
	return PhysicalSelection{Conditions: ts.filterCondition}.Init(ts.SCtx(), stats, ts.QueryBlockOffset())
}

// expandMPPVirtualColumnFilters expands filter-only virtual columns
// on this physical candidate. The logical schema and other access paths still
// use the original column, including indexes on the generated value.
func (ts *PhysicalTableScan) expandMPPVirtualColumnFilters(ds *logicalop.DataSource) {
	// Without column pruning, we cannot tell whether a parent needs the virtual column.
	if ds.ColsRequiringFullLen == nil || !expression.ContainVirtualColumn(ts.filterCondition) {
		return
	}
	virtualCols := make([]*expression.Column, 0, len(ts.Schema().Columns))
	replacements := make([]expression.Expression, 0, len(ts.Schema().Columns))
	exprCtx := ds.SCtx().GetExprCtx()
	mppVersion := ds.SCtx().GetSessionVars().ChooseMppVersion()
	for _, col := range ts.Schema().Columns {
		if col.VirtualExpr == nil {
			continue
		}
		if slices.ContainsFunc(ds.ColsRequiringFullLen, func(used *expression.Column) bool {
			return used.UniqueID == col.UniqueID
		}) {
			return
		}
		replacement, ok := mppVirtualColumnExpr(exprCtx, col, mppVersion)
		if !ok {
			return
		}
		virtualCols = append(virtualCols, col)
		replacements = append(replacements, replacement)
	}
	if len(virtualCols) == 0 {
		return
	}

	virtualSchema := expression.NewSchema(virtualCols...)
	conditions := slices.Clone(ts.filterCondition)
	usedVirtual := false
	for i, cond := range conditions {
		changed, failed, rewritten := expression.ColumnSubstituteImpl(exprCtx, cond, virtualSchema, replacements, true)
		if failed {
			return
		}
		usedVirtual = usedVirtual || changed
		conditions[i] = rewritten
	}
	if !usedVirtual || !expression.CanExprsPushDown(util.GetPushDownCtx(ts.SCtx()), conditions, kv.TiFlash) {
		return
	}

	schema := ts.Schema().Clone()
	columns := ExpandVirtualColumn(ts.Columns, schema, ts.Table.Columns)
	for i := len(schema.Columns) - 1; i >= 0; i-- {
		if virtualSchema.Contains(schema.Columns[i]) {
			schema.Columns = slices.Delete(schema.Columns, i, i+1)
			columns = slices.Delete(columns, i, i+1)
		}
	}
	ts.SetSchema(schema)
	ts.Columns = columns
	ts.filterCondition = conditions
}

// mppVirtualColumnExpr returns an expression that preserves the generated
// column's value and can be evaluated from stored columns.
func mppVirtualColumnExpr(ctx expression.BuildContext, col *expression.Column, version kv.MppVersion) (expression.Expression, bool) {
	expr := col.VirtualExpr
	evalCtx := ctx.GetEvalCtx()
	target, source := col.GetType(evalCtx), expr.GetType(evalCtx)
	if mysql.HasNotNullFlag(target.GetFlag()) && !mysql.HasNotNullFlag(source.GetFlag()) {
		return nil, false
	}
	if types.IsTypeInteger(target.GetType()) && target.Equal(source) {
		switch e := expr.(type) {
		case *expression.Column:
			if e.VirtualExpr == nil {
				return e.Clone(), true
			}
		case *expression.ScalarFunction:
			// A matching result type does not rule out conversions or warnings
			// inside an expression. ABS of a stored integer needs no such cast.
			if e.FuncName.L == ast.Abs {
				if input, ok := e.GetArgs()[0].(*expression.Column); ok && input.VirtualExpr == nil &&
					types.IsTypeInteger(input.GetType(evalCtx).GetType()) {
					return e.Clone(), true
				}
			}
		}
	}
	lower, ok := expr.(*expression.ScalarFunction)
	if version < kv.MppVersionV3 || !ok || lower.FuncName.L != ast.Lower {
		return nil, false
	}
	input, ok := lower.GetArgs()[0].(*expression.Column)
	if !ok || input.VirtualExpr != nil || target.GetType() != mysql.TypeBlob || target.GetFlen() <= 0 ||
		target.GetCharset() != charset.CharsetUTF8MB4 || target.GetCollate() != charset.CollationUTF8MB4 ||
		source.GetCharset() != target.GetCharset() || source.GetCollate() != target.GetCollate() ||
		mysql.HasNotNullFlag(target.GetFlag()) {
		return nil, false
	}
	castType := target.Clone()
	// In MPP v3, the generated-column flag on a CAST result field type
	// requests generated-column assignment semantics on TiFlash.
	castType.AddFlag(mysql.GeneratedColumnFlag)
	cast := expression.BuildCastFunction(ctx, lower.Clone(), castType)
	cast.SetCoercibility(col.Coercibility())
	return cast, true
}

func (ts *PhysicalTableScan) addPushedDownSelectionToMppTask(mpp *MppTask, stats *property.StatsInfo) *MppTask {
	filterCondition, rootTaskConds := SplitSelCondsWithVirtualColumn(ts.filterCondition)
	var newRootConds []expression.Expression
	filterCondition, newRootConds = expression.PushDownExprs(util.GetPushDownCtx(ts.SCtx()), filterCondition, ts.StoreType)
	mpp.rootTaskConds = append(rootTaskConds, newRootConds...)

	ts.filterCondition = filterCondition
	// Add filter condition to table plan now.
	if len(ts.filterCondition) > 0 {
		if sel := ts.buildPushedDownSelection(stats); sel != nil {
			sel.SetChildren(ts)
			mpp.p = sel
		} else {
			mpp.p = ts
		}
	}
	return mpp
}

func (ts *PhysicalTableScan) addPushedDownSelection(copTask *CopTask, stats *property.StatsInfo) {
	ts.filterCondition, copTask.rootTaskConds = SplitSelCondsWithVirtualColumn(ts.filterCondition)
	var newRootConds []expression.Expression
	ts.filterCondition, newRootConds = expression.PushDownExprs(util.GetPushDownCtx(ts.SCtx()), ts.filterCondition, ts.StoreType)
	copTask.rootTaskConds = append(copTask.rootTaskConds, newRootConds...)

	// Add filter condition to table plan now.
	if len(ts.filterCondition) > 0 {
		sel := ts.buildPushedDownSelection(stats)
		if sel == nil {
			copTask.tablePlan = ts
			return
		}
		if len(copTask.rootTaskConds) != 0 {
			selectivity, _, err := cardinality.Selectivity(ts.SCtx(), copTask.tblColHists, sel.Conditions, nil)
			if err != nil {
				logutil.BgLogger().Debug("calculate selectivity failed, use selection factor", zap.Error(err))
				selectivity = cost.SelectionFactor
			}
			sel.SetStats(ts.StatsInfo().Scale(selectivity))
		}
		sel.SetChildren(ts)
		copTask.tablePlan = sel
	}
}

func (ts *PhysicalTableScan) getScanRowSize() float64 {
	if ts.StoreType == kv.TiKV {
		return cardinality.GetTableAvgRowSize(ts.SCtx(), ts.tblColHists, ts.tblCols, ts.StoreType, true)
	}
	// If `ts.handleCol` is nil, then the schema of tableScan doesn't have handle column.
	// This logic can be ensured in column pruning.
	return cardinality.GetTableAvgRowSize(ts.SCtx(), ts.tblColHists, ts.Schema().Columns, ts.StoreType, ts.HandleCols != nil)
}

func getOriginalPhysicalTableScan(ds *logicalop.DataSource, prop *property.PhysicalProperty, path *util.AccessPath, isMatchProp bool) (*PhysicalTableScan, float64) {
	ts := PhysicalTableScan{
		Table:                                    ds.TableInfo,
		Columns:                                  slices.Clone(ds.Columns),
		TableAsName:                              ds.TableAsName,
		DBName:                                   ds.DBName,
		isPartition:                              ds.PartitionDefIdx != nil,
		physicalTableID:                          ds.PhysicalTableID,
		Ranges:                                   path.Ranges,
		AccessCondition:                          path.AccessConds,
		StoreType:                                path.StoreType,
		HandleCols:                               ds.HandleCols,
		tblCols:                                  ds.TblCols,
		tblColHists:                              ds.TblColHists,
		constColsByCond:                          path.ConstCols,
		prop:                                     prop,
		filterCondition:                          slices.Clone(path.TableFilters),
		ForcedLateMaterializationFilterColumnIDs: slices.Clone(ds.TiFlashLMFilterColumnIDs),
	}.Init(ds.SCtx(), ds.QueryBlockOffset())
	ts.SetSchema(ds.Schema().Clone())
	rowCount := path.CountAfterAccess
	// Add an arbitrary tolerance factor to account for comparison with floating point
	if (prop.ExpectedCnt + cost.ToleranceFactor) < ds.StatsInfo().RowCount {
		rowCount = cardinality.AdjustRowCountForTableScanByLimit(ds.SCtx(),
			ds.StatsInfo(), ds.TableStats, ds.StatisticTable,
			path, prop.ExpectedCnt, isMatchProp && prop.SortItems[0].Desc)
	}
	// We need NDV of columns since it may be used in cost estimation of join. Precisely speaking,
	// we should track NDV of each histogram bucket, and sum up the NDV of buckets we actually need
	// to scan, but this would only help improve accuracy of NDV for one column, for other columns,
	// we still need to assume values are uniformly distributed. For simplicity, we use uniform-assumption
	// for all columns now, as we do in `deriveStatsByFilter`.
	ts.SetStats(ds.TableStats.ScaleByExpectCnt(rowCount))
	usedStats := ds.SCtx().GetSessionVars().StmtCtx.GetUsedStatsInfo(false)
	if usedStats != nil && usedStats.GetUsedInfo(ts.physicalTableID) != nil {
		ts.usedStatsInfo = usedStats.GetUsedInfo(ts.physicalTableID)
	}
	if isMatchProp && prop.VectorProp.VectorHelper == nil {
		ts.Desc = prop.SortItems[0].Desc
		ts.KeepOrder = true
	}
	return ts, rowCount
}

func getOriginalPhysicalIndexScan(ds *logicalop.DataSource, prop *property.PhysicalProperty, path *util.AccessPath, isMatchProp bool, isSingleScan bool) *PhysicalIndexScan {
	idx := path.Index
	is := PhysicalIndexScan{
		Table:            ds.TableInfo,
		TableAsName:      ds.TableAsName,
		DBName:           ds.DBName,
		Columns:          util.CloneColInfos(ds.Columns),
		Index:            idx,
		IdxCols:          path.IdxCols,
		IdxColLens:       path.IdxColLens,
		AccessCondition:  path.AccessConds,
		Ranges:           path.Ranges,
		dataSourceSchema: ds.Schema(),
		isPartition:      ds.PartitionDefIdx != nil,
		physicalTableID:  ds.PhysicalTableID,
		tblColHists:      ds.TblColHists,
		pkIsHandleCol:    ds.GetPKIsHandleCol(),
		constColsByCond:  path.ConstCols,
		prop:             prop,
		NotAlwaysValid:   path.PartIdxCondNotAlwaysValid,
	}.Init(ds.SCtx(), ds.QueryBlockOffset())
	rowCount := path.CountAfterAccess
	is.initSchema(append(path.FullIdxCols, ds.CommonHandleCols...), !isSingleScan)

	// If (1) tidb_opt_ordering_index_selectivity_threshold is enabled (not 0)
	// and (2) there exists an index whose selectivity is smaller than or equal to the threshold,
	// and (3) there is Selection on the IndexScan, we don't use the ExpectedCnt to
	// adjust the estimated row count of the IndexScan.
	ignoreExpectedCnt := ds.SCtx().GetSessionVars().OptOrderingIdxSelThresh != 0 &&
		ds.AccessPathMinSelectivity <= ds.SCtx().GetSessionVars().OptOrderingIdxSelThresh &&
		len(path.IndexFilters)+len(path.TableFilters) > 0

	if (isMatchProp || prop.IsSortItemEmpty()) && prop.ExpectedCnt < ds.StatsInfo().RowCount && !ignoreExpectedCnt {
		rowCount = cardinality.AdjustRowCountForIndexScanByLimit(ds.SCtx(),
			ds.StatsInfo(), ds.TableStats, ds.StatisticTable,
			path, prop.ExpectedCnt, isMatchProp && prop.SortItems[0].Desc)
	}
	// ScaleByExpectCnt only allows to scale the row count smaller than the table total row count.
	// But for MV index, it's possible that the IndexRangeScan row count is larger than the table total row count.
	// Please see the Case 2 in CalcTotalSelectivityForMVIdxPath for an example.
	if idx.MVIndex && rowCount > ds.TableStats.RowCount {
		is.SetStats(ds.TableStats.Scale(rowCount / ds.TableStats.RowCount))
	} else {
		is.SetStats(ds.TableStats.ScaleByExpectCnt(rowCount))
	}
	usedStats := ds.SCtx().GetSessionVars().StmtCtx.GetUsedStatsInfo(false)
	if usedStats != nil && usedStats.GetUsedInfo(is.physicalTableID) != nil {
		is.usedStatsInfo = usedStats.GetUsedInfo(is.physicalTableID)
	}
	if prop.NeedKeepOrder() {
		is.Desc = prop.GetSortDescForKeepOrder()
		is.KeepOrder = true
	}
	return is
}

func findBestTask4LogicalCTE(lp base.LogicalPlan, prop *property.PhysicalProperty, counter *base.PlanCounterTp, pop *optimizetrace.PhysicalOptimizeOp) (t base.Task, cntPlan int64, err error) {
	p := lp.(*logicalop.LogicalCTE)
	if p.ChildLen() > 0 {
		return p.BaseLogicalPlan.FindBestTask(prop, counter, pop)
	}
	if !prop.IsSortItemEmpty() && !prop.CanAddEnforcer {
		return base.InvalidTask, 1, nil
	}
	// The physical plan has been build when derive stats.
	pcte := PhysicalCTE{SeedPlan: p.Cte.SeedPartPhysicalPlan, RecurPlan: p.Cte.RecursivePartPhysicalPlan, CTE: p.Cte, cteAsName: p.CteAsName, cteName: p.CteName}.Init(p.SCtx(), p.StatsInfo())
	pcte.SetSchema(p.Schema())
	if prop.IsFlashProp() && prop.CTEProducerStatus == property.AllCTECanMpp {
		pcte.readerReceiver = PhysicalExchangeReceiver{IsCTEReader: true}.Init(p.SCtx(), p.StatsInfo())
		if prop.MPPPartitionTp != property.AnyType {
			return base.InvalidTask, 1, nil
		}
		t = &MppTask{
			p:           pcte,
			partTp:      prop.MPPPartitionTp,
			hashCols:    prop.MPPPartitionCols,
			tblColHists: p.StatsInfo().HistColl,
		}
	} else {
		rt := &RootTask{}
		rt.SetPlan(pcte)
		rt.SetEmpty(false)
		t = rt
	}
	if prop.CanAddEnforcer {
		t = enforceProperty(prop, t, p.Plan.SCtx())
	}
	return t, 1, nil
}

func findBestTask4LogicalCTETable(lp base.LogicalPlan, prop *property.PhysicalProperty, _ *base.PlanCounterTp, _ *optimizetrace.PhysicalOptimizeOp) (t base.Task, cntPlan int64, err error) {
	p := lp.(*logicalop.LogicalCTETable)
	if !prop.IsSortItemEmpty() {
		return base.InvalidTask, 0, nil
	}

	pcteTable := PhysicalCTETable{IDForStorage: p.IDForStorage}.Init(p.SCtx(), p.StatsInfo())
	pcteTable.SetSchema(p.Schema())
	rt := &RootTask{}
	rt.SetPlan(pcteTable)
	t = rt
	return t, 1, nil
}

func appendCandidate(lp base.LogicalPlan, task base.Task, prop *property.PhysicalProperty, opt *optimizetrace.PhysicalOptimizeOp) {
	if task == nil || task.Invalid() {
		return
	}
	appendCandidate4PhysicalOptimizeOp(opt, lp, task.Plan(), prop)
}

// PushDownNot here can convert condition 'not (a != 1)' to 'a = 1'. When we build range from conds, the condition like
// 'not (a != 1)' would not be handled so we need to convert it to 'a = 1', which can be handled when building range.
func pushDownNot(ctx expression.BuildContext, conds []expression.Expression) []expression.Expression {
	for i, cond := range conds {
		conds[i] = expression.PushDownNot(ctx, cond)
	}
	return conds
}

func validateTableSamplePlan(ds *logicalop.DataSource, t base.Task, err error) error {
	if err != nil {
		return err
	}
	if ds.SampleInfo != nil && !t.Invalid() {
		if _, ok := t.Plan().(*PhysicalTableSample); !ok {
			return expression.ErrInvalidTableSample.GenWithStackByArgs("plan not supported")
		}
	}
	return nil
}
