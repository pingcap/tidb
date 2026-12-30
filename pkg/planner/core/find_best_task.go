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
	"github.com/pingcap/tidb/pkg/meta/metadef"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/cardinality"
	"github.com/pingcap/tidb/pkg/planner/cascades/impl"
	"github.com/pingcap/tidb/pkg/planner/cascades/memo"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/cost"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/planner/core/rule"
	"github.com/pingcap/tidb/pkg/planner/funcdep"
	"github.com/pingcap/tidb/pkg/planner/planctx"
	"github.com/pingcap/tidb/pkg/planner/property"
	"github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/planner/util/costusage"
	"github.com/pingcap/tidb/pkg/planner/util/fixcontrol"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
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
	sliceutil "github.com/pingcap/tidb/pkg/util/slice"
	"github.com/pingcap/tipb/go-tipb"
	"go.uber.org/zap"
)

func prepareIterationDownElems(super base.LogicalPlan) (*memo.GroupExpression, *logicalop.BaseLogicalPlan, int, iterFunc, base.LogicalPlan) {
	// get the possible group expression and logical operator from common lp pointer.
	ge, self := getGEAndSelf(super)
	childLen := len(self.Children())
	iterObj := self.GetBaseLogicalPlan()
	iterFunc := iteratePhysicalPlan4BaseLogical
	if _, ok := self.(*logicalop.LogicalSequence); ok {
		iterFunc = iterateChildPlan4LogicalSequence
	}
	if ge != nil {
		iterObj = ge
		childLen = len(ge.Inputs)
		iterFunc = iteratePhysicalPlan4GroupExpression
		if _, ok := self.(*logicalop.LogicalSequence); ok {
			iterFunc = iterateChildPlan4LogicalSequenceGE
		}
	}
	return ge, self.GetBaseLogicalPlan().(*logicalop.BaseLogicalPlan), childLen, iterFunc, iterObj
}

type enumerateState struct {
	topNCopExist  bool
	limitCopExist bool
}

func buildPhysPlanPartInfo(ds *logicalop.DataSource) *physicalop.PhysPlanPartInfo {
	// ColumnNames is only read by partition pruning. Reconstructing it allocates
	// one FieldName per table column, and this runs for every access path turned
	// into a task, which is costly for wide tables. Skip it for non-partitioned
	// tables.
	if ds.TableInfo.GetPartitionInfo() == nil {
		return &physicalop.PhysPlanPartInfo{
			PruningConds:   ds.AllConds,
			PartitionNames: ds.PartitionNames,
			Columns:        ds.TblCols,
		}
	}
	columnNames, err := rule.ReconstructTableColNames(ds)
	if err != nil {
		// Keep planning resilient. If reconstructing names fails, fall back to output
		// names to avoid aborting optimization.
		columnNames = ds.OutputNames()
	}
	return &physicalop.PhysPlanPartInfo{
		PruningConds:   ds.AllConds,
		PartitionNames: ds.PartitionNames,
		Columns:        ds.TblCols,
		ColumnNames:    columnNames,
	}
}

// The reason the physical plan is a slice of slices is to allow preferring a specific type of plan within a slice,
// while still performing cost comparison between slices.
// There are three types of task in the following code: hintTask, normalPreferTask, and normalIterTask.
// The purpose of hintTask is to always have the highest priority, both **within and across slices**,
// meaning it will always be chosen if available, regardless of cost comparison.
// For non-hint tasks, i.e., normalIterTask and normalPreferTask, normalPreferTask has the highest priority **within** a slice.
// normalIterTask has the lowest priority and always depends on cost comparison to choose the least expensive task.
func enumeratePhysicalPlans4Task(
	super base.LogicalPlan,
	physicalPlansSlice [][]base.PhysicalPlan,
	prop *property.PhysicalProperty,
	addEnforcer bool,
) (base.Task, bool, error) {
	if len(physicalPlansSlice) == 0 {
		return base.InvalidTask, false, nil
	}

	var normalTask, hintTask = base.InvalidTask, base.InvalidTask
	for _, ops := range physicalPlansSlice {
		if len(ops) == 0 {
			continue
		}
		curTask, curHintCanWork, curErr := enumeratePhysicalPlans4TaskHelper(super, ops, prop, addEnforcer)
		if curErr != nil {
			return nil, false, curErr
		}

		if curHintCanWork {
			if hintTask.Invalid() {
				hintTask = curTask
			} else if curIsBetter, err := compareTaskCost(curTask, hintTask); err != nil {
				return nil, false, err
			} else if curIsBetter {
				hintTask = curTask
			}
		} else {
			if normalTask.Invalid() {
				normalTask = curTask
			} else if curIsBetter, err := compareTaskCost(curTask, normalTask); err != nil {
				return nil, false, err
			} else if curIsBetter {
				normalTask = curTask
			}
		}
	}
	if !hintTask.Invalid() {
		return hintTask, true, nil
	}
	return normalTask, false, nil
}

func enumeratePhysicalPlans4TaskHelper(
	super base.LogicalPlan,
	physicalPlans []base.PhysicalPlan,
	prop *property.PhysicalProperty,
	addEnforcer bool,
) (base.Task, bool, error) {
	var err error
	var normalIterTask, normalPreferTask, hintTask = base.InvalidTask, base.InvalidTask, base.InvalidTask
	initState := &enumerateState{}
	_, baseLP, childLen, iteration, iterObj := prepareIterationDownElems(super)
	childTasks := make([]base.Task, 0, childLen)
	var fd *funcdep.FDSet
	if addEnforcer && len(physicalPlans) != 0 {
		switch logicalPlan := baseLP.Self().(type) {
		case *logicalop.LogicalJoin, *logicalop.LogicalAggregation:
			// TODO(hawkingrei): FD should be maintained as logical prop instead of constructing it in physical phase
			fd = logicalPlan.ExtractFD()
		}
	}

	for _, pp := range physicalPlans {
		childTasks, err = iteration(iterObj, pp, childTasks, prop)
		if err != nil {
			return nil, false, err
		}

		// This check makes sure that there is no invalid child task.
		if len(childTasks) != childLen {
			continue
		}

		// Combine the best child tasks with parent physical plan.
		curTask := pp.Attach2Task(childTasks...)
		if curTask.Invalid() {
			continue
		}

		// An optimal task could not satisfy the property, so it should be converted here.
		if _, ok := curTask.(*physicalop.RootTask); !ok && prop.TaskTp == property.RootTaskType {
			curTask = curTask.ConvertToRootTask(baseLP.SCtx())
		}

		// we need to check the hint is applicable before enforcing the property. otherwise
		// what we get is Sort ot Exchanger kind of operators.
		// todo: extend applyLogicalJoinHint to be a normal logicalOperator's interface to handle the hint related stuff.
		hintApplicable := applyLogicalHintVarEigen(baseLP.Self(), pp, childTasks, curTask)

		// Enforce curTask property
		if addEnforcer {
			curTask = physicalop.EnforceProperty(prop, curTask, baseLP.Plan.SCtx(), fd)
		}

		// Optimize by shuffle executor to running in parallel manner.
		// A removed nominal sort still requires its child's order, even when its
		// own parent has no ordering requirement. Do not shuffle that child again.
		_, isNominalSort := pp.(*physicalop.NominalSort)
		if _, isMpp := curTask.(*physicalop.MppTask); !isMpp && !isNominalSort && prop.IsSortItemEmpty() {
			// Currently, we do not regard shuffled plan as a new plan.
			curTask = optimizeByShuffle(curTask, baseLP.Plan.SCtx())
		}

		if hintApplicable {
			if hintTask.Invalid() {
				hintTask = curTask
			} else if curIsBetter, err := compareTaskCost(curTask, hintTask); err != nil {
				return nil, false, err
			} else if curIsBetter {
				hintTask = curTask
			}
		}

		if hintTask.Invalid() && hasNormalPreferTask(baseLP.Self(), initState, pp, childTasks) {
			if normalPreferTask.Invalid() {
				normalPreferTask = curTask
			} else if curIsBetter, err := compareTaskCost(curTask, normalPreferTask); err != nil {
				return nil, false, err
			} else if curIsBetter {
				normalPreferTask = curTask
			}
		}

		if hintTask.Invalid() && normalPreferTask.Invalid() {
			if normalIterTask.Invalid() {
				normalIterTask = curTask
			} else if curIsBetter, err := compareTaskCost(curTask, normalIterTask); err != nil {
				return nil, false, err
			} else if curIsBetter {
				normalIterTask = curTask
			}
		}
	}

	returnedTask := base.InvalidTask
	var hintCanWork bool
	if !hintTask.Invalid() {
		returnedTask = hintTask
		hintCanWork = true
	} else if !normalPreferTask.Invalid() {
		returnedTask = normalPreferTask
	} else if !normalIterTask.Invalid() {
		returnedTask = normalIterTask
	}

	if !hintCanWork && returnedTask != nil && !returnedTask.Invalid() {
		// It means there is no hint or hint is not applicable.
		// So record hint warning if necessary.
		if warn := recordWarnings(baseLP.Self(), prop, addEnforcer); warn != nil {
			returnedTask.AppendWarning(warn)
		}
	}
	return returnedTask, hintCanWork, nil
}

// TODO: remove the taskTypeSatisfied function, it is only used to check the task type in the root, cop, mpp task.
func taskTypeSatisfied(propRequired *property.PhysicalProperty, childTask base.Task) bool {
	// check the root, cop, mpp task type matched the required property.
	if childTask == nil || propRequired == nil {
		// Some callers defer building a concrete child task until later, so treat the
		// requirement as satisfied here and let the follow-up logic decide.
		return true
	}
	_, isRoot := childTask.(*physicalop.RootTask)
	_, isCop := childTask.(*physicalop.CopTask)
	_, isMpp := childTask.(*physicalop.MppTask)
	switch propRequired.TaskTp {
	case property.RootTaskType:
		// If the required property is root task type, root, cop, and mpp task are all satisfied.
		return isRoot || isCop || isMpp
	case property.CopSingleReadTaskType, property.CopMultiReadTaskType:
		return isCop
	case property.MppTaskType:
		return isMpp
	default:
		// shouldn't be here
		return false
	}
}

// iteratePhysicalPlan4GroupExpression is used to pin current picked physical plan and try to physicalize all its children.
func iteratePhysicalPlan4GroupExpression(
	geLP base.LogicalPlan,
	selfPhysicalPlan base.PhysicalPlan,
	childTasks []base.Task,
	_ *property.PhysicalProperty,
) ([]base.Task, error) {
	ge := geLP.(*memo.GroupExpression)
	// Find the best child tasks firstly.
	childTasks = childTasks[:0]
	for j, childG := range ge.Inputs {
		childProp := selfPhysicalPlan.GetChildReqProps(j)
		childTask, err := impl.ImplementGroupAndCost(childG, childProp, math.MaxFloat64)
		if err != nil {
			return nil, err
		}
		if !taskTypeSatisfied(childProp, childTask) {
			// If the task type is not satisfied, we should skip this plan.
			return nil, nil
		}
		if childTask != nil && childTask.Invalid() {
			return nil, nil
		}
		childTasks = append(childTasks, childTask)
	}

	// This check makes sure that there is no invalid child task.
	if len(childTasks) != len(ge.Inputs) {
		return nil, nil
	}
	return childTasks, nil
}

type iterFunc func(
	baseLP base.LogicalPlan,
	selfPhysicalPlan base.PhysicalPlan,
	childTasks []base.Task,
	_ *property.PhysicalProperty,
) ([]base.Task, error)

// iteratePhysicalPlan4BaseLogical is used to iterate the physical plan and get all child tasks.
func iteratePhysicalPlan4BaseLogical(
	baseLP base.LogicalPlan,
	selfPhysicalPlan base.PhysicalPlan,
	childTasks []base.Task,
	_ *property.PhysicalProperty,
) ([]base.Task, error) {
	p := baseLP.(*logicalop.BaseLogicalPlan)
	// Find best child tasks firstly.
	childTasks = childTasks[:0]
	for j, child := range p.Children() {
		childProp := selfPhysicalPlan.GetChildReqProps(j)
		childTask, err := physicalop.FindBestTask(child, childProp)
		if err != nil {
			return nil, err
		}
		if !taskTypeSatisfied(childProp, childTask) {
			// If the task type is not satisfied, we should skip this plan.
			return nil, nil
		}
		if childTask != nil && childTask.Invalid() {
			return nil, nil
		}
		childTasks = append(childTasks, childTask)
	}

	// This check makes sure that there is no invalid child task.
	if len(childTasks) != p.ChildLen() {
		return nil, nil
	}
	return childTasks, nil
}

// iterateChildPlan4LogicalSequenceGE does the special part for sequence. We need to iterate its child one by one to check whether the former child is a valid plan and then go to the nex
func iterateChildPlan4LogicalSequenceGE(
	geLP base.LogicalPlan,
	selfPhysicalPlan base.PhysicalPlan,
	childTasks []base.Task,
	prop *property.PhysicalProperty,
) ([]base.Task, error) {
	ge := geLP.(*memo.GroupExpression)
	// Find best child tasks firstly.
	childTasks = childTasks[:0]
	lastIdx := len(ge.Inputs) - 1
	for j := range lastIdx {
		childG := ge.Inputs[j]
		childProp := selfPhysicalPlan.GetChildReqProps(j)
		childTask, err := impl.ImplementGroupAndCost(childG, childProp, math.MaxFloat64)
		if err != nil {
			return nil, err
		}
		if !taskTypeSatisfied(childProp, childTask) {
			// If the task type is not satisfied, we should skip this plan.
			return nil, nil
		}
		if childTask != nil && childTask.Invalid() {
			return nil, nil
		}
		_, isMpp := childTask.(*physicalop.MppTask)
		if !isMpp && prop.IsFlashProp() {
			break
		}
		childTasks = append(childTasks, childTask)
	}
	// This check makes sure that there is no invalid child task.
	if len(childTasks) != len(ge.Inputs)-1 {
		return nil, nil
	}

	lastChildProp := selfPhysicalPlan.GetChildReqProps(lastIdx).CloneEssentialFields()
	if lastChildProp.IsFlashProp() {
		lastChildProp.CTEProducerStatus = property.AllCTECanMpp
	}
	lastChildG := ge.Inputs[lastIdx]
	lastChildTask, err := impl.ImplementGroupAndCost(lastChildG, lastChildProp, math.MaxFloat64)
	if err != nil {
		return nil, err
	}
	if lastChildTask != nil && lastChildTask.Invalid() {
		return nil, nil
	}

	if _, ok := lastChildTask.(*physicalop.MppTask); !ok && lastChildProp.CTEProducerStatus == property.AllCTECanMpp {
		return nil, nil
	}

	childTasks = append(childTasks, lastChildTask)
	return childTasks, nil
}

// iterateChildPlan4LogicalSequence does the special part for sequence. We need to iterate its child one by one to check whether the former child is a valid plan and then go to the nex
func iterateChildPlan4LogicalSequence(
	baseLP base.LogicalPlan,
	selfPhysicalPlan base.PhysicalPlan,
	childTasks []base.Task,
	prop *property.PhysicalProperty,
) ([]base.Task, error) {
	p := baseLP.(*logicalop.BaseLogicalPlan)
	// Find best child tasks firstly.
	childTasks = childTasks[:0]
	lastIdx := p.ChildLen() - 1
	for j := range lastIdx {
		child := p.Children()[j]
		childProp := selfPhysicalPlan.GetChildReqProps(j)
		childTask, err := physicalop.FindBestTask(child, childProp)
		if err != nil {
			return nil, err
		}
		if !taskTypeSatisfied(childProp, childTask) {
			// If the task type is not satisfied, we should skip this plan.
			return nil, nil
		}
		if childTask != nil && childTask.Invalid() {
			return nil, nil
		}
		_, isMpp := childTask.(*physicalop.MppTask)
		if !isMpp && prop.IsFlashProp() {
			break
		}
		childTasks = append(childTasks, childTask)
	}
	// This check makes sure that there is no invalid child task.
	if len(childTasks) != p.ChildLen()-1 {
		return nil, nil
	}

	lastChildProp := selfPhysicalPlan.GetChildReqProps(lastIdx).CloneEssentialFields()
	if lastChildProp.IsFlashProp() {
		lastChildProp.CTEProducerStatus = property.AllCTECanMpp
	}
	lastChildTask, err := physicalop.FindBestTask(p.Children()[lastIdx], lastChildProp)
	if err != nil {
		return nil, err
	}
	if lastChildTask != nil && lastChildTask.Invalid() {
		return nil, nil
	}

	if _, ok := lastChildTask.(*physicalop.MppTask); !ok && lastChildProp.CTEProducerStatus == property.AllCTECanMpp {
		return nil, nil
	}

	childTasks = append(childTasks, lastChildTask)
	return childTasks, nil
}

// compareTaskCost compares cost of curTask and bestTask and returns whether curTask's cost is smaller than bestTask's.
func compareTaskCost(curTask, bestTask base.Task) (curIsBetter bool, err error) {
	curCost, curInvalid, err := getTaskPlanCost(curTask)
	if err != nil {
		return false, err
	}
	bestCost, bestInvalid, err := getTaskPlanCost(bestTask)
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
// The second returned value indicates whether this task is valid.
func getTaskPlanCost(t base.Task) (float64, bool, error) {
	if t.Invalid() {
		return math.MaxFloat64, true, nil
	}

	// use the new cost interface
	var (
		taskType         property.TaskType
		indexPartialCost float64
	)
	switch t.(type) {
	case *physicalop.RootTask:
		taskType = property.RootTaskType
	case *physicalop.CopTask: // no need to know whether the task is single-read or double-read, so both CopSingleReadTaskType and CopDoubleReadTaskType are OK
		cop := t.(*physicalop.CopTask)
		if cop.IndexPlan != nil && cop.TablePlan != nil { // handle IndexLookup specially
			taskType = property.CopMultiReadTaskType
			// keep compatible with the old cost interface, for CopMultiReadTask, the cost is idxCost + tblCost.
			if !cop.IndexPlanFinished { // only consider index cost in this case
				idxCost, err := getPlanCost(cop.IndexPlan, taskType, costusage.NewDefaultPlanCostOption())
				return idxCost, false, err
			}
			// consider both sides
			idxCost, err := getPlanCost(cop.IndexPlan, taskType, costusage.NewDefaultPlanCostOption())
			if err != nil {
				return 0, false, err
			}
			tblCost, err := getPlanCost(cop.TablePlan, taskType, costusage.NewDefaultPlanCostOption())
			if err != nil {
				return 0, false, err
			}
			return idxCost + tblCost, false, nil
		}

		taskType = property.CopSingleReadTaskType

		// TiFlash can run cop task as well, check whether this cop task will run on TiKV or TiFlash.
		if cop.TablePlan != nil {
			leafNode := cop.TablePlan
			for len(leafNode.Children()) > 0 {
				leafNode = leafNode.Children()[0]
			}
			if tblScan, isScan := leafNode.(*physicalop.PhysicalTableScan); isScan && tblScan.StoreType == kv.TiFlash {
				taskType = property.MppTaskType
			}
		}

		// Detail reason ref about comment in function `convertToIndexMergeScan`
		// for cop task with {indexPlan=nil, tablePlan=xxx, idxMergePartPlans=[x,x,x], indexPlanFinished=true} we should
		// plus the partial index plan cost into the final cost. Because t.plan() the below code used only calculate the
		// cost about table plan.
		if cop.IndexPlanFinished && len(cop.IdxMergePartPlans) != 0 {
			for _, partialScan := range cop.IdxMergePartPlans {
				partialCost, err := getPlanCost(partialScan, taskType, costusage.NewDefaultPlanCostOption())
				if err != nil {
					return 0, false, err
				}
				indexPartialCost += partialCost
			}
		}
	case *physicalop.MppTask:
		taskType = property.MppTaskType
	default:
		return 0, false, errors.New("unknown task type")
	}
	if t.Plan() == nil {
		// It's a very special case for index merge case.
		// t.plan() == nil in index merge COP case, it means indexPlanFinished is false in other words.
		cost := 0.0
		copTsk := t.(*physicalop.CopTask)
		for _, partialScan := range copTsk.IdxMergePartPlans {
			partialCost, err := getPlanCost(partialScan, taskType, costusage.NewDefaultPlanCostOption())
			if err != nil {
				return 0, false, err
			}
			cost += partialCost
		}
		return cost, false, nil
	}
	cost, err := getPlanCost(t.Plan(), taskType, costusage.NewDefaultPlanCostOption())
	return cost + indexPartialCost, false, err
}

// get the possible group expression and logical operator from common super pointer.
func getGEAndSelf(super base.LogicalPlan) (ge *memo.GroupExpression, self base.LogicalPlan) {
	switch x := super.(type) {
	case *logicalop.BaseLogicalPlan:
		// previously, wrapped BaseLogicalPlan serve as the common part, so we need to use self()
		// to downcast as the every specific logical operator.
		self = x.Self()
	case *memo.GroupExpression:
		// currently, since GroupExpression wrap a LogicalPlan as its first field, we GE itself is
		// naturally can be referred as a LogicalPlan, and we need to use GetWrappedLogicalPlan to
		// get the specific logical operator inside.
		ge = x
		self = ge.GetWrappedLogicalPlan()
	default:
		// x itself must be a specific logical operator.
		self = x
	}
	return ge, self
}

// findBestTask is key workflow that drive logic plan tree to generate optimal physical ones.
// The logic inside it is mainly about physical plan numeration and task encapsulation, it should
// be defined in core pkg, and be called by logic plan in their logic interface implementation.
func findBestTask(super base.LogicalPlan, prop *property.PhysicalProperty) (bestTask base.Task, err error) {
	// get the possible group expression and logical operator from common lp pointer.
	ge, self := getGEAndSelf(super)
	p := self.GetBaseLogicalPlan().(*logicalop.BaseLogicalPlan)
	// If p is an inner plan in an IndexJoin, the IndexJoin will generate an inner plan by itself,
	// and set inner child prop nil, so here we do nothing.
	if prop == nil {
		return nil, nil
	}
	// Look up the task with this prop in the task map.
	// It's used to reduce double counting.
	// only get the physical cache from logicalOp under volcano mode.
	if ge == nil {
		bestTask = p.GetTask(prop)
		if bestTask != nil {
			return bestTask, nil
		}
	}
	// if prop is require an index join's probe side, check the inner pattern admission here.
	if prop.IndexJoinProp != nil {
		pass := admitIndexJoinInnerChildPattern(self, prop.IndexJoinProp)
		if !pass {
			// even enforce hint can not work with this.
			return base.InvalidTask, nil
		}
	}
	if !checkOpSelfSatisfyPropTaskTypeRequirement(p.Self(), prop) {
		// Currently all plan cannot totally push down to TiKV.
		p.StoreTask(prop, base.InvalidTask)
		return base.InvalidTask, nil
	}

	canAddEnforcer := prop.CanAddEnforcer

	if prop.TaskTp != property.RootTaskType && !prop.IsFlashProp() && prop.SkipScanInfo == nil {
		// Currently all plan cannot totally push down to TiKV.
		// only save the physical to logicalOp under volcano mode.
		if ge == nil {
			p.StoreTask(prop, base.InvalidTask)
		}
		return base.InvalidTask, nil
	}

	// prop should be read only because its cached hashcode might be not consistent
	// when it is changed. So we clone a new one for the temporary changes.
	newProp := prop.CloneEssentialFields()
	// Enumeration still uses the same request and needs its scan constraints.
	newProp.IndexJoinProp = prop.IndexJoinProp
	newProp.SkipScanInfo = prop.SkipScanInfo
	var plansFitsProp, plansNeedEnforce [][]base.PhysicalPlan
	var hintWorksWithProp bool
	// Maybe the plan can satisfy the required property,
	// so we try to get the task without the enforced sort first.
	exhaustObj := self
	if ge != nil {
		exhaustObj = ge
	}
	if newProp.HasNullsHigh() && !canPassNullsHighProp(self) {
		// Only a DataSource can provide NULLs-high order without a Sort, through
		// the operators that canPassNullsHighProp allows in between.
		hintWorksWithProp = true
	} else {
		// make sure call ExhaustPhysicalPlans over GE or Self, rather than the BaseLogicalPlan.
		plansFitsProp, hintWorksWithProp, err = exhaustPhysicalPlans(exhaustObj, newProp)
		if err != nil {
			return nil, err
		}
	}
	if !hintWorksWithProp && !newProp.IsSortItemEmpty() && newProp.IndexJoinProp == nil && newProp.SkipScanInfo == nil {
		// If there is a hint in the plan and the hint cannot satisfy the property,
		// we enforce this property and try to generate the PhysicalPlan again to
		// make sure the hint can work.
		// Since index join hint can only be known as worked or not after physic implementation,
		// once indexJoinProp is not nil, it means it can not be enforced.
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
		plansNeedEnforce, hintCanWork, err = exhaustPhysicalPlans(self, newProp)
		if err != nil {
			return nil, err
		}
		// since index join hint can only be known as worked or not after physic implementation.
		// it means hintCanWork and hintWorksWithProp is not determined here. if we try to eliminate
		// some physical alternatives here like clean plansFitsProp or plansNeedEnforce we need to
		// guarantee that no index join is conclude in the both.
		//
		// so we need to check the plansFitsProp or plansNeedEnforce both to find the low-cost and
		// hint applicable plan.
		if !enumerationContainIndexJoin(plansFitsProp) && !enumerationContainIndexJoin(plansNeedEnforce) {
			if hintCanWork && !hintWorksWithProp {
				// If the hint can work with the empty property, but cannot work with
				// the required property, we give up `plansFitProp` to make sure the hint
				// can work.
				plansFitsProp = nil
			}
			if !hintCanWork && !hintWorksWithProp && !prop.CanAddEnforcer {
				// If the original property is not enforced and hint cannot
				// work anyway, we give up `plansNeedEnforce` for efficiency.
				//
				// Once we empty the sort item here, more index join candidates can be
				// enumerated and a hint may only become applicable after the full inner
				// plan tree is built, so keep the enforced branch in that case.
				plansNeedEnforce = nil
			}
		}
		newProp = prop
	}
	var prefer bool
	var curTask base.Task
	if bestTask, prefer, err = enumeratePhysicalPlans4Task(super, plansFitsProp, newProp, false); err != nil {
		return nil, err
	}
	if bestTask != nil && !bestTask.Invalid() && prefer {
		goto END
	}

	curTask, prefer, err = enumeratePhysicalPlans4Task(super, plansNeedEnforce, newProp, true)
	if err != nil {
		return nil, err
	}
	// preferred valid one should have it priority.
	if curTask != nil && !curTask.Invalid() && prefer {
		bestTask = curTask
		goto END
	}
	if curIsBetter, err := compareTaskCost(curTask, bestTask); err != nil {
		return nil, err
	} else if curIsBetter {
		bestTask = curTask
	}

END:
	// only save the physical to logicalOp under volcano mode.
	if ge == nil {
		p.StoreTask(prop, bestTask)
	}
	return bestTask, nil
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
				dual := physicalop.PhysicalTableDual{}.Init(ds.SCtx(), ds.StatsInfo(), ds.QueryBlockOffset())
				dual.SetSchema(ds.Schema())
				rt := &physicalop.RootTask{}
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
	// Keep this property-specific mapping off the shared AccessPath.
	matchedSortCols []*expression.Column
	// partialOrderMatch records the partial order match result for TopN optimization.
	// When the matched is true, it means this path can provide partial order using prefix index.
	partialOrderMatchResult property.PartialOrderMatchResult // Result of matching partial order property
	// matchWithAdvisorySortItems indicates the property matching used SortItemsHints
	// (i.e. noSortItem && len(prop.SortItemsHints) > 0). Only relevant for IndexMerge.
	matchWithAdvisorySortItems bool
	// partialPathMatchResults stores each partial path's matchProperty result.
	// Length equals len(path.PartialIndexPaths). Only set for IndexMerge paths.
	partialPathMatchResults      []indexMergePathMatch
	indexJoinCols                int     // how many index columns are used in access conditions in this IndexJoin.
	indexJoinRangeCount          int     // number of constructed lookup ranges per outer row, zero for ordinary access paths.
	countAfterAccess4IndexJoin   float64 // adjusted CountAfterAccess used only by index join candidate comparison.
	countAfterAccess4IndexJoinOK bool    // whether countAfterAccess4IndexJoin is stable enough for skyline pruning.
	isFullRange                  bool    // cached result of whether this path covers the full scan range.
	eqOrInCount                  int     // cached result of equalPredicateCount().
	// A positive prefix count marks a Skip Scan candidate. The NDV estimates the number of representatives to scan.
	skipScanPrefixColumnCount int
	skipScanNDV               float64
	skipScanHinted            bool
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

func (c *candidatePath) getCountAfterAccess4SkylinePruning() (float64, bool) {
	if c.skipScanPrefixColumnCount > 0 {
		return c.skipScanNDV, true
	}
	if c.indexJoinCols > 0 {
		if !c.countAfterAccess4IndexJoinOK {
			return 0, false
		}
		return c.countAfterAccess4IndexJoin, true
	}
	return c.path.CountAfterAccess, true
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
	// riskResult: comparison result of risk factor (1=LHS better, -1=RHS better, 0=equal)
	riskResult, _ := compareRiskRatio(lhs, rhs)
	// eqOrInResult: comparison result of equal/IN predicate coverage (1=LHS better, -1=RHS better, 0=equal)
	sctx.GetSessionVars().RecordRelevantOptVar(vardef.TiDBOptRangeMaxCount)
	eqOrInResult := compareEqOrIn(lhs, rhs, sctx.GetSessionVars().RangeMaxCount)

	// predicateResult is separated out. An index may "win" because it has a better
	// accessResult - but that access has high risk.
	// accessResult does not differentiate between range or equal/IN predicates.
	// Summing these 3 metrics ensures that a "high risk" index wont win ONLY on
	// accessResult. The high risk will negate that accessResult with erOrIn being the
	// tiebreaker or equalizer.
	predicateResult := accessResult + riskResult + eqOrInResult

	// totalSum is the aggregate score of all comparison metrics
	totalSum := accessResult + scanResult + matchResult + globalResult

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
	// For IndexJoin inner candidates, CountAfterAccess is safe for this strong skyline pruning rule only
	// when the unaccounted runtime join key has stable NDV. Otherwise skip this empirical row-count rule
	// and let the later IndexJoin-specific NDV/cost comparison decide. Normal DataSource candidates still
	// use the original AccessPath.CountAfterAccess, so their behavior here is unchanged.
	if lhsCountAfterAccessOK && rhsCountAfterAccessOK &&
		lhsCountAfterAccess > 100 && rhsCountAfterAccess > 100 && // to prevent some extreme cases, e.g. 0.01 : 10
		len(lhs.path.PartialIndexPaths) == 0 && len(rhs.path.PartialIndexPaths) == 0 && // not IndexMerge since its row count estimation is not accurate enough
		prop.ExpectedCnt == math.MaxFloat64 { // Limit may affect access row count
		threshold := float64(fixcontrol.GetIntWithDefault(sctx.GetSessionVars().OptimizerFixControl, fixcontrol.Fix45132, 1000))
		sctx.GetSessionVars().RecordRelevantOptFix(fixcontrol.Fix45132, "1000")
		if threshold > 0 { // set it to 0 to disable this rule
			// corrResult is included to ensure we don't preference to a higher risk plan given that
			// this rule does not check the other criteria included below.
			if lhsCountAfterAccess/rhsCountAfterAccess > threshold && riskResult <= 0 {
				return -1, rhsPseudo // right wins - also return whether it has statistics (pseudo) or not
			}
			if rhsCountAfterAccess/lhsCountAfterAccess > threshold && riskResult >= 0 {
				return 1, lhsPseudo // left wins - also return whether it has statistics (pseudo) or not
			}
		}
	}

	leftDidNotLose := predicateResult >= 0 && scanResult >= 0 && matchResult >= 0 && globalResult >= 0
	rightDidNotLose := predicateResult <= 0 && scanResult <= 0 && matchResult <= 0 && globalResult <= 0
	if !comparable1 || !comparable2 {
		// These aren't comparable - meaning that they have different combinations of columns in
		// the access conditions or filters.
		// One or more predicates could carry high risk - so we want to compare that risk and other
		// metrics to see if we can determine a clear winner.
		// The 2 key metrics here are riskResult and predicateResult.
		// - riskResult tells us which candidate has lower risk
		// - predicateResult already includes risk - we need ">1" or "<-1" to counteract the risk factor.
		// "DidNotLose" and totalSum are also factored in to ensure that the winner is better overall."
		if riskResult > 0 && leftDidNotLose && totalSum >= 0 && predicateResult > 1 {
			return 1, lhsPseudo // left wins - also return whether it has statistics (pseudo) or not
		}
		if riskResult < 0 && rightDidNotLose && totalSum <= 0 && predicateResult < -1 {
			return -1, rhsPseudo // right wins - also return whether it has statistics (pseudo) or not
		}
		return 0, false // No winner (0). Do not return the pseudo result
	}
	// leftDidNotLose, but one of the metrics is a win
	if leftDidNotLose && totalSum > 0 {
		return 1, lhsPseudo // left wins - also return whether it has statistics (pseudo) or not
	}
	// rightDidNotLose, but one of the metrics is a win
	if rightDidNotLose && totalSum < 0 {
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

func (c *candidatePath) exceedsRangeMaxCount(maxCount int64) bool {
	count := len(c.path.Ranges)
	if c.indexJoinRangeCount > 0 {
		// The DataSource ranges do not include access conditions supplied by the outer row.
		count = c.indexJoinRangeCount
	}
	return maxCount > 0 && int64(count) > maxCount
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
	if c.exceedsRangeMaxCount(rangeMaxCount) {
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
		if lhs.exceedsRangeMaxCount(rangeMaxCount) {
			return 0
		}
		return 1
	}
	if lhs.eqOrInCount < rhs.eqOrInCount {
		if rhs.exceedsRangeMaxCount(rangeMaxCount) {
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

// matchProperty also returns the index columns satisfying SortItems, in sort-item order.
// Failed matches and the special vector/int-handle paths return no column mapping.
func matchProperty(ds *logicalop.DataSource, path *util.AccessPath, prop *property.PhysicalProperty) (property.PhysicalPropMatchResult, []*expression.Column) {
	// Range groups belong to the property being matched. Clear any groups
	// left by a previous match before checking this property.
	path.GroupedRanges = nil
	path.GroupByColIdxs = nil
	path.NullsHighColIdxs = nil

	if path.FTSQueryInfo != nil {
		return property.PropNotMatched, nil
	}
	if ds.Table.Type().IsClusterTable() && !prop.IsSortItemEmpty() {
		// TableScan with cluster table can't keep order.
		return property.PropNotMatched, nil
	}
	if prop.VectorProp.VSInfo != nil && path.Index != nil && path.Index.VectorInfo != nil {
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

	// Match SortItems physical property.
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
			if idxColLens[colIdx] == types.UnspecifiedLength &&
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
		if prop.SkipScanInfo != nil {
			return property.PropNotMatched, nil
		}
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
// Unlike matchProperty, this function allows prefix index to match ORDER BY columns.
// partialOrderInfo being non-nil indicates that partial order optimization is enabled.
// The current implementation primarily supports cases where
// the index can **completely match** the **prefix** of the order by column.
// Case 1: Prefix index INDEX idx(col(N)) matches ORDER BY col
// For example:
//
//	query: order by a, b
//	index: a(10)
//	index: a, b(10)
//
// On success, this function will return `PartialOrderMatchResult.Matched`= true, `PartialOrderMatchResult.PrefixCol` and `PartialOrderMatchResult.PrefixLen`.
// Otherwise it returns false and not initialize `PrefixCol and PrefixLen`.
// TODO
// Case 2: Composite index INDEX idx(a, b) matches ORDER BY a, b, c (index provides order for a, b)
// In fact, there is a Case3 that can also be supported, but it will not be explained in detail here.
// Please refer to the design document for details.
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

	// Case 1: Prefix index INDEX idx(col(N)) matches ORDER BY col
	// Check if index columns can match ORDER BY columns (allowing prefix index)
	//
	// NOTE: We use path.Index.Columns to get the actual index definition columns count,
	// because path.FullIdxCols may include additional handle columns (e.g., primary key `id`)
	// appended for non-unique indexes on tables with PKIsHandle.
	// For example, for `index idx_name_prefix (name(10))` on a table with `id int primary key`,
	// path.FullIdxCols = [name, id] but path.Index.Columns only contains [name].
	// We should only consider the actual index definition columns for partial order matching.
	indexColCount := len(path.Index.Columns)

	// Constraint 0: The full idx cols length must >= all the index definition columns length, no matter column is pruned or not
	// Theoretically, the preceding function logic ”IndexInfo2FullCols“ can guarantee that this constraint will always hold.
	// Therefore, this is merely a defensive check to prevent the array from going out of bounds in the subsequent for loop.
	if len(path.FullIdxCols) < indexColCount || len(path.FullIdxColLens) < indexColCount {
		return emptyResult
	}

	// Constraint 1: The number of index definition columns must be <= the number of ORDER BY columns
	if indexColCount > len(sortItems) {
		return emptyResult
	}
	// Constraint 2: The last column of the index definition must be a prefix column
	lastIdxColLen := path.Index.Columns[indexColCount-1].Length
	if lastIdxColLen == types.UnspecifiedLength {
		// The last column is not a prefix column, skip this index
		return emptyResult
	}
	// Extract ORDER BY columns
	orderByCols := make([]*expression.Column, 0, len(sortItems))
	for _, item := range sortItems {
		orderByCols = append(orderByCols, item.Col)
	}

	// Only iterate over the actual index definition columns, not the appended handle columns
	for i := range indexColCount {
		idxCol := path.FullIdxCols[i]
		if idxCol == nil {
			return emptyResult
		}
		// check if the same column
		if !orderByCols[i].EqualColumn(idxCol) {
			return emptyResult
		}

		// meet prefix index column, match termination
		if path.FullIdxColLens[i] != types.UnspecifiedLength {
			// If we meet a prefix column but it's not the last index definition column, it's not supported.
			// e.g. prefix(a), b cannot provide partial order for ORDER BY a, b.
			if i != indexColCount-1 {
				return emptyResult
			}
			// Encountered a prefix index column.
			// This prefix index column can provide partial order, but subsequent columns cannot match.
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
	//	that can satisfy the SoftSortItems for potential Limit pushdown.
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

	// When SortItems is empty and AdvisorySortItems is set, use hints as soft sort
	// requirements. Alternatives that satisfy AdvisorySortItems can benefit from
	// Limit pushdown.
	useAdvisorySortItems := noSortItem && len(prop.AdvisorySortItems) > 0
	var hintsProp *property.PhysicalProperty
	if useAdvisorySortItems {
		hintsProp = prop.CloneEssentialFields()
		hintsProp.SortItems = hintsProp.AdvisorySortItems
	}

	// step1: match the property from all the index partial alternative paths.
	determinedIndexPartialPaths := make([]*util.AccessPath, 0, len(path.PartialAlternativeIndexPaths))
	partialPathMatchResults := make([]indexMergePathMatch, 0, len(path.PartialAlternativeIndexPaths))
	usedIndexMap := make(map[int64]struct{}, 1)
	useMVIndex := false
	for _, oneORBranch := range path.PartialAlternativeIndexPaths {
		matchIdxes := make([]int, 0, 1)
		// altMatchResults[i] stores matchProperty results for each access path
		// in oneORBranch[i]. Populated during hints or fallback matching.
		var altMatchResults [][]indexMergePathMatch

		if useAdvisorySortItems {
			// First pass: prefer alternatives that satisfy SortItemsHints.
			altMatchResults = make([][]indexMergePathMatch, len(oneORBranch))
			for i, oneAlternative := range oneORBranch {
				match := true
				results := make([]indexMergePathMatch, 0, len(oneAlternative))
				for _, oneAccessPath := range oneAlternative {
					result, cols := matchProperty(ds, oneAccessPath, hintsProp)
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

		// If no matches found with hints, fall back to default matching logic.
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
				// two possibility here:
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
				res := cmpAlternatives(ds)(alternatives[a], alternatives[b])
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
		determinedIndexPartialPaths = append(determinedIndexPartialPaths, sliceutil.DeepClone(oneORBranch[lowestCountAfterAccessIdx])...)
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

	// check if any of the partial paths is not cacheable.
	notCachableReason := ""
	for _, p := range determinedIndexPartialPaths {
		if p.NoncacheableReason != "" {
			notCachableReason = p.NoncacheableReason
			break
		}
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
		TableFilters:       tableFilters,
		NoncacheableReason: notCachableReason,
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
	if expression.MaybeOverOptimized4PlanCache(ds.SCtx().GetExprCtx(), filter) {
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
	if !ds.IsIndexCoveringCondition(filter, partialPath.FullIdxCols, partialPath.FullIdxColLens) {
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
	// Because the skyline pruning already prune the indexes that cannot provide partial order
	// when prop has PartialOrderInfo physical property,
	// So here we just need to record the partial order match result(prefixCol, prefixLen).
	// The partialOrderMatchResult.Matched() will be always true after skyline pruning.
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
// for range construction, reducing the number of ranges when IN-list columns are dropped.
// uniquePointLookup indicates originalPath probes single unique keys whose CountAfterAccess reflects
// probe count (at most one row per key, including misses) rather than matching rows.
func buildPrunedRangeAccessPath(ds *logicalop.DataSource, originalPath *util.AccessPath, cutoff int, uniquePointLookup bool) (*util.AccessPath, error) {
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
		ForceSkipScan:         originalPath.ForceSkipScan,
		ForcePartialOrder:     originalPath.ForcePartialOrder,
		IsUkShardIndexPath:    originalPath.IsUkShardIndexPath,
		IndexLookUpPushDownBy: originalPath.IndexLookUpPushDownBy,
		NoncacheableReason:    originalPath.NoncacheableReason,
		NotNullPredicate:      originalPath.NotNullPredicate,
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

	// Estimate row count. As in detachCondAndBuildRangeForPath, trim appended handle columns from
	// the estimation columns and project the ranges to match, since a cutoff past the index
	// definition yields ranges with more dimensions than the index stats cover.
	indexCols := prunedPath.IdxCols
	if len(indexCols) > len(prunedPath.Index.Columns) {
		indexCols = indexCols[:len(prunedPath.Index.Columns)]
	}
	needPruneEstimateRange := cutoff > len(indexCols)
	estimateRanges := prunedPath.Ranges
	if needPruneEstimateRange {
		estimateRanges, err = pruneEstimateRange(sctx.GetRangerCtx(), prunedPath.Ranges, len(indexCols))
		if err != nil {
			return nil, err
		}
	}
	count, err := cardinality.GetRowCountByIndexRanges(sctx, ds.TableStats.HistColl, prunedPath.Index.ID, estimateRanges, indexCols)
	if err != nil {
		return nil, err
	}
	if needPruneEstimateRange {
		count = cardinality.AdjustRowCountForAppendedHandleColumns(sctx, ds.TableStats.HistColl, prunedPath.Ranges, prunedPath.IdxCols, len(indexCols), count)
	}
	filteredLowerBound := ds.StatsInfo().RowCount
	if uniquePointLookup {
		// For a unique point lookup, originalPath.CountAfterAccess counts probes
		// (including missing keys) rather than actual matches. A sparse prefix can
		// scan fewer rows than probes (where max would inflate scan cost), while a
		// dense prefix can scan many more (where min would undercount it). Use the
		// prefix estimate directly and cap the post-filter floor so CountAfterIndex
		// cannot exceed CountAfterAccess.
		prunedPath.CountAfterAccess = count.Est
		filteredLowerBound = min(filteredLowerBound, count.Est)
	} else {
		// Prefix ranges are a superset of the original ranges, so they cannot return
		// fewer rows. Floor by originalPath.CountAfterAccess, which already passed
		// through adjustCountAfterAccess; calling adjustCountAfterAccess here would
		// charge the SelectionFactor penalty twice whenever summed per-range estimates
		// exceed the coarser prefix estimate.
		prunedPath.CountAfterAccess = max(count.Est, originalPath.CountAfterAccess)
	}
	prunedPath.MinCountAfterAccess = count.MinEst
	prunedPath.MaxCountAfterAccess = max(count.MaxEst, prunedPath.CountAfterAccess)
	if prunedPath.IndexFilters != nil {
		selectivity, sErr := cardinality.Selectivity(sctx, ds.TableStats.HistColl, prunedPath.IndexFilters, nil)
		if sErr != nil {
			selectivity = cost.SelectionFactor
		}
		prunedPath.CountAfterIndex = max(prunedPath.CountAfterAccess*selectivity, filteredLowerBound)
	} else {
		prunedPath.CountAfterIndex = prunedPath.CountAfterAccess
	}

	return prunedPath, nil
}

// prunedRangeMaxRowsPerSavedSeek bounds how many rows a pruned-range alternative may scan, at
// its upper-bound row estimate, for each seek it saves compared with the original path. The cost
// model charges a seek as roughly 30 rows (see rangeSeekCostVer2), so this allows about three
// times the break-even scan before the alternative is rejected regardless of its estimated cost.
const prunedRangeMaxRowsPerSavedSeek = 100

// appendPrunedRangeCandidates derives, for each index candidate that survived skyline pruning,
// alternatives that build ranges on a shorter prefix of its EqOrIn columns. The dropped IN-lists
// become filters, trading seeks for scanned rows. The derived candidates go through the same task
// conversion and cost comparison as every other candidate.
// Eligibility: need a strong equality prefix (EqCondCount > 1) or at least 2 IN-list columns.
func appendPrunedRangeCandidates(ds *logicalop.DataSource, prop *property.PhysicalProperty, candidates []*candidatePath) []*candidatePath {
	// Range pruning applies to ordinary index scans.
	if prop.SkipScanInfo != nil || ds.PreferStoreType&h.PreferTiFlash != 0 || ds.SampleInfo != nil {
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
		// Full-key ranges on a unique index match at most one row each and can become a
		// [Batch]PointGet, so shortening them normally adds scan work for no benefit.
		// Above a positive RangeMaxCount, still consider shorter prefixes in case
		// probing many missing keys costs more than scanning a prefix.
		ds.SCtx().GetSessionVars().RecordRelevantOptVar(vardef.TiDBOptRangeMaxCount)
		threshold := ds.SCtx().GetSessionVars().RangeMaxCount
		if path.Index.Unique && rangesCoverAllIndexColumns(path) && (threshold == 0 || int64(len(path.Ranges)) <= threshold) {
			continue
		}
		uniquePointLookup := isPointGetPath(ds, path)
		for cutoff := max(1, path.EqCondCount); cutoff < path.EqOrInCondCount; cutoff++ {
			// The pruned path is only an optional alternative: if building it fails, log it and
			// skip it, keeping the original path.
			prunedPath, err := buildPrunedRangeAccessPath(ds, path, cutoff, uniquePointLookup)
			if err != nil {
				logSkippedPrunedRangePath(path, cutoff, err)
				continue
			}
			if prunedPath == nil || len(prunedPath.Ranges) >= len(path.Ranges) {
				continue
			}
			// Safeguard: the dropped columns may be selective, and the cost comparison trusts
			// the row estimate. Reject the alternative if, at its upper-bound estimate, it
			// scans too many rows for the seeks it saves.
			savedSeeks := float64(len(path.Ranges) - len(prunedPath.Ranges))
			if prunedPath.MaxCountAfterAccess > savedSeeks*prunedRangeMaxRowsPerSavedSeek {
				continue
			}
			if candidate.notNullIndexReaderSchema != nil {
				// The shorter range has a new set of residual filters.
				prunedPath.IsSingleScan = false
			}
			prunedCandidate := getIndexCandidate(ds, prunedPath, prop, ds.NotNullIndexSchema(prunedPath))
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

// rangesCoverAllIndexColumns reports whether every range of path fixes all columns of its index.
func rangesCoverAllIndexColumns(path *util.AccessPath) bool {
	for _, ran := range path.Ranges {
		if len(ran.LowVal) != len(path.Index.Columns) {
			return false
		}
	}
	return true
}

// logSkippedPrunedRangePath records why a pruned-range alternative was dropped.
func logSkippedPrunedRangePath(path *util.AccessPath, cutoff int, err error) {
	logutil.BgLogger().Debug("skip pruned-range alternative", zap.String("index", path.Index.Name.O), zap.Int("cutoff", cutoff), zap.Error(err))
}

// indexHasAnalyzedStats reports whether the path's index has analyzed stats. The row estimates
// that decide between the original and the pruned ranges come from the index histogram, and are
// not reliable enough to trade seeks for scanned rows without it.
func indexHasAnalyzedStats(ds *logicalop.DataSource, path *util.AccessPath) bool {
	if ds.StatisticTable == nil || ds.StatisticTable.Pseudo {
		return false
	}
	idx := ds.StatisticTable.GetIdx(path.Index.ID)
	return idx != nil && idx.IsAnalyzed()
}

func getIndexCandidateForIndexJoin(sctx planctx.PlanContext, path *util.AccessPath, indexJoinCols, indexJoinRangeCount int, countAfterAccess4IndexJoin float64, countAfterAccess4IndexJoinOK bool) *candidatePath {
	candidate := &candidatePath{
		path:                         path,
		indexJoinCols:                indexJoinCols,
		indexJoinRangeCount:          indexJoinRangeCount,
		countAfterAccess4IndexJoin:   countAfterAccess4IndexJoin,
		countAfterAccess4IndexJoinOK: countAfterAccess4IndexJoinOK,
	}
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
	candidate := &candidatePath{path: path}

	allSameOrder, _ := prop.AllSameOrder()
	// When SortItems is empty and SortItemsHints is set, check which partial
	// paths satisfy the hints (for Limit pushdown).
	if prop.IsSortItemEmpty() && len(prop.AdvisorySortItems) > 0 && !path.IndexMergeIsIntersection && allSameOrder {
		hintsProp := prop.CloneEssentialFields()
		hintsProp.SortItems = hintsProp.AdvisorySortItems
		candidate.matchWithAdvisorySortItems = true
		candidate.partialPathMatchResults, _ = isMatchPropForIndexMerge(ds, path, hintsProp)
		// When using hints, there are no real sort items, so the overall match
		// against the original prop is PropNotMatched.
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
// A matching path marked by a Skip Scan hint takes precedence over the other paths.
func skylinePruning(ds *logicalop.DataSource, prop *property.PhysicalProperty) []*candidatePath {
	skip := prop.SkipScanInfo
	var skipNDV float64
	if skip != nil {
		if !skipScanSkylineChecking(ds, prop) {
			warnSkipScanBeforePathMatching(ds, "the query does not meet the Skip Scan requirements")
			return nil
		}
		skipNDV = estimateSkipScanNDV(ds, prop.SortItems)
		if !(skipNDV > 0) {
			warnSkipScanBeforePathMatching(ds, "statistics for the grouping columns are unavailable")
			return nil
		}
	}
	candidates := make([]*candidatePath, 0, 4)
	idxMissingStats := false
	// tidb_opt_prefer_range_scan is the master switch to control index preferencing
	preferRange := ds.SCtx().GetSessionVars().GetAllowPreferRangeScan()
	for _, path := range ds.PossibleAccessPaths {
		// We should check whether the possible access path is valid first.
		if path.StoreType != kv.TiFlash && prop.IsFlashProp() {
			continue
		}
		if skip != nil {
			matched, matchesIgnoringOrder := matchesSkipScan(ds, path, prop)
			if !matched {
				if path.ForceSkipScan && !matchesIgnoringOrder {
					ds.SCtx().GetSessionVars().StmtCtx.SetHintWarning("skip_scan is inapplicable because the index cannot match the skip scan query pattern")
				}
				continue
			}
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
				// skyline pruning table path with partial order property is not supported yet.
				// TODO: support it in the future after we support prefix column as partial order.
				continue
			}
			currentCandidate = getTableCandidate(ds, path, prop)
		} else {
			// Check if this path can be used for partial order optimization
			var matchPartialOrderIndex bool
			if ds.SCtx().GetSessionVars().IsPartialOrderedIndexForTopNEnabled() &&
				prop.PartialOrderInfo != nil {
				if !matchPartialOrderProperty(path, prop.PartialOrderInfo).Matched {
					// skyline pruning all indexes that cannot provide partial order when we are looking for
					continue
				}
				matchPartialOrderIndex = true
				// If the index can match partial order requirement and user use "use/force index" in hint.
				// If the index can't match partial order requirement and use use "use/force index" and enable partial order optimization together,
				// the behavior will degenerate into normal index use behavior without considering partial order optimization.
				// If path is force but it use the hint /no_order_index/ which ForceNoKeepOrder is true,
				// we won't consider it for partial order optimization, and it will be treated as normal forced index.
				if path.Forced && !path.ForceNoKeepOrder {
					path.ForcePartialOrder = true
				}
			}

			// We will use index to generate physical plan if any of the following conditions is satisfied:
			// 1. This path's access cond is not nil.
			// 2. We have a non-empty prop to match.
			// 3. This index is forced to choose.
			// 4. The needed columns are all covered by index columns(and handleCol).
			// 5. Match PartialOrderInfo physical property to be considered for partial order optimization (new condition).
			readerSchema := ds.NotNullIndexSchema(path)
			keepIndex := len(path.AccessConds) > 0 || !prop.IsSortItemEmpty() || path.Forced || path.IsSingleScan || readerSchema != nil || matchPartialOrderIndex
			if !keepIndex {
				// If none of the above conditions are met, this index will be directly pruned here.
				continue
			}
			currentCandidate = getIndexCandidate(ds, path, prop, readerSchema)
		}
		if skip != nil {
			currentCandidate.skipScanPrefixColumnCount = len(prop.SortItems)
			currentCandidate.skipScanNDV = skipNDV
			if path.ForceSkipScan {
				currentCandidate.skipScanHinted = true
				return []*candidatePath{currentCandidate}
			}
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
		// If a candidate path is TiFlash-path or forced-path or MV index or global index, we just keep them. For other
		// candidate paths, if there exists any range scan path, we remove full scan paths and keep range scan paths.
		preferredPaths := make([]*candidatePath, 0, len(candidates))
		var hasRangeScanPath, hasMultiRange bool
		for _, c := range candidates {
			if len(c.path.Ranges) > 1 {
				hasMultiRange = true
			}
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
		if hasMultiRange {
			// Only log the fix control if we had multiple ranges. The default is the one
			// ShouldPreferIndexMerge reads it with.
			ds.SCtx().GetSessionVars().RecordRelevantOptFix(fixcontrol.Fix52869, "OFF")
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
		switch sf.FuncName.L {
		case ast.UnaryNot:
			// Reject NOT operators - they can make predicates non-equal
			return false
		case ast.LogicOr, ast.LogicAnd:
			for _, arg := range sf.GetArgs() {
				if !isEqualPredicateOrOr(arg) {
					return false
				}
			}
			return true
		case ast.EQ, ast.In:
			// Check if it's an equal predicate (eq) or IN predicate (in)
			// Also reject any other comparison operators that are not equal/IN
			return true
		default:
			// Reject all other comparison operators (LT, GT, LE, GE, NE, etc.)
			// and any other functions that are not equal/IN predicates
			return false
		}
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

func isPointGetConvertableSchema(ds *logicalop.DataSource, singlePoint bool) bool {
	for _, col := range ds.Columns {
		if col.Name.L == model.ExtraHandleName.L {
			continue
		}
		// PointGet supplies the physical partition ID needed by UnionScan and
		// SelectLock. This synthetic column has no public schema state.
		if singlePoint && col.ID == model.ExtraPhysTblID {
			continue
		}

		// Only handle tables that all columns are public.
		if col.State != model.StatePublic {
			return false
		}
	}
	return true
}

func accessesExtraCommitTSColumn(ds *logicalop.DataSource) bool {
	for _, col := range ds.Schema().Columns {
		if col.ID == model.ExtraCommitTSID {
			return true
		}
	}
	return false
}

// exploreEnforcedPlan determines whether to explore enforced plans for this DataSource if it has already found an unenforced plan.
// See #46177 for more information.
func exploreEnforcedPlan(ds *logicalop.DataSource) bool {
	// default value is true which is different than original implementation.
	ds.SCtx().GetSessionVars().RecordRelevantOptFix(fixcontrol.Fix46177, "ON")
	return fixcontrol.GetBoolWithDefault(ds.SCtx().GetSessionVars().GetOptimizerFixControlMap(), fixcontrol.Fix46177, true)
}

func findBestTask4LogicalDataSource(super base.LogicalPlan, prop *property.PhysicalProperty) (t base.Task, err error) {
	// get the possible group expression and logical operator from common lp pointer.
	ge, ds := base.GetGEAndLogicalOp[*logicalop.DataSource](super)
	// If ds is an inner plan in an IndexJoin, the IndexJoin will generate an inner plan by itself,
	// and set inner child prop nil, so here we do nothing.
	if prop == nil {
		return nil, nil
	}
	skipScanRequired := prop.SkipScanInfo != nil
	sessionVars := ds.SCtx().GetSessionVars()
	_, isolationReadEnginesHasTiKV := sessionVars.GetIsolationReadEngines()[kv.TiKV]
	if !skipScanRequired && ds.IsForUpdateRead && sessionVars.TxnCtx.IsExplicit && isolationReadEnginesHasTiKV {
		hasPointGetPath := false
		for _, path := range ds.PossibleAccessPaths {
			if isPointGetPath(ds, path) {
				hasPointGetPath = true
				break
			}
		}
		tblName := ds.TableInfo.Name
		ds.PossibleAccessPaths, err = util.FilterPathByIsolationRead(ds.SCtx(), ds.PossibleAccessPaths, tblName, ds.DBName)
		if err != nil {
			return nil, err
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
	// only get the physical cache from logicalOp under volcano mode.
	if ge == nil {
		t = ds.GetTask(prop)
		if t != nil {
			return
		}
	}
	// if prop is require an index join's probe side, check the inner pattern admission here.
	if prop.IndexJoinProp != nil {
		pass := admitIndexJoinInnerChildPattern(ds, prop.IndexJoinProp)
		if !pass {
			// even enforce hint can not work with this.
			return base.InvalidTask, nil
		}
		// cache the physical for indexJoinProp
		defer func() {
			ds.StoreTask(prop, t)
		}()
		// When a datasource is on the inner side of an index join, build it with the
		// indexJoinProp-specific range logic instead of the normal EQ/IN range path,
		// because the runtime constants are filled by the outer side at execution time.
		return getBestIndexJoinInnerTaskByProp(ds, prop)
	}
	var unenforcedTask base.Task
	// If prop.CanAddEnforcer is true, the prop.SortItems need to be set nil for ds.findBestTask.
	// Before function return, reset it for enforcing task prop and storing map<prop,task>.
	oldProp := prop.CloneEssentialFields()
	if prop.CanAddEnforcer {
		// First, get the bestTask without enforced prop
		prop.CanAddEnforcer = false
		unenforcedTask, err = physicalop.FindBestTask(ds, prop)
		if err != nil {
			return nil, err
		}
		if !unenforcedTask.Invalid() && !exploreEnforcedPlan(ds) {
			// only save the physical to logicalOp under volcano mode.
			if ge == nil {
				ds.StoreTask(prop, unenforcedTask)
			}
			return unenforcedTask, nil
		}

		// Then, explore the bestTask with enforced prop
		prop.CanAddEnforcer = true
		prop.SortItems = []property.SortItem{}
		prop.MPPPartitionTp = property.AnyType
	} else if prop.MPPPartitionTp != property.AnyType {
		return base.InvalidTask, nil
	}
	defer func() {
		if err != nil {
			return
		}
		if prop.CanAddEnforcer {
			*prop = *oldProp
			t = physicalop.EnforceProperty(prop, t, ds.Plan.SCtx(), nil)
			prop.CanAddEnforcer = true
		}

		if unenforcedTask != nil && !unenforcedTask.Invalid() {
			curIsBest, cerr := compareTaskCost(unenforcedTask, t)
			if cerr != nil {
				err = cerr
				return
			}
			if curIsBest {
				t = unenforcedTask
			}
		}
		// only save the physical to logicalOp under volcano mode.
		if ge == nil {
			ds.StoreTask(prop, t)
		}
		err = validateTableSamplePlan(ds, t, err)
	}()

	t, err = tryToGetDualTask(ds)
	if err != nil || t != nil {
		return t, err
	}

	t = base.InvalidTask
	candidates := skylinePruning(ds, prop)
	pruningInfo := getPruningInfo(ds, candidates, prop)
	accessesCommitTS := accessesExtraCommitTSColumn(ds)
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

	for _, candidate := range candidates {
		path := candidate.path
		if path.PartialIndexPaths != nil {
			// prefer tiflash, while current table path is tikv, skip it.
			if ds.PreferStoreType&h.PreferTiFlash != 0 && (path.StoreType == kv.TiKV || super.SCtx().GetSessionVars().IsMPPAllowed()) {
				continue
			}
			// prefer tikv, while current table path is tiflash, skip it.
			if ds.PreferStoreType&h.PreferTiKV != 0 && path.StoreType == kv.TiFlash {
				continue
			}
			idxMergeTask, err := convertToIndexMergeScan(ds, prop, candidate, accessesCommitTS)
			if err != nil {
				return nil, err
			}
			curIsBetter, err := compareTaskCost(idxMergeTask, t)
			if err != nil {
				return nil, err
			}
			if curIsBetter {
				t = idxMergeTask
			}
			continue
		}
		// if we already know the range of the scan is empty, just return a TableDual
		if len(path.Ranges) == 0 {
			// We should uncache the tableDual plan.
			if expression.MaybeOverOptimized4PlanCache(ds.SCtx().GetExprCtx(), path.AccessConds...) {
				ds.SCtx().GetSessionVars().StmtCtx.SetSkipPlanCache("get a TableDual plan")
			}
			dual := physicalop.PhysicalTableDual{}.Init(ds.SCtx(), ds.StatsInfo(), ds.QueryBlockOffset())
			dual.SetSchema(ds.Schema())
			t := &physicalop.RootTask{}
			t.SetPlan(dual)
			return t, nil
		}

		canConvertPointGet := !skipScanRequired && !accessesCommitTS && len(path.Ranges) > 0 && path.StoreType == kv.TiKV &&
			isPointGetConvertableSchema(ds, len(path.Ranges) == 1)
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
				// the impact of supporting plan cache for patitioning,
				// this is not yet enabled.
				// TODO: just remove this if block and update/add tests...
				// We can only build batch point get for hash partitions on a simple column now. This is
				// decided by the current implementation of `BatchPointGetExec::initialize()`, specifically,
				// the `getPhysID()` function. Once we optimize that part, we can come back and enable
				// BatchPointGet plan for more cases.
				hashPartColName := getHashOrKeyPartitionColumnName(ds.Table)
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
				if !pointGetTask.Invalid() && expression.MaybeOverOptimized4PlanCache(ds.SCtx().GetExprCtx(), candidate.path.AccessConds...) && !isSafePointGetPath4PlanCache(ds.SCtx(), candidate.path) {
					ds.SCtx().GetSessionVars().StmtCtx.SetSkipPlanCache("Batch/PointGet plans may be over-optimized")
				}

				curIsBetter, cerr := compareTaskCost(pointGetTask, t)
				if cerr != nil {
					return nil, cerr
				}
				if curIsBetter {
					t = pointGetTask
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
			if !ds.HasTiFlash() && path.StoreType == kv.TiFlash {
				continue
			}
			var tblTask base.Task
			if ds.SampleInfo != nil {
				tblTask, err = convertToSampleTable(ds, prop, candidate)
			} else {
				tblTask, err = convertToTableScan(ds, prop, candidate)
			}
			if err != nil {
				return nil, err
			}
			curIsBetter, err := compareTaskCost(tblTask, t)
			if err != nil {
				return nil, err
			}
			if curIsBetter {
				t = tblTask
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
		idxTask, err := convertToIndexScan(ds, prop, candidate, accessesCommitTS)
		if err != nil {
			return nil, err
		}
		curIsBetter, err := compareTaskCost(idxTask, t)
		if err != nil {
			return nil, err
		}
		if curIsBetter {
			t = idxTask
		}
	}

	return
}

// skipScanSkylineChecking reports whether the DataSource and required property
// allow skyline pruning to consider Skip Scan paths. Skip Scan must be enabled
// for the DataSource, and the session must allow TiKV reads. It requires a scan
// without predicates, sampling, or FOR UPDATE and excludes TiFlash requests,
// a TiFlash preference, and partial-order properties. Individual access paths
// are checked separately by matchesSkipScan.
func skipScanSkylineChecking(ds *logicalop.DataSource, prop *property.PhysicalProperty) bool {
	if ds.NoSkipScan || prop.IsFlashProp() || prop.PartialOrderInfo != nil || ds.IsForUpdateRead || ds.SampleInfo != nil ||
		ds.PreferStoreType&h.PreferTiFlash != 0 || len(ds.AllConds)+len(ds.PushedDownConds) != 0 {
		return false
	}
	if _, ok := ds.SCtx().GetSessionVars().GetIsolationReadEngines()[kv.TiKV]; !ok {
		return false
	}
	return true
}

// warnSkipScanBeforePathMatching reports an early rejection of a bound hint.
// The planner can evaluate several physical properties for the same hint.
func warnSkipScanBeforePathMatching(ds *logicalop.DataSource, reason string) {
	if ds.SkipScanHint == "" || !slices.ContainsFunc(ds.PossibleAccessPaths, func(path *util.AccessPath) bool {
		return path.ForceSkipScan
	}) {
		return
	}
	tableName := ds.TableInfo.Name
	if ds.TableAsName != nil && ds.TableAsName.L != "" {
		tableName = *ds.TableAsName
	}
	message := fmt.Sprintf("skip_scan(%s.%s, %s) is inapplicable because %s", ds.DBName, tableName, ds.SkipScanHint, reason)
	stmtCtx := ds.SCtx().GetSessionVars().StmtCtx
	for _, existing := range stmtCtx.GetWarnings() {
		if warning, ok := errors.Cause(existing.Err).(*errors.Error); ok && warning.GetMsg() == message {
			return
		}
	}
	stmtCtx.SetHintWarning(message)
}

// estimateSkipScanNDV estimates the number of distinct prefixes of the access path's key.
// A prefix can span multiple Regions and produce a representative row in each one.
// The global estimate can therefore undercount rows at both the DataSource scan
// and partial aggregation stages.
func estimateSkipScanNDV(ds *logicalop.DataSource, sortItems []property.SortItem) float64 {
	stats := ds.TableStats
	if len(sortItems) == 0 || stats == nil || ds.StatisticTable == nil || stats.StatsVersion == statistics.PseudoVersion {
		return 0
	}
	cols := make([]*expression.Column, len(sortItems))
	for i, item := range sortItems {
		cols[i] = item.Col
	}
	prefixStats := *stats
	if stats.GetGroupNDV4Cols(cols) == nil {
		if len(stats.ColNDVs) == 0 {
			return 0
		}
		prefixStats.ColNDVs = maps.Clone(stats.ColNDVs)
		for _, col := range cols {
			hist := ds.StatisticTable.GetCol(col.ID)
			if hist == nil || !hist.IsStatsInitialized() {
				return 0
			}
			// Column histograms account for NULL separately, while GROUP
			// BY needs one representative for the NULL group too.
			if hist.NullCount > 0 {
				prefixStats.ColNDVs[col.UniqueID]++
			}
			if prefixStats.ColNDVs[col.UniqueID] <= 0 {
				return 0
			}
		}
	}
	ndv, _ := cardinality.EstimateColsNDVWithMatchedLen(ds.SCtx(), cols, ds.Schema(), &prefixStats)
	return ndv
}

// matchesSkipScan checks whether a path can satisfy a property with SkipScanInfo.
// A match requires all of the following:
//
//   - The path is an ordered TiKV full scan without access conditions or filters.
//     It uses a clustered common handle or a covering index scan, and is
//     neither an Index Merge path nor excluded by a NO_SKIP_SCAN hint.
//   - The index is a local B-tree without multi-valued keys, a partial-index
//     predicate, or prefix-indexed columns.
//   - SortItems is nonempty and uses one scan direction. Its non-virtual grouping
//     columns match the full-length columns of the declared leftmost key prefix
//     one-to-one. The prefix must provide the order directly, without range grouping.
//   - If TargetCol is present, it is non-virtual and is the full-length declared
//     key column immediately after the grouping prefix. If there is no target and
//     the grouping prefix covers the entire unique key, at least one key column
//     must be nullable.
//
// matched requires the prefix to follow the SortItems order. matchesIgnoringOrder
// is true for both exact matches and matches that only permute the grouping columns.
func matchesSkipScan(ds *logicalop.DataSource, path *util.AccessPath, prop *property.PhysicalProperty) (matched, matchesIgnoringOrder bool) {
	idx := path.Index
	if path.StoreType != kv.TiKV || path.ForceNoKeepOrder ||
		path.PartialIndexPaths != nil || len(path.PartialAlternativeIndexPaths) > 0 ||
		len(path.AccessConds)+len(path.IndexFilters)+len(path.TableFilters) != 0 ||
		!path.IsFullScanRange(ds.TableInfo) ||
		idx == nil || idx.Global || idx.MVIndex || idx.ConditionExprString != "" ||
		idx.Tp != ast.IndexTypeBtree || idx.HasPrefixIndex() ||
		slices.ContainsFunc(ds.NoSkipScanIndexes, func(name ast.CIStr) bool { return name.L == idx.Name.L }) {
		return false, false
	}
	cols, lengths := path.IdxCols, path.IdxColLens
	if path.IsTablePath() {
		if !path.IsCommonHandlePath {
			return false, false
		}
		cols, lengths = ds.CommonHandleCols, ds.CommonHandleLens
	} else if !path.IsSingleScan {
		return false, false
	}

	n := len(prop.SortItems)
	sameDirection, _ := prop.AllSameOrder()
	if !sameDirection || n == 0 || n > len(idx.Columns) || n > len(cols) || n > len(lengths) {
		return false, false
	}
	if target := prop.SkipScanInfo.TargetCol; target != nil {
		if n >= len(idx.Columns) || n >= len(cols) || n >= len(lengths) ||
			cols[n] == nil || lengths[n] != types.UnspecifiedLength || target.VirtualExpr != nil || !target.EqualColumn(cols[n]) {
			return false, false
		}
	} else if n == len(idx.Columns) && idx.Unique {
		// A secondary unique key can still have repeated NULL prefixes.
		if !slices.ContainsFunc(idx.Columns, func(col *model.IndexColumn) bool {
			return !mysql.HasNotNullFlag(ds.TableInfo.Columns[col.Offset].GetFlag())
		}) {
			return false, false
		}
	}

	groupPositions := make(map[int64]int, n)
	for i, item := range prop.SortItems {
		if item.Col.VirtualExpr != nil {
			return false, false
		}
		groupPositions[item.Col.UniqueID] = i
	}
	var reordered []property.SortItem
	for i, col := range cols[:n] {
		if col == nil || lengths[i] != types.UnspecifiedLength {
			return false, false
		}
		position, ok := groupPositions[col.UniqueID]
		if !ok {
			return false, false
		}
		delete(groupPositions, col.UniqueID)
		if position != i {
			if reordered == nil {
				reordered = slices.Clone(prop.SortItems)
			}
			reordered[i] = prop.SortItems[position]
		}
	}
	sortProp := prop
	if reordered != nil {
		sortProp = prop.CloneEssentialFields()
		sortProp.SortItems = reordered
		sortProp.SkipScanInfo = prop.SkipScanInfo
	}
	result, matchedCols := matchProperty(ds, path, sortProp)
	if result != property.PropMatched || len(matchedCols) != n {
		return false, false
	}
	// The normal sort matcher can skip constant columns or use implicit handles.
	// Skip Scan requires the matched columns to be the declared leftmost prefix.
	for i, col := range matchedCols {
		if col == nil || !col.EqualColumn(cols[i]) {
			return false, false
		}
	}
	return reordered == nil, true
}

// applySkipScanToCopTask applies Skip Scan metadata before the reader inherits scan statistics.
func applySkipScanToCopTask(candidate *candidatePath, cop *physicalop.CopTask) bool {
	prefixCount := candidate.skipScanPrefixColumnCount
	if prefixCount <= 0 {
		return true
	}
	if cop.Invalid() || !cop.KeepOrder || len(cop.RootTaskConds) != 0 {
		return false
	}
	scan := cop.Plan()
	originalRows := scan.StatsCount()
	rows := min(candidate.skipScanNDV, originalRows)
	switch scan := scan.(type) {
	case *physicalop.PhysicalIndexScan:
		scan.SkipScan, scan.SkipScanPrefixColumnCount = true, prefixCount
		scan.SkipScanHinted = candidate.skipScanHinted
	case *physicalop.PhysicalTableScan:
		scan.SkipScan, scan.SkipScanPrefixColumnCount = true, prefixCount
		scan.SkipScanHinted = candidate.skipScanHinted
	default:
		return false
	}
	setSkipScanRows(scan, rows)
	cop.SkipScan = true
	return true
}

// convertToIndexMergeScan builds the index merge scan for intersection or union cases.
func convertToIndexMergeScan(ds *logicalop.DataSource, prop *property.PhysicalProperty, candidate *candidatePath,
	accessesCommitTS bool) (task base.Task, err error) {
	if accessesCommitTS {
		return base.InvalidTask, nil
	}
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
	cop := &physicalop.CopTask{
		IndexPlanFinished: false,
		TblColHists:       ds.TblColHists,
	}
	cop.PhysPlanPartInfo = buildPhysPlanPartInfo(ds)

	partialScanProp := prop
	if !prop.IsSortItemEmpty() && prop.ExpectedCnt < math.MaxFloat64 &&
		(prop.TaskTp == property.RootTaskType || len(path.TableFilters) > 0) {
		// Ordered union consumes all partial scans before its first lookup. Only
		// a cop task without residual table filters can embed the parent's limit.
		// Keep prop.ExpectedCnt for the table lookups, which can stop early.
		partialScanProp = prop.CloneEssentialFields()
		partialScanProp.ExpectedCnt = math.MaxFloat64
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
		if len(candidate.partialPathMatchResults) > 0 {
			partMatchPropResult = candidate.partialPathMatchResults[i].result
		}
		effectiveProp := partialScanProp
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
			scan, err = convertToPartialTableScan(ds, effectiveProp, partPath, partMatchPropResult, byItems)
			if err != nil {
				return base.InvalidTask, err
			}
		} else {
			var remainingFilters []expression.Expression
			scan, remainingFilters, err = physicalop.ConvertToPartialIndexScan(ds, cop.PhysPlanPartInfo, effectiveProp, partPath, partMatchPropResult, byItems)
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
	needTableScan := !canBuildSingleMVIndexOnlyIndexMerge(ds, path)
	var ts base.PhysicalPlan
	if needTableScan {
		var remainingFilters2 []expression.Expression
		var moreColumn bool
		ts, remainingFilters2, moreColumn, err = physicalop.BuildIndexMergeTableScan(ds, path.TableFilters, totalRowCount, candidate.matchPropResult == property.PropMatched)
		if err != nil {
			return base.InvalidTask, err
		}
		if prop.TaskTp != property.RootTaskType && len(remainingFilters2) > 0 {
			return base.InvalidTask, nil
		}
		globalRemainingFilters = append(globalRemainingFilters, remainingFilters2...)
		if moreColumn {
			cop.NeedExtraProj = true
			cop.OriginSchema = ds.Schema()
		}
	} else if len(path.TableFilters) > 0 {
		// For index-only index-merge path, table filters can only be evaluated at root.
		globalRemainingFilters = append(globalRemainingFilters, path.TableFilters...)
	}
	cop.KeepOrder = candidate.matchPropResult == property.PropMatched
	cop.TablePlan = ts
	cop.IdxMergePartPlans = scans
	cop.IdxMergeIsIntersection = path.IndexMergeIsIntersection
	cop.IdxMergeAccessMVIndex = path.IndexMergeAccessMVIndex
	cop.IdxMergeMVCoveredConds = path.IndexMergeMVCoveredConds
	cop.IdxMergePartPlansMatchResults = make([]property.PhysicalPropMatchResult, len(candidate.partialPathMatchResults))
	for i, match := range candidate.partialPathMatchResults {
		cop.IdxMergePartPlansMatchResults[i] = match.result
	}
	cop.IdxMergeMatchWithAdvisorySortItems = candidate.matchWithAdvisorySortItems
	if len(globalRemainingFilters) != 0 {
		cop.RootTaskConds = globalRemainingFilters
	}
	// after we lift the limitation of intersection and cop-type task in the code in this
	// function above, we could set its index plan finished as true once we found its table
	// plan is pure table scan below.
	// And this will cause cost underestimation when we estimate the cost of the entire cop
	// task plan in function `getTaskPlanCost`.
	if prop.TaskTp == property.RootTaskType {
		cop.IndexPlanFinished = true
		task = cop.ConvertToRootTask(ds.SCtx())
	} else {
		if ts == nil {
			cop.IndexPlanFinished = true
		} else if _, pureTableScan := ts.(*physicalop.PhysicalTableScan); !pureTableScan {
			cop.IndexPlanFinished = true
		}
		task = cop
	}
	return task, nil
}

func canBuildSingleMVIndexOnlyIndexMerge(ds *logicalop.DataSource, path *util.AccessPath) bool {
	stmtCtx := ds.SCtx().GetSessionVars().StmtCtx
	// Limit this planner-only optimization to plain EXPLAIN before executor support is added.
	if !stmtCtx.InExplainStmt || stmtCtx.InExplainAnalyzeStmt {
		return false
	}
	if path.IndexMergeIsIntersection || !path.IndexMergeAccessMVIndex || len(path.PartialIndexPaths) != 1 {
		return false
	}
	partialPath := path.PartialIndexPaths[0]
	if partialPath == nil || partialPath.IsTablePath() || partialPath.Index == nil || !partialPath.Index.MVIndex {
		return false
	}
	// Requirement 1: all predicates are covered by the partial index path.
	// Non-empty TableFilters means there are predicates left after partial paths.
	if len(path.TableFilters) > 0 {
		return false
	}
	// Requirement 2: selected columns are covered by this partial index path.
	selectedCols := ds.ColsRequiringFullLen
	if selectedCols == nil {
		selectedCols = ds.Schema().Columns
	}
	return ds.IsIndexCoveringColumns(selectedCols, partialPath.FullIdxCols, partialPath.FullIdxColLens)
}

func checkColinSchema(cols []*expression.Column, schema *expression.Schema) bool {
	for _, col := range cols {
		if schema.ColumnIndex(col) == -1 {
			return false
		}
	}
	return true
}

func convertToPartialTableScan(ds *logicalop.DataSource, prop *property.PhysicalProperty, path *util.AccessPath, matchProp property.PhysicalPropMatchResult, byItems []*util.ByItems) (tablePlan base.PhysicalPlan, err error) {
	ts, rowCount, err := physicalop.GetOriginalPhysicalTableScan(ds, prop, path, matchProp.Matched())
	if err != nil {
		return nil, err
	}
	overwritePartialTableScanSchema(ds, ts)
	// remove ineffetive filter condition after overwriting physicalscan schema
	newFilterConds := make([]expression.Expression, 0, len(path.TableFilters))
	for _, cond := range ts.FilterCondition {
		cols := expression.ExtractColumns(cond)
		if checkColinSchema(cols, ts.Schema()) {
			newFilterConds = append(newFilterConds, cond)
		}
	}
	ts.FilterCondition = newFilterConds
	if matchProp.Matched() {
		if ts.Table.GetPartitionInfo() != nil && ts.SCtx().GetSessionVars().StmtCtx.UseDynamicPartitionPrune() {
			tmpColumns, tmpSchema, _ := physicalop.AddExtraPhysTblIDColumn(ts.SCtx(), ts.Columns, ts.Schema())
			ts.Columns = tmpColumns
			ts.SetSchema(tmpSchema)
		}
		ts.ByItems = byItems
		if len(path.GroupedRanges) > 0 {
			ts.GroupedRanges = path.GroupedRanges
			ts.GroupByColIdxs = path.GroupByColIdxs
		}
	}
	if len(ts.FilterCondition) > 0 {
		selectivity, err := cardinality.Selectivity(ds.SCtx(), ds.TableStats.HistColl, ts.FilterCondition, nil)
		if err != nil {
			logutil.BgLogger().Debug("calculate selectivity failed, use selection factor", zap.Error(err))
			selectivity = cost.SelectionFactor
		}
		tablePlan = physicalop.PhysicalSelection{Conditions: ts.FilterCondition}.Init(ts.SCtx(), ts.StatsInfo().ScaleByExpectCnt(ds.SCtx().GetSessionVars(), selectivity*rowCount), ds.QueryBlockOffset())
		tablePlan.SetChildren(ts)
		return tablePlan, nil
	}
	tablePlan = ts
	return tablePlan, nil
}

// overwritePartialTableScanSchema change the schema of partial table scan to handle columns.
func overwritePartialTableScanSchema(ds *logicalop.DataSource, ts *physicalop.PhysicalTableScan) {
	handleCols := ds.HandleCols
	if handleCols == nil {
		if (ds.TableInfo.PKIsHandle || ds.TableInfo.IsCommonHandle) && ds.UnMutableHandleCols != nil {
			handleCols = ds.UnMutableHandleCols
		} else if ds.Table.Type().IsClusterTable() {
			// For cluster tables without handles, use the first column from the schema.
			// Cluster tables don't support ExtraHandleID (-1) as they are memory tables.
			if len(ds.Columns) > 0 && len(ds.Schema().Columns) > 0 {
				ts.SetSchema(expression.NewSchema(ds.Schema().Columns[0]))
				ts.Columns = []*model.ColumnInfo{ds.Columns[0]}
			}
			return
		} else {
			handleCols = util.NewIntHandleCols(ds.NewExtraHandleSchemaCol())
		}
	}
	hdColNum := handleCols.NumCols()
	exprCols := make([]*expression.Column, 0, hdColNum)
	infoCols := make([]*model.ColumnInfo, 0, hdColNum)
	for i := range hdColNum {
		col := handleCols.GetCol(i)
		exprCols = append(exprCols, col)
		if c := model.FindColumnInfoByID(ds.TableInfo.Columns, col.ID); c != nil {
			infoCols = append(infoCols, c)
		} else {
			infoCols = append(infoCols, col.ToInfo())
		}
	}
	ts.SetSchema(expression.NewSchema(exprCols...))
	ts.Columns = infoCols
}

// convertToIndexScan converts the DataSource to index scan with idx.
func convertToIndexScan(ds *logicalop.DataSource, prop *property.PhysicalProperty,
	candidate *candidatePath, accessesCommitTS bool) (task base.Task, err error) {
	if candidate.path.IsSingleScan && accessesCommitTS {
		return base.InvalidTask, nil
	}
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
	// Check if sort items can be matched. If not, return Invalid task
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
	// If we want to force partial order, then we should remove all others property candidate path such as: full order and no order.
	if candidate.path.ForcePartialOrder && prop.PartialOrderInfo == nil {
		return base.InvalidTask, nil
	}
	// For partial order property
	// We **don't need to check** the partial order property is matched in here.
	// Because if the index scan cannot satisfy partial order, it will be pruned at the SkylinePruning phase
	// (which is the previous phase before this function).
	// So, if an index can enter this function and also contains the requirement of a partial order property,
	// then it must meet the requirements.

	path := candidate.path
	is := physicalop.GetOriginalPhysicalIndexScan(ds, prop, path, candidate.matchPropResult.Matched(), candidate.path.IsSingleScan)
	if candidate.notNullIndexReaderSchema != nil {
		is.DataSourceSchema = candidate.notNullIndexReaderSchema
	}
	cop := &physicalop.CopTask{
		IndexPlan:   is,
		TblColHists: ds.TblColHists,
		TblCols:     ds.TblCols,
		ExpectCnt:   uint64(prop.ExpectedCnt),
	}
	// Store partial order match result in CopTask for use in attach2Task
	if candidate.partialOrderMatchResult.Matched {
		cop.PartialOrderMatchResult = &candidate.partialOrderMatchResult
	}
	cop.PhysPlanPartInfo = buildPhysPlanPartInfo(ds)

	if !candidate.path.IsSingleScan {
		// On this way, it's double read case.
		ts := physicalop.PhysicalTableScan{
			Columns:                                  sliceutil.DeepClone(ds.Columns),
			Table:                                    is.Table,
			TableAsName:                              ds.TableAsName,
			DBName:                                   ds.DBName,
			PhysicalTableID:                          ds.PhysicalTableID,
			TblCols:                                  ds.TblCols,
			TblColHists:                              ds.TblColHists,
			ForcedLateMaterializationFilterColumnIDs: slices.Clone(ds.TiFlashLMFilterColumnIDs),
		}.Init(ds.SCtx(), is.QueryBlockOffset())
		ts.SetIsPartition(ds.PartitionDefIdx != nil)
		ts.SetPKFilterHints(ds)
		ts.SetSchema(ds.Schema().Clone())
		// We set `StatsVersion` here and fill other fields in `(*copTask).finishIndexPlan`. Since `copTask.indexPlan` may
		// change before calling `(*copTask).finishIndexPlan`, we don't know the stats information of `ts` currently and on
		// the other hand, it may be hard to identify `StatsVersion` of `ts` in `(*copTask).finishIndexPlan`.
		ts.SetStats(&property.StatsInfo{StatsVersion: ds.TableStats.StatsVersion})
		usedStats := ds.SCtx().GetSessionVars().StmtCtx.GetUsedStatsInfo(false)
		if usedStats != nil && usedStats.GetUsedInfo(ts.PhysicalTableID) != nil {
			ts.UsedStatsInfo = usedStats.GetUsedInfo(ts.PhysicalTableID)
		}
		cop.TablePlan = ts
		cop.IndexLookUpPushDownBy = candidate.path.IndexLookUpPushDownBy
		cop.IndexLookUpHelper = buildIndexLookUpHelper(ds, prop, candidate, is.StatsInfo().RowCount)
	}
	task = cop
	if cop.TablePlan != nil && ds.TableInfo.IsCommonHandle {
		cop.CommonHandleCols = ds.CommonHandleCols
		commonHandle := ds.HandleCols.(*util.CommonHandleCols)
		for _, col := range commonHandle.GetColumns() {
			if ds.Schema().ColumnIndex(col) == -1 {
				ts := cop.TablePlan.(*physicalop.PhysicalTableScan)
				ts.Schema().Append(col)
				ts.Columns = append(ts.Columns, col.ToInfo())
				cop.NeedExtraProj = true
			}
		}
	}
	// handles both normal sort (SortItems) and partial order (PartialOrderInfo)
	if prop.NeedKeepOrder() {
		cop.KeepOrder = true
		if cop.TablePlan != nil && !ds.TableInfo.IsCommonHandle {
			col, isNew := cop.TablePlan.(*physicalop.PhysicalTableScan).AppendExtraHandleCol(ds)
			cop.ExtraHandleCol = col
			cop.NeedExtraProj = cop.NeedExtraProj || isNew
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
				if cop.TablePlan != nil && prop.PartialOrderInfo == nil {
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
			cop.IndexPlan.(*physicalop.PhysicalIndexScan).ByItems = byItems
		}
		if candidate.matchPropResult == property.PropMatchedNeedMergeSort {
			is.GroupedRanges = candidate.path.GroupedRanges
			is.GroupByColIdxs = candidate.path.GroupByColIdxs
			is.NullsHighColIdxs = candidate.path.NullsHighColIdxs
		}
		if ds.TableInfo.GetPartitionInfo() != nil {
			if cop.TablePlan != nil && ds.SCtx().GetSessionVars().StmtCtx.UseDynamicPartitionPrune() {
				if !is.Index.Global {
					tmpColumns, tmpSchema, _ := physicalop.AddExtraPhysTblIDColumn(is.SCtx(), is.Columns, is.Schema())
					is.Columns = tmpColumns
					is.SetSchema(tmpSchema)
				}
				// global index for tableScan with keepOrder also need PhysicalTblID
				ts := cop.TablePlan.(*physicalop.PhysicalTableScan)
				tmpColumns, tmpSchema, succ := physicalop.AddExtraPhysTblIDColumn(ts.SCtx(), ts.Columns, ts.Schema())
				ts.Columns = tmpColumns
				ts.SetSchema(tmpSchema)
				cop.NeedExtraProj = cop.NeedExtraProj || succ
			}
		}
	}
	if cop.NeedExtraProj {
		cop.OriginSchema = ds.Schema()
	}
	// prop.IsSortItemEmpty() would always return true when coming to here,
	// so we can just use prop.ExpectedCnt as parameter of AddPushedDownSelection.
	finalStats := ds.StatsInfo().ScaleByExpectCnt(ds.SCtx().GetSessionVars(), prop.ExpectedCnt)
	if err = addPushedDownSelection4PhysicalIndexScan(is, cop, ds, path, finalStats); err != nil {
		return base.InvalidTask, err
	}
	if !applySkipScanToCopTask(candidate, cop) {
		return base.InvalidTask, nil
	}
	if prop.TaskTp == property.RootTaskType {
		task = task.ConvertToRootTask(ds.SCtx())
	} else if _, ok := task.(*physicalop.RootTask); ok {
		return base.InvalidTask, nil
	}
	return task, nil
}

// buildIndexLookUpHelper (PROTOTYPE) picks a helper index for an ordered double read under an
// early-stopping parent: the index, other than the ordered one, whose access conditions keep
// the fewest rows. Those conditions are conjuncts of the DataSource's filters, so a row
// whose handle is not in the helper range cannot pass the table filters. The helper is only
// attached when tidb_enable_adaptive_plan is on.
// walkRows is the number of ordered index entries the walk is estimated to read.
func buildIndexLookUpHelper(ds *logicalop.DataSource, prop *property.PhysicalProperty, candidate *candidatePath, walkRows float64) *physicalop.IndexLookUpHelper {
	path := candidate.path
	ds.SCtx().GetSessionVars().RecordRelevantOptVar(vardef.TiDBEnableAdaptivePlan)
	if !ds.SCtx().GetSessionVars().EnableAdaptivePlan {
		return nil
	}
	if prop.IsSortItemEmpty() || prop.ExpectedCnt >= math.MaxFloat64/2 || len(path.TableFilters) == 0 ||
		candidate.matchPropResult != property.PropMatched || ds.TableInfo.GetPartitionInfo() != nil ||
		path.Index.Global || path.IndexLookUpPushDownBy != util.IndexLookUpPushDownNone {
		return nil
	}
	var helperPath *util.AccessPath
	for _, p := range ds.HintPrunedPaths {
		// Not filled by DeriveStats. Fill it with the same conditions as the other paths.
		if p.Ranges != nil {
			continue
		}
		if err := fillIndexPath(ds, p, ds.PushedDownConds); err != nil {
			return nil
		}
	}
	for i, p := range slices.Concat(ds.PossibleAccessPaths, ds.HintPrunedPaths) {
		if p.IsTablePath() || p.Index == nil || p.Index.ID == path.Index.ID || p.Index.MVIndex || p.Index.Global ||
			p.StoreType != kv.TiKV || len(p.PartialIndexPaths) > 0 || len(p.AccessConds) == 0 || len(p.Ranges) == 0 {
			continue
		}
		// A partial index holds only the rows of its condition, so it can only be the helper
		// when the statement implies that condition. That was checked for the possible paths
		// and not for those a hint left out. A path that passed the check only for the
		// current parameters is not cacheable, and the helper plan is not seen by the
		// cacheability check.
		if p.Index.HasCondition() && (i >= len(ds.PossibleAccessPaths) || p.NoncacheableReason != "") {
			continue
		}
		// Its handles must remove rows the ordered scan does not: some access condition has to be
		// one of the conditions the ordered path leaves to the table side.
		ectx := ds.SCtx().GetExprCtx().GetEvalCtx()
		if !slices.ContainsFunc(p.AccessConds, func(cond expression.Expression) bool {
			return expression.Contains(ectx, path.TableFilters, cond)
		}) {
			continue
		}
		if helperPath == nil || p.CountAfterAccess < helperPath.CountAfterAccess {
			helperPath = p
		}
	}
	if helperPath == nil {
		return nil
	}
	helperProp := property.NewPhysicalProperty(property.RootTaskType, nil, false, math.MaxFloat64, false)
	// Built as the index side of a double read so that its schema always carries the handle.
	is := physicalop.GetOriginalPhysicalIndexScan(ds, helperProp, helperPath, false, false)
	var handleCols []*expression.Column
	if ds.TableInfo.IsCommonHandle {
		handleCols = ds.CommonHandleCols
	} else {
		handleCols = is.Schema().Columns[is.Schema().Len()-1:]
	}
	if len(handleCols) == 0 {
		return nil
	}
	is.DataSourceSchema = expression.NewSchema(handleCols...)
	reader := physicalop.PhysicalIndexReader{IndexPlan: is}.Init(ds.SCtx(), ds.QueryBlockOffset())
	reader.SetStats(is.StatsInfo())
	helper := &physicalop.IndexLookUpHelper{
		Plan:        reader,
		IndexName:   helperPath.Index.Name.O,
		ExpectedCnt: prop.ExpectedCnt,
		IndexRows:   path.CountAfterAccess,
		Fallback:    indexLookUpHelperFallbackOK(ds, path, helperPath),
	}
	// When the helper is estimated to read no more entries than the walk, it starts with the
	// walk. Otherwise the plan expects the walk to end first, and a helper would only add
	// load: it starts once the walk has consumed twice its estimate, or as many entries as
	// the helper is estimated to read, whichever comes first.
	if helperPath.CountAfterAccess > walkRows {
		helper.StartAfter = min(2*walkRows, helperPath.CountAfterAccess)
	}
	for _, item := range prop.SortItems {
		helper.SortCols = append(helper.SortCols, item.Col)
		helper.SortDesc = append(helper.SortDesc, item.Desc)
	}
	return helper
}

// indexLookUpHelperFallbackOK reports whether looking the helper's handles up through the table
// plan returns only rows the ordered scan would return. The table plan applies the ordered
// path's table filters. The conditions that only the ordered index applies, its access
// conditions and index filters, are not applied to a row found through the helper index,
// unless the helper index range applies them exactly: such a condition is an access
// condition of the helper path that it does not also keep as a filter.
func indexLookUpHelperFallbackOK(ds *logicalop.DataSource, path, helperPath *util.AccessPath) bool {
	ectx := ds.SCtx().GetExprCtx().GetEvalCtx()
	for _, cond := range slices.Concat(path.AccessConds, path.IndexFilters) {
		if expression.Contains(ectx, path.TableFilters, cond) {
			continue
		}
		if expression.Contains(ectx, helperPath.AccessConds, cond) &&
			!expression.Contains(ectx, helperPath.IndexFilters, cond) &&
			!expression.Contains(ectx, helperPath.TableFilters, cond) {
			continue
		}
		return false
	}
	return true
}

// addPushedDownSelection is to add pushdown selection
func addPushedDownSelection4PhysicalIndexScan(is *physicalop.PhysicalIndexScan, copTask *physicalop.CopTask, p *logicalop.DataSource, path *util.AccessPath, finalStats *property.StatsInfo) error {
	// Add filter condition to table plan now.
	indexConds, tableConds := path.IndexFilters, path.TableFilters
	var rootTaskConds []expression.Expression
	tableConds, rootTaskConds = physicalop.SplitSelCondsWithVirtualColumn(tableConds)
	// Preserve pre-collected root conditions (for example, large IN / NOT IN filters moved
	// from IndexJoin probe side) instead of overwriting them.
	copTask.RootTaskConds = append(copTask.RootTaskConds, rootTaskConds...)

	var newRootConds []expression.Expression
	pctx := util.GetPushDownCtx(is.SCtx())
	indexConds, newRootConds = expression.PushDownExprs(pctx, indexConds, kv.TiKV)
	copTask.RootTaskConds = append(copTask.RootTaskConds, newRootConds...)

	tableConds, newRootConds = expression.PushDownExprs(pctx, tableConds, kv.TiKV)
	copTask.RootTaskConds = append(copTask.RootTaskConds, newRootConds...)

	// Add a `Selection` for `IndexScan` with global index.
	// It should pushdown to TiKV, DataSource schema doesn't contain partition id column.
	indexConds, err := is.AddSelectionConditionForGlobalIndex(p, copTask.PhysPlanPartInfo, indexConds)
	if err != nil {
		return err
	}

	if len(indexConds) != 0 {
		var selectivity float64
		if path.CountAfterAccess > 0 {
			selectivity = path.CountAfterIndex / path.CountAfterAccess
		}
		count := is.StatsInfo().RowCount * selectivity
		stats := p.TableStats.ScaleByExpectCnt(p.SCtx().GetSessionVars(), count)
		indexSel := physicalop.PhysicalSelection{Conditions: indexConds}.Init(is.SCtx(), stats, is.QueryBlockOffset())
		indexSel.SetChildren(is)
		copTask.IndexPlan = indexSel
	}
	if len(tableConds) > 0 {
		copTask.FinishIndexPlan()
		tableSel := physicalop.PhysicalSelection{Conditions: tableConds}.Init(is.SCtx(), finalStats, is.QueryBlockOffset())
		if len(copTask.RootTaskConds) != 0 {
			selectivity, err := cardinality.Selectivity(is.SCtx(), copTask.TblColHists, tableConds, nil)
			if err != nil {
				logutil.BgLogger().Debug("calculate selectivity failed, use selection factor", zap.Error(err))
				selectivity = cost.SelectionFactor
			}
			tableSel.SetStats(copTask.Plan().StatsInfo().Scale(is.SCtx().GetSessionVars(), selectivity))
		}
		tableSel.SetChildren(copTask.TablePlan)
		copTask.TablePlan = tableSel
	}
	return nil
}

func splitIndexFilterConditions(ds *logicalop.DataSource, conditions []expression.Expression, indexColumns []*expression.Column,
	idxColLens []int) (indexConds, tableConds []expression.Expression) {
	var indexConditions, tableConditions []expression.Expression
	// tidb_opt_prefix_index_single_scan only matters when the index has a prefix column.
	hasPrefixLen := slices.ContainsFunc(idxColLens, func(l int) bool { return l != types.UnspecifiedLength })
	for _, cond := range conditions {
		var covered bool
		if hasPrefixLen {
			ds.SCtx().GetSessionVars().RecordRelevantOptVar(vardef.TiDBOptPrefixIndexSingleScan)
		}
		if ds.SCtx().GetSessionVars().OptPrefixIndexSingleScan {
			covered = ds.IsIndexCoveringCondition(cond, indexColumns, idxColLens)
		} else {
			covered = ds.IsIndexCoveringColumns(expression.ExtractColumns(cond), indexColumns, idxColLens)
		}
		if covered {
			indexConditions = append(indexConditions, cond)
		} else {
			tableConditions = append(tableConditions, cond)
		}
	}
	return indexConditions, tableConditions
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
func convertToTableScan(ds *logicalop.DataSource, prop *property.PhysicalProperty, candidate *candidatePath) (base.Task, error) {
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
	hasTiFlash := ds.HasTiFlash()
	mppAllowed := ds.SCtx().GetSessionVars().IsMPPAllowed()
	hasTiFlashForMPP := hasTiFlash && mppAllowed
	ts, _, err := physicalop.GetOriginalPhysicalTableScan(ds, prop, candidate.path, candidate.matchPropResult.Matched())
	if err != nil {
		return base.InvalidTask, err
	}
	// In disaggregated tiflash mode, only MPP is allowed, cop and batchCop is deprecated.
	// So if prop.TaskTp is RootTaskType, have to use mppTask then convert to rootTask.
	isTiFlashPath := hasTiFlash && ts.StoreType == kv.TiFlash
	canMppConvertToRoot := hasTiFlashForMPP && prop.TaskTp == property.RootTaskType && isTiFlashPath
	canMppConvertToRootForDisaggregatedTiFlash := hasTiFlashForMPP && config.GetGlobalConfig().DisaggregatedTiFlash && canMppConvertToRoot
	canMppConvertToRootForWhenTiFlashCopIsBanned := hasTiFlashForMPP && ds.SCtx().GetSessionVars().IsTiFlashCopBanned() && canMppConvertToRoot

	// Fast checks
	if isTiFlashPath && ts.KeepOrder && (ts.Desc || ds.SCtx().GetSessionVars().TiFlashFastScan) {
		// TiFlash fast mode(https://github.com/pingcap/tidb/pull/35851) does not support keep order in TableScan
		return base.InvalidTask, nil
	}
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
	} else {
		if isTiFlashPath && config.GetGlobalConfig().DisaggregatedTiFlash || isTiFlashPath && ds.SCtx().GetSessionVars().IsTiFlashCopBanned() {
			// prop.TaskTp is cop related, just return base.InvalidTask.
			return base.InvalidTask, nil
		}
		if isTiFlashPath && candidate.matchPropResult.Matched() && ds.TableInfo.GetPartitionInfo() != nil {
			// TableScan on partition table on TiFlash can't keep order.
			return base.InvalidTask, nil
		}
	}

	// MPP task
	useMPP := prop.TaskTp == property.MppTaskType || canMppConvertToRootForDisaggregatedTiFlash || canMppConvertToRootForWhenTiFlashCopIsBanned
	if useMPP {
		if candidate.path.Index != nil && candidate.path.Index.VectorInfo != nil {
			// Only the corresponding index can generate a valid task.
			intest.Assert(ts.Table.Columns[candidate.path.Index.Columns[0].Offset].ID == prop.VectorProp.Column.ID, "The passed vector column is not matched with the index")
			distanceMetric := model.IndexableFnNameToDistanceMetric[prop.VectorProp.DistanceFnName.L]
			distanceMetricPB := tipb.VectorDistanceMetric_value[string(distanceMetric)]
			intest.Assert(distanceMetricPB != 0, "unexpected distance metric")

			ts.UsedColumnarIndexes = append(ts.UsedColumnarIndexes, buildVectorIndexExtra(
				candidate.path.Index,
				tipb.ANNQueryType_OrderBy,
				tipb.VectorDistanceMetric(distanceMetricPB),
				prop.VectorProp.TopK,
				ts.Table.Columns[candidate.path.Index.Columns[0].Offset].Name.L,
				prop.VectorProp.Vec.SerializeTo(nil),
				tidbutil.ColumnToProto(prop.VectorProp.Column.ToInfo(), false, true),
			))
			ts.SetStats(property.DeriveLimitStats(ts.StatsInfo(), float64(prop.VectorProp.TopK)))
		}
		// ********************************** future deprecated start **************************/
		var hasVirtualColumn bool
		for _, col := range ts.Schema().Columns {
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
		if useMPP {
			mppTask := physicalop.NewMppTask(ts, property.AnyType, nil, ds.TblColHists, nil)
			ts.PlanPartInfo = buildPhysPlanPartInfo(ds)
			mppTask = addPushedDownSelectionToMppTask4PhysicalTableScan(ts, mppTask, ds.StatsInfo().ScaleByExpectCnt(ts.SCtx().GetSessionVars(), prop.ExpectedCnt), ds.AstIndexHints)
			var task base.Task = mppTask
			if !mppTask.Invalid() {
				if prop.TaskTp == property.MppTaskType && len(mppTask.RootTaskConds) > 0 {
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
	}
	// Cop task
	copTask := &physicalop.CopTask{
		TablePlan:         ts,
		IndexPlanFinished: true,
		TblColHists:       ds.TblColHists,
	}
	copTask.PhysPlanPartInfo = buildPhysPlanPartInfo(ds)
	ts.PlanPartInfo = copTask.PhysPlanPartInfo
	var task base.Task = copTask
	if candidate.matchPropResult.Matched() {
		copTask.KeepOrder = true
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
	addPushedDownSelection4PhysicalTableScan(ts, copTask, ds.StatsInfo().ScaleByExpectCnt(ds.SCtx().GetSessionVars(), prop.ExpectedCnt), ds.AstIndexHints)
	if prop.IsFlashProp() && len(copTask.RootTaskConds) != 0 {
		return base.InvalidTask, nil
	}
	if !applySkipScanToCopTask(candidate, copTask) {
		return base.InvalidTask, nil
	}
	if prop.TaskTp == property.RootTaskType {
		task = task.ConvertToRootTask(ds.SCtx())
	} else if _, ok := task.(*physicalop.RootTask); ok {
		return base.InvalidTask, nil
	}
	return task, nil
}

func convertToSampleTable(ds *logicalop.DataSource, prop *property.PhysicalProperty,
	candidate *candidatePath) (base.Task, error) {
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
	p := physicalop.PhysicalTableSample{
		TableSampleInfo: ds.SampleInfo,
		TableInfo:       ds.Table,
		PhysicalTableID: ds.PhysicalTableID,
		Desc:            candidate.matchPropResult.Matched() && prop.SortItems[0].Desc,
	}.Init(ds.SCtx(), ds.QueryBlockOffset())
	p.SetSchema(ds.Schema())
	rt := &physicalop.RootTask{}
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

	if metadef.IsMemDB(ds.DBName.L) {
		return base.InvalidTask
	}

	accessCnt := math.Min(candidate.path.CountAfterAccess, float64(1))
	pointGetPlan := &physicalop.PointGetPlan{
		AccessConditions: candidate.path.AccessConds,
		DBName:           ds.DBName.L,
		TblInfo:          ds.TableInfo,
		LockWaitTime:     ds.SCtx().GetSessionVars().LockWaitTimeout,
		Columns:          ds.Columns,
	}
	pointGetPlan.SetSchema(ds.Schema().Clone())
	pointGetPlan.SetOutputNames(ds.OutputNames())
	pointGetPlan = pointGetPlan.Init(ds.SCtx(), ds.TableStats.ScaleByExpectCnt(ds.SCtx().GetSessionVars(), accessCnt), ds.QueryBlockOffset())
	if ds.PartitionDefIdx != nil {
		pointGetPlan.PartitionIdx = ds.PartitionDefIdx
	}
	pointGetPlan.PartitionNames = ds.PartitionNames
	rTsk := &physicalop.RootTask{}
	rTsk.SetPlan(pointGetPlan)
	if candidate.path.IsIntHandlePath {
		pointGetPlan.Handle = kv.IntHandle(candidate.path.Ranges[0].LowVal[0].GetInt64())
		pointGetPlan.UnsignedHandle = mysql.HasUnsignedFlag(ds.HandleCols.GetCol(0).RetType.GetFlag())
		pointGetPlan.SetAccessCols(ds.TblCols)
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
			sel := physicalop.PhysicalSelection{
				Conditions: candidate.path.TableFilters,
			}.Init(ds.SCtx(), ds.StatsInfo().ScaleByExpectCnt(ds.SCtx().GetSessionVars(), prop.ExpectedCnt), ds.QueryBlockOffset())
			sel.SetChildren(pointGetPlan)
			rTsk.SetPlan(sel)
		}
	} else {
		pointGetPlan.IndexInfo = candidate.path.Index
		pointGetPlan.SetNoncacheableReason(candidate.path.NoncacheableReason)
		pointGetPlan.IdxCols = candidate.path.IdxCols
		pointGetPlan.IdxColLens = candidate.path.IdxColLens
		pointGetPlan.IndexValues = candidate.path.Ranges[0].LowVal
		if candidate.path.IsSingleScan {
			pointGetPlan.SetAccessCols(candidate.path.IdxCols)
		} else {
			pointGetPlan.SetAccessCols(ds.TblCols)
		}
		// Add index condition to table plan now.
		if len(candidate.path.IndexFilters)+len(candidate.path.TableFilters) > 0 {
			sel := physicalop.PhysicalSelection{
				Conditions: append(candidate.path.IndexFilters, candidate.path.TableFilters...),
			}.Init(ds.SCtx(), ds.StatsInfo().ScaleByExpectCnt(ds.SCtx().GetSessionVars(), prop.ExpectedCnt), ds.QueryBlockOffset())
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
	batchPointGetPlan := &physicalop.BatchPointGetPlan{
		DBName:           ds.DBName.L,
		AccessConditions: candidate.path.AccessConds,
		TblInfo:          ds.TableInfo,
		KeepOrder:        !prop.IsSortItemEmpty(),
		Columns:          ds.Columns,
		PartitionNames:   ds.PartitionNames,
	}
	batchPointGetPlan.SetCtx(ds.SCtx())
	if ds.PartitionDefIdx != nil {
		batchPointGetPlan.SinglePartition = true
		batchPointGetPlan.PartitionIdxs = []int{*ds.PartitionDefIdx}
	}
	if batchPointGetPlan.KeepOrder {
		batchPointGetPlan.Desc = prop.SortItems[0].Desc
	}
	rTsk := &physicalop.RootTask{}
	if candidate.path.IsIntHandlePath {
		for _, ran := range candidate.path.Ranges {
			batchPointGetPlan.Handles = append(batchPointGetPlan.Handles, kv.IntHandle(ran.LowVal[0].GetInt64()))
		}
		batchPointGetPlan.SetAccessCols(ds.TblCols)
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
			batchPointGetPlan.Init(ds.SCtx(), ds.TableStats.ScaleByExpectCnt(ds.SCtx().GetSessionVars(), accessCnt), ds.Schema().Clone(), ds.OutputNames(), ds.QueryBlockOffset())
			sel := physicalop.PhysicalSelection{
				Conditions: candidate.path.TableFilters,
			}.Init(ds.SCtx(), ds.StatsInfo().ScaleByExpectCnt(ds.SCtx().GetSessionVars(), prop.ExpectedCnt), ds.QueryBlockOffset())
			sel.SetChildren(batchPointGetPlan)
			rTsk.SetPlan(sel)
		}
	} else {
		batchPointGetPlan.IndexInfo = candidate.path.Index
		batchPointGetPlan.SetNoncacheableReason(candidate.path.NoncacheableReason)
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
			batchPointGetPlan.SetAccessCols(candidate.path.IdxCols)
		} else {
			batchPointGetPlan.SetAccessCols(ds.TblCols)
		}
		// Add index condition to table plan now.
		if len(candidate.path.IndexFilters)+len(candidate.path.TableFilters) > 0 {
			batchPointGetPlan.Init(ds.SCtx(), ds.TableStats.ScaleByExpectCnt(ds.SCtx().GetSessionVars(), accessCnt), ds.Schema().Clone(), ds.OutputNames(), ds.QueryBlockOffset())
			sel := physicalop.PhysicalSelection{
				Conditions: append(candidate.path.IndexFilters, candidate.path.TableFilters...),
			}.Init(ds.SCtx(), ds.StatsInfo().ScaleByExpectCnt(ds.SCtx().GetSessionVars(), prop.ExpectedCnt), ds.QueryBlockOffset())
			sel.SetChildren(batchPointGetPlan)
			rTsk.SetPlan(sel)
		}
	}
	if rTsk.GetPlan() == nil {
		tmpP := batchPointGetPlan.Init(ds.SCtx(), ds.TableStats.ScaleByExpectCnt(ds.SCtx().GetSessionVars(), accessCnt), ds.Schema().Clone(), ds.OutputNames(), ds.QueryBlockOffset())
		rTsk.SetPlan(tmpP)
	}

	return rTsk
}

func addPushedDownSelectionToMppTask4PhysicalTableScan(ts *physicalop.PhysicalTableScan, mpp *physicalop.MppTask, stats *property.StatsInfo, indexHints []*ast.IndexHint) *physicalop.MppTask {
	filterCondition, rootTaskConds := physicalop.SplitSelCondsWithVirtualColumn(ts.FilterCondition)
	var newRootConds []expression.Expression
	filterCondition, newRootConds = expression.PushDownExprs(util.GetPushDownCtx(ts.SCtx()), filterCondition, ts.StoreType)
	mpp.RootTaskConds = append(rootTaskConds, newRootConds...)

	ts.FilterCondition = filterCondition
	// Add filter condition to table plan now.
	if len(ts.FilterCondition) > 0 {
		if sel := ts.BuildPushedDownSelection(stats, indexHints); sel != nil {
			sel.SetChildren(ts)
			mpp.SetPlan(sel)
		} else {
			mpp.SetPlan(ts)
		}
	}
	return mpp
}

func addPushedDownSelection4PhysicalTableScan(ts *physicalop.PhysicalTableScan, copTask *physicalop.CopTask, stats *property.StatsInfo, indexHints []*ast.IndexHint) {
	var rootTaskConds []expression.Expression
	ts.FilterCondition, rootTaskConds = physicalop.SplitSelCondsWithVirtualColumn(ts.FilterCondition)
	// Preserve pre-collected root conditions (for example, large IN / NOT IN filters moved
	// from IndexJoin probe side) instead of overwriting them.
	copTask.RootTaskConds = append(copTask.RootTaskConds, rootTaskConds...)
	var newRootConds []expression.Expression
	ts.FilterCondition, newRootConds = expression.PushDownExprs(util.GetPushDownCtx(ts.SCtx()), ts.FilterCondition, ts.StoreType)
	copTask.RootTaskConds = append(copTask.RootTaskConds, newRootConds...)

	// Add filter condition to table plan now.
	if len(ts.FilterCondition) > 0 {
		sel := ts.BuildPushedDownSelection(stats, indexHints)
		if sel == nil {
			copTask.TablePlan = ts
			return
		}
		if len(copTask.RootTaskConds) != 0 {
			selectivity, err := cardinality.Selectivity(ts.SCtx(), copTask.TblColHists, sel.Conditions, nil)
			if err != nil {
				logutil.BgLogger().Debug("calculate selectivity failed, use selection factor", zap.Error(err))
				selectivity = cost.SelectionFactor
			}
			sel.SetStats(ts.StatsInfo().Scale(ts.SCtx().GetSessionVars(), selectivity))
		}
		sel.SetChildren(ts)
		copTask.TablePlan = sel
	}
}

func validateTableSamplePlan(ds *logicalop.DataSource, t base.Task, err error) error {
	if err != nil {
		return err
	}
	if ds.SampleInfo != nil && !t.Invalid() {
		if _, ok := t.Plan().(*physicalop.PhysicalTableSample); !ok {
			return expression.ErrInvalidTableSample.GenWithStackByArgs("plan not supported")
		}
	}
	return nil
}

// mockLogicalPlan4Test is a LogicalPlan which is used for unit test.
// The basic assumption:
//  1. mockLogicalPlan4Test can generate tow kinds of physical plan: physicalPlan1 and
//     physicalPlan2. physicalPlan1 can pass the property only when they are the same
//     order; while physicalPlan2 cannot match any of the property(in other words, we can
//     generate it only when then property is empty).
//  2. We have a hint for physicalPlan2.
//  3. If the property is empty, we still need to check `canGeneratePlan2` to decide
//     whether it can generate physicalPlan2.
type mockLogicalPlan4Test struct {
	logicalop.BaseLogicalPlan
	// hasHintForPlan2 indicates whether this mockPlan contains hint.
	// This hint is used to generate physicalPlan2. See the implementation
	// of ExhaustPhysicalPlans().
	hasHintForPlan2 bool
	// canGeneratePlan2 indicates whether this plan can generate physicalPlan2.
	canGeneratePlan2 bool
	// costOverflow indicates whether this plan will generate physical plan whose cost is overflowed.
	costOverflow bool
}

func (p mockLogicalPlan4Test) Init(ctx base.PlanContext) *mockLogicalPlan4Test {
	p.BaseLogicalPlan = logicalop.NewBaseLogicalPlan(ctx, "mockPlan", &p, 0)
	return &p
}

func (p *mockLogicalPlan4Test) getPhysicalPlan1(prop *property.PhysicalProperty) base.PhysicalPlan {
	physicalPlan1 := mockPhysicalPlan4Test{planType: 1}.Init(p.SCtx())
	physicalPlan1.SetStats(&property.StatsInfo{RowCount: 1})
	physicalPlan1.SetChildrenReqProps(make([]*property.PhysicalProperty, 1))
	physicalPlan1.SetXthChildReqProps(0, prop.CloneEssentialFields())
	return physicalPlan1
}

func (p *mockLogicalPlan4Test) getPhysicalPlan2(prop *property.PhysicalProperty) base.PhysicalPlan {
	physicalPlan2 := mockPhysicalPlan4Test{planType: 2}.Init(p.SCtx())
	physicalPlan2.SetStats(&property.StatsInfo{RowCount: 1})
	physicalPlan2.SetChildrenReqProps(make([]*property.PhysicalProperty, 1))
	physicalPlan2.SetXthChildReqProps(0, property.NewPhysicalProperty(prop.TaskTp, nil, false, prop.ExpectedCnt, false))
	return physicalPlan2
}

// ExhaustPhysicalPlans4MockLogicalPlan iterate physical implementation over mock logic plan.
func ExhaustPhysicalPlans4MockLogicalPlan(p *mockLogicalPlan4Test, prop *property.PhysicalProperty) ([]base.PhysicalPlan, bool, error) {
	plan1 := make([]base.PhysicalPlan, 0, 1)
	plan2 := make([]base.PhysicalPlan, 0, 1)
	if prop.IsSortItemEmpty() && p.canGeneratePlan2 {
		// Generate PhysicalPlan2 when the property is empty.
		plan2 = append(plan2, p.getPhysicalPlan2(prop))
		if p.hasHintForPlan2 {
			return plan2, true, nil
		}
	}
	if all, _ := prop.AllSameOrder(); all {
		// Generate PhysicalPlan1 when properties are the same order.
		plan1 = append(plan1, p.getPhysicalPlan1(prop))
	}
	if p.hasHintForPlan2 {
		// The hint cannot work.
		if prop.IsSortItemEmpty() {
			p.SCtx().GetSessionVars().StmtCtx.AppendWarning(fmt.Errorf("the hint is inapplicable for plan2"))
		}
		return plan1, false, nil
	}
	return append(plan1, plan2...), true, nil
}

type mockPhysicalPlan4Test struct {
	physicalop.BasePhysicalPlan
	// 1 or 2 for physicalPlan1 or physicalPlan2.
	// See the comment of mockLogicalPlan4Test.
	planType int
}

func (p mockPhysicalPlan4Test) Init(ctx base.PlanContext) *mockPhysicalPlan4Test {
	p.BasePhysicalPlan = physicalop.NewBasePhysicalPlan(ctx, "mockPlan", &p, 0)
	return &p
}

// Attach2Task implements the PhysicalPlan interface.
func (p *mockPhysicalPlan4Test) Attach2Task(tasks ...base.Task) base.Task {
	t := tasks[0].Copy()
	attachPlan2Task(p, t)
	return t
}

// MemoryUsage of mockPhysicalPlan4Test is only for testing
func (*mockPhysicalPlan4Test) MemoryUsage() (sum int64) {
	return
}
