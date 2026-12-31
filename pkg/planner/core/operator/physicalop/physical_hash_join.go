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

package physicalop

import (
	"fmt"
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/executor/join/joinversion"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/property"
	"github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/planner/util/coreusage"
	"github.com/pingcap/tidb/pkg/planner/util/costusage"
	"github.com/pingcap/tidb/pkg/planner/util/utilfuncp"
	"github.com/pingcap/tidb/pkg/util/plancodec"
	"github.com/pingcap/tidb/pkg/util/size"
	"github.com/pingcap/tipb/go-tipb"
)

// CanUseHashJoinV2 returns true if current join is supported by hash join v2
func CanUseHashJoinV2(joinType base.JoinType, leftJoinKeys []*expression.Column, isNullEQ []bool, leftNAJoinKeys []*expression.Column) bool {
	if !IsGAForHashJoinV2(joinType, leftJoinKeys, isNullEQ, leftNAJoinKeys) && !joinversion.UseHashJoinV2ForNonGAJoin {
		return false
	}
	switch joinType {
	case base.LeftOuterJoin, base.RightOuterJoin, base.InnerJoin, base.LeftOuterSemiJoin,
		base.SemiJoin, base.AntiSemiJoin, base.AntiLeftOuterSemiJoin:
		// null aware join is not supported yet
		if len(leftNAJoinKeys) > 0 {
			return false
		}
		// cross join is not supported
		if len(leftJoinKeys) == 0 {
			return false
		}
		// NullEQ is not supported yet
		for _, value := range isNullEQ {
			if value {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// IsGAForHashJoinV2 judges if this hash join is GA
func IsGAForHashJoinV2(joinType base.JoinType, leftJoinKeys []*expression.Column, isNullEQ []bool, leftNAJoinKeys []*expression.Column) bool {
	// nullaware join
	if len(leftNAJoinKeys) > 0 {
		return false
	}
	// cross join
	if len(leftJoinKeys) == 0 {
		return false
	}
	// join with null equal condition
	for _, value := range isNullEQ {
		if value {
			return false
		}
	}
	switch joinType {
	case base.LeftOuterJoin, base.RightOuterJoin, base.InnerJoin, base.AntiSemiJoin, base.SemiJoin:
		return true
	default:
		return false
	}
}

// PhysicalHashJoin represents hash join implementation of LogicalJoin.
type PhysicalHashJoin struct {
	BasePhysicalJoin

	Concurrency     uint
	EqualConditions []*expression.ScalarFunction

	// null aware equal conditions
	NAEqualConditions []*expression.ScalarFunction

	// use the outer table to build a hash table when the outer table is smaller.
	UseOuterToBuild bool

	// on which store the join executes.
	StoreTp        kv.StoreType
	MppShuffleJoin bool

	// ReusableBuildCost is the cost of building the hash table when an Apply or an index join above
	// executes this join many times and the hash table is built once (see CanReuseHashTableUnderApply
	// and BuildsOnceInIndexJoin). It is zero for other joins. The plan cost of the join holds
	// AmortizedBuildCost in its place: the parent takes that out before it multiplies the cost of its
	// inner side by the executions, and adds ReusableBuildCost once.
	ReusableBuildCost  costusage.CostVer2 `plan-cache-clone:"shallow"`
	AmortizedBuildCost costusage.CostVer2 `plan-cache-clone:"shallow"`

	// for runtime filter
	runtimeFilterList []*RuntimeFilter `plan-cache-clone:"must-nil"` // plan with runtime filter is not cached
}

// NewPhysicalHashJoin creates a new PhysicalHashJoin from LogicalJoin.
func NewPhysicalHashJoin(p *logicalop.LogicalJoin, innerIdx int, useOuterToBuild bool, newStats *property.StatsInfo, prop ...*property.PhysicalProperty) *PhysicalHashJoin {
	leftJoinKeys, rightJoinKeys, isNullEQ, _ := p.GetJoinKeys()
	leftNAJoinKeys, rightNAJoinKeys := p.GetNAJoinKeys()
	baseJoin := BasePhysicalJoin{
		LeftConditions:  p.LeftConditions,
		RightConditions: p.RightConditions,
		OtherConditions: p.OtherConditions,
		LeftJoinKeys:    leftJoinKeys,
		RightJoinKeys:   rightJoinKeys,
		// NA join keys
		LeftNAJoinKeys:  leftNAJoinKeys,
		RightNAJoinKeys: rightNAJoinKeys,
		IsNullEQ:        isNullEQ,
		JoinType:        p.JoinType,
		DefaultValues:   p.DefaultValues,
		InnerChildIdx:   innerIdx,
	}
	hashJoin := PhysicalHashJoin{
		BasePhysicalJoin:  baseJoin,
		EqualConditions:   p.EqualConditions,
		NAEqualConditions: p.NAEQConditions,
		Concurrency:       uint(p.SCtx().GetSessionVars().HashJoinConcurrency()),
		UseOuterToBuild:   useOuterToBuild,
	}.Init(p.SCtx(), newStats, p.QueryBlockOffset(), prop...)
	return hashJoin
}

// Init initializes PhysicalHashJoin.
func (p PhysicalHashJoin) Init(ctx base.PlanContext, stats *property.StatsInfo, offset int, props ...*property.PhysicalProperty) *PhysicalHashJoin {
	tp := plancodec.TypeHashJoin
	p.BasePhysicalPlan = NewBasePhysicalPlan(ctx, tp, &p, offset)
	p.SetChildrenReqProps(props)
	p.SetStats(stats)
	return &p
}

// Attach2Task implements PhysicalPlan interface.
func (p *PhysicalHashJoin) Attach2Task(tasks ...base.Task) base.Task {
	return utilfuncp.Attach2Task4PhysicalHashJoin(p, tasks...)
}

// CanUseHashJoinV2 returns true if current join is supported by hash join v2
func (p *PhysicalHashJoin) CanUseHashJoinV2() bool {
	return CanUseHashJoinV2(p.JoinType, p.LeftJoinKeys, p.IsNullEQ, p.LeftNAJoinKeys)
}

// BuildAndProbeChildren returns the children that the executor builds the hash table from and probes
// it with.
func (p *PhysicalHashJoin) BuildAndProbeChildren() (build, probe base.PhysicalPlan) {
	build, probe = p.Children()[0], p.Children()[1]
	if (p.InnerChildIdx == 1 && !p.UseOuterToBuild) || (p.InnerChildIdx == 0 && p.UseOuterToBuild) {
		build, probe = probe, build
	}
	return build, probe
}

// CanReuseHashTableInRecursiveCTE returns true if this join is in the recursive part of a CTE, probes
// with the working table of the CTE and builds from a side that is the same in every iteration. The
// executor then builds the hash table in the first iteration only and keeps it for the later ones.
func (p *PhysicalHashJoin) CanReuseHashTableInRecursiveCTE() bool {
	build, probe := p.BuildAndProbeChildren()
	return p.CanReuseHashTableWith(ContainsCTETable(build), ContainsCTETable(probe))
}

// CanReuseHashTableWith is CanReuseHashTableInRecursiveCTE for a caller that already knows which
// sides read the working table of the CTE.
func (p *PhysicalHashJoin) CanReuseHashTableWith(buildHasCTETable, probeHasCTETable bool) bool {
	if buildHasCTETable || !probeHasCTETable {
		return false
	}
	// Other join types mark the rows of the hash table that were matched.
	if p.JoinType != base.InnerJoin {
		return false
	}
	if !p.SCtx().GetSessionVars().UseHashJoinV2 || !joinversion.IsHashJoinV2Supported() || !p.CanUseHashJoinV2() {
		return false
	}
	build, _ := p.BuildAndProbeChildren()
	if len(coreusage.ExtractCorrelatedCols4PhysicalPlan(build)) > 0 {
		return false
	}
	// The join conditions on the build side are evaluated while the hash table is built.
	return isRepeatable(p.LeftConditions) && isRepeatable(p.RightConditions) && returnsSameRowsEveryTime(build)
}

// isRepeatable returns true if evaluating the expressions again gives the same values and does
// nothing else: no RAND(), NEXTVAL(), SLEEP(), user variable or the like.
func isRepeatable[T expression.Expression](exprs []T) bool {
	for _, expr := range exprs {
		if !isRepeatableExpr(expr) {
			return false
		}
	}
	return true
}

func isRepeatableExpr(expr expression.Expression) bool {
	switch x := expr.(type) {
	case *expression.Column, *expression.CorrelatedColumn:
		return true
	case *expression.Constant:
		return x.DeferredExpr == nil || isRepeatableExpr(x.DeferredExpr)
	case *expression.ScalarFunction:
		if !expression.IsFunctionSafeToReuse(x.FuncName.L) {
			return false
		}
		return isRepeatable(x.GetArgs())
	}
	return false
}

func isRepeatableByItems(items []*util.ByItems) bool {
	for _, item := range items {
		if !isRepeatableExpr(item.Expr) {
			return false
		}
	}
	return true
}

func isRepeatableAgg(agg *BasePhysicalAgg) bool {
	for _, f := range agg.AggFuncs {
		if !isRepeatable(f.Args) || !isRepeatableByItems(f.OrderByItems) {
			return false
		}
	}
	return isRepeatable(agg.GroupByItems)
}

// returnsSameRowsEveryTime returns true if executing the plan again in the same statement returns
// the same rows and has no other effect, so that a hash table built from its rows can stand for a
// second execution. Only operators known here qualify: a plan with any other operator does not.
func returnsSameRowsEveryTime(p base.PhysicalPlan) bool {
	children := p.Children()
	switch x := p.(type) {
	case *PhysicalTableReader:
		children = []base.PhysicalPlan{x.TablePlan}
	case *PhysicalIndexReader:
		children = []base.PhysicalPlan{x.IndexPlan}
	case *PhysicalIndexLookUpReader:
		children = []base.PhysicalPlan{x.IndexPlan, x.TablePlan}
	case *PhysicalIndexMergeReader:
		children = append([]base.PhysicalPlan{x.TablePlan}, x.PartialPlansRaw...)
	case *PhysicalTableScan:
		if !isRepeatable(x.AccessCondition) || !isRepeatable(x.FilterCondition) || !isRepeatable(x.LateMaterializationFilterCondition) {
			return false
		}
	case *PhysicalIndexScan:
		if !isRepeatable(x.AccessCondition) {
			return false
		}
	case *PhysicalSelection:
		if !isRepeatable(x.Conditions) {
			return false
		}
	case *PhysicalProjection:
		if !isRepeatable(x.Exprs) {
			return false
		}
	case *PhysicalHashJoin:
		if !isRepeatable(x.LeftConditions) || !isRepeatable(x.RightConditions) || !isRepeatable(x.OtherConditions) {
			return false
		}
	case *PhysicalMergeJoin:
		if !isRepeatable(x.LeftConditions) || !isRepeatable(x.RightConditions) || !isRepeatable(x.OtherConditions) {
			return false
		}
	case *PhysicalHashAgg:
		if !isRepeatableAgg(&x.BasePhysicalAgg) {
			return false
		}
	case *PhysicalStreamAgg:
		if !isRepeatableAgg(&x.BasePhysicalAgg) {
			return false
		}
	case *PhysicalSort:
		if !isRepeatableByItems(x.ByItems) {
			return false
		}
	case *PhysicalTopN:
		if !isRepeatableByItems(x.ByItems) {
			return false
		}
	case *PhysicalLimit, *PhysicalUnionAll, *PhysicalTableDual, *PhysicalUnionScan, *PhysicalExchangeSender, *PhysicalExchangeReceiver:
	default:
		return false
	}
	for _, child := range children {
		if child == nil || !returnsSameRowsEveryTime(child) {
			return false
		}
	}
	return true
}

// CanReuseHashTableUnderApply returns true if this join is on the inner side of an Apply, probes with
// a side that depends on the outer row of the Apply and builds from a side that does not. The Apply
// executes its inner side once per outer row: the executor then builds the hash table for the first
// outer row only and keeps it for the later ones.
func (p *PhysicalHashJoin) CanReuseHashTableUnderApply() bool {
	// Other join types mark the rows of the hash table that were matched.
	if p.JoinType != base.InnerJoin {
		return false
	}
	if !p.SCtx().GetSessionVars().UseHashJoinV2 || !joinversion.IsHashJoinV2Supported() || !p.CanUseHashJoinV2() {
		return false
	}
	if p.StoreTp == kv.TiFlash {
		return false
	}
	build, probe := p.BuildAndProbeChildren()
	for i := range p.Children() {
		// A join on the inner side of an index join is executed by a new executor for every batch of the
		// index join: no executor is there to keep the hash table for the next outer row of the Apply.
		// The batches of one execution of the index join may share it (see CanShareHashTableInIndexJoin).
		if prop := p.childReqProp(i); prop != nil && prop.IndexJoinProp != nil {
			return false
		}
	}
	// Correlated columns exist only below an Apply.
	if len(coreusage.ExtractCorrelatedCols4PhysicalPlan(build)) > 0 ||
		len(coreusage.ExtractCorrelatedCols4PhysicalPlan(probe)) == 0 {
		return false
	}
	// The join conditions on the build side are evaluated while the hash table is built.
	return isRepeatable(p.LeftConditions) && isRepeatable(p.RightConditions) && returnsSameRowsEveryTime(build)
}

// CanShareHashTableInIndexJoin returns true if this join is on the inner side of an index join and the
// executors built for the batches of the index join can share one hash table. buildIdx is the child
// that does not read the batch: it must be the build side, and must not depend on an Apply either.
func (p *PhysicalHashJoin) CanShareHashTableInIndexJoin(buildIdx int) bool {
	// Other join types mark the rows of the hash table that were matched.
	if p.JoinType != base.InnerJoin || p.StoreTp == kv.TiFlash {
		return false
	}
	if !p.SCtx().GetSessionVars().UseHashJoinV2 || !joinversion.IsHashJoinV2Supported() || !p.CanUseHashJoinV2() {
		return false
	}
	build, _ := p.BuildAndProbeChildren()
	if build != p.Children()[buildIdx] || len(coreusage.ExtractCorrelatedCols4PhysicalPlan(build)) > 0 {
		return false
	}
	// The join conditions on the build side are evaluated while the hash table is built.
	return isRepeatable(p.LeftConditions) && isRepeatable(p.RightConditions) && returnsSameRowsEveryTime(build)
}

// BuildsOnceInIndexJoin returns true if this join is on the inner side of an index join, probes with
// the side that looks up the outer rows of the index join and builds from the other side. The index
// join then builds the hash table once and shares it between its batches of outer rows.
func (p *PhysicalHashJoin) BuildsOnceInIndexJoin() bool {
	return p.IndexJoinOuterRowsForBuildOnce() > 0
}

// childReqProp is GetChildReqProps for a join that may have been built without the properties.
func (p *PhysicalHashJoin) childReqProp(idx int) *property.PhysicalProperty {
	if idx >= len(p.childrenReqProps) {
		return nil
	}
	return p.childrenReqProps[idx]
}

// IndexJoinOuterRowsForBuildOnce returns the row count of the outer side of the index join if
// BuildsOnceInIndexJoin, and 0 otherwise.
func (p *PhysicalHashJoin) IndexJoinOuterRowsForBuildOnce() float64 {
	buildIdx := 0
	if build, _ := p.BuildAndProbeChildren(); build == p.Children()[1] {
		buildIdx = 1
	}
	buildProp, probeProp := p.childReqProp(buildIdx), p.childReqProp(1-buildIdx)
	if buildProp == nil || probeProp == nil || buildProp.IndexJoinProp != nil || probeProp.IndexJoinProp == nil {
		return 0
	}
	if !p.CanShareHashTableInIndexJoin(buildIdx) {
		return 0
	}
	return max(probeProp.IndexJoinProp.OuterRowCnt, 1)
}

// ContainsCTETable returns true if the plan reads the working table of a recursive CTE.
func ContainsCTETable(p base.PhysicalPlan) bool {
	if _, ok := p.(*PhysicalCTETable); ok {
		return true
	}
	for _, child := range p.Children() {
		if ContainsCTETable(child) {
			return true
		}
	}
	return false
}

// CanTiFlashUseHashJoinV2 returns if current join is supported by hash join v2 in TiFlash
func (p *PhysicalHashJoin) CanTiFlashUseHashJoinV2(sctx base.PlanContext) bool {
	vars := sctx.GetSessionVars()
	if !joinversion.IsOptimizedVersion(vars.TiFlashHashJoinVersion) {
		return false
	}
	// spill is not supported yet
	if vars.TiFlashMaxBytesBeforeExternalJoin > 0 || (vars.TiFlashMaxQueryMemoryPerNode > 0 && vars.TiFlashQuerySpillRatio > 0) {
		return false
	}
	switch p.JoinType {
	case base.InnerJoin:
		// null aware join is not supported yet
		if len(p.LeftNAJoinKeys) > 0 {
			return false
		}
		// cross join is not supported
		if len(p.LeftJoinKeys) == 0 {
			return false
		}
		// NullEQ is not supported yet
		for _, value := range p.IsNullEQ {
			if value {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// Clone implements op.PhysicalPlan interface.
func (p *PhysicalHashJoin) Clone(newCtx base.PlanContext) (base.PhysicalPlan, error) {
	cloned := new(PhysicalHashJoin)
	cloned.SetSCtx(newCtx)
	base, err := p.BasePhysicalJoin.CloneWithSelf(newCtx, cloned)
	if err != nil {
		return nil, err
	}
	cloned.BasePhysicalJoin = *base
	cloned.Concurrency = p.Concurrency
	cloned.UseOuterToBuild = p.UseOuterToBuild
	for _, c := range p.EqualConditions {
		cloned.EqualConditions = append(cloned.EqualConditions, c.Clone().(*expression.ScalarFunction))
	}
	for _, c := range p.NAEqualConditions {
		cloned.NAEqualConditions = append(cloned.NAEqualConditions, c.Clone().(*expression.ScalarFunction))
	}
	for _, rf := range p.runtimeFilterList {
		clonedRF := rf.Clone()
		cloned.runtimeFilterList = append(cloned.runtimeFilterList, clonedRF)
	}
	return cloned, nil
}

// ExplainInfo implements Plan interface.
func (p *PhysicalHashJoin) ExplainInfo() string {
	return p.explainInfo(false)
}

// ExplainNormalizedInfo implements Plan interface.
func (p *PhysicalHashJoin) ExplainNormalizedInfo() string {
	return p.explainInfo(true)
}

func (p *PhysicalHashJoin) explainInfo(normalized bool) string {
	sortedExplainExpressionList := expression.SortedExplainExpressionList
	if normalized {
		sortedExplainExpressionList = func(_ expression.EvalContext, exprs []expression.Expression) []byte {
			return expression.SortedExplainNormalizedExpressionList(exprs)
		}
	}
	redact := p.SCtx().GetSessionVars().PlanRedactLog()
	buffer := new(strings.Builder)

	if len(p.EqualConditions) == 0 {
		if len(p.NAEqualConditions) == 0 {
			buffer.WriteString("CARTESIAN ")
		} else {
			buffer.WriteString("Null-aware ")
		}
	}

	buffer.WriteString(p.JoinType.String())
	explainJoinLeftSide(buffer, p.JoinType.IsInnerJoin(), normalized, p.Children()[0])
	evalCtx := p.SCtx().GetExprCtx().GetEvalCtx()
	if len(p.EqualConditions) > 0 {
		if normalized {
			buffer.WriteString(", equal:")
			buffer.Write(expression.SortedExplainNormalizedScalarFuncList(p.EqualConditions))
		} else {
			buffer.WriteString(", equal:[")
			for i, EqualConditions := range p.EqualConditions {
				if i != 0 {
					buffer.WriteString(" ")
				}
				buffer.WriteString(EqualConditions.StringWithCtx(evalCtx, redact))
			}
			buffer.WriteString("]")
		}
	}
	if len(p.NAEqualConditions) > 0 {
		if normalized {
			buffer.WriteString(", equal:")
			buffer.Write(expression.SortedExplainNormalizedScalarFuncList(p.NAEqualConditions))
		} else {
			buffer.WriteString(", equal:[")
			for i, NAEqualCondition := range p.NAEqualConditions {
				if i != 0 {
					buffer.WriteString(" ")
				}
				buffer.WriteString(NAEqualCondition.StringWithCtx(evalCtx, redact))
			}
			buffer.WriteString("]")
		}
	}
	if len(p.LeftConditions) > 0 {
		if normalized {
			buffer.WriteString(", left cond:")
			buffer.Write(expression.SortedExplainNormalizedExpressionList(p.LeftConditions))
		} else {
			buffer.WriteString(", left cond:[")
			for i, LeftConditions := range p.LeftConditions {
				if i != 0 {
					buffer.WriteString(" ")
				}
				buffer.WriteString(LeftConditions.StringWithCtx(evalCtx, redact))
			}
			buffer.WriteString("]")
		}
	}
	if len(p.RightConditions) > 0 {
		buffer.WriteString(", right cond:")
		buffer.Write(sortedExplainExpressionList(evalCtx, p.RightConditions))
	}
	if len(p.OtherConditions) > 0 {
		buffer.WriteString(", other cond:")
		buffer.Write(sortedExplainExpressionList(evalCtx, p.OtherConditions))
	}
	if p.TiFlashFineGrainedShuffleStreamCount > 0 {
		fmt.Fprintf(buffer, ", stream_count: %d", p.TiFlashFineGrainedShuffleStreamCount)
	}

	// for runtime filter
	if len(p.runtimeFilterList) > 0 {
		buffer.WriteString(", runtime filter:")
		for i, runtimeFilter := range p.runtimeFilterList {
			if i != 0 {
				buffer.WriteString(", ")
			}
			buffer.WriteString(runtimeFilter.ExplainInfo(true, evalCtx))
		}
	}
	return buffer.String()
}

// ExtractCorrelatedCols implements op.PhysicalPlan interface.
func (p *PhysicalHashJoin) ExtractCorrelatedCols() []*expression.CorrelatedColumn {
	corCols := make([]*expression.CorrelatedColumn, 0, len(p.EqualConditions)+len(p.NAEqualConditions)+len(p.LeftConditions)+len(p.RightConditions)+len(p.OtherConditions))
	for _, fun := range p.EqualConditions {
		corCols = append(corCols, expression.ExtractCorColumns(fun)...)
	}
	for _, fun := range p.NAEqualConditions {
		corCols = append(corCols, expression.ExtractCorColumns(fun)...)
	}
	for _, fun := range p.LeftConditions {
		corCols = append(corCols, expression.ExtractCorColumns(fun)...)
	}
	for _, fun := range p.RightConditions {
		corCols = append(corCols, expression.ExtractCorColumns(fun)...)
	}
	for _, fun := range p.OtherConditions {
		corCols = append(corCols, expression.ExtractCorColumns(fun)...)
	}
	return corCols
}

// GetCost computes cost of hash join operator itself.
func (p *PhysicalHashJoin) GetCost(lCnt, rCnt float64, _ bool, costFlag uint64) float64 {
	return utilfuncp.GetCost4PhysicalHashJoin(p, lCnt, rCnt, costFlag)
}

// GetPlanCostVer1 calculates the cost of the plan if it has not been calculated yet and returns the cost.
func (p *PhysicalHashJoin) GetPlanCostVer1(taskType property.TaskType,
	option *costusage.PlanCostOption) (float64, error) {
	return utilfuncp.GetPlanCostVer14PhysicalHashJoin(p, taskType, option)
}

// GetPlanCostVer2 returns the plan-cost of this sub-plan, which is:
// plan-cost = build-child-cost + probe-child-cost +
// build-hash-cost + build-filter-cost +
// (probe-filter-cost + probe-hash-cost) / concurrency
func (p *PhysicalHashJoin) GetPlanCostVer2(taskType property.TaskType,
	option *costusage.PlanCostOption, _ ...bool) (costusage.CostVer2, error) {
	return utilfuncp.GetPlanCostVer24PhysicalHashJoin(p, taskType, option)
}

// MemoryUsage return the memory usage of PhysicalHashJoin
func (p *PhysicalHashJoin) MemoryUsage() (sum int64) {
	if p == nil {
		return
	}

	sum = p.BasePhysicalJoin.MemoryUsage() + size.SizeOfUint + size.SizeOfSlice + size.SizeOfBool*2 + size.SizeOfUint8

	for _, expr := range p.EqualConditions {
		sum += expr.MemoryUsage()
	}
	for _, expr := range p.NAEqualConditions {
		sum += expr.MemoryUsage()
	}
	return
}

// RightIsBuildSide return true when right side is build side
func (p *PhysicalHashJoin) RightIsBuildSide() bool {
	if p.UseOuterToBuild {
		return p.InnerChildIdx == 0
	}
	return p.InnerChildIdx != 0
}

// ResolveIndicesItself resolve indices for PhyicalPlan itself
func (p *PhysicalHashJoin) ResolveIndicesItself() (err error) {
	lSchema := p.Children()[0].Schema()
	rSchema := p.Children()[1].Schema()
	ctx := p.SCtx()
	for i, fun := range p.EqualConditions {
		lArg, err := fun.GetArgs()[0].ResolveIndices(lSchema)
		if err != nil {
			return err
		}
		p.LeftJoinKeys[i] = lArg.(*expression.Column)
		rArg, err := fun.GetArgs()[1].ResolveIndices(rSchema)
		if err != nil {
			return err
		}
		p.RightJoinKeys[i] = rArg.(*expression.Column)
		p.EqualConditions[i] = expression.NewFunctionInternal(ctx.GetExprCtx(), fun.FuncName.L, fun.GetStaticType(), lArg, rArg).(*expression.ScalarFunction)
	}
	for i, fun := range p.NAEqualConditions {
		lArg, err := fun.GetArgs()[0].ResolveIndices(lSchema)
		if err != nil {
			return err
		}
		p.LeftNAJoinKeys[i] = lArg.(*expression.Column)
		rArg, err := fun.GetArgs()[1].ResolveIndices(rSchema)
		if err != nil {
			return err
		}
		p.RightNAJoinKeys[i] = rArg.(*expression.Column)
		p.NAEqualConditions[i] = expression.NewFunctionInternal(ctx.GetExprCtx(), fun.FuncName.L, fun.GetStaticType(), lArg, rArg).(*expression.ScalarFunction)
	}
	for i, expr := range p.LeftConditions {
		p.LeftConditions[i], err = expr.ResolveIndices(lSchema)
		if err != nil {
			return err
		}
	}
	for i, expr := range p.RightConditions {
		p.RightConditions[i], err = expr.ResolveIndices(rSchema)
		if err != nil {
			return err
		}
	}

	mergedSchema := expression.MergeSchema(lSchema, rSchema)

	for i, expr := range p.OtherConditions {
		p.OtherConditions[i], err = expr.ResolveIndices(mergedSchema)
		if err != nil {
			return err
		}
	}

	colsNeedResolving := p.Schema().Len()
	// The last output column of this two join is the generated column to indicate whether the row is matched or not.
	if p.JoinType == base.LeftOuterSemiJoin || p.JoinType == base.AntiLeftOuterSemiJoin {
		colsNeedResolving--
	}
	// To avoid that two plan shares the same column slice.
	shallowColSlice := make([]*expression.Column, p.Schema().Len())
	copy(shallowColSlice, p.Schema().Columns)
	p.SetSchema(expression.NewSchema(shallowColSlice...))
	foundCnt := 0

	// Here we want to resolve all join schema columns directly as a merged schema, and you know same name
	// col in join schema should be separately redirected to corresponded same col in child schema. But two
	// column sets are **NOT** always ordered, see comment: https://github.com/pingcap/tidb/pull/45831#discussion_r1481031471
	// we are using mapping mechanism instead of moving j forward.
	marked := make([]bool, mergedSchema.Len())
	for i := range colsNeedResolving {
		findIdx := -1
		for j := range mergedSchema.Columns {
			if !p.Schema().Columns[i].EqualColumn(mergedSchema.Columns[j]) || marked[j] {
				continue
			}
			// resolve to a same unique id one, and it not being marked.
			findIdx = j
			break
		}
		if findIdx != -1 {
			// valid one.
			p.Schema().Columns[i] = p.Schema().Columns[i].Clone().(*expression.Column)
			p.Schema().Columns[i].Index = findIdx
			marked[findIdx] = true
			foundCnt++
		}
	}
	if foundCnt < colsNeedResolving {
		return errors.Errorf("Some columns of %v cannot find the reference from its child(ren)", p.ExplainID().String())
	}
	return
}

// ResolveIndices implements Plan interface.
func (p *PhysicalHashJoin) ResolveIndices() (err error) {
	err = p.PhysicalSchemaProducer.ResolveIndices()
	if err != nil {
		return err
	}
	return p.ResolveIndicesItself()
}

// ToPB implements PhysicalPlan ToPB interface.
func (p *PhysicalHashJoin) ToPB(ctx *base.BuildPBContext, storeType kv.StoreType) (*tipb.Executor, error) {
	client := ctx.GetClient()

	if len(p.LeftJoinKeys) > 0 && len(p.LeftNAJoinKeys) > 0 {
		return nil, errors.Errorf("join key and na join key can not both exist")
	}

	isNullAwareSemiJoin := len(p.LeftNAJoinKeys) > 0
	var leftJoinKeys, rightJoinKeys []*expression.Column
	if isNullAwareSemiJoin {
		leftJoinKeys = p.LeftNAJoinKeys
		rightJoinKeys = p.RightNAJoinKeys
	} else {
		leftJoinKeys = p.LeftJoinKeys
		rightJoinKeys = p.RightJoinKeys
	}

	leftKeys := make([]expression.Expression, 0, len(leftJoinKeys))
	rightKeys := make([]expression.Expression, 0, len(rightJoinKeys))
	for _, leftKey := range leftJoinKeys {
		leftKeys = append(leftKeys, leftKey)
	}
	for _, rightKey := range rightJoinKeys {
		rightKeys = append(rightKeys, rightKey)
	}

	lChildren, err := p.Children()[0].ToPB(ctx, storeType)
	if err != nil {
		return nil, errors.Trace(err)
	}
	rChildren, err := p.Children()[1].ToPB(ctx, storeType)
	if err != nil {
		return nil, errors.Trace(err)
	}

	evalCtx := ctx.GetExprCtx().GetEvalCtx()
	left, err := expression.ExpressionsToPBList(evalCtx, leftKeys, client)
	if err != nil {
		return nil, err
	}
	right, err := expression.ExpressionsToPBList(evalCtx, rightKeys, client)
	if err != nil {
		return nil, err
	}

	leftConditions, err := expression.ExpressionsToPBList(evalCtx, p.LeftConditions, client)
	if err != nil {
		return nil, err
	}
	rightConditions, err := expression.ExpressionsToPBList(evalCtx, p.RightConditions, client)
	if err != nil {
		return nil, err
	}

	var otherConditionsInJoin expression.CNFExprs
	var otherEqConditionsFromIn expression.CNFExprs
	// For anti-semi and outer-semi joins, equal conditions from `in` clauses need
	// null-aware handling (distinct from ordinary residual predicates) in TiFlash.
	if p.JoinType == base.AntiSemiJoin || p.JoinType == base.AntiLeftOuterSemiJoin || p.JoinType == base.LeftOuterSemiJoin {
		for _, condition := range p.OtherConditions {
			if expression.IsEQCondFromIn(condition) {
				otherEqConditionsFromIn = append(otherEqConditionsFromIn, condition)
			} else {
				otherConditionsInJoin = append(otherConditionsInJoin, condition)
			}
		}
	} else {
		otherConditionsInJoin = p.OtherConditions
	}
	otherConditions, err := expression.ExpressionsToPBList(evalCtx, otherConditionsInJoin, client)
	if err != nil {
		return nil, err
	}
	otherEqConditions, err := expression.ExpressionsToPBList(evalCtx, otherEqConditionsFromIn, client)
	if err != nil {
		return nil, err
	}

	pbJoinType := tipb.JoinType_TypeInnerJoin
	switch p.JoinType {
	case base.LeftOuterJoin:
		pbJoinType = tipb.JoinType_TypeLeftOuterJoin
	case base.RightOuterJoin:
		pbJoinType = tipb.JoinType_TypeRightOuterJoin
	case base.FullOuterJoin:
		pbJoinType = tipb.JoinType_TypeFullOuterJoin
	case base.SemiJoin:
		pbJoinType = tipb.JoinType_TypeSemiJoin
	case base.AntiSemiJoin:
		pbJoinType = tipb.JoinType_TypeAntiSemiJoin
	case base.LeftOuterSemiJoin:
		pbJoinType = tipb.JoinType_TypeLeftOuterSemiJoin
	case base.AntiLeftOuterSemiJoin:
		pbJoinType = tipb.JoinType_TypeAntiLeftOuterSemiJoin
	}

	var equalConditions []*expression.ScalarFunction
	if isNullAwareSemiJoin {
		equalConditions = p.NAEqualConditions
	} else {
		equalConditions = p.EqualConditions
	}
	probeFiledTypes := make([]*tipb.FieldType, 0, len(equalConditions))
	buildFiledTypes := make([]*tipb.FieldType, 0, len(equalConditions))
	for _, equalCondition := range equalConditions {
		retType := equalCondition.RetType.Clone()
		chs, coll := equalCondition.CharsetAndCollation()
		retType.SetCharset(chs)
		retType.SetCollate(coll)
		ty, err := expression.ToPBFieldTypeWithCheck(retType, storeType)
		if err != nil {
			return nil, errors.Trace(err)
		}
		probeFiledTypes = append(probeFiledTypes, ty)
		buildFiledTypes = append(buildFiledTypes, ty)
	}

	// runtime filter
	rfListPB, err := RuntimeFilterListToPB(ctx, p.runtimeFilterList, client)
	if err != nil {
		return nil, errors.Trace(err)
	}
	join := &tipb.Join{
		JoinType:                pbJoinType,
		JoinExecType:            tipb.JoinExecType_TypeHashJoin,
		InnerIdx:                int64(p.InnerChildIdx),
		LeftJoinKeys:            left,
		RightJoinKeys:           right,
		ProbeTypes:              probeFiledTypes,
		BuildTypes:              buildFiledTypes,
		LeftConditions:          leftConditions,
		RightConditions:         rightConditions,
		OtherConditions:         otherConditions,
		OtherEqConditionsFromIn: otherEqConditions,
		Children:                []*tipb.Executor{lChildren, rChildren},
		IsNullAwareSemiJoin:     &isNullAwareSemiJoin,
		RuntimeFilterList:       rfListPB,
		IsNullEq:                p.IsNullEQ,
	}

	executorID := p.ExplainID().String()
	return &tipb.Executor{
		Tp:                            tipb.ExecType_TypeJoin,
		Join:                          join,
		ExecutorId:                    &executorID,
		FineGrainedShuffleStreamCount: p.TiFlashFineGrainedShuffleStreamCount,
		FineGrainedShuffleBatchSize:   ctx.TiFlashFineGrainedShuffleBatchSize,
	}, nil
}
