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
	"fmt"
	"math"
	"slices"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/executor/join/joinversion"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/planner/cardinality"
	"github.com/pingcap/tidb/pkg/planner/cascades/memo"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/cost"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/planner/property"
	"github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/planner/util/fixcontrol"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/statistics"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	h "github.com/pingcap/tidb/pkg/util/hint"
	"github.com/pingcap/tidb/pkg/util/intest"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/ranger"
	"go.uber.org/zap"
)

const (
	indexJoinPruneMinProbeRows = 100000.0
	indexJoinPruneMinBuildRows = 100.0
)

// exhaustPhysicalPlans generates all possible plans that can match the required property.
// It will return:
// 1. All possible plans that can match the required property.
// 2. Whether the SQL hint can work. Return true if there is no hint.
func exhaustPhysicalPlans(lp base.LogicalPlan, prop *property.PhysicalProperty) (physicalPlans [][]base.PhysicalPlan, hintCanWork bool, err error) {
	var ops []base.PhysicalPlan

	switch x := lp.(type) {
	case *logicalop.LogicalCTE:
		ops, hintCanWork, err = physicalop.ExhaustPhysicalPlans4LogicalCTE(x, prop)
	case *logicalop.LogicalSort:
		ops, hintCanWork, err = physicalop.ExhaustPhysicalPlans4LogicalSort(x, prop)
	case *logicalop.LogicalTopN:
		// ExhaustPhysicalPlans4LogicalTopN return PhysicalLimit and PhysicalTopN in different slice.
		// So we can always choose limit plan with pushdown when comparing with a limit plan without pushdown directly,
		// and choose a better plan by checking their cost when comparing a limit plan and a topn plan.
		return physicalop.ExhaustPhysicalPlans4LogicalTopN(x, prop)
	case *logicalop.LogicalLock:
		ops, hintCanWork, err = physicalop.ExhaustPhysicalPlans4LogicalLock(x, prop)
	case *logicalop.LogicalJoin:
		ops, hintCanWork, err = exhaustPhysicalPlans4LogicalJoin(x, prop)
	case *logicalop.LogicalApply:
		ops, hintCanWork, err = exhaustPhysicalPlans4LogicalApply(x, prop)
	case *logicalop.LogicalLimit:
		ops, hintCanWork, err = physicalop.ExhaustPhysicalPlans4LogicalLimit(x, prop)
	case *logicalop.LogicalWindow:
		ops, hintCanWork, err = physicalop.ExhaustPhysicalPlans4LogicalWindow(x, prop)
	case *logicalop.LogicalExpand:
		ops, hintCanWork, err = physicalop.ExhaustPhysicalPlans4LogicalExpand(x, prop)
	case *logicalop.LogicalUnionAll:
		ops, hintCanWork, err = physicalop.ExhaustPhysicalPlans4LogicalUnionAll(x, prop)
	case *logicalop.LogicalSequence:
		ops, hintCanWork, err = physicalop.ExhaustPhysicalPlans4LogicalSequence(x, prop)
	case *logicalop.LogicalSelection:
		ops, hintCanWork, err = physicalop.ExhaustPhysicalPlans4LogicalSelection(x, prop)
	case *logicalop.LogicalMaxOneRow:
		ops, hintCanWork, err = physicalop.ExhaustPhysicalPlans4LogicalMaxOneRow(x, prop)
	case *logicalop.LogicalUnionScan:
		ops, hintCanWork, err = physicalop.ExhaustPhysicalPlans4LogicalUnionScan(x, prop)
	case *logicalop.LogicalProjection:
		ops, hintCanWork, err = physicalop.ExhaustPhysicalPlans4LogicalProjection(x, prop)
	case *logicalop.LogicalAggregation:
		ops, hintCanWork, err = physicalop.ExhaustPhysicalPlans4LogicalAggregation(x, prop)
	case *logicalop.LogicalPartitionUnionAll:
		ops, hintCanWork, err = physicalop.ExhaustPhysicalPlans4LogicalPartitionUnionAll(x, prop)
	case *memo.GroupExpression:
		return memo.ExhaustPhysicalPlans4GroupExpression(x, prop)
	case *mockLogicalPlan4Test:
		ops, hintCanWork, err = ExhaustPhysicalPlans4MockLogicalPlan(x, prop)
	default:
		panic("unreachable")
	}

	if len(ops) == 0 || err != nil {
		return nil, hintCanWork, err
	}
	return [][]base.PhysicalPlan{ops}, hintCanWork, nil
}

func getHashJoins(super base.LogicalPlan, prop *property.PhysicalProperty) (joins []base.PhysicalPlan, forced bool) {
	return enumerateHashJoins(super, prop, false)
}

// hashJoinsAsOnlyChoice returns the hash joins of a join that merge join cannot run, when hash
// join is disabled by the NO_HASH_JOIN hint or by tidb_opt_enable_hash_join = OFF. The hash
// join still competes on cost with an index join, so the warning for the hint states the rule,
// not the plan that is chosen.
func hashJoinsAsOnlyChoice(super base.LogicalPlan, prop *property.PhysicalProperty) []base.PhysicalPlan {
	_, p := base.GetGEAndLogicalOp[*logicalop.LogicalJoin](super)
	if !prop.IsSortItemEmpty() || !physicalop.ShouldSkipHashJoin(p) {
		return nil
	}
	hashJoins, _ := enumerateHashJoins(super, prop, true)
	if len(hashJoins) > 0 && p.PreferJoinType&h.PreferNoHashJoin > 0 {
		p.SCtx().GetSessionVars().StmtCtx.SetHintWarning(
			"The NO_HASH_JOIN hint does not apply to a join that merge join cannot execute")
	}
	return hashJoins
}

// enumerateHashJoins enumerates the hash joins of a join. With onlyChoice set, the caller has
// found no other implementation of the join, so the NO_HASH_JOIN hint and
// tidb_opt_enable_hash_join = OFF do not remove them.
func enumerateHashJoins(super base.LogicalPlan, prop *property.PhysicalProperty, onlyChoice bool) (joins []base.PhysicalPlan, forced bool) {
	ge, p := base.GetGEAndLogicalOp[*logicalop.LogicalJoin](super)

	// A hash join normally promises no order, but it can deliver the order of its probe
	// side: the executor probes on all of its workers and returns the results in the
	// order the probe chunks were fetched. canKeepProbeOrder decides whether that is
	// admissible here; when it is not, this join cannot satisfy prop at all and we bail
	// out just like an ordinary hash join.
	keepProbeOrder, probeIsLeft := false, false
	if !prop.IsSortItemEmpty() {
		keepProbeOrder, probeIsLeft = canKeepProbeOrder(ge, super, p, prop)
		if !keepProbeOrder {
			return
		}
	}

	// The hint warnings below say whether a hint is applicable to this join at all, which
	// has nothing to do with the property being enumerated. A join is enumerated once per
	// distinct property, so emitting them from every call would repeat them; keep them on
	// the sort-free call, which is the only one that used to reach this code.
	warnAboutHint := func(reason string) {
		if prop.IsSortItemEmpty() {
			p.SCtx().GetSessionVars().StmtCtx.SetHintWarning(reason)
		}
	}

	forceLeftToBuild := ((p.PreferJoinType & h.PreferLeftAsHJBuild) > 0) || ((p.PreferJoinType & h.PreferRightAsHJProbe) > 0)
	forceRightToBuild := ((p.PreferJoinType & h.PreferRightAsHJBuild) > 0) || ((p.PreferJoinType & h.PreferLeftAsHJProbe) > 0)
	if forceLeftToBuild && forceRightToBuild {
		warnAboutHint("Conflicting HASH_JOIN_BUILD and HASH_JOIN_PROBE hints detected. " +
			"Both sides cannot be specified to use the same table. Please review the hints")
		forceLeftToBuild = false
		forceRightToBuild = false
	}
	appendHashJoins := func(hjs []*physicalop.PhysicalHashJoin) {
		for _, join := range hjs {
			joins = append(joins, join)
		}
	}
	joins = make([]base.PhysicalPlan, 0, 2)
	switch p.JoinType {
	case base.SemiJoin, base.AntiSemiJoin:
		leftJoinKeys, _, isNullEQ, _ := p.GetJoinKeys()
		leftNAJoinKeys, _ := p.GetNAJoinKeys()
		if p.SCtx().GetSessionVars().UseHashJoinV2 && joinversion.IsHashJoinV2Supported() && physicalop.CanUseHashJoinV2(p.JoinType, leftJoinKeys, isNullEQ, leftNAJoinKeys) {
			if !forceLeftToBuild {
				appendHashJoins(getHashJoin(ge, p, prop, 1, false, keepProbeOrder, probeIsLeft))
			}
			if !forceRightToBuild {
				appendHashJoins(getHashJoin(ge, p, prop, 1, true, keepProbeOrder, probeIsLeft))
			}
		} else {
			appendHashJoins(getHashJoin(ge, p, prop, 1, false, keepProbeOrder, probeIsLeft))
			if forceLeftToBuild || forceRightToBuild {
				warnAboutHint(fmt.Sprintf(
					"The HASH_JOIN_BUILD and HASH_JOIN_PROBE hints are not supported for %s with hash join version 1. "+
						"Please remove these hints",
					p.JoinType))
				forceLeftToBuild = false
				forceRightToBuild = false
			}
		}
	case base.LeftOuterSemiJoin, base.AntiLeftOuterSemiJoin:
		appendHashJoins(getHashJoin(ge, p, prop, 1, false, keepProbeOrder, probeIsLeft))
		if forceLeftToBuild || forceRightToBuild {
			warnAboutHint(fmt.Sprintf(
				"HASH_JOIN_BUILD and HASH_JOIN_PROBE hints are not supported for %s because the build side is fixed. "+
					"Please remove these hints",
				p.JoinType))
			forceLeftToBuild = false
			forceRightToBuild = false
		}
	case base.LeftOuterJoin:
		if !forceLeftToBuild {
			appendHashJoins(getHashJoin(ge, p, prop, 1, false, keepProbeOrder, probeIsLeft))
		}
		if !forceRightToBuild {
			appendHashJoins(getHashJoin(ge, p, prop, 1, true, keepProbeOrder, probeIsLeft))
		}
	case base.RightOuterJoin:
		if !forceLeftToBuild {
			appendHashJoins(getHashJoin(ge, p, prop, 0, true, keepProbeOrder, probeIsLeft))
		}
		if !forceRightToBuild {
			appendHashJoins(getHashJoin(ge, p, prop, 0, false, keepProbeOrder, probeIsLeft))
		}
	case base.InnerJoin:
		if forceLeftToBuild {
			appendHashJoins(getHashJoin(ge, p, prop, 0, false, keepProbeOrder, probeIsLeft))
		} else if forceRightToBuild {
			appendHashJoins(getHashJoin(ge, p, prop, 1, false, keepProbeOrder, probeIsLeft))
		} else {
			appendHashJoins(getHashJoin(ge, p, prop, 1, false, keepProbeOrder, probeIsLeft))
			appendHashJoins(getHashJoin(ge, p, prop, 0, false, keepProbeOrder, probeIsLeft))
		}
	case base.FullOuterJoin:
		// For full outer join in the root phase, always use the regular
		// hash join probe path. Build side is still chosen by cost / hints.
		if forceLeftToBuild {
			appendHashJoins(getHashJoin(ge, p, prop, 0, false, keepProbeOrder, probeIsLeft))
		} else if forceRightToBuild {
			appendHashJoins(getHashJoin(ge, p, prop, 1, false, keepProbeOrder, probeIsLeft))
		} else {
			appendHashJoins(getHashJoin(ge, p, prop, 1, false, keepProbeOrder, probeIsLeft))
			appendHashJoins(getHashJoin(ge, p, prop, 0, false, keepProbeOrder, probeIsLeft))
		}
	}

	forced = (p.PreferJoinType&h.PreferHashJoin > 0) || forceLeftToBuild || forceRightToBuild
	shouldSkipHashJoin := physicalop.ShouldSkipHashJoin(p)
	// Hash join is the only implementation of a null-aware join.
	if !forced && shouldSkipHashJoin && !p.IsNAAJ() && !onlyChoice {
		return nil, false
	} else if forced && shouldSkipHashJoin {
		warnAboutHint(
			"A conflict between the HASH_JOIN hint and the NO_HASH_JOIN hint, " +
				"or the tidb_opt_enable_hash_join system variable, the HASH_JOIN hint will take precedence.")
	}
	return
}

// hashJoinV2BuildRowOverhead is the memory hash join v2 keeps for a build row on top of
// the row's data: the next-row pointer in the row, its hash value, its start offset and
// its valid-key position in the row table segment (8 bytes each), and its slot in the
// hash table, whose length is rounded up to a power of two (8 to 16 bytes).
const hashJoinV2BuildRowOverhead = 48

// keepProbeOrderMaxOutputFraction is the largest part of its estimated output that an
// order-preserving hash join may be asked for. The join pays off by stopping early: when
// most of its output is wanted, most of the probe side is read anyway, an ordered scan of
// it is slower than an unordered one, and a hash join under a TopN is the better plan.
const keepProbeOrderMaxOutputFraction = 0.5

// semiJoinRowCountByKeyNDV estimates the output of a semi or anti semi join from the
// number of distinct join key values on both sides, assuming that the keys of the side
// with fewer values are contained in the other side's. It returns false when there is
// nothing to base the estimate on, which includes pseudo statistics: their distinct value
// counts follow from the row counts alone and say nothing about how the keys overlap.
//
// The row count of these joins in the logical plan is a fixed fraction of the left side
// whatever the right side holds, which cannot tell an anti join that keeps most rows from
// one that keeps none. That matters to an order-preserving join, which is only worth it
// when enough rows come out for the parent to stop early.
func semiJoinRowCountByKeyNDV(p *logicalop.LogicalJoin, leftStats, rightStats *property.StatsInfo,
	leftSchema, rightSchema *expression.Schema) (float64, bool) {
	leftKeys, rightKeys, _, _ := p.GetJoinKeys()
	if len(leftKeys) == 0 || leftStats == nil || rightStats == nil {
		return 0, false
	}
	if leftStats.StatsVersion == statistics.PseudoVersion || rightStats.StatsVersion == statistics.PseudoVersion {
		return 0, false
	}
	leftNDV, _ := cardinality.EstimateColsNDVWithMatchedLen(p.SCtx(), leftKeys, leftSchema, leftStats)
	rightNDV, _ := cardinality.EstimateColsNDVWithMatchedLen(p.SCtx(), rightKeys, rightSchema, rightStats)
	if leftNDV <= 0 || rightNDV <= 0 {
		return 0, false
	}
	matched := min(1, rightNDV/leftNDV)
	if p.JoinType == base.AntiSemiJoin {
		return leftStats.RowCount * (1 - matched), true
	}
	return leftStats.RowCount * matched, true
}

// orderedHashJoinBuildBytes estimates the memory the hash table of an order-preserving
// hash join takes for the given build side. It is 0 when there is nothing to estimate from.
func orderedHashJoinBuildBytes(buildStats *property.StatsInfo, buildSchema *expression.Schema) float64 {
	if buildStats == nil || buildSchema == nil {
		return 0
	}
	return buildStats.RowCount * (getAvgRowSize(buildStats, buildSchema.Columns) + hashJoinV2BuildRowOverhead)
}

// orderedHashJoinFitsMemQuota reports whether a hash table of buildBytes fits in the
// memory quota the statement runs under. That is the quota of a MEMORY_QUOTA hint when
// the statement has one, as in ExecStmt, and tidb_mem_quota_query otherwise. A quota of
// zero or less means no limit.
func orderedHashJoinFitsMemQuota(sessionQuota int64, stmtHints *h.StmtHints, buildBytes float64) bool {
	quota := sessionQuota
	if stmtHints != nil && stmtHints.HasMemQuotaHint {
		quota = stmtHints.MemQuotaQuery
	}
	return quota <= 0 || buildBytes <= float64(quota)
}

// maxOrderedHashJoinBuildBytes returns the largest orderedHashJoinBuildBytes among the
// order-preserving hash joins of plan, or 0 when it has none.
func maxOrderedHashJoinBuildBytes(plan base.PhysicalPlan) float64 {
	var maxBytes float64
	switch p := plan.(type) {
	case nil:
		return 0
	case *physicalop.PhysicalHashJoin:
		if p.KeepProbeOrder {
			// The build side of an order-preserving join is always its inner side.
			build := p.Children()[p.InnerChildIdx]
			maxBytes = orderedHashJoinBuildBytes(build.StatsInfo(), build.Schema())
		}
	case *physicalop.PhysicalCTE:
		maxBytes = max(maxOrderedHashJoinBuildBytes(p.SeedPlan), maxOrderedHashJoinBuildBytes(p.RecurPlan))
	}
	for _, child := range plan.Children() {
		maxBytes = max(maxBytes, maxOrderedHashJoinBuildBytes(child))
	}
	return maxBytes
}

// canKeepProbeOrder reports whether an order-preserving hash join may be generated for
// prop, and if so whether the probe side has to be the left child.
//
// A hash join delivers its joined rows in probe-row order as long as (a) the results of
// the probe chunks are returned in the order the chunks were fetched, whichever probe
// worker handled them, (b) every output row is produced while probing, and (c) the probe
// walks the rows of a chunk once, emitting each row's output before moving on.
//
// Requirement (a) is met by the executor: the probe workers run in parallel and
// HashJoinCtxV2.orderedResultQueue hands their results to the parent in fetch order.
//
// Requirement (b) rules out any build side that is also the outer side: those joins emit
// their unmatched build rows from the row table once probing is over, appending them after
// rows that should sort before them. That half of the contract is enforced in getHashJoin,
// which refuses useOuterToBuild.
//
// Requirement (c) is what excludes the outer joins even when the probe side is the outer
// side. outerJoinProbe.probeForInnerSideBuild fills the chunk with the matched rows for a
// batch of probe rows and only then calls buildResultForNotMatchedRows to append that same
// batch's null-extended rows, so a non-matching probe row surfaces after later matching
// ones. The join types listed below are the ones whose probe emits strictly in ascending
// probe-row index: innerJoinProbe, the right-side-build paths of semiJoinProbe and
// antiSemiJoinProbe, and leftOuterSemiJoinProbe.buildResult (whose build side is fixed to
// the right). The semi paths only hold for right-side build, which useOuterToBuild already
// guarantees.
//
// Only hash join v2 implements ordered probing (see HashJoinCtxV2.orderedResultQueue).
// If this join would fall back to hash join v1 the executor ignores KeepProbeOrder entirely
// and the output order is undefined, so v2 admissibility is a hard precondition here rather
// than something the executor can compensate for.
//
// Note that no attempt is made to guess whether some other operator - a merge join, say -
// could serve the order more cheaply. Both alternatives are enumerated for the same prop
// and the cost model picks between them.
func canKeepProbeOrder(ge base.GroupExpression, super base.LogicalPlan, p *logicalop.LogicalJoin, prop *property.PhysicalProperty) (keep bool, probeIsLeft bool) {
	if prop.ExpectedCnt > p.StatsInfo().RowCount*keepProbeOrderMaxOutputFraction {
		// The parent wants most of the rows, so most of the probe side has to be read
		// either way and keeping its order buys little, while the join gives up spilling
		// for it. The enforcer path enumerates an ordinary hash join under a Sort for
		// this case. Only a parent that stops early, which is the same condition that
		// shrinks the probe side's ExpectedCnt in adjustStatsAndGetJoin, makes the trade
		// worthwhile.
		return false, false
	}
	sessVars := p.SCtx().GetSessionVars()
	if !sessVars.UseHashJoinV2 || !joinversion.IsHashJoinV2Supported() {
		return false, false
	}
	leftJoinKeys, _, isNullEQ, _ := p.GetJoinKeys()
	leftNAJoinKeys, _ := p.GetNAJoinKeys()
	if !physicalop.CanUseHashJoinV2(p.JoinType, leftJoinKeys, isNullEQ, leftNAJoinKeys) {
		return false, false
	}
	switch p.JoinType {
	case base.InnerJoin, base.SemiJoin, base.AntiSemiJoin,
		base.LeftOuterSemiJoin, base.AntiLeftOuterSemiJoin:
	default:
		return false, false
	}
	leftStats, rightStats, leftSchema, rightSchema := getJoinChildStatsAndSchema(ge, super)
	if leftSchema == nil || rightSchema == nil {
		return false, false
	}
	fromLeft, fromRight := false, false
	for _, item := range prop.SortItems {
		switch {
		case leftSchema.Contains(item.Col):
			fromLeft = true
		case rightSchema.Contains(item.Col):
			fromRight = true
		default:
			// Produced by neither child, so no child can be asked for this order.
			return false, false
		}
	}
	if fromLeft == fromRight {
		// The order either spans both children or came from neither of them.
		return false, false
	}
	// An order-preserving join cannot spill, because spilled partitions are probed after
	// the rest. Where an ordinary hash join would spill and finish, this one exceeds the
	// memory quota. So it is not offered when the hash table of the build side alone is
	// estimated not to fit in the quota.
	buildStats, buildSchema := rightStats, rightSchema
	if !fromLeft {
		buildStats, buildSchema = leftStats, leftSchema
	}
	if !orderedHashJoinFitsMemQuota(sessVars.MemQuotaQuery, &sessVars.StmtCtx.StmtHints, orderedHashJoinBuildBytes(buildStats, buildSchema)) {
		return false, false
	}
	if p.JoinType == base.SemiJoin || p.JoinType == base.AntiSemiJoin {
		// Apply the early-stop condition to the key-based estimate as well. An anti join
		// whose build side holds every probe key returns nothing, so its parent never
		// stops early and the whole probe side is read in order.
		if rows, ok := semiJoinRowCountByKeyNDV(p, leftStats, rightStats, leftSchema, rightSchema); ok &&
			prop.ExpectedCnt > rows*keepProbeOrderMaxOutputFraction {
			return false, false
		}
	}
	// Everything else allows the join here, so the switch is what decides.
	sessVars.RecordRelevantOptVar(vardef.TiDBOptHashJoinKeepOrder)
	if !sessVars.HashJoinKeepOrder {
		return false, false
	}
	return true, fromLeft
}

func getHashJoin(ge base.GroupExpression, p *logicalop.LogicalJoin, prop *property.PhysicalProperty, innerIdx int, useOuterToBuild bool, keepProbeOrder bool, probeIsLeft bool) []*physicalop.PhysicalHashJoin {
	var stats0, stats1 *property.StatsInfo
	if ge != nil {
		stats0, stats1, _, _ = ge.GetJoinChildStatsAndSchema()
	} else {
		stats0, stats1, _, _ = p.GetJoinChildStatsAndSchema()
	}

	// With useOuterToBuild the build side is the outer side, so the executor appends the
	// unmatched build rows once probing is over; probe order would not survive that. Only
	// the inner-as-build shapes can carry the order, and there the probe side is 1-innerIdx.
	probeIdx := 1 - innerIdx
	if keepProbeOrder {
		if useOuterToBuild {
			return nil
		}
		if probeIsLeft != (probeIdx == 0) {
			// This build-side choice puts the wrong child on the probe side.
			return nil
		}
	}

	var outerStats *property.StatsInfo
	if 1-innerIdx == 0 {
		outerStats = stats0
	} else {
		outerStats = stats1
	}
	newTwoBaseProps := func() [2]*property.PhysicalProperty {
		props := [2]*property.PhysicalProperty{
			{ExpectedCnt: math.MaxFloat64, CTEProducerStatus: prop.CTEProducerStatus, NoCopPushDown: prop.NoCopPushDown},
			{ExpectedCnt: math.MaxFloat64, CTEProducerStatus: prop.CTEProducerStatus, NoCopPushDown: prop.NoCopPushDown},
		}
		// If preserving order, pass the sort items down to the probe side child.
		if keepProbeOrder {
			props[probeIdx].SortItems = prop.SortItems
		}
		return props
	}
	adjustStatsAndGetJoin := func(chReqProps [2]*property.PhysicalProperty) *physicalop.PhysicalHashJoin {
		if prop.ExpectedCnt < p.StatsInfo().RowCount {
			// Under a small LIMIT the join stops early, so the probe side is asked for a
			// proportionally smaller count. For an order-preserving join probeIdx equals
			// 1-innerIdx, so this is also what pays for the early stop in the cost model:
			// the probe child is planned and costed for the reduced count.
			expCntScale := prop.ExpectedCnt / p.StatsInfo().RowCount
			chReqProps[1-innerIdx].ExpectedCnt = outerStats.RowCount * expCntScale
		}
		hashJoin := physicalop.NewPhysicalHashJoin(p, innerIdx, useOuterToBuild, p.StatsInfo().ScaleByExpectCnt(p.SCtx().GetSessionVars(), prop.ExpectedCnt), chReqProps[0], chReqProps[1])
		hashJoin.SetSchema(p.Schema())
		// Build and probe both run at full concurrency; the executor restores the
		// probe-row order itself when it sees KeepProbeOrder.
		hashJoin.KeepProbeOrder = keepProbeOrder
		return hashJoin
	}
	res := make([]*physicalop.PhysicalHashJoin, 0, 2)
	if prop.IndexJoinProp != nil {
		// enumeration for push index join prop to one side.
		for childIdx := range []int{0, 1} {
			chReqProps := newTwoBaseProps()
			ijp := prop.IndexJoinProp.CloneEssentialFields()
			chReqProps[childIdx].IndexJoinProp = ijp
			res = append(res, adjustStatsAndGetJoin(chReqProps))
		}
		return res
	}
	chReqProps := newTwoBaseProps()
	res = append(res, adjustStatsAndGetJoin(chReqProps))
	return res
}

// constructIndexHashJoinStatic is used to enumerate current a physical index hash join with undecided inner plan. Via index join prop
// pushed down to the inner side, the inner plans will check the admission of valid indexJoinProp and enumerate admitted inner
// operator. This function is quite similar with constructIndexJoinStatic.
func constructIndexHashJoinStatic(
	p *logicalop.LogicalJoin,
	prop *property.PhysicalProperty,
	outerIdx int,
	indexJoinProp *property.IndexJoinRuntimeProp,
	outerStats *property.StatsInfo,
) []base.PhysicalPlan {
	// new one index join with the same index join prop pushed down.
	indexJoins := constructIndexJoinStatic(p, prop, outerIdx, indexJoinProp, outerStats)
	indexHashJoins := make([]base.PhysicalPlan, 0, len(indexJoins))
	for _, plan := range indexJoins {
		join := plan.(*physicalop.PhysicalIndexJoin)
		indexHashJoin := physicalop.PhysicalIndexHashJoin{
			PhysicalIndexJoin: *join,
			// Prop is empty means that the parent operator does not need the
			// join operator to provide any promise of the output order.
			KeepOuterOrder: !prop.IsSortItemEmpty(),
		}.Init(p.SCtx())
		indexHashJoins = append(indexHashJoins, indexHashJoin)
	}
	return indexHashJoins
}

// constructIndexJoinStatic is used to enumerate a physical index join with undecided inner plan. Via index join prop
// pushed down to the inner side, the inner plans will check the admission of valid indexJoinProp and enumerate admitted inner
// operators. This function is quite similar with constructIndexJoin, differing in the following part:
//
// Since constructIndexJoin will fill the physicalIndexJoin with runtime details (adjusting keys, hash-keys, moving eq
// conditions into other conditions because the underlying ds couldn't use them, etc.) — because previously the index join
// enumeration could see the complete index chosen result after the inner task is built — the refactored version here can
// only see the info it owns at static enumeration time. That's why we call the function constructIndexJoinStatic.
//
// The indexJoinProp is passed down to the inner side; it contains the runtime constant inner key used to build the
// underlying index/pk range. When the inner side is built bottom-up, it returns the indexJoinInfo, which contains the
// runtime information this physical index join needs. That's why we introduce the second function completePhysicalIndexJoin,
// which fills physicalIndexJoin with all runtime information it lacks in the static enumeration phase.
func constructIndexJoinStatic(
	p *logicalop.LogicalJoin,
	prop *property.PhysicalProperty,
	outerIdx int,
	indexJoinProp *property.IndexJoinRuntimeProp,
	outerStats *property.StatsInfo,
) []base.PhysicalPlan {
	joinType := p.JoinType
	var (
		innerJoinKeys []*expression.Column
		outerJoinKeys []*expression.Column
		isNullEQ      []bool
	)
	if outerIdx == 0 {
		outerJoinKeys, innerJoinKeys, isNullEQ, _ = p.GetJoinKeys()
	} else {
		innerJoinKeys, outerJoinKeys, isNullEQ, _ = p.GetJoinKeys()
	}
	chReqProps := make([]*property.PhysicalProperty, 2)
	chReqProps[outerIdx] = &property.PhysicalProperty{TaskTp: property.RootTaskType,
		ExpectedCnt:       physicalop.CalcChildExpectedCnt(p.SCtx(), prop.ExpectedCnt, !prop.IsSortItemEmpty(), outerStats.RowCount, p.StatsInfo().RowCount),
		SortItems:         prop.SortItems,
		CTEProducerStatus: prop.CTEProducerStatus,
		NoCopPushDown:     prop.NoCopPushDown,
	}

	// inner side should pass down the indexJoinProp, which contains the runtime constant inner key, which is used to build the underlying index/pk range.
	chReqProps[1-outerIdx] = &property.PhysicalProperty{TaskTp: property.RootTaskType, ExpectedCnt: math.MaxFloat64,
		CTEProducerStatus: prop.CTEProducerStatus, IndexJoinProp: indexJoinProp, NoCopPushDown: prop.NoCopPushDown}

	// Some runtime details depend on the indexJoinInfo produced by the inner side,
	// so we defer them to completePhysicalIndexJoin after the inner task is built.

	baseJoin := physicalop.BasePhysicalJoin{
		InnerChildIdx:   1 - outerIdx,
		LeftConditions:  p.LeftConditions,
		RightConditions: p.RightConditions,
		// for static enumeration here, we just pass down the original other conditions
		OtherConditions: p.OtherConditions,
		JoinType:        joinType,
		// for static enumeration here, we just pass down the original outerJoinKeys, innerJoinKeys, isNullEQ
		OuterJoinKeys: outerJoinKeys,
		InnerJoinKeys: innerJoinKeys,
		IsNullEQ:      isNullEQ,
		DefaultValues: p.DefaultValues,
	}

	join := physicalop.PhysicalIndexJoin{
		BasePhysicalJoin: baseJoin,
		// for static enumeration here, we don't need to fill inner plan anymore.
		// for static enumeration here, the KeyOff2IdxOff, Ranges, CompareFilters, OuterHashKeys, InnerHashKeys are
		// waiting for attach2Task's complement after see the inner plan's indexJoinInfo returned by underlying ds.
		//
		// for static enumeration here, we just pass down the original equal condition for condition adjustment rather
		// depend on the original logical join node.
		EqualConditions: p.EqualConditions,
		// Only count candidates that keep the original Apply outer/inner order.
		FromDecorrelatedApply: p.FromDecorrelatedApply && outerIdx == 0,
	}.Init(p.SCtx(), p.StatsInfo().ScaleByExpectCnt(p.SCtx().GetSessionVars(), prop.ExpectedCnt), p.QueryBlockOffset(), chReqProps...)
	join.SetSchema(p.Schema())
	return []base.PhysicalPlan{join}
}

// completePhysicalIndexJoin
// as you see, completePhysicalIndexJoin is called in attach2Task, when the inner plan of a physical index join or a
// physical index hash join is built bottom-up. Then indexJoin info is passed bottom-up within the Task to be filled.
// completePhysicalIndexJoin will fill physicalIndexJoin about all the runtime information it lacks in static enumeration
// phase.
// There are several things to be filled:
// 1. ranges:
// as the old comment said: when inner plan is TableReader, the parameter `ranges` will be nil. Because pk
// only have one column. So all of its range is generated during execution time. So set a new ranges{} when it is nil.
//
// 2. KeyOff2IdxOffs: fill the keyOff2IdxOffs' -1 and refill the eq condition back to other conditions and adjust inner
// or outer keys and info.KeyOff2IdxOff has been used above to re-derive newInnerKeys, newOuterKeys, newIsNullEQ,
// newOtherConds, newKeyOff.
//
//	physic.IsNullEQ = newIsNullEQ
//	physic.InnerJoinKeys = newInnerKeys
//	physic.OuterJoinKeys = newOuterKeys
//	physic.OtherConditions = newOtherConds
//	physic.KeyOff2IdxOff = newKeyOff
//
// 3. OuterHashKeys, InnerHashKeys:
// for indexHashJoin, those not used EQ condition which has been moved into the new other-conditions can be extracted out
// to build the hash table to avoid lazy evaluation as other conditions.
//
//  4. Info's Ranges, IdxColLens, CompareFilters:
//     the underlying ds chosen path's ranges, idxColLens, and compareFilters.
//     physic.Ranges = info.Ranges
//     physic.IdxColLens = info.IdxColLens
//     physic.CompareFilters = info.CompareFilters
func completePhysicalIndexJoin(physic *physicalop.PhysicalIndexJoin, rt *physicalop.RootTask, innerS, outerS *expression.Schema, extractOtherEQ bool) base.PhysicalPlan {
	info := rt.IndexJoinInfo
	// runtime fill back ranges
	if info.Ranges == nil {
		info.Ranges = ranger.Ranges{} // empty range
	}
	// set the new key off according to the index join info's keyOff2IdxOff
	newKeyOff := make([]int, 0, len(info.KeyOff2IdxOff))
	// IsNullEQ & InnerJoinKeys & OuterJoinKeys in physic may change.
	newIsNullEQ := make([]bool, 0, len(physic.IsNullEQ))
	newInnerKeys := make([]*expression.Column, 0, len(physic.InnerJoinKeys))
	newOuterKeys := make([]*expression.Column, 0, len(physic.OuterJoinKeys))
	// OtherCondition may change because EQ can be leveraged in hash table retrieve.
	newOtherConds := make([]expression.Expression, len(physic.OtherConditions), len(physic.OtherConditions)+len(physic.EqualConditions))
	copy(newOtherConds, physic.OtherConditions)
	for keyOff, idxOff := range info.KeyOff2IdxOff {
		// if the keyOff is not used in the index join, we need to move the equal condition back to other conditions to eval them.
		if info.KeyOff2IdxOff[keyOff] < 0 {
			newOtherConds = append(newOtherConds, physic.EqualConditions[keyOff])
			continue
		}
		// collecting the really used inner keys, outer keys, isNullEQ, and keyOff2IdxOff.
		newInnerKeys = append(newInnerKeys, physic.InnerJoinKeys[keyOff])
		newOuterKeys = append(newOuterKeys, physic.OuterJoinKeys[keyOff])
		newIsNullEQ = append(newIsNullEQ, physic.IsNullEQ[keyOff])
		newKeyOff = append(newKeyOff, idxOff)
	}

	// we can use the `col <eq> col` in new `OtherCondition` to build the hashtable to avoid the unnecessary calculating.
	// for indexHashJoin, those not used EQ condition which has been moved into new other-conditions can be extracted out
	// to build the hash table.
	var outerHashKeys, innerHashKeys []*expression.Column
	outerHashKeys, innerHashKeys = make([]*expression.Column, len(newOuterKeys)), make([]*expression.Column, len(newInnerKeys))
	// used innerKeys and outerKeys can surely be the hashKeys, besides that, the EQ in otherConds can also be used as hashKeys.
	copy(outerHashKeys, newOuterKeys)
	copy(innerHashKeys, newInnerKeys)
	for i := len(newOtherConds) - 1; extractOtherEQ && i >= 0; i = i - 1 {
		switch c := newOtherConds[i].(type) {
		case *expression.ScalarFunction:
			if c.FuncName.L == ast.EQ {
				lhs, rhs, ok := expression.IsColOpCol(c)
				if ok {
					if lhs.InOperand || rhs.InOperand {
						// if this other-cond is from a `[not] in` sub-query, do not convert it into eq-cond since
						// IndexJoin cannot deal with NULL correctly in this case; please see #25799 for more details.
						continue
					}
					// when it arrives here, we can sure that we got a EQ conditions and each side of them is a bare
					// column, while we don't know whether each of them comes from the inner or outer, so check it.
					outerSchema, innerSchema := outerS, innerS
					if outerSchema.Contains(lhs) && innerSchema.Contains(rhs) {
						outerHashKeys = append(outerHashKeys, lhs) // nozero
						innerHashKeys = append(innerHashKeys, rhs) // nozero
					} else if innerSchema.Contains(lhs) && outerSchema.Contains(rhs) {
						outerHashKeys = append(outerHashKeys, rhs) // nozero
						innerHashKeys = append(innerHashKeys, lhs) // nozero
					}
					// if not, this EQ function is useless, keep it in new other conditions.
					newOtherConds = slices.Delete(newOtherConds, i, i+1)
				}
			}
		default:
			continue
		}
	}
	// then, fill all newXXX runtime info back to the physic indexJoin.
	// info.KeyOff2IdxOff has been used above to derive newInnerKeys, newOuterKeys, newIsNullEQ, newOtherConds, newKeyOff.
	physic.IsNullEQ = newIsNullEQ
	physic.InnerJoinKeys = newInnerKeys
	physic.OuterJoinKeys = newOuterKeys
	physic.OtherConditions = newOtherConds
	physic.KeyOff2IdxOff = newKeyOff
	// the underlying ds chosen path's ranges, idxColLens, and compareFilters.
	physic.Ranges = info.Ranges
	physic.IdxColLens = info.IdxColLens
	physic.CompareFilters = info.CompareFilters
	// fill executing hashKeys, which containing inner/outer keys, and extracted EQ keys from otherConds if any.
	physic.OuterHashKeys = outerHashKeys
	physic.InnerHashKeys = innerHashKeys
	// the logical EqualConditions is not used anymore in later phase.
	physic.EqualConditions = nil
	// clear rootTask's indexJoinInfo in case of pushing upward, because physical index join is indexJoinInfo's consumer.
	rt.IndexJoinInfo = nil
	return physic
}

// enumerateIndexJoinByOuterIdx will enumerate temporary index joins by index join prop required for its inner child.
func enumerateIndexJoinByOuterIdx(super base.LogicalPlan, prop *property.PhysicalProperty, outerIdx int, enableRatioPrune bool) (joins []base.PhysicalPlan) {
	ge, p := base.GetGEAndLogicalOp[*logicalop.LogicalJoin](super)
	stats0, stats1, schema0, schema1 := getJoinChildStatsAndSchema(ge, p)
	var outerSchema *expression.Schema
	var outerStats *property.StatsInfo
	if outerIdx == 0 {
		outerSchema = schema0
		outerStats = stats0
	} else {
		outerSchema = schema1
		outerStats = stats1
	}
	// need same order
	all, _ := prop.AllSameOrder()
	// If the order by columns are not all from outer child, index join cannot promise the order.
	if !prop.AllColsFromSchema(outerSchema) || !all {
		return nil
	}
	var (
		innerJoinKeys []*expression.Column
		outerJoinKeys []*expression.Column
	)
	if outerIdx == 0 {
		outerJoinKeys, innerJoinKeys, _, _ = p.GetJoinKeys()
	} else {
		innerJoinKeys, outerJoinKeys, _, _ = p.GetJoinKeys()
	}
	// computed the avgInnerRowCnt
	var avgInnerRowCnt float64
	buildRows := 0.0
	if outerStats != nil {
		buildRows = outerStats.RowCount
	}
	if buildRows > 0 {
		count := buildRows
		avgInnerRowCnt = p.EqualCondOutCnt / count
	}
	if enableRatioPrune {
		p.SCtx().GetSessionVars().RecordRelevantOptVar(vardef.TiDBOptIndexJoinMaxScanRowsRatio)
	}
	if enableRatioPrune && shouldPruneIndexJoinByScanRatio(
		p.SCtx().GetSessionVars().IndexJoinMaxScanRowsRatio,
		buildRows,
		avgInnerRowCnt,
		p.Children()[outerIdx],
		p.Children()[1-outerIdx],
	) {
		return nil
	}
	// for pk path
	indexJoinPropTS := &property.IndexJoinRuntimeProp{
		OtherConditions: p.OtherConditions,
		InnerJoinKeys:   innerJoinKeys,
		OuterJoinKeys:   outerJoinKeys,
		AvgInnerRowCnt:  avgInnerRowCnt,
		TableRangeScan:  true,
	}
	// for normal index path
	indexJoinPropIS := &property.IndexJoinRuntimeProp{
		OtherConditions: p.OtherConditions,
		InnerJoinKeys:   innerJoinKeys,
		OuterJoinKeys:   outerJoinKeys,
		AvgInnerRowCnt:  avgInnerRowCnt,
		TableRangeScan:  false,
	}
	indexJoins := constructIndexJoinStatic(p, prop, outerIdx, indexJoinPropTS, outerStats)
	indexJoins = append(indexJoins, constructIndexJoinStatic(p, prop, outerIdx, indexJoinPropIS, outerStats)...)
	indexJoins = append(indexJoins, constructIndexHashJoinStatic(p, prop, outerIdx, indexJoinPropTS, outerStats)...)
	indexJoins = append(indexJoins, constructIndexHashJoinStatic(p, prop, outerIdx, indexJoinPropIS, outerStats)...)
	return indexJoins
}

func getProbeFullScanRowsForIndexJoinPrune(p base.LogicalPlan) float64 {
	stats := p.StatsInfo()
	if stats != nil && stats.HistColl != nil && stats.HistColl.RealtimeCount > 0 {
		return float64(stats.HistColl.RealtimeCount)
	}
	return 0
}

func hasPseudoStatsForIndexJoinPrune(p base.LogicalPlan) bool {
	stats := p.StatsInfo()
	return stats == nil || stats.HistColl == nil || stats.HistColl.Pseudo
}

// shouldPruneIndexJoinByScanRatio decides whether to drop index-join candidates by
// comparing estimated scan rows:
//
//	index-join scans ~= buildRows + buildRows*probeRowsOne
//	hash-join scans  ~= buildRows + innerFullScanRows
//
// We only apply this pruning when:
// 1) session threshold > 0,
// 2) build/probe stats are non-pseudo,
// 3) build/probe rows pass minimal gates to avoid over-pruning on tiny inputs.
// If indexJoinScanRows/hashJoinScanRows >= threshold, index join is considered too
// expensive in scan volume and gets pruned.
func shouldPruneIndexJoinByScanRatio(
	threshold, buildRows, probeRowsOne float64,
	build, probe base.LogicalPlan,
) bool {
	if threshold <= 0 || buildRows < indexJoinPruneMinBuildRows {
		return false
	}
	if hasPseudoStatsForIndexJoinPrune(build) || hasPseudoStatsForIndexJoinPrune(probe) {
		return false
	}
	innerFullScanRows := getProbeFullScanRowsForIndexJoinPrune(probe)
	if innerFullScanRows <= 0 {
		return false
	}
	indexJoinProbeRows := buildRows * probeRowsOne
	if indexJoinProbeRows < indexJoinPruneMinProbeRows {
		return false
	}
	indexJoinScanRows := buildRows + indexJoinProbeRows
	hashJoinScanRows := buildRows + innerFullScanRows
	if hashJoinScanRows <= 0 {
		return false
	}
	return indexJoinScanRows/hashJoinScanRows >= threshold
}

func checkOpSelfSatisfyPropTaskTypeRequirement(p base.LogicalPlan, prop *property.PhysicalProperty) bool {
	switch prop.TaskTp {
	case property.MppTaskType:
		// when parent operator ask current op to be mppTaskType, check operator itself here.
		return logicalop.CanSelfBeingPushedToCopImpl(p, kv.TiFlash)
	case property.CopSingleReadTaskType, property.CopMultiReadTaskType:
		return logicalop.CanSelfBeingPushedToCopImpl(p, kv.TiKV)
	default:
		return true
	}
}

// checkIndexJoinInnerTaskWithAgg checks if join key set is subset of group by items.
// Otherwise the aggregation group might be split into multiple groups by the join keys, which generate incorrect result.
// Current limitation:
// This check currently relies on UniqueID matching between:
// 1) columns extracted from GroupByItems, and
// 2) columns from DataSource that are used as inner join keys.
// It works for plain GROUP BY columns, but it is conservative for GROUP BY expressions or
// columns introduced/re-mapped by intermediate operators (for example, GROUP BY c1+c2).
// In those cases, semantically equivalent keys may carry different UniqueIDs, and columns
// nested inside expressions are deliberately not treated as grouping keys, so we may
// reject some valid index join plans (false negatives) to keep correctness.
// TODO: use FunctionDependency/equivalence reasoning to replace pure UniqueID subset matching.
func checkIndexJoinInnerTaskWithAgg(la *logicalop.LogicalAggregation, indexJoinProp *property.IndexJoinRuntimeProp) bool {
	// Only direct GROUP BY columns count as grouping keys. A column that merely
	// appears inside a GROUP BY expression (for example GROUP BY c2 % 2) does not
	// partition the groups by that column, so probing per join-key value would
	// still split a group across probes.
	groupByCols := make(map[int64]struct{}, len(la.GroupByItems))
	for _, item := range la.GroupByItems {
		if col, ok := item.(*expression.Column); ok {
			groupByCols[col.UniqueID] = struct{}{}
		}
	}

	var dataSourceSchema *expression.Schema
	var iterChild base.LogicalPlan = la
	for iterChild != nil {
		if ds, ok := iterChild.(*logicalop.DataSource); ok {
			dataSourceSchema = ds.Schema()
			break
		}
		if iterChild.Children() == nil || len(iterChild.Children()) != 1 {
			return false
		}
		iterChild = iterChild.Children()[0]
	}
	if dataSourceSchema == nil {
		return false
	}

	// Only check the inner keys that is from the DataSource, and newly generated keys like agg func or projection column
	// will not be considerted here. Because we only need to make sure the keys from DataSource is not split by group by,
	// and the newly generated keys will not cause the split.
	innerKeysFromDataSource := make(map[int64]struct{}, len(indexJoinProp.InnerJoinKeys))
	for _, key := range indexJoinProp.InnerJoinKeys {
		if expression.ExprFromSchema(key, dataSourceSchema) {
			innerKeysFromDataSource[key.UniqueID] = struct{}{}
		}
	}
	if len(innerKeysFromDataSource) > len(groupByCols) {
		return false
	}
	for keyColID := range innerKeysFromDataSource {
		if _, ok := groupByCols[keyColID]; !ok {
			return false
		}
	}
	return true
}

// admitIndexJoinInnerChildPattern checks whether the current logical operator can
// appear on the inner side of an index join build.
func admitIndexJoinInnerChildPattern(p base.LogicalPlan, indexJoinProp *property.IndexJoinRuntimeProp) bool {
	switch x := p.GetBaseLogicalPlan().(*logicalop.BaseLogicalPlan).Self().(type) {
	case *logicalop.DataSource:
		// DS that prefer tiFlash reading couldn't walk into index join.
		if x.PreferStoreType&h.PreferTiFlash != 0 {
			return false
		}
	case *logicalop.LogicalProjection, *logicalop.LogicalSelection:
		if !p.SCtx().GetSessionVars().EnableINLJoinInnerMultiPattern {
			return false
		}
	case *logicalop.LogicalJoin:
		if !p.SCtx().GetSessionVars().EnableINLJoinInnerMultiPattern {
			return false
		}
		if x.JoinType != base.InnerJoin {
			return false
		}
	case *logicalop.LogicalAggregation:
		if !p.SCtx().GetSessionVars().EnableINLJoinInnerMultiPattern {
			return false
		}
		if !checkIndexJoinInnerTaskWithAgg(x, indexJoinProp) {
			return false
		}

	case *logicalop.LogicalUnionScan:
	default: // index join inner side couldn't allow join, sort, limit, because they are Optimization Fence.
		return false
	}
	return true
}

// buildDataSource2IndexScanByIndexJoinProp builds an IndexScan as the inner child for an
// IndexJoin based on IndexJoinProp included in prop if possible.
func buildDataSource2IndexScanByIndexJoinProp(
	ds *logicalop.DataSource,
	prop *property.PhysicalProperty) base.Task {
	indexValid := func(path *util.AccessPath) bool {
		if path.IsTablePath() {
			return false
		}
		// If path is an MV index path like mvi(a, json, b), a prefix scan with range [1,1] on mvi can
		// return many index rows and break the handle-unique attribute here.
		//
		// The basic rule is that MV index can be and can only be accessed by indexMerge operator.
		// Partial index paths that remain here have already passed predicate checking.
		if !path.IsIndexJoinUnapplicable() {
			return true
		}
		return false
	}
	indexJoinResult, keyOff2IdxOff := getBestIndexJoinPathResultByProp(ds, prop.IndexJoinProp, indexValid)
	if indexJoinResult == nil {
		return base.InvalidTask
	}
	rangeInfo, maxOneRow := indexJoinPathGetRangeInfoAndMaxOneRow(ds.SCtx(), prop.IndexJoinProp.OuterJoinKeys, indexJoinResult)
	accessRowsFloor := indexJoinProbeAccessRowsFloor(ds, prop.IndexJoinProp, indexJoinResult)
	var innerTask base.Task
	var matchResult property.PhysicalPropMatchResult
	if !prop.IsSortItemEmpty() {
		matchResult, _ = matchProperty(ds, indexJoinResult.chosenPath, prop)
	}
	if matchResult == property.PropMatched {
		innerTask = constructDS2IndexScanTask(ds, indexJoinResult.chosenPath, indexJoinResult.chosenRanges.Range(), indexJoinResult.chosenRemained, indexJoinResult.idxOff2KeyOff, rangeInfo, true, prop.SortItems[0].Desc, prop.IndexJoinProp.AvgInnerRowCnt, accessRowsFloor, maxOneRow)
	} else {
		innerTask = constructDS2IndexScanTask(ds, indexJoinResult.chosenPath, indexJoinResult.chosenRanges.Range(), indexJoinResult.chosenRemained, indexJoinResult.idxOff2KeyOff, rangeInfo, false, false, prop.IndexJoinProp.AvgInnerRowCnt, accessRowsFloor, maxOneRow)
	}
	// since there is a possibility that inner task can't be built and the returned value is nil, we just return base.InvalidTask.
	if innerTask == nil {
		return base.InvalidTask
	}
	// prepare the index path chosen information and wrap them as IndexJoinInfo and fill back to CopTask.
	// here we don't need to construct physical index join here anymore, because we will encapsulate it bottom-up.
	// chosenPath and lastColManager of indexJoinResult should be returned to the caller (seen by index join to keep
	// index join aware of indexColLens and compareFilters).
	completeIndexJoinFeedBackInfo(innerTask.(*physicalop.CopTask), indexJoinResult, indexJoinResult.chosenRanges, keyOff2IdxOff)
	return innerTask
}

// buildDataSource2TableScanByIndexJoinProp builds a TableScan as the inner child for an
// IndexJoin if possible.
// If the inner side of an index join is a TableScan, only one tuple will be
// fetched from the inner side for every tuple from the outer side. This will be
// promised to be no worse than building IndexScan as the inner child.
func buildDataSource2TableScanByIndexJoinProp(
	ds *logicalop.DataSource,
	prop *property.PhysicalProperty) base.Task {
	var tblPath *util.AccessPath
	for _, path := range ds.PossibleAccessPaths {
		if path.IsTablePath() && path.StoreType == kv.TiKV {
			tblPath = path
			break
		}
	}
	if tblPath == nil {
		return base.InvalidTask
	}
	var keyOff2IdxOff []int
	var ranges ranger.MutableRanges = ranger.Ranges{}
	var innerTask base.Task
	var indexJoinResult *indexJoinPathResult
	if ds.TableInfo.IsCommonHandle {
		// For common handle tables, choose the matching path and ranges first.
		indexJoinResult, keyOff2IdxOff = getBestIndexJoinPathResultByProp(ds, prop.IndexJoinProp, func(path *util.AccessPath) bool { return path.IsCommonHandlePath })
		// if there is no chosen info, it means the leaf datasource couldn't even leverage this indexJoinProp, return InvalidTask.
		if indexJoinResult == nil {
			return base.InvalidTask
		}
		// prepare the range info with outer join keys, it shows like: [xxx] decided by:
		rangeInfo, maxOneRow := indexJoinPathGetRangeInfoAndMaxOneRow(ds.SCtx(), prop.IndexJoinProp.OuterJoinKeys, indexJoinResult)
		accessRowsFloor := indexJoinProbeAccessRowsFloor(ds, prop.IndexJoinProp, indexJoinResult)
		// construct the inner task with chosen path and ranges, note: it only for this leaf datasource.
		// like the normal way, we need to check whether the chosen path is matched with the prop, if so, we will set the `keepOrder` to true.
		if matchResult, _ := matchProperty(ds, indexJoinResult.chosenPath, prop); matchResult == property.PropMatched {
			innerTask = constructDS2TableScanTask(ds, indexJoinResult.chosenRanges.Range(), indexJoinResult.chosenRemained, indexJoinResult.chosenAccess, rangeInfo, true, !prop.IsSortItemEmpty() && prop.SortItems[0].Desc, prop.IndexJoinProp.AvgInnerRowCnt, accessRowsFloor, maxOneRow)
		} else {
			innerTask = constructDS2TableScanTask(ds, indexJoinResult.chosenRanges.Range(), indexJoinResult.chosenRemained, indexJoinResult.chosenAccess, rangeInfo, false, false, prop.IndexJoinProp.AvgInnerRowCnt, accessRowsFloor, maxOneRow)
		}
		ranges = indexJoinResult.chosenRanges
	} else {
		var (
			ok               bool
			chosenPath       *util.AccessPath
			newOuterJoinKeys []*expression.Column
			// note: pk col doesn't have mutableRanges, the global var(ranges) which will be handled as empty range in constructIndexJoin.
			localRanges ranger.Ranges
		)
		keyOff2IdxOff, newOuterJoinKeys, localRanges, chosenPath, ok = getIndexJoinIntPKPathInfo(ds, prop.IndexJoinProp.InnerJoinKeys, prop.IndexJoinProp.OuterJoinKeys, func(path *util.AccessPath) bool { return path.IsIntHandlePath })
		if !ok {
			return base.InvalidTask
		}
		// For IntHandle (integer primary key), it's always a unique match.
		maxOneRow := true
		rangeInfo := indexJoinIntPKRangeInfo(ds.SCtx().GetExprCtx().GetEvalCtx(), newOuterJoinKeys)
		var matchResult property.PhysicalPropMatchResult
		if !prop.IsSortItemEmpty() {
			matchResult, _ = matchProperty(ds, chosenPath, prop)
		}
		if matchResult == property.PropMatched {
			// The int handle is a single-column unique key, so the join key fully decides the range
			// and no rows-after-access floor applies.
			innerTask = constructDS2TableScanTask(ds, localRanges, ds.PushedDownConds, nil, rangeInfo, true, prop.SortItems[0].Desc, prop.IndexJoinProp.AvgInnerRowCnt, 0, maxOneRow)
		} else {
			innerTask = constructDS2TableScanTask(ds, localRanges, ds.PushedDownConds, nil, rangeInfo, false, false, prop.IndexJoinProp.AvgInnerRowCnt, 0, maxOneRow)
		}
	}
	// since there is a possibility that inner task can't be built and the returned value is nil, we just return base.InvalidTask.
	if innerTask == nil {
		return base.InvalidTask
	}
	// prepare the index path chosen information and wrap them as IndexJoinInfo and fill back to CopTask.
	// here we don't need to construct physical index join here anymore, because we will encapsulate it bottom-up.
	// chosenPath and lastColManager of indexJoinResult should be returned to the caller (seen by index join to keep
	// index join aware of indexColLens and compareFilters).
	completeIndexJoinFeedBackInfo(innerTask.(*physicalop.CopTask), indexJoinResult, ranges, keyOff2IdxOff)
	return innerTask
}

// completeIndexJoinFeedBackInfo completes the IndexJoinInfo for the innerTask.
// indexJoin
//
//	+--- outer child
//	+--- inner child (say: projection ------------> unionScan -------------> ds)
//	        <-------RootTask(IndexJoinInfo) <--RootTask(IndexJoinInfo) <--copTask(IndexJoinInfo)
//
// when we build the underlying datasource as table-scan, we will return wrap it and
// return as a CopTask, inside which the index join contains some index path chosen
// information which will be used in indexJoin execution runtime: ref IndexJoinInfo
// declaration for more information.
// the indexJoinInfo will be filled back to the innerTask, passed upward to RootTask
// once this copTask is converted to RootTask type, and finally end up usage in the
// indexJoin's attach2Task with calling completePhysicalIndexJoin.
func completeIndexJoinFeedBackInfo(innerTask *physicalop.CopTask, indexJoinResult *indexJoinPathResult, ranges ranger.MutableRanges, keyOff2IdxOff []int) {
	info := innerTask.IndexJoinInfo
	if info == nil {
		info = &physicalop.IndexJoinInfo{}
	}
	if indexJoinResult != nil {
		if indexJoinResult.chosenPath != nil {
			info.IdxColLens = indexJoinResult.chosenPath.IdxColLens
		}
		info.CompareFilters = indexJoinResult.lastColManager
	}
	info.Ranges = ranges
	info.KeyOff2IdxOff = keyOff2IdxOff
	// fill it back to the bottom-up Task.
	innerTask.IndexJoinInfo = info
}

// indexJoinProbeAccessRowsFloor returns a lower bound on the rows-after-access of an index join
// probe-side scan, or 0 when no adjustment applies. The row count passed to the inner scan tasks
// is derived from the join output cardinality, which accounts for ALL equality join conditions.
// When the chosen path builds ranges from only a subset of the join keys, the remaining equality
// conditions are evaluated at the join rather than at the scan, so each probe still reads every
// row matching the used key prefix: approximately (total row count / NDV of the used EQ columns).
// See #69974.
func indexJoinProbeAccessRowsFloor(ds *logicalop.DataSource, indexJoinProp *property.IndexJoinRuntimeProp, indexJoinResult *indexJoinPathResult) float64 {
	if indexJoinResult == nil || ds.TableStats == nil || indexJoinResult.eqUsedColsNDV <= 0 {
		return 0
	}
	// A range on the last used column narrows the scan beyond the EQ prefix, so the EQ-prefix NDV
	// would overestimate the scanned rows. Skip the adjustment in that case.
	if indexJoinResult.lastColIsRange || indexJoinResult.lastColManager != nil {
		return 0
	}
	usedKeys := make(map[int]struct{}, len(indexJoinProp.InnerJoinKeys))
	for idxOff, keyOff := range indexJoinResult.idxOff2KeyOff {
		if idxOff >= indexJoinResult.usedColsLen {
			break
		}
		if keyOff >= 0 {
			usedKeys[keyOff] = struct{}{}
		}
	}
	if len(usedKeys) >= len(indexJoinProp.InnerJoinKeys) {
		return 0
	}
	// This adjustment shares the Fix44855 switch with the NDV-based upper bound in
	// constructDS2IndexScanTask, but defaults to ON: setting 44855:OFF disables both.
	enabled := fixcontrol.GetBoolWithDefault(ds.SCtx().GetSessionVars().GetOptimizerFixControlMap(), fixcontrol.Fix44855, true)
	ds.SCtx().GetSessionVars().RecordRelevantOptFix(fixcontrol.Fix44855, "ON")
	if !enabled {
		return 0
	}
	return ds.TableStats.RowCount / indexJoinResult.eqUsedColsNDV
}

// constructDS2TableScanTask constructs the inner table scan task for index join.
func constructDS2TableScanTask(
	ds *logicalop.DataSource,
	ranges ranger.Ranges,
	filterConds []expression.Expression,
	accessConds []expression.Expression,
	rangeInfo string,
	keepOrder bool,
	desc bool,
	rowCount float64,
	accessRowsFloor float64,
	maxOneRow bool,
) base.Task {
	// If `ds.TableInfo.GetPartitionInfo() != nil`,
	// it means the data source is a partition table reader.
	// If the inner task need to keep order, the partition table reader can't satisfy it.
	if keepOrder && ds.TableInfo.GetPartitionInfo() != nil {
		return nil
	}
	ts := physicalop.PhysicalTableScan{
		Table:                                    ds.TableInfo,
		Columns:                                  ds.Columns,
		TableAsName:                              ds.TableAsName,
		DBName:                                   ds.DBName,
		FilterCondition:                          filterConds,
		Ranges:                                   ranges,
		RangeInfo:                                rangeInfo,
		KeepOrder:                                keepOrder,
		Desc:                                     desc,
		PhysicalTableID:                          ds.PhysicalTableID,
		TblCols:                                  ds.TblCols,
		TblColHists:                              ds.TblColHists,
		ForcedLateMaterializationFilterColumnIDs: slices.Clone(ds.TiFlashLMFilterColumnIDs),
	}.Init(ds.SCtx(), ds.QueryBlockOffset())
	ts.SetIsPartition(ds.PartitionDefIdx != nil)
	ts.SetSchema(ds.Schema().Clone())
	if rowCount <= 0 {
		rowCount = float64(1)
	}
	selectivity := float64(1)
	countAfterAccess := rowCount
	if len(ts.FilterCondition) > 0 {
		var err error
		selectivity, err = cardinality.Selectivity(ds.SCtx(), ds.TableStats.HistColl, ts.FilterCondition, ds.PossibleAccessPaths)
		if err != nil || selectivity <= 0 {
			logutil.BgLogger().Debug("unexpected selectivity, use selection factor", zap.Float64("selectivity", selectivity), zap.String("table", ts.TableAsName.L))
			selectivity = cost.SelectionFactor
		}
		// rowCount is computed from result row count of join, which has already accounted the filters on DataSource,
		// i.e, rowCount equals to `countAfterAccess * selectivity`.
		countAfterAccess = rowCount / selectivity
	}
	// The ranges only encode the join keys this path can use; equality conditions on the remaining
	// join keys are evaluated at the join, so the scan reads at least the rows matching the used prefix.
	countAfterAccess = math.Max(countAfterAccess, accessRowsFloor)
	// Only apply the 1-row limit when we can guarantee at most one row per outer row.
	// For CommonHandle, this requires matching ALL primary key columns with equality conditions.
	// For prefix scans (e.g., only matching first column of a composite PK), we trust the statistical estimation.
	finalRowCount := countAfterAccess
	if maxOneRow {
		finalRowCount = math.Min(1.0, countAfterAccess)
	}
	ts.SetStats(&property.StatsInfo{
		RowCount:     finalRowCount,
		StatsVersion: ds.StatsInfo().StatsVersion,
		// NDV would not be used in cost computation of IndexJoin, set leave it as default nil.
	})
	usedStats := ds.SCtx().GetSessionVars().StmtCtx.GetUsedStatsInfo(false)
	if usedStats != nil && usedStats.GetUsedInfo(ts.PhysicalTableID) != nil {
		ts.UsedStatsInfo = usedStats.GetUsedInfo(ts.PhysicalTableID)
	}
	copTask := &physicalop.CopTask{
		TablePlan:         ts,
		IndexPlanFinished: true,
		TblColHists:       ds.TblColHists,
		KeepOrder:         ts.KeepOrder,
	}
	copTask.PhysPlanPartInfo = buildPhysPlanPartInfo(ds)
	ts.PlanPartInfo = copTask.PhysPlanPartInfo
	var rootTaskConds []expression.Expression
	// For IndexJoin probe-side scans, predicates that contain very large IN-lists and are not part of
	// range construction can be expensive to execute in coprocessor. Keep them in TiDB.
	ts.FilterCondition, rootTaskConds = splitLargeInListFiltersForIndexJoinProbe(ts.FilterCondition, indexJoinProbeSideLargeInNotInThreshold)
	// Keep explicit probe-side selections for access predicates to preserve the previous
	// plan shape (`TableReader data:Selection`) even when those predicates are already used
	// to build ranges. This does not change range pruning or result correctness.
	// NOTE: only keep predicates that are fully evaluable on the inner schema. Correlated
	// access conditions (for example, `t2.col <= t1.col`) must not be attached here,
	// otherwise later schema checks may fail when validating/cop-pushing table filters.
	innerOnlyAccessConds := make([]expression.Expression, 0, len(accessConds))
	for _, cond := range accessConds {
		if expression.ExprFromSchema(cond, ds.Schema()) {
			innerOnlyAccessConds = append(innerOnlyAccessConds, cond)
		}
	}
	ts.FilterCondition = ranger.AppendConditionsIfNotExist(ds.SCtx().GetExprCtx().GetEvalCtx(), ts.FilterCondition, innerOnlyAccessConds)
	copTask.RootTaskConds = append(copTask.RootTaskConds, rootTaskConds...)
	selStats := ts.StatsInfo().Scale(ds.SCtx().GetSessionVars(), selectivity)
	addPushedDownSelection4PhysicalTableScan(ts, copTask, selStats, ds.AstIndexHints)
	return copTask
}

// splitLargeInListFiltersForIndexJoinProbe keeps most filters pushdown-able, but moves
// predicates that contain large IN-lists to root execution for IndexJoin probe-side scans.
func splitLargeInListFiltersForIndexJoinProbe(filters []expression.Expression, threshold int) (pushDownFilters, rootTaskFilters []expression.Expression) {
	if len(filters) == 0 || threshold <= 0 {
		return filters, nil
	}
	pushDownFilters = make([]expression.Expression, 0, len(filters))
	for _, filter := range filters {
		if containsLargeInList(filter, threshold) {
			rootTaskFilters = append(rootTaskFilters, filter)
			continue
		}
		pushDownFilters = append(pushDownFilters, filter)
	}
	return pushDownFilters, rootTaskFilters
}

// containsLargeInList checks whether an expression tree contains a large IN-list.
// This is intentionally recursive so predicates like `a = 1 OR b IN (...)` are also captured.
// NOTE: `NOT IN` is represented as `NOT(IN(...))`, so recursion naturally covers it.
func containsLargeInList(expr expression.Expression, threshold int) bool {
	inListLen := getInListLength(expr)
	if inListLen > threshold {
		return true
	}
	sf, ok := expr.(*expression.ScalarFunction)
	if !ok {
		return false
	}
	for _, arg := range sf.GetArgs() {
		if containsLargeInList(arg, threshold) {
			return true
		}
	}
	return false
}

// getInListLength returns the element count of `a IN (...)`.
// It returns -1 for non-IN predicates.
func getInListLength(filter expression.Expression) int {
	sf, ok := filter.(*expression.ScalarFunction)
	if !ok {
		return -1
	}
	if sf.FuncName.L == ast.In {
		return max(len(sf.GetArgs())-1, 0)
	}
	return -1
}

// getColsNDVLowerBoundFromHistColl tries to get a lower bound of the NDV of columns (whose uniqueIDs are colUIDs).
func getColsNDVLowerBoundFromHistColl(colUIDs []int64, histColl *statistics.HistColl) int64 {
	if len(colUIDs) == 0 || histColl == nil {
		return -1
	}

	// 1. Try to get NDV from column stats if it's a single column.
	if len(colUIDs) == 1 && histColl.ColNum() > 0 {
		uid := colUIDs[0]
		if colStats := histColl.GetCol(uid); colStats != nil && colStats.IsStatsInitialized() {
			return colStats.NDV
		}
	}

	slices.Sort(colUIDs)

	// 2. Try to get NDV from index stats.
	// Note that we don't need to specially handle prefix index here, because the NDV of a prefix index is
	// equal or less than the corresponding normal index, and that's safe here since we want a lower bound.
	for idxID, idxCols := range histColl.Idx2ColUniqueIDs {
		if len(idxCols) != len(colUIDs) {
			continue
		}
		orderedIdxCols := make([]int64, len(idxCols))
		copy(orderedIdxCols, idxCols)
		slices.Sort(orderedIdxCols)
		if !slices.Equal(orderedIdxCols, colUIDs) {
			continue
		}
		if idxStats := histColl.GetIdx(idxID); idxStats != nil && idxStats.IsStatsInitialized() {
			return idxStats.NDV
		}
	}

	// TODO: if there's an index that contains the expected columns, we can also make use of its NDV.
	// For example, NDV(a,b,c) / NDV(c) is a safe lower bound of NDV(a,b).

	// 3. If we still haven't got an NDV, we use the maximum NDV in the column stats as a lower bound.
	maxNDV := int64(-1)
	for _, uid := range colUIDs {
		colStats := histColl.GetCol(uid)
		if colStats == nil || !colStats.IsStatsInitialized() {
			continue
		}
		maxNDV = max(maxNDV, colStats.NDV)
	}
	return maxNDV
}

// constructDS2IndexScanTask constructs the inner index scan task for index join.
func constructDS2IndexScanTask(
	ds *logicalop.DataSource,
	path *util.AccessPath,
	ranges ranger.Ranges,
	filterConds []expression.Expression,
	idxOffset2joinKeyOffset []int,
	rangeInfo string,
	keepOrder bool,
	desc bool,
	rowCount float64,
	accessRowsFloor float64,
	maxOneRow bool,
) base.Task {
	// If `ds.TableInfo.GetPartitionInfo() != nil`,
	// it means the data source is a partition table reader.
	// If the inner task need to keep order, the partition table reader can't satisfy it.
	if keepOrder && ds.TableInfo.GetPartitionInfo() != nil {
		return nil
	}
	is := physicalop.PhysicalIndexScan{
		Table:            ds.TableInfo,
		TableAsName:      ds.TableAsName,
		DBName:           ds.DBName,
		Columns:          ds.Columns,
		Index:            path.Index,
		IdxCols:          path.IdxCols,
		IdxColLens:       path.IdxColLens,
		DataSourceSchema: ds.Schema(),
		KeepOrder:        keepOrder,
		Ranges:           ranges,
		RangeInfo:        rangeInfo,
		Desc:             desc,
		IsPartition:      ds.PartitionDefIdx != nil,
		PhysicalTableID:  ds.PhysicalTableID,
		TblColHists:      ds.TblColHists,
		PkIsHandleCol:    ds.GetPKIsHandleCol(),
	}.Init(ds.SCtx(), ds.QueryBlockOffset())

	is.SetNoncacheableReason(path.NoncacheableReason)

	cop := &physicalop.CopTask{
		IndexPlan:   is,
		TblColHists: ds.TblColHists,
		TblCols:     ds.TblCols,
		KeepOrder:   is.KeepOrder,
	}
	cop.PhysPlanPartInfo = buildPhysPlanPartInfo(ds)
	if !path.IsSingleScan {
		// On this way, it's double read case.
		ts := physicalop.PhysicalTableScan{
			Columns:                                  ds.Columns,
			Table:                                    is.Table,
			TableAsName:                              ds.TableAsName,
			DBName:                                   ds.DBName,
			PhysicalTableID:                          ds.PhysicalTableID,
			TblCols:                                  ds.TblCols,
			TblColHists:                              ds.TblColHists,
			ForcedLateMaterializationFilterColumnIDs: slices.Clone(ds.TiFlashLMFilterColumnIDs),
		}.Init(ds.SCtx(), ds.QueryBlockOffset())
		ts.SetSchema(is.DataSourceSchema.Clone())
		ts.SetIsPartition(ds.PartitionDefIdx != nil)
		if ds.TableInfo.IsCommonHandle {
			commonHandle := ds.HandleCols.(*util.CommonHandleCols)
			for _, col := range commonHandle.GetColumns() {
				if ts.Schema().ColumnIndex(col) == -1 {
					ts.Schema().Append(col)
					ts.Columns = append(ts.Columns, col.ToInfo())
					cop.NeedExtraProj = true
				}
			}
		}
		// We set `StatsVersion` here and fill other fields in `(*copTask).finishIndexPlan`. Since `copTask.IndexPlan` may
		// change before calling `(*copTask).finishIndexPlan`, we don't know the stats information of `ts` currently and on
		// the other hand, it may be hard to identify `StatsVersion` of `ts` in `(*copTask).finishIndexPlan`.
		ts.SetStats(&property.StatsInfo{StatsVersion: ds.TableStats.StatsVersion})
		usedStats := ds.SCtx().GetSessionVars().StmtCtx.GetUsedStatsInfo(false)
		if usedStats != nil && usedStats.GetUsedInfo(ts.PhysicalTableID) != nil {
			ts.UsedStatsInfo = usedStats.GetUsedInfo(ts.PhysicalTableID)
		}
		// If inner cop task need keep order, the extraHandleCol should be set.
		if cop.KeepOrder && !ds.TableInfo.IsCommonHandle {
			var needExtraProj bool
			cop.ExtraHandleCol, needExtraProj = ts.AppendExtraHandleCol(ds)
			cop.NeedExtraProj = cop.NeedExtraProj || needExtraProj
		}
		if cop.NeedExtraProj {
			cop.OriginSchema = ds.Schema()
		}
		cop.TablePlan = ts
	}
	if cop.TablePlan != nil && ds.TableInfo.IsCommonHandle {
		cop.CommonHandleCols = ds.CommonHandleCols
	}
	is.InitSchema(append(path.FullIdxCols, ds.CommonHandleCols...), cop.TablePlan != nil)
	indexConds, tblConds := splitIndexFilterConditions(ds, filterConds, path.FullIdxCols, path.FullIdxColLens)
	// Only apply this gate to residual filters (not range builders) for IndexJoin probe side.
	// Range-deriving predicates are decided earlier and remain unchanged.
	pushDownIndexConds, rootTaskIndexConds := splitLargeInListFiltersForIndexJoinProbe(indexConds, indexJoinProbeSideLargeInNotInThreshold)
	pushDownTblConds, rootTaskTblConds := splitLargeInListFiltersForIndexJoinProbe(tblConds, indexJoinProbeSideLargeInNotInThreshold)

	// Note: due to a regression in JOB workload, we use the optimizer fix control to enable this for now.
	//
	// Because we are estimating an average row count of the inner side corresponding to each row from the outer side,
	// the estimated row count of the IndexScan should be no larger than (total row count / NDV of join key columns).
	// We can calculate the lower bound of the NDV therefore we can get an upper bound of the row count here.
	rowCountUpperBound := -1.0
	fixControlOK := fixcontrol.GetBoolWithDefault(ds.SCtx().GetSessionVars().GetOptimizerFixControlMap(), fixcontrol.Fix44855, false)
	ds.SCtx().GetSessionVars().RecordRelevantOptFix(fixcontrol.Fix44855, "OFF")
	if fixControlOK && ds.TableStats != nil {
		usedColIDs := make([]int64, 0)
		// We only consider columns in this index that (1) are used to probe as join key,
		// and (2) are not prefix column in the index (for which we can't easily get a lower bound)
		for idxOffset, joinKeyOffset := range idxOffset2joinKeyOffset {
			if joinKeyOffset < 0 ||
				path.FullIdxColLens[idxOffset] != types.UnspecifiedLength ||
				path.FullIdxCols[idxOffset] == nil {
				continue
			}
			usedColIDs = append(usedColIDs, path.FullIdxCols[idxOffset].UniqueID)
		}
		joinKeyNDV := getColsNDVLowerBoundFromHistColl(usedColIDs, ds.TableStats.HistColl)
		if joinKeyNDV > 0 {
			rowCountUpperBound = ds.TableStats.RowCount / float64(joinKeyNDV)
		}
	}

	if rowCountUpperBound > 0 {
		rowCount = math.Min(rowCount, rowCountUpperBound)
	}
	if maxOneRow {
		// Theoretically, this line is unnecessary because row count estimation of join should guarantee rowCount is not larger
		// than 1.0; however, there may be rowCount larger than 1.0 in reality, e.g, pseudo statistics cases, which does not reflect
		// unique constraint in NDV.
		rowCount = math.Min(rowCount, 1.0)
	}
	tmpPath := &util.AccessPath{
		IndexFilters:        pushDownIndexConds,
		TableFilters:        pushDownTblConds,
		CountAfterIndex:     rowCount,
		CountAfterAccess:    rowCount,
		MinCountAfterAccess: 0,
		MaxCountAfterAccess: 0,
	}
	// Assume equal conditions used by index join and other conditions are independent.
	if len(tblConds) > 0 {
		selectivity, err := cardinality.Selectivity(ds.SCtx(), ds.TableStats.HistColl, tblConds, ds.PossibleAccessPaths)
		if err != nil || selectivity <= 0 {
			logutil.BgLogger().Debug("unexpected selectivity, use selection factor", zap.Float64("selectivity", selectivity), zap.String("table", ds.TableAsName.L))
			selectivity = cost.SelectionFactor
		}
		// rowCount is computed from result row count of join, which has already accounted the filters on DataSource,
		// i.e, rowCount equals to `countAfterIndex * selectivity`.
		cnt := rowCount / selectivity
		if rowCountUpperBound > 0 {
			cnt = math.Min(cnt, rowCountUpperBound)
		}
		if maxOneRow {
			cnt = math.Min(cnt, 1.0)
		}
		tmpPath.CountAfterIndex = cnt
		tmpPath.CountAfterAccess = cnt
	}
	if len(indexConds) > 0 {
		selectivity, err := cardinality.Selectivity(ds.SCtx(), ds.TableStats.HistColl, indexConds, ds.PossibleAccessPaths)
		if err != nil || selectivity <= 0 {
			logutil.BgLogger().Debug("unexpected selectivity, use selection factor", zap.Float64("selectivity", selectivity), zap.String("table", ds.TableAsName.L))
			selectivity = cost.SelectionFactor
		}
		cnt := tmpPath.CountAfterIndex / selectivity
		if rowCountUpperBound > 0 {
			cnt = math.Min(cnt, rowCountUpperBound)
		}
		if maxOneRow {
			cnt = math.Min(cnt, 1.0)
		}
		tmpPath.CountAfterAccess = cnt
	}
	// The ranges only encode the join keys this path can use; equality conditions on the remaining
	// join keys are evaluated at the join, so the scan reads at least the rows matching the used prefix.
	if !maxOneRow && accessRowsFloor > tmpPath.CountAfterAccess {
		scale := 1.0
		if tmpPath.CountAfterAccess > 0 {
			scale = tmpPath.CountAfterIndex / tmpPath.CountAfterAccess
		}
		tmpPath.CountAfterAccess = accessRowsFloor
		tmpPath.CountAfterIndex = accessRowsFloor * scale
	}
	is.SetStats(ds.TableStats.ScaleByExpectCnt(is.SCtx().GetSessionVars(), tmpPath.CountAfterAccess))
	usedStats := ds.SCtx().GetSessionVars().StmtCtx.GetUsedStatsInfo(false)
	if usedStats != nil && usedStats.GetUsedInfo(is.PhysicalTableID) != nil {
		is.UsedStatsInfo = usedStats.GetUsedInfo(is.PhysicalTableID)
	}
	finalStats := ds.TableStats.ScaleByExpectCnt(ds.SCtx().GetSessionVars(), rowCount)
	cop.RootTaskConds = append(cop.RootTaskConds, rootTaskIndexConds...)
	cop.RootTaskConds = append(cop.RootTaskConds, rootTaskTblConds...)
	if err := addPushedDownSelection4PhysicalIndexScan(is, cop, ds, tmpPath, finalStats); err != nil {
		logutil.BgLogger().Warn("unexpected error happened during addPushedDownSelection4PhysicalIndexScan function", zap.Error(err))
		return nil
	}
	return cop
}

const (
	joinLeft             = 0
	joinRight            = 1
	indexJoinMethod      = 0
	indexHashJoinMethod  = 1
	indexMergeJoinMethod = 2

	// A fixed guardrail for step-1: do not push down probe-side residual predicates
	// that contain IN-lists whose size is greater than this threshold.
	indexJoinProbeSideLargeInNotInThreshold = 10000
)

func getIndexJoinSideAndMethod(join base.PhysicalPlan) (innerSide, joinMethod int, ok bool) {
	var innerIdx int
	switch ij := join.(type) {
	case *physicalop.PhysicalIndexJoin:
		innerIdx = ij.GetInnerChildIdx()
		joinMethod = indexJoinMethod
	case *physicalop.PhysicalIndexHashJoin:
		innerIdx = ij.GetInnerChildIdx()
		joinMethod = indexHashJoinMethod
	case *physicalop.PhysicalIndexMergeJoin:
		innerIdx = ij.GetInnerChildIdx()
		joinMethod = indexMergeJoinMethod
	default:
		return 0, 0, false
	}
	ok = true
	innerSide = joinLeft
	if innerIdx == 1 {
		innerSide = joinRight
	}
	return
}

// tryToEnumerateIndexJoin returns all available index join family plans by
// pushing IndexJoinProp down to the inner side during enumeration.
func tryToEnumerateIndexJoin(super base.LogicalPlan, prop *property.PhysicalProperty, enableRatioPrune bool) []base.PhysicalPlan {
	if prop.IndexJoinProp != nil {
		// Avoid nested index join enumeration under an index join inner side.
		return nil
	}
	_, p := base.GetGEAndLogicalOp[*logicalop.LogicalJoin](super)
	// supportLeftOuter and supportRightOuter indicates whether this type of join
	// supports the left side or right side to be the outer side.
	var supportLeftOuter, supportRightOuter bool
	switch p.JoinType {
	case base.SemiJoin, base.AntiSemiJoin, base.LeftOuterSemiJoin, base.AntiLeftOuterSemiJoin, base.LeftOuterJoin:
		supportLeftOuter = true
	case base.RightOuterJoin:
		supportRightOuter = true
	case base.InnerJoin:
		supportLeftOuter, supportRightOuter = true, true
	}
	// according join type to enumerate index join with inner children's indexJoinProp.
	candidates := make([]base.PhysicalPlan, 0, 2)
	if supportLeftOuter {
		candidates = append(candidates, enumerateIndexJoinByOuterIdx(super, prop, 0, enableRatioPrune)...)
	}
	if supportRightOuter {
		candidates = append(candidates, enumerateIndexJoinByOuterIdx(super, prop, 1, enableRatioPrune)...)
	}
	// Pre-Handle hints and variables about index join, which try to detect the contradictory hint and variables
	// The priority is: force hints like TIDB_INLJ > filter hints like NO_INDEX_JOIN > variables and rec warns.
	stmtCtx := p.SCtx().GetSessionVars().StmtCtx
	if p.PreferAny(h.PreferLeftAsINLJInner, h.PreferRightAsINLJInner) && p.PreferAny(h.PreferNoIndexJoin) {
		stmtCtx.SetHintWarning("Some INL_JOIN and NO_INDEX_JOIN hints conflict, NO_INDEX_JOIN may be ignored")
	}
	if p.PreferAny(h.PreferLeftAsINLHJInner, h.PreferRightAsINLHJInner) && p.PreferAny(h.PreferNoIndexHashJoin) {
		stmtCtx.SetHintWarning("Some INL_HASH_JOIN and NO_INDEX_HASH_JOIN hints conflict, NO_INDEX_HASH_JOIN may be ignored")
	}
	if p.PreferAny(h.PreferLeftAsINLMJInner, h.PreferRightAsINLMJInner) && p.PreferAny(h.PreferNoIndexMergeJoin) {
		stmtCtx.SetHintWarning("Some INL_MERGE_JOIN and NO_INDEX_MERGE_JOIN hints conflict, NO_INDEX_MERGE_JOIN may be ignored")
	}
	// previously we will think about force index join hints here, but we have to wait the inner plans to be a valid
	// physical one/ones. Because indexJoinProp may not be admitted by its inner patterns, so we innovatively move all
	// hint related handling to the findBestTask function when we see the entire inner physical-ized plan tree. See xxx
	// for details.
	//
	// handleFilterIndexJoinHints is trying to avoid generating index join or index hash join when no-index-join related
	// hint is specified in the query. So we can do it in physic enumeration phase here.
	return handleFilterIndexJoinHints(p, candidates)
}

func hasForceIndexJoinFamilyHint(p *logicalop.LogicalJoin) bool {
	return p.PreferAny(
		h.PreferRightAsINLJInner, h.PreferRightAsINLHJInner, h.PreferRightAsINLMJInner,
		h.PreferLeftAsINLJInner, h.PreferLeftAsINLHJInner, h.PreferLeftAsINLMJInner,
	)
}

func enumerationContainIndexJoin(candidates [][]base.PhysicalPlan) bool {
	return slices.ContainsFunc(candidates, func(candidate []base.PhysicalPlan) bool {
		return slices.ContainsFunc(candidate, func(op base.PhysicalPlan) bool {
			_, _, ok := getIndexJoinSideAndMethod(op)
			return ok
		})
	})
}

// handleFilterIndexJoinHints is trying to avoid generating index join or index hash join when no-index-join related
// hint is specified in the query. So we can do it in physic enumeration phase.
func handleFilterIndexJoinHints(p *logicalop.LogicalJoin, candidates []base.PhysicalPlan) []base.PhysicalPlan {
	if !p.PreferAny(h.PreferNoIndexJoin, h.PreferNoIndexHashJoin, h.PreferNoIndexMergeJoin) {
		return candidates // no filter index join hints
	}
	filtered := make([]base.PhysicalPlan, 0, len(candidates))
	for _, candidate := range candidates {
		_, joinMethod, ok := getIndexJoinSideAndMethod(candidate)
		if !ok {
			continue
		}
		if (p.PreferAny(h.PreferNoIndexJoin) && joinMethod == indexJoinMethod) ||
			(p.PreferAny(h.PreferNoIndexHashJoin) && joinMethod == indexHashJoinMethod) ||
			(p.PreferAny(h.PreferNoIndexMergeJoin) && joinMethod == indexMergeJoinMethod) {
			continue
		}
		filtered = append(filtered, candidate)
	}
	return filtered
}

func recordWarnings(lp base.LogicalPlan, prop *property.PhysicalProperty, inEnforce bool) error {
	switch x := lp.(type) {
	case *logicalop.LogicalAggregation:
		return recordAggregationHintWarnings(x)
	case *logicalop.LogicalTopN, *logicalop.LogicalLimit:
		return recordLimitToCopWarnings(lp)
	case *logicalop.LogicalJoin:
		return recordIndexJoinHintWarnings(x, prop, inEnforce)
	default:
		// no warnings to record
		return nil
	}
}

func recordAggregationHintWarnings(la *logicalop.LogicalAggregation) error {
	if la.PreferAggToCop {
		return plannererrors.ErrInternal.FastGen("Optimizer Hint AGG_TO_COP is inapplicable")
	}
	return nil
}

func recordLimitToCopWarnings(lp base.LogicalPlan) error {
	var preferPushDown *bool
	switch lp := lp.(type) {
	case *logicalop.LogicalTopN:
		preferPushDown = &lp.PreferLimitToCop
	case *logicalop.LogicalLimit:
		preferPushDown = &lp.PreferLimitToCop
	default:
		return nil
	}
	if *preferPushDown {
		return plannererrors.ErrInternal.FastGen("Optimizer Hint LIMIT_TO_COP is inapplicable")
	}
	return nil
}

// recordIndexJoinHintWarnings records the warnings msg if no valid preferred physic are picked.
// todo: extend recordIndexJoinHintWarnings to support all kind of operator's warnings handling.
func recordIndexJoinHintWarnings(p *logicalop.LogicalJoin, prop *property.PhysicalProperty, inEnforce bool) error {
	// handle mpp join hints first.
	if (p.PreferJoinType&h.PreferShuffleJoin) > 0 || (p.PreferJoinType&h.PreferBCJoin) > 0 {
		// When MPP join enumeration is skipped because the subtree has no usable TiFlash path,
		// exhaustPhysicalPlans4LogicalJoin has already recorded the hint warning directly.
		if prop.IndexJoinProp == nil && !canTryMPPJoinForJoin(p) {
			return nil
		}
		var errMsg string
		if (p.PreferJoinType & h.PreferShuffleJoin) > 0 {
			errMsg = "The join can not push down to the MPP side, the shuffle_join() hint is invalid"
		} else {
			errMsg = "The join can not push down to the MPP side, the broadcast_join() hint is invalid"
		}
		return plannererrors.ErrInternal.FastGen(errMsg)
	}
	// handle index join hints.
	if !p.PreferAny(h.PreferRightAsINLJInner, h.PreferRightAsINLHJInner, h.PreferRightAsINLMJInner,
		h.PreferLeftAsINLJInner, h.PreferLeftAsINLHJInner, h.PreferLeftAsINLMJInner) {
		return nil // no force index join hints
	}
	// Cannot find any valid index join plan with these force hints.
	// Print warning message if any hints cannot work.
	// If the required property is not empty, we will enforce it and try the hint again.
	// So we only need to generate warning message when the property is empty.
	//
	// but for warnings handle inside findBestTask here, even the not-empty prop
	// will be reset to get the planNeedEnforce plans, but the prop passed down here will
	// still be the same, so here we change the admission to both.
	if prop.IsSortItemEmpty() || inEnforce {
		var indexJoinTables, indexHashJoinTables, indexMergeJoinTables []h.HintedTable
		if p.HintInfo != nil {
			t := p.HintInfo.IndexJoin
			indexJoinTables, indexHashJoinTables, indexMergeJoinTables = t.INLJTables, t.INLHJTables, t.INLMJTables
		}
		var errMsg string
		switch {
		case p.PreferAny(h.PreferLeftAsINLJInner, h.PreferRightAsINLJInner): // prefer index join
			errMsg = fmt.Sprintf("Optimizer Hint %s or %s is inapplicable", h.Restore2JoinHint(h.HintINLJ, indexJoinTables), h.Restore2JoinHint(h.TiDBIndexNestedLoopJoin, indexJoinTables))
		case p.PreferAny(h.PreferLeftAsINLHJInner, h.PreferRightAsINLHJInner): // prefer index hash join
			errMsg = fmt.Sprintf("Optimizer Hint %s is inapplicable", h.Restore2JoinHint(h.HintINLHJ, indexHashJoinTables))
		case p.PreferAny(h.PreferLeftAsINLMJInner, h.PreferRightAsINLMJInner): // prefer index merge join
			errMsg = fmt.Sprintf("Optimizer Hint %s is inapplicable", h.Restore2JoinHint(h.HintINLMJ, indexMergeJoinTables))
		default:
			// only record warnings for index join hint not working now.
			return nil
		}
		// Append inapplicable reason.
		if len(p.EqualConditions) == 0 {
			errMsg += " without column equal ON condition"
		}
		// Generate warning message to client.
		return plannererrors.ErrInternal.FastGen(errMsg)
	}
	return nil
}

func applyLogicalHintVarEigen(lp base.LogicalPlan, pp base.PhysicalPlan, childTasks []base.Task, task base.Task) (preferred bool) {
	return applyLogicalJoinHint(lp, pp) ||
		applyLogicalTopNAndLimitHint(lp, pp, childTasks) ||
		applyLogicalAggregationHint(lp, pp, childTasks) ||
		applySkipScanHint(task)
}

func applySkipScanHint(task base.Task) bool {
	if task == nil || task.Invalid() {
		return false
	}
	return hasHintedSkipScan(task.Plan())
}

// Get the most preferred and efficient one by hint and low-cost priority.
// since hint applicable plan may greater than 1, like inl_join can suit for:
// index_join, index_hash_join, index_merge_join, we should chase the most efficient
// one among them.
// applyLogicalJoinHint is used to handle logic hint/prefer/variable, which is not a strong guide for optimization phase.
// It is changed from handleForceIndexJoinHints to handle the preferred join hint among several valid physical plan choices.
// It will return true if the hint can be applied when saw a real physic plan successfully built and returned up from child.
// we cache the most preferred one among this valid and preferred physic plans. If there is no preferred physic applicable
// for the logic hint, we will return false and the optimizer will continue to return the normal low-cost one.
func applyLogicalJoinHint(lp base.LogicalPlan, physicPlan base.PhysicalPlan) (preferred bool) {
	return preferMergeJoin(lp, physicPlan) || preferIndexJoinFamily(lp, physicPlan) ||
		preferHashJoin(lp, physicPlan)
}

func applyLogicalAggregationHint(lp base.LogicalPlan, physicPlan base.PhysicalPlan, childTasks []base.Task) (preferred bool) {
	la, ok := lp.(*logicalop.LogicalAggregation)
	if !ok {
		return false
	}
	if physicPlan == nil {
		return false
	}
	if la.HasDistinct() {
		// TODO: remove after the cost estimation of distinct pushdown is implemented.
		la.SCtx().GetSessionVars().RecordRelevantOptVar(vardef.TiDBOptDistinctAggPushDown)
		if la.SCtx().GetSessionVars().AllowDistinctAggPushDown {
			// when AllowDistinctAggPushDown is true, we will not consider root task type as before.
			if _, ok := childTasks[0].(*physicalop.CopTask); ok {
				return true
			}
		} else {
			switch childTasks[0].(type) {
			case *physicalop.RootTask:
				// If the distinct agg can't be allowed to push down, we will consider root task type.
				// which is try to get the same behavior as before like types := {RootTask} only.
				return true
			case *physicalop.MppTask:
				// If the distinct agg can't be allowed to push down, we will consider mpp task type too --- RootTask vs MPPTask
				// which is try to get the same behavior as before like types := {RootTask} and appended {MPPTask}.
				return true
			default:
				return false
			}
		}
	} else if la.PreferAggToCop {
		// If the aggregation is preferred to be pushed down to coprocessor, we will prefer it.
		if _, ok := childTasks[0].(*physicalop.CopTask); ok {
			return true
		}
	}
	return false
}

func applyLogicalTopNAndLimitHint(lp base.LogicalPlan, pp base.PhysicalPlan, childTasks []base.Task) (preferred bool) {
	hintPrefer, _ := pushLimitOrTopNForcibly(lp, pp)
	if hintPrefer {
		// if there is a user hint control, try to get the copTask as the prior.
		// here we don't assert task itself, because when topN attach 2 cop task, it will become root type automatically.
		if _, ok := childTasks[0].(*physicalop.CopTask); ok {
			return true
		}
		return false
	}
	return false
}

func hasNormalPreferTask(lp base.LogicalPlan, state *enumerateState, pp base.PhysicalPlan, childTasks []base.Task) (preferred bool) {
	_, meetThreshold := pushLimitOrTopNForcibly(lp, pp)
	if meetThreshold {
		// previously, we set meetThreshold for pruning root task type but mpp task type. so:
		// 1: when one copTask exists, we will ignore root task type.
		// 2: when one copTask exists, another copTask should be cost compared with.
		// 3: mppTask is always in the cbo comparing.
		// 4: when none copTask exists, we will consider rootTask vs mppTask.
		// the following check priority logic is compatible with former pushLimitOrTopNForcibly prop pruning logic.
		_, isTopN := pp.(*physicalop.PhysicalTopN)
		if isTopN {
			if state.topNCopExist {
				if _, ok := childTasks[0].(*physicalop.RootTask); ok {
					return false
				}
				// peer cop task should compare the cost with each other.
				if _, ok := childTasks[0].(*physicalop.CopTask); ok {
					return true
				}
			} else {
				if _, ok := childTasks[0].(*physicalop.CopTask); ok {
					state.topNCopExist = true
					return true
				}
				// when we encounter rootTask type while still see no topNCopExist.
				// that means there is no copTask valid before, we will consider rootTask here.
				if _, ok := childTasks[0].(*physicalop.RootTask); ok {
					return true
				}
			}
			if _, ok := childTasks[0].(*physicalop.MppTask); ok {
				return true
			}
			// shouldn't be here
			return false
		}
		// limit case:
		if state.limitCopExist {
			if _, ok := childTasks[0].(*physicalop.RootTask); ok {
				return false
			}
			// peer cop task should compare the cost with each other.
			if _, ok := childTasks[0].(*physicalop.CopTask); ok {
				return true
			}
		} else {
			if _, ok := childTasks[0].(*physicalop.CopTask); ok {
				state.limitCopExist = true
				return true
			}
			// when we encounter rootTask type while still see no limitCopExist.
			// that means there is no copTask valid before, we will consider rootTask here.
			if _, ok := childTasks[0].(*physicalop.RootTask); ok {
				return true
			}
		}
		if _, ok := childTasks[0].(*physicalop.MppTask); ok {
			return true
		}
	}
	return false
}

// hash join has two types:
// one is hash join type: normal hash join, shuffle join, broadcast join
// another is the build side hint type: prefer left as build side, prefer right as build side
// the first one is used to control the join type, the second one is used to control the build side of hash join.
// the priority is:
// once the join type is set, we should respect them first, not this type are all ignored.
// after we see all the joins under this type, then we only consider the build side hints satisfied or not.
//
// for the priority among the hash join types, we will respect the join fine-grained hints first, then the normal hash join type,
// that is, the priority is: shuffle join / broadcast join > normal hash join.
func preferHashJoin(lp base.LogicalPlan, physicPlan base.PhysicalPlan) (preferred bool) {
	p, ok := lp.(*logicalop.LogicalJoin)
	if !ok {
		return false
	}
	if physicPlan == nil {
		return false
	}
	forceLeftToBuild := ((p.PreferJoinType & h.PreferLeftAsHJBuild) > 0) || ((p.PreferJoinType & h.PreferRightAsHJProbe) > 0)
	forceRightToBuild := ((p.PreferJoinType & h.PreferRightAsHJBuild) > 0) || ((p.PreferJoinType & h.PreferLeftAsHJProbe) > 0)
	if forceLeftToBuild && forceRightToBuild {
		// for build hint conflict, restore all of them
		forceLeftToBuild = false
		forceRightToBuild = false
	}
	physicalHashJoin, ok := physicPlan.(*physicalop.PhysicalHashJoin)
	if !ok {
		return false
	}
	// If the hint is set, we should prefer MPP shuffle join.
	preferShuffle := (p.PreferJoinType & h.PreferShuffleJoin) > 0
	preferBCJ := (p.PreferJoinType & h.PreferBCJoin) > 0
	if preferShuffle {
		if physicalHashJoin.StoreTp == kv.TiFlash && physicalHashJoin.MppShuffleJoin && logicalop.GetHasTiFlash(lp) {
			// first: respect the shuffle join hint.
			// BCJ build side hint are handled in the enumeration phase.
			return true
		}
		return false
	}
	if preferBCJ {
		if physicalHashJoin.StoreTp == kv.TiFlash && !physicalHashJoin.MppShuffleJoin && logicalop.GetHasTiFlash(lp) {
			// first: respect the broadcast join hint.
			// BCJ build side hint are handled in the enumeration phase.
			return true
		}
		return false
	}
	// Respect the join type and join side hints.
	if p.PreferJoinType&h.PreferHashJoin > 0 {
		// first: normal hash join hint are set.
		if forceLeftToBuild || forceRightToBuild {
			// second: respect the join side if join side hints are set.
			return (forceRightToBuild && physicalHashJoin.InnerChildIdx == 1) ||
				(forceLeftToBuild && physicalHashJoin.InnerChildIdx == 0)
		}
		// second: no join side hints are set, respect the join type is enough.
		return true
	}
	// no hash join type hint is set, we only need to respect the hash join side hints.
	return (forceRightToBuild && physicalHashJoin.InnerChildIdx == 1) ||
		(forceLeftToBuild && physicalHashJoin.InnerChildIdx == 0)
}

func preferMergeJoin(lp base.LogicalPlan, physicPlan base.PhysicalPlan) (preferred bool) {
	p, ok := lp.(*logicalop.LogicalJoin)
	if !ok {
		return false
	}
	if physicPlan == nil {
		return false
	}
	_, ok = physicPlan.(*physicalop.PhysicalMergeJoin)
	return ok && p.PreferJoinType&h.PreferMergeJoin > 0
}

func preferIndexJoinFamily(lp base.LogicalPlan, physicPlan base.PhysicalPlan) (preferred bool) {
	p, ok := lp.(*logicalop.LogicalJoin)
	if !ok {
		return false
	}
	if physicPlan == nil {
		return false
	}
	if !p.PreferAny(h.PreferRightAsINLJInner, h.PreferRightAsINLHJInner, h.PreferRightAsINLMJInner,
		h.PreferLeftAsINLJInner, h.PreferLeftAsINLHJInner, h.PreferLeftAsINLMJInner) {
		return false // no force index join hints
	}
	innerSide, joinMethod, ok := getIndexJoinSideAndMethod(physicPlan)
	if !ok {
		return false
	}
	if (p.PreferAny(h.PreferLeftAsINLJInner) && innerSide == joinLeft && joinMethod == indexJoinMethod) ||
		(p.PreferAny(h.PreferRightAsINLJInner) && innerSide == joinRight && joinMethod == indexJoinMethod) ||
		(p.PreferAny(h.PreferLeftAsINLHJInner) && innerSide == joinLeft && joinMethod == indexHashJoinMethod) ||
		(p.PreferAny(h.PreferRightAsINLHJInner) && innerSide == joinRight && joinMethod == indexHashJoinMethod) ||
		(p.PreferAny(h.PreferLeftAsINLMJInner) && innerSide == joinLeft && joinMethod == indexMergeJoinMethod) ||
		(p.PreferAny(h.PreferRightAsINLMJInner) && innerSide == joinRight && joinMethod == indexMergeJoinMethod) {
		// valid physic for the hint
		return true
	}
	return false
}

// handleForceIndexJoinHints handles the force index join hints and returns all plans that can satisfy the hints.
func handleForceIndexJoinHints(p *logicalop.LogicalJoin, prop *property.PhysicalProperty, candidates []base.PhysicalPlan) (indexJoins []base.PhysicalPlan, canForced bool) {
	if !p.PreferAny(h.PreferRightAsINLJInner, h.PreferRightAsINLHJInner, h.PreferRightAsINLMJInner,
		h.PreferLeftAsINLJInner, h.PreferLeftAsINLHJInner, h.PreferLeftAsINLMJInner) {
		return candidates, false // no force index join hints
	}
	forced := make([]base.PhysicalPlan, 0, len(candidates))
	for _, candidate := range candidates {
		innerSide, joinMethod, ok := getIndexJoinSideAndMethod(candidate)
		if !ok {
			continue
		}
		if (p.PreferAny(h.PreferLeftAsINLJInner) && innerSide == joinLeft && joinMethod == indexJoinMethod) ||
			(p.PreferAny(h.PreferRightAsINLJInner) && innerSide == joinRight && joinMethod == indexJoinMethod) ||
			(p.PreferAny(h.PreferLeftAsINLHJInner) && innerSide == joinLeft && joinMethod == indexHashJoinMethod) ||
			(p.PreferAny(h.PreferRightAsINLHJInner) && innerSide == joinRight && joinMethod == indexHashJoinMethod) ||
			(p.PreferAny(h.PreferLeftAsINLMJInner) && innerSide == joinLeft && joinMethod == indexMergeJoinMethod) ||
			(p.PreferAny(h.PreferRightAsINLMJInner) && innerSide == joinRight && joinMethod == indexMergeJoinMethod) {
			forced = append(forced, candidate)
		}
	}

	if len(forced) > 0 {
		return forced, true
	}
	// Cannot find any valid index join plan with these force hints.
	// Print warning message if any hints cannot work.
	// If the required property is not empty, we will enforce it and try the hint again.
	// So we only need to generate warning message when the property is empty.
	if prop.IsSortItemEmpty() {
		var indexJoinTables, indexHashJoinTables, indexMergeJoinTables []h.HintedTable
		if p.HintInfo != nil {
			t := p.HintInfo.IndexJoin
			indexJoinTables, indexHashJoinTables, indexMergeJoinTables = t.INLJTables, t.INLHJTables, t.INLMJTables
		}
		var errMsg string
		switch {
		case p.PreferAny(h.PreferLeftAsINLJInner, h.PreferRightAsINLJInner): // prefer index join
			errMsg = fmt.Sprintf("Optimizer Hint %s or %s is inapplicable", h.Restore2JoinHint(h.HintINLJ, indexJoinTables), h.Restore2JoinHint(h.TiDBIndexNestedLoopJoin, indexJoinTables))
		case p.PreferAny(h.PreferLeftAsINLHJInner, h.PreferRightAsINLHJInner): // prefer index hash join
			errMsg = fmt.Sprintf("Optimizer Hint %s is inapplicable", h.Restore2JoinHint(h.HintINLHJ, indexHashJoinTables))
		case p.PreferAny(h.PreferLeftAsINLMJInner, h.PreferRightAsINLMJInner): // prefer index merge join
			errMsg = fmt.Sprintf("Optimizer Hint %s is inapplicable", h.Restore2JoinHint(h.HintINLMJ, indexMergeJoinTables))
		}
		// Append inapplicable reason.
		if len(p.EqualConditions) == 0 {
			errMsg += " without column equal ON condition"
		}
		// Generate warning message to client.
		p.SCtx().GetSessionVars().StmtCtx.SetHintWarning(errMsg)
	}
	return candidates, false
}

func checkChildFitBC(pctx base.PlanContext, stats *property.StatsInfo, schema *expression.Schema) bool {
	if stats.HistColl == nil {
		return pctx.GetSessionVars().BroadcastJoinThresholdCount == -1 || stats.Count() < pctx.GetSessionVars().BroadcastJoinThresholdCount
	}
	avg := cardinality.GetAvgRowSize(pctx, stats.HistColl, schema.Columns, false, false)
	sz := avg * float64(stats.Count())
	return pctx.GetSessionVars().BroadcastJoinThresholdSize == -1 || sz < float64(pctx.GetSessionVars().BroadcastJoinThresholdSize)
}

func calcBroadcastExchangeSize(p base.Plan, mppStoreCnt int) (row float64, size float64, hasSize bool) {
	s := p.StatsInfo()
	row = float64(s.Count()) * float64(mppStoreCnt-1)
	if s.HistColl == nil {
		return row, 0, false
	}
	avg := cardinality.GetAvgRowSize(p.SCtx(), s.HistColl, p.Schema().Columns, false, false)
	size = avg * row
	return row, size, true
}

func calcBroadcastExchangeSizeByChild(p1 base.Plan, p2 base.Plan, mppStoreCnt int) (row float64, size float64, hasSize bool) {
	row1, size1, hasSize1 := calcBroadcastExchangeSize(p1, mppStoreCnt)
	row2, size2, hasSize2 := calcBroadcastExchangeSize(p2, mppStoreCnt)

	// broadcast exchange size:
	//   Build: (mppStoreCnt - 1) * sizeof(BuildTable)
	//   Probe: 0
	// choose the child plan with the maximum approximate value as Probe

	if hasSize1 && hasSize2 {
		return math.Min(row1, row2), math.Min(size1, size2), true
	}

	return math.Min(row1, row2), 0, false
}

func calcHashExchangeSize(p base.Plan, mppStoreCnt int) (row float64, sz float64, hasSize bool) {
	s := p.StatsInfo()
	row = float64(s.Count()) * float64(mppStoreCnt-1) / float64(mppStoreCnt)
	if s.HistColl == nil {
		return row, 0, false
	}
	avg := cardinality.GetAvgRowSize(p.SCtx(), s.HistColl, p.Schema().Columns, false, false)
	sz = avg * row
	return row, sz, true
}

func calcHashExchangeSizeByChild(p1 base.Plan, p2 base.Plan, mppStoreCnt int) (row float64, size float64, hasSize bool) {
	row1, size1, hasSize1 := calcHashExchangeSize(p1, mppStoreCnt)
	row2, size2, hasSize2 := calcHashExchangeSize(p2, mppStoreCnt)

	// hash exchange size:
	//   Build: sizeof(BuildTable) * (mppStoreCnt - 1) / mppStoreCnt
	//   Probe: sizeof(ProbeTable) * (mppStoreCnt - 1) / mppStoreCnt

	if hasSize1 && hasSize2 {
		return row1 + row2, size1 + size2, true
	}
	return row1 + row2, 0, false
}

// The size of `Build` hash table when using broadcast join is about `X`.
// The size of `Build` hash table when using shuffle join is about `X / (mppStoreCnt)`.
// It will cost more time to construct `Build` hash table and search `Probe` while using broadcast join.
// Set a scale factor (`mppStoreCnt^*`) when estimating broadcast join in `isJoinFitMPPBCJ` and `isJoinChildFitMPPBCJ` (based on TPCH benchmark, it has been verified in Q9).

func isJoinFitMPPBCJ(p *logicalop.LogicalJoin, mppStoreCnt int) bool {
	rowBC, szBC, hasSizeBC := calcBroadcastExchangeSizeByChild(p.Children()[0], p.Children()[1], mppStoreCnt)
	rowHash, szHash, hasSizeHash := calcHashExchangeSizeByChild(p.Children()[0], p.Children()[1], mppStoreCnt)
	if hasSizeBC && hasSizeHash {
		return szBC*float64(mppStoreCnt) <= szHash
	}
	return rowBC*float64(mppStoreCnt) <= rowHash
}

func isJoinChildFitMPPBCJ(p *logicalop.LogicalJoin, childIndexToBC int, mppStoreCnt int) bool {
	rowBC, szBC, hasSizeBC := calcBroadcastExchangeSize(p.Children()[childIndexToBC], mppStoreCnt)
	rowHash, szHash, hasSizeHash := calcHashExchangeSizeByChild(p.Children()[0], p.Children()[1], mppStoreCnt)

	if hasSizeBC && hasSizeHash {
		return szBC*float64(mppStoreCnt) <= szHash
	}
	return rowBC*float64(mppStoreCnt) <= rowHash
}

func getJoinChildStatsAndSchema(ge base.GroupExpression, p base.LogicalPlan) (stats0, stats1 *property.StatsInfo, schema0, schema1 *expression.Schema) {
	if ge != nil {
		g := ge.(*memo.GroupExpression)
		stats0, schema0 = g.Inputs[0].GetLogicalProperty().Stats, g.Inputs[0].GetLogicalProperty().Schema
		stats1, schema1 = g.Inputs[1].GetLogicalProperty().Stats, g.Inputs[1].GetLogicalProperty().Schema
	} else {
		stats1, schema1 = p.Children()[1].StatsInfo(), p.Children()[1].Schema()
		stats0, schema0 = p.Children()[0].StatsInfo(), p.Children()[0].Schema()
	}
	return
}

// If we can use mpp broadcast join, that's our first choice.
func preferMppBCJ(super base.LogicalPlan) bool {
	ge, p := base.GetGEAndLogicalOp[*logicalop.LogicalJoin](super)
	if p.JoinType == base.FullOuterJoin {
		return false
	}
	if len(p.EqualConditions) == 0 && !p.IsNAAJ() {
		p.SCtx().GetSessionVars().RecordRelevantOptVar(vardef.TiDBOptCartesianBCJ)
		if p.SCtx().GetSessionVars().AllowCartesianBCJ == 2 {
			return true
		}
	}

	onlyCheckChild1 := p.JoinType == base.LeftOuterJoin || p.JoinType == base.SemiJoin || p.JoinType == base.AntiSemiJoin
	onlyCheckChild0 := p.JoinType == base.RightOuterJoin

	if p.SCtx().GetSessionVars().PreferBCJByExchangeDataSize {
		mppStoreCnt, err := p.SCtx().GetMPPClient().GetMPPStoreCount()

		// No need to exchange data if there is only ONE mpp store. But the behavior of optimizer is unexpected if use broadcast way forcibly, such as tpch q4.
		// TODO: always use broadcast way to exchange data if there is only ONE mpp store.

		if err == nil && mppStoreCnt > 0 {
			if !(onlyCheckChild1 || onlyCheckChild0) {
				return isJoinFitMPPBCJ(p, mppStoreCnt)
			}
			if mppStoreCnt > 1 {
				if onlyCheckChild1 {
					return isJoinChildFitMPPBCJ(p, 1, mppStoreCnt)
				} else if onlyCheckChild0 {
					return isJoinChildFitMPPBCJ(p, 0, mppStoreCnt)
				}
			}
			// If mppStoreCnt is ONE and only need to check one child plan, rollback to original way.
			// Otherwise, the plan of tpch q4 may be unexpected.
		}
	}
	stats0, stats1, schema0, schema1 := getJoinChildStatsAndSchema(ge, p)
	pctx := p.SCtx()
	if onlyCheckChild1 {
		return checkChildFitBC(pctx, stats1, schema1)
	} else if onlyCheckChild0 {
		return checkChildFitBC(pctx, stats0, schema0)
	}
	return checkChildFitBC(pctx, stats0, schema0) || checkChildFitBC(pctx, stats1, schema1)
}

func canExprsInJoinPushdown(p *logicalop.LogicalJoin, storeType kv.StoreType) bool {
	equalExprs := expression.ScalarFuncs2Exprs(p.EqualConditions)
	equalExprs = append(equalExprs, expression.ScalarFuncs2Exprs(p.NAEQConditions)...)
	pushDownCtx := util.GetPushDownCtx(p.SCtx())
	if !expression.CanExprsPushDown(pushDownCtx, equalExprs, storeType) {
		return false
	}
	if !expression.CanExprsPushDown(pushDownCtx, p.LeftConditions, storeType) {
		return false
	}
	if !expression.CanExprsPushDown(pushDownCtx, p.RightConditions, storeType) {
		return false
	}
	if !expression.CanExprsPushDown(pushDownCtx, p.OtherConditions, storeType) {
		return false
	}
	return true
}

func tryToGetMppHashJoin(super base.LogicalPlan, prop *property.PhysicalProperty, useBCJ bool) []base.PhysicalPlan {
	ge, p := base.GetGEAndLogicalOp[*logicalop.LogicalJoin](super)
	if !prop.IsSortItemEmpty() {
		return nil
	}
	if prop.TaskTp != property.RootTaskType && prop.TaskTp != property.MppTaskType {
		return nil
	}

	if !expression.IsPushDownEnabled(p.JoinType.String(), kv.TiFlash) {
		p.SCtx().GetSessionVars().RaiseWarningWhenMPPEnforced("MPP mode may be blocked because join type `" + p.JoinType.String() + "` is blocked by blacklist, check `table mysql.expr_pushdown_blacklist;` for more information.")
		return nil
	}

	if p.JoinType != base.InnerJoin && p.JoinType != base.LeftOuterJoin && p.JoinType != base.RightOuterJoin && p.JoinType != base.FullOuterJoin && p.JoinType != base.SemiJoin && p.JoinType != base.AntiSemiJoin && p.JoinType != base.LeftOuterSemiJoin && p.JoinType != base.AntiLeftOuterSemiJoin {
		p.SCtx().GetSessionVars().RaiseWarningWhenMPPEnforced("MPP mode may be blocked because join type `" + p.JoinType.String() + "` is not supported now.")
		return nil
	}
	if p.JoinType == base.FullOuterJoin && useBCJ {
		p.SCtx().GetSessionVars().RaiseWarningWhenMPPEnforced("MPP mode may be blocked because `full outer join` is only supported by shuffle join now.")
		return nil
	}

	// Each probe needs all build rows that could produce an UNKNOWN result.
	if p.IsNAAJ() && !useBCJ {
		p.SCtx().GetSessionVars().RaiseWarningWhenMPPEnforced("MPP mode may be blocked because null-aware joins require a broadcast join.")
		return nil
	}
	if len(p.EqualConditions) == 0 && !p.IsNAAJ() {
		if !useBCJ {
			p.SCtx().GetSessionVars().RaiseWarningWhenMPPEnforced("MPP mode may be blocked because `Cartesian Product` is only supported by broadcast join, check value and documents of variables `tidb_broadcast_join_threshold_size` and `tidb_broadcast_join_threshold_count`.")
			return nil
		}
		p.SCtx().GetSessionVars().RecordRelevantOptVar(vardef.TiDBOptCartesianBCJ)
		if p.SCtx().GetSessionVars().AllowCartesianBCJ == 0 {
			p.SCtx().GetSessionVars().RaiseWarningWhenMPPEnforced("MPP mode may be blocked because `Cartesian Product` is only supported by broadcast join, check value and documents of variable `tidb_opt_broadcast_cartesian_join`.")
			return nil
		}
	}
	if len(p.LeftConditions) != 0 && p.JoinType != base.LeftOuterJoin && p.JoinType != base.FullOuterJoin {
		p.SCtx().GetSessionVars().RaiseWarningWhenMPPEnforced("MPP mode may be blocked because left conditions are only supported for `left outer join` and `full outer join` now.")
		return nil
	}
	if len(p.RightConditions) != 0 && p.JoinType != base.RightOuterJoin && p.JoinType != base.FullOuterJoin {
		p.SCtx().GetSessionVars().RaiseWarningWhenMPPEnforced("MPP mode may be blocked because right conditions are only supported for `right outer join` and `full outer join` now.")
		return nil
	}

	if prop.MPPPartitionTp == property.BroadcastType {
		return nil
	}
	if !canExprsInJoinPushdown(p, kv.TiFlash) {
		return nil
	}
	lkeys, rkeys, isNullEQ, _ := p.GetJoinKeys()
	lNAkeys, rNAKeys := p.GetNAJoinKeys()
	// check match property
	baseJoin := physicalop.BasePhysicalJoin{
		JoinType:        p.JoinType,
		LeftConditions:  p.LeftConditions,
		RightConditions: p.RightConditions,
		OtherConditions: p.OtherConditions,
		DefaultValues:   p.DefaultValues,
		LeftJoinKeys:    lkeys,
		RightJoinKeys:   rkeys,
		IsNullEQ:        isNullEQ,
		LeftNAJoinKeys:  lNAkeys,
		RightNAJoinKeys: rNAKeys,
	}
	// It indicates which side is the build side.
	forceLeftToBuild := ((p.PreferJoinType & h.PreferLeftAsHJBuild) > 0) || ((p.PreferJoinType & h.PreferRightAsHJProbe) > 0)
	forceRightToBuild := ((p.PreferJoinType & h.PreferRightAsHJBuild) > 0) || ((p.PreferJoinType & h.PreferLeftAsHJProbe) > 0)
	if forceLeftToBuild && forceRightToBuild {
		p.SCtx().GetSessionVars().StmtCtx.SetHintWarning(
			"Some HASH_JOIN_BUILD and HASH_JOIN_PROBE hints are conflicts, please check the hints")
		forceLeftToBuild = false
		forceRightToBuild = false
	}
	preferredBuildIndex := 0
	fixedBuildSide := false // Used to indicate whether the build side for the MPP join is fixed or not.
	stats0, stats1, _, _ := getJoinChildStatsAndSchema(ge, p)
	if p.JoinType == base.InnerJoin {
		if stats0.Count() > stats1.Count() {
			preferredBuildIndex = 1
		}
	} else if p.JoinType.IsSemiJoin() {
		if !useBCJ && !p.IsNAAJ() && len(p.EqualConditions) > 0 && (p.JoinType == base.SemiJoin || p.JoinType == base.AntiSemiJoin) {
			// TiFlash only supports Non-null_aware non-cross semi/anti_semi join to use both sides as build side
			preferredBuildIndex = 1
			// MPPOuterJoinFixedBuildSide default value is false
			// use MPPOuterJoinFixedBuildSide here as a way to disable using left table as build side
			p.SCtx().GetSessionVars().RecordRelevantOptVar(vardef.TiDBOptMPPOuterJoinFixedBuildSide)
			if !p.SCtx().GetSessionVars().MPPOuterJoinFixedBuildSide && stats1.Count() > stats0.Count() {
				preferredBuildIndex = 0
			}
		} else {
			preferredBuildIndex = 1
			fixedBuildSide = true
		}
	}
	if p.JoinType == base.LeftOuterJoin || p.JoinType == base.RightOuterJoin || p.JoinType == base.FullOuterJoin {
		// TiFlash does not require that the build side must be the inner table for outer join.
		// so we can choose the build side based on the row count, except that:
		// 1. it is a broadcast join(for broadcast join, it makes sense to use the broadcast side as the build side)
		// 2. or session variable MPPOuterJoinFixedBuildSide is set to true
		// 3. or nullAware/cross joins
		p.SCtx().GetSessionVars().RecordRelevantOptVar(vardef.TiDBOptMPPOuterJoinFixedBuildSide)
		if useBCJ || p.IsNAAJ() || len(p.EqualConditions) == 0 || p.SCtx().GetSessionVars().MPPOuterJoinFixedBuildSide {
			if !p.SCtx().GetSessionVars().MPPOuterJoinFixedBuildSide {
				// The hint has higher priority than variable.
				fixedBuildSide = true
			}
			if p.JoinType == base.LeftOuterJoin {
				preferredBuildIndex = 1
			}
		} else if stats0.Count() > stats1.Count() {
			preferredBuildIndex = 1
		}
	}

	if forceLeftToBuild || forceRightToBuild {
		match := (forceLeftToBuild && preferredBuildIndex == 0) || (forceRightToBuild && preferredBuildIndex == 1)
		if !match {
			if fixedBuildSide {
				// A warning will be generated if the build side is fixed, but we attempt to change it using the hint.
				p.SCtx().GetSessionVars().StmtCtx.SetHintWarning(
					"Some HASH_JOIN_BUILD and HASH_JOIN_PROBE hints cannot be utilized for MPP joins, please check the hints")
			} else {
				// The HASH_JOIN_BUILD OR HASH_JOIN_PROBE hints can take effective.
				preferredBuildIndex = 1 - preferredBuildIndex
			}
		}
	}

	// set preferredBuildIndex for test
	failpoint.Inject("mockPreferredBuildIndex", func(val failpoint.Value) {
		if !p.SCtx().GetSessionVars().InRestrictedSQL {
			preferredBuildIndex = val.(int)
		}
	})

	baseJoin.InnerChildIdx = preferredBuildIndex
	childrenProps := make([]*property.PhysicalProperty, 2)
	if useBCJ {
		childrenProps[preferredBuildIndex] = &property.PhysicalProperty{TaskTp: property.MppTaskType, ExpectedCnt: math.MaxFloat64, MPPPartitionTp: property.BroadcastType, CanAddEnforcer: true, CTEProducerStatus: prop.CTEProducerStatus}
		expCnt := math.MaxFloat64
		if prop.ExpectedCnt < p.StatsInfo().RowCount {
			expCntScale := prop.ExpectedCnt / p.StatsInfo().RowCount
			var targetStats *property.StatsInfo
			if 1-preferredBuildIndex == 0 {
				targetStats = stats0
			} else {
				targetStats = stats1
			}
			expCnt = targetStats.RowCount * expCntScale
		}
		if prop.MPPPartitionTp == property.HashType {
			lPartitionKeys, rPartitionKeys := p.GetPotentialPartitionKeys()
			hashKeys := rPartitionKeys
			if preferredBuildIndex == 1 {
				hashKeys = lPartitionKeys
			}
			matches := prop.IsSubsetOf(hashKeys)
			if len(matches) == 0 {
				return nil
			}
			childrenProps[1-preferredBuildIndex] = &property.PhysicalProperty{TaskTp: property.MppTaskType, ExpectedCnt: expCnt, MPPPartitionTp: property.HashType, MPPPartitionCols: prop.MPPPartitionCols, CTEProducerStatus: prop.CTEProducerStatus}
		} else {
			childrenProps[1-preferredBuildIndex] = &property.PhysicalProperty{TaskTp: property.MppTaskType, ExpectedCnt: expCnt, MPPPartitionTp: property.AnyType, CTEProducerStatus: prop.CTEProducerStatus}
		}
	} else {
		lPartitionKeys, rPartitionKeys := p.GetPotentialPartitionKeys()
		if prop.MPPPartitionTp == property.HashType {
			if p.JoinType == base.FullOuterJoin {
				return nil
			}
			var matches []int
			switch p.JoinType {
			case base.InnerJoin:
				if matches = prop.IsSubsetOf(lPartitionKeys); len(matches) == 0 {
					matches = prop.IsSubsetOf(rPartitionKeys)
				}
			case base.RightOuterJoin:
				// for right out join, only the right partition keys can possibly matches the prop, because
				// the left partition keys will generate NULL values randomly
				// todo maybe we can add a null-sensitive flag in the MPPPartitionColumn to indicate whether the partition column is
				//  null-sensitive(used in aggregation) or null-insensitive(used in join)
				matches = prop.IsSubsetOf(rPartitionKeys)
			default:
				// for left out join, only the left partition keys can possibly matches the prop, because
				// the right partition keys will generate NULL values randomly
				// for semi/anti semi/left out semi/anti left out semi join, only left partition keys are returned,
				// so just check the left partition keys
				matches = prop.IsSubsetOf(lPartitionKeys)
			}
			if len(matches) == 0 {
				return nil
			}
			lPartitionKeys = property.ChoosePartitionKeys(lPartitionKeys, matches)
			rPartitionKeys = property.ChoosePartitionKeys(rPartitionKeys, matches)
		}
		childrenProps[0] = &property.PhysicalProperty{TaskTp: property.MppTaskType, ExpectedCnt: math.MaxFloat64, MPPPartitionTp: property.HashType, MPPPartitionCols: lPartitionKeys, CanAddEnforcer: true, CTEProducerStatus: prop.CTEProducerStatus}
		childrenProps[1] = &property.PhysicalProperty{TaskTp: property.MppTaskType, ExpectedCnt: math.MaxFloat64, MPPPartitionTp: property.HashType, MPPPartitionCols: rPartitionKeys, CanAddEnforcer: true, CTEProducerStatus: prop.CTEProducerStatus}
	}
	join := physicalop.PhysicalHashJoin{
		BasePhysicalJoin:  baseJoin,
		Concurrency:       uint(p.SCtx().GetSessionVars().CopTiFlashConcurrencyFactor),
		EqualConditions:   p.EqualConditions,
		NAEqualConditions: p.NAEQConditions,
		StoreTp:           kv.TiFlash,
		MppShuffleJoin:    !useBCJ,
		// Mpp Join has quite heavy cost. Even limit might not suspend it in time, so we don't scale the count.
	}.Init(p.SCtx(), p.StatsInfo(), p.QueryBlockOffset(), childrenProps...)
	join.SetSchema(p.Schema())
	return []base.PhysicalPlan{join}
}

// hasTiFlashReplicaForMPP checks whether this logical subtree still has TiFlash replica paths
// when strict SQL mode temporarily removes TiFlash from isolation read engines.
func hasTiFlashReplicaForMPP(lp base.LogicalPlan) bool {
	ds, ok := lp.(*logicalop.DataSource)
	if ok {
		preferTiKVOnly := ds.PreferStoreType&h.PreferTiKV != 0 && ds.PreferStoreType&h.PreferTiFlash == 0
		return ds.HasTiFlash() && !preferTiKVOnly && ds.SCtx().GetSessionVars().IsMPPAllowed()
	}

	children := lp.Children()
	if len(children) == 0 {
		return false
	}
	for _, child := range children {
		if !hasTiFlashReplicaForMPP(child) {
			return false
		}
	}
	return true
}

func canTryMPPJoinForJoin(p *logicalop.LogicalJoin) bool {
	intest.Assert(len(p.Children()) == 2, "LogicalJoin should have exactly 2 children")
	hasTiFlashChildren := logicalop.GetHasTiFlash(p.Children()[0]) && logicalop.GetHasTiFlash(p.Children()[1])
	intest.Assert(logicalop.GetHasTiFlash(p) == hasTiFlashChildren,
		"LogicalJoin hasTiFlash should be conjunction of children hasTiFlash")
	// `hasTiFlash` has been propagated in `PreparePossibleProperties` before task enumeration.
	canTryMPPJoin := util.ShouldCheckTiFlashPushDown(p.SCtx(), logicalop.GetHasTiFlash(p))
	// In strict SQL mode, non-readonly statements temporarily remove TiFlash from isolation engines.
	// Keep join enumeration behavior compatible with previous versions in that case.
	if !canTryMPPJoin && p.SCtx().GetSessionVars().StmtCtx.TiFlashEngineRemovedDueToStrictSQLMode &&
		hasTiFlashReplicaForMPP(p) {
		canTryMPPJoin = true
	}
	return canTryMPPJoin
}

// it can generates hash join, index join and sort merge join.
// Firstly we check the hint, if hint is figured by user, we force to choose the corresponding physical plan.
// If the hint is not matched, it will get other candidates.
// If the hint is not figured, we will pick all candidates.
func exhaustPhysicalPlans4LogicalJoin(super base.LogicalPlan, prop *property.PhysicalProperty) ([]base.PhysicalPlan, bool, error) {
	ge, p := base.GetGEAndLogicalOp[*logicalop.LogicalJoin](super)

	if !isJoinHintSupportedInMPPMode(p.PreferJoinType) {
		if hasMPPJoinHints(p.PreferJoinType) {
			// If there are MPP hints but has some conflicts join method hints, all the join hints are invalid.
			p.SCtx().GetSessionVars().StmtCtx.SetHintWarning("The MPP join hints are in conflict, and you can only specify join method hints that are currently supported by MPP mode now")
			p.PreferJoinType = 0
		} else {
			// If there are no MPP hints but has some conflicts join method hints, the MPP mode will be blocked.
			p.SCtx().GetSessionVars().RaiseWarningWhenMPPEnforced("MPP mode may be blocked because you have used hint to specify a join algorithm which is not supported by mpp now.")
			if prop.IsFlashProp() {
				return nil, false, nil
			}
		}
	}
	if prop.MPPPartitionTp == property.BroadcastType {
		return nil, false, nil
	}
	joins := make([]base.PhysicalPlan, 0, 8)
	// we lift the p.canPushToTiFlash check here, because we want to generate all the plans to be decided by the attachment layer.
	if prop.IndexJoinProp == nil {
		canTryMPPJoin := canTryMPPJoinForJoin(p)
		// Enumerate MPP join plans only when the subtree has TiFlash path and TiFlash is enabled.
		// This avoids spurious TiFlash pushdown warnings on pure TiKV plans.
		if canTryMPPJoin {
			// prefer hint should be handled in the attachment layer. because the enumerated mpp join may couldn't be built bottom-up.
			if hasMPPJoinHints(p.PreferJoinType) {
				// generate them all for later attachment prefer picking. cause underlying ds may not have tiFlash path.
				// even all mpp join is invalid, they can still resort to root joins as an alternative.
				joins = append(joins, tryToGetMppHashJoin(super, prop, true)...)
				joins = append(joins, tryToGetMppHashJoin(super, prop, false)...)
			} else {
				// join don't have a mpp join hints, only generate preferMppBCJ mpp joins.
				if preferMppBCJ(super) {
					joins = append(joins, tryToGetMppHashJoin(super, prop, true)...)
				} else {
					joins = append(joins, tryToGetMppHashJoin(super, prop, false)...)
				}
			}
		} else {
			hasMppHints := false
			var errMsg string
			if (p.PreferJoinType & h.PreferShuffleJoin) > 0 {
				errMsg = "The join can not push down to the MPP side, the shuffle_join() hint is invalid"
				hasMppHints = true
			}
			if (p.PreferJoinType & h.PreferBCJoin) > 0 {
				errMsg = "The join can not push down to the MPP side, the broadcast_join() hint is invalid"
				hasMppHints = true
			}
			if hasMppHints {
				p.SCtx().GetSessionVars().StmtCtx.SetHintWarning(errMsg)
			}
		}
		if prop.IsFlashProp() {
			return joins, true, nil
		}
	}

	if (p.JoinType == base.FullOuterJoin || p.IsNAAJ()) && p.PreferJoinType&h.PreferMergeJoin != 0 {
		var mergeJoinTables []h.HintedTable
		if p.HintInfo != nil {
			mergeJoinTables = p.HintInfo.SortMergeJoin
		}
		p.SCtx().GetSessionVars().StmtCtx.SetHintWarning(fmt.Sprintf("Optimizer Hint %s or %s is inapplicable",
			h.Restore2JoinHint(h.HintSMJ, mergeJoinTables), h.Restore2JoinHint(h.TiDBMergeJoin, mergeJoinTables)))
	}
	if p.JoinType == base.FullOuterJoin {
		// Non-MPP full outer join keeps the phase-1 restriction: root HashJoin v1 only.
		hashJoins, forced := getHashJoins(super, prop)
		if len(hashJoins) == 0 {
			// Only the hash join can run a full outer join here.
			hashJoins = hashJoinsAsOnlyChoice(super, prop)
		}
		joins = append(joins, hashJoins...)
		if forced && len(hashJoins) > 0 {
			return joins, true, nil
		}
		if p.PreferJoinType > 0 {
			return joins, false, nil
		}
		return joins, forced || len(joins) > 0, nil
	}

	hashJoins, forced := getHashJoins(super, prop)
	if forced && len(hashJoins) > 0 {
		return hashJoins, true, nil
	}

	if !p.IsNAAJ() && prop.IndexJoinProp == nil { // gen merge join and index join only when non-naaj and index join prop is nil
		// naaj refuse merge join and index join.
		stats0, stats1, _, _ := getJoinChildStatsAndSchema(ge, p)
		mergeJoins := physicalop.GetMergeJoin(p, prop, p.Schema(), p.StatsInfo(), stats0, stats1)
		if (p.PreferJoinType&h.PreferMergeJoin) > 0 && len(mergeJoins) > 0 {
			return mergeJoins, true, nil
		}
		joins = append(joins, mergeJoins...)
		if len(hashJoins) == 0 && physicalop.MergeJoinUnsupported(p) {
			// Merge join cannot run this join. That happens when a join key is compared
			// with <=>, as INTERSECT and EXCEPT do, or is an ENUM or a SET. A join that
			// has no merge join only because of the NO_MERGE_JOIN hint or the order of
			// its children is not meant. An index join needs a usable index,
			// which is not known here, so without the hash join the query may have no
			// plan at all. Keep it, as for a null-aware anti join.
			hashJoins = hashJoinsAsOnlyChoice(super, prop)
		}

		enableRatioPrune := len(hashJoins) > 0 && !hasForceIndexJoinFamilyHint(p)
		indexJoins := tryToEnumerateIndexJoin(super, prop, enableRatioPrune)
		joins = append(joins, indexJoins...)

		failpoint.Inject("MockOnlyEnableIndexHashJoinV2", func(val failpoint.Value) {
			if val.(bool) && !p.SCtx().GetSessionVars().InRestrictedSQL {
				indexHashJoin := make([]base.PhysicalPlan, 0, len(indexJoins))
				for _, one := range indexJoins {
					if _, ok := one.(*physicalop.PhysicalIndexHashJoin); ok {
						indexHashJoin = append(indexHashJoin, one)
					}
				}
				failpoint.Return(indexHashJoin, true, nil)
			}
		})
	}

	joins = append(joins, hashJoins...)

	if p.PreferJoinType > 0 {
		// If we reach here, it means we have a hint that doesn't work.
		// It might be affected by the required property, so we enforce
		// this property and try the hint again.
		return joins, false, nil
	}
	return joins, true, nil
}

func pushLimitOrTopNForcibly(p base.LogicalPlan, pp base.PhysicalPlan) (preferPushDown bool, meetThreshold bool) {
	switch lp := p.(type) {
	case *logicalop.LogicalTopN:
		preferPushDown = lp.PreferLimitToCop
		if _, isPhysicalLimit := pp.(*physicalop.PhysicalLimit); isPhysicalLimit {
			// For query using orderby + limit, the physicalop can be PhysicalLimit
			// when its corresponding logicalop is LogicalTopn.
			// And for PhysicalLimit, it's always better to let it pushdown to tikv.
			meetThreshold = true
		} else {
			lp.SCtx().GetSessionVars().RecordRelevantOptVar(vardef.TiDBOptLimitPushDownThreshold)
			meetThreshold = lp.Count+lp.Offset <= uint64(lp.SCtx().GetSessionVars().LimitPushDownThreshold)
		}
	case *logicalop.LogicalLimit:
		preferPushDown = lp.PreferLimitToCop
		// Always push Limit down in this case since it has no side effect
		meetThreshold = true
	default:
		return
	}

	// we remove the child subTree check, each logical operator only focus on themselves.
	// for current level, they prefer a push-down copTask.
	return
}

// GetHashJoin is public for cascades planner.
func GetHashJoin(ge base.GroupExpression, la *logicalop.LogicalApply, prop *property.PhysicalProperty) *physicalop.PhysicalHashJoin {
	joins := getHashJoin(ge, &la.LogicalJoin, prop, 1, false, false, false)
	if len(joins) == 0 {
		panic("GetHashJoin for LogicalApply should always produce at least one hash join plan")
	}
	return joins[0]
}

// exhaustPhysicalPlans4LogicalApply generates the physical plan for a logical apply.
func exhaustPhysicalPlans4LogicalApply(super base.LogicalPlan, prop *property.PhysicalProperty) ([]base.PhysicalPlan, bool, error) {
	ge, la := base.GetGEAndLogicalOp[*logicalop.LogicalApply](super)
	stats0, _, schema0, _ := getJoinChildStatsAndSchema(ge, la)
	if !prop.AllColsFromSchema(schema0) || prop.IsFlashProp() { // for convenient, we don't pass through any prop
		la.SCtx().GetSessionVars().RaiseWarningWhenMPPEnforced(
			"MPP mode may be blocked because operator `Apply` is not supported now.")
		return nil, true, nil
	}
	// Parallel Apply now supports ordered output via a reorder buffer,
	// so we no longer reject sort properties here.
	join := GetHashJoin(ge, la, prop)
	var columns = make([]*expression.Column, 0, len(la.CorCols))
	for _, colColumn := range la.CorCols {
		// fix the liner warning.
		tmp := colColumn
		columns = append(columns, &tmp.Column)
	}
	cacheHitRatio := 0.0
	// The inner plan runs once per outer row and the cache is looked up once per run, so the
	// distinct correlated values have to be compared against the number of outer rows. The rows
	// the Apply itself emits are not that number: a LATERAL join can return several rows per
	// outer row, which would overstate the ratio and enable a cache that cannot hit.
	if stats0 != nil && stats0.RowCount != 0 {
		ndv, _ := cardinality.EstimateColsNDVWithMatchedLen(la.SCtx(), columns, schema0, stats0)
		// for example, if there are 100 outer rows and the number of distinct values of these
		// correlated columns are 70, then we can assume 30 rows can hit the cache so the cache
		// hit ratio is 1 - (70/100) = 0.3
		cacheHitRatio = 1 - (ndv / stats0.RowCount)
	}

	var canUseCache bool
	if cacheHitRatio > 0.1 && la.SCtx().GetSessionVars().MemQuotaApplyCache > 0 {
		canUseCache = true
	} else {
		canUseCache = false
	}

	// When the parent requires ordering, compute the expected outer row count
	// accounting for the ordering index selectivity ratio, so that ordered
	// scans model the extra outer rows that may need to be read before the
	// inner side produces enough matching rows (same logic used by IndexJoin).
	outerExpectedCnt := math.MaxFloat64
	if !prop.IsSortItemEmpty() {
		outerExpectedCnt = physicalop.CalcChildExpectedCnt(la.SCtx(), prop.ExpectedCnt, true, stats0.RowCount, la.StatsInfo().RowCount)
	}

	apply := physicalop.PhysicalApply{
		PhysicalHashJoin: *join,
		OuterSchema:      la.CorCols,
		CanUseCache:      canUseCache,
		NoDecorrelate:    la.NoDecorrelate,
	}.Init(la.SCtx(),
		la.StatsInfo().ScaleByExpectCnt(la.SCtx().GetSessionVars(), prop.ExpectedCnt),
		la.QueryBlockOffset(),
		&property.PhysicalProperty{ExpectedCnt: outerExpectedCnt, SortItems: prop.SortItems, CTEProducerStatus: prop.CTEProducerStatus, NoCopPushDown: true},
		&property.PhysicalProperty{ExpectedCnt: math.MaxFloat64, CTEProducerStatus: prop.CTEProducerStatus, NoCopPushDown: prop.NoCopPushDown})
	apply.SetSchema(la.Schema())
	return []base.PhysicalPlan{apply}, true, nil
}
