// Copyright 2020 PingCAP, Inc.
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
	"testing"

	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/planner/property"
	"github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/planner/util/optimizetrace"
	"github.com/pingcap/tidb/pkg/statistics"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/pingcap/tidb/pkg/util/ranger"
	"github.com/stretchr/testify/require"
)

type mockDataSource struct {
	logicalop.BaseLogicalPlan
}

func (ds mockDataSource) Init(ctx base.PlanContext) *mockDataSource {
	ds.BaseLogicalPlan = logicalop.NewBaseLogicalPlan(ctx, "mockDS", &ds, 0)
	return &ds
}

func (ds *mockDataSource) FindBestTask(prop *property.PhysicalProperty, planCounter *base.PlanCounterTp, opt *optimizetrace.PhysicalOptimizeOp) (base.Task, int64, error) {
	// It can satisfy any of the property!
	// Just use a TableDual for convenience.
	p := PhysicalTableDual{}.Init(ds.SCtx(), &property.StatsInfo{RowCount: 1}, 0)
	task := &RootTask{
		p: p,
	}
	planCounter.Dec(1)
	return task, 1, nil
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

// ExhaustPhysicalPlans implements LogicalPlan interface.
func (p *mockLogicalPlan4Test) ExhaustPhysicalPlans(prop *property.PhysicalProperty) ([]base.PhysicalPlan, bool, error) {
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
func (p *mockPhysicalPlan4Test) MemoryUsage() (sum int64) {
	return
}

func TestCostOverflow(t *testing.T) {
	ctx := MockContext()
	defer func() {
		domain.GetDomain(ctx).StatsHandle().Close()
	}()
	// Plan Tree: mockPlan -> mockDataSource
	mockPlan := mockLogicalPlan4Test{costOverflow: true}.Init(ctx.GetPlanCtx())
	mockDS := mockDataSource{}.Init(ctx.GetPlanCtx())
	mockPlan.SetChildren(mockDS)
	// An empty property is enough for this test.
	prop := property.NewPhysicalProperty(property.RootTaskType, nil, false, 0, false)
	task, _, err := mockPlan.FindBestTask(prop, &PlanCounterDisabled, optimizetrace.DefaultPhysicalOptimizeOption())
	require.NoError(t, err)
	// The cost should be overflowed, but the task shouldn't be invalid.
	require.False(t, task.Invalid())
}

func TestEnforcedProperty(t *testing.T) {
	ctx := MockContext()
	defer func() {
		domain.GetDomain(ctx).StatsHandle().Close()
	}()
	// PlanTree : mockLogicalPlan -> mockDataSource
	mockPlan := mockLogicalPlan4Test{}.Init(ctx.GetPlanCtx())
	mockDS := mockDataSource{}.Init(ctx.GetPlanCtx())
	mockPlan.SetChildren(mockDS)

	col0 := &expression.Column{UniqueID: 1}
	col1 := &expression.Column{UniqueID: 2}
	// Use different order, so that mockLogicalPlan cannot generate any of the
	// physical plans.
	item0 := property.SortItem{Col: col0, Desc: false}
	item1 := property.SortItem{Col: col1, Desc: true}
	items := []property.SortItem{item0, item1}

	prop0 := &property.PhysicalProperty{
		SortItems:      items,
		CanAddEnforcer: false,
	}
	// should return invalid task because no physical plan can match this property.
	task, _, err := mockPlan.FindBestTask(prop0, &PlanCounterDisabled, optimizetrace.DefaultPhysicalOptimizeOption())
	require.NoError(t, err)
	require.True(t, task.Invalid())

	prop1 := &property.PhysicalProperty{
		SortItems:      items,
		CanAddEnforcer: true,
	}
	// should return the valid task when the property is enforced.
	task, _, err = mockPlan.FindBestTask(prop1, &PlanCounterDisabled, optimizetrace.DefaultPhysicalOptimizeOption())
	require.NoError(t, err)
	require.False(t, task.Invalid())
}

func TestHintCannotFitProperty(t *testing.T) {
	ctx := MockContext()
	defer func() {
		domain.GetDomain(ctx).StatsHandle().Close()
	}()
	// PlanTree : mockLogicalPlan -> mockDataSource
	mockPlan0 := mockLogicalPlan4Test{
		hasHintForPlan2:  true,
		canGeneratePlan2: true,
	}.Init(ctx.GetPlanCtx())
	mockDS := mockDataSource{}.Init(ctx.GetPlanCtx())
	mockPlan0.SetChildren(mockDS)

	col0 := &expression.Column{UniqueID: 1}
	item0 := property.SortItem{Col: col0}
	items := []property.SortItem{item0}
	// case 1, The property is not empty and enforced, should enforce a sort.
	prop0 := &property.PhysicalProperty{
		SortItems:      items,
		CanAddEnforcer: true,
	}
	task, _, err := mockPlan0.FindBestTask(prop0, &PlanCounterDisabled, optimizetrace.DefaultPhysicalOptimizeOption())
	require.NoError(t, err)
	require.False(t, task.Invalid())
	_, enforcedSort := task.Plan().(*PhysicalSort)
	require.True(t, enforcedSort)
	plan2 := task.Plan().Children()[0]
	mockPhysicalPlan, ok := plan2.(*mockPhysicalPlan4Test)
	require.True(t, ok)
	require.Equal(t, 2, mockPhysicalPlan.planType)

	// case 2, The property is not empty but not enforced, still need to enforce a sort
	// to ensure the hint can work
	prop1 := &property.PhysicalProperty{
		SortItems:      items,
		CanAddEnforcer: false,
	}
	task, _, err = mockPlan0.FindBestTask(prop1, &PlanCounterDisabled, optimizetrace.DefaultPhysicalOptimizeOption())
	require.NoError(t, err)
	require.False(t, task.Invalid())
	_, enforcedSort = task.Plan().(*PhysicalSort)
	require.True(t, enforcedSort)
	plan2 = task.Plan().Children()[0]
	mockPhysicalPlan, ok = plan2.(*mockPhysicalPlan4Test)
	require.True(t, ok)
	require.Equal(t, 2, mockPhysicalPlan.planType)

	// case 3, The hint cannot work even if the property is empty, should return a warning
	// and generate physicalPlan1.
	prop2 := &property.PhysicalProperty{
		SortItems:      items,
		CanAddEnforcer: false,
	}
	mockPlan1 := mockLogicalPlan4Test{
		hasHintForPlan2:  true,
		canGeneratePlan2: false,
	}.Init(ctx)
	mockPlan1.SetChildren(mockDS)
	task, _, err = mockPlan1.FindBestTask(prop2, &PlanCounterDisabled, optimizetrace.DefaultPhysicalOptimizeOption())
	require.NoError(t, err)
	require.False(t, task.Invalid())
	require.Equal(t, uint16(1), ctx.GetSessionVars().StmtCtx.WarningCount())
	// Because physicalPlan1 can match the property, so we should get it.
	mockPhysicalPlan, ok = task.Plan().(*mockPhysicalPlan4Test)
	require.True(t, ok)
	require.Equal(t, 1, mockPhysicalPlan.planType)

	// case 4, Similar to case 3, but the property is enforced now. Ths result should be
	// the same with case 3.
	ctx.GetSessionVars().StmtCtx.SetWarnings(nil)
	prop3 := &property.PhysicalProperty{
		SortItems:      items,
		CanAddEnforcer: true,
	}
	task, _, err = mockPlan1.FindBestTask(prop3, &PlanCounterDisabled, optimizetrace.DefaultPhysicalOptimizeOption())
	require.NoError(t, err)
	require.False(t, task.Invalid())
	require.Equal(t, uint16(1), ctx.GetSessionVars().StmtCtx.WarningCount())
	// Because physicalPlan1 can match the property, so we don't need to enforce a sort.
	mockPhysicalPlan, ok = task.Plan().(*mockPhysicalPlan4Test)
	require.True(t, ok)
	require.Equal(t, 1, mockPhysicalPlan.planType)
}

func TestIndexJoinSkylinePruningWithoutStableNDV(t *testing.T) {
	ctx := mock.NewContext().GetPlanCtx()
	col := &expression.Column{UniqueID: 1}
	ranges := ranger.FullIntRange(false)
	buildCandidate := func(count float64) *candidatePath {
		path := &util.AccessPath{
			Index:            &model.IndexInfo{},
			IdxCols:          []*expression.Column{col},
			IdxColLens:       []int{types.UnspecifiedLength},
			FullIdxCols:      []*expression.Column{col},
			FullIdxColLens:   []int{types.UnspecifiedLength},
			CountAfterAccess: count,
			IsSingleScan:     true,
			Ranges:           ranges,
		}
		result := indexJoinPathConstructResult(ctx, &indexJoinPathInfo{},
			&indexJoinPathTmp{curIdxOff2KeyOff: []int{0}}, ranges, path, nil, nil, nil, false, 1)
		return result.candidate
	}
	// Without stable join-key NDV, full-table counts cannot prove which runtime
	// lookup reads fewer rows. Leave the candidates for the IndexJoin comparison.
	result, _ := compareCandidates(ctx, nil, &property.PhysicalProperty{ExpectedCnt: math.MaxFloat64},
		buildCandidate(2000000), buildCandidate(1000))
	require.Zero(t, result)
}

func TestRangeCountComparison(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		threshold            int64
		lhsRanges, rhsRanges int
		lhsCount, rhsCount   int
		want                 int
	}{
		{"disabled", 0, 1001, 1, 3, 2, 1},
		{"below threshold", 1000, 999, 1, 3, 2, 1},
		{"at threshold", 1000, 1000, 1, 3, 2, 1},
		{"above threshold", 1000, 1001, 1, 3, 2, 0},
		{"both above threshold", 1000, 1001, 1002, 3, 2, 0},
		{"only weaker candidate above threshold", 1000, 1, 1001, 3, 2, 1},
		{"equal predicate counts", 1000, 1001, 1, 2, 2, 0},
		{"single range", 1, 1, 1, 3, 2, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lhs := &candidatePath{path: &util.AccessPath{Ranges: make(ranger.Ranges, tc.lhsRanges)}, eqOrInCount: tc.lhsCount}
			rhs := &candidatePath{path: &util.AccessPath{Ranges: make(ranger.Ranges, tc.rhsRanges)}, eqOrInCount: tc.rhsCount}
			require.Equal(t, tc.want, compareEqOrIn(lhs, rhs, tc.threshold))
			require.Equal(t, -tc.want, compareEqOrIn(rhs, lhs, tc.threshold))
			// IndexMerge's predicate counts remain incomparable, even with the threshold disabled.
			lhs.path.PartialIndexPaths = []*util.AccessPath{{}}
			require.Zero(t, compareEqOrIn(lhs, rhs, tc.threshold))
			require.Zero(t, compareEqOrIn(rhs, lhs, tc.threshold))
		})
	}
}

// TestRiskSkylinePruning checks how the worst case of CountAfterAccess changes skyline pruning.
// Every case is also run without a worst case, where the result must be what it was before risk
// was considered.
func TestRiskSkylinePruning(t *testing.T) {
	ctx := mock.NewContext().GetPlanCtx()
	prop := &property.PhysicalProperty{ExpectedCnt: math.MaxFloat64}
	type side struct {
		cols            []int64
		eqOrInCount     int
		count, min, max float64
		countAfterIndex float64
	}
	newCandidate := func(id int64, s side, withRisk bool) *candidatePath {
		colMap := make(map[int64]int, len(s.cols))
		for _, col := range s.cols {
			colMap[col] = -1
		}
		path := &util.AccessPath{
			Index:            &model.IndexInfo{ID: id},
			Ranges:           make(ranger.Ranges, 1),
			IsSingleScan:     true,
			CountAfterAccess: s.count,
			CountAfterIndex:  s.countAfterIndex,
		}
		if withRisk {
			path.MinCountAfterAccess, path.MaxCountAfterAccess = s.min, s.max
		}
		return &candidatePath{path: path, accessCondsColMap: colMap, eqOrInCount: s.eqOrInCount}
	}
	for _, tc := range []struct {
		name                 string
		lhs, rhs             side
		wantNoRisk, wantRisk int
	}{
		{
			// The same columns, lhs has one more equal/IN predicate. lhs is estimated out of range,
			// so it must not prune rhs on predicate counts.
			name:       "riskier candidate does not prune on predicates",
			lhs:        side{cols: []int64{1}, eqOrInCount: 2, count: 10, min: 1, max: 5000},
			rhs:        side{cols: []int64{1}, eqOrInCount: 1, count: 10, min: 10, max: 10},
			wantNoRisk: 1, wantRisk: 0,
		},
		{
			// rhs reads over 1000 times fewer rows by its estimate, but its worst case is larger
			// than what lhs reads. The row count rule must not prune lhs.
			name:       "row count rule does not prefer the riskier candidate",
			lhs:        side{cols: []int64{1}, count: 200000, min: 200000, max: 200000},
			rhs:        side{cols: []int64{1}, count: 150, min: 1, max: 500000},
			wantNoRisk: -1, wantRisk: 0,
		},
		{
			// Different columns are not comparable. lhs has lower risk and more equal/IN
			// predicates, which is enough to win.
			name:       "lower risk wins between incomparable candidates",
			lhs:        side{cols: []int64{1}, eqOrInCount: 2, count: 10, min: 10, max: 10},
			rhs:        side{cols: []int64{2}, eqOrInCount: 1, count: 10, min: 1, max: 5000},
			wantNoRisk: 0, wantRisk: 1,
		},
		{
			// Lower risk alone does not win between incomparable candidates.
			name:       "lower risk alone does not win",
			lhs:        side{cols: []int64{1}, eqOrInCount: 1, count: 10, min: 10, max: 10},
			rhs:        side{cols: []int64{2}, eqOrInCount: 1, count: 10, min: 1, max: 5000},
			wantNoRisk: 0, wantRisk: 0,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, withRisk := range []bool{false, true} {
				want := tc.wantNoRisk
				if withRisk {
					want = tc.wantRisk
				}
				lhs, rhs := newCandidate(1, tc.lhs, withRisk), newCandidate(2, tc.rhs, withRisk)
				result, _ := compareCandidates(ctx, nil, prop, lhs, rhs)
				require.Equal(t, want, result, "withRisk=%v", withRisk)
				result, _ = compareCandidates(ctx, nil, prop, rhs, lhs)
				require.Equal(t, -want, result, "reversed: withRisk=%v", withRisk)
			}
		})
	}
}

func TestRangeCountSkyline(t *testing.T) {
	ctx := mock.NewContext()
	prop := property.NewPhysicalProperty(property.RootTaskType, nil, false, 0, false)
	newCandidate := func(id int64, eqCount, rangeCount int) *candidatePath {
		return &candidatePath{
			path: &util.AccessPath{
				Index:            &model.IndexInfo{ID: id},
				Ranges:           make(ranger.Ranges, rangeCount),
				IsSingleScan:     true,
				CountAfterAccess: 10,
			},
			accessCondsColMap: map[int64]int{1: -1},
			eqOrInCount:       eqCount,
		}
	}
	for _, pseudo := range []bool{false, true} {
		stats := &statistics.Table{
			HistColl:              statistics.HistColl{Pseudo: pseudo},
			ColAndIdxExistenceMap: statistics.NewColAndIndexExistenceMapWithoutSize(),
		}
		if !pseudo {
			stats.ColAndIdxExistenceMap.InsertIndex(1, true)
			stats.ColAndIdxExistenceMap.InsertIndex(2, true)
		}
		lhs, rhs := newCandidate(1, 3, 1001), newCandidate(2, 2, 1)
		for _, tc := range []struct {
			threshold int64
			want      int
		}{{0, 1}, {1001, 1}, {1000, 0}} {
			ctx.GetSessionVars().RangeMaxCount = tc.threshold
			result, _ := compareCandidates(ctx.GetPlanCtx(), stats, prop, lhs, rhs)
			require.Equal(t, tc.want, result, "pseudo=%v threshold=%d", pseudo, tc.threshold)
			result, _ = compareCandidates(ctx.GetPlanCtx(), stats, prop, rhs, lhs)
			require.Equal(t, -tc.want, result, "reversed: pseudo=%v threshold=%d", pseudo, tc.threshold)
		}
	}

	// A missing-statistics index must not retain its extra equality/IN preference above the threshold.
	stats := &statistics.Table{ColAndIdxExistenceMap: statistics.NewColAndIndexExistenceMapWithoutSize()}
	stats.ColAndIdxExistenceMap.InsertIndex(2, true)
	lhs, rhs := newCandidate(1, 3, 1001), newCandidate(2, 2, 1)
	for _, tc := range []struct {
		threshold int64
		want      int
	}{{0, 1}, {1001, 1}, {1000, 0}} {
		ctx.GetSessionVars().RangeMaxCount = tc.threshold
		result, _ := compareCandidates(ctx.GetPlanCtx(), stats, prop, lhs, rhs)
		require.Equal(t, tc.want, result)
		result, _ = compareCandidates(ctx.GetPlanCtx(), stats, prop, rhs, lhs)
		require.Equal(t, -tc.want, result)
	}
}

func TestMissingStatsIndexVsFullScan(t *testing.T) {
	ctx := MockContext()
	defer domain.GetDomain(ctx).StatsHandle().Close()
	prop := property.NewPhysicalProperty(property.RootTaskType, nil, false, 0, false)
	// The table has statistics, but index 1 does not.
	stats := &statistics.Table{ColAndIdxExistenceMap: statistics.NewColAndIndexExistenceMapWithoutSize()}
	idx := &candidatePath{
		path:              &util.AccessPath{Index: &model.IndexInfo{ID: 1}, Ranges: make(ranger.Ranges, 1), CountAfterAccess: 10},
		accessCondsColMap: map[int64]int{1: -1, 2: -1},
		eqOrInCount:       2,
	}
	tbl := &candidatePath{
		path:              &util.AccessPath{IsIntHandlePath: true, Ranges: ranger.FullIntRange(false), IsSingleScan: true, CountAfterAccess: 1000},
		accessCondsColMap: map[int64]int{},
	}
	// The missing-statistics index with 2 equal predicates wins over a full table scan,
	// independent of tidb_opt_prefer_range_scan.
	for _, preferRange := range []bool{false, true} {
		ctx.GetSessionVars().SetAllowPreferRangeScan(preferRange)
		result, missingStats := compareCandidates(ctx.GetPlanCtx(), stats, prop, idx, tbl)
		require.Equal(t, 1, result, "preferRange=%v", preferRange)
		require.True(t, missingStats)
		result, _ = compareCandidates(ctx.GetPlanCtx(), stats, prop, tbl, idx)
		require.Equal(t, -1, result, "reversed: preferRange=%v", preferRange)
	}

	// A non-covering missing-statistics index estimated to read most of the table must not prune
	// the full table scan, see https://github.com/pingcap/tidb/issues/72561.
	broad := &candidatePath{
		path:              &util.AccessPath{Index: &model.IndexInfo{ID: 1}, Ranges: make(ranger.Ranges, 900), CountAfterAccess: 900},
		accessCondsColMap: map[int64]int{1: -1, 2: -1},
		eqOrInCount:       2,
	}
	result, missingStats := compareCandidates(ctx.GetPlanCtx(), stats, prop, broad, tbl)
	require.Equal(t, 0, result)
	require.False(t, missingStats)
	result, _ = compareCandidates(ctx.GetPlanCtx(), stats, prop, tbl, broad)
	require.Equal(t, 0, result)
	// The threshold is the default selectivity (0.8) of the table.
	broad.path.CountAfterAccess = 800
	result, _ = compareCandidates(ctx.GetPlanCtx(), stats, prop, broad, tbl)
	require.Equal(t, 0, result)
	broad.path.CountAfterAccess = 799
	result, missingStats = compareCandidates(ctx.GetPlanCtx(), stats, prop, broad, tbl)
	require.Equal(t, 1, result)
	require.True(t, missingStats)
	// A covering index has no table lookups, so it may still prune the full table scan.
	broad.path.CountAfterAccess = 900
	broad.path.IsSingleScan = true
	result, missingStats = compareCandidates(ctx.GetPlanCtx(), stats, prop, broad, tbl)
	require.Equal(t, 1, result)
	require.True(t, missingStats)

	// A non-covering index with more ranges than tidb_opt_range_max_count is a broad lookup, even
	// if its estimate is small. Zero disables the range count check.
	broad.path.IsSingleScan = false
	broad.path.CountAfterAccess = 10
	require.False(t, isBroadIndexLookup(broad, 1000, 1000))
	require.True(t, isBroadIndexLookup(broad, 1000, 899))
	require.False(t, isBroadIndexLookup(broad, 1000, 0))
	require.True(t, canPseudoWinnerPrune(broad, tbl, 1000))
	require.False(t, canPseudoWinnerPrune(broad, tbl, 899))
	// Against another index, the winner may always prune.
	require.True(t, canPseudoWinnerPrune(broad, idx, 899))
	ctx.GetSessionVars().RangeMaxCount = 899
	result, missingStats = compareCandidates(ctx.GetPlanCtx(), stats, prop, broad, tbl)
	require.Equal(t, 0, result)
	require.False(t, missingStats)
}
