// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package planner

import (
	"math"
	"testing"

	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

func TestAlternativeRiskSelection(t *testing.T) {
	ctx := mock.NewContextDeprecated().GetPlanCtx()
	ctx.GetSessionVars().CostModelVersion = 1
	plan := core.PhysicalTableDual{}.Init(ctx, nil, 0)
	s := &alternativeRiskSelection{enabled: true, hasLockClause: true, mpp: &alternativeRiskCandidate{cost: 1e12}}
	for _, signals := range [][]core.PlanRiskSignal{nil, {{Kind: "cross_engine_index_probe"}}} {
		p, decision := s.resolve(plan, 1, core.PhysicalPlanRisk{Signals: signals}, false, false, true)
		require.Nil(t, p)
		require.Equal(t, "cbo_risk_not_triggered", decision["reason"])
	}
	risk := core.PhysicalPlanRisk{Risk: true}
	p, decision := s.resolve(plan, 1, risk, false, true, true)
	require.Nil(t, p)
	require.Equal(t, "storage_hint", decision["reason"])
	p, decision = s.resolve(plan, 1, risk, false, false, true)
	require.Same(t, s.mpp, p)
	require.Equal(t, "experimental_v3_risk_to_mpp", decision["reason"])
	p, decision = s.resolve(plan, 1, risk, false, false, false)
	require.Same(t, s.mpp, p)
	require.Nil(t, decision)
	for _, invalid := range []float64{0, -1, math.Inf(1), math.NaN()} {
		s.mpp.cost = invalid
		p, decision = s.resolve(plan, 1, risk, false, false, true)
		require.Nil(t, p)
		require.Equal(t, "invalid_mpp_cost", decision["reason"])
	}
	s.mpp = nil
	p, decision = s.resolve(plan, 1, risk, false, false, true)
	require.Nil(t, p)
	require.Equal(t, "no_eligible_mpp", decision["reason"])
}

func TestAlternativeRiskOrderedScanResolve(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		change       func(*alternativeRiskSelection, *variable.SessionVars, *bool, *bool)
	}{
		{"above_2x", "ordered_scan_pressure_to_mpp", nil},
		{"equal_2x", "ordered_scan_pressure_below_threshold", func(s *alternativeRiskSelection, _ *variable.SessionVars, _, _ *bool) {
			s.orderedSearch.pressureCost = 200
		}},
		{"below_2x", "ordered_scan_pressure_below_threshold", func(s *alternativeRiskSelection, _ *variable.SessionVars, _, _ *bool) {
			s.orderedSearch.pressureCost = 199
		}},
		{"unavailable_snapshot", "pressure_cost_unavailable", func(s *alternativeRiskSelection, _ *variable.SessionVars, _, _ *bool) {
			s.orderedSearch.pressureOK = false
		}},
		{"nonfinite_snapshot", "pressure_cost_unavailable", func(s *alternativeRiskSelection, _ *variable.SessionVars, _, _ *bool) {
			s.orderedSearch.pressureCost = math.Inf(1)
		}},
		{"unavailable_without_search", "pressure_cost_unavailable", func(s *alternativeRiskSelection, _ *variable.SessionVars, _, _ *bool) {
			s.orderedSearch = nil
		}},
		{"storage_hint", "storage_hint", func(s *alternativeRiskSelection, _ *variable.SessionVars, _, hint *bool) {
			s.orderedSearch = nil
			*hint = true
		}},
		{"binding", "binding", func(s *alternativeRiskSelection, _ *variable.SessionVars, outside, _ *bool) {
			s.orderedSearch = nil
			*outside = false
		}},
		{"lock", "locking_read", func(s *alternativeRiskSelection, _ *variable.SessionVars, _, _ *bool) {
			s.orderedSearch = nil
			s.hasLockClause = true
		}},
		{"v1_with_candidate", "cost_model_unsupported", func(s *alternativeRiskSelection, sv *variable.SessionVars, _, _ *bool) {
			s.orderedSearch = nil
			sv.CostModelVersion = 1
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := mock.NewContextDeprecated().GetPlanCtx()
			sv := ctx.GetSessionVars()
			sv.CostModelVersion = 2
			plan := core.PhysicalTableDual{}.Init(ctx, nil, 0)
			signal := core.PlanRiskSignal{
				Kind: core.RiskOrderedIndexLimitLike, Risk: true,
				OrderedIndexLimitRisk: &core.OrderedIndexLimitRisk{MinFullRangeRows: 65536, ThresholdMatched: true},
			}
			risk := core.PhysicalPlanRisk{Risk: true, Signals: []core.PlanRiskSignal{signal}}
			s := &alternativeRiskSelection{
				enabled: true,
				mpp:     &alternativeRiskCandidate{cost: 100},
				orderedSearch: &orderedScanSearch{
					signal: signal, cost: 50, pressureCost: math.Nextafter(200, math.Inf(1)), pressureOK: true,
				},
			}
			outside, hint := true, false
			if tc.change != nil {
				tc.change(s, sv, &outside, &hint)
			}
			p, decision := s.resolve(plan, 50, risk, outside, hint, true)
			require.Equal(t, tc.reason, decision["reason"])
			if tc.name == "above_2x" {
				require.Same(t, s.mpp, p)
				require.Equal(t, "mpp", decision["selected_source"])
			} else {
				require.Nil(t, p)
				require.Equal(t, "cbo", decision["selected_source"])
			}
			require.Equal(t, s.orderedSearch != nil, decision["search_requested"])
			require.Equal(t, float64(65536), decision["min_full_range_rows"])
			require.Equal(t, false, decision["lookup_limit_pushed"])
		})
	}
}

// CheckOrderedScanPreviousCandidate exercises resolve with a real TiKV tree and
// an MPP candidate from an earlier round, without an ordered-search snapshot.
func CheckOrderedScanPreviousCandidate(t *testing.T, tikv, mpp base.PhysicalPlan, cboCost float64) {
	t.Helper()
	risk := core.AssessPhysicalPlanRisk(tikv)
	require.True(t, risk.Risk)
	pressure, ok := core.OrderedIndexLimitPressureCost(tikv, cboCost)
	require.True(t, ok)
	for _, tc := range []struct {
		cost   float64
		reason string
	}{
		{pressure / 2, "ordered_scan_pressure_below_threshold"},
		{math.Nextafter(pressure/2, 0), "ordered_scan_pressure_to_mpp"},
	} {
		s := &alternativeRiskSelection{enabled: true, mpp: &alternativeRiskCandidate{plan: mpp, cost: tc.cost}}
		p, decision := s.resolve(tikv, cboCost, risk, true, false, true)
		require.Equal(t, tc.reason, decision["reason"])
		require.Equal(t, pressure, decision["tikv_pressure_cost"])
		require.Equal(t, false, decision["search_requested"])
		if tc.cost < pressure/2 {
			require.Same(t, s.mpp, p)
			require.Equal(t, "mpp", decision["selected_source"])
			pNoTrace, nilDecision := s.resolve(tikv, cboCost, risk, true, false, false)
			require.Same(t, s.mpp, pNoTrace)
			require.Nil(t, nilDecision)
		} else {
			require.Nil(t, p)
			require.Equal(t, "cbo", decision["selected_source"])
		}
	}
	// Verify every guard blocks the exact candidate that otherwise switches.
	switchableCost := math.Nextafter(pressure/2, 0)
	sv := tikv.SCtx().GetSessionVars()
	prevVer := sv.CostModelVersion
	t.Cleanup(func() { sv.CostModelVersion = prevVer })
	for _, guard := range []struct {
		name, reason string
		outside      bool
		hint         bool
		lock         bool
		costModelVer int
	}{
		{"storage_hint", "storage_hint", true, true, false, 2},
		{"binding", "binding", false, false, false, 2},
		{"locking_read", "locking_read", true, false, true, 2},
		{"cost_model_unsupported", "cost_model_unsupported", true, false, false, 1},
	} {
		sv.CostModelVersion = guard.costModelVer
		s := &alternativeRiskSelection{
			enabled:       true,
			hasLockClause: guard.lock,
			mpp:           &alternativeRiskCandidate{plan: mpp, cost: switchableCost},
		}
		p, decision := s.resolve(tikv, cboCost, risk, guard.outside, guard.hint, true)
		require.Nil(t, p, guard.name)
		require.Equal(t, "cbo", decision["selected_source"], guard.name)
		require.Equal(t, guard.reason, decision["reason"], guard.name)
	}
	sv.CostModelVersion = prevVer
}

func TestAlternativeRiskGates(t *testing.T) {
	sv := variable.NewSessionVars(nil)
	sv.EnableAlternativeLogicalPlans = true
	parse := parser.New()
	node, err := parse.ParseOneStmt("select * from t", "", "")
	require.NoError(t, err)
	require.False(t, newAlternativeRiskSelection(sv, node).enabled)
	sv.AlternativePlanRiskMode = true
	require.True(t, newAlternativeRiskSelection(sv, node).enabled)
	sv.EnableAlternativeLogicalPlans = false
	require.False(t, newAlternativeRiskSelection(sv, node).enabled)
	sv.EnableAlternativeLogicalPlans = true
	for _, sql := range []string{
		"select /*+ inl_join(t) */ * from t",
		"select /*+ read_from_storage(tiflash[t]) */ * from t",
		"select * from t use index(k)",
	} {
		node, err = parse.ParseOneStmt(sql, "", "")
		require.NoError(t, err)
		s := newAlternativeRiskSelection(sv, node)
		require.False(t, s.enabled)
		require.Equal(t, "explicit_plan_hint", s.disabledReason)
	}
}

func TestAlternativeRiskStatementHints(t *testing.T) {
	sv := variable.NewSessionVars(nil)
	sv.EnableAlternativeLogicalPlans, sv.AlternativePlanRiskMode = true, true
	for _, h := range []string{"max_execution_time(100)", "memory_quota(1 MB)", "resource_group(rg)", "qb_name(main)"} {
		node, err := parser.New().ParseOneStmt("select /*+ "+h+" */ * from t", "", "")
		require.NoError(t, err)
		require.True(t, newAlternativeRiskSelection(sv, node).enabled, h)
	}
}
