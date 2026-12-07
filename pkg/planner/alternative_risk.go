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

	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/types"
)

type alternativeRiskCandidate struct {
	plan       base.PhysicalPlan
	names      types.NameSlice
	cost       float64
	logicalCtx logicalPlanBuildCtx
}

// Keep only the cheapest eligible MPP candidate in addition to the ordinary
// CBO winner. Decide once, after all rounds, so selection is order-independent.
type alternativeRiskSelection struct {
	enabled        bool
	disabledReason string
	hasLockClause  bool
	mpp            *alternativeRiskCandidate
	orderedSearch  *orderedScanSearch
}

func newAlternativeRiskSelection(sv *variable.SessionVars, node ast.Node) *alternativeRiskSelection {
	s := &alternativeRiskSelection{}
	switch {
	case !sv.AlternativePlanRiskMode:
		s.disabledReason = "mode_off"
	case !sv.EnableAlternativeLogicalPlans:
		s.disabledReason = "alternative_plans_disabled"
	case sv.IsMPPEnforced():
		s.disabledReason = "mpp_enforced"
	default:
		v := &riskHintVisitor{}
		node.Accept(v)
		s.hasLockClause = v.hasLockClause
		if v.found {
			s.disabledReason = "explicit_plan_hint"
		} else {
			s.enabled = true
		}
	}
	return s
}

func (s *alternativeRiskSelection) consider(
	p base.PhysicalPlan,
	names types.NameSlice,
	cost float64,
	profile core.PhysicalPlanRisk,
	sv *variable.SessionVars,
) {
	if !s.enabled || profile.Risk || !finiteRiskCost(cost) || !core.IsRiskModeMPPAlternative(p) {
		return
	}
	if s.mpp == nil || cost < s.mpp.cost {
		s.mpp = &alternativeRiskCandidate{plan: p, names: names, cost: cost, logicalCtx: saveLogicalPlanBuildCtx(sv)}
	}
}

func finiteRiskCost(cost float64) bool { return cost > 0 && !math.IsInf(cost, 0) && !math.IsNaN(cost) }

func (s *alternativeRiskSelection) choose(cbo core.PhysicalPlanRisk) (*alternativeRiskCandidate, string) {
	if !s.enabled {
		return nil, s.disabledReason
	}
	if s.orderedSearch != nil || orderedScanSignal(cbo) != nil {
		return nil, "ordered_scan_trace_only"
	}
	if !cbo.Risk {
		return nil, "cbo_risk_not_triggered"
	}
	if s.mpp == nil {
		return nil, "no_eligible_mpp"
	}
	if !finiteRiskCost(s.mpp.cost) {
		return nil, "invalid_mpp_cost"
	}
	return s.mpp, "experimental_v3_risk_to_mpp"
}

type orderedScanSearch struct {
	signal   core.PlanRiskSignal
	cost     float64
	readRows *float64
	failed   bool
}

func orderedScanSignal(profile core.PhysicalPlanRisk) *core.PlanRiskSignal {
	for i := range profile.Signals {
		if profile.Signals[i].Kind == core.RiskOrderedIndexLimitLike {
			return &profile.Signals[i]
		}
	}
	return nil
}

// The round's engine and replica gates have already been evaluated from the
// default logical build by the time the final CBO winner reaches this check.
func (s *alternativeRiskSelection) requestOrderedScanSearch(plan base.PhysicalPlan, cost float64, outsideBinding, unlocked bool) bool {
	if !s.enabled || !outsideBinding || !unlocked || s.mpp != nil {
		return false
	}
	signal := core.AssessOrderedIndexLimitRisk(plan)
	if signal == nil || !signal.Risk {
		return false
	}
	s.orderedSearch = &orderedScanSearch{signal: *signal, cost: cost, readRows: core.EstimatePhysicalPlanReadRows(plan)}
	return true
}

func (s *alternativeRiskSelection) orderedScanDecision(plan base.PhysicalPlan, cost float64, profile core.PhysicalPlanRisk, outsideBinding, unlocked bool) map[string]any {
	signal := orderedScanSignal(profile)
	search := s.orderedSearch
	if search != nil {
		signal, cost = &search.signal, search.cost
	}
	if signal == nil {
		return nil
	}
	switched := search != nil && s.mpp != nil && s.mpp.plan == plan && s.mpp.cost < cost
	decision := map[string]any{
		"ordered_scan_matched": true, "ordered_scan_signal": signal, "search_requested": search != nil,
		"mpp_found": s.mpp != nil, "ordinary_cbo_switched": switched,
		"cbo_cost": cost, "tikv_pressure_cost": nil, "mpp_cost": nil,
	}
	if search != nil {
		decision["cbo_risk"] = signal.Risk
		decision["cbo_read_rows"] = search.readRows
	}
	if s.mpp != nil {
		decision["mpp_cost"] = s.mpp.cost
	}
	reason := signal.Reason
	switch {
	case !s.enabled:
		reason = s.disabledReason
	case !outsideBinding:
		reason = "binding"
	case !unlocked:
		reason = "locking_read"
	case switched:
		reason = "ordinary_cbo_switched"
	case search != nil && search.failed:
		reason = "tiflash_search_failed"
	case !signal.Risk:
	case s.mpp == nil:
		reason = "no_eligible_mpp"
	case plan.SCtx().GetSessionVars().CostModelVersion != 2:
		reason = "cost_model_unsupported"
	default:
		if pressure, ok := core.OrderedIndexLimitPressureCost(plan, cost); ok {
			decision["tikv_pressure_cost"] = pressure
			reason = "ordered_scan_trace_only"
		} else {
			reason = "pressure_cost_unavailable"
		}
	}
	decision["reason"] = reason
	return decision
}

type riskHintVisitor struct {
	found         bool
	hasLockClause bool
}

func (v *riskHintVisitor) Enter(n ast.Node) (ast.Node, bool) {
	switch x := n.(type) {
	case *ast.SelectStmt:
		v.hasLockClause = v.hasLockClause || (x.LockInfo != nil && x.LockInfo.LockType != ast.SelectLockNone)
	case *ast.TableOptimizerHint:
		switch x.HintName.L {
		case "set_var", "qb_name", "max_execution_time", "memory_quota", "resource_group":
		default:
			v.found = true
		}
	case *ast.TableName:
		if len(x.IndexHints) > 0 {
			v.found = true
		}
	}
	return n, v.found
}

func (*riskHintVisitor) Leave(n ast.Node) (ast.Node, bool) { return n, true }
