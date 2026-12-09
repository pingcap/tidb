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

type orderedScanSearch struct {
	signal       core.PlanRiskSignal
	cost         float64
	readRows     *float64
	pressureCost float64
	pressureOK   bool
	failed       bool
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
func (s *alternativeRiskSelection) requestOrderedScanSearch(plan base.PhysicalPlan, cost float64, outsideBinding bool) bool {
	if !s.enabled || !outsideBinding || s.hasLockClause || s.mpp != nil ||
		plan.SCtx().GetSessionVars().CostModelVersion != 2 {
		return false
	}
	signal := core.AssessOrderedIndexLimitRisk(plan)
	if signal == nil || !signal.Risk {
		return false
	}
	pressureCost, pressureOK := core.OrderedIndexLimitPressureCost(plan, cost)
	s.orderedSearch = &orderedScanSearch{
		signal: *signal, cost: cost, readRows: core.EstimatePhysicalPlanReadRows(plan),
		pressureCost: pressureCost, pressureOK: pressureOK,
	}
	return true
}

// resolve returns the final risk override and optional trace without changing either plan.
func (s *alternativeRiskSelection) resolve(
	bestPlan base.PhysicalPlan, bestCost float64, cboRisk core.PhysicalPlanRisk, outsideBinding, hasStoreTypeHint, withTrace bool,
) (*alternativeRiskCandidate, map[string]any) {
	signal, search := orderedScanSignal(cboRisk), s.orderedSearch
	cboCost, risk := bestCost, cboRisk.Risk
	var readRows *float64
	var pressureCost float64
	var pressureOK bool
	if search != nil {
		signal, cboCost, risk, readRows = &search.signal, search.cost, search.signal.Risk, search.readRows
		pressureCost, pressureOK = search.pressureCost, search.pressureOK
	} else if withTrace {
		readRows = core.EstimatePhysicalPlanReadRows(bestPlan)
	}
	ordinarySwitched := search != nil && s.mpp != nil && s.mpp.plan == bestPlan && s.mpp.cost < search.cost

	var candidate *alternativeRiskCandidate
	var reason string
	switch {
	case !s.enabled:
		reason = s.disabledReason
	case hasStoreTypeHint:
		reason = "storage_hint"
	case signal != nil && !outsideBinding:
		reason = "binding"
	case signal != nil && s.hasLockClause:
		reason = "locking_read"
	case ordinarySwitched:
		reason = "ordinary_cbo_switched"
	case search != nil && search.failed:
		reason = "tiflash_search_failed"
	case signal != nil && !signal.Risk:
		reason = signal.Reason
	case signal == nil && !cboRisk.Risk:
		reason = "cbo_risk_not_triggered"
	case s.mpp == nil:
		reason = "no_eligible_mpp"
	case !finiteRiskCost(s.mpp.cost):
		reason = "invalid_mpp_cost"
	case signal == nil:
		candidate, reason = s.mpp, "experimental_v3_risk_to_mpp"
	case bestPlan.SCtx().GetSessionVars().CostModelVersion != 2:
		reason = "cost_model_unsupported"
	default:
		if search == nil {
			pressureCost, pressureOK = core.OrderedIndexLimitPressureCost(bestPlan, bestCost)
		}
		switch {
		case !pressureOK || !finiteRiskCost(pressureCost):
			reason = "pressure_cost_unavailable"
		case pressureCost > core.RiskOrderedScanPressureCostMultiplier*s.mpp.cost:
			candidate, reason = s.mpp, "ordered_scan_pressure_to_mpp"
		default:
			reason = "ordered_scan_pressure_below_threshold"
		}
	}

	if !withTrace {
		return candidate, nil
	}
	selectedSource := "cbo"
	if candidate != nil || ordinarySwitched {
		selectedSource = "mpp"
	}
	decision := map[string]any{
		"policy": "experimental_v3", "enabled": s.enabled, "reason": reason,
		"selected_source": selectedSource, "cbo_cost": cboCost, "cbo_risk": risk, "cbo_read_rows": readRows,
	}
	if s.mpp != nil {
		decision["mpp_cost"] = s.mpp.cost
		decision["mpp_read_rows"] = core.EstimatePhysicalPlanReadRows(s.mpp.plan)
	}
	if signal != nil {
		decision["ordered_scan_matched"] = true
		decision["ordered_scan_signal"] = signal
		decision["search_requested"] = search != nil
		decision["mpp_found"] = s.mpp != nil
		decision["ordinary_cbo_switched"] = ordinarySwitched
		decision["min_full_range_rows"] = signal.MinFullRangeRows
		decision["lookup_limit_pushed"] = signal.LookupLimitPushed
		if s.mpp == nil {
			decision["mpp_cost"] = nil
		}
		decision["tikv_pressure_cost"] = nil
		if pressureOK && finiteRiskCost(pressureCost) {
			decision["tikv_pressure_cost"] = pressureCost
		}
	}
	return candidate, decision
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
