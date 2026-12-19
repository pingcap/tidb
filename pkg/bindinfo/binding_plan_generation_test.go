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

package bindinfo

import (
	"math"
	"testing"

	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/planner/util/fixcontrol"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/stretchr/testify/require"
)

func roundTo4Decimal(num float64) float64 {
	return math.Round(num*1e4) / 1e4
}

func TestAdjustFixes(t *testing.T) {
	v, err := adjustFix(fixcontrol.Fix44855, "on")
	require.NoError(t, err)
	require.Equal(t, v, vardef.Off)
	v, err = adjustFix(fixcontrol.Fix44855, "off      ")
	require.NoError(t, err)
	require.Equal(t, v, vardef.On)

	v, err = adjustFix(fixcontrol.Fix45132, "1000")
	require.NoError(t, err)
	require.Equal(t, v, "500")
	v, err = adjustFix(fixcontrol.Fix45132, "30")
	require.NoError(t, err)
	require.Equal(t, v, "15")
	v, err = adjustFix(fixcontrol.Fix45132, "8")
	require.NoError(t, err)
	require.Equal(t, v, "8")
}

func TestAdjustVars(t *testing.T) {
	// adjust cost factor
	v, err := adjustVar(vardef.TiDBOptIndexScanCostFactor, 1.0)
	require.NoError(t, err)
	require.Equal(t, v, 5.0)
	v, err = adjustVar(vardef.TiDBOptIndexScanCostFactor, 5.0)
	require.NoError(t, err)
	require.Equal(t, v, 25.0)
	v, err = adjustVar(vardef.TiDBOptIndexScanCostFactor, 1e5)
	require.NoError(t, err)
	require.Equal(t, v, 5e5)
	v, err = adjustVar(vardef.TiDBOptIndexScanCostFactor, 2e6)
	require.NoError(t, err)
	require.Equal(t, v, 2e6)

	v, err = adjustVar(vardef.TiDBOptOrderingIdxSelRatio, -1.0)
	require.NoError(t, err)
	require.Equal(t, roundTo4Decimal(v.(float64)), 0.1)
	v, err = adjustVar(vardef.TiDBOptOrderingIdxSelRatio, 0.2)
	require.NoError(t, err)
	require.Equal(t, roundTo4Decimal(v.(float64)), 0.3)
	v, err = adjustVar(vardef.TiDBOptOrderingIdxSelRatio, 0.55)
	require.NoError(t, err)
	require.Equal(t, roundTo4Decimal(v.(float64)), 0.65)
	v, err = adjustVar(vardef.TiDBOptOrderingIdxSelRatio, 0.95)
	require.NoError(t, err)
	require.Equal(t, roundTo4Decimal(v.(float64)), 0.95)

	_, err = adjustVar(vardef.TiFlashReplicaRead, -1.0)
	require.Error(t, err) // unsupported
}

func TestStartState(t *testing.T) {
	vars := []string{
		vardef.TiDBOptIndexScanCostFactor,
		vardef.TiDBOptIndexReaderCostFactor,
		vardef.TiDBOptTableReaderCostFactor,
		vardef.TiDBOptTableFullScanCostFactor,
		vardef.TiDBOptTableRangeScanCostFactor,
		vardef.TiDBOptTableRowIDScanCostFactor,
		vardef.TiDBOptTableTiFlashScanCostFactor,
		vardef.TiDBOptIndexLookupCostFactor,
		vardef.TiDBOptIndexMergeCostFactor,
		vardef.TiDBOptSortCostFactor,
		vardef.TiDBOptTopNCostFactor,
		vardef.TiDBOptLimitCostFactor,
		vardef.TiDBOptStreamAggCostFactor,
		vardef.TiDBOptHashAggCostFactor,
		vardef.TiDBOptMergeJoinCostFactor,
		vardef.TiDBOptHashJoinCostFactor,
		vardef.TiDBOptIndexJoinCostFactor,
		vardef.TiDBOptOrderingIdxSelRatio,
		vardef.TiDBOptRiskEqSkewRatio,
		vardef.TiDBOptRiskRangeSkewRatio,
		vardef.TiDBOptRiskGroupNDVSkewRatio,
		vardef.TiDBOptSelectivityFactor,
		vardef.TiDBOptPreferRangeScan,
		vardef.TiDBOptEnableNoDecorrelateInSelect,
		vardef.TiDBOptEnableSemiJoinRewrite,
	}
	fixes := []uint64{fixcontrol.Fix44855, fixcontrol.Fix45132, fixcontrol.Fix52869}

	state, err := getStartState(vars, fixes, 0)
	require.NoError(t, err)
	require.Equal(t, state.Encode(), "1.0000,1.0000,1.0000,1.0000,1.0000,1.0000,1.0000,1.0000,1.0000,1.0000,1.0000,1.0000,1.0000,1.0000,1.0000,1.0000,1.0000,0.0100,0.0000,0.0000,0.0000,0.8000,true,false,false,OFF,1000,OFF")
}

func TestExploreVarsRegistry(t *testing.T) {
	// Every variable that plan generation tunes needs a start value, a setter and an adjuster
	// that agree on the value type.
	names := make([]string, 0, len(exploreVars))
	for name, ev := range exploreVars {
		require.NotNilf(t, ev.def, name)
		require.NotNilf(t, ev.get, name)
		require.NotNilf(t, ev.set, name)
		require.NotNilf(t, ev.adjust, name)
		require.IsTypef(t, ev.def, ev.adjust(ev.def), name)
		names = append(names, name)
	}
	_, err := getStartState(names, nil, 0)
	require.NoError(t, err)

	// Whatever plan generation changes on a pooled session is put back afterwards.
	vars := variable.NewSessionVars(nil)
	vars.HashJoinCostFactor = 3
	restore := restoreExploredSettings(vars)
	for name, ev := range exploreVars {
		require.IsTypef(t, ev.def, ev.get(vars), name)
		ev.set(vars, ev.adjust(ev.adjust(ev.get(vars))))
	}
	vars.CostModelVersion = 1
	vars.OptimizerFixControl = map[uint64]string{fixcontrol.Fix44855: "ON"}
	restore()
	fresh := variable.NewSessionVars(nil)
	for name, ev := range exploreVars {
		if name == vardef.TiDBOptHashJoinCostFactor {
			require.Equal(t, 3.0, ev.get(vars))
			continue
		}
		require.Equalf(t, ev.get(fresh), ev.get(vars), name)
	}
	require.Equal(t, fresh.CostModelVersion, vars.CostModelVersion)
	require.Nil(t, vars.OptimizerFixControl)

	// Variables and fix-controls that are recorded but cannot be tuned are dropped.
	explorable, fixes := explorableVarsAndFixes(
		[]string{vardef.TiDBOptEnableSkipScan, vardef.TiDBOptHashJoinCostFactor, vardef.TiDBOptAggPushDown, vardef.TiDBOptCartesianJoinOrderThreshold},
		[]uint64{fixcontrol.Fix45822, fixcontrol.Fix44855})
	require.Equal(t, []string{vardef.TiDBOptHashJoinCostFactor}, explorable)
	require.Equal(t, []uint64{fixcontrol.Fix44855}, fixes)
}

func TestExploreTiers(t *testing.T) {
	// Rewrites come first, then other switches, join order, access paths, and cost adjustments last.
	require.Equal(t, tierRewrite, exploreVars[vardef.TiDBOptEnableNoDecorrelateInSelect].tier)
	require.Equal(t, tierRewrite, exploreVars[vardef.TiDBOptEnableSemiJoinRewrite].tier)
	require.Equal(t, tierRewrite, exploreVars[vardef.TiDBOptEnableAlternativeLogicalPlans].tier)
	require.Equal(t, tierSwitch, exploreVars[vardef.TiDBOptPreferRangeScan].tier)
	require.Equal(t, tierCost, exploreVars[vardef.TiDBOptHashJoinCostFactor].tier)
	require.Equal(t, tierCost, exploreVars[vardef.TiDBOptOrderingIdxSelRatio].tier)
	for name, ev := range exploreVars {
		_, isSwitch := ev.def.(bool)
		require.Equalf(t, !isSwitch, ev.tier == tierCost, name)
	}

	vars := []string{vardef.TiDBOptEnableSemiJoinRewrite, vardef.TiDBOptPreferRangeScan, vardef.TiDBOptHashJoinCostFactor}
	fixes := []uint64{fixcontrol.Fix44855, fixcontrol.Fix45132}
	start, err := getStartState(vars, fixes, 1)
	require.NoError(t, err)
	require.Equal(t, tierRewrite, start.tier())

	flip := func(s *state, name string) *state {
		for i, n := range s.varNames {
			if n == name {
				return newStateWithNewVar(s, name, exploreVars[name].adjust(s.varValues[i]))
			}
		}
		t.Fatalf("unknown variable %s", name)
		return nil
	}
	rewrite := flip(start, vardef.TiDBOptEnableSemiJoinRewrite)
	swtch := flip(start, vardef.TiDBOptPreferRangeScan)
	fixSwitch := newStateWithNewFix(start, fixcontrol.Fix44855, "ON")
	joinOrder := newStateWithLeading2(start, [2]*tableName{{schema: "test", name: "t1"}, {schema: "test", name: "t2"}})
	cost := flip(start, vardef.TiDBOptHashJoinCostFactor)
	fixCost := newStateWithNewFix(start, fixcontrol.Fix45132, "100")
	indexHinted := newStateWithIndexHint(start, 0, &indexHint{})
	noDecorrelate := newStateWithNoDecorrelateQB(start, ast.NewCIStr("sel_2"))
	require.Equal(t, tierRewrite, rewrite.tier())
	require.Equal(t, tierRewrite, noDecorrelate.tier())
	require.Equal(t, tierSwitch, swtch.tier())
	require.Equal(t, tierSwitch, fixSwitch.tier())
	require.Equal(t, tierJoinOrder, joinOrder.tier())
	require.Equal(t, tierCost, cost.tier())
	require.Equal(t, tierCost, fixCost.tier())
	require.Equal(t, tierAccessPath, indexHinted.tier())

	// A state belongs to the latest tier among its changes, whatever order they were made in.
	require.Equal(t, tierJoinOrder, flip(joinOrder, vardef.TiDBOptEnableSemiJoinRewrite).tier())
	require.Equal(t, tierCost, flip(cost, vardef.TiDBOptEnableSemiJoinRewrite).tier())
	// Flipping a switch back returns to the earlier tier.
	require.Equal(t, tierRewrite, flip(swtch, vardef.TiDBOptPreferRangeScan).tier())

	// The queue drains a tier before the next one, and is first in, first out within a tier.
	var q stateQueue
	rewrite2 := flip(rewrite, vardef.TiDBOptEnableSemiJoinRewrite)
	for _, s := range []*state{cost, indexHinted, joinOrder, swtch, rewrite, fixSwitch, rewrite2} {
		q.push(s)
	}
	for _, want := range []*state{rewrite, rewrite2, swtch, fixSwitch, joinOrder, indexHinted, cost} {
		require.Same(t, want, q.pop())
	}
	require.Nil(t, q.pop())
}
