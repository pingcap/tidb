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

func TestMergeInlineHints(t *testing.T) {
	planHints := "hash_agg(@`sel_1`), use_index(@`sel_1` `test`.`t` `a`), leading(`t`@`sel_1`, `t1`@`sel_1`)"
	for _, c := range []struct {
		planHints string
		body      string
		hints     string
		remaining string
	}{
		// no hint block directly after SELECT
		{planHints, " a from t", planHints, " a from t"},
		{planHints, " a, (select /*+ stream_agg() */ max(a) from t1) from t", planHints, " a, (select /*+ stream_agg() */ max(a) from t1) from t"},
		{planHints, " '/*+ stream_agg() */' from t", planHints, " '/*+ stream_agg() */' from t"},
		// hints that cannot be derived from the plan are kept, and their values are not changed
		{planHints, " /*+ SET_VAR(time_zone='Asia/Shanghai') max_execution_time(1000) */ a from t",
			planHints + ", SET_VAR(time_zone = 'Asia/Shanghai'), MAX_EXECUTION_TIME(1000)", " a from t"},
		{planHints, "/*+\nmemory_quota(1 gb),\nqb_name(qb) */a from t",
			planHints + ", MEMORY_QUOTA(1024 MB), QB_NAME(`qb`)", "a from t"},
		// hints of the same kind are replaced by the hints of the plan
		{planHints, " /*+ leading(t1, t) use_index(t, b) hash_agg() no_index_merge() */ a from t",
			planHints + ", NO_INDEX_MERGE()", " a from t"},
		{planHints, ` /*+ SET_VAR(sql_mode='a\\b''c') */ a from t`,
			planHints + `, SET_VAR(sql_mode = 'a\\b''c')`, " a from t"},
		// hints that cannot be restored must not break the other hints
		{planHints, " /*+ write_slow_log max_execution_time(1000) */ a from t",
			planHints + ", MAX_EXECUTION_TIME(1000)", " a from t"},
		// invalid and empty hint blocks
		{planHints, " /*+ unknown_hint(t) */ a from t", planHints, " a from t"},
		{planHints, " /*+ */ a from t", planHints, " a from t"},
		// no hints for the plan
		{"", " a from t", "", " a from t"},
		{"", " /*+ max_execution_time(1000) */ a from t", "MAX_EXECUTION_TIME(1000)", " a from t"},
	} {
		hints, remaining, err := mergeInlineHints(c.planHints, c.body)
		require.NoError(t, err, c.body)
		require.Equal(t, c.hints, hints, c.body)
		require.Equal(t, c.remaining, remaining, c.body)
	}
}
