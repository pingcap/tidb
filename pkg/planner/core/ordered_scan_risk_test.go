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

package core

import (
	"encoding/json"
	"math"
	"testing"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/property"
	"github.com/pingcap/tidb/pkg/planner/util/costusage"
	"github.com/pingcap/tidb/pkg/planner/util/optimizetrace"
	"github.com/pingcap/tidb/pkg/sessionctx/stmtctx"
	"github.com/pingcap/tidb/pkg/statistics"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

func orderedRiskFixture(t *testing.T, side string, lookup, pushed bool) (*PhysicalProjection, *PhysicalLimit, *PhysicalIndexScan, *PhysicalSelection) {
	t.Helper()
	ctx := mock.NewContextDeprecated().GetPlanCtx()
	sv := ctx.GetSessionVars()
	sv.CostModelVersion = 2
	sv.IndexScanCostFactor, sv.TableRowIDScanCostFactor = 1.7, 2.3
	sv.IndexReaderCostFactor, sv.IndexLookupCostFactor, sv.LimitCostFactor = 0.8, 1.5, 1.3
	sv.SetIndexLookupConcurrency(3)
	sv.SetDistSQLScanConcurrency(7)
	sv.SetProjectionConcurrency(2)
	sv.IndexLookupSize = 32
	strType := types.NewFieldType(mysql.TypeVarString)
	strType.SetFlen(24)
	strType.SetCharset("utf8mb4")
	strType.SetCollate("utf8mb4_bin")
	col := &expression.Column{UniqueID: 1, RetType: strType}
	schema := expression.NewSchema(col)
	makeStats := func(rows float64) *property.StatsInfo {
		return &property.StatsInfo{RowCount: rows, StatsVersion: 1}
	}
	like := expression.NewFunctionInternal(ctx.GetExprCtx(), ast.Like, types.NewFieldType(mysql.TypeTiny), col,
		&expression.Constant{Value: types.NewStringDatum("%secret%"), RetType: strType}, expression.NewInt64Const(int64('\\'))).(*expression.ScalarFunction)
	like.MarkNonPrefixLikeLiteral(ctx.GetExprCtx().GetEvalCtx(), "%secret%", '\\')
	require.True(t, like.IsNonPrefixLikeLiteral())
	filter := PhysicalSelection{Conditions: []expression.Expression{like}}.Init(ctx, makeStats(64), 0)
	index := PhysicalIndexScan{
		KeepOrder: true, Desc: true, Table: &model.TableInfo{ID: 1}, Index: &model.IndexInfo{Tp: pmodel.IndexTypeBtree},
		accessRangeCount: 65536, hasAccessRangeCount: true, limitAdjustedForRiskTrace: true,
		tblColHists: &statistics.HistColl{Pseudo: true},
	}.Init(ctx, 0)
	index.SetSchema(schema)
	index.dataSourceSchema = schema
	index.SetStats(makeStats(128))
	limit := PhysicalLimit{Offset: 8, Count: 16}.Init(ctx, makeStats(16), 0)
	limit.SetSchema(schema)
	var indexPlan base.PhysicalPlan = index
	if side == "index" || side == "index_with_table_filter" {
		filter.SetChildren(index)
		indexPlan = filter
	}
	var reader base.PhysicalPlan
	if lookup {
		tableRows := 128.0
		if pushed {
			tableRows = 16
		}
		table := PhysicalTableScan{Table: index.Table, tblCols: schema.Columns, tblColHists: index.tblColHists}.Init(ctx, 0)
		table.SetSchema(schema)
		table.SetStats(makeStats(tableRows))
		tablePlan := base.PhysicalPlan(table)
		if side == "table" || side == "mixed" {
			filter.SetChildren(table)
			tablePlan = filter
		} else if side == "index_with_table_filter" {
			payload := &expression.Column{UniqueID: 2, RetType: types.NewFieldType(mysql.TypeLonglong)}
			eq := expression.NewFunctionInternal(ctx.GetExprCtx(), ast.EQ, types.NewFieldType(mysql.TypeTiny), payload, expression.NewInt64Const(1))
			tableFilter := PhysicalSelection{Conditions: []expression.Expression{eq}}.Init(ctx, makeStats(64), 0)
			tableFilter.SetChildren(table)
			tablePlan = tableFilter
		}
		p := PhysicalIndexLookUpReader{indexPlan: indexPlan, tablePlan: tablePlan, keepOrder: true, expectedCnt: 24}.Init(ctx, 0, 0)
		if pushed {
			p.PushedLimit = &PushedDownLimit{Offset: limit.Offset, Count: limit.Count, consumerID: limit.ID()}
		}
		reader = p
	} else {
		p := PhysicalIndexReader{indexPlan: indexPlan}.Init(ctx, 0)
		p.SetSchema(schema)
		p.SetStats(indexPlan.StatsInfo())
		reader = p
	}
	child := reader
	if side == "root" {
		filter.SetChildren(reader)
		child = filter
	} else if side == "mixed" {
		rootFilter := PhysicalSelection{Conditions: []expression.Expression{like}}.Init(ctx, makeStats(32), 0)
		rootFilter.SetChildren(reader)
		child = rootFilter
	}
	if !pushed {
		limit.SetChildren(child)
		child = limit
	}
	projection := PhysicalProjection{Exprs: []expression.Expression{col}}.Init(ctx, makeStats(16), 0)
	projection.SetChildren(child)
	return projection, limit, index, filter
}

func TestOrderedScanRiskPath(t *testing.T) {
	for _, tc := range []struct {
		name, side, filterSide string
		lookup, pushed         bool
		belowRows, minRows     float64
	}{
		{"covering", "index", "index_side", false, false, 300000, 1 << 20},
		{"covering_root", "root", "root_side", false, false, 300000, 1 << 20},
		{"lookup_pushed", "index", "index_side", true, true, 300000, 1 << 20},
		{"lookup_table", "table", "table_side", true, false, 65535, 65536},
		{"lookup_root", "root", "root_side", true, false, 65535, 65536},
		{"lookup_mixed", "mixed", "table_side,root_side", true, false, 65535, 65536},
		{"lookup_non_like_table_filter", "index_with_table_filter", "index_side", true, false, 65535, 65536},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan, _, index, _ := orderedRiskFixture(t, tc.side, tc.lookup, tc.pushed)
			for _, fullRows := range []float64{tc.belowRows, tc.minRows} {
				index.accessRangeCount = fullRows
				profile := AssessPhysicalPlanRisk(plan)
				matched := fullRows == tc.minRows
				require.Equal(t, matched, profile.Risk)
				require.Len(t, profile.Signals, 1)
				s := profile.Signals[0]
				require.Equal(t, RiskOrderedIndexLimitLike, s.Kind)
				require.Equal(t, tc.filterSide, s.FilterSide)
				require.Equal(t, tc.pushed, s.LookupLimitPushed)
				require.Equal(t, tc.minRows, s.MinFullRangeRows)
				require.Equal(t, matched, s.ThresholdMatched)
				require.Equal(t, matched, s.Risk)
				if !matched {
					require.Equal(t, "ordered_scan_below_threshold", s.Reason)
				}
				require.Equal(t, uint64(8), s.LimitOffset)
				require.Equal(t, uint64(16), s.LimitCount)
				require.Equal(t, uint64(24), s.LimitDemand)
				encoded, err := json.Marshal(s)
				require.NoError(t, err)
				require.NotContains(t, string(encoded), "secret")
			}
		})
	}
	plan, limit, index, _ := orderedRiskFixture(t, "index", false, false)
	limit.Offset = math.MaxUint64 - 2
	require.Equal(t, uint64(math.MaxUint64), AssessOrderedIndexLimitRisk(plan).LimitDemand)
	limit.Offset = 8
	for _, tc := range []struct {
		name   string
		change func(*PhysicalIndexScan)
		reason string
	}{
		{"insufficient_reduction", func(s *PhysicalIndexScan) {
			s.StatsInfo().RowCount = RiskOrderedScanMinCoveringFullRows/RiskOrderedScanMinReductionFactor + 1
		}, "ordered_scan_below_threshold"},
		{"no_adjustment", func(s *PhysicalIndexScan) { s.limitAdjustedForRiskTrace = false }, "ordered_scan_limit_not_adjusted"},
		{"pseudo", func(s *PhysicalIndexScan) { s.StatsInfo().StatsVersion = 0 }, "pseudo_or_unusable_stats"},
		{"used_pseudo", func(s *PhysicalIndexScan) { s.usedStatsInfo = &stmtctx.UsedStatsInfoForTable{} }, "pseudo_or_unusable_stats"},
		{"infinite", func(s *PhysicalIndexScan) { s.StatsInfo().RowCount = math.Inf(1) }, "pseudo_or_unusable_stats"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan, _, index, _ := orderedRiskFixture(t, "index", false, false)
			index.accessRangeCount = RiskOrderedScanMinCoveringFullRows
			tc.change(index)
			s := AssessPhysicalPlanRisk(plan).Signals[0]
			require.False(t, s.Risk)
			require.False(t, s.ThresholdMatched)
			require.Equal(t, tc.reason, s.Reason)
		})
	}
	cloned, err := index.Clone(index.SCtx())
	require.NoError(t, err)
	cached, ok := index.CloneForPlanCache(index.SCtx())
	require.True(t, ok)
	for _, p := range []base.Plan{cloned, cached} {
		s := p.(*PhysicalIndexScan)
		rows, ok := s.AccessRangeCountForRisk()
		require.True(t, ok)
		require.Equal(t, float64(65536), rows)
		require.True(t, s.LimitAdjustedForRiskTrace())
	}
}

func TestOrderedScanRiskExclusions(t *testing.T) {
	for _, name := range []string{"filter_above_limit", "sort", "topn", "agg", "join", "apply", "lock", "union",
		"inner_limit", "prefix_limit", "access_like", "partition", "mv", "global", "partial", "lookup_pushdown", "unordered"} {
		t.Run(name, func(t *testing.T) {
			root, limit, index, filter := orderedRiskFixture(t, "index", true, false)
			ctx, stats := index.SCtx(), index.StatsInfo()
			reader := limit.Children()[0].(*PhysicalIndexLookUpReader)
			switch name {
			case "filter_above_limit":
				reader.indexPlan = index
				filter.SetChildren(limit)
				root.SetChildren(filter)
			case "sort", "topn", "agg", "join", "apply", "lock", "union", "inner_limit":
				var blocker base.PhysicalPlan
				switch name {
				case "sort":
					blocker = PhysicalSort{}.Init(ctx, stats, 0)
				case "topn":
					blocker = PhysicalTopN{}.Init(ctx, stats, 0)
				case "agg":
					blocker = basePhysicalAgg{}.initForHash(ctx, stats, 0)
				case "join":
					blocker = PhysicalHashJoin{}.Init(ctx, stats, 0)
				case "apply":
					blocker = PhysicalApply{}.Init(ctx, stats, 0)
				case "lock":
					blocker = PhysicalLock{}.Init(ctx, stats)
				case "union":
					blocker = PhysicalUnionScan{}.Init(ctx, stats, 0)
				case "inner_limit":
					blocker = PhysicalLimit{Count: 24}.Init(ctx, stats, 0)
				}
				blocker.SetChildren(reader)
				limit.SetChildren(blocker)
			case "prefix_limit":
				limit.PrefixLen = 1
			case "access_like":
				index.AccessCondition = []expression.Expression{filter.Conditions[0].Clone()}
			case "partition":
				index.Table.Partition = &model.PartitionInfo{Enable: true}
			case "mv":
				index.Index.MVIndex = true
			case "global":
				index.Index.Global = true
			case "partial":
				index.Index.ConditionExprString = "a > 0"
			case "lookup_pushdown":
				reader.IndexLookUpPushDown = true
			case "unordered":
				index.KeepOrder = false
			}
			require.Nil(t, AssessOrderedIndexLimitRisk(root))
		})
	}
}

func TestOrderedScanPressureCost(t *testing.T) {
	for _, tc := range []struct {
		side           string
		lookup, pushed bool
	}{
		{"index", false, false},
		{"root", false, false},
		{"table", true, false},
		{"root", true, false},
		{"mixed", true, false},
		{"index", true, true},
	} {
		for _, paging := range []bool{false, true} {
			plan, _, index, _ := orderedRiskFixture(t, tc.side, tc.lookup, tc.pushed)
			path := matchOrderedScanPath(plan)
			require.NotNil(t, path)
			sv := plan.SCtx().GetSessionVars()
			sv.EnablePaging = paging
			actualCbo, err := plan.GetPlanCostVer2(property.RootTaskType, &optimizetrace.PlanCostOption{CostFlag: costusage.CostFlagRecalculate})
			require.NoError(t, err)
			baseline, ok := path.subtreeCost(plan, index.accessRangeCount, false)
			require.True(t, ok)
			require.InEpsilon(t, actualCbo.GetCost(), baseline, 1e-12)

			beforePlan := *plan
			beforeIndex := *index
			beforeStats := *index.StatsInfo()
			var lookup *PhysicalIndexLookUpReader
			var beforeLookup PhysicalIndexLookUpReader
			if tc.lookup {
				lookup = path.reader.(*PhysicalIndexLookUpReader)
				// A cost evaluator must not initialize Paging, even when eligible.
				lookup.Paging = false
				lookup.PlanCostInit = false
				beforeLookup = *lookup
			}
			plan.PlanCostInit = false
			beforePlan.PlanCostInit = false
			index.PlanCostInit = false
			beforeIndex.PlanCostInit = false
			pressure, ok := OrderedIndexLimitPressureCost(plan, baseline)
			require.True(t, ok)
			require.Greater(t, pressure, baseline)
			stressed, ok := path.readerCost(index.accessRangeCount, true)
			require.True(t, ok)
			wantRows := float64(24)
			switch tc.side {
			case "mixed":
				wantRows = index.accessRangeCount / 2
			case "root":
				wantRows = index.accessRangeCount
			}
			if tc.pushed {
				wantRows = 16
			}
			require.Equal(t, wantRows, stressed.rows)
			require.Equal(t, beforePlan, *plan)
			require.Equal(t, beforeIndex, *index)
			require.Equal(t, beforeStats, *index.StatsInfo())
			if lookup != nil {
				require.Equal(t, beforeLookup, *lookup)
			}
			index.accessRangeCount = index.StatsInfo().RowCount
			pressure, ok = OrderedIndexLimitPressureCost(plan, baseline)
			require.True(t, ok)
			require.Equal(t, baseline, pressure)
			sv.CostModelVersion = 1
			_, ok = OrderedIndexLimitPressureCost(plan, baseline)
			require.False(t, ok)
		}
	}
}
