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
	"math"
	"strings"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/ast"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/statistics"
)

const (
	// RiskOrderedIndexLimitLike identifies a residual LIKE on an ordered TiKV scan.
	RiskOrderedIndexLimitLike = "ordered_index_limit_like"
	// RiskOrderedScanMinLookupFullRows is the minimum full range for an unbounded lookup.
	RiskOrderedScanMinLookupFullRows = 1 << 16
	// RiskOrderedScanMinCoveringFullRows is the minimum full range for a covering scan or a lookup with a pushed LIMIT.
	RiskOrderedScanMinCoveringFullRows = 1 << 20
	// RiskOrderedScanMinReductionFactor is the minimum LIMIT reduction ratio.
	RiskOrderedScanMinReductionFactor = 8
	// RiskOrderedScanPressureCostMultiplier is the required pressure-to-MPP cost ratio.
	RiskOrderedScanPressureCostMultiplier = 2.0
)

// OrderedIndexLimitRisk holds compile-time estimates for one range and LIMIT.
type OrderedIndexLimitRisk struct {
	ReaderType        string   `json:"reader_type"`
	FilterSide        string   `json:"filter_side"`
	LimitOffset       uint64   `json:"limit_offset"`
	LimitCount        uint64   `json:"limit_count"`
	LimitDemand       uint64   `json:"limit_demand"`
	FullRangeRows     *float64 `json:"full_range_rows"`
	ReducedScanRows   *float64 `json:"reduced_scan_rows"`
	LimitAdjusted     bool     `json:"limit_adjusted"`
	ThresholdMatched  bool     `json:"threshold_matched"`
	LookupLimitPushed bool     `json:"lookup_limit_pushed"`
	MinFullRangeRows  float64  `json:"min_full_range_rows"`
	statsUnusable     bool
}

type orderedScanPath struct {
	reader          base.PhysicalPlan
	index           *PhysicalIndexScan
	table           *PhysicalTableScan
	rootFilters     []*PhysicalSelection
	indexFilters    []*PhysicalSelection
	tableFilters    []*PhysicalSelection
	offset, count   uint64
	limitConsumerID int
}

func orderedScanDemand(offset, count uint64) uint64 {
	if offset > math.MaxUint64-count {
		return math.MaxUint64
	}
	return offset + count
}

func matchOrderedScanPath(plan base.PhysicalPlan) *orderedScanPath {
	path := &orderedScanPath{}
	node := plan
	rootLimit := false
	for node != nil {
		switch p := node.(type) {
		case *PhysicalProjection:
		case *PhysicalLimit:
			if rootLimit || p.copLimitConsumerID != 0 || !plainOrderedScanLimit(p) {
				return nil
			}
			rootLimit = true
			path.offset, path.count, path.limitConsumerID = p.Offset, p.Count, p.ID()
		case *PhysicalSelection:
			if !rootLimit {
				return nil
			}
			path.rootFilters = append(path.rootFilters, p)
		case *PhysicalIndexReader, *PhysicalIndexLookUpReader:
			path.reader = node
		default:
			return nil
		}
		if path.reader != nil {
			break
		}
		if len(node.Children()) != 1 {
			return nil
		}
		node = node.Children()[0]
	}

	var indexPlan, tablePlan base.PhysicalPlan
	switch p := path.reader.(type) {
	case *PhysicalIndexReader:
		if !rootLimit {
			return nil
		}
		indexPlan = p.indexPlan
	case *PhysicalIndexLookUpReader:
		if p.IndexLookUpPushDown || !p.keepOrder || rootLimit == (p.PushedLimit != nil) {
			return nil
		}
		indexPlan, tablePlan = p.indexPlan, p.tablePlan
		if p.PushedLimit != nil {
			if _, ok := tablePlan.(*PhysicalTableScan); !ok {
				return nil
			}
			path.offset, path.count, path.limitConsumerID = p.PushedLimit.Offset, p.PushedLimit.Count, p.PushedLimit.consumerID
		}
		if tablePlan == nil {
			return nil
		}
	default:
		return nil
	}
	if path.count == 0 || len(path.reader.Children()) != 0 {
		return nil
	}
	var leaf base.PhysicalPlan
	leaf, path.indexFilters = orderedScanCopLeaf(indexPlan, path)
	scan, ok := leaf.(*PhysicalIndexScan)
	if !ok || !scan.KeepOrder || scan.isPartition || scan.Table == nil || scan.Table.GetPartitionInfo() != nil ||
		(scan.prop != nil && scan.prop.PartialOrderInfo != nil) ||
		scan.Index == nil || scan.Index.Tp != pmodel.IndexTypeBtree || scan.Index.Global || scan.Index.MVIndex || scan.Index.VectorInfo != nil ||
		scan.Index.FullTextInfo != nil || scan.Index.HasCondition() {
		return nil
	}
	path.index = scan
	if tablePlan != nil {
		leaf, path.tableFilters = orderedScanCopLeaf(tablePlan, nil)
		table, ok := leaf.(*PhysicalTableScan)
		if !ok || table.StoreType != kv.TiKV || !table.isChildOfIndexLookUp || table.isPartition ||
			table.Table == nil || table.Table.ID != scan.Table.ID {
			return nil
		}
		path.table = table
	}
	return path
}

func plainOrderedScanLimit(p *PhysicalLimit) bool {
	return len(p.PartitionBy) == 0 && p.PrefixCol == nil && p.PrefixLen == 0
}

func orderedScanCopLeaf(plan base.PhysicalPlan, path *orderedScanPath) (base.PhysicalPlan, []*PhysicalSelection) {
	var filters []*PhysicalSelection
	for p := plan; p != nil; p = p.Children()[0] {
		switch x := p.(type) {
		case *PhysicalIndexScan, *PhysicalTableScan:
			if len(p.Children()) == 0 {
				return p, filters
			}
			return nil, nil
		case *PhysicalProjection:
		case *PhysicalSelection:
			filters = append(filters, x)
		case *PhysicalLimit:
			if path == nil || p != plan || !plainOrderedScanLimit(x) || x.Offset != 0 ||
				x.copLimitConsumerID == 0 || x.copLimitConsumerID != path.limitConsumerID ||
				x.Count != orderedScanDemand(path.offset, path.count) {
				return nil, nil
			}
		default:
			return nil, nil
		}
		if len(p.Children()) != 1 {
			return nil, nil
		}
	}
	return nil, nil
}

func orderedScanHasResidualLike(filters []*PhysicalSelection, scan *PhysicalIndexScan) bool {
	var matches func(expression.Expression) bool
	matches = func(expr expression.Expression) bool {
		sf, ok := expr.(*expression.ScalarFunction)
		if !ok {
			return false
		}
		if sf.FuncName.L == ast.LogicAnd {
			for _, arg := range sf.GetArgs() {
				if matches(arg) {
					return true
				}
			}
		}
		if !sf.IsNonPrefixLikeLiteral() {
			return false
		}
		for _, access := range scan.AccessCondition {
			if sf.Equals(access) {
				return false
			}
		}
		return true
	}
	for _, filter := range filters {
		for _, cond := range filter.Conditions {
			if matches(cond) {
				return true
			}
		}
	}
	return false
}

func orderedScanMinFullRows(path *orderedScanPath) (minRows float64, lookupLimitPushed bool) {
	if lookup, ok := path.reader.(*PhysicalIndexLookUpReader); ok {
		if lookup.PushedLimit == nil {
			return RiskOrderedScanMinLookupFullRows, false
		}
		return RiskOrderedScanMinCoveringFullRows, true
	}
	return RiskOrderedScanMinCoveringFullRows, false
}

// AssessOrderedIndexLimitRisk inspects the winning root path for a LIMIT
// consuming an ordered index stream with a residual non-prefix LIKE.
func AssessOrderedIndexLimitRisk(plan base.PhysicalPlan) *PlanRiskSignal {
	path := matchOrderedScanPath(plan)
	if path == nil {
		return nil
	}
	scan := path.index
	var sides []string
	if orderedScanHasResidualLike(path.indexFilters, scan) {
		sides = append(sides, "index_side")
	}
	if orderedScanHasResidualLike(path.tableFilters, scan) {
		sides = append(sides, "table_side")
	}
	if orderedScanHasResidualLike(path.rootFilters, scan) {
		sides = append(sides, "root_side")
	}
	if len(sides) == 0 {
		return nil
	}

	detail := &OrderedIndexLimitRisk{
		ReaderType: path.reader.TP(), FilterSide: strings.Join(sides, ","),
		LimitOffset: path.offset, LimitCount: path.count, LimitDemand: orderedScanDemand(path.offset, path.count),
		LimitAdjusted: scan.LimitAdjustedForRiskTrace(),
	}
	detail.MinFullRangeRows, detail.LookupLimitPushed = orderedScanMinFullRows(path)
	if full, ok := scan.AccessRangeCountForRisk(); ok && riskFiniteRows(&full) {
		detail.FullRangeRows = &full
	}
	if stats := scan.StatsInfo(); stats != nil && riskFiniteRows(&stats.RowCount) {
		reduced := stats.RowCount
		detail.ReducedScanRows = &reduced
	}
	stats := scan.StatsInfo()
	detail.statsUnusable = stats == nil || stats.StatsVersion == statistics.PseudoVersion ||
		(stats.HistColl != nil && stats.HistColl.Pseudo) ||
		(scan.usedStatsInfo != nil && scan.usedStatsInfo.Version == statistics.PseudoVersion)
	signal := &PlanRiskSignal{
		OrderedIndexLimitRisk: detail, Operator: scan.ExplainID().String(), Kind: RiskOrderedIndexLimitLike,
	}
	if !detail.statsUnusable && detail.LimitAdjusted && detail.FullRangeRows != nil && detail.ReducedScanRows != nil {
		full, reduced := *detail.FullRangeRows, *detail.ReducedScanRows
		detail.ThresholdMatched = reduced > 0 && full >= detail.MinFullRangeRows &&
			full/RiskOrderedScanMinReductionFactor >= reduced
	}
	signal.Risk, signal.Reason = riskSignalDecision(*signal)
	return signal
}
