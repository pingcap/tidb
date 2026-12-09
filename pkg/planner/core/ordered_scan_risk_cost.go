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

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/planner/cardinality"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/property"
	"github.com/pingcap/tidb/pkg/util/paging"
)

// OrderedIndexLimitPressureCost applies the Cost Model v2 delta for a full
// access range scan to the ordinary CBO cost. Both estimates use the same
// final physical tree. Neither estimate populates cost, paging or schema state.
func OrderedIndexLimitPressureCost(plan base.PhysicalPlan, cboCost float64) (float64, bool) {
	path := matchOrderedScanPath(plan)
	if path == nil || plan.SCtx().GetSessionVars().CostModelVersion != modelVer2 || !riskFiniteRows(&cboCost) {
		return 0, false
	}
	full, ok := path.index.AccessRangeCountForRisk()
	if !ok || !riskFiniteRows(&full) || path.index.StatsInfo() == nil {
		return 0, false
	}
	baseline, ok := path.subtreeCost(plan, full, false)
	if !ok {
		return 0, false
	}
	// Equal inputs use the same paging policy and all the original row counts.
	pressure, ok := path.subtreeCost(plan, full, full > path.index.StatsInfo().RowCount)
	cost := cboCost + (pressure - baseline)
	return cost, ok && riskFiniteRows(&cost)
}

type orderedScanCost struct {
	rows, cost float64
}

// The baseline follows getCardinality's zero estimate fallback. The pressure
// case can have zero output (for example, all handles skipped by OFFSET).
func orderedScanCostRows(p base.PhysicalPlan) (float64, bool) {
	if p.StatsInfo() == nil || !riskFiniteRows(&p.StatsInfo().RowCount) {
		return 0, false
	}
	return getCardinality(p, 0), true
}

func (path *orderedScanPath) subtreeCost(plan base.PhysicalPlan, full float64, pressure bool) (float64, bool) {
	reader, ok := path.readerCost(full, pressure)
	if !ok {
		return 0, false
	}
	result, ok := orderedScanStreamCost(plan, path.reader, reader, property.RootTaskType, pressure)
	return result.cost, ok && riskFiniteRows(&result.cost)
}

// orderedScanStreamCost costs a previously validated unary path. LIMIT has
// no local cost. Root LIMIT fixes the output above it to its CBO estimate.
func orderedScanStreamCost(p, leaf base.PhysicalPlan, input orderedScanCost, task property.TaskType, pressure bool) (orderedScanCost, bool) {
	if p == leaf {
		return input, true
	}
	child := p.Children()[0]
	result, ok := orderedScanStreamCost(child, leaf, input, task, pressure)
	out, valid := orderedScanCostRows(p)
	_, validIn := orderedScanCostRows(child)
	if !ok || !valid || !validIn {
		return orderedScanCost{}, false
	}
	cpu := getTaskCPUFactorVer2(p, task).Value
	switch x := p.(type) {
	case *PhysicalSelection:
		result.cost += result.rows * numFunctions(x.Conditions) * cpu
		if pressure {
			in := child.StatsInfo().RowCount
			out = 0
			if in > 0 {
				out = result.rows * min(1, p.StatsInfo().RowCount/in)
			}
		}
	case *PhysicalProjection:
		concurrency := max(1, p.SCtx().GetSessionVars().ProjectionConcurrency())
		result.cost += result.rows * numFunctions(x.Exprs) * cpu / float64(concurrency)
		if pressure {
			out = result.rows
		}
	case *PhysicalLimit:
		if pressure && task != property.RootTaskType {
			out = min(max(0, result.rows-float64(x.Offset)), float64(x.Count))
		}
	}
	result.rows = out
	return result, true
}

func (path *orderedScanPath) readerCost(full float64, pressure bool) (orderedScanCost, bool) {
	p := path.reader
	sv := p.SCtx().GetSessionVars()
	dist := float64(sv.DistSQLScanConcurrency())
	net := getTaskNetFactorVer2(p, property.RootTaskType).Value
	demand := float64(orderedScanDemand(path.offset, path.count))
	task := property.CopSingleReadTaskType
	if path.table != nil {
		task = property.CopMultiReadTaskType
	}

	var indexPlan base.PhysicalPlan
	switch reader := p.(type) {
	case *PhysicalIndexReader:
		indexPlan = reader.indexPlan
	case *PhysicalIndexLookUpReader:
		indexPlan = reader.indexPlan
	}
	indexRows, ok := orderedScanCostRows(path.index)
	readerRows, readerOK := orderedScanCostRows(p)
	if !ok || !readerOK || path.index.schema == nil || dist <= 0 {
		return orderedScanCost{}, false
	}
	if pressure {
		indexRows = full
	}
	indexWidth := getAvgRowSize(path.index.StatsInfo(), path.index.schema.Columns)
	indexScanFactor := getTaskScanFactorVer2(path.index, kv.TiKV, task).Value
	index, ok := orderedScanStreamCost(indexPlan, path.index, orderedScanCost{
		rows: indexRows,
		cost: indexRows * math.Log2(max(1, indexWidth)) * indexScanFactor * sv.IndexScanCostFactor,
	}, task, pressure)
	if !ok {
		return orderedScanCost{}, false
	}
	if reader, ok := p.(*PhysicalIndexReader); ok {
		if reader.schema == nil {
			return orderedScanCost{}, false
		}
		if pressure {
			if len(path.rootFilters) == 0 {
				index.rows = min(index.rows, demand)
			}
			readerRows = index.rows
		}
		width := getAvgRowSize(reader.StatsInfo(), reader.schema.Columns)
		cost := (index.cost + index.rows*width*net) / dist * sv.IndexReaderCostFactor
		return orderedScanCost{rows: readerRows, cost: cost}, true
	}

	reader := p.(*PhysicalIndexLookUpReader)
	lookupConcurrency, batchSize := float64(sv.IndexLookupConcurrency()), float64(sv.IndexLookupSize)
	indexSchema := orderedScanCopSchema(indexPlan)
	tableSchema := orderedScanCopSchema(reader.tablePlan)
	if indexSchema == nil || tableSchema == nil || path.index.tblColHists == nil || path.table.tblColHists == nil ||
		len(path.table.tblCols) == 0 || lookupConcurrency <= 0 || batchSize <= 0 {
		return orderedScanCost{}, false
	}

	tableRows, ok := orderedScanCostRows(path.table)
	if !ok {
		return orderedScanCost{}, false
	}
	if limit := reader.PushedLimit; limit != nil {
		if pressure {
			index.rows = min(index.rows, demand)
			tableRows = min(max(0, index.rows-float64(limit.Offset)), float64(limit.Count))
		} else {
			index.rows = min(index.rows, float64(limit.Count))
		}
	} else if pressure {
		tableRows = index.rows
	}
	tableWidth := getAvgRowSize(path.table.StatsInfo(), path.table.tblCols)
	tableScanFactor := getTaskScanFactorVer2(path.table, kv.TiKV, task).Value
	table, ok := orderedScanStreamCost(reader.tablePlan, path.table, orderedScanCost{
		rows: tableRows,
		cost: tableRows * math.Log2(max(1, tableWidth)) * tableScanFactor * sv.TableRowIDScanCostFactor,
	}, task, pressure)
	if !ok {
		return orderedScanCost{}, false
	}
	if limit := reader.PushedLimit; limit != nil {
		table.rows = min(table.rows, float64(limit.Count))
	} else if pressure && len(path.rootFilters) == 0 && len(path.tableFilters) > 0 {
		table.rows = min(table.rows, demand)
	}

	indexNetWidth := cardinality.GetAvgRowSize(p.SCtx(), path.index.tblColHists, indexSchema.Columns, true, false)
	tableNetWidth := cardinality.GetAvgRowSize(p.SCtx(), path.table.tblColHists, tableSchema.Columns, false, false)
	indexSide := (index.cost + index.rows*indexNetWidth*net) / dist
	tableSide := (table.cost + table.rows*tableNetWidth*net) / dist
	handles := index.rows
	if pressure {
		handles = tableRows
		if reader.PushedLimit == nil {
			readerRows = table.rows
		}
	}
	cpu := getTaskCPUFactorVer2(p, property.RootTaskType).Value
	request := getTaskRequestFactorVer2(p, property.RootTaskType).Value
	cost := indexSide + (tableSide+handles*cpu+handles/batchSize*32*request)/lookupConcurrency
	if !pressure && sv.EnablePaging && reader.expectedCnt > 0 && reader.expectedCnt <= paging.Threshold {
		cost *= 0.6
	}
	if reader.PushedLimit != nil && tableRows <= float64(reader.PushedLimit.Count) {
		cost *= sv.LimitCostFactor
	}
	return orderedScanCost{rows: readerRows, cost: cost * sv.IndexLookupCostFactor}, true
}

// A cop selection inherits its child's schema. Read it without calling
// Schema() on a schema producer, which may initialize a field on the plan.
func orderedScanCopSchema(p base.PhysicalPlan) *expression.Schema {
	for {
		switch x := p.(type) {
		case *PhysicalSelection:
			p = x.Children()[0]
		case *PhysicalLimit:
			return x.schema
		case *PhysicalProjection:
			return x.schema
		case *PhysicalIndexScan:
			return x.schema
		case *PhysicalTableScan:
			return x.schema
		default:
			return nil
		}
	}
}
