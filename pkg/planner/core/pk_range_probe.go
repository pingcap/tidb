// Copyright 2026 PingCAP, Inc.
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
	"slices"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/ranger"
)

// pkRangeProbeMinScanRows is the estimated number of rows a scan must read
// before it gets PK range probes without a pk_filter hint. Two index reads
// can't pay for themselves on a smaller scan.
const pkRangeProbeMinScanRows = 1000

// attachPKRangeProbes runs after physical optimization. For each table scan
// and index lookup in the chosen plan whose conditions fix the leading
// columns of another index with equality conditions, it attaches
// PKRangeProbes so the executor can bound the handles to read by the
// handles that index holds for those values. It doesn't change the plan, its
// cost, or its shape.
//
// The probes are one of the run-time adaptations of tidb_enable_adaptive_plan.
// A pk_filter hint enables them per table and lifts the scan size requirement.
func attachPKRangeProbes(sctx base.PlanContext, plan base.PhysicalPlan) {
	vars := sctx.GetSessionVars()
	if vars.InRestrictedSQL {
		return
	}
	// Writes and locking reads may read rows committed after the statement's
	// snapshot, which the probes can't see.
	sc := vars.StmtCtx
	if !sc.InSelectStmt || sc.InInsertStmt || sc.InUpdateStmt || sc.InDeleteStmt {
		return
	}
	// The probes read an index, which only TiKV stores.
	if _, ok := vars.GetIsolationReadEngines()[kv.TiKV]; !ok {
		return
	}
	attachPKRangeProbesWalk(sctx, plan)
}

func attachPKRangeProbesWalk(sctx base.PlanContext, p base.PhysicalPlan) {
	innerIdx := -1
	switch x := p.(type) {
	case *physicalop.PhysicalLock:
		// SELECT ... FOR UPDATE/SHARE.
		return
	case *physicalop.PhysicalUnionScan:
		// The reader's key ranges also bound the transaction's own writes.
		return
	case *physicalop.PhysicalTableReader:
		attachPKRangeProbesToTableReader(sctx, x)
		return
	case *physicalop.PhysicalIndexLookUpReader:
		attachPKRangeProbesToIndexLookUp(sctx, x)
		return
	case *physicalop.PhysicalIndexJoin:
		innerIdx = x.InnerChildIdx
	case *physicalop.PhysicalIndexHashJoin:
		innerIdx = x.InnerChildIdx
	case *physicalop.PhysicalIndexMergeJoin:
		innerIdx = x.InnerChildIdx
	}
	for i, child := range p.Children() {
		// The inner side of an index join reads ranges built from outer rows.
		if i == innerIdx {
			continue
		}
		attachPKRangeProbesWalk(sctx, child)
	}
}

// attachPKRangeProbesToTableReader handles the table scans of a TiKV reader
// and of a TiFlash reader. TiFlash has no secondary index, so the probes of a
// TiFlash scan read the index in TiKV, at the snapshot the scan reads.
func attachPKRangeProbesToTableReader(sctx base.PlanContext, reader *physicalop.PhysicalTableReader) {
	if reader.StoreType != kv.TiKV && reader.StoreType != kv.TiFlash {
		return
	}
	var walk func(p, parent base.PhysicalPlan)
	walk = func(p, parent base.PhysicalPlan) {
		if ts, ok := p.(*physicalop.PhysicalTableScan); ok {
			conds := make([]expression.Expression, 0, len(ts.AccessCondition)+len(ts.LateMaterializationFilterCondition))
			conds = append(conds, ts.AccessCondition...)
			conds = append(conds, ts.LateMaterializationFilterCondition...)
			if sel, ok := parent.(*physicalop.PhysicalSelection); ok {
				conds = append(conds, sel.Conditions...)
			}
			probes := buildPKRangeProbes(sctx, ts, conds, pkRangeProbeScanRows(ts))
			// Conditions the scan's own range already applies can't narrow it.
			ts.PKRangeProbes = slices.DeleteFunc(probes, func(p *physicalop.PKRangeProbe) bool {
				return !slices.ContainsFunc(p.EqConds, func(cond expression.Expression) bool {
					return !slices.Contains(ts.AccessCondition, cond)
				})
			})
			return
		}
		for _, child := range p.Children() {
			walk(child, p)
		}
	}
	walk(reader.GetTablePlan(), nil)
}

// attachPKRangeProbesToIndexLookUp handles an index lookup. The bounds don't
// narrow the index scan, whose entries are in another order, but each entry
// carries the handle, and an entry outside the bounds needs no table lookup.
func attachPKRangeProbesToIndexLookUp(sctx base.PlanContext, reader *physicalop.PhysicalIndexLookUpReader) {
	if len(reader.IndexPlans) == 0 || len(reader.TablePlans) == 0 {
		return
	}
	is, ok := reader.IndexPlans[0].(*physicalop.PhysicalIndexScan)
	if !ok || is.Index == nil || is.Index.Global {
		return
	}
	ts, ok := reader.TablePlans[0].(*physicalop.PhysicalTableScan)
	if !ok {
		return
	}
	conds := slices.Clone(is.AccessCondition)
	for _, p := range reader.IndexPlans[1:] {
		if sel, ok := p.(*physicalop.PhysicalSelection); ok {
			conds = append(conds, sel.Conditions...)
		}
	}
	for _, p := range reader.TablePlans[1:] {
		if sel, ok := p.(*physicalop.PhysicalSelection); ok {
			conds = append(conds, sel.Conditions...)
		}
	}
	scanRows := is.StatsInfo().RowCount
	if ts.TblColHists != nil && reader.PushedLimit == nil {
		// A LIMIT above lowers the estimate of the index scan, which can still
		// read its whole range before it finds enough matching rows.
		scanRows = max(scanRows, float64(ts.TblColHists.RealtimeCount)*is.StatsInfo().RowCount/max(ts.StatsInfo().RowCount, 1))
	}
	probes := buildPKRangeProbes(sctx, ts, conds, scanRows)
	// A probe on the index the lookup walks tells nothing its range doesn't.
	probes = slices.DeleteFunc(probes, func(p *physicalop.PKRangeProbe) bool { return p.Index.ID == is.Index.ID })
	reader.PKRangeProbes = probes
}

// buildPKRangeProbes returns the probes for the scan ts of a table, given
// the conditions every row the reader returns satisfies.
func buildPKRangeProbes(sctx base.PlanContext, ts *physicalop.PhysicalTableScan, conds []expression.Expression,
	scanRows float64) []*physicalop.PKRangeProbe {
	vars := sctx.GetSessionVars()
	// The variable isn't recorded as relevant to the plan: the probes don't change it.
	if !ts.PKFilterHinted && !vars.EnableAdaptivePlan {
		return nil
	}
	tbl := ts.Table
	if len(conds) == 0 || tbl.GetPartitionInfo() != nil || tbl.TempTableType != model.TempTableNone ||
		tbl.TableCacheStatusType != model.TableCacheStatusDisable {
		return nil
	}
	if !ts.PKFilterHinted && scanRows < pkRangeProbeMinScanRows {
		return nil
	}

	var probes []*physicalop.PKRangeProbe
	for _, idx := range tbl.Indices {
		if !pkRangeProbeIndexUsable(tbl, idx) || !pkRangeProbeIndexHinted(ts, idx) {
			continue
		}
		if probe := buildPKRangeProbe(tbl, idx, conds); probe != nil {
			probes = append(probes, probe)
		}
	}
	return probes
}

// pkRangeProbeScanRows estimates how many rows the scan reads. A LIMIT may
// have lowered the scan's own estimate, but a full range scan can still read
// the whole table before it finds enough matching rows.
func pkRangeProbeScanRows(ts *physicalop.PhysicalTableScan) float64 {
	unsignedIntHandle := false
	if ts.Table.PKIsHandle {
		if pkCol := ts.Table.GetPkColInfo(); pkCol != nil {
			unsignedIntHandle = mysql.HasUnsignedFlag(pkCol.GetFlag())
		}
	}
	if ts.TblColHists != nil && ranger.HasFullRange(ts.Ranges, unsignedIntHandle) {
		return float64(ts.TblColHists.RealtimeCount)
	}
	return ts.StatsInfo().RowCount
}

// pkRangeProbeIndexUsable reports whether idx holds one entry per row, keyed
// by the column values followed by, or mapping to, the row's handle.
func pkRangeProbeIndexUsable(tbl *model.TableInfo, idx *model.IndexInfo) bool {
	if idx.State != model.StatePublic || idx.MVIndex || idx.Global || idx.IsColumnarIndex() {
		return false
	}
	// A clustered primary key is the table itself.
	return !idx.Primary || !tbl.HasClusteredIndex()
}

func pkRangeProbeIndexHinted(ts *physicalop.PhysicalTableScan, idx *model.IndexInfo) bool {
	if len(ts.PKFilterHintIndexes) == 0 {
		return true
	}
	for _, name := range ts.PKFilterHintIndexes {
		if name.L == idx.Name.L {
			return true
		}
	}
	return false
}

// buildPKRangeProbe returns a probe for idx when conds hold a
// `column = constant` condition for its leading columns, and the entries
// under one value of those columns are ordered by handle. They are when the
// conditions fix every column of idx. They also are when the columns left
// free are primary key columns in primary key order, and the primary key
// columns ahead of them are among the fixed ones: within the entries, the
// free columns then order the handles as the primary key does. For example,
// with the primary key (tenant, sheet, row, col), the entries of an index on
// (tenant, sheet, col, val, row) under one (tenant, sheet, col, val) are
// ordered by row, and so are their handles.
func buildPKRangeProbe(tbl *model.TableInfo, idx *model.IndexInfo, conds []expression.Expression) *physicalop.PKRangeProbe {
	probe := &physicalop.PKRangeProbe{
		Index:      idx,
		EqConds:    make([]expression.Expression, 0, len(idx.Columns)),
		IdxCols:    make([]*expression.Column, 0, len(idx.Columns)),
		IdxColLens: make([]int, 0, len(idx.Columns)),
	}
	// fixed maps the offset of a fixed column to whether the index holds its
	// full value.
	fixed := make(map[int]bool, len(idx.Columns))
	for _, idxCol := range idx.Columns {
		if idxCol.Offset < 0 || idxCol.Offset >= len(tbl.Columns) {
			return nil
		}
		cond, col := findColumnEqConstant(conds, tbl.Columns[idxCol.Offset].ID)
		if cond == nil {
			break
		}
		probe.EqConds = append(probe.EqConds, cond)
		probe.IdxCols = append(probe.IdxCols, col)
		probe.IdxColLens = append(probe.IdxColLens, idxCol.Length)
		fixed[idxCol.Offset] = idxCol.Length == types.UnspecifiedLength
	}
	free := idx.Columns[len(probe.EqConds):]
	if len(probe.EqConds) == 0 {
		return nil
	}
	if len(free) == 0 {
		return probe
	}

	var pkOffsets []int
	switch {
	case tbl.PKIsHandle:
		if pkCol := tbl.GetPkColInfo(); pkCol != nil {
			pkOffsets = []int{pkCol.Offset}
		}
	case tbl.IsCommonHandle:
		pk := tables.FindPrimaryIndex(tbl)
		if pk == nil {
			return nil
		}
		for _, pkCol := range pk.Columns {
			if pkCol.Length != types.UnspecifiedLength {
				// The handle holds a prefix of the column.
				pkOffsets = append(pkOffsets, -1)
				continue
			}
			pkOffsets = append(pkOffsets, pkCol.Offset)
		}
	}
	for _, pkOffset := range pkOffsets {
		if len(free) == 0 {
			break
		}
		switch {
		case pkOffset >= 0 && fixed[pkOffset]:
		case pkOffset >= 0 && free[0].Offset == pkOffset && free[0].Length == types.UnspecifiedLength:
			free = free[1:]
		default:
			return nil
		}
	}
	if len(free) > 0 {
		return nil
	}
	return probe
}

// findColumnEqConstant finds a `column = constant` condition on the column
// with ID colID. The executor evaluates the constant again when it probes, so
// a constant with mutable effects such as rand() doesn't qualify.
func findColumnEqConstant(conds []expression.Expression, colID int64) (expression.Expression, *expression.Column) {
	for _, cond := range conds {
		sf, ok := cond.(*expression.ScalarFunction)
		if !ok || sf.FuncName.L != ast.EQ || expression.IsMutableEffectsExpr(cond) {
			continue
		}
		args := sf.GetArgs()
		for i := range 2 {
			col, isCol := args[i].(*expression.Column)
			_, isConst := args[1-i].(*expression.Constant)
			if isCol && isConst && col.ID == colID {
				return cond, col
			}
		}
	}
	return nil, nil
}
