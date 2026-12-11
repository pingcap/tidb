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

package copr

import (
	"slices"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tipb/go-tipb"
)

type tikvPushDownClient struct {
	kv.Client
}

func (tikvPushDownClient) IsRequestTypeSupported(reqType, subType int64) bool {
	return kv.RequestTypeSupportedChecker{}.IsRequestTypeSupported(reqType, subType)
}

// initProjectionPlan pushes beneficial virtual-column expressions (per
// expression.ProjectionBenefitsFromPushedDown) into a TiKV Projection when doing
// so prunes at least one unneeded base column from the transferred chunk.
func (c *CopContextBase) initProjectionPlan(idxCols []*model.IndexColumn) {
	pushedExprs, virtualToPushed := c.collectPushdownExprs()
	if len(pushedExprs) == 0 {
		return
	}
	keepScanCol := c.markKeptScanCols(idxCols, virtualToPushed)
	if !slices.Contains(keepScanCol, false) {
		return
	}

	b := newProjectionBuilder(c, len(pushedExprs))
	for scanOff := range c.ScanColumnInfos {
		if keepScanCol[scanOff] {
			b.addPassThrough(scanOff)
		}
	}
	pushedBase := len(b.colInfos)
	for _, expr := range pushedExprs {
		b.addComputed(expr)
	}
	pbExprs, err := expression.ProjectionExpressionsToPBList(b.evalCtx, b.projExprs, tikvPushDownClient{})
	if err != nil {
		return
	}
	b.rewriteVirtualCols(pushedExprs, virtualToPushed, pushedBase)
	b.applyTo(c, pbExprs)
}

func (c *CopContextBase) collectPushdownExprs() ([]expression.Expression, map[int]int) {
	evalCtx := c.ExprCtx.GetEvalCtx()
	pc := expression.NewPushDownContext(evalCtx, tikvPushDownClient{}, false, nil, nil, vardef.DefGroupConcatMaxLen)

	var pushedExprs []expression.Expression
	virtualToPushed := make(map[int]int)
	for _, scanOff := range c.VirtualColumnsOutputOffsets {
		sub := extractBeneficialPushdownExpr(pc, c.ScanColumnInfos, c.scanExpColInfos[scanOff].VirtualExpr)
		if sub == nil {
			continue
		}
		idx := slices.IndexFunc(pushedExprs, func(existing expression.Expression) bool {
			return existing.Equal(evalCtx, sub)
		})
		if idx < 0 {
			idx = len(pushedExprs)
			pushedExprs = append(pushedExprs, sub)
		}
		virtualToPushed[scanOff] = idx
	}
	if len(pushedExprs) < 2 {
		return pushedExprs, virtualToPushed
	}
	local := overlappingExtracts(pushedExprs)
	if len(local) == 0 {
		return pushedExprs, virtualToPushed
	}
	kept := pushedExprs[:0]
	newOffsets := make([]int, len(pushedExprs))
	for i, expr := range pushedExprs {
		if !local[i] {
			newOffsets[i] = len(kept)
			kept = append(kept, expr)
		}
	}
	for scanOff, i := range virtualToPushed {
		if local[i] {
			delete(virtualToPushed, scanOff)
		} else {
			virtualToPushed[scanOff] = newOffsets[i]
		}
	}
	return kept, virtualToPushed
}

// If two outputs can transfer the same subtree, keep all extractions from that
// source local: the scan will already return the source for local evaluation.
func overlappingExtracts(exprs []expression.Expression) map[int]bool {
	type extraction struct {
		offset int
		member string
		known  bool
	}
	bySource := make(map[int][]extraction)
	for i, expr := range exprs {
		sf := expr.(*expression.ScalarFunction)
		for sf.FuncName.L == ast.JSONUnquote || sf.FuncName.L == ast.Cast {
			var ok bool
			sf, ok = sf.GetArgs()[0].(*expression.ScalarFunction)
			if !ok {
				break
			}
		}
		if sf == nil || sf.FuncName.L != ast.JSONExtract {
			continue
		}
		doc := sf.GetArgs()[0]
		out := extraction{offset: i}
		if _, direct := doc.(*expression.Column); direct {
			// Eligibility already requires a single constant, valid path.
			path, _ := types.ParseJSONPathExpr(sf.GetArgs()[1].(*expression.Constant).Value.GetString())
			out.member, out.known = path.FirstMember()
		}
		for _, col := range expression.ExtractColumns(doc) {
			bySource[col.Index] = append(bySource[col.Index], out)
		}
	}
	local := make(map[int]bool)
	for _, group := range bySource {
		if len(group) < 2 {
			continue
		}
		members := make(map[string]bool, len(group))
		for _, out := range group {
			if !out.known || members[out.member] {
				for _, other := range group {
					local[other.offset] = true
				}
				break
			}
			members[out.member] = true
		}
	}
	return local
}

func (c *CopContextBase) markKeptScanCols(idxCols []*model.IndexColumn, virtualToPushed map[int]int) []bool {
	keep := make([]bool, len(c.ScanColumnInfos))
	for _, scanOff := range c.HandleOutputOffsets {
		keep[scanOff] = true
	}
	for _, scanOff := range c.VirtualColumnsOutputOffsets {
		keep[scanOff] = true
		if _, pushed := virtualToPushed[scanOff]; !pushed {
			for _, col := range expression.ExtractColumns(c.scanExpColInfos[scanOff].VirtualExpr) {
				keep[col.Index] = true
			}
		}
	}
	for _, idxCol := range idxCols {
		col := c.TableInfo.Columns[idxCol.Offset]
		if col.IsVirtualGenerated() {
			continue
		}
		if i := slices.IndexFunc(c.ScanColumnInfos, func(info *model.ColumnInfo) bool {
			return info.ID == col.ID
		}); i >= 0 {
			keep[i] = true
		}
	}
	return keep
}

type projectionBuilder struct {
	base      *CopContextBase
	evalCtx   expression.EvalContext
	scanToOut []int
	projExprs []expression.Expression
	colInfos  []*model.ColumnInfo
	fieldTps  []*types.FieldType
	expCols   []*expression.Column
}

func newProjectionBuilder(base *CopContextBase, pushedCount int) *projectionBuilder {
	outCap := len(base.ScanColumnInfos) + pushedCount
	scanToOut := make([]int, len(base.ScanColumnInfos))
	for i := range scanToOut {
		scanToOut[i] = -1
	}
	return &projectionBuilder{
		base:      base,
		evalCtx:   base.ExprCtx.GetEvalCtx(),
		scanToOut: scanToOut,
		projExprs: make([]expression.Expression, 0, outCap),
		colInfos:  make([]*model.ColumnInfo, 0, outCap),
		fieldTps:  make([]*types.FieldType, 0, outCap),
		expCols:   make([]*expression.Column, 0, outCap),
	}
}

func (b *projectionBuilder) addPassThrough(scanOff int) {
	b.scanToOut[scanOff] = len(b.colInfos)
	col := b.base.scanExpColInfos[scanOff]
	projCol := col.Clone().(*expression.Column)
	projCol.Index = scanOff
	b.projExprs = append(b.projExprs, projCol)
	b.colInfos = append(b.colInfos, b.base.ScanColumnInfos[scanOff])
	b.fieldTps = append(b.fieldTps, &b.base.ScanColumnInfos[scanOff].FieldType)
	b.expCols = append(b.expCols, col)
}

func (b *projectionBuilder) addComputed(expr expression.Expression) {
	outOff := len(b.colInfos)
	ft := expr.GetType(b.evalCtx).Clone()
	b.projExprs = append(b.projExprs, expr.Clone())
	b.colInfos = append(b.colInfos, nil)
	b.fieldTps = append(b.fieldTps, ft)
	b.expCols = append(b.expCols, &expression.Column{Index: outOff, RetType: ft})
}

func (b *projectionBuilder) rewriteVirtualCols(
	pushedExprs []expression.Expression,
	virtualToPushed map[int]int,
	pushedBase int,
) {
	for _, scanOff := range b.base.VirtualColumnsOutputOffsets {
		vCol := b.base.scanExpColInfos[scanOff].Clone().(*expression.Column)
		if pushedIdx, ok := virtualToPushed[scanOff]; ok {
			outOff := pushedBase + pushedIdx
			vCol.VirtualExpr = replaceThroughCast(vCol.VirtualExpr, pushedExprs[pushedIdx], b.evalCtx, &expression.Column{
				Index:   outOff,
				RetType: b.fieldTps[outOff].Clone(),
			})
		} else {
			vCol.VirtualExpr = remapColumnOffsets(vCol.VirtualExpr, b.scanToOut)
		}
		b.expCols[b.scanToOut[scanOff]] = vCol
	}
}

func (b *projectionBuilder) applyTo(c *CopContextBase, pbExprs []*tipb.Expr) {
	c.ProjectionPBExprs = pbExprs
	c.ColumnInfos = b.colInfos
	c.FieldTypes = b.fieldTps
	c.ExprColumnInfos = b.expCols
	for i, scanOff := range c.HandleOutputOffsets {
		c.HandleOutputOffsets[i] = b.scanToOut[scanOff]
	}
	for i, scanOff := range c.VirtualColumnsOutputOffsets {
		c.VirtualColumnsOutputOffsets[i] = b.scanToOut[scanOff]
	}
}

// extractBeneficialPushdownExpr peels only unconditional CAST wrappers to find
// the outermost sub-expression that benefits from TiKV Projection pushdown and
// references only non-virtual scanned columns.
func extractBeneficialPushdownExpr(pc expression.PushDownContext, scanColInfos []*model.ColumnInfo, expr expression.Expression) expression.Expression {
	for cur := expr; cur != nil; {
		sf, ok := cur.(*expression.ScalarFunction)
		if !ok {
			return nil
		}
		if expression.ProjectionBenefitsFromPushedDown([]expression.Expression{sf}, len(scanColInfos)) && !mayReturnOverlappingJSON(sf) {
			if containsConditionalBranch(sf) {
				return nil
			}
			if slices.ContainsFunc(expression.ExtractColumns(sf), func(col *expression.Column) bool {
				return scanColInfos[col.Index].IsVirtualGenerated()
			}) {
				return nil
			}
			if expression.CanExprsPushDown(pc, []expression.Expression{sf}, kv.TiKV) {
				return sf
			}
			return nil
		}
		if sf.FuncName.L == ast.Cast {
			cur = sf.GetArgs()[0]
			continue
		}
		return nil
	}
	return nil
}

// Keep these functions on TiDB until TiKV skips evaluation of unused arguments.
func containsConditionalBranch(expr expression.Expression) bool {
	sf, ok := expr.(*expression.ScalarFunction)
	if !ok {
		return false
	}
	switch sf.FuncName.L {
	case ast.If, ast.Case, ast.Ifnull, ast.Coalesce:
		return true
	}
	return slices.ContainsFunc(sf.GetArgs(), containsConditionalBranch)
}

// Multiple paths or recursive descent can return both a document and one of its descendants,
// duplicating the descendant in the transferred value even after a cast or unquote.
func mayReturnOverlappingJSON(expr expression.Expression) bool {
	sf, ok := expr.(*expression.ScalarFunction)
	if !ok {
		return false
	}
	switch sf.FuncName.L {
	case ast.Cast, ast.JSONUnquote:
		return mayReturnOverlappingJSON(sf.GetArgs()[0])
	case ast.JSONExtract:
		args := sf.GetArgs()
		if len(args) > 2 || mayReturnOverlappingJSON(args[0]) {
			return true
		}
		path, ok := args[1].(*expression.Constant)
		if !ok {
			return true
		}
		parsed, err := types.ParseJSONPathExpr(path.Value.GetString())
		return err != nil || parsed.ContainsRecursiveDescent()
	}
	return false
}

func replaceThroughCast(expr, target expression.Expression, evalCtx expression.EvalContext, replacement *expression.Column) expression.Expression {
	if expr.Equal(evalCtx, target) {
		return replacement
	}
	sf := expr.(*expression.ScalarFunction).Clone().(*expression.ScalarFunction)
	sf.GetArgs()[0] = replaceThroughCast(sf.GetArgs()[0], target, evalCtx, replacement)
	return sf
}

func remapColumnOffsets(expr expression.Expression, scanToOut []int) expression.Expression {
	switch x := expr.(type) {
	case *expression.Column:
		cloned := x.Clone().(*expression.Column)
		cloned.Index = scanToOut[x.Index]
		return cloned
	case *expression.ScalarFunction:
		cloned := x.Clone().(*expression.ScalarFunction)
		args := cloned.GetArgs()
		for i, arg := range args {
			args[i] = remapColumnOffsets(arg, scanToOut)
		}
		return cloned
	default:
		return expr
	}
}
