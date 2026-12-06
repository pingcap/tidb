// Copyright 2023 PingCAP, Inc.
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

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/expression/exprctx"
	// make sure mock.MockInfoschema is initialized to make sure the test pass
	_ "github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/collate"
)

// CopContext contains the information that is needed when building a coprocessor request.
// It is unchanged after initialization.
type CopContext interface {
	GetBase() *CopContextBase
	IndexColumnOutputOffsets(idxID int64) []int
	IndexInfo(idxID int64) *model.IndexInfo
	// GetCondition returns the condition of the index as an expression.
	// If it's `nil`, it means we'll need to scan all the data to build the index.
	// The condition represents the condition to push down in cop request, so it can be
	// a single expression or a DNF expression.
	GetCondition() (expression.Expression, error)
}

// CopContextBase contains common fields for CopContextSingleIndex and CopContextMultiIndex.
type CopContextBase struct {
	TableInfo      *model.TableInfo
	PrimaryKeyInfo *model.IndexInfo
	ExprCtx        exprctx.BuildContext
	PushDownFlags  uint64
	RequestSource  string

	// ScanColumnInfos are the columns read by TiKV TableScan (and visible to
	// pushed-down Selection). Equal to ColumnInfos when ProjectionExprs is nil.
	ScanColumnInfos []*model.ColumnInfo
	scanExpColInfos []*expression.Column
	// ProjectionExprs are optional TiKV Projection expressions evaluated over
	// ScanColumnInfos. When non-nil, ColumnInfos, FieldTypes, ExprColumnInfos,
	// and all output offsets describe the Projection output schema.
	ProjectionExprs []expression.Expression

	ColumnInfos []*model.ColumnInfo
	FieldTypes  []*types.FieldType

	ExprColumnInfos             []*expression.Column
	HandleOutputOffsets         []int
	VirtualColumnsOutputOffsets []int
	VirtualColumnsFieldTypes    []*types.FieldType
}

// CopContextSingleIndex is the coprocessor context for single index.
type CopContextSingleIndex struct {
	*CopContextBase

	idxInfo             *model.IndexInfo
	idxColOutputOffsets []int
}

// CopContextMultiIndex is the coprocessor context for multiple indexes.
type CopContextMultiIndex struct {
	*CopContextBase

	allIndexInfos       []*model.IndexInfo
	idxColOutputOffsets [][]int
}

// NewCopContextBase creates a CopContextBase.
// `idxCols` contains all the index columns and also the columns referenced by the index condition.
// The new-collation mode is carried by `exprCtx`.
func NewCopContextBase(
	exprCtx exprctx.BuildContext,
	pushDownFlags uint64,
	tblInfo *model.TableInfo,
	idxCols []*model.IndexColumn,
	requestSource string,
) (*CopContextBase, error) {
	var err error
	usedColumnIDs := make(map[int64]struct{}, len(idxCols))
	usedColumnIDs, err = fillUsedColumns(usedColumnIDs, idxCols, tblInfo)
	var handleIDs []int64
	if err != nil {
		return nil, err
	}
	var primaryIdx *model.IndexInfo
	if tblInfo.PKIsHandle {
		pkCol := tblInfo.GetPkColInfo()
		usedColumnIDs[pkCol.ID] = struct{}{}
		handleIDs = []int64{pkCol.ID}
	} else if tblInfo.IsCommonHandle {
		primaryIdx = tables.FindPrimaryIndex(tblInfo)
		handleIDs = make([]int64, 0, len(primaryIdx.Columns))
		for _, pkCol := range primaryIdx.Columns {
			col := tblInfo.Columns[pkCol.Offset]
			handleIDs = append(handleIDs, col.ID)
		}
		usedColumnIDs, err = fillUsedColumns(usedColumnIDs, primaryIdx.Columns, tblInfo)
		if err != nil {
			return nil, err
		}
	}

	// Only collect the columns that are used by the index.
	colInfos := make([]*model.ColumnInfo, 0, len(idxCols))
	fieldTps := make([]*types.FieldType, 0, len(idxCols))
	for i := range tblInfo.Columns {
		col := tblInfo.Columns[i]
		if _, found := usedColumnIDs[col.ID]; found {
			colInfos = append(colInfos, col)
			fieldTps = append(fieldTps, &col.FieldType)
		}
	}

	// Append the extra handle column when _tidb_rowid is used.
	if !tblInfo.HasClusteredIndex() {
		extra := model.NewExtraHandleColInfo()
		colInfos = append(colInfos, extra)
		fieldTps = append(fieldTps, &extra.FieldType)
		handleIDs = []int64{extra.ID}
	}

	expColInfos, _, err := expression.ColumnInfos2ColumnsAndNames(
		exprCtx,
		ast.CIStr{}, // unused
		tblInfo.Name,
		colInfos,
		tblInfo,
	)
	if err != nil {
		return nil, err
	}
	hdColOffsets := resolveIndicesForHandle(expColInfos, handleIDs)
	vColOffsets, vColFts := collectVirtualColumnOffsetsAndTypes(exprCtx.GetEvalCtx(), expColInfos)

	base := &CopContextBase{
		TableInfo:                   tblInfo,
		PrimaryKeyInfo:              primaryIdx,
		ExprCtx:                     exprCtx,
		PushDownFlags:               pushDownFlags,
		RequestSource:               requestSource,
		ScanColumnInfos:             colInfos,
		scanExpColInfos:             expColInfos,
		ColumnInfos:                 colInfos,
		FieldTypes:                  fieldTps,
		ExprColumnInfos:             expColInfos,
		HandleOutputOffsets:         hdColOffsets,
		VirtualColumnsOutputOffsets: vColOffsets,
		VirtualColumnsFieldTypes:    vColFts,
	}
	if len(base.VirtualColumnsOutputOffsets) > 0 && exprCtx.NewCollationEnabled() == collate.NewCollationEnabled() {
		base.initProjectionPlan(idxCols)
	}
	return base, nil
}

// NewCopContext creates a CopContext. The new-collation mode is carried by `exprCtx`.
func NewCopContext(
	exprCtx exprctx.BuildContext,
	pushDownFlags uint64,
	tblInfo *model.TableInfo,
	allIdxInfo []*model.IndexInfo,
	requestSource string,
) (CopContext, error) {
	if len(allIdxInfo) == 1 {
		return NewCopContextSingleIndex(
			exprCtx,
			pushDownFlags,
			tblInfo,
			allIdxInfo[0],
			requestSource,
		)
	}
	return NewCopContextMultiIndex(exprCtx, pushDownFlags, tblInfo, allIdxInfo, requestSource)
}

// NewCopContextSingleIndex creates a CopContextSingleIndex.
func NewCopContextSingleIndex(
	exprCtx exprctx.BuildContext,
	pushDownFlags uint64,
	tblInfo *model.TableInfo,
	idxInfo *model.IndexInfo,
	requestSource string,
) (*CopContextSingleIndex, error) {
	cols := idxInfo.Columns
	neededCols, err := tables.ExtractColumnsFromCondition(exprCtx, idxInfo, tblInfo, false)
	if err != nil {
		return nil, err
	}
	cols = append(cols, neededCols...)
	cols = tables.DedupIndexColumns(cols)

	base, err := NewCopContextBase(exprCtx, pushDownFlags, tblInfo, cols, requestSource)
	if err != nil {
		return nil, err
	}
	idxOffsets := resolveIndicesForIndex(base.ExprColumnInfos, idxInfo, tblInfo)
	return &CopContextSingleIndex{
		CopContextBase:      base,
		idxInfo:             idxInfo,
		idxColOutputOffsets: idxOffsets,
	}, nil
}

// GetBase implements the CopContext interface.
func (c *CopContextSingleIndex) GetBase() *CopContextBase {
	return c.CopContextBase
}

// IndexColumnOutputOffsets implements the CopContext interface.
func (c *CopContextSingleIndex) IndexColumnOutputOffsets(_ int64) []int {
	return c.idxColOutputOffsets
}

// IndexInfo implements the CopContext interface.
func (c *CopContextSingleIndex) IndexInfo(_ int64) *model.IndexInfo {
	return c.idxInfo
}

// GetCondition implements the CopContext interface.
func (c *CopContextSingleIndex) GetCondition() (expression.Expression, error) {
	if !c.idxInfo.HasCondition() {
		return nil, nil
	}

	schema, names := c.GetBase().scanSchemaAndNames()

	expr, err := expression.ParseSimpleExpr(c.GetBase().ExprCtx,
		c.idxInfo.ConditionExprString,
		expression.WithInputSchemaAndNames(schema, names, c.GetBase().TableInfo))
	if err != nil {
		return nil, err
	}
	for _, col := range expression.ExtractColumns(expr) {
		if col.VirtualExpr != nil {
			// Virtual generated columns cannot be pushed down.
			return nil, nil
		}
	}
	return expr, nil
}

// NewCopContextMultiIndex creates a CopContextMultiIndex.
func NewCopContextMultiIndex(
	exprCtx exprctx.BuildContext,
	pushDownFlags uint64,
	tblInfo *model.TableInfo,
	allIdxInfo []*model.IndexInfo,
	requestSource string,
) (*CopContextMultiIndex, error) {
	approxColLen := 0
	for _, idxInfo := range allIdxInfo {
		approxColLen += len(idxInfo.Columns)
	}
	allIdxCols := make([]*model.IndexColumn, 0, approxColLen)
	for _, idxInfo := range allIdxInfo {
		allIdxCols = append(allIdxCols, idxInfo.Columns...)

		neededCols, err := tables.ExtractColumnsFromCondition(exprCtx, idxInfo, tblInfo, false)
		if err != nil {
			return nil, err
		}
		allIdxCols = append(allIdxCols, neededCols...)
	}
	allIdxCols = tables.DedupIndexColumns(allIdxCols)

	base, err := NewCopContextBase(exprCtx, pushDownFlags, tblInfo, allIdxCols, requestSource)
	if err != nil {
		return nil, err
	}

	idxOffsets := make([][]int, 0, len(allIdxInfo))
	for _, idxInfo := range allIdxInfo {
		idxOffsets = append(idxOffsets, resolveIndicesForIndex(base.ExprColumnInfos, idxInfo, tblInfo))
	}
	return &CopContextMultiIndex{
		CopContextBase:      base,
		allIndexInfos:       allIdxInfo,
		idxColOutputOffsets: idxOffsets,
	}, nil
}

// GetBase implements the CopContext interface.
func (c *CopContextMultiIndex) GetBase() *CopContextBase {
	return c.CopContextBase
}

// IndexColumnOutputOffsets implements the CopContext interface.
func (c *CopContextMultiIndex) IndexColumnOutputOffsets(indexID int64) []int {
	for i, idxInfo := range c.allIndexInfos {
		if idxInfo.ID == indexID {
			return c.idxColOutputOffsets[i]
		}
	}
	return nil
}

// IndexInfo implements the CopContext interface.
func (c *CopContextMultiIndex) IndexInfo(indexID int64) *model.IndexInfo {
	for _, idxInfo := range c.allIndexInfos {
		if idxInfo.ID == indexID {
			return idxInfo
		}
	}
	return nil
}

// GetCondition implements the CopContext interface.
func (c *CopContextMultiIndex) GetCondition() (expression.Expression, error) {
	exprs := make([]expression.Expression, 0, len(c.allIndexInfos))
	for _, idxInfo := range c.allIndexInfos {
		if !idxInfo.HasCondition() {
			return nil, nil
		}

		schema, names := c.GetBase().scanSchemaAndNames()
		expr, err := expression.ParseSimpleExpr(c.GetBase().ExprCtx,
			idxInfo.ConditionExprString,
			expression.WithInputSchemaAndNames(schema, names, c.GetBase().TableInfo))
		if err != nil {
			return nil, err
		}
		for _, col := range expression.ExtractColumns(expr) {
			if col.VirtualExpr != nil {
				// Virtual generated columns cannot be pushed down.
				return nil, nil
			}
		}
		exprs = append(exprs, expr)
	}

	// Use `OR` to combine all the conditions.
	if len(exprs) > 0 {
		return expression.ComposeDNFCondition(c.GetBase().ExprCtx, exprs...), nil
	}
	return nil, nil
}

func fillUsedColumns(
	usedCols map[int64]struct{},
	idxCols []*model.IndexColumn,
	tblInfo *model.TableInfo,
) (map[int64]struct{}, error) {
	colsToChecks := make([]*model.ColumnInfo, 0, len(idxCols))
	for _, idxCol := range idxCols {
		colsToChecks = append(colsToChecks, tblInfo.Columns[idxCol.Offset])
	}
	for len(colsToChecks) > 0 {
		next := colsToChecks[0]
		colsToChecks = colsToChecks[1:]
		usedCols[next.ID] = struct{}{}
		for depColName := range next.Dependences {
			// Expand the virtual generated columns.
			depCol := model.FindColumnInfo(tblInfo.Columns, depColName)
			if depCol == nil {
				return nil, errors.Trace(errors.Errorf("dependent column %s not found", depColName))
			}
			if _, ok := usedCols[depCol.ID]; !ok {
				colsToChecks = append(colsToChecks, depCol)
			}
		}
	}
	return usedCols, nil
}

func resolveIndicesForIndex(
	outputCols []*expression.Column,
	idxInfo *model.IndexInfo,
	tblInfo *model.TableInfo,
) []int {
	offsets := make([]int, 0, len(idxInfo.Columns))
	for _, idxCol := range idxInfo.Columns {
		hid := tblInfo.Columns[idxCol.Offset].ID
		for j, col := range outputCols {
			if col.ID == hid {
				offsets = append(offsets, j)
				break
			}
		}
	}
	return offsets
}

func resolveIndicesForHandle(cols []*expression.Column, handleIDs []int64) []int {
	offsets := make([]int, 0, len(handleIDs))
	for _, hid := range handleIDs {
		for j, col := range cols {
			if col.ID == hid {
				offsets = append(offsets, j)
				break
			}
		}
	}
	return offsets
}

func collectVirtualColumnOffsetsAndTypes(ctx expression.EvalContext, cols []*expression.Column) ([]int, []*types.FieldType) {
	var offsets []int
	var fts []*types.FieldType
	for i, col := range cols {
		if col.VirtualExpr != nil {
			offsets = append(offsets, i)
			fts = append(fts, col.GetType(ctx))
		}
	}
	return offsets, fts
}

// GetSchemaAndNames returns the schema and nameslice returned from the internal cop request.
func (c *CopContextBase) GetSchemaAndNames() (*expression.Schema, types.NameSlice) {
	return buildSchemaAndNames(c.TableInfo, c.ExprColumnInfos)
}

func (c *CopContextBase) scanSchemaAndNames() (*expression.Schema, types.NameSlice) {
	return buildSchemaAndNames(c.TableInfo, c.scanExpColInfos)
}

func buildSchemaAndNames(tblInfo *model.TableInfo, cols []*expression.Column) (*expression.Schema, types.NameSlice) {
	exprColumns := make([]*expression.Column, 0, len(cols))
	names := make(types.NameSlice, 0, len(cols))
	for i, col := range cols {
		newCol := col.Clone().(*expression.Column)
		newCol.Index = i
		exprColumns = append(exprColumns, newCol)

		// Specially handle the extra handle column and synthetic projection columns.
		var colName ast.CIStr
		switch col.ID {
		case model.ExtraHandleID:
			colName = model.ExtraHandleName
		case 0:
			// Synthetic projected sub-expression; not addressable by table column name.
		default:
			colName = tblInfo.Columns[col.Index].Name
		}

		names = append(names, &types.FieldName{
			TblName: tblInfo.Name,
			ColName: colName,
		})
	}
	return expression.NewSchema(exprColumns...), names
}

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

	evalCtx := c.ExprCtx.GetEvalCtx()
	outCap := len(c.ScanColumnInfos) + len(pushedExprs)
	projExprs := make([]expression.Expression, 0, outCap)
	outColInfos := make([]*model.ColumnInfo, 0, outCap)
	outFieldTps := make([]*types.FieldType, 0, outCap)
	outExpCols := make([]*expression.Column, 0, outCap)

	scanToOut := make([]int, len(c.ScanColumnInfos))
	for scanOff, col := range c.scanExpColInfos {
		if !keepScanCol[scanOff] {
			scanToOut[scanOff] = -1
			continue
		}
		scanToOut[scanOff] = len(outColInfos)
		projCol := col.Clone().(*expression.Column)
		projCol.Index = scanOff
		projExprs = append(projExprs, projCol)
		outColInfos = append(outColInfos, c.ScanColumnInfos[scanOff])
		outFieldTps = append(outFieldTps, c.FieldTypes[scanOff])
		outExpCols = append(outExpCols, col)
	}

	pushedBase := len(outColInfos)
	for i, expr := range pushedExprs {
		outOff := pushedBase + i
		ft := expr.GetType(evalCtx).Clone()
		projExprs = append(projExprs, expr.Clone())
		outColInfos = append(outColInfos, nil)
		outFieldTps = append(outFieldTps, ft)
		outExpCols = append(outExpCols, &expression.Column{Index: outOff, RetType: ft})
	}

	for _, scanOff := range c.VirtualColumnsOutputOffsets {
		vCol := c.scanExpColInfos[scanOff].Clone().(*expression.Column)
		if pushedIdx, ok := virtualToPushed[scanOff]; ok {
			outOff := pushedBase + pushedIdx
			vCol.VirtualExpr = replaceThroughCast(vCol.VirtualExpr, pushedExprs[pushedIdx], evalCtx, &expression.Column{
				Index:   outOff,
				RetType: outFieldTps[outOff].Clone(),
			})
		} else {
			vCol.VirtualExpr = remapColumnOffsets(vCol.VirtualExpr, scanToOut)
		}
		outExpCols[scanToOut[scanOff]] = vCol
	}

	c.ProjectionExprs = projExprs
	c.ColumnInfos = outColInfos
	c.FieldTypes = outFieldTps
	c.ExprColumnInfos = outExpCols
	for i, scanOff := range c.HandleOutputOffsets {
		c.HandleOutputOffsets[i] = scanToOut[scanOff]
	}
	for i, scanOff := range c.VirtualColumnsOutputOffsets {
		c.VirtualColumnsOutputOffsets[i] = scanToOut[scanOff]
	}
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
	return pushedExprs, virtualToPushed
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

// extractBeneficialPushdownExpr peels only unconditional CAST wrappers to find
// the outermost sub-expression that benefits from TiKV Projection pushdown and
// references only non-virtual scanned columns.
func extractBeneficialPushdownExpr(pc expression.PushDownContext, scanColInfos []*model.ColumnInfo, expr expression.Expression) expression.Expression {
	for cur := expr; cur != nil; {
		sf, ok := cur.(*expression.ScalarFunction)
		if !ok {
			return nil
		}
		if expression.ProjectionBenefitsFromPushedDown([]expression.Expression{sf}, len(scanColInfos)) {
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
