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
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/expression/exprctx"
	// make sure mock.MockInfoschema is initialized to make sure the test pass
	_ "github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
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

	ColumnInfos []*model.ColumnInfo
	FieldTypes  []*types.FieldType

	ExprColumnInfos             []*expression.Column
	HandleOutputOffsets         []int
	VirtualColumnsOutputOffsets []int
	VirtualColumnsFieldTypes    []*types.FieldType

	// ProjectionExprs holds TiKV projection expressions when a JSON base column
	// can be replaced in-place by a single JSON_EXTRACT sub-expression used by
	// virtual generated columns. Nil when no projection pushdown applies.
	ProjectionExprs []expression.Expression
	// ProjectedExprColumnInfos mirrors ExprColumnInfos with pushed-down
	// JSON_EXTRACT sub-expressions rewritten to reference the projected column.
	ProjectedExprColumnInfos []*expression.Column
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

	directNeededIDs := make(map[int64]struct{}, len(handleIDs)+len(idxCols))
	for _, id := range handleIDs {
		directNeededIDs[id] = struct{}{}
	}
	for _, idxCol := range idxCols {
		col := tblInfo.Columns[idxCol.Offset]
		if !col.IsVirtualGenerated() {
			directNeededIDs[col.ID] = struct{}{}
		}
	}
	projExprs, projExpCols := buildJSONExtractProjection(exprCtx, colInfos, expColInfos, vColOffsets, directNeededIDs)

	return &CopContextBase{
		TableInfo:                   tblInfo,
		PrimaryKeyInfo:              primaryIdx,
		ExprCtx:                     exprCtx,
		PushDownFlags:               pushDownFlags,
		RequestSource:               requestSource,
		ColumnInfos:                 colInfos,
		FieldTypes:                  fieldTps,
		ExprColumnInfos:             expColInfos,
		HandleOutputOffsets:         hdColOffsets,
		VirtualColumnsOutputOffsets: vColOffsets,
		VirtualColumnsFieldTypes:    vColFts,
		ProjectionExprs:             projExprs,
		ProjectedExprColumnInfos:    projExpCols,
	}, nil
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

	schema, names := c.GetBase().GetSchemaAndNames()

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

		schema, names := c.GetBase().GetSchemaAndNames()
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
	exprColumns := make([]*expression.Column, 0, len(c.ExprColumnInfos))
	names := types.NameSlice{}
	for i, col := range c.ExprColumnInfos {
		newCol := col.Clone().(*expression.Column)
		newCol.Index = i
		exprColumns = append(exprColumns, newCol)

		// Specially handle the extra handle column.
		// We cannot get the name of extra handle column from tableInfo.
		var colName ast.CIStr
		if col.ID == model.ExtraHandleID {
			colName = model.ExtraHandleName
		} else {
			colName = c.TableInfo.Columns[col.Index].Name
		}

		names = append(names, &types.FieldName{
			TblName: c.TableInfo.Name,
			ColName: colName,
		})
	}
	schema := expression.NewSchema(exprColumns...)

	return schema, names
}

type jsonExtractCandidate struct {
	expr       *expression.ScalarFunction
	ineligible bool
}

// buildJSONExtractProjection replaces a JSON base column in-place with a single
// constant-path JSON_EXTRACT expression in TiKV's projection when every
// reference to that column comes from the same JSON_EXTRACT call in virtual
// generated columns. Keeping the column count and FieldTypes unchanged allows
// buildDAGPB to fall back cleanly to TableScan if projection pushdown is skipped.
func buildJSONExtractProjection(
	exprCtx exprctx.BuildContext,
	colInfos []*model.ColumnInfo,
	expColInfos []*expression.Column,
	vColOffsets []int,
	directNeededIDs map[int64]struct{},
) ([]expression.Expression, []*expression.Column) {
	if len(vColOffsets) == 0 {
		return nil, nil
	}
	candidates := make(map[int]*jsonExtractCandidate)
	for i, col := range colInfos {
		if col.IsVirtualGenerated() || col.GetType() != mysql.TypeJSON {
			continue
		}
		if _, needed := directNeededIDs[col.ID]; needed {
			continue
		}
		candidates[i] = &jsonExtractCandidate{}
	}
	if len(candidates) == 0 {
		return nil, nil
	}

	evalCtx := exprCtx.GetEvalCtx()
	for _, vOff := range vColOffsets {
		collectJSONExtractCandidates(evalCtx, expColInfos[vOff].VirtualExpr, candidates)
	}

	pushed := make(map[int]*expression.ScalarFunction, len(candidates))
	for scanIdx, cand := range candidates {
		if !cand.ineligible && cand.expr != nil {
			pushed[scanIdx] = cand.expr
		}
	}
	if len(pushed) == 0 {
		return nil, nil
	}

	projExprs := make([]expression.Expression, len(colInfos))
	for i, col := range expColInfos {
		if extractExpr, ok := pushed[i]; ok {
			projExprs[i] = extractExpr.Clone()
			continue
		}
		projCol := col.Clone().(*expression.Column)
		projCol.Index = i
		projExprs[i] = projCol
	}

	projExpCols := make([]*expression.Column, len(expColInfos))
	copy(projExpCols, expColInfos)
	for _, vOff := range vColOffsets {
		col := expColInfos[vOff].Clone().(*expression.Column)
		col.VirtualExpr = rewritePushedJSONExtract(evalCtx, col.VirtualExpr, pushed)
		projExpCols[vOff] = col
	}
	return projExprs, projExpCols
}

func matchPushableJSONExtract(evalCtx expression.EvalContext, expr expression.Expression, candidates map[int]*jsonExtractCandidate) (int, *expression.ScalarFunction, bool) {
	sf, ok := expr.(*expression.ScalarFunction)
	if !ok || sf.FuncName.L != ast.JSONExtract {
		return 0, nil, false
	}
	args := sf.GetArgs()
	col, ok := args[0].(*expression.Column)
	if !ok {
		return 0, nil, false
	}
	if _, ok := candidates[col.Index]; !ok {
		return 0, nil, false
	}
	for _, arg := range args[1:] {
		c, ok := arg.(*expression.Constant)
		if !ok || c.DeferredExpr != nil || c.ParamMarker != nil {
			return 0, nil, false
		}
		// Pre-validate constant paths so an unselected conditional branch (e.g. CASE)
		// cannot turn a skipped invalid path into an eager TiKV projection error.
		pathStr, isNull, err := c.EvalString(evalCtx, chunk.Row{})
		if err != nil {
			return 0, nil, false
		}
		if !isNull {
			if _, err := types.ParseJSONPathExpr(pathStr); err != nil {
				return 0, nil, false
			}
		}
	}
	return col.Index, sf, true
}

func collectJSONExtractCandidates(evalCtx expression.EvalContext, expr expression.Expression, candidates map[int]*jsonExtractCandidate) {
	if scanIdx, sf, ok := matchPushableJSONExtract(evalCtx, expr, candidates); ok {
		cand := candidates[scanIdx]
		if cand.ineligible {
			return
		}
		if cand.expr == nil {
			cand.expr = sf
		} else if !cand.expr.Equal(evalCtx, sf) {
			cand.ineligible = true
		}
		return
	}
	switch x := expr.(type) {
	case *expression.Column:
		if cand, ok := candidates[x.Index]; ok {
			cand.ineligible = true
		}
	case *expression.ScalarFunction:
		for _, arg := range x.GetArgs() {
			collectJSONExtractCandidates(evalCtx, arg, candidates)
		}
	}
}

func rewritePushedJSONExtract(evalCtx expression.EvalContext, expr expression.Expression, pushed map[int]*expression.ScalarFunction) expression.Expression {
	sf, ok := expr.(*expression.ScalarFunction)
	if !ok {
		return expr
	}
	if sf.FuncName.L == ast.JSONExtract {
		if col, ok := sf.GetArgs()[0].(*expression.Column); ok {
			if extractExpr, ok := pushed[col.Index]; ok && extractExpr.Equal(evalCtx, sf) {
				return &expression.Column{
					ID:      col.ID,
					Index:   col.Index,
					RetType: sf.GetType(evalCtx).Clone(),
				}
			}
		}
	}
	cloned := sf.Clone().(*expression.ScalarFunction)
	args := cloned.GetArgs()
	for i, arg := range args {
		args[i] = rewritePushedJSONExtract(evalCtx, arg, pushed)
	}
	return cloned
}
