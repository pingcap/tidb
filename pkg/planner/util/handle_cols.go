// Copyright 2020 PingCAP, Inc.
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

package util

import (
	"cmp"
	"iter"
	"slices"
	"strings"
	"unsafe"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/cascades/base"
	"github.com/pingcap/tidb/pkg/sessionctx/stmtctx"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/size"
)

// HandleCols is the interface that holds handle columns.
type HandleCols interface {
	expression.StringerWithCtx
	base.HashEquals

	// BuildHandle builds a Handle from a row.
	BuildHandle(sc *stmtctx.StatementContext, row chunk.Row) (kv.Handle, error)
	// BuildHandleByDatums builds a Handle from a datum slice.
	BuildHandleByDatums(sc *stmtctx.StatementContext, row []types.Datum) (kv.Handle, error)
	// BuildHandleFromIndexRow builds a Handle from index row data.
	// The last column(s) of `row` must be the handle column(s).
	BuildHandleFromIndexRow(sc *stmtctx.StatementContext, row chunk.Row) (kv.Handle, error)
	// BuildHandleFromIndexRow builds a Handle from index row data.
	// The last column of `row` must be the pids,
	// and the second to last column(s) of `row` must be the handle column(s).
	BuildPartitionHandleFromIndexRow(sc *stmtctx.StatementContext, row chunk.Row) (kv.PartitionHandle, error)
	// ResolveIndices resolves handle column indices.
	ResolveIndices(schema *expression.Schema) (HandleCols, error)
	// IsInt returns if the HandleCols is a single int column.
	IsInt() bool
	// GetCol gets the column by idx.
	GetCol(idx int) *expression.Column
	// NumCols returns the number of columns.
	NumCols() int
	// Compare compares two datum rows by handle order.
	Compare(a, b []types.Datum, ctors []collate.Collator, tpCtx types.Context) (int, error)
	// GetFieldsTypes return field types of columns.
	GetFieldsTypes() []*types.FieldType
	// MemoryUsage return the memory usage
	MemoryUsage() int64
	// Clone clones the HandleCols.
	Clone() HandleCols
	// IterColumns iterates the columns.
	IterColumns() iter.Seq[*expression.Column]
	// IterColumns2 iterates the columns.
	IterColumns2() iter.Seq2[int, *expression.Column]
}

// CommonHandleCols implements the kv.HandleCols interface.
// It represents a common handle carried by one or more columns, typically the columns of a
// clustered primary key. Planner and executor use it to rebuild the row handle from the current
// schema/index row, unlike IntHandleCols which only tracks a single integer handle column.
// Typical table definitions are:
//
//	a varchar(32), PRIMARY KEY (a) CLUSTERED
//	a bigint, b bigint, PRIMARY KEY (a, b) CLUSTERED
//
// A single integer primary key instead uses IntHandleCols.
// Currently, HandleCols are data fields in some operators and executors, and will be used during execution.
// So please avoid adding fields like sctx and stmtctx to avoid potential bugs when it's reused/shared by plan cache.
type CommonHandleCols struct {
	tblInfo *model.TableInfo
	idxInfo *model.IndexInfo
	columns []*expression.Column
}

// Clone implements the kv.HandleCols interface.
func (cb *CommonHandleCols) Clone() HandleCols {
	newCols := make([]*expression.Column, len(cb.columns))
	for i, col := range cb.columns {
		newCols[i] = col.Clone().(*expression.Column)
	}
	return &CommonHandleCols{
		tblInfo: cb.tblInfo.Clone(),
		idxInfo: cb.idxInfo.Clone(),
		columns: newCols,
	}
}

// Hash64 implements HashEquals interface.
func (cb *CommonHandleCols) Hash64(h base.Hasher) {
	if cb.tblInfo != nil {
		h.HashByte(base.NotNilFlag)
		cb.tblInfo.Hash64(h)
	} else {
		h.HashByte(base.NilFlag)
	}
	if cb.idxInfo != nil {
		h.HashByte(base.NotNilFlag)
		cb.idxInfo.Hash64(h)
	} else {
		h.HashByte(base.NilFlag)
	}
	if cb.columns != nil {
		h.HashByte(base.NotNilFlag)
		h.HashInt(len(cb.columns))
		for _, one := range cb.columns {
			one.Hash64(h)
		}
	} else {
		h.HashByte(base.NilFlag)
	}
}

// Equals implements HashEquals interface.
func (cb *CommonHandleCols) Equals(other any) bool {
	cb2, ok := other.(*CommonHandleCols)
	if !ok {
		return false
	}
	if cb == nil {
		return cb2 == nil
	}
	if cb2 == nil {
		return false
	}
	if !cb.tblInfo.Equals(cb2.tblInfo) || !cb.idxInfo.Equals(cb2.idxInfo) {
		return false
	}
	if cb.columns == nil && cb2.columns != nil ||
		cb.columns != nil && cb2.columns == nil ||
		len(cb.columns) != len(cb2.columns) {
		return false
	}
	for i, one := range cb.columns {
		if !one.Equals(cb2.columns[i]) {
			return false
		}
	}
	return true
}

// GetColumns returns all the internal columns out.
func (cb *CommonHandleCols) GetColumns() []*expression.Column {
	return cb.columns
}

// IterColumns implements the kv.HandleCols interface.
func (cb *CommonHandleCols) IterColumns() iter.Seq[*expression.Column] {
	return slices.Values(cb.columns)
}

// IterColumns2 implements the kv.HandleCols interface.
func (cb *CommonHandleCols) IterColumns2() iter.Seq2[int, *expression.Column] {
	return slices.All(cb.columns)
}

func (cb *CommonHandleCols) buildHandleByDatumsBuffer(sc *stmtctx.StatementContext, datumBuf []types.Datum,
) (kv.Handle, error) {
	tablecodec.TruncateIndexValues(cb.tblInfo, cb.idxInfo, datumBuf)
	handleBytes, err := codec.EncodeKey(sc.TimeZone(), nil, datumBuf...)
	err = sc.HandleError(err)
	if err != nil {
		return nil, err
	}
	return kv.NewCommonHandle(handleBytes)
}

// BuildHandle implements the kv.HandleCols interface.
func (cb *CommonHandleCols) BuildHandle(sc *stmtctx.StatementContext, row chunk.Row) (kv.Handle, error) {
	datumBuf := make([]types.Datum, 0, 4)
	for _, col := range cb.columns {
		datumBuf = append(datumBuf, row.GetDatum(col.Index, col.RetType))
	}
	return cb.buildHandleByDatumsBuffer(sc, datumBuf)
}

// BuildHandleFromIndexRow implements the kv.HandleCols interface.
func (cb *CommonHandleCols) BuildHandleFromIndexRow(sc *stmtctx.StatementContext, row chunk.Row) (kv.Handle, error) {
	datumBuf := make([]types.Datum, 0, 4)
	for i := range cb.NumCols() {
		datumBuf = append(datumBuf, row.GetDatum(row.Len()-cb.NumCols()+i, cb.columns[i].RetType))
	}
	return cb.buildHandleByDatumsBuffer(sc, datumBuf)
}

// BuildPartitionHandleFromIndexRow implements the kv.HandleCols interface.
func (cb *CommonHandleCols) BuildPartitionHandleFromIndexRow(sc *stmtctx.StatementContext, row chunk.Row,
) (kv.PartitionHandle, error) {
	datumBuf := make([]types.Datum, 0, 4)
	for i := range cb.NumCols() {
		datumBuf = append(datumBuf, row.GetDatum(row.Len()-1-cb.NumCols()+i, cb.columns[i].RetType))
	}
	handle, err := cb.buildHandleByDatumsBuffer(sc, datumBuf)
	if err != nil {
		return kv.PartitionHandle{}, err
	}
	return kv.NewPartitionHandle(
		row.GetInt64(row.Len()-1),
		handle,
	), nil
}

// BuildHandleByDatums implements the kv.HandleCols interface.
func (cb *CommonHandleCols) BuildHandleByDatums(sc *stmtctx.StatementContext, row []types.Datum) (kv.Handle, error) {
	datumBuf := make([]types.Datum, 0, 4)
	for _, col := range cb.columns {
		datumBuf = append(datumBuf, row[col.Index])
	}
	return cb.buildHandleByDatumsBuffer(sc, datumBuf)
}

// ResolveIndices implements the kv.HandleCols interface.
func (cb *CommonHandleCols) ResolveIndices(schema *expression.Schema) (HandleCols, error) {
	ncb := &CommonHandleCols{
		tblInfo: cb.tblInfo,
		idxInfo: cb.idxInfo,
		columns: make([]*expression.Column, len(cb.columns)),
	}
	for i, col := range cb.columns {
		newCol, err := col.ResolveIndices(schema)
		if err != nil {
			return nil, err
		}
		ncb.columns[i] = newCol.(*expression.Column)
	}
	return ncb, nil
}

// IsInt implements the kv.HandleCols interface.
func (*CommonHandleCols) IsInt() bool {
	return false
}

// GetCol implements the kv.HandleCols interface.
func (cb *CommonHandleCols) GetCol(idx int) *expression.Column {
	return cb.columns[idx]
}

// NumCols implements the kv.HandleCols interface.
func (cb *CommonHandleCols) NumCols() int {
	return len(cb.columns)
}

// StringWithCtx implements the kv.HandleCols interface.
func (cb *CommonHandleCols) StringWithCtx(ctx expression.ParamValues, _ string) string {
	b := new(strings.Builder)
	b.WriteByte('[')
	for i, col := range cb.columns {
		if i != 0 {
			b.WriteByte(',')
		}
		b.WriteString(col.ColumnExplainInfo(ctx, false))
	}
	b.WriteByte(']')
	return b.String()
}

// CompareKeyDatum compares two values of a key column in the order of their
// encoded keys. ENUM and SET keys are ordered by their numeric values, while
// Datum.Compare orders them by name.
func CompareKeyDatum(tpCtx types.Context, a, b *types.Datum, ctor collate.Collator) (int, error) {
	if a.Kind() == b.Kind() {
		switch a.Kind() {
		case types.KindMysqlEnum:
			return cmp.Compare(a.GetMysqlEnum().Value, b.GetMysqlEnum().Value), nil
		case types.KindMysqlSet:
			return cmp.Compare(a.GetMysqlSet().Value, b.GetMysqlSet().Value), nil
		}
	}
	return a.Compare(tpCtx, b, ctor)
}

// Compare implements the kv.HandleCols interface.
func (cb *CommonHandleCols) Compare(a, b []types.Datum, ctors []collate.Collator, tpCtx types.Context) (int, error) {
	for i, col := range cb.columns {
		aDatum := &a[col.Index]
		bDatum := &b[col.Index]
		cmp, err := CompareKeyDatum(tpCtx, aDatum, bDatum, ctors[i])
		if err != nil {
			return 0, err
		}
		if cmp != 0 {
			return cmp, nil
		}
	}
	return 0, nil
}

// GetFieldsTypes implements the kv.HandleCols interface.
func (cb *CommonHandleCols) GetFieldsTypes() []*types.FieldType {
	fieldTps := make([]*types.FieldType, 0, len(cb.columns))
	for _, col := range cb.columns {
		fieldTps = append(fieldTps, col.RetType)
	}
	return fieldTps
}

const emptyCommonHandleColsSize = int64(unsafe.Sizeof(CommonHandleCols{}))

// MemoryUsage return the memory usage of CommonHandleCols
func (cb *CommonHandleCols) MemoryUsage() (sum int64) {
	if cb == nil {
		return
	}

	sum = emptyCommonHandleColsSize + int64(cap(cb.columns))*size.SizeOfPointer
	for _, col := range cb.columns {
		sum += col.MemoryUsage()
	}
	return
}

// NewCommonHandleCols creates a new CommonHandleCols.
func NewCommonHandleCols(tblInfo *model.TableInfo, idxInfo *model.IndexInfo, tableColumns []*expression.Column,
) *CommonHandleCols {
	cols := &CommonHandleCols{
		tblInfo: tblInfo,
		idxInfo: idxInfo,
		columns: make([]*expression.Column, len(idxInfo.Columns)),
	}
	for i, idxCol := range idxInfo.Columns {
		cols.columns[i] = tableColumns[idxCol.Offset]
	}
	return cols
}

// NewCommonHandlesColsWithoutColsAlign creates a new CommonHandleCols without internal col align.
func NewCommonHandlesColsWithoutColsAlign(tblInfo *model.TableInfo, idxInfo *model.IndexInfo, cols []*expression.Column,
) *CommonHandleCols {
	return &CommonHandleCols{
		tblInfo: tblInfo,
		idxInfo: idxInfo,
		columns: cols,
	}
}

// IntHandleCols implements the kv.HandleCols interface.
// It represents a single integer handle column, such as _tidb_rowid or a single-column integer
// primary key that is used as the row handle.
type IntHandleCols struct {
	col *expression.Column
}

// Hash64 implements HashEquals interface.
func (ib *IntHandleCols) Hash64(h base.Hasher) {
	if ib.col != nil {
		h.HashByte(base.NotNilFlag)
		ib.col.Hash64(h)
	} else {
		h.HashByte(base.NilFlag)
	}
}

// Equals implements HashEquals interface.
func (ib *IntHandleCols) Equals(other any) bool {
	ib2, ok := other.(*IntHandleCols)
	if !ok {
		return false
	}
	if ib == nil {
		return ib2 == nil
	}
	if ib2 == nil {
		return false
	}
	return ib.col.Equals(ib2.col)
}

// Clone implements the kv.HandleCols interface.
func (ib *IntHandleCols) Clone() HandleCols {
	return &IntHandleCols{col: ib.col.Clone().(*expression.Column)}
}

// IterColumns implements the kv.HandleCols interface.
func (ib *IntHandleCols) IterColumns() iter.Seq[*expression.Column] {
	return slices.Values([]*expression.Column{ib.col})
}

// IterColumns2 implements the kv.HandleCols interface.
func (ib *IntHandleCols) IterColumns2() iter.Seq2[int, *expression.Column] {
	return slices.All([]*expression.Column{ib.col})
}

// BuildHandle implements the kv.HandleCols interface.
func (ib *IntHandleCols) BuildHandle(_ *stmtctx.StatementContext, row chunk.Row) (kv.Handle, error) {
	return kv.IntHandle(row.GetInt64(ib.col.Index)), nil
}

// BuildHandleFromIndexRow implements the kv.HandleCols interface.
func (*IntHandleCols) BuildHandleFromIndexRow(_ *stmtctx.StatementContext, row chunk.Row) (kv.Handle, error) {
	return kv.IntHandle(row.GetInt64(row.Len() - 1)), nil
}

// BuildPartitionHandleFromIndexRow implements the kv.HandleCols interface.
func (*IntHandleCols) BuildPartitionHandleFromIndexRow(_ *stmtctx.StatementContext,
	row chunk.Row) (kv.PartitionHandle, error) {
	return kv.NewPartitionHandle(
		row.GetInt64(row.Len()-1),
		kv.IntHandle(row.GetInt64(row.Len()-2)),
	), nil
}

// BuildHandleByDatums implements the kv.HandleCols interface.
func (ib *IntHandleCols) BuildHandleByDatums(_ *stmtctx.StatementContext, row []types.Datum) (kv.Handle, error) {
	return kv.IntHandle(row[ib.col.Index].GetInt64()), nil
}

// ResolveIndices implements the kv.HandleCols interface.
func (ib *IntHandleCols) ResolveIndices(schema *expression.Schema) (HandleCols, error) {
	newCol, err := ib.col.ResolveIndices(schema)
	if err != nil {
		return nil, err
	}
	return &IntHandleCols{col: newCol.(*expression.Column)}, nil
}

// IsInt implements the kv.HandleCols interface.
func (*IntHandleCols) IsInt() bool {
	return true
}

// StringWithCtx implements the kv.HandleCols interface.
func (ib *IntHandleCols) StringWithCtx(ctx expression.ParamValues, _ string) string {
	return ib.col.ColumnExplainInfo(ctx, false)
}

// GetCol implements the kv.HandleCols interface.
func (ib *IntHandleCols) GetCol(idx int) *expression.Column {
	if idx != 0 {
		return nil
	}
	return ib.col
}

// NumCols implements the kv.HandleCols interface.
func (*IntHandleCols) NumCols() int {
	return 1
}

// Compare implements the kv.HandleCols interface.
func (ib *IntHandleCols) Compare(a, b []types.Datum, ctors []collate.Collator, _ types.Context) (int, error) {
	aVal := &a[ib.col.Index]
	bVal := &b[ib.col.Index]
	return aVal.Compare(types.DefaultStmtNoWarningContext, bVal, ctors[ib.col.Index])
}

// GetFieldsTypes implements the kv.HandleCols interface.
func (*IntHandleCols) GetFieldsTypes() []*types.FieldType {
	return []*types.FieldType{types.NewFieldType(mysql.TypeLonglong)}
}

// MemoryUsage return the memory usage of IntHandleCols
func (ib *IntHandleCols) MemoryUsage() (sum int64) {
	if ib == nil {
		return
	}

	if ib.col != nil {
		sum = ib.col.MemoryUsage()
	}
	return
}

// NewIntHandleCols creates a new IntHandleCols.
func NewIntHandleCols(col *expression.Column) HandleCols {
	return &IntHandleCols{col: col}
}

// GetCommonHandleDatum gets the original data for the common handle.
func GetCommonHandleDatum(cols HandleCols, row chunk.Row) []types.Datum {
	if cols.IsInt() {
		return nil
	}
	cb := cols.(*CommonHandleCols)

	datumBuf := make([]types.Datum, 0, 4)
	for _, col := range cb.columns {
		datumBuf = append(datumBuf, row.GetDatum(col.Index, col.RetType))
	}

	return datumBuf
}
