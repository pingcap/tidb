// Copyright 2016 PingCAP, Inc.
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

package executor

import (
	"context"
	"fmt"
	"runtime/trace"
	"slices"

	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	plannerutil "github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/sessionctx/stmtctx"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/tracing"
)

// UnionScanExec merges the rows from dirty table and the rows from distsql request.
type UnionScanExec struct {
	exec.BaseExecutor

	memBuf     kv.MemBuffer
	memBufSnap kv.Getter

	conditions           []expression.Expression
	conditionsWithVirCol []expression.Expression
	columns              []*model.ColumnInfo
	table                table.Table

	addedRowsIter       memRowsIter
	cursor4AddRows      []types.Datum
	snapshotRows        [][]types.Datum
	cursor4SnapshotRows int
	snapshotChunkBuffer *chunk.Chunk
	mutableRow          chunk.MutRow
	// virtualColumnIndex records all the indices of virtual columns and sort them in definition
	// to make sure we can compute the virtual column in right order.
	virtualColumnIndex []int
	// addedRowsFilled indicates that the rows returned by addedRowsIter already
	// have their virtual generated columns evaluated.
	addedRowsFilled bool
	// rowFromAddedRows records whether the row returned by the last getOneRow
	// call comes from the dirty table, whose virtual generated columns are
	// already evaluated.
	rowFromAddedRows bool

	// cacheTable not nil means it's reading from cached table.
	cacheTable kv.MemBuffer

	// If partitioned table and the physical table id is encoded in the chuck at this column index
	// used with dynamic prune mode
	// < 0 if not used.
	physTblIDIdx int

	// partitionIDMap are only required by union scan with global index.
	partitionIDMap map[int64]struct{}

	keepOrder bool
	compareExec
}

// Open implements the Executor Open interface.
func (us *UnionScanExec) Open(ctx context.Context) error {
	r, ctx := tracing.StartRegionEx(ctx, "UnionScanExec.Open")
	defer r.End()

	if err := us.BaseExecutor.Open(ctx); err != nil {
		return err
	}
	return us.open(ctx)
}

func (us *UnionScanExec) open(ctx context.Context) error {
	var err error
	reader := us.Children(0)

	// If the push-downed condition contains virtual column, we may build a selection upon reader. Since unionScanExec
	// has already contained condition, we can ignore the selection.
	if sel, ok := reader.(*SelectionExec); ok {
		reader = sel.Children(0)
	}

	defer trace.StartRegion(ctx, "UnionScanBuildRows").End()
	txn, err := us.Ctx().Txn(false)
	if err != nil {
		return err
	}

	us.physTblIDIdx = -1
	for i := len(us.columns) - 1; i >= 0; i-- {
		if us.columns[i].ID == model.ExtraPhysTblID {
			us.physTblIDIdx = i
			break
		}
	}
	mb := txn.GetMemBuffer()
	mb.RLock()
	defer mb.RUnlock()

	us.memBuf = mb
	us.memBufSnap = mb.SnapshotGetter()
	us.addedRowsFilled = false

	// 1. select without virtual columns
	// 2. build virtual columns and select with virtual columns
	switch x := reader.(type) {
	case *TableReaderExecutor:
		us.addedRowsIter, err = buildMemTableReader(ctx, us, x.kvRanges).getMemRowsIter(ctx)
	case *IndexReaderExecutor:
		us.addedRowsIter, err = buildMemIndexReader(ctx, us, x).getMemRowsIter(ctx)
	case *IndexLookUpExecutor:
		us.addedRowsIter, err = buildMemIndexLookUpReader(ctx, us, x).getMemRowsIter(ctx)
	case *IndexMergeReaderExecutor:
		us.addedRowsIter, err = buildMemIndexMergeReader(ctx, us, x).getMemRowsIter(ctx)
	case *MPPGather:
		us.addedRowsIter, err = buildMemTableReader(ctx, us, x.kvRanges).getMemRowsIter(ctx)
	default:
		err = fmt.Errorf("unexpected union scan children:%T", reader)
	}
	if err != nil {
		return err
	}
	us.snapshotChunkBuffer = exec.TryNewCacheChunk(us)
	if len(us.virtualColumnIndex) > 0 && us.keepOrder && us.needExtraSorting {
		// The mem readers sort the uncommitted rows before their virtual
		// generated columns are evaluated, so the order among them can be
		// wrong when the sort key is a virtual column. Evaluate the virtual
		// columns first and sort the rows again.
		if err := us.fillAndSortAddedRows(); err != nil {
			return err
		}
	}
	return nil
}

// Next implements the Executor Next interface.
func (us *UnionScanExec) Next(ctx context.Context, req *chunk.Chunk) error {
	us.memBuf.RLock()
	defer us.memBuf.RUnlock()

	// Assume req.Capacity() > 0 after GrowAndReset(), if this assumption fail,
	// the for-loop may exit without read one single row!
	req.GrowAndReset(us.MaxChunkSize())

	mutableRow := chunk.MutRowFromTypes(exec.RetTypes(us))
	for batchSize := req.Capacity(); req.NumRows() < batchSize; {
		row, err := us.getOneRow(ctx)
		if err != nil {
			return err
		}
		// no more data.
		if row == nil {
			return nil
		}
		mutableRow.SetDatums(row...)

		// The virtual generated columns of the rows read from the membuffer are
		// already evaluated when they are fetched, so only the snapshot rows
		// are evaluated here, in the batch-local mutable row.
		if !us.rowFromAddedRows {
			for _, idx := range us.virtualColumnIndex {
				datum, err := us.evalVirtualColumn(idx, mutableRow.ToRow())
				if err != nil {
					return err
				}
				mutableRow.SetDatum(idx, datum)
			}
		}

		matched, _, err := expression.EvalBool(us.Ctx().GetExprCtx().GetEvalCtx(), us.conditionsWithVirCol, mutableRow.ToRow())
		if err != nil {
			return err
		}
		if matched {
			req.AppendRow(mutableRow.ToRow())
		}
	}
	return nil
}

// fillVirtualColumns evaluates the virtual generated columns of the given
// uncommitted row in place. The row has to survive several comparisons, so it
// is evaluated in its own storage instead of the batch-local mutable row that
// Next uses for the snapshot rows.
func (us *UnionScanExec) fillVirtualColumns(row []types.Datum) error {
	if len(us.virtualColumnIndex) == 0 {
		return nil
	}
	mutableRow := chunk.MutRowFromTypes(exec.RetTypes(us))
	mutableRow.SetDatums(row...)
	for _, idx := range us.virtualColumnIndex {
		datum, err := us.evalVirtualColumn(idx, mutableRow.ToRow())
		if err != nil {
			return err
		}
		mutableRow.SetDatum(idx, datum)
		row[idx] = datum
	}
	return nil
}

// fillAndSortAddedRows materializes the uncommitted rows, evaluates their
// virtual generated columns and sorts them again. The mem readers sort the
// rows before the virtual columns are evaluated, so the order among the
// uncommitted rows can be wrong when the sort key is a virtual column.
func (us *UnionScanExec) fillAndSortAddedRows() error {
	rows, err := us.collectAddedRows()
	if err != nil {
		return err
	}
	if err := us.sortAddedRows(rows); err != nil {
		return err
	}
	us.addedRowsIter = &defaultRowsIter{data: rows}
	us.addedRowsFilled = true
	return nil
}

// collectAddedRows reads all the uncommitted rows and evaluates their virtual
// generated columns.
func (us *UnionScanExec) collectAddedRows() ([][]types.Datum, error) {
	var rows [][]types.Datum
	row, err := us.nextFilledAddedRow()
	for row != nil && err == nil {
		rows = append(rows, row)
		row, err = us.nextFilledAddedRow()
	}
	us.addedRowsIter.Close()
	return rows, err
}

// nextFilledAddedRow returns the next uncommitted row with its virtual
// generated columns evaluated, or nil when there is no more row.
func (us *UnionScanExec) nextFilledAddedRow() ([]types.Datum, error) {
	row, err := us.addedRowsIter.Next()
	if err != nil || row == nil {
		return nil, err
	}
	err = us.fillVirtualColumns(row)
	return row, err
}

// sortAddedRows sorts the uncommitted rows with the same comparator that is
// used to merge them with the snapshot rows.
func (us *UnionScanExec) sortAddedRows(rows [][]types.Datum) error {
	sctx := us.Ctx().GetSessionVars().StmtCtx
	var sortErr error
	slices.SortFunc(rows, func(a, b []types.Datum) int {
		ret, err := us.compare(sctx, a, b)
		if err != nil && sortErr == nil {
			sortErr = err
		}
		return ret
	})
	return sortErr
}

// evalVirtualColumn evaluates one virtual generated column of the row.
func (us *UnionScanExec) evalVirtualColumn(
	idx int, row chunk.Row,
) (types.Datum, error) {
	colInfo := us.columns[idx]
	evalCtx := us.Ctx().GetExprCtx().GetEvalCtx()
	datum, err := us.Schema().Columns[idx].EvalVirtualColumn(evalCtx, row)
	if err != nil {
		return datum, err
	}
	// Because the expression might return different type from
	// the generated column, we should wrap a CAST on the result.
	castDatum, err := table.CastValue(us.Ctx(), datum, colInfo, false, true)
	if err != nil {
		return castDatum, err
	}
	tc := evalCtx.TypeCtx()
	castDatum = clipNegativeUnsigned(colInfo, datum, castDatum, tc)
	return fixNullVirtualColumn(colInfo, castDatum), nil
}

// clipNegativeUnsigned clips the value to zero when a negative value is cast
// to an unsigned column. The snapshot rows are filled by
// table.FillVirtualColumnValue with the same rule, so the uncommitted rows
// must follow it to be merged with a consistent sort key.
func clipNegativeUnsigned(
	colInfo *model.ColumnInfo, datum, castDatum types.Datum,
	tc types.Context,
) types.Datum {
	if !clipsNegative(colInfo, castDatum, tc) || !isNegativeDatum(datum) {
		return castDatum
	}
	return table.GetZeroValue(colInfo)
}

// clipsNegative reports whether a negative value cast to this column has to be
// clipped to zero.
func clipsNegative(
	colInfo *model.ColumnInfo, castDatum types.Datum, tc types.Context,
) bool {
	return mysql.HasUnsignedFlag(colInfo.FieldType.GetFlag()) &&
		!castDatum.IsNull() &&
		tc.Flags().AllowNegativeToUnsigned()
}

// isNegativeDatum reports whether the datum holds a negative number.
func isNegativeDatum(datum types.Datum) bool {
	if isNegativeNumber(datum) {
		return true
	}
	return datum.Kind() == types.KindMysqlDecimal &&
		datum.GetMysqlDecimal().IsNegative()
}

// isNegativeNumber reports whether the datum holds a negative integer or
// float value.
func isNegativeNumber(datum types.Datum) bool {
	if datum.Kind() == types.KindInt64 {
		return datum.GetInt64() < 0
	}
	return isNegativeFloat(datum)
}

// isNegativeFloat reports whether the datum holds a negative float value.
func isNegativeFloat(datum types.Datum) bool {
	kind := datum.Kind()
	if kind != types.KindFloat32 && kind != types.KindFloat64 {
		return false
	}
	return types.RoundFloat(datum.GetFloat64()) < 0
}

// fixNullVirtualColumn replaces a NULL result with the zero value of the
// column when the column doesn't allow NULL.
func fixNullVirtualColumn(
	colInfo *model.ColumnInfo, datum types.Datum,
) types.Datum {
	if datum.IsNull() && virtualColumnDisallowsNull(colInfo) {
		return table.GetZeroValue(colInfo)
	}
	return datum
}

func virtualColumnDisallowsNull(colInfo *model.ColumnInfo) bool {
	return mysql.HasNotNullFlag(colInfo.GetFlag()) ||
		mysql.HasPreventNullInsertFlag(colInfo.GetFlag())
}

// Close implements the Executor Close interface.
func (us *UnionScanExec) Close() error {
	us.cursor4AddRows = nil
	us.cursor4SnapshotRows = 0
	us.snapshotRows = us.snapshotRows[:0]
	if us.addedRowsIter != nil {
		us.addedRowsIter.Close()
	}
	return exec.Close(us.Children(0))
}

// getOneRow gets one result row from dirty table or child.
func (us *UnionScanExec) getOneRow(ctx context.Context) ([]types.Datum, error) {
	snapshotRow, err := us.getSnapshotRow(ctx)
	if err != nil {
		return nil, err
	}
	addedRow, err := us.getAddedRow()
	if err != nil {
		return nil, err
	}

	var row []types.Datum
	var isSnapshotRow bool
	if addedRow == nil {
		row = snapshotRow
		isSnapshotRow = true
	} else if snapshotRow == nil {
		row = addedRow
	} else {
		sctx := us.Ctx().GetSessionVars().StmtCtx
		isSnapshotRowInt, err := us.compare(sctx, snapshotRow, addedRow)
		if err != nil {
			return nil, err
		}
		isSnapshotRow = isSnapshotRowInt < 0
		if isSnapshotRow {
			row = snapshotRow
		} else {
			row = addedRow
		}
	}
	if row == nil {
		return nil, nil
	}

	if isSnapshotRow {
		us.cursor4SnapshotRows++
	} else {
		us.cursor4AddRows = nil
	}
	us.rowFromAddedRows = !isSnapshotRow
	return row, nil
}

func (us *UnionScanExec) getSnapshotRow(ctx context.Context) ([]types.Datum, error) {
	if us.cacheTable != nil {
		// From cache table, so the snapshot is nil
		return nil, nil
	}
	if us.cursor4SnapshotRows < len(us.snapshotRows) {
		return us.snapshotRows[us.cursor4SnapshotRows], nil
	}
	var err error
	us.cursor4SnapshotRows = 0
	us.snapshotRows = us.snapshotRows[:0]
	for len(us.snapshotRows) == 0 {
		err = exec.Next(ctx, us.Children(0), us.snapshotChunkBuffer)
		if err != nil || us.snapshotChunkBuffer.NumRows() == 0 {
			return nil, err
		}
		iter := chunk.NewIterator4Chunk(us.snapshotChunkBuffer)
		for row := iter.Begin(); row != iter.End(); row = iter.Next() {
			var snapshotHandle kv.Handle
			snapshotHandle, err = us.handleCols.BuildHandle(us.Ctx().GetSessionVars().StmtCtx, row)
			if err != nil {
				return nil, err
			}
			var checkKey kv.Key
			if us.physTblIDIdx >= 0 {
				tblID := row.GetInt64(us.physTblIDIdx)
				checkKey = tablecodec.EncodeRowKeyWithHandle(tblID, snapshotHandle)
			} else {
				checkKey = tablecodec.EncodeRecordKey(us.table.RecordPrefix(), snapshotHandle)
			}
			if _, err := us.memBufSnap.Get(context.TODO(), checkKey); err == nil {
				// If src handle appears in added rows, it means there is conflict and the transaction will fail to
				// commit, but for simplicity, we don't handle it here.
				continue
			}
			us.snapshotRows = append(us.snapshotRows, row.GetDatumRow(exec.RetTypes(us.Children(0))))
		}
	}
	return us.snapshotRows[0], nil
}

func (us *UnionScanExec) getAddedRow() ([]types.Datum, error) {
	if us.cursor4AddRows == nil {
		var err error
		us.cursor4AddRows, err = us.addedRowsIter.Next()
		if err != nil {
			return nil, err
		}
		// The rows read from the membuffer don't have the virtual generated
		// columns evaluated yet. They must be filled in before they are
		// compared with the snapshot rows, otherwise the uncommitted rows are
		// merged with a NULL sort key. Every row is evaluated only once here,
		// the cursor keeps it until it is consumed.
		needFill := !us.addedRowsFilled && len(us.virtualColumnIndex) > 0
		if us.cursor4AddRows != nil && needFill {
			if err := us.fillVirtualColumns(us.cursor4AddRows); err != nil {
				return nil, err
			}
		}
	}
	return us.cursor4AddRows, nil
}

type compareExec struct {
	collators []collate.Collator
	// usedIndex is the column offsets of the index which Src executor has used.
	usedIndex []int
	desc      bool
	// needExtraSorting means if an extra sorting is needed to satisfy the keepOrder requirement.
	// In the simplest case, we only need to return data in the order of the original kv ranges to satisfy it.
	// However, in some new and more complex cases, the required order is not the same as the order of the kv ranges.
	// For example, when we require keepOrder on a partitioned table, or in the PropMatchedNeedMergeSort case decided by
	// the planner, the corresponding executor use an extra merge sort to satisfy the order requirement. In such cases,
	// for UnionScan, we need to do an extra sorting to satisfy the order requirement.
	needExtraSorting bool
	// handleCols is the handle's position of the below scan plan.
	handleCols plannerutil.HandleCols
}

func (ce compareExec) compare(sctx *stmtctx.StatementContext, a, b []types.Datum) (ret int, err error) {
	var cmp int
	for _, colOff := range ce.usedIndex {
		aColumn := a[colOff]
		bColumn := b[colOff]
		cmp, err = aColumn.Compare(sctx.TypeCtx(), &bColumn, ce.collators[colOff])
		if err != nil {
			return 0, err
		}
		if cmp == 0 {
			continue
		}
		if ce.desc {
			return -cmp, nil
		}
		return cmp, nil
	}
	cmp, err = ce.handleCols.Compare(a, b, ce.collators, sctx.TypeCtx())
	if ce.desc {
		return -cmp, err
	}
	return cmp, err
}
