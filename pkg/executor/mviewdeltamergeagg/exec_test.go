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

package mviewdeltamergeagg

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	executil "github.com/pingcap/tidb/pkg/executor/internal/util"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/expression/aggregation"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	plannerutil "github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/execdetails"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

func TestMergeRuntimeStats(t *testing.T) {
	stats := newMergeRuntimeStats(3)
	stats.readerTime = 15 * time.Millisecond
	stats.writerTime = 8 * time.Millisecond
	stats.mergeWorkerTime = []time.Duration{10 * time.Millisecond, 20 * time.Millisecond, 0}

	s := stats.String()
	require.Contains(t, s, "mview_delta_merge_agg")
	require.Contains(t, s, "total:3")
	require.Contains(t, s, "active:2")
	require.Contains(t, s, "min:10ms")
	require.Contains(t, s, "max:20ms")
	require.Contains(t, s, "avg:15ms")
	require.Contains(t, s, "reader:15ms")
	require.Contains(t, s, "writer:{time:8ms")
	require.Contains(t, s, "chunks:0")
	require.Contains(t, s, "row_ops:0")

	stats = newMergeRuntimeStats(2)
	stats.readerTime = 3 * time.Millisecond
	stats.writerTime = 4 * time.Millisecond
	stats.mergeWorkerTime = []time.Duration{5 * time.Millisecond, 7 * time.Millisecond}
	stats.writerDetail = mergeWriterStats{
		chunks:     1,
		rowOps:     11,
		noopRows:   1,
		insertRows: 3,
		updateRows: 5,
		deleteRows: 2,
	}
	other := newMergeRuntimeStats(3)
	other.readerTime = 2 * time.Millisecond
	other.writerTime = time.Millisecond
	other.mergeWorkerTime = []time.Duration{time.Millisecond, 2 * time.Millisecond, 9 * time.Millisecond}
	other.writerDetail = mergeWriterStats{
		chunks:     2,
		rowOps:     9,
		noopRows:   2,
		insertRows: 1,
		updateRows: 4,
		deleteRows: 2,
	}
	stats.Merge(other)
	require.Equal(t, 5*time.Millisecond, stats.readerTime)
	require.Equal(t, 5*time.Millisecond, stats.writerTime)
	require.Equal(t, []time.Duration{
		6 * time.Millisecond,
		9 * time.Millisecond,
		9 * time.Millisecond,
	}, stats.mergeWorkerTime)
	require.Equal(t, int64(3), stats.writerDetail.chunks)
	require.Equal(t, int64(20), stats.writerDetail.rowOps)
	require.Equal(t, int64(3), stats.writerDetail.noopRows)
	require.Equal(t, int64(4), stats.writerDetail.insertRows)
	require.Equal(t, int64(9), stats.writerDetail.updateRows)
	require.Equal(t, int64(4), stats.writerDetail.deleteRows)

	clone, ok := stats.Clone().(*mergeRuntimeStats)
	require.True(t, ok)
	require.Equal(t, stats.readerTime, clone.readerTime)
	require.Equal(t, stats.writerTime, clone.writerTime)
	require.Equal(t, stats.mergeWorkerTime, clone.mergeWorkerTime)
	require.Equal(t, stats.writerDetail, clone.writerDetail)
	require.Equal(t, stats.String(), clone.String())
	require.Equal(t, execdetails.TpMViewDeltaMergeAggRuntimeStats, clone.Tp())
}

func TestEncodeChunkKeyRows(t *testing.T) {
	keyTypes := []*types.FieldType{types.NewFieldType(mysql.TypeLonglong), types.NewFieldType(mysql.TypeVarchar)}
	keyTypes[1].SetCollate("utf8mb4_bin")
	rows := [][]any{
		{1, "same"}, {2, "same"}, {nil, "same"},
		{1, nil}, {2, nil}, {nil, nil}, {1, ""}, {1, "same"},
	}
	chk := chunk.NewChunkWithCapacity(keyTypes, len(rows))
	for _, row := range rows {
		datums := types.MakeDatums(row...)
		for colIdx := range datums {
			chk.AppendDatum(colIdx, &datums[colIdx])
		}
	}
	typeCtx := mock.NewContext().GetSessionVars().StmtCtx.TypeCtx()
	keys, nulls, err := encodeChunkKeyRows(typeCtx, chk, []int{0, 1}, keyTypes, []int{0, 1, 2, 3, 4, 5, 6, 7}, nil, nil)
	require.NoError(t, err)
	require.Equal(t, keys[0], keys[7])
	want := make([]string, len(keys))
	seen := make(map[string]bool)
	for i, key := range keys {
		want[i] = string(key)
		if i < len(rows)-1 {
			require.NotEmpty(t, key)
			require.False(t, seen[want[i]], "duplicate key for row %v", rows[i])
			seen[want[i]] = true
		}
	}
	usedRows := []int{7, 3, 1, 4}
	keys, _, err = encodeChunkKeyRows(typeCtx, chk, []int{0, 1}, keyTypes, usedRows, nulls, keys)
	require.NoError(t, err)
	for i, rowIdx := range usedRows {
		require.Equal(t, want[rowIdx], string(keys[i]))
	}
}

type mockSource struct {
	exec.BaseExecutor
	chunks []*chunk.Chunk
	idx    int
}

func newMockSource(ctx sessionctx.Context, fts []*types.FieldType, chks []*chunk.Chunk) *mockSource {
	cols := make([]*expression.Column, len(fts))
	for i := range fts {
		cols[i] = &expression.Column{Index: i, RetType: fts[i]}
	}
	return &mockSource{
		BaseExecutor: exec.NewBaseExecutor(ctx, expression.NewSchema(cols...), 0),
		chunks:       chks,
	}
}

func (m *mockSource) Open(context.Context) error {
	m.idx = 0
	return nil
}

func (m *mockSource) Next(_ context.Context, req *chunk.Chunk) error {
	req.Reset()
	if m.idx >= len(m.chunks) {
		return nil
	}
	req.SwapColumns(m.chunks[m.idx])
	m.idx++
	return nil
}

type collectWriter struct {
	results []*ChunkResult
}

func (w *collectWriter) WriteChunk(_ context.Context, result *ChunkResult) error {
	clone := &ChunkResult{
		Input:               result.Input.CopyConstruct(),
		ComputedCols:        make([]*chunk.Column, len(result.ComputedCols)),
		RowOps:              append([]RowOp(nil), result.RowOps...),
		UpdateTouchedBitmap: append([]uint8(nil), result.UpdateTouchedBitmap...),
		UpdateTouchedStride: result.UpdateTouchedStride,
		UpdateTouchedBitCnt: result.UpdateTouchedBitCnt,
	}
	for i := range result.ComputedCols {
		if result.ComputedCols[i] != nil {
			clone.ComputedCols[i] = result.ComputedCols[i].CopyConstruct(nil)
		}
	}
	w.results = append(w.results, clone)
	return nil
}

type oomWriter struct{}

func (oomWriter) WriteChunk(context.Context, *ChunkResult) error {
	panic(exeerrors.ErrMemoryExceedForQuery.GenWithStackByArgs(0))
}

func TestMergePipelineWriterPanic(t *testing.T) {
	sctx := mock.NewContext()
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	fts := []*types.FieldType{ftInt, ftInt}
	chk := chunk.NewChunkWithCapacity(fts, 1)
	chk.AppendInt64(0, 1)
	chk.AppendNull(1)
	// Exhaust both input buffers so the reader needs cancellation when the writer panics.
	src := newMockSource(sctx, fts, []*chunk.Chunk{chk, chk.CopyConstruct()})
	count, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{expression.NewOne()}, false)
	require.NoError(t, err)
	mergeExec := &Exec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
		AggMappings: []Mapping{
			{AggFunc: count, ColID: []int{1}, DependencyColID: []int{0}},
		},
		DeltaAggColCount: 1,
		WorkerCnt:        1,
		Writer:           oomWriter{},
	}

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.NoError(t, mergeExec.Open(ctx))
	err = mergeExec.Next(ctx, exec.NewFirstChunk(mergeExec))
	require.True(t, exeerrors.ErrMemoryExceedForQuery.Equal(err), "%v", err)
	require.NoError(t, ctx.Err())
	require.NoError(t, mergeExec.Close())
}

type mockSingleRowRecomputeExec struct {
	exec.BaseExecutor
	keyCols []*expression.CorrelatedColumn
	values  map[int64]int64
	done    bool
	calls   int
}

func (m *mockSingleRowRecomputeExec) Open(context.Context) error {
	m.done = false
	return nil
}

func (m *mockSingleRowRecomputeExec) Next(_ context.Context, req *chunk.Chunk) error {
	req.Reset()
	if m.done {
		return nil
	}
	m.calls++
	key := m.keyCols[0].Data.GetInt64()
	if v, ok := m.values[key]; ok {
		req.AppendInt64(0, v)
	} else {
		req.AppendNull(0)
	}
	m.done = true
	return nil
}

type mockSingleRowRecomputeExecMulti struct {
	exec.BaseExecutor
	keyCols []*expression.CorrelatedColumn
	values  map[int64][]int64
	done    bool
}

func (m *mockSingleRowRecomputeExecMulti) Open(context.Context) error {
	m.done = false
	return nil
}

func (m *mockSingleRowRecomputeExecMulti) Next(_ context.Context, req *chunk.Chunk) error {
	req.Reset()
	if m.done {
		return nil
	}
	key := m.keyCols[0].Data.GetInt64()
	if vs, ok := m.values[key]; ok {
		for _, v := range vs {
			req.AppendInt64(0, v)
		}
	}
	m.done = true
	return nil
}

type mockBatchRecomputeRow struct {
	key         int64
	value       int64
	valueIsNull bool
}

type mockBatchRecomputeExec struct {
	exec.BaseExecutor
	rows []mockBatchRecomputeRow
	idx  int
}

func (m *mockBatchRecomputeExec) Next(_ context.Context, req *chunk.Chunk) error {
	req.Reset()
	for m.idx < len(m.rows) && req.NumRows() < req.Capacity() {
		req.AppendInt64(0, m.rows[m.idx].key)
		if m.rows[m.idx].valueIsNull {
			req.AppendNull(1)
		} else {
			req.AppendInt64(1, m.rows[m.idx].value)
		}
		m.idx++
	}
	return nil
}

type mockBatchRecomputeBuilder struct {
	sctx          sessionctx.Context
	retTp         []*types.FieldType
	values        map[int64]int64
	nullKeys      map[int64]struct{}
	reverseOutput bool
	extraRows     [][2]int64
	calls         int
}

func (b *mockBatchRecomputeBuilder) Build(_ context.Context, req *MinMaxBatchBuildRequest) (exec.Executor, error) {
	b.calls++
	rows := make([]mockBatchRecomputeRow, 0, len(req.LookupKeys)+len(b.extraRows))
	for _, key := range req.LookupKeys {
		k := key.Keys[0].GetInt64()
		row := mockBatchRecomputeRow{key: k, value: b.values[k]}
		if _, isNull := b.nullKeys[k]; isNull {
			row.valueIsNull = true
		}
		rows = append(rows, row)
	}
	for _, row := range b.extraRows {
		rows = append(rows, mockBatchRecomputeRow{key: row[0], value: row[1]})
	}
	if b.reverseOutput {
		for i, j := 0, len(rows)-1; i < j; i, j = i+1, j-1 {
			rows[i], rows[j] = rows[j], rows[i]
		}
	}
	cols := make([]*expression.Column, len(b.retTp))
	for i := range b.retTp {
		cols[i] = &expression.Column{Index: i, RetType: b.retTp[i]}
	}
	return &mockBatchRecomputeExec{
		BaseExecutor: exec.NewBaseExecutor(b.sctx, expression.NewSchema(cols...), 0),
		rows:         rows,
	}, nil
}

func TestCountAndNullableSum(t *testing.T) {
	sctx := mock.NewContext()
	sctx.GetSessionVars().ExecutorConcurrency = 2

	// Schema: [0] delta_count(*), [1] delta_sum(b), [2] delta_count(b), [3] group_key,
	// [4] mv_count(*), [5] mv_sum(b), [6] mv_count(b).
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	ftDec := types.NewFieldType(mysql.TypeNewDecimal)
	fts := []*types.FieldType{ftInt, ftDec, ftInt, ftInt, ftInt, ftDec, ftInt}
	chk := chunk.NewChunkWithCapacity(fts, 3)

	chk.AppendInt64(0, 0)
	chk.AppendMyDecimal(1, types.NewDecFromInt(-10))
	chk.AppendInt64(2, -1)
	chk.AppendInt64(3, 1)
	chk.AppendInt64(4, 1)
	chk.AppendMyDecimal(5, types.NewDecFromInt(10))
	chk.AppendInt64(6, 1)

	chk.AppendInt64(0, -1)
	chk.AppendMyDecimal(1, types.NewDecFromInt(-5))
	chk.AppendInt64(2, -1)
	chk.AppendInt64(3, 2)
	chk.AppendInt64(4, 1)
	chk.AppendMyDecimal(5, types.NewDecFromInt(5))
	chk.AppendInt64(6, 1)

	chk.AppendInt64(0, 2)
	chk.AppendNull(1)
	chk.AppendInt64(2, 0)
	chk.AppendInt64(3, 3)
	chk.AppendNull(4)
	chk.AppendNull(5)
	chk.AppendNull(6)

	src := newMockSource(sctx, fts, []*chunk.Chunk{chk})

	countStarDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{expression.NewOne()}, false)
	require.NoError(t, err)
	countArg := &expression.Column{Index: 0, RetType: ftInt}
	countDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{countArg}, false)
	require.NoError(t, err)
	sumArg := &expression.Column{Index: 1, RetType: ftDec}
	sumDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncSum, []expression.Expression{sumArg}, false)
	require.NoError(t, err)

	mergeExec := &Exec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
		AggMappings: []Mapping{
			{AggFunc: countStarDesc, ColID: []int{4}, DependencyColID: []int{0}},
			{AggFunc: countDesc, ColID: []int{6}, DependencyColID: []int{2}},
			{AggFunc: sumDesc, ColID: []int{5}, DependencyColID: []int{1, 6}},
		},
		DeltaAggColCount: 3,
		WorkerCnt:        2,
	}
	writer := &collectWriter{}
	mergeExec.Writer = writer

	require.NoError(t, mergeExec.Open(context.Background()))
	outChk := exec.NewFirstChunk(mergeExec)
	require.NoError(t, mergeExec.Next(context.Background(), outChk))
	require.NoError(t, mergeExec.Next(context.Background(), outChk))
	require.NoError(t, mergeExec.Close())

	require.Len(t, writer.results, 1)
	res := writer.results[0]
	require.Len(t, res.RowOps, 3)
	require.Equal(t, RowOpUpdate, res.RowOps[0].Tp)
	require.Equal(t, RowOpDelete, res.RowOps[1].Tp)
	require.Equal(t, RowOpInsert, res.RowOps[2].Tp)

	countStarCol := res.ComputedCols[4]
	require.NotNil(t, countStarCol)
	require.Equal(t, int64(1), countStarCol.GetInt64(0))
	require.Equal(t, int64(0), countStarCol.GetInt64(1))
	require.Equal(t, int64(2), countStarCol.GetInt64(2))

	sumCol := res.ComputedCols[5]
	require.NotNil(t, sumCol)
	require.True(t, sumCol.IsNull(0))
	require.True(t, sumCol.IsNull(1))
	require.True(t, sumCol.IsNull(2))
}

func TestAvgFinalizesFromUpdatedSumAndCounts(t *testing.T) {
	sctx := mock.NewContext()
	sctx.GetSessionVars().ExecutorConcurrency = 2

	// Schema: [0] delta_count(*), [1] delta_sum(b), [2] delta_count(b), [3] group_key,
	// [4] mv_sum(b), [5] mv_count(b), [6] mv_count(*), [7] mv_avg(b).
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	ftSum := types.NewFieldType(mysql.TypeNewDecimal)
	ftSum.SetFlen(41)
	ftSum.SetDecimal(0)
	ftAvg := types.NewFieldType(mysql.TypeNewDecimal)
	ftAvg.SetFlen(20)
	ftAvg.SetDecimal(2)
	fts := []*types.FieldType{ftInt, ftSum, ftInt, ftInt, ftSum, ftInt, ftInt, ftAvg}
	chk := chunk.NewChunkWithCapacity(fts, 2)

	chk.AppendInt64(0, 1)
	chk.AppendMyDecimal(1, types.NewDecFromInt(5))
	chk.AppendInt64(2, 1)
	chk.AppendInt64(3, 1)
	chk.AppendMyDecimal(4, types.NewDecFromInt(10))
	chk.AppendInt64(5, 2)
	chk.AppendInt64(6, 2)
	// Deliberately make the stored AVG stale: the merger must not reconstruct state from it.
	chk.AppendMyDecimal(7, types.NewDecFromInt(123))

	chk.AppendInt64(0, -2)
	chk.AppendMyDecimal(1, types.NewDecFromInt(-10))
	chk.AppendInt64(2, -2)
	chk.AppendInt64(3, 2)
	chk.AppendMyDecimal(4, types.NewDecFromInt(10))
	chk.AppendInt64(5, 2)
	chk.AppendInt64(6, 2)
	chk.AppendMyDecimal(7, types.NewDecFromInt(5))

	src := newMockSource(sctx, fts, []*chunk.Chunk{chk})
	countStarDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{expression.NewOne()}, false)
	require.NoError(t, err)
	countArg := &expression.Column{Index: 2, RetType: ftInt}
	countDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{countArg}, false)
	require.NoError(t, err)
	sumArg := &expression.Column{Index: 1, RetType: ftSum}
	sumDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncSum, []expression.Expression{sumArg}, false)
	require.NoError(t, err)
	avgArg := &expression.Column{Index: 4, RetType: ftSum}
	avgDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncAvg, []expression.Expression{avgArg}, false)
	require.NoError(t, err)

	mergeExec := &Exec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
		AggMappings: []Mapping{
			{AggFunc: countStarDesc, ColID: []int{6}, DependencyColID: []int{0}},
			{AggFunc: countDesc, ColID: []int{5}, DependencyColID: []int{2}},
			{AggFunc: sumDesc, ColID: []int{4}, DependencyColID: []int{1, 5}},
			{AggFunc: avgDesc, ColID: []int{7}, DependencyColID: []int{4, 5, 6}},
		},
		DeltaAggColCount: 3,
		WorkerCnt:        2,
	}
	writer := &collectWriter{}
	mergeExec.Writer = writer

	require.NoError(t, mergeExec.Open(context.Background()))
	outChk := exec.NewFirstChunk(mergeExec)
	require.NoError(t, mergeExec.Next(context.Background(), outChk))
	require.NoError(t, mergeExec.Close())

	require.Len(t, writer.results, 1)
	res := writer.results[0]
	require.Len(t, res.RowOps, 2)
	require.Equal(t, RowOpUpdate, res.RowOps[0].Tp)
	require.Equal(t, RowOpDelete, res.RowOps[1].Tp)
	require.Equal(t, "15", res.ComputedCols[4].GetDecimal(0).String())
	require.Equal(t, int64(3), res.ComputedCols[5].GetInt64(0))
	require.Equal(t, int64(3), res.ComputedCols[6].GetInt64(0))
	require.Equal(t, "5.00", res.ComputedCols[7].GetDecimal(0).String())
	require.True(t, res.ComputedCols[4].IsNull(1))
	require.True(t, res.ComputedCols[7].IsNull(1))

	t.Run("incompatible SUM and AVG types", func(t *testing.T) {
		ftReal := types.NewFieldType(mysql.TypeDouble)
		computed := map[int]int{4: 0, 5: 1, 6: 2}
		childTypes := append([]*types.FieldType(nil), fts...)
		for _, pair := range [][2]*types.FieldType{{ftInt, ftAvg}, {ftReal, ftAvg}, {ftSum, ftReal}} {
			childTypes[4], childTypes[7] = pair[0], pair[1]
			_, err := mergeExec.buildAvgMerger(mergeExec.AggMappings[3], computed, childTypes)
			require.ErrorContains(t, err, "AVG SUM dependency type")
		}
	})

	t.Run("output capacity is checked at row encoding", func(t *testing.T) {
		// Use a target column that cannot hold the computed 5.00.
		narrowAvgType := ftAvg.Clone()
		narrowAvgType.SetFlen(2)
		merger := avgMerger{
			outputCols:            []int{0},
			sumRef:                depRef{source: depFromComputed, idx: 4},
			countExprRef:          depRef{source: depFromComputed, idx: 5},
			countStarRef:          depRef{source: depFromComputed, idx: 6},
			retTp:                 narrowAvgType,
			divPrecisionIncrement: 4,
		}
		input := chunk.NewChunkWithCapacity([]*types.FieldType{narrowAvgType}, 1)
		input.AppendNull(0)
		output := make([]*chunk.Column, 1)
		require.NoError(t, merger.mergeChunk(input, res.ComputedCols, output, nil))
		require.Equal(t, "5.00", output[0].GetDecimal(0).String())

		var datum types.Datum
		chunkRowColDatum(output[0], 0, narrowAvgType, &datum)
		_, err := datum.GetMysqlDecimal().ToBin(datum.Length(), datum.Frac())
		require.ErrorIs(t, err, types.ErrOverflow)
	})
}

func TestAvgFinalizesFromUpdatedRealSumAndCounts(t *testing.T) {
	sctx := mock.NewContext()
	sctx.GetSessionVars().ExecutorConcurrency = 2

	// Schema: [0] delta_count(*), [1] delta_sum(x), [2] delta_count(x), [3] group_key,
	// [4] mv_sum(x), [5] mv_count(x), [6] mv_count(*), [7] mv_avg(x).
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	ftReal := types.NewFieldType(mysql.TypeDouble)
	fts := []*types.FieldType{ftInt, ftReal, ftInt, ftInt, ftReal, ftInt, ftInt, ftReal}
	chk := chunk.NewChunkWithCapacity(fts, 2)

	chk.AppendInt64(0, 1)
	chk.AppendFloat64(1, 4.0)
	chk.AppendInt64(2, 1)
	chk.AppendInt64(3, 1)
	chk.AppendFloat64(4, 6.0)
	chk.AppendInt64(5, 2)
	chk.AppendInt64(6, 2)
	chk.AppendFloat64(7, 99.0)

	chk.AppendInt64(0, -1)
	chk.AppendFloat64(1, -2.0)
	chk.AppendInt64(2, -1)
	chk.AppendInt64(3, 2)
	chk.AppendFloat64(4, 6.0)
	chk.AppendInt64(5, 2)
	chk.AppendInt64(6, 2)
	chk.AppendFloat64(7, 99.0)

	src := newMockSource(sctx, fts, []*chunk.Chunk{chk})
	countStarDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{expression.NewOne()}, false)
	require.NoError(t, err)
	countArg := &expression.Column{Index: 2, RetType: ftInt}
	countDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{countArg}, false)
	require.NoError(t, err)
	sumArg := &expression.Column{Index: 1, RetType: ftReal}
	sumDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncSum, []expression.Expression{sumArg}, false)
	require.NoError(t, err)
	avgArg := &expression.Column{Index: 4, RetType: ftReal}
	avgDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncAvg, []expression.Expression{avgArg}, false)
	require.NoError(t, err)

	mergeExec := &Exec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
		AggMappings: []Mapping{
			{AggFunc: countStarDesc, ColID: []int{6}, DependencyColID: []int{0}},
			{AggFunc: countDesc, ColID: []int{5}, DependencyColID: []int{2}},
			{AggFunc: sumDesc, ColID: []int{4}, DependencyColID: []int{1}},
			{AggFunc: avgDesc, ColID: []int{7}, DependencyColID: []int{4, 5, 6}},
		},
		DeltaAggColCount: 3,
		WorkerCnt:        2,
	}
	writer := &collectWriter{}
	mergeExec.Writer = writer

	require.NoError(t, mergeExec.Open(context.Background()))
	outChk := exec.NewFirstChunk(mergeExec)
	require.NoError(t, mergeExec.Next(context.Background(), outChk))
	require.NoError(t, mergeExec.Close())

	require.Len(t, writer.results, 1)
	res := writer.results[0]
	require.Len(t, res.RowOps, 2)
	require.Equal(t, RowOpUpdate, res.RowOps[0].Tp)
	require.Equal(t, RowOpUpdate, res.RowOps[1].Tp)
	require.InDelta(t, 10.0/3.0, res.ComputedCols[7].GetFloat64(0), 1e-12)
	require.InDelta(t, 4.0, res.ComputedCols[7].GetFloat64(1), 1e-12)
}

func TestCountAndNonNullSumReal(t *testing.T) {
	sctx := mock.NewContext()
	sctx.GetSessionVars().ExecutorConcurrency = 2

	// Schema: [0] delta_count(*), [1] delta_sum(x), [2] group_key, [3] mv_count(*), [4] mv_sum(x).
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	ftReal := types.NewFieldType(mysql.TypeDouble)
	fts := []*types.FieldType{ftInt, ftReal, ftInt, ftInt, ftReal}
	chk := chunk.NewChunkWithCapacity(fts, 3)

	chk.AppendInt64(0, 1)
	chk.AppendFloat64(1, 2.0)
	chk.AppendInt64(2, 1)
	chk.AppendInt64(3, 2)
	chk.AppendFloat64(4, 3.0)

	chk.AppendInt64(0, 1)
	chk.AppendFloat64(1, 1.5)
	chk.AppendInt64(2, 2)
	chk.AppendNull(3)
	chk.AppendNull(4)

	chk.AppendInt64(0, -1)
	chk.AppendFloat64(1, -8.0)
	chk.AppendInt64(2, 3)
	chk.AppendInt64(3, 1)
	chk.AppendFloat64(4, 8.0)

	src := newMockSource(sctx, fts, []*chunk.Chunk{chk})

	countStarDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{expression.NewOne()}, false)
	require.NoError(t, err)
	sumArgTp := types.NewFieldType(mysql.TypeDouble)
	sumArgTp.AddFlag(mysql.NotNullFlag)
	sumArg := &expression.Column{Index: 1, RetType: sumArgTp}
	sumDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncSum, []expression.Expression{sumArg}, false)
	require.NoError(t, err)

	mergeExec := &Exec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
		AggMappings: []Mapping{
			{AggFunc: countStarDesc, ColID: []int{3}, DependencyColID: []int{0}},
			{AggFunc: sumDesc, ColID: []int{4}, DependencyColID: []int{1}},
		},
		DeltaAggColCount: 2,
		WorkerCnt:        2,
	}
	writer := &collectWriter{}
	mergeExec.Writer = writer

	require.NoError(t, mergeExec.Open(context.Background()))
	outChk := exec.NewFirstChunk(mergeExec)
	require.NoError(t, mergeExec.Next(context.Background(), outChk))
	require.NoError(t, mergeExec.Close())

	require.Len(t, writer.results, 1)
	res := writer.results[0]
	require.Len(t, res.RowOps, 3)
	require.Equal(t, RowOpUpdate, res.RowOps[0].Tp)
	require.Equal(t, RowOpInsert, res.RowOps[1].Tp)
	require.Equal(t, RowOpDelete, res.RowOps[2].Tp)
	require.Equal(t, 1, res.UpdateTouchedStride)
	require.Equal(t, 2, res.UpdateTouchedBitCnt)
	require.Equal(t, []uint8{0x3}, res.UpdateTouchedBitmap)

	sumCol := res.ComputedCols[4]
	require.NotNil(t, sumCol)
	require.InDelta(t, 5.0, sumCol.GetFloat64(0), 1e-9)
	require.InDelta(t, 1.5, sumCol.GetFloat64(1), 1e-9)
	require.InDelta(t, 0.0, sumCol.GetFloat64(2), 1e-9)
}

func TestCountAndNonNullSumUnsignedInt(t *testing.T) {
	sctx := mock.NewContext()
	sctx.GetSessionVars().ExecutorConcurrency = 2

	// Schema: [0] delta_count(*), [1] delta_sum(x), [2] mv_count(*), [3] mv_sum(x unsigned).
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	ftUInt := types.NewFieldType(mysql.TypeLonglong)
	ftUInt.AddFlag(mysql.UnsignedFlag)
	fts := []*types.FieldType{ftInt, ftInt, ftInt, ftUInt}
	chk := chunk.NewChunkWithCapacity(fts, 3)

	chk.AppendInt64(0, 0)
	chk.AppendInt64(1, -3)
	chk.AppendInt64(2, 1)
	chk.AppendUint64(3, 10)

	chk.AppendInt64(0, 1)
	chk.AppendInt64(1, 5)
	chk.AppendNull(2)
	chk.AppendNull(3)

	chk.AppendInt64(0, -1)
	chk.AppendInt64(1, -2)
	chk.AppendInt64(2, 1)
	chk.AppendUint64(3, 2)

	src := newMockSource(sctx, fts, []*chunk.Chunk{chk})

	countStarDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{expression.NewOne()}, false)
	require.NoError(t, err)
	sumArgTp := types.NewFieldType(mysql.TypeLonglong)
	sumArgTp.AddFlag(mysql.NotNullFlag)
	sumArg := &expression.Column{Index: 1, RetType: sumArgTp}
	sumDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncSum, []expression.Expression{sumArg}, false)
	require.NoError(t, err)

	mergeExec := &Exec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
		AggMappings: []Mapping{
			{AggFunc: countStarDesc, ColID: []int{2}, DependencyColID: []int{0}},
			{AggFunc: sumDesc, ColID: []int{3}, DependencyColID: []int{1}},
		},
		DeltaAggColCount: 2,
		WorkerCnt:        2,
	}
	writer := &collectWriter{}
	mergeExec.Writer = writer

	require.NoError(t, mergeExec.Open(context.Background()))
	outChk := exec.NewFirstChunk(mergeExec)
	require.NoError(t, mergeExec.Next(context.Background(), outChk))
	require.NoError(t, mergeExec.Close())

	require.Len(t, writer.results, 1)
	res := writer.results[0]
	require.Len(t, res.RowOps, 3)
	require.Equal(t, RowOpUpdate, res.RowOps[0].Tp)
	require.Equal(t, RowOpInsert, res.RowOps[1].Tp)
	require.Equal(t, RowOpDelete, res.RowOps[2].Tp)

	sumCol := res.ComputedCols[3]
	require.NotNil(t, sumCol)
	require.Equal(t, uint64(7), sumCol.GetUint64(0))
	require.Equal(t, uint64(5), sumCol.GetUint64(1))
	require.Equal(t, uint64(0), sumCol.GetUint64(2))
}

func TestCountAndNullableSumUnsignedInt(t *testing.T) {
	sctx := mock.NewContext()
	sctx.GetSessionVars().ExecutorConcurrency = 2

	// Schema: [0] delta_count(*), [1] delta_sum(b), [2] delta_count(b), [3] group_key,
	// [4] mv_count(*), [5] mv_sum(b unsigned), [6] mv_count(b).
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	ftUInt := types.NewFieldType(mysql.TypeLonglong)
	ftUInt.AddFlag(mysql.UnsignedFlag)
	fts := []*types.FieldType{ftInt, ftInt, ftInt, ftInt, ftInt, ftUInt, ftInt}
	chk := chunk.NewChunkWithCapacity(fts, 3)

	chk.AppendInt64(0, 0)
	chk.AppendInt64(1, -3)
	chk.AppendInt64(2, -1)
	chk.AppendInt64(3, 1)
	chk.AppendInt64(4, 1)
	chk.AppendUint64(5, 10)
	chk.AppendInt64(6, 2)

	chk.AppendInt64(0, 0)
	chk.AppendInt64(1, 0)
	chk.AppendInt64(2, -1)
	chk.AppendInt64(3, 2)
	chk.AppendInt64(4, 1)
	chk.AppendUint64(5, 5)
	chk.AppendInt64(6, 1)

	chk.AppendInt64(0, 1)
	chk.AppendInt64(1, 5)
	chk.AppendInt64(2, 2)
	chk.AppendInt64(3, 3)
	chk.AppendNull(4)
	chk.AppendNull(5)
	chk.AppendNull(6)

	src := newMockSource(sctx, fts, []*chunk.Chunk{chk})

	countStarDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{expression.NewOne()}, false)
	require.NoError(t, err)
	countArg := &expression.Column{Index: 0, RetType: ftInt}
	countDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{countArg}, false)
	require.NoError(t, err)
	sumArg := &expression.Column{Index: 1, RetType: ftInt}
	sumDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncSum, []expression.Expression{sumArg}, false)
	require.NoError(t, err)

	mergeExec := &Exec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
		AggMappings: []Mapping{
			{AggFunc: countStarDesc, ColID: []int{4}, DependencyColID: []int{0}},
			{AggFunc: countDesc, ColID: []int{6}, DependencyColID: []int{2}},
			{AggFunc: sumDesc, ColID: []int{5}, DependencyColID: []int{1, 6}},
		},
		DeltaAggColCount: 3,
		WorkerCnt:        2,
	}
	writer := &collectWriter{}
	mergeExec.Writer = writer

	require.NoError(t, mergeExec.Open(context.Background()))
	outChk := exec.NewFirstChunk(mergeExec)
	require.NoError(t, mergeExec.Next(context.Background(), outChk))
	require.NoError(t, mergeExec.Close())

	require.Len(t, writer.results, 1)
	res := writer.results[0]
	require.Len(t, res.RowOps, 3)
	require.Equal(t, RowOpUpdate, res.RowOps[0].Tp)
	require.Equal(t, RowOpUpdate, res.RowOps[1].Tp)
	require.Equal(t, RowOpInsert, res.RowOps[2].Tp)

	sumCol := res.ComputedCols[5]
	require.NotNil(t, sumCol)
	require.Equal(t, uint64(7), sumCol.GetUint64(0))
	require.True(t, sumCol.IsNull(1))
	require.Equal(t, uint64(5), sumCol.GetUint64(2))
}

func TestRejectSumUnsignedDelta(t *testing.T) {
	sctx := mock.NewContext()
	sctx.GetSessionVars().ExecutorConcurrency = 2

	// Schema: [0] delta_count(*), [1] delta_sum(x unsigned), [2] mv_count(*), [3] mv_sum(x signed).
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	ftUInt := types.NewFieldType(mysql.TypeLonglong)
	ftUInt.AddFlag(mysql.UnsignedFlag)
	fts := []*types.FieldType{ftInt, ftUInt, ftInt, ftInt}
	chk := chunk.NewChunkWithCapacity(fts, 1)

	chk.AppendInt64(0, 0)
	chk.AppendUint64(1, 1<<63)
	chk.AppendInt64(2, 1)
	chk.AppendInt64(3, -(1<<63)+1)

	src := newMockSource(sctx, fts, []*chunk.Chunk{chk})

	countStarDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{expression.NewOne()}, false)
	require.NoError(t, err)
	sumArgTp := types.NewFieldType(mysql.TypeLonglong)
	sumArgTp.AddFlag(mysql.NotNullFlag)
	sumArg := &expression.Column{Index: 1, RetType: sumArgTp}
	sumDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncSum, []expression.Expression{sumArg}, false)
	require.NoError(t, err)

	mergeExec := &Exec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
		AggMappings: []Mapping{
			{AggFunc: countStarDesc, ColID: []int{2}, DependencyColID: []int{0}},
			{AggFunc: sumDesc, ColID: []int{3}, DependencyColID: []int{1}},
		},
		DeltaAggColCount: 2,
		WorkerCnt:        2,
	}
	writer := &collectWriter{}
	mergeExec.Writer = writer

	err = mergeExec.Open(context.Background())
	require.Error(t, err)
	require.Contains(t, err.Error(), "requires signed delta dependency")
}

func TestRejectNullableSumCountDependencyFromDelta(t *testing.T) {
	sctx := mock.NewContext()
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	fts := []*types.FieldType{
		ftInt, // [0] delta_count(*)
		ftInt, // [1] delta_sum(x)
		ftInt, // [2] delta_count(x), invalid for nullable SUM dependency.
		ftInt, // [3] mv_count(*)
		ftInt, // [4] mv_sum(x)
		ftInt, // [5] mv_count(x)
	}
	src := newMockSource(sctx, fts, nil)

	countStarDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{expression.NewOne()}, false)
	require.NoError(t, err)
	sumArg := &expression.Column{Index: 1, RetType: ftInt}
	sumDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncSum, []expression.Expression{sumArg}, false)
	require.NoError(t, err)

	mergeExec := &Exec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
		AggMappings: []Mapping{
			{AggFunc: countStarDesc, ColID: []int{3}, DependencyColID: []int{0}},
			{AggFunc: sumDesc, ColID: []int{4}, DependencyColID: []int{1, 2}},
		},
		DeltaAggColCount: 3,
	}
	err = mergeExec.Open(context.Background())
	require.ErrorContains(t, err, "must come from previously computed columns")
}

func TestRejectMinMaxDeltaDependencyFromComputed(t *testing.T) {
	sctx := mock.NewContext()
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	fts := []*types.FieldType{
		ftInt, // [0] delta_count(*)
		ftInt, // [1] delta_min_added(v)
		ftInt, // [2] delta_min_added_cnt(v)
		ftInt, // [3] delta_min_removed(v)
		ftInt, // [4] delta_min_removed_cnt(v)
		ftInt, // [5] group key
		ftInt, // [6] mv_count(*) output of mapping[0]
		ftInt, // [7] mv_min(v)
	}
	src := newMockSource(sctx, fts, nil)

	countStarDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{expression.NewOne()}, false)
	require.NoError(t, err)
	minArgTp := types.NewFieldType(mysql.TypeLonglong)
	minArgTp.AddFlag(mysql.NotNullFlag)
	minArg := &expression.Column{Index: 1, RetType: minArgTp}
	minDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncMin, []expression.Expression{minArg}, false)
	require.NoError(t, err)

	for _, depIdx := range []int{0, 1, 2, 3} {
		deps := []int{1, 2, 3, 4}
		deps[depIdx] = 6 // force dependency to come from computed output col.
		mergeExec := &Exec{
			BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
			AggMappings: []Mapping{
				{AggFunc: countStarDesc, ColID: []int{6}, DependencyColID: []int{0}},
				{
					AggFunc:         minDesc,
					ColID:           []int{7},
					DependencyColID: deps,
					MinMaxRecompute: &MinMaxRecomputeSpec{
						Strategy:            MinMaxRecomputeBatch,
						BatchResultColIdxes: []int{1},
					},
				},
			},
			DeltaAggColCount: 6,
			MinMaxRecompute: &MinMaxRecomputeExec{
				KeyInputColIDs:    []int{5},
				KeyResultColIdxes: []int{0},
				BatchBuilder:      &mockBatchRecomputeBuilder{},
			},
		}
		err = mergeExec.Open(context.Background())
		require.ErrorContains(t, err, "must come from delta aggregation input")
	}
}

func TestRejectSumDeltaDependencyFromComputed(t *testing.T) {
	sctx := mock.NewContext()
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	fts := []*types.FieldType{
		ftInt, // [0] delta_count(*)
		ftInt, // [1] delta_sum(x)
		ftInt, // [2] mv_count(*)
		ftInt, // [3] mv_sum(x)
	}
	src := newMockSource(sctx, fts, nil)

	countStarDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{expression.NewOne()}, false)
	require.NoError(t, err)
	sumArg := &expression.Column{Index: 1, RetType: ftInt}
	sumDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncSum, []expression.Expression{sumArg}, false)
	require.NoError(t, err)

	mergeExec := &Exec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
		AggMappings: []Mapping{
			{AggFunc: countStarDesc, ColID: []int{2}, DependencyColID: []int{0}},
			// Dependency col 2 points to previously computed COUNT output, invalid for SUM delta dependency.
			{AggFunc: sumDesc, ColID: []int{3}, DependencyColID: []int{2}},
		},
		DeltaAggColCount: 2,
	}
	err = mergeExec.Open(context.Background())
	require.ErrorContains(t, err, "SUM mapping delta dependency col 2: must come from delta aggregation input")
}

func TestRejectSumTypeMismatch(t *testing.T) {
	sctx := mock.NewContext()
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	ftReal := types.NewFieldType(mysql.TypeDouble)
	// Schema: [0] delta_count(*), [1] delta_sum(x int), [2] mv_count(*), [3] mv_sum(x real).
	fts := []*types.FieldType{ftInt, ftInt, ftInt, ftReal}
	src := newMockSource(sctx, fts, nil)

	countStarDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{expression.NewOne()}, false)
	require.NoError(t, err)
	sumArg := &expression.Column{Index: 1, RetType: ftInt}
	sumDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncSum, []expression.Expression{sumArg}, false)
	require.NoError(t, err)

	mergeExec := &Exec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
		AggMappings: []Mapping{
			{AggFunc: countStarDesc, ColID: []int{2}, DependencyColID: []int{0}},
			{AggFunc: sumDesc, ColID: []int{3}, DependencyColID: []int{1}},
		},
		DeltaAggColCount: 2,
	}
	err = mergeExec.Open(context.Background())
	require.ErrorContains(t, err, "SUM mapping type mismatch")
}

func TestRejectCountTypeMismatch(t *testing.T) {
	sctx := mock.NewContext()
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	ftReal := types.NewFieldType(mysql.TypeDouble)
	// Schema: [0] delta_count(*) real (invalid), [1] mv_count(*).
	fts := []*types.FieldType{ftReal, ftInt}
	src := newMockSource(sctx, fts, nil)

	countStarDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{expression.NewOne()}, false)
	require.NoError(t, err)

	mergeExec := &Exec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
		AggMappings: []Mapping{
			{AggFunc: countStarDesc, ColID: []int{1}, DependencyColID: []int{0}},
		},
		DeltaAggColCount: 1,
	}
	err = mergeExec.Open(context.Background())
	require.ErrorContains(t, err, "COUNT mapping dependency: eval type must be int")
}

func TestRejectCountUnsignedType(t *testing.T) {
	sctx := mock.NewContext()
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	ftUInt := types.NewFieldType(mysql.TypeLonglong)
	ftUInt.AddFlag(mysql.UnsignedFlag)
	// Schema: [0] delta_count(*) unsigned (invalid), [1] mv_count(*).
	fts := []*types.FieldType{ftUInt, ftInt}
	src := newMockSource(sctx, fts, nil)

	countStarDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{expression.NewOne()}, false)
	require.NoError(t, err)

	mergeExec := &Exec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
		AggMappings: []Mapping{
			{AggFunc: countStarDesc, ColID: []int{1}, DependencyColID: []int{0}},
		},
		DeltaAggColCount: 1,
	}
	err = mergeExec.Open(context.Background())
	require.ErrorContains(t, err, "COUNT mapping dependency: type must be signed integer")
}

func TestRejectCountDependencyFromComputed(t *testing.T) {
	sctx := mock.NewContext()
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	fts := []*types.FieldType{
		ftInt, // [0] delta_count(*)
		ftInt, // [1] delta_count(x)
		ftInt, // [2] mv_count(*)
		ftInt, // [3] mv_count(x)
	}
	src := newMockSource(sctx, fts, nil)

	countStarDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{expression.NewOne()}, false)
	require.NoError(t, err)
	countArg := &expression.Column{Index: 1, RetType: ftInt}
	countExprDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{countArg}, false)
	require.NoError(t, err)

	mergeExec := &Exec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
		AggMappings: []Mapping{
			{AggFunc: countStarDesc, ColID: []int{2}, DependencyColID: []int{0}},
			// Dependency col 2 points to previously computed COUNT(*) output, invalid for COUNT delta dependency.
			{AggFunc: countExprDesc, ColID: []int{3}, DependencyColID: []int{2}},
		},
		DeltaAggColCount: 2,
	}
	err = mergeExec.Open(context.Background())
	require.ErrorContains(t, err, "COUNT mapping dependency col 2: must come from delta aggregation input")
}

func TestRejectMinMaxForStage1(t *testing.T) {
	sctx := mock.NewContext()
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	fts := []*types.FieldType{ftInt, ftInt, ftInt, ftInt}
	src := newMockSource(sctx, fts, nil)

	countStarDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{expression.NewOne()}, false)
	require.NoError(t, err)
	countArg := &expression.Column{Index: 0, RetType: ftInt}
	minDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncMin, []expression.Expression{countArg}, false)
	require.NoError(t, err)

	mergeExec := &Exec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
		AggMappings: []Mapping{
			{AggFunc: countStarDesc, ColID: []int{1}, DependencyColID: []int{0}},
			{AggFunc: minDesc, ColID: []int{2, 3}, DependencyColID: []int{0}},
		},
		DeltaAggColCount: 1,
	}
	err = mergeExec.Open(context.Background())
	require.ErrorContains(t, err, "requires MinMaxRecompute metadata")
}

func TestMinMaxTextValueTypes(t *testing.T) {
	text := types.NewFieldType(mysql.TypeBlob)
	text.SetCharset("utf8mb4")
	text.SetCollate("utf8mb4_bin")
	text.SetFlen(65535)
	medium := text.Clone()
	medium.SetType(mysql.TypeMediumBlob)
	medium.SetFlen(16777215)
	require.NoError(t, validateMinMaxValueTypes(medium, text, text))
	require.Error(t, validateMinMaxValueTypes(text, medium, medium))
	require.Error(t, validateMinMaxValueTypes(medium, text, medium))
	other := text.Clone()
	other.SetCollate("utf8mb4_general_ci")
	require.Error(t, validateMinMaxValueTypes(medium, other, other))
	other = text.Clone()
	other.SetCharset("utf8")
	other.SetCollate("utf8_bin")
	require.Error(t, validateMinMaxValueTypes(medium, other, other))
	other = text.Clone()
	other.SetFlen(100)
	require.Error(t, validateMinMaxValueTypes(medium, other, other))
	medium.SetCharset("binary")
	medium.SetCollate("binary")
	text.SetCharset("binary")
	text.SetCollate("binary")
	require.Error(t, validateMinMaxValueTypes(medium, text, text))
}

func TestMinMaxStringCollation(t *testing.T) {
	for _, field := range []struct {
		collation   string
		replacement string
	}{
		{collation: "utf8mb4_general_ci", replacement: "A"},
		{collation: "utf8mb4_bin", replacement: "a "},
		{collation: "utf8mb4_0900_bin", replacement: "a"},
		{collation: "binary", replacement: "a"},
	} {
		t.Run(field.collation, func(t *testing.T) {
			for _, aggName := range []string{ast.AggFuncMin, ast.AggFuncMax} {
				t.Run(aggName, func(t *testing.T) {
					sctx := mock.NewContext()
					ft := types.NewFieldType(mysql.TypeVarString)
					ft.SetCharset("utf8mb4")
					ft.SetCollate(field.collation)
					if field.collation == "binary" {
						ft.SetCharset("binary")
					}
					ftInt := types.NewFieldType(mysql.TypeLonglong)
					fts := []*types.FieldType{ft, ftInt, ft, ftInt, ft, ftInt}
					better, worse := "0", "z"
					if aggName == ast.AggFuncMax {
						better, worse = worse, better
					}
					rows := []struct {
						old, added, removed         string
						addedCnt, removedCnt, count int64
						want                        string
						recompute                   bool
						binaryFast                  bool
					}{
						// Equal and add-dominant counts cannot prove the old bytes still exist.
						{old: "a", added: field.replacement, removed: "a", addedCnt: 1, removedCnt: 1, count: 1, want: "a", recompute: true, binaryFast: true},
						{old: "a", added: field.replacement, removed: "a", addedCnt: 2, removedCnt: 1, count: 2, want: "a", recompute: true, binaryFast: true},
						{old: "a", added: field.replacement, removed: "a", addedCnt: 1, removedCnt: 2, count: 1, recompute: true},
						// Positive net counts also cannot prove the added representative still exists.
						{old: worse, added: "a", removed: "a", addedCnt: 2, removedCnt: 1, count: 2, want: "a", recompute: true, binaryFast: true},
						{added: "a", removed: "a", addedCnt: 2, removedCnt: 1, count: 1, want: "a", recompute: true, binaryFast: true},
						// Without deletions, a better addition remains safe to use directly.
						{old: worse, added: field.replacement, addedCnt: 1, count: 2, want: field.replacement},
						// A strictly better surviving addition can still take the fast path.
						{old: "a", added: better, removed: "a", addedCnt: 1, removedCnt: 1, count: 1, want: better},
						// The better candidate was also deleted, so it cannot replace the old value.
						{old: "a", added: better, removed: better, addedCnt: 1, removedCnt: 1, count: 1, recompute: true},
						{old: "a", added: worse, removed: worse, addedCnt: 1, removedCnt: 1, count: 1, want: "a"},
						{old: "a", added: field.replacement, addedCnt: 1, count: 2, want: "a"},
						{old: "a", removed: "a", removedCnt: 1}, // The group was deleted.
						{count: 1},                              // The group contains only NULL values.
						{added: field.replacement, addedCnt: 1, count: 1, want: field.replacement},
					}
					input := chunk.NewChunkWithCapacity(fts, len(rows))
					var recomputeRows []int
					for rowIdx, row := range rows {
						for i, value := range []string{row.added, row.removed, row.old} {
							if value == "" {
								input.AppendNull(2 * i)
							} else {
								input.AppendString(2*i, value)
							}
						}
						input.AppendInt64(1, row.addedCnt)
						input.AppendInt64(3, row.removedCnt)
						input.AppendInt64(5, row.count)
						if row.recompute && !(field.collation == "binary" && row.binaryFast) {
							recomputeRows = append(recomputeRows, rowIdx)
						}
					}
					desc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), aggName,
						[]expression.Expression{&expression.Column{Index: 0, RetType: ft}}, false)
					require.NoError(t, err)
					e := &Exec{
						BaseExecutor:     exec.NewBaseExecutor(sctx, nil, 0),
						AggMappings:      []Mapping{{ColID: []int{5}}},
						DeltaAggColCount: 4,
					}
					merger, err := e.buildMinMaxMerger(0, Mapping{
						AggFunc: desc, ColID: []int{4}, DependencyColID: []int{0, 1, 2, 3},
					}, map[int]int{5: 0}, fts)
					require.NoError(t, err)
					workerData := &mergeWorkerData{minMaxMappingIdxToRows: make([][]int, 1)}
					output := make([]*chunk.Column, 1)
					require.NoError(t, merger.mergeChunk(input, []*chunk.Column{input.Column(5)}, output, workerData))
					require.Equal(t, recomputeRows, workerData.minMaxMappingIdxToRows[0])
					for rowIdx, row := range rows {
						if output[0].IsNull(rowIdx) {
							require.True(t, row.want == "" || (row.recompute && field.collation != "binary"), "row %d", rowIdx)
						} else {
							require.Equal(t, row.want, output[0].GetString(rowIdx), "row %d", rowIdx)
						}
					}
				})
			}
		})
	}
}

func TestMinMaxBitMerge(t *testing.T) {
	for _, field := range []struct {
		name      string
		flen      int
		low, high uint64
	}{
		{name: "bit1", flen: 1, low: 0, high: 1},
		{name: "bit8", flen: 8, low: 127, high: 128},
		{name: "bit16", flen: 16, low: 255, high: 256},
		{name: "bit64", flen: 64, low: math.MaxInt64, high: 1 << 63},
	} {
		t.Run(field.name, func(t *testing.T) {
			for _, aggName := range []string{ast.AggFuncMin, ast.AggFuncMax} {
				t.Run(aggName, func(t *testing.T) {
					sctx := mock.NewContext()
					ftBit := types.NewFieldType(mysql.TypeBit)
					ftBit.SetFlen(field.flen)
					ftBit.SetCollate("binary")
					ftBit.AddFlag(mysql.UnsignedFlag)
					ftInt := types.NewFieldType(mysql.TypeLonglong)
					fts := []*types.FieldType{ftBit, ftInt, ftBit, ftInt, ftBit, ftInt}
					byteSize := (field.flen + 7) / 8
					low := types.NewBinaryLiteralFromUint(field.low, byteSize)
					high := types.NewBinaryLiteralFromUint(field.high, byteSize)
					maxValue := types.NewBinaryLiteralFromUint(math.MaxUint64>>(64-field.flen), byteSize)
					rows := []struct {
						old, added, removed []byte
						count               int64
					}{
						{old: low, added: high, count: 2},
						{old: high, added: low, count: 2},
						{added: high, count: 1},
						{old: high, removed: high, count: 1}, // Recompute the removed extremum.
						{count: 1},                           // An all-NULL group.
						{old: low},                           // A deleted group.
						{old: low, count: 2},
						{old: high, added: maxValue, count: 2},
					}
					input := chunk.NewChunkWithCapacity(fts, len(rows))
					for _, row := range rows {
						for i, value := range [][]byte{row.added, row.removed, row.old} {
							if value == nil {
								input.AppendNull(2 * i)
								if i < 2 {
									input.AppendInt64(2*i+1, 0)
								}
							} else {
								input.AppendBytes(2*i, value)
								if i < 2 {
									input.AppendInt64(2*i+1, 1)
								}
							}
						}
						input.AppendInt64(5, row.count)
					}
					desc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), aggName,
						[]expression.Expression{&expression.Column{Index: 0, RetType: ftBit}}, false)
					require.NoError(t, err)
					e := &Exec{
						BaseExecutor:     exec.NewBaseExecutor(sctx, nil, 0),
						AggMappings:      []Mapping{{ColID: []int{5}}},
						DeltaAggColCount: 4,
					}
					merger, err := e.buildMinMaxMerger(0, Mapping{
						AggFunc: desc, ColID: []int{4}, DependencyColID: []int{0, 1, 2, 3},
					}, map[int]int{5: 0}, fts)
					require.NoError(t, err)
					workerData := &mergeWorkerData{minMaxMappingIdxToRows: make([][]int, 1)}
					output := make([]*chunk.Column, 1)
					require.NotPanics(t, func() {
						require.NoError(t, merger.mergeChunk(input, []*chunk.Column{input.Column(5)}, output, workerData))
					})
					require.Equal(t, []int{3}, workerData.minMaxMappingIdxToRows[0])
					want := [][]byte{low, low, high, nil, nil, nil, low, high}
					if aggName == ast.AggFuncMax {
						want[0], want[1], want[7] = high, high, maxValue
					}
					for rowIdx, value := range want {
						var datum types.Datum
						chunkRowColDatum(output[0], rowIdx, ftBit, &datum)
						if value == nil {
							require.True(t, datum.IsNull(), "row %d", rowIdx)
						} else {
							require.Equal(t, value, datum.GetBytes(), "row %d", rowIdx)
						}
					}
				})
			}
		})
	}
}

func TestMaxFastPathAndSingleRowRecompute(t *testing.T) {
	sctx := mock.NewContext()
	sctx.GetSessionVars().ExecutorConcurrency = 1

	// Schema:
	// [0] delta_count(*), [1] delta_max_added(v), [2] delta_max_added_cnt(v),
	// [3] delta_max_removed(v), [4] delta_max_removed_cnt(v), [5] group_key,
	// [6] mv_count(*), [7] mv_max(v).
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	fts := []*types.FieldType{ftInt, ftInt, ftInt, ftInt, ftInt, ftInt, ftInt, ftInt}
	chk := chunk.NewChunkWithCapacity(fts, 3)

	// row0: fast update max 10 -> 12
	chk.AppendInt64(0, 0)
	chk.AppendInt64(1, 12)
	chk.AppendInt64(2, 1)
	chk.AppendNull(3)
	chk.AppendInt64(4, 0)
	chk.AppendInt64(5, 1)
	chk.AppendInt64(6, 3)
	chk.AppendInt64(7, 10)

	// row1: fallback (remove old max 10), single-row recompute returns 9
	chk.AppendInt64(0, 0)
	chk.AppendNull(1)
	chk.AppendInt64(2, 0)
	chk.AppendInt64(3, 10)
	chk.AppendInt64(4, 1)
	chk.AppendInt64(5, 2)
	chk.AppendInt64(6, 3)
	chk.AppendInt64(7, 10)

	// row2: no change
	chk.AppendInt64(0, 0)
	chk.AppendNull(1)
	chk.AppendInt64(2, 0)
	chk.AppendNull(3)
	chk.AppendInt64(4, 0)
	chk.AppendInt64(5, 3)
	chk.AppendInt64(6, 3)
	chk.AppendInt64(7, 5)

	src := newMockSource(sctx, fts, []*chunk.Chunk{chk})
	countStarDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{expression.NewOne()}, false)
	require.NoError(t, err)
	maxArgTp := types.NewFieldType(mysql.TypeLonglong)
	maxArgTp.AddFlag(mysql.NotNullFlag)
	maxArg := &expression.Column{Index: 1, RetType: maxArgTp}
	maxDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncMax, []expression.Expression{maxArg}, false)
	require.NoError(t, err)

	keyDatum := new(types.Datum)
	keyCol := &expression.CorrelatedColumn{
		Column: expression.Column{Index: 0, RetType: ftInt},
		Data:   keyDatum,
	}
	recomputeExec := &mockSingleRowRecomputeExec{
		BaseExecutor: exec.NewBaseExecutor(
			sctx,
			expression.NewSchema(&expression.Column{Index: 0, RetType: ftInt}),
			0,
		),
		keyCols: []*expression.CorrelatedColumn{keyCol},
		values: map[int64]int64{
			2: 9,
		},
	}

	mergeExec := &Exec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
		AggMappings: []Mapping{
			{AggFunc: countStarDesc, ColID: []int{6}, DependencyColID: []int{0}},
			{
				AggFunc:         maxDesc,
				ColID:           []int{7},
				DependencyColID: []int{1, 2, 3, 4},
				MinMaxRecompute: &MinMaxRecomputeSpec{
					Strategy: MinMaxRecomputeSingleRow,
					SingleRow: &MinMaxRecomputeSingleRowExec{
						Workers: []MinMaxRecomputeSingleRowWorker{
							{
								KeyCols: []*expression.CorrelatedColumn{keyCol},
								Exec:    recomputeExec,
							},
						},
					},
				},
			},
		},
		DeltaAggColCount: 6,
		WorkerCnt:        1,
		MinMaxRecompute: &MinMaxRecomputeExec{
			KeyInputColIDs:    []int{5},
			KeyResultColIdxes: []int{0},
		},
	}
	writer := &collectWriter{}
	mergeExec.Writer = writer

	require.NoError(t, mergeExec.Open(context.Background()))
	outChk := exec.NewFirstChunk(mergeExec)
	require.NoError(t, mergeExec.Next(context.Background(), outChk))
	require.NoError(t, mergeExec.Close())

	require.Len(t, writer.results, 1)
	res := writer.results[0]
	require.Len(t, res.RowOps, 3)
	require.Equal(t, RowOpUpdate, res.RowOps[0].Tp)
	require.Equal(t, RowOpUpdate, res.RowOps[1].Tp)
	require.Equal(t, RowOpUpdate, res.RowOps[2].Tp)

	maxCol := res.ComputedCols[7]
	require.NotNil(t, maxCol)
	require.Equal(t, int64(12), maxCol.GetInt64(0))
	require.Equal(t, int64(9), maxCol.GetInt64(1))
	require.Equal(t, int64(5), maxCol.GetInt64(2))
}

func TestRejectMaxSingleRowRecomputeMultipleRows(t *testing.T) {
	sctx := mock.NewContext()
	sctx.GetSessionVars().ExecutorConcurrency = 1

	// Schema:
	// [0] delta_count(*), [1] delta_max_added(v), [2] delta_max_added_cnt(v),
	// [3] delta_max_removed(v), [4] delta_max_removed_cnt(v), [5] group_key,
	// [6] mv_count(*), [7] mv_max(v).
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	fts := []*types.FieldType{ftInt, ftInt, ftInt, ftInt, ftInt, ftInt, ftInt, ftInt}
	chk := chunk.NewChunkWithCapacity(fts, 1)

	// Force fallback recompute for key=1.
	chk.AppendInt64(0, 0)
	chk.AppendNull(1)
	chk.AppendInt64(2, 0)
	chk.AppendInt64(3, 10)
	chk.AppendInt64(4, 1)
	chk.AppendInt64(5, 1)
	chk.AppendInt64(6, 3)
	chk.AppendInt64(7, 10)

	src := newMockSource(sctx, fts, []*chunk.Chunk{chk})
	countStarDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{expression.NewOne()}, false)
	require.NoError(t, err)
	maxArgTp := types.NewFieldType(mysql.TypeLonglong)
	maxArgTp.AddFlag(mysql.NotNullFlag)
	maxArg := &expression.Column{Index: 1, RetType: maxArgTp}
	maxDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncMax, []expression.Expression{maxArg}, false)
	require.NoError(t, err)

	keyDatum := new(types.Datum)
	keyCol := &expression.CorrelatedColumn{
		Column: expression.Column{Index: 0, RetType: ftInt},
		Data:   keyDatum,
	}
	recomputeExec := &mockSingleRowRecomputeExecMulti{
		BaseExecutor: exec.NewBaseExecutor(
			sctx,
			expression.NewSchema(&expression.Column{Index: 0, RetType: ftInt}),
			0,
		),
		keyCols: []*expression.CorrelatedColumn{keyCol},
		values: map[int64][]int64{
			1: {9, 8},
		},
	}

	mergeExec := &Exec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
		AggMappings: []Mapping{
			{AggFunc: countStarDesc, ColID: []int{6}, DependencyColID: []int{0}},
			{
				AggFunc:         maxDesc,
				ColID:           []int{7},
				DependencyColID: []int{1, 2, 3, 4},
				MinMaxRecompute: &MinMaxRecomputeSpec{
					Strategy: MinMaxRecomputeSingleRow,
					SingleRow: &MinMaxRecomputeSingleRowExec{
						Workers: []MinMaxRecomputeSingleRowWorker{
							{
								KeyCols: []*expression.CorrelatedColumn{keyCol},
								Exec:    recomputeExec,
							},
						},
					},
				},
			},
		},
		DeltaAggColCount: 6,
		WorkerCnt:        1,
		MinMaxRecompute: &MinMaxRecomputeExec{
			KeyInputColIDs:    []int{5},
			KeyResultColIdxes: []int{0},
		},
	}
	writer := &collectWriter{}
	mergeExec.Writer = writer

	require.NoError(t, mergeExec.Open(context.Background()))
	outChk := exec.NewFirstChunk(mergeExec)
	err = mergeExec.Next(context.Background(), outChk)
	require.ErrorContains(t, err, "returns more than one row")
	require.NoError(t, mergeExec.Close())
}

func TestMaxBatchRecompute(t *testing.T) {
	sctx := mock.NewContext()
	sctx.GetSessionVars().ExecutorConcurrency = 1

	// Schema:
	// [0] delta_count(*), [1] delta_max_added(v), [2] delta_max_added_cnt(v),
	// [3] delta_max_removed(v), [4] delta_max_removed_cnt(v), [5] group_key,
	// [6] mv_count(*), [7] mv_max(v).
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	fts := []*types.FieldType{ftInt, ftInt, ftInt, ftInt, ftInt, ftInt, ftInt, ftInt}
	chk := chunk.NewChunkWithCapacity(fts, 2)

	// row0: fallback, batch recompute returns 8
	chk.AppendInt64(0, 0)
	chk.AppendNull(1)
	chk.AppendInt64(2, 0)
	chk.AppendInt64(3, 10)
	chk.AppendInt64(4, 1)
	chk.AppendInt64(5, 1)
	chk.AppendInt64(6, 3)
	chk.AppendInt64(7, 10)

	// row1: fast update max 10 -> 12
	chk.AppendInt64(0, 0)
	chk.AppendInt64(1, 12)
	chk.AppendInt64(2, 1)
	chk.AppendNull(3)
	chk.AppendInt64(4, 0)
	chk.AppendInt64(5, 2)
	chk.AppendInt64(6, 3)
	chk.AppendInt64(7, 10)

	src := newMockSource(sctx, fts, []*chunk.Chunk{chk})
	countStarDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{expression.NewOne()}, false)
	require.NoError(t, err)
	maxArgTp := types.NewFieldType(mysql.TypeLonglong)
	maxArgTp.AddFlag(mysql.NotNullFlag)
	maxArg := &expression.Column{Index: 1, RetType: maxArgTp}
	maxDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncMax, []expression.Expression{maxArg}, false)
	require.NoError(t, err)

	batchBuilder := &mockBatchRecomputeBuilder{
		sctx:  sctx,
		retTp: []*types.FieldType{ftInt, ftInt},
		values: map[int64]int64{
			1: 8,
			2: 12,
		},
	}
	mergeExec := &Exec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
		AggMappings: []Mapping{
			{AggFunc: countStarDesc, ColID: []int{6}, DependencyColID: []int{0}},
			{
				AggFunc:         maxDesc,
				ColID:           []int{7},
				DependencyColID: []int{1, 2, 3, 4},
				MinMaxRecompute: &MinMaxRecomputeSpec{
					Strategy:            MinMaxRecomputeBatch,
					BatchResultColIdxes: []int{1},
				},
			},
		},
		DeltaAggColCount: 6,
		WorkerCnt:        1,
		MinMaxRecompute: &MinMaxRecomputeExec{
			KeyInputColIDs:    []int{5},
			KeyResultColIdxes: []int{0},
			BatchBuilder:      batchBuilder,
		},
	}
	writer := &collectWriter{}
	mergeExec.Writer = writer

	require.NoError(t, mergeExec.Open(context.Background()))
	outChk := exec.NewFirstChunk(mergeExec)
	require.NoError(t, mergeExec.Next(context.Background(), outChk))
	require.NoError(t, mergeExec.Close())

	require.Len(t, writer.results, 1)
	res := writer.results[0]
	require.Len(t, res.RowOps, 2)
	require.Equal(t, RowOpUpdate, res.RowOps[0].Tp)
	require.Equal(t, RowOpUpdate, res.RowOps[1].Tp)

	maxCol := res.ComputedCols[7]
	require.NotNil(t, maxCol)
	require.Equal(t, int64(8), maxCol.GetInt64(0))
	require.Equal(t, int64(12), maxCol.GetInt64(1))
}

func TestMaxBatchRecomputeWithOutOfOrderResultRows(t *testing.T) {
	sctx := mock.NewContext()
	sctx.GetSessionVars().ExecutorConcurrency = 1

	// Schema:
	// [0] delta_count(*), [1] delta_max_added(v), [2] delta_max_added_cnt(v),
	// [3] delta_max_removed(v), [4] delta_max_removed_cnt(v), [5] group_key,
	// [6] mv_count(*), [7] mv_max(v).
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	fts := []*types.FieldType{ftInt, ftInt, ftInt, ftInt, ftInt, ftInt, ftInt, ftInt}
	chk := chunk.NewChunkWithCapacity(fts, 2)

	// row0: fallback, batch recompute returns 8.
	chk.AppendInt64(0, 0)
	chk.AppendNull(1)
	chk.AppendInt64(2, 0)
	chk.AppendInt64(3, 10)
	chk.AppendInt64(4, 1)
	chk.AppendInt64(5, 1)
	chk.AppendInt64(6, 3)
	chk.AppendInt64(7, 10)

	// row1: fallback, batch recompute returns 15.
	chk.AppendInt64(0, 0)
	chk.AppendNull(1)
	chk.AppendInt64(2, 0)
	chk.AppendInt64(3, 20)
	chk.AppendInt64(4, 1)
	chk.AppendInt64(5, 2)
	chk.AppendInt64(6, 4)
	chk.AppendInt64(7, 20)

	src := newMockSource(sctx, fts, []*chunk.Chunk{chk})
	countStarDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{expression.NewOne()}, false)
	require.NoError(t, err)
	maxArgTp := types.NewFieldType(mysql.TypeLonglong)
	maxArgTp.AddFlag(mysql.NotNullFlag)
	maxArg := &expression.Column{Index: 1, RetType: maxArgTp}
	maxDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncMax, []expression.Expression{maxArg}, false)
	require.NoError(t, err)

	// Return rows in reverse key order to verify batch result order does not affect overrides.
	batchBuilder := &mockBatchRecomputeBuilder{
		sctx:          sctx,
		retTp:         []*types.FieldType{ftInt, ftInt},
		reverseOutput: true,
		values: map[int64]int64{
			1: 8,
			2: 15,
		},
	}
	mergeExec := &Exec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
		AggMappings: []Mapping{
			{AggFunc: countStarDesc, ColID: []int{6}, DependencyColID: []int{0}},
			{
				AggFunc:         maxDesc,
				ColID:           []int{7},
				DependencyColID: []int{1, 2, 3, 4},
				MinMaxRecompute: &MinMaxRecomputeSpec{
					Strategy:            MinMaxRecomputeBatch,
					BatchResultColIdxes: []int{1},
				},
			},
		},
		DeltaAggColCount: 6,
		WorkerCnt:        1,
		MinMaxRecompute: &MinMaxRecomputeExec{
			KeyInputColIDs:    []int{5},
			KeyResultColIdxes: []int{0},
			BatchBuilder:      batchBuilder,
		},
	}
	writer := &collectWriter{}
	mergeExec.Writer = writer

	require.NoError(t, mergeExec.Open(context.Background()))
	outChk := exec.NewFirstChunk(mergeExec)
	require.NoError(t, mergeExec.Next(context.Background(), outChk))
	require.NoError(t, mergeExec.Close())

	require.Len(t, writer.results, 1)
	res := writer.results[0]
	require.Len(t, res.RowOps, 2)
	require.Equal(t, RowOpUpdate, res.RowOps[0].Tp)
	require.Equal(t, RowOpUpdate, res.RowOps[1].Tp)

	maxCol := res.ComputedCols[7]
	require.NotNil(t, maxCol)
	require.Equal(t, int64(8), maxCol.GetInt64(0))
	require.Equal(t, int64(15), maxCol.GetInt64(1))
}

func TestRejectMaxBatchRecomputeUnexpectedKey(t *testing.T) {
	sctx := mock.NewContext()
	sctx.GetSessionVars().ExecutorConcurrency = 1

	ftInt := types.NewFieldType(mysql.TypeLonglong)
	fts := []*types.FieldType{ftInt, ftInt, ftInt, ftInt, ftInt, ftInt, ftInt, ftInt}
	chk := chunk.NewChunkWithCapacity(fts, 1)

	chk.AppendInt64(0, 0)
	chk.AppendNull(1)
	chk.AppendInt64(2, 0)
	chk.AppendInt64(3, 10)
	chk.AppendInt64(4, 1)
	chk.AppendInt64(5, 1)
	chk.AppendInt64(6, 3)
	chk.AppendInt64(7, 10)

	src := newMockSource(sctx, fts, []*chunk.Chunk{chk})
	countStarDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{expression.NewOne()}, false)
	require.NoError(t, err)
	maxArgTp := types.NewFieldType(mysql.TypeLonglong)
	maxArgTp.AddFlag(mysql.NotNullFlag)
	maxArg := &expression.Column{Index: 1, RetType: maxArgTp}
	maxDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncMax, []expression.Expression{maxArg}, false)
	require.NoError(t, err)

	batchBuilder := &mockBatchRecomputeBuilder{
		sctx:  sctx,
		retTp: []*types.FieldType{ftInt, ftInt},
		values: map[int64]int64{
			1: 8,
		},
		extraRows: [][2]int64{{999, 1}},
	}
	mergeExec := &Exec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
		AggMappings: []Mapping{
			{AggFunc: countStarDesc, ColID: []int{6}, DependencyColID: []int{0}},
			{
				AggFunc:         maxDesc,
				ColID:           []int{7},
				DependencyColID: []int{1, 2, 3, 4},
				MinMaxRecompute: &MinMaxRecomputeSpec{
					Strategy:            MinMaxRecomputeBatch,
					BatchResultColIdxes: []int{1},
				},
			},
		},
		DeltaAggColCount: 6,
		WorkerCnt:        1,
		MinMaxRecompute: &MinMaxRecomputeExec{
			KeyInputColIDs:    []int{5},
			KeyResultColIdxes: []int{0},
			BatchBuilder:      batchBuilder,
		},
	}
	writer := &collectWriter{}
	mergeExec.Writer = writer

	require.NoError(t, mergeExec.Open(context.Background()))
	outChk := exec.NewFirstChunk(mergeExec)
	err = mergeExec.Next(context.Background(), outChk)
	require.ErrorContains(t, err, "returns a key outside lookup set")
	require.NoError(t, mergeExec.Close())
}

func TestRejectMaxBatchRecomputeKeyTypeMismatch(t *testing.T) {
	sctx := mock.NewContext()
	sctx.GetSessionVars().ExecutorConcurrency = 1

	// Schema:
	// [0] delta_count(*), [1] delta_max_added(v), [2] delta_max_added_cnt(v),
	// [3] delta_max_removed(v), [4] delta_max_removed_cnt(v), [5] group_key,
	// [6] mv_count(*), [7] mv_max(v).
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	ftReal := types.NewFieldType(mysql.TypeDouble)
	fts := []*types.FieldType{ftInt, ftInt, ftInt, ftInt, ftInt, ftInt, ftInt, ftInt}
	chk := chunk.NewChunkWithCapacity(fts, 1)

	// fallback path, must trigger batch recompute.
	chk.AppendInt64(0, 0)
	chk.AppendNull(1)
	chk.AppendInt64(2, 0)
	chk.AppendInt64(3, 10)
	chk.AppendInt64(4, 1)
	chk.AppendInt64(5, 1)
	chk.AppendInt64(6, 3)
	chk.AppendInt64(7, 10)

	src := newMockSource(sctx, fts, []*chunk.Chunk{chk})
	countStarDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{expression.NewOne()}, false)
	require.NoError(t, err)
	maxArgTp := types.NewFieldType(mysql.TypeLonglong)
	maxArgTp.AddFlag(mysql.NotNullFlag)
	maxArg := &expression.Column{Index: 1, RetType: maxArgTp}
	maxDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncMax, []expression.Expression{maxArg}, false)
	require.NoError(t, err)

	// key type mismatch: batch result key type is DOUBLE, input key type is BIGINT.
	batchBuilder := &mockBatchRecomputeBuilder{
		sctx:  sctx,
		retTp: []*types.FieldType{ftReal, ftInt},
		values: map[int64]int64{
			1: 8,
		},
	}
	mergeExec := &Exec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
		AggMappings: []Mapping{
			{AggFunc: countStarDesc, ColID: []int{6}, DependencyColID: []int{0}},
			{
				AggFunc:         maxDesc,
				ColID:           []int{7},
				DependencyColID: []int{1, 2, 3, 4},
				MinMaxRecompute: &MinMaxRecomputeSpec{
					Strategy:            MinMaxRecomputeBatch,
					BatchResultColIdxes: []int{1},
				},
			},
		},
		DeltaAggColCount: 6,
		WorkerCnt:        1,
		MinMaxRecompute: &MinMaxRecomputeExec{
			KeyInputColIDs:    []int{5},
			KeyResultColIdxes: []int{0},
			BatchBuilder:      batchBuilder,
		},
	}
	writer := &collectWriter{}
	mergeExec.Writer = writer

	require.NoError(t, mergeExec.Open(context.Background()))
	outChk := exec.NewFirstChunk(mergeExec)
	err = mergeExec.Next(context.Background(), outChk)
	require.ErrorContains(t, err, "min/max batch key type mismatch")
	require.NoError(t, mergeExec.Close())
}

func TestRejectMaxBatchRecomputeResultTypeMismatch(t *testing.T) {
	sctx := mock.NewContext()
	sctx.GetSessionVars().ExecutorConcurrency = 1

	// Schema:
	// [0] delta_count(*), [1] delta_max_added(v), [2] delta_max_added_cnt(v),
	// [3] delta_max_removed(v), [4] delta_max_removed_cnt(v), [5] group_key,
	// [6] mv_count(*), [7] mv_max(v).
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	ftReal := types.NewFieldType(mysql.TypeDouble)
	fts := []*types.FieldType{ftInt, ftInt, ftInt, ftInt, ftInt, ftInt, ftInt, ftInt}
	chk := chunk.NewChunkWithCapacity(fts, 1)

	// fallback path, must trigger batch recompute.
	chk.AppendInt64(0, 0)
	chk.AppendNull(1)
	chk.AppendInt64(2, 0)
	chk.AppendInt64(3, 10)
	chk.AppendInt64(4, 1)
	chk.AppendInt64(5, 1)
	chk.AppendInt64(6, 3)
	chk.AppendInt64(7, 10)

	src := newMockSource(sctx, fts, []*chunk.Chunk{chk})
	countStarDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{expression.NewOne()}, false)
	require.NoError(t, err)
	maxArgTp := types.NewFieldType(mysql.TypeLonglong)
	maxArgTp.AddFlag(mysql.NotNullFlag)
	maxArg := &expression.Column{Index: 1, RetType: maxArgTp}
	maxDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncMax, []expression.Expression{maxArg}, false)
	require.NoError(t, err)

	// result type mismatch: output max(v) is BIGINT, but batch result col is DOUBLE.
	batchBuilder := &mockBatchRecomputeBuilder{
		sctx:  sctx,
		retTp: []*types.FieldType{ftInt, ftReal},
		values: map[int64]int64{
			1: 8,
		},
	}
	mergeExec := &Exec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
		AggMappings: []Mapping{
			{AggFunc: countStarDesc, ColID: []int{6}, DependencyColID: []int{0}},
			{
				AggFunc:         maxDesc,
				ColID:           []int{7},
				DependencyColID: []int{1, 2, 3, 4},
				MinMaxRecompute: &MinMaxRecomputeSpec{
					Strategy:            MinMaxRecomputeBatch,
					BatchResultColIdxes: []int{1},
				},
			},
		},
		DeltaAggColCount: 6,
		WorkerCnt:        1,
		MinMaxRecompute: &MinMaxRecomputeExec{
			KeyInputColIDs:    []int{5},
			KeyResultColIdxes: []int{0},
			BatchBuilder:      batchBuilder,
		},
	}
	writer := &collectWriter{}
	mergeExec.Writer = writer

	require.NoError(t, mergeExec.Open(context.Background()))
	outChk := exec.NewFirstChunk(mergeExec)
	err = mergeExec.Next(context.Background(), outChk)
	require.ErrorContains(t, err, "min/max batch result type mismatch")
	require.NoError(t, mergeExec.Close())
}

func TestMinMaxFallbackToCountStarWithoutFinalCountDependency(t *testing.T) {
	sctx := mock.NewContext()
	sctx.GetSessionVars().ExecutorConcurrency = 1

	// Schema:
	// [0] delta_count(*), [1] delta_max_added(v), [2] delta_max_added_cnt(v),
	// [3] delta_max_removed(v), [4] delta_max_removed_cnt(v), [5] group_key,
	// [6] mv_count(*), [7] mv_max(v).
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	fts := []*types.FieldType{ftInt, ftInt, ftInt, ftInt, ftInt, ftInt, ftInt, ftInt}
	chk := chunk.NewChunkWithCapacity(fts, 1)

	// Delete all rows in this group. MAX should short-circuit to NULL using fallback COUNT(*),
	// and must not trigger recompute.
	chk.AppendInt64(0, -3)
	chk.AppendNull(1)
	chk.AppendInt64(2, 0)
	chk.AppendInt64(3, 10)
	chk.AppendInt64(4, 1)
	chk.AppendInt64(5, 1)
	chk.AppendInt64(6, 3)
	chk.AppendInt64(7, 10)

	src := newMockSource(sctx, fts, []*chunk.Chunk{chk})
	countStarDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{expression.NewOne()}, false)
	require.NoError(t, err)
	maxArgTp := types.NewFieldType(mysql.TypeLonglong)
	maxArgTp.AddFlag(mysql.NotNullFlag)
	maxArg := &expression.Column{Index: 1, RetType: maxArgTp}
	maxDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncMax, []expression.Expression{maxArg}, false)
	require.NoError(t, err)

	keyDatum := new(types.Datum)
	keyCol := &expression.CorrelatedColumn{
		Column: expression.Column{Index: 0, RetType: ftInt},
		Data:   keyDatum,
	}
	recomputeExec := &mockSingleRowRecomputeExec{
		BaseExecutor: exec.NewBaseExecutor(
			sctx,
			expression.NewSchema(&expression.Column{Index: 0, RetType: ftInt}),
			0,
		),
		keyCols: []*expression.CorrelatedColumn{keyCol},
		values: map[int64]int64{
			1: 9,
		},
	}

	mergeExec := &Exec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
		AggMappings: []Mapping{
			{AggFunc: countStarDesc, ColID: []int{6}, DependencyColID: []int{0}},
			{
				AggFunc:         maxDesc,
				ColID:           []int{7},
				DependencyColID: []int{1, 2, 3, 4},
				MinMaxRecompute: &MinMaxRecomputeSpec{
					Strategy: MinMaxRecomputeSingleRow,
					SingleRow: &MinMaxRecomputeSingleRowExec{
						Workers: []MinMaxRecomputeSingleRowWorker{
							{
								KeyCols: []*expression.CorrelatedColumn{keyCol},
								Exec:    recomputeExec,
							},
						},
					},
				},
			},
		},
		DeltaAggColCount: 6,
		WorkerCnt:        1,
		MinMaxRecompute: &MinMaxRecomputeExec{
			KeyInputColIDs:    []int{5},
			KeyResultColIdxes: []int{0},
		},
	}
	writer := &collectWriter{}
	mergeExec.Writer = writer

	require.NoError(t, mergeExec.Open(context.Background()))
	outChk := exec.NewFirstChunk(mergeExec)
	require.NoError(t, mergeExec.Next(context.Background(), outChk))
	require.NoError(t, mergeExec.Close())

	require.Equal(t, 0, recomputeExec.calls)
	require.Len(t, writer.results, 1)
	res := writer.results[0]
	require.Len(t, res.RowOps, 1)
	require.Equal(t, RowOpDelete, res.RowOps[0].Tp)

	maxCol := res.ComputedCols[7]
	require.NotNil(t, maxCol)
	require.True(t, maxCol.IsNull(0))
}

func TestMinMaxFallbackToCountStarForNullableExpr(t *testing.T) {
	sctx := mock.NewContext()
	sctx.GetSessionVars().ExecutorConcurrency = 1
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	fts := []*types.FieldType{
		ftInt, // [0] delta_count(*)
		ftInt, // [1] delta_max_added(v)
		ftInt, // [2] delta_max_added_cnt(v)
		ftInt, // [3] delta_max_removed(v)
		ftInt, // [4] delta_max_removed_cnt(v)
		ftInt, // [5] group key
		ftInt, // [6] mv_count(*)
		ftInt, // [7] mv_max(v)
	}
	chk := chunk.NewChunkWithCapacity(fts, 1)
	chk.AppendInt64(0, 0)
	chk.AppendNull(1)
	chk.AppendInt64(2, 0)
	chk.AppendInt64(3, 10)
	chk.AppendInt64(4, 1)
	chk.AppendInt64(5, 1)
	chk.AppendInt64(6, 3)
	chk.AppendInt64(7, 10)
	src := newMockSource(sctx, fts, []*chunk.Chunk{chk})

	countStarDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{expression.NewOne()}, false)
	require.NoError(t, err)
	// RetType without NotNullFlag means nullable expression.
	maxArg := &expression.Column{Index: 1, RetType: ftInt}
	maxDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncMax, []expression.Expression{maxArg}, false)
	require.NoError(t, err)

	batchBuilder := &mockBatchRecomputeBuilder{
		sctx:     sctx,
		retTp:    []*types.FieldType{ftInt, ftInt},
		nullKeys: map[int64]struct{}{1: {}},
	}

	mergeExec := &Exec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
		AggMappings: []Mapping{
			{AggFunc: countStarDesc, ColID: []int{6}, DependencyColID: []int{0}},
			{
				AggFunc:         maxDesc,
				ColID:           []int{7},
				DependencyColID: []int{1, 2, 3, 4},
				MinMaxRecompute: &MinMaxRecomputeSpec{
					Strategy:            MinMaxRecomputeBatch,
					BatchResultColIdxes: []int{1},
				},
			},
		},
		DeltaAggColCount: 6,
		WorkerCnt:        1,
		MinMaxRecompute: &MinMaxRecomputeExec{
			KeyInputColIDs:    []int{5},
			KeyResultColIdxes: []int{0},
			BatchBuilder:      batchBuilder,
		},
	}
	writer := &collectWriter{}
	mergeExec.Writer = writer

	require.NoError(t, mergeExec.Open(context.Background()))
	outChk := exec.NewFirstChunk(mergeExec)
	require.NoError(t, mergeExec.Next(context.Background(), outChk))
	require.NoError(t, mergeExec.Close())

	require.Equal(t, 1, batchBuilder.calls)
	require.Len(t, writer.results, 1)
	res := writer.results[0]
	require.Len(t, res.RowOps, 1)
	require.Equal(t, RowOpUpdate, res.RowOps[0].Tp)

	maxCol := res.ComputedCols[7]
	require.NotNil(t, maxCol)
	require.True(t, maxCol.IsNull(0))
}

func TestRejectMinMaxFinalCountForNonNullableExpr(t *testing.T) {
	sctx := mock.NewContext()
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	fts := []*types.FieldType{
		ftInt, // [0] delta_count(*)
		ftInt, // [1] delta_max_added(v)
		ftInt, // [2] delta_max_added_cnt(v)
		ftInt, // [3] delta_max_removed(v)
		ftInt, // [4] delta_max_removed_cnt(v)
		ftInt, // [5] group key
		ftInt, // [6] mv_count(*)
		ftInt, // [7] mv_max(v)
	}
	src := newMockSource(sctx, fts, nil)

	countStarDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{expression.NewOne()}, false)
	require.NoError(t, err)
	maxArgTp := types.NewFieldType(mysql.TypeLonglong)
	maxArgTp.AddFlag(mysql.NotNullFlag)
	maxArg := &expression.Column{Index: 1, RetType: maxArgTp}
	maxDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncMax, []expression.Expression{maxArg}, false)
	require.NoError(t, err)

	mergeExec := &Exec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
		AggMappings: []Mapping{
			{AggFunc: countStarDesc, ColID: []int{6}, DependencyColID: []int{0}},
			{
				AggFunc:         maxDesc,
				ColID:           []int{7},
				DependencyColID: []int{1, 2, 3, 4, 6},
				MinMaxRecompute: &MinMaxRecomputeSpec{
					Strategy:            MinMaxRecomputeBatch,
					BatchResultColIdxes: []int{1},
				},
			},
		},
		DeltaAggColCount: 6,
		WorkerCnt:        1,
		MinMaxRecompute: &MinMaxRecomputeExec{
			KeyInputColIDs:    []int{5},
			KeyResultColIdxes: []int{0},
			BatchBuilder:      &mockBatchRecomputeBuilder{},
		},
	}
	err = mergeExec.Open(context.Background())
	require.ErrorContains(t, err, "max(non-nullable expr) must not set final-count dependency")
}

func TestRejectMinMaxRecomputeValidation(t *testing.T) {
	sctx := mock.NewContext()
	ftInt := types.NewFieldType(mysql.TypeLonglong)

	countStarDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{expression.NewOne()}, false)
	require.NoError(t, err)
	minArg := &expression.Column{Index: 0, RetType: ftInt}
	minDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncMin, []expression.Expression{minArg}, false)
	require.NoError(t, err)

	cases := []struct {
		name          string
		fieldTypes    []*types.FieldType
		aggMappings   []Mapping
		minMax        *MinMaxRecomputeExec
		expectedError string
	}{
		{
			name:       "non-minmax mapping with recompute metadata",
			fieldTypes: []*types.FieldType{ftInt, ftInt},
			aggMappings: []Mapping{
				{
					AggFunc:         countStarDesc,
					ColID:           []int{1},
					DependencyColID: []int{0},
					MinMaxRecompute: &MinMaxRecomputeSpec{
						Strategy:            MinMaxRecomputeBatch,
						BatchResultColIdxes: []int{1},
					},
				},
			},
			minMax: &MinMaxRecomputeExec{
				KeyInputColIDs:    []int{0},
				KeyResultColIdxes: []int{0},
				BatchBuilder:      &mockBatchRecomputeBuilder{},
			},
			expectedError: "set for non-MIN/MAX",
		},
		{
			name:       "batch strategy without builder",
			fieldTypes: []*types.FieldType{ftInt, ftInt, ftInt},
			aggMappings: []Mapping{
				{AggFunc: countStarDesc, ColID: []int{1}, DependencyColID: []int{0}},
				{
					AggFunc:         minDesc,
					ColID:           []int{2},
					DependencyColID: []int{0},
					MinMaxRecompute: &MinMaxRecomputeSpec{
						Strategy:            MinMaxRecomputeBatch,
						BatchResultColIdxes: []int{1},
					},
				},
			},
			minMax: &MinMaxRecomputeExec{
				KeyInputColIDs:    []int{0},
				KeyResultColIdxes: []int{0},
			},
			expectedError: "batch strategy requires BatchBuilder",
		},
		{
			name:       "batch result index overlaps key prefix",
			fieldTypes: []*types.FieldType{ftInt, ftInt, ftInt},
			aggMappings: []Mapping{
				{AggFunc: countStarDesc, ColID: []int{1}, DependencyColID: []int{0}},
				{
					AggFunc:         minDesc,
					ColID:           []int{2},
					DependencyColID: []int{0},
					MinMaxRecompute: &MinMaxRecomputeSpec{
						Strategy:            MinMaxRecomputeBatch,
						BatchResultColIdxes: []int{0},
					},
				},
			},
			minMax: &MinMaxRecomputeExec{
				KeyInputColIDs:    []int{0},
				KeyResultColIdxes: []int{0},
				BatchBuilder:      &mockBatchRecomputeBuilder{},
			},
			expectedError: "conflicts with key prefix",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			src := newMockSource(sctx, tc.fieldTypes, nil)
			mergeExec := &Exec{
				BaseExecutor:     exec.NewBaseExecutor(sctx, nil, 0, src),
				AggMappings:      tc.aggMappings,
				DeltaAggColCount: 1,
				MinMaxRecompute:  tc.minMax,
			}
			err := mergeExec.Open(context.Background())
			require.ErrorContains(t, err, tc.expectedError)
		})
	}
}

func TestRejectNilAggFunc(t *testing.T) {
	sctx := mock.NewContext()
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	fts := []*types.FieldType{ftInt, ftInt}
	src := newMockSource(sctx, fts, nil)

	mergeExec := &Exec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
		AggMappings: []Mapping{
			{AggFunc: nil, ColID: []int{1}, DependencyColID: []int{0}},
		},
	}
	err := mergeExec.Open(context.Background())
	require.ErrorContains(t, err, "requires AggFunc")
}

func TestRejectFirstCountNotAllRows(t *testing.T) {
	sctx := mock.NewContext()
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	fts := []*types.FieldType{ftInt, ftInt}
	src := newMockSource(sctx, fts, nil)

	countArg := &expression.Column{Index: 0, RetType: ftInt}
	countDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{countArg}, false)
	require.NoError(t, err)

	mergeExec := &Exec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
		AggMappings: []Mapping{
			{AggFunc: countDesc, ColID: []int{1}, DependencyColID: []int{0}},
		},
	}
	err = mergeExec.Open(context.Background())
	require.ErrorContains(t, err, "must be COUNT(*)/COUNT(non-NULL constant)")
}

func TestAllowFirstCountConstTwo(t *testing.T) {
	sctx := mock.NewContext()
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	fts := []*types.FieldType{ftInt, ftInt}
	src := newMockSource(sctx, fts, nil)

	countTwoDesc, err := aggregation.NewAggFuncDesc(
		sctx.GetExprCtx(),
		ast.AggFuncCount,
		[]expression.Expression{&expression.Constant{
			Value:   types.NewIntDatum(2),
			RetType: types.NewFieldType(mysql.TypeLonglong),
		}},
		false,
	)
	require.NoError(t, err)

	mergeExec := &Exec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
		AggMappings: []Mapping{
			{AggFunc: countTwoDesc, ColID: []int{1}, DependencyColID: []int{0}},
		},
		DeltaAggColCount: 1,
	}
	require.NoError(t, mergeExec.Open(context.Background()))
	require.NoError(t, mergeExec.Close())
}

func TestRejectDependencyFromMVSide(t *testing.T) {
	sctx := mock.NewContext()
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	fts := []*types.FieldType{ftInt, ftInt, ftInt}
	src := newMockSource(sctx, fts, nil)

	countStarDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{expression.NewOne()}, false)
	require.NoError(t, err)
	sumArgTp := types.NewFieldType(mysql.TypeLonglong)
	sumArgTp.AddFlag(mysql.NotNullFlag)
	sumArg := &expression.Column{Index: 1, RetType: sumArgTp}
	sumDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncSum, []expression.Expression{sumArg}, false)
	require.NoError(t, err)

	mergeExec := &Exec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
		AggMappings: []Mapping{
			{AggFunc: countStarDesc, ColID: []int{1}, DependencyColID: []int{0}},
			// Dependency col 2 is on MView side (DeltaAggColCount = 1).
			{AggFunc: sumDesc, ColID: []int{2}, DependencyColID: []int{2}},
		},
		DeltaAggColCount: 1,
	}
	err = mergeExec.Open(context.Background())
	require.ErrorContains(t, err, "expect delta agg range")
}

func TestNoOpWhenAggValueUnchanged(t *testing.T) {
	sctx := mock.NewContext()
	ftInt := types.NewFieldType(mysql.TypeLonglong)
	ftReal := types.NewFieldType(mysql.TypeDouble)
	// Schema: [0] delta_count(*), [1] delta_sum(x), [2] mv_count(*), [3] mv_sum(x).
	fts := []*types.FieldType{ftInt, ftReal, ftInt, ftReal}
	chk := chunk.NewChunkWithCapacity(fts, 1)

	chk.AppendInt64(0, 0)
	chk.AppendFloat64(1, 0)
	chk.AppendInt64(2, 7)
	chk.AppendFloat64(3, 3.5)

	src := newMockSource(sctx, fts, []*chunk.Chunk{chk})

	countStarDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncCount, []expression.Expression{expression.NewOne()}, false)
	require.NoError(t, err)
	sumArgTp := types.NewFieldType(mysql.TypeDouble)
	sumArgTp.AddFlag(mysql.NotNullFlag)
	sumArg := &expression.Column{Index: 1, RetType: sumArgTp}
	sumDesc, err := aggregation.NewAggFuncDesc(sctx.GetExprCtx(), ast.AggFuncSum, []expression.Expression{sumArg}, false)
	require.NoError(t, err)

	mergeExec := &Exec{
		BaseExecutor: exec.NewBaseExecutor(sctx, nil, 0, src),
		AggMappings: []Mapping{
			{AggFunc: countStarDesc, ColID: []int{2}, DependencyColID: []int{0}},
			{AggFunc: sumDesc, ColID: []int{3}, DependencyColID: []int{1}},
		},
		DeltaAggColCount: 2,
	}
	writer := &collectWriter{}
	mergeExec.Writer = writer

	require.NoError(t, mergeExec.Open(context.Background()))
	outChk := exec.NewFirstChunk(mergeExec)
	require.NoError(t, mergeExec.Next(context.Background(), outChk))
	require.NoError(t, mergeExec.Close())

	require.Len(t, writer.results, 1)
	require.Len(t, writer.results[0].RowOps, 1)
	require.Equal(t, RowOpUpdate, writer.results[0].RowOps[0].Tp)
	require.Equal(t, 1, writer.results[0].UpdateTouchedStride)
	require.Equal(t, 2, writer.results[0].UpdateTouchedBitCnt)
	require.Equal(t, uint8(0), writer.results[0].UpdateTouchedBitmap[0])

	tableWriter := &tableResultWriter{
		aggWritableIDs: []int{0, 1},
		touched:        make([]bool, 2),
	}
	changed := tableWriter.buildTouchedFromBitmap(writer.results[0].UpdateTouchedBitmap, writer.results[0].UpdateTouchedStride, 0)
	require.False(t, changed)
	require.Equal(t, []bool{false, false}, tableWriter.touched)
}

func TestMarkUpdateTouchedRowsByColumnStringCollation(t *testing.T) {
	ft := types.NewFieldType(mysql.TypeVarString)
	ft.SetCharset("utf8mb4")
	ft.SetCollate("utf8mb4_general_ci")
	chk := chunk.NewChunkWithCapacity([]*types.FieldType{ft, ft}, 4)

	chk.AppendString(0, "A")
	chk.AppendString(1, "a")

	chk.AppendString(0, "Ab")
	chk.AppendString(1, "ac")

	chk.AppendNull(0)
	chk.AppendNull(1)

	chk.AppendNull(0)
	chk.AppendString(1, "x")

	updateRows := []int{0, 1, 2, 3}
	updateTouchedBitmap := make([]uint8, len(updateRows))
	err := executil.MarkTouchedRowsByColumn(
		updateRows,
		updateTouchedBitmap,
		1,
		0,
		chk.Column(0),
		chk.Column(1),
		ft,
		false,
		"aggregate change",
	)
	require.NoError(t, err)
	require.Equal(t, []uint8{1, 1, 0, 1}, updateTouchedBitmap)
}

func TestMarkUpdateTouchedRowsByColumnDecimalValueComparison(t *testing.T) {
	ft := types.NewFieldType(mysql.TypeNewDecimal)
	ft.SetFlen(32)
	ft.SetDecimal(0)

	// Stored values and aggregate results can use different internal precisions.
	compact := types.NewDecFromStringForTest("50")
	encoded, err := compact.ToBin(ft.GetFlen(), ft.GetDecimal())
	require.NoError(t, err)
	padded := new(types.MyDecimal)
	_, err = padded.FromBin(encoded, ft.GetFlen(), ft.GetDecimal())
	require.NoError(t, err)
	require.Zero(t, padded.Compare(compact))
	require.NotEqual(t, padded.GetDigitsInt(), compact.GetDigitsInt())

	rows := [][2]*types.MyDecimal{
		{padded, compact},
		{compact, padded},
		{compact, compact},
		{padded, padded},
		{padded, types.NewDecFromStringForTest("51")},
		{nil, nil},
		{nil, compact},
		{compact, nil},
	}
	chk := chunk.NewChunkWithCapacity([]*types.FieldType{ft, ft}, len(rows))
	for _, row := range rows {
		for colIdx, value := range row {
			if value == nil {
				chk.AppendNull(colIdx)
			} else {
				chk.AppendMyDecimal(colIdx, value)
			}
		}
	}
	updateTouchedBitmap := make([]uint8, len(rows))
	err = executil.MarkTouchedRowsByColumn(
		[]int{0, 1, 2, 3, 4, 5, 6, 7},
		updateTouchedBitmap,
		1,
		0,
		chk.Column(0),
		chk.Column(1),
		ft,
		false,
		"aggregate change",
	)
	require.NoError(t, err)
	require.Equal(t, []uint8{0, 0, 0, 0, 1, 0, 1, 1}, updateTouchedBitmap)
}

func TestMarkUpdateTouchedRowsByColumnFloatValueComparison(t *testing.T) {
	negativeZero := math.Copysign(0, -1)
	rows := []struct {
		oldValue, newValue float64
		oldNull, newNull   bool
	}{
		{oldValue: 0, newValue: negativeZero},
		{oldValue: 1, newValue: 9},
		{oldValue: negativeZero, newValue: 0},
		{oldValue: 2, newValue: 3},
		{oldValue: 4, newValue: 4},
		{oldValue: 5, newValue: 5, oldNull: true, newNull: true},
		{oldValue: 6, newValue: 7, oldNull: true},
		{oldValue: 7, newValue: 8, newNull: true},
	}
	for _, field := range []struct {
		name string
		tp   byte
	}{
		{name: "float", tp: mysql.TypeFloat},
		{name: "double", tp: mysql.TypeDouble},
	} {
		t.Run(field.name, func(t *testing.T) {
			for _, nullability := range []struct {
				name    string
				notNull bool
			}{
				{name: "nullable"},
				{name: "not null", notNull: true},
			} {
				t.Run(nullability.name, func(t *testing.T) {
					ft := types.NewFieldType(field.tp)
					if nullability.notNull {
						ft.AddFlag(mysql.NotNullFlag)
					}
					chk := chunk.NewChunkWithCapacity([]*types.FieldType{ft, ft}, len(rows))
					for _, row := range rows {
						for colIdx, value := range []struct {
							value  float64
							isNull bool
						}{
							{value: row.oldValue, isNull: row.oldNull},
							{value: row.newValue, isNull: row.newNull},
						} {
							if value.isNull && !nullability.notNull {
								chk.AppendNull(colIdx)
							} else if field.tp == mysql.TypeFloat {
								chk.AppendFloat32(colIdx, float32(value.value))
							} else {
								chk.AppendFloat64(colIdx, value.value)
							}
						}
					}
					for _, layout := range []struct {
						name     string
						stride   int
						bitPos   int
						expected []uint8
					}{
						{name: "one byte", stride: 1, bitPos: 3, expected: []uint8{0x48, 0x40, 0x48, 0x40, 0x40, 0x48}},
						{name: "two bytes", stride: 2, bitPos: 11, expected: []uint8{0x40, 0x48, 0x40, 0x40, 0x40, 0x48, 0x40, 0x40, 0x40, 0x40, 0x40, 0x48}},
					} {
						t.Run(layout.name, func(t *testing.T) {
							updateRows := []int{7, 0, 3, 2, 5, 6}
							bitmap := make([]uint8, len(updateRows)*layout.stride)
							for i := range bitmap {
								bitmap[i] = 0x40
							}
							err := executil.MarkTouchedRowsByColumn(updateRows, bitmap, layout.stride, layout.bitPos,
								chk.Column(0), chk.Column(1), ft, nullability.notNull, "aggregate change")
							require.NoError(t, err)
							require.Equal(t, layout.expected, bitmap)
						})
					}
				})
			}
		})
	}
}

func TestMarkUpdateTouchedRowsByColumnBitValueComparison(t *testing.T) {
	for _, field := range []struct {
		name               string
		flen               int
		oldValue, newValue []byte
	}{
		{name: "bit8", flen: 8, oldValue: []byte{2}, newValue: []byte{3}},
		{name: "bit64", flen: 64, oldValue: []byte{0x80, 0, 0, 0, 0, 0, 0, 2}, newValue: []byte{0x80, 0, 0, 0, 0, 0, 0, 3}},
	} {
		t.Run(field.name, func(t *testing.T) {
			for _, nullability := range []struct {
				name    string
				notNull bool
			}{
				{name: "nullable"},
				{name: "not null", notNull: true},
			} {
				t.Run(nullability.name, func(t *testing.T) {
					ft := types.NewFieldType(mysql.TypeBit)
					ft.SetFlen(field.flen)
					rows := [][2][]byte{
						{nil, nil},
						{field.oldValue, field.newValue},
						{field.oldValue, field.oldValue},
						{nil, field.oldValue},
						{field.oldValue, nil},
						{nil, nil},
						{field.oldValue, field.newValue},
					}
					want := []uint8{0, 1, 0, 1, 1, 0, 1}
					if nullability.notNull {
						ft.AddFlag(mysql.NotNullFlag)
						rows = [][2][]byte{
							{field.oldValue, field.newValue},
							{field.oldValue, field.oldValue},
							{field.newValue, field.newValue},
							{field.newValue, field.oldValue},
						}
						want = []uint8{1, 0, 0, 1}
					}
					chk := chunk.NewChunkWithCapacity([]*types.FieldType{ft, ft}, len(rows))
					updateRows := make([]int, len(rows))
					for rowIdx, row := range rows {
						updateRows[rowIdx] = rowIdx
						for colIdx, value := range row {
							if value == nil {
								chk.AppendNull(colIdx)
							} else {
								chk.AppendBytes(colIdx, value)
							}
						}
					}
					bitmap := make([]uint8, len(rows))
					err := executil.MarkTouchedRowsByColumn(updateRows, bitmap, 1, 0,
						chk.Column(0), chk.Column(1), ft, nullability.notNull, "aggregate change")
					require.NoError(t, err)
					require.Equal(t, want, bitmap)
				})
			}
		})
	}
	t.Run("fixed integer projection", func(t *testing.T) {
		ft := types.NewFieldType(mysql.TypeBit)
		ft.SetFlen(64)
		ft.AddFlag(mysql.UnsignedFlag | mysql.NotNullFlag)
		physicalType := types.NewFieldType(mysql.TypeLonglong)
		physicalType.AddFlag(mysql.UnsignedFlag | mysql.NotNullFlag)
		chk := chunk.NewChunkWithCapacity([]*types.FieldType{physicalType, physicalType}, 3)
		for _, row := range [][2]uint64{{0, 0}, {1 << 63, 1 << 63}, {1 << 63, 1<<63 + 1}} {
			chk.AppendUint64(0, row[0])
			chk.AppendUint64(1, row[1])
		}
		bitmap := make([]uint8, 3)
		err := executil.MarkTouchedRowsByColumn([]int{0, 1, 2}, bitmap, 1, 0,
			chk.Column(0), chk.Column(1), ft, true, "aggregate change")
		require.NoError(t, err)
		require.Equal(t, []uint8{0, 0, 1}, bitmap)
	})
}

func TestMarkUpdateTouchedRowsByColumnEnumSetUseBinaryNameCompare(t *testing.T) {
	enumFT := types.NewFieldType(mysql.TypeEnum)
	enumFT.SetCharset("utf8mb4")
	enumFT.SetCollate("utf8mb4_general_ci")
	enumChk := chunk.NewChunkWithCapacity([]*types.FieldType{enumFT, enumFT}, 1)
	enumChk.AppendEnum(0, types.Enum{Name: "x", Value: 1})
	enumChk.AppendEnum(1, types.Enum{Name: "x", Value: 2})

	enumBitmap := make([]uint8, 1)
	err := executil.MarkTouchedRowsByColumn(
		[]int{0},
		enumBitmap,
		1,
		0,
		enumChk.Column(0),
		enumChk.Column(1),
		enumFT,
		true,
		"aggregate change",
	)
	require.NoError(t, err)
	require.Equal(t, []uint8{0}, enumBitmap)

	setFT := types.NewFieldType(mysql.TypeSet)
	setFT.SetCharset("utf8mb4")
	setFT.SetCollate("utf8mb4_general_ci")
	setChk := chunk.NewChunkWithCapacity([]*types.FieldType{setFT, setFT}, 1)
	setChk.AppendSet(0, types.Set{Name: "a,b", Value: 3})
	setChk.AppendSet(1, types.Set{Name: "a,b", Value: 7})

	setBitmap := make([]uint8, 1)
	err = executil.MarkTouchedRowsByColumn(
		[]int{0},
		setBitmap,
		1,
		0,
		setChk.Column(0),
		setChk.Column(1),
		setFT,
		true,
		"aggregate change",
	)
	require.NoError(t, err)
	require.Equal(t, []uint8{0}, setBitmap)
}

func TestTableResultWriterColumnOffsets(t *testing.T) {
	for _, tc := range []struct {
		name    string
		offsets [2]int
		err     string
	}{
		{name: "dense", offsets: [2]int{0, 1}},
		{name: "reordered", offsets: [2]int{1, 0}, err: "column `a` offset 1 != writable ordinal 0"},
		{name: "gapped", offsets: [2]int{0, 2}, err: "column `b` offset 2 != writable ordinal 1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sctx := mock.NewContext()
			tp := types.NewFieldType(mysql.TypeLonglong)
			target := tables.MockTableFromMeta(&model.TableInfo{
				ID:    1,
				Name:  ast.NewCIStr("mv"),
				State: model.StatePublic,
				Columns: []*model.ColumnInfo{
					{ID: 1, Name: ast.NewCIStr("a"), Offset: tc.offsets[0], FieldType: *tp, State: model.StatePublic},
					{ID: 2, Name: ast.NewCIStr("b"), Offset: tc.offsets[1], FieldType: *tp, State: model.StatePublic},
				},
			})
			require.Len(t, target.Cols(), 2)
			require.Len(t, target.WritableCols(), 2)
			source := newMockSource(sctx, []*types.FieldType{tp, tp, tp}, nil)
			e := &Exec{
				BaseExecutor:     exec.NewBaseExecutor(sctx, nil, 0, source),
				DeltaAggColCount: 1,
				TargetTable:      target,
				TargetHandleCols: plannerutil.NewIntHandleCols(&expression.Column{Index: 1, RetType: tp}),
				aggOutputColIDs:  []int{2},
			}
			writer, err := e.buildTableResultWriter()
			if tc.err != "" {
				require.ErrorContains(t, err, tc.err)
				require.Nil(t, writer)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, writer)
		})
	}
}
