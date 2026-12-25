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

package executor

import (
	"context"
	"slices"
	"sync"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/distsql"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/sessionctx/stmtctx"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/types"
	pkgutil "github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tidb/pkg/util/hack"
	"github.com/pingcap/tipb/go-tipb"
	tikvstore "github.com/tikv/client-go/v2/kv"
)

// buildInput tells readers which handle columns identify rows the statement
// may write or lock. A join can also read tables that need no version checks.
func (b *executorBuilder) buildInput(p base.PhysicalPlan, targets map[int64][]util.HandleCols, dml physicalop.TblColPosInfoSlice, stream bool) exec.Executor {
	if !kv.EnableExpectedRowVersion {
		return b.build(p)
	}
	sv := b.sctx.GetSessionVars()
	// A cascade must not discard its parent's pending rows between batches.
	stream = stream && sv.StmtCtx.RowInput == nil
	if b.inputs == nil {
		if sv.StmtCtx.RowInput == nil {
			sv.StmtCtx.RowInput = &pendingVersions{observe: sv.ObserveRowVersion, sc: sv.StmtCtx}
		}
		// Parent lookup workers may still use their targets when a cascade reuses b.
		b.inputs = &inputVersions{
			pendingVersions: sv.StmtCtx.RowInput.(*pendingVersions),
			targets:         make(map[int64][]util.HandleCols),
		}
		defer func() { b.inputs = nil }()
	}
	// Separate locking branches can read the same table through different aliases.
	for id, handles := range targets {
		b.inputs.targets[id] = append(b.inputs.targets[id], handles...)
	}
	for _, t := range dml {
		b.inputs.targets[t.TblID] = append(b.inputs.targets[t.TblID], t.HandleCols)
	}
	src := b.build(p)
	if reader, ok := src.(*TableReaderExecutor); ok && stream {
		reader.immediate = true
	}
	return src
}

// Locking point reads consume the row directly. A DML parent can still filter it.
func pointVersionRecorder(e *exec.BaseExecutor, t *model.TableInfo, lock bool, inputs *inputVersions) func([]byte, uint64) error {
	if !kv.EnableExpectedRowVersion || t.TempTableType != model.TempTableNone {
		return nil
	}
	if lock {
		return e.Ctx().GetSessionVars().ObserveRowVersion
	}
	if inputs != nil {
		// A self-join can read the same table through a non-target alias.
		for _, h := range inputs.targets[t.ID] {
			if e.Schema().Contains(h.GetCol(0)) {
				return inputs.stage
			}
		}
	}
	return nil
}

// Point locks return the value before a subsequent read can hit the byte cache.
// Record its version in the same statement as the lock. A buffered write or
// deletion takes precedence over the value returned by storage.
func observeLockValues(ctx context.Context, txn kv.Transaction, versions kv.RowVersions, locks *tikvstore.LockCtx, keys []kv.Key) error {
	buf := txn.GetMemBuffer()
	for _, key := range keys {
		v, ok := locks.Values[string(key)]
		if !ok || v.AlreadyLocked || (locks.LockOnlyIfExists && !v.Exists) || !tablecodec.IsRecordKey(key) {
			continue
		}
		if err := observeStoredRow(ctx, buf, versions.Observe, key, v.ValueCommitTS); err != nil {
			return err
		}
	}
	return nil
}

func observeStoredRow(ctx context.Context, buf kv.MemBuffer, observe func([]byte, uint64) error, key kv.Key, ts uint64) error {
	_, err := buf.GetLocal(ctx, key)
	if kv.IsErrNotFound(err) {
		return observe(key, ts)
	}
	return err
}

// rowVersionScan keeps the storage request, its decoding types and the matching row
// offsets together for one Open. The executor schema and request template stay intact.
type rowVersionScan struct {
	dag          *tipb.DAGRequest
	types        []*types.FieldType
	stage        func(chunk.Row) error
	nextBatch    func()
	maxChunkSize int
}

func (v *inputVersions) prepareScan(e exec.Executor, t table.Table, req *tipb.DAGRequest) *rowVersionScan {
	m := t.Meta()
	if m == nil || m.TempTableType != model.TempTableNone {
		return nil
	}
	var handle util.HandleCols
	for _, target := range v.targets[m.ID] {
		if h, err := target.ResolveIndices(e.Schema()); err == nil {
			handle = h
			break
		}
	}
	pos := slices.IndexFunc(req.Executors, func(op *tipb.Executor) bool { return op.TblScan != nil })
	if handle == nil || pos < 0 {
		return nil
	}

	dag := *req
	out := &rowVersionScan{dag: &dag, types: e.RetFieldTypes(), maxChunkSize: e.MaxChunkSize()}
	if reader, ok := e.(*TableReaderExecutor); ok && reader.immediate {
		out.nextBatch = v.nextBatch
	}
	dag.Executors = slices.Clone(req.Executors)
	first := *dag.Executors[pos]
	scan := *first.TblScan
	first.TblScan = &scan
	dag.Executors[pos] = &first
	add := func(meta *model.ColumnInfo) int {
		// Explicit commit timestamps and partitioned locking reads can
		// already return this column through a pushed projection.
		if i := slices.IndexFunc(e.Schema().Columns, func(c *expression.Column) bool { return c.ID == meta.ID }); i >= 0 {
			return i
		}
		off := slices.IndexFunc(scan.Columns, func(col *tipb.ColumnInfo) bool { return col.ColumnId == meta.ID })
		if off < 0 {
			off = len(scan.Columns)
			scan.Columns = append(slices.Clip(scan.Columns), pkgutil.ColumnToProto(meta, false, false))
		}
		// Each pushed projection must pass the extra column through at its own output offset.
		for i := pos + 1; i < len(dag.Executors); i++ {
			op := dag.Executors[i]
			if op.Projection == nil {
				continue
			}
			cp, proj := *op, *op.Projection
			ref := &tipb.Expr{Tp: tipb.ExprType_ColumnRef, Val: codec.EncodeInt(nil, int64(off)), FieldType: expression.ToPBFieldType(&meta.FieldType)}
			off = len(proj.Exprs)
			proj.Exprs = append(slices.Clip(proj.Exprs), ref)
			cp.Projection = &proj
			dag.Executors[i] = &cp
		}
		dag.OutputOffsets = append(slices.Clip(dag.OutputOffsets), uint32(off))
		out.types = append(slices.Clip(out.types), &meta.FieldType)
		return len(out.types) - 1
	}
	ts, partition := add(model.NewExtraCommitTSColInfo()), -1
	if m.GetPartitionInfo() != nil {
		partition = add(model.NewExtraPhysTblIDColInfo())
	}
	tableID := getPhysicalTableID(t)
	out.stage = func(row chunk.Row) error {
		if row.IsNull(ts) {
			return errors.New("input: missing commit TS")
		}
		id := tableID
		if partition >= 0 {
			id = row.GetInt64(partition)
		}
		if handle.IsInt() {
			var buf [tablecodec.RecordRowKeyLen]byte
			key := tablecodec.AppendIntRowKey(buf[:0], id, row.GetInt64(handle.GetCol(0).Index))
			return v.stage(key, row.GetUint64(ts))
		}
		h, err := handle.BuildHandle(v.sc, row)
		if err != nil {
			return err
		}
		return v.stage(tablecodec.EncodeRowKeyWithHandle(id, h), row.GetUint64(ts))
	}
	return out
}

// Collect after partition merging so prefetched rows do not become inputs.
type versionedSelectResult struct {
	distsql.SelectResult
	*rowVersionScan
	input *chunk.Chunk
}

func (r *versionedSelectResult) Next(ctx context.Context, req *chunk.Chunk) error {
	input := req
	if len(r.types) > req.NumCols() {
		if r.input == nil {
			r.input = chunk.New(r.types, req.Capacity(), r.maxChunkSize)
		}
		input = r.input
		input.Reset()
		input.SetRequiredRows(req.RequiredRows(), r.maxChunkSize)
	}
	if err := r.SelectResult.Next(ctx, input); err != nil {
		return err
	}
	if r.nextBatch != nil {
		r.nextBatch()
	}
	for i := range input.NumRows() {
		if err := r.stage(input.GetRow(i)); err != nil {
			return err
		}
	}
	if input != req {
		// Swap only the columns in the executor schema. The extra columns stay in input.
		req.Reset()
		for i := range req.NumCols() {
			req.SetCol(i, input.SetCol(i, req.Column(i)))
		}
	}
	return nil
}

// Readers in one executor tree share the same handle columns.
type inputVersions struct {
	*pendingVersions
	targets map[int64][]util.HandleCols
}

// pendingVersions holds versions by row key across batches and cascades.
// A filter or join may discard a row after the reader stages it. Take moves
// its version into the current transaction only when SQL writes or locks it.
type pendingVersions struct {
	observe  func([]byte, uint64) error
	sc       *stmtctx.StatementContext
	mu       sync.Mutex
	pending  hack.MemAwareMap[string, uint64]
	keyBytes int64
}

func (r *pendingVersions) stage(key []byte, ts uint64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if old, ok := r.pending.Get(string(key)); ok {
		if old != ts {
			return errors.New("inconsistent committed versions in one statement")
		}
		return nil
	}
	if r.pending.M == nil {
		r.sc.MemTracker.Consume(r.pending.Init(make(map[string]uint64)))
	}
	r.keyBytes += int64(len(key))
	r.sc.MemTracker.Consume(r.pending.Set(string(key), ts) + int64(len(key)))
	return nil
}

func (r *pendingVersions) Take(key []byte) error {
	r.mu.Lock()
	ts, ok := r.pending.Get(string(key))
	if ok {
		delete(r.pending.M, string(key))
		r.keyBytes -= int64(len(key))
		r.sc.MemTracker.Consume(-int64(len(key)))
	}
	r.mu.Unlock()
	if ok {
		return r.observe(key, ts)
	}
	return nil
}

// Only the synchronous reader of a single-table DML can discard the previous batch.
func (r *pendingVersions) nextBatch() {
	clear(r.pending.M)
	r.sc.MemTracker.Consume(-r.keyBytes)
	r.keyBytes = 0
}

func (r *pendingVersions) Release() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sc.MemTracker.Consume(-r.keyBytes - int64(r.pending.Bytes))
	r.pending = hack.MemAwareMap[string, uint64]{}
	r.keyBytes = 0
}
