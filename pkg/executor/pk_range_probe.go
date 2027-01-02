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
	"bytes"
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	"github.com/pingcap/tidb/pkg/distsql"
	distsqlctx "github.com/pingcap/tidb/pkg/distsql/context"
	"github.com/pingcap/tidb/pkg/executor/join"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tidb/pkg/util/execdetails"
	"github.com/pingcap/tidb/pkg/util/ranger"
	rangerctx "github.com/pingcap/tidb/pkg/util/ranger/context"
)

// pkRangeProber bounds the key ranges of a table scan with the handles that
// secondary indexes hold for the scan's equality conditions. See
// physicalop.PKRangeProbe. It reads the indexes at the timestamp the scan
// reads, so the bounds cover every row the scan can return. The snapshot is
// the prober's own: it reads two entries per index, so it fetches them in
// batches of two, and it binds the statement's context to the iterators.
// The other readers of a shared snapshot must not see either option.
type pkRangeProber struct {
	probes   []*physicalop.PKRangeProbe
	snapshot kv.Snapshot
	tableID  int64

	evaluated bool
	// empty is set when no row can satisfy the equality conditions.
	empty bool
	// lo and hi bound the record keys to read to [lo, hi). Both are nil when
	// no probe narrowed the scan. minHandle and maxHandle are the same bounds
	// as handles, both inclusive.
	lo, hi               kv.Key
	minHandle, maxHandle kv.Handle
	stats                pkRangeProbeRuntimeStats
}

func newPKRangeProber(b *executorBuilder, probes []*physicalop.PKRangeProbe, tbl *model.TableInfo) (*pkRangeProber, error) {
	// The prober reads a snapshot, without the transaction's own writes, so
	// it's skipped for a dirty table.
	if len(probes) == 0 || tbl.GetPartitionInfo() != nil || b.sctx.GetPlanCtx().HasDirtyContent(tbl.ID) {
		return nil, nil
	}
	ts, err := b.getSnapshotTS()
	if err != nil {
		return nil, err
	}
	snapshot := b.sctx.GetStore().GetSnapshot(kv.Version{Ver: ts})
	snapshot.SetOption(kv.ReplicaRead, b.sctx.GetSessionVars().GetReplicaRead())
	InitSnapshotWithSessCtx(snapshot, b.sctx, &b.readReplicaScope)
	snapshot.SetOption(kv.ScanBatchSize, 2)
	return &pkRangeProber{probes: probes, snapshot: snapshot, tableID: tbl.ID}, nil
}

// bound returns the result for a scan whose key ranges are built elsewhere,
// nil when the scan isn't narrowed.
func (p *pkRangeProber) bound() *physicalop.PKRangeBound {
	switch {
	case p.empty:
		return &physicalop.PKRangeBound{Empty: true}
	case p.lo != nil:
		return &physicalop.PKRangeBound{Lo: p.lo, Hi: p.hi}
	}
	return nil
}

// outside reports whether no row with the handle h can match.
func (p *pkRangeProber) outside(h kv.Handle) bool {
	if p.minHandle == nil {
		return false
	}
	return h.Compare(p.minHandle) < 0 || h.Compare(p.maxHandle) > 0
}

// evaluate probes the indexes once; later calls, such as re-opens under an
// Apply, reuse the result.
func (p *pkRangeProber) evaluate(ctx context.Context, rctx *rangerctx.RangerContext, dctx *distsqlctx.DistSQLContext) error {
	if p.evaluated {
		return nil
	}
	p.evaluated = true
	// Cancelling the statement interrupts the index reads.
	p.snapshot.SetOption(kv.WriteResourceContext, kv.WriteResourceOptions{ScanContext: ctx})
	start := time.Now()
	defer func() { p.stats.probeTime = time.Since(start) }()
	prefix := tablecodec.GenTableRecordPrefix(p.tableID)
	for _, probe := range p.probes {
		minHandle, maxHandle, exact, err := p.probeIndex(rctx, dctx, probe)
		if err != nil {
			return err
		}
		if !exact {
			continue
		}
		if minHandle == nil {
			p.empty = true
			return nil
		}
		if p.minHandle == nil || minHandle.Compare(p.minHandle) > 0 {
			p.minHandle = minHandle
		}
		if p.maxHandle == nil || maxHandle.Compare(p.maxHandle) < 0 {
			p.maxHandle = maxHandle
		}
		if p.minHandle.Compare(p.maxHandle) > 0 {
			p.empty = true
			return nil
		}
	}
	if p.minHandle != nil {
		p.lo = tablecodec.EncodeRecordKey(prefix, p.minHandle)
		p.hi = tablecodec.EncodeRecordKey(prefix, p.maxHandle).Next()
	}
	return nil
}

// probeIndex returns the smallest and the largest handle that probe.Index
// holds for the values probe.EqConds select, or nil handles when it holds
// none. exact is false when the conditions don't map to a single index key
// prefix, in which case the entries under the range aren't ordered by handle
// and the probe can't bound the scan.
func (p *pkRangeProber) probeIndex(rctx *rangerctx.RangerContext, dctx *distsqlctx.DistSQLContext,
	probe *physicalop.PKRangeProbe) (minHandle, maxHandle kv.Handle, exact bool, err error) {
	first, last, exact, err := p.probeIndexEntries(rctx, dctx, probe)
	if err != nil || !exact || first.key == nil {
		return nil, nil, exact, err
	}
	colsLen := len(probe.Index.Columns)
	if minHandle, err = tablecodec.DecodeIndexHandle(first.key, first.value, colsLen); err != nil {
		return nil, nil, false, err
	}
	if maxHandle, err = tablecodec.DecodeIndexHandle(last.key, last.value, colsLen); err != nil {
		return nil, nil, false, err
	}
	return minHandle, maxHandle, true, nil
}

// probeIndexColumn returns the smallest and the largest value of the index
// column that follows the columns probe.EqConds fix, among the entries
// probe.Index holds for those values. empty is set when it holds none.
func (p *pkRangeProber) probeIndexColumn(rctx *rangerctx.RangerContext, dctx *distsqlctx.DistSQLContext,
	probe *physicalop.PKRangeProbe) (lo, hi types.Datum, empty, exact bool, err error) {
	first, last, exact, err := p.probeIndexEntries(rctx, dctx, probe)
	if err != nil || !exact {
		return lo, hi, false, false, err
	}
	if first.key == nil {
		return lo, hi, true, true, nil
	}
	pos := len(probe.IdxCols)
	for i, entry := range []indexEntry{first, last} {
		values, _, err := tablecodec.CutIndexKeyNew(entry.key, len(probe.Index.Columns))
		if err != nil || pos >= len(values) {
			return lo, hi, false, false, err
		}
		_, d, err := codec.DecodeOne(values[pos])
		if err != nil {
			return lo, hi, false, false, err
		}
		if d.IsNull() {
			// NULL sorts first and matches no outer row; the entries after it
			// aren't looked for, the join just isn't bounded.
			return lo, hi, false, false, nil
		}
		if i == 0 {
			lo = d
		} else {
			hi = d
		}
	}
	return lo, hi, false, true, nil
}

type indexEntry struct {
	key, value []byte
}

// probeIndexEntries returns the first and the last entry probe.Index holds
// for the values probe.EqConds select; their keys are nil when it holds
// none. exact is false when the conditions don't map to a single index key
// prefix.
func (p *pkRangeProber) probeIndexEntries(rctx *rangerctx.RangerContext, dctx *distsqlctx.DistSQLContext,
	probe *physicalop.PKRangeProbe) (first, last indexEntry, exact bool, err error) {
	res, err := ranger.DetachCondAndBuildRangeForIndex(rctx, probe.EqConds, probe.IdxCols, probe.IdxColLens, 0)
	if err != nil {
		return first, last, false, err
	}
	if len(res.Ranges) == 0 {
		// The conditions can't be true, e.g. `c = NULL`.
		return first, last, true, nil
	}
	if len(res.Ranges) != 1 || len(res.Ranges[0].LowVal) != len(probe.IdxCols) ||
		!res.Ranges[0].IsPointNonNullable(rctx.TypeCtx) {
		return first, last, false, nil
	}
	keyRanges, err := distsql.IndexRangesToKVRanges(dctx, p.tableID, probe.Index.ID, res.Ranges)
	if err != nil {
		return first, last, false, err
	}
	kvRanges := keyRanges.FirstPartitionRange()
	if len(kvRanges) != 1 {
		return first, last, false, nil
	}
	start, end := kvRanges[0].StartKey, kvRanges[0].EndKey

	iter, err := p.snapshot.Iter(start, end)
	if err != nil {
		return first, last, false, err
	}
	defer iter.Close()
	if !iter.Valid() || bytes.Compare(iter.Key(), end) >= 0 {
		return first, last, true, nil
	}
	first = indexEntry{key: slices.Clone([]byte(iter.Key())), value: slices.Clone(iter.Value())}

	rIter, err := p.snapshot.IterReverse(end, start)
	if err != nil {
		return indexEntry{}, last, false, err
	}
	defer rIter.Close()
	if !rIter.Valid() {
		// Both reads use one snapshot, so this shouldn't happen. Don't narrow.
		return indexEntry{}, last, false, nil
	}
	last = indexEntry{key: slices.Clone([]byte(rIter.Key())), value: slices.Clone(rIter.Value())}
	return first, last, true, nil
}

// newOuterKeyBounds builds the bounds an index join applies to its outer
// rows from the join key probes of its plan.
func newOuterKeyBounds(b *executorBuilder, v *physicalop.PhysicalIndexJoin) ([]*join.OuterKeyBound, error) {
	bounds := make([]*join.OuterKeyBound, 0, len(v.KeyProbes))
	for _, probe := range v.KeyProbes {
		if probe.JoinKeyIdx >= len(v.OuterJoinKeys) {
			continue
		}
		prober, err := newPKRangeProber(b, []*physicalop.PKRangeProbe{&probe.PKRangeProbe}, probe.Table)
		if err != nil {
			return nil, err
		}
		if prober == nil {
			continue
		}
		outerKey := v.OuterJoinKeys[probe.JoinKeyIdx]
		sctx := b.sctx
		bound := &join.OuterKeyBound{
			ColIdx:   outerKey.Index,
			IsInt:    mysql.IsIntegerType(outerKey.RetType.GetType()),
			Unsigned: mysql.HasUnsignedFlag(outerKey.RetType.GetFlag()),
			Probe: func(ctx context.Context) (lo, hi types.Datum, empty, ok bool, err error) {
				prober.snapshot.SetOption(kv.WriteResourceContext, kv.WriteResourceOptions{ScanContext: ctx})
				return prober.probeIndexColumn(sctx.GetRangerCtx(), sctx.GetDistSQLCtx(), prober.probes[0])
			},
		}
		if coll := b.sctx.GetSessionVars().StmtCtx.RuntimeStatsColl; coll != nil {
			coll.RegisterStats(v.ID(), bound)
		}
		bounds = append(bounds, bound)
	}
	return bounds, nil
}

// run probes the indexes on the first call and registers the result for
// EXPLAIN ANALYZE under the plan ID id.
func (p *pkRangeProber) run(ctx context.Context, rctx *rangerctx.RangerContext, dctx *distsqlctx.DistSQLContext, id int) error {
	alreadyEvaluated := p.evaluated
	if err := p.evaluate(ctx, rctx, dctx); err != nil {
		return err
	}
	if !alreadyEvaluated && dctx.RuntimeStatsColl != nil {
		p.stats.result = p.result()
		dctx.RuntimeStatsColl.RegisterStats(id, &p.stats)
	}
	return nil
}

func (p *pkRangeProber) result() string {
	switch {
	case p.empty:
		return "empty"
	case p.lo != nil:
		return "narrowed"
	default:
		return "not narrowed"
	}
}

// pkRangeProbeRuntimeStats reports what the PK range probes of a reader
// found, for EXPLAIN ANALYZE.
type pkRangeProbeRuntimeStats struct {
	result    string
	probeTime time.Duration
	// skipped counts the index entries an index lookup didn't look up
	// because their handle is outside the bounds.
	skipped atomic.Int64
}

// String implements the execdetails.RuntimeStats interface.
func (s *pkRangeProbeRuntimeStats) String() string {
	if skipped := s.skipped.Load(); skipped > 0 {
		return fmt.Sprintf("pk_range_probe:{result:%s, time:%s, skipped:%d}", s.result, execdetails.FormatDuration(s.probeTime), skipped)
	}
	return fmt.Sprintf("pk_range_probe:{result:%s, time:%s}", s.result, execdetails.FormatDuration(s.probeTime))
}

// Merge implements the execdetails.RuntimeStats interface. The probes run
// once per executor, so there is nothing to add up.
func (*pkRangeProbeRuntimeStats) Merge(execdetails.RuntimeStats) {}

// Clone implements the execdetails.RuntimeStats interface.
func (s *pkRangeProbeRuntimeStats) Clone() execdetails.RuntimeStats {
	cloned := &pkRangeProbeRuntimeStats{result: s.result, probeTime: s.probeTime}
	cloned.skipped.Store(s.skipped.Load())
	return cloned
}

// Tp implements the execdetails.RuntimeStats interface.
func (*pkRangeProbeRuntimeStats) Tp() int {
	return execdetails.TpPKRangeProbeRuntimeStats
}
