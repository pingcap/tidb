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

package join

import (
	"bytes"
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/execdetails"
)

// OuterKeyBound (PROTOTYPE) bounds one join key of the outer rows an index
// join looks up. Probe reads the smallest and the largest value of the inner
// join key among the inner rows that can match, see physicalop.JoinKeyProbe.
// An outer row whose key is outside them is handled as a row without a
// match, without a lookup.
type OuterKeyBound struct {
	// ColIdx is the offset of the join key in an outer row.
	ColIdx int
	// IsInt and Unsigned tell how the key is compared; a key that isn't an
	// integer is a binary string.
	IsInt, Unsigned bool
	// Probe returns the bounds. empty is set when no inner row can match, ok
	// is false when the bounds can't be told.
	Probe func(ctx context.Context) (lo, hi types.Datum, empty, ok bool, err error)

	evaluated bool
	narrowed  bool
	empty     bool
	lo, hi    types.Datum
	probeTime time.Duration
	skipped   atomic.Int64
}

func (b *OuterKeyBound) evaluate(ctx context.Context) error {
	if b.evaluated {
		return nil
	}
	b.evaluated = true
	start := time.Now()
	defer func() { b.probeTime = time.Since(start) }()
	lo, hi, empty, ok, err := b.Probe(ctx)
	if err != nil || !ok {
		return err
	}
	if empty {
		b.empty = true
		return nil
	}
	// The values come from an index key; make sure they are of the kind the
	// outer key is compared as.
	switch {
	case b.IsInt && b.Unsigned:
		ok = lo.Kind() == types.KindUint64 && hi.Kind() == types.KindUint64
	case b.IsInt:
		ok = lo.Kind() == types.KindInt64 && hi.Kind() == types.KindInt64
	default:
		ok = (lo.Kind() == types.KindBytes || lo.Kind() == types.KindString) &&
			(hi.Kind() == types.KindBytes || hi.Kind() == types.KindString)
	}
	if ok {
		b.lo, b.hi, b.narrowed = lo, hi, true
	}
	return nil
}

// outside reports whether the outer row can't have a match.
func (b *OuterKeyBound) outside(row chunk.Row) bool {
	if b.empty {
		return true
	}
	if !b.narrowed || row.IsNull(b.ColIdx) {
		return false
	}
	switch {
	case b.IsInt && b.Unsigned:
		v := row.GetUint64(b.ColIdx)
		return v < b.lo.GetUint64() || v > b.hi.GetUint64()
	case b.IsInt:
		v := row.GetInt64(b.ColIdx)
		return v < b.lo.GetInt64() || v > b.hi.GetInt64()
	default:
		v := row.GetBytes(b.ColIdx)
		return bytes.Compare(v, b.lo.GetBytes()) < 0 || bytes.Compare(v, b.hi.GetBytes()) > 0
	}
}

// applyOuterKeyBounds clears outerMatch for the outer rows of the task that
// the bounds exclude.
func (ow *outerWorker) applyOuterKeyBounds(ctx context.Context, task *lookUpJoinTask) error {
	bounds := ow.lookup.OuterKeyBounds
	if len(bounds) == 0 {
		return nil
	}
	active := false
	for _, b := range bounds {
		if err := b.evaluate(ctx); err != nil {
			return err
		}
		active = active || b.empty || b.narrowed
	}
	if !active {
		return nil
	}
	numChks := task.outerResult.NumChunks()
	if task.outerMatch == nil {
		task.outerMatch = make([][]bool, numChks)
		for i := range numChks {
			match := make([]bool, task.outerResult.GetChunk(i).NumRows())
			task.memTracker.Consume(int64(cap(match)))
			for j := range match {
				match[j] = true
			}
			task.outerMatch[i] = match
		}
	}
	for i := range numChks {
		chk := task.outerResult.GetChunk(i)
		match := task.outerMatch[i]
		for j := range chk.NumRows() {
			if !match[j] {
				continue
			}
			row := chk.GetRow(j)
			for _, b := range bounds {
				if b.outside(row) {
					match[j] = false
					b.skipped.Add(1)
					break
				}
			}
		}
	}
	return nil
}

// String implements the execdetails.RuntimeStats interface.
func (b *OuterKeyBound) String() string {
	result := "not narrowed"
	switch {
	case !b.evaluated:
		result = "not run"
	case b.empty:
		result = "empty"
	case b.narrowed:
		result = "narrowed"
	}
	return fmt.Sprintf("join_key_probe:{result:%s, time:%s, skipped:%d}", result, execdetails.FormatDuration(b.probeTime), b.skipped.Load())
}

// Merge implements the execdetails.RuntimeStats interface. The probe runs
// once per executor, so there is nothing to add up.
func (*OuterKeyBound) Merge(execdetails.RuntimeStats) {}

// Clone implements the execdetails.RuntimeStats interface.
func (b *OuterKeyBound) Clone() execdetails.RuntimeStats {
	cloned := &OuterKeyBound{evaluated: b.evaluated, narrowed: b.narrowed, empty: b.empty, probeTime: b.probeTime}
	cloned.skipped.Store(b.skipped.Load())
	return cloned
}

// Tp implements the execdetails.RuntimeStats interface.
func (*OuterKeyBound) Tp() int {
	return execdetails.TpJoinKeyProbeRuntimeStats
}
