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

package ddl

import (
	"math/bits"

	"github.com/pingcap/tidb/pkg/kv"
)

// scanWindow estimates the 56-bit radix-256 key distance covered by one target
// batch of replayable temporary index records.
type scanWindow struct {
	offset int
	delta  uint64
}

func (w scanWindow) valid() bool {
	return w.delta > 0
}

// defaultTempIndexScanBatchSize caps each TiKV scan page at client-go's default
// scan batch size so large tidb_ddl_reorg_batch_size values do not overread
// past the tail on unbounded or fallback scans, while still allowing conflict
// retries to shrink the page limit.
const defaultTempIndexScanBatchSize = 256

func (w scanWindow) iterate(
	reorgCtx *ReorgContext,
	store kv.Storage,
	idxPrefix kv.Key,
	version uint64,
	start, end kv.Key,
	batchCnt int,
	countFn func() int,
	consume recordIterFunc,
) error {
	cur := start
	scanBatchSize := min(max(batchCnt, 2), defaultTempIndexScanBatchSize)
	var err error
	if w.valid() && cur.Cmp(end) < 0 {
		mult := uint64(1)
		const maxWindowSteps = 3
		for range maxWindowSteps {
			if cur.Cmp(end) >= 0 || countFn() >= batchCnt {
				break
			}
			cut := w.nextUpperBound(cur, mult, end)
			if len(cut) == 0 {
				break
			}
			prevLen := countFn()
			err = iterateSnapshotKeyInterval(
				reorgCtx, store, kv.PriorityLow, idxPrefix, version, cur, cut, scanBatchSize, consume,
			)
			if err != nil {
				break
			}
			cur = cut
			if countFn() >= batchCnt {
				break
			}
			gained := countFn() - prevLen
			if gained > 0 {
				need := batchCnt - countFn()
				scale := uint64((need*2+gained-1)/gained) + 1
				mult *= min(max(scale, 2), 8)
			} else {
				mult *= 8
			}
		}
	}
	if err == nil && cur.Cmp(end) < 0 && countFn() < batchCnt {
		err = iterateSnapshotKeyInterval(
			reorgCtx, store, kv.PriorityLow, idxPrefix, version, cur, end, scanBatchSize, consume,
		)
	}
	return err
}

func readUint56At(k kv.Key, offset int) uint64 {
	var v uint64
	for j := range 7 {
		v <<= 8
		if offset+j < len(k) {
			v |= uint64(k[offset+j])
		}
	}
	return v
}

// estimateScanWindow normalizes the observed [from, to] key distance to 1.5x of
// targetBatchCnt so retry-halved batches do not under-predict subsequent full batches.
func estimateScanWindow(from, to kv.Key, found, targetBatchCnt int) scanWindow {
	if found <= 0 || targetBatchCnt <= 0 || from.Cmp(to) >= 0 {
		return scanWindow{}
	}
	diff := 0
	for diff < len(from) && diff < len(to) && from[diff] == to[diff] {
		diff++
	}
	for diff >= len(from) && diff < len(to) && to[diff] == 0 {
		diff++
	}
	if diff >= len(to) {
		return scanWindow{}
	}
	lo := readUint56At(from, diff)
	hi := readUint56At(to, diff)
	if hi <= lo {
		return scanWindow{}
	}
	rawDelta := hi - lo
	hi128, lo128 := bits.Mul64(rawDelta, uint64(targetBatchCnt)*3)
	denom := uint64(found) * 2
	if hi128 >= denom {
		return scanWindow{}
	}
	scaled, _ := bits.Div64(hi128, lo128, denom)
	if scaled == 0 {
		scaled = 1
	}
	for scaled >= (1 << 56) {
		if diff == 0 {
			return scanWindow{}
		}
		diff--
		scaled = (scaled + 255) >> 8
	}
	return scanWindow{offset: diff, delta: scaled}
}

func (w scanWindow) nextUpperBound(cur kv.Key, mult uint64, end kv.Key) kv.Key {
	if !w.valid() || mult == 0 || cur.Cmp(end) >= 0 {
		return nil
	}
	offset := w.offset
	hi128, lo128 := bits.Mul64(w.delta, mult)
	for hi128 > 0 || lo128 >= (1<<56) {
		if offset == 0 {
			return nil
		}
		offset--
		var c uint64
		lo128, c = bits.Add64(lo128, 255, 0)
		hi128 += c
		lo128 = (lo128 >> 8) | (hi128 << 56)
		hi128 >>= 8
	}
	if lo128 == 0 {
		return nil
	}
	sum := readUint56At(cur, offset) + lo128
	cut := make(kv.Key, offset+7)
	copy(cut, cur[:min(len(cur), offset)])
	v := sum & ((1 << 56) - 1)
	for j := 6; j >= 0; j-- {
		cut[offset+j] = byte(v)
		v >>= 8
	}
	if sum >= (1 << 56) {
		c := byte(1)
		for j := offset - 1; j >= 0 && c > 0; j-- {
			next := uint16(cut[j]) + uint16(c)
			cut[j] = byte(next)
			c = byte(next >> 8)
		}
		if c > 0 {
			return nil
		}
	}
	if cut.Cmp(cur) <= 0 || cut.Cmp(end) >= 0 {
		return nil
	}
	return cut
}
