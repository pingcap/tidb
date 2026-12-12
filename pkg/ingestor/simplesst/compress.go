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

package simplesst

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"slices"
	"sync"

	"github.com/klauspost/compress/s2"
	"github.com/pingcap/tidb/pkg/objstore/objectio"
)

const (
	// s2BlockMagic marks a self-describing S2-compressed KV block in a simplesst file.
	// Its upper 32 bits are 0xFFFFFFFF, which cannot collide with any valid KV keyLen
	// (bounded well below 1 GiB by byteReader.readNBytes).
	s2BlockMagic      uint64 = 0xFFFF_FFFF_5332_424B // 0xFFFFFFFF + "S2BK"
	s2BlockHeaderSize        = 16                    // 8B magic + 4B compLen + 4B rawLen
	s2MaxBlockSize           = 1 << 30               // 1 GiB safety bound
)

// s2BlockWriter buffers raw encoded KV records for the current RangeProperty,
// compresses each completed block with S2, and records the exact compressed
// byte offset in RangePropertiesCollector so S3 range seeks remain O(1).
// If a block is incompressible, it transparently writes raw uncompressed bytes.
type s2BlockWriter struct {
	dataWriter objectio.Writer
	rc         *RangePropertiesCollector
	offset     uint64
	rawBuf     []byte
	compBuf    []byte
}

func newS2BlockWriter(dataWriter objectio.Writer, rc *RangePropertiesCollector) *s2BlockWriter {
	return &s2BlockWriter{
		dataWriter: dataWriter,
		rc:         rc,
		rawBuf:     make([]byte, 0, 1<<20),
	}
}

func (bw *s2BlockWriter) writeEncodedKV(ctx context.Context, encodedKV []byte) error {
	keyLen := binary.BigEndian.Uint64(encodedKV[:LengthBytes])
	key := encodedKV[2*LengthBytes : 2*LengthBytes+keyLen]

	if bw.rc != nil {
		if len(bw.rc.currProp.FirstKey) == 0 {
			bw.rc.currProp.FirstKey = slices.Clone(key)
		}
		bw.rc.currProp.LastKey = key
		bw.rc.currProp.Size += uint64(len(encodedKV) - 2*LengthBytes)
		bw.rc.currProp.Keys++
	}

	bw.rawBuf = append(bw.rawBuf, encodedKV...)

	shouldFlush := false
	if bw.rc != nil {
		shouldFlush = bw.rc.currProp.Size >= bw.rc.propSizeDist || bw.rc.currProp.Keys >= bw.rc.propKeysDist
	} else if len(bw.rawBuf) >= 1<<20 {
		shouldFlush = true
	}
	if shouldFlush {
		return bw.flushBlock(ctx)
	}
	return nil
}

func (bw *s2BlockWriter) flushBlock(ctx context.Context) error {
	if len(bw.rawBuf) == 0 {
		return nil
	}
	rawLen := len(bw.rawBuf)
	// Ensure LastKey does not alias rawBuf or caller's transient buffer after flush.
	if bw.rc != nil && bw.rc.currProp.Keys > 0 {
		bw.rc.currProp.LastKey = slices.Clone(bw.rc.currProp.LastKey)
	}

	// Only compress when rawLen fits uint32 and block is large enough to benefit.
	if rawLen >= 256 && rawLen <= s2MaxBlockSize {
		need := s2BlockHeaderSize + s2.MaxEncodedLen(rawLen)
		if cap(bw.compBuf) < need {
			bw.compBuf = make([]byte, need)
		} else {
			bw.compBuf = bw.compBuf[:need]
		}
		comp := s2.Encode(bw.compBuf[s2BlockHeaderSize:], bw.rawBuf)
		if len(comp)+s2BlockHeaderSize < rawLen {
			binary.BigEndian.PutUint64(bw.compBuf[0:8], s2BlockMagic)
			binary.BigEndian.PutUint32(bw.compBuf[8:12], uint32(len(comp)))
			binary.BigEndian.PutUint32(bw.compBuf[12:16], uint32(rawLen))
			total := s2BlockHeaderSize + len(comp)
			if _, err := bw.dataWriter.Write(ctx, bw.compBuf[:total]); err != nil {
				return err
			}
			bw.offset += uint64(total)
			bw.finalizeProp()
			bw.rawBuf = bw.rawBuf[:0]
			return nil
		}
	}

	// Fallback: write raw uncompressed bytes directly (KVReader auto-detects).
	if _, err := bw.dataWriter.Write(ctx, bw.rawBuf); err != nil {
		return err
	}
	bw.offset += uint64(rawLen)
	bw.finalizeProp()
	bw.rawBuf = bw.rawBuf[:0]
	return nil
}

func (bw *s2BlockWriter) finalizeProp() {
	if bw.rc == nil || bw.rc.currProp.Keys == 0 {
		return
	}
	newProp := *bw.rc.currProp
	bw.rc.props = append(bw.rc.props, &newProp)
	bw.rc.currProp.FirstKey = nil
	bw.rc.currProp.LastKey = nil
	bw.rc.currProp.Offset = bw.offset
	bw.rc.currProp.Keys = 0
	bw.rc.currProp.Size = 0
}

func (bw *s2BlockWriter) finish(ctx context.Context) error {
	return bw.flushBlock(ctx)
}

type kvSortItem struct {
	hint uint64
	idx  uint32
}

func readKeyHintAt(key []byte, prefixLen int) uint64 {
	if prefixLen >= len(key) {
		return 0
	}
	rem := key[prefixLen:]
	if len(rem) >= 8 {
		return binary.BigEndian.Uint64(rem[:8])
	}
	var buf [8]byte
	copy(buf[:], rem)
	return binary.BigEndian.Uint64(buf[:])
}

func lsdRadixSortItems(items, tmp []kvSortItem, xorMask uint64) []kvSortItem {
	src := items
	dst := tmp
	for shift := uint(0); shift < 64; shift += 8 {
		if (xorMask>>shift)&0xff == 0 {
			continue
		}
		var counts [256]int
		for i := range src {
			counts[(src[i].hint>>shift)&0xff]++
		}
		var total int
		for b := range 256 {
			c := counts[b]
			counts[b] = total
			total += c
		}
		for i := range src {
			b := (src[i].hint >> shift) & 0xff
			dst[counts[b]] = src[i]
			counts[b]++
		}
		src, dst = dst, src
	}
	return src
}

// SortKVPairs sorts kvs in ascending Key order using an O(N) sorted fast-check
// followed by a common-prefix 8-byte key-hint LSD radix sort (parallelized across
// concurrency goroutines for large batches). If checkDup is true, it returns the
// index of the first duplicate pair in the sorted slice, or -1 if none.
func SortKVPairs(kvs []KVPair, concurrency int, checkDup bool) (dupIdx int) {
	n := len(kvs)
	if n <= 1 {
		return -1
	}

	// Single O(N) pass: check already-sorted AND compute exact common prefix length.
	alreadySorted := true
	firstDup := -1
	firstKey := kvs[0].Key
	prefixLen := len(firstKey)
	maxKeyLen := len(firstKey)
	for i := 1; i < n; i++ {
		k := kvs[i].Key
		if len(k) > maxKeyLen {
			maxKeyLen = len(k)
		}
		if alreadySorted {
			c := bytes.Compare(kvs[i-1].Key, k)
			if c > 0 {
				alreadySorted = false
			} else if c == 0 && firstDup < 0 {
				firstDup = i - 1
			}
		}
		if prefixLen > 0 {
			limit := min(prefixLen, len(k))
			j := 0
			for j < limit && firstKey[j] == k[j] {
				j++
			}
			prefixLen = j
		}
	}
	if alreadySorted {
		if checkDup {
			return firstDup
		}
		return -1
	}

	exactHints := maxKeyLen <= prefixLen+8

	// Small slice fast path: sort directly without allocating auxiliary index array.
	if n < 256 {
		slices.SortFunc(kvs, func(a, b KVPair) int {
			return bytes.Compare(a.Key[prefixLen:], b.Key[prefixLen:])
		})
		if checkDup {
			for i := 1; i < n; i++ {
				if bytes.Equal(kvs[i-1].Key, kvs[i].Key) {
					return i - 1
				}
			}
		}
		return -1
	}

	items := make([]kvSortItem, n)
	firstHint := readKeyHintAt(kvs[0].Key, prefixLen)
	var xorMask uint64
	for i := range n {
		h := readKeyHintAt(kvs[i].Key, prefixLen)
		items[i] = kvSortItem{hint: h, idx: uint32(i)}
		xorMask |= h ^ firstHint
	}

	var sortedItems []kvSortItem
	// Parallel MSB bucketing by highest varying byte when batch is large and multi-core.
	if n >= 65536 && concurrency > 1 && xorMask != 0 {
		// Find highest varying byte (0..7, where 7 is MSB).
		msbShift := uint(56)
		for msbShift > 0 && (xorMask>>msbShift)&0xff == 0 {
			msbShift -= 8
		}
		var counts [256]int
		for i := range items {
			counts[(items[i].hint>>msbShift)&0xff]++
		}
		var offsets [256]int
		total := 0
		for b := range 256 {
			offsets[b] = total
			total += counts[b]
		}
		bucketed := make([]kvSortItem, n)
		pos := offsets
		for i := range items {
			b := (items[i].hint >> msbShift) & 0xff
			bucketed[pos[b]] = items[i]
			pos[b]++
		}
		// Remaining varying mask below msbShift.
		subMask := xorMask & ^(uint64(0xff) << msbShift)

		// Process non-empty buckets in parallel, reusing items as scratch space.
		workers := min(concurrency, 256)
		bucketCh := make(chan int, 256)
		for b := range 256 {
			if counts[b] > 1 {
				bucketCh <- b
			}
		}
		close(bucketCh)

		var wg sync.WaitGroup
		wg.Add(workers)
		for range workers {
			go func() {
				defer wg.Done()
				for b := range bucketCh {
					start := offsets[b]
					end := start + counts[b]
					sub := bucketed[start:end]
					scratch := items[start:end]
					if subMask != 0 {
						if len(sub) < 64 {
							slices.SortFunc(sub, func(a, b kvSortItem) int {
								return cmp.Compare(a.hint, b.hint)
							})
						} else {
							res := lsdRadixSortItems(sub, scratch, subMask)
							if &res[0] != &sub[0] {
								copy(sub, res)
							}
						}
					}
					if !exactHints {
						resolveHintTies(sub, kvs, prefixLen)
					}
				}
			}()
		}
		wg.Wait()
		sortedItems = bucketed
	} else {
		tmp := make([]kvSortItem, n)
		sortedItems = lsdRadixSortItems(items, tmp, xorMask)
		if !exactHints {
			resolveHintTies(sortedItems, kvs, prefixLen)
		}
	}

	// Permute kvs into sorted order in a single linear pass.
	sorted := make([]KVPair, n)
	for i, it := range sortedItems {
		sorted[i] = kvs[it.idx]
	}
	copy(kvs, sorted)

	if checkDup {
		for i := 1; i < n; i++ {
			if bytes.Equal(kvs[i-1].Key, kvs[i].Key) {
				return i - 1
			}
		}
	}
	return -1
}

func resolveHintTies(items []kvSortItem, kvs []KVPair, prefixLen int) {
	tailOff := prefixLen + 8
	for i := 0; i < len(items); {
		j := i + 1
		h := items[i].hint
		for j < len(items) && items[j].hint == h {
			j++
		}
		if j-i > 1 {
			slices.SortFunc(items[i:j], func(a, b kvSortItem) int {
				ka, kb := kvs[a.idx].Key, kvs[b.idx].Key
				if len(ka) >= tailOff && len(kb) >= tailOff {
					return bytes.Compare(ka[tailOff:], kb[tailOff:])
				}
				return bytes.Compare(ka[prefixLen:], kb[prefixLen:])
			})
		}
		i = j
	}
}
