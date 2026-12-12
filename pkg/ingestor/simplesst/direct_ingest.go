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
	"context"
	"slices"
	"sort"
	"sync/atomic"

	"github.com/docker/go-units"
	"github.com/pingcap/tidb/pkg/ingestor/engineapi"
	tidbkv "github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/membuf"
)

const (
	defaultDirectSplitSize int64 = 96 * units.MiB
	defaultDirectSplitKeys int64 = 960_000
)

// DirectIngestFunc ingests a single-batch sorted in-memory engine directly
// without round-tripping through external object storage.
type DirectIngestFunc func(ctx context.Context, engine engineapi.Engine) error

func findWriterBounds(w *Writer, lowerBound, upperBound []byte) (startIdx, endIdx int) {
	locs := w.kvLocations
	n := len(locs)
	if len(lowerBound) > 0 {
		startIdx = sort.Search(n, func(i int) bool {
			return bytes.Compare(w.getKeyByLoc(&locs[i]), lowerBound) >= 0
		})
	}
	endIdx = n
	if len(upperBound) > 0 {
		endIdx = startIdx + sort.Search(n-startIdx, func(i int) bool {
			return bytes.Compare(w.getKeyByLoc(&locs[startIdx+i]), upperBound) >= 0
		})
	}
	return startIdx, endIdx
}

// inMemEngine implements engineapi.Engine directly over a sorted Writer buffer.
type inMemEngine struct {
	w             *Writer
	id            string
	startKey      []byte
	endKey        []byte
	totalKVSize   int64
	totalKVCount  int64
	importedSize  atomic.Int64
	importedCount atomic.Int64
	ts            uint64
	splitSize     int64
	splitKeys     int64
}

var (
	_ engineapi.Engine      = (*inMemEngine)(nil)
	_ engineapi.IngestData  = (*inMemEngine)(nil)
	_ engineapi.ForwardIter = (*inMemIter)(nil)
	_ engineapi.Engine      = (*mergedInMemEngine)(nil)
	_ engineapi.IngestData  = (*mergedInMemEngine)(nil)
	_ engineapi.ForwardIter = (*mergedInMemIter)(nil)
)

func newInMemEngine(w *Writer, ts uint64, splitSize, splitKeys int64) *inMemEngine {
	if splitSize <= 0 {
		splitSize = defaultDirectSplitSize
	}
	if splitKeys <= 0 {
		splitKeys = defaultDirectSplitKeys
	}
	firstKey := w.getKeyByLoc(&w.kvLocations[0])
	lastKey := w.getKeyByLoc(&w.kvLocations[len(w.kvLocations)-1])
	return &inMemEngine{
		w:            w,
		id:           "inmem-" + w.writerID,
		startKey:     tidbkv.Key(firstKey).Clone(),
		endKey:       tidbkv.Key(lastKey).Next(),
		totalKVSize:  w.kvSize,
		totalKVCount: int64(len(w.kvLocations)),
		ts:           ts,
		splitSize:    splitSize,
		splitKeys:    splitKeys,
	}
}

func (e *inMemEngine) ID() string {
	return e.id
}

func (e *inMemEngine) LoadIngestData(ctx context.Context, outCh chan<- engineapi.DataAndRanges) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case outCh <- engineapi.DataAndRanges{
		Data: e,
		SortedRanges: []engineapi.Range{
			{Start: e.startKey, End: e.endKey},
		},
	}:
		return nil
	}
}

func (e *inMemEngine) KVStatistics() (int64, int64) {
	return e.totalKVSize, e.totalKVCount
}

func (e *inMemEngine) ImportedStatistics() (int64, int64) {
	return e.importedSize.Load(), e.importedCount.Load()
}

func (*inMemEngine) ConflictInfo() engineapi.ConflictInfo {
	return engineapi.ConflictInfo{}
}

func (e *inMemEngine) GetKeyRange() ([]byte, []byte, error) {
	return e.startKey, e.endKey, nil
}

func (e *inMemEngine) GetRegionSplitKeys() ([][]byte, error) {
	numSplits := max(
		(e.totalKVSize+e.splitSize-1)/e.splitSize,
		(e.totalKVCount+e.splitKeys-1)/e.splitKeys,
	)
	n := len(e.w.kvLocations)
	if numSplits <= 1 || n <= 1 {
		return [][]byte{e.startKey, e.endKey}, nil
	}
	keys := make([][]byte, 0, numSplits+1)
	keys = append(keys, e.startKey)
	prev := e.startKey
	for i := int64(1); i < numSplits; i++ {
		idx := int(i * int64(n) / numSplits)
		if idx <= 0 || idx >= n {
			continue
		}
		k := e.w.getKeyByLoc(&e.w.kvLocations[idx])
		if bytes.Compare(k, prev) > 0 && bytes.Compare(k, e.endKey) < 0 {
			cloned := tidbkv.Key(k).Clone()
			keys = append(keys, cloned)
			prev = cloned
		}
	}
	keys = append(keys, e.endKey)
	return keys, nil
}

func (*inMemEngine) Close() error {
	return nil
}

func (e *inMemEngine) GetFirstAndLastKey(lowerBound, upperBound []byte) ([]byte, []byte, error) {
	startIdx, endIdx := findWriterBounds(e.w, lowerBound, upperBound)
	if startIdx >= endIdx {
		return nil, nil, nil
	}
	first := e.w.getKeyByLoc(&e.w.kvLocations[startIdx])
	last := e.w.getKeyByLoc(&e.w.kvLocations[endIdx-1])
	return first, last, nil
}

func (e *inMemEngine) NewIter(_ context.Context, lowerBound, upperBound []byte, _ *membuf.Pool) engineapi.ForwardIter {
	startIdx, endIdx := findWriterBounds(e.w, lowerBound, upperBound)
	return &inMemIter{
		w:        e.w,
		startIdx: startIdx,
		endIdx:   endIdx,
		curIdx:   startIdx - 1,
	}
}

func (e *inMemEngine) GetTS() uint64 {
	return e.ts
}

func (*inMemEngine) IncRef() {}
func (*inMemEngine) DecRef() {}

func (e *inMemEngine) Finish(totalBytes, totalCount int64) {
	e.importedSize.Add(totalBytes)
	e.importedCount.Add(totalCount)
}

type inMemIter struct {
	w        *Writer
	startIdx int
	endIdx   int
	curIdx   int
	curKey   []byte
	curVal   []byte
}

func (it *inMemIter) loadCur() {
	if it.curIdx >= it.startIdx && it.curIdx < it.endIdx {
		it.curKey, it.curVal = it.w.getKVByLoc(&it.w.kvLocations[it.curIdx])
	}
}

func (it *inMemIter) First() bool {
	it.curIdx = it.startIdx
	if it.curIdx < it.endIdx {
		it.loadCur()
		return true
	}
	return false
}

func (it *inMemIter) Valid() bool {
	return it.curIdx >= it.startIdx && it.curIdx < it.endIdx
}

func (it *inMemIter) Next() bool {
	it.curIdx++
	if it.curIdx < it.endIdx {
		it.loadCur()
		return true
	}
	return false
}

func (it *inMemIter) Key() []byte {
	return it.curKey
}

func (it *inMemIter) Value() []byte {
	return it.curVal
}

func (*inMemIter) Close() error {
	return nil
}

func (*inMemIter) Error() error {
	return nil
}

func (*inMemIter) ReleaseBuf() {}

// NewMergedInMemEngine creates an in-memory engineapi.Engine over one or more
// sorted Writers (each having called PrepareForDirectIngest). When multiple
// writers are provided, iterators k-way merge their sorted KV streams directly
// without writing to external storage.
func NewMergedInMemEngine(
	id string,
	writers []*Writer,
	ts uint64,
	checkDup bool,
	splitSize, splitKeys int64,
) engineapi.Engine {
	nonEmpty := make([]*Writer, 0, len(writers))
	for _, w := range writers {
		if w != nil && len(w.kvLocations) > 0 {
			nonEmpty = append(nonEmpty, w)
		}
	}
	if len(nonEmpty) == 0 {
		return nil
	}
	if len(nonEmpty) == 1 {
		return newInMemEngine(nonEmpty[0], ts, splitSize, splitKeys)
	}
	if splitSize <= 0 {
		splitSize = defaultDirectSplitSize
	}
	if splitKeys <= 0 {
		splitKeys = defaultDirectSplitKeys
	}
	var (
		minKey, maxKey []byte
		totalSize      int64
		totalCount     int64
	)
	for _, w := range nonEmpty {
		first := w.getKeyByLoc(&w.kvLocations[0])
		last := w.getKeyByLoc(&w.kvLocations[len(w.kvLocations)-1])
		if minKey == nil || bytes.Compare(first, minKey) < 0 {
			minKey = first
		}
		if maxKey == nil || bytes.Compare(last, maxKey) > 0 {
			maxKey = last
		}
		totalSize += w.kvSize
		totalCount += int64(len(w.kvLocations))
	}
	return &mergedInMemEngine{
		writers:      nonEmpty,
		id:           "inmem-" + id,
		startKey:     tidbkv.Key(minKey).Clone(),
		endKey:       tidbkv.Key(maxKey).Next(),
		totalKVSize:  totalSize,
		totalKVCount: totalCount,
		ts:           ts,
		checkDup:     checkDup,
		splitSize:    splitSize,
		splitKeys:    splitKeys,
	}
}

type mergedInMemEngine struct {
	writers       []*Writer
	id            string
	startKey      []byte
	endKey        []byte
	totalKVSize   int64
	totalKVCount  int64
	importedSize  atomic.Int64
	importedCount atomic.Int64
	ts            uint64
	checkDup      bool
	splitSize     int64
	splitKeys     int64
}

func (e *mergedInMemEngine) ID() string {
	return e.id
}

func (e *mergedInMemEngine) LoadIngestData(ctx context.Context, outCh chan<- engineapi.DataAndRanges) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case outCh <- engineapi.DataAndRanges{
		Data: e,
		SortedRanges: []engineapi.Range{
			{Start: e.startKey, End: e.endKey},
		},
	}:
		return nil
	}
}

func (e *mergedInMemEngine) KVStatistics() (int64, int64) {
	return e.totalKVSize, e.totalKVCount
}

func (e *mergedInMemEngine) ImportedStatistics() (int64, int64) {
	return e.importedSize.Load(), e.importedCount.Load()
}

func (*mergedInMemEngine) ConflictInfo() engineapi.ConflictInfo {
	return engineapi.ConflictInfo{}
}

func (e *mergedInMemEngine) GetKeyRange() ([]byte, []byte, error) {
	return e.startKey, e.endKey, nil
}

func (e *mergedInMemEngine) GetRegionSplitKeys() ([][]byte, error) {
	numSplits := max(
		(e.totalKVSize+e.splitSize-1)/e.splitSize,
		(e.totalKVCount+e.splitKeys-1)/e.splitKeys,
	)
	if numSplits <= 1 {
		return [][]byte{e.startKey, e.endKey}, nil
	}
	samplesPerWriter := min(int(numSplits)*8, 4096)
	samples := make([][]byte, 0, len(e.writers)*samplesPerWriter)
	for _, w := range e.writers {
		n := len(w.kvLocations)
		step := max(1, n/samplesPerWriter)
		for idx := 0; idx < n; idx += step {
			samples = append(samples, w.getKeyByLoc(&w.kvLocations[idx]))
		}
	}
	slices.SortFunc(samples, bytes.Compare)
	keys := make([][]byte, 0, numSplits+1)
	keys = append(keys, e.startKey)
	prev := e.startKey
	for i := int64(1); i < numSplits; i++ {
		idx := int(i * int64(len(samples)) / numSplits)
		if idx <= 0 || idx >= len(samples) {
			continue
		}
		k := samples[idx]
		if bytes.Compare(k, prev) > 0 && bytes.Compare(k, e.endKey) < 0 {
			cloned := tidbkv.Key(k).Clone()
			keys = append(keys, cloned)
			prev = cloned
		}
	}
	keys = append(keys, e.endKey)
	return keys, nil
}

func (*mergedInMemEngine) Close() error {
	return nil
}

func (e *mergedInMemEngine) GetFirstAndLastKey(lowerBound, upperBound []byte) ([]byte, []byte, error) {
	var first, last []byte
	for _, w := range e.writers {
		startIdx, endIdx := findWriterBounds(w, lowerBound, upperBound)
		if startIdx >= endIdx {
			continue
		}
		wf := w.getKeyByLoc(&w.kvLocations[startIdx])
		wl := w.getKeyByLoc(&w.kvLocations[endIdx-1])
		if first == nil || bytes.Compare(wf, first) < 0 {
			first = wf
		}
		if last == nil || bytes.Compare(wl, last) > 0 {
			last = wl
		}
	}
	return first, last, nil
}

func (e *mergedInMemEngine) NewIter(_ context.Context, lowerBound, upperBound []byte, _ *membuf.Pool) engineapi.ForwardIter {
	cursors := make([]mergeCursor, 0, len(e.writers))
	for _, w := range e.writers {
		startIdx, endIdx := findWriterBounds(w, lowerBound, upperBound)
		if startIdx < endIdx {
			cursors = append(cursors, mergeCursor{
				w:        w,
				startIdx: startIdx,
				endIdx:   endIdx,
				curIdx:   startIdx,
			})
		}
	}
	return &mergedInMemIter{
		cursors:  cursors,
		checkDup: e.checkDup,
	}
}

func (e *mergedInMemEngine) GetTS() uint64 {
	return e.ts
}

func (*mergedInMemEngine) IncRef() {}
func (*mergedInMemEngine) DecRef() {}

func (e *mergedInMemEngine) Finish(totalBytes, totalCount int64) {
	e.importedSize.Add(totalBytes)
	e.importedCount.Add(totalCount)
}

type mergeCursor struct {
	w        *Writer
	startIdx int
	endIdx   int
	curIdx   int
	key      []byte
	val      []byte
}

type mergedInMemIter struct {
	cursors  []mergeCursor
	active   int
	minIdx   int
	curKey   []byte
	curVal   []byte
	prevKey  []byte
	checkDup bool
	valid    bool
	err      error
}

func (it *mergedInMemIter) pickMin() bool {
	if it.active == 0 {
		it.valid = false
		return false
	}
	best := 0
	bestKey := it.cursors[0].key
	for i := 1; i < it.active; i++ {
		if bytes.Compare(it.cursors[i].key, bestKey) < 0 {
			best = i
			bestKey = it.cursors[i].key
		}
	}
	it.minIdx = best
	it.curKey = bestKey
	it.curVal = it.cursors[best].val
	if it.checkDup && it.prevKey != nil && bytes.Equal(it.prevKey, it.curKey) {
		it.err = common.ErrFoundDuplicateKeys.FastGenByArgs(slices.Clone(it.curKey), slices.Clone(it.curVal))
		it.valid = false
		return false
	}
	it.prevKey = it.curKey
	it.valid = true
	return true
}

func (it *mergedInMemIter) First() bool {
	it.err = nil
	it.prevKey = nil
	it.active = len(it.cursors)
	for i := range it.cursors {
		c := &it.cursors[i]
		c.curIdx = c.startIdx
		c.key, c.val = c.w.getKVByLoc(&c.w.kvLocations[c.curIdx])
	}
	return it.pickMin()
}

func (it *mergedInMemIter) Valid() bool {
	return it.valid
}

func (it *mergedInMemIter) Next() bool {
	if !it.valid {
		return false
	}
	c := &it.cursors[it.minIdx]
	c.curIdx++
	if c.curIdx < c.endIdx {
		c.key, c.val = c.w.getKVByLoc(&c.w.kvLocations[c.curIdx])
	} else {
		it.active--
		if it.minIdx < it.active {
			it.cursors[it.minIdx] = it.cursors[it.active]
		}
	}
	return it.pickMin()
}

func (it *mergedInMemIter) Key() []byte {
	return it.curKey
}

func (it *mergedInMemIter) Value() []byte {
	return it.curVal
}

func (*mergedInMemIter) Close() error {
	return nil
}

func (it *mergedInMemIter) Error() error {
	return it.err
}

func (*mergedInMemIter) ReleaseBuf() {}
