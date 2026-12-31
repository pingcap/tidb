// Copyright 2021 PingCAP, Inc.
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
	"fmt"
	"hash"
	"hash/fnv"
	"testing"
	"unsafe"

	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

func initBuildChunk(numRows int) (*chunk.Chunk, []*types.FieldType) {
	numCols := 6
	colTypes := make([]*types.FieldType, 0, numCols)
	colTypes = append(colTypes, types.NewFieldTypeBuilder().SetType(mysql.TypeLonglong).BuildP())
	colTypes = append(colTypes, types.NewFieldTypeBuilder().SetType(mysql.TypeLonglong).BuildP())
	colTypes = append(colTypes, types.NewFieldTypeBuilder().SetType(mysql.TypeVarchar).BuildP())
	colTypes = append(colTypes, types.NewFieldTypeBuilder().SetType(mysql.TypeVarchar).BuildP())
	colTypes = append(colTypes, types.NewFieldTypeBuilder().SetType(mysql.TypeNewDecimal).BuildP())
	colTypes = append(colTypes, types.NewFieldTypeBuilder().SetType(mysql.TypeJSON).BuildP())

	oldChk := chunk.NewChunkWithCapacity(colTypes, numRows)
	for i := range numRows {
		str := fmt.Sprintf("%d.12345", i)
		oldChk.AppendNull(0)
		oldChk.AppendInt64(1, int64(i))
		oldChk.AppendString(2, str)
		oldChk.AppendString(3, str)
		oldChk.AppendMyDecimal(4, types.NewDecFromStringForTest(str))
		oldChk.AppendJSON(5, types.CreateBinaryJSON(str))
	}
	return oldChk, colTypes
}

func initProbeChunk(numRows int) (*chunk.Chunk, []*types.FieldType) {
	numCols := 3
	colTypes := make([]*types.FieldType, 0, numCols)
	colTypes = append(colTypes, types.NewFieldTypeBuilder().SetType(mysql.TypeLonglong).BuildP())
	colTypes = append(colTypes, types.NewFieldTypeBuilder().SetType(mysql.TypeLonglong).BuildP())
	colTypes = append(colTypes, types.NewFieldTypeBuilder().SetType(mysql.TypeVarchar).BuildP())

	oldChk := chunk.NewChunkWithCapacity(colTypes, numRows)
	for i := range numRows {
		str := fmt.Sprintf("%d.12345", i)
		oldChk.AppendNull(0)
		oldChk.AppendInt64(1, int64(i))
		oldChk.AppendString(2, str)
	}
	return oldChk, colTypes
}

type hashCollision struct {
	count int
}

func (h *hashCollision) Sum64() uint64 {
	h.count++
	return 0
}
func (h hashCollision) Write(p []byte) (n int, err error) { return len(p), nil }
func (h hashCollision) Reset()                            {}
func (h hashCollision) Sum(b []byte) []byte               { panic("not implemented") }
func (h hashCollision) Size() int                         { panic("not implemented") }
func (h hashCollision) BlockSize() int                    { panic("not implemented") }

func TestHashRowContainer(t *testing.T) {
	stateContainer := &hashRowContainer{
		hashTable:        &unsafeHashTable{length: 2},
		hashNANullBucket: &hashNANullBucket{entries: []*naEntry{{}, {}, {}}},
	}
	require.Equal(t, uint64(5), stateContainer.hashStateRows())

	hashFunc := fnv.New64
	rowContainer, copiedRC := testHashRowContainer(t, hashFunc, false)
	require.Equal(t, int64(0), rowContainer.stat.probeCollision)
	// On windows time.Now() is imprecise, the elapse time may equal 0
	require.True(t, rowContainer.stat.buildTableElapse >= 0)
	require.Equal(t, rowContainer.stat.probeCollision, copiedRC.stat.probeCollision)
	require.Equal(t, rowContainer.stat.buildTableElapse, copiedRC.stat.buildTableElapse)

	rowContainer, copiedRC = testHashRowContainer(t, hashFunc, true)
	require.Equal(t, int64(0), rowContainer.stat.probeCollision)
	require.True(t, rowContainer.stat.buildTableElapse >= 0)
	require.Equal(t, rowContainer.stat.probeCollision, copiedRC.stat.probeCollision)
	require.Equal(t, rowContainer.stat.buildTableElapse, copiedRC.stat.buildTableElapse)

	h := &hashCollision{count: 0}
	hashFuncCollision := func() hash.Hash64 {
		return h
	}
	rowContainer, copiedRC = testHashRowContainer(t, hashFuncCollision, false)
	require.True(t, h.count > 0)
	require.True(t, rowContainer.stat.probeCollision > int64(0))
	require.True(t, rowContainer.stat.buildTableElapse >= 0)
	require.Equal(t, rowContainer.stat.probeCollision, copiedRC.stat.probeCollision)
	require.Equal(t, rowContainer.stat.buildTableElapse, copiedRC.stat.buildTableElapse)
}

func testHashRowContainer(t *testing.T, hashFunc func() hash.Hash64, spill bool) (originRC, copiedRC *hashRowContainer) {
	sctx := mock.NewContext()
	var err error
	numRows := 10

	chk0, colTypes := initBuildChunk(numRows)
	chk1, _ := initBuildChunk(numRows)

	hCtx := &HashContext{
		AllTypes:  colTypes[1:3],
		KeyColIdx: []int{1, 2},
	}
	hCtx.HasNull = make([]bool, numRows)
	for range numRows {
		hCtx.HashVals = append(hCtx.HashVals, hashFunc())
	}
	rowContainer := newHashRowContainer(sctx, hCtx, colTypes)
	copiedRC = rowContainer.ShallowCopy()
	tracker := rowContainer.GetMemTracker()
	tracker.SetLabel(memory.LabelForBuildSideResult)
	if spill {
		tracker.SetBytesLimit(1)
		rowContainer.rowContainer.ActionSpillForTest().Action(tracker)
	}
	err = rowContainer.PutChunk(chk0, nil)
	require.NoError(t, err)
	err = rowContainer.PutChunk(chk1, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(20), rowContainer.hashStateRows())
	rowContainer.ActionSpill().(*chunk.SpillDiskAction).WaitForTest()
	require.Equal(t, spill, rowContainer.AlreadySpilledSafeForTest())
	require.Equal(t, spill, rowContainer.rowContainer.GetMemTracker().BytesConsumed() == 0)
	require.Equal(t, !spill, rowContainer.rowContainer.GetMemTracker().BytesConsumed() > 0)
	require.True(t, rowContainer.GetMemTracker().BytesConsumed() > 0) // hashtable need memory
	if rowContainer.AlreadySpilledSafeForTest() {
		require.NotNil(t, rowContainer.GetDiskTracker())
		require.True(t, rowContainer.GetDiskTracker().BytesConsumed() > 0)
	}

	probeChk, probeColType := initProbeChunk(2)
	probeRow := probeChk.GetRow(1)
	probeCtx := &HashContext{
		AllTypes:  probeColType[1:3],
		KeyColIdx: []int{1, 2},
	}
	probeCtx.HasNull = make([]bool, 1)
	probeCtx.HashVals = append(hCtx.HashVals, hashFunc())
	matched, _, err := rowContainer.GetMatchedRowsAndPtrs(hCtx.HashVals[1].Sum64(), probeRow, probeCtx, nil, nil, false)
	require.NoError(t, err)
	require.Equal(t, 2, len(matched))
	require.Equal(t, chk0.GetRow(1).GetDatumRow(colTypes), matched[0].GetDatumRow(colTypes))
	require.Equal(t, chk1.GetRow(1).GetDatumRow(colTypes), matched[1].GetDatumRow(colTypes))
	return rowContainer, copiedRC
}

func BenchmarkGetMatchedRowsAndPtrs(b *testing.B) {
	// Go 1.27.3 can keep up to four candidate RowPtrs on the stack.
	for _, n := range []int{1, 4, 5} {
		b.Run(fmt.Sprintf("matches=%d", n), func(b *testing.B) {
			fields := []*types.FieldType{types.NewFieldType(mysql.TypeLonglong)}
			chk := chunk.NewChunkWithCapacity(fields, n)
			for range n {
				chk.AppendInt64(0, 1)
			}
			h := &HashContext{AllTypes: fields, KeyColIdx: []int{0}}
			h.useOneIntKey = canCompareOneIntKey(fields, fields)
			require.True(b, h.useOneIntKey)
			rc := newHashRowContainer(mock.NewContext(), h, fields)
			b.Cleanup(func() { require.NoError(b, rc.Close()) })
			require.NoError(b, rc.PutChunk(chk, nil))

			// Reuse the output buffer to isolate allocations made by the probe.
			key, row := h.HashVals[0].Sum64(), chk.GetRow(0)
			buf := make([]chunk.Row, 0, n)
			b.ReportAllocs()
			for b.Loop() {
				rows, _, err := rc.GetMatchedRowsAndPtrs(key, row, h, buf, nil, false)
				if err != nil || len(rows) != n {
					b.Fatalf("expected %d matches, got %d, err %v", n, len(rows), err)
				}
			}
		})
	}
}

func concurrentMapHashTableTrackedMemoryUsage(m *concurrentMapHashTable) int64 {
	memoryUsage := int64(unsafe.Sizeof(concurrentMapHashTable{})) + int64(len(m.hashMap))*int64(unsafe.Sizeof(concurrentMapShared{}))
	for _, shard := range m.hashMap {
		memoryUsage += int64(shard.items.Bytes)
	}
	memoryUsage += int64(unsafe.Sizeof(entryStore{}))
	for _, store := range m.entryStore.slices {
		memoryUsage += int64(unsafe.Sizeof(entry{})) * int64(cap(store))
	}
	return memoryUsage
}

func concurrentMapHashTableRealMemoryUsage(m *concurrentMapHashTable) int64 {
	memoryUsage := int64(unsafe.Sizeof(concurrentMapHashTable{})) + int64(len(m.hashMap))*int64(unsafe.Sizeof(uintptr(0))+unsafe.Sizeof(concurrentMapShared{}))
	for _, shard := range m.hashMap {
		memoryUsage += int64(shard.items.RealBytes())
	}
	memoryUsage += int64(unsafe.Sizeof(entryStore{}))
	for _, store := range m.entryStore.slices {
		memoryUsage += int64(unsafe.Sizeof(entry{})) * int64(cap(store))
	}
	return memoryUsage
}

func TestConcurrentMapHashTableMemoryUsage(t *testing.T) {
	m := NewConcurrentMapHashTable()
	require.Equal(t, concurrentMapHashTableTrackedMemoryUsage(m), m.memDelta)
	// Note: Now concurrentMapHashTable doesn't support inserting in parallel.
	for i := range 6656 {
		// Add entry to map.
		m.Put(uint64(i*ShardCount), chunk.RowPtr{ChkIdx: uint32(i), RowIdx: uint32(i)})
	}
	require.Len(t, m.entryStore.slices, 7)
	for idx, capacity := range []int{64, 128, 256, 512, 1024, 2048, 4096} {
		require.Equal(t, capacity, cap(m.entryStore.slices[idx]))
	}
	trackedMapMemoryUsage := int64(0)
	realMapMemoryUsage := int64(0)
	for _, shard := range m.hashMap {
		trackedMapMemoryUsage += int64(shard.items.Bytes)
		realMapMemoryUsage += int64(shard.items.RealBytes())
	}
	require.GreaterOrEqual(t, trackedMapMemoryUsage, realMapMemoryUsage*75/100)
	require.Equal(t, concurrentMapHashTableTrackedMemoryUsage(m), m.GetAndCleanMemoryDelta())
	require.Greater(t, concurrentMapHashTableRealMemoryUsage(m), int64(0))
	require.Equal(t, int64(0), m.GetAndCleanMemoryDelta())
}

func TestMatchSingleIntegerJoinKey(t *testing.T) {
	sc := mock.NewContext().GetSessionVars().StmtCtx
	signed := types.NewFieldType(mysql.TypeLonglong)
	unsigned := types.NewFieldType(mysql.TypeLonglong)
	unsigned.SetFlag(mysql.UnsignedFlag)
	fields := []*types.FieldType{types.NewFieldType(mysql.TypeLong), signed, unsigned}
	chk := chunk.NewChunkWithCapacity(fields, 4)
	for i := range fields {
		chk.AppendNull(i)
		chk.AppendInt64(i, 0)
		chk.AppendInt64(i, 42)
		if i == 2 {
			chk.AppendUint64(i, ^uint64(0))
		} else {
			chk.AppendInt64(i, -1)
		}
	}
	for bi, b := range fields {
		build := &HashContext{AllTypes: fields[bi : bi+1], KeyColIdx: []int{bi}}
		rc := &hashRowContainer{sc: sc, hCtx: build}
		for pi, p := range fields {
			probe := &HashContext{AllTypes: fields[pi : pi+1], KeyColIdx: []int{pi}}
			build.useOneIntKey = canCompareOneIntKey(build.AllTypes, probe.AllTypes)
			require.Equal(t, (bi == 2) == (pi == 2), build.useOneIntKey)
			for i := range chk.NumRows() {
				for j := range chk.NumRows() {
					br, pr := chk.GetRow(i), chk.GetRow(j)
					want, err := codec.EqualChunkRow(sc.TypeCtx(), br, build.AllTypes, build.KeyColIdx, pr, probe.AllTypes, probe.KeyColIdx)
					require.NoError(t, err)
					got, err := rc.matchJoinKey(br, pr, probe)
					require.NoError(t, err)
					require.Equalf(t, want, got, "build=%s row %d, probe=%s row %d", b, i, p, j)
				}
			}
		}
	}
}
