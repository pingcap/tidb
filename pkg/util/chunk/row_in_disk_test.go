// Copyright 2019 PingCAP, Inc.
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

package chunk

import (
	"bytes"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	errors2 "github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func genString() string {
	retStr := "西xi瓜gua"
	factor := rand.Intn(5)
	for range factor {
		retStr += retStr
	}

	return retStr
}

func initChunks(numChk, numRow int) ([]*Chunk, []*types.FieldType) {
	fields := []*types.FieldType{
		types.NewFieldType(mysql.TypeVarString),
		types.NewFieldType(mysql.TypeLonglong),
		types.NewFieldType(mysql.TypeVarString),
		types.NewFieldType(mysql.TypeLonglong),
		types.NewFieldType(mysql.TypeJSON),
	}

	chks := make([]*Chunk, 0, numChk)
	for chkIdx := range numChk {
		chk := NewChunkWithCapacity(fields, numRow)
		for rowIdx := range numRow {
			data := int64(chkIdx*numRow + rowIdx)
			chk.AppendString(0, genString())
			chk.AppendNull(1)
			chk.AppendNull(2)
			chk.AppendInt64(3, data)
			if chkIdx%2 == 0 {
				chk.AppendJSON(4, types.CreateBinaryJSON(genString()))
			} else {
				chk.AppendNull(4)
			}
		}
		chks = append(chks, chk)
	}
	return chks, fields
}

func TestDataInDiskByRows(t *testing.T) {
	numChk, numRow := 2, 2
	chks, fields := initChunks(numChk, numRow)
	l := NewDataInDiskByRows(fields)
	defer func() {
		err := l.Close()
		require.NoError(t, err)
		require.NotNil(t, l.dataFile.file)
		_, err = os.Stat(l.dataFile.file.Name())
		require.True(t, os.IsNotExist(err))
	}()
	for _, chk := range chks {
		err := l.Add(chk)
		assert.NoError(t, err)
	}
	require.True(t, strings.HasPrefix(l.dataFile.file.Name(), filepath.Join(os.TempDir(), "tidb_enable_tmp_storage_on_oom")))
	assert.Equal(t, numChk, l.NumChunks())
	assert.Greater(t, l.GetDiskTracker().BytesConsumed(), int64(0))

	for chkIdx := range numChk {
		for rowIdx := range numRow {
			row, err := l.GetRow(RowPtr{ChkIdx: uint32(chkIdx), RowIdx: uint32(rowIdx)})
			assert.NoError(t, err)
			assert.Equal(t, chks[chkIdx].GetRow(rowIdx).GetDatumRow(fields), row.GetDatumRow(fields))
		}
	}
}

func BenchmarkDataInDiskByRowsAdd(b *testing.B) {
	numChk, numRow := 1, 2
	chks, fields := initChunks(numChk, numRow)
	chk := chks[0]
	l := NewDataInDiskByRows(fields)
	defer l.Close()

	b.ResetTimer()
	for range b.N {
		err := l.Add(chk)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDataInDiskByRowsGetRow(b *testing.B) {
	numChk, numRow := 10000, 2
	chks, fields := initChunks(numChk, numRow)
	l := NewDataInDiskByRows(fields)
	defer l.Close()
	for _, chk := range chks {
		err := l.Add(chk)
		if err != nil {
			b.Fatal(err)
		}
	}
	rnd := rand.New(rand.NewSource(0))
	ptrs := make([]RowPtr, 0, b.N)
	for range min(b.N, 10000) {
		ptrs = append(ptrs, RowPtr{
			ChkIdx: rnd.Uint32() % uint32(numChk),
			RowIdx: rnd.Uint32() % uint32(numRow),
		})
	}
	for i := 10000; i < cap(ptrs); i++ {
		ptrs = append(ptrs, ptrs[i%10000])
	}
	b.ResetTimer()
	for i := range b.N {
		_, err := l.GetRow(ptrs[i])
		if err != nil {
			b.Fatal(err)
		}
	}
}

type listInDiskWriteDisk struct {
	DataInDiskByRows
}

func (l *diskFileReaderWriter) flushForTest() (err error) {
	err = l.file.Close()
	if err != nil {
		return
	}
	l.writer = nil
	// the l.disk is the underlying object of the l.w, it will be closed
	// after calling l.w.Close, we need to reopen it before reading rows.
	l.file, err = os.Open(l.file.Name())
	if err != nil {
		return errors2.Trace(err)
	}
	return nil
}

func newDataInDiskByRowsWriteDisk(fieldTypes []*types.FieldType) (*listInDiskWriteDisk, error) {
	l := listInDiskWriteDisk{*NewDataInDiskByRows(fieldTypes)}
	disk, err := os.CreateTemp(config.GetGlobalConfig().TempStoragePath, strconv.Itoa(l.diskTracker.Label()))
	if err != nil {
		return nil, err
	}
	l.dataFile.file = disk
	l.dataFile.writer = disk

	disk2, err := os.CreateTemp(config.GetGlobalConfig().TempStoragePath, "offset"+strconv.Itoa(l.diskTracker.Label()))
	if err != nil {
		return nil, err
	}
	l.offsetFile.file = disk2
	l.offsetFile.writer = disk2
	return &l, nil
}

func (l *listInDiskWriteDisk) GetRow(ptr RowPtr) (row Row, err error) {
	err = l.flushForTest()
	if err != nil {
		return
	}
	off, err := l.getOffset(ptr.ChkIdx, ptr.RowIdx)
	if err != nil {
		return
	}

	r := io.NewSectionReader(l.dataFile.file, off, l.dataFile.offWrite-off)
	format := rowInDisk{numCol: len(l.fieldTypes)}
	_, err = format.ReadFrom(r)
	if err != nil {
		return row, err
	}
	row, _ = format.toRow(l.fieldTypes, nil)
	return row, err
}

func (l *listInDiskWriteDisk) flushForTest() (err error) {
	err = l.dataFile.flushForTest()
	if err != nil {
		return err
	}
	return l.offsetFile.flushForTest()
}

func checkRow(t *testing.T, row1, row2 Row) {
	require.Equal(t, row2.GetString(0), row1.GetString(0))
	require.Equal(t, row2.GetInt64(1), row1.GetInt64(1))
	require.Equal(t, row2.GetString(2), row1.GetString(2))
	require.Equal(t, row2.GetInt64(3), row1.GetInt64(3))
	if !row1.IsNull(4) {
		require.Equal(t, row2.GetJSON(4).String(), row1.GetJSON(4).String())
	}
}

func testDataInDiskByRows(t *testing.T, concurrency int) {
	numChk, numRow := 10, 1000
	chks, fields := initChunks(numChk, numRow)
	lChecksum := NewDataInDiskByRows(fields)
	defer lChecksum.Close()
	lDisk, err := newDataInDiskByRowsWriteDisk(fields)
	require.NoError(t, err)
	defer lDisk.Close()
	for _, chk := range chks {
		err := lChecksum.Add(chk)
		require.NoError(t, err)
		err = lDisk.Add(chk)
		require.NoError(t, err)
	}

	var ptrs []RowPtr
	for i := range numChk {
		for j := range numRow {
			ptrs = append(ptrs, RowPtr{
				ChkIdx: uint32(i),
				RowIdx: uint32(j),
			})
		}
	}

	expectRows := make([]Row, 0, len(ptrs))
	for _, rowPtr := range ptrs {
		row, err := lDisk.GetRow(rowPtr)
		require.NoError(t, err)
		expectRows = append(expectRows, row)
	}

	wg := sync.WaitGroup{}
	wg.Add(concurrency)
	for range concurrency {
		go func() {
			for i, rowPtr := range ptrs {
				row, err := lChecksum.GetRow(rowPtr)
				require.NoError(t, err)
				checkRow(t, row, expectRows[i])
			}
			wg.Done()
		}()
	}
	wg.Wait()
}

func BenchmarkDataInDiskByRows_GetChunk(b *testing.B) {
	b.StopTimer()
	numChk, numRow := 10, 1000
	chks, fields := initChunks(numChk, numRow)
	l := NewDataInDiskByRows(fields)
	defer l.Close()
	for _, chk := range chks {
		_ = l.Add(chk)
	}

	b.StartTimer()
	for i := range b.N {
		v := i % numChk
		_, _ = l.GetChunk(v)
	}
}

func TestDataInDiskByRowsWithChecksum1(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Security.SpilledFileEncryptionMethod = config.SpilledFileEncryptionMethodPlaintext
	})
	testDataInDiskByRows(t, 1)
}

func TestDataInDiskByRowsWithChecksum2(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Security.SpilledFileEncryptionMethod = config.SpilledFileEncryptionMethodPlaintext
	})
	testDataInDiskByRows(t, 2)
}

func TestDataInDiskByRowsWithChecksum8(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Security.SpilledFileEncryptionMethod = config.SpilledFileEncryptionMethodPlaintext
	})
	testDataInDiskByRows(t, 8)
}

func TestDataInDiskByRowsWithChecksumReaderWithCache(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Security.SpilledFileEncryptionMethod = config.SpilledFileEncryptionMethodPlaintext
	})
	testReaderWithCache(t)
}

func TestDataInDiskByRowsWithChecksumReaderWithCacheNoFlush(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Security.SpilledFileEncryptionMethod = config.SpilledFileEncryptionMethodPlaintext
	})
	testReaderWithCacheNoFlush(t)
}

func TestDataInDiskByRowsWithChecksumAndEncrypt1(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Security.SpilledFileEncryptionMethod = config.SpilledFileEncryptionMethodAES128CTR
	})
	testDataInDiskByRows(t, 1)
}

func TestDataInDiskByRowsWithChecksumAndEncrypt2(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Security.SpilledFileEncryptionMethod = config.SpilledFileEncryptionMethodAES128CTR
	})
	testDataInDiskByRows(t, 2)
}

func TestDataInDiskByRowsWithChecksumAndEncrypt8(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Security.SpilledFileEncryptionMethod = config.SpilledFileEncryptionMethodAES128CTR
	})
	testDataInDiskByRows(t, 8)
}

func TestDataInDiskByRowsWithChecksumAndEncryptReaderWithCache(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Security.SpilledFileEncryptionMethod = config.SpilledFileEncryptionMethodAES128CTR
	})
	testReaderWithCache(t)
}

func TestDataInDiskByRowsWithChecksumAndEncryptReaderWithCacheNoFlush(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Security.SpilledFileEncryptionMethod = config.SpilledFileEncryptionMethodAES128CTR
	})
	testReaderWithCacheNoFlush(t)
}

// Following diagram describes the testdata we use to test:
// 4 B: checksum of this segment.
// 8 B: all columns' length, in the following example, we will only have one column.
// 1012 B: data in file. because max length of each segment is 1024, so we only have 1020B for user payload.
/*
           Data in File                                    Data in mem cache
 +------+------------------------------------------+ +-----------------------------+
 |      |    1020B payload                         | |                             |
 |4Bytes| +---------+----------------------------+ | |                             |
 |checksum|8B collen| 1012B user data            | | |  12B remained user data     |
 |      | +---------+----------------------------+ | |                             |
 |      |                                          | |                             |
 +------+------------------------------------------+ +-----------------------------+
*/
func testReaderWithCache(t *testing.T) {
	testData := "0123456789"
	buf := bytes.NewBuffer(nil)
	for range 102 {
		buf.WriteString(testData)
	}
	buf.WriteString("0123")

	field := []*types.FieldType{types.NewFieldType(mysql.TypeString)}
	chk := NewChunkWithCapacity(field, 1)
	chk.AppendString(0, buf.String())
	l := NewDataInDiskByRows(field)
	err := l.Add(chk)
	require.NoError(t, err)

	// Basic test for GetRow().
	row, err := l.GetRow(RowPtr{0, 0})
	require.NoError(t, err)
	require.Equal(t, chk.GetRow(0).GetDatumRow(field), row.GetDatumRow(field))

	checksumReader := l.dataFile.getReader()

	// Read all data.
	data := make([]byte, 1024)
	// Offset is 8, because we want to ignore col length.
	readCnt, err := checksumReader.ReadAt(data, 8)
	require.NoError(t, err)
	require.Equal(t, 1024, readCnt)
	require.Equal(t, buf.Bytes(), data)

	// Only read data of mem cache.
	data = make([]byte, 1024)
	readCnt, err = checksumReader.ReadAt(data, 1020)
	require.Equal(t, io.EOF, err)
	require.Equal(t, 12, readCnt)
	require.Equal(t, buf.Bytes()[1012:], data[:12])

	// Read partial data of mem cache.
	data = make([]byte, 1024)
	readCnt, err = checksumReader.ReadAt(data, 1025)
	require.Equal(t, io.EOF, err)
	require.Equal(t, 7, readCnt)
	require.Equal(t, buf.Bytes()[1017:], data[:7])

	// Read partial data from both file and mem cache.
	data = make([]byte, 1024)
	readCnt, err = checksumReader.ReadAt(data, 1010)
	require.Equal(t, io.EOF, err)
	require.Equal(t, 22, readCnt)
	require.Equal(t, buf.Bytes()[1002:], data[:22])

	// Offset is too large, so no data is read.
	data = make([]byte, 1024)
	readCnt, err = checksumReader.ReadAt(data, 1032)
	require.Equal(t, io.EOF, err)
	require.Equal(t, 0, readCnt)
	require.Equal(t, data, make([]byte, 1024))

	// Only read 1 byte from mem cache.
	data = make([]byte, 1024)
	readCnt, err = checksumReader.ReadAt(data, 1031)
	require.Equal(t, io.EOF, err)
	require.Equal(t, 1, readCnt)
	require.Equal(t, buf.Bytes()[1023:], data[:1])

	// Test user requested data is small.
	// Only request 10 bytes.
	data = make([]byte, 10)
	readCnt, err = checksumReader.ReadAt(data, 1010)
	require.NoError(t, err)
	require.Equal(t, 10, readCnt)
	require.Equal(t, buf.Bytes()[1002:1012], data)
}

// Here we test situations where size of data is small, so no data is flushed to disk.
func testReaderWithCacheNoFlush(t *testing.T) {
	testData := "0123456789"

	field := []*types.FieldType{types.NewFieldType(mysql.TypeString)}
	chk := NewChunkWithCapacity(field, 1)
	chk.AppendString(0, testData)
	l := NewDataInDiskByRows(field)
	err := l.Add(chk)
	require.NoError(t, err)

	// Basic test for GetRow().
	row, err := l.GetRow(RowPtr{0, 0})
	require.NoError(t, err)
	require.Equal(t, chk.GetRow(0).GetDatumRow(field), row.GetDatumRow(field))
	checksumReader := l.dataFile.getReader()

	// Read all data.
	data := make([]byte, 1024)
	// Offset is 8, because we want to ignore col length.
	readCnt, err := checksumReader.ReadAt(data, 8)
	require.Equal(t, io.EOF, err)
	require.Len(t, testData, readCnt)
	require.Equal(t, []byte(testData), data[:10])
}

// testGetRowLength checks that the row length derived from two adjacent offset
// entries matches the row as it was serialized, including at chunk boundaries
// and for the final row, whose end is the data file's write offset.
func testGetRowLength(t *testing.T) {
	fields := []*types.FieldType{
		types.NewFieldType(mysql.TypeLonglong),
		types.NewFieldType(mysql.TypeVarString),
		types.NewFieldType(mysql.TypeLonglong),
		types.NewFieldType(mysql.TypeVarString),
	}
	l := NewDataInDiskByRows(fields)
	defer func() { require.NoError(t, l.Close()) }()

	// Chunks of differing sizes so that chunk boundaries do not line up with any
	// particular row index, plus a single-row chunk.
	chunkSizes := []int{5, 1, 7}
	var wantLens []int64
	var wantStrs []string
	seq := 0
	for _, numRow := range chunkSizes {
		chk := NewChunkWithCapacity(fields, numRow)
		for range numRow {
			s := strings.Repeat("西瓜", seq%4)
			chk.AppendInt64(0, int64(seq))
			chk.AppendString(1, s)
			if seq%3 == 0 {
				chk.AppendNull(2)
			} else {
				chk.AppendInt64(2, int64(seq))
			}
			if seq%5 == 0 {
				chk.AppendNull(3)
			} else {
				chk.AppendString(3, strconv.Itoa(seq))
			}

			// Independently compute the serialized length: the size list plus the
			// raw bytes of every non-null column.
			row := chk.GetRow(chk.NumRows() - 1)
			rowLen := int64(8 * len(fields))
			for colIdx := range fields {
				if !row.IsNull(colIdx) {
					rowLen += int64(len(row.GetRaw(colIdx)))
				}
			}
			wantLens = append(wantLens, rowLen)
			wantStrs = append(wantStrs, s)
			seq++
		}
		require.NoError(t, l.Add(chk))
	}
	require.Equal(t, len(wantLens), l.Len())

	var totalLen int64
	globalIdx := 0
	for chkIdx, numRow := range chunkSizes {
		for rowIdx := range numRow {
			off, rowLen, err := l.getOffsetAndRowLen(uint32(chkIdx), uint32(rowIdx))
			require.NoError(t, err)
			require.Equalf(t, totalLen, off, "chunk %d row %d offset", chkIdx, rowIdx)
			require.Equalf(t, wantLens[globalIdx], rowLen, "chunk %d row %d length", chkIdx, rowIdx)

			// The row must also still decode to the values that were written.
			got, err := l.GetRow(RowPtr{ChkIdx: uint32(chkIdx), RowIdx: uint32(rowIdx)})
			require.NoError(t, err)
			require.Equalf(t, int64(globalIdx), got.GetInt64(0), "chunk %d row %d col0", chkIdx, rowIdx)
			require.Equalf(t, wantStrs[globalIdx], got.GetString(1), "chunk %d row %d col1", chkIdx, rowIdx)
			require.Equalf(t, globalIdx%3 == 0, got.IsNull(2), "chunk %d row %d col2 null", chkIdx, rowIdx)
			require.Equalf(t, globalIdx%5 == 0, got.IsNull(3), "chunk %d row %d col3 null", chkIdx, rowIdx)

			totalLen += rowLen
			globalIdx++
		}
	}
	// The lengths must exactly tile the data file, leaving no gap after the last row.
	require.Equal(t, l.dataFile.offWrite, totalLen)
}

func TestDataInDiskByRowsGetRowLength(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Security.SpilledFileEncryptionMethod = config.SpilledFileEncryptionMethodPlaintext
	})
	testGetRowLength(t)
}

func TestDataInDiskByRowsGetRowLengthWithEncrypt(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Security.SpilledFileEncryptionMethod = config.SpilledFileEncryptionMethodAES128CTR
	})
	testGetRowLength(t)
}

// BenchmarkDataInDiskByRowsGetRowAndAppendToChunk reads single rows the way the
// probe side of a spilled join does, reusing one destination chunk so that the
// result is not dominated by allocating a chunk per row.
func BenchmarkDataInDiskByRowsGetRowAndAppendToChunk(b *testing.B) {
	for _, numCol := range []int{8, 32} {
		b.Run(strconv.Itoa(numCol)+"cols", func(b *testing.B) {
			const numRow = 64
			fields := make([]*types.FieldType, 0, numCol)
			for range numCol {
				fields = append(fields, types.NewFieldType(mysql.TypeLonglong))
			}
			src := NewChunkWithCapacity(fields, numRow)
			for rowIdx := range numRow {
				for colIdx := range numCol {
					src.AppendInt64(colIdx, int64(rowIdx*100+colIdx))
				}
			}
			l := NewDataInDiskByRows(fields)
			defer l.Close()
			if err := l.Add(src); err != nil {
				b.Fatal(err)
			}

			dst := NewChunkWithCapacity(fields, 1024)
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				if dst.IsFull() {
					dst.Reset()
				}
				if _, _, err := l.GetRowAndAppendToChunk(RowPtr{RowIdx: uint32(i % numRow)}, dst); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// testGetRowConcurrentNullFixedColumn reads rows from several goroutines that
// share one DataInDiskByRows, with a fixed-length column that alternates
// between NULL and non-NULL. A non-NULL fixed cell feeds col.elemBuf, which
// outlives the read because AppendNull reads it to pad the fixed-width slot and
// Chunk.Reset does not clear it, so toRow must not leave elemBuf aliasing the
// row buffer that GetRowAndAppendToChunk recycles.
func testGetRowConcurrentNullFixedColumn(t *testing.T) {
	const numRow = 512
	fields := []*types.FieldType{
		types.NewFieldType(mysql.TypeLonglong),
		types.NewFieldType(mysql.TypeVarString),
	}
	chk := NewChunkWithCapacity(fields, numRow)
	for i := range numRow {
		if i%2 == 0 {
			chk.AppendNull(0)
		} else {
			chk.AppendInt64(0, int64(i))
		}
		chk.AppendString(1, "0123456789abcdef")
	}
	l := NewDataInDiskByRows(fields)
	defer func() { require.NoError(t, l.Close()) }()
	require.NoError(t, l.Add(chk))

	const concurrency = 8
	wg := sync.WaitGroup{}
	wg.Add(concurrency)
	for w := range concurrency {
		go func(w int) {
			defer wg.Done()
			dst := NewChunkWithCapacity(fields, 64)
			for round := range 20 {
				for i := range numRow {
					if dst.IsFull() {
						dst.Reset()
					}
					idx := (i + w*7 + round) % numRow
					row, _, err := l.GetRowAndAppendToChunk(RowPtr{RowIdx: uint32(idx)}, dst)
					if err != nil {
						t.Error(err)
						return
					}
					if row.IsNull(0) != (idx%2 == 0) {
						t.Errorf("row %d: unexpected null state", idx)
						return
					}
					if !row.IsNull(0) && row.GetInt64(0) != int64(idx) {
						t.Errorf("row %d: got %d", idx, row.GetInt64(0))
						return
					}
				}
			}
		}(w)
	}
	wg.Wait()
}

func TestDataInDiskByRowsGetRowConcurrentNullFixedColumn(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Security.SpilledFileEncryptionMethod = config.SpilledFileEncryptionMethodPlaintext
	})
	testGetRowConcurrentNullFixedColumn(t)
}

func TestDataInDiskByRowsGetRowConcurrentNullFixedColumnWithEncrypt(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Security.SpilledFileEncryptionMethod = config.SpilledFileEncryptionMethodAES128CTR
	})
	testGetRowConcurrentNullFixedColumn(t)
}
