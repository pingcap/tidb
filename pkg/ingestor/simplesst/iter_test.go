// Copyright 2023 PingCAP, Inc.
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
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math/rand"
	"runtime"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/ingestor/testutils"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/membuf"
	"github.com/pingcap/tidb/pkg/objstore"
	"github.com/pingcap/tidb/pkg/objstore/objectio"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
)

func readerMemoryForConcurrency(concurrency int) int64 {
	return int64(concurrency * ConcurrentReaderBufferSizePerConc)
}

func TestMergeKVIter(t *testing.T) {
	ctx := context.Background()
	memStore := objstore.NewMemStorage()
	filenames := []string{"/test1", "/test2", "/test3"}
	data := [][][2]string{
		{},
		{{"key1", "value1"}, {"key3", "value3"}},
		{{"key2", "value2"}},
	}
	for i, filename := range filenames {
		writer, err := memStore.Create(ctx, filename, nil)
		require.NoError(t, err)
		rc := &RangePropertiesCollector{
			propSizeDist: 100,
			propKeysDist: 2,
		}
		rc.Reset()
		kvStore := NewKeyValueStore(ctx, writer, rc)
		for _, kv := range data[i] {
			err = kvStore.addEncodedData(getEncodedData([]byte(kv[0]), []byte(kv[1])))
			require.NoError(t, err)
		}
		kvStore.Finish()
		err = writer.Close(ctx)
		require.NoError(t, err)
	}

	trackStore := &testutils.TrackOpenMemStorage{MemStorage: memStore}
	iter, err := NewMergeKVIter(
		ctx,
		filenames,
		[]uint64{0, 0, 0},
		trackStore,
		5,
		true,
		readerMemoryForConcurrency(256),
	)
	require.NoError(t, err)
	// close one empty file immediately in NewMergeKVIter
	require.EqualValues(t, 2, trackStore.Opened.Load())

	got := make([][2]string, 0, 3)
	require.True(t, iter.Next())
	got = append(got, [2]string{string(iter.Key()), string(iter.Value())})
	require.True(t, iter.Next())
	got = append(got, [2]string{string(iter.Key()), string(iter.Value())})
	require.True(t, iter.Next())
	got = append(got, [2]string{string(iter.Key()), string(iter.Value())})
	require.False(t, iter.Next())
	require.NoError(t, iter.Error())

	expected := [][2]string{
		{"key1", "value1"},
		{"key2", "value2"},
		{"key3", "value3"},
	}
	require.Equal(t, expected, got)
	err = iter.Close()
	require.NoError(t, err)
	require.EqualValues(t, 0, trackStore.Opened.Load())

	iter, err = NewMergeKVIter(
		ctx,
		filenames,
		[]uint64{0, 0, 0},
		trackStore,
		5,
		true,
		0,
	)
	require.NoError(t, err)
	require.False(t, iter.iter.checkHotspot)
	got = got[:0]
	for iter.Next() {
		got = append(got, [2]string{string(iter.Key()), string(iter.Value())})
	}
	require.NoError(t, iter.Error())
	require.Equal(t, expected, got)
	require.NoError(t, iter.Close())
	require.EqualValues(t, 0, trackStore.Opened.Load())
}

func TestOneUpstream(t *testing.T) {
	ctx := context.Background()
	memStore := objstore.NewMemStorage()
	filenames := []string{"/test1"}
	data := [][][2]string{
		{{"key1", "value1"}, {"key2", "value2"}, {"key3", "value3"}},
	}
	for i, filename := range filenames {
		writer, err := memStore.Create(ctx, filename, nil)
		require.NoError(t, err)
		rc := &RangePropertiesCollector{
			propSizeDist: 100,
			propKeysDist: 2,
		}
		rc.Reset()
		kvStore := NewKeyValueStore(ctx, writer, rc)
		for _, kv := range data[i] {
			err = kvStore.addEncodedData(getEncodedData([]byte(kv[0]), []byte(kv[1])))
			require.NoError(t, err)
		}
		kvStore.Finish()
		err = writer.Close(ctx)
		require.NoError(t, err)
	}

	trackStore := &testutils.TrackOpenMemStorage{MemStorage: memStore}
	iter, err := NewMergeKVIter(
		ctx,
		filenames,
		[]uint64{0, 0, 0},
		trackStore,
		5,
		true,
		readerMemoryForConcurrency(256),
	)
	require.NoError(t, err)
	require.EqualValues(t, 1, trackStore.Opened.Load())

	got := make([][2]string, 0, 3)
	require.True(t, iter.Next())
	got = append(got, [2]string{string(iter.Key()), string(iter.Value())})
	require.True(t, iter.Next())
	got = append(got, [2]string{string(iter.Key()), string(iter.Value())})
	require.True(t, iter.Next())
	got = append(got, [2]string{string(iter.Key()), string(iter.Value())})
	require.False(t, iter.Next())
	require.NoError(t, iter.Error())

	expected := [][2]string{
		{"key1", "value1"},
		{"key2", "value2"},
		{"key3", "value3"},
	}
	require.Equal(t, expected, got)
	err = iter.Close()
	require.NoError(t, err)
	require.EqualValues(t, 0, trackStore.Opened.Load())
}

func TestAllEmpty(t *testing.T) {
	ctx := context.Background()
	memStore := objstore.NewMemStorage()
	filenames := []string{"/test1", "/test2"}
	for _, filename := range filenames {
		writer, err := memStore.Create(ctx, filename, nil)
		require.NoError(t, err)
		err = writer.Close(ctx)
		require.NoError(t, err)
	}

	trackStore := &testutils.TrackOpenMemStorage{MemStorage: memStore}
	iter, err := NewMergeKVIter(
		ctx,
		[]string{filenames[0]},
		[]uint64{0},
		trackStore,
		5,
		false,
		readerMemoryForConcurrency(256),
	)
	require.NoError(t, err)
	require.EqualValues(t, 0, trackStore.Opened.Load())
	require.False(t, iter.Next())
	require.NoError(t, iter.Error())
	require.NoError(t, iter.Close())

	iter, err = NewMergeKVIter(
		ctx,
		filenames,
		[]uint64{0, 0},
		trackStore,
		5,
		false,
		readerMemoryForConcurrency(256),
	)
	require.NoError(t, err)
	require.EqualValues(t, 0, trackStore.Opened.Load())
	require.False(t, iter.Next())
	require.NoError(t, iter.Close())
}

func TestCorruptContent(t *testing.T) {
	ctx := context.Background()
	memStore := objstore.NewMemStorage()
	filenames := []string{"/test1", "/test2"}
	data := [][][2]string{
		{{"key1", "value1"}, {"key3", "value3"}},
		{{"key2", "value2"}},
	}
	for i, filename := range filenames {
		writer, err := memStore.Create(ctx, filename, nil)
		require.NoError(t, err)
		rc := &RangePropertiesCollector{
			propSizeDist: 100,
			propKeysDist: 2,
		}
		rc.Reset()
		kvStore := NewKeyValueStore(ctx, writer, rc)
		for _, kv := range data[i] {
			err = kvStore.addEncodedData(getEncodedData([]byte(kv[0]), []byte(kv[1])))
			require.NoError(t, err)
		}
		kvStore.Finish()
		if i == 0 {
			_, err = writer.Write(ctx, []byte("corrupt"))
			require.NoError(t, err)
		}
		err = writer.Close(ctx)
		require.NoError(t, err)
	}

	trackStore := &testutils.TrackOpenMemStorage{MemStorage: memStore}
	iter, err := NewMergeKVIter(
		ctx,
		filenames,
		[]uint64{0, 0, 0},
		trackStore,
		5,
		true,
		readerMemoryForConcurrency(256),
	)
	require.NoError(t, err)
	require.EqualValues(t, 2, trackStore.Opened.Load())

	got := make([][2]string, 0, 3)
	require.True(t, iter.Next())
	got = append(got, [2]string{string(iter.Key()), string(iter.Value())})
	require.True(t, iter.Next())
	got = append(got, [2]string{string(iter.Key()), string(iter.Value())})
	require.True(t, iter.Next())
	got = append(got, [2]string{string(iter.Key()), string(iter.Value())})
	require.False(t, iter.Next())
	require.ErrorIs(t, iter.Error(), io.ErrUnexpectedEOF)

	expected := [][2]string{
		{"key1", "value1"},
		{"key2", "value2"},
		{"key3", "value3"},
	}
	require.Equal(t, expected, got)
	err = iter.Close()
	require.NoError(t, err)
	require.EqualValues(t, 0, trackStore.Opened.Load())
}

func TestMergeIterSwitchMode(t *testing.T) {
	seed := time.Now().Unix()
	rng := rand.New(rand.NewSource(seed))
	t.Logf("seed: %d", seed)

	testMergeIterSwitchMode(t, rng, func(key []byte, i int) []byte {
		_, err := rng.Read(key)
		require.NoError(t, err)
		return key
	})
	t.Log("success one case")
	testMergeIterSwitchMode(t, rng, func(key []byte, i int) []byte {
		_, err := rng.Read(key)
		require.NoError(t, err)
		binary.BigEndian.PutUint64(key, uint64(i))
		return key
	})
	t.Log("success two cases")
	testMergeIterSwitchMode(t, rng, func(key []byte, i int) []byte {
		_, err := rng.Read(key)
		require.NoError(t, err)
		if (i/100000)%2 == 0 {
			binary.BigEndian.PutUint64(key, uint64(i)<<40)
		}
		return key
	})
}

func testMergeIterSwitchMode(t *testing.T, rng *rand.Rand, f func([]byte, int) []byte) {
	st, clean := NewS3WithBucketAndPrefix(t, "test", "prefix/")
	defer clean()

	// Prepare
	writer := NewWriterBuilder().
		SetPropKeysDistance(100).
		SetMemorySizeLimit(512*1024).
		Build(st, "testprefix", "0")

	ConcurrentReaderBufferSizePerConc = 4 * 1024

	kvCount := 500000
	keySize := 100
	valueSize := 10
	kvs := make([]common.KvPair, 1)
	kvs[0] = common.KvPair{
		Key: make([]byte, keySize),
		Val: make([]byte, valueSize),
	}
	for i := range kvCount {
		kvs[0].Key = f(kvs[0].Key, i)
		_, err := rng.Read(kvs[0].Val[0:])
		require.NoError(t, err)
		err = writer.WriteRow(context.Background(), kvs[0].Key, kvs[0].Val, nil)
		require.NoError(t, err)
	}
	err := writer.Close(context.Background())
	require.NoError(t, err)

	dataNames, _, err := getKVAndStatFilesByScan(context.Background(), st, "testprefix")
	require.NoError(t, err)

	offsets := make([]uint64, len(dataNames))

	iter, err := NewMergeKVIter(
		context.Background(),
		dataNames,
		offsets,
		st,
		2048,
		true,
		readerMemoryForConcurrency(256),
	)
	require.NoError(t, err)

	for iter.Next() {
	}
	err = iter.Close()
	require.NoError(t, err)
}

type eofReader struct {
	objectio.Reader
}

func (r eofReader) Seek(_ int64, _ int) (int64, error) {
	return 0, nil
}

func (r eofReader) Read(_ []byte) (int, error) {
	return 0, io.EOF
}

func TestReadAfterCloseConnReader(t *testing.T) {
	ctx := context.Background()

	reader := &byteReader{
		ctx:           ctx,
		storageReader: eofReader{},
		smallBuf:      []byte{0, 255, 255, 255, 255, 255, 255, 255},
		curBufOffset:  8,
		logger:        logutil.Logger(ctx),
	}
	reader.curBuf = [][]byte{reader.smallBuf}
	pool := membuf.NewPool()
	reader.concurrentReader.largeBufferPool = pool.NewBuffer()
	reader.concurrentReader.store = objstore.NewMemStorage()

	// set current reader to concurrent reader, and then close it
	reader.concurrentReader.now = true
	err := reader.switchConcurrentMode(false)
	require.NoError(t, err)

	wrapKVReader := &KVReader{byteReader: reader}
	_, _, err = wrapKVReader.NextKV()
	require.ErrorIs(t, err, io.EOF)
}

func TestHotspot(t *testing.T) {
	oldConcurrentReaderBufferSize := ConcurrentReaderBufferSizePerConc
	ConcurrentReaderBufferSizePerConc = 26
	t.Cleanup(func() {
		ConcurrentReaderBufferSizePerConc = oldConcurrentReaderBufferSize
	})
	require.Equal(t, 0, getConcurrentReaderConcurrency(25))
	require.Equal(t, 1, getConcurrentReaderConcurrency(26))
	require.Equal(t, 256, getConcurrentReaderConcurrency(readerMemoryForConcurrency(300)))

	ctx := context.Background()
	store := objstore.NewMemStorage()

	// 2 files, check hotspot is 0 -> nil -> 1 -> 0 -> 1
	keys := [][]string{
		{"key00", "key01", "key02", "key06", "key07"},
		{"key03", "key04", "key05", "key08", "key09"},
	}
	value := make([]byte, 5)
	filenames := []string{"/test0", "/test1"}
	for i, filename := range filenames {
		writer, err := store.Create(ctx, filename, nil)
		require.NoError(t, err)
		rc := &RangePropertiesCollector{
			propSizeDist: 100,
			propKeysDist: 2,
		}
		rc.Reset()
		kvStore := NewKeyValueStore(ctx, writer, rc)
		for _, k := range keys[i] {
			err = kvStore.addEncodedData(getEncodedData([]byte(k), value))
			require.NoError(t, err)
		}
		kvStore.Finish()
		err = writer.Close(ctx)
		require.NoError(t, err)
	}
	cappedIter, err := NewMergeKVIter(
		ctx,
		filenames,
		make([]uint64, len(filenames)),
		store,
		26,
		true,
		readerMemoryForConcurrency(300),
	)
	require.NoError(t, err)
	for _, reader := range cappedIter.iter.readers {
		require.Equal(t, concurrentReaderTotalConcurrency, reader.r.byteReader.concurrentReader.concurrency)
	}
	require.NoError(t, cappedIter.Close())

	// readerBufSize = 8+5+8+5, every KV will cause reload
	iter, err := NewMergeKVIter(
		ctx,
		filenames,
		make([]uint64, len(filenames)),
		store,
		26,
		true,
		readerMemoryForConcurrency(4),
	)
	require.NoError(t, err)
	iter.iter.checkHotspotPeriod = 2
	// after read key00 and key01 from reader_0, it becomes hotspot
	require.True(t, iter.Next())
	require.Equal(t, "key00", string(iter.Key()))
	require.True(t, iter.Next())
	require.Equal(t, "key01", string(iter.Key()))
	require.True(t, iter.Next())
	r0 := &iter.iter.readers[0].r.byteReader.concurrentReader
	require.True(t, r0.expected)
	require.True(t, r0.now)
	require.Equal(t, int64(4*ConcurrentReaderBufferSizePerConc), r0.largeBufferPool.TotalSize())
	r1 := &iter.iter.readers[1].r.byteReader.concurrentReader
	require.False(t, r1.expected)
	require.False(t, r1.now)
	// after read key02 and key03 from reader_0 and reader_1, no hotspot
	require.Equal(t, "key02", string(iter.Key()))
	require.True(t, iter.Next())
	require.Equal(t, "key03", string(iter.Key()))
	require.True(t, iter.Next())
	require.False(t, r0.expected)
	require.False(t, r0.now)
	require.False(t, r1.expected)
	require.False(t, r1.now)
	// after read key04 and key05 from reader_1, it becomes hotspot
	require.Equal(t, "key04", string(iter.Key()))
	require.True(t, iter.Next())
	require.Equal(t, "key05", string(iter.Key()))
	require.True(t, iter.Next())
	require.False(t, r0.expected)
	require.False(t, r0.now)
	require.True(t, r1.expected)
	require.True(t, r1.now)
	// after read key06 and key07 from reader_0, it becomes hotspot
	require.Equal(t, "key06", string(iter.Key()))
	require.True(t, iter.Next())
	require.Equal(t, "key07", string(iter.Key()))
	require.True(t, iter.Next())
	require.Nil(t, iter.iter.readers[0])
	require.False(t, r1.expected)
	require.False(t, r1.now)
	// after read key08 and key09 from reader_1, it becomes hotspot
	require.Equal(t, "key08", string(iter.Key()))
	require.True(t, iter.Next())
	require.Equal(t, "key09", string(iter.Key()))
	require.False(t, iter.Next())
	require.Nil(t, iter.iter.readers[1])

	require.NoError(t, iter.Error())
}

func TestMemoryUsageWhenHotspotChange(t *testing.T) {
	backup := ConcurrentReaderBufferSizePerConc
	ConcurrentReaderBufferSizePerConc = 100 * 1024 * 1024 // 100MB, make memory leak more obvious
	t.Cleanup(func() {
		ConcurrentReaderBufferSizePerConc = backup
	})

	getMemoryInUse := func() uint64 {
		runtime.GC()
		s := runtime.MemStats{}
		runtime.ReadMemStats(&s)
		return s.HeapInuse
	}

	ctx := context.Background()
	dir := t.TempDir()
	store, err := objstore.NewLocalStorage(dir)
	require.NoError(t, err)

	// check if we will leak 100*100MB = 1GB memory
	cur := 0
	largeChunk := make([]byte, 10*1024*1024)
	filenames := make([]string, 0, 10)
	for i := range 10 {
		filename := fmt.Sprintf("/test%06d", i)
		filenames = append(filenames, filename)
		writer, err := store.Create(ctx, filename, nil)
		require.NoError(t, err)
		rc := &RangePropertiesCollector{
			propSizeDist: 100,
			propKeysDist: 2,
		}
		rc.Reset()
		kvStore := NewKeyValueStore(ctx, writer, rc)
		for range 1000 {
			key := fmt.Sprintf("key%06d", cur)
			val := fmt.Sprintf("value%06d", cur)
			err = kvStore.addEncodedData(getEncodedData([]byte(key), []byte(val)))
			require.NoError(t, err)
			cur++
		}
		for j := 0; j <= 12; j++ {
			key := fmt.Sprintf("key999%06d", cur+j)
			err = kvStore.addEncodedData(getEncodedData([]byte(key), largeChunk))
			require.NoError(t, err)
		}
		err = writer.Close(ctx)
		require.NoError(t, err)
	}

	beforeMem := getMemoryInUse()

	iter, err := NewMergeKVIter(
		ctx,
		filenames,
		make([]uint64, len(filenames)),
		store,
		1024,
		true,
		readerMemoryForConcurrency(16),
	)
	require.NoError(t, err)
	iter.iter.checkHotspotPeriod = 10
	i := 0
	for cur > 0 {
		cur--
		require.True(t, iter.Next())
		require.Equal(t, fmt.Sprintf("key%06d", i), string(iter.Key()))
		require.Equal(t, fmt.Sprintf("value%06d", i), string(iter.Value()))
		i++
	}

	afterMem := getMemoryInUse()
	t.Logf("memory usage: %d -> %d", beforeMem, afterMem)
	delta := afterMem - beforeMem
	// before the fix, delta is about 7.5GB
	require.Less(t, delta, uint64(4*1024*1024*1024))
	_ = iter.Close()
}

type myInt int

func (m myInt) sortKey() []byte {
	return []byte{byte(m)}
}

func (m myInt) cloneInnerFields() {}

func (m myInt) len() int { return 1 }

type intReader struct {
	ints   []int
	refCnt *atomic.Int64
}

const errInt = -1

func (i *intReader) path() string { return "" }

func (i *intReader) next() (myInt, error) {
	if len(i.ints) == 0 {
		return 0, io.EOF
	}
	ret := i.ints[0]
	i.ints = i.ints[1:]
	if ret == errInt {
		return 0, fmt.Errorf("mock error")
	}
	return myInt(ret), nil
}

func (i *intReader) switchConcurrentMode(bool) error { return nil }

func (i *intReader) close() error {
	i.refCnt.Dec()
	return nil
}

func buildOpener(in [][]int, refCnt *atomic.Int64) []readerOpenerFn[myInt, *intReader] {
	ret := make([]readerOpenerFn[myInt, *intReader], 0, len(in))
	for _, ints := range in {
		ret = append(ret, func() (**intReader, error) {
			refCnt.Inc()
			r := &intReader{ints, refCnt}
			return &r, nil
		})
	}
	return ret
}

func TestLimitSizeMergeIter(t *testing.T) {
	ctx := context.Background()
	refCnt := atomic.NewInt64(0)
	readerOpeners := buildOpener([][]int{
		{1, 2, 3}, {4, 5, 6}, {7, 8, 9},
	}, refCnt)
	weight := []int64{1, 1, 1}

	oneToNine := []int{1, 2, 3, 4, 5, 6, 7, 8, 9}
	for limit := int64(1); limit <= 4; limit++ {
		refCnt.Store(0)
		i, err := newLimitSizeMergeIter(ctx, readerOpeners, weight, limit)
		require.NoError(t, err)
		var got []int
		ok, _ := i.next()
		for ok {
			got = append(got, int(i.curr))
			require.LessOrEqual(t, refCnt.Load(), limit)
			ok, _ = i.next()
		}
		require.NoError(t, i.err)
		require.Equal(t, oneToNine, got)

		// check it can return error
		for errIdx := 1; errIdx <= 9; errIdx++ {
			nums := make([]int, 9)
			for i := range nums {
				nums[i] = i + 1
				if nums[i] == errIdx {
					nums[i] = errInt
				}
			}
			readerOpeners := buildOpener([][]int{nums[:3], nums[3:6], nums[6:]}, refCnt)
			i, err = newLimitSizeMergeIter(ctx, readerOpeners, weight, limit)
			if err != nil {
				require.EqualError(t, err, "mock error")
				continue
			}
			var got []int
			ok, _ = i.next()
			for ok {
				got = append(got, int(i.curr))
				ok, _ = i.next()
			}
			require.ErrorContains(t, i.err, "mock error")
			require.Less(t, len(got), 9)
		}
	}
}

func TestLimitSizeMergeIterDiffWeight(t *testing.T) {
	ctx := context.Background()
	refCnt := atomic.NewInt64(0)
	readerOpeners := buildOpener([][]int{
		{1, 4, 7}, {2, 5}, {3},
		{10},
		{11, 14, 17}, {12, 15}, {13},
	}, refCnt)
	weight := []int64{
		1, 1, 1,
		3,
		1, 1, 1,
	}
	limit := int64(3)

	expected := []int{1, 2, 3, 4, 5, 7, 10, 11, 12, 13, 14, 15, 17}
	expectedRefCnt := []int64{3, 3, 3, 2, 2, 1, 1, 3, 3, 3, 2, 2, 1}
	iter, err := newLimitSizeMergeIter(ctx, readerOpeners, weight, limit)
	require.NoError(t, err)
	for i, exp := range expected {
		ok, _ := iter.next()
		require.True(t, ok)
		require.Equal(t, exp, int(iter.curr), "i: %d", i)
		require.Equal(t, expectedRefCnt[i], refCnt.Load(), "i: %d", i)
	}

	ok, _ := iter.next()
	require.False(t, ok)
	require.NoError(t, iter.err)
	require.Equal(t, int64(0), refCnt.Load())
}

type slowOpenStorage struct {
	*objstore.MemStorage
	sleep   time.Duration
	openCnt atomic.Int32
}

func (s *slowOpenStorage) Open(
	ctx context.Context,
	filePath string,
	o *storeapi.ReaderOption,
) (objectio.Reader, error) {
	time.Sleep(s.sleep)
	s.openCnt.Inc()
	return s.MemStorage.Open(ctx, filePath, o)
}

type asyncFailStorage struct {
	storeapi.Storage
	failingPaths map[string]struct{}
	openStarted  chan struct{}
	continueOpen chan struct{}
}

func (s *asyncFailStorage) Open(
	ctx context.Context,
	filePath string,
	o *storeapi.ReaderOption,
) (objectio.Reader, error) {
	if _, ok := s.failingPaths[filePath]; ok {
		s.openStarted <- struct{}{}
		<-s.continueOpen
		return nil, fmt.Errorf("injected open failure for %s", filePath)
	}
	return s.Storage.Open(ctx, filePath, o)
}

func TestMergePropBaseIter(t *testing.T) {
	// this test should be finished around 1 second. However, due to CI is not
	// stable, we don't check the time.
	oneOpenSleep := time.Second

	fileNum := 16
	filenames := make([]string, fileNum)
	for i := range filenames {
		filenames[i] = fmt.Sprintf("/test%06d", i)
	}
	ctx := context.Background()
	store := &slowOpenStorage{
		MemStorage: objstore.NewMemStorage(),
		sleep:      oneOpenSleep,
	}
	for i, filename := range filenames {
		writer, err := store.Create(ctx, filename, nil)
		require.NoError(t, err)
		prop := &RangeProperty{FirstKey: []byte{byte(i)}}
		buf := encodeMultiProps(nil, []*RangeProperty{prop})
		_, err = writer.Write(ctx, buf)
		require.NoError(t, err)
		err = writer.Close(ctx)
		require.NoError(t, err)
	}

	multiStat := MultipleFilesStat{MaxOverlappingNum: 1}
	for _, f := range filenames {
		multiStat.Filenames = append(multiStat.Filenames, [2]string{"", f})
	}
	iter, err := newMergePropBaseIter(ctx, multiStat, store)
	require.NoError(t, err)
	for i := range fileNum {
		p, err := iter.next()
		require.NoError(t, err)
		require.EqualValues(t, i, p.FirstKey[0])
	}

	_, err = iter.next()
	require.ErrorIs(t, err, io.EOF)
	require.EqualValues(t, fileNum, store.openCnt.Load())
}

func TestMergePropBaseIterCloseWithAsyncOpenError(t *testing.T) {
	const readerLimit = 32
	const fileNum = readerLimit * 2

	ctx := context.Background()
	memStore := objstore.NewMemStorage()
	failingPaths := make(map[string]struct{}, readerLimit)
	filenames := make([]string, fileNum)
	for i := range filenames {
		filename := fmt.Sprintf("/test%06d", i)
		filenames[i] = filename
		if i >= readerLimit {
			failingPaths[filename] = struct{}{}
			continue
		}

		writer, err := memStore.Create(ctx, filename, nil)
		require.NoError(t, err)
		buf := encodeMultiProps(nil, []*RangeProperty{{FirstKey: []byte{byte(i)}}})
		_, err = writer.Write(ctx, buf)
		require.NoError(t, err)
		require.NoError(t, writer.Close(ctx))
	}

	store := &asyncFailStorage{
		Storage:      memStore,
		failingPaths: failingPaths,
		openStarted:  make(chan struct{}, readerLimit),
		continueOpen: make(chan struct{}),
	}
	multiStat := MultipleFilesStat{MaxOverlappingNum: readerLimit - 1}
	for _, filename := range filenames {
		multiStat.Filenames = append(multiStat.Filenames, [2]string{"", filename})
	}

	iter, err := newMergePropBaseIter(ctx, multiStat, store)
	require.NoError(t, err)
	for range readerLimit {
		<-store.openStarted
	}

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- iter.close()
	}()
	<-iter.closeCh
	close(store.continueOpen)
	require.NoError(t, <-closeDone)
}

func TestMergePropBaseIterReaderCleanup(t *testing.T) {
	for _, tc := range []struct {
		name     string
		fileNum  int
		failPath string
		empty    bool
	}{
		{name: "early close after producer exits", fileNum: 4},
		{name: "initial open fails with full pre-open queue", fileNum: 7, failPath: "/test0"},
		{name: "replacement open fails with full pre-open queue", fileNum: 7, failPath: "/test2", empty: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			tracked := &testutils.TrackOpenMemStorage{MemStorage: objstore.NewMemStorage()}
			multiStat := MultipleFilesStat{MaxOverlappingNum: 1}
			for i := range tc.fileNum {
				path := fmt.Sprintf("/test%d", i)
				multiStat.Filenames = append(multiStat.Filenames, [2]string{"", path})
				data := encodeMultiProps(nil, []*RangeProperty{{FirstKey: []byte{byte(i)}}})
				if tc.empty && i == 0 {
					data = nil
				}
				require.NoError(t, tracked.WriteFile(ctx, path, data))
			}
			if tc.failPath == "" {
				iter, err := newMergePropBaseIter(ctx, multiStat, tracked)
				require.NoError(t, err)
				// All pre-opens fit in the queue, so the producer can exit before close.
				iter.wg.Wait()
				require.EqualValues(t, tc.fileNum, tracked.Opened.Load())
				require.NoError(t, iter.close())
				require.Zero(t, tracked.Opened.Load())
				return
			}

			store := &asyncFailStorage{
				Storage:      tracked,
				failingPaths: map[string]struct{}{tc.failPath: {}},
				openStarted:  make(chan struct{}, 1),
				continueOpen: make(chan struct{}),
			}
			type result struct {
				iter *mergePropBaseIter
				err  error
			}
			done := make(chan result, 1)
			go func() {
				iter, err := newMergePropBaseIter(ctx, multiStat, store)
				done <- result{iter, err}
			}()
			<-store.openStarted
			// With limit=2, three async tasks fill the queue and block the producer.
			filled := false
			for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); {
				if tracked.TotalOpened.Load() >= 4 {
					filled = true
					break
				}
				runtime.Gosched()
			}
			close(store.continueOpen)
			var got result
			select {
			case got = <-done:
			case <-time.After(10 * time.Second):
				t.Fatal("iterator construction did not return")
			}
			// Clean up the old implementation too, so a failing regression does not
			// leave a producer behind. It must not be the caller's responsibility.
			if got.iter != nil {
				defer func() {
					close(got.iter.closeCh)
					got.iter.wg.Wait()
					if got.iter.iter != nil {
						_ = got.iter.iter.close()
					}
				}()
			}
			require.True(t, filled, "pre-open queue did not fill")
			require.ErrorContains(t, got.err, "injected open failure")
			require.Zero(t, tracked.Opened.Load())
			require.Nil(t, got.iter)
		})
	}
}

func TestEmptyBaseReader4LimitSizeMergeIter(t *testing.T) {
	fileNum := 100
	filenames := make([]string, fileNum)
	for i := range filenames {
		filenames[i] = fmt.Sprintf("/test%06d", i)
	}
	ctx := context.Background()
	store := &slowOpenStorage{
		MemStorage: objstore.NewMemStorage(),
	}
	// empty file so reader will be closed at init
	for _, filename := range filenames {
		writer, err := store.Create(ctx, filename, nil)
		require.NoError(t, err)
		err = writer.Close(ctx)
		require.NoError(t, err)
	}

	multiStat := MultipleFilesStat{MaxOverlappingNum: 1}
	for _, f := range filenames {
		multiStat.Filenames = append(multiStat.Filenames, [2]string{"", f})
	}
	iter, err := newMergePropBaseIter(ctx, multiStat, store)
	require.NoError(t, err)

	_, err = iter.next()
	require.ErrorIs(t, err, io.EOF)
	require.EqualValues(t, fileNum, store.openCnt.Load())
}

func TestCloseLimitSizeMergeIterHalfway(t *testing.T) {
	fileNum := 10000
	filenames := make([]string, fileNum)
	for i := range filenames {
		filenames[i] = fmt.Sprintf("/test%06d", i)
	}
	ctx := context.Background()
	store := &testutils.TrackOpenMemStorage{MemStorage: objstore.NewMemStorage()}

	for i, filename := range filenames {
		writer, err := store.Create(ctx, filename, nil)
		require.NoError(t, err)
		prop := &RangeProperty{FirstKey: []byte{byte(i)}}
		buf := encodeMultiProps(nil, []*RangeProperty{prop})
		_, err = writer.Write(ctx, buf)
		require.NoError(t, err)
		err = writer.Close(ctx)
		require.NoError(t, err)
	}

	multiStat := MultipleFilesStat{MaxOverlappingNum: 1}
	for _, f := range filenames {
		multiStat.Filenames = append(multiStat.Filenames, [2]string{"", f})
	}
	iter, err := newMergePropBaseIter(ctx, multiStat, store)
	require.NoError(t, err)

	_, err = iter.next()
	require.NoError(t, err)

	err = iter.close()
	require.NoError(t, err)
	require.EqualValues(t, 0, store.Opened.Load())
}
