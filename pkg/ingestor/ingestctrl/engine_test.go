// Copyright 2022 PingCAP, Inc.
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

package ingestctrl

import (
	"context"
	"fmt"
	"math"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/objstorage/objstorageprovider"
	"github.com/cockroachdb/pebble/sstable"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/google/uuid"
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/pingcap/tidb/pkg/lightning/backend"
	"github.com/pingcap/tidb/pkg/lightning/backend/kv"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/config"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/lightning/membuf"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
)

func makePebbleDB(t *testing.T, opt *pebble.Options) (*pebble.DB, string) {
	dir := t.TempDir()
	db, err := pebble.Open(path.Join(dir, "test"), opt)
	require.NoError(t, err)
	tmpPath := filepath.Join(dir, "test.sst")
	err = os.Mkdir(tmpPath, 0o755)
	require.NoError(t, err)
	return db, tmpPath
}

func TestSSTIngestDiskHeadroom(t *testing.T) {
	const storageSize = "github.com/pingcap/tidb/pkg/lightning/common/GetStorageSize"
	for _, tc := range []struct {
		name        string
		probeFails  bool
		mergeFails  bool
		removeInput bool
		singleFile  bool
		wantErr     string
	}{
		{name: "insufficient space"},
		{name: "disk probe fails", probeFails: true},
		{name: "single SST", singleFile: true},
		{name: "merge fails", mergeFails: true, wantErr: "mocked error in mergeSSTs"},
		{name: "direct ingestion fails", removeInput: true, wantErr: "input-0.sst"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, dir := makePebbleDB(t, &pebble.Options{DisableWAL: true})
			defer func() { require.NoError(t, db.Close()) }()
			ctx, cancel := context.WithCancel(context.Background())
			e := &Engine{
				ctx: ctx, cancel: cancel, sstDir: dir,
				sstMetasChan: make(chan metaOrFlush, 3),
				config: backend.LocalEngineConfig{
					Compact:            true,
					CompactThreshold:   math.MaxInt64,
					CompactConcurrency: 1,
					SkipMergeOnLowDisk: true,
				},
				logger: log.L(),
			}
			e.db.Store(db)
			e.sstIngester = dbSSTIngester{e: e}
			if tc.probeFails {
				e.sstDir = filepath.Join(dir, "missing")
				_, err := common.GetStorageSize(e.sstDir)
				require.Error(t, err)
			} else if tc.mergeFails {
				testfailpoint.Enable(t, storageSize, "return(1073741824)")
				testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/mockErrInMergeSSTs", "return(true)")
			} else {
				testfailpoint.Enable(t, storageSize, "return(1)")
			}

			e.wg.Add(1)
			go e.ingestSSTLoop()
			defer func() {
				cancel()
				e.wg.Wait()
			}()

			keys := []string{"b", "a", "a"}
			if tc.singleFile {
				keys = keys[:1]
			}
			for i, key := range keys {
				path := filepath.Join(dir, fmt.Sprintf("input-%d.sst", i))
				writer, err := newSSTWriter(path, 16*1024)
				require.NoError(t, err)
				sw := &sstWriter{sstMeta: &sstMeta{path: path}, writer: writer}
				require.NoError(t, sw.writeKVs([]common.KvPair{{Key: []byte(key), Val: []byte("value")}}))
				meta, err := sw.close()
				require.NoError(t, err)
				if tc.removeInput && i == 0 {
					require.NoError(t, os.Remove(path))
				}
				e.pendingFileSize.Add(meta.fileSize)
				_, err = e.enqueueSST(ctx, meta)
				require.NoError(t, err)
			}
			flushCtx, stopFlush := context.WithTimeout(context.Background(), 10*time.Second)
			defer stopFlush()
			err := e.flushEngineWithoutLock(flushCtx)
			if tc.wantErr != "" {
				require.Error(t, err)
				require.ErrorContains(t, e.ingestErr.Get(), tc.wantErr)
				require.Zero(t, e.finishedMetaSeq.Load())
				return
			}
			require.NoError(t, err)
			require.NoError(t, e.ingestErr.Get())
			require.Zero(t, e.pendingFileSize.Load())
			require.Equal(t, int32(len(keys)), e.finishedMetaSeq.Load())
			// Merging coalesces overlapping keys, while direct ingestion processes all input KVs.
			require.Equal(t, int64(len(keys)), e.Length.Load())
			for _, key := range keys {
				value, closer, err := db.Get([]byte(key))
				require.NoError(t, err)
				require.Equal(t, []byte("value"), value)
				require.NoError(t, closer.Close())
			}
		})
	}

	t.Run("concurrent reservations preserve headroom", func(t *testing.T) {
		testfailpoint.Enable(t, storageSize, "return(100)")
		dir := t.TempDir()
		release, err := reserveSSTMergeDiskSpace(dir, 45, 45)
		require.NoError(t, err)
		t.Cleanup(release.release)
		_, err = reserveSSTMergeDiskSpace(dir, 45, 45)
		require.ErrorContains(t, err, "insufficient disk space for SST merge")
	})

	t.Run("processed KV bytes free space for another merge", func(t *testing.T) {
		const mib = 1 << 20
		testfailpoint.Enable(t, storageSize, "return(419430400)")
		dir := t.TempDir()
		first, err := reserveSSTMergeDiskSpace(dir, 200*mib, 200*mib)
		require.NoError(t, err)
		t.Cleanup(first.release)
		_, err = reserveSSTMergeDiskSpace(dir, 200*mib, 200*mib)
		require.ErrorContains(t, err, "insufficient disk space for SST merge")

		first.advance(100 * mib)
		second, err := reserveSSTMergeDiskSpace(dir, 200*mib, 200*mib)
		require.NoError(t, err)
		second.release()
		first.release()
		third, err := reserveSSTMergeDiskSpace(dir, 300*mib, 300*mib)
		require.NoError(t, err)
		third.release()
	})
}

func TestSSTMergeReleasesDiskReservation(t *testing.T) {
	const storageSize = "github.com/pingcap/tidb/pkg/lightning/common/GetStorageSize"
	for _, tc := range []struct {
		name             string
		removeFirstInput bool
	}{
		{name: "successful merge"},
		{name: "failure after reservation", removeFirstInput: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			metas := make([]*sstMeta, 0, 2)
			var budget uint64
			for i, key := range []string{"a", "b"} {
				path := filepath.Join(dir, fmt.Sprintf("input-%d.sst", i))
				writer, err := newSSTWriter(path, 16*1024)
				require.NoError(t, err)
				sw := &sstWriter{sstMeta: &sstMeta{path: path}, writer: writer}
				require.NoError(t, sw.writeKVs([]common.KvPair{{Key: []byte(key), Val: []byte("value")}}))
				meta, err := sw.close()
				require.NoError(t, err)
				metas = append(metas, meta)
				budget += uint64(meta.fileSize)
			}
			testfailpoint.Enable(t, storageSize, fmt.Sprintf("return(%d)", 2*budget))
			e := &Engine{config: backend.LocalEngineConfig{SkipMergeOnLowDisk: true}, logger: log.L()}
			e.pendingFileSize.Store(int64(budget))
			if tc.removeFirstInput {
				require.NoError(t, os.Remove(metas[0].path))
			}
			merged, err := (dbSSTIngester{e: e}).mergeSSTs(metas, dir, 16*1024)
			if tc.removeFirstInput {
				require.ErrorContains(t, err, "input-0.sst")
				require.Nil(t, merged)
			} else {
				require.NoError(t, err)
				require.NotNil(t, merged)
				// Source SST removal runs asynchronously after a successful merge.
				require.Eventually(t, func() bool {
					if e.pendingFileSize.Load() != 0 {
						return false
					}
					for _, meta := range metas {
						if _, err := os.Stat(meta.path); !os.IsNotExist(err) {
							return false
						}
					}
					return true
				}, 5*time.Second, 10*time.Millisecond)
			}
			reservation, err := reserveSSTMergeDiskSpace(dir, budget, budget)
			require.NoError(t, err)
			reservation.release()
		})
	}
}

func TestAppendRowsSortedWithReusedKeyBuffer(t *testing.T) {
	keyAdapter := common.DupDetectKeyAdapter{}
	w := &Writer{
		engine: &Engine{
			sstDir:     t.TempDir(),
			keyAdapter: keyAdapter,
			logger:     log.L(),
		},
		isKVSorted: true,
	}
	kvs := []common.KvPair{
		{Key: []byte("a"), Val: []byte("1"), RowID: common.EncodeIntRowID(1)},
		{Key: []byte("b"), Val: []byte("2"), RowID: common.EncodeIntRowID(1)},
	}

	w.Lock()
	defer w.Unlock()
	var expectedSize int64
	for _, pair := range kvs {
		require.NoError(t, w.appendRowsSorted([]common.KvPair{pair}))
		expectedSize += int64(keyAdapter.EncodedLen(pair.Key, pair.RowID) + len(pair.Val))
	}

	meta, err := w.writer.close()
	require.NoError(t, err)
	require.Equal(t, int64(len(kvs)), meta.totalCount)
	require.Equal(t, expectedSize, meta.totalSize)
}

func TestWriterConcurrentAppendFlush(t *testing.T) {
	const rowCount = 128
	ctx := context.Background()
	w := &Writer{
		engine: &Engine{
			ctx:          ctx,
			sstDir:       t.TempDir(),
			sstMetasChan: make(chan metaOrFlush, rowCount),
			keyAdapter:   common.NoopKeyAdapter{},
			logger:       log.L(),
		},
		isKVSorted: true,
		tikvCodec:  keyspace.CodecV1,
	}
	appendRow := func(i int) error {
		rows := kv.MakeRowsFromKvPairs([]common.KvPair{{
			Key: []byte(fmt.Sprintf("%08d", i)), Val: []byte("value"),
		}})
		return w.AppendRows(ctx, nil, rows)
	}
	require.NoError(t, appendRow(0))

	// Start both goroutines while holding the mutex. The seeded row makes the
	// first flush nonempty, and later appends run after that flush completes.
	w.Lock()
	ready := make(chan struct{}, 2)
	firstFlushDone := make(chan struct{})
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		ready <- struct{}{}
		if err := appendRow(1); err != nil {
			errs <- err
			return
		}
		<-firstFlushDone
		for i := 2; i < rowCount; i++ {
			if err := appendRow(i); err != nil {
				errs <- err
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		ready <- struct{}{}
		_ = w.EstimatedSize()
		err := w.flush(ctx)
		close(firstFlushDone)
		if err != nil {
			errs <- err
			return
		}
		for range rowCount - 1 {
			// Size estimates are read without taking the writer mutex.
			_ = w.EstimatedSize()
			if err := w.flush(ctx); err != nil {
				errs <- err
				return
			}
		}
	}()
	<-ready
	<-ready
	w.Unlock()
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.NoError(t, w.flush(ctx))

	close(w.engine.sstMetasChan)
	var totalCount, totalSize int64
	for m := range w.engine.sstMetasChan {
		totalCount += m.meta.totalCount
		totalSize += m.meta.totalSize
	}
	require.EqualValues(t, rowCount, totalCount)
	require.EqualValues(t, rowCount*(8+len("value")), totalSize)
}

func TestSSTWriterWriteKVsWithReusedKeyBuffer(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.sst")
	writer, err := newSSTWriter(path, 16*1024)
	require.NoError(t, err)
	sw := &sstWriter{sstMeta: &sstMeta{path: path}, writer: writer, logger: log.L()}

	// Simulate appendRowsSorted's reusable sortedKeyBuf. Every batch starts
	// writing at offset zero, so the next batch can overwrite sw.lastKey when
	// it aliases the shared buffer.
	keyBuf := make([]byte, 0, 64)
	encode := func(keys ...string) []common.KvPair {
		keyBuf = keyBuf[:0]
		kvs := make([]common.KvPair, 0, len(keys))
		for _, key := range keys {
			start := len(keyBuf)
			keyBuf = append(keyBuf, key...)
			kvs = append(kvs, common.KvPair{Key: keyBuf[start:], Val: []byte("v")})
		}
		return kvs
	}

	// Keep all keys the same length so the first key in the next batch lands
	// on the same byte range as the previous batch's last key.
	require.NoError(t, sw.writeKVs(encode("aaa", "bbb", "ccc")))
	require.NoError(t, sw.writeKVs(encode("ddd")))
	require.NoError(t, sw.writeKVs(encode("eee", "fff", "ggg")))

	// A skipped key is not included in totalSize, while totalCount records the
	// number of input KVs. The aliasing bug would produce 24 instead of 28.
	require.Equal(t, int64(28), sw.totalSize)
	require.Equal(t, int64(7), sw.totalCount)
	require.NoError(t, sw.writer.Close())
}

func TestGetEngineSizeWhenImport(t *testing.T) {
	opt := &pebble.Options{
		MemTableSize:             1024 * 1024,
		MaxConcurrentCompactions: func() int { return 16 },
		L0CompactionThreshold:    math.MaxInt32, // set to max try to disable compaction
		L0StopWritesThreshold:    math.MaxInt32, // set to max try to disable compaction
		DisableWAL:               true,
		ReadOnly:                 false,
	}
	db, tmpPath := makePebbleDB(t, opt)

	_, engineUUID := backend.MakeUUID("ww", 0)
	engineCtx, cancel := context.WithCancel(context.Background())
	f := &Engine{
		UUID:         engineUUID,
		sstDir:       tmpPath,
		ctx:          engineCtx,
		cancel:       cancel,
		sstMetasChan: make(chan metaOrFlush, 64),
		keyAdapter:   common.NoopKeyAdapter{},
		logger:       log.L(),
	}
	f.TS = oracle.GoTimeToTS(time.Now())
	f.db.Store(db)
	// simulate import
	f.lock(importMutexStateImport)
	wg := sync.WaitGroup{}
	wg.Add(1)
	go func() {
		defer wg.Done()
		engineFileSize := f.getEngineFileSize()
		require.Equal(t, f.UUID, engineFileSize.UUID)
		require.True(t, engineFileSize.IsImporting)
	}()
	wg.Wait()
	f.unlock()
	require.NoError(t, f.Close())
}

func TestEngineSizeDuringDirectIngest(t *testing.T) {
	db, dir := makePebbleDB(t, nil)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	e := &Engine{sstDir: dir, logger: log.L()}
	e.db.Store(db)
	e.sstIngester = dbSSTIngester{e: e}

	w := &Writer{engine: e}
	sw, err := w.createSSTWriter()
	require.NoError(t, err)
	require.NoError(t, sw.writeKVs([]common.KvPair{{Key: []byte("key"), Val: []byte("value")}}))
	meta, err := sw.close()
	require.NoError(t, err)
	e.pendingFileSize.Store(meta.fileSize)

	// Finish ingestion after Pebble's snapshot, so only the pending bytes can cover this SST.
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/afterEnginePebbleMetrics", func() {
		require.NoError(t, e.batchIngestSSTs([]*sstMeta{meta}, false))
	})
	size := e.getEngineFileSize()
	require.Zero(t, e.pendingFileSize.Load())
	require.Equal(t, meta.fileSize, db.Metrics().Total().Size)
	require.Equal(t, meta.fileSize, size.DiskSize)
}

func TestIngestSSTWithClosedEngine(t *testing.T) {
	opt := &pebble.Options{
		MemTableSize:             1024 * 1024,
		MaxConcurrentCompactions: func() int { return 16 },
		L0CompactionThreshold:    math.MaxInt32, // set to max try to disable compaction
		L0StopWritesThreshold:    math.MaxInt32, // set to max try to disable compaction
		DisableWAL:               true,
		ReadOnly:                 false,
	}
	db, tmpPath := makePebbleDB(t, opt)

	_, engineUUID := backend.MakeUUID("ww", 0)
	engineCtx, cancel := context.WithCancel(context.Background())
	f := &Engine{
		UUID:         engineUUID,
		sstDir:       tmpPath,
		ctx:          engineCtx,
		cancel:       cancel,
		sstMetasChan: make(chan metaOrFlush, 64),
		keyAdapter:   common.NoopKeyAdapter{},
		logger:       log.L(),
	}
	f.TS = oracle.GoTimeToTS(time.Now())
	f.db.Store(db)
	f.sstIngester = dbSSTIngester{e: f}
	sstPath := path.Join(tmpPath, uuid.New().String()+".sst")
	file, err := vfs.Default.Create(sstPath)
	require.NoError(t, err)
	writable := objstorageprovider.NewFileWritable(file)
	w := sstable.NewWriter(writable, sstable.WriterOptions{})
	for i := range 10 {
		require.NoError(t, w.Add(sstable.InternalKey{
			Trailer: uint64(sstable.InternalKeyKindSet),
			UserKey: fmt.Appendf(nil, "key%d", i),
		}, nil))
	}
	require.NoError(t, w.Close())

	require.NoError(t, f.ingestSSTs([]*sstMeta{
		{
			path: sstPath,
		},
	}))
	require.NoError(t, f.Close())
	require.ErrorIs(t, f.ingestSSTs([]*sstMeta{
		{
			path: sstPath,
		},
	}), errorEngineClosed)
}

func TestGetFirstAndLastKey(t *testing.T) {
	db, tmpPath := makePebbleDB(t, nil)
	t.Cleanup(func() {
		require.NoError(t, db.Close())
	})
	f := &Engine{
		sstDir: tmpPath,
	}
	f.TS = oracle.GoTimeToTS(time.Now())
	f.db.Store(db)
	err := db.Set([]byte("a"), []byte("a"), nil)
	require.NoError(t, err)
	err = db.Set([]byte("c"), []byte("c"), nil)
	require.NoError(t, err)
	err = db.Set([]byte("e"), []byte("e"), nil)
	require.NoError(t, err)

	first, last, err := f.GetFirstAndLastKey(nil, nil)
	require.NoError(t, err)
	require.Equal(t, []byte("a"), first)
	require.Equal(t, []byte("e"), last)

	first, last, err = f.GetFirstAndLastKey([]byte("b"), []byte("d"))
	require.NoError(t, err)
	require.Equal(t, []byte("c"), first)
	require.Equal(t, []byte("c"), last)

	first, last, err = f.GetFirstAndLastKey([]byte("b"), []byte("f"))
	require.NoError(t, err)
	require.Equal(t, []byte("c"), first)
	require.Equal(t, []byte("e"), last)

	first, last, err = f.GetFirstAndLastKey([]byte("y"), []byte("z"))
	require.NoError(t, err)
	require.Nil(t, first)
	require.Nil(t, last)

	first, last, err = f.GetFirstAndLastKey([]byte("e"), []byte(""))
	require.NoError(t, err)
	require.Equal(t, []byte("e"), first)
	require.Equal(t, []byte("e"), last)
}

func TestIterOutputHasUniqueMemorySpace(t *testing.T) {
	db, tmpPath := makePebbleDB(t, nil)
	t.Cleanup(func() {
		require.NoError(t, db.Close())
	})
	f := &Engine{
		sstDir: tmpPath,
	}
	f.TS = oracle.GoTimeToTS(time.Now())
	f.db.Store(db)
	err := db.Set([]byte("a"), []byte("a"), nil)
	require.NoError(t, err)
	err = db.Set([]byte("c"), []byte("c"), nil)
	require.NoError(t, err)
	err = db.Set([]byte("e"), []byte("e"), nil)
	require.NoError(t, err)
	err = db.Set([]byte("g"), []byte("g"), nil)
	require.NoError(t, err)

	pool := membuf.NewPool()
	ctx := context.Background()
	iter := f.NewIter(ctx, nil, nil, pool)
	keys := make([][]byte, 0, 2)
	values := make([][]byte, 0, 2)
	require.True(t, iter.First())
	keys = append(keys, iter.Key())
	values = append(values, iter.Value())
	require.True(t, iter.Next())
	keys = append(keys, iter.Key())
	values = append(values, iter.Value())
	expectKeys := [][]byte{[]byte("a"), []byte("c")}
	expectValues := [][]byte{[]byte("a"), []byte("c")}
	require.Equal(t, expectKeys, keys)
	require.Equal(t, expectValues, values)

	iter.ReleaseBuf()

	keys2 := make([][]byte, 0, 2)
	values2 := make([][]byte, 0, 2)
	require.True(t, iter.Next())
	keys2 = append(keys2, iter.Key())
	values2 = append(values2, iter.Value())
	require.True(t, iter.Next())
	keys2 = append(keys2, iter.Key())
	values2 = append(values2, iter.Value())
	expectKeys2 := [][]byte{[]byte("e"), []byte("g")}
	expectValues2 := [][]byte{[]byte("e"), []byte("g")}
	require.Equal(t, expectKeys2, keys2)
	require.Equal(t, expectValues2, values2)
	require.False(t, iter.Next())

	// just to reveal that after iter.ReleaseBuf() keys and values are not valid anymore
	require.Equal(t, keys2, keys)

	require.Equal(t, int64(0), pool.TotalSize())
	require.NoError(t, iter.Close())
	// after iter closed, the memory buffer of iter goes to pool
	require.Greater(t, pool.TotalSize(), int64(0))
}

// TestCreateSSTWriterDefaultBlockSize tests that createSSTWriter will use the default block size of 16KB if the block size is not set.
func TestCreateSSTWriterDefaultBlockSize(t *testing.T) {
	db, tmpPath := makePebbleDB(t, nil)
	t.Cleanup(func() {
		require.NoError(t, db.Close())
	})
	engine := &Engine{
		config: backend.LocalEngineConfig{
			BlockSize: 0, // BlockSize is not set
		},
		sstDir: tmpPath,
		logger: log.Logger{},
	}

	writer := &Writer{
		engine: engine,
	}

	sstWriter, err := writer.createSSTWriter()
	require.NoError(t, err)
	require.NotNil(t, sstWriter)

	// blockSize is a private field of sstWriter.writer, so we use reflection to access the private field blockSize
	writerValue := reflect.ValueOf(sstWriter.writer).Elem()
	blockSizeField := writerValue.FieldByName("blockSize")
	require.True(t, blockSizeField.IsValid(), "blockSize field should be valid")
	require.Equal(t, config.DefaultBlockSize, int(blockSizeField.Int()))

	// clean up
	err = sstWriter.writer.Close()
	require.NoError(t, err)
}

// TestSSTWriterWriteKVsReusedKeyBuffer verifies that writeKVs does not alias
// sw.lastKey into a reusable key buffer. In the sorted path (appendRowsSorted)
// all encoded keys of a batch are slices into one shared sortedKeyBuf which is
// reset to offset 0 on every batch. If sw.lastKey keeps a reference into that
// buffer, the next batch's first key can be written to the exact region
// sw.lastKey points to, so bytes.Equal compares the key against itself and the
// KV is silently skipped (data loss + checksum mismatch on IMPORT INTO).
//
// Reproduces the 3 + 1 + 3 equal-length-key pattern from issue #70716.
func TestSSTWriterWriteKVsReusedKeyBuffer(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.sst")
	writer, err := newSSTWriter(path, 16*1024)
	require.NoError(t, err)
	sw := &sstWriter{sstMeta: &sstMeta{path: path}, writer: writer, logger: log.L()}

	// Simulate appendRowsSorted's reusable sortedKeyBuf: every key of a batch
	// is a slice into one shared buffer, and the buffer is reset to offset 0
	// between batches (exactly what `buf := w.sortedKeyBuf[:0]` does).
	keyBuf := make([]byte, 0, 64)
	encode := func(keys ...string) []common.KvPair {
		keyBuf = keyBuf[:0]
		kvs := make([]common.KvPair, 0, len(keys))
		for _, k := range keys {
			start := len(keyBuf)
			keyBuf = append(keyBuf, k...)
			kvs = append(kvs, common.KvPair{Key: keyBuf[start:], Val: []byte("v")})
		}
		return kvs
	}

	// Batch 1: three equal-length sorted KVs.
	require.NoError(t, sw.writeKVs(encode("aaa", "bbb", "ccc")))
	// Batch 2: a single KV leaves sw.lastKey pointing at buffer offset 0.
	require.NoError(t, sw.writeKVs(encode("ddd")))
	// Batch 3: three more sorted KVs. With the aliasing bug the first key
	// ("eee") is written to the same region sw.lastKey references and is
	// wrongly treated as a duplicate and skipped.
	require.NoError(t, sw.writeKVs(encode("eee", "fff", "ggg")))

	// totalSize only accumulates for actually-written keys (it is updated after
	// the duplicate-skip `continue`), so it is the precise discriminator.
	// 7 keys x (3-byte key + 1-byte val) = 28; the buggy code writes only 6 => 24.
	require.Equal(t, int64(28), sw.totalSize)
	require.Equal(t, int64(7), sw.totalCount)
	require.NoError(t, sw.writer.Close())
}
