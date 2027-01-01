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

package ingestctrl

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"path"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	_ "unsafe"

	"github.com/cockroachdb/pebble"
	"github.com/docker/go-units"
	"github.com/google/uuid"
	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/errorpb"
	sst "github.com/pingcap/kvproto/pkg/import_sstpb"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/tidb/br/pkg/restore/split"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ingestor/engineapi"
	"github.com/pingcap/tidb/pkg/ingestor/errdef"
	"github.com/pingcap/tidb/pkg/ingestor/globalsort"
	"github.com/pingcap/tidb/pkg/ingestor/ingestcli"
	"github.com/pingcap/tidb/pkg/keyspace"
	tidbkv "github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/lightning/backend"
	"github.com/pingcap/tidb/pkg/lightning/backend/kv"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/config"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/lightning/membuf"
	"github.com/pingcap/tidb/pkg/objstore"
	"github.com/pingcap/tidb/pkg/resourcemanager/pool/workerpool"
	"github.com/pingcap/tidb/pkg/sessionctx/stmtctx"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tidb/pkg/util/engine"
	"github.com/pingcap/tidb/pkg/util/hack"
	"github.com/pingcap/tidb/pkg/util/mathutil"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/tikv"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/clients/router"
	"github.com/tikv/pd/client/http"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/caller"
	atomic2 "go.uber.org/atomic"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/status"
)

var GetSplitConfFromStore = getSplitConfFromStore

func SetGetSplitConfFromStoreFunc(
	fn func(ctx context.Context, host string, tls *common.TLS) (splitSize int64, regionSplitKeys int64, err error),
) {
	getSplitConfFromStoreFunc = fn
}

func TestNextKey(t *testing.T) {
	require.Equal(t, []byte{}, nextKey([]byte{}))

	cases := [][]byte{
		{0},
		{255},
		{1, 255},
	}
	for _, b := range cases {
		next := nextKey(b)
		require.Equal(t, append(b, 0), next)
	}

	// in the old logic, this should return []byte{} which is not the actually smallest eky
	next := nextKey([]byte{1, 255})
	require.Equal(t, -1, bytes.Compare(next, []byte{2}))

	// another test case, nextkey()'s return should be smaller than key with a prefix of the origin key
	next = nextKey([]byte{1, 255})
	require.Equal(t, -1, bytes.Compare(next, []byte{1, 255, 0, 1, 2}))

	// test recode key
	// key with int handle
	for _, handleID := range []int64{math.MinInt64, 1, 255, math.MaxInt32 - 1} {
		key := tablecodec.EncodeRowKeyWithHandle(1, tidbkv.IntHandle(handleID))
		require.Equal(t, []byte(tablecodec.EncodeRowKeyWithHandle(1, tidbkv.IntHandle(handleID+1))), nextKey(key))
	}

	// overflowed
	key := tablecodec.EncodeRowKeyWithHandle(1, tidbkv.IntHandle(math.MaxInt64))
	next = tablecodec.EncodeTablePrefix(2)
	require.Less(t, string(key), string(next))
	require.Equal(t, next, nextKey(key))

	testDatums := [][]types.Datum{
		{types.NewIntDatum(1), types.NewIntDatum(2)},
		{types.NewIntDatum(255), types.NewIntDatum(256)},
		{types.NewIntDatum(math.MaxInt32), types.NewIntDatum(math.MaxInt32 + 1)},
		{types.NewStringDatum("test"), types.NewStringDatum("test\000")},
		{types.NewStringDatum("test\255"), types.NewStringDatum("test\255\000")},
	}

	stmtCtx := stmtctx.NewStmtCtx()
	for _, datums := range testDatums {
		keyBytes, err := codec.EncodeKey(stmtCtx.TimeZone(), nil, types.NewIntDatum(123), datums[0])
		require.NoError(t, err)
		h, err := tidbkv.NewCommonHandle(keyBytes)
		require.NoError(t, err)
		key := tablecodec.EncodeRowKeyWithHandle(1, h)
		nextKeyBytes, err := codec.EncodeKey(stmtCtx.TimeZone(), nil, types.NewIntDatum(123), datums[1])
		require.NoError(t, err)
		nextHdl, err := tidbkv.NewCommonHandle(nextKeyBytes)
		require.NoError(t, err)
		nextValidKey := []byte(tablecodec.EncodeRowKeyWithHandle(1, nextHdl))
		// nextKey may return a key that can't be decoded, but it must not be larger than the valid next key.
		require.True(t, bytes.Compare(nextKey(key), nextValidKey) <= 0, "datums: %v", datums)
	}

	// a special case that when len(string datum) % 8 == 7, nextKey twice should not panic.
	keyBytes, err := codec.EncodeKey(stmtCtx.TimeZone(), nil, types.NewStringDatum("1234567"))
	require.NoError(t, err)
	h, err := tidbkv.NewCommonHandle(keyBytes)
	require.NoError(t, err)
	key = tablecodec.EncodeRowKeyWithHandle(1, h)
	nextOnce := nextKey(key)
	// should not panic
	_ = nextKey(nextOnce)

	// dIAAAAAAAAD/PV9pgAAAAAD/AAABA4AAAAD/AAAAAQOAAAD/AAAAAAEAAAD8
	// a index key with: table: 61, index: 1, int64: 1, int64: 1
	a := []byte{116, 128, 0, 0, 0, 0, 0, 0, 255, 61, 95, 105, 128, 0, 0, 0, 0, 255, 0, 0, 1, 3, 128, 0, 0, 0, 255, 0, 0, 0, 1, 3, 128, 0, 0, 255, 0, 0, 0, 0, 1, 0, 0, 0, 252}
	require.Equal(t, append(a, 0), nextKey(a))
}

// The first half of this test is same as the test in tikv:
// https://github.com/tikv/tikv/blob/dbfe7730dd0fddb34cb8c3a7f8a079a1349d2d41/components/engine_rocks/src/properties.rs#L572
func TestRangeProperties(t *testing.T) {
	t.Run("encoded format", func(t *testing.T) {
		props := rangeProperties{
			{Key: []byte("a"), rangeOffsets: rangeOffsets{Size: 0x0102030405060708, Keys: 9}},
			{Key: []byte("bc"), rangeOffsets: rangeOffsets{Size: 10, Keys: 11}},
		}
		// The persisted format is key length (uint32), key, size and keys (uint64).
		require.Equal(t, []byte{
			0, 0, 0, 1, 'a',
			1, 2, 3, 4, 5, 6, 7, 8,
			0, 0, 0, 0, 0, 0, 0, 9,
			0, 0, 0, 2, 'b', 'c',
			0, 0, 0, 0, 0, 0, 0, 10,
			0, 0, 0, 0, 0, 0, 0, 11,
		}, props.Encode())
		require.Empty(t, rangeProperties(nil).Encode())
	})

	type testCase struct {
		key   []byte
		vLen  int
		count int
	}
	cases := []testCase{
		// handle "a": size(size = 1, offset = 1),keys(1,1)
		{[]byte("a"), 0, 1},
		{[]byte("b"), defaultPropSizeIndexDistance / 8, 1},
		{[]byte("c"), defaultPropSizeIndexDistance / 4, 1},
		{[]byte("d"), defaultPropSizeIndexDistance / 2, 1},
		{[]byte("e"), defaultPropSizeIndexDistance / 8, 1},
		// handle "e": size(size = DISTANCE + 4, offset = DISTANCE + 5),keys(4,5)
		{[]byte("f"), defaultPropSizeIndexDistance / 4, 1},
		{[]byte("g"), defaultPropSizeIndexDistance / 2, 1},
		{[]byte("h"), defaultPropSizeIndexDistance / 8, 1},
		{[]byte("i"), defaultPropSizeIndexDistance / 4, 1},
		// handle "i": size(size = DISTANCE / 8 * 9 + 4, offset = DISTANCE / 8 * 17 + 9),keys(4,5)
		{[]byte("j"), defaultPropSizeIndexDistance / 2, 1},
		{[]byte("k"), defaultPropSizeIndexDistance / 2, 1},
		// handle "k": size(size = DISTANCE + 2, offset = DISTANCE / 8 * 25 + 11),keys(2,11)
		{[]byte("l"), 0, defaultPropKeysIndexDistance / 2},
		{[]byte("m"), 0, defaultPropKeysIndexDistance / 2},
		// handle "m": keys = DEFAULT_PROP_KEYS_INDEX_DISTANCE,offset = 11+DEFAULT_PROP_KEYS_INDEX_DISTANCE
		{[]byte("n"), 1, defaultPropKeysIndexDistance},
		// handle "n": keys = DEFAULT_PROP_KEYS_INDEX_DISTANCE, offset = 11+2*DEFAULT_PROP_KEYS_INDEX_DISTANCE
		{[]byte("o"), 1, 1},
		// handle　"o": keys = 1, offset = 12 + 2*DEFAULT_PROP_KEYS_INDEX_DISTANCE
	}

	collector := newRangePropertiesCollector()
	for _, p := range cases {
		v := make([]byte, p.vLen)
		for range p.count {
			_ = collector.Add(pebble.InternalKey{UserKey: p.key, Trailer: uint64(pebble.InternalKeyKindSet)}, v)
		}
	}

	userProperties := make(map[string]string, 1)
	_ = collector.Finish(userProperties)

	props, err := decodeRangeProperties(hack.Slice(userProperties[propRangeIndex]), common.NoopKeyAdapter{})
	require.NoError(t, err)

	// Smallest key in props.
	require.Equal(t, cases[0].key, props[0].Key)
	// Largest key in props.
	require.Equal(t, cases[len(cases)-1].key, props[len(props)-1].Key)
	require.Len(t, props, 7)

	props2 := rangeProperties([]rangeProperty{
		{[]byte("b"), rangeOffsets{defaultPropSizeIndexDistance + 10, defaultPropKeysIndexDistance / 2}},
		{[]byte("h"), rangeOffsets{defaultPropSizeIndexDistance * 3 / 2, defaultPropKeysIndexDistance * 3 / 2}},
		{[]byte("k"), rangeOffsets{defaultPropSizeIndexDistance * 3, defaultPropKeysIndexDistance * 7 / 4}},
		{[]byte("mm"), rangeOffsets{defaultPropSizeIndexDistance * 5, defaultPropKeysIndexDistance * 2}},
		{[]byte("q"), rangeOffsets{defaultPropSizeIndexDistance * 7, defaultPropKeysIndexDistance*9/4 + 10}},
		{[]byte("y"), rangeOffsets{defaultPropSizeIndexDistance*7 + 100, defaultPropKeysIndexDistance*9/4 + 1010}},
	})

	sizeProps := newSizeProperties()
	sizeProps.addAll(props)
	sizeProps.addAll(props2)

	res := []*rangeProperty{
		{[]byte("a"), rangeOffsets{1, 1}},
		{[]byte("b"), rangeOffsets{defaultPropSizeIndexDistance + 10, defaultPropKeysIndexDistance / 2}},
		{[]byte("e"), rangeOffsets{defaultPropSizeIndexDistance + 4, 4}},
		{[]byte("h"), rangeOffsets{defaultPropSizeIndexDistance/2 - 10, defaultPropKeysIndexDistance}},
		{[]byte("i"), rangeOffsets{defaultPropSizeIndexDistance*9/8 + 4, 4}},
		{[]byte("k"), rangeOffsets{defaultPropSizeIndexDistance*5/2 + 2, defaultPropKeysIndexDistance/4 + 2}},
		{[]byte("m"), rangeOffsets{defaultPropKeysIndexDistance, defaultPropKeysIndexDistance}},
		{[]byte("mm"), rangeOffsets{defaultPropSizeIndexDistance * 2, defaultPropKeysIndexDistance / 4}},
		{[]byte("n"), rangeOffsets{defaultPropKeysIndexDistance * 2, defaultPropKeysIndexDistance}},
		{[]byte("o"), rangeOffsets{2, 1}},
		{[]byte("q"), rangeOffsets{defaultPropSizeIndexDistance * 2, defaultPropKeysIndexDistance/4 + 10}},
		{[]byte("y"), rangeOffsets{100, 1000}},
	}

	require.Equal(t, 12, sizeProps.indexHandles.Len())
	idx := 0
	sizeProps.iter(func(p *rangeProperty) bool {
		require.Equal(t, res[idx], p)
		idx++
		return true
	})

	fullRange := engineapi.Range{Start: []byte("a"), End: []byte("z")}
	ranges := splitRangeBySizeProps(fullRange, sizeProps, 2*defaultPropSizeIndexDistance, defaultPropKeysIndexDistance*5/2)

	require.Equal(t, []engineapi.Range{
		{Start: []byte("a"), End: []byte("e")},
		{Start: []byte("e"), End: []byte("k")},
		{Start: []byte("k"), End: []byte("mm")},
		{Start: []byte("mm"), End: []byte("q")},
		{Start: []byte("q"), End: []byte("z")},
	}, ranges)

	ranges = splitRangeBySizeProps(fullRange, sizeProps, 2*defaultPropSizeIndexDistance, defaultPropKeysIndexDistance)
	require.Equal(t, []engineapi.Range{
		{Start: []byte("a"), End: []byte("e")},
		{Start: []byte("e"), End: []byte("h")},
		{Start: []byte("h"), End: []byte("k")},
		{Start: []byte("k"), End: []byte("m")},
		{Start: []byte("m"), End: []byte("mm")},
		{Start: []byte("mm"), End: []byte("n")},
		{Start: []byte("n"), End: []byte("q")},
		{Start: []byte("q"), End: []byte("z")},
	}, ranges)
}

func TestRangePropertiesWithPebble(t *testing.T) {
	sizeDistance := uint64(500)
	keysDistance := uint64(20)
	opt := &pebble.Options{
		MemTableSize:             512 * units.MiB,
		MaxConcurrentCompactions: func() int { return 16 },
		L0CompactionThreshold:    math.MaxInt32, // set to max try to disable compaction
		L0StopWritesThreshold:    math.MaxInt32, // set to max try to disable compaction
		MaxOpenFiles:             10000,
		DisableWAL:               true,
		ReadOnly:                 false,
		TablePropertyCollectors: []func() pebble.TablePropertyCollector{
			func() pebble.TablePropertyCollector {
				return &RangePropertiesCollector{
					props:               make([]rangeProperty, 0, 1024),
					propSizeIdxDistance: sizeDistance,
					propKeysIdxDistance: keysDistance,
				}
			},
		},
	}
	db, _ := makePebbleDB(t, opt)
	defer db.Close()

	// local collector
	collector := &RangePropertiesCollector{
		props:               make([]rangeProperty, 0, 1024),
		propSizeIdxDistance: sizeDistance,
		propKeysIdxDistance: keysDistance,
	}
	writeOpt := &pebble.WriteOptions{Sync: false}
	value := make([]byte, 100)
	for i := range 10 {
		wb := db.NewBatch()
		for j := range 100 {
			key := make([]byte, 8)
			valueLen := rand.Intn(50)
			binary.BigEndian.PutUint64(key, uint64(i*100+j))
			err := wb.Set(key, value[:valueLen], writeOpt)
			require.NoError(t, err)
			err = collector.Add(pebble.InternalKey{UserKey: key, Trailer: uint64(pebble.InternalKeyKindSet)}, value[:valueLen])
			require.NoError(t, err)
		}
		require.NoError(t, wb.Commit(writeOpt))
	}
	// flush one sst
	require.NoError(t, db.Flush())

	props := make(map[string]string, 1)
	require.NoError(t, collector.Finish(props))

	sstMetas, err := db.SSTables(pebble.WithProperties())
	require.NoError(t, err)
	for i, level := range sstMetas {
		if i == 0 {
			require.Equal(t, 1, len(level))
		} else {
			require.Empty(t, level)
		}
	}

	require.Equal(t, props, sstMetas[0][0].Properties.UserProperties)
}

func testLocalWriter(t *testing.T, needSort bool, partitialSort bool) {
	opt := &pebble.Options{
		MemTableSize:             1024 * 1024,
		MaxConcurrentCompactions: func() int { return 16 },
		L0CompactionThreshold:    math.MaxInt32, // set to max try to disable compaction
		L0StopWritesThreshold:    math.MaxInt32, // set to max try to disable compaction
		DisableWAL:               true,
		ReadOnly:                 false,
	}
	db, tmpPath := makePebbleDB(t, opt)
	t.Cleanup(func() {
		require.NoError(t, db.Close())
	})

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
	f.sstIngester = f.newDBSSTIngester()
	f.wg.Add(1)
	go f.ingestSSTLoop()
	sorted := needSort && !partitialSort
	pool := membuf.NewPool()
	defer pool.Destroy()
	kvBuffer := pool.NewBuffer()
	writerCfg := &backend.LocalWriterConfig{}
	writerCfg.Local.IsKVSorted = sorted
	w, err := openLocalWriter(writerCfg, f, keyspace.CodecV1, 1024, kvBuffer)
	require.NoError(t, err)

	ctx := context.Background()
	var kvs []common.KvPair
	value := make([]byte, 128)
	for i := range 16 {
		binary.BigEndian.PutUint64(value[i*8:], uint64(i))
	}
	var keys [][]byte
	for i := 1; i <= 20000; i++ {
		var kv common.KvPair
		kv.Key = make([]byte, 16)
		kv.Val = make([]byte, 128)
		copy(kv.Val, value)
		key := rand.Intn(1000)
		binary.BigEndian.PutUint64(kv.Key, uint64(key))
		binary.BigEndian.PutUint64(kv.Key[8:], uint64(i))
		kvs = append(kvs, kv)
		keys = append(keys, kv.Key)
	}
	var rows1 []common.KvPair
	var rows2 []common.KvPair
	var rows3 []common.KvPair
	rows4 := kvs[:12000]
	if partitialSort {
		sort.Slice(rows4, func(i, j int) bool {
			return bytes.Compare(rows4[i].Key, rows4[j].Key) < 0
		})
		rows1 = rows4[:6000]
		rows3 = rows4[6000:]
		rows2 = kvs[12000:]
	} else {
		if needSort {
			sort.Slice(kvs, func(i, j int) bool {
				return bytes.Compare(kvs[i].Key, kvs[j].Key) < 0
			})
		}
		rows1 = kvs[:6000]
		rows2 = kvs[6000:12000]
		rows3 = kvs[12000:]
	}
	err = w.AppendRows(ctx, []string{}, kv.MakeRowsFromKvPairs(rows1))
	require.NoError(t, err)
	err = w.AppendRows(ctx, []string{}, kv.MakeRowsFromKvPairs(rows2))
	require.NoError(t, err)
	err = w.AppendRows(ctx, []string{}, kv.MakeRowsFromKvPairs(rows3))
	require.NoError(t, err)
	flushStatus, err := w.Close(context.Background())
	require.NoError(t, err)
	require.NoError(t, f.flushEngineWithoutLock(ctx))
	require.True(t, flushStatus.Flushed())
	o := &pebble.IterOptions{}
	it, _ := db.NewIter(o)

	sort.Slice(keys, func(i, j int) bool {
		return bytes.Compare(keys[i], keys[j]) < 0
	})
	require.Equal(t, 20000, int(f.Length.Load()))
	require.Equal(t, 144*20000, int(f.TotalSize.Load()))
	valid := it.SeekGE(keys[0])
	require.True(t, valid)
	for _, k := range keys {
		require.Equal(t, k, it.Key())
		it.Next()
	}
	require.NoError(t, it.Close())
	close(f.sstMetasChan)
	f.wg.Wait()
}

func TestEngineLocalWriter(t *testing.T) {
	// test local writer with sort
	testLocalWriter(t, false, false)

	// test local writer with ingest
	testLocalWriter(t, true, false)

	// test local writer with ingest unsort
	testLocalWriter(t, true, true)
}

func TestEngineSizeWhileEnqueuingSST(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := &Engine{
			ctx:          context.Background(),
			sstDir:       t.TempDir(),
			sstMetasChan: make(chan metaOrFlush),
			keyAdapter:   common.NoopKeyAdapter{},
			logger:       log.L(),
		}
		pool := membuf.NewPool()
		defer pool.Destroy()
		w, err := openLocalWriter(&backend.LocalWriterConfig{}, e, keyspace.CodecV1, 1024, pool.NewBuffer())
		require.NoError(t, err)
		defer w.kvBuffer.Destroy()

		ctx, cancel := context.WithCancel(e.ctx)
		defer cancel()
		require.NoError(t, w.AppendRows(ctx, nil, kv.MakeRowsFromKvPairs([]common.KvPair{
			{Key: []byte("key"), Val: []byte("value")},
		})))
		bufferedSize := e.getEngineFileSize().MemSize
		require.Positive(t, bufferedSize)

		// With no queue receiver, the flush stops after closing the SST.
		done := make(chan error, 1)
		go func() { done <- w.flush(ctx) }()
		synctest.Wait()
		enqueuing := e.getEngineFileSize()
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)

		require.Positive(t, enqueuing.DiskSize)
		require.Zero(t, enqueuing.MemSize)
		// Cancellation leaves the file on disk and the batch available for retry.
		after := e.getEngineFileSize()
		require.Equal(t, enqueuing.DiskSize, after.DiskSize)
		require.Equal(t, bufferedSize, after.MemSize)
	})
}

type testIngester struct{}

func (i testIngester) mergeSSTs(metas []*sstMeta, dir string, blockSize int) (*sstMeta, error) {
	if len(metas) == 0 {
		return nil, errors.New("sst metas is empty")
	} else if len(metas) == 1 {
		return metas[0], nil
	}
	if metas[len(metas)-1].seq-metas[0].seq != int32(len(metas)-1) {
		panic("metas is not add in order")
	}

	newMeta := &sstMeta{
		seq: metas[len(metas)-1].seq,
	}
	for _, m := range metas {
		newMeta.totalSize += m.totalSize
		newMeta.totalCount += m.totalCount
	}
	return newMeta, nil
}

func (i testIngester) ingest([]*sstMeta) error {
	return nil
}

func TestLocalIngestLoop(t *testing.T) {
	opt := &pebble.Options{
		MemTableSize:             1024 * 1024,
		MaxConcurrentCompactions: func() int { return 16 },
		L0CompactionThreshold:    math.MaxInt32, // set to max try to disable compaction
		L0StopWritesThreshold:    math.MaxInt32, // set to max try to disable compaction
		DisableWAL:               true,
		ReadOnly:                 false,
	}
	db, tmpPath := makePebbleDB(t, opt)
	defer db.Close()
	_, engineUUID := backend.MakeUUID("ww", 0)
	engineCtx, cancel := context.WithCancel(context.Background())
	f := Engine{
		UUID:         engineUUID,
		sstDir:       tmpPath,
		ctx:          engineCtx,
		cancel:       cancel,
		sstMetasChan: make(chan metaOrFlush, 64),
		config: backend.LocalEngineConfig{
			Compact:            true,
			CompactThreshold:   100,
			CompactConcurrency: 4,
		},
		logger: log.L(),
	}
	f.db.Store(db)
	f.sstIngester = testIngester{}
	f.wg.Add(1)
	go f.ingestSSTLoop()

	// add some routines to add ssts
	var wg sync.WaitGroup
	wg.Add(4)
	totalSize := int64(0)
	concurrency := 4
	count := 500
	var metaSeqLock sync.Mutex
	maxMetaSeq := int32(0)
	for range concurrency {
		go func() {
			defer wg.Done()
			flushCnt := rand.Int31n(10) + 1
			seq := int32(0)
			for i := range count {
				size := int64(rand.Int31n(50) + 1)
				m := &sstMeta{totalSize: size, totalCount: 1}
				atomic.AddInt64(&totalSize, size)
				metaSeq, err := f.enqueueSST(engineCtx, m)
				require.NoError(t, err)
				if int32(i) >= flushCnt {
					f.mutex.RLock()
					err = f.flushEngineWithoutLock(engineCtx)
					require.NoError(t, err)
					f.mutex.RUnlock()
					flushCnt += rand.Int31n(10) + 1
				}
				seq = metaSeq
			}
			metaSeqLock.Lock()
			if atomic.LoadInt32(&maxMetaSeq) < seq {
				atomic.StoreInt32(&maxMetaSeq, seq)
			}
			metaSeqLock.Unlock()
		}()
	}
	wg.Wait()

	f.mutex.RLock()
	err := f.flushEngineWithoutLock(engineCtx)
	require.NoError(t, err)
	f.mutex.RUnlock()

	close(f.sstMetasChan)
	f.wg.Wait()
	require.NoError(t, f.ingestErr.Get())
	require.Equal(t, f.TotalSize.Load(), totalSize)
	require.Equal(t, int64(concurrency*count), f.Length.Load())
	require.Equal(t, atomic.LoadInt32(&maxMetaSeq), f.finishedMetaSeq.Load())
}

func testMergeSSTs(t *testing.T, kvs [][]common.KvPair, meta *sstMeta) {
	// IMPORT INTO and Lightning rely on merging even when disk space is low.
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/lightning/common/GetStorageSize", "return(1)")
	opt := &pebble.Options{
		MemTableSize:             1024 * 1024,
		MaxConcurrentCompactions: func() int { return 16 },
		L0CompactionThreshold:    math.MaxInt32, // set to max try to disable compaction
		L0StopWritesThreshold:    math.MaxInt32, // set to max try to disable compaction
		DisableWAL:               true,
		ReadOnly:                 false,
	}
	db, tmpPath := makePebbleDB(t, opt)
	defer db.Close()
	_, engineUUID := backend.MakeUUID("ww", 0)
	engineCtx, cancel := context.WithCancel(context.Background())

	f := &Engine{
		UUID:         engineUUID,
		sstDir:       tmpPath,
		ctx:          engineCtx,
		cancel:       cancel,
		sstMetasChan: make(chan metaOrFlush, 64),
		config: backend.LocalEngineConfig{
			Compact:            true,
			CompactThreshold:   100,
			CompactConcurrency: 4,
		},
		logger: log.L(),
	}
	f.TS = oracle.GoTimeToTS(time.Now())
	f.db.Store(db)

	createSSTWriter := func() (*sstWriter, error) {
		path := filepath.Join(f.sstDir, uuid.New().String()+".sst")
		writer, err := newSSTWriter(path, 16*1024)
		if err != nil {
			return nil, err
		}
		sw := &sstWriter{sstMeta: &sstMeta{path: path}, writer: writer}
		return sw, nil
	}

	metas := make([]*sstMeta, 0, len(kvs))

	for _, kv := range kvs {
		w, err := createSSTWriter()
		require.NoError(t, err)

		err = w.writeKVs(kv)
		require.NoError(t, err)

		_, err = w.close()
		require.NoError(t, err)
		metas = append(metas, w.sstMeta)
	}

	i := f.newDBSSTIngester()
	newMeta, err := i.mergeSSTs(metas, tmpPath, 16*1024)
	require.NoError(t, err)
	require.NotNil(t, newMeta)

	require.Equal(t, meta.totalCount, newMeta.totalCount)
	require.Equal(t, meta.totalSize, newMeta.totalSize)
}

func TestMergeSSTs(t *testing.T) {
	kvs := make([][]common.KvPair, 0, 5)
	for i := range 5 {
		var pairs []common.KvPair
		for j := range 10 {
			var kv common.KvPair
			kv.Key = make([]byte, 16)
			key := i*100 + j
			binary.BigEndian.PutUint64(kv.Key, uint64(key))
			pairs = append(pairs, kv)
		}

		kvs = append(kvs, pairs)
	}

	testMergeSSTs(t, kvs, &sstMeta{totalCount: 50, totalSize: 800})
}

func TestMergeSSTsDuplicated(t *testing.T) {
	kvs := make([][]common.KvPair, 0, 5)
	for i := range 4 {
		var pairs []common.KvPair
		for j := range 10 {
			var kv common.KvPair
			kv.Key = make([]byte, 16)
			key := i*100 + j
			binary.BigEndian.PutUint64(kv.Key, uint64(key))
			pairs = append(pairs, kv)
		}

		kvs = append(kvs, pairs)
	}

	// make a duplication
	kvs = append(kvs, kvs[0])

	testMergeSSTs(t, kvs, &sstMeta{totalCount: 40, totalSize: 640})
}

type mockPdClient struct {
	pd.Client
	stores  []*metapb.Store
	regions []*router.Region
	closed  bool
	getTS   func(context.Context) (int64, int64, error)
}

func (c *mockPdClient) GetAllStores(ctx context.Context, opts ...opt.GetStoreOption) ([]*metapb.Store, error) {
	return c.stores, nil
}

func (c *mockPdClient) ScanRegions(ctx context.Context, key, endKey []byte, limit int, opts ...opt.GetRegionOption) ([]*router.Region, error) {
	return c.regions, nil
}

func (c *mockPdClient) GetTS(ctx context.Context) (int64, int64, error) {
	if c.getTS != nil {
		return c.getTS(ctx)
	}
	return 1, 2, nil
}

func (c *mockPdClient) GetClusterID(ctx context.Context) uint64 {
	return 1
}

func (c *mockPdClient) WithCallerComponent(component caller.Component) pd.Client {
	return c
}

func (c *mockPdClient) Close() {
	c.closed = true
}

type mockGrpcErr struct{}

func (e mockGrpcErr) GRPCStatus() *status.Status {
	return status.New(codes.Unimplemented, "unimplemented")
}

func (e mockGrpcErr) Error() string {
	return "unimplemented"
}

type mockImportClient struct {
	sst.ImportSSTClient
	store              *metapb.Store
	resp               *sst.IngestResponse
	onceResp           *atomic.Pointer[sst.IngestResponse]
	err                error
	retry              int
	cnt                int
	multiIngestCheckFn func(s *metapb.Store) bool
	apiInvokeRecorder  map[string][]uint64
	marshalFn          func(any) ([]byte, error)
}

func newMockImportClient() *mockImportClient {
	return &mockImportClient{
		multiIngestCheckFn: func(s *metapb.Store) bool {
			return true
		},
	}
}

func (c *mockImportClient) MultiIngest(_ context.Context, req *sst.MultiIngestRequest, _ ...grpc.CallOption) (*sst.IngestResponse, error) {
	defer func() {
		c.cnt++
	}()
	for _, meta := range req.Ssts {
		if meta.RegionId != c.store.GetId() {
			return &sst.IngestResponse{Error: &errorpb.Error{Message: "The file which would be ingested doest not exist."}}, nil
		}
	}
	if c.apiInvokeRecorder != nil {
		c.apiInvokeRecorder["MultiIngest"] = append(c.apiInvokeRecorder["MultiIngest"], c.store.GetId())
	}
	if c.cnt < c.retry {
		if c.err != nil {
			return c.resp, c.err
		}
		if c.onceResp != nil {
			resp := c.onceResp.Swap(&sst.IngestResponse{})
			return resp, nil
		}
		if c.resp != nil {
			return c.resp, nil
		}
	}

	if !c.multiIngestCheckFn(c.store) {
		return nil, mockGrpcErr{}
	}
	return &sst.IngestResponse{}, nil
}

type mockWriteClient struct {
	sst.ImportSST_WriteClient
	writeResp *sst.WriteResponse
	marshalFn func(any) ([]byte, error)
}

func (m mockWriteClient) Send(request *sst.WriteRequest) error {
	return nil
}

func (m mockWriteClient) CloseAndRecv() (*sst.WriteResponse, error) {
	return m.writeResp, nil
}

type baseCodec interface {
	Marshal(v any) ([]byte, error)
	Unmarshal(data []byte, v any) error
}

//go:linkname newContextWithRPCInfo google.golang.org/grpc.newContextWithRPCInfo
func newContextWithRPCInfo(ctx context.Context, failfast bool, codec baseCodec, cp grpc.Compressor, comp encoding.Compressor) context.Context

type mockCodec struct {
	marshalFn func(any) ([]byte, error)
}

func (m mockCodec) Marshal(v any) ([]byte, error) {
	if m.marshalFn != nil {
		return m.marshalFn(v)
	}
	return nil, nil
}

func (m mockCodec) Unmarshal(data []byte, v any) error {
	return nil
}

func (m mockWriteClient) Context() context.Context {
	ctx := context.Background()
	return newContextWithRPCInfo(ctx, false, mockCodec{marshalFn: m.marshalFn}, nil, nil)
}

func (m mockWriteClient) SendMsg(_ any) error {
	return nil
}

func (c *mockImportClient) Write(ctx context.Context, opts ...grpc.CallOption) (sst.ImportSST_WriteClient, error) {
	if c.apiInvokeRecorder != nil {
		c.apiInvokeRecorder["Write"] = append(c.apiInvokeRecorder["Write"], c.store.GetId())
	}
	return mockWriteClient{marshalFn: c.marshalFn, writeResp: &sst.WriteResponse{Metas: []*sst.SSTMeta{
		{RegionId: c.store.GetId()},
	}}}, nil
}

type mockImportClientFactory struct {
	stores            []*metapb.Store
	createClientFn    func(store *metapb.Store) sst.ImportSSTClient
	apiInvokeRecorder map[string][]uint64
}

func (f *mockImportClientFactory) create(_ context.Context, storeID uint64) (sst.ImportSSTClient, error) {
	for _, store := range f.stores {
		if store.Id == storeID {
			return f.createClientFn(store), nil
		}
	}
	return nil, fmt.Errorf("store %d not found", storeID)
}

func (f *mockImportClientFactory) close() {}

type mockPartitionRangeClient struct {
	sst.ImportSSTClient
	add    func(context.Context, *sst.AddPartitionRangeRequest) error
	remove func(context.Context, *sst.RemovePartitionRangeRequest) error
}

func (c *mockPartitionRangeClient) AddForcePartitionRange(ctx context.Context, req *sst.AddPartitionRangeRequest, _ ...grpc.CallOption) (*sst.AddPartitionRangeResponse, error) {
	return nil, c.add(ctx, req)
}

func (c *mockPartitionRangeClient) RemoveForcePartitionRange(ctx context.Context, req *sst.RemovePartitionRangeRequest, _ ...grpc.CallOption) (*sst.RemovePartitionRangeResponse, error) {
	return nil, c.remove(ctx, req)
}

func TestForceTableSplitRange(t *testing.T) {
	synctest.Test(t, testForceTableSplitRange)
}

func testForceTableSplitRange(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stores := []*metapb.Store{
		{Id: 1, StatusAddress: "tikv-1"},
		{Id: 2},
		{Id: 3, StatusAddress: "tiflash", Labels: []*metapb.StoreLabel{{Key: "engine", Value: "tiflash"}}},
		{Id: 4, StatusAddress: "unavailable"},
		{Id: 5, StatusAddress: "tikv-5"},
		{Id: 6, StatusAddress: "tiflash-compute", Labels: []*metapb.StoreLabel{{Key: "engine", Value: "tiflash_compute"}}},
	}
	type call struct {
		storeID  uint64
		ctx      context.Context
		keyRange *sst.Range
		ttl      uint64
	}
	addCalls, removeCalls := make(chan call, len(stores)), make(chan call, len(stores))
	var createdStores []uint64
	releaseAdds, releaseRemovals := make(chan struct{}), make(chan struct{})
	local := &Ingestor{importClientFactory: &mockImportClientFactory{
		// Store 4 simulates a client creation failure.
		stores: []*metapb.Store{stores[0], stores[1], stores[2], stores[4], stores[5]},
		createClientFn: func(store *metapb.Store) sst.ImportSSTClient {
			createdStores = append(createdStores, store.Id)
			var rpcErr error
			if store.Id == 1 {
				rpcErr = errors.New("partition range RPC failed")
			}
			return &mockPartitionRangeClient{
				add: func(ctx context.Context, req *sst.AddPartitionRangeRequest) error {
					addCalls <- call{store.Id, ctx, req.Range, req.TtlSeconds}
					<-releaseAdds
					return rpcErr
				},
				remove: func(ctx context.Context, req *sst.RemovePartitionRangeRequest) error {
					removeCalls <- call{store.Id, ctx, req.Range, 0}
					<-releaseRemovals
					return rpcErr
				},
			}
		},
	}}
	wantRange := &sst.Range{Start: []byte("a"), End: []byte("z")}
	// With zero concurrency only one add may start until we release it.
	var lease *partitionRangeLease
	go func() {
		lease = startPartitionRangeLease(ctx, local.importClientFactory, &local.WorkerConcurrency, wantRange, stores)
	}()
	synctest.Wait()
	startedAdds := len(addCalls)
	close(releaseAdds)
	synctest.Wait()
	require.Equal(t, 1, startedAdds)
	require.NotNil(t, lease)
	require.Equal(t, []uint64{1, 5}, createdStores)
	require.Len(t, addCalls, 2)
	addContexts := make([]context.Context, 0, 2)
	addedStores := make([]uint64, 0, 2)
	for range 2 {
		call := <-addCalls
		require.Equal(t, wantRange, call.keyRange)
		require.Equal(t, uint64(3600), call.ttl)
		require.NoError(t, call.ctx.Err())
		addContexts = append(addContexts, call.ctx)
		addedStores = append(addedStores, call.storeID)
	}
	require.ElementsMatch(t, []uint64{1, 5}, addedStores)
	// Removal must reload concurrency so both calls can start together.
	local.WorkerConcurrency.Store(2)
	go lease.close(ctx)
	synctest.Wait()
	startedRemovals := len(removeCalls)
	close(releaseRemovals)
	synctest.Wait()
	require.Equal(t, 2, startedRemovals)
	require.NoError(t, ctx.Err())
	for _, addCtx := range addContexts {
		require.ErrorIs(t, addCtx.Err(), context.Canceled)
	}
	require.Len(t, removeCalls, 2)
	removedStores := make([]uint64, 0, 2)
	for range 2 {
		call := <-removeCalls
		require.Same(t, ctx, call.ctx)
		require.NoError(t, call.ctx.Err())
		require.Equal(t, wantRange, call.keyRange)
		removedStores = append(removedStores, call.storeID)
	}
	require.ElementsMatch(t, []uint64{1, 5}, removedStores)
}

func TestPartitionRangeLeaseRenewal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		start := time.Now()
		var adds []*sst.AddPartitionRangeRequest
		var renewedAfter time.Duration
		var removed bool
		releaseRenewal := make(chan struct{})
		client := &mockPartitionRangeClient{
			add: func(ctx context.Context, req *sst.AddPartitionRangeRequest) error {
				adds = append(adds, req)
				if len(adds) == 2 {
					renewedAfter = time.Since(start)
					<-ctx.Done()
					<-releaseRenewal
					return ctx.Err()
				}
				return nil
			},
			remove: func(context.Context, *sst.RemovePartitionRangeRequest) error {
				removed = true
				return nil
			},
		}
		// With one worker, the second store waits behind the in-flight renewal.
		var secondAdds, secondRemovals int
		second := &mockPartitionRangeClient{
			add: func(context.Context, *sst.AddPartitionRangeRequest) error {
				secondAdds++
				return nil
			},
			remove: func(context.Context, *sst.RemovePartitionRangeRequest) error {
				secondRemovals++
				return nil
			},
		}
		factory := &mockImportClientFactory{
			stores: []*metapb.Store{{Id: 1, StatusAddress: "tikv-1"}, {Id: 2, StatusAddress: "tikv-2"}},
			createClientFn: func(store *metapb.Store) sst.ImportSSTClient {
				if store.Id == 1 {
					return client
				}
				return second
			},
		}
		keyRange := &sst.Range{Start: []byte("a"), End: []byte("z")}
		lease := startPartitionRangeLease(ctx, factory, atomic2.NewInt32(1), keyRange, factory.stores)
		time.Sleep(12 * time.Minute)
		synctest.Wait()

		// After cancellation, removal must wait for the in-flight renewal RPC to return.
		go lease.close(ctx)
		synctest.Wait()
		removedWhileRenewing := removed
		close(releaseRenewal)
		synctest.Wait()

		require.Len(t, adds, 2)
		require.Equal(t, 12*time.Minute, renewedAfter)
		require.Equal(t, keyRange, adds[1].Range)
		require.Equal(t, uint64(3600), adds[1].TtlSeconds)
		require.False(t, removedWhileRenewing)
		require.True(t, removed)
		require.Equal(t, 1, secondAdds, "a queued renewal must not start after cancellation")
		require.Equal(t, 1, secondRemovals)
	})
}

func TestUnsafeImportAndResetTS(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("skip this test on next-gen kernel")
	}
	ctx := context.Background()
	regionSplitSize := int64(config.SplitRegionSize) * int64(config.MaxSplitRegionSizeRatio)
	regionSplitKeys := int64(config.SplitRegionKeys) * int64(config.MaxSplitRegionSizeRatio)
	physical, logical := time.Now().UnixMilli(), int64(1)
	var tsErr, writeErr error
	pdClient := &mockPdClient{getTS: func(context.Context) (int64, int64, error) {
		if tsErr != nil {
			return 0, 0, tsErr
		}
		allocated := logical
		logical++
		return physical, allocated, nil
	}}
	cfg := getBackendConfig(t)
	cfg.WorkerConcurrency.Store(1)
	local, err := NewBackendForTest(ctx, cfg, &Ingestor{pdCli: pdClient, tikvCodec: keyspace.CodecV1})
	require.NoError(t, err)
	local.pdCli = pdClient
	local.splitCli = initTestSplitClient([][]byte{nil, nil}, nil)
	local.supportMultiIngest = true
	importClient := newMockImportClient()
	importClient.store = &metapb.Store{Id: 1}
	writtenTS := make([]uint64, 0, 2)
	var writtenKVs []common.KvPair
	importClient.marshalFn = func(v any) ([]byte, error) {
		if writeErr != nil {
			return nil, writeErr
		}
		batch := v.(*sst.WriteRequest).GetBatch()
		writtenTS = append(writtenTS, batch.CommitTs)
		for _, pair := range batch.Pairs {
			writtenKVs = append(writtenKVs, common.KvPair{Key: bytes.Clone(pair.Key), Val: bytes.Clone(pair.Value)})
		}
		return nil, nil
	}
	local.importClientFactory = &mockImportClientFactory{
		stores: []*metapb.Store{importClient.store},
		createClientFn: func(*metapb.Store) sst.ImportSSTClient {
			return importClient
		},
	}
	engineID := uuid.New()
	require.NoError(t, local.OpenEngine(ctx, &backend.EngineConfig{}, engineID))
	t.Cleanup(func() {
		require.NoError(t, local.CloseEngine(ctx, &backend.EngineConfig{}, engineID))
		local.Close()
	})
	engineVal, ok := local.engineMgr.engines.Load(engineID)
	require.True(t, ok)
	engine := engineVal.(*Engine)
	expectedTS := make([]uint64, 0, 2)
	expectedKVs := make([]common.KvPair, 0, 2)
	for generation := range 2 {
		pair := common.KvPair{Key: []byte{byte('a' + generation)}, Val: []byte("value")}
		writer, err := local.LocalWriter(ctx, &backend.LocalWriterConfig{}, engineID)
		require.NoError(t, err)
		require.NoError(t, writer.AppendRows(ctx, nil, kv.MakeRowsFromKvPairs([]common.KvPair{pair})))
		_, err = writer.Close(ctx)
		require.NoError(t, err)
		require.NoError(t, local.FlushEngine(ctx, engineID))
		oldDB, oldTS := engine.getDB(), engine.TS
		kvSize := int64(len(pair.Key) + len(pair.Val))
		checkUnchanged := func() {
			require.Same(t, oldDB, engine.getDB())
			require.Equal(t, oldTS, engine.TS)
			require.Equal(t, kvSize, engine.TotalSize.Load())
			require.EqualValues(t, 1, engine.Length.Load())
			require.EqualValues(t, generation, engine.importedKVCount.Load())
			require.Equal(t, int64(generation)*kvSize, engine.importedKVSize.Load())
			value, closer, err := engine.getDB().Get(pair.Key)
			require.NoError(t, err)
			require.Equal(t, pair.Val, value)
			require.NoError(t, closer.Close())
		}

		tsErr = errors.New("PD unavailable")
		require.ErrorContains(t, local.UnsafeImportAndReset(ctx, engineID, regionSplitSize, regionSplitKeys), "PD unavailable")
		require.Equal(t, expectedTS, writtenTS, "TS allocation must fail before importing any data")
		require.Equal(t, generation, importClient.cnt)
		checkUnchanged()
		tsErr = nil

		if generation == 0 {
			writeErr = errors.New("write failed")
			require.ErrorContains(t, local.UnsafeImportAndReset(ctx, engineID, regionSplitSize, regionSplitKeys), "write failed")
			checkUnchanged()
			writeErr = nil
		}

		nextTS := oracle.ComposeTS(physical, logical)
		require.NoError(t, local.UnsafeImportAndReset(ctx, engineID, regionSplitSize, regionSplitKeys))
		expectedTS = append(expectedTS, oldTS)
		expectedKVs = append(expectedKVs, pair)
		require.Equal(t, expectedTS, writtenTS)
		require.Equal(t, expectedKVs, writtenKVs)
		require.Equal(t, generation+1, importClient.cnt)
		require.Equal(t, nextTS, engine.TS)
		require.NotEqual(t, oldTS, engine.TS)
		require.NotSame(t, oldDB, engine.getDB())
		require.Zero(t, engine.TotalSize.Load())
		require.Zero(t, engine.Length.Load())
		require.EqualValues(t, generation+1, engine.importedKVCount.Load())
		require.Equal(t, int64(generation+1)*kvSize, engine.importedKVSize.Load())
		_, _, err = engine.getDB().Get(pair.Key)
		require.ErrorIs(t, err, pebble.ErrNotFound)
	}
}

func TestMultiIngest(t *testing.T) {
	allStores := []*metapb.Store{
		{
			Id:    1,
			State: metapb.StoreState_Offline,
		},
		{
			Id:    2,
			State: metapb.StoreState_Tombstone,
			Labels: []*metapb.StoreLabel{
				{
					Key:   "test",
					Value: "tiflash",
				},
			},
		},
		{
			Id:    3,
			State: metapb.StoreState_Up,
			Labels: []*metapb.StoreLabel{
				{
					Key:   "test",
					Value: "123",
				},
			},
		},
		{
			Id:    4,
			State: metapb.StoreState_Tombstone,
			Labels: []*metapb.StoreLabel{
				{
					Key:   "engine",
					Value: "test",
				},
			},
		},
		{
			Id:    5,
			State: metapb.StoreState_Tombstone,
			Labels: []*metapb.StoreLabel{
				{
					Key:   "engine",
					Value: "test123",
				},
			},
		},
		{
			Id:    6,
			State: metapb.StoreState_Offline,
			Labels: []*metapb.StoreLabel{
				{
					Key:   "engine",
					Value: "tiflash",
				},
			},
		},
		{
			Id:    7,
			State: metapb.StoreState_Up,
			Labels: []*metapb.StoreLabel{
				{
					Key:   "test",
					Value: "123",
				},
				{
					Key:   "engine",
					Value: "tiflash",
				},
			},
		},
		{
			Id:    8,
			State: metapb.StoreState_Up,
		},
	}
	cases := []struct {
		filter             func(store *metapb.Store) bool
		multiIngestSupport func(s *metapb.Store) bool
		retry              int
		err                error
		supportMutliIngest bool
		retErr             string
	}{
		// test up stores with all support multiIngest
		{
			func(store *metapb.Store) bool {
				return store.State == metapb.StoreState_Up
			},
			func(s *metapb.Store) bool {
				return true
			},
			0,
			nil,
			true,
			"",
		},
		// test all up stores with tiflash not support multi ingest
		{
			func(store *metapb.Store) bool {
				return store.State == metapb.StoreState_Up
			},
			func(s *metapb.Store) bool {
				return !engine.IsTiFlash(s)
			},
			0,
			nil,
			true,
			"",
		},
		// test all up stores with only tiflash support multi ingest
		{
			func(store *metapb.Store) bool {
				return store.State == metapb.StoreState_Up
			},
			func(s *metapb.Store) bool {
				return engine.IsTiFlash(s)
			},
			0,
			nil,
			false,
			"",
		},
		// test all up stores with some non-tiflash store support multi ingest
		{
			func(store *metapb.Store) bool {
				return store.State == metapb.StoreState_Up
			},
			func(s *metapb.Store) bool {
				return len(s.Labels) > 0
			},
			0,
			nil,
			false,
			"",
		},
		// test all stores with all states
		{
			func(store *metapb.Store) bool {
				return true
			},
			func(s *metapb.Store) bool {
				return true
			},
			0,
			nil,
			true,
			"",
		},
		// test all non-tiflash stores that support multi ingests
		{
			func(store *metapb.Store) bool {
				return !engine.IsTiFlash(store)
			},
			func(s *metapb.Store) bool {
				return !engine.IsTiFlash(s)
			},
			0,
			nil,
			true,
			"",
		},
		// test only up stores support multi ingest
		{
			func(store *metapb.Store) bool {
				return true
			},
			func(s *metapb.Store) bool {
				return s.State == metapb.StoreState_Up
			},
			0,
			nil,
			true,
			"",
		},
		// test only offline/tombstore stores support multi ingest
		{
			func(store *metapb.Store) bool {
				return true
			},
			func(s *metapb.Store) bool {
				return s.State != metapb.StoreState_Up
			},
			0,
			nil,
			false,
			"",
		},
		// test grpc return error but no tiflash
		{
			func(store *metapb.Store) bool {
				return !engine.IsTiFlash(store)
			},
			func(s *metapb.Store) bool {
				return true
			},
			math.MaxInt32,
			errors.New("mock error"),
			false,
			"",
		},
		// test grpc return error and contains offline tiflash
		{
			func(store *metapb.Store) bool {
				return !engine.IsTiFlash(store) || store.State != metapb.StoreState_Up
			},
			func(s *metapb.Store) bool {
				return true
			},
			math.MaxInt32,
			errors.New("mock error"),
			false,
			"",
		},
		// test grpc return error
		{
			func(store *metapb.Store) bool {
				return true
			},
			func(s *metapb.Store) bool {
				return true
			},
			math.MaxInt32,
			errors.New("mock error"),
			false,
			"mock error",
		},
		// test grpc return error only once
		{
			func(store *metapb.Store) bool {
				return true
			},
			func(s *metapb.Store) bool {
				return true
			},
			1,
			errors.New("mock error"),
			true,
			"",
		},
	}

	for _, testCase := range cases {
		stores := make([]*metapb.Store, 0, len(allStores))
		for _, s := range allStores {
			if testCase.filter(s) {
				stores = append(stores, s)
			}
		}

		importCli := &mockImportClient{
			cnt:                0,
			retry:              testCase.retry,
			err:                testCase.err,
			multiIngestCheckFn: testCase.multiIngestSupport,
		}

		local := &Ingestor{
			pdCli: &mockPdClient{stores: stores},
			importClientFactory: &mockImportClientFactory{
				stores: allStores,
				createClientFn: func(store *metapb.Store) sst.ImportSSTClient {
					importCli.store = store
					return importCli
				},
			},
		}
		supportMultiIngest, err := checkMultiIngestSupport(context.Background(), local.pdCli, local.importClientFactory)
		if err != nil {
			require.Contains(t, err.Error(), testCase.retErr)
		} else {
			require.Equal(t, testCase.supportMutliIngest, supportMultiIngest)
		}
	}
}

// mockIngestData must be ordered on the first element of each [2][]byte.
// there cannot be duplicated items.
type mockIngestData [][2][]byte

func (m mockIngestData) GetFirstAndLastKey(lowerBound, upperBound []byte) ([]byte, []byte, error) {
	i, j := m.getFirstAndLastKeyIdx(lowerBound, upperBound)
	if i == -1 {
		return nil, nil, nil
	}
	return m[i][0], m[j][0], nil
}

func (m mockIngestData) getFirstAndLastKeyIdx(lowerBound, upperBound []byte) (int, int) {
	var first int
	if len(lowerBound) == 0 {
		first = 0
	} else {
		i, _ := sort.Find(len(m), func(i int) int {
			return bytes.Compare(lowerBound, m[i][0])
		})
		if i == len(m) {
			return -1, -1
		}
		first = i
	}

	var last int
	if len(upperBound) == 0 {
		last = len(m) - 1
	} else {
		i, _ := sort.Find(len(m), func(i int) int {
			return bytes.Compare(upperBound, m[i][1])
		})
		if i == 0 {
			return -1, -1
		}
		if i == len(m) || !bytes.Equal(upperBound, m[i][1]) {
			last = i - 1
		} else {
			last = i
		}
	}
	return first, last
}

type mockIngestIter struct {
	data mockIngestData
	// [startIdx, endIdx)
	startIdx, endIdx, curIdx int
}

func (m *mockIngestIter) First() bool {
	m.curIdx = m.startIdx
	return true
}

func (m *mockIngestIter) Valid() bool { return m.curIdx < m.endIdx }

func (m *mockIngestIter) Next() bool {
	m.curIdx++
	return m.Valid()
}

func (m *mockIngestIter) Key() []byte { return m.data[m.curIdx][0] }

func (m *mockIngestIter) Value() []byte { return m.data[m.curIdx][1] }

func (m *mockIngestIter) Close() error { return nil }

func (m *mockIngestIter) Error() error { return nil }

func (m *mockIngestIter) ReleaseBuf() {}

func (m mockIngestData) NewIter(_ context.Context, lowerBound, upperBound []byte, _ *membuf.Pool) engineapi.ForwardIter {
	i, j := m.getFirstAndLastKeyIdx(lowerBound, upperBound)
	return &mockIngestIter{data: m, startIdx: i, endIdx: j + 1, curIdx: i}
}

func (m mockIngestData) GetTS() uint64 { return oracle.GoTimeToTS(time.Now()) }

func (m mockIngestData) IncRef() {}

func (m mockIngestData) DecRef() {}

func (m mockIngestData) Finish(_, _ int64) {}

type blockingDecRefIngestData struct {
	mockIngestData
	allowDecRef <-chan struct{}
	decRefDone  chan<- struct{}
}

func (m *blockingDecRefIngestData) DecRef() {
	<-m.allowDecRef
	close(m.decRefDone)
}

var dummyRegionInfo = &split.RegionInfo{
	Region: &metapb.Region{Id: 1, Peers: []*metapb.Peer{{Id: 1, StoreId: 1}}},
	Leader: &metapb.Peer{Id: 1, StoreId: 1},
}

func TestCheckPeersBusy(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("skip this test on next-gen kernel")
	}
	backup := maxRetryBackoffSecond
	maxRetryBackoffSecond = 300
	t.Cleanup(func() {
		maxRetryBackoffSecond = backup
	})

	apiInvokeRecorder := map[string][]uint64{}
	serverIsBusyResp := &sst.IngestResponse{
		Error: &errorpb.Error{
			ServerIsBusy: &errorpb.ServerIsBusy{},
		}}

	createTimeStore12 := 0
	local := &Ingestor{
		bufferPool: membuf.NewPool(),
		importClientFactory: &mockImportClientFactory{
			stores: []*metapb.Store{
				{Id: 11}, {Id: 12}, {Id: 13}, // region ["a", "b")
				{Id: 21}, {Id: 22}, {Id: 23}, // region ["b", "")
			},
			createClientFn: func(store *metapb.Store) sst.ImportSSTClient {
				importCli := newMockImportClient()
				importCli.store = store
				importCli.apiInvokeRecorder = apiInvokeRecorder
				if store.Id == 12 {
					createTimeStore12++
					// the second time is checkWriteStall, we mock a busy response
					if createTimeStore12 == 2 {
						importCli.retry = 1
						importCli.resp = serverIsBusyResp
					}
				}
				return importCli
			},
		},
		logger:             log.L(),
		writeLimiter:       newStoreWriteLimiter(0),
		supportMultiIngest: true,
		BackendConfig: BackendConfig{
			ShouldCheckWriteStall: true,
			LocalStoreDir:         path.Join(t.TempDir(), "sorted-kv"),
		},
		tikvCodec: keyspace.CodecV1,
	}
	t.Cleanup(local.Close)

	data := mockIngestData{{[]byte("a"), []byte("a")}, {[]byte("b"), []byte("b")}}

	var (
		workGroup, workerCtx = util.NewErrorGroupWithRecoverWithCtx(context.Background())
		jobToWorkerCh        = make(chan *regionJob, 10)
		jobFromWorkerCh      = make(chan *regionJob)
	)
	pool := getRegionJobWorkerPool(workerCtx, &sync.WaitGroup{}, local, nil, jobToWorkerCh, jobFromWorkerCh, 0)

	retryJob := &regionJob{
		keyRange: engineapi.Range{Start: []byte("a"), End: []byte("b")},
		region: &split.RegionInfo{
			Region: &metapb.Region{
				Id: 1,
				Peers: []*metapb.Peer{
					{Id: 1, StoreId: 11}, {Id: 2, StoreId: 12}, {Id: 3, StoreId: 13},
				},
				StartKey: []byte("a"),
				EndKey:   []byte("b"),
			},
			Leader: &metapb.Peer{Id: 1, StoreId: 11},
		},
		stage:      regionScanned,
		ingestData: data,
		retryCount: 20,
		waitUntil:  time.Now().Add(-time.Second),
	}
	jobToWorkerCh <- retryJob

	jobToWorkerCh <- &regionJob{
		keyRange: engineapi.Range{Start: []byte("b"), End: []byte("")},
		region: &split.RegionInfo{
			Region: &metapb.Region{
				Id: 4,
				Peers: []*metapb.Peer{
					{Id: 4, StoreId: 21}, {Id: 5, StoreId: 22}, {Id: 6, StoreId: 23},
				},
				StartKey: []byte("b"),
				EndKey:   []byte(""),
			},
			Leader: &metapb.Peer{Id: 4, StoreId: 21},
		},
		stage:      regionScanned,
		ingestData: data,
		retryCount: 20,
		waitUntil:  time.Now().Add(-time.Second),
	}

	retryJobs := make(chan *regionJob, 1)

	wctx := workerpool.NewContext(workerCtx)
	workGroup.Go(func() error {
		pool.Start(wctx)
		<-wctx.Done()
		pool.Release()
		return wctx.OperatorErr()
	})

	workGroup.Go(func() error {
		job := <-jobFromWorkerCh
		job.retryCount++
		retryJobs <- job
		<-jobFromWorkerCh

		wctx.Cancel()
		return nil
	})

	require.NoError(t, workGroup.Wait())

	require.Eventually(t, func() bool {
		return len(retryJobs) == 1
	}, 300*time.Second, time.Second)
	j := <-retryJobs
	require.Same(t, retryJob, j)
	require.Equal(t, 21, retryJob.retryCount)
	require.Equal(t, wrote, retryJob.stage)

	require.Equal(t, []uint64{11, 12, 13, 21, 22, 23}, apiInvokeRecorder["Write"])
	// store 12 has a follower busy, so it will break the workflow for region (11, 12, 13)
	require.Equal(t, []uint64{11, 12, 21, 22, 23, 21}, apiInvokeRecorder["MultiIngest"])
	// region (11, 12, 13) has key range ["a", "b"), it's not finished.
	require.Equal(t, []byte("a"), retryJob.keyRange.Start)
	require.Equal(t, []byte("b"), retryJob.keyRange.End)
}

func TestNotLeaderErrorNeedUpdatePeers(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("skip this test on next-gen kernel")
	}

	// test lightning using stale region info (1,2,3), now the region is (11,12,13)
	apiInvokeRecorder := map[string][]uint64{}
	notLeaderResp := &sst.IngestResponse{
		Error: &errorpb.Error{
			NotLeader: &errorpb.NotLeader{Leader: &metapb.Peer{StoreId: 11}},
		}}

	local := &Ingestor{
		bufferPool: membuf.NewPool(),
		splitCli:   initTestSplitClient3Replica([][]byte{{}, {'a'}, {}}, nil),
		importClientFactory: &mockImportClientFactory{
			stores: []*metapb.Store{
				{Id: 1}, {Id: 2}, {Id: 3},
				{Id: 11}, {Id: 12}, {Id: 13},
			},
			createClientFn: func(store *metapb.Store) sst.ImportSSTClient {
				importCli := newMockImportClient()
				importCli.store = store
				importCli.apiInvokeRecorder = apiInvokeRecorder
				if store.Id == 1 {
					importCli.retry = 1
					importCli.resp = notLeaderResp
				}
				return importCli
			},
		},
		logger:             log.L(),
		writeLimiter:       newStoreWriteLimiter(0),
		supportMultiIngest: true,
		BackendConfig: BackendConfig{
			ShouldCheckWriteStall: true,
			LocalStoreDir:         path.Join(t.TempDir(), "sorted-kv"),
		},
		tikvCodec: keyspace.CodecV1,
	}
	t.Cleanup(local.Close)

	var (
		workGroup, workerCtx = util.NewErrorGroupWithRecoverWithCtx(context.Background())
		jobToWorkerCh        = make(chan *regionJob, 10)
		jobFromWorkerCh      = make(chan *regionJob)
	)
	pool := getRegionJobWorkerPool(workerCtx, &sync.WaitGroup{}, local, nil, jobToWorkerCh, jobFromWorkerCh, 0)

	data := mockIngestData{{[]byte("a"), []byte("a")}}

	staleJob := &regionJob{
		keyRange: engineapi.Range{Start: []byte("a"), End: []byte("b")},
		region: &split.RegionInfo{
			Region: &metapb.Region{
				Id: 1,
				Peers: []*metapb.Peer{
					{Id: 1, StoreId: 1}, {Id: 2, StoreId: 2}, {Id: 3, StoreId: 3},
				},
				StartKey: []byte("a"),
				EndKey:   []byte(""),
			},
			Leader: &metapb.Peer{Id: 1, StoreId: 1},
		},
		stage:      regionScanned,
		ingestData: data,
	}
	jobToWorkerCh <- staleJob

	wctx := workerpool.NewContext(workerCtx)
	workGroup.Go(func() error {
		pool.Start(wctx)
		<-wctx.Done()
		pool.Release()
		return wctx.OperatorErr()
	})

	workGroup.Go(func() error {
		for {
			job := <-jobFromWorkerCh
			if job.stage == ingested {
				wctx.Cancel()
				return nil
			}
			jobToWorkerCh <- job
		}
	})

	require.NoError(t, workGroup.Wait())

	// "ingest" to test peers busy of stale region: 1,2,3
	// then "write" to stale region: 1,2,3
	// then "ingest" to stale leader: 1
	// then meet NotLeader error, scanned new region (11,12,13)
	// repeat above for 11,12,13
	require.Equal(t, []uint64{1, 2, 3, 11, 12, 13}, apiInvokeRecorder["Write"])
	require.Equal(t, []uint64{1, 2, 3, 1, 11, 12, 13, 11}, apiInvokeRecorder["MultiIngest"])
}

func TestPartialWriteIngestErrorWontPanic(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("skip this test on next-gen kernel")
	}

	// let lightning meet any error that will call convertStageTo(needRescan)
	apiInvokeRecorder := map[string][]uint64{}
	notLeaderResp := &sst.IngestResponse{
		Error: &errorpb.Error{
			NotLeader: &errorpb.NotLeader{Leader: &metapb.Peer{StoreId: 11}},
		}}

	local := &Ingestor{
		bufferPool: membuf.NewPool(),
		splitCli:   initTestSplitClient3Replica([][]byte{{}, {'c'}}, nil),
		importClientFactory: &mockImportClientFactory{
			stores: []*metapb.Store{
				{Id: 1}, {Id: 2}, {Id: 3},
			},
			createClientFn: func(store *metapb.Store) sst.ImportSSTClient {
				importCli := newMockImportClient()
				importCli.store = store
				importCli.apiInvokeRecorder = apiInvokeRecorder
				if store.Id == 1 {
					importCli.retry = 1
					importCli.resp = notLeaderResp
				}
				return importCli
			},
		},
		logger:             log.L(),
		writeLimiter:       newStoreWriteLimiter(0),
		supportMultiIngest: true,
		tikvCodec:          keyspace.CodecV1,
		BackendConfig: BackendConfig{
			LocalStoreDir: path.Join(t.TempDir(), "sorted-kv"),
		},
	}
	t.Cleanup(local.Close)

	data := mockIngestData{{[]byte("a"), []byte("a")}, {[]byte("a2"), []byte("a2")}}

	var (
		workGroup, workerCtx = util.NewErrorGroupWithRecoverWithCtx(context.Background())
		jobToWorkerCh        = make(chan *regionJob, 10)
		jobFromWorkerCh      = make(chan *regionJob)
	)
	pool := getRegionJobWorkerPool(workerCtx, &sync.WaitGroup{}, local, nil, jobToWorkerCh, jobFromWorkerCh, 0)

	partialWriteJob := &regionJob{
		keyRange: engineapi.Range{Start: []byte("a"), End: []byte("c")},
		region: &split.RegionInfo{
			Region: &metapb.Region{
				Id: 1,
				Peers: []*metapb.Peer{
					{Id: 1, StoreId: 1}, {Id: 2, StoreId: 2}, {Id: 3, StoreId: 3},
				},
				StartKey: []byte("a"),
				EndKey:   []byte("c"),
			},
			Leader: &metapb.Peer{Id: 1, StoreId: 1},
		},
		stage:      regionScanned,
		ingestData: data,
		// use small regionSplitSize to trigger partial write
		regionSplitSize: 1,
	}

	jobToWorkerCh <- partialWriteJob

	wctx := workerpool.NewContext(workerCtx)
	workGroup.Go(func() error {
		pool.Start(wctx)
		<-wctx.Done()
		pool.Release()
		return wctx.OperatorErr()
	})

	workGroup.Go(func() error {
		for {
			job := <-jobFromWorkerCh
			if job.stage == regionScanned {
				wctx.Cancel()
				return nil
			}
			require.Fail(t, "job stage %s is not expected", job.stage)
		}
	})

	require.NoError(t, workGroup.Wait())

	require.Equal(t, []uint64{1, 2, 3}, apiInvokeRecorder["Write"])
	require.Equal(t, []uint64{1}, apiInvokeRecorder["MultiIngest"])
}

func TestPartialWriteIngestBusy(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("skip this test on next-gen kernel")
	}

	apiInvokeRecorder := map[string][]uint64{}
	notLeaderResp := &sst.IngestResponse{
		Error: &errorpb.Error{
			ServerIsBusy: &errorpb.ServerIsBusy{},
		}}
	onceResp := &atomic.Pointer[sst.IngestResponse]{}
	onceResp.Store(notLeaderResp)

	local := &Ingestor{
		bufferPool: membuf.NewPool(),
		splitCli:   initTestSplitClient3Replica([][]byte{{}, {'c'}}, nil),
		importClientFactory: &mockImportClientFactory{
			stores: []*metapb.Store{
				{Id: 1}, {Id: 2}, {Id: 3},
			},
			createClientFn: func(store *metapb.Store) sst.ImportSSTClient {
				importCli := newMockImportClient()
				importCli.store = store
				importCli.apiInvokeRecorder = apiInvokeRecorder
				if store.Id == 1 {
					importCli.retry = 1
					importCli.onceResp = onceResp
				}
				return importCli
			},
		},
		logger:             log.L(),
		writeLimiter:       newStoreWriteLimiter(0),
		supportMultiIngest: true,
		tikvCodec:          keyspace.CodecV1,
		BackendConfig: BackendConfig{
			LocalStoreDir: path.Join(t.TempDir(), "sorted-kv"),
		},
	}
	t.Cleanup(local.Close)
	var err error

	db, tmpPath := makePebbleDB(t, nil)
	_, engineUUID := backend.MakeUUID("ww", 0)
	engineCtx, cancel2 := context.WithCancel(context.Background())
	f := &Engine{
		UUID:         engineUUID,
		sstDir:       tmpPath,
		ctx:          engineCtx,
		cancel:       cancel2,
		sstMetasChan: make(chan metaOrFlush, 64),
		keyAdapter:   common.NoopKeyAdapter{},
		logger:       log.L(),
	}
	f.TS = oracle.GoTimeToTS(time.Now())
	f.db.Store(db)
	err = db.Set([]byte("a"), []byte("a"), nil)
	require.NoError(t, err)
	err = db.Set([]byte("a2"), []byte("a2"), nil)
	require.NoError(t, err)

	var (
		workGroup, workerCtx = util.NewErrorGroupWithRecoverWithCtx(context.Background())
		jobToWorkerCh        = make(chan *regionJob, 10)
		jobFromWorkerCh      = make(chan *regionJob)
	)
	pool := getRegionJobWorkerPool(workerCtx, &sync.WaitGroup{}, local, nil, jobToWorkerCh, jobFromWorkerCh, 0)

	partialWriteJob := &regionJob{
		keyRange: engineapi.Range{Start: []byte("a"), End: []byte("c")},
		region: &split.RegionInfo{
			Region: &metapb.Region{
				Id: 1,
				Peers: []*metapb.Peer{
					{Id: 1, StoreId: 1}, {Id: 2, StoreId: 2}, {Id: 3, StoreId: 3},
				},
				StartKey: []byte("a"),
				EndKey:   []byte("c"),
			},
			Leader: &metapb.Peer{Id: 1, StoreId: 1},
		},
		stage:      regionScanned,
		ingestData: f,
		// use small regionSplitSize to trigger partial write
		regionSplitSize: 1,
	}

	jobToWorkerCh <- partialWriteJob

	wctx := workerpool.NewContext(workerCtx)
	workGroup.Go(func() error {
		pool.Start(wctx)
		<-wctx.Done()
		pool.Release()
		return wctx.OperatorErr()
	})

	workGroup.Go(func() error {
		for {
			job := <-jobFromWorkerCh
			switch job.stage {
			case wrote:
				// mimic retry later
				jobToWorkerCh <- job
			case ingested:
				// partially write will change the start key
				require.Equal(t, []byte("a2"), job.keyRange.Start)
				require.Equal(t, []byte("c"), job.keyRange.End)
				wctx.Cancel()
				return nil
			default:
				require.Fail(t, "job stage %s is not expected, job: %v", job.stage, job)
			}
		}
	})

	require.NoError(t, workGroup.Wait())

	require.Equal(t, int64(2), f.importedKVCount.Load())

	require.Equal(t, []uint64{1, 2, 3, 1, 2, 3}, apiInvokeRecorder["Write"])
	require.Equal(t, []uint64{1, 1, 1}, apiInvokeRecorder["MultiIngest"])

	require.NoError(t, f.Close())
}

// mockGetSizeProperties mocks that 50MB * 20 SST file.
func mockGetSizeProperties(log.Logger, *pebble.DB, common.KeyAdapter) (*sizeProperties, error) {
	props := newSizeProperties()
	// keys starts with 0 is meta keys, so we start with 1.
	for i := byte(1); i <= 10; i++ {
		rangeProps := &rangeProperty{
			Key: []byte{i},
			rangeOffsets: rangeOffsets{
				Size: 50 * units.MiB,
				Keys: 100_000,
			},
		}
		props.add(rangeProps)
		rangeProps = &rangeProperty{
			Key: []byte{i, 1},
			rangeOffsets: rangeOffsets{
				Size: 50 * units.MiB,
				Keys: 100_000,
			},
		}
		props.add(rangeProps)
	}
	return props, nil
}

type panicSplitRegionClient struct{}

func (p panicSplitRegionClient) BeforeSplitRegion(context.Context, *split.RegionInfo, [][]byte) (*split.RegionInfo, [][]byte) {
	panic("should not be called")
}

func (p panicSplitRegionClient) AfterSplitRegion(context.Context, *split.RegionInfo, [][]byte, []*split.RegionInfo, error) ([]*split.RegionInfo, error) {
	panic("should not be called")
}

func (p panicSplitRegionClient) BeforeScanRegions(ctx context.Context, key, endKey []byte, limit int) ([]byte, []byte, int) {
	return key, endKey, limit
}

func (p panicSplitRegionClient) AfterScanRegions(infos []*split.RegionInfo, err error) ([]*split.RegionInfo, error) {
	return infos, err
}

func TestSplitRangeAgain4BigRegion(t *testing.T) {
	backup := getSizePropertiesFn
	getSizePropertiesFn = mockGetSizeProperties
	t.Cleanup(func() {
		getSizePropertiesFn = backup
	})

	local := &Ingestor{
		splitCli: initTestSplitClient(
			[][]byte{{1}, {11}},      // we have one big region
			panicSplitRegionClient{}, // make sure no further split region
		),
	}
	local.WorkerConcurrency.Store(1)
	db, tmpPath := makePebbleDB(t, nil)
	_, engineUUID := backend.MakeUUID("ww", 0)
	ctx := context.Background()
	engineCtx, cancel := context.WithCancel(context.Background())
	f := &Engine{
		UUID:                 engineUUID,
		sstDir:               tmpPath,
		ctx:                  engineCtx,
		cancel:               cancel,
		sstMetasChan:         make(chan metaOrFlush, 64),
		keyAdapter:           common.NoopKeyAdapter{},
		logger:               log.L(),
		regionSplitKeysCache: [][]byte{{1}, {11}},
		regionSplitSize:      1 << 30,
	}
	f.TS = oracle.GoTimeToTS(time.Now())
	f.db.Store(db)
	// keys starts with 0 is meta keys, so we start with 1.
	for i := byte(1); i <= 10; i++ {
		err := db.Set([]byte{i}, []byte{i}, nil)
		require.NoError(t, err)
		err = db.Set([]byte{i, 1}, []byte{i, 1}, nil)
		require.NoError(t, err)
	}

	jobCh := make(chan *regionJob, 10)
	jobWg := sync.WaitGroup{}
	err := local.generateAndSendJob(
		ctx,
		f,
		10*units.GB,
		1<<30,
		jobCh,
		&jobWg,
	)
	require.NoError(t, err)
	require.Len(t, jobCh, 10)
	for i := range 9 {
		job := <-jobCh
		require.Equal(t, []byte{byte(i + 1)}, job.keyRange.Start)
		require.Equal(t, []byte{byte(i + 2)}, job.keyRange.End)
		jobWg.Done()
	}
	// the end key of the last job is different, it's the nextKey of the last key
	job := <-jobCh
	require.Equal(t, []byte{10}, job.keyRange.Start)
	require.Equal(t, []byte{10, 1, 0}, job.keyRange.End)
	jobWg.Done()

	jobWg.Wait()
	require.NoError(t, f.Close())
}

func TestSplitRangeAgain4BigRegionExternalEngine(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("skip this test on next-gen kernel")
	}
	ctx := context.Background()
	local := &Ingestor{
		splitCli: initTestSplitClient(
			[][]byte{{1}, {11}},      // we have one big region
			panicSplitRegionClient{}, // make sure no further split region
		),
	}
	local.WorkerConcurrency.Store(1)

	keys := make([][]byte, 0, 10)
	value := make([][]byte, 0, 10)
	for i := byte(1); i <= 10; i++ {
		keys = append(keys, []byte{i})
		value = append(value, []byte{i})
	}
	memStore := objstore.NewMemStorage()

	dataFiles, statFiles, err := globalsort.MockExternalEngine(memStore, keys, value)
	require.NoError(t, err)

	extEngine := globalsort.NewExternalEngine(
		ctx,
		&globalsort.EngineConfig{
			ExtStore:      memStore,
			DataFiles:     dataFiles,
			StatFiles:     statFiles,
			StartKey:      []byte{1},
			EndKey:        []byte{10},
			JobKeys:       keys,
			SplitKeys:     [][]byte{{1}, {11}},
			TotalFileSize: 456,
			TotalKVCount:  789,
			CheckHotspot:  true,
			MemCapacity:   16 * units.GiB,
			OnDup:         engineapi.OnDuplicateKeyIgnore,
		},
		10,
		123,
	)

	jobCh := make(chan *regionJob, 9)
	jobWg := sync.WaitGroup{}
	err = local.generateAndSendJob(
		ctx,
		extEngine,
		10*units.GB,
		1<<30,
		jobCh,
		&jobWg,
	)
	require.NoError(t, err)
	require.Len(t, jobCh, 9)
	for i := range 9 {
		job := <-jobCh
		require.Equal(t, []byte{byte(i + 1)}, job.keyRange.Start)
		require.Equal(t, []byte{byte(i + 2)}, job.keyRange.End)
		firstKey, lastKey, err := job.ingestData.GetFirstAndLastKey(job.keyRange.Start, job.keyRange.End)
		require.NoError(t, err)
		require.Equal(t, []byte{byte(i + 1)}, firstKey)
		require.Equal(t, []byte{byte(i + 1)}, lastKey)
		jobWg.Done()
	}
	jobWg.Wait()
}

func getSuccessInjectedBehaviour() []injectedBehaviour {
	return []injectedBehaviour{
		{
			write: injectedWriteBehaviour{
				result: &tikvWriteResult{
					remainingStartKey: nil,
				},
			},
		},
		{
			ingest: injectedIngestBehaviour{},
		},
	}
}

func getNeedRescanWhenIngestBehaviour() []injectedBehaviour {
	return []injectedBehaviour{
		{
			write: injectedWriteBehaviour{
				result: &tikvWriteResult{
					remainingStartKey: nil,
				},
			},
		},
		{
			ingest: injectedIngestBehaviour{
				err: &ingestcli.IngestAPIError{Err: errdef.ErrKVEpochNotMatch},
			},
		},
	}
}

func TestDoImport(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("skip this test on next-gen kernel")
	}
	backup := maxRetryBackoffSecond
	maxRetryBackoffSecond = 1
	t.Cleanup(func() {
		maxRetryBackoffSecond = backup
	})

	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/skipSplitAndScatter", "return()")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/fakeRegionJobs", "return()")

	// test that
	// - one job need rescan when ingest
	// - one job need retry when write
	initRegionKeys := [][]byte{{'a'}, {'b'}, {'c'}, {'d'}}
	fakeRegionJobs = map[[2]string]struct {
		jobs []*regionJob
		err  error
	}{
		{"a", "b"}: {
			jobs: []*regionJob{
				{
					keyRange:   engineapi.Range{Start: []byte{'a'}, End: []byte{'b'}},
					ingestData: &Engine{},
					injected: append([]injectedBehaviour{
						{
							write: injectedWriteBehaviour{
								err: status.Error(codes.Unknown, "RequestTooNew"),
							},
						},
					}, getSuccessInjectedBehaviour()...),
					region: dummyRegionInfo,
				},
			},
		},
		{"b", "c"}: {
			jobs: []*regionJob{
				{
					keyRange:   engineapi.Range{Start: []byte{'b'}, End: []byte{'c'}},
					ingestData: &Engine{},
					injected: []injectedBehaviour{
						{
							write: injectedWriteBehaviour{
								result: &tikvWriteResult{
									remainingStartKey: []byte{'b', '2'},
								},
							},
						},
						{
							ingest: injectedIngestBehaviour{},
						},
						{
							write: injectedWriteBehaviour{
								result: &tikvWriteResult{
									remainingStartKey: nil,
								},
							},
						},
						{
							ingest: injectedIngestBehaviour{},
						},
					},
					region: dummyRegionInfo,
				},
			},
		},
		{"c", "d"}: {
			jobs: []*regionJob{
				{
					keyRange:   engineapi.Range{Start: []byte{'c'}, End: []byte{'c', '2'}},
					ingestData: &Engine{},
					injected:   getNeedRescanWhenIngestBehaviour(),
					region:     dummyRegionInfo,
				},
				{
					keyRange:   engineapi.Range{Start: []byte{'c', '2'}, End: []byte{'d'}},
					ingestData: &Engine{},
					injected: []injectedBehaviour{
						{
							write: injectedWriteBehaviour{
								// a retryable error
								err: status.Error(codes.Unknown, "is not fully replicated"),
							},
						},
					},
					region: dummyRegionInfo,
				},
			},
		},
		{"c", "c2"}: {
			jobs: []*regionJob{
				{
					keyRange:   engineapi.Range{Start: []byte{'c'}, End: []byte{'c', '2'}},
					ingestData: &Engine{},
					injected:   getSuccessInjectedBehaviour(),
					region:     dummyRegionInfo,
				},
			},
		},
		{"c2", "d"}: {
			jobs: []*regionJob{
				{
					keyRange:   engineapi.Range{Start: []byte{'c', '2'}, End: []byte{'d'}},
					ingestData: &Engine{},
					injected:   getSuccessInjectedBehaviour(),
					region:     dummyRegionInfo,
				},
			},
		},
	}

	ctx := context.Background()
	l := &Ingestor{
		BackendConfig: BackendConfig{
			WorkerConcurrency: toAtomic(2),
		},
	}
	e := &Engine{regionSplitKeysCache: initRegionKeys}
	err := l.doImport(ctx, e, initRegionKeys, int64(config.SplitRegionSize), int64(config.SplitRegionKeys))
	require.NoError(t, err)
	for _, v := range fakeRegionJobs {
		for _, job := range v.jobs {
			require.Len(t, job.injected, 0)
		}
	}

	// test first call to generateJobForRange meet error

	fakeRegionJobs = map[[2]string]struct {
		jobs []*regionJob
		err  error
	}{
		{"a", "b"}: {
			jobs: []*regionJob{
				{
					keyRange:   engineapi.Range{Start: []byte{'a'}, End: []byte{'b'}},
					ingestData: &Engine{},
					injected:   getSuccessInjectedBehaviour(),
					region:     dummyRegionInfo,
				},
			},
		},
		{"b", "c"}: {
			err: errors.New("meet error when generateJobForRange"),
		},
	}
	err = l.doImport(ctx, e, initRegionKeys, int64(config.SplitRegionSize), int64(config.SplitRegionKeys))
	require.ErrorContains(t, err, "meet error when generateJobForRange")

	// test second call to generateJobForRange (needRescan) meet error

	fakeRegionJobs = map[[2]string]struct {
		jobs []*regionJob
		err  error
	}{
		{"a", "b"}: {
			jobs: []*regionJob{
				{
					keyRange:   engineapi.Range{Start: []byte{'a'}, End: []byte{'a', '2'}},
					ingestData: &Engine{},
					injected:   getNeedRescanWhenIngestBehaviour(),
					region:     dummyRegionInfo,
				},
				{
					keyRange:   engineapi.Range{Start: []byte{'a', '2'}, End: []byte{'b'}},
					ingestData: &Engine{},
					injected:   getSuccessInjectedBehaviour(),
					region:     dummyRegionInfo,
				},
			},
		},
		{"b", "c"}: {
			jobs: []*regionJob{
				{
					keyRange:   engineapi.Range{Start: []byte{'b'}, End: []byte{'c'}},
					ingestData: &Engine{},
					injected:   getSuccessInjectedBehaviour(),
					region:     dummyRegionInfo,
				},
			},
		},
		{"c", "d"}: {
			jobs: []*regionJob{
				{
					keyRange:   engineapi.Range{Start: []byte{'c'}, End: []byte{'d'}},
					ingestData: &Engine{},
					injected:   getSuccessInjectedBehaviour(),
					region:     dummyRegionInfo,
				},
			},
		},
		{"a", "a2"}: {
			err: errors.New("meet error when generateJobForRange again"),
		},
	}
	err = l.doImport(ctx, e, initRegionKeys, int64(config.SplitRegionSize), int64(config.SplitRegionKeys))
	require.ErrorContains(t, err, "meet error when generateJobForRange again")

	// test write meet unretryable error
	maxRetryBackoffSecond = 100
	l.WorkerConcurrency.Store(1)
	fakeRegionJobs = map[[2]string]struct {
		jobs []*regionJob
		err  error
	}{
		{"a", "b"}: {
			jobs: []*regionJob{
				{
					keyRange:   engineapi.Range{Start: []byte{'a'}, End: []byte{'b'}},
					ingestData: &Engine{},
					retryCount: MaxWriteAndIngestRetryTimes - 1,
					injected:   getSuccessInjectedBehaviour(),
					region:     dummyRegionInfo,
				},
			},
		},
		{"b", "c"}: {
			jobs: []*regionJob{
				{
					keyRange:   engineapi.Range{Start: []byte{'b'}, End: []byte{'c'}},
					ingestData: &Engine{},
					retryCount: MaxWriteAndIngestRetryTimes - 1,
					injected:   getSuccessInjectedBehaviour(),
					region:     dummyRegionInfo,
				},
			},
		},
		{"c", "d"}: {
			jobs: []*regionJob{
				{
					keyRange:   engineapi.Range{Start: []byte{'c'}, End: []byte{'d'}},
					ingestData: &Engine{},
					retryCount: MaxWriteAndIngestRetryTimes - 2,
					injected: []injectedBehaviour{
						{
							write: injectedWriteBehaviour{
								// unretryable error
								err: errors.New("fatal error"),
							},
						},
					},
					region: dummyRegionInfo,
				},
			},
		},
	}
	err = l.doImport(ctx, e, initRegionKeys, int64(config.SplitRegionSize), int64(config.SplitRegionKeys))
	require.ErrorContains(t, err, "fatal error")

	t.Run("worker error cancels other running workers", func(t *testing.T) {
		const fatalErr = "worker fatal error"

		var workerCount atomic.Int32
		secondWorkerStarted := make(chan struct{})
		testfailpoint.EnableCall(t,
			"github.com/pingcap/tidb/pkg/ingestor/ingestctrl/beforeExecuteRegionJob",
			func(ctx context.Context) {
				switch workerCount.Add(1) {
				case 1:
					<-ctx.Done()
				case 2:
					close(secondWorkerStarted)
				}
			},
		)

		regionKeys := [][]byte{{'a'}, {'b'}}
		jobRange := engineapi.Range{Start: regionKeys[0], End: regionKeys[1]}
		fakeRegionJobs = map[[2]string]struct {
			jobs []*regionJob
			err  error
		}{
			{"a", "b"}: {
				jobs: []*regionJob{
					{
						keyRange:   jobRange,
						ingestData: &Engine{},
						injected: []injectedBehaviour{{
							write: injectedWriteBehaviour{err: errors.New(fatalErr)},
						}},
						region: dummyRegionInfo,
					},
					{
						keyRange:   jobRange,
						ingestData: &Engine{},
						injected: []injectedBehaviour{{
							write: injectedWriteBehaviour{err: errors.New(fatalErr)},
						}},
						region: dummyRegionInfo,
					},
				},
			},
		}

		ctx, cancel := context.WithCancel(context.Background())
		local := &Ingestor{
			BackendConfig: BackendConfig{
				WorkerConcurrency: toAtomic(2),
			},
		}
		engine := &Engine{regionSplitKeysCache: regionKeys}
		errCh := make(chan error, 1)
		go func() {
			errCh <- local.doImport(
				ctx,
				engine,
				regionKeys,
				int64(config.SplitRegionSize),
				int64(config.SplitRegionKeys),
			)
		}()

		select {
		case <-secondWorkerStarted:
		case <-time.After(10 * time.Second):
			cancel()
			t.Fatal("timed out waiting for both region workers to start")
		}

		select {
		case err := <-errCh:
			cancel()
			require.ErrorContains(t, err, fatalErr)
		case <-time.After(10 * time.Second):
			cancel()
			select {
			case <-errCh:
			case <-time.After(10 * time.Second):
				t.Fatal("doImport remained blocked after canceling its parent context")
			}
			t.Fatal("doImport blocked waiting for another worker after a worker error")
		}
	})

	t.Run("context canceled before import completes", func(t *testing.T) {
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/skipStartWorker", "return()")
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/injectVariables", "return()")

		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)

		oldJobToWorkerCh := testJobToWorkerCh
		oldJobWg := testJobWg
		oldFakeRegionJobs := fakeRegionJobs
		t.Cleanup(func() {
			testJobToWorkerCh = oldJobToWorkerCh
			testJobWg = oldJobWg
			fakeRegionJobs = oldFakeRegionJobs
		})

		jobRange := engineapi.Range{Start: []byte{'a'}, End: []byte{'b'}}
		data := &Engine{}
		fakeRegionJobs = map[[2]string]struct {
			jobs []*regionJob
			err  error
		}{
			{"a", "b"}: {
				jobs: []*regionJob{{
					keyRange:   jobRange,
					ingestData: data,
					region:     dummyRegionInfo,
				}},
			},
		}
		testJobToWorkerCh = make(chan *regionJob, 1)

		mockEngine := &mockEngineWithData{
			data:   data,
			ranges: []engineapi.Range{jobRange},
		}
		local := &Ingestor{
			BackendConfig: BackendConfig{
				WorkerConcurrency: toAtomic(1),
			},
		}
		errCh := make(chan error, 1)
		go func() {
			errCh <- local.doImport(
				ctx,
				mockEngine,
				[][]byte{jobRange.Start, jobRange.End},
				int64(config.SplitRegionSize),
				int64(config.SplitRegionKeys),
			)
		}()

		var job *regionJob
		select {
		case job = <-testJobToWorkerCh:
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for a dispatched region job")
		}
		cancel()
		job.done(testJobWg)

		select {
		case err := <-errCh:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for doImport to return")
		}
	})

	t.Run("context cancellation waits for running workers", func(t *testing.T) {
		testfailpoint.Enable(t,
			"github.com/pingcap/tidb/pkg/ingestor/ingestctrl/mockRunJobSucceed",
			"return",
		)
		workerStarted := make(chan struct{})
		testfailpoint.EnableCall(t,
			"github.com/pingcap/tidb/pkg/ingestor/ingestctrl/beforeExecuteRegionJob",
			func(ctx context.Context) {
				close(workerStarted)
				<-ctx.Done()
			},
		)

		ctx, cancel := context.WithCancel(context.Background())
		allowDecRef := make(chan struct{})
		decRefDone := make(chan struct{})
		var allowDecRefOnce sync.Once
		releaseWorker := func() {
			allowDecRefOnce.Do(func() {
				close(allowDecRef)
			})
		}
		t.Cleanup(func() {
			cancel()
			releaseWorker()
		})
		testfailpoint.EnableCall(t,
			"github.com/pingcap/tidb/pkg/ingestor/ingestctrl/beforeReleaseRegionJobWorkerPool",
			releaseWorker,
		)

		jobRange := engineapi.Range{Start: []byte{'a'}, End: []byte{'b'}}
		data := &blockingDecRefIngestData{
			mockIngestData: mockIngestData{
				{[]byte{'a'}, []byte{'a'}},
			},
			allowDecRef: allowDecRef,
			decRefDone:  decRefDone,
		}
		fakeRegionJobs = map[[2]string]struct {
			jobs []*regionJob
			err  error
		}{
			{"a", "b"}: {
				jobs: []*regionJob{{
					keyRange:   jobRange,
					ingestData: data,
					region:     dummyRegionInfo,
				}},
			},
		}

		mockEngine := &mockEngineWithData{
			data:          data,
			ranges:        []engineapi.Range{jobRange},
			waitForCancel: true,
		}
		local := &Ingestor{
			BackendConfig: BackendConfig{
				WorkerConcurrency: toAtomic(1),
			},
		}
		errCh := make(chan error, 1)
		go func() {
			errCh <- local.doImport(
				ctx,
				mockEngine,
				[][]byte{jobRange.Start, jobRange.End},
				int64(config.SplitRegionSize),
				int64(config.SplitRegionKeys),
			)
		}()

		select {
		case <-workerStarted:
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for region job worker to start")
		}
		cancel()

		select {
		case err := <-errCh:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for doImport to return")
		}
		select {
		case <-decRefDone:
		default:
			require.FailNow(t, "doImport returned before its running worker exited")
		}
	})

	t.Run("dispatcher propagates context cancellation", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		dispatcher := &dispatcher{workerCtx: ctx}
		require.ErrorIs(t, dispatcher.run(), context.Canceled)
	})

	t.Run("dispatcher handles error shutdown when result channel closes", func(t *testing.T) {
		workerCtx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		testfailpoint.EnableCall(t,
			"github.com/pingcap/tidb/pkg/ingestor/ingestctrl/beforeWaitForRegionJobWorkerPoolOutcome",
			cancel,
		)

		jobFromWorkerCh := make(chan *regionJob)
		close(jobFromWorkerCh)
		jobToWorkerCh := make(chan *regionJob)
		retryer := newRegionJobRetryer(workerCtx, jobToWorkerCh, &sync.WaitGroup{})

		dispatcher := newDispatcher(workerCtx, jobFromWorkerCh, &sync.WaitGroup{}, retryer)
		require.ErrorIs(t, dispatcher.run(), context.Canceled)
	})
}

func TestRegionJobResetRetryCounter(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("skip this test on next-gen kernel")
	}
	backup := maxRetryBackoffSecond
	maxRetryBackoffSecond = 1
	t.Cleanup(func() {
		maxRetryBackoffSecond = backup
	})

	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/skipSplitAndScatter", "return()")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/fakeRegionJobs", "return()")

	// test that job need rescan when ingest

	initRegionKeys := [][]byte{{'c'}, {'d'}}
	fakeRegionJobs = map[[2]string]struct {
		jobs []*regionJob
		err  error
	}{
		{"c", "d"}: {
			jobs: []*regionJob{
				{
					keyRange:   engineapi.Range{Start: []byte{'c'}, End: []byte{'c', '2'}},
					ingestData: &Engine{},
					injected:   getNeedRescanWhenIngestBehaviour(),
					retryCount: MaxWriteAndIngestRetryTimes,
					region: &split.RegionInfo{
						Region: &metapb.Region{
							Peers: []*metapb.Peer{
								{Id: 1, StoreId: 1},
								{Id: 2, StoreId: 2},
								{Id: 3, StoreId: 3},
							},
						},
						Leader: &metapb.Peer{Id: 1, StoreId: 1},
					},
				},
				{
					keyRange:   engineapi.Range{Start: []byte{'c', '2'}, End: []byte{'d'}},
					ingestData: &Engine{},
					injected:   getSuccessInjectedBehaviour(),
					retryCount: MaxWriteAndIngestRetryTimes,
					region: &split.RegionInfo{
						Region: &metapb.Region{
							Peers: []*metapb.Peer{
								{Id: 4, StoreId: 4},
								{Id: 5, StoreId: 5},
								{Id: 6, StoreId: 6},
							},
						},
						Leader: &metapb.Peer{Id: 4, StoreId: 4},
					},
				},
			},
		},
		{"c", "c2"}: {
			jobs: []*regionJob{
				{
					keyRange:   engineapi.Range{Start: []byte{'c'}, End: []byte{'c', '2'}},
					ingestData: &Engine{},
					injected:   getSuccessInjectedBehaviour(),
					region: &split.RegionInfo{
						Region: &metapb.Region{
							Peers: []*metapb.Peer{
								{Id: 7, StoreId: 7},
								{Id: 8, StoreId: 8},
								{Id: 9, StoreId: 9},
							},
						},
						Leader: &metapb.Peer{Id: 7, StoreId: 7},
					},
				},
			},
		},
	}

	ctx := context.Background()
	l := &Ingestor{
		BackendConfig: BackendConfig{
			WorkerConcurrency: toAtomic(2),
		},
	}
	e := &Engine{regionSplitKeysCache: initRegionKeys}
	err := l.doImport(ctx, e, initRegionKeys, int64(config.SplitRegionSize), int64(config.SplitRegionKeys))
	require.NoError(t, err)
	for _, v := range fakeRegionJobs {
		for _, job := range v.jobs {
			require.Len(t, job.injected, 0)
		}
	}
}

func TestCtxCancelIsIgnored(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("skip this test on next-gen kernel")
	}
	backup := maxRetryBackoffSecond
	maxRetryBackoffSecond = 1
	t.Cleanup(func() {
		maxRetryBackoffSecond = backup
	})

	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/skipSplitAndScatter", "return()")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/fakeRegionJobs", "return()")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/beforeGenerateJob", "sleep(1000)")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/WriteToTiKVNotEnoughDiskSpace", "return()")

	initRegionKeys := [][]byte{{'c'}, {'d'}, {'e'}}
	fakeRegionJobs = map[[2]string]struct {
		jobs []*regionJob
		err  error
	}{
		{"c", "d"}: {
			jobs: []*regionJob{
				{
					keyRange:   engineapi.Range{Start: []byte{'c'}, End: []byte{'d'}},
					ingestData: &Engine{},
					injected:   getSuccessInjectedBehaviour(),
					region:     dummyRegionInfo,
				},
			},
		},
		{"d", "e"}: {
			jobs: []*regionJob{
				{
					keyRange:   engineapi.Range{Start: []byte{'d'}, End: []byte{'e'}},
					ingestData: &Engine{},
					injected:   getSuccessInjectedBehaviour(),
					region:     dummyRegionInfo,
				},
			},
		},
	}

	ctx := context.Background()
	l := &Ingestor{
		BackendConfig: BackendConfig{
			WorkerConcurrency: toAtomic(1),
		},
	}
	e := &Engine{regionSplitKeysCache: initRegionKeys}
	err := l.doImport(ctx, e, initRegionKeys, int64(config.SplitRegionSize), int64(config.SplitRegionKeys))
	require.ErrorContains(t, err, "the remaining storage capacity of TiKV")
}

func TestWorkerFailedWhenGeneratingJobs(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("skip this test on next-gen kernel")
	}
	backup := maxRetryBackoffSecond
	maxRetryBackoffSecond = 1
	t.Cleanup(func() {
		maxRetryBackoffSecond = backup
	})

	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/skipSplitAndScatter", "return()")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/sendDummyJob", "return()")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/mockGetFirstAndLastKey", "return()")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/WriteToTiKVNotEnoughDiskSpace", "return()")

	initRegionKeys := [][]byte{{'c'}, {'d'}}

	ctx := context.Background()
	l := &Ingestor{
		BackendConfig: BackendConfig{
			WorkerConcurrency: toAtomic(1),
		},
		splitCli: initTestSplitClient(
			[][]byte{{1}, {11}},
			panicSplitRegionClient{},
		),
	}
	e := &Engine{regionSplitKeysCache: initRegionKeys}
	err := l.doImport(ctx, e, initRegionKeys, int64(config.SplitRegionSize), int64(config.SplitRegionKeys))
	require.ErrorContains(t, err, "the remaining storage capacity of TiKV")
}

type recordScanRegionsHook struct {
	beforeScanRegions [][2][]byte
}

func (r *recordScanRegionsHook) BeforeSplitRegion(ctx context.Context, regionInfo *split.RegionInfo, keys [][]byte) (*split.RegionInfo, [][]byte) {
	return regionInfo, keys
}

func (r *recordScanRegionsHook) AfterSplitRegion(ctx context.Context, info *split.RegionInfo, i [][]byte, infos []*split.RegionInfo, err error) ([]*split.RegionInfo, error) {
	return infos, err
}

func (r *recordScanRegionsHook) BeforeScanRegions(ctx context.Context, key, endKey []byte, limit int) ([]byte, []byte, int) {
	r.beforeScanRegions = append(r.beforeScanRegions, [2][]byte{key, endKey})
	return key, endKey, limit
}

func (r *recordScanRegionsHook) AfterScanRegions(infos []*split.RegionInfo, err error) ([]*split.RegionInfo, error) {
	return infos, err
}

func TestExternalEngine(t *testing.T) {
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/skipSplitAndScatter", "return()")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/skipStartWorker", "return()")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/injectVariables", "return()")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ingestor/globalsort/LoadIngestDataBatchSize", "return(2)")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/skipOnDuplicateKeyCheck", "return(true)")
	ctx := context.Background()
	dir := t.TempDir()
	storageURI := "file://" + filepath.ToSlash(dir)
	storeBackend, err := objstore.ParseBackend(storageURI, nil)
	require.NoError(t, err)
	extStorage, err := objstore.New(ctx, storeBackend, nil)
	require.NoError(t, err)
	keys := make([][]byte, 100)
	values := make([][]byte, 100)
	for i := range keys {
		keys[i] = fmt.Appendf(nil, "key%06d", i)
		values[i] = fmt.Appendf(nil, "value%06d", i)
	}
	// simple append 0x00
	endKey := make([]byte, len(keys[99])+1)
	copy(endKey, keys[99])

	dataFiles, statFiles, err := globalsort.MockExternalEngine(extStorage, keys, values)
	require.NoError(t, err)

	externalCfg := &globalsort.EngineConfig{
		ExtStore:      extStorage,
		DataFiles:     dataFiles,
		StatFiles:     statFiles,
		StartKey:      keys[0],
		EndKey:        endKey,
		JobKeys:       [][]byte{keys[0], keys[20], keys[30], keys[50], keys[60], keys[80], keys[90], endKey},
		SplitKeys:     [][]byte{keys[0], keys[50], endKey},
		TotalFileSize: int64(config.SplitRegionSize) + 1,
		TotalKVCount:  int64(config.SplitRegionKeys) + 1,
		MemCapacity:   8 * units.GiB,
	}
	hook := &recordScanRegionsHook{}
	local := &Ingestor{
		BackendConfig: BackendConfig{
			WorkerConcurrency: toAtomic(2),
			LocalStoreDir:     path.Join(t.TempDir(), "sorted-kv"),
		},
		splitCli: initTestSplitClient([][]byte{
			keys[0], keys[50], endKey,
		}, hook),
		pdCli: &mockPdClient{},
	}
	require.NoDirExists(t, local.LocalStoreDir)
	jobs := make([]*regionJob, 0, 5)

	jobToWorkerCh := make(chan *regionJob, 10)
	testJobToWorkerCh = jobToWorkerCh

	done := make(chan struct{})
	go func() {
		for range 7 {
			jobs = append(jobs, <-jobToWorkerCh)
			testJobWg.Done()
		}
	}()
	go func() {
		eng := globalsort.NewExternalEngine(ctx, externalCfg, local.GetWorkerConcurrency(), 123)
		err2 := local.IngestExternalEngine(ctx, eng, int64(config.SplitRegionSize), int64(config.SplitRegionKeys))
		require.NoError(t, err2)
		require.NoError(t, eng.Close())
		close(done)
	}()

	<-done
	require.NoDirExists(t, local.LocalStoreDir)

	// no jobs left in the channel
	require.Len(t, jobToWorkerCh, 0)

	sort.Slice(jobs, func(i, j int) bool {
		return bytes.Compare(jobs[i].keyRange.Start, jobs[j].keyRange.Start) < 0
	})
	expectedKeyRanges := []engineapi.Range{
		{Start: keys[0], End: keys[20]},
		{Start: keys[20], End: keys[30]},
		{Start: keys[30], End: keys[50]},
		{Start: keys[50], End: keys[60]},
		{Start: keys[60], End: keys[80]},
		{Start: keys[80], End: keys[90]},
		{Start: keys[90], End: endKey},
	}
	kvIdx := 0
	for i, job := range jobs {
		require.Equal(t, expectedKeyRanges[i], job.keyRange)
		iter := job.ingestData.NewIter(ctx, job.keyRange.Start, job.keyRange.End, nil)
		for iter.First(); iter.Valid(); iter.Next() {
			require.Equal(t, keys[kvIdx], iter.Key())
			require.Equal(t, values[kvIdx], iter.Value())
			kvIdx++
		}
		require.NoError(t, iter.Error())
		require.NoError(t, iter.Close())
	}
	require.Equal(t, 100, kvIdx)

	require.Equal(t, [][2][]byte{
		{codec.EncodeBytes(nil, keys[0]), codec.EncodeBytes(nil, nextKey(keys[29]))},
		{codec.EncodeBytes(nil, keys[30]), codec.EncodeBytes(nil, nextKey(keys[59]))},
		{codec.EncodeBytes(nil, keys[60]), codec.EncodeBytes(nil, nextKey(keys[89]))},
		{codec.EncodeBytes(nil, keys[90]), codec.EncodeBytes(nil, nextKey(keys[99]))},
	}, hook.beforeScanRegions)
}

func TestCheckDiskAvail(t *testing.T) {
	store := &http.StoreInfo{Status: http.StoreStatus{Capacity: "100 GB", Available: "50 GB"}}
	ctx := context.Background()
	err := checkDiskAvail(ctx, store)
	require.NoError(t, err)

	// pd may return this StoreInfo before the store reports heartbeat
	store = &http.StoreInfo{Status: http.StoreStatus{LeaderWeight: 1.0, RegionWeight: 1.0}}
	err = checkDiskAvail(ctx, store)
	require.NoError(t, err)

	store = &http.StoreInfo{
		Store:  http.MetaStore{Address: "127.0.0.1:20160"},
		Status: http.StoreStatus{Capacity: "100 GB", Available: "5 GB"},
	}
	err = checkDiskAvail(ctx, store)
	require.ErrorIs(t, err, errdef.ErrKVDiskFull)
	require.Contains(t, err.Error(), "TiKV(127.0.0.1:20160)")
	require.Contains(t, err.Error(), "increase the storage capacity of TiKV")

	store = &http.StoreInfo{
		Store: http.MetaStore{
			Address: "127.0.0.1:3930",
			Labels: []http.StoreLabel{
				{Key: "engine", Value: "tiflash"},
			},
		},
		Status: http.StoreStatus{Capacity: "100 GB", Available: "5 GB"},
	}
	err = checkDiskAvail(ctx, store)
	require.ErrorIs(t, err, errdef.ErrKVDiskFull)
	require.Contains(t, err.Error(), "TiFlash(127.0.0.1:3930)")
	require.Contains(t, err.Error(), "increase the storage capacity of TiFlash")
}

func TestBackendCloseWithoutTiKVClient(t *testing.T) {
	localStoreDir := t.TempDir()
	pool := membuf.NewPool()
	b := &Backend{Ingestor: &Ingestor{
		bufferPool: pool,
		BackendConfig: BackendConfig{
			LocalStoreDir: localStoreDir,
		},

		importClientFactory: &mockImportClientFactory{},
	}, engineMgr: &engineManager{
		BackendConfig: BackendConfig{
			LocalStoreDir: localStoreDir,
		},
		bufferPool: pool,
		logger:     log.L(),
	}}

	require.NotPanics(t, b.Close)
}

func TestGetDupeControllerInitializesTiKVClientLazily(t *testing.T) {
	oldNewEtcdSafePointKV := newEtcdSafePointKV
	oldNewTiKVRPCClient := newTiKVRPCClient
	oldNewTiKVStore := newTiKVStore
	oldNewPDClient := newPDClient
	defer func() {
		newEtcdSafePointKV = oldNewEtcdSafePointKV
		newTiKVRPCClient = oldNewTiKVRPCClient
		newTiKVStore = oldNewTiKVStore
		newPDClient = oldNewPDClient
	}()

	for _, tc := range []struct {
		name          string
		failure       string
		keyspace      string
		disableRouter bool
		calls         [4]int // safe-point KV, PD, RPC, KVStore
		closes        [3]int // safe-point KV, PD, RPC
	}{
		{name: "safe-point KV failure", failure: "safe-point KV", calls: [4]int{1, 0, 0, 0}},
		{name: "canceled PD creation", failure: "PD", calls: [4]int{1, 1, 0, 0}, closes: [3]int{1, 0, 0}},
		{name: "codec failure", failure: "codec", keyspace: "test", calls: [4]int{1, 1, 0, 0}, closes: [3]int{1, 1, 0}},
		{name: "KVStore failure", failure: "KVStore", calls: [4]int{1, 1, 1, 1}, closes: [3]int{1, 1, 1}},
		{name: "router disabled", failure: "KVStore", disableRouter: true, calls: [4]int{1, 1, 1, 1}, closes: [3]int{1, 1, 1}},
		{name: "keyspace success", keyspace: "test", calls: [4]int{1, 1, 1, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var calls [4]int
			inputPDCli := &duplicateCheckPDClient{}
			tikvPDCli := &duplicateCheckPDClient{}
			spkv := &duplicateCheckSafePointKV{}
			rpcCli := &duplicateCheckRPCClient{}
			store := &tikv.KVStore{}
			creationErr := errors.New("mock " + tc.failure + " error")
			failure := tc.failure
			newEtcdSafePointKV = func(_ []string, _ *tls.Config, _ ...tikv.SafePointKVOpt) (tikv.SafePointKV, error) {
				calls[0]++
				if failure == "safe-point KV" {
					// Match the production adapter's typed nil on constructor failure.
					return (*tikv.EtcdSafePointKV)(nil), creationErr
				}
				return spkv, nil
			}
			newPDClient = func(pdCtx context.Context, apiContext pd.APIContext, _ caller.Component, _ []string, _ pd.SecurityOption, opts ...opt.ClientOption) (pd.Client, error) {
				calls[1]++
				require.Same(t, ctx, pdCtx)
				require.Equal(t, keyspace.BuildAPIContext(tc.keyspace), apiContext)
				option := opt.NewOption()
				option.SetEnableRouterClient(true)
				for _, clientOpt := range opts {
					clientOpt(option)
				}
				require.Equal(t, !tc.disableRouter, option.GetEnableRouterClient())
				if failure == "PD" {
					cancel()
					creationErr = pdCtx.Err()
					return nil, creationErr
				}
				if failure == "codec" {
					tikvPDCli.keyspaceErr = creationErr
				}
				return tikvPDCli, nil
			}
			newTiKVRPCClient = func(_ ...tikv.ClientOpt) tikv.Client {
				calls[2]++
				return rpcCli
			}
			newTiKVStore = func(_ string, pdCli pd.Client, safePointKV tikv.SafePointKV, rpcClient tikv.Client, _ ...tikv.Option) (*tikv.KVStore, error) {
				calls[3]++
				codecPDCli, ok := pdCli.(*tikv.CodecPDClient)
				require.True(t, ok)
				require.Same(t, tikvPDCli, codecPDCli.Client)
				require.Same(t, spkv, safePointKV)
				require.Same(t, rpcCli, rpcClient)
				if failure == "KVStore" {
					return nil, creationErr
				}
				return store, nil
			}

			b := &Backend{Ingestor: &Ingestor{
				pdCli:     inputPDCli,
				pdAddrs:   []string{"127.0.0.1:2379"},
				tls:       &common.TLS{},
				tikvCodec: keyspace.CodecV1,
				BackendConfig: BackendConfig{
					KeyspaceName:                tc.keyspace,
					DisablePDClientRouterClient: tc.disableRouter,
				},
			}, engineMgr: &engineManager{}}
			require.Zero(t, calls)
			dupeController, err := b.GetDupeController(ctx, 1, nil)
			require.Equal(t, tc.calls, calls)
			require.Equal(t, tc.closes, [3]int{spkv.closeCalls, tikvPDCli.closeCalls, rpcCli.closeCalls})
			require.Zero(t, inputPDCli.closeCalls)
			if failure != "" {
				require.Nil(t, dupeController)
				require.ErrorContains(t, err, creationErr.Error())
				require.ErrorIs(t, err, creationErr)
				var clientErr *errors.Error
				require.ErrorAs(t, err, &clientErr)
				require.Equal(t, common.ErrCreateKVClient.RFCCode(), clientErr.RFCCode())
				require.Nil(t, b.tikvCli)

				// A failed construction must allow a fresh attempt with new resources.
				failure = ""
				retryCtx, retryCancel := context.WithCancel(context.Background())
				defer retryCancel()
				ctx = retryCtx
				tikvPDCli = &duplicateCheckPDClient{}
				spkv = &duplicateCheckSafePointKV{}
				rpcCli = &duplicateCheckRPCClient{}
				dupeController, err = b.GetDupeController(ctx, 1, nil)
				for i := range tc.calls {
					tc.calls[i]++
				}
				require.Equal(t, tc.calls, calls)
			}
			require.NoError(t, err)
			require.Same(t, store, dupeController.tikvCli)
			require.Same(t, store, b.tikvCli)
			dupeController, err = b.GetDupeController(ctx, 1, nil)
			require.NoError(t, err)
			require.Same(t, store, dupeController.tikvCli)
			require.Equal(t, tc.calls, calls)
			require.Zero(t, spkv.closeCalls)
			require.Zero(t, tikvPDCli.closeCalls)
			require.Zero(t, rpcCli.closeCalls)
			require.Zero(t, inputPDCli.closeCalls)
		})
	}
}

type duplicateCheckPDClient struct {
	mockPdClient
	closeCalls  int
	keyspaceErr error
}

func (c *duplicateCheckPDClient) WithCallerComponent(caller.Component) pd.Client {
	return c
}

func (c *duplicateCheckPDClient) LoadKeyspace(_ context.Context, name string) (*keyspacepb.KeyspaceMeta, error) {
	return &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 1},
		Name:     name,
		State:    keyspacepb.KeyspaceState_ENABLED,
	}, c.keyspaceErr
}

func (c *duplicateCheckPDClient) Close() {
	c.closeCalls++
}

type duplicateCheckSafePointKV struct {
	tikv.SafePointKV
	closeCalls int
}

func (c *duplicateCheckSafePointKV) Close() error {
	c.closeCalls++
	return nil
}

type duplicateCheckRPCClient struct {
	tikv.Client
	closeCalls int
}

func (c *duplicateCheckRPCClient) Close() error {
	c.closeCalls++
	return nil
}

type mockStoreHelper struct{}

func (mockStoreHelper) GetTS(context.Context) (physical, logical int64, err error) {
	return 12345, 67890, nil
}

func (mockStoreHelper) GetTiKVCodec() tikv.Codec {
	c, _ := tikv.NewCodecV2(tikv.ModeTxn, &keyspacepb.KeyspaceMeta{})
	return c
}

func TestTotalMemoryConsume(t *testing.T) {
	t.Skip("this test is manually run to calibrate the real memory usage with TotalMemoryConsume")

	inMemTest = true
	getMemoryInUse := func() int64 {
		// wait to make test more stable, maybe releasing memory is slow
		runtime.GC()
		time.Sleep(time.Second)
		runtime.GC()

		s := runtime.MemStats{}
		runtime.ReadMemStats(&s)
		return int64(s.HeapInuse)
	}
	memInUseBase := getMemoryInUse()

	ctx := context.Background()
	cfg := BackendConfig{
		LocalStoreDir:           t.TempDir(),
		CheckpointEnabled:       true,
		DupeDetectEnabled:       true,
		MemTableSize:            100 * units.MiB,
		LocalWriterMemCacheSize: 100 * units.MiB,
	}
	b, err := NewBackendForTest(ctx, cfg, mockStoreHelper{})
	require.NoError(t, err)

	checkMemoryConsume := func(tag string, expected int64) {
		expectedMemConsume := expected
		require.EqualValues(t, expectedMemConsume, b.TotalMemoryConsume())
		memInUse := getMemoryInUse()
		diff := memInUse - memInUseBase
		t.Logf("%s, memInUse %d, memInUseBase %d, diff %d", tag, memInUse, memInUseBase, diff)
		require.Less(t, mathutil.Abs(diff-expectedMemConsume), int64(10*units.MiB))
	}

	// 1. test local engine write phase

	engineCfg := &backend.EngineConfig{
		Local: backend.LocalEngineConfig{
			BlockSize: 100 * units.MiB,
		},
	}
	engineID := uuid.New()
	err = b.OpenEngine(ctx, engineCfg, engineID)
	require.NoError(t, err)
	checkMemoryConsume("after open 1 engine", 0)

	writerCfg := &backend.LocalWriterConfig{}
	writerCfg.Local.IsKVSorted = false
	unsortedWriter, err := b.LocalWriter(ctx, writerCfg, engineID)
	require.NoError(t, err)
	writerCfg.Local.IsKVSorted = true
	sortedWriter, err := b.LocalWriter(ctx, writerCfg, engineID)
	require.NoError(t, err)
	// 72 B * 1 Mi from unsortedWriter.writeBatch
	checkMemoryConsume("after create engine writers", 72*units.MiB)

	err = unsortedWriter.AppendRows(ctx, []string{"a", "b", "c"}, kv.MakeRowsFromKvPairs([]common.KvPair{
		{Key: []byte("k1"), Val: []byte("v1")},
		{Key: []byte("k3"), Val: []byte("v3")},
		{Key: []byte("k2"), Val: []byte("v2")},
	}))
	require.NoError(t, err)
	err = sortedWriter.AppendRows(ctx, []string{"a", "b", "c"}, kv.MakeRowsFromKvPairs([]common.KvPair{
		{Key: []byte("k4"), Val: []byte("v4")},
		{Key: []byte("k5"), Val: []byte("v5")},
		{Key: []byte("k6"), Val: []byte("v6")},
	}))
	require.NoError(t, err)
	// 72 MiB from unsortedWriter.writeBatch, 1 MiB from bufferPool of unsortedWriter
	checkMemoryConsume("after write a bit rows", 73*units.MiB)

	_, err = unsortedWriter.Close(ctx)
	require.NoError(t, err)
	_, err = sortedWriter.Close(ctx)
	require.NoError(t, err)
	// 1 MiB from bufferPool of unsortedWriter
	checkMemoryConsume("after close all writers", 1*units.MiB)

	writerCfg = &backend.LocalWriterConfig{}
	writerCfg.Local.IsKVSorted = false
	unsortedWriter, err = b.LocalWriter(ctx, writerCfg, engineID)
	require.NoError(t, err)
	// write about 150 MiB data
	val := make([]byte, 35)
	for i := range 1024 * 1024 {
		err = unsortedWriter.AppendRows(ctx, []string{"a", "b", "c"}, kv.MakeRowsFromKvPairs([]common.KvPair{
			{Key: fmt.Appendf(nil, "key_a_%09d", i), Val: val},
			{Key: fmt.Appendf(nil, "key_b_%09d", i), Val: val},
			{Key: fmt.Appendf(nil, "key_c_%09d", i), Val: val},
		}))
		require.NoError(t, err)
	}

	// 119 MiB from bufferPool, 72 B * 2048910 from unsortedWriter.writeBatch
	checkMemoryConsume("after write many rows", 272302064)

	_, err = unsortedWriter.Close(ctx)
	require.NoError(t, err)
	checkMemoryConsume("after close all writers", 119*units.MiB)

	err = b.CloseEngine(ctx, &backend.EngineConfig{}, engineID)
	require.NoError(t, err)
	b.CloseEngineMgr()
}

// refCountIngestData is a mock IngestData that tracks reference count.
type refCountIngestData struct {
	mockIngestData
	refCount int64
	mu       sync.Mutex
	cleaned  bool
}

func (r *refCountIngestData) IncRef() {
	time.Sleep(10 * time.Millisecond) // simulate some delay
	r.mu.Lock()
	defer r.mu.Unlock()
	r.refCount++
}

func (r *refCountIngestData) DecRef() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.refCount--
	if r.refCount == 0 {
		r.cleaned = true
	}
}

func (r *refCountIngestData) GetRefCount() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.refCount
}

func (r *refCountIngestData) IsCleaned() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.cleaned
}

// TestRefAllJobsBeforeSending verifies that all jobs are ref'd before sending to jobToWorkerCh.
// This test ensures that even if some empty jobs finish quickly, the ingestData won't be
// cleaned unexpectedly before other jobs can access it.
func TestRefAllJobsBeforeSending(t *testing.T) {
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/skipSplitAndScatter", "return()")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/skipStartWorker", "return()")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/injectVariables", "return()")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/fakeRegionJobs", "return()")

	ctx := context.Background()
	local := &Ingestor{
		BackendConfig: BackendConfig{
			WorkerConcurrency: *atomic2.NewInt32(2),
			LocalStoreDir:     path.Join(t.TempDir(), "sorted-kv"),
		},
		splitCli: initTestSplitClient([][]byte{[]byte("a"), []byte("z")}, nil),
		pdCli:    &mockPdClient{},
	}

	// Create a refCountIngestData that tracks reference count
	data := &refCountIngestData{
		mockIngestData: mockIngestData{
			{[]byte("b"), []byte("b")},
			{[]byte("c"), []byte("c")},
			{[]byte("d"), []byte("d")},
		},
	}

	// Create multiple jobs: some empty, some with data
	// Empty jobs will finish quickly, but the ingestData should not be cleaned
	// until all jobs are done.
	jobRanges := []engineapi.Range{
		{Start: []byte("a"), End: []byte("b")}, // empty job
		{Start: []byte("b"), End: []byte("c")}, // job with data
		{Start: []byte("c"), End: []byte("d")}, // job with data
		{Start: []byte("d"), End: []byte("e")}, // empty job
		{Start: []byte("e"), End: []byte("f")}, // empty job
	}

	// Use fakeRegionJobs to inject jobs
	key := [2]string{string(jobRanges[0].Start), string(jobRanges[len(jobRanges)-1].End)}
	fakeRegionJobs = map[[2]string]struct {
		jobs []*regionJob
		err  error
	}{
		key: {
			jobs: []*regionJob{
				// Empty job 1
				{
					keyRange:   jobRanges[0],
					stage:      regionScanned,
					ingestData: data,
					region: &split.RegionInfo{
						Region: &metapb.Region{
							Id:       1,
							StartKey: []byte("a"),
							EndKey:   []byte("b"),
							Peers:    []*metapb.Peer{{Id: 1, StoreId: 1}},
						},
						Leader: &metapb.Peer{Id: 1, StoreId: 1},
					},
					injected: []injectedBehaviour{
						{
							write: injectedWriteBehaviour{
								result: &tikvWriteResult{emptyJob: true},
								err:    nil,
							},
						},
					},
				},
				// Job with data 1
				{
					keyRange:   jobRanges[1],
					stage:      regionScanned,
					ingestData: data,
					region: &split.RegionInfo{
						Region: &metapb.Region{
							Id:       2,
							StartKey: []byte("b"),
							EndKey:   []byte("c"),
							Peers:    []*metapb.Peer{{Id: 2, StoreId: 1}},
						},
						Leader: &metapb.Peer{Id: 2, StoreId: 1},
					},
					injected: []injectedBehaviour{
						{
							write: injectedWriteBehaviour{
								result: &tikvWriteResult{
									emptyJob:   false,
									count:      1,
									totalBytes: 2,
									sstMeta:    []*sst.SSTMeta{{}},
								},
								err: nil,
							},
							ingest: injectedIngestBehaviour{err: nil},
						},
					},
				},
				// Job with data 2
				{
					keyRange:   jobRanges[2],
					stage:      regionScanned,
					ingestData: data,
					region: &split.RegionInfo{
						Region: &metapb.Region{
							Id:       3,
							StartKey: []byte("c"),
							EndKey:   []byte("d"),
							Peers:    []*metapb.Peer{{Id: 3, StoreId: 1}},
						},
						Leader: &metapb.Peer{Id: 3, StoreId: 1},
					},
					injected: []injectedBehaviour{
						{
							write: injectedWriteBehaviour{
								result: &tikvWriteResult{
									emptyJob:   false,
									count:      1,
									totalBytes: 2,
									sstMeta:    []*sst.SSTMeta{{}},
								},
								err: nil,
							},
							ingest: injectedIngestBehaviour{err: nil},
						},
					},
				},
				// Empty job 2
				{
					keyRange:   jobRanges[3],
					stage:      regionScanned,
					ingestData: data,
					region: &split.RegionInfo{
						Region: &metapb.Region{
							Id:       4,
							StartKey: []byte("d"),
							EndKey:   []byte("e"),
							Peers:    []*metapb.Peer{{Id: 4, StoreId: 1}},
						},
						Leader: &metapb.Peer{Id: 4, StoreId: 1},
					},
					injected: []injectedBehaviour{
						{
							write: injectedWriteBehaviour{
								result: &tikvWriteResult{emptyJob: true},
								err:    nil,
							},
						},
					},
				},
				// Empty job 3
				{
					keyRange:   jobRanges[4],
					stage:      regionScanned,
					ingestData: data,
					region: &split.RegionInfo{
						Region: &metapb.Region{
							Id:       5,
							StartKey: []byte("e"),
							EndKey:   []byte("f"),
							Peers:    []*metapb.Peer{{Id: 5, StoreId: 1}},
						},
						Leader: &metapb.Peer{Id: 5, StoreId: 1},
					},
					injected: []injectedBehaviour{
						{
							write: injectedWriteBehaviour{
								result: &tikvWriteResult{emptyJob: true},
								err:    nil,
							},
						},
					},
				},
			},
			err: nil,
		},
	}
	t.Cleanup(func() {
		fakeRegionJobs = nil
	})

	// Create a mock engine that returns the data and ranges
	mockEngine := &mockEngineWithData{
		data:   data,
		ranges: jobRanges,
	}

	jobToWorkerCh := make(chan *regionJob, 10)
	var jobWg sync.WaitGroup

	// Track jobs received and their ref counts
	receivedJobs := make([]*regionJob, 0)
	var receivedMu sync.Mutex
	done := make(chan struct{})

	// Start a goroutine to consume jobs and simulate fast processing of empty jobs
	go func() {
		defer close(done)
		for job := range jobToWorkerCh {
			receivedMu.Lock()
			receivedJobs = append(receivedJobs, job)
			receivedMu.Unlock()

			// Simulate fast processing of empty jobs - they finish immediately
			// The key point is: even if empty jobs finish quickly and call done(),
			// the ingestData should not be cleaned because other jobs still hold references
			if job.writeResult != nil && job.writeResult.emptyJob {
				// Empty job finishes quickly - this simulates the bug scenario
				// where empty jobs finish before other jobs are processed
				job.convertStageTo(ingested)
				job.done(&jobWg)
			} else {
				// For non-empty jobs, verify that ingestData is still accessible
				// This is the critical check: even after empty jobs finished,
				// non-empty jobs should still be able to access ingestData
				require.False(t, data.IsCleaned(), "ingestData should not be cleaned while non-empty jobs are still processing")

				// Simulate processing the non-empty job
				job.convertStageTo(ingested)
				job.done(&jobWg)
			}
		}
	}()

	// Generate and send jobs
	// The fix ensures all jobs are ref'd before sending to jobToWorkerCh
	err := local.generateAndSendJob(ctx, mockEngine, int64(config.SplitRegionSize), int64(config.SplitRegionKeys), jobToWorkerCh, &jobWg)
	require.NoError(t, err)

	// Wait for all jobs to be processed
	jobWg.Wait()
	close(jobToWorkerCh)
	<-done

	// Verify all jobs were received and processed
	receivedMu.Lock()
	require.Equal(t, 5, len(receivedJobs), "all 5 jobs should be received")
	receivedMu.Unlock()

	// Verify that ingestData was not cleaned prematurely
	// The key verification: after all jobs are done, the ref count should be 0
	// But importantly, we verified during processing that it wasn't cleaned early
	require.True(t, data.GetRefCount() == 0, "ref count should be 0 after all jobs are done")
}

func TestGenerateAndSendJobDoneAllRefedJobsOnCancel(t *testing.T) {
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ingestor/ingestctrl/fakeRegionJobs", "return()")

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	local := &Ingestor{}
	local.WorkerConcurrency.Store(1)

	data := &refCountIngestData{
		mockIngestData: mockIngestData{
			{[]byte("b"), []byte("b")},
			{[]byte("c"), []byte("c")},
			{[]byte("d"), []byte("d")},
			{[]byte("e"), []byte("e")},
		},
	}
	jobs := []*regionJob{
		{keyRange: engineapi.Range{Start: []byte("a"), End: []byte("b")}, ingestData: data, region: dummyRegionInfo},
		{keyRange: engineapi.Range{Start: []byte("b"), End: []byte("c")}, ingestData: data, region: dummyRegionInfo},
		{keyRange: engineapi.Range{Start: []byte("c"), End: []byte("d")}, ingestData: data, region: dummyRegionInfo},
		{keyRange: engineapi.Range{Start: []byte("d"), End: []byte("e")}, ingestData: data, region: dummyRegionInfo},
	}
	jobRange := engineapi.Range{Start: []byte("a"), End: []byte("e")}
	fakeRegionJobs = map[[2]string]struct {
		jobs []*regionJob
		err  error
	}{
		{"a", "e"}: {
			jobs: jobs,
		},
	}
	t.Cleanup(func() {
		fakeRegionJobs = nil
	})

	mockEngine := &mockEngineWithData{
		data:   data,
		ranges: []engineapi.Range{jobRange},
	}
	jobToWorkerCh := make(chan *regionJob)
	var jobWg sync.WaitGroup
	firstJobDone := make(chan struct{})

	go func() {
		job := <-jobToWorkerCh
		job.done(&jobWg)
		cancel()
		close(firstJobDone)
	}()

	err := local.generateAndSendJob(ctx, mockEngine, int64(config.SplitRegionSize), int64(config.SplitRegionKeys), jobToWorkerCh, &jobWg)
	require.NoError(t, err)
	<-firstJobDone

	require.Eventually(t, func() bool {
		return data.GetRefCount() == 0
	}, 10*time.Second, 10*time.Millisecond, "ref'd jobs after the canceled send path must all be marked done")
	jobWg.Wait()
	require.Equal(t, int64(0), data.GetRefCount())
}

// mockEngineWithData is a mock engine that implements engineapi.Engine
type mockEngineWithData struct {
	data          engineapi.IngestData
	ranges        []engineapi.Range
	waitForCancel bool
}

func (m *mockEngineWithData) ID() string {
	return "mock-engine"
}

func (m *mockEngineWithData) LoadIngestData(ctx context.Context, ch chan<- engineapi.DataAndRanges) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case ch <- engineapi.DataAndRanges{
		Data:         m.data,
		SortedRanges: m.ranges,
	}:
	}
	if m.waitForCancel {
		<-ctx.Done()
		return ctx.Err()
	}
	// Don't close the channel here - generateAndSendJob will close it
	return nil
}

func (m *mockEngineWithData) KVStatistics() (totalKVSize int64, totalKVCount int64) {
	return 0, 0
}

func (m *mockEngineWithData) ImportedStatistics() (importedKVSize int64, importedKVCount int64) {
	return 0, 0
}

func (m *mockEngineWithData) ConflictInfo() engineapi.ConflictInfo {
	return engineapi.ConflictInfo{
		Count: 0,
		Files: nil,
	}
}

func (m *mockEngineWithData) GetKeyRange() (startKey []byte, endKey []byte, err error) {
	if len(m.ranges) == 0 {
		return nil, nil, nil
	}
	return m.ranges[0].Start, m.ranges[len(m.ranges)-1].End, nil
}

func (m *mockEngineWithData) GetRegionSplitKeys() ([][]byte, error) {
	keys := make([][]byte, 0, len(m.ranges)+1)
	for _, r := range m.ranges {
		keys = append(keys, r.Start)
	}
	if len(m.ranges) > 0 {
		keys = append(keys, m.ranges[len(m.ranges)-1].End)
	}
	return keys, nil
}

func (m *mockEngineWithData) Close() error {
	return nil
}
