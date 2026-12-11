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

package globalsort

import (
	"context"
	goerrors "errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/docker/go-units"
	"github.com/jfcg/sorty/v2"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/ingestor/engineapi"
	"github.com/pingcap/tidb/pkg/ingestor/simplesst"
	"github.com/pingcap/tidb/pkg/ingestor/testutils"
	"github.com/pingcap/tidb/pkg/lightning/membuf"
	"github.com/pingcap/tidb/pkg/objstore"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"golang.org/x/sync/errgroup"
)

func testGetFirstAndLastKey(
	t *testing.T,
	data engineapi.IngestData,
	lowerBound, upperBound []byte,
	expectedFirstKey, expectedLastKey []byte,
) {
	firstKey, lastKey, err := data.GetFirstAndLastKey(lowerBound, upperBound)
	require.NoError(t, err)
	require.Equal(t, expectedFirstKey, firstKey)
	require.Equal(t, expectedLastKey, lastKey)
}

func testNewIter(
	t *testing.T,
	data engineapi.IngestData,
	lowerBound, upperBound []byte,
	expectedKVs []simplesst.KVPair,
) {
	ctx := context.Background()
	iter := data.NewIter(ctx, lowerBound, upperBound, nil)
	var kvs []simplesst.KVPair
	for iter.First(); iter.Valid(); iter.Next() {
		require.NoError(t, iter.Error())
		kvs = append(kvs, simplesst.KVPair{Key: iter.Key(), Value: iter.Value()})
	}
	require.NoError(t, iter.Error())
	require.NoError(t, iter.Close())
	require.Equal(t, expectedKVs, kvs)
}

func TestMemoryIngestData(t *testing.T) {
	kvs := []simplesst.KVPair{
		{Key: []byte("key1"), Value: []byte("value1")},
		{Key: []byte("key2"), Value: []byte("value2")},
		{Key: []byte("key3"), Value: []byte("value3")},
		{Key: []byte("key4"), Value: []byte("value4")},
		{Key: []byte("key5"), Value: []byte("value5")},
	}
	data := &MemoryIngestData{
		kvs: kvs,
		ts:  123,
	}

	require.EqualValues(t, 123, data.GetTS())
	testGetFirstAndLastKey(t, data, nil, nil, []byte("key1"), []byte("key5"))
	testGetFirstAndLastKey(t, data, []byte("key1"), []byte("key6"), []byte("key1"), []byte("key5"))
	testGetFirstAndLastKey(t, data, []byte("key2"), []byte("key5"), []byte("key2"), []byte("key4"))
	testGetFirstAndLastKey(t, data, []byte("key25"), []byte("key35"), []byte("key3"), []byte("key3"))
	testGetFirstAndLastKey(t, data, []byte("key25"), []byte("key26"), nil, nil)
	testGetFirstAndLastKey(t, data, []byte("key0"), []byte("key1"), nil, nil)
	testGetFirstAndLastKey(t, data, []byte("key6"), []byte("key9"), nil, nil)

	testNewIter(t, data, nil, nil, kvs)
	testNewIter(t, data, []byte("key1"), []byte("key6"), kvs)
	testNewIter(t, data, []byte("key2"), []byte("key5"), kvs[1:4])
	testNewIter(t, data, []byte("key25"), []byte("key35"), kvs[2:3])
	testNewIter(t, data, []byte("key25"), []byte("key26"), nil)
	testNewIter(t, data, []byte("key0"), []byte("key1"), nil)
	testNewIter(t, data, []byte("key6"), []byte("key9"), nil)

	data = &MemoryIngestData{
		ts: 234,
	}
	encodedKVs := make([]simplesst.KVPair, 0, len(kvs)*2)
	duplicatedKVs := make([]simplesst.KVPair, 0, len(kvs)*2)

	for i := range kvs {
		encodedKey := slices.Clone(kvs[i].Key)
		encodedKVs = append(encodedKVs, simplesst.KVPair{Key: encodedKey, Value: kvs[i].Value})
		if i%2 == 0 {
			continue
		}

		// duplicatedKeys will be like key2_0, key2_1, key4_0, key4_1
		duplicatedKVs = append(duplicatedKVs, simplesst.KVPair{Key: encodedKey, Value: kvs[i].Value})

		encodedKey = slices.Clone(kvs[i].Key)
		newValues := make([]byte, len(kvs[i].Value)+1)
		copy(newValues, kvs[i].Value)
		newValues[len(kvs[i].Value)] = 1
		encodedKVs = append(encodedKVs, simplesst.KVPair{Key: encodedKey, Value: newValues})
		duplicatedKVs = append(duplicatedKVs, simplesst.KVPair{Key: encodedKey, Value: newValues})
	}
	data.kvs = encodedKVs

	require.EqualValues(t, 234, data.GetTS())
	testGetFirstAndLastKey(t, data, nil, nil, []byte("key1"), []byte("key5"))
	testGetFirstAndLastKey(t, data, []byte("key1"), []byte("key6"), []byte("key1"), []byte("key5"))
	testGetFirstAndLastKey(t, data, []byte("key2"), []byte("key5"), []byte("key2"), []byte("key4"))
	testGetFirstAndLastKey(t, data, []byte("key25"), []byte("key35"), []byte("key3"), []byte("key3"))
	testGetFirstAndLastKey(t, data, []byte("key25"), []byte("key26"), nil, nil)
	testGetFirstAndLastKey(t, data, []byte("key0"), []byte("key1"), nil, nil)
	testGetFirstAndLastKey(t, data, []byte("key6"), []byte("key9"), nil, nil)
}

func prepareKVFiles(t *testing.T, store storeapi.Storage, contents [][]simplesst.KVPair) (dataFiles, statFiles []string) {
	ctx := context.Background()
	for i, c := range contents {
		var summary *simplesst.WriterSummary
		// we want to create a file for each content, so make the below size larger.
		writer := simplesst.NewWriterBuilder().SetPropKeysDistance(4).
			SetMemorySizeLimit(8*units.MiB).SetBlockSize(8*units.MiB).
			SetOnCloseFunc(func(s *simplesst.WriterSummary) { summary = s }).
			Build(store, "/test", fmt.Sprintf("%d", i))
		for _, p := range c {
			require.NoError(t, writer.WriteRow(ctx, p.Key, p.Value, nil))
		}
		require.NoError(t, writer.Close(ctx))
		require.Len(t, summary.MultipleFilesStats, 1)
		require.Len(t, summary.MultipleFilesStats[0].Filenames, 1)
		require.Zero(t, summary.ConflictInfo.Count)
		require.Empty(t, summary.ConflictInfo.Files)
		dataFiles = append(dataFiles, summary.MultipleFilesStats[0].Filenames[0][0])
		statFiles = append(statFiles, summary.MultipleFilesStats[0].Filenames[0][1])
	}
	return
}

func getAllDataFromDataAndRanges(t *testing.T, dataAndRanges *engineapi.DataAndRanges) []simplesst.KVPair {
	ctx := context.Background()
	iter := dataAndRanges.Data.NewIter(ctx, nil, nil, membuf.NewPool())
	var allKVs []simplesst.KVPair
	for iter.First(); iter.Valid(); iter.Next() {
		allKVs = append(allKVs, simplesst.KVPair{Key: iter.Key(), Value: iter.Value()})
	}
	require.NoError(t, iter.Close())
	return allKVs
}

func TestLoadRangeBatchDataReleasesReadersWhileWaitingForDownstream(t *testing.T) {
	t.Run("already released data still allows retry", func(t *testing.T) {
		extEngine := &Engine{
			dataReleaseCh: make(chan struct{}, 1),
		}
		extEngine.dataReleaseCh <- struct{}{}
		require.NoError(t, extEngine.waitIngestDataReleased(context.Background()))
	})

	t.Run("concurrent release between signal check and count check still allows retry", func(t *testing.T) {
		extEngine := &Engine{
			dataReleaseCh: make(chan struct{}, 1),
		}
		extEngine.inFlightDataCount.Store(1)
		const failpointName = "github.com/pingcap/tidb/pkg/ingestor/globalsort/waitIngestDataReleasedBeforeCountCheck"
		require.NoError(t, failpoint.EnableCall(failpointName, func() {
			extEngine.onIngestDataReleased()
		}))
		t.Cleanup(func() {
			require.NoError(t, failpoint.Disable(failpointName))
		})
		require.NoError(t, extEngine.waitIngestDataReleased(context.Background()))
	})

	t.Run("wait log includes in-flight data count", func(t *testing.T) {
		core, logs := observer.New(zap.InfoLevel)
		ctx := logutil.WithLogger(context.Background(), zap.New(core))
		extEngine := &Engine{
			dataReleaseCh: make(chan struct{}, 1),
		}
		extEngine.inFlightDataCount.Store(7)

		errCh := make(chan error, 1)
		go func() {
			errCh <- extEngine.waitIngestDataReleased(ctx)
		}()
		require.Eventually(t, func() bool {
			return logs.FilterMessage("wait for downstream to release loaded data before retrying read").Len() == 1
		}, time.Second, 10*time.Millisecond)
		extEngine.dataReleaseCh <- struct{}{}
		require.NoError(t, <-errCh)

		fields := logs.All()[0].ContextMap()
		require.EqualValues(t, 7, fields["inFlightDataCount"])
	})

	ctx := context.Background()
	store := &testutils.TrackOpenMemStorage{MemStorage: objstore.NewMemStorage()}
	dataFiles, statFiles := prepareKVFiles(t, store, [][]simplesst.KVPair{{
		{Key: []byte{1}, Value: []byte("first")},
		{Key: []byte{2}, Value: []byte("second")},
	}})
	extEngine := NewExternalEngine(
		ctx,
		&EngineConfig{
			ExtStore:      store,
			DataFiles:     dataFiles,
			StatFiles:     statFiles,
			StartKey:      []byte{1},
			EndKey:        []byte{3},
			JobKeys:       [][]byte{{1}, {2}, {3}},
			SplitKeys:     [][]byte{{1}, {2}, {3}},
			TotalFileSize: 2,
			TotalKVCount:  2,
			CheckHotspot:  true,
			MemCapacity:   4 * units.MiB,
			OnDup:         engineapi.OnDuplicateKeyIgnore,
			FilePrefix:    "/",
		},
		1,
		123,
	)
	t.Cleanup(func() {
		require.NoError(t, extEngine.Close())
	})

	loadDataCh := make(chan engineapi.DataAndRanges)
	errCh := make(chan error, 1)
	go func() {
		errCh <- extEngine.LoadIngestData(ctx, loadDataCh)
	}()

	first := <-loadDataCh
	first.Data.IncRef()
	firstReleased := false
	t.Cleanup(func() {
		if !firstReleased {
			first.Data.DecRef()
		}
	})

	// Stats offsets are precomputed before the range loop. After the first range
	// is emitted, the next failed read only opens the data file, so three opens
	// prove the retry path has reached object storage.
	require.Eventually(t, func() bool {
		return store.TotalOpened.Load() >= 3
	}, 3*time.Second, 10*time.Millisecond)

	require.Eventually(t, func() bool {
		return store.Opened.Load() == 0
	}, 3*time.Second, 10*time.Millisecond, "failed memory acquire should close readers before waiting for downstream release")

	first.Data.DecRef()
	firstReleased = true

	var second engineapi.DataAndRanges
	require.Eventually(t, func() bool {
		select {
		case second = <-loadDataCh:
			return true
		default:
			return false
		}
	}, 3*time.Second, 10*time.Millisecond)
	second.Data.IncRef()
	defer second.Data.DecRef()

	require.Equal(t, []simplesst.KVPair{{Key: []byte{2}, Value: []byte("second")}}, getAllDataFromDataAndRanges(t, &second))
	require.NoError(t, <-errCh)
}

func readKVFile(t *testing.T, store storeapi.Storage, filename string) []simplesst.KVPair {
	t.Helper()
	reader, err := simplesst.NewKVReader(context.Background(), filename, store, 0, units.KiB)
	require.NoError(t, err)
	kvs := make([]simplesst.KVPair, 0)
	for {
		key, value, err := reader.NextKV()
		if goerrors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		kvs = append(kvs, simplesst.KVPair{Key: slices.Clone(key), Value: slices.Clone(value)})
	}
	return kvs
}

func TestEngineSortConcurrency(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
	}()
	originalMaxGor := sorty.MaxGor
	t.Cleanup(func() { sorty.MaxGor = originalMaxGor })
	store := objstore.NewMemStorage()
	dataFiles, statFiles := prepareKVFiles(t, store, [][]simplesst.KVPair{
		{{Key: []byte{1}, Value: []byte("v1")}, {Key: []byte{3}, Value: []byte("v3")}},
		{{Key: []byte{2}, Value: []byte("v2")}, {Key: []byte{4}, Value: []byte("v4")}},
	})
	resume := []chan struct{}{make(chan struct{}), make(chan struct{})}
	entered := make(chan uint64, 2)
	var checkpoints [2]sync.Once
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ingestor/globalsort/duringSortKVs", func(e *Engine) {
		idx := int(e.workerConcurrency.Load()) - 1
		checkpoints[idx].Do(func() {
			entered <- sorty.MaxGor
			select {
			case <-resume[idx]:
			case <-ctx.Done():
			}
		})
	})
	outputs := make([]chan engineapi.DataAndRanges, 2)
	results := make([]chan error, 2)
	observedMaxGor := make([]uint64, 0, 5)
	for i := range 2 {
		e := NewExternalEngine(ctx, &EngineConfig{
			ExtStore: store, DataFiles: dataFiles, StatFiles: statFiles,
			StartKey: []byte{1}, EndKey: []byte{5},
			JobKeys: [][]byte{{1}, {5}}, SplitKeys: [][]byte{{1}, {5}},
			MemCapacity: 16 * units.MiB, OnDup: engineapi.OnDuplicateKeyError,
		}, i+1, 123)
		t.Cleanup(func() { require.NoError(t, e.Close()) })
		outputs[i] = make(chan engineapi.DataAndRanges, 1)
		results[i] = make(chan error, 1)
		workers.Add(1)
		go func() {
			defer workers.Done()
			results[i] <- e.LoadIngestData(ctx, outputs[i])
		}()
		select {
		case maxGor := <-entered:
			observedMaxGor = append(observedMaxGor, maxGor)
		case err := <-results[i]:
			t.Fatalf("engine finished before the sort checkpoint: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	// Both engines have entered their comparators, after any sort budget setup.
	observedMaxGor = append(observedMaxGor, sorty.MaxGor)
	// Finish the first engine before the second: save/set/restore of a global
	// budget would leave the first engine's budget behind after this ordering.
	for i := range 2 {
		close(resume[i])
		require.NoError(t, <-results[i])
		observedMaxGor = append(observedMaxGor, sorty.MaxGor)
		dr := <-outputs[i]
		dr.Data.IncRef()
		require.Equal(t, []simplesst.KVPair{
			{Key: []byte{1}, Value: []byte("v1")},
			{Key: []byte{2}, Value: []byte("v2")},
			{Key: []byte{3}, Value: []byte("v3")},
			{Key: []byte{4}, Value: []byte("v4")},
		}, getAllDataFromDataAndRanges(t, &dr))
		dr.Data.DecRef()
	}
	require.Equal(t, []uint64{originalMaxGor, originalMaxGor, originalMaxGor, originalMaxGor, originalMaxGor}, observedMaxGor,
		"engines must not change the process-wide sort budget, including after non-LIFO completion")
}

func TestEngineOnDup(t *testing.T) {
	ctx := context.Background()
	contents := [][]simplesst.KVPair{{
		{Key: []byte{4}, Value: []byte("bbb")},
		{Key: []byte{4}, Value: []byte("bbb")},
		{Key: []byte{1}, Value: []byte("aa")},
		{Key: []byte{1}, Value: []byte("aa")},
		{Key: []byte{1}, Value: []byte("aa")},
		{Key: []byte{2}, Value: []byte("vv")},
		{Key: []byte{3}, Value: []byte("sds")},
	}}

	getEngineFn := func(store storeapi.Storage, onDup engineapi.OnDuplicateKey, inDataFiles, inStatFiles []string) *Engine {
		return NewExternalEngine(
			ctx,
			&EngineConfig{
				ExtStore:      store,
				DataFiles:     inDataFiles,
				StatFiles:     inStatFiles,
				StartKey:      []byte{1},
				EndKey:        []byte{5},
				JobKeys:       [][]byte{{1}, {2}, {3}, {4}, {5}},
				SplitKeys:     [][]byte{{1}, {3}, {5}},
				TotalFileSize: 456,
				TotalKVCount:  789,
				CheckHotspot:  true,
				MemCapacity:   16 * units.GiB,
				OnDup:         onDup,
				FilePrefix:    "/",
			},
			10,
			123,
		)
	}

	t.Run("on duplicate ignore", func(t *testing.T) {
		onDup := engineapi.OnDuplicateKeyIgnore
		store := objstore.NewMemStorage()
		dataFiles, statFiles := prepareKVFiles(t, store, contents)
		extEngine := getEngineFn(store, onDup, dataFiles, statFiles)
		loadDataCh := make(chan engineapi.DataAndRanges, 4)
		require.ErrorContains(t, extEngine.LoadIngestData(ctx, loadDataCh), "duplicate key found")
		t.Cleanup(func() {
			require.NoError(t, extEngine.Close())
		})
	})

	t.Run("on duplicate error", func(t *testing.T) {
		onDup := engineapi.OnDuplicateKeyError
		store := objstore.NewMemStorage()
		dataFiles, statFiles := prepareKVFiles(t, store, contents)
		extEngine := getEngineFn(store, onDup, dataFiles, statFiles)
		loadDataCh := make(chan engineapi.DataAndRanges, 4)
		require.ErrorContains(t, extEngine.LoadIngestData(ctx, loadDataCh), "[Lightning:Restore:ErrFoundDuplicateKey]found duplicate key '01', value '6161'")
		t.Cleanup(func() {
			require.NoError(t, extEngine.Close())
		})
	})

	t.Run("on duplicate record or remove, no duplicates", func(t *testing.T) {
		for _, od := range []engineapi.OnDuplicateKey{engineapi.OnDuplicateKeyRecord, engineapi.OnDuplicateKeyRemove} {
			store := objstore.NewMemStorage()
			dfiles, sfiles := prepareKVFiles(t, store, [][]simplesst.KVPair{{
				{Key: []byte{4}, Value: []byte("bbb")},
				{Key: []byte{1}, Value: []byte("aa")},
				{Key: []byte{2}, Value: []byte("vv")},
				{Key: []byte{3}, Value: []byte("sds")},
			}})
			extEngine := getEngineFn(store, od, dfiles, sfiles)
			loadDataCh := make(chan engineapi.DataAndRanges, 4)
			require.NoError(t, extEngine.LoadIngestData(ctx, loadDataCh))
			t.Cleanup(func() {
				require.NoError(t, extEngine.Close())
			})
			require.Len(t, loadDataCh, 1)
			dataAndRanges := <-loadDataCh
			allKVs := getAllDataFromDataAndRanges(t, &dataAndRanges)
			require.EqualValues(t, []simplesst.KVPair{
				{Key: []byte{1}, Value: []byte("aa")},
				{Key: []byte{2}, Value: []byte("vv")},
				{Key: []byte{3}, Value: []byte("sds")},
				{Key: []byte{4}, Value: []byte("bbb")},
			}, allKVs)
			info := extEngine.ConflictInfo()
			require.Zero(t, info.Count)
			require.Empty(t, info.Files)
		}
	})

	t.Run("on duplicate record or remove, partial duplicated", func(t *testing.T) {
		contents2 := [][]simplesst.KVPair{
			{{Key: []byte{1}, Value: []byte("aa")}, {Key: []byte{1}, Value: []byte("aa")}},
			{{Key: []byte{1}, Value: []byte("aa")}, {Key: []byte{2}, Value: []byte("vv")}, {Key: []byte{3}, Value: []byte("sds")}},
			{{Key: []byte{4}, Value: []byte("bbb")}, {Key: []byte{4}, Value: []byte("bbb")}},
		}
		for _, cont := range [][][]simplesst.KVPair{contents, contents2} {
			for _, od := range []engineapi.OnDuplicateKey{engineapi.OnDuplicateKeyRecord, engineapi.OnDuplicateKeyRemove} {
				store := objstore.NewMemStorage()
				dataFiles, statFiles := prepareKVFiles(t, store, cont)
				extEngine := getEngineFn(store, od, dataFiles, statFiles)
				loadDataCh := make(chan engineapi.DataAndRanges, 4)
				require.NoError(t, extEngine.LoadIngestData(ctx, loadDataCh))
				t.Cleanup(func() {
					require.NoError(t, extEngine.Close())
				})
				require.Len(t, loadDataCh, 1)
				dataAndRanges := <-loadDataCh
				allKVs := getAllDataFromDataAndRanges(t, &dataAndRanges)
				require.EqualValues(t, []simplesst.KVPair{
					{Key: []byte{2}, Value: []byte("vv")},
					{Key: []byte{3}, Value: []byte("sds")},
				}, allKVs)
				info := extEngine.ConflictInfo()
				if od == engineapi.OnDuplicateKeyRemove {
					require.Zero(t, info.Count)
					require.Empty(t, info.Files)
				} else {
					require.EqualValues(t, 5, info.Count)
					require.Len(t, info.Files, 1)
					dupPairs := readKVFile(t, store, info.Files[0])
					require.EqualValues(t, []simplesst.KVPair{
						{Key: []byte{1}, Value: []byte("aa")},
						{Key: []byte{1}, Value: []byte("aa")},
						{Key: []byte{1}, Value: []byte("aa")},
						{Key: []byte{4}, Value: []byte("bbb")},
						{Key: []byte{4}, Value: []byte("bbb")},
					}, dupPairs)
				}
			}
		}
	})

	t.Run("record different values across parallel partitions", func(t *testing.T) {
		const dupCount = 4 * minParallelSortSize
		pairs := make([]simplesst.KVPair, dupCount, dupCount+1)
		expected := make(map[string][]byte, dupCount)
		for i := range pairs {
			key := append([]byte{1}, fmt.Appendf(nil, "%08d", i/2)...)
			value := fmt.Appendf(nil, "value-%08d", i)
			pairs[i] = simplesst.KVPair{Key: key, Value: value}
			expected[string(value)] = key
		}
		unique := simplesst.KVPair{Key: []byte{2}, Value: []byte("unique")}
		pairs = append(pairs, unique)
		store := objstore.NewMemStorage()
		dfiles, sfiles := prepareKVFiles(t, store, [][]simplesst.KVPair{pairs})
		extEngine := getEngineFn(store, engineapi.OnDuplicateKeyRecord, dfiles, sfiles)
		t.Cleanup(func() { require.NoError(t, extEngine.Close()) })
		loadDataCh := make(chan engineapi.DataAndRanges, 4)
		require.NoError(t, extEngine.LoadIngestData(ctx, loadDataCh))
		require.Len(t, loadDataCh, 1)
		dataAndRanges := <-loadDataCh
		dataAndRanges.Data.IncRef()
		defer dataAndRanges.Data.DecRef()
		require.Equal(t, []simplesst.KVPair{unique}, getAllDataFromDataAndRanges(t, &dataAndRanges))
		info := extEngine.ConflictInfo()
		require.EqualValues(t, dupCount, info.Count)
		require.Len(t, info.Files, 1)
		dupPairs := readKVFile(t, store, info.Files[0])
		require.Len(t, dupPairs, dupCount)
		for _, pair := range dupPairs {
			require.Equal(t, expected[string(pair.Value)], pair.Key)
			delete(expected, string(pair.Value))
		}
		require.Empty(t, expected)
	})

	t.Run("on duplicate record or remove, all duplicated", func(t *testing.T) {
		for _, od := range []engineapi.OnDuplicateKey{engineapi.OnDuplicateKeyRecord, engineapi.OnDuplicateKeyRemove} {
			store := objstore.NewMemStorage()
			dfiles, sfiles := prepareKVFiles(t, store, [][]simplesst.KVPair{{
				{Key: []byte{1}, Value: []byte("aaa")},
				{Key: []byte{1}, Value: []byte("aaa")},
				{Key: []byte{1}, Value: []byte("aaa")},
				{Key: []byte{1}, Value: []byte("aaa")},
			}})
			extEngine := getEngineFn(store, od, dfiles, sfiles)
			loadDataCh := make(chan engineapi.DataAndRanges, 4)
			require.NoError(t, extEngine.LoadIngestData(ctx, loadDataCh))
			t.Cleanup(func() {
				require.NoError(t, extEngine.Close())
			})
			require.Len(t, loadDataCh, 1)
			dataAndRanges := <-loadDataCh
			allKVs := getAllDataFromDataAndRanges(t, &dataAndRanges)
			require.Empty(t, allKVs)
			info := extEngine.ConflictInfo()
			if od == engineapi.OnDuplicateKeyRemove {
				require.Zero(t, info.Count)
				require.Empty(t, info.Files)
			} else {
				require.EqualValues(t, 4, info.Count)
				require.Len(t, info.Files, 1)
				dupPairs := readKVFile(t, store, info.Files[0])
				require.EqualValues(t, []simplesst.KVPair{
					{Key: []byte{1}, Value: []byte("aaa")},
					{Key: []byte{1}, Value: []byte("aaa")},
					{Key: []byte{1}, Value: []byte("aaa")},
					{Key: []byte{1}, Value: []byte("aaa")},
				}, dupPairs)
			}
		}
	})
}

func TestLoadIngestDataMultiBatch(t *testing.T) {
	ctx := context.Background()
	store := objstore.NewMemStorage()
	// Create data spread across 4 key ranges, with 2 files to exercise
	// cross-file offset reuse in the multi-batch path (start > 0).
	contents := [][]simplesst.KVPair{
		{
			{Key: []byte{1}, Value: []byte("v1")},
			{Key: []byte{2}, Value: []byte("v2")},
			{Key: []byte{3}, Value: []byte("v3")},
			{Key: []byte{4}, Value: []byte("v4")},
		},
		{
			{Key: []byte{5}, Value: []byte("v5")},
			{Key: []byte{6}, Value: []byte("v6")},
			{Key: []byte{7}, Value: []byte("v7")},
			{Key: []byte{8}, Value: []byte("v8")},
		},
	}
	dataFiles, statFiles := prepareKVFiles(t, store, contents)

	// 5 job keys = 4 ranges. With workerConcurrency=2 the loop produces
	// two batches: keys[0:3] (ranges 1-2) and keys[2:5] (ranges 3-4).
	jobKeys := [][]byte{{1}, {3}, {5}, {7}, {9}}
	extEngine := NewExternalEngine(
		ctx,
		&EngineConfig{
			ExtStore:      store,
			DataFiles:     dataFiles,
			StatFiles:     statFiles,
			StartKey:      []byte{1},
			EndKey:        []byte{9},
			JobKeys:       jobKeys,
			SplitKeys:     [][]byte{{1}, {5}, {9}},
			TotalFileSize: 456,
			TotalKVCount:  8,
			CheckHotspot:  true,
			MemCapacity:   16 * units.GiB,
			OnDup:         engineapi.OnDuplicateKeyError,
			FilePrefix:    "/",
		},
		2, // workerConcurrency — forces 2 batches
		123,
	)
	t.Cleanup(func() {
		require.NoError(t, extEngine.Close())
	})

	loadDataCh := make(chan engineapi.DataAndRanges, 4)
	require.NoError(t, extEngine.LoadIngestData(ctx, loadDataCh))
	require.Len(t, loadDataCh, 2, "expected 2 batches from LoadIngestData")

	allKVs := make([]simplesst.KVPair, 0, len(contents[0])+len(contents[1]))
	for range 2 {
		dr := <-loadDataCh
		allKVs = append(allKVs, getAllDataFromDataAndRanges(t, &dr)...)
	}
	require.EqualValues(t, []simplesst.KVPair{
		{Key: []byte{1}, Value: []byte("v1")},
		{Key: []byte{2}, Value: []byte("v2")},
		{Key: []byte{3}, Value: []byte("v3")},
		{Key: []byte{4}, Value: []byte("v4")},
		{Key: []byte{5}, Value: []byte("v5")},
		{Key: []byte{6}, Value: []byte("v6")},
		{Key: []byte{7}, Value: []byte("v7")},
		{Key: []byte{8}, Value: []byte("v8")},
	}, allKVs)
}

type dummyWorker struct{}

func (w *dummyWorker) Tune(int32, bool) {
}

type blockingReleaseAllocator struct {
	firstFreeStarted chan struct{}
	continueFree     chan struct{}
	freeCount        atomic.Int32
}

func (a *blockingReleaseAllocator) Alloc(n int) []byte {
	return make([]byte, n)
}

func (a *blockingReleaseAllocator) Free(_ []byte) {
	if a.freeCount.Inc() == 1 {
		close(a.firstFreeStarted)
		<-a.continueFree
	}
}

func TestChangeEngineConcurrency(t *testing.T) {
	var (
		outCh     chan engineapi.DataAndRanges
		eg        errgroup.Group
		e         *Engine
		finished  atomic.Int32
		updatedCh chan struct{}
	)

	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ingestor/globalsort/mockLoadBatchRegionData", "return(true)")

	resetFn := func() {
		outCh = make(chan engineapi.DataAndRanges, 4)
		updatedCh = make(chan struct{})
		eg = errgroup.Group{}
		finished.Store(0)
		e = &Engine{
			jobKeys:           make([][]byte, 64),
			workerConcurrency: *atomic.NewInt32(4),
			readyCh:           make(chan struct{}),
		}
		e.SetWorkerPool(&dummyWorker{})

		// Load and consume the data
		eg.Go(func() error {
			defer close(outCh)
			return e.LoadIngestData(context.Background(), outCh)
		})
		eg.Go(func() error {
			<-updatedCh
			for data := range outCh {
				data.Data.DecRef()
				finished.Add(1)
			}
			return nil
		})
	}

	t.Run("reduce concurrency", func(t *testing.T) {
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ingestor/globalsort/afterUpdateWorkerConcurrency", func() {
			updatedCh <- struct{}{}
		})

		resetFn()
		// Make sure update concurrency is triggered.
		require.Eventually(t, func() bool {
			return len(outCh) >= 4
		}, 5*time.Second, 10*time.Millisecond)
		require.NoError(t, e.UpdateResource(context.Background(), 1, 1024))
		require.NoError(t, eg.Wait())
	})

	t.Run("increase concurrency", func(t *testing.T) {
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ingestor/globalsort/afterUpdateWorkerConcurrency", func() {
			updatedCh <- struct{}{}
		})

		resetFn()
		// Make sure update concurrency is triggered.
		require.Eventually(t, func() bool {
			return len(outCh) >= 4
		}, 5*time.Second, 10*time.Millisecond)
		require.NoError(t, e.UpdateResource(context.Background(), 8, 1024))
		require.NoError(t, eg.Wait())
	})

	t.Run("increase concurrency after loading all data", func(t *testing.T) {
		resetFn()
		close(updatedCh)
		// Wait all the data being processed
		require.Eventually(t, func() bool {
			return finished.Load() >= 16
		}, 3*time.Second, 10*time.Millisecond)
		require.NoError(t, e.UpdateResource(context.Background(), 8, 1024))
		require.NoError(t, eg.Wait())
	})

	t.Run("wait for memory buffers to be released", func(t *testing.T) {
		testfailpoint.Enable(t,
			"github.com/pingcap/tidb/pkg/ingestor/globalsort/fastHandleConcurrencyChangeTicker",
			"return(true)")

		allocator := &blockingReleaseAllocator{
			firstFreeStarted: make(chan struct{}),
			continueFree:     make(chan struct{}),
		}
		bufPool := membuf.NewPool(
			membuf.WithBlockNum(0),
			membuf.WithBlockSize(1),
			membuf.WithAllocator(allocator),
		)
		buf := bufPool.NewBuffer()
		buf.AllocBytes(1)
		buf.AllocBytes(1)

		resizeEngine := &Engine{
			smallBlockBufPool: bufPool,
			workerConcurrency: *atomic.NewInt32(2),
			readyCh:           make(chan struct{}, 1),
			memLimit:          2,
		}
		t.Cleanup(func() {
			require.NoError(t, resizeEngine.Close())
		})

		data := resizeEngine.buildIngestData(nil, []*membuf.Buffer{buf})
		require.False(t, data.released.Load())
		data.IncRef()
		resizeEngine.activeIngestDataFlags = append(resizeEngine.activeIngestDataFlags, data.released)
		onRelease := data.onRelease
		releaseCallbackStartedCh := make(chan struct{})
		continueReleaseCallbackCh := make(chan struct{})
		var releaseCallbackCount atomic.Int32
		data.onRelease = func() {
			releaseCallbackCount.Inc()
			close(releaseCallbackStartedCh)
			<-continueReleaseCallbackCh
			onRelease()
		}

		flagsCheckedCh := make(chan struct{})
		continueAfterCheckCh := make(chan struct{})
		testfailpoint.EnableCall(t,
			"github.com/pingcap/tidb/pkg/ingestor/globalsort/afterUpdateActiveIngestDataFlags",
			func() {
				flagsCheckedCh <- struct{}{}
				<-continueAfterCheckCh
			})

		releaseResultCh := make(chan any, 1)
		go func() {
			defer func() {
				releaseResultCh <- recover()
			}()
			data.DecRef()
		}()
		<-allocator.firstFreeStarted
		require.False(t, data.released.Load())

		resizeDoneCh := make(chan int, 1)
		resizeStartedAt := time.Now()
		go func() {
			resizeDoneCh <- resizeEngine.handleConcurrencyChange(context.Background(), 1)
		}()

		<-flagsCheckedCh
		require.Len(t, resizeEngine.activeIngestDataFlags, 1,
			"engine treated data as released before its buffers were returned")
		close(allocator.continueFree)
		<-releaseCallbackStartedCh

		continueAfterCheckCh <- struct{}{}
		<-flagsCheckedCh
		require.Len(t, resizeEngine.activeIngestDataFlags, 1,
			"engine treated data as released before its release callback completed")
		close(continueReleaseCallbackCh)
		releasePanic := <-releaseResultCh
		require.True(t, data.released.Load())

		continueAfterCheckCh <- struct{}{}
		<-flagsCheckedCh
		require.Empty(t, resizeEngine.activeIngestDataFlags,
			"engine did not observe the completed release")
		continueAfterCheckCh <- struct{}{}
		newBatchSize := <-resizeDoneCh

		require.Less(t, time.Since(resizeStartedAt), time.Second,
			"test should not wait for the production resize ticker")
		require.Equal(t, 2, newBatchSize)
		require.Nil(t, releasePanic)
		require.EqualValues(t, 2, allocator.freeCount.Load())
		require.EqualValues(t, 1, releaseCallbackCount.Load())
		require.Zero(t, resizeEngine.inFlightDataCount.Load())
	})
}
