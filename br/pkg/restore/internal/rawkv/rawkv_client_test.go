// Copyright 2022 PingCAP, Inc. Licensed under Apache-2.0.

package rawkv_test

import (
	"bytes"
	"context"
	"sort"
	"testing"

	"github.com/pingcap/errors"
	berrors "github.com/pingcap/tidb/br/pkg/errors"
	rawclient "github.com/pingcap/tidb/br/pkg/restore/internal/rawkv"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/rawkv"
)

// fakeRawkvClient is a mock for rawkv.client
type fakeRawkvClient struct {
	rawkv.Client
	kvs        []kv.Entry
	batchSizes []int
	failNext   bool
}

func newFakeRawkvClient() *fakeRawkvClient {
	return &fakeRawkvClient{
		kvs: make([]kv.Entry, 0),
	}
}

func (f *fakeRawkvClient) BatchPut(
	ctx context.Context,
	keys [][]byte,
	values [][]byte,
	options ...rawkv.RawOption,
) error {
	f.batchSizes = append(f.batchSizes, len(keys))
	if f.failNext {
		f.failNext = false
		return errors.New("batch failed")
	}
	if len(keys) != len(values) {
		return errors.Annotate(berrors.ErrInvalidArgument,
			"the length of keys don't equal the length of values")
	}

	for i := 0; i < len(keys); i++ {
		entry := kv.Entry{
			Key:   keys[i],
			Value: values[i],
		}
		f.kvs = append(f.kvs, entry)
	}
	return nil
}

func (f *fakeRawkvClient) Close() error {
	return nil
}

func TestRawKVBatchClient(t *testing.T) {
	fakeRawkvClient := newFakeRawkvClient()
	batchCount := 3
	rawkvBatchClient := rawclient.NewRawKVBatchClient(fakeRawkvClient, batchCount)
	defer rawkvBatchClient.Close()

	rawkvBatchClient.SetColumnFamily("default")

	kvs := []kv.Entry{
		{Key: codec.EncodeUintDesc([]byte("key1"), 1), Value: []byte("v1")},
		{Key: codec.EncodeUintDesc([]byte("key2"), 2), Value: []byte("v2")},
		{Key: codec.EncodeUintDesc([]byte("key3"), 3), Value: []byte("v3")},
		{Key: codec.EncodeUintDesc([]byte("key4"), 4), Value: []byte("v4")},
		{Key: codec.EncodeUintDesc([]byte("key5"), 5), Value: []byte("v5")},
	}

	for i := 0; i < batchCount; i++ {
		require.Equal(t, 0, len(fakeRawkvClient.kvs))
		err := rawkvBatchClient.Put(context.TODO(), kvs[i].Key, kvs[i].Value, uint64(i+1))
		require.Nil(t, err)
	}
	require.Equal(t, batchCount, len(fakeRawkvClient.kvs))

	for i := batchCount; i < len(kvs); i++ {
		err := rawkvBatchClient.Put(context.TODO(), kvs[i].Key, kvs[i].Value, uint64(i+1))
		require.Nil(t, err)
	}
	require.Equal(t, batchCount, len(fakeRawkvClient.kvs))
	err := rawkvBatchClient.PutRest(context.TODO())
	require.Nil(t, err)
	sort.Slice(fakeRawkvClient.kvs, func(i, j int) bool {
		return bytes.Compare(fakeRawkvClient.kvs[i].Key, fakeRawkvClient.kvs[j].Key) < 0
	})
	require.Equal(t, kvs, fakeRawkvClient.kvs)
}

func TestRawKVBatchClientDuplicated(t *testing.T) {
	t.Run("batch default versions by physical key", func(t *testing.T) {
		ctx := context.Background()
		const capacity = 64
		sink := newFakeRawkvClient()
		client := rawclient.NewRawKVBatchClient(sink, capacity)
		defer client.Close()
		client.SetColumnFamily("default")
		var expected []kv.Entry
		for ts := uint64(1); ts <= capacity; ts++ {
			entry := kv.Entry{Key: codec.EncodeUintDesc([]byte("key"), ts), Value: []byte{byte(ts)}}
			expected = append(expected, entry)
			if ts == 1 {
				require.NoError(t, client.Put(ctx, entry.Key, entry.Value, ts))
			}
			require.NoError(t, client.Put(ctx, entry.Key, entry.Value, ts))
		}
		require.NoError(t, client.PutRest(ctx))
		require.Equal(t, []int{capacity}, sink.batchSizes)
		require.ElementsMatch(t, expected, sink.kvs)
	})

	t.Run("retry a full default batch", func(t *testing.T) {
		ctx := context.Background()
		sink := newFakeRawkvClient()
		client := rawclient.NewRawKVBatchClient(sink, 2)
		defer client.Close()
		client.SetColumnFamily("default")
		first := kv.Entry{Key: codec.EncodeUintDesc([]byte("key"), 100), Value: []byte("first")}
		second := kv.Entry{Key: codec.EncodeUintDesc([]byte("key"), 130), Value: []byte("second")}
		require.NoError(t, client.Put(ctx, first.Key, first.Value, 100))
		sink.failNext = true
		require.EqualError(t, client.Put(ctx, second.Key, second.Value, 130), "batch failed")
		require.Empty(t, sink.kvs)
		require.NoError(t, client.Put(ctx, second.Key, second.Value, 130))
		require.NoError(t, client.PutRest(ctx))
		require.Equal(t, []int{2, 2}, sink.batchSizes)
		require.ElementsMatch(t, []kv.Entry{first, second}, sink.kvs)
	})

	fakeRawkvClient := newFakeRawkvClient()
	batchCount := 3
	rawkvBatchClient := rawclient.NewRawKVBatchClient(fakeRawkvClient, batchCount)
	defer rawkvBatchClient.Close()

	rawkvBatchClient.SetColumnFamily("write")

	kvs := []kv.Entry{
		{Key: codec.EncodeUintDesc([]byte("key1"), 1), Value: []byte("v1")},
		{Key: codec.EncodeUintDesc([]byte("key1"), 2), Value: []byte("v2")},
		{Key: codec.EncodeUintDesc([]byte("key3"), 3), Value: []byte("v3")},
		{Key: codec.EncodeUintDesc([]byte("key4"), 4), Value: []byte("v4")},
		{Key: codec.EncodeUintDesc([]byte("key4"), 5), Value: []byte("v5")},
	}

	expectedKvs := []kv.Entry{
		// we keep the large ts entry, and we only make sure there is no duplicated entry in a batch.
		// which is 3. so the duplicated key4 not in a batch will have two versions finally.
		{Key: codec.EncodeUintDesc([]byte("key1"), 2), Value: []byte("v2")},
		{Key: codec.EncodeUintDesc([]byte("key3"), 3), Value: []byte("v3")},
		{Key: codec.EncodeUintDesc([]byte("key4"), 5), Value: []byte("v5")},
		{Key: codec.EncodeUintDesc([]byte("key4"), 4), Value: []byte("v4")},
	}

	for i := 0; i < batchCount; i++ {
		require.Equal(t, 0, len(fakeRawkvClient.kvs))
		err := rawkvBatchClient.Put(context.TODO(), kvs[i].Key, kvs[i].Value, uint64(i+1))
		require.Nil(t, err)
	}
	// There only two different keys which doesn't send to kv.
	require.Equal(t, 0, len(fakeRawkvClient.kvs))

	for i := batchCount; i < 5; i++ {
		err := rawkvBatchClient.Put(context.TODO(), kvs[i].Key, kvs[i].Value, uint64(i+1))
		require.Nil(t, err)
		require.Equal(t, batchCount, len(fakeRawkvClient.kvs))
	}

	err := rawkvBatchClient.PutRest(context.TODO())
	require.Nil(t, err)
	sort.Slice(fakeRawkvClient.kvs, func(i, j int) bool {
		return bytes.Compare(fakeRawkvClient.kvs[i].Key, fakeRawkvClient.kvs[j].Key) < 0
	})
	require.Equal(t, expectedKvs, fakeRawkvClient.kvs)
}
