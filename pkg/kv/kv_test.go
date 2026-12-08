// Copyright 2025 PingCAP, Inc.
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

package kv

import (
	"context"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/util/resourcegrouptag"
	"github.com/pingcap/tipb/go-tipb"
	"github.com/stretchr/testify/require"
)

func genRandHex(length int) []byte {
	const chars = "0123456789abcdef"
	res := make([]byte, length)
	for i := range length {
		res[i] = chars[rand.Intn(len(chars))]
	}
	return res
}

func TestCoprRequestLimiterWaitsUntilRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limiter := NewCoprRequestLimiter(1)
		done := make(chan struct{})
		require.True(t, limiter.TryAcquire())
		require.False(t, limiter.TryAcquire())

		acquired := make(chan struct{})
		released := make(chan struct{})
		acquireExit := make(chan bool, 1)
		go func() {
			exit := limiter.AcquireWithContext(context.Background(), done)
			acquireExit <- exit
			close(acquired)
			if !exit {
				limiter.Release()
				close(released)
			}
		}()

		synctest.Wait()
		select {
		case <-acquired:
			require.Fail(t, "second acquire should wait until release")
		default:
		}

		limiter.Release()
		synctest.Wait()
		require.False(t, <-acquireExit)
		select {
		case <-acquired:
		default:
			require.Fail(t, "second acquire should be admitted after release")
		}
		select {
		case <-released:
		default:
			require.Fail(t, "second acquire should release its token")
		}
		require.True(t, limiter.TryAcquire())
		limiter.Release()
	})
}

func TestCoprRequestLimiterAcquireCanBeCanceled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		limiter := NewCoprRequestLimiter(1)
		require.True(t, limiter.TryAcquire())

		done := make(chan struct{})
		result := make(chan bool)
		go func() {
			result <- limiter.AcquireWithContext(context.Background(), done)
		}()

		synctest.Wait()
		close(done)
		require.True(t, <-result)

		limiter.Release()
		require.True(t, limiter.TryAcquire())
		limiter.Release()

		limiter = NewCoprRequestLimiter(1)
		require.True(t, limiter.TryAcquire())

		ctx, cancel := context.WithCancel(context.Background())
		result = make(chan bool, 1)
		go func() {
			result <- limiter.AcquireWithContext(ctx, make(chan struct{}))
		}()
		synctest.Wait()
		cancel()
		require.True(t, <-result)

		limiter.Release()
		require.False(t, limiter.AcquireWithContext(context.Background(), make(chan struct{})))
		limiter.Release()
	})
}

func TestCoprRequestLimiterRedundantReleasePanics(t *testing.T) {
	limiter := NewCoprRequestLimiter(1)
	require.Panics(t, func() {
		limiter.Release()
	})
}

func TestCoprRequestLimiterConcurrentAcquireRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const capacity = int64(3)
		limiter := NewCoprRequestLimiter(int(capacity))
		done := make(chan struct{})
		var active atomic.Int64
		var maxActive atomic.Int64
		var acquireExit atomic.Bool
		var capacityExceeded atomic.Bool
		var wg sync.WaitGroup

		for range 32 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 20 {
					if limiter.AcquireWithContext(context.Background(), done) {
						acquireExit.Store(true)
						return
					}
					cur := active.Add(1)
					if cur > capacity {
						capacityExceeded.Store(true)
					}
					for {
						old := maxActive.Load()
						if cur <= old || maxActive.CompareAndSwap(old, cur) {
							break
						}
					}
					time.Sleep(time.Millisecond)
					active.Add(-1)
					limiter.Release()
				}
			}()
		}

		wg.Wait()
		require.False(t, acquireExit.Load())
		require.False(t, capacityExceeded.Load())
		require.LessOrEqual(t, maxActive.Load(), capacity)
		require.Equal(t, int64(0), active.Load())
	})
}

func TestQueryCopStoreLimiter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		require.Nil(t, NewQueryCopStoreLimiter(0))

		limiterGroup := NewQueryCopStoreLimiter(1)
		require.NotNil(t, limiterGroup)
		require.Equal(t, 1, limiterGroup.Capacity())
		require.Nil(t, limiterGroup.GetStoreLimiter(0))

		store1 := limiterGroup.GetStoreLimiter(1)
		require.NotNil(t, store1)
		require.Same(t, store1, limiterGroup.GetStoreLimiter(1))
		require.NotSame(t, store1, limiterGroup.GetStoreLimiter(2))

		done := make(chan struct{})
		require.True(t, store1.TryAcquire())

		acquireExit := make(chan bool, 1)
		go func() {
			exit := store1.AcquireWithContext(context.Background(), done)
			if !exit {
				store1.Release()
			}
			acquireExit <- exit
		}()

		synctest.Wait()
		select {
		case <-acquireExit:
			require.Fail(t, "same-store acquire should wait for the first release")
		default:
		}

		store2 := limiterGroup.GetStoreLimiter(2)
		require.True(t, store2.TryAcquire())
		store2.Release()

		store1.Release()
		synctest.Wait()
		require.False(t, <-acquireExit, "same-store acquire should succeed after release")
	})
}

func TestResourceGroupTagEncoding(t *testing.T) {
	sqlDigest := parser.NewDigest(nil)
	tag := NewResourceGroupTagBuilder(nil).SetSQLDigest(sqlDigest).EncodeTagWithKey([]byte(""))
	require.Len(t, tag, 2)

	decodedSQLDigest, err := resourcegrouptag.DecodeResourceGroupTag(tag)
	require.NoError(t, err)
	require.Len(t, decodedSQLDigest, 0)
	resTag := &tipb.ResourceGroupTag{}
	err = resTag.Unmarshal(tag)
	require.NoError(t, err)
	require.Nil(t, resTag.KeyspaceName)

	sqlDigest = parser.NewDigest([]byte{'a', 'a'})
	tag = NewResourceGroupTagBuilder(nil).SetSQLDigest(sqlDigest).EncodeTagWithKey([]byte(""))
	// version(1) + prefix(1) + length(1) + content(2hex -> 1byte)
	require.Len(t, tag, 6)

	decodedSQLDigest, err = resourcegrouptag.DecodeResourceGroupTag(tag)
	require.NoError(t, err)
	require.Equal(t, sqlDigest.Bytes(), decodedSQLDigest)

	keyspaceName := []byte("123")
	sqlDigest = parser.NewDigest(genRandHex(64))
	tag = NewResourceGroupTagBuilder(keyspaceName).SetSQLDigest(sqlDigest).EncodeTagWithKey([]byte(""))
	decodedSQLDigest, err = resourcegrouptag.DecodeResourceGroupTag(tag)
	require.NoError(t, err)
	require.Equal(t, sqlDigest.Bytes(), decodedSQLDigest)
	resTag = &tipb.ResourceGroupTag{}
	err = resTag.Unmarshal(tag)
	require.NoError(t, err)
	require.NotNil(t, resTag.KeyspaceName)
	require.Equal(t, resTag.KeyspaceName, keyspaceName)

	sqlDigest = parser.NewDigest(genRandHex(510))
	tag = NewResourceGroupTagBuilder(keyspace.GetKeyspaceNameBytesBySettings()).SetSQLDigest(sqlDigest).EncodeTagWithKey([]byte(""))
	decodedSQLDigest, err = resourcegrouptag.DecodeResourceGroupTag(tag)
	require.NoError(t, err)
	require.Equal(t, sqlDigest.Bytes(), decodedSQLDigest)
	resTag = &tipb.ResourceGroupTag{}
	err = resTag.Unmarshal(tag)
	require.NoError(t, err)
	if kerneltype.IsNextGen() {
		require.NotNil(t, resTag.KeyspaceName)
		require.Equal(t, resTag.KeyspaceName, keyspace.GetKeyspaceNameBytesBySettings())
	} else {
		require.Nil(t, resTag.KeyspaceName)
	}
}

func TestResourceGroupTagBuilderFreezeAndCOW(t *testing.T) {
	// Nil receiver must be safe across all fluent/freeze/build methods.
	var nilBuilder *ResourceGroupTagBuilder
	require.Nil(t, nilBuilder.SetSQLDigest(nil))
	require.Nil(t, nilBuilder.SetPlanDigest(nil))
	require.Nil(t, nilBuilder.FreezeProtoTagger())
	require.Nil(t, nilBuilder.BuildProtoTagger())

	d1 := parser.NewDigest([]byte{'a', 'a'})
	d2 := parser.NewDigest([]byte{'b', 'b'})
	p1 := parser.NewDigest([]byte{'c', 'c'})
	p2 := parser.NewDigest([]byte{'d', 'd'})

	frozen := NewResourceGroupTagBuilder(nil).SetSQLDigest(d1).SetPlanDigest(p1).FreezeProtoTagger()
	require.NotNil(t, frozen.BuildProtoTagger())

	// Mutating a frozen builder via SetSQLDigest / SetPlanDigest must copy-on-write.
	derived1 := frozen.SetSQLDigest(d2)
	require.NotSame(t, frozen, derived1)
	require.Equal(t, d1, frozen.sqlDigest)
	require.Equal(t, d2, derived1.sqlDigest)

	derived2 := frozen.SetPlanDigest(p2)
	require.NotSame(t, frozen, derived2)
	require.Equal(t, p1, frozen.planDigest)
	require.Equal(t, p2, derived2.planDigest)
}
