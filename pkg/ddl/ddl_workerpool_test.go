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

package ddl

import (
	"context"
	"testing"

	"github.com/ngaut/pools"
	"github.com/stretchr/testify/require"
)

func TestDDLWorkerPool(t *testing.T) {
	f := func() func() (pools.Resource, error) {
		return func() (pools.Resource, error) {
			wk := newWorker(context.Background(), addIdxWorker, nil, nil, nil)
			return wk, nil
		}
	}
	pool := newDDLWorkerPool(pools.NewResourcePool(f(), 1, 2, 0), jobTypeReorg)
	require.Equal(t, 1, pool.available())
	require.NoError(t, pool.resize(2))
	w1, err := pool.get()
	require.NoError(t, err)
	require.NotNil(t, w1)
	w2, err := pool.get()
	require.NoError(t, err)
	require.NotNil(t, w2)
	require.NoError(t, pool.resize(0))
	pool.put(w1)
	// A returned worker can still have background reorg work. Keep it in the pool.
	require.NoError(t, pool.resize(0))
	require.Equal(t, int64(2), pool.resPool.Capacity())
	require.Zero(t, pool.available())
	pool.put(w2)
	require.Equal(t, 1, pool.available())
	require.NoError(t, pool.resize(0))
	require.Equal(t, int64(2), pool.resPool.Capacity())
	require.Equal(t, 1, pool.available())
	require.NoError(t, pool.resize(2))
	require.Equal(t, 2, pool.available())
	reused, err := pool.get()
	require.NoError(t, err)
	require.True(t, reused == w1 || reused == w2)
	pool.put(reused)
	pool.close()
	require.Zero(t, pool.resPool.Capacity())
	require.Zero(t, pool.available())
	pool.put(nil)
	require.Zero(t, pool.available())
}
