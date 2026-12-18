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
	"testing"

	"github.com/ngaut/pools"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/stretchr/testify/require"
)

func TestDDLWorkerPool(t *testing.T) {
	f := func() func() (pools.Resource, error) {
		return func() (pools.Resource, error) {
			wk := newWorker(nil, addIdxWorker, nil, nil, nil)
			return wk, nil
		}
	}
	pool := newDDLWorkerPool(pools.NewResourcePool(f(), 1, 2, 0), jobTypeReorg)
	require.Equal(t, 1, pool.available())
	pool.close()
	require.Zero(t, pool.available())
	pool.put(nil)
	require.Zero(t, pool.available())
}

func TestHighConcurrencyIndexWorkers(t *testing.T) {
	pool := newDDLWorkerPool(pools.NewResourcePool(func() (pools.Resource, error) {
		return newWorker(nil, addIdxWorker, nil, nil, nil), nil
	}, 10, 64, 0), jobTypeReorg)
	s := &jobScheduler{reorgWorkerPool: pool, defaultReorgWorkers: 10}
	job := &model.Job{Type: model.ActionAddIndex, ReorgMeta: &model.DDLReorgMeta{
		IsDistReorg: true, IsFastReorg: true, ReorgTp: model.ReorgTypeIngest,
	}}
	require.NoError(t, pool.resize(64))
	workers := make([]*worker, 64)
	for i := range workers {
		require.True(t, s.canRunReorgJob(job, 64))
		require.Equal(t, i < 10, s.canRunReorgJob(&model.Job{Type: model.ActionModifyColumn}, 64))
		w, err := pool.get()
		require.NoError(t, err)
		require.NotNil(t, w)
		workers[i] = w
	}
	require.False(t, s.canRunReorgJob(job, 64))
	require.NoError(t, pool.resize(10))
	pool.put(workers[0])
	require.False(t, s.canRunReorgJob(job, 10))
	for _, w := range workers[1:] {
		pool.put(w)
	}
	require.NoError(t, pool.resize(10))
	require.Equal(t, 10, pool.available())
	pool.close()
}
