// Copyright 2026 PingCAP, Inc.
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

package memory

import (
	"runtime"
	"runtime/metrics"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func absDiff(a, b uint64) uint64 {
	if a >= b {
		return a - b
	}
	return b - a
}

func readOtherSTWCount(t *testing.T) uint64 {
	t.Helper()
	samples := []metrics.Sample{{Name: "/sched/pauses/total/other:seconds"}}
	metrics.Read(samples)
	require.Equal(t, metrics.KindFloat64Histogram, samples[0].Value.Kind())
	var total uint64
	for _, count := range samples[0].Value.Float64Histogram().Counts {
		total += count
	}
	return total
}

func TestReadMemStatsSemanticConsistency(t *testing.T) {
	const allocSize = 16 << 20
	buf := make([]byte, allocSize)
	buf[0] = 1
	buf[len(buf)-1] = 1
	defer runtime.KeepAlive(buf)

	runtime.GC()

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	got := ForceReadMemStats()
	runtime.ReadMemStats(&after)

	require.NotNil(t, got)
	require.Equal(t, got.HeapAlloc, got.Alloc)
	require.GreaterOrEqual(t, got.HeapAlloc, uint64(allocSize))
	require.GreaterOrEqual(t, got.HeapInuse, got.HeapAlloc)
	require.GreaterOrEqual(t, got.HeapIdle, got.HeapReleased)
	require.Equal(t, got.HeapInuse+got.HeapIdle, got.HeapSys)
	require.Equal(t, got.Mallocs-got.Frees, got.HeapObjects)
	require.GreaterOrEqual(t, got.TotalAlloc, got.HeapAlloc)
	require.GreaterOrEqual(t, got.StackSys, got.StackInuse)
	require.GreaterOrEqual(t, got.MSpanSys, got.MSpanInuse)
	require.GreaterOrEqual(t, got.MCacheSys, got.MCacheInuse)
	require.Equal(t,
		got.HeapSys+got.StackSys+got.MSpanSys+got.MCacheSys+got.BuckHashSys+got.GCSys+got.OtherSys,
		got.Sys,
	)
	require.Greater(t, got.NextGC, uint64(0))
	require.GreaterOrEqual(t, got.NumGC, got.NumForcedGC)
	require.GreaterOrEqual(t, got.NumForcedGC, uint32(1))
	require.True(t, got.EnableGC)

	// Monotonic counters sampled between two STW snapshots must stay bracketed.
	require.GreaterOrEqual(t, got.TotalAlloc, before.TotalAlloc)
	require.LessOrEqual(t, got.TotalAlloc, after.TotalAlloc)
	require.GreaterOrEqual(t, got.Mallocs, before.Mallocs)
	require.LessOrEqual(t, got.Mallocs, after.Mallocs)
	require.GreaterOrEqual(t, got.Frees, before.Frees)
	require.LessOrEqual(t, got.Frees, after.Frees)
	require.GreaterOrEqual(t, got.NumGC, before.NumGC)
	require.LessOrEqual(t, got.NumGC, after.NumGC)
	require.GreaterOrEqual(t, got.NumForcedGC, before.NumForcedGC)
	require.LessOrEqual(t, got.NumForcedGC, after.NumForcedGC)

	checkClose := func(field string, gotVal, wantVal uint64) {
		t.Helper()
		tol := max(uint64(4<<20), wantVal/10)
		require.LessOrEqualf(t, absDiff(gotVal, wantVal), tol,
			"%s mismatch: got=%d want=%d tol=%d", field, gotVal, wantVal, tol)
	}
	checkClose("HeapAlloc", got.HeapAlloc, after.HeapAlloc)
	checkClose("HeapInuse", got.HeapInuse, after.HeapInuse)
	checkClose("HeapSys", got.HeapSys, after.HeapSys)
	checkClose("Sys", got.Sys, after.Sys)
	checkClose("StackInuse", got.StackInuse, after.StackInuse)
	checkClose("StackSys", got.StackSys, after.StackSys)
	checkClose("NextGC", got.NextGC, after.NextGC)

	require.Same(t, got, ReadMemStats())

	// Cold cache path should populate and cache a fresh snapshot.
	stats.Store(nil)
	cold := ReadMemStats()
	require.NotNil(t, cold)
	require.GreaterOrEqual(t, cold.HeapInuse, uint64(allocSize))
	require.Same(t, cold, ReadMemStats())
}

func TestForceReadMemStatsNoSTW(t *testing.T) {
	ForceReadMemStats()
	before := readOtherSTWCount(t)
	for range 100 {
		m := ForceReadMemStats()
		require.NotNil(t, m)
		require.NotNil(t, ReadMemStats())
	}
	after := readOtherSTWCount(t)
	require.Equal(t, before, after)
}

func TestReadMemStatsConcurrent(t *testing.T) {
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				m := ForceReadMemStats()
				require.NotNil(t, m)
			}
		}()
	}
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 200 {
				m := ReadMemStats()
				require.NotNil(t, m)
				require.Equal(t, m.HeapAlloc, m.Alloc)
				require.GreaterOrEqual(t, m.HeapInuse, m.HeapAlloc)
				require.Equal(t, m.HeapInuse+m.HeapIdle, m.HeapSys)
				require.True(t, m.EnableGC)
			}
		}()
	}
	wg.Wait()
}
