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
	"runtime/debug"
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
	require.Greater(t, got.StackInuse, uint64(0))
	require.True(t, got.EnableGC)

	// Fields requiring sysStatsDep (mheap_.lock) are intentionally left zeroed.
	require.Zero(t, got.Sys)
	require.Zero(t, got.StackSys)
	require.Zero(t, got.MSpanInuse)
	require.Zero(t, got.MSpanSys)
	require.Zero(t, got.MCacheInuse)
	require.Zero(t, got.MCacheSys)
	require.Zero(t, got.BuckHashSys)
	require.Zero(t, got.GCSys)
	require.Zero(t, got.OtherSys)
	require.Zero(t, got.NextGC)
	require.Zero(t, got.NumGC)
	require.Zero(t, got.NumForcedGC)

	// Monotonic counters sampled between two STW snapshots must stay bracketed.
	require.GreaterOrEqual(t, got.TotalAlloc, before.TotalAlloc)
	require.LessOrEqual(t, got.TotalAlloc, after.TotalAlloc)
	require.GreaterOrEqual(t, got.Mallocs, before.Mallocs)
	require.LessOrEqual(t, got.Mallocs, after.Mallocs)
	require.GreaterOrEqual(t, got.Frees, before.Frees)
	require.LessOrEqual(t, got.Frees, after.Frees)

	checkClose := func(field string, gotVal, wantVal uint64) {
		t.Helper()
		tol := max(uint64(4<<20), wantVal/10)
		require.LessOrEqualf(t, absDiff(gotVal, wantVal), tol,
			"%s mismatch: got=%d want=%d tol=%d", field, gotVal, wantVal, tol)
	}
	checkClose("HeapAlloc", got.HeapAlloc, after.HeapAlloc)
	checkClose("HeapInuse", got.HeapInuse, after.HeapInuse)
	checkClose("HeapSys", got.HeapSys, after.HeapSys)
	checkClose("StackInuse", got.StackInuse, after.StackInuse)

	require.Same(t, got, ReadMemStats())

	// Cold cache path should populate and cache a fresh snapshot.
	stats.Store(nil)
	cold := ReadMemStats()
	require.NotNil(t, cold)
	require.GreaterOrEqual(t, cold.HeapInuse, uint64(allocSize))
	require.Same(t, cold, ReadMemStats())
}

func TestForceReadMemStatsNoSTW(t *testing.T) {
	// Positive control: legacy runtime.ReadMemStats must record a non-GC STW pause.
	controlBefore := readOtherSTWCount(t)
	var legacy runtime.MemStats
	runtime.ReadMemStats(&legacy)
	controlAfter := readOtherSTWCount(t)
	require.Greater(t, controlAfter, controlBefore,
		"expected runtime.ReadMemStats to trigger a non-GC STW")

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

// TestReadMemStatsSmallObjectDiscrepancy proves that under a small-object-heavy
// workload without intermediate GC/mcache flush, ForceReadMemStats exhibits a
// real but tightly bounded discrepancy relative to runtime.ReadMemStats.
//
// Per Go's runtime (internal/runtime/gc/sizeclasses.go and runtime/mcache.go):
//   - Each P's mcache holds at most 1 active span per (sizeClass 1..67) x
//     {scan, noscan} (134 span classes total), whose usable object capacity
//     sums to 2,731,504 bytes (~2.605 MiB) per P (2,752,512 bytes of spans).
//   - Process-wide worst-case unflushed HeapAlloc is therefore
//     GOMAXPROCS * 2,731,504 bytes, independent of heap size or alloc count,
//     because mcache.refill flushes each full span and GC prepareForSweep
//     flushes all mcaches.
//   - HeapInuse (objects + unused = inHeap) has 0 B mcache lag because inHeap
//     is updated immediately at mheap.allocSpan / mheap.freeSpan.
func TestReadMemStatsSmallObjectDiscrepancy(t *testing.T) {
	const (
		maxUnflushedBytesPerP = 2731504
		bytesPerClass         = 2 << 20
	)
	sizeClasses := []int{32, 64, 128, 256, 512, 1024, 4096, 16384}
	totalBytes := len(sizeClasses) * bytesPerClass

	totalObjects := len(sizeClasses)
	for _, sz := range sizeClasses {
		totalObjects += bytesPerClass / sz
	}
	halfCap := totalObjects/2 + len(sizeClasses)
	noscanSink := make([][]byte, 0, halfCap)
	scanSink := make([][]*byte, 0, halfCap)
	defer runtime.KeepAlive(noscanSink)
	defer runtime.KeepAlive(scanSink)

	runtime.GC()
	prevGOGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(prevGOGC)

	for _, sz := range sizeClasses {
		halfCount := bytesPerClass / sz / 2
		for range halfCount {
			noscanSink = append(noscanSink, make([]byte, sz))
			scanSink = append(scanSink, make([]*byte, sz/8))
		}
	}
	// Guarantee at least one active unflushed noscan span per tested size class.
	for _, sz := range sizeClasses {
		noscanSink = append(noscanSink, make([]byte, sz))
	}

	got := ForceReadMemStats()
	var stw runtime.MemStats
	runtime.ReadMemStats(&stw)

	require.Greater(t, stw.HeapAlloc, got.HeapAlloc,
		"expected unflushed mcache small objects to cause a measurable HeapAlloc diff")
	heapAllocDiff := stw.HeapAlloc - got.HeapAlloc
	heapInuseDiff := absDiff(got.HeapInuse, stw.HeapInuse)
	maxBound := uint64(runtime.GOMAXPROCS(0)) * maxUnflushedBytesPerP
	t.Logf("small-object diff: got.HeapAlloc=%d stw.HeapAlloc=%d diff=%d "+
		"perPBound=%d procBound=%d got.HeapInuse=%d stw.HeapInuse=%d inuseDiff=%d",
		got.HeapAlloc, stw.HeapAlloc, heapAllocDiff,
		maxUnflushedBytesPerP, maxBound, got.HeapInuse, stw.HeapInuse, heapInuseDiff)

	require.LessOrEqual(t, heapAllocDiff, uint64(maxUnflushedBytesPerP))
	require.GreaterOrEqual(t, got.HeapAlloc, uint64(totalBytes-maxUnflushedBytesPerP))
	require.LessOrEqual(t, heapInuseDiff, uint64(1<<20))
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
