// Copyright 2018 PingCAP, Inc.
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
	"sync/atomic"
	"time"

	"github.com/pingcap/failpoint"
)

var stats atomic.Pointer[runtime.MemStats]

// ReadMemInterval controls the interval to read memory stats.
const ReadMemInterval = 300 * time.Millisecond

const (
	idxHeapObjects = iota
	idxHeapUnused
	idxHeapFree
	idxHeapReleased
	idxHeapStacks
	idxOSStacks
	idxMSpanInuse
	idxMSpanFree
	idxMCacheInuse
	idxMCacheFree
	idxBuckHashSys
	idxMetadataOther
	idxOtherSys
	idxTotalSys
	idxHeapAllocsBytes
	idxHeapAllocsObjects
	idxHeapFreesObjects
	idxHeapTinyAllocsObjects
	idxHeapLiveObjects
	idxHeapGoal
	idxGCCyclesTotal
	idxGCCyclesForced
	numMemStatsSamples
)

type memStatsSamples [numMemStatsSamples]metrics.Sample

func newMemStatsSamples() *memStatsSamples {
	return &memStatsSamples{
		idxHeapObjects:           {Name: "/memory/classes/heap/objects:bytes"},
		idxHeapUnused:            {Name: "/memory/classes/heap/unused:bytes"},
		idxHeapFree:              {Name: "/memory/classes/heap/free:bytes"},
		idxHeapReleased:          {Name: "/memory/classes/heap/released:bytes"},
		idxHeapStacks:            {Name: "/memory/classes/heap/stacks:bytes"},
		idxOSStacks:              {Name: "/memory/classes/os-stacks:bytes"},
		idxMSpanInuse:            {Name: "/memory/classes/metadata/mspan/inuse:bytes"},
		idxMSpanFree:             {Name: "/memory/classes/metadata/mspan/free:bytes"},
		idxMCacheInuse:           {Name: "/memory/classes/metadata/mcache/inuse:bytes"},
		idxMCacheFree:            {Name: "/memory/classes/metadata/mcache/free:bytes"},
		idxBuckHashSys:           {Name: "/memory/classes/profiling/buckets:bytes"},
		idxMetadataOther:         {Name: "/memory/classes/metadata/other:bytes"},
		idxOtherSys:              {Name: "/memory/classes/other:bytes"},
		idxTotalSys:              {Name: "/memory/classes/total:bytes"},
		idxHeapAllocsBytes:       {Name: "/gc/heap/allocs:bytes"},
		idxHeapAllocsObjects:     {Name: "/gc/heap/allocs:objects"},
		idxHeapFreesObjects:      {Name: "/gc/heap/frees:objects"},
		idxHeapTinyAllocsObjects: {Name: "/gc/heap/tiny/allocs:objects"},
		idxHeapLiveObjects:       {Name: "/gc/heap/objects:objects"},
		idxHeapGoal:              {Name: "/gc/heap/goal:bytes"},
		idxGCCyclesTotal:         {Name: "/gc/cycles/total:gc-cycles"},
		idxGCCyclesForced:        {Name: "/gc/cycles/forced:gc-cycles"},
	}
}

var memStatsSamplePool = sync.Pool{
	New: func() any {
		return newMemStatsSamples()
	},
}

func metricUint64(s metrics.Sample) uint64 {
	if s.Value.Kind() == metrics.KindUint64 {
		return s.Value.Uint64()
	}
	return 0
}

func readMemStatsFromMetrics(m *runtime.MemStats) {
	samples, ok := memStatsSamplePool.Get().(*memStatsSamples)
	if !ok {
		samples = newMemStatsSamples()
	}
	defer memStatsSamplePool.Put(samples)

	metrics.Read(samples[:])

	heapObjects := metricUint64(samples[idxHeapObjects])
	heapUnused := metricUint64(samples[idxHeapUnused])
	heapFree := metricUint64(samples[idxHeapFree])
	heapReleased := metricUint64(samples[idxHeapReleased])
	heapStacks := metricUint64(samples[idxHeapStacks])
	osStacks := metricUint64(samples[idxOSStacks])
	mspanInuse := metricUint64(samples[idxMSpanInuse])
	mspanFree := metricUint64(samples[idxMSpanFree])
	mcacheInuse := metricUint64(samples[idxMCacheInuse])
	mcacheFree := metricUint64(samples[idxMCacheFree])
	tinyAllocs := metricUint64(samples[idxHeapTinyAllocsObjects])

	heapInuse := heapObjects + heapUnused
	heapIdle := heapFree + heapReleased

	m.Alloc = heapObjects
	m.TotalAlloc = metricUint64(samples[idxHeapAllocsBytes])
	m.Sys = metricUint64(samples[idxTotalSys])
	m.Mallocs = metricUint64(samples[idxHeapAllocsObjects]) + tinyAllocs
	m.Frees = metricUint64(samples[idxHeapFreesObjects]) + tinyAllocs
	m.HeapAlloc = heapObjects
	m.HeapSys = heapInuse + heapIdle
	m.HeapIdle = heapIdle
	m.HeapInuse = heapInuse
	m.HeapReleased = heapReleased
	m.HeapObjects = metricUint64(samples[idxHeapLiveObjects])
	m.StackInuse = heapStacks
	m.StackSys = heapStacks + osStacks
	m.MSpanInuse = mspanInuse
	m.MSpanSys = mspanInuse + mspanFree
	m.MCacheInuse = mcacheInuse
	m.MCacheSys = mcacheInuse + mcacheFree
	m.BuckHashSys = metricUint64(samples[idxBuckHashSys])
	m.GCSys = metricUint64(samples[idxMetadataOther])
	m.OtherSys = metricUint64(samples[idxOtherSys])
	m.NextGC = metricUint64(samples[idxHeapGoal])
	m.NumGC = uint32(metricUint64(samples[idxGCCyclesTotal]))
	m.NumForcedGC = uint32(metricUint64(samples[idxGCCyclesForced]))
	m.EnableGC = true
}

// ReadMemStats returns the cached memory statistics populated via STW-free runtime/metrics.
// Pause history, LastGC, PauseTotalNs, GCCPUFraction, and BySize are left at zero values.
func ReadMemStats() (memStats *runtime.MemStats) {
	s := stats.Load()
	if s != nil {
		memStats = s
	} else {
		memStats = ForceReadMemStats()
	}
	failpoint.Inject("ReadMemStats", func(val failpoint.Value) {
		injectedSize := val.(int)
		cp := *memStats
		cp.HeapInuse += uint64(injectedSize)
		memStats = &cp
	})
	return
}

// ForceReadMemStats refreshes the cached memory statistics via STW-free runtime/metrics.
// Pause history, LastGC, PauseTotalNs, GCCPUFraction, and BySize are left at zero values.
func ForceReadMemStats() *runtime.MemStats {
	m := new(runtime.MemStats)
	readMemStatsFromMetrics(m)
	stats.Store(m)
	return m
}
