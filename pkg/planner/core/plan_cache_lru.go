// Package core Copyright 2022 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package core

import (
	"container/list"
	"strings"
	"sync/atomic"

	"github.com/pingcap/errors"
	core_metrics "github.com/pingcap/tidb/pkg/planner/core/metrics"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/util/kvcache"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/pingcap/tidb/pkg/util/syncutil"
)

// planCacheEntry wraps Key and Value. It's the value of list.Element.
type planCacheEntry struct {
	PlanKey   string
	PlanValue kvcache.Value
}

// MemoryUsage return the memory usage of planCacheEntry
func (e *planCacheEntry) MemoryUsage() (sum int64) {
	if e == nil {
		return
	}

	return int64(len(e.PlanKey)) + e.PlanValue.(*PlanCacheValue).MemoryUsage()
}

// LRUPlanCache is a dedicated least recently used cache, Only used for plan cache.
type LRUPlanCache struct {
	capacity uint
	size     uint
	// buckets replace the map in general LRU
	buckets map[string][]*list.Element
	lruList *list.List
	// lock make cache thread safe
	lock syncutil.RWMutex
	// onEvict will be called if any eviction happened, only for test use now
	onEvict func(string, any)

	// 0 indicates no quota
	quota uint64
	guard float64

	memoryUsageTotal int64
	sctx             sessionctx.Context
	mutationEpoch    atomic.Uint64
}

// MutationEpoch returns a monotonically increasing counter bumped whenever
// entries are added, replaced, deleted, or evicted from the cache.
func (l *LRUPlanCache) MutationEpoch() uint64 {
	return l.mutationEpoch.Load()
}

// NewLRUPlanCache creates a PCLRUCache object, whose capacity is "capacity".
// NOTE: "capacity" should be a positive value.
func NewLRUPlanCache(capacity uint, guard float64, quota uint64, sctx sessionctx.Context, _ bool) *LRUPlanCache {
	if capacity < 1 {
		capacity = 100
		logutil.BgLogger().Info("capacity of LRU cache is less than 1, will use default value(100) init cache")
	}
	return &LRUPlanCache{
		capacity: capacity,
		size:     0,
		buckets:  make(map[string][]*list.Element, 1), //Generally one query has one plan
		lruList:  list.New(),
		quota:    quota,
		guard:    guard,
		sctx:     sctx,
	}
}

// Get tries to find the corresponding value according to the given key.
func (l *LRUPlanCache) Get(key string, paramTypes any) (value any, ok bool) {
	entry, ok := l.GetEntry(key, paramTypes)
	if !ok {
		return nil, false
	}
	return entry.PlanValue, true
}

// GetEntry returns the backing planCacheEntry for (key, paramTypes) so callers
// holding a fast-hit reference stop retaining the PlanCacheValue immediately
// when the entry is evicted, deleted, or flushed.
func (l *LRUPlanCache) GetEntry(key string, paramTypes any) (*planCacheEntry, bool) {
	l.lock.RLock()
	defer l.lock.RUnlock()

	bucket, bucketExist := l.buckets[key]
	if bucketExist {
		if element, exist := l.pickFromBucket(bucket, paramTypes); exist {
			l.lruList.MoveToFront(element)
			return element.Value.(*planCacheEntry), true
		}
	}
	return nil, false
}

// Put puts the (key, value) pair into the LRU Cache.
func (l *LRUPlanCache) Put(key string, value, paramTypes any) {
	l.lock.Lock()
	defer l.lock.Unlock()
	l.mutationEpoch.Add(1)

	bucket, bucketExist := l.buckets[key]
	if bucketExist {
		if element, exist := l.pickFromBucket(bucket, paramTypes); exist {
			entry := element.Value.(*planCacheEntry)
			l.updateInstanceMetric(&planCacheEntry{PlanKey: entry.PlanKey, PlanValue: value}, entry)
			entry.PlanValue = value
			l.lruList.MoveToFront(element)
			return
		}
	}

	ownedKey := strings.Clone(key)
	newCacheEntry := &planCacheEntry{
		PlanKey:   ownedKey,
		PlanValue: value,
	}
	element := l.lruList.PushFront(newCacheEntry)
	if bucketExist {
		l.buckets[ownedKey] = append(bucket, element)
	} else {
		l.buckets[ownedKey] = []*list.Element{element}
	}
	l.size++
	l.updateInstanceMetric(newCacheEntry, nil)
	if l.size > l.capacity {
		l.removeOldest()
	}
	l.memoryControl()
}

// Delete deletes the multi-values from the LRU Cache.
func (l *LRUPlanCache) Delete(key string) {
	l.lock.Lock()
	defer l.lock.Unlock()
	l.mutationEpoch.Add(1)

	bucket, bucketExist := l.buckets[key]
	if bucketExist {
		for _, element := range bucket {
			entry := element.Value.(*planCacheEntry)
			l.updateInstanceMetric(nil, entry)
			entry.PlanValue = nil
			l.lruList.Remove(element)
			l.size--
		}
		delete(l.buckets, key)
	}
}

// DeleteAll deletes all elements from the LRU Cache.
func (l *LRUPlanCache) DeleteAll() {
	if l == nil {
		return
	}
	l.lock.Lock()
	defer l.lock.Unlock()

	// update metrics
	if l.sctx.GetSessionVars().EnablePreparedPlanCacheMemoryMonitor {
		core_metrics.GetPlanCacheInstanceMemoryUsage(false).Sub(float64(l.memoryUsageTotal))
	}
	core_metrics.GetPlanCacheInstanceNumCounter(false).Sub(float64(l.size))

	// reset all fields and detach PlanValue references immediately so idle
	// statements holding entry handles do not pin evicted plans.
	l.mutationEpoch.Add(1)
	for e := l.lruList.Front(); e != nil; e = e.Next() {
		e.Value.(*planCacheEntry).PlanValue = nil
	}
	l.size = 0
	l.buckets = make(map[string][]*list.Element, 1)
	l.lruList = list.New()
	l.memoryUsageTotal = 0
}

// Size gets the current cache size.
func (l *LRUPlanCache) Size() int {
	l.lock.RLock()
	defer l.lock.RUnlock()

	return int(l.size)
}

// SetCapacity sets capacity of the cache.
func (l *LRUPlanCache) SetCapacity(capacity uint) error {
	l.lock.Lock()
	defer l.lock.Unlock()

	if capacity < 1 {
		return errors.New("capacity of LRU cache should be at least 1")
	}
	l.capacity = capacity
	if l.size > l.capacity {
		l.mutationEpoch.Add(1)
	}
	for l.size > l.capacity {
		l.removeOldest()
	}
	return nil
}

// MemoryUsage return the memory usage of LRUPlanCache
func (l *LRUPlanCache) MemoryUsage() (sum int64) {
	if l == nil {
		return
	}
	l.lock.RLock()
	defer l.lock.RUnlock()
	return l.memoryUsageTotal
}

// Close do some clean work for LRUPlanCache when close the session
func (l *LRUPlanCache) Close() {
	l.DeleteAll()
}

// removeOldest removes the oldest element from the cache.
func (l *LRUPlanCache) removeOldest() {
	lru := l.lruList.Back()
	if lru == nil {
		return
	}
	entry := lru.Value.(*planCacheEntry)
	if l.onEvict != nil {
		l.onEvict(entry.PlanKey, entry.PlanValue)
	}

	l.updateInstanceMetric(nil, entry)
	entry.PlanValue = nil
	l.lruList.Remove(lru)
	l.removeFromBucket(lru)
	l.size--
}

// removeFromBucket remove element from bucket
func (l *LRUPlanCache) removeFromBucket(element *list.Element) {
	hash := element.Value.(*planCacheEntry).PlanKey
	bucket := l.buckets[hash]
	for i, el := range bucket {
		if el == element {
			last := len(bucket) - 1
			bucket[i] = bucket[last]
			bucket[last] = nil
			bucket = bucket[:last]
			break
		}
	}
	if len(bucket) == 0 {
		delete(l.buckets, hash)
	} else {
		l.buckets[hash] = bucket
	}
}

// memoryControl control the memory by quota and guard
func (l *LRUPlanCache) memoryControl() {
	if l.quota == 0 || l.guard == 0 {
		return
	}

	memUsed, _ := memory.InstanceMemUsed()
	for memUsed > uint64(float64(l.quota)*(1.0-l.guard)) && l.size > 0 {
		l.removeOldest()
		memUsed, _ = memory.InstanceMemUsed()
	}
}

// PickPlanFromBucket pick one plan from bucket
func (*LRUPlanCache) pickFromBucket(bucket []*list.Element, paramTypes any) (*list.Element, bool) {
	for _, k := range bucket {
		if k.Value.(*planCacheEntry).PlanValue.(*PlanCacheValue).matchesParamTypes(paramTypes) {
			return k, true
		}
	}
	return nil, false
}

// updateInstanceMetric update the memory usage and plan num for show in grafana
func (l *LRUPlanCache) updateInstanceMetric(in, out *planCacheEntry) {
	updateInstancePlanNum(in, out)
	if l == nil || !l.sctx.GetSessionVars().EnablePreparedPlanCacheMemoryMonitor {
		return
	}

	if in != nil && out != nil { // replace plan
		core_metrics.GetPlanCacheInstanceMemoryUsage(false).Sub(float64(out.MemoryUsage()))
		core_metrics.GetPlanCacheInstanceMemoryUsage(false).Add(float64(in.MemoryUsage()))
		l.memoryUsageTotal += in.MemoryUsage() - out.MemoryUsage()
	} else if in != nil { // put plan
		core_metrics.GetPlanCacheInstanceMemoryUsage(false).Add(float64(in.MemoryUsage()))
		l.memoryUsageTotal += in.MemoryUsage()
	} else { // delete plan
		core_metrics.GetPlanCacheInstanceMemoryUsage(false).Sub(float64(out.MemoryUsage()))
		l.memoryUsageTotal -= out.MemoryUsage()
	}
}

// updateInstancePlanNum update the plan num
func updateInstancePlanNum(in, out *planCacheEntry) {
	if in != nil && out != nil { // replace plan
		return
	} else if in != nil { // put plan
		core_metrics.GetPlanCacheInstanceNumCounter(false).Add(1)
	} else { // delete plan
		core_metrics.GetPlanCacheInstanceNumCounter(false).Sub(1)
	}
}
