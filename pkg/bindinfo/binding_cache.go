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

package bindinfo

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dgraph-io/ristretto"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/intest"
	"go.uber.org/zap"
)

const (
	// gcRetentionLease is the number of leases that deleted binding tombstones are
	// retained in mysql.bind_info before GCBinding physically removes them.
	gcRetentionLease = 10
	// fullLoadLagLease is the sync-lag threshold (in leases) beyond which an
	// incremental LoadFromStorageToCache automatically promotes to a full load.
	// Using half of gcRetentionLease (15s for the default 3s Lease) stays well
	// above the 1*Lease sync period while still leaving a 15s margin (> 10s
	// timeLagTolerance) before any tombstone created after the previous sync can
	// be garbage-collected.
	fullLoadLagLease = gcRetentionLease / 2
)

var bindingCacheTestKey = struct{}{}

// BindingCacheUpdater maintains the binding cache and provide update APIs.
type BindingCacheUpdater interface {
	BindingCache

	// LoadFromStorageToCache loads global bindings from storage to the memory cache.
	LoadFromStorageToCache(fullLoad, fromRemote bool) (err error)

	// UpdateBindingUsageInfoToStorage is to update the binding usage info into storage
	UpdateBindingUsageInfoToStorage() error

	// LastUpdateTime returns the last update time.
	LastUpdateTime() types.Time
}

type bindingCacheUpdater struct {
	BindingCache

	mu    sync.Mutex // serialize reloads, including their deferred removals
	sPool util.DestroyableSessionPool

	// lastUpdateTime records the maximum update_time among loaded binding rows.
	// This value is used to avoid reloading older bindings from storage.
	lastUpdateTime atomic.Value

	// lastSyncStart records the monotonic start time of the last successful
	// LoadFromStorageToCache call (captured before querying storage).
	lastSyncStart time.Time

	// lastFullLoadEnd records the monotonic completion time of the last
	// successful full load, used as a cooldown to prevent a slow full load from
	// immediately re-triggering another full load on the next incremental tick.
	lastFullLoadEnd time.Time

	// pendingFullLoad records a lag-triggered full load that was deferred by the
	// full-load cooldown so it still runs once the cooldown expires even if
	// subsequent incremental polls keep advancing lastSyncStart.
	pendingFullLoad bool

	nowFunc func() time.Time
}

func (u *bindingCacheUpdater) now() time.Time {
	if u.nowFunc != nil {
		return u.nowFunc()
	}
	return time.Now()
}

// LoadFromStorageToCache loads bindings from the storage into the cache.
func (u *bindingCacheUpdater) LoadFromStorageToCache(fullLoad, fromRemote bool) (err error) {
	u.mu.Lock()
	defer u.mu.Unlock()

	cacheSizeChange := false
	latestCacheSize := vardef.MemQuotaBindingCache.Load()
	if u.GetMemCapacity() != latestCacheSize {
		cacheSizeChange = true
		u.SetMemCapacity(latestCacheSize)
	}

	syncStart := u.now()
	if !fullLoad && Lease > 0 {
		threshold := fullLoadLagLease * Lease
		lagged := !u.lastSyncStart.IsZero() && syncStart.Sub(u.lastSyncStart) >= threshold
		if lagged || u.pendingFullLoad {
			if u.lastFullLoadEnd.IsZero() || syncStart.Sub(u.lastFullLoadEnd) >= threshold {
				fullLoad = true
				if u.pendingFullLoad {
					bindingLogger().Info("running deferred full binding load after cooldown",
						zap.Duration("sinceLastFullLoad", syncStart.Sub(u.lastFullLoadEnd)),
						zap.Duration("threshold", threshold))
				} else {
					bindingLogger().Info("binding sync lagged beyond GC safety window, promoting to full load",
						zap.Duration("elapsed", syncStart.Sub(u.lastSyncStart)),
						zap.Duration("threshold", threshold))
				}
			} else if !u.pendingFullLoad {
				u.pendingFullLoad = true
				bindingLogger().Warn("binding sync lagged after recent full load, deferring full-load promotion during cooldown",
					zap.Duration("elapsed", syncStart.Sub(u.lastSyncStart)),
					zap.Duration("sinceLastFullLoad", syncStart.Sub(u.lastFullLoadEnd)),
					zap.Duration("threshold", threshold))
			}
		}
	}

	hasNewBinding := false
	defer func(begin time.Time) {
		if fullLoad || cacheSizeChange || hasNewBinding {
			bindingLogger().Info("load bindings", zap.Bool("fullLoad", fullLoad), zap.Bool("fromRemote", fromRemote),
				zap.Bool("cacheSizeChange", cacheSizeChange), zap.Bool("hasNewBinding", hasNewBinding),
				zap.Int64("cacheCapacity", u.GetMemCapacity()), zap.Int64("cacheUsage", u.GetMemUsage()),
				zap.Int64("cachedBindingNum", int64(u.Size())), zap.Duration("duration", time.Since(begin)), zap.Error(err))
		}
	}(time.Now())

	lastUpdateTime := u.lastUpdateTime.Load().(types.Time)
	isFullLoad := fullLoad || lastUpdateTime.IsZero()
	var timeCondition string
	if isFullLoad { // avoid "update_time>'0000-00-00 00:00:00'", which is invalid
		lastUpdateTime = types.ZeroTimestamp
		timeCondition = ""
	} else {
		// If multiple TiDBs are creating bindings simultaneously and their time are not synchronized,
		// some bindings' update_time may be earlier than the lastUpdateTime of this TiDB.
		// timeLagToleranceSec is used to tolerate the time lag between different TiDBs.
		// See #64250 for more details.
		// It's safe to load duplicated bindings, because we'll deduplicate them in `pickCachedBinding`.
		// TODO: use PD TSO to avoid time synchronization issue thoroughly.
		const timeLagTolerance = 10 * time.Second
		lastUpdateTimeGo, err := lastUpdateTime.GoTime(time.Local)
		if err != nil {
			return err
		}
		updateTimeBoundary := types.NewTime(types.FromGoTime(lastUpdateTimeGo.Add(-timeLagTolerance)),
			lastUpdateTime.Type(), lastUpdateTime.Fsp())
		timeCondition = fmt.Sprintf("USE INDEX (time_index) WHERE update_time>'%s'", updateTimeBoundary.String())
	}
	condition := fmt.Sprintf(`%s ORDER BY update_time, create_time`, timeCondition)
	bindings, skippedMaxTime, err := readBindingsFromStorageWithSkipped(u.sPool, nil, condition)
	if err != nil {
		return err
	}

	for _, binding := range bindings {
		// Update lastUpdateTime to the newest one.
		// Even if this one is an invalid bind.
		if binding.UpdateTime.Compare(lastUpdateTime) > 0 {
			lastUpdateTime = binding.UpdateTime
			hasNewBinding = true
		}
	}
	err = u.applyBindings(bindings, isFullLoad, skippedMaxTime)

	// update last-update-time, last-sync-start, and metrics
	u.lastUpdateTime.Store(lastUpdateTime)
	u.lastSyncStart = syncStart
	if isFullLoad {
		u.lastFullLoadEnd = u.now()
		u.pendingFullLoad = false
	}
	metrics.BindingCacheMemUsage.Set(float64(u.GetMemUsage()))
	metrics.BindingCacheMemLimit.Set(float64(u.GetMemCapacity()))
	metrics.BindingCacheNumBindings.Set(float64(len(u.GetAllBindings())))
	return nil
}

func isSameBinding(a, b *Binding) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return a.OriginalSQL == b.OriginalSQL &&
		a.Db == b.Db &&
		a.BindSQL == b.BindSQL &&
		a.Status == b.Status &&
		a.CreateTime.Compare(b.CreateTime) == 0 &&
		a.UpdateTime.Compare(b.UpdateTime) == 0 &&
		a.Source == b.Source &&
		a.Charset == b.Charset &&
		a.Collation == b.Collation &&
		a.SQLDigest == b.SQLDigest &&
		a.PlanDigest == b.PlanDigest &&
		a.ID == b.ID &&
		(a.Hint != nil) == (b.Hint != nil) &&
		len(a.TableNames) == len(b.TableNames)
}

// applyBindings resolves each digest's ordered history before publishing changes.
// In particular, a historical deletion must not remove a later recreation.
// When fullLoad is true, bindings represents a full storage snapshot, so any
// cached digest absent from storage (e.g. after GC) or resolved to deleted is evicted,
// except digests present in skippedMaxTime whose live storage row failed hint preparation.
func (u *bindingCacheUpdater) applyBindings(bindings []*Binding, fullLoad bool, skippedMaxTime map[string]types.Time) (err error) {
	type update struct {
		binding       *Binding
		maxUpdateTime types.Time
		insertion     int
		needsRemoval  bool
		skip          bool
	}
	selected := make(map[string]update, len(bindings))
	digests := make([]string, 0, len(bindings))
	var removedCandidates []string
	for _, binding := range bindings {
		current, seen := selected[binding.SQLDigest]
		if !seen && !fullLoad {
			current.binding = u.GetBinding(binding.SQLDigest)
		}
		if !seen || binding.UpdateTime.Compare(current.maxUpdateTime) > 0 {
			current.maxUpdateTime = binding.UpdateTime
		}
		next := pickCachedBinding(current.binding, binding)
		if next == nil {
			// A recreation must reinsert the digest after candidates inserted
			// in the meantime, preserving equal-specificity fuzzy binding order.
			if !current.needsRemoval {
				removedCandidates = append(removedCandidates, binding.SQLDigest)
				current.needsRemoval = true
			}
		} else if !seen || current.binding == nil {
			current.insertion = len(digests)
			digests = append(digests, binding.SQLDigest)
		}
		current.binding = next
		selected[binding.SQLDigest] = current
	}

	shouldSkipDueToFailedPrep := func(digest string, current update) bool {
		skipTime, skipped := skippedMaxTime[digest]
		if !skipped || skipTime.Compare(current.maxUpdateTime) < 0 {
			return false
		}
		// A live storage row at least as new as the latest prepared row failed
		// hint preparation. Keep any existing cached binding untouched instead of
		// evicting it on an older deletion or downgrading it to an older prepared
		// row, while still allowing an uncached digest to load a prepared row.
		return current.binding == nil || u.GetBinding(digest) != nil
	}

	removed := make([]string, 0, len(removedCandidates))
	for _, digest := range removedCandidates {
		current := selected[digest]
		if shouldSkipDueToFailedPrep(digest, current) {
			current.skip = true
			selected[digest] = current
			continue
		}
		if fullLoad && current.binding != nil && isSameBinding(u.GetBinding(digest), current.binding) {
			// Cached binding already matches the latest storage version; keep it
			// in place to preserve UsageInfo and avoid a lookup gap.
			current.skip = true
			selected[digest] = current
			continue
		}
		removed = append(removed, digest)
	}
	if fullLoad {
		for _, digest := range u.GetAllDigests() {
			if _, seen := selected[digest]; !seen {
				if _, skipped := skippedMaxTime[digest]; !skipped {
					removed = append(removed, digest)
				}
			}
		}
	}

	// Free obsolete entries before admitting replacements under a tight quota.
	if len(removed) > 0 {
		u.RemoveBinding(removed...)
	}
	for i, digest := range digests {
		current := selected[digest]
		if current.binding == nil || current.insertion != i || current.skip {
			continue
		}
		if shouldSkipDueToFailedPrep(digest, current) {
			continue
		}
		if fullLoad && !current.needsRemoval && isSameBinding(u.GetBinding(digest), current.binding) {
			// Unchanged binding is already in cache; keep it in place to preserve
			// UsageInfo and avoid unnecessary re-parsing.
			continue
		}
		if err = u.SetBinding(digest, current.binding); err != nil {
			bindingLogger().Warn("BindingHandle.Update", zap.Error(err))
		}
	}
	return err
}

// UpdateBindingUsageInfoToStorage is to update the binding usage info into storage
func (u *bindingCacheUpdater) UpdateBindingUsageInfoToStorage() error {
	defer func() {
		if r := recover(); r != nil {
			bindingLogger().Warn("panic when update usage info for binding", zap.Any("recover", r))
		}
	}()
	if !vardef.EnableBindingUsage.Load() {
		return nil
	}
	bindings := u.GetAllBindings()
	return updateBindingUsageInfoToStorage(u.sPool, bindings)
}

// LastUpdateTime returns the last update time.
func (u *bindingCacheUpdater) LastUpdateTime() types.Time {
	return u.lastUpdateTime.Load().(types.Time)
}

// NewBindingCacheUpdater creates a new BindingCacheUpdater.
func NewBindingCacheUpdater(sPool util.DestroyableSessionPool) BindingCacheUpdater {
	u := new(bindingCacheUpdater)
	u.lastUpdateTime.Store(types.ZeroTimestamp)
	u.sPool = sPool
	u.BindingCache = newBindingCache(context.Background(), vardef.MemQuotaBindingCache.Load())
	return u
}

// digestBiMap represents a bidirectional map between noDBDigest and sqlDigest, used to support cross-db binding.
// One noDBDigest can map to multiple sqlDigests, but one sqlDigest can only map to one noDBDigest.
type digestBiMap interface {
	// Add adds a pair of noDBDigest and sqlDigest.
	// noDBDigest is the digest calculated after eliminating all DB names, e.g. `select * from test.t` -> `select * from t` -> noDBDigest.
	// sqlDigest is the digest where all DB names are kept, e.g. `select * from test.t` -> exactDigest.
	Add(noDBDigest, sqlDigest string)

	// Del deletes the specified sqlDigests, copying each affected bucket at most once.
	Del(sqlDigests ...string)

	// All returns all the sqlDigests.
	All() (sqlDigests []string)

	// NoDBDigest2SQLDigest returns a read-only snapshot of the sqlDigests for noDBDigest.
	NoDBDigest2SQLDigest(noDBDigest string) []string

	// SQLDigest2NoDBDigest converts sqlDigest to noDBDigest.
	SQLDigest2NoDBDigest(sqlDigest string) string
}

type digestBiMapImpl struct {
	mu sync.RWMutex
	// Published elements are immutable so lookups can iterate their snapshots
	// after releasing mu. Appends preserve the existing prefix; deletions copy
	// the slice to avoid changing elements visible to earlier snapshots.
	noDBDigest2SQLDigest map[string][]string // noDBDigest --> sqlDigests
	sqlDigest2noDBDigest map[string]string   // sqlDigest --> noDBDigest
}

func newDigestBiMap() digestBiMap {
	return &digestBiMapImpl{
		noDBDigest2SQLDigest: make(map[string][]string),
		sqlDigest2noDBDigest: make(map[string]string),
	}
}

// Add adds a pair of noDBDigest and sqlDigest.
// noDBDigest is the digest calculated after eliminating all DB names, e.g. `select * from test.t` -> `select * from t` -> noDBDigest.
// sqlDigest is the digest where all DB names are kept, e.g. `select * from test.t` -> exactDigest.
func (b *digestBiMapImpl) Add(noDBDigest, sqlDigest string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, exists := b.sqlDigest2noDBDigest[sqlDigest]; exists {
		return
	}
	b.noDBDigest2SQLDigest[noDBDigest] = append(b.noDBDigest2SQLDigest[noDBDigest], sqlDigest)
	b.sqlDigest2noDBDigest[sqlDigest] = noDBDigest
}

// Del deletes the specified sqlDigests, copying each affected bucket at most once.
func (b *digestBiMapImpl) Del(sqlDigests ...string) {
	if len(sqlDigests) == 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	removedCounts := make(map[string]int)
	for _, sqlDigest := range sqlDigests {
		if noDBDigest, ok := b.sqlDigest2noDBDigest[sqlDigest]; ok {
			delete(b.sqlDigest2noDBDigest, sqlDigest)
			removedCounts[noDBDigest]++
		}
	}
	for noDBDigest, removedCount := range removedCounts {
		digestList := b.noDBDigest2SQLDigest[noDBDigest]
		if removedCount == len(digestList) {
			delete(b.noDBDigest2SQLDigest, noDBDigest)
			continue
		}
		// Publish a new slice to preserve snapshots held by ongoing lookups.
		remaining := make([]string, 0, len(digestList)-removedCount)
		for _, digest := range digestList {
			if _, ok := b.sqlDigest2noDBDigest[digest]; ok {
				remaining = append(remaining, digest)
			}
		}
		b.noDBDigest2SQLDigest[noDBDigest] = remaining
	}
}

// All returns all the sqlDigests.
func (b *digestBiMapImpl) All() []string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	sqlDigests := make([]string, 0, len(b.sqlDigest2noDBDigest))
	for sqlDigest := range b.sqlDigest2noDBDigest {
		sqlDigests = append(sqlDigests, sqlDigest)
	}
	return sqlDigests
}

// NoDBDigest2SQLDigest returns a read-only snapshot of the sqlDigests for noDBDigest.
func (b *digestBiMapImpl) NoDBDigest2SQLDigest(noDBDigest string) []string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.noDBDigest2SQLDigest[noDBDigest]
}

// SQLDigest2NoDBDigest converts sqlDigest to noDBDigest.
func (b *digestBiMapImpl) SQLDigest2NoDBDigest(sqlDigest string) string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.sqlDigest2noDBDigest[sqlDigest]
}

// BindingCache is the interface for the cache of the SQL plan bindings.
type BindingCache interface {
	// MatchingBinding supports cross-db matching on bindings.
	MatchingBinding(sctx sessionctx.Context, noDBDigest string, tableNames []*ast.TableName) (binding *Binding, isMatched bool)
	// GetBinding gets the binding for the specified sqlDigest.
	GetBinding(sqlDigest string) *Binding
	// GetAllBindings gets all the bindings in the cache.
	GetAllBindings() []*Binding
	// GetAllDigests gets all SQL digests tracked by the cache.
	GetAllDigests() []string
	// SetBinding sets the binding for the specified sqlDigest.
	SetBinding(sqlDigest string, binding *Binding) (err error)
	// RemoveBinding removes the bindings for the specified sqlDigests.
	RemoveBinding(sqlDigests ...string)
	// SetMemCapacity sets the memory capacity for the cache.
	SetMemCapacity(capacity int64)
	// GetMemUsage gets the memory usage of the cache.
	GetMemUsage() int64
	// GetMemCapacity gets the memory capacity of the cache.
	GetMemCapacity() int64
	// Size returns the number of items in the cache.
	Size() int
	// Close closes the cache.
	Close()
}

// bindingCache uses the LRU cache to store the bindings.
// The key of the LRU cache is original sql, the value is a slice of Bindings.
// Note: The bindingCache should be accessed with lock.
type bindingCache struct {
	digestBiMap digestBiMap      // mapping between noDBDigest and sqlDigest, used to support cross-db binding.
	cache       *ristretto.Cache // the underlying cache to store the bindings.
	closed      *atomic.Bool
}

func newBindingCache(ctx context.Context, maxCost int64) BindingCache {
	closed := new(atomic.Bool)
	closed.Store(false)

	rejectOrEvict := func(item *ristretto.Item) {
		if closed.Load() { // avoid unnecessary log when exiting
			return
		}
		binding := item.Value.(*Binding)
		if intest.InTest && ctx != nil && ctx.Value(bindingCacheTestKey) != nil {
			callback := ctx.Value(bindingCacheTestKey).(func(binding *Binding))
			callback(binding)
		}
		bindingLogger().Warn("binding cache memory limit reached, evict or reject binding",
			zap.String("sqlDigest", binding.SQLDigest), zap.String("bindSQL", binding.BindSQL))
	}

	cache, _ := ristretto.NewCache(&ristretto.Config{
		NumCounters: 1e6,
		MaxCost:     maxCost,
		BufferItems: 64,
		Cost: func(value any) int64 {
			return int64(value.(*Binding).size())
		},
		Metrics:            true,
		IgnoreInternalCost: true,
		OnEvict:            rejectOrEvict,
		OnReject:           rejectOrEvict,
	})
	c := bindingCache{
		cache:       cache,
		digestBiMap: newDigestBiMap(),
		closed:      closed,
	}
	return &c
}

func (c *bindingCache) MatchingBinding(sctx sessionctx.Context, noDBDigest string, tableNames []*ast.TableName) (matchedBinding *Binding, isMatched bool) {
	if c.Size() == 0 {
		return
	}
	possibleBindings := make([]*Binding, 0, 2)
	for _, sqlDigest := range c.digestBiMap.NoDBDigest2SQLDigest(noDBDigest) {
		binding := c.GetBinding(sqlDigest)
		if binding != nil {
			possibleBindings = append(possibleBindings, binding)
		}
		// TODO: handle cache miss safely.
	}
	matchedBinding, isMatched = crossDBMatchBindings(sctx, tableNames, possibleBindings)
	return
}

// GetBinding gets the Bindings from the cache.
// The return value is not read-only, but it shouldn't be changed in the caller functions.
// The function is thread-safe.
func (c *bindingCache) GetBinding(sqlDigest string) *Binding {
	v, ok := c.cache.Get(sqlDigest)
	if !ok {
		return nil
	}
	return v.(*Binding)
}

// GetAllBindings return all the bindings from the bindingCache.
// The return value is not read-only, but it shouldn't be changed in the caller functions.
// The function is thread-safe.
func (c *bindingCache) GetAllBindings() []*Binding {
	sqlDigests := c.digestBiMap.All()
	bindings := make([]*Binding, 0, len(sqlDigests))
	for _, sqlDigest := range sqlDigests {
		binding := c.GetBinding(sqlDigest)
		if binding == nil {
			continue // maybe evicted
		}
		bindings = append(bindings, binding)
	}
	return bindings
}

// GetAllDigests returns all SQL digests tracked by the cache.
// The function is thread-safe.
func (c *bindingCache) GetAllDigests() []string {
	return c.digestBiMap.All()
}

// SetBinding sets the Bindings to the cache.
// The function is thread-safe.
func (c *bindingCache) SetBinding(sqlDigest string, binding *Binding) (err error) {
	p := parser.New()
	stmt, err := p.ParseOneStmt(binding.BindSQL, binding.Charset, binding.Collation)
	if err != nil {
		return err
	}
	_, noDBDigest := NormalizeStmtForBinding(stmt, "", true)
	c.digestBiMap.Add(noDBDigest, sqlDigest)
	// NOTE: due to LRU eviction, the underlying BindingCache state might be inconsistent with digestBiMap,
	// but it's acceptable, the optimizer will load the binding when cache-miss.
	// NOTE: the Set might fail if the operation is too frequent, but binding update is a low-frequently operation, so
	// this risk seems acceptable.
	// TODO: handle the Set failure more gracefully.
	c.cache.Set(sqlDigest, binding, 0)
	c.cache.Wait()
	return
}

// RemoveBinding removes the bindings for the specified sqlDigests.
// The function is thread-safe.
func (c *bindingCache) RemoveBinding(sqlDigests ...string) {
	if len(sqlDigests) == 0 {
		return
	}
	c.digestBiMap.Del(sqlDigests...)
	for _, sqlDigest := range sqlDigests {
		c.cache.Del(sqlDigest)
	}
	c.cache.Wait()
}

// SetMemCapacity sets the memory capacity for the cache.
// The function is thread-safe.
func (c *bindingCache) SetMemCapacity(capacity int64) {
	c.cache.UpdateMaxCost(capacity)
}

// GetMemUsage get the memory Usage for the cache.
// The function is thread-safe.
func (c *bindingCache) GetMemUsage() int64 {
	return int64(c.cache.Metrics.CostAdded() - c.cache.Metrics.CostEvicted())
}

// GetMemCapacity get the memory capacity for the cache.
// The function is thread-safe.
func (c *bindingCache) GetMemCapacity() int64 {
	return c.cache.MaxCost()
}

func (c *bindingCache) Size() int {
	return int(c.cache.Metrics.KeysAdded() - c.cache.Metrics.KeysEvicted())
}

// Close closes the cache.
func (c *bindingCache) Close() {
	c.closed.Store(true)
	c.cache.Close()
	c.cache.Wait()
}
