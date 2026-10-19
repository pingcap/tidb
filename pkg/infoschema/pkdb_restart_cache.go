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

package infoschema

import (
	"sync"
	"sync/atomic"
)

// InfoCache is a stable handle to the current schema history. Long-lived consumers
// keep this handle, while schema loaders pin a history across storage and SQL calls.
type InfoCache struct {
	publishMu sync.Mutex
	history   atomic.Pointer[infoCacheHistory]
}

// PinHistory returns a handle fixed to the current history. A loader must use this
// handle for its entire operation so publication cannot redirect its late writes
// into a different cluster's history. No lock is held across nested internal SQL.
func (c *InfoCache) PinHistory() *InfoCache {
	pinned := &InfoCache{}
	pinned.history.Store(c.history.Load())
	return pinned
}

// GetData returns the V2 data belonging to this handle's current history.
// Schema loaders must pin the history before retrieving or modifying its data.
func (c *InfoCache) GetData() *Data {
	return c.history.Load().data
}

// SetDataCacheCapacity changes the active V2 capacity, serialized with publication.
func (c *InfoCache) SetDataCacheCapacity(size uint64) {
	c.publishMu.Lock()
	defer c.publishMu.Unlock()
	c.history.Load().data.SetCacheCapacity(size)
}

// ReplaceForRestart publishes a fully loaded private history. Existing loaders
// and readers retain their old history; their late writes cannot affect the new
// one. The caller must stop using replacement after this call.
func (c *InfoCache) ReplaceForRestart(replacement *InfoCache) {
	c.publishMu.Lock()
	defer c.publishMu.Unlock()
	old := c.history.Load()
	old.mu.RLock()
	capacity := cap(old.cache)
	old.mu.RUnlock()
	replacement.ReSize(max(1, capacity))
	history := replacement.history.Load()
	history.data.SetCacheCapacity(old.data.CacheCapacity())
	c.history.Store(history)
}
