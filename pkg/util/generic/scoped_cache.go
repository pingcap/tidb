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

package generic

const defaultScopedCacheCap = 32

// SingleSlotCache is a zero-allocation, non-thread-safe 1-entry cache for
// session- or connection-local values whose key remains sticky across calls.
// Its zero value is ready to use.
type SingleSlotCache[K comparable, V any] struct {
	valid bool
	key   K
	val   V
}

// Get returns the cached value when key matches the currently stored entry.
func (c *SingleSlotCache[K, V]) Get(key K) (val V, ok bool) {
	if c.valid && c.key == key {
		return c.val, true
	}
	return val, false
}

// Put stores key and val as the active entry.
func (c *SingleSlotCache[K, V]) Put(key K, val V) {
	c.valid = true
	c.key = key
	c.val = val
}

// Reset clears the cached entry.
func (c *SingleSlotCache[K, V]) Reset() {
	var zeroK K
	var zeroV V
	c.valid = false
	c.key = zeroK
	c.val = zeroV
}

// ScopedCache is a lightweight, non-thread-safe cache keyed by (scope, key)
// for session- or connection-local hot paths where `scope` rarely changes
// (for example, the active (dbName, resourceGroup) pair) while `key` cycles
// among a small finite set of values (for example, SQL statement types within
// a transaction).
//
// When `scope` changes or the entry count reaches the capacity bound, existing
// entries are cleared in place via `clear()`, reusing map buckets without new
// heap allocations. Its zero value is ready to use with a 32-entry cap.
type ScopedCache[S comparable, K comparable, V any] struct {
	valid   bool
	scope   S
	entries map[K]V
	maxCap  int
}

// NewScopedCache returns a ScopedCache bounded to maxCap entries per scope.
func NewScopedCache[S comparable, K comparable, V any](maxCap int) ScopedCache[S, K, V] {
	return ScopedCache[S, K, V]{maxCap: maxCap}
}

// Get looks up key under scope without mutating the cache on a miss.
func (c *ScopedCache[S, K, V]) Get(scope S, key K) (val V, ok bool) {
	if !c.valid || c.scope != scope {
		return val, false
	}
	val, ok = c.entries[key]
	return val, ok
}

// Put stores key->val under scope, clearing stale entries in place when scope
// changes or when inserting a new key at the capacity bound.
func (c *ScopedCache[S, K, V]) Put(scope S, key K, val V) {
	limit := c.maxCap
	if limit <= 0 {
		limit = defaultScopedCacheCap
	}
	if !c.valid || c.scope != scope {
		c.valid = true
		c.scope = scope
		if c.entries == nil {
			c.entries = make(map[K]V, min(limit, 8))
		} else {
			clear(c.entries)
		}
	} else if len(c.entries) >= limit {
		if _, exists := c.entries[key]; !exists {
			clear(c.entries)
		}
	}
	c.entries[key] = val
}

// Reset invalidates the active scope and clears stored entries while keeping
// the allocated map storage for reuse.
func (c *ScopedCache[S, K, V]) Reset() {
	var zeroS S
	c.valid = false
	c.scope = zeroS
	if c.entries != nil {
		clear(c.entries)
	}
}
