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

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSingleSlotCache(t *testing.T) {
	var c SingleSlotCache[string, int]
	_, ok := c.Get("")
	require.False(t, ok)

	c.Put("", 7)
	v, ok := c.Get("")
	require.True(t, ok)
	require.Equal(t, 7, v)

	_, ok = c.Get("other")
	require.False(t, ok)

	c.Reset()
	_, ok = c.Get("")
	require.False(t, ok)
}

func TestScopedCache(t *testing.T) {
	type dbRG struct{ db, rg string }
	var c ScopedCache[dbRG, string, int]

	s1 := dbRG{db: "test", rg: "default"}
	_, ok := c.Get(s1, "Select")
	require.False(t, ok)

	// Mixed keys under the same scope coexist without evicting each other.
	c.Put(s1, "Begin", 1)
	c.Put(s1, "Select", 2)
	c.Put(s1, "Update", 3)
	c.Put(s1, "Commit", 4)

	for k, want := range map[string]int{"Begin": 1, "Select": 2, "Update": 3, "Commit": 4} {
		got, hit := c.Get(s1, k)
		require.True(t, hit)
		require.Equal(t, want, got)
	}

	// Scope change invalidates old entries cleanly.
	s2 := dbRG{db: "prod", rg: "default"}
	_, ok = c.Get(s2, "Select")
	require.False(t, ok)
	c.Put(s2, "Select", 20)
	got, ok := c.Get(s2, "Select")
	require.True(t, ok)
	require.Equal(t, 20, got)
	_, ok = c.Get(s2, "Update")
	require.False(t, ok)

	// Bounded capacity clears on overflow while allowing in-place updates at cap.
	bounded := NewScopedCache[string, int, int](2)
	bounded.Put("s", 1, 10)
	bounded.Put("s", 2, 20)
	bounded.Put("s", 2, 22) // update existing key at capacity
	got, ok = bounded.Get("s", 1)
	require.True(t, ok)
	require.Equal(t, 10, got)
	got, ok = bounded.Get("s", 2)
	require.True(t, ok)
	require.Equal(t, 22, got)

	bounded.Put("s", 3, 30) // overflow triggers clear + insert
	_, ok = bounded.Get("s", 1)
	require.False(t, ok)
	got, ok = bounded.Get("s", 3)
	require.True(t, ok)
	require.Equal(t, 30, got)

	bounded.Reset()
	_, ok = bounded.Get("s", 3)
	require.False(t, ok)
}
