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

package cachetest

import (
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/stretchr/testify/require"
	"sync"
	"testing"
)

// TestRestartCachePublication keeps readers active while replacing a newer
// history with a lower version. They must always see a complete schema; the
// replacement must discard old V2 data and history without mutating old readers.
func TestRestartCachePublication(t *testing.T) {
	cache := infoschema.NewCache(nil, 16)
	old := infoschema.MockInfoSchemaWithSchemaVer(nil, 100)
	cache.Insert(old, 100)
	cache.InsertEmptySchemaVersion(99)
	oldData := cache.GetData()
	cache.SetDataCacheCapacity(4096)
	replacement := infoschema.NewCache(nil, 16)
	replacement.Insert(infoschema.MockInfoSchemaWithSchemaVer(nil, 2), 200)
	stop := make(chan struct{})
	var readers sync.WaitGroup
	for range 4 {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				current := cache.GetLatest()
				if current == nil {
					t.Error("publication exposed nil schema")
					return
				}
				ver := current.SchemaMetaVersion()
				if ver != 100 && ver != 2 {
					t.Errorf("incomplete schema: %d", ver)
					return
				}
				cache.GetAndResetRecentInfoSchemaTS(200)
			}
		}()
	}
	cache.ReplaceForRestart(replacement)
	close(stop)
	readers.Wait()
	require.Equal(t, int64(2), cache.GetLatest().SchemaMetaVersion())
	require.Equal(t, int64(100), old.SchemaMetaVersion())
	require.NotSame(t, oldData, cache.GetData())
	require.Equal(t, uint64(4096), cache.GetData().CacheCapacity())
	require.Nil(t, cache.GetByVersion(100))
	require.Empty(t, cache.GetEmptySchemaVersions())
}

// TestRestartPinnedLoaderCannotRestoreOldHistory simulates a loader finishing
// after publication: its schema and empty-version writes must stay in the old
// history, including when its version exceeds the imported cluster's version.
func TestRestartPinnedLoaderCannotRestoreOldHistory(t *testing.T) {
	cache := infoschema.NewCache(nil, 16)
	cache.Insert(infoschema.MockInfoSchemaWithSchemaVer(nil, 100), 100)
	pinned := cache.PinHistory()
	replacement := infoschema.NewCache(nil, 16)
	replacement.Insert(infoschema.MockInfoSchemaWithSchemaVer(nil, 2), 200)
	cache.ReplaceForRestart(replacement)
	pinned.Insert(infoschema.MockInfoSchemaWithSchemaVer(nil, 101), 150)
	pinned.InsertEmptySchemaVersion(102)
	require.Equal(t, int64(101), pinned.GetLatest().SchemaMetaVersion())
	require.Equal(t, int64(2), cache.GetLatest().SchemaMetaVersion())
	require.Nil(t, cache.GetByVersion(101))
	require.Empty(t, cache.GetEmptySchemaVersions())
	require.NotSame(t, pinned.GetData(), cache.GetData())
	// Long-lived consumers keep the original handle and must see the new history.
	require.Equal(t, int64(2), cache.PinHistory().GetLatest().SchemaMetaVersion())
}
