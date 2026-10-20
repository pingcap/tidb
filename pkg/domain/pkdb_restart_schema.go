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

package domain

import (
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
)

// ResetInfoSchemaForRestart reloads schema after physical replication replaces
// the underlying metadata. Existing readers retain a non-nil schema while the
// replacement is built; version numbers and V2 table caches are never reused
// across the two independent cluster histories.
func (do *Domain) ResetInfoSchemaForRestart() error {
	do.m.Lock()
	defer do.m.Unlock()
	cache := infoschema.NewCache(do, max(1, int(variable.SchemaVersionCacheLimit.Load())))
	cache.SetDataCacheCapacity(do.infoCache.GetData().CacheCapacity())
	if err := do.reloadWithCache(cache); err != nil {
		return err
	}
	// Loaders pin their history, so publishing does not wait for internal SQL
	// or allow an older loader to insert into the replacement history.
	do.infoCache.ReplaceForRestart(cache)
	// A process restart would discard sessions and their prepared plans, whose
	// version/table IDs can also collide with the imported cluster's history.
	if do.info != nil {
		if manager := do.info.GetSessionManager(); manager != nil {
			manager.KillAllConnections()
		}
	}
	return nil
}
