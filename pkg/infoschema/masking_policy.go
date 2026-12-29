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
	"context"
	"sort"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

// MaskingPolicyByName returns masking policy metadata by policy name with delayed loading.
// Note: Policy name is only unique per table, not globally. Ambiguous names return no policy. For precise lookup, use MaskingPolicyByTableColumn.
func (is *infoSchema) MaskingPolicyByName(ctx context.Context, name ast.CIStr) (*model.MaskingPolicyInfo, bool, error) {
	if err := is.loadMaskingPoliciesIfNeeded(ctx); err != nil {
		return nil, false, err
	}

	is.maskingPolicyMutex.RLock()
	defer is.maskingPolicyMutex.RUnlock()
	var found *model.MaskingPolicyInfo
	for _, colMap := range is.maskingPolicyTableColumnMap {
		for _, policy := range colMap {
			if policy.Name.L == name.L {
				if found != nil {
					return nil, false, nil
				}
				found = policy
			}
		}
	}
	return found, found != nil, nil
}

// MaskingPolicyByTableColumn returns masking policy metadata by table and column IDs with delayed loading.
func (is *infoSchema) MaskingPolicyByTableColumn(ctx context.Context, tableID, columnID int64) (*model.MaskingPolicyInfo, bool, error) {
	if err := is.loadMaskingPoliciesIfNeeded(ctx); err != nil {
		return nil, false, err
	}

	is.maskingPolicyMutex.RLock()
	defer is.maskingPolicyMutex.RUnlock()

	if is.maskingPolicyTableColumnMap == nil {
		return nil, false, nil
	}

	colMap, ok := is.maskingPolicyTableColumnMap[tableID]
	if !ok {
		return nil, false, nil
	}

	policy, ok := colMap[columnID]
	return policy, ok, nil
}

// AllMaskingPolicies returns all masking policies in a stable order with delayed loading.
func (is *infoSchema) AllMaskingPolicies(ctx context.Context) ([]*model.MaskingPolicyInfo, error) {
	if err := is.loadMaskingPoliciesIfNeeded(ctx); err != nil {
		return nil, err
	}

	is.maskingPolicyMutex.RLock()
	defer is.maskingPolicyMutex.RUnlock()

	policies := make([]*model.MaskingPolicyInfo, 0)
	for _, colMap := range is.maskingPolicyTableColumnMap {
		for _, policy := range colMap {
			policies = append(policies, policy)
		}
	}
	sortMaskingPolicies(policies)
	return policies, nil
}

// EnabledMaskingPolicyTableIDs returns the logical table IDs with enabled masking policies.
func EnabledMaskingPolicyTableIDs(ctx context.Context, is InfoSchema) (map[int64]struct{}, error) {
	if ext, ok := is.(*SessionExtendedInfoSchema); ok {
		maskedTables, err := EnabledMaskingPolicyTableIDs(ctx, ext.InfoSchema)
		if err != nil {
			return nil, err
		}
		for tableID, src := range ext.mdlPolicySchemas {
			delete(maskedTables, src.oldID)
			delete(maskedTables, tableID)
		}
		for tableID, src := range ext.mdlPolicySchemas {
			enabled, err := HasEnabledMaskingPolicy(ctx, src.schema, tableID)
			if err != nil {
				return nil, err
			}
			if enabled {
				maskedTables[tableID] = struct{}{}
			}
		}
		return maskedTables, nil
	}
	base := is.base()
	if err := base.loadMaskingPoliciesIfNeeded(ctx); err != nil {
		return nil, err
	}
	base.maskingPolicyMutex.RLock()
	defer base.maskingPolicyMutex.RUnlock()

	maskedTables := make(map[int64]struct{})
	for tableID, policies := range base.maskingPolicyTableColumnMap {
		if hasEnabledMaskingPolicy(policies) {
			maskedTables[tableID] = struct{}{}
		}
	}
	return maskedTables, nil
}

// HasEnabledMaskingPolicy reports whether the logical table has an enabled masking policy.
func HasEnabledMaskingPolicy(ctx context.Context, is InfoSchema, tableID int64) (bool, error) {
	if ext, ok := is.(*SessionExtendedInfoSchema); ok {
		if src, ok := ext.mdlPolicySchemas[tableID]; ok {
			return HasEnabledMaskingPolicy(ctx, src.schema, tableID)
		}
		return HasEnabledMaskingPolicy(ctx, ext.InfoSchema, tableID)
	}
	base := is.base()
	if err := base.loadMaskingPoliciesIfNeeded(ctx); err != nil {
		return false, err
	}
	base.maskingPolicyMutex.RLock()
	defer base.maskingPolicyMutex.RUnlock()
	return hasEnabledMaskingPolicy(base.maskingPolicyTableColumnMap[tableID]), nil
}

func hasEnabledMaskingPolicy(policies map[int64]*model.MaskingPolicyInfo) bool {
	for _, policy := range policies {
		if policy.Status == model.MaskingPolicyStatusEnable {
			return true
		}
	}
	return false
}

// sortMaskingPolicies sorts policies by name, then by ID.
func sortMaskingPolicies(policies []*model.MaskingPolicyInfo) {
	sort.Slice(policies, func(i, j int) bool {
		if policies[i].Name.L == policies[j].Name.L {
			return policies[i].ID < policies[j].ID
		}
		return policies[i].Name.L < policies[j].Name.L
	})
}

// PreloadMaskingPolicies loads policies using the supplied schema before it is
// published. The internal SQL must not try to load that schema again from Domain.
func PreloadMaskingPolicies(ctx context.Context, is InfoSchema) error {
	return is.base().loadMaskingPolicies(ctx, is)
}

// MaskingPoliciesLoaded reports whether policy lookups can avoid internal SQL.
// Fast planning has no query context and must fall back while the cache is cold.
func MaskingPoliciesLoaded(is InfoSchema) bool {
	if ext, ok := is.(*SessionExtendedInfoSchema); ok {
		// Lookups may also reach the schemas that replaced tables were taken from.
		for _, src := range ext.mdlPolicySchemas {
			if !MaskingPoliciesLoaded(src.schema) {
				return false
			}
		}
		if ext.InfoSchema == nil {
			return false
		}
		return MaskingPoliciesLoaded(ext.InfoSchema)
	}
	base := is.base()
	base.maskingPolicyMutex.RLock()
	defer base.maskingPolicyMutex.RUnlock()
	return base.maskingPoliciesLoaded || base.factory == nil
}

// loadMaskingPoliciesIfNeeded loads masking policies from system table on first access.
func (is *infoSchema) loadMaskingPoliciesIfNeeded(ctx context.Context) error {
	return is.loadMaskingPolicies(ctx, nil)
}

// maskingPolicyLoadTimeout bounds one policy lookup, including the time spent
// waiting for a load owned by another caller.
const maskingPolicyLoadTimeout = 30 * time.Second

// maskingPolicyLoad is one load attempt. err is set before done is closed.
type maskingPolicyLoad struct {
	done chan struct{}
	err  error
}

// Only one goroutine performs loading, others wait for completion.
func (is *infoSchema) loadMaskingPolicies(ctx context.Context, snapshotSchema InfoSchema) error {
	var deadline time.Time
	for {
		is.maskingPolicyMutex.Lock()
		if is.maskingPoliciesLoaded {
			is.maskingPolicyMutex.Unlock()
			return nil
		}
		if err := ctx.Err(); err != nil {
			is.maskingPolicyMutex.Unlock()
			return err
		}
		if is.factory == nil {
			logutil.BgLogger().Debug("factory is nil, skipping masking policies loading")
			is.maskingPoliciesLoaded = true
			is.maskingPolicyMutex.Unlock()
			return nil
		}
		if deadline.IsZero() {
			deadline = time.Now().Add(maskingPolicyLoadTimeout)
		}
		if load := is.maskingPoliciesLoad; load != nil {
			is.maskingPolicyMutex.Unlock()
			var waitErr error
			timer := time.NewTimer(time.Until(deadline))
			select {
			case <-load.done:
			case <-ctx.Done():
				waitErr = ctx.Err()
			case <-timer.C:
				waitErr = context.DeadlineExceeded
			}
			timer.Stop()
			if waitErr != nil {
				return waitErr
			}
			// A failed attempt fails everyone who waited for it. Only requests
			// arriving after it has finished start a new one.
			if load.err != nil {
				return load.err
			}
			continue
		}
		load := &maskingPolicyLoad{done: make(chan struct{})}
		is.maskingPoliciesLoad = load
		snapshotTS := is.maskingPolicySnapshotTS
		is.maskingPolicyMutex.Unlock()

		// Keep user RPC interceptors and statement-local values out of internal SQL,
		// while still allowing the caller to cancel the load.
		loadCtx, cancel := context.WithDeadline(context.Background(), deadline)
		stopCancel := context.AfterFunc(ctx, cancel)
		policies, err := loadMaskingPoliciesWithTableIDs(loadCtx, is.factory, nil, snapshotTS, snapshotSchema)
		stopCancel()
		cancel()
		callerErr := ctx.Err()
		if callerErr != nil {
			err = callerErr
		}

		is.maskingPolicyMutex.Lock()
		if err != nil {
			if isMaskingPolicyTableNotReady(err) {
				// The table may not be available during bootstrap/upgrade. Stop retrying
				// on this infoschema instance; next schema reload will re-evaluate.
				logutil.BgLogger().Debug("masking policy table not available yet, skipping", zap.Error(err))
				is.maskingPoliciesLoaded = true
				err = nil
			} else {
				// Keep loaded=false so future requests can retry loading.
				logutil.BgLogger().Warn("failed to load masking policies", zap.Error(err))
			}
		} else if !is.maskingPoliciesLoaded {
			newMap := make(map[int64]map[int64]*model.MaskingPolicyInfo, len(policies))
			for _, policy := range policies {
				if newMap[policy.TableID] == nil {
					newMap[policy.TableID] = make(map[int64]*model.MaskingPolicyInfo)
				}
				newMap[policy.TableID][policy.ColumnID] = policy
			}
			is.maskingPolicyTableColumnMap = newMap
			is.maskingPoliciesLoaded = true
			logutil.BgLogger().Info("masking policies loaded", zap.Int("count", len(policies)))
		}
		// The loader's own cancellation is not a result of the load, so its
		// waiters retry within their remaining budget instead of inheriting it.
		if callerErr == nil {
			load.err = err
		}
		close(load.done)
		is.maskingPoliciesLoad = nil
		is.maskingPolicyMutex.Unlock()
		return err
	}
}

// UpdateMaskingPolicySnapshotTS advances the policy read time after the caller
// has verified that this schema version is valid at ts. Policy state cannot
// change within one schema version. Advancing avoids retaining an expired read
// timestamp when the schema stays unchanged across GC cycles.
func UpdateMaskingPolicySnapshotTS(is InfoSchema, ts uint64) {
	base := is.base()
	base.maskingPolicyMutex.Lock()
	if ts > base.maskingPolicySnapshotTS {
		base.maskingPolicySnapshotTS = ts
	}
	base.maskingPolicyMutex.Unlock()
}

// MaskingPolicySnapshotTS returns the policy read time of is. The schema
// version of is is known to be valid at that time.
func MaskingPolicySnapshotTS(is InfoSchema) uint64 {
	base := is.base()
	base.maskingPolicyMutex.RLock()
	defer base.maskingPolicyMutex.RUnlock()
	return base.maskingPolicySnapshotTS
}

// HasMaskingPolicies checks for policies without copying or sorting the policy map.
func (is *infoSchema) HasMaskingPolicies(ctx context.Context) (bool, error) {
	if err := is.loadMaskingPoliciesIfNeeded(ctx); err != nil {
		return false, err
	}
	is.maskingPolicyMutex.RLock()
	defer is.maskingPolicyMutex.RUnlock()
	return len(is.maskingPolicyTableColumnMap) > 0, nil
}

func isMaskingPolicyTableNotReady(err error) bool {
	return ErrTableNotExists.Equal(errors.Cause(err))
}
