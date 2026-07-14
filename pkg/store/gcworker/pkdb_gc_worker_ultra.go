// Copyright 2026 PingCAP, Inc.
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

package gcworker

import (
	"context"
	"math"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/tikv/client-go/v2/tikv"
	"go.uber.org/zap"
)

// useKeyspaceScopedGC reports whether the GC worker must restrict itself to
// the keyspace-scoped GC job (delete-range only), instead of running the
// full global GC (safe point calculation, resolve locks, safe point upload).
//
// It returns false in two cases:
//   - null-keyspace TiDB: the designated driver of the global GC by design;
//   - the ultra single-keyspace deployment (keyspace.IsUltraSingleKeyspaceGC):
//     an ultra cluster has exactly one user keyspace and never runs a
//     null-keyspace TiDB, so without this exception nobody would ever advance
//     the global gc safe point (PD gc_safe_point would stay 0 forever, MVCC
//     versions and locks would pile up unboundedly, and write workloads would
//     decay monotonically). The keyspace GC leader runs the full global GC
//     instead: resolve-lock scans are encoded by the keyspace codec, so they
//     cover exactly this keyspace's key range, which under the ultra
//     single-keyspace contract is all transactional data in the cluster.
func useKeyspaceScopedGC(codec tikv.Codec) bool {
	return codec.GetKeyspace() != nil && !keyspace.IsUltraSingleKeyspaceGC()
}

// serviceSafePointV2Updater is the narrow slice of the PD client used by
// clampByKeyspaceServiceSafePoints, extracted for testability.
type serviceSafePointV2Updater interface {
	UpdateServiceSafePointV2(ctx context.Context, keyspaceID uint32, serviceID string, ttl int64, safePoint uint64) (uint64, error)
}

// clampByKeyspaceServiceSafePoints registers the GC worker's own service safe
// point in the keyspace-level (v2) service safe point space and returns the
// minimum over all v2 service safe points of the keyspace, mirroring what
// setGCWorkerServiceSafePoint does for the global (v1) space.
//
// This matters for the ultra single-keyspace GC: next-gen tools (e.g. TiCDC
// built with the `nextgen` tag) register their GC guards exclusively through
// UpdateServiceSafePointV2, which the global (v1) service safe point
// calculation cannot see. Without this clamp the ultra global GC would
// advance past e.g. a changefeed's checkpoint and collect data CDC still
// needs.
func clampByKeyspaceServiceSafePoints(ctx context.Context, pdCli serviceSafePointV2Updater, keyspaceID uint32, safePoint uint64) (uint64, error) {
	// TTL is set to MAX to make it permanently valid, same as the v1 side
	// (PD caps ExpiredAt to prevent overflow).
	minSafePoint, err := pdCli.UpdateServiceSafePointV2(ctx, keyspaceID, gcWorkerServiceSafePointID, math.MaxInt64, safePoint)
	if err != nil {
		return 0, errors.Trace(err)
	}
	if minSafePoint < safePoint {
		logutil.Logger(ctx).Info("gc safepoint blocked by a keyspace-level (v2) service safepoint",
			zap.String("category", "gc worker"),
			zap.Uint64("safePoint", safePoint),
			zap.Uint64("keyspaceServiceSafePoint", minSafePoint))
		safePoint = minSafePoint
	}
	return safePoint, nil
}

// clampSafePointForUltraKeyspace applies the keyspace-level (v2) service safe
// point clamp when this GC worker is the ultra single-keyspace global GC
// leader; it is a no-op for a null-keyspace TiDB or an ordinary keyspace.
func (w *GCWorker) clampSafePointForUltraKeyspace(ctx context.Context, safePoint uint64) (uint64, error) {
	codec := w.store.GetCodec()
	if codec.GetKeyspace() == nil || !keyspace.IsUltraSingleKeyspaceGC() {
		return safePoint, nil
	}
	return clampByKeyspaceServiceSafePoints(ctx, w.pdClient, uint32(codec.GetKeyspaceID()), safePoint)
}
