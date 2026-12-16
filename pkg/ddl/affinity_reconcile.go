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

package ddl

import (
	"context"
	"encoding/hex"
	stderrors "errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/ddl/label"
	"github.com/pingcap/tidb/pkg/ddl/logutil"
	sess "github.com/pingcap/tidb/pkg/ddl/session"
	"github.com/pingcap/tidb/pkg/domain/affinity"
	"github.com/pingcap/tidb/pkg/infoschema"
	infoschemacontext "github.com/pingcap/tidb/pkg/infoschema/context"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/util"
	tikv "github.com/tikv/client-go/v2/tikv"
	pdhttp "github.com/tikv/pd/client/http"
	"go.uber.org/zap"
)

const (
	affinityReconcileInterval   = 5 * time.Minute
	affinityReconcileTimeout    = 30 * time.Second
	affinityReconcileBatchSize  = 100
	maxBisectCallsPerChunk      = 32
	maxEmptySchemaDiffScanSteps = 128
	loadAllGCDeleteRangeQuery   = "SELECT HIGH_PRIORITY start_key, end_key FROM mysql.gc_delete_range"
)

type parsedPDGroup struct {
	id          string
	tableID     int64
	partitionID int64
	isPartition bool
	rangeCount  int
}

type expectedGroupOwner struct {
	schemaID int64
	tableID  int64
}

type inFlightAffinityProtection struct {
	skipRound         bool
	skipDeletion      bool
	activeTableIDs    map[int64]struct{}
	mutatingSchemaIDs map[int64]struct{}
}

func newInFlightAffinityProtection() *inFlightAffinityProtection {
	return &inFlightAffinityProtection{
		activeTableIDs:    make(map[int64]struct{}),
		mutatingSchemaIDs: make(map[int64]struct{}),
	}
}

func (p *inFlightAffinityProtection) isOwnerMutating(owner expectedGroupOwner) bool {
	if _, ok := p.activeTableIDs[owner.tableID]; ok {
		return true
	}
	if owner.schemaID > 0 {
		_, ok := p.mutatingSchemaIDs[owner.schemaID]
		return ok
	}
	return false
}

type reconcileSnapshot struct {
	schemaSynced   bool
	schemaVersion  int64
	inFlight       *inFlightAffinityProtection
	expectedGroups map[string][]pdhttp.AffinityGroupKeyRange
	expectedOwners map[string]expectedGroupOwner
	pendingGC      map[int64]struct{}
}

func isGroupProtectedFromDeletion(
	info parsedPDGroup,
	expected map[string][]pdhttp.AffinityGroupKeyRange,
	inFlight *inFlightAffinityProtection,
	pendingGC map[int64]struct{},
) bool {
	if _, ok := expected[info.id]; ok {
		return true
	}
	if _, ok := inFlight.activeTableIDs[info.tableID]; ok {
		return true
	}
	if _, ok := pendingGC[info.tableID]; ok {
		return true
	}
	if info.isPartition {
		if _, ok := pendingGC[info.partitionID]; ok {
			return true
		}
	}
	return false
}

func hasUnmatchedPDGroups(
	pdGroups map[string]parsedPDGroup,
	expectedGroups map[string][]pdhttp.AffinityGroupKeyRange,
	inFlight *inFlightAffinityProtection,
) bool {
	for _, info := range pdGroups {
		if !isGroupProtectedFromDeletion(info, expectedGroups, inFlight, nil) {
			return true
		}
	}
	return false
}

func hasAffinityTables(is infoschema.InfoSchema) bool {
	if is == nil {
		return false
	}
	for _, res := range is.ListTablesWithSpecialAttribute(infoschemacontext.AffinityAttribute) {
		if len(res.TableInfos) > 0 {
			return true
		}
	}
	return false
}

type contextSnapshot struct {
	kv.Snapshot
	ctx context.Context
}

func (s contextSnapshot) Get(_ context.Context, k kv.Key, options ...kv.GetOption) (kv.ValueEntry, error) {
	return s.Snapshot.Get(s.ctx, k, options...)
}

func (s contextSnapshot) BatchGet(_ context.Context, keys []kv.Key, options ...kv.BatchGetOption) (map[string]kv.ValueEntry, error) {
	return s.Snapshot.BatchGet(s.ctx, keys, options...)
}

// affinityReconciler periodically reconciles PD affinity groups against TiDB
// schema metadata on the DDL owner.
type affinityReconciler struct {
	store     kv.Storage
	infoCache *infoschema.InfoCache
	isOwner   func() bool
	minJobID  func() int64
	interval  time.Duration

	bgMu       sync.Mutex
	bgDisabled bool
}

func newAffinityReconciler(d *ddl) *affinityReconciler {
	var isOwner func() bool
	if d.ownerManager != nil {
		isOwner = d.ownerManager.IsOwner
	}
	return &affinityReconciler{
		store:     d.store,
		infoCache: d.infoCache,
		isOwner:   isOwner,
		minJobID: func() int64 {
			if d.minJobIDRefresher != nil {
				return d.minJobIDRefresher.GetCurrMinJobID()
			}
			return 0
		},
	}
}

func (r *affinityReconciler) checkIsOwner() bool {
	if r.isOwner != nil {
		return r.isOwner()
	}
	return true
}

func (r *affinityReconciler) currMinJobID() int64 {
	if r.minJobID != nil {
		return r.minJobID()
	}
	return 0
}

func (r *affinityReconciler) reconcileInterval() time.Duration {
	if r.interval > 0 {
		return r.interval
	}
	return affinityReconcileInterval
}

func (r *affinityReconciler) run(ctx context.Context, sessPool *sess.Pool) {
	interval := r.reconcileInterval()
	timer := time.NewTimer(interval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		r.runBackgroundTick(ctx, sessPool)
		timer.Reset(interval)
	}
}

func (r *affinityReconciler) runBackgroundTick(ctx context.Context, sessPool *sess.Pool) {
	r.bgMu.Lock()
	defer r.bgMu.Unlock()
	if r.bgDisabled {
		return
	}
	r.runOneTick(ctx, sessPool)
}

func (r *affinityReconciler) runOneTick(ctx context.Context, sessPool *sess.Pool) {
	defer util.Recover(metrics.LabelDDL, "affinityReconciler.runOneTick", nil, false)
	if !r.checkIsOwner() || ctx.Err() != nil {
		return
	}
	if sessPool == nil {
		logutil.DDLLogger().Warn("session pool is unavailable for affinity reconcile")
		return
	}
	sctx, err := sessPool.Get()
	if err != nil {
		if ctx.Err() == nil {
			logutil.DDLLogger().Warn("get session for affinity reconcile failed", zap.Error(err))
		}
		return
	}
	defer sessPool.Put(sctx)
	roundCtx, cancel := context.WithTimeout(kv.WithInternalSourceType(ctx, kv.InternalTxnDDL), affinityReconcileTimeout)
	defer cancel()
	if err := r.reconcileOnce(roundCtx, sctx); err != nil && ctx.Err() == nil {
		logutil.DDLLogger().Warn("affinity reconcile failed", zap.Error(err))
	}
}

// reconcileOnce runs one stateless reconciliation pass: it reads PD affinity
// groups first (T1), then reads in-flight DDL jobs, InfoSchema, and pending
// gc_delete_range at a single MVCC StartTS = S (T1 < S) so neither forward
// (CREATE -> ACTIVE -> DROP -> GC) nor backward (RECOVER / FLASHBACK)
// transitions can tear across sources. Orphan deletion runs before repair so
// stale key ranges (e.g. after PITR) are released before PD overlap checks on
// group creation. Before each PD write batch, reconcileOnce checks whether the
// local InfoCache schema version advanced past S and defers remaining writes to
// the next round if so. A concurrent DDL that has already written PD before
// advancing schema version (or before InfoCache syncs it) can still race with an
// in-flight delete RPC; the next round recreates any missing group with the
// default balance policy.
func (r *affinityReconciler) reconcileOnce(ctx context.Context, sctx sessionctx.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnDDL)
	if !r.checkIsOwner() || ctx.Err() != nil {
		return nil
	}

	codec := r.store.GetCodec()
	// Classic TiDB using an API V2 keyspace writes unprefixed _tidb_t_* group IDs
	// that are indistinguishable from other Classic keyspaces sharing PD.
	// Mixing an un-keyspaced Classic TiDB with Classic API V2 keyspace tenants on
	// the same PD is an unsupported topology.
	if codec != nil && codec.GetKeyspaceMeta() != nil && !label.UseKeyspaceAwareRules(codec) {
		logutil.DDLLogger().Info("skip affinity reconcile on Classic TiDB with API V2 keyspace")
		return nil
	}

	// T1: Read all affinity groups from PD in this TiDB instance's namespace.
	allPDGroups, err := affinity.GetExistingGroupsByPrefix(ctx, affinityGroupIDPrefix(codec))
	if err != nil {
		if errors.Cause(err) == affinity.ErrAPINotSupported {
			logutil.DDLLogger().Debug("skip affinity reconcile because PD does not support affinity API", zap.Error(err))
			return nil
		}
		return errors.Trace(err)
	}
	pdGroups := make(map[string]parsedPDGroup, len(allPDGroups))
	for id, state := range allPDGroups {
		if state == nil {
			continue
		}
		tableID, partitionID, isPartition, ok := ParseAffinityGroupID(codec, id)
		if !ok {
			continue
		}
		pdGroups[id] = parsedPDGroup{
			id:          id,
			tableID:     tableID,
			partitionID: partitionID,
			isPartition: isPartition,
			rangeCount:  state.RangeCount,
		}
	}
	failpoint.InjectCall("afterAffinityReconcileReadPD")

	if len(pdGroups) == 0 && r.infoCache != nil {
		if latest := r.infoCache.GetLatest(); latest != nil && !hasAffinityTables(latest) {
			return nil
		}
	}

	snap, err := r.loadReconcileSnapshot(ctx, sctx, codec, pdGroups)
	if err != nil {
		return errors.Trace(err)
	}
	if snap.inFlight.skipRound {
		logutil.DDLLogger().Info("skip affinity reconcile round due to in-flight cluster flashback")
		return nil
	}
	if !snap.schemaSynced {
		logutil.DDLLogger().Debug("skip affinity reconcile round because InfoCache has not synced snapshot schema version")
		return nil
	}

	var deleteErr error
	if len(pdGroups) > 0 {
		if snap.inFlight.skipDeletion {
			logutil.DDLLogger().Info("skip affinity orphan deletion due to in-flight schema-level or batch-create DDL")
		} else {
			orphans := make([]string, 0)
			for _, info := range pdGroups {
				if isGroupProtectedFromDeletion(info, snap.expectedGroups, snap.inFlight, snap.pendingGC) {
					continue
				}
				orphans = append(orphans, info.id)
			}
			if len(orphans) > 0 {
				deleteErr = r.deleteOrphanGroups(ctx, orphans, snap.schemaVersion)
			}
		}
	}

	if !r.checkIsOwner() {
		return errors.Trace(deleteErr)
	}
	if err := ctx.Err(); err != nil {
		return stderrors.Join(deleteErr, err)
	}
	if r.schemaVersionChanged(snap.schemaVersion) {
		logutil.DDLLogger().Info("defer affinity reconcile repair because schema version changed since snapshot",
			zap.Int64("snapshotSchemaVersion", snap.schemaVersion))
		return errors.Trace(deleteErr)
	}

	var repairErr error
	missing := collectMissingGroups(snap.expectedGroups, snap.expectedOwners, pdGroups, snap.inFlight)
	if len(missing) > 0 {
		repairErr = r.repairMissingGroups(ctx, missing, snap.schemaVersion)
	}
	return stderrors.Join(deleteErr, repairErr)
}

func resolveSnapshotInfoSchema(metaReader meta.Reader, infoCache *infoschema.InfoCache) (infoschema.InfoSchema, error) {
	v, err := metaReader.GetSchemaVersion()
	if err != nil {
		return nil, errors.Trace(err)
	}
	if v <= 0 {
		is := infoCache.GetByVersion(v)
		if is == nil || is.SchemaMetaVersion() != v {
			return nil, nil
		}
		return is, nil
	}
	diff, err := metaReader.GetSchemaDiff(v)
	if err != nil {
		return nil, errors.Trace(err)
	}
	if diff != nil {
		is := infoCache.GetByVersion(v)
		if is == nil || is.SchemaMetaVersion() != v {
			return nil, nil
		}
		return is, nil
	}
	// The diff of current schema version v is not committed at txn.StartTS().
	// Earlier versions (< v) have deterministic diffs; skip consecutive empty
	// versions left by failed/cancelled DDLs so InfoCache lookup does not wedge.
	v--
	for range maxEmptySchemaDiffScanSteps {
		is := infoCache.GetByVersion(v)
		if is != nil && is.SchemaMetaVersion() == v {
			return is, nil
		}
		if v <= 0 {
			return nil, nil
		}
		diff, err = metaReader.GetSchemaDiff(v)
		if err != nil {
			return nil, errors.Trace(err)
		}
		if diff != nil {
			return nil, nil
		}
		v--
	}
	return nil, nil
}

func (r *affinityReconciler) loadReconcileSnapshot(
	ctx context.Context,
	sctx sessionctx.Context,
	codec tikv.Codec,
	pdGroups map[string]parsedPDGroup,
) (*reconcileSnapshot, error) {
	if r.infoCache == nil {
		return nil, errors.New("infoCache is nil during affinity reconcile")
	}
	if sctx == nil {
		return nil, errors.New("session context is nil during affinity reconcile")
	}
	// Sample minJobID before establishing the snapshot StartTS so any job with
	// ID < minJobID is guaranteed to have committed before StartTS.
	minJobID := r.currMinJobID()
	se := sess.NewSession(sctx)
	if err := se.Begin(ctx); err != nil {
		return nil, errors.Trace(err)
	}
	defer se.Rollback()
	failpoint.InjectCall("afterAffinityReconcileBeginTxn")

	txn, err := se.Txn()
	if err != nil {
		return nil, errors.Trace(err)
	}

	inFlight, err := loadInFlightAffinityProtection(ctx, se, minJobID)
	if err != nil {
		return nil, errors.Trace(err)
	}
	if inFlight.skipRound {
		return &reconcileSnapshot{schemaSynced: true, inFlight: inFlight}, nil
	}
	failpoint.InjectCall("afterAffinityReconcileReadDDLJobs")

	is, err := resolveSnapshotInfoSchema(meta.NewReader(contextSnapshot{Snapshot: txn, ctx: ctx}), r.infoCache)
	if err != nil {
		return nil, errors.Trace(err)
	}
	if is == nil {
		return &reconcileSnapshot{schemaSynced: false, inFlight: inFlight}, nil
	}

	expectedGroups := make(map[string][]pdhttp.AffinityGroupKeyRange)
	expectedOwners := make(map[string]expectedGroupOwner)
	for _, res := range is.ListTablesWithSpecialAttribute(infoschemacontext.AffinityAttribute) {
		var schemaID int64
		if dbInfo, ok := is.SchemaByName(res.DBName); ok {
			schemaID = dbInfo.ID
		}
		for _, tblInfo := range res.TableInfos {
			if tblInfo == nil || tblInfo.Affinity == nil {
				continue
			}
			groups, buildErr := buildAffinityGroupDefinitions(codec, tblInfo, nil)
			if buildErr != nil {
				logutil.DDLLogger().Warn("failed to build expected affinity groups during reconcile; protecting table ID",
					zap.Error(buildErr), zap.Int64("tableID", tblInfo.ID))
				inFlight.activeTableIDs[tblInfo.ID] = struct{}{}
				continue
			}
			for groupID, ranges := range groups {
				expectedGroups[groupID] = ranges
				expectedOwners[groupID] = expectedGroupOwner{schemaID: schemaID, tableID: tblInfo.ID}
			}
		}
	}

	var pendingGC map[int64]struct{}
	if !inFlight.skipDeletion && hasUnmatchedPDGroups(pdGroups, expectedGroups, inFlight) {
		pendingGC, err = loadPendingGCPhysicalIDs(ctx, se)
		if err != nil {
			return nil, errors.Trace(err)
		}
	}

	return &reconcileSnapshot{
		schemaSynced:   true,
		schemaVersion:  is.SchemaMetaVersion(),
		inFlight:       inFlight,
		expectedGroups: expectedGroups,
		expectedOwners: expectedOwners,
		pendingGC:      pendingGC,
	}, nil
}

func collectMissingGroups(
	expectedGroups map[string][]pdhttp.AffinityGroupKeyRange,
	expectedOwners map[string]expectedGroupOwner,
	pdGroups map[string]parsedPDGroup,
	inFlight *inFlightAffinityProtection,
) map[string][]pdhttp.AffinityGroupKeyRange {
	missing := make(map[string][]pdhttp.AffinityGroupKeyRange)
	for groupID, ranges := range expectedGroups {
		if info, exists := pdGroups[groupID]; exists {
			if info.rangeCount <= 0 {
				logutil.DDLLogger().Warn("existing affinity group in PD has no key ranges",
					zap.String("groupID", groupID),
					zap.Int64("tableID", expectedOwners[groupID].tableID))
			}
			continue
		}
		if inFlight.isOwnerMutating(expectedOwners[groupID]) {
			continue
		}
		missing[groupID] = ranges
	}
	return missing
}

func (r *affinityReconciler) schemaVersionChanged(snapshotSchemaVersion int64) bool {
	if r.infoCache == nil {
		return false
	}
	latest := r.infoCache.GetLatest()
	return latest == nil || latest.SchemaMetaVersion() != snapshotSchemaVersion
}

type failedRepairChunk struct {
	ids []string
	err error
}

func (r *affinityReconciler) repairMissingGroups(
	ctx context.Context,
	missing map[string][]pdhttp.AffinityGroupKeyRange,
	snapshotSchemaVersion int64,
) error {
	ids := make([]string, 0, len(missing))
	for id := range missing {
		ids = append(ids, id)
	}
	slices.Sort(ids)

	failpoint.InjectCall("beforeAffinityReconcileRepair")
	var errs []error
	var failedChunks []failedRepairChunk

	// Pass 1: attempt every chunk once so healthy chunks converge before any
	// bisection spends round budget on conflicting chunks.
	for i := 0; i < len(ids); i += affinityReconcileBatchSize {
		if !r.checkIsOwner() {
			logutil.DDLLogger().Info("abort affinity reconcile repair because DDL ownership was lost")
			return stderrors.Join(errs...)
		}
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			return stderrors.Join(errs...)
		}
		if r.schemaVersionChanged(snapshotSchemaVersion) {
			logutil.DDLLogger().Info("defer affinity reconcile repair because schema version changed since snapshot",
				zap.Int64("snapshotSchemaVersion", snapshotSchemaVersion))
			return stderrors.Join(errs...)
		}
		end := min(i+affinityReconcileBatchSize, len(ids))
		chunkIDs := ids[i:end]
		err := r.createAffinityGroupBatch(ctx, chunkIDs, missing)
		if err == nil {
			continue
		}
		// HTTP 400 (such as an overlapping key range with an existing PD group)
		// rejects the entire batch atomically. Queue for bounded breadth-first
		// bisection in pass 2 so one conflicting group cannot starve healthy ones.
		// CreateGroupsIfNotExists sets skip_exist_check, so an existing group is
		// not a 409. 408, 429, and other 4xx statuses stay with this batch and are
		// retried on the next round.
		if len(chunkIDs) > 1 && ctx.Err() == nil && r.checkIsOwner() && isNonRetryablePDCreateError(err) {
			failedChunks = append(failedChunks, failedRepairChunk{ids: chunkIDs, err: err})
			continue
		}
		logutil.DDLLogger().Warn("reconcile failed to create missing affinity groups in PD",
			zap.Strings("groupIDs", chunkIDs), zap.Error(err))
		errs = append(errs, err)
	}

	// Pass 2: bisect failed chunks breadth-first with a per-chunk call budget so
	// both left- and right-half healthy groups converge without burning the whole
	// round timeout on a heavily conflicting chunk.
	for _, fc := range failedChunks {
		if !r.checkIsOwner() {
			logutil.DDLLogger().Info("abort affinity reconcile repair because DDL ownership was lost")
			return stderrors.Join(errs...)
		}
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			return stderrors.Join(errs...)
		}
		if r.schemaVersionChanged(snapshotSchemaVersion) {
			logutil.DDLLogger().Info("defer affinity reconcile repair because schema version changed since snapshot",
				zap.Int64("snapshotSchemaVersion", snapshotSchemaVersion))
			return stderrors.Join(errs...)
		}
		if err := r.bisectRepairChunk(ctx, fc.ids, fc.err, missing, snapshotSchemaVersion); err != nil {
			errs = append(errs, err)
		}
	}
	return stderrors.Join(errs...)
}

func (r *affinityReconciler) createAffinityGroupBatch(
	ctx context.Context,
	chunkIDs []string,
	missing map[string][]pdhttp.AffinityGroupKeyRange,
) error {
	batch := make(map[string][]pdhttp.AffinityGroupKeyRange, len(chunkIDs))
	for _, id := range chunkIDs {
		batch[id] = missing[id]
	}
	logutil.DDLLogger().Info("reconcile creating missing affinity groups in PD",
		zap.Int("count", len(batch)),
		zap.Strings("groupIDs", chunkIDs))
	return affinity.CreateGroupsIfNotExists(ctx, batch)
}

func (r *affinityReconciler) bisectRepairChunk(
	ctx context.Context,
	chunkIDs []string,
	initialErr error,
	missing map[string][]pdhttp.AffinityGroupKeyRange,
	snapshotSchemaVersion int64,
) error {
	mid := len(chunkIDs) / 2
	queue := [][]string{chunkIDs[:mid], chunkIDs[mid:]}
	var errs []error
	calls := 0
	for len(queue) > 0 {
		if !r.checkIsOwner() {
			logutil.DDLLogger().Info("abort affinity reconcile repair because DDL ownership was lost")
			return stderrors.Join(errs...)
		}
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			return stderrors.Join(errs...)
		}
		if r.schemaVersionChanged(snapshotSchemaVersion) {
			logutil.DDLLogger().Info("defer affinity reconcile repair because schema version changed since snapshot",
				zap.Int64("snapshotSchemaVersion", snapshotSchemaVersion))
			return stderrors.Join(errs...)
		}
		if calls >= maxBisectCallsPerChunk {
			remaining := make([]string, 0)
			for _, q := range queue {
				remaining = append(remaining, q...)
			}
			logutil.DDLLogger().Warn("reconcile repair bisection budget exhausted for chunk; deferring remaining groups",
				zap.Int("maxCalls", maxBisectCallsPerChunk),
				zap.Strings("remainingGroupIDs", remaining))
			if len(errs) == 0 {
				errs = append(errs, initialErr)
			}
			return stderrors.Join(errs...)
		}
		sub := queue[0]
		queue = queue[1:]
		calls++
		err := r.createAffinityGroupBatch(ctx, sub, missing)
		if err == nil {
			continue
		}
		if len(sub) > 1 && ctx.Err() == nil && r.checkIsOwner() && isNonRetryablePDCreateError(err) {
			subMid := len(sub) / 2
			queue = append(queue, sub[:subMid], sub[subMid:])
			continue
		}
		logutil.DDLLogger().Warn("reconcile failed to create missing affinity groups in PD",
			zap.Strings("groupIDs", sub), zap.Error(err))
		errs = append(errs, err)
		if ctx.Err() != nil {
			return stderrors.Join(errs...)
		}
	}
	return stderrors.Join(errs...)
}

func isNonRetryablePDCreateError(err error) bool {
	return affinity.IsPDHTTPStatusError(err, http.StatusBadRequest)
}

func (r *affinityReconciler) deleteOrphanGroups(
	ctx context.Context,
	orphans []string,
	snapshotSchemaVersion int64,
) error {
	slices.Sort(orphans)

	failpoint.InjectCall("beforeAffinityReconcileDelete")
	var errs []error
	for i := 0; i < len(orphans); i += affinityReconcileBatchSize {
		if !r.checkIsOwner() {
			logutil.DDLLogger().Info("abort affinity reconcile delete because DDL ownership was lost")
			return stderrors.Join(errs...)
		}
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			return stderrors.Join(errs...)
		}
		if r.schemaVersionChanged(snapshotSchemaVersion) {
			logutil.DDLLogger().Info("defer affinity orphan deletion because schema version changed since snapshot",
				zap.Int64("snapshotSchemaVersion", snapshotSchemaVersion))
			return stderrors.Join(errs...)
		}
		end := min(i+affinityReconcileBatchSize, len(orphans))
		chunk := orphans[i:end]
		logutil.DDLLogger().Info("reconcile deleting orphan affinity groups from PD",
			zap.Strings("groupIDs", chunk))
		if err := affinity.DeleteGroups(ctx, chunk); err != nil {
			logutil.DDLLogger().Warn("reconcile failed to delete orphan affinity groups from PD",
				zap.Strings("groupIDs", chunk), zap.Error(err))
			errs = append(errs, err)
		}
	}
	return stderrors.Join(errs...)
}

func loadInFlightAffinityProtection(ctx context.Context, se *sess.Session, minJobID int64) (*inFlightAffinityProtection, error) {
	failpoint.Inject("mockAffinityReconcileGetDDLJobsErr", func() {
		failpoint.Return(nil, errors.New("injected error reading tidb_ddl_job"))
	})
	query := fmt.Sprintf("SELECT type, schema_ids, table_ids FROM mysql.tidb_ddl_job WHERE job_id >= %d", minJobID)
	rows, err := se.Execute(ctx, query, "reconcile_load_ddl_jobs")
	if err != nil {
		return nil, errors.Trace(err)
	}

	prot := newInFlightAffinityProtection()
	for _, row := range rows {
		if row.IsNull(0) {
			return nil, errors.New("null job type in mysql.tidb_ddl_job")
		}
		jobType := model.ActionType(row.GetInt64(0))
		var schemaIDsRaw, tableIDsRaw string
		if !row.IsNull(1) {
			schemaIDsRaw = row.GetString(1)
		}
		if !row.IsNull(2) {
			tableIDsRaw = row.GetString(2)
		}
		if err := applyInFlightJobRow(jobType, schemaIDsRaw, tableIDsRaw, prot); err != nil {
			return nil, errors.Trace(err)
		}
		if prot.skipRound {
			return prot, nil
		}
	}
	return prot, nil
}

func applyInFlightJobRow(
	jobType model.ActionType,
	schemaIDsRaw, tableIDsRaw string,
	prot *inFlightAffinityProtection,
) error {
	if jobType == model.ActionFlashbackCluster {
		prot.skipRound = true
		return nil
	}
	schemaIDs, err := parsePositiveDDLJobIDs(schemaIDsRaw)
	if err != nil {
		return err
	}
	tableIDs, err := parsePositiveDDLJobIDs(tableIDsRaw)
	if err != nil {
		return err
	}
	for _, id := range tableIDs {
		prot.activeTableIDs[id] = struct{}{}
	}
	// Only actions that can create, drop, or recover affinity tables without
	// listing all affected table IDs in mysql.tidb_ddl_job.table_ids disable
	// orphan deletion cluster-wide. Unrelated zero-table-ID actions (such as a
	// paused CREATE DATABASE or resource group DDL) must not block cleanup.
	switch jobType {
	case model.ActionCreateTables, model.ActionDropSchema, model.ActionRecoverSchema:
		prot.skipDeletion = true
		for _, id := range schemaIDs {
			prot.mutatingSchemaIDs[id] = struct{}{}
		}
	}
	return nil
}

func parsePositiveDDLJobIDs(raw string) ([]int64, error) {
	if raw == "" {
		return nil, nil
	}
	parts := strings.Split(raw, ",")
	ids := make([]int64, 0, len(parts))
	for _, part := range parts {
		id, err := strconv.ParseInt(strings.TrimSpace(part), 10, 64)
		if err != nil {
			return nil, errors.Annotatef(err, "invalid ID list %q in mysql.tidb_ddl_job", raw)
		}
		if id > 0 {
			ids = append(ids, id)
		}
	}
	return ids, nil
}

func loadPendingGCPhysicalIDs(ctx context.Context, se *sess.Session) (map[int64]struct{}, error) {
	failpoint.Inject("mockAffinityReconcileLoadGCRangesErr", func() {
		failpoint.Return(nil, errors.New("injected error reading gc_delete_range"))
	})
	rows, err := se.Execute(ctx, loadAllGCDeleteRangeQuery, "reconcile_load_gc_delete_range")
	if err != nil {
		return nil, errors.Trace(err)
	}

	pendingIDs := make(map[int64]struct{}, len(rows))
	for _, row := range rows {
		startHex := row.GetString(0)
		endHex := row.GetString(1)
		startKey, err := hex.DecodeString(startHex)
		if err != nil {
			return nil, errors.Trace(err)
		}
		endKey, err := hex.DecodeString(endHex)
		if err != nil {
			return nil, errors.Trace(err)
		}
		startID := tablecodec.DecodeTableID(startKey)
		if startID <= 0 {
			return nil, errors.Errorf("failed to decode physical table ID from gc_delete_range start_key %q", startHex)
		}
		endID := tablecodec.DecodeTableID(endKey)
		if endID <= 0 {
			return nil, errors.Errorf("failed to decode physical table ID from gc_delete_range end_key %q", endHex)
		}
		// A pure index range is EncodeTableIndexPrefix(id, indexID) through
		// EncodeTableIndexPrefix(id, indexID+1). It does not protect the table.
		// A table range is EncodeTablePrefix(id) through EncodeTablePrefix(id+1)
		// and does. GC can advance the start key into an index key while the end
		// key is still the next table prefix; that end decodes to a different
		// table, so the row still protects startID.
		if startID == endID && tablecodec.IsIndexKey(startKey) && tablecodec.IsIndexKey(endKey) {
			continue
		}
		pendingIDs[startID] = struct{}{}
	}
	return pendingIDs, nil
}
