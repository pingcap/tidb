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
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/tidb/pkg/ddl/label"
	"github.com/pingcap/tidb/pkg/ddl/logutil"
	sess "github.com/pingcap/tidb/pkg/ddl/session"
	"github.com/pingcap/tidb/pkg/domain/affinity"
	"github.com/pingcap/tidb/pkg/infoschema"
	infoschemacontext "github.com/pingcap/tidb/pkg/infoschema/context"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/tablecodec"
	tikv "github.com/tikv/client-go/v2/tikv"
	pdhttp "github.com/tikv/pd/client/http"
	"go.uber.org/zap"
)

const (
	affinityReconcileInterval    = 5 * time.Minute
	affinityReconcileTimeout     = 30 * time.Second
	affinityReconcileGateTimeout = 5 * time.Second
	affinityReconcileBatchSize   = 100
	loadAllGCDeleteRangeQuery    = "SELECT HIGH_PRIORITY start_key, end_key FROM mysql.gc_delete_range"
)

type parsedPDGroup struct {
	id          string
	tableID     int64
	partitionID int64
	isPartition bool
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
		if _, ok := inFlight.activeTableIDs[info.partitionID]; ok {
			return true
		}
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

func filterClassicOwnedOrphans(
	ctx context.Context,
	codec tikv.Codec,
	candidates []parsedPDGroup,
) (map[string]struct{}, error) {
	if len(candidates) == 0 {
		return nil, nil
	}
	if label.UseKeyspaceAwareRules(codec) {
		owned := make(map[string]struct{}, len(candidates))
		for _, info := range candidates {
			owned[info.id] = struct{}{}
		}
		return owned, nil
	}

	ids := make([]string, len(candidates))
	for i, info := range candidates {
		ids[i] = info.id
	}
	slices.Sort(ids)

	rangesByID, err := affinity.GetGroupKeyRanges(ctx, ids)
	if err != nil {
		if errors.ErrorEqual(err, affinity.ErrAffinityNotSupported) {
			return nil, nil
		}
		return nil, errors.Trace(err)
	}

	owned := make(map[string]struct{}, len(candidates))
	for _, info := range candidates {
		ranges := rangesByID[info.id]
		if len(ranges) != 1 {
			continue
		}
		physicalID := info.tableID
		if info.isPartition {
			physicalID = info.partitionID
		}
		want := buildAffinityGroupKeyRange(codec, physicalID)
		if bytes.Equal(ranges[0].StartKey, want.StartKey) && bytes.Equal(ranges[0].EndKey, want.EndKey) {
			owned[info.id] = struct{}{}
		}
	}
	return owned, nil
}

// affinityReconciler periodically reconciles PD affinity groups against TiDB
// schema metadata on the DDL owner.
type affinityReconciler struct {
	store     kv.Storage
	infoCache *infoschema.InfoCache
	isOwner   func() bool
	minJobID  func() int64
	pdGate    *affinityPDGate

	mu             sync.Mutex
	suspectOrphans map[string]struct{}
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
		pdGate:         newAffinityPDGate(),
		suspectOrphans: make(map[string]struct{}),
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

func (r *affinityReconciler) clear() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.suspectOrphans = make(map[string]struct{})
}

func (r *affinityReconciler) run(ctx context.Context, sessPool *sess.Pool) {
	defer r.clear()
	timer := time.NewTimer(affinityReconcileInterval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		r.runOneTick(ctx, sessPool)
		timer.Reset(affinityReconcileInterval)
	}
}

func (r *affinityReconciler) runOneTick(ctx context.Context, sessPool *sess.Pool) {
	if !r.checkIsOwner() || ctx.Err() != nil {
		r.clear()
		return
	}
	if sessPool == nil {
		r.clear()
		logutil.DDLLogger().Warn("session pool is unavailable for affinity reconcile")
		return
	}
	sctx, err := sessPool.Get()
	if err != nil {
		r.clear()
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

// reconcileOnce runs one reconciliation pass: it reads PD affinity groups first
// (T1), then reads in-flight DDL jobs, InfoSchema, and pending gc_delete_range
// at a single MVCC StartTS = S so neither forward (CREATE -> ACTIVE -> DROP -> GC)
// nor backward (RECOVER / FLASHBACK: GC -> ACTIVE) transitions can tear.
func (r *affinityReconciler) reconcileOnce(ctx context.Context, sctx sessionctx.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx = kv.WithInternalSourceType(ctx, kv.InternalTxnDDL)

	// Any round that cannot complete orphan classification (PD/KV read errors,
	// unsupported PD, lagging InfoCache, FLASHBACK CLUSTER, repair failure, or
	// deletion suppression) invalidates prior suspectOrphans so two-round
	// confirmation requires two consecutive completed classifications.
	classified := false
	defer func() {
		if !classified {
			r.clear()
		}
	}()
	if !r.checkIsOwner() || ctx.Err() != nil {
		return nil
	}

	codec := r.store.GetCodec()
	// Classic TiDB using an API V2 keyspace writes unprefixed _tidb_t_* group IDs
	// that are indistinguishable from other Classic keyspaces sharing PD.
	if codec != nil && codec.GetKeyspaceMeta() != nil && !label.UseKeyspaceAwareRules(codec) {
		return nil
	}

	// T1: Read all affinity groups from PD in this TiDB instance's namespace.
	allPDGroups, err := affinity.GetGroupsByPrefix(ctx, affinityGroupIDPrefix(codec))
	if err != nil {
		if errors.ErrorEqual(err, affinity.ErrAffinityNotSupported) {
			logutil.DDLLogger().Debug("skip affinity reconcile because PD does not support affinity API", zap.Error(err))
			return nil
		}
		return errors.Trace(err)
	}
	pdGroups := make(map[string]parsedPDGroup, len(allPDGroups))
	for id := range allPDGroups {
		tableID, partitionID, isPartition, ok := ParseAffinityGroupID(codec, id)
		if !ok {
			continue
		}
		pdGroups[id] = parsedPDGroup{
			id:          id,
			tableID:     tableID,
			partitionID: partitionID,
			isPartition: isPartition,
		}
	}
	failpoint.InjectCall("afterAffinityReconcileReadPD")

	if len(pdGroups) == 0 && r.infoCache != nil {
		if latest := r.infoCache.GetLatest(); latest != nil && !hasAffinityTables(latest) {
			return nil
		}
	}

	snap, err := r.loadReconcileSnapshot(ctx, sctx, codec, pdGroups, true, true)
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
	failpoint.InjectCall("afterAffinityReconcileReadInfoSchema")

	candidateMissing := collectMissingGroups(snap.expectedGroups, snap.expectedOwners, pdGroups, snap.inFlight)
	if len(candidateMissing) > 0 {
		abortRound, skipDel, err := r.repairMissingGroups(ctx, sctx, codec, candidateMissing)
		if err != nil {
			return errors.Trace(err)
		}
		if abortRound {
			return nil
		}
		if skipDel {
			snap.inFlight.skipDeletion = true
		}
	}

	if len(pdGroups) == 0 || snap.inFlight.skipDeletion {
		return nil
	}

	unmatched := make([]parsedPDGroup, 0, len(pdGroups))
	for _, info := range pdGroups {
		if isGroupProtectedFromDeletion(info, snap.expectedGroups, snap.inFlight, snap.pendingGC) {
			continue
		}
		unmatched = append(unmatched, info)
	}
	currentOrphans, err := filterClassicOwnedOrphans(ctx, codec, unmatched)
	if err != nil {
		return errors.Trace(err)
	}
	if len(currentOrphans) == 0 {
		r.clear()
		classified = true
		return nil
	}

	// Two-round confirmation: a group must be observed as an orphan in two
	// consecutive rounds before deletion.
	toDelete := make([]string, 0, len(currentOrphans))
	r.mu.Lock()
	if r.suspectOrphans == nil {
		r.suspectOrphans = make(map[string]struct{})
	}
	for id := range r.suspectOrphans {
		if _, stillOrphan := currentOrphans[id]; !stillOrphan {
			delete(r.suspectOrphans, id)
		}
	}
	for id := range currentOrphans {
		if _, seenBefore := r.suspectOrphans[id]; seenBefore {
			toDelete = append(toDelete, id)
		} else {
			r.suspectOrphans[id] = struct{}{}
		}
	}
	r.mu.Unlock()
	classified = true

	if len(toDelete) == 0 {
		return nil
	}

	slices.Sort(toDelete)
	failpoint.InjectCall("beforeAffinityReconcileDeleteGate")
	if err := r.pdGate.lock(ctx); err != nil {
		return errors.Trace(err)
	}
	defer r.pdGate.unlock()
	return errors.Trace(r.deleteOrphansUnderGate(ctx, sctx, codec, pdGroups, toDelete))
}

func (r *affinityReconciler) loadReconcileSnapshot(
	ctx context.Context,
	sctx sessionctx.Context,
	codec tikv.Codec,
	pdGroups map[string]parsedPDGroup,
	needGC bool,
	initial bool,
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
	failpoint.InjectCall("afterAffinityReconcileBeginTxn", initial)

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
	if initial {
		failpoint.InjectCall("afterAffinityReconcileReadDDLJobs")
	}

	neededVer, err := meta.NewReader(contextSnapshot{Snapshot: txn, ctx: ctx}).GetSchemaVersionWithNonEmptyDiff()
	if err != nil {
		return nil, errors.Trace(err)
	}
	is := r.infoCache.GetByVersion(neededVer)
	if is == nil || is.SchemaMetaVersion() != neededVer {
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
	if needGC && !inFlight.skipDeletion && hasUnmatchedPDGroups(pdGroups, expectedGroups, inFlight) {
		pendingGC, err = loadPendingGCPhysicalIDs(ctx, se)
		if err != nil {
			return nil, errors.Trace(err)
		}
	}

	return &reconcileSnapshot{
		schemaSynced:   true,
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
		if _, exists := pdGroups[groupID]; exists {
			continue
		}
		if inFlight.isOwnerMutating(expectedOwners[groupID]) {
			continue
		}
		missing[groupID] = ranges
	}
	return missing
}

func (r *affinityReconciler) repairMissingGroups(
	ctx context.Context,
	sctx sessionctx.Context,
	codec tikv.Codec,
	candidateMissing map[string][]pdhttp.AffinityGroupKeyRange,
) (abortRound, skipDeletion bool, err error) {
	candidateIDs := make([]string, 0, len(candidateMissing))
	for id := range candidateMissing {
		candidateIDs = append(candidateIDs, id)
	}
	slices.Sort(candidateIDs)

	failpoint.InjectCall("beforeAffinityReconcileRepairGate")
	if err := r.pdGate.lock(ctx); err != nil {
		return false, false, err
	}
	defer r.pdGate.unlock()

	gateCtx, cancel := context.WithTimeout(ctx, affinityReconcileGateTimeout)
	defer cancel()

	recheckSnap, err := r.loadReconcileSnapshot(gateCtx, sctx, codec, nil, false, false)
	if err != nil {
		logutil.DDLLogger().Warn("reconcile failed to recheck snapshot before repair", zap.Error(err))
		return false, false, err
	}
	if recheckSnap.inFlight.skipRound || !recheckSnap.schemaSynced {
		return true, false, nil
	}

	toCreateIDs := make([]string, 0, len(candidateIDs))
	for _, id := range candidateIDs {
		if _, stillExpected := recheckSnap.expectedGroups[id]; !stillExpected {
			continue
		}
		if recheckSnap.inFlight.isOwnerMutating(recheckSnap.expectedOwners[id]) {
			continue
		}
		toCreateIDs = append(toCreateIDs, id)
	}
	if len(toCreateIDs) == 0 {
		return false, recheckSnap.inFlight.skipDeletion, nil
	}

	for i := 0; i < len(toCreateIDs); i += affinityReconcileBatchSize {
		if !r.checkIsOwner() {
			logutil.DDLLogger().Info("abort affinity reconcile repair because DDL ownership was lost")
			return true, false, nil
		}
		if err := gateCtx.Err(); err != nil {
			return false, false, err
		}
		end := min(i+affinityReconcileBatchSize, len(toCreateIDs))
		chunkIDs := toCreateIDs[i:end]
		batch := make(map[string][]pdhttp.AffinityGroupKeyRange, len(chunkIDs))
		for _, id := range chunkIDs {
			batch[id] = recheckSnap.expectedGroups[id]
		}
		logutil.DDLLogger().Info("reconcile creating missing affinity groups in PD",
			zap.Int("count", len(batch)))
		if err := affinity.CreateGroupsIfNotExists(gateCtx, batch); err != nil {
			logutil.DDLLogger().Warn("reconcile failed to create missing affinity groups in PD", zap.Error(err))
			return false, false, err
		}
	}
	return false, recheckSnap.inFlight.skipDeletion, nil
}

func (r *affinityReconciler) deleteOrphansUnderGate(
	ctx context.Context,
	sctx sessionctx.Context,
	codec tikv.Codec,
	pdGroups map[string]parsedPDGroup,
	toDelete []string,
) error {
	gateCtx, cancel := context.WithTimeout(ctx, affinityReconcileGateTimeout)
	defer cancel()

	recheckTargets := make(map[string]parsedPDGroup, len(toDelete))
	for _, id := range toDelete {
		recheckTargets[id] = pdGroups[id]
	}

	recheckSnap, err := r.loadReconcileSnapshot(gateCtx, sctx, codec, recheckTargets, true, false)
	if err != nil {
		logutil.DDLLogger().Warn("reconcile failed to recheck snapshot before deleting orphans", zap.Error(err))
		r.clear()
		return errors.Trace(err)
	}
	if recheckSnap.inFlight.skipRound || !recheckSnap.schemaSynced || recheckSnap.inFlight.skipDeletion {
		r.clear()
		return nil
	}

	candidates := make([]parsedPDGroup, 0, len(toDelete))
	skipped := make([]string, 0, len(toDelete))
	for _, id := range toDelete {
		info := pdGroups[id]
		if isGroupProtectedFromDeletion(info, recheckSnap.expectedGroups, recheckSnap.inFlight, recheckSnap.pendingGC) {
			skipped = append(skipped, id)
			continue
		}
		candidates = append(candidates, info)
	}
	owned, err := filterClassicOwnedOrphans(gateCtx, codec, candidates)
	if err != nil {
		logutil.DDLLogger().Warn("reconcile failed to verify orphan affinity group key ranges before deletion", zap.Error(err))
		r.clear()
		return errors.Trace(err)
	}
	filtered := make([]string, 0, len(candidates))
	for _, info := range candidates {
		if _, ok := owned[info.id]; !ok {
			skipped = append(skipped, info.id)
			continue
		}
		filtered = append(filtered, info.id)
	}
	if len(skipped) > 0 {
		r.mu.Lock()
		for _, id := range skipped {
			delete(r.suspectOrphans, id)
		}
		r.mu.Unlock()
	}
	if len(filtered) == 0 {
		return nil
	}

	for i := 0; i < len(filtered); i += affinityReconcileBatchSize {
		if !r.checkIsOwner() {
			logutil.DDLLogger().Info("abort affinity reconcile delete because DDL ownership was lost")
			r.clear()
			return nil
		}
		if err := gateCtx.Err(); err != nil {
			if i == 0 {
				r.clear()
				if ctx.Err() != nil {
					return ctx.Err()
				}
			}
			return err
		}
		end := min(i+affinityReconcileBatchSize, len(filtered))
		chunk := filtered[i:end]
		logutil.DDLLogger().Info("reconcile deleting confirmed orphan affinity groups from PD",
			zap.Strings("groupIDs", chunk))
		if err := affinity.DeleteGroups(gateCtx, chunk); err != nil {
			logutil.DDLLogger().Warn("reconcile failed to delete orphan affinity groups from PD",
				zap.Strings("groupIDs", chunk), zap.Error(err))
			// Keep failed and remaining chunk IDs in suspectOrphans so the next round retries them.
			return err
		}
		r.mu.Lock()
		for _, id := range chunk {
			delete(r.suspectOrphans, id)
		}
		r.mu.Unlock()
	}
	return nil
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
	if len(tableIDs) == 0 ||
		jobType == model.ActionAlterTablePartitioning ||
		jobType == model.ActionRemovePartitioning {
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

func stripKeyspacePrefixForTableKey(key []byte) ([]byte, bool) {
	if len(key) > 0 && key[0] == 't' {
		return key, true
	}
	_, decoded, err := tikv.DecodeKey(key, kvrpcpb.APIVersion_V2)
	if err != nil || len(decoded) == 0 || decoded[0] != 't' {
		return nil, false
	}
	return decoded, true
}

// isIndexDeleteRange reports whether [startKey, endKey) is strictly an index
// range of physicalID (such as DROP INDEX / DROP COLUMN / rolled-back ADD INDEX),
// rather than a retired table/partition range [t<id>, t<id+1>) or a partially
// resumed table range whose end_key is still t<id+1>.
func isIndexDeleteRange(startKey, endKey []byte, physicalID int64) bool {
	sKey, ok := stripKeyspacePrefixForTableKey(startKey)
	if !ok || !tablecodec.IsIndexKey(sKey) {
		return false
	}
	eKey, ok := stripKeyspacePrefixForTableKey(endKey)
	if !ok || !tablecodec.IsIndexKey(eKey) {
		return false
	}
	return tablecodec.DecodeTableID(eKey) == physicalID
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
		startKey, err := hex.DecodeString(row.GetString(0))
		if err != nil {
			return nil, errors.Trace(err)
		}
		endKey, err := hex.DecodeString(row.GetString(1))
		if err != nil {
			return nil, errors.Trace(err)
		}
		physicalID := tablecodec.DecodeTableID(startKey)
		if physicalID <= 0 {
			return nil, errors.Errorf("failed to decode physical table ID from gc_delete_range start_key %q", row.GetString(0))
		}
		if isIndexDeleteRange(startKey, endKey, physicalID) {
			continue
		}
		pendingIDs[physicalID] = struct{}{}
	}
	return pendingIDs, nil
}
