// Copyright 2015 PingCAP, Inc.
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
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl/label"
	"github.com/pingcap/tidb/pkg/ddl/logutil"
	"github.com/pingcap/tidb/pkg/ddl/notifier"
	"github.com/pingcap/tidb/pkg/ddl/placement"
	sess "github.com/pingcap/tidb/pkg/ddl/session"
	"github.com/pingcap/tidb/pkg/domain/affinity"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/autoid"
	"github.com/pingcap/tidb/pkg/meta/metadef"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	field_types "github.com/pingcap/tidb/pkg/parser/types"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/gcutil"
	"github.com/pingcap/tidb/pkg/util/sqlescape"
	"github.com/tikv/client-go/v2/tikv"
	"go.uber.org/zap"
)

const tiflashCheckTiDBHTTPAPIHalfInterval = 2500 * time.Millisecond

const truncateTTLRestoreOldRegistrationLogKey = "truncate_ttl_restore_old_registration_failed"

func (w *worker) cleanupMViewOutOfPlaceCutoverAfterCommit(jobCtx *jobContext, job *model.Job) {
	args, err := model.GetRefreshMaterializedViewCompleteOutOfPlaceCutoverArgs(job)
	if err != nil {
		logutil.DDLLogger().Warn(
			"failed to decode materialized view cutover args for post-commit cleanup",
			zap.Int64("jobID", job.ID),
			zap.Error(err),
		)
		return
	}

	if err := w.deleteMViewRefreshAlertForOutOfPlaceCutover(jobCtx, args.OldMViewID); err != nil {
		logutil.DDLLogger().Warn(
			"failed to delete stale materialized view refresh alert after cutover",
			zap.Int64("tableID", args.OldMViewID),
			zap.Error(err),
		)
	}

	// Stage-1 MVs and MLogs are non-partitioned. Retain their progress until
	// cutover commits, then remove the entries for both retired physical IDs.
	for _, id := range []int64{args.OldMViewID, args.OldMLogID} {
		if id == 0 {
			continue
		}
		if err := infosync.DeleteTiFlashTableSyncProgress(&model.TableInfo{ID: id}); err != nil {
			logutil.DDLLogger().Warn(
				"failed to delete retired table TiFlash sync progress after materialized view cutover",
				zap.Int64("tableID", id),
				zap.Error(err),
			)
		}
	}
}

func repairTableOrViewWithCheck(t *meta.Mutator, job *model.Job, schemaID int64, tbInfo *model.TableInfo) error {
	err := checkTableInfoValid(tbInfo)
	if err != nil {
		job.State = model.JobStateCancelled
		return errors.Trace(err)
	}
	return t.UpdateTable(schemaID, tbInfo)
}

func (w *worker) onDropTableOrView(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	args, err := model.GetDropTableArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return 0, errors.Trace(err)
	}
	jobCtx.jobArgs = args
	tblInfo, err := checkTableExistAndCancelNonExistJob(jobCtx.metaMut, job, job.SchemaID)
	if err != nil {
		return ver, errors.Trace(err)
	}
	if job.Type == model.ActionDropMaterializedViewShadow && tblInfo.MaterializedViewShadow == nil {
		job.State = model.JobStateCancelled
		return ver, dbterror.ErrWrongObject.GenWithStackByArgs(
			job.SchemaName,
			job.TableName,
			"MATERIALIZED VIEW SHADOW TABLE",
		)
	}

	originalState := job.SchemaState
	switch tblInfo.State {
	case model.StatePublic:
		// public -> write only
		if job.Type == model.ActionDropMaterializedView {
			// An owned MLog may have been created after the executor precheck.
			if err = checkBaseTableMaterializedViewDependencyConstraints(tblInfo, "DROP MATERIALIZED VIEW"); err != nil {
				job.State = model.JobStateCancelled
				return ver, errors.Trace(err)
			}
		}
		if job.Type == model.ActionDropTable {
			if err = checkTableMaterializedViewConstraints(nil, tblInfo, "DROP TABLE"); err != nil {
				job.State = model.JobStateCancelled
				return ver, errors.Trace(err)
			}
			err = checkDropTableHasForeignKeyReferredInOwner(jobCtx.infoCache, job, args)
			if err != nil {
				return ver, err
			}
		}
		if job.Type == model.ActionDropTable || job.Type == model.ActionDropMaterializedViewLog {
			err = checkDropMaterializedViewLogHasNoDependentMVs(jobCtx, job, tblInfo)
			if err != nil {
				return ver, err
			}
		}
		if jobCtx.oldDDLCtx != nil && tblInfo.TTLInfo != nil {
			if err := jobCtx.oldDDLCtx.deleteTTLTableFromExternalWorkload(jobCtx.ctx, tblInfo.ID); err != nil {
				return ver, cancelJobOnExternalTTLWorkloadError(job, err)
			}
		}
		tblInfo.State = model.StateWriteOnly
		ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, originalState != tblInfo.State)
		if err != nil {
			return ver, errors.Trace(err)
		}
	case model.StateWriteOnly:
		// write only -> delete only
		tblInfo.State = model.StateDeleteOnly
		ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, originalState != tblInfo.State)
		if err != nil {
			return ver, errors.Trace(err)
		}
	case model.StateDeleteOnly:
		tblInfo.State = model.StateNone
		oldIDs := getPartitionIDs(tblInfo)
		ruleIDs := append(getPartitionRuleIDs(jobCtx.store.GetCodec(), job.SchemaName, tblInfo), label.NewRuleID(jobCtx.store.GetCodec(), job.SchemaName, tblInfo.Name.L, ""))

		args.OldPartitionIDs = oldIDs
		extraInfos, extraErr := updateMaterializedViewBaseInfoOnDrop(jobCtx, job, tblInfo)
		if extraErr != nil {
			return ver, errors.Trace(extraErr)
		}
		ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, originalState != tblInfo.State, extraInfos...)
		if err != nil {
			return ver, errors.Trace(err)
		}
		if err = w.dropMaskingPoliciesOnTable(jobCtx, tblInfo.ID); err != nil {
			return ver, errors.Trace(err)
		}
		metaMut := jobCtx.metaMut
		if tblInfo.IsSequence() {
			if err = metaMut.DropSequence(job.SchemaID, job.TableID); err != nil {
				return ver, errors.Trace(err)
			}
		} else {
			if err = metaMut.DropTableOrView(job.SchemaID, job.TableID); err != nil {
				return ver, errors.Trace(err)
			}
			if err = metaMut.GetAutoIDAccessors(job.SchemaID, job.TableID).Del(); err != nil {
				return ver, errors.Trace(err)
			}
		}
		if tblInfo.TiFlashReplica != nil {
			e := infosync.DeleteTiFlashTableSyncProgress(tblInfo)
			if e != nil {
				logutil.DDLLogger().Error("DeleteTiFlashTableSyncProgress fails", zap.Error(e))
			}
		}
		if tblInfo.MaterializedView != nil {
			if err = w.deleteCreateMaterializedViewRefreshInfo(jobCtx, job.TableID); err != nil {
				return ver, errors.Trace(err)
			}
			if err = w.deleteCreateMaterializedViewRefreshAlert(jobCtx, job.TableID); err != nil {
				logutil.DDLLogger().Warn(
					"drop table/view: failed to delete materialized view refresh alert",
					zap.String("schemaName", job.SchemaName),
					zap.String("tableName", tblInfo.Name.O),
					zap.Int64("mviewID", job.TableID),
					zap.Error(err),
				)
			}
		}
		if tblInfo.MaterializedViewLog != nil {
			if err = w.deleteMaterializedViewLogPurgeInfo(jobCtx, job.TableID); err != nil {
				return ver, errors.Trace(err)
			}
		}
		// Keep placement rules until delete-range GC so flashback/recover can retain
		// the dropped table's placement. doGCPlacementRules removes them later.
		if !tblInfo.IsSequence() && !tblInfo.IsView() {
			dropTableEvent := notifier.NewDropTableEvent(tblInfo)
			err = asyncNotifyEvent(jobCtx, dropTableEvent, job, noSubJob, w.sess)
			if err != nil {
				return ver, errors.Trace(err)
			}
		}

		// Keep affinity groups until delete-range GC so flashback/recover can retain
		// the dropped table's affinity groups. doGCAffinityGroups removes them later.

		// Finish this job.
		job.FinishTableJob(model.JobStateDone, model.StateNone, ver, tblInfo)
		startKey := tablecodec.EncodeTablePrefix(job.TableID)
		job.FillFinishedArgs(&model.DropTableArgs{
			StartKey:        startKey,
			OldPartitionIDs: oldIDs,
			OldRuleIDs:      ruleIDs,
		})
	default:
		return ver, errors.Trace(dbterror.ErrInvalidDDLState.GenWithStackByArgs("table", tblInfo.State))
	}
	job.SchemaState = tblInfo.State
	return ver, errors.Trace(err)
}

func (w *worker) onRecoverTable(jobCtx *jobContext, job *model.Job) (ver int64, err error) {
	args, err := model.GetRecoverArgs(job)
	if err != nil {
		// Invalid arguments, cancel this job.
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	jobCtx.jobArgs = args
	recoverInfo := args.RecoverTableInfos()[0]

	schemaID := recoverInfo.SchemaID
	tblInfo := recoverInfo.TableInfo
	if tblInfo.TTLInfo != nil {
		// force disable TTL job schedule for recovered table
		tblInfo.TTLInfo.Enable = false
	}

	// check GC and safe point
	gcEnable, err := checkGCEnable(w)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}

	err = checkTableNotExists(jobCtx.infoCache, schemaID, tblInfo.Name.L)
	if err != nil {
		if infoschema.ErrDatabaseNotExists.Equal(err) || infoschema.ErrTableExists.Equal(err) {
			job.State = model.JobStateCancelled
		}
		return ver, errors.Trace(err)
	}

	metaMut := jobCtx.metaMut
	err = checkTableIDNotExists(metaMut, schemaID, tblInfo.ID)
	if err != nil {
		if infoschema.ErrDatabaseNotExists.Equal(err) || infoschema.ErrTableExists.Equal(err) {
			job.State = model.JobStateCancelled
		}
		return ver, errors.Trace(err)
	}
	var snapshotMeta meta.Reader = meta.NewReader(w.store.GetSnapshot(kv.NewVersion(recoverInfo.SnapshotTS)))
	failpoint.InjectCall("recoverTableForeignKeySnapshot", recoverInfo, &snapshotMeta)
	if err = checkRecoverTableForeignKeys(jobCtx.infoCache.GetLatest(), job.SchemaName, recoverInfo, snapshotMeta); err != nil {
		// Keep transient snapshot failures retryable by the owner.
		if isPermanentRecoverTableForeignKeyError(err) {
			job.State = model.JobStateCancelled
		}
		return ver, errors.Trace(err)
	}

	// Recover table divide into 2 steps:
	// 1. Check GC enable status, to decided whether enable GC after recover table.
	//     a. Why not disable GC before put the job to DDL job queue?
	//        Think about concurrency problem. If a recover job-1 is doing and already disabled GC,
	//        then, another recover table job-2 check GC enable will get disable before into the job queue.
	//        then, after recover table job-2 finished, the GC will be disabled.
	//     b. Why split into 2 steps? 1 step also can finish this job: check GC -> disable GC -> recover table -> finish job.
	//        What if the transaction commit failed? then, the job will retry, but the GC already disabled when first running.
	//        So, after this job retry succeed, the GC will be disabled.
	// 2. Do recover table job.
	//     a. Check whether GC enabled, if enabled, disable GC first.
	//     b. Check GC safe point. If drop table time if after safe point time, then can do recover.
	//        otherwise, can't recover table, because the records of the table may already delete by gc.
	//     c. Remove GC task of the table from gc_delete_range table.
	//     d. Create table and rebase table auto ID.
	//     e. Finish.
	switch tblInfo.State {
	case model.StateNone:
		// none -> write only
		// check GC enable and update flag.
		if gcEnable {
			args.CheckFlag = recoverCheckFlagEnableGC
		} else {
			args.CheckFlag = recoverCheckFlagDisableGC
		}
		job.FillArgs(args)

		job.SchemaState = model.StateWriteOnly
		tblInfo.State = model.StateWriteOnly
	case model.StateWriteOnly:
		// write only -> public
		// do recover table.
		if gcEnable {
			err = disableGC(w)
			if err != nil {
				job.State = model.JobStateCancelled
				return ver, errors.Errorf("disable gc failed, try again later. err: %v", err)
			}
		}
		if err = setRecoverGCBarrier(jobCtx.stepCtx, w, job.ID, recoverInfo.SnapshotTS); err != nil {
			job.State = model.JobStateCancelled
			return ver, errors.Trace(err)
		}
		renewCtx, stopBarrierRenew, barrierRenewErr := startRecoverGCBarrierRenewer(jobCtx.stepCtx, w, job.ID, recoverInfo.SnapshotTS)
		defer stopBarrierRenew()
		origStepCtx := jobCtx.stepCtx
		jobCtx.stepCtx = renewCtx
		defer func() {
			jobCtx.stepCtx = origStepCtx
		}()
		// check GC safe point
		err = checkSafePoint(w, recoverInfo.SnapshotTS)
		if err != nil {
			job.State = model.JobStateCancelled
			return ver, cancelOnRecoverBarrierRenewErr(job, barrierRenewErr, err)
		}
		if err = w.removeRecoverGCDeleteRange(jobCtx, recoverInfo.DropJobID); err != nil {
			return ver, cancelOnRecoverBarrierRenewErr(job, barrierRenewErr, err)
		}
		ver, err = w.recoverTable(jobCtx, metaMut, job, recoverInfo)
		if err != nil {
			return ver, cancelOnRecoverBarrierRenewErr(job, barrierRenewErr, err)
		}
		if err = cancelOnRecoverBarrierRenewErr(job, barrierRenewErr, nil); err != nil {
			return ver, err
		}
		tableInfo := tblInfo.Clone()
		tableInfo.State = model.StatePublic
		tableInfo.UpdateTS = metaMut.StartTS

		var tids []int64
		if recoverInfo.TableInfo.GetPartitionInfo() != nil {
			tids = getPartitionIDs(recoverInfo.TableInfo)
			tids = append(tids, recoverInfo.TableInfo.ID)
		} else {
			tids = []int64{recoverInfo.TableInfo.ID}
		}
		args.AffectedPhysicalIDs = tids
		ver, err = updateVersionAndTableInfo(jobCtx, job, tableInfo, true)
		if err != nil {
			return ver, cancelOnRecoverBarrierRenewErr(job, barrierRenewErr, err)
		}
		tblInfo.State = model.StatePublic
		tblInfo.UpdateTS = metaMut.StartTS
		// Finish this job.
		job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)
	default:
		return ver, dbterror.ErrInvalidDDLState.GenWithStackByArgs("table", tblInfo.State)
	}
	return ver, nil
}

func (w *worker) removeRecoverGCDeleteRange(jobCtx *jobContext, dropJobID int64) error {
	if dropJobID == 0 {
		return nil
	}
	// Remove dropped DDL job entries from gc_delete_range in the same metadata
	// transaction so a rollback restores the delete-range entries.
	var err error
	if w.sess != nil {
		err = w.delRangeManager.removeFromGCDeleteRangeWithSession(jobCtx.stepCtx, w.sess.Session(), dropJobID)
	} else {
		err = w.delRangeManager.removeFromGCDeleteRange(jobCtx.stepCtx, dropJobID)
	}
	return errors.Trace(err)
}

func (w *worker) recoverTable(
	jobCtx *jobContext,
	t *meta.Mutator,
	job *model.Job,
	recoverInfo *model.RecoverTableInfo,
) (ver int64, err error) {
	ctx := jobCtx.stepCtx
	if err := w.restoreMaskingPoliciesForRecoveredTable(jobCtx, recoverInfo); err != nil {
		return ver, err
	}
	tableRuleID, partRuleIDs, oldRuleIDs, oldRules, err := getOldLabelRules(w.store.GetCodec(), recoverInfo.TableInfo, recoverInfo.OldSchemaName, recoverInfo.OldTableName)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Wrapf(err, "failed to get old label rules from PD")
	}
	err = clearTablePlacementAndBundles(ctx, recoverInfo.TableInfo)
	if err != nil {
		return ver, errors.Trace(err)
	}

	tableInfo := recoverInfo.TableInfo.Clone()
	tableInfo.State = model.StatePublic
	tableInfo.UpdateTS = t.StartTS
	err = t.CreateTableAndSetAutoID(recoverInfo.SchemaID, tableInfo, recoverInfo.AutoIDs)
	if err != nil {
		return ver, errors.Trace(err)
	}

	failpoint.Inject("mockRecoverTableCommitErr", func(val failpoint.Value) {
		if val.(bool) && atomic.CompareAndSwapUint32(&mockRecoverTableCommitErrOnce, 0, 1) {
			err = failpoint.Enable(`tikvclient/mockCommitErrorOpt`, "return(true)")
			if err != nil {
				return
			}
		}
	})

	err = updateLabelRules(w.store.GetCodec(), job.SchemaName, recoverInfo.TableInfo, oldRules, tableRuleID, partRuleIDs, oldRuleIDs, recoverInfo.TableInfo.ID)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Wrapf(err, "failed to update the label rule to PD")
	}

	return ver, nil
}

func clearTablePlacementAndBundles(ctx context.Context, tblInfo *model.TableInfo) error {
	failpoint.Inject("mockClearTablePlacementAndBundlesErr", func() {
		failpoint.Return(errors.New("mock error for clearTablePlacementAndBundles"))
	})
	var bundles []*placement.Bundle
	if tblInfo.PlacementPolicyRef != nil {
		tblInfo.PlacementPolicyRef = nil
		bundles = append(bundles, placement.NewBundle(tblInfo.ID))
	}

	if tblInfo.Partition != nil {
		for i := range tblInfo.Partition.Definitions {
			par := &tblInfo.Partition.Definitions[i]
			if par.PlacementPolicyRef != nil {
				par.PlacementPolicyRef = nil
				bundles = append(bundles, placement.NewBundle(par.ID))
			}
		}
	}

	if len(bundles) == 0 {
		return nil
	}

	return infosync.PutRuleBundlesWithDefaultRetry(ctx, bundles)
}

// mockRecoverTableCommitErrOnce uses to make sure
// `mockRecoverTableCommitErr` only mock error once.
var mockRecoverTableCommitErrOnce uint32

func enableGC(w *worker) error {
	ctx, err := w.sessPool.Get()
	if err != nil {
		return errors.Trace(err)
	}
	defer w.sessPool.Put(ctx)

	return gcutil.EnableGC(ctx)
}

func disableGC(w *worker) error {
	ctx, err := w.sessPool.Get()
	if err != nil {
		return errors.Trace(err)
	}
	defer w.sessPool.Put(ctx)

	return gcutil.DisableGC(ctx)
}

func checkGCEnable(w *worker) (enable bool, err error) {
	ctx, err := w.sessPool.Get()
	if err != nil {
		return false, errors.Trace(err)
	}
	defer w.sessPool.Put(ctx)

	return gcutil.CheckGCEnable(ctx)
}

func checkSafePoint(w *worker, snapshotTS uint64) error {
	ctx, err := w.sessPool.Get()
	if err != nil {
		return errors.Trace(err)
	}
	defer w.sessPool.Put(ctx)

	return gcutil.ValidateSnapshot(ctx, snapshotTS)
}

const recoverGCBarrierTTL = time.Hour

var recoverGCBarrierRenewInterval = recoverGCBarrierTTL / 2

func recoverGCBarrierID(keyspaceID uint32, jobID int64) string {
	return fmt.Sprintf("ddl-recover-%d-%d", keyspaceID, jobID)
}

func isGCBarrierUnimplementedErr(err error) bool {
	return err != nil && strings.Contains(err.Error(), "Unimplemented")
}

// setRecoverGCBarrier pins PD's GC safe point at snapshotTS for the store's keyspace
// so Unified GC (which ignores mysql.tidb tikv_gc_enable) cannot collect ranges
// belonging to the table/schema being recovered.
func setRecoverGCBarrier(ctx context.Context, w *worker, jobID int64, snapshotTS uint64) error {
	pdStore, ok := w.store.(kv.StorageWithPD)
	if !ok || pdStore.GetPDClient() == nil {
		return nil
	}
	keyspaceID := uint32(w.store.GetCodec().GetKeyspaceID())
	gcClient := pdStore.GetPDClient().GetGCStatesClient(keyspaceID)
	if _, err := gcClient.SetGCBarrier(ctx, recoverGCBarrierID(keyspaceID, jobID), snapshotTS, recoverGCBarrierTTL); err != nil {
		if !kerneltype.IsNextGen() && isGCBarrierUnimplementedErr(err) {
			logutil.DDLLogger().Warn("PD does not support SetGCBarrier, skip setting recover GC barrier",
				zap.Int64("jobID", jobID), zap.Error(err))
			return nil
		}
		return errors.Trace(err)
	}
	return nil
}

// startRecoverGCBarrierRenewer periodically renews the recovery GC barrier in
// the background so long-running preparation or metadata scans cannot outlive
// recoverGCBarrierTTL. Callers must invoke stop before returning so renewal
// cannot race with barrier deletion.
func startRecoverGCBarrierRenewer(
	parentCtx context.Context,
	w *worker,
	jobID int64,
	snapshotTS uint64,
) (context.Context, func(), func() error) {
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	if w == nil || w.store == nil {
		return parentCtx, func() {}, func() error { return nil }
	}
	pdStore, ok := w.store.(kv.StorageWithPD)
	if !ok || pdStore.GetPDClient() == nil {
		return parentCtx, func() {}, func() error { return nil }
	}

	interval := recoverGCBarrierRenewInterval
	if interval <= 0 {
		interval = recoverGCBarrierTTL / 2
	}

	workCtx, cancelWork := context.WithCancelCause(parentCtx)
	callCtx, cancelCall := context.WithCancel(parentCtx)
	stopCh := make(chan struct{})
	var (
		wg       sync.WaitGroup
		stopOnce sync.Once
		errMu    sync.Mutex
		renewErr error
	)
	getErr := func() error {
		errMu.Lock()
		defer errMu.Unlock()
		return renewErr
	}
	setErr := func(err error) {
		errMu.Lock()
		if renewErr == nil {
			renewErr = err
		}
		errMu.Unlock()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-stopCh:
				return
			case <-parentCtx.Done():
				return
			case <-ticker.C:
				if err := setRecoverGCBarrier(callCtx, w, jobID, snapshotTS); err != nil {
					select {
					case <-stopCh:
						return
					default:
					}
					if parentCtx.Err() != nil {
						return
					}
					setErr(err)
					cancelWork(err)
					return
				}
			}
		}
	}()

	stop := func() {
		stopOnce.Do(func() {
			close(stopCh)
			cancelCall()
			wg.Wait()
			cancelWork(nil)
		})
	}
	return workCtx, stop, getErr
}

func cancelOnRecoverBarrierRenewErr(job *model.Job, barrierRenewErr func() error, fallbackErr error) error {
	if renewErr := barrierRenewErr(); renewErr != nil {
		job.State = model.JobStateCancelled
		return errors.Trace(renewErr)
	}
	return errors.Trace(fallbackErr)
}

func deleteRecoverGCBarrier(ctx context.Context, w *worker, jobID int64) error {
	pdStore, ok := w.store.(kv.StorageWithPD)
	if !ok || pdStore.GetPDClient() == nil {
		return nil
	}
	keyspaceID := uint32(w.store.GetCodec().GetKeyspaceID())
	gcClient := pdStore.GetPDClient().GetGCStatesClient(keyspaceID)
	if _, err := gcClient.DeleteGCBarrier(ctx, recoverGCBarrierID(keyspaceID, jobID)); err != nil {
		if !kerneltype.IsNextGen() && isGCBarrierUnimplementedErr(err) {
			return nil
		}
		return errors.Trace(err)
	}
	return nil
}

func getTable(r autoid.Requirement, schemaID int64, tblInfo *model.TableInfo) (table.Table, error) {
	allocs := autoid.NewAllocatorsFromTblInfo(r, schemaID, tblInfo)
	tbl, err := table.TableFromMeta(allocs, tblInfo)
	return tbl, errors.Trace(err)
}

// GetTableInfoAndCancelFaultJob is exported for test.
func GetTableInfoAndCancelFaultJob(t *meta.Mutator, job *model.Job, schemaID int64) (*model.TableInfo, error) {
	tblInfo, err := checkTableExistAndCancelNonExistJob(t, job, schemaID)
	if err != nil {
		return nil, errors.Trace(err)
	}

	if tblInfo.State != model.StatePublic {
		job.State = model.JobStateCancelled
		return nil, dbterror.ErrInvalidDDLState.GenWithStack("table %s is not in public, but %s", tblInfo.Name, tblInfo.State)
	}

	return tblInfo, nil
}

func checkTableExistAndCancelNonExistJob(t *meta.Mutator, job *model.Job, schemaID int64) (*model.TableInfo, error) {
	tblInfo, err := getTableInfo(t, job.TableID, schemaID)
	if err == nil {
		// Check if table name is renamed.
		if job.TableName != "" && tblInfo.Name.L != job.TableName && job.Type != model.ActionRepairTable {
			job.State = model.JobStateCancelled
			return nil, infoschema.ErrTableNotExists.GenWithStackByArgs(job.SchemaName, job.TableName)
		}
		return tblInfo, nil
	}
	if infoschema.ErrDatabaseNotExists.Equal(err) || infoschema.ErrTableNotExists.Equal(err) {
		job.State = model.JobStateCancelled
	}
	return nil, err
}

func getTableInfoAndCancelNonExistJob(t *meta.Mutator, job *model.Job, tableID, schemaID int64) (*model.TableInfo, error) {
	tblInfo, err := getTableInfo(t, tableID, schemaID)
	if err != nil {
		if infoschema.ErrDatabaseNotExists.Equal(err) || infoschema.ErrTableNotExists.Equal(err) {
			job.State = model.JobStateCancelled
		}
		return nil, err
	}
	return tblInfo, nil
}

func getTableInfo(t *meta.Mutator, tableID, schemaID int64) (*model.TableInfo, error) {
	// Check this table's database.
	tblInfo, err := t.GetTable(schemaID, tableID)
	if err != nil {
		if meta.ErrDBNotExists.Equal(err) {
			return nil, errors.Trace(infoschema.ErrDatabaseNotExists.GenWithStackByArgs(
				fmt.Sprintf("(Schema ID %d)", schemaID),
			))
		}
		return nil, errors.Trace(err)
	}

	// Check the table.
	if tblInfo == nil {
		return nil, errors.Trace(infoschema.ErrTableNotExists.GenWithStackByArgs(
			fmt.Sprintf("(Schema ID %d)", schemaID),
			fmt.Sprintf("(Table ID %d)", tableID),
		))
	}
	return tblInfo, nil
}

// onTruncateTable delete old table meta, and creates a new table identical to old table except for table ID.
// As all the old data is encoded with old table ID, it can not be accessed anymore.
// A delete-range task will be enqueued to delete the old data.
func (w *worker) onTruncateTable(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	schemaID := job.SchemaID
	args, err := model.GetTruncateTableArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	jobCtx.jobArgs = args
	metaMut := jobCtx.metaMut
	tblInfo, err := GetTableInfoAndCancelFaultJob(metaMut, job, schemaID)
	if err != nil {
		return ver, errors.Trace(err)
	}
	if tblInfo.IsView() || tblInfo.IsSequence() {
		job.State = model.JobStateCancelled
		return ver, infoschema.ErrTableNotExists.GenWithStackByArgs(job.SchemaName, tblInfo.Name.O)
	}
	if err = checkTableMaterializedViewConstraints(nil, tblInfo, "TRUNCATE TABLE"); err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	// Copy the old tableInfo for later usage.
	oldTblInfo := tblInfo.Clone()
	err = checkTruncateTableHasForeignKeyReferredInOwner(jobCtx.infoCache, job, tblInfo, args.FKCheck)
	if err != nil {
		return ver, err
	}
	pi := tblInfo.GetPartitionInfo()
	if tblInfo.Affinity != nil &&
		tblInfo.Affinity.Level == ast.TableAffinityLevelPartition && pi != nil &&
		len(args.NewPartitionIDs) < len(pi.Definitions) {
		// Reserve additional IDs and persist them with the job before creating
		// external groups. A failed truncate must not retain rolled-back IDs.
		moreIDs, err := metaMut.GenGlobalIDs(len(pi.Definitions) - len(args.NewPartitionIDs))
		if err != nil {
			return ver, errors.Trace(err)
		}
		args.NewPartitionIDs = append(args.NewPartitionIDs, moreIDs...)
		job.FillArgs(args)
		return 0, nil
	}
	if jobCtx.oldDDLCtx != nil {
		if err := w.truncateTTLTableInExternalWorkload(jobCtx.ctx, job, oldTblInfo, args.NewTableID); err != nil {
			return ver, err
		}
	}
	err = metaMut.DropTableOrView(schemaID, tblInfo.ID)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	err = metaMut.GetAutoIDAccessors(schemaID, tblInfo.ID).Del()
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	failpoint.Inject("truncateTableErr", func(val failpoint.Value) {
		if val.(bool) {
			job.State = model.JobStateCancelled
			failpoint.Return(ver, errors.New("occur an error after dropping table"))
		}
	})

	// Clear the TiFlash replica progress from ETCD.
	if tblInfo.TiFlashReplica != nil {
		e := infosync.DeleteTiFlashTableSyncProgress(tblInfo)
		if e != nil {
			logutil.DDLLogger().Error("DeleteTiFlashTableSyncProgress fails", zap.Error(e))
		}
	}

	var (
		oldPartitionIDs []int64
		newPartitionIDs = args.NewPartitionIDs
	)
	if tblInfo.GetPartitionInfo() != nil {
		oldPartitionIDs = getPartitionIDs(tblInfo)
		// We use the new partition ID because all the old data is encoded with the old partition ID, it can not be accessed anymore.
		newPartitionIDs, err = truncateTableByReassignPartitionIDs(metaMut, tblInfo, newPartitionIDs)
		if err != nil {
			return ver, errors.Trace(err)
		}
	}

	if pi := tblInfo.GetPartitionInfo(); pi != nil {
		oldIDs := make([]int64, 0, len(oldPartitionIDs))
		newIDs := make([]int64, 0, len(oldPartitionIDs))
		newDefs := pi.Definitions
		for i := range oldPartitionIDs {
			newDef := &newDefs[i]
			newID := newDef.ID
			if newDef.PlacementPolicyRef != nil {
				oldIDs = append(oldIDs, oldPartitionIDs[i])
				newIDs = append(newIDs, newID)
			}
		}
		args.OldPartIDsWithPolicy = oldIDs
		args.NewPartIDsWithPolicy = newIDs
	}

	tableRuleID, partRuleIDs, _, oldRules, err := getOldLabelRules(jobCtx.store.GetCodec(), tblInfo, job.SchemaName, tblInfo.Name.L)
	if err != nil {
		job.State = model.JobStateCancelled
		return 0, errors.Wrapf(err, "failed to get old label rules from PD")
	}

	err = updateLabelRules(jobCtx.store.GetCodec(), job.SchemaName, tblInfo, oldRules, tableRuleID, partRuleIDs, []string{}, args.NewTableID)
	if err != nil {
		job.State = model.JobStateCancelled
		return 0, errors.Wrapf(err, "failed to update the label rule to PD")
	}

	// Clear the TiFlash replica available status.
	if tblInfo.TiFlashReplica != nil {
		// Set PD rules for TiFlash
		if pi := tblInfo.GetPartitionInfo(); pi != nil {
			if e := infosync.ConfigureTiFlashPDForPartitions(true, &pi.Definitions, tblInfo.TiFlashReplica.Count, &tblInfo.TiFlashReplica.LocationLabels, tblInfo.ID); e != nil {
				logutil.DDLLogger().Error("ConfigureTiFlashPDForPartitions fails", zap.Error(err))
				job.State = model.JobStateCancelled
				return ver, errors.Trace(e)
			}
		} else {
			if e := infosync.ConfigureTiFlashPDForTable(args.NewTableID, tblInfo.TiFlashReplica.Count, &tblInfo.TiFlashReplica.LocationLabels); e != nil {
				logutil.DDLLogger().Error("ConfigureTiFlashPDForTable fails", zap.Error(err))
				job.State = model.JobStateCancelled
				return ver, errors.Trace(e)
			}
		}
		tblInfo.TiFlashReplica.AvailablePartitionIDs = nil
		tblInfo.TiFlashReplica.Available = false
	}

	tblInfo.ID = args.NewTableID

	// Rebind policies before publishing replacement placement rules to PD.
	if err := w.updateMaskingPolicyTableID(jobCtx, oldTblInfo.ID, tblInfo.ID); err != nil {
		return ver, err
	}

	// build table & partition bundles if any.
	bundles, err := placement.NewFullTableBundles(metaMut, tblInfo)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}

	err = infosync.PutRuleBundlesWithDefaultRetry(context.TODO(), bundles)
	if err != nil {
		job.State = model.JobStateCancelled
		return 0, errors.Wrapf(err, "failed to notify PD the placement rules")
	}

	err = metaMut.CreateTableOrView(schemaID, tblInfo)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}

	failpoint.Inject("mockTruncateTableUpdateVersionError", func(val failpoint.Value) {
		if val.(bool) {
			failpoint.Return(ver, errors.New("mock update version error"))
		}
	})

	var scatterScope string
	if val, ok := job.GetSystemVars(vardef.TiDBScatterRegion); ok {
		scatterScope = val
	}
	preSplitAndScatterTable(w.sess.Context, jobCtx.store, tblInfo, scatterScope)

	// Create new affinity groups first (critical operation - must succeed).
	// They keep the balance policies of the groups they replace.
	// If the job is cancelled, deleteAffinityGroupsOfCancelledJob deletes the
	// replacement groups, including groups PD created before it failed.
	if tblInfo.Affinity != nil {
		inheritPolicyFrom := affinityPolicySourcesOfTruncateTable(jobCtx.store.GetCodec(), oldTblInfo, tblInfo)
		if err = createReplacementAffinityGroupsInPD(jobCtx, tblInfo, inheritPolicyFrom); err != nil {
			job.State = model.JobStateCancelled
			return ver, errors.Trace(err)
		}
	}
	// Keep the old table's affinity groups until delete-range GC removes them
	// after the GC safe point, so flashback/recover can retain them.

	ver, err = updateSchemaVersion(jobCtx, job)
	if err != nil {
		return ver, errors.Trace(err)
	}
	truncateTableEvent := notifier.NewTruncateTableEvent(tblInfo, oldTblInfo)
	err = asyncNotifyEvent(jobCtx, truncateTableEvent, job, noSubJob, w.sess)
	if err != nil {
		return ver, errors.Trace(err)
	}

	job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)
	// see truncateTableByReassignPartitionIDs for why they might change.
	args.OldPartitionIDs = oldPartitionIDs
	args.NewPartitionIDs = newPartitionIDs
	job.FillFinishedArgs(args)
	return ver, nil
}

func (w *worker) truncateTTLTableInExternalWorkload(
	ctx context.Context,
	job *model.Job,
	oldTblInfo *model.TableInfo,
	newTableID int64,
) error {
	if oldTblInfo.TTLInfo == nil {
		return nil
	}
	if err := w.deleteTTLTableFromExternalWorkload(ctx, oldTblInfo.ID); err != nil {
		return cancelJobOnExternalTTLWorkloadError(job, err)
	}
	if oldTblInfo.TTLInfo.Enable {
		newTTLTableInfo := oldTblInfo.Clone()
		newTTLTableInfo.ID = newTableID
		if err := w.registerTTLTableToExternalWorkload(ctx, newTTLTableInfo); err != nil {
			if compensateErr := w.registerTTLTableToExternalWorkload(ctx, oldTblInfo); compensateErr != nil {
				logutil.DDLLogger().Warn("truncate TTL external workload compensation failed",
					zap.String("keyword", truncateTTLRestoreOldRegistrationLogKey),
					zap.Int64("oldTableID", oldTblInfo.ID),
					zap.Int64("newTableID", newTTLTableInfo.ID),
					zap.Error(compensateErr),
					zap.NamedError("registerNewTableErr", err))
			}
			return cancelJobOnExternalTTLWorkloadError(job, err)
		}
	}
	return nil
}

func onRebaseAutoIncrementIDType(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	return onRebaseAutoID(jobCtx, job, autoid.AutoIncrementType)
}

func onRebaseAutoRandomType(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	return onRebaseAutoID(jobCtx, job, autoid.AutoRandomType)
}

func onRebaseAutoID(jobCtx *jobContext, job *model.Job, tp autoid.AllocatorType) (ver int64, _ error) {
	args, err := model.GetRebaseAutoIDArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}

	schemaID := job.SchemaID
	newBase, force := args.NewBase, args.Force

	tblInfo, err := GetTableInfoAndCancelFaultJob(jobCtx.metaMut, job, schemaID)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}

	tbl, err := getTable(jobCtx.getAutoIDRequirement(), schemaID, tblInfo)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}

	if !force {
		newBaseTemp, err := adjustNewBaseToNextGlobalID(nil, tbl, tp, newBase)
		if err != nil {
			return ver, errors.Trace(err)
		}
		if newBase != newBaseTemp {
			job.Warning = toTError(fmt.Errorf("Can't reset AUTO_INCREMENT to %d without FORCE option, using %d instead",
				newBase, newBaseTemp,
			))
		}
		newBase = newBaseTemp
	}

	if tp == autoid.AutoIncrementType {
		tblInfo.AutoIncID = newBase
	} else {
		tblInfo.AutoRandID = newBase
	}

	if alloc := tbl.Allocators(nil).Get(tp); alloc != nil {
		// The next value to allocate is `newBase`.
		newEnd := newBase - 1
		if force {
			err = alloc.ForceRebase(newEnd)
		} else {
			err = alloc.Rebase(context.Background(), newEnd, false)
		}
		if err != nil {
			job.State = model.JobStateCancelled
			return ver, errors.Trace(err)
		}
	}
	ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
	if err != nil {
		return ver, errors.Trace(err)
	}
	job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)
	return ver, nil
}

func onModifyTableAutoIDCache(jobCtx *jobContext, job *model.Job) (int64, error) {
	args, err := model.GetModifyTableAutoIDCacheArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return 0, errors.Trace(err)
	}

	tblInfo, err := GetTableInfoAndCancelFaultJob(jobCtx.metaMut, job, job.SchemaID)
	if err != nil {
		return 0, errors.Trace(err)
	}

	tblInfo.AutoIDCache = args.NewCache
	ver, err := updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
	if err != nil {
		return ver, errors.Trace(err)
	}
	job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)
	return ver, nil
}

func (w *worker) onShardRowID(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	args, err := model.GetShardRowIDArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}

	shardRowIDBits := args.ShardRowIDBits
	tblInfo, err := GetTableInfoAndCancelFaultJob(jobCtx.metaMut, job, job.SchemaID)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	if shardRowIDBits < tblInfo.ShardRowIDBits {
		tblInfo.ShardRowIDBits = shardRowIDBits
	} else {
		tbl, err := getTable(jobCtx.getAutoIDRequirement(), job.SchemaID, tblInfo)
		if err != nil {
			return ver, errors.Trace(err)
		}
		err = verifyNoOverflowShardBits(w.sessPool, tbl, shardRowIDBits)
		if err != nil {
			job.State = model.JobStateCancelled
			return ver, err
		}
		tblInfo.ShardRowIDBits = shardRowIDBits
		// MaxShardRowIDBits use to check the overflow of auto ID.
		tblInfo.MaxShardRowIDBits = shardRowIDBits
	}
	ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)
	return ver, nil
}

func verifyNoOverflowShardBits(s *sess.Pool, tbl table.Table, shardRowIDBits uint64) error {
	if shardRowIDBits == 0 {
		return nil
	}
	ctx, err := s.Get()
	if err != nil {
		return errors.Trace(err)
	}
	defer s.Put(ctx)
	// Check next global max auto ID first.
	autoIncID, err := tbl.Allocators(ctx.GetTableCtx()).Get(autoid.RowIDAllocType).NextGlobalAutoID()
	if err != nil {
		return errors.Trace(err)
	}
	if tables.OverflowShardBits(autoIncID, shardRowIDBits, autoid.RowIDBitLength, true) {
		return autoid.ErrAutoincReadFailed.GenWithStack("shard_row_id_bits %d will cause next global auto ID %v overflow", shardRowIDBits, autoIncID)
	}
	return nil
}

func (w *worker) onRenameTable(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	args, err := model.GetRenameTableArgs(job)
	if err != nil {
		// Invalid arguments, cancel this job.
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	jobCtx.jobArgs = args

	oldSchemaID, oldSchemaName, tableName := args.OldSchemaID, args.OldSchemaName, args.NewTableName
	if job.SchemaState == model.StatePublic {
		return finishJobRenameTable(jobCtx, job)
	}
	newSchemaID := job.SchemaID
	err = checkTableNotExists(jobCtx.infoCache, newSchemaID, tableName.L)
	if err != nil {
		if infoschema.ErrDatabaseNotExists.Equal(err) || infoschema.ErrTableExists.Equal(err) {
			job.State = model.JobStateCancelled
		}
		return ver, errors.Trace(err)
	}

	metaMut := jobCtx.metaMut
	tblInfo, err := GetTableInfoAndCancelFaultJob(metaMut, job, oldSchemaID)
	if err != nil {
		return ver, errors.Trace(err)
	}
	oldTableName := tblInfo.Name
	ver, err = checkAndRenameTables(jobCtx, metaMut, job, tblInfo, args)
	if err != nil {
		return ver, errors.Trace(err)
	}
	fkh := newForeignKeyHelper()
	err = adjustForeignKeyChildTableInfoAfterRenameTable(jobCtx.infoCache, metaMut,
		job, &fkh, tblInfo, oldSchemaName, oldTableName, tableName, newSchemaID)
	if err != nil {
		return ver, errors.Trace(err)
	}
	// Update masking policy names after table rename.
	is := jobCtx.infoCache.GetLatest()
	newDB, ok := is.SchemaByID(newSchemaID)
	if !ok {
		job.State = model.JobStateCancelled
		return ver, infoschema.ErrDatabaseNotExists.GenWithStackByArgs(fmt.Sprintf("schema-ID: %v", newSchemaID))
	}
	if err = w.updateMaskingPolicyNamesAfterRename(jobCtx, tblInfo.ID,
		oldSchemaName, newDB.Name, oldTableName, tableName); err != nil {
		return ver, errors.Wrapf(err, "failed to update masking policy names after table rename")
	}
	ver, err = updateSchemaVersion(jobCtx, job, fkh.getLoadedTables()...)
	if err != nil {
		return ver, errors.Trace(err)
	}
	job.SchemaState = model.StatePublic
	return ver, nil
}

func (w *worker) onRenameTables(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	args, err := model.GetRenameTablesArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	jobCtx.jobArgs = args

	if job.SchemaState == model.StatePublic {
		return finishJobRenameTables(jobCtx, job)
	}

	fkh := newForeignKeyHelper()
	metaMut := jobCtx.metaMut
	is := jobCtx.infoCache.GetLatest()
	firstRenameByTableID := make(map[int64]*model.RenameTableArgs)
	finalRenameByTableID := make(map[int64]*model.RenameTableArgs)
	renamedTableByID := make(map[int64]schemaIDAndTableInfo)
	for _, info := range args.RenameTableInfos {
		job.TableID = info.TableID
		job.TableName = info.OldTableName.L
		tblInfo, err := GetTableInfoAndCancelFaultJob(metaMut, job, info.OldSchemaID)
		if err != nil {
			return ver, errors.Trace(err)
		}
		ver, err := checkAndRenameTables(jobCtx, metaMut, job, tblInfo, info)
		if err != nil {
			return ver, errors.Trace(err)
		}
		if _, ok := firstRenameByTableID[info.TableID]; !ok {
			firstRenameByTableID[info.TableID] = info
		}
		finalRenameByTableID[info.TableID] = info
		renamedTableByID[info.TableID] = schemaIDAndTableInfo{schemaID: info.NewSchemaID, tblInfo: tblInfo}
	}
	err = adjustForeignKeyChildTableInfoAfterRenameTables(
		is, metaMut, &fkh, firstRenameByTableID, finalRenameByTableID, renamedTableByID)
	if err != nil {
		return ver, errors.Trace(err)
	}
	// A table can be renamed more than once in one statement. Policy rows are
	// keyed by table ID, so write each table's final schema and table name once.
	for tableID, info := range finalRenameByTableID {
		newDB, ok := is.SchemaByID(info.NewSchemaID)
		if !ok {
			job.State = model.JobStateCancelled
			return ver, infoschema.ErrDatabaseNotExists.GenWithStackByArgs(fmt.Sprintf("schema-ID: %v", info.NewSchemaID))
		}
		err = w.updateMaskingPolicyNamesAfterRename(jobCtx, tableID,
			info.OldSchemaName, newDB.Name, info.OldTableName, info.NewTableName)
		if err != nil {
			return ver, errors.Wrapf(err, "failed to update masking policy names after table rename")
		}
	}

	ver, err = updateSchemaVersion(jobCtx, job, fkh.getLoadedTables()...)
	if err != nil {
		return ver, errors.Trace(err)
	}
	job.SchemaState = model.StatePublic
	return ver, nil
}

func checkAndRenameTables(jobCtx *jobContext, t *meta.Mutator, job *model.Job, tblInfo *model.TableInfo, args *model.RenameTableArgs) (ver int64, _ error) {
	err := t.DropTableOrView(args.OldSchemaID, tblInfo.ID)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}

	failpoint.Inject("renameTableErr", func(val failpoint.Value) {
		if valStr, ok := val.(string); ok {
			if args.NewTableName.L == valStr {
				job.State = model.JobStateCancelled
				failpoint.Return(ver, errors.New("occur an error after renaming table"))
			}
		}
	})

	oldTableName := tblInfo.Name
	tableRuleID, partRuleIDs, oldRuleIDs, oldRules, err := getOldLabelRules(jobCtx.store.GetCodec(), tblInfo, args.OldSchemaName.L, oldTableName.L)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Wrapf(err, "failed to get old label rules from PD")
	}

	if tblInfo.AutoIDSchemaID == 0 && args.NewSchemaID != args.OldSchemaID {
		// The auto id is referenced by a schema id + table id
		// Table ID is not changed between renames, but schema id can change.
		// To allow concurrent use of the auto id during rename, keep the auto id
		// by always reference it with the schema id it was originally created in.
		tblInfo.AutoIDSchemaID = args.OldSchemaID
	}
	if args.NewSchemaID == tblInfo.AutoIDSchemaID {
		// Back to the original schema id, no longer needed.
		tblInfo.AutoIDSchemaID = 0
	}

	err = moveSepAutoIncIDOnCrossDBRename(t, tblInfo, args.OldSchemaID, args.NewSchemaID)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}

	tblInfo.Name = args.NewTableName
	// Renaming preserves the table ID, so advance its revision to invalidate
	// cached plans that depend on the previous name-to-ID binding.
	tblInfo.Revision++
	err = t.CreateTableOrView(args.NewSchemaID, tblInfo)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}

	newDBInfo, err := t.GetDatabase(args.NewSchemaID)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	err = updateLabelRules(jobCtx.store.GetCodec(), newDBInfo.Name.L, tblInfo, oldRules, tableRuleID, partRuleIDs, oldRuleIDs, tblInfo.ID)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Wrapf(err, "failed to update the label rule to PD")
	}

	return ver, nil
}

func moveSepAutoIncIDOnCrossDBRename(t *meta.Mutator, tblInfo *model.TableInfo, oldSchemaID, newSchemaID int64) error {
	if oldSchemaID == newSchemaID || !tblInfo.SepAutoInc() || tblInfo.GetAutoIncrementColInfo() == nil {
		return nil
	}

	oldAutoIncID := t.GetAutoIDAccessors(oldSchemaID, tblInfo.ID).IncrementID(model.TableInfoVersion5)
	newAutoIncID := t.GetAutoIDAccessors(newSchemaID, tblInfo.ID).IncrementID(model.TableInfoVersion5)
	oldBase, err := oldAutoIncID.Get()
	if err != nil {
		return errors.Trace(err)
	}
	newBase, err := newAutoIncID.Get()
	if err != nil {
		return errors.Trace(err)
	}

	if err := newAutoIncID.Put(maxAutoIDBase(oldBase, newBase, tblInfo.IsAutoIncColUnsigned())); err != nil {
		return errors.Trace(err)
	}
	// Del skips the write when the key does not exist. Force the old key into
	// the transaction buffer first so the final delete leaves a tombstone and
	// conflicts with a concurrent first refill that observed the table in the
	// old database. Without this write conflict, that refill could commit after
	// the rename and resurrect the old allocator key from zero.
	if err := oldAutoIncID.Put(oldBase); err != nil {
		return errors.Trace(err)
	}
	return errors.Trace(oldAutoIncID.Del())
}

func maxAutoIDBase(a, b int64, isUnsigned bool) int64 {
	if isUnsigned {
		if uint64(a) >= uint64(b) {
			return a
		}
		return b
	}
	if a >= b {
		return a
	}
	return b
}

func adjustForeignKeyChildTableInfoAfterRenameTable(
	infoCache *infoschema.InfoCache, t *meta.Mutator, job *model.Job,
	fkh *foreignKeyHelper, tblInfo *model.TableInfo,
	oldSchemaName, oldTableName, newTableName ast.CIStr, newSchemaID int64) error {
	if !vardef.EnableForeignKey.Load() {
		return nil
	}
	is := infoCache.GetLatest()
	newDB, ok := is.SchemaByID(newSchemaID)
	if !ok {
		job.State = model.JobStateCancelled
		return infoschema.ErrDatabaseNotExists.GenWithStackByArgs(fmt.Sprintf("schema-ID: %v", newSchemaID))
	}
	referredFKs := is.GetTableReferredForeignKeys(oldSchemaName.L, oldTableName.L)
	if len(referredFKs) == 0 {
		return nil
	}
	fkh.addLoadedTable(oldSchemaName.L, oldTableName.L, newDB.ID, tblInfo)
	err := adjustReferredForeignKeysAfterRename(is, t, fkh, referredFKs, newDB.Name, newTableName)
	if err != nil {
		return err
	}
	return updateLoadedForeignKeyTables(t, fkh)
}

func adjustForeignKeyChildTableInfoAfterRenameTables(
	is infoschema.InfoSchema,
	t *meta.Mutator,
	fkh *foreignKeyHelper,
	firstRenameByTableID, finalRenameByTableID map[int64]*model.RenameTableArgs,
	renamedTableByID map[int64]schemaIDAndTableInfo,
) error {
	if !vardef.EnableForeignKey.Load() {
		return nil
	}

	// The InfoSchema referred-FK map describes table names before the statement.
	// Register each renamed object under its original name, but point to the
	// TableInfo at its final location so child tables renamed earlier in the same
	// statement are updated in place.
	for tableID, firstRename := range firstRenameByTableID {
		renamedTable := renamedTableByID[tableID]
		fkh.addLoadedTable(firstRename.OldSchemaName.L, firstRename.OldTableName.L,
			renamedTable.schemaID, renamedTable.tblInfo)
	}

	for tableID, firstRename := range firstRenameByTableID {
		referredFKs := is.GetTableReferredForeignKeys(firstRename.OldSchemaName.L, firstRename.OldTableName.L)
		if len(referredFKs) == 0 {
			continue
		}
		finalRename := finalRenameByTableID[tableID]
		newDB, ok := is.SchemaByID(finalRename.NewSchemaID)
		if !ok {
			return infoschema.ErrDatabaseNotExists.GenWithStackByArgs(fmt.Sprintf("schema-ID: %v", finalRename.NewSchemaID))
		}
		if err := adjustReferredForeignKeysAfterRename(
			is, t, fkh, referredFKs, newDB.Name, finalRename.NewTableName); err != nil {
			return err
		}
	}
	return updateLoadedForeignKeyTables(t, fkh)
}

func adjustReferredForeignKeysAfterRename(
	is infoschema.InfoSchema,
	t *meta.Mutator,
	fkh *foreignKeyHelper,
	referredFKs []*model.ReferredFKInfo,
	newSchemaName, newTableName ast.CIStr,
) error {
	for _, referredFK := range referredFKs {
		childTableInfo, err := fkh.getTableFromStorage(is, t, referredFK.ChildSchema, referredFK.ChildTable)
		if err != nil {
			if infoschema.ErrTableNotExists.Equal(err) || infoschema.ErrDatabaseNotExists.Equal(err) {
				continue
			}
			return err
		}
		childFKInfo := model.FindFKInfoByName(childTableInfo.tblInfo.ForeignKeys, referredFK.ChildFKName.L)
		if childFKInfo == nil {
			continue
		}
		childFKInfo.RefSchema = newSchemaName
		childFKInfo.RefTable = newTableName
	}
	return nil
}

func updateLoadedForeignKeyTables(t *meta.Mutator, fkh *foreignKeyHelper) error {
	for _, info := range fkh.loaded {
		err := updateTable(t, info.schemaID, info.tblInfo, false)
		if err != nil {
			return err
		}
	}
	return nil
}

// We split the renaming table job into two steps:
// 1. rename table and update the schema version.
// 2. update the job state to JobStateDone.
// This is the requirement from TiCDC because
//   - it uses the job state to check whether the DDL is finished.
//   - there is a gap between schema reloading and job state updating:
//     when the job state is updated to JobStateDone, before the new schema reloaded,
//     there may be DMLs that use the old schema.
//   - TiCDC cannot handle the DMLs that use the old schema, because
//     the commit TS of the DMLs are greater than the job state updating TS.
func finishJobRenameTable(jobCtx *jobContext, job *model.Job) (int64, error) {
	tblInfo, err := getTableInfo(jobCtx.metaMut, job.TableID, job.SchemaID)
	if err != nil {
		job.State = model.JobStateCancelled
		return 0, errors.Trace(err)
	}
	// Before updating the schema version, we need to reset the old schema ID to new schema ID, so that
	// the table info can be dropped normally in `ApplyDiff`. This is because renaming table requires two
	// schema versions to complete.
	args := jobCtx.jobArgs.(*model.RenameTableArgs)
	args.OldSchemaIDForSchemaDiff = job.SchemaID

	ver, err := updateSchemaVersion(jobCtx, job)
	if err != nil {
		return ver, errors.Trace(err)
	}
	job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)
	return ver, nil
}

func finishJobRenameTables(jobCtx *jobContext, job *model.Job) (int64, error) {
	args := jobCtx.jobArgs.(*model.RenameTablesArgs)
	infos := args.RenameTableInfos
	tblSchemaIDs := make(map[int64]int64, len(infos))
	for _, info := range infos {
		tblSchemaIDs[info.TableID] = info.NewSchemaID
	}
	tblInfos := make([]*model.TableInfo, 0, len(infos))
	for _, info := range infos {
		tblID := info.TableID
		tblInfo, err := getTableInfo(jobCtx.metaMut, tblID, tblSchemaIDs[tblID])
		if err != nil {
			job.State = model.JobStateCancelled
			return 0, errors.Trace(err)
		}
		tblInfos = append(tblInfos, tblInfo)
	}
	// Before updating the schema version, we need to reset the old schema ID to new schema ID, so that
	// the table info can be dropped normally in `ApplyDiff`. This is because renaming table requires two
	// schema versions to complete.
	for _, info := range infos {
		info.OldSchemaIDForSchemaDiff = info.NewSchemaID
	}
	ver, err := updateSchemaVersion(jobCtx, job)
	if err != nil {
		return ver, errors.Trace(err)
	}
	job.FinishMultipleTableJob(model.JobStateDone, model.StatePublic, ver, tblInfos)
	return ver, nil
}

func onModifyTableComment(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	args, err := model.GetModifyTableCommentArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}

	tblInfo, err := GetTableInfoAndCancelFaultJob(jobCtx.metaMut, job, job.SchemaID)
	if err != nil {
		return ver, errors.Trace(err)
	}

	tblInfo.Comment = args.Comment
	ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
	if err != nil {
		return ver, errors.Trace(err)
	}
	job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)
	return ver, nil
}

func isColumnAffectedByCharsetConversion(col *model.ColumnInfo, toCharset, toCollate string) bool {
	return col != nil && col.State == model.StatePublic && field_types.HasCharset(&col.FieldType) &&
		(!strings.EqualFold(col.GetCharset(), toCharset) || !strings.EqualFold(col.GetCollate(), toCollate))
}

func precheckModifyTableCharsetAndCollate(_ *worker, jobCtx *jobContext, job *model.Job) (bool, error) {
	_, _, err := checkModifyTableCharsetAndCollate(jobCtx, job)
	return false, err
}

func checkModifyTableCharsetAndCollate(jobCtx *jobContext, job *model.Job) (*model.TableInfo, *model.ModifyTableCharsetAndCollateArgs, error) {
	args, err := model.GetModifyTableCharsetAndCollateArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return nil, nil, errors.Trace(err)
	}
	toCharset, toCollate, needsOverwriteCols := args.ToCharset, args.ToCollate, args.NeedsOverwriteCols
	metaMut := jobCtx.metaMut
	dbInfo, err := checkSchemaExistAndCancelNotExistJob(metaMut, job)
	if err != nil {
		return nil, nil, errors.Trace(err)
	}

	tblInfo, err := GetTableInfoAndCancelFaultJob(metaMut, job, job.SchemaID)
	if err != nil {
		return nil, nil, errors.Trace(err)
	}

	// double check.
	_, err = checkAlterTableCharset(tblInfo, dbInfo, toCharset, toCollate, needsOverwriteCols)
	if err != nil {
		job.State = model.JobStateCancelled
		return nil, nil, errors.Trace(err)
	}

	return tblInfo, args, nil
}

func (w *worker) onModifyTableCharsetAndCollate(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	tblInfo, args, err := checkModifyTableCharsetAndCollate(jobCtx, job)
	if err != nil {
		return ver, err
	}
	toCharset, toCollate, needsOverwriteCols := args.ToCharset, args.ToCollate, args.NeedsOverwriteCols
	var affectedColumnIDs map[int64]struct{}
	if needsOverwriteCols {
		// Preceding DROP sub-jobs have already made their columns non-public
		// in this transaction. The parent must keep these writes revertible
		// until the policy check passes.
		affectedColumnIDs = make(map[int64]struct{})
		for _, col := range tblInfo.Columns {
			if isColumnAffectedByCharsetConversion(col, toCharset, toCollate) {
				affectedColumnIDs[col.ID] = struct{}{}
			}
		}
	}
	if len(affectedColumnIDs) > 0 {
		policies, err := w.getMaskingPoliciesByTableIDFromSysTable(jobCtx.stepCtx, tblInfo.ID)
		if err != nil {
			return ver, errors.Trace(err)
		}
		for _, policy := range policies {
			if _, affected := affectedColumnIDs[policy.ColumnID]; affected {
				job.State = model.JobStateCancelled
				return ver, dbterror.ErrUnsupportedModifyColumn.GenWithStackByArgs("masked column charset/collation change is forbidden")
			}
		}
	}

	tblInfo.Charset = toCharset
	tblInfo.Collate = toCollate

	if needsOverwriteCols {
		// update column charset.
		for _, col := range tblInfo.Columns {
			if field_types.HasCharset(&col.FieldType) {
				col.SetCharset(toCharset)
				col.SetCollate(toCollate)
			} else {
				col.SetCharset(charset.CharsetBin)
				col.SetCollate(charset.CharsetBin)
			}
		}
	}

	ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
	if err != nil {
		return ver, errors.Trace(err)
	}
	job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)
	return ver, nil
}

func (w *worker) onSetTableFlashReplica(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	args, err := model.GetSetTiFlashReplicaArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	replicaInfo := args.TiflashReplica

	failpoint.Inject("forceSetTiFlashReplicaSkipColumnarStorageGate", func() {
		args.SkipColumnarStorageGate = true
	})

	tblInfo, err := GetTableInfoAndCancelFaultJob(jobCtx.metaMut, job, job.SchemaID)
	if err != nil {
		return ver, errors.Trace(err)
	}

	// Ban setting replica count for tables in system database.
	if metadef.IsMemOrSysDB(job.SchemaName) {
		return ver, errors.Trace(dbterror.ErrUnsupportedTiFlashOperationForSysOrMemTable)
	}

	// Check the validity of the replica count. For example, not exceeding the tiflash store count.
	err = w.checkTiFlashReplicaCount(replicaInfo.Count)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}

	err = w.checkColumnarStorageEnabled(replicaInfo.Count, args.SkipColumnarStorageGate)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}

	// A column may have been added since the statement's check.
	if replicaInfo.Count > 0 {
		if err = isTableTiFlashSupported(ast.NewCIStr(job.SchemaName), tblInfo); err != nil {
			job.State = model.JobStateCancelled
			return ver, errors.Trace(err)
		}
	}

	// We should check this first, in order to avoid creating redundant DDL jobs.
	if pi := tblInfo.GetPartitionInfo(); pi != nil {
		logutil.DDLLogger().Info("Set TiFlash replica pd rule for partitioned table", zap.Int64("tableID", tblInfo.ID))
		if e := infosync.ConfigureTiFlashPDForPartitions(false, &pi.Definitions, replicaInfo.Count, &replicaInfo.Labels, tblInfo.ID); e != nil {
			job.State = model.JobStateCancelled
			return ver, errors.Trace(e)
		}
		// Partitions that in adding mid-state. They have high priorities, so we should set accordingly pd rules.
		if e := infosync.ConfigureTiFlashPDForPartitions(true, &pi.AddingDefinitions, replicaInfo.Count, &replicaInfo.Labels, tblInfo.ID); e != nil {
			job.State = model.JobStateCancelled
			return ver, errors.Trace(e)
		}
	} else {
		logutil.DDLLogger().Info("Set TiFlash replica pd rule", zap.Int64("tableID", tblInfo.ID))
		if e := infosync.ConfigureTiFlashPDForTable(tblInfo.ID, replicaInfo.Count, &replicaInfo.Labels); e != nil {
			job.State = model.JobStateCancelled
			return ver, errors.Trace(e)
		}
	}

	if replicaInfo.Count > 0 {
		available := false
		if args.ResetAvailable {
			// Reset the available field to false. This is required when fixing the placement rules after native BR.
			// Because the `available` field may be true after native BR restore, but the user should wait before
			// TiFlash peers are rebuilt.
			available = false
		} else if tblInfo.TiFlashReplica != nil {
			// If there is already TiFlash replica info, we should keep the Available field.
			// For example, during the process of increasing the number of TiFlash replicas from 2 to 3,
			// or decreasing it from 3 to 2, if the `available` field of the original TiFlash replica
			// is already `True`, its value remains unchanged. In this case, the optimizer can still choose
			// to route queries to TiFlash for execution, avoiding any impact on service continuity.
			available = tblInfo.TiFlashReplica.Available
		}
		tblInfo.TiFlashReplica = &model.TiFlashReplicaInfo{
			Count:          replicaInfo.Count,
			LocationLabels: replicaInfo.Labels,
			Available:      available,
		}
	} else {
		if tblInfo.TiFlashReplica != nil {
			err = infosync.DeleteTiFlashTableSyncProgress(tblInfo)
			if err != nil {
				logutil.DDLLogger().Error("DeleteTiFlashTableSyncProgress fails", zap.Error(err))
			}
		}
		tblInfo.TiFlashReplica = nil
	}

	ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
	if err != nil {
		return ver, errors.Trace(err)
	}
	job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)
	return ver, nil
}

func (w *worker) checkTiFlashReplicaCount(replicaCount uint64) error {
	ctx, err := w.sessPool.Get()
	if err != nil {
		return errors.Trace(err)
	}
	defer w.sessPool.Put(ctx)

	return checkTiFlashReplicaCount(ctx, replicaCount)
}

func (w *worker) checkColumnarStorageEnabled(replicaCount uint64, skipColumnarStorageGate bool) error {
	// Removing TiFlash replica or skipping the gate (e.g. placement-rule repair)
	// does not require tidb_columnar_storage_enabled to be enabled.
	if replicaCount == 0 || skipColumnarStorageGate {
		return nil
	}
	ctx, err := w.sessPool.Get()
	if err != nil {
		return errors.Trace(err)
	}
	defer w.sessPool.Put(ctx)

	return checkColumnarStorageEnabled(ctx)
}

func (w *worker) checkCreateTableColumnarStorage(job *model.Job, tbInfo *model.TableInfo) error {
	if tbInfo.TiFlashReplica == nil {
		return nil
	}
	err := w.checkColumnarStorageEnabled(tbInfo.TiFlashReplica.Count, false)
	if err != nil {
		job.State = model.JobStateCancelled
		if tableHasColumnarIndex(tbInfo) {
			return wrapColumnarStorageGateForColumnarIndex(err)
		}
		return err
	}
	return nil
}

func onUpdateTiFlashReplicaStatus(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	args, err := model.GetUpdateTiFlashReplicaStatusArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	available, physicalID := args.Available, args.PhysicalID

	tblInfo, err := GetTableInfoAndCancelFaultJob(jobCtx.metaMut, job, job.SchemaID)
	if err != nil {
		return ver, errors.Trace(err)
	}
	if tblInfo.TiFlashReplica == nil || (tblInfo.ID == physicalID && tblInfo.TiFlashReplica.Available == available) ||
		(tblInfo.ID != physicalID && available == tblInfo.TiFlashReplica.IsPartitionAvailable(physicalID)) {
		job.State = model.JobStateCancelled
		return ver, errors.Errorf("the replica available status of table %s is already updated", tblInfo.Name.String())
	}

	if tblInfo.ID == physicalID {
		tblInfo.TiFlashReplica.Available = available
	} else if pi := tblInfo.GetPartitionInfo(); pi != nil {
		// Partition replica become available.
		if available {
			allAvailable := true
			for _, p := range pi.Definitions {
				if p.ID == physicalID {
					tblInfo.TiFlashReplica.AvailablePartitionIDs = append(tblInfo.TiFlashReplica.AvailablePartitionIDs, physicalID)
				}
				allAvailable = allAvailable && tblInfo.TiFlashReplica.IsPartitionAvailable(p.ID)
			}
			tblInfo.TiFlashReplica.Available = allAvailable
		} else {
			// Partition replica become unavailable.
			for i, id := range tblInfo.TiFlashReplica.AvailablePartitionIDs {
				if id == physicalID {
					newIDs := tblInfo.TiFlashReplica.AvailablePartitionIDs[:i]
					newIDs = append(newIDs, tblInfo.TiFlashReplica.AvailablePartitionIDs[i+1:]...)
					tblInfo.TiFlashReplica.AvailablePartitionIDs = newIDs
					tblInfo.TiFlashReplica.Available = false
					logutil.DDLLogger().Info("TiFlash replica become unavailable", zap.Int64("tableID", tblInfo.ID), zap.Int64("partitionID", id))
					break
				}
			}
		}
	} else {
		job.State = model.JobStateCancelled
		return ver, errors.Errorf("unknown physical ID %v in table %v", physicalID, tblInfo.Name.O)
	}

	if tblInfo.TiFlashReplica.Available {
		logutil.DDLLogger().Info("TiFlash replica available", zap.Int64("tableID", tblInfo.ID))
	}
	ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
	if err != nil {
		return ver, errors.Trace(err)
	}
	job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)
	return ver, nil
}

// checking using cached info schema should be enough, as:
//   - we will reload schema until success when become the owner
//   - existing tables are correctly checked in the first place
//   - we calculate job dependencies before running jobs, so there will not be 2
//     jobs creating same table running concurrently.
//
// if there are 2 owners A and B, we have 2 consecutive jobs J1 and J2 which
// are creating the same table T. those 2 jobs might be running concurrently when
// A sees J1 first and B sees J2 first. But for B sees J2 first, J1 must already
// be done and synced, and been deleted from tidb_ddl_job table, as we are querying
// jobs in the order of job id. During syncing J1, B should have synced the schema
// with the latest schema version, so when B runs J2, below check will see the table
// T already exists, and J2 will fail.
func checkTableNotExists(infoCache *infoschema.InfoCache, schemaID int64, tableName string) error {
	is := infoCache.GetLatest()
	return checkTableNotExistsFromInfoSchema(is, schemaID, tableName)
}

func checkConstraintNamesNotExists(t *meta.Mutator, schemaID int64, constraints []*model.ConstraintInfo) error {
	if len(constraints) == 0 {
		return nil
	}
	return t.IterTables(schemaID, func(tb *model.TableInfo) error {
		for _, constraint := range constraints {
			if constraint.State != model.StateWriteOnly {
				if constraintInfo := tb.FindConstraintInfoByName(constraint.Name.L); constraintInfo != nil {
					return infoschema.ErrCheckConstraintDupName.GenWithStackByArgs(constraint.Name.L)
				}
			}
		}
		return nil
	})
}

func checkTableIDNotExists(t *meta.Mutator, schemaID, tableID int64) error {
	tbl, err := t.GetTable(schemaID, tableID)
	if err != nil {
		if meta.ErrDBNotExists.Equal(err) {
			return infoschema.ErrDatabaseNotExists.GenWithStackByArgs("")
		}
		return errors.Trace(err)
	}
	if tbl != nil {
		return infoschema.ErrTableExists.GenWithStackByArgs(tbl.Name)
	}
	return nil
}

func checkTableNotExistsFromInfoSchema(is infoschema.InfoSchema, schemaID int64, tableName string) error {
	// Check this table's database.
	schema, ok := is.SchemaByID(schemaID)
	if !ok {
		return infoschema.ErrDatabaseNotExists.GenWithStackByArgs("")
	}
	if is.TableExists(schema.Name, ast.NewCIStr(tableName)) {
		return infoschema.ErrTableExists.GenWithStackByArgs(tableName)
	}
	return nil
}

// updateVersionAndTableInfoWithCheck checks table info validate and updates the schema version and the table information
func updateVersionAndTableInfoWithCheck(jobCtx *jobContext, job *model.Job, tblInfo *model.TableInfo, shouldUpdateVer bool, multiInfos ...schemaIDAndTableInfo) (
	ver int64, err error) {
	err = checkTableInfoValid(tblInfo)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	for _, info := range multiInfos {
		err = checkTableInfoValid(info.tblInfo)
		if err != nil {
			job.State = model.JobStateCancelled
			return ver, errors.Trace(err)
		}
	}
	return updateVersionAndTableInfo(jobCtx, job, tblInfo, shouldUpdateVer, multiInfos...)
}

// updateVersionAndTableInfo updates the schema version and the table information.
func updateVersionAndTableInfo(jobCtx *jobContext, job *model.Job, tblInfo *model.TableInfo, shouldUpdateVer bool, multiInfos ...schemaIDAndTableInfo) (
	ver int64, err error) {
	failpoint.Inject("mockUpdateVersionAndTableInfoErr", func(val failpoint.Value) {
		switch val.(int) {
		case 1:
			failpoint.Return(ver, errors.New("mock update version and tableInfo error"))
		case 2:
			// We change it cancelled directly here, because we want to get the original error with the job id appended.
			// The job ID will be used to get the job from history queue and we will assert it's args.
			job.State = model.JobStateCancelled
			failpoint.Return(ver, errors.New("mock update version and tableInfo error, jobID="+strconv.Itoa(int(job.ID))))
		default:
		}
	})
	if shouldUpdateVer && (job.MultiSchemaInfo == nil || !job.MultiSchemaInfo.SkipVersion) {
		ver, err = updateSchemaVersion(jobCtx, job, multiInfos...)
		if err != nil {
			return 0, errors.Trace(err)
		}
	}

	needUpdateTs := tblInfo.State == model.StatePublic &&
		job.Type != model.ActionTruncateTable &&
		job.Type != model.ActionTruncateTablePartition &&
		job.Type != model.ActionRenameTable &&
		job.Type != model.ActionRenameTables &&
		job.Type != model.ActionExchangeTablePartition

	err = updateTable(jobCtx.metaMut, job.SchemaID, tblInfo, needUpdateTs)
	if err != nil {
		return 0, errors.Trace(err)
	}
	for _, info := range multiInfos {
		err = updateTable(jobCtx.metaMut, info.schemaID, info.tblInfo, needUpdateTs)
		if err != nil {
			return 0, errors.Trace(err)
		}
	}
	if jobCtx.multiSchemaDiff != nil {
		SetSchemaDiffForMultiInfos(jobCtx.multiSchemaDiff, multiInfos...)
	}
	return ver, nil
}

func updateTable(t *meta.Mutator, schemaID int64, tblInfo *model.TableInfo, needUpdateTs bool) error {
	if needUpdateTs {
		tblInfo.UpdateTS = t.StartTS
	}
	return t.UpdateTable(schemaID, tblInfo)
}

type schemaIDAndTableInfo struct {
	schemaID int64
	tblInfo  *model.TableInfo
}

func onRepairTable(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	schemaID := job.SchemaID
	metaMut := jobCtx.metaMut
	args, err := model.GetRepairTableArgs(job)
	if err != nil {
		// Invalid arguments, cancel this job.
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}

	tblInfo := args.TableInfo
	tblInfo.State = model.StateNone

	// Check the old DB and old table exist.
	_, err = GetTableInfoAndCancelFaultJob(metaMut, job, schemaID)
	if err != nil {
		return ver, errors.Trace(err)
	}

	// When in repair mode, the repaired table in a server is not access to user,
	// the table after repairing will be removed from repair list. Other server left
	// behind alive may need to restart to get the latest schema version.
	ver, err = updateSchemaVersion(jobCtx, job)
	if err != nil {
		return ver, errors.Trace(err)
	}
	switch tblInfo.State {
	case model.StateNone:
		// none -> public
		tblInfo.State = model.StatePublic
		tblInfo.UpdateTS = metaMut.StartTS
		err = repairTableOrViewWithCheck(metaMut, job, schemaID, tblInfo)
		if err != nil {
			return ver, errors.Trace(err)
		}
		// Finish this job.
		job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)
		return ver, nil
	default:
		return ver, dbterror.ErrInvalidDDLState.GenWithStackByArgs("table", tblInfo.State)
	}
}

func onAlterTableAttributes(jobCtx *jobContext, job *model.Job) (ver int64, err error) {
	args, err := model.GetAlterTableAttributesArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return 0, errors.Trace(err)
	}

	tblInfo, err := GetTableInfoAndCancelFaultJob(jobCtx.metaMut, job, job.SchemaID)
	if err != nil {
		return 0, err
	}

	if len(args.LabelRule.Labels) == 0 {
		patch := label.NewRulePatch([]*label.Rule{}, []string{args.LabelRule.ID})
		err = infosync.UpdateLabelRules(jobCtx.stepCtx, patch)
	} else {
		labelRule := label.Rule(*args.LabelRule)
		err = infosync.PutLabelRule(jobCtx.stepCtx, &labelRule)
	}
	if err != nil {
		job.State = model.JobStateCancelled
		return 0, errors.Wrapf(err, "failed to notify PD the label rules")
	}
	ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
	if err != nil {
		return ver, errors.Trace(err)
	}
	job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)

	return ver, nil
}

func onAlterTablePartitionAttributes(jobCtx *jobContext, job *model.Job) (ver int64, err error) {
	args, err := model.GetAlterTablePartitionArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return 0, errors.Trace(err)
	}
	partitionID, rule := args.PartitionID, args.LabelRule
	tblInfo, err := GetTableInfoAndCancelFaultJob(jobCtx.metaMut, job, job.SchemaID)
	if err != nil {
		return 0, err
	}

	ptInfo := tblInfo.GetPartitionInfo()
	if ptInfo.GetNameByID(partitionID) == "" {
		job.State = model.JobStateCancelled
		return 0, errors.Trace(table.ErrUnknownPartition.GenWithStackByArgs("drop?", tblInfo.Name.O))
	}

	if len(rule.Labels) == 0 {
		patch := label.NewRulePatch([]*label.Rule{}, []string{rule.ID})
		err = infosync.UpdateLabelRules(context.TODO(), patch)
	} else {
		labelRule := label.Rule(*rule)
		err = infosync.PutLabelRule(context.TODO(), &labelRule)
	}
	if err != nil {
		job.State = model.JobStateCancelled
		return 0, errors.Wrapf(err, "failed to notify PD the label rules")
	}
	ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
	if err != nil {
		return ver, errors.Trace(err)
	}
	job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)

	return ver, nil
}

func onAlterTablePartitionPlacement(jobCtx *jobContext, job *model.Job) (ver int64, err error) {
	args, err := model.GetAlterTablePartitionArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return 0, errors.Trace(err)
	}
	partitionID, policyRefInfo := args.PartitionID, args.PolicyRefInfo
	metaMut := jobCtx.metaMut
	tblInfo, err := GetTableInfoAndCancelFaultJob(metaMut, job, job.SchemaID)
	if err != nil {
		return 0, err
	}

	ptInfo := tblInfo.GetPartitionInfo()
	var partitionDef *model.PartitionDefinition
	definitions := ptInfo.Definitions
	oldPartitionEnablesPlacement := false
	for i := range definitions {
		if partitionID == definitions[i].ID {
			def := &definitions[i]
			oldPartitionEnablesPlacement = def.PlacementPolicyRef != nil
			def.PlacementPolicyRef = policyRefInfo
			partitionDef = &definitions[i]
			break
		}
	}

	if partitionDef == nil {
		job.State = model.JobStateCancelled
		return 0, errors.Trace(table.ErrUnknownPartition.GenWithStackByArgs("drop?", tblInfo.Name.O))
	}

	ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
	if err != nil {
		return ver, errors.Trace(err)
	}

	if _, err = checkPlacementPolicyRefValidAndCanNonValidJob(metaMut, job, partitionDef.PlacementPolicyRef); err != nil {
		return ver, errors.Trace(err)
	}

	bundle, err := placement.NewPartitionBundle(metaMut, *partitionDef)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}

	if bundle == nil && oldPartitionEnablesPlacement {
		bundle = placement.NewBundle(partitionDef.ID)
	}

	// Send the placement bundle to PD.
	if bundle != nil {
		err = infosync.PutRuleBundlesWithDefaultRetry(context.TODO(), []*placement.Bundle{bundle})
	}

	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Wrapf(err, "failed to notify PD the placement rules")
	}

	job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)
	return ver, nil
}

func onAlterTablePlacement(jobCtx *jobContext, job *model.Job) (ver int64, err error) {
	args, err := model.GetAlterTablePlacementArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return 0, errors.Trace(err)
	}
	policyRefInfo := args.PlacementPolicyRef
	metaMut := jobCtx.metaMut
	tblInfo, err := GetTableInfoAndCancelFaultJob(metaMut, job, job.SchemaID)
	if err != nil {
		return 0, err
	}

	if _, err = checkPlacementPolicyRefValidAndCanNonValidJob(metaMut, job, policyRefInfo); err != nil {
		return 0, errors.Trace(err)
	}

	oldTableEnablesPlacement := tblInfo.PlacementPolicyRef != nil
	tblInfo.PlacementPolicyRef = policyRefInfo
	ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
	if err != nil {
		return ver, errors.Trace(err)
	}

	bundle, err := placement.NewTableBundle(metaMut, tblInfo)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}

	if bundle == nil && oldTableEnablesPlacement {
		bundle = placement.NewBundle(tblInfo.ID)
	}

	// Send the placement bundle to PD.
	if bundle != nil {
		err = infosync.PutRuleBundlesWithDefaultRetry(context.TODO(), []*placement.Bundle{bundle})
	}

	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}

	job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)

	return ver, nil
}

func getOldLabelRules(codec tikv.Codec, tblInfo *model.TableInfo, oldSchemaName, oldTableName string) (tableRuleID string, partRuleIDs, oldRuleIDs []string, oldRules map[string]*label.Rule, err error) {
	tableRuleID = label.NewRuleID(codec, oldSchemaName, oldTableName, "")
	oldRuleIDs = []string{tableRuleID}
	if tblInfo.GetPartitionInfo() != nil {
		for _, def := range tblInfo.GetPartitionInfo().Definitions {
			partRuleIDs = append(partRuleIDs, label.NewRuleID(codec, oldSchemaName, oldTableName, def.Name.L))
		}
	}

	oldRuleIDs = append(oldRuleIDs, partRuleIDs...)
	oldRules, err = infosync.GetLabelRules(context.TODO(), oldRuleIDs)
	return tableRuleID, partRuleIDs, oldRuleIDs, oldRules, err
}

func updateLabelRules(codec tikv.Codec, newSchemaName string, tblInfo *model.TableInfo, oldRules map[string]*label.Rule, tableRuleID string, partRuleIDs, oldRuleIDs []string, tID int64) error {
	if oldRules == nil {
		return nil
	}
	var newRules []*label.Rule
	if tblInfo.GetPartitionInfo() != nil {
		for idx, def := range tblInfo.GetPartitionInfo().Definitions {
			if r, ok := oldRules[partRuleIDs[idx]]; ok {
				newRules = append(newRules, r.Clone().Reset(codec, newSchemaName, tblInfo.Name.L, def.Name.L, def.ID))
			}
		}
	}
	ids := []int64{tID}
	if r, ok := oldRules[tableRuleID]; ok {
		if tblInfo.GetPartitionInfo() != nil {
			for _, def := range tblInfo.GetPartitionInfo().Definitions {
				ids = append(ids, def.ID)
			}
		}
		newRules = append(newRules, r.Clone().Reset(codec, newSchemaName, tblInfo.Name.L, "", ids...))
	}

	patch := label.NewRulePatch(newRules, oldRuleIDs)
	return infosync.UpdateLabelRules(context.TODO(), patch)
}

func onAlterCacheTable(jobCtx *jobContext, job *model.Job) (ver int64, err error) {
	tbInfo, err := GetTableInfoAndCancelFaultJob(jobCtx.metaMut, job, job.SchemaID)
	if err != nil {
		return 0, errors.Trace(err)
	}
	// If the table is already in the cache state
	if tbInfo.TableCacheStatusType == model.TableCacheStatusEnable {
		job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tbInfo)
		return ver, nil
	}

	if tbInfo.TempTableType != model.TempTableNone {
		return ver, errors.Trace(dbterror.ErrOptOnTemporaryTable.GenWithStackByArgs("alter temporary table cache"))
	}

	if tbInfo.Partition != nil {
		return ver, errors.Trace(dbterror.ErrOptOnCacheTable.GenWithStackByArgs("partition mode"))
	}

	switch tbInfo.TableCacheStatusType {
	case model.TableCacheStatusDisable:
		// disable -> switching
		tbInfo.TableCacheStatusType = model.TableCacheStatusSwitching
		ver, err = updateVersionAndTableInfoWithCheck(jobCtx, job, tbInfo, true)
		if err != nil {
			return ver, err
		}
	case model.TableCacheStatusSwitching:
		// switching -> enable
		tbInfo.TableCacheStatusType = model.TableCacheStatusEnable
		ver, err = updateVersionAndTableInfoWithCheck(jobCtx, job, tbInfo, true)
		if err != nil {
			return ver, err
		}
		// Finish this job.
		job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tbInfo)
	default:
		job.State = model.JobStateCancelled
		err = dbterror.ErrInvalidDDLState.GenWithStackByArgs("alter table cache", tbInfo.TableCacheStatusType.String())
	}
	return ver, err
}

func onAlterNoCacheTable(jobCtx *jobContext, job *model.Job) (ver int64, err error) {
	tbInfo, err := GetTableInfoAndCancelFaultJob(jobCtx.metaMut, job, job.SchemaID)
	if err != nil {
		return 0, errors.Trace(err)
	}
	// If the table is not in the cache state
	if tbInfo.TableCacheStatusType == model.TableCacheStatusDisable {
		job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tbInfo)
		return ver, nil
	}

	switch tbInfo.TableCacheStatusType {
	case model.TableCacheStatusEnable:
		//  enable ->  switching
		tbInfo.TableCacheStatusType = model.TableCacheStatusSwitching
		ver, err = updateVersionAndTableInfoWithCheck(jobCtx, job, tbInfo, true)
		if err != nil {
			return ver, err
		}
	case model.TableCacheStatusSwitching:
		// switching -> disable
		tbInfo.TableCacheStatusType = model.TableCacheStatusDisable
		ver, err = updateVersionAndTableInfoWithCheck(jobCtx, job, tbInfo, true)
		if err != nil {
			return ver, err
		}
		// Finish this job.
		job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tbInfo)
	default:
		job.State = model.JobStateCancelled
		err = dbterror.ErrInvalidDDLState.GenWithStackByArgs("alter table no cache", tbInfo.TableCacheStatusType.String())
	}
	return ver, err
}

func onRefreshMeta(jobCtx *jobContext, job *model.Job) (ver int64, err error) {
	_, err = model.GetRefreshMetaArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return 0, errors.Trace(err)
	}
	// update schema version
	ver, err = updateSchemaVersion(jobCtx, job)
	if err != nil {
		return ver, errors.Trace(err)
	}
	job.State = model.JobStateDone
	job.SchemaState = model.StatePublic
	return ver, nil
}

func onAlterTableAffinity(jobCtx *jobContext, job *model.Job) (ver int64, err error) {
	args, err := model.GetAlterTableAffinityArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return 0, errors.Trace(err)
	}

	tblInfo, err := GetTableInfoAndCancelFaultJob(jobCtx.metaMut, job, job.SchemaID)
	if err != nil {
		return 0, errors.Trace(err)
	}
	oldAffinity := tblInfo.Affinity

	if err = validateTableAffinity(tblInfo, args.Affinity); err != nil {
		job.State = model.JobStateCancelled
		return 0, errors.Trace(err)
	}
	tblInfo.Affinity = args.Affinity

	// Create new affinity groups first (critical operation - must succeed).
	// If the job is cancelled, deleteAffinityGroupsOfCancelledJob deletes the
	// groups of a new level, including groups PD created before it failed.
	if tblInfo.Affinity != nil {
		if err = createTableAffinityGroupsInPD(jobCtx, tblInfo); err != nil {
			job.State = model.JobStateCancelled
			return ver, errors.Trace(err)
		}
		if oldAffinity == nil {
			// Creation can reuse groups whose deletion failed when affinity was disabled.
			groupIDs, err := affinityPolicyGroupIDs(jobCtx.store.GetCodec(), tblInfo, nil)
			if err != nil {
				job.State = model.JobStateCancelled
				return ver, errors.Trace(err)
			}
			// Older PD versions without the policy API only support the default behavior.
			if err = setAffinityPolicyInPD(jobCtx, tblInfo, groupIDs, ast.TableAffinityPolicyAuto); err != nil && errors.Cause(err) != affinity.ErrPolicyNotSupported {
				if !affinity.IsRetryablePolicyError(err) {
					job.State = model.JobStateCancelled
				}
				return ver, errors.Trace(err)
			}
		}
	}

	ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
	if err != nil {
		return ver, errors.Trace(err)
	}

	job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)
	// The groups of the old level stay until the job commits, because a later
	// failure in this step can still cancel the job and keep the old affinity.
	// cleanupAlterTableAffinityGroupsAfterCommit deletes them afterwards.
	args.OldAffinity = oldAffinity
	job.FillArgs(args)
	return ver, nil
}

// cleanupAlterTableAffinityGroupsAfterCommit deletes the groups of the old
// affinity level after an ALTER TABLE ... AFFINITY job has committed as done.
// It is best effort: a failure leaves the old groups in PD.
func cleanupAlterTableAffinityGroupsAfterCommit(jobCtx *jobContext, job *model.Job) {
	newTblInfo := job.BinlogInfo.TableInfo
	args, err := model.GetAlterTableAffinityArgs(job)
	if err != nil || newTblInfo == nil {
		logutil.DDLLogger().Warn("failed to get alter table affinity args for post-commit affinity cleanup",
			zap.Int64("jobID", job.ID), zap.Error(err))
		return
	}
	oldAffinity := args.OldAffinity
	// Groups of an unchanged level are the table's current groups.
	if oldAffinity == nil || (newTblInfo.Affinity != nil && newTblInfo.Affinity.Level == oldAffinity.Level) {
		return
	}
	// ALTER TABLE ... AFFINITY keeps the table ID and partitions.
	oldTblInfo := &model.TableInfo{ID: newTblInfo.ID, Name: newTblInfo.Name, Affinity: oldAffinity, Partition: newTblInfo.Partition}
	if err := deleteTableAffinityGroupsWithTimeout(jobCtx, oldTblInfo, nil); err != nil {
		logutil.DDLLogger().Warn("failed to delete old affinity groups from PD", zap.Error(err), zap.Int64("tableID", oldTblInfo.ID))
	}
}

// onAlterTableAffinityPolicy sets the balance policy of the affinity groups of a
// table, or of some of its partitions, in PD. Setting the policy is idempotent,
// so a retry after an owner change gives the same result.
func onAlterTableAffinityPolicy(jobCtx *jobContext, job *model.Job) (ver int64, err error) {
	args, err := model.GetAlterTableAffinityPolicyArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return 0, errors.Trace(err)
	}

	tblInfo, err := GetTableInfoAndCancelFaultJob(jobCtx.metaMut, job, job.SchemaID)
	if err != nil {
		return 0, errors.Trace(err)
	}
	// Resolve the groups from the current metadata, which jobs queued before
	// this one, such as TRUNCATE or ALTER TABLE ... AFFINITY, may have changed.
	groupIDs, err := affinityPolicyGroupIDs(jobCtx.store.GetCodec(), tblInfo, args.PartitionNames)
	if err != nil {
		job.State = model.JobStateCancelled
		return 0, errors.Trace(err)
	}
	if err = setAffinityPolicyInPD(jobCtx, tblInfo, groupIDs, args.Policy); err != nil {
		if !affinity.IsRetryablePolicyError(err) {
			job.State = model.JobStateCancelled
		}
		return ver, errors.Trace(err)
	}

	// Bump the schema version and table UpdateTS to complete the DDL job,
	// while keeping the affinity table options unchanged.
	ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
	if err != nil {
		return ver, errors.Trace(err)
	}
	job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)
	return ver, nil
}

func (w *worker) onAlterTableSetRegionSplitPolicy(jobCtx *jobContext, job *model.Job) (ver int64, err error) {
	args, err := model.GetAlterTableSetRegionSplitPolicyArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return 0, errors.Trace(err)
	}

	tblInfo, err := GetTableInfoAndCancelFaultJob(jobCtx.metaMut, job, job.SchemaID)
	if err != nil {
		return 0, err
	}

	if args.IndexName == "" {
		// Table-level split (SPLIT BETWEEN)
		tblInfo.TableSplitPolicy = args.Policy.Clone()
	} else {
		// Index split (SPLIT INDEX idx BETWEEN)
		indexInfo := tblInfo.FindIndexByName(strings.ToLower(args.IndexName))
		if indexInfo == nil {
			job.State = model.JobStateCancelled
			return 0, infoschema.ErrKeyNotExists.GenWithStackByArgs(args.IndexName, tblInfo.Name.O)
		}
		indexInfo.RegionSplitPolicy = args.Policy.Clone()
	}

	ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
	if err != nil {
		return ver, errors.Trace(err)
	}

	scatterScope := vardef.ScatterOff
	if val, ok := job.GetSystemVars(vardef.TiDBScatterRegion); ok {
		scatterScope = val
	}
	preSplitAndScatterTable(w.sess.Context, jobCtx.store, tblInfo, scatterScope)

	job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, tblInfo)
	return ver, nil
}

func (w *worker) onRefreshMaterializedViewCompleteOutOfPlaceCutover(jobCtx *jobContext, job *model.Job) (ver int64, _ error) {
	args, err := model.GetRefreshMaterializedViewCompleteOutOfPlaceCutoverArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	jobCtx.jobArgs = args
	if args.OldMViewID != job.TableID {
		job.State = model.JobStateCancelled
		return ver, dbterror.ErrInvalidDDLJob.GenWithStack("refresh materialized view complete OUT OF PLACE cutover: mismatched old materialized view id")
	}
	if args.OldMViewID == args.ShadowTableID {
		job.State = model.JobStateCancelled
		return ver, dbterror.ErrInvalidDDLJob.GenWithStack("refresh materialized view complete OUT OF PLACE cutover: shadow table id equals old materialized view id")
	}
	if args.BuildReadTSO == 0 {
		job.State = model.JobStateCancelled
		return ver, dbterror.ErrInvalidDDLJob.GenWithStack("refresh materialized view complete OUT OF PLACE cutover: invalid build read tso")
	}
	oldMViewTblInfo, err := GetTableInfoAndCancelFaultJob(jobCtx.metaMut, job, job.SchemaID)
	if err != nil {
		return ver, errors.Trace(err)
	}
	if oldMViewTblInfo.MaterializedView == nil {
		job.State = model.JobStateCancelled
		return ver, dbterror.ErrWrongObject.GenWithStackByArgs(job.SchemaName, job.TableName, "MATERIALIZED VIEW")
	}
	if err = checkTableModeIsNormal(oldMViewTblInfo); err != nil {
		job.State = model.JobStateCancelled
		return ver, err
	}
	if len(oldMViewTblInfo.MaterializedView.BaseTableIDs) != 1 {
		job.State = model.JobStateCancelled
		return ver, dbterror.ErrWrongObject.GenWithStack("refresh materialized view complete OUT OF PLACE cutover: materialized view must reference exactly one base table in Stage-1, got %d", len(oldMViewTblInfo.MaterializedView.BaseTableIDs))
	}
	if args.ExpectedOldMViewRevision != nil && oldMViewTblInfo.Revision != *args.ExpectedOldMViewRevision {
		job.State = model.JobStateCancelled
		return ver, dbterror.ErrInvalidDDLJob.GenWithStack(
			"refresh materialized view complete OUT OF PLACE cutover: stale old materialized view revision detected before cutover, expected %d but got %d",
			*args.ExpectedOldMViewRevision, oldMViewTblInfo.Revision,
		)
	}
	shadowTblInfo, err := getTableInfoAndCancelNonExistJob(jobCtx.metaMut, job, args.ShadowTableID, job.SchemaID)
	if err != nil {
		return ver, errors.Trace(err)
	}
	if shadowTblInfo.MaterializedView != nil || shadowTblInfo.MaterializedViewLog != nil || shadowTblInfo.View != nil || shadowTblInfo.Sequence != nil {
		job.State = model.JobStateCancelled
		return ver, dbterror.ErrInvalidDDLJob.GenWithStack("refresh materialized view complete OUT OF PLACE cutover: shadow table is not a protected physical table")
	}
	if shadowTblInfo.MaterializedViewShadow == nil {
		job.State = model.JobStateCancelled
		return ver, dbterror.ErrInvalidDDLJob.GenWithStack("refresh materialized view complete OUT OF PLACE cutover: shadow table is missing shadow metadata")
	}
	if shadowTblInfo.MaterializedViewShadow.SourceMViewID != args.OldMViewID {
		job.State = model.JobStateCancelled
		return ver, dbterror.ErrInvalidDDLJob.GenWithStack("refresh materialized view complete OUT OF PLACE cutover: shadow table source materialized view id mismatch")
	}
	if shadowTblInfo.State != model.StatePublic {
		job.State = model.JobStateCancelled
		return ver, dbterror.ErrInvalidDDLJob.GenWithStack("refresh materialized view complete OUT OF PLACE cutover: shadow table is not in public, but %s", shadowTblInfo.State)
	}
	if args.OldMLogID != 0 {
		// Drain old purges before taking the shared schema-version mutex. The
		// advisory lock also excludes new purges until this job finishes.
		if err := w.acquireMLogPurgeAdvisoryLockForCutover(jobCtx, job, args.OldMLogID); err != nil {
			if exeerrors.ErrMVAdvisoryLockConflict.Equal(err) {
				// Retrying this job would reset the total purge-lock wait budget.
				job.State = model.JobStateCancelled
			}
			return ver, err
		}
	}

	infoCapacity := 2 * len(oldMViewTblInfo.MaterializedView.BaseTableIDs)
	if base := oldMViewTblInfo.MaterializedViewBase; base != nil {
		infoCapacity += len(base.MViewIDs)
	}
	infos := make([]schemaIDAndTableInfo, 0, infoCapacity)
	for _, id := range oldMViewTblInfo.MaterializedView.BaseTableIDs {
		base, err := getMViewOutOfPlaceCutoverTable(jobCtx, job, id)
		if err != nil {
			return ver, err
		}
		if err := rewriteMaterializedViewBaseForOutOfPlaceCutover(base.tblInfo, args.OldMViewID, args.ShadowTableID); err != nil {
			job.State = model.JobStateCancelled
			return ver, err
		}
		infos = append(infos, base)
		if logID := base.tblInfo.MaterializedViewBase.MLogID; logID != 0 {
			mlog, err := getMViewOutOfPlaceCutoverTable(jobCtx, job, logID)
			if err != nil {
				return ver, err
			}
			if mlog.tblInfo.MaterializedViewLog == nil || mlog.tblInfo.MaterializedViewLog.BaseTableID != id {
				job.State = model.JobStateCancelled
				return ver, dbterror.ErrInvalidDDLJob.GenWithStackByArgs(
					"refresh materialized view complete OUT OF PLACE cutover: materialized view log metadata is invalid",
				)
			}
			ids, replaced := replaceMaterializedViewID(mlog.tblInfo.MaterializedViewLog.DependentMViewIDs, args.OldMViewID, args.ShadowTableID)
			if replaced {
				mlog.tblInfo.MaterializedViewLog.DependentMViewIDs = ids
				infos = append(infos, mlog)
			}
		}
	}

	var oldMLog, newMLog *model.TableInfo
	if base := oldMViewTblInfo.MaterializedViewBase; base != nil {
		if base.MLogID != args.OldMLogID {
			job.State = model.JobStateCancelled
			return ver, dbterror.ErrInvalidDDLJob.GenWithStackByArgs(
				"refresh materialized view complete OUT OF PLACE cutover: output log changed; retry refresh",
			)
		}
		if args.OldMLogID != 0 {
			oldLog, err := getMViewOutOfPlaceCutoverTable(jobCtx, job, args.OldMLogID)
			if err != nil {
				return ver, err
			}
			oldMLog = oldLog.tblInfo
			newMLog = oldMLog.Clone()
			newMLog.ID = args.NewMLogID
			newMLog.Revision = 0
			newMLog.UpdateTS = jobCtx.metaMut.StartTS
			newMLog.MaterializedViewLog.BaseTableID = args.ShadowTableID
			if newMLog.TiFlashReplica != nil {
				replica := *newMLog.TiFlashReplica
				replica.Available = false
				replica.AvailablePartitionIDs = nil
				newMLog.TiFlashReplica = &replica
			}
		}
		for _, id := range base.MViewIDs {
			child, err := getMViewOutOfPlaceCutoverTable(jobCtx, job, id)
			if err != nil {
				return ver, err
			}
			child.tblInfo.MaterializedView.BaseTableIDs, _ = replaceMaterializedViewID(
				child.tblInfo.MaterializedView.BaseTableIDs, args.OldMViewID, args.ShadowTableID,
			)
			infos = append(infos, child)
		}
	}

	if err := w.migrateMViewRefreshInfoForOutOfPlaceCutover(jobCtx, args); err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	if err := migratePendingMVSchedule(jobCtx.stepCtx, w.sess, pendingMV, args.OldMViewID, args.ShadowTableID); err != nil {
		return ver, errors.Trace(err)
	}
	if err := w.migrateMViewRefreshSourceInfo(jobCtx, args.OldMViewID, args.ShadowTableID, args.BuildSources); err != nil {
		job.State = model.JobStateCancelled
		return ver, errors.Trace(err)
	}
	if newMLog != nil {
		// Retire the runtime row atomically with the metadata switch, so delayed
		// tasks resolved to the old log fail before issuing any DELETE.
		failpoint.InjectCall("mViewOutOfPlaceBeforeRetireMLog", args.OldMLogID)
		if err := migratePendingMVSchedule(jobCtx.stepCtx, w.sess, pendingMLog, args.OldMLogID, args.NewMLogID); err != nil {
			return ver, errors.Trace(err)
		}
		if err := w.deleteMaterializedViewLogPurgeInfo(jobCtx, args.OldMLogID); err != nil {
			return ver, err
		}
		if err := w.upsertCreateMaterializedViewLogPurgeInfo(jobCtx, job.SchemaName, newMLog); err != nil {
			return ver, err
		}
		if err := jobCtx.metaMut.DropTableOrView(job.SchemaID, args.OldMLogID); err != nil {
			return ver, errors.Trace(err)
		}
		if err := jobCtx.metaMut.GetAutoIDAccessors(job.SchemaID, args.OldMLogID).Del(); err != nil {
			return ver, errors.Trace(err)
		}
		if err := createTableOrViewWithCheck(jobCtx.metaMut, job, job.SchemaID, newMLog); err != nil {
			return ver, err
		}
		if replica := newMLog.TiFlashReplica; replica != nil {
			if err := infosync.ConfigureTiFlashPDForTable(newMLog.ID, replica.Count, &replica.LocationLabels); err != nil {
				job.State = model.JobStateCancelled
				return ver, errors.Trace(err)
			}
		}
		// Publish the inherited placement policy for the replacement log's new key range.
		bundles, err := placement.NewFullTableBundles(jobCtx.metaMut, newMLog)
		if err != nil {
			job.State = model.JobStateCancelled
			return ver, errors.Trace(err)
		}
		if err := infosync.PutRuleBundlesWithDefaultRetry(jobCtx.stepCtx, bundles); err != nil {
			job.State = model.JobStateCancelled
			return ver, errors.Wrap(err, "failed to notify PD the placement rules")
		}
	}
	failpoint.Inject("mockMViewRefreshOutOfPlaceCutoverAfterMigrateRefreshInfoError", func() {
		failpoint.Return(ver, errors.New("mock refresh materialized view complete OUT OF PLACE cutover error after migrating refresh info"))
	})
	failpoint.Inject("mockMViewRefreshOutOfPlaceCutoverBeforeCommitError", func() {
		failpointErr := errors.New("mock refresh materialized view complete OUT OF PLACE cutover error before commit")
		w.sess.Rollback()
		if err := w.sess.Begin(w.workCtx); err != nil {
			failpoint.Return(ver, errors.Trace(err))
		}
		job.Error = toTError(failpointErr)
		job.ErrorCount++
		job.State = model.JobStateCancelled
		failpoint.Return(ver, failpointErr)
	})
	if err := jobCtx.metaMut.DropTableOrView(job.SchemaID, args.OldMViewID); err != nil {
		return ver, errors.Trace(err)
	}
	if err := jobCtx.metaMut.GetAutoIDAccessors(job.SchemaID, args.OldMViewID).Del(); err != nil {
		return ver, errors.Trace(err)
	}
	newMViewTblInfo := shadowTblInfo.Clone()
	newMViewTblInfo.Name = oldMViewTblInfo.Name
	newMViewTblInfo.Comment = oldMViewTblInfo.Comment
	newMViewTblInfo.MaterializedView = oldMViewTblInfo.MaterializedView.Clone()
	newMViewTblInfo.MaterializedViewBase = oldMViewTblInfo.MaterializedViewBase.Clone()
	if newMLog != nil {
		newMViewTblInfo.MaterializedViewBase.MLogID = newMLog.ID
	}
	newMViewTblInfo.MaterializedViewShadow = nil
	newMViewTblInfo.UpdateTS = jobCtx.metaMut.StartTS
	if err := repairTableOrViewWithCheck(jobCtx.metaMut, job, job.SchemaID, newMViewTblInfo); err != nil {
		return ver, errors.Trace(err)
	}
	for _, info := range infos {
		info.tblInfo.UpdateTS = jobCtx.metaMut.StartTS
		if err := repairTableOrViewWithCheck(jobCtx.metaMut, job, info.schemaID, info.tblInfo); err != nil {
			return ver, err
		}
	}
	failpoint.Inject("mockMViewRefreshOutOfPlaceCutoverAfterMetadataError", func() {
		failpoint.Return(ver, errors.New("mock materialized view cutover error after metadata changes"))
	})

	ver, err = updateSchemaVersion(jobCtx, job, infos...)
	if err != nil {
		return ver, errors.Trace(err)
	}
	if err := asyncNotifyEvent(jobCtx, notifier.NewMViewRefreshOutOfPlaceCutoverEvent(newMViewTblInfo, oldMViewTblInfo, newMLog, oldMLog), job, noSubJob, w.sess); err != nil {
		return ver, errors.Trace(err)
	}
	args.OldMViewHasAffinity = oldMViewTblInfo.Affinity != nil
	job.FillArgs(args)
	job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, newMViewTblInfo)
	return ver, nil
}

func replaceMaterializedViewID(ids []int64, oldID, newID int64) ([]int64, bool) {
	replaced := false
	seen := make(map[int64]struct{}, len(ids))
	result := make([]int64, 0, len(ids))
	for _, id := range ids {
		if id == oldID {
			id = newID
			replaced = true
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		result = append(result, id)
	}
	return result, replaced
}

func rewriteMaterializedViewBaseForOutOfPlaceCutover(baseTblInfo *model.TableInfo, oldMViewID, shadowTableID int64) error {
	if baseTblInfo == nil || baseTblInfo.MaterializedViewBase == nil || len(baseTblInfo.MaterializedViewBase.MViewIDs) == 0 {
		return dbterror.ErrInvalidDDLJob.GenWithStackByArgs("refresh materialized view complete OUT OF PLACE cutover: base table materialized view metadata missing")
	}
	found := false
	seen := make(map[int64]struct{}, len(baseTblInfo.MaterializedViewBase.MViewIDs))
	ids := make([]int64, 0, len(baseTblInfo.MaterializedViewBase.MViewIDs))
	for _, id := range baseTblInfo.MaterializedViewBase.MViewIDs {
		if id == oldMViewID {
			id = shadowTableID
			found = true
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	if !found {
		return dbterror.ErrInvalidDDLJob.GenWithStackByArgs("refresh materialized view complete OUT OF PLACE cutover: old materialized view id is missing in base table metadata")
	}
	baseTblInfo.MaterializedViewBase.MViewIDs = ids
	return nil
}

// migrateMViewRefreshInfoForOutOfPlaceCutover moves the refresh-info row from
// the old MV table ID to the shadow table ID as part of the cutover DDL txn.
func (w *worker) migrateMViewRefreshInfoForOutOfPlaceCutover(
	jobCtx *jobContext,
	args *model.RefreshMaterializedViewCompleteOutOfPlaceCutoverArgs,
) error {
	ctx := jobCtx.stepCtx
	if ctx == nil {
		ctx = w.workCtx
	}

	oldRows, err := w.sess.Execute(
		ctx,
		"SELECT MVIEW_ID, LAST_SUCCESS_READ_TSO, LAST_SUCCESS_REFRESH_END_UNIX_SECONDS, NEXT_REFRESH_UNIX_SECONDS FROM mysql.tidb_mview_refresh_info WHERE MVIEW_ID = %?",
		"mview-refresh-cutover-read-refresh-info",
		args.OldMViewID,
	)
	if err != nil {
		return errors.Trace(convertMViewRefreshInfoTableNotExistsErrOnOutOfPlaceCutover(err))
	}
	if len(oldRows) == 0 {
		return dbterror.ErrInvalidDDLJob.GenWithStackByArgs(
			"refresh materialized view complete OUT OF PLACE cutover: refresh info row missing in mysql.tidb_mview_refresh_info",
		)
	}
	if len(oldRows) != 1 {
		return dbterror.ErrInvalidDDLJob.GenWithStackByArgs(
			"refresh materialized view complete OUT OF PLACE cutover: inconsistent refresh info row in mysql.tidb_mview_refresh_info",
		)
	}

	oldRow := oldRows[0]
	if args.ExpectedLastSuccessReadTSONull {
		if !oldRow.IsNull(1) {
			return dbterror.ErrInvalidDDLJob.GenWithStackByArgs(
				"refresh materialized view complete OUT OF PLACE cutover: stale LAST_SUCCESS_READ_TSO detected before cutover",
			)
		}
	} else if oldRow.IsNull(1) || oldRow.GetUint64(1) != args.ExpectedLastSuccessReadTSO {
		return dbterror.ErrInvalidDDLJob.GenWithStackByArgs(
			"refresh materialized view complete OUT OF PLACE cutover: stale LAST_SUCCESS_READ_TSO detected before cutover",
		)
	}

	sql := "UPDATE mysql.tidb_mview_refresh_info SET MVIEW_ID = %?, LAST_SUCCESS_READ_TSO = %?, LAST_SUCCESS_REFRESH_END_UNIX_SECONDS = %?"
	buildReadTSO := args.BuildReadTSO
	failpoint.Inject("mockMViewRefreshOutOfPlacePersistReadTSO", func(val failpoint.Value) {
		if text, ok := val.(string); ok {
			if ts, err := strconv.ParseUint(text, 10, 64); err == nil {
				buildReadTSO = ts
			}
		}
	})
	params := []any{args.ShadowTableID, buildReadTSO, time.Now().Unix()}
	if args.ShouldUpdateNextRefreshUnixSeconds {
		sql += ", NEXT_REFRESH_UNIX_SECONDS = %?"
		var nextRefreshUnixSeconds any
		if args.NextRefreshUnixSeconds != nil {
			nextRefreshUnixSeconds = *args.NextRefreshUnixSeconds
		}
		params = append(params, nextRefreshUnixSeconds)
	}
	sql += " WHERE MVIEW_ID = %?"
	params = append(params, args.OldMViewID)
	_, err = w.sess.Execute(ctx, sql, "mview-refresh-cutover-migrate-refresh-info", params...)
	return errors.Trace(convertMViewRefreshInfoTableNotExistsErrOnOutOfPlaceCutover(err))
}

func (w *worker) deleteMViewRefreshAlertForOutOfPlaceCutover(jobCtx *jobContext, oldMViewID int64) error {
	ctx := jobCtx.stepCtx
	if ctx == nil {
		ctx = w.workCtx
	}
	_, err := w.sess.Execute(ctx, sqlescape.MustEscapeSQL("DELETE FROM mysql.tidb_mview_refresh_alert WHERE MVIEW_ID = %?", oldMViewID), "mview-refresh-cutover-delete-refresh-alert")
	return err
}

func convertMViewRefreshInfoTableNotExistsErrOnOutOfPlaceCutover(err error) error {
	if infoschema.ErrTableNotExists.Equal(err) {
		return dbterror.ErrInvalidDDLJob.GenWithStackByArgs("refresh materialized view complete OUT OF PLACE cutover: required system table mysql.tidb_mview_refresh_info does not exist")
	}
	return err
}

// getMViewOutOfPlaceCutoverTable loads metadata from the DDL transaction.
func getMViewOutOfPlaceCutoverTable(
	jobCtx *jobContext,
	job *model.Job,
	id int64,
) (schemaIDAndTableInfo, error) {
	info, err := getTableInfoAndCancelNonExistJob(jobCtx.metaMut, job, id, job.SchemaID)
	return schemaIDAndTableInfo{schemaID: job.SchemaID, tblInfo: info}, err
}
