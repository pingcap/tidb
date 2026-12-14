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
	"encoding/json"
	"fmt"
	"path"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/br/pkg/streamhelper"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl/ingest"
	"github.com/pingcap/tidb/pkg/ddl/logutil"
	"github.com/pingcap/tidb/pkg/ddl/notifier"
	sess "github.com/pingcap/tidb/pkg/ddl/session"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/dxf/framework/handle"
	"github.com/pingcap/tidb/pkg/dxf/framework/proto"
	"github.com/pingcap/tidb/pkg/dxf/framework/scheduler"
	diststorage "github.com/pingcap/tidb/pkg/dxf/framework/storage"
	"github.com/pingcap/tidb/pkg/dxf/framework/taskexecutor"
	"github.com/pingcap/tidb/pkg/dxf/framework/taskexecutor/execute"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/ingestor/engineapi"
	"github.com/pingcap/tidb/pkg/ingestor/globalsort"
	"github.com/pingcap/tidb/pkg/ingestor/ingestctrl"
	"github.com/pingcap/tidb/pkg/ingestor/simplesst"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/lightning/config"
	lightningmetric "github.com/pingcap/tidb/pkg/lightning/metric"
	"github.com/pingcap/tidb/pkg/lightning/membuf"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/backoff"
	"github.com/pingcap/tidb/pkg/util/cdcutil"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/rowcodec"
	"go.uber.org/zap"
)

const (
	// shadowRowFlushBytes bounds memory per subtask while streaming pre-sorted
	// shadow row KVs directly into tikv-worker / TiKV ImportSST.
	shadowRowFlushBytes = 64 * 1024 * 1024
	// shadowDeltaBatchSize is the number of delta handles replayed per transaction
	// during StateDeleteReorganization catch-up.
	shadowDeltaBatchSize = 256
)

// ForceShadowModifyColumnForTest allows unit tests to exercise the shadow-table
// MODIFY COLUMN state machine and concurrent DML double-write on unistore.
var ForceShadowModifyColumnForTest atomic.Bool

// canUseShadowFastReorg reports whether a mandatory row-rewrite MODIFY COLUMN
// job can safely use the Shadow PhysicalTableID + Fast Ingest path.
// Any incompatible table feature, rolling upgrade state, or active downstream
// consumer (TiCDC / PITR log backup) fails closed and falls back seamlessly to
// transactional Track A reorg.
func canUseShadowFastReorg(
	w *worker,
	jobCtx *jobContext,
	job *model.Job,
	tblInfo *model.TableInfo,
	oldCol *model.ColumnInfo,
	args *model.ModifyColumnArgs,
) bool {
	if tblInfo.ShadowReorg != nil || (args != nil && args.ShadowTableID != 0) {
		// Already executing (or rolling back) on the shadow fast-reorg path; continue on it.
		return true
	}
	if !ForceShadowModifyColumnForTest.Load() {
		if job.ReorgMeta == nil || !job.ReorgMeta.IsFastReorg || !job.ReorgMeta.IsDistReorg {
			return false
		}
		if !kerneltype.IsNextGen() {
			return false
		}
	}
	// Never run shadow reorg during a rolling upgrade: N-1 peer TiDB nodes do
	// not understand TableInfo.ShadowReorg and would skip delta/double-write.
	if w != nil && w.serverStateSyncer != nil && w.serverStateSyncer.IsUpgradingState() {
		logutil.DDLLogger().Info("skip shadow modify column during cluster upgrade",
			zap.Int64("jobID", job.ID))
		return false
	}
	if job.MultiSchemaInfo != nil || job.BDRRole != "" {
		return false
	}
	if tblInfo.Partition != nil ||
		(tblInfo.TiFlashReplica != nil && tblInfo.TiFlashReplica.Count > 0) ||
		len(tblInfo.ForeignKeys) > 0 ||
		tblInfo.SepAutoInc() ||
		tblInfo.TTLInfo != nil ||
		tblInfo.PlacementPolicyRef != nil ||
		tblInfo.TempTableType != model.TempTableNone ||
		tblInfo.Sequence != nil ||
		tblInfo.TableCacheStatusType != model.TableCacheStatusDisable ||
		tblInfo.IsView() ||
		tblInfo.MaterializedView != nil ||
		tblInfo.MaterializedViewBase != nil {
		return false
	}
	// Guard against parent tables referenced by child foreign keys.
	if jobCtx != nil && jobCtx.infoCache != nil {
		if is := jobCtx.infoCache.GetLatest(); is != nil {
			if len(is.GetTableReferredForeignKeys(job.SchemaName, tblInfo.Name.L)) > 0 {
				return false
			}
		}
	}
	if mysql.HasPriKeyFlag(oldCol.GetFlag()) {
		return false
	}
	for _, col := range tblInfo.Columns {
		if col.IsGenerated() {
			return false
		}
	}
	for _, idx := range tblInfo.Indices {
		if idx.IsColumnarIndex() || idx.ConditionExprString != "" {
			return false
		}
		for _, ic := range idx.Columns {
			if ic.Offset == oldCol.Offset && ic.Length != types.UnspecifiedLength {
				// Prefix index on the modified column may require prefix length adjustment.
				return false
			}
		}
	}
	// Fail-closed cluster topology & downstream ecosystem checks:
	// 1. Every active serving TiDB peer must advertise ShadowModifyColumn support
	//    so mixed-version rolling upgrades (even without explicit ADMIN upgrade
	//    mode) never skip delta/double-write on N-1 nodes.
	// 2. Fast Ingest SSTs bypass TiKV backup-stream and current TiCDC assumes
	//    ActionModifyColumn preserves physical TableID. Fall back to Track A if
	//    either consumer is active or cannot be queried safely.
	if w != nil && !ForceShadowModifyColumnForTest.Load() {
		checkCtx, cancel := context.WithTimeout(jobCtx.stepCtx, 5*time.Second)
		defer cancel()
		if !allServingPeersSupportShadowModifyColumn(checkCtx, job.ID) {
			return false
		}
		if w.etcdCli != nil {
			pitrCli := streamhelper.NewMetaDataClient(w.etcdCli)
			tasks, err := pitrCli.GetAllTasks(checkCtx)
			if err != nil || len(tasks) > 0 {
				logutil.DDLLogger().Info("skip shadow modify column due to active PiTR log backup or check error",
					zap.Int64("jobID", job.ID), zap.Int("pitrTaskCnt", len(tasks)), zap.Error(err))
				return false
			}
			nameSet, err := cdcutil.GetRunningChangefeeds(checkCtx, w.etcdCli)
			if err != nil || !nameSet.Empty() {
				logutil.DDLLogger().Info("skip shadow modify column due to active TiCDC changefeed or check error",
					zap.Int64("jobID", job.ID), zap.Error(err))
				return false
			}
		}
	}
	return true
}

func allServingPeersSupportShadowModifyColumn(ctx context.Context, jobID int64) bool {
	servers, err := infosync.GetAllServerInfo(ctx)
	if err != nil || len(servers) == 0 {
		logutil.DDLLogger().Info("skip shadow modify column due to server topology check failure",
			zap.Int64("jobID", jobID), zap.Int("serverCnt", len(servers)), zap.Error(err))
		return false
	}
	hasEligible := false
	for _, server := range servers {
		if server == nil {
			logutil.DDLLogger().Info("skip shadow modify column due to nil peer server info",
				zap.Int64("jobID", jobID))
			return false
		}
		if server.IsAssumed() || server.IsDisableRPC() {
			continue
		}
		hasEligible = true
		if !server.ShadowModifyColumn {
			logutil.DDLLogger().Info("skip shadow modify column due to peer lacking ShadowModifyColumn support",
				zap.Int64("jobID", jobID), zap.String("peerID", server.ID), zap.String("peerVersion", server.Version))
			return false
		}
	}
	return hasEligible
}

func getShadowChangingCol(
	args *model.ModifyColumnArgs,
	tblInfo *model.TableInfo,
	oldCol *model.ColumnInfo,
) (*model.ColumnInfo, error) {
	changingCol := args.ChangingColumn
	if changingCol == nil {
		changingCol = args.Column.Clone()
		changingCol.Name = ast.NewCIStr(model.GenUniqueChangingColumnName(tblInfo, oldCol))
		changingCol.ChangeStateInfo = &model.ChangeStateInfo{DependencyColumnOffset: oldCol.Offset}
		InitAndAddColumnToTable(tblInfo, changingCol)
		return changingCol, nil
	}
	changingCol = model.FindColumnInfoByID(tblInfo.Columns, args.ChangingColumn.ID)
	if changingCol == nil {
		return nil, errors.Trace(infoschema.ErrColumnNotExists.GenWithStackByArgs(oldCol.Name, tblInfo.Name))
	}
	return changingCol, nil
}

func shadowWritableIndices(targetInfo *model.TableInfo) []*model.IndexInfo {
	var idxs []*model.IndexInfo
	for _, idx := range targetInfo.Indices {
		if idx.State != model.StatePublic || idx.IsColumnarIndex() {
			continue
		}
		if targetInfo.IsCommonHandle && idx.Primary {
			continue
		}
		idxs = append(idxs, idx)
	}
	return idxs
}

// doModifyColumnShadowReorg executes MODIFY COLUMN by populating a fresh shadow
// PhysicalTableID via Fast Ingest (DXF / tikv-worker on NextGen) while recording
// concurrent DML handle markers in DeltaTableID, catching up deltas under
// StateDeleteReorganization double-write, and atomically swapping TableInfo.ID.
func (w *worker) doModifyColumnShadowReorg(
	jobCtx *jobContext,
	job *model.Job,
	dbInfo *model.DBInfo,
	tblInfo *model.TableInfo,
	changingCol, oldCol *model.ColumnInfo,
	args *model.ModifyColumnArgs,
) (ver int64, err error) {
	colName, pos := args.Column.Name, args.Position

	// Handle rollback if job was canceled or failed before cutover.
	if job.IsRollingback() || job.IsRollbackDone() {
		return w.rollbackShadowModifyColumn(jobCtx, job, tblInfo, oldCol, changingCol, args)
	}

	if tblInfo.ShadowReorg == nil {
		// StateNone -> StateWriteOnly: validate, allocate ShadowTableID & DeltaTableID.
		if err = validatePosition(tblInfo, oldCol, pos); err != nil {
			job.State = model.JobStateRollingback
			return ver, errors.Trace(err)
		}
		if isNullToNotNullChange(oldCol, changingCol) {
			oldCol.AddFlag(mysql.PreventNullInsertFlag)
			checked, checkErr := checkModifyColumnData(
				jobCtx.stepCtx, w,
				dbInfo.Name, tblInfo.Name,
				oldCol, args.Column, false,
			)
			if checkErr != nil {
				if checked {
					job.State = model.JobStateRollingback
				}
				return ver, errors.Trace(checkErr)
			}
		}
		// Ensure NextGen cloud storage URI / UseCloudStorage is initialized on ReorgMeta.
		if job.ReorgMeta != nil {
			loadCloudStorageURI(w, job)
		}
		shadowID, err := jobCtx.metaMut.GenGlobalID()
		if err != nil {
			return ver, errors.Trace(err)
		}
		deltaID, err := jobCtx.metaMut.GenGlobalID()
		if err != nil {
			return ver, errors.Trace(err)
		}

		// Attach changingCol in StateWriteOnly so concurrent DML validates values
		// against the target column type; no temporary changing indexes are needed
		// on oldTblID because oldTblID will be replaced atomically.
		changingCol.State = model.StateWriteOnly
		tblInfo.ShadowReorg = &model.ShadowReorgInfo{
			ShadowTableID: shadowID,
			DeltaTableID:  deltaID,
			OldColID:      oldCol.ID,
			ChangingColID: changingCol.ID,
			State:         model.StateWriteOnly,
		}
		args.ShadowTableID = shadowID
		args.DeltaTableID = deltaID
		args.ChangingColumn = changingCol
		args.ChangingIdxs = nil
		job.FillArgs(args)

		ver, err = updateVersionAndTableInfoWithCheck(jobCtx, job, tblInfo, true)
		if err != nil {
			return ver, errors.Trace(err)
		}
		job.SchemaState = model.StateWriteOnly
		return ver, nil
	}

	sr := tblInfo.ShadowReorg
	switch sr.State {
	case model.StateWriteOnly:
		// StateWriteOnly -> StateWriteReorganization (MDL barrier ensures all nodes
		// are recording concurrent DML handles into DeltaTableID).
		sr.State = model.StateWriteReorganization
		changingCol.State = model.StateWriteReorganization
		ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
		if err != nil {
			return ver, errors.Trace(err)
		}
		job.SnapshotVer = 0
		job.SchemaState = model.StateWriteReorganization
		return ver, nil

	case model.StateWriteReorganization:
		tbl, err := getTable(jobCtx.getAutoIDRequirement(), dbInfo.ID, tblInfo)
		if err != nil {
			return ver, errors.Trace(err)
		}
		// Run bulk Fast Ingest from oldTblID -> ShadowTableID.
		useDist := job.ReorgMeta != nil && job.ReorgMeta.IsDistReorg && !ForceShadowModifyColumnForTest.Load()
		if useDist {
			if err = w.runShadowDistBackfill(jobCtx, job, tbl, sr); err != nil {
				if isRetryableError(err, false) || dbterror.ErrPausedDDLJob.Equal(err) {
					return ver, errors.Trace(err)
				}
				job.State = model.JobStateRollingback
				return ver, errors.Trace(err)
			}
		} else {
			if err = w.runShadowLocalBackfill(jobCtx, job, tbl, sr); err != nil {
				if isRetryableError(err, false) || dbterror.ErrPausedDDLJob.Equal(err) {
					return ver, errors.Trace(err)
				}
				job.State = model.JobStateRollingback
				return ver, errors.Trace(err)
			}
		}
		// Bulk Fast Ingest finished -> transition to StateDeleteReorganization
		// so concurrent DML double-writes directly to ShadowTableID.
		sr.State = model.StateDeleteReorganization
		ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
		if err != nil {
			return ver, errors.Trace(err)
		}
		job.SchemaState = model.StateDeleteReorganization
		return ver, nil

	case model.StateDeleteReorganization:
		// MDL has synced StateDeleteReorganization across all nodes: no new markers
		// will be written to DeltaTableID. Replay all recorded delta handles.
		tbl, err := getTable(jobCtx.getAutoIDRequirement(), dbInfo.ID, tblInfo)
		if err != nil {
			return ver, errors.Trace(err)
		}
		if err = w.runShadowDeltaCatchup(jobCtx, job, tbl, sr); err != nil {
			if isRetryableError(err, false) || dbterror.ErrPausedDDLJob.Equal(err) {
				return ver, errors.Trace(err)
			}
			job.State = model.JobStateRollingback
			return ver, errors.Trace(err)
		}
		// Cutover: atomically replace oldTblID with ShadowTableID.
		return w.cutoverShadowModifyColumn(jobCtx, job, tblInfo, oldCol, colName, pos, args, sr)
	}
	return ver, nil
}

func (w *worker) cutoverShadowModifyColumn(
	jobCtx *jobContext,
	job *model.Job,
	tblInfo *model.TableInfo,
	oldCol *model.ColumnInfo,
	newName ast.CIStr,
	pos *ast.ColumnPosition,
	args *model.ModifyColumnArgs,
	sr *model.ShadowReorgInfo,
) (ver int64, err error) {
	checkAndMarkNonRevertible(job)
	oldTblID := tblInfo.ID

	// Build final TableInfo under ShadowTableID.
	targetTblInfo, err := tables.BuildShadowTargetTableInfo(tblInfo)
	if err != nil {
		return ver, errors.Trace(err)
	}
	var targetCol *model.ColumnInfo
	for _, c := range targetTblInfo.Columns {
		if c.ID == oldCol.ID {
			targetCol = c
			break
		}
	}
	if targetCol == nil {
		return ver, errors.Errorf("target column %d missing during shadow cutover", oldCol.ID)
	}
	oldColName := targetCol.Name
	targetCol.Name = newName
	if pos != nil {
		destOffset, err := LocateOffsetToMove(targetCol.Offset, pos, targetTblInfo)
		if err != nil {
			return ver, errors.Trace(err)
		}
		targetTblInfo.MoveColumnInfo(targetCol.Offset, destOffset)
	}
	updateNewIdxColsNameOffset(targetTblInfo.Indices, oldColName, targetCol)

	// Carry over persisted AutoIDs (ROWID / AUTO_INCREMENT / AUTO_RANDOM).
	autoIDs, err := jobCtx.metaMut.GetAutoIDAccessors(job.SchemaID, oldTblID).Get()
	if err != nil {
		return ver, errors.Trace(err)
	}
	if err = jobCtx.metaMut.DropTableOrView(job.SchemaID, oldTblID); err != nil {
		return ver, errors.Trace(err)
	}
	if err = jobCtx.metaMut.GetAutoIDAccessors(job.SchemaID, targetTblInfo.ID).Put(autoIDs); err != nil {
		return ver, errors.Trace(err)
	}
	if err = jobCtx.metaMut.CreateTableOrView(job.SchemaID, targetTblInfo); err != nil {
		return ver, errors.Trace(err)
	}
	if err = w.updateMaskingPolicyTableID(jobCtx, oldTblID, targetTblInfo.ID); err != nil {
		return ver, errors.Trace(err)
	}
	if err = w.syncMaskingPolicyForModifiedColumn(jobCtx, targetTblInfo, oldCol, targetCol); err != nil {
		return ver, errors.Trace(err)
	}

	// Ensure SchemaDiff records OldTableID = oldTblID, TableID = ShadowTableID.
	args.ShadowTableID = targetTblInfo.ID
	jobCtx.jobArgs = args
	job.SchemaState = model.StatePublic
	ver, err = updateVersionAndTableInfoWithCheck(jobCtx, job, targetTblInfo, true)
	if err != nil {
		return ver, errors.Trace(err)
	}

	// Notify stats to migrate untouched column/index histograms from oldTblID
	// to targetTblInfo.ID and invalidate only the modified column's stale stats.
	modifyColumnEvent := notifier.NewShadowModifyColumnEvent(oldTblID, targetTblInfo, []*model.ColumnInfo{targetCol}, false)
	if err = asyncNotifyEvent(jobCtx, modifyColumnEvent, job, noSubJob, w.sess); err != nil {
		return ver, errors.Trace(err)
	}

	job.TableID = targetTblInfo.ID
	job.FinishTableJob(model.JobStateDone, model.StatePublic, ver, targetTblInfo)
	job.FillFinishedArgs(&model.ModifyColumnArgs{
		OldPhysicalTableIDs: []int64{oldTblID, sr.DeltaTableID},
	})
	return ver, nil
}

func (w *worker) rollbackShadowModifyColumn(
	jobCtx *jobContext,
	job *model.Job,
	tblInfo *model.TableInfo,
	oldCol, changingCol *model.ColumnInfo,
	args *model.ModifyColumnArgs,
) (ver int64, err error) {
	// Cancel any in-flight DXF shadow backfill task so tidb-worker stops promptly.
	if job.ReorgMeta != nil && job.ReorgMeta.IsDistReorg && !ForceShadowModifyColumnForTest.Load() {
		cancelCtx, cancel := context.WithTimeout(context.WithoutCancel(jobCtx.stepCtx), 10*time.Second)
		taskKey := fmt.Sprintf("ddl/shadow_modcol/%d", job.ID)
		if cancelErr := handle.CancelTask(cancelCtx, taskKey); cancelErr != nil && !errors.ErrorEqual(cancelErr, diststorage.ErrTaskNotFound) {
			logutil.DDLLogger().Warn("cancel shadow modify column DXF task during rollback failed",
				zap.Int64("jobID", job.ID), zap.String("taskKey", taskKey), zap.Error(cancelErr))
		}
		cancel()
	}
	sr := tblInfo.ShadowReorg
	var cleanupIDs []int64
	if sr != nil {
		if sr.ShadowTableID != 0 {
			cleanupIDs = append(cleanupIDs, sr.ShadowTableID)
		}
		if sr.DeltaTableID != 0 {
			cleanupIDs = append(cleanupIDs, sr.DeltaTableID)
		}
		tblInfo.ShadowReorg = nil
	} else {
		if args.ShadowTableID != 0 {
			cleanupIDs = append(cleanupIDs, args.ShadowTableID)
		}
		if args.DeltaTableID != 0 {
			cleanupIDs = append(cleanupIDs, args.DeltaTableID)
		}
	}
	if oldCol != nil {
		oldCol.DelFlag(mysql.PreventNullInsertFlag)
		oldCol.State = model.StatePublic
	}
	if changingCol != nil {
		for i, c := range tblInfo.Columns {
			if c.ID == changingCol.ID {
				tblInfo.Columns = append(tblInfo.Columns[:i], tblInfo.Columns[i+1:]...)
				break
			}
		}
		for i, c := range tblInfo.Columns {
			c.Offset = i
		}
	}
	job.SchemaState = model.StateNone
	ver, err = updateVersionAndTableInfo(jobCtx, job, tblInfo, true)
	if err != nil {
		return ver, errors.Trace(err)
	}
	job.FinishTableJob(model.JobStateRollbackDone, model.StateNone, ver, tblInfo)
	job.FillFinishedArgs(&model.ModifyColumnArgs{
		OldPhysicalTableIDs: cleanupIDs,
	})
	return ver, nil
}

// runShadowDeltaCatchup drains all handle markers written to DeltaTableID during
// StateWriteOnly/StateWriteReorganization by replaying each handle from oldTblID
// into ShadowTableID inside MVCC transactions.
func (w *worker) runShadowDeltaCatchup(
	jobCtx *jobContext,
	job *model.Job,
	tbl table.Table,
	sr *model.ShadowReorgInfo,
) error {
	oldTbl, ok := tbl.(*tables.TableCommon)
	if !ok {
		return errors.Errorf("unexpected table type %T for shadow delta catch-up", tbl)
	}
	sctx, err := w.sessPool.Get()
	if err != nil {
		return errors.Trace(err)
	}
	defer w.sessPool.Put(sctx)

	deltaPrefix := tablecodec.GenTableRecordPrefix(sr.DeltaTableID)
	startKey := deltaPrefix
	endKey := deltaPrefix.PrefixNext()

	for {
		if err := jobCtx.stepCtx.Err(); err != nil {
			return err
		}
		var batchKeys []kv.Key
		var batchHandles []kv.Handle
		ver, err := w.store.CurrentVersion(kv.GlobalTxnScope)
		if err != nil {
			return errors.Trace(err)
		}
		snap := w.store.GetSnapshot(ver)
		snap.SetOption(kv.NotFillCache, true)
		iter, err := snap.Iter(startKey, endKey)
		if err != nil {
			return errors.Trace(err)
		}
		for iter.Valid() && len(batchKeys) < shadowDeltaBatchSize {
			k := iter.Key().Clone()
			h, err := tablecodec.DecodeRowKey(k)
			if err != nil {
				iter.Close()
				return errors.Trace(err)
			}
			batchKeys = append(batchKeys, k)
			batchHandles = append(batchHandles, h)
			if err := iter.Next(); err != nil {
				iter.Close()
				return errors.Trace(err)
			}
		}
		iter.Close()
		if len(batchKeys) == 0 {
			break
		}

		ctx := kv.WithInternalSourceType(jobCtx.stepCtx, kv.InternalTxnDDL)
		err = kv.RunInNewTxn(ctx, w.store, true, func(_ context.Context, txn kv.Transaction) error {
			txn.SetOption(kv.Enable1PC, true)
			txn.SetOption(kv.EnableAsyncCommit, true)
			for i, h := range batchHandles {
				if err := tables.SyncShadowHandleFromOld(sctx.GetTableCtx(), txn, oldTbl, h); err != nil {
					return err
				}
				if err := txn.Delete(batchKeys[i]); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return errors.Trace(err)
		}
		startKey = batchKeys[len(batchKeys)-1].Next()
	}
	return nil
}

// runShadowLocalBackfill performs the shadow bulk rewrite locally using
// RowPatcher.ReplaceCol (used for unistore unit tests when DXF/TiKV ingest
// is unavailable).
func (w *worker) runShadowLocalBackfill(
	jobCtx *jobContext,
	job *model.Job,
	tbl table.Table,
	sr *model.ShadowReorgInfo,
) error {
	oldTbl, ok := tbl.(*tables.TableCommon)
	if !ok {
		return errors.Errorf("unexpected table type %T for local shadow backfill", tbl)
	}
	targetTbl, err := tables.BuildShadowTargetTable(oldTbl.Meta())
	if err != nil {
		return errors.Trace(err)
	}
	sctx, err := w.sessPool.Get()
	if err != nil {
		return errors.Trace(err)
	}
	defer w.sessPool.Put(sctx)

	ver, err := w.store.CurrentVersion(kv.GlobalTxnScope)
	if err != nil {
		return errors.Trace(err)
	}
	snap := w.store.GetSnapshot(ver)
	snap.SetOption(kv.NotFillCache, true)
	startKey := tablecodec.GenTableRecordPrefix(oldTbl.Meta().ID)
	endKey := startKey.PrefixNext()

	var (
		oldCol, changingCol *table.Column
		shadowIndices       []table.Index
	)
	for _, c := range oldTbl.Columns {
		if c.ID == sr.OldColID {
			oldCol = c
		}
		if c.ID == sr.ChangingColID {
			changingCol = c
		}
	}
	for _, idx := range targetTbl.Indices() {
		if tables.IsIndexWritable(idx) && !idx.Meta().IsColumnarIndex() && !(targetTbl.Meta().IsCommonHandle && idx.Meta().Primary) {
			shadowIndices = append(shadowIndices, idx)
		}
	}

	iter, err := snap.Iter(startKey, endKey)
	if err != nil {
		return errors.Trace(err)
	}
	defer iter.Close()

	type rowItem struct {
		h   kv.Handle
		val []byte
	}
	var (
		patcher  rowcodec.RowPatcher
		rowCount int64
	)
	loc := sctx.GetSessionVars().Location()
	oldColRC := &rowcodec.ColInfo{ID: oldCol.ID, Ft: &oldCol.FieldType}

	for iter.Valid() {
		batch := make([]rowItem, 0, shadowDeltaBatchSize)
		for iter.Valid() && len(batch) < shadowDeltaBatchSize {
			h, err := tablecodec.DecodeRowKey(iter.Key())
			if err != nil {
				return errors.Trace(err)
			}
			batch = append(batch, rowItem{h: h, val: append([]byte(nil), iter.Value()...)})
			if err := iter.Next(); err != nil {
				return errors.Trace(err)
			}
		}
		ctx := kv.WithInternalSourceType(jobCtx.stepCtx, kv.InternalTxnDDL)
		err = kv.RunInNewTxn(ctx, w.store, true, func(_ context.Context, txn kv.Transaction) error {
			for _, it := range batch {
				shadowRowBytes, castVal, err := rewriteRowForShadow(&patcher, sctx, oldTbl, oldCol, changingCol, oldColRC, it.h, it.val, loc)
				if err != nil {
					return err
				}
				if err := txn.Set(targetTbl.RecordKey(it.h), shadowRowBytes); err != nil {
					return err
				}
				if len(shadowIndices) > 0 {
					idxDatums, err := buildShadowIndexRowDatums(&patcher, sctx, targetTbl, oldCol.ID, castVal, it.h, shadowRowBytes, loc)
					if err != nil {
						return err
					}
					for _, idx := range shadowIndices {
						vals, err := idx.FetchValues(idxDatums, nil)
						if err != nil {
							return err
						}
						if _, err := idx.Create(sctx.GetTableCtx(), txn, vals, it.h, nil); err != nil {
							return err
						}
					}
				}
			}
			return nil
		})
		if err != nil {
			return errors.Trace(err)
		}
		rowCount += int64(len(batch))
	}
	job.SetRowCount(rowCount)
	return nil
}

// runShadowDistBackfill submits a DXF Backfill task (ShadowModifyColumn=true)
// so NextGen tidb-worker nodes stream sorted row SSTs directly to tikv-worker
// and sort/ingest any secondary indexes in a single table scan.
func (w *worker) runShadowDistBackfill(
	jobCtx *jobContext,
	job *model.Job,
	tbl table.Table,
	sr *model.ShadowReorgInfo,
) error {
	ctx := jobCtx.stepCtx
	taskManager, err := diststorage.GetDXFSvcTaskMgr()
	if err != nil {
		return errors.Trace(err)
	}
	taskKey := fmt.Sprintf("ddl/shadow_modcol/%d", job.ID)
	task, err := taskManager.GetTaskByKeyWithHistory(ctx, taskKey)
	if err != nil && !errors.ErrorEqual(err, diststorage.ErrTaskNotFound) {
		return errors.Trace(err)
	}

	if task != nil {
		if task.State == proto.TaskStateSucceed {
			if rc, err := taskManager.GetSubtaskRowCount(w.workCtx, task.ID, proto.BackfillStepReadIndex); err == nil {
				job.SetRowCount(rc)
			}
			return nil
		}
		backoffer := backoff.NewExponential(scheduler.RetrySQLInterval, 2, scheduler.RetrySQLMaxInterval)
		if err = handle.RunWithRetry(ctx, scheduler.RetrySQLTimes, backoffer, logutil.DDLLogger(),
			func(context.Context) (bool, error) {
				return true, handle.ResumeTask(w.workCtx, taskKey)
			}); err != nil {
			return errors.Trace(err)
		}
		err = handle.WaitTaskDoneOrPaused(ctx, task.ID)
		if err == nil {
			if rc, rcErr := taskManager.GetSubtaskRowCount(w.workCtx, task.ID, proto.BackfillStepReadIndex); rcErr == nil {
				job.SetRowCount(rc)
			}
		}
		return errors.Trace(err)
	}

	if job.ReorgMeta != nil && !job.ReorgMeta.UseCloudStorage {
		loadCloudStorageURI(w, job)
	}

	targetInfo, err := tables.BuildShadowTargetTableInfo(tbl.Meta())
	if err != nil {
		return errors.Trace(err)
	}
	shadowIdxs := shadowWritableIndices(targetInfo)
	eleIDs := make([]int64, 0, len(shadowIdxs))
	for _, idx := range shadowIdxs {
		eleIDs = append(eleIDs, idx.ID)
	}

	workerCntLimit := job.ReorgMeta.GetConcurrency()
	requiredSlots, err := adjustConcurrency(ctx, taskManager, workerCntLimit)
	if err != nil {
		return errors.Trace(err)
	}
	rowSize := estimateTableRowSize(w.workCtx, w.store, w.sess.GetRestrictedSQLExecutor(), tbl)
	cloudStorageURI, err := w.resolveCloudStorageURI(job, false)
	if err != nil {
		return errors.Trace(err)
	}
	taskMeta := &BackfillTaskMeta{
		Job:                *job.Clone(),
		EleIDs:             eleIDs,
		EleTypeKey:         meta.ColumnElementKey,
		CloudStorageURI:    cloudStorageURI,
		EstimateRowSize:    rowSize,
		ShadowModifyColumn: true,
		HasShadowIndices:   len(shadowIdxs) > 0,
		Version:            BackfillTaskMetaVersion1,
	}
	metaBytes, err := json.Marshal(taskMeta)
	if err != nil {
		return errors.Trace(err)
	}

	submitted, err := handle.SubmitTaskWithExtraParams(
		ctx,
		taskKey,
		proto.Backfill,
		w.store.GetKeyspace(),
		requiredSlots,
		job.ReorgMeta.TargetScope,
		job.ReorgMeta.MaxNodeCount,
		proto.ExtraParams{PauseOnKVDiskFull: true},
		metaBytes,
	)
	if err != nil {
		return errors.Trace(err)
	}
	err = handle.WaitTaskDoneOrPaused(ctx, submitted.ID)
	if err == nil {
		if rc, rcErr := taskManager.GetSubtaskRowCount(w.workCtx, submitted.ID, proto.BackfillStepReadIndex); rcErr == nil {
			job.SetRowCount(rc)
		}
	}
	return errors.Trace(err)
}

// rewriteRowForShadow patches oldCol in rawRow to the target type using RowPatcher.ReplaceCol
// (falling back to full decode/encode for Row Format V1).
func rewriteRowForShadow(
	patcher *rowcodec.RowPatcher,
	sctx sessionctx.Context,
	oldTbl *tables.TableCommon,
	oldCol, changingCol *table.Column,
	oldColRC *rowcodec.ColInfo,
	h kv.Handle,
	rawRow []byte,
	loc *time.Location,
) (out []byte, castVal types.Datum, err error) {
	checksumEnabled := sctx.GetSessionVars().IsRowLevelChecksumEnabled()
	var checksum rowcodec.Checksum = rowcodec.NoChecksum{}
	if checksumEnabled {
		checksum = rowcodec.RawChecksum{Handle: h}
	}

	if rowcodec.IsNewFormat(rawRow) {
		if err = patcher.Parse(rawRow); err != nil {
			return nil, castVal, errors.Trace(err)
		}
		var (
			oldVal types.Datum
			found  bool
		)
		oldVal, found, err = patcher.DecodeCol(oldColRC, loc)
		if err != nil {
			return nil, castVal, errors.Trace(err)
		}
		if !found {
			oldVal, err = table.GetColOriginDefaultValue(sctx.GetExprCtx(), oldCol.ToInfo())
			if err != nil {
				return nil, castVal, errors.Trace(err)
			}
		}
		castVal, err = table.CastColumnValue(sctx.GetExprCtx(), oldVal, changingCol.ColumnInfo, false, false)
		if err != nil {
			return nil, castVal, errors.Trace(err)
		}
		out, err = patcher.ReplaceCol(oldCol.ID, &castVal, loc, checksum, nil)
		return out, castVal, errors.Trace(err)
	}

	// Row Format V1 fallback: full decode + cast + encode as Row V2.
	cols := oldTbl.Cols()
	colMap := make(map[int64]*types.FieldType, len(cols))
	for _, c := range cols {
		colMap[c.ID] = &c.FieldType
	}
	rowMap, err := tablecodec.DecodeRowToDatumMap(rawRow, colMap, loc)
	if err != nil {
		return nil, castVal, errors.Trace(err)
	}
	oldVal, ok := rowMap[oldCol.ID]
	if !ok {
		oldVal, err = table.GetColOriginDefaultValue(sctx.GetExprCtx(), oldCol.ToInfo())
		if err != nil {
			return nil, castVal, errors.Trace(err)
		}
	}
	castVal, err = table.CastColumnValue(sctx.GetExprCtx(), oldVal, changingCol.ColumnInfo, false, false)
	if err != nil {
		return nil, castVal, errors.Trace(err)
	}
	rowMap[oldCol.ID] = castVal

	colIDs := make([]int64, 0, len(cols))
	vals := make([]types.Datum, 0, len(cols))
	for _, c := range cols {
		if c.ID == changingCol.ID {
			continue
		}
		if d, exists := rowMap[c.ID]; exists {
			colIDs = append(colIDs, c.ID)
			vals = append(vals, d)
		}
	}
	enc := rowcodec.Encoder{Enable: true}
	out, err = enc.Encode(loc, colIDs, vals, checksum, nil)
	return out, castVal, errors.Trace(err)
}

// buildShadowIndexRowDatums decodes only the columns required by shadow secondary
// indexes from a freshly rewritten shadow row (reusing castVal for oldCol).
func buildShadowIndexRowDatums(
	patcher *rowcodec.RowPatcher,
	sctx sessionctx.Context,
	targetTbl *tables.TableCommon,
	oldColID int64,
	castVal types.Datum,
	h kv.Handle,
	shadowRowBytes []byte,
	loc *time.Location,
) ([]types.Datum, error) {
	cols := targetTbl.Cols()
	datums := make([]types.Datum, len(cols))
	needed := make([]bool, len(cols))
	for _, idx := range targetTbl.Indices() {
		if !tables.IsIndexWritable(idx) || idx.Meta().IsColumnarIndex() {
			continue
		}
		if targetTbl.Meta().IsCommonHandle && idx.Meta().Primary {
			continue
		}
		for _, ic := range idx.Meta().Columns {
			if ic.Offset >= 0 && ic.Offset < len(needed) {
				needed[ic.Offset] = true
			}
		}
	}

	if err := patcher.Parse(shadowRowBytes); err != nil {
		return nil, errors.Trace(err)
	}
	var pkColIDs []int64
	var pkColMap map[int64]*types.FieldType
	if targetTbl.Meta().IsCommonHandle {
		if pkIdx := tables.FindPrimaryIndex(targetTbl.Meta()); pkIdx != nil {
			pkColIDs = make([]int64, 0, len(pkIdx.Columns))
			pkColMap = make(map[int64]*types.FieldType, len(pkIdx.Columns))
			for _, ic := range pkIdx.Columns {
				c := targetTbl.Meta().Columns[ic.Offset]
				pkColIDs = append(pkColIDs, c.ID)
				pkColMap[c.ID] = &c.FieldType
			}
		}
	}
	var handleMap map[int64]types.Datum
	if len(pkColIDs) > 0 {
		var err error
		handleMap, err = tablecodec.DecodeHandleToDatumMap(h, pkColIDs, pkColMap, loc, nil)
		if err != nil {
			return nil, errors.Trace(err)
		}
	}

	for _, c := range cols {
		if !needed[c.Offset] {
			continue
		}
		if c.ID == oldColID {
			datums[c.Offset] = castVal
			continue
		}
		if targetTbl.Meta().PKIsHandle && mysql.HasPriKeyFlag(c.GetFlag()) {
			if mysql.HasUnsignedFlag(c.GetFlag()) {
				datums[c.Offset] = types.NewUintDatum(uint64(h.IntValue()))
			} else {
				datums[c.Offset] = types.NewIntDatum(h.IntValue())
			}
			continue
		}
		if handleMap != nil {
			if d, ok := handleMap[c.ID]; ok {
				datums[c.Offset] = d
				continue
			}
		}
		d, found, err := patcher.DecodeCol(&rowcodec.ColInfo{ID: c.ID, Ft: &c.FieldType}, loc)
		if err != nil {
			return nil, errors.Trace(err)
		}
		if !found {
			d, err = table.GetColOriginDefaultValue(sctx.GetExprCtx(), c.ToInfo())
			if err != nil {
				return nil, errors.Trace(err)
			}
		}
		datums[c.Offset] = d
	}
	return datums, nil
}

// sortedKVEntry is a pre-sorted, codec-encoded KV pair for direct SST ingest.
type sortedKVEntry struct {
	key []byte
	val []byte
}

// sortedSliceEngine implements engineapi.Engine + engineapi.IngestData for a
// strictly sorted in-memory batch of codec-encoded KV pairs.
type sortedSliceEngine struct {
	id            string
	entries       []sortedKVEntry
	ts            uint64
	totalSize     int64
	importedSize  atomic.Int64
	importedCount atomic.Int64
}

var (
	_ engineapi.Engine      = (*sortedSliceEngine)(nil)
	_ engineapi.IngestData  = (*sortedSliceEngine)(nil)
	_ engineapi.ForwardIter = (*sortedSliceIter)(nil)
)

func (e *sortedSliceEngine) ID() string { return e.id }

func (e *sortedSliceEngine) KVStatistics() (int64, int64) {
	return e.totalSize, int64(len(e.entries))
}

func (e *sortedSliceEngine) ImportedStatistics() (int64, int64) {
	return e.importedSize.Load(), e.importedCount.Load()
}

func (*sortedSliceEngine) ConflictInfo() engineapi.ConflictInfo { return engineapi.ConflictInfo{} }

func (e *sortedSliceEngine) GetKeyRange() ([]byte, []byte, error) {
	if len(e.entries) == 0 {
		return nil, nil, nil
	}
	start := e.entries[0].key
	end := kv.Key(e.entries[len(e.entries)-1].key).Next()
	return start, end, nil
}

func (e *sortedSliceEngine) GetRegionSplitKeys() ([][]byte, error) {
	start, end, err := e.GetKeyRange()
	if err != nil || len(start) == 0 {
		return nil, err
	}
	return [][]byte{start, end}, nil
}

func (e *sortedSliceEngine) LoadIngestData(ctx context.Context, outCh chan<- engineapi.DataAndRanges) error {
	start, end, err := e.GetKeyRange()
	if err != nil || len(start) == 0 {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case outCh <- engineapi.DataAndRanges{
		Data:         e,
		SortedRanges: []engineapi.Range{{Start: start, End: end}},
	}:
		return nil
	}
}

func (*sortedSliceEngine) Close() error { return nil }

func (e *sortedSliceEngine) GetFirstAndLastKey(lowerBound, upperBound []byte) ([]byte, []byte, error) {
	lo, hi := e.sliceBounds(lowerBound, upperBound)
	if lo >= hi {
		return nil, nil, nil
	}
	return e.entries[lo].key, e.entries[hi-1].key, nil
}

func (e *sortedSliceEngine) NewIter(_ context.Context, lowerBound, upperBound []byte, _ *membuf.Pool) engineapi.ForwardIter {
	lo, hi := e.sliceBounds(lowerBound, upperBound)
	return &sortedSliceIter{entries: e.entries[lo:hi], idx: -1}
}

func (e *sortedSliceEngine) GetTS() uint64 { return e.ts }
func (*sortedSliceEngine) IncRef()         {}
func (*sortedSliceEngine) DecRef()         {}

func (e *sortedSliceEngine) Finish(totalBytes, totalCount int64) {
	e.importedSize.Add(totalBytes)
	e.importedCount.Add(totalCount)
}

func (e *sortedSliceEngine) sliceBounds(lowerBound, upperBound []byte) (int, int) {
	lo := 0
	if len(lowerBound) > 0 {
		lo = sort.Search(len(e.entries), func(i int) bool {
			return bytes.Compare(e.entries[i].key, lowerBound) >= 0
		})
	}
	hi := len(e.entries)
	if len(upperBound) > 0 {
		hi = sort.Search(len(e.entries), func(i int) bool {
			return bytes.Compare(e.entries[i].key, upperBound) >= 0
		})
	}
	if hi < lo {
		hi = lo
	}
	return lo, hi
}

type sortedSliceIter struct {
	entries []sortedKVEntry
	idx     int
}

func (it *sortedSliceIter) First() bool {
	it.idx = 0
	return len(it.entries) > 0
}

func (it *sortedSliceIter) Valid() bool {
	return it.idx >= 0 && it.idx < len(it.entries)
}

func (it *sortedSliceIter) Next() bool {
	it.idx++
	return it.idx < len(it.entries)
}

func (it *sortedSliceIter) Key() []byte   { return it.entries[it.idx].key }
func (it *sortedSliceIter) Value() []byte { return it.entries[it.idx].val }
func (*sortedSliceIter) Close() error     { return nil }
func (*sortedSliceIter) Error() error     { return nil }
func (*sortedSliceIter) ReleaseBuf()      {}

// shadowModifyColumnStepExecutor executes BackfillStepReadIndex for a shadow
// MODIFY COLUMN DXF task: scans oldTblID ranges at a consistent snapshot TS,
// streams pre-sorted shadow row KVs directly into tikv-worker/TiKV SST ingest,
// and writes secondary index KVs (if any) to S3 globalsort for MergeSort/Ingest.
type shadowModifyColumnStepExecutor struct {
	taskexecutor.BaseStepExecutor
	job             *model.Job
	store           kv.Storage
	sessPool        *sess.Pool
	oldTbl          *tables.TableCommon
	targetTbl       *tables.TableCommon
	shadowIndices   []table.Index
	cloudStorageURI string
	ingestor        *ingestctrl.Ingestor
	metric          *lightningmetric.Common
	ingestTS        uint64
	snapTS          uint64
	summary         *execute.SubtaskSummary
	flushMu         sync.Mutex
	flushSeq        atomic.Int64
}

func newShadowModifyColumnStepExecutor(
	store kv.Storage,
	sessPool *sess.Pool,
	job *model.Job,
	tbl table.PhysicalTable,
	cloudStorageURI string,
) (*shadowModifyColumnStepExecutor, error) {
	oldTbl, ok := tbl.(*tables.TableCommon)
	if !ok {
		return nil, errors.Errorf("unexpected table type %T for shadow modify column executor", tbl)
	}
	targetTbl, err := tables.BuildShadowTargetTable(oldTbl.Meta())
	if err != nil {
		return nil, errors.Trace(err)
	}
	var shadowIndices []table.Index
	for _, idx := range targetTbl.Indices() {
		if tables.IsIndexWritable(idx) && !idx.Meta().IsColumnarIndex() && !(targetTbl.Meta().IsCommonHandle && idx.Meta().Primary) {
			shadowIndices = append(shadowIndices, idx)
		}
	}
	return &shadowModifyColumnStepExecutor{
		job:             job,
		store:           store,
		sessPool:        sessPool,
		oldTbl:          oldTbl,
		targetTbl:       targetTbl,
		shadowIndices:   shadowIndices,
		cloudStorageURI: cloudStorageURI,
		summary:         &execute.SubtaskSummary{},
	}, nil
}

func (e *shadowModifyColumnStepExecutor) Init(ctx context.Context) error {
	e.metric = metrics.RegisterLightningCommonMetricsForDDL(e.job.ID)
	ctx = lightningmetric.WithCommonMetric(ctx, e.metric)
	concurrency := max(int(e.GetResource().CPU.Capacity()), 2)
	ingestor, err := ingest.CreateIngestor(ctx, e.store, e.job, concurrency)
	if err != nil {
		return errors.Trace(err)
	}
	// Avoid serializing parallel 64 MiB chunk flushes on PD pause/resume HTTP calls.
	ingestor.PausePDSchedulerScope = ""
	e.ingestor = ingestor

	ver, err := e.store.CurrentVersion(kv.GlobalTxnScope)
	if err != nil {
		return errors.Trace(err)
	}
	e.snapTS = ver.Ver

	ingestTS, err := allocNewTS(ctx, e.store.(kv.StorageWithPD))
	if err != nil {
		return errors.Trace(err)
	}
	e.ingestTS = ingestTS
	return nil
}

func (e *shadowModifyColumnStepExecutor) Cleanup(ctx context.Context) error {
	if e.ingestor != nil {
		e.ingestor.Close()
	}
	if e.metric != nil {
		metrics.UnregisterLightningCommonMetricsForDDL(e.job.ID, e.metric)
	}
	return nil
}

func (e *shadowModifyColumnStepExecutor) RunSubtask(ctx context.Context, subtask *proto.Subtask) error {
	sr := e.oldTbl.Meta().ShadowReorg
	if sr == nil {
		return errors.New("shadow reorg info missing in shadowModifyColumnStepExecutor")
	}
	var sm BackfillSubTaskMeta
	if err := json.Unmarshal(subtask.Meta, &sm); err != nil {
		return errors.Trace(err)
	}

	sctx, err := e.sessPool.Get()
	if err != nil {
		return errors.Trace(err)
	}
	restore := restoreSessCtx(sctx)
	defer func() {
		restore(sctx)
		e.sessPool.Put(sctx)
	}()
	if err := initSessCtx(sctx, e.job.ReorgMeta); err != nil {
		return errors.Trace(err)
	}

	var oldCol, changingCol *table.Column
	for _, c := range e.oldTbl.Columns {
		if c.ID == sr.OldColID {
			oldCol = c
		}
		if c.ID == sr.ChangingColID {
			changingCol = c
		}
	}
	if oldCol == nil || changingCol == nil {
		return errors.Errorf("shadow reorg columns not found: old=%d changing=%d", sr.OldColID, sr.ChangingColID)
	}
	oldColRC := &rowcodec.ColInfo{ID: oldCol.ID, Ft: &oldCol.FieldType}

	// Optional external S3 writers for secondary indexes (when table has indexes).
	var (
		idxWriters []*simplesst.Writer
		idxMetas   []*globalsort.SortedKVMeta
		extStore   storeapi.Storage
	)
	if e.ingestor != nil {
		e.ingestor.SetCollector(&ingestCollector{
			meterRec: e.GetMeterRecorder(),
		})
	}
	tikvCodec := e.store.GetCodec()
	if len(e.shadowIndices) > 0 && len(e.cloudStorageURI) > 0 {
		accessRec, s, err := handle.NewObjStoreWithRecording(ctx, e.cloudStorageURI)
		if err != nil {
			return errors.Trace(err)
		}
		extStore = s
		defer func() {
			extStore.Close()
			e.summary.MergeObjStoreRequests(&accessRec.Requests)
			e.GetMeterRecorder().MergeObjStoreAccess(accessRec)
		}()
		idxMetas = make([]*globalsort.SortedKVMeta, len(e.shadowIndices))
		idxWriters = make([]*simplesst.Writer, len(e.shadowIndices))
		memLimit := max(int(e.GetResource().Mem.Capacity()/int64(len(e.shadowIndices)+2)), 16*1024*1024)
		blockSize := simplesst.GetAdjustedBlockSize(uint64(memLimit), simplesst.DefaultBlockSize)
		prefix := path.Join(strconv.Itoa(int(subtask.TaskID)), strconv.Itoa(int(subtask.ID)))
		for i := range e.shadowIndices {
			kvMeta := &globalsort.SortedKVMeta{}
			idxMetas[i] = kvMeta
			idxWriters[i] = simplesst.NewWriterBuilder().
				SetOnCloseFunc(kvMeta.MergeSummary).
				SetMemorySizeLimit(uint64(memLimit)).
				SetTiKVCodec(tikvCodec).
				SetBlockSize(blockSize).
				SetGroupOffset(i).
				SetOnDup(engineapi.OnDuplicateKeyError).
				Build(extStore, prefix, uuid.New().String())
		}
	}

	// Snapshot scan [sm.RowStart, sm.RowEnd) on oldTblID.
	snap := e.store.GetSnapshot(kv.NewVersion(e.snapTS))
	snap.SetOption(kv.NotFillCache, true)
	snap.SetOption(kv.ScanBatchSize, 2048)
	snap.SetOption(kv.RequestSourceInternal, true)

	iter, err := snap.Iter(sm.RowStart, sm.RowEnd)
	if err != nil {
		return errors.Trace(err)
	}
	defer iter.Close()

	var (
		patcher      rowcodec.RowPatcher
		chunkEntries = make([]sortedKVEntry, 0, 16384)
		chunkBytes   int64
		rowCount     int64
		idxKeyBuf    []byte
	)
	loc := sctx.GetSessionVars().Location()
	ec := sctx.GetExprCtx().GetEvalCtx().ErrCtx()
	needRestored := collate.NewCollationEnabled()

	// Async double-buffered row ingest: overlaps scanning/patching the next 64 MiB
	// chunk with tikv-worker SST creation + TiKV /ingest_s3.
	flushCh := make(chan *sortedSliceEngine, 1)
	flushDone := make(chan error, 1)
	go func() {
		var firstErr error
		for eng := range flushCh {
			if firstErr != nil {
				continue
			}
			if err := e.ingestor.IngestEngine(ctx, eng, int64(config.SplitRegionSize), int64(config.SplitRegionKeys)); err != nil {
				firstErr = errors.Trace(err)
			}
		}
		flushDone <- firstErr
	}()
	flusherClosed := false
	waitFlusher := func() error {
		if !flusherClosed {
			close(flushCh)
			flusherClosed = true
			return <-flushDone
		}
		return nil
	}
	defer func() {
		if !flusherClosed {
			close(flushCh)
			<-flushDone
		}
	}()

	// Use deterministic subtask TS (allocated once by the scheduler) so subtask
	// retries on any tidb-worker overwrite identical (key, ts) idempotently.
	rowIngestTS := e.ingestTS
	if sm.TS > 0 {
		rowIngestTS = sm.TS
	}
	// Bound flush memory dynamically to stay safe on small 2C8G/4C16G tidb-worker pods.
	flushThreshold := int64(shadowRowFlushBytes)
	if memCap := e.GetResource().Mem.Capacity(); memCap > 0 {
		flushThreshold = max(min(memCap/8, int64(shadowRowFlushBytes)), 8*1024*1024)
	}

	flushRows := func() error {
		if len(chunkEntries) == 0 {
			return nil
		}
		eng := &sortedSliceEngine{
			id:        fmt.Sprintf("shadow-row-%d-%d-%d", e.job.ID, subtask.ID, e.flushSeq.Add(1)),
			entries:   chunkEntries,
			ts:        rowIngestTS,
			totalSize: chunkBytes,
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case flushCh <- eng:
		}
		chunkEntries = make([]sortedKVEntry, 0, 16384)
		chunkBytes = 0
		return nil
	}

	for iter.Valid() {
		if err := ctx.Err(); err != nil {
			return err
		}
		h, err := tablecodec.DecodeRowKey(iter.Key())
		if err != nil {
			return errors.Trace(err)
		}
		shadowRowBytes, castVal, err := rewriteRowForShadow(&patcher, sctx, e.oldTbl, oldCol, changingCol, oldColRC, h, iter.Value(), loc)
		if err != nil {
			return errors.Trace(err)
		}
		rawShadowKey := e.targetTbl.RecordKey(h)
		encShadowKey := tikvCodec.EncodeKey(rawShadowKey)
		chunkEntries = append(chunkEntries, sortedKVEntry{key: encShadowKey, val: shadowRowBytes})
		chunkBytes += int64(len(encShadowKey) + len(shadowRowBytes))
		rowCount++

		if len(idxWriters) > 0 {
			idxDatums, err := buildShadowIndexRowDatums(&patcher, sctx, e.targetTbl, oldCol.ID, castVal, h, shadowRowBytes, loc)
			if err != nil {
				return errors.Trace(err)
			}
			for i, idx := range e.shadowIndices {
				vals, err := idx.FetchValues(idxDatums, nil)
				if err != nil {
					return errors.Trace(err)
				}
				idxKey, distinct, err := idx.GenIndexKey(ec, loc, vals, h, idxKeyBuf[:0])
				if err != nil {
					return errors.Trace(err)
				}
				needRestoredData := tables.NeedRestoredData(needRestored, idx.Meta().Columns, e.targetTbl.Meta().Columns)
				idxVal, err := tablecodec.GenIndexValuePortal(needRestored, loc, e.targetTbl.Meta(), idx.Meta(), needRestoredData, distinct, false, vals, h, 0, nil, nil)
				if err != nil {
					return errors.Trace(err)
				}
				if err := idxWriters[i].WriteRow(ctx, idxKey, idxVal, nil); err != nil {
					return ingest.TryConvertToKeyExistsErr(err, idx.Meta(), e.targetTbl.Meta())
				}
			}
		}

		if chunkBytes >= flushThreshold {
			if err := flushRows(); err != nil {
				return err
			}
		}
		if err := iter.Next(); err != nil {
			return errors.Trace(err)
		}
	}

	if err := flushRows(); err != nil {
		return err
	}
	if err := waitFlusher(); err != nil {
		return err
	}

	// Close secondary index S3 writers and record external subtask meta for MergeSort/Ingest.
	if len(idxWriters) > 0 {
		eleIDs := make([]int64, len(e.shadowIndices))
		for i, w := range idxWriters {
			eleIDs[i] = e.shadowIndices[i].Meta().ID
			if err := w.Close(ctx); err != nil {
				return ingest.TryConvertToKeyExistsErr(err, e.shadowIndices[i].Meta(), e.targetTbl.Meta())
			}
		}
		sm.PhysicalTableID = e.targetTbl.Meta().ID
		sm.EleIDs = eleIDs
		sm.MetaGroups = idxMetas
		if extStore != nil {
			if err := writeExternalBackfillSubTaskMeta(ctx, extStore, &sm, globalsort.SubtaskMetaPath(subtask.TaskID, subtask.ID)); err != nil {
				return errors.Trace(err)
			}
		}
		rawMeta, err := sm.Marshal()
		if err != nil {
			return errors.Trace(err)
		}
		subtask.Meta = rawMeta
	}

	e.summary.RowCnt.Add(rowCount)
	return nil
}

func (e *shadowModifyColumnStepExecutor) RealtimeSummary() *execute.SubtaskSummary {
	return e.summary
}

func (e *shadowModifyColumnStepExecutor) ResetSummary() {
	e.summary.Reset()
}

