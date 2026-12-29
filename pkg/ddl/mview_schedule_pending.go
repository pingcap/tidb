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
	"fmt"
	"strings"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/ddl/logutil"
	"github.com/pingcap/tidb/pkg/ddl/notifier"
	sess "github.com/pingcap/tidb/pkg/ddl/session"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	storeerr "github.com/pingcap/tidb/pkg/store/driver/error"
	exeerrors "github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"go.uber.org/zap"
)

const (
	pendingMV              = "MV"
	pendingMLog            = "MLOG"
	mvScheduleApplyTimeout = 2 * time.Second
)

// HandleMVScheduleEvent uses the notifier transaction so recording a pending
// ALTER and acknowledging its event commit together. Never wait on an info row
// here: a refresh or purge can hold that lock for a long time.
func HandleMVScheduleEvent(ctx context.Context, sctx sessionctx.Context, event *notifier.SchemaChangeEvent) error {
	se := sess.NewSession(sctx)
	// DDL may already have retired an ID by the time its ALTER event is
	// delivered. Replay the later retirement in the same handler's order.
	switch event.GetType() {
	case model.ActionMViewRefreshOutOfPlaceCutover:
		mv, oldMV := event.GetMViewRefreshOutOfPlaceCutoverInfo()
		if err := moveLateMVSchedule(ctx, se, pendingMV, oldMV, mv); err != nil {
			return err
		}
		log, oldLog := event.GetMViewRefreshOutOfPlaceCutoverMLogInfo()
		return moveLateMVSchedule(ctx, se, pendingMLog, oldLog, log)
	case model.ActionDropTable:
		return removeLateMVSchedules(ctx, se, []any{event.GetDropTableInfo().ID})
	case model.ActionDropSchema:
		var ids []any
		for _, tbl := range event.GetDropSchemaInfo().Tables {
			if tbl.IsMVOrMLog {
				ids = append(ids, tbl.ID)
			}
		}
		if len(ids) > 0 {
			return removeLateMVSchedules(ctx, se, ids)
		}
	}
	jobID, ver := event.GetMViewScheduleVersion()
	if ver == 0 {
		return nil
	}
	switch event.GetType() {
	case model.ActionAlterMaterializedViewRefresh:
		return recordPendingMVSchedule(ctx, se, pendingMV, event.GetAlterMaterializedViewRefreshInfo().ID, jobID, ver)
	case model.ActionAlterMaterializedViewLogPurge:
		return recordPendingMVSchedule(ctx, se, pendingMLog, event.GetAlterMaterializedViewLogPurgeInfo().ID, jobID, ver)
	}
	return nil
}

func moveLateMVSchedule(ctx context.Context, se *sess.Session, kind string, old, replacement *model.TableInfo) error {
	if old == nil || replacement == nil {
		return nil
	}
	rows, err := se.Execute(ctx, `SELECT DDL_JOB_ID, SCHEMA_VERSION FROM mysql.tidb_mvservice_schedule_sync_state
WHERE OBJECT_TYPE = %? AND OBJECT_ID = %? AND STATE = 'PENDING' FOR UPDATE NOWAIT`,
		"mview-schedule-retired", kind, old.ID)
	if err != nil || len(rows) == 0 {
		return err
	}
	if err = recordPendingMVSchedule(ctx, se, kind, replacement.ID, rows[0].GetInt64(0), rows[0].GetInt64(1)); err != nil {
		return err
	}
	return deletePendingMVSchedules(ctx, se, kind, []any{old.ID})
}

func removeLateMVSchedules(ctx context.Context, se *sess.Session, ids []any) error {
	// Preserve any state restored by FLASHBACK before the DROP event arrived.
	/* #nosec G202: only the placeholder count is dynamic. */
	sql := `DELETE FROM mysql.tidb_mvservice_schedule_sync_state
WHERE STATE = 'PENDING' AND OBJECT_TYPE IN ('MV', 'MLOG') AND OBJECT_ID IN (` + strings.Repeat("%?,", len(ids)-1) + `%?)
AND NOT EXISTS (SELECT 1 FROM mysql.tidb_mview_refresh_info WHERE MVIEW_ID = OBJECT_ID)
AND NOT EXISTS (SELECT 1 FROM mysql.tidb_mlog_purge_info WHERE MLOG_ID = OBJECT_ID)`
	_, err := se.Execute(ctx, sql, "mview-schedule-drop-retired", ids...)
	return err
}

// A delayed ALTER event and a FLASHBACK snapshot can both supply the same
// row. Keep the newer schedule. At equal versions APPLIED must win even if
// a refresh has since exhausted NEXT. Assign SCHEMA_VERSION last.
const mergeMVScheduleSQL = `
ON DUPLICATE KEY UPDATE
DDL_JOB_ID = IF(SCHEMA_VERSION < VALUES(SCHEMA_VERSION), VALUES(DDL_JOB_ID), DDL_JOB_ID),
STATE = CASE
    WHEN SCHEMA_VERSION < VALUES(SCHEMA_VERSION) THEN VALUES(STATE)
    WHEN SCHEMA_VERSION = VALUES(SCHEMA_VERSION) AND VALUES(STATE) = 'APPLIED' THEN 'APPLIED'
    ELSE STATE END,
SCHEMA_VERSION = GREATEST(SCHEMA_VERSION, VALUES(SCHEMA_VERSION))`

func recordPendingMVSchedule(ctx context.Context, se *sess.Session, kind string, id, jobID, ver int64) error {
	// Bound contention with the worker without delaying all other subscribers.
	vars := se.GetSessionVars()
	oldWait := vars.LockWaitTimeout
	vars.LockWaitTimeout = min(oldWait, mvScheduleApplyTimeout.Milliseconds())
	defer func() { vars.LockWaitTimeout = oldWait }()
	_, err := se.Execute(ctx, `INSERT INTO mysql.tidb_mvservice_schedule_sync_state
(OBJECT_TYPE, OBJECT_ID, DDL_JOB_ID, SCHEMA_VERSION, STATE) VALUES (%?, %?, %?, %?, 'PENDING')`+mergeMVScheduleSQL,
		"mview-schedule-pending-upsert", kind, id, jobID, ver)
	return err
}

func deletePendingMVSchedules(ctx context.Context, se *sess.Session, kind string, ids []any) error {
	/* #nosec G202: only the placeholder count is dynamic. */
	sql := "DELETE FROM mysql.tidb_mvservice_schedule_sync_state WHERE OBJECT_TYPE = %? AND OBJECT_ID IN (" + strings.Repeat("%?,", len(ids)-1) + "%?)"
	_, err := se.Execute(ctx, sql, "mview-schedule-pending-delete", append([]any{kind}, ids...)...)
	return err
}

func migratePendingMVSchedule(ctx context.Context, se *sess.Session, kind string, oldID, newID int64) error {
	_, err := se.Execute(ctx, "UPDATE mysql.tidb_mvservice_schedule_sync_state SET OBJECT_ID = %? WHERE OBJECT_TYPE = %? AND OBJECT_ID = %?",
		"mview-schedule-pending-migrate", newID, kind, oldID)
	return err
}

// The definition is already public and synchronized. Finish this attempt
// before releasing the job to the next ALTER, independently of the history
// transaction. A failed attempt leaves the durable notifier event as fallback.
func (w *worker) applyMVScheduleAfterSchemaSync(job *model.Job) {
	spec := refreshScheduleSpec(job.TableID)
	if job.Type == model.ActionAlterMaterializedViewLogPurge {
		spec = purgeScheduleSpec(job.TableID)
	}
	sctx, err := w.sessPool.Get()
	if err == nil {
		defer w.sessPool.Put(sctx)
		ctx := kv.WithInternalSourceType(w.workCtx, kv.InternalTxnDDL)
		err = spec.apply(ctx, sess.NewSession(sctx), job.SchemaName, job.BinlogInfo.TableInfo, job.ID, job.BinlogInfo.SchemaVersion, false)
	}
	if err == nil {
		return
	}

	reason := ""
	if storeerr.ErrLockAcquireFailAndNoWaitSet.Equal(err) || storeerr.ErrLockWaitTimeout.Equal(err) ||
		exeerrors.ErrDeadlock.Equal(err) || kv.ErrWriteConflict.Equal(err) {
		reason = " due to row lock contention"
	}
	logutil.DDLLogger().Warn("deferred materialized view schedule update", zap.Int64("jobID", job.ID), zap.Int64("tableID", job.TableID), zap.Error(err))
	job.Warning = toTError(errors.Errorf("%s: metadata updated but failed to update %s.%s%s; the materialized view service will retry", spec.operation, spec.infoTable, spec.scheduleColumn, reason))
}

// RepairMaterializedViewSchedule retries a pending ALTER using the current
// definition. A delayed retry can miss START WITH. A NULL runtime value alone
// cannot identify missing work because NEXT may have ended.
func RepairMaterializedViewSchedule(ctx context.Context, sctx sessionctx.Context, kind string, id, jobID, ver int64) error {
	is := sctx.GetLatestISWithoutSessExt()
	if is.SchemaMetaVersion() < ver {
		return nil
	}
	tbl, ok := is.TableInfoByID(id)
	if !ok || tbl.State != model.StatePublic {
		return nil
	}
	db, ok := is.SchemaByID(tbl.DBID)
	if !ok {
		return nil
	}
	var spec alterMaterializedScheduleInfoUnixSecondsUpdateSpec
	switch kind {
	case pendingMV:
		if tbl.MaterializedView == nil || !tbl.MaterializedView.GetInitBuildState().IsReady() {
			return nil
		}
		spec = refreshScheduleSpec(id)
	case pendingMLog:
		if tbl.MaterializedViewLog == nil {
			return nil
		}
		spec = purgeScheduleSpec(id)
	default:
		return errors.Errorf("unknown pending materialized view schedule type %q", kind)
	}
	return spec.apply(ctx, sess.NewSession(sctx), db.Name.O, tbl, jobID, ver, true)
}

func (spec alterMaterializedScheduleInfoUnixSecondsUpdateSpec) apply(
	ctx context.Context, se *sess.Session, schema string, tbl *model.TableInfo, jobID, ver int64, repair bool,
) error {
	ctx, cancel := context.WithTimeout(ctx, mvScheduleApplyTimeout)
	defer cancel()
	var next *int64
	var shouldUpdate bool
	var err error
	if spec.objectType == pendingMV {
		mv := tbl.MaterializedView
		next, shouldUpdate, err = deriveMaterializedScheduleNextUnixSecondsForDDL(ctx, se, schema, tbl.Name.O,
			mv.RefreshStartWith, mv.RefreshNext, mv.RefreshScheduleSQLMode, logAlterMaterializedViewRefreshNextUnixSecondsUpdateNull)
	} else {
		log := tbl.MaterializedViewLog
		next, shouldUpdate, err = deriveMaterializedScheduleNextUnixSecondsForDDL(ctx, se, schema, tbl.Name.O,
			log.PurgeStartWith, log.PurgeNext, log.PurgeScheduleSQLMode, logAlterMaterializedViewLogPurgeNextUnixSecondsUpdateNull)
	}
	if err != nil || !shouldUpdate {
		return errors.Trace(err)
	}

	// RR point reads also lock absent primary keys on first use. Keep the
	// insert protected by uniqueness and bound waits for non-point plans too.
	vars := se.GetSessionVars()
	oldIsolation, err := vars.SetSystemVarWithOldStateAsRet(vardef.TxnIsolation, ast.RepeatableRead)
	if err != nil {
		return errors.Trace(err)
	}
	oldWait := vars.LockWaitTimeout
	vars.LockWaitTimeout = min(oldWait, mvScheduleApplyTimeout.Milliseconds())
	defer func() {
		vars.LockWaitTimeout = oldWait
		if err := vars.SetSystemVar(vardef.TxnIsolation, oldIsolation); err != nil {
			logutil.DDLLogger().Warn("failed to restore schedule transaction isolation", zap.Error(err))
		}
	}()
	updated, err := spec.updateSchedule(ctx, se, jobID, ver, next, repair)
	if err != nil {
		return errors.Trace(err)
	}
	if updated && spec.objectType == pendingMV && next == nil {
		if err := clearDisabledMVRefreshAlert(ctx, se, spec.objectID); err != nil {
			logutil.DDLLogger().Warn("failed to clear disabled refresh alert", zap.Int64("mviewID", spec.objectID), zap.Error(err))
		}
	}
	return nil
}

// Lock info before state on both paths. Never hold the state row while
// competing with refresh or purge. Only the worker can advance the version,
// whereas repair must still own exactly the pending version it read.
func (spec alterMaterializedScheduleInfoUnixSecondsUpdateSpec) updateSchedule(
	ctx context.Context, se *sess.Session, jobID, ver int64, next *int64, repair bool,
) (bool, error) {
	if err := se.BeginPessimistic(ctx); err != nil {
		return false, errors.Trace(err)
	}
	committed := false
	defer func() {
		if !committed {
			se.Rollback()
		}
	}()

	sql := fmt.Sprintf("SELECT 1 FROM %s WHERE %s = %%? FOR UPDATE NOWAIT", spec.infoTable, spec.idColumn)
	info, err := se.Execute(ctx, sql, spec.operation+"-lock-info-row", spec.objectID)
	if err != nil {
		return false, errors.Trace(spec.tableNotExistsErrConverter(err))
	}
	if len(info) == 0 {
		return false, errors.New(spec.rowMissingErr)
	}
	rows, err := se.Execute(ctx, `SELECT DDL_JOB_ID, SCHEMA_VERSION, STATE FROM mysql.tidb_mvservice_schedule_sync_state
WHERE OBJECT_TYPE = %? AND OBJECT_ID = %? FOR UPDATE NOWAIT`, "mview-schedule-lock", spec.objectType, spec.objectID)
	if err != nil {
		return false, errors.Trace(err)
	}
	if len(rows) == 0 {
		if repair {
			return false, nil
		}
		_, err = se.Execute(ctx, `INSERT INTO mysql.tidb_mvservice_schedule_sync_state
(OBJECT_TYPE, OBJECT_ID, DDL_JOB_ID, SCHEMA_VERSION, STATE) VALUES (%?, %?, %?, %?, 'APPLIED')`,
			"mview-schedule-insert", spec.objectType, spec.objectID, jobID, ver)
	} else {
		row := rows[0]
		current := row.GetInt64(1)
		if current > ver || (repair && current != ver) {
			return false, nil
		}
		if current == ver && (row.GetInt64(0) != jobID || row.GetString(2) != "PENDING") {
			return false, nil
		}
		_, err = se.Execute(ctx, `UPDATE mysql.tidb_mvservice_schedule_sync_state
SET DDL_JOB_ID = %?, SCHEMA_VERSION = %?, STATE = 'APPLIED' WHERE OBJECT_TYPE = %? AND OBJECT_ID = %?`,
			"mview-schedule-apply", jobID, ver, spec.objectType, spec.objectID)
	}
	if err != nil {
		return false, errors.Trace(err)
	}
	var value any
	if next != nil {
		value = *next
	}
	sql = fmt.Sprintf("UPDATE %s SET %s = %%? WHERE %s = %%?", spec.infoTable, spec.scheduleColumn, spec.idColumn)
	if _, err := se.Execute(ctx, sql, spec.operation+"-update-schedule-unix-seconds", value, spec.objectID); err != nil {
		return false, errors.Trace(spec.tableNotExistsErrConverter(err))
	}
	if err := se.Commit(ctx); err != nil {
		return false, errors.Trace(err)
	}
	committed = true
	return true, nil
}
