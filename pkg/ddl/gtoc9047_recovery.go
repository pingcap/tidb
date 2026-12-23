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
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	sess "github.com/pingcap/tidb/pkg/ddl/internal/session"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/types"
	"github.com/pingcap/tidb/pkg/privilege"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

const gtoc9047IndexNamePrefix = "gtoc9047_pk_"

type gtoc9047TargetConfig struct {
	SchemaName         string
	TableName          string
	SchemaID           int64
	TableID            int64
	PriorJobID         int64
	PriorJobStartTS    uint64
	PriorJobFinishedTS uint64
	EntityIdxID        int64
	ResidualIdxID      int64
	MaxIndexID         int64
	AuditLogColID      int64
	AuditLogColOffset  int
}

// gtoc9047Target pins this hotfix strictly to the verified GTOC-9047 production
// cluster, database, table, residual index, column, and historical job 11995.
// Tests in package ddl may override this variable with t.Cleanup restoration.
var gtoc9047Target = gtoc9047TargetConfig{
	SchemaName:         "packdispatch_service",
	TableName:          "audit_logs",
	SchemaID:           104,
	TableID:            7003,
	PriorJobID:         11995,
	PriorJobStartTS:    471057340334866533,
	PriorJobFinishedTS: 471060559817080917,
	EntityIdxID:        1,
	ResidualIdxID:      4,
	MaxIndexID:         4,
	AuditLogColID:      8,
	AuditLogColOffset:  7,
}

// gtoc9047PublishMu serializes concurrent recovery attempts on the same DDL
// owner so duplicate submissions observe the already-enqueued job or updated
// TableInfo cleanly.
var gtoc9047PublishMu sync.Mutex

type gtoc9047RecoveryTag struct {
	PriorJobID int64
	SchemaID   int64
	TableID    int64
	UpdateTS   uint64
}

func normalizeGTOC9047Query(query string) string {
	q := strings.TrimSpace(query)
	q = strings.TrimSuffix(q, ";")
	return strings.TrimSpace(q)
}

func formatGTOC9047IndexName(tag gtoc9047RecoveryTag) string {
	return fmt.Sprintf("%s%d_%d_%d_%d", gtoc9047IndexNamePrefix, tag.PriorJobID, tag.SchemaID, tag.TableID, tag.UpdateTS)
}

// formatGTOC9047RecoverySQL formats the recovery DDL statement.
// It intentionally uses DROP INDEX on a synthetic non-existent index name (with
// no SQL comments) so an unpatched stock v7.5.1 node always rejects it at the
// SQL layer with Error 1091 ("Can't DROP ...; check that column/key exists"),
// even if a client strips SQL comments or retries after cleanup finishes.
func formatGTOC9047RecoverySQL(schemaName, tableName string, tag gtoc9047RecoveryTag) string {
	return fmt.Sprintf(
		"ALTER TABLE %s.%s DROP INDEX %s",
		schemaName, tableName, formatGTOC9047IndexName(tag),
	)
}

func isGTOC9047RecoveryIndexName(indexName model.CIStr) bool {
	return strings.HasPrefix(indexName.L, gtoc9047IndexNamePrefix)
}

func parseGTOC9047RecoveryIndexName(indexName string) (gtoc9047RecoveryTag, bool) {
	var tag gtoc9047RecoveryTag
	if !strings.HasPrefix(indexName, gtoc9047IndexNamePrefix) {
		return tag, false
	}
	n, err := fmt.Sscanf(indexName, gtoc9047IndexNamePrefix+"%d_%d_%d_%d",
		&tag.PriorJobID, &tag.SchemaID, &tag.TableID, &tag.UpdateTS)
	if err != nil || n != 4 {
		return gtoc9047RecoveryTag{}, false
	}
	if tag.PriorJobID <= 0 || tag.SchemaID <= 0 || tag.TableID <= 0 || tag.UpdateTS == 0 {
		return gtoc9047RecoveryTag{}, false
	}
	if indexName != formatGTOC9047IndexName(tag) {
		return gtoc9047RecoveryTag{}, false
	}
	return tag, true
}

func parseGTOC9047RecoveryRequest(query string, indexName model.CIStr) (gtoc9047RecoveryTag, bool) {
	tag, ok := parseGTOC9047RecoveryIndexName(indexName.O)
	if !ok {
		return gtoc9047RecoveryTag{}, false
	}
	cfg := gtoc9047Target
	if normalizeGTOC9047Query(query) != formatGTOC9047RecoverySQL(cfg.SchemaName, cfg.TableName, tag) {
		return gtoc9047RecoveryTag{}, false
	}
	return tag, true
}

func validateGTOC9047TableInfo(schemaID int64, schemaName string, tblInfo *model.TableInfo, tag gtoc9047RecoveryTag) (*model.IndexInfo, *model.ColumnInfo, error) {
	cfg := gtoc9047Target
	if schemaID != cfg.SchemaID || schemaID != tag.SchemaID || schemaName != cfg.SchemaName {
		return nil, nil, errors.Errorf("schema mismatch: got (%d,%s), want (%d,%s)", schemaID, schemaName, cfg.SchemaID, cfg.SchemaName)
	}
	if tblInfo == nil {
		return nil, nil, errors.New("table info is nil")
	}
	if tblInfo.ID != cfg.TableID || tblInfo.ID != tag.TableID || tblInfo.Name.L != cfg.TableName {
		return nil, nil, errors.Errorf("table mismatch: got (%d,%s), want (%d,%s)", tblInfo.ID, tblInfo.Name.L, cfg.TableID, cfg.TableName)
	}
	if tag.PriorJobID != cfg.PriorJobID {
		return nil, nil, errors.Errorf("prior job mismatch: got %d, want %d", tag.PriorJobID, cfg.PriorJobID)
	}
	if tblInfo.State != model.StatePublic {
		return nil, nil, errors.Errorf("unexpected table state: %v", tblInfo.State)
	}
	if tblInfo.TableCacheStatusType != model.TableCacheStatusDisable {
		return nil, nil, errors.New("table cache is enabled")
	}
	if tblInfo.PKIsHandle || tblInfo.IsCommonHandle || tblInfo.Partition != nil || len(tblInfo.ForeignKeys) != 0 {
		return nil, nil, errors.New("table attributes mismatch (pk_is_handle/common_handle/partition/fk)")
	}
	if tblInfo.UpdateTS != tag.UpdateTS {
		return nil, nil, errors.Errorf("table update_timestamp mismatch: live=%d, tag=%d", tblInfo.UpdateTS, tag.UpdateTS)
	}
	if len(tblInfo.Columns) != 8 || tblInfo.MaxIndexID != cfg.MaxIndexID {
		return nil, nil, errors.Errorf("column count or max_idx_id mismatch: cols=%d max_idx_id=%d", len(tblInfo.Columns), tblInfo.MaxIndexID)
	}

	col := tblInfo.Columns[cfg.AuditLogColOffset]
	if col.ID != cfg.AuditLogColID || col.Name.L != "audit_log_id" || col.State != model.StatePublic ||
		col.GetType() != mysql.TypeVarchar || col.GetFlen() != 36 || col.GetCollate() != "utf8_bin" {
		return nil, nil, errors.Errorf("column audit_log_id mismatch: id=%d name=%s state=%v tp=%v flen=%d collate=%s",
			col.ID, col.Name.L, col.State, col.GetType(), col.GetFlen(), col.GetCollate())
	}

	if len(tblInfo.Indices) == 1 && tblInfo.Indices[0].Name.L == "entity" && tblInfo.Indices[0].ID == cfg.EntityIdxID {
		return nil, nil, errors.New("residual PRIMARY index already absent, nothing to roll back")
	}
	if len(tblInfo.Indices) != 2 {
		return nil, nil, errors.Errorf("unexpected index count: %d", len(tblInfo.Indices))
	}
	entityIdx := tblInfo.Indices[0]
	if entityIdx.ID != cfg.EntityIdxID || entityIdx.Name.L != "entity" || entityIdx.State != model.StatePublic {
		return nil, nil, errors.Errorf("entity index mismatch: id=%d name=%s state=%v", entityIdx.ID, entityIdx.Name.L, entityIdx.State)
	}

	pkIdx := tblInfo.Indices[1]
	if pkIdx.ID != cfg.ResidualIdxID || pkIdx.Name.L != "primary" || !pkIdx.Primary || !pkIdx.Unique ||
		pkIdx.Global || pkIdx.Invisible || pkIdx.MVIndex ||
		len(pkIdx.Columns) != 1 || pkIdx.Columns[0].Offset != cfg.AuditLogColOffset ||
		pkIdx.Columns[0].Name.L != "audit_log_id" || pkIdx.Columns[0].Length != types.UnspecifiedLength ||
		pkIdx.BackfillState != model.BackfillStateRunning {
		return nil, nil, errors.Errorf("residual PRIMARY index metadata mismatch: id=%d name=%s state=%v backfill=%v",
			pkIdx.ID, pkIdx.Name.L, pkIdx.State, pkIdx.BackfillState)
	}

	switch pkIdx.State {
	case model.StateWriteReorganization:
		if col.GetFlag() != mysql.PreventNullInsertFlag {
			return nil, nil, errors.Errorf("expected PreventNullInsertFlag on audit_log_id in WriteReorganization, got flag=%d", col.GetFlag())
		}
	case model.StateDeleteOnly, model.StateDeleteReorganization:
		// Allow resuming a targeted rollback if a previous rollback attempt was
		// interrupted after Step 1 already cleared PreventNullInsertFlag.
		if col.GetFlag() != 0 {
			return nil, nil, errors.Errorf("expected flag=0 on audit_log_id in %v, got flag=%d", pkIdx.State, col.GetFlag())
		}
	default:
		return nil, nil, errors.Errorf("residual PRIMARY index state %v is not eligible for recovery", pkIdx.State)
	}

	return pkIdx, col, nil
}

func validateGTOC9047PriorJob(h *model.Job, updateTS uint64) error {
	cfg := gtoc9047Target
	if h == nil {
		return errors.Errorf("historical job %d not found", cfg.PriorJobID)
	}
	if h.ID != cfg.PriorJobID || h.SchemaID != cfg.SchemaID || h.TableID != cfg.TableID ||
		h.Type != model.ActionAddPrimaryKey || h.State != model.JobStateCancelled ||
		h.SchemaState != model.StateDeleteOnly || h.Error != nil || h.ErrorCount != 1 ||
		h.ReorgMeta == nil || h.ReorgMeta.ReorgTp != model.ReorgTypeLitMerge || h.ReorgMeta.IsDistReorg {
		return errors.Errorf("historical job %d metadata mismatch: state=%v schema_state=%v err=%v err_cnt=%d",
			h.ID, h.State, h.SchemaState, h.Error, h.ErrorCount)
	}
	if cfg.PriorJobStartTS != 0 && h.StartTS != cfg.PriorJobStartTS {
		return errors.Errorf("historical job %d start_ts mismatch: got %d, want %d", h.ID, h.StartTS, cfg.PriorJobStartTS)
	}
	if h.BinlogInfo == nil {
		return errors.Errorf("historical job %d missing binlog info", h.ID)
	}
	if cfg.PriorJobFinishedTS != 0 && h.BinlogInfo.FinishedTS != cfg.PriorJobFinishedTS {
		return errors.Errorf("historical job %d finished_ts mismatch: got %d, want %d", h.ID, h.BinlogInfo.FinishedTS, cfg.PriorJobFinishedTS)
	}
	if h.StartTS > updateTS || h.BinlogInfo.FinishedTS <= 0 {
		return errors.Errorf("historical job %d timestamp order invalid: start=%d finished=%d table_update=%d",
			h.ID, h.StartTS, h.BinlogInfo.FinishedTS, updateTS)
	}
	var names []model.CIStr
	var flags []bool
	var parts []int64
	if err := h.DecodeArgs(&names, &flags, &parts); err != nil {
		return errors.Annotatef(err, "decode historical job %d args", h.ID)
	}
	if len(names) != 1 || names[0].L != "primary" || len(flags) != 1 || flags[0] || len(parts) != 0 {
		return errors.Errorf("historical job %d raw_args mismatch", h.ID)
	}
	return nil
}

// maybeRunGTOC9047Recovery handles the explicitly named GTOC-9047 recovery
// statement in dropIndex. Normal DROP INDEX statements return (false, nil) so
// standard DDL behavior is completely untouched.
//
// Rather than placing a custom marker into the shared mysql.tidb_ddl_job queue,
// this path requires execution on the patched DDL owner and atomically commits
// the Step 1 table metadata transition (if still in WriteReorganization), MDL
// registration, and a 100% stock-native ActionAddPrimaryKey job already in
// JobStateRollingback in a single KV transaction. Subsequent rollback steps and
// dual GC delete-range registration (index 4 and temp index 0x7fff000000000004)
// are executed purely by native v7.5.1 code, including across DDL owner failover
// to a stock v7.5.1 instance.
func (d *ddl) maybeRunGTOC9047Recovery(
	ctx sessionctx.Context,
	schema *model.DBInfo,
	tblInfo *model.TableInfo,
	indexName model.CIStr,
	ifExists bool,
	isHypo bool,
) (bool, error) {
	if !isGTOC9047RecoveryIndexName(indexName) {
		return false, nil
	}
	// Never intercept ordinary DROP INDEX on unrelated tables or existing indices.
	if schema.ID != gtoc9047Target.SchemaID ||
		schema.Name.L != gtoc9047Target.SchemaName ||
		tblInfo.ID != gtoc9047Target.TableID ||
		tblInfo.Name.L != gtoc9047Target.TableName ||
		tblInfo.FindIndexByName(indexName.L) != nil {
		return false, nil
	}
	if ifExists || isHypo {
		return true, errors.New("GTOC-9047 recovery refused: IF EXISTS and HYPOTHETICAL are not allowed")
	}
	if ctx.GetSessionVars().StmtCtx.MultiSchemaInfo != nil {
		return true, errors.New("GTOC-9047 recovery refused: multi-schema change is not allowed")
	}
	if checker := privilege.GetPrivilegeManager(ctx); checker != nil &&
		!checker.RequestVerification(ctx.GetSessionVars().ActiveRoles, "", "", "", mysql.SuperPriv) {
		return true, errors.New("GTOC-9047 recovery refused: SUPER privilege is required")
	}
	query, _ := ctx.Value(sessionctx.QueryString).(string)
	tag, ok := parseGTOC9047RecoveryRequest(query, indexName)
	if !ok {
		return true, errors.New("GTOC-9047 recovery refused: malformed recovery SQL or index name")
	}
	if variable.DDLForce2Queue.Load() {
		return true, errors.New("GTOC-9047 recovery refused: tidb_ddl_job table queue is required")
	}
	if !d.isOwner() {
		return true, errors.New("GTOC-9047 recovery refused: must be executed on the patched DDL owner")
	}
	if _, _, err := validateGTOC9047TableInfo(schema.ID, schema.Name.L, tblInfo, tag); err != nil {
		return true, errors.Annotate(err, "GTOC-9047 recovery refused")
	}

	job, err := d.publishGTOC9047RollbackJob(ctx, schema.ID, schema.Name.L, tag)
	if err != nil {
		return true, errors.Trace(err)
	}

	ctx.GetSessionVars().StmtCtx.IsDDLJobInQueue = true
	ctx.GetSessionVars().StmtCtx.DDLJobID = job.ID
	d.asyncNotifyWorker(d.ddlJobCh, addingDDLJobConcurrent, job.ID, job.Type.String())

	historyJob, err := d.waitGTOC9047JobDone(ctx, job)
	err = d.callHookOnChanged(job, err)
	if err != nil {
		return true, errors.Trace(err)
	}
	if historyJob == nil || historyJob.State != model.JobStateRollbackDone || historyJob.SchemaState != model.StateNone {
		return true, errors.Errorf("GTOC-9047 recovery did not finish cleanly in RollbackDone: job=%v", historyJob)
	}
	return true, nil
}

func (d *ddl) publishGTOC9047RollbackJob(
	ctx sessionctx.Context,
	schemaID int64,
	schemaName string,
	tag gtoc9047RecoveryTag,
) (*model.Job, error) {
	gtoc9047PublishMu.Lock()
	defer gtoc9047PublishMu.Unlock()

	if !d.isOwner() {
		return nil, errors.New("GTOC-9047 recovery refused: lost DDL ownership before publish")
	}

	job := &model.Job{
		SchemaID:   schemaID,
		TableID:    tag.TableID,
		SchemaName: schemaName,
		TableName:  gtoc9047Target.TableName,
		Type:       model.ActionAddPrimaryKey,
		Version:    currentVersion,
		BinlogInfo: &model.HistoryInfo{},
		Priority:   ctx.GetSessionVars().DDLReorgPriority,
		TraceInfo: &model.TraceInfo{
			ConnectionID: ctx.GetSessionVars().ConnectionID,
			SessionAlias: ctx.GetSessionVars().SessionAlias,
		},
	}
	setDDLJobQuery(ctx, job)

	reorgMeta, err := newReorgMetaFromVariables(job, ctx)
	if err != nil {
		return nil, errors.Trace(err)
	}
	// Never acquire ingest backend slots for a rollback-only recovery job.
	reorgMeta.IsFastReorg = false
	reorgMeta.IsDistReorg = false
	reorgMeta.ReorgTp = model.ReorgTypeTxn
	job.ReorgMeta = reorgMeta

	var jobID int64
	var startTS uint64
	internalCtx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	err = kv.RunInNewTxn(internalCtx, d.store, true, func(_ context.Context, txn kv.Transaction) error {
		t := meta.NewMeta(txn)
		ids, genErr := t.GenGlobalIDs(1)
		if genErr != nil {
			return errors.Trace(genErr)
		}
		jobID = ids[0]
		startTS = txn.StartTS()
		return nil
	})
	if err != nil {
		return nil, errors.Trace(err)
	}
	job.ID = jobID
	job.StartTS = startTS

	sctx, err := d.sessPool.Get()
	if err != nil {
		return nil, errors.Trace(err)
	}
	defer d.sessPool.Put(sctx)
	se := sess.NewSession(sctx)
	se.SetDiskFullOpt(kvrpcpb.DiskFullOpt_AllowedOnAlmostFull)

	if err := se.Begin(); err != nil {
		return nil, errors.Trace(err)
	}
	committed := false
	defer func() {
		if !committed {
			se.Rollback()
		}
		d.unlockSchemaVersion(job.ID)
	}()

	if !d.isOwner() {
		return nil, errors.New("GTOC-9047 recovery refused: lost DDL ownership before transaction")
	}

	// Refuse if a flashback job or any active DDL job on the target table is already queued/running.
	activeJobs, err := getJobsBySQL(se, JobTable, "1=1")
	if err != nil {
		return nil, errors.Trace(err)
	}
	for _, aj := range activeJobs {
		if aj.Type == model.ActionFlashbackCluster {
			return nil, errors.New("GTOC-9047 recovery refused: flashback cluster job is active")
		}
		if aj.TableID == tag.TableID {
			return nil, errors.Errorf("GTOC-9047 recovery refused: active DDL job %d (%s, state=%v) already exists on table %d",
				aj.ID, aj.Type, aj.State, tag.TableID)
		}
	}

	txn, err := se.Txn()
	if err != nil {
		return nil, errors.Trace(err)
	}
	t := meta.NewMeta(txn)

	tblInfo, err := t.GetTable(schemaID, tag.TableID)
	if err != nil {
		return nil, errors.Trace(err)
	}
	pkIdx, _, err := validateGTOC9047TableInfo(schemaID, schemaName, tblInfo, tag)
	if err != nil {
		return nil, errors.Annotate(err, "GTOC-9047 recovery refused")
	}
	priorJob, err := t.GetHistoryDDLJob(tag.PriorJobID)
	if err != nil {
		return nil, errors.Trace(err)
	}
	if err := validateGTOC9047PriorJob(priorJob, tblInfo.UpdateTS); err != nil {
		return nil, errors.Annotate(err, "GTOC-9047 recovery refused")
	}

	rollbackErr := dbterror.ErrCancelledDDLJob.GenWithStack(
		"GTOC-9047 targeted rollback of residual PRIMARY index (id=%d, prior_job=%d)",
		pkIdx.ID, tag.PriorJobID,
	)

	logutil.BgLogger().Info("GTOC-9047 atomically publishing native ADD PRIMARY KEY rollback job",
		zap.String("category", "ddl"),
		zap.Int64("jobID", job.ID),
		zap.Int64("priorJobID", tag.PriorJobID),
		zap.Int64("schemaID", schemaID),
		zap.Int64("tableID", tblInfo.ID),
		zap.Int64("indexID", pkIdx.ID),
		zap.Stringer("indexState", pkIdx.State),
		zap.Uint64("tableUpdateTS", tblInfo.UpdateTS),
	)

	var schemaVer int64
	if pkIdx.State == model.StateWriteReorganization {
		// Reuse TiDB's native rollback conversion so column PreventNullInsertFlag
		// removal, index state WriteReorganization -> DeleteOnly, schema version
		// bump, and rollback job insertion + MDL registration all commit atomically
		// in one transaction.
		ver, convErr := convertAddIdxJob2RollbackJob(d.ddlCtx, t, job, tblInfo, []*model.IndexInfo{pkIdx}, rollbackErr)
		if convErr != nil && !dbterror.ErrCancelledDDLJob.Equal(convErr) {
			return nil, errors.Trace(convErr)
		}
		schemaVer = ver
		job.Error = toTError(rollbackErr)
		job.ErrorCount = 1
	} else {
		// Resuming a previously interrupted rollback already in DeleteOnly or
		// DeleteReorganization (PreventNullInsertFlag was already cleared).
		// Do NOT write TableInfo here: the index is already in the desired state
		// and writing TableInfo without bumping schema version would desync
		// tblInfo.UpdateTS from cached InfoSchema.
		job.Args = []interface{}{[]model.CIStr{pkIdx.Name}, []bool{false}, getPartitionIDs(tblInfo)}
		job.SchemaState = pkIdx.State
		job.State = model.JobStateRollingback
		job.Error = toTError(rollbackErr)
		job.ErrorCount = 1
	}

	if err := insertDDLJobs2Table(se, true, job); err != nil {
		return nil, errors.Trace(err)
	}
	if variable.EnableMDL.Load() && schemaVer > 0 {
		mdlSQL := fmt.Sprintf("replace into mysql.tidb_mdl_info (job_id, version, table_ids) values (%d, %d, '%s')",
			job.ID, schemaVer, job2TableIDs(job))
		if _, err := se.Execute(internalCtx, mdlSQL, "register-mdl-info"); err != nil {
			return nil, errors.Trace(err)
		}
	}

	if !d.isOwner() {
		return nil, errors.New("GTOC-9047 recovery refused: lost DDL ownership before commit")
	}
	if err := se.Commit(); err != nil {
		return nil, errors.Trace(err)
	}
	committed = true
	return job, nil
}

func (d *ddl) waitGTOC9047JobDone(ctx sessionctx.Context, job *model.Job) (*model.Job, error) {
	sessVars := ctx.GetSessionVars()
	jobID := job.ID
	initInterval, _ := getJobCheckInterval(job, 0)
	ticker := time.NewTicker(chooseLeaseTime(10*d.lease, initInterval))
	var historyJob *model.Job
	defer func() {
		ticker.Stop()
		recordLastDDLInfo(ctx, historyJob)
	}()

	i := 0
	for {
		select {
		case <-d.ddlJobDoneCh:
		case <-ticker.C:
			i++
			ticker = updateTickerInterval(ticker, 10*d.lease, job, i)
		case <-d.ctx.Done():
			return nil, context.Canceled
		}

		if atomic.LoadUint32(&sessVars.Killed) == 1 {
			if atomic.LoadInt32(&sessVars.ConnectionStatus) == variable.ConnStatusShutdown {
				return nil, context.Canceled
			}
			if sessVars.StmtCtx.DDLJobID != 0 {
				se, err := d.sessPool.Get()
				if err == nil {
					sessVars.StmtCtx.DDLJobID = 0
					_, _ = CancelJobsBySystem(se, []int64{jobID})
					d.sessPool.Put(se)
				}
			}
		}

		se, err := d.sessPool.Get()
		if err != nil {
			continue
		}
		historyJob, err = GetHistoryJobByID(se, jobID)
		d.sessPool.Put(se)
		if err != nil || historyJob == nil {
			continue
		}
		if historyJob.State == model.JobStateRollbackDone {
			return historyJob, nil
		}
		if historyJob.Error != nil {
			return historyJob, errors.Trace(historyJob.Error)
		}
		return historyJob, errors.Errorf("GTOC-9047 recovery job %d ended in unexpected state %v", jobID, historyJob.State)
	}
}
