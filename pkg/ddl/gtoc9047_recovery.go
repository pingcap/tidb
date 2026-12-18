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
	"fmt"
	"strings"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/types"
	"github.com/pingcap/tidb/pkg/privilege"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

const (
	gtoc9047TagPrefix = "/* gtoc9047_rollback_pk_v1 "
	gtoc9047ArgsMagic = "gtoc9047_rollback_pk_v1"
)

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

type gtoc9047RecoveryTag struct {
	PriorJobID int64
	SchemaID   int64
	TableID    int64
	UpdateTS   uint64
}

// gtoc9047RollbackMarker is stored as job.Args[0] (a JSON object, not a bool)
// when enqueuing the recovery ActionAddPrimaryKey job. If an unpatched stock
// v7.5.1 DDL owner accidentally picks up this job before Step 1 commits,
// stock onCreateIndex fails DecodeArgs(&unique[0], ...) and immediately cancels
// the job without touching TableInfo or starting backfill.
type gtoc9047RollbackMarker struct {
	Magic      string `json:"magic"`
	PriorJobID int64  `json:"prior_job_id"`
	SchemaID   int64  `json:"schema_id"`
	TableID    int64  `json:"table_id"`
	UpdateTS   uint64 `json:"update_ts"`
}

func normalizeGTOC9047Query(query string) string {
	q := strings.TrimSpace(query)
	q = strings.TrimSuffix(q, ";")
	return strings.TrimSpace(q)
}

func formatGTOC9047RecoverySQL(schemaName, tableName string, tag gtoc9047RecoveryTag) string {
	return fmt.Sprintf(
		"ALTER TABLE /* gtoc9047_rollback_pk_v1 %d %d %d %d */ %s.%s ADD PRIMARY KEY (audit_log_id) NONCLUSTERED",
		tag.PriorJobID, tag.SchemaID, tag.TableID, tag.UpdateTS, schemaName, tableName,
	)
}

func isGTOC9047RecoveryQuery(query string) bool {
	return strings.Contains(query, gtoc9047TagPrefix)
}

func parseGTOC9047RecoveryTag(query string) (gtoc9047RecoveryTag, bool) {
	var tag gtoc9047RecoveryTag
	if !isGTOC9047RecoveryQuery(query) {
		return tag, false
	}
	norm := normalizeGTOC9047Query(query)
	cfg := gtoc9047Target
	pattern := fmt.Sprintf(
		"ALTER TABLE /* gtoc9047_rollback_pk_v1 %%d %%d %%d %%d */ %s.%s ADD PRIMARY KEY (audit_log_id) NONCLUSTERED",
		cfg.SchemaName, cfg.TableName,
	)
	n, err := fmt.Sscanf(norm, pattern, &tag.PriorJobID, &tag.SchemaID, &tag.TableID, &tag.UpdateTS)
	if err != nil || n != 4 {
		return gtoc9047RecoveryTag{}, false
	}
	if tag.PriorJobID <= 0 || tag.SchemaID <= 0 || tag.TableID <= 0 || tag.UpdateTS == 0 {
		return gtoc9047RecoveryTag{}, false
	}
	if norm != formatGTOC9047RecoverySQL(cfg.SchemaName, cfg.TableName, tag) {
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
		// interrupted (e.g., panic during Rollingback) after Step 1 already
		// cleared PreventNullInsertFlag.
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

// maybeCreateGTOC9047RecoveryJob handles the explicitly tagged GTOC-9047
// recovery statement in CreatePrimaryKey. Untagged SQL returns (false, nil)
// so normal DDL behavior is completely untouched.
func (d *ddl) maybeCreateGTOC9047RecoveryJob(
	ctx sessionctx.Context,
	schema *model.DBInfo,
	tblInfo *model.TableInfo,
	indexPartSpecifications []*ast.IndexPartSpecification,
	indexOption *ast.IndexOption,
) (bool, error) {
	query, _ := ctx.Value(sessionctx.QueryString).(string)
	if !isGTOC9047RecoveryQuery(query) {
		return false, nil
	}
	if ctx.GetSessionVars().StmtCtx.MultiSchemaInfo != nil {
		return true, errors.New("GTOC-9047 recovery refused: multi-schema change is not allowed")
	}
	if checker := privilege.GetPrivilegeManager(ctx); checker != nil &&
		!checker.RequestVerification(ctx.GetSessionVars().ActiveRoles, "", "", "", mysql.SuperPriv) {
		return true, errors.New("GTOC-9047 recovery refused: SUPER privilege is required")
	}
	tag, ok := parseGTOC9047RecoveryTag(query)
	if !ok {
		return true, errors.New("GTOC-9047 recovery refused: malformed recovery tag or SQL")
	}
	if indexOption == nil || indexOption.PrimaryKeyTp != model.PrimaryKeyTypeNonClustered {
		return true, errors.New("GTOC-9047 recovery refused: NONCLUSTERED primary key clause is required")
	}
	if len(indexPartSpecifications) != 1 || indexPartSpecifications[0].Expr != nil ||
		indexPartSpecifications[0].Column == nil || indexPartSpecifications[0].Column.Name.L != "audit_log_id" ||
		indexPartSpecifications[0].Length != types.UnspecifiedLength {
		return true, errors.New("GTOC-9047 recovery refused: index column specification mismatch")
	}
	if _, _, err := validateGTOC9047TableInfo(schema.ID, schema.Name.L, tblInfo, tag); err != nil {
		return true, errors.Annotate(err, "GTOC-9047 recovery refused")
	}

	marker := gtoc9047RollbackMarker{
		Magic:      gtoc9047ArgsMagic,
		PriorJobID: tag.PriorJobID,
		SchemaID:   tag.SchemaID,
		TableID:    tag.TableID,
		UpdateTS:   tag.UpdateTS,
	}
	job := &model.Job{
		SchemaID:   schema.ID,
		TableID:    tblInfo.ID,
		SchemaName: schema.Name.L,
		TableName:  tblInfo.Name.L,
		Type:       model.ActionAddPrimaryKey,
		BinlogInfo: &model.HistoryInfo{},
		Args:       []interface{}{marker},
		Priority:   ctx.GetSessionVars().DDLReorgPriority,
	}
	reorgMeta, err := newReorgMetaFromVariables(job, ctx)
	if err != nil {
		return true, err
	}
	// Never acquire ingest backend slots for a rollback-only recovery job.
	reorgMeta.IsFastReorg = false
	reorgMeta.IsDistReorg = false
	reorgMeta.ReorgTp = model.ReorgTypeTxn
	job.ReorgMeta = reorgMeta

	err = d.DoDDLJob(ctx, job)
	err = d.callHookOnChanged(job, err)
	return true, errors.Trace(err)
}

func onGTOC9047RollbackPrimaryKey(d *ddlCtx, t *meta.Meta, job *model.Job) (int64, error) {
	refuse := func(reason string) (int64, error) {
		job.State = model.JobStateCancelled
		return 0, errors.Errorf("GTOC-9047 recovery refused: %s", reason)
	}
	if job.MultiSchemaInfo != nil || job.IsRollingback() {
		return refuse("invalid job mode")
	}
	tag, ok := parseGTOC9047RecoveryTag(job.Query)
	if !ok {
		return refuse("invalid query tag")
	}
	var marker gtoc9047RollbackMarker
	if err := job.DecodeArgs(&marker); err != nil {
		return refuse("invalid recovery marker args: " + err.Error())
	}
	if marker.Magic != gtoc9047ArgsMagic ||
		marker.PriorJobID != tag.PriorJobID ||
		marker.SchemaID != tag.SchemaID ||
		marker.TableID != tag.TableID ||
		marker.UpdateTS != tag.UpdateTS {
		return refuse("marker does not match query tag")
	}

	tblInfo, err := GetTableInfoAndCancelFaultJob(t, job, job.SchemaID)
	if err != nil {
		return 0, errors.Trace(err)
	}
	if tblInfo.TableCacheStatusType != model.TableCacheStatusDisable {
		return refuse("table cache is enabled")
	}

	pkIdx, _, err := validateGTOC9047TableInfo(job.SchemaID, job.SchemaName, tblInfo, tag)
	if err != nil {
		return refuse(err.Error())
	}

	priorJob, err := t.GetHistoryDDLJob(marker.PriorJobID)
	if err != nil {
		// Propagate KV read errors as retryable without cancelling the job.
		return 0, errors.Trace(err)
	}
	if err := validateGTOC9047PriorJob(priorJob, tblInfo.UpdateTS); err != nil {
		return refuse(err.Error())
	}

	rollbackErr := dbterror.ErrCancelledDDLJob.GenWithStack(
		"GTOC-9047 targeted rollback of residual PRIMARY index (id=%d, prior_job=%d)",
		pkIdx.ID, marker.PriorJobID,
	)

	logutil.BgLogger().Info("GTOC-9047 entering native ADD PRIMARY KEY rollback path",
		zap.String("category", "ddl"),
		zap.Int64("jobID", job.ID),
		zap.Int64("priorJobID", marker.PriorJobID),
		zap.Int64("schemaID", job.SchemaID),
		zap.Int64("tableID", tblInfo.ID),
		zap.Int64("indexID", pkIdx.ID),
		zap.Stringer("indexState", pkIdx.State),
		zap.Uint64("tableUpdateTS", tblInfo.UpdateTS),
	)

	if pkIdx.State == model.StateWriteReorganization {
		// Reuse TiDB's native rollback conversion so column PreventNullInsertFlag
		// removal, index state WriteReorganization -> DeleteOnly, schema version
		// bump, and rollback job.Args + JobStateRollingback all commit atomically
		// in one transaction. Subsequent steps (DeleteOnly -> DeleteReorganization
		// -> None -> RollbackDone + GC delete-range for both index 4 and temp
		// index 0x7fff000000000004) are handled purely by stock v7.5.1 code.
		return convertAddIdxJob2RollbackJob(d, t, job, tblInfo, []*model.IndexInfo{pkIdx}, rollbackErr)
	}

	// Resuming a previously interrupted rollback already in DeleteOnly or
	// DeleteReorganization (PreventNullInsertFlag was already cleared in Step 1).
	// Keep the index state monotonic and enter JobStateRollingback with standard
	// onDropIndex rollback args so stock v7.5.1 finishes and registers both GC ranges.
	job.Args = []interface{}{[]model.CIStr{pkIdx.Name}, []bool{false}, getPartitionIDs(tblInfo)}
	job.SchemaState = pkIdx.State
	ver, err := updateVersionAndTableInfo(d, t, job, tblInfo, false)
	if err != nil {
		return ver, errors.Trace(err)
	}
	job.State = model.JobStateRollingback
	return ver, rollbackErr
}
