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
	"sync"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	sess "github.com/pingcap/tidb/pkg/ddl/internal/session"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/privilege"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"go.uber.org/zap"
)

const (
	gtoc9047TargetSchema      = "packdispatch_service"
	gtoc9047TargetTable       = "audit_logs"
	gtoc9047RecoveryIndexName = "gtoc9047_rollback_pk"
)

var gtoc9047PublishMu sync.Mutex

func findGTOC9047ResidualPK(tblInfo *model.TableInfo) (*model.IndexInfo, error) {
	if tblInfo == nil || tblInfo.State != model.StatePublic || tblInfo.PKIsHandle || tblInfo.IsCommonHandle {
		return nil, errors.New("table is not eligible for GTOC-9047 recovery")
	}
	for _, idx := range tblInfo.Indices {
		if idx.Name.L == "primary" && idx.Primary {
			switch idx.State {
			case model.StateWriteReorganization, model.StateDeleteOnly, model.StateDeleteReorganization:
				return idx, nil
			default:
				return nil, errors.Errorf("PRIMARY index state %v is not eligible for recovery", idx.State)
			}
		}
	}
	return nil, errors.New("residual PRIMARY index is already absent")
}

// maybeRunGTOC9047Recovery handles the one-off GTOC-9047 rollback trigger:
//
//	ALTER TABLE packdispatch_service.audit_logs DROP INDEX gtoc9047_rollback_pk;
//
// On stock v7.5.1 nodes this synthetic index name always fails with Error 1091.
// On the patched DDL owner it atomically converts the residual non-public PRIMARY
// index to a stock-native JobStateRollingback ActionAddPrimaryKey job in one KV
// transaction, then lets native v7.5.1 rollback and GC delete-range paths finish.
func (d *ddl) maybeRunGTOC9047Recovery(
	ctx sessionctx.Context,
	schema *model.DBInfo,
	tblInfo *model.TableInfo,
	indexName model.CIStr,
	ifExists bool,
	isHypo bool,
) (bool, error) {
	if indexName.L != gtoc9047RecoveryIndexName ||
		schema.Name.L != gtoc9047TargetSchema ||
		tblInfo.Name.L != gtoc9047TargetTable ||
		tblInfo.FindIndexByName(indexName.L) != nil {
		return false, nil
	}
	if ifExists || isHypo || ctx.GetSessionVars().StmtCtx.MultiSchemaInfo != nil {
		return true, errors.New("GTOC-9047 recovery refused: unsupported ALTER TABLE options")
	}
	if checker := privilege.GetPrivilegeManager(ctx); checker != nil &&
		!checker.RequestVerification(ctx.GetSessionVars().ActiveRoles, "", "", "", mysql.SuperPriv) {
		return true, errors.New("GTOC-9047 recovery refused: SUPER privilege is required")
	}
	if variable.DDLForce2Queue.Load() || !d.isOwner() {
		return true, errors.New("GTOC-9047 recovery refused: must run on patched DDL owner with tidb_ddl_job table")
	}
	if _, err := findGTOC9047ResidualPK(tblInfo); err != nil {
		return true, errors.Annotate(err, "GTOC-9047 recovery refused")
	}

	job, err := d.publishGTOC9047RollbackJob(ctx, schema, tblInfo.ID)
	if err != nil {
		return true, errors.Trace(err)
	}

	ctx.GetSessionVars().StmtCtx.IsDDLJobInQueue = true
	ctx.GetSessionVars().StmtCtx.DDLJobID = job.ID
	d.asyncNotifyWorker(d.ddlJobCh, addingDDLJobConcurrent, job.ID, job.Type.String())

	err = d.waitGTOC9047JobDone(ctx, job)
	err = d.callHookOnChanged(job, err)
	return true, errors.Trace(err)
}

func (d *ddl) publishGTOC9047RollbackJob(ctx sessionctx.Context, schema *model.DBInfo, tableID int64) (*model.Job, error) {
	gtoc9047PublishMu.Lock()
	defer gtoc9047PublishMu.Unlock()

	if !d.isOwner() {
		return nil, errors.New("GTOC-9047 recovery refused: not DDL owner")
	}

	job := &model.Job{
		SchemaID:   schema.ID,
		TableID:    tableID,
		SchemaName: schema.Name.L,
		TableName:  gtoc9047TargetTable,
		Type:       model.ActionAddPrimaryKey,
		Version:    currentVersion,
		BinlogInfo: &model.HistoryInfo{},
		Priority:   ctx.GetSessionVars().DDLReorgPriority,
	}
	setDDLJobQuery(ctx, job)
	reorgMeta, err := newReorgMetaFromVariables(job, ctx)
	if err != nil {
		return nil, errors.Trace(err)
	}
	reorgMeta.IsFastReorg = false
	reorgMeta.IsDistReorg = false
	reorgMeta.ReorgTp = model.ReorgTypeTxn
	job.ReorgMeta = reorgMeta

	internalCtx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	if err := kv.RunInNewTxn(internalCtx, d.store, true, func(_ context.Context, txn kv.Transaction) error {
		ids, genErr := meta.NewMeta(txn).GenGlobalIDs(1)
		if genErr != nil {
			return errors.Trace(genErr)
		}
		job.ID = ids[0]
		job.StartTS = txn.StartTS()
		return nil
	}); err != nil {
		return nil, errors.Trace(err)
	}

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

	activeJobs, err := getJobsBySQL(se, JobTable, "1=1")
	if err != nil {
		return nil, errors.Trace(err)
	}
	for _, aj := range activeJobs {
		if aj.Type == model.ActionFlashbackCluster || aj.TableID == tableID {
			return nil, errors.Errorf("GTOC-9047 recovery refused: active DDL job %d (%s) conflicts", aj.ID, aj.Type)
		}
	}

	txn, err := se.Txn()
	if err != nil {
		return nil, errors.Trace(err)
	}
	t := meta.NewMeta(txn)
	tblInfo, err := t.GetTable(schema.ID, tableID)
	if err != nil {
		return nil, errors.Trace(err)
	}
	pkIdx, err := findGTOC9047ResidualPK(tblInfo)
	if err != nil {
		return nil, errors.Annotate(err, "GTOC-9047 recovery refused")
	}

	rollbackErr := dbterror.ErrCancelledDDLJob.GenWithStack("GTOC-9047 targeted rollback of residual PRIMARY index (id=%d)", pkIdx.ID)
	logutil.BgLogger().Info("GTOC-9047 publishing native ADD PRIMARY KEY rollback job",
		zap.String("category", "ddl"), zap.Int64("jobID", job.ID), zap.Int64("tableID", tableID),
		zap.Int64("indexID", pkIdx.ID), zap.Stringer("indexState", pkIdx.State))

	var schemaVer int64
	if pkIdx.State == model.StateWriteReorganization {
		ver, convErr := convertAddIdxJob2RollbackJob(d.ddlCtx, t, job, tblInfo, []*model.IndexInfo{pkIdx}, rollbackErr)
		if convErr != nil && !dbterror.ErrCancelledDDLJob.Equal(convErr) {
			return nil, errors.Trace(convErr)
		}
		schemaVer = ver
	} else {
		// Already in DeleteOnly/DeleteReorganization; do not rewrite TableInfo without bumping schema version.
		job.Args = []interface{}{[]model.CIStr{pkIdx.Name}, []bool{false}, getPartitionIDs(tblInfo)}
		job.SchemaState = pkIdx.State
		job.State = model.JobStateRollingback
	}
	job.Error = toTError(rollbackErr)
	job.ErrorCount = 1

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

func (d *ddl) waitGTOC9047JobDone(ctx sessionctx.Context, job *model.Job) error {
	ticker := time.NewTicker(chooseLeaseTime(10*d.lease, 50*time.Millisecond))
	var historyJob *model.Job
	defer func() {
		ticker.Stop()
		recordLastDDLInfo(ctx, historyJob)
	}()
	for {
		select {
		case <-d.ddlJobDoneCh:
		case <-ticker.C:
		case <-d.ctx.Done():
			return context.Canceled
		}
		se, err := d.sessPool.Get()
		if err != nil {
			continue
		}
		historyJob, err = GetHistoryJobByID(se, job.ID)
		d.sessPool.Put(se)
		if err != nil || historyJob == nil {
			continue
		}
		if historyJob.State == model.JobStateRollbackDone && historyJob.SchemaState == model.StateNone {
			return nil
		}
		if historyJob.Error != nil {
			return errors.Trace(historyJob.Error)
		}
		return errors.Errorf("GTOC-9047 recovery job %d ended in unexpected state %v", job.ID, historyJob.State)
	}
}
