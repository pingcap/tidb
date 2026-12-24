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

package ddl_test

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/ddl/internal/session"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/types"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

const gtoc9047CreateTableSQL = `CREATE TABLE audit_logs (
	entity_id varchar(64) DEFAULT NULL,
	entity_type varchar(64) DEFAULT NULL,
	event varchar(64) DEFAULT NULL,
	value varchar(64) DEFAULT NULL,
	created_at datetime DEFAULT NULL,
	created_by varchar(32) DEFAULT NULL,
	id varchar(64) NOT NULL,
	audit_log_id varchar(36) DEFAULT NULL,
	KEY entity (entity_type, entity_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8 COLLATE=utf8_bin`

type gtoc9047TestFixture struct {
	store      kv.Storage
	dom        *domain.Domain
	tk         *testkit.TestKit
	schemaID   int64
	tableID    int64
	priorJobID int64
	updateTS   uint64
}

func injectResidualPK(
	t *testing.T,
	store kv.Storage,
	dom *domain.Domain,
	schemaID, tableID, idxID int64,
	residualState model.SchemaState,
	colFlag uint,
) uint64 {
	t.Helper()
	var updateTS uint64
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	require.NoError(t, kv.RunInNewTxn(ctx, store, true, func(_ context.Context, txn kv.Transaction) error {
		m := meta.NewMeta(txn)
		curTbl, err := m.GetTable(schemaID, tableID)
		if err != nil {
			return err
		}
		curTbl.MaxIndexID = idxID
		curTbl.Columns[7].SetFlag(colFlag)
		curTbl.Indices = append(curTbl.Indices, &model.IndexInfo{
			ID:            idxID,
			Name:          model.NewCIStr("PRIMARY"),
			Table:         model.NewCIStr(""),
			Columns:       []*model.IndexColumn{{Name: model.NewCIStr("audit_log_id"), Offset: 7, Length: types.UnspecifiedLength}},
			State:         residualState,
			BackfillState: model.BackfillStateRunning,
			Tp:            model.IndexTypeBtree,
			Unique:        true,
			Primary:       true,
		})
		updateTS = txn.StartTS()
		curTbl.UpdateTS = updateTS
		if err := m.UpdateTable(schemaID, curTbl); err != nil {
			return err
		}
		ver, err := m.GenSchemaVersion()
		if err != nil {
			return err
		}
		return m.SetSchemaDiff(&model.SchemaDiff{
			Version:  ver,
			Type:     model.ActionAddPrimaryKey,
			SchemaID: schemaID,
			TableID:  tableID,
		})
	}))
	require.NoError(t, dom.Reload())
	return updateTS
}

func setupGTOC9047Fixture(t *testing.T, residualState model.SchemaState, colFlag uint) *gtoc9047TestFixture {
	t.Helper()
	origTarget := ddl.GetGTOC9047TargetForTest()
	t.Cleanup(func() { ddl.SetGTOC9047TargetForTest(origTarget) })

	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("CREATE DATABASE packdispatch_service DEFAULT CHARACTER SET utf8 COLLATE utf8_bin")
	tk.MustExec("USE packdispatch_service")
	tk.MustExec(gtoc9047CreateTableSQL)
	tk.MustExec(`INSERT INTO audit_logs (entity_id, entity_type, event, value, created_at, created_by, id, audit_log_id) VALUES
		('e1', 'order', 'create', 'v1', '2026-12-11 03:00:00', 'u1', 'id-1', 'uuid-0001'),
		('e2', 'order', 'update', 'v2', '2026-12-11 03:01:00', 'u2', 'id-2', 'uuid-0002'),
		('e3', 'order', 'ship',   'v3', '2026-12-11 03:02:00', 'u3', 'id-3', 'uuid-0003')`)

	is := dom.InfoSchema()
	dbInfo, ok := is.SchemaByName(model.NewCIStr("packdispatch_service"))
	require.True(t, ok)
	tbl, err := is.TableByName(model.NewCIStr("packdispatch_service"), model.NewCIStr("audit_logs"))
	require.NoError(t, err)
	tableID := tbl.Meta().ID

	const priorJobID int64 = 11995
	updateTS := injectResidualPK(t, store, dom, dbInfo.ID, tableID, 4, residualState, colFlag)

	startTS := updateTS - 200
	finishedTS := updateTS + 200
	if residualState != model.StateWriteReorganization {
		finishedTS = updateTS - 50
	}

	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	require.NoError(t, kv.RunInNewTxn(ctx, store, true, func(_ context.Context, txn kv.Transaction) error {
		m := meta.NewMeta(txn)
		priorJob := &model.Job{
			ID:          priorJobID,
			Type:        model.ActionAddPrimaryKey,
			SchemaID:    dbInfo.ID,
			TableID:     tableID,
			SchemaName:  "packdispatch_service",
			TableName:   "audit_logs",
			State:       model.JobStateCancelled,
			SchemaState: model.StateDeleteOnly,
			Error:       nil,
			ErrorCount:  1,
			RowCount:    4878602485,
			StartTS:     startTS,
			Query:       "ALTER TABLE audit_logs ADD PRIMARY KEY (audit_log_id) NONCLUSTERED",
			BinlogInfo:  &model.HistoryInfo{FinishedTS: finishedTS},
			ReorgMeta: &model.DDLReorgMeta{
				ReorgTp:     model.ReorgTypeLitMerge,
				IsFastReorg: true,
				IsDistReorg: false,
			},
			Args: []interface{}{
				[]model.CIStr{model.NewCIStr("PRIMARY")},
				[]bool{false},
				[]int64{},
			},
		}
		se := session.NewSession(tk.Session())
		return ddl.AddHistoryDDLJob(se, m, priorJob, true)
	}))

	reloadedTbl, err := dom.InfoSchema().TableByName(model.NewCIStr("packdispatch_service"), model.NewCIStr("audit_logs"))
	require.NoError(t, err)
	require.Equal(t, updateTS, reloadedTbl.Meta().UpdateTS)
	require.Len(t, reloadedTbl.Meta().Indices, 2)

	target := origTarget
	target.SchemaID = dbInfo.ID
	target.TableID = tableID
	target.PriorJobID = priorJobID
	target.PriorJobStartTS = startTS
	target.PriorJobFinishedTS = finishedTS
	ddl.SetGTOC9047TargetForTest(target)

	return &gtoc9047TestFixture{
		store:      store,
		dom:        dom,
		tk:         tk,
		schemaID:   dbInfo.ID,
		tableID:    tableID,
		priorJobID: priorJobID,
		updateTS:   updateTS,
	}
}

func (f *gtoc9047TestFixture) recoverySQL(updateTS uint64) string {
	return ddl.FormatGTOC9047RecoverySQLForTest("packdispatch_service", "audit_logs", f.priorJobID, f.schemaID, f.tableID, updateTS)
}

func (f *gtoc9047TestFixture) latestTableInfo(t *testing.T) *model.TableInfo {
	t.Helper()
	require.NoError(t, f.dom.Reload())
	tbl, err := f.dom.InfoSchema().TableByName(model.NewCIStr("packdispatch_service"), model.NewCIStr("audit_logs"))
	require.NoError(t, err)
	return tbl.Meta()
}

func (f *gtoc9047TestFixture) findLatestRecoveryJob(t *testing.T) *model.Job {
	t.Helper()
	rows := f.tk.MustQuery(fmt.Sprintf(
		"SELECT job_id, CAST(job_meta AS CHAR) FROM mysql.tidb_ddl_history WHERE job_id != %d ORDER BY job_id DESC LIMIT 20",
		f.priorJobID,
	)).Rows()
	for _, r := range rows {
		raw := r[1].(string)
		var j model.Job
		if err := json.Unmarshal([]byte(raw), &j); err != nil {
			continue
		}
		if j.TableID == f.tableID && j.Type == model.ActionAddPrimaryKey {
			return &j
		}
	}
	return nil
}

func (f *gtoc9047TestFixture) verifyBothGCRanges(t *testing.T, jobID int64) {
	t.Helper()
	rows := f.tk.MustQuery(fmt.Sprintf(`
		SELECT start_key, end_key FROM mysql.gc_delete_range WHERE job_id = %d
		UNION ALL
		SELECT start_key, end_key FROM mysql.gc_delete_range_done WHERE job_id = %d`, jobID, jobID)).Rows()
	got := make(map[string]string, len(rows))
	for _, r := range rows {
		got[strings.ToLower(fmt.Sprint(r[0]))] = strings.ToLower(fmt.Sprint(r[1]))
	}

	formalID := int64(4)
	tempID := tablecodec.TempIndexPrefix | formalID
	wantFormalStart := hex.EncodeToString(tablecodec.EncodeTableIndexPrefix(f.tableID, formalID))
	wantFormalEnd := hex.EncodeToString(tablecodec.EncodeTableIndexPrefix(f.tableID, formalID+1))
	wantTempStart := hex.EncodeToString(tablecodec.EncodeTableIndexPrefix(f.tableID, tempID))
	wantTempEnd := hex.EncodeToString(tablecodec.EncodeTableIndexPrefix(f.tableID, tempID+1))

	require.Equal(t, wantFormalEnd, got[wantFormalStart], "missing formal index 4 GC range, got=%v", got)
	require.Equal(t, wantTempEnd, got[wantTempStart], "missing temp ingest index 0x7fff000000000004 GC range, got=%v", got)
	require.Len(t, got, 2, "expected exactly 2 GC delete ranges, got=%v", got)
}

func TestGTOC9047ProductionTargetConstants(t *testing.T) {
	cfg := ddl.GetGTOC9047TargetForTest()
	require.Equal(t, "packdispatch_service", cfg.SchemaName)
	require.Equal(t, "audit_logs", cfg.TableName)
	require.Equal(t, int64(104), cfg.SchemaID)
	require.Equal(t, int64(7003), cfg.TableID)
	require.Equal(t, int64(11995), cfg.PriorJobID)
	require.Equal(t, uint64(471057340334866533), cfg.PriorJobStartTS)
	require.Equal(t, uint64(471060559817080917), cfg.PriorJobFinishedTS)
	require.Equal(t, int64(1), cfg.EntityIdxID)
	require.Equal(t, int64(4), cfg.ResidualIdxID)
	require.Equal(t, int64(4), cfg.MaxIndexID)
	require.Equal(t, int64(8), cfg.AuditLogColID)
	require.Equal(t, 7, cfg.AuditLogColOffset)

	idxName := ddl.FormatGTOC9047IndexNameForTest(11995, 104, 7003, 471057781903327355)
	require.Equal(t, "gtoc9047_pk_11995_104_7003_471057781903327355", idxName)
	require.LessOrEqual(t, len(idxName), mysql.MaxIndexIdentifierLen)

	prodSQL := "ALTER TABLE packdispatch_service.audit_logs DROP INDEX " + idxName
	require.Equal(t, prodSQL, ddl.FormatGTOC9047RecoverySQLForTest("packdispatch_service", "audit_logs", 11995, 104, 7003, 471057781903327355))

	priorID, schemaID, tableID, updateTS, ok := ddl.ParseGTOC9047RequestForTest(prodSQL+";", idxName)
	require.True(t, ok)
	require.Equal(t, int64(11995), priorID)
	require.Equal(t, int64(104), schemaID)
	require.Equal(t, int64(7003), tableID)
	require.Equal(t, uint64(471057781903327355), updateTS)

	require.Equal(t, "748000000000001b5b5f698000000000000004", hex.EncodeToString(tablecodec.EncodeTableIndexPrefix(7003, 4)))
	require.Equal(t, "748000000000001b5b5f698000000000000005", hex.EncodeToString(tablecodec.EncodeTableIndexPrefix(7003, 5)))
	require.Equal(t, "748000000000001b5b5f69ffff000000000004", hex.EncodeToString(tablecodec.EncodeTableIndexPrefix(7003, tablecodec.TempIndexPrefix|4)))
	require.Equal(t, "748000000000001b5b5f69ffff000000000005", hex.EncodeToString(tablecodec.EncodeTableIndexPrefix(7003, (tablecodec.TempIndexPrefix|4)+1)))
}

func TestGTOC9047TargetedRollbackEndToEndAndReAddPK(t *testing.T) {
	f := setupGTOC9047Fixture(t, model.StateWriteReorganization, mysql.PreventNullInsertFlag)

	// Before recovery: stock ADD PRIMARY KEY fails with 1068.
	err := f.tk.ExecToErr("ALTER TABLE packdispatch_service.audit_logs ADD PRIMARY KEY (audit_log_id) NONCLUSTERED")
	require.Error(t, err)
	require.Contains(t, err.Error(), "Multiple primary key")

	// Before recovery: PreventNullInsertFlag blocks NULL insert on audit_log_id.
	err = f.tk.ExecToErr("INSERT INTO audit_logs (id, audit_log_id) VALUES ('id-null-blocked', NULL)")
	require.Error(t, err)

	// Execute targeted recovery SQL. It completes in JobStateRollbackDone and returns nil to caller.
	f.tk.MustExec(f.recoverySQL(f.updateTS))

	recJob := f.findLatestRecoveryJob(t)
	require.NotNil(t, recJob)
	require.Equal(t, model.JobStateRollbackDone, recJob.State)
	require.Equal(t, model.StateNone, recJob.SchemaState)

	// Historical job 11995 is untouched.
	rows := f.tk.MustQuery(fmt.Sprintf("SELECT job_id FROM mysql.tidb_ddl_history WHERE job_id = %d", f.priorJobID)).Rows()
	require.Len(t, rows, 1)

	// Verify TableInfo after cleanup.
	ti := f.latestTableInfo(t)
	require.Equal(t, f.tableID, ti.ID)
	require.Equal(t, int64(4), ti.MaxIndexID)
	require.Len(t, ti.Indices, 1)
	require.Equal(t, int64(1), ti.Indices[0].ID)
	require.Equal(t, "entity", ti.Indices[0].Name.L)
	require.Equal(t, model.StatePublic, ti.Indices[0].State)
	require.Equal(t, uint(0), ti.Columns[7].GetFlag())
	require.False(t, ti.PKIsHandle)
	require.False(t, ti.IsCommonHandle)

	// Verify BOTH formal index 4 and temp ingest index 0x7fff000000000004 GC delete ranges.
	f.verifyBothGCRanges(t, recJob.ID)

	// Re-run with either old or new UpdateTS is refused cleanly.
	err = f.tk.ExecToErr(f.recoverySQL(f.updateTS))
	require.Error(t, err)
	require.Contains(t, err.Error(), "GTOC-9047 recovery refused")
	err = f.tk.ExecToErr(f.recoverySQL(ti.UpdateTS))
	require.Error(t, err)
	require.Contains(t, err.Error(), "already absent")

	// Normal non-matching DROP INDEX still fails with stock Error 1091.
	err = f.tk.ExecToErr("ALTER TABLE packdispatch_service.audit_logs DROP INDEX nonexistent_idx")
	require.Error(t, err)
	require.Contains(t, err.Error(), "1091")
	require.Contains(t, err.Error(), "doesn't exist")

	// Normal DML (including NULL on audit_log_id before re-adding PK) succeeds.
	f.tk.MustExec("INSERT INTO audit_logs (id, audit_log_id) VALUES ('id-4', 'uuid-0004')")
	f.tk.MustExec("INSERT INTO audit_logs (id, audit_log_id) VALUES ('id-null', NULL)")
	f.tk.MustExec("DELETE FROM audit_logs WHERE id = 'id-null'")
	f.tk.MustQuery("SELECT COUNT(*) FROM audit_logs").Check(testkit.Rows("4"))

	// Stock ADD PRIMARY KEY now succeeds cleanly and allocates index ID 5.
	f.tk.MustExec("ALTER TABLE packdispatch_service.audit_logs ADD PRIMARY KEY (audit_log_id) NONCLUSTERED")
	tiAfter := f.latestTableInfo(t)
	require.Len(t, tiAfter.Indices, 2)
	require.Equal(t, int64(5), tiAfter.Indices[1].ID)
	require.Equal(t, int64(5), tiAfter.MaxIndexID)
	require.Equal(t, "primary", tiAfter.Indices[1].Name.L)
	require.Equal(t, model.StatePublic, tiAfter.Indices[1].State)
	f.tk.MustExec("ADMIN CHECK TABLE packdispatch_service.audit_logs")
}

func TestGTOC9047AtomicPublishFailoverAndRollbackOnError(t *testing.T) {
	t.Run("Step 1 failure rolls back atomically without leaving broken job or metadata", func(t *testing.T) {
		f := setupGTOC9047Fixture(t, model.StateWriteReorganization, mysql.PreventNullInsertFlag)

		require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockConvertAddIdxJob2RollbackJobError", `1*return(true)`))
		defer func() {
			_ = failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockConvertAddIdxJob2RollbackJobError")
		}()

		err := f.tk.ExecToErr(f.recoverySQL(f.updateTS))
		require.Error(t, err)
		require.Contains(t, err.Error(), "mock convert add index job to rollback job error")

		f.tk.MustQuery("SELECT COUNT(*) FROM mysql.tidb_ddl_job").Check(testkit.Rows("0"))
		ti := f.latestTableInfo(t)
		require.Equal(t, f.updateTS, ti.UpdateTS)
		require.Len(t, ti.Indices, 2)
		require.Equal(t, model.StateWriteReorganization, ti.Indices[1].State)
		require.Equal(t, mysql.PreventNullInsertFlag, ti.Columns[7].GetFlag())

		// Retry succeeds cleanly with the same UpdateTS.
		f.tk.MustExec(f.recoverySQL(f.updateTS))
		ti = f.latestTableInfo(t)
		require.Len(t, ti.Indices, 1)
		require.Equal(t, uint(0), ti.Columns[7].GetFlag())
	})

	t.Run("non-owner rejects cleanly without touching metadata or job table", func(t *testing.T) {
		f := setupGTOC9047Fixture(t, model.StateWriteReorganization, mysql.PreventNullInsertFlag)

		f.dom.DDL().OwnerManager().RetireOwner()
		err := f.tk.ExecToErr(f.recoverySQL(f.updateTS))
		require.Error(t, err)
		require.Contains(t, err.Error(), "must be executed on the patched DDL owner")

		f.tk.MustQuery("SELECT COUNT(*) FROM mysql.tidb_ddl_job").Check(testkit.Rows("0"))
		ti := f.latestTableInfo(t)
		require.Equal(t, f.updateTS, ti.UpdateTS)
		require.Len(t, ti.Indices, 2)
		require.Equal(t, model.StateWriteReorganization, ti.Indices[1].State)
	})

	t.Run("stock v7.5.1 owner completes published JobStateRollingback job and both GC ranges", func(t *testing.T) {
		f := setupGTOC9047Fixture(t, model.StateWriteReorganization, mysql.PreventNullInsertFlag)

		releaseWorker, err := ddl.HoldReorgWorkerForTest(f.dom.DDL())
		require.NoError(t, err)
		defer releaseWorker()

		f.tk.Session().SetValue(sessionctx.QueryString, f.recoverySQL(f.updateTS))
		publishedJob, err := ddl.PublishGTOC9047RollbackJobForTest(
			f.dom.DDL(), f.tk.Session(), f.schemaID, "packdispatch_service", f.priorJobID, f.tableID, f.updateTS,
		)
		require.NoError(t, err)
		require.Equal(t, model.ActionAddPrimaryKey, publishedJob.Type)
		require.Equal(t, model.JobStateRollingback, publishedJob.State)
		require.Equal(t, model.StateDeleteOnly, publishedJob.SchemaState)

		var names []model.CIStr
		var ifExists []bool
		var partIDs []int64
		require.NoError(t, publishedJob.DecodeArgs(&names, &ifExists, &partIDs))
		require.Equal(t, []model.CIStr{model.NewCIStr("PRIMARY")}, names)
		require.Equal(t, []bool{false}, ifExists)

		f.tk.MustExec(fmt.Sprintf("DELETE FROM mysql.tidb_ddl_job WHERE job_id = %d", publishedJob.ID))

		ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
		require.NoError(t, kv.RunInNewTxn(ctx, f.store, true, func(_ context.Context, txn kv.Transaction) error {
			m := meta.NewMeta(txn)
			tbl, getErr := m.GetTable(f.schemaID, f.tableID)
			if getErr != nil {
				return getErr
			}
			require.Equal(t, model.StateDeleteOnly, tbl.Indices[1].State)
			require.Equal(t, uint(0), tbl.Columns[7].GetFlag())
			return nil
		}))

		for step := 0; step < 5 && publishedJob.State != model.JobStateRollbackDone; step++ {
			require.NoError(t, kv.RunInNewTxn(ctx, f.store, true, func(_ context.Context, txn kv.Transaction) error {
				m := meta.NewMeta(txn)
				_, stepErr := ddl.RunStockDropIndexForTest(f.dom.DDL(), m, publishedJob)
				return stepErr
			}))
		}
		require.Equal(t, model.JobStateRollbackDone, publishedJob.State)
		require.Equal(t, model.StateNone, publishedJob.SchemaState)

		require.NoError(t, ddl.InsertDeleteRangeForTest(ctx, f.tk.Session(), publishedJob))
		f.verifyBothGCRanges(t, publishedJob.ID)
	})

	t.Run("connection shutdown exits wait without cancelling committed rollback", func(t *testing.T) {
		f := setupGTOC9047Fixture(t, model.StateWriteReorganization, mysql.PreventNullInsertFlag)

		releaseWorker, err := ddl.HoldReorgWorkerForTest(f.dom.DDL())
		require.NoError(t, err)
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(releaseWorker) }
		defer release()

		f.tk.Session().SetValue(sessionctx.QueryString, f.recoverySQL(f.updateTS))
		publishedJob, err := ddl.PublishGTOC9047RollbackJobForTest(
			f.dom.DDL(), f.tk.Session(), f.schemaID, "packdispatch_service", f.priorJobID, f.tableID, f.updateTS,
		)
		require.NoError(t, err)

		// Simulate KillAllConnections: Killed=1 and ConnectionStatus=ConnStatusShutdown.
		waitTK := testkit.NewTestKit(t, f.store)
		sessVars := waitTK.Session().GetSessionVars()
		atomic.StoreUint32(&sessVars.Killed, 1)
		atomic.StoreInt32(&sessVars.ConnectionStatus, variable.ConnStatusShutdown)

		err = ddl.WaitGTOC9047JobDoneForTest(f.dom.DDL(), waitTK.Session(), publishedJob)
		require.ErrorIs(t, err, context.Canceled)

		// The committed rollback job remains active (not cancelled) and finishes once the worker runs.
		f.tk.MustQuery(fmt.Sprintf("SELECT COUNT(*) FROM mysql.tidb_ddl_job WHERE job_id = %d", publishedJob.ID)).Check(testkit.Rows("1"))
		release()

		require.Eventually(t, func() bool {
			recJob := f.findLatestRecoveryJob(t)
			return recJob != nil && recJob.ID == publishedJob.ID &&
				recJob.State == model.JobStateRollbackDone && recJob.SchemaState == model.StateNone
		}, 10*time.Second, 50*time.Millisecond)

		ti := f.latestTableInfo(t)
		require.Len(t, ti.Indices, 1)
		require.Equal(t, uint(0), ti.Columns[7].GetFlag())
		f.verifyBothGCRanges(t, publishedJob.ID)
	})
}

func TestGTOC9047ResumeFromDeleteOnlyOrDeleteReorgDoesNotMutateUpdateTS(t *testing.T) {
	for _, tc := range []struct {
		name  string
		state model.SchemaState
	}{
		{name: "resume from delete only", state: model.StateDeleteOnly},
		{name: "resume from delete reorganization", state: model.StateDeleteReorganization},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := setupGTOC9047Fixture(t, tc.state, 0)

			releaseWorker, err := ddl.HoldReorgWorkerForTest(f.dom.DDL())
			require.NoError(t, err)
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(releaseWorker) }
			defer release()

			f.tk.Session().SetValue(sessionctx.QueryString, f.recoverySQL(f.updateTS))
			publishedJob, err := ddl.PublishGTOC9047RollbackJobForTest(
				f.dom.DDL(), f.tk.Session(), f.schemaID, "packdispatch_service", f.priorJobID, f.tableID, f.updateTS,
			)
			require.NoError(t, err)
			require.Equal(t, model.JobStateRollingback, publishedJob.State)
			require.Equal(t, tc.state, publishedJob.SchemaState)

			f.tk.MustExec(fmt.Sprintf("DELETE FROM mysql.tidb_ddl_job WHERE job_id = %d", publishedJob.ID))
			release()

			ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
			var kvUpdateTS uint64
			require.NoError(t, kv.RunInNewTxn(ctx, f.store, true, func(_ context.Context, txn kv.Transaction) error {
				m := meta.NewMeta(txn)
				tbl, getErr := m.GetTable(f.schemaID, f.tableID)
				if getErr != nil {
					return getErr
				}
				kvUpdateTS = tbl.UpdateTS
				return nil
			}))
			require.Equal(t, f.updateTS, kvUpdateTS, "resuming from %v must not mutate UpdateTS without bumping schema version", tc.state)
			require.Equal(t, f.updateTS, f.latestTableInfo(t).UpdateTS)

			f.tk.MustExec(f.recoverySQL(f.updateTS))

			recJob := f.findLatestRecoveryJob(t)
			require.NotNil(t, recJob)
			require.Equal(t, model.JobStateRollbackDone, recJob.State)
			require.Equal(t, model.StateNone, recJob.SchemaState)

			ti := f.latestTableInfo(t)
			require.Len(t, ti.Indices, 1)
			require.Equal(t, int64(4), ti.MaxIndexID)
			require.Equal(t, uint(0), ti.Columns[7].GetFlag())
			f.verifyBothGCRanges(t, recJob.ID)
		})

		t.Run("refuses "+tc.name+" when PreventNullInsertFlag is still set", func(t *testing.T) {
			f := setupGTOC9047Fixture(t, tc.state, mysql.PreventNullInsertFlag)

			err := f.tk.ExecToErr(f.recoverySQL(f.updateTS))
			require.Error(t, err)
			require.Contains(t, err.Error(), "expected flag=0")

			f.tk.MustQuery("SELECT COUNT(*) FROM mysql.tidb_ddl_job").Check(testkit.Rows("0"))
			ti := f.latestTableInfo(t)
			require.Len(t, ti.Indices, 2)
			require.Equal(t, tc.state, ti.Indices[1].State)
			require.Equal(t, mysql.PreventNullInsertFlag, ti.Columns[7].GetFlag())
		})
	}
}

func TestGTOC9047NegativeGuardsAndConcurrentDuplicates(t *testing.T) {
	t.Run("refuses mismatched preconditions", func(t *testing.T) {
		f := setupGTOC9047Fixture(t, model.StateWriteReorganization, mysql.PreventNullInsertFlag)

		// Wrong UpdateTS
		err := f.tk.ExecToErr(f.recoverySQL(f.updateTS + 1))
		require.Error(t, err)
		require.Contains(t, err.Error(), "update_timestamp mismatch")

		// Wrong priorJobID
		err = f.tk.ExecToErr(ddl.FormatGTOC9047RecoverySQLForTest("packdispatch_service", "audit_logs", f.priorJobID+1, f.schemaID, f.tableID, f.updateTS))
		require.Error(t, err)
		require.Contains(t, err.Error(), "prior job mismatch")

		// Wrong tableID
		err = f.tk.ExecToErr(ddl.FormatGTOC9047RecoverySQLForTest("packdispatch_service", "audit_logs", f.priorJobID, f.schemaID, f.tableID+1, f.updateTS))
		require.Error(t, err)
		require.Contains(t, err.Error(), "table mismatch")

		// IF EXISTS refused
		idxName := ddl.FormatGTOC9047IndexNameForTest(f.priorJobID, f.schemaID, f.tableID, f.updateTS)
		err = f.tk.ExecToErr("ALTER TABLE packdispatch_service.audit_logs DROP INDEX IF EXISTS " + idxName)
		require.Error(t, err)
		require.Contains(t, err.Error(), "IF EXISTS")

		// Malformed recovery index name
		err = f.tk.ExecToErr("ALTER TABLE packdispatch_service.audit_logs DROP INDEX gtoc9047_pk_bad")
		require.Error(t, err)
		require.Contains(t, err.Error(), "malformed")

		// Multi-schema change refused
		err = f.tk.ExecToErr(fmt.Sprintf(
			"ALTER TABLE packdispatch_service.audit_logs DROP INDEX %s, ADD COLUMN extra_col INT",
			idxName,
		))
		require.Error(t, err)
		require.Contains(t, err.Error(), "multi-schema")

		// Ordinary table with an index sharing the gtoc9047_pk_ prefix can still be dropped normally.
		f.tk.MustExec("CREATE TABLE packdispatch_service.other_tbl (id INT PRIMARY KEY, k INT, KEY gtoc9047_pk_regular (k))")
		f.tk.MustExec("ALTER TABLE packdispatch_service.other_tbl DROP INDEX gtoc9047_pk_regular")

		// Untouched state after all refused attempts
		ti := f.latestTableInfo(t)
		require.Len(t, ti.Indices, 2)
		require.Equal(t, model.StateWriteReorganization, ti.Indices[1].State)
		require.Equal(t, mysql.PreventNullInsertFlag, ti.Columns[7].GetFlag())
	})

	t.Run("refuses recreated audit_logs table with its own unfinished PRIMARY index", func(t *testing.T) {
		f := setupGTOC9047Fixture(t, model.StateWriteReorganization, mysql.PreventNullInsertFlag)
		oldTableID := f.tableID
		oldUpdateTS := f.updateTS

		// Drop and recreate packdispatch_service.audit_logs so it receives a new TableID.
		f.tk.MustExec("DROP TABLE packdispatch_service.audit_logs")
		f.tk.MustExec(gtoc9047CreateTableSQL)
		newTbl := f.latestTableInfo(t)
		require.NotEqual(t, oldTableID, newTbl.ID)

		// Inject a separate unfinished PRIMARY index (even with the same index ID 4) on the recreated table.
		newUpdateTS := injectResidualPK(t, f.store, f.dom, f.schemaID, newTbl.ID, 4, model.StateWriteReorganization, mysql.PreventNullInsertFlag)

		// Recovery SQL using either the original target tag or the recreated table's ID/UpdateTS
		// falls through to stock DROP INDEX (Error 1091) and never touches the recreated table.
		err := f.tk.ExecToErr(ddl.FormatGTOC9047RecoverySQLForTest("packdispatch_service", "audit_logs", f.priorJobID, f.schemaID, oldTableID, oldUpdateTS))
		require.Error(t, err)
		require.Contains(t, err.Error(), "1091")

		err = f.tk.ExecToErr(ddl.FormatGTOC9047RecoverySQLForTest("packdispatch_service", "audit_logs", f.priorJobID, f.schemaID, newTbl.ID, newUpdateTS))
		require.Error(t, err)
		require.Contains(t, err.Error(), "1091")

		// Even direct publishing against KV rejects both the dropped original ID and the recreated table ID.
		f.tk.Session().SetValue(sessionctx.QueryString, ddl.FormatGTOC9047RecoverySQLForTest("packdispatch_service", "audit_logs", f.priorJobID, f.schemaID, oldTableID, oldUpdateTS))
		_, err = ddl.PublishGTOC9047RollbackJobForTest(f.dom.DDL(), f.tk.Session(), f.schemaID, "packdispatch_service", f.priorJobID, oldTableID, oldUpdateTS)
		require.Error(t, err)
		require.Contains(t, err.Error(), "table info is nil")

		_, err = ddl.PublishGTOC9047RollbackJobForTest(f.dom.DDL(), f.tk.Session(), f.schemaID, "packdispatch_service", f.priorJobID, newTbl.ID, newUpdateTS)
		require.Error(t, err)
		require.Contains(t, err.Error(), "table mismatch")

		// Recreated table's unfinished PRIMARY index and column flag remain completely untouched.
		f.tk.MustQuery("SELECT COUNT(*) FROM mysql.tidb_ddl_job").Check(testkit.Rows("0"))
		recreatedAfter := f.latestTableInfo(t)
		require.Equal(t, newTbl.ID, recreatedAfter.ID)
		require.Equal(t, newUpdateTS, recreatedAfter.UpdateTS)
		require.Len(t, recreatedAfter.Indices, 2)
		require.Equal(t, int64(4), recreatedAfter.Indices[1].ID)
		require.Equal(t, model.StateWriteReorganization, recreatedAfter.Indices[1].State)
		require.Equal(t, mysql.PreventNullInsertFlag, recreatedAfter.Columns[7].GetFlag())
	})

	t.Run("refuses wrong PRIMARY index ID and mismatched historical job inside transaction", func(t *testing.T) {
		f := setupGTOC9047Fixture(t, model.StateWriteReorganization, mysql.PreventNullInsertFlag)

		// Case 1: Mutate historical job 11995 to point to a different table ID -> refused inside publish txn.
		ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
		require.NoError(t, kv.RunInNewTxn(ctx, f.store, true, func(_ context.Context, txn kv.Transaction) error {
			m := meta.NewMeta(txn)
			h, err := m.GetHistoryDDLJob(f.priorJobID)
			if err != nil {
				return err
			}
			h.TableID = f.tableID + 999
			return m.AddHistoryDDLJob(h, false)
		}))
		err := f.tk.ExecToErr(f.recoverySQL(f.updateTS))
		require.Error(t, err)
		require.Contains(t, err.Error(), "historical job")
		require.Contains(t, err.Error(), "metadata mismatch")

		// Restore historical job 11995, then change residual PRIMARY index ID from 4 to 5 in KV
		// (leaving InfoSchema stale so the check is exercised inside publishGTOC9047RollbackJob's txn).
		require.NoError(t, kv.RunInNewTxn(ctx, f.store, true, func(_ context.Context, txn kv.Transaction) error {
			m := meta.NewMeta(txn)
			h, err := m.GetHistoryDDLJob(f.priorJobID)
			if err != nil {
				return err
			}
			h.TableID = f.tableID
			if err := m.AddHistoryDDLJob(h, false); err != nil {
				return err
			}
			tbl, err := m.GetTable(f.schemaID, f.tableID)
			if err != nil {
				return err
			}
			tbl.Indices[1].ID = 5
			return m.UpdateTable(f.schemaID, tbl)
		}))

		err = f.tk.ExecToErr(f.recoverySQL(f.updateTS))
		require.Error(t, err)
		require.Contains(t, err.Error(), "residual PRIMARY index metadata mismatch")

		f.tk.MustQuery("SELECT COUNT(*) FROM mysql.tidb_ddl_job").Check(testkit.Rows("0"))
		require.NoError(t, kv.RunInNewTxn(ctx, f.store, true, func(_ context.Context, txn kv.Transaction) error {
			tbl, getErr := meta.NewMeta(txn).GetTable(f.schemaID, f.tableID)
			require.NoError(t, getErr)
			require.Len(t, tbl.Indices, 2)
			require.Equal(t, int64(5), tbl.Indices[1].ID)
			require.Equal(t, model.StateWriteReorganization, tbl.Indices[1].State)
			require.Equal(t, mysql.PreventNullInsertFlag, tbl.Columns[7].GetFlag())
			return nil
		}))
	})

	t.Run("concurrent duplicate requests leave single clean rollback", func(t *testing.T) {
		f := setupGTOC9047Fixture(t, model.StateWriteReorganization, mysql.PreventNullInsertFlag)
		sqlStr := f.recoverySQL(f.updateTS)

		tk1 := testkit.NewTestKit(t, f.store)
		tk2 := testkit.NewTestKit(t, f.store)
		tk1.MustExec("USE packdispatch_service")
		tk2.MustExec("USE packdispatch_service")

		var wg sync.WaitGroup
		errs := make([]error, 2)
		wg.Add(2)
		go func() {
			defer wg.Done()
			errs[0] = tk1.ExecToErr(sqlStr)
		}()
		go func() {
			defer wg.Done()
			errs[1] = tk2.ExecToErr(sqlStr)
		}()
		wg.Wait()

		var okCnt, refusedCnt int
		for _, err := range errs {
			if err == nil {
				okCnt++
			} else if strings.Contains(err.Error(), "GTOC-9047 recovery refused") {
				refusedCnt++
			}
		}
		require.Equal(t, 1, okCnt, "expected exactly 1 success, errs=%v", errs)
		require.Equal(t, 1, refusedCnt, "expected exactly 1 refusal, errs=%v", errs)

		ti := f.latestTableInfo(t)
		require.Len(t, ti.Indices, 1)
		require.Equal(t, int64(4), ti.MaxIndexID)
		require.Equal(t, uint(0), ti.Columns[7].GetFlag())

		recJob := f.findLatestRecoveryJob(t)
		require.NotNil(t, recJob)
		require.Equal(t, model.JobStateRollbackDone, recJob.State)
		f.verifyBothGCRanges(t, recJob.ID)
	})
}
