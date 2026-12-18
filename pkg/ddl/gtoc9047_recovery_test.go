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
	"testing"

	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/ddl/internal/session"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/types"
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
	tblInfo := tbl.Meta().Clone()

	const priorJobID int64 = 11995
	var startTS, updateTS, finishedTS uint64

	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	require.NoError(t, kv.RunInNewTxn(ctx, store, true, func(_ context.Context, txn kv.Transaction) error {
		m := meta.NewMeta(txn)
		curTbl, err := m.GetTable(dbInfo.ID, tblInfo.ID)
		if err != nil {
			return err
		}
		curTbl.MaxIndexID = 4
		curTbl.Columns[7].SetFlag(colFlag)
		curTbl.Indices = append(curTbl.Indices, &model.IndexInfo{
			ID:            4,
			Name:          model.NewCIStr("PRIMARY"),
			Table:         model.NewCIStr(""),
			Columns:       []*model.IndexColumn{{Name: model.NewCIStr("audit_log_id"), Offset: 7, Length: types.UnspecifiedLength}},
			State:         residualState,
			BackfillState: model.BackfillStateRunning,
			Tp:            model.IndexTypeBtree,
			Unique:        true,
			Primary:       true,
		})
		startTS = txn.StartTS() - 200
		updateTS = txn.StartTS()
		finishedTS = txn.StartTS() + 200
		if residualState != model.StateWriteReorganization {
			finishedTS = txn.StartTS() - 50
		}
		curTbl.UpdateTS = updateTS
		if err := m.UpdateTable(dbInfo.ID, curTbl); err != nil {
			return err
		}
		ver, err := m.GenSchemaVersion()
		if err != nil {
			return err
		}
		if err := m.SetSchemaDiff(&model.SchemaDiff{
			Version:  ver,
			Type:     model.ActionAddPrimaryKey,
			SchemaID: dbInfo.ID,
			TableID:  tblInfo.ID,
		}); err != nil {
			return err
		}

		priorJob := &model.Job{
			ID:          priorJobID,
			Type:        model.ActionAddPrimaryKey,
			SchemaID:    dbInfo.ID,
			TableID:     tblInfo.ID,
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

	require.NoError(t, dom.Reload())
	reloadedTbl, err := dom.InfoSchema().TableByName(model.NewCIStr("packdispatch_service"), model.NewCIStr("audit_logs"))
	require.NoError(t, err)
	require.Equal(t, updateTS, reloadedTbl.Meta().UpdateTS)
	require.Len(t, reloadedTbl.Meta().Indices, 2)

	target := origTarget
	target.SchemaID = dbInfo.ID
	target.TableID = tblInfo.ID
	target.PriorJobID = priorJobID
	target.PriorJobStartTS = startTS
	target.PriorJobFinishedTS = finishedTS
	ddl.SetGTOC9047TargetForTest(target)

	return &gtoc9047TestFixture{
		store:      store,
		dom:        dom,
		tk:         tk,
		schemaID:   dbInfo.ID,
		tableID:    tblInfo.ID,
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
		if err := json.Unmarshal([]byte(raw), &j); err == nil &&
			j.TableID == f.tableID && j.Type == model.ActionAddPrimaryKey && ddl.IsGTOC9047RecoveryQueryForTest(j.Query) {
			return &j
		}
	}
	return nil
}

func (f *gtoc9047TestFixture) verifyBothGCRanges(t *testing.T, jobID int64) {
	t.Helper()
	rows := f.tk.MustQuery(fmt.Sprintf(
		"SELECT start_key, end_key FROM mysql.gc_delete_range WHERE job_id = %d "+
			"UNION ALL "+
			"SELECT start_key, end_key FROM mysql.gc_delete_range_done WHERE job_id = %d",
		jobID, jobID,
	)).Rows()

	got := make(map[string]string, len(rows))
	for _, r := range rows {
		got[strings.ToLower(r[0].(string))] = strings.ToLower(r[1].(string))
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

	prodSQL := "ALTER TABLE /* gtoc9047_rollback_pk_v1 11995 104 7003 471057781903327355 */ packdispatch_service.audit_logs ADD PRIMARY KEY (audit_log_id) NONCLUSTERED"
	priorID, schemaID, tableID, updateTS, ok := ddl.ParseGTOC9047TagForTest(prodSQL + ";")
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

	// Execute targeted recovery SQL. Because it enters native rollback and finishes
	// in JobStateRollbackDone, DoDDLJob returns the rollback reason error.
	err = f.tk.ExecToErr(f.recoverySQL(f.updateTS))
	require.Error(t, err)
	require.Contains(t, err.Error(), "GTOC-9047 targeted rollback of residual PRIMARY index")

	// Verify recovery job ended in RollbackDone + StateNone.
	recJob := f.findLatestRecoveryJob(t)
	require.NotNil(t, recJob)
	require.Equal(t, model.JobStateRollbackDone, recJob.State)
	require.Equal(t, model.StateNone, recJob.SchemaState)

	// Verify historical job 11995 is untouched.
	rows := f.tk.MustQuery(fmt.Sprintf("SELECT job_id FROM mysql.tidb_ddl_history WHERE job_id = %d", f.priorJobID)).Rows()
	require.Len(t, rows, 1)

	// Verify TableInfo after cleanup.
	ti := f.latestTableInfo(t)
	require.Equal(t, f.tableID, ti.ID)
	require.Equal(t, int64(4), ti.MaxIndexID)
	require.Len(t, ti.Indices, 1)
	require.Equal(t, "entity", ti.Indices[0].Name.L)
	require.Equal(t, int64(1), ti.Indices[0].ID)
	require.Equal(t, model.StatePublic, ti.Indices[0].State)
	require.Equal(t, uint(0), ti.Columns[7].GetFlag())

	// Verify BOTH formal index 4 and temp index 0x7fff000000000004 GC ranges were registered.
	f.verifyBothGCRanges(t, recJob.ID)

	// Duplicate / stale invocation after cleanup must be refused cleanly.
	err = f.tk.ExecToErr(f.recoverySQL(f.updateTS))
	require.Error(t, err)
	require.Contains(t, err.Error(), "GTOC-9047 recovery refused")
	err = f.tk.ExecToErr(f.recoverySQL(ti.UpdateTS))
	require.Error(t, err)
	require.Contains(t, err.Error(), "already absent")

	// Stock ADD PRIMARY KEY now succeeds cleanly and allocates new index ID 5.
	f.tk.MustExec("SET @@global.tidb_ddl_enable_fast_reorg = OFF")
	f.tk.MustExec("ALTER TABLE packdispatch_service.audit_logs ADD PRIMARY KEY (audit_log_id) NONCLUSTERED")

	tiAfter := f.latestTableInfo(t)
	require.Equal(t, f.tableID, tiAfter.ID)
	require.Equal(t, int64(5), tiAfter.MaxIndexID)
	require.Len(t, tiAfter.Indices, 2)
	pk := tiAfter.FindIndexByName("primary")
	require.NotNil(t, pk)
	require.Equal(t, int64(5), pk.ID)
	require.Equal(t, model.StatePublic, pk.State)
	require.Equal(t, model.BackfillStateInapplicable, pk.BackfillState)
	require.True(t, mysql.HasNotNullFlag(tiAfter.Columns[7].GetFlag()))
	require.True(t, mysql.HasPriKeyFlag(tiAfter.Columns[7].GetFlag()))
	require.False(t, mysql.HasPreventNullInsertFlag(tiAfter.Columns[7].GetFlag()))

	f.tk.MustExec("ADMIN CHECK TABLE packdispatch_service.audit_logs")
}

func TestGTOC9047StockOwnerFailoverBeforeAndAfterStep1(t *testing.T) {
	t.Run("fail-closed if stock v7.5.1 owner picks up job before Step 1", func(t *testing.T) {
		raw, err := ddl.EncodeGTOC9047MarkerJobForTest(11995, 104, 7003, 471057781903327355)
		require.NoError(t, err)

		var stockJob model.Job
		require.NoError(t, stockJob.Decode(raw))

		var (
			unique                  bool
			indexName               model.CIStr
			indexPartSpecifications []*ast.IndexPartSpecification
			indexOption             *ast.IndexOption
			sqlMode                 mysql.SQLMode
			warnings                []string
			global                  bool
		)
		err = stockJob.DecodeArgs(&unique, &indexName, &indexPartSpecifications, &indexOption, &sqlMode, &warnings, &global)
		require.Error(t, err, "stock v7.5.1 DecodeArgs must fail-closed on recovery marker args")
	})

	t.Run("stock v7.5.1 owner completes rollback and both GC ranges after Step 1 commits", func(t *testing.T) {
		f := setupGTOC9047Fixture(t, model.StateWriteReorganization, mysql.PreventNullInsertFlag)
		job := ddl.NewGTOC9047JobForTest(99001, f.priorJobID, f.schemaID, f.tableID, f.updateTS, f.recoverySQL(f.updateTS))

		ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
		require.NoError(t, kv.RunInNewTxn(ctx, f.store, true, func(_ context.Context, txn kv.Transaction) error {
			m := meta.NewMeta(txn)
			ver, stepErr := ddl.RunGTOC9047Step1ForTest(f.dom.DDL(), m, job)
			require.Error(t, stepErr)
			require.Greater(t, ver, int64(0))
			require.Equal(t, model.JobStateRollingback, job.State)
			require.Equal(t, model.StateDeleteOnly, job.SchemaState)

			b, encErr := job.Encode(true)
			require.NoError(t, encErr)
			return job.Decode(b)
		}))

		tiMid := f.latestTableInfo(t)
		require.Equal(t, uint(0), tiMid.Columns[7].GetFlag())
		require.Equal(t, model.StateDeleteOnly, tiMid.Indices[1].State)

		for _, expectState := range []model.SchemaState{model.StateDeleteReorganization, model.StateNone} {
			require.NoError(t, kv.RunInNewTxn(ctx, f.store, true, func(_ context.Context, txn kv.Transaction) error {
				m := meta.NewMeta(txn)
				require.True(t, job.IsRollingback())
				_, stepErr := ddl.RunStockDropIndexForTest(f.dom.DDL(), m, job)
				require.NoError(t, stepErr)
				require.Equal(t, expectState, job.SchemaState)
				b, encErr := job.Encode(true)
				require.NoError(t, encErr)
				return job.Decode(b)
			}))
		}
		require.Equal(t, model.JobStateRollbackDone, job.State)

		require.NoError(t, ddl.InsertDeleteRangeForTest(ctx, f.tk.Session(), job))
		f.verifyBothGCRanges(t, job.ID)

		tiFinal := f.latestTableInfo(t)
		require.Equal(t, int64(4), tiFinal.MaxIndexID)
		require.Len(t, tiFinal.Indices, 1)
		require.Equal(t, "entity", tiFinal.Indices[0].Name.L)
	})
}

func TestGTOC9047PanicDuringRollbackAndResume(t *testing.T) {
	for _, interruptedState := range []model.SchemaState{model.StateDeleteOnly, model.StateDeleteReorganization} {
		t.Run("resume_from_"+interruptedState.String(), func(t *testing.T) {
			f := setupGTOC9047Fixture(t, interruptedState, 0)

			err := f.tk.ExecToErr(f.recoverySQL(f.updateTS - 1))
			require.Error(t, err)
			require.Contains(t, err.Error(), "update_timestamp mismatch")

			err = f.tk.ExecToErr(f.recoverySQL(f.updateTS))
			require.Error(t, err)
			require.Contains(t, err.Error(), "GTOC-9047 targeted rollback of residual PRIMARY index")

			recJob := f.findLatestRecoveryJob(t)
			require.NotNil(t, recJob)
			require.Equal(t, model.JobStateRollbackDone, recJob.State)
			f.verifyBothGCRanges(t, recJob.ID)

			ti := f.latestTableInfo(t)
			require.Equal(t, int64(4), ti.MaxIndexID)
			require.Len(t, ti.Indices, 1)
			require.Equal(t, uint(0), ti.Columns[7].GetFlag())
		})
	}
}

func TestGTOC9047NegativeGuardsAndConcurrentDuplicates(t *testing.T) {
	t.Run("refuses mismatched preconditions", func(t *testing.T) {
		f := setupGTOC9047Fixture(t, model.StateWriteReorganization, mysql.PreventNullInsertFlag)

		badPrior := ddl.FormatGTOC9047RecoverySQLForTest("packdispatch_service", "audit_logs", f.priorJobID+1, f.schemaID, f.tableID, f.updateTS)
		require.ErrorContains(t, f.tk.ExecToErr(badPrior), "prior job mismatch")

		require.ErrorContains(t, f.tk.ExecToErr(f.recoverySQL(f.updateTS+1)), "update_timestamp mismatch")

		require.ErrorContains(t, f.tk.ExecToErr(
			"ALTER TABLE /* gtoc9047_rollback_pk_v1 1 2 3 */ packdispatch_service.audit_logs ADD PRIMARY KEY (audit_log_id) NONCLUSTERED",
		), "malformed recovery tag")

		multiSQL := f.recoverySQL(f.updateTS) + ", ADD INDEX idx_extra(event)"
		require.ErrorContains(t, f.tk.ExecToErr(multiSQL), "multi-schema change is not allowed")

		ti := f.latestTableInfo(t)
		require.Equal(t, f.updateTS, ti.UpdateTS)
		require.Len(t, ti.Indices, 2)
		require.Equal(t, model.StateWriteReorganization, ti.Indices[1].State)
	})

	t.Run("concurrent duplicate requests leave single clean rollback", func(t *testing.T) {
		f := setupGTOC9047Fixture(t, model.StateWriteReorganization, mysql.PreventNullInsertFlag)
		sql := f.recoverySQL(f.updateTS)

		tk1 := testkit.NewTestKit(t, f.store)
		tk2 := testkit.NewTestKit(t, f.store)
		tk1.MustExec("USE packdispatch_service")
		tk2.MustExec("USE packdispatch_service")

		var wg sync.WaitGroup
		errs := make([]error, 2)
		wg.Add(2)
		go func() {
			defer wg.Done()
			errs[0] = tk1.ExecToErr(sql)
		}()
		go func() {
			defer wg.Done()
			errs[1] = tk2.ExecToErr(sql)
		}()
		wg.Wait()

		require.Error(t, errs[0])
		require.Error(t, errs[1])

		ti := f.latestTableInfo(t)
		require.Equal(t, int64(4), ti.MaxIndexID)
		require.Len(t, ti.Indices, 1)
		require.Equal(t, uint(0), ti.Columns[7].GetFlag())

		// Across all recovery jobs in history, exactly one must finish in RollbackDone
		// with both GC ranges, and any duplicate enqueued job must be Cancelled with no GC ranges.
		rows := f.tk.MustQuery(fmt.Sprintf(
			"SELECT job_id, CAST(job_meta AS CHAR) FROM mysql.tidb_ddl_history WHERE job_id != %d ORDER BY job_id DESC LIMIT 20",
			f.priorJobID,
		)).Rows()
		var rollbackDoneJobs, cancelledJobs []*model.Job
		for _, r := range rows {
			var j model.Job
			if err := json.Unmarshal([]byte(r[1].(string)), &j); err == nil &&
				j.TableID == f.tableID && j.Type == model.ActionAddPrimaryKey && ddl.IsGTOC9047RecoveryQueryForTest(j.Query) {
				switch j.State {
				case model.JobStateRollbackDone:
					rollbackDoneJobs = append(rollbackDoneJobs, &j)
				case model.JobStateCancelled:
					cancelledJobs = append(cancelledJobs, &j)
				default:
					t.Fatalf("unexpected recovery job state: id=%d state=%v", j.ID, j.State)
				}
			}
		}
		require.Len(t, rollbackDoneJobs, 1)
		f.verifyBothGCRanges(t, rollbackDoneJobs[0].ID)
		for _, cj := range cancelledJobs {
			gcRows := f.tk.MustQuery(fmt.Sprintf(
				"SELECT job_id FROM mysql.gc_delete_range WHERE job_id = %d UNION ALL SELECT job_id FROM mysql.gc_delete_range_done WHERE job_id = %d",
				cj.ID, cj.ID,
			)).Rows()
			require.Empty(t, gcRows)
		}
	})
}
