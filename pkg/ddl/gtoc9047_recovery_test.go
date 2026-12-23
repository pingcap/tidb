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
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/types"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

const gtoc9047SQL = "ALTER TABLE packdispatch_service.audit_logs DROP INDEX gtoc9047_rollback_pk"

type gtoc9047Fixture struct {
	store    kv.Storage
	dom      *domain.Domain
	tk       *testkit.TestKit
	schemaID int64
	tableID  int64
	pkIdxID  int64
}

func setupGTOC9047Fixture(t *testing.T, residualState model.SchemaState, colFlag uint) *gtoc9047Fixture {
	t.Helper()
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("CREATE DATABASE packdispatch_service")
	tk.MustExec("USE packdispatch_service")
	tk.MustExec(`CREATE TABLE audit_logs (
		id varchar(36) NOT NULL,
		audit_log_id varchar(36) COLLATE utf8_bin DEFAULT NULL,
		KEY entity (id)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8 COLLATE=utf8_bin`)
	tk.MustExec("INSERT INTO audit_logs VALUES ('id-1', 'uuid-1'), ('id-2', 'uuid-2')")

	is := dom.InfoSchema()
	dbInfo, ok := is.SchemaByName(model.NewCIStr("packdispatch_service"))
	require.True(t, ok)
	tbl, err := is.TableByName(model.NewCIStr("packdispatch_service"), model.NewCIStr("audit_logs"))
	require.NoError(t, err)
	tableID := tbl.Meta().ID

	var pkIdxID int64
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	require.NoError(t, kv.RunInNewTxn(ctx, store, true, func(_ context.Context, txn kv.Transaction) error {
		m := meta.NewMeta(txn)
		ti, getErr := m.GetTable(dbInfo.ID, tableID)
		if getErr != nil {
			return getErr
		}
		ti.MaxIndexID++
		pkIdxID = ti.MaxIndexID
		ti.Columns[1].SetFlag(colFlag)
		ti.Indices = append(ti.Indices, &model.IndexInfo{
			ID:            pkIdxID,
			Name:          model.NewCIStr("PRIMARY"),
			Table:         ti.Name,
			Columns:       []*model.IndexColumn{{Name: model.NewCIStr("audit_log_id"), Offset: 1, Length: types.UnspecifiedLength}},
			Unique:        true,
			Primary:       true,
			State:         residualState,
			BackfillState: model.BackfillStateRunning,
		})
		if updErr := m.UpdateTable(dbInfo.ID, ti); updErr != nil {
			return updErr
		}
		ver, verErr := m.GenSchemaVersion()
		if verErr != nil {
			return verErr
		}
		return m.SetSchemaDiff(&model.SchemaDiff{
			Version:  ver,
			Type:     model.ActionAddPrimaryKey,
			SchemaID: dbInfo.ID,
			TableID:  tableID,
		})
	}))
	require.NoError(t, dom.Reload())

	return &gtoc9047Fixture{
		store:    store,
		dom:      dom,
		tk:       tk,
		schemaID: dbInfo.ID,
		tableID:  tableID,
		pkIdxID:  pkIdxID,
	}
}

func (f *gtoc9047Fixture) latestTableInfo(t *testing.T) *model.TableInfo {
	t.Helper()
	tbl, err := f.dom.InfoSchema().TableByName(model.NewCIStr("packdispatch_service"), model.NewCIStr("audit_logs"))
	require.NoError(t, err)
	return tbl.Meta()
}

func (f *gtoc9047Fixture) findLatestRecoveryJob(t *testing.T) *model.Job {
	t.Helper()
	var found *model.Job
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	require.NoError(t, kv.RunInNewTxn(ctx, f.store, true, func(_ context.Context, txn kv.Transaction) error {
		jobs, err := ddl.GetAllHistoryDDLJobs(meta.NewMeta(txn))
		if err != nil {
			return err
		}
		for i := len(jobs) - 1; i >= 0; i-- {
			if jobs[i].TableID == f.tableID && jobs[i].Type == model.ActionAddPrimaryKey {
				found = jobs[i]
				return nil
			}
		}
		return nil
	}))
	return found
}

func (f *gtoc9047Fixture) verifyBothGCRanges(t *testing.T, jobID int64) {
	t.Helper()
	rows := f.tk.MustQuery(fmt.Sprintf(`
		SELECT start_key, end_key FROM mysql.gc_delete_range WHERE job_id = %d
		UNION ALL
		SELECT start_key, end_key FROM mysql.gc_delete_range_done WHERE job_id = %d`, jobID, jobID)).Rows()
	got := make(map[string]string, len(rows))
	for _, r := range rows {
		got[strings.ToLower(fmt.Sprint(r[0]))] = strings.ToLower(fmt.Sprint(r[1]))
	}
	tempID := tablecodec.TempIndexPrefix | f.pkIdxID
	require.Equal(t, hex.EncodeToString(tablecodec.EncodeTableIndexPrefix(f.tableID, f.pkIdxID+1)),
		got[hex.EncodeToString(tablecodec.EncodeTableIndexPrefix(f.tableID, f.pkIdxID))], "missing formal index GC range, got=%v", got)
	require.Equal(t, hex.EncodeToString(tablecodec.EncodeTableIndexPrefix(f.tableID, tempID+1)),
		got[hex.EncodeToString(tablecodec.EncodeTableIndexPrefix(f.tableID, tempID))], "missing temp ingest index GC range, got=%v", got)
	require.Len(t, got, 2)
}

func TestGTOC9047RecoveryEndToEndAndReAddPK(t *testing.T) {
	f := setupGTOC9047Fixture(t, model.StateWriteReorganization, mysql.PreventNullInsertFlag)

	f.tk.MustExec(gtoc9047SQL)

	recJob := f.findLatestRecoveryJob(t)
	require.NotNil(t, recJob)
	require.Equal(t, model.JobStateRollbackDone, recJob.State)
	require.Equal(t, model.StateNone, recJob.SchemaState)

	ti := f.latestTableInfo(t)
	require.Len(t, ti.Indices, 1)
	require.Equal(t, uint(0), ti.Columns[1].GetFlag())
	f.verifyBothGCRanges(t, recJob.ID)

	// Re-running after cleanup is refused cleanly.
	err := f.tk.ExecToErr(gtoc9047SQL)
	require.Error(t, err)
	require.Contains(t, err.Error(), "already absent")

	// Stock ADD PRIMARY KEY now succeeds cleanly.
	f.tk.MustExec("ALTER TABLE packdispatch_service.audit_logs ADD PRIMARY KEY (audit_log_id) NONCLUSTERED")
	f.tk.MustExec("ADMIN CHECK TABLE packdispatch_service.audit_logs")

	// Refuses touching a public PRIMARY index.
	err = f.tk.ExecToErr(gtoc9047SQL)
	require.Error(t, err)
	require.Contains(t, err.Error(), "not eligible")
}

func TestGTOC9047RecoveryStep1RollbackAndResume(t *testing.T) {
	t.Run("Step 1 failure rolls back atomically and retry succeeds", func(t *testing.T) {
		f := setupGTOC9047Fixture(t, model.StateWriteReorganization, mysql.PreventNullInsertFlag)

		require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockConvertAddIdxJob2RollbackJobError", `1*return(true)`))
		defer func() {
			_ = failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockConvertAddIdxJob2RollbackJobError")
		}()

		err := f.tk.ExecToErr(gtoc9047SQL)
		require.Error(t, err)
		f.tk.MustQuery("SELECT COUNT(*) FROM mysql.tidb_ddl_job").Check(testkit.Rows("0"))
		require.Equal(t, model.StateWriteReorganization, f.latestTableInfo(t).Indices[1].State)

		f.tk.MustExec(gtoc9047SQL)
		require.Len(t, f.latestTableInfo(t).Indices, 1)
		require.Equal(t, uint(0), f.latestTableInfo(t).Columns[1].GetFlag())
	})

	t.Run("non-owner rejects cleanly", func(t *testing.T) {
		f := setupGTOC9047Fixture(t, model.StateWriteReorganization, mysql.PreventNullInsertFlag)
		f.dom.DDL().OwnerManager().RetireOwner()

		err := f.tk.ExecToErr(gtoc9047SQL)
		require.Error(t, err)
		require.Contains(t, err.Error(), "DDL owner")
		f.tk.MustQuery("SELECT COUNT(*) FROM mysql.tidb_ddl_job").Check(testkit.Rows("0"))
	})

	for _, state := range []model.SchemaState{model.StateDeleteOnly, model.StateDeleteReorganization} {
		t.Run("resume from "+state.String(), func(t *testing.T) {
			f := setupGTOC9047Fixture(t, state, 0)
			f.tk.MustExec(gtoc9047SQL)

			recJob := f.findLatestRecoveryJob(t)
			require.NotNil(t, recJob)
			require.Equal(t, model.JobStateRollbackDone, recJob.State)
			require.Len(t, f.latestTableInfo(t).Indices, 1)
			f.verifyBothGCRanges(t, recJob.ID)
		})
	}

	t.Run("concurrent duplicates and unrelated tables", func(t *testing.T) {
		f := setupGTOC9047Fixture(t, model.StateWriteReorganization, mysql.PreventNullInsertFlag)
		f.tk.MustExec("CREATE TABLE packdispatch_service.other_tbl (id INT PRIMARY KEY, k INT, KEY gtoc9047_rollback_pk (k))")
		f.tk.MustExec("ALTER TABLE packdispatch_service.other_tbl DROP INDEX gtoc9047_rollback_pk")

		tk1 := testkit.NewTestKit(t, f.store)
		tk2 := testkit.NewTestKit(t, f.store)
		var wg sync.WaitGroup
		errs := make([]error, 2)
		for i, k := range []*testkit.TestKit{tk1, tk2} {
			wg.Add(1)
			go func(idx int, tk *testkit.TestKit) {
				defer wg.Done()
				errs[idx] = tk.ExecToErr(gtoc9047SQL)
			}(i, k)
		}
		wg.Wait()

		successes := 0
		for _, err := range errs {
			if err == nil {
				successes++
			}
		}
		require.Equal(t, 1, successes, "errs=%v", errs)
		require.Len(t, f.latestTableInfo(t).Indices, 1)
	})
}
