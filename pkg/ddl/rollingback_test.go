// Copyright 2021 PingCAP, Inc.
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
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/external"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/stretchr/testify/require"
)

// TestCancelJobMeetError is used to test canceling ddl job failure when convert ddl job to a rolling back job.
func TestCancelAddIndexJobError(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk1 := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk1.MustExec("use test")

	tk.MustExec("create table t_cancel_add_index (a int)")
	tk.MustExec("insert into t_cancel_add_index values(1),(2),(3)")
	tk.MustExec("set @@global.tidb_ddl_error_count_limit=3")

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockConvertAddIdxJob2RollbackJobError", `return(true)`))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockConvertAddIdxJob2RollbackJobError"))
	}()

	tbl := external.GetTableByName(t, tk, "test", "t_cancel_add_index") //nolint:typecheck
	require.NotNil(t, tbl)

	var (
		checkErr error
		jobID    atomic.Int64
		res      sqlexec.RecordSet
	)
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if job.TableID != tbl.Meta().ID {
			return
		}
		if job.Type != model.ActionAddIndex {
			return
		}
		if job.SchemaState == model.StateDeleteOnly {
			jobID.Store(job.ID)
			res, checkErr = tk1.Exec("admin cancel ddl jobs " + strconv.Itoa(int(job.ID)))
			// drain the result set here, otherwise the cancel action won't take effect immediately.
			chk := res.NewChunk(nil)
			if err := res.Next(context.Background(), chk); err != nil {
				checkErr = err
				return
			}
			if err := res.Close(); err != nil {
				checkErr = err
			}
		}
	})

	// This will hang on stateDeleteOnly, and the job will be canceled.
	err := tk.ExecToErr("alter table t_cancel_add_index add index idx(a)")
	require.NoError(t, checkErr)
	require.EqualError(t, err, "[ddl:-1]rollback DDL job error count exceed the limit 3, cancelled it now")

	// Verification of the history job state.
	job, err := ddl.GetHistoryJobByID(tk.Session(), jobID.Load())
	require.NoError(t, err)
	require.Equal(t, int64(4), job.ErrorCount)
	require.EqualError(t, job.Error, "[ddl:-1]rollback DDL job error count exceed the limit 3, cancelled it now")
}

func TestAddPrimaryKeyNullRollbackPreservesSchemaVersion(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_pk_null_rb (a int)")
	tk.MustExec("insert into t_pk_null_rb values (1), (null)")

	var rollbackSyncVer, rollbackJobLastVer atomic.Int64
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeWaitSchemaSynced", func(job *model.Job, schemaVer int64) {
		if job.Type == model.ActionAddPrimaryKey && job.IsRollingback() && schemaVer > 0 {
			rollbackSyncVer.CompareAndSwap(0, schemaVer)
			rollbackJobLastVer.CompareAndSwap(0, job.LastSchemaVersion)
		}
	})

	err := tk.ExecToErr("alter table t_pk_null_rb add primary key (a)")
	require.True(t, dbterror.ErrInvalidUseOfNull.Equal(err), "%v", err)
	require.Positive(t, rollbackSyncVer.Load())
	require.Equal(t, rollbackSyncVer.Load(), rollbackJobLastVer.Load())
	tk.MustExec("admin check table t_pk_null_rb")
	// PreventNullInsertFlag must be cleared so NULL inserts work again.
	tk.MustExec("insert into t_pk_null_rb values (null)")
}

func TestCheckConstraintMidRollbackErrorRetriesCleanly(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@global.tidb_enable_check_constraint = 1")
	t.Cleanup(func() { tk.MustExec("set @@global.tidb_enable_check_constraint = 0") })
	originalWait := ddl.GetWaitTimeWhenErrorOccurred()
	ddl.SetWaitTimeWhenErrorOccurred(10 * time.Millisecond)
	defer ddl.SetWaitTimeWhenErrorOccurred(originalWait)

	tk.MustExec("create table t_chk_rb (a int)")
	tk.MustExec("insert into t_chk_rb values (-1)")

	var injected, sawRestoredRollingback atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeUpdateSchemaVersion", func(job *model.Job, err *error) {
		if job.Type == model.ActionAddCheckConstraint && job.IsRollbackDone() && injected.CompareAndSwap(false, true) {
			*err = errors.New("mock mid-rollback update version failure")
		}
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRollbackStepForStepSavepoint", func(job *model.Job) {
		if job.Type == model.ActionAddCheckConstraint && injected.Load() {
			if job.IsRollingback() {
				sawRestoredRollingback.Store(true)
			}
		}
	})

	err := tk.ExecToErr("alter table t_chk_rb add constraint chk_pos check (a > 0)")
	require.ErrorContains(t, err, "mock mid-rollback update version failure")
	require.True(t, injected.Load())
	require.True(t, sawRestoredRollingback.Load())
	// The constraint must be fully removed by the retried rollback step.
	tk.MustExec("insert into t_chk_rb values (-2)")
	showCreate := tk.MustQuery("show create table t_chk_rb").Rows()[0][1].(string)
	require.NotContains(t, showCreate, "chk_pos")
}

func TestAddIndexPartitionedRetryPreservesRowCount(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("add-index always runs on DXF with ingest mode in nextgen")
	}
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@global.tidb_enable_dist_task = 0")
	tk.MustExec("set @@global.tidb_ddl_enable_fast_reorg = 0")
	t.Cleanup(func() {
		tk.MustExec("set @@global.tidb_ddl_enable_fast_reorg = 1")
		tk.MustExec("set @@global.tidb_enable_dist_task = 1")
	})
	originalWait := ddl.GetWaitTimeWhenErrorOccurred()
	ddl.SetWaitTimeWhenErrorOccurred(10 * time.Millisecond)
	defer ddl.SetWaitTimeWhenErrorOccurred(originalWait)

	tk.MustExec(`create table t_part_rc (a int primary key, b int)
		partition by range (a) (
			partition p0 values less than (10),
			partition p1 values less than (20)
		)`)
	tk.MustExec("insert into t_part_rc values (1, 1), (2, 2), (3, 3), (11, 11), (12, 12)")

	var (
		p0Checkpointed   atomic.Bool
		injected         atomic.Bool
		jobID            atomic.Int64
		restoredRowCount atomic.Int64
	)
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterUpdatePartitionReorgInfo", func(job *model.Job) {
		if job.Type == model.ActionAddIndex {
			jobID.Store(job.ID)
			p0Checkpointed.Store(true)
		}
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/mockSnapshotIterError", func(errP *error) {
		if errP == nil || *errP != nil || !p0Checkpointed.Load() {
			return
		}
		if injected.CompareAndSwap(false, true) {
			*errP = errors.New("mock retryable partition 2 error")
		}
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRollbackStepForStepSavepoint", func(job *model.Job) {
		if job.Type == model.ActionAddIndex && injected.Load() {
			restoredRowCount.CompareAndSwap(0, job.GetRowCount())
		}
	})

	tk.MustExec("alter table t_part_rc add index idx_b(b)")
	require.True(t, p0Checkpointed.Load())
	require.True(t, injected.Load())
	require.Equal(t, int64(3), restoredRowCount.Load())

	historyJob, err := ddl.GetHistoryJobByID(tk.Session(), jobID.Load())
	require.NoError(t, err)
	require.Equal(t, int64(5), historyJob.GetRowCount())
	tk.MustExec("admin check table t_part_rc")
}
