// Copyright 2022 PingCAP, Inc.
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
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/ddl/notifier"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/domain/affinity"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/domain/serverinfo"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/store/helper"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testenv"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/dbterror"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
)

const nextGenFlashbackSkip = "FLASHBACK CLUSTER is not supported in nextgen"

type flashbackTestStore struct{ helper.Storage }

func (flashbackTestStore) Name() string { return "TiKV" }

func TestFlashbackClusterRejectedInNextGen(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("FLASHBACK CLUSTER is supported in classic")
	}
	tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
	expected := variable.ErrNotSupportedInNextGen.FastGenByArgs(
		"FLASHBACK CLUSTER",
	)
	tk.MustGetErrMsg("flashback cluster to timestamp ''", expected.Error())
	tk.MustGetErrMsg("flashback cluster to tso 1", expected.Error())
	err := domain.GetDomain(tk.Session()).DDLExecutor().FlashbackCluster(
		tk.Session(), 1,
	)
	require.True(t, variable.ErrNotSupportedInNextGen.Equal(err), "%v", err)
	tk.MustQuery(
		"select job_id from mysql.tidb_ddl_job where type = ?",
		int(model.ActionFlashbackCluster),
	).Check(testkit.Rows())
	tk.MustQuery(
		"admin show ddl jobs 100 where job_type = 'flashback cluster'",
	).Check(testkit.Rows())
}

func TestFlashbackClusterRetryAfterSchemaVersionError(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip(nextGenFlashbackSkip)
	}
	if kerneltype.IsNextGen() {
		testenv.UpdateConfigForNextgen(t)
	}
	rawStore, err := mockstore.NewMockStore()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, rawStore.Close()) })
	store := flashbackTestStore{rawStore.(helper.Storage)}
	session.DisableStats4Test()
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/domain/afterDDLNotifierCreated", func(n *notifier.DDLNotifier) {
		n.RegisterHandler(notifier.TestHandlerID, func(_ context.Context, _ sessionctx.Context, event *notifier.SchemaChangeEvent) error {
			if event.GetType() == model.ActionFlashbackCluster {
				return notifier.ErrNotReadyRetryLater
			}
			return nil
		})
	})
	dom, err := session.BootstrapSession(store)
	require.NoError(t, err)
	t.Cleanup(dom.Close)
	tk := testkit.NewTestKit(t, store)
	observer := testkit.NewTestKit(t, store)
	originalWait := ddl.GetWaitTimeWhenErrorOccurred()
	ddl.SetWaitTimeWhenErrorOccurred(time.Millisecond)
	t.Cleanup(func() { ddl.SetWaitTimeWhenErrorOccurred(originalWait) })

	timeBeforeDrop, _, safePointSQL, resetGC := MockGC(tk)
	defer resetGC()
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))
	ts, err := store.GetOracle().GetTimestamp(context.Background(), &oracle.Option{})
	require.NoError(t, err)
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/injectSafeTS",
		fmt.Sprintf("return(%v)", oracle.GoTimeToTS(time.Now().Add(10*time.Second))))

	var jobID atomic.Int64
	var publications atomic.Int32
	var injected, checkedRetry atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type != model.ActionFlashbackCluster || job.SchemaState != model.StateWriteOnly {
			return
		}
		// Use the production finalization path with no ranges to send to TiKV.
		args, err := model.GetFlashbackClusterArgs(job)
		if assert.NoError(t, err) {
			args.FlashbackKeyRanges = nil
			job.FillArgs(args)
			_, err = job.Encode(true)
			assert.NoError(t, err)
		}
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterAsyncNotifyEvent", func(job *model.Job, err *error) {
		if job.Type == model.ActionFlashbackCluster && *err == nil {
			jobID.Store(job.ID)
			publications.Add(1)
		}
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeUpdateSchemaVersion", func(job *model.Job, err *error) {
		if job.Type == model.ActionFlashbackCluster && publications.Load() == 1 && injected.CompareAndSwap(false, true) {
			*err = fmt.Errorf("injected flashback schema version error")
		}
	})
	const eventSQL = "select cast(schema_change as char) from mysql.tidb_ddl_notifier where ddl_job_id = %?"
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeTransitOneJobStep", func(jobW *model.JobW) {
		job := jobW.Job
		if job.ID != jobID.Load() || !injected.Load() || !checkedRetry.CompareAndSwap(false, true) {
			return
		}
		assert.Equal(t, model.JobStateRunning, job.State)
		assert.Equal(t, model.StateWriteReorganization, job.SchemaState)
		rows, err := sqlexec.ExecSQL(ctx, observer.Session().GetSQLExecutor(), eventSQL, job.ID)
		if assert.NoError(t, err) {
			assert.Empty(t, rows, "the failed step must roll back its notification")
		}
	})

	tk.MustExec(fmt.Sprintf("flashback cluster to tso %d", ts))
	require.True(t, injected.Load())
	require.True(t, checkedRetry.Load())
	require.EqualValues(t, 2, publications.Load())
	rows, err := sqlexec.ExecSQL(ctx, observer.Session().GetSQLExecutor(), eventSQL, jobID.Load())
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Contains(t, rows[0].GetString(0), fmt.Sprintf(`"type":%d`, model.ActionFlashbackCluster))

	reader := meta.NewReader(store.GetSnapshot(kv.MaxVersion))
	ver, err := reader.GetSchemaVersion()
	require.NoError(t, err)
	diff, err := reader.GetSchemaDiff(ver)
	require.NoError(t, err)
	require.NotNil(t, diff)
	require.Equal(t, model.ActionFlashbackCluster, diff.Type)
	require.True(t, diff.RegenerateSchemaMap)
}

func TestFlashbackCloseAndResetPDSchedule(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip(nextGenFlashbackSkip)
	}
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	injectSafeTS := oracle.GoTimeToTS(time.Now().Add(10 * time.Second))
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockFlashbackTest", `return(true)`)
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/injectSafeTS",
		fmt.Sprintf("return(%v)", injectSafeTS))

	oldValue := map[string]any{
		"merge-schedule-limit": 1,
	}
	require.NoError(t, infosync.SetPDScheduleConfig(context.Background(), oldValue))

	timeBeforeDrop, _, safePointSQL, resetGC := MockGC(tk)
	defer resetGC()
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))

	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		assert.Equal(t, model.ActionFlashbackCluster, job.Type)
		if job.SchemaState == model.StateWriteReorganization {
			closeValue, err := infosync.GetPDScheduleConfig(context.Background())
			assert.NoError(t, err)
			assert.Equal(t, closeValue["merge-schedule-limit"], 0)
		}
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep", func(job *model.Job) {
		assert.Equal(t, model.ActionFlashbackCluster, job.Type)
		if job.SchemaState == model.StateWriteReorganization {
			// cancel flashback job
			job.State = model.JobStateCancelled
			job.Error = dbterror.ErrCancelledDDLJob
		}
	})

	time.Sleep(10 * time.Millisecond)
	ts, err := tk.Session().GetStore().GetOracle().GetTimestamp(context.Background(), &oracle.Option{})
	require.NoError(t, err)

	tk.MustGetErrCode(fmt.Sprintf("flashback cluster to timestamp '%s'", oracle.GetTimeFromTS(ts).Format(types.TimeFSPFormat)), errno.ErrCancelledDDLJob)
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep")
	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep")

	finishValue, err := infosync.GetPDScheduleConfig(context.Background())
	require.NoError(t, err)
	require.EqualValues(t, finishValue["merge-schedule-limit"], 1)
}

func TestAddDDLDuringFlashback(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip(nextGenFlashbackSkip)
	}
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int)")

	time.Sleep(10 * time.Millisecond)
	ts, err := tk.Session().GetStore().GetOracle().GetTimestamp(context.Background(), &oracle.Option{})
	require.NoError(t, err)

	injectSafeTS := oracle.GoTimeToTS(oracle.GetTimeFromTS(ts).Add(10 * time.Second))
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockFlashbackTest", `return(true)`))
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/injectSafeTS",
		fmt.Sprintf("return(%v)", injectSafeTS)))

	timeBeforeDrop, _, safePointSQL, resetGC := MockGC(tk)
	defer resetGC()
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))

	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		assert.Equal(t, model.ActionFlashbackCluster, job.Type)
		if job.SchemaState == model.StateWriteOnly {
			tk1 := testkit.NewTestKit(t, store)
			_, err := tk1.Exec("alter table test.t add column b int")
			assert.ErrorContains(t, err, "Can't add ddl job, have flashback cluster job")
		}
	})
	tk.MustExec(fmt.Sprintf("flashback cluster to timestamp '%s'", oracle.GetTimeFromTS(ts).Format(types.TimeFSPFormat)))

	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep")
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockFlashbackTest"))
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/injectSafeTS"))
}

func TestGlobalVariablesOnFlashback(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip(nextGenFlashbackSkip)
	}
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int)")

	time.Sleep(10 * time.Millisecond)
	ts, err := tk.Session().GetStore().GetOracle().GetTimestamp(context.Background(), &oracle.Option{})
	require.NoError(t, err)

	injectSafeTS := oracle.GoTimeToTS(oracle.GetTimeFromTS(ts).Add(10 * time.Second))
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockFlashbackTest", `return(true)`))
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/injectSafeTS",
		fmt.Sprintf("return(%v)", injectSafeTS)))

	timeBeforeDrop, _, safePointSQL, resetGC := MockGC(tk)
	defer resetGC()
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))

	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		assert.Equal(t, model.ActionFlashbackCluster, job.Type)
		if job.SchemaState == model.StateWriteReorganization {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			rs, err := tk.Exec("show variables like 'tidb_gc_enable'")
			assert.NoError(t, err)
			assert.Equal(t, tk.ResultSetToResult(rs, "").Rows()[0][1], vardef.Off)
			rs, err = tk.Exec("show variables like 'tidb_enable_auto_analyze'")
			assert.NoError(t, err)
			assert.Equal(t, tk.ResultSetToResult(rs, "").Rows()[0][1], vardef.Off)
			rs, err = tk.Exec("show variables like 'tidb_super_read_only'")
			assert.NoError(t, err)
			assert.Equal(t, tk.ResultSetToResult(rs, "").Rows()[0][1], vardef.On)
			rs, err = tk.Exec("show variables like 'tidb_ttl_job_enable'")
			assert.NoError(t, err)
			assert.Equal(t, tk.ResultSetToResult(rs, "").Rows()[0][1], vardef.Off)
		}
	})
	// first try with `tidb_gc_enable` = on and `tidb_super_read_only` = off and `tidb_ttl_job_enable` = on
	tk.MustExec("set global tidb_gc_enable = on")
	tk.MustExec("set global tidb_super_read_only = off")
	tk.MustExec("set global tidb_ttl_job_enable = on")

	tk.MustExec(fmt.Sprintf("flashback cluster to timestamp '%s'", oracle.GetTimeFromTS(ts).Format(types.TimeFSPFormat)))

	rs, err := tk.Exec("show variables like 'tidb_super_read_only'")
	require.NoError(t, err)
	require.Equal(t, tk.ResultSetToResult(rs, "").Rows()[0][1], vardef.Off)
	rs, err = tk.Exec("show variables like 'tidb_gc_enable'")
	require.NoError(t, err)
	require.Equal(t, tk.ResultSetToResult(rs, "").Rows()[0][1], vardef.On)
	rs, err = tk.Exec("show variables like 'tidb_ttl_job_enable'")
	require.NoError(t, err)
	require.Equal(t, tk.ResultSetToResult(rs, "").Rows()[0][1], vardef.Off)

	// second try with `tidb_gc_enable` = off and `tidb_super_read_only` = on and `tidb_ttl_job_enable` = off
	tk.MustExec("set global tidb_gc_enable = off")
	tk.MustExec("set global tidb_super_read_only = on")
	tk.MustExec("set global tidb_ttl_job_enable = off")

	ts, err = tk.Session().GetStore().GetOracle().GetTimestamp(context.Background(), &oracle.Option{})
	require.NoError(t, err)
	tk.MustExec(fmt.Sprintf("flashback cluster to timestamp '%s'", oracle.GetTimeFromTS(ts).Format(types.TimeFSPFormat)))
	rs, err = tk.Exec("show variables like 'tidb_super_read_only'")
	require.NoError(t, err)
	require.Equal(t, tk.ResultSetToResult(rs, "").Rows()[0][1], vardef.On)
	rs, err = tk.Exec("show variables like 'tidb_gc_enable'")
	require.NoError(t, err)
	require.Equal(t, tk.ResultSetToResult(rs, "").Rows()[0][1], vardef.Off)
	rs, err = tk.Exec("show variables like 'tidb_ttl_job_enable'")
	assert.NoError(t, err)
	assert.Equal(t, tk.ResultSetToResult(rs, "").Rows()[0][1], vardef.Off)

	testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep")
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockFlashbackTest"))
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/injectSafeTS"))
}

func TestCancelFlashbackCluster(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip(nextGenFlashbackSkip)
	}
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	time.Sleep(10 * time.Millisecond)
	ts, err := tk.Session().GetStore().GetOracle().GetTimestamp(context.Background(), &oracle.Option{})
	require.NoError(t, err)

	injectSafeTS := oracle.GoTimeToTS(oracle.GetTimeFromTS(ts).Add(10 * time.Second))
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockFlashbackTest", `return(true)`))
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/injectSafeTS",
		fmt.Sprintf("return(%v)", injectSafeTS)))

	timeBeforeDrop, _, safePointSQL, resetGC := MockGC(tk)
	defer resetGC()
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))

	// Try canceled on StateDeleteOnly, cancel success
	hook := newCancelJobHook(t, store, func(job *model.Job) bool {
		return job.SchemaState == model.StateDeleteOnly
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", hook.OnJobUpdated)
	tk.MustExec("set global tidb_ttl_job_enable = on")
	tk.MustGetErrCode(fmt.Sprintf("flashback cluster to timestamp '%s'", oracle.GetTimeFromTS(ts).Format(types.TimeFSPFormat)), errno.ErrCancelledDDLJob)
	hook.MustCancelDone(t)

	rs, err := tk.Exec("show variables like 'tidb_ttl_job_enable'")
	assert.NoError(t, err)
	assert.Equal(t, tk.ResultSetToResult(rs, "").Rows()[0][1], vardef.On)

	// Try canceled on StateWriteReorganization, cancel failed
	hook = newCancelJobHook(t, store, func(job *model.Job) bool {
		return job.SchemaState == model.StateWriteReorganization
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", hook.OnJobUpdated)
	tk.MustExec(fmt.Sprintf("flashback cluster to timestamp '%s'", oracle.GetTimeFromTS(ts).Format(types.TimeFSPFormat)))
	hook.MustCancelFailed(t)

	rs, err = tk.Exec("show variables like 'tidb_ttl_job_enable'")
	assert.NoError(t, err)
	assert.Equal(t, tk.ResultSetToResult(rs, "").Rows()[0][1], vardef.Off)

	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockFlashbackTest"))
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/injectSafeTS"))
}

func TestFlashbackClusterWithMaterializedViews(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip(nextGenFlashbackSkip)
	}
	const createLog = "create materialized view log on mv_guard.base (a)"
	const createMV = "create materialized view mv_guard.mv (a, cnt) as select a, count(*) from mv_guard.base group by a"
	const dropLog = "drop materialized view log on mv_guard.base"
	const dropMV = "drop materialized view mv_guard.mv"
	for _, tc := range []struct {
		name     string
		before   []string
		after    []string
		snapshot string
	}{
		{
			name:   "neither snapshot has materialized objects",
			before: []string{"create view mv_guard.mv as select a from mv_guard.base", "create table mv_guard.`$mlog$ordinary` (a int)"},
		},
		{
			name:     "current materialized view log without dependents",
			after:    []string{createLog},
			snapshot: "current state",
		},
		{
			name:     "current materialized views sharing a log",
			after:    []string{createLog, createMV, "create materialized view mv_guard.mv2 (a, cnt) as select a, count(*) from mv_guard.base group by a"},
			snapshot: "current state",
		},
		{
			name:     "target materialized view log dropped now",
			before:   []string{createLog},
			after:    []string{dropLog},
			snapshot: "target snapshot",
		},
		{
			name:     "target materialized view and log dropped now",
			before:   []string{createLog, createMV},
			after:    []string{dropMV, dropLog},
			snapshot: "target snapshot",
		},
		{
			name:     "target schema dropped now",
			before:   []string{createLog, createMV},
			after:    []string{"drop database mv_guard"},
			snapshot: "target snapshot",
		},
		{
			name:  "materialized objects only between snapshots",
			after: []string{createLog, createMV, dropMV, dropLog},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := testkit.CreateMockStore(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("set tidb_mview_enable=on")
			tk.MustExec("create database mv_guard")
			tk.MustExec("create table mv_guard.base (a int)")
			tk.MustExec("create table test.flashback_guard (a int)")
			tk.MustExec("insert into test.flashback_guard values (1)")
			for _, sql := range tc.before {
				tk.MustExec(sql)
			}

			timeBeforeDrop, _, safePointSQL, resetGC := MockGC(tk)
			defer resetGC()
			tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))
			// Historical DDL-job checks use the physical time of the target TSO.
			time.Sleep(10 * time.Millisecond)
			ts, err := store.GetOracle().GetTimestamp(context.Background(), &oracle.Option{})
			require.NoError(t, err)
			for _, sql := range tc.after {
				tk.MustExec(sql)
			}
			tk.MustExec("insert into test.flashback_guard values (2)")

			testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockFlashbackTest", `return(true)`)
			testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/injectSafeTS",
				fmt.Sprintf("return(%v)", oracle.GoTimeToTS(time.Now().Add(10*time.Second))))
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
				if job.Type == model.ActionFlashbackCluster && tc.snapshot != "" {
					assert.NotEqual(t, model.StateWriteOnly, job.SchemaState, "must reject before preparing flashback regions")
					assert.NotEqual(t, model.StateWriteReorganization, job.SchemaState, "must reject before restoring data")
				}
			})
			sql := fmt.Sprintf("flashback cluster to tso %d", ts)
			if tc.snapshot == "" {
				tk.MustExec(sql)
				return
			}
			err = tk.ExecToErr(sql)
			require.ErrorContains(t, err, "materialized view")
			require.ErrorContains(t, err, "(ID: ")
			require.ErrorContains(t, err, tc.snapshot)
			if tc.snapshot == "target snapshot" {
				require.ErrorContains(t, err, fmt.Sprintf("TSO %d", ts))
			}
			tk.MustQuery("select * from test.flashback_guard order by a").Check(testkit.Rows("1", "2"))
			tk.MustExec("insert into test.flashback_guard values (3)")
		})
	}
}

func TestFlashbackTableMaterializedViews(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set tidb_mview_enable=on")
	tk.MustExec("use test")
	timeBeforeDrop, _, safePointSQL, resetGC := MockGC(tk)
	defer resetGC()
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))
	tk.MustExec("create table base (a int not null)")
	tk.MustExec("insert into base values (1)")
	// Older ordinary tables must not be recovered past a newer MV/MLog drop.
	for _, name := range []string{"mv", "$mlog$base"} {
		tk.MustExec(fmt.Sprintf("create table `%s` (a int)", name))
		tk.MustExec(fmt.Sprintf("insert into `%s` values (10)", name))
		tk.MustExec(fmt.Sprintf("drop table `%s`", name))
	}
	tk.MustExec("create materialized view log on base (a)")
	tk.MustExec("create materialized view mv (a, cnt) as select a, count(*) from base group by a")

	checkUnsupported := func(name, objectType string) {
		t.Helper()
		for _, suffix := range []string{"", " to restored"} {
			tk.MustGetErrMsg(fmt.Sprintf("flashback table `%s`%s", name, suffix),
				"[ddl:8200]Unsupported FLASHBACK TABLE on "+objectType)
		}
	}
	checkUnsupported("mv", "materialized view table")
	checkUnsupported("$mlog$base", "materialized view log table")

	mv, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv"))
	require.NoError(t, err)
	shadow := mv.Meta().Clone()
	shadow.ID = 0
	shadow.Name = ast.NewCIStr("mv_shadow")
	shadow.MaterializedView = nil
	shadow.MaterializedViewBase = nil
	shadow.MaterializedViewShadow = &model.MaterializedViewShadowInfo{SourceMViewID: mv.Meta().ID}
	schema, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)
	require.NoError(t, dom.DDLExecutor().CreateMaterializedViewShadowTable(tk.Session(), schema.ID, schema.Name, shadow))
	checkUnsupported("mv_shadow", "materialized view shadow table")
	require.NoError(t, dom.DDLExecutor().DropMaterializedViewShadowTable(tk.Session(), ast.NewCIStr("test"), shadow.Name))
	checkUnsupported("mv_shadow", "materialized view shadow table")

	tk.MustExec("drop materialized view mv")
	checkUnsupported("mv", "materialized view table")
	tk.MustExec("drop materialized view log on base")
	checkUnsupported("$mlog$base", "materialized view log table")
	tk.MustQuery("show tables").Check(testkit.Rows("base"))

	// A newer ordinary table must still take precedence over older MV history.
	for _, name := range []string{"mv", "$mlog$base", "mv_shadow"} {
		tk.MustExec(fmt.Sprintf("create table `%s` (a int)", name))
		tk.MustExec(fmt.Sprintf("insert into `%s` values (20)", name))
		tk.MustExec(fmt.Sprintf("drop table `%s`", name))
		tk.MustExec(fmt.Sprintf("flashback table `%s` to restored", name))
		tk.MustQuery("select * from restored").Check(testkit.Rows("20"))
		tk.MustExec("drop table restored")
	}
}

func TestFlashbackClusterWithMaskingPolicyID(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip(nextGenFlashbackSkip)
	}
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(c varchar(20))")
	tk.MustExec("create database flashback_policy_db")

	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockFlashbackTest", `return(true)`)
	timeBeforeDrop, _, safePointSQL, resetGC := MockGC(tk)
	defer resetGC()
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))

	schemaID := func(name string) int64 {
		db, ok := domain.GetDomain(tk.Session()).InfoSchema().SchemaByName(ast.NewCIStr(name))
		require.True(t, ok)
		return db.ID
	}
	// Policy IDs come from the AUTO_INCREMENT of mysql.tidb_masking_policy,
	// so they can equal the ID of any database.
	setNextPolicyID := func(id int64) {
		tk.MustExec(fmt.Sprintf("alter table mysql.tidb_masking_policy force auto_increment = %d", id))
	}
	createPolicyWithID := func(id int64) {
		tk.MustExec("create masking policy p on t(c) as mask_full(c)")
		tk.MustQuery("select policy_id from mysql.tidb_masking_policy").Check(testkit.Rows(fmt.Sprint(id)))
	}
	// flashback runs ddl and then flashes back to the timestamp before it.
	flashback := func(ddl func()) error {
		time.Sleep(10 * time.Millisecond)
		ts, err := store.GetOracle().GetTimestamp(context.Background(), &oracle.Option{})
		require.NoError(t, err)
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/injectSafeTS",
			fmt.Sprintf("return(%v)", oracle.GoTimeToTS(oracle.GetTimeFromTS(ts).Add(10*time.Second))))
		ddl()
		return tk.ExecToErr(fmt.Sprintf("flashback cluster to timestamp '%s'", oracle.GetTimeFromTS(ts).Format(types.TimeFSPFormat)))
	}

	mysqlID := schemaID("mysql")
	setNextPolicyID(mysqlID)
	require.NoError(t, flashback(func() { createPolicyWithID(mysqlID) }))
	require.NoError(t, flashback(func() { tk.MustExec("alter table t modify masking policy p set expression = mask_null(c)") }))
	require.NoError(t, flashback(func() { tk.MustExec("alter table t disable masking policy p") }))
	require.NoError(t, flashback(func() { tk.MustExec("alter table t drop masking policy p") }))

	// A policy ID that equals the ID of a user database is not special either.
	userDBID := schemaID("flashback_policy_db")
	setNextPolicyID(userDBID)
	require.NoError(t, flashback(func() { createPolicyWithID(userDBID) }))

	// DDL on a system schema is still rejected, including a policy change on
	// a table that was renamed into a system schema.
	err := flashback(func() { tk.MustExec("create table mysql.flashback_policy_sys(a int)") })
	require.ErrorContains(t, err, "Detected modified system table")
	tk.MustExec("rename table t to mysql.flashback_policy_t")
	err = flashback(func() { tk.MustExec("alter table mysql.flashback_policy_t drop masking policy p") })
	require.ErrorContains(t, err, "Detected modified system table")
}

func TestFlashbackClusterWithAffinityTableGroups(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip(nextGenFlashbackSkip)
	}
	t.Cleanup(serverinfo.SetAffinityTableGroupCapabilityForTest())
	store := testkit.CreateMockStore(t)
	affinity.InitManager(nil)
	t.Cleanup(func() { vardef.EnableAffinityTableGroup.Store(false) })
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set global tidb_enable_affinity_table_group = on")
	tk.MustExec("create affinity table group g partitions 2 member_slots = 2")

	timeBeforeDrop, _, safePointSQL, resetGC := MockGC(tk)
	defer resetGC()
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockFlashbackTest", `return(true)`)
	schemaVersion := func() int64 {
		ver, err := meta.NewReader(store.GetSnapshot(kv.MaxVersion)).GetSchemaVersion()
		require.NoError(t, err)
		return ver
	}
	flashbackAfter := func(dropDiffs bool, sqls ...string) error {
		time.Sleep(10 * time.Millisecond)
		ts, err := store.GetOracle().GetTimestamp(context.Background(), &oracle.Option{})
		require.NoError(t, err)
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/injectSafeTS",
			fmt.Sprintf("return(%v)", oracle.GoTimeToTS(oracle.GetTimeFromTS(ts).Add(10*time.Second))))
		before := schemaVersion()
		for _, sql := range sqls {
			tk.MustExec(sql)
		}
		if dropDiffs {
			require.NoError(t, kv.RunInNewTxn(kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL), store, true,
				func(_ context.Context, txn kv.Transaction) error {
					for ver := before + 1; ver <= schemaVersion(); ver++ {
						if err := txn.Delete(meta.NewMutator(txn).EncodeSchemaDiffKey(ver)); err != nil {
							return err
						}
					}
					return nil
				}))
		}
		return tk.ExecToErr(fmt.Sprintf("flashback cluster to timestamp '%s'", oracle.GetTimeFromTS(ts).Format(types.TimeFSPFormat)))
	}

	// Existing groups do not block flashback if they are unchanged.
	require.NoError(t, flashbackAfter(false, "create table t (a int)"))

	const createSQL, dropSQL = "create affinity table group g2 partitions 1 member_slots = 1", "drop affinity table group g2"
	require.ErrorContains(t, flashbackAfter(false, createSQL), "create affinity table group")
	require.ErrorContains(t, flashbackAfter(false, dropSQL), "drop affinity table group")
	// Without schema diffs, comparing the groups at both endpoints finds the changes.
	require.ErrorContains(t, flashbackAfter(true, createSQL), "Detected affinity table group changes")
	require.ErrorContains(t, flashbackAfter(true, dropSQL), "Detected affinity table group changes")
}

func TestFlashbackClusterWithAffinityChanges(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip(nextGenFlashbackSkip)
	}
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	cli := &truncateAffinityPDClient{manager: affinity.NewMockManager()}
	affinity.InitManager(cli)
	t.Cleanup(func() { affinity.InitManager(nil) })
	tk.MustExec("use test")
	tk.MustExec("create table t(a int) affinity = 'table'")
	tk.MustExec("create table tp(a int) affinity = 'partition' partition by hash(a) partitions 2")
	tk.MustExec("create table t_plain(a int)")

	timeBeforeDrop, _, safePointSQL, resetGC := MockGC(tk)
	defer resetGC()
	tk.MustExec(fmt.Sprintf(safePointSQL, timeBeforeDrop))
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockFlashbackTest", `return(true)`)

	flashbackAfterFn := func(fn func()) error {
		time.Sleep(10 * time.Millisecond)
		ts, err := tk.Session().GetStore().GetOracle().GetTimestamp(context.Background(), &oracle.Option{})
		require.NoError(t, err)
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/injectSafeTS",
			fmt.Sprintf("return(%v)", oracle.GoTimeToTS(oracle.GetTimeFromTS(ts).Add(10*time.Second))))
		fn()
		return tk.ExecToErr(fmt.Sprintf("flashback cluster to timestamp '%s'", oracle.GetTimeFromTS(ts).Format(types.TimeFSPFormat)))
	}
	flashbackAfter := func(ddls ...string) error {
		return flashbackAfterFn(func() {
			for _, ddl := range ddls {
				tk.MustExec(ddl)
			}
		})
	}
	tableGroupID := func(name string) string {
		id := tk.MustQuery("select tidb_table_id from information_schema.tables where table_schema='test' and table_name=?", name).Rows()[0][0].(string)
		tid, err := strconv.ParseInt(id, 10, 64)
		require.NoError(t, err)
		return ddl.GetTableAffinityGroupID(store.GetCodec(), tid)
	}
	const errMsg = "Detected affinity changes of table"

	// When no DDL ran since the flashback point, skip affinity metadata and PD checks.
	cli.failAffinityAPI.Store(true)
	require.NoError(t, flashbackAfter("insert into t values (1)"))
	cli.failAffinityAPI.Store(false)
	require.Zero(t, cli.getCalls.Load())
	require.Zero(t, cli.getPrefixCalls.Load())

	// DDL that creates or replaces affinity groups.
	require.ErrorContains(t, flashbackAfter("create table t1(a int) affinity = 'table'"), errMsg)
	// Rejecting flashback on affinity mismatch must restore cluster sysvars.
	tk.MustQuery("select @@global.tidb_super_read_only").Check(testkit.Rows("0"))
	tk.MustQuery("select variable_value from mysql.tidb where variable_name = 'tikv_gc_enable'").Check(testkit.Rows("true"))
	require.ErrorContains(t, flashbackAfter("alter table t_plain affinity = 'table'"), errMsg)
	require.ErrorContains(t, flashbackAfter("alter table tp truncate partition p0"), errMsg)
	require.ErrorContains(t, flashbackAfter("truncate table t"), errMsg)

	// A table that existed at the flashback point and was only dropped keeps its
	// group in PD until GC, and the pending cleanup is rolled back with it.
	// Transient PD 503 responses during verification are retried.
	cli.fail503Reads.Store(2)
	require.NoError(t, flashbackAfter("drop table t1"))
	require.Zero(t, cli.fail503Reads.Load())

	// ALTER TABLE ... AFFINITY = '' deletes groups from PD immediately without
	// mysql.gc_delete_range: removing affinity that existed at the flashback
	// point must reject, whereas enabling and clearing affinity after the
	// flashback point leaves no PD group behind.
	require.ErrorContains(t, flashbackAfter("alter table t_plain affinity = ''"), "Detected affinity changes of table test.t_plain")
	require.NoError(t, flashbackAfter(
		"create table t_toggle(a int) affinity = 'table'",
		"alter table t_toggle affinity = ''",
		"drop table t_toggle",
	))

	// A table created and dropped again leaves a group in PD, and flashback would
	// roll back the only record that cleans it up.
	require.ErrorContains(t, flashbackAfter("create table t3(a int) affinity = 'table'", "drop table t3"),
		"still waiting for cleanup")
	// A group that cannot be read must not count as absent.
	cli.unsupportedAffinityAPI.Store(true)
	require.ErrorContains(t, flashbackAfter("create table t3b(a int) affinity = 'table'", "drop table t3b"),
		"cannot verify affinity groups in PD")
	cli.unsupportedAffinityAPI.Store(false)

	// DROP DATABASE of a database with affinity tables enumerates the groups
	// through PD, rejecting both orphaned groups and unreadable PD states.
	tk.MustExec("create database db_aff")
	require.ErrorContains(t, flashbackAfter("create table db_aff.x(a int) affinity = 'table'", "drop database db_aff"),
		"still waiting for cleanup")
	tk.MustExec("create database db_aff_404")
	cli.unsupportedAffinityAPI.Store(true)
	require.ErrorContains(t, flashbackAfter("create table db_aff_404.x(a int) affinity = 'table'", "drop database db_aff_404"),
		"cannot verify affinity groups in PD")
	cli.unsupportedAffinityAPI.Store(false)

	// If ALTER TABLE ... AFFINITY = '' failed its best-effort PD delete and a
	// subsequent DROP DATABASE still records HasAffinityTables = true because of
	// another affinity table, delete-range GC would clean up the leftover group
	// via AllDroppedTableIDs (including partitions dropped after clearing
	// affinity). Flashback must reject while rolling back gc_delete_range would
	// lose that cleanup entry.
	tk.MustExec("create database db_leftover")
	tk.MustExec("create table db_leftover.t1(a int) affinity = 'table'")
	time.Sleep(10 * time.Millisecond)
	leftoverTS, err := store.GetOracle().GetTimestamp(context.Background(), &oracle.Option{})
	require.NoError(t, err)
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/injectSafeTS",
		fmt.Sprintf("return(%v)", oracle.GoTimeToTS(oracle.GetTimeFromTS(leftoverTS).Add(10*time.Second))))
	tk.MustExec("create table db_leftover.t2(a int) affinity = 'table'")
	t2IDStr := tk.MustQuery("select tidb_table_id from information_schema.tables where table_schema='db_leftover' and table_name='t2'").Rows()[0][0].(string)
	t2ID, err := strconv.ParseInt(t2IDStr, 10, 64)
	require.NoError(t, err)
	t2Group := ddl.GetTableAffinityGroupID(store.GetCodec(), t2ID)
	cli.failDelete.Store(true)
	tk.MustExec("alter table db_leftover.t2 affinity = ''")
	cli.failDelete.Store(false)
	tk.MustExec("drop database db_leftover")
	leftoverFlashbackSQL := fmt.Sprintf("flashback cluster to timestamp '%s'", oracle.GetTimeFromTS(leftoverTS).Format(types.TimeFSPFormat))
	leftoverErr := tk.ExecToErr(leftoverFlashbackSQL)
	require.ErrorContains(t, leftoverErr, fmt.Sprintf("Detected affinity group %s dropped during", t2Group))
	require.ErrorContains(t, leftoverErr, "still waiting for cleanup")
	require.NoError(t, affinity.DeleteGroups(context.Background(), []string{t2Group}))
	require.NoError(t, tk.ExecToErr(leftoverFlashbackSQL))

	tk.MustExec("create database db_leftover_part")
	tk.MustExec("create table db_leftover_part.t1(a int) affinity = 'table'")
	time.Sleep(10 * time.Millisecond)
	leftoverPartTS, err := store.GetOracle().GetTimestamp(context.Background(), &oracle.Option{})
	require.NoError(t, err)
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/injectSafeTS",
		fmt.Sprintf("return(%v)", oracle.GoTimeToTS(oracle.GetTimeFromTS(leftoverPartTS).Add(10*time.Second))))
	tk.MustExec("create table db_leftover_part.tp(a int) affinity = 'partition' partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)")
	tpTbl, err := domain.GetDomain(tk.Session()).InfoSchema().TableByName(context.Background(), ast.NewCIStr("db_leftover_part"), ast.NewCIStr("tp"))
	require.NoError(t, err)
	tpMeta := tpTbl.Meta()
	p0Group := ddl.GetPartitionAffinityGroupID(store.GetCodec(), tpMeta.ID, tpMeta.Partition.Definitions[0].ID)
	p1Group := ddl.GetPartitionAffinityGroupID(store.GetCodec(), tpMeta.ID, tpMeta.Partition.Definitions[1].ID)
	cli.failDelete.Store(true)
	tk.MustExec("alter table db_leftover_part.tp affinity = ''")
	cli.failDelete.Store(false)
	require.NoError(t, affinity.DeleteGroups(context.Background(), []string{p1Group}))
	tk.MustExec("alter table db_leftover_part.tp drop partition p0")
	tk.MustExec("drop database db_leftover_part")
	leftoverPartFlashbackSQL := fmt.Sprintf("flashback cluster to timestamp '%s'", oracle.GetTimeFromTS(leftoverPartTS).Format(types.TimeFSPFormat))
	leftoverPartErr := tk.ExecToErr(leftoverPartFlashbackSQL)
	require.ErrorContains(t, leftoverPartErr, fmt.Sprintf("Detected affinity group %s dropped during", p0Group))
	require.ErrorContains(t, leftoverPartErr, "still waiting for cleanup")
	require.NoError(t, affinity.DeleteGroups(context.Background(), []string{p0Group}))
	require.NoError(t, tk.ExecToErr(leftoverPartFlashbackSQL))

	// The cleanup entry of a table dropped before the flashback point stays, so
	// the flashback does not need PD, and neither does DROP DATABASE of a
	// database without affinity tables.
	tk.MustExec("create table t6(a int) affinity = 'table'")
	tk.MustExec("drop table t6")
	tk.MustExec("create database db_old")
	tk.MustExec("create table db_old.z(a int) affinity = 'table'")
	tk.MustExec("drop database db_old")
	tk.MustExec("create database db_plain")
	tk.MustExec("create table db_plain.y(a int)")
	cli.failAffinityAPI.Store(true)
	require.NoError(t, flashbackAfter("drop database db_plain"))
	cli.failAffinityAPI.Store(false)

	rewriteLatestDropSchemaAsLegacy := func(ver model.JobVersion) {
		jobIDStr := tk.MustQuery("admin show ddl jobs 1 where job_type='drop schema'").Rows()[0][0].(string)
		jobID, err := strconv.ParseInt(jobIDStr, 10, 64)
		require.NoError(t, err)
		err = kv.RunInNewTxn(kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL), store, true, func(_ context.Context, txn kv.Transaction) error {
			m := meta.NewMutator(txn)
			job, err := m.GetHistoryDDLJob(jobID)
			if err != nil {
				return err
			}
			require.NotNil(t, job)
			args, err := model.GetFinishedDropSchemaArgs(job)
			if err != nil {
				return err
			}
			job.Version = ver
			job.FillFinishedArgs(&model.DropSchemaArgs{
				AllDroppedTableIDs: args.AllDroppedTableIDs,
				HasAffinityTables:  nil,
			})
			return m.AddHistoryDDLJob(job, true)
		})
		require.NoError(t, err)
	}
	for i, ver := range []model.JobVersion{model.JobVersion1, model.JobVersion2} {
		// A genuinely plain legacy DROP DATABASE (HasAffinityTables == nil)
		// probes PD once by prefix to check for earlier failed-delete leftovers,
		// treats an older PD's unsupported affinity endpoint (404) as empty, and
		// still fails closed on transient/timeout PD errors.
		dbName := fmt.Sprintf("db_legacy_plain_%d", i)
		tk.MustExec("create database " + dbName)
		tk.MustExec("create table " + dbName + ".y(a int)")
		time.Sleep(10 * time.Millisecond)
		plainTS, err := store.GetOracle().GetTimestamp(context.Background(), &oracle.Option{})
		require.NoError(t, err)
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/injectSafeTS",
			fmt.Sprintf("return(%v)", oracle.GoTimeToTS(oracle.GetTimeFromTS(plainTS).Add(10*time.Second))))
		tk.MustExec("drop database " + dbName)
		rewriteLatestDropSchemaAsLegacy(ver)
		plainSQL := fmt.Sprintf("flashback cluster to timestamp '%s'", oracle.GetTimeFromTS(plainTS).Format(types.TimeFSPFormat))

		getBefore := cli.getCalls.Load()
		prefixBefore := cli.getPrefixCalls.Load()
		cli.unsupportedAffinityAPI.Store(true)
		require.NoError(t, tk.ExecToErr(plainSQL))
		cli.unsupportedAffinityAPI.Store(false)
		require.Equal(t, getBefore, cli.getCalls.Load())
		require.Equal(t, prefixBefore+1, cli.getPrefixCalls.Load())

		cli.failAffinityAPI.Store(true)
		require.ErrorContains(t, tk.ExecToErr(plainSQL), "cannot verify affinity groups in PD")
		cli.failAffinityAPI.Store(false)

		// When a plain legacy DROP DATABASE coexists with a retired affinity
		// table on an older PD (404), flashback must still fail closed after a
		// single prefix request without issuing a second ID-based PD call.
		coexistDB := fmt.Sprintf("db_legacy_plain_coexist_%d", i)
		coexistTbl := fmt.Sprintf("t_legacy_coexist_%d", i)
		tk.MustExec("create database " + coexistDB)
		tk.MustExec("create table " + coexistDB + ".y(a int)")
		tk.MustExec("create table test." + coexistTbl + "(a int) affinity = 'table'")
		getBefore = cli.getCalls.Load()
		prefixBefore = cli.getPrefixCalls.Load()
		cli.unsupportedAffinityAPI.Store(true)
		err = flashbackAfterFn(func() {
			tk.MustExec("drop database " + coexistDB)
			rewriteLatestDropSchemaAsLegacy(ver)
			tk.MustExec("drop table test." + coexistTbl)
		})
		cli.unsupportedAffinityAPI.Store(false)
		require.ErrorContains(t, err, "cannot verify affinity groups in PD")
		require.Equal(t, getBefore, cli.getCalls.Load())
		require.Equal(t, prefixBefore+1, cli.getPrefixCalls.Load())

		// A legacy DROP DATABASE whose pre-drop metadata still had an affinity
		// table rejects both an existing PD group and an unsupported PD (404).
		affDB := fmt.Sprintf("db_legacy_aff_%d", i)
		tk.MustExec("create database " + affDB)
		time.Sleep(10 * time.Millisecond)
		affTS, err := store.GetOracle().GetTimestamp(context.Background(), &oracle.Option{})
		require.NoError(t, err)
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/injectSafeTS",
			fmt.Sprintf("return(%v)", oracle.GoTimeToTS(oracle.GetTimeFromTS(affTS).Add(10*time.Second))))
		tk.MustExec("create table " + affDB + ".x(a int) affinity = 'table'")
		tk.MustExec("drop database " + affDB)
		rewriteLatestDropSchemaAsLegacy(ver)
		affSQL := fmt.Sprintf("flashback cluster to timestamp '%s'", oracle.GetTimeFromTS(affTS).Format(types.TimeFSPFormat))
		require.ErrorContains(t, tk.ExecToErr(affSQL), "still waiting for cleanup")
		cli.unsupportedAffinityAPI.Store(true)
		require.ErrorContains(t, tk.ExecToErr(affSQL), "cannot verify affinity groups in PD")
		cli.unsupportedAffinityAPI.Store(false)

		// A legacy DROP DATABASE (HasAffinityTables == nil) without any remaining
		// affinity table must still catch a leftover PD group whose post-commit
		// delete failed after clearing affinity, whether that clear occurred
		// after or before flashbackTS.
		for _, preRestore := range []bool{false, true} {
			suffix := "post"
			if preRestore {
				suffix = "pre"
			}
			leftoverLegacyDB := fmt.Sprintf("db_legacy_leftover_%s_%d", suffix, i)
			tk.MustExec("create database " + leftoverLegacyDB)
			var legacyLeftoverTS uint64
			if !preRestore {
				time.Sleep(10 * time.Millisecond)
				legacyLeftoverTS, err = store.GetOracle().GetTimestamp(context.Background(), &oracle.Option{})
				require.NoError(t, err)
			}
			tk.MustExec("create table " + leftoverLegacyDB + ".t(a int) affinity = 'table'")
			ltIDStr := tk.MustQuery("select tidb_table_id from information_schema.tables where table_schema=? and table_name='t'", leftoverLegacyDB).Rows()[0][0].(string)
			ltID, err := strconv.ParseInt(ltIDStr, 10, 64)
			require.NoError(t, err)
			ltGroup := ddl.GetTableAffinityGroupID(store.GetCodec(), ltID)
			cli.failDelete.Store(true)
			tk.MustExec("alter table " + leftoverLegacyDB + ".t affinity = ''")
			cli.failDelete.Store(false)
			if preRestore {
				time.Sleep(10 * time.Millisecond)
				legacyLeftoverTS, err = store.GetOracle().GetTimestamp(context.Background(), &oracle.Option{})
				require.NoError(t, err)
			}
			testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/injectSafeTS",
				fmt.Sprintf("return(%v)", oracle.GoTimeToTS(oracle.GetTimeFromTS(legacyLeftoverTS).Add(10*time.Second))))
			tk.MustExec("drop database " + leftoverLegacyDB)
			rewriteLatestDropSchemaAsLegacy(ver)
			legacyLeftoverSQL := fmt.Sprintf("flashback cluster to timestamp '%s'", oracle.GetTimeFromTS(legacyLeftoverTS).Format(types.TimeFSPFormat))
			legacyLeftoverErr := tk.ExecToErr(legacyLeftoverSQL)
			require.ErrorContains(t, legacyLeftoverErr, fmt.Sprintf("Detected affinity group %s dropped during", ltGroup))
			require.ErrorContains(t, legacyLeftoverErr, "still waiting for cleanup")
			require.NoError(t, affinity.DeleteGroups(context.Background(), []string{ltGroup}))
			require.NoError(t, tk.ExecToErr(legacyLeftoverSQL))

			leftoverLegacyPartDB := fmt.Sprintf("db_legacy_leftover_part_%s_%d", suffix, i)
			tk.MustExec("create database " + leftoverLegacyPartDB)
			var legacyPartTS uint64
			if !preRestore {
				time.Sleep(10 * time.Millisecond)
				legacyPartTS, err = store.GetOracle().GetTimestamp(context.Background(), &oracle.Option{})
				require.NoError(t, err)
			}
			tk.MustExec("create table " + leftoverLegacyPartDB + ".tp(a int) affinity = 'partition' partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)")
			ltpTbl, err := domain.GetDomain(tk.Session()).InfoSchema().TableByName(context.Background(), ast.NewCIStr(leftoverLegacyPartDB), ast.NewCIStr("tp"))
			require.NoError(t, err)
			ltpMeta := ltpTbl.Meta()
			lp0Group := ddl.GetPartitionAffinityGroupID(store.GetCodec(), ltpMeta.ID, ltpMeta.Partition.Definitions[0].ID)
			lp1Group := ddl.GetPartitionAffinityGroupID(store.GetCodec(), ltpMeta.ID, ltpMeta.Partition.Definitions[1].ID)
			cli.failDelete.Store(true)
			tk.MustExec("alter table " + leftoverLegacyPartDB + ".tp affinity = ''")
			cli.failDelete.Store(false)
			require.NoError(t, affinity.DeleteGroups(context.Background(), []string{lp1Group}))
			tk.MustExec("alter table " + leftoverLegacyPartDB + ".tp drop partition p0")
			if preRestore {
				time.Sleep(10 * time.Millisecond)
				legacyPartTS, err = store.GetOracle().GetTimestamp(context.Background(), &oracle.Option{})
				require.NoError(t, err)
			}
			testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/injectSafeTS",
				fmt.Sprintf("return(%v)", oracle.GoTimeToTS(oracle.GetTimeFromTS(legacyPartTS).Add(10*time.Second))))
			tk.MustExec("drop database " + leftoverLegacyPartDB)
			rewriteLatestDropSchemaAsLegacy(ver)
			legacyPartSQL := fmt.Sprintf("flashback cluster to timestamp '%s'", oracle.GetTimeFromTS(legacyPartTS).Format(types.TimeFSPFormat))
			legacyPartErr := tk.ExecToErr(legacyPartSQL)
			require.ErrorContains(t, legacyPartErr, fmt.Sprintf("Detected affinity group %s dropped during", lp0Group))
			require.ErrorContains(t, legacyPartErr, "still waiting for cleanup")
			require.NoError(t, affinity.DeleteGroups(context.Background(), []string{lp0Group}))
			require.NoError(t, tk.ExecToErr(legacyPartSQL))
		}
	}

	// An earlier TRUNCATE PARTITION keeps its cleanup entry for the old
	// partition group in jobsBefore (marking it covered), while a later DROP
	// DATABASE queries PD once by prefix and reuses that snapshot for retired
	// checks without a second ID-based request.
	tk.MustExec("create database db_part")
	tk.MustExec("create table db_part.p(a int) affinity = 'partition' partition by hash(a) partitions 2")
	tk.MustExec("alter table db_part.p truncate partition p0")
	getBefore := cli.getCalls.Load()
	prefixBefore := cli.getPrefixCalls.Load()
	require.NoError(t, flashbackAfter("drop database db_part"))
	require.Equal(t, getBefore, cli.getCalls.Load())
	require.Equal(t, prefixBefore+1, cli.getPrefixCalls.Load())

	// Recycle-bin interactions across flashbackTS:
	// 1. Recovering a dropped affinity table without re-dropping leaves an
	//    active group in now \ before and is rejected, whereas recovering and
	//    re-dropping while its PD group still exists restores the original
	//    cleanup entry and remains safe.
	tk.MustExec("create table t_re_drop(a int) affinity = 'table'")
	tk.MustExec("drop table t_re_drop")
	require.ErrorContains(t, flashbackAfter("flashback table t_re_drop"),
		"Detected affinity changes of table test.t_re_drop")
	tk.MustExec("drop table t_re_drop")
	require.NoError(t, flashbackAfter("flashback table t_re_drop", "drop table t_re_drop"))
	// 2. Recovering a recycle-bin table or database and stripping its affinity
	//    deletes the PD group that post-flashback recovery would expect.
	tk.MustExec("create table t_rec_strip(a int) affinity = 'table'")
	tk.MustExec("drop table t_rec_strip")
	require.ErrorContains(t, flashbackAfter("flashback table t_rec_strip", "alter table t_rec_strip affinity = ''"),
		"Detected affinity changes of table test.t_rec_strip")
	tk.MustExec("create database db_rec_strip")
	tk.MustExec("create table db_rec_strip.t_aff(a int) affinity = 'table'")
	tk.MustExec("drop database db_rec_strip")
	require.ErrorContains(t, flashbackAfter("flashback database db_rec_strip", "alter table db_rec_strip.t_aff affinity = ''"),
		"Detected affinity changes of table db_rec_strip.t_aff")
	tk.MustExec("create table t_trunc_rec(a int) affinity = 'table'")
	tk.MustExec("truncate table t_trunc_rec")
	truncJobID := tk.MustQuery("admin show ddl jobs 1 where table_name='t_trunc_rec' and job_type='truncate table'").Rows()[0][0].(string)
	require.ErrorContains(t, flashbackAfter(
		"rename table t_trunc_rec to t_trunc_rec_cur",
		"recover table by job "+truncJobID,
		"alter table t_trunc_rec affinity = ''",
	), "Detected affinity changes of table test.t_trunc_rec")
	// 3. Recovering a dropped database that already had a leftover PD group
	//    (table-level or dropped partition) from a failed affinity-clear delete
	//    and re-dropping it without changing affinity (including truncating a
	//    plain partition on the recovered table) still restores the original
	//    DROP DATABASE cleanup entry covering that leftover group.
	tk.MustExec("create database db_rec_leftover")
	tk.MustExec("create table db_rec_leftover.t_aff(a int) affinity = 'table'")
	tk.MustExec("create table db_rec_leftover.t_leftover(a int) affinity = 'table'")
	tk.MustExec("create table db_rec_leftover.tp_leftover(a int) affinity = 'partition' partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)")
	recTLeftover, err := domain.GetDomain(tk.Session()).InfoSchema().TableByName(context.Background(), ast.NewCIStr("db_rec_leftover"), ast.NewCIStr("t_leftover"))
	require.NoError(t, err)
	recTLeftoverGroup := ddl.GetTableAffinityGroupID(store.GetCodec(), recTLeftover.Meta().ID)
	recTP, err := domain.GetDomain(tk.Session()).InfoSchema().TableByName(context.Background(), ast.NewCIStr("db_rec_leftover"), ast.NewCIStr("tp_leftover"))
	require.NoError(t, err)
	recTPMeta := recTP.Meta()
	recP0Group := ddl.GetPartitionAffinityGroupID(store.GetCodec(), recTPMeta.ID, recTPMeta.Partition.Definitions[0].ID)
	recP1Group := ddl.GetPartitionAffinityGroupID(store.GetCodec(), recTPMeta.ID, recTPMeta.Partition.Definitions[1].ID)
	cli.failDelete.Store(true)
	tk.MustExec("alter table db_rec_leftover.t_leftover affinity = ''")
	tk.MustExec("alter table db_rec_leftover.tp_leftover affinity = ''")
	cli.failDelete.Store(false)
	require.NoError(t, affinity.DeleteGroups(context.Background(), []string{recP1Group}))
	tk.MustExec("alter table db_rec_leftover.tp_leftover drop partition p0")
	tk.MustExec("drop database db_rec_leftover")
	leftoverExisting, err := affinity.GetExistingGroups(context.Background(), []string{recTLeftoverGroup, recP0Group})
	require.NoError(t, err)
	require.NotNil(t, leftoverExisting[recTLeftoverGroup])
	require.NotNil(t, leftoverExisting[recP0Group])
	require.NoError(t, flashbackAfter(
		"flashback database db_rec_leftover",
		"alter table db_rec_leftover.tp_leftover truncate partition p1",
		"drop database db_rec_leftover",
	))
	// 4. Recovering a dropped database, creating a new PD group after the
	//    restore point (via ALTER TABLE ... AFFINITY or TRUNCATE PARTITION), and
	//    dropping the database again must not treat the pre-flashback DROP
	//    DATABASE as covering the newly created PD group.
	tk.MustExec("create database db_rec_add")
	tk.MustExec("create table db_rec_add.t_aff(a int) affinity = 'table'")
	tk.MustExec("create table db_rec_add.t_plain(a int)")
	tk.MustExec("drop database db_rec_add")
	require.ErrorContains(t, flashbackAfter(
		"flashback database db_rec_add",
		"alter table db_rec_add.t_plain affinity = 'table'",
		"drop database db_rec_add",
	), "still waiting for cleanup")

	tk.MustExec("create database db_rec_add_leftover")
	tk.MustExec("create table db_rec_add_leftover.t_aff(a int) affinity = 'table'")
	tk.MustExec("create table db_rec_add_leftover.t_plain(a int)")
	tk.MustExec("drop database db_rec_add_leftover")
	require.ErrorContains(t, flashbackAfterFn(func() {
		tk.MustExec("flashback database db_rec_add_leftover")
		tk.MustExec("alter table db_rec_add_leftover.t_plain affinity = 'table'")
		cli.failDelete.Store(true)
		tk.MustExec("alter table db_rec_add_leftover.t_plain affinity = ''")
		cli.failDelete.Store(false)
		tk.MustExec("drop database db_rec_add_leftover")
	}), "still waiting for cleanup")

	tk.MustExec("create database db_rec_plain_alter_trunc")
	tk.MustExec("create table db_rec_plain_alter_trunc.t_aff(a int) affinity = 'table'")
	tk.MustExec("create table db_rec_plain_alter_trunc.tp(a int) partition by range(a) (partition p0 values less than (10), partition p1 values less than maxvalue)")
	tk.MustExec("drop database db_rec_plain_alter_trunc")
	require.ErrorContains(t, flashbackAfterFn(func() {
		tk.MustExec("flashback database db_rec_plain_alter_trunc")
		tk.MustExec("alter table db_rec_plain_alter_trunc.tp affinity = 'partition'")
		tk.MustExec("alter table db_rec_plain_alter_trunc.tp truncate partition p1")
		cli.failDelete.Store(true)
		tk.MustExec("alter table db_rec_plain_alter_trunc.tp affinity = ''")
		cli.failDelete.Store(false)
		tk.MustExec("drop database db_rec_plain_alter_trunc")
	}), "still waiting for cleanup")

	tk.MustExec("create database db_rec_trunc_part")
	tk.MustExec("create table db_rec_trunc_part.tp(a int) affinity = 'partition' partition by hash(a) partitions 2")
	tk.MustExec("drop database db_rec_trunc_part")
	require.ErrorContains(t, flashbackAfter(
		"flashback database db_rec_trunc_part",
		"alter table db_rec_trunc_part.tp truncate partition p0",
		"drop database db_rec_trunc_part",
	), "still waiting for cleanup")

	// The group of a table at the flashback point is already gone from PD, as
	// when GC ran or an older TiDB deleted it at DROP.
	tk.MustExec("create table t4(a int) affinity = 'table'")
	t4Group := tableGroupID("t4")
	require.ErrorContains(t, flashbackAfterFn(func() {
		tk.MustExec("drop table t4")
		require.NoError(t, affinity.DeleteGroups(context.Background(), []string{t4Group}))
	}), errMsg)

	// DDL that keeps the expected groups does not block flashback.
	require.NoError(t, flashbackAfter("alter table tp add column b int"))
	require.NoError(t, flashbackAfter("create table t2(a int)"))
	require.NoError(t, flashbackAfter("alter table tp affinity_policy = 'fixed'"))

	// Isolated subtest: missing pre-drop database metadata fails closed instead
	// of treating a legacy dropped database as having no affinity tables,
	// without mutating shared DDL history/diff state for other cases.
	t.Run("missing pre-drop metadata", func(t *testing.T) {
		subStore := testkit.CreateMockStore(t)
		subTK := testkit.NewTestKit(t, subStore)
		subCli := &truncateAffinityPDClient{manager: affinity.NewMockManager()}
		affinity.InitManager(subCli)
		t.Cleanup(func() { affinity.InitManager(cli) })
		tBefore, _, subSafePointSQL, subResetGC := MockGC(subTK)
		defer subResetGC()
		subTK.MustExec(fmt.Sprintf(subSafePointSQL, tBefore))
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockFlashbackTest", `return(true)`)

		subTK.MustExec("create database db_missing_meta")
		subTK.MustExec("create table db_missing_meta.x(a int) affinity = 'table'")
		time.Sleep(10 * time.Millisecond)
		ts, err := subStore.GetOracle().GetTimestamp(context.Background(), &oracle.Option{})
		require.NoError(t, err)
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/injectSafeTS",
			fmt.Sprintf("return(%v)", oracle.GoTimeToTS(oracle.GetTimeFromTS(ts).Add(10*time.Second))))
		subTK.MustExec("drop database db_missing_meta")
		jobIDStr := subTK.MustQuery("admin show ddl jobs 1 where job_type='drop schema'").Rows()[0][0].(string)
		jobID, err := strconv.ParseInt(jobIDStr, 10, 64)
		require.NoError(t, err)
		err = kv.RunInNewTxn(kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL), subStore, true, func(_ context.Context, txn kv.Transaction) error {
			m := meta.NewMutator(txn)
			job, err := m.GetHistoryDDLJob(jobID)
			if err != nil {
				return err
			}
			args, err := model.GetFinishedDropSchemaArgs(job)
			if err != nil {
				return err
			}
			diff, err := m.GetSchemaDiff(job.BinlogInfo.SchemaVersion)
			if err != nil {
				return err
			}
			const missingSchemaID = int64(1 << 40)
			job.SchemaID = missingSchemaID
			job.FillFinishedArgs(&model.DropSchemaArgs{
				AllDroppedTableIDs: args.AllDroppedTableIDs,
				HasAffinityTables:  nil,
			})
			diff.SchemaID = missingSchemaID
			if err := m.SetSchemaDiff(diff); err != nil {
				return err
			}
			return m.AddHistoryDDLJob(job, true)
		})
		require.NoError(t, err)
		err = subTK.ExecToErr(fmt.Sprintf("flashback cluster to timestamp '%s'", oracle.GetTimeFromTS(ts).Format(types.TimeFSPFormat)))
		require.ErrorContains(t, err, "schema metadata missing before drop database job")
	})

	// Isolated subtest: a pre-flashback dropped affinity table whose cleanup
	// row was already collected by GC past gcSafePoint (!stayed && expired)
	// must not falsely reject flashback when another unrelated DDL runs.
	t.Run("expired gc safe point drop", func(t *testing.T) {
		subStore := testkit.CreateMockStore(t)
		subTK := testkit.NewTestKit(t, subStore)
		subCli := &truncateAffinityPDClient{manager: affinity.NewMockManager()}
		affinity.InitManager(subCli)
		t.Cleanup(func() { affinity.InitManager(cli) })
		tBefore, _, subSafePointSQL, subResetGC := MockGC(subTK)
		defer subResetGC()
		subTK.MustExec(fmt.Sprintf(subSafePointSQL, tBefore))
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockFlashbackTest", `return(true)`)

		subTK.MustExec("use test")
		subTK.MustExec("create table t_gc_expired(a int) affinity = 'table'")
		tidStr := subTK.MustQuery("select tidb_table_id from information_schema.tables where table_schema='test' and table_name='t_gc_expired'").Rows()[0][0].(string)
		tid, err := strconv.ParseInt(tidStr, 10, 64)
		require.NoError(t, err)
		groupID := ddl.GetTableAffinityGroupID(subStore.GetCodec(), tid)
		subTK.MustExec("drop table t_gc_expired")
		dropJobIDStr := subTK.MustQuery("admin show ddl jobs 1 where table_name='t_gc_expired' and job_type='drop table'").Rows()[0][0].(string)

		// Advance gcSafePoint past the drop job, then take flashbackTS > gcSafePoint
		// while the delete-range row is still pending, then simulate GC completing it.
		time.Sleep(20 * time.Millisecond)
		gcTime := time.Now().Format("20060102-15:04:05.000 -0700")
		subTK.MustExec(fmt.Sprintf(subSafePointSQL, gcTime))
		time.Sleep(20 * time.Millisecond)
		ts, err := subStore.GetOracle().GetTimestamp(context.Background(), &oracle.Option{})
		require.NoError(t, err)
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/injectSafeTS",
			fmt.Sprintf("return(%v)", oracle.GoTimeToTS(oracle.GetTimeFromTS(ts).Add(10*time.Second))))

		subTK.MustExec("delete from mysql.gc_delete_range where job_id = " + dropJobIDStr)
		require.NoError(t, affinity.DeleteGroups(context.Background(), []string{groupID}))
		subTK.MustExec("create table t_unrelated(a int)")

		require.NoError(t, subTK.ExecToErr(fmt.Sprintf("flashback cluster to timestamp '%s'", oracle.GetTimeFromTS(ts).Format(types.TimeFSPFormat))))
	})
}
