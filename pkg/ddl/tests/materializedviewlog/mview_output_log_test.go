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

package materializedviewlog

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/stretchr/testify/require"
)

func TestCreateMaterializedViewLogRefreshDuringSchemaSync(t *testing.T) {
	for _, rollback := range []bool{false, true} {
		t.Run(fmt.Sprintf("rollback=%t", rollback), func(t *testing.T) {
			store, dom := testkit.CreateMockStoreAndDomain(t)
			tk := newMViewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table t_mlog_lock (a int not null, b int not null)")
			tk.MustExec("create materialized view log on t_mlog_lock (a, b)")
			tk.MustExec("create materialized view mv_mlog_lock (a, s, cnt) as select a, sum(b), count(1) from t_mlog_lock group by a")
			mv, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_mlog_lock"))
			require.NoError(t, err)
			lockName := fmt.Sprintf("mv_refresh_%d_%d", mv.Meta().DBID, mv.Meta().ID)
			paused := make(chan struct{})
			resume := make(chan struct{})
			var signalled atomic.Bool
			release := func() {
				select {
				case <-resume:
				default:
					close(resume)
				}
			}
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeWaitSchemaSynced", func(job *model.Job, _ int64) {
				if job.Type == model.ActionCreateMaterializedViewLog && job.TableName == "$mlog$mv_mlog_lock" && signalled.CompareAndSwap(false, true) {
					close(paused)
					<-resume
				}
			})
			const failurePoint = "github.com/pingcap/tidb/pkg/ddl/mockInsertMLogPurgeTableNotExists"
			if rollback {
				require.NoError(t, failpoint.Enable(failurePoint, "return(true)"))
				defer func() { require.NoError(t, failpoint.Disable(failurePoint)) }()
			}
			ddlDone := make(chan error, 1)
			go func() { ddlDone <- tk.ExecToErr("create materialized view log on mv_mlog_lock (a, s, cnt)") }()
			finished := false
			defer func() {
				release()
				if !finished {
					select {
					case <-ddlDone:
					case <-time.After(15 * time.Second):
						t.Error("timeout cleaning up CREATE MLog")
					}
				}
			}()
			select {
			case <-paused:
			case <-time.After(15 * time.Second):
				t.Fatal("timeout waiting for CREATE MLog schema sync")
			}
			tkLock := newMViewTestKit(t, store)
			tkLock.MustExec("use test")
			require.Zero(t, tkLock.Session().IsUsedAdvisoryLock(lockName), "CREATE MLog must synchronize through MDL")
			tkLock.MustExec("refresh materialized view mv_mlog_lock fast")
			release()
			select {
			case err = <-ddlDone:
				finished = true
			case <-time.After(15 * time.Second):
				t.Fatal("timeout waiting for CREATE MLog completion")
			}
			if rollback {
				require.ErrorContains(t, err, "tidb_mlog_purge_info")
				require.NoError(t, failpoint.Disable(failurePoint))
				tk.MustQuery("show tables like '$mlog$mv_mlog_lock'").Check(testkit.Rows())
			} else {
				require.NoError(t, err)
			}
			if rollback {
				tk.MustExec("create materialized view log on mv_mlog_lock (a, s, cnt)")
			}
		})
	}
}

func TestMaterializedViewLogDDLRefreshConcurrency(t *testing.T) {
	for _, mode := range []string{"fast", "complete delta apply", "complete out of place"} {
		for _, change := range []struct {
			name    string
			columns string
			create  bool
		}{
			{"create_single", "s", true},
			{"create_multiple", "s, cnt", true},
			{"add_single", "s", false},
			{"add_multiple", "s, cnt", false},
		} {
			t.Run(mode+"/"+change.name, func(t *testing.T) {
				store, dom := testkit.CreateMockStoreAndDomain(t)
				tk := newMViewTestKit(t, store)
				tk.MustExec("use test")
				tk.MustExec("create table t_alter_mlog (a int not null, b int not null)")
				tk.MustExec("insert into t_alter_mlog values (1, 10)")
				tk.MustExec("create materialized view log on t_alter_mlog (a, b)")
				tk.MustExec("create materialized view mv_alter_mlog (a, s, cnt) refresh fast as select a, sum(b), count(1) from t_alter_mlog group by a")
				if !change.create {
					tk.MustExec("create materialized view log on mv_alter_mlog (a)")
				}
				tk.MustExec("insert into t_alter_mlog values (2, 20)")

				paused := make(chan struct{})
				resume := make(chan struct{})
				pause := func() { close(paused); <-resume }
				release := func() {
					select {
					case <-resume:
					default:
						close(resume)
					}
				}
				pauseFailpoint := "github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewAfterDataChanges"
				if mode == "complete out of place" {
					pauseFailpoint = "github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewOutOfPlaceAfterBuildDataLoad"
					testfailpoint.EnableCall(t, pauseFailpoint, func(uint64) { pause() })
				} else {
					testfailpoint.EnableCall(t, pauseFailpoint, pause)
				}
				tkRefresh := newMViewTestKit(t, store)
				tkRefresh.MustExec("use test")
				refreshDone := make(chan error, 1)
				go func() { refreshDone <- tkRefresh.ExecToErr("refresh materialized view mv_alter_mlog " + mode) }()
				refreshFinished := false
				defer func() {
					release()
					if !refreshFinished {
						select {
						case <-refreshDone:
						case <-time.After(15 * time.Second):
							t.Error("timeout cleaning up refresh")
						}
					}
				}()
				select {
				case <-paused:
				case <-time.After(15 * time.Second):
					t.Fatal("timeout waiting for refresh")
				}

				ddlSQL := "alter materialized view log on mv_alter_mlog add column (" + change.columns + ")"
				if change.create {
					ddlSQL = "create materialized view log on mv_alter_mlog (a, " + change.columns + ")"
				}
				schemaSync := make(chan struct{})
				var schemaSyncSignalled atomic.Bool
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeWaitSchemaSynced", func(job *model.Job, ver int64) {
					if job.TableName == "$mlog$mv_alter_mlog" && ver != 0 && schemaSyncSignalled.CompareAndSwap(false, true) {
						close(schemaSync)
					}
				})
				ddlDone := make(chan error, 1)
				go func() { ddlDone <- tk.ExecToErr(ddlSQL) }()
				ddlFinished := false
				defer func() {
					release()
					if !ddlFinished {
						select {
						case <-ddlDone:
						case <-time.After(15 * time.Second):
							t.Error("timeout cleaning up MLog DDL")
						}
					}
				}()
				if mode == "complete out of place" {
					// Building a shadow table does not pin the old MV or its output log.
					select {
					case err := <-ddlDone:
						ddlFinished = true
						require.NoError(t, err)
					case <-time.After(15 * time.Second):
						t.Fatal("MLog DDL must finish while the shadow build is paused")
					}
				} else {
					select {
					case <-schemaSync:
					case err := <-ddlDone:
						ddlFinished = true
						t.Fatalf("MLog DDL finished before reaching MDL synchronization: %v", err)
					case <-time.After(15 * time.Second):
						t.Fatal("timeout waiting for MLog DDL schema sync")
					}
					select {
					case err := <-ddlDone:
						ddlFinished = true
						t.Fatalf("MLog DDL must wait for the refresh transaction's MDL: %v", err)
					case <-time.After(500 * time.Millisecond):
					}
				}

				release()
				select {
				case err := <-refreshDone:
					refreshFinished = true
					if mode == "complete out of place" && change.create {
						require.ErrorContains(t, err, "stale old materialized view revision")
					} else {
						require.NoError(t, err)
					}
				case <-time.After(15 * time.Second):
					t.Fatal("timeout waiting for refresh completion")
				}
				testfailpoint.Disable(t, pauseFailpoint)
				if !ddlFinished {
					select {
					case err := <-ddlDone:
						ddlFinished = true
						require.NoError(t, err)
					case <-time.After(15 * time.Second):
						t.Fatal("timeout waiting for MLog DDL completion")
					}
				}
				if mode == "complete out of place" && change.create {
					tkRefresh.MustExec("refresh materialized view mv_alter_mlog " + mode)
				}
				mlog, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("$mlog$mv_alter_mlog"))
				require.NoError(t, err)
				expectedColumns := []ast.CIStr{ast.NewCIStr("a"), ast.NewCIStr("s")}
				if change.columns == "s, cnt" {
					expectedColumns = append(expectedColumns, ast.NewCIStr("cnt"))
				}
				require.Equal(t, expectedColumns, mlog.Meta().MaterializedViewLog.Columns)
				require.Len(t, mlog.Meta().Columns, len(expectedColumns)+2)
				tk.MustExec("insert into t_alter_mlog values (3, 30)")
				tk.MustExec("refresh materialized view mv_alter_mlog fast")
				tk.MustQuery("select a, s from `$mlog$mv_alter_mlog` where a = 3").Check(testkit.Rows("3 30"))
				tk.MustExec("update t_alter_mlog set b = 31 where a = 3")
				tk.MustExec("refresh materialized view mv_alter_mlog fast")
				tk.MustQuery("select s from `$mlog$mv_alter_mlog` where a = 3 and `_MLOG$_DML_TYPE` = 'U'").Sort().Check(testkit.Rows("30", "31"))
			})
		}
	}
}

func TestAlterMaterializedViewLogAddColumnRefreshDuringSchemaSync(t *testing.T) {
	for _, columns := range []string{"s", "s, cnt"} {
		for _, rollback := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/rollback=%t", columns, rollback), func(t *testing.T) {
				store, dom := testkit.CreateMockStoreAndDomain(t)
				tk := newMViewTestKit(t, store)
				tk.MustExec("use test")
				tk.MustExec("create table t_alter_mlog_lock (a int not null, b int not null)")
				tk.MustExec("create materialized view log on t_alter_mlog_lock (a, b)")
				tk.MustExec("create materialized view mv_alter_mlog_lock (a, s, cnt) refresh fast as select a, sum(b), count(1) from t_alter_mlog_lock group by a")
				tk.MustExec("create materialized view log on mv_alter_mlog_lock (a)")
				mv, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_alter_mlog_lock"))
				require.NoError(t, err)
				lockName := fmt.Sprintf("mv_refresh_%d_%d", mv.Meta().DBID, mv.Meta().ID)

				if rollback {
					cancelTK := newMViewTestKit(t, store)
					var cancelled atomic.Bool
					testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
						if job.TableName != "$mlog$mv_alter_mlog_lock" || !cancelled.CompareAndSwap(false, true) {
							return
						}
						errs, err := ddl.CancelJobs(context.Background(), cancelTK.Session(), []int64{job.ID})
						require.NoError(t, err)
						require.Len(t, errs, 1)
						require.NoError(t, errs[0])
					})
				}
				paused := make(chan struct{})
				resume := make(chan struct{})
				var signalled atomic.Bool
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeWaitSchemaSynced", func(job *model.Job, _ int64) {
					if job.TableName == "$mlog$mv_alter_mlog_lock" &&
						(job.IsDone() || job.IsRollbackDone()) && signalled.CompareAndSwap(false, true) {
						close(paused)
						<-resume
					}
				})
				ddlDone := make(chan error, 1)
				go func() {
					ddlDone <- tk.ExecToErr("alter materialized view log on mv_alter_mlog_lock add column (" + columns + ")")
				}()
				finished := false
				release := func() {
					select {
					case <-resume:
					default:
						close(resume)
					}
				}
				defer func() {
					release()
					if !finished {
						select {
						case <-ddlDone:
						case <-time.After(15 * time.Second):
							t.Error("timeout cleaning up ADD COLUMN")
						}
					}
				}()
				select {
				case <-paused:
				case <-time.After(15 * time.Second):
					t.Fatal("timeout waiting for ADD COLUMN schema sync")
				}
				tkLock := newMViewTestKit(t, store)
				tkLock.MustExec("use test")
				require.Zero(t, tkLock.Session().IsUsedAdvisoryLock(lockName), "ALTER MLog must synchronize through MDL")
				tkLock.MustExec("refresh materialized view mv_alter_mlog_lock fast")
				release()
				select {
				case err = <-ddlDone:
					finished = true
				case <-time.After(15 * time.Second):
					t.Fatal("timeout waiting for ADD COLUMN completion")
				}
				if rollback {
					require.ErrorContains(t, err, "Cancelled DDL job")
				} else {
					require.NoError(t, err)
				}
				tkLock.MustExec("refresh materialized view mv_alter_mlog_lock fast")
			})
		}
	}
}

func TestAlterMaterializedViewLogAddColumnPausedRefresh(t *testing.T) {
	for _, tc := range []struct {
		name           string
		columns        string
		state          model.SchemaState
		stale          bool
		refreshMode    string
		betweenSubJobs bool
		rollback       bool
	}{
		{"delete_only", "s", model.StateDeleteOnly, false, "fast", false, false},
		{"write_only", "s", model.StateWriteOnly, false, "complete delta apply", false, false},
		{"write_reorganization", "s", model.StateWriteReorganization, false, "fast", false, false},
		{"multiple_columns", "s, cnt", model.StateWriteReorganization, false, "fast", false, false},
		{"delta_apply_multiple_columns", "s, cnt", model.StateWriteReorganization, false, "complete delta apply", false, false},
		{"between_sub_jobs_fast", "s, cnt", model.StateWriteReorganization, false, "fast", true, false},
		{"between_sub_jobs_delta_apply", "s, cnt", model.StateWriteReorganization, false, "complete delta apply", true, false},
		{"oop_delete_only", "s", model.StateDeleteOnly, false, "complete out of place", false, false},
		{"oop_write_only", "s", model.StateWriteOnly, false, "complete out of place", false, false},
		{"oop_write_reorganization", "s", model.StateWriteReorganization, false, "complete out of place", false, false},
		{"oop_multiple_columns", "s, cnt", model.StateWriteReorganization, false, "complete out of place", false, false},
		{"oop_stale_schema", "s, cnt", model.StateWriteReorganization, true, "complete out of place", false, false},
		{"oop_between_sub_jobs", "s, cnt", model.StateWriteReorganization, false, "complete out of place", true, false},
		{"oop_rollback", "s", model.StateWriteOnly, false, "complete out of place", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, dom := testkit.CreateMockStoreAndDomain(t)
			tk := newMViewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table t_paused_mlog (a int not null, b int not null)")
			tk.MustExec("insert into t_paused_mlog values (1, 10)")
			tk.MustExec("create materialized view log on t_paused_mlog (a, b)")
			tk.MustExec("create materialized view mv_paused_mlog (a, s, cnt) refresh fast as select a, sum(b), count(1) from t_paused_mlog group by a")
			tk.MustExec("create materialized view log on mv_paused_mlog (a)")
			tk.MustExec("insert into t_paused_mlog values (2, 20)")
			oldIS := dom.InfoSchema()
			mv, err := oldIS.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_paused_mlog"))
			require.NoError(t, err)
			lockName := fmt.Sprintf("mv_refresh_%d_%d", mv.Meta().DBID, mv.Meta().ID)
			tkCtl := newMViewTestKit(t, store)
			tkCtl.MustExec("use test")
			testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/infoschema/issyncer/disableOnTickReload", "return(true)")

			var jobID atomic.Int64
			var pauseRequested, pauseSignalled atomic.Bool
			pauseResult := make(chan error, 1)
			paused := make(chan struct{})
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
				if job.TableName != "$mlog$mv_paused_mlog" {
					return
				}
				if job.MultiSchemaInfo != nil {
					for i, sub := range job.MultiSchemaInfo.SubJobs {
						state := tc.state
						if tc.betweenSubJobs && i > 0 {
							state = model.StateNone
						}
						if sub.SchemaState != state {
							return
						}
					}
				} else if job.SchemaState != tc.state {
					return
				}
				// Publish the first multi-column schema change before pausing so
				// refresh sees the intermediate output-log metadata.
				if job.MultiSchemaInfo != nil && !tc.betweenSubJobs &&
					job.ReorgMeta.AnalyzeState == model.AnalyzeStateNone {
					return
				}
				if !pauseRequested.CompareAndSwap(false, true) {
					return
				}
				jobID.Store(job.ID)
				errs, err := ddl.PauseJobs(context.Background(), tkCtl.Session(), []int64{job.ID})
				if err == nil && len(errs) > 0 {
					err = errs[0]
				}
				pauseResult <- err
			})
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterDeliveryJob", func(job *model.JobW) {
				if job != nil && job.ID == jobID.Load() && job.IsPaused() && pauseSignalled.CompareAndSwap(false, true) {
					close(paused)
				}
			})
			ddlDone := make(chan error, 1)
			go func() {
				ddlDone <- tk.ExecToErr("alter materialized view log on mv_paused_mlog add column (" + tc.columns + ")")
			}()
			resumed, finished := false, false
			resumeDDL := func() {
				if resumed || jobID.Load() == 0 {
					return
				}
				errs, err := ddl.ResumeJobs(context.Background(), tkCtl.Session(), []int64{jobID.Load()})
				require.NoError(t, err)
				require.Len(t, errs, 1)
				require.NoError(t, errs[0])
				resumed = true
			}
			defer func() {
				resumeDDL()
				if !finished {
					select {
					case <-ddlDone:
					case <-time.After(15 * time.Second):
						t.Error("timeout cleaning up paused ADD COLUMN")
					}
				}
			}()
			select {
			case err := <-pauseResult:
				require.NoError(t, err)
			case <-time.After(15 * time.Second):
				t.Fatal("timeout requesting ADD COLUMN pause")
			}
			select {
			case <-paused:
			case <-time.After(15 * time.Second):
				t.Fatal("timeout waiting for ADD COLUMN to release its worker")
			}
			require.Eventually(t, func() bool {
				return tkCtl.Session().IsUsedAdvisoryLock(lockName) == 0
			}, 10*time.Second, 10*time.Millisecond)

			if tc.stale {
				dom.InfoCache().Upsert(oldIS, 0)
			}
			testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/infoschema/issyncer/disableOnTickReload")
			if tc.refreshMode == "complete out of place" {
				var shadowCreated atomic.Bool
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewOutOfPlaceAfterCreateShadow", func() {
					shadowCreated.Store(true)
				})
				shadowRunnable := make(chan bool, 1)
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterCheckJobRunnable", func(job *model.Job, runnable bool) {
					if job.Type != model.ActionCreateMaterializedViewShadow || job.SchemaID != mv.Meta().DBID {
						return
					}
					select {
					case shadowRunnable <- runnable:
					default:
					}
				})
				tkRefresh := newMViewTestKit(t, store)
				tkRefresh.MustExec("use test")
				refreshDone := make(chan error, 1)
				go func() {
					refreshDone <- tkRefresh.ExecToErr("refresh materialized view mv_paused_mlog complete out of place")
				}()
				refreshFinished := false
				defer func() {
					resumeDDL()
					if !refreshFinished {
						select {
						case <-refreshDone:
						case <-time.After(15 * time.Second):
							t.Error("timeout cleaning up OOP refresh during paused ADD COLUMN")
						}
					}
				}()
				// Submission alone does not prove that the scheduler checked the dependency.
				select {
				case runnable := <-shadowRunnable:
					require.False(t, runnable, "shadow DDL must be blocked by the paused ADD COLUMN")
				case err := <-refreshDone:
					refreshFinished = true
					t.Fatalf("OOP must queue behind paused ADD COLUMN, got %v", err)
				case <-time.After(15 * time.Second):
					t.Fatal("timeout waiting for OOP shadow DDL dependency check")
				}
				testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/ddl/afterCheckJobRunnable")
				require.False(t, shadowCreated.Load(), "shadow DDL must wait for the paused ADD COLUMN")
				require.Zero(t, tkCtl.Session().IsUsedAdvisoryLock(lockName), "queued shadow DDL must not hold the refresh lock")
				tkCtl.MustQuery("show tables like '\\_\\_mv\\_shadow\\_%'").Check(testkit.Rows())
				tkCtl.MustQuery("select * from mv_paused_mlog order by a").Check(testkit.Rows("1 10 1"))
				// FAST must remain usable without resuming the paused DDL.
				tkCtl.MustExec("refresh materialized view mv_paused_mlog fast")
				tkCtl.MustQuery("select * from mv_paused_mlog order by a").Check(testkit.Rows("1 10 1", "2 20 1"))
				if tc.rollback {
					errs, err := ddl.CancelJobs(context.Background(), tkCtl.Session(), []int64{jobID.Load()})
					require.NoError(t, err)
					require.Len(t, errs, 1)
					require.NoError(t, errs[0])
					resumed = true
				} else {
					resumeDDL()
				}
				select {
				case err := <-ddlDone:
					finished = true
					if tc.rollback {
						require.Error(t, err)
					} else {
						require.NoError(t, err)
					}
				case <-time.After(15 * time.Second):
					t.Fatal("timeout waiting for ADD COLUMN completion")
				}
				select {
				case err := <-refreshDone:
					refreshFinished = true
					require.NoError(t, err)
				case <-time.After(15 * time.Second):
					t.Fatal("timeout waiting for queued OOP refresh completion")
				}
				require.True(t, shadowCreated.Load())
				mlog, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("$mlog$mv_paused_mlog"))
				require.NoError(t, err)
				require.NotEqual(t, mv.Meta().MaterializedViewBase.MLogID, mlog.Meta().ID)
				trackedCols := []ast.CIStr{ast.NewCIStr("a")}
				if !tc.rollback {
					trackedCols = append(trackedCols, ast.NewCIStr("s"))
					if tc.columns == "s, cnt" {
						trackedCols = append(trackedCols, ast.NewCIStr("cnt"))
					}
				}
				require.Equal(t, trackedCols, mlog.Meta().MaterializedViewLog.Columns)
				for _, col := range mlog.Meta().Columns {
					require.Equal(t, model.StatePublic, col.State)
				}
				tkCtl.MustQuery("select * from mv_paused_mlog order by a").Check(testkit.Rows("1 10 1", "2 20 1"))
				tkCtl.MustExec("insert into t_paused_mlog values (3, 30)")
				tkCtl.MustExec("refresh materialized view mv_paused_mlog fast")
				tkCtl.MustQuery("select a from `$mlog$mv_paused_mlog`").Check(testkit.Rows("3"))
				if !tc.rollback {
					tkCtl.MustQuery("select a, s from `$mlog$mv_paused_mlog`").Check(testkit.Rows("3 30"))
					if tc.columns == "s, cnt" {
						tkCtl.MustQuery("select cnt from `$mlog$mv_paused_mlog`").Check(testkit.Rows("1"))
					}
				}
				tkCtl.MustQuery("show tables like '\\_\\_mv\\_shadow\\_%'").Check(testkit.Rows())
				return
			}
			require.NoError(t, dom.Reload())

			refreshPaused := make(chan struct{})
			allowRefresh := make(chan struct{})
			releaseRefresh := func() {
				select {
				case <-allowRefresh:
				default:
					close(allowRefresh)
				}
			}
			const dataChangesFailpoint = "github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewAfterDataChanges"
			testfailpoint.EnableCall(t, dataChangesFailpoint, func() {
				close(refreshPaused)
				<-allowRefresh
			})
			tkRefresh := newMViewTestKit(t, store)
			tkRefresh.MustExec("use test")
			refreshDone := make(chan error, 1)
			go func() {
				refreshDone <- tkRefresh.ExecToErr("refresh materialized view mv_paused_mlog " + tc.refreshMode)
			}()
			refreshFinished := false
			defer func() {
				releaseRefresh()
				if !refreshFinished {
					select {
					case <-refreshDone:
					case <-time.After(15 * time.Second):
						t.Error("timeout cleaning up refresh during ADD COLUMN resume")
					}
				}
			}()
			select {
			case <-refreshPaused:
			case <-time.After(15 * time.Second):
				t.Fatal("timeout waiting for refresh data changes")
			}

			mdlWait := make(chan *model.Job, 1)
			var mdlWaitSignalled atomic.Bool
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeWaitSchemaSynced", func(job *model.Job, ver int64) {
				if job.ID == jobID.Load() && ver != 0 && mdlWaitSignalled.CompareAndSwap(false, true) {
					mdlWait <- job.Clone()
				}
			})
			// The resumed schema change waits for the refresh transaction's MDL.
			resumeDDL()
			select {
			case job := <-mdlWait:
				require.Zero(t, job.ErrorCount)
			case err := <-ddlDone:
				finished = true
				t.Fatalf("ADD COLUMN finished before reaching MDL synchronization: %v", err)
			case <-time.After(15 * time.Second):
				t.Fatal("timeout waiting for resumed ADD COLUMN schema sync")
			}
			select {
			case err := <-ddlDone:
				finished = true
				t.Fatalf("ADD COLUMN must wait for the refresh transaction's MDL: %v", err)
			case <-time.After(500 * time.Millisecond):
			}
			releaseRefresh()
			select {
			case err := <-refreshDone:
				refreshFinished = true
				require.NoError(t, err)
			case <-time.After(15 * time.Second):
				t.Fatal("timeout waiting for refresh completion")
			}
			testfailpoint.Disable(t, dataChangesFailpoint)
			select {
			case err := <-ddlDone:
				finished = true
				require.NoError(t, err)
			case <-time.After(15 * time.Second):
				t.Fatal("timeout waiting for resumed ADD COLUMN")
			}
			tkCtl.MustExec("refresh materialized view mv_paused_mlog complete out of place")
			tkCtl.MustQuery("select * from mv_paused_mlog order by a").Check(testkit.Rows("1 10 1", "2 20 1"))
		})
	}
}

func TestMaterializedViewLogOnReadyMaterializedView(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_mv_mlog_ddl (a int not null, b int not null)")
	tk.MustExec("insert into t_mv_mlog_ddl values (1, 10)")
	tk.MustExec("create materialized view log on t_mv_mlog_ddl (a, b)")
	tk.MustExec("create materialized view mv_mlog_ddl (a, s, cnt) refresh fast as select a, sum(b), count(1) from t_mv_mlog_ddl group by a")
	tk.MustExec("create materialized view log on mv_mlog_ddl (a)")

	mlog, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("$mlog$mv_mlog_ddl"))
	require.NoError(t, err)
	mlogID := mlog.Meta().ID
	mv, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_mlog_ddl"))
	require.NoError(t, err)
	require.Equal(t, mlogID, mv.Meta().MaterializedViewBase.MLogID)
	require.Equal(t, mv.Meta().ID, mlog.Meta().MaterializedViewLog.BaseTableID)

	showCreate := tk.MustQuery("show create materialized view log on mv_mlog_ddl").Rows()[0][1].(string)
	require.Contains(t, showCreate, "CREATE MATERIALIZED VIEW LOG ON `mv_mlog_ddl` (`a`)")
	tk.MustExec("alter materialized view log on mv_mlog_ddl add column (s, cnt)")
	showCreate = tk.MustQuery("show create materialized view log on mv_mlog_ddl").Rows()[0][1].(string)
	require.Contains(t, showCreate, "CREATE MATERIALIZED VIEW LOG ON `mv_mlog_ddl` (`a`, `s`, `cnt`)")
	tk.MustExec("alter materialized view log on mv_mlog_ddl purge next date_add(now(), interval 1 hour)")
	tk.MustQuery(fmt.Sprintf("select NEXT_PURGE_UNIX_SECONDS is not null from mysql.tidb_mlog_purge_info where MLOG_ID=%d", mlogID)).Check(testkit.Rows("1"))
	tk.MustExec("purge materialized view log on mv_mlog_ddl")

	for _, stmt := range []string{"drop materialized view mv_mlog_ddl", "drop materialized view if exists mv_mlog_ddl"} {
		require.ErrorContains(t, tk.ExecToErr(stmt), "DROP MATERIALIZED VIEW with materialized view log")
	}
	mvAfterDrop, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_mlog_ddl"))
	require.NoError(t, err)
	require.Equal(t, mv.Meta().ID, mvAfterDrop.Meta().ID)
	require.Equal(t, mlogID, mvAfterDrop.Meta().MaterializedViewBase.MLogID)
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mlog_purge_info where MLOG_ID=%d", mlogID)).Check(testkit.Rows("1"))
	tk.MustQuery("select * from mv_mlog_ddl").Check(testkit.Rows("1 10 1"))

	tk.MustExec("drop materialized view log on mv_mlog_ddl")
	mv, err = dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_mlog_ddl"))
	require.NoError(t, err)
	require.True(t, mv.Meta().MaterializedViewBase == nil || mv.Meta().MaterializedViewBase.MLogID == 0)
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mlog_purge_info where MLOG_ID=%d", mlogID)).Check(testkit.Rows("0"))
	tk.MustQuery("select * from mv_mlog_ddl").Check(testkit.Rows("1 10 1"))
	tk.MustExec("drop materialized view mv_mlog_ddl")
	tk.MustQuery("show tables like 'mv_mlog_ddl'").Check(testkit.Rows())
	tk.MustQuery("show tables like '$mlog$mv_mlog_ddl'").Check(testkit.Rows())
	tk.MustExec("drop materialized view log on t_mv_mlog_ddl")
	tk.MustExec("drop table t_mv_mlog_ddl")
}

func TestDropMaterializedViewRechecksOwnedLog(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_drop_mv_mlog (a int)")
	tk.MustExec("create materialized view log on t_drop_mv_mlog (a)")
	tk.MustExec("create materialized view mv_drop_mlog (a, cnt) as select a, count(1) from t_drop_mv_mlog group by a")
	mv, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_drop_mlog"))
	require.NoError(t, err)
	mvID := mv.Meta().ID

	createStarted := make(chan struct{})
	allowCreate := make(chan struct{})
	releaseCreate := func() {
		select {
		case <-allowCreate:
		default:
			close(allowCreate)
		}
	}
	t.Cleanup(releaseCreate)
	var signalled atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type != model.ActionCreateMaterializedViewLog || job.TableName != "$mlog$mv_drop_mlog" {
			return
		}
		if signalled.CompareAndSwap(false, true) {
			close(createStarted)
		}
		<-allowCreate
	})

	tkCreate := newMViewTestKit(t, store)
	tkCreate.MustExec("use test")
	createErrCh := make(chan error, 1)
	go func() { createErrCh <- tkCreate.ExecToErr("create materialized view log on mv_drop_mlog (a, cnt)") }()
	select {
	case <-createStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for CREATE MATERIALIZED VIEW LOG worker")
	}

	// Enqueue DROP with a stale executor precheck, behind the blocked CREATE.
	tkDrop := newMViewTestKit(t, store)
	tkDrop.MustExec("use test")
	dropErrCh := make(chan error, 1)
	go func() { dropErrCh <- tkDrop.ExecToErr("drop materialized view mv_drop_mlog") }()
	require.Eventually(t, func() bool {
		return len(tk.MustQuery("select job_id from mysql.tidb_ddl_job").Rows()) == 2
	}, 10*time.Second, 10*time.Millisecond)
	releaseCreate()
	select {
	case err := <-createErrCh:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for CREATE MATERIALIZED VIEW LOG")
	}
	select {
	case err := <-dropErrCh:
		require.ErrorContains(t, err, "DROP MATERIALIZED VIEW with materialized view log")
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for DROP MATERIALIZED VIEW")
	}

	mv, err = dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_drop_mlog"))
	require.NoError(t, err)
	require.Equal(t, mvID, mv.Meta().ID)
	require.NotNil(t, mv.Meta().MaterializedViewBase)
	mlogID := mv.Meta().MaterializedViewBase.MLogID
	mlog, ok := dom.InfoSchema().TableByID(context.Background(), mlogID)
	require.True(t, ok)
	require.NotNil(t, mlog.Meta().MaterializedViewLog)
	require.Equal(t, mvID, mlog.Meta().MaterializedViewLog.BaseTableID)
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mlog_purge_info where MLOG_ID=%d", mlogID)).Check(testkit.Rows("1"))
	tk.MustExec("drop materialized view log on mv_drop_mlog")
	tk.MustExec("drop materialized view mv_drop_mlog")
}

func TestMaterializedViewRefreshOutOfPlaceLegacyMLogDDL(t *testing.T) {
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/mockMVRefreshOutOfPlaceLockHandoff", "return(false)")
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_legacy (a int not null, b int not null)")
	tk.MustExec("insert into t_legacy values (1, 10)")
	tk.MustExec("create materialized view log on t_legacy (a, b)")
	tk.MustExec("create materialized view mv_legacy (a, s, cnt) refresh fast as select a, sum(b), count(*) from t_legacy group by a")
	tk.MustExec("create materialized view log on mv_legacy (a)")
	tk.MustExec("insert into t_legacy values (2, 20)")
	mv, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_legacy"))
	require.NoError(t, err)
	lockName := fmt.Sprintf("mv_refresh_%d_%d", mv.Meta().DBID, mv.Meta().ID)
	infoSQL := fmt.Sprintf("select LAST_SUCCESS_READ_TSO from mysql.tidb_mview_refresh_info where MVIEW_ID = %d", mv.Meta().ID)
	expectedInfo := tk.MustQuery(infoSQL).Rows()
	tkDDL, tkRefresh := newMViewTestKit(t, store), newMViewTestKit(t, store)
	tkDDL.MustExec("use test")
	tkRefresh.MustExec("use test")

	shadowCreated, releaseShadow := make(chan struct{}), make(chan struct{})
	ddlHeld, releaseDDL := make(chan struct{}), make(chan struct{})
	paused := make(chan struct{})
	ddlDone, refreshDone := make(chan error, 1), make(chan error, 1)
	var ddlID atomic.Int64
	var shadowOnce, ddlOnce, pausedOnce atomic.Bool
	ddlStarted, ddlFinished, refreshFinished := false, false, false
	release := func(ch chan struct{}) {
		select {
		case <-ch:
		default:
			close(ch)
		}
	}
	defer func() {
		release(releaseShadow)
		release(releaseDDL)
		if ddlStarted && !ddlFinished {
			_, _ = ddl.ResumeJobs(context.Background(), tk.Session(), []int64{ddlID.Load()})
			select {
			case <-ddlDone:
			case <-time.After(15 * time.Second):
				t.Error("timeout cleaning up legacy MLog DDL")
			}
		}
		if !refreshFinished {
			select {
			case <-refreshDone:
			case <-time.After(15 * time.Second):
				t.Error("timeout cleaning up legacy OOP refresh")
			}
		}
	}()
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewOutOfPlaceAfterCreateShadow", func() {
		if shadowOnce.CompareAndSwap(false, true) {
			close(shadowCreated)
			<-releaseShadow
		}
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
		if job.TableName == "$mlog$mv_legacy" && job.SchemaState == model.StateWriteOnly && ddlOnce.CompareAndSwap(false, true) {
			ddlID.Store(job.ID)
			close(ddlHeld)
			<-releaseDDL
		}
	})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterDeliveryJob", func(job *model.JobW) {
		if job != nil && job.ID == ddlID.Load() && job.IsPaused() && pausedOnce.CompareAndSwap(false, true) {
			close(paused)
		}
	})
	go func() {
		refreshDone <- tkRefresh.ExecToErr("refresh materialized view mv_legacy complete out of place")
	}()
	select {
	case <-shadowCreated:
	case <-time.After(15 * time.Second):
		t.Fatal("timeout waiting for shadow creation")
	}
	ddlStarted = true
	go func() { ddlDone <- tkDDL.ExecToErr("alter materialized view log on mv_legacy add column (s)") }()
	select {
	case <-ddlHeld:
	case <-time.After(15 * time.Second):
		t.Fatal("timeout waiting for MLog WriteOnly state")
	}
	errs, err := ddl.PauseJobs(context.Background(), tk.Session(), []int64{ddlID.Load()})
	require.NoError(t, err)
	require.Len(t, errs, 1)
	require.NoError(t, errs[0])
	release(releaseDDL)
	select {
	case <-paused:
	case <-time.After(15 * time.Second):
		t.Fatal("timeout waiting for paused MLog DDL")
	}
	// An old owner would need this lock again on resume. The legacy submitter
	// must reject the intermediate schema without queuing cutover under its lock.
	release(releaseShadow)
	select {
	case err = <-refreshDone:
		refreshFinished = true
		require.ErrorContains(t, err, "materialized view log schema change is in progress")
	case <-time.After(5 * time.Second):
		t.Fatal("legacy OOP must reject unfinished MLog DDL before submitting cutover")
	}
	require.Zero(t, tk.Session().IsUsedAdvisoryLock(lockName))
	tk.MustQuery(infoSQL).Check(expectedInfo)
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_ddl_job where type = %d", model.ActionMViewRefreshOutOfPlaceCutover)).Check(testkit.Rows("0"))
	tk.MustQuery("show tables like '\\_\\_mv\\_shadow\\_%'").Check(testkit.Rows())
	errs, err = ddl.ResumeJobs(context.Background(), tk.Session(), []int64{ddlID.Load()})
	require.NoError(t, err)
	require.Len(t, errs, 1)
	require.NoError(t, errs[0])
	select {
	case err = <-ddlDone:
		ddlFinished = true
		require.NoError(t, err)
	case <-time.After(15 * time.Second):
		t.Fatal("timeout waiting for resumed MLog DDL")
	}
	tkRefresh.MustExec("refresh materialized view mv_legacy complete out of place")
	tk.MustQuery("select * from mv_legacy order by a").Check(testkit.Rows("1 10 1", "2 20 1"))
	require.Zero(t, tk.Session().IsUsedAdvisoryLock(lockName))
}

func TestMaterializedViewRefreshOutOfPlacePausedDDLQueue(t *testing.T) {
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/mockMVRefreshOutOfPlaceLockHandoff", "return(true)")
	t.Run("busy_workers", func(t *testing.T) {
		store, dom := testkit.CreateMockStoreAndDomain(t)
		tk := newMViewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t (a int not null, b int not null)")
		tk.MustExec("insert into t values (1, 10)")
		tk.MustExec("create materialized view log on t (a, b)")
		tk.MustExec("create materialized view mv (a, s, cnt) refresh fast as select a, sum(b), count(*) from t group by a")
		tk.MustExec("insert into t values (2, 20)")
		mv, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv"))
		require.NoError(t, err)
		lockName := fmt.Sprintf("mv_refresh_%d_%d", mv.Meta().DBID, mv.Meta().ID)
		// Occupy all ten ordinary DDL workers with unrelated ADD COLUMN jobs.
		const workerCount = 10
		for i := range workerCount {
			tk.MustExec(fmt.Sprintf("create table busy_%d (a int)", i))
		}
		held, releaseWorkers := make(chan struct{}, workerCount), make(chan struct{})
		buildHeld, releaseBuild := make(chan struct{}), make(chan struct{})
		workerDone, refreshDone := make(chan error, workerCount), make(chan error, 1)
		started, collected := 0, 0
		refreshFinished := false
		release := func(ch chan struct{}) {
			select {
			case <-ch:
			default:
				close(ch)
			}
		}
		defer func() {
			release(releaseWorkers)
			release(releaseBuild)
			for collected < started {
				select {
				case <-workerDone:
					collected++
				case <-time.After(15 * time.Second):
					t.Error("timeout cleaning up busy DDL workers")
					return
				}
			}
			if !refreshFinished {
				select {
				case <-refreshDone:
				case <-time.After(15 * time.Second):
					t.Error("timeout cleaning up OOP refresh")
				}
			}
		}()
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewOutOfPlaceAfterBuildDataLoad", func(uint64) {
			close(buildHeld)
			<-releaseBuild
		})
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeWaitSchemaSynced", func(job *model.Job, ver int64) {
			if job.Type == model.ActionAddColumn && ver != 0 && job.SchemaState == model.StateDeleteOnly {
				held <- struct{}{}
				<-releaseWorkers
			}
		})
		tkRefresh := newMViewTestKit(t, store)
		tkRefresh.MustExec("use test")
		go func() { refreshDone <- tkRefresh.ExecToErr("refresh materialized view mv complete out of place") }()
		select {
		case <-buildHeld:
		case <-time.After(15 * time.Second):
			t.Fatal("timeout waiting for shadow build")
		}
		for i := range workerCount {
			tkDDL := newMViewTestKit(t, store)
			tkDDL.MustExec("use test")
			started++
			go func() { workerDone <- tkDDL.ExecToErr(fmt.Sprintf("alter table busy_%d add column b int", i)) }()
		}
		for range workerCount {
			select {
			case <-held:
			case <-time.After(15 * time.Second):
				t.Fatal("timeout occupying ordinary DDL workers")
			}
		}
		release(releaseBuild)
		require.Eventually(t, func() bool {
			rows := tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_ddl_job where type = %d", model.ActionMViewRefreshOutOfPlaceCutover)).Rows()
			return fmt.Sprint(rows[0][0]) == "1"
		}, 15*time.Second, 10*time.Millisecond)
		require.Zero(t, tk.Session().IsUsedAdvisoryLock(lockName), "worker exhaustion must not retain the refresh lock")
		tk.MustExec("refresh materialized view mv fast")
		release(releaseWorkers)
		for collected < started {
			select {
			case err := <-workerDone:
				collected++
				require.NoError(t, err)
			case <-time.After(15 * time.Second):
				t.Fatal("timeout waiting for busy DDL workers")
			}
		}
		select {
		case err := <-refreshDone:
			refreshFinished = true
			require.ErrorContains(t, err, "stale LAST_SUCCESS_READ_TSO")
		case <-time.After(15 * time.Second):
			t.Fatal("timeout waiting for cutover after freeing workers")
		}
		tk.MustQuery("select * from mv order by a").Check(testkit.Rows("1 10 1", "2 20 1"))
		tk.MustQuery("show tables like '\\_\\_mv\\_shadow\\_%'").Check(testkit.Rows())
	})
	for _, stage := range []string{"shadow", "cutover", "running_shadow", "running_cutover", "short_wait", "ordinary", "unrelated"} {
		t.Run(stage, func(t *testing.T) {
			store, dom := testkit.CreateMockStoreAndDomain(t)
			tk := newMViewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table t_oop_queue (a int not null, b int not null)")
			tk.MustExec("insert into t_oop_queue values (1, 10)")
			tk.MustExec("create materialized view log on t_oop_queue (a, b)")
			tk.MustExec("create materialized view mv_oop_queue (a, s, cnt) refresh fast as select a, sum(b), count(1) from t_oop_queue group by a")
			tk.MustExec("create materialized view log on mv_oop_queue (a)")
			tk.MustExec("insert into t_oop_queue values (2, 20)")
			mv, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_oop_queue"))
			require.NoError(t, err)
			lockName := fmt.Sprintf("mv_refresh_%d_%d", mv.Meta().DBID, mv.Meta().ID)
			mlogName := "$mlog$mv_oop_queue"
			alterSQL := "alter materialized view log on mv_oop_queue add column (s)"
			if stage == "unrelated" {
				tk.MustExec("create table t_oop_unrelated (a int, b int)")
				tk.MustExec("create materialized view log on t_oop_unrelated (a)")
				mlogName = "$mlog$t_oop_unrelated"
				alterSQL = "alter materialized view log on t_oop_unrelated add column (b)"
			} else if stage == "ordinary" {
				tk.MustExec("create table t_oop_ordinary (a int)")
				mlogName = "t_oop_ordinary"
				alterSQL = "alter table t_oop_ordinary add column b int"
			}
			tkDDL := newMViewTestKit(t, store)
			tkDDL.MustExec("use test")
			tkRefresh := newMViewTestKit(t, store)
			tkRefresh.MustExec("use test")

			ddlHeld, releaseDDL := make(chan struct{}), make(chan struct{})
			buildHeld, releaseBuild := make(chan struct{}), make(chan struct{})
			paused, blocked := make(chan struct{}), make(chan struct{})
			ddlDone, refreshDone := make(chan error, 1), make(chan error, 1)
			var ddlID, refreshDDLID atomic.Int64
			var holdDDLOnce, holdBuildOnce, pausedOnce, blockedOnce atomic.Bool
			ddlStarted, ddlFinished, refreshStarted, refreshFinished := false, false, false, false
			release := func(ch chan struct{}) {
				select {
				case <-ch:
				default:
					close(ch)
				}
			}
			defer func() {
				release(releaseDDL)
				release(releaseBuild)
				if ddlStarted && !ddlFinished {
					_, _ = ddl.CancelJobs(context.Background(), tk.Session(), []int64{ddlID.Load()})
					select {
					case <-ddlDone:
					case <-time.After(15 * time.Second):
						t.Error("timeout cleaning up ADD COLUMN")
					}
				}
				if refreshStarted && !refreshFinished {
					select {
					case <-refreshDone:
					case <-time.After(15 * time.Second):
						t.Error("timeout cleaning up OOP refresh")
					}
				}
			}()
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterWaitSchemaSynced", func(job *model.Job) {
				if job.TableName == mlogName && job.SchemaState == model.StateWriteOnly && holdDDLOnce.CompareAndSwap(false, true) {
					ddlID.Store(job.ID)
					close(ddlHeld)
					<-releaseDDL
				}
			})
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterDeliveryJob", func(job *model.JobW) {
				if job != nil && job.ID == ddlID.Load() && job.IsPaused() && pausedOnce.CompareAndSwap(false, true) {
					close(paused)
				}
			})
			refreshDDLType := model.ActionCreateMaterializedViewShadow
			isCutover := stage == "cutover" || stage == "running_cutover"
			if isCutover {
				refreshDDLType = model.ActionMViewRefreshOutOfPlaceCutover
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewOutOfPlaceAfterBuildDataLoad", func(uint64) {
					if holdBuildOnce.CompareAndSwap(false, true) {
						close(buildHeld)
						<-releaseBuild
					}
				})
			} else if stage == "ordinary" {
				refreshDDLType = model.ActionAddColumn
			}
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterCheckJobRunnable", func(job *model.Job, runnable bool) {
				if job.Type == refreshDDLType && job.SchemaID == mv.Meta().DBID {
					refreshDDLID.Store(job.ID)
					if !runnable && blockedOnce.CompareAndSwap(false, true) {
						close(blocked)
					}
				}
			})
			startRefresh := func() {
				refreshStarted = true
				go func() {
					sql := "refresh materialized view mv_oop_queue complete out of place"
					if stage == "ordinary" {
						sql = "alter table t_oop_ordinary add column c int"
					}
					refreshDone <- tkRefresh.ExecToErr(sql)
				}()
			}
			if isCutover {
				startRefresh()
				select {
				case <-buildHeld:
				case <-time.After(15 * time.Second):
					t.Fatal("timeout waiting for shadow data load")
				}
			}
			ddlStarted = true
			go func() { ddlDone <- tkDDL.ExecToErr(alterSQL) }()
			select {
			case <-ddlHeld:
			case <-time.After(15 * time.Second):
				t.Fatal("timeout waiting for ADD COLUMN")
			}
			if stage != "unrelated" {
				if isCutover {
					release(releaseBuild)
				} else {
					startRefresh()
				}
				select {
				case <-blocked:
				case <-time.After(15 * time.Second):
					t.Fatal("timeout waiting for OOP DDL to queue")
				}
				select {
				case err := <-refreshDone:
					refreshFinished = true
					t.Fatalf("OOP must wait for a running DDL: %v", err)
				case <-time.After(200 * time.Millisecond):
				}
			}
			pauseDDL := stage != "running_shadow" && stage != "running_cutover"
			if pauseDDL {
				errs, err := ddl.PauseJobs(context.Background(), tk.Session(), []int64{ddlID.Load()})
				require.NoError(t, err)
				require.Len(t, errs, 1)
				require.NoError(t, errs[0])
				release(releaseDDL)
				select {
				case <-paused:
				case <-time.After(15 * time.Second):
					t.Fatal("timeout waiting for ADD COLUMN to pause")
				}
			}
			if stage == "unrelated" {
				startRefresh()
			}
			resumeDDL := func() {
				if pauseDDL {
					errs, err := ddl.ResumeJobs(context.Background(), tk.Session(), []int64{ddlID.Load()})
					require.NoError(t, err)
					require.Len(t, errs, 1)
					require.NoError(t, errs[0])
				}
				release(releaseDDL)
				select {
				case err := <-ddlDone:
					ddlFinished = true
					require.NoError(t, err)
				case <-time.After(15 * time.Second):
					t.Fatal("timeout waiting for ADD COLUMN completion")
				}
			}
			if stage != "unrelated" {
				require.Zero(t, tk.Session().IsUsedAdvisoryLock(lockName), "queued OOP DDL must not hold the refresh lock")
				if stage != "ordinary" && stage != "short_wait" {
					// FAST can advance the old MV while OOP waits for either a
					// running or paused dependency. Cutover must reject that stale build.
					tk.MustExec("refresh materialized view mv_oop_queue fast")
					tk.MustQuery("select * from mv_oop_queue order by a").Check(testkit.Rows("1 10 1", "2 20 1"))
				}
				resumeDDL()
			}
			select {
			case err := <-refreshDone:
				refreshFinished = true
				if !isCutover {
					require.NoError(t, err)
				} else {
					require.ErrorContains(t, err, "stale LAST_SUCCESS_READ_TSO")
					historyJob, err := ddl.GetHistoryJobByID(tk.Session(), refreshDDLID.Load())
					require.NoError(t, err)
					require.NotNil(t, historyJob)
					require.Equal(t, model.JobStateCancelled, historyJob.State)
					tk.MustQuery("select * from mv_oop_queue order by a").Check(testkit.Rows("1 10 1", "2 20 1"))
				}
			case <-time.After(15 * time.Second):
				t.Fatal("OOP did not finish after ADD COLUMN resumed")
			}
			require.Equal(t, uint64(0), tk.Session().IsUsedAdvisoryLock(lockName))
			if stage != "ordinary" {
				tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_ddl_job where type = %d", refreshDDLType)).Check(testkit.Rows("0"))
			}
			tk.MustQuery("show tables like '\\_\\_mv\\_shadow\\_%'").Check(testkit.Rows())
			tk.MustExec("refresh materialized view mv_oop_queue fast")
			tk.MustQuery("select * from mv_oop_queue order by a").Check(testkit.Rows("1 10 1", "2 20 1"))
			if !ddlFinished {
				resumeDDL()
			}
			if isCutover {
				tkRefresh.MustExec("refresh materialized view mv_oop_queue complete out of place")
			}
			tk.MustQuery("select * from mv_oop_queue order by a").Check(testkit.Rows("1 10 1", "2 20 1"))
		})
	}
}
