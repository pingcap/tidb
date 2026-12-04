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

package mviewoutputlog

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/stretchr/testify/require"
)

func TestMaterializedViewRefreshCompleteInPlaceRejectsMLog(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (2, 20)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv (a, s, cnt) refresh fast as select a, sum(b), count(1) from t group by a")
	tk.MustExec("create materialized view log on mv (a, s, cnt)")
	tk.MustExec("insert into t values (3, 30)")

	err := tk.ExecToErr("refresh materialized view mv complete in place")
	require.ErrorContains(t, err, "complete IN PLACE is not supported")
	require.ErrorContains(t, err, "with a materialized view log")
	tk.MustQuery("select a, s, cnt from mv order by a").Check(testkit.Rows("1 10 1", "2 20 1"))
}

func TestMaterializedViewRefreshStaleSchema(t *testing.T) {
	t.Run("non_oop", func(t *testing.T) {
		for _, mode := range []string{"fast", "complete delta apply", "complete in place"} {
			t.Run(mode, func(t *testing.T) {
				store, dom := testkit.CreateMockStoreAndDomain(t)
				tk := newMViewTestKit(t, store)
				tk.MustExec("use test")
				tk.MustExec("create table t_schema (a int not null, b int not null)")
				tk.MustExec("insert into t_schema values (1, 10)")
				tk.MustExec("create materialized view log on t_schema (a, b)")
				tk.MustExec("create materialized view mv_schema (a, s, cnt) as select a, sum(b), count(1) from t_schema group by a")
				tk.MustExec("insert into t_schema values (2, 20)")
				testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/infoschema/issyncer/disableOnTickReload", "return(true)")
				oldIS := dom.InfoSchema()
				tk.MustExec("alter table t_schema add column c int")
				dom.InfoCache().Upsert(oldIS, 0)
				testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/infoschema/issyncer/ErrorMockReloadFailed", "return(true)")

				tk.MustExec("refresh materialized view mv_schema " + mode)
				tk.MustQuery("select * from mv_schema order by a").Check(testkit.Rows("1 10 1", "2 20 1"))
			})
		}
	})

	for _, scenario := range []string{
		"current", "unrelated", "source_column", "input_mlog_columns", "output_mlog_columns",
		"new_output_mlog", "source_oop", "index",
	} {
		t.Run("oop/"+scenario, func(t *testing.T) {
			store, dom := testkit.CreateMockStoreAndDomain(t)
			tk := newMViewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table t_schema (a int not null, b int not null)")
			tk.MustExec("insert into t_schema values (1, 10)")
			tk.MustExec("create materialized view log on t_schema (a, b)")
			tk.MustExec("create materialized view mv_schema (a, s, cnt) as select a, sum(b), count(1) from t_schema group by a")
			tk.MustExec("insert into t_schema values (2, 20)")
			refreshSQL := "refresh materialized view mv_schema complete out of place"
			switch scenario {
			case "input_mlog_columns":
				tk.MustExec("alter table t_schema add column c int")
			case "output_mlog_columns":
				tk.MustExec("create materialized view log on mv_schema (a)")
			case "source_oop":
				tk.MustExec("create materialized view log on mv_schema (a, s, cnt)")
				tk.MustExec("create materialized view mv_child (a, s, cnt) as select a, s, count(1) from mv_schema group by a, s")
				refreshSQL = "refresh materialized view mv_child complete out of place"
			}
			const disableReload = "github.com/pingcap/tidb/pkg/infoschema/issyncer/disableOnTickReload"
			testfailpoint.Enable(t, disableReload, "return(true)")
			oldIS := dom.InfoSchema()
			switch scenario {
			case "unrelated":
				tk.MustExec("create table schema_bump (a int)")
			case "source_column":
				tk.MustExec("alter table t_schema add column c int")
			case "input_mlog_columns":
				tk.MustExec("alter materialized view log on t_schema add (c)")
			case "output_mlog_columns":
				tk.MustExec("alter materialized view log on mv_schema add (s)")
			case "new_output_mlog":
				tk.MustExec("create materialized view log on mv_schema (a, s, cnt)")
			case "source_oop":
				tk.MustExec("refresh materialized view mv_schema complete out of place")
			case "index":
				tk.MustExec("create index idx_new on mv_schema (s)")
			}
			if scenario != "current" {
				require.Greater(t, dom.InfoSchema().SchemaMetaVersion(), oldIS.SchemaMetaVersion())
				dom.InfoCache().Upsert(oldIS, 0)
			}
			const reloadFailure = "github.com/pingcap/tidb/pkg/infoschema/issyncer/ErrorMockReloadFailed"
			testfailpoint.Enable(t, reloadFailure, "return(true)")
			var entryReached atomic.Bool
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewAfterInsertRefreshHistRunning", func() {
				if entryReached.CompareAndSwap(false, true) {
					// Entry must not force a reload. The shadow/cutover DDLs still
					// require ordinary schema synchronization afterwards.
					testfailpoint.Disable(t, reloadFailure)
					testfailpoint.Disable(t, disableReload)
				}
			})

			err := tk.ExecToErr(refreshSQL)
			require.True(t, entryReached.Load(), "stale schema must not force an entry reload: %v", err)
			switch scenario {
			case "new_output_mlog", "source_oop", "index":
				// The captured MV definition is stale. Cutover must reject the
				// shadow rather than overwrite the intervening metadata change.
				require.ErrorContains(t, err, "stale old materialized view revision")
				tk.MustExec(refreshSQL)
			default:
				require.NoError(t, err)
			}
			tk.MustQuery("select * from mv_schema order by a").Check(testkit.Rows("1 10 1", "2 20 1"))
			if scenario == "source_oop" {
				tk.MustQuery("select * from mv_child order by a").Check(testkit.Rows("1 10 1", "2 20 1"))
			}
			if scenario == "index" {
				tk.MustQuery("select index_name from information_schema.statistics where table_schema='test' and table_name='mv_schema' and index_name='idx_new'").Check(testkit.Rows("idx_new"))
			}
			if scenario == "output_mlog_columns" {
				tk.MustExec("insert into t_schema values (3, 30)")
				tk.MustExec("refresh materialized view mv_schema fast")
				tk.MustQuery("select a, s from `$mlog$mv_schema`").Check(testkit.Rows("3 30"))
			}
			tk.MustQuery("show tables like '\\_\\_mv\\_shadow\\_%'").Check(testkit.Rows())
		})
	}
}

func TestMaterializedViewRefreshConcurrentCreateMLog(t *testing.T) {
	for _, tc := range []struct {
		mode       string
		rollback   bool
		pauseStage string
		reject     bool
	}{
		{"fast", false, "after_data", false},
		{"complete delta apply", false, "after_data", false},
		{"complete in place", false, "after_data", false},
		{"complete in place", true, "after_data", false},
		{"complete out of place", false, "after_data", false},
		{"complete in place", false, "before_begin", true},
		{"complete in place", false, "after_begin", true},
		{"complete in place", false, "after_target_mdl", false},
	} {
		t.Run(fmt.Sprintf("%s/rollback=%t/%s", tc.mode, tc.rollback, tc.pauseStage), func(t *testing.T) {
			store, dom := testkit.CreateMockStoreAndDomain(t)
			tk := newMViewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table t_mlog_refresh (a int not null, b int not null)")
			tk.MustExec("insert into t_mlog_refresh values (1, 10)")
			tk.MustExec("create materialized view log on t_mlog_refresh (a, b)")
			tk.MustExec("create materialized view mv_mlog_refresh (a, s, cnt) refresh fast as select a, sum(b), count(1) from t_mlog_refresh group by a")
			tk.MustExec("insert into t_mlog_refresh values (2, 20)")
			mv, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_mlog_refresh"))
			require.NoError(t, err)
			progressSQL := fmt.Sprintf("select LAST_SUCCESS_READ_TSO from mysql.tidb_mview_refresh_info where MVIEW_ID = %d", mv.Meta().ID)
			beforeReadTSO := tk.MustQuery(progressSQL).Rows()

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
			switch tc.pauseStage {
			case "before_begin":
				pauseFailpoint = "github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewAfterAcquireAdvisoryLock"
			case "after_begin":
				pauseFailpoint = "github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewAfterBegin"
			case "after_target_mdl":
				pauseFailpoint = "github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewCompleteInPlaceAfterAcquireMDL"
			}
			if tc.mode == "complete out of place" {
				pauseFailpoint = "github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewOutOfPlaceAfterBuildDataLoad"
				testfailpoint.EnableCall(t, pauseFailpoint, func(uint64) { pause() })
			} else {
				testfailpoint.EnableCall(t, pauseFailpoint, pause)
			}
			if tc.rollback {
				testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/mockRefreshMaterializedViewErrorAfterDataChanges", `return("rollback refresh for lock test")`)
			}
			schemaSync := make(chan struct{})
			var syncSignalled atomic.Bool
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeWaitSchemaSynced", func(job *model.Job, ver int64) {
				if job.Type == model.ActionCreateMaterializedViewLog && job.TableName == "$mlog$mv_mlog_refresh" && ver != 0 && syncSignalled.CompareAndSwap(false, true) {
					close(schemaSync)
				}
			})
			tkRefresh := newMViewTestKit(t, store)
			tkRefresh.MustExec("use test")
			refreshDone := make(chan error, 1)
			go func() { refreshDone <- tkRefresh.ExecToErr("refresh materialized view mv_mlog_refresh " + tc.mode) }()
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
			ddlDone := make(chan error, 1)
			go func() { ddlDone <- tk.ExecToErr("create materialized view log on mv_mlog_refresh (a, s, cnt)") }()
			ddlFinished := false
			defer func() {
				release()
				if !ddlFinished {
					select {
					case <-ddlDone:
					case <-time.After(15 * time.Second):
						t.Error("timeout cleaning up CREATE MLog")
					}
				}
			}()
			if tc.mode == "complete out of place" {
				select {
				case err := <-ddlDone:
					ddlFinished = true
					require.NoError(t, err)
				case <-time.After(15 * time.Second):
					t.Fatal("CREATE MLog must finish while the shadow build is paused")
				}
			} else {
				select {
				case <-schemaSync:
				case err := <-ddlDone:
					ddlFinished = true
					t.Fatalf("CREATE MLog finished before reaching MDL synchronization: %v", err)
				case <-time.After(15 * time.Second):
					t.Fatal("timeout waiting for CREATE MLog schema sync")
				}
				select {
				case err := <-ddlDone:
					ddlFinished = true
					t.Fatalf("CREATE MLog must wait for the refresh transaction's MDL: %v", err)
				case <-time.After(500 * time.Millisecond):
				}
				if tc.reject || tc.pauseStage == "after_target_mdl" {
					// The output log is visible to a new target access even while
					// CREATE waits for the outer refresh statement's MDL.
					require.Eventually(t, func() bool {
						current, ok := dom.InfoSchema().TableByID(context.Background(), mv.Meta().ID)
						return ok && current.Meta().MaterializedViewBase != nil && current.Meta().MaterializedViewBase.MLogID != 0
					}, 15*time.Second, 10*time.Millisecond)
				}
			}
			release()
			select {
			case err := <-refreshDone:
				refreshFinished = true
				if tc.reject {
					require.ErrorContains(t, err, "complete IN PLACE is not supported")
					require.ErrorContains(t, err, "with a materialized view log")
				} else if tc.rollback {
					require.ErrorContains(t, err, "rollback refresh for lock test")
				} else if tc.mode == "complete out of place" {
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
					t.Fatal("timeout waiting for CREATE MLog completion")
				}
			}
			if tc.mode == "complete out of place" {
				tkRefresh.MustExec("refresh materialized view mv_mlog_refresh complete out of place")
			}
			if tc.rollback || tc.reject {
				tk.MustQuery("select * from mv_mlog_refresh order by a").Check(testkit.Rows("1 10 1"))
			} else {
				tk.MustQuery("select * from mv_mlog_refresh order by a").Check(testkit.Rows("1 10 1", "2 20 1"))
			}
			if tc.reject {
				require.Equal(t, beforeReadTSO, tk.MustQuery(progressSQL).Rows())
			}
			mv, err = dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_mlog_refresh"))
			require.NoError(t, err)
			mlog, ok := dom.InfoSchema().TableByID(context.Background(), mv.Meta().MaterializedViewBase.MLogID)
			require.True(t, ok)
			require.Equal(t, mv.Meta().ID, mlog.Meta().MaterializedViewLog.BaseTableID)
			if tc.mode == "complete in place" {
				tk.MustQuery("select a, s, cnt from `$mlog$mv_mlog_refresh`").Check(testkit.Rows())
			}
			if tc.reject || tc.pauseStage == "after_target_mdl" {
				tk.MustExec("insert into t_mlog_refresh values (3, 30)")
				tkRefresh.MustExec("refresh materialized view mv_mlog_refresh fast")
				tk.MustQuery("select * from mv_mlog_refresh order by a").Check(testkit.Rows("1 10 1", "2 20 1", "3 30 1"))
				if tc.reject {
					tk.MustQuery("select a, s, cnt from `$mlog$mv_mlog_refresh` order by a").Check(testkit.Rows("2 20 1", "3 30 1"))
				} else {
					tk.MustQuery("select a, s, cnt from `$mlog$mv_mlog_refresh`").Check(testkit.Rows("3 30 1"))
				}
			}
			tk.MustQuery("show tables like '\\_\\_mv\\_shadow\\_%'").Check(testkit.Rows())
		})
	}
}
