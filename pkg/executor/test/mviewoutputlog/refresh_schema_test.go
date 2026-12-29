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
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/stretchr/testify/require"
)

func TestMaterializedViewRefreshCompleteInPlaceRejectsMLog(t *testing.T) {
	for _, schemaUpdate := range []string{"current", "before_begin", "after_begin"} {
		t.Run(schemaUpdate, func(t *testing.T) {
			store, dom := testkit.CreateMockStoreAndDomain(t)
			tk := newMViewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table t (a int not null, b int not null)")
			tk.MustExec("insert into t values (1, 10), (2, 20)")
			tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")
			tk.MustExec("create materialized view mv (a, s, cnt) refresh fast as select a, sum(b), count(1) from t group by a")
			oldIS := dom.InfoSchema()
			testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/infoschema/issyncer/disableOnTickReload", "return(true)")
			tk.MustExec("create materialized view log on mv (a, s, cnt)")
			tk.MustExec("insert into t values (3, 30)")
			const reloadFailure = "github.com/pingcap/tidb/pkg/infoschema/issyncer/ErrorMockReloadFailed"
			testfailpoint.Enable(t, reloadFailure, "return(true)")
			require.ErrorContains(t, dom.Reload(), "mock reload failed")
			if schemaUpdate != "current" {
				currentIS := dom.InfoSchema()
				dom.InfoCache().Upsert(oldIS, 0)
				updateSchema := func() { dom.InfoCache().Upsert(currentIS, 0) }
				if schemaUpdate == "before_begin" {
					testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewAfterAcquireAdvisoryLock", updateSchema)
				} else {
					// BEGIN captures the old schema. The first target access must
					// acquire MDL and check the newer table metadata instead.
					testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewAfterBegin", updateSchema)
				}
			}
			err := tk.ExecToErr("refresh materialized view mv complete in place")
			require.ErrorContains(t, err, "complete IN PLACE is not supported")
			require.ErrorContains(t, err, "with a materialized view log")
			tk.MustQuery("select a, s, cnt from mv order by a").Check(testkit.Rows("1 10 1", "2 20 1"))
		})
	}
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
				const reloadFailure = "github.com/pingcap/tidb/pkg/infoschema/issyncer/ErrorMockReloadFailed"
				testfailpoint.Enable(t, reloadFailure, "return(true)")
				require.ErrorContains(t, dom.Reload(), "mock reload failed")
				dom.InfoCache().Upsert(oldIS, 0)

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
			// Drain any in-flight reload before rewinding the cache. The failure
			// also blocks subsequent ticker and global-version reloads until entry.
			const reloadFailure = "github.com/pingcap/tidb/pkg/infoschema/issyncer/ErrorMockReloadFailed"
			testfailpoint.Enable(t, reloadFailure, "return(true)")
			require.ErrorContains(t, dom.Reload(), "mock reload failed")
			if scenario != "current" {
				require.Greater(t, dom.InfoSchema().SchemaMetaVersion(), oldIS.SchemaMetaVersion())
				dom.InfoCache().Upsert(oldIS, 0)
			}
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

func TestMaterializedViewRefreshCreateMLogConflict(t *testing.T) {
	for _, tc := range []struct {
		mode     string
		rollback bool
	}{
		{"fast", false},
		{"complete delta apply", false},
		{"complete in place", false},
		{"complete in place", true},
		{"complete out of place", false},
	} {
		t.Run(fmt.Sprintf("%s/rollback=%t", tc.mode, tc.rollback), func(t *testing.T) {
			store, dom := testkit.CreateMockStoreAndDomain(t)
			tk := newMViewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table t_mlog_refresh (a int not null, b int not null)")
			tk.MustExec("insert into t_mlog_refresh values (1, 10)")
			tk.MustExec("create materialized view log on t_mlog_refresh (a, b)")
			tk.MustExec("create materialized view mv_mlog_refresh (a, s, cnt) refresh fast as select a, sum(b), count(1) from t_mlog_refresh group by a")
			tk.MustExec("insert into t_mlog_refresh values (2, 20)")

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
			if tc.mode == "complete out of place" {
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewOutOfPlaceAfterBuildDataLoad", func(uint64) { pause() })
			} else {
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/executor/refreshMaterializedViewAfterDataChanges", pause)
			}
			if tc.rollback {
				testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/mockRefreshMaterializedViewErrorAfterDataChanges", `return("rollback refresh for lock test")`)
			}
			var createAttempts atomic.Int32
			var cancelled atomic.Bool
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRunOneJobStep", func(job *model.Job) {
				if job.Type == model.ActionCreateMaterializedViewLog && job.TableName == "$mlog$mv_mlog_refresh" {
					createAttempts.Add(1)
					cancelled.Store(job.IsCancelled())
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
			select {
			case err := <-ddlDone:
				ddlFinished = true
				require.True(t, exeerrors.ErrMVAdvisoryLockConflict.Equal(err), "%v", err)
				require.ErrorContains(t, err, "materialized view refresh is running")
				require.ErrorContains(t, err, "please retry later")
			case <-time.After(15 * time.Second):
				t.Fatal("CREATE MLog must terminate while refresh still holds its lock")
			}
			require.EqualValues(t, 1, createAttempts.Load(), "lock conflict must not retry the same job")
			require.True(t, cancelled.Load())
			tk.MustQuery("show tables like '$mlog$mv_mlog_refresh'").Check(testkit.Rows())
			release()
			select {
			case err := <-refreshDone:
				refreshFinished = true
				if tc.rollback {
					require.ErrorContains(t, err, "rollback refresh for lock test")
				} else {
					require.NoError(t, err, "OOP cutover must remain runnable after CREATE MLog is cancelled")
				}
			case <-time.After(15 * time.Second):
				t.Fatal("timeout waiting for refresh completion")
			}
			if tc.rollback {
				tk.MustQuery("select * from mv_mlog_refresh order by a").Check(testkit.Rows("1 10 1"))
			} else {
				tk.MustQuery("select * from mv_mlog_refresh order by a").Check(testkit.Rows("1 10 1", "2 20 1"))
			}
			// A new user retry succeeds after refresh releases its lock, including
			// after OOP cutover has replaced the MV's table ID.
			tk.MustExec("create materialized view log on mv_mlog_refresh (a, s, cnt)")
			mv, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_mlog_refresh"))
			require.NoError(t, err)
			mlog, ok := dom.InfoSchema().TableByID(context.Background(), mv.Meta().MaterializedViewBase.MLogID)
			require.True(t, ok)
			require.Equal(t, mv.Meta().ID, mlog.Meta().MaterializedViewLog.BaseTableID)
			tk.MustQuery("show tables like '\\_\\_mv\\_shadow\\_%'").Check(testkit.Rows())
		})
	}
}
