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

package materializedview_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/stretchr/testify/require"
)

func TestDropOrTruncateTableRecheckMaterializedViewConstraints(t *testing.T) {
	tests := []struct {
		name                string
		ddl                 string
		op                  string
		afterCheckFailpoint string
	}{
		{
			name:                "drop table",
			ddl:                 "drop table t_drop_or_truncate_mlog_recheck",
			op:                  "DROP TABLE",
			afterCheckFailpoint: "github.com/pingcap/tidb/pkg/ddl/afterCheckDropTableMaterializedViewConstraints",
		},
		{
			name:                "truncate table",
			ddl:                 "truncate table t_drop_or_truncate_mlog_recheck",
			op:                  "TRUNCATE TABLE",
			afterCheckFailpoint: "github.com/pingcap/tidb/pkg/ddl/afterCheckTruncateTableMaterializedViewConstraints",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store, dom := testkit.CreateMockStoreAndDomain(t)
			tk := newMViewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table t_drop_or_truncate_mlog_recheck (a int)")

			const baseTableName = "t_drop_or_truncate_mlog_recheck"
			baseTable, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr(baseTableName))
			require.NoError(t, err)
			baseTableID := baseTable.Meta().ID
			mlogTableName := model.MaterializedViewLogTableName(ast.NewCIStr(baseTableName))

			createStartedCh := make(chan struct{})
			allowCreateCh := make(chan struct{})
			var createStartedOnce sync.Once
			var allowCreateOnce sync.Once
			allowCreate := func() {
				allowCreateOnce.Do(func() {
					close(allowCreateCh)
				})
			}
			t.Cleanup(allowCreate)
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
				if job.Type != model.ActionCreateMaterializedViewLog || job.TableName != mlogTableName.L {
					return
				}
				createStartedOnce.Do(func() {
					close(createStartedCh)
				})
				<-allowCreateCh
			})

			createErrCh := make(chan error, 1)
			go func() {
				tkCreate := newMViewTestKit(t, store)
				tkCreate.MustExec("use test")
				createErrCh <- tkCreate.ExecToErr("create materialized view log on t_drop_or_truncate_mlog_recheck (a)")
			}()
			select {
			case <-createStartedCh:
			case <-time.After(10 * time.Second):
				t.Fatal("timeout waiting for CREATE MATERIALIZED VIEW LOG worker")
			}

			entryCheckDoneCh := make(chan struct{})
			var entryCheckDoneOnce sync.Once
			testfailpoint.EnableCall(t, tt.afterCheckFailpoint, func(tableID int64) {
				if tableID == baseTableID {
					entryCheckDoneOnce.Do(func() {
						close(entryCheckDoneCh)
					})
				}
			})
			ddlErrCh := make(chan error, 1)
			go func() {
				tkDDL := newMViewTestKit(t, store)
				tkDDL.MustExec("use test")
				ddlErrCh <- tkDDL.ExecToErr(tt.ddl)
			}()
			select {
			case <-entryCheckDoneCh:
			case <-time.After(10 * time.Second):
				t.Fatal("timeout waiting for DDL materialized view constraint precheck")
			}

			allowCreate()
			select {
			case err := <-createErrCh:
				require.NoError(t, err)
			case <-time.After(10 * time.Second):
				t.Fatal("timeout waiting for CREATE MATERIALIZED VIEW LOG")
			}
			select {
			case err := <-ddlErrCh:
				require.ErrorContains(t, err, tt.op+" on base table with materialized view log")
			case <-time.After(10 * time.Second):
				t.Fatal("timeout waiting for DDL job")
			}

			is := dom.InfoSchema()
			baseTable, err = is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr(baseTableName))
			require.NoError(t, err)
			require.Equal(t, baseTableID, baseTable.Meta().ID)
			require.NotNil(t, baseTable.Meta().MaterializedViewBase)
			mlogTable, ok := is.TableByID(context.Background(), baseTable.Meta().MaterializedViewBase.MLogID)
			require.True(t, ok)
			require.NotNil(t, mlogTable.Meta().MaterializedViewLog)
			require.Equal(t, baseTableID, mlogTable.Meta().MaterializedViewLog.BaseTableID)
		})
	}
}

func TestDropMaterializedViewRefreshInfoFailureRollsBackMetadata(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_drop_mv_atomic (a int)")
	tk.MustExec("create materialized view log on t_drop_mv_atomic (a)")
	tk.MustExec("create materialized view mv_drop_atomic (a, cnt) as select a, count(1) from t_drop_mv_atomic group by a")

	is := dom.InfoSchema()
	mvTable, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_drop_atomic"))
	require.NoError(t, err)
	mvID := mvTable.Meta().ID

	const cleanupErrFP = "github.com/pingcap/tidb/pkg/ddl/mockDeleteCreateMaterializedViewRefreshInfoErr"
	require.NoError(t, failpoint.Enable(cleanupErrFP, `1*return("mock refresh info delete error")`))
	defer func() { require.NoError(t, failpoint.Disable(cleanupErrFP)) }()

	retryStarted := make(chan struct{})
	allowRetry := make(chan struct{})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type == model.ActionDropMaterializedView && job.TableID == mvID && job.SchemaState == model.StateDeleteOnly && job.ErrorCount > 0 {
			select {
			case <-retryStarted:
			default:
				close(retryStarted)
			}
			<-allowRetry
		}
	})

	tkInspect := newMViewTestKit(t, store)
	tkInspect.MustExec("use test")
	dropErrCh := make(chan error, 1)
	go func() { dropErrCh <- tk.ExecToErr("drop materialized view mv_drop_atomic") }()

	select {
	case <-retryStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for DROP MATERIALIZED VIEW retry")
	}
	tkInspect.MustQuery("show tables like 'mv_drop_atomic'").Check(testkit.Rows("mv_drop_atomic"))
	tkInspect.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_info where mview_id = %d", mvID)).Check(testkit.Rows("1"))
	tkInspect.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_fast_refresh_source_info where MVIEW_ID = %d", mvID)).Check(testkit.Rows("1"))

	require.NoError(t, failpoint.Disable(cleanupErrFP))
	close(allowRetry)
	require.NoError(t, <-dropErrCh)
	tkInspect.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_fast_refresh_source_info where MVIEW_ID = %d", mvID)).Check(testkit.Rows("0"))
}

func TestDropMaterializedViewNotifyFailureRollsBackMetadata(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_drop_mv_notify_atomic (a int)")
	tk.MustExec("create materialized view log on t_drop_mv_notify_atomic (a)")
	tk.MustExec("create materialized view mv_drop_notify_atomic (a, cnt) as select a, count(1) from t_drop_mv_notify_atomic group by a")

	mvTable, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_drop_notify_atomic"))
	require.NoError(t, err)
	mvID := mvTable.Meta().ID

	const notifyErrFP = "github.com/pingcap/tidb/pkg/ddl/asyncNotifyEventError"
	require.NoError(t, failpoint.Enable(notifyErrFP, "1*return()"))
	defer func() { require.NoError(t, failpoint.Disable(notifyErrFP)) }()

	retryStarted := make(chan struct{})
	allowRetry := make(chan struct{})
	releaseRetry := func() {
		select {
		case <-allowRetry:
		default:
			close(allowRetry)
		}
	}
	defer releaseRetry()
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type != model.ActionDropMaterializedView || job.TableID != mvID || job.ErrorCount == 0 {
			return
		}
		select {
		case <-retryStarted:
		default:
			close(retryStarted)
		}
		<-allowRetry
	})

	tkInspect := newMViewTestKit(t, store)
	tkInspect.MustExec("use test")
	dropErrCh := make(chan error, 1)
	go func() { dropErrCh <- tk.ExecToErr("drop materialized view mv_drop_notify_atomic") }()

	select {
	case <-retryStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for DROP MATERIALIZED VIEW retry")
	}
	tkInspect.MustQuery("show tables like 'mv_drop_notify_atomic'").Check(testkit.Rows("mv_drop_notify_atomic"))
	tkInspect.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_info where mview_id = %d", mvID)).Check(testkit.Rows("1"))
	tkInspect.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_fast_refresh_source_info where MVIEW_ID = %d", mvID)).Check(testkit.Rows("1"))

	releaseRetry()
	require.NoError(t, <-dropErrCh)
	tkInspect.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_fast_refresh_source_info where MVIEW_ID = %d", mvID)).Check(testkit.Rows("0"))
}

func TestDropDatabaseMViewInfoFailureRollsBackMetadata(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)

	const dbName = "mv_drop_db_atomic"
	tk.MustExec("create database " + dbName)
	tk.MustExec("use " + dbName)
	tk.MustExec("create table t (a int)")
	tk.MustExec("create materialized view log on t (a)")
	tk.MustExec("create materialized view mv (a, cnt) as select a, count(1) from t group by a")

	is := dom.InfoSchema()
	dbInfo, ok := is.SchemaByName(ast.NewCIStr(dbName))
	require.True(t, ok)
	mvTable, err := is.TableByName(context.Background(), ast.NewCIStr(dbName), ast.NewCIStr("mv"))
	require.NoError(t, err)
	mlogTable, err := is.TableByName(context.Background(), ast.NewCIStr(dbName), ast.NewCIStr("$mlog$t"))
	require.NoError(t, err)
	mvID := mvTable.Meta().ID
	mlogID := mlogTable.Meta().ID

	const cleanupErrFP = "github.com/pingcap/tidb/pkg/ddl/mockDeleteCreateMaterializedViewRefreshInfoErr"
	require.NoError(t, failpoint.Enable(cleanupErrFP, `1*return("mock refresh info delete error")`))
	defer func() { require.NoError(t, failpoint.Disable(cleanupErrFP)) }()

	retryStarted := make(chan struct{})
	allowRetry := make(chan struct{})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type == model.ActionDropSchema && job.SchemaState == model.StateDeleteOnly && job.ErrorCount > 0 {
			select {
			case <-retryStarted:
			default:
				close(retryStarted)
			}
			<-allowRetry
		}
	})

	tkInspect := newMViewTestKit(t, store)
	dropErrCh := make(chan error, 1)
	go func() { dropErrCh <- tk.ExecToErr("drop database " + dbName) }()

	select {
	case <-retryStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for DROP DATABASE retry")
	}
	tkInspect.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_info where mview_id = %d", mvID)).Check(testkit.Rows("1"))
	tkInspect.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_fast_refresh_source_info where mview_id = %d", mvID)).Check(testkit.Rows("1"))
	tkInspect.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mlog_purge_info where mlog_id = %d", mlogID)).Check(testkit.Rows("1"))
	require.NoError(t, kv.RunInNewTxn(context.Background(), store, false, func(_ context.Context, txn kv.Transaction) error {
		persistedDBInfo, err := meta.NewReader(txn).GetDatabase(dbInfo.ID)
		require.NoError(t, err)
		require.NotNil(t, persistedDBInfo)
		return nil
	}))

	require.NoError(t, failpoint.Disable(cleanupErrFP))
	close(allowRetry)
	require.NoError(t, <-dropErrCh)
	tkInspect.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_info where mview_id = %d", mvID)).Check(testkit.Rows("0"))
	tkInspect.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_fast_refresh_source_info where mview_id = %d", mvID)).Check(testkit.Rows("0"))
	tkInspect.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mlog_purge_info where mlog_id = %d", mlogID)).Check(testkit.Rows("0"))
	require.NoError(t, kv.RunInNewTxn(context.Background(), store, false, func(_ context.Context, txn kv.Transaction) error {
		persistedDBInfo, err := meta.NewReader(txn).GetDatabase(dbInfo.ID)
		require.NoError(t, err)
		require.Nil(t, persistedDBInfo)
		return nil
	}))
}

func TestDropDatabaseNotifyFailureRollsBackMViewMetadata(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)

	const dbName = "mv_drop_db_notify_atomic"
	tk.MustExec("create database " + dbName)
	tk.MustExec("use " + dbName)
	tk.MustExec("create table t (a int)")
	tk.MustExec("create materialized view log on t (a)")
	tk.MustExec("create materialized view mv (a, cnt) as select a, count(1) from t group by a")

	is := dom.InfoSchema()
	dbInfo, ok := is.SchemaByName(ast.NewCIStr(dbName))
	require.True(t, ok)
	mvTable, err := is.TableByName(context.Background(), ast.NewCIStr(dbName), ast.NewCIStr("mv"))
	require.NoError(t, err)
	mlogTable, err := is.TableByName(context.Background(), ast.NewCIStr(dbName), ast.NewCIStr("$mlog$t"))
	require.NoError(t, err)
	mvID := mvTable.Meta().ID
	mlogID := mlogTable.Meta().ID

	const notifyErrFP = "github.com/pingcap/tidb/pkg/ddl/asyncNotifyEventError"
	require.NoError(t, failpoint.Enable(notifyErrFP, "1*return()"))
	defer func() { require.NoError(t, failpoint.Disable(notifyErrFP)) }()

	retryStarted := make(chan struct{})
	allowRetry := make(chan struct{})
	releaseRetry := func() {
		select {
		case <-allowRetry:
		default:
			close(allowRetry)
		}
	}
	defer releaseRetry()
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type != model.ActionDropSchema || job.SchemaID != dbInfo.ID || job.ErrorCount == 0 {
			return
		}
		select {
		case <-retryStarted:
		default:
			close(retryStarted)
		}
		<-allowRetry
	})

	tkInspect := newMViewTestKit(t, store)
	dropErrCh := make(chan error, 1)
	go func() { dropErrCh <- tk.ExecToErr("drop database " + dbName) }()

	select {
	case <-retryStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for DROP DATABASE retry")
	}
	tkInspect.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_info where mview_id = %d", mvID)).Check(testkit.Rows("1"))
	tkInspect.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_fast_refresh_source_info where mview_id = %d", mvID)).Check(testkit.Rows("1"))
	tkInspect.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mlog_purge_info where mlog_id = %d", mlogID)).Check(testkit.Rows("1"))
	require.NoError(t, kv.RunInNewTxn(context.Background(), store, false, func(_ context.Context, txn kv.Transaction) error {
		persistedDBInfo, err := meta.NewReader(txn).GetDatabase(dbInfo.ID)
		require.NoError(t, err)
		require.NotNil(t, persistedDBInfo)
		return nil
	}))

	releaseRetry()
	require.NoError(t, <-dropErrCh)
}

func TestDropMaterializedViewAndDatabaseCleanMViewState(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)

	const dbName = "mv_drop_cleanup"
	tk.MustExec("drop database if exists " + dbName)
	tk.MustExec("create database " + dbName)
	tk.MustExec("use " + dbName)
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (2, 20)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")

	is := dom.InfoSchema()
	mvTable, err := is.TableByName(context.Background(), ast.NewCIStr(dbName), ast.NewCIStr("mv"))
	require.NoError(t, err)
	mlogTable, err := is.TableByName(context.Background(), ast.NewCIStr(dbName), ast.NewCIStr("$mlog$t"))
	require.NoError(t, err)
	mvID := mvTable.Meta().ID
	mlogID := mlogTable.Meta().ID

	tk.MustExec(fmt.Sprintf(
		"insert into mysql.tidb_mview_refresh_alert (MVIEW_ID, MVIEW_SCHEMA, MVIEW_NAME, ALERT_LEVEL, LAST_SUCCESS_SNAPSHOT_TIME, UPDATE_TIME) values (%d, '%s', 'mv', 'warning', UTC_TIMESTAMP(), UTC_TIMESTAMP())",
		mvID, dbName,
	))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_info where mview_id = %d", mvID)).Check(testkit.Rows("1"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_fast_refresh_source_info where mview_id = %d", mvID)).Check(testkit.Rows("1"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mlog_purge_info where mlog_id = %d", mlogID)).Check(testkit.Rows("1"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_alert where mview_id = %d", mvID)).Check(testkit.Rows("1"))

	// Hold notifications until both individual DROP and DROP DATABASE have
	// committed. Late ALTER events must not leave rows for retired IDs.
	dom.DDLNotifier().Stop()
	tk.MustExec("alter materialized view mv refresh next date_add(now(), interval 2 hour)")
	tk.MustExec("alter materialized view log on t purge next date_add(now(), interval 2 hour)")
	tk.MustQuery("select count(*) from mysql.tidb_mvservice_schedule_sync_state where STATE='APPLIED'").Check(testkit.Rows("2"))
	tk.MustExec("drop materialized view mv")
	tk.MustQuery("select OBJECT_TYPE from mysql.tidb_mvservice_schedule_sync_state").Check(testkit.Rows("MLOG"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_info where mview_id = %d", mvID)).Check(testkit.Rows("0"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_fast_refresh_source_info where mview_id = %d", mvID)).Check(testkit.Rows("0"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_alert where mview_id = %d", mvID)).Check(testkit.Rows("0"))
	tk.MustExec("drop materialized view log on t")
	tk.MustQuery("select OBJECT_TYPE from mysql.tidb_mvservice_schedule_sync_state").Check(testkit.Rows())
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mlog_purge_info where mlog_id = %d", mlogID)).Check(testkit.Rows("0"))

	tk.MustExec("create materialized view log on t (a, b)")
	tk.MustExec("create materialized view mv (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	is = dom.InfoSchema()
	mvTable, err = is.TableByName(context.Background(), ast.NewCIStr(dbName), ast.NewCIStr("mv"))
	require.NoError(t, err)
	mlogTable, err = is.TableByName(context.Background(), ast.NewCIStr(dbName), ast.NewCIStr("$mlog$t"))
	require.NoError(t, err)
	mvID = mvTable.Meta().ID
	mlogID = mlogTable.Meta().ID
	tk.MustExec(fmt.Sprintf(
		"insert into mysql.tidb_mview_refresh_alert (MVIEW_ID, MVIEW_SCHEMA, MVIEW_NAME, ALERT_LEVEL, LAST_SUCCESS_SNAPSHOT_TIME, UPDATE_TIME) values (%d, '%s', 'mv', 'warning', UTC_TIMESTAMP(), UTC_TIMESTAMP())",
		mvID, dbName,
	))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_info where mview_id = %d", mvID)).Check(testkit.Rows("1"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_fast_refresh_source_info where mview_id = %d", mvID)).Check(testkit.Rows("1"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_alert where mview_id = %d", mvID)).Check(testkit.Rows("1"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mlog_purge_info where mlog_id = %d", mlogID)).Check(testkit.Rows("1"))
	tk.MustExec("alter materialized view mv refresh")
	tk.MustExec("alter materialized view log on t purge")
	tk.MustExec("drop database " + dbName)
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_info where mview_id = %d", mvID)).Check(testkit.Rows("0"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_fast_refresh_source_info where mview_id = %d", mvID)).Check(testkit.Rows("0"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_alert where mview_id = %d", mvID)).Check(testkit.Rows("0"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mlog_purge_info where mlog_id = %d", mlogID)).Check(testkit.Rows("0"))
	_, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr(dbName))
	require.False(t, ok)
	dom.DDLNotifier().OnBecomeOwner()
	defer dom.DDLNotifier().Stop()
	require.Eventually(t, func() bool {
		return len(tk.MustQuery("select 1 from mysql.tidb_ddl_notifier limit 1").Rows()) == 0
	}, 10*time.Second, 100*time.Millisecond)
	tk.MustQuery("select OBJECT_ID from mysql.tidb_mvservice_schedule_sync_state").Check(testkit.Rows())
}

func TestDropMaterializedViewCleansRefreshAlert(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_drop_alert_cleanup (a int not null, b int not null)")
	tk.MustExec("insert into t_drop_alert_cleanup values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t_drop_alert_cleanup (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv_drop_alert_cleanup (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t_drop_alert_cleanup group by a")

	is := dom.InfoSchema()
	mvTable, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_drop_alert_cleanup"))
	require.NoError(t, err)
	mvID := mvTable.Meta().ID
	tk.MustExec(fmt.Sprintf(
		"insert into mysql.tidb_mview_refresh_alert (MVIEW_ID, MVIEW_SCHEMA, MVIEW_NAME, ALERT_LEVEL, LAST_SUCCESS_SNAPSHOT_TIME, UPDATE_TIME) values (%d, 'test', 'mv_drop_alert_cleanup', 'warning', UTC_TIMESTAMP(), UTC_TIMESTAMP())",
		mvID,
	))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_alert where mview_id = %d", mvID)).
		Check(testkit.Rows("1"))

	tk.MustExec("drop materialized view mv_drop_alert_cleanup")
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_info where mview_id = %d", mvID)).
		Check(testkit.Rows("0"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_alert where mview_id = %d", mvID)).
		Check(testkit.Rows("0"))
	tk.MustExec("drop materialized view log on t_drop_alert_cleanup")
}

func TestDropDatabaseIgnoresRefreshAlertDeleteFailure(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)

	const dbName = "mv_drop_db_alert_delete_fail"
	tk.MustExec("drop database if exists " + dbName)
	tk.MustExec("create database " + dbName)
	tk.MustExec("use " + dbName)
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (2, 20)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")

	is := dom.InfoSchema()
	mvTable, err := is.TableByName(context.Background(), ast.NewCIStr(dbName), ast.NewCIStr("mv"))
	require.NoError(t, err)
	mvID := mvTable.Meta().ID
	tk.MustExec(fmt.Sprintf(
		"insert into mysql.tidb_mview_refresh_alert (MVIEW_ID, MVIEW_SCHEMA, MVIEW_NAME, ALERT_LEVEL, LAST_SUCCESS_SNAPSHOT_TIME, UPDATE_TIME) values (%d, '%s', 'mv', 'overdue', UTC_TIMESTAMP(), UTC_TIMESTAMP())",
		mvID,
		dbName,
	))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_alert where mview_id = %d", mvID)).
		Check(testkit.Rows("1"))

	const fp = "github.com/pingcap/tidb/pkg/ddl/mockDeleteCreateMaterializedViewRefreshAlertErr"
	require.NoError(t, failpoint.Enable(fp, `return("mock drop schema alert delete error")`))
	defer func() { require.NoError(t, failpoint.Disable(fp)) }()

	tk.MustExec("drop database " + dbName)
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_info where mview_id = %d", mvID)).
		Check(testkit.Rows("0"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_alert where mview_id = %d", mvID)).
		Check(testkit.Rows("1"))
}

func TestDropMaterializedViewIgnoresRefreshAlertDeleteFailure(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_drop_alert (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t_drop_alert (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv_drop_alert (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t_drop_alert group by a")

	is := dom.InfoSchema()
	mvTable, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_drop_alert"))
	require.NoError(t, err)
	mvID := mvTable.Meta().ID
	tk.MustExec(fmt.Sprintf(
		"insert into mysql.tidb_mview_refresh_alert (MVIEW_ID, MVIEW_SCHEMA, MVIEW_NAME, ALERT_LEVEL, LAST_SUCCESS_SNAPSHOT_TIME, UPDATE_TIME) values (%d, 'test', 'mv_drop_alert', 'warning', UTC_TIMESTAMP(), UTC_TIMESTAMP())",
		mvID,
	))

	const fp = "github.com/pingcap/tidb/pkg/ddl/mockDeleteCreateMaterializedViewRefreshAlertErr"
	require.NoError(t, failpoint.Enable(fp, `return("mock drop table alert delete error")`))
	defer func() { require.NoError(t, failpoint.Disable(fp)) }()
	tk.MustExec("drop materialized view mv_drop_alert")
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_info where mview_id = %d", mvID)).Check(testkit.Rows("0"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_alert where mview_id = %d", mvID)).Check(testkit.Rows("1"))
	tk.MustExec("drop materialized view log on t_drop_alert")
}

func TestDropMaterializedViewPrivilege(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_drop_mv_priv (a int)")
	tk.MustExec("create materialized view log on t_drop_mv_priv (a)")
	tk.MustExec("create materialized view mv_drop_priv (a, cnt) as select a, count(1) from t_drop_mv_priv group by a")

	tk.MustExec("create user 'u_drop_mv_select'@'%'")
	tk.MustExec("create user 'u_drop_mv_ok'@'%'")
	t.Cleanup(func() {
		tk.MustExec("drop user 'u_drop_mv_select'@'%'")
		tk.MustExec("drop user 'u_drop_mv_ok'@'%'")
	})
	tk.MustExec("grant select on test.mv_drop_priv to 'u_drop_mv_select'@'%'")
	tk.MustExec("grant drop on test.mv_drop_priv to 'u_drop_mv_ok'@'%'")

	tkSelect := newMViewTestKit(t, store)
	require.NoError(t, tkSelect.Session().Auth(&auth.UserIdentity{Username: "u_drop_mv_select", Hostname: "%"}, nil, nil, nil))
	err := tkSelect.ExecToErr("drop materialized view test.mv_drop_priv")
	require.ErrorContains(t, err, "DROP command denied")

	tkDrop := newMViewTestKit(t, store)
	require.NoError(t, tkDrop.Session().Auth(&auth.UserIdentity{Username: "u_drop_mv_ok", Hostname: "%"}, nil, nil, nil))
	tkDrop.MustExec("drop materialized view test.mv_drop_priv")
	tk.MustExec("drop materialized view log on test.t_drop_mv_priv")
	tk.MustExec("drop table test.t_drop_mv_priv")
}
