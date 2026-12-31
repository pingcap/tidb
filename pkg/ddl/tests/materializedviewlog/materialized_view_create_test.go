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

package materializedviewlog_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/stretchr/testify/require"
)

func newMViewTestKit(t testing.TB, store kv.Storage) *testkit.TestKit {
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set tidb_mview_enable = on")
	return tk
}

func TestCreateMaterializedViewLogPreSplitOptions(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	originSplit := atomic.LoadUint32(&ddl.EnableSplitTableRegion)
	atomic.StoreUint32(&ddl.EnableSplitTableRegion, 1)
	defer atomic.StoreUint32(&ddl.EnableSplitTableRegion, originSplit)
	tk.MustExec("set @@session.tidb_scatter_region='table'")
	tk.MustExec("create table t_mlog_presplit (a int, b int)")

	tk.MustExec("create materialized view log on t_mlog_presplit (a) shard_row_id_bits = 2 pre_split_regions = 2 purge next date_add(now(), interval 1 hour)")

	showCreate := tk.MustQuery("show create table `$mlog$t_mlog_presplit`").Rows()[0][1].(string)
	require.Contains(t, showCreate, "SHARD_ROW_ID_BITS=2")
	require.Contains(t, showCreate, "PRE_SPLIT_REGIONS=2")

	is := dom.InfoSchema()
	mlogTable, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("$mlog$t_mlog_presplit"))
	require.NoError(t, err)
	require.Equal(t, uint64(2), mlogTable.Meta().ShardRowIDBits)
	require.Equal(t, uint64(2), mlogTable.Meta().PreSplitRegions)

	regions := tk.MustQuery("show table `$mlog$t_mlog_presplit` regions").Rows()
	regionNames := make([]string, 0, len(regions))
	for _, row := range regions {
		regionNames = append(regionNames, fmt.Sprint(row[1]))
	}
	require.Contains(t, regionNames, fmt.Sprintf("t_%d_r_2305843009213693952", mlogTable.Meta().ID))
	require.Contains(t, regionNames, fmt.Sprintf("t_%d_r_4611686018427387904", mlogTable.Meta().ID))
	require.Contains(t, regionNames, fmt.Sprintf("t_%d_r_6917529027641081856", mlogTable.Meta().ID))

	// The MV physical table follows the same pre-split region flow as its MLog.
	tk.MustExec("create table t_mv_presplit (a int, b int)")
	tk.MustExec("create materialized view log on t_mv_presplit (a)")
	tk.MustExec("create materialized view mv_presplit (a, cnt) shard_row_id_bits = 2 pre_split_regions = 2 as select a, count(1) from t_mv_presplit group by a")
	showCreate = tk.MustQuery("show create table mv_presplit").Rows()[0][1].(string)
	require.Contains(t, showCreate, "SHARD_ROW_ID_BITS=2")
	require.Contains(t, showCreate, "PRE_SPLIT_REGIONS=2")

	is = dom.InfoSchema()
	mvTable, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_presplit"))
	require.NoError(t, err)
	require.Equal(t, uint64(2), mvTable.Meta().ShardRowIDBits)
	require.Equal(t, uint64(2), mvTable.Meta().PreSplitRegions)
	mvRegions := tk.MustQuery("show table mv_presplit regions").Rows()
	mvRegionNames := make([]string, 0, len(mvRegions))
	for _, row := range mvRegions {
		mvRegionNames = append(mvRegionNames, fmt.Sprint(row[1]))
	}
	require.Contains(t, mvRegionNames, fmt.Sprintf("t_%d_r_2305843009213693952", mvTable.Meta().ID))
	require.Contains(t, mvRegionNames, fmt.Sprintf("t_%d_r_4611686018427387904", mvTable.Meta().ID))
	require.Contains(t, mvRegionNames, fmt.Sprintf("t_%d_r_6917529027641081856", mvTable.Meta().ID))
}

func TestCreateMaterializedViewLogPurgeInfoNextUnixSecondsUsesUTC(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	// Keep the fixed UTC and DST test dates in the future.
	const injectNowFailpoint = "github.com/pingcap/tidb/pkg/expression/injectNow"
	testfailpoint.Enable(t, injectNowFailpoint, "return(1609459200)")
	tk.MustExec("use test")
	tk.MustExec("set time_zone = '+08:00'")

	getMLogID := func(baseTable string) int64 {
		is := dom.InfoSchema()
		mlogTable, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("$mlog$"+baseTable))
		require.NoError(t, err)
		return mlogTable.Meta().ID
	}

	tk.MustExec("create table t_purge_schedule_next (a int)")
	tk.MustExec("create materialized view log on t_purge_schedule_next (a) purge next cast('2030-01-02 10:00:00' as datetime)")
	mlogNextID := getMLogID("t_purge_schedule_next")
	tk.MustQuery(fmt.Sprintf(
		"select NEXT_PURGE_UNIX_SECONDS = 1893578400, NEXT_PURGE_UNIX_SECONDS = 1893549600 from mysql.tidb_mlog_purge_info where MLOG_ID = %d",
		mlogNextID,
	)).Check(testkit.Rows("1 0"))

	tk.MustExec("create table t_purge_schedule_start (a int)")
	tk.MustExec("create materialized view log on t_purge_schedule_start (a) purge start with cast('2030-01-02 10:00:00' as datetime) next cast('2030-01-03 10:00:00' as datetime)")
	mlogStartID := getMLogID("t_purge_schedule_start")
	tk.MustQuery(fmt.Sprintf(
		"select NEXT_PURGE_UNIX_SECONDS = 1893578400, NEXT_PURGE_UNIX_SECONDS = 1893636000 from mysql.tidb_mlog_purge_info where MLOG_ID = %d",
		mlogStartID,
	)).Check(testkit.Rows("1 0"))

	tk.MustExec("set time_zone = 'America/Los_Angeles'")
	tk.MustExec("create table t_purge_dst_gap (a int)")
	tk.MustExec("create materialized view log on t_purge_dst_gap (a) purge next cast('2021-03-14 02:30:00' as datetime)")
	tk.MustQuery(fmt.Sprintf(
		"select NEXT_PURGE_UNIX_SECONDS = 1615689000 from mysql.tidb_mlog_purge_info where MLOG_ID = %d",
		getMLogID("t_purge_dst_gap"),
	)).Check(testkit.Rows("1"))

	tk.MustExec("create table t_purge_utc_now (a int)")
	tk.MustExec("create materialized view log on t_purge_utc_now (a) purge next date_add(now(), interval 40 minute)")
	tk.MustQuery(fmt.Sprintf(
		"select NEXT_PURGE_UNIX_SECONDS > TIMESTAMPDIFF(SECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP() + interval 30 minute), NEXT_PURGE_UNIX_SECONDS < TIMESTAMPDIFF(SECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP() + interval 50 minute) from mysql.tidb_mlog_purge_info where MLOG_ID = %d",
		getMLogID("t_purge_utc_now"),
	)).Check(testkit.Rows("1 1"))

	require.NoError(t, failpoint.Enable(injectNowFailpoint, "return(1636275480)"))
	tk.MustExec("set time_zone = 'America/Los_Angeles'")
	tk.MustExec("create table t_purge_dst_fallback (a int)")
	tk.MustExec("create materialized view log on t_purge_dst_fallback (a) purge next date_add(now(), interval 5 minute)")
	tk.MustQuery(fmt.Sprintf(
		"select NEXT_PURGE_UNIX_SECONDS = 1636275780 from mysql.tidb_mlog_purge_info where MLOG_ID = %d",
		getMLogID("t_purge_dst_fallback"),
	)).Check(testkit.Rows("1"))
}

func TestCreateMaterializedViewLogPurgeInfoFailureRollback(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")

	const failpointName = "github.com/pingcap/tidb/pkg/ddl/mockInsertMLogPurgeTableNotExists"
	require.NoError(t, failpoint.Enable(failpointName, "return(true)"))
	defer func() {
		require.NoError(t, failpoint.Disable(failpointName))
	}()

	err := tk.ExecToErr("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")
	require.ErrorContains(t, err, "tidb_mlog_purge_info")
	tk.MustQuery("show tables like '$mlog$t'").Check(testkit.Rows())
	tk.MustQuery("select count(*) from mysql.tidb_mlog_purge_info").Check(testkit.Rows("0"))

	is := dom.InfoSchema()
	baseTable, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	require.Nil(t, baseTable.Meta().MaterializedViewBase)
}

func TestCreateMaterializedViewLogRollbackPurgeInfoFailureRollsBackMetadata(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_create_mlog_rollback_atomic (a int not null, b int not null)")

	is := dom.InfoSchema()
	dbInfo, ok := is.SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)
	baseTable, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_create_mlog_rollback_atomic"))
	require.NoError(t, err)

	const upsertErrFP = "github.com/pingcap/tidb/pkg/ddl/mockInsertMLogPurgeTableNotExists"
	const cleanupErrFP = "github.com/pingcap/tidb/pkg/ddl/mockDeleteMaterializedViewLogPurgeInfoErr"
	require.NoError(t, failpoint.Enable(upsertErrFP, "1*return(true)"))
	require.NoError(t, failpoint.Enable(cleanupErrFP, `1*return("mock purge info delete error")`))
	defer func() {
		require.NoError(t, failpoint.Disable(cleanupErrFP))
		require.NoError(t, failpoint.Disable(upsertErrFP))
	}()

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
	rollbackAttempts := 0
	var mlogID int64
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type != model.ActionCreateMaterializedViewLog || !job.IsRollingback() {
			return
		}
		rollbackAttempts++
		if rollbackAttempts != 2 {
			return
		}
		mlogID = job.TableID
		close(retryStarted)
		<-allowRetry
	})

	ddlErrCh := make(chan error, 1)
	go func() {
		ddlErrCh <- tk.ExecToErr("create materialized view log on t_create_mlog_rollback_atomic (a, b) purge next date_add(now(), interval 1 hour)")
	}()

	select {
	case <-retryStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for CREATE MATERIALIZED VIEW LOG rollback retry")
	}
	require.NotZero(t, mlogID)
	require.NoError(t, kv.RunInNewTxn(context.Background(), store, false, func(_ context.Context, txn kv.Transaction) error {
		metaMut := meta.NewMutator(txn)
		persistedMLog, err := metaMut.GetTable(dbInfo.ID, mlogID)
		require.NoError(t, err)
		require.Nil(t, persistedMLog)
		persistedBase, err := metaMut.GetTable(dbInfo.ID, baseTable.Meta().ID)
		require.NoError(t, err)
		require.Nil(t, persistedBase.MaterializedViewBase)
		return nil
	}))

	require.NoError(t, failpoint.Disable(cleanupErrFP))
	releaseRetry()
	require.Error(t, <-ddlErrCh)
}

func TestCreateMaterializedViewLogRollbackUpdateSchemaVersionFailureRetries(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_create_mlog_rollback_retry (a int not null, b int not null)")

	is := dom.InfoSchema()
	dbInfo, ok := is.SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)
	baseTable, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_create_mlog_rollback_retry"))
	require.NoError(t, err)

	const upsertErrFP = "github.com/pingcap/tidb/pkg/ddl/mockInsertMLogPurgeTableNotExists"
	require.NoError(t, failpoint.Enable(upsertErrFP, "1*return(true)"))
	defer func() {
		require.NoError(t, failpoint.Disable(upsertErrFP))
	}()

	var updateVersionErrInjected atomic.Bool
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeUpdateSchemaVersion", func(job *model.Job, err *error) {
		if job.Type == model.ActionCreateMaterializedViewLog && job.IsRollbackDone() && updateVersionErrInjected.CompareAndSwap(false, true) {
			*err = fmt.Errorf("mock materialized view log rollback schema version error")
		}
	})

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
	rollbackAttempts := 0
	var mlogID int64
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type != model.ActionCreateMaterializedViewLog || !job.IsRollingback() {
			return
		}
		rollbackAttempts++
		if rollbackAttempts != 2 {
			return
		}
		mlogID = job.TableID
		close(retryStarted)
		<-allowRetry
	})

	tkInspect := newMViewTestKit(t, store)
	tkInspect.MustExec("use test")
	ddlErrCh := make(chan error, 1)
	go func() {
		ddlErrCh <- tk.ExecToErr("create materialized view log on t_create_mlog_rollback_retry (a, b) purge next date_add(now(), interval 1 hour)")
	}()

	select {
	case <-retryStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for CREATE MATERIALIZED VIEW LOG rollback retry")
	}
	require.NotZero(t, mlogID)
	tkInspect.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mlog_purge_info where mlog_id = %d", mlogID)).Check(testkit.Rows("0"))
	require.NoError(t, kv.RunInNewTxn(context.Background(), store, false, func(_ context.Context, txn kv.Transaction) error {
		metaMut := meta.NewMutator(txn)
		persistedMLog, err := metaMut.GetTable(dbInfo.ID, mlogID)
		require.NoError(t, err)
		require.Nil(t, persistedMLog)
		persistedBase, err := metaMut.GetTable(dbInfo.ID, baseTable.Meta().ID)
		require.NoError(t, err)
		require.Nil(t, persistedBase.MaterializedViewBase)
		return nil
	}))

	releaseRetry()
	require.Error(t, <-ddlErrCh)
	tk.MustQuery("show tables like '$mlog$t_create_mlog_rollback_retry'").Check(testkit.Rows())
	// A full InfoSchema reload can hide an invalid rollback diff.
	require.NoError(t, kv.RunInNewTxn(context.Background(), store, false, func(_ context.Context, txn kv.Transaction) error {
		metaMut := meta.NewMutator(txn)
		version, err := metaMut.GetSchemaVersion()
		require.NoError(t, err)
		diff, err := metaMut.GetSchemaDiff(version)
		require.NoError(t, err)
		require.NotNil(t, diff)
		require.Equal(t, model.ActionCreateMaterializedViewLog, diff.Type)
		require.Equal(t, mlogID, diff.OldTableID)
		require.Zero(t, diff.TableID)
		return nil
	}))
}

func TestCreateMaterializedViewLogPrivilege(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_create_mlog_priv (a int)")
	users := []string{"u_create_mlog_no_create", "u_create_mlog_no_select", "u_create_mlog_table_create", "u_create_mlog_ok"}
	t.Cleanup(func() {
		for _, user := range users {
			tk.MustExec("drop user '" + user + "'@'%'")
		}
	})
	for _, user := range users {
		tk.MustExec("create user '" + user + "'@'%'")
	}

	tk.MustExec("grant select on test.t_create_mlog_priv to 'u_create_mlog_no_create'@'%'")
	tkNoCreate := newMViewTestKit(t, store)
	require.NoError(t, tkNoCreate.Session().Auth(&auth.UserIdentity{Username: "u_create_mlog_no_create", Hostname: "%"}, nil, nil, nil))
	err := tkNoCreate.ExecToErr("create materialized view log on test.t_create_mlog_priv (a)")
	require.ErrorContains(t, err, "CREATE MATERIALIZED VIEW LOG command denied")
	require.ErrorContains(t, err, "t_create_mlog_priv")
	require.NotContains(t, err.Error(), "$mlog$")

	tk.MustExec("grant create view on test.* to 'u_create_mlog_no_select'@'%'")
	tkNoSelect := newMViewTestKit(t, store)
	require.NoError(t, tkNoSelect.Session().Auth(&auth.UserIdentity{Username: "u_create_mlog_no_select", Hostname: "%"}, nil, nil, nil))
	err = tkNoSelect.ExecToErr("create materialized view log on test.t_create_mlog_priv (a)")
	require.ErrorContains(t, err, "SELECT command denied")

	tk.MustExec("grant create view on test.* to 'u_create_mlog_ok'@'%'")
	tk.MustExec("grant select on test.t_create_mlog_priv to 'u_create_mlog_ok'@'%'")
	tkOK := newMViewTestKit(t, store)
	require.NoError(t, tkOK.Session().Auth(&auth.UserIdentity{Username: "u_create_mlog_ok", Hostname: "%"}, nil, nil, nil))
	tkOK.MustExec("create materialized view log on test.t_create_mlog_priv (a)")

	tk.MustExec("grant create view on test.t_create_mlog_priv to 'u_create_mlog_table_create'@'%'")
	tk.MustExec("grant select on test.t_create_mlog_priv to 'u_create_mlog_table_create'@'%'")
	tkTableCreate := newMViewTestKit(t, store)
	require.NoError(t, tkTableCreate.Session().Auth(&auth.UserIdentity{Username: "u_create_mlog_table_create", Hostname: "%"}, nil, nil, nil))
	err = tkTableCreate.ExecToErr("create materialized view log on test.t_create_mlog_priv (a)")
	require.ErrorContains(t, err, "CREATE MATERIALIZED VIEW LOG command denied")
	require.ErrorContains(t, err, "t_create_mlog_priv")
	require.NotContains(t, err.Error(), "$mlog$")
}

func TestCreateMaterializedViewAndLog(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set div_precision_increment = 9")
	tk.MustExec("set time_zone = 'Asia/Shanghai'")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")

	tk.MustExec("set tidb_mview_enable = off")
	err := tk.ExecToErr("create materialized view log on t (a, b)")
	require.ErrorContains(t, err, "tidb_mview_enable")
	tk.MustExec("set tidb_mview_enable = on")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("set tidb_mview_enable = off")
	err = tk.ExecToErr("create materialized view mv_disabled (a, s, cnt) as select a, sum(b), count(1) from t group by a")
	require.ErrorContains(t, err, "tidb_mview_enable")
	tk.MustExec("set tidb_mview_enable = on")
	tk.MustExec("create materialized view mv (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	tk.MustQuery("select a, s, cnt from mv order by a").Check(testkit.Rows("1 15 2", "2 7 1"))

	is := dom.InfoSchema()
	baseTable, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	mlogTable, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("$mlog$t"))
	require.NoError(t, err)
	mviewTable, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv"))
	require.NoError(t, err)

	require.NotNil(t, baseTable.Meta().MaterializedViewBase)
	require.Equal(t, mlogTable.Meta().ID, baseTable.Meta().MaterializedViewBase.MLogID)
	require.Contains(t, baseTable.Meta().MaterializedViewBase.MViewIDs, mviewTable.Meta().ID)
	require.NotNil(t, mlogTable.Meta().MaterializedViewLog)
	require.Equal(t, baseTable.Meta().ID, mlogTable.Meta().MaterializedViewLog.BaseTableID)
	require.Equal(t, []int64{mviewTable.Meta().ID}, mlogTable.Meta().MaterializedViewLog.DependentMViewIDs)
	require.NotNil(t, mviewTable.Meta().MaterializedView)
	require.Equal(t, model.MViewInitBuildReady, mviewTable.Meta().MaterializedView.GetInitBuildState())
	require.Equal(t, 9, mviewTable.Meta().MaterializedView.DefinitionDivPrecisionIncrement)
	require.Equal(t, []int64{baseTable.Meta().ID}, mviewTable.Meta().MaterializedView.BaseTableIDs)
	require.Equal(t, "FAST", mviewTable.Meta().MaterializedView.RefreshMethod)
	require.Empty(t, mviewTable.Meta().MaterializedView.RefreshStartWith)
	require.Equal(t, "DATE_ADD(NOW(), INTERVAL 1 HOUR)", mviewTable.Meta().MaterializedView.RefreshNext)
	require.Zero(t, mviewTable.Meta().MaterializedView.AlertWarningSec)
	require.Zero(t, mviewTable.Meta().MaterializedView.AlertOverdueSec)
	require.False(t, mviewTable.Meta().MaterializedView.AlertRefreshFailed)
	require.Equal(t, tk.Session().GetSessionVars().SQLMode, mviewTable.Meta().MaterializedView.DefinitionSQLMode)
	require.Equal(t, tk.Session().GetSessionVars().SQLMode, mviewTable.Meta().MaterializedView.RefreshScheduleSQLMode)
	require.Equal(t, "Asia/Shanghai", mviewTable.Meta().MaterializedView.DefinitionTimeZone.Name)
	require.Zero(t, mviewTable.Meta().MaterializedView.DefinitionTimeZone.Offset)

	tk.MustQuery("select count(*) from mysql.tidb_mlog_purge_info where mlog_id = ?", mlogTable.Meta().ID).Check(testkit.Rows("1"))
	tk.MustQuery("select last_success_read_tso > 0 from mysql.tidb_mview_refresh_info where mview_id = ?", mviewTable.Meta().ID).Check(testkit.Rows("1"))
}

func TestCreateMaterializedViewLogIfNotExistsWithDDLChecker(t *testing.T) {
	store := testkit.CreateMockStore(t, mockstore.WithDDLChecker())
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int, b int)")
	tk.MustExec("create materialized view log if not exists on t (a)")

	tk.MustExec("create materialized view log if not exists on t (b)")
	tk.MustQuery("show warnings").Check(testkit.Rows("Note 1050 Table 'test.$mlog$t' already exists"))
	tk.MustGetErrCode("create materialized view log on t (b)", 1050)
	tk.MustGetErrCode("create materialized view log if not exists on missing (a)", 1146)
}
