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
	"strconv"
	"strings"
	"sync"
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
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/sessiontxn"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
)

func TestAlterMaterializedViewRefreshDisableScheduleIgnoresAlertDeleteFailure(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_mv_alert_fail (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t_mv_alert_fail (a, b)")
	tk.MustExec("create materialized view mv_alert_fail (a, s, cnt) refresh fast next date_add(now(), interval 2 hour) as select a, sum(b), count(1) from t_mv_alert_fail group by a")

	tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_alert_fail"))
	require.NoError(t, err)
	tk.MustExec(fmt.Sprintf(
		"insert into mysql.tidb_mview_refresh_alert (MVIEW_ID, MVIEW_SCHEMA, MVIEW_NAME, ALERT_LEVEL, LAST_SUCCESS_SNAPSHOT_TIME, UPDATE_TIME) values (%d, 'test', 'mv_alert_fail', 'warning', UTC_TIMESTAMP(), UTC_TIMESTAMP())",
		tbl.Meta().ID,
	))

	const fp = "github.com/pingcap/tidb/pkg/ddl/mockDeleteMaterializedViewRefreshAlertTableNotExists"
	require.NoError(t, failpoint.Enable(fp, "return(true)"))
	defer func() { require.NoError(t, failpoint.Disable(fp)) }()

	tk.MustExec("alter materialized view mv_alert_fail refresh")
	tk.MustQuery(fmt.Sprintf("select NEXT_REFRESH_UNIX_SECONDS is null from mysql.tidb_mview_refresh_info where MVIEW_ID = %d", tbl.Meta().ID)).Check(testkit.Rows("1"))
}

func TestAlterMaterializedViewRefreshBestEffortInfoUpdateWarning(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tkLock := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tkLock.MustExec("use test")
	tk.MustExec("create table t_mv_info_lock (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t_mv_info_lock (a, b)")
	tk.MustExec("create materialized view mv_info_lock (a, s, cnt) refresh fast next date_add(now(), interval 2 hour) as select a, sum(b), count(1) from t_mv_info_lock group by a")

	tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_info_lock"))
	require.NoError(t, err)
	const expectedNextUnixSeconds int64 = 1_925_089_445
	tk.MustExec(fmt.Sprintf("update mysql.tidb_mview_refresh_info set NEXT_REFRESH_UNIX_SECONDS = %d where MVIEW_ID = %d", expectedNextUnixSeconds, tbl.Meta().ID))
	tkLock.MustExec("begin pessimistic")
	defer tkLock.MustExec("rollback")
	tkLock.MustExec(fmt.Sprintf("update mysql.tidb_mview_refresh_info set NEXT_REFRESH_UNIX_SECONDS = NEXT_REFRESH_UNIX_SECONDS where MVIEW_ID = %d", tbl.Meta().ID))

	tk.MustExec("alter materialized view mv_info_lock refresh next date_add(now(), interval 25 minute)")
	tk.MustQuery("show warnings").CheckContain("alter materialized view refresh: metadata updated but failed to update mysql.tidb_mview_refresh_info.NEXT_REFRESH_UNIX_SECONDS due to row lock contention")
	tbl, err = dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_info_lock"))
	require.NoError(t, err)
	require.Equal(t, "DATE_ADD(NOW(), INTERVAL 25 MINUTE)", tbl.Meta().MaterializedView.RefreshNext)
	tk.MustQuery(fmt.Sprintf("select NEXT_REFRESH_UNIX_SECONDS = %d from mysql.tidb_mview_refresh_info where MVIEW_ID = %d", expectedNextUnixSeconds, tbl.Meta().ID)).Check(testkit.Rows("1"))
}

func TestAlterMaterializedViewRefreshUpdatesNextUnixSecondsWithAlterPrivilegeOnly(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t (a, b)")
	tk.MustExec("create materialized view mv (a, s, cnt) refresh fast next date_add(now(), interval 2 hour) as select a, sum(b), count(1) from t group by a")
	tk.MustExec("create user 'mv_alter_refresh_u'@'%'")
	defer tk.MustExec("drop user 'mv_alter_refresh_u'@'%'")
	tk.MustExec("grant alter on test.mv to 'mv_alter_refresh_u'@'%'")

	tkUser := newMViewTestKit(t, store)
	require.NoError(t, tkUser.Session().Auth(&auth.UserIdentity{Username: "mv_alter_refresh_u", Hostname: "%"}, nil, nil, nil))
	tkUser.MustExec("alter materialized view test.mv refresh next date_add(now(), interval 25 minute)")

	is := dom.InfoSchema()
	mvTable, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv"))
	require.NoError(t, err)
	require.Equal(t, "DATE_ADD(NOW(), INTERVAL 25 MINUTE)", mvTable.Meta().MaterializedView.RefreshNext)
	tk.MustQuery(fmt.Sprintf(
		"select NEXT_REFRESH_UNIX_SECONDS is not null, NEXT_REFRESH_UNIX_SECONDS > TIMESTAMPDIFF(SECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP() + interval 15 minute), NEXT_REFRESH_UNIX_SECONDS < TIMESTAMPDIFF(SECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP() + interval 1 hour) from mysql.tidb_mview_refresh_info where MVIEW_ID = %d",
		mvTable.Meta().ID,
	)).Check(testkit.Rows("1 1 1"))
}

func TestMaterializedViewBaseModifyColumnMultiSchemaInvolvingSchemaInfo(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("create table t_multi_schema (a int not null, b int not null, c int not null)")
	tk.MustExec("create materialized view log on t_multi_schema (a, b)")
	tk.MustExec("create materialized view mv_multi_schema (a, b, cnt) as select a, b, count(1) from t_multi_schema group by a, b")
	// Only the first sub-job updates mv_a. The last one updates just the base table.
	tk.MustExec("create materialized view mv_a (a, cnt) as select a, count(1) from t_multi_schema group by a")
	tk.MustExec("alter table t_multi_schema modify column a bigint not null, modify column b bigint not null, modify column c bigint not null")

	var historyJob *model.Job
	require.NoError(t, kv.RunInNewTxn(context.Background(), store, false, func(ctx context.Context, txn kv.Transaction) error {
		m := meta.NewMutator(txn)
		jobs, err := ddl.GetLastNHistoryDDLJobs(m, 16)
		if err != nil {
			return err
		}
		for _, job := range jobs {
			if job.Type == model.ActionMultiSchemaChange && job.TableName == "t_multi_schema" {
				historyJob = job
				return nil
			}
		}
		return nil
	}))
	require.NotNil(t, historyJob)
	require.Equal(t, historyJob.TableID, historyJob.BinlogInfo.TableInfo.ID)
	names := make([]string, 0, len(historyJob.BinlogInfo.MultipleTableInfos))
	for _, info := range historyJob.BinlogInfo.MultipleTableInfos {
		names = append(names, info.Name.L)
		current, ok := dom.InfoSchema().TableInfoByID(info.ID)
		require.True(t, ok)
		require.Equal(t, current.Columns, info.Columns, info.Name.L)
	}
	require.ElementsMatch(t, []string{"t_multi_schema", "$mlog$t_multi_schema", "mv_multi_schema", "mv_a"}, names)
	tk.MustQuery(fmt.Sprintf("select distinct table_name from information_schema.ddl_jobs where job_id = %d", historyJob.ID)).Check(testkit.Rows("t_multi_schema"))
	involving := make(map[string]struct{}, len(historyJob.GetInvolvingSchemaInfo()))
	for _, info := range historyJob.GetInvolvingSchemaInfo() {
		involving[info.Database+"\x00"+info.Table] = struct{}{}
	}
	require.Equal(t, map[string]struct{}{
		"test\x00t_multi_schema":       {},
		"test\x00$mlog$t_multi_schema": {},
		"test\x00mv_multi_schema":      {},
		"test\x00mv_a":                 {},
	}, involving)

	showCreate := tk.MustQuery("show create table t_multi_schema").Rows()[0][1].(string)
	require.Contains(t, showCreate, "`a` bigint")
	require.Contains(t, showCreate, "`b` bigint")
	showCreate = tk.MustQuery("show create table `$mlog$t_multi_schema`").Rows()[0][1].(string)
	require.Contains(t, showCreate, "`a` bigint")
	require.Contains(t, showCreate, "`b` bigint")
	showCreate = tk.MustQuery("show create table mv_multi_schema").Rows()[0][1].(string)
	require.Contains(t, showCreate, "`a` bigint")
	require.Contains(t, showCreate, "`b` bigint")
}

func TestMaterializedViewDDLProtectsMinMaxSupportingBaseTableIndexes(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")

	createMinMaxMV := func(baseTable, mvName, indexDDL string) {
		tk.MustExec(fmt.Sprintf("create table %s (a int not null, b int not null, c int not null%s)", baseTable, indexDDL))
		tk.MustExec(fmt.Sprintf("create materialized view log on %s (a, b, c)", baseTable))
		tk.MustExec(fmt.Sprintf("create materialized view %s (a, b, minc, cnt) refresh fast next now() as select a, b, min(c), count(1) from %s group by a, b", mvName, baseTable))
	}

	createMinMaxMV("t_drop_idx", "mv_drop_idx", ", index idx_ab(a, b)")
	err := tk.ExecToErr("drop index idx_ab on t_drop_idx")
	require.ErrorContains(t, err, "required by materialized view mv_drop_idx")
	require.ErrorContains(t, err, "MIN/MAX fast refresh")
	err = tk.ExecToErr("alter table t_drop_idx drop index idx_ab")
	require.ErrorContains(t, err, "required by materialized view mv_drop_idx")
	require.ErrorContains(t, err, "MIN/MAX fast refresh")

	createMinMaxMV("t_invisible_idx", "mv_invisible_idx", ", index idx_ab(a, b)")
	err = tk.ExecToErr("alter table t_invisible_idx alter index idx_ab invisible")
	require.ErrorContains(t, err, "required by materialized view mv_invisible_idx")
	require.ErrorContains(t, err, "MIN/MAX fast refresh")

	tk.MustExec("create table t_create_invisible_idx (a int not null, b int not null, c int not null, index idx_ab(a, b))")
	tk.MustExec("create materialized view log on t_create_invisible_idx (a, b, c)")
	tk.MustExec("alter table t_create_invisible_idx alter index idx_ab invisible")
	err = tk.ExecToErr("create materialized view mv_create_invisible_idx (a, b, minc, cnt) refresh fast next now() as select a, b, min(c), count(1) from t_create_invisible_idx group by a, b")
	require.ErrorContains(t, err, "requires base table index whose leading columns cover all GROUP BY columns")

	tk.MustExec("create table t_drop_pk (a int not null primary key nonclustered, c int not null)")
	tk.MustExec("create materialized view log on t_drop_pk (a, c)")
	tk.MustExec("create materialized view mv_drop_pk (a, minc, cnt) refresh fast next now() as select a, min(c), count(1) from t_drop_pk group by a")
	err = tk.ExecToErr("alter table t_drop_pk drop primary key")
	require.ErrorContains(t, err, "required by materialized view mv_drop_pk")
	require.ErrorContains(t, err, "MIN/MAX fast refresh")

	createMinMaxMV("t_alt_idx", "mv_alt_idx", ", index idx_ab(a, b), index idx_ba(b, a)")
	tk.MustExec("drop index idx_ab on t_alt_idx")
	tk.MustExec("insert into t_alt_idx values (1, 2, 10), (1, 2, 5)")
	tk.MustExec("refresh materialized view mv_alt_idx fast")
	tk.MustQuery("select a, b, minc, cnt from mv_alt_idx").Check(testkit.Rows("1 2 5 2"))

	createMinMaxMVWithWhere := func(baseTable, mvName string) {
		tk.MustExec(fmt.Sprintf("create table %s (a int not null, b int not null, c int not null, index idx_ab(a, b), index idx_ba(b, a))", baseTable))
		tk.MustExec(fmt.Sprintf("create materialized view log on %s (a, b, c)", baseTable))
		tk.MustExec(fmt.Sprintf("create materialized view %s (a, b, minc, cnt) refresh fast next now() as select a, b, min(c), count(1) from %s where c > 0 group by a, b", mvName, baseTable))
	}

	createMinMaxMVWithWhere("t_where_drop_idx", "mv_where_drop_idx")
	tk.MustExec("drop index idx_ab on t_where_drop_idx")
	err = tk.ExecToErr("drop index idx_ba on t_where_drop_idx")
	require.ErrorContains(t, err, "required by materialized view mv_where_drop_idx")
	require.ErrorContains(t, err, "MIN/MAX fast refresh")

	createMinMaxMVWithWhere("t_where_invisible_idx", "mv_where_invisible_idx")
	tk.MustExec("alter table t_where_invisible_idx alter index idx_ab invisible")
	err = tk.ExecToErr("alter table t_where_invisible_idx alter index idx_ba invisible")
	require.ErrorContains(t, err, "required by materialized view mv_where_invisible_idx")
	require.ErrorContains(t, err, "MIN/MAX fast refresh")

	createMinMaxMV("t_multi_schema_replace_idx", "mv_multi_schema_replace_idx", ", index idx_ab(a, b)")
	tk.MustExec("alter table t_multi_schema_replace_idx drop index idx_ab, add index idx_ba(b, a)")
	tk.MustExec("insert into t_multi_schema_replace_idx values (1, 2, 10), (1, 2, 5)")
	tk.MustExec("refresh materialized view mv_multi_schema_replace_idx fast")
	tk.MustQuery("select a, b, minc, cnt from mv_multi_schema_replace_idx").Check(testkit.Rows("1 2 5 2"))

	createMinMaxMV("t_multi_schema_bad_idx", "mv_multi_schema_bad_idx", ", index idx_ab(a, b)")
	err = tk.ExecToErr("alter table t_multi_schema_bad_idx drop index idx_ab, add index idx_c(c)")
	require.ErrorContains(t, err, "required by materialized view mv_multi_schema_bad_idx")
	require.ErrorContains(t, err, "MIN/MAX fast refresh")

	t.Run("partial_index", func(t *testing.T) {
		tk := newMViewTestKit(t, store)
		tk.MustExec("use test")

		tk.MustExec("create table t_pi_only (id int not null primary key, a int not null, b int not null, c int not null, index idx_part(a) where b = 1)")
		tk.MustExec("create materialized view log on t_pi_only (a, b, c)")
		err := tk.ExecToErr("create materialized view mv_pi_no_where (a, minc, cnt) refresh fast next now() as select a, min(c), count(1) from t_pi_only group by a")
		require.ErrorContains(t, err, "requires base table index whose leading columns cover all GROUP BY columns")
		err = tk.ExecToErr("create materialized view mv_pi_mismatch_where (a, minc, cnt) refresh fast next now() as select a, min(c), count(1) from t_pi_only where b = 2 group by a")
		require.ErrorContains(t, err, "requires base table index whose leading columns cover all GROUP BY columns")
		err = tk.ExecToErr("create materialized view mv_pi_match_where (a, minc, cnt) refresh fast next now() as select a, min(c), count(1) from t_pi_only where b = 1 group by a")
		require.ErrorContains(t, err, "requires base table index whose leading columns cover all GROUP BY columns")

		tk.MustExec("create table t_pi_with_full (id int not null primary key, a int not null, b int not null, c int not null, index idx_full(a), index idx_part(a) where b = 1)")
		tk.MustExec("create materialized view log on t_pi_with_full (a, b, c)")
		tk.MustExec("create materialized view mv_pi_with_full (a, minc, cnt) refresh fast next now() as select a, min(c), count(1) from t_pi_with_full where b = 1 group by a")
		err = tk.ExecToErr("drop index idx_full on t_pi_with_full")
		require.ErrorContains(t, err, "required by materialized view mv_pi_with_full")
		require.ErrorContains(t, err, "MIN/MAX fast refresh")
		err = tk.ExecToErr("alter table t_pi_with_full alter index idx_full invisible")
		require.ErrorContains(t, err, "required by materialized view mv_pi_with_full")
		require.ErrorContains(t, err, "MIN/MAX fast refresh")
		err = tk.ExecToErr("alter table t_pi_with_full drop index idx_full, add index idx_part2(a) where b = 1")
		require.ErrorContains(t, err, "required by materialized view mv_pi_with_full")
		require.ErrorContains(t, err, "MIN/MAX fast refresh")
		tk.MustExec("drop index idx_part on t_pi_with_full")

		tk.MustExec("create table t_pi_set (g int not null, v int not null, active set('a', 'b'), key idx_part (g, v) where active is not null)")
		tk.MustExec("create materialized view log on t_pi_set (g, v, active)")
		err = tk.ExecToErr("create materialized view mv_pi_set (g, cnt, mn) refresh fast as select g, count(*), min(v) from t_pi_set where active is not null group by g")
		require.ErrorContains(t, err, "requires base table index whose leading columns cover all GROUP BY columns")
		tk.MustExec("alter table t_pi_set add key idx_full (g, v)")
		tk.MustExec("create materialized view mv_pi_set (g, cnt, mn) refresh fast as select g, count(*), min(v) from t_pi_set where active is not null group by g")
		err = tk.ExecToErr("drop index idx_full on t_pi_set")
		require.ErrorContains(t, err, "required by materialized view mv_pi_set")
		require.ErrorContains(t, err, "MIN/MAX fast refresh")
		tk.MustExec("drop index idx_part on t_pi_set")
	})
}

func TestMaterializedViewDDLProtectsMinMaxSupportingBaseTableIndexesAgainstConcurrentDrop(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_concurrent_drop_idx (a int not null, b int not null, c int not null, index idx_ab(a, b), index idx_ba(b, a))")
	tk.MustExec("create materialized view log on t_concurrent_drop_idx (a, b, c)")
	tk.MustExec("create materialized view mv_concurrent_drop_idx (a, b, minc, cnt) refresh fast next now() as select a, b, min(c), count(1) from t_concurrent_drop_idx group by a, b")

	var pausedJobID atomic.Int64
	pauseCh := make(chan struct{})
	var resumeOnce sync.Once
	resume := func() {
		resumeOnce.Do(func() {
			close(pauseCh)
		})
	}
	defer resume()
	blockedCh := make(chan struct{}, 1)
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type != model.ActionDropIndex || job.TableName != "t_concurrent_drop_idx" || job.SchemaState != model.StatePublic {
			return
		}
		if !pausedJobID.CompareAndSwap(0, job.ID) {
			return
		}
		select {
		case blockedCh <- struct{}{}:
		default:
		}
		<-pauseCh
	})

	tk1 := newMViewTestKit(t, store)
	tk1.MustExec("use test")
	tk2 := newMViewTestKit(t, store)
	tk2.MustExec("use test")

	var (
		err1 error
		err2 error
		wg   sync.WaitGroup
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		err1 = tk1.ExecToErr("drop index idx_ab on t_concurrent_drop_idx")
	}()

	select {
	case <-blockedCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for first drop index job to pause")
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		err2 = tk2.ExecToErr("drop index idx_ba on t_concurrent_drop_idx")
	}()

	require.Eventually(t, func() bool {
		return fmt.Sprint(tk.MustQuery("select count(*) from mysql.tidb_ddl_job").Rows()[0][0]) == "2"
	}, 5*time.Second, 50*time.Millisecond)

	resume()
	wg.Wait()

	require.NoError(t, err1)
	require.ErrorContains(t, err2, "required by materialized view mv_concurrent_drop_idx")
	require.ErrorContains(t, err2, "MIN/MAX fast refresh")

	tk.MustExec("insert into t_concurrent_drop_idx values (1, 2, 10), (1, 2, 5)")
	tk.MustExec("refresh materialized view mv_concurrent_drop_idx fast")
	tk.MustQuery("select a, b, minc, cnt from mv_concurrent_drop_idx").Check(testkit.Rows("1 2 5 2"))
}

func TestAlterMaterializedViewRefreshDisableScheduleUpdatesAlert(t *testing.T) {
	tests := []struct {
		name           string
		refreshFailed  bool
		expectAlertRow bool
	}{
		{name: "clears non-failed alert"},
		{name: "preserves refresh-failed alert", refreshFailed: true, expectAlertRow: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store, dom := testkit.CreateMockStoreAndDomain(t)
			tk := newMViewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table t_mv_alert (a int not null, b int not null)")
			tk.MustExec("create materialized view log on t_mv_alert (a, b)")
			tk.MustExec("create materialized view mv_alert (a, s, cnt) refresh fast next date_add(now(), interval 2 hour) as select a, sum(b), count(1) from t_mv_alert group by a")

			tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_alert"))
			require.NoError(t, err)
			refreshFailed := "NULL"
			if tt.refreshFailed {
				refreshFailed = "'YES'"
			}
			tk.MustExec(fmt.Sprintf(
				"insert into mysql.tidb_mview_refresh_alert (MVIEW_ID, MVIEW_SCHEMA, MVIEW_NAME, ALERT_LEVEL, REFRESH_FAILED, LAST_SUCCESS_SNAPSHOT_TIME, UPDATE_TIME) values (%d, 'test', 'mv_alert', 'warning', %s, UTC_TIMESTAMP(), UTC_TIMESTAMP())",
				tbl.Meta().ID,
				refreshFailed,
			))

			tk.MustExec("alter materialized view mv_alert refresh")
			tk.MustQuery(fmt.Sprintf("select NEXT_REFRESH_UNIX_SECONDS is null from mysql.tidb_mview_refresh_info where MVIEW_ID = %d", tbl.Meta().ID)).Check(testkit.Rows("1"))
			if !tt.expectAlertRow {
				tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_alert where MVIEW_ID = %d", tbl.Meta().ID)).Check(testkit.Rows("0"))
				return
			}
			tk.MustQuery(fmt.Sprintf("select ALERT_LEVEL is null, REFRESH_FAILED from mysql.tidb_mview_refresh_alert where MVIEW_ID = %d", tbl.Meta().ID)).Check(testkit.Rows("1 YES"))
		})
	}
}

func TestAlterMaterializedViewRefreshScheduleUTC(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set time_zone = '+00:00'")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t (a, b)")
	tk.MustExec("create materialized view mv (a, s, cnt) refresh fast next cast('2030-01-01 10:00:00' as datetime) as select a, sum(b), count(1) from t group by a")

	getMView := func() (*model.TableInfo, *model.MaterializedViewInfo) {
		is := dom.InfoSchema()
		tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv"))
		require.NoError(t, err)
		require.NotNil(t, tbl.Meta().MaterializedView)
		return tbl.Meta(), tbl.Meta().MaterializedView
	}

	mvTable, info := getMView()
	initialSQLMode := info.DefinitionSQLMode
	initialRefreshScheduleSQLMode := info.RefreshScheduleSQLMode

	tk.MustExec("set time_zone = '+08:00'")
	// The result type is DATETIME, but evaluating the interval fails.
	const badTime = "date_add(now(), interval json_length('invalid') second)"
	for _, schedule := range []string{
		"next " + badTime,
		"start with " + badTime + " next now()",
		"start with now() next " + badTime,
		"start with now() + interval 1 hour next " + badTime,
		"start with cast(null as datetime) next " + badTime,
	} {
		tk.MustGetErrCode("alter materialized view mv refresh "+schedule, mysql.ErrInvalidJSONText)
	}
	require.Empty(t, tk.MustQuery("admin show ddl jobs where JOB_TYPE='alter materialized view refresh'").Rows())
	_, unchanged := getMView()
	require.Equal(t, info.RefreshNext, unchanged.RefreshNext)
	require.Empty(t, unchanged.RefreshStartWith)
	tk.MustQuery("select @@time_zone").Check(testkit.Rows("+08:00"))

	tk.MustExec("alter materialized view mv refresh")
	_, info = getMView()
	require.Equal(t, initialRefreshScheduleSQLMode, info.RefreshScheduleSQLMode)
	require.Empty(t, info.RefreshNext)

	tk.MustExec("set sql_mode = 'PIPES_AS_CONCAT'")
	tk.MustExec("alter materialized view mv refresh next cast(date_add('2030-01-01', interval (1 || 2) day) as datetime)")
	_, info = getMView()
	require.Equal(t, initialSQLMode, info.DefinitionSQLMode)
	require.Equal(t, tk.Session().GetSessionVars().SQLMode, info.RefreshScheduleSQLMode)
	tk.MustQuery("select NEXT_REFRESH_UNIX_SECONDS = TIMESTAMPDIFF(SECOND, '1970-01-01 00:00:00', '2030-01-13 00:00:00') from mysql.tidb_mview_refresh_info where MVIEW_ID = " + strconv.FormatInt(mvTable.ID, 10)).Check(testkit.Rows("1"))

	tk.MustExec("set time_zone = 'America/Los_Angeles'")
	tk.MustExec("alter materialized view mv refresh next cast('2021-03-14 02:30:00' as datetime)")
	tk.MustQuery("select NEXT_REFRESH_UNIX_SECONDS = 1615689000 from mysql.tidb_mview_refresh_info where MVIEW_ID = " + strconv.FormatInt(mvTable.ID, 10)).Check(testkit.Rows("1"))
}

func TestAlterTableWithMaterializedViewDependencies(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (2, -1)")
	tk.MustExec("create materialized view log on t (a, b)")
	tk.MustExec("create materialized view mv (a, cnt) as select a, count(1) from t group by a")
	tk.MustExec("create materialized view mv_where (a, cnt) as select a, count(1) from t where b > 0 group by a")
	tk.MustExec("create materialized view mv_out_alias (k, cnt) as select a as k, count(1) from t group by a")
	tk.MustExec("create materialized view mv_sum (a, s, cnt) as select a, sum(b), count(1) from t group by a")

	tk.MustExec("alter table t modify column a bigint not null")
	jobs := tk.MustQuery("admin show ddl jobs where JOB_TYPE='modify column'").Rows()
	require.NotEmpty(t, jobs)
	require.Equal(t, "t", jobs[0][2])
	jobID, err := strconv.ParseInt(fmt.Sprint(jobs[0][0]), 10, 64)
	require.NoError(t, err)
	historyJob, err := ddl.GetHistoryJobByID(tk.Session(), jobID)
	require.NoError(t, err)
	involving := make(map[string]struct{})
	for _, info := range historyJob.GetInvolvingSchemaInfo() {
		involving[info.Database+"\x00"+info.Table] = struct{}{}
	}
	require.Equal(t, map[string]struct{}{
		"test\x00t":            {},
		"test\x00$mlog$t":      {},
		"test\x00mv":           {},
		"test\x00mv_where":     {},
		"test\x00mv_out_alias": {},
		"test\x00mv_sum":       {},
	}, involving)

	showCreate := tk.MustQuery("show create table t").Rows()[0][1].(string)
	require.Contains(t, showCreate, "`a` bigint")
	showCreate = tk.MustQuery("show create table `$mlog$t`").Rows()[0][1].(string)
	require.Contains(t, showCreate, "`a` bigint")
	showCreate = tk.MustQuery("show create table mv").Rows()[0][1].(string)
	require.Contains(t, showCreate, "`a` bigint")
	showCreate = tk.MustQuery("show create table mv_where").Rows()[0][1].(string)
	require.Contains(t, showCreate, "`a` bigint")
	showCreate = tk.MustQuery("show create table mv_out_alias").Rows()[0][1].(string)
	require.Contains(t, showCreate, "`k` bigint")
	showCreate = tk.MustQuery("show create table mv_sum").Rows()[0][1].(string)
	require.Contains(t, showCreate, "`a` bigint")
	tk.MustQuery("select a, cnt from mv order by a").Check(testkit.Rows("1 1", "2 1"))
	tk.MustQuery("select a, cnt from mv_where order by a").Check(testkit.Rows("1 1"))
	tk.MustQuery("select k, cnt from mv_out_alias order by k").Check(testkit.Rows("1 1", "2 1"))
	tk.MustQuery("select a, s, cnt from mv_sum order by a").Check(testkit.Rows("1 10 1", "2 -1 1"))

	err = tk.ExecToErr("alter table t modify column b bigint not null")
	require.ErrorContains(t, err, "materialized view result columns")
	err = tk.ExecToErr("alter table t change column a a2 bigint")
	require.ErrorContains(t, err, "does not support renaming")
	err = tk.ExecToErr("alter table t modify column b smallint")
	require.ErrorContains(t, err, "only supports no-reorg compatible type changes")
	tk.MustExec("drop materialized view mv_sum")
	tk.MustExec("alter table t modify column b bigint not null")

	tk.MustExec("create table t_change_ok (a int not null, b int not null)")
	tk.MustExec("insert into t_change_ok values (1, 10), (2, 20)")
	tk.MustExec("create materialized view log on t_change_ok (a, b)")
	tk.MustExec("create materialized view mv_change_ok (a, cnt) as select a, count(1) from t_change_ok group by a")
	tk.MustExec("alter table t_change_ok change column a a bigint not null")
	for _, tableName := range []string{"t_change_ok", "$mlog$t_change_ok", "mv_change_ok"} {
		showCreate := tk.MustQuery(fmt.Sprintf("show create table `%s`", tableName)).Rows()[0][1].(string)
		require.Contains(t, showCreate, "`a` bigint", tableName)
	}
	tk.MustQuery("select a, cnt from mv_change_ok order by a").Check(testkit.Rows("1 1", "2 1"))

	tk.MustExec("create table t_blob (k int not null, v varbinary(12), logged varbinary(12), untracked varbinary(12))")
	tk.MustExec("create materialized view log on t_blob (k, v, logged)")
	tk.MustExec("create materialized view mv_blob (k, n, cnt) as select k, count(v), count(1) from t_blob group by k")
	err = tk.ExecToErr("alter table t_blob modify column v blob")
	require.ErrorContains(t, err, "does not support BLOB column v")
	err = tk.ExecToErr("alter table t_blob change column logged logged blob")
	require.ErrorContains(t, err, "does not support BLOB column logged")
	tk.MustExec("alter table t_blob modify column untracked blob")
	jobID, err = strconv.ParseInt(fmt.Sprint(tk.MustQuery("admin show ddl jobs 1").Rows()[0][0]), 10, 64)
	require.NoError(t, err)
	historyJob, err = ddl.GetHistoryJobByID(tk.Session(), jobID)
	require.NoError(t, err)
	require.Nil(t, historyJob.BinlogInfo.MultipleTableInfos)
}

func TestMaterializedViewDDLProtectsGroupKeyIndex(t *testing.T) {
	for _, tc := range []struct {
		name      string
		notNull   string
		composite bool
		clustered string
		indexName string
		isPrimary bool
	}{
		{name: "nullable", clustered: "off", indexName: "g1"},
		{name: "nullable_composite", composite: true, clustered: "on", indexName: "g1"},
		{name: "primary_nonclustered", notNull: "not null", clustered: "off", indexName: "PRIMARY", isPrimary: true},
		{name: "primary_int_handle", notNull: "not null", clustered: "on", indexName: "PRIMARY", isPrimary: true},
		{name: "primary_common_handle", notNull: "not null", composite: true, clustered: "on", indexName: "PRIMARY", isPrimary: true},
	} {
		t.Run("frontend/"+tc.name, func(t *testing.T) {
			store, dom := testkit.CreateMockStoreAndDomain(t)
			tk := newMViewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("set tidb_enable_clustered_index=" + tc.clustered)
			tk.MustExec(fmt.Sprintf("create table t (a int %s, b int not null)", tc.notNull))
			tk.MustExec("insert into t values (1, 10), (1, 20), (2, 30)")
			if tc.notNull == "" {
				tk.MustExec("insert into t values (null, 40)")
			}
			tk.MustExec("create materialized view log on t (a, b)")
			groupBy, columns, orderBy := "a", "g1, cnt", "g1"
			if tc.composite {
				groupBy, columns, orderBy = "a, b", "g1, g2, cnt", "g1, g2"
			}
			tk.MustExec(fmt.Sprintf("create materialized view mv (%s) as select %s, count(*) from t group by %s", columns, groupBy, groupBy))
			tk.MustExec("create index idx_user on mv (g1)")
			mv, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv"))
			require.NoError(t, err)
			index := mv.Meta().FindIndexByName(strings.ToLower(tc.indexName))
			if mv.Meta().PKIsHandle {
				require.True(t, tc.isPrimary)
			} else {
				require.NotNil(t, index)
				require.True(t, index.Unique)
				require.Equal(t, tc.isPrimary, index.Primary)
				require.False(t, index.Invisible)
			}
			original := mv.Meta().Clone()
			rows := tk.MustQuery("select * from mv order by " + orderBy).Rows()
			caseChangedName := strings.ToUpper(tc.indexName)
			if caseChangedName == tc.indexName {
				caseChangedName = strings.ToLower(tc.indexName)
			}
			for _, sql := range []string{
				"drop index `%s` on mv",
				"drop index if exists `%s` on mv",
				"alter table mv drop index `%s`",
				"alter table mv drop index if exists `%s`",
				"alter table mv rename index `%s` to renamed_group_key",
				"alter table mv rename key `%s` to renamed_group_key",
				"alter table mv rename index `%s` to `" + caseChangedName + "`",
				"alter table mv add index idx_added (cnt), drop index `%s`",
				"alter table mv rename index idx_user to idx_renamed, drop index `%s`",
				"alter table mv rename index `%s` to renamed_group_key, add index idx_added (cnt)",
				"alter table mv alter index `%s` invisible",
				"alter table mv add index idx_added (cnt), alter index `%s` invisible",
				"alter table mv rename index idx_user to idx_renamed, alter index `%s` invisible",
				"alter table mv alter index `%s` invisible, add index idx_added (cnt)",
			} {
				err := tk.ExecToErr(fmt.Sprintf(sql, tc.indexName))
				require.ErrorContains(t, err, "on automatically created index "+tc.indexName+" of materialized view mv", sql)
				current, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv"))
				require.NoError(t, err)
				require.Equal(t, original, current.Meta().Clone(), sql)
			}
			if tc.isPrimary {
				for _, sql := range []string{
					"alter table mv drop primary key",
					"alter table mv add index idx_added (cnt), drop primary key",
				} {
					require.ErrorContains(t, tk.ExecToErr(sql), "on automatically created index PRIMARY of materialized view mv", sql)
				}
			}
			if !mv.Meta().PKIsHandle {
				tk.MustExec(fmt.Sprintf("alter table mv alter index `%s` visible", tc.indexName))
			}
			tk.MustExec("alter table mv alter index idx_user invisible")
			mv, err = dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv"))
			require.NoError(t, err)
			require.True(t, mv.Meta().FindIndexByName("idx_user").Invisible)
			tk.MustExec("alter table mv alter index idx_user visible")
			mv, err = dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv"))
			require.NoError(t, err)
			require.False(t, mv.Meta().FindIndexByName("idx_user").Invisible)
			tk.MustExec("alter table mv rename index idx_user to idx_renamed")
			tk.MustExec("alter table mv drop index idx_renamed")
			tk.MustExec("create index idx_user on mv (cnt)")
			tk.MustExec("drop index idx_user on mv")
			tk.MustExec("drop index if exists missing_index on mv")
			tk.MustExec("create unique index idx_base on t (b)")
			tk.MustExec("alter table t rename index idx_base to idx_base_renamed")
			tk.MustExec("drop index idx_base_renamed on t")
			require.Equal(t, rows, tk.MustQuery("select * from mv order by "+orderBy).Rows())
			tk.MustExec("insert into t values (1, 10)")
			tk.MustExec("refresh materialized view mv fast")
			tk.MustQuery("select * from mv order by " + orderBy).Check(tk.MustQuery(fmt.Sprintf("select %s, count(*) from t group by %s order by %s", groupBy, groupBy, groupBy)).Rows())
		})
	}

	for _, primary := range []bool{false, true} {
		for _, operation := range []string{"drop", "rename", "invisible"} {
			t.Run(fmt.Sprintf("owner/primary=%t/operation=%s", primary, operation), func(t *testing.T) {
				store, dom := testkit.CreateMockStoreAndDomain(t)
				tk := newMViewTestKit(t, store)
				tk.MustExec("use test")
				tk.MustExec("set tidb_enable_clustered_index=off")
				notNull, indexName := "", "g1"
				action := model.ActionDropIndex
				if primary {
					notNull, indexName, action = "not null", "PRIMARY", model.ActionDropPrimaryKey
				}
				tk.MustExec("create table t (a int " + notNull + ")")
				tk.MustExec("create materialized view log on t (a)")
				tk.MustExec("create materialized view mv (g1, cnt) as select a, count(*) from t group by a")
				mv, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv"))
				require.NoError(t, err)
				original := mv.Meta().Clone()
				schema, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("test"))
				require.True(t, ok)
				indexArgs := []*model.IndexArg{{IndexName: ast.NewCIStr(indexName), IfExist: true}}
				if operation == "rename" {
					action = model.ActionRenameIndex
					indexArgs = append(indexArgs, &model.IndexArg{IndexName: ast.NewCIStr("renamed_group_key")})
				}
				var args model.JobArgs = &model.ModifyIndexArgs{IndexArgs: indexArgs, OpType: model.OpDropIndex}
				if operation == "invisible" {
					action = model.ActionAlterIndexVisibility
					args = &model.AlterIndexVisibilityArgs{IndexName: ast.NewCIStr(indexName), Invisible: true}
				}
				job := &model.Job{
					Version:     model.GetJobVerInUse(),
					SchemaID:    schema.ID,
					SchemaName:  schema.Name.L,
					TableID:     mv.Meta().ID,
					TableName:   mv.Meta().Name.L,
					Type:        action,
					SchemaState: model.StatePublic,
					BinlogInfo:  &model.HistoryInfo{},
				}
				// Submit directly so the owner must enforce the constraint without the frontend checks.
				err = dom.DDLExecutor().(ddl.ExecutorForTest).DoDDLJobWrapper(tk.Session(), ddl.NewJobWrapperWithArgs(job, args, false))
				require.ErrorContains(t, err, "on automatically created index "+indexName+" of materialized view mv")
				historyJob, err := ddl.GetHistoryJobByID(tk.Session(), job.ID)
				require.NoError(t, err)
				require.NotNil(t, historyJob)
				require.Equal(t, model.JobStateCancelled, historyJob.State)
				current, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv"))
				require.NoError(t, err)
				require.Equal(t, original, current.Meta().Clone())
			})
		}
	}
}

func TestMaterializedViewBaseCompatibleTypeChange(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_schema (id int primary key, k int not null, v int not null, f int not null, index idx_k(k))")
	tk.MustExec("create materialized view log on t_schema (k, v, f)")
	tk.MustExec("insert into t_schema values (1, 1, 10, 1), (2, 1, 20, 0), (3, 2, 30, 1)")
	tk.MustExec("create materialized view mv_schema_count (k, cnt_v, cnt) as select k, count(v), count(1) from t_schema where f > 0 group by k")
	tk.MustExec("create materialized view mv_schema_minmax (k, min_v, max_v, cnt) as select k, min(v), max(v), count(1) from t_schema group by k")
	tk.MustExec("create index idx_min_v on mv_schema_minmax(min_v)")

	tk.MustExec("set sql_mode = 'STRICT_ALL_TABLES,NO_UNSIGNED_SUBTRACTION'")
	tk.MustExec("set time_zone = '+08:00'")
	tk.MustExec("set div_precision_increment = 9")
	vars := tk.Session().GetSessionVars()
	oldSQLMode, oldTimeZone := vars.SQLMode, vars.TimeZone
	tk.MustExec("alter table t_schema modify column v bigint not null, modify column f bigint not null")
	require.Equal(t, oldSQLMode, vars.SQLMode)
	require.Equal(t, oldTimeZone, vars.TimeZone)
	require.Equal(t, 9, vars.DivPrecisionIncrement)
	showCreate := tk.MustQuery("show create table `$mlog$t_schema`").Rows()[0][1].(string)
	require.Contains(t, showCreate, "`v` bigint")
	require.Contains(t, showCreate, "`f` bigint")
	showCreate = tk.MustQuery("show create table mv_schema_minmax").Rows()[0][1].(string)
	require.Contains(t, showCreate, "`min_v` bigint")
	require.Contains(t, showCreate, "`max_v` bigint")
	mv, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_schema_minmax"))
	require.NoError(t, err)
	require.True(t, mysql.HasPriKeyFlag(mv.Meta().Columns[0].GetFlag()))
	minFlags := mv.Meta().Columns[1].GetFlag()
	require.True(t, mysql.HasMultipleKeyFlag(minFlags))
	require.False(t, mysql.HasNoDefaultValueFlag(minFlags))
	tk.MustQuery("select * from mv_schema_count order by k").Check(testkit.Rows("1 1 1", "2 1 1"))
	tk.MustQuery("select * from mv_schema_minmax order by k").Check(testkit.Rows("1 10 20 2", "2 30 30 1"))

	tk.MustExec("update t_schema set v = 2147483648 where id = 1")
	tk.MustExec("update t_schema set f = 2147483648 where id = 2")
	tk.MustExec("delete from t_schema where id = 3")
	tk.MustExec("insert into t_schema values (4, 1, 40, 1)")
	for _, mode := range []string{"fast", "complete in place"} {
		tk.MustExec("refresh materialized view mv_schema_count " + mode)
		tk.MustExec("refresh materialized view mv_schema_minmax " + mode)
		tk.MustQuery("select * from mv_schema_count").Check(testkit.Rows("1 3 3"))
		tk.MustQuery("select * from mv_schema_minmax").Check(testkit.Rows("1 20 2147483648 3"))
	}

	tk.MustExec("create materialized view mv_schema_sum (k, s, cnt_v, cnt) as select k, sum(v), count(v), count(1) from t_schema group by k")
	tk.MustExec("alter table t_schema modify column v bigint")
	tk.MustExec("insert into t_schema values (5, 2, null, 1)")
	tk.MustExec("refresh materialized view mv_schema_count fast")
	tk.MustExec("refresh materialized view mv_schema_minmax fast")
	tk.MustExec("refresh materialized view mv_schema_sum fast")
	tk.MustQuery("select * from mv_schema_count order by k").Check(testkit.Rows("1 3 3", "2 0 1"))
	tk.MustQuery("select * from mv_schema_minmax order by k").Check(testkit.Rows("1 20 2147483648 3", "2 <nil> <nil> 1"))
	tk.MustQuery("select * from mv_schema_sum order by k").Check(testkit.Rows("1 2147483708 3 3", "2 <nil> 0 1"))

	tk.MustExec("create table t_schema_text (k int not null, v varchar(10) not null, index idx_k(k))")
	tk.MustExec("create materialized view log on t_schema_text (k, v)")
	tk.MustExec("insert into t_schema_text values (1, 'a'), (1, 'b')")
	tk.MustExec("create materialized view mv_schema_text (k, min_v, cnt) as select k, min(v), count(1) from t_schema_text where v > 'a' group by k")
	tk.MustExec("alter table t_schema_text modify column v varchar(40) not null")
	tk.MustQuery("select * from mv_schema_text").Check(testkit.Rows("1 b 1"))
	tk.MustExec("insert into t_schema_text values (1, 'bbbbbbbbbbbbbbbbbbbb')")
	tk.MustExec("delete from t_schema_text where v = 'b'")
	tk.MustExec("refresh materialized view mv_schema_text fast")
	tk.MustQuery("select * from mv_schema_text").Check(testkit.Rows("1 bbbbbbbbbbbbbbbbbbbb 1"))
}

func TestMaterializedViewModifyColumnTextAggregate(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_text (k int not null, f int not null, txt text, index(k)) charset=utf8mb4")
	tk.MustExec("create materialized view log on t_text (k, f, txt)")
	tk.MustExec("create materialized view mv_text (k, lo, hi, cnt) as select k, min(txt), max(txt), count(1) from t_text where f > 0 group by k")
	const aggregateTypes = "select column_name, column_type from information_schema.columns where table_schema='test' and table_name='mv_text' and column_name in ('lo', 'hi') order by ordinal_position"
	before := tk.MustQuery(aggregateTypes).Rows()
	require.Len(t, before, 2)
	tk.MustExec("alter table t_text modify column f bigint not null")
	tk.MustQuery(aggregateTypes).Check(before)
	tk.MustExec("alter table t_text modify column k bigint not null")
	tk.MustQuery(aggregateTypes).Check(before)
	tk.MustQuery("select data_type from information_schema.columns where table_schema='test' and table_name='mv_text' and column_name='k'").Check(testkit.Rows("bigint"))
}

func TestMaterializedViewModifyColumnFilterOnly(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_filter (k int not null default 1, f int not null)")
	tk.MustExec("create materialized view log on t_filter (k, f)")
	tk.MustExec("create materialized view mv_filter (k, cnt) as select k, count(1) from t_filter where f > 0 group by k")
	tk.MustExec("create materialized view log on mv_filter (k, cnt)")
	tk.MustExec("create materialized view mv_child (k, cnt) as select k, count(1) from mv_filter where cnt > 0 group by k")

	ctx := context.Background()
	tableInfo := func(name string) *model.TableInfo {
		t.Helper()
		tbl, err := dom.InfoSchema().TableByName(ctx, ast.NewCIStr("test"), ast.NewCIStr(name))
		require.NoError(t, err)
		return tbl.Meta()
	}
	tk.MustExec("alter table t_filter modify column f bigint not null")
	cols := tableInfo("mv_filter").Columns
	require.True(t, mysql.HasNoDefaultValueFlag(cols[0].GetFlag()))
	require.True(t, mysql.HasNoDefaultValueFlag(cols[1].GetFlag()))
	// Only the base table and its log should be published for a filter-only change.
	mlogID := tableInfo("$mlog$t_filter").ID
	jobID, err := strconv.ParseInt(fmt.Sprint(tk.MustQuery("admin show ddl jobs 1").Rows()[0][0]), 10, 64)
	require.NoError(t, err)
	job, err := ddl.GetHistoryJobByID(tk.Session(), jobID)
	require.NoError(t, err)
	require.Equal(t, job.TableID, job.BinlogInfo.TableInfo.ID)
	require.Len(t, job.BinlogInfo.MultipleTableInfos, 2)
	require.Equal(t, mlogID, job.BinlogInfo.MultipleTableInfos[0].ID)
	require.Equal(t, job.BinlogInfo.TableInfo, job.BinlogInfo.MultipleTableInfos[1])
	require.NoError(t, kv.RunInNewTxn(ctx, store, false, func(_ context.Context, txn kv.Transaction) error {
		diff, err := meta.NewMutator(txn).GetSchemaDiff(job.BinlogInfo.SchemaVersion)
		require.NoError(t, err)
		require.NotNil(t, diff)
		require.Equal(t, model.ActionModifyColumn, diff.Type)
		require.Len(t, diff.AffectedOpts, 1)
		require.Equal(t, mlogID, diff.AffectedOpts[0].TableID)
		return nil
	}))
}

func TestMaterializedViewSchemaInferenceIsolation(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	other := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_schema_private (k int not null, v int not null, index idx_k(k))")
	tk.MustExec("insert into t_schema_private values (1, 10)")
	tk.MustExec("begin pessimistic")
	defer tk.MustExec("rollback")
	tk.MustQuery("select * from t_schema_private").Check(testkit.Rows("1 10"))
	ctx := context.Background()
	is := sessiontxn.GetTxnManager(tk.Session()).GetTxnInfoSchema()
	base, err := is.TableByName(ctx, ast.NewCIStr("test"), ast.NewCIStr("t_schema_private"))
	require.NoError(t, err)
	candidate := base.Meta().Clone()
	candidate.Columns[1].FieldType.SetType(mysql.TypeLonglong)
	candidate.Columns[1].FieldType.SetFlen(20)

	stmt, err := tk.Session().GetRestrictedSQLExecutor().ParseWithParams(ctx,
		"select k, min(v), count(v), count(1) from test.t_schema_private group by k")
	require.NoError(t, err)
	fieldTypes, err := ddl.InferMaterializedViewSchema(ctx, tk.Session(), is, stmt.(*ast.SelectStmt), candidate)
	require.NoError(t, err)
	require.Len(t, fieldTypes, 4)
	require.Equal(t, mysql.TypeLong, fieldTypes[0].GetType())
	for _, ft := range fieldTypes[1:] {
		require.Equal(t, mysql.TypeLonglong, ft.GetType())
	}
	// Inference must not change even the caller's transaction overlay, nor
	// publish candidate metadata to the domain or another session.
	require.Equal(t, mysql.TypeLong, base.Meta().Columns[1].GetType())
	current, err := is.TableByName(ctx, ast.NewCIStr("test"), ast.NewCIStr("t_schema_private"))
	require.NoError(t, err)
	require.Equal(t, mysql.TypeLong, current.Meta().Columns[1].GetType())
	current, err = dom.InfoSchema().TableByName(ctx, ast.NewCIStr("test"), ast.NewCIStr("t_schema_private"))
	require.NoError(t, err)
	require.Equal(t, mysql.TypeLong, current.Meta().Columns[1].GetType())
	other.MustQuery("select data_type from information_schema.columns where table_schema = 'test' and table_name = 't_schema_private' and column_name = 'v'").Check(testkit.Rows("int"))
	other.MustQuery("select * from test.t_schema_private").Check(testkit.Rows("1 10"))
}

func TestMaterializedViewSchemaInferenceWithReadStaleness(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	beforeCreate, err := store.CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)
	tk.MustExec("create table t_stale (k int not null, v int not null, index(k))")
	tk.MustExec("create materialized view log on t_stale (k, v)")
	tk.MustExec("create materialized view mv_stale (k, lo, cnt) as select k, min(v), count(1) from t_stale group by k")

	fixedNow := oracle.GetTimeFromTS(beforeCreate.Ver).Add(30 * time.Second)
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/expression/injectNow", fmt.Sprintf("return(%d)", fixedNow.Unix()))
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/expression/injectSafeTS", fmt.Sprintf("return(%d)", beforeCreate.Ver))
	tk.MustExec("set tidb_read_staleness = -60")
	tk.MustExec("alter table t_stale modify column v bigint not null")
	require.Equal(t, -60*time.Second, tk.Session().GetSessionVars().ReadStaleness)
	tk.MustGetErrCode("select * from t_stale", mysql.ErrNoSuchTable)
	tk.MustExec("set tidb_read_staleness = 0")
	tk.MustQuery("select table_name, column_name, data_type from information_schema.columns where table_schema = 'test' and table_name in ('t_stale', '$mlog$t_stale', 'mv_stale') and column_name in ('v', 'lo') order by table_name").
		Check(testkit.Rows("$mlog$t_stale v bigint", "mv_stale lo bigint", "t_stale v bigint"))
}

func TestMaterializedViewSchemaInferenceWithIsolationReadEngines(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (k int not null, v int not null, index(k))")
	tk.MustExec("create materialized view log on t (k, v)")
	tk.MustExec("create materialized view mv (k, lo, cnt) as select k, min(v), count(1) from t group by k")

	// The table has no TiFlash replica. Only schema inference can ignore the read restrictions.
	tk.MustExec("set tidb_isolation_read_engines = 'tiflash'")
	tk.MustExec("set tidb_mview_maintain_isolation_read_engines = 'tiflash'")
	tk.MustExec("alter table t modify column v bigint not null")
	require.ErrorContains(t, tk.ExecToErr("select * from t"), "No access path")
	tk.MustQuery("select table_name, column_name, data_type from information_schema.columns where table_schema = 'test' and table_name in ('t', '$mlog$t', 'mv') and column_name in ('v', 'lo') order by table_name").
		Check(testkit.Rows("$mlog$t v bigint", "mv lo bigint", "t v bigint"))
}

func TestMaterializedViewCompositeIndexWideningRollback(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_idx (k int not null, a varchar(100) not null, b varchar(100) not null, index(k)) charset=utf8mb4")
	tk.MustExec("create materialized view log on t_idx (k, a, b)")
	tk.MustExec("create materialized view mv_idx (k, mn, mx, cnt) as select k, min(a), max(b), count(1) from t_idx group by k")
	tk.MustExec("create index idx_pair on mv_idx(mn, mx)")

	const columnsSQL = "select table_name, column_name, character_maximum_length from information_schema.columns where table_schema = 'test' and table_name in ('t_idx', '$mlog$t_idx', 'mv_idx') and column_name in ('a', 'b', 'mn', 'mx') order by table_name, ordinal_position"
	tk.MustGetErrCode("alter table t_idx modify column a varchar(500) not null, modify column b varchar(500) not null", mysql.ErrTooLongKey)
	tk.MustQuery(columnsSQL).Check(testkit.Rows(
		"$mlog$t_idx a 100", "$mlog$t_idx b 100", "mv_idx mn 100", "mv_idx mx 100", "t_idx a 100", "t_idx b 100",
	))
	tk.MustExec("alter table t_idx modify column a varchar(500) not null")
	tk.MustQuery(columnsSQL).Check(testkit.Rows(
		"$mlog$t_idx a 500", "$mlog$t_idx b 100", "mv_idx mn 500", "mv_idx mx 100", "t_idx a 500", "t_idx b 100",
	))
}

func TestMaterializedViewModifyColumnExpressions(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (k int not null, f int, v datetime(0) not null)")
	tk.MustExec("create materialized view log on t (k, f, v)")
	tk.MustExec("insert into t values (1, 1, '2026-01-01 00:00:00')")
	const query = "select k, count(1) from t where (f >= +1 or not (-1 < f)) and length(v) = 19 group by k"
	tk.MustExec("create materialized view mv (k, cnt) as " + query)
	// The unsupported expression on v must not prevent widening f.
	tk.MustExec("alter table t modify column f bigint")
	tk.MustExec("alter table t modify column v datetime(0) not null default '2026-01-01 00:00:00'")
	// Increasing the fractional precision would make LENGTH(v) return 26 for the existing row.
	err := tk.ExecToErr("alter table t modify column v datetime(6) not null default '2026-01-01 00:00:00'")
	require.ErrorContains(t, err, "materialized view expression")
	tk.MustQuery("select length(v) from t").Check(testkit.Rows("19"))
	tk.MustExec("insert into t (k, f) values (1, -2147483649), (1, 0)")
	tk.MustExec("refresh materialized view mv fast")
	tk.MustQuery(query).Check(testkit.Rows("1 2"))
	tk.MustQuery("select * from mv").Check(testkit.Rows("1 2"))

	tk.MustExec("create table t_pred (k int not null, i int not null, s varchar(8) not null, a int, b varchar(8))")
	tk.MustExec("create materialized view log on t_pred (k, i, s, a, b)")
	tk.MustExec("insert into t_pred values (1, 1, 'x', null, 'y')")
	const predQuery = "select k, count(1) from t_pred where i > 0 and s = 'x' and a is null and b is not null group by k"
	tk.MustExec("create materialized view mv_pred (k, cnt) as " + predQuery)
	tk.MustExec("alter table t_pred modify column i int null, modify column s varchar(8) null")
	tk.MustExec("alter table t_pred modify column a bigint, modify column b varchar(16)")
	tk.MustExec(`insert into t_pred values (1, null, 'x', null, 'y'), (1, 1, null, null, 'y'),
		(1, 1, 'x', 2147483648, 'y'), (1, 1, 'x', null, null), (1, 1, 'x', null, 'longer than 8')`)
	tk.MustExec("refresh materialized view mv_pred fast")
	tk.MustQuery(predQuery).Check(testkit.Rows("1 2"))
	tk.MustQuery("select * from mv_pred").Check(testkit.Rows("1 2"))

	tk.MustExec("create table t_add (k int not null, a int, b int)")
	tk.MustExec("create materialized view log on t_add (k, a, b)")
	tk.MustExec("insert into t_add values (1, 1, 2), (1, null, 1)")
	const addQuery = "select k, count(1) from t_add as t where abs(t.a + b) > 1 and a + b + 1 > b group by k"
	tk.MustExec("create materialized view mv_add (k, cnt) as " + addQuery)
	// Replay both an old log entry and a value outside the old column range.
	tk.MustExec("update t_add set a = -2 where a = 1")
	tk.MustExec("alter table t_add modify column a bigint")
	tk.MustExec("insert into t_add values (1, 2147483648, 1), (1, 0, 0), (1, 1, 1)")
	tk.MustExec("refresh materialized view mv_add fast")
	tk.MustQuery(addQuery).Check(testkit.Rows("1 2"))
	tk.MustQuery("select * from mv_add").Check(testkit.Rows("1 2"))

	tk.MustExec(`create table t_gen (
		v int, ts datetime(6), g int as (v + 1) virtual,
		d datetime(0) as (ts) virtual, s datetime(0) as (ts) stored,
		unused int as (v) virtual)`)
	tk.MustExec("create materialized view log on t_gen (g, d, s, unused)")
	tk.MustExec("insert into t_gen (v, ts) values (0, '2026-01-01 00:00:00.123456')")
	const genQuery = "select d, s, count(1) from t_gen where g = 1 group by d, s"
	tk.MustExec("create materialized view mv_gen (d, s, cnt) as " + genQuery)
	tk.MustExec("alter table t_gen modify column g int as (v + 1) virtual comment 'same expression'")
	tk.MustExec("alter table t_gen modify column unused int as (v + 2) virtual")
	// Widening the stored group key only pads the existing value with zeros.
	tk.MustExec("alter table t_gen modify column s datetime(6) as (ts) stored")
	for _, alter := range []string{
		"modify column g int as (v + 2) virtual",
		"change column g g bigint as (v + 1) virtual",
		// Recomputing the group key at higher precision would expose the fractional seconds.
		"modify column d datetime(6) as (ts) virtual",
	} {
		t.Run(alter, func(t *testing.T) {
			err := tk.ExecToErr("alter table t_gen " + alter)
			require.ErrorContains(t, err, "materialized view expression")
		})
	}
	tk.MustExec("refresh materialized view mv_gen fast")
	expected := testkit.RowsWithSep("|", "2026-01-01 00:00:00|2026-01-01 00:00:00.000000|1")
	tk.MustQuery(genQuery).Check(expected)
	tk.MustQuery("select * from mv_gen").Check(expected)
}

func TestMaterializedViewModifyColumnConcurrentGeneratedDependency(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (v datetime(0))")
	tk.MustExec("insert into t values ('2026-01-01 00:00:00')")

	other := newMViewTestKit(t, store)
	other.MustExec("use test")
	const query = "select g, count(1) from t group by g"
	// Add the dependency after MODIFY has checked the original table definition.
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeSubmitModifyColumnJob", func() {
		other.MustExec("alter table t add column g int as (length(v)) virtual")
		other.MustExec("create materialized view log on t (g)")
		other.MustExec("create materialized view mv (g, cnt) as " + query)
	})
	// Widening v would change g from 19 to 26 without updating the MV.
	tk.MustGetErrCode("alter table t modify column v datetime(6)", mysql.ErrUnsupportedOnGeneratedColumn)
	tk.MustQuery(query).Check(testkit.Rows("19 1"))
	tk.MustQuery("select * from mv").Check(testkit.Rows("19 1"))
}

func TestMaterializedViewBaseTypeChangeRejected(t *testing.T) {
	for _, tc := range []struct {
		name       string
		column     string
		columns    string
		selectSQL  string
		alter      string
		extraIndex bool
		wantErr    string
	}{
		{
			name: "mixed_references", column: "int not null", columns: "v, cnt",
			selectSQL: "select v, count(1) from t_reject where abs(v) > 0 or v = 0 group by v",
			alter:     "v bigint not null", wantErr: "materialized view expression",
		},
		{
			name: "implicit_cast", column: "int", columns: "k, cnt",
			selectSQL: "select k, count(1) from t_reject where v > '0' group by k",
			alter:     "v bigint", wantErr: "materialized view expression",
		},
		{
			name: "signed_string", column: "varchar(10)", columns: "k, cnt",
			selectSQL: "select k, count(1) from t_reject where v > -'1' group by k",
			alter:     "v varchar(20)", wantErr: "materialized view expression",
		},
		{
			name: "implicit_cast_relaxation", column: "int not null", columns: "k, cnt",
			selectSQL: "select k, count(1) from t_reject where v > '0' group by k",
			alter:     "v int", wantErr: "materialized view expression",
		},
		{
			name: "is_null_relaxation", column: "int not null", columns: "k, cnt",
			selectSQL: "select k, count(1) from t_reject where v is null group by k",
			alter:     "v int", wantErr: "materialized view expression",
		},
		{
			name: "is_not_null_widen_and_relax", column: "varchar(8) not null", columns: "k, cnt",
			selectSQL: "select k, count(1) from t_reject where v = 'x' and v is not null group by k",
			alter:     "v varchar(16)", wantErr: "materialized view expression",
		},
		{
			name: "scalar_relaxation", column: "int not null", columns: "k, cnt",
			selectSQL: "select k, count(1) from t_reject where v > 0 and abs(v) > 0 group by k",
			alter:     "v int", wantErr: "materialized view expression",
		},
		{
			name: "filtered_group_key", column: "int not null", columns: "v, cnt",
			selectSQL: "select v, count(1) from t_reject where v > 0 group by v",
			alter:     "v int", wantErr: "nullability of group keys",
		},
		{
			name: "sum_precision", column: "int not null", columns: "k, s, cnt",
			selectSQL: "select k, sum(v), count(1) from t_reject group by k",
			alter:     "v bigint not null", wantErr: "materialized view result columns",
		},
		{
			name: "nullable_sum", column: "int not null", columns: "k, s, cnt",
			selectSQL: "select k, sum(v), count(1) from t_reject group by k",
			alter:     "v int", wantErr: "requires matching COUNT(v)",
		},
		{
			name: "predicate_collation", column: "varchar(10) character set utf8mb4 collate utf8mb4_general_ci", columns: "k, cnt",
			selectSQL: "select k, count(1) from t_reject where v = 'a' group by k",
			alter:     "v varchar(10) character set utf8mb4 collate utf8mb4_bin", wantErr: "charset/collation of referenced columns",
		},
		{
			name: "mv_index_length", column: "varchar(100) character set utf8mb4 collate utf8mb4_bin", columns: "k, min_v, cnt",
			selectSQL: "select k, min(v), count(1) from t_reject group by k",
			alter:     "v varchar(1000) character set utf8mb4 collate utf8mb4_bin", extraIndex: true, wantErr: "Specified key was too long",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := testkit.CreateMockStore(t)
			tk := newMViewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table t_reject (k int not null, v " + tc.column + ", index idx_k(k))")
			tk.MustExec("create materialized view log on t_reject (k, v)")
			tk.MustExec("create materialized view mv_reject (" + tc.columns + ") as " + tc.selectSQL)
			if tc.extraIndex {
				tk.MustExec("create index idx_min on mv_reject(min_v)")
			}
			before := make(map[string]string)
			for _, table := range []string{"t_reject", "`$mlog$t_reject`", "mv_reject"} {
				before[table] = tk.MustQuery("show create table " + table).Rows()[0][1].(string)
			}
			tk.MustExec("set sql_mode = 'STRICT_ALL_TABLES,NO_UNSIGNED_SUBTRACTION'")
			tk.MustExec("set time_zone = '+08:00'")
			tk.MustExec("set div_precision_increment = 9")
			vars := tk.Session().GetSessionVars()
			oldSQLMode, oldTimeZone := vars.SQLMode, vars.TimeZone
			err := tk.ExecToErr("alter table t_reject modify column " + tc.alter)
			require.ErrorContains(t, err, tc.wantErr)
			require.Equal(t, oldSQLMode, vars.SQLMode)
			require.Equal(t, oldTimeZone, vars.TimeZone)
			require.Equal(t, 9, vars.DivPrecisionIncrement)
			for table, ddlSQL := range before {
				require.Equal(t, ddlSQL, tk.MustQuery("show create table " + table).Rows()[0][1].(string))
			}
		})
	}
}

func TestAlterMaterializedViewSchedulePendingRollback(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null)")
	tk.MustExec("create materialized view log on t (a)")
	tk.MustExec("create materialized view mv (a, cnt) refresh fast as select a, count(*) from t group by a")
	mv, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv"))
	require.NoError(t, err)
	id, dbID := mv.Meta().ID, mv.Meta().DBID

	// Delay the events of both ALTERs until after the second successfully
	// commits. Neither notification may turn the applied version back to pending.
	dom.DDLNotifier().Stop()
	locker := newMViewTestKit(t, store)
	locker.MustExec("begin pessimistic")
	defer locker.MustExec("rollback")
	const next = "select NEXT_REFRESH_UNIX_SECONDS from mysql.tidb_mview_refresh_info"
	locker.MustQuery(next + " for update").Check(testkit.Rows("<nil>"))
	tk.MustExec("alter materialized view mv refresh")
	tk.MustQuery("show warnings").CheckContain("due to row lock contention")
	firstJobID := tk.MustQuery("select max(ddl_job_id) from mysql.tidb_ddl_notifier").Rows()[0][0]
	locker.MustExec("rollback")
	const state = "select DDL_JOB_ID, SCHEMA_VERSION, STATE from mysql.tidb_mvservice_schedule_sync_state where OBJECT_TYPE='MV' and OBJECT_ID=?"
	tk.MustQuery(state, id).Check(testkit.Rows())
	second := newMViewTestKit(t, store)
	second.MustExec("use test")

	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/asyncNotifyEventError", "1*return()")
	retrying := make(chan struct{}, 1)
	retry := make(chan struct{})
	allowRetry := sync.OnceFunc(func() { close(retry) })
	defer allowRetry()
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type == model.ActionAlterMaterializedViewRefresh && job.TableID == id && job.ErrorCount == 1 {
			select {
			case retrying <- struct{}{}:
			default:
			}
			<-retry
		}
	})
	doneSecond := make(chan error, 1)
	go func() {
		doneSecond <- second.ExecToErr("alter materialized view mv refresh next cast('2100-01-01' as datetime)")
	}()
	select {
	case <-retrying:
	case <-time.After(10 * time.Second):
		t.Fatal("second ALTER did not retry after notification failure")
	}
	// Inspect persisted metadata, independent of the local InfoSchema cache.
	tk.MustQuery(state, id).Check(testkit.Rows())
	require.NoError(t, kv.RunInNewTxn(context.Background(), store, false, func(_ context.Context, txn kv.Transaction) error {
		tbl, err := meta.NewReader(txn).GetTable(dbID, id)
		require.NoError(t, err)
		require.NotNil(t, tbl)
		require.Empty(t, tbl.MaterializedView.RefreshNext)
		return nil
	}))
	allowRetry()
	require.NoError(t, <-doneSecond)
	tk.MustQuery(next).Check(testkit.Rows("4102444800"))
	applied := tk.MustQuery(state, id).Rows()
	require.Len(t, applied, 1)
	require.Equal(t, "APPLIED", applied[0][2])
	require.NotEqual(t, firstJobID, applied[0][0])

	// Simulate a terminal run and release the delayed notifications.
	tk.MustExec("update mysql.tidb_mview_refresh_info set NEXT_REFRESH_UNIX_SECONDS=NULL")
	dom.DDLNotifier().OnBecomeOwner()
	defer dom.DDLNotifier().Stop()
	require.Eventually(t, func() bool {
		return len(tk.MustQuery("select 1 from mysql.tidb_ddl_notifier where ddl_job_id in (?, ?)", firstJobID, applied[0][0]).Rows()) == 0
	}, 10*time.Second, 50*time.Millisecond)
	tk.MustQuery(state, id).Check(applied)
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnMViewMaintenance)
	jobID, err := strconv.ParseInt(fmt.Sprint(applied[0][0]), 10, 64)
	require.NoError(t, err)
	ver, err := strconv.ParseInt(fmt.Sprint(applied[0][1]), 10, 64)
	require.NoError(t, err)
	require.NoError(t, ddl.RepairMaterializedViewSchedule(ctx, tk.Session(), "MV", id, jobID, ver))
	tk.MustQuery(next).Check(testkit.Rows("<nil>"))
}

func TestAlterMaterializedViewScheduleBeforeHistory(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null)")
	tk.MustExec("create materialized view log on t (a)")
	tk.MustExec("create materialized view mv (a, cnt) refresh fast as select a, count(*) from t group by a")

	// Inspect the committed schedule before the history transaction commits.
	var attempts atomic.Int32
	reached := make(chan struct{}, 1)
	resume := make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterFinishDDLJob", func(job *model.Job) {
		if job.Type == model.ActionAlterMaterializedViewRefresh && job.IsSynced() && attempts.Add(1) == 1 {
			reached <- struct{}{}
			<-resume
		}
	})
	alter := newMViewTestKit(t, store)
	alter.MustExec("use test")
	done := make(chan error, 1)
	go func() {
		done <- alter.ExecToErr("alter materialized view mv refresh next cast('2100-01-01' as datetime)")
	}()
	select {
	case <-reached:
	case <-time.After(10 * time.Second):
		t.Fatal("ALTER did not reach history commit")
	}
	const next = "select NEXT_REFRESH_UNIX_SECONDS from mysql.tidb_mview_refresh_info"
	got := tk.MustQuery(next).Rows()
	// A refresh can finish between the independent commit and a retry
	// of the history transaction. The retry must not arm it again.
	tk.MustExec("update mysql.tidb_mview_refresh_info set NEXT_REFRESH_UNIX_SECONDS=NULL")
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/session/mockCommitError8942", "1*return(true)")
	release()
	require.NoError(t, <-done)
	require.Equal(t, testkit.Rows("4102444800"), got)
	require.GreaterOrEqual(t, attempts.Load(), int32(2))
	tk.MustQuery(next).Check(testkit.Rows("<nil>"))
}
