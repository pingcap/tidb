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
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/ddl"
	ddlsess "github.com/pingcap/tidb/pkg/ddl/session"
	ddlutil "github.com/pingcap/tidb/pkg/ddl/util"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessiontxn"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/stretchr/testify/require"
)

func TestCreateMaterializedViewSumRequiresStrictMode(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t (a,b)")
	for _, mode := range []string{"STRICT_TRANS_TABLES", "STRICT_ALL_TABLES"} {
		tk.MustExec("set sql_mode = '" + mode + "'")
		tk.MustExec("create materialized view mv_strict_sum (a, s, cnt) as select a, sum(b), count(*) from t group by a")
		tk.MustQuery("show warnings").Check(testkit.Rows())
		tk.MustExec("drop materialized view mv_strict_sum")
	}

	tk.MustExec("set sql_mode = ''")
	tk.MustExec("create materialized view mv_no_sum (a, cnt) as select a, count(*) from t group by a")
	tk.MustQuery("show warnings").Check(testkit.Rows())

	require.ErrorContains(t, tk.ExecToErr("create materialized view mv_sum (a, s, cnt) as select a, sum(b), count(*) from t group by a"), "SUM requires strict SQL mode")

	tk.MustExec("set sql_mode = 'NO_UNSIGNED_SUBTRACTION'")
	const createMV = "create materialized view mv_multi_sum (a, sa, sb, cnt) as select a, SUM(a), sum(b), count(*) from t group by a"
	require.ErrorContains(t, tk.ExecToErr(createMV), "SUM requires strict SQL mode")
	tk.MustExec("set sql_mode = 'STRICT_TRANS_TABLES'")
	tk.MustExec(createMV)
}

func TestCreateMaterializedViewIfNotExists(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10)")
	tk.MustExec("create materialized view log if not exists on t (a, b)")
	tk.MustExec("create materialized view if not exists mv (a, s, cnt) as select a, sum(b), count(*) from t group by a")
	tk.MustQuery("select * from mv").Check(testkit.Rows("1 10 1"))

	mv, err := dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv"))
	require.NoError(t, err)
	log, err := dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("$mlog$t"))
	require.NoError(t, err)
	mvInfo, logInfo := mv.Meta().Clone(), log.Meta().Clone()
	refreshInfo := tk.MustQuery("select * from mysql.tidb_mview_refresh_info").Rows()
	sourceInfo := tk.MustQuery("select * from mysql.tidb_mview_fast_refresh_source_info").Rows()
	purgeInfo := tk.MustQuery("select * from mysql.tidb_mlog_purge_info").Rows()
	tk.MustExec("insert into t values (2, 20)")
	logRows := tk.MustQuery("select * from `$mlog$t`").Rows()

	tk.MustExec("create materialized view log if not exists on t (a)")
	tk.MustQuery("show warnings").Check(testkit.Rows("Note 1050 Table 'test.$mlog$t' already exists"))
	tk.MustExec("create materialized view if not exists mv (a, cnt) as select a, count(*) from t group by a")
	tk.MustQuery("show warnings").Check(testkit.Rows("Note 1050 Table 'test.mv' already exists"))
	tk.MustQuery("select * from mv").Check(testkit.Rows("1 10 1"))
	require.Equal(t, logRows, tk.MustQuery("select * from `$mlog$t`").Rows())
	require.Equal(t, refreshInfo, tk.MustQuery("select * from mysql.tidb_mview_refresh_info").Rows())
	require.Equal(t, sourceInfo, tk.MustQuery("select * from mysql.tidb_mview_fast_refresh_source_info").Rows())
	require.Equal(t, purgeInfo, tk.MustQuery("select * from mysql.tidb_mlog_purge_info").Rows())
	mv, err = dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv"))
	require.NoError(t, err)
	log, err = dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("$mlog$t"))
	require.NoError(t, err)
	require.Equal(t, mvInfo, mv.Meta().Clone())
	require.Equal(t, logInfo, log.Meta().Clone())

	tk.MustGetErrCode("create materialized view log on t (a)", 1050)
	tk.MustGetErrCode("create materialized view mv (a, cnt) as select a, count(*) from t group by a", 1050)
	tk.MustGetErrCode("create materialized view log if not exists on missing (a)", 1146)
	tk.MustGetErrCode("create materialized view if not exists missing_mv (a, cnt) as select a, count(*) from missing group by a", 1146)
	tk.MustExec("create table occupied (a int)")
	tk.MustExec("create materialized view if not exists occupied (a, cnt) as select a, count(*) from t group by a")
	tk.MustQuery("show warnings").Check(testkit.Rows("Note 1050 Table 'test.occupied' already exists"))
}

func TestCreateMaterializedViewIfNotExistsConcurrent(t *testing.T) {
	for _, isLog := range []bool{false, true} {
		t.Run(fmt.Sprintf("mlog=%t", isLog), func(t *testing.T) {
			store := testkit.CreateMockStore(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table t (a int not null)")
			tk.MustExec("insert into t values (1)")
			sql := "create materialized view if not exists mv (a, cnt) as select a, count(*) from t group by a"
			action, target := model.ActionCreateMaterializedView, "mv"
			if isLog {
				sql = "create materialized view log if not exists on t (a)"
				action, target = model.ActionCreateMaterializedViewLog, "$mlog$t"
			} else {
				tk.MustExec("create materialized view log on t (a)")
			}

			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			var paused atomic.Bool
			testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
				if job.Type == action && job.TableName == target && paused.CompareAndSwap(false, true) {
					close(entered)
					<-release
				}
			})
			type result struct {
				err   error
				notes int
			}
			done := make(chan result, 2)
			var wg sync.WaitGroup
			create := func() {
				defer wg.Done()
				creator := testkit.NewTestKit(t, store)
				creator.MustExec("use test")
				err := creator.ExecToErr(sql)
				done <- result{err: err, notes: len(creator.Session().GetSessionVars().StmtCtx.GetWarnings())}
			}
			defer func() { unblock(); wg.Wait() }()
			wg.Add(1)
			go create()
			select {
			case <-entered:
			case <-time.After(10 * time.Second):
				t.Fatal("timeout waiting for first create job")
			}
			wg.Add(1)
			go create()
			require.Eventually(t, func() bool {
				return fmt.Sprint(tk.MustQuery("select count(*) from mysql.tidb_ddl_job").Rows()[0][0]) == "2"
			}, 10*time.Second, 10*time.Millisecond, "both creators must pass the existence precheck before either job creates the object")
			unblock()
			notes := 0
			for range 2 {
				select {
				case res := <-done:
					require.NoError(t, res.err)
					notes += res.notes
				case <-time.After(20 * time.Second):
					t.Fatal("timeout waiting for concurrent create")
				}
			}
			require.Equal(t, 1, notes)
			tk.MustQuery("select count(*) from information_schema.tables where table_schema='test' and table_name='" + target + "'").Check(testkit.Rows("1"))
			tk.MustQuery("select count(*) from mysql.tidb_mlog_purge_info").Check(testkit.Rows("1"))
			if !isLog {
				tk.MustQuery("select * from mv").Check(testkit.Rows("1 1"))
				tk.MustQuery("select count(*) from mysql.tidb_mview_refresh_info").Check(testkit.Rows("1"))
				tk.MustQuery("select count(*) from mysql.tidb_mview_fast_refresh_source_info").Check(testkit.Rows("1"))
			}
		})
	}
}

func TestCreateMaterializedViewBuildReadTSQueryTypeAlignment(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int)")
	tk.MustExec("insert into t values (1)")

	ddlSe := ddlsess.NewSession(tk.Session())
	ctx := context.Background()

	tk.MustExec("select * from t")
	expected := tk.Session().GetSessionVars().LastQueryInfo.StartTS
	require.NotZero(t, expected)

	rows, err := ddlSe.Execute(ctx,
		"SELECT COALESCE(CAST(JSON_UNQUOTE(JSON_EXTRACT(@@tidb_last_query_info, '$.start_ts')) AS UNSIGNED), CAST(0 AS UNSIGNED))",
		"create-materialized-view-build-read-ts-ut",
	)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	readTS := rows[0].GetUint64(0)
	require.Equal(t, expected, readTS)
}

func TestCreateMaterializedViewLogRejectsDuplicateColumns(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec(`create table t_dup (
  id bigint not null primary key,
  g1 int not null
)`)

	err := tk.ExecToErr("create materialized view log on t_dup (id, id)")
	require.ErrorContains(t, err, "Duplicate column name")
}

func TestCreateMaterializedViewCapturesDefinitionDivPrecisionIncrement(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set div_precision_increment = 9")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t (a, b)")
	tk.MustExec("create materialized view mv (a, s, cnt) as select a, sum(b), count(1) from t group by a")

	mviewTable, err := dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv"))
	require.NoError(t, err)
	require.Equal(t, 9, mviewTable.Meta().MaterializedView.DefinitionDivPrecisionIncrement)
}

func TestCreateMaterializedViewRejectsUnsupportedSelectClauses(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null default 1, v int default null)")
	tk.MustExec("create materialized view log on t (a, b)")
	tk.MustExec("insert into t (a) values (1)")
	tk.MustQuery("select b, default(b) from t").Check(testkit.Rows("1 1"))

	tk.MustExec(`create table t_gen (
		k int not null, v int default 1,
		g int as (default(v)) virtual,
		x int as (coalesce(default(v), 0)) virtual, h int as (x + 1) virtual,
		s int as (default(v)) stored, i int as (s + 1) virtual)`)
	tk.MustExec("create materialized view log on t_gen (k, v, g, h, s, i)")
	tk.MustExec("insert into t_gen (k) values (1)")
	// Stored values stop the dependency chain. The unused virtual columns must not block this view.
	tk.MustExec("create materialized view mv_stored (k, cnt) as select k, count(1) from t_gen where s = 1 and i = 2 group by k")
	tk.MustQuery("select * from mv_stored").Check(testkit.Rows("1 1"))

	tests := []struct {
		name    string
		sql     string
		errPart string
	}{
		{
			name:    "default comparison",
			sql:     "create materialized view mv_default_cmp (a, cnt) as select a, count(1) from t where b <=> default(b) group by a",
			errPart: "does not support DEFAULT",
		},
		{
			name:    "nested default on unlogged column",
			sql:     "create materialized view mv_default_nested (a, cnt) as select a, count(1) from t where coalesce(default(v), 0) = 0 group by a",
			errPart: "does not support DEFAULT",
		},
		{
			name:    "default aggregate argument",
			sql:     "create materialized view mv_default_agg (a, s, cnt) as select a, sum(default(b)), count(1) from t group by a",
			errPart: "does not support DEFAULT",
		},
		{
			name:    "default group key",
			sql:     "create materialized view mv_default_key (a, cnt) as select default(b), count(1) from t group by default(b)",
			errPart: "does not support DEFAULT",
		},
		{
			name:    "default in virtual predicate column",
			sql:     "create materialized view mv_gen_filter (k, cnt) as select k, count(1) from t_gen where v = 1 and g = 1 group by k",
			errPart: "does not support DEFAULT",
		},
		{
			name:    "default through an unlogged virtual column",
			sql:     "create materialized view mv_gen_key (h, cnt) as select h, count(1) from t_gen group by h",
			errPart: "does not support DEFAULT",
		},
		{
			name:    "default in virtual aggregate input",
			sql:     "create materialized view mv_gen_count (k, c, cnt) as select k, count(h), count(1) from t_gen group by k",
			errPart: "does not support DEFAULT",
		},
		{
			name:    "cte",
			sql:     "create materialized view mv_cte (a, s, cnt) as with cte as (select a from t) select a, sum(b), count(1) from t group by a",
			errPart: "common table expressions",
		},
		{
			name:    "locking clause",
			sql:     "create materialized view mv_lock (a, s, cnt) as select a, sum(b), count(1) from t group by a for update",
			errPart: "locking clauses",
		},
		{
			name:    "select into",
			sql:     "create materialized view mv_into (a, s, cnt) as select a, sum(b), count(1) from t group by a into outfile '/tmp/mv.out'",
			errPart: "SELECT INTO",
		},
		{
			name:    "as of",
			sql:     "create materialized view mv_as_of (a, s, cnt) as select a, sum(b), count(1) from t as of timestamp now() group by a",
			errPart: "AS OF",
		},
		{
			name:    "table sample",
			sql:     "create materialized view mv_sample (a, s, cnt) as select a, sum(b), count(1) from t tablesample system (50) group by a",
			errPart: "TABLESAMPLE",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tk.ExecToErr(tt.sql)
			require.ErrorContains(t, err, tt.errPart)
		})
	}
}

func TestCreateMaterializedViewRejectsTimeDependentWhere(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set time_zone = '+00:00'")
	tk.MustExec("create table t_mv_time_where (g int not null, deadline datetime(6) not null)")
	tk.MustExec("create materialized view log on t_mv_time_where (g, deadline)")
	tk.MustExec("insert into t_mv_time_where values (1, '2020-01-01 00:00:00')")

	for i, predicate := range []string{
		"deadline > now()",
		"deadline > now(6)",
		"deadline > current_timestamp",
		"deadline > current_timestamp(6)",
		"deadline > localtime",
		"deadline > localtimestamp(6)",
		"deadline > current_date",
		"deadline > curdate()",
		"deadline > utc_date()",
		"deadline > current_time(6)",
		"deadline > curtime()",
		"deadline > utc_time(6)",
		"deadline > utc_timestamp(6)",
		"deadline > sysdate(6)",
		"unix_timestamp() > 0",
		"deadline > date_add(now(6), interval 1 day)",
		"deadline > coalesce(now(6), deadline)",
		"unix_timestamp(deadline) > unix_timestamp(now(6))",
		"if(1, 1, deadline > now(6)) = 1",
	} {
		t.Run(predicate, func(t *testing.T) {
			err := tk.ExecToErr(fmt.Sprintf("create materialized view mv_time_where_%d (g, cnt) refresh fast as select g, count(*) from t_mv_time_where where %s group by g", i, predicate))
			require.ErrorContains(t, err, "WHERE clause must be deterministic")
		})
	}

	for _, predicate := range []string{
		"deadline > '2000-01-01'",
		"date_add(deadline, interval 1 day) > '2000-01-01'",
		"unix_timestamp(deadline) > unix_timestamp('2000-01-01')",
	} {
		// Current-time functions remain valid in the refresh schedule.
		tk.MustExec(fmt.Sprintf("create materialized view mv_time_where_ok (g, cnt) refresh fast next date_add(now(), interval 1 hour) as select g, count(*) from t_mv_time_where where %s group by g", predicate))
		tk.MustQuery("select * from mv_time_where_ok").Check(testkit.Rows("1 1"))
		tk.MustExec("drop materialized view mv_time_where_ok")
	}
}

func TestDropMaterializedViewIfExists(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("drop materialized view if exists missing_mv")
	tk.MustExec("drop materialized view if exists missing_schema.missing_mv")

	err := tk.ExecToErr("drop materialized view log if exists on missing_base")
	require.ErrorContains(t, err, "Table 'test.missing_base' doesn't exist")
	err = tk.ExecToErr("drop materialized view log if exists on missing_schema.missing_base")
	require.ErrorContains(t, err, "Table 'missing_schema.missing_base' doesn't exist")

	tk.MustExec("create table t_drop_if_exists (a int not null)")
	tk.MustExec("create table t_no_mlog_drop_if_exists (a int not null)")
	tk.MustExec("create materialized view log on t_drop_if_exists (a)")
	tk.MustExec("create materialized view mv_drop_if_exists (a, cnt) as select a, count(1) from t_drop_if_exists group by a")

	tk.MustExec("drop materialized view log if exists on mv_drop_if_exists")
	tk.MustQuery("show warnings").Check(testkit.Rows("Note 1051 Unknown table 'test.mv_drop_if_exists'"))
	err = tk.ExecToErr("drop materialized view log if exists on `$mlog$t_drop_if_exists`")
	require.ErrorContains(t, err, "is not BASE TABLE")

	err = tk.ExecToErr("drop materialized view if exists t_drop_if_exists")
	require.ErrorContains(t, err, "is not MATERIALIZED VIEW")

	tk.MustExec("drop materialized view if exists mv_drop_if_exists")
	tk.MustExec("drop materialized view if exists mv_drop_if_exists")

	tk.MustExec("create view v_drop_if_exists as select * from t_drop_if_exists")
	err = tk.ExecToErr("drop materialized view log if exists on v_drop_if_exists")
	require.ErrorContains(t, err, "is not BASE TABLE")

	tk.MustExec("drop materialized view log if exists on t_no_mlog_drop_if_exists")
	tk.MustQuery("show warnings").Check(testkit.Rows("Note 1051 Unknown table 'test.t_no_mlog_drop_if_exists'"))
	tk.MustExec("drop materialized view log if exists on t_drop_if_exists")
	tk.MustExec("drop materialized view log if exists on t_drop_if_exists")
}

func involvingSchemaInfoSet(involving []model.InvolvingSchemaInfo) map[string]struct{} {
	got := make(map[string]struct{}, len(involving))
	for _, info := range involving {
		got[info.Database+"\x00"+info.Table] = struct{}{}
	}
	return got
}

func TestMaterializedViewDDLBasic(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	originSplit := atomic.LoadUint32(&ddl.EnableSplitTableRegion)
	atomic.StoreUint32(&ddl.EnableSplitTableRegion, 1)
	defer atomic.StoreUint32(&ddl.EnableSplitTableRegion, originSplit)
	tk.MustExec("set @@session.tidb_scatter_region='table'")
	tk.MustExec("create table t (a int not null, b int not null)")

	// Base table must have MV LOG first.
	err := tk.ExecToErr("create materialized view mv_no_log (a, cnt) as select a, count(1) from t group by a")
	require.ErrorContains(t, err, "materialized view log does not exist")

	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	tk.MustQuery("select a, s, cnt from mv order by a").Check(testkit.Rows("1 15 2", "2 7 1"))

	// Physical table created.
	tk.MustQuery("select count(*) from information_schema.tables where table_schema='test' and table_name='mv'").Check(testkit.Rows("1"))

	showCreate := tk.MustQuery("show create table mv").Rows()[0][1].(string)
	require.Contains(t, showCreate, "PRIMARY KEY (`a`)")

	is := dom.InfoSchema()
	baseTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("t"))
	require.NoError(t, err)
	mlogTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("$mlog$t"))
	require.NoError(t, err)
	mvTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv"))
	require.NoError(t, err)

	require.NotNil(t, mvTable.Meta().MaterializedView)
	require.Equal(t, []int64{baseTable.Meta().ID}, mvTable.Meta().MaterializedView.BaseTableIDs)
	require.Equal(t, model.MViewInitBuildReady, mvTable.Meta().MaterializedView.GetInitBuildState())
	require.Equal(t, "FAST", mvTable.Meta().MaterializedView.RefreshMethod)
	require.Equal(t, "", mvTable.Meta().MaterializedView.RefreshStartWith)
	require.Equal(t, "DATE_ADD(NOW(), INTERVAL 1 HOUR)", mvTable.Meta().MaterializedView.RefreshNext)
	require.Equal(t, int64(0), mvTable.Meta().MaterializedView.AlertWarningSec)
	require.Equal(t, int64(0), mvTable.Meta().MaterializedView.AlertOverdueSec)
	require.False(t, mvTable.Meta().MaterializedView.AlertRefreshFailed)
	expectedTZName, expectedTZOffset := ddlutil.GetTimeZone(tk.Session())
	require.Equal(t, tk.Session().GetSessionVars().SQLMode, mvTable.Meta().MaterializedView.DefinitionSQLMode)
	require.Equal(t, tk.Session().GetSessionVars().SQLMode, mvTable.Meta().MaterializedView.RefreshScheduleSQLMode)
	require.Equal(t, expectedTZName, mvTable.Meta().MaterializedView.DefinitionTimeZone.Name)
	require.Equal(t, expectedTZOffset, mvTable.Meta().MaterializedView.DefinitionTimeZone.Offset)
	tk.MustQuery(fmt.Sprintf("select LAST_SUCCESS_READ_TSO > 0 from mysql.tidb_mview_refresh_info where MVIEW_ID = %d", mvTable.Meta().ID)).
		Check(testkit.Rows("1"))

	// Base table reverse mapping maintained by DDL.
	require.NotNil(t, baseTable.Meta().MaterializedViewBase)
	require.Equal(t, mlogTable.Meta().ID, baseTable.Meta().MaterializedViewBase.MLogID)
	require.Contains(t, baseTable.Meta().MaterializedViewBase.MViewIDs, mvTable.Meta().ID)

	// MV must contain count(*|1).
	err = tk.ExecToErr("create materialized view mv_bad (a, s) as select a, sum(b) from t group by a")
	require.ErrorContains(t, err, "must contain count(*)/count(1)")

	// count(column) is supported (but CREATE MATERIALIZED VIEW still requires count(*|1) in the SELECT list).
	tk.MustExec("create materialized view mv_count_col (a, cnt_b, cnt) as select a, count(b), count(1) from t group by a")
	tk.MustQuery("select a, cnt_b, cnt from mv_count_col order by a").Check(testkit.Rows("1 2 2", "2 1 1"))
	is = dom.InfoSchema()
	mvCountColTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv_count_col"))
	require.NoError(t, err)
	require.Equal(t, "FAST", mvCountColTable.Meta().MaterializedView.RefreshMethod)
	require.Equal(t, "", mvCountColTable.Meta().MaterializedView.RefreshStartWith)
	require.Equal(t, "", mvCountColTable.Meta().MaterializedView.RefreshNext)

	// ATTRIBUTES configures overdue-alert thresholds for automatically scheduled MV refresh tasks.
	tk.MustExec("create materialized view mv_alert (a, cnt) refresh fast attributes='mview_alert_warning=300,mview_alert_overdue=600' as select a, count(1) from t group by a")
	is = dom.InfoSchema()
	mvAlertTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv_alert"))
	require.NoError(t, err)
	require.Equal(t, int64(300), mvAlertTable.Meta().MaterializedView.AlertWarningSec)
	require.Equal(t, int64(600), mvAlertTable.Meta().MaterializedView.AlertOverdueSec)
	require.False(t, mvAlertTable.Meta().MaterializedView.AlertRefreshFailed)
	tk.MustExec("create materialized view mv_alert_zero (a, cnt) refresh fast attributes='mview_alert_warning=0,mview_alert_overdue=0' as select a, count(1) from t group by a")
	is = dom.InfoSchema()
	mvAlertZeroTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv_alert_zero"))
	require.NoError(t, err)
	require.Equal(t, int64(0), mvAlertZeroTable.Meta().MaterializedView.AlertWarningSec)
	require.Equal(t, int64(0), mvAlertZeroTable.Meta().MaterializedView.AlertOverdueSec)
	require.False(t, mvAlertZeroTable.Meta().MaterializedView.AlertRefreshFailed)
	tk.MustExec("create materialized view mv_alert_failed (a, cnt) refresh fast attributes='mview_alert_refresh_failed=yes' as select a, count(1) from t group by a")
	is = dom.InfoSchema()
	mvAlertFailedTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv_alert_failed"))
	require.NoError(t, err)
	require.True(t, mvAlertFailedTable.Meta().MaterializedView.AlertRefreshFailed)

	err = tk.ExecToErr("create materialized view mv_alert_bad_key (a, cnt) attributes='unknown=1' as select a, count(1) from t group by a")
	require.ErrorContains(t, err, "unsupported ATTRIBUTES key")
	err = tk.ExecToErr("create materialized view mv_alert_bad_value (a, cnt) attributes='mview_alert_warning=-1' as select a, count(1) from t group by a")
	require.ErrorContains(t, err, "must be non-negative integer seconds")
	err = tk.ExecToErr("create materialized view mv_alert_bad_failed (a, cnt) attributes='mview_alert_refresh_failed=maybe' as select a, count(1) from t group by a")
	require.ErrorContains(t, err, "must be yes or no")
	err = tk.ExecToErr("create materialized view mv_alert_bad_order (a, cnt) attributes='mview_alert_warning=600,mview_alert_overdue=300' as select a, count(1) from t group by a")
	require.ErrorContains(t, err, "must be less than or equal")

	// Aggregate function names are case-insensitive in CREATE MATERIALIZED VIEW.
	tk.MustExec("create materialized view mv_upper_agg (a, s, cnt) as select a, SUM(b), COUNT(1) from t group by a")
	tk.MustQuery("select a, s, cnt from mv_upper_agg order by a").Check(testkit.Rows("1 15 2", "2 7 1"))

	// Non-deterministic WHERE and unsupported aggregate should fail.
	err = tk.ExecToErr("create materialized view mv_bad_avg (a, avgv, c) as select a, avg(b), count(1) from t group by a")
	require.ErrorContains(t, err, "unsupported aggregate function")
	err = tk.ExecToErr("create materialized view mv_bad_where (a, c) as select a, count(1) from t where rand() > 0 group by a")
	require.ErrorContains(t, err, "WHERE clause must be deterministic")

	// SUM on nullable columns requires matching COUNT(column); MIN/MAX does not.
	tk.MustExec("create table t_sum_nullable (a int not null, b int)")
	tk.MustExec("create materialized view log on t_sum_nullable (a, b) purge next date_add(now(), interval 1 hour)")
	err = tk.ExecToErr("create materialized view mv_bad_sum_nullable (a, s, c) as select a, sum(b), count(1) from t_sum_nullable group by a")
	require.ErrorContains(t, err, "requires matching COUNT")
	tk.MustExec("create materialized view mv_sum_nullable (a, s, cnt_b, c) as select a, sum(b), count(b), count(1) from t_sum_nullable group by a")
	tk.MustExec("create materialized view mv_sum_nullable_dup_cnt (a, s, cnt_b1, cnt_b2, c) as select a, sum(b), count(b) as cnt_b1, count(b) as cnt_b2, count(1) from t_sum_nullable group by a")

	tk.MustExec("create table t_minmax_nullable (a int not null, b int, index idx_ab(a, b))")
	tk.MustExec("create materialized view log on t_minmax_nullable (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv_minmax_nullable (a, minb, maxb, c) as select a, min(b), max(b), count(1) from t_minmax_nullable group by a")

	// SUM does not support time or duration columns.
	tk.MustExec("create table t_sum_time (a int not null, d date not null default '2020-01-01', dt datetime not null default '2020-01-01 00:00:00', ts timestamp not null default '2020-01-01 00:00:00', dur time not null default '00:00:00')")
	tk.MustExec("create materialized view log on t_sum_time (a, d, dt, ts, dur) purge next date_add(now(), interval 1 hour)")
	err = tk.ExecToErr("create materialized view mv_bad_sum_date (a, s, c) as select a, sum(d), count(1) from t_sum_time group by a")
	require.ErrorContains(t, err, "does not support SUM on DATE/DATETIME/TIMESTAMP/TIME column")
	err = tk.ExecToErr("create materialized view mv_bad_sum_datetime (a, s, c) as select a, sum(dt), count(1) from t_sum_time group by a")
	require.ErrorContains(t, err, "does not support SUM on DATE/DATETIME/TIMESTAMP/TIME column")
	err = tk.ExecToErr("create materialized view mv_bad_sum_timestamp (a, s, c) as select a, sum(ts), count(1) from t_sum_time group by a")
	require.ErrorContains(t, err, "does not support SUM on DATE/DATETIME/TIMESTAMP/TIME column")
	err = tk.ExecToErr("create materialized view mv_bad_sum_time (a, s, c) as select a, sum(dur), count(1) from t_sum_time group by a")
	require.ErrorContains(t, err, "does not support SUM on DATE/DATETIME/TIMESTAMP/TIME column")

	// MIN/MAX requires a base-table index whose leading columns cover all GROUP BY columns.
	tk.MustExec("create table t_minmax_bad (a int not null, b int not null, c int not null, index idx_cab(c, a, b))")
	tk.MustExec("create materialized view log on t_minmax_bad (a, b, c) purge next date_add(now(), interval 1 hour)")
	err = tk.ExecToErr("create materialized view mv_bad_minmax_index (a, b, minc, c1) as select a, b, min(c), count(1) from t_minmax_bad group by a, b")
	require.ErrorContains(t, err, "requires base table index whose leading columns cover all GROUP BY columns")
	err = tk.ExecToErr("create materialized view mv_bad_minmax_index_upper (a, b, minc, c1) as select a, b, MIN(c), COUNT(1) from t_minmax_bad group by a, b")
	require.ErrorContains(t, err, "requires base table index whose leading columns cover all GROUP BY columns")
	tk.MustExec("create table t_minmax_ok (a int not null, b int not null, c int not null, index idx_bac(b, a, c))")
	tk.MustExec("create materialized view log on t_minmax_ok (a, b, c) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv_minmax_ok (a, b, minc, c1) as select a, b, min(c), count(1) from t_minmax_ok group by a, b")
	tk.MustExec("create table t_minmax_invisible (a int not null, b int not null, c int not null, index idx_ab(a, b))")
	tk.MustExec("alter table t_minmax_invisible alter index idx_ab invisible")
	tk.MustExec("create materialized view log on t_minmax_invisible (a, b, c) purge next date_add(now(), interval 1 hour)")
	err = tk.ExecToErr("create materialized view mv_bad_minmax_invisible_index (a, b, minc, c1) as select a, b, min(c), count(1) from t_minmax_invisible group by a, b")
	require.ErrorContains(t, err, "requires base table index whose leading columns cover all GROUP BY columns")

	// SELECT clauses outside Stage-1 scope should be rejected.
	err = tk.ExecToErr("create materialized view mv_bad_distinct (a, c) as select distinct a, count(1) from t group by a")
	require.ErrorContains(t, err, "does not support SELECT DISTINCT")
	err = tk.ExecToErr("create materialized view mv_bad_having (a, c) as select a, count(1) from t group by a having count(1) > 0")
	require.ErrorContains(t, err, "does not support HAVING clause")
	err = tk.ExecToErr("create materialized view mv_bad_order (a, c) as select a, count(1) from t group by a order by a")
	require.ErrorContains(t, err, "does not support ORDER BY clause")
	err = tk.ExecToErr("create materialized view mv_bad_limit (a, c) as select a, count(1) from t group by a limit 1")
	require.ErrorContains(t, err, "does not support LIMIT clause")
	err = tk.ExecToErr("create materialized view mv_bad_rollup (a, c) as select a, count(1) from t group by a with rollup")
	require.ErrorContains(t, err, "does not support GROUP BY WITH ROLLUP")

	// Aliased base table in WHERE should work.
	tk.MustExec("create materialized view mv_alias (a, c) as select x.a, count(1) from t x where x.b > 0 group by x.a")
	tk.MustQuery("select a, c from mv_alias order by a").Check(testkit.Rows("1 2", "2 1"))

	// Direct output column with output alias should be tracked by SELECT list offset (not by output column name).
	tk.MustExec("create materialized view mv_out_alias (k, cnt) as select a as k, count(1) from t group by a")
	tk.MustQuery("select k, cnt from mv_out_alias order by k").Check(testkit.Rows("1 2", "2 1"))

	// Non-renaming CHANGE COLUMN should follow the same no-reorg metadata sync path as MODIFY COLUMN.
	tk.MustExec("create table t_change_ok (a int not null, b int not null)")
	tk.MustExec("insert into t_change_ok values (1, 10), (2, 20)")
	tk.MustExec("create materialized view log on t_change_ok (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv_change_ok (a, cnt) as select a, count(1) from t_change_ok group by a")
	tk.MustExec("alter table t_change_ok change column a a bigint not null")
	showCreate = tk.MustQuery("show create table t_change_ok").Rows()[0][1].(string)
	require.Contains(t, showCreate, "`a` bigint")
	showCreate = tk.MustQuery("show create table `$mlog$t_change_ok`").Rows()[0][1].(string)
	require.Contains(t, showCreate, "`a` bigint")
	showCreate = tk.MustQuery("show create table mv_change_ok").Rows()[0][1].(string)
	require.Contains(t, showCreate, "`a` bigint")
	tk.MustQuery("select a, cnt from mv_change_ok order by a").Check(testkit.Rows("1 1", "2 1"))
	tk.MustExec("drop materialized view mv_change_ok")
	tk.MustExec("drop materialized view log on t_change_ok")
	tk.MustExec("drop table t_change_ok")

	// A column referenced by WHERE is rejected in phase 1 because predicate semantics may change.
	tk.MustExec("create table t_where_ref (a int not null, b int not null)")
	tk.MustExec("insert into t_where_ref values (1, 10), (2, -1)")
	tk.MustExec("create materialized view log on t_where_ref (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv_where_ref (a, cnt) as select a, count(1) from t_where_ref where b > 0 group by a")
	err = tk.ExecToErr("alter table t_where_ref modify column b bigint not null")
	require.ErrorContains(t, err, "does not support modifying columns used in WHERE clause")
	tk.MustExec("drop materialized view mv_where_ref")
	tk.MustExec("drop materialized view log on t_where_ref")
	tk.MustExec("drop table t_where_ref")

	// Base table with dependent MV: allow restricted no-reorg MODIFY/CHANGE COLUMN, update dependent MV/MLog metadata.
	err = tk.ExecToErr("alter table t change column a a2 bigint")
	require.ErrorContains(t, err, "does not support renaming")

	tk.MustExec("alter table t modify column a bigint not null")

	var historyJob *model.Job
	require.NoError(t, kv.RunInNewTxn(context.Background(), store, false, func(ctx context.Context, txn kv.Transaction) error {
		m := meta.NewMutator(txn)
		jobs, err := ddl.GetLastNHistoryDDLJobs(m, 32)
		if err != nil {
			return err
		}
		for _, job := range jobs {
			if job.Type == model.ActionModifyColumn && job.TableID == baseTable.Meta().ID {
				historyJob = job
				return nil
			}
		}
		return nil
	}))
	require.NotNil(t, historyJob)
	involving := historyJob.GetInvolvingSchemaInfo()
	wantInvolving := map[string]struct{}{
		"test\x00t":               {},
		"test\x00$mlog$t":         {},
		"test\x00mv":              {},
		"test\x00mv_count_col":    {},
		"test\x00mv_upper_agg":    {},
		"test\x00mv_alias":        {},
		"test\x00mv_out_alias":    {},
		"test\x00mv_alert":        {},
		"test\x00mv_alert_zero":   {},
		"test\x00mv_alert_failed": {},
	}
	require.Equal(t, wantInvolving, involvingSchemaInfoSet(involving))

	showCreate = tk.MustQuery("show create table t").Rows()[0][1].(string)
	require.Contains(t, showCreate, "`a` bigint")
	showCreate = tk.MustQuery("show create table `$mlog$t`").Rows()[0][1].(string)
	require.Contains(t, showCreate, "`a` bigint")
	showCreate = tk.MustQuery("show create table mv").Rows()[0][1].(string)
	require.Contains(t, showCreate, "`a` bigint")
	showCreate = tk.MustQuery("show create table mv_alias").Rows()[0][1].(string)
	require.Contains(t, showCreate, "`a` bigint")
	showCreate = tk.MustQuery("show create table mv_out_alias").Rows()[0][1].(string)
	require.Contains(t, showCreate, "`k` bigint")
	tk.MustQuery("select a, s, cnt from mv order by a").Check(testkit.Rows("1 15 2", "2 7 1"))

	// Reorg-required or MV-dependent modifying should still be rejected.
	err = tk.ExecToErr("alter table t modify column b bigint")
	require.ErrorContains(t, err, "does not support modifying columns used in non-direct SELECT expressions")
	tk.MustExec("alter table t modify column b int not null comment 'comment-only change'")
	tk.MustQuery("select column_comment from information_schema.columns where table_schema = 'test' and table_name = 't' and column_name = 'b'").Check(testkit.Rows("comment-only change"))
	tk.MustExec("alter table t modify column b int not null comment 'comment-only change'")

	// MV LOG must contain all referenced columns.
	tk.MustExec("create table t_mlog_missing (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t_mlog_missing (a) purge next date_add(now(), interval 1 hour)")
	err = tk.ExecToErr("create materialized view mv_bad_mlog_cols (a, s, c) as select a, sum(b), count(1) from t_mlog_missing group by a")
	require.ErrorContains(t, err, "does not contain column b")
	err = tk.ExecToErr("create materialized view mv_bad_mlog_cols_count (a, cnt_b, cnt) as select a, count(b), count(1) from t_mlog_missing group by a")
	require.ErrorContains(t, err, "does not contain column b")

	// Nullable group-by key should use UNIQUE KEY.
	tk.MustExec("create table t_nullable (a int, b int)")
	tk.MustExec("create materialized view log on t_nullable (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv_nullable (a, c) as select a, count(1) from t_nullable group by a")
	showCreate = tk.MustQuery("show create table mv_nullable").Rows()[0][1].(string)
	require.Contains(t, showCreate, "UNIQUE KEY")
	require.False(t, strings.Contains(showCreate, "PRIMARY KEY (`a`)"))

	// CREATE MATERIALIZED VIEW supports SHARD_ROW_ID_BITS/PRE_SPLIT_REGIONS and follows table pre-split flow.
	tk.MustExec("create table t_presplit (a int, b int not null)")
	tk.MustExec("create materialized view log on t_presplit (a) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv_presplit (a, cnt) shard_row_id_bits = 2 pre_split_regions = 2 as select a, count(1) from t_presplit group by a")
	showCreate = tk.MustQuery("show create table mv_presplit").Rows()[0][1].(string)
	require.Contains(t, showCreate, "SHARD_ROW_ID_BITS=2")
	require.Contains(t, showCreate, "PRE_SPLIT_REGIONS=2")

	is = dom.InfoSchema()
	mvPreSplit, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv_presplit"))
	require.NoError(t, err)
	require.Equal(t, uint64(2), mvPreSplit.Meta().ShardRowIDBits)
	require.Equal(t, uint64(2), mvPreSplit.Meta().PreSplitRegions)

	regions := tk.MustQuery("show table mv_presplit regions").Rows()
	regionNames := make([]string, 0, len(regions))
	for _, row := range regions {
		regionNames = append(regionNames, fmt.Sprint(row[1]))
	}
	require.Contains(t, regionNames, fmt.Sprintf("t_%d_r_2305843009213693952", mvPreSplit.Meta().ID))
	require.Contains(t, regionNames, fmt.Sprintf("t_%d_r_4611686018427387904", mvPreSplit.Meta().ID))
	require.Contains(t, regionNames, fmt.Sprintf("t_%d_r_6917529027641081856", mvPreSplit.Meta().ID))

	// Index DDL on MV-related tables:
	// base table and MV table are allowed, MV LOG table is disallowed.
	tk.MustExec("create index idx_base_b on t (b)")
	tk.MustExec("drop index idx_base_b on t")
	tk.MustExec("create index idx_mv_s on mv (s)")
	tk.MustExec("drop index idx_mv_s on mv")
	tk.MustExec("create index idx_mv_hypo_expr type hypo on mv ((s + 1))")
	tk.MustExec("drop hypo index idx_mv_hypo_expr on mv")
	tk.MustExec("alter table t add column c int")
	tk.MustExec("alter table t add index idx_base_c_alter (c)")
	err = tk.ExecToErr("alter table t modify column a bigint")
	require.ErrorContains(t, err, "does not support changing charset/collation/nullability of group keys")
	tk.MustExec("alter table t drop index idx_base_c_alter")
	tk.MustExec("alter table mv add index idx_mv_s_alter (s)")
	tk.MustExec("alter table mv drop index idx_mv_s_alter")

	// ALTER TABLE ... SET TIFLASH REPLICA is allowed on both base table and MV table.
	err = tk.ExecToErr("alter table t set tiflash replica 1")
	if err != nil {
		require.NotContains(t, err.Error(), "ALTER TABLE on base table with materialized view dependencies")
	}
	err = tk.ExecToErr("alter table mv set tiflash replica 1")
	if err != nil {
		require.NotContains(t, err.Error(), "ALTER TABLE on materialized view table")
	}

	// MV LOG cannot be dropped while dependent MVs exist.
	err = tk.ExecToErr("drop materialized view log on t")
	require.ErrorContains(t, err, "dependent materialized views exist")

	// Drop MV and then drop MV LOG.
	tk.MustExec("drop materialized view mv")
	tk.MustExec("drop materialized view mv_count_col")
	tk.MustExec("drop materialized view mv_alert")
	tk.MustExec("drop materialized view mv_alert_zero")
	tk.MustExec("drop materialized view mv_alert_failed")
	tk.MustExec("drop materialized view mv_upper_agg")
	tk.MustExec("drop materialized view mv_alias")
	tk.MustExec("drop materialized view mv_out_alias")
	tk.MustExec("drop materialized view mv_nullable")
	tk.MustExec("drop materialized view mv_sum_nullable")
	tk.MustExec("drop materialized view mv_sum_nullable_dup_cnt")
	tk.MustExec("drop materialized view mv_minmax_ok")
	tk.MustExec("drop materialized view mv_minmax_nullable")
	tk.MustExec("drop materialized view mv_presplit")
	tk.MustExec("drop materialized view log on t")
	tk.MustExec("drop materialized view log on t_nullable")
	tk.MustExec("drop materialized view log on t_sum_nullable")
	tk.MustExec("drop materialized view log on t_sum_time")
	tk.MustExec("drop materialized view log on t_minmax_bad")
	tk.MustExec("drop materialized view log on t_minmax_ok")
	tk.MustExec("drop materialized view log on t_minmax_nullable")
	tk.MustExec("drop materialized view log on t_presplit")
	tk.MustQuery("select count(*) from mysql.tidb_mview_refresh_info").Check(testkit.Rows("0"))

	// Reverse mapping cleared.
	is = dom.InfoSchema()
	baseTable, err = is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("t"))
	require.NoError(t, err)
	require.True(t, baseTable.Meta().MaterializedViewBase == nil || (baseTable.Meta().MaterializedViewBase.MLogID == 0 && len(baseTable.Meta().MaterializedViewBase.MViewIDs) == 0))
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
		t.Run(tc.name, func(t *testing.T) {
			store, dom := testkit.CreateMockStoreAndDomain(t)
			tk := testkit.NewTestKit(t, store)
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
			mv, err := dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv"))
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
				current, err := dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv"))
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
			mv, err = dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv"))
			require.NoError(t, err)
			require.True(t, mv.Meta().FindIndexByName("idx_user").Invisible)
			tk.MustExec("alter table mv alter index idx_user visible")
			mv, err = dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv"))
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
}

func TestMaterializedViewDDLProtectsGroupKeyIndexInOwner(t *testing.T) {
	for _, primary := range []bool{false, true} {
		for _, operation := range []string{"drop", "rename", "invisible"} {
			t.Run(fmt.Sprintf("primary=%t/operation=%s", primary, operation), func(t *testing.T) {
				store, dom := testkit.CreateMockStoreAndDomain(t)
				tk := testkit.NewTestKit(t, store)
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
				mv, err := dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv"))
				require.NoError(t, err)
				original := mv.Meta().Clone()
				schema, ok := dom.InfoSchema().SchemaByName(pmodel.NewCIStr("test"))
				require.True(t, ok)
				indexArgs := []*model.IndexArg{{IndexName: pmodel.NewCIStr(indexName), IfExist: true}}
				if operation == "rename" {
					action = model.ActionRenameIndex
					indexArgs = append(indexArgs, &model.IndexArg{IndexName: pmodel.NewCIStr("renamed_group_key")})
				}
				var args model.JobArgs = &model.ModifyIndexArgs{IndexArgs: indexArgs, OpType: model.OpDropIndex}
				if operation == "invisible" {
					action = model.ActionAlterIndexVisibility
					args = &model.AlterIndexVisibilityArgs{IndexName: pmodel.NewCIStr(indexName), Invisible: true}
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
				current, err := dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv"))
				require.NoError(t, err)
				require.Equal(t, original, current.Meta().Clone())
			})
		}
	}
}

func TestMaterializedViewBaseModifyColumnMultiSchemaInvolvingSchemaInfo(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("create table t_multi_schema (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t_multi_schema (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv_multi_schema (a, b, cnt) as select a, b, count(1) from t_multi_schema group by a, b")
	tk.MustExec("alter table t_multi_schema modify column a bigint not null, modify column b bigint not null")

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
	require.Equal(t, map[string]struct{}{
		"test\x00t_multi_schema":       {},
		"test\x00$mlog$t_multi_schema": {},
		"test\x00mv_multi_schema":      {},
	}, involvingSchemaInfoSet(historyJob.GetInvolvingSchemaInfo()))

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

func TestNestedMaterializedViewModifyColumn(t *testing.T) {
	for _, multiColumn := range []bool{false, true} {
		t.Run(fmt.Sprintf("multi_column=%t", multiColumn), func(t *testing.T) {
			store := testkit.CreateMockStore(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table t (a int not null, b int not null)")
			tk.MustExec("insert into t values (1, 10)")
			tk.MustExec("create materialized view log on t (a, b)")
			tk.MustExec("create materialized view mv1 (k, l, cnt) as select a, b, count(1) from t group by a, b")
			tk.MustExec("create materialized view log on mv1 (k, l)")
			tk.MustExec("create materialized view mv2 (x, y, cnt) as select k, l, count(1) from mv1 group by k, l")
			tk.MustExec("create materialized view sibling (q, r, cnt) as select k, l, count(1) from mv1 group by k, l")
			tk.MustExec("create materialized view log on mv2 (x, y)")
			tk.MustExec("create materialized view mv3 (i, j, cnt) as select x, y, count(1) from mv2 group by x, y")
			tk.MustExec("create materialized view log on mv3 (i, j)")
			if multiColumn {
				tk.MustExec("alter table t modify column a bigint not null, modify column b bigint not null")
			} else {
				tk.MustExec("alter table t change column a a bigint not null")
			}
			secondType := "int"
			if multiColumn {
				secondType = "bigint"
			}
			tk.MustQuery("select table_name, column_name, data_type from information_schema.columns where table_schema = 'test' and column_name in ('a', 'b', 'k', 'l', 'x', 'y', 'i', 'j', 'q', 'r') order by table_name, ordinal_position").Check(testkit.Rows(
				"$mlog$mv1 k bigint", "$mlog$mv1 l "+secondType,
				"$mlog$mv2 x bigint", "$mlog$mv2 y "+secondType,
				"$mlog$mv3 i bigint", "$mlog$mv3 j "+secondType,
				"$mlog$t a bigint", "$mlog$t b "+secondType,
				"mv1 k bigint", "mv1 l "+secondType,
				"mv2 x bigint", "mv2 y "+secondType,
				"mv3 i bigint", "mv3 j "+secondType,
				"sibling q bigint", "sibling r "+secondType,
				"t a bigint", "t b "+secondType,
			))

			jobID, err := strconv.ParseInt(fmt.Sprint(tk.MustQuery("admin show ddl jobs 1").Rows()[0][0]), 10, 64)
			require.NoError(t, err)
			job, err := ddl.GetHistoryJobByID(tk.Session(), jobID)
			require.NoError(t, err)
			require.Equal(t, map[string]struct{}{
				"test\x00t": {}, "test\x00$mlog$t": {},
				"test\x00mv1": {}, "test\x00$mlog$mv1": {},
				"test\x00mv2": {}, "test\x00$mlog$mv2": {},
				"test\x00mv3": {}, "test\x00$mlog$mv3": {},
				"test\x00sibling": {},
			}, involvingSchemaInfoSet(job.GetInvolvingSchemaInfo()))

			tk.MustExec("insert into t values (2147483648, 20)")
			for _, name := range []string{"mv1", "mv2", "mv3", "sibling"} {
				tk.MustExec("refresh materialized view " + name + " fast")
			}
			tk.MustQuery("select * from mv3 order by i").Check(testkit.Rows("1 10 1", "2147483648 20 1"))
			tk.MustQuery("select * from sibling order by q").Check(testkit.Rows("1 10 1", "2147483648 20 1"))
		})
	}

	t.Run("generated group keys", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec(`create table t (
			v int, ts datetime(6), g int as (t.v + 1) virtual,
			d datetime(0) as (ts) virtual, s datetime(0) as (ts) stored,
			unused int as (v) virtual)`)
		tk.MustExec("create materialized view log on t (g, d, s, unused)")
		tk.MustExec("insert into t (v, ts) values (0, '2026-01-01 00:00:00.123456')")
		const query = "select g, d, s, count(1) from t group by g, d, s"
		tk.MustExec("create materialized view mv1 (g, d, s, cnt) as " + query)
		tk.MustExec("create materialized view log on mv1 (g, d, s)")
		tk.MustExec("create materialized view mv2 (g, d, s, cnt) as select g, d, s, count(1) from mv1 group by g, d, s")
		// CREATE strips the table qualifier and MODIFY retains it. Exercise both directions.
		tk.MustExec("alter table t modify column g int as (t.v + 1) virtual comment 'qualified'")
		tk.MustExec("alter table t modify column g int as (v + 1) virtual comment 'same expression'")
		tk.MustGetErrCode("alter table t modify column g int as (other.v + 1) virtual", mysql.ErrWrongTableName)
		tk.MustExec("alter table t modify column unused int as (v + 2) virtual")
		// Widening the stored group key only pads the existing value with zeros.
		tk.MustExec("alter table t modify column s datetime(6) as (ts) stored")
		for _, alter := range []string{
			"modify column g int as (v + 2) virtual",
			"modify column g int as (t.v + 2) virtual",
			"change column g g bigint as (v + 1) virtual",
			// Recomputing the virtual group key would expose the fractional seconds.
			"modify column d datetime(6) as (ts) virtual",
		} {
			t.Run(alter, func(t *testing.T) {
				err := tk.ExecToErr("alter table t " + alter)
				require.ErrorContains(t, err, "materialized view expression")
			})
		}
		tk.MustExec("refresh materialized view mv1 fast")
		tk.MustExec("refresh materialized view mv2 fast")
		expected := testkit.RowsWithSep("|", "1|2026-01-01 00:00:00|2026-01-01 00:00:00.000000|1")
		tk.MustQuery(query).Check(expected)
		tk.MustQuery("select * from mv1").Check(expected)
		tk.MustQuery("select * from mv2").Check(expected)
	})
}

func TestNestedMaterializedViewModifyColumnUnreferencedOutput(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null)")
	tk.MustExec("insert into t values (1)")
	tk.MustExec("create materialized view log on t (a)")
	tk.MustExec("create materialized view mv1 (k, cnt) as select a, count(1) from t group by a")
	tk.MustExec("create materialized view log on mv1 (k, cnt)")
	tk.MustExec("create materialized view mv2 (x, cnt) as select k, count(1) from mv1 group by k")
	tk.MustExec("create materialized view unaffected (c, n) as select cnt, count(1) from mv1 where cnt > 0 group by cnt")
	tk.MustExec("create materialized view log on unaffected (c)")
	tk.MustExec("create materialized view unaffected_nested (z, n) as select c, count(1) from unaffected where c > 0 group by c")
	const unaffectedSQL = "select table_name, column_name, column_type from information_schema.columns where table_schema = 'test' and table_name in ('unaffected', '$mlog$unaffected', 'unaffected_nested') order by table_name, ordinal_position"
	before := tk.MustQuery(unaffectedSQL).Rows()
	tk.MustExec("alter table t modify column a bigint not null")
	tk.MustQuery("select table_name, column_name, data_type from information_schema.columns where table_schema = 'test' and column_name in ('a', 'k', 'x') order by table_name, ordinal_position").Check(testkit.Rows(
		"$mlog$mv1 k bigint", "$mlog$t a bigint", "mv1 k bigint", "mv2 x bigint", "t a bigint",
	))
	require.Equal(t, before, tk.MustQuery(unaffectedSQL).Rows())
}

func TestNestedMaterializedViewModifyColumnNewDescendants(t *testing.T) {
	for _, cacheSize := range []int64{0, 1 << 30} {
		t.Run(fmt.Sprintf("schema_cache_size=%d", cacheSize), func(t *testing.T) {
			store, dom := testkit.CreateMockStoreAndDomain(t)
			tk := testkit.NewTestKit(t, store)
			originalCacheSize := tk.MustQuery("select @@global.tidb_schema_cache_size").Rows()[0][0]
			defer tk.MustExec(fmt.Sprintf("set @@global.tidb_schema_cache_size = %v", originalCacheSize))
			tk.MustExec(fmt.Sprintf("set @@global.tidb_schema_cache_size = %d", cacheSize))
			tk.MustExec("use test")
			tk.MustExec("create table t (a int not null, b int not null)")
			tk.MustExec("insert into t values (1, 10)")
			tk.MustExec("create materialized view log on t (a, b)")
			tk.MustExec("create materialized view mv1 (k, l, cnt) as select a, b, count(1) from t group by a, b")
			tk.MustExec("create materialized view log on mv1 (k, l)")
			tk.MustExec("create materialized view mv2 (x, y, cnt) as select k, l, count(1) from mv1 group by k, l")
			tk.MustExec("create materialized view log on mv2 (x, y)")

			const alterSQL = "alter table t modify column a bigint not null, modify column b bigint not null"
			require.NoError(t, sessiontxn.NewTxn(context.Background(), tk.Session()))
			stmt, err := parser.New().ParseOneStmt(alterSQL, "", "")
			require.NoError(t, err)
			is := dom.InfoSchema()
			isV2, _ := infoschema.IsV2(is)
			require.Equal(t, cacheSize > 0, isV2)
			schema, ok := is.SchemaByName(pmodel.NewCIStr("test"))
			require.True(t, ok)
			base, err := is.TableByName(context.Background(), schema.Name, pmodel.NewCIStr("t"))
			require.NoError(t, err)
			var jobW *ddl.JobWrapper
			var subJobs []*model.SubJob
			for _, spec := range stmt.(*ast.AlterTableStmt).Specs {
				columnJob, err := ddl.GetModifiableColumnJob(context.Background(), tk.Session(), is,
					ast.Ident{Schema: schema.Name, Name: base.Meta().Name}, spec.NewColumns[0].Name.Name, schema, base, spec)
				require.NoError(t, err)
				if jobW == nil {
					jobW = columnJob
				}
				subJobs = append(subJobs, &model.SubJob{
					Type: columnJob.Type, JobArgs: columnJob.JobArgs,
					Revertible: true, ReorgTp: columnJob.ReorgMeta.ReorgTp,
					CtxVars: columnJob.CtxVars, InvolvingSchemaInfo: columnJob.InvolvingSchemaInfo,
				})
			}
			jobW.Type = model.ActionMultiSchemaChange
			jobW.MultiSchemaInfo = &model.MultiSchemaInfo{Revertible: true, SubJobs: subJobs}
			jobW = ddl.NewJobWrapperWithArgs(jobW.Job, &model.EmptyArgs{}, false)

			// These tables are absent from the already constructed job's involving set.
			tk.MustExec("create materialized view mv3 (i, j, cnt) as select x, y, count(1) from mv2 group by x, y")
			tk.MustExec("create materialized view log on mv3 (i, j)")
			// This branch changes only in the second sub-job, which skips schema version generation.
			tk.MustExec("create materialized view mv4 (j, cnt) as select y, count(1) from mv2 group by y")
			tk.MustExec("create materialized view log on mv4 (j)")
			involving := involvingSchemaInfoSet(jobW.GetInvolvingSchemaInfo())
			for _, name := range []string{"mv3", "$mlog$mv3", "mv4", "$mlog$mv4"} {
				require.NotContains(t, involving, "test\x00"+name)
			}
			var expectedAffectedIDs []int64
			for _, name := range []string{"$mlog$t", "mv1", "$mlog$mv1", "mv2", "$mlog$mv2", "mv3", "$mlog$mv3", "mv4", "$mlog$mv4"} {
				// Prime the table cache so a full metadata fetch cannot hide a missing diff entry.
				tbl, err := dom.InfoSchema().TableByName(context.Background(), schema.Name, pmodel.NewCIStr(name))
				require.NoError(t, err)
				expectedAffectedIDs = append(expectedAffectedIDs, tbl.Meta().ID)
			}
			require.NoError(t, sessiontxn.NewTxn(context.Background(), tk.Session()))
			tk.Session().SetValue(sessionctx.QueryString, alterSQL)
			require.NoError(t, dom.DDLExecutor().(ddl.ExecutorForTest).DoDDLJobWrapper(tk.Session(), jobW))
			jobID, err := strconv.ParseInt(fmt.Sprint(tk.MustQuery("admin show ddl jobs 1").Rows()[0][0]), 10, 64)
			require.NoError(t, err)
			historyJob, err := ddl.GetHistoryJobByID(tk.Session(), jobID)
			require.NoError(t, err)
			require.Equal(t, model.ActionMultiSchemaChange, historyJob.Type)
			require.NoError(t, kv.RunInNewTxn(context.Background(), store, false, func(ctx context.Context, txn kv.Transaction) error {
				m := meta.NewMutator(txn)
				for _, tableID := range append(expectedAffectedIDs, base.Meta().ID) {
					tbl, err := m.GetTable(schema.ID, tableID)
					require.NoError(t, err)
					for _, col := range tbl.Columns {
						switch col.Name.L {
						case "a", "b", "k", "l", "x", "y", "i", "j":
							require.Equal(t, mysql.TypeLonglong, col.GetType(), "%s.%s", tbl.Name, col.Name)
						}
					}
				}
				diff, err := m.GetSchemaDiff(historyJob.BinlogInfo.SchemaVersion)
				require.NoError(t, err)
				require.NotNil(t, diff)
				var affectedIDs []int64
				for _, option := range diff.AffectedOpts {
					affectedIDs = append(affectedIDs, option.TableID)
				}
				require.ElementsMatch(t, expectedAffectedIDs, affectedIDs)
				return nil
			}))
			tk.MustQuery("select table_name, column_name, data_type from information_schema.columns where table_schema = 'test' and column_name in ('a', 'b', 'k', 'l', 'x', 'y', 'i', 'j') order by table_name, ordinal_position").Check(testkit.Rows(
				"$mlog$mv1 k bigint", "$mlog$mv1 l bigint", "$mlog$mv2 x bigint", "$mlog$mv2 y bigint", "$mlog$mv3 i bigint", "$mlog$mv3 j bigint", "$mlog$mv4 j bigint",
				"$mlog$t a bigint", "$mlog$t b bigint", "mv1 k bigint", "mv1 l bigint", "mv2 x bigint", "mv2 y bigint", "mv3 i bigint", "mv3 j bigint", "mv4 j bigint", "t a bigint", "t b bigint",
			))
			tk.MustExec("insert into t values (2147483648, 2147483649)")
			for _, name := range []string{"mv1", "mv2", "mv3", "mv4"} {
				tk.MustExec("refresh materialized view " + name + " fast")
			}
			tk.MustQuery("select * from mv3 order by i").Check(testkit.Rows("1 10 1", "2147483648 2147483649 1"))
			tk.MustQuery("select * from mv4 order by j").Check(testkit.Rows("10 1", "2147483649 1"))
		})
	}
}

func TestNestedMaterializedViewModifyColumnDependencyChangesAfterPrecheck(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10)")
	tk.MustExec("create materialized view log on t (a, b)")
	tk.MustExec("create materialized view mv1 (k, l, cnt) as select a, b, count(1) from t group by a, b")
	tk.MustExec("create materialized view log on mv1 (k, l)")
	tk.MustExec("create materialized view mv2 (x, y, cnt) as select k, l, count(1) from mv1 group by k, l")
	tk.MustExec("create materialized view log on mv2 (x, y)")

	const alterSQL = "alter table t modify column a bigint not null, modify column b bigint not null"
	tkAlter := testkit.NewTestKit(t, store)
	tkAlter.MustExec("use test")
	require.NoError(t, sessiontxn.NewTxn(context.Background(), tkAlter.Session()))
	stmt, err := parser.New().ParseOneStmt(alterSQL, "", "")
	require.NoError(t, err)
	is := dom.InfoSchema()
	schema, ok := is.SchemaByName(pmodel.NewCIStr("test"))
	require.True(t, ok)
	base, err := is.TableByName(context.Background(), schema.Name, pmodel.NewCIStr("t"))
	require.NoError(t, err)
	var jobW *ddl.JobWrapper
	subJobs := make([]*model.SubJob, 0, len(stmt.(*ast.AlterTableStmt).Specs))
	for _, spec := range stmt.(*ast.AlterTableStmt).Specs {
		columnJob, err := ddl.GetModifiableColumnJob(context.Background(), tkAlter.Session(), is,
			ast.Ident{Schema: schema.Name, Name: base.Meta().Name}, spec.NewColumns[0].Name.Name, schema, base, spec)
		require.NoError(t, err)
		if jobW == nil {
			jobW = columnJob
		}
		subJobs = append(subJobs, &model.SubJob{
			Type: columnJob.Type, JobArgs: columnJob.JobArgs,
			Revertible: true, ReorgTp: columnJob.ReorgMeta.ReorgTp,
			CtxVars: columnJob.CtxVars, InvolvingSchemaInfo: columnJob.InvolvingSchemaInfo,
		})
	}
	jobW.Type = model.ActionMultiSchemaChange
	jobW.MultiSchemaInfo = &model.MultiSchemaInfo{Revertible: true, SubJobs: subJobs}
	jobW = ddl.NewJobWrapperWithArgs(jobW.Job, &model.EmptyArgs{}, false)

	tk.MustExec("create materialized view mv3 (i, j, cnt) as select x, y, count(1) from mv2 group by x, y")
	tk.MustExec("create materialized view log on mv3 (i, j)")
	involving := involvingSchemaInfoSet(jobW.GetInvolvingSchemaInfo())
	for _, name := range []string{"mv3", "$mlog$mv3", "blocker"} {
		require.NotContains(t, involving, "test\x00"+name)
	}

	atBoundary := make(chan struct{})
	resume := make(chan struct{})
	var pauseOnce, resumeOnce sync.Once
	release := func() { resumeOnce.Do(func() { close(resume) }) }
	defer release()
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeTransitOneJobStep", func(job *model.JobW) {
		if job.Type != model.ActionMultiSchemaChange || !job.MultiSchemaInfo.Revertible || job.IsRollingback() {
			return
		}
		for _, sub := range job.MultiSchemaInfo.SubJobs {
			if sub.Revertible || sub.IsFinished() {
				return
			}
		}
		pauseOnce.Do(func() {
			close(atBoundary)
			<-resume
		})
	})
	alterErrCh := make(chan error, 1)
	go func() {
		err := sessiontxn.NewTxn(context.Background(), tkAlter.Session())
		if err == nil {
			tkAlter.Session().SetValue(sessionctx.QueryString, alterSQL)
			err = dom.DDLExecutor().(ddl.ExecutorForTest).DoDDLJobWrapper(tkAlter.Session(), jobW)
		}
		alterErrCh <- err
	}()
	select {
	case <-atBoundary:
	case <-time.After(15 * time.Second):
		t.Fatal("ALTER did not reach the batch boundary before starting its transaction")
	}

	createErrCh := make(chan error, 1)
	go func() {
		createErrCh <- tk.ExecToErr("create materialized view blocker (z, total, cnt) as select i, sum(j), count(1) from mv3 group by i")
	}()
	select {
	case err := <-createErrCh:
		require.NoError(t, err)
		t.Log("blocker CREATE completed while ALTER was paused before its boundary transaction")
	case <-time.After(15 * time.Second):
		t.Fatal("blocker CREATE was blocked by the paused ALTER")
	}

	names := []string{"t", "$mlog$t", "mv1", "$mlog$mv1", "mv2", "$mlog$mv2", "mv3", "$mlog$mv3", "blocker"}
	tableIDs := make([]int64, 0, len(names))
	for _, name := range names {
		tbl, err := dom.InfoSchema().TableByName(context.Background(), schema.Name, pmodel.NewCIStr(name))
		require.NoError(t, err)
		tableIDs = append(tableIDs, tbl.Meta().ID)
	}
	release()
	select {
	case err := <-alterErrCh:
		require.ErrorContains(t, err, "non-direct SELECT expressions")
		t.Logf("ALTER failed as expected: %v", err)
	case <-time.After(20 * time.Second):
		t.Fatal("ALTER did not finish after releasing its boundary")
	}

	require.NoError(t, kv.RunInNewTxn(context.Background(), store, false, func(_ context.Context, txn kv.Transaction) error {
		m := meta.NewMutator(txn)
		var changed []string
		for i, tableID := range tableIDs {
			info, err := m.GetTable(schema.ID, tableID)
			require.NoError(t, err)
			for _, col := range info.Columns {
				switch col.Name.L {
				case "a", "b", "k", "l", "x", "y", "i", "j", "z":
					t.Logf("persisted metadata after rejected ALTER: %s.%s type=%d", names[i], col.Name.L, col.GetType())
					if col.GetType() != mysql.TypeLong {
						changed = append(changed, fmt.Sprintf("%s.%s type=%d", names[i], col.Name.L, col.GetType()))
					}
				}
			}
		}
		require.Empty(t, changed, "persisted metadata changed despite rejected ALTER")
		return nil
	}))
}

func TestNestedMaterializedViewModifyColumnRejectsDownstreamUsage(t *testing.T) {
	for _, mode := range []string{"preflight", "worker", "multi_worker"} {
		for _, tc := range []struct {
			name      string
			column    string
			columns   string
			selectSQL string
			err       string
		}{
			{name: "where", column: "a", columns: "(z, cnt)", selectSQL: "select x, count(1) from mv2 where x > 0 group by x", err: "WHERE clause"},
			{name: "aggregate", column: "b", columns: "(z, total, cnt)", selectSQL: "select x, sum(y), count(1) from mv2 group by x", err: "non-direct SELECT expressions"},
		} {
			t.Run(tc.name+"/"+mode, func(t *testing.T) {
				store, dom := testkit.CreateMockStoreAndDomain(t)
				tk := testkit.NewTestKit(t, store)
				tk.MustExec("use test")
				tk.MustExec("create table t (a int not null, b int not null)")
				tk.MustExec("insert into t values (1, 10)")
				tk.MustExec("create materialized view log on t (a, b)")
				tk.MustExec("create materialized view mv1 (k, l, cnt) as select a, b, count(1) from t group by a, b")
				tk.MustExec("create materialized view log on mv1 (k, l)")
				tk.MustExec("create materialized view mv2 (x, y, cnt) as select k, l, count(1) from mv1 group by k, l")
				tk.MustExec("create materialized view log on mv2 (x, y)")
				alterSQL := fmt.Sprintf("alter table t modify column %s bigint not null", tc.column)
				if mode == "multi_worker" {
					alterSQL = "alter table t modify column a bigint not null, modify column b bigint not null"
				}
				var jobW *ddl.JobWrapper
				if mode != "preflight" {
					require.NoError(t, sessiontxn.NewTxn(context.Background(), tk.Session()))
					stmt, err := parser.New().ParseOneStmt(alterSQL, "", "")
					require.NoError(t, err)
					is := dom.InfoSchema()
					schema, ok := is.SchemaByName(pmodel.NewCIStr("test"))
					require.True(t, ok)
					base, err := is.TableByName(context.Background(), schema.Name, pmodel.NewCIStr("t"))
					require.NoError(t, err)
					var subJobs []*model.SubJob
					for _, spec := range stmt.(*ast.AlterTableStmt).Specs {
						columnJob, err := ddl.GetModifiableColumnJob(context.Background(), tk.Session(), is,
							ast.Ident{Schema: schema.Name, Name: base.Meta().Name}, spec.NewColumns[0].Name.Name, schema, base, spec)
						require.NoError(t, err)
						if jobW == nil {
							jobW = columnJob
						}
						subJobs = append(subJobs, &model.SubJob{
							Type: columnJob.Type, JobArgs: columnJob.JobArgs,
							Revertible: true, ReorgTp: columnJob.ReorgMeta.ReorgTp,
							CtxVars: columnJob.CtxVars, InvolvingSchemaInfo: columnJob.InvolvingSchemaInfo,
						})
					}
					if mode == "multi_worker" {
						jobW.Type = model.ActionMultiSchemaChange
						jobW.MultiSchemaInfo = &model.MultiSchemaInfo{Revertible: true, SubJobs: subJobs}
						jobW = ddl.NewJobWrapperWithArgs(jobW.Job, &model.EmptyArgs{}, false)
					}
				}
				// Build the worker's job before adding the incompatible downstream dependency.
				tk.MustExec("create materialized view mv3 " + tc.columns + " as " + tc.selectSQL)
				const typesSQL = "select table_name, column_name, column_type from information_schema.columns where table_schema = 'test' order by table_name, ordinal_position"
				before := tk.MustQuery(typesSQL).Rows()
				var err error
				if mode != "preflight" {
					require.NoError(t, sessiontxn.NewTxn(context.Background(), tk.Session()))
					tk.Session().SetValue(sessionctx.QueryString, alterSQL)
					err = dom.DDLExecutor().(ddl.ExecutorForTest).DoDDLJobWrapper(tk.Session(), jobW)
				} else {
					err = tk.ExecToErr(alterSQL)
				}
				require.ErrorContains(t, err, tc.err)
				require.Equal(t, before, tk.MustQuery(typesSQL).Rows())
				tk.MustQuery("select * from mv2").Check(testkit.Rows("1 10 1"))
			})
		}
	}
}

func TestCreateMaterializedViewHistoryJobSchemaVersion(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv_hist_schema_ver (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")

	rows := tk.MustQuery("admin show ddl jobs where JOB_TYPE='create materialized view'").Rows()
	require.NotEmpty(t, rows)
	jobID, err := strconv.ParseInt(fmt.Sprint(rows[0][0]), 10, 64)
	require.NoError(t, err)
	historyJob, err := ddl.GetHistoryJobByID(tk.Session(), jobID)
	require.NoError(t, err)
	require.Greater(t, historyJob.BinlogInfo.SchemaVersion, int64(0))
	mvTable, err := dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv_hist_schema_ver"))
	require.NoError(t, err)
	require.NotNil(t, historyJob.BinlogInfo.TableInfo)
	require.Equal(t, mvTable.Meta().ID, historyJob.BinlogInfo.TableInfo.ID)
	require.Equal(t, mvTable.Meta().Name, historyJob.BinlogInfo.TableInfo.Name)
}

func TestExchangePartitionRejectsMaterializedViewRelatedTable(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@tidb_enable_exchange_partition=1")
	defer tk.MustExec("set @@tidb_enable_exchange_partition=0")

	tk.MustExec(`create table t_base (
  id bigint not null primary key,
  v int not null
)`)
	tk.MustExec(`create table pt (
  id bigint not null primary key,
  v int not null
)
partition by range (id) (
  partition p0 values less than (100),
  partition p1 values less than maxvalue
)`)
	tk.MustExec("insert into t_base values (98, 10), (99, 20)")
	tk.MustExec("insert into pt values (1, 1), (2, 2), (101, 1001), (102, 1002)")

	tk.MustExec("create materialized view log on t_base (id, v)")
	tk.MustExec(`create table pt_mlog (
  id bigint not null,
  v int not null,
  _MLOG$_DML_TYPE varchar(1) not null,
  _MLOG$_OLD_NEW tinyint not null
)
partition by range (v) (
  partition p0 values less than (100),
  partition p1 values less than maxvalue
)`)
	err := tk.ExecToErr("alter table pt_mlog exchange partition p0 with table `$mlog$t_base`")
	require.ErrorContains(t, err, "EXCHANGE PARTITION on non-partitioned table with materialized view log")

	err = tk.ExecToErr("alter table pt exchange partition p0 with table t_base")
	require.ErrorContains(t, err, "EXCHANGE PARTITION on non-partitioned table with materialized view log")

	tk.MustExec(`create materialized view mv (v, cnt, s_id)
refresh fast
as
select v, count(*) as cnt, sum(id) as s_id
from t_base
group by v`)
	tk.MustExec("refresh materialized view mv fast")

	err = tk.ExecToErr("alter table pt exchange partition p0 with table t_base")
	require.ErrorContains(t, err, "EXCHANGE PARTITION on non-partitioned table with materialized view dependencies")

	tk.MustExec("create database repro015")
	tk.MustExec("use repro015")
	tk.MustExec(`create table t_base (
  id bigint not null,
  v int not null primary key
)
partition by range (v) (
  partition p0 values less than (100),
  partition p1 values less than maxvalue
)`)
	err = tk.ExecToErr("create materialized view log on repro015.t_base (id, v)")
	require.ErrorContains(t, err, "CREATE MATERIALIZED VIEW LOG on partition table")
	err = tk.ExecToErr(`create materialized view repro015.mv (cnt, v)
refresh fast
as
select count(*) as cnt, v
from repro015.t_base
group by v`)
	require.ErrorContains(t, err, "CREATE MATERIALIZED VIEW on partition table")

	tk.MustExec("drop table repro015.t_base")
	tk.MustExec(`create table repro015.t_base (
  id bigint not null,
  v int not null
)`)
	tk.MustExec(`create table repro015.pt (
  id bigint not null,
  v int not null primary key
)
partition by range (v) (
  partition p0 values less than (100),
  partition p1 values less than maxvalue
)`)
	tk.MustExec("create materialized view log on repro015.t_base (id, v)")
	tk.MustExec(`create materialized view repro015.mv (cnt, v)
refresh fast
as
select count(*) as cnt, v
from repro015.t_base
group by v`)
	tk.MustExec("refresh materialized view repro015.mv fast")
	err = tk.ExecToErr("alter table repro015.pt exchange partition p0 with table repro015.mv")
	require.ErrorContains(t, err, "EXCHANGE PARTITION on non-partitioned table materialized view table")
}

func TestAlterTablePartitioningRejectsMaterializedViewBaseTable(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec(`create table t_base (
  id bigint not null,
  v int not null
)`)
	tk.MustExec("create materialized view log on t_base (id, v)")
	err := tk.ExecToErr(`alter table t_base
partition by range (id) (
  partition p0 values less than (100),
  partition p1 values less than maxvalue
)`)
	require.ErrorContains(t, err, "ALTER TABLE ... PARTITION BY with materialized view log")

	tk.MustExec(`create table t_base_part (
  id bigint not null,
  v int not null
)
partition by range (id) (
  partition p0 values less than (100),
  partition p1 values less than maxvalue
)`)
	err = tk.ExecToErr("create materialized view log on t_base_part (id, v)")
	require.ErrorContains(t, err, "CREATE MATERIALIZED VIEW LOG on partition table")
}

func TestMaterializedViewDDLProtectsMinMaxSupportingBaseTableIndexes(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	createMinMaxMV := func(baseTable, mvName, indexDDL string) {
		tk.MustExec(fmt.Sprintf(
			"create table %s (a int not null, b int not null, c int not null%s)",
			baseTable,
			indexDDL,
		))
		tk.MustExec(fmt.Sprintf(
			"create materialized view log on %s (a, b, c) purge next date_add(now(), interval 1 hour)",
			baseTable,
		))
		tk.MustExec(fmt.Sprintf(
			"create materialized view %s (a, b, minc, cnt) refresh fast next now() as select a, b, min(c), count(1) from %s group by a, b",
			mvName,
			baseTable,
		))
	}

	createMinMaxMV("t_drop_idx", "mv_drop_idx", ", index idx_ab(a, b)")
	err := tk.ExecToErr("drop index idx_ab on t_drop_idx")
	require.ErrorContains(t, err, "required by materialized view mv_drop_idx")
	require.ErrorContains(t, err, "MIN/MAX fast refresh")

	createMinMaxMV("t_alter_drop_idx", "mv_alter_drop_idx", ", index idx_ab(a, b)")
	err = tk.ExecToErr("alter table t_alter_drop_idx drop index idx_ab")
	require.ErrorContains(t, err, "required by materialized view mv_alter_drop_idx")
	require.ErrorContains(t, err, "MIN/MAX fast refresh")

	createMinMaxMV("t_invisible_idx", "mv_invisible_idx", ", index idx_ab(a, b)")
	err = tk.ExecToErr("alter table t_invisible_idx alter index idx_ab invisible")
	require.ErrorContains(t, err, "required by materialized view mv_invisible_idx")
	require.ErrorContains(t, err, "MIN/MAX fast refresh")

	tk.MustExec("create table t_create_invisible_idx (a int not null, b int not null, c int not null, index idx_ab(a, b))")
	tk.MustExec("create materialized view log on t_create_invisible_idx (a, b, c) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("alter table t_create_invisible_idx alter index idx_ab invisible")
	err = tk.ExecToErr("create materialized view mv_create_invisible_idx (a, b, minc, cnt) refresh fast next now() as select a, b, min(c), count(1) from t_create_invisible_idx group by a, b")
	require.ErrorContains(t, err, "requires base table index whose leading columns cover all GROUP BY columns")

	tk.MustExec("create table t_drop_pk (a int not null primary key nonclustered, c int not null)")
	tk.MustExec("create materialized view log on t_drop_pk (a, c) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv_drop_pk (a, minc, cnt) refresh fast next now() as select a, min(c), count(1) from t_drop_pk group by a")
	err = tk.ExecToErr("alter table t_drop_pk drop primary key")
	require.ErrorContains(t, err, "required by materialized view mv_drop_pk")
	require.ErrorContains(t, err, "MIN/MAX fast refresh")

	createMinMaxMV("t_alt_idx", "mv_alt_idx", ", index idx_ab(a, b), index idx_ba(b, a)")
	tk.MustExec("alter table t_alt_idx alter index idx_ab invisible")
	tk.MustExec("drop index idx_ab on t_alt_idx")
	tk.MustExec("insert into t_alt_idx values (1, 2, 10), (1, 2, 5)")
	tk.MustExec("refresh materialized view mv_alt_idx fast")
	tk.MustQuery("select a, b, minc, cnt from mv_alt_idx").Check(testkit.Rows("1 2 5 2"))

	createMinMaxMVWithWhere := func(baseTable, mvName string) {
		tk.MustExec(fmt.Sprintf(
			"create table %s (a int not null, b int not null, c int not null, index idx_ab(a, b), index idx_ba(b, a))",
			baseTable,
		))
		tk.MustExec(fmt.Sprintf(
			"create materialized view log on %s (a, b, c) purge next date_add(now(), interval 1 hour)",
			baseTable,
		))
		tk.MustExec(fmt.Sprintf(
			"create materialized view %s (a, b, minc, cnt) refresh fast next now() as select a, b, min(c), count(1) from %s where c > 0 group by a, b",
			mvName,
			baseTable,
		))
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
}

func TestMaterializedViewDDLProtectsMinMaxSupportingBaseTableIndexesAgainstConcurrentDrop(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_concurrent_drop_idx (a int not null, b int not null, c int not null, index idx_ab(a, b), index idx_ba(b, a))")
	tk.MustExec("create materialized view log on t_concurrent_drop_idx (a, b, c) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv_concurrent_drop_idx (a, b, minc, cnt) refresh fast next now() as select a, b, min(c), count(1) from t_concurrent_drop_idx group by a, b")

	var pausedJobID int64
	pauseCh := make(chan struct{})
	blockedCh := make(chan struct{}, 1)
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/onJobRunBefore", func(job *model.Job) {
		if job.Type != model.ActionDropIndex || job.TableName != "t_concurrent_drop_idx" || job.SchemaState != model.StatePublic {
			return
		}
		if !atomic.CompareAndSwapInt64(&pausedJobID, 0, job.ID) {
			return
		}
		select {
		case blockedCh <- struct{}{}:
		default:
		}
		<-pauseCh
	})

	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	tk2 := testkit.NewTestKit(t, store)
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

	close(pauseCh)
	wg.Wait()

	require.NoError(t, err1)
	require.ErrorContains(t, err2, "required by materialized view mv_concurrent_drop_idx")
	require.ErrorContains(t, err2, "MIN/MAX fast refresh")

	tk.MustExec("insert into t_concurrent_drop_idx values (1, 2, 10), (1, 2, 5)")
	tk.MustExec("refresh materialized view mv_concurrent_drop_idx fast")
	tk.MustQuery("select a, b, minc, cnt from mv_concurrent_drop_idx").Check(testkit.Rows("1 2 5 2"))
}

func TestShowMaterializedViews(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv (a, s, cnt) as select a, sum(b), count(1) from t group by a")
	tk.MustExec("create database test_show_mv_other")
	tk.MustExec("create table test_show_mv_other.t (a int not null, b int not null)")
	tk.MustExec("create materialized view log on test_show_mv_other.t (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view test_show_mv_other.mv_other (a, s, cnt) as select a, sum(b), count(1) from test_show_mv_other.t group by a")

	is := dom.InfoSchema()
	mvTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv"))
	require.NoError(t, err)
	mvID := mvTable.Meta().ID
	otherMVTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test_show_mv_other"), pmodel.NewCIStr("mv_other"))
	require.NoError(t, err)
	otherMVID := otherMVTable.Meta().ID

	tk.MustQuery("show materialized views").Check(testkit.Rows(fmt.Sprintf("%d mv", mvID)))
	tk.MustQuery(fmt.Sprintf("show materialized views where mview_id = %d", mvID)).
		Check(testkit.Rows(fmt.Sprintf("%d mv", mvID)))
	tk.MustQuery("show materialized views where mview_name = 'mv'").Check(testkit.Rows(fmt.Sprintf("%d mv", mvID)))
	tk.MustQuery("show materialized views where mview_name = 'mv_not_exist'").Check(testkit.Rows())
	tk.MustQuery("show materialized views from test_show_mv_other").
		Check(testkit.Rows(fmt.Sprintf("%d mv_other", otherMVID)))
	tk.MustQuery("show materialized views in test_show_mv_other like 'mv_%'").
		Check(testkit.Rows(fmt.Sprintf("%d mv_other", otherMVID)))
}

func TestShowMaterializedViewLogs(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create database test_show_mlog_other")
	tk.MustExec("create table test_show_mlog_other.t_other (a int not null, b int not null)")
	tk.MustExec("create materialized view log on test_show_mlog_other.t_other (a, b) purge next date_add(now(), interval 1 hour)")

	is := dom.InfoSchema()
	baseTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("t"))
	require.NoError(t, err)
	require.NotNil(t, baseTable.Meta().MaterializedViewBase)
	mlogID := baseTable.Meta().MaterializedViewBase.MLogID
	mlogTable, ok := is.TableByID(context.Background(), mlogID)
	require.True(t, ok)
	mlogName := mlogTable.Meta().Name.O
	baseID := baseTable.Meta().ID
	baseName := baseTable.Meta().Name.O
	otherBaseTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test_show_mlog_other"), pmodel.NewCIStr("t_other"))
	require.NoError(t, err)
	require.NotNil(t, otherBaseTable.Meta().MaterializedViewBase)
	otherMLogID := otherBaseTable.Meta().MaterializedViewBase.MLogID
	otherMLogTable, ok := is.TableByID(context.Background(), otherMLogID)
	require.True(t, ok)
	otherMLogName := otherMLogTable.Meta().Name.O
	otherExpected := fmt.Sprintf("%d %s %d %s", otherMLogID, otherMLogName, otherBaseTable.Meta().ID, otherBaseTable.Meta().Name.O)

	expected := fmt.Sprintf("%d %s %d %s", mlogID, mlogName, baseID, baseName)
	tk.MustQuery("show materialized view logs").Check(testkit.Rows(expected))
	tk.MustQuery(fmt.Sprintf("show materialized view logs where mlog_id = %d", mlogID)).
		Check(testkit.Rows(expected))
	tk.MustQuery(fmt.Sprintf("show materialized view logs where base_table_id = %d", baseID)).
		Check(testkit.Rows(expected))
	tk.MustQuery(fmt.Sprintf("show materialized view logs where mlog_name = '%s'", mlogName)).
		Check(testkit.Rows(expected))
	tk.MustQuery(fmt.Sprintf("show materialized view logs where base_table_name = '%s'", baseName)).
		Check(testkit.Rows(expected))
	tk.MustQuery("show materialized view logs where base_table_name = 't_not_exist'").Check(testkit.Rows())
	tk.MustQuery("show materialized view logs from test_show_mlog_other").
		Check(testkit.Rows(otherExpected))
	tk.MustQuery("show materialized view logs in test_show_mlog_other like '$mlog$%'").
		Check(testkit.Rows(otherExpected))
	tk.MustQuery("show materialized view logs in test_show_mlog_other like 'test_show_mlog_other.$mlog$%'").
		Check(testkit.Rows())

	tk.MustExec("create user 'show_mlog_u'@'%' identified by ''")
	defer tk.MustExec("drop user 'show_mlog_u'@'%'")
	tk.MustExec("grant select on test.t to 'show_mlog_u'@'%'")
	tkUser := testkit.NewTestKit(t, store)
	require.NoError(t, tkUser.Session().Auth(&auth.UserIdentity{Username: "show_mlog_u", Hostname: "%"}, nil, nil, nil))
	tkUser.MustQuery("show materialized view logs from test").Check(testkit.Rows())
	tk.MustExec("grant alter on test.`$mlog$t` to 'show_mlog_u'@'%'")
	tkUser.MustQuery("show materialized view logs from test").Check(testkit.Rows(expected))
}

func TestShowMaterializedViewStatusPrivilege(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_show_mv_status (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t_show_mv_status (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("insert into t_show_mv_status values (1, 10)")
	tk.MustExec("create materialized view mv_show_status (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t_show_mv_status group by a")

	is := dom.InfoSchema()
	mvTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv_show_status"))
	require.NoError(t, err)
	mvID := mvTable.Meta().ID
	baseTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("t_show_mv_status"))
	require.NoError(t, err)
	require.NotNil(t, baseTable.Meta().MaterializedViewBase)
	mlogTable, ok := is.TableByID(context.Background(), baseTable.Meta().MaterializedViewBase.MLogID)
	require.True(t, ok)

	mvExpected := func(pending int64) string {
		return fmt.Sprintf("%d mv_show_status %d %s %d", mvID, mlogTable.Meta().ID, mlogTable.Meta().Name.O, pending)
	}
	mlogExpected := func(pending int64) string {
		return fmt.Sprintf(
			"%d %s %d t_show_mv_status %d",
			mlogTable.Meta().ID,
			mlogTable.Meta().Name.O,
			baseTable.Meta().ID,
			pending,
		)
	}

	tk.MustQuery("show materialized view test.mv_show_status remain_logs").Check(testkit.Rows(mvExpected(0)))
	tk.MustQuery("show materialized view log on test.t_show_mv_status wait_purge").Check(testkit.Rows(mlogExpected(1)))

	tk.MustExec("insert into t_show_mv_status values (2, 20)")
	tk.MustQuery("show materialized view test.mv_show_status remain_logs").Check(testkit.Rows(mvExpected(1)))
	tk.MustQuery("show materialized view log on test.t_show_mv_status wait_purge").Check(testkit.Rows(mlogExpected(1)))

	tk.MustExec("refresh materialized view mv_show_status complete delta apply")
	tk.MustQuery("show materialized view test.mv_show_status remain_logs").Check(testkit.Rows(mvExpected(0)))
	tk.MustQuery("show materialized view log on test.t_show_mv_status wait_purge").Check(testkit.Rows(mlogExpected(2)))

	tk.MustExec("create user 'show_mv_status_u'@'%' identified by ''")
	defer tk.MustExec("drop user 'show_mv_status_u'@'%'")
	tkUser := testkit.NewTestKit(t, store)
	require.NoError(t, tkUser.Session().Auth(&auth.UserIdentity{Username: "show_mv_status_u", Hostname: "%"}, nil, nil, nil))

	err = tkUser.ExecToErr("show materialized view test.mv_show_status remain_logs")
	require.ErrorContains(t, err, "SHOW VIEW command denied")
	err = tkUser.ExecToErr("show materialized view log on test.t_show_mv_status wait_purge")
	require.ErrorContains(t, err, "SHOW VIEW command denied")

	tk.MustExec("grant show view on test.mv_show_status to 'show_mv_status_u'@'%'")
	tkUser.MustQuery("show materialized view test.mv_show_status remain_logs").Check(testkit.Rows(mvExpected(0)))
	err = tkUser.ExecToErr("show materialized view log on test.t_show_mv_status wait_purge")
	require.ErrorContains(t, err, "SHOW VIEW command denied")

	tk.MustExec("grant show view on test.`$mlog$t_show_mv_status` to 'show_mv_status_u'@'%'")
	tkUser.MustQuery("show materialized view log on test.t_show_mv_status wait_purge").Check(testkit.Rows(mlogExpected(2)))
}

func TestShowMaterializedViewRemainLogs(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_remain_logs (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t_remain_logs (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv_remain_logs (a, s, cnt) refresh fast as select a, sum(b), count(1) from t_remain_logs group by a")

	is := dom.InfoSchema()
	mvTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv_remain_logs"))
	require.NoError(t, err)
	baseTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("t_remain_logs"))
	require.NoError(t, err)
	require.NotNil(t, baseTable.Meta().MaterializedViewBase)
	mlogID := baseTable.Meta().MaterializedViewBase.MLogID
	mlogTable, ok := is.TableByID(context.Background(), mlogID)
	require.True(t, ok)

	expectedRow := func(remainLogs int64) string {
		return fmt.Sprintf("%d mv_remain_logs %d %s %d", mvTable.Meta().ID, mlogID, mlogTable.Meta().Name.O, remainLogs)
	}
	tk.MustQuery("show materialized view mv_remain_logs remain_logs").Check(testkit.Rows(expectedRow(0)))

	tk.MustExec("insert into t_remain_logs values (1, 10), (1, 20), (2, 30)")
	tk.MustQuery("show materialized view mv_remain_logs remain_logs").Check(testkit.Rows(expectedRow(3)))

	tk.MustExec("refresh materialized view mv_remain_logs fast")
	tk.MustQuery("show materialized view mv_remain_logs remain_logs").Check(testkit.Rows(expectedRow(0)))

	err = tk.QueryToErr("show materialized view t_remain_logs remain_logs")
	require.ErrorContains(t, err, "is not MATERIALIZED VIEW")
	err = tk.ExecToErr("show materialized view mv_remain_logs unknown_option")
	require.ErrorContains(t, err, "syntax error: expected REMAIN_LOGS")
}

func TestShowMaterializedViewLogWaitPurge(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_wait_purge (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t_wait_purge (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv_wait_purge (a, s, cnt) refresh fast as select a, sum(b), count(1) from t_wait_purge group by a")

	is := dom.InfoSchema()
	baseTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("t_wait_purge"))
	require.NoError(t, err)
	require.NotNil(t, baseTable.Meta().MaterializedViewBase)
	mlogID := baseTable.Meta().MaterializedViewBase.MLogID
	mlogTable, ok := is.TableByID(context.Background(), mlogID)
	require.True(t, ok)

	expectedRow := func(waitPurge int64) string {
		return fmt.Sprintf("%d %s %d t_wait_purge %d", mlogID, mlogTable.Meta().Name.O, baseTable.Meta().ID, waitPurge)
	}
	tk.MustQuery("show materialized view log on t_wait_purge wait_purge").Check(testkit.Rows(expectedRow(0)))

	tk.MustExec("insert into t_wait_purge values (1, 10), (1, 20), (2, 30)")
	tk.MustQuery("show materialized view log on t_wait_purge wait_purge").Check(testkit.Rows(expectedRow(0)))

	tk.MustExec("refresh materialized view mv_wait_purge fast")
	tk.MustQuery("show materialized view log on t_wait_purge wait_purge").Check(testkit.Rows(expectedRow(3)))

	tk.MustExec("purge materialized view log on t_wait_purge")
	tk.MustQuery("show materialized view log on t_wait_purge wait_purge").Check(testkit.Rows(expectedRow(0)))

	tk.MustExec("create temporary table t_wait_purge (a int)")
	tk.MustQuery("show materialized view log on t_wait_purge wait_purge").Check(testkit.Rows(expectedRow(0)))

	tk.MustExec("create table t_wait_purge_no_log (a int)")
	err = tk.QueryToErr("show materialized view log on t_wait_purge_no_log wait_purge")
	require.ErrorContains(t, err, "materialized view log does not exist for base table test.t_wait_purge_no_log")
	err = tk.ExecToErr("show materialized view log on t_wait_purge unknown_option")
	require.ErrorContains(t, err, "syntax error: expected WAIT_PURGE")
}

func TestInformationSchemaTiDBMViews(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv_meta (a, s, cnt) comment='mv-meta' refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")

	is := dom.InfoSchema()
	mvTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv_meta"))
	require.NoError(t, err)
	mvID := mvTable.Meta().ID

	tk.MustQuery("select table_catalog, table_schema, mview_id, mview_name, mview_comment, refresh_method, refresh_start, refresh_next from information_schema.tidb_mviews where table_schema = 'test' and mview_name = 'mv_meta'").
		Check(testkit.Rows(fmt.Sprintf("def test %d mv_meta mv-meta FAST  DATE_ADD(NOW(), INTERVAL 1 HOUR)", mvID)))
	tk.MustQuery("select mview_modify_time is not null from information_schema.tidb_mviews where table_schema = 'test' and mview_name = 'mv_meta'").
		Check(testkit.Rows("1"))
	tk.MustQuery("select mview_sql_content like 'SELECT%' from information_schema.tidb_mviews where table_schema = 'test' and mview_name = 'mv_meta'").
		Check(testkit.Rows("1"))
}

func TestInformationSchemaTiDBMLogs(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t (a, b) purge start with now() next date_add(now(), interval 1 hour)")

	is := dom.InfoSchema()
	baseTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("t"))
	require.NoError(t, err)
	mlogID := baseTable.Meta().MaterializedViewBase.MLogID
	baseID := baseTable.Meta().ID

	tk.MustQuery("select table_catalog, table_schema, mlog_id, mlog_name, mlog_columns, base_table_catalog, base_table_schema, base_table_id, base_table_name, purge_method, purge_start, purge_next from information_schema.tidb_mlogs where table_schema = 'test' and mlog_name = '$mlog$t'").
		Check(testkit.Rows(fmt.Sprintf("def test %d $mlog$t a,b def test %d t DEFERRED NOW() DATE_ADD(NOW(), INTERVAL 1 HOUR)", mlogID, baseID)))
}

func TestCreateMaterializedViewLogColumnKeyFlag(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table base_test(id int, v1 int, v2 int, v3 int, v4 int, index k(v1,v2,v3,v4))")
	tk.MustExec("create materialized view log on base_test(v1, v2) purge next date_add(now(), interval 1 hour)")
	tk.MustQuery("select column_key from information_schema.columns where table_schema='test' and table_name='$mlog$base_test' and column_name='v1'").
		Check(testkit.Rows(""))
	tk.MustQuery("select column_key from information_schema.columns where table_schema='test' and table_name='$mlog$base_test' and column_name='v2'").
		Check(testkit.Rows(""))
}

func TestCreateMaterializedViewColumnFlags(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table base_mv_flags(id bigint not null auto_increment primary key, g1 int not null, v1 bigint not null, key idx_g1_id(g1, id))")
	tk.MustExec("create materialized view log on base_mv_flags(id, g1, v1) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv_flags (g1, cnt, s_v1, min_id, max_id) as select g1, count(1), sum(v1), min(id), max(id) from base_mv_flags group by g1")
	tk.MustQuery("select column_key from information_schema.columns where table_schema='test' and table_name='mv_flags' and column_name='min_id'").
		Check(testkit.Rows(""))
	tk.MustQuery("select extra from information_schema.columns where table_schema='test' and table_name='mv_flags' and column_name='min_id'").
		Check(testkit.Rows(""))
	tk.MustQuery("select column_key from information_schema.columns where table_schema='test' and table_name='mv_flags' and column_name='max_id'").
		Check(testkit.Rows(""))
	tk.MustQuery("select extra from information_schema.columns where table_schema='test' and table_name='mv_flags' and column_name='max_id'").
		Check(testkit.Rows(""))
}

func TestShowCreateMaterializedView(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_show_mv (a int, b int not null)")
	tk.MustExec("create materialized view log on t_show_mv (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv_show_mv (a, s, cnt) comment = 'c1' shard_row_id_bits = 2 pre_split_regions = 2 refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t_show_mv group by a")

	rows := tk.MustQuery("show create materialized view mv_show_mv").Rows()
	require.Len(t, rows, 1)
	require.Equal(t, "mv_show_mv", rows[0][0])
	showCreate, ok := rows[0][1].(string)
	require.True(t, ok)
	require.Contains(t, showCreate, "CREATE MATERIALIZED VIEW `mv_show_mv` (`a`, `s`, `cnt`)")
	require.Contains(t, showCreate, "COMMENT = 'c1'")
	require.Contains(t, showCreate, "SHARD_ROW_ID_BITS = 2 PRE_SPLIT_REGIONS = 2")
	require.Contains(t, showCreate, "REFRESH FAST NEXT DATE_ADD(NOW(), INTERVAL 1 HOUR)")
	require.NotContains(t, showCreate, "ATTRIBUTES='")
	require.Contains(t, showCreate, "AS SELECT `a`,SUM(`b`),COUNT(1) FROM `test`.`t_show_mv` GROUP BY `a`")
	_, err := parser.New().ParseOneStmt(showCreate, "", "")
	require.NoError(t, err)
	require.Equal(t, "utf8mb4", rows[0][2])
	require.Equal(t, "utf8mb4_bin", rows[0][3])

	tk.MustExec("create materialized view mv_show_mv_attr (a, s, cnt) refresh fast attributes='mview_alert_warning=5,mview_alert_overdue=10,mview_alert_refresh_failed=yes' as select a, sum(b), count(1) from t_show_mv group by a")
	attrRows := tk.MustQuery("show create materialized view mv_show_mv_attr").Rows()
	require.Len(t, attrRows, 1)
	attrShowCreate, ok := attrRows[0][1].(string)
	require.True(t, ok)
	require.Contains(t, attrShowCreate, "ATTRIBUTES='mview_alert_warning=5,mview_alert_overdue=10,mview_alert_refresh_failed=yes'")

	tk.MustExec("create materialized view mv_show_mv_attr_partial (a, s, cnt) refresh fast attributes='mview_alert_warning=0,mview_alert_overdue=10' as select a, sum(b), count(1) from t_show_mv group by a")
	attrPartialRows := tk.MustQuery("show create materialized view mv_show_mv_attr_partial").Rows()
	require.Len(t, attrPartialRows, 1)
	attrPartialShowCreate, ok := attrPartialRows[0][1].(string)
	require.True(t, ok)
	require.Contains(t, attrPartialShowCreate, "ATTRIBUTES='mview_alert_overdue=10'")
	require.NotContains(t, attrPartialShowCreate, "mview_alert_warning=0")
}

func TestMaterializedViewCommentLength(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_mv_comment_len (id bigint not null primary key, g1 int not null, v1 bigint not null, key idx_g1(g1))")
	tk.MustExec("create materialized view log on t_mv_comment_len (id, g1, v1)")

	maxTableCommentLength := ddl.MaxCommentLength * 2
	commentMaxLen := strings.Repeat("y", maxTableCommentLength)
	commentTooLong := strings.Repeat("y", maxTableCommentLength+1)
	createMVSQL := func(name string, comment string) string {
		return fmt.Sprintf("create materialized view %s (g1, cnt) comment = '%s' refresh fast as select g1, count(1) from t_mv_comment_len group by g1", name, comment)
	}
	errTooLongComment := func(name string) string {
		return fmt.Sprintf("Comment for table '%s' is too long (max = %d)", name, maxTableCommentLength)
	}
	warnTooLongComment := func(name string) string {
		return fmt.Sprintf("Warning|1628|%s", errTooLongComment(name))
	}
	truncatedCommentLen := fmt.Sprintf("%d", maxTableCommentLength)

	tk.MustExec("set @@sql_mode='STRICT_TRANS_TABLES'")
	tk.MustExec(createMVSQL("mv_comment_max", commentMaxLen))
	err := tk.ExecToErr(createMVSQL("mv_comment_too_long", commentTooLong))
	require.ErrorContains(t, err, errTooLongComment("mv_comment_too_long"))

	tk.MustExec("create materialized view mv_alter_comment (g1, cnt) refresh fast as select g1, count(1) from t_mv_comment_len group by g1")
	tk.MustExec(fmt.Sprintf("alter materialized view mv_alter_comment comment = '%s'", commentMaxLen))
	err = tk.ExecToErr(fmt.Sprintf("alter materialized view mv_alter_comment comment = '%s'", commentTooLong))
	require.ErrorContains(t, err, errTooLongComment("mv_alter_comment"))

	tk.MustExec("set @@sql_mode=''")
	tk.MustExec(createMVSQL("mv_comment_truncated", commentTooLong))
	tk.MustQuery("show warnings").Check(testkit.RowsWithSep("|",
		warnTooLongComment("mv_comment_truncated"),
	))
	tk.MustQuery("select length(table_comment) from information_schema.tables where table_schema = 'test' and table_name = 'mv_comment_truncated'").Check(testkit.Rows(truncatedCommentLen))

	tk.MustExec("create materialized view mv_alter_comment_truncated (g1, cnt) refresh fast as select g1, count(1) from t_mv_comment_len group by g1")
	tk.MustExec(fmt.Sprintf("alter materialized view mv_alter_comment_truncated comment = '%s'", commentTooLong))
	tk.MustQuery("show warnings").Check(testkit.RowsWithSep("|",
		warnTooLongComment("mv_alter_comment_truncated"),
	))
	tk.MustQuery("select length(table_comment) from information_schema.tables where table_schema = 'test' and table_name = 'mv_alter_comment_truncated'").Check(testkit.Rows(truncatedCommentLen))
}

func TestCreateMaterializedViewRefreshExprTypeValidation(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")

	err := tk.ExecToErr("create materialized view mv_bad_next (a, s, cnt) refresh fast next 300 as select a, sum(b), count(1) from t group by a")
	require.ErrorContains(t, err, "REFRESH NEXT expression must return DATE/DATETIME/TIMESTAMP")

	err = tk.ExecToErr("create materialized view mv_bad_start (a, s, cnt) refresh fast start with 1 next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	require.ErrorContains(t, err, "REFRESH START WITH expression must return DATE/DATETIME/TIMESTAMP")

	tk.MustExec("create materialized view mv_ok (a, s, cnt) refresh fast start with now() next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	tk.MustExec("create materialized view mv_date (a, s, cnt) refresh fast start with current_date next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	tk.MustExec("drop materialized view mv_date")
	tk.MustExec("drop materialized view mv_ok")
	tk.MustExec("drop materialized view log on t")
}

func TestAlterMaterializedViewRefreshExprTypeValidation(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv_ok (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")

	err := tk.ExecToErr("alter materialized view mv_ok refresh next 300")
	require.ErrorContains(t, err, "REFRESH NEXT expression must return DATE/DATETIME/TIMESTAMP")

	err = tk.ExecToErr("alter materialized view mv_ok refresh start with 1 next date_add(now(), interval 1 hour)")
	require.ErrorContains(t, err, "REFRESH START WITH expression must return DATE/DATETIME/TIMESTAMP")

	tk.MustExec("alter materialized view mv_ok refresh start with current_date next date_add(now(), interval 1 hour)")
	tk.MustExec("drop materialized view mv_ok")
	tk.MustExec("drop materialized view log on t")
}

func TestAlterMaterializedViewAttributesUpdatesAlertThresholds(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv_attr (a, s, cnt) refresh fast next date_add(now(), interval 2 hour) attributes='mview_alert_warning=300,mview_alert_overdue=600,mview_alert_refresh_failed=no' as select a, sum(b), count(1) from t group by a")

	getMViewMeta := func() *model.MaterializedViewInfo {
		is := dom.InfoSchema()
		mvTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv_attr"))
		require.NoError(t, err)
		require.NotNil(t, mvTable.Meta().MaterializedView)
		return mvTable.Meta().MaterializedView
	}

	mvInfo := getMViewMeta()
	require.Equal(t, int64(300), mvInfo.AlertWarningSec)
	require.Equal(t, int64(600), mvInfo.AlertOverdueSec)
	require.False(t, mvInfo.AlertRefreshFailed)
	require.Equal(t, "DATE_ADD(NOW(), INTERVAL 2 HOUR)", mvInfo.RefreshNext)

	tk.MustExec("alter materialized view mv_attr attributes='mview_alert_warning=5,mview_alert_overdue=5,mview_alert_refresh_failed=yes'")
	mvInfo = getMViewMeta()
	require.Equal(t, int64(5), mvInfo.AlertWarningSec)
	require.Equal(t, int64(5), mvInfo.AlertOverdueSec)
	require.True(t, mvInfo.AlertRefreshFailed)
	require.Equal(t, "DATE_ADD(NOW(), INTERVAL 2 HOUR)", mvInfo.RefreshNext)

	tk.MustExec("alter materialized view mv_attr refresh next date_add(now(), interval 25 minute)")
	tk.MustExec("alter materialized view mv_attr attributes='mview_alert_warning=10,mview_alert_overdue=20,mview_alert_refresh_failed=no'")
	mvInfo = getMViewMeta()
	require.Equal(t, int64(10), mvInfo.AlertWarningSec)
	require.Equal(t, int64(20), mvInfo.AlertOverdueSec)
	require.False(t, mvInfo.AlertRefreshFailed)
	require.Equal(t, "DATE_ADD(NOW(), INTERVAL 25 MINUTE)", mvInfo.RefreshNext)

	err := tk.ExecToErr("alter materialized view mv_attr attributes='unknown=1'")
	require.ErrorContains(t, err, "unsupported ATTRIBUTES key")
	err = tk.ExecToErr("alter materialized view mv_attr attributes='mview_alert_refresh_failed=maybe'")
	require.ErrorContains(t, err, "must be yes or no")
	err = tk.ExecToErr("alter materialized view mv_attr attributes='mview_alert_warning=20,mview_alert_overdue=10'")
	require.ErrorContains(t, err, "must be less than or equal")
}

func TestAlterMaterializedViewRefreshUpdatesMetaAndNextUnixSeconds(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv (a, s, cnt) refresh fast next date_add(now(), interval 2 hour) as select a, sum(b), count(1) from t group by a")

	getMViewMeta := func() (int64, *model.MaterializedViewInfo) {
		is := dom.InfoSchema()
		mvTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv"))
		require.NoError(t, err)
		require.NotNil(t, mvTable.Meta().MaterializedView)
		return mvTable.Meta().ID, mvTable.Meta().MaterializedView
	}

	mviewID, mvInfo := getMViewMeta()
	require.Equal(t, "FAST", mvInfo.RefreshMethod)
	require.Equal(t, "", mvInfo.RefreshStartWith)
	require.Equal(t, "DATE_ADD(NOW(), INTERVAL 2 HOUR)", mvInfo.RefreshNext)

	tk.MustExec("alter materialized view mv refresh start with date_add(now(), interval 40 minute) next date_add(now(), interval 20 minute)")
	_, mvInfo = getMViewMeta()
	require.Equal(t, "FAST", mvInfo.RefreshMethod)
	require.Equal(t, "DATE_ADD(NOW(), INTERVAL 40 MINUTE)", mvInfo.RefreshStartWith)
	require.Equal(t, "DATE_ADD(NOW(), INTERVAL 20 MINUTE)", mvInfo.RefreshNext)
	tk.MustQuery(fmt.Sprintf(
		"select NEXT_REFRESH_UNIX_SECONDS is not null, NEXT_REFRESH_UNIX_SECONDS > TIMESTAMPDIFF(SECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP() + interval 30 minute), NEXT_REFRESH_UNIX_SECONDS < TIMESTAMPDIFF(SECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP() + interval 2 hour) from mysql.tidb_mview_refresh_info where MVIEW_ID = %d",
		mviewID,
	)).Check(testkit.Rows("1 1 1"))

	tk.MustExec("alter materialized view mv refresh next date_add(now(), interval 25 minute)")
	_, mvInfo = getMViewMeta()
	require.Equal(t, "FAST", mvInfo.RefreshMethod)
	require.Equal(t, "", mvInfo.RefreshStartWith)
	require.Equal(t, "DATE_ADD(NOW(), INTERVAL 25 MINUTE)", mvInfo.RefreshNext)
	tk.MustQuery(fmt.Sprintf(
		"select NEXT_REFRESH_UNIX_SECONDS is not null, NEXT_REFRESH_UNIX_SECONDS > TIMESTAMPDIFF(SECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP() + interval 15 minute), NEXT_REFRESH_UNIX_SECONDS < TIMESTAMPDIFF(SECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP() + interval 1 hour) from mysql.tidb_mview_refresh_info where MVIEW_ID = %d",
		mviewID,
	)).Check(testkit.Rows("1 1 1"))

	tk.MustExec("alter materialized view mv refresh")
	_, mvInfo = getMViewMeta()
	require.Equal(t, "FAST", mvInfo.RefreshMethod)
	require.Equal(t, "", mvInfo.RefreshStartWith)
	require.Equal(t, "", mvInfo.RefreshNext)
	tk.MustQuery(fmt.Sprintf(
		"select NEXT_REFRESH_UNIX_SECONDS is null from mysql.tidb_mview_refresh_info where MVIEW_ID = %d",
		mviewID,
	)).Check(testkit.Rows("1"))

	tk.MustExec("drop materialized view mv")
	tk.MustExec("drop materialized view log on t")
}

func TestAlterMaterializedViewRefreshUpdatesNextUnixSecondsWithAlterPrivilegeOnly(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv (a, s, cnt) refresh fast next date_add(now(), interval 2 hour) as select a, sum(b), count(1) from t group by a")
	tk.MustExec("create user 'mv_alter_refresh_u'@'%' identified by ''")
	defer tk.MustExec("drop user 'mv_alter_refresh_u'@'%'")
	tk.MustExec("grant alter on test.mv to 'mv_alter_refresh_u'@'%'")

	getMViewMeta := func() (int64, *model.MaterializedViewInfo) {
		is := dom.InfoSchema()
		mvTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv"))
		require.NoError(t, err)
		require.NotNil(t, mvTable.Meta().MaterializedView)
		return mvTable.Meta().ID, mvTable.Meta().MaterializedView
	}

	tkUser := testkit.NewTestKit(t, store)
	require.NoError(t, tkUser.Session().Auth(&auth.UserIdentity{Username: "mv_alter_refresh_u", Hostname: "%"}, nil, nil, nil))
	tkUser.MustExec("alter materialized view test.mv refresh next date_add(now(), interval 25 minute)")

	mviewID, mvInfo := getMViewMeta()
	require.Equal(t, "FAST", mvInfo.RefreshMethod)
	require.Equal(t, "", mvInfo.RefreshStartWith)
	require.Equal(t, "DATE_ADD(NOW(), INTERVAL 25 MINUTE)", mvInfo.RefreshNext)
	tk.MustQuery(fmt.Sprintf(
		"select NEXT_REFRESH_UNIX_SECONDS is not null, NEXT_REFRESH_UNIX_SECONDS > TIMESTAMPDIFF(SECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP() + interval 15 minute), NEXT_REFRESH_UNIX_SECONDS < TIMESTAMPDIFF(SECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP() + interval 1 hour) from mysql.tidb_mview_refresh_info where MVIEW_ID = %d",
		mviewID,
	)).Check(testkit.Rows("1 1 1"))
}

func TestAlterMaterializedViewRefreshDisableScheduleClearsAlert(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv (a, s, cnt) refresh fast next date_add(now(), interval 2 hour) as select a, sum(b), count(1) from t group by a")

	is := dom.InfoSchema()
	mvTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv"))
	require.NoError(t, err)
	mviewID := mvTable.Meta().ID

	tk.MustExec(fmt.Sprintf(
		"insert into mysql.tidb_mview_refresh_alert (MVIEW_ID, MVIEW_SCHEMA, MVIEW_NAME, ALERT_LEVEL, LAST_SUCCESS_SNAPSHOT_TIME, UPDATE_TIME) values (%d, 'test', 'mv', 'warning', UTC_TIMESTAMP(), UTC_TIMESTAMP())",
		mviewID,
	))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_alert where MVIEW_ID = %d", mviewID)).
		Check(testkit.Rows("1"))

	tk.MustExec("alter materialized view mv refresh")

	tk.MustQuery(fmt.Sprintf("select NEXT_REFRESH_UNIX_SECONDS is null from mysql.tidb_mview_refresh_info where MVIEW_ID = %d", mviewID)).
		Check(testkit.Rows("1"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_alert where MVIEW_ID = %d", mviewID)).
		Check(testkit.Rows("0"))
}

func TestAlterMaterializedViewRefreshDisableSchedulePreservesRefreshFailedAlert(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv (a, s, cnt) refresh fast next date_add(now(), interval 2 hour) as select a, sum(b), count(1) from t group by a")

	is := dom.InfoSchema()
	mvTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv"))
	require.NoError(t, err)
	mviewID := mvTable.Meta().ID

	tk.MustExec(fmt.Sprintf(
		"insert into mysql.tidb_mview_refresh_alert (MVIEW_ID, MVIEW_SCHEMA, MVIEW_NAME, ALERT_LEVEL, REFRESH_FAILED, LAST_SUCCESS_SNAPSHOT_TIME, UPDATE_TIME) values (%d, 'test', 'mv', 'warning', 'YES', UTC_TIMESTAMP(), UTC_TIMESTAMP())",
		mviewID,
	))

	tk.MustExec("alter materialized view mv refresh")

	tk.MustQuery(fmt.Sprintf("select NEXT_REFRESH_UNIX_SECONDS is null from mysql.tidb_mview_refresh_info where MVIEW_ID = %d", mviewID)).
		Check(testkit.Rows("1"))
	tk.MustQuery(fmt.Sprintf("select ALERT_LEVEL is null, REFRESH_FAILED from mysql.tidb_mview_refresh_alert where MVIEW_ID = %d", mviewID)).
		Check(testkit.Rows("1 YES"))
}

func TestAlterMaterializedViewRefreshDisableScheduleIgnoresAlertDeleteFailure(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv (a, s, cnt) refresh fast next date_add(now(), interval 2 hour) as select a, sum(b), count(1) from t group by a")

	is := dom.InfoSchema()
	mvTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv"))
	require.NoError(t, err)
	mviewID := mvTable.Meta().ID

	tk.MustExec(fmt.Sprintf(
		"insert into mysql.tidb_mview_refresh_alert (MVIEW_ID, MVIEW_SCHEMA, MVIEW_NAME, ALERT_LEVEL, LAST_SUCCESS_SNAPSHOT_TIME, UPDATE_TIME) values (%d, 'test', 'mv', 'warning', UTC_TIMESTAMP(), UTC_TIMESTAMP())",
		mviewID,
	))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_alert where MVIEW_ID = %d", mviewID)).
		Check(testkit.Rows("1"))

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockDeleteMaterializedViewRefreshAlertTableNotExists", "return(true)"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockDeleteMaterializedViewRefreshAlertTableNotExists"))
	}()

	tk.MustExec("alter materialized view mv refresh")

	tk.MustQuery(fmt.Sprintf("select NEXT_REFRESH_UNIX_SECONDS is null from mysql.tidb_mview_refresh_info where MVIEW_ID = %d", mviewID)).
		Check(testkit.Rows("1"))
}

func TestAlterMaterializedViewRefreshBestEffortInfoUpdateWarning(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tkLock := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tkLock.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv (a, s, cnt) refresh fast next date_add(now(), interval 2 hour) as select a, sum(b), count(1) from t group by a")

	getMViewMeta := func() (int64, *model.MaterializedViewInfo) {
		is := dom.InfoSchema()
		mvTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv"))
		require.NoError(t, err)
		require.NotNil(t, mvTable.Meta().MaterializedView)
		return mvTable.Meta().ID, mvTable.Meta().MaterializedView
	}

	mviewID, mvInfo := getMViewMeta()
	require.Equal(t, "DATE_ADD(NOW(), INTERVAL 2 HOUR)", mvInfo.RefreshNext)

	const expectedNextUnixSeconds int64 = 1_925_089_445
	tk.MustExec(fmt.Sprintf(
		"update mysql.tidb_mview_refresh_info set NEXT_REFRESH_UNIX_SECONDS = %d where MVIEW_ID = %d",
		expectedNextUnixSeconds,
		mviewID,
	))
	tkLock.MustExec("begin pessimistic")
	defer tkLock.MustExec("rollback")
	tkLock.MustExec(fmt.Sprintf(
		"update mysql.tidb_mview_refresh_info set NEXT_REFRESH_UNIX_SECONDS = NEXT_REFRESH_UNIX_SECONDS where MVIEW_ID = %d",
		mviewID,
	))

	tk.MustExec("alter materialized view mv refresh next date_add(now(), interval 25 minute)")
	tk.MustQuery("show warnings").CheckContain(
		"alter materialized view refresh: metadata updated but failed to update mysql.tidb_mview_refresh_info.NEXT_REFRESH_UNIX_SECONDS within 10s due to row lock contention",
	)

	_, mvInfo = getMViewMeta()
	require.Equal(t, "DATE_ADD(NOW(), INTERVAL 25 MINUTE)", mvInfo.RefreshNext)
	tk.MustQuery(fmt.Sprintf(
		"select NEXT_REFRESH_UNIX_SECONDS = %d from mysql.tidb_mview_refresh_info where MVIEW_ID = %d",
		expectedNextUnixSeconds,
		mviewID,
	)).Check(testkit.Rows("1"))
}

func TestCreateMaterializedViewRefreshInfoNextUnixSecondsDerivation(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")

	getMViewID := func(name string) int64 {
		is := dom.InfoSchema()
		mvTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr(name))
		require.NoError(t, err)
		return mvTable.Meta().ID
	}

	// START WITH and NEXT both present, START WITH is not near-now: NEXT_REFRESH_UNIX_SECONDS should use START WITH.
	tk.MustExec("create materialized view mv_start_only (a, s, cnt) refresh fast start with date_add(now(), interval 40 minute) next date_add(now(), interval 20 minute) as select a, sum(b), count(1) from t group by a")
	mvStartOnlyID := getMViewID("mv_start_only")
	tk.MustQuery(fmt.Sprintf(
		"select NEXT_REFRESH_UNIX_SECONDS is not null, NEXT_REFRESH_UNIX_SECONDS > TIMESTAMPDIFF(SECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP() + interval 30 minute), NEXT_REFRESH_UNIX_SECONDS < TIMESTAMPDIFF(SECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP() + interval 2 hour) from mysql.tidb_mview_refresh_info where MVIEW_ID = %d",
		mvStartOnlyID,
	)).Check(testkit.Rows("1 1 1"))

	// NEXT only: NEXT_REFRESH_UNIX_SECONDS should use evaluated NEXT.
	tk.MustExec("create materialized view mv_next_only (a, s, cnt) refresh fast next date_add(now(), interval 20 minute) as select a, sum(b), count(1) from t group by a")
	mvNextOnlyID := getMViewID("mv_next_only")
	tk.MustQuery(fmt.Sprintf(
		"select NEXT_REFRESH_UNIX_SECONDS is not null, NEXT_REFRESH_UNIX_SECONDS > TIMESTAMPDIFF(SECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP() + interval 10 minute), NEXT_REFRESH_UNIX_SECONDS < TIMESTAMPDIFF(SECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP() + interval 1 hour) from mysql.tidb_mview_refresh_info where MVIEW_ID = %d",
		mvNextOnlyID,
	)).Check(testkit.Rows("1 1 1"))

	// Neither START WITH nor NEXT: NEXT_REFRESH_UNIX_SECONDS should stay unchanged (create path: NULL).
	tk.MustExec("create materialized view mv_no_schedule (a, s, cnt) refresh fast as select a, sum(b), count(1) from t group by a")
	mvNoScheduleID := getMViewID("mv_no_schedule")
	tk.MustQuery(fmt.Sprintf(
		"select NEXT_REFRESH_UNIX_SECONDS is null from mysql.tidb_mview_refresh_info where MVIEW_ID = %d",
		mvNoScheduleID,
	)).Check(testkit.Rows("1"))

	// START WITH near-now and NEXT present: NEXT_REFRESH_UNIX_SECONDS should use NEXT.
	tk.MustExec("create materialized view mv_near_now (a, s, cnt) refresh fast start with now() next date_add(now(), interval 40 minute) as select a, sum(b), count(1) from t group by a")
	mvNearNowID := getMViewID("mv_near_now")
	tk.MustQuery(fmt.Sprintf(
		"select NEXT_REFRESH_UNIX_SECONDS is not null, NEXT_REFRESH_UNIX_SECONDS > TIMESTAMPDIFF(SECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP() + interval 20 minute), NEXT_REFRESH_UNIX_SECONDS < TIMESTAMPDIFF(SECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP() + interval 2 hour) from mysql.tidb_mview_refresh_info where MVIEW_ID = %d",
		mvNearNowID,
	)).Check(testkit.Rows("1 1 1"))

	tk.MustExec("drop materialized view mv_start_only")
	tk.MustExec("drop materialized view mv_next_only")
	tk.MustExec("drop materialized view mv_no_schedule")
	tk.MustExec("drop materialized view mv_near_now")
	tk.MustExec("drop materialized view log on t")
}

func TestCreateMaterializedViewRefreshInfoNextUnixSecondsUsesUTC(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set time_zone = '+08:00'")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")

	getMViewID := func(name string) int64 {
		is := dom.InfoSchema()
		mvTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr(name))
		require.NoError(t, err)
		return mvTable.Meta().ID
	}

	tk.MustExec("create materialized view mv_schedule_next (a, s, cnt) refresh fast next cast('2030-01-02 10:00:00' as datetime) as select a, sum(b), count(1) from t group by a")
	mvID := getMViewID("mv_schedule_next")

	tk.MustQuery(fmt.Sprintf(
		"select NEXT_REFRESH_UNIX_SECONDS = 1893578400, "+
			"NEXT_REFRESH_UNIX_SECONDS = 1893549600 "+
			"from mysql.tidb_mview_refresh_info where MVIEW_ID = %d",
		mvID,
	)).Check(testkit.Rows("1 0"))

	// START WITH and NEXT are evaluated in UTC.
	tk.MustExec("create materialized view mv_schedule_start (a, s, cnt) refresh fast start with cast('2030-01-02 10:00:00' as datetime) next cast('2030-01-03 10:00:00' as datetime) as select a, sum(b), count(1) from t group by a")
	mvStartID := getMViewID("mv_schedule_start")
	tk.MustQuery(fmt.Sprintf(
		"select NEXT_REFRESH_UNIX_SECONDS = 1893578400, "+
			"NEXT_REFRESH_UNIX_SECONDS = 1893636000 "+
			"from mysql.tidb_mview_refresh_info where MVIEW_ID = %d",
		mvStartID,
	)).Check(testkit.Rows("1 0"))

	tk.MustExec("set time_zone = 'America/Los_Angeles'")
	tk.MustExec("create materialized view mv_dst_gap (a, s, cnt) refresh fast next cast('2021-03-14 02:30:00' as datetime) as select a, sum(b), count(1) from t group by a")
	tk.MustQuery(fmt.Sprintf(
		"select NEXT_REFRESH_UNIX_SECONDS = 1615689000 from mysql.tidb_mview_refresh_info where MVIEW_ID = %d",
		getMViewID("mv_dst_gap"),
	)).Check(testkit.Rows("1"))

	tk.MustExec("drop materialized view mv_schedule_next")
	tk.MustExec("drop materialized view mv_schedule_start")
	tk.MustExec("drop materialized view mv_dst_gap")
	tk.MustExec("drop materialized view log on t")
}

func TestAlterMaterializedViewRefreshScheduleUTC(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set time_zone = '+00:00'")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t (a, b)")
	tk.MustExec("create materialized view mv (a, s, cnt) refresh fast next cast('2030-01-01 10:00:00' as datetime) as select a, sum(b), count(1) from t group by a")

	getMViewID := func() int64 {
		is := dom.InfoSchema()
		mvTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv"))
		require.NoError(t, err)
		return mvTable.Meta().ID
	}

	getMViewInfo := func() *model.MaterializedViewInfo {
		is := dom.InfoSchema()
		mvTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv"))
		require.NoError(t, err)
		require.NotNil(t, mvTable.Meta().MaterializedView)
		return mvTable.Meta().MaterializedView
	}

	initialInfo := getMViewInfo()
	initialDefinitionSQLMode := initialInfo.DefinitionSQLMode
	initialScheduleSQLMode := initialInfo.RefreshScheduleSQLMode

	tk.MustExec("set time_zone = '+08:00'")
	tk.MustExec("alter materialized view mv refresh")
	info := getMViewInfo()
	require.Equal(t, initialScheduleSQLMode, info.RefreshScheduleSQLMode)
	require.Empty(t, info.RefreshNext)

	tk.MustExec("set sql_mode = 'PIPES_AS_CONCAT'")
	tk.MustExec("alter materialized view mv refresh next cast(date_add('2030-01-01', interval (1 || 2) day) as datetime)")
	info = getMViewInfo()
	require.Equal(t, initialDefinitionSQLMode, info.DefinitionSQLMode)
	require.Equal(t, tk.Session().GetSessionVars().SQLMode, info.RefreshScheduleSQLMode)
	tk.MustQuery("select NEXT_REFRESH_UNIX_SECONDS = TIMESTAMPDIFF(SECOND, '1970-01-01 00:00:00', '2030-01-13 00:00:00') from mysql.tidb_mview_refresh_info where MVIEW_ID = " + strconv.FormatInt(getMViewID(), 10)).
		Check(testkit.Rows("1"))

	tk.MustExec("set time_zone = 'America/Los_Angeles'")
	tk.MustExec("alter materialized view mv refresh next cast('2021-03-14 02:30:00' as datetime)")
	tk.MustQuery("select NEXT_REFRESH_UNIX_SECONDS = 1615689000 from mysql.tidb_mview_refresh_info where MVIEW_ID = " + strconv.FormatInt(getMViewID(), 10)).
		Check(testkit.Rows("1"))
}

func TestCreateMaterializedViewRefreshInfoRunningAndSuccess(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")

	const pauseBuildFailpoint = "github.com/pingcap/tidb/pkg/ddl/pauseCreateMaterializedViewBuild"
	require.NoError(t, failpoint.Enable(pauseBuildFailpoint, "pause"))
	enabled := true
	defer func() {
		if enabled {
			require.NoError(t, failpoint.Disable(pauseBuildFailpoint))
		}
	}()

	ddlDone := make(chan error, 1)
	go func() {
		tkDDL := testkit.NewTestKit(t, store)
		tkDDL.MustExec("use test")
		ddlDone <- tkDDL.ExecToErr("create materialized view mv_state (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	}()

	var initTS uint64
	var mviewID int64
	require.Eventually(t, func() bool {
		rows := tk.MustQuery("select MVIEW_ID, LAST_SUCCESS_READ_TSO from mysql.tidb_mview_refresh_info").Rows()
		if len(rows) != 1 {
			return false
		}
		id, err := strconv.ParseInt(fmt.Sprint(rows[0][0]), 10, 64)
		if err != nil || id == 0 {
			return false
		}
		ts, err := strconv.ParseUint(fmt.Sprint(rows[0][1]), 10, 64)
		if err != nil || ts == 0 {
			return false
		}
		mviewID = id
		initTS = ts
		return true
	}, 30*time.Second, 100*time.Millisecond)

	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_fast_refresh_source_info where MVIEW_ID = %d", mviewID)).Check(testkit.Rows("0"))
	require.NoError(t, failpoint.Disable(pauseBuildFailpoint))
	enabled = false

	err := <-ddlDone
	require.NoError(t, err)
	tk.MustQuery("select a, s, cnt from mv_state order by a").Check(testkit.Rows("1 15 2", "2 7 1"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_fast_refresh_source_info where MVIEW_ID = %d", mviewID)).Check(testkit.Rows("1"))

	rows := tk.MustQuery(fmt.Sprintf("select LAST_SUCCESS_READ_TSO from mysql.tidb_mview_refresh_info where MVIEW_ID = %d", mviewID)).Rows()
	require.Len(t, rows, 1)
	finalTS, err := strconv.ParseUint(fmt.Sprint(rows[0][0]), 10, 64)
	require.NoError(t, err)
	// finalTS must be greater than initTS when the build is successful.
	require.Greater(t, finalTS, initTS)
}

func TestCreateMaterializedViewSuccessRefreshInfoVisibilityBeforeCommit(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")

	const afterUpsertFailpoint = "github.com/pingcap/tidb/pkg/ddl/afterCreateMaterializedViewSuccessRefreshInfoUpsert"
	const postUpsertRetryableErr = "github.com/pingcap/tidb/pkg/ddl/mockCreateMaterializedViewPostBuildAfterRefreshInfoUpsertRetryableErr"

	paused := make(chan struct{})
	resume := make(chan struct{})
	var pausedOnce sync.Once
	var resumeOnce sync.Once
	release := func() {
		resumeOnce.Do(func() {
			close(resume)
		})
	}
	testfailpoint.EnableCall(t, afterUpsertFailpoint, func() {
		pausedOnce.Do(func() {
			close(paused)
		})
		<-resume
	})

	require.NoError(t, failpoint.Enable(postUpsertRetryableErr, "1*return(true)"))
	defer func() {
		release()
		require.NoError(t, failpoint.Disable(postUpsertRetryableErr))
	}()

	ddlDone := make(chan error, 1)
	go func() {
		tkDDL := testkit.NewTestKit(t, store)
		tkDDL.MustExec("use test")
		ddlDone <- tkDDL.ExecToErr("create materialized view mv_upsert_visibility (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	}()

	var prewriteTS uint64
	require.Eventually(t, func() bool {
		rows := tk.MustQuery("select LAST_SUCCESS_READ_TSO from mysql.tidb_mview_refresh_info").Rows()
		if len(rows) != 1 {
			return false
		}
		ts, err := strconv.ParseUint(fmt.Sprint(rows[0][0]), 10, 64)
		if err != nil || ts == 0 {
			return false
		}
		prewriteTS = ts
		return true
	}, 30*time.Second, 100*time.Millisecond)

	select {
	case <-paused:
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for post-upsert failpoint")
	}

	// The post-build success upsert should stay invisible before this DDL step commits.
	rows := tk.MustQuery("select LAST_SUCCESS_READ_TSO from mysql.tidb_mview_refresh_info").Rows()
	require.Len(t, rows, 1)
	visibleTS, err := strconv.ParseUint(fmt.Sprint(rows[0][0]), 10, 64)
	require.NoError(t, err)
	require.Equal(t, prewriteTS, visibleTS)
	// The input log baseline becomes visible with the successful build watermark.
	tk.MustQuery("select count(*) from mysql.tidb_mview_fast_refresh_source_info").Check(testkit.Rows("0"))

	release()

	err = <-ddlDone
	require.Error(t, err)
	require.ErrorContains(t, err, "detected residual build rows on retry")
	require.NotContains(t, err.Error(), "Duplicate entry")
	tk.MustQuery("show tables like 'mv_upsert_visibility'").Check(testkit.Rows())
	tk.MustQuery("select count(*) from mysql.tidb_mview_refresh_info").Check(testkit.Rows("0"))
	tk.MustQuery("select count(*) from mysql.tidb_mview_fast_refresh_source_info").Check(testkit.Rows("0"))

	is := dom.InfoSchema()
	baseTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("t"))
	require.NoError(t, err)
	require.NotNil(t, baseTable.Meta().MaterializedViewBase)
	require.NotZero(t, baseTable.Meta().MaterializedViewBase.MLogID)
	require.Empty(t, baseTable.Meta().MaterializedViewBase.MViewIDs)
}

func TestCreateMaterializedViewBlocksReadAndRefreshBeforeReady(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")

	const pauseBuildFailpoint = "github.com/pingcap/tidb/pkg/ddl/pauseCreateMaterializedViewBuild"
	require.NoError(t, failpoint.Enable(pauseBuildFailpoint, "pause"))
	enabled := true
	defer func() {
		if enabled {
			require.NoError(t, failpoint.Disable(pauseBuildFailpoint))
		}
	}()

	ddlDone := make(chan error, 1)
	go func() {
		tkDDL := testkit.NewTestKit(t, store)
		tkDDL.MustExec("use test")
		ddlDone <- tkDDL.ExecToErr("create materialized view mv_not_ready (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	}()

	require.Eventually(t, func() bool {
		is := dom.InfoSchema()
		mvTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv_not_ready"))
		if err != nil {
			return false
		}
		return mvTable.Meta().MaterializedView != nil &&
			mvTable.Meta().MaterializedView.GetInitBuildState() == model.MViewInitBuildBuilding
	}, 30*time.Second, 100*time.Millisecond)

	tk.MustQuery("show tables like 'mv_not_ready'").Check(testkit.Rows("mv_not_ready"))
	err := tk.ExecToErr("select * from mv_not_ready")
	require.ErrorContains(t, err, "initial build is in progress")
	err = tk.ExecToErr("select * from mv_not_ready where a = 1")
	require.ErrorContains(t, err, "initial build is in progress")
	err = tk.ExecToErr("select * from mv_not_ready where a in (1, 2)")
	require.ErrorContains(t, err, "initial build is in progress")
	err = tk.ExecToErr("analyze table mv_not_ready")
	require.ErrorContains(t, err, "initial build is in progress")
	tk.MustExec("admin check table mv_not_ready")
	checksumRows := tk.MustQuery("admin checksum table mv_not_ready").Rows()
	require.Len(t, checksumRows, 1)
	require.Equal(t, "test", checksumRows[0][0])
	require.Equal(t, "mv_not_ready", checksumRows[0][1])
	err = tk.ExecToErr("refresh materialized view mv_not_ready fast")
	require.ErrorContains(t, err, "initial build is in progress")

	require.NoError(t, failpoint.Disable(pauseBuildFailpoint))
	enabled = false
	select {
	case err := <-ddlDone:
		require.NoError(t, err)
	case <-time.After(60 * time.Second):
		t.Fatal("timed out waiting CREATE MATERIALIZED VIEW to finish")
	}

	tk.MustQuery("select a, s, cnt from mv_not_ready order by a").Check(testkit.Rows("1 15 2", "2 7 1"))
	require.Eventually(t, func() bool {
		is := dom.InfoSchema()
		mvTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv_not_ready"))
		if err != nil {
			return false
		}
		return mvTable.Meta().MaterializedView != nil &&
			mvTable.Meta().MaterializedView.GetInitBuildState() == model.MViewInitBuildReady
	}, 30*time.Second, 100*time.Millisecond)
}

func TestCreateMaterializedViewBuildFailureRollback(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockCreateMaterializedViewBuildErr", "return"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockCreateMaterializedViewBuildErr"))
	}()

	err := tk.ExecToErr("create materialized view mv_fail (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	require.Error(t, err)

	tk.MustQuery("show tables like 'mv_fail'").Check(testkit.Rows())
	tk.MustQuery("select count(*) from mysql.tidb_mview_refresh_info").Check(testkit.Rows("0"))
	tk.MustQuery("select count(*) from mysql.tidb_mview_fast_refresh_source_info").Check(testkit.Rows("0"))

	is := dom.InfoSchema()
	baseTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("t"))
	require.NoError(t, err)
	require.NotNil(t, baseTable.Meta().MaterializedViewBase)
	require.NotZero(t, baseTable.Meta().MaterializedViewBase.MLogID)
	require.Empty(t, baseTable.Meta().MaterializedViewBase.MViewIDs)
}

func TestCreateMaterializedViewRollbackRefreshInfoFailureRollsBackMetadata(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_create_mv_rollback_atomic (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t_create_mv_rollback_atomic (a, b) purge next date_add(now(), interval 1 hour)")

	is := dom.InfoSchema()
	dbInfo, ok := is.SchemaByName(pmodel.NewCIStr("test"))
	require.True(t, ok)
	baseTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("t_create_mv_rollback_atomic"))
	require.NoError(t, err)

	const buildErrFP = "github.com/pingcap/tidb/pkg/ddl/mockCreateMaterializedViewBuildErr"
	const cleanupErrFP = "github.com/pingcap/tidb/pkg/ddl/mockDeleteCreateMaterializedViewRefreshInfoErr"
	require.NoError(t, failpoint.Enable(buildErrFP, "return"))
	require.NoError(t, failpoint.Enable(cleanupErrFP, `1*return("mock refresh info delete error")`))
	defer func() {
		require.NoError(t, failpoint.Disable(cleanupErrFP))
		require.NoError(t, failpoint.Disable(buildErrFP))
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
	var mviewID int64
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/onJobRunBefore", func(job *model.Job) {
		if job.Type != model.ActionCreateMaterializedView || !job.IsRollingback() {
			return
		}
		rollbackAttempts++
		if rollbackAttempts != 2 {
			return
		}
		mviewID = job.TableID
		close(retryStarted)
		<-allowRetry
	})

	tkInspect := testkit.NewTestKit(t, store)
	tkInspect.MustExec("use test")
	ddlErrCh := make(chan error, 1)
	go func() {
		ddlErrCh <- tk.ExecToErr("create materialized view mv_create_rollback_atomic (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t_create_mv_rollback_atomic group by a")
	}()

	select {
	case <-retryStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for CREATE MATERIALIZED VIEW rollback retry")
	}
	require.NotZero(t, mviewID)
	tkInspect.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_info where mview_id = %d", mviewID)).Check(testkit.Rows("1"))
	tkInspect.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_fast_refresh_source_info where MVIEW_ID = %d", mviewID)).Check(testkit.Rows("0"))
	require.NoError(t, kv.RunInNewTxn(context.Background(), store, false, func(_ context.Context, txn kv.Transaction) error {
		metaMut := meta.NewMutator(txn)
		persistedMView, err := metaMut.GetTable(dbInfo.ID, mviewID)
		require.NoError(t, err)
		require.NotNil(t, persistedMView)
		persistedBase, err := metaMut.GetTable(dbInfo.ID, baseTable.Meta().ID)
		require.NoError(t, err)
		require.NotNil(t, persistedBase.MaterializedViewBase)
		require.Contains(t, persistedBase.MaterializedViewBase.MViewIDs, mviewID)
		return nil
	}))

	require.NoError(t, failpoint.Disable(cleanupErrFP))
	releaseRetry()
	require.Error(t, <-ddlErrCh)
	tkInspect.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_fast_refresh_source_info where MVIEW_ID = %d", mviewID)).Check(testkit.Rows("0"))
}

func TestCreateMaterializedViewRollbackUpdateSchemaVersionFailureRetries(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_create_mv_rollback_retry (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t_create_mv_rollback_retry (a, b) purge next date_add(now(), interval 1 hour)")

	is := dom.InfoSchema()
	dbInfo, ok := is.SchemaByName(pmodel.NewCIStr("test"))
	require.True(t, ok)
	baseTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("t_create_mv_rollback_retry"))
	require.NoError(t, err)
	mlogTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("$mlog$t_create_mv_rollback_retry"))
	require.NoError(t, err)

	const buildErrFP = "github.com/pingcap/tidb/pkg/ddl/mockCreateMaterializedViewBuildErr"
	require.NoError(t, failpoint.Enable(buildErrFP, "return"))
	defer func() {
		require.NoError(t, failpoint.Disable(buildErrFP))
	}()

	var updateVersionErrOnce sync.Once
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeUpdateSchemaVersion", func(job *model.Job, err *error) {
		if job.Type == model.ActionCreateMaterializedView && job.IsRollbackDone() {
			updateVersionErrOnce.Do(func() {
				*err = fmt.Errorf("mock materialized view rollback schema version error")
			})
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
	var mviewID int64
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/onJobRunBefore", func(job *model.Job) {
		if job.Type != model.ActionCreateMaterializedView || !job.IsRollingback() {
			return
		}
		rollbackAttempts++
		if rollbackAttempts != 2 {
			return
		}
		mviewID = job.TableID
		close(retryStarted)
		<-allowRetry
	})

	tkInspect := testkit.NewTestKit(t, store)
	tkInspect.MustExec("use test")
	ddlErrCh := make(chan error, 1)
	go func() {
		ddlErrCh <- tk.ExecToErr("create materialized view mv_create_rollback_retry (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t_create_mv_rollback_retry group by a")
	}()

	select {
	case <-retryStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for CREATE MATERIALIZED VIEW rollback retry")
	}
	require.NotZero(t, mviewID)
	tkInspect.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_info where mview_id = %d", mviewID)).Check(testkit.Rows("1"))
	require.NoError(t, kv.RunInNewTxn(context.Background(), store, false, func(_ context.Context, txn kv.Transaction) error {
		metaMut := meta.NewMutator(txn)
		persistedMView, err := metaMut.GetTable(dbInfo.ID, mviewID)
		require.NoError(t, err)
		require.NotNil(t, persistedMView)
		persistedBase, err := metaMut.GetTable(dbInfo.ID, baseTable.Meta().ID)
		require.NoError(t, err)
		require.NotNil(t, persistedBase.MaterializedViewBase)
		require.Contains(t, persistedBase.MaterializedViewBase.MViewIDs, mviewID)
		persistedMLog, err := metaMut.GetTable(dbInfo.ID, mlogTable.Meta().ID)
		require.NoError(t, err)
		require.NotNil(t, persistedMLog.MaterializedViewLog)
		require.Contains(t, persistedMLog.MaterializedViewLog.DependentMViewIDs, mviewID)
		return nil
	}))

	releaseRetry()
	require.Error(t, <-ddlErrCh)
	tk.MustQuery("show tables like 'mv_create_rollback_retry'").Check(testkit.Rows())
	tk.MustExec("drop materialized view log on t_create_mv_rollback_retry")
}

func TestCreateMaterializedViewRollbackRechecksJobMetaAfterReopenTxn(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_create_mv_recheck_job_meta (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t_create_mv_recheck_job_meta (a, b) purge next date_add(now(), interval 1 hour)")

	const buildErrFP = "github.com/pingcap/tidb/pkg/ddl/mockCreateMaterializedViewBuildErr"
	require.NoError(t, failpoint.Enable(buildErrFP, "return"))
	defer func() {
		require.NoError(t, failpoint.Disable(buildErrFP))
	}()

	var updateVersionErrOnce sync.Once
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeUpdateSchemaVersion", func(job *model.Job, err *error) {
		if job.Type == model.ActionCreateMaterializedView && job.IsRollbackDone() {
			updateVersionErrOnce.Do(func() {
				*err = fmt.Errorf("mock materialized view rollback schema version error")
			})
		}
	})

	tkConcurrent := testkit.NewTestKit(t, store)
	var expectedErrorCount int64
	concurrentUpdateDone := make(chan struct{})
	var concurrentUpdateOnce sync.Once
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterRollbackTxnForMustRollbackTxnOnError", func(job *model.Job) {
		if job.Type != model.ActionCreateMaterializedView || !job.IsRollingback() {
			return
		}
		concurrentUpdateOnce.Do(func() {
			jobBytes, err := job.Encode(false)
			require.NoError(t, err)
			concurrentJob := &model.Job{}
			require.NoError(t, concurrentJob.Decode(jobBytes))
			concurrentJob.ErrorCount++
			expectedErrorCount = concurrentJob.ErrorCount
			updatedJobBytes, err := concurrentJob.Encode(false)
			require.NoError(t, err)
			tkConcurrent.MustExec(fmt.Sprintf(
				"update mysql.tidb_ddl_job set job_meta = %s where job_id = %d",
				ddlutil.WrapKey2String(updatedJobBytes), job.ID,
			))
			close(concurrentUpdateDone)
		})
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
	var retryOnce sync.Once
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type != model.ActionCreateMaterializedView || !job.IsRollingback() {
			return
		}
		select {
		case <-concurrentUpdateDone:
		default:
			return
		}
		if job.ErrorCount != expectedErrorCount {
			return
		}
		retryOnce.Do(func() {
			close(retryStarted)
			<-allowRetry
		})
	})

	ddlErrCh := make(chan error, 1)
	go func() {
		ddlErrCh <- tk.ExecToErr("create materialized view mv_create_recheck_job_meta (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t_create_mv_recheck_job_meta group by a")
	}()

	select {
	case <-retryStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for CREATE MATERIALIZED VIEW retry with concurrent job metadata")
	}

	releaseRetry()
	require.Error(t, <-ddlErrCh)
}

func TestCreateMaterializedViewBuildContextCanceledRollback(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockCreateMaterializedViewBuildErr", `return("context-canceled")`))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockCreateMaterializedViewBuildErr"))
	}()

	err := tk.ExecToErr("create materialized view mv_ctx_cancel (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	require.Error(t, err)

	tk.MustQuery("show tables like 'mv_ctx_cancel'").Check(testkit.Rows())
	tk.MustQuery("select count(*) from mysql.tidb_mview_refresh_info").Check(testkit.Rows("0"))

	is := dom.InfoSchema()
	baseTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("t"))
	require.NoError(t, err)
	require.NotNil(t, baseTable.Meta().MaterializedViewBase)
	require.NotZero(t, baseTable.Meta().MaterializedViewBase.MLogID)
	require.Empty(t, baseTable.Meta().MaterializedViewBase.MViewIDs)
}

func TestCreateMaterializedViewOnMaterializedView(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table mv_on_mv_base (a int not null, b int not null)")
	tk.MustExec("insert into mv_on_mv_base values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on mv_on_mv_base (a, b)")
	tk.MustExec("create materialized view mv_parent (a, cnt, total) refresh fast as select a, count(1), sum(b) from mv_on_mv_base group by a")
	tk.MustExec("create materialized view log on mv_parent (a, cnt)")
	tk.MustExec("create materialized view mv_child (a, parent_cnt, child_cnt) refresh fast as select a, sum(cnt), count(1) from mv_parent group by a")

	tk.MustQuery("select a, parent_cnt, child_cnt from mv_child order by a").Check(testkit.Rows("1 2 1", "2 1 1"))

	is := dom.InfoSchema()
	parent, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv_parent"))
	require.NoError(t, err)
	child, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv_child"))
	require.NoError(t, err)
	parentMLog, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("$mlog$mv_parent"))
	require.NoError(t, err)

	require.Equal(t, []int64{parent.Meta().ID}, child.Meta().MaterializedView.BaseTableIDs)
	require.NotNil(t, parent.Meta().MaterializedViewBase)
	require.Equal(t, parentMLog.Meta().ID, parent.Meta().MaterializedViewBase.MLogID)
	require.Equal(t, parent.Meta().ID, parentMLog.Meta().MaterializedViewLog.BaseTableID)
	require.Contains(t, parent.Meta().MaterializedViewBase.MViewIDs, child.Meta().ID)
	require.Equal(t, []int64{child.Meta().ID}, parentMLog.Meta().MaterializedViewLog.DependentMViewIDs)

	err = tk.ExecToErr("drop materialized view mv_parent")
	require.ErrorContains(t, err, "DROP MATERIALIZED VIEW with materialized view dependencies")
	err = tk.ExecToErr("drop materialized view log on mv_parent")
	require.ErrorContains(t, err, "dependent materialized views exist")

	tk.MustExec("drop materialized view mv_child")
	parent, err = dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv_parent"))
	require.NoError(t, err)
	parentMLog, err = dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("$mlog$mv_parent"))
	require.NoError(t, err)
	require.Empty(t, parent.Meta().MaterializedViewBase.MViewIDs)
	require.Empty(t, parentMLog.Meta().MaterializedViewLog.DependentMViewIDs)
	require.Equal(t, parentMLog.Meta().ID, parent.Meta().MaterializedViewBase.MLogID)

	t.Run("initial_build_rollback", func(t *testing.T) {
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/ddl/mockCreateMaterializedViewBuildErr", `return("context-canceled")`)
		err := tk.ExecToErr("create materialized view mv_child_failed (a, parent_cnt, child_cnt) as select a, sum(cnt), count(1) from mv_parent group by a")
		require.Error(t, err)
		tk.MustQuery("show tables like 'mv_child_failed'").Check(testkit.Rows())
		parent, err := dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv_parent"))
		require.NoError(t, err)
		parentMLog, err := dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("$mlog$mv_parent"))
		require.NoError(t, err)
		require.Empty(t, parent.Meta().MaterializedViewBase.MViewIDs)
		require.Empty(t, parentMLog.Meta().MaterializedViewLog.DependentMViewIDs)
		require.Equal(t, parentMLog.Meta().ID, parent.Meta().MaterializedViewBase.MLogID)
	})

	tk.MustExec("drop materialized view log on mv_parent")
	tk.MustExec("drop materialized view mv_parent")
	tk.MustExec("drop materialized view log on mv_on_mv_base")
	tk.MustExec("drop table mv_on_mv_base")
}

func TestMaterializedViewNestedDependencyChain(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table mv_dependency_chain_base (a int not null, b int not null)")
	tk.MustExec("insert into mv_dependency_chain_base values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on mv_dependency_chain_base (a, b)")
	tk.MustExec("create materialized view mv_dependency_chain_1 (a, cnt, total) refresh fast as select a, count(1), sum(b) from mv_dependency_chain_base group by a")
	tk.MustExec("create materialized view log on mv_dependency_chain_1 (a, cnt, total)")
	tk.MustExec("create materialized view mv_dependency_chain_2 (a, total, total_cnt, cnt) refresh fast as select a, sum(total), count(total), count(1) from mv_dependency_chain_1 group by a")
	tk.MustExec("create materialized view log on mv_dependency_chain_2 (a, total, total_cnt, cnt)")
	tk.MustExec("create materialized view mv_dependency_chain_3 (a, total, total_cnt, cnt) refresh fast as select a, sum(total), count(total), count(1) from mv_dependency_chain_2 group by a")

	tk.MustQuery("select a, total, cnt from mv_dependency_chain_3 order by a").Check(testkit.Rows("1 15 1", "2 7 1"))

	is := dom.InfoSchema()
	base, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv_dependency_chain_base"))
	require.NoError(t, err)
	mv1, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv_dependency_chain_1"))
	require.NoError(t, err)
	mv2, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv_dependency_chain_2"))
	require.NoError(t, err)
	mv3, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv_dependency_chain_3"))
	require.NoError(t, err)

	require.Equal(t, []int64{base.Meta().ID}, mv1.Meta().MaterializedView.BaseTableIDs)
	require.Equal(t, []int64{mv1.Meta().ID}, mv2.Meta().MaterializedView.BaseTableIDs)
	require.Equal(t, []int64{mv2.Meta().ID}, mv3.Meta().MaterializedView.BaseTableIDs)
	require.Contains(t, base.Meta().MaterializedViewBase.MViewIDs, mv1.Meta().ID)
	require.Contains(t, mv1.Meta().MaterializedViewBase.MViewIDs, mv2.Meta().ID)
	require.Contains(t, mv2.Meta().MaterializedViewBase.MViewIDs, mv3.Meta().ID)

	err = tk.ExecToErr("drop materialized view mv_dependency_chain_1")
	require.ErrorContains(t, err, "DROP MATERIALIZED VIEW with materialized view dependencies")
	err = tk.ExecToErr("drop materialized view mv_dependency_chain_2")
	require.ErrorContains(t, err, "DROP MATERIALIZED VIEW with materialized view dependencies")

	tk.MustExec("drop materialized view mv_dependency_chain_3")
	tk.MustExec("drop materialized view log on mv_dependency_chain_2")
	tk.MustExec("drop materialized view mv_dependency_chain_2")
	tk.MustExec("drop materialized view log on mv_dependency_chain_1")
	tk.MustExec("drop materialized view mv_dependency_chain_1")
	tk.MustExec("drop materialized view log on mv_dependency_chain_base")
	tk.MustExec("drop table mv_dependency_chain_base")
}

func TestMaterializedViewNestingDepthLimit(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table mv_depth_base (a int not null)")
	tk.MustExec("insert into mv_depth_base values (1), (1), (2)")
	source := "mv_depth_base"
	for depth := 1; depth <= 16; depth++ {
		tk.MustExec(fmt.Sprintf("create materialized view log on %s (a)", source))
		name := fmt.Sprintf("mv_depth_%d", depth)
		tk.MustExec(fmt.Sprintf("create materialized view %s (a, cnt) refresh fast as select a, count(1) from %s group by a", name, source))
		source = name
	}
	tk.MustQuery("select * from mv_depth_16 order by a").Check(testkit.Rows("1 1", "2 1"))
	tk.MustExec("create materialized view log on mv_depth_16 (a)")
	err := tk.ExecToErr("create materialized view mv_depth_17 (a, cnt) refresh fast as select a, count(1) from mv_depth_16 group by a")
	require.ErrorContains(t, err, "materialized view nesting depth exceeds maximum of 16")
	tk.MustQuery("show tables like 'mv_depth_17'").Check(testkit.Rows())
	tk.MustQuery("select * from mv_depth_1 order by a").Check(testkit.Rows("1 2", "2 1"))
	tk.MustQuery("select * from mv_depth_16 order by a").Check(testkit.Rows("1 1", "2 1"))

	parent, err := dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv_depth_16"))
	require.NoError(t, err)
	require.Empty(t, parent.Meta().MaterializedViewBase.MViewIDs)
}

func TestCreateMaterializedViewOnMaterializedViewRequiresTrackedColumns(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table mv_on_mv_missing_log_col_base (a int not null, b int not null)")
	tk.MustExec("insert into mv_on_mv_missing_log_col_base values (1, 10)")
	tk.MustExec("create materialized view log on mv_on_mv_missing_log_col_base (a, b)")
	tk.MustExec("create materialized view mv_parent_missing_log_col (a, cnt) as select a, count(1) from mv_on_mv_missing_log_col_base group by a")
	err := tk.ExecToErr("create materialized view mv_child_missing_log_col (a, parent_cnt, child_cnt) as select a, sum(cnt), count(1) from mv_parent_missing_log_col group by a")
	require.ErrorContains(t, err, "materialized view log does not exist for source object test.mv_parent_missing_log_col")
	tk.MustExec("create materialized view log on mv_parent_missing_log_col (a)")

	err = tk.ExecToErr("create materialized view mv_child_missing_log_col (a, parent_cnt, child_cnt) as select a, sum(cnt), count(1) from mv_parent_missing_log_col group by a")
	require.ErrorContains(t, err, "materialized view log does not contain column cnt")
}

func TestCreateMaterializedViewRejectNonBaseObject(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int)")
	tk.MustExec("create materialized view log on t (a)")
	tk.MustExec("create view v as select a from t")

	err := tk.ExecToErr("create materialized view mv_v (a, c) as select a, count(1) from v group by a")
	require.ErrorContains(t, err, "is not BASE TABLE")
}

func TestCreateMaterializedViewCancelRollback(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")

	tkCancel := testkit.NewTestKit(t, store)
	tkCancel.MustExec("use test")

	const pauseBuildFailpoint = "github.com/pingcap/tidb/pkg/ddl/pauseCreateMaterializedViewBuild"
	require.NoError(t, failpoint.Enable(pauseBuildFailpoint, "pause"))
	enabled := true
	defer func() {
		if enabled {
			require.NoError(t, failpoint.Disable(pauseBuildFailpoint))
		}
	}()

	ddlDone := make(chan error, 1)
	go func() {
		tkDDL := testkit.NewTestKit(t, store)
		tkDDL.MustExec("use test")
		ddlDone <- tkDDL.ExecToErr("create materialized view mv_cancel (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	}()

	jobID := ""
	require.Eventually(t, func() bool {
		rows := tkCancel.MustQuery("admin show ddl jobs where JOB_TYPE='create materialized view'").Rows()
		if len(rows) == 0 {
			return false
		}
		if len(rows[0]) < 5 || strings.ToLower(fmt.Sprint(rows[0][4])) != "write reorganization" {
			return false
		}
		jobID = rows[0][0].(string)
		return jobID != ""
	}, 30*time.Second, 100*time.Millisecond)

	tkCancel.MustExec("admin cancel ddl jobs " + jobID)
	require.NoError(t, failpoint.Disable(pauseBuildFailpoint))
	enabled = false

	err := <-ddlDone
	require.ErrorContains(t, err, "Cancelled DDL job")

	rows := tkCancel.MustQuery("admin show ddl jobs where JOB_ID=" + jobID).Rows()
	require.Equal(t, 1, len(rows))
	require.Equal(t, "rollback done", rows[0][len(rows[0])-2])

	tk.MustQuery("show tables like 'mv_cancel'").Check(testkit.Rows())
	tk.MustQuery("select count(*) from mysql.tidb_mview_refresh_info").Check(testkit.Rows("0"))

	is := dom.InfoSchema()
	baseTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("t"))
	require.NoError(t, err)
	require.NotNil(t, baseTable.Meta().MaterializedViewBase)
	require.NotZero(t, baseTable.Meta().MaterializedViewBase.MLogID)
	require.Empty(t, baseTable.Meta().MaterializedViewBase.MViewIDs)
}

func TestCreateMaterializedViewPauseAndResume(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")

	pauseBuildFailpoint := "github.com/pingcap/tidb/pkg/ddl/pauseCreateMaterializedViewBuild"
	require.NoError(t, failpoint.Enable(pauseBuildFailpoint, "pause"))
	enabled := true
	defer func() {
		if enabled {
			require.NoError(t, failpoint.Disable(pauseBuildFailpoint))
		}
	}()

	ddlDone := make(chan error, 1)
	go func() {
		tkDDL := testkit.NewTestKit(t, store)
		tkDDL.MustExec("use test")
		ddlDone <- tkDDL.ExecToErr("create materialized view mv_pause (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	}()

	tkCtl := testkit.NewTestKit(t, store)
	tkCtl.MustExec("use test")
	jobID := ""
	require.Eventually(t, func() bool {
		rows := tkCtl.MustQuery("admin show ddl jobs where JOB_TYPE='create materialized view'").Rows()
		if len(rows) == 0 {
			return false
		}
		if len(rows[0]) < 5 || strings.ToLower(fmt.Sprint(rows[0][4])) != "write reorganization" {
			return false
		}
		jobID = fmt.Sprint(rows[0][0])
		return jobID != ""
	}, 30*time.Second, 100*time.Millisecond)

	tkCtl.MustQuery("admin pause ddl jobs " + jobID).Check(testkit.Rows(jobID + " successful"))
	require.NoError(t, failpoint.Disable(pauseBuildFailpoint))
	enabled = false

	// Resume only accepts fully paused jobs. A pausing job can still be held by
	// the DDL worker, and the per-job resume error is returned in the result set.
	require.Eventually(t, func() bool {
		rows := tkCtl.MustQuery("admin show ddl jobs where JOB_ID=" + jobID).Rows()
		if len(rows) == 0 {
			return false
		}
		state := strings.ToLower(fmt.Sprint(rows[0][len(rows[0])-2]))
		return state == "paused"
	}, 30*time.Second, 100*time.Millisecond)

	// Current Stage-1 semantics: MV table is visible once phase-1 finishes, even before job completion.
	tk.MustQuery("show tables like 'mv_pause'").Check(testkit.Rows("mv_pause"))

	tkCtl.MustQuery("admin resume ddl jobs " + jobID).Check(testkit.Rows(jobID + " successful"))
	select {
	case err := <-ddlDone:
		if err != nil {
			require.ErrorContains(t, err, "detected residual build rows on retry")
			tk.MustQuery("show tables like 'mv_pause'").Check(testkit.Rows())
			return
		}
	case <-time.After(60 * time.Second):
		t.Fatalf("timed out waiting CREATE MATERIALIZED VIEW to finish after resume")
	}

	tk.MustQuery("select a, s, cnt from mv_pause order by a").Check(testkit.Rows("1 15 2", "2 7 1"))
}

func TestCreateMaterializedViewRollbackIgnoreMissingRefreshInfoTable(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockCreateMaterializedViewBuildErr", "return"))
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockDeleteCreateMaterializedViewRefreshInfoTableNotExists", "return(true)"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockDeleteCreateMaterializedViewRefreshInfoTableNotExists"))
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockCreateMaterializedViewBuildErr"))
	}()

	err := tk.ExecToErr("create materialized view mv_missing_refresh_meta (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	require.Error(t, err)

	tk.MustQuery("show tables like 'mv_missing_refresh_meta'").Check(testkit.Rows())
	tk.MustQuery("select count(*) from mysql.tidb_mview_refresh_info").Check(testkit.Rows("0"))

	is := dom.InfoSchema()
	baseTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("t"))
	require.NoError(t, err)
	require.NotNil(t, baseTable.Meta().MaterializedViewBase)
	require.NotZero(t, baseTable.Meta().MaterializedViewBase.MLogID)
	require.Empty(t, baseTable.Meta().MaterializedViewBase.MViewIDs)
}

func TestCreateMaterializedViewRefreshInfoUpsertFailureRollback(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockUpsertCreateMaterializedViewRefreshInfoTableNotExists", "1*return(true)"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockUpsertCreateMaterializedViewRefreshInfoTableNotExists"))
	}()

	err := tk.ExecToErr("create materialized view mv_upsert_fail (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	require.Error(t, err)
	require.ErrorContains(t, err, "tidb_mview_refresh_info")
	require.NotContains(t, err.Error(), "Information schema is changed")
	require.NotContains(t, err.Error(), "Duplicate entry")

	tk.MustQuery("show tables like 'mv_upsert_fail'").Check(testkit.Rows())
	tk.MustQuery("select count(*) from mysql.tidb_mview_refresh_info").Check(testkit.Rows("0"))
	rows := tk.MustQuery("admin show ddl jobs where JOB_TYPE='create materialized view'").Rows()
	require.NotEmpty(t, rows)
	jobID := fmt.Sprint(rows[0][0])
	tk.MustQuery("select ((select count(*) from mysql.gc_delete_range where job_id=" + jobID + ") + (select count(*) from mysql.gc_delete_range_done where job_id=" + jobID + ")) > 0").Check(testkit.Rows("1"))

	is := dom.InfoSchema()
	baseTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("t"))
	require.NoError(t, err)
	require.NotNil(t, baseTable.Meta().MaterializedViewBase)
	require.NotZero(t, baseTable.Meta().MaterializedViewBase.MLogID)
	require.Empty(t, baseTable.Meta().MaterializedViewBase.MViewIDs)
}

func TestCreateMaterializedViewRetryWithResidualBuildRowsRollback(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (null, 7), (null, 3)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockCreateMaterializedViewPostBuildRetryableErr", "1*return(true)"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockCreateMaterializedViewPostBuildRetryableErr"))
	}()

	err := tk.ExecToErr("create materialized view mv_retry_residual (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	require.Error(t, err)
	require.ErrorContains(t, err, "detected residual build rows on retry")
	require.NotContains(t, err.Error(), "Duplicate entry")

	tk.MustQuery("show tables like 'mv_retry_residual'").Check(testkit.Rows())
	tk.MustQuery("select count(*) from mysql.tidb_mview_refresh_info").Check(testkit.Rows("0"))

	is := dom.InfoSchema()
	baseTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("t"))
	require.NoError(t, err)
	require.NotNil(t, baseTable.Meta().MaterializedViewBase)
	require.NotZero(t, baseTable.Meta().MaterializedViewBase.MLogID)
	require.Empty(t, baseTable.Meta().MaterializedViewBase.MViewIDs)
}

func TestDropMaterializedViewLogRecheckWithConcurrentCreateMaterializedView(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")

	const pauseDropFailpoint = "github.com/pingcap/tidb/pkg/ddl/pauseDropMaterializedViewLogAfterCheck"
	require.NoError(t, failpoint.Enable(pauseDropFailpoint, "pause"))
	enabled := true
	defer func() {
		if enabled {
			require.NoError(t, failpoint.Disable(pauseDropFailpoint))
		}
	}()

	dropErrCh := make(chan error, 1)
	go func() {
		tkDrop := testkit.NewTestKit(t, store)
		tkDrop.MustExec("use test")
		dropErrCh <- tkDrop.ExecToErr("drop materialized view log on t")
	}()

	// Let the drop SQL pass executor pre-check and pause before DDL job submit.
	time.Sleep(500 * time.Millisecond)

	tk.MustExec("create materialized view mv_dep (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")

	require.NoError(t, failpoint.Disable(pauseDropFailpoint))
	enabled = false

	err := <-dropErrCh
	require.ErrorContains(t, err, "dependent materialized views exist")
	tk.MustQuery("show tables like '$mlog$t'").Check(testkit.Rows("$mlog$t"))

	tk.MustExec("drop materialized view mv_dep")
	tk.MustExec("drop materialized view log on t")

	is := dom.InfoSchema()
	baseTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("t"))
	require.NoError(t, err)
	require.True(t, baseTable.Meta().MaterializedViewBase == nil || (baseTable.Meta().MaterializedViewBase.MLogID == 0 && len(baseTable.Meta().MaterializedViewBase.MViewIDs) == 0))
}

func TestTruncateTableRecheckMaterializedViewConstraints(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_truncate_mlog_recheck (a int)")

	const baseTableName = "t_truncate_mlog_recheck"
	baseTable, err := dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr(baseTableName))
	require.NoError(t, err)
	baseTableID := baseTable.Meta().ID
	mlogTableName := model.MaterializedViewLogTableName(pmodel.NewCIStr(baseTableName))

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
		tkCreate := testkit.NewTestKit(t, store)
		tkCreate.MustExec("use test")
		createErrCh <- tkCreate.ExecToErr("create materialized view log on t_truncate_mlog_recheck (a)")
	}()
	select {
	case <-createStartedCh:
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for CREATE MATERIALIZED VIEW LOG worker")
	}

	entryCheckDoneCh := make(chan struct{})
	var entryCheckDoneOnce sync.Once
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/afterCheckTruncateTableMaterializedViewConstraints", func(tableID int64) {
		if tableID == baseTableID {
			entryCheckDoneOnce.Do(func() {
				close(entryCheckDoneCh)
			})
		}
	})
	truncateErrCh := make(chan error, 1)
	go func() {
		tkTruncate := testkit.NewTestKit(t, store)
		tkTruncate.MustExec("use test")
		truncateErrCh <- tkTruncate.ExecToErr("truncate table t_truncate_mlog_recheck")
	}()
	select {
	case <-entryCheckDoneCh:
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for TRUNCATE TABLE materialized view constraint precheck")
	}

	allowCreate()
	select {
	case err := <-createErrCh:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for CREATE MATERIALIZED VIEW LOG")
	}
	select {
	case err := <-truncateErrCh:
		require.ErrorContains(t, err, "TRUNCATE TABLE on base table with materialized view log")
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for TRUNCATE TABLE job")
	}

	is := dom.InfoSchema()
	baseTable, err = is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr(baseTableName))
	require.NoError(t, err)
	require.Equal(t, baseTableID, baseTable.Meta().ID)
	require.NotNil(t, baseTable.Meta().MaterializedViewBase)
	mlogTable, ok := is.TableByID(context.Background(), baseTable.Meta().MaterializedViewBase.MLogID)
	require.True(t, ok)
	require.NotNil(t, mlogTable.Meta().MaterializedViewLog)
	require.Equal(t, baseTableID, mlogTable.Meta().MaterializedViewLog.BaseTableID)
}

func TestDropMaterializedViewRefreshInfoFailureRollsBackMetadata(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_drop_mv_atomic (a int)")
	tk.MustExec("create materialized view log on t_drop_mv_atomic (a)")
	tk.MustExec("create materialized view mv_drop_atomic (a, cnt) as select a, count(1) from t_drop_mv_atomic group by a")

	is := dom.InfoSchema()
	mvTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv_drop_atomic"))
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

	tkInspect := testkit.NewTestKit(t, store)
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
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_drop_mv_notify_atomic (a int)")
	tk.MustExec("create materialized view log on t_drop_mv_notify_atomic (a)")
	tk.MustExec("create materialized view mv_drop_notify_atomic (a, cnt) as select a, count(1) from t_drop_mv_notify_atomic group by a")

	mvTable, err := dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv_drop_notify_atomic"))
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

	tkInspect := testkit.NewTestKit(t, store)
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

func TestDropMaterializedViewLogPurgeInfoFailureRollsBackMetadata(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_drop_mlog_atomic (a int)")
	tk.MustExec("create materialized view log on t_drop_mlog_atomic (a)")

	is := dom.InfoSchema()
	mlogTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), model.MaterializedViewLogTableName(pmodel.NewCIStr("t_drop_mlog_atomic")))
	require.NoError(t, err)
	mlogID := mlogTable.Meta().ID

	const cleanupErrFP = "github.com/pingcap/tidb/pkg/ddl/mockDeleteMaterializedViewLogPurgeInfoErr"
	require.NoError(t, failpoint.Enable(cleanupErrFP, `1*return("mock purge info delete error")`))
	defer func() { require.NoError(t, failpoint.Disable(cleanupErrFP)) }()

	retryStarted := make(chan struct{})
	allowRetry := make(chan struct{})
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", func(job *model.Job) {
		if job.Type == model.ActionDropMaterializedViewLog && job.TableID == mlogID && job.SchemaState == model.StateDeleteOnly && job.ErrorCount > 0 {
			select {
			case <-retryStarted:
			default:
				close(retryStarted)
			}
			<-allowRetry
		}
	})

	tkInspect := testkit.NewTestKit(t, store)
	tkInspect.MustExec("use test")
	dropErrCh := make(chan error, 1)
	go func() { dropErrCh <- tk.ExecToErr("drop materialized view log on t_drop_mlog_atomic") }()

	select {
	case <-retryStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for DROP MATERIALIZED VIEW LOG retry")
	}
	tkInspect.MustQuery("show tables like '$mlog$t_drop_mlog_atomic'").Check(testkit.Rows("$mlog$t_drop_mlog_atomic"))
	tkInspect.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mlog_purge_info where mlog_id = %d", mlogID)).Check(testkit.Rows("1"))

	require.NoError(t, failpoint.Disable(cleanupErrFP))
	close(allowRetry)
	require.NoError(t, <-dropErrCh)
}

func TestDropMaterializedViewLogNotifyFailureRollsBackMetadata(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_drop_mlog_notify_atomic (a int)")
	tk.MustExec("create materialized view log on t_drop_mlog_notify_atomic (a)")

	mlogTable, err := dom.InfoSchema().TableByName(context.Background(), pmodel.NewCIStr("test"), model.MaterializedViewLogTableName(pmodel.NewCIStr("t_drop_mlog_notify_atomic")))
	require.NoError(t, err)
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
		if job.Type != model.ActionDropMaterializedViewLog || job.TableID != mlogID || job.ErrorCount == 0 {
			return
		}
		select {
		case <-retryStarted:
		default:
			close(retryStarted)
		}
		<-allowRetry
	})

	tkInspect := testkit.NewTestKit(t, store)
	tkInspect.MustExec("use test")
	dropErrCh := make(chan error, 1)
	go func() { dropErrCh <- tk.ExecToErr("drop materialized view log on t_drop_mlog_notify_atomic") }()

	select {
	case <-retryStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for DROP MATERIALIZED VIEW LOG retry")
	}
	tkInspect.MustQuery("show tables like '$mlog$t_drop_mlog_notify_atomic'").Check(testkit.Rows("$mlog$t_drop_mlog_notify_atomic"))
	tkInspect.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mlog_purge_info where mlog_id = %d", mlogID)).Check(testkit.Rows("1"))

	releaseRetry()
	require.NoError(t, <-dropErrCh)
}

func TestDropDatabaseMViewInfoFailureRollsBackMetadata(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)

	const dbName = "mv_drop_db_atomic"
	tk.MustExec("create database " + dbName)
	tk.MustExec("use " + dbName)
	tk.MustExec("create table t (a int)")
	tk.MustExec("create materialized view log on t (a)")
	tk.MustExec("create materialized view mv (a, cnt) as select a, count(1) from t group by a")

	is := dom.InfoSchema()
	dbInfo, ok := is.SchemaByName(pmodel.NewCIStr(dbName))
	require.True(t, ok)
	mvTable, err := is.TableByName(context.Background(), pmodel.NewCIStr(dbName), pmodel.NewCIStr("mv"))
	require.NoError(t, err)
	mlogTable, err := is.TableByName(context.Background(), pmodel.NewCIStr(dbName), pmodel.NewCIStr("$mlog$t"))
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

	tkInspect := testkit.NewTestKit(t, store)
	dropErrCh := make(chan error, 1)
	go func() { dropErrCh <- tk.ExecToErr("drop database " + dbName) }()

	select {
	case <-retryStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for DROP DATABASE retry")
	}
	tkInspect.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_info where mview_id = %d", mvID)).Check(testkit.Rows("1"))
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
	tk := testkit.NewTestKit(t, store)

	const dbName = "mv_drop_db_notify_atomic"
	tk.MustExec("create database " + dbName)
	tk.MustExec("use " + dbName)
	tk.MustExec("create table t (a int)")
	tk.MustExec("create materialized view log on t (a)")
	tk.MustExec("create materialized view mv (a, cnt) as select a, count(1) from t group by a")

	is := dom.InfoSchema()
	dbInfo, ok := is.SchemaByName(pmodel.NewCIStr(dbName))
	require.True(t, ok)
	mvTable, err := is.TableByName(context.Background(), pmodel.NewCIStr(dbName), pmodel.NewCIStr("mv"))
	require.NoError(t, err)
	mlogTable, err := is.TableByName(context.Background(), pmodel.NewCIStr(dbName), pmodel.NewCIStr("$mlog$t"))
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

	tkInspect := testkit.NewTestKit(t, store)
	dropErrCh := make(chan error, 1)
	go func() { dropErrCh <- tk.ExecToErr("drop database " + dbName) }()

	select {
	case <-retryStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for DROP DATABASE retry")
	}
	tkInspect.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_info where mview_id = %d", mvID)).Check(testkit.Rows("1"))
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

func TestDropDatabaseCleansMaterializedViewAndLogInfo(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)

	const dbName = "mv_drop_db_cleanup"
	tk.MustExec("drop database if exists " + dbName)
	tk.MustExec("create database " + dbName)
	tk.MustExec("use " + dbName)
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (2, 20)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")

	is := dom.InfoSchema()
	mvTable, err := is.TableByName(context.Background(), pmodel.NewCIStr(dbName), pmodel.NewCIStr("mv"))
	require.NoError(t, err)
	mlogTable, err := is.TableByName(context.Background(), pmodel.NewCIStr(dbName), pmodel.NewCIStr("$mlog$t"))
	require.NoError(t, err)

	mvID := mvTable.Meta().ID
	mlogID := mlogTable.Meta().ID
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_info where mview_id = %d", mvID)).
		Check(testkit.Rows("1"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mlog_purge_info where mlog_id = %d", mlogID)).
		Check(testkit.Rows("1"))
	tk.MustExec(fmt.Sprintf(
		"insert into mysql.tidb_mview_refresh_alert (MVIEW_ID, MVIEW_SCHEMA, MVIEW_NAME, ALERT_LEVEL, LAST_SUCCESS_SNAPSHOT_TIME, UPDATE_TIME) values (%d, '%s', 'mv', 'overdue', UTC_TIMESTAMP(), UTC_TIMESTAMP())",
		mvID,
		dbName,
	))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_alert where mview_id = %d", mvID)).
		Check(testkit.Rows("1"))

	tk.MustExec("drop database " + dbName)
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_info where mview_id = %d", mvID)).
		Check(testkit.Rows("0"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_fast_refresh_source_info where MVIEW_ID = %d", mvID)).Check(testkit.Rows("0"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mlog_purge_info where mlog_id = %d", mlogID)).
		Check(testkit.Rows("0"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_alert where mview_id = %d", mvID)).
		Check(testkit.Rows("0"))
}

func TestDropMaterializedViewCleansRefreshAlert(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")

	is := dom.InfoSchema()
	mvTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv"))
	require.NoError(t, err)
	mvID := mvTable.Meta().ID

	tk.MustExec(fmt.Sprintf(
		"insert into mysql.tidb_mview_refresh_alert (MVIEW_ID, MVIEW_SCHEMA, MVIEW_NAME, ALERT_LEVEL, LAST_SUCCESS_SNAPSHOT_TIME, UPDATE_TIME) values (%d, 'test', 'mv', 'warning', UTC_TIMESTAMP(), UTC_TIMESTAMP())",
		mvID,
	))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_alert where mview_id = %d", mvID)).
		Check(testkit.Rows("1"))

	tk.MustExec("drop materialized view mv")

	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_info where mview_id = %d", mvID)).
		Check(testkit.Rows("0"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_alert where mview_id = %d", mvID)).
		Check(testkit.Rows("0"))

	tk.MustExec("drop materialized view log on t")
}

func TestDropDatabaseIgnoresRefreshAlertDeleteFailure(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)

	const dbName = "mv_drop_db_alert_delete_fail"
	tk.MustExec("drop database if exists " + dbName)
	tk.MustExec("create database " + dbName)
	tk.MustExec("use " + dbName)
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (2, 20)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")

	is := dom.InfoSchema()
	mvTable, err := is.TableByName(context.Background(), pmodel.NewCIStr(dbName), pmodel.NewCIStr("mv"))
	require.NoError(t, err)
	mvID := mvTable.Meta().ID

	tk.MustExec(fmt.Sprintf(
		"insert into mysql.tidb_mview_refresh_alert (MVIEW_ID, MVIEW_SCHEMA, MVIEW_NAME, ALERT_LEVEL, LAST_SUCCESS_SNAPSHOT_TIME, UPDATE_TIME) values (%d, '%s', 'mv', 'overdue', UTC_TIMESTAMP(), UTC_TIMESTAMP())",
		mvID,
		dbName,
	))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_alert where mview_id = %d", mvID)).
		Check(testkit.Rows("1"))

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockDeleteCreateMaterializedViewRefreshAlertErr", `return("mock drop schema alert delete error")`))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockDeleteCreateMaterializedViewRefreshAlertErr"))
	}()

	tk.MustExec("drop database " + dbName)
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_info where mview_id = %d", mvID)).
		Check(testkit.Rows("0"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_alert where mview_id = %d", mvID)).
		Check(testkit.Rows("1"))
}

func TestDropMaterializedViewIgnoresRefreshAlertDeleteFailure(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")

	is := dom.InfoSchema()
	mvTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv"))
	require.NoError(t, err)
	mvID := mvTable.Meta().ID

	tk.MustExec(fmt.Sprintf(
		"insert into mysql.tidb_mview_refresh_alert (MVIEW_ID, MVIEW_SCHEMA, MVIEW_NAME, ALERT_LEVEL, LAST_SUCCESS_SNAPSHOT_TIME, UPDATE_TIME) values (%d, 'test', 'mv', 'warning', UTC_TIMESTAMP(), UTC_TIMESTAMP())",
		mvID,
	))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_alert where mview_id = %d", mvID)).
		Check(testkit.Rows("1"))

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockDeleteCreateMaterializedViewRefreshAlertErr", `return("mock drop table alert delete error")`))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockDeleteCreateMaterializedViewRefreshAlertErr"))
	}()

	tk.MustExec("drop materialized view mv")
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_info where mview_id = %d", mvID)).
		Check(testkit.Rows("0"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_alert where mview_id = %d", mvID)).
		Check(testkit.Rows("1"))

	tk.MustExec("drop materialized view log on t")
}

func TestCreateMaterializedViewRetryAfterUpsertFailure(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockUpsertCreateMaterializedViewRefreshInfoTableNotExists", "1*return(true)"))
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/ddl/mockDeleteCreateMaterializedViewRefreshAlertErr", `return("mock rollback alert delete error")`))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockUpsertCreateMaterializedViewRefreshInfoTableNotExists"))
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/ddl/mockDeleteCreateMaterializedViewRefreshAlertErr"))
	}()

	err := tk.ExecToErr("create materialized view mv_retry (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	require.Error(t, err)
	require.ErrorContains(t, err, "tidb_mview_refresh_info")
	require.NotContains(t, err.Error(), "Information schema is changed")
	require.NotContains(t, err.Error(), "mock rollback alert delete error")
	tk.MustQuery("show tables like 'mv_retry'").Check(testkit.Rows())

	tk.MustExec("create materialized view mv_retry (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	tk.MustQuery("select a, s, cnt from mv_retry order by a").Check(testkit.Rows("1 15 2", "2 7 1"))
}

func TestCreateTableLikeShouldNotCarryMaterializedViewMetadata(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv_src (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")

	tk.MustExec("create table t_like like t")
	tk.MustExec("create table mv_like like mv_src")
	tk.MustExec("create table mlog_like like `$mlog$t`")

	is := dom.InfoSchema()
	baseTable, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("t"))
	require.NoError(t, err)
	mvSrc, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv_src"))
	require.NoError(t, err)
	mvLike, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mv_like"))
	require.NoError(t, err)
	mlogSrc, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("$mlog$t"))
	require.NoError(t, err)
	mlogLike, err := is.TableByName(context.Background(), pmodel.NewCIStr("test"), pmodel.NewCIStr("mlog_like"))
	require.NoError(t, err)

	require.NotNil(t, mvSrc.Meta().MaterializedView)
	require.NotNil(t, mlogSrc.Meta().MaterializedViewLog)

	require.Nil(t, mvLike.Meta().MaterializedView)
	require.Nil(t, mvLike.Meta().MaterializedViewLog)
	require.Nil(t, mvLike.Meta().MaterializedViewBase)
	require.Nil(t, mlogLike.Meta().MaterializedView)
	require.Nil(t, mlogLike.Meta().MaterializedViewLog)
	require.Nil(t, mlogLike.Meta().MaterializedViewBase)

	require.NotNil(t, baseTable.Meta().MaterializedViewBase)
	require.Equal(t, mlogSrc.Meta().ID, baseTable.Meta().MaterializedViewBase.MLogID)
	require.Equal(t, []int64{mvSrc.Meta().ID}, baseTable.Meta().MaterializedViewBase.MViewIDs)
}
