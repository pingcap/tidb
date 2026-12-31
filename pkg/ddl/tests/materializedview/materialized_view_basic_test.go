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

package materializedview

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/domain/affinity"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util/mviewutil"
	"github.com/stretchr/testify/require"
)

func TestMViewRefreshSourceInfoLifecycle(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_sources (a int not null, b int not null)")
	tk.MustExec("insert into t_sources values (1, 10), (2, 20)")
	tk.MustExec("create materialized view log on t_sources (a, b)")
	tk.MustExec("create materialized view mv_sources (a, s, cnt) refresh fast as select a, sum(b), count(*) from t_sources group by a")
	tk.MustExec("create materialized view mv_sources_peer (a, cnt) refresh fast as select a, count(*) from t_sources group by a")
	getID := func(name string) int64 {
		tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr(name))
		require.NoError(t, err)
		return tbl.Meta().ID
	}
	mvID, peerID, mlogID := getID("mv_sources"), getID("mv_sources_peer"), getID("$mlog$t_sources")
	tk.MustQuery("select MVIEW_ID, MLOG_ID from mysql.tidb_mview_fast_refresh_source_info order by MVIEW_ID").Check(testkit.Rows(
		fmt.Sprintf("%d %d", mvID, mlogID), fmt.Sprintf("%d %d", peerID, mlogID),
	))
	tk.MustExec("drop materialized view mv_sources")
	tk.MustQuery("select MVIEW_ID, MLOG_ID from mysql.tidb_mview_fast_refresh_source_info use index(idx_mlog)").Check(testkit.Rows(fmt.Sprintf("%d %d", peerID, mlogID)))
	tk.MustExec("drop materialized view mv_sources_peer")
	tk.MustQuery("select count(*) from mysql.tidb_mview_fast_refresh_source_info").Check(testkit.Rows("0"))
}

func TestCreateMaterializedViewValidationCoverage(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set time_zone = '+08:00'")
	tk.MustExec("create table t_mv_validation (a int not null, b int not null)")
	err := tk.ExecToErr("create materialized view mv_no_log (a, cnt) as select a, count(1) from t_mv_validation group by a")
	require.ErrorContains(t, err, "materialized view log does not exist")
	tk.MustExec("insert into t_mv_validation values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t_mv_validation (a, b)")

	err = tk.ExecToErr("create materialized view mv_no_count (a, s) as select a, sum(b) from t_mv_validation group by a")
	require.ErrorContains(t, err, "must contain count(*)/count(1)")
	err = tk.ExecToErr("create materialized view mv_avg (a, avgv, cnt) as select a, avg(b), count(1) from t_mv_validation group by a")
	require.ErrorContains(t, err, "unsupported aggregate function")
	err = tk.ExecToErr("create materialized view mv_bit_or (a, bit_or_b, cnt) as select a, bit_or(b), count(1) from t_mv_validation group by a")
	require.ErrorContains(t, err, "unsupported aggregate function in CREATE MATERIALIZED VIEW: agg bit_or")
	err = tk.ExecToErr("create materialized view mv_rand (a, cnt) as select a, count(1) from t_mv_validation where rand() > 0 group by a")
	require.ErrorContains(t, err, "WHERE clause must be deterministic")

	t.Run("WEEK requires an explicit mode", func(t *testing.T) {
		tk := newMViewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set default_week_format = 3")
		tk.MustExec("create table t_mv_week (g int not null, d date not null)")
		tk.MustExec("create materialized view log on t_mv_week (g, d)")
		tk.MustExec("insert into t_mv_week values (1, '2023-01-01')")

		for i, predicate := range []string{"week(d) = 52", "WEEK('2023-01-01') = 52", "if(1, 1, week(d)) = 1"} {
			t.Run(predicate, func(t *testing.T) {
				err := tk.ExecToErr(fmt.Sprintf("create materialized view mv_week_%d (g, cnt) refresh fast as select g, count(*) from t_mv_week where %s group by g", i, predicate))
				require.ErrorContains(t, err, "WEEK() requires an explicit mode")
			})
		}

		tk.MustExec("create materialized view mv_week (g, cnt) refresh fast as select g, count(*) from t_mv_week where week(d, 3) = 52 group by g")
		tk.MustQuery("select * from mv_week").Check(testkit.Rows("1 1"))
		tk.MustExec("set default_week_format = 0")
		tk.MustExec("insert into t_mv_week values (1, '2023-01-01')")
		tk.MustExec("refresh materialized view mv_week fast")
		tk.MustQuery("select * from mv_week").Check(testkit.Rows("1 2"))
	})

	t.Run("virtual column determinism", func(t *testing.T) {
		tk := newMViewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set default_week_format = 3")
		tk.MustExec(`create table t_mv_virtual (
			k int not null, tm time, d date,
			cast_dt datetime as (cast(tm as datetime)) virtual,
			implicit_dt datetime as (tm) virtual,
			folded_dt datetime as (if(1, d, cast(tm as datetime))) virtual,
			unlogged_dt datetime as (cast(tm as datetime)) virtual,
			indirect_dt datetime as (unlogged_dt + interval 1 second) virtual,
			any_k int as (any_value(k)) virtual,
			stored_dt datetime as (cast(tm as datetime)) stored,
			safe_dt datetime as (stored_dt + interval 1 second) virtual,
			w int as (week(d)) virtual)`)
		tk.MustExec("create materialized view log on t_mv_virtual (k, cast_dt, implicit_dt, folded_dt, indirect_dt, any_k, safe_dt, w)")
		tk.MustExec("insert into t_mv_virtual (k, tm, d) values (1, '12:00:00', '2023-01-01')")

		for _, tt := range []struct{ invalidCol, query string }{
			{"cast_dt", "(k, cnt) as select k, count(*) from t_mv_virtual t where t.cast_dt is not null group by k"},
			{"implicit_dt", "(dt, cnt) as select implicit_dt, count(*) from t_mv_virtual group by implicit_dt"},
			{"folded_dt", "(k, c, cnt) as select k, count(folded_dt), count(*) from t_mv_virtual group by k"},
			{"unlogged_dt", "(dt, cnt) as select indirect_dt, count(*) from t_mv_virtual group by indirect_dt"},
			{"any_k", "(k, cnt) as select k, count(*) from t_mv_virtual where any_k > 0 group by k"},
		} {
			t.Run(tt.invalidCol, func(t *testing.T) {
				err := tk.ExecToErr("create materialized view mv_" + tt.invalidCol + " " + tt.query)
				require.ErrorContains(t, err, "virtual generated column "+tt.invalidCol+" must be deterministic")
			})
		}

		// Stored values stop the dependency chain, and WEEK's mode was fixed at table creation.
		tk.MustExec("set default_week_format = 0")
		tk.MustExec("create materialized view mv_safe (k, cnt) refresh fast as select k, count(*) from t_mv_virtual where safe_dt is not null and w = 52 group by k")
		tk.MustQuery("select * from mv_safe").Check(testkit.Rows("1 1"))
	})

	// COUNT(column) is supported when the required COUNT(*)/COUNT(1) is also present.
	tk.MustExec("create materialized view mv_count_column (a, cnt_b, cnt) as select a, count(b), count(1) from t_mv_validation group by a")
	tk.MustQuery("select a, cnt_b, cnt from mv_count_column order by a").Check(testkit.Rows("1 2 2", "2 1 1"))

	baseTable, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_mv_validation"))
	require.NoError(t, err)
	mvTable, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_count_column"))
	require.NoError(t, err)
	mvInfo := mvTable.Meta().MaterializedView
	require.NotNil(t, mvInfo)
	require.Equal(t, []int64{baseTable.Meta().ID}, mvInfo.BaseTableIDs)
	require.Equal(t, "FAST", mvInfo.RefreshMethod)
	require.Empty(t, mvInfo.RefreshStartWith)
	require.Empty(t, mvInfo.RefreshNext)
	require.Zero(t, mvInfo.AlertWarningSec)
	require.Zero(t, mvInfo.AlertOverdueSec)
	require.False(t, mvInfo.AlertRefreshFailed)
	require.Equal(t, tk.Session().GetSessionVars().SQLMode, mvInfo.DefinitionSQLMode)
	require.Equal(t, tk.Session().GetSessionVars().SQLMode, mvInfo.RefreshScheduleSQLMode)
	require.Empty(t, mvInfo.DefinitionTimeZone.Name)
	require.Equal(t, 8*60*60, mvInfo.DefinitionTimeZone.Offset)

	// AVG maintains its value from the explicit SUM and COUNT state.
	tk.MustExec("create materialized view mv_avg_column (a, avg_b, sum_b, cnt_b, cnt) as select a, avg(b), sum(b), count(b), count(1) from t_mv_validation group by a")
	tk.MustQuery("select a, avg_b, sum_b, cnt_b, cnt from mv_avg_column order by a").Check(testkit.Rows("1 7.5000 15 2 2", "2 7.0000 7 1 1"))
	tk.MustExec("create materialized view mv_avg_not_null (a, avg_b, sum_b, cnt) as select a, avg(b), sum(b), count(1) from t_mv_validation group by a")
	tk.MustQuery("select a, avg_b, sum_b, cnt from mv_avg_not_null order by a").Check(testkit.Rows("1 7.5000 15 2", "2 7.0000 7 1"))
	mvAvgTable, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_avg_column"))
	require.NoError(t, err)
	require.Equal(t, tk.Session().GetSessionVars().GetDivPrecisionIncrement(), mvAvgTable.Meta().MaterializedView.DefinitionDivPrecisionIncrement)

	// Aggregate function names are case-insensitive.
	tk.MustExec("create materialized view mv_upper_aggregate (a, s, cnt) as select a, SUM(b), COUNT(1) from t_mv_validation group by a")
	tk.MustQuery("select a, s, cnt from mv_upper_aggregate order by a").Check(testkit.Rows("1 15 2", "2 7 1"))

	t.Run("SUM requires strict SQL mode", func(t *testing.T) {
		tk := newMViewTestKit(t, store)
		tk.MustExec("use test")
		for _, mode := range []string{"STRICT_TRANS_TABLES", "STRICT_ALL_TABLES"} {
			tk.MustExec("set sql_mode = '" + mode + "'")
			tk.MustExec("create materialized view mv_strict_sum (a, s, cnt) as select a, sum(b), count(*) from t_mv_validation group by a")
			tk.MustQuery("show warnings").Check(testkit.Rows())
			tk.MustExec("drop materialized view mv_strict_sum")
		}

		tk.MustExec("set sql_mode = ''")
		tk.MustExec("create materialized view mv_no_sum (a, cnt) as select a, count(*) from t_mv_validation group by a")
		tk.MustQuery("show warnings").Check(testkit.Rows())

		require.ErrorContains(t, tk.ExecToErr("create materialized view mv_sum (a, s, cnt) as select a, sum(b), count(*) from t_mv_validation group by a"), "SUM requires strict SQL mode")

		tk.MustExec("set sql_mode = 'NO_UNSIGNED_SUBTRACTION'")
		const createMV = "create materialized view mv_multi_sum (a, sa, sb, cnt) as select a, SUM(a), sum(b), count(*) from t_mv_validation group by a"
		require.ErrorContains(t, tk.ExecToErr(createMV), "SUM requires strict SQL mode")
		tk.MustExec("set sql_mode = 'STRICT_TRANS_TABLES'")
		tk.MustExec(createMV)
	})

	tk.MustExec("create materialized view mv_alias (a, cnt) as select x.a, count(1) from t_mv_validation x where x.b > 0 group by x.a")
	tk.MustQuery("select a, cnt from mv_alias order by a").Check(testkit.Rows("1 2", "2 1"))
	tk.MustExec("create materialized view mv_out_alias (k, cnt) as select a as k, count(1) from t_mv_validation group by a")
	tk.MustQuery("select k, cnt from mv_out_alias order by k").Check(testkit.Rows("1 2", "2 1"))

	tk.MustExec("create table t_mv_sum_time (a int not null, d date not null default '2020-01-01', dt datetime not null default '2020-01-01 00:00:00', ts timestamp not null default '2020-01-01 00:00:00', dur time not null default '00:00:00')")
	tk.MustExec("create materialized view log on t_mv_sum_time (a, d, dt, ts, dur)")
	for _, col := range []string{"d", "dt", "ts", "dur"} {
		err = tk.ExecToErr(fmt.Sprintf("create materialized view mv_sum_%s (a, s, cnt) as select a, sum(%s), count(1) from t_mv_sum_time group by a", col, col))
		require.ErrorContains(t, err, "does not support SUM on DATE/DATETIME/TIMESTAMP/TIME column", col)
	}

	// MIN/MAX still require a supporting base-table index, regardless of function case.
	tk.MustExec("create table t_mv_minmax_validation (a int not null, b int not null, c int not null, index idx_cab(c, a, b))")
	tk.MustExec("create materialized view log on t_mv_minmax_validation (a, b, c)")
	err = tk.ExecToErr("create materialized view mv_upper_min (a, b, minc, cnt) as select a, b, MIN(c), COUNT(1) from t_mv_minmax_validation group by a, b")
	require.ErrorContains(t, err, "requires base table index whose leading columns cover all GROUP BY columns")

	// Every referenced column must be present in the materialized view log.
	tk.MustExec("create table t_mv_missing_column (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t_mv_missing_column (a)")
	err = tk.ExecToErr("create materialized view mv_missing_count_column (a, cnt_b, cnt) as select a, count(b), count(1) from t_mv_missing_column group by a")
	require.ErrorContains(t, err, "does not contain column b")

	t.Run("AVG floating-point scale", func(t *testing.T) {
		tk := newMViewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t_mv_avg_float (a int not null, f float not null, d double not null, fp float(24) not null, f2 float(8,2) not null, d2 double(8,2) not null, f0 float(8,0) not null, d0 double(8,0) not null)")
		tk.MustExec("create materialized view log on t_mv_avg_float (a, f, d, fp, f2, d2, f0, d0)")
		for _, col := range []string{"f2", "d2", "f0", "d0"} {
			err := tk.ExecToErr(fmt.Sprintf("create materialized view mv_avg_%s (a, av, s, n) as select a, avg(%s), sum(%s), count(*) from t_mv_avg_float group by a", col, col, col))
			require.ErrorContains(t, err, "AVG does not support FLOAT(M,D) or DOUBLE(M,D)", col)
		}
		tk.MustExec("create materialized view mv_avg_float (a, avf, sf, avd, sd, avp, sp, n) as select a, avg(f), sum(f), avg(d), sum(d), avg(fp), sum(fp), count(*) from t_mv_avg_float group by a")
		tk.MustExec("create materialized view mv_sum_float (a, sf2, sd2, sf0, sd0, n) as select a, sum(f2), sum(d2), sum(f0), sum(d0), count(*) from t_mv_avg_float group by a")
	})

	t.Run("decimal AVG physical precision", func(t *testing.T) {
		tk.MustExec("set div_precision_increment=4")
		tk.MustExec("create table t_mv_decimal_avg (a int not null, b decimal(65,30))")
		tk.MustExec("insert into t_mv_decimal_avg values (1,10),(1,20)")
		tk.MustExec("create materialized view log on t_mv_decimal_avg(a,b)")
		tk.MustExec("create materialized view mv_decimal_avg(a,av,s,c,n) as select a,avg(b),sum(b),count(b),count(*) from t_mv_decimal_avg group by a")
		tk.MustQuery("select column_type from information_schema.columns where table_schema='test' and table_name='mv_decimal_avg' and column_name='av'").Check(testkit.Rows("decimal(65,30)"))
		tk.MustQuery("select av from mv_decimal_avg").Check(testkit.Rows("15.000000000000000000000000000000"))
	})
}

func TestCreateMaterializedViewNullableAggregateValidation(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("create table t_mv_nullable_sum (a int not null, b int)")
	tk.MustExec("create materialized view log on t_mv_nullable_sum (a, b)")
	err := tk.ExecToErr("create materialized view mv_nullable_sum_bad (a, s, cnt) as select a, sum(b), count(1) from t_mv_nullable_sum group by a")
	require.ErrorContains(t, err, "requires matching COUNT")
	tk.MustExec("create materialized view mv_nullable_sum (a, s, cnt_b, cnt) as select a, sum(b), count(b), count(1) from t_mv_nullable_sum group by a")
	tk.MustExec("create materialized view mv_nullable_sum_duplicate_count (a, s, cnt_b1, cnt_b2, cnt) as select a, sum(b), count(b) as cnt_b1, count(b) as cnt_b2, count(1) from t_mv_nullable_sum group by a")

	tk.MustExec("create table t_mv_nullable_minmax (a int not null, b int, index idx_ab(a, b))")
	tk.MustExec("create materialized view log on t_mv_nullable_minmax (a, b)")
	tk.MustExec("create materialized view mv_nullable_minmax (a, minb, maxb, cnt) as select a, min(b), max(b), count(1) from t_mv_nullable_minmax group by a")
}

func TestMaterializedViewBaseSetTiFlashReplica(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_mv_tiflash (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t_mv_tiflash (a, b)")
	tk.MustExec("create materialized view mv_tiflash (a, cnt) as select a, count(1) from t_mv_tiflash group by a")

	// TiFlash availability is environment-dependent in mock storage. The MV dependency
	// guard must not reject this operation; a storage-related error is acceptable here.
	err := tk.ExecToErr("alter table t_mv_tiflash set tiflash replica 1")
	if err != nil {
		require.NotContains(t, err.Error(), "ALTER TABLE on base table with materialized view dependencies")
	}
}

func TestMaterializedViewCommentOnlyBaseColumnModify(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_mv_comment (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t_mv_comment (a, b)")
	tk.MustExec("create materialized view mv_comment (a, cnt) as select a, count(1) from t_mv_comment group by a")

	tk.MustExec("alter table t_mv_comment modify column b int not null comment 'comment-only change'")
	tk.MustQuery("select column_comment from information_schema.columns where table_schema = 'test' and table_name = 't_mv_comment' and column_name = 'b'").Check(testkit.Rows("comment-only change"))
	tk.MustExec("alter table t_mv_comment modify column b int not null comment 'comment-only change'")
}

func TestCreateMaterializedViewColumnFlags(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table base_mv_flags(id bigint not null auto_increment primary key, g1 int not null, v1 bigint not null, key idx_g1_id(g1, id))")
	tk.MustExec("create materialized view log on base_mv_flags(id, g1, v1) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv_flags (g1, cnt, s_v1, min_id, max_id) as select g1, count(1), sum(v1), min(id), max(id) from base_mv_flags group by g1")
	for _, col := range []string{"min_id", "max_id"} {
		tk.MustQuery(fmt.Sprintf("select column_key from information_schema.columns where table_schema='test' and table_name='mv_flags' and column_name='%s'", col)).Check(testkit.Rows(""))
		tk.MustQuery(fmt.Sprintf("select extra from information_schema.columns where table_schema='test' and table_name='mv_flags' and column_name='%s'", col)).Check(testkit.Rows(""))
	}
}

func TestMaterializedViewCommentLength(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_mv_comment_len (id bigint not null primary key, g1 int not null, v1 bigint not null, key idx_g1(g1))")
	tk.MustExec("create materialized view log on t_mv_comment_len (id, g1, v1)")

	maxTableCommentLength := ddl.MaxCommentLength * 2
	commentMaxLen := strings.Repeat("y", maxTableCommentLength)
	commentTooLong := strings.Repeat("y", maxTableCommentLength+1)
	createMVSQL := func(name, comment string) string {
		return fmt.Sprintf("create materialized view %s (g1, cnt) comment = '%s' refresh fast as select g1, count(1) from t_mv_comment_len group by g1", name, comment)
	}
	errTooLongComment := func(name string) string {
		return fmt.Sprintf("Comment for table '%s' is too long (max = %d)", name, maxTableCommentLength)
	}

	tk.MustExec("set @@sql_mode='STRICT_TRANS_TABLES'")
	tk.MustExec(createMVSQL("mv_comment_max", commentMaxLen))
	err := tk.ExecToErr(createMVSQL("mv_comment_too_long", commentTooLong))
	require.ErrorContains(t, err, errTooLongComment("mv_comment_too_long"))

	tk.MustExec(createMVSQL("mv_alter_comment", ""))
	tk.MustExec(fmt.Sprintf("alter materialized view mv_alter_comment comment = '%s'", commentMaxLen))
	tk.MustQuery("select length(table_comment) from information_schema.tables where table_schema = 'test' and table_name = 'mv_alter_comment'").Check(testkit.Rows(strconv.Itoa(maxTableCommentLength)))
	err = tk.ExecToErr(fmt.Sprintf("alter materialized view mv_alter_comment comment = '%s'", commentTooLong))
	require.ErrorContains(t, err, errTooLongComment("mv_alter_comment"))

	tk.MustExec("set @@sql_mode=''")
	tk.MustExec(createMVSQL("mv_comment_truncated", commentTooLong))
	tk.MustQuery("show warnings").Check(testkit.RowsWithSep("|", "Warning|1628|"+errTooLongComment("mv_comment_truncated")))
	tk.MustQuery("select length(table_comment) from information_schema.tables where table_schema = 'test' and table_name = 'mv_comment_truncated'").Check(testkit.Rows(strconv.Itoa(maxTableCommentLength)))

	tk.MustExec(createMVSQL("mv_alter_comment_truncated", ""))
	tk.MustExec(fmt.Sprintf("alter materialized view mv_alter_comment_truncated comment = '%s'", commentTooLong))
	tk.MustQuery("show warnings").Check(testkit.RowsWithSep("|", "Warning|1628|"+errTooLongComment("mv_alter_comment_truncated")))
	tk.MustQuery("select length(table_comment) from information_schema.tables where table_schema = 'test' and table_name = 'mv_alter_comment_truncated'").Check(testkit.Rows(strconv.Itoa(maxTableCommentLength)))
}

func TestCreateMaterializedViewRefreshExprTypeValidation(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")
	err := tk.ExecToErr("create materialized view mv_bad_next (a, s, cnt) refresh fast next 300 as select a, sum(b), count(1) from t group by a")
	require.ErrorContains(t, err, "REFRESH NEXT expression must return DATE/DATETIME/TIMESTAMP")
	err = tk.ExecToErr("create materialized view mv_bad_start (a, s, cnt) refresh fast start with 1 next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	require.ErrorContains(t, err, "REFRESH START WITH expression must return DATE/DATETIME/TIMESTAMP")
	err = tk.ExecToErr("create materialized view mv_bad_db (a, s, cnt) refresh fast next if(database() = 'test', now() + interval 1 hour, null) as select a, sum(b), count(1) from t group by a")
	require.ErrorContains(t, err, "REFRESH NEXT expression cannot use session-dependent function DATABASE()")
	tk.MustExec("create sequence test.s")
	tk.MustQuery("select nextval(test.s)").Check(testkit.Rows("1"))
	err = tk.ExecToErr("create materialized view mv_bad_seq (a, s, cnt) refresh fast start with if(lastval(test.s) is null, null, now()) next now() + interval 1 hour as select a, sum(b), count(1) from t group by a")
	require.ErrorContains(t, err, "REFRESH START WITH expression cannot use session-dependent function LASTVAL()")
	err = tk.ExecToErr("create materialized view mv_bad_owner (a, s, cnt) refresh fast start with if(tidb_is_ddl_owner(), now(), current_date) next now() + interval 1 hour as select a, sum(b), count(1) from t group by a")
	require.ErrorContains(t, err, "REFRESH START WITH expression cannot use functions that require additional session or server state")
	const badTime = "date_add(now(), interval json_length('invalid') second)"
	for _, schedule := range []string{
		"start with now() + interval 1 hour next " + badTime,
		"start with cast(null as datetime) next " + badTime,
		"next " + badTime,
		"start with " + badTime + " next now()",
	} {
		err = tk.ExecToErr("create materialized view mv_bad_time (a, s, cnt) refresh fast " + schedule + " as select a, sum(b), count(1) from t group by a")
		require.ErrorContains(t, err, "Invalid JSON text")
	}
	for _, schedule := range []string{
		"next timestamp '2020-01-01 00:00:00'",
		"next now()",
		"start with now() + interval 1 hour next now(6)",
	} {
		err = tk.ExecToErr("create materialized view mv_bad_time (a, s, cnt) refresh fast " + schedule + " as select a, sum(b), count(1) from t group by a")
		require.ErrorContains(t, err, "REFRESH NEXT expression that evaluates to the current time or earlier")
	}
	require.Empty(t, tk.MustQuery("admin show ddl jobs where JOB_TYPE='create materialized view'").Rows())
	tk.MustExec("create materialized view mv_date_schedule (a, s, cnt) refresh fast next cast('2099-01-02' as date) as select a, sum(b), count(1) from t group by a")
	tk.MustExec("create materialized view mv_current_date_schedule (a, s, cnt) refresh fast start with current_date next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	tk.MustExec("create materialized view mv_ok (a, s, cnt) refresh fast start with now() next now() + interval 1 hour as select a, sum(b), count(1) from t group by a")
}

func TestDropMaterializedViewWhenDisabled(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_drop_when_disabled (a int not null)")
	tk.MustExec("create materialized view log on t_drop_when_disabled (a)")
	tk.MustExec("create materialized view mv_drop_when_disabled (a, cnt) as select a, count(1) from t_drop_when_disabled group by a")

	tk.MustExec("set tidb_mview_enable = off")
	tk.MustExec("drop materialized view mv_drop_when_disabled")
	tk.MustExec("drop materialized view log on t_drop_when_disabled")
}

func TestDropMaterializedViewIfExists(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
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

	err = tk.ExecToErr("drop materialized view if exists t_drop_if_exists")
	require.ErrorContains(t, err, "is not MATERIALIZED VIEW")
	tk.MustExec("drop materialized view log if exists on mv_drop_if_exists")
	tk.MustQuery("show warnings").Check(testkit.Rows("Note 1051 Unknown table 'test.mv_drop_if_exists'"))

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

func TestAlterMaterializedViewRefreshExprTypeValidation(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t (a, b)")
	tk.MustExec("create materialized view mv (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")

	err := tk.ExecToErr("alter materialized view mv refresh next 300")
	require.ErrorContains(t, err, "REFRESH NEXT expression must return DATE/DATETIME/TIMESTAMP")
	for _, next := range []string{"now()", "now() - interval 1 minute"} {
		err = tk.ExecToErr("alter materialized view mv refresh next " + next)
		require.ErrorContains(t, err, "REFRESH NEXT expression that evaluates to the current time or earlier")
	}
	require.Empty(t, tk.MustQuery("admin show ddl jobs where JOB_TYPE='alter materialized view refresh'").Rows())

	err = tk.ExecToErr("alter materialized view mv refresh start with 1 next date_add(now(), interval 1 hour)")
	require.ErrorContains(t, err, "REFRESH START WITH expression must return DATE/DATETIME/TIMESTAMP")

	tk.MustExec("set @first = '2100-01-01'")
	err = tk.ExecToErr("alter materialized view mv refresh start with cast(@first as datetime) next now() + interval 1 minute")
	require.ErrorContains(t, err, "REFRESH START WITH expression cannot reference variables")
	for _, call := range []string{
		"current_user", "user()", "session_user()", "system_user()", "current_role()", "current_resource_group()",
		"connection_id()", "last_insert_id()", "row_count()", "found_rows()", "setvar('first', 1)", "getparam(0)",
		"release_all_locks()", "get_lock('mv', 0)", "release_lock('mv')", "is_free_lock('mv')", "is_used_lock('mv')",
	} {
		err = tk.ExecToErr(fmt.Sprintf("alter materialized view mv refresh next if(%s is null, current_date, now())", call))
		require.ErrorContains(t, err, "REFRESH NEXT expression cannot use session-dependent function", "function %s", call)
	}
	err = tk.ExecToErr("alter materialized view mv refresh next if(sleep(0) = 0, now() + interval 1 hour, null)")
	require.ErrorContains(t, err, "REFRESH NEXT expression cannot use function SLEEP()")
	// Validation must inspect even branches that constant folding would discard.
	for _, call := range []string{"tidb_mvcc_info(null)", "tidb_decode_sql_digests(null)", "embed_text(null, null)"} {
		t.Run(call, func(t *testing.T) {
			err := tk.ExecToErr(fmt.Sprintf("alter materialized view mv refresh next case when true then now() when %s is null then current_date end", call))
			require.ErrorContains(t, err, "REFRESH NEXT expression cannot use functions that require additional session or server state")
		})
	}

	tk.MustExec("alter materialized view mv refresh next cast('2099-01-02' as date)")
	tk.MustExec("alter materialized view mv refresh start with current_date next date_add(now(), interval 1 hour)")
	tk.MustExec("alter materialized view mv refresh start with now() next date_add(now(), interval 1 hour)")
}

func TestCreateMaterializedViewRejectsTimeDependentWhere(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set time_zone = '+00:00'")
	tk.MustExec("create table t_mv_time_where (g int not null, deadline datetime(6) not null, tm time not null)")
	tk.MustExec("create materialized view log on t_mv_time_where (g, deadline, tm)")
	tk.MustExec("insert into t_mv_time_where values (1, '2020-01-01 00:00:00', '12:00:00')")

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
		"tidb_current_tso() > 0",
		"deadline > tidb_parse_tso(tidb_current_tso())",
		"deadline > tidb_bounded_staleness('2000-01-01', '2099-01-01')",
		"deadline > cast(cast('00:00:00' as time) as datetime)",
		"deadline > cast(tm as date)",
		"deadline > cast(tm as datetime)",
		"g = cast(tm as year)",
		"g = convert(tm, year)",
		"g = cast(cast('14:15:00' as time) as year)",
		"deadline > tm",
		"deadline > cast('00:00:00' as time)",
		"if(1, 1, deadline > cast(tm as datetime)) = 1",
		"deadline > date_add(tm, interval 1 day)",
		"deadline > date_sub(tm, interval 1 month)",
		"deadline > tm + interval 1 day",
		"deadline > adddate(tm, 1)",
		"deadline > subdate(tm, 1)",
		"deadline > date_add(cast('00:00:00' as time), interval 1 day)",
		"deadline > cast(cast(tm as json) as datetime)",
		"deadline > cast(cast(cast('00:00:00' as time) as json) as date)",
		"deadline > cast(json_extract(json_array(tm), '$[0]') as datetime)",
		"deadline > date(cast(tm as json))",
		// A JSON value can carry a TIME, so reject even a fixed JSON date string.
		`deadline > cast(cast('"2000-01-01"' as json) as datetime)`,
		"deadline > date_add(now(6), interval 1 day)",
		"deadline > coalesce(now(6), deadline)",
		"unix_timestamp(deadline) > unix_timestamp(now(6))",
		"if(1, 1, deadline > now(6)) = 1",
		"if(1, 1, deadline > tidb_parse_tso(tidb_current_tso())) = 1",
	} {
		t.Run(predicate, func(t *testing.T) {
			err := tk.ExecToErr(fmt.Sprintf("create materialized view mv_time_where_%d (g, cnt) refresh fast as select g, count(*) from t_mv_time_where where %s group by g", i, predicate))
			require.ErrorContains(t, err, "WHERE clause must be deterministic")
		})
	}

	for _, predicate := range []string{
		"deadline > '2000-01-01'",
		"deadline > cast('2000-01-01' as datetime)",
		"cast(deadline as date) = '2020-01-01'",
		"tm > cast('00:00:00' as time)",
		"cast(tm as signed) = 120000",
		"cast(tm as unsigned) = 120000",
		"date_add(tm, interval 1 hour) = cast('13:00:00' as time)",
		"date_sub(tm, interval 1 day_microsecond) < tm",
		"cast(cast(tm as json) as time) = tm",
		"date_add(deadline, interval 1 day) > '2000-01-01'",
		"unix_timestamp(deadline) > unix_timestamp('2000-01-01')",
		"deadline > tidb_parse_tso(404411537129996288)",
	} {
		// Current-time functions remain valid in the refresh schedule.
		tk.MustExec(fmt.Sprintf("create materialized view mv_time_where_ok (g, cnt) refresh fast next date_add(now(), interval 1 hour) as select g, count(*) from t_mv_time_where where %s group by g", predicate))
		tk.MustQuery("select * from mv_time_where_ok").Check(testkit.Rows("1 1"))
		tk.MustExec("drop materialized view mv_time_where_ok")
	}
}

func TestCreateMaterializedViewRejectsUnsupportedSelectClauses(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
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
			name:    "distinct",
			sql:     "create materialized view mv_distinct (a, cnt) as select distinct a, count(1) from t group by a",
			errPart: "does not support SELECT DISTINCT",
		},
		{
			name:    "having",
			sql:     "create materialized view mv_having (a, cnt) as select a, count(1) from t group by a having count(1) > 0",
			errPart: "does not support HAVING clause",
		},
		{
			name:    "order by",
			sql:     "create materialized view mv_order (a, cnt) as select a, count(1) from t group by a order by a",
			errPart: "does not support ORDER BY clause",
		},
		{
			name:    "limit",
			sql:     "create materialized view mv_limit (a, cnt) as select a, count(1) from t group by a limit 1",
			errPart: "does not support LIMIT clause",
		},
		{
			name:    "rollup",
			sql:     "create materialized view mv_rollup (a, cnt) as select a, count(1) from t group by a with rollup",
			errPart: "does not support GROUP BY WITH ROLLUP",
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

func TestCreateTableLikeShouldNotCarryMaterializedViewMetadata(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv_src (a, s, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, sum(b), count(1) from t group by a")
	tk.MustExec("create table t_like like t")
	tk.MustExec("create table mv_like like mv_src")
	tk.MustExec("create table mlog_like like `$mlog$t`")

	is := dom.InfoSchema()
	baseTable, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	mvSrc, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_src"))
	require.NoError(t, err)
	mvLike, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_like"))
	require.NoError(t, err)
	mlogSrc, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("$mlog$t"))
	require.NoError(t, err)
	mlogLike, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mlog_like"))
	require.NoError(t, err)

	require.NotNil(t, mvSrc.Meta().MaterializedView)
	require.NotNil(t, mlogSrc.Meta().MaterializedViewLog)
	for _, tbl := range []*model.TableInfo{mvLike.Meta(), mlogLike.Meta()} {
		require.Nil(t, tbl.MaterializedView)
		require.Nil(t, tbl.MaterializedViewLog)
		require.Nil(t, tbl.MaterializedViewBase)
	}
	require.NotNil(t, baseTable.Meta().MaterializedViewBase)
	require.Equal(t, mlogSrc.Meta().ID, baseTable.Meta().MaterializedViewBase.MLogID)
	require.Equal(t, []int64{mvSrc.Meta().ID}, baseTable.Meta().MaterializedViewBase.MViewIDs)
}

func TestCreateMaterializedViewRefreshInfoNextUnixSecondsDerivation(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")

	getMViewID := func(name string) int64 {
		is := dom.InfoSchema()
		mvTable, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr(name))
		require.NoError(t, err)
		return mvTable.Meta().ID
	}

	tk.MustExec("create materialized view mv_start_only (a, s, cnt) refresh fast start with date_add(now(), interval 40 minute) next date_add(now(), interval 20 minute) as select a, sum(b), count(1) from t group by a")
	mvStartOnlyID := getMViewID("mv_start_only")
	tk.MustQuery(fmt.Sprintf(
		"select NEXT_REFRESH_UNIX_SECONDS is not null, NEXT_REFRESH_UNIX_SECONDS > TIMESTAMPDIFF(SECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP() + interval 30 minute), NEXT_REFRESH_UNIX_SECONDS < TIMESTAMPDIFF(SECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP() + interval 2 hour) from mysql.tidb_mview_refresh_info where MVIEW_ID = %d",
		mvStartOnlyID,
	)).Check(testkit.Rows("1 1 1"))

	tk.MustExec("create materialized view mv_next_only (a, s, cnt) refresh fast next date_add(now(), interval 20 minute) as select a, sum(b), count(1) from t group by a")
	mvNextOnlyID := getMViewID("mv_next_only")
	tk.MustQuery(fmt.Sprintf(
		"select NEXT_REFRESH_UNIX_SECONDS is not null, NEXT_REFRESH_UNIX_SECONDS > TIMESTAMPDIFF(SECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP() + interval 10 minute), NEXT_REFRESH_UNIX_SECONDS < TIMESTAMPDIFF(SECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP() + interval 1 hour) from mysql.tidb_mview_refresh_info where MVIEW_ID = %d",
		mvNextOnlyID,
	)).Check(testkit.Rows("1 1 1"))

	tk.MustExec("create materialized view mv_no_schedule (a, s, cnt) refresh fast as select a, sum(b), count(1) from t group by a")
	mvNoScheduleID := getMViewID("mv_no_schedule")
	tk.MustQuery(fmt.Sprintf("select NEXT_REFRESH_UNIX_SECONDS is null from mysql.tidb_mview_refresh_info where MVIEW_ID = %d", mvNoScheduleID)).Check(testkit.Rows("1"))

	tk.MustExec("create materialized view mv_null_start (a, s, cnt) refresh fast start with cast(null as datetime) next now() + interval 1 hour as select a, sum(b), count(1) from t group by a")
	tk.MustQuery(fmt.Sprintf("select NEXT_REFRESH_UNIX_SECONDS is null from mysql.tidb_mview_refresh_info where MVIEW_ID = %d", getMViewID("mv_null_start"))).Check(testkit.Rows("1"))

	tk.MustExec("create materialized view mv_near_now (a, s, cnt) refresh fast start with now() next date_add(now(), interval 40 minute) as select a, sum(b), count(1) from t group by a")
	mvNearNowID := getMViewID("mv_near_now")
	tk.MustQuery(fmt.Sprintf(
		"select NEXT_REFRESH_UNIX_SECONDS is not null, NEXT_REFRESH_UNIX_SECONDS > TIMESTAMPDIFF(SECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP() + interval 20 minute), NEXT_REFRESH_UNIX_SECONDS < TIMESTAMPDIFF(SECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP() + interval 2 hour) from mysql.tidb_mview_refresh_info where MVIEW_ID = %d",
		mvNearNowID,
	)).Check(testkit.Rows("1 1 1"))
}

func TestCreateMaterializedViewRefreshInfoNextUnixSecondsUsesUTC(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	// Keep the fixed UTC and DST test dates in the future.
	const injectNowFailpoint = "github.com/pingcap/tidb/pkg/expression/injectNow"
	require.NoError(t, failpoint.Enable(injectNowFailpoint, "return(1609459200)"))
	defer func() { require.NoError(t, failpoint.Disable(injectNowFailpoint)) }()
	tk.MustExec("use test")
	tk.MustExec("set time_zone = '+08:00'")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")

	getMViewID := func(name string) int64 {
		is := dom.InfoSchema()
		mvTable, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr(name))
		require.NoError(t, err)
		return mvTable.Meta().ID
	}

	tk.MustExec("create materialized view mv_schedule_next (a, s, cnt) refresh fast next cast('2030-01-02 10:00:00' as datetime) as select a, sum(b), count(1) from t group by a")
	mvID := getMViewID("mv_schedule_next")
	tk.MustQuery(fmt.Sprintf(
		"select NEXT_REFRESH_UNIX_SECONDS = 1893578400, NEXT_REFRESH_UNIX_SECONDS = 1893549600 from mysql.tidb_mview_refresh_info where MVIEW_ID = %d",
		mvID,
	)).Check(testkit.Rows("1 0"))

	tk.MustExec("create materialized view mv_schedule_start (a, s, cnt) refresh fast start with cast('2030-01-02 10:00:00' as datetime) next cast('2030-01-03 10:00:00' as datetime) as select a, sum(b), count(1) from t group by a")
	mvStartID := getMViewID("mv_schedule_start")
	tk.MustQuery(fmt.Sprintf(
		"select NEXT_REFRESH_UNIX_SECONDS = 1893578400, NEXT_REFRESH_UNIX_SECONDS = 1893636000 from mysql.tidb_mview_refresh_info where MVIEW_ID = %d",
		mvStartID,
	)).Check(testkit.Rows("1 0"))

	tk.MustExec("set time_zone = 'America/Los_Angeles'")
	tk.MustExec("create materialized view mv_dst_gap (a, s, cnt) refresh fast next cast('2021-03-14 02:30:00' as datetime) as select a, sum(b), count(1) from t group by a")
	tk.MustQuery(fmt.Sprintf(
		"select NEXT_REFRESH_UNIX_SECONDS = 1615689000 from mysql.tidb_mview_refresh_info where MVIEW_ID = %d",
		getMViewID("mv_dst_gap"),
	)).Check(testkit.Rows("1"))

	tk.MustExec("create materialized view mv_utc_now (a, s, cnt) refresh fast next date_add(now(), interval 40 minute) as select a, sum(b), count(1) from t group by a")
	tk.MustQuery(fmt.Sprintf(
		"select NEXT_REFRESH_UNIX_SECONDS > TIMESTAMPDIFF(SECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP() + interval 30 minute), NEXT_REFRESH_UNIX_SECONDS < TIMESTAMPDIFF(SECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP() + interval 50 minute) from mysql.tidb_mview_refresh_info where MVIEW_ID = %d",
		getMViewID("mv_utc_now"),
	)).Check(testkit.Rows("1 1"))

	require.NoError(t, failpoint.Enable(injectNowFailpoint, "return(1636275480)"))
	tk.MustExec("set time_zone = 'America/Los_Angeles'")
	tk.MustExec("create materialized view mv_dst_fallback (a, s, cnt) refresh fast next date_add(now(), interval 5 minute) as select a, sum(b), count(1) from t group by a")
	tk.MustQuery(fmt.Sprintf(
		"select NEXT_REFRESH_UNIX_SECONDS = 1636275780 from mysql.tidb_mview_refresh_info where MVIEW_ID = %d",
		getMViewID("mv_dst_fallback"),
	)).Check(testkit.Rows("1"))
}

func TestMaterializedViewOutOfPlaceCutoverUpdatesMLogDependencies(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_cutover_dependency (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t_cutover_dependency (a, b)")
	tk.MustExec("create materialized view mv_cutover_dependency (a, s, cnt) as select a, sum(b), count(1) from t_cutover_dependency group by a")

	oldMView := mustGetMaterializedView(t, dom, "mv_cutover_dependency")
	oldMViewID := oldMView.Meta().ID
	shadowName := ast.NewCIStr("__mv_shadow_cutover_dependency")
	shadowInfo, err := ddl.BuildTableInfoWithLike(
		ast.Ident{Name: shadowName},
		oldMView.Meta(),
		&ast.CreateTableStmt{},
	)
	require.NoError(t, err)
	shadowInfo.MaterializedViewShadow = &model.MaterializedViewShadowInfo{SourceMViewID: oldMViewID}
	dbInfo, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)
	require.NoError(t, dom.DDLExecutor().CreateMaterializedViewShadowTable(tk.Session(), dbInfo.ID, dbInfo.Name, shadowInfo))

	shadowTable, err := dom.InfoSchema().TableByName(context.Background(), dbInfo.Name, shadowName)
	require.NoError(t, err)
	shadowTableID := shadowTable.Meta().ID
	lastSuccessReadTSO, lastSuccessReadTSONull := getLastSuccessReadTSO(t, tk, oldMViewID)
	buildSources, err := mviewutil.ResolveRefreshSources(context.Background(), dom.InfoSchema(), oldMViewID)
	require.NoError(t, err)
	oldMViewRevision := oldMView.Meta().Revision
	const buildReadTSO uint64 = 123456789
	setRefreshCutoverQueryString(t, tk, "mv_cutover_dependency")
	require.NoError(t, dom.DDLExecutor().RefreshMaterializedViewCompleteOutOfPlaceCutover(
		tk.Session(), dbInfo.ID, dbInfo.Name, oldMView.Meta().Name, oldMViewID, shadowTableID,
		buildReadTSO, buildSources, &oldMViewRevision, lastSuccessReadTSO, lastSuccessReadTSONull, nil, false,
	))

	newMView := mustGetMaterializedView(t, dom, "mv_cutover_dependency")
	require.Equal(t, shadowTableID, newMView.Meta().ID)
	mlog, err := dom.InfoSchema().TableByName(context.Background(), dbInfo.Name, ast.NewCIStr("$mlog$t_cutover_dependency"))
	require.NoError(t, err)
	require.Contains(t, mlog.Meta().MaterializedViewLog.DependentMViewIDs, shadowTableID)
	require.NotContains(t, mlog.Meta().MaterializedViewLog.DependentMViewIDs, oldMViewID)

	tk.MustExec("drop materialized view mv_cutover_dependency")
	tk.MustExec("drop materialized view log on t_cutover_dependency")
}

func TestMaterializedViewOutOfPlaceCutoverFailureRollsBackMLogDependencies(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_cutover_rollback (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t_cutover_rollback (a, b)")
	tk.MustExec("create materialized view mv_cutover_rollback (a, s, cnt) as select a, sum(b), count(1) from t_cutover_rollback group by a")

	oldMView := mustGetMaterializedView(t, dom, "mv_cutover_rollback")
	oldMViewID := oldMView.Meta().ID
	shadowName := ast.NewCIStr("__mv_shadow_cutover_rollback")
	shadowInfo, err := ddl.BuildTableInfoWithLike(
		ast.Ident{Name: shadowName},
		oldMView.Meta(),
		&ast.CreateTableStmt{},
	)
	require.NoError(t, err)
	shadowInfo.MaterializedViewShadow = &model.MaterializedViewShadowInfo{SourceMViewID: oldMViewID}
	dbInfo, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)
	require.NoError(t, dom.DDLExecutor().CreateMaterializedViewShadowTable(tk.Session(), dbInfo.ID, dbInfo.Name, shadowInfo))
	shadowTable, err := dom.InfoSchema().TableByName(context.Background(), dbInfo.Name, shadowName)
	require.NoError(t, err)
	shadowTableID := shadowTable.Meta().ID
	lastSuccessReadTSO, lastSuccessReadTSONull := getLastSuccessReadTSO(t, tk, oldMViewID)
	buildSources, err := mviewutil.ResolveRefreshSources(context.Background(), dom.InfoSchema(), oldMViewID)
	require.NoError(t, err)
	oldMViewRevision := oldMView.Meta().Revision

	const cutoverFailpoint = "github.com/pingcap/tidb/pkg/ddl/mockMViewRefreshOutOfPlaceCutoverAfterMigrateRefreshInfoError"
	setRefreshCutoverQueryString(t, tk, "mv_cutover_rollback")
	require.NoError(t, failpoint.Enable(cutoverFailpoint, "return"))
	err = dom.DDLExecutor().RefreshMaterializedViewCompleteOutOfPlaceCutover(
		tk.Session(), dbInfo.ID, dbInfo.Name, oldMView.Meta().Name, oldMViewID, shadowTableID,
		123456789, buildSources, &oldMViewRevision, lastSuccessReadTSO, lastSuccessReadTSONull, nil, false,
	)
	require.NoError(t, failpoint.Disable(cutoverFailpoint))
	require.ErrorContains(t, err, "error after migrating refresh info")

	stillOldMView := mustGetMaterializedView(t, dom, "mv_cutover_rollback")
	require.Equal(t, oldMViewID, stillOldMView.Meta().ID)
	mlog, err := dom.InfoSchema().TableByName(context.Background(), dbInfo.Name, ast.NewCIStr("$mlog$t_cutover_rollback"))
	require.NoError(t, err)
	require.Equal(t, []int64{oldMViewID}, mlog.Meta().MaterializedViewLog.DependentMViewIDs)
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_info where mview_id = %d", oldMViewID)).Check(testkit.Rows("1"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_info where mview_id = %d", shadowTableID)).Check(testkit.Rows("0"))
}

func TestMaterializedViewOutOfPlaceCutoverPublishEventErrorKeepsRefreshMetadataAtomic(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_cutover_publish_error (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t_cutover_publish_error (a, b)")
	tk.MustExec("create materialized view mv_cutover_publish_error (a, s, cnt) as select a, sum(b), count(1) from t_cutover_publish_error group by a")

	oldMView := mustGetMaterializedView(t, dom, "mv_cutover_publish_error")
	oldMViewID := oldMView.Meta().ID
	shadowName := ast.NewCIStr("__mv_shadow_cutover_publish_error")
	shadowInfo, err := ddl.BuildTableInfoWithLike(
		ast.Ident{Name: shadowName},
		oldMView.Meta(),
		&ast.CreateTableStmt{},
	)
	require.NoError(t, err)
	shadowInfo.MaterializedViewShadow = &model.MaterializedViewShadowInfo{SourceMViewID: oldMViewID}
	dbInfo, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)
	require.NoError(t, dom.DDLExecutor().CreateMaterializedViewShadowTable(tk.Session(), dbInfo.ID, dbInfo.Name, shadowInfo))
	shadowTable, err := dom.InfoSchema().TableByName(context.Background(), dbInfo.Name, shadowName)
	require.NoError(t, err)
	shadowTableID := shadowTable.Meta().ID
	lastSuccessReadTSO, lastSuccessReadTSONull := getLastSuccessReadTSO(t, tk, oldMViewID)
	buildSources, err := mviewutil.ResolveRefreshSources(context.Background(), dom.InfoSchema(), oldMViewID)
	require.NoError(t, err)
	oldMViewRevision := oldMView.Meta().Revision
	tk.MustExec(fmt.Sprintf(
		"insert into mysql.tidb_mview_refresh_alert (MVIEW_ID, MVIEW_SCHEMA, MVIEW_NAME, ALERT_LEVEL, UPDATE_TIME) values (%d, 'test', 'mv_cutover_publish_error', 'warning', UTC_TIMESTAMP())",
		oldMViewID,
	))

	const publishEventErrorFailpoint = "github.com/pingcap/tidb/pkg/ddl/asyncNotifyEventError"
	require.NoError(t, failpoint.Enable(publishEventErrorFailpoint, "return"))
	setRefreshCutoverQueryString(t, tk, "mv_cutover_publish_error")
	err = dom.DDLExecutor().RefreshMaterializedViewCompleteOutOfPlaceCutover(
		tk.Session(), dbInfo.ID, dbInfo.Name, oldMView.Meta().Name, oldMViewID, shadowTableID,
		123456789, buildSources, &oldMViewRevision, lastSuccessReadTSO, lastSuccessReadTSONull, nil, false,
	)
	require.NoError(t, failpoint.Disable(publishEventErrorFailpoint))
	require.ErrorContains(t, err, "mock publish event error")

	stillOldMView := mustGetMaterializedView(t, dom, "mv_cutover_publish_error")
	require.Equal(t, oldMViewID, stillOldMView.Meta().ID)
	mlog, err := dom.InfoSchema().TableByName(context.Background(), dbInfo.Name, ast.NewCIStr("$mlog$t_cutover_publish_error"))
	require.NoError(t, err)
	require.Equal(t, []int64{oldMViewID}, mlog.Meta().MaterializedViewLog.DependentMViewIDs)
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_info where mview_id = %d", oldMViewID)).Check(testkit.Rows("1"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_info where mview_id = %d", shadowTableID)).Check(testkit.Rows("0"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_alert where mview_id = %d", oldMViewID)).Check(testkit.Rows("1"))

	setRefreshCutoverQueryString(t, tk, "mv_cutover_publish_error")
	require.NoError(t, dom.DDLExecutor().RefreshMaterializedViewCompleteOutOfPlaceCutover(
		tk.Session(), dbInfo.ID, dbInfo.Name, oldMView.Meta().Name, oldMViewID, shadowTableID,
		123456790, buildSources, &oldMViewRevision, lastSuccessReadTSO, lastSuccessReadTSONull, nil, false,
	))
	newMView := mustGetMaterializedView(t, dom, "mv_cutover_publish_error")
	require.Equal(t, shadowTableID, newMView.Meta().ID)
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_info where mview_id = %d", oldMViewID)).Check(testkit.Rows("0"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_info where mview_id = %d", shadowTableID)).Check(testkit.Rows("1"))
	tk.MustQuery(fmt.Sprintf("select count(*) from mysql.tidb_mview_refresh_alert where mview_id = %d", oldMViewID)).Check(testkit.Rows("0"))
}

func TestMaterializedViewOutOfPlaceCutoverFailureKeepsOldAffinityGroup(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_cutover_affinity (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t_cutover_affinity (a, b)")
	tk.MustExec("create materialized view mv_cutover_affinity (a, s, cnt) as select a, sum(b), count(1) from t_cutover_affinity group by a")

	oldMView := mustGetMaterializedView(t, dom, "mv_cutover_affinity")
	oldMViewInfo := oldMView.Meta().Clone()
	oldMViewInfo.Affinity = &model.TableAffinityInfo{Level: ast.TableAffinityLevelTable}
	dbInfo, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)
	require.NoError(t, kv.RunInNewTxn(context.Background(), store, true, func(_ context.Context, txn kv.Transaction) error {
		return meta.NewMutator(txn).UpdateTable(dbInfo.ID, oldMViewInfo)
	}))
	affinityDefinitions, err := ddl.BuildAffinityGroupDefinitionsForTest(store.GetCodec(), oldMViewInfo, nil)
	require.NoError(t, err)
	require.NoError(t, affinity.CreateGroupsIfNotExists(context.Background(), affinityDefinitions))
	require.NoError(t, dom.Reload())
	oldMView = mustGetMaterializedView(t, dom, "mv_cutover_affinity")
	oldMViewID := oldMView.Meta().ID
	oldAffinityGroupID := ddl.GetTableAffinityGroupID(store.GetCodec(), oldMViewID)
	groups, err := affinity.GetGroups(context.Background(), []string{oldAffinityGroupID})
	require.NoError(t, err)
	require.Contains(t, groups, oldAffinityGroupID)

	shadowName := ast.NewCIStr("__mv_shadow_cutover_affinity")
	shadowInfo, err := ddl.BuildTableInfoWithLike(
		ast.Ident{Name: shadowName},
		oldMView.Meta(),
		&ast.CreateTableStmt{},
	)
	require.NoError(t, err)
	shadowInfo.MaterializedViewShadow = &model.MaterializedViewShadowInfo{SourceMViewID: oldMViewID}
	require.NoError(t, dom.DDLExecutor().CreateMaterializedViewShadowTable(tk.Session(), dbInfo.ID, dbInfo.Name, shadowInfo))
	shadowTable, err := dom.InfoSchema().TableByName(context.Background(), dbInfo.Name, shadowName)
	require.NoError(t, err)
	shadowTableID := shadowTable.Meta().ID
	lastSuccessReadTSO, lastSuccessReadTSONull := getLastSuccessReadTSO(t, tk, oldMViewID)
	buildSources, err := mviewutil.ResolveRefreshSources(context.Background(), dom.InfoSchema(), oldMViewID)
	require.NoError(t, err)
	// The fixture updates metadata directly, so this test intentionally does not
	// pass an expected revision to the cutover job.

	const cutoverFailpoint = "github.com/pingcap/tidb/pkg/ddl/mockMViewRefreshOutOfPlaceCutoverBeforeCommitError"
	require.NoError(t, failpoint.Enable(cutoverFailpoint, "return"))
	setRefreshCutoverQueryString(t, tk, "mv_cutover_affinity")
	err = dom.DDLExecutor().RefreshMaterializedViewCompleteOutOfPlaceCutover(
		tk.Session(), dbInfo.ID, dbInfo.Name, oldMView.Meta().Name, oldMViewID, shadowTableID,
		123456789, buildSources, nil, lastSuccessReadTSO, lastSuccessReadTSONull, nil, false,
	)
	require.NoError(t, failpoint.Disable(cutoverFailpoint))
	require.ErrorContains(t, err, "error before commit")

	stillOldMView := mustGetMaterializedView(t, dom, "mv_cutover_affinity")
	require.Equal(t, oldMViewID, stillOldMView.Meta().ID)
	groups, err = affinity.GetGroups(context.Background(), []string{oldAffinityGroupID})
	require.NoError(t, err)
	require.Contains(t, groups, oldAffinityGroupID)

	setRefreshCutoverQueryString(t, tk, "mv_cutover_affinity")
	require.NoError(t, dom.DDLExecutor().RefreshMaterializedViewCompleteOutOfPlaceCutover(
		tk.Session(), dbInfo.ID, dbInfo.Name, oldMView.Meta().Name, oldMViewID, shadowTableID,
		123456790, buildSources, nil, lastSuccessReadTSO, lastSuccessReadTSONull, nil, false,
	))
	newMView := mustGetMaterializedView(t, dom, "mv_cutover_affinity")
	require.Equal(t, shadowTableID, newMView.Meta().ID)
	groups, err = affinity.GetGroups(context.Background(), []string{oldAffinityGroupID})
	require.NoError(t, err)
	require.Contains(t, groups, oldAffinityGroupID, "old materialized view affinity group stays until delete-range GC")
}

func TestMaterializedViewShadowManualDrop(t *testing.T) {
	for _, dropSource := range []bool{false, true} {
		t.Run(fmt.Sprintf("source_dropped_%t", dropSource), func(t *testing.T) {
			store, dom := testkit.CreateMockStoreAndDomain(t)
			tk := newMViewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table t (a int not null)")
			tk.MustExec("insert into t values (1)")
			tk.MustExec("create materialized view log on t (a)")
			tk.MustExec("create materialized view mv (a, cnt) refresh fast next date_add(now(), interval 1 hour) as select a, count(*) from t group by a")
			schema, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("test"))
			require.True(t, ok)
			mv, err := dom.InfoSchema().TableByName(context.Background(), schema.Name, ast.NewCIStr("mv"))
			require.NoError(t, err)
			now := time.Now()
			shadowName := func(created time.Time) string {
				return fmt.Sprintf("__mv_shadow_%d_%d", mv.Meta().ID, created.UnixNano())
			}
			ordinaryName := shadowName(now)
			expiredName := shadowName(now.Add(-8 * 24 * time.Hour))
			recentName := shadowName(now.Add(-6 * 24 * time.Hour))
			futureName := shadowName(now.Add(24 * time.Hour))
			invalidName := fmt.Sprintf("__mv_shadow_%d_invalid", mv.Meta().ID)
			tk.MustExec(fmt.Sprintf("create table `%s` (a int)", ordinaryName))
			for _, name := range []string{expiredName, recentName, futureName, invalidName} {
				shadow := mv.Meta().Clone()
				shadow.ID = 0
				shadow.Name = ast.NewCIStr(name)
				shadow.MaterializedView = nil
				shadow.MaterializedViewBase = nil
				shadow.MaterializedViewShadow = &model.MaterializedViewShadowInfo{SourceMViewID: mv.Meta().ID}
				// Creation time comes from the name; all these tables have fresh UpdateTS.
				require.NoError(t, dom.DDLExecutor().CreateMaterializedViewShadowTable(tk.Session(), schema.ID, schema.Name, shadow))
			}
			if dropSource {
				tk.MustExec("drop materialized view mv")
			}

			for _, name := range []string{recentName, futureName, invalidName} {
				err := tk.ExecToErr(fmt.Sprintf("drop table `%s`", name))
				require.ErrorContains(t, err, "DROP TABLE on materialized view shadow table")
			}

			// The worker must enforce retention even when executor prechecks are bypassed.
			recent, err := dom.InfoSchema().TableByName(context.Background(), schema.Name, ast.NewCIStr(recentName))
			require.NoError(t, err)
			job := &model.Job{
				Version:             model.GetJobVerInUse(),
				SchemaID:            schema.ID,
				SchemaName:          schema.Name.L,
				TableID:             recent.Meta().ID,
				TableName:           recentName,
				Type:                model.ActionDropTable,
				BinlogInfo:          &model.HistoryInfo{},
				InvolvingSchemaInfo: []model.InvolvingSchemaInfo{{Database: schema.Name.L, Table: recentName}},
			}
			args := &model.DropTableArgs{Identifiers: []ast.Ident{{Schema: schema.Name, Name: ast.NewCIStr(recentName)}}}
			err = dom.DDLExecutor().(ddl.ExecutorForTest).DoDDLJobWrapper(tk.Session(), ddl.NewJobWrapperWithArgs(job, args, false))
			require.ErrorContains(t, err, "DROP TABLE on materialized view shadow table")

			// An expired name with fresh UpdateTS is droppable; ordinary tables have no retention.
			tk.MustExec(fmt.Sprintf("drop table `%s`, `%s`", expiredName, ordinaryName))
			tk.MustExec(fmt.Sprintf("drop table if exists `%s`", expiredName))
			tk.MustQuery("show tables like '\\_\\_mv\\_shadow\\_%'").Sort().Check(testkit.Rows(recentName, futureName, invalidName))
			if !dropSource {
				tk.MustQuery("select * from mv").Check(testkit.Rows("1 1"))
				require.ErrorContains(t, tk.ExecToErr("drop table mv"), "DROP TABLE on materialized view table")
			}
		})
	}
}

func TestMaterializedViewShadowCanOnlyBeDroppedByInternalCleanup(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_shadow_cleanup (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t_shadow_cleanup (a, b)")
	tk.MustExec("create materialized view mv_shadow_cleanup (a, s, cnt) as select a, sum(b), count(1) from t_shadow_cleanup group by a")
	oldMView := mustGetMaterializedView(t, dom, "mv_shadow_cleanup")
	shadowName := ast.NewCIStr("__mv_shadow_cleanup")
	shadowInfo, err := ddl.BuildTableInfoWithLike(
		ast.Ident{Name: shadowName},
		oldMView.Meta(),
		&ast.CreateTableStmt{},
	)
	require.NoError(t, err)
	shadowInfo.MaterializedViewShadow = &model.MaterializedViewShadowInfo{SourceMViewID: oldMView.Meta().ID}
	dbInfo, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)
	require.NoError(t, dom.DDLExecutor().CreateMaterializedViewShadowTable(tk.Session(), dbInfo.ID, dbInfo.Name, shadowInfo))
	shadowTable, err := dom.InfoSchema().TableByName(context.Background(), dbInfo.Name, shadowName)
	require.NoError(t, err)
	shadowTableID := shadowTable.Meta().ID
	tk.Session().GetSessionVars().User = &auth.UserIdentity{AuthUsername: "test", AuthHostname: "%"}

	err = tk.ExecToErr("insert into `__mv_shadow_cleanup` values (1, 1, 1)")
	require.ErrorContains(t, err, "is not updatable")
	err = tk.ExecToErr("select * from `__mv_shadow_cleanup`")
	require.ErrorContains(t, err, "SELECT command denied")
	err = tk.ExecToErr("update t_shadow_cleanup n join __mv_shadow_cleanup s on n.a = s.a set n.b = s.s")
	require.ErrorContains(t, err, "SELECT command denied")
	err = tk.ExecToErr("delete n from t_shadow_cleanup n join __mv_shadow_cleanup s on n.a = s.a")
	require.ErrorContains(t, err, "SELECT command denied")

	err = tk.ExecToErr("drop table `__mv_shadow_cleanup`")
	require.ErrorContains(t, err, "DROP TABLE on materialized view shadow table")
	stillExists, err := dom.InfoSchema().TableByName(context.Background(), dbInfo.Name, shadowName)
	require.NoError(t, err)
	require.Equal(t, shadowTableID, stillExists.Meta().ID)

	require.NoError(t, dom.DDLExecutor().DropMaterializedViewShadowTable(tk.Session(), dbInfo.Name, shadowName))
	_, err = dom.InfoSchema().TableByName(context.Background(), dbInfo.Name, shadowName)
	require.Error(t, err)
	cleanupJobID := findLatestDDLHistoryJobID(t, tk, model.ActionDropMaterializedViewShadow)
	require.NotZero(t, cleanupJobID)
	tk.MustQuery(fmt.Sprintf(
		"select ((select count(*) from mysql.gc_delete_range where job_id=%d) + (select count(*) from mysql.gc_delete_range_done where job_id=%d)) > 0",
		cleanupJobID, cleanupJobID,
	)).Check(testkit.Rows("1"))
}

func mustGetMaterializedView(t *testing.T, dom *domain.Domain, name string) table.Table {
	t.Helper()
	mv, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr(name))
	require.NoError(t, err)
	require.NotNil(t, mv.Meta().MaterializedView)
	return mv
}

func setRefreshCutoverQueryString(t *testing.T, tk *testkit.TestKit, mvName string) {
	t.Helper()
	sctx := tk.Session()
	original := sctx.Value(sessionctx.QueryString)
	sctx.SetValue(sessionctx.QueryString, fmt.Sprintf("REFRESH MATERIALIZED VIEW %s COMPLETE OUT OF PLACE", mvName))
	t.Cleanup(func() { sctx.SetValue(sessionctx.QueryString, original) })
}

func getLastSuccessReadTSO(t *testing.T, tk *testkit.TestKit, mvID int64) (uint64, bool) {
	t.Helper()
	rows := tk.MustQuery(fmt.Sprintf(
		"select LAST_SUCCESS_READ_TSO is null, LAST_SUCCESS_READ_TSO from mysql.tidb_mview_refresh_info where MVIEW_ID = %d",
		mvID,
	)).Rows()
	require.Len(t, rows, 1)
	isNull := fmt.Sprint(rows[0][0]) == "1"
	if isNull {
		return 0, true
	}
	readTSO, err := strconv.ParseUint(fmt.Sprint(rows[0][1]), 10, 64)
	require.NoError(t, err)
	return readTSO, false
}

func findLatestDDLHistoryJobID(t *testing.T, tk *testkit.TestKit, action model.ActionType) int64 {
	t.Helper()
	rows := tk.MustQuery("select job_id from mysql.tidb_ddl_history order by job_id desc limit 20").Rows()
	for _, row := range rows {
		jobID, err := strconv.ParseInt(fmt.Sprint(row[0]), 10, 64)
		if err != nil {
			continue
		}
		job, err := ddl.GetHistoryJobByID(tk.Session(), jobID)
		if err == nil && job != nil && job.Type == action {
			return jobID
		}
	}
	return 0
}

func TestCreateMaterializedViewRejectNonBaseObject(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int)")
	tk.MustExec("create materialized view log on t (a)")
	tk.MustExec("create view v as select a from t")

	err := tk.ExecToErr("create materialized view mv_v (a, c) as select a, count(1) from v group by a")
	require.ErrorContains(t, err, "is not BASE TABLE")
}

func TestDropTableMaterializedViewConstraints(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_drop_constraints (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t_drop_constraints (a, b)")
	tk.MustExec("create materialized view mv_drop_constraints (a, s, cnt) as select a, sum(b), count(1) from t_drop_constraints group by a")
	err := tk.ExecToErr("drop table mv_drop_constraints")
	require.ErrorContains(t, err, "DROP TABLE on materialized view table")
	err = tk.ExecToErr("drop table `$mlog$t_drop_constraints`")
	require.ErrorContains(t, err, "DROP TABLE on materialized view log table")
	err = tk.ExecToErr("drop table t_drop_constraints")
	require.ErrorContains(t, err, "DROP TABLE on base table with materialized view dependencies")

	err = tk.ExecToErr("truncate table mv_drop_constraints")
	require.ErrorContains(t, err, "TRUNCATE TABLE on materialized view table")
	err = tk.ExecToErr("truncate table `$mlog$t_drop_constraints`")
	require.ErrorContains(t, err, "TRUNCATE TABLE on materialized view log table")
	err = tk.ExecToErr("truncate table t_drop_constraints")
	require.ErrorContains(t, err, "TRUNCATE TABLE on base table with materialized view dependencies")
	tk.MustExec("drop materialized view mv_drop_constraints")
	err = tk.ExecToErr("drop table t_drop_constraints")
	require.ErrorContains(t, err, "DROP TABLE on base table with materialized view log")
	err = tk.ExecToErr("truncate table t_drop_constraints")
	require.ErrorContains(t, err, "TRUNCATE TABLE on base table with materialized view log")
	tk.MustExec("drop materialized view log on t_drop_constraints")
	tk.MustExec("truncate table t_drop_constraints")
	tk.MustExec("drop table t_drop_constraints")
}

func TestMaterializedViewPartitionDDLConstraints(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("create table t_partition_mlog (id bigint not null, v int not null)")
	tk.MustExec("create materialized view log on t_partition_mlog (id, v)")
	err := tk.ExecToErr(`alter table t_partition_mlog
partition by range (id) (
  partition p0 values less than (100),
  partition p1 values less than maxvalue
)`)
	require.ErrorContains(t, err, "ALTER TABLE ... PARTITION BY with materialized view log")

	tk.MustExec(`create table t_partitioned (
  id bigint not null primary key,
  v int not null
)
partition by range (id) (
  partition p0 values less than (100),
  partition p1 values less than maxvalue
)`)
	tk.MustExec("create table t_exchange_base (id bigint not null, v int not null)")
	tk.MustExec("create materialized view log on t_exchange_base (id, v)")
	tk.MustExec("create materialized view mv_exchange (v, cnt) as select v, count(*) from t_exchange_base group by v")
	tk.MustExec("set @@tidb_enable_exchange_partition = 1")
	defer tk.MustExec("set @@tidb_enable_exchange_partition = 0")

	err = tk.ExecToErr("alter table t_partitioned exchange partition p0 with table t_exchange_base")
	require.ErrorContains(t, err, "EXCHANGE PARTITION on non-partitioned table with materialized view dependencies")

	err = tk.ExecToErr("alter table t_partitioned exchange partition p0 with table `$mlog$t_exchange_base`")
	require.ErrorContains(t, err, "EXCHANGE PARTITION on non-partitioned table with materialized view log")

	err = tk.ExecToErr("alter table t_partitioned exchange partition p0 with table mv_exchange")
	require.ErrorContains(t, err, "EXCHANGE PARTITION on non-partitioned table materialized view table")
}

func TestAlterMaterializedViewMetadataDDL(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int not null, b int not null)")
	tk.MustExec("insert into t values (1, 10), (1, 5), (2, 7)")
	tk.MustExec("create materialized view log on t (a, b) purge next date_add(now(), interval 1 hour)")
	tk.MustExec("create materialized view mv (a, s, cnt) refresh fast next date_add(now(), interval 2 hour) as select a, sum(b), count(1) from t group by a")

	getMView := func() (*model.TableInfo, *model.MaterializedViewInfo) {
		is := dom.InfoSchema()
		tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv"))
		require.NoError(t, err)
		require.NotNil(t, tbl.Meta().MaterializedView)
		return tbl.Meta(), tbl.Meta().MaterializedView
	}

	tk.MustExec("alter materialized view mv comment = 'updated comment'")
	mvTable, _ := getMView()
	require.Equal(t, "updated comment", mvTable.Comment)

	tk.MustExec("alter materialized view mv refresh start with date_add(now(), interval 40 minute) next date_add(now(), interval 20 minute)")
	_, mvInfo := getMView()
	require.Equal(t, "FAST", mvInfo.RefreshMethod)
	require.Equal(t, "DATE_ADD(NOW(), INTERVAL 40 MINUTE)", mvInfo.RefreshStartWith)
	require.Equal(t, "DATE_ADD(NOW(), INTERVAL 20 MINUTE)", mvInfo.RefreshNext)
	tk.MustQuery(fmt.Sprintf("select NEXT_REFRESH_UNIX_SECONDS is not null from mysql.tidb_mview_refresh_info where MVIEW_ID = %d", mvTable.ID)).Check(testkit.Rows("1"))

	tk.MustExec("alter materialized view mv attributes='mview_alert_warning=5,mview_alert_overdue=10,mview_alert_refresh_failed=yes'")
	_, mvInfo = getMView()
	require.Equal(t, int64(5), mvInfo.AlertWarningSec)
	require.Equal(t, int64(10), mvInfo.AlertOverdueSec)
	require.True(t, mvInfo.AlertRefreshFailed)

	err := tk.ExecToErr("alter materialized view mv attributes='mview_alert_warning=20,mview_alert_overdue=10'")
	require.ErrorContains(t, err, "must be less than or equal")

	tk.MustExec("alter materialized view mv refresh")
	_, mvInfo = getMView()
	require.Empty(t, mvInfo.RefreshStartWith)
	require.Empty(t, mvInfo.RefreshNext)
	tk.MustQuery(fmt.Sprintf("select NEXT_REFRESH_UNIX_SECONDS is null from mysql.tidb_mview_refresh_info where MVIEW_ID = %d", mvTable.ID)).Check(testkit.Rows("1"))
}

func TestAlterMaterializedViewAttributesUpdatesAlertThresholds(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_mv_attr (a int not null, b int not null)")
	tk.MustExec("create materialized view log on t_mv_attr (a, b)")
	for _, tt := range []struct {
		attributes string
		errPart    string
	}{
		{"unknown=1", "unsupported ATTRIBUTES key"},
		{"mview_alert_warning=-1", "must be non-negative integer seconds"},
		{"mview_alert_refresh_failed=maybe", "must be yes or no"},
		{"mview_alert_warning=600,mview_alert_overdue=300", "must be less than or equal"},
	} {
		err := tk.ExecToErr(fmt.Sprintf("create materialized view mv_attr_invalid (a, cnt) attributes='%s' as select a, count(1) from t_mv_attr group by a", tt.attributes))
		require.ErrorContains(t, err, tt.errPart, tt.attributes)
	}
	tk.MustExec("create materialized view mv_attr_zero (a, cnt) attributes='mview_alert_warning=0,mview_alert_overdue=0' as select a, count(1) from t_mv_attr group by a")
	zeroTable, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_attr_zero"))
	require.NoError(t, err)
	require.Zero(t, zeroTable.Meta().MaterializedView.AlertWarningSec)
	require.Zero(t, zeroTable.Meta().MaterializedView.AlertOverdueSec)
	require.False(t, zeroTable.Meta().MaterializedView.AlertRefreshFailed)

	tk.MustExec("create materialized view mv_attr (a, s, cnt) refresh fast next date_add(now(), interval 2 hour) attributes='mview_alert_warning=300,mview_alert_overdue=600,mview_alert_refresh_failed=no' as select a, sum(b), count(1) from t_mv_attr group by a")

	getMViewInfo := func() *model.MaterializedViewInfo {
		tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("mv_attr"))
		require.NoError(t, err)
		require.NotNil(t, tbl.Meta().MaterializedView)
		return tbl.Meta().MaterializedView
	}

	mvInfo := getMViewInfo()
	require.Equal(t, int64(300), mvInfo.AlertWarningSec)
	require.Equal(t, int64(600), mvInfo.AlertOverdueSec)
	require.False(t, mvInfo.AlertRefreshFailed)
	require.Equal(t, "DATE_ADD(NOW(), INTERVAL 2 HOUR)", mvInfo.RefreshNext)

	tk.MustExec("alter materialized view mv_attr attributes='mview_alert_warning=5,mview_alert_overdue=5,mview_alert_refresh_failed=yes'")
	mvInfo = getMViewInfo()
	require.Equal(t, int64(5), mvInfo.AlertWarningSec)
	require.Equal(t, int64(5), mvInfo.AlertOverdueSec)
	require.True(t, mvInfo.AlertRefreshFailed)
	require.Equal(t, "DATE_ADD(NOW(), INTERVAL 2 HOUR)", mvInfo.RefreshNext)

	tk.MustExec("alter materialized view mv_attr refresh next date_add(now(), interval 25 minute)")
	tk.MustExec("alter materialized view mv_attr attributes='mview_alert_warning=10,mview_alert_overdue=20,mview_alert_refresh_failed=no'")
	mvInfo = getMViewInfo()
	require.Equal(t, int64(10), mvInfo.AlertWarningSec)
	require.Equal(t, int64(20), mvInfo.AlertOverdueSec)
	require.False(t, mvInfo.AlertRefreshFailed)
	require.Equal(t, "DATE_ADD(NOW(), INTERVAL 25 MINUTE)", mvInfo.RefreshNext)

	err = tk.ExecToErr("alter materialized view mv_attr attributes='unknown=1'")
	require.ErrorContains(t, err, "unsupported ATTRIBUTES key")
	err = tk.ExecToErr("alter materialized view mv_attr attributes='mview_alert_refresh_failed=maybe'")
	require.ErrorContains(t, err, "must be yes or no")
	err = tk.ExecToErr("alter materialized view mv_attr attributes='mview_alert_warning=20,mview_alert_overdue=10'")
	require.ErrorContains(t, err, "must be less than or equal")
}

func TestMaterializedViewRelatedTablesDDLRejected(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := newMViewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_ddl_mv (a int not null, b int)")
	tk.MustExec("create materialized view log on t_ddl_mv (a, b)")

	err := tk.ExecToErr("drop table t_ddl_mv")
	require.ErrorContains(t, err, "DROP TABLE on base table with materialized view log")
	err = tk.ExecToErr("rename table t_ddl_mv to t_ddl_mv2")
	require.ErrorContains(t, err, "RENAME TABLE on base table with materialized view log")
	err = tk.ExecToErr("drop table `$mlog$t_ddl_mv`")
	require.ErrorContains(t, err, "DROP TABLE on materialized view log table")
	err = tk.ExecToErr("rename table `$mlog$t_ddl_mv` to `$mlog$t_ddl_mv2`")
	require.ErrorContains(t, err, "RENAME TABLE on materialized view log table")

	tk.MustExec("create materialized view mv_ddl_mv (a, cnt) as select a, count(1) from t_ddl_mv group by a")
	tk.MustExec("alter table t_ddl_mv add column c int")
	err = tk.ExecToErr("alter table t_ddl_mv modify column a bigint")
	require.ErrorContains(t, err, "does not support changing charset/collation/nullability of group keys")
	err = tk.ExecToErr("drop table t_ddl_mv")
	require.ErrorContains(t, err, "DROP TABLE on base table with materialized view dependencies")
	err = tk.ExecToErr("rename table t_ddl_mv to t_ddl_mv2")
	require.ErrorContains(t, err, "RENAME TABLE on base table with materialized view dependencies")
	err = tk.ExecToErr("alter table mv_ddl_mv add column x int")
	require.ErrorContains(t, err, "ALTER TABLE on materialized view table")
	err = tk.ExecToErr("rename table mv_ddl_mv to mv_ddl_mv2")
	require.ErrorContains(t, err, "RENAME TABLE on materialized view table")
	err = tk.ExecToErr("alter table `$mlog$t_ddl_mv` add index idx_mlog_b(b)")
	require.ErrorContains(t, err, "ALTER TABLE on materialized view log table")
	err = tk.ExecToErr("alter table `$mlog$t_ddl_mv` add column c int")
	require.ErrorContains(t, err, "ALTER TABLE on materialized view log table")
	err = tk.ExecToErr("create index idx_mlog_b_create on `$mlog$t_ddl_mv`(b)")
	require.ErrorContains(t, err, "CREATE INDEX on materialized view log table")
}
