// Copyright 2023 PingCAP, Inc.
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

package querywatch_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	mysql "github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/stretchr/testify/require"
)

func TestQueryWatch(t *testing.T) {
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/resourcegroup/runaway/FastRunawayGC", `return(1)`))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/resourcegroup/runaway/FastRunawayGC"))
	}()
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	if vardef.SchemaCacheSize.Load() != 0 {
		t.Skip("skip this test because the schema cache is enabled")
	}
	tk.MustExec("use test")
	tk.MustExec("create table t1(a int)")
	tk.MustExec("insert into t1 values(1)")
	tk.MustExec("create table t2(a int)")
	tk.MustExec("insert into t2 values(1)")
	tk.MustExec("create table t3(a int)")
	tk.MustExec("insert into t3 values(1)")

	err := tk.QueryToErr("query watch add sql text exact to 'select * from test.t1'")
	require.ErrorContains(t, err, "must set runaway config for resource group `default`")
	err = tk.QueryToErr("query watch add resource group rg2 action DRYRUN sql text exact to 'select * from test.t1'")
	require.ErrorContains(t, err, "the group rg2 does not exist")

	tk.MustExec("alter resource group default QUERY_LIMIT=(EXEC_ELAPSED='50ms' ACTION=DRYRUN)")
	tk.MustQuery("query watch add sql text exact to 'select * from test.t1'").Check(testkit.Rows("1"))
	tk.MustQuery("QUERY WATCH ADD ACTION COOLDOWN SQL TEXT EXACT TO 'select * from test.t2'").Check(testkit.Rows("2"))
	tryInterval := time.Millisecond * 200
	maxWaitDuration := time.Second * 5
	tk.EventuallyMustQueryAndCheck("select SQL_NO_CACHE resource_group_name, watch_text, action, watch from mysql.tidb_runaway_watch", nil,
		testkit.Rows("default select * from test.t1 1 1", "default select * from test.t2 2 1"), maxWaitDuration, tryInterval)

	tk.MustExec("create resource group rg1 RU_PER_SEC=1000 QUERY_LIMIT=(EXEC_ELAPSED='50ms' ACTION=KILL)")
	tk.MustExec("create resource group rg2 RU_PER_SEC=1000 QUERY_LIMIT=(EXEC_ELAPSED='50ms' ACTION=KILL)")

	tk.MustQuery("query watch add resource group rg1 sql text exact to 'select * from test.t1'").Check(testkit.Rows("3"))
	tk.MustQuery("query watch add resource group rg1 sql text similar to 'select * from test.t2'").Check(testkit.Rows("4"))
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnPrivilege)
	tk.MustQueryWithContext(ctx, "query watch add resource group rg1 action DRYRUN sql text plan to 'select * from test.t3'").Check(testkit.Rows("5"))

	tk.MustQuery("query watch add action KILL SQL DIGEST '4ea0618129ffc6a7effbc0eff4bbcb41a7f5d4c53a6fa0b2e9be81c7010915b0'").Check(testkit.Rows("6"))
	tk.MustQuery("query watch add action KILL PLAN DIGEST 'd08bc323a934c39dc41948b0a073725be3398479b6fa4f6dd1db2a9b115f7f57'").Check(testkit.Rows("7"))

	tk.EventuallyMustQueryAndCheck("select SQL_NO_CACHE resource_group_name, watch_text, action, watch from mysql.tidb_runaway_watch order by id", nil,
		testkit.Rows("default select * from test.t1 1 1",
			"default select * from test.t2 2 1",
			"rg1 select * from test.t1 3 1",
			"rg1 02576c15e1f35a8aa3eb7e3b1f977c9f9f9921a22421b3e9f42bad5ab632b4f6 3 2",
			"rg1 d08bc323a934c39dc41948b0a073725be3398479b6fa4f6dd1db2a9b115f7f57 1 3",
			"default 4ea0618129ffc6a7effbc0eff4bbcb41a7f5d4c53a6fa0b2e9be81c7010915b0 3 2",
			"default d08bc323a934c39dc41948b0a073725be3398479b6fa4f6dd1db2a9b115f7f57 3 3",
		), maxWaitDuration, tryInterval)
	tk.MustQuery("query watch add action COOLDOWN sql text similar to 'select * from test.t1'").Check(testkit.Rows("8"))
	tk.MustQueryWithContext(ctx, "query watch add resource group rg2 action KILL sql text plan to 'select * from test.t3'").Check(testkit.Rows("9"))

	tk.EventuallyMustQueryAndCheck("select SQL_NO_CACHE resource_group_name, watch_text, action, watch from mysql.tidb_runaway_watch order by id", nil,
		testkit.Rows("default select * from test.t1 1 1",
			"default select * from test.t2 2 1",
			"rg1 select * from test.t1 3 1",
			"rg1 02576c15e1f35a8aa3eb7e3b1f977c9f9f9921a22421b3e9f42bad5ab632b4f6 3 2",
			"rg1 d08bc323a934c39dc41948b0a073725be3398479b6fa4f6dd1db2a9b115f7f57 1 3",
			"default d08bc323a934c39dc41948b0a073725be3398479b6fa4f6dd1db2a9b115f7f57 3 3",
			"default 4ea0618129ffc6a7effbc0eff4bbcb41a7f5d4c53a6fa0b2e9be81c7010915b0 2 2",
			"rg2 d08bc323a934c39dc41948b0a073725be3398479b6fa4f6dd1db2a9b115f7f57 3 3",
		), maxWaitDuration, tryInterval)

	tk.EventuallyMustQueryAndCheck("select SQL_NO_CACHE resource_group_name, watch_text, action, watch from information_schema.runaway_watches order by id", nil,
		testkit.Rows("default select * from test.t1 DryRun Exact",
			"default select * from test.t2 CoolDown Exact",
			"rg1 select * from test.t1 Kill Exact",
			"rg1 02576c15e1f35a8aa3eb7e3b1f977c9f9f9921a22421b3e9f42bad5ab632b4f6 Kill Similar",
			"rg1 d08bc323a934c39dc41948b0a073725be3398479b6fa4f6dd1db2a9b115f7f57 DryRun Plan",
			"default d08bc323a934c39dc41948b0a073725be3398479b6fa4f6dd1db2a9b115f7f57 Kill Plan",
			"default 4ea0618129ffc6a7effbc0eff4bbcb41a7f5d4c53a6fa0b2e9be81c7010915b0 CoolDown Similar",
			"rg2 d08bc323a934c39dc41948b0a073725be3398479b6fa4f6dd1db2a9b115f7f57 Kill Plan",
		), maxWaitDuration, tryInterval)

	rs, err := tk.Exec("select SQL_NO_CACHE start_time from mysql.tidb_runaway_watch where resource_group_name = 'rg2'")
	require.NoError(t, err)
	require.NotNil(t, rs)
	// check start_time in `mysql.tidb_runaway_watch` and `information_schema.runaway_watches`
	tk.EventuallyMustQueryAndCheck("select SQL_NO_CACHE DATE_FORMAT(start_time, '%Y-%m-%d %H:%i:%s') as start_time from mysql.tidb_runaway_watch where resource_group_name = 'rg2'", nil,
		tk.MustQuery("select SQL_NO_CACHE start_time from information_schema.runaway_watches where resource_group_name = 'rg2'").Rows(), maxWaitDuration, tryInterval)

	// avoid the default resource group to be recorded.
	tk.MustExec("alter resource group default QUERY_LIMIT=(EXEC_ELAPSED='1000ms' ACTION=DRYRUN)")

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/store/copr/sleepCoprRequest", fmt.Sprintf("return(%d)", 60)))
	err = tk.QueryToErr("select /*+ resource_group(rg1) */ * from t3")
	require.ErrorContains(t, err, "[executor:8253]Query execution was interrupted, identified as runaway query")
	tk.EventuallyMustQueryAndCheck("select SQL_NO_CACHE resource_group_name, sample_sql, match_type from mysql.tidb_runaway_queries", nil,
		testkit.Rows(
			"rg1 select /*+ resource_group(rg1) */ * from t3 watch",
			"rg1 select /*+ resource_group(rg1) */ * from t3 identify",
		), maxWaitDuration, tryInterval)
	require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/store/copr/sleepCoprRequest"))

	tk.MustExec("alter resource group default QUERY_LIMIT=(EXEC_ELAPSED='50ms' ACTION=DRYRUN)")
	tk.MustGetErrCode("select * from t3", mysql.ErrResourceGroupQueryRunawayQuarantine)
	tk.MustQuery("select * from t2").Check(testkit.Rows("1"))
	tk.MustQuery("select /*+ resource_group(rg1) */ * from t1").Check(testkit.Rows("1"))
	tk.MustExec("SET RESOURCE GROUP rg1")
	// hit and schema will affect sql digest
	tk.MustGetErrCode("select * from test.t2", mysql.ErrResourceGroupQueryRunawayQuarantine)
	tk.MustGetErrCode("select /*+ resource_group(rg2) */ * from t3", mysql.ErrResourceGroupQueryRunawayQuarantine)

	tk.MustExec("alter resource group rg1 RU_PER_SEC=1000 QUERY_LIMIT=()")
	tk.EventuallyMustQueryAndCheck("select SQL_NO_CACHE resource_group_name, watch_text, action, watch from information_schema.runaway_watches order by id", nil,
		testkit.Rows("default select * from test.t1 DryRun Exact",
			"default select * from test.t2 CoolDown Exact",
			"rg1 select * from test.t1 Kill Exact",
			"rg1 02576c15e1f35a8aa3eb7e3b1f977c9f9f9921a22421b3e9f42bad5ab632b4f6 Kill Similar",
			"rg1 d08bc323a934c39dc41948b0a073725be3398479b6fa4f6dd1db2a9b115f7f57 DryRun Plan",
			"default d08bc323a934c39dc41948b0a073725be3398479b6fa4f6dd1db2a9b115f7f57 Kill Plan",
			"default 4ea0618129ffc6a7effbc0eff4bbcb41a7f5d4c53a6fa0b2e9be81c7010915b0 CoolDown Similar",
			"rg2 d08bc323a934c39dc41948b0a073725be3398479b6fa4f6dd1db2a9b115f7f57 Kill Plan",
		), maxWaitDuration, tryInterval)

	tk.MustExec("alter resource group rg1 RU_PER_SEC=1000 QUERY_LIMIT=(EXEC_ELAPSED='50ms' ACTION=KILL)")
	tk.EventuallyMustQueryAndCheck("select SQL_NO_CACHE resource_group_name, watch_text, action, watch from information_schema.runaway_watches order by id", nil,
		testkit.Rows("default select * from test.t1 DryRun Exact",
			"default select * from test.t2 CoolDown Exact",
			"rg1 select * from test.t1 Kill Exact",
			"rg1 02576c15e1f35a8aa3eb7e3b1f977c9f9f9921a22421b3e9f42bad5ab632b4f6 Kill Similar",
			"rg1 d08bc323a934c39dc41948b0a073725be3398479b6fa4f6dd1db2a9b115f7f57 DryRun Plan",
			"default d08bc323a934c39dc41948b0a073725be3398479b6fa4f6dd1db2a9b115f7f57 Kill Plan",
			"default 4ea0618129ffc6a7effbc0eff4bbcb41a7f5d4c53a6fa0b2e9be81c7010915b0 CoolDown Similar",
			"rg2 d08bc323a934c39dc41948b0a073725be3398479b6fa4f6dd1db2a9b115f7f57 Kill Plan",
		), maxWaitDuration, tryInterval)

	r := tk.MustQuery("select * from information_schema.runaway_watches where resource_group_name = 'rg1'")
	require.Equal(t, 3, len(r.Rows()))
	// test remove by resource group
	rs, err = tk.Exec("query watch remove resource group rg1")
	require.NoError(t, err)
	require.Nil(t, rs)
	r = tk.MustQuery("select * from information_schema.runaway_watches where resource_group_name = 'rg1'")
	require.Equal(t, 0, len(r.Rows()))
	// test user variable
	r = tk.MustQuery("select * from information_schema.runaway_watches where resource_group_name = 'rg2'")
	require.Equal(t, 1, len(r.Rows()))
	rs, err = tk.Exec("SET @rg=rg2")
	require.NoError(t, err)
	require.Nil(t, rs)
	rs, err = tk.Exec("query watch remove resource group @rg")
	require.NoError(t, err)
	require.Nil(t, rs)
	r = tk.MustQuery("select * from information_schema.runaway_watches where resource_group_name = 'rg2'")
	require.Equal(t, 0, len(r.Rows()))
	// test remove by id
	rs, err = tk.Exec("query watch remove 1")
	require.NoError(t, err)
	require.Nil(t, rs)
	var lastObservedErr any
	require.Eventuallyf(t, func() bool {
		err := tk.ExecToErr("select * from test.t1")
		if err == nil {
			lastObservedErr = nil
			return false
		}
		originErr := errors.Cause(err)
		tErr, ok := originErr.(*terror.Error)
		if !ok {
			lastObservedErr = originErr
			return false
		}
		sqlErr := terror.ToSQLError(tErr)
		if int(sqlErr.Code) != mysql.ErrResourceGroupQueryRunawayQuarantine {
			lastObservedErr = sqlErr
			return false
		}
		return true
	}, 10*time.Second, tryInterval, "expected quarantine error (%d), last observed: %v", mysql.ErrResourceGroupQueryRunawayQuarantine, lastObservedErr)
}

func TestQueryWatchIssue56897(t *testing.T) {
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/resourcegroup/runaway/FastRunawayGC", `return(1)`))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/resourcegroup/runaway/FastRunawayGC"))
	}()
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustQuery("QUERY WATCH ADD ACTION KILL SQL TEXT SIMILAR TO 'use test';").Check((testkit.Rows("1")))
	time.Sleep(1 * time.Second)
	_, err := tk.Exec("use test")
	require.Nil(t, err)
	_, err = tk.Exec("use mysql")
	require.Nil(t, err)
}

func TestAutocommitWriteRunaway(t *testing.T) {
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/resourcegroup/runaway/FastRunawayGC", "return(1)")
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table watched (id int)")
	require.ErrorContains(t, tk.QueryToErr("query watch add action kill sql text plan to 'insert into test.watched values (1)'"), "no plan digest")
	tk.MustExec("insert into watched values (10),(11),(20)")
	exactStatements := []string{
		"insert into watched values (6)",
		"replace into watched values (6)",
		"update watched set id = 12 where id = 11",
		"delete from watched where id >= 10 order by id limit 1",
	}
	for _, sql := range exactStatements {
		tk.MustQuery("query watch add action kill sql text exact to '" + sql + "'")
	}
	tk.EventuallyMustQueryAndCheck("select count(*) from information_schema.runaway_watches where watch = 'Exact'", nil, testkit.Rows("4"), 10*time.Second, 100*time.Millisecond)
	for _, sql := range exactStatements {
		tk.MustGetErrCode(sql, mysql.ErrResourceGroupQueryRunawayQuarantine)
	}
	tk.MustExec("delete from watched where id >= 20 order by id limit 1")
	tk.MustQuery("select id from watched order by id").Check(testkit.Rows("10", "11"))
	tk.MustExec("delete from watched where id >= 10 order by id limit 2")
	tk.MustQuery("select count(*) from watched").Check(testkit.Rows("0"))
	tk.MustExec("replace into watched values (7)")
	tk.MustQuery("query watch add action kill sql text exact to 'delete from watched where id = ? limit 1'")
	tk.EventuallyMustQueryAndCheck("select count(*) from information_schema.runaway_watches where watch = 'Exact'", nil, testkit.Rows("5"), 10*time.Second, 100*time.Millisecond)
	tk.MustExec("prepare del from 'delete from watched where id = ? limit 1'")
	tk.MustExec("set @id=7")
	tk.MustGetErrCode("execute del using @id", mysql.ErrResourceGroupQueryRunawayQuarantine)
	tk.MustQuery("query watch add action kill sql text similar to 'insert into watched values (1)'")
	tk.EventuallyMustQueryAndCheck("select count(*) from information_schema.runaway_watches where watch = 'Similar'", nil, testkit.Rows("1"), 10*time.Second, 100*time.Millisecond)
	tk.MustGetErrCode("insert into watched values (2)", mysql.ErrResourceGroupQueryRunawayQuarantine)
	tk.MustExec("set tidb_batch_commit=on")
	tk.MustGetErrCode("insert into watched values (8)", mysql.ErrResourceGroupQueryRunawayQuarantine)
	tk.MustExec("set tidb_batch_commit=off")
	tk.MustExec("prepare w from 'insert into watched values (?)'")
	tk.MustExec("set @id=3")
	tk.MustGetErrCode("execute w using @id", mysql.ErrResourceGroupQueryRunawayQuarantine)
	tk.MustExec("begin")
	tk.MustExec("insert into watched values (4)")
	tk.MustExec("commit")
	tk.MustExec("set autocommit=0")
	tk.MustExec("insert into watched values (5)")
	tk.MustExec("commit")
	tk.MustQuery("select id from watched order by id").Check(testkit.Rows("4", "5", "7"))
	tk.MustExec("set autocommit=1")
	tk.MustQuery("query watch add action dryrun sql text plan to 'select * from watched'")
	if kerneltype.IsClassic() {
		t.Run("processed keys across readers", func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table src (id int primary key)")
			tk.MustExec("create table dst (id int)")
			tk.MustExec("insert into src with recursive s(n) as (select 1 union all select n+1 from s where n < 60) select n from s")
			tk.MustExec("create resource group runaway_keys_rg ru_per_sec=10000 query_limit=(processed_keys=100 action=kill)")
			tk.MustExec("set resource group runaway_keys_rg")
			tk.MustExec("set @saved_collect = @@tidb_enable_collect_execution_info")
			defer tk.MustExec("set @@tidb_enable_collect_execution_info = @saved_collect")
			for _, mode := range []string{"on", "off"} {
				tk.MustExec("set @@tidb_enable_collect_execution_info = " + mode)
				tk.MustExec("insert into dst select id from src")
				tk.MustGetErrCode("insert into dst select id from src union all select id from src", mysql.ErrResourceGroupQueryRunawayInterrupted)
			}
			tk.MustExec("set resource group default")
			tk.MustQuery("select count(*) from dst").Check(testkit.Rows("120"))
		})

		t.Run("processed keys during optimization", func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table scalar_src (id int primary key)")
			tk.MustExec("create table scalar_dst (v int)")
			tk.MustExec("insert into scalar_src with recursive s(n) as (select 1 union all select n+1 from s where n < 120) select n from s")
			tk.MustExec("create resource group scalar_rg ru_per_sec=10000 query_limit=(processed_keys=100 action=kill)")
			tk.MustExec("set resource group scalar_rg")
			tk.MustExec("set @saved_collect = @@tidb_enable_collect_execution_info")
			defer tk.MustExec("set @@tidb_enable_collect_execution_info = @saved_collect")
			for _, mode := range []string{"on", "off"} {
				tk.MustExec("set @@tidb_enable_collect_execution_info = " + mode)
				// Ordinary reads and explicit transactions retain the legacy
				// behavior. Only buffered writes count scans with collection off.
				if mode == "off" {
					tk.MustQuery("select sum(id) from scalar_src").Check(testkit.Rows("7260"))
					tk.MustExec("begin")
					tk.MustExec("insert into scalar_dst select id from scalar_src")
					tk.MustExec("rollback")
				} else {
					require.ErrorContains(t, tk.QueryToErr("select sum(id) from scalar_src"), "ProcessedKeys = 120(100)")
				}
				tk.MustGetErrCode("insert into scalar_dst values ((select sum(id) from scalar_src))", mysql.ErrResourceGroupQueryRunawayInterrupted)
				// Combine 60 keys from optimization and 60 from execution.
				tk.MustGetErrCode("insert into scalar_dst select (select sum(id) from scalar_src where id <= 60) from scalar_src where id > 60", mysql.ErrResourceGroupQueryRunawayInterrupted)
				tk.MustQuery("select * from scalar_dst").Check(testkit.Rows())
				// A scan of 60 keys is below the limit and must only be counted once.
				tk.MustExec("insert into scalar_dst values ((select sum(id) from scalar_src where id <= 60))")
				tk.MustQuery("select * from scalar_dst").Check(testkit.Rows("1830"))
				tk.MustExec("truncate table scalar_dst")
			}
		})

		t.Run("multi-table delete with batch delete enabled", func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("create table a (id int primary key, v varbinary(1000), index(v))")
			tk.MustExec("create table b like a")
			tk.MustExec("insert into a with recursive s(n) as (select 1 union all select n+1 from s where n < 20) select n, repeat('x', 980) from s")
			tk.MustExec("insert into b select * from a")
			tk.MustExec("create resource group delete_rg ru_per_sec=10000 query_limit=(ru=20 action=kill)")
			tk.MustExec("set @saved_batch = @@global.tidb_enable_batch_dml")
			tk.MustExec("set global tidb_enable_batch_dml=on")
			defer tk.MustExec("set global tidb_enable_batch_dml = @saved_batch")
			tk.MustExec("set tidb_batch_delete=on, tidb_dml_batch_size=5")
			tk.MustExec("set resource group delete_rg")
			err := tk.ExecToErr("delete a, b from a join b on a.id = b.id")
			require.ErrorContains(t, err, "estimated commit WRU")
			tk.MustExec("set resource group default")
			tk.MustQuery("select (select count(*) from a), (select count(*) from b)").Check(testkit.Rows("20 20"))
		})

		tk.MustExec("create resource group runaway_bulk_rg ru_per_sec=10000 query_limit=(ru=10 action=kill)")
		tk.MustExec("create table bulk_watched (id int primary key, v blob)")
		tk.MustExec("set resource group runaway_bulk_rg")
		tk.MustExec("set tidb_batch_commit=on")
		tk.MustGetErrCode("insert into bulk_watched values (1, repeat('a', 60000))", mysql.ErrResourceGroupQueryRunawayInterrupted)
		tk.MustExec("insert into bulk_watched values (2, 'a')")
		tk.MustExec("set tidb_batch_commit=off")
		tk.MustExec("create resource group runaway_switch_rg ru_per_sec=10000 query_limit=(ru=10 action=switch_group(default))")
		tk.MustExec("set resource group runaway_switch_rg")
		sql := "update bulk_watched set v=repeat('private', 8000) where id=2"
		tk.MustExec(sql)
		normalized, _ := parser.NormalizeDigest(sql)
		tk.EventuallyMustQueryAndCheck("select match_type, action, sample_sql from mysql.tidb_runaway_queries where resource_group_name='runaway_switch_rg'", nil,
			testkit.RowsWithSep("|", "identify|switchgroup(default)|"+normalized), 10*time.Second, 100*time.Millisecond)
		tk.MustExec("set resource group runaway_bulk_rg")
		tk.MustExec("set tidb_dml_type='bulk'")
		tk.MustExec("set tidb_constraint_check_in_place=on")
		tk.MustGetErrCode("insert into bulk_watched values (3, repeat('a', 60000))", mysql.ErrResourceGroupQueryRunawayInterrupted)
		tk.MustQuery("select id from bulk_watched").Check(testkit.Rows("2"))
	}
}

func TestQueryWatchTextFromViewAndVirtualColumn(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table b(x varchar(10))")
	tk.MustExec("insert into b values('')")
	tk.MustExec("create view v as select x from b")
	tk.MustExec("create table g(id int primary key, a int, c varchar(20) as (concat('select ', a)) virtual)")
	tk.MustExec("insert into g(id, a) values(1, 7)")
	tk.MustExec("alter resource group default QUERY_LIMIT=(EXEC_ELAPSED='50ms' ACTION=DRYRUN)")

	// The watch text is a standalone expression, rewritten without a statement.
	// The view in the first subquery must not make the second subquery read the
	// virtual generated column as NULL.
	tk.MustQuery("query watch add sql text exact to concat((select x from test.v limit 1), (select c from test.g limit 1))").Check(testkit.Rows("1"))
	tk.MustQuery("select watch_text from mysql.tidb_runaway_watch").Check(testkit.Rows("select 7"))
}
