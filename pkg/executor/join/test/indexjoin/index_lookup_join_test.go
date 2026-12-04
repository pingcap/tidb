// Copyright 2018 PingCAP, Inc.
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

package indexjoin_test

import (
	"context"
	"fmt"
	"math/rand"
	"runtime"
	"strings"
	"testing"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/stretchr/testify/require"
)

func TestIndexLookupJoinHang(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table idxJoinOuter (a int unsigned)")
	tk.MustExec("create table idxJoinInner (a int unsigned unique)")
	tk.MustExec("insert idxJoinOuter values (1), (1), (1), (1), (1)")
	tk.MustExec("insert idxJoinInner values (1)")
	tk.Session().GetSessionVars().IndexJoinBatchSize = 1
	tk.Session().GetSessionVars().SetIndexLookupJoinConcurrency(1)

	rs, err := tk.Exec("select /*+ INL_JOIN(i)*/ * from idxJoinOuter o left join idxJoinInner i on o.a = i.a where o.a in (1, 2) and (i.a - 3) > 0")
	require.NoError(t, err)
	req := rs.NewChunk(nil)
	for range 5 {
		// FIXME: cannot check err, since err exists,  Panic: [tikv:1690]BIGINT UNSIGNED value is out of range in '(Column#0 - 3)'
		_ = rs.Next(context.Background(), req)
	}
	err = rs.Close()
	require.NoError(t, err)

	rs, err = tk.Exec("select /*+ INL_HASH_JOIN(i)*/ * from idxJoinOuter o left join idxJoinInner i on o.a = i.a where o.a in (1, 2) and (i.a - 3) > 0")
	require.NoError(t, err)
	req = rs.NewChunk(nil)
	for range 5 {
		// to fix: cannot check err, since err exists,  Panic: [tikv:1690]BIGINT UNSIGNED value is out of range in '(Column#0 - 3)'
		_ = rs.Next(context.Background(), req)
	}
	err = rs.Close()
	require.NoError(t, err)

	rs, err = tk.Exec("select /*+ INL_MERGE_JOIN(i)*/ * from idxJoinOuter o left join idxJoinInner i on o.a = i.a where o.a in (1, 2) and (i.a - 3) > 0")
	require.NoError(t, err)
	req = rs.NewChunk(nil)
	for range 5 {
		// to fix: cannot check err, since err exists,  Panic: [tikv:1690]BIGINT UNSIGNED value is out of range in '(Column#0 - 3)'
		_ = rs.Next(context.Background(), req)
	}
	err = rs.Close()
	require.NoError(t, err)
}

func TestIndexJoinNullEQ(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1, t2")
	tk.MustExec("create table t1(a int, b int, index(a))")
	tk.MustExec("create table t2(a int, b int, index(a))")
	tk.MustExec("insert into t1 values (1, 10), (null, 11), (2, 12)")
	tk.MustExec("insert into t2 values (1, 20), (null, 21), (null, 22), (3, 23)")

	sql := "select /*+ INL_JOIN(t2) */ t1.a, t1.b, t2.b from t1 join t2 on t1.a <=> t2.a"
	tk.MustHavePlan(sql, "IndexJoin")
	tk.MustQuery(sql).Sort().Check(testkit.Rows(
		"1 10 20",
		"<nil> 11 21",
		"<nil> 11 22",
	))

	sql = "select /*+ INL_HASH_JOIN(t2) */ t1.a, t1.b, t2.b from t1 join t2 on t1.a <=> t2.a"
	tk.MustHavePlan(sql, "IndexHashJoin")
	tk.MustQuery(sql).Sort().Check(testkit.Rows(
		"1 10 20",
		"<nil> 11 21",
		"<nil> 11 22",
	))
}

func TestIndexJoinNullEQMultiKey(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1, t2")
	tk.MustExec("create table t1(a int, b int, index(a, b))")
	tk.MustExec("create table t2(a int, b int, index(a, b))")
	tk.MustExec("insert into t1 values (null, null), (null, 1), (null, 2), (1, 1), (1, 2), (2, null)")
	tk.MustExec("insert into t2 values (null, null), (null, 1), (null, 2), (null, 3), (1, 1), (1, 2), (2, null), (2, 1)")

	sql := "select /*+ INL_JOIN(t2) */ t1.a, t1.b, t2.b from t1 join t2 on t1.a <=> t2.a and t1.b = t2.b"
	tk.MustHavePlan(sql, "IndexJoin")
	tk.MustQuery(sql).Sort().Check(testkit.Rows(
		"1 1 1",
		"1 2 2",
		"<nil> 1 1",
		"<nil> 2 2",
	))

	sql = "select /*+ INL_HASH_JOIN(t2) */ t1.a, t1.b, t2.b from t1 join t2 on t1.a <=> t2.a and t1.b <=> t2.b"
	tk.MustHavePlan(sql, "IndexHashJoin")
	tk.MustQuery(sql).Sort().Check(testkit.Rows(
		"1 1 1",
		"1 2 2",
		"2 <nil> <nil>",
		"<nil> 1 1",
		"<nil> 2 2",
		"<nil> <nil> <nil>",
	))
}

func TestIndexJoinNullEQUniqueKey(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1, t2")
	tk.MustExec("create table t1(a int, b int, index(a))")
	tk.MustExec("create table t2(a int, b int, unique key uk_a(a))")
	tk.MustExec("insert into t1 values (1, 10), (null, 11), (2, 12)")
	tk.MustExec("insert into t2 values (1, 20), (null, 21), (null, 22), (3, 23)")

	sql := "select /*+ INL_JOIN(t2) */ t1.a, t1.b, t2.b from t1 join t2 on t1.a <=> t2.a"
	tk.MustHavePlan(sql, "IndexJoin")
	tk.MustQuery(sql).Sort().Check(testkit.Rows(
		"1 10 20",
		"<nil> 11 21",
		"<nil> 11 22",
	))

	sql = "select /*+ INL_HASH_JOIN(t2) */ t1.a, t1.b, t2.b from t1 join t2 on t1.a <=> t2.a"
	tk.MustHavePlan(sql, "IndexHashJoin")
	tk.MustQuery(sql).Sort().Check(testkit.Rows(
		"1 10 20",
		"<nil> 11 21",
		"<nil> 11 22",
	))
}

func TestIndexJoinNullEQOuterJoin(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1, t2")
	tk.MustExec("create table t1(a int, b int, index(a))")
	tk.MustExec("create table t2(a int, b int, index(a))")
	tk.MustExec("insert into t1 values (null, 10), (1, 11), (2, 12)")
	tk.MustExec("insert into t2 values (null, 20), (null, 21), (1, 22), (3, 23)")

	sql := "select /*+ INL_JOIN(t2) */ t1.a, t1.b, t2.b from t1 left join t2 on t1.a <=> t2.a"
	tk.MustHavePlan(sql, "IndexJoin")
	tk.MustQuery(sql).Sort().Check(testkit.Rows(
		"1 11 22",
		"2 12 <nil>",
		"<nil> 10 20",
		"<nil> 10 21",
	))

	sql = "select /*+ INL_HASH_JOIN(t2) */ t1.a, t1.b, t2.b from t1 left join t2 on t1.a <=> t2.a"
	tk.MustHavePlan(sql, "IndexHashJoin")
	tk.MustQuery(sql).Sort().Check(testkit.Rows(
		"1 11 22",
		"2 12 <nil>",
		"<nil> 10 20",
		"<nil> 10 21",
	))

	sql = "select /*+ INL_JOIN(t1) */ t1.a, t1.b, t2.b from t1 right join t2 on t1.a <=> t2.a"
	tk.MustHavePlan(sql, "IndexJoin")
	tk.MustQuery(sql).Sort().Check(testkit.Rows(
		"1 11 22",
		"<nil> 10 20",
		"<nil> 10 21",
		"<nil> <nil> 23",
	))

	sql = "select /*+ INL_HASH_JOIN(t1) */ t1.a, t1.b, t2.b from t1 right join t2 on t1.a <=> t2.a"
	tk.MustHavePlan(sql, "IndexHashJoin")
	tk.MustQuery(sql).Sort().Check(testkit.Rows(
		"1 11 22",
		"<nil> 10 20",
		"<nil> 10 21",
		"<nil> <nil> 23",
	))
}

func TestIssue16887(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists admin_roles, admin_role_has_permissions")
	tk.MustExec("CREATE TABLE `admin_role_has_permissions` (`permission_id` bigint(20) unsigned NOT NULL, `role_id` bigint(20) unsigned NOT NULL, PRIMARY KEY (`permission_id`,`role_id`), KEY `admin_role_has_permissions_role_id_foreign` (`role_id`))")
	tk.MustExec("CREATE TABLE `admin_roles` (`id` bigint(20) unsigned NOT NULL AUTO_INCREMENT, `name` varchar(255) CHARACTER SET utf8 COLLATE utf8_unicode_ci NOT NULL COMMENT '角色名称', `created_at` timestamp NULL DEFAULT NULL, `updated_at` timestamp NULL DEFAULT NULL, PRIMARY KEY (`id`))")
	tk.MustExec("INSERT INTO `admin_roles` (`id`, `name`, `created_at`, `updated_at`) VALUES(1, 'admin','2020-04-27 02:40:03', '2020-04-27 02:40:03'),(2, 'developer','2020-04-27 02:40:03', '2020-04-27 02:40:03'),(3, 'analyst','2020-04-27 02:40:03', '2020-04-27 02:40:03'),(4, 'channel_admin','2020-04-27 02:40:03', '2020-04-27 02:40:03'),(5, 'test','2020-04-27 02:40:08', '2020-04-27 02:40:08')")
	tk.MustExec("INSERT INTO `admin_role_has_permissions` (`permission_id`, `role_id`) VALUES(1, 1),(2, 1),(3, 1),(4, 1),(5, 1),(6, 1),(7, 1),(8, 1),(9, 1),(10, 1),(11, 1),(12, 1),(13, 1),(14, 1),(15, 1),(16, 1),(17, 1),(18, 1),(19, 1),(20, 1),(21, 1),(22, 1),(23, 1),(24, 1),(25, 1),(26, 1),(27, 1),(28, 1),(29, 1),(30, 1),(31, 1),(32, 1),(33, 1),(34, 1),(35, 1),(36, 1),(37, 1),(38, 1),(39, 1),(40, 1),(41, 1),(42, 1),(43, 1),(44, 1),(45, 1),(46, 1),(47, 1),(48, 1),(49, 1),(50, 1),(51, 1),(52, 1),(53, 1),(54, 1),(55, 1),(56, 1),(57, 1),(58, 1),(59, 1),(60, 1),(61, 1),(62, 1),(63, 1),(64, 1),(65, 1),(66, 1),(67, 1),(68, 1),(69, 1),(70, 1),(71, 1),(72, 1),(73, 1),(74, 1),(75, 1),(76, 1),(77, 1),(78, 1),(79, 1),(80, 1),(81, 1),(82, 1),(83, 1),(5, 4),(6, 4),(7, 4),(84, 5),(85, 5),(86, 5)")
	rows := tk.MustQuery("SELECT /*+ inl_merge_join(admin_role_has_permissions) */ `admin_roles`.* FROM `admin_roles` INNER JOIN `admin_role_has_permissions` ON `admin_roles`.`id` = `admin_role_has_permissions`.`role_id` WHERE `admin_role_has_permissions`.`permission_id`\n IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63, 64, 65, 66, 67)").Rows()
	require.Len(t, rows, 70)
	rows = tk.MustQuery("show warnings").Rows()
	require.Less(t, 0, len(rows))
}

func TestPartitionTableIndexJoinAndIndexReader(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@tidb_partition_prune_mode='dynamic'")
	tk.MustExec(`create table t (a int, b int, key(a)) partition by hash(a) partitions 4`)
	tk.MustExec("create table tnormal (a int, b int, key(a), key(b))")
	nRows := 512
	values := make([]string, 0, nRows)
	for range nRows {
		values = append(values, fmt.Sprintf("(%v, %v)", rand.Intn(nRows), rand.Intn(nRows)))
	}
	tk.MustExec(fmt.Sprintf("insert into t values %v", strings.Join(values, ", ")))
	tk.MustExec(fmt.Sprintf("insert into tnormal values %v", strings.Join(values, ", ")))

	randRange := func() (int, int) {
		a, b := rand.Intn(nRows), rand.Intn(nRows)
		if a > b {
			return b, a
		}
		return a, b
	}
	for range nRows {
		lb, rb := randRange()
		cond := fmt.Sprintf("(t2.b between %v and %v)", lb, rb)
		result := tk.MustQuery("select t1.a from tnormal t1, tnormal t2 where t1.a=t2.b and " + cond).Sort().Rows()
		tk.MustQuery("select /*+ TIDB_INLJ(t1, t2) */ t1.a from t t1, t t2 where t1.a=t2.b and " + cond).Sort().Check(result)
	}
}

func TestIssue45716(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set tidb_mem_quota_query = 120000;")
	tk.MustExec("drop table if exists t1, t2;")
	tk.MustExec("create table t1(a int, index(a));")
	tk.MustExec("create table t2(a int, index(a));")
	tk.MustExec("insert into t1 values (1), (2);")
	tk.MustExec("insert into t2 values (1),(1),(2),(2);")

	failpoint.Enable("github.com/pingcap/tidb/pkg/executor/join/inlNewInnerPanic", `return(true)`)
	defer failpoint.Disable("github.com/pingcap/tidb/pkg/executor/join/inlNewInnerPanic")
	err := tk.QueryToErr("select /*+ inl_join(t2) */ * from t1 join t2 on t1.a = t2.a;")
	require.Error(t, err)
	tk.MustContainErrMsg(err.Error(), "test inlNewInnerPanic")
}

func TestIssue54688(t *testing.T) {
	val := runtime.GOMAXPROCS(1)
	defer func() {
		runtime.GOMAXPROCS(val)
	}()
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	tk.MustExec("drop table if exists t, s;")
	tk.MustExec("create table t(a int, index(a));")
	tk.MustExec("create table s(a int, index(a));")
	tk.MustExec("insert into t values(1), (2), (3), (4), (5), (6), (7), (8), (9), (10), (11), (12), (13), (14), (15), (16);")
	tk.MustExec("insert into s values(1), (2), (3), (4), (5), (6), (7), (8), (9), (10), (11), (12), (13), (14), (15), (16);")
	tk.MustExec("insert into s select * from s")
	tk.MustExec("insert into s select * from s")
	tk.MustExec("insert into s select * from s")
	tk.MustExec("insert into s select * from s")
	tk.MustExec("insert into s select * from s")
	tk.MustExec("insert into s select * from s")
	tk.MustExec("insert into s select * from s")
	tk.MustExec("insert into s select * from s")
	tk.MustExec("set @@tidb_index_lookup_join_concurrency=1;")
	tk.MustExec("set @@tidb_index_join_batch_size=1000000;")

	for i := 0; i <= 100; i++ {
		rs, err := tk.Exec("select /*+ INL_HASH_JOIN(s) */ * from t join s on t.a=s.a")
		require.NoError(t, err)
		context, cancel := context.WithCancel(context.Background())
		require.NoError(t, failpoint.EnableCall("github.com/pingcap/tidb/pkg/executor/join/joinMatchedInnerRow2Chunk",
			func() {
				cancel()
			},
		))
		_, _ = session.GetRows4Test(context, nil, rs)
		rs.Close()
	}
}

func TestIssue54055(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	tk.MustExec("drop table if exists t, s;")
	tk.MustExec("create table t(a int, index(a));")
	tk.MustExec("create table s(a int, index(a));")
	tk.MustExec("insert into t values(1), (2), (3), (4), (5), (6), (7), (8), (9), (10), (11), (12), (13), (14), (15), (16), (17), (18), (19), (20), (21), (22), (23), (24), (25), (26), (27), (28), (29), (30), (31), (32), (33), (34), (35), (36), (37), (38), (39), (40), (41), (42), (43), (44), (45), (46), (47), (48), (49), (50), (51), (52), (53), (54), (55), (56), (57), (58), (59), (60), (61), (62), (63), (64), (65), (66), (67), (68), (69), (70), (71), (72), (73), (74), (75), (76), (77), (78), (79), (80), (81), (82), (83), (84), (85), (86), (87), (88), (89), (90), (91), (92), (93), (94), (95), (96), (97), (98), (99), (100), (101), (102), (103), (104), (105), (106), (107), (108), (109), (110), (111), (112), (113), (114), (115), (116), (117), (118), (119), (120), (121), (122), (123), (124), (125), (126), (127), (128);")
	tk.MustExec("insert into s values(1), (128);")

	tk.MustExec("set @@tidb_max_chunk_size=32;")
	tk.MustExec("set @@tidb_index_join_batch_size=32;")
	tk.MustExec("set @@tidb_index_lookup_join_concurrency=1;")

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/executor/join/testIssue54055_1", "2*return(false)->1*return(true)"))
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/executor/join/testIssue54055_2", "return(true)"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/executor/join/testIssue54055_1"))
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/executor/join/testIssue54055_2"))
	}()
	rs, err := tk.Exec("select /*+ INL_HASH_JOIN(s) */ * from t join s on t.a=s.a order by t.a;")
	require.NoError(t, err)
	_, err = session.GetRows4Test(context.Background(), nil, rs)
	require.NotNil(t, err)
	rs.Close()
}

func TestIndexJoinInnerCTEStorageConcurrentBuild(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test;")
	tk.MustExec("drop table if exists t_outer, t_inner;")
	tk.MustExec("create table t_outer(a int, key(a));")
	tk.MustExec("create table t_inner(a int, b int, key(a), key(b));")

	const rowCount = 64
	outerValues := make([]string, 0, rowCount)
	innerValues := make([]string, 0, rowCount)
	for i := 1; i <= rowCount; i++ {
		outerValues = append(outerValues, fmt.Sprintf("(%d)", i))
		innerValues = append(innerValues, fmt.Sprintf("(%d,%d)", i, i))
	}
	tk.MustExec(fmt.Sprintf("insert into t_outer values %s;", strings.Join(outerValues, ",")))
	tk.MustExec(fmt.Sprintf("insert into t_inner values %s;", strings.Join(innerValues, ",")))

	tk.MustExec("set @@tidb_enable_inl_join_inner_multi_pattern=1;")
	tk.MustExec("set @@tidb_index_lookup_join_concurrency=4;")
	tk.MustExec("set @@tidb_index_join_batch_size=1;")
	tk.MustExec("set @@tidb_opt_index_join_cost_factor=0.1;")
	tk.MustExec("set @@tidb_opt_hash_join_cost_factor=100;")
	tk.MustExec("set @@tidb_opt_merge_join_cost_factor=100;")

	sql := `with recursive cte(a, b) as (
		select a, b from t_inner
		union all
		select a, b from cte where a < 0
	)
	select /*+ INL_JOIN(dt) */ count(*)
	from t_outer o
	join (
		select /*+ HASH_JOIN(c) */ i.a
		from t_inner i join cte c on i.b = c.b
	) dt
	on o.a = dt.a`

	plan := tk.MustQuery("explain format='brief' " + sql).String()
	require.True(t, strings.Contains(plan, "IndexJoin") || strings.Contains(plan, "IndexHashJoin"), "%s doesn't have index join plan, full plan %s", sql, plan)
	require.Contains(t, plan, "HashJoin")
	require.Contains(t, plan, "CTE")
	for range 20 {
		tk.MustQuery(sql).Check(testkit.Rows(fmt.Sprintf("%d", rowCount)))
	}
}

// TestKillDuringIndexHashJoinProbe checks that an index hash join can be killed while it
// compares rows, even when its result chunk never fills (issue#72481). It covers
// semi, anti semi, and left outer semi joins, on a hot key (one long chain of
// outer rows) and on distinct keys (many short chains).
func TestKillDuringIndexHashJoinProbe(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@cte_max_recursion_depth = 10000")
	for _, table := range []string{"t_hot_outer", "t_distinct_outer"} {
		tk.MustExec("create table " + table + " (id bigint primary key, k bigint not null, v bigint not null)")
	}
	for _, table := range []string{"t_hot_inner", "t_distinct_inner"} {
		tk.MustExec("create table " + table + " (k bigint not null, id bigint not null, primary key (k, id) clustered)")
	}
	// Hot key: every row has k = 1, so each inner row is compared with all
	// 4096 outer rows in one chain.
	tk.MustExec("insert into t_hot_outer with recursive s(n) as (select 1 union all select n + 1 from s where n < 4096) select n, 1, n from s")
	tk.MustExec("insert into t_hot_inner with recursive s(n) as (select 1 union all select n + 1 from s where n < 8) select 1, n from s")
	// Distinct keys: each inner row matches one outer row, so every chain is
	// short and the compares only add up across rows.
	tk.MustExec("insert into t_distinct_outer with recursive s(n) as (select 1 union all select n + 1 from s where n < 4096) select n, n, n from s")
	tk.MustExec("insert into t_distinct_inner with recursive s(n) as (select 1 union all select n + 1 from s where n < 4096) select n, n from s")
	tk.MustExec("analyze table t_hot_outer, t_hot_inner, t_distinct_outer, t_distinct_inner")

	hot := func(q string) string {
		return fmt.Sprintf(q, "t_hot_outer", "t_hot_inner")
	}
	distinct := func(q string) string {
		return fmt.Sprintf(q, "t_distinct_outer", "t_distinct_inner")
	}
	const (
		exists      = "select /*+ INL_HASH_JOIN(i@sel_2) */ count(*) from %s o where exists (select 1 from %s i where i.k = o.k and i.id <> o.v)"
		existsNone  = "select /*+ INL_HASH_JOIN(i@sel_2) */ count(*) from %s o where exists (select 1 from %s i where i.k = o.k and mod(i.id, 2) > mod(o.v, 2) + 5)"
		notExists   = "select /*+ INL_HASH_JOIN(i@sel_2) */ count(*) from %s o where not exists (select 1 from %s i where i.k = o.k and i.id <> o.v)"
		in          = "select /*+ INL_HASH_JOIN(i@sel_2) */ count(*) from %s o where o.k in (select i.k from %s i where i.id <> o.v)"
		notIn       = "select /*+ INL_HASH_JOIN(i@sel_2) */ count(*) from %s o where o.k not in (select i.k from %s i where i.id <> o.v)"
		inSelect    = "select /*+ INL_HASH_JOIN(i@sel_2) */ sum(o.k in (select i.k from %s i where i.id <> o.v)) from %s o"
		notInSelect = "select /*+ INL_HASH_JOIN(i@sel_2) */ sum(o.k not in (select i.k from %s i where i.id <> o.v)) from %s o"
	)
	queries := []string{
		// Hot key, semi join: most outer rows match, so a few rows are output early and then none.
		hot(exists),
		// Hot key, semi join: no outer row matches, so the join outputs nothing at all.
		// The condition can't become a scan range or a hash key, so every pair is still compared.
		hot(existsNone),
		// Hot key, anti semi join.
		hot(notExists),
		// Hot key, semi and anti semi joins from IN and NOT IN.
		hot(in),
		hot(notIn),
		// Hot key, left outer semi and anti left outer semi joins: IN and NOT IN in the select list.
		fmt.Sprintf(inSelect, "t_hot_inner", "t_hot_outer"),
		fmt.Sprintf(notInSelect, "t_hot_inner", "t_hot_outer"),
		// Distinct keys, semi join: no outer row matches (i.id = o.v for every pair).
		distinct(exists),
		// Distinct keys, anti semi join.
		distinct(notExists),
	}
	for _, q := range queries {
		tk.MustHavePlan(q, "IndexHashJoin")
	}
	// The join keeps the outer order when the outer scan keeps order and no sort
	// is added above the join.
	mustKeepOrder := func(q string) {
		tk.MustHavePlan(q, "IndexHashJoin")
		tk.MustNotHavePlan(q, "Sort")
		tk.MustNotHavePlan(q, "TopN")
		tk.MustQuery("explain format = 'brief' " + q).CheckContain("keep order:true")
	}
	// Hot key, semi join that keeps the outer order.
	ordered := hot("select /*+ INL_HASH_JOIN(i@sel_2) */ o.id from %s o where exists (select 1 from %s i where i.k = o.k and i.id <> o.v) order by o.id")
	mustKeepOrder(ordered)
	queries = append(queries, ordered)

	probeFP := "github.com/pingcap/tidb/pkg/executor/join/killedDuringIndexHashJoinProbe"
	require.NoError(t, failpoint.Enable(probeFP, "return(true)"))
	t.Cleanup(func() {
		require.NoError(t, failpoint.Disable(probeFP))
	})
	for _, q := range queries {
		err := tk.QueryToErr(q)
		require.Equal(t, exeerrors.ErrQueryInterrupted, err, q)
	}
	// Disable it before the next phase so that phase checks its own checkpoint.
	require.NoError(t, failpoint.Disable(probeFP))

	// Hot key, semi join that keeps the outer order and matches no row, so every
	// pair is checked when matching the collected inner rows of each outer row.
	orderedNone := hot("select /*+ INL_HASH_JOIN(i@sel_2) */ o.id from %s o where exists (select 1 from %s i where i.k = o.k and mod(i.id, 2) > mod(o.v, 2) + 5) order by o.id")
	mustKeepOrder(orderedNone)
	matchInOrderFP := "github.com/pingcap/tidb/pkg/executor/join/killedDuringIndexHashJoinMatchInOrder"
	require.NoError(t, failpoint.Enable(matchInOrderFP, "return(true)"))
	defer func() {
		require.NoError(t, failpoint.Disable(matchInOrderFP))
	}()
	err := tk.QueryToErr(orderedNone)
	require.Equal(t, exeerrors.ErrQueryInterrupted, err, orderedNone)
}

// TestIndexHashJoinSemiJoinResult checks that index hash semi joins return the
// same rows as hash joins on hot and distinct keys (issue#72481). The join keys
// are not null, so IN and NOT IN can use an index join instead of a cartesian join.
func TestIndexHashJoinSemiJoinResult(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@cte_max_recursion_depth = 10000")
	for _, table := range []string{"t_outer", "t_outer_early", "t_outer_distinct"} {
		tk.MustExec("create table " + table + " (id int primary key, k int not null, v int)")
	}
	for _, table := range []string{"t_inner", "t_inner_distinct", "t_inner_long"} {
		tk.MustExec("create table " + table + " (id int primary key, k int not null, w int, index(k))")
	}
	// Rows with key 2 never match, so no task stops probing early.
	tk.MustExec("insert into t_outer with recursive s(n) as (select 1 union all select n + 1 from s where n < 300) select n, mod(n, 3), if(mod(n, 50) = 0, null, n) from s")
	// Most rows match early and one in 50 matches late, so tasks stop probing
	// early, except the last ones, which have NULLs.
	tk.MustExec("insert into t_outer_early with recursive s(n) as (select 1 union all select n + 1 from s where n < 300) select n, mod(n, 2), if(n > 250 and mod(n, 10) = 0, null, if(mod(n, 50) = 25, 15, mod(n, 3))) from s")
	tk.MustExec("insert into t_inner with recursive s(n) as (select 1 union all select n + 1 from s where n < 20) select n, mod(n, 2), n from s")
	// One outer row per key. Keys above 250 have no inner rows, and every 40th key
	// gets a NULL from its first inner row, which its second row matches or not.
	tk.MustExec("insert into t_outer_distinct with recursive s(n) as (select 1 union all select n + 1 from s where n < 300) select n, n, if(mod(n, 50) = 0, null, n) from s")
	tk.MustExec("insert into t_inner_distinct with recursive s(n) as (select 1 union all select n + 1 from s where n < 250) select n, n, if(mod(n, 40) = 0, null, n) from s")
	tk.MustExec("insert into t_inner_distinct with recursive s(n) as (select 1 union all select n + 1 from s where n < 250) select n + 1000, n, if(mod(n, 80) = 0, null, n) from s")
	// 4500 inner rows per key, more than one batch of 2000 when matching in outer
	// order. The first 2000 of each key never match and one of them is NULL.
	tk.MustExec("insert into t_inner_long with recursive s(n) as (select 1 union all select n + 1 from s where n < 9000) select n, mod(n, 2), if(n <= 4000, if(n = 7, null, 0), n) from s")
	tk.MustExec("analyze table t_outer, t_outer_early, t_outer_distinct, t_inner, t_inner_distinct, t_inner_long")
	// Several tasks, each with more rows per key than fit in a chunk.
	tk.MustExec("set @@tidb_index_join_batch_size = 256")
	tk.MustExec("set @@tidb_max_chunk_size = 32")

	const (
		exists      = "select /*+ %[1]s(i@sel_2) */ o.id from %[2]s o where exists (select 1 from %[3]s i where i.k = o.k and i.w > mod(o.v, 25))"
		notExists   = "select /*+ %[1]s(i@sel_2) */ o.id from %[2]s o where not exists (select 1 from %[3]s i where i.k = o.k and i.w > mod(o.v, 25))"
		in          = "select /*+ %[1]s(i@sel_2) */ o.id from %[2]s o where o.k in (select i.k from %[3]s i where i.w > mod(o.v, 25))"
		notIn       = "select /*+ %[1]s(i@sel_2) */ o.id from %[2]s o where o.k not in (select i.k from %[3]s i where i.w > mod(o.v, 25))"
		inSelect    = "select /*+ %[1]s(i@sel_2) */ o.id, o.k in (select i.k from %[3]s i where i.w > mod(o.v, 25)) from %[2]s o"
		notInSelect = "select /*+ %[1]s(i@sel_2) */ o.id, o.k not in (select i.k from %[3]s i where i.w > mod(o.v, 25)) from %[2]s o"
	)
	check := func() {
		for _, tables := range [][2]string{{"t_outer", "t_inner"}, {"t_outer_early", "t_inner"}, {"t_outer_distinct", "t_inner_distinct"}, {"t_outer", "t_inner_long"}} {
			for _, q := range []string{exists, notExists, in, notIn, inSelect, notInSelect} {
				for _, order := range []string{"", " order by o.id"} {
					inlSQL := fmt.Sprintf(q, "INL_HASH_JOIN", tables[0], tables[1]) + order
					hashSQL := fmt.Sprintf(q, "HASH_JOIN", tables[0], tables[1]) + order
					tk.MustHavePlan(inlSQL, "IndexHashJoin")
					if order != "" {
						// The join keeps the outer order: no sort above it.
						tk.MustNotHavePlan(inlSQL, "Sort")
						tk.MustNotHavePlan(inlSQL, "TopN")
						tk.MustQuery("explain format = 'brief' " + inlSQL).CheckContain("keep order:true")
					}
					tk.MustNotHavePlan(hashSQL, "IndexHashJoin")
					if order != "" {
						// o.id is unique, so the order of the rows must match too.
						tk.MustQuery(inlSQL).Check(tk.MustQuery(hashSQL).Rows())
						continue
					}
					expected := tk.MustQuery(hashSQL).Sort().Rows()
					tk.MustQuery(inlSQL).Sort().Check(expected)
				}
			}
		}
	}
	check()
	// Make IN and NOT IN return NULL for unmatched rows with key 1.
	tk.MustExec("insert into t_inner values (21, 1, null)")
	check()
}
