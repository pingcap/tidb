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

package distsql_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/session/sessmgr"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDistsqlPartitionTableConcurrency(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t1, t2, t3")
	tk.MustExec("create table t1(id int primary key , val int)")
	partitions := make([]string, 0, 20)
	for i := range 20 {
		pid := i + 1
		partitions = append(partitions, fmt.Sprintf("PARTITION p%d VALUES LESS THAN (%d00)", pid, pid))
	}
	tk.MustExec("create table t2(id int primary key, val int)" +
		"partition by range(id)" +
		"(" + strings.Join(partitions[:10], ",") + ")")
	tk.MustExec("create table t3(id int primary key, val int)" +
		"partition by range(id)" +
		"(" + strings.Join(partitions, ",") + ")")
	for i := range 20 {
		for _, tbl := range []string{"t1", "t2", "t3"} {
			tk.MustExec(fmt.Sprintf("insert into %s values(%d, %d)", tbl, i*50, i*50))
		}
	}
	tk.MustExec("analyze table t1, t2, t3")
	// non-partitioned table checker
	ctx1 := context.WithValue(context.Background(), "CheckSelectRequestHook", func(req *kv.Request) {
		require.Equal(t, req.KeyRanges.PartitionNum(), 1)
		require.Equal(t, req.Concurrency, 1)
	})
	// 10-ranges-partitioned table checker
	ctx2 := context.WithValue(context.Background(), "CheckSelectRequestHook", func(req *kv.Request) {
		require.Equal(t, req.KeyRanges.PartitionNum(), 10)
		require.Equal(t, req.Concurrency, 10)
	})
	// 20-ranges-partitioned table checker
	ctx3 := context.WithValue(context.Background(), "CheckSelectRequestHook", func(req *kv.Request) {
		require.Equal(t, req.KeyRanges.PartitionNum(), 20)
		require.Equal(t, req.Concurrency, vardef.DefDistSQLScanConcurrency)
	})
	ctxs := []context.Context{ctx1, ctx2, ctx3}
	for i, tbl := range []string{"t1", "t2", "t3"} {
		ctx := ctxs[i]
		// If order by is added here, the concurrency is always equal to 1.
		// Because we will use different kv.Request for each partition in TableReader.
		tk.MustQueryWithContext(ctx, fmt.Sprintf("select * from %s limit 1", tbl))
		tk.MustQueryWithContext(ctx, fmt.Sprintf("select * from %s limit 5", tbl))
		tk.MustQueryWithContext(ctx, fmt.Sprintf("select * from %s limit 1", tbl))
		tk.MustQueryWithContext(ctx, fmt.Sprintf("select * from %s limit 5", tbl))
	}
}

func TestDistSQLSharedKVRequestRace(t *testing.T) {
	// Test for issue https://github.com/pingcap/tidb/issues/60175
	store := testkit.CreateMockStore(t)
	originCfg := config.GetGlobalConfig()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Labels = map[string]string{
			"zone": "us-east-1a",
		}
	})
	require.Equal(t, "us-east-1a", config.GetGlobalConfig().GetTiKVConfig().TxnScope)
	defer config.UpdateGlobal(func(conf *config.Config) {
		*conf = *originCfg
	})

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set session tidb_partition_prune_mode='dynamic'")
	tk.MustExec("set session tidb_enable_index_merge = ON")
	tk.MustExec("use test;")
	tk.MustExec("drop table if exists t;")
	tk.MustExec(`create table t (
			a int,
			b int,
			c int,
			d int,
			primary key (a, d),
			index ib(b),
			index ic(c)
		)
		partition by range(d) (
			partition p1 values less than(1),
			partition p2 values less than(2),
			partition p3 values less than(3),
			partition p4 values less than (4)
		)`)
	tk.MustExec("begin")
	for i := 0; i < 1000; i++ {
		tk.MustExec(fmt.Sprintf("insert into t values (%d, %d, %d, %d);", i*1000, i*1000, i*1000, i%4))
	}
	tk.MustExec("commit")

	expects := make([]string, 0, 500)
	for i := 0; i < 1000; i++ {
		expect := fmt.Sprintf("%d %d %d %d", i*1000, i*1000, i*1000, i%4)
		expects = append(expects, expect)
		if len(expects) == 500 {
			break
		}
	}

	replicaReadModes := []string{
		"leader",
	}
	if !kerneltype.IsNextGen() {
		replicaReadModes = append(replicaReadModes,
			"follower",
			"leader-and-follower",
			"closest-adaptive",
			"closest-replicas",
		)
	}
	for _, mode := range replicaReadModes {
		tk.MustExec(fmt.Sprintf("set session tidb_replica_read = '%s'", mode))
		for i := 0; i < 20; i++ {
			// index lookup
			tk.MustQuery("select * from t force index(ic) order by c asc limit 500").Check(testkit.Rows(expects...))
			// index merge
			tk.MustQuery("select * from t where b >= 0 or c >= 0 order by c asc limit 500").Check(testkit.Rows(expects...))
		}
	}
}

func TestIndexReaderLimitConcurrencyWithUniqueKeyPoints(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t, t_no_uk")
	// Like a secondary-index table: a non-unique index on (listing_id, object_id) for ordering, plus a
	// unique index on listing_id that bounds every listing_id point to at most one row.
	tk.MustExec(`create table t (
		object_id bigint primary key clustered,
		listing_id bigint default null,
		key idx_lo (listing_id, object_id),
		unique key uk_l (listing_id))`)
	tk.MustExec(`create table t_no_uk (
		object_id bigint primary key clustered,
		listing_id bigint default null,
		key idx_lo (listing_id, object_id))`)
	for i := range 200 {
		tk.MustExec(fmt.Sprintf("insert into t values (%d, %d)", i, i*10))
		tk.MustExec(fmt.Sprintf("insert into t_no_uk values (%d, %d)", i, i*10))
	}

	inList := func(n int) string {
		ids := make([]string, 0, n)
		for i := range n {
			ids = append(ids, fmt.Sprintf("%d", i*10))
		}
		return strings.Join(ids, ",")
	}
	expectConcurrency := func(expected int) context.Context {
		return context.WithValue(context.Background(), "CheckSelectRequestHook", func(req *kv.Request) {
			require.Equal(t, expected, req.Concurrency)
		})
	}

	// 35 unique points can never reach LIMIT 100, so the Scan -> Limit request keeps the default concurrency.
	query := "select listing_id, object_id from %s force index(idx_lo) where listing_id in (%s) " +
		"order by listing_id, object_id limit 100"
	q := fmt.Sprintf(query, "t", inList(35))
	// The request must be a Scan -> Limit DAG under an IndexReader: columns are id, estRows, task, access object,
	// operator info.
	var hasReader, hasCopLimit bool
	for _, row := range tk.MustQuery("explain format='brief' " + q).Rows() {
		id, task, info := row[0].(string), row[2].(string), row[4].(string)
		hasReader = hasReader || strings.Contains(id, "IndexReader")
		hasCopLimit = hasCopLimit || (strings.Contains(id, "Limit") && task == "cop[tikv]" && info == "offset:0, count:100")
	}
	require.True(t, hasReader)
	require.True(t, hasCopLimit)
	require.Len(t, tk.MustQueryWithContext(expectConcurrency(vardef.DefDistSQLScanConcurrency), q).Rows(), 35)

	// More unique points than the limit: the limit may stop the scan early, keep the minimal concurrency.
	q = fmt.Sprintf(query, "t", inList(101))
	require.Len(t, tk.MustQueryWithContext(expectConcurrency(1), q).Rows(), 100)

	// Without a unique key on listing_id, a point may match many rows.
	q = fmt.Sprintf(query, "t_no_uk", inList(35))
	require.Len(t, tk.MustQueryWithContext(expectConcurrency(1), q).Rows(), 35)

	// A unique index allows duplicated NULLs.
	q = "select listing_id, object_id from t force index(idx_lo) where listing_id is null " +
		"order by listing_id, object_id limit 100"
	require.Len(t, tk.MustQueryWithContext(expectConcurrency(1), q).Rows(), 0)
}

// prepareIndexLookUpHelperTables creates t, with an integer handle, and tc, with a common
// handle. created is a permutation of id, so the required order is not the key order;
// v < x matches x/1000 of the 8,000 rows.
func prepareIndexLookUpHelperTables(tk *testkit.TestKit) {
	tk.MustExec("use test")
	tk.MustExec("create table t (id int primary key, grp int, created int, v int, key idx_created (grp, created, id), key idx_v (grp, v))")
	tk.MustExec("create table tc (id varchar(20), grp int, created int, v int, primary key (grp, id) clustered, key idx_created (grp, created, id), key idx_v (grp, v))")
	tk.MustExec("set @@cte_max_recursion_depth = 10000")
	tk.MustExec("insert into t with recursive r(n) as (select 1 union all select n + 1 from r where n < 8000) select n, 1, (n * 7919) % 8009, n % 1000 from r")
	tk.MustExec("insert into tc select concat('k', id), grp, created, v from t")
	tk.MustExec("analyze table t, tc")
}

func TestIndexLookUpHelperScan(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	prepareIndexLookUpHelperTables(tk)

	const (
		fpFirst = "github.com/pingcap/tidb/pkg/executor/indexLookUpHelperFirst"
		fpNever = "github.com/pingcap/tidb/pkg/executor/indexLookUpHelperNever"
		fpError = "github.com/pingcap/tidb/pkg/executor/indexLookUpHelperError"
		fpPanic = "github.com/pingcap/tidb/pkg/executor/indexLookUpHelperFallbackSetupPanic"
	)
	// A failed check must not leave a failpoint on for the tests that follow.
	t.Cleanup(func() {
		for _, fp := range []string{fpFirst, fpNever, fpError, fpPanic} {
			_ = failpoint.Disable(fp)
		}
	})
	query := func(tbl string, x int, order string, limit string) string {
		return fmt.Sprintf("select id, created, v from %s where grp = 1 and v < %d order by %s limit %s", tbl, x, order, limit)
	}
	planText := func(sql string) string {
		var sb strings.Builder
		for _, row := range tk.MustQuery(sql).Rows() {
			sb.WriteString(fmt.Sprint(row...))
			sb.WriteString("\n")
		}
		return sb.String()
	}

	// Expected results from the optimizer's own plan, without the variable.
	type testCase struct {
		sql      string
		expected [][]any
	}
	var cases []testCase
	for _, tbl := range []string{"t", "tc"} {
		for _, x := range []int{0, 1, 10, 500, 1000} {
			for _, order := range []string{"created, id", "created desc, id desc"} {
				for _, limit := range []string{"1", "10", "100", "5, 20", "7000"} {
					sql := query(tbl, x, order, limit)
					cases = append(cases, testCase{sql: sql, expected: tk.MustQuery(sql).Rows()})
				}
			}
		}
	}

	// Force the ordered scan; with the variable it gets the helper.
	tk.MustExec("set tidb_opt_topn_cost_factor = 1000000")
	walkPlan := planText("explain " + query("t", 10, "created, id", "100"))
	require.Contains(t, walkPlan, "idx_created", walkPlan)
	require.NotContains(t, walkPlan, "helper:", walkPlan)
	tk.MustExec("set tidb_enable_adaptive_plan = 1")
	for _, tbl := range []string{"t", "tc"} {
		plan := planText("explain " + query(tbl, 10, "created, id", "100"))
		require.Contains(t, plan, "idx_created", plan)
		require.Contains(t, plan, "helper:idx_v", plan)
	}
	// Without table filters, or without a limit, there is nothing for a helper to do.
	require.NotContains(t, planText("explain select id from t use index (idx_created) where grp = 1 order by created, id limit 10"), "helper:")
	require.NotContains(t, planText("explain select /*+ use_index(t, idx_created) */ id, v from t where grp = 1 and v < 10"), "helper:")
	// An index hint decides which index the plan walks; the helper may still read an index the
	// hint left out, but never one that IGNORE INDEX names.
	tk.MustExec("set tidb_opt_topn_cost_factor = default")
	for _, tbl := range []string{"t", "tc"} {
		for _, hintedSQL := range []string{
			"select /*+ use_index(%[1]s, idx_created), order_index(%[1]s, idx_created) */ id, created, v from %[1]s where grp = 1 and v < 10 order by created, id limit 100",
			"select id, created, v from %[1]s force index (idx_created) where grp = 1 and v < 10 order by created, id limit 100",
		} {
			sql := fmt.Sprintf(hintedSQL, tbl)
			plan := planText("explain " + sql)
			require.Contains(t, plan, "idx_created", plan)
			require.Contains(t, plan, "helper:idx_v", plan)
			tk.MustQuery(sql).Check(tk.MustQuery(query(tbl, 10, "created, id", "100")).Rows())
		}
		plan := planText(fmt.Sprintf("explain select id, created, v from %[1]s use index (idx_created) ignore index (idx_v) where grp = 1 and v < 10 order by created, id limit 100", tbl))
		require.Contains(t, plan, "idx_created", plan)
		require.NotContains(t, plan, "helper:", plan)
	}
	tk.MustExec("set tidb_opt_topn_cost_factor = 1000000")
	// The helper starts with the walk when it is estimated to read no more entries than the
	// walk. When the walk is estimated to end first, the helper is deferred until the walk has
	// consumed twice its estimate (or as much as the helper would read, if that is less).
	require.NotContains(t, planText("explain "+query("t", 10, "created, id", "100")), "helper start after:")
	require.Regexp(t, `helper:idx_v, helper start after:\d+`, planText("explain "+query("t", 500, "created, id", "10")))
	require.Regexp(t, `helper:idx_v, helper start after:\d+`, planText("explain "+query("t", 1000, "created, id", "10")))
	// idx_v can only apply grp = 1 here, which the ordered scan applies too, so it is no helper.
	plan := planText("explain select id, created, v from t where grp = 1 and v % 2 = 0 order by created, id limit 100")
	require.Contains(t, plan, "idx_created", plan)
	require.NotContains(t, plan, "helper:", plan)
	// The hint enables it for one statement.
	tk.MustExec("set tidb_enable_adaptive_plan = 0")
	hinted := "select /*+ set_var(tidb_enable_adaptive_plan=1) */ id, created, v from t where grp = 1 and v < 10 order by created, id limit 100"
	require.Contains(t, planText("explain "+hinted), "helper:idx_v")
	tk.MustQuery("show warnings").Check(testkit.Rows())
	tk.MustExec("set tidb_enable_adaptive_plan = 1")

	checkAll := func() {
		for _, c := range cases {
			tk.MustQuery(c.sql).Check(c.expected)
		}
	}
	// Whatever the helper's timing is.
	checkAll()

	// The helper result is there before the walk starts.
	require.NoError(t, failpoint.Enable(fpFirst, "return"))
	checkAll()
	for _, tbl := range []string{"t", "tc"} {
		// 80 matching rows for a limit of 100: the walk cannot stop early, so it falls back.
		analyze := planText("explain analyze " + query(tbl, 10, "created, id", "100"))
		require.Contains(t, analyze, "fallback:{", analyze)
		// Half the rows match and 10 are needed: the walk goes on, filtered by the handles.
		analyze = planText("explain analyze " + query(tbl, 500, "created, id", "10"))
		require.NotContains(t, analyze, "fallback:{", analyze)
		require.Regexp(t, "skipped:[1-9]", analyze)
	}
	// A panic while the fallback is set up, as from the memory quota, fails the statement and
	// leaves nothing locked: closing the reader must not block, and the next statement runs.
	require.NoError(t, failpoint.Enable(fpPanic, "return"))
	require.ErrorContains(t, tk.QueryToErr(query("t", 10, "created, id", "100")), "indexLookUpHelperFallbackSetupPanic")
	require.NoError(t, failpoint.Disable(fpPanic))
	checkAll()
	require.NoError(t, failpoint.Disable(fpFirst))

	// The helper never finishes.
	require.NoError(t, failpoint.Enable(fpNever, "return"))
	checkAll()
	analyze := planText("explain analyze " + query("t", 10, "created, id", "100"))
	require.NotContains(t, analyze, "fallback:{", analyze)
	require.NoError(t, failpoint.Disable(fpNever))

	// The helper fails: the walk completes on its own and the plan says what happened.
	require.NoError(t, failpoint.Enable(fpError, "return"))
	checkAll()
	analyze = planText("explain analyze " + query("t", 10, "created, id", "100"))
	require.Contains(t, analyze, "helper:{given up:error}", analyze)
	require.NoError(t, failpoint.Disable(fpError))

	// The helper handle set is memory-tracked: 4,000 integer handles take at least 96,000
	// bytes, far more than the walk needs for 10 rows on its own.
	half := query("t", 500, "created, id", "10")
	maxMem := func() int64 { return tk.Session().GetSessionVars().StmtCtx.MemTracker.MaxConsumed() }
	require.NoError(t, failpoint.Enable(fpFirst, "return"))
	tk.MustQuery(half)
	withHelper := maxMem()
	require.GreaterOrEqual(t, withHelper, int64(96000))
	require.Contains(t, planText("explain analyze "+half), "handles:4000")
	// A helper that would take the statement over its memory quota gives up, and the walk
	// finishes without it.
	oomAction := tk.MustQuery("select @@global.tidb_mem_oom_action").Rows()[0][0]
	tk.MustExec("set global tidb_mem_oom_action = 'LOG'")
	tk.MustExec("set tidb_mem_quota_query = 60000")
	tk.MustQuery(half).Check(tk.MustQuery("select /*+ set_var(tidb_enable_adaptive_plan=0) */ id, created, v from t where grp = 1 and v < 500 order by created, id limit 10").Rows())
	tk.MustQuery(half)
	require.Less(t, maxMem(), withHelper)
	require.NotContains(t, planText("explain analyze "+half), "handles:4000")
	tk.MustExec("set tidb_mem_quota_query = default")
	tk.MustExec(fmt.Sprintf("set global tidb_mem_oom_action = '%s'", oomAction))
	require.NoError(t, failpoint.Disable(fpFirst))

	// A statement in a transaction that changed the table gets no helper at run time. The
	// helper reads committed data, where row 4001 has v = 1 and is not in its range. The
	// result alone does not show whether a helper ran, because the changed rows are merged
	// in above the reader, so the runtime statistics are checked too.
	tk.MustExec("begin")
	tk.MustExec("update t set v = 0 where id = 4001")
	require.NoError(t, failpoint.Enable(fpFirst, "return"))
	rows := tk.MustQuery(query("t", 1, "created, id", "100"))
	analyze = planText("explain analyze " + query("t", 1, "created, id", "100"))
	require.NoError(t, failpoint.Disable(fpFirst))
	require.Contains(t, analyze, "helper:idx_v", analyze)
	require.NotContains(t, analyze, "helper:{", analyze)
	rows.Check(func() [][]any {
		tk2 := testkit.NewTestKit(t, store)
		tk2.MustExec("use test")
		rows := tk2.MustQuery("select id, created, v from t where grp = 1 and (v < 1 or id = 4001) order by created, id limit 100").Rows()
		changed := false
		for _, r := range rows {
			if r[0] == "4001" {
				r[2] = "0"
				changed = true
			}
		}
		require.True(t, changed)
		return rows
	}())
	tk.MustExec("rollback")
}

func TestIndexLookUpHelperPlanCache(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	prepareIndexLookUpHelperTables(tk)
	// With the helper result there before the walk starts, every row the statement returns
	// has its handle in the helper range. A cached plan whose helper range still belonged
	// to the parameters it was built with would lose rows as soon as v < ? gets wider.
	const fpFirst = "github.com/pingcap/tidb/pkg/executor/indexLookUpHelperFirst"
	require.NoError(t, failpoint.Enable(fpFirst, "return"))
	defer func() { require.NoError(t, failpoint.Disable(fpFirst)) }()

	// The session plan cache reuses the plan itself, the instance plan cache a clone of it.
	for _, instanceCache := range []string{"0", "1"} {
		tk.MustExec("set global tidb_enable_instance_plan_cache = " + instanceCache)
		tk = testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set tidb_opt_topn_cost_factor = 1000000")
		tk.MustExec("set tidb_enable_adaptive_plan = 1")
		for _, tbl := range []string{"t", "tc"} {
			tk.MustExec(fmt.Sprintf("prepare st from 'select id, created, v from %s where grp = ? and v < ? order by created, id limit 100'", tbl))
			for i, x := range []int{1, 500, 10, 0, 1000} {
				expected := tk.MustQuery(fmt.Sprintf("select /*+ set_var(tidb_enable_adaptive_plan=0) */ id, created, v from %s "+
					"where grp = 1 and v < %d order by created, id limit 100", tbl, x)).Rows()
				tk.MustExec(fmt.Sprintf("set @g = 1, @x = %d", x))
				tk.MustQuery("execute st using @g, @x").Check(expected)
				require.Equal(t, i > 0, tk.Session().GetSessionVars().FoundInPlanCache, "instance cache %s, %s, v < %d", instanceCache, tbl, x)
				// The plan that ran, cached or not, has the helper.
				tkProcess := tk.Session().ShowProcess()
				tk.Session().SetSessionManager(&testkit.MockSessionManager{PS: []*sessmgr.ProcessInfo{tkProcess}})
				tk.MustQuery(fmt.Sprintf("explain for connection %d", tkProcess.ID)).MultiCheckContain([]string{"idx_created", "helper:idx_v"})
			}
		}
	}
	tk.MustExec("set global tidb_enable_instance_plan_cache = default")
}

func TestIndexLookUpHelperConcurrency(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	prepareIndexLookUpHelperTables(tk)

	// tc is not written to: its statements must return exactly what they return without
	// the helper, whichever of the walk and the helper is ahead in each run.
	type testCase struct {
		sql      string
		expected [][]any
	}
	var cases []testCase
	for _, x := range []int{0, 1, 10, 500, 1000} {
		for _, order := range []string{"created, id", "created desc, id desc"} {
			for _, limit := range []string{"10", "100", "7000"} {
				sql := fmt.Sprintf("select id, created, v from tc where grp = 1 and v < %d order by %s limit %s", x, order, limit)
				cases = append(cases, testCase{sql: sql, expected: tk.MustQuery(sql).Rows()})
			}
		}
	}
	// t is written to while it is read: every transaction swaps v = 0 and v = 999 between
	// ids 999 and 1000, which moves entries of the helper index under the running scans.
	// The other seven rows with v < 1 must come back in order. The swapped pair is left out
	// of the check: a snapshot scan of the mock store can miss a row that is being updated,
	// with or without a helper.
	const swapped = "select id, created, v from t where grp = 1 and v < 1 order by created, id limit 100"
	stable := tk.MustQuery("select id, created, v from t where grp = 1 and v < 1 and id > 1000 order by created, id").Rows()
	require.Len(t, stable, 7)

	const readers, rounds = 8, 3
	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		tkw := testkit.NewTestKit(t, store)
		tkw.MustExec("use test")
		for {
			select {
			case <-stop:
				return
			default:
				tkw.MustExec("update t set v = 999 - v where id in (999, 1000)")
			}
		}
	}()
	var readerWg sync.WaitGroup
	for r := range readers {
		readerWg.Add(1)
		go func() {
			defer readerWg.Done()
			tkr := testkit.NewTestKit(t, store)
			tkr.MustExec("use test")
			tkr.MustExec("set tidb_opt_topn_cost_factor = 1000000")
			tkr.MustExec("set tidb_enable_adaptive_plan = 1")
			for round := range rounds {
				for i := range cases {
					c := cases[(i+r*7+round)%len(cases)]
					tkr.MustQuery(c.sql).Check(c.expected)
					if i%5 == 0 {
						rows := tkr.MustQuery(swapped).Rows()
						rows = slices.DeleteFunc(rows, func(row []any) bool { return row[0] == "999" || row[0] == "1000" })
						assert.Equal(t, stable, rows)
					}
				}
			}
		}()
	}
	readerWg.Wait()
	close(stop)
	wg.Wait()
}

func TestIndexLookUpHelperWalkedConditions(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	prepareIndexLookUpHelperTables(tk)
	tk.MustExec("set tidb_opt_topn_cost_factor = 1000000")
	tk.MustExec("set tidb_enable_adaptive_plan = 1")
	const fpFirst = "github.com/pingcap/tidb/pkg/executor/indexLookUpHelperFirst"
	require.NoError(t, failpoint.Enable(fpFirst, "return"))
	defer func() { require.NoError(t, failpoint.Disable(fpFirst)) }()

	// The ordered index applies conditions that the helper index and the table side do not:
	// a range on created, and an index filter on id. The helper's handles include rows that
	// fail them, so looking the helper's handles up must not return those rows.
	for _, tbl := range []string{"t", "tc"} {
		for _, cond := range []string{"created > 4000", "created between 1000 and 3000", "created > 100 and id like '%7%'"} {
			for _, limit := range []string{"10", "100"} {
				sql := fmt.Sprintf("select id, created, v from %s where grp = 1 and v < 10 and %s order by created, id limit %s", tbl, cond, limit)
				plan := tk.MustQuery("explain " + sql).String()
				require.Contains(t, plan, "helper:idx_v", plan)
				expected := tk.MustQuery(strings.Replace(sql, "select", "select /*+ set_var(tidb_enable_adaptive_plan=0) */", 1)).Rows()
				tk.MustQuery(sql).Check(expected)
			}
		}
		// The helper finds no handle, so the walk skips every entry and hands no task to the
		// table workers. The skipped entries are still reported.
		sql := fmt.Sprintf("select id, created, v from %s where grp = 1 and v < 0 and created > 4000 order by created, id limit 10", tbl)
		analyze := tk.MustQuery("explain analyze " + sql).String()
		require.Contains(t, analyze, "helper:idx_v", analyze)
		require.NotContains(t, analyze, "fallback:{", analyze)
		require.Regexp(t, "skipped:[1-9]", analyze)
	}
}

func TestIndexLookUpHelperPartialIndex(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table tp (id int primary key, a int, b int, key ia (a), key ib (b) where b > 10)")
	tk.MustExec("set @@cte_max_recursion_depth = 10000")
	tk.MustExec("insert into tp with recursive r(n) as (select 1 union all select n + 1 from r where n < 4000) select n, (n * 7919) % 4001, n % 40 from r")
	tk.MustExec("analyze table tp")
	tk.MustExec("set tidb_opt_topn_cost_factor = 1000000")
	tk.MustExec("set tidb_enable_adaptive_plan = 1")
	const fpFirst = "github.com/pingcap/tidb/pkg/executor/indexLookUpHelperFirst"
	require.NoError(t, failpoint.Enable(fpFirst, "return"))
	defer func() { require.NoError(t, failpoint.Disable(fpFirst)) }()
	expect := func(b int) [][]any {
		return tk.MustQuery(fmt.Sprintf("select /*+ set_var(tidb_enable_adaptive_plan=0) */ id, a, b from tp ignore index (ib) where b = %d order by a limit 200", b)).Rows()
	}

	// A partial index holds only the rows of its condition. It may be the helper when the
	// statement implies the condition, and never otherwise: also not when an index hint took
	// it out of the candidates, and not through a cached plan built for other parameters.
	for _, hint := range []string{"", "use index (ia)"} {
		for _, b := range []int{20, 5} {
			tk.MustQuery(fmt.Sprintf("select id, a, b from tp %s where b = %d order by a limit 200", hint, b)).Check(expect(b))
		}
	}
	tk.MustExec("prepare st from 'select id, a, b from tp where b = ? order by a limit 200'")
	for _, b := range []int{20, 5, 30, 10} {
		tk.MustExec(fmt.Sprintf("set @b = %d", b))
		tk.MustQuery("execute st using @b").Check(expect(b))
	}
}

func TestIndexLookUpHelperPlanCacheVariable(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	prepareIndexLookUpHelperTables(tk)
	tk.MustExec("set tidb_opt_topn_cost_factor = 1000000")
	tk.MustExec("prepare st from 'select id, created, v from t where grp = ? and v < ? order by created, id limit 100'")
	tk.MustExec("set @g = 1, @x = 10")
	lastPlan := func() string {
		tkProcess := tk.Session().ShowProcess()
		tk.Session().SetSessionManager(&testkit.MockSessionManager{PS: []*sessmgr.ProcessInfo{tkProcess}})
		return tk.MustQuery(fmt.Sprintf("explain for connection %d", tkProcess.ID)).String()
	}
	// A plan cached under one setting of the variable is not used under the other.
	for _, on := range []bool{true, false, true, false} {
		tk.MustExec(fmt.Sprintf("set tidb_enable_adaptive_plan = %v", on))
		for i := range 2 {
			tk.MustQuery("execute st using @g, @x")
			fromCache := tk.Session().GetSessionVars().FoundInPlanCache
			plan := lastPlan()
			require.Equal(t, on, strings.Contains(plan, "helper:idx_v"), "adaptive plan %v, from cache %v\n%s", on, fromCache, plan)
			if i == 1 {
				require.True(t, fromCache)
			}
		}
	}
}
