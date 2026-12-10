// Copyright 2017 PingCAP, Inc.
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

package executor_test

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"regexp"
	"runtime/pprof"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/coprocessor"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/store/copr"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/pingcap/tidb/pkg/util/paging"
	"github.com/pingcap/tipb/go-tipb"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/testutils"
	"github.com/tikv/client-go/v2/tikvrpc"
)

// checkGoroutineExists
// nolint:unused
func checkGoroutineExists(keyword string) bool {
	buf := new(bytes.Buffer)
	profile := pprof.Lookup("goroutine")
	err := profile.WriteTo(buf, 1)
	if err != nil {
		panic(err)
	}
	str := buf.String()
	return strings.Contains(str, keyword)
}

func TestCopClientSend(t *testing.T) {
	t.Skip("not stable")
	var cluster testutils.Cluster
	store, dom := testkit.CreateMockStoreAndDomain(t, mockstore.WithClusterInspector(func(c testutils.Cluster) {
		mockstore.BootstrapWithSingleStore(c)
		cluster = c
	}))
	if _, ok := store.GetClient().(*copr.CopClient); !ok {
		// Make sure the store is tikv store.
		return
	}
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test")
	tk.MustExec("create table copclient (id int primary key)")

	// Insert 1000 rows.
	values := make([]string, 0, 1000)
	for i := range 1000 {
		values = append(values, fmt.Sprintf("(%d)", i))
	}
	tk.MustExec("insert copclient values " + strings.Join(values, ","))

	// Get table ID for split.
	is := dom.InfoSchema()
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("copclient"))
	require.NoError(t, err)
	tblID := tbl.Meta().ID

	// Split the table.
	tableStart := tablecodec.GenTableRecordPrefix(tblID)
	if kerneltype.IsNextGen() {
		tableStart = store.GetCodec().EncodeKey(tableStart)
	}
	cluster.SplitKeys(tableStart, tableStart.PrefixNext(), 100)

	ctx := context.Background()
	// Send coprocessor request when the table split.
	rs, err := tk.Exec("select sum(id) from copclient")
	require.NoError(t, err)
	req := rs.NewChunk(nil)
	err = rs.Next(ctx, req)
	require.NoError(t, err)
	require.Equal(t, "499500", req.GetRow(0).GetMyDecimal(0).String())
	require.NoError(t, rs.Close())

	// Split one region.
	key := tablecodec.EncodeRowKeyWithHandle(tblID, kv.IntHandle(500))
	region, _, _, _ := cluster.GetRegionByKey(key)
	peerID := cluster.AllocID()
	cluster.Split(region.GetId(), cluster.AllocID(), key, []uint64{peerID}, peerID)

	// Check again.
	rs, err = tk.Exec("select sum(id) from copclient")
	require.NoError(t, err)
	req = rs.NewChunk(nil)
	err = rs.Next(ctx, req)
	require.NoError(t, err)
	require.Equal(t, "499500", req.GetRow(0).GetMyDecimal(0).String())
	require.NoError(t, rs.Close())

	// Check there is no goroutine leak.
	rs, err = tk.Exec("select * from copclient order by id")
	require.NoError(t, err)
	req = rs.NewChunk(nil)
	err = rs.Next(ctx, req)
	require.NoError(t, err)
	require.NoError(t, rs.Close())
	keyword := "(*copIterator).work"
	require.False(t, checkGoroutineExists(keyword))
}

func TestGetLackHandles(t *testing.T) {
	expectedHandles := []kv.Handle{kv.IntHandle(1), kv.IntHandle(2), kv.IntHandle(3), kv.IntHandle(4),
		kv.IntHandle(5), kv.IntHandle(6), kv.IntHandle(7), kv.IntHandle(8), kv.IntHandle(9), kv.IntHandle(10)}
	handlesMap := kv.NewHandleMap()
	for _, h := range expectedHandles {
		handlesMap.Set(h, true)
	}

	// expected handles 1, 2, 3, 4, 5, 6, 7, 8, 9, 10
	// obtained handles 1, 2, 3, 4, 5, 6, 7, 8, 9, 10
	diffHandles := executor.GetLackHandles(expectedHandles, handlesMap)
	require.Len(t, diffHandles, 0)
	require.Equal(t, 0, handlesMap.Len())

	// expected handles 1, 2, 3, 4, 5, 6, 7, 8, 9, 10
	// obtained handles 2, 3, 4, 6, 7, 8, 9
	retHandles := []kv.Handle{kv.IntHandle(2), kv.IntHandle(3), kv.IntHandle(4), kv.IntHandle(6),
		kv.IntHandle(7), kv.IntHandle(8), kv.IntHandle(9)}
	handlesMap = kv.NewHandleMap()
	handlesMap.Set(kv.IntHandle(1), true)
	handlesMap.Set(kv.IntHandle(5), true)
	handlesMap.Set(kv.IntHandle(10), true)
	diffHandles = executor.GetLackHandles(expectedHandles, handlesMap)
	require.Equal(t, diffHandles, retHandles) // deep equal
}

func TestInconsistentIndex(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a int, b int, index idx_a(a))")
	is := dom.InfoSchema()
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	idx := tbl.Meta().FindIndexByName("idx_a")
	idxOp, err := tables.NewIndex(tbl.Meta().ID, tbl.Meta(), idx)
	require.NoError(t, err)
	ctx := mock.NewContext()
	ctx.Store = store

	for i := range 10 {
		tk.MustExec(fmt.Sprintf("insert into t values (%d, %d)", i+10, i))
		require.NoError(t, tk.QueryToErr("select * from t where a>=0"))
	}

	for i := range 10 {
		tk.MustExec(fmt.Sprintf("update t set a=%d where a=%d", i, i+10))
		require.NoError(t, tk.QueryToErr("select * from t where a>=0"))
	}

	for i := range 10 {
		txn, err := store.Begin()
		require.NoError(t, err)
		_, err = idxOp.Create(ctx.GetTableCtx(), txn, types.MakeDatums(i+10), kv.IntHandle(100+i), nil)
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)

		err = tk.QueryToErr("select * from t use index(idx_a) where a >= 0")
		require.Equal(t, fmt.Sprintf("[executor:8133]data inconsistency in table: t, index: idx_a, index-count:%d != record-count:10", i+11), err.Error())
		// if has other conditions, the inconsistent index check doesn't work.
		err = tk.QueryToErr("select * from t where a>=0 and b<10")
		require.NoError(t, err)
	}

	// fix inconsistent problem to pass CI
	for i := range 10 {
		txn, err := store.Begin()
		require.NoError(t, err)
		err = idxOp.Delete(ctx.GetTableCtx(), txn, types.MakeDatums(i+10), kv.IntHandle(100+i))
		require.NoError(t, err)
		err = txn.Commit(context.Background())
		require.NoError(t, err)
	}
}

func TestPartitionTableRandomlyIndexLookUpReader(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec(`create table t (a int, b int, key(a))
        partition by range (a) (
        partition p1 values less than (10),
        partition p2 values less than (20),
        partition p3 values less than (30),
        partition p4 values less than (40))`)
	tk.MustExec("create table tnormal (a int, b int, key(a))")
	values := make([]string, 0, 128)
	for range 128 {
		values = append(values, fmt.Sprintf("(%v, %v)", rand.Intn(40), rand.Intn(40)))
	}
	tk.MustExec(fmt.Sprintf("insert into t values %v", strings.Join(values, ", ")))
	tk.MustExec(fmt.Sprintf("insert into tnormal values %v", strings.Join(values, ", ")))

	randRange := func() (int, int) {
		a, b := rand.Intn(40), rand.Intn(40)
		if a > b {
			return b, a
		}
		return a, b
	}
	for range 256 {
		la, ra := randRange()
		lb, rb := randRange()
		cond := fmt.Sprintf("(a between %v and %v) or (b between %v and %v)", la, ra, lb, rb)
		tk.MustQuery("select * from t use index(a) where " + cond).Sort().Check(
			tk.MustQuery("select * from tnormal where " + cond).Sort().Rows())
	}
}

func TestAdaptiveLimitExecution(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create table adaptive_outer (
		id int primary key, order_key int not null, join_key int not null,
		filter_col int not null, payload varchar(32), key idx_order_key(order_key))`)
	tk.MustExec(`create table adaptive_inner (
		id int primary key, join_key int not null, v int not null,
		key idx_join_key(join_key))`)
	outerValues := make([]string, 0, 128)
	for i := 1; i <= 128; i++ {
		filterCol := 0
		if i == 1 || i == 3 || i == 6 || i == 9 || i == 12 || i%16 == 0 {
			filterCol = 1
		}
		outerValues = append(outerValues, fmt.Sprintf("(%d,%d,%d,%d,'payload_%d')", i, i, i, filterCol, i))
	}
	tk.MustExec("insert into adaptive_outer values " + strings.Join(outerValues, ","))
	innerValues := make([]string, 0, 80)
	for i := 1; i <= 64; i++ {
		innerValues = append(innerValues, fmt.Sprintf("(%d,1,%d)", i, i))
	}
	innerValues = append(innerValues, "(65,3,3)", "(66,6,6)", "(67,9,9)", "(68,12,12)")
	for i := 16; i <= 128; i += 16 {
		innerValues = append(innerValues, fmt.Sprintf("(%d,%d,%d)", 1000+i, i, i))
	}
	tk.MustExec("insert into adaptive_inner values " + strings.Join(innerValues, ","))
	tk.MustQuery("select @@tidb_enable_adaptive_limit_scan").Check(testkit.Rows("1"))
	tk.MustExec("set tidb_enable_adaptive_limit_scan = on")
	tk.MustExec("set tidb_index_join_batch_size = 32")
	tk.MustExec("set tidb_index_lookup_size = 32")
	tk.MustExec("set tidb_index_lookup_join_concurrency = 2")
	tk.MustExec("set tidb_index_lookup_concurrency = 2")
	tk.MustExec("set tidb_init_chunk_size = 32")
	tk.MustExec("set tidb_max_chunk_size = 32")

	sql := `select /*+ inl_join(i) */ o.payload, i.v
		from adaptive_outer o use index(idx_order_key)
		join adaptive_inner i use index(idx_join_key) on o.join_key = i.join_key
		where o.order_key between 1 and 4 and o.filter_col > 0
		order by o.order_key limit 40`
	plan := fmt.Sprint(tk.MustQuery("explain " + sql).Rows())
	require.Contains(t, plan, "IndexJoin")
	require.Contains(t, plan, "keep order:true")
	onRows := tk.MustQuery(sql).Sort().Rows()
	require.Len(t, onRows, 40)

	analyze := fmt.Sprint(tk.MustQuery("explain analyze " + sql).Rows())
	require.Contains(t, analyze, "adaptive:{")
	require.Contains(t, analyze, "outer:")
	require.Contains(t, analyze, "lookup:")
	require.Contains(t, analyze, "outstanding:")
	require.Contains(t, analyze, "blocked:")
	budgetSQL := `select /*+ inl_join(i) */ o.payload, i.v
		from adaptive_outer o use index(idx_order_key)
		join adaptive_inner i use index(idx_join_key) on o.join_key = i.join_key
		where o.order_key between 1 and 128 and o.filter_col >= 0
		order by o.order_key limit 4`
	recordKeepOrderConcurrency := func(maxConcurrency *atomic.Int64, req *kv.Request) {
		if !req.KeepOrder {
			return
		}
		concurrency := int64(req.Concurrency)
		for current := maxConcurrency.Load(); concurrency > current; current = maxConcurrency.Load() {
			if maxConcurrency.CompareAndSwap(current, concurrency) {
				return
			}
		}
	}
	var adaptiveRequestLimiterSeen atomic.Bool
	var adaptiveRequestConcurrency atomic.Int64
	budgetCtx := context.WithValue(context.Background(), "CheckSelectRequestHook", func(req *kv.Request) {
		recordKeepOrderConcurrency(&adaptiveRequestConcurrency, req)
		if req.CoprRequestLimiter != nil {
			adaptiveRequestLimiterSeen.Store(true)
		}
	})
	budgetAnalyze := fmt.Sprint(tk.MustQueryWithContext(budgetCtx, "explain analyze "+budgetSQL).Rows())
	require.False(t, adaptiveRequestLimiterSeen.Load())
	tk.MustExec("set tidb_enable_adaptive_limit_scan = off")
	var baselineRequestConcurrency atomic.Int64
	baselineCtx := context.WithValue(context.Background(), "CheckSelectRequestHook", func(req *kv.Request) {
		recordKeepOrderConcurrency(&baselineRequestConcurrency, req)
	})
	baselineAnalyze := fmt.Sprint(tk.MustQueryWithContext(baselineCtx, "explain analyze "+budgetSQL).Rows())
	require.NotContains(t, baselineAnalyze, "adaptive:{")
	require.Positive(t, baselineRequestConcurrency.Load())
	require.Equal(t, baselineRequestConcurrency.Load(), adaptiveRequestConcurrency.Load())
	tk.MustExec("set tidb_enable_adaptive_limit_scan = on")
	statsStart := strings.Index(budgetAnalyze, "adaptive:{outer:")
	require.NotEqual(t, -1, statsStart)
	require.Regexp(t, `adaptive:\{[^}]*outstanding:[0-9]+/[0-9]+, blocked:outer=[^,]+,lookup=[^}]+\}`, budgetAnalyze[statsStart:])
	var outerFetched, outerConsumed, lookupHandles, lookupRows, outerOutstanding, lookupOutstanding uint64
	_, err := fmt.Sscanf(
		budgetAnalyze[statsStart:],
		"adaptive:{outer:%d/%d, lookup:%d/%d, outstanding:%d/%d, blocked:",
		&outerFetched, &outerConsumed, &lookupHandles, &lookupRows, &outerOutstanding, &lookupOutstanding,
	)
	require.NoError(t, err)
	require.LessOrEqual(t, outerFetched, uint64(4))
	require.LessOrEqual(t, lookupHandles, uint64(4))
	require.LessOrEqual(t, outerConsumed, outerFetched)
	require.LessOrEqual(t, lookupRows, lookupHandles)
	require.LessOrEqual(t, outerOutstanding, uint64(4))
	require.LessOrEqual(t, lookupOutstanding, uint64(4))
	lowSelectivitySQL := `select /*+ inl_join(i) */ o.order_key, i.v
		from adaptive_outer o use index(idx_order_key)
		join adaptive_inner i use index(idx_join_key) on o.join_key = i.join_key
		where o.order_key between 13 and 128 and o.filter_col = 1
		order by o.order_key limit 4`
	lowSelectivityPlan := fmt.Sprint(tk.MustQuery("explain " + lowSelectivitySQL).Rows())
	require.Contains(t, lowSelectivityPlan, "IndexLookUp")
	require.Contains(t, lowSelectivityPlan, "Selection")
	require.Contains(t, lowSelectivityPlan, "TableRowIDScan")
	lowSelectivityOnRows := tk.MustQuery(lowSelectivitySQL).Rows()
	require.Equal(t, testkit.Rows("16 16", "32 32", "48 48", "64 64"), lowSelectivityOnRows)
	lowSelectivityAnalyze := fmt.Sprint(tk.MustQuery("explain analyze " + lowSelectivitySQL).Rows())
	smallLimitSQL := strings.Replace(lowSelectivitySQL, "limit 4", "limit 1", 1)
	smallLimitOnRows := tk.MustQuery(smallLimitSQL).Rows()
	require.Equal(t, testkit.Rows("16 16"), smallLimitOnRows)
	smallLimitAnalyze := fmt.Sprint(tk.MustQuery("explain analyze " + smallLimitSQL).Rows())
	tableTaskMatches := regexp.MustCompile(`table_task: \{[^}]*num: ([0-9]+)`).FindAllStringSubmatch(smallLimitAnalyze, -1)
	require.NotEmpty(t, tableTaskMatches)
	maxTableTasks := 0
	for _, match := range tableTaskMatches {
		taskCount, err := strconv.Atoi(match[1])
		require.NoError(t, err)
		maxTableTasks = max(maxTableTasks, taskCount)
	}
	require.Equal(t, 1, maxTableTasks)
	statsStart = strings.Index(lowSelectivityAnalyze, "adaptive:{outer:")
	require.NotEqual(t, -1, statsStart)
	require.Regexp(t, `adaptive:\{[^}]*outstanding:[0-9]+/[0-9]+, blocked:outer=[^,]+,lookup=[^}]+\}`, lowSelectivityAnalyze[statsStart:])
	_, err = fmt.Sscanf(
		lowSelectivityAnalyze[statsStart:],
		"adaptive:{outer:%d/%d, lookup:%d/%d, outstanding:%d/%d, blocked:",
		&outerFetched, &outerConsumed, &lookupHandles, &lookupRows, &outerOutstanding, &lookupOutstanding,
	)
	require.NoError(t, err)
	require.Greater(t, lookupHandles, lookupRows)
	require.GreaterOrEqual(t, lookupRows, uint64(4))
	require.LessOrEqual(t, outerConsumed, outerFetched)
	require.LessOrEqual(t, lookupRows, lookupHandles)
	orderedSQL := `select /*+ inl_join(i) */ o.order_key, i.v
		from adaptive_outer o use index(idx_order_key)
		join adaptive_inner i use index(idx_join_key) on o.join_key = i.join_key
		where o.order_key between 2 and 12 and o.filter_col > 0
		order by o.order_key limit 4`
	orderedOnRows := tk.MustQuery(orderedSQL).Rows()
	require.Equal(t, testkit.Rows("3 3", "6 6", "9 9", "12 12"), orderedOnRows)

	tk.MustExec("set tidb_enable_adaptive_limit_scan = off")
	offRows := tk.MustQuery(sql).Sort().Rows()
	require.Equal(t, onRows, offRows)
	require.Equal(t, lowSelectivityOnRows, tk.MustQuery(lowSelectivitySQL).Rows())
	require.Equal(t, smallLimitOnRows, tk.MustQuery(smallLimitSQL).Rows())
	require.Equal(t, orderedOnRows, tk.MustQuery(orderedSQL).Rows())
	require.NotContains(t, fmt.Sprint(tk.MustQuery("explain analyze "+sql).Rows()), "adaptive:{")
}

func TestAdaptiveLimitSingleReadIndexJoin(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create table adaptive_single_outer (
		id bigint primary key clustered, ord int not null, join_key bigint not null,
		key idx_ord(ord, id, join_key))`)
	tk.MustExec("create table adaptive_single_inner (id bigint primary key clustered, v int not null)")
	tk.MustExec("insert into adaptive_single_outer values (1,30,101),(2,10,102),(3,50,103),(4,20,104),(5,40,105),(6,60,106)")
	tk.MustExec("insert into adaptive_single_inner values (101,1),(102,2),(104,4),(105,5),(106,6)")

	for _, test := range []struct {
		name, access, filter, order, limit, reader, scan string
		rows                                             [][]any
	}{
		{"table", "primary", "o.id between 1 and 100", "o.id", "3",
			"TableReader", "TableRangeScan", testkit.Rows("1", "2", "4")},
		{"index", "idx_ord", "o.ord between 10 and 60", "o.ord, o.id", "3",
			"IndexReader", "IndexRangeScan", testkit.Rows("2", "4", "1")},
		{"index-desc-offset", "idx_ord", "o.ord between 10 and 60", "o.ord desc, o.id desc", "2 offset 1",
			"IndexReader", "IndexRangeScan", testkit.Rows("5", "1")},
	} {
		t.Run(test.name, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("set tidb_index_lookup_concurrency = 1")
			sql := fmt.Sprintf(`select /*+ inl_join(i) */ o.id
				from adaptive_single_outer o use index(%s) join adaptive_single_inner i on i.id = o.join_key
				where %s order by %s limit %s`, test.access, test.filter, test.order, test.limit)
			plan := fmt.Sprint(tk.MustQuery("explain format = 'brief' " + sql).Rows())
			require.Contains(t, plan, "IndexJoin")
			require.Contains(t, plan, test.reader+"(Build)")
			require.Regexp(t, test.scan+`.*keep order:true`, plan)

			tk.MustExec("set tidb_enable_adaptive_limit_scan = off")
			tk.MustQuery(sql).Check(test.rows)
			require.NotContains(t, fmt.Sprint(tk.MustQuery("explain analyze "+sql).Rows()), "adaptive:{")
			tk.MustExec("set tidb_enable_adaptive_limit_scan = on")
			tk.MustQuery(sql).Check(test.rows)
			analyze := fmt.Sprint(tk.MustQuery("explain analyze " + sql).Rows())
			require.Regexp(t, `adaptive:\{outer:[0-9]+/[0-9]+, outstanding:[0-9]+, blocked:[^}]+\}`, analyze)
		})
	}

	t.Run("one empty outer batch", func(t *testing.T) {
		tk.MustExec("set tidb_enable_adaptive_limit_scan = on")
		sql := `select /*+ inl_join(i) */ o.id from adaptive_single_outer o use index(primary)
			join adaptive_single_inner i on i.id = o.join_key where o.id between 3 and 5 order by o.id limit 1`
		tk.MustQuery(sql).Check(testkit.Rows("4"))
		analyze := fmt.Sprint(tk.MustQuery("explain analyze " + sql).Rows())
		require.Contains(t, analyze, "adaptive:{outer:2/2, outstanding:0,")
	})

	var outerValues []string
	for id := 7; id <= 128; id++ {
		outerValues = append(outerValues, fmt.Sprintf("(%d,%d,%d)", id, id+100, id+100))
	}
	tk.MustExec("insert into adaptive_single_outer values " + strings.Join(outerValues, ","))
	tk.MustExec("insert into adaptive_single_inner values (228,128)")
	sparse := `select /*+ inl_join(i) */ o.id from adaptive_single_outer o use index(primary)
		join adaptive_single_inner i on i.id = o.join_key where o.id between 7 and 128 order by o.id limit 1`
	tk.MustExec("prepare single_read from '" + sparse + "'")
	for _, state := range []string{"on", "off", "on"} {
		tk.MustExec("set tidb_enable_adaptive_limit_scan = " + state)
		tk.MustQuery("execute single_read").Check(testkit.Rows("128"))
	}
	tk.MustQuery(strings.Replace(sparse, "7 and 128", "7 and 127", 1)).Check(testkit.Rows())
	require.Contains(t, fmt.Sprint(tk.MustQuery("explain analyze "+sparse).Rows()), "adaptive:{outer:")
	unordered := strings.Replace(sparse, "order by o.id ", "", 1)
	require.NotContains(t, fmt.Sprint(tk.MustQuery("explain analyze "+unordered).Rows()), "adaptive:{")

	tk.MustExec("create table adaptive_single_multi (id int primary key, join_key bigint, key idx_join_key(join_key))")
	tk.MustExec("insert into adaptive_single_multi values (1,101),(2,101),(3,102)")
	oneToMany := `select /*+ inl_join(i) */ o.id from adaptive_single_outer o use index(primary)
		join adaptive_single_multi i use index(idx_join_key) on i.join_key = o.join_key
		where o.id between 1 and 3 order by o.id limit 2 offset 1`
	tk.MustQuery(oneToMany).Check(testkit.Rows("1", "2"))
	require.Contains(t, fmt.Sprint(tk.MustQuery("explain analyze "+oneToMany).Rows()), "adaptive:{outer:")

	leftJoin := `select /*+ inl_join(i) */ o.id from adaptive_single_outer o use index(primary)
		left join adaptive_single_multi i use index(idx_join_key) on i.join_key = o.join_key
		where o.id between 1 and 3 order by o.id limit 2 offset 2`
	tk.MustQuery(leftJoin).Check(testkit.Rows("2", "3"))
	leftPlan := fmt.Sprint(tk.MustQuery("explain format = 'brief' " + leftJoin).Rows())
	require.Contains(t, leftPlan, "Limit(Build)")
	require.NotContains(t, fmt.Sprint(tk.MustQuery("explain analyze "+leftJoin).Rows()), "adaptive:{")

	t.Run("nested index joins", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table adaptive_nested_a (id bigint primary key clustered, keep int not null)")
		tk.MustExec("create table adaptive_nested_b (id bigint primary key clustered, keep int not null)")
		var aValues, bValues []string
		for id := 101; id <= 228; id++ {
			// The first join keeps every second outer row and the second join every third.
			aValues = append(aValues, fmt.Sprintf("(%d,%d)", id, id%2))
			bValues = append(bValues, fmt.Sprintf("(%d,%d)", id, id%3))
		}
		tk.MustExec("insert into adaptive_nested_a values " + strings.Join(aValues, ","))
		tk.MustExec("insert into adaptive_nested_b values " + strings.Join(bValues, ","))
		adaptiveStats := regexp.MustCompile(`adaptive:\{outer:[0-9]+/[0-9]+, outstanding:[0-9]+, blocked:[^}]+\}`)
		nested := `select /*+ leading(o, a, b) inl_join(a, b) */ o.id from adaptive_single_outer o use index(primary)
			join adaptive_nested_a a on a.id = o.join_key join adaptive_nested_b b on b.id = o.join_key
			where o.id between 1 and 128 and a.keep = 0 and b.keep = %s order by o.id limit %s`
		for _, test := range []struct {
			keep, limit string
			rows        [][]any
		}{
			{"0", "3", testkit.Rows("2", "8", "14")},
			{"0", "2 offset 20", testkit.Rows("122", "128")},
			{"0", "100", nil},
			// No row passes the second join, so both joins read their whole input.
			{"7", "3", testkit.Rows()},
		} {
			sql := fmt.Sprintf(nested, test.keep, test.limit)
			plan := fmt.Sprint(tk.MustQuery("explain format = 'brief' " + sql).Rows())
			require.Contains(t, plan, "IndexJoin(Build)")
			require.Regexp(t, `TableRangeScan.*table:o.*keep order:true`, plan)
			tk.MustExec("set tidb_enable_adaptive_limit_scan = off")
			expected := tk.MustQuery(sql).Rows()
			if test.rows != nil {
				tk.MustQuery(sql).Check(test.rows)
			}
			require.NotContains(t, fmt.Sprint(tk.MustQuery("explain analyze "+sql).Rows()), "adaptive:{")
			tk.MustExec("set tidb_enable_adaptive_limit_scan = on")
			tk.MustQuery(sql).Check(expected)
			// Both the join under the Limit and the join feeding it are admitted.
			analyze := fmt.Sprint(tk.MustQuery("explain analyze " + sql).Rows())
			require.Len(t, adaptiveStats.FindAllString(analyze, -1), 2, analyze)
		}

		tk.MustExec("set tidb_enable_adaptive_limit_scan = on")
		sql := fmt.Sprintf(nested, "0", "3")
		tk.MustExec("prepare nested_read from '" + strings.ReplaceAll(sql, "'", "''") + "'")
		for range 3 {
			tk.MustQuery("execute nested_read").Check(testkit.Rows("2", "8", "14"))
		}
		// The joins below stop early: far fewer outer rows are admitted than the 128 available.
		analyze := fmt.Sprint(tk.MustQuery("explain analyze " + sql).Rows())
		for _, stats := range adaptiveStats.FindAllStringSubmatch(analyze, -1) {
			var fetched, consumed int
			_, err := fmt.Sscanf(stats[0], "adaptive:{outer:%d/%d", &fetched, &consumed)
			require.NoError(t, err)
			require.Less(t, fetched, 64, analyze)
		}

		// Every join of a deeper chain is admitted.
		threeJoins := `select /*+ leading(o, a, b, c) inl_join(a, b, c) */ o.id from adaptive_single_outer o use index(primary)
			join adaptive_nested_a a on a.id = o.join_key join adaptive_nested_b b on b.id = o.join_key
			join adaptive_single_inner c on c.id = o.join_key
			where o.id between 1 and 128 and a.keep = 0 and b.keep = 0 order by o.id limit 2`
		tk.MustExec("set tidb_enable_adaptive_limit_scan = off")
		expected := tk.MustQuery(threeJoins).Rows()
		require.Len(t, expected, 2)
		tk.MustExec("set tidb_enable_adaptive_limit_scan = on")
		tk.MustQuery(threeJoins).Check(expected)
		require.Len(t, adaptiveStats.FindAllString(fmt.Sprint(tk.MustQuery("explain analyze "+threeJoins).Rows()), -1), 3)

		// A nested join that does not keep its outer order leaves the whole chain unchanged.
		hashNested := strings.Replace(sql, "inl_join(a, b)", "inl_hash_join(a) inl_join(b)", 1)
		tk.MustQuery(hashNested).Check(testkit.Rows("2", "8", "14"))
		require.NotContains(t, fmt.Sprint(tk.MustQuery("explain analyze "+hashNested).Rows()), "adaptive:{")
	})
}

func TestAdaptiveLimitDirectIndexLookUpExecution(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create table adaptive_direct_lookup (
		id int primary key, order_key int not null, filter_col int not null,
		payload varchar(32), key idx_order_key(order_key))`)
	values := make([]string, 0, 128)
	for i := 1; i <= 128; i++ {
		filterCol := 0
		if i == 1 || i == 3 || i == 6 || i == 9 || i == 12 || i%16 == 0 {
			filterCol = 1
		}
		values = append(values, fmt.Sprintf("(%d,%d,%d,'payload_%d')", i, i, filterCol, i))
	}
	tk.MustExec("insert into adaptive_direct_lookup values " + strings.Join(values, ","))
	tk.MustExec("set tidb_index_lookup_size = 32")
	tk.MustExec("set tidb_index_lookup_concurrency = 2")
	tk.MustExec("set tidb_init_chunk_size = 32")
	tk.MustExec("set tidb_max_chunk_size = 32")

	sql := `select order_key, payload
		from adaptive_direct_lookup use index(idx_order_key)
		where order_key between 1 and 128 and filter_col = 1
		order by order_key limit 4`
	plan := fmt.Sprint(tk.MustQuery("explain " + sql).Rows())
	require.Contains(t, plan, "IndexLookUp")
	require.Contains(t, plan, "Selection")
	require.Contains(t, plan, "keep order:true")

	tk.MustExec("set tidb_enable_adaptive_limit_scan = on")
	onRows := tk.MustQuery(sql).Rows()
	require.Equal(t, testkit.Rows(
		"1 payload_1", "3 payload_3", "6 payload_6", "9 payload_9",
	), onRows)
	onAnalyze := fmt.Sprint(tk.MustQuery("explain analyze " + sql).Rows())
	require.Contains(t, onAnalyze, "adaptive:{lookup:")
	require.NotContains(t, onAnalyze, "outer:")
	require.Regexp(t, `adaptive:\{lookup:[0-9]+/[0-9]+, outstanding:[0-9]+, blocked:[^}]+\}`, onAnalyze)

	pagingSQL := `select order_key, payload
		from adaptive_direct_lookup use index(idx_order_key)
		where order_key between 1 and 128 and filter_col >= 0
		order by order_key limit 1`
	pagingPlan := fmt.Sprint(tk.MustQuery("explain " + pagingSQL).Rows())
	require.Contains(t, pagingPlan, "IndexLookUp")
	require.Contains(t, pagingPlan, "Selection")
	require.Contains(t, pagingPlan, "keep order:true")
	require.Equal(t, testkit.Rows("1 payload_1"), tk.MustQuery(pagingSQL).Rows())
	pagingAnalyze := fmt.Sprint(tk.MustQuery("explain analyze " + pagingSQL).Rows())
	require.Contains(t, pagingAnalyze, "adaptive:{lookup:1/1, outstanding:0,")

	offsetSQL := strings.Replace(sql, "limit 4", "limit 2, 2", 1)
	require.Equal(t, testkit.Rows("6 payload_6", "9 payload_9"), tk.MustQuery(offsetSQL).Rows())
	emptySQL := strings.Replace(sql, "filter_col = 1", "filter_col = 2", 1)
	tk.MustQuery(emptySQL).Check(testkit.Rows())
	require.Contains(t, fmt.Sprint(tk.MustQuery("explain analyze "+emptySQL).Rows()), "adaptive:{lookup:")
	largeLimitSQL := strings.Replace(sql, "limit 4", "limit 100", 1)
	largeLimitRows := tk.MustQuery(largeLimitSQL).Rows()
	require.Len(t, largeLimitRows, 13)

	tk.MustExec("set tidb_enable_adaptive_limit_scan = off")
	require.Equal(t, onRows, tk.MustQuery(sql).Rows())
	require.Equal(t, testkit.Rows("1 payload_1"), tk.MustQuery(pagingSQL).Rows())
	require.Equal(t, testkit.Rows("6 payload_6", "9 payload_9"), tk.MustQuery(offsetSQL).Rows())
	tk.MustQuery(emptySQL).Check(testkit.Rows())
	require.Equal(t, largeLimitRows, tk.MustQuery(largeLimitSQL).Rows())
	require.NotContains(t, fmt.Sprint(tk.MustQuery("explain analyze "+sql).Rows()), "adaptive:{")
}

func TestIndexLookUpStats(t *testing.T) {
	stats := &executor.IndexLookUpRunTimeStats{
		FetchHandleTotal:         int64(5 * time.Second),
		FetchHandle:              int64(2 * time.Second),
		TaskWait:                 int64(2 * time.Second),
		TableRowScan:             int64(2 * time.Second),
		TableTaskNum:             2,
		Concurrency:              1,
		NextWaitIndexScan:        time.Second,
		NextWaitTableLookUpBuild: 2 * time.Second,
		NextWaitTableLookUpResp:  3 * time.Second,
	}
	require.Equal(t, "index_task: {total_time: 5s, fetch_handle: 2s, build: 1s, wait: 2s}"+
		", table_task: {total_time: 2s, num: 2, concurrency: 1}"+
		", next: {wait_index: 1s, wait_table_lookup_build: 2s, wait_table_lookup_resp: 3s}", stats.String())
	require.Equal(t, stats.Clone().String(), stats.String())
	stats.Merge(stats.Clone())
	require.Equal(t, "index_task: {total_time: 10s, fetch_handle: 4s, build: 2s, wait: 4s}"+
		", table_task: {total_time: 4s, num: 4, concurrency: 1}"+
		", next: {wait_index: 2s, wait_table_lookup_build: 4s, wait_table_lookup_resp: 6s}", stats.String())
}

func TestPartitionTableIndexJoinIndexLookUp(t *testing.T) {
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
		result := tk.MustQuery("select t1.* from tnormal t1, tnormal t2 use index(a) where t1.a=t2.b and " + cond).Sort().Rows()
		tk.MustQuery("select /*+ TIDB_INLJ(t1, t2) */ t1.* from t t1, t t2 use index(a) where t1.a=t2.b and " + cond).Sort().Check(result)
	}
}

func TestCoprocessorPagingSize(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test")
	tk.MustExec("create table t_paging (a int, b int, key(a), key(b))")
	nRows := 512
	values := make([]string, 0, nRows)
	for range nRows {
		values = append(values, fmt.Sprintf("(%v, %v)", rand.Intn(nRows), rand.Intn(nRows)))
	}
	tk.MustExec(fmt.Sprintf("insert into t_paging values %v", strings.Join(values, ", ")))
	tk.MustQuery("select @@tidb_min_paging_size").Check(testkit.Rows(strconv.FormatUint(paging.MinPagingSize, 10)))

	// Enable the coprocessor paging protocol.
	tk.MustExec("set @@tidb_enable_paging = on")

	// When the min paging size is small, we need more RPC roundtrip!
	// Check 'rpc_num' in the execution information
	//
	// mysql> explain analyze select * from t_paging;
	// +--------------------+----------+-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
	// | id                 |task      | execution info                                                                                                                                                                                                        |
	// +--------------------+----------+-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
	// | TableReader_5      |root      | time:7.27ms, loops:2, cop_task: {num: 10, max: 1.57ms, min: 313.3µs, avg: 675.9µs, p95: 1.57ms, tot_proc: 2ms, copr_cache_hit_ratio: 0.00, distsql_concurrency: 15}, rpc_info:{Cop:{num_rpc:10, total_time:6.69ms}}   |
	// | └─TableFullScan_4  |cop[tikv] | tikv_task:{proc max:1.48ms, min:294µs, avg: 629µs, p80:1.21ms, p95:1.48ms, iters:0, tasks:10}                                                                                                                         |
	// +--------------------+----------+-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
	// 2 rows in set (0.01 sec)

	getRPCNumFromExplain := func(rows [][]any) (res uint64) {
		re := regexp.MustCompile("num_rpc:([0-9]+)")
		for _, row := range rows {
			buf := bytes.NewBufferString("")
			_, _ = fmt.Fprintf(buf, "%s\n", row)
			if matched := re.FindStringSubmatch(buf.String()); matched != nil {
				require.Equal(t, len(matched), 2)
				c, err := strconv.ParseUint(matched[1], 10, 64)
				require.NoError(t, err)
				return c
			}
		}
		return res
	}

	// This is required here because only the chunk encoding collect the execution information and contains 'rpc_num'.
	tk.MustExec("set @@tidb_enable_chunk_rpc = on")

	tk.MustExec("set @@tidb_min_paging_size = 1")
	rows := tk.MustQuery("explain analyze select * from t_paging").Rows()
	rpcNum := getRPCNumFromExplain(rows)
	require.Greater(t, rpcNum, uint64(2))

	tk.MustExec("set @@tidb_min_paging_size = 1000")
	rows = tk.MustQuery("explain analyze select * from t_paging").Rows()
	rpcNum = getRPCNumFromExplain(rows)
	require.Equal(t, rpcNum, uint64(1))
}

func TestAdaptiveClosestRead(t *testing.T) {
	if kerneltype.IsNextGen() {
		t.Skip("tidb_replica_read closest-adaptive is not supported in next generation")
	}
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`set @@tidb_enable_non_prepared_plan_cache=0`) // affect this UT
	tk.MustExec("drop table if exists t")
	// the avg row size is more accurate in check_rpc mode when unistre is used.
	// See: https://github.com/pingcap/tidb/issues/31744#issuecomment-1016309883
	tk.MustExec("set @@tidb_enable_chunk_rpc = '1'")
	tk.MustExec("set @@tidb_opt_projection_push_down = '0'")

	readCounter := func(counter prometheus.Counter) float64 {
		var metric dto.Metric
		require.Nil(t, counter.Write(&metric))
		return metric.Counter.GetValue()
	}

	checkMetrics := func(q string, hit, miss int) {
		beforeHit := readCounter(metrics.DistSQLCoprClosestReadCounter.WithLabelValues("hit"))
		beforeMiss := readCounter(metrics.DistSQLCoprClosestReadCounter.WithLabelValues("miss"))
		tk.MustQuery(q)
		afterHit := readCounter(metrics.DistSQLCoprClosestReadCounter.WithLabelValues("hit"))
		afterMiss := readCounter(metrics.DistSQLCoprClosestReadCounter.WithLabelValues("miss"))
		require.Equal(t, hit, int(afterHit-beforeHit), "exec query '%s' check hit failed", q)
		require.Equal(t, miss, int(afterMiss-beforeMiss), "exec query '%s' check miss failed", q)
	}

	tk.MustExec("create table t(id int primary key, s varchar(8), p varchar(16));")
	tk.MustExec("insert into t values (1, '00000001', '0000000000000001'), (2, '00000003', '0000000000000002'), (3, '00000011', '0000000000000003');")
	tk.MustExec("analyze table t all columns;")

	tk.MustExec("set @@tidb_partition_prune_mode  ='static';")
	tk.MustExec("set tidb_replica_read = 'closest-adaptive';")
	tk.MustExec("set tidb_adaptive_closest_read_threshold = 25;")

	// table reader
	// estimate cost is 19
	checkMetrics("select s from t where id >= 1 and id < 2;", 0, 1)
	// estimate cost is 37
	checkMetrics("select * from t where id >= 1 and id < 2;", 1, 0)
	tk.MustExec("set tidb_adaptive_closest_read_threshold = 50;")
	checkMetrics("select * from t where id >= 1 and id < 2;", 0, 1)
	// estimate cost is 74
	checkMetrics("select * from t where id >= 1 and id <= 2;", 1, 0)

	partitionDef := "PARTITION BY RANGE (id) (PARTITION p0 VALUES LESS THAN (3), PARTITION p3 VALUES LESS THAN MAXVALUE);"

	// test TableReader with partition
	tk.MustExec("set tidb_adaptive_closest_read_threshold = 30;")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(id int primary key, s varchar(8), p varchar(16)) " + partitionDef)
	tk.MustExec("insert into t values (1, '00000001', '0000000000000001'), (2, '00000003', '0000000000000002'), (3, '00000011', '0000000000000003'), (4, '00000044', '0000000000000004');")
	tk.MustExec("analyze table t all columns;")
	// estimate cost is 38
	checkMetrics("select s from t where id >= 1 and id < 3;", 1, 0)
	// each of the 2 cop requests has the estimate of the query above
	checkMetrics("select s from t where id >= 2 and id < 4;", 2, 0)

	// index reader
	tk.MustExec("drop table if exists t;")
	tk.MustExec("create table t (id int, s varchar(8), p varchar(8), key `idx_s_p`(`s`, `p`));")
	tk.MustExec("insert into t values (1, 'test1000', '11111111'), (2, 'test2000', '11111111');")
	tk.MustExec("analyze table t all columns;")
	// avg row size = 27.91
	checkMetrics("select p from t where s >= 'test' and s < 'test11'", 0, 1)
	checkMetrics("select p from t where s >= 'test' and s < 'test22'", 1, 0)

	// index reader with partitions
	tk.MustExec("set tidb_adaptive_closest_read_threshold = 30;")
	tk.MustExec("drop table if exists t;")
	tk.MustExec("create table t (v int, id int, p varchar(8), key `idx_id_p`(`id`, `p`)) " + partitionDef)
	tk.MustExec("insert into t values (1, 1, '11111111'), (2, 2, '22222222'), (3, 3, '33333333'), (4, 4, '44444444');")
	tk.MustExec("analyze table t all columns;")
	// avg row size = 19
	checkMetrics("select p from t where id >= 1 and id < 3", 1, 0)
	checkMetrics("select p from t where id >= 2 and id < 4", 0, 2)
	checkMetrics("select p from t where id >= 1 and id < 4", 1, 1)

	// index lookup reader
	tk.MustExec("drop table if exists t;")
	tk.MustExec("create table t (id int, s varchar(8), p varchar(50), key `idx_s`(`s`));")
	str := "this_is_a_string_with_length_of_50________________"
	tk.MustExec(fmt.Sprintf("insert into t values (1, 'test1000', '%s'), (2, 'test2000', '%s');", str, str))
	tk.MustExec("analyze table t all columns;")
	tk.MustExec("set tidb_adaptive_closest_read_threshold = 80;")
	// IndexReader cost is 22, TableReader cost (1 row) is 67
	checkMetrics("select/*+ FORCE_INDEX(t, idx_s) */ p from t where s >= 'test' and s < 'test11'", 0, 2)
	tk.MustExec("set tidb_adaptive_closest_read_threshold = 100;")
	checkMetrics("select/*+ FORCE_INDEX(t, idx_s) */ p from t where s >= 'test' and s < 'test22'", 1, 1)

	// index merge reader
	tk.MustExec("drop table if exists t;")
	// use int field to avoid the planer estimation with big random fluctuation.
	tk.MustExec("create table t (id int, v bigint not null, s1 int not null, s2 int not null, key `idx_v_s1`(`s1`, `v`), key `idx_s2`(`s2`));")
	tk.MustExec("insert into t values (1, 1,  1, 1), (2, 2, 2, 2), (3, 3, 3, 3);")
	tk.MustExec("analyze table t all columns;")
	tk.MustExec("set tidb_adaptive_closest_read_threshold = 30;")
	// 2 IndexScan with cost 19/56, 2 TableReader with cost 32.5/65.
	checkMetrics("select/* +USE_INDEX_MERGE(t) */ id from t use index(`idx_v_s1`) use index(idx_s2) where (s1 < 3 and v > 0) or s2 = 3;", 3, 1)
}

func TestCoprocessorPagingReqKeyRangeSorted(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/store/copr/checkKeyRangeSortedForPaging", "return"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/store/copr/checkKeyRangeSortedForPaging"))
	}()

	tk.MustExec("use test")
	tk.MustExec("CREATE TABLE `UK_COLLATION19523` (" +
		"`COL1` binary(1) DEFAULT NULL," +
		"`COL2` varchar(20) COLLATE utf8_general_ci DEFAULT NULL," +
		"`COL4` datetime DEFAULT NULL," +
		"`COL3` bigint(20) DEFAULT NULL," +
		"`COL5` float DEFAULT NULL," +
		"UNIQUE KEY `U_COL1` (`COL1`)" +
		") ENGINE=InnoDB DEFAULT CHARSET=utf8 COLLATE=utf8_general_ci")

	tk.MustExec("prepare stmt from 'SELECT/*+ HASH_JOIN(t1, t2) */ * FROM UK_COLLATION19523 t1 JOIN UK_COLLATION19523 t2 ON t1.col1 > t2.col1 WHERE t1.col1 IN (?, ?, ?) AND t2.col1 < ?;';")
	tk.MustExec("set @a=0x4F, @b=0xF8, @c=NULL, @d=0xBF;")
	tk.MustExec("execute stmt using @a,@b,@c,@d;")
	tk.MustExec("set @a=0x00, @b=0xD2, @c=9179987834981541375, @d=0xF8;")
	tk.MustExec("execute stmt using @a,@b,@c,@d;")

	tk.MustExec("CREATE TABLE `IDT_COLLATION26873` (" +
		"`COL1` varbinary(20) DEFAULT NULL," +
		"`COL2` varchar(20) COLLATE utf8_general_ci DEFAULT NULL," +
		"`COL4` datetime DEFAULT NULL," +
		"`COL3` bigint(20) DEFAULT NULL," +
		"`COL5` float DEFAULT NULL," +
		"KEY `U_COL1` (`COL1`))")
	tk.MustExec("prepare stmt from 'SELECT/*+ INL_JOIN(t1, t2) */ t2.* FROM IDT_COLLATION26873 t1 LEFT JOIN IDT_COLLATION26873 t2 ON t1.col1 = t2.col1 WHERE t1.col1 < ? AND t1.col1 IN (?, ?, ?);';")
	tk.MustExec("set @a=NULL, @b=NULL, @c=NULL, @d=NULL;")
	tk.MustExec("execute stmt using @a,@b,@c,@d;")
	tk.MustExec("set @a=0xE3253A6AC72A3A168EAF0E34A4779A947872CCCD, @b=0xD67BB26504EE152C2C356D7F6CAD897F03462963, @c=NULL, @d=0xDE735FEB375A4CF33479A39CA925470BFB229DB4;")
	tk.MustExec("execute stmt using @a,@b,@c,@d;")
	tk.MustExec("set @a=2606738829406840179, @b=1468233589368287363, @c=5174008984061521089, @d=7727946571160309462;")
	tk.MustExec("execute stmt using @a,@b,@c,@d;")
	tk.MustExec("set @a=0xFCABFE6198B6323EE8A46247EDD33830453B1BDE, @b=NULL, @c=6864108002939154648, @d=0xFCABFE6198B6323EE8A46247EDD33830453B1BDE;")
	tk.MustExec("execute stmt using @a,@b,@c,@d;")
	tk.MustExec("set @a=0xFCABFE6198B6323EE8A46247EDD33830453B1BDE, @b=0xFCABFE6198B6323EE8A46247EDD33830453B1BDE, @c=0xFCABFE6198B6323EE8A46247EDD33830453B1BDE, @d=0xFCABFE6198B6323EE8A46247EDD33830453B1BDE;")
	tk.MustExec("execute stmt using @a,@b,@c,@d;")

	tk.MustExec("CREATE TABLE `PK_SNPRE10114` (" +
		"`COL1` varbinary(10) NOT NULL DEFAULT 'S'," +
		"`COL2` varchar(20) DEFAULT NULL," +
		"`COL4` datetime DEFAULT NULL," +
		"`COL3` bigint(20) DEFAULT NULL," +
		"`COL5` float DEFAULT NULL," +
		"PRIMARY KEY (`COL1`) CLUSTERED)")
	tk.MustExec(`prepare stmt from 'SELECT * FROM PK_SNPRE10114 WHERE col1 IN (?, ?, ?) AND (col2 IS NULL OR col2 IN (?, ?)) AND (col3 IS NULL OR col4 IS NULL);';`)
	tk.MustExec(`set @a=0x0D5BDAEB79074756F203, @b=NULL, @c=0x6A911AAAC728F1ED3B4F, @d="鏖秿垙麜濇凗辯Ũ卮伄幖轒ƀ漭蝏雓轊恿磔徵", @e="訇廵纹髺釖寒近槩靏詗膦潳陒錃粓悧闒摔)乀";`)
	tk.MustExec(`execute stmt using @a,@b,@c,@d,@e;`)
	tk.MustExec(`set @a=7775448739068993371, @b=5641728652098016210, @c=6774432238941172824, @d="HqpP5rN", @e="8Fy";`)
	tk.MustExec(`execute stmt using @a,@b,@c,@d,@e;`)
	tk.MustExec(`set @a=0x61219F79C90D3541F70E, @b=5501707547099269248, @c=0xEC43EFD30131DEA2CB8B, @d="呣丼蒢咿卻鹻铴础湜僂頃ǆ縍套衞陀碵碼幓9", @e="鹹楞睕堚尛鉌翡佾搁紟精廬姆燵藝潐楻翇慸嵊";`)
	tk.MustExec(`execute stmt using @a,@b,@c,@d,@e;`)
}

func TestCoprocessorBatchByStore(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test")
	tk.MustExec("drop table if exists t, t1")
	tk.MustExec("create table t(id int primary key, c1 int, c2 int, key i(c1))")
	tk.MustExec(`create table t1(id int primary key, c1 int, c2 int, key i(c1)) partition by range(id) (
    	partition p0 values less than(10000),
    	partition p1 values less than (50000),
    	partition p2 values less than (100000))`)
	for i := range 10 {
		tk.MustExec("insert into t values(?, ?, ?)", i*10000, i*10000, i%2)
		tk.MustExec("insert into t1 values(?, ?, ?)", i*10000, i*10000, i%2)
	}
	tk.MustQuery("split table t between (0) and (100000) regions 20").Check(testkit.Rows("20 1"))
	tk.MustQuery("split table t1 between (0) and (100000) regions 20").Check(testkit.Rows("60 1"))
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/store/copr/setRangesPerTask", "return(1)"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/store/copr/setRangesPerTask"))
	}()
	ranges := []string{
		"(c1 >= 0 and c1 < 5000)",
		"(c1 >= 10000 and c1 < 15000)",
		"(c1 >= 20000 and c1 < 25000)",
		"(c1 >= 30000 and c1 < 35000)",
		"(c1 >= 40000 and c1 < 45000)",
		"(c1 >= 50000 and c1 < 55000)",
		"(c1 >= 60000 and c1 < 65000)",
		"(c1 >= 70000 and c1 < 75000)",
		"(c1 >= 80000 and c1 < 85000)",
		"(c1 >= 90000 and c1 < 95000)",
	}
	evenRows := testkit.Rows("0 0 0", "20000 20000 0", "40000 40000 0", "60000 60000 0", "80000 80000 0")
	oddRows := testkit.Rows("10000 10000 1", "30000 30000 1", "50000 50000 1", "70000 70000 1", "90000 90000 1")
	reverseOddRows := testkit.Rows("90000 90000 1", "70000 70000 1", "50000 50000 1", "30000 30000 1", "10000 10000 1")
	for _, table := range []string{"t", "t1"} {
		baseSQL := fmt.Sprintf("select * from %s force index(i) where id < 100000 and (%s)", table, strings.Join(ranges, " or "))
		for _, paging := range []string{"on", "off"} {
			tk.MustExec("set session tidb_enable_paging=?", paging)
			for size := range 10 {
				tk.MustExec("set session tidb_store_batch_size=?", size)
				tk.MustQuery(baseSQL + " and c2 = 0").Sort().Check(evenRows)
				tk.MustQuery(baseSQL + " and c2 = 1").Sort().Check(oddRows)
				tk.MustQuery(baseSQL + " and c2 = 0 order by c1 asc").Check(evenRows)
				tk.MustQuery(baseSQL + " and c2 = 1 order by c1 desc").Check(reverseOddRows)
				// every batched task will get region error and fallback.
				require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/store/copr/batchCopRegionError", "return"))
				tk.MustQuery(baseSQL + " and c2 = 0").Sort().Check(evenRows)
				tk.MustQuery(baseSQL + " and c2 = 1").Sort().Check(oddRows)
				tk.MustQuery(baseSQL + " and c2 = 0 order by c1 asc").Check(evenRows)
				tk.MustQuery(baseSQL + " and c2 = 1 order by c1 desc").Check(reverseOddRows)
				require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/store/copr/batchCopRegionError"))
			}
		}
	}
}

func TestCoprCacheWithoutExecutionInfo(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk1 := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(id int)")
	tk.MustExec("insert into t values(1), (2), (3)")

	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/store/mockstore/unistore/cophandler/mockCopCacheInUnistore", `return(123)`))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/store/mockstore/unistore/cophandler/mockCopCacheInUnistore"))
	}()

	defer tk.MustExec("set @@tidb_enable_collect_execution_info=1")
	ctx := context.WithValue(context.Background(), "CheckSelectRequestHook", func(_ *kv.Request) {
		tk1.MustExec("set @@tidb_enable_collect_execution_info=0")
	})
	tk.MustQuery("select * from t").Check(testkit.Rows("1", "2", "3"))
	tk.MustQueryWithContext(ctx, "select * from t").Check(testkit.Rows("1", "2", "3"))
}

func TestIndexLookUpPushDownCopTask(t *testing.T) {
	// ensure cop-cache is enabled by default
	defer config.RestoreFunc()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.TiKVClient.CoprCache.CapacityMB = 100
	})
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(id int primary key, a int, b int, index a(a))")
	tk.MustExec("insert into t values(1,10,100),(2,20,200),(3,30,300)")
	tk.MustExec("set @@tidb_session_alias='test_index_lookup_push_down_cop'")
	// ensure paging is enabled by default
	tk.MustExec("set @@tidb_enable_paging=1")

	mustQueryWithCheck := func(sql string) *testkit.Result {
		var mu sync.Mutex
		reqParams := make([][]any, 0, 1)
		require.NoError(t, failpoint.EnableCall("github.com/pingcap/tidb/pkg/store/copr/onBeforeSendReqCtx", func(req *tikvrpc.Request) {
			copReq := req.Req.(*coprocessor.Request)
			if copReq.ConnectionAlias != "test_index_lookup_push_down_cop" {
				return
			}
			mu.Lock()
			defer mu.Unlock()
			reqParams = append(reqParams, []any{
				copReq.PagingSize,
				copReq.IsCacheEnabled,
			})
		}))
		defer func() {
			require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/store/copr/onBeforeSendReqCtx"))
		}()
		result := tk.MustQuery(sql)
		mu.Lock()
		defer mu.Unlock()
		// For index lookup push down rows, paging and cop-cache should be disabled
		require.Equal(t, [][]any{{uint64(0), false}}, reqParams)
		return result
	}

	sql := "select /*+ index_lookup_pushdown(t, a) */ * from t order by id"
	mustQueryWithCheck(sql).Check(testkit.Rows("1 10 100", "2 20 200", "3 30 300"))
	r := mustQueryWithCheck("explain analyze " + sql)
	localIndexLookUpRow := r.Rows()[2]
	require.Contains(t, localIndexLookUpRow[0], "LocalIndexLookUp", r.String())
	require.Equal(t, "3", localIndexLookUpRow[2], r.String())
}

func TestSkipScanCoprocessorRequest(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set session sql_mode = 'ONLY_FULL_GROUP_BY'")
	tk.MustExec("create table skip_idx (a int, b int, n int, key idx(a, b, n))")
	tk.MustExec("create table skip_pk (g int, n int, primary key(g, n) clustered)")
	indexValues := make([]string, 0, 120)
	for i := range 40 {
		n := strconv.Itoa(i)
		if i%2 == 0 {
			n = "null"
		}
		indexValues = append(indexValues, "(null, 1, "+n+")", "(1, 1, null)", fmt.Sprintf("(2, null, %d)", i))
	}
	tk.MustExec("insert into skip_idx values " + strings.Join(indexValues, ","))
	tableValues := make([]string, 0, 120)
	for i := range 120 {
		tableValues = append(tableValues, fmt.Sprintf("(%d, %d)", i%3, i))
	}
	tk.MustExec("insert into skip_pk values " + strings.Join(tableValues, ","))
	tk.MustExec("analyze table skip_idx, skip_pk")

	const sessionAlias = "test_skip_scan_cop"
	const requestHook = "github.com/pingcap/tidb/pkg/store/copr/onBeforeSendReqCtx"
	tk.MustExec("set session tidb_session_alias = '" + sessionAlias + "'")
	queryAndCapture := func(sql string, want []string) [][]byte {
		t.Helper()
		var mu sync.Mutex
		var requests [][]byte
		require.NoError(t, failpoint.EnableCall(requestHook, func(req *tikvrpc.Request) {
			copReq, ok := req.Req.(*coprocessor.Request)
			if !ok || copReq.ConnectionAlias != sessionAlias || copReq.Tp != kv.ReqTypeDAG {
				return
			}
			mu.Lock()
			defer mu.Unlock()
			requests = append(requests, bytes.Clone(copReq.Data))
		}))
		defer func() { require.NoError(t, failpoint.Disable(requestHook)) }()
		tk.MustQuery(sql).Sort().Check(testkit.Rows(want...))
		mu.Lock()
		defer mu.Unlock()
		return requests
	}

	cases := []struct {
		sql        string
		want       []string
		scanType   tipb.ExecType
		prefixCols uint32
		desc       bool
	}{
		{"select /*+ stream_agg() */ a, b, min(n) from skip_idx group by a, b", []string{"1 1 <nil>", "2 <nil> 0", "<nil> 1 1"}, tipb.ExecType_TypeIndexScan, 2, false},
		{"select /*+ stream_agg() */ a, b, max(n) from skip_idx group by a, b", []string{"1 1 <nil>", "2 <nil> 39", "<nil> 1 39"}, tipb.ExecType_TypeIndexScan, 2, true},
		{"select /*+ stream_agg() */ g, min(n) from skip_pk group by g", []string{"0 0", "1 1", "2 2"}, tipb.ExecType_TypeTableScan, 1, false},
		{"select /*+ stream_agg() */ g, max(n) from skip_pk group by g", []string{"0 117", "1 118", "2 119"}, tipb.ExecType_TypeTableScan, 1, true},
	}
	for _, enabled := range []int{1, 0} {
		tk.MustExec(fmt.Sprintf("set session tidb_opt_enable_skip_scan = %d", enabled))
		for _, tc := range cases {
			requests := queryAndCapture(tc.sql, tc.want)
			require.NotEmpty(t, requests, "expected a scan request for %s", tc.sql)
			for _, data := range requests {
				dag := &tipb.DAGRequest{}
				require.NoError(t, dag.Unmarshal(data), "%s", tc.sql)
				require.NotEmpty(t, dag.Executors, "%s", tc.sql)
				scan := dag.Executors[0]
				require.Equal(t, tc.scanType, scan.Tp, "%s", tc.sql)
				var skipScan *tipb.SkipScan
				var desc bool
				if scan.Tp == tipb.ExecType_TypeIndexScan {
					skipScan, desc = scan.IdxScan.SkipScan, scan.IdxScan.Desc
				} else {
					skipScan, desc = scan.TblScan.SkipScan, scan.TblScan.Desc
				}
				if enabled == 0 {
					require.Nil(t, skipScan, "%s", tc.sql)
					continue
				}
				require.NotNil(t, skipScan, "%s", tc.sql)
				require.Equal(t, tc.prefixCols, skipScan.PrefixColumnCount, "%s", tc.sql)
				require.Equal(t, tc.desc, desc, "%s", tc.sql)
			}
		}
	}
}

func TestPartitionIndexLookUpMergeWithSkewedPartitions(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@tidb_partition_prune_mode='dynamic'")
	tk.MustExec("set @@tidb_distsql_scan_concurrency=2")
	// Disable the per-store limiter so this test exercises the merge-sort shared limiter.
	tk.MustExec("set @@tidb_query_cop_store_limit=0")
	tk.MustExec("set @@tidb_enable_collect_execution_info=1")
	tk.MustExec("set @@tidb_max_chunk_size = 64")
	sessionAlias := "test_partition_merge_skew"
	tk.MustExec(fmt.Sprintf("set @@tidb_session_alias='%s'", sessionAlias))

	tk.MustExec("drop table if exists t_partition_merge_skew")
	tk.MustExec("create table t_partition_merge_skew(a int, b int, p int, key idx_a(a)) partition by hash(p) partitions 100")

	// Build skewed rows:
	// - partition p=0 has many small `a` values (hot partition for top-N)
	// - other partitions have larger `a` values (cold partitions)
	const hotRows = 1000
	const coldRowsPerPartition = 100
	const partitionCount = 100
	const coldPartitions = partitionCount - 1
	const totalRows = hotRows + coldPartitions*coldRowsPerPartition

	values := make([]string, 0, totalRows)
	for a := range hotRows {
		values = append(values, fmt.Sprintf("(%d, %d, 0)", a, a%23))
	}
	for p := 1; p < partitionCount; p++ {
		for i := range coldRowsPerPartition {
			a := 1000000 + p*10000 + i
			values = append(values, fmt.Sprintf("(%d, %d, %d)", a, a%29, p))
		}
	}
	require.Len(t, values, totalRows)
	tk.MustExec("insert into t_partition_merge_skew values " + strings.Join(values, ","))

	sql := "select b from t_partition_merge_skew force index(idx_a) where a >= 0 order by a limit 3000"
	plan := tk.MustQuery("explain format = 'brief' " + sql).String()
	require.Contains(t, plan, "IndexLookUp")

	isIndexScanReq := func(req *tikvrpc.Request) bool {
		copReq, ok := req.Req.(*coprocessor.Request)
		if !ok || copReq.ConnectionAlias != sessionAlias {
			return false
		}
		dagReq := &tipb.DAGRequest{}
		if err := dagReq.Unmarshal(copReq.Data); err != nil {
			return false
		}
		hasIndexScan := false
		for _, exec := range dagReq.Executors {
			switch exec.Tp {
			case tipb.ExecType_TypeIndexScan:
				hasIndexScan = true
			case tipb.ExecType_TypeTableScan, tipb.ExecType_TypePartitionTableScan:
				return false
			}
		}
		return hasIndexScan
	}

	var indexScanReqCount int64
	var active int64
	var maxActive int64
	require.NoError(t, failpoint.EnableCall("github.com/pingcap/tidb/pkg/store/copr/onBeforeSendReqCtx", func(req *tikvrpc.Request) {
		if !isIndexScanReq(req) {
			return
		}
		atomic.AddInt64(&indexScanReqCount, 1)
		cur := atomic.AddInt64(&active, 1)
		for {
			old := atomic.LoadInt64(&maxActive)
			if cur <= old || atomic.CompareAndSwapInt64(&maxActive, old, cur) {
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
		atomic.AddInt64(&active, -1)
	}))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/store/copr/onBeforeSendReqCtx"))
	}()

	// Force disable cop lite worker so all cop requests go through the regular sender path.
	require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/distsql/TryCopLiteWorker", "return(1)"))
	defer func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/tidb/pkg/distsql/TryCopLiteWorker"))
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	rows := tk.MustQueryWithContext(ctx, sql).Rows()
	require.Len(t, rows, 3000)
	require.Greater(t, atomic.LoadInt64(&indexScanReqCount), int64(1))
	require.GreaterOrEqual(t, atomic.LoadInt64(&maxActive), int64(1))
	require.LessOrEqual(t, atomic.LoadInt64(&maxActive), int64(8))
}
