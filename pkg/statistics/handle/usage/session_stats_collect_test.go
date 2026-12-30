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

package usage_test

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/statistics/handle/storage"
	"github.com/pingcap/tidb/pkg/statistics/handle/usage"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/stretchr/testify/require"
)

// Test that first-time predicate usage creates a row with last_used_at set (NULL -> value).
func TestPredicateUsage_FirstTouchCreatesRow(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (a int, b int)")

	// trigger predicate usage on column a
	tk.MustQuery("select * from t where a > 0").Check(testkit.Rows())
	require.NoError(t, dom.StatsHandle().Usage().DumpColStatsUsageToKV())

	// resolve table and column IDs
	is := dom.InfoSchema()
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tableID := tbl.Meta().ID
	colAID := tbl.Meta().Columns[0].ID

	// verify last_used_at is NOT NULL for (tableID, colAID)
	rows := tk.MustQuery(
		"select last_used_at from mysql.column_stats_usage where table_id=? and column_id=?",
		tableID,
		colAID,
	).Rows()
	require.Len(t, rows, 1)
	require.NotEqual(t, "<nil>", rows[0][0])
}

// Test that repeated usage within throttle interval does not bump last_used_at.
func TestPredicateUsage_NoBumpWithinThrottle(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (a int, b int)")

	// first touch
	tk.MustQuery("select * from t where a > 0").Check(testkit.Rows())
	require.NoError(t, dom.StatsHandle().Usage().DumpColStatsUsageToKV())

	is := dom.InfoSchema()
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tableID := tbl.Meta().ID
	colAID := tbl.Meta().Columns[0].ID

	ts1 := tk.MustQuery(
		"select last_used_at from mysql.column_stats_usage where table_id=? and column_id=?",
		tableID,
		colAID,
	).Rows()[0][0].(string)

	// touch again shortly and dump; throttled path should skip bump
	tk.MustQuery("select * from t where a > 0").Check(testkit.Rows())
	require.NoError(t, dom.StatsHandle().Usage().DumpColStatsUsageToKV())

	ts2 := tk.MustQuery(
		"select last_used_at from mysql.column_stats_usage where table_id=? and column_id=?",
		tableID,
		colAID,
	).Rows()[0][0].(string)
	require.Equal(t, ts1, ts2)
}

// Test that when stored last_used_at is very old, a new usage bumps it (exceeds 12h threshold).
func TestPredicateUsage_BumpAfterOldStoredValue(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (a int, b int)")

	// first touch to create the row
	tk.MustQuery("select * from t where a > 0").Check(testkit.Rows())
	require.NoError(t, dom.StatsHandle().Usage().DumpColStatsUsageToKV())

	is := dom.InfoSchema()
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tableID := tbl.Meta().ID
	colAID := tbl.Meta().Columns[0].ID

	// set an ancient last_used_at so the next usage exceeds throttle interval
	tk.MustExec(
		"update mysql.column_stats_usage set last_used_at = cast(? as datetime) where table_id=? and column_id=?",
		"2000-01-01 00:00:00",
		tableID,
		colAID,
	)

	// touch again and dump; should bump to a recent timestamp
	tk.MustQuery("select * from t where a > 0").Check(testkit.Rows())
	require.NoError(t, dom.StatsHandle().Usage().DumpColStatsUsageToKV())

	// verify last_used_at changed from the ancient value
	got := tk.MustQuery(
		"select last_used_at from mysql.column_stats_usage where table_id=? and column_id=?",
		tableID,
		colAID,
	).Rows()[0][0].(string)
	require.NotEqual(t, "2000-01-01 00:00:00", got)
}

type testTimeCollector struct {
	mu   sync.Mutex
	data []time.Duration
}

func (c *testTimeCollector) Record(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.data = append(c.data, d)
}

func calculateStats(durations []time.Duration) (avg, minVal, maxVal time.Duration) {
	if len(durations) == 0 {
		return 0, 0, 0
	}
	var sum time.Duration
	minVal = durations[0]
	maxVal = durations[0]
	for _, d := range durations {
		sum += d
		if d < minVal {
			minVal = d
		}
		if d > maxVal {
			maxVal = d
		}
	}
	avg = time.Duration(int64(sum) / int64(len(durations)))
	return avg, minVal, maxVal
}

func TestDumpColStatsUsageWriter_ConcurrentMultiTables(t *testing.T) {
	t.Skip("Skipping concurrent stats test - run manually if needed")
	// create 100 domains to mimic 100 TiDB nodes; share the same underlying store
	dec := testkit.NewDistExecutionContextWithLease(t, 10, 200*time.Millisecond)
	defer dec.Close()
	tk := testkit.NewTestKit(t, dec.GetDomain(0).Store())
	tk.MustExec("use test")

	// attach collector to capture per-query timings inside usage code
	tc := &testTimeCollector{}

	const tableCount = 100
	const numCols = 1000
	for i := 1; i <= tableCount; i++ {
		tk.MustExec(fmt.Sprintf("drop table if exists t%d", i))
		cols := make([]string, 0, numCols)
		for c := 0; c < numCols; c++ {
			cols = append(cols, fmt.Sprintf("c%d int", c))
		}
		tk.MustExec(fmt.Sprintf("create table t%d (%s)", i, strings.Join(cols, ", ")))
	}

	// collect ids
	is := dec.GetDomain(0).InfoSchema()
	tableIDs := make([]int64, 0, tableCount)
	allCols := make([][]int64, 0, tableCount)
	for i := 1; i <= tableCount; i++ {
		tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr(fmt.Sprintf("t%d", i)))
		require.NoError(t, err)
		tid := tbl.Meta().ID
		tableIDs = append(tableIDs, tid)
		cids := make([]int64, 0, numCols)
		for c := 0; c < numCols; c++ {
			cids = append(cids, tbl.Meta().Columns[c].ID)
		}
		allCols = append(allCols, cids)
	}

	seedTSUTC := time.Now().UTC().Format("2006-01-02 15:04:05")
	seed := make([]usage.ColStatsUsageEntry, 0, tableCount*numCols)
	for i, tid := range tableIDs {
		for _, cid := range allCols[i] {
			seed = append(seed, usage.ColStatsUsageEntry{TableID: tid, ColumnID: cid, LastUsedAt: seedTSUTC})
		}
	}
	require.NoError(t, usage.DumpColStatsUsageEntries(dec.GetDomain(0).StatsHandle().Pool().SPool(), seed, nil))

	noBumpTSUTC := time.Now().UTC().Add(10 * time.Minute).Format("2006-01-02 15:04:05")
	bumpTSUTC := time.Now().UTC().Add(13 * time.Hour).Format("2006-01-02 15:04:05")
	entries := make([]usage.ColStatsUsageEntry, 0, tableCount*numCols)
	updatedExpect := 0
	idx := 0
	for i, tid := range tableIDs {
		for _, cid := range allCols[i] {
			if idx%1000 == 0 {
				entries = append(entries, usage.ColStatsUsageEntry{TableID: tid, ColumnID: cid, LastUsedAt: bumpTSUTC})
				updatedExpect++
			} else {
				entries = append(entries, usage.ColStatsUsageEntry{TableID: tid, ColumnID: cid, LastUsedAt: noBumpTSUTC})
			}
			idx++
		}
	}

	const goroutines = 10
	elapsedCh := make(chan time.Duration, goroutines)
	for g := 0; g < goroutines; g++ {
		go func(id int) {
			gStart := time.Now()
			dom := dec.GetDomain(id)
			err := usage.DumpColStatsUsageEntries(dom.StatsHandle().Pool().SPool(), entries, tc)
			gElapsed := time.Since(gStart)
			if err != nil {
				t.Logf("writer goroutine %d error: %v (elapsed=%s)", id, err, gElapsed)
			}
			require.NoError(t, err)
			t.Logf("writer goroutine %d finished in %s", id, gElapsed)
			elapsedCh <- gElapsed
		}(g)
	}
	goroutineTimes := make([]time.Duration, goroutines)
	for g := 0; g < goroutines; g++ {
		goroutineTimes[g] = <-elapsedCh
	}
	avg, minVal, maxVal := calculateStats(goroutineTimes)

	// verify only the intended subset updated: match exact UTC bumpTS via CONVERT_TZ
	totalUpdated := 0
	for _, tid := range tableIDs {
		row := tk.MustQuery(
			"select count(*) from mysql.column_stats_usage where table_id=? and CONVERT_TZ(last_used_at, @@TIME_ZONE, '+00:00') = cast(? as datetime)",
			tid,
			bumpTSUTC,
		).Rows()[0][0].(string)
		var c int
		_, _ = fmt.Sscanf(row, "%d", &c)
		totalUpdated += c
	}
	require.Equal(t, updatedExpect, totalUpdated)
	// one consolidated summary line combining per-goroutine and collector stats
	tc.mu.Lock()
	batches := len(tc.data)
	colAvg, colMinVal, colMaxVal := calculateStats(tc.data)
	tc.mu.Unlock()
	t.Logf("DumpColStatsUsage concurrent: goroutines=%d tables=%d cols/table=%d per-g: avg=%s min=%s max=%s; updated=%d/%d; batches=%d per-batch: avg=%s min=%s max=%s", goroutines, tableCount, numCols, avg, minVal, maxVal, totalUpdated, tableCount*numCols, batches, colAvg, colMinVal, colMaxVal)
}

func TestDumpStatsDeltaPersistsInitTime(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (a int)")
	tk.MustExec("insert into t values (1),(2),(3),(4),(5),(6),(7),(8),(9),(10)")
	require.NoError(t, dom.StatsHandle().Usage().DumpStatsDeltaToKV(true))
	tk.MustExec("analyze table t")

	is := dom.InfoSchema()
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tableID := tbl.Meta().ID

	origMaxDuration := usage.GetDumpStatsMaxDurationForTest()
	origRatio := usage.DumpStatsDeltaRatio
	usage.SetDumpStatsMaxDurationForTest(50 * time.Millisecond)
	usage.DumpStatsDeltaRatio = 0.5
	t.Cleanup(func() {
		usage.SetDumpStatsMaxDurationForTest(origMaxDuration)
		usage.DumpStatsDeltaRatio = origRatio
	})

	tk.MustExec("insert into t values (11)")
	require.NoError(t, dom.StatsHandle().Usage().DumpStatsDeltaToKV(false))
	tk.MustQuery("select modify_count from mysql.stats_meta where table_id = ?", tableID).
		Check(testkit.Rows("0"))

	time.Sleep(usage.GetDumpStatsMaxDurationForTest() + 100*time.Millisecond)

	require.NoError(t, dom.StatsHandle().Usage().DumpStatsDeltaToKV(false))
	tk.MustQuery("select modify_count from mysql.stats_meta where table_id = ?", tableID).
		Check(testkit.Rows("1"))
}

func TestDumpStatsDeltaMergeKeepsEarliestInitTime(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	// Test setup:
	// 1) Create/analyze t and t_lock so stats_meta has baseline rows.
	// 2) Lock t_lock's stats_meta row with FOR UPDATE to block the first DumpStatsDeltaToKV.
	// 3) After the first dump initializes its deltas, wait past dumpStatsMaxDuration, write to t again,
	//    and run a second dump, which leaves t to the first one.
	// 4) Release the lock, then dump again less than dumpStatsMaxDuration after the second dump,
	//    so that only the InitTime of the first dump is old enough to trigger flushing.
	// 5) Before the first dump commits, load a t_other version newer than its start_ts + 5 * lease,
	//    then verify the stats cache still loads the t_lock row of the first dump.
	// 6) Verify the statement summary records the lock wait of the first dump's select ... for update.
	tk.MustExec("set global tidb_stmt_summary_internal_query = 1")
	t.Cleanup(func() { tk.MustExec("set global tidb_stmt_summary_internal_query = 0") })
	tk.MustExec("drop table if exists t")
	tk.MustExec("drop table if exists t_lock")
	tk.MustExec("drop table if exists t_other")
	tk.MustExec("create table t (a int)")
	tk.MustExec("create table t_lock (a int)")
	// Skip a bucket of table IDs, so that the dump of t_other does not wait for the bucket that the
	// blocked first dump holds.
	tk.MustExec("create table t_gap (a int) partition by hash(a) partitions 128")
	tk.MustExec("create table t_other (a int)")
	tk.MustExec("insert into t values (1),(2),(3),(4),(5),(6),(7),(8),(9),(10)")
	tk.MustExec("insert into t_lock values (1)")
	tk.MustExec("insert into t_other values (1)")
	tk.MustExec("analyze table t")
	tk.MustExec("analyze table t_lock")
	tk.MustExec("analyze table t_other")

	is := dom.InfoSchema()
	tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tableID := tbl.Meta().ID
	lockTbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_lock"))
	require.NoError(t, err)
	lockTableID := lockTbl.Meta().ID
	otherTbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_other"))
	require.NoError(t, err)
	otherTableID := otherTbl.Meta().ID

	require.NoError(t, dom.StatsHandle().Cache().Update(context.Background(), is))
	require.NoError(t, dom.StatsHandle().Usage().DumpStatsDeltaToKV(true))
	tk.MustQuery("select count(*) from mysql.stats_meta where table_id = ?", lockTableID).
		Check(testkit.Rows("1"))

	origMaxDuration := usage.GetDumpStatsMaxDurationForTest()
	origRatio := usage.DumpStatsDeltaRatio
	origLease := dom.StatsHandle().Lease()
	usage.SetDumpStatsMaxDurationForTest(time.Second)
	usage.DumpStatsDeltaRatio = 0.5
	// The stats cache looks back 5 * lease = 500ms, and the blocked first dump takes more than 1s.
	dom.StatsHandle().SetLeaseForTest(100 * time.Millisecond)
	t.Cleanup(func() {
		usage.SetDumpStatsMaxDurationForTest(origMaxDuration)
		usage.DumpStatsDeltaRatio = origRatio
		dom.StatsHandle().SetLeaseForTest(origLease)
	})

	baseRows := tk.MustQuery("select modify_count from mysql.stats_meta where table_id = ?", tableID).Rows()
	require.Len(t, baseRows, 1)
	baseCount, err := strconv.Atoi(baseRows[0][0].(string))
	require.NoError(t, err)

	tk.MustExec("insert into t values (11)")
	tk.MustExec("insert into t_lock values (2),(3)")

	tkLock := testkit.NewTestKit(t, store)
	tkLock.MustExec("set @@tidb_txn_mode = 'pessimistic'")
	tkLock.MustExec("begin")
	tkLock.MustQuery("select * from mysql.stats_meta where table_id = ? for update", lockTableID)

	dump1Ready := make(chan struct{})
	var dump1ReadyOnce sync.Once
	testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/statistics/handle/usage/beforeDumpStatsDeltaToKV", func() {
		dump1ReadyOnce.Do(func() { close(dump1Ready) })
	})
	dump1Err := make(chan error, 1)
	t.Cleanup(func() {
		tkLock.MustExec("rollback")
		select {
		case err := <-dump1Err:
			require.NoError(t, err)
		case <-time.After(10 * time.Second):
			t.Error("first dump did not finish after releasing the lock")
		}
	})
	go func() {
		defer close(dump1Err)
		dump1Err <- dom.StatsHandle().Usage().DumpStatsDeltaToKV(false)
	}()

	select {
	case <-dump1Ready:
	case err := <-dump1Err:
		t.Fatalf("first dump finished early: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("first dump did not initialize its deltas")
	}
	// The first dump owns its deltas and has initialized their InitTime before
	// signaling readiness. The held row lock prevents it from merging them back.
	dump1ReadyAt := time.Now()

	time.Sleep(usage.GetDumpStatsMaxDurationForTest() + 100*time.Millisecond)
	tk.MustExec("insert into t values (12)")

	dump2Start := time.Now()
	require.NoError(t, dom.StatsHandle().Usage().DumpStatsDeltaToKV(false))

	afterSecond := tk.MustQuery("select modify_count from mysql.stats_meta where table_id = ?", tableID).Rows()
	require.Len(t, afterSecond, 1)
	afterSecondCount, err := strconv.Atoi(afterSecond[0][0].(string))
	require.NoError(t, err)
	require.Equal(t, baseCount, afterSecondCount)

	tk.MustExec("insert into t_other values (2)")
	require.NoError(t, dom.StatsHandle().Usage().DumpStatsDeltaToKV(true, otherTableID))
	require.NoError(t, dom.StatsHandle().Cache().Update(context.Background(), is))

	tkLock.MustExec("rollback")
	select {
	case err := <-dump1Err:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("first dump did not finish after releasing the lock")
	}

	require.Greater(t, dump2Start.Sub(dump1ReadyAt), usage.GetDumpStatsMaxDurationForTest())
	require.Less(t, time.Since(dump2Start), usage.GetDumpStatsMaxDurationForTest())

	require.NoError(t, dom.StatsHandle().Usage().DumpStatsDeltaToKV(false))
	finalRows := tk.MustQuery("select modify_count from mysql.stats_meta where table_id = ?", tableID).Rows()
	require.Len(t, finalRows, 1)
	finalCount, err := strconv.Atoi(finalRows[0][0].(string))
	require.NoError(t, err)
	require.Equal(t, baseCount+2, finalCount)

	require.NoError(t, dom.StatsHandle().Cache().Update(context.Background(), is))
	lockRows := tk.MustQuery("select modify_count from mysql.stats_meta where table_id = ?", lockTableID).Rows()
	require.Len(t, lockRows, 1)
	lockCount, err := strconv.ParseInt(lockRows[0][0].(string), 10, 64)
	require.NoError(t, err)
	require.Equal(t, lockCount, dom.StatsHandle().GetPhysicalTableStats(lockTableID, lockTbl.Meta()).ModifyCount)

	tk.MustQuery("select count(*) > 0 from information_schema.statements_summary " +
		"where digest_text like '%stats_meta%for update%' and max_latency >= 500000000").Check(testkit.Rows("1"))
}

func TestDumpStatsDeltaNextToBlockedDump(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t1 (a int)")
	tk.MustExec("create table t2 (a int)")
	tableID := func(name string) int64 {
		tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr(name))
		require.NoError(t, err)
		return tbl.Meta().ID
	}
	t1ID, t2ID := tableID("t1"), tableID("t2")
	if t1ID/storage.StatsMetaLockBucketWidth != t2ID/storage.StatsMetaLockBucketWidth {
		// t1 has the last table ID of a bucket, so use t2 as t1 and the next table as t2.
		tk.MustExec("drop table t1")
		tk.MustExec("rename table t2 to t1")
		tk.MustExec("create table t2 (a int)")
		t1ID, t2ID = tableID("t1"), tableID("t2")
	}
	require.Equal(t, t1ID/storage.StatsMetaLockBucketWidth, t2ID/storage.StatsMetaLockBucketWidth)
	h := dom.StatsHandle().Usage()

	// The first dump waits for the stats_meta row of t1.
	tkLock := testkit.NewTestKit(t, store)
	tkLock.MustExec("begin pessimistic")
	tkLock.MustQuery("select * from mysql.stats_meta where table_id = ? for update", t1ID)
	tk.MustExec("insert into t1 values (2)")
	dump1Err := make(chan error, 1)
	go func() {
		dump1Err <- h.DumpStatsDeltaToKV(true, t1ID)
	}()
	time.Sleep(100 * time.Millisecond)
	select {
	case err := <-dump1Err:
		t.Fatalf("dump of t1 finished while its stats_meta row was locked: %v", err)
	default:
	}

	// Dumps of t1 and of all tables find no new change, but they wait until the first dump has written t1.
	waitErr := make(chan error, 2)
	for _, ids := range [][]int64{{t1ID}, nil} {
		go func() {
			waitErr <- h.DumpStatsDeltaToKV(true, ids...)
		}()
	}
	time.Sleep(100 * time.Millisecond)
	require.Empty(t, waitErr)
	// The periodic dump does not wait. It leaves a new change of t1 to the waiting dumps.
	tk.MustExec("insert into t1 values (3)")
	require.NoError(t, h.DumpStatsDeltaToKV(false))

	// The second dump writes t2, which is in the same table ID bucket as t1.
	tk.MustExec("insert into t2 values (2)")
	dump2Err := make(chan error, 1)
	go func() {
		dump2Err <- h.DumpStatsDeltaToKV(true, t2ID)
	}()
	// It waits for the bucket that the first dump holds.
	time.Sleep(100 * time.Millisecond)
	select {
	case err := <-dump2Err:
		t.Fatalf("dump of t2 finished while the dump of t1 held their bucket: %v", err)
	default:
	}
	// So does the version update that follows a slow dump of t2.
	verErr := make(chan error, 1)
	go func() {
		verErr <- h.UpdateStatsMetaVerForSlowDumpForTest([]int64{t2ID})
	}()
	time.Sleep(100 * time.Millisecond)
	select {
	case err := <-verErr:
		t.Fatalf("version update of t2 finished while the dump of t1 held their bucket: %v", err)
	default:
	}
	// Both wait for the bucket with no row lock held.
	tkRow := testkit.NewTestKit(t, store)
	tkRow.MustExec("begin pessimistic")
	tkRow.MustQuery("select * from mysql.stats_meta where table_id = ? for update nowait", t2ID)
	tkRow.MustExec("rollback")

	tkLock.MustExec("rollback")
	require.NoError(t, <-dump1Err)
	require.NoError(t, <-waitErr)
	require.NoError(t, <-waitErr)
	require.NoError(t, <-dump2Err)
	require.NoError(t, <-verErr)
	tk.MustQuery("select table_id, modify_count from mysql.stats_meta where table_id in (?, ?) order by table_id", t1ID, t2ID).
		Check(testkit.Rows(fmt.Sprintf("%d 2", t1ID), fmt.Sprintf("%d 1", t2ID)))

	// One sweep has taken the change of t1, but cannot merge it yet. The other one must not end before that.
	list := usage.NewSessionStatsList()
	list.NewSessionStatsItem().Update(t1ID, 1, 1)
	unlock := list.LockTableDeltaForTest()
	ended := make(chan struct{}, 2)
	for range 2 {
		go func() {
			list.SweepSessionStatsList()
			ended <- struct{}{}
		}()
	}
	time.Sleep(100 * time.Millisecond)
	require.Empty(t, ended)
	unlock()
	<-ended
	<-ended
}
