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

package rule

import (
	"fmt"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/session/sessmgr"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

// fillPKRangeProbeTable inserts rows a = 1..n with b = a div 10.
func fillPKRangeProbeTable(tk *testkit.TestKit, table string, n int) {
	tk.MustExec("set @@cte_max_recursion_depth = 10000")
	tk.MustExec(fmt.Sprintf("insert into %s(a, b) with recursive s(a) as (select 1 union all select a+1 from s where a < %d) select a, a div 10 from s", table, n))
}

func explainString(tk *testkit.TestKit, sql string) string {
	var sb strings.Builder
	for _, row := range tk.MustQuery("explain format='brief' " + sql).Rows() {
		sb.WriteString(fmt.Sprintln(row...))
	}
	return sb.String()
}

// analyzeScan returns the actual rows of the table scan and the execution
// info of the table reader from EXPLAIN ANALYZE.
func analyzeScan(t *testing.T, tk *testkit.TestKit, sql string) (scanRows string, readerInfo string) {
	for _, row := range tk.MustQuery("explain analyze " + sql).Rows() {
		id := row[0].(string)
		switch {
		case strings.Contains(id, "TableReader"):
			readerInfo = row[5].(string)
		case strings.Contains(id, "TableFullScan") || strings.Contains(id, "TableRangeScan"):
			scanRows = row[2].(string)
		}
	}
	require.NotEmpty(t, scanRows, sql)
	return scanRows, readerInfo
}

func TestPKRangeProbeHint(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, _, _ string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t(a int primary key clustered, b int, c int, key idx_b(b))")
		fillPKRangeProbeTable(tk, "t", 100)

		query := "select /*+ pk_filter(t, idx_b), use_index(t, primary) */ a from t where b = 4"
		plain := "select /*+ use_index(t, primary) */ a from t where b = 4"
		withProbe := explainString(tk, query)
		require.Contains(t, withProbe, "pk_range_probe(idx_b)")
		// The probe doesn't change the plan.
		require.Equal(t, explainString(tk, plain), strings.ReplaceAll(withProbe, ", pk_range_probe(idx_b)", ""))

		tk.MustQuery(query).Sort().Check(testkit.Rows("40", "41", "42", "43", "44", "45", "46", "47", "48", "49"))
		scanRows, info := analyzeScan(t, tk, query)
		require.Equal(t, "10", scanRows)
		require.Contains(t, info, "pk_range_probe:{result:narrowed")

		// Without the hint or the variable, nothing is probed.
		scanRows, info = analyzeScan(t, tk, plain)
		require.Equal(t, "100", scanRows)
		require.NotContains(t, info, "pk_range_probe")

		// No row matches.
		query = "select /*+ pk_filter(t, idx_b), use_index(t, primary) */ a from t where b = 999"
		tk.MustQuery(query).Check(testkit.Rows())
		scanRows, info = analyzeScan(t, tk, query)
		require.Equal(t, "0", scanRows)
		require.Contains(t, info, "pk_range_probe:{result:empty")

		// The bounds intersect the scan's own range.
		query = "select /*+ pk_filter(t, idx_b), use_index(t, primary) */ a from t where b = 4 and a > 45"
		tk.MustQuery(query).Sort().Check(testkit.Rows("46", "47", "48", "49"))
		scanRows, _ = analyzeScan(t, tk, query)
		require.Equal(t, "4", scanRows)

		// An index that the conditions don't fully cover isn't probed.
		tk.MustExec("alter table t add index idx_bc(b, c)")
		require.NotContains(t, explainString(tk, "select /*+ pk_filter(t, idx_bc), use_index(t, primary) */ a from t where b = 4"), "pk_range_probe")
		require.Contains(t, explainString(tk, "select /*+ pk_filter(t), use_index(t, primary) */ a from t where b = 4"), "pk_range_probe(idx_b)")
		require.Contains(t, explainString(tk, "select /*+ pk_filter(), use_index(t, primary) */ a from t where b = 4"), "pk_range_probe(idx_b)")
	})
}

func TestPKRangeProbeHandleKinds(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, _, _ string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t_common, t_rowid, t_uniq")
		// Composite clustered key with a case-insensitive string column.
		tk.MustExec("create table t_common(k varchar(10) collate utf8mb4_general_ci, a int, b int, primary key(k, a) clustered, key idx_b(b))")
		tk.MustExec("insert into t_common(k, a, b) with recursive s(a) as (select 1 union all select a+1 from s where a < 100) select if(a < 50, 'A', 'b'), a, a div 10 from s")
		query := "select /*+ pk_filter(t_common, idx_b), use_index(t_common, primary) */ k, a from t_common where b = 4"
		tk.MustQuery(query).Sort().Check(testkit.Rows("A 40", "A 41", "A 42", "A 43", "A 44", "A 45", "A 46", "A 47", "A 48", "A 49"))
		scanRows, info := analyzeScan(t, tk, query)
		require.Equal(t, "10", scanRows)
		require.Contains(t, info, "result:narrowed")

		// A table without a clustered key is bounded by _tidb_rowid.
		tk.MustExec("create table t_rowid(a int, b int, key idx_b(b))")
		fillPKRangeProbeTable(tk, "t_rowid", 100)
		query = "select /*+ pk_filter(t_rowid, idx_b), use_index(t_rowid) */ a from t_rowid where b = 4"
		tk.MustQuery(query).Sort().Check(testkit.Rows("40", "41", "42", "43", "44", "45", "46", "47", "48", "49"))
		scanRows, info = analyzeScan(t, tk, query)
		require.Equal(t, "10", scanRows)
		require.Contains(t, info, "result:narrowed")

		// A unique index stores the handle in the value. A prefix index
		// matches more values than the condition, which is still a bound.
		tk.MustExec("create table t_uniq(a int primary key, b int, c varchar(20) collate utf8mb4_general_ci, unique key uk_b(b), key idx_c(c(2)))")
		tk.MustExec("insert into t_uniq(a, b, c) with recursive s(a) as (select 1 union all select a+1 from s where a < 100) select a, a, if(a between 20 and 30, concat('xy', a), 'zz') from s")
		query = "select /*+ pk_filter(t_uniq, uk_b), use_index(t_uniq, primary) */ a from t_uniq where b = 42"
		tk.MustQuery(query).Check(testkit.Rows("42"))
		scanRows, _ = analyzeScan(t, tk, query)
		require.Equal(t, "1", scanRows)
		query = "select /*+ pk_filter(t_uniq, idx_c), use_index(t_uniq, primary) */ a from t_uniq where c = 'XY25'"
		tk.MustQuery(query).Check(testkit.Rows("25"))
		scanRows, _ = analyzeScan(t, tk, query)
		require.Equal(t, "11", scanRows)
	})
}

func TestPKRangeProbeSessionVar(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, _, _ string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t_small, t_big")
		tk.MustExec("create table t_small(a int primary key, b int, key idx_b(b))")
		fillPKRangeProbeTable(tk, "t_small", 100)
		tk.MustExec("create table t_big(a int primary key, b int, key idx_b(b))")
		fillPKRangeProbeTable(tk, "t_big", 5000)
		tk.MustExec("analyze table t_small, t_big")

		tk.MustExec("set tidb_opt_generate_pk_filter = ON")
		// Too few rows to scan for the probes to pay off.
		require.NotContains(t, explainString(tk, "select /*+ use_index(t_small, primary) */ a from t_small where b = 4"), "pk_range_probe")
		require.Contains(t, explainString(tk, "select /*+ pk_filter(t_small), use_index(t_small, primary) */ a from t_small where b = 4"), "pk_range_probe")

		query := "select /*+ use_index(t_big, primary) */ count(*) from t_big where b = 123"
		require.Contains(t, explainString(tk, query), "pk_range_probe(idx_b)")
		tk.MustQuery(query).Check(testkit.Rows("10"))
		scanRows, _ := analyzeScan(t, tk, query)
		require.Equal(t, "10", scanRows)

		// A plan that doesn't scan the table isn't touched.
		require.NotContains(t, explainString(tk, "select a from t_big where b = 123"), "pk_range_probe")

		tk.MustExec("set tidb_opt_generate_pk_filter = OFF")
		require.NotContains(t, explainString(tk, query), "pk_range_probe")

		// EXPLAIN FORMAT='vars' lists the variable for a scan it decides on, whatever its value.
		listsVar := func(sql string) bool {
			for _, row := range tk.MustQuery("explain format='vars' " + sql).Rows() {
				if row[1] == "tidb_opt_generate_pk_filter" {
					return true
				}
			}
			return false
		}
		for _, value := range []string{"OFF", "ON"} {
			tk.MustExec("set tidb_opt_generate_pk_filter = " + value)
			require.True(t, listsVar(query), value)
			// The scan is too small, no index is fixed, the plan reads the index, or the hint decides.
			require.False(t, listsVar("select /*+ use_index(t_small, primary) */ a from t_small where b = 4"), value)
			require.False(t, listsVar("select /*+ use_index(t_big, primary) */ count(*) from t_big where b > 123"), value)
			require.False(t, listsVar("select a from t_big where b = 123"), value)
			require.False(t, listsVar("select /*+ pk_filter(t_big), use_index(t_big, primary) */ count(*) from t_big where b = 123"), value)
		}

		// A partial index counts only when the statement implies its condition.
		tk.MustExec("drop table if exists t_partial")
		tk.MustExec("create table t_partial(a int primary key, b int, c int, key idx_b(b) where c is not null)")
		tk.MustExec(`insert into t_partial with recursive s(a) as (select 1 union all select a+1 from s where a < 1000)
			select a, a div 10, a from s`)
		for range 3 {
			tk.MustExec("insert into t_partial select a + (select max(a) from t_partial), b, c from t_partial")
		}
		tk.MustExec("analyze table t_partial")
		for _, value := range []string{"OFF", "ON"} {
			tk.MustExec("set tidb_opt_generate_pk_filter = " + value)
			require.True(t, listsVar("select /*+ use_index(t_partial, primary) */ count(*) from t_partial where b = 4 and c is not null"), value)
			require.False(t, listsVar("select /*+ use_index(t_partial, primary) */ count(*) from t_partial where b = 4"), value)
		}
		tk.MustExec("set tidb_opt_generate_pk_filter = OFF")
	})
}

func TestPKRangeProbePlanCache(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int primary key, b int, key idx_b(b))")
	fillPKRangeProbeTable(tk, "t", 100)

	tk.MustExec("prepare stmt from 'select /*+ pk_filter(t, idx_b), use_index(t, primary) */ a from t where b = ?'")
	tk.MustExec("set @b = 4")
	tk.MustQuery("execute stmt using @b").Sort().Check(testkit.Rows("40", "41", "42", "43", "44", "45", "46", "47", "48", "49"))
	tk.MustExec("set @b = 7")
	tk.MustQuery("execute stmt using @b").Sort().Check(testkit.Rows("70", "71", "72", "73", "74", "75", "76", "77", "78", "79"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
	tk.MustExec("set @b = 999")
	tk.MustQuery("execute stmt using @b").Check(testkit.Rows())
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
	tk.MustExec("set @b = 0")
	tk.MustQuery("execute stmt using @b").Sort().Check(testkit.Rows("1", "2", "3", "4", "5", "6", "7", "8", "9"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
}

func TestPKRangeProbeSkipped(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int primary key, b int, key idx_b(b))")
	tk.MustExec("create table t2(a int primary key, b int)")
	fillPKRangeProbeTable(tk, "t", 100)
	fillPKRangeProbeTable(tk, "t2", 100)

	// Locking reads and writes may read rows newer than the probes see.
	require.NotContains(t, explainString(tk, "select /*+ pk_filter(t, idx_b), use_index(t, primary) */ a from t where b = 4 for update"), "pk_range_probe")
	require.NotContains(t, explainString(tk, "update /*+ pk_filter(t, idx_b), use_index(t, primary) */ t set a = a where b = 4"), "pk_range_probe")
	// The conditions must be constants the executor can evaluate again.
	require.NotContains(t, explainString(tk, "select /*+ pk_filter(t, idx_b), use_index(t, primary) */ a from t where b = floor(rand() * 10)"), "pk_range_probe")
	// The inner side of an index join reads ranges built from outer rows.
	require.NotContains(t, explainString(tk, "select /*+ inl_join(t), pk_filter(t, idx_b) */ t.a from t2 join t on t.a = t2.a where t.b = 4"), "pk_range_probe")

	// The transaction's own writes are read through a union scan, which the
	// bounds would cut off.
	query := "select /*+ pk_filter(t, idx_b), use_index(t, primary) */ a from t where b = 4"
	tk.MustExec("begin")
	tk.MustExec("insert into t values (500, 4)")
	tk.MustExec("update t set b = 4 where a = 1")
	tk.MustQuery(query).Sort().Check(testkit.Rows("1", "40", "41", "42", "43", "44", "45", "46", "47", "48", "49", "500"))
	tk.MustExec("rollback")

	// Rows committed by another session after the plan was cached are found.
	tk.MustExec("prepare stmt from 'select /*+ pk_filter(t, idx_b), use_index(t, primary) */ a from t where b = ?'")
	tk.MustExec("set @b = 4")
	tk.MustQuery("execute stmt using @b").Sort().Check(testkit.Rows("40", "41", "42", "43", "44", "45", "46", "47", "48", "49"))
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec("use test")
	tk2.MustExec("insert into t values (600, 4)")
	tk.MustQuery("execute stmt using @b").Sort().Check(testkit.Rows("40", "41", "42", "43", "44", "45", "46", "47", "48", "49", "600"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
}

func TestPKRangeProbeHintWarnings(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int primary key, b int, key idx_b(b))")

	tk.MustQuery("explain select /*+ pk_filter(t, idx_nonexistent) */ * from t where b = 1")
	tk.MustQuery("show warnings").CheckContain("idx_nonexistent")
	tk.MustQuery("explain select /*+ pk_filter(t, primary) */ * from t where b = 1")
	tk.MustQuery("show warnings").CheckContain("pk_filter")
	tk.MustQuery("explain select /*+ pk_filter(no_such_table, idx_b) */ * from t where b = 1")
	tk.MustQuery("show warnings").CheckContain("no_such_table")
}

// A partial index bounds only the statements that imply its condition.
func TestPKRangeProbePartialIndex(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int primary key, b int, c int, key idx_b(b) where c is not null)")
	// The rows with a c are 40 to 44 for b = 4; 45 to 49 have none.
	tk.MustExec(`insert into t with recursive s(a) as (select 1 union all select a+1 from s where a < 100)
		select a, a div 10, if(a % 10 < 5, a, null) from s`)
	all := testkit.Rows("40", "41", "42", "43", "44", "45", "46", "47", "48", "49")
	withC := testkit.Rows("40", "41", "42", "43", "44")

	for _, hint := range []string{"pk_filter(t)", "pk_filter(t, idx_b)", "set_var(tidb_opt_generate_pk_filter=on)"} {
		query := "select /*+ " + hint + ", use_index(t, primary) */ a from t where b = 4"
		require.NotContains(t, explainString(tk, query), "pk_range_probe", hint)
		tk.MustQuery(query).Sort().Check(all)
	}

	query := "select /*+ pk_filter(t), use_index(t, primary) */ a from t where b = 4 and c is not null"
	require.Contains(t, explainString(tk, query), "pk_range_probe(idx_b)")
	tk.MustQuery(query).Sort().Check(withC)
	scanRows, _ := analyzeScan(t, tk, query)
	require.Equal(t, "5", scanRows)

	// A condition on c that depends on a parameter doesn't make the index usable for a cached plan.
	tk.MustExec("prepare stmt from 'select /*+ pk_filter(t), use_index(t, primary) */ a from t where b = ? and (c > ? or ? = 0)'")
	tk.MustExec("set @b = 4, @c = 0, @z = 1")
	tk.MustQuery("execute stmt using @b, @c, @z").Sort().Check(withC)
	tk.MustExec("set @z = 0")
	tk.MustQuery("execute stmt using @b, @c, @z").Sort().Check(all)
}

// The variable is part of the plan cache key: a plan cached under one setting isn't used under the other.
func TestPKRangeProbePlanCacheVariable(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int primary key, b int, key idx_b(b))")
	fillPKRangeProbeTable(tk, "t", 5000)
	tk.MustExec("analyze table t")
	tk.MustExec("prepare stmt from 'select /*+ use_index(t, primary) */ count(*) from t where b = ?'")
	tk.MustExec("set @b = 123")
	connID := tk.Session().ShowProcess().ID
	cachedPlan := func() string {
		var sb strings.Builder
		for _, row := range tk.MustQuery(fmt.Sprintf("explain for connection %d", connID)).Rows() {
			sb.WriteString(fmt.Sprint(row...))
		}
		return sb.String()
	}
	for _, c := range []struct {
		value  string
		probed bool
	}{{"OFF", false}, {"ON", true}, {"OFF", false}} {
		tk.MustExec("set tidb_opt_generate_pk_filter = " + c.value)
		tk.MustQuery("execute stmt using @b").Check(testkit.Rows("10"))
		tk.MustQuery("execute stmt using @b").Check(testkit.Rows("10"))
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
		tk.MustQuery("execute stmt using @b").Check(testkit.Rows("10"))
		tkProcess := tk.Session().ShowProcess()
		tk.Session().SetSessionManager(&testkit.MockSessionManager{PS: []*sessmgr.ProcessInfo{tkProcess}})
		require.Equal(t, c.probed, strings.Contains(cachedPlan(), "pk_range_probe"), c.value)
	}
}

// The readers that a parallel Apply clones for its workers keep the probes.
func TestPKRangeProbeParallelApply(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int primary key, b int, key idx_b(b))")
	fillPKRangeProbeTable(tk, "t", 100)
	tk.MustExec("create table o(a int primary key)")
	tk.MustExec("insert into o values (1), (2), (3), (4), (5), (6), (7), (8)")
	query := "select o.a, (select /*+ pk_filter(t, idx_b), use_index(t, primary), no_decorrelate() */ count(*) from t where b = 4 and t.a > o.a) from o"
	want := tk.MustQuery(query).Sort().Rows()
	for _, parallel := range []string{"OFF", "ON"} {
		tk.MustExec("set tidb_enable_parallel_apply = " + parallel)
		tk.MustQuery(query).Sort().Check(want)
		var probed bool
		for _, row := range tk.MustQuery("explain analyze " + query).Rows() {
			if strings.Contains(row[0].(string), "TableFullScan") || strings.Contains(row[0].(string), "TableRangeScan") {
				if strings.Contains(row[4].(string), "table:t") {
					// 8 outer rows, each reading the 10 rows with b = 4.
					require.Equal(t, "80", row[2], parallel)
				}
			}
			probed = probed || strings.Contains(row[5].(string), "pk_range_probe:{result:narrowed")
		}
		require.True(t, probed, parallel)
	}
}

// With tidb_rc_read_check_ts, a read reuses an earlier timestamp and relies on the scan to report the rows
// committed since. The probes would read the index at the earlier timestamp and keep the scan away from them.
func TestPKRangeProbeRCCheckTS(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk2.MustExec("use test")
	tk.MustExec("create table t(a int primary key, b int, key idx_b(b))")
	fillPKRangeProbeTable(tk, "t", 100)
	tk.MustExec("set @@tidb_rc_read_check_ts = 1")
	defer tk.MustExec("set @@tidb_rc_read_check_ts = 0")
	tk.MustExec("set tx_isolation = 'READ-COMMITTED'")
	query := "select /*+ pk_filter(t, idx_b), use_index(t, primary) */ a from t where b = ?"
	tk.MustExec("prepare stmt from '" + query + "'")
	tk.MustExec("set @b = 4, @new = 999")

	tk.MustExec("begin pessimistic")
	tk.MustQuery("execute stmt using @b").Sort().Check(testkit.Rows("40", "41", "42", "43", "44", "45", "46", "47", "48", "49"))
	// No row has b = 999 at the timestamp the next read reuses. The scan must
	// report the newer commit, which makes the server retry the statement at a
	// new timestamp; the test kit returns the conflict. With the probes, the
	// scan would be skipped and the statement would return no row.
	tk2.MustExec("insert into t values (1000, 999)")
	require.ErrorContains(t, tk.QueryToErr("execute stmt using @new"), "write conflict")
	tk.MustExec("rollback")
}

// A weak consistency read doesn't wait for locks, and the probes would, so they are skipped.
func TestPKRangeProbeWeakConsistency(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int primary key, b int, key idx_b(b))")
	fillPKRangeProbeTable(tk, "t", 100)
	// Only a statement of a client connection reads with weak consistency.
	tk.Session().GetSessionVars().ConnectionID = 1
	query := "select /*+ pk_filter(t, idx_b), use_index(t, primary) */ a from t where b = 4"
	rows := testkit.Rows("40", "41", "42", "43", "44", "45", "46", "47", "48", "49")
	for _, c := range []struct {
		consistency string
		scanRows    string
	}{{"strict", "10"}, {"weak", "100"}, {"strict", "10"}} {
		tk.MustExec("set tidb_read_consistency = '" + c.consistency + "'")
		tk.MustQuery(query).Sort().Check(rows)
		scanRows, info := analyzeScan(t, tk, query)
		require.Equal(t, c.scanRows, scanRows, c.consistency)
		require.Equal(t, c.consistency == "strict", strings.Contains(info, "pk_range_probe:{"), c.consistency)
	}
}

// A READ COMMITTED statement reads rows committed after its transaction took its schema. Without metadata locks
// that schema can still hold an index another session has dropped. The rows inserted since have no entry in it,
// so it must not bound the scan.
func TestPKRangeProbeDroppedIndexReadCommitted(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk2 := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk2.MustExec("use test")
	tk.MustExec("set global tidb_enable_metadata_lock = 0")
	defer tk.MustExec("set global tidb_enable_metadata_lock = 1")
	tk.MustExec("create table t(a int primary key, b int, c int, key ic(c))")
	tk.MustExec("insert into t values (1, 1, 1)")
	tk.MustExec("set @@tidb_rc_read_check_ts = 0")
	tk.MustExec("set tx_isolation = 'READ-COMMITTED'")
	query := "select /*+ pk_filter(t, ic) */ * from t use index() where c = 5"

	tk.MustExec("begin pessimistic")
	require.Contains(t, explainString(tk, query), "pk_range_probe(ic)")
	tk.MustQuery(query).Check(testkit.Rows())
	tk2.MustExec("alter table t drop index ic")
	tk2.MustExec("insert into t values (2, 2, 5)")
	require.NotContains(t, explainString(tk, query), "pk_range_probe")
	tk.MustQuery(query).Check(testkit.Rows("2 2 5"))
	tk.MustExec("rollback")
}

// An invisible index bounds a scan only when tidb_opt_use_invisible_indexes is on.
func TestPKRangeProbeInvisibleIndex(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int primary key, b int, c int, key ic(c), key ib(b) invisible)")
	fillPKRangeProbeTable(tk, "t", 100)
	rows := testkit.Rows("40", "41", "42", "43", "44", "45", "46", "47", "48", "49")
	for _, query := range []string{
		"select /*+ pk_filter(t), use_index(t, primary) */ a from t where b = 4",
		"select /*+ pk_filter(t, ib), use_index(t, primary) */ a from t where b = 4",
	} {
		tk.MustExec("set @@tidb_opt_use_invisible_indexes = off")
		require.NotContains(t, explainString(tk, query), "pk_range_probe", query)
		tk.MustQuery(query).Sort().Check(rows)
		tk.MustExec("set @@tidb_opt_use_invisible_indexes = on")
		require.Contains(t, explainString(tk, query), "pk_range_probe(ib)", query)
		tk.MustQuery(query).Sort().Check(rows)
	}
}
