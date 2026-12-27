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

func createPKRangeProbeCells(tk *testkit.TestKit) {
	tk.MustExec("drop table if exists cells")
	// Every index ends with row_id, which the primary key orders the rows of a sheet by.
	tk.MustExec(`create table cells(tenant int, sheet int, row_id int, col_id int, val varchar(20), created int,
		primary key(tenant, sheet, row_id, col_id) clustered,
		key idx_val(tenant, sheet, col_id, val, row_id),
		key idx_created(tenant, sheet, created, row_id))`)
	// Sheet 1 has 200 rows of 2 cells; rows 100 to 109 are 'hot' in column 2.
	// The created order is the reverse of the row order.
	tk.MustExec(`insert into cells with recursive s(a) as (select 1 union all select a+1 from s where a < 200)
		select 1, 1, s.a, c.col_id, if(c.col_id = 2 and s.a between 100 and 109, 'hot', 'cold'), 1000 - s.a
		from s, (select 1 col_id union all select 2) c`)
	// Another sheet, with other 'hot' rows.
	tk.MustExec(`insert into cells with recursive s(a) as (select 1 union all select a+1 from s where a < 50)
		select 1, 2, s.a, 2, if(s.a < 5, 'hot', 'cold'), s.a from s`)
}

// The probed index isn't fully fixed: its last column is a primary key column.
func TestPKRangeProbeSharedKeyColumn(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, _, _ string) {
		tk.MustExec("use test")
		createPKRangeProbeCells(tk)
		hot := testkit.Rows("100", "101", "102", "103", "104", "105", "106", "107", "108", "109")

		query := "select /*+ pk_filter(cells), use_index(cells, primary) */ row_id from cells where tenant = 1 and sheet = 1 and col_id = 2 and val = 'hot'"
		require.Contains(t, explainString(tk, query), "pk_range_probe(idx_val)")
		tk.MustQuery(query).Sort().Check(hot)
		// Both cells of rows 101 to 109 and one cell of row 100, out of 400.
		scanRows, info := analyzeScan(t, tk, query)
		require.Equal(t, "19", scanRows)
		require.Contains(t, info, "pk_range_probe:{result:narrowed")

		query = "select /*+ pk_filter(cells), use_index(cells, primary) */ row_id from cells where tenant = 1 and sheet = 1 and col_id = 2 and val = 'none'"
		tk.MustQuery(query).Check(testkit.Rows())
		scanRows, info = analyzeScan(t, tk, query)
		require.Equal(t, "0", scanRows)
		require.Contains(t, info, "pk_range_probe:{result:empty")

		// Without col_id the entries of idx_val under (tenant, sheet) are ordered by col_id first.
		require.NotContains(t, explainString(tk, "select /*+ pk_filter(cells), use_index(cells, primary) */ row_id from cells where tenant = 1 and sheet = 1 and val = 'hot'"), "pk_range_probe")
		// So are those of idx_created under a range of created.
		require.NotContains(t, explainString(tk, "select /*+ pk_filter(cells), use_index(cells, primary) */ row_id from cells where tenant = 1 and sheet = 1 and created > 5"), "pk_range_probe")
		require.Contains(t, explainString(tk, "select /*+ pk_filter(cells), use_index(cells, primary) */ row_id from cells where tenant = 1 and sheet = 1 and created = 5"), "pk_range_probe(idx_created)")
	})
}

// An index lookup on another index skips the table lookups outside the bounds.
func TestPKRangeProbeIndexLookUp(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, _, _ string) {
		tk.MustExec("use test")
		createPKRangeProbeCells(tk)
		lookupInfo := func(sql string) (id, info string) {
			for _, row := range tk.MustQuery("explain analyze " + sql).Rows() {
				if strings.Contains(row[0].(string), "IndexLookUp") {
					return row[0].(string), row[5].(string)
				}
			}
			return "", ""
		}

		where := " row_id from cells where tenant = 1 and sheet = 1 and col_id = 2 and val = 'hot' order by created, row_id limit 3"
		query := "select /*+ pk_filter(cells), use_index(cells, idx_created) */" + where
		plain := "select /*+ use_index(cells, idx_created) */" + where
		withProbe := explainString(tk, query)
		require.Contains(t, withProbe, "IndexLookUp")
		require.Contains(t, withProbe, "pk_range_probe(idx_val)")
		tk.MustQuery(query).Check(testkit.Rows("109", "108", "107"))
		tk.MustQuery(plain).Check(testkit.Rows("109", "108", "107"))
		id, info := lookupInfo(query)
		require.NotEmpty(t, id)
		require.Contains(t, info, "pk_range_probe:{result:narrowed")
		// The walk starts at row 200; the entries down to row 110 are skipped.
		require.Contains(t, info, "skipped:")
		_, info = lookupInfo(plain)
		require.NotContains(t, info, "pk_range_probe")

		// No row matches: the walk doesn't start.
		query = "select /*+ pk_filter(cells), use_index(cells, idx_created) */ row_id from cells where tenant = 1 and sheet = 1 and col_id = 2 and val = 'none' order by created, row_id limit 3"
		tk.MustQuery(query).Check(testkit.Rows())
		_, info = lookupInfo(query)
		require.Contains(t, info, "pk_range_probe:{result:empty")

		// The probes work next to the helper scan of tidb_enable_adaptive_plan.
		tk.MustExec("set tidb_opt_generate_pk_filter = ON")
		tk.MustExec("set tidb_enable_adaptive_plan = ON")
		tk.MustQuery(query).Check(testkit.Rows())
		tk.MustQuery("select /*+ pk_filter(cells), use_index(cells, idx_created) */" + where).Check(testkit.Rows("109", "108", "107"))
		tk.MustQuery("select" + where).Check(testkit.Rows("109", "108", "107"))
		tk.MustExec("set tidb_enable_adaptive_plan = OFF")
		tk.MustExec("set tidb_opt_generate_pk_filter = OFF")
	})
}

// An index join looks up only the outer rows whose join key is within the
// values an index of the inner table holds for the inner conditions.
func TestJoinKeyProbe(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, _, _ string) {
		tk.MustExec("use test")
		createPKRangeProbeCells(tk)
		tk.MustExec("drop table if exists hdr")
		tk.MustExec(`create table hdr(tenant int, sheet int, id int, created int, hidden int,
			primary key(tenant, sheet, id) clustered, key idx_created(tenant, sheet, hidden, created, id))`)
		tk.MustExec(`insert into hdr with recursive s(a) as (select 1 union all select a+1 from s where a < 200)
			select 1, 1, a, 1000 - a, 0 from s`)
		joinInfo := func(sql string) string {
			for _, row := range tk.MustQuery("explain analyze " + sql).Rows() {
				if strings.Contains(row[0].(string), "IndexJoin") || strings.Contains(row[0].(string), "IndexHashJoin") {
					return row[5].(string)
				}
			}
			return ""
		}
		body := ` h.id from hdr h join cells c on c.tenant = h.tenant and c.sheet = h.sheet and c.row_id = h.id
			where h.tenant = 1 and h.sheet = 1 and h.hidden = 0 and c.col_id = 2 and c.val = '%s' order by h.created, h.id limit 3`
		for _, joinHint := range []string{"inl_join(c)", "inl_hash_join(c)"} {
			hints := "leading(h) use_index(h, idx_created) " + joinHint
			probed := "select /*+ " + hints + " pk_filter(c) */" + fmt.Sprintf(body, "hot")
			plain := "select /*+ " + hints + " */" + fmt.Sprintf(body, "hot")
			plan := explainString(tk, probed)
			require.Contains(t, plan, "join_key_probe(idx_val)", joinHint)
			// The probe doesn't change the plan.
			require.Equal(t, explainString(tk, plain), strings.ReplaceAll(plan, ", join_key_probe(idx_val)", ""))
			// The walk is in created order, which starts at id 200.
			tk.MustQuery(probed).Check(testkit.Rows("109", "108", "107"))
			tk.MustQuery(plain).Check(testkit.Rows("109", "108", "107"))
			info := joinInfo(probed)
			require.Contains(t, info, "join_key_probe:{result:narrowed", joinHint)
			require.NotContains(t, info, "skipped:0}", joinHint)
			require.NotContains(t, joinInfo(plain), "join_key_probe", joinHint)

			// No inner row matches: no outer row is looked up.
			none := "select /*+ " + hints + " pk_filter(c) */" + fmt.Sprintf(body, "none")
			tk.MustQuery(none).Check(testkit.Rows())
			require.Contains(t, joinInfo(none), "join_key_probe:{result:empty", joinHint)
		}

		// An outer row outside the bounds is a row without a match for every join type.
		for _, q := range []string{
			`select /*+ leading(h) inl_join(c) %s */ count(*), count(c.row_id) from hdr h left join cells c
				on c.tenant = h.tenant and c.sheet = h.sheet and c.row_id = h.id and c.col_id = 2 and c.val = 'hot' where h.tenant = 1 and h.sheet = 1`,
			`select /*+ inl_join(c@sq) %s */ count(*) from hdr h where h.tenant = 1 and h.sheet = 1 and not exists
				(select /*+ qb_name(sq) */ 1 from cells c where c.tenant = h.tenant and c.sheet = h.sheet and c.row_id = h.id and c.col_id = 2 and c.val = 'hot')`,
			`select /*+ inl_join(c@sq) %s */ count(*) from hdr h where h.tenant = 1 and h.sheet = 1 and exists
				(select /*+ qb_name(sq) */ 1 from cells c where c.tenant = h.tenant and c.sheet = h.sheet and c.row_id = h.id and c.col_id = 2 and c.val = 'hot')`,
		} {
			want := tk.MustQuery(fmt.Sprintf(q, "")).Rows()
			tk.MustExec("set tidb_opt_generate_pk_filter = ON")
			tk.MustQuery(fmt.Sprintf(q, "pk_filter(c)")).Check(want)
			tk.MustQuery(fmt.Sprintf(q, "pk_filter(c@sq)")).Check(want)
			tk.MustExec("set tidb_opt_generate_pk_filter = OFF")
		}

		// A cached plan probes again with the values of each execution.
		tk.MustExec(`prepare stmt from 'select /*+ leading(h) use_index(h, idx_created) inl_join(c) pk_filter(c) */ h.id from hdr h join cells c
			on c.tenant = h.tenant and c.sheet = h.sheet and c.row_id = h.id
			where h.tenant = 1 and h.sheet = ? and h.hidden = 0 and c.col_id = 2 and c.val = ? order by h.created, h.id limit 3'`)
		tk.MustExec("set @s = 1, @v = 'hot'")
		tk.MustQuery("execute stmt using @s, @v").Check(testkit.Rows("109", "108", "107"))
		tk.MustExec("set @v = 'none'")
		tk.MustQuery("execute stmt using @s, @v").Check(testkit.Rows())
		tk.MustExec("set @v = 'cold'")
		tk.MustQuery("execute stmt using @s, @v").Check(testkit.Rows("200", "199", "198"))
		tk.MustExec("set @v = 'hot'")
		tk.MustQuery("execute stmt using @s, @v").Check(testkit.Rows("109", "108", "107"))

		// A join key that isn't the column after the fixed ones isn't probed.
		require.NotContains(t, explainString(tk, `select /*+ leading(h) inl_join(c) pk_filter(c) */ h.id from hdr h join cells c
			on c.tenant = h.tenant and c.sheet = h.sheet and c.row_id = h.id where h.tenant = 1 and h.sheet = 1 and c.val = 'hot'`), "join_key_probe")
	})
}

// A partial index bounds only the statements that imply its condition.
func TestPKRangeProbePartialIndex(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create table t(a int primary key, b int, c int, key idx_b(b) where c is not null, key idx_ba(b, a) where c is not null)`)
	// The rows with a c are 40 to 44 for b = 4; 45 to 49 have none.
	tk.MustExec(`insert into t with recursive s(a) as (select 1 union all select a+1 from s where a < 100)
		select a, a div 10, if(a % 10 < 5, a, null) from s`)

	query := "select /*+ pk_filter(t), use_index(t, primary) */ a from t where b = 4"
	require.NotContains(t, explainString(tk, query), "pk_range_probe")
	tk.MustQuery(query).Sort().Check(testkit.Rows("40", "41", "42", "43", "44", "45", "46", "47", "48", "49"))

	query = "select /*+ pk_filter(t), use_index(t, primary) */ a from t where b = 4 and c is not null"
	require.Contains(t, explainString(tk, query), "pk_range_probe(idx_b, idx_ba)")
	tk.MustQuery(query).Sort().Check(testkit.Rows("40", "41", "42", "43", "44"))
	scanRows, _ := analyzeScan(t, tk, query)
	require.Equal(t, "5", scanRows)

	// A condition on c that depends on a parameter doesn't make the index usable for a cached plan.
	tk.MustExec("prepare stmt from 'select /*+ pk_filter(t), use_index(t, primary) */ a from t where b = ? and (c > ? or ? = 0)'")
	tk.MustExec("set @b = 4, @c = 0, @z = 1")
	tk.MustQuery("execute stmt using @b, @c, @z").Sort().Check(testkit.Rows("40", "41", "42", "43", "44"))
	tk.MustExec("set @z = 0")
	tk.MustQuery("execute stmt using @b, @c, @z").Sort().Check(testkit.Rows("40", "41", "42", "43", "44", "45", "46", "47", "48", "49"))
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
