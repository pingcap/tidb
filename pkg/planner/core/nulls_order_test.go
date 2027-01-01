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

package core_test

import (
	"strconv"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/property"
	"github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

func TestNullsHighOrderAvoidSort(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (id int primary key, a int, b int, c int, key ia(a), key icab(c, a, b))")
	tk.MustExec("insert into t values (1, 2, null, 1), (2, null, 1, 1), (3, 1, 2, 2), (4, null, null, 2), (5, 3, 1, 1)")
	tk.MustExec("create table tp (id int, a int, key ia(a)) partition by hash(id) partitions 3")
	tk.MustExec("insert into tp select id, a from t")
	tk.MustExec("create table tc (k varchar(10) primary key clustered, a int, key ia(a))")
	tk.MustExec("insert into tc values ('x', 2), ('y', null), ('z', 1), ('w', null)")

	// `ISNULL(a), a` (MySQL's idiom for NULLS LAST) orders like a with NULLs high.
	// The index provides the order: its ranges are split into a non-NULL and a NULL
	// group, which are merge sorted with NULLs high.
	for _, tc := range []struct {
		sql  string
		rows []string
	}{
		{"select a from t use index(ia) order by a is null, a", []string{"1", "2", "3", "<nil>", "<nil>"}},
		{"select a from t use index(ia) order by a is null desc, a desc", []string{"<nil>", "<nil>", "3", "2", "1"}},
		{"select a from t use index(ia) order by a is null, a limit 2", []string{"1", "2"}},
		{"select a from t use index(ia) order by a is null desc, a desc limit 3", []string{"<nil>", "<nil>", "3"}},
		{"select id from t use index(ia) order by a is null, a, id limit 4", []string{"3", "1", "5", "2"}},
		{"select id from t use index(ia) order by a is null desc, a desc, id desc limit 3", []string{"4", "2", "5"}},
		{"select a from t use index(ia) where a is null or a < 2 order by a is null, a", []string{"1", "<nil>", "<nil>"}},
		{"select a from t use index(ia) where a > 0 or a is null order by a is null, a", []string{"1", "2", "3", "<nil>", "<nil>"}},
		{"select a from t use index(ia) where a > 1 order by a is null, a", []string{"2", "3"}},
		{"select a, b from t use index(icab) where c = 1 order by a is null, a, b", []string{"2 <nil>", "3 1", "<nil> 1"}},
		{"select c, a, b from t use index(icab) where c in (1, 2) order by a is null, a, b",
			[]string{"2 1 2", "1 2 <nil>", "1 3 1", "2 <nil> <nil>", "1 <nil> 1"}},
		{"select a from tp use index(ia) order by a is null, a limit 4", []string{"1", "2", "3", "<nil>"}},
		{"select k from tc use index(ia) order by a is null desc, a desc, k desc", []string{"y", "w", "x", "z"}},
		// ISNULL(a) in the opposite direction of a puts NULLs at the other end.
		{"select a from t use index(ia) order by isnull(a) desc, a", []string{"<nil>", "<nil>", "1", "2", "3"}},
		// So does a CASE or IF that maps the NULL test to two distinct literals.
		{"select a from t use index(ia) order by case when a is null then 1 else 0 end, a", []string{"1", "2", "3", "<nil>", "<nil>"}},
		{"select a from t use index(ia) order by case when a is null then 1 else 0 end, a limit 2", []string{"1", "2"}},
		{"select a from t use index(ia) order by case when a is null then 1 else 0 end desc, a desc", []string{"<nil>", "<nil>", "3", "2", "1"}},
		{"select a from t use index(ia) order by case when a is null then 0 else 1 end, a desc", []string{"<nil>", "<nil>", "3", "2", "1"}},
		{"select a from t use index(ia) order by case when a is null then 0 else 1 end desc, a", []string{"1", "2", "3", "<nil>", "<nil>"}},
		{"select a from t use index(ia) order by case when a is not null then 0 else 1 end, a", []string{"1", "2", "3", "<nil>", "<nil>"}},
		{"select a from t use index(ia) order by case when a is null then 1 end, a", []string{"1", "2", "3", "<nil>", "<nil>"}},
		{"select a from t use index(ia) order by case when a is null then 'z' else 'a' end, a", []string{"1", "2", "3", "<nil>", "<nil>"}},
		{"select a from t use index(ia) order by case when a is null then cast(1.5 as float) else cast(0.5 as float) end, a", []string{"1", "2", "3", "<nil>", "<nil>"}},
		// Hex and bit literals are compared as the strings CASE/IF evaluates them to,
		// keeping leading zero bytes: X'01' > X'0002'.
		{"select a from t use index(ia) order by case when a is null then X'01' else X'0002' end, a", []string{"1", "2", "3", "<nil>", "<nil>"}},
		{"select a from t use index(ia) order by if(a is null, X'01', X'0002'), a", []string{"1", "2", "3", "<nil>", "<nil>"}},
		{"select a from t use index(ia) order by case when a is null then X'0002' else b'1' end, a", []string{"<nil>", "<nil>", "1", "2", "3"}},
		{"select a from t use index(ia) order by if(a is null, 1, 0), a", []string{"1", "2", "3", "<nil>", "<nil>"}},
		{"select a from t use index(ia) order by if(a is null, 0, 1), a", []string{"<nil>", "<nil>", "1", "2", "3"}},
		{"select a from t use index(ia) order by a is not null, a", []string{"<nil>", "<nil>", "1", "2", "3"}},
		{"select id from t use index(ia) order by case when a is null then 1 else 0 end, a, id limit 4", []string{"3", "1", "5", "2"}},
		{"select a, b from t use index(icab) where c = 1 order by case when a is null then 1 else 0 end, a, b", []string{"2 <nil>", "3 1", "<nil> 1"}},
		// Reversing a nullable column keeps NULLs low, so -a DESC is a ASC NULLS LAST.
		{"select a from t use index(ia) order by -a desc", []string{"1", "2", "3", "<nil>", "<nil>"}},
		{"select a from t use index(ia) order by -a", []string{"<nil>", "<nil>", "3", "2", "1"}},
		{"select a from t use index(ia) order by 0-a desc", []string{"1", "2", "3", "<nil>", "<nil>"}},
		{"select id from t use index(ia) order by -a desc, id", []string{"3", "1", "5", "2", "4"}},
		{"select id from t use index(ia) order by -(a+1), id desc", []string{"4", "2", "5", "1", "3"}},
		{"select a, b from t use index(icab) where c = 1 order by -a desc, b", []string{"2 <nil>", "3 1", "<nil> 1"}},
	} {
		tk.MustQuery("explain format = 'brief' " + tc.sql).CheckNotContain("Sort")
		tk.MustQuery("explain format = 'brief' " + tc.sql).CheckNotContain("TopN")
		tk.MustQuery(tc.sql).Check(testkit.Rows(tc.rows...))
	}

	// Cases that still need a sort.
	for _, tc := range []struct {
		sql  string
		rows []string
	}{
		// Only the first sort item can split its NULLs.
		{"select a, b from t use index(icab) where c = 1 order by a is null, a, b is null, b", []string{"2 <nil>", "3 1", "<nil> 1"}},
		// Operators that order rows themselves know only the default NULL order.
		{"select a, count(*) from t use index(ia) group by a order by a is null, a", []string{"1 1", "2 1", "3 1", "<nil> 2"}},
		{"select /*+ merge_join(t1, t2) */ t1.a from t t1 left join t t2 on t1.a = t2.a order by t1.a is null, t1.a",
			[]string{"1", "2", "3", "<nil>", "<nil>"}},
		{"select x.a from (select a from t use index(ia) order by a limit 10) x order by x.a is null, x.a",
			[]string{"1", "2", "3", "<nil>", "<nil>"}},
		{"select /*+ use_index_merge(t, ia, icab) */ a from t where a = 1 or c = 2 order by a is null, a", []string{"1", "<nil>"}},
		// The CASE must take two distinct literal values, decided by the NULL test of the next column alone.
		{"select a from t use index(ia) order by case when a is null then 1 else 1 end, a", []string{"<nil>", "<nil>", "1", "2", "3"}},
		// A FLOAT result is materialized as float32, where these two literals are equal.
		{"select a from t use index(ia) order by case when a is null then cast(16777217 as float) else cast(16777216 as float) end, a",
			[]string{"<nil>", "<nil>", "1", "2", "3"}},
		{"select a from t use index(ia) order by case when a is null then b else 0 end, a", []string{"<nil>", "1", "2", "3", "<nil>"}},
		{"select a from t use index(ia) order by case when a is null then 1 when a > 2 then 2 else 0 end, a", []string{"1", "2", "<nil>", "<nil>", "3"}},
		{"select a from t use index(ia) order by case when b is null then 1 else 0 end, a", []string{"<nil>", "1", "3", "<nil>", "2"}},
		{"select a from t use index(ia) order by case when a is null then 1 else 0 end, b, a", []string{"2", "3", "1", "<nil>", "<nil>"}},
	} {
		tk.MustQuery("explain format = 'brief' " + tc.sql).CheckContain("Sort")
		tk.MustQuery(tc.sql).Check(testkit.Rows(tc.rows...))
	}

	// Floating-point arithmetic can map distinct values to the same result, so the
	// index order cannot break its ties for later sort items.
	tk.MustExec("create table tf (id int primary key, a double, b double not null, key ia(a), key ib(b))")
	tk.MustExec("insert into tf values (1, 2, 2), (2, 1, 1), (3, null, 3)")
	for _, tc := range []struct {
		sql  string
		rows []string
	}{
		{"select id from tf use index(ia) order by -(a+1e20) desc, id", []string{"1", "2", "3"}},
		{"select id from tf use index(ia) order by a+1e20, id", []string{"3", "1", "2"}},
		{"select id from tf use index(ib) where id < 3 order by b+1e20, id", []string{"1", "2"}},
		{"select id from tf use index(ib) where id < 3 order by -(b+1e20) desc, id", []string{"1", "2"}},
	} {
		tk.MustQuery("explain format = 'brief' " + tc.sql).CheckContain("Sort")
		tk.MustQuery(tc.sql).Check(testkit.Rows(tc.rows...))
	}
	// Negation is exact, and ties of the last sort item may come in any order.
	tk.MustQuery("explain format = 'brief' select id from tf use index(ia) order by -a desc, id").CheckNotContain("Sort")
	tk.MustQuery("select id from tf use index(ia) order by -a desc, id").Check(testkit.Rows("2", "1", "3"))
	tk.MustQuery("explain format = 'brief' select a from tf use index(ia) order by -(a+1e20) desc").CheckNotContain("Sort")

	// Union scan merges the transaction's rows with the default NULL order.
	tk.MustExec("begin")
	tk.MustExec("insert into t values (6, null, 60, 3), (7, 0, 70, 3)")
	tk.MustQuery("explain format = 'brief' select a from t use index(ia) order by a is null, a").CheckContain("Sort")
	tk.MustQuery("select a from t use index(ia) order by a is null, a").Check(testkit.Rows("0", "1", "2", "3", "<nil>", "<nil>", "<nil>"))
	tk.MustExec("rollback")

	// Correlated ranges are rebuilt, and split again, for every outer row. The plan-time range is only a
	// placeholder, which must not stop the index order from being used.
	for _, order := range []string{"t2.a is null, t2.a", "t2.a is null desc, t2.a desc"} {
		rows := tk.MustQuery("explain format = 'brief' select id, (select t2.a from t t2 use index(icab) where t2.c = t1.c order by " + order + " limit 1) from t t1")
		rows.CheckContain("keep order:true")
		rows.CheckNotContain("TopN")
	}
	tk.MustQuery("select id, (select t2.a from t t2 use index(icab) where t2.c = t1.c order by t2.a is null, t2.a limit 1) from t t1 order by id").
		Check(testkit.Rows("1 2", "2 2", "3 1", "4 1", "5 2"))
	tk.MustQuery("select id, (select t2.a from t t2 use index(icab) where t2.c = t1.c order by t2.a is null desc, t2.a desc limit 1) from t t1 order by id").
		Check(testkit.Rows("1 <nil>", "2 <nil>", "3 <nil>", "4 <nil>", "5 <nil>"))

	// Apply reopens a non-covering IndexLookUp with correlated ranges: the first execution
	// (o.x is NULL) has one empty range group, the next one has a non-NULL and a NULL group.
	// The merge sort must still be used for the second execution.
	tk.MustExec("create table ti (id int primary key, c int, a int, b int, key ica(c, a))")
	tk.MustExec("insert into ti values (1, 1, 5, 10), (2, 1, null, 40)")
	tk.MustExec("create table o (id int primary key, x int)")
	tk.MustExec("insert into o values (1, null), (2, 1)")
	rows := tk.MustQuery("explain format = 'brief' select o.id, (select i.b from ti i use index(ica) where i.c = o.x order by i.a is null, i.a limit 1) from o")
	rows.CheckContain("keep order:true")
	rows.CheckNotContain("TopN")
	tk.MustQuery("select o.id, (select i.b from ti i use index(ica) where i.c = o.x order by i.a is null desc, i.a desc limit 1) from o order by o.id").
		Check(testkit.Rows("1 <nil>", "2 40"))
	tk.MustQuery("select o.id, (select i.b from ti i use index(ica) where i.c = o.x order by i.a is null, i.a limit 1) from o order by o.id").
		Check(testkit.Rows("1 <nil>", "2 10"))

	// A correlated TIMESTAMP bound can be invalid for some outer rows ('2024-00-10'). The range then falls
	// back to a full range with the predicate kept as a filter, so the NULLs cannot be split off by range
	// and the sort is kept.
	tk.MustExec("set sql_mode = ''")
	tk.MustExec("create table tts (id int primary key, ts timestamp null, a int, b int, key itsa(ts, a))")
	tk.MustExec("create table odt (id int primary key, dt datetime)")
	tk.MustExec("insert into odt values (1, '2024-03-10 04:00:00'), (2, '2024-00-10 00:00:00')")
	tk.MustExec("insert into tts values (1, '2024-03-10 04:00:00', null, 10), (2, '2024-03-10 04:00:00', 1, 20), (3, null, 0, 30)")
	tk.MustExec("set sql_mode = default")
	for _, hint := range []string{"", " use index(itsa)"} {
		sql := "select o.id, (select i.b from tts i" + hint + " where i.ts = o.dt order by i.a is null, i.a limit 1) from odt o order by o.id"
		tk.MustQuery(sql).Check(testkit.Rows("1 20", "2 <nil>"))
		sql = "select o.id, (select i.b from tts i" + hint + " where i.ts = o.dt order by i.a is null desc, i.a desc limit 1) from odt o order by o.id"
		tk.MustQuery(sql).Check(testkit.Rows("1 10", "2 <nil>"))
	}
	tk.MustQuery("explain format = 'brief' select o.id, (select i.b from tts i use index(itsa) where i.ts = o.dt order by i.a is null, i.a limit 1) from odt o").CheckContain("TopN")

	// String CASE/IF literals are compared under the result collation. Literals equal under it
	// (case or trailing spaces under PAD SPACE) give equal keys, so the sort is kept; distinct
	// ones decide the NULL side by that collation. Non-covering access (s, x) is checked too.
	tk.MustExec("create table ts (id int primary key, s varchar(10) collate utf8mb4_general_ci, x int, key is_(s))")
	tk.MustExec("insert into ts values (1, 'b', 1), (2, null, 2), (3, 'A', 3), (4, 'c', 4), (5, null, 5)")
	nullsLow := []string{"<nil> 2", "<nil> 5", "A 3", "b 1", "c 4"}
	nullsHigh := []string{"A 3", "b 1", "c 4", "<nil> 2", "<nil> 5"}
	for _, tc := range []struct {
		names    string
		order    string
		needSort bool
		rows     []string
	}{
		{"utf8mb4_general_ci", "case when s is null then 'A' else 'a' end, s", true, nullsLow},
		{"utf8mb4_general_ci", "if(s is null, 'A', 'a'), s", true, nullsLow},
		{"utf8mb4_general_ci", "case when s is null then 'a ' else 'a' end, s", true, nullsLow},
		{"utf8mb4_general_ci", "if(s is null, 'a ', 'a'), s", true, nullsLow},
		{"utf8mb4_bin", "case when s is null then 'a ' else 'a' end, s", true, nullsLow},
		{"utf8mb4_general_ci", "case when s is null then 'B' else 'a' end, s", false, nullsHigh},
		{"utf8mb4_general_ci", "if(s is null, 'B', 'a'), s", false, nullsHigh},
		// Under utf8mb4_bin 'B' < 'a', so the NULLs stay low.
		{"utf8mb4_bin", "case when s is null then 'B' else 'a' end, s", false, nullsLow},
		{"utf8mb4_general_ci", "case when s is null then 'B' collate utf8mb4_bin else 'a' end, s", false, nullsLow},
	} {
		tk.MustExec("set names utf8mb4 collate " + tc.names)
		sql := "select s, x from ts use index(is_) order by " + tc.order
		if tc.needSort {
			tk.MustQuery("explain format = 'brief' " + sql).CheckContain("Sort")
		} else {
			tk.MustQuery("explain format = 'brief' " + sql).CheckNotContain("Sort")
		}
		tk.MustQuery(sql).Check(testkit.Rows(tc.rows...))
	}
	tk.MustExec("set names utf8mb4")
}

func TestNullsHighOrderPlanCache(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (id int primary key, a int, c int, key ia(a), key ica(c, a))")
	tk.MustExec("insert into t values (1, 2, 1), (2, null, 1), (3, 1, 2), (4, null, 2), (5, 3, 1)")
	tk.MustExec("set @@tidb_enable_prepared_plan_cache = 1")

	// The cached plan was built for ranges without NULLs; the rebuilt ranges contain them.
	tk.MustExec("prepare st from 'select a from t use index(ia) where a <=> ? or a <=> ? order by a is null, a'")
	tk.MustExec("set @x = 1, @y = 3")
	tk.MustQuery("execute st using @x, @y").Check(testkit.Rows("1", "3"))
	tk.MustQuery("execute st using @x, @y").Check(testkit.Rows("1", "3"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
	tk.MustExec("set @x = null")
	tk.MustQuery("execute st using @x, @y").Check(testkit.Rows("3", "<nil>", "<nil>"))

	tk.MustExec("prepare st from 'select a from t use index(ica) where c = ? order by a is null desc, a desc limit 2'")
	tk.MustExec("set @x = 1")
	tk.MustQuery("execute st using @x").Check(testkit.Rows("<nil>", "3"))
	tk.MustExec("set @x = 2")
	tk.MustQuery("execute st using @x").Check(testkit.Rows("<nil>", "1"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))

	// The cached plan groups the ranges by c, which holds one value in each of [1,1] and [3,3]. The rebuilt
	// ranges for (1, 2) are merged into [1,2], so the grouping no longer applies and the plan must not be reused.
	tk.MustExec("create table t2 (c int, a int, key k(c, a))")
	tk.MustExec("insert into t2 values (1, 7), (2, 3), (3, 1), (1, null)")
	for _, where := range []string{"c = ? or c = ?", "c in (?, ?)"} {
		tk.MustExec("prepare st from 'select c, a from t2 use index(k) where " + where + " order by a is null, a'")
		tk.MustExec("set @x = 1, @y = 3")
		tk.MustQuery("execute st using @x, @y").Check(testkit.Rows("3 1", "1 7", "1 <nil>"))
		tk.MustQuery("execute st using @x, @y").Check(testkit.Rows("3 1", "1 7", "1 <nil>"))
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
		tk.MustExec("set @y = 2")
		tk.MustQuery("execute st using @x, @y").Check(testkit.Rows("2 3", "1 7", "1 <nil>"))
		tk.MustExec("set @y = 3")
		tk.MustQuery("execute st using @x, @y").Check(testkit.Rows("3 1", "1 7", "1 <nil>"))

		// The same grouping serves a plain ORDER BY through the IN-list merge sort.
		tk.MustExec("prepare st from 'select c, a from t2 use index(k) where " + where + " order by a'")
		tk.MustExec("set @x = 1, @y = 3")
		tk.MustQuery("execute st using @x, @y").Check(testkit.Rows("1 <nil>", "3 1", "1 7"))
		tk.MustQuery("execute st using @x, @y").Check(testkit.Rows("1 <nil>", "3 1", "1 7"))
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
		tk.MustExec("set @y = 2")
		tk.MustQuery("execute st using @x, @y").Check(testkit.Rows("1 <nil>", "2 3", "1 7"))
	}

	// The CASE values are parameters, so the cached plan must not rely on their order.
	tk.MustExec("prepare st from 'select a from t use index(ia) order by case when a is null then ? else ? end, a'")
	tk.MustExec("set @x = 1, @y = 0")
	tk.MustQuery("execute st using @x, @y").Check(testkit.Rows("1", "2", "3", "<nil>", "<nil>"))
	tk.MustExec("set @x = 0, @y = 1")
	tk.MustQuery("execute st using @x, @y").Check(testkit.Rows("<nil>", "<nil>", "1", "2", "3"))
}

func TestMatchItems(t *testing.T) {
	ctx := mock.NewContext()
	newCol := func() *expression.Column {
		return &expression.Column{UniqueID: ctx.GetSessionVars().AllocPlanColumnID(), RetType: types.NewFieldType(mysql.TypeLonglong)}
	}
	a, b := newCol(), newCol()
	isNullA := expression.NewFunctionInternal(ctx.GetExprCtx(), ast.IsNull, types.NewFieldType(mysql.TypeTiny), a)
	aPlus1 := expression.NewFunctionInternal(ctx.GetExprCtx(), ast.Plus, types.NewFieldType(mysql.TypeLonglong), a, expression.NewOne())
	prop := func(items ...property.SortItem) *property.PhysicalProperty {
		return &property.PhysicalProperty{SortItems: items}
	}
	by := func(expr expression.Expression, desc bool) *util.ByItems {
		return &util.ByItems{Expr: expr, Desc: desc}
	}

	cases := []struct {
		prop  *property.PhysicalProperty
		items []*util.ByItems
		match bool
	}{
		// An empty property matches anything, even non-column items.
		{prop(), []*util.ByItems{by(aPlus1, false)}, true},
		{prop(property.SortItem{Col: a}), []*util.ByItems{by(a, false), by(aPlus1, false)}, true},
		{prop(property.SortItem{Col: a}), []*util.ByItems{by(a, true)}, false},
		{prop(property.SortItem{Col: a}, property.SortItem{Col: b}), []*util.ByItems{by(a, false)}, false},
		{prop(property.SortItem{Col: a}), []*util.ByItems{by(aPlus1, false)}, false},
		// `ISNULL(a), a` with the same direction is a NULLs-high order on a.
		{prop(property.SortItem{Col: a, NullsHigh: true}), []*util.ByItems{by(isNullA, false), by(a, false)}, true},
		{prop(property.SortItem{Col: a, Desc: true, NullsHigh: true}, property.SortItem{Col: b}),
			[]*util.ByItems{by(isNullA, true), by(a, true), by(b, false)}, true},
		// `ISNULL(a) DESC, a` keeps NULLs low, which is the plain order on a.
		{prop(property.SortItem{Col: a}), []*util.ByItems{by(isNullA, true), by(a, false)}, true},
		{prop(property.SortItem{Col: a, NullsHigh: true}), []*util.ByItems{by(isNullA, true), by(a, false)}, false},
		// NullsHigh must not match a plain column item.
		{prop(property.SortItem{Col: a, NullsHigh: true}), []*util.ByItems{by(a, false)}, false},
		{prop(property.SortItem{Col: a}), []*util.ByItems{by(isNullA, false), by(a, false)}, false},
	}
	for i, c := range cases {
		require.Equal(t, c.match, core.MatchItems(c.prop, c.items), "case %d", i)
	}
}

func TestNullsOrderResults(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (id int primary key, a int, b int not null, key ia(a), key iab(a, b))")
	tk.MustExec("insert into t values (1, 2, 10), (2, null, 20), (3, 1, 30), (4, null, 40), (5, 3, 50)")

	tk.MustQuery("select id from t order by a").Check(testkit.Rows("2", "4", "3", "1", "5"))
	tk.MustQuery("select id from t order by a nulls first, id").Check(testkit.Rows("2", "4", "3", "1", "5"))
	tk.MustQuery("select id from t order by a nulls last, id").Check(testkit.Rows("3", "1", "5", "2", "4"))
	tk.MustQuery("select id from t order by a asc nulls last, id").Check(testkit.Rows("3", "1", "5", "2", "4"))
	tk.MustQuery("select id from t order by a desc nulls first, id").Check(testkit.Rows("2", "4", "5", "1", "3"))
	tk.MustQuery("select id from t order by a desc nulls last, id").Check(testkit.Rows("5", "1", "3", "2", "4"))
	tk.MustQuery("select id from t order by a desc, id").Check(testkit.Rows("5", "1", "3", "2", "4"))

	// TopN, including when pushed down to the coprocessor.
	tk.MustQuery("select id from t order by a nulls last, id limit 4").Check(testkit.Rows("3", "1", "5", "2"))
	tk.MustQuery("select id from t order by a desc nulls first, id limit 3").Check(testkit.Rows("2", "4", "5"))
	tk.MustQuery("select id from t order by a desc nulls first, id limit 2, 2").Check(testkit.Rows("5", "1"))

	// Expressions, positions and aliases.
	tk.MustQuery("select id, a + 1 as x from t order by x nulls last, id").Check(testkit.Rows("3 2", "1 3", "5 4", "2 <nil>", "4 <nil>"))
	tk.MustQuery("select id, a from t order by 2 nulls last, 1").Check(testkit.Rows("3 1", "1 2", "5 3", "2 <nil>", "4 <nil>"))

	// The clause is ignored silently for expressions that cannot be NULL.
	tk.MustQuery("select id from t order by b desc nulls first").Check(testkit.Rows("5", "4", "3", "2", "1"))
	tk.MustQuery("explain format = 'brief' select id from t order by b nulls last").CheckNotContain("isnull")
	tk.MustQuery("explain format = 'brief' select id from t order by id nulls last").CheckNotContain("isnull")
	tk.MustQuery("show warnings").Check(testkit.Rows())
	// ... but not for NOT NULL columns on the inner side of an outer join.
	tk.MustQuery("select t1.id, t2.b from t t1 left join t t2 on t1.id = t2.id + 3 order by t2.b nulls last, t1.id").
		Check(testkit.Rows("4 10", "5 20", "1 <nil>", "2 <nil>", "3 <nil>"))

	// Set operations, DELETE and UPDATE.
	tk.MustQuery("(select a from t where id < 3) union all (select a from t where id >= 3) order by a nulls last").
		Check(testkit.Rows("1", "2", "3", "<nil>", "<nil>"))
	tk.MustQuery("select group_concat(id order by a nulls last, id) from t").Check(testkit.Rows("3,1,5,2,4"))
	tk.MustQuery("select group_concat(id order by a desc nulls first, id) from t").Check(testkit.Rows("2,4,5,1,3"))
	tk.MustExec("update t set b = b + 1 order by a nulls last limit 3")
	tk.MustQuery("select id from t where b % 10 = 1 order by id").Check(testkit.Rows("1", "3", "5"))
	tk.MustExec("delete from t order by a desc nulls first limit 2")
	tk.MustQuery("select id from t order by id").Check(testkit.Rows("1", "3", "5"))

	// Window functions.
	tk.MustExec("insert into t values (2, null, 20), (4, null, 40)")
	tk.MustQuery("select id, row_number() over (order by a nulls last, id) from t order by id").
		Check(testkit.Rows("1 2", "2 4", "3 1", "4 5", "5 3"))
	tk.MustQuery("select id, rank() over (order by a desc nulls first) from t order by id").
		Check(testkit.Rows("1 4", "2 1", "3 5", "4 1", "5 3"))
	tk.MustQuery("select id, sum(id) over (order by a nulls last range between unbounded preceding and current row) from t order by id").
		Check(testkit.Rows("1 4", "2 15", "3 3", "4 15", "5 9"))
	tk.MustGetErrMsg("select sum(id) over (order by a nulls last range between 1 preceding and current row) from t",
		"[planner:1235]This version of TiDB doesn't yet support 'NULLS FIRST/LAST in the ORDER BY of a RANGE frame with an offset'")
	tk.MustQuery("select sum(id) over (order by b nulls last range between 1 preceding and current row) from t order by id").
		Check(testkit.Rows("1", "2", "3", "4", "5"))

	// A non-deterministic expression is evaluated once per row, not once for
	// ISNULL(expr) and again for expr: each statement takes one sequence value per row.
	tk.MustExec("create sequence s")
	key := "if(nextval(s) % 2 = 1, null, id)"
	for _, tc := range []struct {
		sql  string
		vals int
	}{
		{"select id from t order by " + key + " nulls last", 5},
		{"select id from t order by " + key + " desc nulls first limit 2", 5},
		{"(select id from t) union all (select id from t) order by " + key + " nulls last", 10},
		{"update t set b = b order by " + key + " nulls last", 5},
		{"delete from t order by " + key + " nulls last", 5},
		{"select id from (select id, " + key + " as x from t) d order by x nulls last", 5},
	} {
		tk.MustExec("begin")
		before, err := strconv.Atoi(tk.MustQuery("select nextval(s)").Rows()[0][0].(string))
		require.NoError(t, err)
		if strings.HasPrefix(tc.sql, "update") || strings.HasPrefix(tc.sql, "delete") {
			tk.MustExec(tc.sql)
		} else {
			tk.MustQuery(tc.sql)
		}
		after, err := strconv.Atoi(tk.MustQuery("select nextval(s)").Rows()[0][0].(string))
		require.NoError(t, err)
		tk.MustExec("rollback")
		require.Equal(t, tc.vals, after-before-1, tc.sql)
	}
	sql := "select id from t order by " + key + " nulls last"
	tk.MustQuery("explain format = 'brief' " + sql).CheckContain("isnull(Column#")
	tk.MustQuery("explain format = 'brief' " + sql).CheckNotContain("isnull(if(")
	tk.MustGetErrMsg("select group_concat(id order by "+key+" nulls last) from t",
		"[planner:1235]This version of TiDB doesn't yet support 'NULLS FIRST/LAST on a non-deterministic expression in the ORDER BY of GROUP_CONCAT'")
	tk.MustGetErrMsg("select row_number() over (order by "+key+" nulls last) from t",
		"[planner:1235]This version of TiDB doesn't yet support 'NULLS FIRST/LAST on a non-deterministic expression in the ORDER BY of a window'")
	// A column computed by a non-deterministic expression below would be
	// substituted into both by items.
	derived := "(select id, " + key + " as x from t) d"
	tk.MustGetErrMsg("select group_concat(id order by x nulls last) from "+derived,
		"[planner:1235]This version of TiDB doesn't yet support 'NULLS FIRST/LAST on a non-deterministic expression in the ORDER BY of GROUP_CONCAT'")
	tk.MustGetErrMsg("select row_number() over (order by x nulls last) from "+derived,
		"[planner:1235]This version of TiDB doesn't yet support 'NULLS FIRST/LAST on a non-deterministic expression in the ORDER BY of a window'")
	tk.MustGetErrMsg("select nextval(s) as x from t order by if(nextval(s) > 0, x, null) nulls last",
		"[planner:1235]This version of TiDB doesn't yet support 'NULLS FIRST/LAST on a non-deterministic expression over a non-deterministic column'")
	// The column added to evaluate the key once is not a position to order by.
	tk.MustGetErrMsg("select a from t order by if(rand() < 0.5, null, a) nulls last, 2",
		"[planner:1054]Unknown column '2' in 'order clause'")
	tk.MustGetErrMsg("(select 1 as a) union all (select 2) order by if(rand() < 0.5, null, a) nulls last, 2",
		"[planner:1054]Unknown column '2' in 'global ORDER clause'")
	// A cached plan keeps RANDOM_BYTES() as a deferred constant, which is
	// evaluated anew each time: it is evaluated once too, including when a
	// TopN would be pushed below the projection that evaluates it.
	for _, limit := range []string{"", " limit 2"} {
		tk.MustExec("prepare st from 'select id from t order by if(ord(random_bytes(1)) < ?, null, a) nulls last" + limit + "'")
		tk.MustExec("set @p = 128")
		tk.MustQuery("execute st using @p")
		plan := tk.MustQuery("explain for connection " + strconv.FormatUint(tk.Session().ShowProcess().ID, 10))
		plan.CheckContain("isnull(Column#")
		plan.CheckNotContain("isnull(if(")
	}

	// A deterministic window key is fine.
	tk.MustQuery("select id, row_number() over (order by a nulls last, id) from t order by id").
		Check(testkit.Rows("1 2", "2 4", "3 1", "4 5", "5 3"))

	// NULLS FIRST/LAST only applies to ORDER BY.
	tk.MustGetErrMsg("select a from t group by a nulls last",
		"[planner:1235]This version of TiDB doesn't yet support 'NULLS FIRST/LAST in GROUP BY'")
	tk.MustGetErrMsg("select row_number() over (partition by a nulls last) from t",
		"[planner:1235]This version of TiDB doesn't yet support 'NULLS FIRST/LAST in PARTITION BY'")
}
