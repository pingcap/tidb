// Copyright 2024 PingCAP, Inc.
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
	"strconv"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testdata"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/stretchr/testify/require"
)

func runPredicatePushdownTestData(t *testing.T, tk *testkit.TestKit, name string) {
	var input []string
	var output []struct {
		SQL     string
		Plan    []string
		Warning []string
	}
	predicatePushdownSuiteData := GetPredicatePushdownSuiteData()
	predicatePushdownSuiteData.LoadTestCasesByName(name, t, &input, &output)
	require.Equal(t, len(input), len(output))
	for i := range input {
		if strings.Contains(input[i], "set") {
			tk.MustExec(input[i])
			continue
		}
		testdata.OnRecord(func() {
			output[i].SQL = input[i]
			output[i].Plan = testdata.ConvertRowsToStrings(tk.MustQuery("explain format = 'brief' " + input[i]).Rows())
			output[i].Warning = testdata.ConvertRowsToStrings(tk.MustQuery("show warnings").Rows())
		})
		tk.MustQuery("explain format = 'brief' " + input[i]).Check(testkit.Rows(output[i].Plan...))
		tk.MustQuery("show warnings").Check(testkit.Rows(output[i].Warning...))
	}
}

func TestConstantPropagateWithCollation(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	// create table
	tk.MustExec("use test")
	tk.MustExec("create table t (id int primary key, name varchar(20));")

	runPredicatePushdownTestData(t, tk, "TestConstantPropagateWithCollation")
}

func TestLikeColumnPropagation(t *testing.T) {
	store := testkit.CreateMockStore(t)
	for _, collation := range []string{"utf8mb4_general_ci", "utf8mb4_bin"} {
		t.Run(collation, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("drop table if exists o, i")
			tk.MustExec("create table o (k varchar(10) not null) charset utf8mb4 collate " + collation)
			tk.MustExec("create table i (k varchar(10) not null) charset utf8mb4 collate " + collation)
			tk.MustExec("insert into o values ('a ')")
			tk.MustExec("insert into i values ('a')")
			for _, op := range []string{"like", "ilike"} {
				t.Run(op, func(t *testing.T) {
					tk := testkit.NewTestKit(t, store)
					tk.MustExec("use test")
					// Equality ignores trailing spaces, but pattern matching does not.
					tk.MustQuery("select hex(o.k), hex(i.k), o.k " + op + " 'a_' from o left join i on o.k = i.k").Check(testkit.Rows("6120 61 1"))
					for _, join := range []string{"o left join i", "i right join o", "o join i"} {
						tk.MustQuery("select hex(o.k), hex(i.k) from " + join + " on o.k = i.k where o.k " + op + " 'a_'").Check(testkit.Rows("6120 61"))
						tk.MustQuery("explain format='brief' select hex(o.k), hex(i.k) from " + join + " on o.k = i.k where o.k " + op + " 'a_'").CheckNotContain(op + "(test.i.k")
						// Also cover a pattern predicate nested under NOT.
						tk.MustQuery("select hex(o.k), hex(i.k) from " + join + " on o.k = i.k where o.k not " + op + " 'a'").Check(testkit.Rows("6120 61"))
						// The pattern operand must not be substituted either.
						tk.MustQuery("select hex(o.k), hex(i.k) from " + join + " on o.k = i.k where 'a ' " + op + " o.k").Check(testkit.Rows("6120 61"))
					}
					tk.MustQuery("select hex(o.k), hex(i.k) from o left join i on o.k = i.k and o.k " + op + " 'a_'").Check(testkit.Rows("6120 61"))
				})
			}
		})
	}
	for _, collation := range []string{"binary", "utf8mb4_0900_bin"} {
		t.Run(collation, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("drop table if exists o, i")
			charset := "utf8mb4"
			if collation == "binary" {
				charset = "binary"
			}
			tk.MustExec("create table o (k varchar(10) not null) charset " + charset + " collate " + collation)
			tk.MustExec("create table i (k varchar(10) not null) charset " + charset + " collate " + collation)
			tk.MustExec("insert into o values ('a ')")
			tk.MustExec("insert into i values ('a'), ('a ')")
			for _, op := range []string{"like", "ilike"} {
				for _, join := range []string{"o left join i", "i right join o", "o join i"} {
					query := "select hex(o.k), hex(i.k) from " + join + " on o.k = i.k where o.k " + op + " 'a_'"
					tk.MustQuery(query).Check(testkit.Rows("6120 6120"))
					tk.MustQuery("explain format='brief' " + query).CheckContain(op + "(test.i.k")
				}
			}
		})
	}
	t.Run("numeric_binary_collation", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("drop table if exists o, i")
		tk.MustExec("create table o (k decimal(4,2) not null)")
		tk.MustExec("create table i (k decimal(4,1) not null)")
		tk.MustExec("insert into o values (1)")
		tk.MustExec("insert into i values (1)")
		for _, op := range []string{"like", "ilike"} {
			tk.MustQuery("select o.k, i.k from o left join i on o.k = i.k where o.k " + op + " '1.__'").Check(testkit.Rows("1.00 1.0"))
		}
	})
}

func TestIssue73283(t *testing.T) {
	t.Run("anti_join_computed_decimal_scale", func(t *testing.T) {
		tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
		tk.MustExec("use test")
		tk.MustExec("create table d1 (n decimal(6,2) not null, d int not null)")
		tk.MustExec("create table d2 like d1")
		tk.MustExec("insert into d1 values (1,0)")
		tk.MustExec("insert into d2 values (1,1)")
		const outer = "(select ifnull(round(n,d),0) k from d1) o"
		const inner = "(select ifnull(round(n,d),0) k from d2) i"
		for _, tp := range []string{"binary", "char(30) character set binary"} {
			length := "length(cast(o.k as " + tp + "))"
			tk.MustQuery("select o.k = i.k, " + length + ", length(cast(i.k as " + tp + ")) from " +
				outer + ", " + inner).Check(testkit.Rows("1 1 3"))
			tk.MustQuery("select o.k from " + outer + " where " + length + " = 1 " +
				"and o.k not in (select i.k from " + inner + ")").Check(testkit.Rows())
		}
	})
	t.Run("anti_join_key_representation", func(t *testing.T) {
		tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
		tk.MustExec("use test")
		tk.MustExec("create table o (k decimal(4,2) not null)")
		tk.MustExec("insert into o values (1)")
		for _, tp := range []string{"decimal(4,2)", "decimal(4,1)", "decimal(5,2)"} {
			tk.MustExec("create table i (k " + tp + " not null)")
			tk.MustExec("insert into i values (1)")
			tk.MustQuery("select o.k from o where length(cast(o.k as binary)) = 4 " +
				"and not exists (select 1 from i where i.k = o.k)").Check(testkit.Rows())
			tk.MustExec("drop table i")
		}
		tk.MustExec("drop table o")

		// Equality ignores the trailing space, but CONCAT preserves it.
		tk.MustExec("create table o (s varchar(10) collate utf8mb4_bin not null)")
		tk.MustExec("create table i like o")
		tk.MustExec("insert into o values ('a')")
		tk.MustExec("insert into i values ('a ')")
		const antiJoin = " and not exists (select 1 from i where i.s = o.s)"
		query := "select o.s from o where concat(o.s, 'x') = 'ax'" + antiJoin
		tk.MustQuery(query).Check(testkit.Rows())
		tk.MustQuery("explain format='brief' " + query).CheckNotContain("concat(test.i.s")
		// Direct comparisons and IN lists still restrict the inner scan.
		for _, tc := range []struct{ pred, inner string }{
			{"o.s < 'z'", "lt(test.i.s,"},
			{"o.s in ('a', 'b')", "in(test.i.s,"},
		} {
			query = "select o.s from o where " + tc.pred + antiJoin
			tk.MustQuery(query).Check(testkit.Rows())
			tk.MustQuery("explain format='brief' " + query).CheckContain(tc.inner)
		}
	})
	t.Run("anti_join_temporal_and_bit_casts", func(t *testing.T) {
		tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
		tk.MustExec("use test")
		for _, tc := range []struct {
			outer, inner, value, length string
		}{
			{"datetime(6)", "datetime(0)", "'2024-01-01 00:00:00'", "26"},
			{"timestamp(6)", "timestamp(0)", "'2024-01-01 00:00:00'", "26"},
			{"time(6)", "time(0)", "'12:00:00'", "15"},
			{"bit(8)", "bit(16)", "1", "1"},
		} {
			tk.MustExec("create table o (k " + tc.outer + " not null)")
			tk.MustExec("insert into o values (" + tc.value + ")")
			for _, inner := range []string{tc.outer, tc.inner} {
				tk.MustExec("create table i (k " + inner + " not null)")
				tk.MustExec("insert into i values (" + tc.value + ")")
				query := "select o.k from o where length(cast(o.k as char(30) character set binary)) = " + tc.length +
					" and not exists (select 1 from i where i.k = o.k)"
				tk.MustQuery(query).Check(testkit.Rows())
				plan := tk.MustQuery("explain format='brief' " + query)
				if inner == tc.outer {
					plan.CheckContain("length(cast(test.i.k")
				} else {
					plan.CheckNotContain("length(cast(test.i.k")
				}
				tk.MustExec("drop table i")
			}
			tk.MustExec("drop table o")
		}
	})
	t.Run("anti_join_enum_and_set_casts", func(t *testing.T) {
		tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
		tk.MustExec("use test")
		for _, typ := range []string{"enum", "set"} {
			tk.MustExec("create table o (k " + typ + "('a','b') character set binary not null)")
			tk.MustExec("insert into o values ('a')")
			for _, order := range []string{"('a','b')", "('b','a')"} {
				tk.MustExec("create table i (k " + typ + order + " character set binary not null)")
				tk.MustExec("insert into i values ('a')")
				query := "select o.k from o where not exists (select 1 from i where i.k = o.k and cast(o.k as signed) = 1)"
				tk.MustQuery(query).Check(testkit.Rows())
				plan := tk.MustQuery("explain format='brief' " + query)
				if order == "('a','b')" {
					plan.CheckContain("cast(test.i.k")
				} else {
					plan.CheckNotContain("cast(test.i.k")
				}
				tk.MustExec("drop table i")
			}
			tk.MustExec("drop table o")
		}
	})
	t.Run("anti_join_random_bytes", func(t *testing.T) {
		tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
		tk.MustExec("use test")
		tk.MustExec("set names binary")
		tk.MustExec("create table o (k bigint not null)")
		tk.MustExec("create table i like o")
		tk.MustExec("insert into o values (1)")
		tk.MustExec("insert into i values (1)")
		// Every outer row has a match regardless of the random draw.
		// Check the plan so a lucky draw cannot hide a second evaluation.
		query := "select o.k from o where ord(random_bytes(o.k)) < 128 and not exists (select 1 from i where i.k = o.k)"
		plan := tk.MustQuery("explain format='brief' " + query)
		plan.CheckContain("random_bytes(test.o.k)")
		plan.CheckNotContain("random_bytes(test.i.k)")
		tk.MustQuery(query).Check(testkit.Rows())
	})
	t.Run("anti_join_deferred_random_bytes", func(t *testing.T) {
		tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
		tk.MustExec("use test")
		tk.MustExec("set names binary")
		tk.MustExec("set tidb_enable_prepared_plan_cache = 1")
		tk.MustExec("create table o (k bigint not null)")
		tk.MustExec("create table i like o")
		tk.MustExec("insert into o values (128)")
		tk.MustExec("insert into i values (128)")
		// With plan caching the right-hand side is a deferred constant. Check
		// both column and constant propagation independently of the random draw.
		for _, tc := range []struct{ predicate, op string }{
			{"o.k > ord(random_bytes(1))", "gt"},
			{"o.k = 128 + ord(random_bytes(1)) % 2", "eq"},
		} {
			tk.MustExec("prepare st from 'select o.k from o where " + tc.predicate +
				" and not exists (select 1 from i where i.k = o.k)'")
			first := tk.MustQuery("execute st")
			cached := tk.MustQuery("execute st")
			require.True(t, tk.Session().GetSessionVars().FoundInPlanCache)
			process := tk.Session().ShowProcess()
			tk.Session().SetSessionManager(&testkit.MockSessionManager{PS: []*util.ProcessInfo{process}})
			plan := tk.MustQuery(fmt.Sprintf("explain for connection %d", process.ID))
			plan.CheckContain("eq(test.o.k, test.i.k)")
			plan.CheckContain(tc.op + "(test.o.k,")
			require.Equal(t, 1, strings.Count(fmt.Sprint(plan.Rows()), "test.i.k"), tc.predicate)
			first.Check(testkit.Rows())
			cached.Check(testkit.Rows())
			tk.MustExec("deallocate prepare st")
		}
	})
	t.Run("anti_join_enum_zero", func(t *testing.T) {
		tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
		tk.MustExec("use test")
		tk.MustExec("set names binary")
		tk.MustExec("create table o (k enum('', 'a') character set binary not null)")
		tk.MustExec("create table i like o")
		tk.MustExec("insert into o values ('')")
		tk.MustExec("insert ignore into i values ('invalid')")
		tk.MustQuery("select o.k = i.k, cast(o.k as signed), cast(i.k as signed) from o, i").Check(testkit.Rows("1 1 0"))
		query := "select count(*) from o where not exists (select 1 from i where i.k = o.k and cast(o.k as signed) = 1)"
		tk.MustQuery(query).Check(testkit.Rows("0"))
		tk.MustQuery("explain format='brief' " + query).CheckNotContain("cast(test.i.k")
	})
	t.Run("anti_join_json_type", func(t *testing.T) {
		tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
		tk.MustExec("use test")
		// Use the same collation as the JSON key so the collation check alone
		// cannot prevent the unsafe substitution.
		tk.MustExec("set names binary")
		tk.MustExec("create table o (k json not null)")
		tk.MustExec("create table i like o")
		tk.MustExec("insert into o values ('1')")
		tk.MustExec("insert into i values ('1.0')")
		tk.MustQuery("select json_type(o.k), json_type(i.k), o.k = i.k from o, i").Check(testkit.Rows("INTEGER DOUBLE 1"))
		query := "select o.k from o where json_type(o.k) = 'INTEGER' and not exists (select 1 from i where i.k = o.k)"
		tk.MustQuery(query).Check(testkit.Rows())
		tk.MustQuery("explain format='brief' " + query).CheckNotContain("json_type(test.i.k)")
	})
	t.Run("anti_join_json_constants", func(t *testing.T) {
		tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
		tk.MustExec("use test")
		tk.MustExec("create table o (k json not null)")
		tk.MustExec("create table i like o")
		tk.MustExec("insert into o values ('[1]')")
		tk.MustExec("insert into i values ('[1.0]')")
		// The scalar subquery produces a JSON constant before propagation.
		// The two keys compare equal, but only the integer matches this bound.
		const bound = "(select json_array(0.999999999))"
		tk.MustQuery("select o.k = i.k, o.k <= " + bound + ", i.k <= " + bound + " from o, i").Check(testkit.Rows("1 1 0"))
		for _, pred := range []string{"<= " + bound, "= " + bound, "in (" + bound + ", (select json_array(2)))"} {
			query := "select o.k from o where o.k " + pred + " and not exists (select 1 from i where i.k = o.k)"
			tk.MustQuery(query).Check(testkit.Rows())
			tk.MustQuery("explain format='brief' " + query).CheckNotContain("(test.i.k,")
		}
	})
	t.Run("nested_in_non_null_keys", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t (id bigint primary key)")
		tk.MustExec("create table a (id bigint primary key auto_increment, t_id bigint, key(t_id))")
		tk.MustExec("create table b (id bigint primary key auto_increment, t_id bigint, key(t_id))")
		tk.MustExec("insert into t values (1),(2),(3),(4),(5),(6),(7),(8),(9),(10),(11),(12),(13),(14),(15),(16),(17),(18),(19),(20)")
		tk.MustExec("insert into a(t_id) values (1),(3),(3),(5),(7),(null)")
		tk.MustExec("insert into b(t_id) values (2),(3),(8),(11),(15),(null)")
		for _, rewrite := range []string{"ON", "OFF"} {
			for _, tc := range []struct {
				name   string
				filter string
				rows   []string
			}{
				{name: "single_value", filter: "o.id in (3)", rows: []string{"3"}},
				{name: "multiple_values", filter: "o.id in (3,7,11,17)", rows: []string{"3", "7", "11"}},
				{name: "range", filter: "o.id between 3 and 8", rows: []string{"3", "5", "7", "8"}},
			} {
				t.Run(rewrite+"_"+tc.name, func(t *testing.T) {
					tk := testkit.NewTestKit(t, store)
					tk.MustExec("use test")
					tk.MustExec("set tidb_opt_insubq_to_join_and_agg = " + rewrite)
					sql := "select o.id from t o where " + tc.filter +
						" and (o.id in (select i.id from t i where i.id in (select t_id from a))" +
						" or o.id in (select i.id from t i where i.id in (select t_id from b))) order by o.id"
					tk.MustQuery(sql).Check(testkit.Rows(tc.rows...))
					plan := strings.Join(testdata.ConvertRowsToStrings(tk.MustQuery("explain format = 'brief' "+sql).Rows()), "\n")
					require.NotContains(t, plan, "FullScan", "the outer key filter must also restrict the nested IN inputs:\n%s", plan)
				})
			}
		}
		sql := "select count(*) from t o where o.id between 3 and 8" +
			" and (o.id in (select i.id from t i where i.id in (select t_id from a))" +
			" or o.id in (select i.id from t i where i.id in (select t_id from b)))"
		tk.MustQuery(sql).Check(testkit.Rows("4"))
		plan := strings.Join(testdata.ConvertRowsToStrings(tk.MustQuery("explain format = 'brief' "+sql).Rows()), "\n")
		require.NotContains(t, plan, "FullScan", "the COUNT query must also restrict the nested IN inputs:\n%s", plan)
	})
	t.Run("scalar_in_null_semantics", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t (id bigint primary key)")
		tk.MustExec("create table n (id bigint, key(id))")
		tk.MustExec("create table p (id bigint)")
		tk.MustExec("create table pairs_outer (id bigint not null, k bigint)")
		tk.MustExec("create table pairs_inner (id bigint not null, k bigint, key(id))")
		tk.MustExec("insert into t values (1),(2),(3),(7),(9)")
		tk.MustExec("insert into n values (null),(3)")
		tk.MustExec("insert into p values (null),(3),(7),(8)")
		tk.MustExec("insert into pairs_outer values (3,1),(7,1)")
		tk.MustExec("insert into pairs_inner values (3,null),(99,null)")
		for _, tc := range []struct {
			name string
			sql  string
			rows []string
		}{
			{
				name: "nullable_inner_key",
				sql:  "select o.id, o.id in (select id from n), o.id not in (select id from n) from t o where o.id in (3,7) order by o.id",
				rows: []string{"3 1 0", "7 <nil> <nil>"},
			},
			{
				name: "nullable_outer_key",
				sql:  "select o.id, o.id in (select id from t), o.id not in (select id from t) from p o where o.id is null or o.id in (3,8) order by o.id",
				rows: []string{"<nil> <nil> <nil>", "3 1 0", "8 0 1"},
			},
			{
				name: "null_extended_primary_key",
				sql:  "select o.id, i.id in (select id from t), i.id not in (select id from t) from t o left join t i on i.id = o.id + 100 where o.id in (3,7) order by o.id",
				rows: []string{"3 <nil> <nil>", "7 <nil> <nil>"},
			},
			{
				name: "empty_inner",
				sql:  "select o.id, o.id in (select id from n where id < 0), o.id not in (select id from n where id < 0) from p o where o.id is null or o.id in (3,7) order by o.id",
				rows: []string{"<nil> 0 1", "3 0 1", "7 0 1"},
			},
			{
				name: "mixed_nullable_row_keys",
				sql:  "select o.id, (o.id,o.k) in (select id,k from pairs_inner), (o.id,o.k) not in (select id,k from pairs_inner) from pairs_outer o where o.id in (3,7) and o.k in (1,2) order by o.id",
				rows: []string{"3 <nil> <nil>", "7 0 1"},
			},
			{
				name: "non_null_scalar_in",
				sql:  "select o.id, o.id in (select id from t where id < 5), o.id not in (select id from t where id < 5) from t o where o.id in (3,7) order by o.id",
				rows: []string{"3 1 0", "7 0 1"},
			},
			{
				name: "keep_limit_boundary",
				sql:  "select o.id, o.id in (select id from t order by id limit 2), o.id not in (select id from t order by id limit 2) from t o where o.id in (3,7) order by o.id",
				rows: []string{"3 0 1", "7 0 1"},
			},
			{
				name: "null_safe_equality",
				sql:  "select o.id, exists (select 1 from n where n.id <=> o.id) from p o where o.id is null or o.id in (3,7) order by o.id",
				rows: []string{"<nil> 1", "3 1", "7 0"},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				tk := testkit.NewTestKit(t, store)
				tk.MustExec("use test")
				tk.MustQuery(tc.sql).Check(testkit.Rows(tc.rows...))
			})
		}
	})
}

func TestOrderedIndexMergeLimitCost(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("create table t (id int primary key, a int, b int, k int, r int, key ia(a, k), key ib(b, k), key ik(k))")
		values := make([]string, 0, 256)
		for i := range 256 {
			values = append(values, fmt.Sprintf("(%d,%d,%d,%d,%d)", i, i%10, i%11, i, i%2))
		}
		tk.MustExec("insert into t values " + strings.Join(values, ","))
		// Wait for secondary commits so ANALYZE sees all 256 rows before comparing plan costs.
		tk.Session().GetCommitWaitGroup().Wait()
		tk.MustExec("analyze table t")
		// The old estimate favors an ordered union even though its k < 255 branch
		// must be exhausted before the first lookup. Let both paths compete.
		tk.MustExec("set tidb_opt_fix_control='52869:ON'")
		tk.MustHavePlan("select * from t where (k<255 or (b=2 and k>=255)) and r=1 order by k desc, id desc limit 1", "IndexLookUp")

		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/planner/core/forceIndexMergeKeepOrder", "return(true)")

		parseFloat := func(value any) float64 {
			n, err := strconv.ParseFloat(value.(string), 64)
			require.NoError(t, err)
			return n
		}
		for _, version := range []int{1, 2} {
			tk.MustExec(fmt.Sprintf("set tidb_cost_model_version=%d", version))
			for _, direction := range []string{"asc", "desc"} {
				t.Run(fmt.Sprintf("v%d/%s", version, direction), func(t *testing.T) {
					query := "select /*+ use_index_merge(t, ia, ib) */ * from t where (a=1 or b=1) and r=1 order by k " + direction
					full := tk.MustQuery("explain format=verbose " + query).Rows()
					limited := tk.MustQuery("explain format=verbose " + query + " limit 1").Rows()
					t.Logf("without LIMIT: %v\nwith LIMIT: %v", full, limited)
					require.Contains(t, limited[0][0], "Limit")
					require.Contains(t, limited[1][0], "IndexMerge")
					require.Contains(t, limited[1][5], "type: union")
					require.NotContains(t, limited[1][5], "limit embedded")
					for i := 1; i <= 2; i++ {
						require.Contains(t, full[i][0], "IndexRangeScan")
						require.Contains(t, limited[i+1][0], "IndexRangeScan")
						require.Contains(t, limited[i+1][5], "keep order:true")
						// Residual r=1 prevents an embedded limit. The blocking ordered union
						// must read every index candidate even though only one row is returned.
						require.Equal(t, full[i][1], limited[i+1][1], "LIMIT must not discount blocking index candidates")
						require.Equal(t, full[i][2], limited[i+1][2], "LIMIT must not discount blocking index scan cost")
					}
					require.Less(t, parseFloat(limited[len(limited)-1][1]), parseFloat(full[len(full)-1][1]),
						"table lookups can still stop after residual filters pass")

					// An ordered single-index lookup streams its candidates and can stop early.
					lookupQuery := "select * from t use index(ik) where (a=1 or b=1) and r=1 order by k " + direction
					lookupFull := tk.MustQuery("explain format=verbose " + lookupQuery).Rows()
					lookupLimited := tk.MustQuery("explain format=verbose " + lookupQuery + " limit 1").Rows()
					require.Contains(t, lookupLimited[1][0], "IndexLookUp")
					require.Contains(t, lookupLimited[2][0], "IndexFullScan")
					require.Contains(t, lookupLimited[2][5], "keep order:true")
					require.Less(t, parseFloat(lookupLimited[2][1]), parseFloat(lookupFull[1][1]))
					require.Less(t, parseFloat(lookupLimited[0][2]), parseFloat(lookupFull[0][2]))
					tk.MustQuery(query + " limit 1").Check(tk.MustQuery(lookupQuery + " limit 1").Rows())

					// Without the residual filter, an embedded limit can bound index candidates.
					embeddedQuery := strings.Replace(query, " and r=1", "", 1)
					embedded := tk.MustQuery("explain format=verbose " + embeddedQuery + " limit 1").Rows()
					require.Contains(t, embedded[0][0], "IndexMerge")
					require.Contains(t, embedded[0][5], "limit embedded(offset:0, count:1)")
					require.Less(t, parseFloat(embedded[0][2]), parseFloat(limited[0][2]))
				})
			}
		}

		// Unordered union can stream candidates even with residual table filters.
		testfailpoint.Disable(t, "github.com/pingcap/tidb/pkg/planner/core/forceIndexMergeKeepOrder")
		scanRows := func(query string) float64 {
			var rows float64
			var scans int
			for _, row := range tk.MustQuery("explain format=verbose " + query).Rows() {
				if strings.Contains(row[0].(string), "IndexRangeScan") {
					require.Contains(t, row[5], "keep order:false")
					rows += parseFloat(row[1])
					scans++
				}
			}
			require.Equal(t, 2, scans)
			return rows
		}
		unordered := "select /*+ use_index_merge(t, ia, ib) */ * from t where (a=1 or b=1) and r=1"
		require.Less(t, scanRows(unordered+" limit 1"), scanRows(unordered))
	})
}
