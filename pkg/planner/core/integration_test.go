// Copyright 2019 PingCAP, Inc.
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
	"bytes"
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/util/partitionpruning"
	"github.com/pingcap/tidb/pkg/session/sessmgr"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/statistics/handle/ddl/testutil"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestBinaryLiteralNumericAggregation(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table bit_agg(a int)")
	tk.MustExec("insert into bit_agg values(1),(1),(2)")
	tk.MustQuery("select a,sum(b'101010'),avg(b'101010') from bit_agg group by a order by a").Check(testkit.Rows("1 84 42", "2 42 42"))
	tk.MustQuery("select a,sum(x'31'),avg(x'31') from bit_agg group by a order by a").Check(testkit.Rows("1 98 49", "2 49 49"))
	tk.MustQuery("select a,sum('1'),avg('1') from bit_agg group by a order by a").Check(testkit.Rows("1 2 1", "2 1 1"))
	tk.MustQuery("select hex(min(b'101010')),hex(max(b'101010')),count(b'101010') from bit_agg").Check(testkit.Rows("2A 2A 3"))
	tk.MustQuery("select sum(b'101010'),avg(b'101010') from bit_agg where a=3").Check(testkit.Rows("<nil> <nil>"))
}

func TestReverseExpressionSortNullableColumn(t *testing.T) {
	tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
	tk.MustExec("use test")
	tk.MustExec("create table reverse_sort (id int primary key, c double, key i(c))")
	tk.MustExec("insert into reverse_sort values (1,null),(2,0.3),(3,0.7),(4,0.8)")
	for _, expr := range []string{"-c", "0-c", "-(c+1)"} {
		tk.MustQuery(fmt.Sprintf("select id from reverse_sort use index(i) order by %s desc,id", expr)).Check(testkit.Rows("2", "3", "4", "1"))
		tk.MustQuery(fmt.Sprintf("select id from reverse_sort use index(i) order by %s,id", expr)).Check(testkit.Rows("1", "4", "3", "2"))
	}
	// An even number of reversals preserves both value order and NULL order.
	tk.MustQuery("select id from reverse_sort order by -(-c) desc,id").Check(testkit.Rows("4", "3", "2", "1"))
	tk.MustExec("delete from reverse_sort where c is null")
	tk.MustExec("alter table reverse_sort modify c double not null")
	tk.MustQuery("select id from reverse_sort order by -c desc,id").Check(testkit.Rows("2", "3", "4"))
	plan := tk.MustQuery("explain format='brief' select id from reverse_sort use index(i) order by -c desc,id").Rows()
	require.NotContains(t, fmt.Sprint(plan), "Sort")
}

func TestBinaryLiteralMinMaxHaving(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	for _, key := range []string{" primary key", ""} {
		tk.MustExec("create table binary_having(a int" + key + ")")
		tk.MustExec("insert into binary_having values(1),(2)")
		tk.MustQuery("select abs(min(b'101010')) c2,1 c3 from binary_having group by a having any_value(c2)").Check(testkit.Rows())
		tk.MustQuery("select a from binary_having group by a having max(x'31')=49").Check(testkit.Rows())
		tk.MustQuery("select a from binary_having group by a having max(x'31')=1 order by a").Check(testkit.Rows("1", "2"))
		tk.MustQuery("select a from binary_having group by a having min(49)=49 order by a").Check(testkit.Rows("1", "2"))
		tk.MustQuery("select a from binary_having group by a having min('1')=1 order by a").Check(testkit.Rows("1", "2"))
		tk.MustExec("drop table binary_having")
	}
}

func TestUnionStringCastLength(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table union_text(v longtext)")
	tk.MustQuery("select 2 in (select 5 union select null)").Check(testkit.Rows("<nil>"))
	tk.MustQuery("select 2 in (select null union select 5)").Check(testkit.Rows("<nil>"))
	tk.MustExec("create view nullable_union as select 'a' c union all select null")
	tk.MustQuery("show fields from nullable_union").Check(testkit.Rows("c varchar(1) YES  <nil> "))
	tk.MustExec("drop view nullable_union")
	tk.MustExec("create view nullable_union as select null c union select 'a'")
	tk.MustQuery("show fields from nullable_union").Check(testkit.Rows("c varchar(1) YES  <nil> "))
	tk.MustExec("drop view nullable_union")
	tk.MustExec("insert into union_text values(repeat('z',1592)),(repeat('界',600)),(null)")
	tk.MustQuery("select 2 in (select 5 union select null) from union_text").Check(testkit.Rows("<nil>", "<nil>", "<nil>"))
	short := "select cast('q' as char(255)) as v where false"
	text := "select v from union_text"
	numeric := "select cast(10 as double)*cast(10 as double) as v where false"
	for _, sql := range []string{
		short + " union all " + text + " union all " + numeric,
		numeric + " union all " + short + " union all " + text,
		"(" + short + " union all " + text + ") union all " + numeric,
	} {
		rs, err := tk.Exec(sql)
		require.NoError(t, err)
		ft := rs.Fields()[0].Column.FieldType
		flen := ft.GetFlen()
		if flen < 0 {
			flen, _ = mysql.GetDefaultFieldLengthAndDecimal(ft.GetType())
		}
		require.GreaterOrEqual(t, flen, 1592)
		require.NoError(t, rs.Close())
		tk.MustQuery(sql).Sort().Check(testkit.Rows("<nil>", strings.Repeat("z", 1592), strings.Repeat("界", 600)))
	}
	tk.MustQuery("select char_length(v) from (select cast('q' as char(255)) v where false union all select repeat('z',1592) union all select cast(10 as double)*cast(10 as double) where false)u").Check(testkit.Rows("1592"))
}

func TestNoneAccessPathsFoundByIsolationRead(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, testKit *testkit.TestKit, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists t")
		testKit.MustExec("create table t(a int primary key)")
		testKit.MustExec("select * from t")
		testKit.MustExec("set @@session.tidb_isolation_read_engines = 'tiflash'")

		// Don't filter mysql.SystemDB by isolation read.
		testKit.MustQuery("explain format = 'plan_tree' select * from mysql.stats_meta").Check(testkit.Rows(
			"TableReader root  data:TableFullScan",
			"└─TableFullScan cop[tikv] table:stats_meta keep order:false, stats:pseudo"))

		_, err := testKit.Exec("select * from t")
		require.EqualError(t, err, "[planner:1815]Internal : No access path for table 't' is found with 'tidb_isolation_read_engines' = 'tiflash', valid values can be 'tikv'. Please check tiflash replica.")

		testKit.MustExec("set @@session.tidb_isolation_read_engines = 'tiflash, tikv'")
		testKit.MustExec("select * from t")
		defer config.RestoreFunc()()
		config.UpdateGlobal(func(conf *config.Config) {
			conf.IsolationRead.Engines = []string{"tiflash"}
		})
		// Change instance config doesn't affect isolation read.
		testKit.MustExec("select * from t")
	})
}

func TestInsertSelectOnDuplicateUpdateExpressionReuseKeepsSchemaName(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustQuery("select @@global.tidb_enable_on_duplicate_expression_reuse, @@session.tidb_enable_on_duplicate_expression_reuse").Check(testkit.Rows("0 0"))

	tk.MustExec("create database d1")
	tk.MustExec("create database d2")
	tk.MustExec("create table d1.t(id int primary key, c int, c1 int, c2 int)")
	tk.MustExec("create table d2.t(id int primary key, c int)")
	tk.MustExec("insert into d2.t values (1, 1)")
	for _, mode := range []string{"off", "on"} {
		tk.MustExec("set @@tidb_enable_on_duplicate_expression_reuse=" + mode)
		tk.MustExec("truncate table d1.t")
		tk.MustExec("insert into d1.t values (1, 0, 0, 0)")
		tk.MustExec(`insert into d1.t(id, c, c1, c2)
		select id, c, 100, 200 from d2.t
		on duplicate key update
			c1 = if(d1.t.c > 0 and d1.t.c + 1 > 0 and d1.t.c + 2 > 0 and d1.t.c + 3 > 0, values(c1), c1),
			c2 = if(d2.t.c > 0 and d2.t.c + 1 > 0 and d2.t.c + 2 > 0 and d2.t.c + 3 > 0, values(c2), c2)`)
		tk.MustQuery("select c1, c2 from d1.t where id = 1").Check(testkit.Rows("0 200"))
	}
}

func TestInsertOnDuplicateUpdateExpressionReuse(t *testing.T) {
	t.Run("ExplicitEscape", func(t *testing.T) {
		tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
		tk.MustExec("use test")
		tk.MustExec("set sql_mode = 'NO_BACKSLASH_ESCAPES'")
		tk.MustExec("set tidb_enable_no_backslash_escapes_in_like = on")
		tk.MustExec("create table t_escape(id int primary key, c varchar(5), a int, b int, d int, e int, f int, g int)")
		for _, reuse := range []string{"off", "on"} {
			tk.MustExec("set tidb_enable_on_duplicate_expression_reuse = " + reuse)
			tk.MustExec("replace into t_escape(id,c) values (1,'x%')")
			tk.MustExec(`insert into t_escape(id) values (1) on duplicate key update
				a = c like 'x\%', b = c like 'x\%' escape '\',
				d = if(c like 'x\%', 1, 0), e = if(c like 'x\%' escape '\', 1, 0),
				f = c ilike 'x\%', g = c ilike 'x\%' escape '\'`)
			tk.MustQuery("select a,b,d,e,f,g from t_escape").Check(testkit.Rows("0 1 0 1 0 1"))
		}
	})
	t.Run("QuotedTrim", func(t *testing.T) {
		tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
		tk.MustExec("use test")
		tk.MustExec("create table t_trim(id int primary key, s varchar(10), a varchar(10), b varchar(10), n int)")
		for _, reuse := range []string{"off", "on"} {
			tk.MustExec("set tidb_enable_on_duplicate_expression_reuse = " + reuse)
			for _, assignments := range []string{
				"a = `trim`(s, s), b = `trim`(s, NULL, s)",
				"b = `trim`(s, NULL, s), a = `trim`(s, s)",
				"a = lower(`trim`(s, s)), b = lower(`trim`(s, NULL, s))",
			} {
				tk.MustExec("replace into t_trim(id, s, n) values (1, 'abc', -1)")
				// The nested ABS calls ensure each statement reaches the reuse threshold.
				tk.MustExec("insert into t_trim(id) values (1) on duplicate key update " + assignments +
					", n = abs(abs(abs(abs(abs(abs(abs(abs(n))))))))")
				tk.MustQuery("select length(a), b is null from t_trim").Check(testkit.Rows("0 1"))
			}
		}
	})
	t.Run("PreservesSharedExpressions", testInsertOnDuplicateUpdateExpressionReusePreservesSharedExpressions)
	t.Run("LiteralTypes", testInsertOnDuplicateUpdateExpressionReuseLiteralTypes)
	t.Run("PreservesCastTypes", testInsertOnDuplicateUpdateExpressionReusePreservesCastTypes)
	t.Run("PreservesDefaultExpressions", testInsertOnDuplicateUpdateExpressionReusePreservesDefaultExpressions)
	t.Run("PreservesFoldScope", testInsertOnDuplicateUpdateExpressionReusePreservesFoldScope)
	t.Run("InvalidArguments", testInsertOnDuplicateUpdateExpressionReuseInvalidArguments)
	t.Run("PreservesLastInsertID", testInsertOnDuplicateUpdateExpressionReusePreservesLastInsertID)
	t.Run("PreservesAdvisoryLock", testInsertOnDuplicateUpdateExpressionReusePreservesAdvisoryLock)
}

func testInsertOnDuplicateUpdateExpressionReusePreservesSharedExpressions(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table shared_enum(id int primary key, e enum('one','two'), n int, s varchar(100))")
	tk.MustExec("create table shared_decimal(id int primary key, d decimal(9,8), r double, s varchar(100))")
	tk.MustExec("create table shared_year(id int primary key, y year, a int, b int)")

	for _, reuse := range []string{"off", "on"} {
		for _, reverse := range []bool{false, true} {
			name := fmt.Sprintf("reuse_%s/reverse_%t", reuse, reverse)
			t.Run(name, func(t *testing.T) {
				for _, cmp := range []string{"y = (0 + 99)", "(0 + 99) = y"} {
					t.Run(cmp, func(t *testing.T) {
						tk := testkit.NewTestKit(t, store)
						tk.MustExec("use test")
						tk.MustExec("set tidb_enable_on_duplicate_expression_reuse = " + reuse)
						tk.MustExec("delete from shared_year")
						tk.MustExec("insert into shared_year values (1, 1999, 0, 0)")
						assignments := []string{"a = 0 + 99", "b = (" + cmp + ") + 0 + 0 + 0 + 0 + 0"}
						if reverse {
							assignments[0], assignments[1] = assignments[1], assignments[0]
						}
						tk.MustExec("insert into shared_year values (1, 1999, 0, 0) on duplicate key update " + strings.Join(assignments, ", "))
						tk.MustQuery("select a, b from shared_year").Check(testkit.Rows("99 1"))
					})
				}
				for _, expr := range []string{
					"if(id > 0, e, 'one')",
					"case when id > 0 then e else 'one' end",
					"elt(1 + (id < 0), e, 'one')",
				} {
					t.Run(expr, func(t *testing.T) {
						tk := testkit.NewTestKit(t, store)
						tk.MustExec("use test")
						tk.MustExec("set @@tidb_enable_on_duplicate_expression_reuse=" + reuse)
						tk.MustExec("delete from shared_enum")
						tk.MustExec("insert into shared_enum values(1, 'two', 0, 'initial')")
						assignments := []string{
							"n = (" + expr + ") + 0 + 0 + 0 + 0 + 0",
							"s = concat(" + expr + ", '!')",
						}
						if reverse {
							assignments[0], assignments[1] = assignments[1], assignments[0]
						}
						tk.MustExec("insert into shared_enum values(1, 'two', 0, 'initial') on duplicate key update " + strings.Join(assignments, ", "))
						tk.MustQuery("select e, n, s from shared_enum").Check(testkit.Rows("two 2 two!"))
					})
				}
				t.Run("decimal", func(t *testing.T) {
					tk := testkit.NewTestKit(t, store)
					tk.MustExec("use test")
					tk.MustExec("set @@tidb_enable_on_duplicate_expression_reuse=" + reuse)
					tk.MustExec("delete from shared_decimal")
					tk.MustExec("insert into shared_decimal values(1, 5.04600000, 0, 'initial')")
					assignments := []string{
						"r = cast(d / 36000 as double) + 0 + 0 + 0 + 0 + 0",
						"s = cast(d / 36000 as char(100))",
					}
					if reverse {
						assignments[0], assignments[1] = assignments[1], assignments[0]
					}
					tk.MustExec("insert into shared_decimal values(1, 5.04600000, 0, 'initial') on duplicate key update " + strings.Join(assignments, ", "))
					tk.MustQuery("select s from shared_decimal").Check(testkit.Rows("0.000140166666666666"))
				})
			})
		}
	}
}

func testInsertOnDuplicateUpdateExpressionReuseLiteralTypes(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_collation(id int primary key, a varchar(64), b varchar(64), c int)")
	for _, tc := range []struct {
		name, a, b, expected string
	}{
		{"collation", "a = collation('x')", "b = collation(_utf8mb4'x')", "utf8mb4_general_ci utf8mb4_bin"},
		{"comparison", "a = if('a' = 'A', 'yes', 'no')", "b = if(_utf8mb4'a' = 'A', 'yes', 'no')", "yes no"},
		{"numeric type", "a = json_type(cast(abs(1) as json))", "b = json_type(cast(abs(1.) as json))", "INTEGER DOUBLE"},
		{"bit width", "a = length(b'0000000000000001')", "b = length(b'1')", "2 1"},
		{"binary introducer", "a = collation(_utf8mb4 x'78')", "b = collation(x'78')", "utf8mb4_bin binary"},
	} {
		for _, reuse := range []string{"off", "on"} {
			for _, reverse := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/reuse_%s/reverse_%t", tc.name, reuse, reverse), func(t *testing.T) {
					tk := testkit.NewTestKit(t, store)
					tk.MustExec("use test")
					tk.MustExec("set names utf8mb4 collate utf8mb4_general_ci")
					tk.MustExec("set default_collation_for_utf8mb4 = 'utf8mb4_bin'")
					tk.MustExec("set tidb_enable_on_duplicate_expression_reuse = " + reuse)
					tk.MustExec("delete from t_collation")
					tk.MustExec("insert into t_collation values(1, '', '', 0)")
					assignments := []string{tc.a, tc.b}
					if reverse {
						assignments[0], assignments[1] = assignments[1], assignments[0]
					}
					// The ABS calls bring the total function count to the reuse threshold.
					tk.MustExec("insert into t_collation values(1, '', '', 0) on duplicate key update " + strings.Join(assignments, ", ") + ", c = abs(abs(abs(abs(abs(abs(0))))))")
					tk.MustQuery("select a, b from t_collation").Check(testkit.Rows(tc.expected))
				})
			}
		}
	}
}

func testInsertOnDuplicateUpdateExpressionReusePreservesCastTypes(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_cast(id int primary key, s varchar(30), a varchar(30), b varchar(30), filler int)")
	for _, tc := range []struct {
		name, value, a, b, expected, expectedErr string
	}{
		{"binary padding", "'a'", "a = hex(cast(s as binary(5)))", "b = hex(cast(s as char(5) binary))", "6100000000 61", ""},
		{"vector dimensions", "'[1,2,3]'", "a = vec_dims(cast(s as vector(3)))", "b = vec_dims(cast(s as vector(4)))", "", "vector has 3 dimensions, does not fit VECTOR(4)"},
	} {
		for _, reuse := range []string{"off", "on"} {
			for _, reverse := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/reuse_%s/reverse_%t", tc.name, reuse, reverse), func(t *testing.T) {
					tk := testkit.NewTestKit(t, store)
					tk.MustExec("use test")
					tk.MustExec("set tidb_enable_on_duplicate_expression_reuse = " + reuse)
					tk.MustExec("delete from t_cast")
					insert := "insert into t_cast values (1, " + tc.value + ", '', '', 0)"
					tk.MustExec(insert)
					assignments := []string{tc.a, tc.b}
					if reverse {
						assignments[0], assignments[1] = assignments[1], assignments[0]
					}
					// Four ABS calls bring the total function count to the reuse threshold.
					err := tk.ExecToErr(insert + " on duplicate key update " + strings.Join(assignments, ", ") + ", filler = abs(abs(abs(abs(0))))")
					if tc.expectedErr != "" {
						require.EqualError(t, err, tc.expectedErr)
						return
					}
					require.NoError(t, err)
					tk.MustQuery("select a, b from t_cast").Check(testkit.Rows(tc.expected))
				})
			}
		}
	}
}

func testInsertOnDuplicateUpdateExpressionReusePreservesDefaultExpressions(t *testing.T) {
	store := testkit.CreateMockStore(t)
	for _, reuse := range []string{"off", "on"} {
		t.Run("reuse_"+reuse, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("set tidb_enable_on_duplicate_expression_reuse = " + reuse)
			tk.MustExec("create sequence seq_" + reuse)
			tableName := "t_default_" + reuse
			tk.MustExec("create table " + tableName + "(id int primary key, a bigint default next value for seq_" + reuse + ", b bigint)")
			// Explicit initial values avoid consuming the sequence before the UPDATE.
			insert := "insert into " + tableName + " values (1, 0, 0)"
			tk.MustExec(insert)
			tk.MustExec(insert + " on duplicate key update a = default(a) + 0 + 0 + 0 + 0, b = default(a) + 0 + 0 + 0 + 0")
			tk.MustQuery("select a, b from " + tableName).Check(testkit.Rows("1 2"))
		})
	}
}

func testInsertOnDuplicateUpdateExpressionReusePreservesFoldScope(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_fold(id int primary key, a double, b int, c int)")
	for _, tc := range []struct {
		name, first, second string
		warnings            int
	}{
		{"disabled folding", "a = 1 / 0", "b = benchmark(2, 1 / 0)", 5},
		{"repeated constants", "a = 1 / 0", "b = 1 / 0", 2},
		{"nonconstant parents", "a = c + (1 / 0)", "b = c + (1 / 0)", 2},
		{"runtime warnings", "a = 1 / c", "b = 1 / c", 4},
		{"try folding", "a = 1 / 0", "b = if(c = 0, 1 / 0, 0)", 3},
	} {
		for _, reuse := range []string{"off", "on"} {
			for _, reverse := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/reuse_%s/reverse_%t", tc.name, reuse, reverse), func(t *testing.T) {
					tk := testkit.NewTestKit(t, store)
					tk.MustExec("use test")
					tk.MustExec("set sql_mode = 'ERROR_FOR_DIVISION_BY_ZERO'")
					tk.MustExec("set tidb_enable_on_duplicate_expression_reuse = " + reuse)
					tk.MustExec("delete from t_fold")
					tk.MustExec("insert into t_fold values (1, 0, 0, 0)")
					assignments := []string{tc.first, tc.second}
					if reverse {
						assignments[0], assignments[1] = assignments[1], assignments[0]
					}
					// Two rows distinguish warnings emitted once during folding from runtime warnings.
					tk.MustExec("insert into t_fold values (1, 0, 0, 0), (1, 0, 0, 0) on duplicate key update " + strings.Join(assignments, ", ") + ", c = abs(abs(abs(abs(abs(abs(abs(abs(c))))))))")
					warnings := make([]string, tc.warnings)
					for i := range warnings {
						warnings[i] = "Warning 1365 Division by 0"
					}
					tk.MustQuery("show warnings").Check(testkit.Rows(warnings...))
				})
			}
		}
	}
}

func testInsertOnDuplicateUpdateExpressionReuseInvalidArguments(t *testing.T) {
	tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
	tk.MustExec("use test")
	tk.MustExec("create table t_args(id int primary key, a double, c int)")
	tk.MustExec("insert into t_args values (1, 0, 0)")
	for _, expr := range []string{
		"`convert`(1)", "abs(`convert`(1))", "`date_add`(c, 1)",
		"`extract`(1)", "`position`(1)", "`weight_string`()", "`weight_string`(c, c, 1)",
	} {
		t.Run(expr, func(t *testing.T) {
			sql := "insert into t_args values (1, 0, 0) on duplicate key update a = " + expr +
				", c = abs(abs(abs(abs(abs(abs(abs(abs(c))))))))"
			tk.MustExec("set tidb_enable_on_duplicate_expression_reuse = off")
			baseline := tk.ExecToErr(sql)
			require.Error(t, baseline)
			tk.MustExec("set tidb_enable_on_duplicate_expression_reuse = on")
			require.EqualError(t, tk.ExecToErr(sql), baseline.Error())
		})
	}
}

func testInsertOnDuplicateUpdateExpressionReusePreservesLastInsertID(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_last_id(id int primary key, a int, b int, c int)")
	for _, reuse := range []string{"off", "on"} {
		t.Run("reuse_"+reuse, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("set tidb_enable_on_duplicate_expression_reuse = " + reuse)
			tk.MustExec("delete from t_last_id")
			tk.MustExec("insert into t_last_id values (1, 0, 0, 0)")
			// Nine function-like nodes enable reuse. The final repeated call must still set LAST_INSERT_ID.
			tk.MustExec("insert into t_last_id values (1, 0, 0, 0) on duplicate key update a = last_insert_id(1) + 0 + 0, b = last_insert_id(2) + 0 + 0, c = last_insert_id(1) + 0 + 0")
			tk.MustQuery("select last_insert_id()").Check(testkit.Rows("1"))
			tk.MustQuery("select a, b, c from t_last_id").Check(testkit.Rows("1 2 1"))
		})
	}
}

func testInsertOnDuplicateUpdateExpressionReusePreservesAdvisoryLock(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_lock(id int primary key, a int, b int, c int)")
	for _, reuse := range []string{"off", "on"} {
		t.Run("reuse_"+reuse, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			t.Cleanup(func() { tk.MustExec("do release_all_locks()") })
			tk.MustExec("set tidb_enable_on_duplicate_expression_reuse = " + reuse)
			tk.MustExec("delete from t_lock")
			tk.MustExec("insert into t_lock values (1, 0, 0, 0)")
			// The final repeated call must reacquire the lock released by the middle assignment.
			tk.MustExec("insert into t_lock values (1, 0, 0, 0) on duplicate key update a = get_lock('odku_reuse_guard', 0) + 0 + 0, b = release_lock('odku_reuse_guard') + 0 + 0, c = get_lock('odku_reuse_guard', 0) + 0 + 0")
			tk.MustQuery("select is_free_lock('odku_reuse_guard')").Check(testkit.Rows("0"))
			tk.MustQuery("select a, b, c from t_lock").Check(testkit.Rows("1 1 1"))
		})
	}
}

func TestAggPushDownEngine(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, testKit *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		testKit.MustExec("use test")

		testKit.MustExec("drop table if exists t")
		testKit.MustExec("create table t(a int primary key, b varchar(20))")
		testKit.MustExec("set @@session.tidb_allow_tiflash_cop=ON")

		// Create virtual tiflash replica info.
		is := dom.InfoSchema()
		tblInfo, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		tblInfo.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{
			Count:     1,
			Available: true,
		}

		testKit.MustExec("set @@session.tidb_isolation_read_engines = 'tiflash'")

		testKit.MustQuery("explain format = 'plan_tree' select approx_count_distinct(a) from t").Check(testkit.Rows(
			"StreamAgg root  funcs:approx_count_distinct(Column)->Column",
			"└─TableReader root  data:StreamAgg",
			"  └─StreamAgg batchCop[tiflash]  funcs:approx_count_distinct(test.t.a)->Column",
			"    └─TableFullScan batchCop[tiflash] table:t keep order:false, stats:pseudo"))

		testKit.MustExec("set @@session.tidb_isolation_read_engines = 'tikv'")

		testKit.MustQuery("explain format = 'plan_tree' select approx_count_distinct(a) from t").Check(testkit.Rows(
			"HashAgg root  funcs:approx_count_distinct(test.t.a)->Column",
			"└─TableReader root  data:TableFullScan",
			"  └─TableFullScan cop[tikv] table:t keep order:false, stats:pseudo"))
	})
}

func TestPartitionPruningForEQ(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, testKit *testkit.TestKit, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists t")
		testKit.MustExec("create table t(a datetime, b int) partition by range(weekday(a)) (partition p0 values less than(10), partition p1 values less than (100))")

		is := testKit.Session().GetInfoSchema().(infoschema.InfoSchema)
		tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		pt := tbl.(table.PartitionedTable)
		query, err := expression.ParseSimpleExpr(testKit.Session().GetExprCtx(), "a = '2020-01-01 00:00:00'", expression.WithTableInfo("", tbl.Meta()))
		require.NoError(t, err)
		dbName := ast.NewCIStr(testKit.Session().GetSessionVars().CurrentDB)
		columns, names, err := expression.ColumnInfos2ColumnsAndNames(testKit.Session().GetExprCtx(), dbName, tbl.Meta().Name, tbl.Meta().Cols(), tbl.Meta())
		require.NoError(t, err)
		// Even the partition is not monotonous, EQ condition should be prune!
		// select * from t where a = '2020-01-01 00:00:00'
		res, err := partitionpruning.PartitionPruning(testKit.Session().GetPlanCtx(), pt, []expression.Expression{query}, nil, columns, names)
		require.NoError(t, err)
		require.Len(t, res, 1)
		require.Equal(t, 0, res[0])
	})
}

func TestNotReadOnlySQLOnTiFlash(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, testKit *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists t")
		testKit.MustExec("create table t (a int, b varchar(20))")
		testKit.MustExec(`set @@tidb_isolation_read_engines = "tiflash"`)
		// Create virtual tiflash replica info.
		is := dom.InfoSchema()
		tblInfo, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		tblInfo.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{
			Count:     1,
			Available: true,
		}
		err = testKit.ExecToErr("select * from t for update")
		require.EqualError(t, err, `[planner:1815]Internal : No access path for table 't' is found with 'tidb_isolation_read_engines' = 'tiflash', valid values can be 'tiflash, tikv'. Please check tiflash replica or check if the query is not readonly and sql mode is strict.`)

		err = testKit.ExecToErr("insert into t select * from t")
		require.EqualError(t, err, `[planner:1815]Internal : No access path for table 't' is found with 'tidb_isolation_read_engines' = 'tiflash', valid values can be 'tiflash, tikv'. Please check tiflash replica or check if the query is not readonly and sql mode is strict.`)

		testKit.MustExec("prepare stmt_insert from 'insert into t select * from t where t.a = ?'")
		testKit.MustExec("set @a=1")
		err = testKit.ExecToErr("execute stmt_insert using @a")
		require.EqualError(t, err, `[planner:1815]Internal : No access path for table 't' is found with 'tidb_isolation_read_engines' = 'tiflash', valid values can be 'tiflash, tikv'. Please check tiflash replica or check if the query is not readonly and sql mode is strict.`)
	})
}

func TestTimeToSecPushDownToTiFlash(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, testKit *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists t")
		testKit.MustExec("create table t(a time(4))")
		testKit.MustExec("insert into t values('700:10:10.123456')")
		testKit.MustExec("insert into t values('20:20:20')")
		testKit.MustExec("set @@tidb_allow_mpp=1; set @@tidb_enforce_mpp=1")
		testKit.MustExec("set @@tidb_isolation_read_engines = 'tiflash'")

		// Create virtual tiflash replica info.
		is := dom.InfoSchema()
		tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{
			Count:     1,
			Available: true,
		}

		rows := [][]any{
			{"TableReader", "root", " MppVersion: 3, data:ExchangeSender"},
			{"└─ExchangeSender", "mpp[tiflash]", " ExchangeType: PassThrough"},
			{"  └─Projection", "mpp[tiflash]", " time_to_sec(test.t.a)->Column"},
			{"    └─TableFullScan", "mpp[tiflash]", "table:t", "keep order:false, stats:pseudo"},
		}
		testKit.MustQuery("explain format = 'plan_tree' select time_to_sec(a) from t;").Check(rows)
	})
}

func TestRightShiftPushDownToTiFlash(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, testKit *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists t")
		testKit.MustExec("create table t(a int, b int)")
		testKit.MustExec("insert into t values(2147483647, 32)")
		testKit.MustExec("insert into t values(12, 2)")
		testKit.MustExec("set @@tidb_allow_mpp=1; set @@tidb_enforce_mpp=1")
		testKit.MustExec("set @@tidb_isolation_read_engines = 'tiflash'")

		// Create virtual tiflash replica info.
		is := dom.InfoSchema()
		tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{
			Count:     1,
			Available: true,
		}

		rows := [][]any{
			{"TableReader", "root", "MppVersion: 3, data:ExchangeSender"},
			{"└─ExchangeSender", "mpp[tiflash]", "ExchangeType: PassThrough"},
			{"  └─Projection", "mpp[tiflash]", "rightshift(test.t.a, test.t.b)->Column"},
			{"    └─TableFullScan", "mpp[tiflash]", "keep order:false, stats:pseudo"},
		}
		testKit.MustQuery("explain format = 'plan_tree' select a >> b from t;").CheckAt([]int{0, 1, 3}, rows)
	})
}

func TestBitColumnPushDown(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, testKit *testkit.TestKit, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("create table t1(a bit(8), b int)")
		testKit.MustExec("create table t2(a bit(8), b int)")
		testKit.MustExec("insert into t1 values ('1', 1), ('2', 2), ('3', 3), ('4', 4), ('1', 1), ('2', 2), ('3', 3), ('4', 4)")
		testKit.MustExec("insert into t2 values ('1', 1), ('2', 2), ('3', 3), ('4', 4), ('1', 1), ('2', 2), ('3', 3), ('4', 4)")
		sql := "select b from t1 where t1.b > (select min(t2.b) from t2 where t2.a < t1.a)"
		testKit.MustQuery(sql).Sort().Check(testkit.Rows("2", "2", "3", "3", "4", "4"))
		rows := [][]any{
			{"Projection", "root", "test.t1.b"},
			{"└─Apply", "root", "CARTESIAN inner join, other cond:gt(test.t1.b, Column#9)"},
			{"  ├─TableReader(Build)", "root", "data:Selection"},
			{"  │ └─Selection", "cop[tikv]", "not(isnull(test.t1.b))"},
			{"  │   └─TableFullScan", "cop[tikv]", "keep order:false, stats:pseudo"},
			{"  └─Selection(Probe)", "root", "not(isnull(Column#9))"},
			{"    └─StreamAgg", "root", "funcs:min(test.t2.b)->Column#9"},
			{"      └─TopN", "root", "test.t2.b, offset:0, count:1"},
			{"        └─TableReader", "root", "data:TopN"},
			{"          └─TopN", "cop[tikv]", "test.t2.b, offset:0, count:1"},
			{"            └─Selection", "cop[tikv]", "lt(test.t2.a, test.t1.a), not(isnull(test.t2.b))"},
			{"              └─TableFullScan", "cop[tikv]", "keep order:false, stats:pseudo"},
		}
		testKit.MustQuery(fmt.Sprintf("explain analyze format = 'brief' %s", sql)).CheckAt([]int{0, 3, 6}, rows)
		testKit.MustExec("insert t1 values ('A', 1);")
		sql = "select a from t1 where ascii(a)=65"
		testKit.MustQuery(sql).Check(testkit.Rows("A"))
		rows = [][]any{
			{"TableReader", "root", "data:Selection"},
			{"└─Selection", "cop[tikv]", "eq(ascii(cast(test.t1.a, var_string(1))), 65)"},
			{"  └─TableFullScan", "cop[tikv]", "keep order:false, stats:pseudo"},
		}
		testKit.MustQuery(fmt.Sprintf("explain analyze format = 'brief' %s", sql)).CheckAt([]int{0, 3, 6}, rows)

		rows[1][2] = `eq(concat(cast(test.t1.a, var_string(1)), "A"), "AA")`
		sql = "select a from t1 where concat(a, 'A')='AA'"
		testKit.MustQuery(sql).Check(testkit.Rows("A"))
		testKit.MustQuery(fmt.Sprintf("explain analyze format = 'brief' %s", sql)).CheckAt([]int{0, 3, 6}, rows)

		rows[1][2] = `eq(cast(test.t1.a, binary(1)), "A")`
		sql = "select a from t1 where binary a='A'"
		testKit.MustQuery(sql).Check(testkit.Rows("A"))
		testKit.MustQuery(fmt.Sprintf("explain analyze format = 'brief' %s", sql)).CheckAt([]int{0, 3, 6}, rows)

		rows[1][2] = `eq(cast(from_binary(cast(test.t1.a, binary(1))), var_string(1)), "A")`
		sql = "select a from t1 where cast(a as char)='A'"
		testKit.MustQuery(sql).Check(testkit.Rows("A"))
		testKit.MustQuery(fmt.Sprintf("explain analyze format = 'brief' %s", sql)).CheckAt([]int{0, 3, 6}, rows)

		testKit.MustExec("insert into mysql.expr_pushdown_blacklist values('bit', 'tikv','');")
		testKit.MustExec("admin reload expr_pushdown_blacklist;")
		rows = [][]any{
			{"Selection", "root", `eq(cast(from_binary(cast(test.t1.a, binary(1))), var_string(1)), "A")`},
			{"└─TableReader", "root", "data:TableFullScan"},
			{"  └─TableFullScan", "cop[tikv]", "keep order:false, stats:pseudo"},
		}
		sql = "select a from t1 where cast(a as char)='A'"
		testKit.MustQuery(sql).Check(testkit.Rows("A"))
		testKit.MustQuery(fmt.Sprintf("explain analyze format = 'brief' %s", sql)).CheckAt([]int{0, 3, 6}, rows)

		testKit.MustExec("delete from mysql.expr_pushdown_blacklist where name='bit'")
		testKit.MustExec("admin reload expr_pushdown_blacklist;")
		sql = "select a from t1 where ascii(a)=65"
		testKit.MustQuery(sql).Check(testkit.Rows("A"))
		rows = [][]any{
			{"TableReader", "root", "data:Selection"},
			{"└─Selection", "cop[tikv]", "eq(ascii(cast(test.t1.a, var_string(1))), 65)"},
			{"  └─TableFullScan", "cop[tikv]", "keep order:false, stats:pseudo"},
		}
		testKit.MustQuery(fmt.Sprintf("explain analyze format = 'brief' %s", sql)).CheckAt([]int{0, 3, 6}, rows)

		// test collation
		testKit.MustExec("update mysql.tidb set VARIABLE_VALUE='True' where VARIABLE_NAME='new_collation_enabled'")
		testKit.MustQuery("SELECT VARIABLE_VALUE FROM mysql.tidb WHERE VARIABLE_NAME='new_collation_enabled';").Check(
			testkit.Rows("True"))
		testKit.MustExec("create table t3 (a bit(8));")
		testKit.MustExec("insert into t3 values (65)")
		testKit.MustExec("SET NAMES utf8mb4 COLLATE utf8mb4_bin")
		testKit.MustQuery("select a from t3 where cast(a as char) = 'a'").Check(testkit.Rows())
		testKit.MustExec("SET NAMES utf8mb4 COLLATE utf8mb4_general_ci")
		testKit.MustQuery("select a from t3 where cast(a as char) = 'a'").Check(testkit.Rows("A"))
	})
}

func TestSysdatePushDown(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, testKit *testkit.TestKit, cascades, caller string) {
		store := testKit.Session().GetStore()
		tk := testkit.NewTestKit(t, store)
		cascadesVal := "off"
		if cascades == "on" {
			cascadesVal = "on"
		}
		tk.MustExec(fmt.Sprintf("set @@tidb_enable_cascades_planner = %s", cascadesVal))
		tk.MustExec("use test")
		tk.MustExec("create table t(id int signed, id2 int unsigned, c varchar(11), d datetime, b double, e bit(10))")
		tk.MustExec("insert into t(id, id2, c, d) values (-1, 1, 'abc', '2021-12-12')")
		rows := [][]any{
			{"TableReader", "root", "data:Selection"},
			{"└─Selection", "cop[tikv]", "gt(test.t.d, sysdate())"},
			{"  └─TableFullScan", "cop[tikv]", "keep order:false, stats:pseudo"},
		}
		tk.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where d > sysdate()").
			CheckAt([]int{0, 3, 6}, rows)
		// assert sysdate isn't now after set global tidb_sysdate_is_now in the same session
		tk.MustExec("set global tidb_sysdate_is_now='1'")
		tk.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where d > sysdate()").
			CheckAt([]int{0, 3, 6}, rows)

		// assert sysdate is now after set global tidb_sysdate_is_now in the new session
		tk = testkit.NewTestKit(t, store)
		tk.MustExec(fmt.Sprintf("set @@tidb_enable_cascades_planner = %s", cascadesVal))
		tk.MustExec("use test")
		now := time.Now()
		require.NoError(t, failpoint.Enable("github.com/pingcap/tidb/pkg/expression/injectNow", fmt.Sprintf(`return(%d)`, now.Unix())))
		rows[1][2] = fmt.Sprintf("gt(test.t.d, %v)", now.Format(time.DateTime))
		tk.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where d > sysdate()").
			CheckAt([]int{0, 3, 6}, rows)
		failpoint.Disable("github.com/pingcap/tidb/pkg/expression/injectNow")

		// assert sysdate isn't now after set session tidb_sysdate_is_now false in the same session
		tk.MustExec("set tidb_sysdate_is_now='0'")
		rows[1][2] = "gt(test.t.d, sysdate())"
		tk.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where d > sysdate()").
			CheckAt([]int{0, 3, 6}, rows)
	})
}

func TestTimeScalarFunctionPushDownResult(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t;")
	tk.MustExec("create table t(col1 datetime, col2 datetime, y int(8), m int(8), d int(8)) CHARSET=utf8 COLLATE=utf8_general_ci;")
	tk.MustExec("insert into t values ('2022-03-24 01:02:03.040506', '9999-12-31 23:59:59', 9999, 12, 31);")
	testcases := []struct {
		sql      string
		function string
	}{
		{
			sql:      "select col1, hour(col1) from t where hour(col1)=hour('2022-03-24 01:02:03.040506');",
			function: "hour",
		},
		{
			sql:      "select col1, month(col1) from t where month(col1)=month('2022-03-24 01:02:03.040506');",
			function: "month",
		},
		{
			sql:      "select col1, minute(col1) from t where minute(col1)=minute('2022-03-24 01:02:03.040506');",
			function: "minute",
		},
		{
			function: "second",
			sql:      "select col1, second(col1) from t where second(col1)=second('2022-03-24 01:02:03.040506');",
		},
		{
			function: "microsecond",
			sql:      "select col1, microsecond(col1) from t where microsecond(col1)=microsecond('2022-03-24 01:02:03.040506');",
		},
		{
			function: "dayName",
			sql:      "select col1, dayName(col1) from t where dayName(col1)=dayName('2022-03-24 01:02:03.040506');",
		},
		{
			function: "dayOfMonth",
			sql:      "select col1, dayOfMonth(col1) from t where dayOfMonth(col1)=dayOfMonth('2022-03-24 01:02:03.040506');",
		},
		{
			function: "dayOfWeek",
			sql:      "select col1, dayOfWeek(col1) from t where dayOfWeek(col1)=dayOfWeek('2022-03-24 01:02:03.040506');",
		},
		{
			function: "dayOfYear",
			sql:      "select col1, dayOfYear(col1) from t where dayOfYear(col1)=dayOfYear('2022-03-24 01:02:03.040506');",
		},
		{
			function: "Date",
			sql:      "select col1, Date(col1) from t where Date(col1)=Date('2022-03-24 01:02:03.040506');",
		},
		{
			function: "Week",
			sql:      "select col1, Week(col1) from t where Week(col1)=Week('2022-03-24 01:02:03.040506');",
		},
		{
			function: "time_to_sec",
			sql:      "select col1, time_to_sec (col1) from t where time_to_sec(col1)=time_to_sec('2022-03-24 01:02:03.040506');",
		},
		{
			function: "DateDiff",
			sql:      "select col1, DateDiff(col1, col2) from t where DateDiff(col1, col2)=DateDiff('2022-03-24 01:02:03.040506', '9999-12-31 23:59:59');",
		},
		{
			function: "MonthName",
			sql:      "select col1, MonthName(col1) from t where MonthName(col1)=MonthName('2022-03-24 01:02:03.040506');",
		},
		{
			function: "MakeDate",
			sql:      "select col1, MakeDate(9999, 31) from t where MakeDate(y, d)=MakeDate(9999, 31);",
		},
		{
			function: "MakeTime",
			sql:      "select col1, MakeTime(12, 12, 31) from t where MakeTime(m, m, d)=MakeTime(12, 12, 31);",
		},
	}
	tk.MustExec("delete from mysql.expr_pushdown_blacklist where name != 'date_add'")
	tk.MustExec("admin reload expr_pushdown_blacklist;")
	for _, testcase := range testcases {
		r1 := tk.MustQuery(testcase.sql).Rows()
		tk.MustExec(fmt.Sprintf("insert into mysql.expr_pushdown_blacklist(name) values('%s');", testcase.function))
		tk.MustExec("admin reload expr_pushdown_blacklist;")
		r2 := tk.MustQuery(testcase.sql).Rows()
		require.EqualValues(t, r2, r1, testcase.sql)
	}
	tk.MustExec("delete from mysql.expr_pushdown_blacklist where name != 'date_add'")
	tk.MustExec("admin reload expr_pushdown_blacklist;")
}

func TestNumberFunctionPushDown(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int signed, b int unsigned,c double)")
	tk.MustExec("insert into t values (-1,61,4.4)")
	testcases := []struct {
		sql      string
		function string
	}{
		{
			sql:      "select a, mod(a,2) from t where mod(-1,2)=mod(a,2);",
			function: "mod",
		},
		{
			sql:      "select b, mod(b,2) from t where mod(61,2)=mod(b,2);",
			function: "mod",
		},
		{
			sql:      "select b,unhex(b) from t where unhex(61) = unhex(b)",
			function: "unhex",
		},
		{
			sql:      "select b, oct(b) from t where oct(61) = oct(b)",
			function: "oct",
		},
		{
			sql:      "select c, sin(c) from t where sin(4.4) = sin(c)",
			function: "sin",
		},
		{
			sql:      "select c, asin(c) from t where asin(4.4) = asin(c)",
			function: "asin",
		},
		{
			sql:      "select c, cos(c) from t where cos(4.4) = cos(c)",
			function: "cos",
		},
		{
			sql:      "select c, acos(c) from t where acos(4.4) = acos(c)",
			function: "acos",
		},
		{
			sql:      "select b,atan(b) from t where atan(61)=atan(b)",
			function: "atan",
		},
		{
			sql:      "select b, atan2(b, c) from t where atan2(61,4.4)=atan2(b,c)",
			function: "atan2",
		},
		{
			sql:      "select b,cot(b) from t where cot(61)=cot(b)",
			function: "cot",
		},
		{
			sql:      "select c from t where pi() < c",
			function: "pi",
		},
	}
	for _, testcase := range testcases {
		tk.MustExec("delete from mysql.expr_pushdown_blacklist where name != 'date_add'")
		tk.MustExec("admin reload expr_pushdown_blacklist;")
		r1 := tk.MustQuery(testcase.sql).Rows()
		tk.MustExec(fmt.Sprintf("insert into mysql.expr_pushdown_blacklist(name) values('%s');", testcase.function))
		tk.MustExec("admin reload expr_pushdown_blacklist;")
		r2 := tk.MustQuery(testcase.sql).Rows()
		require.EqualValues(t, r2, r1, testcase.sql)
	}
}

func TestScalarFunctionPushDown(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, testKit *testkit.TestKit, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("create table t(id int signed, id2 int unsigned, c varchar(11), d datetime, b double, e bit(10))")
		testKit.MustExec("insert into t(id, id2, c, d) values (-1, 1, '{\"a\":1}', '2021-12-12')")
		rows := [][]any{
			{"TableReader", "root", "data:Selection"},
			{"└─Selection", "cop[tikv]", "right(test.t.c, 1)"},
			{"  └─TableFullScan", "cop[tikv]", "keep order:false, stats:pseudo"},
		}
		testKit.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where right(c,1);").
			CheckAt([]int{0, 3, 6}, rows)

		rows[1][2] = "mod(test.t.id, test.t.id)"
		testKit.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where mod(id, id);").
			CheckAt([]int{0, 3, 6}, rows)
		rows[1][2] = "mod(test.t.id, test.t.id2)"
		testKit.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where mod(id, id2);").
			CheckAt([]int{0, 3, 6}, rows)
		rows[1][2] = "mod(test.t.id2, test.t.id)"
		testKit.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where mod(id2, id);").
			CheckAt([]int{0, 3, 6}, rows)
		rows[1][2] = "mod(test.t.id2, test.t.id2)"
		testKit.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where mod(id2, id2);").
			CheckAt([]int{0, 3, 6}, rows)

		rows[1][2] = "sin(cast(test.t.id, double BINARY))"
		testKit.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where sin(id);").
			CheckAt([]int{0, 3, 6}, rows)

		rows[1][2] = "asin(cast(test.t.id, double BINARY))"
		testKit.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where asin(id);").
			CheckAt([]int{0, 3, 6}, rows)

		rows[1][2] = "cos(cast(test.t.id, double BINARY))"
		testKit.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where cos(id);").
			CheckAt([]int{0, 3, 6}, rows)

		rows[1][2] = "acos(cast(test.t.id, double BINARY))"
		testKit.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where acos(id);").
			CheckAt([]int{0, 3, 6}, rows)

		rows[1][2] = "atan(cast(test.t.id, double BINARY))"
		testKit.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where atan(id);").
			CheckAt([]int{0, 3, 6}, rows)

		rows[1][2] = "atan2(cast(test.t.id, double BINARY), cast(test.t.id, double BINARY))"
		testKit.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where atan2(id,id);").
			CheckAt([]int{0, 3, 6}, rows)

		rows[1][2] = "hour(cast(test.t.d, time))"
		testKit.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where hour(d);").
			CheckAt([]int{0, 3, 6}, rows)

		rows[1][2] = "hour(cast(test.t.d, time))"
		testKit.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where hour(d);").
			CheckAt([]int{0, 3, 6}, rows)

		rows[1][2] = "minute(cast(test.t.d, time))"
		testKit.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where minute(d);").
			CheckAt([]int{0, 3, 6}, rows)

		rows[1][2] = "second(cast(test.t.d, time))"
		testKit.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where second(d);").
			CheckAt([]int{0, 3, 6}, rows)

		rows[1][2] = "month(test.t.d)"
		testKit.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where month(d);").
			CheckAt([]int{0, 3, 6}, rows)

		//rows[1][2] = "dayname(test.t.d)"
		//tk.MustQuery("explain analyze select /*+read_from_storage(tikv[t])*/ * from t where dayname(d);").
		//	CheckAt([]int{0, 3, 6}, rows)

		rows[1][2] = "dayofmonth(test.t.d)"
		testKit.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where dayofmonth(d);").
			CheckAt([]int{0, 3, 6}, rows)

		rows[1][2] = "from_days(test.t.id)"
		testKit.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where from_days(id);").
			CheckAt([]int{0, 3, 6}, rows)

		//rows[1][2] = "last_day(test.t.d)"
		//tk.MustQuery("explain analyze select /*+read_from_storage(tikv[t])*/ * from t where last_day(d);").
		//	CheckAt([]int{0, 3, 6}, rows)

		rows[1][2] = "gt(4, test.t.id)"
		testKit.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where pi() > id;").
			CheckAt([]int{0, 3, 6}, rows)

		//rows[1][2] = "truncate(test.t.id, 0)"
		//tk.MustQuery("explain analyze select /*+read_from_storage(tikv[t])*/ * from t where truncate(id,0)").
		//	CheckAt([]int{0, 3, 6}, rows)

		rows[1][2] = "round(test.t.b)"
		testKit.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where round(b)").
			CheckAt([]int{0, 3, 6}, rows)

		rows[1][2] = "date(test.t.d)"
		testKit.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where date(d)").
			CheckAt([]int{0, 3, 6}, rows)

		rows[1][2] = "week(test.t.d)"
		testKit.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where week(d)").
			CheckAt([]int{0, 3, 6}, rows)

		rows[1][2] = "datediff(test.t.d, test.t.d)"
		testKit.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where datediff(d,d)").
			CheckAt([]int{0, 3, 6}, rows)

		rows[1][2] = "gt(test.t.d, sysdate())"
		testKit.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where d > sysdate()").
			CheckAt([]int{0, 3, 6}, rows)

		rows[1][2] = "ascii(cast(test.t.e, var_string(2)))"
		testKit.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where ascii(e);").
			CheckAt([]int{0, 3, 6}, rows)

		rows[1][2] = "eq(json_valid(test.t.c), 1)"
		testKit.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where json_valid(c)=1;").
			CheckAt([]int{0, 3, 6}, rows)

		rows[1][2] = "json_contains(cast(test.t.c, json BINARY), cast(\"1\", json BINARY))"
		testKit.MustQuery("explain analyze format = 'brief' select /*+read_from_storage(tikv[t])*/ * from t where json_contains(c, '1');").
			CheckAt([]int{0, 3, 6}, rows)
	})
}

func TestReverseUTF8PushDownToTiFlash(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, testKit *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists t")
		testKit.MustExec("create table t (a varchar(256))")
		testKit.MustExec("insert into t values('pingcap')")
		testKit.MustExec("set @@tidb_allow_mpp=1; set @@tidb_enforce_mpp=1;")
		testKit.MustExec("set @@tidb_isolation_read_engines = 'tiflash'")

		// Create virtual tiflash replica info.
		is := dom.InfoSchema()
		tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{
			Count:     1,
			Available: true,
		}

		rows := [][]any{
			{"TableReader", "root", "MppVersion: 3, data:ExchangeSender"},
			{"└─ExchangeSender", "mpp[tiflash]", "ExchangeType: PassThrough"},
			{"  └─Projection", "mpp[tiflash]", "reverse(test.t.a)->Column"},
			{"    └─TableFullScan", "mpp[tiflash]", "keep order:false, stats:pseudo"},
		}

		testKit.MustQuery("explain format = 'plan_tree' select reverse(a) from t;").CheckAt([]int{0, 1, 3}, rows)
	})
}

func TestReversePushDownToTiFlash(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, testKit *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists t")
		testKit.MustExec("create table t (a binary(32))")
		testKit.MustExec("insert into t values('pingcap')")
		testKit.MustExec("set @@tidb_allow_mpp=1; set @@tidb_enforce_mpp=1;")
		testKit.MustExec("set @@tidb_isolation_read_engines = 'tiflash'")

		// Create virtual tiflash replica info.
		is := dom.InfoSchema()
		tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{
			Count:     1,
			Available: true,
		}

		rows := [][]any{
			{"TableReader", "root", "MppVersion: 3, data:ExchangeSender"},
			{"└─ExchangeSender", "mpp[tiflash]", "ExchangeType: PassThrough"},
			{"  └─Projection", "mpp[tiflash]", "reverse(test.t.a)->Column"},
			{"    └─TableFullScan", "mpp[tiflash]", "keep order:false, stats:pseudo"},
		}

		testKit.MustQuery("explain format = 'plan_tree' select reverse(a) from t;").CheckAt([]int{0, 1, 3}, rows)
	})
}

func TestSpacePushDownToTiFlash(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, testKit *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists t")
		testKit.MustExec("create table t (a int)")
		testKit.MustExec("insert into t values(5)")
		testKit.MustExec("set @@tidb_allow_mpp=1; set @@tidb_enforce_mpp=1;")
		testKit.MustExec("set @@tidb_isolation_read_engines = 'tiflash'")

		// Create virtual tiflash replica info.
		is := dom.InfoSchema()
		tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{
			Count:     1,
			Available: true,
		}

		rows := [][]any{
			{"TableReader", "root", "MppVersion: 3, data:ExchangeSender"},
			{"└─ExchangeSender", "mpp[tiflash]", "ExchangeType: PassThrough"},
			{"  └─Projection", "mpp[tiflash]", "space(test.t.a)->Column"},
			{"    └─TableFullScan", "mpp[tiflash]", "keep order:false, stats:pseudo"},
		}

		testKit.MustQuery("explain format = 'plan_tree' select space(a) from t;").CheckAt([]int{0, 1, 3}, rows)
	})
}

func TestExplainAnalyzeDML2(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, testKit *testkit.TestKit, cascades, caller string) {
		testKit.MustExec("use test")

		cases := []struct {
			prepare    string
			sql        string
			planRegexp string
		}{
			// Test for alloc auto ID.
			{
				sql:        "insert into t () values ()",
				planRegexp: ".*prepare.*total.*, auto_id_allocator.*alloc_cnt: 1, Get.*num_rpc.*total_time.*commit_txn.*prewrite.*get_commit_ts.*commit.*write_keys.*, insert.*",
			},
			// Test for rebase ID.
			{
				sql:        "insert into t (a) values (99000000000)",
				planRegexp: ".*prepare.*total.*, auto_id_allocator.*rebase_cnt: 1, Get.*num_rpc.*total_time.*commit_txn.*prewrite.*get_commit_ts.*commit.*write_keys.*, insert.*",
			},
			// Test for alloc auto ID and rebase ID.
			{
				sql:        "insert into t (a) values (null), (99000000000)",
				planRegexp: ".*prepare.*total.*, auto_id_allocator.*alloc_cnt: 1, rebase_cnt: 1, Get.*num_rpc.*total_time.*commit_txn.*prewrite.*get_commit_ts.*commit.*write_keys.*, insert.*",
			},
			// Test for insert ignore.
			{
				sql:        "insert ignore into t values (null,1), (2, 2), (99000000000, 3), (100000000000, 4)",
				planRegexp: ".*prepare.*total.*, auto_id_allocator.*alloc_cnt: 1, rebase_cnt: 2, Get.*num_rpc.*total_time.*commit_txn.*count: 3, prewrite.*get_commit_ts.*commit.*write_keys.*, check_insert.*",
			},
			// Test for insert on duplicate.
			{
				sql:        "insert into t values (null,null), (1,1),(2,2) on duplicate key update a = a + 100000000000",
				planRegexp: ".*prepare.*total.*, auto_id_allocator.*alloc_cnt: 1, rebase_cnt: 1, Get.*num_rpc.*total_time.*commit_txn.*count: 2, prewrite.*get_commit_ts.*commit.*write_keys.*, check_insert.*",
			},
			// Test for replace with alloc ID.
			{
				sql:        "replace into t () values ()",
				planRegexp: ".*auto_id_allocator.*alloc_cnt: 1, Get.*num_rpc.*total_time.*commit_txn.*prewrite.*get_commit_ts.*commit.*write_keys.*",
			},
			// Test for replace with alloc ID and rebase ID.
			{
				sql:        "replace into t (a) values (null), (99000000000)",
				planRegexp: ".*auto_id_allocator.*alloc_cnt: 1, rebase_cnt: 1, Get.*num_rpc.*total_time.*commit_txn.*prewrite.*get_commit_ts.*commit.*write_keys.*",
			},
			// Test for update with rebase ID.
			{
				prepare:    "insert into t values (1,1),(2,2)",
				sql:        "update t set a=a*100000000000",
				planRegexp: ".*auto_id_allocator.*rebase_cnt: 2, Get.*num_rpc.*total_time.*commit_txn.*prewrite.*get_commit_ts.*commit.*write_keys.*",
			},
		}

		for _, ca := range cases {
			for i := range 3 {
				testKit.MustExec("drop table if exists t")
				switch i {
				case 0:
					testKit.MustExec("create table t (a bigint auto_increment, b int, primary key (a));")
				case 1:
					testKit.MustExec("create table t (a bigint unsigned auto_increment, b int, primary key (a));")
				case 2:
					if strings.Contains(ca.sql, "on duplicate key") {
						continue
					}
					testKit.MustExec("create table t (a bigint primary key auto_random(5), b int);")
					testKit.MustExec("set @@allow_auto_random_explicit_insert=1;")
				default:
					panic("should never happen")
				}
				if ca.prepare != "" {
					testKit.MustExec(ca.prepare)
				}
				res := testKit.MustQuery("explain analyze " + ca.sql)
				resBuff := bytes.NewBufferString("")
				for _, row := range res.Rows() {
					_, _ = fmt.Fprintf(resBuff, "%s\t", row)
				}
				explain := resBuff.String()
				require.Regexpf(t, ca.planRegexp, explain, "idx: %v,sql: %v", i, ca.sql)
			}
		}

		// Test for table without auto id.
		for _, ca := range cases {
			testKit.MustExec("drop table if exists t")
			testKit.MustExec("create table t (a bigint, b int);")
			testKit.MustExec("insert into t () values ()")
			if ca.prepare != "" {
				testKit.MustExec(ca.prepare)
			}
			res := testKit.MustQuery("explain analyze " + ca.sql)
			resBuff := bytes.NewBufferString("")
			for _, row := range res.Rows() {
				_, _ = fmt.Fprintf(resBuff, "%s\t", row)
			}
			explain := resBuff.String()
			require.NotContainsf(t, explain, "auto_id_allocator", "sql: %v, explain: %v", ca.sql, explain)
		}
	})
}

func TestConflictReadFromStorage(t *testing.T) {
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/planner/core/forceDynamicPrune", `return(true)`)
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, testKit *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists t")
		testKit.MustExec(`create table t (
					a int, b int, c varchar(20),
					primary key(a), key(b), key(c)
				) partition by range columns(a) (
					partition p0 values less than(6),
					partition p1 values less than(11),
					partition p2 values less than(16));`)
		testKit.MustExec(`insert into t values (1,1,"1"), (2,2,"2"), (8,8,"8"), (11,11,"11"), (15,15,"15")`)
		// Create virtual tiflash replica info.
		is := dom.InfoSchema()
		tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{
			Count:     1,
			Available: true,
		}
		testKit.MustQuery(`explain select /*+ read_from_storage(tikv[t partition(p0)], tiflash[t partition(p1, p2)]) */ * from t`)
		testKit.MustQuery("show warnings").Check(testkit.Rows("Warning 1815 Storage hints are conflict, you can only specify one storage type of table test.t"))
		testKit.MustQuery(`explain select /*+ read_from_storage(tikv[t], tiflash[t]) */ * from t`)
		testKit.MustQuery("show warnings").Check(testkit.Rows("Warning 1815 Storage hints are conflict, you can only specify one storage type of table test.t"))
	})
}

func TestHypoIndexHint(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, testKit *testkit.TestKit, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec(`create table t1 (a int, b int, c int)`)
		testKit.MustExec(`create table t2 (a int, b int, c int)`)
		testKit.MustHavePlan(`select a from t1 where a=1`, "TableFullScan")
		testKit.MustHavePlan(`select /*+ HYPO_INDEX(t1, idx_a, a) */ a from t1 where a=1`, "IndexRangeScan")
		testKit.MustHavePlan(`select a from t1 where a=1 and b=1`, "TableFullScan")
		testKit.MustHavePlan(`select /*+ HYPO_INDEX(t1, idx_a, a, b) */ a from t1 where a=1 and b=1`, "IndexRangeScan")
		testKit.MustHavePlan(`select a from t1 where a=1 and b=1 and c<1`, "TableFullScan")
		testKit.MustHavePlan(`select /*+ HYPO_INDEX(t1, idx_a, a, b, c) */ a from t1 where a=1 and b=1 and c<1`, "IndexRangeScan")
		testKit.MustHavePlan(`select 1 from t1, t2 where t1.a=1 and t1.b=t2.b`, "─HashJoin")
		testKit.MustHavePlan(`select /*+ HYPO_INDEX(t1, idx_ab, a, b), HYPO_INDEX(t2, idx_b, b) */ 1 from t1, t2 where t1.a=1 and t1.b=t2.b`, "IndexHashJoin")

		// Expression hypothetical indexes must keep their hidden columns for planning.
		testKit.MustExec("insert into t1 values (41, 41, 44)")
		testKit.MustExec("create index hypo_expr_a type hypo on t1 ((a + 1))")
		checkRange := func(sql, index, indexRange string) {
			plan := fmt.Sprint(testKit.MustQuery("explain format = 'brief' " + sql).Rows())
			require.Contains(t, plan, "IndexRangeScan")
			require.Contains(t, plan, "index:"+index+"(")
			require.Contains(t, plan, "range:"+indexRange)
		}
		checkRange("select * from t1 where a + 1 = 42", "hypo_expr_a", "[42,42]")
		testKit.MustExec("create index hypo_expr_bc type hypo on t1 ((b + 2), c)")
		checkRange("select b + 2, c from t1 where b + 2 = 43 and c = 44", "hypo_expr_bc", "[43 44,43 44]")
		showCreate := testKit.MustQuery("show create table t1").Rows()[0][1].(string)
		require.Contains(t, showCreate, "KEY `hypo_expr_a` ((`a` + 1)) /* HYPO INDEX */")
		require.Contains(t, showCreate, "KEY `hypo_expr_bc` ((`b` + 2),`c`) /* HYPO INDEX */")

		// The hypothetical columns must not leak into execution or another session.
		testKit.MustQuery("select * from t1").Check(testkit.Rows("41 41 44"))
		other := testkit.NewTestKit(t, testKit.Session().GetStore())
		require.NotContains(t, other.MustQuery("show create table test.t1").Rows()[0][1], "HYPO INDEX")
		other.MustQuery("select * from test.t1").Check(testkit.Rows("41 41 44"))
		tbl, err := domain.GetDomain(testKit.Session()).InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t1"))
		require.NoError(t, err)
		require.Len(t, tbl.Meta().Columns, 3)
		require.Empty(t, tbl.Meta().Indices)

		testKit.MustExec("drop hypo index hypo_expr_a on t1")
		checkRange("select b + 2, c from t1 where b + 2 = 43 and c = 44", "hypo_expr_bc", "[43 44,43 44]")
		testKit.MustExec("drop hypo index hypo_expr_bc on t1")
		testKit.MustNotHavePlan("select * from t1 where a + 1 = 42", "IndexRangeScan")
		require.NotContains(t, testKit.MustQuery("show create table t1").Rows()[0][1], "HYPO INDEX")

		// invalid cases
		testKit.MustHavePlan(`select /*+ HYPO_INDEX(t1, idx_a) */ a from t1 where a=1`, "TableFullScan")
		testKit.MustQuery(`show warnings`).Check(testkit.Rows("Warning 1105 Invalid HYPO_INDEX hint, valid usage: HYPO_INDEX(tableName, indexName, cols...)"))
		testKit.MustHavePlan(`select /*+ HYPO_INDEX(t1, idx_a, a, d) */ a from t1 where a=1`, "TableFullScan")
		testKit.MustQuery(`show warnings`).Check(testkit.Rows("Warning 1105 invalid HYPO_INDEX hint: can't find column d in table test.t1"))
		testKit.MustHavePlan(`select /*+ HYPO_INDEX(tttt, idx_a, a) */ a from t1 where a=1`, "TableFullScan")
		testKit.MustQuery(`show warnings`).Check(testkit.Rows("Warning 1105 invalid HYPO_INDEX hint: table 'test.tttt' doesn't exist"))
		testKit.MustHavePlan(`select /*+ HYPO_INDEX(test1.t1, idx_a, a) */ a from t1 where a=1`, "TableFullScan")
		testKit.MustQuery(`show warnings`).Check(testkit.Rows("Warning 1105 invalid HYPO_INDEX hint: table 'test1.t1' doesn't exist"))
	})
}

func TestAggPushToCopForCachedTable(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, testKit *testkit.TestKit, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec(`create table t32157(
  process_code varchar(8) NOT NULL,
  ctrl_class varchar(2) NOT NULL,
  ctrl_type varchar(1) NOT NULL,
  oper_no varchar(12) DEFAULT NULL,
  modify_date datetime DEFAULT NULL,
  d_c_flag varchar(2) NOT NULL,
  PRIMARY KEY (process_code,ctrl_class,d_c_flag) NONCLUSTERED);`)
		testKit.MustExec("insert into t32157 values ('GDEP0071', '05', '1', '10000', '2016-06-29 00:00:00', 'C')")
		testKit.MustExec("insert into t32157 values ('GDEP0071', '05', '0', '0000', '2016-06-01 00:00:00', 'D')")
		testKit.MustExec("alter table t32157 cache")

		testKit.MustQuery("explain format = 'plan_tree' select /*+AGG_TO_COP()*/ count(*) from t32157 ignore index(primary) where process_code = 'GDEP0071'").Check(testkit.Rows(
			"StreamAgg root  funcs:count(1)->Column",
			"└─UnionScan root  eq(test.t32157.process_code, \"GDEP0071\")",
			"  └─TableReader root  data:Selection",
			"    └─Selection cop[tikv]  eq(test.t32157.process_code, \"GDEP0071\")",
			"      └─TableFullScan cop[tikv] table:t32157 keep order:false, stats:pseudo"))

		require.Eventually(t, func() bool {
			testKit.MustQuery("select /*+AGG_TO_COP()*/ count(*) from t32157 ignore index(primary) where process_code = 'GDEP0071'").Check(testkit.Rows("2"))
			return testKit.Session().GetSessionVars().StmtCtx.ReadFromTableCache
		}, 10*time.Second, 500*time.Millisecond)

		testKit.MustExec("drop table if exists t31202")
	})
}

func TestTiFlashFineGrainedShuffleWithMaxTiFlashThreads(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, testKit *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("set @@tidb_isolation_read_engines = 'tiflash'")
		testKit.MustExec("set @@tidb_enforce_mpp = on")
		testKit.MustExec("drop table if exists t1;")
		testKit.MustExec("create table t1(c1 int, c2 int)")
		tbl1, err := dom.InfoSchema().TableByName(context.Background(), ast.CIStr{O: "test", L: "test"}, ast.CIStr{O: "t1", L: "t1"})
		require.NoError(t, err)
		// Set the hacked TiFlash replica for explain tests.
		tbl1.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{Count: 1, Available: true}

		sql := "explain select row_number() over w1 from t1 window w1 as (partition by c1);"

		getStreamCountFromExplain := func(rows [][]any) (res []uint64) {
			re := regexp.MustCompile("stream_count: ([0-9]+)")
			for _, row := range rows {
				buf := bytes.NewBufferString("")
				_, _ = fmt.Fprintf(buf, "%s\n", row)
				if matched := re.FindStringSubmatch(buf.String()); matched != nil {
					require.Equal(t, len(matched), 2)
					c, err := strconv.ParseUint(matched[1], 10, 64)
					require.NoError(t, err)
					res = append(res, c)
				}
			}
			return res
		}

		// tiflash_fine_grained_shuffle_stream_count should be same with tidb_max_tiflash_threads.
		testKit.MustExec("set @@tiflash_fine_grained_shuffle_stream_count = 0")
		testKit.MustExec("set @@tidb_max_tiflash_threads = 10")
		rows := testKit.MustQuery(sql).Rows()
		streamCount := getStreamCountFromExplain(rows)
		// require.Equal(t, len(streamCount), 1)
		require.Equal(t, uint64(10), streamCount[0])

		// tiflash_fine_grained_shuffle_stream_count should be default value when tidb_max_tiflash_threads is -1.
		testKit.MustExec("set @@tiflash_fine_grained_shuffle_stream_count = 0")
		testKit.MustExec("set @@tidb_max_tiflash_threads = -1")
		rows = testKit.MustQuery(sql).Rows()
		streamCount = getStreamCountFromExplain(rows)
		// require.Equal(t, len(streamCount), 1)
		require.Equal(t, uint64(vardef.DefStreamCountWhenMaxThreadsNotSet), streamCount[0])

		// tiflash_fine_grained_shuffle_stream_count should be default value when tidb_max_tiflash_threads is 0.
		testKit.MustExec("set @@tiflash_fine_grained_shuffle_stream_count = 0")
		testKit.MustExec("set @@tidb_max_tiflash_threads = 0")
		rows = testKit.MustQuery(sql).Rows()
		streamCount = getStreamCountFromExplain(rows)
		// require.Equal(t, len(streamCount), 1)
		require.Equal(t, uint64(vardef.DefStreamCountWhenMaxThreadsNotSet), streamCount[0])

		// Disabled when tiflash_fine_grained_shuffle_stream_count is -1.
		testKit.MustExec("set @@tiflash_fine_grained_shuffle_stream_count = -1")
		testKit.MustExec("set @@tidb_max_tiflash_threads = 10")
		rows = testKit.MustQuery(sql).Rows()
		streamCount = getStreamCountFromExplain(rows)
		require.Equal(t, len(streamCount), 0)

		// Test when tiflash_fine_grained_shuffle_stream_count is greater than 0.
		testKit.MustExec("set @@tiflash_fine_grained_shuffle_stream_count = 16")
		testKit.MustExec("set @@tidb_max_tiflash_threads = 10")
		rows = testKit.MustQuery(sql).Rows()
		streamCount = getStreamCountFromExplain(rows)
		// require.Equal(t, len(streamCount), 1)
		require.Equal(t, uint64(16), streamCount[0])
	})
}

func TestRepeatPushDownToTiFlash(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, testKit *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists t")
		testKit.MustExec("create table t(a int, b int)")
		testKit.MustExec("insert into t values(2147483647, 2)")
		testKit.MustExec("insert into t values(12, 2)")
		testKit.MustExec("set @@tidb_allow_mpp=1; set @@tidb_enforce_mpp=1")
		testKit.MustExec("set @@tidb_isolation_read_engines = 'tiflash'")

		// Create virtual tiflash replica info.
		tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{
			Count:     1,
			Available: true,
		}

		rows := [][]any{
			{"TableReader", "root", "MppVersion: 3, data:ExchangeSender"},
			{"└─ExchangeSender", "mpp[tiflash]", "ExchangeType: PassThrough"},
			{"  └─Projection", "mpp[tiflash]", "repeat(cast(test.t.a, var_string(20)), test.t.b)->Column"},
			{"    └─TableFullScan", "mpp[tiflash]", "keep order:false, stats:pseudo"},
		}
		testKit.MustQuery("explain format = 'plan_tree' select repeat(a,b) from t;").CheckAt([]int{0, 1, 3}, rows)
	})
}

func TestGetFormatPushDownToTiFlash(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, testKit *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("create table t(location varchar(10));")
		testKit.MustExec("insert into t values('USA'), ('JIS'), ('ISO'), ('EUR'), ('INTERNAL')")
		testKit.MustExec("set @@tidb_enforce_mpp=1;")
		testKit.MustExec("set @@tidb_isolation_read_engines = 'tiflash';")

		tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.CIStr{O: "test", L: "test"}, ast.CIStr{O: "t", L: "t"})
		require.NoError(t, err)
		// Set the hacked TiFlash replica for explain tests.
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{Count: 1, Available: true}

		testKit.MustQuery("explain format = 'plan_tree' select GET_FORMAT(DATE, location) from t;").Check(testkit.Rows(
			"TableReader root  MppVersion: 3, data:ExchangeSender",
			"└─ExchangeSender mpp[tiflash]  ExchangeType: PassThrough",
			"  └─Projection mpp[tiflash]  get_format(DATE, test.t.location)->Column",
			"    └─TableFullScan mpp[tiflash] table:t keep order:false, stats:pseudo"))
	})
}

func TestAggWithJsonPushDownToTiFlash(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, testKit *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists t")
		testKit.MustExec("create table t(a json);")
		testKit.MustExec("insert into t values(null);")
		testKit.MustExec("set @@tidb_allow_mpp=1; set @@tidb_enforce_mpp=1;")
		testKit.MustExec("set @@tidb_isolation_read_engines = 'tiflash'")
		testKit.MustExec("set @@session.tidb_allow_tiflash_cop=ON")

		// Create virtual tiflash replica info.
		is := dom.InfoSchema()
		tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{
			Count:     1,
			Available: true,
		}

		rows := [][]any{
			{"HashAgg", "root", "funcs:avg(Column)->Column"},
			{"└─Projection", "root", "cast(test.t.a, double BINARY)->Column"},
			{"  └─TableReader", "root", "data:TableFullScan"},
			{"    └─TableFullScan", "cop[tiflash]", "keep order:false, stats:pseudo"},
		}
		testKit.MustQuery("explain format = 'plan_tree' select avg(a) from t;").CheckAt([]int{0, 1, 3}, rows)

		rows = [][]any{
			{"HashAgg", "root", "funcs:sum(Column)->Column"},
			{"└─Projection", "root", "cast(test.t.a, double BINARY)->Column"},
			{"  └─TableReader", "root", "data:TableFullScan"},
			{"    └─TableFullScan", "cop[tiflash]", "keep order:false, stats:pseudo"},
		}
		testKit.MustQuery("explain format = 'plan_tree' select sum(a) from t;").CheckAt([]int{0, 1, 3}, rows)

		rows = [][]any{
			{"HashAgg", "root", "funcs:group_concat(Column separator \",\")->Column"},
			{"└─Projection", "root", "cast(test.t.a, var_string(4294967295))->Column"},
			{"  └─TableReader", "root", "data:TableFullScan"},
			{"    └─TableFullScan", "cop[tiflash]", "keep order:false, stats:pseudo"},
		}
		testKit.MustQuery("explain format = 'plan_tree' select /*+ hash_agg() */  group_concat(a) from t;").CheckAt([]int{0, 1, 3}, rows)
	})
}

func TestLeftShiftPushDownToTiFlash(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, testKit *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists t")
		testKit.MustExec("create table t(a int, b int)")
		testKit.MustExec("insert into t values(2147483647, 32)")
		testKit.MustExec("insert into t values(12, 2)")
		testKit.MustExec("set @@tidb_allow_mpp=1; set @@tidb_enforce_mpp=1")
		testKit.MustExec("set @@tidb_isolation_read_engines = 'tiflash'")

		// Create virtual tiflash replica info.
		is := dom.InfoSchema()
		tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{
			Count:     1,
			Available: true,
		}

		rows := [][]any{
			{"TableReader", "root", "MppVersion: 3, data:ExchangeSender"},
			{"└─ExchangeSender", "mpp[tiflash]", "ExchangeType: PassThrough"},
			{"  └─Projection", "mpp[tiflash]", "leftshift(test.t.a, test.t.b)->Column"},
			{"    └─TableFullScan", "mpp[tiflash]", "keep order:false, stats:pseudo"},
		}
		testKit.MustQuery("explain format = 'plan_tree' select a << b from t;").CheckAt([]int{0, 1, 3}, rows)
	})
}

func TestHexIntOrStrPushDownToTiFlash(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, testKit *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists t")
		testKit.MustExec("create table t(a int, b varchar(10));")
		testKit.MustExec("insert into t values(1, 'tiflash');")
		testKit.MustExec("set @@tidb_allow_mpp=1; set @@tidb_enforce_mpp=1;")
		testKit.MustExec("set @@tidb_isolation_read_engines = 'tiflash'")

		tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.CIStr{O: "test", L: "test"}, ast.CIStr{O: "t", L: "t"})
		require.NoError(t, err)
		// Set the hacked TiFlash replica for explain tests.
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{Count: 1, Available: true}

		rows := [][]any{
			{"TableReader", "root", "MppVersion: 3, data:ExchangeSender"},
			{"└─ExchangeSender", "mpp[tiflash]", "ExchangeType: PassThrough"},
			{"  └─Projection", "mpp[tiflash]", "hex(test.t.a)->Column"},
			{"    └─TableFullScan", "mpp[tiflash]", "keep order:false, stats:pseudo"},
		}
		testKit.MustQuery("explain format = 'plan_tree' select hex(a) from t;").CheckAt([]int{0, 1, 3}, rows)

		rows = [][]any{
			{"TableReader", "root", "MppVersion: 3, data:ExchangeSender"},
			{"└─ExchangeSender", "mpp[tiflash]", "ExchangeType: PassThrough"},
			{"  └─Projection", "mpp[tiflash]", "hex(test.t.b)->Column"},
			{"    └─TableFullScan", "mpp[tiflash]", "keep order:false, stats:pseudo"},
		}
		testKit.MustQuery("explain format = 'plan_tree' select hex(b) from t;").CheckAt([]int{0, 1, 3}, rows)
	})
}

func TestBinPushDownToTiFlash(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, testKit *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists t")
		testKit.MustExec("create table t(a int);")
		testKit.MustExec("insert into t values(1);")
		testKit.MustExec("set @@tidb_allow_mpp=1; set @@tidb_enforce_mpp=1;")
		testKit.MustExec("set @@tidb_isolation_read_engines = 'tiflash'")

		tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.CIStr{O: "test", L: "test"}, ast.CIStr{O: "t", L: "t"})
		require.NoError(t, err)
		// Set the hacked TiFlash replica for explain tests.
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{Count: 1, Available: true}

		rows := [][]any{
			{"TableReader", "root", "MppVersion: 3, data:ExchangeSender"},
			{"└─ExchangeSender", "mpp[tiflash]", "ExchangeType: PassThrough"},
			{"  └─Projection", "mpp[tiflash]", "bin(test.t.a)->Column"},
			{"    └─TableFullScan", "mpp[tiflash]", "keep order:false, stats:pseudo"},
		}
		testKit.MustQuery("explain format = 'plan_tree' select bin(a) from t;").CheckAt([]int{0, 1, 3}, rows)
	})
}

func TestEltPushDownToTiFlash(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, testKit *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists t")
		testKit.MustExec("create table t(a int, b varchar(20))")
		testKit.MustExec("insert into t values(2147483647, '32')")
		testKit.MustExec("insert into t values(12, 'abc')")
		testKit.MustExec("set @@tidb_allow_mpp=1; set @@tidb_enforce_mpp=1")
		testKit.MustExec("set @@tidb_isolation_read_engines = 'tiflash'")

		// Create virtual tiflash replica info.
		is := dom.InfoSchema()
		tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{
			Count:     1,
			Available: true,
		}

		rows := [][]any{
			{"TableReader", "root", "MppVersion: 3, data:ExchangeSender"},
			{"└─ExchangeSender", "mpp[tiflash]", "ExchangeType: PassThrough"},
			{"  └─Projection", "mpp[tiflash]", "elt(test.t.a, test.t.b)->Column"},
			{"    └─TableFullScan", "mpp[tiflash]", "keep order:false, stats:pseudo"},
		}
		testKit.MustQuery("explain format = 'plan_tree' select elt(a, b) from t;").CheckAt([]int{0, 1, 3}, rows)
	})
}

func TestRegexpInstrPushDownToTiFlash(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, testKit *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists test.t;")
		testKit.MustExec("create table test.t (expr varchar(30), pattern varchar(30), pos int, occur int, ret_op int, match_type varchar(30));")
		testKit.MustExec("insert into test.t values ('123', '12.', 1, 1, 0, ''), ('aBb', 'bb', 1, 1, 0, 'i'), ('ab\nabc', '^abc$', 1, 1, 0, 'm');")
		testKit.MustExec("set @@tidb_allow_mpp=1; set @@tidb_enforce_mpp=1")
		testKit.MustExec("set @@tidb_isolation_read_engines = 'tiflash'")

		// Create virtual tiflash replica info.
		is := dom.InfoSchema()
		tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{
			Count:     1,
			Available: true,
		}

		rows := [][]any{
			{"TableReader", "root", "MppVersion: 3, data:ExchangeSender"},
			{"└─ExchangeSender", "mpp[tiflash]", "ExchangeType: PassThrough"},
			{"  └─Projection", "mpp[tiflash]", "regexp_instr(test.t.expr, test.t.pattern, 1, 1, 0, test.t.match_type)->Column"},
			{"    └─TableFullScan", "mpp[tiflash]", "keep order:false, stats:pseudo"},
		}
		testKit.MustQuery("explain format = 'plan_tree' select regexp_instr(expr, pattern, 1, 1, 0, match_type) as res from test.t;").CheckAt([]int{0, 1, 3}, rows)
	})
}

func TestRegexpSubstrPushDownToTiFlash(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, testKit *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists test.t;")
		testKit.MustExec("create table test.t (expr varchar(30), pattern varchar(30), pos int, occur int, match_type varchar(30));")
		testKit.MustExec("insert into test.t values ('123', '12.', 1, 1, ''), ('aBb', 'bb', 1, 1, 'i'), ('ab\nabc', '^abc$', 1, 1, 'm');")
		testKit.MustExec("set @@tidb_allow_mpp=1; set @@tidb_enforce_mpp=1")
		testKit.MustExec("set @@tidb_isolation_read_engines = 'tiflash'")

		// Create virtual tiflash replica info.
		tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.CIStr{O: "test", L: "test"}, ast.CIStr{O: "t", L: "t"})
		require.NoError(t, err)
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{
			Count:     1,
			Available: true,
		}

		rows := [][]any{
			{"TableReader", "root", "MppVersion: 3, data:ExchangeSender"},
			{"└─ExchangeSender", "mpp[tiflash]", "ExchangeType: PassThrough"},
			{"  └─Projection", "mpp[tiflash]", "regexp_substr(test.t.expr, test.t.pattern, 1, 1, test.t.match_type)->Column"},
			{"    └─TableFullScan", "mpp[tiflash]", "keep order:false, stats:pseudo"},
		}
		testKit.MustQuery("explain format = 'plan_tree' select regexp_substr(expr, pattern, 1, 1, match_type) as res from test.t;").CheckAt([]int{0, 1, 3}, rows)
	})
}

func TestRegexpReplacePushDownToTiFlash(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, testKit *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists test.t;")
		testKit.MustExec("create table test.t (expr varchar(30), pattern varchar(30), repl varchar(30), pos int, occur int, match_type varchar(30));")
		testKit.MustExec("insert into test.t values ('123', '12.', '233', 1, 1, ''), ('aBb', 'bb', 'bc', 1, 1, 'i'), ('ab\nabc', '^abc$', 'd', 1, 1, 'm');")
		testKit.MustExec("set @@tidb_allow_mpp=1; set @@tidb_enforce_mpp=1")
		testKit.MustExec("set @@tidb_isolation_read_engines = 'tiflash'")

		// Create virtual tiflash replica info.
		is := dom.InfoSchema()
		tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{
			Count:     1,
			Available: true,
		}

		rows := [][]any{
			{"TableReader", "root", "MppVersion: 3, data:ExchangeSender"},
			{"└─ExchangeSender", "mpp[tiflash]", "ExchangeType: PassThrough"},
			{"  └─Projection", "mpp[tiflash]", "regexp_replace(test.t.expr, test.t.pattern, test.t.repl, 1, 1, test.t.match_type)->Column"},
			{"    └─TableFullScan", "mpp[tiflash]", "keep order:false, stats:pseudo"},
		}
		testKit.MustQuery("explain format = 'plan_tree' select regexp_replace(expr, pattern, repl, 1, 1, match_type) as res from test.t;").CheckAt([]int{0, 1, 3}, rows)
	})
}

func TestCastTimeAsDurationToTiFlash(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, testKit *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists t")
		testKit.MustExec("create table t(a date, b datetime(4))")
		testKit.MustExec("insert into t values('2021-10-26', '2021-10-26')")
		testKit.MustExec("insert into t values('2021-10-26', '2021-10-26 11:11:11')")
		testKit.MustExec("insert into t values('2021-10-26', '2021-10-26 11:11:11.111111')")
		testKit.MustExec("insert into t values('2021-10-26', '2021-10-26 11:11:11.123456')")
		testKit.MustExec("insert into t values('2021-10-26', '2021-10-26 11:11:11.999999')")

		testKit.MustExec("set @@tidb_allow_mpp=1; set @@tidb_enforce_mpp=1")
		testKit.MustExec("set @@tidb_isolation_read_engines = 'tiflash'")

		// Create virtual tiflash replica info.
		is := dom.InfoSchema()
		tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{
			Count:     1,
			Available: true,
		}

		rows := [][]any{
			{"TableReader", "root", "MppVersion: 3, data:ExchangeSender"},
			{"└─ExchangeSender", "mpp[tiflash]", "ExchangeType: PassThrough"},
			{"  └─Projection", "mpp[tiflash]", "cast(test.t.a, time BINARY)->Column, cast(test.t.b, time BINARY)->Column"},
			{"    └─TableFullScan", "mpp[tiflash]", "keep order:false, stats:pseudo"},
		}
		testKit.MustQuery("explain format = 'plan_tree' select cast(a as time), cast(b as time) from t;").CheckAt([]int{0, 1, 3}, rows)
	})
}

func TestUnhexPushDownToTiFlash(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, testKit *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists t")
		testKit.MustExec("create table t(a int, b varchar(20));")
		testKit.MustExec("insert into t values(6162, '7469666C617368');")
		testKit.MustExec("set @@tidb_allow_mpp=1; set @@tidb_enforce_mpp=1;")
		testKit.MustExec("set @@tidb_isolation_read_engines = 'tiflash'")

		tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.CIStr{O: "test", L: "test"}, ast.CIStr{O: "t", L: "t"})
		require.NoError(t, err)
		// Set the hacked TiFlash replica for explain tests.
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{Count: 1, Available: true}

		rows := [][]any{
			{"TableReader", "root", "MppVersion: 3, data:ExchangeSender"},
			{"└─ExchangeSender", "mpp[tiflash]", "ExchangeType: PassThrough"},
			{"  └─Projection", "mpp[tiflash]", "unhex(cast(test.t.a, var_string(20)))->Column"},
			{"    └─TableFullScan", "mpp[tiflash]", "keep order:false, stats:pseudo"},
		}
		testKit.MustQuery("explain format = 'plan_tree' select unhex(a) from t;").CheckAt([]int{0, 1, 3}, rows)

		rows = [][]any{
			{"TableReader", "root", "MppVersion: 3, data:ExchangeSender"},
			{"└─ExchangeSender", "mpp[tiflash]", "ExchangeType: PassThrough"},
			{"  └─Projection", "mpp[tiflash]", "unhex(test.t.b)->Column"},
			{"    └─TableFullScan", "mpp[tiflash]", "keep order:false, stats:pseudo"},
		}
		testKit.MustQuery("explain format = 'plan_tree' select unhex(b) from t;").CheckAt([]int{0, 1, 3}, rows)
	})
}

func TestLeastGretestStringPushDownToTiFlash(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, testKit *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists t")
		testKit.MustExec("create table t(a varchar(20), b varchar(20))")
		testKit.MustExec("insert into t values('123', '234')")
		testKit.MustExec("set @@tidb_allow_mpp=1; set @@tidb_enforce_mpp=1")
		testKit.MustExec("set @@tidb_isolation_read_engines = 'tiflash'")

		tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.CIStr{O: "test", L: "test"}, ast.CIStr{O: "t", L: "t"})
		require.NoError(t, err)
		// Set the hacked TiFlash replica for explain tests.
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{Count: 1, Available: true}

		rows := [][]any{
			{"TableReader", "root", "MppVersion: 3, data:ExchangeSender"},
			{"└─ExchangeSender", "mpp[tiflash]", "ExchangeType: PassThrough"},
			{"  └─Projection", "mpp[tiflash]", "least(test.t.a, test.t.b)->Column"},
			{"    └─TableFullScan", "mpp[tiflash]", "keep order:false, stats:pseudo"},
		}
		testKit.MustQuery("explain format = 'plan_tree' select least(a, b) from t;").CheckAt([]int{0, 1, 3}, rows)

		rows = [][]any{
			{"TableReader", "root", "MppVersion: 3, data:ExchangeSender"},
			{"└─ExchangeSender", "mpp[tiflash]", "ExchangeType: PassThrough"},
			{"  └─Projection", "mpp[tiflash]", "greatest(test.t.a, test.t.b)->Column"},
			{"    └─TableFullScan", "mpp[tiflash]", "keep order:false, stats:pseudo"},
		}
		testKit.MustQuery("explain format = 'plan_tree' select greatest(a, b) from t;").CheckAt([]int{0, 1, 3}, rows)
	})
}

func TestTiFlashReadForWriteStmt(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, testKit *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		testKit.MustExec("use test")
		testKit.MustExec("drop table if exists t")
		testKit.MustExec("create table t(a int, b int)")
		testKit.MustExec("insert into t values(1, 2)")
		testKit.MustExec("drop table if exists t2")
		testKit.MustExec("create table t2(a int)")
		testKit.MustExec("set @@tidb_allow_mpp=1")

		// Default should be 1
		testKit.MustQuery("select @@tidb_enable_tiflash_read_for_write_stmt").Check(testkit.Rows("1"))
		// Set ON
		testKit.MustExec("set @@tidb_enable_tiflash_read_for_write_stmt = ON")
		testKit.MustQuery("show warnings").Check(testkit.Rows())
		testKit.MustQuery("select @@tidb_enable_tiflash_read_for_write_stmt").Check(testkit.Rows("1"))
		// Set OFF
		testKit.MustExec("set @@tidb_enable_tiflash_read_for_write_stmt = OFF")
		testKit.MustQuery("show warnings").Check(testkit.Rows("Warning 1105 tidb_enable_tiflash_read_for_write_stmt is always turned on. This variable has been deprecated and will be removed in the future releases"))
		testKit.MustQuery("select @@tidb_enable_tiflash_read_for_write_stmt").Check(testkit.Rows("1"))

		tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.CIStr{O: "test", L: "test"}, ast.CIStr{O: "t", L: "t"})
		require.NoError(t, err)
		// Set the hacked TiFlash replica for explain tests.
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{Count: 1, Available: true}

		tbl2, err := dom.InfoSchema().TableByName(context.Background(), ast.CIStr{O: "test", L: "test"}, ast.CIStr{O: "t2", L: "t2"})
		require.NoError(t, err)
		// Set the hacked TiFlash replica for explain tests.
		tbl2.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{Count: 1, Available: true}

		checkRes := func(r [][]any, pos int, expected string) {
			check := false
			for i := range r {
				if r[i][pos] == expected {
					check = true
					break
				}
			}
			require.Equal(t, check, true)
		}

		check := func(query string) {
			// If sql mode is strict, read does not push down to tiflash
			testKit.MustExec("set @@sql_mode = 'strict_trans_tables'")
			testKit.MustExec("set @@tidb_enforce_mpp=0")
			rs := testKit.MustQuery(query).Rows()
			checkRes(rs, 2, "cop[tikv]")
			testKit.MustQuery("show warnings").Check(testkit.Rows())

			// If sql mode is strict and tidb_enforce_mpp is on, read does not push down to tiflash
			// and should return a warning.
			testKit.MustExec("set @@tidb_enforce_mpp=1")
			rs = testKit.MustQuery(query).Rows()
			checkRes(rs, 2, "cop[tikv]")
			rs = testKit.MustQuery("show warnings").Rows()
			checkRes(rs, 2, "MPP mode may be blocked because the query is not readonly and sql mode is strict.")

			// If sql mode is not strict, read should push down to tiflash
			testKit.MustExec("set @@sql_mode = ''")
			rs = testKit.MustQuery(query).Rows()
			checkRes(rs, 2, "mpp[tiflash]")
		}

		// Insert into ... select
		check("explain insert into t2 select a+b from t")
		testKit.MustQuery("show warnings").Check(testkit.Rows())
		check("explain insert into t2 select t.a from t2 join t on t2.a = t.a")
		testKit.MustQuery("show warnings").Check(testkit.Rows())

		// Replace into ... select
		check("explain replace into t2 select a+b from t")
		testKit.MustQuery("show warnings").Check(testkit.Rows())

		// CTE
		check("explain update t set a=a+1 where b in (select a from t2 where t.a > t2.a)")
		if kerneltype.IsClassic() {
			testKit.MustQuery("show warnings").Check(testkit.Rows())
		} else {
			testKit.MustQuery("show warnings").Check(testkit.Rows(
				"Warning 1105 MPP mode may be blocked because operator `SelectLock` is not supported now."))
		}

		testKit.MustExec("drop table if exists t3")
		testKit.MustExec("create table t3(a int, b int, c int, primary key(a))")
		testKit.MustExec("insert into t3 values(1, 2, 3), (4, 5, 6)")
		testKit.MustExec("drop table if exists t4")
		testKit.MustExec("create table t4(a int, b int)")
		tbl3, err := dom.InfoSchema().TableByName(context.Background(), ast.CIStr{O: "test", L: "test"}, ast.CIStr{O: "t3", L: "t3"})
		require.NoError(t, err)
		tbl3.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{Count: 1, Available: true}
		testKit.MustExec("set @@sql_mode = ''")
		testKit.MustExec("set @@tidb_enforce_mpp=1")
		testKit.MustExec("set @@tidb_isolation_read_engines = 'tidb, tikv'")
		rs := testKit.MustQuery("explain insert into t4 select a, b from t3 where a in (1, 2)").Rows()
		require.NotEmpty(t, rs)
		for _, row := range rs {
			require.NotEqual(t, "mpp[tiflash]", row[2])
		}
		testKit.MustQuery("show warnings").Check(testkit.Rows(
			"Warning 1105 MPP mode may be blocked because 'tidb_isolation_read_engines'(value: 'tidb,tikv') not match, need 'tiflash'."))
	})
}

func TestPointGetWithSelectLock(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int, b int, primary key(a, b));")
	tk.MustExec("create table t1(c int unique, d int);")
	tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.CIStr{O: "test", L: "test"}, ast.CIStr{O: "t", L: "t"})
	require.NoError(t, err)
	// Set the hacked TiFlash replica for explain tests.
	tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{Count: 1, Available: true}
	tbl1, err := dom.InfoSchema().TableByName(context.Background(), ast.CIStr{O: "test", L: "test"}, ast.CIStr{O: "t1", L: "t1"})
	require.NoError(t, err)
	// Set the hacked TiFlash replica for explain tests.
	tbl1.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{Count: 1, Available: true}

	sqls := []string{
		"explain select a, b from t where (a = 1 and b = 2) or (a =2 and b = 1) for update;",
		"explain select a, b from t where a = 1 and b = 2 for update;",
		"explain select c, d from t1 where c = 1 for update;",
		"explain select c, d from t1 where c = 1 and d = 1 for update;",
		"explain select c, d from t1 where (c = 1 or c = 2 )and d = 1 for update;",
		"explain select c, d from t1 where c in (1,2,3,4) for update;",
	}
	tk.MustExec("set @@sql_mode='';")
	tk.MustExec("set @@tidb_isolation_read_engines='tidb,tiflash';")
	tk.MustExec("begin;")
	for _, sql := range sqls {
		tk.MustQuery(sql).CheckNotContain("tiflash")
	}
	// assert point get / batch point get can work with tikv in interaction txn
	tk.MustExec("set @@tidb_isolation_read_engines='tidb,tikv,tiflash';")
	for _, sql := range sqls {
		tk.MustQuery(sql)
	}
	tk.MustExec("commit")
	// assert point get / batch point get can work with tiflash in auto commit
	tk.MustExec("set @@tidb_isolation_read_engines='tidb,tiflash';")
	for _, sql := range sqls {
		tk.MustQuery(sql)
	}

	// A columnar index must not turn a common-handle prefix into a point lookup.
	for _, indexType := range []string{"fulltext", "vector"} {
		t.Run(indexType, func(t *testing.T) {
			if indexType == "fulltext" && kerneltype.IsNextGen() {
				setStarterDeployModeForFTSTest(t)
			}
			store, dom := testkit.CreateMockStoreAndDomain(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("set sql_mode = 'STRICT_TRANS_TABLES'")
			tk.MustExec("set tidb_isolation_read_engines = 'tikv,tiflash,tidb'")
			tk.MustExec("create table docs (tenant int, id int, body text, embedding vector(2), primary key (tenant, id) clustered)")
			tk.MustExec("insert into docs values (1, 10, 'hello', '[1,2]'), (1, 20, 'world', '[2,3]'), (2, 30, 'hello', '[3,4]')")
			tk.MustExec("create table refs (doc_id int)")
			tk.MustExec("insert into refs values (10)")

			// Mock the columnar index and its replica so the same locking reads run on both kernels.
			tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("docs"))
			require.NoError(t, err)
			meta := tbl.Meta()
			meta.TiFlashReplica = &model.TiFlashReplicaInfo{Count: 1, Available: true}
			idx := &model.IndexInfo{ID: meta.MaxIndexID + 1, Name: ast.NewCIStr("columnar_idx"), State: model.StatePublic}
			if indexType == "fulltext" {
				idx.Columns = []*model.IndexColumn{{Name: ast.NewCIStr("body"), Offset: 2, Length: types.UnspecifiedLength}}
				idx.FullTextInfo = &model.FullTextIndexInfo{ParserType: model.FullTextParserTypeStandardV1}
			} else {
				idx.Columns = []*model.IndexColumn{{Name: ast.NewCIStr("embedding"), Offset: 3, Length: types.UnspecifiedLength}}
				idx.VectorInfo = &model.VectorIndexInfo{Kind: model.VectorIndexKindHNSW, Dimension: 2, DistanceMetric: model.DistanceMetricCosine}
			}
			meta.Indices = append(meta.Indices, idx)

			tk.MustExec("begin")
			tk.MustQuery("select id from docs where tenant = 1 for update").Sort().Check(testkit.Rows("10", "20"))
			tk.MustQuery("select id from docs where tenant = 1 and id = 10 for update").Check(testkit.Rows("10"))
			// ORDER BY bypasses the point-get fast path so the optimizer sees the columnar path first.
			sql := "select id from docs use index (columnar_idx, primary) where tenant = 1 and id = 10 order by id for update"
			tk.MustQuery(sql).Check(testkit.Rows("10"))
			tk.MustQuery("explain format='brief' " + sql).CheckContain("Point_Get")
			tk.MustQuery("select d.body from refs r left join docs d on d.tenant = 1 and d.id = r.doc_id for update").Check(testkit.Rows("hello"))
			tk.MustExec("rollback")

			if indexType == "fulltext" && kerneltype.IsNextGen() {
				// A real text predicate still needs TiFlash, even with a complete primary key.
				tk.MustExec("set sql_mode = ''")
				tk.MustExec("begin")
				for _, cond := range []string{"tenant = 1", "tenant = 1 and id = 10"} {
					plan := tk.MustQuery("explain format='brief' select id from docs where " + cond + " and fts_match_word('hello', body) for update")
					plan.CheckContain("mpp[tiflash]")
					plan.CheckContain("ftsIndex:")
				}
				tk.MustExec("rollback")
			}
		})
	}
}

func TestPlanCacheForIndexRangeFallback(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec(`set @@tidb_enable_prepared_plan_cache=1`)
		tk.MustExec("set @@tidb_enable_collect_execution_info=0") // In this way `explain for connection id` doesn't display execution info.
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (a varchar(10), b varchar(10), c varchar(10), index idx_a_b(a, b))")
		tk.MustExec("set @@tidb_opt_range_max_size=1330") // 1330 is the memory usage of ["aa","aa"], ["bb","bb"], ["cc","cc"], ["dd","dd"], ["ee","ee"].
		rows := tk.MustQuery("explain format='plan_tree' select * from t where a in ('aa', 'bb', 'cc', 'dd', 'ee')").Rows()
		require.True(t, strings.Contains(rows[1][0].(string), "IndexRangeScan"))
		require.True(t, strings.Contains(rows[1][3].(string), "range:[\"aa\",\"aa\"], [\"bb\",\"bb\"], [\"cc\",\"cc\"], [\"dd\",\"dd\"], [\"ee\",\"ee\"]"))
		rows = tk.MustQuery("explain format='plan_tree' select * from t where a in ('aaaaaaaaaa', 'bbbbbbbbbb', 'cccccccccc', 'dddddddddd', 'eeeeeeeeee')").Rows()
		// 1330 is not enough for ["aaaaaaaaaa","aaaaaaaaaa"], ["bbbbbbbbbb","bbbbbbbbbb"], ["cccccccccc","cccccccccc"], ["dddddddddd","dddddddddd"], ["eeeeeeeeee","eeeeeeeeee"].
		// So it falls back to table full scan.
		require.True(t, strings.Contains(rows[2][0].(string), "TableFullScan"))
		tk.MustQuery("show warnings").Check(testkit.Rows("Warning 1105 Memory capacity of 1330 bytes for 'tidb_opt_range_max_size' exceeded when building ranges. Less accurate ranges such as full range are chosen"))

		// Test rebuilding ranges for the cached plan doesn't have memory limit.
		tk.MustExec("prepare stmt1 from 'select * from t where a in (?, ?, ?, ?, ?)'")
		tk.MustExec("set @a='aa', @b='bb', @c='cc', @d='dd', @e='ee'")
		tk.MustExec("execute stmt1 using @a, @b, @c, @d, @e")
		tk.MustQuery("show warnings").Check(testkit.Rows()) // Range fallback doesn't happen and the plan can be put into cache.
		tk.MustExec("set @a='aaaaaaaaaa', @b='bbbbbbbbbb', @c='cccccccccc', @d='dddddddddd', @e='eeeeeeeeee'")
		tk.MustExec("execute stmt1 using @a, @b, @c, @d, @e")
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
		tk.MustExec("execute stmt1 using @a, @b, @c, @d, @e")
		tkProcess := tk.Session().ShowProcess()
		ps := []*sessmgr.ProcessInfo{tkProcess}
		tk.Session().SetSessionManager(&testkit.MockSessionManager{PS: ps})
		rows = tk.MustQuery(fmt.Sprintf("explain for connection %d", tkProcess.ID)).Rows()
		// We don't limit range mem usage when rebuilding ranges for the cached plan.
		// So ["aaaaaaaaaa","aaaaaaaaaa"], ["bbbbbbbbbb","bbbbbbbbbb"], ["cccccccccc","cccccccccc"], ["dddddddddd","dddddddddd"], ["eeeeeeeeee","eeeeeeeeee"] can still be built even if its mem usage exceeds 1330.
		require.True(t, strings.Contains(rows[1][0].(string), "IndexRangeScan"))
		require.True(t, strings.Contains(rows[1][4].(string), "range:[\"aaaaaaaaaa\",\"aaaaaaaaaa\"], [\"bbbbbbbbbb\",\"bbbbbbbbbb\"], [\"cccccccccc\",\"cccccccccc\"], [\"dddddddddd\",\"dddddddddd\"], [\"eeeeeeeeee\",\"eeeeeeeeee\"]"))

		// Test the plan with range fallback would not be put into cache.
		tk.MustExec("prepare stmt2 from 'select * from t where a in (?, ?, ?, ?, ?) and b in (?, ?, ?, ?, ?)'")
		tk.MustExec("set @a='aa', @b='bb', @c='cc', @d='dd', @e='ee', @f='ff', @g='gg', @h='hh', @i='ii', @j='jj'")
		tk.MustExec("execute stmt2 using @a, @b, @c, @d, @e, @f, @g, @h, @i, @j")
		tk.MustQuery("show warnings").Sort().Check(testkit.Rows("Warning 1105 Memory capacity of 1330 bytes for 'tidb_opt_range_max_size' exceeded when building ranges. Less accurate ranges such as full range are chosen",
			"Warning 1105 skip prepared plan-cache: in-list is too long"))
		tk.MustExec("execute stmt2 using @a, @b, @c, @d, @e, @f, @g, @h, @i, @j")
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	})
}

func TestRangeCountThreshold(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t_range_count")
		tk.MustExec("create table t_range_count (a int, b int, c int, index idx(a, b, c))")
		tk.MustExec("insert into t_range_count values (10,40,70), (20,50,75), (30,60,80), (10,99,70)")
		tk.MustExec("set @@tidb_opt_range_max_size=0")
		tk.MustQuery("select @@tidb_opt_range_max_count").Check(testkit.Rows("1000"))
		query := "select /*+ use_index(t_range_count, idx) */ * from t_range_count where a in (10,20,30) and b in (40,50,60) and c between 70 and 80"
		tk.MustExec("set @@tidb_opt_range_max_count=0")
		unlimitedPlan := tk.MustQuery("explain format='plan_tree' " + query).Rows()
		require.Contains(t, fmt.Sprint(unlimitedPlan), "range:[10 40 70,10 40 80]")
		require.Contains(t, fmt.Sprint(unlimitedPlan), "[30 60 70,30 60 80]")

		// The threshold only affects candidate comparison; all nine ranges can still be built.
		tk.MustExec("set @@tidb_opt_range_max_count=4")
		tk.MustQuery("explain format='plan_tree' " + query).Check(unlimitedPlan)
		tk.MustQuery("show warnings").Check(testkit.Rows())
		tk.MustQuery(query + " order by a").Check(testkit.Rows("10 40 70", "20 50 75", "30 60 80"))
		singleIN := "select /*+ use_index(t_range_count, idx) */ * from t_range_count where a in (10,20,30,40,50,60)"
		plan := fmt.Sprint(tk.MustQuery("explain format='plan_tree' " + singleIN).Rows())
		require.Contains(t, plan, "IndexRangeScan")
		require.Contains(t, plan, "[60,60]")
		tk.MustQuery("show warnings").Check(testkit.Rows())

		tk.MustExec("drop table if exists t_range_count_pk")
		tk.MustExec("create table t_range_count_pk (a int, b int, primary key(a,b) clustered)")
		plan = fmt.Sprint(tk.MustQuery("explain format='plan_tree' select * from t_range_count_pk where a in (10,20,30,40,50,60)").Rows())
		require.Contains(t, plan, "TableRangeScan")
		require.Contains(t, plan, "[60,60]")
		tk.MustQuery("show warnings").Check(testkit.Rows())

		tk.MustQuery("select /*+ set_var(tidb_opt_range_max_count=1) */ @@tidb_opt_range_max_count").Check(testkit.Rows("1"))
		tk.MustQuery("show warnings").Check(testkit.Rows())
		tk.MustQuery("select @@tidb_opt_range_max_count").Check(testkit.Rows("4"))

		// Exceeding the threshold must not disable prepared-plan caching or range rebuilds.
		tk.MustExec("set @@tidb_enable_prepared_plan_cache=1")
		tk.MustExec("prepare stmt from 'select /*+ use_index(t_range_count, idx) */ * from t_range_count where a in (?,?,?) and b in (?,?,?) and c between ? and ? order by a,b'")
		tk.MustExec("set @a=10, @b=20, @c=30, @d=40, @e=50, @f=60, @g=70, @h=80")
		for i := range 2 {
			tk.MustQuery("execute stmt using @a,@b,@c,@d,@e,@f,@g,@h").Check(testkit.Rows("10 40 70", "20 50 75", "30 60 80"))
			require.Empty(t, tk.Session().GetSessionVars().StmtCtx.GetWarnings())
			tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows(strconv.Itoa(i)))
		}
		tk.MustExec("set @c=70, @e=99")
		tk.MustQuery("execute stmt using @a,@b,@c,@d,@e,@f,@g,@h").Check(testkit.Rows("10 40 70", "10 99 70"))
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
		tk.MustExec("deallocate prepare stmt")
	})
}

func TestCorColRangeWithRangeMaxSize(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t1, t2, t3")
		tk.MustExec("create table t1(a int)")
		tk.MustExec("create table t2 (a int, b int, c int, index idx_a_b(a, b))")
		tk.MustExec("create table t3(a int primary key)")
		tk.MustExec("insert into t1 values (2), (4), (6)")
		tk.MustExec("insert into t2 (a, b) values (1, 2), (3, 2), (5, 2)")
		tk.MustExec("insert into t3 values (2), (4)")
		tk.MustExec("insert into mysql.opt_rule_blacklist value(\"decorrelate\")")
		tk.MustExec("admin reload opt_rule_blacklist")
		defer func() {
			tk.MustExec("delete from mysql.opt_rule_blacklist where name = \"decorrelate\"")
			tk.MustExec("admin reload opt_rule_blacklist")
		}()

		// Correlated column in index range.
		tk.MustExec("set @@tidb_opt_range_max_size=1000")
		rows := tk.MustQuery("explain format='plan_tree' select * from t1 where exists (select * from t2 where t2.a in (1, 3, 5) and b >= 2 and t2.b = t1.a)").Rows()
		// 1000 is not enough for [1 2,1 +inf], [3 2,3 +inf], [5 2,5 +inf]. So b >= 2 is not used to build ranges.
		require.True(t, strings.Contains(rows[4][0].(string), "Selection"))
		require.True(t, strings.Contains(rows[4][3].(string), "ge(test.t2.b, 2)"))
		// 1000 is not enough for [1 ?,1 ?], [3 ?,3 ?], [5 ?,5 ?] but we don't restrict range mem usage when appending col = cor_col
		// conditions to access conditions in SplitCorColAccessCondFromFilters.
		require.True(t, strings.Contains(rows[5][0].(string), "IndexRangeScan"))
		require.True(t, strings.Contains(rows[5][3].(string), "range: decided by [in(test.t2.a, 1, 3, 5) eq(test.t2.b, test.t1.a)]"))
		tk.MustQuery("show warnings").Check(testkit.Rows("Warning 1105 Memory capacity of 1000 bytes for 'tidb_opt_range_max_size' exceeded when building ranges. Less accurate ranges such as full range are chosen"))
		// We need to rebuild index ranges each time the value of correlated column test.t1.a changes. We don't restrict range
		// mem usage when rebuilding index ranges, otherwise range fallback would happen when rebuilding index ranges, causing
		// to wrong query results.
		tk.MustQuery("select * from t1 where exists (select * from t2 where t2.a in (1, 3, 5) and b >= 2 and t2.b = t1.a)").Check(testkit.Rows("2"))

		// Correlated column in table range.
		tk.MustExec("set @@tidb_opt_range_max_size=1")
		rows = tk.MustQuery("explain format='plan_tree' select * from t1 where exists (select * from t3 where t3.a = t1.a)").Rows()
		// 1 is not enough for [?,?] but we don't restrict range mem usage when adding col = cor_col to access conditions.
		require.True(t, strings.Contains(rows[4][0].(string), "TableRangeScan"))
		require.True(t, strings.Contains(rows[4][3].(string), "range: decided by [eq(test.t3.a, test.t1.a)]"))
		tk.MustQuery("show warnings").Check(testkit.Rows())
		// We need to rebuild table ranges each time the value of correlated column test.t1.a changes. We don't restrict range
		// mem usage when rebuilding table ranges, otherwise range fallback would happen when rebuilding table ranges, causing
		// to wrong query results.
		tk.MustQuery("select * from t1 where exists (select * from t3 where t3.a = t1.a)").Check(testkit.Rows("2", "4"))
	})
}

// TestCorColRangePredicateAccess verifies that range predicates (LT/GT/LE/GE)
// with correlated columns are used as index access conditions, not just
// post-scan Selection filters.
func TestCorColRangePredicateAccess(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t1")
		tk.MustExec("create table t1 (a int primary key, b int, index ib(b))")
		tk.MustExec("insert into t1 values (1,1),(2,2),(3,3),(4,4),(5,5)")
		tk.MustExec("insert into mysql.opt_rule_blacklist value(\"decorrelate\")")
		tk.MustExec("admin reload opt_rule_blacklist")
		defer func() {
			tk.MustExec("delete from mysql.opt_rule_blacklist where name = \"decorrelate\"")
			tk.MustExec("admin reload opt_rule_blacklist")
		}()

		// LT with correlated column on PK (appended to secondary index ib(b)).
		// The index is effectively (b, a) on a clustered table, so t1b.a < t1a.a
		// should appear as an access condition in "decided by".
		rows := tk.MustQuery("explain format='plan_tree' select * from t1 t1a where exists " +
			"(select /*+ NO_DECORRELATE() */ 1 from t1 t1b where t1b.b = t1a.b and t1b.a < t1a.a)").Rows()
		foundRangeAccess := false
		for _, row := range rows {
			info := fmt.Sprintf("%v", row[3])
			if strings.Contains(info, "decided by") && strings.Contains(info, "lt(test.t1.a, test.t1.a)") {
				foundRangeAccess = true
				break
			}
		}
		require.True(t, foundRangeAccess, caller+": LT correlated predicate should be in index access conditions")

		// Correctness: rows where exists another row with same b but smaller a.
		// (1,1) -> no row with b=1 and a<1 -> excluded
		// (2,2) -> no row with b=2 and a<2 -> excluded
		// ...all excluded since each (a,b) pair has a=b and is unique.
		tk.MustQuery("select * from t1 t1a where exists " +
			"(select /*+ NO_DECORRELATE() */ 1 from t1 t1b where t1b.b = t1a.b and t1b.a < t1a.a)").
			Check(testkit.Rows())

		// Insert duplicate b values so the EXISTS matches.
		tk.MustExec("insert into t1 values (10,1),(20,2)")
		// (1,1) -> exists (10,1) with b=1, a=10 > 1? No, need a < 1. -> excluded
		// But (10,1) -> exists (1,1) with b=1, a=1 < 10 -> included
		// (20,2) -> exists (2,2) with b=2, a=2 < 20 -> included
		tk.MustQuery("select * from t1 t1a where exists " +
			"(select /*+ NO_DECORRELATE() */ 1 from t1 t1b where t1b.b = t1a.b and t1b.a < t1a.a) order by t1a.a").
			Check(testkit.Rows("10 1", "20 2"))

		// GT with correlated column.
		rows = tk.MustQuery("explain format='plan_tree' select * from t1 t1a where exists " +
			"(select /*+ NO_DECORRELATE() */ 1 from t1 t1b where t1b.b = t1a.b and t1b.a > t1a.a)").Rows()
		foundRangeAccess = false
		for _, row := range rows {
			info := fmt.Sprintf("%v", row[3])
			if strings.Contains(info, "decided by") && strings.Contains(info, "gt(test.t1.a, test.t1.a)") {
				foundRangeAccess = true
				break
			}
		}
		require.True(t, foundRangeAccess, caller+": GT correlated predicate should be in index access conditions")

		// Correctness for GT.
		// (1,1) -> exists (10,1) with b=1, a=10 > 1 -> included
		// (2,2) -> exists (20,2) with b=2, a=20 > 2 -> included
		// (10,1) -> need b=1 and a>10, only (1,1) has b=1 but a=1 < 10 -> excluded
		// (20,2) -> need b=2 and a>20, only (2,2) has b=2 but a=2 < 20 -> excluded
		tk.MustQuery("select * from t1 t1a where exists " +
			"(select /*+ NO_DECORRELATE() */ 1 from t1 t1b where t1b.b = t1a.b and t1b.a > t1a.a) order by t1a.a").
			Check(testkit.Rows("1 1", "2 2"))

		// LE with correlated column.
		rows = tk.MustQuery("explain format='plan_tree' select * from t1 t1a where exists " +
			"(select /*+ NO_DECORRELATE() */ 1 from t1 t1b where t1b.b = t1a.b and t1b.a <= t1a.a)").Rows()
		foundRangeAccess = false
		for _, row := range rows {
			info := fmt.Sprintf("%v", row[3])
			if strings.Contains(info, "decided by") && strings.Contains(info, "le(test.t1.a, test.t1.a)") {
				foundRangeAccess = true
				break
			}
		}
		require.True(t, foundRangeAccess, caller+": LE correlated predicate should be in index access conditions")

		// Correctness for LE.
		// (1,1) -> exists (1,1) with b=1, a=1 <= 1 -> included (self-match)
		// (2,2) -> exists (2,2) with b=2, a=2 <= 2 -> included (self-match)
		// (3,3) -> exists (3,3) with b=3, a=3 <= 3 -> included (self-match)
		// (4,4) -> exists (4,4) with b=4, a=4 <= 4 -> included (self-match)
		// (5,5) -> exists (5,5) with b=5, a=5 <= 5 -> included (self-match)
		// (10,1) -> exists (1,1) with b=1, a=1 <= 10 -> included
		// (20,2) -> exists (2,2) with b=2, a=2 <= 20 -> included
		tk.MustQuery("select * from t1 t1a where exists " +
			"(select /*+ NO_DECORRELATE() */ 1 from t1 t1b where t1b.b = t1a.b and t1b.a <= t1a.a) order by t1a.a").
			Check(testkit.Rows("1 1", "2 2", "3 3", "4 4", "5 5", "10 1", "20 2"))

		// GE with correlated column.
		rows = tk.MustQuery("explain format='plan_tree' select * from t1 t1a where exists " +
			"(select /*+ NO_DECORRELATE() */ 1 from t1 t1b where t1b.b = t1a.b and t1b.a >= t1a.a)").Rows()
		foundRangeAccess = false
		for _, row := range rows {
			info := fmt.Sprintf("%v", row[3])
			if strings.Contains(info, "decided by") && strings.Contains(info, "ge(test.t1.a, test.t1.a)") {
				foundRangeAccess = true
				break
			}
		}
		require.True(t, foundRangeAccess, caller+": GE correlated predicate should be in index access conditions")

		// Correctness for GE.
		// (1,1) -> exists (1,1) with b=1, a=1 >= 1 -> included (self-match)
		// (2,2) -> exists (2,2) with b=2, a=2 >= 2 -> included (self-match)
		// (3,3) -> exists (3,3) with b=3, a=3 >= 3 -> included (self-match)
		// (4,4) -> exists (4,4) with b=4, a=4 >= 4 -> included (self-match)
		// (5,5) -> exists (5,5) with b=5, a=5 >= 5 -> included (self-match)
		// (10,1) -> exists (10,1) with b=1, a=10 >= 10 -> included (self-match)
		// (20,2) -> exists (20,2) with b=2, a=20 >= 20 -> included (self-match)
		tk.MustQuery("select * from t1 t1a where exists " +
			"(select /*+ NO_DECORRELATE() */ 1 from t1 t1b where t1b.b = t1a.b and t1b.a >= t1a.a) order by t1a.a").
			Check(testkit.Rows("1 1", "2 2", "3 3", "4 4", "5 5", "10 1", "20 2"))

		// Reversed argument order: correlated column on the left side of
		// the comparison (t1a.a < t1b.a instead of t1b.a > t1a.a) must
		// also be recognised as an index access condition.
		rows = tk.MustQuery("explain format='plan_tree' select * from t1 t1a where exists " +
			"(select /*+ NO_DECORRELATE() */ 1 from t1 t1b where t1b.b = t1a.b and t1a.a < t1b.a)").Rows()
		foundRangeAccess = false
		for _, row := range rows {
			info := fmt.Sprintf("%v", row[3])
			if strings.Contains(info, "decided by") && strings.Contains(info, "lt(test.t1.a, test.t1.a)") {
				foundRangeAccess = true
				break
			}
		}
		require.True(t, foundRangeAccess, caller+": reversed-arg LT correlated predicate should be in index access conditions")

		// NULL outer correlated value: col > NULL is NULL (not true), so
		// the correlated range must not produce false-positive matches.
		// Use a separate table since t1.a is PK and cannot be NULL.
		tk.MustExec("drop table if exists t2")
		tk.MustExec("create table t2 (a int, b int, index ib(b))")
		tk.MustExec("insert into t2 values (1,1),(2,2),(3,3),(NULL,1)")
		// Outer row (NULL,1): inner needs b=1 and a < NULL -> no match.
		// Only (2,2) and (3,3) have inner rows with same b and smaller a... no,
		// only rows with duplicate b values can match. b=1 has (1,1) and (NULL,1).
		// (1,1) -> inner (NULL,1) has b=1, a=NULL < 1? -> NULL, no match. -> excluded
		// (NULL,1) -> inner needs b=1 and a < NULL -> NULL, no match. -> excluded
		// (2,2) -> only b=2 row is (2,2) itself, a=2 < 2 is false -> excluded
		// (3,3) -> only b=3 row is (3,3) itself, a=3 < 3 is false -> excluded
		tk.MustQuery("select * from t2 t2a where exists " +
			"(select /*+ NO_DECORRELATE() */ 1 from t2 t2b where t2b.b = t2a.b and t2b.a < t2a.a) order by t2a.a").
			Check(testkit.Rows())
		// GT: (NULL,1) -> inner needs b=1 and a > NULL -> no match.
		// (1,1) -> inner (NULL,1) b=1, a=NULL > 1? -> NULL, no match. -> excluded
		tk.MustQuery("select * from t2 t2a where exists " +
			"(select /*+ NO_DECORRELATE() */ 1 from t2 t2b where t2b.b = t2a.b and t2b.a > t2a.a) order by t2a.a").
			Check(testkit.Rows())
		// LE: (1,1) -> inner (1,1) b=1, a=1 <= 1 -> true (self). (NULL,1) -> a <= NULL -> no match.
		tk.MustQuery("select * from t2 t2a where exists " +
			"(select /*+ NO_DECORRELATE() */ 1 from t2 t2b where t2b.b = t2a.b and t2b.a <= t2a.a) order by t2a.a").
			Check(testkit.Rows("1 1", "2 2", "3 3"))
		// GE: same as LE with self-match.
		tk.MustQuery("select * from t2 t2a where exists " +
			"(select /*+ NO_DECORRELATE() */ 1 from t2 t2b where t2b.b = t2a.b and t2b.a >= t2a.a) order by t2a.a").
			Check(testkit.Rows("1 1", "2 2", "3 3"))
		tk.MustExec("drop table t2")
	})
}

// TestLateralJoinCardinality verifies the row count estimated for a LATERAL join. The derived table
// runs once per outer row and its stats already account for the correlated predicates, so the join
// produces the product of the two sides. The estimate must not be scaled down by the NDV of the
// correlated columns, which would apply their selectivity a second time.
func TestLateralJoinCardinality(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table tl_inner (k1 int not null, k2 int not null, primary key (k1, k2) clustered)")
	tk.MustExec("create table tl_outer (id int primary key, k1 int not null, key ik (k1))")
	var inner, outer strings.Builder
	for group := range 30 {
		for i := range 50 {
			if inner.Len() > 0 {
				inner.WriteString(",")
			}
			fmt.Fprintf(&inner, "(%d,%d)", group, group*1000+i)
		}
	}
	// 600 outer rows over the same 30 distinct keys, so each key drives 20 executions.
	for i := range 600 {
		if outer.Len() > 0 {
			outer.WriteString(",")
		}
		fmt.Fprintf(&outer, "(%d,%d)", i, i%30)
	}
	tk.MustExec("insert into tl_inner values " + inner.String())
	tk.MustExec("insert into tl_outer values " + outer.String())
	tk.MustExec("analyze table tl_inner all columns")
	tk.MustExec("analyze table tl_outer all columns")

	// applyRowCounts returns the estimated and actual row counts of the Apply operator.
	applyRowCounts := func(sql string) (float64, float64) {
		t.Helper()
		for _, row := range tk.MustQuery("explain analyze " + sql).Rows() {
			if !strings.Contains(fmt.Sprintf("%v", row[0]), "Apply") {
				continue
			}
			est, err := strconv.ParseFloat(fmt.Sprintf("%v", row[1]), 64)
			require.NoError(t, err)
			act, err := strconv.ParseFloat(fmt.Sprintf("%v", row[2]), 64)
			require.NoError(t, err)
			return est, act
		}
		require.FailNow(t, "no Apply in plan", sql)
		return 0, 0
	}

	// A scalar aggregate returns exactly one row per outer row.
	est, act := applyRowCounts("select o.k1, f.m from tl_outer o inner join lateral " +
		"(select /*+ NO_DECORRELATE() */ min(t2.k2) as m from tl_inner t2 where t2.k1 = o.k1) f")
	require.Equal(t, float64(600), act)
	require.Equal(t, act, est, "a lateral scalar aggregate produces one row per outer row")

	// LIMIT 3 returns three rows per outer row, since every key has more than three matches.
	est, act = applyRowCounts("select o.k1, f.k2 from tl_outer o inner join lateral " +
		"(select /*+ NO_DECORRELATE() */ t2.k2 from tl_inner t2 where t2.k1 = o.k1 " +
		"order by t2.k2 limit 3) f")
	require.Equal(t, float64(1800), act)
	require.Equal(t, act, est, "a lateral LIMIT n produces n rows per outer row")

	// An unbounded inner plan is not special either: grouping by k2 yields one row per matching
	// row of tl_inner, so the join returns every matched row.
	est, act = applyRowCounts("select o.k1, f.k2 from tl_outer o inner join lateral " +
		"(select /*+ NO_DECORRELATE() */ t2.k2, count(*) c from tl_inner t2 " +
		"where t2.k1 = o.k1 group by t2.k2) f")
	require.Equal(t, float64(30000), act)
	require.Equal(t, act, est, "a lateral GROUP BY produces one row per group per outer row")
}

// TestApplyCacheEnabledByOuterRowCount checks that the Apply cache is enabled from how often the
// correlated values repeat across outer rows, which is what decides whether a lookup can hit. A
// LATERAL join may emit several rows per outer row, and those extra rows must not be mistaken for
// extra chances to hit the cache.
func TestApplyCacheEnabledByOuterRowCount(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table tac_inner (k1 int not null, k2 int not null, primary key (k1, k2) clustered)")
	tk.MustExec("create table tac_uniq (id int primary key, k1 int not null)")
	tk.MustExec("create table tac_rep (id int primary key, k1 int not null)")
	var inner, uniq, rep strings.Builder
	for key := range 50 {
		for i := range 40 {
			if inner.Len() > 0 {
				inner.WriteString(",")
			}
			fmt.Fprintf(&inner, "(%d,%d)", key, key*1000+i)
		}
	}
	// One outer row per key, so no lookup can ever hit.
	for i := range 50 {
		if uniq.Len() > 0 {
			uniq.WriteString(",")
		}
		fmt.Fprintf(&uniq, "(%d,%d)", i, i)
	}
	// Ten outer rows per key, so nine lookups in ten can hit.
	for i := range 500 {
		if rep.Len() > 0 {
			rep.WriteString(",")
		}
		fmt.Fprintf(&rep, "(%d,%d)", i, i%50)
	}
	tk.MustExec("insert into tac_inner values " + inner.String())
	tk.MustExec("insert into tac_uniq values " + uniq.String())
	tk.MustExec("insert into tac_rep values " + rep.String())
	for _, table := range []string{"tac_inner", "tac_uniq", "tac_rep"} {
		tk.MustExec("analyze table " + table + " all columns")
	}
	// Keep the subquery correlated so that it is executed as an Apply.
	tk.MustExec(`insert into mysql.opt_rule_blacklist value("decorrelate")`)
	tk.MustExec("admin reload opt_rule_blacklist")
	defer func() {
		tk.MustExec(`delete from mysql.opt_rule_blacklist where name = "decorrelate"`)
		tk.MustExec("admin reload opt_rule_blacklist")
	}()

	// applyCacheInfo returns the execution info of the Apply operator.
	applyCacheInfo := func(sql string) string {
		t.Helper()
		for _, row := range tk.MustQuery("explain analyze " + sql).Rows() {
			if strings.Contains(fmt.Sprintf("%v", row[0]), "Apply") {
				return fmt.Sprintf("%v", row[5])
			}
		}
		require.FailNow(t, "no Apply in plan", sql)
		return ""
	}

	// The lateral derived table returns 40 rows per outer row either way, so the row count of
	// the Apply cannot be what the decision is taken from.
	lateral := "inner join lateral (select t2.k2 from tac_inner t2 where t2.k1 = o.k1) f"
	info := applyCacheInfo("select o.k1, f.k2 from tac_uniq o " + lateral)
	require.Contains(t, info, "cache:OFF", "every outer row has its own key, so the cache cannot hit")

	info = applyCacheInfo("select o.k1, f.k2 from tac_rep o " + lateral)
	require.Contains(t, info, "cache:ON", "each key repeats over ten outer rows")

	// A key that is unique in its own table still repeats once an upstream join duplicates it,
	// so what matters is the rows reaching the Apply, not the uniqueness of the column.
	tk.MustExec("create table tac_fan (id int primary key, k1 int not null, key ik (k1))")
	var fan strings.Builder
	for i := range 500 {
		if fan.Len() > 0 {
			fan.WriteString(",")
		}
		fmt.Fprintf(&fan, "(%d,%d)", i, i%50)
	}
	tk.MustExec("insert into tac_fan values " + fan.String())
	tk.MustExec("analyze table tac_fan all columns")
	// tac_uniq.k1 is a primary key, but joining it to tac_fan repeats every value ten times.
	info = applyCacheInfo("select o.k1, f.k2 from tac_uniq o join tac_fan on tac_fan.k1 = o.k1 " + lateral)
	require.Contains(t, info, "cache:ON", "a unique key duplicated by a join can still hit the cache")
}

// TestCorColEqProvidesIndexOrder verifies that an `index_col = correlated_col` access condition
// pins that column to a single value per execution, so the index columns after it can satisfy an
// ORDER BY. The inner subquery of the correlated scalar aggregate should then read one row with a
// Limit over an ordered scan instead of sorting the whole range with a TopN.
func TestCorColEqProvidesIndexOrder(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists tc")
	tk.MustExec(`create table tc (
		k1 bigint unsigned not null,
		k2 bigint unsigned not null,
		v int not null,
		primary key (k1, k2) clustered,
		key ik (k1, v, k2))`)
	tk.MustExec("insert into tc values (1,10,1),(1,20,1),(2,30,1),(2,40,0),(3,50,0)")

	// explainOf returns the operator name, task and operator info of each explain row.
	explainOf := func(sql string) []string {
		rows := tk.MustQuery("explain format='plan_tree' " + sql).Rows()
		infos := make([]string, 0, len(rows))
		for _, row := range rows {
			infos = append(infos, fmt.Sprintf("%v %v %v", row[0], row[1], row[3]))
		}
		return infos
	}
	// hasOperator reports whether any explain row matches all the given substrings.
	hasOperator := func(infos []string, substrs ...string) bool {
		for _, row := range infos {
			matched := true
			for _, substr := range substrs {
				if !strings.Contains(row, substr) {
					matched = false
					break
				}
			}
			if matched {
				return true
			}
		}
		return false
	}
	// requireEarlyStopPlan asserts the subquery reads a single row from an ordered scan rather
	// than sorting the whole matched range. Keeping order is not enough on its own: an
	// aggregate over an ordered full-range scan also has no TopN, so the Limit that stops the
	// read after one row must be there too, both in the coprocessor and at the root.
	requireEarlyStopPlan := func(infos []string, scanOp string) {
		t.Helper()
		require.True(t, hasOperator(infos, scanOp, "keep order:true"),
			"%s should keep order: %v", scanOp, infos)
		require.True(t, hasOperator(infos, "Limit", "cop[tikv]", "count:1"),
			"the coprocessor read should stop after one row: %v", infos)
		require.True(t, hasOperator(infos, "Limit", "root", "count:1"),
			"the plan should keep a root Limit of one row: %v", infos)
		require.False(t, hasOperator(infos, "TopN"), "the sort should be eliminated: %v", infos)
	}

	// MIN over the clustered primary key (k1, k2). The correlated equality on k1 makes the
	// rebuilt range a single point on k1, so the scan already returns k2 in order.
	minOverPK := "select (select /*+ NO_DECORRELATE() */ min(t2.k2) from tc t2 use index (`primary`) " +
		"where t1.k1 = t2.k1) from tc t1"
	infos := explainOf(minOverPK)
	requireEarlyStopPlan(infos, "TableRangeScan")
	tk.MustQuery(minOverPK + " order by 1").Check(testkit.Rows("10", "10", "30", "30", "50"))

	// Same for a secondary index ik(k1, v, k2), where k1 is pinned by the correlated equality
	// and v by a literal equality.
	minOverIdx := "select (select /*+ NO_DECORRELATE() */ min(t2.k2) from tc t2 use index (ik) " +
		"where t1.k1 = t2.k1 and t2.v = 1) from tc t1"
	infos = explainOf(minOverIdx)
	requireEarlyStopPlan(infos, "IndexRangeScan")
	tk.MustQuery(minOverIdx + " order by 1").Check(testkit.Rows("<nil>", "10", "10", "30", "30"))

	// An explicit ORDER BY ... LIMIT inside the correlated subquery benefits the same way.
	limitOverPK := "select (select /*+ NO_DECORRELATE() */ t2.k2 from tc t2 use index (`primary`) " +
		"where t1.k1 = t2.k1 order by t2.k2 limit 1) from tc t1"
	infos = explainOf(limitOverPK)
	requireEarlyStopPlan(infos, "TableRangeScan")
	tk.MustQuery(limitOverPK + " order by 1").Check(testkit.Rows("10", "10", "30", "30", "50"))

	// A correlated *range* predicate does not pin its column to a single value, so the columns
	// after it are not ordered and the TopN must be kept.
	tk.MustExec("drop table if exists tr")
	tk.MustExec("create table tr (a int, b int, c int, d int, key idx (b, c, d))")
	tk.MustExec("insert into tr values (1,1,1,4),(2,1,2,3),(3,1,3,2),(4,2,1,1)")
	minAfterRange := "select (select /*+ NO_DECORRELATE() */ min(t2.d) from tr t2 use index (idx) " +
		"where t2.b = t1.b and t2.c < t1.c) from tr t1"
	infos = explainOf(minAfterRange)
	require.True(t, hasOperator(infos, "TopN"),
		"a correlated range predicate must not claim order on later columns: %v", infos)
	tk.MustQuery(minAfterRange + " order by 1").Check(testkit.Rows("<nil>", "<nil>", "3", "4"))
}

// TestExplainAnalyzeDMLCommit covers the issue #37373.
func TestExplainAnalyzeDMLCommit(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t (c1 int key, c2 int);")
		tk.MustExec("insert into t values (1, 1)")

		err := failpoint.Enable("github.com/pingcap/tidb/pkg/session/mockSleepBeforeTxnCommit", "return(500)")
		require.NoError(t, err)
		defer func() {
			_ = failpoint.Disable("github.com/pingcap/tidb/pkg/session/mockSleepBeforeTxnCommit")
		}()
		// The commit is paused by the failpoint, after the fix the explain statement
		// execution should proceed after the commit finishes.
		_, err = tk.Exec("explain analyze delete from t;")
		require.NoError(t, err)
		tk.MustQuery("select * from t").Check(testkit.Rows())
	})
}

func TestPlanCacheForIndexJoinRangeFallback(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec(`set @@tidb_enable_prepared_plan_cache=1`)
		tk.MustExec("set @@tidb_enable_collect_execution_info=0")
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t1, t2")
		tk.MustExec("create table t1(a int, b varchar(10), c varchar(10), index idx_a_b(a, b))")
		tk.MustExec("create table t2(d int)")
		tk.MustExec("set @@tidb_opt_range_max_size=1260")
		// 1260 is enough for [? a,? a], [? b,? b], [? c,? c] but is not enough for [? aaaaaa,? aaaaaa], [? bbbbbb,? bbbbbb], [? cccccc,? cccccc].
		rows := tk.MustQuery("explain format='plan_tree' select /*+ inl_join(t1) */ * from  t1 join t2 on t1.a = t2.d where t1.b in ('a', 'b', 'c')").Rows()
		require.True(t, strings.Contains(rows[6][3].(string), "range: decided by [eq(test.t1.a, test.t2.d) in(test.t1.b, a, b, c)]"))
		tk.MustQuery("show warnings").Check(testkit.Rows())
		rows = tk.MustQuery("explain format='plan_tree' select /*+ inl_join(t1) */ * from  t1 join t2 on t1.a = t2.d where t1.b in ('aaaaaa', 'bbbbbb', 'cccccc');").Rows()
		require.Contains(t, rows[6][3].(string), "range: decided by [eq(test.t1.a, test.t2.d)]")
		tk.MustQuery("show warnings").Check(testkit.Rows("Warning 1105 Memory capacity of 1260 bytes for 'tidb_opt_range_max_size' exceeded when building ranges. Less accurate ranges such as full range are chosen"))

		tk.MustExec("prepare stmt1 from 'select /*+ inl_join(t1) */ * from  t1 join t2 on t1.a = t2.d where t1.b in (?, ?, ?)'")
		tk.MustExec("set @a='a', @b='b', @c='c'")
		tk.MustExec("execute stmt1 using @a, @b, @c")
		tk.MustQuery("show warnings").Check(testkit.Rows())
		tk.MustExec("set @a='aaaaaa', @b='bbbbbb', @c='cccccc'")
		tk.MustExec("execute stmt1 using @a, @b, @c")
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
		tk.MustExec("execute stmt1 using @a, @b, @c")
		tkProcess := tk.Session().ShowProcess()
		ps := []*sessmgr.ProcessInfo{tkProcess}
		tk.Session().SetSessionManager(&testkit.MockSessionManager{PS: ps})
		rows = tk.MustQuery(fmt.Sprintf("explain for connection %d", tkProcess.ID)).Rows()
		// We don't limit range mem usage when rebuilding index join ranges for the cached plan. So [? aaaaaa,? aaaaaa], [? bbbbbb,? bbbbbb], [? cccccc,? cccccc] can be built.
		require.Contains(t, rows[6][4].(string), "range: decided by [eq(test.t1.a, test.t2.d) in(test.t1.b, aaaaaa, bbbbbb, cccccc)]")

		// Test the plan with range fallback would not be put into cache.
		tk.MustExec("prepare stmt2 from 'select /*+ inl_join(t1) */ * from  t1 join t2 on t1.a = t2.d where t1.b in (?, ?, ?, ?, ?)'")
		tk.MustExec("set @a='a', @b='b', @c='c', @d='d', @e='e'")
		tk.MustExec("execute stmt2 using @a, @b, @c, @d, @e")
		tk.MustQuery("show warnings").Sort().Check(testkit.Rows("Warning 1105 Memory capacity of 1260 bytes for 'tidb_opt_range_max_size' exceeded when building ranges. Less accurate ranges such as full range are chosen",
			"Warning 1105 skip prepared plan-cache: in-list is too long"))
		tk.MustExec("execute stmt2 using @a, @b, @c, @d, @e")
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	})
}

func TestIsIPv4ToTiFlash(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t(v4 varchar(100), v6 varchar(100))")
		tk.MustExec("insert into t values('123.123.123.123', 'F746:C349:48E3:22F2:81E0:0EA8:E7B6:8286')")
		tk.MustExec("insert into t values('0.0.0.0', '0000:0000:0000:0000:0000:0000:0000:0000')")
		tk.MustExec("insert into t values('127.0.0.1', '2001:0:2851:b9f0:6d:2326:9036:f37a')")

		tk.MustExec("set @@tidb_allow_mpp=1; set @@tidb_enforce_mpp=1")
		tk.MustExec("set @@tidb_isolation_read_engines = 'tiflash'")

		// Create virtual tiflash replica info.
		is := dom.InfoSchema()
		tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{
			Count:     1,
			Available: true,
		}

		rows := [][]any{
			{"TableReader", "root", "MppVersion: 3, data:ExchangeSender"},
			{"└─ExchangeSender", "mpp[tiflash]", "ExchangeType: PassThrough"},
			{"  └─Projection", "mpp[tiflash]", "is_ipv4(test.t.v4)->Column"},
			{"    └─TableFullScan", "mpp[tiflash]", "keep order:false, stats:pseudo"},
		}
		tk.MustQuery("explain format = 'plan_tree' select is_ipv4(v4) from t;").CheckAt([]int{0, 1, 3}, rows)
	})
}

func TestIsIPv6ToTiFlash(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists t")
		tk.MustExec("create table t(v4 varchar(100), v6 varchar(100))")
		tk.MustExec("insert into t values('123.123.123.123', 'F746:C349:48E3:22F2:81E0:0EA8:E7B6:8286')")
		tk.MustExec("insert into t values('0.0.0.0', '0000:0000:0000:0000:0000:0000:0000:0000')")
		tk.MustExec("insert into t values('127.0.0.1', '2001:0:2851:b9f0:6d:2326:9036:f37a')")

		tk.MustExec("set @@tidb_allow_mpp=1; set @@tidb_enforce_mpp=1")
		tk.MustExec("set @@tidb_isolation_read_engines = 'tiflash'")

		// Create virtual tiflash replica info.
		tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{
			Count:     1,
			Available: true,
		}

		rows := [][]any{
			{"TableReader", "root", "MppVersion: 3, data:ExchangeSender"},
			{"└─ExchangeSender", "mpp[tiflash]", "ExchangeType: PassThrough"},
			{"  └─Projection", "mpp[tiflash]", "is_ipv6(test.t.v6)->Column"},
			{"    └─TableFullScan", "mpp[tiflash]", "keep order:false, stats:pseudo"},
		}
		tk.MustQuery("explain format = 'plan_tree' select is_ipv6(v6) from t;").CheckAt([]int{0, 1, 3}, rows)
	})
}

// https://github.com/pingcap/tidb/issues/41355
// The "virtual generated column" push down is not supported now.
// This test covers: TopN, Projection, Selection.
func TestVirtualExprPushDown(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test;")
		tk.MustExec("drop table if exists t;")
		tk.MustExec("CREATE TABLE t (c1 int DEFAULT 0, c2 int GENERATED ALWAYS AS (abs(c1)) VIRTUAL);")
		tk.MustExec("insert into t(c1) values(1), (-1), (2), (-2), (99), (-99);")
		tk.MustExec("set @@tidb_isolation_read_engines = 'tikv'")
		tk.MustExec("set @@session.tidb_allow_tiflash_cop=ON")

		// TopN to tikv.
		rows := [][]any{
			{"TopN", "root", "test.t.c2, offset:0, count:2"},
			{"└─TableReader", "root", "data:TableFullScan"},
			{"  └─TableFullScan", "cop[tikv]", "keep order:false, stats:pseudo"},
		}
		tk.MustQuery("explain format='plan_tree' select * from t order by c2 limit 2;").CheckAt([]int{0, 1, 3}, rows)

		// Projection to tikv.
		rows = [][]any{
			{"Projection", "root", "plus(test.t.c1, test.t.c2)->Column"},
			{"└─TableReader", "root", "data:TableFullScan"},
			{"  └─TableFullScan", "cop[tikv]", "keep order:false, stats:pseudo"},
		}
		tk.MustExec("set session tidb_opt_projection_push_down='ON';")
		tk.MustQuery("explain format = 'plan_tree' select c1 + c2 from t;").CheckAt([]int{0, 1, 3}, rows)
		tk.MustExec("set session tidb_opt_projection_push_down='OFF';")

		// Selection to tikv.
		rows = [][]any{
			{"Selection", "root", "gt(test.t.c2, 1)"},
			{"└─TableReader", "root", "data:TableFullScan"},
			{"  └─TableFullScan", "cop[tikv]", "keep order:false, stats:pseudo"},
		}
		tk.MustQuery("explain format = 'plan_tree' select * from t where c2 > 1;").CheckAt([]int{0, 1, 3}, rows)

		tk.MustExec("drop table if exists t_force_idx;")
		tk.MustExec(`create table t_force_idx (
			i bigint,
			g bigint generated always as (i + 1) virtual,
			key idx_g (g),
			key idx_exp_i ((i + 1))
		)`)
		tk.MustExec("insert into t_force_idx (i) values (1);")
		plan := tk.MustQuery("explain format='brief' select g from t_force_idx force index (idx_exp_i) where (i + 1) >= 1 order by g limit 1;").Rows()
		require.NotEmpty(t, plan)
		tk.MustQuery("select g from t_force_idx force index (idx_exp_i) where (i + 1) >= 1 order by g limit 1;").Check(testkit.Rows("2"))

		tk.MustExec("drop table if exists t_bug")
		tk.MustExec(`create table t_bug (
			id bigint primary key auto_increment,
			s varchar(20),
			g varchar(20) generated always as (lower(s)) virtual,
			key(g),
			key idx_exp_lower ((lower(s)))
		)`)
		tk.MustExec("insert into t_bug(s) values ('B'),('a')")
		// `g` and the hidden column behind idx_exp_lower both evaluate lower(s), so the index
		// order already satisfies ORDER BY g and the limit is pushed to the build side. This is
		// the same plan the equivalent index on `g` gets just below.
		tk.MustQuery("explain format='plan_tree' select /* issue:67981 */ * from t_bug force index (idx_exp_lower) where lower(s) >= 'a' order by g limit 1;").Check(testkit.Rows(
			"Projection root  test.t_bug.id, test.t_bug.s, test.t_bug.g",
			"└─IndexLookUp root  limit embedded(offset:0, count:1)",
			"  ├─Limit(Build) cop[tikv]  offset:0, count:1",
			"  │ └─IndexRangeScan cop[tikv] table:t_bug, index:idx_exp_lower(lower(`s`)) range:[\"a\",+inf], keep order:true, stats:pseudo",
			"  └─TableRowIDScan(Probe) cop[tikv] table:t_bug keep order:false, stats:pseudo"))
		tk.MustQuery("select /* issue:67981 */ * from t_bug force index (idx_exp_lower) where lower(s) >= 'a' order by g limit 1;").Check(testkit.Rows("2 a a"))
		tk.MustQuery("explain format='plan_tree' select /* issue:67981 */ * from t_bug force index (g) where lower(s) >= 'a' order by g limit 1;").Check(testkit.Rows(
			"Projection root  test.t_bug.id, test.t_bug.s, test.t_bug.g",
			"└─IndexLookUp root  limit embedded(offset:0, count:1)",
			"  ├─Limit(Build) cop[tikv]  offset:0, count:1",
			"  │ └─IndexRangeScan cop[tikv] table:t_bug, index:g(g) range:[\"a\",+inf], keep order:true, stats:pseudo",
			"  └─TableRowIDScan(Probe) cop[tikv] table:t_bug keep order:false, stats:pseudo"))
		tk.MustQuery("select /* issue:67981 */ * from t_bug force index (g) where lower(s) >= 'a' order by g limit 1;").Check(testkit.Rows("2 a a"))

		tk.MustExec("set @@tidb_allow_mpp=1; set @@tidb_enforce_mpp=1")
		tk.MustExec("set @@tidb_isolation_read_engines = 'tiflash'")
		is := dom.InfoSchema()
		tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{
			Count:     1,
			Available: true,
		}

		// TopN to tiflash.
		rows = [][]any{
			{"TopN", "root", "test.t.c2, offset:0, count:2"},
			{"└─TableReader", "root", "data:TableFullScan"},
			{"  └─TableFullScan", "cop[tiflash]", "keep order:false, stats:pseudo"},
		}
		tk.MustQuery("explain format='plan_tree' select * from t order by c2 limit 2;").CheckAt([]int{0, 1, 3}, rows)

		// Projection to tiflash.
		rows = [][]any{
			{"Projection", "root", "plus(test.t.c1, test.t.c2)->Column"},
			{"└─TableReader", "root", "data:TableFullScan"},
			{"  └─TableFullScan", "cop[tiflash]", "keep order:false, stats:pseudo"},
		}
		tk.MustExec("set session tidb_opt_projection_push_down='ON';")
		tk.MustQuery("explain format = 'plan_tree' select c1 + c2 from t;").CheckAt([]int{0, 1, 3}, rows)
		tk.MustExec("set session tidb_opt_projection_push_down='OFF';")

		// Selection to tiflash.
		rows = [][]any{
			{"Selection", "root", "gt(test.t.c2, 1)"},
			{"└─TableReader", "root", "data:TableFullScan"},
			{"  └─TableFullScan", "cop[tiflash]", "keep order:false, stats:pseudo"},
		}
		tk.MustQuery("explain format = 'plan_tree' select * from t where c2 > 1;").CheckAt([]int{0, 1, 3}, rows)
	})
}

func TestWindowRangeFramePushDownTiflash(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists test.first_range;")
		tk.MustExec("create table test.first_range(p int not null, o int not null, v int not null, o_datetime datetime not null, o_time time not null);")
		tk.MustExec("insert into test.first_range (p, o, v, o_datetime, o_time) values (0, 0, 0, '2023-9-20 11:17:10', '11:17:10');")

		tk.MustExec("drop table if exists test.first_range_d64;")
		tk.MustExec("create table test.first_range_d64(p int not null, o decimal(17,1) not null, v int not null);")
		tk.MustExec("insert into test.first_range_d64 (p, o, v) values (0, 0.1, 0), (1, 1.0, 1), (1, 2.1, 2), (1, 4.1, 4), (1, 8.1, 8), (2, 0.0, 0), (2, 3.1, 3), (2, 10.0, 10), (2, 13.1, 13), (2, 15.1, 15), (3, 1.1, 1), (3, 2.9, 3), (3, 5.1, 5), (3, 9.1, 9), (3, 15.0, 15), (3, 20.1, 20), (3, 31.1, 31);")

		tk.MustExec("set @@tidb_allow_mpp=1; set @@tidb_enforce_mpp=1")
		tk.MustExec("set @@tidb_isolation_read_engines = 'tiflash'")

		// Create virtual tiflash replica info.
		testkit.SetTiFlashReplica(t, dom, "test", "first_range")
		testkit.SetTiFlashReplica(t, dom, "test", "first_range_d64")

		tk.MustExec(`set @@tidb_max_tiflash_threads=20`)

		tk.MustQuery("explain format = 'plan_tree' select *, first_value(v) over (partition by p order by o range between 3 preceding and 0 following) as a from test.first_range;").Check(testkit.Rows(
			"TableReader root  MppVersion: 3, data:ExchangeSender",
			"└─ExchangeSender mpp[tiflash]  ExchangeType: PassThrough",
			"  └─Window mpp[tiflash]  first_value(test.first_range.v)->Column over(partition by test.first_range.p order by test.first_range.o range between 3 preceding and 0 following), stream_count: 20",
			"    └─Sort mpp[tiflash]  test.first_range.p, test.first_range.o, stream_count: 20",
			"      └─ExchangeReceiver mpp[tiflash]  stream_count: 20",
			"        └─ExchangeSender mpp[tiflash]  ExchangeType: HashPartition, Compression: FAST, Hash Cols: [name: test.first_range.p, collate: binary], stream_count: 20",
			"          └─TableFullScan mpp[tiflash] table:first_range keep order:false, stats:pseudo"))

		tk.MustQuery("explain format = 'plan_tree' select *, first_value(v) over (partition by p order by o range between 3 preceding and 2.9E0 following) as a from test.first_range;").Check(testkit.Rows(
			"TableReader root  MppVersion: 3, data:ExchangeSender",
			"└─ExchangeSender mpp[tiflash]  ExchangeType: PassThrough",
			"  └─Window mpp[tiflash]  first_value(test.first_range.v)->Column over(partition by test.first_range.p order by test.first_range.o range between 3 preceding and 2.9 following), stream_count: 20",
			"    └─Sort mpp[tiflash]  test.first_range.p, test.first_range.o, stream_count: 20",
			"      └─ExchangeReceiver mpp[tiflash]  stream_count: 20",
			"        └─ExchangeSender mpp[tiflash]  ExchangeType: HashPartition, Compression: FAST, Hash Cols: [name: test.first_range.p, collate: binary], stream_count: 20",
			"          └─TableFullScan mpp[tiflash] table:first_range keep order:false, stats:pseudo"))

		tk.MustQuery("explain format = 'plan_tree' select *, first_value(v) over (partition by p order by o range between 2.3 preceding and 0 following) as a from test.first_range_d64;").Check(testkit.Rows(
			"TableReader root  MppVersion: 3, data:ExchangeSender",
			"└─ExchangeSender mpp[tiflash]  ExchangeType: PassThrough",
			"  └─Window mpp[tiflash]  first_value(test.first_range_d64.v)->Column over(partition by test.first_range_d64.p order by test.first_range_d64.o range between 2.3 preceding and 0 following), stream_count: 20",
			"    └─Sort mpp[tiflash]  test.first_range_d64.p, test.first_range_d64.o, stream_count: 20",
			"      └─ExchangeReceiver mpp[tiflash]  stream_count: 20",
			"        └─ExchangeSender mpp[tiflash]  ExchangeType: HashPartition, Compression: FAST, Hash Cols: [name: test.first_range_d64.p, collate: binary], stream_count: 20",
			"          └─TableFullScan mpp[tiflash] table:first_range_d64 keep order:false, stats:pseudo"))

		tk.MustQuery("explain format = 'plan_tree' select *, first_value(v) over (partition by p order by o_datetime range between interval 1 day preceding and interval 1 day following) as a from test.first_range;").Check(testkit.Rows(
			"TableReader root  MppVersion: 3, data:ExchangeSender",
			"└─ExchangeSender mpp[tiflash]  ExchangeType: PassThrough",
			"  └─Window mpp[tiflash]  first_value(test.first_range.v)->Column over(partition by test.first_range.p order by test.first_range.o_datetime range between interval 1 \"DAY\" preceding and interval 1 \"DAY\" following), stream_count: 20",
			"    └─Sort mpp[tiflash]  test.first_range.p, test.first_range.o_datetime, stream_count: 20",
			"      └─ExchangeReceiver mpp[tiflash]  stream_count: 20",
			"        └─ExchangeSender mpp[tiflash]  ExchangeType: HashPartition, Compression: FAST, Hash Cols: [name: test.first_range.p, collate: binary], stream_count: 20",
			"          └─TableFullScan mpp[tiflash] table:first_range keep order:false, stats:pseudo"))

		tk.MustQuery("explain format = 'plan_tree' select *, first_value(v) over (partition by p order by o_time range between interval 1 day preceding and interval 1 day following) as a from test.first_range;").Check(testkit.Rows(
			"Shuffle root  execution info: concurrency:5, data sources:[TableReader]",
			"└─Window root  first_value(test.first_range.v)->Column over(partition by test.first_range.p order by test.first_range.o_time range between interval 1 \"DAY\" preceding and interval 1 \"DAY\" following)",
			"  └─Sort root  test.first_range.p, test.first_range.o_time",
			"    └─ShuffleReceiver root  ",
			"      └─TableReader root  MppVersion: 3, data:ExchangeSender",
			"        └─ExchangeSender mpp[tiflash]  ExchangeType: PassThrough",
			"          └─TableFullScan mpp[tiflash] table:first_range keep order:false, stats:pseudo"))
	})
}

// https://github.com/pingcap/tidb/issues/41458
func TestIssue41458(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "%"}, nil, nil, nil))

	tk.MustExec("create database special")
	tk.MustExec("use special")
	tk.MustExec(`create table t (a int, b int, c int, index ia(a));`)
	tk.MustExec("select  * from t t1 join t t2 on t1.b = t2.b join t t3 on t2.b=t3.b join t t4 on t3.b=t4.b where t3.a=1 and t2.a=2;")
	rawRows := tk.MustQuery("select plan from information_schema.statements_summary where SCHEMA_NAME = 'special' and STMT_TYPE = 'Select' and QUERY_SAMPLE_TEXT like 'select  * from t t1 join t t2%';").Sort().Rows()
	require.Len(t, rawRows, 1)
	plan := rawRows[0][0].(string)
	rows := strings.Split(plan, "\n")
	rows = rows[1:]
	expectedRes := []string{
		"Projection",
		"└─HashJoin",
		"  ├─HashJoin",
		"  │ ├─HashJoin",
		"  │ │ ├─IndexLookUp",
		"  │ │ │ ├─IndexRangeScan",
		"  │ │ │ └─Selection",
		"  │ │ │   └─TableRowIDScan",
		"  │ │ └─IndexLookUp",
		"  │ │   ├─IndexRangeScan",
		"  │ │   └─Selection",
		"  │ │     └─TableRowIDScan",
		"  │ └─TableReader",
		"  │   └─Selection",
		"  │     └─TableFullScan",
		"  └─TableReader",
		"    └─Selection",
		"      └─TableFullScan",
	}
	for i, row := range rows {
		fields := strings.Split(row, "\t")
		fields = strings.Split(fields[1], "_")
		op := fields[0]
		require.Equalf(t, expectedRes[i], op, fmt.Sprintf("Mismatch at index %d.", i))
	}
}

func TestIssue48257(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		h := dom.StatsHandle()
		oriLease := h.Lease()
		h.SetLeaseForTest(1)
		defer func() {
			h.SetLeaseForTest(oriLease)
		}()
		tk.MustExec("use test")

		// 1. test sync load
		tk.MustExec("create table t(a int)")
		testutil.HandleNextDDLEventWithTxn(h)
		tk.MustExec("insert into t value(1)")
		tk.MustExec("flush stats_delta *.*")
		require.NoError(t, h.Cache().Update(context.Background(), dom.InfoSchema()))
		tk.MustExec("analyze table t all columns")
		tk.MustQuery("explain format = brief select * from t").Check(testkit.Rows(
			"TableReader 1.00 root  data:TableFullScan",
			"└─TableFullScan 1.00 cop[tikv] table:t keep order:false",
		))
		tk.MustExec("insert into t value(1)")
		tk.MustExec("flush stats_delta *.*")
		require.NoError(t, h.Cache().Update(context.Background(), dom.InfoSchema()))
		tk.MustQuery("explain format = brief select * from t").Check(testkit.Rows(
			"TableReader 2.00 root  data:TableFullScan",
			"└─TableFullScan 2.00 cop[tikv] table:t keep order:false",
		))
		tk.MustExec("set tidb_opt_objective='determinate'")
		tk.MustQuery("explain format = brief select * from t").Check(testkit.Rows(
			"TableReader 1.00 root  data:TableFullScan",
			"└─TableFullScan 1.00 cop[tikv] table:t keep order:false",
		))
		tk.MustExec("set tidb_opt_objective='moderate'")

		// 2. test async load
		tk.MustExec("set tidb_stats_load_sync_wait = 0")
		tk.MustExec("create table t1(a int)")
		testutil.HandleNextDDLEventWithTxn(h)
		tk.MustExec("insert into t1 value(1)")
		tk.MustExec("flush stats_delta *.*")
		require.NoError(t, h.Cache().Update(context.Background(), dom.InfoSchema()))
		tk.MustExec("analyze table t1 all columns")
		tk.MustQuery("explain format = brief select * from t1").Check(testkit.Rows(
			"TableReader 1.00 root  data:TableFullScan",
			"└─TableFullScan 1.00 cop[tikv] table:t1 keep order:false, stats:pseudo",
		))
		tk.MustExec("insert into t1 value(1)")
		tk.MustExec("flush stats_delta *.*")
		require.NoError(t, h.Cache().Update(context.Background(), dom.InfoSchema()))
		tk.MustQuery("explain format = brief select * from t1").Check(testkit.Rows(
			"TableReader 2.00 root  data:TableFullScan",
			"└─TableFullScan 2.00 cop[tikv] table:t1 keep order:false, stats:pseudo",
		))
		tk.MustExec("set tidb_opt_objective='determinate'")
		tk.MustQuery("explain format = brief select * from t1").Check(testkit.Rows(
			"TableReader 10000.00 root  data:TableFullScan",
			"└─TableFullScan 10000.00 cop[tikv] table:t1 keep order:false, stats:pseudo",
		))
		require.NoError(t, h.Storage().LoadNeededHistograms(dom.InfoSchema()))
		tk.MustQuery("explain format = brief select * from t1").Check(testkit.Rows(
			"TableReader 1.00 root  data:TableFullScan",
			"└─TableFullScan 1.00 cop[tikv] table:t1 keep order:false",
		))
	})
}

func TestIssue54213(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec(`use test`)
		tk.MustExec(`CREATE TABLE tb (
  object_id bigint(20),
  a bigint(20) ,
  b bigint(20) ,
  c bigint(20) ,
  PRIMARY KEY (object_id),
  KEY ab (a,b))`)
		tk.MustQuery(`explain format='plan_tree' select count(1) from (select /*+ force_index(tb, ab) */ 1 from tb where a=1 and b=1 limit 100) a`).Check(
			testkit.Rows("StreamAgg root  funcs:count(1)->Column",
				"└─Limit root  offset:0, count:100",
				"  └─IndexReader root  index:Limit",
				"    └─Limit cop[tikv]  offset:0, count:100",
				"      └─IndexRangeScan cop[tikv] table:tb, index:ab(a, b) range:[1 1,1 1], keep order:false, stats:pseudo"))
	})
}

func TestIssue54870(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec(`create table t (id int,
deleted_at datetime(3) NOT NULL DEFAULT '1970-01-01 01:00:01.000',
is_deleted tinyint(1) GENERATED ALWAYS AS ((deleted_at > _utf8mb4'1970-01-01 01:00:01.000')) VIRTUAL NOT NULL,
key k(id, is_deleted))`)
		tk.MustExec(`begin`)
		tk.MustExec(`insert into t (id, deleted_at) values (1, now())`)
		tk.MustHavePlan(`select 1 from t where id=1 and is_deleted=true`, "IndexRangeScan")
	})
}

func TestIssue52472(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("CREATE TABLE t1 ( c1 int);")
		tk.MustExec("CREATE TABLE t2 ( c1 int unsigned);")
		tk.MustExec("CREATE TABLE t3 ( c1 bigint unsigned);")
		tk.MustExec("INSERT INTO t1 (c1) VALUES (8);")
		tk.MustExec("INSERT INTO t2 (c1) VALUES (2454396638);")

		// union int and unsigned int will be promoted to long long
		rs, err := tk.Exec("SELECT c1 FROM t1 UNION ALL SELECT c1 FROM t2")
		require.NoError(t, err)
		require.Len(t, rs.Fields(), 1)
		require.Equal(t, mysql.TypeLonglong, rs.Fields()[0].Column.FieldType.GetType())
		require.NoError(t, rs.Close())

		// union int (even literal) and unsigned bigint will be promoted to decimal
		rs, err = tk.Exec("SELECT 0 UNION ALL SELECT c1 FROM t3")
		require.NoError(t, err)
		require.Len(t, rs.Fields(), 1)
		require.Equal(t, mysql.TypeNewDecimal, rs.Fields()[0].Column.FieldType.GetType())
		require.NoError(t, rs.Close())
	})
}

func TestTiFlashHashAggPreAggMode(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("set @@tiflash_hashagg_preaggregation_mode = default;")
		tk.MustQuery("select @@tiflash_hashagg_preaggregation_mode;").Check(testkit.Rows("force_preagg"))

		tk.MustExec("set @@tiflash_hashagg_preaggregation_mode = 'auto';")
		tk.MustQuery("select @@tiflash_hashagg_preaggregation_mode;").Check(testkit.Rows("auto"))
		tk.MustExec("set @@tiflash_hashagg_preaggregation_mode = 'force_streaming';")
		tk.MustQuery("select @@tiflash_hashagg_preaggregation_mode;").Check(testkit.Rows("force_streaming"))
		tk.MustExec("set @@tiflash_hashagg_preaggregation_mode = 'force_preagg';")
		tk.MustQuery("select @@tiflash_hashagg_preaggregation_mode;").Check(testkit.Rows("force_preagg"))

		tk.MustExec("set global tiflash_hashagg_preaggregation_mode = 'auto';")
		tk.MustQuery("select @@global.tiflash_hashagg_preaggregation_mode;").Check(testkit.Rows("auto"))
		tk.MustExec("set global tiflash_hashagg_preaggregation_mode = 'force_streaming';")
		tk.MustQuery("select @@global.tiflash_hashagg_preaggregation_mode;").Check(testkit.Rows("force_streaming"))
		tk.MustExec("set global tiflash_hashagg_preaggregation_mode = 'force_preagg';")
		tk.MustQuery("select @@global.tiflash_hashagg_preaggregation_mode;").Check(testkit.Rows("force_preagg"))

		err := tk.ExecToErr("set @@tiflash_hashagg_preaggregation_mode = 'test';")
		require.ErrorContains(t, err, "incorrect value: `test`. tiflash_hashagg_preaggregation_mode options: force_preagg, auto, force_streaming")
	})
}

func TestNestedVirtualGeneratedColumnUpdate(t *testing.T) {
	testkit.RunTestUnderCascades(t, func(t *testing.T, tk *testkit.TestKit, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("CREATE TABLE test1 (\ncol1 bigint(20) NOT NULL ,\ncol2 varchar(36) NOT NULL ,\ncol3 int(11) DEFAULT NULL ,\ncol4 varchar(36) NOT NULL ,\ncol5 varchar(255) DEFAULT NULL ,\nmodify_time bigint(20) DEFAULT NULL,\ncreate_time bigint(20) DEFAULT NULL,\ncol6 json DEFAULT NULL ,\n" +
			"col7 json DEFAULT NULL ," +
			"col8 json GENERATED ALWAYS AS (json_merge_patch(ifnull(col6, _utf8mb4\"{}\"), ifnull(col7, _utf8mb4\"{}\"))) STORED," +
			"col9 varchar(36) GENERATED ALWAYS AS (left(json_unquote(json_extract(col8, _utf8mb4\"$.col9[0]\")), 36)) VIRTUAL," +
			"col10 varchar(30) GENERATED ALWAYS AS (left(json_unquote(json_extract(col8, _utf8mb4\"$.col10\")), 30)) VIRTUAL," +
			"KEY dev_idx1 (col10)) " +
			"ENGINE=InnoDB DEFAULT CHARSET=utf8 COLLATE=utf8_bin;")
		tk.MustExec("INSERT INTO test1 VALUES (-100000000, \"123459789332\", 1, \"123459789332\", \"BBBBB\", 1675871896, 1675871896, '{\"col10\": \"CCCCC\",\"col9\": [\"ABCDEFG\"]}', NULL, DEFAULT, DEFAULT, DEFAULT);\n")
		tk.MustExec("UPDATE test1 SET col7 = '{\"col10\":\"DDDDD\",\"col9\":[\"abcdefg\"]}';\n")
		tk.MustExec("DELETE FROM test1 WHERE col1 < 0;\n")
	})
}

func TestAggregationInWindowFunctionPushDownToTiFlash(t *testing.T) {
	testkit.RunTestUnderCascadesWithDomain(t, func(t *testing.T, tk *testkit.TestKit, dom *domain.Domain, cascades, caller string) {
		tk.MustExec("use test")
		tk.MustExec("drop table if exists test.t;")
		tk.MustExec("create table test.t (p int, o int, v int not null);")
		tk.MustExec("insert into test.t values (0, 0, -1), (1, 0, -1), (1, 1, 0), (1, 3, 4), (1, 6, 6), (1, 7, -5), (1, 8, 3), (1, 18, 1), (1, 30, 30), (2, 0, 2), (2, 1, 0), (2, 4, -4), (2, 7, -2), (2, 8, 1), (2, 15, 2), (2, 30, -11), (3, 0, 7), (3, 4, -3), (3, 6, 9), (3, 10, -9), (3, 20, -3), (3, 40, 2), (3, 41, 1), (4, 0, 4), (5, 0, -5), (6, 0, 2), (6, 10, 5), (6, 30, 0), (7, 0, 3), (7, 1, 3), (7, 2, 2), (7, 3, -4), (7, 4, 9);")
		tk.MustExec("set @@tidb_allow_mpp=1; set @@tidb_enforce_mpp=1")
		tk.MustExec("set @@tidb_isolation_read_engines = 'tiflash'")

		// Create virtual tiflash replica info.
		is := dom.InfoSchema()
		tbl, err := is.TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
		require.NoError(t, err)
		tbl.Meta().TiFlashReplica = &model.TiFlashReplicaInfo{
			Count:     1,
			Available: true,
		}

		rows := [][]any{
			{"TableReader", "root", "MppVersion: 3, data:ExchangeSender"},
			{"└─ExchangeSender", "mpp[tiflash]", "ExchangeType: PassThrough"},
			{"  └─Projection", "mpp[tiflash]", "Column, Column, Column, Column, Column, stream_count: 8"},
			{"    └─Window", "mpp[tiflash]", "sum(cast(test.t.v, decimal(10,0) BINARY))->Column, count(test.t.v)->Column, avg(cast(test.t.v, decimal(10,0) BINARY))->Column, min(test.t.v)->Column, max(test.t.v)->Column over(partition by test.t.p order by test.t.o range between unbounded preceding and current row), stream_count: 8"},
			{"      └─Sort", "mpp[tiflash]", "test.t.p, test.t.o, stream_count: 8"},
			{"        └─ExchangeReceiver", "mpp[tiflash]", "stream_count: 8"},
			{"          └─ExchangeSender", "mpp[tiflash]", "ExchangeType: HashPartition, Compression: FAST, Hash Cols: [name: test.t.p, collate: binary], stream_count: 8"},
			{"            └─TableFullScan", "mpp[tiflash]", "keep order:false, stats:pseudo"},
		}
		tk.MustQuery("explain format = 'plan_tree' select sum(v) over w as res1, count(v) over w as res2, avg(v) over w as res3, min(v) over w as res4, max(v) over w as res5 from t window w as (partition by p order by o);").CheckAt([]int{0, 1, 3}, rows)
	})
}

func TestCorrelatedScalarSubquery(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	// Can't find column Column#17 in schema Column: [test.t3.user_id] PKOrUK: [] NullableUK: []

	tk.MustExec("use test")
	tk.MustExec("DROP TABLE IF EXISTS t1")
	tk.MustExec("DROP TABLE IF EXISTS t2")
	tk.MustExec("DROP TABLE IF EXISTS t3")
	tk.MustExec("CREATE TABLE t1 (id bigint NOT NULL, hcode text NOT NULL, PRIMARY KEY (id))")
	tk.MustExec("CREATE TABLE t2 (id bigint NOT NULL, bid bigint NOT NULL, cid bigint NOT NULL, PRIMARY KEY (id))")
	tk.MustExec("CREATE TABLE t3 (id bigint NOT NULL, user_id bigint NOT NULL, PRIMARY KEY (id))")

	sql := `SELECT
    (SELECT COUNT(t3.user_id) FROM t2
      LEFT JOIN t1 AS cm ON t2.cid = cm.id
      LEFT JOIN t3 ON t2.bid = t3.id
    WHERE cm.hcode = t1.hcode) AS tt
FROM t1
WHERE t1.id IN (SELECT MIN(id) FROM t1)`

	err := tk.QueryToErr(sql)
	require.NoError(t, err)
}

func TestIssue66619(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("drop table if exists t1, t2")
	tk.MustExec("create table t1(a int)")
	tk.MustExec("create table t2(a int)")
	tk.MustExec("insert into t1 values(1), (2), (3), (4)")
	tk.MustExec("insert into t2 values(1), (2)")

	tk.MustQuery("select a, (select count(1) as cnt from t2 where t2.a = t1.a having cnt > 0) from t1 order by a").
		Check(testkit.Rows("1 1", "2 1", "3 <nil>", "4 <nil>"))

	tk.MustQuery("select a, (select /*+ NO_DECORRELATE() */ count(1) as cnt from t2 where t2.a = t1.a having cnt > 0) from t1 order by a").
		Check(testkit.Rows("1 1", "2 1", "3 <nil>", "4 <nil>"))

	tk.MustQuery("select a, (select count(1) as cnt from t2 where t2.a = t1.a having cnt < 1) from t1 order by a").
		Check(testkit.Rows("1 <nil>", "2 <nil>", "3 0", "4 0"))

	tk.MustQuery("select a, (select count(1) from t2 where t2.a = t1.a) from t1 order by a").
		Check(testkit.Rows("1 1", "2 1", "3 0", "4 0"))

	tk.MustExec("drop table if exists t0")
	tk.MustExec("create table t0(c0 text(383) not null)")
	tk.MustExec("insert into t0 values ('')")
	tk.MustExec("replace into t0 values (' ')")

	tk.MustQuery("select /* issue:66947 direct-having */ hex(t0.c0) from t0 group by t0.c0 having sum(t0.c0) > -1 and char_length(t0.c0)").
		Check(testkit.Rows("20"))
	tk.MustQuery("select /* issue:66947 derived-filter */ hex(ref0) from (select t0.c0 as ref0, (sum(t0.c0) > -1 and char_length(t0.c0)) as ref1 from t0 group by t0.c0) as s where ref1").
		Check(testkit.Rows("20"))
	tk.MustExec("drop table if exists t1")
	tk.MustExec("create table t1 (c1 decimal not null)")
	tk.MustExec("insert into t1 values (-1000000000)")
	tk.MustQuery("select /* issue:67237 not-null */ c1 from t1 where ifnull(c1, '') = c1").
		Check(testkit.Rows("-1000000000"))

	tk.MustExec("drop table if exists t1")
	tk.MustExec("create table t1 (c1 decimal)")
	tk.MustExec("insert into t1 values (-1000000000)")
	tk.MustQuery("select /* issue:67237 nullable */ c1 from t1 where ifnull(c1, '') = c1").
		Check(testkit.Rows("-1000000000"))

	tk.MustExec("drop table if exists t0")
	tk.MustExec("create table t0(c0 float unique, c1 numeric zerofill, c2 text(192))")
	tk.MustExec("insert into t0(c0, c1, c2) values (1.074197572E9, 0, '⋧h')")

	tk.MustQuery(`select /* issue:66922-direct */ t0.c1, t0.c0, t0.c2
from t0
group by t0.c1, t0.c0, t0.c2
having (
    (count(t0.c1) != -1)
        and
    (
        (case t0.c1 when false then t0.c0 else true end)
            like
        t0.c0
    )
)`).Check(testkit.Rows())

	tk.MustQuery(`select /* issue:66922-derived */ ref0, ref1, ref2
from (
    select t0.c1 as ref0, t0.c0 as ref1, t0.c2 as ref2,
           (
               (count(t0.c1) != -1)
                   and
               (
                   (case t0.c1 when false then t0.c0 else true end)
                       like
                   t0.c0
               )
           ) as ref3
    from t0
    group by t0.c1, t0.c0, t0.c2
) as s where ref3`).Check(testkit.Rows())
}

func TestIndexScanSeekCost(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	// Pruning needs fully loaded index stats; don't let a slow sync load fall back to partial stats.
	tk.MustExec("set @@tidb_stats_load_sync_wait = 60000")
	tk.MustExec("create table t (a int, b int, c int, d int, key idx_abcd(a, b, c, d))")
	// Each value of `a` has only 25 rows, so most (a, b, c) point ranges are nearly empty and a
	// seek per range costs more than scanning and filtering every row under `a`.
	tk.MustExec("set @@cte_max_recursion_depth = 100000")
	tk.MustExec(`insert into t with recursive cte(n) as (select 1 union all select n + 1 from cte where n < 50000)
		select n % 2000, n % 7 + 1, n % 11 + 1, n from cte`)
	// Flush the insert deltas before analyze. Otherwise a late flush raises the modify count
	// and the table falls back to pseudo stats, which disables pruning.
	dom := domain.GetDomain(tk.Session())
	h := dom.StatsHandle()
	require.NoError(t, h.Usage().DumpStatsDeltaToKV(true))
	tk.MustExec("analyze table t")
	tk.MustExec("set @@tidb_cost_model_version = 2")

	// The IN-lists cover only part of the values of `b` and `c`, so the residual filters on a
	// pruned scan must reject rows.
	const where = "a = 1 and b in (1,2,3,4,5,6) and c in (1,2,3,4,5,6,7,8,9,10)"

	// Without an ordering requirement the seek cost of 60 (a, b, c) ranges outweighs scanning the
	// extra rows, so `c` is pruned from the ranges and applied as a filter, leaving 6 (a, b) ranges.
	tk.MustQuery("explain format='brief' select a, b, c, d from t where " + where).Check(testkit.Rows(
		"IndexReader 278.05 root  index:Selection",
		"└─Selection 278.05 cop[tikv]  in(test.t.c, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10)",
		"  └─IndexRangeScan 278.05 cop[tikv] table:t, index:idx_abcd(a, b, c, d) range:[1 1,1 1], [1 2,1 2], [1 3,1 3], [1 4,1 4], [1 5,1 5], [1 6,1 6], keep order:false"))

	// With ORDER BY d the full point ranges satisfy the order through a per-range merge sort,
	// so pruning must not be chosen: it would force a Sort on top of the pruned scan.
	fullRanges := make([]string, 0, 60)
	for b := 1; b <= 6; b++ {
		for c := 1; c <= 10; c++ {
			fullRanges = append(fullRanges, fmt.Sprintf("[1 %d %d,1 %d %d]", b, c, b, c))
		}
	}
	tk.MustQuery("explain format='brief' select a, b, c, d from t where " + where + " order by d limit 5").Check(testkit.Rows(
		"Limit 5.00 root  offset:0, count:5",
		"└─IndexReader 5.00 root  index:Limit",
		"  └─Limit 5.00 cop[tikv]  offset:0, count:5",
		"    └─IndexRangeScan 5.00 cop[tikv] table:t, index:idx_abcd(a, b, c, d) range:"+strings.Join(fullRanges, ", ")+", keep order:true"))

	// Compare against a full table scan, which applies every predicate as a filter.
	tk.MustQuery("select a, b, c, d from t where " + where).Sort().Check(
		tk.MustQuery("select a, b, c, d from t ignore index(idx_abcd) where " + where).Sort().Rows())
	// Check the ordered result without sorting it, so a misordered keep-order scan is caught.
	tk.MustQuery("select a, b, c, d from t where " + where + " order by d limit 5").Check(
		tk.MustQuery("select a, b, c, d from t ignore index(idx_abcd) where " + where + " order by d limit 5").Rows())

	// Many IN-lists ahead of a selective equality: 12*4*3*9 = 1296 ranges for a lookup that
	// returns nothing. Dropping columns also drops the equality on `e` from the ranges, but each
	// shorter prefix scans only a few rows per seek it saves, so pruning is allowed.
	tk.MustExec("create table t2 (a int, b int, c int, d int, e int, f int, key idx(a, b, c, d, e, f))")
	tk.MustExec(`insert into t2 with recursive cte(n) as (select 1 union all select n + 1 from cte where n < 100000)
		select n % 1000, n % 5, n % 4, n % 10, n, n from cte`)
	// The leading column has only 2 values, so a shorter prefix would scan far more rows per saved
	// seek than the guard allows, and the full ranges must be kept.
	tk.MustExec("create table t3 (a int, b int, c int, d int, e int, f int, key idx(a, b, c, d, e, f))")
	tk.MustExec(`insert into t3 with recursive cte(n) as (select 1 union all select n + 1 from cte where n < 100000)
		select n % 2, n % 10, n % 1000, n, n, n from cte`)
	require.NoError(t, h.Usage().DumpStatsDeltaToKV(true))
	tk.MustExec("analyze table t2")
	tk.MustExec("analyze table t3")
	require.NoError(t, h.Cache().Update(context.Background(), dom.InfoSchema()))

	const where2 = "a in (1,2,3,4,5,6,7,8,9,10,11,12) and b in (1,2,3,4) and c in (1,2,3) and d in (1,2,3,4,5,6,7,8,9) and e = -1"
	tk.MustQuery("explain format='brief' select * from t2 where " + where2).Check(testkit.Rows(
		"IndexReader 1296.00 root  index:Selection",
		"└─Selection 1296.00 cop[tikv]  eq(test.t2.e, -1), in(test.t2.b, 1, 2, 3, 4), in(test.t2.c, 1, 2, 3), in(test.t2.d, 1, 2, 3, 4, 5, 6, 7, 8, 9)",
		"  └─IndexRangeScan 1296.00 cop[tikv] table:t2, index:idx(a, b, c, d, e, f) range:[1,1], [2,2], [3,3], [4,4], [5,5], [6,6], [7,7], [8,8], [9,9], [10,10], [11,11], [12,12], keep order:false"))
	tk.MustQuery("select * from t2 where " + where2).Check(testkit.Rows())

	const where3 = "a = 1 and b in (1,2,3,4,5,6,7,8,9) and c in (1,3,5,7,9,11,13,15,17,19,21)"
	t3Ranges := make([]string, 0, 99)
	for b := 1; b <= 9; b++ {
		for c := 1; c <= 21; c += 2 {
			t3Ranges = append(t3Ranges, fmt.Sprintf("[1 %d %d,1 %d %d]", b, c, b, c))
		}
	}
	// Only the operators and ranges are checked: the row estimate for t3 depends on analyze
	// sampling and varies between runs.
	tk.MustQuery("explain format='brief' select * from t3 where "+where3).CheckAt([]int{0, 4}, [][]any{
		{"IndexReader", "index:IndexRangeScan"},
		{"└─IndexRangeScan", "range:" + strings.Join(t3Ranges, ", ") + ", keep order:false"},
	})
	tk.MustQuery("select * from t3 where " + where3).Sort().Check(
		tk.MustQuery("select * from t3 ignore index(idx) where " + where3).Sort().Rows())

	// For a non-unique index on a clustered composite handle, IdxCols has the handle columns
	// appended, so a cutoff can extend past the index definition. Row estimation must project
	// those ranges onto the index columns. The 1200 (a,b,c,d) ranges prune to 6 (a,b) ranges.
	tk.MustExec("create table t4 (a int, b int, c int, d int, e int, primary key(c, d) clustered, key idx(a, b))")
	tk.MustExec(`insert into t4 with recursive cte(n) as (select 1 union all select n + 1 from cte where n < 20000)
		select n % 1000, n % 7, n % 13, n, n from cte`)
	require.NoError(t, h.Usage().DumpStatsDeltaToKV(true))
	tk.MustExec("analyze table t4")
	require.NoError(t, h.Cache().Update(context.Background(), dom.InfoSchema()))
	const where4 = "a = 1 and b in (1,2,3,4,5,6) and c in (1,2,3,4,5,6,7,8,9,10) and d in (1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20)"
	tk.MustQuery("explain format='brief' select * from t4 use index(idx) where "+where4).CheckAt([]int{0, 4}, [][]any{
		{"IndexLookUp", ""},
		{"├─Selection(Build)", "in(test.t4.c, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10), in(test.t4.d, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20)"},
		{"│ └─IndexRangeScan", "range:[1 1,1 1], [1 2,1 2], [1 3,1 3], [1 4,1 4], [1 5,1 5], [1 6,1 6], keep order:false"},
		{"└─TableRowIDScan(Probe)", "keep order:false"},
	})
	tk.MustQuery("select * from t4 use index(idx) where " + where4).Sort().Check(
		tk.MustQuery("select * from t4 ignore index(idx) where " + where4).Sort().Rows())

	// An IndexJoin inner scan's seeks are charged once per build row by the join
	// (indexJoinSeekingCostVer2), so the scan itself must not charge them again.
	ijRows := tk.MustQuery("explain format='cost_trace' select /*+ inl_join(t3) */ * from t2 join t3 on t2.a = t3.a where t3.b in (1,2,3)").Rows()
	foundInnerScan := false
	for _, row := range ijRows {
		if strings.Contains(row[0].(string), "IndexRangeScan") {
			foundInnerScan = true
			require.NotContains(t, row[3].(string), "rangeSeek")
		}
	}
	require.True(t, foundInnerScan)
	require.Contains(t, tk.MustQuery("explain format='cost_trace' select * from t3 where a = 1 and b in (1,2,3)").Rows()[1][3].(string), "rangeSeek")
	// Multi-range table scans are charged the same way, so they don't look cheaper than an
	// equivalent multi-range index scan.
	tsRows := tk.MustQuery("explain format='cost_trace' select * from t4 where c in (1,2,3) and d > 5").Rows()
	require.Contains(t, tsRows[len(tsRows)-1][0].(string), "TableRangeScan")
	require.Contains(t, tsRows[len(tsRows)-1][3].(string), "rangeSeek")
}

func TestIssue72090(t *testing.T) {
	// column-free predicates must not be pushed below a scalar aggregation: it
	// emits one row for empty input, while a grouped aggregation emits none.
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t (k int, c0 int)")
	tk.MustExec("insert into t values (1, 10), (1, 20), (2, 30)")

	// requirePlanOrder asserts that the first occurrence of `before` comes before
	// the first occurrence of `after` in the plan tree of the given query.
	requirePlanOrder := func(t *testing.T, query, before, after string) {
		plan := fmt.Sprint(tk.MustQuery("explain format = 'plan_tree' " + query).Rows())
		beforePos := strings.Index(plan, before)
		afterPos := strings.Index(plan, after)
		require.NotEqual(t, -1, beforePos, plan)
		require.NotEqual(t, -1, afterPos, plan)
		require.Less(t, beforePos, afterPos, plan)
	}

	t.Run("scalar aggregation without group by", func(t *testing.T) {
		tk.MustQuery("select count(*) from (select max(c0) as m from t) d where inet_aton('')").Check(testkit.Rows("0"))
		requirePlanOrder(t, "select * from (select max(c0) as m from t) d where inet_aton('')", "Selection", "Agg")
	})

	t.Run("group by aggregation", func(t *testing.T) {
		tk.MustQuery("select count(*) from (select k, max(c0) as m from t group by k) d where inet_aton('')").Check(testkit.Rows("0"))
		requirePlanOrder(t, "select * from (select k, max(c0) as m from t group by k) d where inet_aton('')", "Agg", "Selection")
	})
}

func TestUnionAllCorrelatedQuantifiedPredicate(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_union_fd (id bigint)")
	tk.MustExec("create view v_union_fd as select * from t_union_fd union all select * from t_union_fd")
	query := "select 1 from v_union_fd as t1 where (t1.id < all (select 1)) in (select t1.id)"
	tk.MustQuery(query).Check(testkit.Rows())
	tk.MustQuery("explain " + query)
	corrAllQuery := "select t1.id from v_union_fd as t1 where t1.id <= all (select t1.id)"
	tk.MustQuery(corrAllQuery).Check(testkit.Rows())
	tk.MustQuery("explain " + corrAllQuery)
	tk.MustExec("insert into t_union_fd values (null), (-1), (0), (1), (2)")
	tk.MustQuery(query).Check(testkit.Rows())
	tk.MustQuery("select t1.id from v_union_fd as t1 where (t1.id <= all (select 1)) in (select t1.id)").Check(testkit.Rows("1", "1"))
	tk.MustQuery(corrAllQuery).Sort().Check(testkit.Rows("-1", "-1", "0", "0", "1", "1", "2", "2"))
}

func TestSetOpTypeCoercion(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// Issue #75498: EXCEPT/INTERSECT must compare in the merged column type domain.
	tk.MustQuery("SELECT COUNT(*) AS c FROM (SELECT 0 AS x EXCEPT SELECT 'a') q").Check(testkit.Rows("1"))
	tk.MustQuery("SELECT 0 AS x EXCEPT SELECT 'a'").Check(testkit.Rows("0"))
	tk.MustQuery("SELECT COUNT(*) AS c FROM (SELECT 0 AS x INTERSECT SELECT 'a') q").Check(testkit.Rows("0"))
	tk.MustQuery("SELECT 0 AS x INTERSECT SELECT 'a'").Check(testkit.Rows())
	tk.MustQuery("SELECT COUNT(*) AS c FROM (SELECT 1 AS x EXCEPT SELECT 'a') q").Check(testkit.Rows("1"))

	// Reverse arm order.
	tk.MustQuery("SELECT 'a' AS x EXCEPT SELECT 0").Check(testkit.Rows("a"))
	tk.MustQuery("SELECT 'a' AS x INTERSECT SELECT 0").Check(testkit.Rows())

	// String domain comparison: '0' == '0', but '0' != '00' and '1.0' != '1'.
	tk.MustQuery("SELECT 0 AS x EXCEPT SELECT '0'").Check(testkit.Rows())
	tk.MustQuery("SELECT 0 AS x INTERSECT SELECT '0'").Check(testkit.Rows("0"))
	tk.MustQuery("SELECT 0 AS x EXCEPT SELECT '00'").Check(testkit.Rows("0"))
	tk.MustQuery("SELECT 0 AS x INTERSECT SELECT '00'").Check(testkit.Rows())
	tk.MustQuery("SELECT 1.0 AS x EXCEPT SELECT '1'").Check(testkit.Rows("1.0"))
	tk.MustQuery("SELECT 1.0 AS x INTERSECT SELECT '1'").Check(testkit.Rows())

	// Verify EXPLAIN does not coerce numeric/string arms to DOUBLE.
	for _, sql := range []string{
		"EXPLAIN SELECT 0 AS x EXCEPT SELECT 'a'",
		"EXPLAIN SELECT 0 AS x INTERSECT SELECT 'a'",
	} {
		plan := fmt.Sprint(tk.MustQuery(sql).Rows())
		require.NotContains(t, plan, "double", sql)
	}

	// Table reproducer from issue #75498, including lexicographic ordering on the merged VARCHAR output.
	tk.MustExec("CREATE TABLE t76 (c1 TINYINT)")
	tk.MustExec("INSERT INTO t76 VALUES (-126),(-117),(-98),(-93),(-76),(-56),(-42),(-39),(-28),(-16),(0),(6),(18),(24),(43),(54),(61),(71),(92),(93),(118)")
	tk.MustExec("CREATE TABLE t75 (id INT, ccol VARCHAR(10))")
	tk.MustExec("INSERT INTO t75 VALUES (1,'a'),(2,'a'),(3,'a')")
	tk.MustQuery("SELECT COUNT(*) AS except_cnt FROM (SELECT c1 FROM t76 EXCEPT SELECT ccol FROM t75) q").Check(testkit.Rows("21"))
	tk.MustQuery("SELECT GROUP_CONCAT(c1 ORDER BY c1) AS v FROM (SELECT c1 FROM t76 EXCEPT SELECT ccol FROM t75) q").Check(
		testkit.Rows("-117,-126,-16,-28,-39,-42,-56,-76,-93,-98,0,118,18,24,43,54,6,61,71,92,93"))
	tk.MustQuery("SELECT c1 AS intersect_phantom FROM t76 INTERSECT SELECT ccol FROM t75").Check(testkit.Rows())
	tk.MustQuery("SELECT COUNT(*) AS c FROM (SELECT c1 FROM t76 UNION SELECT ccol FROM t75) q").Check(testkit.Rows("22"))

	// Multi-column EXCEPT / INTERSECT.
	tk.MustQuery("SELECT 0 AS x, 1 AS y EXCEPT SELECT 'a', 1").Check(testkit.Rows("0 1"))
	tk.MustQuery("SELECT 0 AS x, 1 AS y INTERSECT SELECT 'a', 1").Check(testkit.Rows())
	tk.MustQuery("SELECT 0 AS x, 1 AS y INTERSECT SELECT '0', 1").Check(testkit.Rows("0 1"))

	// NULL handling.
	tk.MustQuery("SELECT NULL AS x EXCEPT SELECT 1").Check(testkit.Rows("<nil>"))
	tk.MustQuery("SELECT 1 AS x EXCEPT SELECT NULL").Check(testkit.Rows("1"))
	tk.MustQuery("SELECT NULL AS x EXCEPT SELECT NULL").Check(testkit.Rows())
	tk.MustQuery("SELECT NULL AS x INTERSECT SELECT NULL").Check(testkit.Rows("<nil>"))
	tk.MustQuery("SELECT NULL AS x INTERSECT SELECT 1").Check(testkit.Rows())
	tk.MustQuery("SELECT 1 AS x, NULL AS y INTERSECT SELECT 1, NULL").Check(testkit.Rows("1 <nil>"))
	tk.MustQuery("SELECT 1 AS x, NULL AS y EXCEPT SELECT 1, NULL").Check(testkit.Rows())

	// Numeric, signed/unsigned, and temporal coercions.
	tk.MustQuery("SELECT 1 AS x EXCEPT SELECT 1.0").Check(testkit.Rows())
	tk.MustQuery("SELECT 1 AS x EXCEPT SELECT 2.5").Check(testkit.Rows("1.0"))
	tk.MustQuery("SELECT -1 AS x EXCEPT SELECT CAST(18446744073709551615 AS UNSIGNED)").Check(testkit.Rows("-1"))
	tk.MustExec("CREATE TABLE t_u64 (a BIGINT(20) UNSIGNED, b BIGINT(21) UNSIGNED)")
	tk.MustExec("INSERT INTO t_u64 VALUES (18446744073709551615, 0)")
	tk.MustQuery("SELECT a FROM t_u64 EXCEPT SELECT b FROM t_u64").Check(testkit.Rows("18446744073709551615"))
	tk.MustQuery("SELECT a FROM t_u64 INTERSECT SELECT b FROM t_u64").Check(testkit.Rows())
	tk.MustQuery("SELECT a FROM (SELECT a FROM t_u64 LIMIT 1) s EXCEPT SELECT b FROM t_u64").Check(testkit.Rows("18446744073709551615"))
	tk.MustQuery("SELECT a FROM (SELECT a FROM t_u64 LIMIT 1) s INTERSECT SELECT b FROM t_u64").Check(testkit.Rows())
	tk.MustQuery("SELECT CAST(18446744073709551615 AS UNSIGNED) EXCEPT SELECT CAST(0 AS UNSIGNED)").Check(testkit.Rows("18446744073709551615"))
	tk.MustQuery("SELECT CAST(18446744073709551615 AS UNSIGNED) INTERSECT SELECT CAST(0 AS UNSIGNED)").Check(testkit.Rows())
	tk.MustQuery("SELECT DATE '2020-01-01' AS d EXCEPT SELECT 'a'").Check(testkit.Rows("2020-01-01"))
	tk.MustQuery("SELECT DATE '2020-01-01' AS d INTERSECT SELECT '2020-01-01'").Check(testkit.Rows("2020-01-01"))

	// Collations and BINARY strings.
	tk.MustQuery("SELECT 'a' COLLATE utf8mb4_general_ci EXCEPT SELECT 'A' COLLATE utf8mb4_general_ci").Check(testkit.Rows())
	tk.MustQuery("SELECT 'a' COLLATE utf8mb4_general_ci INTERSECT SELECT 'A' COLLATE utf8mb4_general_ci").Check(testkit.Rows("a"))
	tk.MustQuery("SELECT BINARY 'a' EXCEPT SELECT 'A'").Check(testkit.Rows("a"))
	tk.MustQuery("SELECT 'A' EXCEPT SELECT BINARY 'a'").Check(testkit.Rows("A"))
	tk.MustGetErrCode("SELECT 'a' COLLATE utf8mb4_unicode_ci EXCEPT SELECT 'a' COLLATE utf8mb4_general_ci", mysql.ErrCantAggregateNcollations)
	tk.MustGetErrCode("SELECT 'a' COLLATE utf8mb4_unicode_ci INTERSECT SELECT 'a' COLLATE utf8mb4_general_ci", mysql.ErrCantAggregateNcollations)

	// Multi-way chains and explicit parenthesization.
	tk.MustQuery("SELECT 1 EXCEPT SELECT 1.0 EXCEPT SELECT '1.0'").Check(testkit.Rows("1"))
	tk.MustQuery("(SELECT 1 EXCEPT SELECT 1.0) EXCEPT SELECT '1.0'").Check(testkit.Rows())
	tk.MustQuery("SELECT 1 INTERSECT SELECT 1.0 INTERSECT SELECT '1.0'").Check(testkit.Rows())
	tk.MustQuery("(SELECT 1 INTERSECT SELECT 1.0) INTERSECT SELECT '1.0'").Check(testkit.Rows("1.0"))
	tk.MustQuery("SELECT 0 UNION SELECT 1 EXCEPT SELECT 'a'").Sort().Check(testkit.Rows("0", "1"))
	tk.MustQuery("SELECT 0 EXCEPT SELECT 'a' UNION SELECT 1").Sort().Check(testkit.Rows("0", "1"))
}
