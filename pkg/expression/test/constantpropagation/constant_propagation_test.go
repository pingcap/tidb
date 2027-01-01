// Copyright 2022 PingCAP, Inc.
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

package constantpropagation

import (
	"testing"

	"github.com/pingcap/tidb/pkg/testkit"
)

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

func TestConstantPropagation(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	// Missing Cast Expr
	tk.MustExec("create table tl50cb7440 (" +
		"  col_43 decimal(30,30) not null," +
		"  primary key (col_43) /*t![clustered_index] clustered */," +
		"  unique key idx_12 (col_43)," +
		"  key idx_13 (col_43)," +
		"  unique key idx_14 (col_43)" +
		") engine=innodb default charset=utf8 collate=utf8_bin;")
	tk.MustExec("insert into tl50cb7440 values(0.000000000000000000000000000000),(0.400000000000000000000000000000);")
	tk.MustQuery("with cte_8911 (col_47665) as" +
		"  (select mid(tl50cb7440.col_43, 6, 9) as r0" +
		"   from tl50cb7440" +
		"   where tl50cb7440.col_43 in (0, 0) and tl50cb7440.col_43 in (0))" +
		"  (select 1" +
		"   from cte_8911 where cte_8911.col_47665!='');").Check(testkit.Rows("1"))
	// The constant should skip the pushdown checking.
	tk.MustExec(`CREATE TABLE t373b8b5b (
  col_53 tinyint(1) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci`)
	tk.MustExec(` CREATE TABLE tafab9ab4 (
  col_32 json DEFAULT NULL,
  col_35 tinyint unsigned NOT NULL,
  col_36 binary(117) NOT NULL DEFAULT 'k#Vf)%G$9T6)'
) ENGINE=InnoDB DEFAULT CHARSET=utf8 COLLATE=utf8_unicode_ci`)
	tk.MustQuery(`explain format='plan_tree' select /*+ NO_HASH_JOIN( t373b8b5b , tafab9ab4 */ tafab9ab4.col_32 as r0 , substring_index( tafab9ab4.col_36 , ',' , 2 ) as r1 , tafab9ab4.col_32 as r2 from t373b8b5b join tafab9ab4 on t373b8b5b.col_53 = tafab9ab4.col_35 where tafab9ab4.col_35 in ( 78 ,177 ) and t373b8b5b.col_53 between 0 and 1 order by r0,r1,r2`).Check(testkit.Rows(
		`Sort root  test.tafab9ab4.col_32, Column`,
		`└─Projection root  test.tafab9ab4.col_32, substring_index(test.tafab9ab4.col_36, ,, 2)->Column, test.tafab9ab4.col_32`,
		`  └─HashJoin root  inner join, equal:[eq(test.t373b8b5b.col_53, test.tafab9ab4.col_35)]`,
		`    ├─TableReader(Build) root  data:Selection`,
		`    │ └─Selection cop[tikv]  ge(test.t373b8b5b.col_53, 0), in(test.t373b8b5b.col_53, 78, 177), le(test.t373b8b5b.col_53, 1)`,
		`    │   └─TableFullScan cop[tikv] table:t373b8b5b keep order:false, stats:pseudo`,
		`    └─TableReader(Probe) root  data:Selection`,
		`      └─Selection cop[tikv]  in(test.tafab9ab4.col_35, 78, 177), le(test.tafab9ab4.col_35, 1)`,
		`        └─TableFullScan cop[tikv] table:tafab9ab4 keep order:false, stats:pseudo`))
	tk.MustExec(`CREATE TABLE a1 (a int PRIMARY KEY, b int);`)
	tk.MustExec(`CREATE TABLE a2 (a int PRIMARY KEY, b int);`)
	for range 20 {
		tk.MustQuery(`EXPLAIN FORMAT='plan_tree' SELECT STRAIGHT_JOIN * FROM a1 LEFT JOIN a2 ON a1.a = a2.a WHERE a1.a IN(a2.a, a2.b);`).Check(testkit.Rows(
			`MergeJoin root  inner join, left key:test.a1.a, right key:test.a2.a`,
			`├─TableReader(Build) root  data:TableFullScan`,
			`│ └─TableFullScan cop[tikv] table:a2 keep order:true, stats:pseudo`,
			`└─TableReader(Probe) root  data:TableFullScan`,
			`  └─TableFullScan cop[tikv] table:a1 keep order:true, stats:pseudo`))
	}
}

func TestConstantPropagationSemantics(t *testing.T) {
	store := testkit.CreateMockStore(t)
	newKit := func(t *testing.T) *testkit.TestKit {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set names utf8mb4 collate utf8mb4_general_ci")
		tk.MustExec("set tidb_enable_prepared_plan_cache=on")
		return tk
	}
	checkRebind := func(t *testing.T, tk *testkit.TestKit, query, first, second string, wantFirst, wantSecond [][]any) {
		t.Helper()
		tk.MustExec(`prepare stmt from "` + query + `"`)
		tk.MustExec("set @p=" + first)
		tk.MustQuery("execute stmt using @p").Check(wantFirst)
		tk.MustExec("set @p=" + second)
		tk.MustQuery("execute stmt using @p").Check(wantSecond)
	}
	tk := newKit(t)
	tk.MustExec("create table l(k int not null, d decimal(10,2), s varchar(10) collate utf8mb4_general_ci not null)")
	tk.MustExec("create table r(k int not null, v int, y year, d decimal(10,2), s varchar(20) collate utf8mb4_general_ci primary key)")
	tk.MustExec("insert l values (1,1.00,'a '),(2,2.00,'b'),(0,null,'c'),(3,null,'A')")
	tk.MustExec("insert r values (1,20,2001,1.23,'A')")

	t.Run("issue 72848", func(t *testing.T) {
		tk := newKit(t)
		tk.MustExec("create table t0(c decimal(10,0))")
		tk.MustExec("create table t1(c varchar(10))")
		tk.MustExec("insert t0 values (0),(5)")
		tk.MustExec("insert t1 values ('0')")
		const pred = "t0.c=0.0 and t1.c=cast(t0.c as char)"
		tk.MustQuery("select t0.c,t1.c from t0 left join t1 on " + pred + " order by t0.c").Check(testkit.Rows("0 0", "5 <nil>"))
		tk.MustQuery("select c from t0 where not exists (select 1 from t1 where " + pred + ")").Check(testkit.Rows("5"))
	})
	t.Run("issue 73651", func(t *testing.T) {
		tk := newKit(t)
		tk.MustExec("create table o(k varchar(10) collate utf8mb4_general_ci not null)")
		tk.MustExec("create table i like o")
		tk.MustExec("insert o values ('a ')")
		tk.MustExec("insert i values ('a')")
		for _, pred := range []string{"concat(o.k,'x')='a x'", "o.k regexp '^a $'"} {
			for _, join := range []string{"left join", "join"} {
				tk.MustQuery("select hex(o.k),hex(i.k) from o " + join + " i on o.k=i.k where " + pred).Check(testkit.Rows("6120 61"))
			}
			tk.MustQuery("select hex(o.k) from o where o.k in (select k from i) and " + pred).Check(testkit.Rows("6120"))
			tk.MustQuery("select hex(o.k) from o where exists (select 1 from i where i.k=o.k) and " + pred).Check(testkit.Rows("6120"))
		}
	})
	t.Run("collation expansion", func(t *testing.T) {
		tk := newKit(t)
		tk.MustExec("set names utf8mb4 collate utf8mb4_unicode_ci")
		tk.MustExec("create table short_key(s varchar(1) collate utf8mb4_unicode_ci)")
		tk.MustExec("create table long_key(s varchar(2) collate utf8mb4_unicode_ci, key idx(s))")
		tk.MustExec("insert short_key values ('ß'),('x')")
		tk.MustExec("insert long_key values ('ss'),('x')")
		const query = "select a.s,b.s from short_key a left join long_key b on a.s=b.s where a.s="
		tk.MustQuery(query + "'ss'").Check(testkit.Rows("ß ss"))
		checkRebind(t, tk, query+"?", "'x'", "'ss'", testkit.Rows("x x"), testkit.Rows("ß ss"))
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
	})
	t.Run("issue 69852", func(t *testing.T) {
		tk := newKit(t)
		tk.MustExec("create table t(a bigint primary key, b bigint not null, c varchar(64) collate utf8mb4_general_ci not null, key idx_bc(b,c))")
		tk.MustExec("insert t values (1,42,'Alice'),(2,42,'alice')")
		const query = "select a,c from t force index(idx_bc) where b=42 and c="
		for _, literal := range []string{"_binary'Alice'", "X'416C696365'", "0x416C696365"} {
			tk.MustQuery(query + literal + " and cast(c as binary)=cast(" + literal + " as binary)").Check(testkit.Rows("1 Alice"))
		}
		tk.MustExec("prepare s from 'select a,c from t force index(idx_bc) where b=? and c=? and cast(c as binary)=cast(? as binary) order by a'")
		tk.MustExec("set @b=42, @c=cast(_utf8mb4'Alice' as binary)")
		tk.MustQuery("execute s using @b,@c,@c").Check(testkit.Rows("1 Alice"))
		tk.MustExec("set @c=cast(_utf8mb4'alice' as binary)")
		tk.MustQuery("execute s using @b,@c,@c").Check(testkit.Rows("2 alice"))
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
	})
	// Equality ignores scale and fractional precision, but CONCAT observes both.
	for _, tc := range []struct{ tp, literal, want string }{
		{"decimal(10,2)", "1", "1.00"},
		{"decimal(10,2)", "1.0", "1.00"},
		{"datetime(6)", "cast('2024-01-01 11:12:13' as datetime)", "2024-01-01 11:12:13.000000"},
		{"timestamp(6)", "cast('2024-01-01 11:12:13' as datetime)", "2024-01-01 11:12:13.000000"},
		{"time(6)", "cast('11:12:13' as time)", "11:12:13.000000"},
	} {
		t.Run(tc.tp+"/"+tc.literal, func(t *testing.T) {
			tk := newKit(t)
			tk.MustExec("set time_zone='+00:00'")
			tk.MustExec("create table repr(d " + tc.tp + ")")
			defer tk.MustExec("drop table repr")
			tk.MustExec("insert repr values ('" + tc.want + "')")
			pred, filter := "concat(t.d)='"+tc.want+"'", "t.d="+tc.literal
			tk.MustQuery("select r.v from repr t left join r on " + pred + " where " + filter).Check(testkit.Rows("20"))
			tk.MustQuery("select count(*) from repr t where " + pred + " and " + filter).Check(testkit.Rows("1"))
		})
	}
	tk.MustExec("create table yr(y year primary key, k int)")
	tk.MustExec("insert yr values (2001,2001),(2002,2002)")
	t.Run("year", func(t *testing.T) {
		tk := newKit(t)
		tk.MustQuery("select y=1, 1=y from r").Check(testkit.Rows("1 1"))
		tk.MustQuery("select k from r where k=1 and y=k").Check(testkit.Rows())
		tk.MustQuery("explain format='brief' select * from yr where k=2001 and y=k").CheckContain("Point_Get")
		tk.MustQuery("explain format='brief' select * from l left join yr on l.k=yr.y where l.k=2001").CheckContain("Point_Get")
		for _, expr := range []string{"l.k", "l.k+0"} {
			tk.MustQuery("select l.k,r.v from l left join r on " + expr + "=r.y where l.k=1").Check(testkit.Rows("1 <nil>"))
		}
	})
	t.Run("folded year keeps integer comparison", func(t *testing.T) {
		tk := newKit(t)
		for _, expr := range []string{"ifnull(y,0)", "if(y>0,y,0)", "case when y>0 then y else 0 end"} {
			tk.MustQuery("select y,l.k from r left join l on " + expr + "=1 where y=2001").Check(testkit.Rows("2001 <nil>"))
			tk.MustQuery("select y from r where y=2001 and 1=" + expr).Check(testkit.Rows())
		}
	})
	t.Run("year parameter", func(t *testing.T) {
		tk := newKit(t)
		tk.MustExec("create table nums(k int, y year, key iy(y))")
		tk.MustExec("insert nums values (2001,2001),(2002,2002),(1,2001)")
		const join = "select yr.y from nums left join yr on nums.k=yr.y where nums.k=?"
		for _, tc := range []struct {
			query, plan string
			wantOne     [][]any
		}{
			{"select k from nums force index(iy) where k=? and y=k", "IndexRangeScan", testkit.Rows()},
			{join, "Point_Get", testkit.Rows("<nil>")},
			{join + "+0", "Point_Get", testkit.Rows("<nil>")},
		} {
			tk.MustExec("prepare s from '" + tc.query + "'")
			for _, value := range []string{"2001", "2002"} {
				tk.MustExec("set @p=" + value)
				tk.MustQuery("execute s using @p").Check(testkit.Rows(value))
				if !tk.HasPlanForLastExecution(tc.plan) {
					t.Errorf("expected %s for %s with %s", tc.plan, tc.query, value)
				}
			}
			// The integer column value 1 must not match YEAR 2001.
			tk.MustExec("set @p=1")
			tk.MustQuery("execute s using @p").Check(tc.wantOne)
		}
		tk.MustExec("set tidb_opt_fix_control='49736:ON'")
		checkRebind(t, tk, join, "2001", "1", testkit.Rows("2001"), testkit.Rows("<nil>"))
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
	})
	t.Run("comparison does not determine bytes", func(t *testing.T) {
		tk := newKit(t)
		tk.MustQuery("select hex(s) from l where s='a' and cast(s as binary)=binary 'a '").Check(testkit.Rows("6120"))
		tk.MustQuery("select l.k,r.v from l left join r on length(hex(l.s))=4 where l.s='a' order by l.k").Check(testkit.Rows("1 20", "3 <nil>"))
		tk.MustQuery("select r.v from l left join r on l.s=r.s where length(concat(l.s,'!'))=3").Check(testkit.Rows("20"))
		q := "select (l.s,l.d)=any(select r.s,r.k from r where l.s='a') from l order by l.k"
		tk.MustQuery("explain format='brief' " + q).CheckContain("Point_Get")
		tk.MustQuery(q).Check(testkit.Rows("0", "1", "0", "<nil>"))
	})
	tk.MustExec("create table nested(k int, p int, x decimal(14,6) primary key)")
	tk.MustExec("insert nested values (1,6,0.333333),(1,6,0.333330)")
	tk.MustExec("create table inputs(d decimal(10,2))")
	tk.MustExec("insert inputs values (1.01),(null)")
	for _, fn := range []string{"round", "truncate"} {
		t.Run("nested "+fn+" across propagation rounds", func(t *testing.T) {
			tk := newKit(t)
			tk.MustExec("set div_precision_increment=4, tidb_enable_null_aware_anti_join=on")
			// k is known one round before p. The outer scale must remain six until p is bound.
			const filter = "k=1 and p=k+5"
			expr := fn + "(" + fn + "(1.01,k)/3,p)"
			query := "select x from nested where " + filter + " and x=" + expr
			tk.MustQuery(query).Check(testkit.Rows("0.333333"))
			tk.MustQuery("explain format='brief' " + query).CheckContain("Point_Get")
			query = "select x from nested where " + filter + " and x>=" + expr
			tk.MustQuery(query).Check(testkit.Rows("0.333333"))
			tk.MustQuery("explain format='brief' " + query).CheckContain("TableRangeScan")
			subquery := "select " + fn + "(" + fn + "(d,k)/3,p) from inputs where " + filter
			query = "select x, x in (" + subquery + ") from nested order by x"
			tk.MustQuery(query).Check(testkit.Rows("0.333330 <nil>", "0.333333 1"))
			tk.MustQuery("explain format='brief' " + query).CheckContain("equal:[")
		})
	}
	t.Run("literal scale preserves join key", func(t *testing.T) {
		tk := newKit(t)
		tk.MustExec("set tidb_enable_null_aware_anti_join=on")
		tk.MustQuery("explain format='brief' select l.d in (select round(r.d,l.k) from r where l.k=2) from l").CheckContain("equal:[")
	})
	tk.MustExec("create table scales(d decimal(10,2), k int, p decimal(10,2) primary key)")
	tk.MustExec("insert scales values (1.23,1,1.20),(1.23,4,1.23)")
	for _, fn := range []string{"round", "truncate"} {
		t.Run(fn+" propagated digits", func(t *testing.T) {
			tk := newKit(t)
			expr := fn + "(d,k)"
			const pred = " from scales where d=1.23 and k=1 and "
			tk.MustQuery("select p" + pred + "concat(" + expr + ")='1.2'").Check(testkit.Rows("1.20"))
			tk.MustQuery("explain format='brief' select p" + pred + "p <=> " + expr).CheckContain("Point_Get")
			tk.MustQuery("explain format='brief' select p" + pred + "p in (" + expr + ",2.34)").CheckContain("Batch_Point_Get")
			tk.MustQuery("explain format='brief' select p" + pred + "p <= " + expr).CheckContain("TableRangeScan")
			tk.MustQuery("select concat(" + fn + "(d,4)) from r").Check(testkit.Rows("1.2300"))
			tk.MustQuery("select r.v from l left join r on concat(" + fn + "(r.d,l.k+2))='1.23' where l.k=2").Check(testkit.Rows("20"))
			query := "select p from scales where d=1.23 and k=? and concat(" + expr + ")='1.23'"
			checkRebind(t, tk, query, "1", "4", testkit.Rows(), testkit.Rows("1.23"))
		})
	}
	t.Run("forced cache false filter", func(t *testing.T) {
		tk := newKit(t)
		tk.MustExec("set tidb_opt_fix_control='49736:ON'")
		checkRebind(t, tk, "select k from l where k=? and k+1=2", "2", "1", testkit.Rows(), testkit.Rows("1"))
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
	})
	t.Run("forced cache keeps dynamic digits", func(t *testing.T) {
		tk := newKit(t)
		tk.MustExec("set tidb_opt_fix_control='49736:ON'")
		const query = "select l.k,r.v from l left join r on round(r.d,l.k)=1.23 where l.k=?"
		checkRebind(t, tk, query, "0", "2", testkit.Rows("0 <nil>"), testkit.Rows("2 20"))
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
	})
	for _, cache := range []string{"1", "0"} {
		t.Run("cache="+cache+"/two parameters", func(t *testing.T) {
			tk := newKit(t)
			tk.MustExec("set tidb_enable_prepared_plan_cache=" + cache)
			tk.MustExec("prepare stmt from 'select l.k,r.v from l left join r on l.k=r.k and l.k=? where l.k=?'")
			tk.MustExec("set @a=2, @b=1")
			tk.MustQuery("execute stmt using @a,@b").Check(testkit.Rows("1 <nil>"))
			tk.MustQuery("execute stmt using @b,@b").Check(testkit.Rows("1 20"))
			tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows(cache))
			tk.MustExec("prepare stmt from 'select l.k,r.v from l left join r on l.k=r.k where l.k=? and l.k=1'")
			tk.MustQuery("execute stmt using @a").Check(testkit.Rows())
			tk.MustQuery("execute stmt using @b").Check(testkit.Rows("1 20"))
		})
		for _, tc := range []struct {
			predicate, first, second, wantFirst, wantSecond string
			checkHit                                        bool
		}{
			{"l.k=r.k and l.k=1 where l.k=?", "2", "1", "2 <nil>", "1 20", true},
			{"l.k=r.k and l.k=? where l.k=1", "2", "1", "1 <nil>", "1 20", true},
			{"l.k=r.k and l.k+1=2 where l.k=?", "2", "1", "2 <nil>", "1 20", false},
			{"concat(l.d)=concat(r.d-0.23) where l.d=?", "2", "1", "2 <nil>", "1 20", true},
			{"round(r.d,l.k)=1.23 where l.k=?", "0", "2", "0 <nil>", "2 20", false},
			{"truncate(r.d,l.k+0)=1.23 where l.k=?", "0", "2", "0 <nil>", "2 20", false},
		} {
			t.Run("cache="+cache+"/"+tc.predicate, func(t *testing.T) {
				tk := newKit(t)
				tk.MustExec("set tidb_enable_prepared_plan_cache=" + cache)
				query := "select l.k,r.v from l left join r on " + tc.predicate
				checkRebind(t, tk, query, tc.first, tc.second, testkit.Rows(tc.wantFirst), testkit.Rows(tc.wantSecond))
				if tc.checkHit {
					tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows(cache))
				}
			})
		}
	}
}
