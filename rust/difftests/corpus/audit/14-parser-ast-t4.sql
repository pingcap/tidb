create table t(a int, b int, c int, d date, s varchar(20), j json, key ia(a), key `ib`(b))
insert into t values (1,2,3,'2020-01-01',' x ','[1]'),(4,5,6,'2021-01-01','y','{}')
create table t1(a int, e int)
insert into t1 values (1,10),(7,70)
create table t2(a int, f int)
insert into t2 values (1,100),(8,80)
-- expect-diff: open audit finding
select * from {oj t left join t1 on t.a=t1.a}
-- expect-diff: open audit finding
select t.a from {oj t left outer join t1 on t.a=t1.a}, t2
select count(*) from t join dual
select count(*) from dual, t
select 1 from dual where 1=0
-- expect-diff: open audit finding
select * from (table t1) x
-- expect-diff: open audit finding
select * from (table t1)
-- expect-diff: open audit finding
select * from ((table t1)) x
select * from (values row(1,2)) x
select * from ((values row(1,2)) union (values row(3,4))) x
select * from t1 full outer join t2 on t1.a=t2.a
select * from t1 full join t2 on t1.a=t2.a
select * from t1 full join t2
-- expect-diff: open audit finding
select 1 limit 1 order by 1
-- expect-diff: open audit finding
select 1 from t for update limit 1
-- expect-diff: open audit finding
select a from t order by a order by a
-- expect-diff: open audit finding
select a from t limit 1 limit 2
select a from t limit 1 offset 1
select a from t order by a limit 1,1
select a from t fetch first row only
select a from t order by a fetch next 2 rows only
select a from t order by a fetch first 2 rows with ties
-- expect-diff: open audit finding
select a from t offset 1
-- expect-diff: open audit finding
select a from t offset 1 rows fetch next 1 row only
select a from t limit 18446744073709551615
select a from t limit 18446744073709551616
select a from t limit 1, 18446744073709551615
select a from t1 for update of t1
select a from t1 for update of t1 nowait
-- expect-diff: open audit finding
select a from t1 for update skip locked
select a from t1 for update wait 1
-- expect-diff: open audit finding
select a from t1 for update wait 1.5
select a from t1 for share wait 1
-- expect-diff: open audit finding
select a from t1 for share skip locked
select a from t1 lock in share mode
select a from t1 lock in share
select a from t1 for update for update
select a from t group by a with rollup
select a, b, sum(c) from t group by a, b with rollup
select a from t group by a asc with rollup
select a from t having a > 1
select a from t group by a having a > 1 window w as ()
select a from t window w as (order by a) order by a
select sum(a) over w from t window w as (order by a), w2 as (w)
-- expect-diff: open audit finding
select 1 window w as ()
-- expect-diff: open audit finding
select distinct all a from t
-- expect-diff: open audit finding
select all distinct a from t
select distinctrow a from t
select all a from t
select distinct distinct a from t
select sql_no_cache sql_cache high_priority low_priority straight_join a from t
select sql_calc_found_rows a from t limit 1
select a sql_no_cache from t
with x as (select 1) select * from x
with x(a) as (select 1), y as (select a+1 from x) select * from x, y
with recursive x as (select 1 as n union all select n+1 from x where n<5) select * from x
with recursive x(n) as (select 1 union distinct select n+1 from x where n<5 limit 3) select * from x
with x as (select 1) (select * from x)
-- expect-diff: open audit finding
with x as (select 1) (select * from x) union (select 2)
(with x as (select 1) select * from x)
(with x as (select 1) select * from x) union (select 5) order by 1
with x as (select 1) with y as (select 2) select * from x
with x as (with y as (select 2) select * from y) select * from x
with select as (select 1) select 1
with x as (select 1 union select 2 order by 1 limit 1) select * from x
with x as ((select 1) union (select 2)) select * from x
with x as ((select 1)) select * from x
with x as (table t1) select * from x
with x as (values row(1)) select * from x
with x as (select 1) table x
with x as (select 1) values row(1)
with x as (select 1) update t set b=b where a in (select * from x)
with x as (select 1) delete from t1 where a in (select * from x where 1=0)
with x as (select 1) insert into t1 select 1,1
insert into t1 with x as (select 5,6) select * from x
select 1 union select 2 union all select 2 order by 1 desc
select 1 union all select 1 intersect select 2
(select 1 union all select 1) intersect select 1
select 1 except select 1 union select 3
select 1 except all select 1 union select 3
select 1 intersect all select 1
select 2 union (select 1 order by 1 limit 1) limit 1
(select a from t order by a desc limit 1) union (select a from t1 order by a desc limit 1) order by 1
(select a from t limit 1) limit 2
(select a from t order by a desc limit 1) order by a
((select a from t)) order by a limit 1
((select a from t order by a) limit 1)
((select 1) union (select 2)) union (select 3)
select 1 union select 2 for update
(select 1) for update
select * from t t1 join t t2 join t1 t3 on t2.a=t3.a on t1.a=t2.a
select * from t join t1 join t2 on t1.a=t2.a
select * from t join t1 on t.a=t1.a left join t2 on t1.a=t2.a
select count(*) from t left join t1 on t.a=t1.a, t2
select count(*) from t, t1 left join t2 on t1.a=t2.a
select count(*) from t, t1 left join t2 on t.a=t2.a
select count(*) from (t, t1) left join t2 on t.a=t2.a
select count(*) from t join (t1, t2)
select count(*) from t right join (t1 join t2 on t1.a=t2.a) on t.a=t1.a
select count(*) from t join t1 right join t2 on t1.a=t2.a
select count(*) from t join t1 right join t2 on t1.a=t2.a on t.a=t1.a
select * from t natural join t1
select * from t natural left join t1
select * from t natural right outer join t1
select * from t natural inner join t1
select * from t natural natural join t1
select * from t inner join t1 using (a)
select * from t join t1 using (t.a)
select * from t join t1 using ()
select count(*) from t straight_join t1
select count(*) from t straight_join t1 on t.a=t1.a
select count(*) from t straight_join t1 using(a)
select count(*) from t left join t1
select count(*) from t join lateral (select t.a) x
select count(*) from t, lateral (select t.a) as x(y)
select count(*) from t, lateral (select t.a)
select count(*) from ((t))
select count(*) from (t) x
select count(*) from ((select 1) x)
select count(*) from ((select 1) x, t)
select count(*) from (((select 1) union select 2) x join t)
select count(*) from (select 1) as `x y`
-- expect-diff: open audit finding
select count(*) from (select 1) 'x'
select count(*) from (select 1) as 'x'
-- expect-diff: open audit finding
select count(*) from t 'x'
select count(*) from t as 'x'
select 1 as 'x', 2 as "y", 3 'z', 4 z
select 1 as ''
select a from t use index (ia)
select a from t use index ()
select a from t use index (primary)
select a from t use index for join (ia), t1
select a from t use index for order by (ia) ignore key (ib)
select a from t force index (`ia`,ib)
select a from t force index ()
-- expect-diff: open audit finding
select a from t use index ('ia')
select a from t use index (nosuch)
select a from t x use index (ia)
select a from t use index (ia) x
select a from t use index (ia), use index (ib)
select a from t partition (p0)
select a from t tablesample system (10 percent)
select a from t tablesample bernoulli (10 rows) repeatable (1)
select a from t tablesample (10)
select a from t as of timestamp '2020-01-01' as x
-- expect-diff: open audit finding
select * from ` `.t
select * from `t `
select * from .t
-- expect-diff: open audit finding
select * from test.t.a
-- expect-diff: open audit finding
select t.*, t.a, test.t.a, test.t.* from t
select *, a from t
-- expect-diff: open audit finding
select a, * from t
-- expect-diff: open audit finding
select t1.*, * from t1
-- expect-diff: open audit finding
select test.t . a from t
select a from t order by 1
select a,b from t order by 2 desc, 1
select a from t order by 0
select a from t order by 3
select a from t order by (1)
select a from t order by +1
select a from t order by '1'
select a from t order by 1.0
-- expect-diff: open audit finding
select a from t order by 18446744073709551615
select a from t group by 1
select a from t group by 2
select a from t group by 1+0
select count(*) from t group by 1
table t1
table t1 order by a desc limit 1
table t1 union table t2
values row(1,2), row(3,4)
values row(1,2), row(3,4) order by column_0 desc limit 1
values row(1), row(1,2)
values row()
values (1)
values row(default)
do 1, 2+3
do
select
select 1,
select from t
select * from t where
select * from t,
select 1 from
select 1 a b
select (select 1) x, (select a from t1 where a=1) as y
select (select 1 as x) + 1
select ((select 1)) + 1
select 1 from t where (a,b) in (select 1,2)
select 1 from t where a = all (select 1), 1
select 1 from t where a = any ((select 1))
select 1 from t where a > some (select 1)
select 1 from t where a = any (1,2)
