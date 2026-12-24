create table t(a int, b varchar(10), c decimal(5,2), d datetime)
insert into t values(1,'x',1.5,'2020-01-01'),(2,'y',null,null),(1,'x',1.5,'2020-01-01'),(null,null,2,null)
create table u(a bigint unsigned, b char(3), c double, d date)
insert into u values(1,'x',1.5,'2020-01-01'),(18446744073709551615,'zz',2.5,'2021-01-01')
select a from t union select a from u order by a
select a from t union all select a from u order by a
select a,b from t union select a,b from u order by a,b
select a from t union select a,b from u
-- expect-diff: open audit finding
select c from t union select c from u order by 1
select d from t union select d from u order by 1
select a from t union select b from t order by 1
select a from t union select d from t order by 1
select a x from t union select b from t order by a
select a x from t union select b from t order by x limit 1
select a from t union select a from u order by t.a
select a from t union select a from u order by a+1
select a from t union select a from u order by 2
(select a from t order by a limit 1) union all (select a from u order by a limit 1) order by a
(select a from t order by a desc limit 1) union all select 5 order by 1
select a from t order by a union select 1
select a from t limit 1 union select 1
select a from t except select a from u order by a
select a from t except all select a from u
select a from t intersect select a from u order by a
select a from t intersect all select a from u
select a from t union all select a from u intersect select 1 order by a
select a from t union select 1 union all select 1 order by a
select a from t union all select 1 union select 1 order by a
select 1 union select 1 union all select 1
select null union select 1 order by 1
select null union select null
select 1 union select 'a' order by 1
select 1.5 union select 1 order by 1
select 1 union select -1 union select 18446744073709551615 order by 1
select cast(1 as unsigned) union select -1 order by 1
select 'a' union select 'A' order by 1
select 'a' collate utf8mb4_general_ci union select 'A' collate utf8mb4_bin
select a from t union select a from u for update
select a from t union select sum(a) from u order by 1
select count(*) from (select a from t union select a from u) x
select * from (select a from t union all select a from u) x where a=1
select a from t where a in (select a from u union select 2) order by a
select (select 1 union select 1)
select (select 1 union select 2)
select a from t union all select a from t order by a limit 2 offset 1
select a from t union all (select a from t) order by b
with c as (select 1 a) select * from c union all select * from c
-- expect-diff: open audit finding
with c as (select 1 a), c as (select 2) select * from c
with c(a,b) as (select 1) select * from c
with c(a,b) as (select 1,2) select b,a from c
-- expect-diff: open audit finding
with c(a,a) as (select 1,2) select * from c
with recursive c as (select 1 a union all select a+1 from c where a<5) select * from c
with recursive c as (select 1 a union select a%3+1 from c) select * from c order by a
with recursive c as (select 1 a union all select a+1 from c) select * from c
with recursive c as (select 1 a union all select a+1 from c limit 5) select * from c
with recursive c as (select 1 a union all select a+1 from c limit 5 offset 2) select * from c
with recursive c as (select 1 a union all select a+1 from c order by a limit 5) select * from c
with recursive c as (select 1 a union all select sum(a) from c) select * from c
with recursive c as (select 1 a union all select distinct a+1 from c where a<3) select * from c
with recursive c as (select 1 a union all select a+1 from c where a<3 group by a) select * from c
with recursive c as (select 1 a union all select a+1 from c where a<3 limit 1) select * from c
with recursive c as (select 1 a union all (select a+1 from c where a<3 order by a)) select * from c
with recursive c as (select a from c) select * from c
with recursive c as (select a from c union all select 1) select * from c
with recursive c as (select 1 a union all select c.a+1 from c, c c2 where c.a<3) select * from c
with recursive c as (select 1 a union all select a+1 from (select * from c) x where a<3) select * from c
with recursive c as (select 1 a union all select 2 where exists(select 1 from c where a<2)) select * from c
with recursive c as (select 1 a union all select t.a+1 from t left join c on c.a=t.a) select * from c
with recursive c as (select 1 a union all select c.a+1 from c left join t on c.a=t.a where c.a<3) select * from c
with recursive c as (select 1 a union all select row_number() over () from c where a<2) select * from c
with recursive c as (select 1 a, 2 b union all select a+1 from c) select * from c
with recursive c as (select 1 a union all select 'abc' from c where a=1) select * from c
with recursive c as (select 'a' a union all select concat(a,'b') from c where length(a)<4) select * from c
with recursive c as (select cast('a' as char(10)) a union all select concat(a,'b') from c where length(a)<4) select * from c
with recursive c as (select 1 a union all select a+0.5 from c where a<3) select * from c
with recursive c as (select 1 a except select a from c) select * from c
with recursive c as (select 1 a union all select a+1 from c where a<3 union all select a+2 from c where a<3) select * from c order by a
with recursive c as (select 1 a union all select a+1 from c where a<3 union select a+2 from c where a<3) select * from c order by a
with recursive c as (select 1 a union select a+1 from c where a<3 union all select a+2 from c where a<3) select * from c order by a
with recursive c as (select 1 a union all select 2 union all select a+1 from c where a<3) select * from c order by a
with recursive c as (select 1 a union all select a+1 from c where a<3 union all select 9) select * from c order by a
with recursive c as (select 1 a), d as (select a+1 b from c union all select b+1 from d where b<4) select * from c,d order by b
with c as (select a from t), d as (select * from c) select * from d order by a
with d as (select * from c), c as (select 1) select * from d
with t as (select 9 a) select * from t
with t as (select a from t where a=1) select * from t
with c as (select a from t) select (select count(*) from c), a from c order by a
with c as (select a from t) select * from c c1 join c c2 on c1.a=c2.a order by 1
with c as (select a from t) select * from t where a in (select a from c) order by a
select * from (with c as (select 1 a) select * from c) x
select (with c as (select max(a) m from t) select m from c)
select a,(with c as (select max(b) m from t t2 where t2.a=t.a) select m from c) from t order by a
select a from t where exists(with c as (select 1 from u where u.a=t.a) select * from c)
with c as (select a from t for update) select * from c order by a
with c as (select 1 a) update t set a=9 where a in (select a from c)
select a from t order by a
with c as (select 9 a) delete from t where a in (select a from c)
select a from t order by a
insert into t(a) with c as (select 7 a) select * from c
with recursive c as (select 1 a union all select a+1 from c where a<3) select /*+ merge(c) */ * from c
with c as (select /*+ merge() */ a from t) select * from c order by a
set cte_max_recursion_depth=3
with recursive c as (select 1 a union all select a+1 from c where a<3) select * from c
with recursive c as (select 1 a union all select a+1 from c where a<9) select * from c
set cte_max_recursion_depth=0
with recursive c as (select 1 a union all select a+1 from c where a<1) select * from c
set cte_max_recursion_depth=1000
select a,b,count(*) from t group by a,b with rollup order by a,b
select a,grouping(a),count(*) from t group by a with rollup order by a,2
select grouping(b) from t group by a with rollup
select grouping(a) from t group by a
select a+1,count(*) from t group by a+1 with rollup order by 1,2
select a from t group by a with rollup having grouping(a)=1
select a,sum(c) over (order by a) from t group by a with rollup
select a x,count(*) from t group by x with rollup order by grouping(x),x
select count(distinct a,b) from t
select count(a,b) from t
select sum(distinct a),avg(a),count(*),bit_or(a),max(b),min(d) from t
select group_concat(distinct b order by b desc separator '|') from t
select group_concat(a,b order by 1) from t
select group_concat(a order by 2) from t
select group_concat(a order by 3) from t
select any_value(b) from t
select a,any_value(b) from t group by a order by a
select sum(sum(a)) from t
select sum(a) from t where sum(a)>1
select a from t group by sum(a)
select a s, sum(a) from t group by s order by sum(a),s
select max(a) m from t having m>1
-- expect-diff: open audit finding
select max(a) m from t order by max(m)
select a from t order by sum(a)
select 1 from t having count(*)>1
select 1 from t order by count(*)
select count(*) from t group by null
select a from t limit 0
select sum(a) from t limit 0
select count(*) from t where 1=0
select a,count(*) from t where 1=0 group by a
select 1 where 1=0
select 1 having 0
select *
select * from dual
select 1 from dual where 1
select 1 a from dual order by a
