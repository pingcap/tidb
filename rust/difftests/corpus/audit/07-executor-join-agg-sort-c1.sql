create table t(a int, b int, c varchar(10), d decimal(10,2), key(a))
insert into t values(1,2,'a',1.5),(2,3,'b',2.5),(3,null,'A',null),(null,4,null,3.25),(5,1,'c',0),(1,2,'a',1.5)
with recursive x(n) as (select 1 union all select n+1 from x where n<1001) select count(*),max(n) from x
with recursive x(n) as (select 1 union all select n+1 from x where n<1002) select count(*),max(n) from x
with recursive x(n) as (select 1 union all select n+1 from x) select n from x limit 5
with recursive x(n) as (select 1 union all select n+1 from x) select n from x limit 5 offset 1000
with recursive x(n) as (select 1 union all select n+1 from x limit 7) select * from x
with recursive x(n) as (select 1 union all select n+1 from x limit 3,4) select * from x
with recursive x(n) as (select 1 union all select n+1 from x limit 0) select * from x
with recursive x(n) as (select 1 union select n+1 from x limit 3) select * from x
with recursive x(n) as (select 1 union all select n+1 from x limit 2000) select count(*) from x
set @@session.cte_max_recursion_depth=0
with recursive x(n) as (select 1 union all select n+1 from x where n<3) select * from x
with recursive x(n) as (select 1 union all select n+1 from x where n<1) select * from x
with recursive x(n) as (select 1) select * from x
with recursive x(n) as (select 1 where 0 union all select n+1 from x where n<1) select * from x
set @@session.cte_max_recursion_depth=1
with recursive x(n) as (select 1 union all select n+1 from x where n<2) select * from x
with recursive x(n) as (select 1 union all select n+1 from x where n<3) select * from x
set @@session.cte_max_recursion_depth=-1
show warnings
select @@cte_max_recursion_depth
set @@session.cte_max_recursion_depth=4294967296
show warnings
select @@cte_max_recursion_depth
set @@session.cte_max_recursion_depth=1000
with recursive x(n) as (select 1 union distinct select n%5+1 from x) select * from x
with recursive x(n,s) as (select 1,'a' union distinct select n+1,concat(s,'b') from x where n<5) select * from x
with recursive x(n,s) as (select 1,cast('a' as char(10)) union distinct select n+1,concat(s,'b') from x where n<5) select * from x
with recursive x(n,s) as (select 1,cast('a' as char(3)) union all select n+1,concat(s,'b') from x where n<5) select * from x
show warnings
with recursive x(n) as (select 1 union all select n+0.6 from x where n<5) select * from x
with recursive x(n) as (select 1.0 union all select n/3 from x where n>0.001) select * from x
with recursive x(n) as (select cast(1 as signed) union all select n*100000000000 from x where n<1e30) select * from x
with recursive x(n) as (select null union all select 1 from x where n is null) select * from x
with recursive x(n) as (select a from t union select a+1 from x where a<4) select * from x
with recursive x(n) as (select a from t union select n+1 from x where n<4) select * from x
with recursive x(n) as (select a from t union all select n+1 from x where n<4) select * from x
with recursive x(n,m) as (select a,b from t union select x.n+1,t.b from x join t on x.n=t.a where n<4) select * from x
with recursive x(n,m) as (select a,b from t union select x.n+1,t.b from x left join t on x.n=t.a where n<4) select * from x
with recursive x(n,m) as (select a,c from t union select x.n+1,t.c from x left join t on x.n=t.a where n<4) select * from x
with recursive x(c) as (select c from t union select lower(c) from x) select * from x
with recursive x(c) as (select c collate utf8mb4_general_ci from t union select upper(c) from x) select * from x
with recursive x as (select 1 as n union all select 2 union all select n+2 from x where n<6) select * from x
with recursive x as (select 1 as n union all select 2 union all select n+2 from x where n<6 union all select n+3 from x where n<4) select * from x
with recursive x as (select 1 as n union all select 2 union all select n+2 from x where n<6 union select n+3 from x where n<4) select * from x
with recursive x as (select 1 as n union select 1 union all select n+2 from x where n<6) select * from x
with recursive x as (select 1 as n union all select n+1 from x where n<3), y as (select n from x union all select n*2 from y where n<5) select * from x,y
with recursive x as (select 1 as n union all select n+1 from x where n<3) select * from x a join x b on a.n=b.n+1
with recursive x as (select 1 as n union all select n+1 from x where n<3) select * from x a where exists (select 1 from x b where b.n>a.n)
with recursive x as (select 1 as n union all select sum(n) from x where n<3) select * from x
with recursive x as (select 1 as n union all select n+1 from x where n<3 order by n) select * from x
with recursive x as (select 1 as n union all select distinct n+1 from x where n<3) select * from x
with recursive x as (select 1 as n union all select n+1 from x where n<3 group by n) select * from x
with recursive x as (select 1 as n union all select row_number() over() from x where n<3) select * from x limit 5
with recursive x as (select 1 as n union all select n+1 from x a join x b using(n)) select * from x limit 5
with recursive x as (select 1 as n union all select t.a from t left join x on t.a=x.n) select * from x limit 5
with recursive x as (select 1 as n union all select n+1 from t where a in (select n from x)) select * from x limit 5
with recursive x as (select n from x) select * from x
with recursive x as (select n+1 from x union all select 1) select * from x
with recursive x(a,b) as (select 1 union all select a+1 from x) select * from x
with x as (select * from t) select * from x where a>1 union all select * from x where b>2
with x as (select a,sum(b) s from t group by a) select * from x join x y using(a)
with x as (select /*+ merge() */ * from t) select x.a,y.b from x join x y on x.a=y.a
select a,(with y as (select * from t t2 where t2.a>t1.a) select count(*) from y) from t t1
select a,(with recursive y(n) as (select t1.a union all select n+1 from y where n<4) select count(*) from y) from t t1
select a,(with recursive y(n) as (select t1.a union all select n+1 from y where n<4) select group_concat(n) from y) from t t1
select a,(with recursive y(n) as (select 1 union all select n+1 from y where n<t1.a) select sum(y1.n) from y y1,y y2) from t t1
select /*+ hash_agg() */ count(*) from (with recursive x(n) as (select 1 union all select n+1 from x where n<500) select n%7 m from x group by m) t
insert into t(a) with recursive x(n) as (select 100 union all select n+1 from x where n<103) select n from x
update t join (with recursive x(n) as (select 100 union all select n+1 from x where n<101) select * from x) y on t.a=y.n set b=n
delete from t where a in (with recursive x(n) as (select 100 union all select n+1 from x where n<102) select n from x)
select * from t
with recursive x(n) as (select 1 union all select n+1 from x where n<10) select * from x order by n desc limit 2,3
with recursive x(n,p) as (select 1,cast('' as char(100)) union all select n+1,concat(p,n) from x where n<10) select max(p),count(distinct p) from x
with recursive f(a,b) as (select 0,1 union all select b,a+b from f where b<1e18) select max(b) from f
with recursive f(a,b) as (select 0,1 union all select b,a+b from f) select max(b) from f
with recursive f(a) as (select 1 union all select a/0 from f where a is not null) select * from f
with recursive f(a) as (select 1 union all select a+1 from f where a<5 and (select count(*) from f)>0) select * from f
with recursive c as (select 1 as x union all select x+1 from c where x<5), d as (select x from c where x%2 union select x*10 from c) select * from d
(with recursive c as (select 1 as x union all select x+1 from c where x<5) select * from c) union all (with c as (select 9) select * from c)
with recursive c as (select 1 as x, 'a' as y from dual union all select x+1, repeat('z',x) from c where x<5) select * from c
set sql_mode=''
with recursive c as (select 1 as x, 'a' as y from dual union all select x+1, repeat('z',x) from c where x<5) select * from c
show warnings
