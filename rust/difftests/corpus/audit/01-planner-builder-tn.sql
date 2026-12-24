create table t1(a int primary key, b int, c varchar(5))
create table t2(a int, b int, unique key(b))
insert into t1 values(1,1,'a'),(2,2,'b'),(3,null,null),(4,4,'d'),(5,2,'e')
insert into t2 values(1,1),(2,3),(4,4),(null,2),(9,null)
select * from t1 order by a limit 18446744073709551615 offset 2
select * from t1 left join t2 on t1.b=t2.a order by t1.a limit 18446744073709551615 offset 2
select * from t1 left join t2 on t1.b=t2.b order by t1.a limit 18446744073709551615 offset 2
select * from t1 left join t2 on t1.b=t2.b limit 18446744073709551615 offset 4
select count(*) from (select * from t1 left join t2 on t1.b=t2.a limit 18446744073709551615 offset 3) x
(select a from t1) union all (select a from t2) order by a limit 18446744073709551615 offset 3
select count(*) from ((select a from t1) union all (select a from t2) limit 18446744073709551615 offset 3) x
select a from t1 order by a limit 9223372036854775808 offset 9223372036854775808
select 1 limit 0
select 1 limit 1 offset 1
select 1 from dual where 1 limit 1 offset 0
select (select 5 limit 1 offset 1)
select (select a from t1 x where x.a=t1.b order by t1.a limit 1) from t1 order by t1.a
select (select x.c from t1 x order by t1.a, x.a desc limit 1) from t1 order by t1.a
select (select x.c from t1 x order by t1.a limit 4,1) is null from t1 order by t1.a limit 1
select a,(select max(b) from t2 where t2.b<=t1.a) m from t1 order by m desc, a limit 2
select a,(select max(b) from t2 where t2.b<=t1.a) m from t1 order by a limit 2 offset 1
select * from (select * from t1 order by b desc, a limit 3) x order by a limit 2
select * from (select * from t1 order by b desc, a limit 3) x order by c desc limit 1
select a, sum(b) over (order by a) s from t1 order by s desc limit 2
select a, b+0 x from t1 order by x, a limit 3
select a, @v:=a from t1 order by a desc limit 2
select a, @v:=a+1 x from t1 order by x desc limit 2
select 1 x from t1 order by x, a desc limit 2
select t1.a,t2.b from t1 right join t2 on t1.b=t2.b order by t2.b,t1.a limit 2,2
select t1.a,t2.b from t1 left join t2 on t1.b=t2.b order by t2.b,t1.a limit 1,2
select t1.a,t2.b from t1 left join t2 on t1.b=t2.b order by t1.b+1,t1.a limit 1,2
select t1.a,t2.b from t1 left join t2 on t1.b=t2.b and t1.a>2 order by t1.b+1,t1.a limit 1,2
select t1.a from t1 left join t2 on t1.b<=>t2.b order by t1.a limit 3,4
select t1.a,t2.b from t1 left join t2 on t1.b<=>t2.b order by t1.a limit 1,4
select t1.a in (select b from t2) x, a from t1 order by a limit 2,2
select a from t1 where a in (select b from t2 order by a limit 10) order by a limit 1,1
select a from t1 where exists(select 1 from t2 where t2.b=t1.a limit 0) order by a
select a from t1 where exists(select 1 from t2 where t2.b=t1.a limit 5,1) order by a
select a from t1 where exists(select 1 from t2 where t2.b<=t1.a limit 2,1) order by a
select a from t1 where exists(select 1 from t2 where t2.b<=t1.a order by a limit 2,1) order by a
select a from t1 where exists(select count(*) from t2 where t2.b<=t1.a having count(*)>2) order by a
select a from t1 where exists(select count(*) from t2 where t2.b<=t1.a limit 1,1) order by a
select a from t1 where exists(select t2.b from t2 where t2.b<=t1.a group by t2.b having t2.b>3) order by a
select a from t1 where exists(select t2.b from t2 where t2.b<=t1.a union select 9 where 0) order by a
select a from t1 where a = any(select max(b) from t2 where t2.b<=t1.a) order by a
select a from t1 where a >= all(select b from t2 where t2.b is not null) order by a
select a from t1 where a >= all(select b from t2) order by a
select a from t1 where a <> all(select b from t2) order by a
select a from t1 where a <> any(select b from t2) order by a
select a from t1 where a = all(select b from t2 where t2.b=t1.a) order by a
select distinct b from t1 order by b limit 2
select distinct b from t1 left join (select 1) z on 1 order by b desc limit 1,2
select count(*) from t1 group by b order by b limit 1,1
select b, count(*) c from t1 group by b order by c desc, b limit 1
with c as (select a from t1 order by a desc limit 3) select * from c order by a limit 1
with c as (select a from t1 order by a desc limit 3) select x.a,y.a from c x, c y where x.a=y.a order by 1 limit 1,1
with recursive c as (select 1 n union all select n+1 from c where n<10 limit 3 offset 2) select * from c
with recursive c as (select 1 n union all select n+1 from c limit 4) select * from c order by n desc limit 2
