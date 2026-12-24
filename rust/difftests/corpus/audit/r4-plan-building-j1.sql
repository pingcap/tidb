create table t1(a int, b int, c int)
create table t2(a int, b int, d int)
create table t3(a int, b int, e int)
create table t4(a int, b int, f int)
insert into t1 values(1,1,1),(2,2,2),(3,null,3)
insert into t2 values(1,1,10),(2,3,20),(null,4,40)
insert into t3 values(1,1,100),(2,2,200)
insert into t4 values(1,1,7),(2,2,8)
select t2.a from t1 join t2 using(a) join t3 on t3.b=t1.b
-- expect-diff: open audit finding
select t2.a from t1 join t2 using(a) join t3 on t3.b=t1.b join t4 on t4.b=t1.b
-- expect-diff: open audit finding
select t2.a,t1.a from t1 join t2 using(a) join t3 on t3.b=t1.b left join t4 on t4.b=t1.b
select t2.a from (t1 join t2 using(a) join t3 on t3.b=t1.b) join t4 using(b)
-- expect-diff: open audit finding
select t2.a from t4 right join (t1 left join t2 using(a) join t3 on t3.b=t1.b) on t4.b=t1.b
-- expect-diff: open audit finding
select t2.a from t4 join (t1 left join t2 using(a) join t3 on t3.b=t1.b) on t4.b=t1.b order by t2.a
-- expect-diff: open audit finding
select t2.a,count(*) from t1 left join t2 using(a) join t3 on t3.b=t1.b join t4 on t4.b=t1.b group by t2.a
-- expect-diff: open audit finding
select * from t1 left join t2 using(a) join t3 on t3.b=t1.b join t4 on t4.b=t1.b where t2.a is null
select * from t1, lateral (with recursive c as (select t1.a x union all select x+1 from c where x< 4) select * from c) d
select * from t1, lateral (with c as (select a+t1.a x from t2) select c1.x y, c2.x z from c c1 join c c2 on c1.x=c2.x) d
select * from t1 left join lateral (with recursive c as (select t1.a x union select x+1 from c where x< t1.a+2) select sum(x) from c) d on true
-- expect-diff: open audit finding
select * from t1 join lateral (select t2.a x from t2 where t2.b=t1.b) d on d.x = (select max(a) from t3)
-- expect-diff: open audit finding
select * from t1 join lateral (select t2.a x from t2 where t2.b=t1.b) d on exists(select 1 from t3)
-- expect-diff: open audit finding
select * from t1 join lateral (select t2.a x from t2 where t2.b=t1.b) d on exists(select 1 from t3 where t3.a=d.x)
-- expect-diff: open audit finding
select * from t1 join lateral (select t2.a x from t2 where t2.b=t1.b) d on d.x in (select a from t3)
select * from t1 join t2 on t1.a=t2.a and t2.b = (select max(b) from t3 where t3.a=t1.a)
select * from t1 left join t2 on t1.a=t2.a and t2.b >= (select min(b) from t3)
select * from t1 join t2 on t1.a in (select a from t3)
select * from t1 natural join t2 join lateral (select t2.a+t1.b q) x
select * from t1 join t2 using(a) join lateral (select t2.a+t1.b q) x on x.q>0
select * from t1 natural left join t2 natural right join t3
select t1.a,t2.a,t3.a from t1 natural left join t2 natural right join t3
select t1.*,t3.* from t1 natural left join t2 natural right join t3
select * from (t1 cross join t2) natural join t3
select * from t3 natural join (t1 cross join t2)
select * from t1 join t2 using(a,b,zz)
select * from t1 join t2 using(a,A)
select b from t1 join t2 using(a)
select t1.b from t1 join t2 using(a) join t3 using(b)
select b from t1 join t2 using(a) join t3 using(a)
select * from t1 join t2 using(a) join t3 using(a) join t4 using(a) where t3.a=1 and t2.a=1
select t3.a,t2.a from t1 right join t2 using(a) left join t3 using(a) order by t2.a, t1.a
select * from (select 1 a, 2 a) x
-- expect-diff: open audit finding
select * from (select 1 a, 2 A) x
select * from (select 1, 1) x
select * from (select 1 a, 2 b) x(c)
select * from (select 1 a, 2 b) x(c,c)
select x.d,c from (select 1 a, 2 b) x(c,d)
select dt.* from t1 join (t2 join t3 using(a)) on t1.a=t2.a join lateral (select t3.a q, t2.b) dt
select a from t1 where (select t2.a from t2 join t3 using (a) where t3.a=t1.a)
