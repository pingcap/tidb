create table t1(a int, b int)
create table t2(a int, b int)
create table t3(a int, c int)
insert into t1 values(1,1),(1,2),(2,3),(null,4),(5,5)
insert into t2 values(1,2),(2,2),(3,1),(null,1)
insert into t3 values(1,7),(3,8),(null,9)
select t1.b from t1 join t2 using(a) where t2.a > 0
select t1.b, t2.a from t1 left join t2 using(a)
select a, t1.a, t2.a from t1 right join t2 using(a)
select a, t1.a, t2.a from t1 right join t2 using(a) where t1.a is null
-- expect-diff: open audit finding
select t1.b, (select max(c) from t3 where t3.a = t2.a) from t1 left join t2 using(a)
select t1.b, (select max(c) from t3 where t3.a = t2.a) from t1 left join t2 using(a) where t2.a is null
-- expect-diff: open audit finding
select t1.b, (select max(c) from t3 where t3.a > t2.a limit 1) from t1 left join t2 using(a)
-- expect-diff: open audit finding
select t1.b, (select /*+ no_decorrelate() */ max(c) from t3 where t3.a = t2.a) from t1 left join t2 using(a)
-- expect-diff: open audit finding
select t1.b from t1 left join t2 using(a) where exists (select /*+ no_decorrelate() */ 1 from t3 where t3.a = t2.a)
-- expect-diff: open audit finding
select t1.b from t1 left join t2 using(a) where not exists (select /*+ no_decorrelate() */ 1 from t3 where t3.a >= t2.a)
select t1.b, (select max(c) from t3 where t3.a >= t2.a) from t1 left join t2 using(a) where t2.a > 1 or t2.a is null
select t1.b, (select max(c) from t3 where t3.a >= t1.b) from t1 left join t2 using(a) where t2.a > 1 or t2.a is null
select t1.b, (select max(c) from t3 where t3.a >= t1.b) from t1 left join t2 using(a) having t2.a > 1
-- expect-diff: open audit finding
select t1.b, (select max(c) from t3 where t3.a >= t1.b) from t1 left join t2 using(a) order by t2.a
select t2.a, x.c from t1 left join t2 using(a) join lateral (select c from t3 where t3.a = t2.a) x
select t2.a, x.c from t1 left join t2 using(a) left join lateral (select c from t3 where t3.a = t2.a) x on true
select t1.b, x.c from t1 left join t2 using(a) left join lateral (select c from t3 where t3.a = t2.a) x on true
select t1.b, x.c from t1 left join t2 using(a) left join lateral (select max(c) c from t3 where t3.a = t2.a) x on true
select t1.b, x.c from t1 left join t2 using(a) left join lateral (select count(c) c from t3 where t3.a = t2.a) x on true
select t1.b, x.c from t1 left join t2 using(a) left join lateral (select count(c) c from t3 where t3.a = t2.a group by t3.a) x on true
select t1.b, x.c from t1 left join t2 using(a) left join lateral (select c from t3 where t3.a > t2.a order by c desc limit 1) x on true
select * from t1 natural join t2
select * from t1 natural left join t2 natural left join t3
select t3.a, t2.a, t1.a, a from t1 natural left join t2 natural left join t3
select t3.a, t2.a, t1.a, a from t1 left join t2 using(a) left join t3 using(a)
select t3.a, t2.a, t1.a, a from t1 left join t2 using(a) right join t3 using(a)
select t3.a, t2.a, t1.a, a from t1 right join t2 using(a) right join t3 using(a)
-- expect-diff: open audit finding
select count(t2.a), a from t1 left join t2 using(a) group by a
-- expect-diff: open audit finding
select count(t2.a), a from t1 left join t2 using(a) group by a having count(t1.a)>0
select 1 from (select t2.a as z from t1 left join t2 using(a) where t2.b is not null) x join t3 on x.z=t3.a
select x.a from (select t2.a from t1 left join t2 using(a)) x join t3 using(a)
select x.a, t3.a from (select t2.a from t1 left join t2 using(a)) x left join t3 using(a) where t3.a is null
