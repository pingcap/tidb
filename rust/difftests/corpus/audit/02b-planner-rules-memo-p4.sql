create table t1(a int, b int)
create table t2(a int, b int)
insert into t1 values(1,1),(1,2),(2,3)
insert into t2 values(1,2),(2,2)
select * from (select sum(b) as s from t2 having count(a) > 0) x
select 1 from (select sum(b) as s from t2 having count(a) > 0) x
select * from t1 join (select sum(b) as s from t2 having count(a) > 0) x on 1
select * from t1 join (select sum(b) as s from t2 having count(a) > 0) x on x.s=t1.b
select * from t1 left join (select sum(b) as s from t2 having count(a) > 0) x on 1
select * from t1 left join (select sum(b) as s from t2 having count(a) > 0) x on x.s=t1.b
select * from t1 left join (select a as s from t2 group by a having count(b) > 0) x on x.s=t1.b
select 1 from t1 left join (select a as s from t2 group by a having count(b) > 0) x on x.s=t1.b
select 1 from t1 join (select a as s from t2 group by a having count(b) > 0) x on x.s=t1.b
select 1 from t1 join (select a as s from t2 group by a having count(b) > 0) x
select 1 from t1 join (select a as s from t2 group by a having count(b) > 0) x join t1 y on x.s=y.b
select 1 from t1 left join (select a as s from t2 group by a having count(b) > 0) x on 1 join t1 y on x.s=y.b
select 1 from t1 left join (select a as s from t2 group by a having count(b) is not null) x on 1 join t1 y on x.s=y.b
select 1 from t1 left join (select a as s, sum(b) z from t2 group by a having count(b) is not null) x on 1 join t1 y on x.s=y.b
-- expect-diff: open audit finding
select 1 from t1 left join (select sum(b) z from t2 having count(b) is not null) x on 1 join t1 y on x.z=y.b
-- expect-diff: open audit finding
select 1 from t1 left join (select sum(b) z from t2 having count(b) is not null) x on 1 left join t1 y on x.z=y.b
select 1 from t1 join (select sum(b) z from t2 having count(b) is not null) x join t1 y on x.z=y.b
select 1 from t1 join (select 1 as c from t2 having sum(b) > 1) x left join t1 y on x.c=1
-- expect-diff: open audit finding
select x.c from t1 left join (select 1 as c from t2 having sum(b) > 1) x on 1 left join t1 y on x.c=1
-- expect-diff: open audit finding
select x.c, (select sum(z.a) from t1 z where z.b = y.a) from (select 1, 1 as c from t2 having sum(b) > 1) x left join t1 y on 1
select x.c, (select sum(z.a) from t1 z where z.b = y.a) from (select 1, 1 as c from t2) x left join t1 y on 1
