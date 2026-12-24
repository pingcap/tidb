create table t1(a int primary key, b int, c int)
create table t2(a int primary key, b int, c int)
insert into t1 values(1,1,1),(2,1,1),(3,2,1)
insert into t2 values(1,1,1),(2,1,1),(3,2,1)
-- expect-diff: open audit finding
select distinct t1.* from t1 join t2 on t1.b=t2.b order by t2.a
-- expect-diff: open audit finding
select distinct t1.* from t1 join t2 on t1.b=t2.b order by t1.a+t2.a
-- expect-diff: open audit finding
select distinct x.* from (select b from t1) x join t2 on x.b=t2.b order by t2.c
select distinct * from (select b from t1) x order by b+1
select distinct * from t1 order by count(a)
select distinct b from t1 order by sum(a)
select distinct b from t1 group by b order by sum(a)
select distinct b, sum(a) from t1 group by b order by sum(a)+1
select distinct b, sum(a) from t1 group by b order by sum(c)
-- expect-diff: open audit finding
select distinct b, sum(a) from t1 group by b order by max(c)+1
-- expect-diff: open audit finding
select distinct a+b from t1 order by b+a
select distinct a+b from t1 order by a
select distinct abs(a) from t1 order by abs(a)+1
-- expect-diff: open audit finding
select distinct a+1 from t1 order by (select max(b) from t2 where t2.a=t1.b)
-- expect-diff: open audit finding
select distinct b x from t1 order by (select max(b) from t2 where t2.a=t1.b)
-- expect-diff: open audit finding
select distinct a from t1 order by (select max(b) from t2 where t2.a=t1.b)
select distinct b as a from t1 order by a
select distinct b as a from t1 order by a+1
select distinct b as a from t1 order by b+1
select distinct b as z from t1 order by z+1
select distinct a from t1 order by c+0
select distinct a c from t1 order by t1.c
select distinct a, a+b from t1 order by a+b+1
select distinct a, b from t1 order by a+b
select distinct 1 from t1 order by 1
select distinct 1 from t1 order by a
-- expect-diff: open audit finding
select distinct a from t1 order by row_number() over(order by b)
select distinct a from t1 union select 1 order by b
select distinct t1.a from t1 left join t2 using(a) order by a
-- expect-diff: open audit finding
select distinct t1.a from t1 left join t2 using(a) order by t2.a
select distinct t2.a from t1 left join t2 using(a) order by a
select distinct a from t1 left join t2 using(a) order by t1.a
-- expect-diff: open audit finding
select distinct b from t1 group by b order by b, a
select distinct b from t1 group by b,a order by a
-- expect-diff: open audit finding
select b from t1 group by b order by a
select a, b from t1 group by b
select a+1, b from t1 group by b
select a+b, b from t1 group by b
select b, max(a) from t1 group by b having a>1
select b, max(a) from t1
select b+1, max(a) from t1
select *, max(a) from t1
select * from t1 group by b
select * from t1 group by a
select (select a) from t1 group by b
select (select max(t2.a) from t2 where t2.a=t1.a) from t1 group by b
select b from t1 group by b having (select max(t2.a) from t2 where t2.a=t1.a)>0
select a,row_number() over(order by b) from t1 group by a
select b,row_number() over(order by a) from t1 group by b
select b,sum(a) over(partition by b) from t1 group by b
