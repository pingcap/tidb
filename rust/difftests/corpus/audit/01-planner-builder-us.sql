create table t1(a int, b int, c varchar(5))
create table t2(a int, b int, c varchar(5))
create table t3(a int, b int, d int, key(a))
insert into t1 values(1,1,'a'),(2,2,'b'),(3,null,null),(null,4,'d')
insert into t2 values(1,1,'A'),(2,3,'c'),(4,4,'d'),(null,1,null)
insert into t3 values(1,1,1),(2,2,2),(4,3,3),(3,1,5)
select t1.a,t2.a,t3.a from t1 join t2 using(a) join t3 on t3.a=t2.a order by 1,2,3
select t1.a,t2.a,t3.a from t1 left join t2 using(a) join t3 on t3.a=t2.a order by 1,2,3
select t1.a,t2.a,t3.a from t1 right join t2 using(a) join t3 on t3.a=t1.a order by 1,2,3
select t1.a,t2.a,t3.a from t1 right join t2 using(a) left join t3 on t3.a=t1.a order by 1,2,3
-- expect-diff: open audit finding
select t1.a,t2.a,l.x from t1 left join t2 using(a), lateral (select max(t3.b) x from t3 where t3.a<=t1.a) l order by 1,2,3
-- expect-diff: open audit finding
select t1.a,t2.a,l.x,t3.d from t1 left join t2 using(a) join lateral (select max(t3.b) x from t3 where t3.a<=t1.a) l on true join t3 on t3.a=t2.a order by 1,2,3,4
-- expect-diff: open audit finding
select t1.a,t2.a,l.x,t3.d from t1 right join t2 using(a) join lateral (select t2.a+1 x) l on true join t3 on t3.a=t1.a order by 1,2,3,4
select t1.a,t2.a,l.x,t3.d from t1 right join t2 using(a) left join lateral (select t1.a+1 x) l on true left join t3 on t3.a=t1.a where t1.b is null or t2.b>0 order by 1,2,3,4
select a from t1 left join t2 using(a) where t2.a is null order by 1
select a from t1 right join t2 using(a) where t1.a is null order by 1
-- expect-diff: open audit finding
select a,t1.a,t2.a from t1 right join t2 using(a) where exists(select 1 from t3 where t3.a=t1.a) order by 1,2,3
-- expect-diff: open audit finding
select a,t1.a,t2.a from t1 left join t2 using(a) where exists(select 1 from t3 where t3.a=t2.a) order by 1,2,3
-- expect-diff: open audit finding
select a,t1.a,t2.a from t1 left join t2 using(a) where t2.a in (select a from t3) or t1.b=4 order by 1,2,3
-- expect-diff: open audit finding
select a,(select max(d) from t3 where t3.a=t2.a) from t1 left join t2 using(a) order by 1,2
select a,count(*) from t1 left join t2 using(a) group by t2.a,a order by 1,2
select t2.a,count(*) from t1 left join t2 using(a) group by t2.a order by 1,2
select a,count(*) from t1 right join t2 using(a) group by t1.a order by 1,2
select a from t1 left join t2 using(a) order by t2.a,a
-- expect-diff: open audit finding
select a from t1 left join t2 using(a) group by a having max(t2.a) is null order by 1
-- expect-diff: open audit finding
select a from t1 left join t2 using(a) having t2.a is null order by 1
select * from t1 left join t2 using(a,c) order by 1,2,3,4
select * from t1 natural join t2 order by 1
select * from t1 natural left join t2 order by 1,2
select * from t1 natural right join t2 order by 1,2,3
select t1.*,t2.* from t1 natural right join t2 order by 4,5
select * from t1 join t2 using(a) join t3 using(a) order by 1
select * from t1 join t2 using(a) join t3 using(b)
select * from t1 join t2 using(a) natural join t3 order by 1
select * from t1 join (t2 join t3 using(a)) using(a) order by 1
select * from t1 left join (t2 join t3 using(a)) using(a) order by 1
select * from (t1 left join t2 using(a)) left join t3 using(a) order by 1
select t2.a from (t1 left join t2 using(a)) left join t3 using(a) order by 1
select t3.a,t2.a,t1.a from (t1 left join t2 using(a)) right join t3 using(a) order by 1
select * from (select t1.a,t2.a from t1 join t2 using(a)) x
select * from (select t1.a,t2.b from t1 join t2 using(a)) x join t2 using(a,b)
select t1.c,t2.c,c from t1 join t2 using(c) order by 1
select c,t1.c,t2.c from t2 right join t1 using(c) order by 1
select distinct t2.a from t1 left join t2 using(a) order by 1
-- expect-diff: open audit finding
select sum(t2.a) over(order by t1.a) from t1 left join t2 using(a) order by 1
-- expect-diff: open audit finding
with x as (select * from t1 join t2 using(a)) select * from x order by a
with x as (select a,t1.b from t1 join t2 using(a)) select * from x join t3 using(a) order by a
select a, t2.a from t1 left join t2 using(a) union select a, t3.a from t1 right join t3 using(a) order by 1,2
create view v as select a,t1.b x,t2.b y from t1 left join t2 using(a)
select * from v order by 1
-- expect-diff: open audit finding
show create view v
create view v2 as select * from t1 natural right join t2
-- expect-diff: open audit finding
show create view v2
select * from v2 order by a,b
create view v3 as select t2.a from t1 left join t2 using(a)
select * from v3 order by 1
delete t1 from t1 join t2 using(a) where t2.a=1
select * from t1 order by b
update t1 left join t2 using(a) set t1.c=concat(ifnull(t2.a,'n'))
select * from t1 order by b
