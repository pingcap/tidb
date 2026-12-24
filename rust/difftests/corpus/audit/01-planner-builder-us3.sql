create table t1(a int, b int, c varchar(5), key(a))
create table t2(a int default 7, b int, c varchar(5), key(a))
create table t3(a int, b int, d int, key(a))
insert into t1 values(1,1,'a'),(2,2,'b'),(3,null,null),(null,4,'d')
insert into t2 values(1,1,'A'),(2,3,'c'),(4,4,'d'),(null,1,null)
insert into t3 values(1,1,1),(2,2,2),(4,3,3),(3,1,5)
-- expect-diff: open audit finding
select default(t2.a), t1.b from t1 join t2 using(a) order by 2
select default(a) from t1 join t2 using(a)
select a from t1 left join t2 using(a) where t2.a is null and (t1.b>1 or t1.b is null) order by 1
select a from (t1 left join t2 using(a)) where t2.a is null order by 1
select t2.a from t1 left join t2 using(a) order by t2.a limit 2
select a from t1 left join t2 using(a) order by t2.a desc limit 2
select a,b from t1 left join t2 using(a,b) order by t2.b,t1.b
select t1.c,t2.c from t1 join t2 using(c) order by 1
select t1.c from t1 join t2 using(c) group by t2.c
select t2.c from t1 join t2 using(c) group by t2.c
select t2.c,t1.c,c,count(*) from t1 join t2 using(c) group by t2.c,t1.c
select t2.c,t1.c from t1 join t2 using(c) group by c
select c from t1 join t2 using(c) group by t2.c
-- expect-diff: open audit finding
select max(t2.a),min(t1.a) from t1 left join t2 using(a)
-- expect-diff: open audit finding
select count(t2.a),count(a) from t1 left join t2 using(a)
-- expect-diff: open audit finding
select count(distinct t2.a) from t1 left join t2 using(a)
-- expect-diff: open audit finding
select group_concat(t2.a order by t2.a desc) from t1 left join t2 using(a)
-- expect-diff: open audit finding
select t2.a, count(*) from t1 left join t2 using(a) group by t2.a with rollup
select if(t2.a is null,'none',t2.a) x, count(*) from t1 left join t2 using(a) group by x order by x
select t2.a from t1 left join t2 using(a) union all select t2.a from t2 order by 1
select distinct a,t2.a from t1 left join t2 using(a) order by t2.a, a
select a from t1 left join t2 using(a) for update
select a from t1 left join t2 using(a) where t2.a between 1 and 2 order by 1
select /*+ inl_join(t2) */ a,t2.a from t1 left join t2 using(a) order by 1
select /*+ merge_join(t2) */ a,t2.a from t1 right join t2 using(a) order by 1,2
select * from t1 join t2 using(a) join t3 on t2.a=t3.a order by 1
select * from t1 join t2 using(a) left join t3 on t2.a=t3.a and t2.a=1 order by 1
select * from t3 join (t1 join t2 using(a)) on t2.a=t3.a order by 1
select * from t3 left join (t1 left join t2 using(a)) on t2.a=t3.a order by 1
select t2.* from t3 left join (t1 left join t2 using(a)) on t2.a=t3.a order by 1
select a from t1 join t2 using(a) join t3 on t3.a=t1.a
select t1.a from t1 join t2 using(a) where a=1
select t1.a from t1 join t2 using(a) where t1.a=t2.a order by 1
select t1.a from t1 left join t2 using(a) where coalesce(t2.a,a,9)=3
select t1.a from t1 left join t2 using(a) where a+t2.a=4
prepare s from 'select a,t2.a from t1 left join t2 using(a) where t2.a=? or t1.b=?'
set @p=1,@q=4
execute s using @p,@q
set @p=2,@q=1
execute s using @p,@q
create view v1 as select t1.a x, t2.a y, a z from t1 left join t2 using(a)
select * from v1 order by 1
create view v2 as select t2.c from t1 left join t2 using(c) where t2.c is null
select * from v2
create table ct as select a,t2.a y from t1 left join t2 using(a)
select * from ct order by 1
insert into ct select t2.a,a from t1 left join t2 using(a) where t2.a=2
select * from ct order by 1,2
