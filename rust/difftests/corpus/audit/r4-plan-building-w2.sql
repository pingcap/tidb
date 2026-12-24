create table t1(id int primary key, a int, b int)
create table t2(id int primary key, a int, b int)
insert into t1 values (1,1,10),(2,2,20),(3,3,30)
insert into t2 values (1,100,3),(2,200,2),(3,300,1)
select t1.a, sum(t2.a) over (order by t1.id) s from t1 join t2 using(id) order by 1
select t1.a, t2.a, sum(t2.a) over (order by t2.b) s from t1 join t2 using(id) order by 1
select t1.a, sum(t2.a) over () from t1 join t2 on t1.id=t2.id order by 1
select t1.a, row_number() over (order by t2.b) from t1 join t2 on t1.id=t2.id order by 1
select t1.b, row_number() over (order by t2.b) from t1 join t2 on t1.id=t2.id order by 1
select t1.b, row_number() over w from t1 join t2 on t1.id=t2.id window w as (order by t2.b) order by 1
select t1.b, count(*) over (partition by t2.b>1) from t1 join t2 on t1.id=t2.id order by 1
select t1.b, t2.b, first_value(t2.b) over (order by t1.id) from t1 join t2 on t1.id=t2.id order by 1
select t1.b from t1 join t2 on t1.id=t2.id order by row_number() over (order by t2.b)
select a+1 as a, sum(a) over (order by id) from t1 order by 1
select a from t1 where a not in ((select a from t2 where false)) order by 1
select a from t1 where a in ((select a from t2 where false)) or a=1 order by 1
select a, a not in ((select a from t2 where false)) from t1 order by 1
select a from t1 where a not in ((select 5 union select 1)) order by 1
select a from t1 where a in ((select 1)) order by 1
select a from t1 where (a,b) in ((select a,b from t1 where a=1)) order by 1
