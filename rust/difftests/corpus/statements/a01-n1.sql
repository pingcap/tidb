create table t1(a int, b int)
create table t2(a int, b int)
insert into t1 values(1,1),(2,2),(3,3)
insert into t2 values(1,10),(3,30)
select t1.a, t2.a, sum(t2.a) over (order by t1.a) from t1 left join t2 using(a) order by t1.a
select t1.a from t1 left join t2 using(a) having t2.a is null
select t1.a from t1 left join t2 using(a) order by t2.a, t1.a
select t2.a from t1 right join t2 using(a) order by t1.a
select t1.a from t1 natural left join t2 order by t2.a desc, t1.a
