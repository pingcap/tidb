create table t1(a int, b int)
create table t3(a int, b int)
insert into t1 values(1,1),(1,2),(2,3)
insert into t3 values(10,20),(11,21)
select t1.b, sum(t3.b) over (partition by t1.b) from t1 join t3
select sum(t3.b) over (partition by t1.b) from t1 join t3
select count(t3.b) over (partition by t1.b) from t1 join t3
select t1.b, count(*) over (partition by t1.b) from t1 join t3
select t3.b, count(*) over (partition by t1.b) from t1 join t3
select t1.b, count(*) over (partition by t3.b) from t1 join t3
select count(*) over (partition by t1.b order by t3.b) from t1 join t3
select t1.b, sum(t3.b) over w from t1 join t3 window w as (partition by t1.b)
select x.b, sum(y.b) over (partition by x.b) from t1 x join t1 y
select x.b, y.b from t1 x join t1 y order by y.b, x.b
select x.b, max(y.b) from t1 x join t1 y group by x.b having sum(y.b)>1 order by sum(x.b)
