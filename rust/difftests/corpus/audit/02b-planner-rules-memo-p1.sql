create table t1(a int, b int, c int)
create table t2(a int, b int, c int)
insert into t1 values(1,1,1),(1,2,2),(2,1,3),(2,2,null),(null,3,1)
insert into t2 values(1,10,1),(1,20,2),(2,30,1),(2,5,3),(null,7,2)
select x1.a, x2.b, sum(x2.b) over (partition by x1.a order by x2.b) from t1 x1 join t2 x2
select x1.a, x2.b, sum(x2.b) over (partition by x1.a order by x2.b) from t1 x1 join t2 x2 on x1.a=x2.a
select x1.a, x2.b, sum(x2.b) over (partition by x2.a order by x2.b) from t1 x1 join t2 x2 on x1.a=x2.a
select x1.a, x2.b, sum(x2.b) over (partition by x2.a order by x1.b) from t1 x1 left join t2 x2 on x1.a=x2.a
select x1.a, x2.b, count(*) over (partition by x1.a order by x2.b) from t1 x1 join t2 x2
select x1.a, x2.b, rank() over (partition by x1.a order by x2.b) from t1 x1 join t2 x2
select x1.a, x2.b, sum(x2.b) over (partition by x1.a) from t1 x1 join t2 x2
select x1.a, x2.b, sum(x2.b) over (order by x2.b) from t1 x1 join t2 x2
select x1.a, sum(x2.b) over (partition by x1.a order by x1.b) from t1 x1 join t2 x2
select x1.a, x1.b, sum(x1.b) over (partition by x1.a order by x1.b) from t1 x1
explain format='brief' select x1.a, x2.b, sum(x2.b) over (partition by x1.a order by x2.b) from t1 x1 join t2 x2
