create table t1(a int, b int, c int)
create table t2(d int, e int, f int)
create table t3(a int, b int, c int)
insert into t1 values(1,1,1),(1,2,2),(2,1,3),(2,2,null),(null,3,1)
insert into t2 values(1,10,1),(1,20,2),(2,30,1),(2,5,3),(null,7,2)
insert into t3 values(1,10,1),(1,20,2),(2,30,1),(2,5,3),(null,7,2)
select t1.a, sum(t2.e) over (partition by t1.a order by t1.b) from t1 join t2
select t1.a, sum(t3.b) over (partition by t1.a order by t1.b) from t1 join t3
select t1.a, sum(t3.c) over (partition by t1.a order by t1.b) from t1 join t3
explain format='brief' select t1.a, sum(t2.e) over (partition by t1.a order by t1.b) from t1 join t2
explain format='brief' select t1.a, sum(t3.b) over (partition by t1.a order by t1.b) from t1 join t3
explain format='brief' select t1.a, sum(t3.c) over (partition by t1.a order by t1.b) from t1 join t3
select t1.a, t1.b, sum(t3.b) over (partition by t1.a order by t1.b) from t1 join t3
select t1.a, sum(t3.b) over (order by t1.b) from t1 join t3
select t1.b, sum(t3.b) over (partition by t1.b) from t1 join t3
select t1.b, sum(t3.b) over (partition by t1.b order by t3.a) from t1 join t3
