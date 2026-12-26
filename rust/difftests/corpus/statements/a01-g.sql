create table t1(a int, b int)
create table t2(a int, b int)
select a from t1 join t2 using(a) group by b
select t1.a from t1 join t2 on t1.a=t2.a group by b
select a from t1 join t2 using(a) group by b+1
select a from t1 join t2 using(a) group by (b)
select count(1) from t1 join t2 using(a) group by b
select a from t1 group by nosuch
select a from t1 group by nosuch+1
