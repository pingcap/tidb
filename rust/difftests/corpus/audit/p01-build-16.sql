create table t1(a int primary key, b int, c int)
create table t2(a int, b int, d int, key(a))
insert into t1 values(1,1,1),(2,2,2),(3,null,3),(4,4,null)
insert into t2 values(1,1,10),(2,5,20),(5,2,50),(1,3,11)
select * from t1, lateral (select max(d) m from t2 where t2.a=t1.a) x
