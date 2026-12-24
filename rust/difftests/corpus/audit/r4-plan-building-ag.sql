create table t1(a int primary key,b int,c int)
create table t2(x int primary key,y int,z varchar(10))
insert into t1 values(1,1,1),(2,2,2),(3,3,3),(7,7,7)
insert into t2 values(1,1,'a'),(2,2,'b'),(3,null,'c')
set @v=0
select count(*) from t2 having @v
select count(*) from t2 having @v>1
select count(*),(@w:=1) from t2 having (@w:=0)
select a,(select count(*) from t2 having t1.a>2) from t1
select a,(select count(*) from t2 where t2.x=t1.a having t1.a>2) from t1
select a,(select max(y) from t2 having t1.a>2 or t1.b=1) from t1
select a from t1 where exists(select count(*) from t2 having t1.a>2)
select a from t1 where not exists(select count(*) from t2 having t1.a>2)
select a from t1 where a in (select count(*) from t2 having t1.a>2)
select a from t1 where a not in (select count(*) from t2 having t1.a>5)
select * from (select count(*) c from t2) s where @v>1
select a,(select c from (select count(*) c from t2) s where t1.a>2) from t1
select a,(select c from (select count(*) c from t2 group by 1) s where t1.a>2) from t1
select a,(select count(*) from t2 group by y having t1.a>2 limit 1) from t1
explain format='plan_tree' select b,count(*) from t1 group by a having b+b>2
explain format='plan_tree' select b,count(*) from t1 group by a having b>2 or b=1
explain format='plan_tree' select * from (select any_value(b) bb,a from t1 group by a) s where bb*bb>4
prepare s from 'select count(*) from t2 having ?>1'
set @p=0
execute s using @p
set @p=5
execute s using @p
select max(1),count(*) from t2 where y>100 group by y having max(1)=1
select max(0x31) m from t2 group by y having m>40
select max(b'110001') m from t2 group by y having m=1
