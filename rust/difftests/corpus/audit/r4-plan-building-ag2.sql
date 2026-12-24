create table t1(a int primary key,b int,c int)
create table t2(x int primary key,y int,z varchar(10))
insert into t1 values(1,1,1),(2,2,2),(3,3,3),(7,7,7)
insert into t2 values(1,1,'a'),(2,2,'b'),(3,null,'c')
create view v2 as select count(*) c,sum(y) s from t2
set @v=0
select * from v2 where @v>1
select * from v2 where get_lock('zz',0)=5
select a,(select c from v2 where t1.a>2) from t1
select a from t1 where exists(select 1 from v2 where t1.a>2)
select a,s.* from t1 left join lateral (select c from v2 where t1.a>2) s on true
update t1 join v2 set t1.c=100 where rand()>2
select * from t1
delete t1 from t1 join v2 where rand()>2
select count(*) from t1
insert into t1 select 50,c,c from v2 where rand()>2
select * from t1
