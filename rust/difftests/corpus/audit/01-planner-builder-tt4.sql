create table k(a int primary key,b int)
insert into k values(1,1)
set @x=1
prepare p from 'select * from k where a=?'
create temporary table k(a int primary key,b int)
select * from k where a=1
execute p using @x
drop table k
create table k2(a int primary key,b int)
insert into k2 values(1,1)
set tidb_enable_non_prepared_plan_cache=1
select * from k2 where a=1
create temporary table k2(a int primary key,b int)
select * from k2 where a=1
select * from k2 where a>0
select * from k2
insert into k2 values(7,7)
select * from k2 where a>0
update k2 set b=8 where a=7
select * from k2 where a=7
set tidb_enable_non_prepared_plan_cache=0
select * from k2 where a=7
set tidb_enable_prepared_plan_cache=0
execute p using @x
create temporary table k(a int primary key,b int)
execute p using @x
set tidb_enable_prepared_plan_cache=1
execute p using @x
