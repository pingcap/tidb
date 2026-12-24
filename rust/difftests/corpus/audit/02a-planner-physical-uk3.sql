create table t1(a time, b int, unique key(a))
create table t2(a time primary key, b int)
insert into t1 values('00:20:20',1),('838:59:59',2),('01:00:00',3)
insert into t2 values('00:20:20',1),('838:59:59',2),('01:00:00',3)
select * from t1 where a='2020-01-01'
show warnings
select * from t1 where a='999:00:00'
show warnings
delete from t1 where a='999:00:00'
select * from t1 order by b
delete from t1 where a='2020-01-01'
select * from t1 order by b
update t2 set b=100 where a='2020-01-01'
delete from t2 where a='999:00:00'
select * from t2 order by b
prepare s from "delete from t1 where a=?"
set @p='01:00:00x'
execute s using @p
select * from t1 order by b
delete from t1 where a='01:00:00x'
select * from t1 order by b
select * from t1 where a='999:00:00' for update
