create table t(id int primary key,j json,ts timestamp(6) default '2020-01-01 00:00:00' on update current_timestamp(6))
insert into t(id,j) values(1,'1')
update t set j='1.0' where id=1
select id,j,ts='2020-01-01 00:00:00' from t
