create table t(id int primary key,s varchar(40),r varchar(40))
insert into t values(1,'2024-01-02 03:04:05.678',null)
select date_add('2024-01-02 03:04:05.6',interval 1 day),date_add('2024-01-02 03:04:05.6',interval '1.5' second),date_add('2024-01-02 03:04:05.6',interval 1 microsecond),date_add('2024-01-02 03:04:05.6',interval '1:1' minute_second),date_sub('2024-01-02 03:04:05.123',interval 1 month),date_add(20240102030405.5,interval 1 day),date_add('2024-01-02 03:04:05.0',interval 1 day),date_add('2024-01-02 03:04:05.500',interval 1 day)
select '2024-01-02 03:04:05.6'+interval 1 day,s-interval 1 day,length(date_add('2024-01-02 03:04:05.6',interval 1 day)),date_add('2024-01-02 03:04:05.6',interval id day),date_add(s,interval id day),date_add(cast('2024-01-02 03:04:05.6' as datetime(1)),interval 1 day) from t
update t set r=date_add('2024-01-02 03:04:05.6',interval 1 day)
select r from t
insert into t values(2,date_add('2024-01-02 03:04:05.6',interval 1 day),date_add('2024-01-02 03:04:05.6',interval 1 hour))
select * from t
select id from t where r=date_add('2024-01-02 03:04:05.6',interval 1 day)
delete from t where r>date_add('2024-01-02 03:04:05.6',interval 1 day)
select count(*) from t
update t set r=date_add(s,interval 1 day)
select r from t
