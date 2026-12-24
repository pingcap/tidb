select timestamp'2020-01-02 03:04:05'+0
select timestamp'2020-01-02 03:04:05' = 20200102030405
select concat(time'10:11:12','')
create table t(a varchar(40), d double, n decimal(10,3))
insert into t values(time'10:11:12', timestamp'2020-01-02 03:04:05', time'10:11:12')
insert into t(a) values(timestamp'2020-01-02 00:00:00')
select * from t
select timestamp'2020-02-30 00:00:00'
select max(timestamp'2020-01-02 03:04:05'), timestamp'2020-01-02 03:04:05' div 1
set @f=1.5e0
prepare p from 'select ?'
execute p using @f
