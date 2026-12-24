create table t(id int primary key, ts timestamp, key(ts))
insert into t values (1,'2020-01-01 00:00:00'),(2,'2020-01-01 08:00:00')
set time_zone='+00:00'
prepare s from "select id,timestamp'2020-01-01 00:00:00+08:00' from t where ts=timestamp'2020-01-01 00:00:00' and id>?"
set @p=0
execute s using @p
execute s using @p
set time_zone='+08:00'
execute s using @p
set time_zone='-08:00'
execute s using @p
set sql_mode=''
prepare z from "select id,date'2020-00-00' from t where id>?"
execute z using @p
execute z using @p
set sql_mode='STRICT_TRANS_TABLES,NO_ZERO_DATE,NO_ZERO_IN_DATE'
execute z using @p
set tidb_enable_non_prepared_plan_cache=1
select id from t where ts>timestamp'2020-01-01 00:00:00' and id>0
select id from t where ts>timestamp'2020-01-01 00:00:00' and id>1
select id from t where date(ts)>'2019-01-01' and id>1
select id from t where date(ts)>'2019-01-01' and id>0
