drop table if exists t
create table t(a int primary key, b int)
insert into t values(1,1),(2,2)
insert /*+ memory_quota(100 mb) */ into t select /*+ memory_quota(200 mb) */ a+10,b from t
show warnings
explain format='brief' insert /*+ memory_quota(100 mb) */ into t select /*+ memory_quota(200 mb) */ a+20,b from t
show warnings
prepare p from 'insert /*+ memory_quota(100 mb) */ into t select /*+ memory_quota(200 mb) */ a+?,b from t'
show warnings
set @a=100
execute p using @a
show warnings
set @a=1000
execute p using @a
show warnings
insert into t select /*+ max_execution_time(100) */ a+3000,b from t where a=1 and sleep(0.3)=0
show warnings
insert into t select /*+ set_var(sql_mode='') */ @@sql_mode, 3 from t where a<0
select @@sql_mode from t where a=1 union all select /*+ set_var(sql_mode='') */ @@sql_mode from t where a=1
(select /*+ set_var(sql_mode='') */ @@sql_mode from t where a=1) union all select @@sql_mode from t where a=1
select /*+ set_var(sql_mode='') */ @@sql_mode from t where a=1 union all (select @@sql_mode from t where a=1)
(select /*+ set_var(sql_mode='') */ @@sql_mode from t where a=1) limit 1
(select /*+ set_var(sql_mode='') */ @@sql_mode from t where a=1)
select 1 from t where a=1 union all select /*+ no_such_hint() */ 2 from t where a=1
show warnings
select 1 union all select /*+ max_execution_time(50) */ sleep(0.4) from t where a=1
insert into t select a+4000,b from t where a=1 union all select /*+ resource_group(rg_none) */ a+5000,b from t where a=1
show warnings
