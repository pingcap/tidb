create table p(a int primary key)
create table c(a int, foreign key (a) references p(a))
set global foreign_key_checks=0
select @@foreign_key_checks, @@global.foreign_key_checks
insert into c values(1)
set global foreign_key_checks=1
insert into c values(2)
set foreign_key_checks=0
set global foreign_key_checks=1
select @@foreign_key_checks
insert into c values(3)
set foreign_key_checks=1
set autocommit=0
select 1
show session_states
create table m(a int primary key, b int)
commit
select * from m
show session_states
rollback
show session_states
set @a=1
show session_states
begin
show session_states
rollback
set autocommit=1
set tidb_skip_isolation_level_check=1
set transaction isolation level read uncommitted
set transaction isolation level serializable
set tidb_skip_isolation_level_check=0
set transaction isolation level read uncommitted
set transaction isolation level serializable
set session transaction isolation level read uncommitted
set tx_isolation='SERIALIZABLE'
set tx_isolation_one_shot='SERIALIZABLE'
set global tidb_server_memory_limit=' 1 '
select @@global.tidb_server_memory_limit
set global tidb_server_memory_limit='1'
select @@global.tidb_server_memory_limit
set global tidb_server_memory_limit='1x'
select @@global.tidb_server_memory_limit
set global tidb_server_memory_limit='5 %'
set global tidb_server_memory_limit='5%5'
set global tidb_server_memory_limit='0%'
set global tidb_server_memory_limit='100%'
set global tidb_server_memory_limit='99'
set global tidb_server_memory_limit='100'
set global tidb_server_memory_limit='+5%'
set global tidb_server_memory_limit='05%'
set global tidb_server_memory_limit='20000000TB'
select @@global.tidb_server_memory_limit
set global tidb_server_memory_limit='80%'
set global tidb_mview_maintain_import_disk_quota='20000000TB'
select @@global.tidb_mview_maintain_import_disk_quota
set global tidb_mview_maintain_import_disk_quota='18446744073709551615'
select @@global.tidb_mview_maintain_import_disk_quota
set global tidb_mview_maintain_import_disk_quota=default
set global tidb_server_memory_limit_gc_trigger=' 1 '
set global tidb_server_memory_limit_gc_trigger='1'
set global tidb_server_memory_limit_gc_trigger='60'
set global tidb_server_memory_limit_gc_trigger='60%'
set global tidb_server_memory_limit_gc_trigger='0.6x'
set global tidb_server_memory_limit_gc_trigger='0.6'
set global tidb_server_memory_limit_gc_trigger=default
set global tidb_instance_plan_cache_max_size=9223372036854775808
select @@global.tidb_instance_plan_cache_max_size
set global tidb_instance_plan_cache_max_size='20000000TB'
select @@global.tidb_instance_plan_cache_max_size
set global tidb_instance_plan_cache_max_size=default
set global tidb_gogc_tuner_min_value=1
select @@global.tidb_gogc_tuner_min_value
select variable_value from mysql.global_variables where variable_name='tidb_gogc_tuner_min_value'
set global tidb_gogc_tuner_max_value=5
set global tidb_gogc_tuner_max_value=default
set global tidb_gogc_tuner_min_value=default
set global tidb_ddl_reorg_max_write_speed='20000000TB'
select @@global.tidb_slow_log_max_per_sec
set global tidb_slow_log_max_per_sec=default
select @@global.tidb_slow_log_max_per_sec
create table no1(a int)
flush tables no_such_table
flush tables no1, no_such_table
flush tables no_db.no_such_table
flush tables no1
flush table no1 with read lock
flush tables no_such_table with read lock
set session_states 'x'
set session_states '{'
set session_states '{"a":1}'
set session_states '[]'
set session_states '{"rs-group":1}'
set session_states '{"user-var-values":{"a":1}}'
set session_states '1'
set session_states '{"sys-vars":{"a":1}}'
set session_states 'null'
set session_states '{"a":1} x'
set session_states '{"a" 1}'
set session_states '{"a":tru}'
set session_states '"abc'
set session_states '{a:1}'
create table e(a varchar(10) , b int)
insert into e values('1',1)
set @v='12xy'
prepare q from 'select * from e where cast(? as signed)=12'
execute q using @v
execute q using @v
execute q using @v
prepare q from 'select * from e where b=cast(? as signed)'
execute q using @v
execute q using @v
prepare q from 'select 1/?'
set @z=0
execute q using @z
execute q using @z
insert into e values('9223372036854775807',2)
begin
insert into e values('9223372036854775807',3)
select b+9223372036854775807 from e
select 1
rollback
prepare p1 from 'select abc from nonexist'
prepare p1 from 'select * from e where'
execute p1
