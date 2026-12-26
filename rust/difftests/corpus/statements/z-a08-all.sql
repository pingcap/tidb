-- grant_on_a_missing_database_or_table
drop database if exists zr
create database zr
use zr
create user u15
grant create on nodb.t to u15
grant all on nodb.t to u15
grant create on newtbl to u15
grant create on zr.newtbl2 to u15
select db,user,table_name from mysql.tables_priv where user='u15'
-- grant_stores_the_objects_own_names
drop database if exists zr
create database zr
use zr
create user u16
create database a08_G
create table a08_G.Tb(a int, Bc int)
grant select on A08_g.* to u16
grant select on a08_g.tB to u16
grant select(a, bC) on a08_g.tB to u16
select db,user from mysql.db where user='u16'
select db,user,table_name from mysql.tables_priv where user='u16'
select db,user,table_name,column_name from mysql.columns_priv where user='u16'
show grants for u16
revoke update on A08_G.TB from u16
revoke select(bc) on a08_g.TB from u16
revoke select on a08_G.tb from u16
revoke select on A08_g.* from u16
select db,user from mysql.db where user='u16'
select db,user,table_name from mysql.tables_priv where user='u16'
use a08_g
grant insert on tb to u16
grant insert on * to u16
show grants for u16
use zr
drop database a08_G
-- ddl_job_times_are_in_the_sessions_time_zone
drop database if exists zr
create database zr
use zr
set time_zone='-05:00'
create table t(a int)
select abs(timestampdiff(second, create_time, now()))<100, abs(timestampdiff(second, start_time, now()))<100, abs(timestampdiff(second, end_time, now()))<100 from information_schema.ddl_jobs order by job_id desc limit 1
set time_zone='+09:30'
select abs(timestampdiff(second, create_time, now()))<100, abs(timestampdiff(second, start_time, now()))<100, abs(timestampdiff(second, end_time, now()))<100 from information_schema.ddl_jobs order by job_id desc limit 1
-- admin_check_of_partial_and_multi_valued_indexes
drop database if exists zr
create database zr
use zr
create table a1(a int primary key, b int, j json, key mv((cast(j as signed array))) where b > 5)
insert into a1 values (1,1,'[1,2]'),(2,6,'[3,4,4]'),(3,7,'[]'),(4,8,null)
admin check table a1
admin check index a1 mv
create table a2(a int, c int, j json, key k1(c) where a > 5, key mv((cast(j as char(10) array))))
insert into a2 values (1,1,'["1","2"]'),(6,6,'["3","4"]')
admin check table a2
create table a3(a int, c int, j json, key mv(c, (cast(j as unsigned array)), a)) partition by hash(a) partitions 3
insert into a3 values (1,1,'[1,2]'),(6,6,'[3,4]'),(7,null,'[3,4]')
admin check table a3
set tidb_enable_fast_table_check=OFF
admin check table a1
admin check index a1 mv
admin check table a2
admin check table a3
-- hypo_index_hint_paths
drop database if exists zr
create database zr
use zr
create table t(a int, b int, key ia(a))
explain format='brief' select /*+ hypo_index(t, i1, b) */ * from t where b=1
explain format='brief' select /*+ hypo_index(t, i1, b) use_index(t, i1) */ * from t where b=1
explain format='brief' select /*+ hypo_index(t, i2, b, a) */ a, b from t where b=1
explain format='brief' update /*+ hypo_index(t, i1, b) */ t set a=1 where b=1
explain format='brief' select /*+ hypo_index(t, i1, b) */ * from t t1 where t1.b=1
select /*+ hypo_index(t, i1, b) */ * from t
select /*+ hypo_index(t, i1, b) */ * from t t1 join t t2 on t1.a=t2.a
-- statement_summary_ia_exec_count
drop database if exists zr
create database zr
use zr
select IA_EXEC_COUNT from information_schema.statements_summary where 1=0
select IA_REMOTE_EXEC_COUNT from information_schema.statements_summary where 1=0
select table_name,column_name,ordinal_position,column_type,is_nullable,column_comment from information_schema.columns where table_name like '%statements%' and column_name like '%IA%_COUNT' order by 1,3
-- analyze_incremental_resolves_the_table
drop database if exists zr
create database zr
use zr
analyze incremental table nosuch index
analyze incremental table nosuch index ia
create table t(a int, key ia(a))
analyze incremental table t index
create view v as select 1
analyze incremental table v index
-- show_create_sequence_under_ansi_quotes
drop database if exists zr
create database zr
use zr
create sequence s1
create sequence `s``2` comment 'x'
set sql_mode='ANSI_QUOTES'
show create sequence s1
show create table s1
show create sequence "s`2"
set sql_mode=default
show create sequence `s``2`
-- set_password_of_an_auth_socket_user
drop database if exists zr
create database zr
use zr
create user us15 identified with auth_socket
set password for us15='x'
select authentication_string from mysql.user where user='us15'
drop user us15
-- a_killed_sleep_over_an_index_lookup
drop database if exists zr
create database zr
use zr
create table t(a int, b int, key ia(a))
insert into t values (1,1),(2,2)
set max_execution_time=200
select a,b,sleep(1) from t use index(ia)
select a,b,sleep(1) from t use index(ia) where a > 0
set max_execution_time=0
-- both_mpp_join_hints_warn_once
drop database if exists zr
create database zr
use zr
create table t(a int, b int)
create table t2(a int, b int)
explain format='brief' select /*+ shuffle_join(t) broadcast_join(t2) */ * from t join t2 on t.a=t2.a
explain format='brief' select /*+ shuffle_join(t) */ * from t join t2 on t.a=t2.a
-- create_user_as_hash_validates_the_password_text
drop database if exists zr
create database zr
use zr
set global validate_password.enable=on
create user a08_b identified with mysql_native_password as '*81F5E21E35407D884A6CD4A731AEBFB6AF209E1B'
create user a08_b2 identified with mysql_native_password as '*81f5E21E35407D884A6CD4A731AEBFB6AF209E1B'
alter user root@'%' identified with mysql_native_password as '*81f5E21E35407D884A6CD4A731AEBFB6AF209E1B'
set global validate_password.enable=off
-- plan_replayer_dump_resolves_its_tables
drop database if exists zr
create database zr
use zr
plan replayer dump explain select * from nosuch
plan replayer dump explain delete from nosuch
plan replayer dump explain (select a from nosuch)
plan replayer dump explain analyze select * from nosuch
plan replayer dump explain with c as (select 1 a) select * from c join nosuch
-- show_create_placement_policy_prints_the_written_name
drop database if exists zr
create database zr
use zr
create placement policy PolA followers=1
show create placement policy pola
show create placement policy POLA
drop placement policy PolA
-- version_with_update
drop database if exists zr
create database zr
use zr
select version_with_update()=version(), version_with_update() like '%-TiDB-%', length(version_with_update())>5
select version_with_update(1)
select collation(version_with_update()), charset(version_with_update()), coercibility(version_with_update()), coercibility(version())
create table t(a varchar(100) default (version_with_update()))
create table t(a int, b varchar(100) as (version_with_update()))
set tidb_enable_check_constraint=1
set global tidb_enable_check_constraint=1
create table t(a int, check (version_with_update() > 'a'))
create table t2(a varchar(100), key((version_with_update())))
set global tidb_enable_check_constraint=0
create table t1 as select 1
select substring_index(substring_index(version_with_update(),'-',1),'.',4) = concat(substring_index(version(),'-',1),'.0')
-- binding_of_a_missing_table_is_not_loaded
drop database if exists zr
create database zr
use zr
create table t(a int, key ia(a))
insert into mysql.bind_info(original_sql, bind_sql, default_db, status, create_time, update_time, charset, collation, source, sql_digest, plan_digest) values ('select * from `zr` . `nosuch`', 'SELECT * FROM `zr`.`nosuch`', 'zr', 'enabled', now(3), now(3), 'utf8mb4', 'utf8mb4_bin', 'manual', 'd1', '')
insert into mysql.bind_info(original_sql, bind_sql, default_db, status, create_time, update_time, charset, collation, source, sql_digest, plan_digest) values ('select * from `zr` . `t`', 'SELECT /*+ use_index(`t` `ia`)*/ * FROM `zr`.`t`', 'zr', 'enabled', now(3), now(3), 'utf8mb4', 'utf8mb4_bin', 'manual', 'd2', '')
insert into mysql.bind_info(original_sql, bind_sql, default_db, status, create_time, update_time, charset, collation, source, sql_digest, plan_digest) values ('select `a` from `zr` . `t`', 'SELECT /*+ nosuchhint(t) */ a FROM `zr`.`t`', 'zr', 'enabled', now(3), now(3), 'utf8mb4', 'utf8mb4_bin', 'manual', 'd3', '')
admin reload bindings
show global bindings where sql_digest in ('d1','d2','d3')
-- recover_and_flashback_of_missing_tables
drop database if exists zr
create database zr
use zr
flashback table nosuch to timestamp '2026-01-01 00:00:00'
create table t(a int)
flashback table t to timestamp '2026-01-01 00:00:00'
flashback table nosuch2, t to timestamp '2026-01-01 00:00:00'
flashback table t, nosuch2 to timestamp '2026-01-01 00:00:00'
recover table by job 99999999
-- unregistered_dynamic_privilege_in_show_grants
drop database if exists zr
create database zr
use zr
create user udp
insert into mysql.global_grants (user, host, priv, with_grant_option) values ('udp','%','NOSUCH_DYN_PRIV','N'),('udp','%','BACKUP_ADMIN','Y')
flush privileges
show grants for udp
drop user udp
-- drop_user_if_exists_deletes_leftover_grants
drop database if exists zr
create database zr
use zr
create user lft
create user lfr
grant select on zr.* to lft
grant backup_admin on *.* to lft
grant lfr to lft
delete from mysql.user where user='lft'
flush privileges
drop user if exists lft
select user from mysql.db where user='lft'
select user from mysql.global_grants where user='lft'
select to_user from mysql.role_edges where to_user='lft'
create user lft
show grants for lft
drop user lft, lfr
-- create_binding_drops_the_validations_warnings
drop database if exists zr
create database zr
use zr
create table t(a int, key ia(a))
create binding for select * from t where a = 1 using select /*+ use_index(t, nosuchidx) */ * from t where a = 1
create global binding for select * from t where a = 2 using select /*+ hash_join(tx) */ * from t where a = 2
create binding for select * from t where a = 1 using select /*+ use_index(t, ia) nosuchhint(t) */ * from t where a = 1
-- plan_replayer_dump_reports_the_explain_error
drop database if exists zr
create database zr
use zr
create table t(a int)
plan replayer dump explain ("select zz from t")
