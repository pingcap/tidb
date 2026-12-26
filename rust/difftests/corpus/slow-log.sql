create table t (a int primary key, b int, c varchar(20), key ib(b))
insert into t values (1,1,'x'),(2,2,'y'),(3,3,'z')
analyze table t
select * from t where b > 1 order by c limit 1
select * from t use index(ib) where b = 2
select /*+ hash_join(x) */ count(*) from t x join t y on x.b = y.b group by x.c
prepare s from 'select * from t where a = ?'
set @p = 1
execute s using @p
execute s using @p
create global binding for select * from t where b = 1 using select * from t use index(ib) where b = 1
select * from t where b = 1
select nope from t
insert into t values (1,1,'q')
insert ignore into t values (1,1,'q')
update t set b = b + 1 where a in (1,2)
delete from t where a = 3
begin
select * from t for update
update t set c = 'w' where a = 1
commit
begin optimistic
insert into t values (9,9,'n')
rollback
set tidb_snapshot = '2000-01-01 00:00:00'
replace into t values (2,5,'r')
load stats '/nope.json'
create user slu@'%' identified by 'secret'
alter user slu@'%' identified by 'secret2'
set password for slu@'%' = 'secret3'
drop user slu
explain select * from t
explain analyze select * from t where b = 2
with recursive c as (select 1 n union all select n + 1 from c where n < 5) select * from c
select sleep(0.01)
select a from t union select b from t
create table pt (a int, b int) partition by hash(a) partitions 4
insert into pt values (1,1),(2,2),(3,3)
select * from pt where a = 1
select * from pt partition (p1, p2)
select 1 from information_schema.tables where table_name = 't' limit 1
set session tidb_replica_read = 'follower'
select * from t
set session tidb_replica_read = 'leader'
set tidb_redact_log = 'MARKER'
select * from t where c = 'secret'
set tidb_redact_log = 'ON'
select * from t where c = 'secret'
set tidb_redact_log = 'OFF'
set tidb_session_alias = 'al ias'
select 1
set tidb_session_alias = ''
use test
show tables
do sleep(0)
kill query 999999
flush status
admin show ddl
admin checksum table mysql.user
truncate table zz_compare_slow_log.t
use zz_compare_slow_log
alter table t add index ic(c)
alter table t drop index ic
drop table t, pt
