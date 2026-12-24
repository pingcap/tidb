create table t(id int primary key auto_increment,a int, unique key(a))
insert into t(a) values(1),(2),(3),(4)
prepare ins from 'insert into t(a) values(?)'
prepare insi from 'insert ignore into t(a) values(1)'
prepare sel from 'select * from t'
prepare selfu from 'select * from t where a=1 for update'
prepare dup from 'insert into t(a) values(1) on duplicate key update a=a+100, id=last_insert_id(id)'
prepare setv from 'set @x=5'
prepare ddl from 'create table t2(a int)'
prepare ctas from 'truncate table t2'
set @p=10
execute ins using @p
select last_insert_id()
select row_count()
execute insi
show warnings
select @@warning_count
execute dup
select last_insert_id()
set sql_select_limit=2
execute sel
select * from t
prepare sel2 from 'select * from t limit 3'
execute sel2
set sql_select_limit=default
set autocommit=0
execute ddl
execute sel
rollback
execute ins using @p
set @p=11
execute ins using @p
rollback
select a from t where a=11
set autocommit=1
set @p=12
start transaction read only
execute ins using @p
execute sel
commit
set transaction read only
execute ins using @p
set session transaction read only
execute ins using @p
insert into t(a) values(77)
set session transaction read write
set tx_read_only=0
select a from t where a in (12,77)
set tidb_snapshot='2020-01-01 00:00:00'
execute ins using @p
execute sel
set tidb_snapshot=''
set tidb_read_staleness='-1'
-- expect-diff: open audit finding
execute ins using @p
set tidb_read_staleness=''
set @@sql_mode=''
prepare tr from 'insert into t(a) values(?)'
set @p='15abc'
execute tr using @p
show warnings
set @@sql_mode='STRICT_TRANS_TABLES'
set @p='16abc'
execute tr using @p
show warnings
set @p=20
begin
execute ins using @p
savepoint s1
set @p=21
execute ins using @p
rollback to s1
commit
select a from t where a in (20,21)
prepare b from 'begin'
execute b
select @@in_transaction
execute ins using @p
prepare rb from 'rollback'
execute rb
select a from t where a=21
prepare c from 'commit'
execute c
execute setv
select row_count(),@x
-- expect-diff: open audit finding
execute sel
select row_count()
select found_rows()
delete from t where a=1
execute selfu
select row_count()
deallocate prepare sel
execute sel
select row_count()
execute dup
select last_insert_id(), row_count()
prepare i2 from 'insert into t(a) values(1000),(1001)'
execute i2
select last_insert_id()
prepare up from 'update t set a=a where id>0'
execute up
prepare r1 from 'replace into t(a) values(1000)'
execute r1
select last_insert_id()
do last_insert_id(55)
select last_insert_id()
prepare d1 from 'do last_insert_id(56)'
execute d1
select last_insert_id()
