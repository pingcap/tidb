create table t(id int primary key auto_increment,a int, unique key(a))
insert into t(a) values(1),(2),(3),(4)
prepare ins from 'insert into t(a) values(?)'
prepare up from 'update t set a=a+100 where id=1'
prepare upa from 'update t set a=a+100'
prepare del from 'delete from t where id=2'
prepare s from 'select * from t'
prepare sfu from 'select * from t where id=3 for update'
set tidb_read_staleness='-1'
set @p=12
insert into t(a) values(50)
select * from t
execute s
-- expect-diff: open audit finding
execute ins using @p
-- expect-diff: open audit finding
execute up
-- expect-diff: open audit finding
execute up
-- expect-diff: open audit finding
execute upa
-- expect-diff: open audit finding
execute del
-- expect-diff: open audit finding
execute sfu
-- expect-diff: open audit finding
select * from t where id=3 for update
-- expect-diff: open audit finding
show warnings
set tidb_read_staleness=''
-- expect-diff: open audit finding
select * from t
set transaction read only as of timestamp now()-interval 1 second
insert into t(a) values(60)
select * from t
set transaction read only as of timestamp now()-interval 1 second
execute ins using @p
execute s
-- expect-diff: open audit finding
select * from t
start transaction read only as of timestamp now()-interval 1 second
execute ins using @p
insert into t(a) values(61)
execute s
rollback
-- expect-diff: open audit finding
select * from t
