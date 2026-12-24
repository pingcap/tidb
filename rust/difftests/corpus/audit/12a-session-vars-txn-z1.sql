create table t(k int, d date, dt datetime)
insert ignore into t values(1,'0000-00-00','0000-00-00'),(2,'2020-01-01','2020-01-01')
select @@sql_mode
select * from t where d='0000-00-00'
select * from t where dt='0000-00-00'
-- expect-diff: open audit finding
delete from t where d='0000-00-00'
insert ignore into t values(1,'0000-00-00','0000-00-00')
-- expect-diff: open audit finding
update t set k=9 where d='0000-00-00'
-- expect-diff: open audit finding
update t set k=9 where dt='0000-00-00 00:00:00'
-- expect-diff: open audit finding
delete from t where k>0 and dt='0000-00-00'
delete from t where d in ('0000-00-00','2020-01-01')
-- expect-diff: open audit finding
delete from t where d>'0000-00-00'
-- expect-diff: open audit finding
insert into t select k,d,dt from t where d='0000-00-00'
-- expect-diff: open audit finding
select * from t order by k
prepare p from 'delete from t where d=?'
set @a='0000-00-00'
-- expect-diff: open audit finding
execute p using @a
-- expect-diff: open audit finding
select * from t order by k
