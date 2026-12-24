create table t(k int, d date, s varchar(10), n int)
insert ignore into t values(1,'2020-01-01','x',1)
begin
insert into t values(5,'2020-01-01','12abc',2)
-- expect-diff: open audit finding
delete from t where d='0000-00-00'
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
delete from t where s=1
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
update t set k=1 where s+1=2
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
delete from t where d='abc'
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
delete from t where k=1/0
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
delete from t where cast(s as signed)=12
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
delete from t where k+9223372036854775807>1
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
delete from t where cast(s as time)>'00:00:00'
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
delete from t where exp(k*1000)>1
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
delete from t where cast(s as decimal(3,1))>1
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
delete from t where cast(s as datetime)>1
-- expect-diff: open audit finding
show warnings
insert into t select k,d,s+1,n from t
show warnings
insert into t select k,d,1/0,n from t
show warnings
insert into t select k+9223372036854775807,d,1,n from t
show warnings
select k+9223372036854775807 from t
select exp(k*1000) from t
rollback
