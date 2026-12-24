create table t(k int, s varchar(10), key(k), key(s))
begin
insert into t values(5,'12abc'),(6,'x')
-- expect-diff: open audit finding
delete from t where cast(s as signed)=12
-- expect-diff: open audit finding
delete from t use index(k) where k>1 and cast(s as signed)=12
-- expect-diff: open audit finding
delete from t use index(s) where s>'' and cast(s as signed)=12
-- expect-diff: open audit finding
select * from t where k+9223372036854775807>1
-- expect-diff: open audit finding
select * from t use index(k) where k>1 and k+9223372036854775807>1
-- expect-diff: open audit finding
select k from t use index(k) where k>1 and k+9223372036854775807>1
-- expect-diff: open audit finding
update t set k=k+1 where k+9223372036854775807>1
rollback
select * from t where k+9223372036854775807>1
insert into t values(5,'12abc')
select * from t where k+9223372036854775807>1
select k+9223372036854775807 from t
select * from t where k>1 or k+9223372036854775807>1
