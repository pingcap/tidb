create table t(id int primary key,v int)
insert into t values(1,1),(2,1),(3,1)
set tidb_low_resolution_tso=1
begin pessimistic
select * from t where id=1
-- expect-diff: open audit finding
select * from t where id=1 for update
-- expect-diff: open audit finding
select * from t where id=2 for update
-- expect-diff: open audit finding
select * from t where id>1 for update
select * from t
-- expect-diff: open audit finding
update t set v=1
commit
begin
-- expect-diff: open audit finding
select * from t for update
commit
select * from t for update
