create table t (a int primary key, b int)
insert into t values (1,1)
-- expect-diff: open audit finding
select * from t
select * from t
-- expect-diff: open audit finding
select row_count(), b from t
