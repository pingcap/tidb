create table t(id int primary key, a int)
insert into t values(1,1)
-- expect-diff: open audit finding
select * from t
