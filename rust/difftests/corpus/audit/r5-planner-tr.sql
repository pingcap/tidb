create table t(a int, b varchar(10), key(a))
insert into t values(1,'x'),(2,'y')
show warnings
show warnings
show warnings
select /*+ bad_hint() */ a from t
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
show warnings
select row_count()
-- expect-diff: open audit finding
select * from t
