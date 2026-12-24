set sql_mode=''
create table t(id int,v varbinary(20))
insert into t values(1,x'3132ff')
select cast(v as unsigned) from t
-- expect-diff: open audit finding
select id from t where v
-- expect-diff: open audit finding
select sum(v) from t
create table n(i int)
-- expect-diff: open audit finding
insert into n select v from t
-- expect-diff: open audit finding
select * from n
