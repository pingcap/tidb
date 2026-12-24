set sql_mode='STRICT_TRANS_TABLES'
create table t(a datetime)
-- expect-diff: open audit finding
insert into t values('2020-10-10a')
-- expect-diff: open audit finding
select * from t
