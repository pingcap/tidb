create table t(s varchar(20),j json)
insert into t values('12abc','[1]')
create view v as select greatest(j,j) x, date('A') y from t
-- expect-diff: open audit finding
show warnings
select column_type from information_schema.columns where table_schema=database() and table_name='v'
show warnings
select column_type from information_schema.columns where table_schema=database() and table_name='v'
show warnings
select abs(s) from t
show warnings
desc v
show warnings
