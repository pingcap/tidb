select cast(x'3132ff' as signed)
create table t(v varbinary(20), i int)
insert into t values(x'3132ff',0)
select v|0, hour(v) from t
insert into t(i) select cast(v as signed) from t
