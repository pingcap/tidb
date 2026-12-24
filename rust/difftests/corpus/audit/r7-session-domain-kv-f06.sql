create table t(id int primary key,a int)
insert into t values(1,1),(2,2),(20,20),(21,21),(22,22)
prepare s8 from 'delete from t where id>=20'
execute s8
select row_count()
