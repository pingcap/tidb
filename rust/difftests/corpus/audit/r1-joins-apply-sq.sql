set sql_mode='STRICT_TRANS_TABLES,NO_ZERO_DATE'
create table t(a int not null, b int not null, c decimal(10,2) not null)
create materialized view log on t (a,b,c) purge next now()
insert into t values (1,3,1.00),(1,7,2.00)
set div_precision_increment=9
create materialized view mv (a, s, cnt) refresh fast next now() as select a, sum(c/b), count(*) from t group by a
show create table mv
select column_name,column_type from information_schema.columns where table_name='mv' and table_schema=database() order by 1
select * from mv
show storage class transitions
select * from information_schema.tikv_storage_class_transitions
