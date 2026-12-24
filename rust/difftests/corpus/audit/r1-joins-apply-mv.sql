set tidb_mview_enable=on
set sql_mode='STRICT_TRANS_TABLES,NO_UNSIGNED_SUBTRACTION,PIPES_AS_CONCAT'
set div_precision_increment=9
create table t(a int unsigned not null, b int not null, c decimal(10,2) not null)
create materialized view log on t (a,b,c) purge next now()
insert into t values (1,3,1.00),(1,7,2.00)
create materialized view mv1 (g, s, cnt) refresh fast next now() as select b, sum(c), count(*) from t group by b
create materialized view mv2 (g, s, cnt) refresh fast next now() as select b/7, sum(c), count(*) from t group by b/7
-- expect-diff: open audit finding
create materialized view mv3 (g, s, cnt) refresh fast next now() as select b, sum(c), count(*) from t where a||'x'='1x' and a-2<0 group by b
create materialized view mv4 (g, s, cnt) refresh complete next now() as select b/7, sum(a-1), count(*) from t group by b/7
select table_name,column_name,column_type from information_schema.columns where table_schema=database() and table_name like 'mv%' order by 1,2
select * from mv1
select * from mv3
set tidb_mview_enable=default
