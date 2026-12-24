create table t(a int unsigned not null, b int not null, c decimal(10,2) not null)
insert into t values (1,3,1.00),(1,7,2.00)
select b from t where a-2<0
select a-2 from t
select b, sum(c), count(*) from t where a-2<0 group by b
set tidb_mview_enable=on
create materialized view log on t (a,b,c) purge next now()
-- expect-diff: open audit finding
create materialized view m1 (g, s, cnt) refresh fast next now() as select b, sum(c), count(*) from t where a-2<0 group by b
set sql_mode='STRICT_TRANS_TABLES,NO_UNSIGNED_SUBTRACTION'
-- expect-diff: open audit finding
select b, sum(c), count(*) from t where a-2<0 group by b
-- expect-diff: open audit finding
create materialized view m2 (g, s, cnt) refresh fast next now() as select b, sum(c), count(*) from t where a-2<0 group by b
create table ct as select 1 a
-- expect-diff: open audit finding
create materialized view m3 (g, s, cnt) refresh fast next now() as select b, sum(c), count(*) from t where a<>2 and cast('x' as signed)=0 group by b
