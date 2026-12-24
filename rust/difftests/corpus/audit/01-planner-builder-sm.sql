select @@sql_mode
create table t(a int, b int not null)
create materialized view log on t(a,b)
set sql_mode=""
create materialized view m1(a,s,c) as select a,sum(b),count(1) from t group by a
set sql_mode="STRICT_TRANS_TABLES"
create materialized view m2(a,s,c) as select a,sum(b),count(1) from t group by a
