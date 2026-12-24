create table t(bu bigint unsigned,y year)
insert into t values(18446744073709551615,1901)
set tidb_enable_vectorized_expression=0
select greatest(bu,y) from t
