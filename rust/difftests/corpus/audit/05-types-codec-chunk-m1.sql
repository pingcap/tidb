create table t(id int primary key,a decimal(65,0),b decimal(65,30),c bigint,d decimal(65,26))
insert into t values(1,99999999999999999999999999999999999999999999999999999999999999999,12345678901234567890123456789012345.123456789012345678901234567890,1000000000,1.5)
insert into t values(2,12345,12345.123456789012345678901234567890,1000000000,1.5)
select a*c from t where id=1
select a*c from t where id=2
select b*c from t where id=1
select b*c from t where id=2
select a*b from t where id=2
select b*b from t where id=2
select b*b from t where id=1
select b*1000000000 from t where id=1
select 1000000000*b from t where id=1
-- expect-diff: open audit finding
select b*b*c from t where id=2
select sum(b*c) from t where id=1
select b*c from t
set tidb_enable_vectorized_expression=0
select a*c from t where id=1
select b*c from t where id=1
select b*c from t where id=2
select 99999999999999999999999999999999999999999999999999999999999999999 * 1000000000
select 123456789012345678901234567890.123456789012345678901234567890 * 1000000000
select 9999999999999999999999999999999999999999.99999999999999999999999999 * 1000000000
