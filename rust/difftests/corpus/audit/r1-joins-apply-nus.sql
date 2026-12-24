create table t(a int unsigned not null, b int, u bigint unsigned)
insert into t values (1,3,1),(5,7,18446744073709551615)
set sql_mode='NO_UNSIGNED_SUBTRACTION'
select a-2 from t
-- expect-diff: open audit finding
select a-2 from t where a-2<0
select a-2 from t where b-a<0
select u-1 from t
select u-u from t
select count(*) from t where u-1>0
select cast(1 as unsigned)-2
-- expect-diff: open audit finding
select sum(a-2) from t
