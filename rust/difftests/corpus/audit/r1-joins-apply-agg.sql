create table t(a int unsigned not null, b int, u bigint unsigned)
insert into t values (1,3,1),(5,7,18446744073709551615)
-- expect-diff: open audit finding
select sum(a-2) from t
-- expect-diff: open audit finding
select b,max(a-2) from t group by b
select /*+ hash_agg() */ sum(x.a-y.u) from t x join t y on x.b=y.b
select count(distinct a-2) from t
select group_concat(a-2) from t
select sum(a-2) over () from t
select b,avg(x) from (select a-2 x,b from t limit 5) z group by b
