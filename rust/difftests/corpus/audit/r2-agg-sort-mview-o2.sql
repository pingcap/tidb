create table t (a int not null, b int, d double, f float, e decimal(65,30), y year)
insert into t values (1,1,1.5,2.5,1,2000),(2,2,2.5,3.5,2,2001)
-- expect-diff: open audit finding
create view v1 as select cume_dist() over (order by a) c from t
-- expect-diff: open audit finding
select * from v1
-- expect-diff: open audit finding
create view v2 as select percent_rank() over (order by a) c from t
-- expect-diff: open audit finding
select * from v2
create view v3 as select std(a) c1, var_pop(a) c2, stddev_samp(d) c3, var_samp(f) c4, avg(d) c5, sum(d) c6, sum(f) c7, avg(f) c8 from t
desc v3
create view v4 as select avg(d) over () c5, sum(f) over () c6, std(a) over () c7 from t
desc v4
create view v5 as select sum(y) c1, avg(y) c2, avg(e) c3, sum(e) c4, approx_percentile(d, 50) c5, group_concat(a) c6, json_arrayagg(a) c7, max(f) c8, bit_xor(a) c9 from t
-- expect-diff: open audit finding
desc v5
create or replace view v1 as select percent_rank() over (order by a)+1 c from t
desc v1
create table t2 (x double) as select cume_dist() over (order by a) x from t
alter table t add column g double as (d+1)
create table u as select cume_dist() over (order by a) x from t
