create table t(i int, d decimal(65,30), f double)
create view v1 as select 1.123456789012345678901234567890123456789 as c
create view v2 as select avg(d)/3 c, d*d x, f/3 y, round(f,31) z, truncate(f,-3) q, cast(1 as char(300)) w, repeat('a',100000) e, cast('a' as binary(70000)) r from t
create view v3 as select lead(f,1) over (order by i) a, ntile(3) over (order by i) b, nth_value(d,2) over (order by i) c from t
select table_name,column_name,column_type from information_schema.columns where table_name like 'v_'
create view v4 as select f as `x`, stddev_pop(i) s, var_samp(d) t, approx_percentile(i,50) u, json_arrayagg(i) v, bit_xor(i) w from t
select column_name,column_type from information_schema.columns where table_name='v4'
