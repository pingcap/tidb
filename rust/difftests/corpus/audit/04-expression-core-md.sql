create table t(d decimal(10,2), s varchar(20), j json, f float, r double, i int, u bigint unsigned, tm time(2),y year,b bit(8))
insert into t values (-99999999.99,'2020','2',1.5,3,7,18446744073709551615,'-838:59:59',2020,b'11')
-- expect-diff: open audit finding
select d%s, mod(d,s), d%r, d%f, d%j, d%i, r%d, s%d, d div s, i%s, s%i, s%s from t
select 5.5%'2', mod(5.55,'2e0'), 5.55%1.1e0, '5.55'%2.0, d%'2020' from t
select time(u), timediff(u,1), time(18446744073709551615), cast(u as time), addtime(u,1), hour(u), time_to_sec(u) from t
show warnings
select truncate(u,-1), truncate(u,-20), truncate(u,-21),truncate(u,-8385959), round(u,-1), round(u,-20), round(u,-21), truncate(u,1), truncate(u,30) from t
select truncate(18446744073709551615,-19), truncate(-9223372036854775808,-19),truncate(-9223372036854775807,-18), truncate(9223372036854775807,-30), round(9223372036854775807,-19), round(9223372036854775807,-18)
create table t2 as select 1
