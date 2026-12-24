select 1. as x
select 1. x
select 1. + 1
select 1., 2
select 1.
create view v1p as select 1. as x
show create view v1p
create view v1q as select 1. +1 as x, 2. as y, 00.50 as z, .5 as w, 1.e2 as q, 1e2 as r, 1.50e-3 as s, 0x0A as t, b'101' as u, 007 as v
show create view v1q
select * from v1q
create view v1r as select 18446744073709551615 as a, 18446744073709551616 as b, -1 as c, - 1.5 as d, 1e400 as e
show create view v1r
create view v1s as select 'a' 'b' as a, n'x' as b, _latin1'x' as c, _binary'x' as d, x'' as e, null as f, true as g, date'2020-01-01' as h, time'10:00:00' as i, timestamp'2020-01-01 00:00:00' as j, 'q''q' as k, "d\"d" as l, 'n\nn' as m, '\\' as o
-- expect-diff: open audit finding
show create view v1s
create table t(a int, b varchar(20), j json, d datetime)
create view r1 as select a between 1 and 2 as c1, a not in (1,2) as c2, not a as c3, !a as c4, ~a as c5, -a as c6, -(-a) as c7, a is not null as c8, a is true as c9, a is not false as c10, a is unknown as c11, b like 'a%' escape '!' as c12, b not like 'x' as c13, b regexp 'x' as c14, b rlike 'x' as c15, b not regexp 'x' as c16, a div 2 as c17, a mod 2 as c18, a % 2 as c19, a xor 1 as c20, a <=> 1 as c21, a <> 1 as c22, a != 1 as c23, a << 1 >> 2 as c24, (a+1)*2 as c25, a|1&2^3 as c26 from t
-- expect-diff: open audit finding
show create view r1
create view r2 as select case a when 1 then 'x' else 'y' end as c1, case when a then 1 end as c2, cast(a as char(5) charset utf8) as c3, cast(a as char character set binary) as c4, cast(b as binary(3)) as c5, cast(a as unsigned integer) as c6, cast(a as decimal(10,2)) as c7, cast(a as datetime(3)) as c8, cast(j as json) as c9, cast(a as double) as c10, cast(a as float(20)) as c11, cast(a as year) as c12, convert(b, char(3)) as c13, convert(b using latin1) as c14, binary b as c15, b collate utf8mb4_bin as c16, cast(a as real) as c17, cast(a as time(2)) as c18, cast(a as date) as c19 from t
-- expect-diff: open audit finding
show create view r2
create view r3 as select trim(b) as c1, trim('x' from b) as c2, trim(leading from b) as c3, trim(trailing 'x' from b) as c4, substring(b from 2 for 3) as c5, substr(b,2) as c6, position('a' in b) as c7, extract(year_month from d) as c8, date_add(d, interval 1 day) as c9, d + interval '1:1' minute_second as c10, d - interval 1 year as c11, interval 1 day + d as c12, subdate(d, 3) as c13, adddate(d, interval 3 hour) as c14, timestampadd(week,1,d) as c15, timestampdiff(sql_tsi_month,d,d) as c16, get_format(date,'usa') as c17, char(65,66 using utf8) as c18, weight_string(b as char(3)) as c19, group_concat(distinct b order by a desc, b separator '|') as c20 from t group by b,d,j
-- expect-diff: open audit finding
show create view r3
create view r4 as select count(*) as c1, count(distinct a, b) as c2, sum(all a) as c3, json_arrayagg(a) as c4, json_objectagg(b,a) as c5, bit_and(a) as c6, std(a) as c7, stddev_pop(a) as c8, variance(a) as c9, approx_percentile(a,50) as c10, max(distinct a) as c11, any_value(a) as c12 from t
-- expect-diff: open audit finding
show create view r4
create view r5 as select row_number() over w as c1, lag(a,1,0) over (partition by b order by a desc rows between 1 preceding and current row) as c2, sum(a) over (w order by b range unbounded preceding) as c3, ntile(2) over (order by a) as c4, first_value(a) ignore nulls over () as c5 from t window w as (partition by b)
create view r5 as select row_number() over w as c1, lag(a,1,0) over (partition by b order by a desc rows between 1 preceding and current row) as c2, sum(a) over (order by b range between interval 1 day preceding and unbounded following) as c3, nth_value(a,2) from first respect nulls over () as c5 from t window w as (partition by b), w2 as (w)
show create view r5
create view r6 as select j->'$.a' as c1, j->>'$.a' as c2, 1 member of (j) as c3, @@sql_mode as c4, now() as c5, current_timestamp as c6, current_timestamp(3) as c7, localtime as c8, utc_date as c9, curdate() as c10, current_user as c11, current_user() as c12, user() as c13, schema() as c14, if(a,1,2) as c15, mod(a,2) as c16, left(b,1) as c17, repeat(b,2) as c18, values(a) as c19, default(a) as c20, version() as c21, password('x') as c22, isnull(a) as c23, `now`() as c24, NoW() as c25, md5(b) as c26 from t
show create view r6
create view r7 as select * from (select 1 as a union select 2 union all (select 3 order by 1 limit 1) except select 4 intersect select 5 order by a desc limit 5 offset 2) x
-- expect-diff: open audit finding
show create view r7
create view r8 as with recursive c(n) as (select 1 union all select n+1 from c where n<3), d as (select 2 as z) select * from c, d
-- expect-diff: open audit finding
show create view r8
create view r9 as select t1.a, t2.* from (t as t1 left outer join t as t2 on t1.a=t2.a) right join t t3 using (a) natural join t t4 cross join t t5 inner join t t6 straight_join t t7 on t6.a=t7.a
create view r9 as select t1.a from t as t1 left outer join (t as t2, t t8) on t1.a=t2.a right join t t3 on t3.a=t1.a cross join t t5 inner join t t6 straight_join t t7 on t6.a=t7.a where exists (select 1) and t1.a in (select a from t) and t1.a > any (select 1) and t1.a = all (select 1) and (t1.a, 1) = (select 1, 2) and not exists (select 3)
-- expect-diff: open audit finding
show create view r9
create view r10 as select /*+ use_index(t, ia) */ sql_no_cache distinct a from t use index () where a = 1 group by a with rollup having a > 1 order by 1 limit 3
create view r10 as select /*+ max_execution_time(1) */ distinct high_priority sql_calc_found_rows sql_small_result straight_join a from t partition (p0) as x
create view r11 as select a from t group by a with rollup having grouping(a) = 1 order by a desc, 1 limit 1,3
-- expect-diff: open audit finding
show create view r11
create view r12 as select a from t tablesample system (10 percent)
create view r12 as select a from t for update
-- expect-diff: open audit finding
create view r12 as select a from t as of timestamp '2020-01-01'
-- expect-diff: open audit finding
create view r12 as select a from t as of timestamp now()
create view r13 as table t
-- expect-diff: open audit finding
show create view r13
create view r14 as values row(1,2), row(3,4)
create view r15 as select (select a from t limit 1) as x, ((1)) as y, (select 1) + 1 as z, row(1,2) = row(1,2) as w, (1,2) in ((1,2),(3,4)) as v
-- expect-diff: open audit finding
show create view r15
create view r16 as select `a``b` from (select 1 as `a``b`) x
-- expect-diff: open audit finding
show create view r16
create or replace algorithm=merge definer='u'@'h' sql security invoker view r17 (x,y) as select a, b from t with local check option
show create view r17
create algorithm=temptable view r18 as select a from t with cascaded check option
-- expect-diff: open audit finding
show create view r18
