create table t(a int, b int, c varchar(20), d decimal(10,2), dt datetime, key(a))
create table s(a int, b int not null, x int primary key, y int unique, key(b))
insert into t values(1,1,'a',1.5,'2020-01-01'),(1,2,'b',2.5,'2020-01-02'),(2,null,'c',null,null),(null,3,null,4,'2020-01-05'),(3,3,'3',3,'2020-01-07')
insert into s values(1,1,1,1),(1,2,2,2),(null,3,3,null),(3,3,4,4)
-- expect-diff: open audit finding
select *, * from t
-- expect-diff: open audit finding
select 1, * from t
select * from t join s using(a,a)
select * from t join s using(a,b)
select * from t join s using(zz)
select * from t join s using(c)
select * from t natural join s
select * from t natural left join s
select * from t natural right join s
select a, t.a, s.a from t natural right join s
select a, t.a, s.a from t left join s using(a)
select t.*, s.* from t join s using(a)
select s.*, t.* from t natural join s
select * from t t1 join t t2 using(a) join s using(a)
select * from t t1 join (t t2 join s using(a)) using(b)
select a from t t1 join t t2 on t1.a=t2.a join s using(a)
select a from t t1 join t t2 using(a) join s on s.a=t1.a
select b from t t1 join t t2 using(a)
select @@sql_auto_is_null
set tidb_enable_noop_variables=0
select @@sql_auto_is_null, @@query_cache_size
select @@query_cache_type
show warnings
set query_cache_type=1
set tidb_enable_noop_variables=1
set tidb_opt_cartesian_bcj=0
-- expect-diff: open audit finding
select row_number() over w from t window w as (order by a), w as (order by b)
select row_number() over w from t window w as (w1), w1 as (w)
select row_number() over w from t window w as (w1)
select row_number() over w1 from t window w as (order by a)
select row_number() over (w rows unbounded preceding) from t window w as (order by a)
select sum(a) over (w partition by b) from t window w as (order by a)
select sum(a) over (w order by b) from t window w as (order by a)
select sum(a) over (w order by b) from t window w as (partition by a)
select sum(a) over (w) from t window w as (partition by a rows unbounded preceding)
select sum(a) over w from t window w as (partition by a rows unbounded preceding)
-- expect-diff: open audit finding
select sum(a) over (order by dt rows interval 1 day preceding) from t
-- expect-diff: open audit finding
select sum(a) over (order by dt rows between interval 1 day preceding and current row) from t
select sum(a) over (order by dt range interval 1 day preceding) from t
select sum(a) over (order by a range interval 1 day preceding) from t
select sum(a) over (order by dt range 1 preceding) from t
select sum(a) over (order by a,b range 1 preceding) from t
select sum(a) over (range 1 preceding) from t
select sum(a) over (order by c range 1 preceding) from t
select sum(a) over (order by a rows -1 preceding) from t
select sum(a) over (order by a rows 1.5 preceding) from t
select sum(a) over (order by a rows null preceding) from t
select sum(a) over (order by a rows a preceding) from t
select sum(a) over (order by a range a preceding) from t
select sum(a) over (order by a range -1 preceding) from t
select sum(a) over (order by a range null preceding) from t
select sum(a) over (order by a rows between unbounded following and current row) from t
select sum(a) over (order by a rows between current row and unbounded preceding) from t
select sum(a) over (order by a rows between current row and 1 preceding) from t
select sum(a) over (order by a rows between 1 following and current row) from t
select sum(a) over (order by a rows between 1 following and 2 following) from t
select sum(a) over (order by a rows between 2 following and 1 following) from t
select sum(a) over (order by a rows between 1 preceding and 2 preceding) from t
-- expect-diff: open audit finding
select sum(a) over (order by a rows unbounded following) from t
select sum(a) over (order by a groups 1 preceding) from t
select a from t where row_number() over () = 1
select a from t group by row_number() over ()
select a from t having row_number() over () = 1
select row_number() over (order by row_number() over ()) from t
select sum(row_number() over ()) from t
select max(a) from t order by row_number() over ()
select a from t order by row_number() over (order by b desc)
select a, row_number() over (order by b desc) r from t order by r
select a, row_number() over (order by b desc) r from t having r>1
select a, sum(sum(b)) over (order by a) from t group by a
select a, sum(b) over (order by a) from t group by a
select a, rank() over (order by max(b)) from t group by a
select ntile(0) over () from t
select ntile(null) over (order by a,b) from t
select ntile(a) over () from t
select lead(a, -1) over () from t
-- expect-diff: open audit finding
select lead(a, null) over () from t
select lead(a, 1, 'x') over (order by a, b) from t
select lead(a, 1, b) over (order by a, b) from t
select lead(a, 0) over (order by a, b) from t
-- expect-diff: open audit finding
select lag(a, a) over (order by a, b) from t
select nth_value(a, 0) over () from t
select nth_value(a, null) over () from t
select nth_value(a, 2) over (order by a, b) from t
select nth_value(a, 2) from last over (order by a, b) from t
select first_value(a) ignore nulls over (order by a, b) from t
select first_value(a) over (order by a desc, b), last_value(b) over (partition by a order by b) from t
select cume_dist() over (order by a), percent_rank() over (order by a), dense_rank() over (order by a) from t
select sum(distinct a) over () from t
-- expect-diff: open audit finding
select count(distinct a) over (order by b) from t
select group_concat(c) over (order by b) from t
select json_arrayagg(c) over (order by a, b) from t
select json_objectagg(b, c) over (order by a, b) from t
-- expect-diff: open audit finding
select approx_count_distinct(a) over () from t
select stddev(a) over (order by b), var_pop(a) over (order by b), var_samp(a) over () from t
select bit_and(a) over (order by b), bit_or(a) over (order by b), bit_xor(a) over(order by b) from t
select max(c) over (order by b rows between 1 preceding and 1 following), min(c) over (order by b desc) from t
select avg(d) over (order by b range between 1 preceding and 1 following) from t
select avg(d) over (order by d range between 0.5 preceding and 1.5 following) from t
select count(*) over (order by dt range between interval '1' day preceding and interval 2 day following) from t
select count(*) over (order by dt desc range between interval '1' day preceding and interval 2 day following) from t
select a, b, row_number() over (partition by a order by b), (select max(x) over () from s limit 1) from t
-- expect-diff: open audit finding
select row_number() over (order by (select max(x) from s where s.a=t.a), b) from t
select 1 from t window w as (order by zz)
select 1 from t window w as (order by a range 1.5 preceding)
