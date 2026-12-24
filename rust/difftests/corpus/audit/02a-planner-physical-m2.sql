create table t(a int primary key,b int,c varchar(20) collate utf8mb4_general_ci,d decimal(10,2),e int, g int as (b+1) virtual, key kb(b))
create table u(a int primary key,b int,c varchar(20),key kb(b)) partition by hash(a) partitions 3
insert into t(a,b,c,d,e) values(1,1,"a",1.5,2),(2,2,"b",2.5,3),(3,3,"c",3.5,3)
insert into u values(1,1,"a"),(2,2,"b"),(3,3,"c")
analyze table t,u
alter table t set hypo tiflash replica 1
alter table u set hypo tiflash replica 1
set tidb_allow_mpp=1
set tidb_enforce_mpp=1
-- expect-diff: open audit finding
explain format='brief' select count(distinct b), count(*) from t
show warnings
-- expect-diff: open audit finding
explain format='brief' select count(distinct b), sum(e+1) from t
show warnings
explain format='brief' select count(distinct b), sum(e) from t
show warnings
explain format='brief' select count(distinct b,c), max(e) from t
show warnings
explain format='brief' select count(distinct b), count(distinct e) from t
show warnings
explain format='brief' select count(distinct b), count(distinct e), sum(d) from t
show warnings
explain format='brief' select count(distinct b), count(distinct e), count(*) from t
show warnings
explain format='brief' select count(distinct b), count(distinct b,e) from t
show warnings
explain format='brief' select sum(distinct b) from t
show warnings
explain format='brief' select avg(b) from t
show warnings
explain format='brief' select avg(b), count(distinct c) from t
show warnings
explain format='brief' select avg(d), c from t group by c
show warnings
explain format='brief' select c, count(distinct b) from t group by c
show warnings
explain format='brief' select c, group_concat(b) from t group by c
show warnings
explain format='brief' select c, group_concat(b order by e) from t group by c
show warnings
explain format='brief' select c, group_concat(distinct b order by e) from t group by c
show warnings
explain format='brief' select group_concat(distinct b order by e) from t
show warnings
explain format='brief' select approx_count_distinct(b) from t
show warnings
explain format='brief' select c, approx_count_distinct(b) from t group by c
show warnings
explain format='brief' select bit_or(b) from t
show warnings
explain format='brief' select json_arrayagg(b) from t
show warnings
explain format='brief' select max(g) from t
show warnings
explain format='brief' select g, count(*) from t group by g
show warnings
explain format='brief' select count(*) from t where g > 2
show warnings
explain format='brief' select b+1, count(*) from t group by b+1
show warnings
explain format='brief' select distinct c from t
show warnings
explain format='brief' select distinct b,c from t order by c limit 2
show warnings
explain format='brief' select * from t order by b limit 2
show warnings
explain format='brief' select * from t order by b+1 limit 2
show warnings
explain format='brief' select * from t limit 2
show warnings
explain format='brief' select b, row_number() over (order by e) from t
show warnings
explain format='brief' select b, row_number() over (partition by c order by e) from t
show warnings
explain format='brief' select b, sum(d) over (partition by c order by e rows between 1 preceding and current row) from t
show warnings
explain format='brief' select b, sum(d) over (partition by c order by e range between 1 preceding and current row) from t
show warnings
explain format='brief' select b, lag(d,1,0) over (partition by c order by e), rank() over (partition by c order by b) from t
show warnings
explain format='brief' select b, ntile(2) over (partition by c order by e) from t
show warnings
explain format='brief' select b, first_value(d) over (partition by c order by e) from t
show warnings
explain format='brief' select c, sum(b) from t group by c with rollup
show warnings
explain format='brief' select c, e, sum(b), grouping(c) from t group by c, e with rollup
show warnings
explain format='brief' select c, e, count(distinct b) from t group by c, e with rollup
show warnings
explain format='brief' select count(*) from t union all select count(*) from u
show warnings
explain format='brief' select b from t union all select b from u
show warnings
explain format='brief' select b from t union select b from u
show warnings
explain format='brief' select t.c, sum(u.b) from t join u on t.a=u.a group by t.c
show warnings
explain format='brief' select t.a, sum(u.b) from t join u on t.a=u.a group by t.a
show warnings
explain format='brief' select * from t left join u on t.a=u.a and t.b>1
show warnings
explain format='brief' select * from t right join u on t.a=u.a and t.b>1
show warnings
explain format='brief' select * from t left join u on t.a=u.a and u.b>1 where t.e>1
show warnings
explain format='brief' select * from t where a in (select b from u)
show warnings
explain format='brief' select * from t where a not in (select b from u)
show warnings
explain format='brief' select * from t where not exists (select 1 from u where u.b=t.b)
show warnings
explain format='brief' select * from t, u
show warnings
explain format='brief' select * from t join u on t.a>u.a
show warnings
explain format='brief' select * from t join u on t.c=u.c
show warnings
explain format='brief' select * from t join u on t.d=u.b
show warnings
explain format='brief' select * from t join u on t.b <=> u.b
show warnings
explain format='brief' select a, (select count(*) from u where u.b=t.b) from t
show warnings
explain format='brief' select a, a in (select b from u) from t
show warnings
explain format='brief' with x as (select b, count(*) c from t group by b) select * from x p join x q on p.b=q.b
show warnings
explain format='brief' select * from u where b=2
show warnings
explain format='brief' select count(*) from u
show warnings
explain format='brief' select count(*) from u partition(p1) where b>1
show warnings
explain format='brief' select /*+ hash_agg() */ c, count(*) from t group by c
show warnings
explain format='brief' select /*+ stream_agg() */ c, count(*) from t group by c
show warnings
explain format='brief' select /*+ mpp_1phase_agg() */ c, count(*) from t group by c
-- expect-diff: open audit finding
show warnings
explain format='brief' select /*+ mpp_2phase_agg() */ c, count(*) from t group by c
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
explain format='brief' select /*+ mpp_1phase_agg() */ count(*) from t
-- expect-diff: open audit finding
show warnings
explain format='brief' select /*+ agg_to_cop() */ c, count(*) from t group by c
show warnings
explain format='brief' select /*+ limit_to_cop() */ * from t order by b limit 1
show warnings
explain format='brief' select max(b), min(e) from t
show warnings
explain format='brief' select c, max_count(b) from t group by c
show warnings
explain format='brief' select sum(if(b>1,1,0)) from t
show warnings
explain format='brief' select upper(c), count(*) from t group by upper(c)
show warnings
explain format='brief' select soundex(c) from t
show warnings
explain format='brief' select * from t where soundex(c)='A'
show warnings
show warnings
explain format='brief' select * from t for update
show warnings
-- expect-diff: open audit finding
show warnings
explain format='brief' select tidb_shard(b) from t
show warnings
explain format='brief' select std(b), var_pop(b), stddev_samp(b) from t
show warnings
explain format='brief' select c, any_value(b) from t group by c
show warnings
explain format='brief' select count(distinct b) from t group by c
show warnings
explain format='brief' select avg(distinct b) from t
show warnings
explain format='brief' select max(c) from t
show warnings
explain format='brief' select c, min(c) from t group by c
show warnings
explain format='brief' select 1 from t having count(*)>1
show warnings
explain format='brief' select sum(b) from t having max(e)>1
show warnings
