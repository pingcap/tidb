create table t(a int primary key,b int,c varchar(20),d int)
insert into t values(1,1,"a",1),(2,2,"b",2),(3,3,"c",3)
analyze table t
alter table t set hypo tiflash replica 1
set tidb_allow_mpp=1
set tidb_enforce_mpp=1
-- expect-diff: open audit finding
explain format='brief' select max_count(b) from t
explain format='brief' select c,max_count(b),count(*) from t group by c
-- expect-diff: open audit finding
explain format='brief' select max_count(b),count(distinct c) from t
explain format='brief' select x.d, max_count(x.b) from t x join t y on x.b=y.b group by x.d
-- expect-diff: open audit finding
explain format='brief' select max_count(m) from (select c, max(b) m from t group by c) z
explain format='brief' select c,group_concat(b order by d),max_count(b) from t group by c
explain format='brief' select group_concat(b order by d) from t
set tidb_enable_skew_distinct_agg=1
explain format='brief' select c,max_count(b) from t group by c
explain format='brief' select c,count(distinct b) from t group by c
explain format='brief' select c,count(distinct b), sum(d) from t group by c
set tidb_enable_skew_distinct_agg=0
set tidb_opt_enable_3stage_multi_distinct_agg=1
explain format='brief' select count(distinct b), count(distinct c), count(distinct d) from t
explain format='brief' select count(distinct b), count(distinct c), sum(a) from t
show warnings
explain format='brief' select count(distinct b), count(distinct c), sum(b) from t
show warnings
explain format='brief' select count(distinct b,c), count(distinct c,d) from t
set tidb_enable_tiflash_pipeline_model=1
set tidb_opt_agg_push_down=1
explain format='brief' select x.c, sum(y.b) from t x join t y on x.a=y.d group by x.c
explain format='brief' select x.c, count(distinct y.b) from t x left join t y on x.a=y.d group by x.c order by x.c limit 2
explain format='brief' select * from (select b, rank() over (partition by c order by d) r from t) z where r<3
explain format='brief' select * from (select b, row_number() over (order by d) r from t) z where r<3
set tiflash_fine_grained_shuffle_stream_count=8
explain format='brief' select b, rank() over (partition by c order by d) r from t
explain format='brief' select c, count(*) from t group by c
explain format='brief' select x.b from t x join t y on x.b=y.b
