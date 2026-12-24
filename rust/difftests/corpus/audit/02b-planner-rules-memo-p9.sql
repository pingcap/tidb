create table t(a int, b int, c int)
insert into t values(1,1,1),(1,2,2),(2,1,3),(2,2,null),(null,3,1),(3,3,3)
create table o(x int)
insert into o values(3)
select x, (select count(*) from (select sum(c) over (partition by c) as a, c from t) w where w.c < o.x) from o
insert into o values(2),(3)
select x, (select count(*) from (select sum(c) over (partition by c) as a, c from t) w where w.c < o.x) from o
set tidb_window_concurrency=1
select x, (select count(*) from (select sum(c) over (partition by c) as a, c from t) w where w.c < o.x) from o
set tidb_window_concurrency=4
set tidb_enable_parallel_apply=1
select x, (select count(*) from (select sum(c) over (partition by c) as a, c from t) w where w.c < o.x) from o
set tidb_enable_parallel_apply=0
set tidb_streamagg_concurrency=4
select x, (select /*+ no_decorrelate() */ count(*) from (select /*+ stream_agg() */ sum(a) as a, c from t where t.c < o.x group by c) w ) from o
set tidb_merge_join_concurrency=4
select x, (select /*+ no_decorrelate() */ count(*) from (select /*+ merge_join(t,s) */ t.a from t join t s on t.a=s.a where t.c < o.x) w ) from o
