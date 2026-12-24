create table t(a int, b int, c int)
insert into t values (1,1,1),(2,2,1),(3,3,1),(4,4,1),(5,5,1)
select a,(select /*+ hash_agg() */ group_concat(t2.b order by t2.b) from t t2 where t2.a>=t1.a group by t2.c limit 1) x from t t1
select a from t t1 where exists (select /*+ hash_agg() no_decorrelate() */ group_concat(t2.b order by t2.b) k from t t2 where t2.a>=t1.a group by t2.c having length(k)>=1 limit 1)
set tidb_hashagg_final_concurrency=1, tidb_hashagg_partial_concurrency=1
select a,(select /*+ hash_agg() */ sum(t2.b) from t t2 where t2.a>=t1.a group by t2.c limit 1) x from t t1
-- expect-diff: open audit finding
select a,(select /*+ hash_agg() */ sum(t2.b) from t t2 where t2.a>=t1.a group by t2.b%2 limit 1) x from t t1
