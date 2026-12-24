create table t(a int, b int, c int)
insert into t values (1,1,1),(2,2,1),(3,3,1),(4,4,1),(5,5,1)
explain format='brief' select a,(select /*+ hash_agg() */ count(distinct t2.b) from t t2 where t2.a>=t1.a group by t2.c limit 1) x from t t1
select a,(select /*+ hash_agg() */ count(distinct t2.b) from t t2 where t2.a>=t1.a group by t2.c limit 1) x from t t1
select a from t t1 where exists (select /*+ hash_agg() no_decorrelate() */ count(distinct t2.b) k from t t2 where t2.a>=t1.a group by t2.c having k>1 limit 1)
select a,(select /*+ hash_agg() */ sum(t2.b) from t t2 where t2.a>=t1.a group by t2.c limit 1) x from t t1
select a,(select /*+ stream_agg() */ sum(t2.b) from t t2 where t2.a>=t1.a group by t2.c limit 1) x from t t1
