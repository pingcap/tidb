create table t(a int, b int, c int, key iab(a,b))
insert into t values (1,1,1),(1,2,2),(2,1,3)
analyze table t
explain format='plan_tree' select /*+ skip_scan(t, iab) */ a,b from t where b=1
explain format='plan_tree' select a,b from t where b=1
set tidb_opt_enable_skip_scan=1
select @@tidb_opt_enable_skip_scan
explain format='plan_tree' select a,b from t where b=1
explain format='plan_tree' select /*+ no_skip_scan(t) */ a,b from t where b=1
explain format='plan_tree' select /*+ no_skip_scan() */ a,b from t where b=1
