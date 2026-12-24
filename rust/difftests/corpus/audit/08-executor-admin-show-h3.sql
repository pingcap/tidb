create table t(a int, b int, c int, key iab(a,b))
explain format='plan_tree' select /*+ skip_scan(t, iab) */ * from t where b=1
-- expect-diff: open audit finding
show warnings
explain format='plan_tree' select /*+ no_skip_scan(t) */ * from t where b=1
-- expect-diff: open audit finding
show warnings
explain format='plan_tree' select /*+ no_skip_scan() */ * from t where b=1
-- expect-diff: open audit finding
show warnings
explain format='plan_tree' select /*+ tiflash_lm_filter(t, b) */ * from t where b=1
-- expect-diff: open audit finding
show warnings
