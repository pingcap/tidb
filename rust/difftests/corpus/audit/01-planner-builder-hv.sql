create table t(a int primary key, b int, c varchar(10), key b(b), key bc(b,c))
insert into t values(1,1,'a'),(2,2,'b'),(3,3,'c')
create table t2(a int primary key, b int, key b(b))
insert into t2 values(1,1),(2,2),(3,3)
select /*+ set_var(sql_mode='') */ @@sql_mode
select /*+ set_var(group_concat_max_len=4) */ group_concat(c order by a) from t
select /*+ set_var(group_concat_max_len=4) set_var(group_concat_max_len=5) */ group_concat(c order by a) from t
show warnings
select /*+ set_var(nosuch=1) */ 1
show warnings
select /*+ set_var(autocommit=0) */ @@autocommit
show warnings
select /*+ set_var(max_execution_time='abc') */ 1
-- expect-diff: open audit finding
show warnings
select /*+ set_var(time_zone='+10:00') */ @@time_zone
show warnings
select /*+ set_var(tidb_opt_agg_push_down=1) */ @@tidb_opt_agg_push_down
show warnings
insert /*+ set_var(sql_mode='') */ into t2 values('4x',1)
show warnings
select * from t2 order by a
-- expect-diff: open audit finding
insert into t2 select /*+ set_var(sql_mode='') */ '5x',1
-- expect-diff: open audit finding
show warnings
select 1/0, (select /*+ set_var(sql_mode='') */ 1)
prepare s1 from 'select /*+ set_var(group_concat_max_len=4) */ group_concat(c order by a),@@group_concat_max_len from t where b>?'
set @p=0
execute s1 using @p
execute s1 using @p
select @@group_concat_max_len
select /*+ max_execution_time(1000) max_execution_time(2000) */ 1
show warnings
select /*+ memory_quota(1 mb) */ count(*) from t
select /*+ memory_quota(0 mb) */ count(*) from t
show warnings
select /*+ memory_quota(-1 mb) */ count(*) from t
-- expect-diff: open audit finding
show warnings
select /*+ ignore_plan_cache() */ * from t where a=1
select /*+ use_index(t, nosuch) */ * from t where b=1
show warnings
select /*+ use_index(nosuch, b) */ * from t where b=1
show warnings
select /*+ use_index(t2, b) */ * from t where b=1
show warnings
select /*+ use_index(t, b) ignore_index(t, b) */ a from t where b=1
show warnings
select /*+ use_index_merge(t, b, nosuch) */ a from t where b=1 or a=2
show warnings
select /*+ hash_join(nosuch) */ t.a from t join t2 on t.a=t2.a order by 1
show warnings
select /*+ inl_join(t2) hash_join(t2) */ t.a from t join t2 on t.a=t2.a order by 1
show warnings
select /*+ inl_join(t2) no_index_join(t2) */ t.a from t join t2 on t.a=t2.a order by 1
-- expect-diff: open audit finding
show warnings
select /*+ leading(t2, nosuch) */ t.a from t join t2 on t.a=t2.a order by 1
show warnings
select /*+ leading(t2) leading(t) */ t.a from t join t2 on t.a=t2.a order by 1
show warnings
select /*+ leading(t2, t) straight_join() */ t.a from t join t2 on t.a=t2.a order by 1
show warnings
select /*+ hash_agg() stream_agg() */ count(*) from t group by b
show warnings
select /*+ merge_join(t2) */ t.a from t join t2 on t.a>t2.a order by 1
show warnings
select /*+ hash_join_build(t2) */ t.a from t join t2 on t.a=t2.a order by 1
show warnings
select /*+ hash_join_build(t) hash_join_build(t2) */ t.a from t join t2 on t.a=t2.a order by 1
show warnings
select /*+ read_from_storage(tiflash[t]) */ a from t order by 1
show warnings
select /*+ read_from_storage(tikv[t], tiflash[t]) */ a from t order by 1
show warnings
select /*+ read_from_storage(nosuch[t]) */ a from t order by 1
-- expect-diff: open audit finding
show warnings
select /*+ qb_name(x) */ a from t where a in (select /*+ qb_name(x) */ a from t2) order by 1
show warnings
select /*+ qb_name(x, sel_9) */ a from t order by 1
show warnings
select /*+ use_index(@sel_2 t2 b) */ a from t where a in (select a from t2) order by 1
show warnings
select /*+ use_index(@sel_3 t2 b) */ a from t where a in (select a from t2) order by 1
show warnings
select /*+ use_index(@nosuch t2 b) */ a from t where a in (select a from t2) order by 1
show warnings
select /*+ semi_join_rewrite() */ a from t order by 1
show warnings
select a from t where a in (select /*+ semi_join_rewrite() */ a from t2) order by 1
show warnings
select a from t where a not in (select /*+ semi_join_rewrite() */ a from t2) order by 1
show warnings
select /*+ no_decorrelate() */ a from t order by 1
show warnings
select a from t where exists (select /*+ no_decorrelate(), semi_join_rewrite() */ 1 from t2 where t2.a=t.a) order by 1
show warnings
select a from t where a in (select /*+ no_decorrelate() */ a from t2) order by 1
show warnings
with c as (select /*+ merge() */ * from t) select * from c x join c y using(a) order by 1
show warnings
select /*+ merge() */ a from t order by 1
show warnings
select /*+ limit_to_cop() agg_to_cop() */ count(*) from t limit 1
show warnings
select /*+ time_range('2020-01-01','2020-01-02') */ a from t order by 1
show warnings
select /*+ resource_group(nosuch) */ 1
show warnings
select /*+ resource_group(default) resource_group(x) */ 1
show warnings
select /*+ order_index(t, b) */ a from t where b>0 order by b
show warnings
select /*+ no_order_index(t, b) */ a from t where b>0 order by b
show warnings
select /*+ order_index(t, b, bc) */ a from t where b>0 order by b
show warnings
select /*+ index_lookup_pushdown(t, b) */ * from t where b>0 order by a
show warnings
select /*+ mpp_1phase_agg() */ count(*) from t
show warnings
select /*+ shuffle_join(t2) broadcast_join(t2) */ t.a from t join t2 on t.a=t2.a order by 1
-- expect-diff: open audit finding
show warnings
select /*+ use_toja(true) */ a from t where a in (select a from t2) order by 1
select /*+ use_cascades(true) */ a from t order by 1
show warnings
select /*+ read_consistent_replica() */ a from t order by 1
show warnings
select /*+ query_type(olap) */ a from t order by 1
show warnings
select /*+ write_slow_log */ a from t order by 1
show warnings
select /*+ nth_plan(1) */ a from t order by 1
show warnings
select /*+ nth_plan(0) */ a from t order by 1
show warnings
update /*+ use_index(t, nosuch) */ t set b=1 where a=99
show warnings
delete /*+ hash_join(nosuch) */ from t where a=99
show warnings
insert /*+ use_index(t2, b) */ into t2 select * from t2 where a=99
show warnings
