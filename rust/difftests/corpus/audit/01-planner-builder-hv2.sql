create table t2(a int primary key, b int, key b(b))
create table t(a int primary key, b int, key b(b))
insert into t2 values(1,1),(2,2),(3,3)
insert into t values(1,1),(2,2),(3,3)
insert /*+ set_var(sql_mode='') */ into t2 values('4x',1)
show warnings
select * from t2 order by a
insert /*+ set_var(sql_mode='') */ into t2 values(5,'abc')
select * from t2 order by a
update /*+ set_var(sql_mode='') */ t2 set b='7x' where a=1
select * from t2 order by a
update /*+ set_var(sql_mode='') */ t2 set b='7x' where a>1
select * from t2 order by a
delete /*+ set_var(sql_mode='') */ from t2 where b='7y'
select * from t2 order by a
select /*+ set_var(sql_mode='') */ 1/0
show warnings
select /*+ set_var(sql_mode='') */ b, max(a) from t2 group by a
select /*+ set_var(sql_mode='') */ b, a from t2 group by b
select /*+ set_var(sql_mode='ansi_quotes') */ "a" from t2 limit 1
select /*+ set_var(sql_mode='no_unsigned_subtraction') */ cast(1 as unsigned)-2
select /*+ set_var(sql_mode='pad_char_to_full_length') */ length(cast('a' as char(5)))
-- expect-diff: open audit finding
select /*+ set_var(time_zone='+10:00') */ from_unixtime(0)
-- expect-diff: open audit finding
select /*+ set_var(time_zone='+10:00') */ from_unixtime(b) from t where a=1
select /*+ set_var(div_precision_increment=10) */ 1/3
select /*+ set_var(div_precision_increment=10) */ b/3 from t where a=1
select /*+ set_var(max_allowed_packet=1024) */ length(repeat('a',5000))
show warnings
select /*+ set_var(tidb_enable_noop_functions=1) */ get_lock('x',1)
select /*+ set_var(sql_select_limit=1) */ * from t order by a
select /*+ set_var(tidb_isolation_read_engines='tiflash') */ * from t order by a
select /*+ set_var(foreign_key_checks=0) */ @@foreign_key_checks
-- expect-diff: open audit finding
select /*+ set_var(collation_connection='utf8mb4_general_ci') */ 'a'='A'
select /*+ set_var(default_week_format=1) */ week('2020-01-01')
-- expect-diff: open audit finding
show warnings
select /*+ set_var(tidb_allow_mpp=0) */ @@tidb_allow_mpp
select /*+ set_var(last_insert_id=5) */ last_insert_id()
select /*+ set_var(rand_seed1=5) */ 1
show warnings
select /*+ set_var(tidb_snapshot='2020-01-01') */ 1
show warnings
select /*+ set_var(max_execution_time='abc') */ 1
-- expect-diff: open audit finding
show warnings
select /*+ inl_join(t2) no_index_join(t2) */ t.a from t join t2 on t.a=t2.a order by 1
-- expect-diff: open audit finding
show warnings
select /*+ inl_hash_join(t2) no_index_hash_join(t2) */ t.a from t join t2 on t.a=t2.a order by 1
-- expect-diff: open audit finding
show warnings
select /*+ inl_merge_join(t2) no_index_merge_join(t2) */ t.a from t join t2 on t.a=t2.a order by 1
show warnings
select /*+ merge_join(t2) no_merge_join(t2) */ t.a from t join t2 on t.a=t2.a order by 1
show warnings
select /*+ hash_join(t2) no_hash_join(t2) */ t.a from t join t2 on t.a=t2.a order by 1
show warnings
select /*+ shuffle_join(t2) broadcast_join(t2) */ t.a from t join t2 on t.a=t2.a order by 1
-- expect-diff: open audit finding
show warnings
select /*+ shuffle_join(t2) */ t.a from t join t2 on t.a=t2.a order by 1
-- expect-diff: open audit finding
show warnings
select /*+ no_index_join(t2) */ t.a from t join t2 on t.a=t2.a order by 1
show warnings
