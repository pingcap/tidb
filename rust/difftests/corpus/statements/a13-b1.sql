select 1/3 union all select /*+ set_var(div_precision_increment=10) */ 1/3
(select /*+ set_var(div_precision_increment=10) */ 1/3) union all (select 1/3)
(select /*+ set_var(div_precision_increment=10) */ 1/3 union all select 1/3) union all select 1/3
select 1/3 union all (select /*+ set_var(div_precision_increment=9) */ 1/3)
(select /*+ set_var(div_precision_increment=9) */ 1/3)
(select /*+ set_var(div_precision_increment=9) */ 1/3) order by 1
(select /*+ set_var(div_precision_increment=9) */ 1/3) limit 1
with c as (select 1/3 a) select /*+ set_var(div_precision_increment=9) */ 1/3 union all select a from c
select /*+ max_execution_time(200) */ 1 union all select sleep(1)
select 1 union all select /*+ max_execution_time(200) */ sleep(1)
(select /*+ max_execution_time(200) */ sleep(1)) union all select 1
create table hh(a int, b decimal(20,12))
insert into hh select /*+ memory_quota(1 MB) memory_quota(2 MB) */ 1, 1/3
insert /*+ memory_quota(1 MB) */ into hh select /*+ memory_quota(2 MB) */ 1, 1/3
insert into hh select /*+ set_var(div_precision_increment=9) */ 2, 1/3
insert into hh select /*+ max_execution_time(100) */ 2, sleep(0.3)
insert into hh select /*+ use_index(hh, x) */ 2, 1/3
replace into hh select 1,1/3 union all select /*+ set_var(div_precision_increment=9) */ 2, 1/3
insert into hh select /*+ no_such_hint(1) */ 2, 1/3
explain format='brief' select 1/3 union all select /*+ set_var(div_precision_increment=10) */ 1/3
explain format='brief' insert into hh select /*+ memory_quota(1 MB) memory_quota(2 MB) */ 1, 1/3
prepare p from 'select 1/3 union all select /*+ set_var(div_precision_increment=10) */ 1/3'
execute p
execute p
prepare p from 'insert into hh select /*+ memory_quota(1 MB) memory_quota(2 MB) */ 1, 1/3'
execute p
select /*+ set_var(tidb_hash_join_concurrency=1) */ 1
select /*+ set_var(tidb_index_serial_scan_concurrency=1) */ 1
select /*+ set_var(tidb_mpp_store_fail_ttl='1s') */ 1
select /*+ set_var(tidb_non_prepared_plan_cache_size=1) */ 1
select /*+ set_var(tidb_prepared_plan_cache_size=1) */ 1
select /*+ set_var(tidb_enable_list_partition=1) */ 1
select /*+ set_var(tidb_enable_reuse_chunk='1') */ 1
prepare p from 'select /*+ set_var(div_precision_increment=10) */ 1/3'
execute p
prepare p from 'select a from hh where a in (select sleep(0))'
prepare p from 'create table x (a int) select 1; select 2'
