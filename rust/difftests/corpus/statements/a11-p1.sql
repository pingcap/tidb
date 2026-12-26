set global tidb_enable_auto_analyze = off
set global tidb_auto_analyze_concurrency = 3
set global tidb_enable_auto_analyze = on
set global tidb_auto_analyze_concurrency = 3
select @@global.tidb_auto_analyze_concurrency
set global tidb_auto_analyze_concurrency = default
set global tidb_enable_auto_analyze_priority_queue = off
set global tidb_enable_auto_analyze_priority_queue = on
select @@global.tidb_enable_auto_analyze_priority_queue
replace into mysql.global_variables (variable_name, variable_value) values ('tidb_enable_auto_analyze_priority_queue', 'OFF')
flush privileges
select @@global.tidb_enable_auto_analyze_priority_queue
create database fixa11lock
use fixa11lock
create table t (a int)
set global tidb_stmt_summary_internal_query = 1
insert into t values (1), (2), (3)
flush stats_delta *.*
select digest_text from information_schema.statements_summary where digest_text like 'select `table_id` from `mysql` . `stats_meta`%for update%'
set global tidb_stmt_summary_internal_query = default
drop database fixa11lock
create database fixa11merge
use fixa11merge
set @@tidb_partition_prune_mode = 'dynamic'
create table t (a int) partition by range (a) (partition p0 values less than (10), partition p1 values less than (20), partition p2 values less than (30))
insert into t values (1), (2), (11), (12), (21), (22)
analyze table t
update mysql.stats_histograms set cm_sketch = x'0a030a0101' where table_id = (select tidb_partition_id from information_schema.partitions where table_schema = 'fixa11merge' and table_name = 't' and partition_name = 'p1')
update mysql.stats_histograms set cm_sketch = x'0a040a020101' where table_id = (select tidb_partition_id from information_schema.partitions where table_schema = 'fixa11merge' and table_name = 't' and partition_name = 'p2')
insert into t values (3), (4), (5)
flush stats_delta *.*
analyze table t partition p0
select distinct_count, cm_sketch is null or length(cm_sketch) = 0 from mysql.stats_histograms where table_id = (select tidb_table_id from information_schema.tables where table_schema = 'fixa11merge' and table_name = 't')
drop database fixa11merge
