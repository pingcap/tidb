set tiflash_query_spill_ratio='0x1p-2'
select @@tiflash_query_spill_ratio
set tidb_opt_selectivity_factor='0x1p-1'
select @@tidb_opt_selectivity_factor
set tidb_opt_cpu_factor='0x1p-1'
select @@tidb_opt_cpu_factor
set tiflash_query_spill_ratio='nan'
select @@tiflash_query_spill_ratio
set tidb_opt_selectivity_factor='nan'
select @@tidb_opt_selectivity_factor
set max_execution_time='+5'
set names utf8mb4 collate utf8mb4_bin
set names utf8 collate utf8mb4_bin
show warnings
set names nosuch
set names utf8mb4 collate nosuch
show warnings
set character set latin1
select @@character_set_client,@@character_set_connection,@@character_set_results,@@collation_connection
set names default
select @@character_set_client,@@character_set_connection,@@character_set_results,@@collation_connection
set names UTF8MB4
select @@character_set_client,@@character_set_connection,@@character_set_results,@@collation_connection
set @@character_set_client='UTF8'
select @@character_set_client
set @@collation_connection='UTF8MB4_GENERAL_CI'
select @@collation_connection,@@character_set_connection
set default_collation_for_utf8mb4='utf8mb4_general_ci'
set names utf8mb4
select @@collation_connection
set @@character_set_connection=utf8mb4
select @@collation_connection
set transaction isolation level read committed
select @@tx_isolation,@@tx_isolation_one_shot
begin
select 1
commit
select @@tx_isolation_one_shot
set session transaction isolation level read committed
select @@tx_isolation,@@transaction_isolation
-- expect-diff: open audit finding
set transaction isolation level serializable
-- expect-diff: open audit finding
show warnings
set tx_isolation='READ-UNCOMMITTED'
show warnings
set tidb_skip_isolation_level_check=1
set tx_isolation='serializable'
show warnings
select @@tx_isolation
