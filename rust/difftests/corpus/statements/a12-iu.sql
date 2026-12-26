select table_schema, table_name, index_name from information_schema.tidb_index_usage where table_schema <> 'mysql' order by 1,2,3;
select table_schema, table_name, index_name from information_schema.tidb_index_usage where table_schema = 'mysql' and table_name like 't%' order by 1,2,3;
