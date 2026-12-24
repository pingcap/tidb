select table_schema,table_name,column_name,column_key from information_schema.columns where column_key<>'' and table_schema in ('INFORMATION_SCHEMA','PERFORMANCE_SCHEMA') order by 1,2,3
show index from performance_schema.status_by_connection
select table_name,index_name,column_name from information_schema.statistics where table_schema in ('information_schema','performance_schema')
-- expect-diff: open audit finding
select table_name,constraint_name,constraint_type from information_schema.table_constraints where table_schema in ('information_schema','performance_schema','INFORMATION_SCHEMA','PERFORMANCE_SCHEMA')
select table_name,constraint_name,column_name from information_schema.key_column_usage where table_schema in ('information_schema','performance_schema','INFORMATION_SCHEMA','PERFORMANCE_SCHEMA')
show create table performance_schema.status_by_connection
show create table performance_schema.session_variables
