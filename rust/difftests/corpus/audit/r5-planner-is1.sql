create table T1(A int primary key, B int, key KA(B), key `k%b`(B))
create table t2(a int primary key nonclustered, b int, c int check (c>1)) partition by hash(a) partitions 3
create view V1 as select * from T1
create sequence Sq1
create global temporary table gt(a int) on commit delete rows
create temporary table lt(a int)
select index_name from information_schema.statistics where table_schema=database() and index_name='primary'
select index_name from information_schema.statistics where table_schema=database() and index_name like 'k\%b'
select index_name from information_schema.statistics where table_schema=database() and lower(index_name)='ka'
select index_name from information_schema.statistics where table_schema=database() and upper(index_name)='KA'
select index_name from information_schema.statistics where table_schema=database() and upper(index_name)='ka'
select column_name,ordinal_position from information_schema.columns where table_schema=database() and column_name='a'
select column_name,ordinal_position from information_schema.columns where table_schema=database() and column_name='A'
select column_name,ordinal_position from information_schema.columns where table_schema=database() and column_name like 'a'
select column_name,ordinal_position from information_schema.columns where table_schema=database() and column_name not like 'a'
select table_name,column_name,ordinal_position from information_schema.columns where table_schema=database() and table_name like 't_' and column_name like 'B'
select table_name from information_schema.columns where table_schema=database()
select constraint_name from information_schema.key_column_usage where table_schema=database() and constraint_name='primary'
select constraint_name from information_schema.key_column_usage where table_schema=database() and constraint_name like 'primary'
select constraint_name from information_schema.key_column_usage where table_schema=database() and constraint_schema like 'TE%'
select constraint_name from information_schema.table_constraints where table_schema=database() and constraint_schema like 'x%'
select constraint_name from information_schema.table_constraints where table_schema=database() and constraint_schema like '%'
select sequence_name from information_schema.sequences where sequence_schema=database() and sequence_name='sq1'
select sequence_name from information_schema.sequences where sequence_schema=database() and sequence_name like 'sq1'
select schema_name from information_schema.schemata where schema_name='MYSQL'
select schema_name from information_schema.schemata where schema_name like 'MYSQL'
select schema_name from information_schema.schemata where schema_name like 'INFORMATION_SCHEM_'
select schema_name from information_schema.schemata where schema_name='INFORMATION_SCHEMA'
select constraint_name from information_schema.check_constraints where constraint_schema=database() and constraint_name='T2_CHK_1'
select constraint_name from information_schema.check_constraints where constraint_schema like database()
select table_name from information_schema.views where table_schema=database() and table_name='v1'
select table_name from information_schema.views where table_schema=database() and table_name like 'v1'
