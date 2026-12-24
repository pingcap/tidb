create table s1 (a int) shard_row_id_bits=4 pre_split_regions=2 partition by range(a) (partition p0 values less than (10), partition p1 values less than (20))
select count(*) from information_schema.tikv_region_status where table_name='s1' and db_name=database()
alter table s1 truncate partition p0
select count(*) from information_schema.tikv_region_status where table_name='s1' and db_name=database()
alter table s1 add partition (partition p2 values less than (30))
select count(*) from information_schema.tikv_region_status where table_name='s1' and db_name=database()
create table s2 (a int primary key, b int, key ib(b)) partition by hash(a) partitions 2 split between (0) and (10000) regions 4 split index ib between (0) and (10000) regions 3
show create table s2
create table s3 (a bigint primary key auto_random(4), b int) pre_split_regions=2
truncate table s3
