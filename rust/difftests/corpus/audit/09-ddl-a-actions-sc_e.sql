create table l (a int)
split table l between (0) and (1000) regions 4
create table sp (a int primary key, b int, key ib(b))
split table sp between (0) and (100000) regions 5
split table sp by (1000),(2000)
split table sp index ib between (0) and (1000) regions 4
split table sp index nosuch between (0) and (1000) regions 4
split table sp between (0) and (10) regions 20
split table sp between (100) and (0) regions 4
split table sp between (0) and (10000) regions 1001
split table sp between (0) and (10000) regions 1
split table sp between (0,1) and (10000) regions 4
split table sp between ('a') and (10000) regions 4
create table sp2 (a int) partition by hash(a) partitions 2 pre_split_regions=2 shard_row_id_bits=2
split partition table sp2 between (0) and (100000) regions 3
split region for partition table sp2 partition (p0) between (0) and (100000) regions 3
admin repair table t1 create table t1 (a int)
