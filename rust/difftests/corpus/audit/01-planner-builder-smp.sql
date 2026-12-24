set @@tidb_partition_prune_mode='dynamic'
create table ts_p (a int) partition by hash(a) partitions 1
create table ts_q (a int) partition by hash(a) partitions 1
create table ts_dst (a int, b int)
insert into ts_p values (7)
insert into ts_dst values ((select count(*) from ts_p), (select count(*) from ts_q tablesample regions()))
select * from ts_dst order by a, b
insert into ts_dst values ((select count(*) from ts_p), (select count(*) from ts_p tablesample regions()))
select * from ts_dst order by a, b
