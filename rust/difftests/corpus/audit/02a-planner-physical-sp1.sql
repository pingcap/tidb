create table s3(a int, b int, c int, d varchar(10), key ia(a), key ib(b)) partition by hash(b) partitions 2
insert into s3 values (1,1,1,'Aa'),(2,2,2,'b'),(3,3,3,'Ac')
set tidb_partition_prune_mode='static'
-- expect-diff: open audit finding
explain format='brief' select /*+ use_index(x, ia) */ x.a from s3 x where x.d like 'A%'
show warnings
explain format='brief' select x.a from s3 x use index(ia) where x.d like 'A%'
explain format='brief' select x.a from s3 partition(p0) x use index(ia) where x.d like 'A%'
explain format='brief' select x.a from s3 x ignore index(ia) where x.a=1
analyze table s3 all columns
-- expect-diff: open audit finding
show warnings
