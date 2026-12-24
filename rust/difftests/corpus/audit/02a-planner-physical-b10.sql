drop table if exists l1, l2
create table l1 (a int, b decimal(10,2), c int, d int, key ib(b))
create table l2 (a int, b int, c int, d int, key ib(b)) partition by hash(b) partitions 4
insert into l1 values (1,1,1,1),(2,2,2,2),(3,3,3,3)
insert into l2 values (1,1,1,1),(2,2,2,2),(3,3,3,3)
analyze table l1 all columns
analyze table l2 all columns
explain format='brief' select /*+ leading(y,x) */ x.c,y.b from l1 x join l2 y on x.b = y.b
show warnings
set tidb_partition_prune_mode='static'
-- expect-diff: open audit finding
explain format='brief' select /*+ leading(y,x) */ x.c,y.b from l1 x join l2 y on x.b = y.b
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
explain format='brief' select /*+ leading(x,y) */ x.c,y.b from l1 x join l2 y on x.b = y.b
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
explain format='brief' select /*+ leading(x,y) */ x.c,y.b from l1 x join l2 y on x.a = y.a
show warnings
-- expect-diff: open audit finding
explain format='brief' select /*+ leading(x,y,z) */ x.c,y.b from l1 x join l2 y on x.b = y.b join l2 z on y.b=z.b
show warnings
-- expect-diff: open audit finding
explain format='brief' select /*+ leading(z,y,x) */ x.c,y.b from l1 x join l2 y on x.b = y.b join l2 z on y.b=z.b
show warnings
-- expect-diff: open audit finding
explain format='brief' select /*+ leading(z,y) */ x.c,y.b from l1 x join l2 y on x.b = y.b join l1 z on y.b=z.b
show warnings
-- expect-diff: open audit finding
explain format='brief' select x.c,y.b from l1 x join l2 y on x.b = y.b and y.d=1
-- expect-diff: open audit finding
explain format='brief' select x.c,y.b from l1 x join l2 y on x.b = y.b and y.d=1
