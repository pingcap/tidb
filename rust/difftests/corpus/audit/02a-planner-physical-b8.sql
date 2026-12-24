drop table if exists o1, o2
create table o1 (id int primary key, a int, b int, c int, unique key uc(c), key ia(a))
insert into o1 values (1,1,1,1),(2,2,2,2),(3,3,3,3)
-- expect-diff: open audit finding
select /*+ order_index(o1, uc) */ * from o1 where c=2 and a=2
select /*+ order_index(o1, uc) */ * from o1 where c=2 or c=3
-- expect-diff: open audit finding
select /*+ order_index(o1, uc) */ * from o1 where c in (2,3) and b>0
-- expect-diff: open audit finding
select /*+ order_index(o1, uc) */ count(*) from o1 where c=2 and a=2
-- expect-diff: open audit finding
select /*+ order_index(o1, uc) */ a, row_number() over (partition by a order by b) from o1 where c=2 and a=2
-- expect-diff: open audit finding
select /*+ order_index(o1, uc) */ a, lag(a) over (partition by a order by b) from o1 where c=2
-- expect-diff: open audit finding
select /*+ order_index(o1, uc) */ a from o1 where c=2 order by b
select /*+ order_index(o1, uc) */ a from o1 where c=2 group by a
select /*+ order_index(o1, uc) */ distinct a from o1 where c=2
-- expect-diff: open audit finding
select /*+ order_index(o1, uc) */ o1.a from o1 join o1 y on o1.a=y.a where o1.c=2
-- expect-diff: open audit finding
update /*+ order_index(o1, uc) */ o1 set a=5 where c=2 and b=2
-- expect-diff: open audit finding
delete /*+ order_index(o1, uc) */ from o1 where c=3 and b=3
-- expect-diff: open audit finding
select * from o1
-- expect-diff: open audit finding
select /*+ order_index(o1, uc) */ * from o1 where c=2 and a=5 for update
-- expect-diff: open audit finding
select * from o1 force index for order by (uc) where c=2 and a=5
select /*+ order_index(o1, ia) */ * from o1 where a=1
select /*+ order_index(o1, ia) */ a,b,sum(c) from o1 where a>0 group by a,b
-- expect-diff: open audit finding
select /*+ no_order_index(o1, uc) */ * from o1 where c=2 order by c
select /*+ no_order_index(o1, uc) */ max(c) from o1 where c=2
-- expect-diff: open audit finding
explain format='brief' select /*+ order_index(o1, uc) */ * from o1 where c=2 and a=5
-- expect-diff: open audit finding
show warnings
