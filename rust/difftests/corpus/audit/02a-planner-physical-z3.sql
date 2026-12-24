create table z1(id int primary key, a int, b int, c int, f int, key ic(c))
insert into z1 values (1,1,1,1,1),(2,2,2,2,2),(3,2,3,3,9),(4,null,4,null,4)
-- expect-diff: open audit finding
explain format='brief' select x.b from z1 x where not exists (select /*+ no_decorrelate() */ 1 from z1 y where y.c < NULL and x.c = y.c)
-- expect-diff: open audit finding
explain format='brief' select x.b from z1 x where not exists (select /*+ no_decorrelate() */ 1 from z1 y where y.c = NULL and x.c = y.c)
-- expect-diff: open audit finding
explain format='brief' select x.b,(select 1 from z1 y where y.c = NULL and x.c > y.c limit 1) from z1 x
explain format='brief' select x.b from z1 x where not exists (select /*+ no_decorrelate() */ 1 from z1 y where NULL and x.c = y.c)
explain format='brief' select x.b from z1 x where not exists (select /*+ no_decorrelate() */ 1 from z1 y where false and x.c = y.c)
explain format='brief' select count(*) from z1 y where y.c < NULL
explain format='brief' select 1 from z1 y where y.c < NULL
explain format='brief' select 1 from z1 x join z1 y on y.c < NULL
explain format='brief' select x.b from z1 x where exists (select 1 from z1 y where y.c < NULL)
