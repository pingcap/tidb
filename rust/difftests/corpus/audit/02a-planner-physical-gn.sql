create table g1(a int, b int, c int, primary key(a,b) clustered, key ic(c))
create table g2(a int primary key, c int, d int)
insert into g1 values (1,1,1),(1,2,1),(1,3,1),(2,1,1),(2,2,1),(2,3,2),(3,1,2),(3,2,3)
insert into g2 values (1,1,1),(2,2,2),(3,3,3),(4,4,4)
analyze table g1 all columns
analyze table g2 all columns
-- expect-diff: open audit finding
explain format='brief' select x.a,x.b from g1 x where x.c=1 and (select min(y.d) from g2 y where x.a=y.c) > 1
-- expect-diff: open audit finding
explain format='brief' select x.a,x.b from g1 x where (select min(y.d) from g2 y where x.a=y.c) > 1
-- expect-diff: open audit finding
explain format='brief' select x.a,x.b,min(y.d) from g1 x left join g2 y on x.a=y.c group by x.a,x.b
-- expect-diff: open audit finding
explain format='brief' select x.a,x.b,min(y.d) from g1 x left join g2 y on x.a=y.c where x.c=1 group by x.a,x.b
explain format='brief' select x.a,x.b,count(*) from g1 x where x.c=1 group by x.a,x.b with rollup
