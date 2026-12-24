create table f1(a int, b int, c int, d int)
create table f2(a int, b int, c int, d int)
create table f3(a int primary key, b int, c int, d int)
insert into f1 values (1,1,1,1),(1,1,2,2),(2,2,1,1),(2,2,3,3),(null,null,1,1)
insert into f2 values (1,1,1,1),(1,2,2,2),(2,2,1,1)
insert into f3 values (1,1,1,1),(2,2,2,2)
alter table f1 set hypo tiflash replica 1
alter table f2 set hypo tiflash replica 1
alter table f3 set hypo tiflash replica 1
set tidb_allow_mpp=1, tidb_enforce_mpp=1, tidb_broadcast_join_threshold_size=0, tidb_broadcast_join_threshold_count=0
-- expect-diff: open audit finding
explain format='brief' select t.a,t.b,count(*) from (select x.a,y.b,x.c from f1 x join f2 y on x.a=y.a) t group by t.a,t.b
-- expect-diff: open audit finding
explain format='brief' select x.b,count(*) from f1 x join f2 y on x.a=y.a where x.b=x.a group by x.b
-- expect-diff: open audit finding
explain format='brief' select x.a,y.c,count(*) from f1 x join f2 y on x.a=y.a group by x.a,y.c
explain format='brief' select y.a,count(*) from f1 x join f2 y on x.a=y.a group by y.a
-- expect-diff: open audit finding
explain format='brief' select x.a,x.b,y.d,row_number() over (partition by x.a,x.b order by y.d) from f1 x join f2 y on x.a=y.a
explain format='brief' select t.a,z.b from (select a,count(*) c from f1 group by a) t join f3 z on t.a=z.a
explain format='brief' select x.c,sum(y.d) from f1 x join f2 y on x.a=y.a and x.b=y.b join f3 z on x.a=z.a group by x.c
explain format='brief' select t.a,t.b,max(t.k) from (select a,b,count(*) k from f1 group by a,b) t group by t.b,t.a
explain format='brief' select t.a,t.b,max(t.k) from (select a,b,c,count(*) k from f1 group by a,b,c) t group by t.b,t.a
-- expect-diff: open audit finding
explain format='brief' select x.a from f1 x left join f2 y on x.a=y.a join f3 z on y.a=z.a group by x.a,z.a,x.b
