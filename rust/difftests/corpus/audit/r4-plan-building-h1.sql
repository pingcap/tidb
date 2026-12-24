create table t1(a int primary key,b int,c int,index ib(b))
create table t2(a int primary key,b int,c int,index ib(b))
create table p(a int,b int,c int,index ib(b)) partition by hash(a) partitions 3
create table pk(a int primary key,b int,c int,index ib(b)) partition by range(a) (partition p0 values less than(10),partition p1 values less than(20))
-- expect-diff: open audit finding
explain format='hint' with x as (select b,count(*) c from t1 group by b), y as (select x1.b,x2.c from x x1 join x x2 on x1.b=x2.b) select * from y y1 join y y2 on y1.b=y2.b
-- expect-diff: open audit finding
explain format='hint' with recursive x as (select 1 n union all select n+1 from x where n<4), y as (select * from x x1 join t1 on x1.n=t1.a) select * from y y1 join y y2 on y1.b=y2.b
explain format='hint' select * from p where b=1
-- expect-diff: open audit finding
explain format='hint' select * from p
set tidb_partition_prune_mode='static'
explain format='hint' select * from p where b=1
-- expect-diff: open audit finding
explain format='hint' select * from p where a=1
-- expect-diff: open audit finding
explain format='hint' select * from pk where b>1 and b<5 order by b
explain format='hint' select * from pk where a in (1,11)
-- expect-diff: open audit finding
explain format='hint' select * from p join t1 on p.a=t1.b
set tidb_partition_prune_mode='dynamic'
-- expect-diff: open audit finding
explain format='hint' select * from pk where b>1 and b<5 order by b
-- expect-diff: open audit finding
explain format='hint' select /*+ use_index_merge(t1) */ * from t1 where a=1 or b=2
-- expect-diff: open audit finding
explain format='hint' select * from t1 where a in (select b from t2 where t2.c=t1.c)
-- expect-diff: open audit finding
explain format='hint' select * from t1 where exists (select /*+ no_decorrelate() */ 1 from t2 where t2.c=t1.c)
-- expect-diff: open audit finding
explain format='hint' update t1 join t2 on t1.a=t2.b set t1.c=1
-- expect-diff: open audit finding
explain format='hint' delete t1 from t1 join t2 on t1.a=t2.b
explain format='hint' insert into t1 select * from t2 where b=1
-- expect-diff: open audit finding
explain format='hint' replace into t1 select t2.* from t2 join p on t2.a=p.b
-- expect-diff: open audit finding
explain format='hint' select * from t1 join t2 using(a) join p using(a) join pk using(a)
-- expect-diff: open audit finding
explain format='hint' select * from (select * from t1 limit 5) x join (select b,sum(c) from t2 group by b) y on x.b=y.b left join p on p.a=y.b
-- expect-diff: open audit finding
explain format='hint' select /*+ merge_join(t1) */ * from t1 join t2 on t1.a=t2.a where t1.b in (select b from p)
-- expect-diff: open audit finding
explain format='hint' select /*+ inl_merge_join(t2) */ * from t1 join t2 on t1.b=t2.a
-- expect-diff: open audit finding
explain format='hint' select /*+ inl_hash_join(t2) */ * from t1 join t2 on t1.b=t2.a
-- expect-diff: open audit finding
explain format='hint' select * from t1 union select * from t2 union all select * from p order by 1 limit 3
explain format='hint' select * from t1 where a=1
explain format='hint' select t1.a,(select max(b) from t2 where t2.a>t1.a) from t1 limit 2
-- expect-diff: open audit finding
explain format='hint' (select * from t1 where b=1) intersect (select * from t2)
create view v as select t1.a,t2.b from t1 join t2 on t1.a=t2.b
-- expect-diff: open audit finding
explain format='hint' select * from v join t1 on v.a=t1.b
-- expect-diff: open audit finding
explain format='hint' select * from t1 a join t1 b on a.a=b.b join t2 on t2.b=b.c where a.c>1
explain format='hint' select sum(x.a) over (partition by x.b) from t1 x
