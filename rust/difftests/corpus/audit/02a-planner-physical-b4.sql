create table t(a int, b int, c int, d int, key la(a), key gb(b) global, key gc(c) global, unique key ud(d) global) partition by hash(a) partitions 4
insert into t values (1,1,1,1),(2,1,1,2),(3,1,1,3),(4,1,1,4),(5,2,1,5),(6,1,2,6),(7,1,1,7),(8,1,1,8)
analyze table t
select /*+ use_index_merge(t, gb, gc) */ * from t partition(p1) where b=1 and c=1
select /*+ use_index_merge(t, gb, gc) */ count(*) from t partition(p1) where b=1 and c=1
select /*+ use_index_merge(t, gb, gc) */ * from t partition(p1) where b=1 or c=2
select /*+ use_index_merge(t, gb, gc) */ * from t where (b=1 or c=2) and a in (1,5)
select /*+ use_index_merge(t, gb, gc, la) */ * from t where b=1 and c=1 and a=5
select /*+ use_index_merge(t, la, gc) */ * from t where a=5 and c=1
select /*+ use_index_merge(t, la, gc) */ * from t where a=5 or c=2
select /*+ use_index_merge(t, la, gc) */ * from t where a=5 or c=2 order by d limit 1
select /*+ use_index_merge(t, gb, gc) */ * from t partition(p1,p2) where b=1 and c=1 limit 2
select /*+ use_index(t, gb) */ * from t partition(p1) where b=1
select /*+ use_index(t, gb) */ b from t partition(p1) where b=1
select /*+ use_index(t, gb) */ count(*) from t partition(p1) where b=1
select /*+ use_index(t, gb) */ count(*) from t where b=1 and a=1
select /*+ use_index(t, ud) */ * from t partition(p1) where d=2
select /*+ use_index(t, ud) */ * from t partition(p1) where d in (1,2,5)
select /*+ use_index(t, ud) */ d from t partition(p1) where d in (1,2,5)
begin
insert into t values (9,1,1,9),(10,1,1,10)
delete from t where d=1
select /*+ use_index_merge(t, gb, gc) */ * from t partition(p1) where b=1 and c=1
select /*+ use_index_merge(t, gb, gc) */ * from t partition(p1) where b=1 or c=2
select /*+ use_index(t, gb) */ * from t partition(p1) where b=1
select /*+ use_index(t, ud) */ * from t partition(p1) where d in (1,2,5,9)
rollback
set tidb_partition_prune_mode='static'
select /*+ use_index_merge(t, gb, gc) */ * from t partition(p1) where b=1 and c=1
select /*+ use_index_merge(t, gb, gc) */ * from t partition(p1) where b=1 or c=2
select /*+ use_index(t, gb) */ * from t partition(p1) where b=1
select /*+ use_index(t, gb) */ count(*) from t where b=1 and a=1
select /*+ use_index(t, ud) */ * from t partition(p1) where d in (1,2,5,9)
select /*+ use_index_merge(t, gb, gc) */ * from t where b=1 or c=2
select /*+ use_index(t, gb) */ * from t where b=1
set tidb_partition_prune_mode='dynamic'
create table n(id int primary key, a int, b int, c int, e int, v int as (b+1) virtual, key a(a), key b(b), key ab(a,b))
insert into n(id,a,b,c,e) values (1,1,1,1,1),(2,1,2,2,2),(3,2,1,3,3),(4,2,2,4,4),(5,3,3,5,5),(6,1,3,6,6)
analyze table n
explain format='brief' select /*+ use_index_merge(n,a,b) limit_to_cop() */ * from n where (a=1 or b=3) and v>2 limit 2
select /*+ use_index_merge(n,a,b) limit_to_cop() */ count(*) from (select * from n where (a=1 or b=3) and v>2 limit 3) x
-- expect-diff: open audit finding
explain format='brief' select /*+ use_index_merge(n,a,b) agg_to_cop() */ sum(c) from n where (a=1 or b=3) and v>2
select /*+ use_index_merge(n,a,b) agg_to_cop() */ sum(c) from n where (a=1 or b=3) and v>2
select /*+ use_index_merge(n,a,b) agg_to_cop() */ sum(c) from n where a=1 and b=3 and v>2
explain format='brief' select /*+ use_index_merge(n,a,b) limit_to_cop() */ * from n where (a=1 or b=3) and v>2 order by c limit 2
select /*+ use_index_merge(n,a,b) limit_to_cop() */ * from n where (a=1 or b=3) and v>2 order by c limit 2
select /*+ use_index_merge(n,a,b) limit_to_cop() */ * from n where (a=1 or b=3) and v>2 order by c limit 1,2
select /*+ use_index_merge(n,a,b) */ * from n where (a=1 or b=3) order by b limit 2
select /*+ use_index_merge(n,a,b) */ * from n where (a=1 or b=3) order by b, id limit 2
select /*+ use_index_merge(n,a,b) */ * from n where (a=1 or b=3) order by id desc limit 2
explain format='brief' select /*+ use_index_merge(n,a,b) */ * from n where (a=1 or b=3) order by id desc limit 2
explain format='brief' select /*+ use_index_merge(n,ab,b) */ * from n where (a in (1,2) or b=3) order by b limit 2
select /*+ use_index_merge(n,ab,b) */ * from n where (a in (1,2) or b=3) order by b,id limit 2
select /*+ use_index_merge(n,ab,b) */ b from n where (a in (1,2) or b=3) order by b limit 4
