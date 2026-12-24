create table t(a int primary key, b int, c int, d int, key ib(b), key ibc(b,c), key ic(c), key big1(d), key big2(d,c), key inv(d,b) invisible, unique key u(d,a))
insert into t values(1,1,1,1),(2,2,2,2),(3,3,3,3)
create table cl(a varchar(10) primary key clustered, b int, key ib(b))
create table nc(a varchar(10) primary key nonclustered, b int, key ib(b))
explain format='plan_tree' select * from t use index(ib) where b=1
explain format='plan_tree' select * from t use index(ibc) where b=1
explain format='plan_tree' select * from t use index(i) where b=1
explain format='plan_tree' select * from t use index(big) where d=1
explain format='plan_tree' select * from t use index(big1) where d=1
explain format='plan_tree' select * from t force index(big2) where d>0
explain format='plan_tree' select * from t use index() where d=1
explain format='plan_tree' select * from t ignore index(ib,ibc) where b=1
explain format='plan_tree' select * from t ignore index(ib) where b=1
explain format='plan_tree' select * from t ignore index(i) where b=1
explain format='plan_tree' select * from t use index(ib) ignore index(ib) where b=1
explain format='plan_tree' select * from t use index(primary) where b=1
explain format='plan_tree' select * from t force index(primary) where b=1
explain format='plan_tree' select * from t ignore index(primary) where a=1
explain format='plan_tree' select * from t use index(inv) where d=1
explain format='plan_tree' select * from t use index(nosuch) where d=1
explain format='plan_tree' select * from t ignore index(nosuch) where d=1
explain format='plan_tree' select * from t use index for join(ib) where b=1
explain format='plan_tree' select * from t use index for order by(ib) where b=1
explain format='plan_tree' select * from t use index for group by(nosuch) where b=1
explain format='plan_tree' select * from t use index(ib), use index(ic) where b=1 and c=1
explain format='plan_tree' select * from t use index(ib) force index(ic) where b=1 and c=1
explain format='plan_tree' select * from t use index() use index(ic) where b=1 and c=1
explain format='plan_tree' select /*+ use_index(t, ib) */ * from t use index(ic) where b=1 and c=1
explain format='plan_tree' select /*+ use_index(t) */ * from t where b=1 and c=1
explain format='plan_tree' select /*+ ignore_index(t) */ * from t where b=1 and c=1
show warnings
-- expect-diff: open audit finding
explain format='plan_tree' select /*+ use_index(t, IB) */ * from t where b=1 and c=1
explain format='plan_tree' select /*+ use_index(t, i) */ * from t where b=1 and c=1
show warnings
explain format='plan_tree' select /*+ use_index(x, ib) */ * from t x where b=1 and c=1
explain format='plan_tree' select /*+ use_index(t, ib) */ * from t x where b=1 and c=1
show warnings
-- expect-diff: open audit finding
explain format='plan_tree' select /*+ use_index(test.x, ib) */ * from t x where b=1 and c=1
explain format='plan_tree' select * from cl use index(primary) where b=1
explain format='plan_tree' select * from cl use index(prim) where b=1
explain format='plan_tree' select * from cl ignore index(primary) where a='1'
explain format='plan_tree' select * from cl use index(primary) where a='1'
explain format='plan_tree' select * from nc use index(primary) where b=1
explain format='plan_tree' select * from nc use index(prim) where a='1'
explain format='plan_tree' select * from nc ignore index(primary) where a='1'
explain format='plan_tree' select * from nc force index(ib) where a='1'
explain format='plan_tree' select * from t use index(primary) where a=1
explain format='plan_tree' select * from t use index(ib) where a=1
explain format='plan_tree' select /*+ order_index(t, ib) */ a from t where b>0 order by b limit 1
explain format='plan_tree' select /*+ no_order_index(t, ib) */ a from t where b>0 order by b limit 1
explain format='plan_tree' select /*+ index_lookup_pushdown(t, ib) */ * from t where b=1
show warnings
explain format='plan_tree' select /*+ index_lookup_pushdown(t, ib) no_index_lookup_pushdown(t) */ * from t where b=1
show warnings
-- expect-diff: open audit finding
explain format='plan_tree' select /*+ index_lookup_pushdown(t, primary) */ * from t where a>1
-- expect-diff: open audit finding
show warnings
set tidb_opt_use_invisible_indexes=1
explain format='plan_tree' select * from t use index(inv) where d=1
set tidb_opt_use_invisible_indexes=0
set tidb_isolation_read_engines='tiflash'
explain format='plan_tree' select * from t use index(ib) where b=1
explain format='plan_tree' select /*+ use_index(t, ib) */ * from t where b=1
-- expect-diff: open audit finding
show warnings
explain format='plan_tree' select * from t use index() where b=1
set tidb_isolation_read_engines=default
delete from t use index(ib) where b=99
update t force index(nosuch) set b=1 where b=99
update t use index(i) set b=1 where b=99
select a from t group by d asc
select a from t group by d desc
