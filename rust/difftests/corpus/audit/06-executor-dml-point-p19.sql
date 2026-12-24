create table t(a int, b int, c int, key iab(a,b), key ib(b))
insert into t values(1,null,1),(1,3,2),(1,1,3),(2,null,4),(2,5,5),(null,7,6),(null,null,7)
-- expect-diff: open audit finding
explain format='brief' select a,b from t where a=1 order by b is null, b limit 2
-- expect-diff: open audit finding
explain format='brief' select /*+ order_index(t,ib) */ b from t order by b is null, b limit 2
select a,b from t where a=1 order by b is null, b limit 2
select b from t order by b is null,b limit 4,1
select b from t order by b is null,b limit 2,1
select b from t order by b is null desc,b desc limit 0,1
select b from t use index(ib) order by b is null desc, b desc limit 3,1
select (select b from t t2 where t2.a=t1.a order by b is null,b limit 1) x,c from t t1
