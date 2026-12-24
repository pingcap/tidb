create table t1(id int primary key, a int, b int, s varchar(10), key ia(a), unique key us(s), unique key uab(a,b))
insert into t1 values(1,1,1,'a'),(2,2,2,'b'),(3,3,3,'c')
select /*+ order_index(t1,us) */ * from t1 where s='a'
select /*+ order_index(t1,us) */ * from t1 where s in ('a','b')
select /*+ order_index(t1,us) */ * from t1 where s in ('a','b') order by s
select /*+ order_index(t1,us) */ * from t1 where s>'a'
select /*+ order_index(t1,ia) */ * from t1 where a=1
select /*+ order_index(t1,ia) */ * from t1 where a=1 order by a
select /*+ order_index(t1,uab) */ * from t1 where a=1 and b=1
select /*+ order_index(t1,uab) */ * from t1 where a=1
select /*+ order_index(t1,primary) */ * from t1 where id=1
select /*+ order_index(t1,primary) */ * from t1 where id in (1,2)
select /*+ order_index(t1,primary) */ * from t1 where id>1
-- expect-diff: open audit finding
select /*+ order_index(t1,us) */ * from t1 where s in ('a','b') and a=1
-- expect-diff: open audit finding
select /*+ order_index(t1,us) */ count(*) from t1 where s in ('a','b') and a=1
select /*+ no_order_index(t1,us) */ * from t1 where s in ('a','b') order by s
select /*+ no_order_index(t1,us) */ * from t1 where s in ('a','b')
-- expect-diff: open audit finding
select /*+ order_index(t1,us) */ s from t1 where s='' and b>1
select * from t1 use index for order by (us) where s in ('a','b')
-- expect-diff: open audit finding
explain format='brief' select /*+ order_index(t1,us) */ * from t1 where s in ('a','b') and a=1
-- expect-diff: open audit finding
explain format='brief' select /*+ order_index(t1,us) */ * from t1 where s='a' and a=1
-- expect-diff: open audit finding
explain format='brief' select /*+ order_index(t1,uab) */ * from t1 where a=1 and b=1 and s='a'
-- expect-diff: open audit finding
show warnings
