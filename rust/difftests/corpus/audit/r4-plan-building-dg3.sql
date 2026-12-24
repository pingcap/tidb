create table p(id int primary key,a int) partition by hash(id) partitions 3
create table t(id int primary key, a int, b int, c varchar(10), key ia(a), key iab(a,b))
explain select * from p where id=3
-- expect-diff: open audit finding
explain select t1.a from t t1 left join t t2 on t1.a=t2.b and t1.c>'b'
explain select * from p where a>1
explain with x as (select a from t where b>1) select * from x x1, x x2 where x1.a=x2.a
