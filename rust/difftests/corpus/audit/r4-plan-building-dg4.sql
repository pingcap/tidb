create table p(id int primary key,a int) partition by hash(id) partitions 3
create table t(id int primary key, a int, b int, c varchar(10), key ia(a), key iab(a,b))
explain select /*+ inl_join(t2) */ * from t t1 left join t t2 on t1.a=t2.a and t1.c='x' and t2.c='y' and t1.b+t2.b>3
explain select /*+ merge_join(t2) */ * from t t1 right join t t2 on t1.id=t2.id and t2.c='x' and t2.b=0.5
-- expect-diff: open audit finding
explain select * from t t1 left join t t2 on t1.a=t2.a and t1.c in ('x','y') and t1.c<>_binary 'z'
-- expect-diff: open audit finding
explain select * from t t1 where t1.a not in (select t2.a from t t2 where t1.c='q' and t2.b>1)
explain select * from t where c='x'
