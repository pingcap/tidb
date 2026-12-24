create table t(a int primary key, b int, c varchar(20), key b(b))
insert into t values(1,1,'a'),(2,2,'b'),(3,3,'c')
create index hx type hypo on t(c)
explain format='brief' select a from t where c='a'
explain format='brief' select /*+ use_index(t,hx) */ * from t where c='a'
explain format='brief' select /*+ hypo_index(t, x, c) */ a from t where c='a'
-- expect-diff: open audit finding
explain format='brief' select /*+ hypo_index(t, x, c), use_index(t,x) */ a from t where c='a'
-- expect-diff: open audit finding
explain format='brief' select /*+ hypo_index(t, x, c), use_index(t,x) */ a from t where c='a'
-- expect-diff: open audit finding
show warnings
explain format='brief' select /*+ hypo_index(t, x, nosuch) */ a from t where c='a'
show warnings
explain format='brief' select /*+ hypo_index(t1, x, c) */ a from t t1 where c='a'
explain format='brief' select /*+ hypo_index(test.t, x, c,b) */ a from t where c='a'
explain format='brief' select /*+ hypo_index(t, x) */ a from t where c='a'
show warnings
select /*+ hypo_index(t, x, c) */ a from t where c='a'
-- expect-diff: open audit finding
show warnings
