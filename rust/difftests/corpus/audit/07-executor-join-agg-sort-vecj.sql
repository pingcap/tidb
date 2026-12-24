create table t(k int,g int,v vector(2),j json)
insert into t values(1,1,'[1,2]','1'),(2,1,'[3,4]','2'),(3,2,null,null)
select a.k,b.v from t a join t b on a.k=b.k
-- expect-diff: open audit finding
select a.v,b.v from t a left join t b on a.k=b.k and b.g=1
-- expect-diff: open audit finding
select a.k from t a join t b on a.k=b.k+1 and a.v<>b.v
-- expect-diff: open audit finding
select a.k from t a join t b on a.k=b.k and vec_l2_distance(a.v,b.v)<1
-- expect-diff: open audit finding
select a.k from t a join t b on a.k=b.k and (a.v<=>b.v or a.k>5)
-- expect-diff: open audit finding
select a.k from t a left join t b on a.k=b.k and a.v=b.v
-- expect-diff: open audit finding
select a.k from t a where a.k in (select k from t b where a.v=b.v)
select a.k from t a where exists (select 1 from t b where a.k=b.k and a.v<=>b.v)
select a.k from t a join t b on a.k=b.k and a.j=b.j
-- expect-diff: open audit finding
select a.k from t a join t b on a.k=b.k where a.v=b.v
-- expect-diff: open audit finding
select any_value(j) is null from t group by g
-- expect-diff: open audit finding
select any_value(k)+1 from t group by g
select any_value(k) from t group by g
select any_value(k+1) from t group by g%2
select any_value(k) from t group by g%2
-- expect-diff: open audit finding
select any_value(k)+1 from t group by g%2
-- expect-diff: open audit finding
select any_value(k)+any_value(g) from t group by g%2
-- expect-diff: open audit finding
select g%2, concat(any_value(k),'x') from t group by g%2
select any_value(k)+k from t group by g
select g from t group by g having any_value(k)>0
-- expect-diff: open audit finding
select g from t group by g order by any_value(k)+1
