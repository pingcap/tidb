create table t(id int primary key,a int,b int)
create table u(id int primary key,a int,c int)
insert into t values(1,1,10),(2,1,20),(3,2,30),(4,2,5),(5,null,7),(6,3,null)
insert into u values(1,1,3),(2,2,1),(3,3,2),(4,1,9),(5,null,4)
select a,(select min(u.c) from u where u.a=min(t.id)) x,(select max(u.c) from u where u.a=min(t.id)) y from t group by a
select a,(select count(u.c) from u where u.a=min(t.id)) x,(select count(u.a) from u where u.a=min(t.id)) y from t group by a
select a,(select u.c from u where u.id=min(t.id)) x,(select u.a from u where u.id=min(t.id)) y from t group by a
select a,(select u.c from u where u.id=min(t.id)) x,(select u.a from u where u.id=max(t.id)) y from t group by a
-- expect-diff: open audit finding
select a,(select min(u.c) from u where u.id=min(t.id)) x,(select min(u.a) from u where u.id=max(t.id)) y from t group by a
select a,exists(select 1 from u where u.id=min(t.id)) x,exists(select 1 from u where u.id=min(t.id)+1) y from t group by a
select a,min(id),(select u.c from u where u.id=min(t.id)) x,(select u.a from u where u.id=min(t.id)) y from t group by a
select (select u.c from u where u.id=min(t.id)) x,(select u.a from u where u.id=min(t.id)) y from t
select (select u.c from u where u.id>min(t.id) limit 1) x,(select u.a from u where u.id>min(t.id) limit 1) y from t
-- expect-diff: open audit finding
select a,(select /*+ no_decorrelate() */ u.c from u where u.id=min(t.id)) x,(select /*+ no_decorrelate() */ u.a from u where u.id=min(t.id)) y from t group by a
select a,(select u.c from u where u.id=min(t.id)) x from t group by a having (select u.a from u where u.id=min(t.id))>0
select a,(select u.c from u where u.id=min(t.id)) x from t group by a having min(t.id)>1
select a,(select u.c from u where u.id=min(t.id)) x from t group by a having (select count(*) from u where u.a=min(t.id))>0
select a from t group by a having (select u.c from u where u.id=min(t.id))>0 and (select u.a from u where u.id=min(t.id))>0
select a from t group by a having (select u.c from u where u.id=min(t.id))>(select u.a from u where u.id=min(t.id))
