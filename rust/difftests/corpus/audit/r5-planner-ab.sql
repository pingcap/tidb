create table t(id int primary key,a int,b int)
create table u(id int primary key,a int,c int)
insert into t values(1,1,10),(2,1,20),(3,2,30),(4,2,5),(5,null,7),(6,3,null)
insert into u values(1,1,3),(2,2,1),(3,3,2),(4,1,9),(5,null,4)
-- expect-diff: open audit finding
select a,(select min(u.c) from u where u.id=min(t.id)) x,(select min(u.c) from u where u.id=min(t.id))+1 y from t group by a having x order by y,a
select a,(select min(u.c) from u where u.id=min(t.id)) x from t group by a having x
select a,(select min(u.c) from u where u.id=min(t.id)) x from t group by a having x>1
-- expect-diff: open audit finding
select a,(select min(u.c) from u where u.id=min(t.id)) x,(select min(u.c) from u where u.id=min(t.id)) y from t group by a
-- expect-diff: open audit finding
select a,(select min(u.c) from u where u.id=min(t.id)) x,(select min(u.c) from u where u.id=min(t.id)) y from t group by a having x
-- expect-diff: open audit finding
select a,(select min(u.c) from u where u.id=min(t.id)) x,(select max(u.c) from u where u.id=min(t.id)) y from t group by a having x
-- expect-diff: open audit finding
select a,(select min(u.c) from u where u.id=min(t.id)) x,(select max(u.c) from u where u.id=min(t.id)) y from t group by a having x order by y
-- expect-diff: open audit finding
select a,(select min(u.c) from u where u.id=min(t.id)) x,(select max(u.c) from u where u.id=min(t.id)) y from t group by a order by y,x
select a,(select min(u.c) from u where u.id=m) x,(select max(u.c) from u where u.id=m) y from (select a,min(id) m from t group by a) z having x order by y
select a,(select min(u.c) from u where u.id=m) x,(select max(u.c) from u where u.id=m) y from (select a,min(id) m from t group by a) z where (select min(u.c) from u where u.id=m)>0
select id,(select min(u.c) from u where u.a=t.a) x,(select max(u.c) from u where u.a=t.a) y from t having x order by y,id
select id,(select min(u.c) from u where u.a=t.a) x from t where (select min(u.c) from u where u.a=t.a)>0
