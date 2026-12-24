create table t(id int primary key, a int, b int, c varchar(10))
create table s(id int primary key, a int, b int)
create table u(a int not null, b int, unique key(a))
insert into t values (1,1,2,'x'),(2,1,3,'y'),(3,2,4,'z')
insert into s values (1,1,5),(2,2,6),(3,2,7)
insert into u values (1,10),(2,20)
select a from t group by 18446744073709551616
select id, (select (select sum(s.b+t.a) from u) from s where s.id=1) x from t order by id
select id, (select (select count(s.b+t.a) from u) from s where s.id<9) x from t order by id
select id, (select (select count(s.b) from u) from s where s.id<9) x from t order by id
select id, (select (select sum(s.b+t.a+u.a) from u) from s where s.id=1) x from t order by id
select id, (select (select max(s.b+t.a) from u where u.a=99) from s) x from t order by id
select id from t where exists (select 1 from s where s.a = (select count(s.b+t.a) from u)) order by id
select id, (select s.id from s having s.id = (select count(s.b*t.a) from u)) x from t order by id
-- expect-diff: open audit finding
select (select max(t.b) from s having count(*) > 1) x from t
-- expect-diff: open audit finding
select (select max(t.b) from s having max(s.b) > 6) x from t
-- expect-diff: open audit finding
select (select max(t.b) from s order by max(s.b)) x from t
-- expect-diff: open audit finding
select (select max(t.b) + max(s.b) from s) x from t
select (select max(t.b) from s having max(t.b) > 6) x from t
-- expect-diff: open audit finding
select a, (select max(t.b) from s having sum(s.a) > 1 limit 1) x from t group by a order by a
