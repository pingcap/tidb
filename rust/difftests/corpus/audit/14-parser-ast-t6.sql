create table t(a int, b int, primary key(a))
insert into t values (1,1),(2,2),(3,3),(4,4)
create table u(a int, b int)
insert into u values (1,1),(2,2),(3,3),(4,4)
-- expect-diff: open audit finding
select 1, * from t
-- expect-diff: open audit finding
select a, * from t
-- expect-diff: open audit finding
select *, * from t
-- expect-diff: open audit finding
select t.*, * from t
-- expect-diff: open audit finding
delete x from t as x where x.a=3
-- expect-diff: open audit finding
delete x from t as x where x.a=30
-- expect-diff: open audit finding
delete x from t as x where x.a in (30,31)
-- expect-diff: open audit finding
delete t from t where a=30
delete t from t where 1=0
delete x from u as x where x.a=3
delete t from t join u on t.a=u.a where 1=0
delete t from t join u on t.a=u.a where t.a=30
delete t, u from t join u on t.a=u.a where t.a is null
update t join u on t.a=u.a set t.b=3 where 1=0
delete t from t where null
-- expect-diff: open audit finding
select * from t
select * from u
-- expect-diff: open audit finding
insert into u () select 10,1
-- expect-diff: open audit finding
insert into u() values (10,1)
insert into u() values (),()
insert into u() select 1 from t where 1=0
select * from u where a in ((select 1),(select 2))
