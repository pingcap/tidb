create table t(a int primary key, b int)
create table u(a int primary key, b int)
create table w(a int primary key, b int)
insert into t values(1,1)
insert into u values(1,1)
insert into w values(1,1)
create view v as select * from t
select * from t join u using(a) for update of u
select * from t join u using(a) for update of t
select * from t natural join u for update of u
select * from t join u on t.a=u.a for update of u
select * from t x join u y using(a) for update of y
select * from t x join u y using(a) for update of x
select * from t left join u using(a) for update of u
select * from t right join u using(a) for update of t
select * from t join (u join w using(a)) using(a) for update of w
select * from t join (u join w on u.a=w.a) on t.a=u.a for update of w
select t.b from t join u using(a) for update of u
select t.b from t join u using(a) for update
select 1 from t join u using(a) for update of u
select t.a+1 from t join u using(a) where u.b=1 for update of u, t
select * from v for update
select * from t, v for update of v
select * from t, v for update of t
select x.a from (select a from t) x join u using(a) for update of u
with c as (select 1 a) select * from c join u using(a) for update of u
with c as (select 1 a) select * from c join u on c.a=u.a for update of c
with c as (select 1 a) select * from c join u on c.a=u.a for update of c,u
select sum(t.b) from t join u using(a) for update of u
select distinct t.b from t join u using(a) for update of u
select t.b from t join u using(a) order by u.b limit 1 for update of u
select t.b from t where exists(select 1 from u join w using(a) where u.a=t.a for update of w) for update of t
