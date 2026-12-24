create table t(a int primary key, b int)
create table u(a int primary key, b int)
insert into t values(1,1)
insert into u values(1,1)
select t.a from t x, u where x.a=u.a for update of t
select x.a from t x, u where x.a=u.a for update of t
show warnings
select x.a from t x, u where x.a=u.a for update of x
show warnings
select x.a from t x, u where x.a=u.a for update of x,t
show warnings
select x.a from t x, t y where x.a=y.a for update of t
show warnings
select x.a from t x, t where x.a=t.a for update of t
show warnings
select x.a from t x, u where x.a=u.a for update of nosuch
select x.a from t x, u where x.a=u.a for update of nodb.x
select x.a from t x, u where x.a=u.a for update of X
show warnings
select x.a from t x, u where x.a=u.a for update of x, x
show warnings
-- expect-diff: open audit finding
select x.a from t x, u where x.a=u.a for share of t
-- expect-diff: open audit finding
show warnings
select * from (select * from t) d for update of d
select * from (select * from t) d for update of t
with c as (select * from t) select * from c for update of c
with c as (select * from t) select * from c d for update of c
show warnings
select 1 for update of t
select 1 from dual for update
select * from t where a in (select a from u for update of t)
select * from t where a in (select a from u for update of u)
(select a from t for update of t) union (select a from u for update of u)
select a from t union select a from u for update
select * from t join u using(a) for update of u
select count(*) from t for update of t
select t.a from t left join u on t.a=u.a for update of u
select a from t for update of t nowait
select a from t for update of t skip locked
select a from t for update of t wait 1
select a from t for update skip locked
select a from t lock in share mode
-- expect-diff: open audit finding
select a from t for share of t
-- expect-diff: open audit finding
select a from t for share skip locked
select a from t for share nowait
create view v as select * from t
select * from v for update of v
select * from v for update of t
select * from v x for update of v
show warnings
-- expect-diff: open audit finding
explain format='plan_tree' select x.a from t x, u where x.a=u.a for update of x
