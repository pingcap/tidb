create table t(a int, b int)
insert into t values(3,1),(1,2),(2,3)
create view v20 as (select a from t) order by a limit 1
(select a from t order by a desc limit 2) order by a limit 1
(select a from t order by a desc limit 2) limit 1
(select a from t limit 2) order by a desc
((select a from t order by a desc limit 2)) order by a limit 1
create view w1 as (select a from t order by a desc limit 2) order by a limit 1
-- expect-diff: open audit finding
show create view w1
select * from w1
(select a from t) for update
select * from ((select a from t order by a desc limit 2) order by a limit 1) x
select 1 as ''
create view v25 as select 1 as ''
select * from v25
-- expect-diff: open audit finding
select `1 as ''` from v25
create view v27 as select a as '' from t
-- expect-diff: open audit finding
show create view v27
select * from (select a as '' from t) x
create table z1 as select 1
select a '' from t order by ''
select a as ` ` from t
-- expect-diff: open audit finding
show schemas
-- expect-diff: open audit finding
show schemas like 'te%'
-- expect-diff: open audit finding
show databases where `database`='test'
create table w2(a int, b int as (a), key ((a+b)))
-- expect-diff: open audit finding
show full schemas
