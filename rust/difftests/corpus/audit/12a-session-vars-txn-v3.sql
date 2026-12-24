create table t(a int primary key, b int, key(b))
insert into t values(1,1),(2,2)
set @ts=now(3)
insert into t values(3,3)
-- expect-diff: open audit finding
with c as (select * from t as of timestamp @ts) select count(*) from c
-- expect-diff: open audit finding
with c as (select * from t as of timestamp @ts), d as (select * from t as of timestamp @ts) select count(*) from c,d
-- expect-diff: open audit finding
with c as (select * from t as of timestamp @ts) select count(*) from c, t as of timestamp @ts
with c as (select a from t) select count(*) from c
-- expect-diff: open audit finding
with recursive c as (select 1 n union all select n+1 from c where n<3) select count(*) from c, t as of timestamp @ts
-- expect-diff: open audit finding
select count(*) from t as of timestamp @ts where a in (select a from t)
-- expect-diff: open audit finding
select count(*) from t as of timestamp @ts union all select count(*) from t
create temporary table tmp(a int)
insert into tmp values(1)
-- expect-diff: open audit finding
select count(*) from t as of timestamp @ts, tmp
-- expect-diff: open audit finding
select count(*) from tmp as of timestamp @ts
create view vv as select * from t
select count(*) from vv as of timestamp @ts
explain select * from t as of timestamp @ts
show create table t as of timestamp @ts
alter table t add column c int
select c from t as of timestamp @ts
drop table t
