create table t(id int primary key, v int, key iv(v))
insert into t values(1,1),(2,2)
select sleep(1.1)
set @ts=now(6)
select sleep(0.2)
insert into t values(3,3)
with c as (select * from t as of timestamp @ts) select * from c
with c as (select * from t as of timestamp @ts), d as (select * from c) select * from c join d using(id)
with c as (select 5 id) select t.id from t as of timestamp @ts, c
with c as (select 5 id) select * from c join t as of timestamp @ts on c.id > t.id
with recursive c as (select 1 id union all select id+1 from c where id<3) select c.id,t.v from c join t as of timestamp @ts on t.id=c.id
with t as (select * from t as of timestamp @ts) select * from t
with C as (select * from t as of timestamp @ts) select * from c
with c as (select * from t as of timestamp @ts) select * from c, t
with c as (select * from t) select * from c, t as of timestamp @ts
select * from (with c as (select * from t as of timestamp @ts) select * from c) x
select * from t as of timestamp @ts where id in (with c as (select id from t as of timestamp @ts) select id from c)
with c as (select * from t as of timestamp @ts) select * from c union all select * from c
prepare p from 'with c as (select * from t as of timestamp @ts) select * from c'
execute p
prepare p from 'with c as (select 1 a) select t.* from t as of timestamp @ts, c'
execute p
create table sink(id int, v int)
insert into sink with c as (select * from t as of timestamp @ts) select * from c
explain format='brief' with c as (select * from t as of timestamp @ts) select * from c
create temporary table x(a int primary key, b int, key ib(b))
insert into x values(1,1),(2,2)
create global temporary table gx(a int primary key, b int, key ib(b)) on commit delete rows
select * from x as of timestamp @ts
select * from x as of timestamp now(6)
select * from gx as of timestamp now(6)
start transaction read only as of timestamp now(6)
select * from x
select * from x where a=1
select * from x where a in (1,2)
select b from x where b=1
select /*+ use_index(x,ib) */ * from x where b=1
select /*+ use_index_merge(x,ib,primary) */ * from x where b=1 or a=2
select * from gx
select * from t join x on t.id=x.a
explain format='brief' select * from x
select count(*) from x
commit
set tidb_read_staleness=-1
select * from x
select * from x where a=1
select * from x where a in (1,2)
select b from x where b=1
select * from gx
select * from gx where a=1
insert into sink select a,b from x
select * from t where id in (select a from x)
set tidb_read_staleness=0
set tidb_snapshot=now(6)
select * from x
select * from gx
set tidb_snapshot=''
select * from x
set global foreign_key_checks=0
