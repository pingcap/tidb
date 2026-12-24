drop table if exists t,t2
create table t(id int primary key,a int,b varchar(10),c int,key(a),key(b,c))
create table t2(id int primary key,a int,b varchar(10),c int,key(a))
insert into t values(1,1,'a',5),(2,2,'b',4),(3,2,'c',null),(4,null,'a',2),(5,5,null,1)
insert into t2 values(1,1,'a',5),(2,3,'b',4),(3,2,'C',null),(6,null,'a',2)
-- expect-diff: open audit finding
with c(v) as (select count(*) from t group by a with rollup) select (select count(*) from c),(select max(v) from c)
-- expect-diff: open audit finding
with c(v) as (select count(*) from t group by a with rollup) select * from c x join c y on x.v=y.v
with c as (select a,count(*) n from t group by a with rollup) select * from c
-- expect-diff: open audit finding
with c as (select a,count(*) n from t group by a with rollup) select * from c x, c y where x.a=y.a
(select count(*) from t group by a,b with rollup) union all (select a from t where a>1)
(select count(*) from t group by a,b with rollup) union all (select bit_and(a) from t)
(select 1) union all (select '1')
set tidb_enable_cascades_planner=1
-- expect-diff: open audit finding
with c(v) as (select count(*) from t group by a with rollup) select (select count(*) from c),(select max(v) from c)
-- expect-diff: open audit finding
with c(v) as (select count(*) from t group by a with rollup) select * from c x join c y on x.v=y.v
with c as (select a,count(*) n from t group by a with rollup) select * from c
-- expect-diff: open audit finding
with c as (select a,count(*) n from t group by a with rollup) select * from c x, c y where x.a=y.a
select count(*) from t group by a,b with rollup
select count(*) from t group by a with rollup
(select count(*) from t group by a,b with rollup) union all (select a from t)
(select count(*) from t group by a,b with rollup) union all (select a from t where a>1)
(select count(*) from t group by a,b with rollup) union all (select a from t where a>1)
(select count(*) from t group by a,b with rollup) union all (select bit_and(a) from t)
(select count(*) from t group by a with rollup) union all (select bit_and(a) from t)
(select count(*) from t group by a,b with rollup) union all (select c from t)
(select count(*) from t group by a with rollup) union all (select a from t where a>1)
-- expect-diff: open audit finding
(select 1) union all (select 1)
-- expect-diff: open audit finding
(select 1) union all (select '1')
(select 1) union all (select 1.0)
select * from (select 1) p join (select 1) q
