create table t(id int primary key,a int,b varchar(10),c int,key(a),key(b,c))
insert into t values(1,1,'a',5),(2,2,'b',4),(3,2,'c',null),(4,null,'a',2),(5,5,null,1)
create view v as select a,count(*) n from t group by a with rollup
-- expect-diff: open audit finding
(select var_samp(a) from t) union all (select 1.0)
-- expect-diff: open audit finding
(select stddev_pop(a) from t) union all (select 1.0)
-- expect-diff: open audit finding
(select 1.0) union all (select sum(id+0e0) from t)
-- expect-diff: open audit finding
(select 1.00) union all (select 3e0)
-- expect-diff: open audit finding
(select 3e0) union all (select 1.00)
select * from v x, v y where x.a=y.a
-- expect-diff: open audit finding
with recursive c as (select a,count(*) n from t group by a with rollup union all select a,n from c where 1=0) select * from c
with recursive c as (select 1 a union all select a+1 from c where a<3) select a,count(*) from c group by a with rollup
with c as (select /*+ merge() */ a,count(*) n from t group by a with rollup) select * from c x, c y where x.a=y.a
-- expect-diff: open audit finding
with c as (select a,count(*) n from t group by a with rollup having n>1) select * from c x, c y where x.n=y.n
-- expect-diff: open audit finding
with c as (select a,b,grouping(a) g,count(*) n from t group by a,b with rollup) select * from c x where g=1 union all select * from c where g=0
-- expect-diff: open audit finding
with c as (select a,count(*) n from t group by a with rollup) select * from c where a=1 union all select * from c where a=2
-- expect-diff: open audit finding
with c as (select b,sum(a) n from (select * from t) z group by b with rollup) select * from c where b='a' union all select * from c where b='b'
-- expect-diff: open audit finding
with c as (select a,count(*) n from t group by a with rollup), d as (select * from c) select * from d x, d y where x.a=y.a
-- expect-diff: open audit finding
with c as (select a from t group by a with rollup) select count(*) from c x, c y
-- expect-diff: open audit finding
with c as (select grouping(a) from t group by a with rollup) select count(*) from c x, c y
with c as (select a+1 q from t group by q with rollup) select count(*) from c x, c y
-- expect-diff: open audit finding
with c as (select a,id from t where id in (select a from t group by a with rollup)) select count(*) from c x, c y
-- expect-diff: open audit finding
with c as (select * from (select a,count(*) from t group by a with rollup) z) select count(*) from c x, c y
-- expect-diff: open audit finding
explain with c as (select a from t group by a with rollup) select count(*) from c x, c y
select 1
select 1
set tidb_opt_force_inline_cte=1
with c as (select a from t group by a with rollup) select count(*) from c x, c y
