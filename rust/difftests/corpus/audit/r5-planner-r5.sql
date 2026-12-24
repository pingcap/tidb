create table t(id int primary key,a int,b varchar(10),c int,key(a),key(b,c))
insert into t values(1,1,'a',5),(2,2,'b',4),(3,2,'c',null),(4,null,'a',2),(5,5,null,1)
with c as (select a,sum(x) s from (select a,c x from t) z group by a) select count(*),sum(x.s) from c x, c y
with c as (select x+1 q from (select a x,c y from t order by y limit 3) z) select * from c x, c y where x.q=y.q
with c as (select row_number() over(partition by x order by y) r,x from (select a x,c y from t) z) select * from c x, c y where x.r=y.r and x.x=y.x
with c as (select p.a x,q.a y from t p join t q on p.id=q.a) select * from c x, c y where x.x=y.x
with c as (select x from (select a x from t) z where x>1 union all select c from t) select count(*) from c x, c y
with c as (select distinct x from (select a+0 x from t) z) select count(*) from c x, c y
with c as (select (select max(c) from t q where q.a=p.a) m from t p) select count(*),max(x.m) from c x, c y
with c as (select x from (select a x,b from t) z where b in (select b from t where c>1)) select count(*),max(x.x) from c x, c y
with c as (select b from t where b like 'a%' order by b limit 2) select * from c x, c y
