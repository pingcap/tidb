create table t(id int primary key, c varchar(20), d varchar(20))
insert into t values (1,'secret','plain'),(2,'hidden','open')
create masking policy p on t(c) as mask_full(c) enable
select * from t
with x(y) as (select c from t) select y from x order by 1
with x(y) as (select c from t) select x.y, z.y from x, x z order by 1,2
with x(d) as (select c from t) select x.d, z.d from x, x z order by 1,2
with x as (select c from t) select x.c, z.c from x, x z order by 1,2
with x as (select c as y from t) select x.y, z.y from x, x z order by 1,2
with x as (select c as d from t) select x.d, z.d from x, x z order by 1,2
with x(d) as (select c from t) select concat(x.d,'!'), upper(z.d) from x, x z order by 1,2
with recursive x(n,y) as (select 1, c from t union all select n+1, y from x where n<2) select * from x order by 1,2
with recursive x(n,y) as (select 1, cast(c as char(50)) from t union all select n+1, y from x where n<2) select * from x order by 1,2
with recursive x(y) as (select c from t) select y from x order by 1
with recursive x(y) as (select c from t) select x.y, z.y from x, x z order by 1,2
with x(y) as (select c from t union all select d from t) select x.y, z.y from x, x z order by 1,2
with x(y) as (select c from t) select y from x union select y from x order by 1
with x(y) as (select max(c) from t) select x.y, z.y from x, x z order by 1,2
with x(y) as (select c from t) select (select max(y) from x), y from x order by 1,2
with x(y) as (select c from t), w(q) as (select y from x) select w.q, v.q from w, w v order by 1,2
with x(y) as (select c from t), w(q) as (select y from x) select w.q, x.y from w, x order by 1,2
select * from (select c from t) x(y) order by 1
select * from (select c y from t) x order by 1
select * from (select c from t union all select c from t) x order by 1
select c, count(*) from t group by c order by 1
select max(c) from t
select group_concat(c) from t
select x.c from t x join t z using(c) order by 1
select c from t natural join (select id from t) z order by 1
create view vm(y) as select c from t
select y from vm order by 1
create view vd(d) as select c from t
select d from vd order by 1
with x(q) as (select d from vd) select x.q, z.q from x, x z order by 1,2
with x(d) as (select c from t) select d from x where d='secret'
with x(d) as (select c from t) select x.d from x, x z where x.d='secret' and z.d='secret'
insert into t (id,c) with x(y) as (select c from t) select 10, x.y from x, x z where x.y='secret' and z.y='secret'
select id, length(c) from t
select row_number() over (order by c), c from t order by 1
select first_value(c) over (order by id) from t
select lag(c) over (order by id) from t
select c as z from t order by z
select distinct c from t order by 1
select c from t union select d from t order by 1
select (select c from t where id=1)
select id from t where c = (select c from t where id=1) order by 1
select ifnull(c,'x'), coalesce(null,c), if(1,c,d) from t where id=1
select * from t where id=1
select * from t where id in (1,2)
select t.* from t, (select 1) z order by 1
