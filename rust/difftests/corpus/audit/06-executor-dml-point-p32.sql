create table t(id int primary key, dc decimal(12,4), c varchar(30))
insert into t values(1,3.14,'abc'),(3,-0.0001,'1x')
select dc/3 from t
select concat(dc/3), cast(dc/3 as char), cast(dc/3 as binary), group_concat(dc/3), json_array(dc/3), quote(dc/3), hex(cast(dc/3 as char)) from t group by id
create table u(a varchar(30), j json, b blob, v bigint)
insert into u(a,b) select dc/3,dc/3 from t
insert into u(a,j) select concat_ws(',',dc/3), json_object('a',dc/3) from t
select * from u
select if(1,dc/3,'x'), ifnull(dc/3,'x'), case when 1 then dc/3 else 'x' end, coalesce(dc/3,'a'), greatest(dc/3,'1') from t
select length(dc/3), dc/3='1.04666667', dc/3 = 1.04666667, dc/3 in (1.04666667), dc/3 like '1.04666667' from t
select dc/3 from t union all select 'x'
select distinct dc/3 from t union select '1.04666667'
set @a=(select dc/3 from t where id=1)
select @a, concat(@a), length(@a)
select count(*) from t group by dc/3 having dc/3=1.04666667
prepare p from 'select concat(?), ?'
execute p using @a,@a
select 10/3, concat(10/3), 1.0000/3*3, concat(1.0000/3*3), concat(sum(dc)/7), concat(avg(dc)/7) from t
select id, c+1 from t
show warnings
