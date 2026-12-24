create table t(id int primary key,g int,b bit(20),b1 bit(1),b64 bit(64),e enum('b','a','1','A'),st set('z','y','x'),v varbinary(10),s varchar(10),z int)
insert into t values(1,1,1,1,18446744073709551615,'b','z',x'31ff','x',1),(2,1,2,0,2,'a','y,x','2','y',2),(3,1,2,1,3,'1','x','3','z',3),(4,2,null,null,null,'A','z,y',null,null,4)
select count(distinct b) from t
select g,count(distinct b1),count(distinct b64) from t group by g
select bit_or(b) over (partition by g) from t
select bit_and(b1) over (), bit_xor(b64) over () from t
select group_concat(e order by e),group_concat(e order by e desc),group_concat(st order by st),group_concat(distinct e order by e) from t
select g,group_concat(id order by e,st) from t group by g
-- expect-diff: open audit finding
select sum(v),avg(v) from t
select sum(v) over () from t
select max(v),min(v),std(v) from t
select cast(v as signed),v+0,v*1.0,v=31 from t where id=1
select approx_percentile(z,x'32') from t
select id from t where e in (select e from t where id<3)
select a.id,b.id from t a join t b on a.b=b.b1
select a.id,b.id from t a join t b on a.b=b.z
select a.id,b.id from t a join t b on a.e=b.st
select a.id,b.id from t a join t b on a.e=b.z
select e,count(*) from t group by e order by e
select max(e),min(e),max(st),min(st),max(b),min(b) from t
select max(e) over (order by id rows 1 preceding),min(st) over (order by id rows 1 preceding),max(b) over (order by id) from t
select id from t order by e,st desc
select id from t order by b desc,id limit 2
select sum(distinct b),avg(distinct e),sum(st),avg(b) from t
select count(distinct e,st),count(distinct st),count(distinct v,b) from t
select group_concat(v order by v) from t
select json_arrayagg(b) from t
select json_objectagg(s,b) from t where s is not null
select json_objectagg(b,s) from t where b is not null
select first_value(b) over (order by id),last_value(e) over (order by id),nth_value(st,2) over (),lead(b) over (order by id),lag(e,1,'q') over (order by id),lead(st,1,b) over (order by id) from t
