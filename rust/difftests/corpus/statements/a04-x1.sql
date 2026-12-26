create table tj(id int primary key, j json, s set('a','b'), e enum('a','b'), f double, b bit(8), d decimal(10,2), c varchar(20))
insert into tj values(1,'1','a','a',0,1,1,'1')
select id from tj where j=cast('1' as json)
select id from tj where j->'$.a' is null
select id from tj where cast('1' as json) = j or f>1
select id from tj where json_type(cast('1' as json))=c or f=0
select id from tj where s='a'
select id from tj where e='a'
select id from tj where json_contains(j,cast('1' as json))
select id from tj where f > (select -0e0)
select sum(-0e0) from tj
select sum(-0e0), min(-0e0), max(-0e0) from tj
select id from tj order by f*-0e0 limit 1
select id from tj order by f+if(id>0,-0e0,1) limit 1
select id from tj where f in (-0e0, 1, 2)
select id from tj where f in (-0e0, id)
select id from tj where cast(f as float)=cast(-0e0 as float)
select id from tj where -0e0
select id from tj where f = -0e0 or c='q'
prepare p from 'select id from tj where f+1>?'
set @a=1
set @b=-0e0
execute p using @a
execute p using @a
execute p using @b
execute p using @b
execute p using @a
prepare p2 from 'select sum(f*?) from tj'
execute p2 using @b
select /*+ hash_agg() */ sum(f), c from tj group by c, f+-0e0
