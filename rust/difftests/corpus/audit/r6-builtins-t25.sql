create table n(id int primary key,e enum('1','2'),key(e))
create table m(id int primary key,e enum('1','2'))
insert into n values(1,'1'),(2,'2'),(3,null)
insert into m values(1,'1'),(2,'2'),(3,null)
set @j=cast(1 as json),@s=cast('"1"' as json)
select id from n where e=cast(1 as json)
select id from m where e=cast(1 as json)
select id from n where e=cast('"1"' as json)
select id from m where e=cast('"1"' as json)
explain format='brief' select id from n where e=cast(1 as json)
prepare s from 'select id from n where e=?'
execute s using @j
execute s using @s
prepare s from 'select id from m where e=?'
execute s using @j
execute s using @s
