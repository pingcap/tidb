create table n(id int primary key,ti int,s varchar(20),j json,dt datetime)
insert into n values(1,1,'1','1','2024-01-02'),(2,2,'a','"a"',null)
set @j=cast(1 as json),@s=cast('"a"' as json)
prepare s from 'select id from n where ti=?'
execute s using @j
prepare s2 from 'select id from n where s=?'
execute s2 using @s
prepare s3 from 'select id from n where j=?'
execute s3 using @s
execute s3 using @j
prepare s4 from 'select id,json_extract(?,"$") from n where dt<? or ti=1'
execute s4 using @j,@j
prepare s5 from 'update n set ti=5 where ti=?'
execute s5 using @j
prepare s6 from 'delete from n where s=?'
execute s6 using @s
prepare s7 from 'select id from n where json_contains(j,?)'
execute s7 using @j
prepare s8 from 'select id from n where json_type(?)="INTEGER"'
execute s8 using @j
prepare s9 from 'select count(*) from n where j in (?,?)'
execute s9 using @j,@s
select id from n where j=@s
select id from n where s=@s
select id,ti from n
