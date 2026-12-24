set sql_mode=''
create table n(id int primary key,v varbinary(10))
insert into n values(1,x'ff41'),(2,x'4142ff43'),(3,x'e4b8'),(4,x'41')
select id,hex(cast(v as char)),hex(cast(v as char(2))) from n
select id,hex(convert(v,char)) from n
select id,hex(cast(v as char character set latin1)) from n
select id,hex(cast(v as char character set ascii)) from n
select id,hex(cast(v as char character set utf8)) from n
select id,hex(cast(v as char character set gbk)) from n
select id,length(cast(v as char)),concat('<',cast(v as char)) is null from n
set names gbk
select hex(cast(x'41ff' as char character set gbk)),hex(cast(v as char)) from n where id=2
