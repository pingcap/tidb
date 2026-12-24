set sql_mode=''
create table n(id int primary key,s varchar(40),v varbinary(10))
insert into n values(1,null,x'ff41'),(2,null,x'4142ff43'),(3,null,x'e4b8'),(4,null,x'41')
select id,hex(cast(v as char)),hex(convert(v,char)),hex(convert(v using utf8mb4)),hex(cast(v as char(2))),hex(cast(v as char character set gbk)),hex(cast(v as char character set latin1)),hex(cast(v as char character set ascii)) from n
update n set s=cast(v as char)
select id,hex(s) from n
insert into n(id,s) select id+10,cast(v as char) from n
select id,hex(s) from n
create view w as select id,cast(v as char) c from n
-- expect-diff: open audit finding
select id,length(c) from w where c<>'' order by id
-- expect-diff: open audit finding
select count(*) from n where cast(v as char)=''
