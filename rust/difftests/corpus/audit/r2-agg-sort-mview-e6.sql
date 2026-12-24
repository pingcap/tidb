set sql_mode=''
create table q(id int, vb varbinary(20))
insert into q values (1,x'ff'),(2,x'61ff62'),(3,'a')
select id,hex(cast(vb as char)),hex(convert(vb using utf8mb4)),hex(concat(vb,'é')),length(cast(vb as char)) from q
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
select id from q where cast(vb as char)=''
create table q2(c varchar(20))
insert into q2 select cast(vb as char) from q
select hex(c) from q2
