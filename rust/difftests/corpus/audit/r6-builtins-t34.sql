set sql_mode=''
create table n(id int primary key,s varchar(20),v varbinary(10))
create table r(v varbinary(20),w varchar(20))
insert into n values(1,'a',x'ff41')
select hex(x) from (select s x from n union all select x'ff41') z
-- expect-diff: open audit finding
show warnings
select hex(cast(x'ff41' as char)),hex(convert(x'ff41',char)),hex(convert(x'ff41' using utf8mb4)),hex(cast(v as char)) from n
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
select hex(concat(s,x'ff41')),hex(concat(s,v)) from n
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
select id from n where s=x'ff41'
-- expect-diff: open audit finding
show warnings
-- expect-diff: open audit finding
select hex(replace(s,'a',x'ff41')),hex(cast(x'41ff' as char)) from n
insert into r select x,x from (select s x from n union all select x'ff41') z
select hex(v),hex(w) from r
